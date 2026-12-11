# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB
"""Per-step resource usage, disk usage and Scylla internals of the perf steps tests, from the monitor's Prometheus, for Argus.

For each step, every query below gives each node's average over the step's window, and every node
role (DB, loader) reports the average of the node that caps the step, not a single-sample spike:
the highest one, the busiest node ('<metric> max'), or the lowest one for a metric whose low value
is the problem, the cache hit rate ('<metric> min'). The values are columns of the step's latency table,
next to its P99 latency and throughput. They tell a step capped by the loaders (loader CPU near
100%) from one capped by Scylla (reactor utilization near 100%), whether Scylla's data disk is the
limit, and where Scylla waits: on its I/O queues, on memory for writes, or on timeouts and cache
misses.
"""

import logging
import statistics
import time
import urllib.parse
from dataclasses import dataclass
from typing import Iterable, Literal

import requests

from argus.client.generic_result import ColumnMetadata, ResultType
from sdcm.db_stats import PrometheusDBStats

LOGGER = logging.getLogger(__name__)

# The end of every step is cut by this much: the loaders end their load at different moments.
STEP_TAIL_SEC = 60

# The limit of one attempt of a Prometheus request. A monitor that accepts connections but doesn't
# answer still holds one query about 11 minutes: 4 attempts by the session's retries, each 5 times
# by PrometheusDBStats.request's @retrying.
PROMETHEUS_REQUEST_TIMEOUT_SEC = 30
# The report runs between steps: its queries stop after this time, and after the first query that
# can't reach the monitor. The step's latency table has no values of the queries not sent.
STEP_METRICS_TIME_LIMIT_SEC = 180
# The errors of a monitor that can't be reached: no more queries are sent to it
MONITOR_UNREACHABLE_ERRORS = (requests.ConnectionError, requests.Timeout)
# How a metric picks the node that caps the step from the per-node averages
NODE_AGGREGATIONS = {"max": max, "min": min}


class StepMetricsQuerySkipped(Exception):
    """A query not sent: the monitor didn't answer an earlier one, or the report ran out of time."""


# Every query returns one series per node, labeled by 'instance', with the node's average over the
# whole window: it is evaluated once, at the window's end, over a range of '${window}' seconds. That is
# exact whatever the scrape interval, while a rate() over a fixed short range is empty when the job is
# scraped less often than half of it: scylla-monitoring scrapes node_exporter every minute.
CPU_QUERY = '100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[${window}s])))'
REACTOR_UTILIZATION_QUERY = "avg by (instance) (avg_over_time(scylla_reactor_utilization[${window}s]))"

# Scylla's data disk: the device mounted at /var/lib/scylla, as node_exporter's diskstats names it
# ('nvme0n1', 'md0'). Device names alone can't pick it: on AWS the instance-store disk is 'nvme0n1'
# on some nodes and the EBS root on others, and the root filesystem is reported as '/dev/root'.
SCYLLA_DATA_DEVICE = (
    'label_replace(max by (instance, device) (node_filesystem_size_bytes{mountpoint="/var/lib/scylla"}), '
    '"device", "$1", "device", "/dev/(.+)")'
)


def data_disk_rate(counter: str) -> str:
    """Each node's rate of a node_disk counter over the window, on Scylla's data device only."""
    return (
        f"sum by (instance) (rate({counter}[${{window}}s]) "
        f"* on (instance, device) group_left () (0 * {SCYLLA_DATA_DEVICE} + 1))"
    )


DISK_READ_MBPS_QUERY = f"{data_disk_rate('node_disk_read_bytes_total')} / 1e6"
DISK_WRITE_MBPS_QUERY = f"{data_disk_rate('node_disk_written_bytes_total')} / 1e6"
DISK_READ_IOPS_QUERY = data_disk_rate("node_disk_reads_completed_total")
DISK_WRITE_IOPS_QUERY = data_disk_rate("node_disk_writes_completed_total")
# The average number of requests in flight: the time all of them spent, per second
DISK_QUEUE_DEPTH_QUERY = data_disk_rate("node_disk_io_time_weighted_seconds_total")
# The average time of one request: the time they spent over their count
DISK_READ_LATENCY_QUERY = (
    f"1000 * {data_disk_rate('node_disk_read_time_seconds_total')} "
    f"/ {data_disk_rate('node_disk_reads_completed_total')}"
)
DISK_WRITE_LATENCY_QUERY = (
    f"1000 * {data_disk_rate('node_disk_write_time_seconds_total')} "
    f"/ {data_disk_rate('node_disk_writes_completed_total')}"
)

# Scylla's I/O queue wait per request, of a group of I/O classes, on the data disk: the time the
# requests spent in the queue over their count. A node whose classes did no I/O in the window has
# no value (0/0). Scylla's other I/O group, with an empty mountpoint, is left out.
SCYLLA_IO_CLASSES = {
    # Every service level ('sl:default', 'sl:driver', 'sl:<user service level>'), so the columns
    # stay the same whatever service levels a test creates
    "queries": 'class=~"sl:.*"',
    "commitlog": 'class=~"commitlog|schema_commitlog"',
    "memtable": 'class="memtable"',
    "compaction": 'class="compaction"',
    "other": 'class!~"sl:.*|commitlog|schema_commitlog|memtable|compaction"',
}


def io_queue_wait_query(class_filter: str) -> str:
    labels = f'mountpoint="/var/lib/scylla", {class_filter}'
    return (
        f"1000 * sum by (instance) (rate(scylla_io_queue_total_delay_sec{{{labels}}}[${{window}}s])) "
        f"/ sum by (instance) (rate(scylla_io_queue_total_operations{{{labels}}}[${{window}}s]))"
    )


def counter_delta_or_zero(counter: str) -> str:
    """Each DB node's count of a counter in the window: its value at the end minus its value at the start.

    Scylla exports the timeout counters only after the first timeout (set_skip_when_empty), so their
    series start above 0. increase() never counts that first value, and has no value for a series
    with one sample in the window: the step where the timeouts start would show too few or none. A
    series that didn't exist at the window's start counts from 0. A counter reset in the window (a
    Scylla restart) is clamped to 0, not counted. A node without the counter gets a 0 from a series
    every DB node has.
    """
    return (
        f"sum by (instance) (clamp_min({counter} - ({counter} offset ${{window}}s or 0 * {counter}), 0)) "
        "or 0 * avg by (instance) (scylla_reactor_utilization)"
    )


# Writes that waited for the memtables' dirty memory to drop below its limit
BLOCKED_WRITES_QUERY = "sum by (instance) (increase(scylla_database_requests_blocked_memory[${window}s]))"
READ_TIMEOUTS_QUERY = counter_delta_or_zero("scylla_storage_proxy_coordinator_read_timeouts")
WRITE_TIMEOUTS_QUERY = counter_delta_or_zero("scylla_storage_proxy_coordinator_write_timeouts")
CACHE_ROW_HIT_RATE_QUERY = (
    "100 * sum by (instance) (rate(scylla_cache_row_hits[${window}s])) / (sum by (instance) "
    "(rate(scylla_cache_row_hits[${window}s])) + sum by (instance) (rate(scylla_cache_row_misses[${window}s])))"
)


@dataclass(frozen=True)
class StepMetric:
    """One value per step, of the node with 'role' that caps it, in the column '<column> <aggregation>'.

    'max' takes the highest node average, the busiest node; 'min' the lowest, for a metric whose low
    value is the problem.
    """

    column: str
    query: str
    role: str
    unit: str = "%"
    digits: int = 1  # rounding of the values
    aggregation: Literal["max", "min"] = "max"

    def __post_init__(self):
        if self.aggregation not in NODE_AGGREGATIONS:
            raise ValueError(f"{self.column}: aggregation '{self.aggregation}' is not one of {list(NODE_AGGREGATIONS)}")

    @property
    def result_column(self) -> str:
        """The column of its value in the step's latency table."""
        return f"{self.column} {self.aggregation}"


STEP_METRICS = (
    # Not Scylla's load: Seastar busy-polls on its idle shards, so the DB nodes' CPU stays near 100%
    # at any rate under load (97% at reactor utilization 70% and 94% in a write run). Scylla's load
    # is the reactor utilization below.
    StepMetric(column="DB CPU", query=CPU_QUERY, role="db"),
    StepMetric(column="DB reactor utilization", query=REACTOR_UTILIZATION_QUERY, role="db"),
    StepMetric(column="Loader CPU", query=CPU_QUERY, role="loader"),
)

STEP_DISK_METRICS = (
    StepMetric(column="Disk read", query=DISK_READ_MBPS_QUERY, role="db", unit="MB/s"),
    StepMetric(column="Disk write", query=DISK_WRITE_MBPS_QUERY, role="db", unit="MB/s"),
    StepMetric(column="Disk read IOPS", query=DISK_READ_IOPS_QUERY, role="db", unit="ops/s", digits=0),
    StepMetric(column="Disk write IOPS", query=DISK_WRITE_IOPS_QUERY, role="db", unit="ops/s", digits=0),
    StepMetric(column="Disk queue depth", query=DISK_QUEUE_DEPTH_QUERY, role="db", unit="", digits=2),
    StepMetric(column="Disk read latency", query=DISK_READ_LATENCY_QUERY, role="db", unit="ms", digits=3),
    StepMetric(column="Disk write latency", query=DISK_WRITE_LATENCY_QUERY, role="db", unit="ms", digits=3),
)

STEP_SCYLLA_METRICS = (
    *(
        StepMetric(column=f"I/O wait {group}", query=io_queue_wait_query(class_filter), role="db", unit="ms", digits=3)
        for group, class_filter in SCYLLA_IO_CLASSES.items()
    ),
    # Counts over the step's window, per node
    StepMetric(column="Blocked writes", query=BLOCKED_WRITES_QUERY, role="db", unit="", digits=0),
    StepMetric(column="Read timeouts", query=READ_TIMEOUTS_QUERY, role="db", unit="", digits=0),
    StepMetric(column="Write timeouts", query=WRITE_TIMEOUTS_QUERY, role="db", unit="", digits=0),
    # The node with the lowest hit rate reads from disk and holds the step's P99
    StepMetric(
        column="Cache row hit rate", query=CACHE_ROW_HIT_RATE_QUERY, role="db", unit="%", digits=2, aggregation="min"
    ),
)


@dataclass(frozen=True)
class StepWindow:
    start: float
    end: float
    trimmed: bool

    @property
    def duration(self) -> int:
        return int(self.end - self.start)


def step_window(start: float, end: float, warmup_sec: float) -> StepWindow:
    """The part of a step to average: without its first 'warmup_sec' and its last STEP_TAIL_SEC.

    The stress tools start every step without a warm-up and need the first minutes to settle, and
    a step's start is taken before the loaders launch their load. A step too short to leave at least
    'warmup_sec' after the cut is used whole, rather than averaged over a few samples. 0 disables
    the cut.
    """
    if warmup_sec <= 0 or end - start <= 2 * warmup_sec + STEP_TAIL_SEC:
        return StepWindow(start=start, end=end, trimmed=False)
    return StepWindow(start=start + warmup_sec, end=end - STEP_TAIL_SEC, trimmed=True)


def instance_host(instance: str) -> str:
    """The address of a Prometheus 'instance' label: '10.0.0.1:9100', '[fd00::1]:9100', '10.0.0.1' or 'fd00::1'."""
    if instance.startswith("["):
        return instance[1:].split("]", maxsplit=1)[0]
    if instance.count(":") == 1:
        return instance.split(":", maxsplit=1)[0]
    return instance


def node_addresses(node) -> set[str]:
    """Every address the monitor may scrape a node by. Each is looked up separately: one that fails is skipped."""
    addresses = set()
    for attr in ("ip_address", "private_ip_address", "public_ip_address", "external_address"):
        try:
            if address := getattr(node, attr, None):
                addresses.add(str(address).strip("[]"))
        except Exception:  # noqa: BLE001
            LOGGER.debug("Node %s has no %s", getattr(node, "name", node), attr)
    return addresses


def roles_by_address(db_nodes: Iterable, loader_nodes: Iterable) -> dict[str, str]:
    roles = {}
    for role, nodes in (("db", db_nodes), ("loader", loader_nodes)):
        for node in nodes:
            for address in node_addresses(node):
                roles[address] = role
    return roles


def series_average(values: list) -> float | None:
    """The time average of one Prometheus range series, [[timestamp, "value"], ...], without NaN samples."""
    numbers = [float(value) for _, value in values if value.lower() not in ("nan", "+inf", "-inf")]
    return statistics.fmean(numbers) if numbers else None


def capping_node_average(
    series: list[dict], roles: dict[str, str], role: str, aggregation: Literal["max", "min"] = "max"
) -> float | None:
    """The highest ('max') or the lowest ('min') of the per-node averages of the nodes with 'role'; None without data."""
    node_averages = []
    for entry in series:
        if roles.get(instance_host(entry.get("metric", {}).get("instance", ""))) != role:
            continue
        if (average := series_average(entry.get("values", []))) is not None:
            node_averages.append(average)
    return NODE_AGGREGATIONS[aggregation](node_averages, default=None)


def collect_step_metrics(
    prometheus: PrometheusDBStats,
    window: StepWindow,
    roles: dict[str, str],
    metrics: Iterable[StepMetric] = STEP_METRICS,
    time_limit_sec: float = STEP_METRICS_TIME_LIMIT_SEC,
) -> tuple[dict[str, float], dict[str, Exception]]:
    """Run the query of each of 'metrics' over the window.

    Returns the values, {'<column> <aggregation>': value}, and the error of each metric
    whose query failed, by column, for the caller to report. A query that fails or returns no series
    for its role leaves its columns out, so one missing metric does not hide the others. A window
    with fewer than two node_exporter scrapes (about two minutes) has no CPU series.

    The queries stop after the first one that can't reach the monitor, and after 'time_limit_sec':
    the error of each query not sent is one StepMetricsQuerySkipped.
    """
    results = {}
    failures = {}
    series_by_query = {}
    errors_by_query = {}
    skipped = None
    started = time.monotonic()
    for metric in metrics:
        if metric.query not in series_by_query and skipped is None and time.monotonic() - started > time_limit_sec:
            skipped = StepMetricsQuerySkipped(f"not sent: the step's queries took more than {time_limit_sec}s")
        if metric.query not in series_by_query and skipped is not None:
            series_by_query[metric.query] = []
            errors_by_query[metric.query] = skipped
        if metric.query not in series_by_query:
            # PrometheusDBStats puts the query in the URL as is: unencoded, a '+' would be read as a space
            query = urllib.parse.quote(metric.query.replace("${window}", str(window.duration)))
            try:
                # A range query from the window's end to itself: one sample, the average over the window
                series_by_query[metric.query] = prometheus.query(query, window.end, window.end) or []
            except MONITOR_UNREACHABLE_ERRORS as exc:
                LOGGER.warning("Step metrics: query '%s' failed, sending no more queries: %s", metric.query, exc)
                series_by_query[metric.query] = []
                errors_by_query[metric.query] = exc
                skipped = StepMetricsQuerySkipped(f"not sent: an earlier query couldn't reach the monitor: {exc}")
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning("Step metrics: query '%s' failed: %s", metric.query, exc)
                series_by_query[metric.query] = []
                errors_by_query[metric.query] = exc
        if metric.query in errors_by_query:
            failures[metric.column] = errors_by_query[metric.query]
            continue
        value = capping_node_average(series_by_query[metric.query], roles, metric.role, metric.aggregation)
        if value is None:
            LOGGER.warning("Step metrics: no '%s' data for the %s nodes", metric.column, metric.role)
            continue
        results[metric.result_column] = round(value, metric.digits)
    return results, failures


def metric_columns(metrics: Iterable[StepMetric]) -> list[ColumnMetadata]:
    """The columns the metrics add to a step's latency table."""
    return [ColumnMetadata(name=metric.result_column, unit=metric.unit, type=ResultType.FLOAT) for metric in metrics]


ALL_STEP_METRICS = STEP_METRICS + STEP_DISK_METRICS + STEP_SCYLLA_METRICS
STEP_METRIC_COLUMNS = metric_columns(ALL_STEP_METRICS)
