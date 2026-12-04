import itertools
import re
import urllib.parse
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

import performance_regression_gradual_grow_throughput as steps_test
from sdcm.db_stats import PrometheusDBStats
from sdcm.utils import perf_step_metrics
from sdcm.utils.perf_step_metrics import (
    ALL_STEP_METRICS,
    CPU_QUERY,
    DISK_QUEUE_DEPTH_QUERY,
    DISK_READ_LATENCY_QUERY,
    DISK_READ_MBPS_QUERY,
    DISK_WRITE_IOPS_QUERY,
    PROMETHEUS_REQUEST_TIMEOUT_SEC,
    REACTOR_UTILIZATION_QUERY,
    READ_TIMEOUTS_QUERY,
    SCYLLA_IO_CLASSES,
    STEP_DISK_METRICS,
    STEP_METRIC_COLUMNS,
    STEP_METRICS,
    STEP_SCYLLA_METRICS,
    STEP_TAIL_SEC,
    WRITE_TIMEOUTS_QUERY,
    StepMetricsQuerySkipped,
    StepWindow,
    collect_step_metrics,
    highest_node_average,
    instance_host,
    roles_by_address,
    series_average,
    step_window,
)


def node(ip, private_ip=None):
    return SimpleNamespace(name=f"node-{ip}", ip_address=ip, private_ip_address=private_ip or ip)


def series(instance, *values):
    return {"metric": {"instance": instance}, "values": [[1000 + i, str(value)] for i, value in enumerate(values)]}


class NodeWithoutExternalAddress:
    name = "loader-1"
    ip_address = "10.0.1.1"

    @property
    def external_address(self):
        raise RuntimeError("no public address")


class FakePrometheus:
    def __init__(self, results, failing=(), error=ConnectionError):
        self.results = results
        self.failing = failing
        self.error = error
        self.calls = []

    def query(self, query, start, end):
        query = urllib.parse.unquote(query)  # the query reaches the URL quoted, as PrometheusDBStats needs
        self.calls.append((query, start, end))
        template = re.sub(r"\[\d+s\]", "[${window}s]", query)
        template = re.sub(r"offset \d+s", "offset ${window}s", template)
        if template in self.failing:
            raise self.error("monitor is down")
        return self.results.get(template, [])


@pytest.mark.parametrize(
    "start, end, warmup_sec, expected",
    [
        pytest.param(0, 1800, 180, StepWindow(180, 1800 - STEP_TAIL_SEC, True), id="long-step-cut"),
        pytest.param(0, 2 * 180 + STEP_TAIL_SEC, 180, StepWindow(0, 420, False), id="exactly-too-short-whole"),
        pytest.param(0, 2 * 180 + STEP_TAIL_SEC + 1, 180, StepWindow(180, 361, True), id="just-long-enough-cut"),
        pytest.param(0, 300, 180, StepWindow(0, 300, False), id="short-step-whole"),
        pytest.param(0, 1800, 0, StepWindow(0, 1800, False), id="warmup-disabled"),
    ],
)
def test_step_window(start, end, warmup_sec, expected):
    assert step_window(start=start, end=end, warmup_sec=warmup_sec) == expected


def test_step_window_keeps_at_least_warmup_after_cut():
    window = step_window(start=0, end=2 * 180 + STEP_TAIL_SEC + 1, warmup_sec=180)
    assert window.duration > 180


@pytest.mark.parametrize(
    "instance, expected",
    [
        ("10.0.0.1:9100", "10.0.0.1"),
        ("10.0.0.1", "10.0.0.1"),
        ("[fd00::1]:9100", "fd00::1"),
        ("fd00::1", "fd00::1"),
    ],
)
def test_instance_host(instance, expected):
    assert instance_host(instance) == expected


def test_roles_by_address_uses_every_node_address():
    roles = roles_by_address(db_nodes=[node("10.0.0.1", "172.16.0.1")], loader_nodes=[node("10.0.1.1")])
    assert roles == {"10.0.0.1": "db", "172.16.0.1": "db", "10.0.1.1": "loader"}


def test_roles_by_address_skips_a_failing_address():
    assert roles_by_address(db_nodes=[], loader_nodes=[NodeWithoutExternalAddress()]) == {"10.0.1.1": "loader"}


def test_series_average_ignores_nan_samples():
    assert series_average([[1, "10"], [2, "NaN"], [3, "20"]]) == 15
    assert series_average([[1, "NaN"]]) is None


def test_highest_node_average_gives_the_busiest_node_average():
    roles = {"10.0.0.1": "db", "10.0.0.2": "db", "10.0.1.1": "loader"}
    data = [
        series("10.0.0.1:9100", 40, 60),  # average 50
        series("10.0.0.2:9100", 90, 90),  # average 90: the hottest node, no single spike above it
        series("10.0.1.1:9100", 100, 100),  # a loader, not counted for the DB nodes
        series("10.9.9.9:9100", 100, 100),  # the monitor, no role
    ]
    assert highest_node_average(data, roles, "db") == 90
    assert highest_node_average(data, roles, "loader") == 100
    assert highest_node_average(data, roles, "monitor") is None


def test_collect_step_metrics_queries_each_query_once_over_the_window():
    roles = {"10.0.0.1": "db", "10.0.1.1": "loader", "10.0.1.2": "loader"}
    prometheus = FakePrometheus(
        {
            CPU_QUERY: [series("10.0.0.1:9100", 80), series("10.0.1.1:9100", 30), series("10.0.1.2:9100", 50)],
            REACTOR_UTILIZATION_QUERY: [series("10.0.0.1", 97.04)],
        }
    )
    window = StepWindow(start=100, end=200, trimmed=True)

    metrics, failures = collect_step_metrics(prometheus=prometheus, window=window, roles=roles)

    assert failures == {}
    assert metrics == {"DB CPU max": 80, "DB reactor utilization max": 97.0, "Loader CPU max": 50}
    # Each query once, at the window's end, over the whole window
    assert sorted(prometheus.calls) == sorted(
        [
            (CPU_QUERY.replace("${window}", "100"), 200, 200),
            (REACTOR_UTILIZATION_QUERY.replace("${window}", "100"), 200, 200),
        ]
    )
    assert all("[100s]" in query for query, _, _ in prometheus.calls)


def test_collect_step_metrics_keeps_the_other_metrics_when_one_query_fails():
    roles = {"10.0.0.1": "db", "10.0.1.1": "loader"}
    prometheus = FakePrometheus(
        {CPU_QUERY: [series("10.0.0.1:9100", 80), series("10.0.1.1:9100", 30)]},
        failing=(REACTOR_UTILIZATION_QUERY,),
    )

    metrics, failures = collect_step_metrics(prometheus=prometheus, window=StepWindow(0, 100, False), roles=roles)

    assert metrics == {"DB CPU max": 80, "Loader CPU max": 30}
    assert list(failures) == ["DB reactor utilization"]
    assert isinstance(failures["DB reactor utilization"], ConnectionError)


def test_collect_step_metrics_stops_after_a_query_that_cannot_reach_the_monitor():
    prometheus = FakePrometheus({}, failing=(CPU_QUERY,), error=requests.ConnectionError)

    metrics, failures = collect_step_metrics(prometheus=prometheus, window=StepWindow(0, 600, True), roles={})

    # A silent monitor holds each query about 11 minutes: one is enough
    assert len(prometheus.calls) == 1
    assert metrics == {}
    assert set(failures) == {metric.column for metric in STEP_METRICS}
    assert isinstance(failures["DB CPU"], requests.ConnectionError)
    assert failures["Loader CPU"] is failures["DB CPU"]  # the same query
    assert isinstance(failures["DB reactor utilization"], StepMetricsQuerySkipped)


def test_collect_step_metrics_stops_at_its_time_limit(monkeypatch):
    clock = itertools.count(start=0, step=100)  # 100s per query
    monkeypatch.setattr(perf_step_metrics.time, "monotonic", lambda: next(clock))
    prometheus = FakePrometheus({CPU_QUERY: [series("10.0.0.1:9100", 80)]})

    metrics, failures = collect_step_metrics(
        prometheus=prometheus,
        window=StepWindow(0, 600, True),
        roles={"10.0.0.1": "db"},
        time_limit_sec=150,
    )

    assert len(prometheus.calls) == 1
    assert metrics == {"DB CPU max": 80}
    assert list(failures) == ["DB reactor utilization"]
    assert isinstance(failures["DB reactor utilization"], StepMetricsQuerySkipped)


def test_disk_queries_use_only_the_scylla_data_device():
    for metric in STEP_DISK_METRICS:
        assert metric.role == "db"
        assert '{mountpoint="/var/lib/scylla"}' in metric.query
        assert metric.query.count("rate(") == metric.query.count("on (instance, device) group_left ()")


def test_collect_step_metrics_sends_the_queries_url_encoded():
    prometheus = MagicMock()
    prometheus.query.return_value = []

    collect_step_metrics(prometheus=prometheus, window=StepWindow(0, 600, True), roles={}, metrics=STEP_DISK_METRICS)

    for call in prometheus.query.call_args_list:
        query = call.args[0]
        # A raw '+' (in '+ 1' and '/dev/(.+)') is a space in a URL: Prometheus answered 400 Bad Request
        assert "+" not in query and " " not in query
        assert urllib.parse.unquote(query) in {metric.query.replace("${window}", "600") for metric in STEP_DISK_METRICS}


def test_collect_step_metrics_rounds_each_disk_metric_by_its_digits():
    roles = {"10.0.0.1": "db", "10.0.0.2": "db", "10.0.1.1": "loader"}
    prometheus = FakePrometheus(
        {
            DISK_READ_MBPS_QUERY: [series("10.0.0.1:9100", 900.04), series("10.0.0.2:9100", 950.06)],
            DISK_WRITE_IOPS_QUERY: [series("10.0.0.1:9100", 14321.6), series("10.0.0.2:9100", 14800.2)],
            DISK_QUEUE_DEPTH_QUERY: [series("10.0.0.1:9100", 2.914), series("10.0.0.2:9100", 3.006)],
            # A node without reads in the window: 0/0, NaN, left out of the mean
            DISK_READ_LATENCY_QUERY: [series("10.0.0.1:9100", 0.2034), series("10.0.0.2:9100", "NaN")],
        }
    )

    metrics, failures = collect_step_metrics(
        prometheus=prometheus, window=StepWindow(0, 600, True), roles=roles, metrics=STEP_DISK_METRICS
    )

    assert failures == {}
    assert metrics == {
        "Disk read max": 950.1,
        "Disk write IOPS max": 14800.0,
        "Disk queue depth max": 3.01,
        "Disk read latency max": 0.203,
    }
    # Only the disk queries, each over the whole window
    assert len(prometheus.calls) == len(STEP_DISK_METRICS)
    assert all("[600s]" in query and "${window}" not in query for query, _, _ in prometheus.calls)


def test_io_wait_class_groups_cover_every_class_once():
    groups = {
        group: re.fullmatch(r'class(=~|!~|=)"(.+)"', class_filter).groups()
        for group, class_filter in SCYLLA_IO_CLASSES.items()
    }

    def groups_of(io_class):
        matched = []
        for group, (op, pattern) in groups.items():
            hit = re.fullmatch(pattern, io_class) is not None
            if hit != (op == "!~"):
                matched.append(group)
        return matched

    # The classes seen on 2026.x, and user service levels: each falls in exactly one group
    assert groups_of("sl:default") == ["queries"]
    assert groups_of("sl:driver") == ["queries"]
    assert groups_of("sl:sl500_reads") == ["queries"]
    assert groups_of("commitlog") == ["commitlog"]
    assert groups_of("schema_commitlog") == ["commitlog"]
    assert groups_of("memtable") == ["memtable"]
    assert groups_of("compaction") == ["compaction"]
    for io_class in ("main", "streaming", "gossip", "background_reclaim"):
        assert groups_of(io_class) == ["other"]


def test_scylla_queries_use_the_data_disk_io_group_and_zero_missing_timeouts():
    for metric in STEP_SCYLLA_METRICS:
        assert metric.role == "db"
        if metric.column.startswith("I/O wait"):
            assert metric.query.count('mountpoint="/var/lib/scylla"') == 2
    # Scylla exports the timeout counters only after the first timeout
    assert " or 0 * avg by (instance) (scylla_reactor_utilization)" in READ_TIMEOUTS_QUERY


@pytest.mark.parametrize("query", [READ_TIMEOUTS_QUERY, WRITE_TIMEOUTS_QUERY])
def test_timeout_queries_count_the_first_timeouts(query):
    counter = re.search(r"clamp_min\((\S+) - ", query).group(1)
    # increase() would miss the counter's first value: the series appears already above 0
    assert "increase(" not in query
    # The value at the window's end minus the one at its start, 0 for a series not there yet
    assert f"clamp_min({counter} - ({counter} offset ${{window}}s or 0 * {counter}), 0)" in query
    assert counter.startswith("scylla_storage_proxy_coordinator_") and counter.endswith("_timeouts")


MONITOR = SimpleNamespace(nodes=[SimpleNamespace(external_address="10.9.9.9")])


def fake_test(monitors, load_start=0, load_end=1800):
    return SimpleNamespace(
        log=MagicMock(),
        params={"perf_steps_metrics_warmup_sec": 180},
        monitors=monitors,
        db_cluster=SimpleNamespace(nodes=[node("10.0.0.1")]),
        loaders=SimpleNamespace(nodes=[node("10.0.1.1")]),
        _step_load_start=load_start,
        _step_load_end=load_end,
    )


def step_resource_usage(test, step="unthrottled"):
    return steps_test.PerformanceRegressionPredefinedStepsTest.step_resource_usage(test, step=step)


def use_prometheus(monkeypatch, prometheus):
    monkeypatch.setattr(
        "performance_regression_gradual_grow_throughput.PrometheusDBStats", lambda host, **kwargs: prometheus
    )


def published_warnings(events):
    """The events the step report published; it publishes only WARNING ones."""
    published = events.published_events
    assert all(event["severity"] == "WARNING" for event in published), published
    return published


@pytest.mark.parametrize(
    "monitors, load_start",
    [pytest.param(None, 0, id="no-monitor"), pytest.param(MONITOR, None, id="load-not-started")],
)
def test_step_resource_usage_without_a_monitor_or_a_load_queries_nothing(monkeypatch, monitors, load_start):
    prometheus = MagicMock()
    monkeypatch.setattr("performance_regression_gradual_grow_throughput.PrometheusDBStats", prometheus)

    assert step_resource_usage(fake_test(monitors=monitors, load_start=load_start)) == {}

    prometheus.assert_not_called()


def test_step_resource_usage_gives_the_busiest_node_values_over_the_step_window(monkeypatch):
    prometheus = FakePrometheus(
        {
            CPU_QUERY: [series("10.0.0.1:9100", 97), series("10.0.1.1:9100", 30)],
            DISK_WRITE_IOPS_QUERY: [series("10.0.0.1:9100", 20000)],
            READ_TIMEOUTS_QUERY: [series("10.0.0.1", 0)],
        }
    )
    use_prometheus(monkeypatch, prometheus)

    metrics = step_resource_usage(fake_test(monitors=MONITOR))

    # The values of all the metrics, CPU, disk and Scylla internals, for the step's latency table
    assert metrics == {"DB CPU max": 97, "Loader CPU max": 30, "Disk write IOPS max": 20000, "Read timeouts max": 0}
    window_end = 1800 - STEP_TAIL_SEC
    assert {call[1:] for call in prometheus.calls} == {(window_end, window_end)}
    # Every query spans the window: a range of it, or the offset of its start
    window = window_end - 180
    assert all(f"[{window}s]" in call[0] or f"offset {window}s" in call[0] for call in prometheus.calls)


def test_step_resource_usage_of_a_load_that_did_not_end_ends_now(monkeypatch):
    prometheus = FakePrometheus({})
    use_prometheus(monkeypatch, prometheus)
    monkeypatch.setattr(steps_test.time, "time", lambda: 1800.0)

    step_resource_usage(fake_test(monitors=MONITOR, load_end=None))

    assert {call[1:] for call in prometheus.calls} == {(1800 - STEP_TAIL_SEC, 1800 - STEP_TAIL_SEC)}


def test_step_resource_usage_bounds_the_prometheus_requests(monkeypatch):
    prometheus = MagicMock(return_value=FakePrometheus({}))
    monkeypatch.setattr("performance_regression_gradual_grow_throughput.PrometheusDBStats", prometheus)

    step_resource_usage(fake_test(monitors=MONITOR))

    assert prometheus.call_args.kwargs["request_timeout"] == PROMETHEUS_REQUEST_TIMEOUT_SEC


def test_step_resource_usage_reports_a_failed_query_and_gives_the_others(monkeypatch, events_function_scope):
    use_prometheus(
        monkeypatch,
        FakePrometheus(
            {CPU_QUERY: [series("10.0.0.1:9100", 80), series("10.0.1.1:9100", 30)]},
            failing=(REACTOR_UTILIZATION_QUERY,),
        ),
    )

    metrics = step_resource_usage(fake_test(monitors=MONITOR))

    [warning] = published_warnings(events_function_scope)
    assert "'DB reactor utilization'" in warning["message"]
    assert warning["exception"] == "monitor is down"
    assert {"DB CPU max", "Loader CPU max"} <= set(metrics)
    assert not any(column.startswith("DB reactor utilization") for column in metrics)


def test_step_resource_usage_reports_the_queries_skipped_after_a_silent_monitor_once(
    monkeypatch, events_function_scope
):
    use_prometheus(monkeypatch, FakePrometheus({}, failing=(CPU_QUERY,), error=requests.ConnectionError))

    assert step_resource_usage(fake_test(monitors=MONITOR)) == {}

    # The failed query, then all the queries not sent
    failed, skipped = published_warnings(events_function_scope)
    assert "'DB CPU', 'Loader CPU'" in failed["message"]
    assert failed["exception"] == "monitor is down"
    assert "'DB reactor utilization'" in skipped["message"]
    assert skipped["exception"] == "not sent: an earlier query couldn't reach the monitor: monitor is down"


def test_step_resource_usage_never_fails_the_test(monkeypatch, events_function_scope):
    def broken_prometheus(host, **kwargs):
        raise ConnectionError("monitor is down")

    monkeypatch.setattr("performance_regression_gradual_grow_throughput.PrometheusDBStats", broken_prometheus)

    assert step_resource_usage(fake_test(monitors=MONITOR)) == {}

    [warning] = published_warnings(events_function_scope)
    assert warning["source_method"] == "step_resource_usage"
    assert warning["message"] == "Failed to collect the resource usage of step unthrottled"
    assert warning["exception"] == "monitor is down"


def test_step_metric_columns_are_the_max_of_every_metric():
    units = {column.name: column.unit for column in STEP_METRIC_COLUMNS}
    assert list(units) == [f"{metric.column} max" for metric in ALL_STEP_METRICS]
    assert len(set(units)) == len(ALL_STEP_METRICS)  # no metric shares a column
    assert units["DB reactor utilization max"] == "%"
    assert units["Disk write IOPS max"] == "ops/s"
    assert units["I/O wait queries max"] == "ms"
    assert units["Write timeouts max"] == ""


def test_run_step_records_the_load_time_without_the_decorator_work(monkeypatch):
    clock = iter([100.0, 1900.0])
    monkeypatch.setattr(steps_test.time, "time", lambda: next(clock))
    test = SimpleNamespace(
        log=MagicMock(),
        run_stress_thread=MagicMock(return_value=SimpleNamespace(hdr_tags=["WRITE-rt"])),
        get_stress_results=MagicMock(return_value=[{"op rate": "1000"}]),
    )

    steps_test.PerformanceRegressionPredefinedStepsTest.run_step(
        test, stress_cmds=["cassandra-stress write duration=$duration"], step_params={}, step_duration="30m"
    )

    assert (test._step_load_start, test._step_load_end) == (100.0, 1900.0)


def test_run_step_records_the_load_end_of_a_failed_load(monkeypatch):
    clock = iter([100.0, 700.0])
    monkeypatch.setattr(steps_test.time, "time", lambda: next(clock))
    test = SimpleNamespace(
        log=MagicMock(),
        run_stress_thread=MagicMock(return_value=SimpleNamespace(hdr_tags=["WRITE-rt"])),
        get_stress_results=MagicMock(side_effect=RuntimeError("stress failed")),
    )

    with pytest.raises(RuntimeError, match="stress failed"):
        steps_test.PerformanceRegressionPredefinedStepsTest.run_step(
            test, stress_cmds=["cassandra-stress write duration=$duration"], step_params={}, step_duration="30m"
        )

    # Set before the decorator's post-processing, not left for the caller to take after it
    assert (test._step_load_start, test._step_load_end) == (100.0, 700.0)


@pytest.mark.parametrize("request_timeout", [None, 30])
def test_prometheus_requests_use_the_request_timeout(monkeypatch, request_timeout):
    session = MagicMock()
    session.get.return_value.content = b'{"status": "success", "data": {}}'
    monkeypatch.setattr(PrometheusDBStats, "_create_session", staticmethod(lambda: session))
    monkeypatch.setattr(PrometheusDBStats, "get_configuration", lambda self: {})

    PrometheusDBStats(host="10.9.9.9", request_timeout=request_timeout).request(url="http://10.9.9.9:9090/api")

    assert session.get.call_args.kwargs["timeout"] == request_timeout
