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
# Copyright (c) 2023 ScyllaDB
from __future__ import annotations

import json
import logging
import time
from collections import defaultdict
from datetime import datetime, timezone
from functools import cached_property
import re
from typing import Any, TYPE_CHECKING
from itertools import count
from dataclasses import dataclass

import yaml
from cachetools import cached, TTLCache
from argus.client.generic_result import StaticGenericResultTable, ColumnMetadata, ResultType, Status

if TYPE_CHECKING:
    from sdcm.cluster import BaseNode

from sdcm.paths import SCYLLA_YAML_PATH
from sdcm.remote import RemoteCmdRunner
from sdcm.test_config import TestConfig
from sdcm.utils.curl import curl_with_retry
from sdcm.utils.decorators import retrying
from sdcm.utils.metaclasses import Singleton
from sdcm.argus_results import submit_results_to_argus

LOGGER = logging.getLogger(__name__)

# Used for estimating when data is not available
_I4I_LARGE_BASELINE_THROUGHPUT_MB_PER_SEC = 69
_I4I_LARGE_SHARD_COUNT = 2


<<<<<<< HEAD
def convert_to_mb(value) -> int:
    pattern = re.compile(r"^(\d+(\.\d+)?) *([KMGT]?B)$")
    match = pattern.match(value)
    if match:
        number = float(match.group(1))
        suffix = match.group(3)
        match suffix:
            case "B":
                number /= 1024 * 1024
            case "KB":
                number /= 1024
            case "GB":
                number *= 1024
            case "TB":
                number *= 1024 * 1024
            case "PB":
                number *= 1024 * 1024 * 1024
        return int(number)
    raise ValueError(f"Couldn't parse value {value} to MB")
||||||| parent of 993e36cdf (fix(adaptive_timeouts): size the cleanup timeout on the vnode rewrite)
BINARY_PREFIX_EXPONENTS = {"K": 1, "M": 2, "G": 3, "T": 4, "P": 5}
NODETOOL_SIZE_PATTERN = re.compile(rf"^(\d+(?:\.\d+)?) *(?:bytes|B|([{''.join(BINARY_PREFIX_EXPONENTS)}])i?B)$")


def nodetool_size_to_mb(value) -> int:
    """Convert a nodetool size such as "6.50 GiB", "100.00 GB" or "512 bytes" to MiB.

    nodetool divides by 1024 for the IEC labels (KiB, GiB) and the legacy labels (KB, GB) alike.
    """
    match = NODETOOL_SIZE_PATTERN.match(value)
    if not match:
        raise ValueError(f"Couldn't parse value {value} to MB")
    number, prefix = match.groups()
    return int(float(number) * 1024 ** (BINARY_PREFIX_EXPONENTS.get(prefix, 0) - 2))
=======
VNODE_KEYSPACES_URL = "http://localhost:10000/storage_service/keyspaces?type=non_local_strategy&replication=vnodes"
KEYSPACE_LABEL_PATTERN = re.compile(r'ks="([^"]*)"')

BINARY_PREFIX_EXPONENTS = {"K": 1, "M": 2, "G": 3, "T": 4, "P": 5}
NODETOOL_SIZE_PATTERN = re.compile(rf"^(\d+(?:\.\d+)?) *(?:bytes|B|([{''.join(BINARY_PREFIX_EXPONENTS)}])i?B)$")


def nodetool_size_to_mb(value) -> int:
    """Convert a nodetool size such as "6.50 GiB", "100.00 GB" or "512 bytes" to MiB.

    nodetool divides by 1024 for the IEC labels (KiB, GiB) and the legacy labels (KB, GB) alike.
    """
    match = NODETOOL_SIZE_PATTERN.match(value)
    if not match:
        raise ValueError(f"Couldn't parse value {value} to MB")
    number, prefix = match.groups()
    return int(float(number) * 1024 ** (BINARY_PREFIX_EXPONENTS.get(prefix, 0) - 2))
>>>>>>> 993e36cdf (fix(adaptive_timeouts): size the cleanup timeout on the vnode rewrite)


class NodeLoadInfoService:
    """
    Service to get information about node load through running commands on node like getting metrics from localhost:9180/9100,
    nodetool status, uptime (load), vmstat (disk utilization). Command responses are cached for some time to avoid too much requests.
    """

    def __init__(self, remoter: RemoteCmdRunner, name: str, scylla_version: str, node_idx: str):
        self.remoter = remoter
        self._name = name
        self._scylla_version = scylla_version
        self.node_idx = node_idx

    @cached_property
    def _io_properties(self):
        return yaml.safe_load(self.remoter.run("cat /etc/scylla.d/io_properties.yaml", verbose=False).stdout)

    @cached_property
    def _scylla_yaml(self) -> dict:
        return yaml.safe_load(self.remoter.run(f"cat {SCYLLA_YAML_PATH}", verbose=False).stdout) or {}

    @cached(cache=TTLCache(maxsize=1024, ttl=300))
    def _cf_stats(self, keyspace):
        pass

    @cached(cache=TTLCache(maxsize=1024, ttl=300))
    def _get_nodetool_info(self):
        return self.remoter.run("nodetool info", verbose=False).stdout

    @cached(cache=TTLCache(maxsize=1024, ttl=60))
    def _get_node_load(self) -> tuple[float, float, float]:
        try:
            metrics = self._get_node_exporter_metrics()
            load_1 = float(metrics["node_load1"])
            load_5 = float(metrics["node_load5"])
            load_15 = float(metrics["node_load15"])
            return load_1, load_5, load_15
        except Exception as exc:  # noqa: BLE001
            LOGGER.debug("Couldn't get node load from prometheus metrics. Error: %s", exc)
            # fallback to uptime
            load_1, load_5, load_15 = self.remoter.run("uptime").stdout.split("load average: ")[1].split(",")
            return float(load_1), float(load_5), float(load_15)

    def get_node_boot_time_seconds(self) -> float:
        metrics = self._get_node_exporter_metrics()
        mem_available = float(metrics["node_boot_time_seconds"])
        return mem_available

    @retrying(n=5, sleep_time=1, allowed_exceptions=(ValueError,))
    def _get_metrics(self, port):
        metrics = self.remoter.run(
            curl_with_retry(f"http://localhost:{port}/metrics", retry=0, silent=True), verbose=False
        ).stdout
        metrics_dict = {}
        for line in metrics.splitlines():
            if line and not line.startswith("#"):
                try:
                    key, value = line.rsplit(" ", 1)
                    metrics_dict[key] = value
                except ValueError:
                    LOGGER.debug("Couldn't parse line: %s", line)
        return metrics_dict

    @cached(cache=TTLCache(maxsize=1024, ttl=60))
    def _get_scylla_metrics(self):
        return self._get_metrics(port=9180)

    @cached(cache=TTLCache(maxsize=1024, ttl=60))
    def _get_node_exporter_metrics(self):
        return self._get_metrics(port=9100)

    @property
    def node_data_size_mb(self) -> int:
        for line in self._get_nodetool_info().splitlines():
            if line.startswith("Load"):
                return convert_to_mb(line.split(":")[1].strip())
        raise ValueError("Couldn't find Load in nodetool info response")

    @property
    def vnodes_data_size_mb(self) -> int:
        """Live data size of the vnode keyspaces in MB, the only ones 'nodetool cleanup' processes.

        Falls back to the whole node data size when Scylla exports no per-table metrics,
        or when the vnode keyspaces can't be listed.
        """
        live_disk_space = [
            (KEYSPACE_LABEL_PATTERN.search(key), float(value))
            for key, value in self._get_scylla_metrics().items()
            if key.startswith("scylla_column_family_live_disk_space{")
        ]
        if not live_disk_space:
            return self.node_data_size_mb
        # -f: an error body would parse as no vnode keyspaces, and give a vnodes node the flush-only timeout
        keyspaces_cmd = curl_with_retry(f"'{VNODE_KEYSPACES_URL}'", retry=0, max_time=60, fail_early=True, silent=True)
        try:
            keyspaces = json.loads(self.remoter.run(keyspaces_cmd, verbose=False).stdout)
        except Exception:  # noqa: BLE001
            LOGGER.warning(
                "Couldn't list the vnode keyspaces of %s, using its whole data size", self._name, exc_info=True
            )
            return self.node_data_size_mb
        return int(sum(size for ks, size in live_disk_space if ks and ks.group(1) in keyspaces) / 1024**2)

    @property
    def node_disk_size_mb(self) -> int:
        """Total filesystem size of /var/lib/scylla in MB, sourced from node_exporter metrics.

        Tries the current metric name (node_filesystem_size_bytes) first, then falls back to
        the legacy name (node_filesystem_size) for older node_exporter versions.

        Returns:
            int: Total disk size in MB.

        Raises:
            ValueError: If neither metric is found for the /var/lib/scylla mountpoint.
        """
        metrics = self._get_node_exporter_metrics()
        for prefix in ("node_filesystem_size_bytes", "node_filesystem_size"):
            for key, value in metrics.items():
                if key.startswith(prefix) and 'mountpoint="/var/lib/scylla"' in key:
                    return convert_to_mb(f"{int(float(value))} B")
        raise ValueError("Couldn't find node_filesystem_size_bytes for /var/lib/scylla in node_exporter metrics")

    @property
    def cpu_load_5(self) -> float:
        return self._get_node_load()[1]

    @cached_property
    def shards_count(self) -> int:
        return len([key for key in self._get_scylla_metrics() if key.startswith("scylla_lsa_free_space")])

    @cached_property
    def scheduler_regex(self) -> re.compile:
        return re.compile(r".*group=\"(?P<group>.*)\",shard=\"(?P<shard>\d+)")

    def scylla_scheduler_shares(self) -> dict:
        """Output example: {"sl:sl200": [200, 200], "sl:default": [1000, 1000]}"""
        scheduler_group_shares = defaultdict(list)
        all_metrics = self._get_metrics(port=9180)
        for key, value in all_metrics.items():
            if key.startswith("scylla_scheduler_shares"):
                try:
                    match = self.scheduler_regex.match(key)
                    try:
                        scheduler_group_shares[match.groups()[0]].append(int(value.split(".")[0]))
                    except ValueError as details:
                        LOGGER.error("Failed to to convert value %s to integer. Error: %s", value, details)
                except AttributeError as error:
                    LOGGER.error("Failed to match metric: %s. Error: %s", key, error)

        return scheduler_group_shares

    @cached_property
    def read_bandwidth_mb(self) -> float:
        """Based on io_properties.yaml in MB/s"""
        return self._io_properties["disks"][0]["read_bandwidth"] / 1024 / 1024

    @cached_property
    def write_bandwidth_mb(self) -> float:
        """Based on io_properties.yaml in MB/s"""
        return self._io_properties["disks"][0]["write_bandwidth"] / 1024 / 1024

    @cached_property
    def read_iops(self) -> float:
        return self._io_properties["disks"][0]["read_iops"]

    @cached_property
    def write_iops(self) -> float:
        return self._io_properties["disks"][0]["write_iops"]

    @property
    def expected_throughput(self) -> float:
        """Expected streaming throughput in MB/s.

        Returns stream_io_throughput_mb_per_sec from scylla.yaml if the value is set and
        non-zero, otherwise estimates by scaling the baseline throughput of an i4i.large
        instance (69 MB/s) by the ratio of shards on this node to the 2 shards on that
        baseline instance: 69 / 2 * shards_count.
        """
        throughput = self._scylla_yaml.get("stream_io_throughput_mb_per_sec") or 0
        if throughput:
            return float(throughput)
        return _I4I_LARGE_BASELINE_THROUGHPUT_MB_PER_SEC / _I4I_LARGE_SHARD_COUNT * self.shards_count

    def as_dict(self):
        return {
            "node_name": self._name,
            "node_idx": self.node_idx,
            "cpu_load_5": self.cpu_load_5,
            "shards_count": self.shards_count,
            "read_bandwidth_mb": self.read_bandwidth_mb,
            "write_bandwidth_mb": self.write_bandwidth_mb,
            "read_iops": self.read_iops,
            "write_iops": self.write_iops,
            "node_data_size_mb": self.node_data_size_mb,
            "node_disk_size_mb": self.node_disk_size_mb,
            "expected_throughput": self.expected_throughput,
            "scylla_version": self._scylla_version,
        }


class AdaptiveTimeoutStore(metaclass=Singleton):
    """Class for storing metrics and other info related to adaptive timeouts.

    Used for future reference/node operations time tracking and calculations optimization.
    """

    def store(
        self,
        metrics: dict[str, Any],
        operation: str,
        duration: int | float,
        timeout: int,
        timeout_occurred: bool,
        hard_timeout: int | float | None = None,
    ) -> None:
        pass

    def get(self, operation: str | None, timeout_occurred: bool = False):
        pass


@dataclass
class ArgusAdaptiveTimeoutResult:
    """Dataclass to hold adaptive timeout results for Argus submission."""

    operation: str
    duration: int
    timeout: int
    hard_timeout: int | None
    timeout_occurred: bool
    end_time: str
    metrics: dict[str, Any]


class AdaptiveTimeoutResultsTable(StaticGenericResultTable):
    def __init__(self, operation):
        super().__init__(name=f"{operation} - Timeout Statistics")

    class Meta:
        description = "measurement of specific operation timeouts (ex. decommission, adding nodes etc.)"
        columns = [
            ColumnMetadata(name="duration", unit="HH:MM:SS", type=ResultType.DURATION, higher_is_better=False),
            ColumnMetadata(name="timeout", unit="HH:MM:SS", type=ResultType.DURATION),
            ColumnMetadata(name="hard_timeout", unit="HH:MM:SS", type=ResultType.DURATION),
            ColumnMetadata(name="end_time", unit="", type=ResultType.TEXT),
            ColumnMetadata(name="cpu_load_5", unit="%", type=ResultType.FLOAT, visible=False),
            ColumnMetadata(name="shards_count", unit="", type=ResultType.INTEGER, visible=False),
            ColumnMetadata(name="read_bandwidth_mb", unit="MB/s", type=ResultType.FLOAT, visible=False),
            ColumnMetadata(name="write_bandwidth_mb", unit="MB/s", type=ResultType.FLOAT, visible=False),
            ColumnMetadata(name="read_iops", unit="op/s", type=ResultType.INTEGER, visible=False),
            ColumnMetadata(name="write_iops", unit="op/s", type=ResultType.INTEGER, visible=False),
            ColumnMetadata(name="node_data_size_mb", unit="MB", type=ResultType.INTEGER, visible=False),
            ColumnMetadata(name="node_disk_size_mb", unit="MB", type=ResultType.INTEGER, visible=False),
            ColumnMetadata(name="expected_throughput", unit="MB/s", type=ResultType.FLOAT, visible=False),
            ColumnMetadata(name="node_idx", unit="", type=ResultType.TEXT),
            ColumnMetadata(name="is_tablets", unit="", type=ResultType.TEXT),
        ]


class ArgusAdaptiveTimeoutStore(AdaptiveTimeoutStore):
    """Report adaptive timeout results to Argus."""

    def __init__(self):
        self.test_config = TestConfig()
        self.cycle_counters = defaultdict(count)

    def send_adaptive_timeout_results_to_argus(self, result: ArgusAdaptiveTimeoutResult):
        """Send adaptive timeout results to Argus."""
        if not self.test_config.argus_client_ready():
            LOGGER.warning("Will not submit to argus - no client initialized")
            return
        argus_client = self.test_config.argus_client()

        cycle = next(self.cycle_counters[result.operation]) + 1
        table = AdaptiveTimeoutResultsTable(operation=result.operation)
        table.add_result(
            column="duration",
            row=f"#{cycle}",
            value=result.duration,
            status=Status.PASS if not result.timeout_occurred else Status.ERROR,
        )
        table.add_result(column="timeout", row=f"#{cycle}", value=result.timeout, status=Status.UNSET)
        if result.hard_timeout is not None:
            table.add_result(column="hard_timeout", row=f"#{cycle}", value=result.hard_timeout, status=Status.UNSET)
        table.add_result(column="end_time", row=f"#{cycle}", value=result.end_time, status=Status.UNSET)
        table.add_result(
            column="cpu_load_5", row=f"#{cycle}", value=result.metrics.get("cpu_load_5"), status=Status.UNSET
        )
        table.add_result(
            column="shards_count", row=f"#{cycle}", value=result.metrics.get("shards_count"), status=Status.UNSET
        )
        table.add_result(
            column="read_bandwidth_mb",
            row=f"#{cycle}",
            value=result.metrics.get("read_bandwidth_mb"),
            status=Status.UNSET,
        )
        table.add_result(
            column="write_bandwidth_mb",
            row=f"#{cycle}",
            value=result.metrics.get("write_bandwidth_mb"),
            status=Status.UNSET,
        )
        table.add_result(
            column="read_iops", row=f"#{cycle}", value=result.metrics.get("read_iops"), status=Status.UNSET
        )
        table.add_result(
            column="write_iops", row=f"#{cycle}", value=result.metrics.get("write_iops"), status=Status.UNSET
        )
        table.add_result(
            column="node_data_size_mb",
            row=f"#{cycle}",
            value=result.metrics.get("node_data_size_mb"),
            status=Status.UNSET,
        )
        table.add_result(
            column="node_disk_size_mb",
            row=f"#{cycle}",
            value=result.metrics.get("node_disk_size_mb"),
            status=Status.UNSET,
        )
        table.add_result(
            column="expected_throughput",
            row=f"#{cycle}",
            value=result.metrics.get("expected_throughput"),
            status=Status.UNSET,
        )
        table.add_result(column="node_idx", row=f"#{cycle}", value=result.metrics.get("node_idx"), status=Status.UNSET)
        if "tablets_enabled" in result.metrics:
            table.add_result(
                column="is_tablets", row=f"#{cycle}", value=str(result.metrics["tablets_enabled"]), status=Status.UNSET
            )

        logging.debug("Submitting adaptive timeout results to Argus: %s", table.as_dict())
        submit_results_to_argus(argus_client, table)

    def store(
        self,
        metrics: dict[str, Any],
        operation: str,
        duration: float,
        timeout: float,
        timeout_occurred: bool,
        hard_timeout: float | None = None,
    ):
        result = ArgusAdaptiveTimeoutResult(
            operation=operation,
            duration=int(duration),
            timeout=int(timeout),
            hard_timeout=int(hard_timeout) if hard_timeout is not None else None,
            timeout_occurred=timeout_occurred,
            end_time="N/A",
            metrics=metrics.copy(),
        )
        try:
            result.end_time = datetime.fromtimestamp(time.time(), tz=timezone.utc).strftime("%H:%M:%S")
        except ValueError:
            pass

        self.send_adaptive_timeout_results_to_argus(result)

    def get(self, operation: str | None, timeout_occurred: bool | None = None):
        # TODO: we don't have yet API to get measurements from Argus
        # TODO: also adaptive_timeout decorator isn't reading measurements yet...
        pass


class NodeLoadInfoServices(metaclass=Singleton):
    """Cache for NodeLoadInfoService instances."""

    def __init__(self):
        self._services: dict[str, NodeLoadInfoService] = {}

    def get(self, node: BaseNode) -> NodeLoadInfoService:  # noqa: F821
        if node not in self._services:
            self._services[node.name] = NodeLoadInfoService(
                node.remoter, node.name, node.scylla_version_detailed, node_idx=str(getattr(node, "node_index", ""))
            )
        if self._services[node.name].remoter != node.remoter:
            self._services[node.name] = NodeLoadInfoService(
                node.remoter, node.name, node.scylla_version_detailed, node_idx=str(getattr(node, "node_index", ""))
            )
        return self._services[node.name]
