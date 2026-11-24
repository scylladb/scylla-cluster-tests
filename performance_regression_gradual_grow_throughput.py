import json
import math
import pathlib
import statistics
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from enum import Enum
from typing import List, Union
from urllib.parse import quote

import requests

from argus.client.base import ArgusClientError
from argus.client.generic_result import Status
from performance_regression_test import PerformanceRegressionTest
from sdcm.argus_results import (
    LATENCY_ERROR_THRESHOLDS,
    PerfStatResult,
    send_best_throughput_result_to_argus,
    send_goodput_results_to_argus,
)
from sdcm.cluster import SCYLLA_DIR
from sdcm.sct_events import Severity
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.stress_thread import CassandraStressThread
from sdcm.utils.common import skip_optional_stage
from sdcm.utils.curl import curl_with_retry
from sdcm.utils.dataset_sizing import (
    GB,
    GIB,
    DatasetScale,
    DatasetSizingConfig,
    NodeSize,
    catalog_node_size,
    dataset_scale,
    scale_dataset_params,
    split_stress_commands,
)
from sdcm.utils.decorators import latency_calculator_decorator
from sdcm.utils.latency import (
    BestThroughputStep,
    analyze_hdr_percentiles,
    calculate_latency,
    find_best_throughput,
    p99_violations,
    step_latency,
)
from sdcm.utils.overload import MIN_ATTEMPTED_RATIO, GoodputResult, OverloadConfig, goodput_result
from sdcm.utils.rate_search import (
    ERROR_STOP_KINDS,
    NO_RESULT_STOP_KINDS,
    RateRepeat,
    RateSearch,
    RateSearchConfig,
    in_flight_for,
)

# SCT-1750: same instructions per op but more cycles means a slower host under the node,
# more instructions per op means scylla does more work per op. Few events, so they share the counters less.
PERF_STAT_EVENTS = ("cycles", "instructions", "cache-misses")
PERF_STAT_SECONDS = 60
# measure once the step's load has settled, not while the stress clients ramp up
PERF_STAT_WARMUP_SECONDS = 300
# requests_served counts only the CQL requests the node coordinated; the local reads and writes also count
# the replica work it does for the other coordinators, so a node the client routes less to isn't inflated
REQUESTS_SERVED = "scylla_transport_requests_served"
LOCAL_OPS = ("scylla_database_total_reads", "scylla_database_total_writes")
METRICS_CMD = (
    curl_with_retry("http://localhost:9180/metrics", retry=0, silent=True, max_time=20)
    + f" | grep -E '^({'|'.join((REQUESTS_SERVED, *LOCAL_OPS))})[{{ ]'"
)
# total_reads has one series per reader semaphore class; streaming (tablet migration, repair) and system reads
# aren't the workload, and would inflate one node's local ops
NOT_WORKLOAD_CLASSES = ('class="streaming"', 'class="system"')
# every remote call has a timeout, so one stuck node can't hold the step's perf_stat.result()
NODE_CMD_TIMEOUT = 30
# verdict thresholds, in % from the step's median node (the median, so one bad node doesn't pull the baseline)
MORE_WORK_PCT = 5
SLOWER_HOST_PCT = 5
SAME_WORK_PCT = 3


def parse_metric_totals(metrics: str) -> dict[str, int]:
    """{metric: sum over all shards and workload classes}, from the lines of Scylla's /metrics."""
    totals = {}
    for line in metrics.splitlines():
        if line.strip() and not any(label in line for label in NOT_WORKLOAD_CLASSES):
            name = line.split("{", 1)[0].split(" ", 1)[0]
            totals[name] = totals.get(name, 0) + float(line.rsplit(" ", 1)[1])
    return {name: int(total) for name, total in totals.items()}


def parse_perf_stat(output: str) -> dict[str, tuple[float, float]]:
    """{event: (count, % of the time it was counted)} from `perf stat -x,` output.

    perf prints `<not supported>` or `<not counted>` for an event it cannot count; it is left out.
    """
    counters = {}
    for line in output.splitlines():
        fields = line.split(",")
        if len(fields) < 5 or fields[2] not in PERF_STAT_EVENTS:
            continue
        try:
            counters[fields[2]] = (float(fields[0]), float(fields[4]))
        except ValueError:
            continue
    return counters


def perf_stat_per_op(
    counters: dict[str, tuple[float, float]], local_ops: int, requests: int, seconds: float
) -> dict | None:
    """One node's counters per local read/write (its own work), or None when there is nothing to divide."""
    if local_ops <= 0 or seconds <= 0 or not counters.get("cycles", (0,))[0] or "instructions" not in counters:
        return None
    instructions, cycles = counters["instructions"][0], counters["cycles"][0]
    row = {
        "local ops/s": local_ops / seconds,
        "instr / op": instructions / local_ops,
        "cycles / op": cycles / local_ops,
        "IPC": instructions / cycles,
        "coordinated req/s": requests / seconds,
        "counted": min(percent for _, percent in counters.values()),
    }
    if "cache-misses" in counters:
        row["cache-misses / op"] = counters["cache-misses"][0] / local_ops
    return row


def add_verdicts(per_node: dict[str, dict]) -> dict[str, dict]:
    """Adds each node's distance from the step's median node, in %, and what it points at."""
    if not per_node:
        return per_node
    median = {key: statistics.median(row[key] for row in per_node.values()) for key in ("instr / op", "cycles / op")}
    for row in per_node.values():
        instr = row["instr vs median"] = 100 * (row["instr / op"] / median["instr / op"] - 1)
        cycles = row["cycles vs median"] = 100 * (row["cycles / op"] / median["cycles / op"] - 1)
        if instr > MORE_WORK_PCT:
            row["verdict"] = "more work"
        elif cycles > SLOWER_HOST_PCT and abs(instr) <= SAME_WORK_PCT:
            row["verdict"] = "slower host"
        else:
            row["verdict"] = "OK"
    return per_node


class CSPopulateDistribution(Enum):
    GAUSS = "gauss"
    UNIFORM = "uniform"


@dataclass
class Workload:
    workload_type: str
    cs_cmd_tmpl: list
    cs_cmd_warm_up: list | None
    num_threads: Union[List[int], int]
    throttle_steps: list
    preload_data: bool
    drop_keyspace: bool
    wait_no_compactions: bool
    step_duration: str
    prepare_schema: bool
    test_keyspace: str = ""
    test_table: str = ""

    def __post_init__(self):
        if isinstance(self.num_threads, int):
            # If only one thread count is provided, convert it to a list
            self.num_threads = [self.num_threads]

        # Normalize throttle_steps to dict format for internal use
        # Convert string/int steps to dict: '100000' -> {rate: '100000'}
        normalized_steps = []
        for step in self.throttle_steps:
            if isinstance(step, dict):
                normalized_steps.append(step)
            elif isinstance(step, (str, int)):
                # String or int throttle value - convert to dict with rate only
                normalized_steps.append({"rate": str(step) if isinstance(step, int) else step})
            else:
                # Should not happen due to validation, but handle gracefully
                normalized_steps.append({"rate": str(step)})
        self.throttle_steps = normalized_steps


def is_latte_command(stress_cmd: Union[str, list]) -> bool:
    """Check if stress command(s) use latte tool.

    Args:
        stress_cmd: Single command string or list of command strings

    Returns:
        True if any command contains 'latte ' and ' run ', False otherwise
    """
    if isinstance(stress_cmd, str):
        stress_cmd = [stress_cmd]
    return any("latte " in cmd and " run " in cmd for cmd in stress_cmd)


class PerformanceRegressionPredefinedStepsTest(PerformanceRegressionTest):
    """
    This class presents new performance test that run gradual increased throughput steps.
    The test run steps with different throughput.
    Throughput of every step is fixed and defined hardcoded according to the load type (write, read
    and mixed). Last step is unthrottled.
    Latency for every step is received from cassandra-stress HDR file and reported in Argus and email.
    """

    def setUp(self):
        super().setUp()
        self.CLUSTER_SIZE = sum(self.params.get("n_db_nodes"))
        self.REPLICATION_FACTOR = 3
        if sizing := DatasetSizingConfig.from_params(self.params.get("perf_dataset_sizing")):
            self.size_dataset(sizing)

    def size_dataset(self, sizing: DatasetSizingConfig) -> DatasetScale:
        """Scale the stress commands' datasets to the smallest DB node's RAM and data disk."""
        sizes = [self.node_size(node) for node in self.db_cluster.data_nodes]
        ram_bytes = min(size.ram_bytes for size in sizes)
        disk_bytes = min(size.disk_bytes for size in sizes)
        scale = dataset_scale(ram_bytes=ram_bytes, disk_bytes=disk_bytes, config=sizing)
        self.log.info(
            "Dataset sized for %.1f GiB RAM and %.0f GB data disk (reference %s): scale x%s for RAM, x%s for disk, "
            "x%s for the preload and disk reads",
            ram_bytes / GIB,
            disk_bytes / GB,
            sizing.reference_instance_type,
            float(scale.ram),
            float(scale.disk),
            float(scale.preload),
        )
        if scale.preload < scale.ram:
            self.log.warning(
                "The data disk limits the preload to x%s while RAM is x%s: disk-only reads cover less data per GiB "
                "of RAM than on the reference instance type, so more of them may hit the cache",
                float(scale.preload),
                float(scale.ram),
            )
        for param, commands in scale_dataset_params(self.params, scale).items():
            self.log.debug("Sized %s: %s", param, commands)
            self.params[param] = commands
        return scale

    def node_size(self, node) -> NodeSize:
        """A DB node's RAM and data disk: its instance type's from the instance catalog, else measured on the node.

        The catalog gives the reference instance type and the node the same nominal sizes, so a node of the
        reference type gets the test-case's dataset exactly. A type the catalog doesn't size (docker, a network
        data volume) is measured. With an additional data volume (data_volume_disk_num, gce_pd_standard_disk_size_db)
        Scylla's data is on that volume, not on the type's local disk, so the data disk is measured.
        """
        if size := catalog_node_size(node.db_node_instance_type):
            if not self.db_cluster.is_additional_data_volume_used():
                return size
            self.log.info(
                "%s keeps its data on an additional volume, not on the local disk of its instance type, so its data "
                "disk is measured",
                node.name,
            )
            return NodeSize(ram_bytes=size.ram_bytes, disk_bytes=self._node_data_disk_bytes(node))
        self.log.info("The instance catalog has no size for %s, so its RAM and data disk are measured", node.name)
        return NodeSize(ram_bytes=self._node_memory_bytes(node), disk_bytes=self._node_data_disk_bytes(node))

    @staticmethod
    def _node_memory_bytes(node) -> int:
        return int(node.remoter.run("awk '/^MemTotal:/ {print $2}' /proc/meminfo").stdout.strip()) * 1024

    @staticmethod
    def _node_data_disk_bytes(node) -> int:
        return int(node.remoter.run(f"df -B1 --output=size {SCYLLA_DIR} | tail -1").stdout.strip())

    def throttle_steps(self, workload_type):
        if self.rate_search_config(workload_type):
            # The rate search picks every step at run time.
            return []
        throttle_steps = self.params["perf_gradual_throttle_steps"]
        if workload_type not in throttle_steps:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"Throttle steps for '{workload_type}' test is not defined in "
                f"'perf_gradual_throttle_steps' parameter",
                severity=Severity.CRITICAL,
            ).publish()
        return throttle_steps[workload_type]

    def get_num_threads_for_workload(self, workload_type):
        """
        Get num_threads for a workload type.

        First tries to extract threads from perf_gradual_throttle_steps dict entries.
        Falls back to perf_gradual_threads if throttle steps contain only rate values.

        Args:
            workload_type: The workload type (read, write, mixed, etc.)

        Returns:
            List of thread counts or single thread count
        """
        if self.rate_search_config(workload_type):
            # The rate search picks every step's threads at run time.
            return []
        throttle_steps = self.throttle_steps(workload_type)

        # Check if any throttle step has threads defined (dict format)
        threads_from_steps = []
        has_threads_in_steps = False

        for step in throttle_steps:
            if isinstance(step, dict) and "threads" in step:
                threads_from_steps.append(step["threads"])
                has_threads_in_steps = True
            else:
                # Step is string/int (rate only) - will need fallback
                threads_from_steps.append(None)

        if has_threads_in_steps:
            # At least some steps have threads defined
            # For steps without threads, use perf_gradual_threads as fallback
            perf_gradual_threads = self.params.get("perf_gradual_threads")
            fallback_threads = perf_gradual_threads[workload_type] if perf_gradual_threads else None

            result = [
                thread_count if thread_count is not None else fallback_threads for thread_count in threads_from_steps
            ]
            if any(t is None for t in result):
                raise ValueError(
                    f"Some steps for '{workload_type}' lack 'threads' and no perf_gradual_threads fallback is defined"
                )
            return result
        else:
            # No steps have threads - use perf_gradual_threads parameter
            return self.params["perf_gradual_threads"][workload_type]

    def step_duration(self, workload_type):
        step_duration = self.params["perf_gradual_step_duration"]
        if workload_type not in step_duration:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"Step duration for '{workload_type}' test is not defined in "
                f"'perf_gradual_step_duration' parameter",
                severity=Severity.CRITICAL,
            ).publish()
        return step_duration[workload_type]

    def get_test_table_name(self, stress_cmds) -> (str, str):
        """Resolve keyspace and table name for a stress command.

        For all stress tools (cassandra-stress, scylla-bench, cql-stress-cassandra-stress)
        the values are read from ``perf_stress_keyspace`` / ``perf_stress_table`` SCT config options.

        For latte commands the values are first looked up in ``perf_stress_keyspace`` /
        ``perf_stress_table``, then in ``latte_schema_parameters`` (``keyspace`` / ``table`` keys).
        """
        stress_cmd = stress_cmds[0]
        stress_tool = stress_cmd.split(" ")[0]

        keyspace = self.params.get("perf_stress_keyspace") or ""
        table = self.params.get("perf_stress_table") or ""

        if is_latte_command(stress_cmd) and (not keyspace or not table):
            if latte_schema_parameters := self.params.get("latte_schema_parameters"):
                if not keyspace:
                    keyspace = latte_schema_parameters.get("keyspace", "")
                if not table:
                    table = latte_schema_parameters.get("table", "")

        if not keyspace:
            raise ValueError(
                f"'perf_stress_keyspace' (or 'latte_schema_parameters.keyspace' for latte) is required for "
                f"'{stress_tool}' gradual performance tests. Please add it to your test YAML configuration."
            )
        if not table:
            raise ValueError(
                f"'perf_stress_table' (or 'latte_schema_parameters.table' for latte) is required for "
                f"'{stress_tool}' gradual performance tests. Please add it to your test YAML configuration."
            )
        return keyspace, table

    def test_mixed_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a mixed workload with gradual increase load
        """
        workload_type = "mixed"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_m"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_m"),
            cs_cmd_warm_up=self.params.get("stress_cmd_cache_warmup"),
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(workload=workload, test_name="test_mixed_gradual_increase_load (read:50%,write:50%)")

    def test_write_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a write workload with gradual increase load
        """
        workload_type = "write"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_w"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_w"),
            cs_cmd_warm_up=None,
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=bool(self.params.get("perf_gradual_write_preload_data")),
            drop_keyspace=True,
            wait_no_compactions=False,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=True,
        )
        self._base_test_workflow(workload=workload, test_name="test_write_gradual_increase_load (100% writes)")

    def test_read_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a read workload with gradual increase load
        """
        workload_type = "read"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_r"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_r"),
            cs_cmd_warm_up=self.params.get("stress_cmd_cache_warmup"),
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(workload=workload, test_name="test_read_gradual_increase_load (100% reads)")

    def test_read_disk_only_gradual_increase_load(self):
        """
        Test steps:

        1. Run a write workload as a preparation
        2. Run a read workload with gradual increase load that reads data only from disk (no cache hits)
        """
        workload_type = "read_disk_only"
        keyspace, table = self.get_test_table_name(self.params.get("stress_cmd_read_disk"))
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_read_disk"),
            cs_cmd_warm_up=None,
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            test_keyspace=keyspace,
            test_table=table,
            prepare_schema=False,
        )
        self._base_test_workflow(
            workload=workload, test_name="test_read_disk_only_gradual_increase_load (100% reads from disk)"
        )

    def _base_test_workflow(self, workload: Workload, test_name):
        stress_num = 1  # TODO: fix it to support multiple stress cmds per loader node (useful for latte)
        num_loaders = len(self.loaders.nodes)
        if self.rate_search_config(workload.workload_type):
            workload = self.split_commands_per_loader(workload=workload, num_loaders=num_loaders)
        self.run_fstrim_on_all_db_nodes()
        # run a write workload as a preparation
        if workload.preload_data and not skip_optional_stage("perf_preload_data"):
            self.preload_data()
            self.run_post_prepare_cql(workload=workload)
            self.wait_no_compactions_running(n=400, sleep_time=120)
            # In the test_read performance test, we observed that even without any write operations, compactions were occurring.
            # These compactions are a result of tablet splits and can happen several minutes after the wait_no_compactions function
            # has finished.
            # To address this, we will now verify that no tablet splits or merges are active by checking the system.tablets table.
            # The new condition for system idleness requires the resize_type column to be 'none' for all relevant tablets for a
            # continuous period of three minutes.
            self.wait_for_no_tablets_splits()
            self.run_fstrim_on_all_db_nodes()

        self.run_gradual_increase_load(
            workload=workload, stress_num=stress_num, num_loaders=num_loaders, test_name=test_name
        )

    def split_commands_per_loader(self, workload: Workload, num_loaders: int) -> Workload:
        """Give the workload one stress command per loader, so every loader generates load whatever n_loaders is.

        The test-case's commands split their key range for 4 loaders. Round-robin runs extra commands on the same
        loaders and leaves extra loaders idle, and a throttled step divides its rate by the number of loaders, so on
        another loader count the range is split into one command per loader.
        """
        split = {}
        for field in ("cs_cmd_tmpl", "cs_cmd_warm_up"):
            if not (stress_cmds := getattr(workload, field)) or len(stress_cmds) == num_loaders:
                continue
            if (split_cmds := split_stress_commands(stress_cmds, num_loaders)) is None:
                if field == "cs_cmd_tmpl":
                    # A step's rate is divided by the loaders: with another number of measured commands, every
                    # step would offer a different rate than the search set, and fail or pass for the wrong reason.
                    raise ValueError(
                        f"Can't split the {len(stress_cmds)} measured commands of '{workload.workload_type}' into "
                        f"one per loader ({num_loaders} loaders): they differ in more than their key range. A rate "
                        "search needs one measured command per loader"
                    )
                self.log.warning(
                    "Can't split the %s commands of '%s' into one per loader (%s loaders): they differ in more than "
                    "their key range. Throttled steps assume one command per loader",
                    len(stress_cmds),
                    workload.workload_type,
                    num_loaders,
                )
                continue
            self.log.info(
                "Split the %s commands of '%s' into %s, one per loader: %s",
                len(stress_cmds),
                workload.workload_type,
                num_loaders,
                split_cmds,
            )
            split[field] = split_cmds
        return replace(workload, **split)

    def run_post_prepare_cql(self, workload):
        if post_prepare_cql_cmds := self.params.get("post_prepare_cql_cmds"):
            test_table = f"{workload.test_keyspace}.{workload.test_table}"
            matching_cmds = []
            for cmd in post_prepare_cql_cmds:
                if test_table not in cmd.lower():
                    self.log.error(
                        "Post prepare cql command '%s' does not match test table '%s', skipping it.",
                        cmd.lower(),
                        test_table,
                    )
                else:
                    matching_cmds.append(cmd)
            if matching_cmds:
                self.log.debug("Execute post prepare queries: %s", matching_cmds)
                self._run_cql_commands(matching_cmds)

    def preload_data(self, compaction_strategy=None):
        population_commands: list = self.params.get("prepare_write_cmd")

        self.log.info("Population c-s commands: %s", population_commands)
        # Check if it should be round_robin across loaders
        params = {}
        stress_queue = []
        if self.params.get("round_robin"):
            self.log.debug("Populating data using round_robin")
            params.update({"stress_num": 1, "round_robin": True})
        if compaction_strategy:
            self.log.debug("Next compaction strategy will be used %s", compaction_strategy)
            params["compaction_strategy"] = compaction_strategy

        for stress_cmd in population_commands:
            params.update(
                {
                    "stress_cmd": stress_cmd,
                    "duration": self.params.get("prepare_stress_duration"),
                }
            )
            # Run all stress commands
            params.update(dict(stats_aggregate_cmds=False))
            self.log.debug(f"RUNNING stress cmd: {stress_cmd}")
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            self.get_stress_results(queue=stress, store_results=False)

        self.log.info("Dataset has been populated")

    def prepare_schema(self, workload: Workload):
        if workload.prepare_schema and (prepare_stress_cmds := self.params.get("prepare_stress_cmd")):
            stress_queue = []
            for stress_cmd in prepare_stress_cmds:
                self.log.info("Preparing schema using command: %s", stress_cmd)
                params = {"stress_cmd": stress_cmd, "round_robin": True, "stats_aggregate_cmds": False}
                stress_queue.append(self.run_stress_thread(**params))

            for stress in stress_queue:
                self.get_stress_results(queue=stress, store_results=False)

            self.log.info("Schema has been prepared")
            self.run_post_prepare_cql(workload=workload)

    @staticmethod
    def _aggregate_ops_rate(results: list, num_loaders: int, num_commands: int) -> float:
        # round-robin: 1 cmd/loader, so sum == avg×loaders; additive: distinct cmds, so multiply by loaders.
        if not results:
            return 0.0

        def _op_rate(result):
            try:
                return float(result.get("op rate", 0) or 0)
            except TypeError, ValueError:
                return 0.0

        total = sum(_op_rate(r) for r in results)
        return total if num_commands == num_loaders else total * num_loaders

    @staticmethod
    def _failed_ops(results: list) -> int | None:
        """Failed operations of a step, from the stress tools' 'total errors'.

        Returns:
            The sum over the step's commands, or None when any command reported no count: a partial sum would
            undercount the attempted rate.
        """
        errors = []
        for result in results or []:
            try:
                errors.append(int(float(result["total errors"])))
            except KeyError, TypeError, ValueError:
                return None
        return sum(errors) if errors else None

    @staticmethod
    def _operation_time_s(results: list) -> int | None:
        """The longest 'total operation time' (HH:MM:SS) of a step's stress tools; None when no tool reported it."""
        times = []
        for result in results or []:
            try:
                hours, minutes, seconds = (int(part) for part in result["total operation time"].split(":"))
            except KeyError, AttributeError, ValueError:
                continue
            times.append(hours * 3600 + minutes * 60 + seconds)
        return max(times) if times else None

    def test_dual_engine_mixed_gradual_increase_load(self):
        """Run logstor (60%) and LSM (40%) Latte workloads together as one mixed workload.

        All four commands (logstor_write, logstor_read, lsm_write, lsm_read) run
        concurrently within the same gradual step, so what is measured is the combined
        60/40 distribution across both storage engines.  Argus reports one latency row
        per HDR tag (fn--logstor_write, fn--logstor_read, fn--lsm_write, fn--lsm_read)
        plus a summary row for the distribution as a whole.

        Test flow:
        1. Populate both tables (500M rows each, CL=ALL).  Both tables are created by the
           auto-schema call inside LatteStressThread.build_stress_cmd, which passes
           latte_schema_parameters (both engines' keyspace/table names) to 'latte schema'.
        2. Wait for compactions to quiesce.
        3. Run the mixed (write:30/read:70) gradual-throughput steps; per-engine rates are
           baked into each command via $logstor_write_rate / $lsm_read_rate / ... .

        Required config keys (provided by logstor_lsm_dual_60_40.yaml):
          stress_cmd_m - all four commands,
          perf_gradual_throttle_steps.dual_engine_mixed,
          perf_gradual_step_duration.dual_engine_mixed
        """
        workload_type = "dual_engine_mixed"
        # Each engine has its own keyspace/table, so there is no single "test table" here.
        # test_keyspace/test_table stay empty: they only feed drop_keyspace (disabled) and
        # run_post_prepare_cql (no post_prepare_cql_cmds in this config).
        workload = Workload(
            workload_type=workload_type,
            cs_cmd_tmpl=self.params.get("stress_cmd_m"),
            cs_cmd_warm_up=None,
            num_threads=self.get_num_threads_for_workload(workload_type),
            throttle_steps=self.throttle_steps(workload_type),
            preload_data=True,
            drop_keyspace=False,
            wait_no_compactions=True,
            step_duration=self.step_duration(workload_type),
            prepare_schema=False,
        )
        self._base_test_workflow(
            workload=workload, test_name="test_dual_engine_mixed_gradual_increase_load (logstor 60% / lsm 40%)"
        )

    def check_latency_during_steps(self, step):
        # TestConfig.latency_results_file() creates the file empty and only
        # latency_calculator_decorator ever fills it in, so it is still empty here whenever the
        # decorator failed to collect the results of the step. An empty file is not valid JSON:
        # read it the way the decorator itself does, to report the step without latencies rather
        # than fail the whole test on a JSONDecodeError that hides the original failure.
        # A step after one with results finds no file at all: processing those results removed it, and
        # TestConfig creates it only once. Read that as an empty file too.
        results_file = pathlib.Path(self.latency_results_file)
        latency_results = json.loads(
            (results_file.read_text(encoding="utf-8") if results_file.exists() else "").strip() or "{}"
        )
        self.log.debug(
            "Step %s: latency_results were loaded from file %s and its result is %s",
            step,
            self.latency_results_file,
            latency_results,
        )
        if latency_results:
            latency_results[step]["step"] = step
            latency_results[step] = calculate_latency(latency_results[step])
            latency_results = analyze_hdr_percentiles(latency_results)
            pathlib.Path(self.latency_results_file).unlink()
            self.log.debug("collected latency values are: %s", latency_results)
            return latency_results
        return {step: {"step": step, "legend": "", "cycles": []}}

    def run_step(self, stress_cmds, step_params, step_duration, stop_test_on_failure=True):
        """
        Run a single stress step with parameters from step_params dict.

        Args:
            stress_cmds:   List of stress command templates
            step_params:   Dict with step parameters (threads, concurrency, rate, throttle)
            step_duration: Duration for this step
            stop_test_on_failure: False reports a failing stress command as an error instead of stopping the test

        Returns the step's results and a dict with, for latency_calculator_decorator, the HDR tags to build
        the histograms of the step from, and 'stress_end': when the stress commands ended. The decorator
        returns several minutes later, after its screenshots and uploads, so the time it returns at is not
        the end of the load.
        """
        results = []
        stress_queue = []
        for stress_cmd in stress_cmds:
            params = {"round_robin": True, "stats_aggregate_cmds": False, "stop_test_on_failure": stop_test_on_failure}
            stress_cmd_to_run = stress_cmd

            # Replace placeholders from step_params dict
            for param_name, param_value in sorted(step_params.items(), key=lambda item: len(item[0]), reverse=True):
                stress_cmd_to_run = stress_cmd_to_run.replace(f"${param_name}", str(param_value))
            if step_duration is not None:
                # For latte, --duration accepts an integer iteration count (number of cycles to run)
                # rather than a time string like cassandra-stress
                stress_cmd_to_run = stress_cmd_to_run.replace("$duration", step_duration)

            params.update({"stress_cmd": stress_cmd_to_run})
            # Run all stress commands
            self.log.debug("RUNNING stress cmd: %s", stress_cmd_to_run)
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            results.extend(self.get_stress_results(queue=stress, store_results=False))
            if results:
                self.log.debug("One c-s command results: %s", results[-1])
        stress_end = time.time()
        # NOTE: the returned 'hdr_tags' will be used by the 'latency_calculator_decorator' decorator.
        # Every stress thread derives its own tags from the command it actually runs, which is the
        # only place the tags of a step can come from: they are tool specific (cassandra-stress
        # WRITE/READ, scylla-bench co-fixed, latte fn--<name>) and, for cassandra-stress, they also
        # depend on the step itself, which tags a throttled run 'WRITE-rt' and an unthrottled one
        # 'WRITE-st'. Merge every queue's, or a step running a write and a read command reports the
        # writes and drops the reads.
        hdr_tags = list(
            dict.fromkeys(tag for queue in stress_queue for tag in (getattr(queue, "hdr_tags", None) or []))
        )
        self.log.debug("HDR tags of the step, collected from %s stress queue(s): %s", len(stress_queue), hdr_tags)
        return results, {"hdr_tags": hdr_tags, "stress_end": stress_end}

    def _perf_stat_on_node(self, node) -> tuple[str, dict | None]:
        """`perf stat` the scylla process of one node, with the requests and local ops of the same window."""
        row = f"node {node.name.split('-')[-1]}"
        try:
            pid = node.remoter.run("pgrep -x scylla", verbose=False, timeout=NODE_CMD_TIMEOUT).stdout.split()[0]
            before = parse_metric_totals(node.remoter.run(METRICS_CMD, verbose=False, timeout=NODE_CMD_TIMEOUT).stdout)
            started = time.monotonic()
            perf = node.remoter.sudo(
                f"perf stat -x, -e {','.join(PERF_STAT_EVENTS)} -p {pid} -- sleep {PERF_STAT_SECONDS}",
                ignore_status=True,
                verbose=False,
                timeout=PERF_STAT_SECONDS + 120,
            )
            after = parse_metric_totals(node.remoter.run(METRICS_CMD, verbose=False, timeout=NODE_CMD_TIMEOUT).stdout)
            seconds = time.monotonic() - started
        except Exception as exc:  # noqa: BLE001
            self.log.warning("%s: perf stat failed, skipping the node: %s", node.name, exc)
            return row, None
        output = f"{perf.stdout}{perf.stderr}"
        self.log.info("%s: perf stat of scylla pid %s, metrics %s -> %s:\n%s", node.name, pid, before, after, output)
        counters = parse_perf_stat(output)
        if perf.exit_status or not counters:
            self.log.warning("%s: perf stat counted nothing (exit status %s)", node.name, perf.exit_status)
            return row, None
        delta = {name: after.get(name, 0) - before.get(name, 0) for name in (REQUESTS_SERVED, *LOCAL_OPS)}
        return row, perf_stat_per_op(counters, sum(delta[name] for name in LOCAL_OPS), delta[REQUESTS_SERVED], seconds)

    def _collect_perf_stat(self, step_done: threading.Event) -> dict:
        """After the warm-up, `perf stat` every DB node at once. {} when the step ends first."""
        if step_done.wait(PERF_STAT_WARMUP_SECONDS):
            self.log.warning("perf stat: the step ended within the %ss warm-up, not measured", PERF_STAT_WARMUP_SECONDS)
            return {}
        try:
            return add_verdicts(
                {
                    row: result
                    for row, result in self.db_cluster.run_func_parallel(self._perf_stat_on_node)
                    if result is not None
                }
            )
        except Exception as exc:  # noqa: BLE001
            self.log.warning("perf stat failed: %s", exc)
            return {}

    def _start_perf_stat(self, step_done: threading.Event) -> Future | None:
        if not self.params.get("perf_gradual_perf_stat"):
            return None
        executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="perf-stat")
        future = executor.submit(self._collect_perf_stat, step_done)
        executor.shutdown(wait=False)
        return future

    def _report_perf_stat(self, per_node: dict, workload_type: str, step: str):
        if not per_node:
            return
        table = PerfStatResult()
        table.name = f"{workload_type} - {step} - perf stat"
        table.description = (
            f"{workload_type} workload - hardware counters of the scylla process per local read/write (its own work), "
            f"over {PERF_STAT_SECONDS}s of the step. 'slower host': cycles/op over {SLOWER_HOST_PCT}% above the "
            f"median node with instr/op within {SAME_WORK_PCT}%; 'more work': instr/op over {MORE_WORK_PCT}% above it"
        )
        in_thousands = {column.name for column in table.columns if column.unit == "K"}
        counted = min(values["counted"] for values in per_node.values())
        if counted < 100:
            table.description += f". The events shared the counters: counted {counted:.0f}% of the window"
        for row, values in sorted(per_node.items()):
            for column, value in values.items():
                if column == "verdict":
                    table.add_result(
                        column=column, row=row, value=value, status=Status.PASS if value == "OK" else Status.WARNING
                    )
                elif column != "counted":
                    shown = round(value / 1000 if column in in_thousands else value, 2 if column == "IPC" else 1)
                    table.add_result(column=column, row=row, value=shown, status=Status.UNSET)
        # not submit_results_to_argus: it turns an Argus validation failure into an ERROR event that fails the test
        try:
            self.test_config.argus_client().submit_results(table)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Failed to send the perf stat results of step %s to Argus: %s", step, exc)

    def drop_keyspace(self, keyspace_name):
        self.log.debug(f"Drop keyspace {keyspace_name}")
        with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
            session.execute(f"DROP KEYSPACE IF EXISTS {keyspace_name};")
        self.log.debug("Keyspace '%s' has been dropped", keyspace_name)

    @staticmethod
    def _step_names(step_names, total_counts):
        """
        Helper function to generate names based on throttle_steps and num_threads.

        Example:
            step_names = ["100", "unthrottled", "unthrottled"]
            total_counts = {"unthrottled": 2, "100": 1}
            Result: ["100", "unthrottled_1", "unthrottled_2"]
        """
        step_seen = {}
        result = []
        for name in step_names:
            step_seen[name] = step_seen.get(name, 0) + 1
            if total_counts[name] > 1:
                result.append(f"{name}_{step_seen[name]}")
            else:
                result.append(name)
        return result

    def get_sequential_throttle_steps(self, workload: Workload):
        """
        Returns a list of throttle step names based on throttle_steps and num_threads.
        - If all num_threads are the same, use throttle_step (with count if repeated).
        - If num_threads are unique per step, use '<throttle_step>_<num_threads>_threads'.
          If this combination repeats, append a count.

        throttle_steps are now dicts, so we extract the 'rate' value for naming.
        """
        throttle_steps = workload.throttle_steps
        num_threads = workload.num_threads

        # Extract rate values for step names (throttle_steps are now dicts)
        step_rate_values = [step.get("rate", "unthrottled") for step in throttle_steps]

        if len(set(num_threads)) == 1:
            # All thread counts are the same, only add count for repeated steps
            step_names = step_rate_values
        else:
            # Each step has a unique thread count, use <throttle_step>_<num_threads>_threads
            step_names = [f"{rate}_{threads}_threads" for rate, threads in zip(step_rate_values, num_threads)]

        total_counts = Counter(step_names)

        return self._step_names(step_names, total_counts)

    @staticmethod
    def update_num_threads_for_steps(workload: Workload):
        """
        Ensures that the `num_threads` list in the workload matches the length of `throttle_steps`.
        If only one thread count is provided but multiple throttle steps exist, the single value is repeated
        to match the number of steps.

        Args:
            workload (Workload): The workload namedtuple containing `num_threads` and `throttle_steps`.

        Returns:
            Workload: A new Workload instance with an updated `num_threads` list if needed.
        """
        if len(workload.num_threads) == 1 and len(workload.throttle_steps) > 1:
            workload = replace(workload, num_threads=[workload.num_threads[0]] * len(workload.throttle_steps))
        return workload

    @staticmethod
    def current_throttle(throttle_step_dict, num_loaders, stress_num, stress_cmd):
        """
        Generate throttle parameter from step dict.

        Args:
            throttle_step_dict: Dict with step parameters (must have 'rate' key)
            num_loaders: Number of loader nodes
            stress_num: Number of stress commands per loader
            stress_cmd: Stress command to determine format

        Returns:
            str: Formatted throttle parameter for the stress command
        """
        rate = throttle_step_dict.get("rate", "unthrottled")
        if rate == "unthrottled":
            return ""

        # Rounded up, so the commands together offer the whole rate, and a step's sent-rate check measures the
        # cluster, not the split of its rate over the commands.
        throttle_value = -(-int(rate) // (num_loaders * stress_num))
        if is_latte_command(stress_cmd):
            current_throttle = f"--rate={throttle_value}"
        elif stress_cmd.startswith("scylla-bench"):
            current_throttle = f"-max-rate={throttle_value}"
        else:
            # cassandra-stress and cql-cassandra-stress
            current_throttle = f"fixed={throttle_value}/s"

        return current_throttle

    # pylint: disable=too-many-arguments,too-many-locals
    def run_gradual_increase_load(self, workload: Workload, stress_num, num_loaders, test_name):
        workload = self.update_num_threads_for_steps(workload=workload)
        search_config = self.rate_search_config(workload.workload_type)

        if workload.cs_cmd_warm_up is not None:
            self.warmup_cache(workload.cs_cmd_warm_up, self.warmup_params(workload, search=bool(search_config)))
            # Wait for 4 minutes after warmup to let for all background processes to finish
            time.sleep(240)

        total_summary = {}
        search = None
        if search_config:
            shards = sum(node.scylla_shards for node in self.db_cluster.data_nodes)
            search = RateSearch(config=search_config, shards=shards)
            self.log.info(
                "Rate search for '%s' on %s DB shards: rates %s-%s op/s, baseline %s op/s per shard",
                workload.workload_type,
                shards,
                search.min_rate,
                search.max_rate,
                search_config.baseline_per_shard,
            )
            self.run_rate_search(
                workload=workload,
                search=search,
                total_summary=total_summary,
                stress_num=stress_num,
                num_loaders=num_loaders,
            )
        else:
            sequential_steps = self.get_sequential_throttle_steps(workload)
            for throttle_step_dict, num_threads, current_throttle_step in zip(
                workload.throttle_steps, workload.num_threads, sequential_steps
            ):
                total_summary.update(
                    self.run_gradual_step(
                        workload=workload,
                        throttle_step_dict=throttle_step_dict,
                        num_threads=num_threads,
                        step_name=current_throttle_step,
                        stress_num=stress_num,
                        num_loaders=num_loaders,
                    )
                )

        best_step = self.find_best_step(
            workload=workload,
            total_summary=self.best_step_candidates(total_summary, search),
            min_sent_ratio=search_config.min_sent_ratio if search_config else None,
            max_busiest_shard_util_pct=search_config.max_busiest_shard_util_pct if search_config else None,
        )
        # A step that didn't measure the cluster (no results, or loaders out of CPU) would report a wrong result,
        # so the search's error event stands instead of a best step, in the results log and in Argus.
        no_result = bool(search and search.stop_kind in NO_RESULT_STOP_KINDS)
        # The results log is written before each Argus send, so the run's results survive a failed send.
        self.save_total_summary_in_file(total_summary, best_step=None if no_result else best_step)
        if no_result:
            return
        # Only a search sends the best-throughput row: the fixed-step jobs keep their Argus tables as they are.
        if search:
            self.report_best_throughput(workload=workload, best_step=best_step, stop_reason=search.stop_kind)
        if overload_config := self.overload_config(workload.workload_type):
            if overload_results := self.run_overload_steps(
                workload=workload,
                overload_config=overload_config,
                best_step=best_step,
                stress_num=stress_num,
                num_loaders=num_loaders,
            ):
                self.save_total_summary_in_file(total_summary, best_step=best_step, overload_results=overload_results)
                self.report_goodput(
                    workload=workload, overload_config=overload_config, best_step=best_step, results=overload_results
                )

    @staticmethod
    def best_step_candidates(total_summary: dict, search: RateSearch | None) -> dict:
        """The steps the best throughput is picked from: after repeat runs, only the steps of the rate that passed
        all of them, and none when no rate did; else every step.
        """
        if not (search and search.repeated):
            return total_summary
        return {
            name: step
            for name, step in total_summary.items()
            if search.confirmed_rate is not None and step.get("rate") == search.confirmed_rate
        }

    def overload_config(self, workload_type: str) -> OverloadConfig | None:
        """The workload's goodput-under-overload settings, or None when it runs no overload steps."""
        return OverloadConfig.from_params(self.params.get("perf_overload_steps"), workload_type)

    def run_overload_steps(
        self,
        workload: Workload,
        overload_config: OverloadConfig,
        best_step: BestThroughputStep | None,
        stress_num,
        num_loaders,
    ) -> list[GoodputResult] | None:
        """Offer factor x the best throughput and send the goodput of each factor to Argus."""
        if best_step is None or not best_step.threads:
            self.log.warning(
                "No overload steps for '%s': no best step with a known thread count to overload", workload.workload_type
            )
            return None

        # Under overload requests time out; the stress tool has to keep going and count them, not stop the step.
        stress_cmds = []
        for stress_cmd in workload.cs_cmd_tmpl:
            if stress_cmd.startswith("cassandra-stress"):
                stress_cmd = CassandraStressThread.add_errors_option(stress_cmd, ["ignore"])  # noqa: PLW2901
            else:
                self.log.warning("Overload step: '%s' may stop on errors under overload", stress_cmd.split()[0])
            stress_cmds.append(stress_cmd)
        overload_workload = replace(workload, cs_cmd_tmpl=stress_cmds)

        results = []
        for step in overload_config.steps(
            best_threads=best_step.threads,
            best_throughput=best_step.throughput,
            best_concurrency=best_step.concurrency,
        ):
            self.log.info(
                "Overload step %s: offering %s op/s (%s x best %s op/s) with %s threads, concurrency %s",
                step.name,
                step.rate,
                step.factor,
                best_step.throughput,
                step.threads,
                step.concurrency,
            )
            step_summary = self.run_gradual_step(
                workload=overload_workload,
                throttle_step_dict={"rate": str(step.rate)}
                | ({"concurrency": step.concurrency} if step.concurrency else {}),
                num_threads=step.threads,
                step_name=step.name,
                stress_num=stress_num,
                num_loaders=num_loaders,
                # Operations failing all their retries are what overload produces: cassandra-stress logs each as
                # a CRITICAL OperationOnKey event, which would otherwise stop the test at the first one.
                stop_test_on_failure=False,
            )[step.name]
            result = goodput_result(
                step,
                step_summary,
                best_throughput=best_step.throughput,
                failed_ops=step_summary.get("failed_ops"),
                operation_time_s=step_summary.get("operation_time_s"),
            )
            self.log.info(
                "Overload step %s: goodput %s op/s, %s of the best throughput, %s failed operations, attempted %s op/s",
                step.name,
                result.goodput,
                result.goodput_ratio,
                result.failed_ops,
                result.attempted_rate,
            )
            if not result.reached_target:
                self.log.warning(
                    "Overload step %s attempted only %s op/s, %s of its %s op/s target (under %s): the stress "
                    "tool's threads cap what it sends, so the cluster wasn't loaded at %sx the best throughput and "
                    "the goodput ratio doesn't show behaviour under overload",
                    step.name,
                    result.attempted_rate,
                    result.attempted_ratio,
                    step.rate,
                    MIN_ATTEMPTED_RATIO,
                    step.factor,
                )
            results.append(result)
        return results

    def report_goodput(
        self, workload: Workload, overload_config: OverloadConfig, best_step: BestThroughputStep, results
    ) -> None:
        """Send the goodput of every overload step to Argus."""
        self.send_to_argus(
            f"the '{workload.workload_type}' goodput under overload",
            send_goodput_results_to_argus,
            workload=workload.workload_type,
            results=results,
            best_throughput=best_step.throughput,
            min_goodput_ratio=overload_config.min_goodput_ratio,
        )

    def send_to_argus(self, what: str, send, **kwargs) -> None:
        """Send a result table to Argus. An Argus outage must not fail the test: the results log keeps the values."""
        try:
            send(argus_client=self.test_config.argus_client(), **kwargs)
        except ArgusClientError, requests.RequestException:
            self.log.warning("Could not send %s to Argus", what, exc_info=True)

    def rate_search_config(self, workload_type: str) -> RateSearchConfig | None:
        """The workload's rate search settings, or None when it runs its fixed steps."""
        return RateSearchConfig.from_params(
            self.params.get("perf_best_throughput_search"),
            workload_type,
            baselines=self.params.get("perf_best_throughput_baselines"),
            instance_type=(self.db_cluster.data_nodes[0].db_node_instance_type or "") if self.db_cluster else "",
        )

    def configured_step_params(self, workload_type: str) -> dict:
        """The threads, and for latte the concurrency, of the test-case's first step of the workload.

        The search starts from the test-case's configuration: it keeps the configured latte threads and sets
        each step's concurrency from its rate. With rate-only steps, the threads come from perf_gradual_threads.
        """
        steps = (self.params.get("perf_gradual_throttle_steps") or {}).get(workload_type) or []
        step = steps[0] if steps and isinstance(steps[0], dict) else {}
        params = {key: step[key] for key in ("threads", "concurrency") if key in step}
        if "threads" not in params and (threads := (self.params.get("perf_gradual_threads") or {}).get(workload_type)):
            params["threads"] = threads[0] if isinstance(threads, list) else threads
        return params

    def search_step_params(self, workload: Workload, rate: int, p99_limit_ms: float) -> dict:
        """A search step: its rate, and enough requests in flight on every command that they never limit it.

        latte keeps the configured threads and gets the in-flight requests as its concurrency; cassandra-stress
        and the other tools have one request in flight per thread.
        """
        in_flight = math.ceil(in_flight_for(rate, p99_limit_ms) / max(1, len(workload.cs_cmd_tmpl)))
        if is_latte_command(workload.cs_cmd_tmpl):
            threads = min(self.configured_step_params(workload.workload_type).get("threads", 1), in_flight)
            return {"rate": str(rate), "threads": threads, "concurrency": math.ceil(in_flight / threads)}
        return {"rate": str(rate), "threads": in_flight}

    def run_rate_search(self, workload: Workload, search: RateSearch, total_summary: dict, stress_num, num_loaders):
        """Run fixed-rate steps at the rates the search picks, until it stops; then repeat the best rate when
        repeat_runs is set.
        """
        p99_limit_ms = self.p99_limit_ms(workload)
        while (rate := search.next_rate()) is not None:
            # A rerun of a step that collected no results gets its own name, so its results stand alone.
            step_name = f"rate_{rate}{'_retry' if search.is_retry else ''}"
            if (
                outcome := self.run_search_step(
                    workload, search, rate, step_name, p99_limit_ms, total_summary, stress_num, num_loaders
                )
            ) is None:
                break
            search.record(rate=rate, passed=outcome[0], throughput=outcome[1])
        self.log.info(
            "Rate search for '%s' ran %s steps and stopped: %s",
            workload.workload_type,
            len(search.steps),
            search.stop_reason,
        )
        if search.config.repeat_runs and search.stop_kind not in ERROR_STOP_KINDS and search.passing_rates():
            self.repeat_best_rate(workload, search, p99_limit_ms, total_summary, stress_num, num_loaders)
        if search.stop_kind in ERROR_STOP_KINDS:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"Rate search for '{workload.workload_type}': {search.stop_reason}",
                severity=Severity.ERROR,
            ).publish()

    def repeat_best_rate(  # noqa: PLR0913
        self, workload: Workload, search: RateSearch, p99_limit_ms: float, total_summary: dict, stress_num, num_loaders
    ) -> None:
        """Run the search's best rate repeat_runs more times; when a run fails, repeat the next lower passing rate.

        The rate that passes every run is the result (`search.confirmed_rate`); when none does within the budget,
        the search ends as "not repeatable".
        """
        repeat = RateRepeat(
            search.passing_rates(), repeat_runs=search.config.repeat_runs, max_steps=search.config.max_repeat_steps
        )
        while (rate := repeat.next_rate()) is not None:
            step_name = f"rate_{rate}_repeat_{repeat.run}{'_retry' if repeat.is_retry else ''}"
            if (
                outcome := self.run_search_step(
                    workload, search, rate, step_name, p99_limit_ms, total_summary, stress_num, num_loaders
                )
            ) is None:
                return
            repeat.record(rate=rate, passed=outcome[0], throughput=outcome[1])
        search.end_repeats(repeat)
        if search.stop_kind == "repeat fell back":
            outcome = search.stop_reason
        elif repeat.confirmed_rate:
            outcome = f"{repeat.confirmed_rate} op/s passed all its {repeat.repeat_runs + 1} runs"
        else:
            outcome = repeat.stop_reason
        self.log.info("Rate repeat for '%s' ran %s steps: %s", workload.workload_type, len(repeat.steps), outcome)

    def run_search_step(  # noqa: PLR0913
        self,
        workload: Workload,
        search: RateSearch,
        rate: int,
        step_name: str,
        p99_limit_ms: float,
        total_summary: dict,
        stress_num,
        num_loaders,
    ) -> tuple[bool, int | None] | None:
        """Run one fixed-rate step of the search, and record it in `total_summary`.

        Returns:
            `(passed, throughput)` for a step with results; `(False, None)` for a step without results, which the
            search runs once more; None when a loader ran out of CPU, after stopping the search, as the step
            measured the loaders.
        """
        step_params = self.search_step_params(workload=workload, rate=rate, p99_limit_ms=p99_limit_ms)
        step_start = time.time()
        step_summary = self.run_gradual_step(
            workload=workload,
            throttle_step_dict=step_params,
            num_threads=step_params["threads"],
            step_name=step_name,
            stress_num=stress_num,
            num_loaders=num_loaders,
        )
        total_summary.update(step_summary)
        step = step_summary[step_name]
        # Both checks read the stress only, not the step's schema setup and its waits for compactions.
        stress_start, stress_end = step.get("stress_start", step_start), step.get("stress_end", time.time())
        if busy_loaders := self.busy_loaders(stress_start, stress_end, search.config.max_loader_cpu_pct):
            search.stop_on_loader_cpu(rate=rate, loaders_cpu_pct=busy_loaders)
            return None
        # Measured in every step, so the results show how close each step came to the busiest shard's limit;
        # it decides a step only with max_busiest_shard_util_pct.
        busiest_util = self.busiest_shard_utilization(stress_start, stress_end)
        step["busiest_shard_util_pct"] = busiest_util
        util_limit = search.config.max_busiest_shard_util_pct
        within_util = util_limit is None or busiest_util is None or busiest_util <= util_limit
        if (latency := step_latency(step_name, step)) is None:
            self.log.info("Rate search step %s at %s op/s: no results", step_name, rate)
            return False, None
        p99, throughput = latency
        within_limit = not p99_violations(step_name, p99, p99_limit_ms)  # no HDR key over the limit
        # A step that couldn't send its rate shows a low P99 at a lower rate: it doesn't pass, whatever its
        # P99. A loader that lags goes over the limit too, as latte measures from the scheduled start.
        sent_rate = throughput >= rate * search.config.min_sent_ratio
        passed = within_limit and sent_rate and within_util
        self.log.info(
            "Rate search step %s: %s op/s of %s; P99 within %s ms: %s; rate sent: %s; busiest shard: %s%s; passed: %s",
            step_name,
            throughput,
            rate,
            p99_limit_ms,
            within_limit,
            sent_rate,
            "not measured" if busiest_util is None else f"{busiest_util:.2f}%",
            "" if util_limit is None else f" (limit {util_limit:g}%: {within_util})",
            passed,
        )
        return passed, throughput

    def busy_loaders(self, start: float, end: float, max_cpu_pct: float) -> dict[str, float]:
        """The loaders whose CPU use went over `max_cpu_pct` between `start` and `end`, with their highest use.

        Read from the loaders' node_exporter on the monitor. Without the monitor, or when Prometheus doesn't answer,
        the check is skipped with a warning: it guards the result, and must not fail a run on its own.
        """
        if not self.prometheus_db:
            self.log.warning("No monitor, so the loaders' CPU use during the step is not checked")
            return {}
        # The monitor scrapes node_exporter once a minute, and rate() needs two samples in its window: 4 scrape
        # intervals, so a missed scrape doesn't empty it.
        query = '100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[4m])))'
        # The first sample is 4 minutes into the window, so no sample's lookback reaches the CPU use before it, as
        # an unthrottled cache warm-up's. A window shorter than that is read at its end only.
        try:
            results = self.prometheus_db.query(
                query=quote(query), start=min(start + 240, end), end=end, scrap_metrics_step=60
            )
        except requests.RequestException:
            self.log.warning("Could not read the loaders' CPU use during the step", exc_info=True)
            return {}
        loaders = {
            address: loader.name
            for loader in self.loaders.nodes
            for address in (loader.ip_address, loader.private_ip_address, loader.public_ip_address)
            if address
        }
        busy, measured = {}, set()
        for result in results:
            if not (name := loaders.get(self._instance_address(result["metric"].get("instance", "")))):
                continue
            measured.add(name)
            if (cpu := max((float(value) for _, value in result["values"]), default=0)) > max_cpu_pct:
                busy[name] = cpu
        if unmeasured := sorted(set(loaders.values()) - measured):
            self.log.warning(
                "The monitor has no CPU use of %s during the step, so it is not checked", ", ".join(unmeasured)
            )
        return busy

    def busiest_shard_utilization(self, start: float, end: float) -> float | None:
        """The highest average reactor utilization of any DB shard between `start` and `end`, in percent.

        Each shard is averaged over the step, without its first minute, while the load ramps up, and its last 30
        seconds, when the stress commands end at slightly different times. None without the monitor, or when
        Prometheus doesn't answer or has no data: the measurement then doesn't decide the step.
        """
        if not self.prometheus_db:
            self.log.warning("No monitor, so the busiest DB shard's utilization during the step is not measured")
            return None
        if end - start > 180:
            start, end = start + 60, end - 30
        query = f"max(avg_over_time(scylla_reactor_utilization[{max(60, round(end - start))}s]))"
        try:
            results = self.prometheus_db.query(query=quote(query), start=end, end=end, scrap_metrics_step=60)
        except requests.RequestException:
            self.log.warning("Could not read the busiest DB shard's utilization during the step", exc_info=True)
            return None
        values = [float(value) for result in results for _, value in result.get("values", [])]
        if not values:
            self.log.warning("The monitor has no reactor utilization of the DB shards during the step")
            return None
        return round(max(values), 2)

    @staticmethod
    def _instance_address(instance: str) -> str:
        """The address of a Prometheus `instance` label: '10.0.0.1', '10.0.0.1:9100', '[fd00::1]:9100' or 'fd00::1'."""
        if instance.startswith("["):
            return instance[1:].split("]", 1)[0]
        return instance.split(":", 1)[0] if instance.count(":") == 1 else instance

    def run_gradual_step(  # noqa: PLR0913
        self,
        workload: Workload,
        throttle_step_dict: dict,
        num_threads,
        step_name: str,
        stress_num,
        num_loaders,
        stop_test_on_failure: bool = True,
    ) -> dict:
        """Run one step and return its summary, keyed by the step name."""
        self.prepare_schema(workload=workload)

        # Build step_params dict from throttle_step_dict and num_threads
        step_params = dict(throttle_step_dict)  # Copy the dict

        # Add threads from num_threads if not already in step dict
        if "threads" not in step_params:
            step_params["threads"] = num_threads

        # Generate throttle parameter from rate
        step_params["throttle"] = self.current_throttle(
            throttle_step_dict, num_loaders, stress_num, workload.cs_cmd_tmpl[0]
        )
        step_duration = throttle_step_dict.get("duration", workload.step_duration)

        self.log.info(
            "Run cs command with rate: %s op/s; threads: %s; step name: %s; duration: %s",
            throttle_step_dict.get("rate", "unthrottled"),
            step_params["threads"],
            step_name,
            step_duration,
        )
        run_step = (latency_calculator_decorator(legend=f"Gradual test step {step_name} op/s", cycle_name=step_name))(
            self.run_step
        )
        step_done = threading.Event()
        perf_stat = self._start_perf_stat(step_done)
        stress_start = time.time()
        try:
            results, step_info = run_step(
                stress_cmds=workload.cs_cmd_tmpl,
                step_params=step_params,
                step_duration=step_duration,
                stop_test_on_failure=stop_test_on_failure,
            )
        finally:
            step_done.set()
        stress_end = step_info["stress_end"]
        self.log.debug("All c-s commands results collected and saved in Argus")

        summary_result = self.check_latency_during_steps(step=step_name)
        summary_result[step_name].update(
            {
                "ops_rate": self._aggregate_ops_rate(results, num_loaders, len(workload.cs_cmd_tmpl)),
                "threads": step_params["threads"],
                "concurrency": step_params.get("concurrency"),
                "rate": None
                if (step_rate := throttle_step_dict.get("rate", "unthrottled")) == "unthrottled"
                else int(step_rate),
                "failed_ops": self._failed_ops(results),
                "operation_time_s": self._operation_time_s(results),
                # When the stress ran, without the schema setup before it and the waits after it.
                "stress_start": stress_start,
                "stress_end": stress_end,
            }
        )
        if perf_stat:
            per_node = perf_stat.result()
            self._report_perf_stat(per_node, workload.workload_type, step_name)
            summary_result[step_name]["perf_stat"] = per_node
        if workload.drop_keyspace:
            self.drop_keyspace(keyspace_name=workload.test_keyspace)
        # We want 3 minutes (180 sec) wait between steps.
        # In case of "mixed" workflow - wait for compactions finished.
        # In case of "read" workflow -  it just will wait for 3 minutes
        if throttle_step_dict.get("wait_no_compactions", workload.wait_no_compactions):
            if (wait_time := self.wait_no_compactions_running()[0]) < 180:
                time.sleep(180 - wait_time)
            self.log.info("All compactions are finished")

            # In the test_read performance test, we observed that even without any write operations, compactions were occurring.
            # These compactions are a result of tablet splits and can happen several minutes after the wait_no_compactions function
            # has finished.
            # To address this, we will now verify that no tablet splits or merges are active by checking the system.tablets table.
            # The new condition for system idleness requires the resize_type column to be 'none' for all relevant tablets for a
            # continuous period of three minutes.
            self.wait_for_no_tablets_splits()
        return summary_result

    def p99_limit_ms(self, workload: Workload) -> float:
        """The workload's P99 limit from perf_gradual_latency_limit, else its 'default' entry, else 10 ms."""
        latency_limit = self.params.get("perf_gradual_latency_limit") or {}
        return latency_limit.get(
            workload.workload_type, latency_limit.get("default", LATENCY_ERROR_THRESHOLDS["default"])
        )["percentile_99"]

    def find_best_step(
        self,
        workload: Workload,
        total_summary: dict,
        min_sent_ratio: float | None = None,
        max_busiest_shard_util_pct: float | None = None,
    ) -> BestThroughputStep | None:
        """Find the step with the highest throughput within the P99 limit, and, when searched, that sent its rate
        and kept the busiest shard within its limit.
        """
        p99_limit_ms = self.p99_limit_ms(workload)
        best_step = find_best_throughput(
            total_summary=total_summary,
            p99_limit_ms=p99_limit_ms,
            min_sent_ratio=min_sent_ratio,
            max_busiest_shard_util_pct=max_busiest_shard_util_pct,
        )
        if best_step:
            self.log.info(
                "Best throughput for '%s' with P99 within %s ms: %s op/s at step %s (rate: %s, threads: %s, P99: %s)",
                workload.workload_type,
                p99_limit_ms,
                best_step.throughput,
                best_step.name,
                best_step.rate,
                best_step.threads,
                best_step.p99,
            )
        else:
            self.log.warning("No '%s' step kept P99 within %s ms", workload.workload_type, p99_limit_ms)
        return best_step

    def report_best_throughput(
        self, workload: Workload, best_step: BestThroughputStep | None, stop_reason: str | None = None
    ) -> None:
        """Send the best step, or "none passed", to Argus, with why the rate search stopped when one ran."""
        self.send_to_argus(
            f"the '{workload.workload_type}' best throughput",
            send_best_throughput_result_to_argus,
            workload=workload.workload_type,
            best_step=best_step,
            p99_limit_ms=self.p99_limit_ms(workload),
            stop_reason=stop_reason,
        )

    def save_total_summary_in_file(
        self,
        total_summary,
        best_step: BestThroughputStep | None = None,
        overload_results: list[GoodputResult] | None = None,
    ):
        total_summary = total_summary | {"best_throughput": asdict(best_step) if best_step else None}
        if overload_results:
            total_summary["goodput_under_overload"] = [asdict(result) for result in overload_results]
        total_summary_json = json.dumps(total_summary, indent=4, separators=(", ", ": "))
        self.log.debug("---------------------------------")
        self.log.debug("Final table with results: \n %s", total_summary_json)
        self.log.debug("---------------------------------")

        filename = f"{self.logdir}/result_gradual_increase.log"
        with open(filename, "w", encoding="utf-8") as res_file:
            res_file.write(total_summary_json)

    def _calculate_average_max_latency(self, results):
        status = defaultdict(float).fromkeys(results[0].keys(), 0.0)
        max_latency = defaultdict(list)

        for result in results:
            for key in status:
                try:
                    status[key] += float(result.get(key, 0.0)) if result.get(key) else 0.0
                    if key in ["latency 95th percentile", "latency 99th percentile"]:
                        max_latency[f"{key} max"].append(float(result.get(key, 0.0)))
                except ValueError:
                    continue
                except TypeError as error:
                    self.log.info("TypeError for key %s with value %s: %s", key, result.get(key), error)
                    continue

        for key in status:
            status[key] = round(status[key] / len(results), 2)

        for key, latency in max_latency.items():
            status[key] = max(latency)

        return status

    def warmup_params(self, workload: Workload, search: bool) -> dict:
        """The threads and concurrency of the cache warm-up.

        Args:
            workload: The sub-test's workload.
            search: Whether the sub-test runs a rate search, which has no step list: it warms up with the threads
                and concurrency of the test-case's first step.

        Returns:
            The warm-up's `threads`, and `concurrency` when the test-case configures one. Fixed steps warm up with
            their highest thread count, so the cache is warmed up at the highest level of concurrency; a warm-up
            without a configured concurrency gets the highest one of the steps.
        """
        params = (
            self.configured_step_params(workload.workload_type) if search else {"threads": max(workload.num_threads)}
        )
        # A search's workload has no steps; its test-case still configures them.
        steps = (self.params.get("perf_gradual_throttle_steps") or {}).get(workload.workload_type) or []
        concurrency_values = [step["concurrency"] for step in steps if isinstance(step, dict) and "concurrency" in step]
        if concurrency_values and "concurrency" not in params:
            params["concurrency"] = max(concurrency_values)
        return params

    def warmup_cache(self, stress_cmd_templ, params_dict):
        """
        Warm up cache with stress commands.

        Args:
            stress_cmd_templ: List of stress command templates
            params_dict: Dict with parameters (threads, concurrency, etc.)
        """
        stress_queue = []
        for stress_cmd in stress_cmd_templ:
            params = {"round_robin": True, "stats_aggregate_cmds": False}
            stress_cmd_to_run = stress_cmd

            # Replace placeholders from params_dict
            if "threads" in params_dict:
                stress_cmd_to_run = stress_cmd_to_run.replace("$threads", str(params_dict["threads"]))
            if "concurrency" in params_dict:
                stress_cmd_to_run = stress_cmd_to_run.replace("$concurrency", str(params_dict["concurrency"]))

            params.update({"stress_cmd": stress_cmd_to_run})
            # Run all stress commands
            self.log.debug("RUNNING warm up stress cmd: %s", stress_cmd_to_run)
            stress_queue.append(self.run_stress_thread(**params))

        for stress in stress_queue:
            self.get_stress_results(queue=stress, store_results=False)
