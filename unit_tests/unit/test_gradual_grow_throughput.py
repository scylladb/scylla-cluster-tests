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

"""
Unit tests for the dynamic keyspace/table resolution logic in the gradual
performance testing framework (PerformanceRegressionPredefinedStepsTest).

Tests import the production code directly to ensure we're validating real behaviour.
"""

import json
import logging
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

import performance_regression_gradual_grow_throughput as gradual_grow_module
from argus.client.base import ArgusClientError
from argus.client.generic_result import Status
from sdcm.utils.decorators import _find_hdr_tags


def _get_test_table_name(params, stress_cmds):
    """Call the production get_test_table_name with a minimal mock instance."""
    instance = SimpleNamespace(params=params)
    return gradual_grow_module.PerformanceRegressionPredefinedStepsTest.get_test_table_name(instance, stress_cmds)


# ---------------------------------------------------------------------------
# cassandra-stress / cql-stress / scylla-bench: read from YAML params
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "cmd",
    [
        "cassandra-stress write cl=QUORUM n=1000",
        "cql-stress-cassandra-stress write cl=QUORUM n=1000",
        "scylla-bench -workload=sequential -mode=write",
    ],
)
def test_get_test_table_name_reads_from_yaml_params(cmd):
    """Non-latte tools must read keyspace and table from perf_stress_keyspace/perf_stress_table params."""
    keyspace, table = _get_test_table_name(
        {"perf_stress_keyspace": "mykeyspace", "perf_stress_table": "mytable"},
        [cmd],
    )
    assert keyspace == "mykeyspace"
    assert table == "mytable"


def test_get_test_table_name_raises_when_keyspace_missing():
    """Raise a clear ValueError when perf_stress_keyspace is not configured."""
    with pytest.raises(ValueError, match="perf_stress_keyspace"):
        _get_test_table_name(
            {"perf_stress_keyspace": None, "perf_stress_table": "standard1"},
            ["cassandra-stress write cl=QUORUM n=1000"],
        )


def test_get_test_table_name_raises_when_table_missing():
    """Raise a clear ValueError when perf_stress_table is not configured."""
    with pytest.raises(ValueError, match="perf_stress_table"):
        _get_test_table_name(
            {"perf_stress_keyspace": "keyspace1", "perf_stress_table": None},
            ["cassandra-stress write cl=QUORUM n=1000"],
        )


# ---------------------------------------------------------------------------
# latte: keyspace and table from perf_stress_keyspace / perf_stress_table
# ---------------------------------------------------------------------------


def test_get_test_table_name_latte_from_perf_stress_params():
    """Latte keyspace/table resolved from perf_stress_keyspace/perf_stress_table."""
    keyspace, table = _get_test_table_name(
        {"perf_stress_keyspace": "my_ks", "perf_stress_table": "my_tbl"},
        ["latte run /some/script.rn -f write"],
    )
    assert keyspace == "my_ks"
    assert table == "my_tbl"


def test_get_test_table_name_latte_perf_stress_params_take_priority():
    """perf_stress_keyspace/perf_stress_table take priority over latte_schema_parameters."""
    keyspace, table = _get_test_table_name(
        {
            "perf_stress_keyspace": "from_perf",
            "perf_stress_table": "from_perf_tbl",
            "latte_schema_parameters": {"keyspace": "from_schema", "table": "from_schema_tbl"},
        },
        ["latte run /some/script.rn -f write"],
    )
    assert keyspace == "from_perf"
    assert table == "from_perf_tbl"


# ---------------------------------------------------------------------------
# latte: keyspace and table from latte_schema_parameters (fallback)
# ---------------------------------------------------------------------------


def test_get_test_table_name_latte_from_schema_params():
    """Latte keyspace/table resolved from latte_schema_parameters when perf_stress_* not set."""
    keyspace, table = _get_test_table_name(
        {"latte_schema_parameters": {"keyspace": "my_latte_ks", "table": "my_latte_tbl"}},
        ["latte run /some/script.rn -f write"],
    )
    assert keyspace == "my_latte_ks"
    assert table == "my_latte_tbl"


def test_get_test_table_name_latte_partial_perf_stress_with_schema_fallback():
    """perf_stress_keyspace set, table falls back to latte_schema_parameters."""
    keyspace, table = _get_test_table_name(
        {
            "perf_stress_keyspace": "from_perf",
            "perf_stress_table": None,
            "latte_schema_parameters": {"keyspace": "from_schema", "table": "from_schema_tbl"},
        },
        ["latte run /some/script.rn -f write"],
    )
    assert keyspace == "from_perf"
    assert table == "from_schema_tbl"


def test_get_test_table_name_latte_partial_schema_params_keyspace_only():
    """latte_schema_parameters has keyspace but no table — should raise ValueError."""
    with pytest.raises(ValueError, match="perf_stress_table"):
        _get_test_table_name(
            {"latte_schema_parameters": {"keyspace": "my_latte_ks"}},
            ["latte run /some/script.rn -f write"],
        )


# ---------------------------------------------------------------------------
# latte: missing configuration raises ValueError
# ---------------------------------------------------------------------------


def test_get_test_table_name_latte_raises_when_keyspace_unresolvable():
    """Raise a clear ValueError when latte keyspace cannot be determined."""
    with pytest.raises(ValueError, match="perf_stress_keyspace"):
        _get_test_table_name(
            {"latte_schema_parameters": {}},
            ["latte run /some/script.rn -f write"],
        )


def test_get_test_table_name_latte_raises_when_table_unresolvable():
    """Raise a clear ValueError when latte table cannot be determined."""
    with pytest.raises(ValueError, match="perf_stress_table"):
        _get_test_table_name(
            {"latte_schema_parameters": {"keyspace": "my_ks"}},
            ["latte run /some/script.rn -f write"],
        )


def test_get_test_table_name_latte_raises_when_no_params_at_all():
    """Raise a clear ValueError when no configuration is provided for latte."""
    with pytest.raises(ValueError, match="perf_stress_keyspace"):
        _get_test_table_name(
            {},
            ["latte run /some/script.rn -f write"],
        )


# ---------------------------------------------------------------------------
# Non-latte tools ignore latte_schema_parameters
# ---------------------------------------------------------------------------


def test_get_test_table_name_non_latte_ignores_schema_params():
    """Non-latte tools should not fall back to latte_schema_parameters."""
    with pytest.raises(ValueError, match="perf_stress_keyspace"):
        _get_test_table_name(
            {"latte_schema_parameters": {"keyspace": "my_latte_ks", "table": "my_latte_tbl"}},
            ["cassandra-stress write cl=QUORUM n=1000"],
        )


# ---------------------------------------------------------------------------
# _aggregate_ops_rate: round-robin vs. additive command patterns
# ---------------------------------------------------------------------------


def _aggregate_ops_rate(results, num_loaders, num_commands):
    return gradual_grow_module.PerformanceRegressionPredefinedStepsTest._aggregate_ops_rate(
        results, num_loaders, num_commands
    )


def test_aggregate_ops_rate_round_robin_uses_average_times_loaders():
    """num_commands == num_loaders: one partition-slice command per loader, avg × loaders."""
    results = [{"op rate": "100"}, {"op rate": "200"}]
    assert _aggregate_ops_rate(results, num_loaders=2, num_commands=2) == 150 * 2


def test_aggregate_ops_rate_additive_commands_are_summed():
    """num_commands != num_loaders: distinct concurrent commands (write + read) are additive."""
    results = [{"op rate": "100"}, {"op rate": "50"}]
    assert _aggregate_ops_rate(results, num_loaders=1, num_commands=2) == 150 * 1


def test_aggregate_ops_rate_ignores_bad_values():
    """Non-numeric 'op rate' entries are treated as 0 rather than raising."""
    results = [{"op rate": "100"}, {"op rate": "not-a-number"}, {}]
    assert _aggregate_ops_rate(results, num_loaders=1, num_commands=3) == 100


def test_aggregate_ops_rate_empty_results():
    """No stress results aggregate to an op rate of zero."""
    assert _aggregate_ops_rate([], num_loaders=2, num_commands=2) == 0.0


# ---------------------------------------------------------------------------
# check_latency_during_steps: an empty latency results file
# ---------------------------------------------------------------------------


def _check_latency_during_steps(tmp_path, content, step="unthrottled"):
    """Call the production check_latency_during_steps against a results file holding `content`."""
    results_file = tmp_path / "latency_results.json"
    results_file.write_text(content, encoding="utf-8")
    instance = SimpleNamespace(latency_results_file=str(results_file), log=logging.getLogger(__name__))
    result = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.check_latency_during_steps(instance, step)
    return result, results_file


@pytest.mark.parametrize(
    "content",
    (pytest.param("", id="empty"), pytest.param("  \n", id="whitespace-only")),
)
def test_check_latency_during_steps_tolerates_an_unfilled_results_file(tmp_path, content):
    """TestConfig.latency_results_file() creates the file empty, and the decorator leaves it that
    way when it fails to collect the results. That must report a step without latencies, not kill
    the test with a JSONDecodeError that hides the failure that actually happened.
    """
    result, results_file = _check_latency_during_steps(tmp_path, content)

    assert result == {"unthrottled": {"step": "unthrottled", "legend": "", "cycles": []}}
    # nothing was consumed, so the decorator can still fill the file in on the next step
    assert results_file.exists()


def test_check_latency_during_steps_tolerates_a_missing_results_file(tmp_path):
    """Processing a step's results removes the file, and TestConfig creates it only once. When the next step
    collects nothing, the file is missing: that step must be reported without latencies, so the search reruns
    it, rather than end the run on FileNotFoundError.
    """
    instance = SimpleNamespace(latency_results_file=str(tmp_path / "missing.json"), log=logging.getLogger(__name__))

    result = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.check_latency_during_steps(instance, "step")

    assert result == {"step": {"step": "step", "legend": "", "cycles": []}}


def test_check_latency_during_steps_still_processes_collected_results(tmp_path):
    """The happy path is untouched: the results are processed and the file is consumed."""
    collected = {"unthrottled": {"legend": "Gradual test step unthrottled op/s", "cycles": [{"duration": "0:10:00"}]}}

    with (
        patch.object(gradual_grow_module, "calculate_latency", side_effect=lambda results: results) as calculate,
        patch.object(gradual_grow_module, "analyze_hdr_percentiles", side_effect=lambda results: results),
    ):
        result, results_file = _check_latency_during_steps(tmp_path, json.dumps(collected))

    assert result["unthrottled"]["step"] == "unthrottled"
    assert result["unthrottled"]["cycles"] == [{"duration": "0:10:00"}]
    calculate.assert_called_once()
    assert not results_file.exists()


# ---------------------------------------------------------------------------
# run_step: the HDR tags handed to latency_calculator_decorator
# ---------------------------------------------------------------------------


def _run_step(queues_hdr_tags, stress_cmds=None, step_params=None, step_duration=None):
    """Call the production run_step with fake stress threads carrying the given hdr_tags."""
    queues = [SimpleNamespace(hdr_tags=list(tags)) for tags in queues_hdr_tags]
    started = iter(queues)
    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=lambda **_: next(started),
        get_stress_results=lambda queue, store_results: [{"op rate": "1000"}],
    )
    return gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_step(
        instance,
        stress_cmds if stress_cmds is not None else [f"stress-cmd-{i}" for i in range(len(queues))],
        step_params or {},
        step_duration,
    )


@pytest.mark.parametrize(
    "queues_hdr_tags,expected",
    (
        pytest.param([["WRITE-st"]], ["WRITE-st"], id="cassandra-stress-unthrottled"),
        pytest.param([["WRITE-rt"]], ["WRITE-rt"], id="cassandra-stress-throttled"),
        pytest.param([["co-fixed"]], ["co-fixed"], id="scylla-bench"),
        pytest.param([["fn--write", "fn--read"]], ["fn--write", "fn--read"], id="latte"),
    ),
)
def test_run_step_reports_the_tags_of_whatever_stress_tool_ran(queues_hdr_tags, expected):
    """The tags are tool specific and, for cassandra-stress, step specific, so they can only come
    from the stress threads: each derives its own from the command it actually runs.
    """
    _, decorator_input = _run_step(queues_hdr_tags)
    assert decorator_input.pop("stress_end") > 0
    assert decorator_input == {"hdr_tags": expected}


def test_run_step_merges_the_tags_of_every_stress_queue():
    """A step running a write and a read command must report both, not just the first queue's."""
    _, decorator_input = _run_step([["WRITE-st"], ["READ-st"]])
    assert decorator_input.pop("stress_end") > 0
    assert decorator_input == {"hdr_tags": ["WRITE-st", "READ-st"]}


def test_run_step_deduplicates_repeated_tags():
    """Several commands of the same kind (split by -pop range) all report the same tag."""
    _, decorator_input = _run_step([["WRITE-st"], ["WRITE-st"]])
    assert decorator_input.pop("stress_end") > 0
    assert decorator_input == {"hdr_tags": ["WRITE-st"]}


def test_run_step_reports_when_the_stress_ended(monkeypatch):
    """The busiest-shard window ends here: latency_calculator_decorator returns minutes later, after its
    screenshots and uploads, and a window ending then averages idle time into the step.
    """
    collected = []
    # The clock reads how many commands' results were collected when the stress end is taken.
    monkeypatch.setattr(gradual_grow_module.time, "time", lambda: float(len(collected)))
    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=lambda **_: SimpleNamespace(hdr_tags=["fn--write"]),
        get_stress_results=lambda queue, store_results: collected.append(queue) or [{"op rate": "1000"}],
    )
    _, decorator_input = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_step(
        instance, ["cmd-0", "cmd-1"], {}, None
    )
    assert len(collected) == 2
    # Taken after both commands' results, not before.
    assert decorator_input == {"hdr_tags": ["fn--write"], "stress_end": 2.0}


def test_run_step_skips_a_queue_that_carries_no_tags():
    """Not every stress tool sets 'hdr_tags', and one that does not must not break the step."""
    queues = [SimpleNamespace(), SimpleNamespace(hdr_tags=None), SimpleNamespace(hdr_tags=["WRITE-st"])]
    started = iter(queues)
    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=lambda **_: next(started),
        get_stress_results=lambda queue, store_results: [{"op rate": "1000"}],
    )
    _, decorator_input = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_step(
        instance, ["cmd-0", "cmd-1", "cmd-2"], {}, None
    )
    assert decorator_input.pop("stress_end") > 0
    assert decorator_input == {"hdr_tags": ["WRITE-st"]}


@pytest.mark.parametrize("stop_test_on_failure", [True, False])
def test_run_step_passes_stop_test_on_failure_to_every_stress_command(stop_test_on_failure):
    """run_step passes stop_test_on_failure to every stress command it starts."""
    started = []

    def run_stress_thread(**params):
        started.append(params)
        return SimpleNamespace(hdr_tags=["WRITE-st"])

    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=run_stress_thread,
        get_stress_results=lambda queue, store_results: [{"op rate": "1000"}],
    )
    gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_step(
        instance, ["cmd-0", "cmd-1"], {}, None, stop_test_on_failure=stop_test_on_failure
    )
    assert [params["stop_test_on_failure"] for params in started] == [stop_test_on_failure] * 2


def test_latency_decorator_finds_the_tags_run_step_returns():
    """The wiring that broke: what run_step returns must be what _find_hdr_tags picks up."""
    res = _run_step([["WRITE-st"], ["READ-st"]])
    kwargs = {"stress_cmds": ["stress-cmd-0", "stress-cmd-1"], "step_params": {}, "step_duration": None}
    assert _find_hdr_tags(kwargs, res, object()) == ["WRITE-st", "READ-st"]


# ---------------------------------------------------------------------------
# perf stat: hardware counters per local op (SCT-1750)
# ---------------------------------------------------------------------------

# `perf stat -x,` where the events shared the hardware counters
PERF_STAT_OUTPUT = """\
60000000000,,cycles,30000617283,50.00,,
96000000000,,instructions,30000617283,50.00,1.60,insn per cycle
300000000,,cache-misses,30000617283,50.00,,
"""


def test_parse_perf_stat_leaves_out_events_the_guest_does_not_count():
    """An event perf reports as <not supported> is left out."""
    output = "60000000000,,cycles,60001234567,100.00,,\n<not supported>,,cache-misses,0,100.00,,\n"
    assert gradual_grow_module.parse_perf_stat(output) == {"cycles": (60e9, 100.0)}


def test_parse_metric_totals_sums_the_shards_of_each_metric():
    """Shards are summed; streaming and system reads are not the workload."""
    metrics = (
        'scylla_transport_requests_served{shard="0"} 1000\n'
        'scylla_transport_requests_served{shard="1"} 2.5e3\n'
        'scylla_database_total_reads{class="sl:default",shard="0"} 7000\n'
        'scylla_database_total_reads{class="streaming",shard="0"} 900\n'
        'scylla_database_total_reads{class="system",shard="0"} 80\n'
        "scylla_database_total_writes 10\n"
    )
    assert gradual_grow_module.parse_metric_totals(metrics) == {
        "scylla_transport_requests_served": 3500,
        "scylla_database_total_reads": 7000,
        "scylla_database_total_writes": 10,
    }


def test_perf_stat_per_op_divides_by_the_node_own_reads_and_writes():
    """Per-op values divide by the node's local reads and writes."""
    counters = gradual_grow_module.parse_perf_stat(PERF_STAT_OUTPUT)
    assert gradual_grow_module.perf_stat_per_op(counters, local_ops=4_000_000, requests=2_000_000, seconds=40) == {
        "local ops/s": 100_000,
        "instr / op": 24_000,
        "cycles / op": 15_000,
        "IPC": 1.6,
        "coordinated req/s": 50_000,
        "counted": 50.0,
        "cache-misses / op": 75,
    }


@pytest.mark.parametrize(
    "counters,local_ops",
    (
        pytest.param({"cycles": (1.0, 100.0), "instructions": (1.0, 100.0)}, 0, id="no-local-ops"),
        pytest.param({"cycles": (1.0, 100.0)}, 1000, id="no-instructions"),
    ),
)
def test_perf_stat_per_op_has_nothing_to_divide(counters, local_ops):
    """No local ops or no instructions: no row."""
    assert gradual_grow_module.perf_stat_per_op(counters, local_ops, requests=1000, seconds=60) is None


def _three_nodes(odd_instr, odd_cycles):
    """Two nodes at 55K instr / 37K cycles per op, and node 3 with the given values."""
    rows = [(55_000, 37_000), (55_000, 37_000), (odd_instr, odd_cycles)]
    return {f"node {i}": {"instr / op": instr, "cycles / op": cycles} for i, (instr, cycles) in enumerate(rows, 1)}


@pytest.mark.parametrize(
    "odd_instr,odd_cycles,verdict",
    (
        pytest.param(55_500, 41_000, "slower host", id="same-work-more-cycles"),
        pytest.param(60_000, 41_000, "more work", id="more-instructions"),
        pytest.param(55_500, 38_000, "OK", id="within-thresholds"),
    ),
)
def test_add_verdicts_compares_each_node_with_the_median_node(odd_instr, odd_cycles, verdict):
    """Each node gets its distance from the median node, and a verdict."""
    per_node = gradual_grow_module.add_verdicts(_three_nodes(odd_instr, odd_cycles))
    assert per_node["node 3"]["verdict"] == verdict
    assert per_node["node 3"]["cycles vs median"] == pytest.approx(100 * (odd_cycles / 37_000 - 1))
    assert per_node["node 1"]["verdict"] == "OK"
    assert per_node["node 1"]["instr vs median"] == 0


def test_add_verdicts_of_no_nodes():
    """No nodes: nothing to compare."""
    assert gradual_grow_module.add_verdicts({}) == {}


def _fake_db_node(perf_result, requests=("1000", "3000"), reads=("5000", "9000"), writes=("100", "300")):
    snapshots = iter(zip(requests, reads, writes))

    def run(cmd, timeout, **_):  # every remote call must pass a timeout
        if cmd.startswith("pgrep"):
            return SimpleNamespace(stdout="4242\n")
        served, read, written = next(snapshots)
        return SimpleNamespace(
            stdout=(
                f'scylla_transport_requests_served{{shard="0"}} {served}\n'
                f'scylla_database_total_reads{{shard="0"}} {read}\n'
                f'scylla_database_total_writes{{shard="0"}} {written}\n'
            )
        )

    sudo_calls = []

    def sudo(cmd, **kwargs):
        sudo_calls.append(cmd)
        return perf_result

    node = SimpleNamespace(name="perf-db-node-abcd-2", remoter=SimpleNamespace(run=run, sudo=sudo))
    return node, sudo_calls


def _perf_stat_on_node(node):
    instance = SimpleNamespace(log=logging.getLogger(__name__))
    return gradual_grow_module.PerformanceRegressionPredefinedStepsTest._perf_stat_on_node(instance, node)


def test_perf_stat_on_node_divides_by_the_ops_and_time_of_the_same_window():
    """The ops and the seconds come from the window perf counted."""
    node, sudo_calls = _fake_db_node(SimpleNamespace(stdout="", stderr=PERF_STAT_OUTPUT, exit_status=0))
    with patch.object(gradual_grow_module.time, "monotonic", side_effect=[100.0, 160.0]):
        row, result = _perf_stat_on_node(node)
    assert row == "node 2"
    assert result["local ops/s"] == (4000 + 200) / 60
    assert result["coordinated req/s"] == 2000 / 60
    assert result["instr / op"] == 96e9 / 4200
    assert sudo_calls == ["perf stat -x, -e cycles,instructions,cache-misses -p 4242 -- sleep 60"]


def test_perf_stat_on_node_skips_a_node_without_perf():
    """A node without perf gives no row."""
    missing = SimpleNamespace(stdout="", stderr="sudo: perf: command not found\n", exit_status=1)
    node, _ = _fake_db_node(missing)
    assert _perf_stat_on_node(node) == ("node 2", None)


def test_perf_stat_on_node_skips_a_node_it_cannot_reach():
    """An unreachable node gives no row."""

    def unreachable(cmd, **_):
        raise ConnectionError("ssh down")

    node = SimpleNamespace(name="perf-db-node-abcd-1", remoter=SimpleNamespace(run=unreachable, sudo=unreachable))
    assert _perf_stat_on_node(node) == ("node 1", None)


def test_collect_perf_stat_measures_nothing_when_the_step_ends_during_the_warm_up():
    """A step that ends during the warm-up is not measured."""
    step_done = threading.Event()
    step_done.set()
    instance = SimpleNamespace(log=logging.getLogger(__name__), db_cluster=None)
    assert gradual_grow_module.PerformanceRegressionPredefinedStepsTest._collect_perf_stat(instance, step_done) == {}


def _report_perf_stat(client, per_node):
    instance = SimpleNamespace(
        log=logging.getLogger(__name__), test_config=SimpleNamespace(argus_client=lambda: client)
    )
    gradual_grow_module.PerformanceRegressionPredefinedStepsTest._report_perf_stat(
        instance, per_node, "read", "unthrottled"
    )


def test_report_perf_stat_never_fails_the_test_on_an_argus_validation_error():
    """submit_results_to_argus would publish an ERROR FailedResultEvent; an optional diagnostic must only warn."""
    client = MagicMock()
    client.submit_results.side_effect = ArgusClientError("validation failed", "DataValidationError")
    counters = gradual_grow_module.parse_perf_stat(PERF_STAT_OUTPUT)
    per_node = gradual_grow_module.add_verdicts({"node 1": gradual_grow_module.perf_stat_per_op(counters, 1, 1, 1)})
    with patch("sdcm.argus_results.FailedResultEvent") as failed_event:
        _report_perf_stat(client, per_node)
    client.submit_results.assert_called_once()
    failed_event.assert_not_called()


def test_report_perf_stat_fills_one_argus_row_per_node():
    """One Argus row per node, in K, with the verdict as the status."""
    counters = gradual_grow_module.parse_perf_stat(PERF_STAT_OUTPUT)
    per_node = gradual_grow_module.add_verdicts(
        {
            "node 1": gradual_grow_module.perf_stat_per_op(counters, 4_000_000, 2_000_000, 40),
            "node 2": gradual_grow_module.perf_stat_per_op(counters, 4_000_000, 1_500_000, 40),
            "node 3": gradual_grow_module.perf_stat_per_op(
                {**counters, "cycles": (70e9, 50.0)}, 4_000_000, 1_000_000, 40
            ),
        }
    )
    client = MagicMock()
    _report_perf_stat(client, per_node)

    (table,) = client.submit_results.call_args.args
    assert table.name == "read - unthrottled - perf stat"
    assert "counted 50% of the window" in table.description
    cells = {(cell.row, cell.column): (cell.value, cell.status) for cell in table.results}
    assert cells[("node 1", "instr / op")][0] == 24.0
    assert cells[("node 2", "coordinated req/s")][0] == 37.5
    assert cells[("node 3", "cycles vs median")][0] == 16.7
    assert cells[("node 3", "verdict")] == ("slower host", Status.WARNING)
    assert cells[("node 1", "verdict")] == ("OK", Status.PASS)
    assert ("node 1", "counted") not in cells


@pytest.mark.parametrize(
    "rate, num_loaders, expected",
    [
        pytest.param("100", 8, "--rate=13", id="remainder_rounded_up"),
        pytest.param("104", 8, "--rate=13", id="divisible"),
        pytest.param("unthrottled", 8, "", id="unthrottled"),
    ],
)
def test_current_throttle_offers_the_whole_rate(rate, num_loaders, expected):
    """The commands together offer the whole rate: a remainder rounds the rate of each command up."""
    stress_cmd = "latte run --function read data_dir/latte/latte_cs_alike.rn"
    throttle = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.current_throttle(
        {"rate": rate}, num_loaders, 1, stress_cmd
    )
    assert throttle == expected
