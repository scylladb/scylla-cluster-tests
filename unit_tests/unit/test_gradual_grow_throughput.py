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
from sdcm.sct_events import Severity
from sdcm.sct_events.base import add_severity_limit_rules, max_severity
from sdcm.sct_events.system import PerfStepNoiseEvent
from sdcm.utils.decorators import _find_argus_columns, _find_hdr_tags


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


def _run_step(queues_hdr_tags, stress_cmds=None, step_params=None, step_duration=None, classify=None):
    """Call the production run_step with fake stress threads carrying the given hdr_tags."""
    queues = [SimpleNamespace(hdr_tags=list(tags)) for tags in queues_hdr_tags]
    started = iter(queues)
    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=lambda **_: next(started),
        get_stress_results=lambda queue, store_results: [{"op rate": "1000"}],
        _classify_step=classify or (lambda start, end: "no monitor to query"),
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
    assert decorator_input["hdr_tags"] == expected


def test_run_step_merges_the_tags_of_every_stress_queue():
    """A step running a write and a read command must report both, not just the first queue's."""
    _, decorator_input = _run_step([["WRITE-st"], ["READ-st"]])
    assert decorator_input["hdr_tags"] == ["WRITE-st", "READ-st"]


def test_run_step_deduplicates_repeated_tags():
    """Several commands of the same kind (split by -pop range) all report the same tag."""
    _, decorator_input = _run_step([["WRITE-st"], ["WRITE-st"]])
    assert decorator_input["hdr_tags"] == ["WRITE-st"]


def test_run_step_skips_a_queue_that_carries_no_tags():
    """Not every stress tool sets 'hdr_tags', and one that does not must not break the step."""
    queues = [SimpleNamespace(), SimpleNamespace(hdr_tags=None), SimpleNamespace(hdr_tags=["WRITE-st"])]
    started = iter(queues)
    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        run_stress_thread=lambda **_: next(started),
        get_stress_results=lambda queue, store_results: [{"op rate": "1000"}],
        _classify_step=lambda start, end: "no monitor to query",
    )
    _, decorator_input = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_step(
        instance, ["cmd-0", "cmd-1", "cmd-2"], {}, None
    )
    assert decorator_input["hdr_tags"] == ["WRITE-st"]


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


def test_run_step_classifies_the_load_window_into_the_latency_row():
    """The noise covers the load's own window, not the decorator's, and the decorator puts it in the step's row."""
    windows = []
    res = _run_step([["READ-st"]], classify=lambda start, end: windows.append((start, end)) or "no monitor to query")
    [(start, end)] = windows
    assert 0 < start <= end
    assert res[1]["noise"] == "no monitor to query"
    assert _find_argus_columns(res) == {"noise": ("", "not-classified"), "noisy nodes": ("", "no monitor to query")}


# ---------------------------------------------------------------------------
# classify_step_noise: the shape of the per-node request-rate noise of a step (SCT-1768)
# ---------------------------------------------------------------------------

classify = gradual_grow_module.classify_step_noise


def flat(rate, n=12):
    """A constant rate: mean `rate`, cv 0."""
    return [float(rate)] * n


def wobble(rate, amplitude, n=12):
    """Alternates rate +- amplitude: mean `rate`, cv amplitude/rate."""
    return [float(rate + (amplitude if i % 2 else -amplitude)) for i in range(n)]


def shape_and_tags(rates, slow=0.10, wobble_threshold=0.03):
    """Classify the rates and return the step's shape and the per-node tags."""
    noise = classify(rates, slow, wobble_threshold)
    return noise.shape, noise.tags


def test_classify_clean():
    """Nodes within the gap and wobble thresholds make a clean step."""
    assert shape_and_tags({"a": flat(500), "b": flat(505), "c": flat(495)}) == (
        "clean",
        {"a": "ok", "b": "ok", "c": "ok"},
    )


def test_classify_steady_slow():
    """One node 25% behind with a flat line: a handicap that lasts the whole step."""
    assert shape_and_tags({"a": flat(500), "b": flat(500), "c": flat(375)}) == (
        "steady-slow",
        {"a": "ok", "b": "ok", "c": "steady-slow"},
    )


def test_classify_transient():
    """Some nodes wobble (cv 8%), the others are flat."""
    assert shape_and_tags({"a": flat(500), "b": wobble(500, 40), "c": flat(500)}) == (
        "transient",
        {"a": "ok", "b": "wobbly", "c": "ok"},
    )


def test_classify_cluster_wide():
    """When every node wobbles, the step is cluster-wide."""
    assert shape_and_tags({"a": wobble(500, 40), "b": wobble(490, 30), "c": wobble(400, 60)}) == (
        "cluster-wide",
        {"a": "wobbly", "b": "wobbly", "c": "wobbly-slow"},
    )


def test_classify_wobbly_slow_node_makes_the_step_transient():
    """One slow node that wobbles makes the step transient."""
    shape, tags = shape_and_tags({"a": flat(500), "b": flat(500), "c": wobble(400, 36)})
    assert (shape, tags["c"]) == ("transient", "wobbly-slow")


def test_classify_uses_the_thresholds_it_is_given():
    """The slow and wobble thresholds come from the caller."""
    rates = {"a": flat(500), "b": flat(500), "c": flat(430)}  # 14% behind
    assert shape_and_tags(rates, slow=0.30)[0] == "clean"
    assert shape_and_tags(rates, slow=0.10)[0] == "steady-slow"
    rates = {"a": flat(500), "b": wobble(500, 20), "c": flat(500)}  # cv 4%
    assert shape_and_tags(rates, wobble_threshold=0.05)[0] == "clean"
    assert shape_and_tags(rates, wobble_threshold=0.03)[0] == "transient"


def test_classify_a_node_that_served_nothing_is_steady_slow():
    """A node with a zero rate is steady-slow, not a division error."""
    shape, tags = shape_and_tags({"a": flat(500), "b": flat(500), "c": flat(0)})
    assert (shape, tags["c"]) == ("steady-slow", "steady-slow")


def test_classify_a_single_node_can_wobble_but_not_be_slow():
    """A single node has no peer to be slower than, but it can wobble."""
    assert shape_and_tags({"a": flat(500)})[0] == "clean"
    assert shape_and_tags({"a": wobble(500, 40)})[0] == "cluster-wide"


def slow_start(n=48):
    """400 for the first 8 samples (4 min), then 600: like f994daf2 and 73c9b192 at unthrottled."""
    return flat(400, 8) + flat(600, n - 8)


def test_classify_slow_start():
    """A node behind only in the 6-minute head, then level with its peers, is slow-start."""
    assert shape_and_tags({"a": flat(600, 48), "b": flat(600, 48), "c": slow_start()}) == (
        "slow-start",
        {"a": "ok", "b": "ok", "c": "slow-start"},
    )


def test_classify_every_node_slow_start():
    """When every node starts slow and recovers, the step is slow-start, not cluster-wide."""
    assert shape_and_tags({"a": slow_start(), "b": slow_start(), "c": slow_start()})[0] == "slow-start"


def test_classify_slow_start_next_to_a_noisy_node():
    """A slow-start node does not hide a node that wobbles in the tail."""
    shape, tags = shape_and_tags({"a": flat(600, 48), "b": wobble(600, 48, n=48), "c": slow_start()})
    assert (shape, tags) == ("transient", {"a": "ok", "b": "wobbly", "c": "slow-start"})


def test_classify_a_late_drop_is_not_slow_start():
    """A node that drops at the end (like 35c77d69) is still behind in the tail."""
    shape, tags = shape_and_tags({"a": flat(600, 48), "b": flat(600, 48), "c": flat(600, 40) + flat(400, 8)})
    assert (shape, tags["c"]) == ("transient", "wobbly")


def test_classify_no_slow_start_on_a_short_window():
    """Under 36 samples (an 18-minute window) the head is not split off."""
    shape, tags = shape_and_tags({"a": flat(600, 28), "b": flat(600, 28), "c": slow_start(n=28)})
    assert (shape, tags["c"]) == ("transient", "wobbly")


@pytest.mark.parametrize(
    "rates",
    (
        pytest.param({}, id="no-nodes"),
        pytest.param({"a": flat(500), "b": flat(500, n=3)}, id="too-few-samples"),
        pytest.param({"a": flat(0), "b": flat(0)}, id="no-load-at-all"),
    ),
)
def test_classify_returns_none_without_enough_data(rates):
    """No nodes, too few samples or no load at all give no classification."""
    assert classify(rates, 0.10, 0.03) is None


def test_classify_reports_spread_and_max_cv():
    """The result carries the gap of the slowest node and the highest cv."""
    noise = classify({"a": flat(500), "b": wobble(500, 40), "c": flat(375)}, 0.10, 0.03)
    assert noise.spread == pytest.approx(0.25)
    assert noise.max_cv == pytest.approx(0.08)
    assert noise.describe() == (
        "a=ok(+0.0% vs fastest, wobble 0.0%) b=wobbly(+0.0% vs fastest, wobble 8.0%) "
        "c=steady-slow(-25.0% vs fastest, wobble 0.0%)"
    )


def test_noise_argus_columns_name_the_noisy_nodes_and_explain_the_numbers():
    """The Argus columns list the noisy nodes and give gap and wobble in percent."""
    noise = classify({"node-1": flat(500), "node-2": wobble(500, 40), "node-3": flat(375)}, 0.10, 0.03)
    assert gradual_grow_module.noise_argus_columns(noise) == {
        "noise": ("", "transient"),
        "noisy nodes": ("", "node-2 wobbly, node-3 steady-slow"),
        "slowest node gap": ("% below fastest node", 25.0),
        "worst node wobble": ("% stddev/mean", 8.0),
    }


def test_noise_argus_columns_of_a_step_not_classified():
    """A step that is not classified puts its reason in 'noisy nodes'."""
    assert gradual_grow_module.noise_argus_columns("no monitor to query") == {
        "noise": ("", "not-classified"),
        "noisy nodes": ("", "no monitor to query"),
    }


# ---------------------------------------------------------------------------
# _classify_step and _report_step_noise: query, classify, report, maybe stop
# ---------------------------------------------------------------------------


def _prometheus_entries(rates_by_ip):
    return [
        {"metric": {"instance": ip}, "values": [[1000 + 30 * i, str(v)] for i, v in enumerate(rates)]}
        for ip, rates in rates_by_ip.items()
    ]


def _noise_tester(rates_by_ip=None, stop_after_step=(), query_error=None, prometheus=True):
    nodes = {f"10.0.0.{i}": SimpleNamespace(name=f"perf-db-node-abc-{i}") for i in (1, 2, 3)}

    def query(query, start, end, scrap_metrics_step=None):
        if query_error:
            raise query_error
        return _prometheus_entries(rates_by_ip)

    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        params={
            "perf_noise_slow_threshold": 0.10,
            "perf_noise_wobble_threshold": 0.03,
            "perf_noise_stop_after_step": list(stop_after_step),
        },
        prometheus_db=SimpleNamespace(query=query) if prometheus else None,
        db_cluster=SimpleNamespace(get_node_by_ip=nodes.get, nodes=list(nodes.values())),
        test_config=SimpleNamespace(argus_client=lambda: "argus-client"),
    )
    instance._query_step_rates = lambda start, end: (
        gradual_grow_module.PerformanceRegressionPredefinedStepsTest._query_step_rates(instance, start, end)
    )
    return instance


STEADY_SLOW = {"10.0.0.1": flat(500), "10.0.0.2": flat(500), "10.0.0.3": flat(375)}
CLEAN = {"10.0.0.1": flat(500), "10.0.0.2": flat(500), "10.0.0.3": flat(495)}


def _report(instance, workload="read", step="unthrottled", start=0.0, end=1200.0):
    """Classify the window as run_step does, then report it as the step loop does."""
    test_class = gradual_grow_module.PerformanceRegressionPredefinedStepsTest
    noise = test_class._classify_step(instance, start, end)
    with patch.object(gradual_grow_module, "PerfStepNoiseEvent") as event:
        summary, stop = test_class._report_step_noise(instance, workload, step, noise)
    return summary, stop, event, noise


def test_report_step_noise_publishes_the_shape():
    """The reporter publishes one event with the step's shape."""
    summary, stop, event, _ = _report(_noise_tester(STEADY_SLOW))

    assert not stop
    assert summary["shape"] == "steady-slow"
    assert summary["tags"] == {"node-1": "ok", "node-2": "ok", "node-3": "steady-slow"}
    event.assert_called_once()
    assert event.call_args.kwargs["shape"] == "steady-slow"
    assert "node-3=steady-slow(-25.0% vs fastest" in event.call_args.kwargs["message"]


def test_report_step_noise_queries_the_trimmed_window():
    """The query covers the load window with both ends trimmed."""
    instance = _noise_tester(CLEAN)
    seen = {}
    instance.prometheus_db.query = lambda query, start, end, scrap_metrics_step=None: (
        seen.update(start=start, end=end, step=scrap_metrics_step) or _prometheus_entries(CLEAN)
    )
    _report(instance, start=1000.0, end=2800.0)
    assert seen == {"start": 1120.0, "end": 2680.0, "step": 30}


def test_report_step_noise_never_fails_the_test_when_prometheus_does():
    """A Prometheus error gives a not-classified step, not a test failure."""
    summary, stop, event, noise = _report(_noise_tester(query_error=ConnectionError("prometheus is down")))

    assert not stop
    assert summary == {"shape": "not-classified", "reason": "prometheus is down"}
    assert event.call_args.kwargs["shape"] == "not-classified"
    assert event.call_args.kwargs["severity"] == gradual_grow_module.Severity.WARNING
    assert gradual_grow_module.noise_argus_columns(noise) == {
        "noise": ("", "not-classified"),
        "noisy nodes": ("", "prometheus is down"),
    }


@pytest.mark.parametrize(
    "instance,end",
    (
        pytest.param(_noise_tester(CLEAN, prometheus=False), 1200.0, id="no-monitor"),
        pytest.param(_noise_tester(CLEAN), 200.0, id="step-too-short"),
        pytest.param(
            _noise_tester({"10.0.0.1": flat(500), "10.0.0.2": flat(500), "10.0.0.3": flat(500, n=2)}),
            1200.0,
            id="too-few-samples",
        ),
    ),
)
def test_report_step_noise_reports_a_step_it_cannot_classify(instance, end):
    """No monitor, a too short step or too few samples give a not-classified step that does not stop."""
    summary, stop, _, _ = _report(instance, end=end)
    assert (summary["shape"], stop) == ("not-classified", False)


def test_report_step_noise_names_a_node_without_a_rate_series():
    """A node missing from the answer makes the step not classified, not clean without it."""
    summary, stop, _, _ = _report(_noise_tester({"10.0.0.1": flat(500), "10.0.0.3": flat(500)}))
    assert (summary, stop) == ({"shape": "not-classified", "reason": "no rate series for node-2"}, False)


def test_report_step_noise_names_an_empty_prometheus_answer():
    """An empty Prometheus answer is named as the reason."""
    summary, stop, _, _ = _report(_noise_tester({}))
    assert (summary, stop) == ({"shape": "not-classified", "reason": "no rate series from Prometheus"}, False)


def test_report_step_noise_stops_a_listed_workload_on_a_noisy_step():
    """A listed workload stops with an ERROR event after a noisy step."""
    summary, stop, event, _ = _report(_noise_tester(STEADY_SLOW, stop_after_step=["read"]))

    assert stop
    severities = [call.kwargs.get("severity", gradual_grow_module.Severity.NORMAL) for call in event.call_args_list]
    assert severities == [gradual_grow_module.Severity.NORMAL, gradual_grow_module.Severity.ERROR]


def test_severities_yaml_does_not_cap_the_stop_event():
    """defaults/severities.yaml lets the stop event stay ERROR."""
    # severities.yaml is a cap: a lower value turns the ERROR stop event into a NORMAL one.
    add_severity_limit_rules([])  # load defaults/severities.yaml
    event = PerfStepNoiseEvent(step="read", shape="steady-slow", message="", severity=Severity.ERROR)
    event.dont_publish()
    assert max_severity(event) == Severity.ERROR


@pytest.mark.parametrize(
    "rates,workload",
    (
        pytest.param(STEADY_SLOW, "write", id="workload-not-listed"),
        pytest.param(CLEAN, "read", id="clean-step"),
        pytest.param(
            {"10.0.0.1": flat(600, 48), "10.0.0.2": flat(600, 48), "10.0.0.3": slow_start()}, "read", id="slow-start"
        ),
    ),
)
def test_report_step_noise_does_not_stop(rates, workload):
    """A clean or slow-start step, or a workload that is not listed, does not stop."""
    _, stop, event, _ = _report(_noise_tester(rates, stop_after_step=["read"]), workload=workload)
    assert not stop
    event.assert_called_once()


# ---------------------------------------------------------------------------
# run_gradual_increase_load: a stop skips the remaining steps
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("stop_at,expected_steps", ((None, 3), (0, 1), (1, 2)))
def test_run_gradual_increase_load_skips_the_steps_after_a_stop(stop_at, expected_steps):
    """The step loop ends at the step whose reporter says stop."""
    workload = gradual_grow_module.Workload(
        workload_type="read",
        cs_cmd_tmpl=["cassandra-stress read $throttle"],
        cs_cmd_warm_up=None,
        num_threads=100,
        throttle_steps=["100000", "200000", "unthrottled"],
        preload_data=False,
        drop_keyspace=False,
        wait_no_compactions=False,
        step_duration="30m",
        prepare_schema=False,
    )
    ran, reported, saved = [], [], []

    def report(workload_type, step, noise):
        reported.append((workload_type, step, noise))
        return {"shape": "clean"}, len(reported) - 1 == stop_at

    instance = SimpleNamespace(
        log=logging.getLogger(__name__),
        prepare_schema=lambda workload: None,
        run_step=lambda **kwargs: ran.append(kwargs) or ([], {"hdr_tags": [], "noise": "the step's noise"}),
        check_latency_during_steps=lambda step: {step: {"step": step}},
        _report_step_noise=report,
        _start_perf_stat=lambda step_done: None,
        save_total_summary_in_file=saved.append,
    )
    instance.get_sequential_throttle_steps = lambda workload: (
        gradual_grow_module.PerformanceRegressionPredefinedStepsTest.get_sequential_throttle_steps(instance, workload)
    )
    instance._step_names = gradual_grow_module.PerformanceRegressionPredefinedStepsTest._step_names
    instance.update_num_threads_for_steps = (
        gradual_grow_module.PerformanceRegressionPredefinedStepsTest.update_num_threads_for_steps
    )
    instance.current_throttle = gradual_grow_module.PerformanceRegressionPredefinedStepsTest.current_throttle
    instance._aggregate_ops_rate = gradual_grow_module.PerformanceRegressionPredefinedStepsTest._aggregate_ops_rate

    with patch.object(gradual_grow_module, "latency_calculator_decorator", lambda **_: lambda func: func):
        gradual_grow_module.PerformanceRegressionPredefinedStepsTest.run_gradual_increase_load(
            instance, workload, stress_num=1, num_loaders=1, test_name="read test"
        )

    assert len(ran) == expected_steps
    assert reported[0] == ("read", "100000", "the step's noise")
    (total_summary,) = saved
    assert list(total_summary) == ["100000", "200000", "unthrottled"][:expected_steps]
    assert all(entry["noise"] == {"shape": "clean"} for entry in total_summary.values())
