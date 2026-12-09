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
# Copyright (c) 2024 ScyllaDB

import json
from pathlib import Path
from unittest.mock import MagicMock, call

import pytest
import yaml

from argus.client.generic_result import Cell, ColumnMetadata, ResultType, Status
from sdcm.argus_results import (
    LatencyCalculatorMixedResult,
    LatencyCalculatorWriteResult,
    ReactorStallStatsResult,
    send_iotune_results_to_argus,
    send_microbenchmark_result_to_argus,
    send_result_to_argus,
)


def test_send_latency_decorator_result_to_argus(test_data_dir):
    """A latency decorator result is submitted as a latency table and a reactor stall table."""
    argus_mock = MagicMock()
    argus_mock.submit_results = MagicMock()
    result = json.loads((test_data_dir / "latency_decorator_result.json").read_text())
    cycle_num = 1
    send_result_to_argus(
        argus_client=argus_mock,
        workload="mixed",
        name="test",
        description="test",
        cycle=cycle_num,
        result=result,
        start_time=1721564063.4528425,
    )
    row_name = f"Cycle #{cycle_num}"
    expected_calls = [
        call(
            LatencyCalculatorMixedResult(
                name="mixed - test - latencies",
                description="mixed workload - test",
                sut_timestamp=0,
                results=[
                    Cell(column="P90 write", row=row_name, value=2.15, status=Status.UNSET),
                    Cell(column="P99 write", row=row_name, value=3.62, status=Status.UNSET),
                    Cell(column="duration", row=row_name, value=2654, status=Status.UNSET),
                    Cell(column="start time", row=row_name, value="12:14:23", status=Status.UNSET),
                    Cell(
                        column="Overview",
                        row=row_name,
                        value="https://cloudius-jenkins-test.s3.amazonaws.com/a9b9a308-6ff8-4cc8-b33d-c439f75c9949/20240721_125838/"
                        "grafana-screenshot-overview-20240721_125838-perf-latency-grow-shrink-ubuntu-monitor-node-a9b9a308-1.png",
                        status=Status.UNSET,
                    ),
                    Cell(
                        column="QA dashboard",
                        row=row_name,
                        value="https://cloudius-jenkins-test.s3.amazonaws.com/a9b9a308-6ff8-4cc8-b33d-c439f75c9949/20240721_125838/"
                        "grafana-screenshot-scylla-master-perf-regression-latency-650gb-grow-shrink-scylla-per-server-metrics-nemesis"
                        "-20240721_125845-perf-latency-grow-shrink-ubuntu-monitor-node-a9b9a308-1.png",
                        status=Status.UNSET,
                    ),
                    Cell(column="P90 read", row=row_name, value=2.86, status=Status.UNSET),
                    Cell(column="P99 read", row=row_name, value=5.36, status=Status.UNSET),
                ],
            )
        ),
        call(
            ReactorStallStatsResult(
                name="mixed - test - stalls - REACTOR_STALLED",
                description="REACTOR_STALLED event counts",
                sut_timestamp=0,
                results=[
                    Cell(column="total", row=row_name, value=18, status=Status.UNSET),
                    Cell(column="10ms", row=row_name, value=18, status=Status.UNSET),
                ],
            )
        ),
    ]
    argus_mock.submit_results.assert_has_calls(expected_calls, any_order=True)


def test_send_result_to_argus_per_hdr_tag_rows_keep_cycle_prefix():
    """With more than two HDR tags every tag gets its own row, named '<cycle> (HDR tag: <tag>)'."""
    argus_mock = MagicMock()
    hdr_data = {"percentile_90": 1.0, "percentile_99": 2.0, "throughput": 100}
    tags = ("fn--logstor_write", "fn--logstor_read", "fn--lsm_write", "fn--lsm_read")
    result = {
        "screenshots": [],
        "duration_in_sec": 60,
        "reactor_stalls_stats": {},
        "hdr_summary": {f"{'WRITE' if 'write' in tag else 'READ'}--{tag}": dict(hdr_data) for tag in tags},
    }
    send_result_to_argus(argus_client=argus_mock, workload="mixed", name="test", description="", cycle=3, result=result)

    latency_table = next(
        c.args[0] for c in argus_mock.submit_results.call_args_list if c.args[0].name == "mixed - test - latencies"
    )
    assert {cell.row for cell in latency_table.results} == {f"Cycle #3 (HDR tag: {tag})" for tag in tags}


def latency_table_of(argus_mock, name):
    """The latency table sent to the Argus mock under the given name."""
    return next(c.args[0] for c in argus_mock.submit_results.call_args_list if c.args[0].name == name)


def test_send_result_to_argus_adds_the_extra_columns_and_their_values_in_the_cycle_row():
    """The extra columns are added to the latency table, with their values in the cycle row."""
    argus_mock = MagicMock()
    result = {
        "screenshots": [],
        "duration_in_sec": 60,
        "reactor_stalls_stats": {},
        "hdr_summary": {"WRITE--WRITE-rt": {"percentile_90": 1.0, "percentile_99": 2.0, "throughput": 100}},
    }
    extra_columns = [
        ColumnMetadata(name="DB CPU max", unit="%", type=ResultType.FLOAT),
        ColumnMetadata(name="Disk write max", unit="MB/s", type=ResultType.FLOAT),
    ]

    send_result_to_argus(
        argus_client=argus_mock,
        workload="write",
        name="350000",
        description="",
        cycle=1,
        result=result,
        extra_columns=extra_columns,
        extra_results={"DB CPU max": 97.0},
    )

    table = latency_table_of(argus_mock, "write - 350000 - latencies")
    # Every extra column, also one without a value, after the table's own
    assert table.columns == [*LatencyCalculatorWriteResult().columns, *extra_columns]
    cells = {(cell.column, cell.row): cell.value for cell in table.results}
    assert cells[("DB CPU max", "Cycle #1")] == 97.0
    assert cells[("P99 write", "Cycle #1")] == 2.0
    assert ("Disk write max", "Cycle #1") not in cells
    # The table class keeps its own columns, for the other tests' tables
    assert "DB CPU max" not in {column.name for column in LatencyCalculatorWriteResult().columns}


def test_send_result_to_argus_puts_the_extra_values_in_each_hdr_tag_row():
    """With several HDR tags, each tag's row has the extra values, next to its latencies; no row of its own."""
    argus_mock = MagicMock()
    hdr_data = {"percentile_90": 1.0, "percentile_99": 2.0, "throughput": 100}
    result = {
        "screenshots": [],
        "duration_in_sec": 60,
        "reactor_stalls_stats": {},
        "hdr_summary": {f"WRITE--{tag}": dict(hdr_data) for tag in ("WRITE-rt-1", "WRITE-rt-2")},
    }

    send_result_to_argus(
        argus_client=argus_mock,
        workload="write",
        name="350000",
        description="",
        cycle=1,
        result=result,
        extra_columns=[ColumnMetadata(name="DB CPU max", unit="%", type=ResultType.FLOAT)],
        extra_results={"DB CPU max": 97.0},
    )

    table = latency_table_of(argus_mock, "write - 350000 - latencies")
    rows = {f"Cycle #1 (HDR tag: {tag})" for tag in ("WRITE-rt-1", "WRITE-rt-2")}
    assert {cell.row for cell in table.results} == rows
    cells = {(cell.column, cell.row): cell.value for cell in table.results}
    for row in rows:
        assert cells[("DB CPU max", row)] == 97.0
        assert cells[("P99 write", row)] == 2.0


def test_send_result_to_argus_puts_the_extra_values_in_the_one_row_of_a_mixed_cycle():
    """A mixed cycle's read and write tags share one row, which gets the extra values once."""
    argus_mock = MagicMock()
    hdr_data = {"percentile_90": 1.0, "percentile_99": 2.0, "throughput": 100}
    result = {
        "screenshots": [],
        "duration_in_sec": 60,
        "reactor_stalls_stats": {},
        "hdr_summary": {"WRITE--WRITE-rt": dict(hdr_data), "READ--READ-rt": dict(hdr_data)},
    }

    send_result_to_argus(
        argus_client=argus_mock,
        workload="mixed",
        name="300000",
        description="",
        cycle=1,
        result=result,
        extra_columns=[ColumnMetadata(name="DB CPU max", unit="%", type=ResultType.FLOAT)],
        extra_results={"DB CPU max": 97.0},
    )

    table = latency_table_of(argus_mock, "mixed - 300000 - latencies")
    assert {cell.row for cell in table.results} == {"Cycle #1"}
    assert [cell.value for cell in table.results if cell.column == "DB CPU max"] == [97.0]


@pytest.mark.parametrize("run", [{}, {"test_id": None}], ids=["no-run-registered", "empty-test-id"])
def test_send_iotune_results_to_argus_skips_when_no_run(run):
    """In replay-log-only mode get_run() returns an empty payload, it should be skipped, not raise."""
    argus_mock = MagicMock()
    argus_mock.get_run = MagicMock(return_value=run)

    send_iotune_results_to_argus(argus_client=argus_mock, results={}, node=MagicMock(), params={})

    argus_mock.submit_results.assert_not_called()


# The stats a released Scylla reports, all of which have a column in the Argus table.
RELEASE_MICROBENCHMARK_STATS = {
    "allocs_per_op": 58.1,
    "cpu_cycles_per_op": 17806.4,
    "instructions_per_op": 31937.9,
    "logallocs_per_op": 0.0,
    "mad tps": 2607.5,
    "max tps": 248039.5,
    "median tps": 245432.0,
    "min tps": 238422.8,
    "tasks_per_op": 14.1,
}


def test_send_microbenchmark_result_to_argus_skips_unknown_stats():
    """Stats Scylla added after the table was defined are skipped, not raised, and the known ones are still sent."""
    argus_mock = MagicMock()
    new_stats = {
        "polls_per_op": 0.3,
        "reads_per_op": 0.0,
        "read_bytes_per_op": 0.0,
        "writes_per_op": 0.0,
        "write_bytes_per_op": 0.0,
        "cache_hits_per_op": 1.0,
        "cache_misses_per_op": 0.0,
        "median instructions_per_op": 31939.4,
        "mad instructions_per_op": 12.5,
        "min instructions_per_op": 31900.0,
        "max instructions_per_op": 32010.0,
        "median cpu_cycles_per_op": 19457.5,
        "mad cpu_cycles_per_op": 210.0,
        "min cpu_cycles_per_op": 19100.0,
        "max cpu_cycles_per_op": 20300.0,
    }
    stats = RELEASE_MICROBENCHMARK_STATS | new_stats
    result = {"stats": stats, "test_properties": {"type": "read"}, "parameters": {"concurrency": 100}}

    send_microbenchmark_result_to_argus(argus_client=argus_mock, result=result, error_thresholds={})

    table = argus_mock.submit_results.call_args.args[0]
    assert table.name == "read - Perf Simple Query"
    assert {cell.column: cell.value for cell in table.results} == RELEASE_MICROBENCHMARK_STATS


def test_send_microbenchmark_result_to_argus_release_stats():
    """A released Scylla reports only stats the table has columns for: all of them are sent, validated as before."""
    argus_mock = MagicMock()
    result = {
        "stats": RELEASE_MICROBENCHMARK_STATS,
        "test_properties": {"type": "read"},
        "parameters": {"concurrency": 100},
    }
    error_thresholds = {
        "read": {"instructions_per_op": {"fixed_limit": 40000.0}, "allocs_per_op": {"fixed_limit": 66.19}}
    }

    send_microbenchmark_result_to_argus(argus_client=argus_mock, result=result, error_thresholds=error_thresholds)

    submitted = argus_mock.submit_results.call_args.args[0].as_dict()
    assert {cell["column"]: cell["value"] for cell in submitted["results"]} == RELEASE_MICROBENCHMARK_STATS
    assert {column["name"] for column in submitted["meta"]["columns_meta"]} == set(RELEASE_MICROBENCHMARK_STATS)
    assert submitted["meta"]["validation_rules"]["instructions_per_op"]["fixed_limit"] == 40000.0


# The microbenchmarks that have no baseline of their own yet, so all their thresholds are null.
NULL_THRESHOLD_BENCHMARKS = {"perf_cql_raw": "Perf CQL Raw", "perf_alternator": "Perf Alternator"}
NULL_THRESHOLD_FILES = [
    path
    for tool in NULL_THRESHOLD_BENCHMARKS
    for path in sorted((Path(__file__).parents[2] / "configurations" / "performance" / tool).glob("*.yaml"))
]


@pytest.mark.parametrize("threshold_file", NULL_THRESHOLD_FILES, ids=lambda path: path.name)
@pytest.mark.parametrize("workload", ["read", "write"])
def test_null_microbenchmark_thresholds_record_without_validating(threshold_file, workload):
    """A metric with `fixed_limit: null` gets a rule with no limit, so Argus records the result and
    validates nothing. A missing metric would fall back to best_pct=5 instead.
    """
    error_thresholds = yaml.safe_load(threshold_file.read_text())["latency_decorator_error_thresholds"]
    argus_mock = MagicMock()
    result = {"stats": RELEASE_MICROBENCHMARK_STATS, "test_properties": {"type": workload}, "parameters": {}}

    benchmark_name = NULL_THRESHOLD_BENCHMARKS[threshold_file.parent.name]

    send_microbenchmark_result_to_argus(
        argus_client=argus_mock, result=result, error_thresholds=error_thresholds, benchmark_name=benchmark_name
    )

    table = argus_mock.submit_results.call_args.args[0]
    assert table.name == f"{workload} - {benchmark_name}"
    rules = table.as_dict()["meta"]["validation_rules"]
    no_limit = {"best_pct": None, "best_abs": None, "fixed_limit": None}
    assert rules == {"instructions_per_op": no_limit, "allocs_per_op": no_limit}
