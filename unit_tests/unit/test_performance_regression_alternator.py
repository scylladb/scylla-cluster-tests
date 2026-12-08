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

"""Unit tests for the test mode selection of the Alternator perf regression test."""

from unittest.mock import MagicMock

import pytest

from performance_regression_alternator_test import (
    TEST_MODE_WORKLOADS,
    PerformanceRegressionAlternatorTest,
    workloads_for_mode,
)

PerformanceRegressionAlternatorTest.__test__ = False

PARAMS = {
    "stress_cmd_r": ["ycsb read"],
    "stress_cmd_w": ["ycsb write"],
    "stress_cmd_m": ["ycsb mixed"],
    "n_loaders": [1],
    "stress_duration": 65,
    "alternator_stress_rate": 1000,
    "alternator_write_always_lwt_stress_rate": 100,
}

# (test name suffix, Argus row) of each step run_test_suite_by_configuration_name() can run
READ = [("_read", "cql"), ("_read", "alternator-no-lwt")]
WRITE = [("_write", "cql"), ("_write", "alternator-no-lwt"), ("_write", "alternator-always-lwt")]
MIXED = [("_mixed", "cql"), ("_mixed", "alternator-no-lwt"), ("_mixed", "alternator-always-lwt")]
THROUGHPUT_READ = [("_throughput_read", "cql"), ("_throughput_read", "alternator-no-lwt")]
THROUGHPUT_WRITE = [("_throughput_write", "cql"), ("_throughput_write", "alternator-no-lwt")]


@pytest.fixture
def mocked_test():
    """Return a mocked test whose run_test_suite_by_configuration_name() is the real one."""
    instance = MagicMock()
    instance.id.return_value = ""  # test_name is self.id() plus the workload suffix
    instance.params.get.side_effect = PARAMS.__getitem__
    instance.run_test_suite_by_configuration_name.side_effect = lambda mode: (
        PerformanceRegressionAlternatorTest.run_test_suite_by_configuration_name(instance, mode)
    )
    return instance


def _steps_run(instance):
    return [
        (call.kwargs["test_name"], call.kwargs["row_name"])
        for call in instance._prepare_and_execute_workload_with_latency_calculator_decorator.call_args_list
    ]


@pytest.mark.parametrize(
    "method_name, expected_steps",
    [
        ("test_full", READ + WRITE + MIXED + THROUGHPUT_READ + THROUGHPUT_WRITE),
        ("test_latency", READ + WRITE + MIXED),
        ("test_latency_read", READ),
        ("test_latency_write", WRITE),
        ("test_latency_mixed", MIXED),
        ("test_throughput", THROUGHPUT_READ + THROUGHPUT_WRITE),
        ("test_throughput_read", THROUGHPUT_READ),
        ("test_throughput_write", THROUGHPUT_WRITE),
    ],
)
def test_test_method_runs_its_steps(mocked_test, method_name, expected_steps):
    """Each test_* method runs the steps its name and the class docstring give, in the order of test_full."""
    getattr(PerformanceRegressionAlternatorTest, method_name)(mocked_test)
    assert _steps_run(mocked_test) == expected_steps


@pytest.mark.parametrize("mode", sorted(TEST_MODE_WORKLOADS))
def test_every_mode_selects_a_workload(mode):
    """An empty selection would divide by zero when the step length is computed."""
    assert workloads_for_mode(mode)


def test_unknown_mode_raises(mocked_test):
    """A misspelled mode must raise instead of running no step."""
    with pytest.raises(ValueError, match="basic-throoughput"):
        mocked_test.run_test_suite_by_configuration_name("basic-throoughput")
    assert not _steps_run(mocked_test)
