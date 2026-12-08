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
    LATENCY_WORKLOADS,
    TEST_MODE_WORKLOADS,
    THROUGHPUT_WORKLOADS,
    PerformanceRegressionAlternatorTest,
    workloads_for_mode,
)


def _mode_of_test_method(method_name):
    """Call a test_* method with a mocked run_test_suite_by_configuration_name() and return the mode it passes."""
    instance = MagicMock()
    getattr(PerformanceRegressionAlternatorTest, method_name)(instance)
    instance.run_test_suite_by_configuration_name.assert_called_once()
    return instance.run_test_suite_by_configuration_name.call_args.args[0]


@pytest.mark.parametrize(
    "method_name, expected_workloads",
    [
        ("test_full", LATENCY_WORKLOADS + THROUGHPUT_WORKLOADS),
        ("test_latency", LATENCY_WORKLOADS),
        ("test_latency_read", ("read",)),
        ("test_latency_write", ("write",)),
        ("test_latency_mixed", ("mixed",)),
        ("test_throughput", THROUGHPUT_WORKLOADS),
        ("test_throughput_read", ("read_throughput",)),
        ("test_throughput_write", ("write_throughput",)),
    ],
)
def test_test_method_runs_its_workloads(method_name, expected_workloads):
    """Each test_* method must pass a known mode that selects exactly its workloads."""
    assert workloads_for_mode(_mode_of_test_method(method_name)) == frozenset(expected_workloads)


@pytest.mark.parametrize("mode", sorted(TEST_MODE_WORKLOADS))
def test_every_mode_selects_a_workload(mode):
    """An empty selection would divide by zero when the step length is computed."""
    assert workloads_for_mode(mode)


def test_unknown_mode_raises():
    """A misspelled mode must fail loudly instead of running no step."""
    with pytest.raises(ValueError, match="basic-throoughput"):
        workloads_for_mode("basic-throoughput")
