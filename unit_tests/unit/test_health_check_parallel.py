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
# Copyright (c) 2025 ScyllaDB

"""
Unit tests for parallel health check execution in BaseScyllaCluster.check_cluster_health().
Tests exercise the actual code path rather than re-implementing the logic.
"""

import logging
from functools import partial
from unittest.mock import MagicMock, patch

import pytest

from sdcm.cluster import BaseNode, BaseScyllaCluster, ClusterHealthCheckError


@pytest.fixture
def mock_node():
    """Factory for creating mock nodes."""

    def _make(name="node-0", running_nemesis=None):
        node = MagicMock()
        node.name = name
        node.running_nemesis = running_nemesis
        node.check_node_health = MagicMock()
        return node

    return _make


@pytest.fixture
def cluster_instance(mock_node):
    """Create a minimal BaseScyllaCluster-like instance for testing check_cluster_health().

    We bind the real method to a mock that has all the attributes
    check_cluster_health() accesses.
    """
    cluster = MagicMock()
    cluster.log = logging.getLogger("test_health_check")
    cluster.nemesis_count = 1
    cluster.dead_nodes_ip_address_list = []
    cluster.test_config.tester_obj.return_value.partitions_attrs = None

    # Bind the real check_cluster_health method to our mock
    cluster.check_cluster_health = BaseScyllaCluster.check_cluster_health.__get__(cluster)

    nodes = [mock_node(name=f"node-{i}") for i in range(5)]
    cluster.nodes = nodes

    return cluster


@pytest.fixture
def setup_params(cluster_instance):
    """Configure cluster.params.get for health check settings."""

    def _configure(parallel_workers=5, health_check=True):
        config = {
            "cluster_health_check": health_check,
            "cluster_health_check_parallel_workers": parallel_workers,
        }
        cluster_instance.params.get = MagicMock(side_effect=lambda key: config[key])

    return _configure


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_parallel_execution_calls_all_nodes(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """Parallel path calls check_node_health() on every node."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    setup_params(parallel_workers=5)

    cluster_instance.check_cluster_health()

    for node in cluster_instance.nodes:
        node.check_node_health.assert_called_once_with(confirmed_down=set())


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_sequential_execution_with_single_worker(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """When parallel_workers=1, sequential path is used."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    setup_params(parallel_workers=1)

    cluster_instance.check_cluster_health()

    for node in cluster_instance.nodes:
        node.check_node_health.assert_called_once_with(confirmed_down=set())


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_sequential_execution_with_single_node(mock_event_cls, mock_timeout, cluster_instance, mock_node, setup_params):
    """Single-node cluster uses sequential path regardless of worker count."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    cluster_instance.nodes = [mock_node(name="only-node")]
    setup_params(parallel_workers=5)

    cluster_instance.check_cluster_health()

    cluster_instance.nodes[0].check_node_health.assert_called_once_with(confirmed_down=set())


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_parallel_failure_publishes_event_and_raises(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """When a node health check fails, an error event is published and exception re-raised."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    setup_params(parallel_workers=5)

    cluster_instance.nodes[2].check_node_health.side_effect = RuntimeError("SSH connection failed")

    with pytest.raises(ClusterHealthCheckError, match="Health check failed on 1 node"):
        cluster_instance.check_cluster_health()

    # Verify dedicated event was published for the failing node
    mock_event_cls.ParallelHealthCheckFailure.assert_called_once()
    call_kwargs = mock_event_cls.ParallelHealthCheckFailure.call_args
    assert call_kwargs.kwargs["node"] == cluster_instance.nodes[2]
    assert "SSH connection failed" in call_kwargs.kwargs["error"]

    # Other nodes should still have been checked
    for i, node in enumerate(cluster_instance.nodes):
        if i != 2:
            node.check_node_health.assert_called_once_with(confirmed_down=set())


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_multiple_failures_all_reported(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """When multiple nodes fail, all failures are published as events."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    setup_params(parallel_workers=5)

    cluster_instance.nodes[1].check_node_health.side_effect = RuntimeError("SSH failed")
    cluster_instance.nodes[3].check_node_health.side_effect = ConnectionError("CQL timeout")

    with pytest.raises(ClusterHealthCheckError, match="Health check failed on 2 node"):
        cluster_instance.check_cluster_health()

    # Both failures should have published events
    assert mock_event_cls.ParallelHealthCheckFailure.call_count == 2
    event_nodes = {c.kwargs["node"].name for c in mock_event_cls.ParallelHealthCheckFailure.call_args_list}
    assert event_nodes == {"node-1", "node-3"}


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_health_check_disabled(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """When cluster_health_check is False, no nodes are checked."""
    setup_params(health_check=False)

    cluster_instance.check_cluster_health()

    for node in cluster_instance.nodes:
        node.check_node_health.assert_not_called()


@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_parallel_nemesis_skips_health_check(mock_event_cls, mock_timeout, cluster_instance, setup_params):
    """When nemesis_count > 1, health checks are skipped."""
    setup_params(parallel_workers=5)
    cluster_instance.nemesis_count = 2

    cluster_instance.check_cluster_health()

    for node in cluster_instance.nodes:
        node.check_node_health.assert_not_called()


@pytest.mark.parametrize(
    "input_workers",
    [
        pytest.param(-1, id="negative_clamped_to_1"),
        pytest.param(0, id="zero_clamped_to_1"),
        pytest.param(1, id="sequential"),
        pytest.param(5, id="default"),
        pytest.param(10, id="recommended_max"),
        pytest.param(20, id="above_recommended_still_works"),
    ],
)
@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_parallel_workers_bounds_checking(mock_event_cls, mock_timeout, cluster_instance, setup_params, input_workers):
    """Parallel workers floor at 1 but no upper cap — values above 10 are not recommended but work."""
    mock_timeout.return_value.__enter__ = MagicMock()
    mock_timeout.return_value.__exit__ = MagicMock(return_value=False)
    setup_params(parallel_workers=input_workers)

    cluster_instance.check_cluster_health()

    # All nodes should be checked regardless of worker count
    for node in cluster_instance.nodes:
        node.check_node_health.assert_called_once_with(confirmed_down=set())


@patch("sdcm.cluster.time.sleep")
def test_check_node_health_backs_off_and_publishes_on_last_attempt(mock_sleep):
    """A node that never agrees is tried 12 times with 1/2/4/8/15... s between attempts; only the last attempt publishes."""
    node = MagicMock()
    failing_events = [MagicMock() for _ in range(12)]
    node.node_health_events.side_effect = [iter([event]) for event in failing_events]

    BaseNode.check_node_health(node)

    assert [call.args[0] for call in mock_sleep.call_args_list] == [1, 2, 4, 8] + [15] * 7
    for event in failing_events[:-1]:
        event.dont_publish.assert_called_once_with()
        event.publish.assert_not_called()
    failing_events[-1].publish.assert_called_once_with()


ONE_RETRY_BUDGET = [1, 2, 4, 8] + [15] * 7


def _event(subject=None):
    """A health event about `subject`, or about the reporting node itself when None."""
    event = MagicMock()
    event._subject = subject
    return event


def _use_real_check_node_health(node, *event_batches):
    """Run the real BaseNode.check_node_health on a mock node; each attempt gets the next batch of events,
    the last batch repeats.
    """
    batches = list(event_batches)

    def next_events():
        return iter([_event(subject) for subject in (batches.pop(0) if len(batches) > 1 else batches[0])])

    node.node_health_events.side_effect = next_events
    node.check_node_health = partial(BaseNode.check_node_health, node)


@pytest.mark.parametrize("parallel_workers", [1, 5])
@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_gate_passes_one_shared_record_to_every_node(
    mock_event_cls, mock_timeout, cluster_instance, setup_params, parallel_workers
):
    """Sequential and parallel gates hand every node the same confirmed-down record."""
    setup_params(parallel_workers=parallel_workers)

    cluster_instance.check_cluster_health()

    records = [node.check_node_health.call_args.kwargs["confirmed_down"] for node in cluster_instance.nodes]
    assert all(record is records[0] for record in records)


@patch("sdcm.cluster.time.sleep")
@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_one_down_node_costs_one_retry_budget_for_the_gate(
    mock_event_cls, mock_timeout, mock_sleep, cluster_instance, setup_params
):
    """Every reporter sees node X down: the first one retries the full budget, the rest report X at once."""
    setup_params(parallel_workers=1)
    down_node = MagicMock(name="X")
    for node in cluster_instance.nodes:
        _use_real_check_node_health(node, [down_node])

    cluster_instance.check_cluster_health()

    assert [call.args[0] for call in mock_sleep.call_args_list] == ONE_RETRY_BUDGET
    assert [node.node_health_events.call_count for node in cluster_instance.nodes] == [12, 1, 1, 1, 1]


@patch("sdcm.cluster.time.sleep")
@patch("sdcm.cluster.adaptive_timeout")
@patch("sdcm.cluster.ClusterHealthValidatorEvent")
def test_problem_on_the_reporting_node_is_still_retried_per_node(
    mock_event_cls, mock_timeout, mock_sleep, cluster_instance, setup_params
):
    """A reporter that also disagrees about itself keeps its own retry budget after X is settled."""
    setup_params(parallel_workers=1)
    down_node = MagicMock(name="X")
    for node in cluster_instance.nodes:
        _use_real_check_node_health(node, [down_node])
    _use_real_check_node_health(cluster_instance.nodes[3], [down_node, None])

    cluster_instance.check_cluster_health()

    assert [call.args[0] for call in mock_sleep.call_args_list] == ONE_RETRY_BUDGET * 2
    assert [node.node_health_events.call_count for node in cluster_instance.nodes] == [12, 1, 1, 12, 1]


@patch("sdcm.cluster.time.sleep")
def test_check_node_health_stops_retrying_once_another_node_settles_the_subject(mock_sleep):
    """A reporter mid-retry on X stops sleeping as soon as another reporter confirms X down."""
    node = MagicMock()
    down_node = MagicMock(name="X")
    confirmed_down = set()
    events = []

    def next_events():
        if len(events) == 2:  # another reporter exhausts its retries on X meanwhile
            confirmed_down.add(down_node)
        events.append(_event(down_node))
        return iter(events[-1:])

    node.node_health_events.side_effect = next_events

    BaseNode.check_node_health(node, confirmed_down=confirmed_down)

    assert [call.args[0] for call in mock_sleep.call_args_list] == [1, 2]
    for event in events[:-1]:
        event.publish.assert_not_called()
    events[-1].publish.assert_called_once_with()


@patch("sdcm.cluster.time.sleep")
def test_check_node_health_condition_that_clears_mid_retry_is_not_settled(mock_sleep):
    """X comes back after three attempts: nothing is published and X is not recorded as down."""
    node = MagicMock()
    down_node = MagicMock(name="X")
    _use_real_check_node_health(node, [down_node], [down_node], [down_node], [])
    confirmed_down = set()

    BaseNode.check_node_health(node, confirmed_down=confirmed_down)

    assert [call.args[0] for call in mock_sleep.call_args_list] == [1, 2, 4]
    assert confirmed_down == set()


@patch("sdcm.cluster.time.sleep")
def test_check_node_health_without_a_gate_record_keeps_the_full_retry(mock_sleep):
    """Callers outside the gate (upgrade and artifacts tests) pass no record and retry as before."""
    node = MagicMock()
    _use_real_check_node_health(node, [MagicMock(name="X")])

    BaseNode.check_node_health(node)

    assert [call.args[0] for call in mock_sleep.call_args_list] == ONE_RETRY_BUDGET
