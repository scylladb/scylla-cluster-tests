"""Tests for NemesisRunner._remove_node_add_node."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.nemesis import NemesisRunner


def remove_node_add_node(runner):
    NemesisRunner._remove_node_add_node(
        runner, verification_node=MagicMock(), node_to_remove=MagicMock(), remove_node_host_id="removed-host-id"
    )


@pytest.fixture
def runner():
    """Nemesis runner whose removenode succeeds and which records the steps after it."""
    runner = MagicMock()
    runner.cluster.seed_nodes = [MagicMock(), MagicMock()]
    runner.cluster.get_node_status_dictionary.return_value = None
    runner.target_node._is_zero_token_node = False
    removenode_node = runner.node_allocator.run_nemesis.return_value.__enter__.return_value
    removenode_result = removenode_node.run_nodetool.return_value
    removenode_result.failed = False
    removenode_result.exit_status = 0

    runner.steps = []
    runner._add_and_init_new_cluster_nodes.side_effect = lambda **_: runner.steps.append("add") or [MagicMock()]
    runner.run_repair.side_effect = lambda **_: runner.steps.append("repair")
    runner.nodetool_cleanup_on_all_nodes_parallel.side_effect = lambda: runner.steps.append("cleanup")

    with (
        patch("sdcm.nemesis.wait_for"),
        patch("sdcm.nemesis.adaptive_timeout"),
        patch("sdcm.nemesis.suppress_expected_unavailability_errors"),
        patch("sdcm.nemesis.ignore_raft_topology_cmd_failing"),
        patch("sdcm.nemesis.DbEventsFilter"),
        patch("sdcm.nemesis.InfoEvent"),
    ):
        yield runner


def test_remove_node_add_node_adds_replacement_before_repair(runner):
    """The rack gets its replacement node before a repair that can take hours."""
    remove_node_add_node(runner)

    assert runner.steps == ["add", "repair", "cleanup"]


def test_remove_node_add_node_repair_failure_still_runs_cleanup(runner):
    runner.run_repair.side_effect = RuntimeError("repair failed")

    remove_node_add_node(runner)

    assert runner.steps == ["add", "cleanup"]
