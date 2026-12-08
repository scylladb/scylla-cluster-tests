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

"""DB node validations that run in each node's setup and startup threads, inside wait_for_init_wrap."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.cluster import BaseScyllaCluster, NodeSetupFailed, wait_for_init_wrap
from sdcm.test_config import TestConfig
from sdcm.utils.raft import RaftException, validate_raft_on_node, validate_same_raft_mode


def _node(name: str, ip_address: str, is_seed: bool, yaml_seeds: list[str] | None = None) -> MagicMock:
    node = MagicMock(name=name)
    node.name = name
    node.ip_address = ip_address
    node.is_seed = is_seed
    node.use_dns_names = False
    node.extract_seeds_from_scylla_yaml.return_value = yaml_seeds or []
    node.raft.is_enabled = True
    node.raft.is_ready.return_value = True
    return node


def _db_cluster(nodes: list[MagicMock]) -> BaseScyllaCluster:
    cluster = object.__new__(BaseScyllaCluster)
    cluster.nodes = nodes
    return cluster


def _wait_for_init(cluster, node_list):
    """Run wait_for_init_wrap over a mocked DB cluster, with every per-node setup step a no-op."""
    wait_for_init_wrap(lambda self, **kwargs: None)(cluster, node_list=node_list)


@pytest.fixture(name="mocked_db_cluster")
def mocked_db_cluster_fixture():
    """A DB cluster mock with two nodes, for running wait_for_init_wrap without any I/O."""
    cluster = MagicMock(spec=BaseScyllaCluster)
    # set by BaseCluster, which a DB cluster class also derives from
    cluster.log = MagicMock()
    cluster.run_func_parallel = MagicMock()
    cluster.parallel_startup = True
    cluster.nodes = [_node("db-1", "10.0.0.1", True), _node("db-2", "10.0.0.2", False)]
    return cluster


def test_a_node_with_the_cluster_seeds_passes():
    """A node whose scylla.yaml lists the cluster's seed nodes passes the check."""
    seed = _node("db-1", "10.0.0.1", is_seed=True)
    node = _node("db-2", "10.0.0.2", is_seed=False, yaml_seeds=["10.0.0.1"])

    _db_cluster([seed, node]).validate_seeds_on_node(node)

    node.extract_seeds_from_scylla_yaml.assert_called_once_with()


def test_a_node_with_a_wrong_seed_fails():
    """A seed IP that isn't one of the cluster's seed nodes fails the check."""
    seed = _node("db-1", "10.0.0.1", is_seed=True)
    node = _node("db-2", "10.0.0.2", is_seed=False, yaml_seeds=["10.0.0.9"])

    with pytest.raises(AssertionError, match=r"Wrong seed IP 10\.0\.0\.9 in the scylla.yaml on the db-2 node"):
        _db_cluster([seed, node]).validate_seeds_on_node(node)


def test_a_nonroot_node_gets_the_cluster_seeds():
    """A nonroot non-seed node's scylla.yaml lists the cluster's seeds, not the node's own IP, so it passes the check."""
    seeds = [_node("db-1", "10.0.0.1", is_seed=True), _node("db-2", "10.0.0.2", is_seed=True)]
    node = _node("db-3", "10.0.0.3", is_seed=False)
    node.offline_install_dir = "/home/scylla/scylladb"

    cluster = _db_cluster([*seeds, node])
    cluster.name = "db-cluster"

    cluster.scylla_configure_non_root_installation(node=node, devname="eth0")

    commands = [call.args[0] for call in node.remoter.run.call_args_list]
    assert (
        "sed -ie 's/- seeds: .*/- seeds: 10.0.0.1,10.0.0.2/g' /home/scylla/scylladb/etc/scylla/scylla.yaml" in commands
    )
    assert not any("seeds: 10.0.0.3" in command for command in commands)


def test_the_seeds_are_validated_in_each_node_setup_thread(mocked_db_cluster, events_function_scope):
    """wait_for_init_wrap checks the seeds of every node, in the node's setup thread."""
    _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)

    validated = {call.args[0].name for call in mocked_db_cluster.validate_seeds_on_node.call_args_list}
    assert validated == {"db-1", "db-2"}


def test_the_seeds_of_a_reused_cluster_are_not_validated(mocked_db_cluster, events_function_scope):
    """A reused node keeps the last run's scylla.yaml, which lists seeds this run marks only later, so it isn't checked."""
    with patch.object(TestConfig, "REUSE_CLUSTER", "cluster-id"):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)

    mocked_db_cluster.validate_seeds_on_node.assert_not_called()


def test_a_wrong_seed_fails_the_node_setup(mocked_db_cluster, events_function_scope):
    """A failed seed check fails the node's setup like any other setup error."""
    mocked_db_cluster.validate_seeds_on_node.side_effect = AssertionError("Wrong seed IP 10.0.0.9")

    with pytest.raises(NodeSetupFailed, match="Wrong seed IP 10.0.0.9"):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)


def _raft_node(name: str, enabled: bool, ready: bool = True, status: str = "use_post_raft_procedures") -> MagicMock:
    node = MagicMock(name=name)
    node.name = name
    node.raft.is_enabled = enabled
    node.raft.is_ready.return_value = ready
    node.raft.get_status.return_value = status
    return node


def test_a_node_with_raft_ready_passes():
    """A node whose cluster runs raft passes when raft is ready on it."""
    validate_raft_on_node(_raft_node("db-1", enabled=True))


def test_a_node_with_raft_not_ready_fails():
    """A node whose cluster runs raft fails when raft isn't ready on it, naming its group0 state."""
    node = _raft_node("db-1", enabled=True, ready=False, status="synchronize")

    with pytest.raises(RaftException, match="Raft is not ready on db-1: its group0 upgrade state is 'synchronize'"):
        validate_raft_on_node(node)


def test_a_node_without_raft_is_not_asked_whether_raft_is_ready():
    """A node of a cluster without raft isn't queried for the raft state."""
    node = _raft_node("db-1", enabled=False)

    validate_raft_on_node(node)

    node.raft.is_ready.assert_not_called()


def test_nodes_in_different_raft_modes_fail():
    """Nodes that don't all run raft, or all not, fail the check."""
    with pytest.raises(RaftException, match="Raft configuration is not the same on all the nodes"):
        validate_same_raft_mode([_raft_node("db-1", enabled=True), _raft_node("db-2", enabled=False)])


def test_nodes_in_the_same_raft_mode_pass():
    """Nodes that all run raft pass the check."""
    validate_same_raft_mode([_raft_node("db-1", enabled=True), _raft_node("db-2", enabled=True)])


def test_raft_is_validated_in_each_node_startup_thread(mocked_db_cluster, events_function_scope):
    """wait_for_init_wrap checks raft on every node in its startup thread, then their raft mode once."""
    with (
        patch("sdcm.cluster.validate_raft_on_node") as validate_node,
        patch("sdcm.cluster.validate_same_raft_mode") as validate_same,
    ):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)

    assert {call.args[0].name for call in validate_node.call_args_list} == {"db-1", "db-2"}
    validate_same.assert_called_once_with(mocked_db_cluster.nodes)


def test_raft_not_ready_fails_the_node_startup(mocked_db_cluster, events_function_scope):
    """A failed raft check fails the node's startup like any other startup error."""
    with (
        patch("sdcm.cluster.validate_raft_on_node", side_effect=RaftException("Raft is not ready on db-2")),
        pytest.raises(NodeSetupFailed, match="Raft is not ready on db-2"),
    ):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)
