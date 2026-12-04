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
    cluster = MagicMock(spec=BaseScyllaCluster)
    # set by BaseCluster, which a DB cluster class also derives from
    cluster.log = MagicMock()
    cluster.run_func_parallel = MagicMock()
    cluster.parallel_startup = True
    cluster.nodes = [_node("db-1", "10.0.0.1", True), _node("db-2", "10.0.0.2", False)]
    return cluster


def test_a_node_with_the_cluster_seeds_passes():
    seed = _node("db-1", "10.0.0.1", is_seed=True)
    node = _node("db-2", "10.0.0.2", is_seed=False, yaml_seeds=["10.0.0.1"])

    _db_cluster([seed, node]).validate_seeds_on_node(node)

    node.extract_seeds_from_scylla_yaml.assert_called_once_with()


def test_a_node_with_a_wrong_seed_fails():
    seed = _node("db-1", "10.0.0.1", is_seed=True)
    node = _node("db-2", "10.0.0.2", is_seed=False, yaml_seeds=["10.0.0.9"])

    with pytest.raises(AssertionError, match=r"Wrong seed IP 10\.0\.0\.9 in the scylla.yaml on the db-2 node"):
        _db_cluster([seed, node]).validate_seeds_on_node(node)


def test_the_seeds_are_validated_in_each_node_setup_thread(mocked_db_cluster, events_function_scope):
    _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)

    validated = {call.args[0].name for call in mocked_db_cluster.validate_seeds_on_node.call_args_list}
    assert validated == {"db-1", "db-2"}


def test_a_wrong_seed_fails_the_node_setup(mocked_db_cluster, events_function_scope):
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
    validate_raft_on_node(_raft_node("db-1", enabled=True))


def test_a_node_with_raft_not_ready_fails():
    node = _raft_node("db-1", enabled=True, ready=False, status="synchronize")

    with pytest.raises(RaftException, match="Raft is not ready on db-1: its group0 upgrade state is 'synchronize'"):
        validate_raft_on_node(node)


def test_a_node_without_raft_is_not_asked_whether_raft_is_ready():
    node = _raft_node("db-1", enabled=False)

    validate_raft_on_node(node)

    node.raft.is_ready.assert_not_called()


def test_nodes_in_different_raft_modes_fail():
    with pytest.raises(RaftException, match="Raft configuration is not the same on all the nodes"):
        validate_same_raft_mode([_raft_node("db-1", enabled=True), _raft_node("db-2", enabled=False)])


def test_nodes_in_the_same_raft_mode_pass():
    validate_same_raft_mode([_raft_node("db-1", enabled=True), _raft_node("db-2", enabled=True)])


def test_raft_is_validated_in_each_node_startup_thread(mocked_db_cluster, events_function_scope):
    with (
        patch("sdcm.cluster.validate_raft_on_node") as validate_node,
        patch("sdcm.cluster.validate_same_raft_mode") as validate_same,
    ):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)

    assert {call.args[0].name for call in validate_node.call_args_list} == {"db-1", "db-2"}
    validate_same.assert_called_once_with(mocked_db_cluster.nodes)


def test_raft_not_ready_fails_the_node_startup(mocked_db_cluster, events_function_scope):
    with (
        patch("sdcm.cluster.validate_raft_on_node", side_effect=RaftException("Raft is not ready on db-2")),
        pytest.raises(NodeSetupFailed, match="Raft is not ready on db-2"),
    ):
        _wait_for_init(mocked_db_cluster, mocked_db_cluster.nodes)
