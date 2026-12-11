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
# Copyright (c) 2020 ScyllaDB


import json
import unittest.mock
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest

from sdcm.cluster import TokenRingMember
from sdcm.sct_events import Severity
from sdcm.utils.health_checker import (
    check_node_status_in_gossip_and_nodetool_status,
    check_nodes_status,
    check_nulls_in_peers,
    check_schema_agreement_in_gossip_and_peers,
    check_schema_version,
)
from sdcm.utils.raft import Group0Member, NoRaft, RaftFeature


@pytest.fixture
def raft_node():
    """Node whose CQL and SSH boundaries are mocks, so tests can assert they were (not) touched."""
    node = MagicMock()
    node.name = "node-1"
    node.host_id = "host-1"
    node.parent_cluster.group0_limited_voters_enabled = False
    return node


@pytest.fixture
def non_voter_group0():
    """Provide group0 members where host-2 is a non-voter."""
    return [Group0Member(host_id="host-1", voter=True), Group0Member(host_id="host-2", voter=False)]


@pytest.fixture
def non_voter_token_ring():
    """Provide a token ring holding both host-1 and host-2."""
    return [
        TokenRingMember(host_id="host-1", ip_address="127.0.0.1"),
        TokenRingMember(host_id="host-2", ip_address="127.0.0.2"),
    ]


class Node:
    """Fake cluster node that serves the module-level gossip and peers info."""

    GOSSIP_STATUSES_FILTER_OUT = [
        "FILTERED",
    ]

    def __init__(self, ip_address, name):
        self.ip_address = ip_address
        self.name = name
        self.running_nemesis = None
        self.parent_cluster = MagicMock()

    @staticmethod
    def print_node_running_nemesis(_):
        """Return an empty nemesis marker for the node."""
        return ""

    @staticmethod
    def run_cqlsh(cmd, split, verbose):
        """Accept any cqlsh command."""

    @staticmethod
    def get_gossip_info():
        """Return the module-level gossip info."""
        return GOSSIP_INFO

    @staticmethod
    def get_peers_info():
        """Return the module-level peers info."""
        return PEERS_INFO


class ProblematicNode(Node):
    """Fake node that reports a schema disagreement in gossip for its first num_of_failed_attempts calls."""

    def __init__(self, ip_address, name, num_of_failed_attempts=0):
        super().__init__(ip_address=ip_address, name=name)
        self.get_gossip_info_call_counter = 0
        self.num_of_failed_attempts = num_of_failed_attempts

    def get_gossip_info(self):
        """Return gossip info with a mismatched schema until the failed attempts are used up, then the agreeing one."""
        self.get_gossip_info_call_counter += 1
        if self.get_gossip_info_call_counter > self.num_of_failed_attempts:
            return super().get_gossip_info()
        return {
            node1: {"schema": "cbe15453-33f3-3387-aaf1-4120548f41e8", "status": "NORMAL", "dc": "datacenter1"},
            node2: {"schema": "who_cares_about_this_node_is_shutdown", "status": "shutdown", "dc": "datacenter1"},
            node3: {"schema": "bad-schema", "status": "NORMAL", "dc": "datacenter1"},
        }


node1 = Node("127.0.0.1", "node-0")
node2 = Node("127.0.0.2", "node-1")
node3 = Node("127.0.0.3", "node-2")
node4 = Node("127.0.0.4", "node-3")


NODES_STATUS = {
    node1: {
        "status": "UN",
        "dc": "datacenter1",
    },
    node2: {
        "status": "DN",
        "dc": "datacenter1",
    },
    node3: {
        "status": "UN",
        "dc": "datacenter1",
    },
}

PEERS_INFO = {
    node2: {
        "data_center": "datacenter1",
        "host_id": UUID("b231fe54-8093-4d5c-9a35-b5e34dc81500"),
        "rack": "rack1",
        "release_version": "3.0.8",
        "rpc_address": "127.0.0.2",
        "schema_version": UUID("cbe15453-33f3-3387-aaf1-4120548f41e8"),
    },
    node3: {
        "data_center": "datacenter1",
        "host_id": UUID("e11cb4ea-a129-48aa-a9e9-7815dcd2828c"),
        "rack": "rack1",
        "release_version": "3.0.8",
        "rpc_address": "127.0.0.3",
        "schema_version": UUID("cbe15453-33f3-3387-aaf1-4120548f41e8"),
    },
}

GOSSIP_INFO = {
    node1: {"schema": "cbe15453-33f3-3387-aaf1-4120548f41e8", "status": "NORMAL", "dc": "datacenter1"},
    node2: {"schema": "cbe15453-33f3-3387-aaf1-4120548f41e8", "status": "shutdown", "dc": "datacenter1"},
    node3: {"schema": "cbe15453-33f3-3387-aaf1-4120548f41e8", "status": "NORMAL", "dc": "datacenter1"},
}


class TestHealthChecker:
    """Cluster health checks over gossip, system.peers and nodetool status data."""

    def test_check_nodes_status_no_removed(self):
        """A node not in UN status yields a CRITICAL NodeStatus event."""
        event = next(check_nodes_status(NODES_STATUS, node1), None)
        assert event is not None
        assert event.type == "NodeStatus"
        assert event.severity == Severity.CRITICAL
        assert event.node == "node-0"
        assert event.message == ""
        assert event.error != ""

    def test_check_nodes_status_removed(self):
        """A node not in UN status yields a CRITICAL NodeStatus event while other nodes are listed as removed."""
        event = next(
            check_nodes_status(
                NODES_STATUS,
                node1,
                [
                    node1,
                ],
            ),
            None,
        )
        assert event is not None
        assert event.type == "NodeStatus"
        assert event.severity == Severity.CRITICAL
        assert event.node == "node-0"
        assert event.message == ""
        assert event.error != ""

    def test_check_nulls_in_peers_no_nulls(self):
        """Peers without 'null' values yield no event."""
        event = next(check_nulls_in_peers(GOSSIP_INFO, PEERS_INFO, node1), None)
        assert event is None

    def test_check_nulls_in_peers(self):
        """A 'null' value in system.peers of a gossip-known node yields an ERROR NodePeersNulls event."""
        # Due to commit
        # https://github.com/scylladb/scylla-cluster-tests/pull/4375/commits/0d2657291b9152c92b68a893b46b146abba62be6
        # node object is used as key instead of string. "deepcopy" change the object and we can't use it
        data_center = PEERS_INFO[node2]["data_center"]
        PEERS_INFO[node2]["data_center"] = "null"
        event = next(check_nulls_in_peers(GOSSIP_INFO, PEERS_INFO, node1), None)
        assert event.type == "NodePeersNulls"
        assert event.severity == Severity.ERROR
        assert event.node == "node-0"
        assert event.message == ""
        assert event.error != ""

        PEERS_INFO[node2]["data_center"] = data_center

    def test_check_nulls_in_peers_filtered_status(self):
        """A 'null' peers value of a node whose gossip status is filtered out yields no event."""
        # Due to commit
        # https://github.com/scylladb/scylla-cluster-tests/pull/4375/commits/0d2657291b9152c92b68a893b46b146abba62be6
        # node object is used as key instead of string. "deepcopy" change the object and we can't use it
        data_center = PEERS_INFO[node2]["data_center"]
        PEERS_INFO[node2]["data_center"] = "null"

        gossip_status = GOSSIP_INFO[node2]["status"]
        GOSSIP_INFO[node2]["status"] = "FILTERED"

        event = next(check_nulls_in_peers(GOSSIP_INFO, PEERS_INFO, node1), None)
        assert event is None

        PEERS_INFO[node2]["data_center"] = data_center
        GOSSIP_INFO[node2]["status"] = gossip_status

    def test_check_nulls_in_peers_not_in_gossip(self):
        """A 'null' peers value of a node absent from gossip yields no event."""
        PEERS_INFO[node4] = {
            "data_center": "null",
        }
        event = next(check_nulls_in_peers(GOSSIP_INFO, PEERS_INFO, node1), None)
        assert event is None
        PEERS_INFO.pop(node4)

    def test_check_node_status_in_gossip_and_nodetool_status_all_ok(self):
        """Matching gossip and nodetool status data yields no event."""
        event = next(check_node_status_in_gossip_and_nodetool_status(GOSSIP_INFO, NODES_STATUS, node1), None)
        assert event is None

    def test_check_schema_version_all_ok(self):
        """Agreeing schema versions across gossip, peers and nodetool status yield no event."""
        event = next(check_schema_version(GOSSIP_INFO, PEERS_INFO, NODES_STATUS, node1), None)
        assert event is None

    def test_check_schema_agreement_in_gossip_and_peers(self):
        """Schema agreement on the first attempt returns an empty error with no retries."""
        attempts = 3

        with unittest.mock.patch("time.sleep") as mocked_sleep:
            err = check_schema_agreement_in_gossip_and_peers(node1, attempts)

        assert mocked_sleep.call_count == 0, "Looks like redundant retries were executed"
        assert isinstance(err, str)
        assert not err

    def test_check_schema_agreement_in_gossip_and_peers_error_on_first_attempt(self):
        """A schema disagreement on the first attempt is retried once and then returns an empty error."""
        problem_node = ProblematicNode("127.0.0.1", "node-0", num_of_failed_attempts=1)
        attempts = 3

        with unittest.mock.patch("time.sleep") as mocked_sleep:
            err = check_schema_agreement_in_gossip_and_peers(problem_node, attempts)

        assert mocked_sleep.call_count == 1, "Unexpected number of retries applied"
        assert isinstance(err, str)
        assert not err

    def test_check_schema_agreement_in_gossip_and_peers_constant_error(self):
        """A persistent schema disagreement uses every attempt and returns a non-empty error."""
        attempts = 3
        problem_node = ProblematicNode("127.0.0.1", "node-0", num_of_failed_attempts=attempts)

        with unittest.mock.patch("time.sleep") as mocked_sleep:
            err = check_schema_agreement_in_gossip_and_peers(problem_node, attempts)

        assert mocked_sleep.call_count == attempts - 1, "Unexpected number of retries applied"
        assert isinstance(err, str)
        assert err

    def test_check_schema_agreement_default_budget_backs_off(self):
        """The default retry budget backs off exponentially from 1s, capped at 15s."""
        problem_node = ProblematicNode("127.0.0.1", "node-0", num_of_failed_attempts=100)

        with unittest.mock.patch("time.sleep") as mocked_sleep:
            err = check_schema_agreement_in_gossip_and_peers(problem_node)

        assert [call.args[0] for call in mocked_sleep.call_args_list] == [1, 2, 4, 8] + [15] * 7
        assert err

    def test_check_group0_tokenring_consistency_with_none_values(self):
        """Test that check_group0_tokenring_consistency handles None values gracefully"""
        # Create a mock node with raft
        mock_node = MagicMock()
        mock_node.name = "test-node"
        mock_node.host_id = "test-host-id"

        raft = RaftFeature(mock_node)
        raft.search_inconsistent_host_ids = MagicMock(return_value=[])

        # Create test data with None values
        group0_members = [
            Group0Member(host_id="host-1", voter=True),
            Group0Member(host_id="host-2", voter=True),
        ]
        tokenring_members = [
            TokenRingMember(host_id="host-1", ip_address="127.0.0.1"),
            TokenRingMember(host_id=None, ip_address="127.0.0.2"),  # This should be filtered
            TokenRingMember(host_id="host-2", ip_address=None),  # This should be filtered
        ]

        # Run the check - should not raise exceptions
        events = list(raft.check_group0_tokenring_consistency(group0_members, tokenring_members))

        # Should generate a warning event for filtered members
        assert any(event.severity == Severity.WARNING for event in events)

    def test_check_group0_tokenring_consistency_with_exception(self):
        """Test that check_group0_tokenring_consistency converts exceptions to events"""
        # Create a mock node with raft
        mock_node = MagicMock()
        mock_node.name = "test-node"
        mock_node.host_id = "test-host-id"

        raft = RaftFeature(mock_node)
        # Make search_inconsistent_host_ids raise an exception
        raft.search_inconsistent_host_ids = MagicMock(side_effect=Exception("Test exception"))

        # Create test data; a member missing from the token ring makes the check take the
        # search_inconsistent_host_ids path
        group0_members = [Group0Member(host_id="host-2", voter=True)]
        tokenring_members = [TokenRingMember(host_id="host-1", ip_address="127.0.0.1")]

        # Run the check - should not raise exceptions
        events = list(raft.check_group0_tokenring_consistency(group0_members, tokenring_members))

        # Should generate exactly one error event instead of raising
        assert len(events) == 1
        error_event = events[0]
        assert error_event.severity == Severity.ERROR
        assert "Test exception" in error_event.error


# the initial (empty) schema version a bootstrapping node advertises before it catches up with group0 schema;
# SYSTEM.PEERS may keep it until the next schema change (SCYLLADB-4037)
EMPTY_SCHEMA_VERSION = "59adb24e-f3cd-3e02-97f0-5b395827453f"
AGREED_SCHEMA_VERSION = "cbe15453-33f3-3387-aaf1-4120548f41e8"
OTHER_SCHEMA_VERSION = "657aac4c-63fd-11f1-aca2-12efe961f2b9"


def _peers_entry(schema_version: str) -> dict:
    return {
        "data_center": "datacenter1",
        "host_id": UUID("b231fe54-8093-4d5c-9a35-b5e34dc81500"),
        "rack": "rack1",
        "release_version": "3.0.8",
        "rpc_address": "127.0.0.2",
        "schema_version": UUID(schema_version),
    }


def _normal_gossip(*schema_versions: str) -> dict:
    """Gossip info for node1/node2/node3, all in NORMAL status."""
    return {
        node: {"schema": schema_version, "status": "NORMAL", "dc": "datacenter1"}
        for node, schema_version in zip((node1, node2, node3), schema_versions)
    }


def test_check_schema_version_peers_lag_demoted_to_warning_when_gossip_agrees():
    """A system.peers row lagging behind an agreeing gossip yields only WARNING events."""
    gossip_info = _normal_gossip(AGREED_SCHEMA_VERSION, AGREED_SCHEMA_VERSION, AGREED_SCHEMA_VERSION)
    peers_info = {
        node2: _peers_entry(AGREED_SCHEMA_VERSION),
        node3: _peers_entry(EMPTY_SCHEMA_VERSION),
    }

    events = list(check_schema_version(gossip_info, peers_info, NODES_STATUS, node1))
    assert events, "expected events for the lagging SYSTEM.PEERS row"
    assert all(event.severity == Severity.WARNING for event in events), (
        f"peers-vs-gossip lag must not raise ERROR when gossip agrees: {[str(event) for event in events]}"
    )
    assert any(EMPTY_SCHEMA_VERSION in event.message for event in events)


def test_check_schema_version_peers_mismatch_stays_error_when_gossip_disagrees():
    """A peers schema mismatch while gossip itself disagrees yields an ERROR 'Wrong Schema version' event."""
    gossip_info = _normal_gossip(AGREED_SCHEMA_VERSION, OTHER_SCHEMA_VERSION, AGREED_SCHEMA_VERSION)
    peers_info = {
        node2: _peers_entry(AGREED_SCHEMA_VERSION),
        node3: _peers_entry(AGREED_SCHEMA_VERSION),
    }

    events = list(check_schema_version(gossip_info, peers_info, NODES_STATUS, node1))
    assert any(event.severity == Severity.ERROR and "Wrong Schema version" in event.error for event in events), (
        "peers-vs-gossip mismatch must stay ERROR when gossip itself disagrees"
    )


def test_check_schema_agreement_in_gossip_and_peers_tolerates_peers_lag():
    """A system.peers lag under gossip agreement counts as schema agreement, with no retries."""

    class PeersLagNode(Node):
        @staticmethod
        def get_peers_info():
            return {
                node2: _peers_entry(AGREED_SCHEMA_VERSION),
                node3: _peers_entry(EMPTY_SCHEMA_VERSION),
            }

    with unittest.mock.patch("time.sleep") as mocked_sleep:
        err = check_schema_agreement_in_gossip_and_peers(PeersLagNode("127.0.0.1", "node-0"), 3)

    assert mocked_sleep.call_count == 0, "peers lag under gossip agreement must not consume retries"
    assert err == "", "peers lag under gossip agreement must not be reported as an error"


def test_check_group0_tokenring_consistency_consistent_membership_skips_cql_and_ssh(raft_node):
    """Healthy membership (all voters, all in token ring) must cost no CQL connection and no SSH call."""
    raft = RaftFeature(raft_node)
    group0_members = [Group0Member(host_id="host-1", voter=True), Group0Member(host_id="host-2", voter=True)]
    tokenring_members = [
        TokenRingMember(host_id="host-1", ip_address="127.0.0.1"),
        TokenRingMember(host_id="host-2", ip_address="127.0.0.2"),
    ]

    with patch.object(RaftFeature, "search_inconsistent_host_ids") as search:
        events = list(raft.check_group0_tokenring_consistency(group0_members, tokenring_members))

    assert events == []
    search.assert_not_called()
    raft_node.parent_cluster.cql_connection_patient_exclusive.assert_not_called()
    raft_node.get_token_ring_members.assert_not_called()


def test_check_group0_tokenring_consistency_member_missing_from_token_ring_reports_error(raft_node):
    """A group0 member absent from the token ring runs the full search and reports the same error as before,
    even with limited voters cached as on.
    """
    raft_node.parent_cluster.group0_limited_voters_enabled = True
    raft = RaftFeature(raft_node)
    group0_members = [Group0Member(host_id="host-1", voter=True), Group0Member(host_id="host-2", voter=True)]
    tokenring_members = [TokenRingMember(host_id="host-1", ip_address="127.0.0.1")]
    raft_node.get_token_ring_members.return_value = tokenring_members

    with (
        patch("sdcm.utils.raft.is_group0_limited_voters_enabled", return_value=True),
        patch.object(RaftFeature, "get_group0_members", return_value=group0_members),
    ):
        events = list(raft.check_group0_tokenring_consistency(group0_members, tokenring_members))

    raft_node.get_token_ring_members.assert_called_once()
    assert len(events) == 1
    assert events[0].severity == Severity.ERROR
    assert events[0].error == (
        f"Node node-1 has group0 member with host_id host-2 with can_vote True and "
        f"present in token ring False. Inconsistency between group0: {group0_members} "
        f"and tokenring: {tokenring_members}"
    )


def test_check_group0_tokenring_consistency_failed_group0_read_warns(raft_node):
    """A failed group0 read (empty members) with a populated token ring is reported, not passed as consistent."""
    raft = RaftFeature(raft_node)
    tokenring_members = [
        TokenRingMember(host_id="host-1", ip_address="127.0.0.1"),
        TokenRingMember(host_id="host-2", ip_address="127.0.0.2"),
    ]

    with patch.object(RaftFeature, "search_inconsistent_host_ids") as search:
        events = list(raft.check_group0_tokenring_consistency([], tokenring_members))

    assert len(events) == 1
    assert events[0].severity == Severity.WARNING
    assert events[0].error == (
        "Node node-1 could not read group0 members while the token ring has 2 member(s); "
        "group0/token-ring consistency was not checked"
    )
    search.assert_not_called()
    raft_node.parent_cluster.cql_connection_patient_exclusive.assert_not_called()


def test_check_group0_tokenring_consistency_empty_group0_and_token_ring_no_event(raft_node):
    """With both lists empty there is nothing to compare, so no event (unchanged behaviour)."""
    with patch.object(RaftFeature, "search_inconsistent_host_ids") as search:
        events = list(RaftFeature(raft_node).check_group0_tokenring_consistency([], []))

    assert events == []
    search.assert_not_called()


def test_check_group0_tokenring_consistency_without_raft_yields_no_events(raft_node):
    """A node without raft yields nothing, so check_node_health sees it as healthy rather than a None event."""
    assert list(NoRaft(raft_node).check_group0_tokenring_consistency([], [])) == []


def test_check_group0_tokenring_consistency_limited_voters_flag_read_once_per_cluster(
    raft_node, non_voter_group0, non_voter_token_ring
):
    """The limited-voters flag is read once per cluster, not once per node per gate; once cached, a non-voter
    in the token ring is legitimate and costs no CQL or SSH.
    """
    other_node = MagicMock()
    other_node.parent_cluster = raft_node.parent_cluster

    with (
        patch("sdcm.utils.raft.is_group0_limited_voters_enabled", return_value=True) as flag_read,
        patch.object(RaftFeature, "search_inconsistent_host_ids") as search,
    ):
        for node in (raft_node, other_node, raft_node):
            events = list(RaftFeature(node).check_group0_tokenring_consistency(non_voter_group0, non_voter_token_ring))
            assert events == []

    flag_read.assert_called_once()
    raft_node.parent_cluster.cql_connection_patient_exclusive.assert_called_once()
    search.assert_not_called()
    raft_node.get_token_ring_members.assert_not_called()


def test_check_group0_tokenring_consistency_no_limited_voters_non_voter_reports_error(
    raft_node, non_voter_group0, non_voter_token_ring
):
    """Without limited voters a non-voter is broken: the full search runs and reports it."""
    raft_node.get_token_ring_members.return_value = non_voter_token_ring
    raft = RaftFeature(raft_node)

    with (
        patch("sdcm.utils.raft.is_group0_limited_voters_enabled", return_value=False),
        patch.object(RaftFeature, "get_group0_members", return_value=non_voter_group0),
    ):
        events = list(raft.check_group0_tokenring_consistency(non_voter_group0, non_voter_token_ring))

    raft_node.get_token_ring_members.assert_called_once()
    assert raft_node.parent_cluster.group0_limited_voters_enabled is False
    assert len(events) == 1
    assert events[0].severity == Severity.ERROR
    assert "host_id host-2 with can_vote False" in events[0].error


def test_status_events_about_other_nodes_carry_their_subject():
    """Not-UN and missing-node events name the node they are about, so the gate retries them once."""
    gossip_info = {
        node1: {"schema": AGREED_SCHEMA_VERSION, "status": "NORMAL", "dc": "datacenter1"},
        node3: {"schema": AGREED_SCHEMA_VERSION, "status": "NORMAL", "dc": "datacenter1"},
        node4: {"schema": AGREED_SCHEMA_VERSION, "status": "NORMAL", "dc": "datacenter1"},
    }
    events = [
        *check_nodes_status(NODES_STATUS, node1),
        *check_node_status_in_gossip_and_nodetool_status(gossip_info, NODES_STATUS, node1),
    ]

    # node2 is DN (and missing from gossip while not UN: no event), node4 is in gossip but not in nodetool status
    assert [event._subject for event in events] == [node2, node4]
    for event in events:
        assert "_subject" not in json.loads(event.to_json())
        event.dont_publish()


def test_status_events_about_the_reporting_node_have_no_subject():
    """A reporting node that disagrees about itself keeps the full per-node retry."""
    event = next(check_nodes_status({node1: {"status": "DN", "dc": "datacenter1"}}, node1))
    event.dont_publish()

    assert not hasattr(event, "_subject")
