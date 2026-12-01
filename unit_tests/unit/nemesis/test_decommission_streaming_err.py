"""Tests for the terminate pattern choice of NemesisRunner.start_and_interrupt_decommission_streaming."""

import random
from unittest.mock import MagicMock, patch

import pytest

from sdcm.nemesis import NemesisRunner
from sdcm.utils.raft import ABORT_DECOMMISSION_LOG_PATTERNS, ABORT_DECOMMISSION_TABLETS_LOG_PATTERNS, RaftFeature
from unit_tests.unit.nemesis import make_mock_node


class StopAfterLogFollower(Exception):
    """Stops the nemesis after it creates the log follower, so the test needs no cluster."""


@pytest.fixture
def runner():
    target_node = make_mock_node()
    target_node.parent_cluster.params = {"cluster_backend": "aws"}
    target_node.raft = RaftFeature(target_node)
    return MagicMock(target_node=target_node, random=random.Random(11))


def start_until_log_follower(runner, tablets_enabled, tablet_tables, calls):
    def follow_system_log(patterns):
        calls.append(("follow", patterns))
        raise StopAfterLogFollower

    runner.cluster.get_non_system_ks_cf_with_tablets_list.return_value = tablet_tables
    runner.target_node.follow_system_log.side_effect = follow_system_log
    with (
        patch("sdcm.nemesis.is_tablets_feature_enabled", return_value=tablets_enabled),
        patch("sdcm.nemesis.wait_tablets_balanced", side_effect=lambda node: calls.append(("balanced", node))),
        pytest.raises(StopAfterLogFollower),
    ):
        NemesisRunner.start_and_interrupt_decommission_streaming(runner)


def test_decommission_streaming_tablet_tables_waits_balanced_then_follows_drain_pattern(runner):
    calls = []

    start_until_log_follower(runner, tablets_enabled=True, tablet_tables=["ks.cf"], calls=calls)

    tablet_patterns = [pattern.log_message for pattern in ABORT_DECOMMISSION_TABLETS_LOG_PATTERNS]
    assert calls == [("balanced", runner.target_node), ("follow", tablet_patterns)]


@pytest.mark.parametrize(
    "tablets_enabled,tablet_tables",
    [
        pytest.param(True, [], id="tablets-without-tablet-tables"),
        pytest.param(False, [], id="vnodes"),
    ],
)
def test_decommission_streaming_without_tablet_tables_follows_vnode_pattern(runner, tablets_enabled, tablet_tables):
    calls = []

    start_until_log_follower(runner, tablets_enabled=tablets_enabled, tablet_tables=tablet_tables, calls=calls)

    vnode_patterns = {pattern.log_message for pattern in ABORT_DECOMMISSION_LOG_PATTERNS}
    assert len(calls) == 1
    kind, patterns = calls[0]
    assert kind == "follow"
    assert len(patterns) == 1
    assert patterns[0] in vnode_patterns
