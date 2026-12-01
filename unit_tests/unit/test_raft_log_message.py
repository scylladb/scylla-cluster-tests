"""Tests for RaftFeatureOperations.get_random_log_message seeding behaviour."""

import random
from unittest.mock import MagicMock

import pytest

from sdcm.utils.raft import ABORT_DECOMMISSION_TABLETS_LOG_PATTERNS, RaftFeature, TopologyOperations

DRAWS = 10
STREAM_BLOB_FINISHED = r"stream_blob - stream_sstables\[[0-9a-f-]+\] Finished sending"


@pytest.fixture
def raft():
    """RaftFeature over a mock node whose cluster runs on the aws backend, so timeouts resolve."""
    node = MagicMock()
    node.parent_cluster.params = {"cluster_backend": "aws"}
    return RaftFeature(node)


@pytest.mark.parametrize(
    "operation,distinct_picks_expected",
    [
        pytest.param(TopologyOperations.DECOMMISSION, True, id="decommission"),
        pytest.param(TopologyOperations.DECOMMISSION_TABLETS, False, id="decommission-tablets"),
        pytest.param(TopologyOperations.BOOTSTRAP, True, id="bootstrap"),
    ],
)
def test_get_random_log_message_same_seed_replays_a_varying_sequence(raft, operation, distinct_picks_expected):
    """Two generators with the same seed pick the same patterns in the same order, and the picks vary
    along the run when the operation has more than one pattern; the helper used to re-seed before every
    draw and so returned one pattern forever. The tablet decommission has one pattern only.
    """
    generator_a, generator_b = random.Random(11), random.Random(11)

    picks_a = [raft.get_random_log_message(operation, random_generator=generator_a) for _ in range(DRAWS)]
    picks_b = [raft.get_random_log_message(operation, random_generator=generator_b) for _ in range(DRAWS)]

    assert picks_a == picks_b
    assert (len(set(picks_a)) > 1) is distinct_picks_expected


def test_get_random_log_message_decommission_tablets_picks_only_drain_streaming_pattern(raft):
    """The API-call patterns come before the tablet drain, so the tablet path waits only for drain streaming."""
    generator = random.Random(11)

    picks = {
        raft.get_random_log_message(TopologyOperations.DECOMMISSION_TABLETS, random_generator=generator).log_message
        for _ in range(DRAWS)
    }

    assert [pattern.log_message for pattern in ABORT_DECOMMISSION_TABLETS_LOG_PATTERNS] == [STREAM_BLOB_FINISHED]
    assert picks == {STREAM_BLOB_FINISHED}
