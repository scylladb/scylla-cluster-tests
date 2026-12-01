"""Tests for the clearing of pre-scrub snapshots by the scrub nemeses of NemesisRunner."""

from unittest.mock import MagicMock, call, patch

import pytest
from invoke import Result, UnexpectedExit

from sdcm.exceptions import WaitForTimeoutError, WatcherCallableException
from sdcm.nemesis import NemesisRunner
from unit_tests.unit.nemesis import TestNemesisClass, make_mock_node
from unit_tests.unit.nemesis.fake_cluster import FakeTester


@pytest.fixture()
def runner(events):
    """Nemesis runner on a cluster with the ``ks1.tbl1`` table and two test keyspaces."""
    cluster = MagicMock()
    cluster.get_non_system_ks_cf_list.return_value = ["ks1.tbl1"]
    cluster.get_test_keyspaces.return_value = ["ks1", "ks2"]
    runner = TestNemesisClass(FakeTester(db_cluster=cluster), None)
    runner.target_node = make_mock_node()
    return runner


@pytest.fixture()
def runner_with_failed_watcher(runner):
    """``runner`` whose watcher of the started scrub times out, so the scrub is not stopped."""
    with patch("sdcm.nemesis.CompactionOps") as mock_compaction_ops:
        mock_compaction_ops.return_value.stop_on_user_compaction_logged.side_effect = TimeoutError("timed out")
        yield runner


@pytest.fixture()
def runner_with_failed_scrub(runner):
    """``runner`` whose nodetool scrub fails on the target node, as it does when Scylla aborts during the scrub."""
    runner.target_node.run_nodetool.side_effect = UnexpectedExit(Result(exited=1))
    with patch("sdcm.nemesis.adaptive_timeout"):
        yield runner


@pytest.fixture()
def mock_clear():
    """Stub ``clear_snapshots``, which runs nodetool on the nodes."""
    with patch("sdcm.nemesis.clear_snapshots") as mock_clear:
        yield mock_clear


@pytest.mark.parametrize(
    "disrupt_method",
    [
        pytest.param(NemesisRunner.disrupt_start_stop_scrub_compaction, id="scrub"),
        pytest.param(NemesisRunner.disrupt_start_stop_validation_compaction, id="validation"),
    ],
)
def test_start_stop_scrub_clears_snapshot_when_watcher_fails(runner_with_failed_watcher, mock_clear, disrupt_method):
    """A watcher that did not stop the scrub fails the nemesis, and the pre-scrub snapshot is still cleared."""
    with pytest.raises(WatcherCallableException):
        disrupt_method(runner_with_failed_watcher)

    mock_clear.assert_called_once_with([runner_with_failed_watcher.target_node], "pre-scrub-", "ks1", "tbl1")


@pytest.mark.parametrize(
    "wait_db_up_error",
    [
        pytest.param(None, id="node-comes-back"),
        pytest.param(WaitForTimeoutError("node1 is down"), id="node-stays-down"),
    ],
)
def test_corrupt_then_scrub_clears_snapshots_when_scrub_fails(runner_with_failed_scrub, mock_clear, wait_db_up_error):
    """A failed scrub fails the nemesis with its own error; the node is waited for and the snapshots are cleared."""
    target_node = runner_with_failed_scrub.target_node
    target_node.wait_db_up.side_effect = wait_db_up_error

    with pytest.raises(UnexpectedExit):
        NemesisRunner.disrupt_corrupt_then_scrub(runner_with_failed_scrub)

    target_node.wait_db_up.assert_called_once_with()
    assert mock_clear.call_args_list == [
        call([target_node], "pre-scrub-", "ks1"),
        call([target_node], "pre-scrub-", "ks2"),
    ]
