"""Tests for sdcm.nemesis.monkey.streaming module."""

import contextlib
import itertools
import threading
from unittest.mock import MagicMock, call, patch

import pytest

from sdcm.cluster import HOUR_IN_SEC, NodeCleanedAfterDecommissionAborted, NodeStayInClusterAfterDecommission
from sdcm.exceptions import BootstrapStreamErrorFailure, UnsupportedNemesis
from sdcm.mgmt.common import RepairIncrementalMode
from sdcm.nemesis import NemesisRunner
from sdcm.nemesis.monkey.streaming import (
    STOP_EVENT_LOG_GRACE,
    BootstrapStreamingErrorNemesis,
    DecommissionStreamingErrMonkey,
    RebuildStreamingErrMonkey,
    RepairStreamingErrMonkey,
    call_disrupt_func_after_expression_logged,
)
from sdcm.utils.adaptive_timeouts import Operations
from sdcm.utils.raft import Group0MembersNotConsistentWithTokenRingMembersException, TopologyOperations
from unit_tests.unit.nemesis import make_mock_node

MODULE = "sdcm.nemesis.monkey.streaming"

pytestmark = pytest.mark.usefixtures("events")

HARD_REBOOT = {"hard": True, "verify_ssh": True}


class SequentialParallelObject:
    """Stand-in for ParallelObject that runs the callables one by one and records its timeout."""

    timeouts = []

    def __init__(self, objects, timeout):
        self.objects = objects
        self.timeouts.append(timeout)

    def call_objects(self):
        """Run the callables in order, in the calling thread."""
        for func in self.objects:
            func()


@pytest.fixture(autouse=True)
def parallel_object():
    """Run the trigger and the watcher sequentially, in the order the nemesis passes them."""
    SequentialParallelObject.timeouts = []
    with patch(f"{MODULE}.ParallelObject", SequentialParallelObject):
        yield SequentialParallelObject


@pytest.fixture(autouse=True)
def sleep():
    """Skip the real sleeps."""
    with patch(f"{MODULE}.time.sleep") as mock_sleep:
        yield mock_sleep


@pytest.fixture(autouse=True)
def vnodes():
    """Run the nemesis on vnodes, unless a test turns tablets on."""
    with patch(f"{MODULE}.is_tablets_feature_enabled", return_value=False) as mock_tablets:
        yield mock_tablets


class LaggingLogFollower:
    """Log follower whose matching lines show up only on a later read, as with the lagging local log copy."""

    def __init__(self, *reads):
        self.reads = list(reads)

    def __iter__(self):
        return iter(self.reads.pop(0) if self.reads else [])


@pytest.fixture()
def tablets(runner, vnodes):
    """Run the nemesis on a tablets cluster with tablet tables and file streaming on.

    Records the flush, the balancing switch, the log follow and the decommission in ``calls``.
    """
    calls = []

    @contextlib.contextmanager
    def tablet_balancing_disabled(node):
        calls.append(("balancing-off", node))
        try:
            yield
        finally:
            calls.append(("balancing-on", node))

    def follow_system_log(patterns):
        calls.append(("follow", patterns))
        return iter(["matching log line"])

    vnodes.return_value = True
    runner.cluster.get_non_system_ks_cf_with_tablets_list.return_value = ["ks.cf"]
    runner.target_node.follow_system_log.side_effect = follow_system_log
    runner.target_node.run_nodetool.side_effect = lambda sub_cmd, **kwargs: calls.append(("nodetool", sub_cmd))
    with (
        patch(f"{MODULE}.is_file_stream_enabled", return_value=True) as file_stream_enabled,
        patch(f"{MODULE}.tablet_balancing_disabled", side_effect=tablet_balancing_disabled),
    ):
        yield calls, file_stream_enabled


@pytest.fixture()
def destroy_data():
    """Replace the sstable destroy helper, which needs a real node."""
    with patch(f"{MODULE}.destroy_data_and_restart_scylla") as mock_destroy:
        yield mock_destroy


@pytest.fixture()
def runner(base_runner):
    """``base_runner`` whose target node logs the awaited expression right away."""
    target_node = base_runner.target_node
    target_node.follow_system_log.return_value = iter(["matching log line"])
    target_node.raft.get_random_log_message.return_value = MagicMock(log_message="abort here", timeout=100)
    base_runner.cluster.params = {"cluster_backend": "aws"}
    base_runner.node_allocator = MagicMock()
    base_runner.monitoring_set = MagicMock()
    base_runner.current_disruption = "StreamingErr-deadbeef"
    base_runner.reboot_node = MagicMock()
    base_runner.run_repair = MagicMock()
    base_runner.rebuild_or_repair = MagicMock()
    base_runner._add_and_init_new_cluster_nodes = MagicMock()
    return base_runner


@pytest.fixture()
def decommission_monitoring():
    """Replace the decommission monitoring, which talks to the cluster on exit."""
    with patch(f"{MODULE}.FailedDecommissionOperationMonitoring") as mock_monitoring:
        yield mock_monitoring


@pytest.fixture()
def new_node(runner):
    """The node whose bootstrap is aborted, as returned by ``cluster.add_nodes``."""
    node = make_mock_node(name="new-node")
    runner.cluster.add_nodes.return_value = [node]
    return node


@pytest.fixture()
def abort_manager():
    """Replace the bootstrap abort manager and the helpers that need a real cluster."""
    with (
        patch(f"{MODULE}.NodeBootstrapAbortManager") as manager_class,
        patch(f"{MODULE}.skip_on_capacity_issues", side_effect=lambda db_cluster: lambda func: func),
        patch(f"{MODULE}.FailedDecommissionOperationMonitoring"),
    ):
        yield manager_class.return_value


# -- call_disrupt_func_after_expression_logged -------------------------------


def test_watcher_calls_disrupt_func_after_delay(sleep):
    """The disrupt function runs with its kwargs once the expression is logged and the delay passed."""
    disrupt_func = MagicMock()

    call_disrupt_func_after_expression_logged(
        target_node=make_mock_node(),
        log_follower=iter(["matching log line"]),
        disrupt_func=disrupt_func,
        disrupt_func_kwargs={"hard": True},
        delay=7,
    )

    sleep.assert_called_once_with(7)
    disrupt_func.assert_called_once_with(hard=True)


def test_watcher_calls_disrupt_func_without_kwargs():
    """The disrupt function is called with no arguments when no kwargs are given."""
    disrupt_func = MagicMock()

    call_disrupt_func_after_expression_logged(
        target_node=make_mock_node(), log_follower=iter(["matching log line"]), disrupt_func=disrupt_func
    )

    disrupt_func.assert_called_once_with()


def test_watcher_gives_up_when_expression_is_not_logged():
    """The disrupt function is not called when the expression does not show up before the timeout."""
    disrupt_func = MagicMock()
    # time.time is shared with the rest of the process, so the fake clock must never run out
    clock = itertools.count(step=4)

    with patch(f"{MODULE}.time.time", side_effect=lambda: next(clock)):
        disrupted = call_disrupt_func_after_expression_logged(
            target_node=make_mock_node(), log_follower=[], disrupt_func=disrupt_func, timeout=10
        )

    assert disrupted is False
    disrupt_func.assert_not_called()


def test_watcher_returns_true_after_disrupt():
    """The watcher reports that it called the disrupt function."""
    assert call_disrupt_func_after_expression_logged(
        target_node=make_mock_node(), log_follower=iter(["matching log line"]), disrupt_func=MagicMock()
    )


def test_watcher_stop_event_line_arrives_late_still_disrupts(sleep):
    """A line that reaches the local log copy only after the operation ended still triggers the disruption."""
    disrupt_func = MagicMock()
    stop_event = threading.Event()
    stop_event.set()

    disrupted = call_disrupt_func_after_expression_logged(
        target_node=make_mock_node(),
        log_follower=LaggingLogFollower([], ["raft_topology - Decommission succeeded"]),
        disrupt_func=disrupt_func,
        disrupt_func_kwargs={"hard": True},
        stop_event=stop_event,
    )

    assert disrupted is True
    disrupt_func.assert_called_once_with(hard=True)
    sleep.assert_called_once_with(STOP_EVENT_LOG_GRACE)


def test_watcher_stop_event_without_line_gives_up(sleep):
    """The watcher stops after one more read when the operation ended and no line matched."""
    disrupt_func = MagicMock()
    stop_event = threading.Event()
    stop_event.set()

    disrupted = call_disrupt_func_after_expression_logged(
        target_node=make_mock_node(), log_follower=[], disrupt_func=disrupt_func, timeout=600, stop_event=stop_event
    )

    assert disrupted is False
    disrupt_func.assert_not_called()
    sleep.assert_called_once_with(STOP_EVENT_LOG_GRACE)


# -- DecommissionStreamingErrMonkey -------------------------------------------


def test_decommission_interrupted_rebuilds_target_node(runner, parallel_object, decommission_monitoring):
    """A decommission stopped by the reboot leaves the node in the cluster, so the node itself is rebuilt."""
    target_node = runner.target_node
    runner.cluster.verify_decommission.side_effect = NodeStayInClusterAfterDecommission("still in ring")

    DecommissionStreamingErrMonkey(runner).disrupt()

    target_node.raft.get_random_log_message.assert_called_once_with(
        operation=TopologyOperations.DECOMMISSION, random_generator=runner.random
    )
    target_node.follow_system_log.assert_called_once_with(patterns=["abort here"])
    target_node.run_nodetool.assert_called_once_with(
        sub_cmd="decommission", timeout=700, warning_event_on_exception=(Exception,), long_running=True, retry=0
    )
    runner.reboot_node.assert_called_once_with(target_node=target_node, **HARD_REBOOT)
    assert parallel_object.timeouts == [4300]
    assert decommission_monitoring.call_args.kwargs["timeout"] == 4300
    runner._add_and_init_new_cluster_nodes.assert_not_called()
    target_node.wait_node_fully_start.assert_called_once_with()
    runner.rebuild_or_repair.assert_called_once_with(target_node, "After decomission streaming")


def test_decommission_watcher_waits_for_the_pattern_timeout(runner, decommission_monitoring):
    """The watcher waits as long as the chosen log pattern is allowed to take, not the default 10 minutes."""
    runner.cluster.verify_decommission.side_effect = NodeStayInClusterAfterDecommission("still in ring")

    with patch(f"{MODULE}.call_disrupt_func_after_expression_logged") as watcher:
        DecommissionStreamingErrMonkey(runner).disrupt()

    assert watcher.call_args.kwargs["timeout"] == 100
    assert watcher.call_args.kwargs["delay"] == 0
    assert watcher.call_args.kwargs["stop_event"].is_set()


def test_decommission_pattern_not_logged_warns_node_not_rebooted(runner, decommission_monitoring):
    """When the decommission ends with no match, a warning shows that the node was not rebooted."""
    runner.target_node.follow_system_log.return_value = []
    runner.cluster.verify_decommission.side_effect = NodeStayInClusterAfterDecommission("still in ring")

    DecommissionStreamingErrMonkey(runner).disrupt()

    runner.reboot_node.assert_not_called()
    runner.log.warning.assert_called_once_with(
        "Decommission of %s ended before '%s' was logged; node not rebooted", "node1", "abort here"
    )


def test_decommission_tablets_flushes_disables_balancing_then_follows_drain_pattern(
    runner, decommission_monitoring, tablets
):
    """On tablets the flush runs first, then balancing goes off, then the drain line is followed.

    After the flush the drain sends files, and with balancing off no balancing migration matches the line.
    """
    calls, _ = tablets
    runner.cluster.verify_decommission.side_effect = NodeStayInClusterAfterDecommission("still in ring")

    DecommissionStreamingErrMonkey(runner).disrupt()

    verification_node = runner.node_allocator.run_nemesis.return_value.__enter__.return_value
    runner.target_node.raft.get_random_log_message.assert_called_once_with(
        operation=TopologyOperations.DECOMMISSION_TABLETS, random_generator=runner.random
    )
    assert calls == [
        ("nodetool", "flush"),
        ("balancing-off", verification_node),
        ("follow", ["abort here"]),
        ("nodetool", "decommission"),
        ("balancing-on", verification_node),
    ]
    runner.reboot_node.assert_called_once_with(target_node=runner.target_node, **HARD_REBOOT)


def test_decommission_tablets_without_file_stream_raises_unsupported(runner, tablets):
    """Without file streaming, tablet migration never logs the stream_blob line, so the reboot never fires."""
    calls, file_stream_enabled = tablets
    file_stream_enabled.return_value = False

    with pytest.raises(UnsupportedNemesis):
        DecommissionStreamingErrMonkey(runner).disrupt()

    assert calls == []


def test_decommission_tablets_enabled_without_tablet_tables_uses_vnode_patterns(
    runner, decommission_monitoring, vnodes
):
    """A tablets cluster with only vnode keyspaces keeps the vnode patterns, balancing and the memtables."""
    vnodes.return_value = True
    runner.cluster.get_non_system_ks_cf_with_tablets_list.return_value = []
    runner.cluster.verify_decommission.side_effect = NodeStayInClusterAfterDecommission("still in ring")

    with patch(f"{MODULE}.tablet_balancing_disabled") as balancing_disabled:
        DecommissionStreamingErrMonkey(runner).disrupt()

    runner.target_node.raft.get_random_log_message.assert_called_once_with(
        operation=TopologyOperations.DECOMMISSION, random_generator=runner.random
    )
    balancing_disabled.assert_not_called()
    assert call("flush") not in runner.target_node.run_nodetool.call_args_list


def test_rebuild_or_repair_rebuilds_the_given_node():
    """On vnodes the rebuild runs on the node passed in, which can be the replacement of the target node."""
    nemesis_runner = MagicMock()
    nemesis_runner.repair_nodetool_rebuild = lambda node=None: NemesisRunner.repair_nodetool_rebuild(
        nemesis_runner, node
    )
    new_node = make_mock_node(name="new-node")

    with (
        patch("sdcm.nemesis.is_tablets_feature_enabled", return_value=False),
        patch("sdcm.nemesis.adaptive_timeout") as adaptive_timeout,
    ):
        NemesisRunner.rebuild_or_repair(nemesis_runner, new_node, "After decomission streaming")

    new_node.run_nodetool.assert_called_once_with("rebuild", long_running=True, retry=0)
    nemesis_runner.target_node.run_nodetool.assert_not_called()
    adaptive_timeout.assert_called_once_with(Operations.REBUILD, new_node, timeout=HOUR_IN_SEC)


@pytest.mark.parametrize(
    "verify_side_effect",
    [
        pytest.param(None, id="decommission_completed"),
        pytest.param(NodeCleanedAfterDecommissionAborted("cleaned"), id="group0_cleaned"),
    ],
)
def test_decommission_completed_adds_and_rebuilds_new_node(runner, decommission_monitoring, verify_side_effect):
    """When the target node left the cluster, a node is added to its rack and rebuilt instead."""
    target_node = runner.target_node
    new_node = make_mock_node(name="new-node", is_seed=False)
    runner._add_and_init_new_cluster_nodes.return_value = [new_node]
    runner.cluster.verify_decommission.side_effect = verify_side_effect

    DecommissionStreamingErrMonkey(runner).disrupt()

    runner._add_and_init_new_cluster_nodes.assert_called_once_with(count=1, rack="rack1")
    new_node.set_seed_flag.assert_not_called()
    new_node.wait_node_fully_start.assert_called_once_with()
    target_node.wait_node_fully_start.assert_not_called()
    runner.rebuild_or_repair.assert_called_once_with(new_node, "After decomission streaming")


def test_decommission_completed_passes_seed_role_to_new_node(runner, decommission_monitoring):
    """The node that replaces a decommissioned seed becomes a seed."""
    runner.target_node.is_seed = True
    new_node = make_mock_node(name="new-node", is_seed=False)
    runner._add_and_init_new_cluster_nodes.return_value = [new_node]

    DecommissionStreamingErrMonkey(runner).disrupt()

    new_node.set_seed_flag.assert_called_once_with(True)
    runner.cluster.update_seed_provider.assert_called_once_with()


@pytest.mark.parametrize(
    "verify_error",
    [
        pytest.param(Group0MembersNotConsistentWithTokenRingMembersException("ghost"), id="inconsistent_group0"),
        pytest.param(RuntimeError("unexpected"), id="unexpected_error"),
    ],
)
def test_decommission_fails_when_its_state_is_unknown(runner, decommission_monitoring, verify_error):
    """Ghost group0 members or a failed status check fail the nemesis, and no node is added."""
    runner.cluster.verify_decommission.side_effect = verify_error

    with pytest.raises(type(verify_error)):
        DecommissionStreamingErrMonkey(runner).disrupt()

    runner._add_and_init_new_cluster_nodes.assert_not_called()
    runner.rebuild_or_repair.assert_not_called()


# -- RebuildStreamingErrMonkey -------------------------------------------------


@pytest.mark.parametrize(
    "tablets_enabled, expected",
    [
        pytest.param(False, None, id="vnodes"),
        pytest.param(
            True, "Rebuild is not supported with tablets. Skipping nemesis (scylladb/scylladb#17575)", id="tablets"
        ),
    ],
)
def test_rebuild_precheck(runner, tablets_enabled, expected):
    """The precheck rejects a node with tablets and accepts a node with vnodes."""
    with patch(f"{MODULE}.is_tablets_feature_enabled", return_value=tablets_enabled):
        assert RebuildStreamingErrMonkey(runner).precheck(runner.target_node) == expected


@pytest.mark.parametrize(
    "backend, timeout",
    [pytest.param("aws", 1800, id="aws"), pytest.param("azure", 3000, id="azure")],
)
def test_rebuild_interrupted_then_rebuilt_again(runner, parallel_object, destroy_data, backend, timeout):
    """The first rebuild is stopped by a hard reboot and a second one runs to completion."""
    target_node = runner.target_node
    runner.cluster.params = {"cluster_backend": backend}

    with patch(f"{MODULE}.adaptive_timeout") as adaptive_timeout:
        RebuildStreamingErrMonkey(runner).disrupt()

    destroy_data.assert_called_once_with(runner)
    target_node.follow_system_log.assert_called_once_with(patterns=["rebuild from dc:"])
    assert target_node.run_nodetool.call_args_list == [
        call(
            sub_cmd="rebuild",
            warning_event_on_exception=(Exception,),
            long_running=True,
            retry=0,
            timeout=timeout // 2,
        ),
        call("rebuild", long_running=True, retry=0),
    ]
    runner.reboot_node.assert_called_once_with(target_node=target_node, **HARD_REBOOT)
    assert parallel_object.timeouts == [timeout + 60]
    target_node.wait_node_fully_start.assert_called_once_with(timeout=300)
    adaptive_timeout.assert_called_once_with(Operations.REBUILD, target_node, timeout=HOUR_IN_SEC * 48)


# -- RepairStreamingErrMonkey --------------------------------------------------


@pytest.mark.parametrize(
    "backend, timeout",
    [pytest.param("aws", 1200, id="aws"), pytest.param("azure", 2400, id="azure")],
)
def test_repair_interrupted_then_node_healed(runner, parallel_object, destroy_data, backend, timeout):
    """The cluster is repaired first, then the node repair is stopped by a hard reboot and the node is healed."""
    target_node = runner.target_node
    runner.cluster.params = {"cluster_backend": backend}
    calls = MagicMock()
    calls.attach_mock(runner.run_repair, "run_repair")
    calls.attach_mock(destroy_data, "destroy_data")

    with patch(f"{MODULE}.temporarily_disable_auto_repair") as disable_auto_repair:
        RepairStreamingErrMonkey(runner).disrupt()

    assert calls.mock_calls == [
        call.run_repair(),
        call.destroy_data(runner, skip_sstables_with_tombstones=True),
    ]
    disable_auto_repair.assert_called_once_with(target_node)
    target_node.follow_system_log.assert_called_once_with(patterns=["Repair 1 out of"])
    target_node.run_nodetool.assert_called_once_with(
        sub_cmd="repair", warning_event_on_exception=(Exception,), long_running=True, retry=0, timeout=600
    )
    runner.reboot_node.assert_called_once_with(target_node=target_node, **HARD_REBOOT)
    assert parallel_object.timeouts == [timeout]
    target_node.wait_node_fully_start.assert_called_once_with()
    runner.rebuild_or_repair.assert_called_once_with(
        target_node, reason="After destroy", incremental_mode=RepairIncrementalMode.FULL
    )


# -- BootstrapStreamingErrorNemesis --------------------------------------------


def test_bootstrap_aborted_restarted_and_node_decommissioned(runner, new_node, abort_manager, sleep):
    """A node that joins on the second attempt stays for 5 minutes and is then decommissioned."""
    target_node = runner.target_node
    new_node.db_up.return_value = True
    target_node.raft.is_cluster_topology_consistent.return_value = True

    BootstrapStreamingErrorNemesis(runner).disrupt()

    runner.cluster.add_nodes.assert_called_once_with(
        count=1, dc_idx=0, enable_auto_bootstrap=True, rack="rack1", disruption_name="StreamingErr-deadbeef"
    )
    target_node.raft.get_random_log_message.assert_called_once_with(
        operation=TopologyOperations.BOOTSTRAP, random_generator=runner.random
    )
    abort_manager.run_bootstrap_and_abort_with_action.assert_called_once_with(
        target_node.raft.get_random_log_message.return_value, abort_action=new_node.stop_scylla
    )
    abort_manager.clean_and_restart_bootstrap_after_abort.assert_called_once_with()
    abort_manager.clean_unbootstrapped_node.assert_not_called()
    sleep.assert_called_once_with(300)
    runner.cluster.decommission.assert_called_once_with(new_node, timeout=7200)


@pytest.mark.parametrize(
    "db_up, topology_consistent",
    [
        pytest.param(False, True, id="node_down"),
        pytest.param(True, False, id="topology_inconsistent"),
    ],
)
def test_bootstrap_failed_cleans_node_and_fails(runner, new_node, abort_manager, db_up, topology_consistent):
    """A node that does not join after the restart is cleaned from the cluster and the nemesis fails."""
    new_node.db_up.return_value = db_up
    runner.target_node.raft.is_cluster_topology_consistent.return_value = topology_consistent

    with pytest.raises(BootstrapStreamErrorFailure, match="Node new-node failed to bootstrap"):
        BootstrapStreamingErrorNemesis(runner).disrupt()

    abort_manager.clean_unbootstrapped_node.assert_called_once_with()
    runner.cluster.decommission.assert_not_called()
