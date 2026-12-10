"""
Module containing the streaming error nemesis classes.

Each nemesis starts an operation that streams data (decommission, rebuild,
repair, bootstrap), interrupts it in the middle and then brings the cluster
back to a healthy state.
"""

import contextlib
import threading
import time
from collections.abc import Callable, Iterable
from functools import partial

from sdcm.cluster import (
    HOUR_IN_SEC,
    BaseNode,
    NodeCleanedAfterDecommissionAborted,
    NodeStayInClusterAfterDecommission,
)
from sdcm.exceptions import BootstrapStreamErrorFailure, UnsupportedNemesis
from sdcm.mgmt.common import RepairIncrementalMode
from sdcm.nemesis import NemesisBaseClass, NemesisRunner, target_data_nodes
from sdcm.nemesis.utils.common import destroy_data_and_restart_scylla
from sdcm.sct_events.database import DatabaseLogEvent
from sdcm.sct_events.filters import DbEventsFilter
from sdcm.sct_events.group_common_events import (
    ignore_raft_applier_gate_closed_errors,
    suppress_expected_unavailability_errors,
)
from sdcm.utils.adaptive_timeouts import Operations, adaptive_timeout
from sdcm.utils.decorators import skip_on_capacity_issues
from sdcm.utils.features import is_tablets_feature_enabled
from sdcm.utils.parallel_object import ParallelObject
from sdcm.utils.raft import Group0MembersNotConsistentWithTokenRingMembersException, TopologyOperations
from sdcm.utils.raft.common import NodeBootstrapAbortManager
from sdcm.utils.tablets.common import (
    is_file_stream_enabled,
    tablet_balancing_disabled,
    temporarily_disable_auto_repair,
)
from sdcm.utils.topology_ops import FailedDecommissionOperationMonitoring

# Azure can take up to 20 minutes to initiate a reboot.
AZURE_REBOOT_EXTRA_TIMEOUT = 1200
# Seconds the watcher waits for the local copy of the node log after the operation ended.
STOP_EVENT_LOG_GRACE = 10


def call_disrupt_func_after_expression_logged(
    target_node: BaseNode,
    log_follower: Iterable[str],
    disrupt_func: Callable,
    disrupt_func_kwargs: dict | None = None,
    sleep: int = 1,
    delay: int = 10,
    timeout: int = 600,
    stop_event: threading.Event | None = None,
) -> bool:
    """Call `disrupt_func` once the followed expression shows up in the node log.

    The errors that an interrupted streaming operation logs on the target node
    are filtered out while waiting and while `disrupt_func` runs.

    Args:
        target_node: Node whose streaming errors are expected.
        log_follower: Iterator that yields the log lines matching the expression.
        disrupt_func: Callable that interrupts the operation.
        disrupt_func_kwargs: Keyword arguments for `disrupt_func`.
        sleep: Seconds between two checks of the log.
        delay: Seconds to wait between the match and the call of `disrupt_func`.
        timeout: Seconds to wait for the expression. `disrupt_func` is not called when it expires.
        stop_event: Set when the operation ended. The log is read once more after a short wait, then the wait stops.

    Returns:
        True when `disrupt_func` was called, False when the timeout expired or `stop_event` stopped the wait.
    """
    start_time = time.time()

    with (
        DbEventsFilter(
            db_event=DatabaseLogEvent.RUNTIME_ERROR,
            line="This node was decommissioned and will not rejoin",
            node=target_node,
        ),
        DbEventsFilter(
            db_event=DatabaseLogEvent.RUNTIME_ERROR, line="Fail to send STREAM_MUTATION_DONE", node=target_node
        ),
        DbEventsFilter(db_event=DatabaseLogEvent.DATABASE_ERROR, line="streaming::stream_exception", node=target_node),
        DbEventsFilter(db_event=DatabaseLogEvent.RUNTIME_ERROR, line="got error in row level repair", node=target_node),
    ):
        while time.time() - start_time < timeout:
            if list(log_follower):
                time.sleep(delay)
                disrupt_func(**(disrupt_func_kwargs or {}))
                return True
            if stop_event and stop_event.is_set():
                # The local log copy lags the node, so a line logged just before nodetool returned can still arrive.
                time.sleep(STOP_EVENT_LOG_GRACE)
                if list(log_follower):
                    disrupt_func(**(disrupt_func_kwargs or {}))
                    return True
                break
            time.sleep(sleep)
    return False


def _hard_reboot_after_expression_logged(runner: NemesisRunner, log_follower: Iterable[str], **kwargs) -> Callable:
    """Build the watcher that hard reboots the target node once the followed expression is logged."""
    return partial(
        call_disrupt_func_after_expression_logged,
        target_node=runner.target_node,
        log_follower=log_follower,
        disrupt_func=runner.reboot_node,
        disrupt_func_kwargs={"target_node": runner.target_node, "hard": True, "verify_ssh": True},
        **kwargs,
    )


def _reboot_timeout(runner: NemesisRunner, timeout: int) -> int:
    """Extend `timeout` on the backends where a reboot takes long to start."""
    if runner.cluster.params.get("cluster_backend") == "azure":
        timeout += AZURE_REBOOT_EXTRA_TIMEOUT
    return timeout


class DecommissionStreamingErrMonkey(NemesisBaseClass):
    """Start a decommission, hard reboot the node once unbootstrapping starts, then rebuild or re-add the node."""

    disruptive = True
    topology_changes = True

    def _replace_node_if_decommissioned(self) -> BaseNode | None:
        """Add a new node when the decommission completed despite the reboot.

        Returns:
            The new node, or None when the target node is still in the cluster.
        """
        target_node = self.runner.target_node
        target_is_seed = target_node.is_seed
        try:
            self.runner.cluster.verify_decommission(target_node)
        except NodeStayInClusterAfterDecommission:
            self.runner.log.debug("The decommission of target node is successfully interrupted")
            return None
        except NodeCleanedAfterDecommissionAborted:
            self.runner.log.debug("Decommission aborted, Group0 was cleaned successfully. New node will be added")
        except Group0MembersNotConsistentWithTokenRingMembersException as exc:
            self.runner.log.error("Cluster state could be not predictable due to ghost members in raft group0: %s", exc)
            raise

        self.runner.log.info("Decommission might complete before stopping it. Re-add a new node")
        self.runner.actions_log.info("Add new node start")
        new_node = self.runner._add_and_init_new_cluster_nodes(count=1, rack=target_node.rack)[0]
        self.runner.actions_log.info(f"Add new node finished: {new_node.name}")
        if new_node.is_seed != target_is_seed:
            new_node.set_seed_flag(target_is_seed)
            self.runner.cluster.update_seed_provider()
        return new_node

    def disrupt(self):
        """Decommission the target node, hard reboot it mid-operation, then rebuild it or its replacement."""
        target_node = self.runner.target_node
        with_tablets = is_tablets_feature_enabled(target_node)
        if with_tablets and self.runner.cluster.get_non_system_ks_cf_with_tablets_list(db_node=target_node):
            if not is_file_stream_enabled(target_node):
                raise UnsupportedNemesis(
                    "Tablet migration without file streaming does not log the stream_blob line that triggers the reboot"
                )
            operation = TopologyOperations.DECOMMISSION_TABLETS
        else:
            operation = TopologyOperations.DECOMMISSION
        terminate_pattern = target_node.raft.get_random_log_message(
            operation=operation, random_generator=self.runner.random
        )
        self.runner.log.debug("Reboot node after log message: '%s'", terminate_pattern.log_message)

        nodetool_decommission_timeout = terminate_pattern.timeout + 600
        full_operations_timeout = nodetool_decommission_timeout + 3600
        decommission_finished = threading.Event()

        def trigger():
            try:
                target_node.run_nodetool(
                    sub_cmd="decommission",
                    timeout=nodetool_decommission_timeout,
                    warning_event_on_exception=(Exception,),
                    long_running=True,
                    retry=0,
                )
            finally:
                decommission_finished.set()

        if operation == TopologyOperations.DECOMMISSION_TABLETS:
            # A tablet with data only in memtables sends no files, so it never logs "Finished sending".
            target_node.run_nodetool("flush")

        with contextlib.ExitStack() as stack:
            stack.enter_context(suppress_expected_unavailability_errors())
            for expected_start_failed_context in target_node.raft.get_severity_change_filters_scylla_start_failed(
                terminate_pattern.timeout
            ):
                stack.enter_context(expected_start_failed_context)
            with (
                self.runner.node_allocator.run_nemesis(nemesis_label="DecommissionStreamingErr") as verification_node,
                # Scylla still drains a leaving node with balancing off, and no balancing migration off the
                # target logs "Finished sending". The target can be gone at exit, so the verification node runs it.
                tablet_balancing_disabled(verification_node)
                if operation == TopologyOperations.DECOMMISSION_TABLETS
                else contextlib.nullcontext(),
                FailedDecommissionOperationMonitoring(
                    target_node=target_node, verification_node=verification_node, timeout=full_operations_timeout
                ),
                self.runner.action_log_scope(f"Reboot {target_node.name} node during decommission streaming"),
            ):
                log_follower = target_node.follow_system_log(patterns=[terminate_pattern.log_message])
                reboot_after_pattern = _hard_reboot_after_expression_logged(
                    self.runner,
                    log_follower,
                    timeout=terminate_pattern.timeout,
                    delay=0,
                    stop_event=decommission_finished,
                )

                def watcher():
                    if not reboot_after_pattern():
                        self.runner.log.warning(
                            "Decommission of %s ended before '%s' was logged; node not rebooted",
                            target_node.name,
                            terminate_pattern.log_message,
                        )

                ParallelObject(objects=[trigger, watcher], timeout=full_operations_timeout).call_objects()
            node_to_rebuild = self._replace_node_if_decommissioned() or target_node
            node_to_rebuild.wait_node_fully_start()
            self.runner.rebuild_or_repair(node_to_rebuild, "After decomission streaming")


class RebuildStreamingErrMonkey(NemesisBaseClass):
    """Delete sstables on the target node, start nodetool rebuild, hard reboot it mid-stream and rebuild again."""

    disruptive = True

    def precheck(self, node) -> str | None:
        """Require vnodes, since rebuild is not supported with tablets."""
        if is_tablets_feature_enabled(node):
            return "Rebuild is not supported with tablets. Skipping nemesis (scylladb/scylladb#17575)"
        return None

    def disrupt(self):
        """Destroy data on the target node, interrupt its rebuild with a hard reboot, then rebuild it again."""
        target_node = self.runner.target_node
        with suppress_expected_unavailability_errors():
            destroy_data_and_restart_scylla(self.runner)

            timeout = _reboot_timeout(self.runner, 1800)
            trigger = partial(
                target_node.run_nodetool,
                sub_cmd="rebuild",
                warning_event_on_exception=(Exception,),
                long_running=True,
                retry=0,
                timeout=timeout // 2,
            )
            log_follower = target_node.follow_system_log(patterns=["rebuild from dc:"])
            watcher = _hard_reboot_after_expression_logged(self.runner, log_follower, timeout=timeout, delay=1)

            with self.runner.action_log_scope(f"Rebuild data after destroy on {target_node.name} node"):
                ParallelObject(objects=[trigger, watcher], timeout=timeout + 60).call_objects()
            target_node.wait_node_fully_start(timeout=300)
            with (
                adaptive_timeout(Operations.REBUILD, target_node, timeout=HOUR_IN_SEC * 48),
                self.runner.action_log_scope(f"Rebuild data after destroy on {target_node.name} node"),
            ):
                target_node.run_nodetool("rebuild", long_running=True, retry=0)


class RepairStreamingErrMonkey(NemesisBaseClass):
    """Delete sstables on the target node, start nodetool repair, hard reboot it mid-stream and rebuild or repair it."""

    disruptive = True

    def disrupt(self):
        """Repair the cluster, destroy data on the target node, interrupt its repair with a hard reboot, then heal it."""
        target_node = self.runner.target_node
        # The cluster repair before the data destroy avoids c-s data validation errors,
        # see https://github.com/scylladb/scylladb/issues/21428
        self.runner.log.debug("Cluster repair starts")
        self.runner.run_repair()
        with suppress_expected_unavailability_errors():
            # Skip sstables with tombstones: deleting them could resurrect shadowed data, and the
            # following repair would then propagate the resurrected data to the other replicas.
            destroy_data_and_restart_scylla(self.runner, skip_sstables_with_tombstones=True)
            # Auto-repair session log lines would match the "Repair 1 out of" watcher below and
            # reboot the node before the nemesis repair even starts (SCT-905)
            with temporarily_disable_auto_repair(target_node):
                trigger = partial(
                    target_node.run_nodetool,
                    sub_cmd="repair",
                    warning_event_on_exception=(Exception,),
                    long_running=True,
                    retry=0,
                    timeout=600,
                )
                log_follower = target_node.follow_system_log(patterns=["Repair 1 out of"])
                watcher = _hard_reboot_after_expression_logged(self.runner, log_follower, delay=1)

                with self.runner.action_log_scope(f"Repair data after destroy on {target_node.name} node"):
                    ParallelObject(
                        objects=[trigger, watcher], timeout=_reboot_timeout(self.runner, 1200)
                    ).call_objects()

                target_node.wait_node_fully_start()
                self.runner.rebuild_or_repair(
                    target_node, reason="After destroy", incremental_mode=RepairIncrementalMode.FULL
                )


@target_data_nodes
class BootstrapStreamingErrorNemesis(NemesisBaseClass):
    """Add a node, abort its bootstrap mid-streaming, clean group0, re-bootstrap it and decommission it.

    The bootstrap is aborted at a random point, picked by a log message. An aborted
    bootstrap can be restarted, so the node is expected to join the cluster on the
    second attempt. When it does not, the node is cleaned from the cluster and the
    nemesis fails.
    """

    disruptive = True
    topology_changes = True

    def disrupt(self):
        """Abort the bootstrap of a new node, restart it, then decommission the node."""
        runner = self.runner
        target_node = runner.target_node
        runner.cluster.wait_all_nodes_un()

        new_node: BaseNode = skip_on_capacity_issues(db_cluster=runner.tester.db_cluster)(runner.cluster.add_nodes)(
            count=1,
            dc_idx=target_node.dc_idx,
            enable_auto_bootstrap=True,
            rack=target_node.rack,
            disruption_name=runner.current_disruption,
        )[0]
        runner.monitoring_set.reconfigure_scylla_monitoring()
        runner.actions_log.info(f"Added new node : {new_node.name}")
        terminate_pattern = target_node.raft.get_random_log_message(
            operation=TopologyOperations.BOOTSTRAP, random_generator=runner.random
        )
        bootstrap_abort_manager = NodeBootstrapAbortManager(
            bootstrap_node=new_node, verification_node=target_node, actions_log=runner.actions_log
        )

        with suppress_expected_unavailability_errors(), ignore_raft_applier_gate_closed_errors():
            bootstrap_abort_manager.run_bootstrap_and_abort_with_action(
                terminate_pattern, abort_action=new_node.stop_scylla
            )
            bootstrap_abort_manager.clean_and_restart_bootstrap_after_abort()

            if not (new_node.db_up() and target_node.raft.is_cluster_topology_consistent()):
                with runner.action_log_scope(f"Clean unbootrapped {new_node.name} node"):
                    bootstrap_abort_manager.clean_unbootstrapped_node()
                raise BootstrapStreamErrorFailure(f"Node {new_node.name} failed to bootstrap. See log for more details")

        if new_node.db_up() and target_node.raft.is_cluster_topology_consistent():
            runner.log.info("Wait 5 minutes with new topology")
            time.sleep(300)
            runner.log.info("Decommission added node")
            decommission_timeout = 7200
            with (
                runner.node_allocator.run_nemesis(
                    nemesis_label="BootstrapStreaminError", node_list=runner.cluster.get_nodes_up_and_normal()
                ) as verification_node,
                FailedDecommissionOperationMonitoring(
                    target_node=new_node, verification_node=verification_node, timeout=decommission_timeout + 100
                ),
                runner.action_log_scope(f"Decommission {new_node.name} node"),
            ):
                runner.cluster.decommission(new_node, timeout=decommission_timeout)
