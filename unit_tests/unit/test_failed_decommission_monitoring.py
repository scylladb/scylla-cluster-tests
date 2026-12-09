"""Tests for FailedDecommissionOperationMonitoring.is_node_decommissioning."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.remote.base import RetryableNetworkException
from sdcm.utils.topology_ops import FailedDecommissionOperationMonitoring, NodeStatus

TARGET_IP = "10.0.0.3"
TARGET_HOST_ID = "c6b9b533-2a7b-489c-975f-b06be7f34f21"
OTHER_HOST_ID = "98dcba80-f850-11f0-8e7a-fb0a23d80219"
TASKS_HEADER = (
    "task_id                              type         kind    scope   state   sequence_number keyspace table "
    "entity                               shard start_time           end_time"
)


def tasks_list_output(task_type: str, state: str, entity: str) -> str:
    """Output of `nodetool tasks list node_ops` with one task."""
    row = (
        f"3e1352f2-f851-11f0-baee-91a4c04b9eaf {task_type:<12} cluster cluster {state:<7} 0               "
        f"               {entity} 0"
    )
    return f"{TASKS_HEADER}\n{row}\n"


def transport_error() -> RetryableNetworkException:
    """Error that the remoter raises even with ignore_status."""
    return RetryableNetworkException("connection reset", original=ConnectionResetError("connection reset"))


@pytest.fixture
def monitoring():
    """Monitoring of a mock target node, checked through a mock verification node."""
    target_node = MagicMock()
    target_node.ip_address = TARGET_IP
    return FailedDecommissionOperationMonitoring(target_node=target_node, verification_node=MagicMock())


def set_node_status(status: str):
    """Make system.cluster_status show the target in `status`."""
    return patch(
        "sdcm.utils.topology_ops.get_node_state_by_ip",
        return_value=NodeStatus(ip_address=TARGET_IP, host_id=TARGET_HOST_ID, status=status, up=True),
    )


def test_is_node_decommissioning_decommissioning_state_returns_true(monitoring):
    """A DECOMMISSIONING state is enough, and no task listing runs."""
    with set_node_status("DECOMMISSIONING"):
        assert monitoring.is_node_decommissioning()
    monitoring.verification_node.run_nodetool.assert_not_called()


def test_is_node_decommissioning_normal_with_running_task_returns_true(monitoring):
    """With tablets, the node is NORMAL during the tablet drain, and only the running task shows the decommission."""
    monitoring.verification_node.run_nodetool.return_value = MagicMock(
        ok=True, stdout=tasks_list_output("decommission", "running", TARGET_HOST_ID)
    )
    with set_node_status("NORMAL"):
        assert monitoring.is_node_decommissioning()


@pytest.mark.parametrize(
    "task_type,state,entity",
    [
        pytest.param("decommission", "done", TARGET_HOST_ID, id="task-done"),
        pytest.param("decommission", "failed", TARGET_HOST_ID, id="task-failed"),
        pytest.param("decommission", "running", OTHER_HOST_ID, id="other-node"),
        pytest.param("bootstrap", "running", TARGET_HOST_ID, id="other-type"),
    ],
)
def test_is_node_decommissioning_normal_without_running_task_returns_false(monitoring, task_type, state, entity):
    """Only a running decommission task of the target counts."""
    monitoring.verification_node.run_nodetool.return_value = MagicMock(
        ok=True, stdout=tasks_list_output(task_type, state, entity)
    )
    with set_node_status("NORMAL"):
        assert not monitoring.is_node_decommissioning()


@pytest.mark.parametrize(
    "result",
    [
        pytest.param(MagicMock(ok=False, stdout="", stderr="unknown module node_ops"), id="nodetool-failed"),
        pytest.param(MagicMock(ok=True, stdout="", stderr=""), id="empty-output"),
    ],
)
def test_is_node_decommissioning_tasks_unavailable_returns_false(monitoring, result):
    """A failed or empty task listing falls back to the cluster_status state."""
    monitoring.verification_node.run_nodetool.return_value = result
    with set_node_status("NORMAL"):
        assert not monitoring.is_node_decommissioning()


def test_is_node_decommissioning_tasks_transport_error_returns_false(monitoring):
    """ignore_status does not cover transport errors, so run_nodetool raises them."""
    monitoring.verification_node.run_nodetool.side_effect = transport_error()
    with set_node_status("NORMAL"):
        assert not monitoring.is_node_decommissioning()


def test_exit_tasks_transport_error_still_verifies_decommission(monitoring):
    """A listing error does not escape __exit__ and hide the decommission error."""
    monitoring.verification_node.run_nodetool.side_effect = transport_error()
    decommission_error = TimeoutError("nodetool decommission timed out")
    with set_node_status("NORMAL"):
        assert monitoring.__exit__(TimeoutError, decommission_error, None)
    monitoring.db_cluster.verify_decommission.assert_called_once_with(monitoring.target_node)


def test_is_node_decommissioning_node_not_found_returns_false(monitoring):
    """A node missing from cluster_status is not decommissioning."""
    with patch("sdcm.utils.topology_ops.get_node_state_by_ip", return_value=None):
        assert not monitoring.is_node_decommissioning()
    monitoring.verification_node.run_nodetool.assert_not_called()
