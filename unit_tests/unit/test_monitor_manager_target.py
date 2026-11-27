from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from sdcm.cluster import BaseMonitorSet


def monitor_set(cluster_backend: str, use_mgmt: bool) -> SimpleNamespace:
    """Monitor set stand-in with manager_on_monitor_node evaluated for the backend."""
    params = {"cluster_backend": cluster_backend, "use_mgmt": use_mgmt, "manager_prometheus_port": 5090}
    monitors = SimpleNamespace(params=params, monitor_install_path="/monitor", monitoring_conf_dir="/conf")
    monitors.manager_on_monitor_node = BaseMonitorSet.manager_on_monitor_node.fget(monitors)
    return monitors


@pytest.mark.parametrize(
    ("cluster_backend", "use_mgmt", "expected"),
    [
        ("aws", True, True),
        ("gce", True, True),
        ("aws", False, False),
        ("xcloud", True, False),
        ("xcloud", False, False),
    ],
)
def test_manager_on_monitor_node(cluster_backend, use_mgmt, expected):
    """The manager runs on the monitor node only for non-xcloud backends with use_mgmt enabled."""
    assert bool(monitor_set(cluster_backend, use_mgmt).manager_on_monitor_node) is expected


@pytest.mark.parametrize(
    ("cluster_backend", "use_mgmt", "expected_targets"),
    [
        ("aws", True, '- targets: ["127.0.0.1:5090"]'),
        ("aws", False, "- targets: []"),
        ("xcloud", True, "- targets: []"),
    ],
)
def test_manager_prometheus_target_only_points_to_manager_on_monitor_node(cluster_backend, use_mgmt, expected_targets):
    """The manager Prometheus target lists the local manager only when it runs on the monitor node."""
    node = MagicMock()

    BaseMonitorSet._create_manager_prometheus_yaml(monitor_set(cluster_backend, use_mgmt), node)

    written = node.remoter.run.call_args_list[0].args[0]
    assert written == f"echo '{expected_targets}\n' > /monitor/prometheus/scylla_manager_servers.yml"
