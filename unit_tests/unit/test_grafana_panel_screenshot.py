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

from types import SimpleNamespace

import pytest

from sdcm.cluster import BaseMonitorSet
from sdcm.logcollector import GrafanaScreenShot, MonitoringStack
from sdcm.sct_config.types import GrafanaPanelScreenshot

# =============================================================================
# GrafanaPanelScreenshot Model Tests
# =============================================================================


def test_grafana_panel_screenshot_without_panel_title_is_whole_dashboard():
    """Without panel_title the entry captures the whole dashboard, named after the dashboard only."""
    panel = GrafanaPanelScreenshot(dashboard_title="Gemini")
    assert panel.panel_title is None
    assert panel.name == "gemini"


# =============================================================================
# GrafanaPanelScreenshot Property Tests
# =============================================================================


def test_grafana_panel_screenshot_title_property():
    """Test that .title property returns dashboard_title."""
    panel = GrafanaPanelScreenshot(dashboard_title="Detailed Dashboard", panel_title="LSA total memory")
    assert panel.title == "Detailed Dashboard"


@pytest.mark.parametrize(
    "dashboard_title,panel_title,expected_name",
    [
        ("Detailed", "LSA total memory", "detailed-lsa_total_memory"),
        ("Overview/Summary", "Disk Usage", "overview_summary-disk_usage"),
        ("Prod (Main)", "CPU %", "prod__main_-cpu__"),
        ("Node: Status", "Health Check", "node__status-health_check"),
        ("Complex/Test(Env): Data", "Value %/Rate", "complex_test_env___data-value___rate"),
    ],
)
def test_grafana_panel_screenshot_name_property_various_inputs(dashboard_title, panel_title, expected_name):
    """Test that .name property sanitizes various special characters correctly."""
    panel = GrafanaPanelScreenshot(dashboard_title=dashboard_title, panel_title=panel_title)
    assert panel.name == expected_name


# =============================================================================
# MonitoringStack._find_panel_id Tests
# =============================================================================


def test_monitoring_stack_find_panel_id_returns_first_match():
    """Test _find_panel_id returns first matching panel."""
    panels = [
        {"id": 1, "title": "LSA total memory"},
        {"id": 2, "title": "LSA total memory (copy)"},
    ]
    result = MonitoringStack._find_panel_id(panels, "LSA total memory")
    assert result == 1  # Should return first match, not second


def test_monitoring_stack_find_panel_id_empty_title():
    """Test _find_panel_id handles panels with empty or missing title."""
    panels = [
        {"id": 1},  # Missing title
        {"id": 2, "title": ""},  # Empty title
        {"id": 3, "title": "LSA total memory"},
    ]
    result = MonitoringStack._find_panel_id(panels, "LSA total memory")
    assert result == 3


def test_monitoring_stack_find_panel_id_none_in_nested():
    """Test _find_panel_id handles None or missing nested panels gracefully."""
    panels = [
        {"id": 1, "title": "Row 1", "panels": None},  # panels is None
        {"id": 2, "title": "Row 2"},  # panels key missing
        {"id": 3, "title": "LSA total memory"},
    ]
    result = MonitoringStack._find_panel_id(panels, "LSA total memory")
    assert result == 3


@pytest.mark.parametrize(
    "panels,search_title,expected_id",
    [
        # Simple cases
        ([{"id": 1, "title": "Panel A"}, {"id": 2, "title": "Panel B"}], "Panel A", 1),
        ([{"id": 1, "title": "Panel A"}, {"id": 2, "title": "Panel B"}], "Panel B", 2),
        ([{"id": 1, "title": "Panel A"}], "Not Found", None),
        # Substring matching
        ([{"id": 1, "title": "LSA total memory usage"}], "total memory", 1),
        # Nested panels
        ([{"id": 1, "title": "Row", "panels": [{"id": 10, "title": "Target"}]}], "Target", 10),
        # Multiple nesting levels
        (
            [{"id": 1, "title": "R1", "panels": [{"id": 10, "title": "S1", "panels": [{"id": 100, "title": "Deep"}]}]}],
            "Deep",
            100,
        ),
    ],
)
def test_monitoring_stack_find_panel_id_various_cases(panels, search_title, expected_id):
    """Test _find_panel_id with various panel structures."""
    result = MonitoringStack._find_panel_id(panels, search_title)
    assert result == expected_id


# =============================================================================
# Integration-style tests for Resolution and URL Params
# =============================================================================


@pytest.mark.parametrize(
    "panels,expected_names",
    [
        ([], ["overview", "per-server-metrics-nemesis"]),
        ([GrafanaPanelScreenshot(dashboard_title="Gemini")], ["overview", "per-server-metrics-nemesis", "gemini"]),
    ],
)
def test_monitor_screenshots_extra_dashboards_only_when_configured(monkeypatch, panels, expected_names):
    """A monitor captures Overview and Per Server Metrics Nemesis, plus only the dashboards a test opts in to.

    `gemini_cmd` set and `alternator_port` present but None used to add Gemini and Alternator to every test.
    """
    captured = []
    monkeypatch.setattr(GrafanaScreenShot, "collect", lambda self, *_, **__: captured.extend(self.dashboards) or [])
    monitor_set = SimpleNamespace(
        params={"gemini_cmd": "--duration 2h", "alternator_port": None, "grafana_screenshot_panels": panels},
        logdir="/tmp",
    )

    assert BaseMonitorSet.get_grafana_screenshots(monitor_set, node=None, test_start_time=0) == []
    names = [dashboard.name for dashboard in captured]
    assert len(names) == len(expected_names)
    assert all(name.endswith(expected) for name, expected in zip(names, expected_names))
