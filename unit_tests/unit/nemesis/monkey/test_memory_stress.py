"""Tests for the precheck of MemoryStressMonkey."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.nemesis.monkey import MemoryStressMonkey

SCT_1799 = "https://scylladb.atlassian.net/browse/SCT-1799"


@pytest.mark.parametrize(
    "on_kubernetes,issue_open,expected",
    [
        pytest.param(False, True, f"Disabled cause of {SCT_1799}", id="issue-open"),
        pytest.param(False, False, None, id="issue-closed"),
        pytest.param(True, True, None, id="kubernetes"),
    ],
)
def test_memory_stress_precheck_skips_while_sct_1799_open(base_runner, on_kubernetes, issue_open, expected):
    """The precheck excludes the nemesis outside Kubernetes while SCT-1799 is open."""
    base_runner._is_it_on_kubernetes = MagicMock(return_value=on_kubernetes)
    with patch("sdcm.nemesis.monkey.SkipPerIssues", return_value=issue_open) as skip_per_issues:
        assert MemoryStressMonkey(base_runner).precheck(node=base_runner.target_node) == expected

    if not on_kubernetes:
        skip_per_issues.assert_called_once_with(SCT_1799, params=base_runner.tester.params)
