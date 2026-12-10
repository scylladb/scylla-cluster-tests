"""Tests for sdcm.utils.tablets.common.is_file_stream_enabled."""

from unittest.mock import MagicMock

import pytest

from sdcm.utils.tablets.common import is_file_stream_enabled


def node_with_config_row(row) -> MagicMock:
    """Mock node whose system.config query returns `row`."""
    node = MagicMock()
    session = node.parent_cluster.cql_connection_patient_exclusive.return_value.__enter__.return_value
    session.execute.return_value.one.return_value = row
    return node


@pytest.mark.parametrize(
    "row,expected",
    [
        pytest.param(MagicMock(value="true"), True, id="true"),
        pytest.param(MagicMock(value="false"), False, id="false"),
        pytest.param(MagicMock(value="False\n"), False, id="false-mixed-case"),
        pytest.param(None, True, id="option-missing"),
    ],
)
def test_is_file_stream_enabled_reads_system_config(row, expected):
    """The value comes from system.config on the node itself. A missing option means the Scylla default, true."""
    node = node_with_config_row(row)

    assert is_file_stream_enabled(node) is expected
    node.parent_cluster.cql_connection_patient_exclusive.assert_called_once_with(node=node)
