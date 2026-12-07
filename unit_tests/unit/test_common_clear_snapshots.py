"""Tests for clear_snapshots function in sdcm.utils.common."""

from unittest.mock import MagicMock

import pytest

from sdcm.utils.common import clear_snapshots

LISTSNAPSHOTS_OUTPUT = """Snapshot Details:
Snapshot name Keyspace name Column family name True size Size on disk
pre-drop-111 ks1 tbl_view 0 bytes 290 GiB
pre-drop-222 ks1 other 0 bytes 1 GiB
pre-drop-333 ks2 tbl_view 0 bytes 1 GiB
pre-scrub-444 ks1 tbl 0 bytes 1 GiB
pre-scrub-444 ks1 tbl_view 0 bytes 1 GiB
sm_20261004UTC ks1 tbl_view 0 bytes 1 GiB
1793005180517-standard1 ks_truncate standard1 0 bytes 1 GiB
sm_20261004UTC ks_truncate standard1 0 bytes 1 GiB

Total TrueDiskSpaceUsed: 0 bytes
"""


def make_node(listsnapshots_output: str) -> MagicMock:
    """Returns a node mock with CQL up whose nodetool listsnapshots prints the given output, other commands nothing."""
    node = MagicMock()
    node.db_up.return_value = True
    node.run_nodetool.side_effect = lambda sub_cmd, args="": MagicMock(
        stdout=listsnapshots_output if sub_cmd == "listsnapshots" else ""
    )
    return node


def cleared(node: MagicMock) -> list[str]:
    """Returns the args of every clearsnapshot call made on the node."""
    return [c.kwargs["args"] for c in node.run_nodetool.call_args_list if c.args[0] == "clearsnapshot"]


@pytest.mark.parametrize(
    "tag_prefix, keyspace, table, expected",
    [
        pytest.param("pre-drop-", "ks1", "tbl_view", ["-t pre-drop-111 ks1"], id="table"),
        pytest.param("pre-scrub-", "ks1", None, ["-t pre-scrub-444 ks1"], id="keyspace"),
        pytest.param("pre-drop-", "ks3", None, [], id="no_match"),
        pytest.param("pre-drop-222", None, None, ["-t pre-drop-222"], id="full_tag"),
        pytest.param("pre-drop-", None, "tbl_view", ["-t pre-drop-111", "-t pre-drop-333"], id="table_any_keyspace"),
        pytest.param(
            "",
            None,
            None,
            [
                "-t pre-drop-111",
                "-t pre-drop-222",
                "-t pre-drop-333",
                "-t pre-scrub-444",
                "-t sm_20261004UTC",
                "-t 1793005180517-standard1",
            ],
            id="all",
        ),
    ],
)
def test_clear_snapshots(tag_prefix, keyspace, table, expected):
    """Snapshots matching tag prefix, keyspace and table are cleared; listsnapshots is logged again after a clear."""
    node = make_node(LISTSNAPSHOTS_OUTPUT)
    clear_snapshots([node], tag_prefix, keyspace, table)
    assert cleared(node) == expected
    listed = sum(c.args[0] == "listsnapshots" for c in node.run_nodetool.call_args_list)
    assert listed == (2 if expected else 1), "listsnapshots should be logged again only after a clear"


def test_clear_snapshots_without_snapshots():
    """A node reporting no snapshots gets no clearsnapshot call."""
    node = make_node("There are no snapshots\n")
    clear_snapshots([node], "pre-drop-", "ks1")
    assert cleared(node) == []


def test_clear_snapshots_on_all_nodes():
    """Matching snapshots are cleared on every node of the list."""
    nodes = [make_node(LISTSNAPSHOTS_OUTPUT), make_node(LISTSNAPSHOTS_OUTPUT)]
    clear_snapshots(nodes, "pre-drop-", "ks1", "tbl_view")
    for node in nodes:
        assert cleared(node) == ["-t pre-drop-111 ks1"]


def test_clear_snapshots_truncate_keeps_other_snapshots_of_table():
    """A tag suffix clears only the truncate snapshot of the table, keeping its other snapshots."""
    node = make_node(LISTSNAPSHOTS_OUTPUT)
    clear_snapshots([node], keyspace="ks_truncate", table="standard1", tag_suffix="-standard1")
    assert cleared(node) == ["-t 1793005180517-standard1 ks_truncate"]


def test_clear_snapshots_logs_node_failure(caplog):
    """A failing node is logged and the other nodes still get their snapshots cleared."""
    failing = make_node(LISTSNAPSHOTS_OUTPUT)
    failing.run_nodetool.side_effect = RuntimeError("nodetool failed")
    node = make_node(LISTSNAPSHOTS_OUTPUT)
    clear_snapshots([failing, node], "pre-drop-", "ks1", "tbl_view")
    assert cleared(node) == ["-t pre-drop-111 ks1"]
    assert "Failed to clear snapshots" in caplog.text
    assert "nodetool failed" in caplog.text


def test_clear_snapshots_skips_node_with_cql_down(caplog):
    """A node with CQL down gets no nodetool call and a skip log; the other node is still cleared."""
    starting = make_node(LISTSNAPSHOTS_OUTPUT)
    starting.db_up.return_value = False
    node = make_node(LISTSNAPSHOTS_OUTPUT)
    clear_snapshots([starting, node], "pre-drop-", "ks1", "tbl_view")
    starting.run_nodetool.assert_not_called()
    assert cleared(node) == ["-t pre-drop-111 ks1"]
    assert f"Skip clearing snapshots on {starting.name}: CQL is down" in caplog.text
