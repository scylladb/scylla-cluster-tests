"""Unit tests for the schema parsing of Scylla Manager snapshots."""

import gzip
import json
from unittest.mock import patch

import pytest

from sdcm.mgmt.helpers import get_schema_create_statements_from_snapshot

SNAPSHOT_TAG = "sm_20260101000000UTC"
OTHER_SNAPSHOT_TAG = "sm_20250101000000UTC"
KS_STMT = "CREATE KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'us-east': '3'}};"
TABLE_STMT = "CREATE TABLE {ks}.t (pk int PRIMARY KEY);"
ROLE_STMT = "CREATE ROLE r;"


def _schema_entry(keyspace: str, entry_type: str, cql_stmt: str) -> dict:
    return {"keyspace": keyspace, "type": entry_type, "name": keyspace, "cql_stmt": cql_stmt}


def _keyspace_entries(keyspace: str) -> list[dict]:
    return [
        _schema_entry(keyspace, "keyspace", KS_STMT.format(ks=keyspace)),
        _schema_entry(keyspace, "table", TABLE_STMT.format(ks=keyspace)),
    ]


def _write_schema_file(directory, snapshot_tag: str, schema: list[dict]) -> None:
    with gzip.open(directory / f"task_1_tag_{snapshot_tag}_schema.json.gz", "wt", encoding="utf-8") as gz_file:
        json.dump(schema, gz_file)


@pytest.fixture
def schema_dir(tmp_path):
    """Serve tmp_path as the directory downloaded from the backup bucket."""
    with patch("sdcm.mgmt.helpers.download_dir_from_cloud", return_value=str(tmp_path)):
        yield tmp_path


def _get_statements(**kwargs) -> tuple[list[str], list[str]]:
    return get_schema_create_statements_from_snapshot(
        bucket="bucket", mgr_cluster_id="cluster-id", snapshot_tag=SNAPSHOT_TAG, **kwargs
    )


@pytest.mark.parametrize(
    "keyspaces, expected_keyspaces",
    [
        pytest.param(
            ["system", "system_schema", "system_auth", "system_distributed", "keyspace1"],
            ["keyspace1"],
            id="system-keyspaces",
        ),
        pytest.param(["audit", "keyspace1"], ["keyspace1"], id="audit-keyspace"),
        pytest.param(["audit_keyspace", "keyspace1"], ["audit_keyspace", "keyspace1"], id="audit-prefix-user-keyspace"),
        pytest.param(["keyspace2", "keyspace1"], ["keyspace2", "keyspace1"], id="user-keyspaces-in-snapshot-order"),
    ],
)
def test_get_schema_create_statements_from_snapshot_excludes_system_keyspaces(
    schema_dir, keyspaces, expected_keyspaces
):
    """By default the system keyspaces and the audit keyspace are skipped, user keyspaces keep the snapshot order."""
    _write_schema_file(schema_dir, SNAPSHOT_TAG, [entry for ks in keyspaces for entry in _keyspace_entries(ks)])

    ks_statements, other_statements = _get_statements()

    assert ks_statements == [KS_STMT.format(ks=ks) for ks in expected_keyspaces]
    assert other_statements == [TABLE_STMT.format(ks=ks) for ks in expected_keyspaces]


def test_get_schema_create_statements_from_snapshot_keeps_all_keyspaces_without_exclude_system_ks(schema_dir):
    """With exclude_system_ks=False, every keyspace of the snapshot is returned in the snapshot order."""
    keyspaces = ["system_distributed", "audit", "audit_keyspace", "keyspace1"]
    _write_schema_file(schema_dir, SNAPSHOT_TAG, [entry for ks in keyspaces for entry in _keyspace_entries(ks)])

    ks_statements, other_statements = _get_statements(exclude_system_ks=False)

    assert ks_statements == [KS_STMT.format(ks=ks) for ks in keyspaces]
    assert other_statements == [TABLE_STMT.format(ks=ks) for ks in keyspaces]


@pytest.mark.parametrize(
    "exclude_roles, expected_other_statements",
    [
        pytest.param(True, [TABLE_STMT.format(ks="keyspace1")], id="roles-excluded"),
        pytest.param(False, [ROLE_STMT, TABLE_STMT.format(ks="keyspace1")], id="roles-kept"),
    ],
)
def test_get_schema_create_statements_from_snapshot_handles_roles(schema_dir, exclude_roles, expected_other_statements):
    """Roles are skipped by default, and with exclude_roles=False they go with the other entities."""
    schema = [_schema_entry("", "role", ROLE_STMT), *_keyspace_entries("keyspace1")]
    _write_schema_file(schema_dir, SNAPSHOT_TAG, schema)

    ks_statements, other_statements = _get_statements(exclude_roles=exclude_roles)

    assert ks_statements == [KS_STMT.format(ks="keyspace1")]
    assert other_statements == expected_other_statements


def test_get_schema_create_statements_from_snapshot_reads_schema_file_of_snapshot_tag(schema_dir):
    """When the bucket holds the schema files of several backups, the file of the requested snapshot tag is read."""
    _write_schema_file(schema_dir, OTHER_SNAPSHOT_TAG, _keyspace_entries("keyspace2"))
    _write_schema_file(schema_dir, SNAPSHOT_TAG, _keyspace_entries("keyspace1"))

    ks_statements, _ = _get_statements()

    assert ks_statements == [KS_STMT.format(ks="keyspace1")]


def test_get_schema_create_statements_from_snapshot_without_schema_file_raises_file_not_found_error(schema_dir):
    """A missing schema file of the requested snapshot tag raises FileNotFoundError."""
    _write_schema_file(schema_dir, OTHER_SNAPSHOT_TAG, _keyspace_entries("keyspace1"))

    with pytest.raises(FileNotFoundError, match=SNAPSHOT_TAG):
        _get_statements()
