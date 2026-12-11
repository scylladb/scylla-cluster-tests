"""Unit tests for sdcm.utils.object_storage."""

from collections import namedtuple
from contextlib import contextmanager

import pytest

from sdcm.utils.object_storage import (
    DROP_KEYSPACE_TIMEOUT,
    backup_bucket_region,
    drop_object_storage_keyspaces,
    object_storage_endpoints,
)

KeyspaceRow = namedtuple("KeyspaceRow", "keyspace_name storage_type")

OCI_ENDPOINT_TEMPLATE = {
    "name": "https://ns.compat.objectstorage.{region}.oci.customer-oci.com",
    "aws_region": "{region}",
}
S3_ENDPOINT_TEMPLATE = {"name": "s3.{region}.amazonaws.com", "port": 443, "https": True, "aws_region": "{region}"}


class Params(dict):
    """dict params with the AWS `region_names` property of SCTConfiguration."""

    region_names = ["eu-west-1", "us-east-1"]


@pytest.mark.parametrize("oci_region_name", [["us-ashburn-1", "us-phoenix-1"], "us-ashburn-1 us-phoenix-1"])
def test_backup_bucket_region_on_oci_uses_oci_region_name(oci_region_name):
    """On OCI the backup bucket region is the first OCI region, given as a list or a space-separated string."""
    params = Params(cluster_backend="oci", oci_region_name=oci_region_name)

    assert backup_bucket_region(params) == "us-ashburn-1"


@pytest.mark.parametrize("cluster_backend", ["aws", "gce", "azure"])
def test_backup_bucket_region_outside_oci_uses_region_names(cluster_backend):
    """On AWS, GCE and Azure the backup bucket region is the first AWS region name."""
    assert backup_bucket_region(Params(cluster_backend=cluster_backend)) == "eu-west-1"


@pytest.mark.parametrize(
    "cluster_backend,endpoint,expected",
    [
        (
            "oci",
            OCI_ENDPOINT_TEMPLATE,
            {"name": "https://ns.compat.objectstorage.us-ashburn-1.oci.customer-oci.com", "aws_region": "us-ashburn-1"},
        ),
        (
            "aws",
            S3_ENDPOINT_TEMPLATE,
            {"name": "s3.eu-west-1.amazonaws.com", "port": 443, "https": True, "aws_region": "eu-west-1"},
        ),
    ],
)
def test_object_storage_endpoints_fill_region(cluster_backend, endpoint, expected):
    """Endpoint templates get the backend's region filled in, leaving the source params intact."""
    params = Params(
        cluster_backend=cluster_backend,
        oci_region_name=["us-ashburn-1"],
        append_scylla_yaml={"object_storage_endpoints": [endpoint]},
    )

    assert object_storage_endpoints(params) == [expected]
    assert params["append_scylla_yaml"]["object_storage_endpoints"] == [endpoint], "params must not be modified"


@pytest.mark.parametrize("append_scylla_yaml", [None, {}, {"auto_snapshot": False}])
def test_missing_object_storage_endpoints(append_scylla_yaml):
    """Missing or empty append_scylla_yaml endpoints produce an empty endpoint list."""
    params = Params(cluster_backend="oci", append_scylla_yaml=append_scylla_yaml)

    assert object_storage_endpoints(params) == []


class FakeSession:
    """CQL session that answers the `scylla_keyspaces` query and records the other statements."""

    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def execute(self, statement, timeout=None):
        """Return the keyspace rows for a SELECT, record any other statement."""
        if statement.startswith("SELECT"):
            return self.rows
        self.executed.append((statement, timeout))
        return []


class FakeCluster:
    """DB cluster with one data node and a CQL connection to `session`."""

    data_nodes = ["node-1"]

    def __init__(self, session):
        self.session = session

    @contextmanager
    def cql_connection_patient(self, node):
        """Yield the fake session, as the real method yields a CQL session."""
        assert node == "node-1"
        yield self.session


def test_drop_object_storage_keyspaces_drops_only_keyspaces_in_a_bucket():
    """Keyspaces on S3 and GCS are dropped; local keyspaces, with or without a storage type, stay."""
    session = FakeSession(
        [
            KeyspaceRow("ks_s3", "S3"),
            KeyspaceRow("ks_local", "LOCAL"),
            KeyspaceRow("ks_tablets", None),
            KeyspaceRow("ks_gcs", "GS"),
        ]
    )

    assert drop_object_storage_keyspaces(FakeCluster(session)) == ["ks_gcs", "ks_s3"]
    assert session.executed == [
        ('DROP KEYSPACE IF EXISTS "ks_gcs"', DROP_KEYSPACE_TIMEOUT),
        ('DROP KEYSPACE IF EXISTS "ks_s3"', DROP_KEYSPACE_TIMEOUT),
    ]


def test_drop_object_storage_keyspaces_without_keyspaces_in_a_bucket():
    """A cluster with local keyspaces only gets no DROP."""
    session = FakeSession([KeyspaceRow("ks_local", None)])

    assert drop_object_storage_keyspaces(FakeCluster(session)) == []
    assert session.executed == []
