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
"""Backup bucket region and `append_scylla_yaml.object_storage_endpoints`, resolved from SCT params.

Also the cleanup of the keyspaces that keep their sstables in a bucket.
"""

import copy
import logging

LOGGER = logging.getLogger(__name__)

#: `storage_type` of a keyspace with its sstables in a bucket: S3 (AWS and the S3-compatible OCI endpoint) and GCS.
OBJECT_STORAGE_TYPES = ("S3", "GS")

#: A drop deletes every object of the keyspace, which takes long on a big one.
DROP_KEYSPACE_TIMEOUT = 3600


def backup_bucket_region(params) -> str:
    """First test region, where the backup bucket lives (see `backup_bucket_location`).

    `oci_region_name` on OCI, otherwise `region_name`.
    """
    if params.get("cluster_backend") == "oci":
        regions = params.get("oci_region_name") or []
        if isinstance(regions, str):
            regions = regions.split()
        return next(iter(regions), "")
    return next(iter(params.region_names), "")


def object_storage_endpoints(params) -> list[dict]:
    """`object_storage_endpoints` with `{region}` in `name` and `aws_region` replaced by the backup bucket region."""
    endpoints = copy.deepcopy((params.get("append_scylla_yaml") or {}).get("object_storage_endpoints") or [])
    if endpoints:
        region = backup_bucket_region(params)
        for endpoint in endpoints:
            for key in ("name", "aws_region"):
                if key in endpoint:
                    endpoint[key] = endpoint[key].format(region=region)
    return endpoints


def object_storage_keyspaces(session) -> list[str]:
    """Names of the keyspaces that keep their sstables in a bucket.

    Example: ["keyspace1"] after `CREATE KEYSPACE keyspace1 WITH ... AND storage = {'type': 'S3', ...}`.
    """
    rows = session.execute("SELECT keyspace_name, storage_type FROM system_schema.scylla_keyspaces")
    return sorted(row.keyspace_name for row in rows if row.storage_type in OBJECT_STORAGE_TYPES)


def drop_object_storage_keyspaces(db_cluster) -> list[str]:
    """Drop every keyspace that keeps its sstables in a bucket, and return the names of the dropped ones.

    The bucket has no prefix per test or per keyspace, so only Scylla knows which objects belong to
    a keyspace. A drop makes Scylla delete them, as long as `auto_snapshot` is off.
    """
    with db_cluster.cql_connection_patient(db_cluster.data_nodes[0]) as session:
        keyspaces = object_storage_keyspaces(session)
        for keyspace in keyspaces:
            LOGGER.info("Dropping keyspace '%s' to delete its objects from the bucket", keyspace)
            session.execute(f'DROP KEYSPACE IF EXISTS "{keyspace}"', timeout=DROP_KEYSPACE_TIMEOUT)
    return keyspaces
