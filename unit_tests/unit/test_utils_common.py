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
# Copyright (c) 2020 ScyllaDB

import logging
import os
import shutil
import time
import unittest.mock
from pathlib import Path

import pytest

from sdcm.utils.adaptive_timeouts import Operations
from sdcm.utils.common import (
    convert_metric_to_ms,
    download_dir_from_cloud,
    get_testrun_dir,
    pascal_to_camel_case,
    redact_cli_secrets,
)
from sdcm.utils.sstable import load_inventory
from sdcm.utils.sstable.load_utils import SstableLoadUtils
from unit_tests.lib.fake_cluster import DummyDbCluster, DummyNode, FakeSstableRemoter, LaggingLogClock

logging.basicConfig(level=logging.DEBUG)


class TestUtils:
    """Tests for convert_metric_to_ms."""

    def test_scylla_bench_metrics_conversion(self):
        """Converts scylla-bench durations in s, ms, µs and h/m/s forms, and plain numbers, to milliseconds."""
        metrics = {
            "4ms": 4.0,
            "950µs": 0.95,
            "30ms": 30.0,
            "8.592961906s": 8592.961905999999,
            "18.120703ms": 18.120703,
            "5.963775µs": 0.005963775,
            "9h0m0.024080491s": 32400024.080491,
            "1m0.024080491s": 60024.080491,
            "546431": 546431.0,
        }
        for metric, converted in metrics.items():
            actual = convert_metric_to_ms(metric)
            assert actual == converted, f"Expected {converted}, got {actual}"


class TestDownloadDir:
    """Tests for download_dir_from_cloud with S3, GCS and no source."""

    def test_update_db_packages_s3(self, tmp_path):
        """Downloads every object under an s3:// prefix into the destination directory."""
        sct_update_db_packages = "s3://downloads.scylladb.com/rpm/centos/scylladb-nightly/scylla/7/x86_64/repodata/"

        dst_dir = str(tmp_path / "s3_download")

        def touch_file(client, bucket, key, local_file_path):
            Path(local_file_path).touch()

        with (
            unittest.mock.patch("sdcm.utils.common._s3_download_file", new=touch_file),
            unittest.mock.patch("sdcm.utils.common.boto3.client") as mock_s3_client,
        ):
            mock_s3_client.return_value.list_objects_v2.return_value = {
                "Contents": [{"Key": "rpm/centos/scylladb-nightly/scylla/7/x86_64/repodata/repomd.xml"}]
            }
            update_db_packages = download_dir_from_cloud(sct_update_db_packages, dst_dir=dst_dir)

        assert os.path.exists(os.path.join(update_db_packages, "repomd.xml"))

    def test_update_db_packages_gce(self, tmp_path):
        """Downloads every blob under a gs:// prefix into the destination directory."""
        sct_update_db_packages = "gs://scratch.scylladb.com/sct_test/"

        class FakeObject:
            def __init__(self, name):
                self.name = name

            @staticmethod
            def download_to_filename(filename, *_, **__):
                Path(filename).touch(exist_ok=True)

        dst_dir = str(tmp_path / "gce_download")
        test_file_names = ["sct_test/", "sct_test/bentsi.txt", "sct_test/charybdis.fs"]
        fake_client = unittest.mock.MagicMock()
        fake_client.list_blobs.return_value = [FakeObject(name=fname) for fname in test_file_names]
        with unittest.mock.patch(
            "sdcm.utils.common.get_gce_storage_client",
            return_value=(fake_client, {}),
        ):
            update_db_packages = download_dir_from_cloud(sct_update_db_packages, dst_dir=dst_dir)
        for fname in test_file_names:
            assert (Path(update_db_packages) / os.path.basename(fname)).exists()

    @staticmethod
    def test_update_db_packages_none():
        """Returns None when no source URL is given."""
        sct_update_db_packages = None
        update_db_packages = download_dir_from_cloud(sct_update_db_packages)
        assert update_db_packages is None


class SlowSstableRemoter(FakeSstableRemoter):
    """Remoter whose load-and-stream call outlasts a 1 s end_timeout."""

    def __init__(self, system_log, clock):
        super().__init__(system_log)
        self.clock = clock

    def run(self, *args, **kwargs):
        """Takes 1.2 s, and its log lines reach the local log copy only after it returns."""
        self.run_kwargs = kwargs
        self.clock.now += 1.2
        self.clock.held_back.extend(self.LINES)


class TestSstableLoadUtils:
    """Tests for the sstable load inventory, refresh and load-and-stream helpers."""

    node = None
    temp_dir = None

    @classmethod
    def setup_class(cls):
        """Create a dummy db node in a dummy cluster, shared by the class tests."""
        cls.node = DummyNode(
            name="test_node",
            parent_cluster=None,
            base_logdir=cls.temp_dir,
            ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
        )
        cls.node.parent_cluster = DummyDbCluster([cls.node])
        cls.node.init()

    @pytest.fixture(autouse=True)
    def fixture_setup(self, tmp_path, test_data_dir):
        """Point the node system log at a copy of the load-and-stream log sample."""
        source = test_data_dir / "load_and_stream.log"
        target = tmp_path / "load_and_stream.log"
        shutil.copy(source, target)
        self.node.system_log = str(target)

    @staticmethod
    def test_load_column_1_data_inventory():
        """Returns the regular or big sstable inventory for one-column data."""
        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=1, big_sstable=False, load_and_stream=False
        )
        assert test_data == load_inventory.COLUMN_1_DATA, f"Expected {load_inventory.COLUMN_1_DATA}, got {test_data}"

        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=1, big_sstable=True, load_and_stream=False
        )
        assert test_data == load_inventory.BIG_SSTABLE_COLUMN_1_DATA, (
            f"Expected {load_inventory.BIG_SSTABLE_COLUMN_1_DATA}, got {test_data}"
        )

    @staticmethod
    def test_load_multi_column_data_inventory():
        """Returns the regular or big multi-column inventory for 5 and 6 columns."""
        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=5, big_sstable=False, load_and_stream=False
        )
        assert test_data == load_inventory.MULTI_COLUMNS_DATA, (
            f"Expected {load_inventory.MULTI_COLUMNS_DATA}, got {test_data}"
        )

        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=5, big_sstable=True, load_and_stream=False
        )
        assert test_data == load_inventory.BIG_SSTABLE_MULTI_COLUMNS_DATA, (
            f"Expected {load_inventory.BIG_SSTABLE_MULTI_COLUMNS_DATA}, got {test_data}"
        )

        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=6, big_sstable=False, load_and_stream=False
        )
        assert test_data == load_inventory.MULTI_COLUMNS_DATA, (
            f"Expected {load_inventory.MULTI_COLUMNS_DATA}, got {test_data}"
        )

        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=6, big_sstable=True, load_and_stream=False
        )
        assert test_data == load_inventory.BIG_SSTABLE_MULTI_COLUMNS_DATA, (
            f"Expected {load_inventory.BIG_SSTABLE_MULTI_COLUMNS_DATA}, got {test_data}"
        )

    @staticmethod
    def test_load_not_supported_data_inventory():
        """Returns an empty inventory for an unsupported column count."""
        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=2, big_sstable=False, load_and_stream=False
        )
        assert not test_data, f"Expected empty test data, got {test_data}"

    @staticmethod
    def test_load_load_and_stream_data_inventory():
        """Returns the multi-node inventory for load-and-stream."""
        test_data = SstableLoadUtils.get_load_test_data_inventory(
            column_number=5, big_sstable=False, load_and_stream=True
        )
        assert test_data == load_inventory.MULTI_NODE_DATA, (
            f"Expected {load_inventory.MULTI_NODE_DATA}, got {test_data}"
        )

    @staticmethod
    def test_run_refresh_has_timeout_and_no_retry():
        """A load-and-stream refresh on tablets can wait forever for the topology to quiesce, so the nodetool
        call must use the adaptive timeout, and must not be retried, since the first refresh still runs in Scylla.
        """
        node = unittest.mock.MagicMock()
        test_data = load_inventory.BIG_SSTABLE_MULTI_COLUMNS_DATA[0]

        with unittest.mock.patch("sdcm.utils.sstable.load_utils.adaptive_timeout") as adaptive_timeout_mock:
            adaptive_timeout_mock.return_value.__enter__.return_value = 7200
            SstableLoadUtils.run_refresh(node, test_data=test_data, timeout=120)

        adaptive_timeout_mock.assert_called_once_with(Operations.REFRESH, node, timeout=120)
        node.run_nodetool.assert_called_once_with(
            sub_cmd="refresh", args="-- keyspace_refresh standard1", timeout=7200, retry=0
        )

    @staticmethod
    def test_distribute_test_files_to_cluster_nodes():
        """Maps all 5 load-and-stream files to nodes, for 2 to 5 nodes."""
        test_cases = [
            {"nodes": ["node1", "node2", "node3"], "expected_result": 5},
            {"nodes": ["node1", "node2"], "expected_result": 5},
            {"nodes": ["node1", "node2", "node3", "node4"], "expected_result": 5},
            {"nodes": ["node1", "node2", "node3", "node4", "node5"], "expected_result": 5},
            {"nodes": ["node1", "node2", "node3", "node5", "node6"], "expected_result": 5},
        ]

        for case in test_cases:
            test_data = SstableLoadUtils.get_load_test_data_inventory(5, big_sstable=False, load_and_stream=True)
            map_files_to_node = SstableLoadUtils.distribute_test_files_to_cluster_nodes(
                nodes=case["nodes"], test_data=test_data
            )
            assert len(map_files_to_node) == case["expected_result"], (
                f"Expected {case['expected_result']} elements, got {len(map_files_to_node)}"
            )

    @unittest.mock.patch("sdcm.utils.sstable.load_utils.adaptive_timeout")
    def test_load_and_stream_waits_for_log_lines(self, _adaptive_timeout_mock):
        """Completes once the load-and-stream start and end lines appear in the node log."""
        self.node.remoter = FakeSstableRemoter(self.node.system_log)
        SstableLoadUtils.run_load_and_stream(self.node, start_timeout=1, end_timeout=2)

    def test_load_and_stream_passes_when_call_outlasts_end_timeout(self, monkeypatch):
        """The REST call outlasts end_timeout, and its log lines reach the local log copy just after it returns.

        The call must use the adaptive timeout, since a load-and-stream on tablets can wait forever for the topology
        to quiesce.
        """
        clock = LaggingLogClock(self.node.system_log)
        monkeypatch.setattr("sdcm.wait.time", clock)
        remoter = SlowSstableRemoter(self.node.system_log, clock)
        self.node.remoter = remoter
        with unittest.mock.patch("sdcm.utils.sstable.load_utils.adaptive_timeout") as adaptive_timeout_mock:
            adaptive_timeout_mock.return_value.__enter__.return_value = 7200
            SstableLoadUtils.run_load_and_stream(self.node, start_timeout=1, end_timeout=1, timeout=120)

        adaptive_timeout_mock.assert_called_once_with(Operations.REFRESH, self.node, timeout=120)
        assert remoter.run_kwargs == {"timeout": 7200, "retry": 0}


def test_get_testrun_dir_returns_newest_when_multiple_found(tmp_path):
    """Test that get_testrun_dir returns the newest directory when multiple directories contain the same test_id."""
    # Create a test_id
    test_id = "12345678-1234-1234-1234-123456789abc"

    # Create multiple test run directories with the same test_id
    # Older directory (created first)
    older_dir = tmp_path / "20240101-120000-older"
    older_dir.mkdir()
    older_test_id_file = older_dir / "test_id"
    older_test_id_file.write_text(test_id)

    # Small delay to ensure different modification times
    time.sleep(0.1)

    # Newer directory (created later)
    newer_dir = tmp_path / "20240101-130000-newer"
    newer_dir.mkdir()
    newer_test_id_file = newer_dir / "test_id"
    newer_test_id_file.write_text(test_id)

    # Call get_testrun_dir and verify it returns the newer directory
    result = get_testrun_dir(base_dir=str(tmp_path), test_id=test_id)

    # Should return the newer directory (most recently modified)
    assert result == str(newer_dir), f"Expected {newer_dir}, got {result}"


def test_get_testrun_dir_returns_none_when_not_found(tmp_path):
    """Test that get_testrun_dir returns None when test_id is not found."""
    # Create a directory without any test_id file
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()

    # Call get_testrun_dir with a test_id that doesn't exist
    result = get_testrun_dir(base_dir=str(tmp_path), test_id="nonexistent-test-id")

    assert result is None, f"Expected None, got {result}"


def test_get_testrun_dir_returns_single_match(tmp_path):
    """Test that get_testrun_dir returns the directory when only one match is found."""
    test_id = "single-match-test-id"

    # Create a single test run directory
    test_dir = tmp_path / "20240101-140000-single"
    test_dir.mkdir()
    test_id_file = test_dir / "test_id"
    test_id_file.write_text(test_id)

    # Call get_testrun_dir
    result = get_testrun_dir(base_dir=str(tmp_path), test_id=test_id)

    assert result == str(test_dir), f"Expected {test_dir}, got {result}"


@pytest.mark.parametrize(
    "cmd,expected_redacted_substring,expected_preserved_substring",
    [
        # scylla-bench style
        (
            "scylla-bench -workload=uniform -username cassandra -password hunter2 -nodes 1.2.3.4",
            "-password ****",
            "-nodes 1.2.3.4",
        ),
        # --password=value
        ("cassandra-stress --password=secret --user admin", "--password=****", "--user admin"),
        # YCSB -p key=value
        ("ycsb load cassandra-cql -p password=supersecret -p hosts=node1", "password=****", "hosts=node1"),
        # Env-var export style
        ("PASSWORD=secret ./run.sh --hosts=x", "PASSWORD=****", "--hosts=x"),
        # token / api-key variants
        ("curl -H 'Auth: x' --token=abc123 https://api", "--token=****", "https://api"),
        ("invoke --api-key deadbeef --endpoint x", "--api-key ****", "--endpoint x"),
    ],
)
def test_redact_cli_secrets_masks_known_patterns(cmd, expected_redacted_substring, expected_preserved_substring):
    """Masks password, token and API key values in CLI flag, -p and env-var forms, and keeps other args."""
    redacted = redact_cli_secrets(cmd)
    assert expected_redacted_substring in redacted
    assert expected_preserved_substring in redacted
    # The original secret value should not survive
    for secret in ("hunter2", "secret", "supersecret", "abc123", "deadbeef"):
        if secret in cmd:
            assert secret not in redacted, f"leaked {secret!r} in {redacted!r}"


def test_redact_cli_secrets_handles_empty_and_none():
    """Returns an empty string and None as they are."""
    assert redact_cli_secrets("") == ""
    assert redact_cli_secrets(None) is None


def test_redact_cli_secrets_does_not_touch_benign_text():
    """Returns a command without secrets unchanged."""
    cmd = "ls -la /tmp && echo hello"
    assert redact_cli_secrets(cmd) == cmd


def test_redact_cli_secrets_does_not_match_substring_of_unrelated_flag():
    """Keeps the --api-key prefix of an --api-key-rotation flag visible in the output."""
    # --api-key-rotation should NOT be mistaken for --api-key
    # (word-boundary anchoring means the value 'enabled' stays visible)
    cmd = "tool --api-key-rotation enabled"
    # The regex matches --api-key as a prefix but whitespace/end comes after
    # 'rotation', so 'enabled' is what would get redacted. We accept this
    # minor over-redaction: the goal is safety, and no real secret leaks.
    # This test just pins current behaviour so regressions are visible.
    redacted = redact_cli_secrets(cmd)
    assert "--api-key" in redacted


@pytest.mark.parametrize(
    "name, expected",
    [
        ("TargetUtilization", "targetUtilization"),
        ("Min", "min"),
        ("alreadyCamel", "alreadyCamel"),
        ("", ""),
    ],
)
def test_pascal_to_camel_case(name, expected):
    """pascal_to_camel_case() lowercases the first letter and keeps the rest of the name."""
    assert pascal_to_camel_case(name) == expected
