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
import functools
import json
import logging
import threading
import time
import types
import unittest.mock
from unittest.mock import MagicMock, patch

import pytest

from sdcm.cluster import NoMonitorSet
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_events import Severity
from sdcm.sct_events.base import SctEvent
from sdcm.sct_events.health import ClusterHealthValidatorEvent
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.stress.latte_thread import LatteStressThread
from sdcm.stress.spresso_thread import SpressoStressThread
from sdcm.test_config import TestConfig
from sdcm.tester import ClusterTester, silence
from sdcm.utils.common import get_post_behavior_actions
from unit_tests.lib.fake_events import make_fake_events
from unit_tests.lib.fake_tester import ClusterTesterForTests, FakeSCTConfiguration


class SubtestAndTeardownFailsTest(ClusterTesterForTests):
    """Fails two subtests and the main test with ValueError, and fails a silenced teardown step."""

    def test(self):
        """Raise ValueError in each subtest and in the main test body."""
        with self.subTest("SUBTEST1"):
            # This wont create error in events
            raise ValueError("Subtest1 failed")
        with self.subTest("SUBTEST2"):
            raise ValueError("Subtest2 failed")
        raise ValueError("Main test also failed")

    @silence()
    def collect_relocatable_package(self):
        """Raise in teardown; silence() reports it as an ERROR event."""
        raise ValueError()


class CriticalErrorNotCaughtTest(ClusterTesterForTests):
    """Publishes a CRITICAL health event from a test body that passes."""

    def test(self):
        """Publish a CRITICAL node status event and give the events device time to receive it."""
        try:
            ClusterHealthValidatorEvent.NodeStatus(
                node="node-1",
                message="Failed by some reason",
                error="Reason to fail",
                severity=Severity.CRITICAL,
            ).publish()
            end_time = time.time() + 0.2
            while time.time() < end_time:
                time.sleep(0.1)
        except Exception:  # noqa: BLE001
            pass


class SubtestAssertAndTeardownFailsTest(ClusterTesterForTests):
    """Fails two subtests and the main test with assertions, and fails a silenced teardown step."""

    def test(self):
        """Fail an assertion in each subtest and in the main test body."""
        with self.subTest("SUBTEST1"):
            # This wont create error in events
            assert False, "Subtest1 failed"
        with self.subTest("SUBTEST2"):
            assert False, "Subtest2 failed"
        assert False, "Main test also failed"

    @silence()
    def collect_relocatable_package(self):
        """Raise in teardown; silence() reports it as an ERROR event."""
        raise ValueError()


class TeardownFailsTest(ClusterTesterForTests):
    """Passes the test body and fails a silenced teardown step."""

    def test(self):
        """Empty test body: pass and publish no events."""

    @silence()
    def collect_relocatable_package(self):
        """Raise in teardown; silence() reports it as an ERROR event."""
        raise ValueError()


class SetupFailsTest(ClusterTesterForTests):
    """Fails in setUp while preparing the KMS host."""

    def prepare_kms_host(self):
        """Raise to fail the setUp stage."""
        raise RuntimeError("prepare_kms_host failed")

    def test(self):
        """Empty test body; setUp fails before it runs."""


class TestErrorTest(ClusterTesterForTests):
    """Publishes an ERROR TestFrameworkEvent from the test body."""

    def test(self):
        """Publish an ERROR TestFrameworkEvent."""
        TestFrameworkEvent(
            source=self.__class__.__name__, source_method="test", message="Something went wrong"
        ).publish()


class SuccessTest(ClusterTesterForTests):
    """Passes with no error events."""

    def test(self):
        """Empty test body: pass and publish no events."""


class SubtestsSuccessTest(ClusterTesterForTests):
    """Passes two subtests with no error events."""

    def test(self):
        """Run two passing subtests."""
        with self.subTest("SUBTEST1"):
            pass
        with self.subTest("SUBTEST2"):
            pass


@pytest.mark.usefixtures("restore_logging_config")
@pytest.mark.parametrize(
    "test_class, results, outcomes",
    [
        pytest.param(
            TeardownFailsTest,
            {"passed": 1},
            [
                "EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}",
                "TEST_STATUS: FAILED",
                "ERROR 0: collect_relocatable_package (silenced)",
            ],
            id="TeardownFailsTest",
        ),
        pytest.param(
            SubtestsSuccessTest,
            {"passed": 1, "subtests": 2},
            ["EVENT_SUMMARY: {'NORMAL': 2}", "TEST_STATUS: SUCCESS"],
            id="SubtestsSuccessTest",
        ),
        pytest.param(
            SuccessTest, {"passed": 1}, ["EVENT_SUMMARY: {'NORMAL': 2}", "TEST_STATUS: SUCCESS"], id="SuccessTest"
        ),
        pytest.param(
            TestErrorTest,
            {"passed": 1},
            ["EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}", "TEST_STATUS: FAILED", "ERROR 0: Something went wrong"],
            id="TestErrorTest",
        ),
        pytest.param(
            SetupFailsTest,
            {"failed": 1},
            ["EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}", "TEST_STATUS: FAILED", "ERROR 0: prepare_kms_host failed"],
            id="SetupFailsTest",
        ),
        pytest.param(
            CriticalErrorNotCaughtTest,
            {"passed": 1},
            [
                "EVENT_SUMMARY: {'NORMAL': 2, 'CRITICAL': 1}",
                "TEST_STATUS: FAILED",
                "CRITICAL 0: Reason to fail",
            ],
            id="CriticalErrorNotCaughtTest",
        ),
        pytest.param(
            SubtestAndTeardownFailsTest,
            {"failed": 3},
            [
                "EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}",
                "TEST_STATUS: FAILED",
                "ERROR 0: collect_relocatable_package (silenced)",
                "E           ValueError: Subtest1 failed",
                "E           ValueError: Subtest2 failed",
                "E       ValueError: Main test also failed",
            ],
            id="SubtestAndTeardownFailsTest",
        ),
        pytest.param(
            SubtestAssertAndTeardownFailsTest,
            {"failed": 3},
            [
                "EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}",
                "TEST_STATUS: FAILED",
                "ERROR 0: collect_relocatable_package (silenced)",
                "E           AssertionError: Subtest1 failed",
                "E           AssertionError: Subtest2 failed",
                "E       AssertionError: Main test also failed",
            ],
            id="SubtestAssertAndTeardownFailsTest",
        ),
    ],
)
def test_tester_subclass(pytester, test_class, results, outcomes):
    """Runs each ClusterTester subclass under pytester and checks the outcomes, event summary and test status."""
    # pytester sets HOME to its temp path; create a mock SSH key file
    # so the ExistingFile validator for user_credentials_path succeeds.
    ssh_dir = pytester.path / ".ssh"
    ssh_dir.mkdir()
    (ssh_dir / "scylla_test_id_ed25519").write_text("mock-key")

    # Create a pytest file with the test class. We cannot just use the class directly
    # because it would not be collected. If we made it collectable it would be run as part of standard test run as well.
    # Which we do not want, as it is intended only to be run with pytester
    pytester.makepyfile(f"""
        from unit_tests.conftest import *
        from unit_tests.unit.test_tester import {test_class.__name__}
        {test_class.__name__}.__test__ = True
    """)

    # cause of https://github.com/pytest-dev/pytest/issues/13905
    # we need to run with extra flag -q, so subtest summary output is shown
    result = pytester.runpytest_inprocess("-q")
    summary = result.parseoutcomes()
    for status, count in results.items():
        assert status in summary, f"Status '{status}' not found in results"
        assert summary[status] == count, f"Status '{status}' count mismatch: expected {count}, got {summary[status]}"
    output = result.stdout.str().splitlines()
    for outcome in outcomes:
        assert outcome in output


class TestGatherFailureStatistics:
    """Tests for the gather_failure_statistics functionality."""

    def test_gather_failure_statistics_no_db_cluster(self, tmp_path):
        """Test that gather_failure_statistics handles missing db_cluster gracefully."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_no_cluster")
        tester.db_cluster = None
        tester.logdir = str(tmp_path)

        # Should not raise an exception
        tester.gather_failure_statistics()

    def test_gather_failure_statistics_with_nodes(self, tmp_path):
        """Test that gather_failure_statistics collects nodetool outputs."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_with_nodes")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with nodes
        mock_node = MagicMock()
        mock_node.name = "test_node_1"
        mock_node._is_node_ready_run_scylla_commands.return_value = True

        # Mock nodetool commands
        mock_result = MagicMock()
        mock_result.ok = True
        mock_result.stdout = "Test nodetool output"
        mock_result.stderr = ""
        mock_node.run_nodetool.return_value = mock_result

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]
        tester.params = FakeSCTConfiguration()

        # Run the function
        tester.gather_failure_statistics()

        # Verify nodetool commands were called
        assert mock_node.run_nodetool.called
        nodetool_calls = [call[1]["sub_cmd"] for call in mock_node.run_nodetool.call_args_list]
        assert "status" in nodetool_calls
        assert "gossipinfo" in nodetool_calls
        assert "compactionstats" in nodetool_calls

        # Verify files were created
        assert (tmp_path / "nodetool_status_failure.log").exists()
        assert (tmp_path / "nodetool_gossipinfo_failure_test_node_1.log").exists()
        assert (tmp_path / "nodetool_compactionstats_failure_test_node_1.log").exists()

    def test_gather_failure_statistics_node_not_ready(self, tmp_path):
        """Test that gather_failure_statistics handles nodes that are not ready."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_node_not_ready")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with a node that's not ready
        mock_node = MagicMock()
        mock_node.name = "test_node_not_ready"
        mock_node._is_node_ready_run_scylla_commands.return_value = False

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]
        tester.params = FakeSCTConfiguration()

        # Run the function
        tester.gather_failure_statistics()

        # Verify nodetool was not called on the not-ready node
        assert not mock_node.run_nodetool.called

    def test_gather_failure_statistics_with_multiple_nodes(self, tmp_path):
        """Test that gather_failure_statistics collects from multiple nodes."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_multiple_nodes")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with multiple nodes
        mock_nodes = []
        for i in range(3):
            mock_node = MagicMock()
            mock_node.name = f"test_node_{i}"
            mock_node._is_node_ready_run_scylla_commands.return_value = True

            mock_result = MagicMock()
            mock_result.ok = True
            mock_result.stdout = f"Test output from node {i}"
            mock_result.stderr = ""
            mock_node.run_nodetool.return_value = mock_result

            mock_nodes.append(mock_node)

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = mock_nodes
        tester.params = FakeSCTConfiguration()

        # Run the function
        tester.gather_failure_statistics()

        # Verify all nodes were queried for gossipinfo and compactionstats
        for i, node in enumerate(mock_nodes):
            assert node.run_nodetool.called
            # Each node should have gossipinfo and compactionstats calls
            nodetool_calls = [call[1]["sub_cmd"] for call in node.run_nodetool.call_args_list]
            assert "gossipinfo" in nodetool_calls
            assert "compactionstats" in nodetool_calls

    def test_gather_failure_statistics_nodetool_failure(self, tmp_path):
        """Test that gather_failure_statistics handles nodetool command failures."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_nodetool_failure")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with a node where nodetool fails
        mock_node = MagicMock()
        mock_node.name = "test_node_fail"
        mock_node._is_node_ready_run_scylla_commands.return_value = True

        # Mock failed nodetool command
        mock_result = MagicMock()
        mock_result.ok = False
        mock_result.stdout = ""
        mock_result.stderr = "Command failed"
        mock_node.run_nodetool.return_value = mock_result

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]
        tester.params = FakeSCTConfiguration()

        # Should not raise an exception
        tester.gather_failure_statistics()

        # Verify it still attempted to call nodetool
        assert mock_node.run_nodetool.called

    def test_save_nodetool_output_in_file(self, tmp_path):
        """Test save_nodetool_output_in_file method."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_save_nodetool")
        tester.logdir = str(tmp_path)

        # Mock node
        mock_node = MagicMock()
        mock_node.name = "test_node"

        # Mock successful nodetool command
        mock_result = MagicMock()
        mock_result.ok = True
        mock_result.stdout = "Test nodetool status output"
        mock_result.stderr = ""
        mock_node.run_nodetool.return_value = mock_result

        # Save output
        tester.save_nodetool_output_in_file(node=mock_node, sub_cmd="status", log_file="test_nodetool_output.log")

        # Verify file was created with correct content
        output_file = tmp_path / "test_nodetool_output.log"
        assert output_file.exists()
        assert output_file.read_text() == "Test nodetool status output"

    def test_teardown_calls_gather_failure_statistics_on_failure(self, tmp_path):
        """Test that tearDown calls gather_failure_statistics when test fails."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_teardown_failure")
        tester.logdir = str(tmp_path)
        tester.monitors = MagicMock()
        tester.kafka_cluster = None  # Required by tearDown

        # Mock db_cluster
        mock_node = MagicMock()
        mock_node.name = "test_node"
        mock_node._is_node_ready_run_scylla_commands.return_value = True

        mock_result = MagicMock()
        mock_result.ok = True
        mock_result.stdout = "Test output"
        mock_node.run_nodetool.return_value = mock_result

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]
        tester.params = FakeSCTConfiguration()
        tester.start_time = time.time()  # Required by tearDown

        # Setup fake events before calling tearDown
        with make_fake_events():
            tester.events_processes_registry = SctEvent._events_processes_registry

            # Create an error event to make test status FAILED
            TestFrameworkEvent(
                source="test", source_method="test", exception=Exception("Test error"), severity=Severity.ERROR
            ).publish()

            # Mock gather_failure_statistics to verify it's called
            tester.gather_failure_statistics = MagicMock()

            # Run tearDown
            tester.tearDown()

            # Verify gather_failure_statistics was called
            assert tester.gather_failure_statistics.called


def test_teardown_without_params_runs_reduced_teardown(tmp_path, caplog):
    """Runs a reduced teardown with no errors and no resource cleanup when setUp failed before params."""
    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / "test_teardown_no_params")
    tester.logdir = str(tmp_path)
    tester.clean_resources = MagicMock()

    assert not hasattr(tester, "params"), "params must be unset to simulate an early setUp failure"

    with make_fake_events(), caplog.at_level(logging.INFO):
        tester.events_processes_registry = SctEvent._events_processes_registry
        tester.tearDown()
        assert not tester.events["ERROR"], f"reduced teardown emitted errors: {tester.events['ERROR']}"

    assert "running reduced teardown" in caplog.text
    tester.clean_resources.assert_not_called()


class TestSaveSchema:
    """Tests for the save_schema functionality."""

    def test_save_schema_no_db_cluster(self, tmp_path):
        """Test that save_schema handles missing db_cluster gracefully."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_no_cluster")
        tester.db_cluster = None
        tester.logdir = str(tmp_path)

        # Should not raise an exception
        tester.save_schema()

    def test_save_schema_saves_all_tables(self, tmp_path):
        """Test that save_schema saves all expected tables and uploads compaction_history to S3."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_save_schema")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with a node
        mock_node = MagicMock()
        mock_node.name = "test_node_1"
        mock_node._is_node_ready_run_scylla_commands.return_value = True
        mock_node.is_docker.return_value = False

        # Mock run_cqlsh to return sample data
        mock_result = MagicMock()
        mock_result.stdout = "Sample output"
        mock_node.run_cqlsh.return_value = mock_result

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]

        # Mock the upload_system_table_to_s3 function and argus_collect_logs
        with (
            patch("sdcm.tester.upload_system_table_to_s3") as mock_upload,
            patch.object(tester, "argus_collect_logs") as mock_argus_logs,
        ):
            mock_upload.return_value = (
                "https://s3.amazonaws.com/test-bucket/test.jsonl.tar.gz",
                "system_compaction_history-20260524_092654-node-1.jsonl.tar.gz",
            )

            # Run save_schema
            tester.save_schema()

            # Verify upload_system_table_to_s3 was called for compaction_history
            mock_upload.assert_called_once()
            call_args = mock_upload.call_args
            assert call_args[1]["node"] == mock_node
            assert call_args[1]["table_name"] == "system.compaction_history"

            # Verify argus_collect_logs was called with the S3 link
            mock_argus_logs.assert_called_once_with(
                {
                    "system_compaction_history-20260524_092654-node-1.jsonl.tar.gz": "https://s3.amazonaws.com/test-bucket/test.jsonl.tar.gz"
                }
            )

        # Verify run_cqlsh was called with expected commands (but NOT for compaction_history)
        cqlsh_calls = [call[0][0] for call in mock_node.run_cqlsh.call_args_list]
        assert "desc schema" in cqlsh_calls
        assert "select JSON * from system_schema.tables" in cqlsh_calls
        assert "select JSON * from system.truncated" in cqlsh_calls
        assert "select JSON * from system.tablets" in cqlsh_calls
        assert "select JSON * from system.compaction_history" not in cqlsh_calls  # Now uploaded directly to S3
        assert "desc schema with internals" in cqlsh_calls

        # Verify files were created (except compaction_history which goes to S3)
        assert (tmp_path / "schema.log").exists()
        assert (tmp_path / "system_schema_tables.log").exists()
        assert (tmp_path / "system_truncated.log").exists()
        assert (tmp_path / "system_tablets.log").exists()
        assert not (tmp_path / "system_compaction_history.log").exists()  # Not saved locally anymore
        assert (tmp_path / "schema_with_internals.log").exists()

    def test_save_schema_node_not_ready(self, tmp_path):
        """Test that save_schema handles nodes that are not ready."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_node_not_ready")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with a node that's not ready
        mock_node = MagicMock()
        mock_node.name = "test_node_not_ready"
        mock_node._is_node_ready_run_scylla_commands.return_value = False

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]

        # Run save_schema
        tester.save_schema()

        # Verify run_cqlsh was not called on the not-ready node
        assert not mock_node.run_cqlsh.called

    def test_save_schema_only_uses_first_live_node(self, tmp_path):
        """Test that save_schema only queries the first live node."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_first_node")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with multiple nodes
        mock_nodes = []
        for i in range(3):
            mock_node = MagicMock()
            mock_node.name = f"test_node_{i}"
            mock_node._is_node_ready_run_scylla_commands.return_value = True

            mock_result = MagicMock()
            mock_result.stdout = f"Output from node {i}"
            mock_node.run_cqlsh.return_value = mock_result

            mock_nodes.append(mock_node)

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = mock_nodes

        # Run save_schema
        tester.save_schema()

        # Verify only the first node was queried
        assert mock_nodes[0].run_cqlsh.called
        assert not mock_nodes[1].run_cqlsh.called
        assert not mock_nodes[2].run_cqlsh.called


@pytest.mark.parametrize(
    "node_attrs",
    (
        pytest.param({"is_docker.return_value": True}, id="docker-node"),
        pytest.param({"ssh_login_info": None}, id="xcloud-node"),
    ),
)
def test_save_schema_skips_the_s3_upload_without_ssh_access(tmp_path, node_attrs):
    """The upload opens an SSH session of its own, which the docker, k8s and xcloud nodes have not."""
    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / "test_save_schema_no_ssh")
    tester.logdir = str(tmp_path)

    mock_node = MagicMock()
    mock_node.name = "no-ssh-node-1"
    mock_node._is_node_ready_run_scylla_commands.return_value = True
    mock_node.is_docker.return_value = False
    mock_node.run_cqlsh.return_value = MagicMock(stdout="Sample output")
    mock_node.configure_mock(**node_attrs)

    tester.db_cluster = MagicMock()
    tester.db_cluster.nodes = [mock_node]

    with (
        patch("sdcm.tester.upload_system_table_to_s3") as mock_upload,
        patch.object(tester, "argus_collect_logs") as mock_argus_logs,
    ):
        tester.save_schema()

    mock_upload.assert_not_called()
    mock_argus_logs.assert_not_called()
    # the rest of the schema dump does not need SSH, so it must still run
    assert "desc schema" in [call[0][0] for call in mock_node.run_cqlsh.call_args_list]
    assert (tmp_path / "schema.log").exists()


def _perf_collector_tester(tmp_path, name, node_attrs=None):
    """A tester with a single-node db_cluster whose run_func_parallel really runs the func."""
    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / name)
    tester.logdir = str(tmp_path)

    mock_node = MagicMock()
    mock_node.name = "perf-collector-node-1"
    mock_node.is_kubernetes.return_value = False
    mock_node.is_docker.return_value = False
    mock_node.spot_reclaimed = False
    mock_node.is_service_exists.return_value = True
    mock_node.configure_mock(**(node_attrs or {}))

    tester.db_cluster = MagicMock()
    tester.db_cluster.nodes = [mock_node]
    tester.db_cluster.run_func_parallel.side_effect = lambda func, node_list=None: [
        func(node) for node in (node_list or tester.db_cluster.nodes)
    ]
    return tester, mock_node


def test_stop_perf_collector_no_db_cluster(tmp_path):
    """The teardown of a test that failed before the cluster came up must not raise."""
    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / "test_perf_collector_no_cluster")
    tester.db_cluster = None
    tester.logdir = str(tmp_path)

    tester.stop_perf_collector()


def test_stop_perf_collector_stops_the_service(tmp_path):
    """Stops the scylla-perf-collector service on the db node, ignoring its status."""
    tester, mock_node = _perf_collector_tester(tmp_path, "test_perf_collector_stop")

    tester.stop_perf_collector()

    mock_node.stop_service.assert_called_once_with(service_name="scylla-perf-collector", ignore_status=True)


def test_stop_perf_collector_skips_node_without_the_service(tmp_path):
    """Older Scylla versions ship no perf-collector unit, which is not an error."""
    tester, mock_node = _perf_collector_tester(
        tmp_path, "test_perf_collector_missing", {"is_service_exists.return_value": False}
    )

    tester.stop_perf_collector()

    mock_node.stop_service.assert_not_called()


@pytest.mark.parametrize(
    "node_attrs",
    (
        pytest.param({"is_kubernetes.return_value": True}, id="k8s-node"),
        pytest.param({"is_docker.return_value": True}, id="docker-node"),
        pytest.param({"ssh_login_info": None}, id="xcloud-node"),
    ),
)
def test_stop_perf_collector_skips_nodes_without_systemd(tmp_path, node_attrs):
    """Leaves a k8s, docker or xcloud node untouched: no service check and no stop, as it runs no systemd."""
    tester, mock_node = _perf_collector_tester(tmp_path, "test_perf_collector_no_systemd", node_attrs)

    tester.stop_perf_collector()

    mock_node.is_service_exists.assert_not_called()
    mock_node.stop_service.assert_not_called()


def test_stop_perf_collector_tolerates_an_unreachable_node(tmp_path):
    """An unreachable node must not raise out of teardown, nor skip the remaining nodes."""
    tester, unreachable_node = _perf_collector_tester(
        tmp_path, "test_perf_collector_unreachable", {"is_service_exists.side_effect": Exception("connection refused")}
    )
    healthy_node = MagicMock()
    healthy_node.name = "perf-collector-node-2"
    healthy_node.is_kubernetes.return_value = False
    healthy_node.is_docker.return_value = False
    healthy_node.spot_reclaimed = False
    healthy_node.is_service_exists.return_value = True
    tester.db_cluster.nodes = [unreachable_node, healthy_node]

    tester.stop_perf_collector()

    unreachable_node.stop_service.assert_not_called()
    healthy_node.stop_service.assert_called_once_with(service_name="scylla-perf-collector", ignore_status=True)


def test_start_perf_collector_starts_the_service(tmp_path):
    """Starts the scylla-perf-collector service on the db node, ignoring its status."""
    tester, mock_node = _perf_collector_tester(tmp_path, "test_perf_collector_start")

    tester.start_perf_collector()

    mock_node.start_service.assert_called_once_with(service_name="scylla-perf-collector", ignore_status=True)
    mock_node.stop_service.assert_not_called()


def test_start_perf_collector_tolerates_an_unreachable_node(tmp_path):
    """Swallows the failure to start the collector on an unreachable node."""
    tester, mock_node = _perf_collector_tester(
        tmp_path,
        "test_perf_collector_start_unreachable",
        {"start_service.side_effect": Exception("connection refused")},
    )

    tester.start_perf_collector()

    mock_node.start_service.assert_called_once()


def test_teardown_stops_perf_collector_after_the_nemesis(tmp_path):
    """A nemesis restarting scylla-server can bring the collector back, so the order matters."""
    tester, _ = _perf_collector_tester(tmp_path, "test_teardown_perf_collector")
    tester.monitors = MagicMock()
    tester.kafka_cluster = None
    tester.params = FakeSCTConfiguration()
    tester.start_time = time.time()

    calls = []
    tester.stop_nemesis = MagicMock(side_effect=lambda *_, **__: calls.append("stop_nemesis"))
    tester.stop_perf_collector = MagicMock(side_effect=lambda *_, **__: calls.append("stop_perf_collector"))
    tester.start_perf_collector = MagicMock()

    with make_fake_events():
        tester.events_processes_registry = SctEvent._events_processes_registry
        tester.tearDown()

    assert calls == ["stop_nemesis", "stop_perf_collector"]


@pytest.mark.parametrize(
    ("post_behavior", "critical_events", "destroyed_in_teardown", "restarted"),
    (
        pytest.param("keep", [], False, True, id="keep"),
        pytest.param("keep-on-failure", ["CRITICAL event"], False, True, id="keep-on-failure-failed"),
        pytest.param("keep-on-failure", [], False, False, id="keep-on-failure-passed"),
        # execute_post_behavior off, the default: the nodes are still up, and the pipeline destroys them later
        pytest.param("destroy", [], False, False, id="destroy-by-the-pipeline"),
        pytest.param("destroy", [], True, False, id="destroyed-in-teardown"),
    ),
)
def test_teardown_restarts_perf_collector_only_on_a_kept_cluster(
    tmp_path, post_behavior, critical_events, destroyed_in_teardown, restarted
):
    """After log collection the collector is started again, but only where the post behavior keeps the nodes."""
    tester, mock_node = _perf_collector_tester(tmp_path, "test_teardown_perf_collector_kept")
    tester.monitors = MagicMock()
    tester.kafka_cluster = None
    tester.params = FakeSCTConfiguration()
    tester.params["post_behavior_db_nodes"] = post_behavior
    tester.start_time = time.time()
    tester.stop_nemesis = MagicMock()

    def clean_resources():
        # the collector must not be started again before the logs are collected
        mock_node.start_service.assert_not_called()
        if destroyed_in_teardown:
            tester.db_cluster = None

    tester.clean_resources = clean_resources

    with (
        make_fake_events(),
        unittest.mock.patch("sdcm.tester.get_testrun_status", return_value=critical_events),
    ):
        tester.events_processes_registry = SctEvent._events_processes_registry
        tester.tearDown()

    mock_node.stop_service.assert_called_once()
    assert mock_node.start_service.called == restarted


class TestEmrCleanResources:
    """Tests for EMR cluster conditional cleanup in clean_resources."""

    @pytest.fixture(autouse=True)
    def _reset_test_config(self):
        """Reset EMR keep-alive flag between tests."""
        original = TestConfig.KEEP_ALIVE_EMR_CLUSTER
        yield
        TestConfig.KEEP_ALIVE_EMR_CLUSTER = original

    @staticmethod
    def _make_params(emr_action):
        mock_params = MagicMock()
        mock_params.get.side_effect = lambda key, default=None: {
            "execute_post_behavior": True,
            "post_behavior_db_nodes": "keep",
            "post_behavior_loader_nodes": "keep",
            "post_behavior_monitor_nodes": "keep",
            "post_behavior_vector_store_nodes": "keep",
            "post_behavior_k8s_cluster": "keep",
            "post_behavior_emr_cluster": emr_action,
            "db_type": "scylla",
        }.get(key, default)
        return mock_params

    @staticmethod
    def _make_tester(mock_params, emr_cluster=None):
        tester = MagicMock(spec=ClusterTester)
        tester.params = mock_params
        tester.test_config = TestConfig
        tester.log = logging.getLogger("test_emr")
        tester.logdir = "/tmp/test"
        tester.db_cluster = tester.loaders = tester.monitors = None
        tester.emr_cluster = emr_cluster
        return tester

    @staticmethod
    def _run_clean_resources(tester, critical_events):
        actions = get_post_behavior_actions(tester.params)
        with (
            unittest.mock.patch("sdcm.tester.get_testrun_status", return_value=critical_events),
            unittest.mock.patch("sdcm.tester.get_post_behavior_actions", return_value=actions),
        ):
            ClusterTester.clean_resources(tester)

    @pytest.mark.parametrize(
        "action, critical_events, expect_terminated",
        [
            pytest.param("destroy", False, True, id="destroy-no-critical"),
            pytest.param("destroy", True, True, id="destroy-with-critical"),
            pytest.param("keep-on-failure", False, True, id="keep-on-failure-no-critical"),
            pytest.param("keep-on-failure", True, False, id="keep-on-failure-with-critical"),
            pytest.param("keep", False, False, id="keep-no-critical"),
            pytest.param("keep", True, False, id="keep-with-critical"),
        ],
    )
    def test_emr_clean_resources_conditional_termination(self, action, critical_events, expect_terminated):
        """Test that clean_resources terminates EMR cluster based on post-behavior action and critical events."""
        mock_emr = MagicMock()
        mock_emr.cluster_id = "j-TEST123"
        tester = self._make_tester(self._make_params(action), emr_cluster=mock_emr)

        self._run_clean_resources(tester, critical_events)

        if expect_terminated:
            mock_emr.terminate_emr_cluster.assert_called_once()
        else:
            mock_emr.terminate_emr_cluster.assert_not_called()

    def test_emr_clean_resources_keeps_on_failure_sets_keep_alive(self):
        """Test that keep-on-failure with critical events sets KEEP_ALIVE_EMR_CLUSTER flag."""
        mock_emr = MagicMock()
        mock_emr.cluster_id = "j-KEEPME"
        tester = self._make_tester(self._make_params("keep-on-failure"), emr_cluster=mock_emr)

        self._run_clean_resources(tester, critical_events=True)

        mock_emr.terminate_emr_cluster.assert_not_called()
        assert TestConfig.KEEP_ALIVE_EMR_CLUSTER is True

    def test_emr_clean_resources_no_emr_cluster(self):
        """Test that clean_resources handles None emr_cluster gracefully."""
        tester = self._make_tester(self._make_params("destroy"))
        self._run_clean_resources(tester, critical_events=False)


# --- Tests for ClusterTester.init_argus_run() Argus config submission ---


@pytest.fixture()
def tester_with_argus(monkeypatch):
    """Create a minimal ClusterTester-like object with mocked Argus client and real SCTConfiguration.

    Uses MagicMock as `self` because ClusterTester.__init__ has heavy side effects
    (events system, monitoring, cloud provisioning) that cannot be trivially mocked.
    We bind only the methods under test to preserve real logic while isolating I/O.

    The bound init_argus_run already wraps all external I/O functions (git, network)
    so tests can simply call ``tester.init_argus_run()`` without extra patching.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_ADAPTIVE_TIMEOUT_MULTIPLIERS", "{'decommission': 5, 'new_node': 5}")

    params = SCTConfiguration()

    mock_argus_client = MagicMock()
    mock_argus_client.run_id = "test-run-id"

    mock_test_config = MagicMock()
    mock_test_config.argus_client.return_value = mock_argus_client

    # MagicMock as self: ClusterTester.__init__ has heavy side effects;
    # we bind only the method under test.
    tester = MagicMock()
    tester.params = params
    tester.test_config = mock_test_config
    tester.log = logging.getLogger("test_init_argus_run")

    monkeypatch.setattr(
        "sdcm.tester.get_git_status_info",
        lambda: {
            "branch.oid": "abc123",
            "upstream.url": "git@github.com:test",
            "branch.upstream": "origin/main",
        },
    )
    monkeypatch.setattr("sdcm.tester.get_git_commit_id", lambda: "abc123")
    monkeypatch.setattr("sdcm.tester.get_job_name", lambda: "test-job")
    monkeypatch.setattr("sdcm.tester.get_job_url", lambda: "http://jenkins/job/1")
    monkeypatch.setattr("sdcm.tester.get_username", lambda: "test-user")
    monkeypatch.setattr("sdcm.tester.get_sct_runner_ip", lambda: "1.2.3.4")
    monkeypatch.setattr("sdcm.tester.get_my_ip", lambda: "10.0.0.1")

    tester.init_argus_run = types.MethodType(ClusterTester.init_argus_run, tester)
    tester.resolve_nemesis_seeds = types.MethodType(ClusterTester.resolve_nemesis_seeds, tester)

    return tester, mock_argus_client


def test_init_argus_run_pydantic_root_model_serializes_valid_json(tester_with_argus):
    """Regression: json.dumps previously raised ValueError (circular reference) with AdaptiveTimeoutMultipliers."""
    tester, mock_argus_client = tester_with_argus

    tester.init_argus_run()

    content = mock_argus_client.sct_submit_config.call_args.kwargs["content"]
    parsed = json.loads(content)
    assert isinstance(parsed, dict), f"Expected dict, got {type(parsed).__name__}"
    assert parsed["adaptive_timeout_multipliers"] == {"decommission": 5.0, "new_node": 5.0}, (
        f"adaptive_timeout_multipliers not serialized correctly: {parsed.get('adaptive_timeout_multipliers')}"
    )


def test_init_argus_run_config_contains_essential_fields(tester_with_argus):
    """Verify essential SCT config fields are present in the submitted JSON."""
    tester, mock_argus_client = tester_with_argus

    tester.init_argus_run()

    content = mock_argus_client.sct_submit_config.call_args.kwargs["content"]
    parsed = json.loads(content)
    assert parsed["cluster_backend"] == "aws"
    assert "instance_type_db" in parsed


def test_init_argus_run_config_excludes_internal_fields(tester_with_argus):
    """Fields marked with exclude=True must not appear in the submitted config."""
    tester, mock_argus_client = tester_with_argus

    tester.init_argus_run()

    content = mock_argus_client.sct_submit_config.call_args.kwargs["content"]
    parsed = json.loads(content)
    assert "multi_region_params" not in parsed
    assert "regions_data" not in parsed
    assert "target_db_image_ids" not in parsed


@pytest.mark.parametrize(
    "class_names",
    [
        pytest.param([], id="no-nemesis-thread"),
        pytest.param(["SisyphusMonkey"], id="one-thread"),
        pytest.param(["SisyphusMonkey"] * 3, id="three-threads"),
    ],
)
def test_resolve_nemesis_seeds_puts_one_seed_per_thread_in_the_argus_config(tester_with_argus, class_names):
    """An unset nemesis_seed becomes one seed per nemesis_class_name entry, at least one, before the
    configuration is submitted, so the "SCT Configuration" in Argus shows the seeds the run uses.
    """
    tester, mock_argus_client = tester_with_argus
    tester.params["nemesis_class_name"] = class_names

    tester.resolve_nemesis_seeds()
    tester.init_argus_run()

    seeds = tester.params.get("nemesis_seed")
    assert len(seeds) == max(1, len(class_names))
    content = mock_argus_client.sct_submit_config.call_args.kwargs["content"]
    assert json.loads(content)["nemesis_seed"] == seeds


def test_resolve_nemesis_seeds_keeps_a_configured_seed(tester_with_argus):
    """A job that pins nemesis_seed keeps its value, so a replay runs with the seed it asked for."""
    tester, _ = tester_with_argus
    tester.params["nemesis_class_name"] = ["SisyphusMonkey", "SisyphusMonkey"]
    tester.params["nemesis_seed"] = [5]

    tester.resolve_nemesis_seeds()

    assert tester.params.get("nemesis_seed") == [5]


# get_cluster_docker: the monitoring set follows 'n_monitor_nodes', as on every other backend


def _docker_tester(tmp_path, n_monitor_nodes):
    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / "docker_monitors")
    tester.params = FakeSCTConfiguration()
    tester.params["n_monitor_nodes"] = n_monitor_nodes
    tester.credentials = []
    return tester


def test_get_cluster_docker_zero_monitor_nodes_uses_no_monitor_set(tmp_path):
    """'n_monitor_nodes: 0' must not start the monitoring stack on the docker backend."""
    tester = _docker_tester(tmp_path, 0)

    with patch("sdcm.tester.cluster_docker") as cluster_docker_mock, patch("sdcm.tester.UserRemoteCredentials"):
        tester.get_cluster_docker()

    assert isinstance(tester.monitors, NoMonitorSet)
    cluster_docker_mock.MonitorSetDocker.assert_not_called()


def test_get_cluster_docker_nonzero_monitor_nodes_builds_monitor_set_docker(tmp_path):
    """A monitored docker run is unchanged: the parameter still builds a 'MonitorSetDocker'."""
    tester = _docker_tester(tmp_path, 1)

    with patch("sdcm.tester.cluster_docker") as cluster_docker_mock, patch("sdcm.tester.UserRemoteCredentials"):
        tester.get_cluster_docker()

    cluster_docker_mock.MonitorSetDocker.assert_called_once()
    assert tester.monitors is cluster_docker_mock.MonitorSetDocker.return_value


# --- scylla-doctor gather_failure_statistics tests ---


def _make_ready_node(name):
    node = MagicMock()
    node.name = name
    node.is_nonroot_install = False
    node._is_node_ready_run_scylla_commands.return_value = True
    node.run_nodetool.return_value = MagicMock(ok=True, stdout="nodetool output", stderr="")
    return node


def test_gather_failure_statistics_scylla_doctor_stuck_node_does_not_block_teardown(tmp_path, monkeypatch, caplog):
    """A scylla-doctor run that never returns on one node must not stall the rest of tearDown."""
    release = threading.Event()
    stuck_node, fast_node = _make_ready_node("stuck-node"), _make_ready_node("fast-node")

    def fake_scylla_doctor(node, test_config, offline_install):  # noqa: ARG001
        doctor = MagicMock(json_result_file="", scylla_logs_file="", is_full_edition=False)
        doctor.install_scylla_doctor.side_effect = release.wait if node.name == "stuck-node" else None
        return doctor

    monkeypatch.setattr("utils.scylla_doctor.ScyllaDoctor", fake_scylla_doctor)
    monkeypatch.setattr("sdcm.tester.SCYLLA_DOCTOR_TEARDOWN_TIMEOUT", 1)

    tester = ClusterTesterForTests()
    tester._init_logging(tmp_path / "test_scylla_doctor_stuck_node")
    tester.logdir = str(tmp_path)
    tester.db_cluster = MagicMock()
    tester.db_cluster.nodes = [stuck_node, fast_node]
    tester.params = MagicMock()
    tester.params.get.side_effect = lambda key, default=None: {"use_scylla_doctor_on_failure": True}.get(key, default)

    worker = threading.Thread(target=tester.gather_failure_statistics, daemon=True)
    with caplog.at_level(logging.INFO):
        worker.start()
        worker.join(timeout=15)
        finished = not worker.is_alive()
    release.set()  # let the stuck doctor thread go so it does not outlive the test
    worker.join(timeout=15)

    assert finished, "gather_failure_statistics was still blocked on the stuck node after 15 s"
    assert "Scylla-doctor completed for node fast-node" in caplog.text
    assert "Failure statistics collection completed" in caplog.text
    assert [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and "stuck-node" in record.getMessage()
    ], "the node whose scylla-doctor never finished was not reported"


# run_latte_thread: per-invocation options reach the thread


def _fake_latte_tester():
    """The 'ClusterTester' attributes 'run_latte_thread' reads, and nothing else."""
    return types.SimpleNamespace(
        loaders="loader-set",
        db_cluster=types.SimpleNamespace(nodes=["node-1"]),
        _stress_duration=None,
        params={"stop_test_on_stress_failure": True},
        get_duration=lambda duration: 60 * duration,
    )


def test_run_latte_thread_forwards_the_files_to_stage():
    """A caller with per-invocation data -- a dataset shard -- reaches the thread through here, so
    it does not have to reimplement this helper's timeout resolution and loader fan-out.
    """
    files = [("/local/documents_000.tsv", "/tmp/fts/ds/documents_000.tsv")]
    with (
        patch.object(LatteStressThread, "__init__", return_value=None) as mock_init,
        patch.object(LatteStressThread, "run", return_value="thread-pool") as mock_run,
    ):
        result = ClusterTester.run_latte_thread(
            _fake_latte_tester(),
            stress_cmd="latte run -f load data_dir/latte/x.rn",
            duration=10,
            extra_files_to_stage=files,
        )

    assert result == "thread-pool"
    assert mock_run.call_count == 1
    assert mock_init.call_args.kwargs["extra_files_to_stage"] == files
    # the resolved timeout is the reason to go through the helper instead of constructing directly
    assert mock_init.call_args.kwargs["timeout"] == 600


def test_run_latte_thread_stages_nothing_by_default():
    """Without extra files, passes extra_files_to_stage=None and the resolved timeout to LatteStressThread."""
    with (
        patch.object(LatteStressThread, "__init__", return_value=None) as mock_init,
        patch.object(LatteStressThread, "run", return_value="thread-pool") as mock_run,
    ):
        result = ClusterTester.run_latte_thread(
            _fake_latte_tester(), stress_cmd="latte run -f search data_dir/latte/x.rn", duration=10
        )

    assert result == "thread-pool"
    assert mock_run.call_count == 1
    assert mock_init.call_args.kwargs["extra_files_to_stage"] is None
    assert mock_init.call_args.kwargs["timeout"] == 600


# --- Tests for ClusterTester.reliable_replication_factor RF-by-racks bounding ---


def _rf_tester(n_db_nodes, racks_count, append_scylla_yaml=None, tablets_enabled=True):
    tester = MagicMock(spec=ClusterTester)
    tester.params = {"n_db_nodes": n_db_nodes, "append_scylla_yaml": append_scylla_yaml}
    tester.db_cluster = MagicMock()
    tester.db_cluster.nodes = [MagicMock()]
    tester.db_cluster.racks_count = racks_count
    with patch("sdcm.tester.is_tablets_feature_enabled", return_value=tablets_enabled):
        return ClusterTester.reliable_replication_factor.fget(tester)


RF_RACK_VALID = {"rf_rack_valid_keyspaces": True}
ENFORCE_RACK_LIST = {"enforce_rack_list": True}


@pytest.mark.parametrize(
    "tablets_enabled, append_scylla_yaml, n_db_nodes, racks_count, expected_rf",
    [
        pytest.param(True, RF_RACK_VALID, [3], 1, 1, id="tablets-rfrack-one-rack-sct-717"),
        pytest.param(True, RF_RACK_VALID, [6], 1, 1, id="tablets-rfrack-one-rack-bites"),
        pytest.param(True, ENFORCE_RACK_LIST, [3], 1, 1, id="tablets-enforce-rack-list-one-rack"),
        pytest.param(True, RF_RACK_VALID, [6], 3, 3, id="tablets-rfrack-multi-rack-unaffected"),
        pytest.param(True, RF_RACK_VALID, [6], 4, 3, id="tablets-rfrack-cap-at-3-still-wins"),
        pytest.param(True, {"rf_rack_valid_keyspaces": False}, [6], 1, 3, id="tablets-rfrack-disabled-no-change"),
        pytest.param(False, RF_RACK_VALID, [6], 1, 3, id="no-tablets-rfrack-enabled-no-change"),
        pytest.param(False, RF_RACK_VALID, [2, 3], 1, 2, id="no-tablets-path-untouched"),
        pytest.param(True, RF_RACK_VALID, [1], 0, 1, id="never-degenerates-to-zero"),
        pytest.param(True, None, [6], 1, 3, id="tablets-no-append-scylla-yaml-no-change"),
    ],
)
def test_reliable_replication_factor(tablets_enabled, append_scylla_yaml, n_db_nodes, racks_count, expected_rf):
    """With tablets and a rack-bound scylla.yaml option, the RF is bounded by the rack count and kept at 1 or more."""
    rf = _rf_tester(
        n_db_nodes=n_db_nodes,
        racks_count=racks_count,
        append_scylla_yaml=append_scylla_yaml,
        tablets_enabled=tablets_enabled,
    )
    assert rf == expected_rf


# run_latte_thread: an explicit 'duration' overrides the time-based '--duration' of the latte command


@pytest.mark.parametrize(
    "stress_cmd, expected_cmd",
    [
        pytest.param(
            "latte run -f write --duration=240m data_dir/latte/x.rn",
            "latte run -f write --duration 60m data_dir/latte/x.rn",
            id="long-option",
        ),
        pytest.param(
            "latte run -f write -d 240m data_dir/latte/x.rn",
            "latte run -f write --duration 60m data_dir/latte/x.rn",
            id="short-option",
        ),
        pytest.param(
            "latte run -f write data_dir/latte/x.rn --duration=240m",
            "latte run -f write data_dir/latte/x.rn --duration 60m",
            id="duration-last",
        ),
        pytest.param(
            "latte run -f write --duration=1h30m data_dir/latte/x.rn",
            "latte run -f write --duration 60m data_dir/latte/x.rn",
            id="compound-long-option",
        ),
        pytest.param(
            "latte run -f write -d 1h30m data_dir/latte/x.rn",
            "latte run -f write --duration 60m data_dir/latte/x.rn",
            id="compound-short-option",
        ),
        pytest.param(
            "latte run -f write --duration=1000000 data_dir/latte/x.rn",
            "latte run -f write --duration=1000000 data_dir/latte/x.rn",
            id="cycle-count-kept",
        ),
    ],
)
def test_run_latte_thread_duration_overrides_time_based_duration(stress_cmd, expected_cmd):
    """Replaces a time-based latte --duration with the given duration and keeps a cycle count."""
    tester = ClusterTesterForTests()
    tester.params = FakeSCTConfiguration()
    tester.loaders = MagicMock()
    tester.db_cluster = MagicMock()

    with patch("sdcm.tester.LatteStressThread") as latte_thread_mock:
        tester.run_latte_thread(stress_cmd=stress_cmd, duration=60)

    assert latte_thread_mock.call_args.kwargs["stress_cmd"] == expected_cmd
    assert latte_thread_mock.call_args.kwargs["timeout"] == 60 * 60 + 600


@pytest.mark.parametrize(
    "stress_cmd, expected_cmd",
    [
        pytest.param(
            "latte run -f write --duration=240m data_dir/latte/x.rn",
            "latte run -f write --duration 30m data_dir/latte/x.rn",
            id="long-option",
        ),
        pytest.param(
            "latte run -f write -d 1h30m data_dir/latte/x.rn",
            "latte run -f write --duration 30m data_dir/latte/x.rn",
            id="compound-short-option",
        ),
        pytest.param(
            "latte run -f write data_dir/latte/x.rn --duration=240m",
            "latte run -f write data_dir/latte/x.rn --duration 30m",
            id="duration-last",
        ),
        pytest.param(
            "latte run -f write --duration=1000000 data_dir/latte/x.rn",
            "latte run -f write --duration=1000000 data_dir/latte/x.rn",
            id="cycle-count-kept",
        ),
    ],
)
def test_run_latte_thread_stress_duration_overrides_time_based_duration(stress_cmd, expected_cmd):
    """Replaces a time-based latte --duration with the stress_duration param and keeps a cycle count."""
    tester = ClusterTesterForTests()
    tester.params = FakeSCTConfiguration()
    tester.loaders = MagicMock()
    tester.db_cluster = MagicMock()
    tester._stress_duration = 30

    with patch("sdcm.tester.LatteStressThread") as latte_thread_mock:
        tester.run_latte_thread(stress_cmd=stress_cmd)

    assert latte_thread_mock.call_args.kwargs["stress_cmd"] == expected_cmd
    assert latte_thread_mock.call_args.kwargs["timeout"] == 30 * 60 + 600


@pytest.mark.parametrize("record_hdr", [True, False])
def test_run_latte_thread_forwards_record_hdr(record_hdr):
    """'run_latte_thread' swallows unknown kwargs, so a missing pass-through would go unnoticed."""
    with (
        patch.object(LatteStressThread, "__init__", return_value=None) as mock_init,
        patch.object(LatteStressThread, "run", return_value="thread-pool"),
    ):
        ClusterTester.run_latte_thread(
            _fake_latte_tester(), stress_cmd="latte run -f load data_dir/latte/x.rn", duration=10, record_hdr=record_hdr
        )

    assert mock_init.call_args.kwargs["record_hdr"] is record_hdr


def test_run_latte_thread_forwards_the_loader():
    """Passes the requested loader to LatteStressThread."""
    with (
        patch.object(LatteStressThread, "__init__", return_value=None) as mock_init,
        patch.object(LatteStressThread, "run", return_value="thread-pool"),
    ):
        ClusterTester.run_latte_thread(
            _fake_latte_tester(), stress_cmd="latte run -f load data_dir/latte/x.rn", duration=10, loader="loader-2"
        )

    assert mock_init.call_args.kwargs["loader"] == "loader-2"


def test_run_latte_thread_forwards_the_per_invocation_options_to_the_spresso_thread():
    """Builds the thread of *thread_class* with the options that LatteStressThread takes."""
    files = [("/local/documents_000.tsv", "/tmp/fts/ds/documents_000.tsv")]
    with (
        patch.object(SpressoStressThread, "__init__", return_value=None) as mock_init,
        patch.object(SpressoStressThread, "run", return_value="thread-pool"),
    ):
        result = ClusterTester.run_latte_thread(
            _fake_latte_tester(),
            thread_class=SpressoStressThread,
            stress_cmd="spresso run -f load data_dir/latte/x.rn",
            duration=10,
            extra_files_to_stage=files,
            record_hdr=False,
            loader="loader-2",
        )

    assert result == "thread-pool"
    assert mock_init.call_args.kwargs["extra_files_to_stage"] == files
    assert mock_init.call_args.kwargs["record_hdr"] is False
    assert mock_init.call_args.kwargs["loader"] == "loader-2"
    assert mock_init.call_args.kwargs["timeout"] == 600


def test_run_stress_thread_routes_a_spresso_command_to_the_spresso_thread():
    """Runs a 'spresso' command through run_latte_thread with SpressoStressThread."""
    tester = _fake_latte_tester()
    with patch.object(ClusterTester, "run_latte_thread", autospec=True, return_value="thread-pool") as mock_run:
        tester.run_latte_thread = functools.partial(mock_run, tester)
        result = ClusterTester.run_stress_thread(tester, stress_cmd="spresso run -f load data_dir/latte/x.rn")

    assert result == "thread-pool"
    assert mock_run.call_args.kwargs["stress_cmd"] == "spresso run -f load data_dir/latte/x.rn"
    assert mock_run.call_args.kwargs["thread_class"] is SpressoStressThread


# hints_sending_in_progress: the rate of sent hints in the last minute only


@pytest.mark.parametrize(
    "rate, in_progress",
    [
        pytest.param("0", False, id="no-hints-sent"),
        pytest.param("12.5", True, id="hints-sent"),
    ],
)
def test_hints_sending_in_progress_checks_the_last_minute_only(rate, in_progress):
    """The 1m hints-sent rate decides the result, queried at a single point in time."""
    tester = MagicMock()
    tester.prometheus_db.query.return_value = [{"metric": {}, "values": [[1.0, rate]]}]

    assert ClusterTester.hints_sending_in_progress(tester) is in_progress

    query_kwargs = tester.prometheus_db.query.call_args.kwargs
    assert query_kwargs["query"] == "sum(rate(scylla_hints_manager_sent_total{}[1m]))"
    # a range wider than one point adds its width to the 1m rate window
    assert query_kwargs["start"] == query_kwargs["end"]


def test_hints_sending_in_progress_fails_without_prometheus_results():
    """An empty Prometheus answer raises "No results from Prometheus"."""
    tester = MagicMock()
    tester.prometheus_db.query.return_value = []

    with patch("time.sleep"), pytest.raises(AssertionError, match="No results from Prometheus"):
        ClusterTester.hints_sending_in_progress(tester)
