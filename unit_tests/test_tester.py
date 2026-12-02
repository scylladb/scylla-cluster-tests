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
import re
import time
import threading
import unittest
from unittest.mock import MagicMock, patch
import logging
import pytest

from sdcm.sct_events import Severity
from sdcm.sct_events.base import SctEvent
from sdcm.sct_events.health import ClusterHealthValidatorEvent
from sdcm.tester import ClusterTester, silence, TestResultEvent
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.sct_events.file_logger import get_events_grouped_by_category
from sdcm.utils.action_logger import get_action_logger
from unit_tests.lib.fake_events import make_fake_events


class FakeSCTConfiguration(SCTConfiguration):
    def _load_environment_variables(self):
        return {
            "config_files": ["test-cases/PR-provision-test-docker.yaml"],
            "cluster_backend": "docker",
            "run_commit_log_check_thread": False,
        }


ClusterTester.__test__ = False


class ClusterTesterForTests(ClusterTester):
    k8s_clusters = None

    def init_argus_run(self):
        self.argus_heartbeat_stop_signal = threading.Event()

    def _init_params(self):
        self.params = FakeSCTConfiguration()

    @pytest.fixture(autouse=True, name="setup_logging")
    def fixture_setup_logging(self, tmp_path):
        self._init_logging(tmp_path / self.__class__.__name__)
        self.kafka_cluster = None

    @pytest.fixture(scope="function", autouse=True)
    def fixture_mock_issues(self):
        """
        In Pytester the boto credentials are not set, so we mock the issue details, so we dont need them.
        It is not important for the test anyway
        """
        with unittest.mock.patch("sdcm.utils.issues.SkipPerIssues.get_issue_details") as mock_issue_details:
            mock_issue_details.return_value = None
            yield

    def _init_logging(self, logdir):
        self.log = logging.getLogger(self.__class__.__name__)
        self.actions_log = get_action_logger("tester")
        self.logdir = logdir

    def init_resources(self, loader_info=None, db_info=None, monitor_info=None):
        pass

    def _init_localhost(self):
        return None

    def argus_finalize_test_run(self):
        pass

    @property
    def elasticsearch(self):
        return None

    @silence()
    def save_email_data(self):
        pass

    def argus_collect_manager_version(self):
        pass

    def _db_post_validation(self):
        pass

    def argus_get_scylla_version(self):
        pass

    def start_argus_heartbeat_thread(self):
        # prevent from heartbeat thread to start
        # because it can be left running after the test
        # and break other tests
        return threading.Event()

    def tearDown(self):
        self.monitors = MagicMock()
        self.create_stats = False
        super().tearDown()

    @property
    def final_event(self) -> TestResultEvent:
        return self._get_test_result_event()

    @property
    def event_summary(self) -> dict:
        return self.get_event_summary()

    @property
    def events(self) -> dict:
        return get_events_grouped_by_category(_registry=self.events_processes_registry)

    @pytest.fixture(autouse=True, name="event_system")
    def fixture_event_system(self, setup_logging):
        with make_fake_events() as device:
            self._fake_device = device
            self.events_processes_registry = SctEvent._events_processes_registry
            yield

    @pytest.fixture(autouse=True, name="print_output")
    def fixture_print_output(self, event_system, capsys):
        # Parse error report to output only useful message
        filter_message = re.compile(r"((?<=message=)|(?<=exception=)|(?<=error=)).*(?=( failed|$))")
        yield

        with capsys.disabled():
            print(f"\nEVENT_SUMMARY: {self.event_summary}")
            print(f"TEST_STATUS: {self.final_event.test_status}")
            for i, error in enumerate(self.events["ERROR"]):
                print(f"ERROR {i}: {filter_message.search(error).group(0)}")
            for i, error in enumerate(self.events["CRITICAL"]):
                print(f"CRITICAL {i}: {filter_message.search(error).group(0)}")

    def finalize_teardown(self):
        pass


class SubtestAndTeardownFailsTest(ClusterTesterForTests):
    def test(self):
        with self.subTest("SUBTEST1"):
            # This wont create error in events
            raise ValueError("Subtest1 failed")
        with self.subTest("SUBTEST2"):
            raise ValueError("Subtest2 failed")
        raise ValueError("Main test also failed")

    @silence()
    def save_email_data(self):
        raise ValueError()


class CriticalErrorNotCaughtTest(ClusterTesterForTests):
    def test(self):
        try:
            ClusterHealthValidatorEvent.NodeStatus(
                node="node-1",
                message="Failed by some reason",
                error="Reason to fail",
                severity=Severity.CRITICAL,
            ).publish()
            end_time = time.time() + 2
            while time.time() < end_time:
                time.sleep(0.1)
        except Exception:  # noqa: BLE001
            pass


class SubtestAssertAndTeardownFailsTest(ClusterTesterForTests):
    def test(self):
        with self.subTest("SUBTEST1"):
            # This wont create error in events
            assert False, "Subtest1 failed"
        with self.subTest("SUBTEST2"):
            assert False, "Subtest2 failed"
        assert False, "Main test also failed"

    @silence()
    def save_email_data(self):
        raise ValueError()


class TeardownFailsTest(ClusterTesterForTests):
    def test(self):
        pass

    @silence()
    def save_email_data(self):
        raise ValueError()


class SetupFailsTest(ClusterTesterForTests):
    def prepare_kms_host(self):
        raise RuntimeError("prepare_kms_host failed")

    def test(self):
        pass


class TestErrorTest(ClusterTesterForTests):
    def test(self):
        TestFrameworkEvent(
            source=self.__class__.__name__, source_method="test", message="Something went wrong"
        ).publish()


class SuccessTest(ClusterTesterForTests):
    def test(self):
        pass


class SubtestsSuccessTest(ClusterTesterForTests):
    def test(self):
        with self.subTest("SUBTEST1"):
            pass
        with self.subTest("SUBTEST2"):
            pass


@pytest.mark.parametrize(
    "test_class, results, outcomes",
    [
        pytest.param(
            TeardownFailsTest,
            {"passed": 1},
            ["EVENT_SUMMARY: {'NORMAL': 2, 'ERROR': 1}", "TEST_STATUS: FAILED", "ERROR 0: save_email_data (silenced)"],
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
                "ERROR 0: save_email_data (silenced)",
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
                "ERROR 0: save_email_data (silenced)",
                "E           AssertionError: Subtest1 failed",
                "E           AssertionError: Subtest2 failed",
                "E       AssertionError: Main test also failed",
            ],
            id="SubtestAssertAndTeardownFailsTest",
        ),
    ],
)
def test_tester_subclass(pytester, test_class, results, outcomes):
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
        from unit_tests.test_tester import {test_class.__name__}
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
        """Test that save_schema saves all expected tables including system.tablets."""
        tester = ClusterTesterForTests()
        tester._init_logging(tmp_path / "test_save_schema")
        tester.logdir = str(tmp_path)

        # Mock db_cluster with a node
        mock_node = MagicMock()
        mock_node.name = "test_node_1"
        mock_node._is_node_ready_run_scylla_commands.return_value = True

        # Mock run_cqlsh to return sample data
        mock_result = MagicMock()
        mock_result.stdout = "Sample output"
        mock_node.run_cqlsh.return_value = mock_result

        tester.db_cluster = MagicMock()
        tester.db_cluster.nodes = [mock_node]

        # Run save_schema
        tester.save_schema()

        # Verify run_cqlsh was called with expected commands
        cqlsh_calls = [call[0][0] for call in mock_node.run_cqlsh.call_args_list]
        assert "desc schema" in cqlsh_calls
        assert "select JSON * from system_schema.tables" in cqlsh_calls
        assert "select JSON * from system.truncated" in cqlsh_calls
        assert "select JSON * from system.tablets" in cqlsh_calls
        assert "desc schema with internals" in cqlsh_calls

        # Verify files were created
        assert (tmp_path / "schema.log").exists()
        assert (tmp_path / "system_schema_tables.log").exists()
        assert (tmp_path / "system_truncated.log").exists()
        assert (tmp_path / "system_tablets.log").exists()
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
        pytest.param(True, RF_RACK_VALID, "3", 1, 1, id="tablets-rfrack-one-rack-sct-717"),
        pytest.param(True, RF_RACK_VALID, "6", 1, 1, id="tablets-rfrack-one-rack-bites"),
        pytest.param(True, ENFORCE_RACK_LIST, "3", 1, 1, id="tablets-enforce-rack-list-one-rack"),
        pytest.param(True, RF_RACK_VALID, "6", 3, 3, id="tablets-rfrack-multi-rack-unaffected"),
        pytest.param(True, RF_RACK_VALID, "6", 4, 3, id="tablets-rfrack-cap-at-3-still-wins"),
        pytest.param(True, {"rf_rack_valid_keyspaces": False}, "6", 1, 3, id="tablets-rfrack-disabled-no-change"),
        pytest.param(False, RF_RACK_VALID, "6", 1, 3, id="no-tablets-rfrack-enabled-no-change"),
        pytest.param(False, RF_RACK_VALID, "2 3", 1, 2, id="no-tablets-path-untouched"),
        pytest.param(True, RF_RACK_VALID, "1", 0, 1, id="never-degenerates-to-zero"),
        pytest.param(True, None, "6", 1, 3, id="tablets-no-append-scylla-yaml-no-change"),
    ],
)
def test_reliable_replication_factor(tablets_enabled, append_scylla_yaml, n_db_nodes, racks_count, expected_rf):
    rf = _rf_tester(
        n_db_nodes=n_db_nodes,
        racks_count=racks_count,
        append_scylla_yaml=append_scylla_yaml,
        tablets_enabled=tablets_enabled,
    )
    assert rf == expected_rf


# hints_sending_in_progress: the rate of sent hints in the last minute only


@pytest.mark.parametrize(
    "rate, in_progress",
    [
        pytest.param("0", False, id="no-hints-sent"),
        pytest.param("12.5", True, id="hints-sent"),
    ],
)
def test_hints_sending_in_progress_checks_the_last_minute_only(rate, in_progress):
    tester = MagicMock()
    tester.prometheus_db.query.return_value = [{"metric": {}, "values": [[1.0, rate]]}]

    assert ClusterTester.hints_sending_in_progress(tester) is in_progress

    query_kwargs = tester.prometheus_db.query.call_args.kwargs
    assert query_kwargs["query"] == "sum(rate(scylla_hints_manager_sent_total{}[1m]))"
    # a range wider than one point adds its width to the 1m rate window
    assert query_kwargs["start"] == query_kwargs["end"]


def test_hints_sending_in_progress_fails_without_prometheus_results():
    tester = MagicMock()
    tester.prometheus_db.query.return_value = []

    with patch("time.sleep"), pytest.raises(AssertionError, match="No results from Prometheus"):
        ClusterTester.hints_sending_in_progress(tester)
