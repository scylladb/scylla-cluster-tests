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

import importlib
import inspect
import logging
import tempfile
import threading
import time
import unittest.mock
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from invoke import Result

from sdcm.cluster import (
    BaseCluster,
    BaseLoaderSet,
    BaseMonitorSet,
    BaseNode,
    BaseScyllaCluster,
    NodeSetupFailed,
    terminate_on_failure,
)
from sdcm.cluster_docker import VectorStoreDockerNode, VectorStoreSetDocker
from sdcm.db_log_reader import DbLogReader
<<<<<<< HEAD
from sdcm.exceptions import ExitByEventError, FirewallNotDisabled, WaitForTimeoutError
from sdcm.kernel_panic_checker import AWSKernelPanicChecker
from sdcm.provision.common.utils import disable_firewall as disable_firewall_script
||||||| parent of b6d7db472 (fix(oci): keep the guest firewall disabled across reboots)
=======
from sdcm.exceptions import ExitByEventError, FirewallNotDisabled, WaitForTimeoutError
from sdcm.provision.common.utils import disable_firewall as disable_firewall_script
>>>>>>> b6d7db472 (fix(oci): keep the guest firewall disabled across reboots)
from sdcm.provision.network_configuration import NetworkInterface, ScyllaNetworkConfiguration
from sdcm.sct_events.database import SYSTEM_ERROR_EVENTS_PATTERNS
from sdcm.sct_events.filters import DbEventsFilter
from sdcm.sct_events.group_common_events import ignore_upgrade_schema_errors
from sdcm.sct_events.system import InstanceStatusEvent
from sdcm.utils.common import (
    get_keyspace_partition_ranges,
    keyspace_min_max_tokens,
)
from sdcm.utils.distro import Distro
from sdcm.remote import LocalCmdRunner
from sdcm.remote.agent_cmd_runner import AgentCmdRunner
from sdcm.sct_config import SCTConfiguration
from unit_tests.lib.dummy_remote import DummyRemote, LocalNode
from unit_tests.lib.fake_cluster import DummyDbCluster, DummyNode, DummyScyllaCluster, NodetoolDummyNode


class TestBaseNode:
    @pytest.fixture(autouse=True)
    def setup_events(self, events_function_scope, tmp_path):
        """Use per-test events fixture for proper isolation between tests."""
        self._events = events_function_scope
        self._tmp_path = tmp_path
        self._init_node()

    def _init_node(self):
        if not hasattr(self, "_node"):
            self._node = DummyNode(
                name="test_node",
                parent_cluster=None,
                base_logdir=str(self._tmp_path),
                ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
            )
            self._node.parent_cluster = DummyDbCluster(nodes=[self._node])
            self._node.init()
            self._node.remoter = DummyRemote()

    @pytest.fixture(autouse=True)
    def inject_test_data_dir(self, setup_events, test_data_dir):  # noqa: ARG002
        self.test_data_dir = test_data_dir
        self.node.system_log = str(test_data_dir / "system.log")

    @property
    def node(self):
        return self._node

    @property
    def _db_log_reader(self):
        return DbLogReader(
            system_log=self.node.system_log,
            remoter=self.node.remoter,
            node_name=str(self),
            system_event_patterns=SYSTEM_ERROR_EVENTS_PATTERNS,
            decoding_queue=None,
            log_lines=False,
            backtrace_stall_decoding=True,
            backtrace_decoding_disable_regex=None,
        )

    def _read_and_publish_events(self, log_text=None):
        if log_text:
            with tempfile.NamedTemporaryFile(mode="wt") as temp_log:
                self.node.system_log = temp_log.name
                db_log_reader = self._db_log_reader

                for line in log_text.splitlines(keepends=True):
                    temp_log.write(line)
                    temp_log.flush()
                    db_log_reader._read_and_publish_events()
        else:
            self._db_log_reader._read_and_publish_events()

    def test_search_system_log(self):
        critical_errors = list(self.node.follow_system_log(start_from_beginning=True))
        assert 33 == len(critical_errors)

    def test_search_system_log_specific_log(self):
        errors = list(
            self.node.follow_system_log(patterns=["Failed to load schema version"], start_from_beginning=True)
        )
        assert len(errors) == 2

    def test_search_system_interlace_reactor_stall(self):
        self.node.system_log = str(self.test_data_dir / "system_interlace_stall.log")

        self._read_and_publish_events()

        events = self._events.published_events

        event_a, event_b = events[-2], events[-1]
        print(event_a)
        print(event_b)

        assert event_a["type"] == "REACTOR_STALLED"
        assert event_a["line_number"] == 0
        assert event_b["type"] == "REACTOR_STALLED"
        assert event_b["line_number"] == 3

    def test_search_kernel_callstack(self):
        self.node.parent_cluster = {"params": {"print_kernel_callstack": True}}
        self.node.system_log = str(self.test_data_dir / "kernel_callstack.log")
        self._read_and_publish_events()

        events = self._events.published_events

        event_a, event_b = events[-2], events[-1]
        print(event_a)
        print(event_b)

        assert event_a["type"] == "KERNEL_CALLSTACK"
        assert event_a["line_number"] == 2
        assert event_b["type"] == "KERNEL_CALLSTACK"
        assert event_b["line_number"] == 5

    def test_search_cdc_invalid_request(self):
        self.node.system_log = str(self.test_data_dir / "system_cdc_invalid_request.log")
        with unittest.mock.patch("sdcm.sct_events.group_common_events.TestConfig"):
            with unittest.mock.patch("sdcm.sct_events.group_common_events.SkipPerIssues") as skip_per_issues:
                skip_per_issues.return_value = False
                with ignore_upgrade_schema_errors():
                    self._read_and_publish_events()

        cdc_err_events = [
            line
            for line in self._events.get_events_by_category()["ERROR"]
            if "cdc - Could not retrieve CDC streams" in line
        ]
        assert cdc_err_events != []

    def test_search_power_off(self):
        self.node.system_log = str(self.test_data_dir / "power_off.log")
        with DbEventsFilter(db_event=InstanceStatusEvent.POWER_OFF, node=self.node):
            self._read_and_publish_events()

        InstanceStatusEvent.POWER_OFF().add_info(
            node="A",
            line_number=22,
            line=f"{datetime.fromtimestamp(time.time() + 1, tz=timezone.utc):%Y-%m-%dT%H:%M:%S+00:00} "
            "longevity-large-collections-12h-mas-db-node-c6a4e04e-1 !INFO    | systemd-logind: Powering Off...",
        ).publish()

        events = [line for line in self._events.get_events_by_category()["WARNING"] if "Powering Off" in line]
        assert events

    def test_search_system_suppressed_messages(self):
        self.node.system_log = str(self.test_data_dir / "system_suppressed_messages.log")

        self._read_and_publish_events()

        events = self._events.published_events

        event_a = events[-1]
        print(event_a)

        assert event_a["type"] == "SUPPRESSED_MESSAGES", "Not expected event type {}".format(event_a["type"])
        assert event_a["line_number"] == 6, "Not expected event line number {}".format(event_a["line_number"])

    def test_search_one_line_backtraces(self):
        self.node.system_log = str(self.test_data_dir / "system_one_line_backtrace.log")

        self._read_and_publish_events()

        events = self._events.published_events

        backtraces = [event for event in events if event["type"] == "BACKTRACE"]
        assert len(backtraces) == 2
        for event_backtrace in backtraces:
            assert event_backtrace["raw_backtrace"]

        oversized_events = [event for event in events if event["type"] == "OVERSIZED_ALLOCATION"]
        assert len(oversized_events) == 2
        for event_oversized in oversized_events:
            print(event_oversized)
            assert event_oversized["raw_backtrace"]

        print(events[-1])

    def test_gate_closed_ignored_exception_is_catched(self):
        self.node.system_log = str(self.test_data_dir / "gate_closed_ignored_exception.log")

        self._read_and_publish_events()

        events = self._events.published_events

        event_backtrace1, event_backtrace2 = events[-2], events[-1]
        print(event_backtrace1)
        print(event_backtrace2)

        assert event_backtrace1["type"] == "GATE_CLOSED"
        assert event_backtrace1["line_number"] == 1
        assert event_backtrace2["type"] == "GATE_CLOSED"
        assert event_backtrace2["line_number"] == 3

    def test_compaction_stopped_exception_is_catched(self):
        self.node.system_log = str(self.test_data_dir / "compaction_stopped_exception.log")

        self._read_and_publish_events()

        events = self._events.published_events

        event_backtrace1, event_backtrace2 = events[-3], events[-2]
        print(event_backtrace1)
        print(event_backtrace2)

        assert event_backtrace1["type"] == "COMPACTION_STOPPED"
        assert event_backtrace1["line_number"] == 0
        assert event_backtrace2["type"] == "COMPACTION_STOPPED"
        assert event_backtrace2["line_number"] == 1

    def test_appending_to_log(self):
        logs = """
INFO  2022-07-14 09:28:34,095 [shard 1] database - Flushing non-system tables
Reactor stalled for 32 ms on shard 1. Backtrace: 0x4e0d6e2 0x4e0c340 0x4e0d5f0 0x7f230af20a1f 0x14de339 0x14dc3b0 0x14d680c 0x14d5ff6 0x14e4d52 0x14d0238 0x1aec3c6 0x508c7e1
kernel callstack:
INFO  2022-07-14 09:28:35,102 [shard 1] database - Flushed non-system tables
        """

        self._read_and_publish_events(logs)

        events = self._events.published_events
        reactor_stalls = [event for event in events if event["type"] == "REACTOR_STALLED"]
        assert len(reactor_stalls) == 1
        event = reactor_stalls[0]
        assert event["type"] == "REACTOR_STALLED"
        assert event["line_number"] == 2
        assert "Reactor stalled for 32 ms on shard 1" in event["line"]

    def test_restart_suspends_kernel_panic_checker_around_restart_inner(self):
        """BaseNode.restart() must suspend/resume the kernel panic checker around
        `_restart_inner()`, mirroring `reboot()`'s existing suspend/resume window
        (SCT-459). Backends whose `restart()` stops/starts or reboots the underlying
        cloud instance (e.g. `OciNode._restart_inner()`) can otherwise trip a false
        KernelPanicEvent while the instance is intentionally down (SCT-658).
        """
        call_order = []
        checker = unittest.mock.MagicMock()
        checker.suspended.return_value.__enter__.side_effect = lambda: call_order.append("suspend")
        checker.suspended.return_value.__exit__.side_effect = lambda *_a: call_order.append("resume")
        self.node.kernel_panic_checker = checker

        with unittest.mock.patch.object(
            self.node, "_restart_inner", side_effect=lambda: call_order.append("restart")
        ) as mock_inner:
            self.node.restart()

        assert call_order == ["suspend", "restart", "resume"]
        checker.suspended.assert_called_once()
        mock_inner.assert_called_once()

    def test_restart_without_kernel_panic_checker_calls_inner_directly(self):
        self.node.kernel_panic_checker = None

        with unittest.mock.patch.object(self.node, "_restart_inner") as mock_inner:
            self.node.restart()

        mock_inner.assert_called_once()

    def test_restart_resumes_kernel_panic_checker_even_if_inner_raises(self):
        call_order = []
        checker = unittest.mock.MagicMock()
        checker.suspended.return_value.__enter__.side_effect = lambda: call_order.append("suspend")
        checker.suspended.return_value.__exit__.side_effect = lambda *_a: call_order.append("resume")
        self.node.kernel_panic_checker = checker

        def _boom():
            call_order.append("restart")
            raise RuntimeError("boom")

        with unittest.mock.patch.object(self.node, "_restart_inner", side_effect=_boom):
            with pytest.raises(RuntimeError):
                self.node.restart()

        assert call_order == ["suspend", "restart", "resume"]

    def test_restart_inner_not_implemented_by_default(self):
        """Derived classes that don't implement `_restart_inner()` must raise
        NotImplementedError, same as before this refactor (previously `restart()`
        itself raised NotImplementedError directly).
        """
        self.node.kernel_panic_checker = None

        with pytest.raises(NotImplementedError):
            self.node.restart()

    @pytest.mark.parametrize(("node_type", "fail_on_ssh_lost"), [("loader", True), ("monitor", True), ("db", False)])
    def test_kernel_panic_checker_fails_test_on_ssh_lost_except_for_db(self, node_type, fail_on_ssh_lost):
        """Only db nodes are disrupted on purpose, so for loaders and monitors losing SSH must fail the test."""
        checker = unittest.mock.MagicMock()
        self.node.parent_cluster.params["enable_kernel_panic_checker"] = True

        with (
            unittest.mock.patch.object(self.node, "_create_kernel_panic_checker", return_value=checker),
            unittest.mock.patch.object(
                type(self.node), "node_type", new_callable=unittest.mock.PropertyMock, return_value=node_type
            ),
        ):
            self.node._start_kernel_panic_checker()

        assert checker.fail_on_ssh_lost is fail_on_ssh_lost
        checker.start.assert_called_once()

    def test_stop_task_threads_disarms_ssh_lost_failure(self):
        """Teardown terminates the instance before stopping the checker, which must not fail the test."""
        checker = unittest.mock.MagicMock()
        checker.fail_on_ssh_lost = True
        self.node.kernel_panic_checker = checker
        self.node.termination_event.set()

        self.node.stop_task_threads()

        assert checker.fail_on_ssh_lost is False


class VersionDummyRemote:
    def __init__(self, test, results):
        self.results = iter(results)

    def run(self, cmd, *_, **__):
        expected_cmd, result = next(self.results)
        assert cmd == expected_cmd
        return Result(exited=result[0], stdout=result[1], stderr=result[2])


class TestBaseNodeGetScyllaVersion:
    @pytest.fixture(autouse=True, scope="class")
    def _class_tmp_dir(self, tmp_path_factory):
        TestBaseNodeGetScyllaVersion.temp_dir = str(tmp_path_factory.mktemp("scylla_version"))

    def setup_method(self):
        self.node = DummyNode(
            name="test_node",
            parent_cluster=None,
            base_logdir=self.temp_dir,
            ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
        )
        self.node.parent_cluster = DummyDbCluster([self.node])

    def test_no_scylla_binary_rhel_like(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (127, "", "bash: scylla: command not found\n")),
                ("rpm --query --queryformat '%{VERSION}' scylla", (0, "3.3.rc1", "")),
            ),
        )
        assert "3.3.rc1" == self.node.scylla_version
        assert "3.3.rc1" == self.node.scylla_version_detailed

    def test_no_scylla_binary_other(self):
        self.node.distro = Distro.DEBIAN11
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (127, "", "bash: scylla: command not found\n")),
                ("dpkg-query --show --showformat '${Version}' scylla", (0, "3.3~rc1-0.20200209.0d0c1d43188-1", "")),
            ),
        )
        assert "3.3.rc1" == self.node.scylla_version
        assert "3.3.rc1-0.20200209.0d0c1d43188-1" == self.node.scylla_version_detailed

    def test_scylla(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "3.3.rc1-0.20200209.0d0c1d43188\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "3.3.rc1" == self.node.scylla_version
        assert "3.3.rc1-0.20200209.0d0c1d43188 with build-id xxx" == self.node.scylla_version_detailed

    def test_scylla_master(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "666.development-0.20200205.2816404f575\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "666.development" == self.node.scylla_version
        assert "666.development-0.20200205.2816404f575 with build-id xxx" == self.node.scylla_version_detailed

    def test_scylla_master_new_format(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "4.4.dev-0.20200205.2816404f575\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "4.4.dev" == self.node.scylla_version
        assert "4.4.dev-0.20200205.2816404f575 with build-id xxx" == self.node.scylla_version_detailed

    def test_scylla_enterprise(self):
        self.node.is_enterprise = True
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "2019.1.4-0.20191217.b59e92dbd\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "2019.1.4" == self.node.scylla_version
        assert "2019.1.4-0.20191217.b59e92dbd with build-id xxx" == self.node.scylla_version_detailed

    def test_scylla_enterprise_no_scylla_binary(self):
        self.node.is_enterprise = True
        self.node.is_product_enterprise = True
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (127, "", "bash: scylla: command not found\n")),
                ("rpm --query --queryformat '%{VERSION}' scylla-enterprise", (0, "2019.1.4", "")),
            ),
        )
        assert "2019.1.4" == self.node.scylla_version
        assert "2019.1.4" == self.node.scylla_version_detailed

    def test_scylla_binary_version_unparseable(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "x.y.z\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert self.node.scylla_version is None
        assert "x.y.z with build-id xxx" == self.node.scylla_version_detailed

    def test_get_scylla_version_from_second_attempt(self):
        self.node.distro = Distro.DEBIAN11
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (127, "", "bash: scylla: command not found\n")),
                (
                    "dpkg-query --show --showformat '${Version}' scylla",
                    (1, "", "dpkg-query: no packages found matching scylla\n"),
                ),
                ("/usr/bin/scylla --version", (127, "", "bash: scylla: command not found\n")),
                (
                    "dpkg-query --show --showformat '${Version}' scylla",
                    (1, "", "dpkg-query: no packages found matching scylla\n"),
                ),
            ),
        )
        assert self.node.scylla_version is None
        assert self.node.scylla_version_detailed is None

        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "4.4.dev-0.20200205.2816404f575\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "4.4.dev" == self.node.scylla_version
        assert "4.4.dev-0.20200205.2816404f575 with build-id xxx" == self.node.scylla_version_detailed

    def test_forget_scylla_version(self):
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "4.4.dev-0.20200205.2816404f575\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert "4.4.dev" == self.node.scylla_version
        assert "4.4.dev-0.20200205.2816404f575 with build-id xxx" == self.node.scylla_version_detailed

        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "3.3.rc1-0.20200209.0d0c1d43188\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )

        assert "4.4.dev" == self.node.scylla_version
        assert "4.4.dev-0.20200205.2816404f575 with build-id xxx" == self.node.scylla_version_detailed

        self.node.forget_scylla_version()

        assert "3.3.rc1" == self.node.scylla_version
        assert "3.3.rc1-0.20200209.0d0c1d43188 with build-id xxx" == self.node.scylla_version_detailed


@pytest.mark.parametrize(
    "distro, expected_cmd",
    [
        pytest.param(Distro.ROCKY9, "epel-release", id="rocky9"),
        pytest.param(Distro.RHEL8, "epel-release-latest-8.noarch.rpm", id="rhel8"),
        pytest.param(Distro.FEDORA44, None, id="fedora44"),
    ],
)
def test_install_epel(distro, expected_cmd, tmp_path):
    node = DummyNode(
        name="test_node",
        parent_cluster=None,
        base_logdir=str(tmp_path),
        ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
    )
    node.distro = distro
    node.remoter = unittest.mock.MagicMock()

    node.install_epel()

    if expected_cmd is None:
        node.remoter.run.assert_not_called()
    else:
        node.remoter.run.assert_called_once()
        assert expected_cmd in node.remoter.run.call_args.args[0]


def test_install_docker_on_fedora_installs_missing_docker():
    node = unittest.mock.MagicMock()
    node.remoter.run.return_value.ok = False

    BaseLoaderSet._install_docker_on_fedora(node)

    node.install_package.assert_called_once_with("moby-engine")
    node.remoter.sudo.assert_called_once_with("systemctl enable --now docker", timeout=60)


def test_install_docker_on_fedora_skips_present_docker():
    node = unittest.mock.MagicMock()
    node.remoter.run.return_value.ok = True

    BaseLoaderSet._install_docker_on_fedora(node)

    node.install_package.assert_not_called()
    node.remoter.sudo.assert_not_called()


class TestBaseMonitorSet:
    @pytest.fixture(autouse=True, scope="class")
    def _class_tmp_dir(self, tmp_path_factory):
        TestBaseMonitorSet.temp_dir = str(tmp_path_factory.mktemp("monitor_set"))

    def setup_method(self):
        self.node = DummyNode(
            name="test_node",
            parent_cluster=None,
            base_logdir=self.temp_dir,
            ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
        )
        self.db_cluster = DummyDbCluster([self.node])
        self.monitor_cluster = BaseMonitorSet({"db_cluster": self.db_cluster}, params=SCTConfiguration())
        self.monitor_cluster.log = logging

    def test_monitoring_version(self):
        """Verify that dev version are mapped to monitor master version"""
        self.node.remoter = VersionDummyRemote(
            self,
            (
                ("/usr/bin/scylla --version", (0, "4.4.dev-0.20200205.2816404f575\n", "")),
                ("/usr/bin/scylla --build-id", (0, "xxx", "")),
            ),
        )
        assert self.monitor_cluster.monitoring_version == "master"


class TestNodetoolStatus:
    def test_can_get_nodetool_status_typical(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.0.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74b3b346  1a\nUN  10.0.198.153  ?          256          ?       fba174cd-917a-40f6-ab62-cc58efaaf301  1a"
        node = NodetoolDummyNode(resp=resp)
        db_cluster = DummyScyllaCluster([node])

        status = db_cluster.get_nodetool_status()

        assert status == {
            "eastus": {
                "10.0.59.34": {
                    "state": "UN",
                    "load": "21.71GB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "e5bcb094-e4de-43aa-8dc9-b1bf74b3b346",
                    "rack": "1a",
                },
                "10.0.198.153": {
                    "state": "UN",
                    "load": "?",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "fba174cd-917a-40f6-ab62-cc58efaaf301",
                    "rack": "1a",
                },
            }
        }

    def test_can_get_nodetool_status_typical_with_one_space_after_host_id(self):
        """Case for https://github.com/scylladb/scylla-cluster-tests/issues/7274"""
        resp = "Datacenter: datacenter1\n=======================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n-- Address    Load      Tokens Owns Host ID                              Rack \nUN 172.17.0.2 202.92 KB 256    ?    7b8f86bf-c70c-4246-a273-146057e12431 rack1"
        node = NodetoolDummyNode(resp=resp)
        db_cluster = DummyScyllaCluster([node])

        status = db_cluster.get_nodetool_status()

        assert status == {
            "datacenter1": {
                "172.17.0.2": {
                    "state": "UN",
                    "load": "202.92KB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "7b8f86bf-c70c-4246-a273-146057e12431",
                    "rack": "rack1",
                },
            }
        }

    def test_datacenter_name_per_region(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.0.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74b3b346  1a\nUN  10.0.198.153  ?          256          ?       fba174cd-917a-40f6-ab62-cc58efaaf301  1a\nDatacenter: westus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.1.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74546346  2a"
        node1 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.59.34")
        node2 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.198.153")
        node3 = NodetoolDummyNode(resp=resp, myregion="west-us", myname="10.1.59.34")
        db_cluster = DummyScyllaCluster([node1, node2, node3])
        setattr(db_cluster, "params", {"use_zero_nodes": False})
        node1.parent_cluster = node2.parent_cluster = node3.parent_cluster = db_cluster
        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region()
        assert datacenter_name_per_region == {"east-us": "eastus", "west-us": "westus"}

        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region(db_nodes=[node1])
        assert datacenter_name_per_region == {"east-us": "eastus"}

    def test_datacenter_name_per_region_when_region_doesnt_have_live_nodes(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.0.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74b3b346  1a\nUN  10.0.198.153  ?          256          ?       fba174cd-917a-40f6-ab62-cc58efaaf301  1a\nDatacenter: westus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nDN  10.1.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74546346  2a"
        node1 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.59.34")
        node2 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.198.153")
        node3 = NodetoolDummyNode(resp=resp, myregion="west-us", myname="10.1.59.34", db_up=False)
        db_cluster = DummyScyllaCluster([node1, node2, node3])
        setattr(db_cluster, "params", {"use_zero_nodes": False})
        node1.parent_cluster = node2.parent_cluster = node3.parent_cluster = db_cluster
        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region()
        assert datacenter_name_per_region == {"east-us": "eastus"}

        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region(db_nodes=[node3])
        assert datacenter_name_per_region == {}

    def test_datacenter_name_per_region_when_first_node_is_dn(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nDN  10.0.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74b3b346  1a\nUN  10.0.198.153  ?          256          ?       fba174cd-917a-40f6-ab62-cc58efaaf301  1a\nDatacenter: westus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.1.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74546346  2a"
        node1 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.59.34", db_up=False)
        node2 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.198.153")
        node3 = NodetoolDummyNode(resp=resp, myregion="west-us", myname="10.1.59.34")
        db_cluster = DummyScyllaCluster([node1, node2, node3])
        setattr(db_cluster, "params", {"use_zero_nodes": False})
        node1.parent_cluster = node2.parent_cluster = node3.parent_cluster = db_cluster
        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region()
        assert datacenter_name_per_region == {"east-us": "eastus", "west-us": "westus"}

        datacenter_name_per_region = db_cluster.get_datacenter_name_per_region(db_nodes=[node1, node2])
        assert datacenter_name_per_region == {"east-us": "eastus"}

    def test_get_rack_names_per_datacenter_and_rack_idx(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.0.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74b3b346  1a\nUN  10.0.198.153  ?          256          ?       fba174cd-917a-40f6-ab62-cc58efaaf301  1a\nDatacenter: westus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.1.59.34    21.71 GB   256          ?       e5bcb094-e4de-43aa-8dc9-b1bf74546346  2a"
        node1 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.59.34", myrack=1)
        node2 = NodetoolDummyNode(resp=resp, myregion="east-us", myname="10.0.198.153", myrack=1)
        node3 = NodetoolDummyNode(resp=resp, myregion="west-us", myname="10.1.59.34", myrack=2)
        db_cluster = DummyScyllaCluster([node1, node2, node3])
        setattr(db_cluster, "params", {"use_zero_nodes": False})
        node1.parent_cluster = node2.parent_cluster = node3.parent_cluster = db_cluster
        datacenter_name_per_region = db_cluster.get_rack_names_per_datacenter_and_rack_idx()
        assert datacenter_name_per_region == {("east-us", "1"): "1a", ("west-us", "2"): "2a"}

        datacenter_name_per_region = db_cluster.get_rack_names_per_datacenter_and_rack_idx(db_nodes=[node1])
        assert datacenter_name_per_region == {("east-us", "1"): "1a"}

        nodes_per_region = db_cluster.get_nodes_per_datacenter_and_rack_idx()
        assert nodes_per_region == {
            ("east-us", "1"): [node1, node2],
            ("west-us", "2"): [
                node3,
            ],
        }

    def test_can_get_nodetool_status_ipv6(self):
        resp = "Datacenter: eu-north\n====================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address                                 Load       Tokens       Owns    Host ID                Rack\nUN  2a05:d016:cf8:de00:e07d:5832:c5c0:36a0  774 KB     256          ?       e2ed6943  1a\nUN  2a05:d016:cf8:de00:339e:d0d:9446:1980   1.04 MB    256          ?       d67e8502  1a"
        node = NodetoolDummyNode(resp=resp)
        db_cluster = DummyScyllaCluster([node])

        status = db_cluster.get_nodetool_status()

        assert status == {
            "eu-north": {
                "2a05:d016:cf8:de00:e07d:5832:c5c0:36a0": {
                    "state": "UN",
                    "load": "774KB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "e2ed6943",
                    "rack": "1a",
                },
                "2a05:d016:cf8:de00:339e:d0d:9446:1980": {
                    "state": "UN",
                    "load": "1.04MB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "d67e8502",
                    "rack": "1a",
                },
            }
        }

    def test_can_get_nodetool_status_azure(self):
        resp = "Datacenter: eastus\n==================\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address   Load       Tokens       Owns    Host ID                               Rack\nUN  10.0.0.4  431 KB     256          ?       ed6af9a0-8c22-4813-ac9b-6fbeb462b687  \nUN  10.0.0.5  612 KB     256          ?       caa15869-cfb4-4229-85d7-0f4832986237  1\nUN  10.0.0.6  806 KB     256          ?       3046ded9-ce17-4a3a-ac44-a3ada6916972  \n"
        node = NodetoolDummyNode(resp=resp)
        db_cluster = DummyScyllaCluster([node])

        status = db_cluster.get_nodetool_status()

        assert status == {
            "eastus": {
                "10.0.0.4": {
                    "host_id": "ed6af9a0-8c22-4813-ac9b-6fbeb462b687",
                    "load": "431KB",
                    "owns": "?",
                    "rack": "",
                    "state": "UN",
                    "tokens": "256",
                },
                "10.0.0.5": {
                    "host_id": "caa15869-cfb4-4229-85d7-0f4832986237",
                    "load": "612KB",
                    "owns": "?",
                    "rack": "1",
                    "state": "UN",
                    "tokens": "256",
                },
                "10.0.0.6": {
                    "host_id": "3046ded9-ce17-4a3a-ac44-a3ada6916972",
                    "load": "806KB",
                    "owns": "?",
                    "rack": "",
                    "state": "UN",
                    "tokens": "256",
                },
            }
        }

    def test_can_get_nodetool_status_oci_hyphenated_rack(self):
        """OCI rack names contain hyphens (e.g., iad-ad-1). Verify they are parsed fully."""
        resp = "Datacenter: iad\n===============\nStatus=Up/Down\n|/ State=Normal/Leaving/Joining/Moving\n--  Address      Load       Tokens  Owns    Host ID                               Rack\nUN  10.0.3.109   77.79 GB   256     ?       6367305e-5b28-464c-8f0f-c18094822bbf  iad-ad-1\nUN  10.0.3.112   65.23 GB   256     ?       a1b2c3d4-e5f6-7890-abcd-ef1234567890  iad-ad-2\nUN  10.0.3.130   70.11 GB   256     ?       deadbeef-cafe-babe-dead-beefcafebabe  iad-ad-3"
        node = NodetoolDummyNode(resp=resp)
        db_cluster = DummyScyllaCluster([node])

        status = db_cluster.get_nodetool_status()

        assert status == {
            "iad": {
                "10.0.3.109": {
                    "state": "UN",
                    "load": "77.79GB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "6367305e-5b28-464c-8f0f-c18094822bbf",
                    "rack": "iad-ad-1",
                },
                "10.0.3.112": {
                    "state": "UN",
                    "load": "65.23GB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
                    "rack": "iad-ad-2",
                },
                "10.0.3.130": {
                    "state": "UN",
                    "load": "70.11GB",
                    "tokens": "256",
                    "owns": "?",
                    "host_id": "deadbeef-cafe-babe-dead-beefcafebabe",
                    "rack": "iad-ad-3",
                },
            }
        }


@pytest.mark.parametrize(
    "cat_results,expected_core_number",
    (
        ("1", 1),
        ("2", 1),
        ("9", 1),
        ("10", 1),
        ("11", 1),
        ("1-7", 7),
        ("2-7", 6),
        ("1-6", 6),
        ("2-6", 5),
        ("1-7,9", 8),
        ("1,9-15", 8),
        ("1-7,9-15", 14),
        ("2-7,10-15", 12),
        ("1-7,9-15,17-23", 21),
        ("1-7,9-15,17", 15),
        ("1-7,9,17-23", 15),
        ("1,9-15,17-23", 15),
        ("1,9,17", 3),
        ("1,9-15,17", 9),
        ("1-7,9,17", 9),
        ("1,9,17-23", 9),
        ("1-7,9-15,17-23,25-31", 28),
        ("1,9-15,17-23,25-31", 22),
        ("1-7,9,17-23,25-31", 22),
        ("1-7,9-15,23,25-31", 22),
        ("1-7,9-15,17-23,31", 22),
        ("1-7,15,17,25-31", 16),
        ("1,9-15,17-23,31", 16),
        ("1,15,17-23,31", 10),
        ("1,15,17,31", 4),
        ("1,9-15,17,25-31", 16),
        ("1-7,9,17-23,25", 16),
    ),
)
def test_base_node_cpuset(cat_results, expected_core_number, tmp_path):
    dummy_node = DummyNode(
        name="dummy_node",
        parent_cluster=None,
        base_logdir=str(tmp_path),
        ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
    )
    dummy_node.parent_cluster = DummyDbCluster([dummy_node])
    dummy_node.init()
    cat_results_obj = type("FakeGrepResults", (), {"stdout": f'#\n# some comment\nCPUSET="--cpuset {cat_results} "'})
    dummy_node.remoter = type(
        "FakeRemoter",
        (),
        {
            "run": (lambda *args, **kwargs: cat_results_obj),
        },
    )

    cpuset_value = dummy_node.cpuset

    assert isinstance(cpuset_value, int)
    assert cpuset_value == expected_core_number


@pytest.mark.parametrize(
    "cat_results",
    (
        "",
        "# one comment-line file",
        "# first comment line\n# second comment line",
        "# first comment line\n# second comment linei\n # third comment line",
        '# CPUSET="--cpuset 1-7,9-15,17-23,31\' "',
    ),
)
def test_base_node_cpuset_not_configured(cat_results, tmp_path):
    dummy_node = DummyNode(
        name="dummy_node",
        parent_cluster=None,
        base_logdir=str(tmp_path),
        ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
    )
    dummy_node.parent_cluster = DummyDbCluster([dummy_node])
    dummy_node.init()
    cat_results_obj = type("FakeCatResults", (), {"stdout": cat_results})
    dummy_node.remoter = type(
        "FakeRemoter",
        (),
        {
            "run": (lambda *args, **kwargs: cat_results_obj),
        },
    )
    assert dummy_node.cpuset == ""


class TestNodetool:
    def test_describering_parsing(self):
        """Test "nodetool describering" output parsing"""
        resp = "Schema Version:00703362-03ed-3b41-afcb-ed34c1d1586c TokenRange:\nTokenRange(start_token:-9193109213506951143, end_token:9202125676696964746, endpoints:[127.0.49.3], rpc_endpoints:[127.0.49.3], endpoint_details:[EndpointDetails(host:127.0.49.3, datacenter:datacenter1, rack:rack1)])\nTokenRange(start_token:9154793403047166459, end_token:9156354786201613199, endpoints:[127.0.49.3], rpc_endpoints:[127.0.49.3], endpoint_details:[EndpointDetails(host:127.0.49.3, datacenter:datacenter1, rack:rack1)])"
        node = NodetoolDummyNode(resp=resp)
        ranges = get_keyspace_partition_ranges(node=node, keyspace="")
        assert ranges == [
            {
                "start_token": -9193109213506951143,
                "details": [{"host": "127.0.49.3", "datacenter": "datacenter1", "rack": "rack1"}],
                "end_token": 9202125676696964746,
                "endpoints": "127.0.49.3",
                "rpc_endpoints": "127.0.49.3",
            },
            {
                "start_token": 9154793403047166459,
                "details": [{"host": "127.0.49.3", "datacenter": "datacenter1", "rack": "rack1"}],
                "end_token": 9156354786201613199,
                "endpoints": "127.0.49.3",
                "rpc_endpoints": "127.0.49.3",
            },
        ]

        min_token, max_token = keyspace_min_max_tokens(node=node, keyspace="")
        assert min_token == -9193109213506951143
        assert max_token == 9202125676696964746


def test_base_node_init_with_none_ssh_login_info():
    """Verify that node initialization does not crash when ssh_login_info is not defined."""
    node = LocalNode(
        name="test_local_node",
        parent_cluster=DummyDbCluster(nodes=[]),
    )

    node.init()

    assert isinstance(node.remoter, LocalCmdRunner), f"Expected LocalCmdRunner, got {type(node.remoter)}"


# backend modules whose `BaseNode` subclasses must be loaded into the class hierarchy
_BACKEND_MODULES = (
    "sdcm.cluster_aws",
    "sdcm.cluster_azure",
    "sdcm.cluster_baremetal",
    "sdcm.cluster_cloud",
    "sdcm.cluster_docker",
    "sdcm.cluster_gce",
    "sdcm.cluster_k8s",
    "sdcm.cluster_k8s.eks",
    "sdcm.cluster_k8s.gke",
    "sdcm.cluster_k8s.mini_k8s",
    "sdcm.cluster_oci",
    "sdcm.utils.docker_remote",
)


def _all_base_node_subclasses() -> list[type]:
    """Return all `BaseNode` subclasses from the `sdcm` package, excluding test fixtures."""
    for module_name in _BACKEND_MODULES:
        importlib.import_module(module_name)

    all_subclasses = set()
    stack = list(BaseNode.__subclasses__())
    while stack:
        cls = stack.pop()
        if cls not in all_subclasses:
            all_subclasses.add(cls)
            stack.extend(cls.__subclasses__())

    production = [cls for cls in all_subclasses if cls.__module__.startswith("sdcm.")]
    return sorted(production, key=lambda c: c.__name__)


# classes that use cloud-SDK clients in __init__ and need those patched out during construction
_INIT_CONSTRUCT_PATCHES: dict[str, tuple[str, ...]] = {
    "GCENode": ("sdcm.cluster_gce.GceLoggingClient",),
}

# `BaseNode.__init__` kwargs a subclass intentionally does NOT accept.
_NO_SSH = frozenset({"ssh_login_info"})
_NO_DC_RACK = frozenset({"dc_idx", "rack"})
_NARROWED_KWARGS: dict[str, frozenset[str]] = {
    "AWSNode": _NO_SSH,
    "AzureNode": _NO_SSH,
    "BasePodContainer": _NO_SSH,
    "CloudManagerNode": _NO_SSH,
    "CloudNode": _NO_SSH,
    "CloudVSNode": _NO_SSH,
    "GCENode": _NO_SSH,
    "LoaderPodContainer": _NO_SSH,
    "OciNode": _NO_SSH,
    "VectorStoreAWSNode": _NO_SSH,
    "DockerLoaderNode": _NO_DC_RACK,
    "DockerMonitoringNode": _NO_DC_RACK,
    "DockerNode": _NO_DC_RACK,
    "VectorStoreDockerNode": _NO_DC_RACK,
    "PhysicalMachineNode": _NO_DC_RACK | _NO_SSH,
    "RemoteDocker": _NO_DC_RACK | _NO_SSH | frozenset({"base_logdir", "node_prefix"}),
}


def _build_init_kwargs(cls: type) -> dict:
    """Build the minimal kwargs needed to construct `cls` for this test."""
    kwargs: dict[str, object] = {}
    constructor_params = inspect.signature(cls.__init__).parameters

    for name, param in constructor_params.items():
        if name == "self" or param.default is not inspect.Parameter.empty:
            continue
        if name == "cloud_instance_data":
            kwargs[name] = {}
            continue
        if name == "parent_cluster":
            parent_cluster = unittest.mock.MagicMock(name="parent_cluster")
            parent_cluster.params = {}
            kwargs[name] = parent_cluster
            continue
        kwargs[name] = unittest.mock.MagicMock(name=name)

    narrowed_kwargs = _NARROWED_KWARGS.get(cls.__name__, frozenset())
    for name, param in inspect.signature(BaseNode.__init__).parameters.items():
        if param.default is inspect.Parameter.empty or name in kwargs or name in narrowed_kwargs:
            continue
        kwargs[name] = param.default

    return kwargs


@pytest.mark.parametrize("cls", _all_base_node_subclasses(), ids=lambda cls: cls.__name__)
def test_base_node_subclass_constructs_with_forwarded_kwargs(cls, monkeypatch):
    """Verify each `BaseNode` subclass can be constructed polymorphically."""
    if "__init__" not in cls.__dict__:
        pytest.skip(f"{cls.__name__} inherits __init__ from a parent")

    for target in _INIT_CONSTRUCT_PATCHES.get(cls.__name__, ()):
        monkeypatch.setattr(target, unittest.mock.MagicMock())

    cls(**_build_init_kwargs(cls))


def _cluster_classes_overriding_create_node() -> list[type]:
    """Return all `BaseCluster` subclasses from the `sdcm` package that override `_create_node`."""
    for module_name in _BACKEND_MODULES:
        importlib.import_module(module_name)

    all_subclasses = set()
    stack = list(BaseCluster.__subclasses__())
    while stack:
        cls = stack.pop()
        if cls not in all_subclasses:
            all_subclasses.add(cls)
            stack.extend(cls.__subclasses__())

    production = [
        cls for cls in all_subclasses if cls.__module__.startswith("sdcm.") and "_create_node" in cls.__dict__
    ]
    return sorted(production, key=lambda c: c.__name__)


def _parent_create_node_kwargs(cls: type) -> dict | None:
    """Build kwargs from the closest ancestor's `_create_node` signature, or None if no ancestor defines it."""
    for ancestor in cls.__mro__[1:]:
        if "_create_node" not in ancestor.__dict__:
            continue

        signature = inspect.signature(ancestor._create_node)
        return {
            name: (
                param.default if param.default is not inspect.Parameter.empty else unittest.mock.MagicMock(name=name)
            )
            for name, param in signature.parameters.items()
            if name != "self"
        }
    return None


@pytest.mark.parametrize("cls", _cluster_classes_overriding_create_node(), ids=lambda cls: cls.__name__)
def test_cluster_create_node_accepts_parent_kwargs(cls):
    """Verify every `_create_node` override accepts the kwargs its parent's `add_nodes` forwards.

    Bypasses cluster `__init__` via `__new__` — Python validates kwargs at the call
    boundary before the body runs, so any TypeError about unexpected/missing/duplicate
    kwargs surfaces a signature mismatch. Other exceptions come from the body running
    against the bare cluster, which is unrelated to what we're checking.
    """
    kwargs = _parent_create_node_kwargs(cls)
    if kwargs is None:
        pytest.skip(f"{cls.__name__} has no ancestor with `_create_node`")

    try:
        cls._create_node(cls.__new__(cls), **kwargs)
    except TypeError as exc:
        if any(phrase in str(exc) for phrase in ("unexpected keyword argument", "got multiple values", "missing ")):
            raise
    except Exception:  # noqa: BLE001
        pass


def test_ip_address_ignores_empty_scylla_network_configuration():
    """Empty Scylla network config should fall back to the legacy private IP path."""
    node = unittest.mock.MagicMock()
    node.scylla_network_configuration = ScyllaNetworkConfiguration([], [])
    node.test_config = unittest.mock.MagicMock(IP_SSH_CONNECTIONS="private", INTRA_NODE_COMM_PUBLIC=False)
    assert BaseNode.ip_address.fget(node) == node.private_ip_address


def _network_config_with_broadcast_on_primary():
    """`scylla_addresses_on_different_interfaces.yaml`: broadcast_address stays on nic 0."""
    interfaces = [
        NetworkInterface(
            ipv4_public_address=None,
            ipv6_public_addresses=[],
            ipv4_private_addresses=["10.0.0.1"],
            ipv6_private_address="",
            dns_private_name="",
            dns_public_name="",
            device_index=index,
            device_name=name,
            mac_address=None,
            use_dns_names=False,
        )
        for index, name in enumerate(("ens4", "ens5"))
    ]
    return ScyllaNetworkConfiguration(
        network_interfaces=interfaces,
        scylla_network_config=[
            {"address": "listen_address", "ip_type": "ipv4", "public": False, "nic": 0, "use_dns": False},
            {"address": "rpc_address", "ip_type": "ipv4", "public": False, "nic": 1, "use_dns": False},
            {"address": "broadcast_rpc_address", "ip_type": "ipv4", "public": False, "nic": 1, "use_dns": False},
            {"address": "broadcast_address", "ip_type": "ipv4", "public": False, "nic": 0, "use_dns": False},
            {"address": "test_communication", "ip_type": "ipv4", "public": False, "nic": 0, "use_dns": False},
        ],
    )


def test_secondary_network_interface_is_never_the_one_used_for_ssh():
    """The network nemesis must never take down the interface carrying `test_communication`.

    Downing it would cut the SSH connection the nemesis needs to bring the interface back up.
    Following `broadcast_address` instead is not enough: it can sit on the very same interface.
    """
    node = unittest.mock.MagicMock()
    network_config = _network_config_with_broadcast_on_primary()
    node.scylla_network_configuration = network_config

    assert network_config.device == "ens4", "broadcast_address is on the interface used for SSH"
    assert BaseNode._secondary_network_interface_name(node) == "ens5"

    # SSH over the secondary interface: the primary one becomes the safe target
    for address_config in network_config.scylla_network_config:
        if address_config["address"] == "test_communication":
            address_config["nic"] = 1
    assert BaseNode._secondary_network_interface_name(node) == "ens4"

    node.scylla_network_configuration = None
    assert BaseNode._secondary_network_interface_name(node) == "eth1", "backends without network config use eth1"


def test_traffic_control_targets_the_secondary_interface():
    """Tc commands must shape nic 1, resolved the same way the interface nemesis resolves it."""
    node = unittest.mock.MagicMock()
    node.scylla_network_configuration = _network_config_with_broadcast_on_primary()
    node._secondary_network_interface_name = BaseNode._secondary_network_interface_name.__get__(node)

    with unittest.mock.patch("sdcm.cluster.LOCALRUNNER") as local_runner:
        local_runner.run.return_value.stdout = "tc qdisc del dev ens5 root"
        BaseNode.traffic_control(node)
    local_runner.run.assert_called_once_with("tcdel ens5 --tc-command", ignore_status=True)
    node.remoter.run.assert_any_call('sudo bash -cxe "tc qdisc del dev ens5 root"', ignore_status=True)

    with unittest.mock.patch("sdcm.cluster.LOCALRUNNER") as local_runner:
        local_runner.run.return_value.stdout = "tc qdisc add dev ens5 root netem loss 5%"
        BaseNode.traffic_control(node, "--loss 5%")
    local_runner.run.assert_called_once_with("tcset ens5 --loss 5% --tc-command")
    node.remoter.run.assert_any_call('sudo bash -cxe "tc qdisc add dev ens5 root netem loss 5%"')


def _node_for_str(instance_type="i4i.4xlarge", ip_ssh_connections="private"):
    """A node stub whose only working attributes are the ones `__str__` is allowed to touch."""
    node = unittest.mock.MagicMock()
    node.name = "longevity-db-node-1"
    node._instance_type = instance_type
    node.scylla_network_configuration = None
    node.test_config = unittest.mock.MagicMock(IP_SSH_CONNECTIONS=ip_ssh_connections)
    node._public_ip_address_cached = None
    node._private_ip_address_cached = "10.164.8.11"
    node._ipv6_ip_address_cached = None
    node._dc_info_str = unittest.mock.MagicMock(return_value="")
    # any access to these must fail the test: they perform cloud API calls and SSH commands
    for resolving_property in ("public_ip_address", "private_ip_address", "ipv6_ip_address"):
        setattr(
            type(node),
            resolving_property,
            unittest.mock.PropertyMock(side_effect=AssertionError(f"__str__ resolved {resolving_property}")),
        )
    return node


def test_str_does_not_resolve_ip_addresses():
    """`__str__` runs from log records, so it must never trigger cloud API calls or SSH commands.

    A node terminated by a nemesis stays reachable through `dead_nodes_list` and
    `nemesis.target_node`; resolving its addresses there blocks on the SSH connect timeout for
    minutes per log line and raises spurious errors (scylladb/scylla-cluster-tests#10217).
    """
    node = _node_for_str()

    assert BaseNode.__str__(node) == "Node longevity-db-node-1 [None | 10.164.8.11] (Type: i4i.4xlarge)"


def test_str_uses_cached_ipv6_address():
    node = _node_for_str(ip_ssh_connections="ipv6")
    node._ipv6_ip_address_cached = "2a05:d018::1"

    assert "| 2a05:d018::1]" in BaseNode.__str__(node)


def test_dc_info_str_does_not_run_nodetool():
    """`_dc_info_str` is only reachable from `__str__`, so it reads the cached values as well."""
    node = unittest.mock.MagicMock()
    params = SCTConfiguration()
    params["region_name"] = "eu-west-1 eu-west-2"
    node.parent_cluster.params = params
    node.parent_cluster.racks_count = 2
    node._datacenter_name = "eu-west-1"
    node._node_rack = "RACK1"
    for resolving_property in ("datacenter", "node_rack"):
        setattr(
            type(node),
            resolving_property,
            unittest.mock.PropertyMock(side_effect=AssertionError(f"_dc_info_str resolved {resolving_property}")),
        )

    assert BaseNode._dc_info_str(node) == " (dc name: eu-west-1, rack: RACK1)"


def test_public_ip_address_caches_a_missing_address():
    """`ip_ssh_connections: private` nodes have no public IP - that must be resolved only once.

    Using `None` as the "not resolved yet" marker made every access re-run the full instance
    state refresh: a cloud API call plus `ip -j link` over SSH.
    """
    node = unittest.mock.MagicMock()
    node._public_ip_address_cached = None
    node._public_ip_address_resolved = False
    node._get_public_ip_address.return_value = None

    for _ in range(3):
        assert BaseNode.public_ip_address.fget(node) is None

    node._get_public_ip_address.assert_called_once()


def test_destroy_drops_the_remoter():
    """A destroyed node must not keep a remoter around for later callers to connect with."""
    node = unittest.mock.MagicMock()
    node.destroyed = False
    remoter = node.remoter

    with unittest.mock.patch("sdcm.cluster.ContainerManager"):
        BaseNode.destroy(node)

    remoter.stop.assert_called_once()
    assert node.remoter is None
    assert node.destroyed is True


def test_get_tables_with_sstable_folder():
    node = unittest.mock.MagicMock()
    node.remoter.sudo.return_value.stdout = """
/var/lib/scylla/data/ks/t1-0123456789abcdef0123456789abcdef
/var/lib/scylla/data/alternator_my-tbl/my-tbl-0123456789abcdef0123456789abcdef
"""

    assert BaseNode.get_tables_with_sstable_folder(node) == {"ks.t1", "alternator_my-tbl.my-tbl"}
    node.remoter.sudo.assert_called_once()


def test_network_configuration_skips_a_destroyed_node():
    """`ip -j link` must not be attempted against a node whose instance is already gone."""
    node = unittest.mock.MagicMock()
    node.destroyed = True

    assert BaseNode.network_configuration.func(node) == {}

    node.remoter.run.assert_not_called()


def test_refresh_network_interfaces_info_keeps_the_cached_mapping():
    """The MAC to device mapping only goes stale when the remoter is replaced.

    Dropping it on every instance-state refresh re-runs `ip -j link` over SSH for each access
    (scylladb/scylla-cluster-tests#10217), and turns a single log line about an unreachable node
    into minutes of SSH connect timeouts.
    """
    node = unittest.mock.MagicMock()
    node.__dict__["network_configuration"] = {"42:01:0a:80:00:02": "ens4"}

    BaseNode.refresh_network_interfaces_info(node)

    assert node.__dict__["network_configuration"] == {"42:01:0a:80:00:02": "ens4"}

    BaseNode.invalidate_network_configuration_cache(node)

    assert "network_configuration" not in node.__dict__


def test_invalidate_ip_address_cache_allows_re_resolution():
    """After an instance restart the addresses must be resolved again, `None` result included."""
    node = unittest.mock.MagicMock()
    node._get_public_ip_address.side_effect = [None, "34.1.2.3"]
    node._public_ip_address_cached = None
    node._public_ip_address_resolved = False

    assert BaseNode.public_ip_address.fget(node) is None

    BaseNode.invalidate_ip_address_cache(node)

    assert BaseNode.public_ip_address.fget(node) == "34.1.2.3"


def test_vector_store_address_follows_the_re_created_container():
    """The Vector Store reconfiguration destroys the container and runs a new one."""
    parent_cluster = unittest.mock.MagicMock()
    parent_cluster.params = {"vector_store_port": 6080}
    vs_set = unittest.mock.MagicMock()

    with unittest.mock.patch("sdcm.cluster_docker.ContainerManager") as container_manager:
        container_manager.get_ip_address.return_value = "172.17.0.4"

        def run_container_with_a_new_address(*_):
            container_manager.get_ip_address.return_value = "172.17.0.2"

        container_manager.run_container.side_effect = run_container_with_a_new_address

        node = VectorStoreDockerNode(parent_cluster=parent_cluster)
        vs_set.nodes = [node]
        assert node.get_vector_store_api_client().base_url == "http://172.17.0.4:6080"

        VectorStoreSetDocker._reconfigure_vector_store_nodes(vs_set)

        assert node.private_ip_address == "172.17.0.2"
        assert node.vector_store_uri == "http://172.17.0.2:6080"
        assert node.get_vector_store_api_client().base_url == "http://172.17.0.2:6080"


MINICLOUD_BASE_SCYLLA_ARGS = "--blocked-reactor-notify-ms 25 --abort-on-seastar-bad-alloc"


def _append_minicloud_reserve(args, **params):
    """Run the append hook against a stand-in cluster: it only reads params and logs."""
    defaults = {
        "minicloud_endpoint_url": "http://localhost:5000",
        "minicloud_scylla_reserve_memory": "3G",
        "minicloud_lightweight_memory": "8GiB",
        "minicloud_lightweight_vcpus": 2,
    }
    cluster = SimpleNamespace(params={**defaults, **params}, log=unittest.mock.MagicMock())
    return BaseScyllaCluster._append_minicloud_reserve_memory(cluster, args)


def test_minicloud_reserve_memory_is_appended_to_the_test_s_own_args():
    assert _append_minicloud_reserve(MINICLOUD_BASE_SCYLLA_ARGS) == (
        f"{MINICLOUD_BASE_SCYLLA_ARGS} --reserve-memory 3072M"
    )


def test_minicloud_reserve_memory_not_appended_outside_minicloud():
    args = MINICLOUD_BASE_SCYLLA_ARGS
    assert _append_minicloud_reserve(args, minicloud_endpoint_url="") == args


@pytest.mark.parametrize(
    "existing", ["-m 4G", "--memory 4G", "--memory=4G", "--reserve-memory 1G", "--reserve-memory=1G"]
)
def test_minicloud_reserve_memory_defers_to_a_test_that_sized_scylla_itself(existing):
    args = f"{MINICLOUD_BASE_SCYLLA_ARGS} {existing}"
    assert _append_minicloud_reserve(args) == args


def _drop_minicloud_memory_lock(**params) -> unittest.mock.MagicMock:
    """Run the memory.conf hook against a stand-in cluster and return the node it touched."""
    cluster = SimpleNamespace(params={"minicloud_endpoint_url": "http://localhost:5000", **params})
    node = unittest.mock.MagicMock()
    BaseScyllaCluster._drop_minicloud_scylla_memory_lock(cluster, node)
    return node


def test_minicloud_without_guest_locking_drops_scylla_memory_lock():
    node = _drop_minicloud_memory_lock(minicloud_lock_guest_memory=False)
    node.remoter.sudo.assert_called_once_with(
        "sed -i 's/--lock-memory=1//' /etc/scylla.d/memory.conf", ignore_status=True
    )


@pytest.mark.parametrize(
    "params",
    [{"minicloud_lock_guest_memory": True}, {"minicloud_endpoint_url": "", "minicloud_lock_guest_memory": False}],
    ids=["guest-locking-on", "not-minicloud"],
)
def test_scylla_memory_lock_kept(params):
    assert not _drop_minicloud_memory_lock(**params).remoter.sudo.called


def test_minicloud_reserve_memory_is_not_confused_by_an_unrelated_memory_flag():
    args = f"{MINICLOUD_BASE_SCYLLA_ARGS} --max-memory-for-unlimited-query-soft-limit 1M"
    assert _append_minicloud_reserve(args) == f"{args} --reserve-memory 3072M"
<<<<<<< HEAD


def _install_minicloud_ca(monkeypatch, **params):
    """Run the real method against a stand-in node and return the commands it ran."""
    for var in ("AWS_ENDPOINT_URL", "GCE_ENDPOINT_URL", "SCT_MINICLOUD_ENDPOINT_URL"):
        monkeypatch.delenv(var, raising=False)
    commands = []
    node = SimpleNamespace(
        parent_cluster=SimpleNamespace(params=params),
        distro=SimpleNamespace(is_rhel_like=False),
        remoter=SimpleNamespace(sudo=commands.append),
    )
    BaseNode.install_minicloud_ca(node)
    return commands


def test_minicloud_ca_goes_into_the_system_trust_store(monkeypatch):
    assert _install_minicloud_ca(monkeypatch, minicloud_endpoint_url="http://localhost:5000") == [
        "curl -fsS -o /usr/local/share/ca-certificates/minicloud.crt http://169.254.169.254/minicloud/ca.pem",
        "update-ca-certificates",
    ]


def test_minicloud_ca_is_not_installed_off_minicloud(monkeypatch):
    assert _install_minicloud_ca(monkeypatch, minicloud_endpoint_url="") == []


# the ruleset the OCI images ship: SSH is accepted, everything else gets an ICMP host-prohibited
OCI_IMAGE_RULESET = """\
*filter
:INPUT ACCEPT [0:0]
:FORWARD ACCEPT [0:0]
:OUTPUT ACCEPT [0:0]
-A INPUT -m state --state RELATED,ESTABLISHED -j ACCEPT
-A INPUT -p tcp -m state --state NEW -m tcp --dport 22 -j ACCEPT
-A INPUT -j REJECT --reject-with icmp-host-prohibited
-A FORWARD -j REJECT --reject-with icmp-host-prohibited
COMMIT
"""


@pytest.fixture
def firewall_node():
    """Build a bare `BaseNode` whose remoter reports the given rules - real methods, no stubs.

    The rules are returned for whichever dump command is asked for; a command listed in
    `failing` fails instead, which is how a node with a broken or half-installed netfilter
    tooling behaves.
    """

    def _build(rules: str = "", debian: bool = True, failing: tuple = ()):
        node = BaseNode.__new__(BaseNode)
        node.name = "test-node"
        node.log = logging.getLogger("test-node")
        node.distro = unittest.mock.Mock(is_rhel_like=not debian, is_debian_like=debian)
        node.remoter = unittest.mock.Mock()

        def _sudo(command, **_):
            if any(failed in command for failed in failing):
                return unittest.mock.Mock(ok=False, return_code=1, stdout="", stderr="not permitted")
            dump = rules if any(tool in command for tool in ("iptables-save", "nft list")) else ""
            return unittest.mock.Mock(ok=True, return_code=0, stdout=dump, stderr="")

        node.remoter.sudo.side_effect = _sudo
        return node

    return _build


def test_disable_firewall_runs_the_script_cloud_init_runs(firewall_node):
    """Node setup and first boot take the firewall down the same way, from one definition.

    Spelling the policy out twice - a script for cloud-init, `remoter.sudo` calls here - is
    how the two drifted apart while both claimed to disable the firewall.
    """
    node = firewall_node()

    BaseNode.disable_firewall(node, verify=False)

    ran = " ".join(call.args[0] for call in node.remoter.sudo.call_args_list)
    for line in filter(None, (line.strip() for line in disable_firewall_script().splitlines())):
        assert line in ran, f"node setup does not run `{line}`"


def test_disable_firewall_verifies_the_firewall_is_actually_down(firewall_node):
    """Every command of `disable_firewall()` ignores its status, so the result must be verified.

    Which of them applies depends on the distro and on the image, and a firewall which silently
    stayed up is exactly the failure this is here to prevent.
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)

    with pytest.raises(FirewallNotDisabled, match="icmp-host-prohibited"):
        BaseNode.disable_firewall(node)

    BaseNode.disable_firewall(node, verify=False)


def test_verify_firewall_disabled_accepts_an_empty_ruleset(firewall_node):
    node = firewall_node(rules="*filter\n:INPUT ACCEPT [0:0]\n:FORWARD ACCEPT [0:0]\nCOMMIT\n")

    BaseNode.verify_firewall_disabled(node)


def test_verify_firewall_disabled_ignores_the_rules_docker_owns(firewall_node):
    """Docker's own DROP rules live in FORWARD and never make the node itself unreachable.

    Every loader runs docker, so treating them as a firewall would fail the setup of the node.
    """
    docker_rules = """\
*filter
:INPUT ACCEPT [0:0]
:FORWARD DROP [0:0]
-A FORWARD -j DOCKER-ISOLATION-STAGE-1
-A DOCKER-ISOLATION-STAGE-1 -i docker0 ! -o docker0 -j DOCKER-ISOLATION-STAGE-2
-A DOCKER-ISOLATION-STAGE-2 -o docker0 -j DROP
COMMIT
"""
    node = firewall_node(rules=docker_rules)

    BaseNode.verify_firewall_disabled(node)


def test_verify_firewall_disabled_reports_a_dropping_policy(firewall_node):
    node = firewall_node(rules="*filter\n:INPUT DROP [0:0]\nCOMMIT\n")

    with pytest.raises(FirewallNotDisabled, match="INPUT DROP"):
        BaseNode.verify_firewall_disabled(node)


CVE_2026_98432_TABLE_DUMP = """\
table inet cve_2026_98432 {
	chain input {
		type filter hook input priority -310; policy accept;
		ip protocol tcp ip hdrlength > 5 counter packets 0 bytes 0 drop
	}
}
"""


def nft_node(nft_ruleset: str) -> BaseNode:
    node = BaseNode.__new__(BaseNode)
    node.name, node.log = "test-node", logging.getLogger("test-node")
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout=nft_ruleset if "nft list" in command else "", stderr=""
    )
    return node


def test_verify_firewall_disabled_ignores_the_cve_2026_98432_mitigation():
    """Its rule drops only TCP with IP options: OCI node setup failed on it in the PR provision test."""
    BaseNode.verify_firewall_disabled(nft_node(CVE_2026_98432_TABLE_DUMP))


def test_verify_firewall_disabled_still_reports_a_table_after_the_mitigation():
    blocking_table = "table inet filter {\n  chain input { type filter hook input priority 0; policy drop; }\n}\n"

    with pytest.raises(FirewallNotDisabled, match="policy drop"):
        BaseNode.verify_firewall_disabled(nft_node(CVE_2026_98432_TABLE_DUMP + blocking_table))


def test_verify_firewall_disabled_still_reports_the_same_rule_in_another_table():
    with pytest.raises(FirewallNotDisabled, match="hdrlength"):
        BaseNode.verify_firewall_disabled(
            nft_node(CVE_2026_98432_TABLE_DUMP.replace("cve_2026_98432", "someone_elses"))
        )


def test_verify_firewall_disabled_reports_a_dropping_nftables_input_hook():
    """The iptables wrappers do not show the rules written natively through nft."""
    nft_ruleset = """\
table inet filter {
  chain input { type filter hook input priority 0; policy drop; }
}
"""
    node = BaseNode.__new__(BaseNode)
    node.name, node.log = "test-node", logging.getLogger("test-node")
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout=nft_ruleset if "nft list" in command else "", stderr=""
    )

    with pytest.raises(FirewallNotDisabled, match="policy drop"):
        BaseNode.verify_firewall_disabled(node)


@pytest.mark.parametrize("failing_tool", ["iptables-save", "ip6tables-save", "nft list ruleset"])
def test_verify_firewall_disabled_refuses_to_pass_on_an_unreadable_ruleset(firewall_node, failing_tool):
    """An installed tool which fails says nothing about the firewall - and must not read as 'none'.

    Passing here would let node setup continue with the node still rejecting all its traffic.
    """
    node = firewall_node(failing=(failing_tool,))

    with pytest.raises(FirewallNotDisabled, match="cannot tell whether the firewall is disabled"):
        BaseNode.verify_firewall_disabled(node)


def test_missing_netfilter_tooling_is_not_a_firewall(firewall_node):
    """A node with no ip6tables at all has no IPv6 rules to block anything with."""
    node = firewall_node()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout="", stderr=""
    )

    BaseNode.verify_firewall_disabled(node)


def test_cql_diagnostics_name_the_node_which_is_up_but_unreachable(firewall_node, events_function_scope):
    """`db_up()` returning False looks the same for a node which never started and for one

    which is up but unreachable - the second one is the failure that used to eat a full hour
    of `wait_db_up()` before anything was said about it (SCT-479).
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 10.0.3.66:9042 0.0.0.0:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "listens on the CQL port locally" in warnings
    assert "icmp-host-prohibited" in warnings, "the netfilter rules must be part of the report"

    published = [event for event in events_function_scope.published_events if event["severity"] == "WARNING"]
    assert published, "the condition must reach the event stream, not only the node log"
    assert "is not reachable from SCT" in published[0]["message"]


def test_no_cql_diagnostics_while_the_node_is_still_starting(firewall_node):
    """Not listening yet is the normal case of `wait_db_up()` - it must stay quiet."""
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 0.0.0.0:22 0.0.0.0:*")

    BaseNode.log_cql_unreachable_diagnostics(node)

    node.log.warning.assert_not_called()


def test_cql_diagnostics_tell_a_misbound_listener_from_an_unreachable_node(firewall_node, events_function_scope):
    """A listener on an address SCT does not connect to is a local bind problem.

    Reporting the firewall and the routing for it would send whoever reads the report down
    a path which has nothing to do with the failure.
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 127.0.0.1:9042 0.0.0.0:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "bound CQL to the wrong address" in warnings
    assert "icmp-host-prohibited" not in warnings, "the firewall is not the suspect here"

    published = [event for event in events_function_scope.published_events if event["severity"] == "WARNING"]
    assert published, "the condition must reach the event stream, not only the node log"
    assert "127.0.0.1" in published[0]["message"]


@pytest.mark.parametrize("wildcard", ["0.0.0.0", "*", "[::]"])
def test_a_wildcard_listener_serves_the_cql_address(firewall_node, wildcard, events_function_scope):
    """A listener on every address of the node is serving `cql_address` as well."""
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout=f"LISTEN 0 100 {wildcard}:9042 [::]:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "listens on the CQL port locally" in warnings


def test_verify_firewall_disabled_reports_a_reject_under_an_accepting_nft_policy():
    """A chain whose policy accepts still blocks everything a rule of its own rejects.

    Which is how ufw and firewalld write their rulesets, so the default policy alone does
    not say whether the traffic to the node gets through.
    """
    nft_ruleset = """\
table inet filter {
  chain input {
    type filter hook input priority 0; policy accept;
    tcp dport 22 accept
    reject with icmpx type port-unreachable
  }
  chain forward {
    type filter hook forward priority 0; policy accept;
    drop
  }
}
"""
    node = BaseNode.__new__(BaseNode)
    node.name, node.log = "test-node", logging.getLogger("test-node")
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout=nft_ruleset if "nft list" in command else "", stderr=""
    )

    with pytest.raises(FirewallNotDisabled) as blocked:
        BaseNode.verify_firewall_disabled(node)

    assert "reject with icmpx" in str(blocked.value)
    assert "drop" not in str(blocked.value).replace("dropped", ""), "the forward chain is not ours to judge"


def test_an_accepting_nft_input_chain_is_not_a_firewall(firewall_node):
    """The rules which let the traffic through must not read as blocking it."""
    nft_ruleset = """\
table inet filter {
  chain input {
    type filter hook input priority 0; policy accept;
    ct state established,related accept
  }
}
"""
    node = firewall_node(rules=nft_ruleset)

    BaseNode.verify_firewall_disabled(node)


def _node_waiting_for_db_up(firewall_node, db_up):
    node = firewall_node()
    node.stop_wait_db_up_event = threading.Event()
    node.verify_cql_address_resolvable = unittest.mock.Mock()
    node.db_up = unittest.mock.Mock(side_effect=db_up)
    node.log_cql_unreachable_diagnostics = unittest.mock.Mock()
    return node


def test_wait_db_up_diagnoses_the_node_it_gave_up_on(firewall_node):
    """The report is the point of the wait failing: it must come before the exception does."""
    node = _node_waiting_for_db_up(firewall_node, db_up=lambda: False)

    with unittest.mock.patch("sdcm.wait.time.sleep"), pytest.raises(WaitForTimeoutError):
        BaseNode.wait_db_up(node, timeout=0.1)

    node.log_cql_unreachable_diagnostics.assert_called_once()


def test_wait_db_up_says_nothing_about_a_node_which_came_up(firewall_node):
    """A node SCT waited for and got is not worth a word."""
    node = _node_waiting_for_db_up(firewall_node, db_up=[False, True])

    with unittest.mock.patch("sdcm.wait.time.sleep"):
        BaseNode.wait_db_up(node, timeout=60)

    node.log_cql_unreachable_diagnostics.assert_not_called()


def test_wait_db_up_says_nothing_about_a_wait_stopped_on_purpose(firewall_node):
    """`stop_wait_db_up_event` ends the wait by decision, the node is not the subject."""
    node = _node_waiting_for_db_up(firewall_node, db_up=lambda: False)
    node.stop_wait_db_up_event.set()

    with unittest.mock.patch("sdcm.wait.time.sleep"), pytest.raises(ExitByEventError):
        BaseNode.wait_db_up(node, timeout=60)

    node.log_cql_unreachable_diagnostics.assert_not_called()


@pytest.mark.parametrize(
    "cluster_backend,endpoint,expected",
    [
        (
            "aws",
            {"name": "s3.{region}.amazonaws.com", "port": 443, "https": True, "aws_region": "{region}"},
            {"name": "s3.eu-west-1.amazonaws.com", "port": 443, "https": True, "aws_region": "eu-west-1"},
        ),
        (
            "oci",
            {"name": "https://ns.compat.objectstorage.{region}.oci.customer-oci.com", "aws_region": "{region}"},
            {"name": "https://ns.compat.objectstorage.us-ashburn-1.oci.customer-oci.com", "aws_region": "us-ashburn-1"},
        ),
    ],
)
def test_proposed_scylla_yaml_object_storage_endpoint_region(tmp_path, cluster_backend, endpoint, expected):
    node = DummyNode(
        name="test_node",
        parent_cluster=None,
        base_logdir=str(tmp_path),
        ssh_login_info=dict(key_file="~/.ssh/scylla_test_id_ed25519"),
    )
    node.parent_cluster = DummyDbCluster(nodes=[node])
    node.parent_cluster.params["cluster_backend"] = cluster_backend
    node.parent_cluster.params["region_name"] = "eu-west-1 us-east-1"
    node.parent_cluster.params["oci_region_name"] = ["us-ashburn-1", "us-phoenix-1"]
    node.parent_cluster.params["append_scylla_yaml"] = {"object_storage_endpoints": [endpoint]}
    with unittest.mock.patch.object(
        BaseNode, "_proposed_scylla_yaml_properties", new_callable=unittest.mock.PropertyMock, return_value={}
    ):
        scylla_yaml = node.proposed_scylla_yaml

    assert scylla_yaml.object_storage_endpoints == [expected]


def test_get_ks_cf_with_most_sstables_counts_with_one_ssh_call():
    db_cluster = DummyScyllaCluster([])
    db_cluster.get_non_system_ks_cf_list = unittest.mock.MagicMock(
        return_value=["ks.t1", "ks.t2", 'ks."MixedCase"', "ks.empty"]
    )
    node = unittest.mock.MagicMock()
    node.remoter.sudo.return_value.stdout = """
/var/lib/scylla/data/ks/t1-1a2b/me-1-big-Data.db
/var/lib/scylla/data/ks/t2-3c4d/me-1-big-Data.db
/var/lib/scylla/data/ks/t2-3c4d/me-2-big-Data.db
/var/lib/scylla/data/ks/MixedCase-5e6f/me-1-big-Data.db
/var/lib/scylla/data/ks/MixedCase-5e6f/me-2-big-Data.db
/var/lib/scylla/data/ks/MixedCase-5e6f/me-3-big-Data.db
"""

    assert db_cluster.get_ks_cf_with_most_sstables(db_node=node) == 'ks."MixedCase"'
    node.remoter.sudo.assert_called_once()
    node.run_nodetool.assert_not_called()


def test_get_ks_cf_with_most_sstables_falls_back_to_default():
    db_cluster = DummyScyllaCluster([])
    db_cluster.get_non_system_ks_cf_list = unittest.mock.MagicMock(return_value=["ks.empty"])
    node = unittest.mock.MagicMock()
    node.remoter.sudo.return_value.stdout = ""

    assert db_cluster.get_ks_cf_with_most_sstables(db_node=node) == "keyspace1.standard1"


def _node_to_terminate(tmp_path, node_type, **kwargs):
    # No scylla_shards attribute: reading it would mean SSH to a node that may be dead
    return SimpleNamespace(
        name=f"{node_type}-node-1",
        node_type=node_type,
        logdir=str(tmp_path / f"{node_type}-node-1"),
        ip_address="10.4.0.201",
        public_ip_address="63.34.198.130",
        private_ip_address="10.4.0.201",
        running_nemesis=None,
        destroy=unittest.mock.Mock(),
        **kwargs,
    )


def _cluster_terminating(node, tmp_path):
    return SimpleNamespace(
        dead_nodes_ip_address_list=[],
        dead_nodes_list=[],
        nodes=[node],
        test_config=unittest.mock.Mock(),
        logdir=str(tmp_path),
        params={},
        log=logging.getLogger(__name__),
    )


def test_terminate_node_of_a_node_that_failed_init_collects_loader_logs_without_ssh(tmp_path, caplog):
    """SCT-1439: a loader that never got SSH lost its logs to `log_links[0]` and to SSH shard queries."""
    node = _node_to_terminate(tmp_path, "loader")
    cluster = _cluster_terminating(node, tmp_path)

    with unittest.mock.patch("sdcm.cluster.LoaderLogCollector") as collector:
        collector.return_value.collect_node_logs.return_value = []
        BaseCluster.terminate_node(cluster, node, scylla_shards=0)

    assert collector.call_args.kwargs["cluster_log_type"] == "loader-node-1"
    collector.return_value.collect_node_logs.assert_called_once_with(local_search_path=node.logdir)
    cluster.test_config.argus_client.return_value.submit_sct_logs.assert_not_called()
    assert "No logs were collected for node loader-node-1" in caplog.text
    assert cluster.dead_nodes_list[0].shards == 0
    assert cluster.nodes == []
    node.destroy.assert_called_once()


def test_terminate_node_of_a_db_node_reads_its_shards_and_submits_the_logs(tmp_path):
    node = _node_to_terminate(tmp_path, "db", scylla_shards=8)
    cluster = _cluster_terminating(node, tmp_path)

    with unittest.mock.patch("sdcm.cluster.ScyllaLogCollector") as collector:
        collector.return_value.collect_node_logs.return_value = ["https://s3/db-node-1.tar.zst"]
        BaseCluster.terminate_node(cluster, node)

    assert cluster.dead_nodes_list[0].shards == 8
    (log_link,) = cluster.test_config.argus_client.return_value.submit_sct_logs.call_args.args[0]
    assert log_link.log_link == "https://s3/db-node-1.tar.zst"


def test_save_console_output_writes_the_console_of_a_node_without_ssh(tmp_path):
    """The kernel panic checker starts after the SSH wait, so a node that never got SSH had no console log."""
    with unittest.mock.patch("sdcm.kernel_panic_checker.boto3.client") as ec2:
        ec2.return_value.get_console_output.return_value = {"Output": "cloud-init: no authorized_keys"}
        checker = AWSKernelPanicChecker(node_name="loader-node-1", instance_id="i-1", logdir=str(tmp_path))
        node = SimpleNamespace(
            kernel_panic_checker=None, _create_kernel_panic_checker=lambda: checker, log=logging.getLogger()
        )
        BaseNode.save_console_output(node)

    assert (tmp_path / "console_output.log").read_text() == "cloud-init: no authorized_keys"
    assert not checker.is_alive()


def test_save_console_output_leaves_a_running_checker_alone():
    running = unittest.mock.Mock()
    node = SimpleNamespace(kernel_panic_checker=running, _create_kernel_panic_checker=unittest.mock.Mock())

    BaseNode.save_console_output(node)

    running.stop.assert_not_called()
    node._create_kernel_panic_checker.assert_not_called()


def test_terminate_on_failure_saves_the_console_before_terminating():
    calls = unittest.mock.Mock()
    node = SimpleNamespace(
        name="loader-node-1",
        parent_cluster=calls.cluster,
        save_console_output=calls.save_console_output,
        log=logging.getLogger(__name__),
    )

    @terminate_on_failure
    def init(self):
        raise WaitForTimeoutError("Waiting for SSH to be up")

    with pytest.raises(WaitForTimeoutError):
        init(node)

    assert calls.mock_calls == [
        unittest.mock.call.save_console_output(),
        unittest.mock.call.cluster.terminate_node(node, scylla_shards=0),
    ]


def test_wait_ssh_up_timeout_says_why_ssh_is_down():
    remoter = SimpleNamespace(
        user="ubuntu", hostname="10.4.0.201", is_up=lambda: False, last_is_up_error=PermissionError("publickey")
    )
    node = SimpleNamespace(name="loader-node-1", remoter=remoter)

    with (
        unittest.mock.patch("sdcm.cluster.adaptive_timeout"),
        unittest.mock.patch("sdcm.cluster.wait.wait_for", side_effect=WaitForTimeoutError("timeout - 1500 seconds")),
        pytest.raises(
            WaitForTimeoutError, match=r"as ubuntu@10\.4\.0\.201, last SSH error: PermissionError\('publickey'\)"
        ),
    ):
        BaseNode.wait_ssh_up(node)


def test_wait_ssh_up_timeout_through_the_sct_agent_stays_a_timeout():
    """The agent remoter records no SSH error: the timeout must not turn into AttributeError."""
    node = SimpleNamespace(
        name="loader-node-1", remoter=AgentCmdRunner(hostname="10.4.0.201", api_key="key", port=16000, user="ubuntu")
    )

    with (
        unittest.mock.patch("sdcm.cluster.adaptive_timeout"),
        unittest.mock.patch("sdcm.cluster.wait.wait_for", side_effect=WaitForTimeoutError("timeout - 1500 seconds")),
        pytest.raises(WaitForTimeoutError, match=r"\(as ubuntu@10\.4\.0\.201\)$"),
    ):
        BaseNode.wait_ssh_up(node)


VECTOR_JOURNAL = "vector[4710]: ERROR vector::config::loading: Config file not found in path"
VECTOR_RESET = "systemctl reset-failed vector.service"
VECTOR_RESTART = "systemctl restart vector.service"


@pytest.fixture(name="vector_node")
def fixture_vector_node(monkeypatch):
    monkeypatch.setattr("sdcm.cluster.VECTOR_ACTIVE_TIMEOUT", 0.2)
    monkeypatch.setattr("sdcm.cluster.VECTOR_ACTIVE_CHECK_STEP", 0.05)
    monkeypatch.setattr("sdcm.cluster.VECTOR_SETTLE_TIME", 0)
    node = BaseNode.__new__(BaseNode)
    node.name = "node-1"
    node.log = unittest.mock.Mock()
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.return_value = SimpleNamespace(stdout=VECTOR_JOURNAL)
    return node


def vector_sudo_commands(node):
    return [call.args[0] for call in node.remoter.sudo.call_args_list]


def test_steady_vector_needs_two_readings_and_no_restart(vector_node):
    vector_node.remoter.run.return_value = SimpleNamespace(stdout="active\n")

    vector_node._ensure_vector_is_active()

    assert vector_node.remoter.run.call_count == 2
    vector_node.remoter.sudo.assert_not_called()


def test_vector_that_dies_after_its_start_is_restarted(vector_node):
    readings = iter(["active\n", "failed\n"] * 100)

    def run(*_, **__):
        if VECTOR_RESTART in vector_sudo_commands(vector_node):
            return SimpleNamespace(stdout="active\n")
        return SimpleNamespace(stdout=next(readings))

    vector_node.remoter.run.side_effect = run

    vector_node._ensure_vector_is_active()

    commands = vector_sudo_commands(vector_node)
    assert commands.count(VECTOR_RESET) == 1 and commands.count(VECTOR_RESTART) == 1
    assert commands.index(VECTOR_RESET) < commands.index(VECTOR_RESTART)


def test_node_setup_fails_when_vector_stays_down(vector_node):
    vector_node.remoter.run.return_value = SimpleNamespace(stdout="failed\n")

    with pytest.raises(NodeSetupFailed) as error:
        vector_node._ensure_vector_is_active()

    assert error.value.node is vector_node
    assert "could not confirm that vector.service is active" in error.value.error_msg
    assert VECTOR_JOURNAL in error.value.error_msg
    assert vector_sudo_commands(vector_node).count(VECTOR_RESTART) == 1


def test_ssh_drop_ends_in_node_setup_failed(vector_node):
    vector_node.remoter.run.side_effect = ConnectionError("ssh is down")
    vector_node.remoter.sudo.side_effect = ConnectionError("ssh is down")

    with pytest.raises(NodeSetupFailed) as error:
        vector_node._ensure_vector_is_active()

    assert "could not confirm that vector.service is active" in error.value.error_msg


def test_every_vector_command_has_a_timeout(vector_node):
    """A hung SSH or systemctl command must not block the node setup past the waits."""
    vector_node.remoter.run.return_value = SimpleNamespace(stdout="failed\n")

    with pytest.raises(NodeSetupFailed):
        vector_node._ensure_vector_is_active()

    calls = vector_node.remoter.run.call_args_list + vector_node.remoter.sudo.call_args_list
    assert calls and all(call.kwargs.get("timeout") for call in calls)


@pytest.mark.parametrize("logs_transport,checked", [("vector", True), ("syslog-ng", False)])
def test_base_node_checks_vector_only_for_the_vector_transport(logs_transport, checked):
    node = BaseNode.__new__(BaseNode)
    node.name = "node-1"
    node.journal_since = None
    node.parent_cluster = SimpleNamespace(params={"logs_transport": logs_transport}, ip_ssh_connections=None)
    node.test_config = unittest.mock.Mock(
        get_logging_service_host_port=unittest.mock.Mock(return_value=("127.0.0.1", 5003))
    )
    node.remoter = unittest.mock.Mock()

    with (
        unittest.mock.patch("sdcm.cluster.ConfigurationScriptBuilder"),
        unittest.mock.patch.object(BaseNode, "_ensure_vector_is_active") as ensure,
    ):
        node.configure_remote_logging()

    assert ensure.called is checked
||||||| parent of b6d7db472 (fix(oci): keep the guest firewall disabled across reboots)
=======


# the ruleset the OCI images ship: SSH is accepted, everything else gets an ICMP host-prohibited
OCI_IMAGE_RULESET = """\
*filter
:INPUT ACCEPT [0:0]
:FORWARD ACCEPT [0:0]
:OUTPUT ACCEPT [0:0]
-A INPUT -m state --state RELATED,ESTABLISHED -j ACCEPT
-A INPUT -p tcp -m state --state NEW -m tcp --dport 22 -j ACCEPT
-A INPUT -j REJECT --reject-with icmp-host-prohibited
-A FORWARD -j REJECT --reject-with icmp-host-prohibited
COMMIT
"""


@pytest.fixture
def firewall_node():
    """Build a bare `BaseNode` whose remoter reports the given rules - real methods, no stubs.

    The rules are returned for whichever dump command is asked for; a command listed in
    `failing` fails instead, which is how a node with a broken or half-installed netfilter
    tooling behaves.
    """

    def _build(rules: str = "", debian: bool = True, failing: tuple = ()):
        node = BaseNode.__new__(BaseNode)
        node.name = "test-node"
        node.log = logging.getLogger("test-node")
        node.distro = unittest.mock.Mock(is_rhel_like=not debian, is_debian_like=debian)
        node.remoter = unittest.mock.Mock()

        def _sudo(command, **_):
            if any(failed in command for failed in failing):
                return unittest.mock.Mock(ok=False, return_code=1, stdout="", stderr="not permitted")
            dump = rules if any(tool in command for tool in ("iptables-save", "nft list")) else ""
            return unittest.mock.Mock(ok=True, return_code=0, stdout=dump, stderr="")

        node.remoter.sudo.side_effect = _sudo
        return node

    return _build


def test_disable_firewall_runs_the_script_cloud_init_runs(firewall_node):
    """Node setup and first boot take the firewall down the same way, from one definition.

    Spelling the policy out twice - a script for cloud-init, `remoter.sudo` calls here - is
    how the two drifted apart while both claimed to disable the firewall.
    """
    node = firewall_node()

    BaseNode.disable_firewall(node, verify=False)

    ran = " ".join(call.args[0] for call in node.remoter.sudo.call_args_list)
    for line in filter(None, (line.strip() for line in disable_firewall_script().splitlines())):
        assert line in ran, f"node setup does not run `{line}`"


def test_disable_firewall_verifies_the_firewall_is_actually_down(firewall_node):
    """Every command of `disable_firewall()` ignores its status, so the result must be verified.

    Which of them applies depends on the distro and on the image, and a firewall which silently
    stayed up is exactly the failure this is here to prevent.
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)

    with pytest.raises(FirewallNotDisabled, match="icmp-host-prohibited"):
        BaseNode.disable_firewall(node)

    BaseNode.disable_firewall(node, verify=False)


def test_verify_firewall_disabled_accepts_an_empty_ruleset(firewall_node):
    node = firewall_node(rules="*filter\n:INPUT ACCEPT [0:0]\n:FORWARD ACCEPT [0:0]\nCOMMIT\n")

    BaseNode.verify_firewall_disabled(node)


def test_verify_firewall_disabled_ignores_the_rules_docker_owns(firewall_node):
    """Docker's own DROP rules live in FORWARD and never make the node itself unreachable.

    Every loader runs docker, so treating them as a firewall would fail the setup of the node.
    """
    docker_rules = """\
*filter
:INPUT ACCEPT [0:0]
:FORWARD DROP [0:0]
-A FORWARD -j DOCKER-ISOLATION-STAGE-1
-A DOCKER-ISOLATION-STAGE-1 -i docker0 ! -o docker0 -j DOCKER-ISOLATION-STAGE-2
-A DOCKER-ISOLATION-STAGE-2 -o docker0 -j DROP
COMMIT
"""
    node = firewall_node(rules=docker_rules)

    BaseNode.verify_firewall_disabled(node)


def test_verify_firewall_disabled_reports_a_dropping_policy(firewall_node):
    node = firewall_node(rules="*filter\n:INPUT DROP [0:0]\nCOMMIT\n")

    with pytest.raises(FirewallNotDisabled, match="INPUT DROP"):
        BaseNode.verify_firewall_disabled(node)


def test_verify_firewall_disabled_reports_a_dropping_nftables_input_hook():
    """The iptables wrappers do not show the rules written natively through nft."""
    nft_ruleset = """\
table inet filter {
  chain input { type filter hook input priority 0; policy drop; }
}
"""
    node = BaseNode.__new__(BaseNode)
    node.name, node.log = "test-node", logging.getLogger("test-node")
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout=nft_ruleset if "nft list" in command else "", stderr=""
    )

    with pytest.raises(FirewallNotDisabled, match="policy drop"):
        BaseNode.verify_firewall_disabled(node)


@pytest.mark.parametrize("failing_tool", ["iptables-save", "ip6tables-save", "nft list ruleset"])
def test_verify_firewall_disabled_refuses_to_pass_on_an_unreadable_ruleset(firewall_node, failing_tool):
    """An installed tool which fails says nothing about the firewall - and must not read as 'none'.

    Passing here would let node setup continue with the node still rejecting all its traffic.
    """
    node = firewall_node(failing=(failing_tool,))

    with pytest.raises(FirewallNotDisabled, match="cannot tell whether the firewall is disabled"):
        BaseNode.verify_firewall_disabled(node)


def test_missing_netfilter_tooling_is_not_a_firewall(firewall_node):
    """A node with no ip6tables at all has no IPv6 rules to block anything with."""
    node = firewall_node()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout="", stderr=""
    )

    BaseNode.verify_firewall_disabled(node)


def test_cql_diagnostics_name_the_node_which_is_up_but_unreachable(firewall_node, events_function_scope):
    """`db_up()` returning False looks the same for a node which never started and for one

    which is up but unreachable - the second one is the failure that used to eat a full hour
    of `wait_db_up()` before anything was said about it (SCT-479).
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 10.0.3.66:9042 0.0.0.0:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "listens on the CQL port locally" in warnings
    assert "icmp-host-prohibited" in warnings, "the netfilter rules must be part of the report"

    published = [event for event in events_function_scope.published_events if event["severity"] == "WARNING"]
    assert published, "the condition must reach the event stream, not only the node log"
    assert "is not reachable from SCT" in published[0]["message"]


def test_no_cql_diagnostics_while_the_node_is_still_starting(firewall_node):
    """Not listening yet is the normal case of `wait_db_up()` - it must stay quiet."""
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 0.0.0.0:22 0.0.0.0:*")

    BaseNode.log_cql_unreachable_diagnostics(node)

    node.log.warning.assert_not_called()


def test_cql_diagnostics_tell_a_misbound_listener_from_an_unreachable_node(firewall_node, events_function_scope):
    """A listener on an address SCT does not connect to is a local bind problem.

    Reporting the firewall and the routing for it would send whoever reads the report down
    a path which has nothing to do with the failure.
    """
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout="LISTEN 0 100 127.0.0.1:9042 0.0.0.0:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "bound CQL to the wrong address" in warnings
    assert "icmp-host-prohibited" not in warnings, "the firewall is not the suspect here"

    published = [event for event in events_function_scope.published_events if event["severity"] == "WARNING"]
    assert published, "the condition must reach the event stream, not only the node log"
    assert "127.0.0.1" in published[0]["message"]


@pytest.mark.parametrize("wildcard", ["0.0.0.0", "*", "[::]"])
def test_a_wildcard_listener_serves_the_cql_address(firewall_node, wildcard, events_function_scope):
    """A listener on every address of the node is serving `cql_address` as well."""
    node = firewall_node(rules=OCI_IMAGE_RULESET)
    node.log = unittest.mock.Mock()
    node.remoter.run.return_value = unittest.mock.Mock(ok=True, stdout=f"LISTEN 0 100 {wildcard}:9042 [::]:*")

    with unittest.mock.patch.object(BaseNode, "cql_address", "10.0.3.66"):
        BaseNode.log_cql_unreachable_diagnostics(node)

    warnings = " ".join(str(call.args) for call in node.log.warning.call_args_list)
    assert "listens on the CQL port locally" in warnings


def test_verify_firewall_disabled_reports_a_reject_under_an_accepting_nft_policy():
    """A chain whose policy accepts still blocks everything a rule of its own rejects.

    Which is how ufw and firewalld write their rulesets, so the default policy alone does
    not say whether the traffic to the node gets through.
    """
    nft_ruleset = """\
table inet filter {
  chain input {
    type filter hook input priority 0; policy accept;
    tcp dport 22 accept
    reject with icmpx type port-unreachable
  }
  chain forward {
    type filter hook forward priority 0; policy accept;
    drop
  }
}
"""
    node = BaseNode.__new__(BaseNode)
    node.name, node.log = "test-node", logging.getLogger("test-node")
    node.remoter = unittest.mock.Mock()
    node.remoter.sudo.side_effect = lambda command, **_: unittest.mock.Mock(
        ok=True, return_code=0, stdout=nft_ruleset if "nft list" in command else "", stderr=""
    )

    with pytest.raises(FirewallNotDisabled) as blocked:
        BaseNode.verify_firewall_disabled(node)

    assert "reject with icmpx" in str(blocked.value)
    assert "drop" not in str(blocked.value).replace("dropped", ""), "the forward chain is not ours to judge"


def test_an_accepting_nft_input_chain_is_not_a_firewall(firewall_node):
    """The rules which let the traffic through must not read as blocking it."""
    nft_ruleset = """\
table inet filter {
  chain input {
    type filter hook input priority 0; policy accept;
    ct state established,related accept
  }
}
"""
    node = firewall_node(rules=nft_ruleset)

    BaseNode.verify_firewall_disabled(node)


def _node_waiting_for_db_up(firewall_node, db_up):
    node = firewall_node()
    node.stop_wait_db_up_event = threading.Event()
    node.verify_cql_address_resolvable = unittest.mock.Mock()
    node.db_up = unittest.mock.Mock(side_effect=db_up)
    node.log_cql_unreachable_diagnostics = unittest.mock.Mock()
    return node


def test_wait_db_up_diagnoses_the_node_it_gave_up_on(firewall_node):
    """The report is the point of the wait failing: it must come before the exception does."""
    node = _node_waiting_for_db_up(firewall_node, db_up=lambda: False)

    with unittest.mock.patch("sdcm.wait.time.sleep"), pytest.raises(WaitForTimeoutError):
        BaseNode.wait_db_up(node, timeout=0.1)

    node.log_cql_unreachable_diagnostics.assert_called_once()


def test_wait_db_up_says_nothing_about_a_node_which_came_up(firewall_node):
    """A node SCT waited for and got is not worth a word."""
    node = _node_waiting_for_db_up(firewall_node, db_up=[False, True])

    with unittest.mock.patch("sdcm.wait.time.sleep"):
        BaseNode.wait_db_up(node, timeout=60)

    node.log_cql_unreachable_diagnostics.assert_not_called()


def test_wait_db_up_says_nothing_about_a_wait_stopped_on_purpose(firewall_node):
    """`stop_wait_db_up_event` ends the wait by decision, the node is not the subject."""
    node = _node_waiting_for_db_up(firewall_node, db_up=lambda: False)
    node.stop_wait_db_up_event.set()

    with unittest.mock.patch("sdcm.wait.time.sleep"), pytest.raises(ExitByEventError):
        BaseNode.wait_db_up(node, timeout=60)

    node.log_cql_unreachable_diagnostics.assert_not_called()
>>>>>>> b6d7db472 (fix(oci): keep the guest firewall disabled across reboots)
