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

import pytest

import sdcm.sct_events.setup as events_setup
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_events.database import DatabaseLogEvent
from sdcm.sct_events.group_common_events import ignore_audit_log_timeouts
from sdcm.sct_events.loaders import CassandraStressLogEvent
from sdcm.sct_events.setup import enable_default_filters
from sdcm.utils.context_managers import environment
from unit_tests.lib.real_events import RealEventsTest

AUDIT_UNAVAILABLE_LINE = (
    "2026-11-24T21:40:00.851 db-node-12  !ERR | scylla[7022]  [shard 1:sl:d] audit - Unexpected exception when "
    "writing login log with: node_ip [2a05:d01c:964:7d02:98ec:ba25:af49:b87a]:0 "
    "client_ip [2a05:d018:12e3:f000:6de7:6245:94a3:6344%0]:0 username cassandra error false "
    "exception Cannot achieve consistency level for cl ONE. Requires 1, alive 0"
)
AUDIT_TIMEOUT_LINE = (
    "2026-11-25T05:03:05.048 db-node-17  !ERR | scylla[7115]  [shard 2:sl:d] audit - Unexpected exception when "
    "writing login log with: node_ip [2a05:d01c:964:7d02:7895:360d:7f15:b9c6]:0 "
    "client_ip [2a05:d018:12e3:f000:ffb:b4a2:5b4f:d038%0]:0 username cassandra error false "
    "exception Operation timed out for audit.audit_log - received only 0 responses from 1 CL=ONE."
)


class TestSctEventsIntegration(RealEventsTest):
    """Default event filters on the docker backend, checked against real event log files."""

    @pytest.mark.integration
    def test_default_filters(self, monkeypatch):
        """Default filters drop rate-limited backtraces and downgrade benign DB, c-s and raft errors below ERROR."""
        monkeypatch.setattr(events_setup, "SkipPerIssues", lambda *args, **kwargs: True)

        with environment(SCT_CLUSTER_BACKEND="docker"), self.wait_for_published_events(self.get_events_logger()):
            enable_default_filters(SCTConfiguration())

        with self.wait_for_n_events(self.get_events_logger(), count=9):
            DatabaseLogEvent.BACKTRACE().add_info(
                node="A",
                line_number=22,
                line="Jul 01 03:37:31 ip-10-0-127-151.eu-west-1.compute.internal"
                " scylla[6026]:Rate-limit: supressed 4294967292 backtraces on shard 5",
            ).publish()
            DatabaseLogEvent.BACKTRACE().add_info(
                node="A", line_number=22, line="other back trace that shouldn't be filtered"
            ).publish()

            DatabaseLogEvent.DATABASE_ERROR().add_info(
                node="A",
                line_number=22,
                line="ERROR 2023-12-18 12:45:25,673 [shard 5] view - Error applying view update to 172.20.196.153 "
                "(view: keyspace1.standard1_c4_nemesis_index, base token: 3003228260188484921, view token: "
                "-268424650415671818): data_dictionary::no_such_column_family (Can't find a column family with "
                "UUID 277dc241-9da2-11ee-a7ab-9c797a34c82c)",
            ).publish()

            CassandraStressLogEvent.ConsistencyError().add_info(
                node="A",
                line_number=22,
                line="ERROR 18:04:32,556 Authentication error on host rolling-upgrade--ubuntu-focal-db-node-24508405-0-3"
                ".c.sct-project-1.internal/10.142.1.155:9042: Cannot achieve consistency level for cl ONE. Requires 1, alive 0",
            ).publish()

            DatabaseLogEvent.RUNTIME_ERROR().add_info(
                node="A",
                line_number=22,
                line="ERROR 2023-12-18 12:45:25,673 [shard 0: gms] raft_topology - topology change coordinator fiber got error std::runtime_error "
                "(raft topology: exec_global_command(barrier) failed with seastar::rpc::closed_error (connection is closed))",
            ).publish()

            DatabaseLogEvent.RUNTIME_ERROR().add_info(
                node="A",
                line_number=23,
                line="2026-09-26T00:01:22.660 node-1  !ERR | scylla[7700]  [shard  0: gms] raft_topology - topology change "
                "coordinator fiber got error std::runtime_error: raft topology: exec_global_command(barrier_and_drain) "
                "failed with seastar::rpc::closed_error: got error from node fde4bc0b-f432-4f73-90a4-c3b16283dd7f/10.1.3.114: "
                "connection is closed",
            ).publish()

            DatabaseLogEvent.DATABASE_ERROR().add_info(
                node="A",
                line_number=22,
                line="ERROR 2023-12-18 12:45:25,673 [shard 0:stre] audit - Unexpected exception when writing login log: "
                "std::runtime_error (exception exceptions::unavailable_exception (Cannot achieve consistency level for cl ONE. Requires 1, alive 0))",
            ).publish()

            DatabaseLogEvent.DATABASE_ERROR().add_info(node="A", line_number=22, line=AUDIT_UNAVAILABLE_LINE).publish()
            DatabaseLogEvent.DATABASE_ERROR().add_info(node="A", line_number=23, line=AUDIT_TIMEOUT_LINE).publish()

        log_content = self.get_event_log_file("events.log")

        assert "other back trace" in log_content
        assert "supressed" not in log_content

        warnings_log_content = self.get_event_log_file("warning.log")
        assert "data_dictionary::no_such_column_family" in warnings_log_content
        assert "Authentication error" in warnings_log_content
        assert "exceptions::unavailable_exception" in warnings_log_content
        assert AUDIT_UNAVAILABLE_LINE in warnings_log_content

        error_log_content = self.get_event_log_file("error.log")
        assert "data_dictionary::no_such_column_family" not in error_log_content
        assert "Authentication error" not in error_log_content
        assert "exceptions::unavailable_exception" not in error_log_content
        assert AUDIT_UNAVAILABLE_LINE not in error_log_content
        # only ignored while a disruptive nemesis runs, see ignore_audit_log_timeouts
        assert AUDIT_TIMEOUT_LINE in error_log_content
        assert "topology change coordinator fiber got error" not in error_log_content

    @pytest.mark.integration
    def test_default_filters_non_gce_backend_keeps_bind_race_as_error(self, monkeypatch):
        """The GCE-specific first-boot bind-race filter must not apply on other backends."""
        monkeypatch.setattr(events_setup, "SkipPerIssues", lambda *args, **kwargs: True)

        with environment(SCT_CLUSTER_BACKEND="docker"), self.wait_for_published_events(self.get_events_logger()):
            enable_default_filters(SCTConfiguration())

        with self.wait_for_n_events(self.get_events_logger(), count=1):
            DatabaseLogEvent.DATABASE_ERROR().add_info(
                node="A",
                line_number=22,
                line="2026-06-27T03:17:49.539Z some-non-gce-node !ERR | scylla[1669] "
                "[shard 0:strm] init - Could not start Prometheus API server on 10.128.0.47:9180: "
                "std::system_error (error system:99, posix_listen failed for address 10.128.0.47:9180: "
                "Cannot assign requested address)",
            ).publish()

        error_log_content = self.get_event_log_file("error.log")
        assert "Could not start Prometheus API server" in error_log_content


class TestSctEventsGceBindRaceFilter(RealEventsTest):
    """Isolated in its own class on purpose.

    `enable_default_filters()` publishes its filters into the `EventsDevice`, which keeps them
    registered for the whole lifetime of the (class-scoped) device, and the event log files are
    likewise shared by every test of a class.  Enabling the "gce" filters next to the tests that
    assert the very same lines stay an ERROR on other backends would therefore make both the
    filtering and the log assertions depend on the order pytest happens to run them in.
    """

    @pytest.mark.integration
    def test_default_filters_gce_first_boot_bind_race(self, monkeypatch):
        """SCT-545/SCT-411: on the GCE backend, first-boot posix_listen EADDRNOTAVAIL races should
        be downgraded to WARNING, so they don't fail otherwise-passing runs.
        """
        monkeypatch.setattr(events_setup, "SkipPerIssues", lambda *args, **kwargs: True)

        with environment(SCT_CLUSTER_BACKEND="gce"), self.wait_for_published_events(self.get_events_logger()):
            enable_default_filters(SCTConfiguration())

        with self.wait_for_n_events(self.get_events_logger(), count=2):
            DatabaseLogEvent.DATABASE_ERROR().add_info(
                node="A",
                line_number=22,
                line="2026-06-27T03:17:49.539Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
                "[shard 0:strm] init - Could not start Prometheus API server on 10.128.0.47:9180: "
                "std::system_error (error system:99, posix_listen failed for address 10.128.0.47:9180: "
                "Cannot assign requested address)",
            ).publish()

            DatabaseLogEvent.DATABASE_ERROR().add_info(
                node="A",
                line_number=23,
                line="2026-06-27T03:17:49.546Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
                "[shard 0:main] init - Startup failed: std::system_error (error system:99, posix_listen failed "
                "for address 10.128.0.47:9180: Cannot assign requested address)",
            ).publish()

        warnings_log_content = self.get_event_log_file("warning.log")
        assert "Could not start Prometheus API server" in warnings_log_content
        assert "init - Startup failed" in warnings_log_content

        error_log_content = self.get_event_log_file("error.log")
        assert "Could not start Prometheus API server" not in error_log_content
        assert "init - Startup failed" not in error_log_content


class TestIgnoreAuditLogTimeouts(RealEventsTest):
    """Own class: event log files are shared within a RealEventsTest class."""

    @pytest.mark.integration
    def test_ignore_audit_log_timeouts(self):
        """Test ignore_audit_log_timeouts downgrades an audit log timeout to WARNING."""
        with self.wait_for_n_events(self.get_events_logger(), count=1), ignore_audit_log_timeouts():
            DatabaseLogEvent.DATABASE_ERROR().add_info(node="A", line_number=22, line=AUDIT_TIMEOUT_LINE).publish()

        assert AUDIT_TIMEOUT_LINE in self.get_event_log_file("warning.log")
        assert AUDIT_TIMEOUT_LINE not in self.get_event_log_file("error.log")
