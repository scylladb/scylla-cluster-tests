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

import contextlib
import re
import pickle
import unittest.mock

import pytest

import upgrade_test
from sdcm.sct_events import Severity
from sdcm.sct_events.filters import DbEventsFilter, EventsFilter, EventsSeverityChangerFilter
from sdcm.sct_events.database import DatabaseLogEvent
from sdcm.sct_events.group_common_events import (
    ignore_aborted_snapshot_upload_storage_io_errors,
    ignore_drop_table_during_repair_errors,
    ignore_raft_applier_gate_closed_errors,
    ignore_raft_topology_cmd_failing,
    ignore_take_snapshot_failing,
    oversized_allocation_filter,
)
<<<<<<< HEAD:unit_tests/unit/test_sct_events_filters.py
||||||| parent of bf79557c0 (fix(sct-events): downgrade commitlog list_descriptors OVERSIZED_ALLOCATION to WARNING):unit_tests/unit/events/test_filters.py
from sdcm.tester import ClusterTester

WAIT_FOR_REPLY_SYMBOL = "seastar::rpc::client::wait_for_reply"
# Decoded backtrace of a real SCYLLADB-3114 event (rolling-upgrade-oci-image-test #5), trimmed: the symbol the
# filters look for sits many lines below the first line of the event.
ACK2_OVERSIZED_ALLOCATION_BACKTRACE = """\
[Backtrace #0]
void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(seastar::current_backtrace_tasklocal()::$_0&&, bool) at ./build/release/seastar/./seastar/include/seastar/util/backtrace.hh:85
seastar::memory::cpu_pages::warn_large_allocation(unsigned long) at ./build/release/seastar/./seastar/src/core/memory.cc:865
(inlined by) __libc_malloc at ./build/release/seastar/./seastar/src/core/memory.cc:2282
?? at ??:0
fmt::v11::detail::vformat_to(fmt::v11::detail::buffer<char>&, fmt::v11::basic_string_view<char>, fmt::v11::basic_format_args<fmt::v11::context>, fmt::v11::detail::locale_ref) at ??:0
(inlined by) fmt::v11::formatter<gms::endpoint_state, char, void>::format(gms::endpoint_state const&, fmt::v11::context&) const at ./gms/endpoint_state.cc:110
(inlined by) fmt::v11::formatter<gms::gossip_digest_ack2, char, void>::format(gms::gossip_digest_ack2 const&, fmt::v11::context&) const at ./gms/gossip_digest_ack2.cc:18
std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char>> fmt::v11::format<gms::gossip_digest_ack2&>(fmt::v11::fstring<gms::gossip_digest_ack2&>::t, gms::gossip_digest_ack2&) at /usr/include/fmt/format.h:4200
(inlined by) gms::gossiper::do_send_ack2_msg(utils::tagged_uuid<locator::host_id_tag>, utils::chunked_vector<gms::gossip_digest, 131072ul>) at ./gms/gossiper.cc:389
gms::gossiper::handle_ack_msg(utils::tagged_uuid<locator::host_id_tag>, gms::gossip_digest_ack) at ./gms/gossiper.cc:334
"""
GCE_PROMETHEUS_BIND_LINE = (
    "2026-06-27T03:17:49.539Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
    "[shard 0:strm] init - Could not start Prometheus API server on 10.128.0.47:9180: "
    "std::system_error (error system:99, posix_listen failed for address 10.128.0.47:9180: "
    "Cannot assign requested address)"
)
GCE_STARTUP_BIND_LINE = (
    "2026-06-27T03:17:49.546Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
    "[shard 0:main] init - Startup failed: std::system_error (error system:99, posix_listen "
    "failed for address 10.128.0.47:9180: Cannot assign requested address)"
)
UNRELATED_STARTUP_FAILED_LINE = (
    "!ERR | scylla[1] [shard 0:main] init - Startup failed: std::runtime_error (config file not found)"
)


def make_oversized_allocation_event(node: str, backtrace: str) -> DatabaseLogEvent:
    """Build an event like the real one: the raw log line has only addresses, the decoder fills `backtrace`."""
    event = DatabaseLogEvent.OVERSIZED_ALLOCATION().add_info(
        node=node,
        line_number=1,
        line=f"2026-06-27T03:17:49.539Z {node} !WARNING | scylla[1669] [shard 0:strm] seastar_memory - "
        "oversized allocation: 1048576 bytes. This is non-fatal, but could lead to latency and/or fragmentation "
        "issues. Please report: at 0x5f1a2b3 0x5f1a7c4 0x5f1ad05 0x5f1b296",
    )
    event.backtrace = backtrace
    return event


def make_rpc_oversized_allocation_event(node: str, symbol: str = WAIT_FOR_REPLY_SYMBOL) -> DatabaseLogEvent:
    """Build an oversized allocation event whose decoded backtrace has `symbol` as the RPC call site."""
    return make_oversized_allocation_event(
        node,
        "void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(...)\n"
        f"{symbol}(seastar::rpc::wait_type, std::chrono::time_point<seastar::lowres_clock>)",
    )


def is_downgraded(events_filter: EventsSeverityChangerFilter, event: DatabaseLogEvent) -> bool:
    """A severity changer never drops the event, it only lowers its severity when it matches."""
    assert event.severity == Severity.ERROR
    assert not events_filter.eval_filter(event)
    return event.severity == Severity.WARNING


def published_filters(publishing_call) -> list:
    """Run `publishing_call` with publishing mocked out and return the filters it published."""
    published = []
    with unittest.mock.patch.object(BaseFilter, "publish", autospec=True, side_effect=published.append):
        publishing_call()
    # `publish` is mocked, so the filters are still flagged ready-to-publish: without this their
    # `__del__` logs "[SCT internal warning] ... has not been published" into whichever test
    # happens to garbage-collect them on the same worker
    for events_filter in published:
        events_filter.dont_publish()
    return published


def make_other_type_event() -> DatabaseLogEvent:
    """Build a BAD_ALLOC event quoting OVERSIZED_ALLOCATION with the ACK2 backtrace.

    `event_class` matches every `DatabaseLogEvent` subtype: only the regex tells the types apart,
    even when another event quotes the type name in its own text.
    """
    event = DatabaseLogEvent.BAD_ALLOC().add_info(
        node="node-2", line_number=1, line="bad_alloc, see type=OVERSIZED_ALLOCATION"
    )
    event.backtrace = ACK2_OVERSIZED_ALLOCATION_BACKTRACE
    return event


def default_filters_for_backend(cluster_backend: str) -> list:
    """Return the filters `enable_default_filters()` publishes for `cluster_backend`."""
    with unittest.mock.patch.object(events_setup, "SkipPerIssues", return_value=False):
        return published_filters(lambda: events_setup.enable_default_filters({"cluster_backend": cluster_backend}))
=======
from sdcm.tester import ClusterTester

WAIT_FOR_REPLY_SYMBOL = "seastar::rpc::client::wait_for_reply"
# Decoded backtrace of a real SCYLLADB-3114 event (rolling-upgrade-oci-image-test #5), trimmed: the symbol the
# filters look for sits many lines below the first line of the event.
ACK2_OVERSIZED_ALLOCATION_BACKTRACE = """\
[Backtrace #0]
void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(seastar::current_backtrace_tasklocal()::$_0&&, bool) at ./build/release/seastar/./seastar/include/seastar/util/backtrace.hh:85
seastar::memory::cpu_pages::warn_large_allocation(unsigned long) at ./build/release/seastar/./seastar/src/core/memory.cc:865
(inlined by) __libc_malloc at ./build/release/seastar/./seastar/src/core/memory.cc:2282
?? at ??:0
fmt::v11::detail::vformat_to(fmt::v11::detail::buffer<char>&, fmt::v11::basic_string_view<char>, fmt::v11::basic_format_args<fmt::v11::context>, fmt::v11::detail::locale_ref) at ??:0
(inlined by) fmt::v11::formatter<gms::endpoint_state, char, void>::format(gms::endpoint_state const&, fmt::v11::context&) const at ./gms/endpoint_state.cc:110
(inlined by) fmt::v11::formatter<gms::gossip_digest_ack2, char, void>::format(gms::gossip_digest_ack2 const&, fmt::v11::context&) const at ./gms/gossip_digest_ack2.cc:18
std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char>> fmt::v11::format<gms::gossip_digest_ack2&>(fmt::v11::fstring<gms::gossip_digest_ack2&>::t, gms::gossip_digest_ack2&) at /usr/include/fmt/format.h:4200
(inlined by) gms::gossiper::do_send_ack2_msg(utils::tagged_uuid<locator::host_id_tag>, utils::chunked_vector<gms::gossip_digest, 131072ul>) at ./gms/gossiper.cc:389
gms::gossiper::handle_ack_msg(utils::tagged_uuid<locator::host_id_tag>, gms::gossip_digest_ack) at ./gms/gossiper.cc:334
"""
# Decoded backtrace of the real event of Argus run ba3f9284-3735-4b02-9f95-a9a46591d390 (SCYLLADB-2713), trimmed.
LIST_DESCRIPTORS_OVERSIZED_ALLOCATION_BACKTRACE = """\
[Backtrace #0]
seastar::current_tasktrace() at ././seastar/src/util/backtrace.cc:127
seastar::memory::cpu_pages::warn_large_allocation(unsigned long) at ././seastar/src/core/memory.cc:932
 (inlined by) operator new(unsigned long) at ././seastar/src/core/memory.cc:2549
std::__new_allocator<db::commitlog::descriptor>::allocate(unsigned long, void const*) at /usr/lib/gcc/aarch64-redhat-linux/16/../../../../include/c++/16/bits/new_allocator.h:162
 (inlined by) db::commitlog::segment_manager::list_descriptors(seastar::basic_sstring<char, unsigned int, 15u, true>) const::$_0::operator()(seastar::directory_entry) const (.llvm.15996759095962662755) at ./db/commitlog/commitlog.cc:2063
std::function<seastar::future<void> (seastar::directory_entry)>::operator()(seastar::directory_entry) const at /usr/lib/gcc/aarch64-redhat-linux/16/../../../../include/c++/16/bits/std_function.h:581
"""
GCE_PROMETHEUS_BIND_LINE = (
    "2026-06-27T03:17:49.539Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
    "[shard 0:strm] init - Could not start Prometheus API server on 10.128.0.47:9180: "
    "std::system_error (error system:99, posix_listen failed for address 10.128.0.47:9180: "
    "Cannot assign requested address)"
)
GCE_STARTUP_BIND_LINE = (
    "2026-06-27T03:17:49.546Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
    "[shard 0:main] init - Startup failed: std::system_error (error system:99, posix_listen "
    "failed for address 10.128.0.47:9180: Cannot assign requested address)"
)
UNRELATED_STARTUP_FAILED_LINE = (
    "!ERR | scylla[1] [shard 0:main] init - Startup failed: std::runtime_error (config file not found)"
)


def make_oversized_allocation_event(node: str, backtrace: str) -> DatabaseLogEvent:
    """Build an event like the real one: the raw log line has only addresses, the decoder fills `backtrace`."""
    event = DatabaseLogEvent.OVERSIZED_ALLOCATION().add_info(
        node=node,
        line_number=1,
        line=f"2026-06-27T03:17:49.539Z {node} !WARNING | scylla[1669] [shard 0:strm] seastar_memory - "
        "oversized allocation: 1048576 bytes. This is non-fatal, but could lead to latency and/or fragmentation "
        "issues. Please report: at 0x5f1a2b3 0x5f1a7c4 0x5f1ad05 0x5f1b296",
    )
    event.backtrace = backtrace
    return event


def make_rpc_oversized_allocation_event(node: str, symbol: str = WAIT_FOR_REPLY_SYMBOL) -> DatabaseLogEvent:
    """Build an oversized allocation event whose decoded backtrace has `symbol` as the RPC call site."""
    return make_oversized_allocation_event(
        node,
        "void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(...)\n"
        f"{symbol}(seastar::rpc::wait_type, std::chrono::time_point<seastar::lowres_clock>)",
    )


def is_downgraded(events_filter: EventsSeverityChangerFilter, event: DatabaseLogEvent) -> bool:
    """A severity changer never drops the event, it only lowers its severity when it matches."""
    assert event.severity == Severity.ERROR
    assert not events_filter.eval_filter(event)
    return event.severity == Severity.WARNING


def published_filters(publishing_call) -> list:
    """Run `publishing_call` with publishing mocked out and return the filters it published."""
    published = []
    with unittest.mock.patch.object(BaseFilter, "publish", autospec=True, side_effect=published.append):
        publishing_call()
    # `publish` is mocked, so the filters are still flagged ready-to-publish: without this their
    # `__del__` logs "[SCT internal warning] ... has not been published" into whichever test
    # happens to garbage-collect them on the same worker
    for events_filter in published:
        events_filter.dont_publish()
    return published


def make_other_type_event() -> DatabaseLogEvent:
    """Build a BAD_ALLOC event quoting OVERSIZED_ALLOCATION with the ACK2 backtrace.

    `event_class` matches every `DatabaseLogEvent` subtype: only the regex tells the types apart,
    even when another event quotes the type name in its own text.
    """
    event = DatabaseLogEvent.BAD_ALLOC().add_info(
        node="node-2", line_number=1, line="bad_alloc, see type=OVERSIZED_ALLOCATION"
    )
    event.backtrace = ACK2_OVERSIZED_ALLOCATION_BACKTRACE
    return event


def default_filters_for_backend(cluster_backend: str, issues_open: bool = False) -> list:
    """Return the filters `enable_default_filters()` publishes for `cluster_backend`.

    `issues_open` is the answer of every `SkipPerIssues` check.
    """
    with unittest.mock.patch.object(events_setup, "SkipPerIssues", return_value=issues_open):
        return published_filters(lambda: events_setup.enable_default_filters({"cluster_backend": cluster_backend}))
>>>>>>> bf79557c0 (fix(sct-events): downgrade commitlog list_descriptors OVERSIZED_ALLOCATION to WARNING):unit_tests/unit/events/test_filters.py


def test_db_events_filter_just_type():
    db_events_filter = DbEventsFilter(db_event=DatabaseLogEvent.REACTOR_STALLED)
    assert db_events_filter == pickle.loads(pickle.dumps(db_events_filter))
    db_events_filter.to_json()
    event1 = DatabaseLogEvent.REACTOR_STALLED()
    event2 = DatabaseLogEvent.NO_SPACE_ERROR()
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)


def test_db_events_filter_type_with_line():
    db_events_filter = DbEventsFilter(db_event=DatabaseLogEvent.BAD_ALLOC, line="y")
    event1 = DatabaseLogEvent.BAD_ALLOC().add_info(node="node1", line="xyz", line_number=1)
    event2 = event1.clone().add_info(node="node2", line="abc", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="xyz", line_number=1)
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_db_events_filter_type_with_node():
    db_events_filter = DbEventsFilter(db_event=DatabaseLogEvent.BAD_ALLOC, node="node1")
    event1 = DatabaseLogEvent.BAD_ALLOC().add_info(node="node1", line="xyz", line_number=1)
    event2 = event1.clone().add_info(node="node2", line="xyz", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="xyz", line_number=1)
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_db_events_filter_type_with_line_and_node():
    db_events_filter = DbEventsFilter(db_event=DatabaseLogEvent.BAD_ALLOC, node="node1", line="y")
    event1 = DatabaseLogEvent.BAD_ALLOC().add_info(node="node1", line="xyz", line_number=1)
    event2 = event1.clone().add_info(node="node1", line="abc", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="xyz", line_number=1)
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_db_events_filter_type_with_regex_line():
    regex = re.compile(
        r".*raft_topology - drain rpc failed, proceed to fence "
        r"old writes:.*connection is closed"
    )
    db_events_filter = DbEventsFilter(db_event=DatabaseLogEvent.RUNTIME_ERROR, line=regex)
    event1 = DatabaseLogEvent.RUNTIME_ERROR().add_info(
        node="node1",
        line="raft_topology - drain rpc failed, proceed to fence old writes: connection is closed",
        line_number=1,
    )
    event2 = event1.clone().add_info(node="node2", line="unrelated log entry", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(
        node="node1",
        line="raft_topology - drain rpc failed, proceed to fence old writes: connection is closed",
        line_number=1,
    )
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_events_filter_event_class_and_regex_none():
    db_events_filter = EventsFilter(event_class=DatabaseLogEvent, regex=None)
    assert db_events_filter.event_class == "DatabaseLogEvent."
    assert db_events_filter.regex is None


def test_events_filter_regex_pattern():
    pattern = re.compile("lalala")
    db_events_filter = EventsFilter(regex=pattern)
    assert db_events_filter._regex == pattern
    assert db_events_filter.regex == pattern.pattern
    assert db_events_filter == pickle.loads(pickle.dumps(db_events_filter))
    db_events_filter.to_json()


def test_events_filter_regex_string():
    db_events_filter = EventsFilter(regex="lalala")
    assert db_events_filter._regex == re.compile("lalala", re.MULTILINE | re.DOTALL)
    assert db_events_filter._regex.pattern == "lalala"
    assert db_events_filter.regex == "lalala"
    assert db_events_filter == pickle.loads(pickle.dumps(db_events_filter))
    db_events_filter.to_json()


def test_events_filter_eval_filter_event_class():
    db_events_filter = EventsFilter(event_class=DatabaseLogEvent.BAD_ALLOC)
    assert db_events_filter == pickle.loads(pickle.dumps(db_events_filter))
    db_events_filter.to_json()
    event1 = DatabaseLogEvent.BAD_ALLOC()
    event2 = DatabaseLogEvent.NO_SPACE_ERROR()
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)


def test_events_filter_eval_filter_event_class_common_parent():
    db_events_filter = EventsFilter(event_class=DatabaseLogEvent)
    assert db_events_filter == pickle.loads(pickle.dumps(db_events_filter))
    db_events_filter.to_json()
    event1 = DatabaseLogEvent.BAD_ALLOC()
    event2 = DatabaseLogEvent.NO_SPACE_ERROR()
    assert db_events_filter.eval_filter(event1)
    assert db_events_filter.eval_filter(event2)


def test_events_filter_eval_filter_regex():
    db_events_filter = EventsFilter(regex=".*xyz.*")
    event1 = DatabaseLogEvent.BAD_ALLOC().add_info(node="node1", line="xyz", line_number=1)
    event2 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="xyz", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="abc", line_number=1)
    assert db_events_filter.eval_filter(event1)
    assert db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_events_filter_eval_filter_event_class_and_regex():
    db_events_filter = EventsFilter(event_class=DatabaseLogEvent.BAD_ALLOC, regex=".*xyz.*")
    event1 = DatabaseLogEvent.BAD_ALLOC().add_info(node="node1", line="xyz", line_number=1)
    event2 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="xyz", line_number=1)
    event3 = DatabaseLogEvent.NO_SPACE_ERROR().add_info(node="node1", line="abc", line_number=1)
    assert db_events_filter.eval_filter(event1)
    assert not db_events_filter.eval_filter(event2)
    assert not db_events_filter.eval_filter(event3)


def test_events_severity_changer_filter():
    db_events_filter = EventsSeverityChangerFilter(new_severity=Severity.NORMAL, event_class=DatabaseLogEvent)
    event = DatabaseLogEvent.BAD_ALLOC()
    assert event.severity == Severity.ERROR
    db_events_filter.eval_filter(event)
    assert event.severity == Severity.NORMAL


def test_ignore_drop_table_during_repair_errors(events_function_scope):  # noqa: ARG001
    # Capture the real DbEventsFilter instance the context manager builds, so the test
    # exercises the actual filter object rather than reimplementing its regex.
    created_filters = []
    original_init = DbEventsFilter.__init__

    def spy_init(self, *args, **kwargs):
        original_init(self, *args, **kwargs)
        created_filters.append(self)

    with unittest.mock.patch.object(DbEventsFilter, "__init__", spy_init):
        with ignore_drop_table_during_repair_errors():
            pass

    assert len(created_filters) == 1
    db_events_filter = created_filters[0]

    matching_line = (
        "table - Failed to load SSTable /var/lib/scylla/data/drop_table_during_repair_ks_1/"
        "standard1-982af76069f611f1b3409d1699bc3637/mt-3h1c_082m_3sbeo2uuqiz7h5z0ox-big-Data.db "
        "of origin memtable due to seastar::named_gate_closed_exception (named gate closed), "
        "it will be unlinked"
    )
    matching_event = DatabaseLogEvent.DATABASE_ERROR().add_info(node="node1", line=matching_line, line_number=1)
    other_database_error_event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="node1", line="some unrelated database error", line_number=2
    )
    other_event_class_with_same_line = DatabaseLogEvent.RUNTIME_ERROR().add_info(
        node="node1", line=matching_line, line_number=3
    )

    assert db_events_filter.eval_filter(matching_event)
    assert not db_events_filter.eval_filter(other_database_error_event)
    assert not db_events_filter.eval_filter(other_event_class_with_same_line)


@contextlib.contextmanager
def open_filters(filters_context):
    published = []
    with (
        unittest.mock.patch.object(EventsFilter, "publish", autospec=True, side_effect=published.append),
        filters_context(),
    ):
        yield list(published)
    for events_filter in published:
        events_filter.dont_publish()


@pytest.fixture
def aborted_snapshot_upload_filters():
    with (
        unittest.mock.patch("sdcm.sct_events.group_common_events.TestConfig"),
        unittest.mock.patch("sdcm.sct_events.group_common_events.SkipPerIssues", return_value=True),
        open_filters(ignore_aborted_snapshot_upload_storage_io_errors) as filters,
    ):
        yield filters


@pytest.mark.parametrize(
    "error,expected",
    [
        pytest.param(
            "storage_io_error (S3 error (seastar::abort_requested_exception (abort requested)))",
            True,
            id="s3-abort-old-format",
        ),
        pytest.param(
            "storage_io_error: S3 error (seastar::abort_requested_exception: abort requested)",
            True,
            id="s3-abort-new-format",
        ),
        pytest.param(
            "std::runtime_error (Failed to parse ETag list. Aborting multipart upload.)",
            True,
            id="etag-old-format",
        ),
        pytest.param(
            "std::runtime_error: Failed to parse ETag list. Aborting multipart upload.",
            True,
            id="etag-new-format",
        ),
        pytest.param(
            "storage_io_error: S3 error (std::system_error: Connection refused)",
            False,
            id="other-s3-error",
        ),
    ],
)
def test_ignore_aborted_snapshot_upload_storage_io_errors(aborted_snapshot_upload_filters, error, expected):
    """Scylla 2026.4+ formats nested exceptions as "type: message" instead of "type (message)"."""
    event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="node-1",
        line_number=1,
        line="2026-11-10T12:19:02.101+00:00 node-1 !ERR | scylla[9182]  [shard  2:bckp] snapshots - Error uploading "
        "/var/lib/scylla/data/system_schema/keyspaces-abac5682dea631c5b535b3d6cffd0fb6/snapshots/"
        f"sm_20261110121856UTC/mt-3h5e_0y37_0r7xs2rszw4thfq2wv-big-Data.db: {error}",
    )

    assert len(aborted_snapshot_upload_filters) == 2
    for events_filter in aborted_snapshot_upload_filters:
        events_filter.eval_filter(event)

    assert (event.severity == Severity.WARNING) is expected


def apply_filters(filters_context, event):
    with open_filters(filters_context) as filters:
        assert filters
        for events_filter in filters:
            events_filter.eval_filter(event)


@pytest.mark.parametrize(
    "error,expected",
    [
        pytest.param("streaming::stream_exception (Stream failed)", True, id="stream-exception-old-format"),
        pytest.param("streaming::stream_exception: Stream failed", True, id="stream-exception-new-format"),
        pytest.param("seastar::gate_closed_exception (gate closed)", True, id="gate-closed-old-format"),
        pytest.param("seastar::gate_closed_exception: gate closed", True, id="gate-closed-new-format"),
        pytest.param("std::runtime_error: Stream failed", False, id="other-exception"),
    ],
)
def test_ignore_raft_topology_cmd_stream_ranges_failing(error, expected):
    event = DatabaseLogEvent.stream_exception().add_info(
        node="node-13",
        line_number=1,
        line="2026-11-04T15:38:25.019 node-13  !ERR | scylla[6919]  [shard 0: gms] raft_topology - "
        f"raft_topology_cmd stream_ranges failed with: {error}",
    )

    apply_filters(ignore_raft_topology_cmd_failing, event)

    assert (event.severity == Severity.WARNING) is expected


@pytest.mark.parametrize(
    "error,expected",
    [
        pytest.param("std::runtime_error (Keyspace ks1: snapshot snap1 already exists.)", True, id="old-format"),
        pytest.param("std::runtime_error: Keyspace ks1: snapshot snap1 already exists.", True, id="new-format"),
        pytest.param("std::runtime_error: Keyspace ks1 does not exist", False, id="other-error"),
    ],
)
def test_ignore_take_snapshot_failing(error, expected):
    event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="node-1",
        line_number=1,
        line=f"2026-11-04T15:38:25.019 node-1  !ERR | scylla[6919]  [shard 0:main] api - take_snapshot failed: {error}",
    )

    apply_filters(ignore_take_snapshot_failing, event)

    assert (event.severity == Severity.WARNING) is expected


@pytest.mark.parametrize(
    "error,expected",
    [
        pytest.param(
            "std::_Nested_exception<raft::state_machine_error> (State machine error at raft/server.cc:1230): "
            "seastar::gate_closed_exception (gate closed)",
            True,
            id="old-format",
        ),
        pytest.param("State machine error at raft/server.cc:1916: gate closed", True, id="new-format"),
        pytest.param(
            "State machine error at raft/server.cc:1916: group0_state_machine gate closed", True, id="named-gate"
        ),
        pytest.param(
            "std::_Nested_exception<raft::state_machine_error>: State machine error at raft/server.cc:1230: "
            "seastar::abort_requested_exception: abort requested",
            False,
            id="other-error",
        ),
    ],
)
def test_ignore_raft_applier_gate_closed_errors(error, expected):
    event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="node-13",
        line_number=1,
        line="2026-11-04T15:38:25.019 node-13  !ERR | scylla[6919]  [shard 0:strm] raft - "
        f"[5a7f2f0e-1b2c-11ef-9f3e-1d8a2b3c4d5e] applier fiber stopped because of the error: {error}",
    )

    apply_filters(ignore_raft_applier_gate_closed_errors, event)

    assert (event.severity == Severity.WARNING) is expected


# Decoded backtrace of a real SCYLLADB-3114 event (rolling-upgrade-oci-image-test #5), trimmed: the symbol the
# filters look for sits many lines below the first line of the event.
ACK2_OVERSIZED_ALLOCATION_BACKTRACE = """\
[Backtrace #0]
void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(seastar::current_backtrace_tasklocal()::$_0&&, bool) at ./build/release/seastar/./seastar/include/seastar/util/backtrace.hh:85
seastar::memory::cpu_pages::warn_large_allocation(unsigned long) at ./build/release/seastar/./seastar/src/core/memory.cc:865
(inlined by) __libc_malloc at ./build/release/seastar/./seastar/src/core/memory.cc:2282
?? at ??:0
fmt::v11::detail::vformat_to(fmt::v11::detail::buffer<char>&, fmt::v11::basic_string_view<char>, fmt::v11::basic_format_args<fmt::v11::context>, fmt::v11::detail::locale_ref) at ??:0
(inlined by) fmt::v11::formatter<gms::endpoint_state, char, void>::format(gms::endpoint_state const&, fmt::v11::context&) const at ./gms/endpoint_state.cc:110
(inlined by) fmt::v11::formatter<gms::gossip_digest_ack2, char, void>::format(gms::gossip_digest_ack2 const&, fmt::v11::context&) const at ./gms/gossip_digest_ack2.cc:18
std::__cxx11::basic_string<char, std::char_traits<char>, std::allocator<char>> fmt::v11::format<gms::gossip_digest_ack2&>(fmt::v11::fstring<gms::gossip_digest_ack2&>::t, gms::gossip_digest_ack2&) at /usr/include/fmt/format.h:4200
(inlined by) gms::gossiper::do_send_ack2_msg(utils::tagged_uuid<locator::host_id_tag>, utils::chunked_vector<gms::gossip_digest, 131072ul>) at ./gms/gossiper.cc:389
gms::gossiper::handle_ack_msg(utils::tagged_uuid<locator::host_id_tag>, gms::gossip_digest_ack) at ./gms/gossiper.cc:334
"""


def make_oversized_allocation_event(node: str, backtrace: str) -> DatabaseLogEvent:
    """Build an event like the real one: the raw log line has only addresses, the decoder fills `backtrace`."""
    event = DatabaseLogEvent.OVERSIZED_ALLOCATION().add_info(
        node=node,
        line_number=1,
        line=f"2026-06-27T03:17:49.539Z {node} !WARNING | scylla[1669] [shard 0:strm] seastar_memory - "
        "oversized allocation: 1048576 bytes. This is non-fatal, but could lead to latency and/or fragmentation "
        "issues. Please report: at 0x5f1a2b3 0x5f1a7c4 0x5f1ad05 0x5f1b296",
    )
    event.backtrace = backtrace
    return event


def make_rpc_oversized_allocation_event(node: str, symbol: str = "seastar::rpc::client::wait_for_reply"):
    return make_oversized_allocation_event(
        node,
        "void seastar::backtrace<seastar::current_backtrace_tasklocal()::$_0>(...)\n"
        f"{symbol}(seastar::rpc::wait_type, std::chrono::time_point<seastar::lowres_clock>)",
    )


def is_downgraded(events_filter: EventsSeverityChangerFilter, event: DatabaseLogEvent) -> bool:
    """A severity changer never drops the event, it only lowers its severity when it matches."""
    assert event.severity == Severity.ERROR
    assert not events_filter.eval_filter(event)
    return event.severity == Severity.WARNING


def published_filters(publishing_call) -> list:
    published = []
    with unittest.mock.patch.object(EventsFilter, "publish", autospec=True, side_effect=published.append):
        publishing_call()
    # `publish` is mocked, so the filters are still flagged ready-to-publish: without this their
    # `__del__` logs "[SCT internal warning] ... has not been published" into whichever test
    # happens to garbage-collect them on the same worker
    for events_filter in published:
        events_filter.dont_publish()
    return published


def make_other_type_event() -> DatabaseLogEvent:
    # `event_class` matches every `DatabaseLogEvent` subtype: only the regex tells the types apart,
    # even when another event quotes the type name in its own text.
    event = DatabaseLogEvent.BAD_ALLOC().add_info(
        node="node-2", line_number=1, line="bad_alloc, see type=OVERSIZED_ALLOCATION"
    )
    event.backtrace = ACK2_OVERSIZED_ALLOCATION_BACKTRACE
    return event


@pytest.mark.parametrize(
    "symbol,make_event,expected",
    [
        pytest.param(
            "gms::gossiper::do_send_ack2_msg",
            lambda: make_oversized_allocation_event("node-2", ACK2_OVERSIZED_ALLOCATION_BACKTRACE),
            True,
            id="symbol-deep-in-backtrace",
        ),
        pytest.param(
            "gms::gossiper::do_send_ack_msg",
            lambda: make_oversized_allocation_event("node-2", ACK2_OVERSIZED_ALLOCATION_BACKTRACE),
            False,
            id="sibling-symbol",
        ),
        pytest.param("gms::gossiper::do_send_ack2_msg", make_other_type_event, False, id="other-event-type"),
    ],
)
def test_oversized_allocation_filter_matches_symbol_in_multiline_backtrace(symbol, make_event, expected):
    events_filter = oversized_allocation_filter(symbol)
    events_filter.dont_publish()

    assert is_downgraded(events_filter, make_event()) is expected


@pytest.mark.parametrize(
    "node,symbol,expected",
    [
        pytest.param("node-1", "seastar::rpc::client::wait_for_reply", True, id="same-node"),
        pytest.param("Node node-1 [10.0.0.1 | 10.0.0.1]", "seastar::rpc::client::wait_for_reply", True, id="node-repr"),
        pytest.param("node-10", "seastar::rpc::client::wait_for_reply", False, id="node-name-prefix"),
        pytest.param("node-2", "seastar::rpc::client::wait_for_reply", False, id="other-node"),
        pytest.param("node-1-extra", "seastar::rpc::client::wait_for_reply", False, id="node-name-suffix"),
        pytest.param("node-1", "seastar::rpc::client::send", False, id="other-symbol"),
    ],
)
def test_oversized_allocation_filter_for_one_node(node, symbol, expected):
    events_filter = oversized_allocation_filter("seastar::rpc::client::wait_for_reply", node_name="node-1")
    events_filter.dont_publish()

    assert is_downgraded(events_filter, make_rpc_oversized_allocation_event(node, symbol)) is expected


def test_upgrade_oversized_rpc_whole_run_filter(events_function_scope):  # noqa: ARG001
    """SCT-1048: the decoder writes the symbol into `event.backtrace` and leaves `event.line`
    as the raw log line, so a filter on `event.line` never matches the symbol.
    """
    upgrade_test_stub = unittest.mock.MagicMock()
    upgrade_test_stub.params.scylla_version_upgrade_target = "2026.2.0"

    (events_filter,) = published_filters(
        lambda: upgrade_test.UpgradeTest.filter_oversized_allocation_for_whole_run(upgrade_test_stub)
    )

    assert is_downgraded(events_filter, make_rpc_oversized_allocation_event("node1"))
    assert not is_downgraded(events_filter, make_rpc_oversized_allocation_event("node1", "seastar::rpc::client::send"))


def test_upgrade_oversized_ack2_filter_downgrades_the_real_event(events_function_scope):  # noqa: ARG001
    """SCYLLADB-3114: downgraded for the whole run, whatever the upgrade target is."""
    (events_filter,) = published_filters(
        lambda: upgrade_test.UpgradeTest.filter_oversized_ack2_allocation(unittest.mock.MagicMock())
    )

    assert is_downgraded(events_filter, make_oversized_allocation_event("node-2", ACK2_OVERSIZED_ALLOCATION_BACKTRACE))


def test_upgrade_per_node_oversized_rpc_filter_matches_only_its_node(events_function_scope):  # noqa: ARG001
    upgrade_test_stub = unittest.mock.MagicMock()
    node = unittest.mock.MagicMock()
    node.name = "node-1"

    with unittest.mock.patch.object(EventsFilter, "publish", autospec=True):
        upgrade_test.UpgradeTest.configure_event_filtering(upgrade_test_stub, node)
    (events_filter,) = upgrade_test_stub.stacks[node].enter_context.call_args.args
    # `publish` is mocked here too - see published_filters
    events_filter.dont_publish()

    assert is_downgraded(events_filter, make_rpc_oversized_allocation_event("node-1"))
    assert not is_downgraded(events_filter, make_rpc_oversized_allocation_event("node-1-2"))


def test_events_severity_changer_filter_gce_first_boot_bind_race():
    """SCT-545/SCT-411: GCE first-boot posix_listen EADDRNOTAVAIL races (e.g. transient
    Prometheus API server bind failures) should be downgraded to WARNING by the filters
    published from `enable_default_filters()` for the "gce" backend.
    """
    startup_failed_filter = EventsSeverityChangerFilter(
        new_severity=Severity.WARNING,
        event_class=DatabaseLogEvent,
        regex=r".*init - Startup failed:.*Cannot assign requested address",
    )
    prometheus_bind_filter = EventsSeverityChangerFilter(
        new_severity=Severity.WARNING,
        event_class=DatabaseLogEvent,
        regex=r".*init - Could not start Prometheus API server.*Cannot assign requested address",
    )

    prometheus_bind_event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="rolling-upgrade-ubuntu-db-node-b3848dee-0-5",
        line_number=1,
        line="2026-06-27T03:17:49.539Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
        "[shard 0:strm] init - Could not start Prometheus API server on 10.128.0.47:9180: "
        "std::system_error (error system:99, posix_listen failed for address 10.128.0.47:9180: "
        "Cannot assign requested address)",
    )
    assert prometheus_bind_event.severity == Severity.ERROR
    # EventsSeverityChangerFilter.eval_filter() always returns False (it never "consumes"/hides
    # the event) — its only effect on a match is the in-place severity rewrite.
    startup_failed_filter.eval_filter(prometheus_bind_event.clone())  # unrelated regex: no-op
    assert prometheus_bind_event.severity == Severity.ERROR
    prometheus_bind_filter.eval_filter(prometheus_bind_event)
    assert prometheus_bind_event.severity == Severity.WARNING

<<<<<<< HEAD:unit_tests/unit/test_sct_events_filters.py
    startup_failed_event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="rolling-upgrade-ubuntu-db-node-b3848dee-0-5",
        line_number=2,
        line="2026-06-27T03:17:49.546Z rolling-upgrade-ubuntu-db-node-b3848dee-0-5 !ERR | scylla[1669] "
        "[shard 0:main] init - Startup failed: std::system_error (error system:99, posix_listen "
        "failed for address 10.128.0.47:9180: Cannot assign requested address)",
    )
    assert startup_failed_event.severity == Severity.ERROR
    startup_failed_filter.eval_filter(startup_failed_event)
    assert startup_failed_event.severity == Severity.WARNING

    # a real "Startup failed" for an unrelated reason must not be swallowed
    unrelated_event = DatabaseLogEvent.DATABASE_ERROR().add_info(
        node="node1",
        line_number=3,
        line="!ERR | scylla[1] [shard 0:main] init - Startup failed: std::runtime_error (config file not found)",
    )
    startup_failed_filter.eval_filter(unrelated_event)
    prometheus_bind_filter.eval_filter(unrelated_event)
    assert unrelated_event.severity == Severity.ERROR
||||||| parent of bf79557c0 (fix(sct-events): downgrade commitlog list_descriptors OVERSIZED_ALLOCATION to WARNING):unit_tests/unit/events/test_filters.py
    assert event.severity == expected_severity
=======
    assert event.severity == expected_severity


@pytest.mark.parametrize(
    "backtrace,expected_severity",
    [
        pytest.param(LIST_DESCRIPTORS_OVERSIZED_ALLOCATION_BACKTRACE, Severity.WARNING, id="list-descriptors"),
        pytest.param(ACK2_OVERSIZED_ALLOCATION_BACKTRACE, Severity.ERROR, id="other-allocation-site"),
    ],
)
@pytest.mark.usefixtures("events_function_scope")
def test_default_filters_downgrade_commitlog_list_descriptors_oversized_allocation(backtrace, expected_severity):
    """The default filters downgrade only the commitlog list_descriptors oversized allocation (SCT-1008)."""
    event = make_oversized_allocation_event("node-1", backtrace)

    for events_filter in default_filters_for_backend("aws", issues_open=True):
        events_filter.eval_filter(event)

    assert event.severity == expected_severity
>>>>>>> bf79557c0 (fix(sct-events): downgrade commitlog list_descriptors OVERSIZED_ALLOCATION to WARNING):unit_tests/unit/events/test_filters.py
