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
import re
from contextlib import ContextDecorator, ExitStack, contextmanager
from functools import wraps
from typing import Callable, ContextManager, Sequence

from sdcm.cluster import TestConfig
from sdcm.sct_events import Severity
from sdcm.sct_events.database import DatabaseLogEvent
from sdcm.sct_events.filters import DbEventsFilter, EventsFilter, EventsSeverityChangerFilter
from sdcm.sct_events.loaders import YcsbStressEvent
from sdcm.sct_events.monitors import PrometheusAlertManagerEvent
from sdcm.utils.issues import SkipPerIssues

LOGGER = logging.getLogger(__name__)


@contextmanager
def ignore_alternator_client_errors():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=PrometheusAlertManagerEvent,
                regex=".*YCSBTooManyErrors.*",
                extra_time_to_expiration=60,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=PrometheusAlertManagerEvent,
                regex=".*YCSBTooManyVerifyErrors.*",
                extra_time_to_expiration=60,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=YcsbStressEvent,
                regex=r".*Cannot achieve consistency level.*",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=YcsbStressEvent,
                regex=r".*Operation timed out.*",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_operation_errors():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*Operation timed out.*",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*Operation failed for system.paxos.*",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_upgrade_schema_errors():
    with ExitStack() as stack:
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="Failed to load schema",
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.SCHEMA_FAILURE,
                line="Failed to load schema",
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="Failed to pull schema",
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.RUNTIME_ERROR,
                line="Failed to load schema",
            )
        )
        # This error message occurs during version rating only for the Drain operating system.
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="cql_server - exception while processing connection: seastar::nested_exception "
                "(seastar::nested_exception)",
            )
        )
        yield


@contextmanager
def ignore_no_space_errors(node):
    with ExitStack() as stack:
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.NO_SPACE_ERROR,
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.BACKTRACE,
                line="No space left on device",
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="No space left on device",
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.FILESYSTEM_ERROR,
                line="No space left on device",
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="No such file or directory",
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.FILESYSTEM_ERROR,
                line="No such file or directory",
                node=node,
                extra_time_to_expiration=1800,  # 30min
            )
        )
        yield


@contextmanager
def ignore_disk_quota_exceeded_errors(node):
    with ExitStack() as stack:
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.BACKTRACE,
                line="Disk quota exceeded",
                node=node,
                extra_time_to_expiration=3600,  # one hour
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.FILESYSTEM_ERROR,
                line="Disk quota exceeded",
                node=node,
                extra_time_to_expiration=3600,  # one hour
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="Disk quota exceeded",
                node=node,
                extra_time_to_expiration=3600,  # one hour
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DISK_ERROR,
                line="Disk quota exceeded",
                node=node,
                extra_time_to_expiration=3600,  # one hour
            )
        )
        yield


@contextmanager
def ignore_mutation_write_errors():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*mutation_write_",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*Operation timed out for system.paxos.*",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*Operation failed for system.paxos.*",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_audit_log_timeouts():
    """Downgrade audit log write timeouts, expected while nodes are down.

    Not global: the same error without any disruption was a real bug (SCYLLADB-5625).
    See: https://scylladb.atlassian.net/browse/SCT-1444
    """
    with EventsSeverityChangerFilter(
        new_severity=Severity.WARNING,
        event_class=DatabaseLogEvent,
        regex=r".*audit - Unexpected exception when writing.*Operation timed out for audit\.audit_log",
        extra_time_to_expiration=30,
    ):
        yield


@contextmanager
def ignore_reactor_stall_errors():
    with EventsSeverityChangerFilter(
        new_severity=Severity.WARNING, event_class=DatabaseLogEvent, regex=r".*Reactor stalled for"
    ):
        yield


@contextmanager
def ignore_ycsb_connection_refused():
    with EventsFilter(event_class=YcsbStressEvent, regex=".*Unable to execute HTTP request: .*Connection refused"):
        yield


@contextmanager
def ignore_abort_requested_errors():
    with DbEventsFilter(db_event=DatabaseLogEvent.RUNTIME_ERROR, line="abort requested"):
        yield


@contextmanager
def ignore_drop_table_during_repair_errors():
    # Dropping a table while a tablet-migration stream for it is in flight makes Scylla fail to
    # load the streamed SSTable and unlink it cleanly; the migration is retried by raft topology.
    # This is expected/benign behaviour exercised deliberately by NoCorruptRepairMonkey.
    with DbEventsFilter(
        db_event=DatabaseLogEvent.DATABASE_ERROR,
        line=r"Failed to load SSTable .* of origin memtable due to seastar::named_gate_closed_exception",
        extra_time_to_expiration=60,
    ):
        yield


@contextmanager
def ignore_scrub_invalid_errors():
    with ExitStack() as stack:
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="Skipping invalid clustering row fragment",
            )
        )
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.DATABASE_ERROR,
                line="Skipping invalid partition",
            )
        )
        yield


@contextmanager
def ignore_compaction_stopped_exceptions():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*system_keyspace - update compaction history failed: (?:seastar::gate_closed_exception|gate closed).*",
            )
        )
        yield


@contextmanager
def ignore_large_collection_warning():
    with ExitStack() as stack:
        stack.enter_context(DbEventsFilter(db_event=DatabaseLogEvent.WARNING, line="Writing large collection"))
        yield


@contextmanager
def ignore_max_memory_for_unlimited_query_soft_limit():
    with ExitStack() as stack:
        stack.enter_context(
            DbEventsFilter(
                db_event=DatabaseLogEvent.WARNING,
                line="mutation_partition - Memory usage of unpaged query exceeds soft limit",
            )
        )
        yield


@contextmanager
def ignore_stream_mutation_fragments_errors():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*Failed to handle STREAM_MUTATION_FRAGMENTS.*",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*storage_proxy \- exception during mutation write.*gate_closed_exception",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*storage_service \- .*Operation failed",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*node_ops - decommission.*Operation failed.*std::runtime_error.*aborted_by_user=true, failed_because=N\/A",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*node_ops - decommission.*Operation failed.*std::runtime_error.*failed_because=seastar::rpc::closed_error",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*node_ops - decommission.*Operation failed.*seastar::abort_requested_exception",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_raft_topology_cmd_failing():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd.* failed with: seastar::abort_requested_exception \(abort requested\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd failed with: raft::request_aborted \(Request is aborted by a caller\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - send_raft_topology_cmd\(stream_ranges\) failed with exception \(node state is decommissioning\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - send_raft_topology_cmd\(stream_ranges\) failed with exception \(node state is rebuilding\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - send_raft_topology_cmd\(stream_ranges\) failed with exception \(node state is replacing\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - send_raft_topology_cmd\(stream_ranges\) failed with exception \(node state is bootstrapping\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - topology change coordinator fiber got error.*failed status returned from",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd.*failed with: service::raft_group_not_found",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd.*failed with: service::wait_for_ip_timeout",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd.*failed with:.*abort requested",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - drain rpc failed, proceed to fence old writes:.*failed status returned from",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - drain rpc failed, proceed to fence old writes.*connection is closed",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=(
                    r".*raft_topology - topology change coordinator fiber got error "
                    r".*connection is closed"
                ),
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - transition_state::write_both_read_new, global_token_metadata_barrier failed.*connection is closed",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - transition_state::.*raft_topology_cmd::command::barrier failed.*connection is closed",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology - raft_topology_cmd stream_ranges failed with: streaming::stream_exception(?: \(|: )Stream failed",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft_topology\s+-\s+raft_topology_cmd stream_ranges failed with:\s+seastar::gate_closed_exception(?: \(|: )gate closed.*",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_raft_transport_failing():
    # Example of scenario when we should ignore this error: https://github.com/scylladb/scylladb/issues/15713#issuecomment-2217376031
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft::transport_error \(.*rpc::closed_error \(connection is closed\)",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*raft - .* Transferring snapshot.*not found",
                extra_time_to_expiration=30,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r"raft - \[[0-9a-f-]+\] Transferring snapshot to [0-9a-f-]+ failed with: seastar::rpc::remote_verb_error",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_take_snapshot_failing():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*api - take_snapshot failed: std::filesystem::__cxx11::filesystem_error.*No such file or directory",
                extra_time_to_expiration=60,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*api - take_snapshot failed: std::runtime_error(?: \(|: )Keyspace.*snapshot.*already exists",
                extra_time_to_expiration=60,
            )
        )
        yield


@contextmanager
def ignore_ipv6_failure_to_assign():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*init - Startup failed:.*Cannot assign requested address",
                extra_time_to_expiration=60,
            )
        )
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*init - Could not start Prometheus API server.*Cannot assign requested address",
                extra_time_to_expiration=60,
            )
        )
        yield


@contextmanager
def ignore_hints_sending_errors():
    with ExitStack() as stack:
        stack.enter_context(
            EventsSeverityChangerFilter(
                new_severity=Severity.WARNING,
                event_class=DatabaseLogEvent,
                regex=r".*hints_manager - hint_sender.*send_one_file: Segment error.*Segment data corruption.*",
                extra_time_to_expiration=30,
            )
        )
        yield


@contextmanager
def ignore_raft_applier_gate_closed_errors():
    with EventsSeverityChangerFilter(
        new_severity=Severity.WARNING,
        event_class=DatabaseLogEvent,
        regex=(
            r".*raft\s+-\s+\[[0-9a-f-]+\]\s+"
            r"applier fiber stopped because of the error:\s*"
            r".*?(?:raft::state_machine_error|State machine error at ).*?gate.*closed.*"
        ),
        extra_time_to_expiration=30,
    ):
        yield


NODE_UNAVAILABLE_CONTEXTS: list[Callable[[], ContextManager]] = [
    ignore_raft_topology_cmd_failing,
    ignore_raft_transport_failing,
    ignore_ycsb_connection_refused,
    ignore_stream_mutation_fragments_errors,
    ignore_compaction_stopped_exceptions,
    ignore_hints_sending_errors,
]


@contextmanager
def suppress_expected_unavailability_errors():
    """Unified context manager for suppressing expected errors during node unavailability.

    Activates a core set of event filters that cover the most common errors seen when
    a Scylla node becomes temporarily unreachable (restart, shutdown, network block, etc.).

    Args:
        extra_contexts: Additional context managers (or callables returning them)
            to activate alongside the core set. Use this for scenario-specific filters
    """
    LOGGER.debug("Entered the context of suppressing expected errors")
    with ExitStack() as stack:
        for ctx_factory in NODE_UNAVAILABLE_CONTEXTS:
            stack.enter_context(ctx_factory())
        yield


@contextmanager
def ignore_aborted_snapshot_upload_storage_io_errors():
    with ExitStack() as stack:
        if SkipPerIssues(
            issues="https://github.com/scylladb/scylladb/issues/24642",
            params=TestConfig().tester_obj().params,
        ):
            # Older Scylla formats nested exceptions as "type (message)", newer as "type: message".
            stack.enter_context(
                EventsSeverityChangerFilter(
                    new_severity=Severity.WARNING,
                    event_class=DatabaseLogEvent,
                    regex=r".*std::runtime_error(?: \(|: )Failed to parse ETag list\. Aborting multipart upload\.",
                )
            )
            stack.enter_context(
                EventsSeverityChangerFilter(
                    new_severity=Severity.WARNING,
                    event_class=DatabaseLogEvent,
                    regex=r".*storage_io_error(?: \(|: )S3 error \(seastar::abort_requested_exception(?: \(|: )abort requested",
                )
            )
        yield


def oversized_allocation_filter(
    symbol: str, node_name: str | None = None, extra_time_to_expiration: int | None = None
) -> EventsSeverityChangerFilter:
    """Downgrade to WARNING an OVERSIZED_ALLOCATION whose decoded backtrace contains `symbol`.

    A known allocation stays a WARNING instead of being dropped, so it still reaches Argus.
    The symbol exists only in the decoded backtrace, so the regex runs over the multi-line event text.
    `node_name` limits it to one node. Use it as a context manager, or `.publish()` it for the whole run.
    """
    # `node=` holds `str(node)`. Use lookarounds, not `\b`: `-` is a non-word character,
    # so `\bnode-1\b` would also match inside `node-1-2`.
    node = rf"[^\n]* node=[^\n]*(?<=[\s=]){re.escape(node_name)}(?!\S)" if node_name else ""
    return EventsSeverityChangerFilter(
        new_severity=Severity.WARNING,
        event_class=DatabaseLogEvent,
        regex=rf"[^\n]* type=OVERSIZED_ALLOCATION\b{node}.*{re.escape(symbol)}",
        extra_time_to_expiration=extra_time_to_expiration,
    )


@contextmanager
def ignore_snapshot_listing_oversized_allocation():
    """Ignore the oversized allocation Scylla makes when listing snapshots, while SCYLLADB-5320 is open.

    scylladb/scylladb#26736 fixed only the copy in json_list_template; api::set_snapshot still builds a
    std::vector<storage_service_json::snapshot> per table, tracked in SCYLLADB-5320.
    """
    with ExitStack() as stack:
        if SkipPerIssues(
            issues="https://scylladb.atlassian.net/browse/SCYLLADB-5320",
            params=TestConfig().tester_obj().params,
        ):
            stack.enter_context(oversized_allocation_filter("storage_service_json::snapshot"))
        yield


def decorate_with_context(context_list: list[Callable | ContextManager] | Callable | ContextManager):
    """Helper to decorate a function to run with a list of callables that return context managers"""
    context_list = context_list if isinstance(context_list, Sequence) else [context_list]
    for context in context_list:
        assert callable(context) or isinstance(context, ContextManager), (
            f"{context} - Should be contextmanager or callable that returns one"
        )
        assert not isinstance(context, ContextDecorator), (
            f"{context} - ContextDecorator shouldn't be used, since they are usable only one"
        )

    def inner_decorator(func):
        @wraps(func)
        def inner_func(*args, **kwargs):
            with ExitStack() as stack:
                for context_manager in context_list:
                    if callable(context_manager):
                        cmanger = context_manager()
                        assert isinstance(cmanger, ContextManager)
                        stack.enter_context(cmanger)
                    else:
                        stack.enter_context(context_manager)

                return func(*args, **kwargs)

        return inner_func

    return inner_decorator


def decorate_with_context_if_issues_open(
    contexts: list[Callable | ContextManager] | Callable | ContextManager, issue_refs: list[str]
):
    """Helper to decorate a function, to apply the provided contexts only if referenced GitHub issues are opened."""

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            if SkipPerIssues(issue_refs, TestConfig().tester_obj().params):
                decorated_func = decorate_with_context(contexts)(func)
                return decorated_func(*args, **kwargs)
            else:
                return func(*args, **kwargs)

        return wrapper

    return decorator
