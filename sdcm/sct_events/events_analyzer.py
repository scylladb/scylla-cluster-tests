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
import sys
import threading
import time
from functools import partial
from typing import Any, Optional, Tuple

from sdcm.cluster import TestConfig
from sdcm.sct_events import Severity
from sdcm.sct_events.events_processes import (
    EVENTS_ANALYZER_ID,
    BaseEventsProcess,
    EventsProcessesRegistry,
    get_events_process,
    start_events_process,
    verbose_suppress,
)

LOADERS_EVENTS = {
    "CassandraStressEvent",
    "ScyllaBenchEvent",
    "YcsbStressEvent",
    "CDCReaderStressEvent",
}

# GCE reports a host-maintenance live migration as a `GceInstanceEvent` with `type ==
# GCE_LIVE_MIGRATION_EVENT_TYPE`, at Severity.CRITICAL (see sdcm/cluster_gce.py). On loader
# and monitor nodes this is a known-benign, transient cloud infrastructure event -- not an
# indication the test/cluster is broken -- so it should be logged rather than aborting the test.
# Every other CRITICAL event, including this same event type for db nodes and any
# other GceInstanceEvent, must keep aborting the test as before.
GCE_LIVE_MIGRATION_EVENT_TYPE = "migrateOnHostMaintenance"
GCE_LIVE_MIGRATION_BENIGN_NODE_MARKERS = ("loader", "monitor-node")

LOGGER = logging.getLogger(__name__)


class TestFailure(Exception):
    pass


def _is_benign_gce_live_migration(event_class: str, event) -> bool:
    node = str(getattr(event, "node", ""))
    return (
        event_class == "GceInstanceEvent"
        and getattr(event, "type", None) == GCE_LIVE_MIGRATION_EVENT_TYPE
        and any(marker in node for marker in GCE_LIVE_MIGRATION_BENIGN_NODE_MARKERS)
    )


class EventsAnalyzer(BaseEventsProcess[Tuple[str, Any], None], threading.Thread):
    def run(self) -> None:
        for event_tuple in self.inbound_events():
            with verbose_suppress("EventsAnalyzer failed to process %s", event_tuple):
                event_class, event = event_tuple  # try to unpack event from EventsDevice

                # Don't kill the test cause of TestResultEvent: it was done already when this event was sent out.
                if event_class == "TestResultEvent" or event.severity != Severity.CRITICAL:
                    continue

                if _is_benign_gce_live_migration(event_class, event):
                    LOGGER.warning("Not failing the test on benign GCE live-migration event: %s", event)
                    continue

                try:
                    if event_class in LOADERS_EVENTS:
                        raise TestFailure(f"Stress command failed: {event}")
                    raise TestFailure(f"Got critical event: {event}")
                except TestFailure:
                    # SCT-1734: logged to show how long the event took to reach the analyzer. The age counts from
                    # event_timestamp: when the event was created, or for a ContinuousEvent its latest begin/end.
                    LOGGER.warning(
                        "Killing the test on %s (id=%s), event timestamp %.1fs ago",
                        event_class,
                        getattr(event, "event_id", None),
                        time.time() - event.event_timestamp if event.event_timestamp else float("nan"),
                    )
                    self.kill_test(sys.exc_info())

    def kill_test(self, backtrace_with_reason, memo={}) -> None:  # noqa: B006
        self.terminate()
        if tester := TestConfig().tester_obj():
            if memo:
                # NOTE: in some cases we may get flooded with the CRITICAL events.
                #       And we should call 'kill_test' only once to avoid following:
                #       - Long awaiting of the events handler closing in the tearDown stage.
                #         It won't return until all the events are processed causing job timeout.
                #       - Catching old python bug: https://bugs.python.org/issue24283
                #       Also, in general, it makes no sense to kill test more than once.
                return
            memo["kill_test_has_run"] = True
            tester.kill_test(backtrace_with_reason)
        else:
            LOGGER.error("No test was registered using `TestConfig.set_tester_obj()', do not kill")


start_events_analyzer = partial(start_events_process, EVENTS_ANALYZER_ID, EventsAnalyzer)


def stop_events_analyzer(_registry: Optional[EventsProcessesRegistry] = None) -> None:
    if analyzer := get_events_process(EVENTS_ANALYZER_ID, _registry=_registry):
        analyzer.stop(timeout=60)


__all__ = (
    "start_events_analyzer",
    "stop_events_analyzer",
)
