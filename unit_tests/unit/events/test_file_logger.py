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

from sdcm.sct_events import Severity
from sdcm.sct_events.events_processes import EVENTS_FILE_LOGGER_ID
from sdcm.sct_events.file_logger import (
    SEVERITY_LOG_FILES,
    get_events_by_category_from_dir,
    get_events_grouped_by_category,
    get_logger_event_summary,
    start_events_logger,
)
from sdcm.sct_events.system import SpotTerminationEvent


@pytest.fixture
def file_logger(start_events_subscriber):
    """A running EventsFileLogger wired to the test's events registry."""
    return start_events_subscriber(start_events_logger, EVENTS_FILE_LOGGER_ID)


def test_file_logger_counts_and_groups_events_by_severity(main_events_context, file_logger) -> None:
    """The file logger counts and groups every published event by severity, which feeds the test result summary."""
    published_counts = {
        Severity.NORMAL: 1,
        Severity.WARNING: 2,
        Severity.ERROR: 3,
        Severity.CRITICAL: 4,
        Severity.DEBUG: 5,
    }

    with main_events_context.wait_for_n_events(file_logger, count=sum(published_counts.values()), timeout=3):
        for node_num, (severity, count) in enumerate(published_counts.items(), start=1):
            event = SpotTerminationEvent(node=f"n{node_num}", message=f"m{node_num}")
            event.severity = severity
            for _ in range(count):
                main_events_context.events_main_device.publish_event(event)

    assert main_events_context.events_main_device.events_counter == file_logger.events_counter

    summary = get_logger_event_summary(_registry=main_events_context.events_processes_registry)
    assert summary == {
        Severity.NORMAL.name: 1,
        Severity.WARNING.name: 2,
        Severity.ERROR.name: 3,
        Severity.CRITICAL.name: 4,
        Severity.DEBUG.name: 5,
    }

    grouped = get_events_grouped_by_category(_registry=main_events_context.events_processes_registry)
    assert len(grouped[Severity.NORMAL.name]) == 1
    assert len(grouped[Severity.WARNING.name]) == 2
    assert len(grouped[Severity.ERROR.name]) == 3
    assert len(grouped[Severity.CRITICAL.name]) == 4
    assert len(grouped[Severity.DEBUG.name]) == 5


def test_get_events_grouped_by_category_limit(main_events_context, file_logger) -> None:
    """The limit keeps the first CRITICAL events and the latest events of other severities, so reports stay short."""
    with main_events_context.wait_for_n_events(file_logger, count=len(Severity) * 10, timeout=3):
        for severity in Severity:
            for num in range(10):
                event = SpotTerminationEvent(node="node", message=f"m-{num}-{severity.name}")
                event.severity = severity
                main_events_context.events_main_device.publish_event(event)

    assert main_events_context.events_main_device.events_counter == file_logger.events_counter

    summary = get_logger_event_summary(_registry=main_events_context.events_processes_registry)
    assert set(summary.values()) == {10}

    grouped = get_events_grouped_by_category(_registry=main_events_context.events_processes_registry, limit=5)
    for severity, group in grouped.items():
        assert len(group) == 5
        # get_events_by_category() keeps the first `limit` CRITICAL events and the last `limit` of every
        # other severity, so out of the 10 events published above CRITICAL yields m-0..m-4 and the rest m-5..m-9.
        for num, event in enumerate(group, start=0 if severity == Severity.CRITICAL.name else 5):
            assert f"m-{num}-{severity}" in event


def _write_event_logs(events_log_dir, lines_by_file: dict[str, list[str]]) -> None:
    for log_file_name in SEVERITY_LOG_FILES.values():
        (events_log_dir / log_file_name).write_text("\n".join(lines_by_file.get(log_file_name, [])) + "\n")


def test_get_events_by_category_from_dir_groups_multiline_events(tmp_path) -> None:
    _write_event_logs(
        tmp_path,
        {
            "error.log": [
                "2026-01-01 10:00:00.000: (TestFrameworkEvent Severity.ERROR) source=Test.SetUp()",
                "Traceback (most recent call last):",
                "  InsufficientInstanceCapacity",
                "",
                "2026-01-01 10:00:01.000: (TestFrameworkEvent Severity.ERROR) source=Test.test_run()",
            ],
        },
    )

    grouped = get_events_by_category_from_dir(tmp_path)

    assert grouped["ERROR"] == [
        "2026-01-01 10:00:00.000: (TestFrameworkEvent Severity.ERROR) source=Test.SetUp()\n"
        "Traceback (most recent call last):\n"
        "  InsufficientInstanceCapacity",
        "2026-01-01 10:00:01.000: (TestFrameworkEvent Severity.ERROR) source=Test.test_run()",
    ]
    assert set(grouped) == {severity.name for severity in SEVERITY_LOG_FILES}


def test_get_events_by_category_from_dir_limit_keeps_first_critical_and_last_others(tmp_path) -> None:
    lines = [f"2026-01-01 10:00:0{num}.000: event-{num}" for num in range(4)]
    _write_event_logs(tmp_path, {"critical.log": lines, "error.log": lines})

    grouped = get_events_by_category_from_dir(tmp_path, limit=2)

    assert [event.rsplit(" ", 1)[-1] for event in grouped["CRITICAL"]] == ["event-0", "event-1"]
    assert [event.rsplit(" ", 1)[-1] for event in grouped["ERROR"]] == ["event-2", "event-3"]


def test_get_events_by_category_from_dir_missing_files_report_read_error(tmp_path) -> None:
    grouped = get_events_by_category_from_dir(tmp_path)

    assert len(grouped["ERROR"]) == 1
    assert "failed to read" in grouped["ERROR"][0]
