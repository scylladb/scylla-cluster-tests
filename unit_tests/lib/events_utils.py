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

import shutil
import tempfile
import time
import unittest.mock
from contextlib import contextmanager

from sdcm.sct_events.event_counter import get_events_counter
from sdcm.sct_events.events_device import SUB_POLLING_TIMEOUT, get_events_main_device, start_events_main_device
from sdcm.sct_events.events_processes import EventsProcessesRegistry
from sdcm.sct_events.file_logger import get_events_logger
from sdcm.sct_events.setup import start_events_device, stop_events_device


class EventsUtilsMixin:
    """Mixin that starts the **real** events infrastructure (multiprocessing, ZMQ, file I/O).

    ``setup_events_processes`` launches ``EventsDevice`` plus up to six subscriber
    processes and waits until they subscribe.  This is correct for tests that
    exercise the events subsystem itself, but too heavy for tests that merely
    need events to be captured so their side-effects can be asserted: every event
    crosses processes and ZMQ, so the tests wait for its delivery.

    For the latter category, prefer the ``events`` / ``events_function_scope``
    pytest fixtures (defined in ``unit_tests/conftest.py``), which inject a
    synchronous, in-memory ``FakeEventsDevice`` with zero start-up cost.
    """

    temp_dir = None
    events_processes_registry = None
    events_processes_registry_patcher = None
    events_main_device = None

    @classmethod
    def setup_events_processes(cls, events_device: bool, events_main_device: bool, registry_patcher: bool):
        """TestConfig own copy of Events Device machinery."""
        cls.temp_dir = tempfile.mkdtemp()
        cls.events_processes_registry = EventsProcessesRegistry(log_dir=cls.temp_dir)
        if registry_patcher:
            cls.events_processes_registry_patcher = unittest.mock.patch(
                "sdcm.sct_events.base.SctEvent._events_processes_registry", cls.events_processes_registry
            )
            cls.events_processes_registry_patcher.start()
        if events_device:
            start_events_device(_registry=cls.events_processes_registry)
        elif events_main_device:
            start_events_main_device(_registry=cls.events_processes_registry)
        cls.events_main_device = get_events_main_device(_registry=cls.events_processes_registry)

    @classmethod
    def teardown_events_processes(cls):
        """Stop the events device, undo the registry patch and remove the temp log dir."""
        stop_events_device(_registry=cls.events_processes_registry)
        if cls.events_processes_registry_patcher:
            cls.events_processes_registry_patcher.stop()
        shutil.rmtree(cls.temp_dir)

    @contextmanager
    def wait_for_new_subscribers(self, count: int = 1):
        """Wait, after the block, until the main device has received `count` more subscriptions."""
        expected = self.events_main_device.subscribers + count
        yield
        self.events_main_device.wait_for_subscribers(expected)

    @contextmanager
    def wait_for_n_events(self, subscriber, count: int, timeout: float = 1):
        """Wait for `subscriber` to process `count` more events, tolerating a stalled publisher.

        `timeout` is the patience for a *single* event rather than for the whole batch:
        `EventsDevice` sends one event at a time and waits for a delivery confirmation on its own
        SUB socket after each `send()`, giving up only after `SUB_POLLING_TIMEOUT`.  A confirmation
        that gets lost -- routine when CI packs several pytest-xdist workers onto one builder --
        therefore stalls the publisher for a whole second before it even sends the next event, so a
        batch of `count` events can trickle in over `count * SUB_POLLING_TIMEOUT` no matter how
        fast the subscriber is.  Restarting the countdown on every event received keeps a pipeline
        that delivers nothing failing fast, while no longer failing one that is merely slow.
        """
        events_before = subscriber.events_counter

        yield

        self.wait_for_events_processed(subscriber, events_before=events_before, count=count, timeout=timeout)

    @contextmanager
    def wait_for_published_events(self, subscriber, timeout: float = 1):
        """Wait, after the block, until `subscriber` has processed every event the block published.

        For blocks that publish an unknown number of events, such as `enable_default_filters()`.
        """
        events_before = subscriber.events_counter
        published_before = self.events_main_device.events_counter

        yield

        published = self.events_main_device.events_counter - published_before
        self.wait_for_events_processed(subscriber, events_before=events_before, count=published, timeout=timeout)

    @staticmethod
    def wait_for_events_processed(subscriber, events_before: int, count: int, timeout: float) -> None:
        """Wait until `subscriber` has processed `count` events after `events_before`, see `wait_for_n_events`."""
        last_event_n = events_before + count
        per_event_timeout = max(timeout, 2 * SUB_POLLING_TIMEOUT / 1000)
        end_time = time.perf_counter() + per_event_timeout
        events_seen = subscriber.events_counter
        while events_seen < last_event_n and time.perf_counter() < end_time:
            time.sleep(0.01)
            if (events_now := subscriber.events_counter) > events_seen:
                events_seen = events_now
                end_time = time.perf_counter() + per_event_timeout

        assert last_event_n <= subscriber.events_counter, (
            f"Subscriber {subscriber} received {subscriber.events_counter - events_before} of {count} events "
            f"and then stalled for {per_event_timeout} seconds"
        )

    @classmethod
    def get_events_logger(cls):
        """Return the file logger subscriber of this class events registry."""
        return get_events_logger(_registry=cls.events_processes_registry)

    @classmethod
    def get_events_counter(cls):
        """Return the events counter subscriber of this class events registry."""
        return get_events_counter(_registry=cls.events_processes_registry)

    @classmethod
    def get_raw_events_log(cls):
        """Return the path of the raw events log written by the main events device."""
        return get_events_main_device(_registry=cls.events_processes_registry).raw_events_log
