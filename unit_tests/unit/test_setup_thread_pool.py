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
# Copyright (c) 2026 ScyllaDB

"""The thread pool in which setUp creates the clusters stops cluster setup when setUp fails (SCT-1734)."""

import signal
import threading
import time
import unittest.mock

import pytest

from sdcm.test_config import TestConfig
from sdcm.tester import ClusterTester, CriticalTestFailure, cluster_setup_thread_pool

TASK_BLOCK_SEC = 20


class SetupFailedError(Exception):
    """An ordinary setUp failure, such as a loader that failed its setup."""


def _fail_while_a_task_runs(exc: BaseException, task, futures: dict) -> None:
    """Raise `exc` in the pool's block while `task` runs on its only thread and a second task waits."""
    started = threading.Event()

    def running_task():
        started.set()
        return task()

    with cluster_setup_thread_pool(max_workers=1) as executor:
        futures["running"] = executor.submit(running_task)
        futures["queued"] = executor.submit(running_task)
        assert started.wait(5)
        raise exc


@pytest.mark.parametrize(
    "exc",
    [
        pytest.param(CriticalTestFailure("Critical Error has failed the test"), id="critical-event"),
        pytest.param(SetupFailedError("loader setup failed"), id="ordinary-failure"),
    ],
)
def test_a_failure_stops_cluster_setup_then_waits_for_the_running_task(exc):
    """A failed setUp stops cluster setup, so the running task stops, and the pool waits for it (SCT-1734)."""
    futures = {}

    def stopped_task():
        stopped = TestConfig.STOP_CLUSTER_SETUP.wait(TASK_BLOCK_SEC)
        # The pool sets the flag before it cancels the queued task; finishing first would let the worker run it
        deadline = time.perf_counter() + TASK_BLOCK_SEC
        while not futures["queued"].cancelled() and time.perf_counter() < deadline:
            time.sleep(0.01)
        return stopped

    start = time.perf_counter()
    with pytest.raises(type(exc)):
        _fail_while_a_task_runs(exc, stopped_task, futures)

    assert time.perf_counter() - start < TASK_BLOCK_SEC
    assert futures["running"].result() is True, "the running task wasn't stopped"
    assert futures["queued"].cancelled()


class SecondCriticalEvent(BaseException):
    """Like the CriticalTestFailure that a second CRITICAL event raises while the pool waits for its threads."""


def test_a_second_critical_event_during_the_wait_keeps_cluster_setup_stopped():
    """The flag must stay set while setup threads run, even when a second CRITICAL event interrupts the wait."""
    release = threading.Event()
    main_thread_id = threading.main_thread().ident

    def task_that_outlives_the_wait():
        TestConfig.STOP_CLUSTER_SETUP.wait(TASK_BLOCK_SEC)
        signal.pthread_kill(main_thread_id, signal.SIGUSR1)  # interrupts the pool's executor.shutdown(wait=True)
        release.wait(TASK_BLOCK_SEC)

    def raise_second_critical_event(signum, frame):
        raise SecondCriticalEvent

    previous_handler = signal.signal(signal.SIGUSR1, raise_second_critical_event)
    try:
        with pytest.raises(SecondCriticalEvent):
            _fail_while_a_task_runs(CriticalTestFailure("first"), task_that_outlives_the_wait, {})
        assert TestConfig.STOP_CLUSTER_SETUP.is_set(), "the flag was cleared while a setup thread still runs"
    finally:
        signal.signal(signal.SIGUSR1, previous_handler)
        release.set()


def test_the_pool_starts_with_cluster_setup_not_stopped():
    """The pool clears a stop flag that an earlier failed setUp left set, so the new setup can wait for its nodes."""
    TestConfig.STOP_CLUSTER_SETUP.set()  # left set by an earlier failed setUp

    with cluster_setup_thread_pool(max_workers=1):
        assert not TestConfig.STOP_CLUSTER_SETUP.is_set()


def test_a_successful_block_waits_for_its_tasks():
    """A block that doesn't fail waits for all its tasks and leaves cluster setup not stopped."""
    finished = []

    with cluster_setup_thread_pool(max_workers=2) as executor:
        for task_id in range(2):
            executor.submit(lambda task_id=task_id: (time.sleep(0.2), finished.append(task_id)))

    assert sorted(finished) == [0, 1]
    assert not TestConfig.STOP_CLUSTER_SETUP.is_set()


def kill_test(monkeypatch) -> None:
    """Run ClusterTester.kill_test() as the events analyzer does on a CRITICAL event, without sending SIGUSR2."""
    monkeypatch.setattr("sdcm.tester.os.kill", lambda pid, sig: None)
    cluster_tester = object.__new__(ClusterTester)
    cluster_tester.result = unittest.mock.Mock()
    cluster_tester.test_config = TestConfig()
    cluster_tester.kill_test(("TestFailure", None, None))


def test_kill_test_during_cluster_setup_stops_it(monkeypatch):
    """A CRITICAL event while setUp creates the clusters stops cluster setup."""
    with cluster_setup_thread_pool(max_workers=1):
        kill_test(monkeypatch)
        stopped = TestConfig.STOP_CLUSTER_SETUP.is_set()

    assert stopped


def test_kill_test_after_cluster_setup_leaves_wait_for_init_alone(monkeypatch):
    """A nemesis that adds a node waits in wait_for_init too; a CRITICAL event must not make it terminate the node."""
    with cluster_setup_thread_pool(max_workers=1):
        pass

    kill_test(monkeypatch)

    assert not TestConfig.STOP_CLUSTER_SETUP.is_set()
