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

    start = time.perf_counter()
    with pytest.raises(type(exc)):
        _fail_while_a_task_runs(exc, lambda: TestConfig.STOP_CLUSTER_SETUP.wait(TASK_BLOCK_SEC), futures)

    assert time.perf_counter() - start < TASK_BLOCK_SEC
    assert futures["running"].result() is True, "the running task wasn't stopped"
    assert futures["queued"].cancelled()
    assert not TestConfig.STOP_CLUSTER_SETUP.is_set(), "the flag outlived the pool"


def test_a_successful_block_waits_for_its_tasks():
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
    with cluster_setup_thread_pool(max_workers=1):
        kill_test(monkeypatch)
        stopped = TestConfig.STOP_CLUSTER_SETUP.is_set()

    assert stopped
    assert not TestConfig.STOP_CLUSTER_SETUP.is_set(), "the flag outlived the pool"


def test_kill_test_after_cluster_setup_leaves_wait_for_init_alone(monkeypatch):
    """A nemesis that adds a node waits in wait_for_init too; a CRITICAL event must not make it terminate the node."""
    with cluster_setup_thread_pool(max_workers=1):
        pass

    kill_test(monkeypatch)

    assert not TestConfig.STOP_CLUSTER_SETUP.is_set()
