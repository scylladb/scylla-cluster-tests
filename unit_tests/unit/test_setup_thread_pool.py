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

"""setUp's cluster setup thread pool stops cluster setup when setUp fails (SCT-1734)."""

import logging
import threading
import time
import unittest.mock

import pytest

from sdcm import tester
from sdcm.test_config import TestConfig
from sdcm.tester import ClusterTester, CriticalTestFailure, cluster_setup_thread_pool

TASK_BLOCK_SEC = 20


class SetupFailedError(Exception):
    """An ordinary setUp failure, such as a loader that failed its setup."""


@pytest.fixture(name="release")
def release_fixture():
    """Releases the blocked tasks at the end, so no thread outlives the test."""
    release = threading.Event()
    yield release
    release.set()


def _fail_while_a_task_runs(exc: BaseException, task, futures: dict) -> None:
    """Raise `exc` in the pool's block while `task` runs on its only thread and a second task waits."""
    started = threading.Event()

    def running_task():
        started.set()
        task()

    with cluster_setup_thread_pool(max_workers=1) as executor:
        futures["running"] = executor.submit(running_task)
        futures["queued"] = executor.submit(running_task)
        assert started.wait(5)
        raise exc


def test_a_critical_failure_waits_for_running_tasks_to_stop():
    """After a CRITICAL event, setUp waits for the running task, which stops once cluster setup is stopped."""
    futures = {}

    with pytest.raises(CriticalTestFailure):
        _fail_while_a_task_runs(
            CriticalTestFailure("Critical Error has failed the test"),
            lambda: TestConfig.STOP_CLUSTER_SETUP.wait(TASK_BLOCK_SEC),
            futures,
        )

    assert futures["running"].done()
    assert futures["queued"].cancelled()


def test_a_critical_failure_stops_waiting_for_a_stuck_task(release, monkeypatch, caplog):
    """A task that doesn't stop holds setUp only CLUSTER_SETUP_STOP_TIMEOUT seconds, so tearDown still runs."""
    monkeypatch.setattr(tester, "CLUSTER_SETUP_STOP_TIMEOUT", 0.5)
    futures = {}

    start = time.perf_counter()
    with caplog.at_level(logging.WARNING, logger=tester.TEST_LOG.name), pytest.raises(CriticalTestFailure):
        _fail_while_a_task_runs(
            CriticalTestFailure("Critical Error has failed the test"), lambda: release.wait(TASK_BLOCK_SEC), futures
        )

    assert time.perf_counter() - start < TASK_BLOCK_SEC
    assert futures["queued"].cancelled()
    assert not futures["running"].done()
    assert TestConfig.STOP_CLUSTER_SETUP.is_set()
    assert "1 cluster setup thread(s) still running 0.5 s after the test was killed; tearDown starts anyway" in (
        caplog.messages
    )


def test_an_ordinary_failure_waits_for_running_tasks_after_stopping_cluster_setup():
    """Any other failure waits for the running task, which stops once cluster setup is stopped."""
    futures = {}

    with pytest.raises(SetupFailedError):
        _fail_while_a_task_runs(
            SetupFailedError("loader setup failed"),
            lambda: TestConfig.STOP_CLUSTER_SETUP.wait(TASK_BLOCK_SEC),
            futures,
        )

    assert futures["running"].done()
    assert futures["queued"].cancelled()


def test_a_successful_block_waits_for_its_tasks():
    finished = []

    with cluster_setup_thread_pool(max_workers=2) as executor:
        for task_id in range(2):
            executor.submit(lambda task_id=task_id: (time.sleep(0.2), finished.append(task_id)))

    assert sorted(finished) == [0, 1]
    assert not TestConfig.STOP_CLUSTER_SETUP.is_set()


def test_kill_test_stops_cluster_setup(monkeypatch):
    monkeypatch.setattr("sdcm.tester.os.kill", lambda pid, sig: None)
    cluster_tester = object.__new__(ClusterTester)
    cluster_tester.result = unittest.mock.Mock()
    cluster_tester.test_config = TestConfig()

    cluster_tester.kill_test(("TestFailure", None, None))

    assert TestConfig.STOP_CLUSTER_SETUP.is_set()
