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

"""The kill path from a CRITICAL event to the main thread logs each step (SCT-1734)."""

import logging
import signal
import unittest.mock

import pytest

from sdcm import tester
from sdcm.tester import ClusterTester, CriticalTestFailure, critical_failure_handler


def test_kill_test_logs_before_and_after_sending_sigusr2(monkeypatch, caplog):
    """kill_test logs the thread, sends SIGUSR2, logs the pid and records the failure."""
    sent = []
    monkeypatch.setattr(tester.os, "kill", lambda pid, sig: sent.append(sig))
    cluster_tester = object.__new__(ClusterTester)
    cluster_tester.result = unittest.mock.Mock()
    cluster_tester.test_config = unittest.mock.Mock()

    with caplog.at_level(logging.WARNING, logger=tester.TEST_LOG.name):
        cluster_tester.kill_test(("TestFailure", None, None))

    messages = [record.getMessage() for record in caplog.records]
    assert sent == [signal.SIGUSR2]
    assert messages[0].startswith("Killing the test from thread MainThread")
    assert messages[1].startswith("Sent SIGUSR2 to pid")
    cluster_tester.result.addFailure.assert_called_once()


@pytest.mark.parametrize("teardown_started", [False, True])
def test_sigusr2_handler_logs_the_thread_it_runs_in(monkeypatch, caplog, teardown_started):
    """The SIGUSR2 handler logs its thread, and raises CriticalTestFailure only before teardown."""
    test_config = unittest.mock.Mock()
    test_config.return_value.tester_obj.return_value.teardown_started = teardown_started
    monkeypatch.setattr(tester, "TestConfig", test_config)

    with caplog.at_level(logging.WARNING, logger=tester.TEST_LOG.name):
        if teardown_started:
            critical_failure_handler(signal.SIGUSR2, None)
        else:
            with pytest.raises(CriticalTestFailure):
                critical_failure_handler(signal.SIGUSR2, None)

    assert "SIGUSR2 handler running in thread MainThread" in caplog.messages
