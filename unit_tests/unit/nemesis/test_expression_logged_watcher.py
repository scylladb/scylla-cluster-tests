"""Tests for NemesisRunner._call_disrupt_func_after_expression_logged."""

import threading
from unittest.mock import MagicMock

import pytest

from sdcm.nemesis import NemesisRunner
from unit_tests.unit.nemesis import make_mock_node


@pytest.fixture
def runner():
    return MagicMock(target_node=make_mock_node())


def watch(runner, log_follower, disrupt_func, timeout, stop_event=None):
    NemesisRunner._call_disrupt_func_after_expression_logged(
        runner,
        log_follower=log_follower,
        disrupt_func=disrupt_func,
        disrupt_func_kwargs={},
        sleep=0.01,
        delay=0,
        timeout=timeout,
        stop_event=stop_event,
    )


def test_watcher_expression_logged_calls_disrupt_func(runner, events_function_scope):
    disrupt_func = MagicMock()

    watch(runner, log_follower=["raft_topology - start streaming"], disrupt_func=disrupt_func, timeout=5)

    disrupt_func.assert_called_once_with()


def test_watcher_stop_event_set_returns_without_disrupt(runner, events_function_scope):
    """The watcher stops when the decommission command returns, and does not wait for the full timeout."""
    disrupt_func = MagicMock()
    stop_event = threading.Event()
    stop_event.set()
    watcher_thread = threading.Thread(
        target=watch,
        kwargs={
            "runner": runner,
            "log_follower": [],
            "disrupt_func": disrupt_func,
            "timeout": 600,
            "stop_event": stop_event,
        },
    )

    watcher_thread.start()
    watcher_thread.join(timeout=10)

    assert not watcher_thread.is_alive()
    disrupt_func.assert_not_called()


def test_watcher_timeout_without_expression_returns_without_disrupt(runner, events_function_scope):
    disrupt_func = MagicMock()

    watch(runner, log_follower=[], disrupt_func=disrupt_func, timeout=0.05)

    disrupt_func.assert_not_called()
