from unittest import mock

import pytest
import tenacity

from sdcm import wait
from sdcm.nemesis import NemesisRunner
from unit_tests.unit.nemesis import TestRunner


@pytest.fixture()
def sleep_mock():
    """Patch time.sleep and yield the mock."""
    with mock.patch("time.sleep") as sleep_mock:
        yield sleep_mock


@pytest.fixture()
def runner(sleep_mock):
    """A TestRunner with SkipPerIssues patched to False."""
    runner = TestRunner()
    with mock.patch("sdcm.nemesis.SkipPerIssues", return_value=False):
        yield runner


def test_disrupt_validate_hh_short_downtime_polls_until_hints_stop_then_verifies_drops(runner):
    """Hints in progress twice then done: the check runs 3 times and drops/errors are verified once."""
    runner.tester.hints_sending_in_progress.side_effect = [True, True, False]

    NemesisRunner.disrupt_validate_hh_short_downtime(runner)

    assert runner.tester.hints_sending_in_progress.call_count == 3
    runner.tester.verify_no_drops_and_errors.assert_called_once()


def test_disrupt_validate_hh_short_downtime_waits_60s_before_first_hints_check(runner, sleep_mock):
    """sleep(60) comes before the only hints check, and drops/errors are verified once."""
    runner.tester.hints_sending_in_progress.return_value = False
    calls = mock.Mock()
    calls.attach_mock(sleep_mock, "sleep")
    calls.attach_mock(runner.tester.hints_sending_in_progress, "hints")

    NemesisRunner.disrupt_validate_hh_short_downtime(runner)

    assert calls.mock_calls.index(mock.call.sleep(60)) < calls.mock_calls.index(mock.call.hints())
    runner.tester.hints_sending_in_progress.assert_called_once()
    runner.tester.verify_no_drops_and_errors.assert_called_once()


def test_disrupt_validate_hh_short_downtime_empty_prometheus_answer_fails_before_wait(runner):
    """An empty Prometheus answer raises from the first hints check; only the node-UN wait runs and drops/errors are not verified."""
    # the error that the @retrying of the real check raises after its last try
    runner.tester.hints_sending_in_progress.side_effect = AssertionError("No results from Prometheus")

    with (
        mock.patch("sdcm.nemesis.wait.wait_for", wraps=wait.wait_for) as wait_for,
        pytest.raises(AssertionError, match="No results from Prometheus"),
    ):
        NemesisRunner.disrupt_validate_hh_short_downtime(runner)

    runner.tester.hints_sending_in_progress.assert_called_once()
    # only the wait for the target node to be UN ran
    assert wait_for.call_count == 1
    runner.tester.verify_no_drops_and_errors.assert_not_called()


def test_disrupt_validate_hh_short_downtime_hints_never_stop_fails_too_slow(runner):
    """Hints that never stop raise "Hints are sent too slow" after 4 checks; drops/errors are not verified."""
    runner.tester.hints_sending_in_progress.return_value = True

    # stop every wait after 3 attempts in place of its timeout
    with (
        mock.patch("sdcm.wait.tenacity.stop_after_delay", return_value=tenacity.stop_after_attempt(3)),
        pytest.raises(AssertionError, match="Hints are sent too slow"),
    ):
        NemesisRunner.disrupt_validate_hh_short_downtime(runner)

    # the first check before the wait, then 3 attempts of the wait
    assert runner.tester.hints_sending_in_progress.call_count == 4
    runner.tester.verify_no_drops_and_errors.assert_not_called()
