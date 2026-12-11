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

"""How `test_custom_time` keeps running stress_cmd until `minimum_nemesis_to_execute` nemeses were executed.

A scale test ends by the growth of the cluster and one stress_cmd round, so the number of nemeses it runs is
small and left to chance. With the minimum, stress_cmd is run again, one round after another, until enough
nemeses ran to their end.
"""

import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from argus.common.enums import NemesisStatus
from sdcm.nemesis import NemesisRunner
from sdcm.sct_events import Severity
from unit_tests.unit.longevity.fake_longevity import StubbedLongevityTest, stress_thread
from unit_tests.unit.nemesis import nemesis_config, params_with_nemesis

pytestmark = pytest.mark.usefixtures("info_event")  # no test of this module publishes a real InfoEvent


class FakeNemesisRunner:
    """A nemesis thread of the test: only what the count of executed nemeses reads."""

    executed_count = NemesisRunner.executed_count

    def __init__(self):
        self.operation_log = []

    def finish(self, *statuses: NemesisStatus) -> None:
        """Log one nemesis that ended with each of `statuses`."""
        self.operation_log.extend({"operation": "SomeNemesis", "subtype": status.value} for status in statuses)


class RoundsLongevityTest(StubbedLongevityTest):
    """Runs the rounds of stress_cmd for real, with `during_round(number)` called while each new round runs."""

    def __init__(self, minimum, during_round=lambda number: None, runners=1):
        super().__init__({"stress_cmd": ["cassandra-stress write duration=10m"], "minimum_nemesis_to_execute": minimum})
        self.rounds = 0
        self.start_time = self.setup_start_time = time.time()  # a cluster setup that took no time
        self._duration = 600
        self.db_cluster = SimpleNamespace(
            nemesis=[FakeNemesisRunner() for _ in range(runners)],
            nemesis_threads=[SimpleNamespace(is_alive=lambda: True) for _ in range(runners)],
        )
        self.during_round = during_round

    @property
    def runner(self) -> FakeNemesisRunner:
        """The first nemesis thread of the test."""
        return self.db_cluster.nemesis[0]

    def assemble_and_run_all_stress_cmd(self, stress_queue, stress_cmd, keyspace_num):
        """Run one more round, which ends at once, and call `during_round` with its number."""
        self.rounds += 1
        assert self.rounds <= 20, "the rounds of stress_cmd do not stop"
        stress_queue.append(stress_thread(failed=self.during_round(self.rounds) == "fail"))

    def _grow_cluster_to_target_size(self, stop_event=None, creating_batch=None):
        pass

    def run_rounds(self, first_round=None, first_round_took: float = 0) -> list:
        """Run `run_stress_cmd_rounds` with a first round that ended, and return the queue of all the rounds.

        The rounds that follow end at once. `first_round_took` is how long the first one took, in seconds.
        """
        first_round = [stress_thread()] if first_round is None else first_round
        stress_queue = list(first_round)
        self.run_stress_cmd_rounds(
            stress_queue, first_round, keyspace_num=1, round_started=time.time() - first_round_took
        )
        return stress_queue

    def leave_time(self, seconds: float) -> None:
        """Leave `seconds` of the test_duration, for a test whose cluster setup took no time."""
        self.start_time = self.setup_start_time = time.time() - self.test_duration * 60 + seconds


class FlowLongevityTest(StubbedLongevityTest):
    """Runs `test_custom_time` with no cluster, and records in `calls` where the rounds for the minimum are run."""

    def __init__(self, params):
        super().__init__(params)
        self.run_prepare_write_cmd = MagicMock()
        self._grow_cluster_to_target_size = MagicMock()

    def assemble_and_run_all_stress_cmd(self, stress_queue, stress_cmd, keyspace_num):
        """Queue a stand-in for the first stress_cmd round."""
        stress_queue.append("stress_cmd round")

    def _run_all_stress_cmds(self, stress_queue, params):
        self.calls.append("stress_read_cmd")

    def run_stress_cmd_rounds(self, stress_queue, stress_round, keyspace_num, growth=None, round_started=None):
        """Record the call, with the round, whether a growth was passed and whether the round start was."""
        # the growth flow does not need the start of the first round: that round is never checked for the nemesis
        timed = round_started is not None and time.time() - round_started < 10
        self.calls.append(("rounds", list(stress_round), "growing" if growth else "not growing", timed))


def messages(event: MagicMock) -> list[str]:
    """The messages of the events that were created from the mock `event`."""
    return [call.kwargs["message"] for call in event.call_args_list]


def round_that_ends_with_the_growth(test: RoundsLongevityTest) -> list:
    """A stress round of `test` that ends when its growth is done, and not before.

    The growth is a Future that `_grow_cluster_under_stress` creates and hands to `run_stress_cmd_rounds`. The
    round ends in a done callback of that Future, so the growth is done for whoever sees that the round ended.
    """
    thread = stress_thread(ended=False)
    run_stress_cmd_rounds = test.run_stress_cmd_rounds

    def run_stress_cmd_rounds_with_the_round(stress_queue, stress_round, keyspace_num, growth):
        growth.add_done_callback(lambda _: thread.results_futures[0].set_result(None))
        run_stress_cmd_rounds(stress_queue, stress_round, keyspace_num, growth)

    test.run_stress_cmd_rounds = run_stress_cmd_rounds_with_the_round
    return [thread]


@pytest.fixture
def python_thread():
    """A started stand-in for a `python_thread` stress command: a plain thread, with no results_futures.

    It runs until its `can_end` is set, and sets its `ended` a moment later.
    """
    can_end, ended = threading.Event(), threading.Event()

    def run():
        can_end.wait(timeout=10)
        threading.Event().wait(0.1)
        ended.set()

    thread = threading.Thread(target=run, daemon=True, name="KafkaProducerThread")
    thread.failed = False
    thread.can_end, thread.ended = can_end, ended
    thread.start()
    yield thread
    can_end.set()
    thread.join(timeout=10)


def test_stress_is_run_again_until_the_minimum_is_reached(info_event, framework_event):
    """stress_cmd runs one more round at a time, with an info event each, until enough nemeses ended."""
    # one nemesis ended during the first round, and one more ends in each round that follows
    test = RoundsLongevityTest(minimum=3, during_round=lambda _: test.runner.finish(NemesisStatus.SUCCEEDED))
    test.runner.finish(NemesisStatus.SUCCEEDED)

    stress_queue = test.run_rounds()

    assert test.rounds == 2
    assert len(stress_queue) == 3  # every round stays queued, to be verified with the rest of the load
    assert messages(info_event) == [
        "1 of the minimum of 3 nemeses were executed, running stress_cmd again",
        "2 of the minimum of 3 nemeses were executed, running stress_cmd again",
        "3 nemeses were executed, the minimum of 3 is reached",
    ]
    framework_event.assert_not_called()


def test_stress_is_not_run_again_when_the_minimum_is_reached_in_the_first_round(info_event):
    """With the minimum reached when the first round ends, no more rounds run."""
    test = RoundsLongevityTest(minimum=2)
    test.runner.finish(NemesisStatus.SUCCEEDED, NemesisStatus.SUCCEEDED, NemesisStatus.SUCCEEDED)

    test.run_rounds()

    assert test.rounds == 0
    assert messages(info_event) == ["3 nemeses were executed, the minimum of 2 is reached"]


@pytest.mark.parametrize(
    "statuses_per_round, expected_rounds",
    [
        pytest.param([[NemesisStatus.SKIPPED] * 3, [NemesisStatus.SUCCEEDED] * 2], 2, id="skipped-are-not-counted"),
        pytest.param([[NemesisStatus.FAILED], [NemesisStatus.FAILED]], 2, id="failed-are-counted"),
        pytest.param([[NemesisStatus.SKIPPED, NemesisStatus.FAILED, NemesisStatus.SUCCEEDED]], 1, id="mixed"),
    ],
)
def test_only_the_nemeses_that_ran_are_counted(statuses_per_round, expected_rounds):
    """A skipped nemesis does not count toward the minimum, and one that failed does."""
    test = RoundsLongevityTest(
        minimum=2, during_round=lambda number: test.runner.finish(*statuses_per_round[number - 1])
    )

    test.run_rounds()

    assert test.rounds == expected_rounds


def test_the_nemeses_of_all_the_nemesis_threads_are_counted():
    """The executed nemeses of all the nemesis threads are summed against the minimum."""
    test = RoundsLongevityTest(minimum=2, runners=2)
    for runner in test.db_cluster.nemesis:
        runner.finish(NemesisStatus.SUCCEEDED)

    test.run_rounds()

    assert test.rounds == 0


@pytest.mark.parametrize("minimum", [0, None], ids=["zero", "unset"])
def test_without_a_minimum_stress_is_not_run_again(minimum, info_event):
    """With a minimum of 0, or none, stress_cmd is not run again and no event is published."""
    test = RoundsLongevityTest(minimum=minimum)

    test.run_rounds()

    assert test.rounds == 0
    info_event.assert_not_called()


@pytest.mark.parametrize(
    "time_left, expected_rounds",
    [
        # a round of 10 minutes needs 600 seconds, and 300 more (STRESS_ROUND_MARGIN)
        pytest.param(880, 0, id="one-more-round-does-not-fit"),
        pytest.param(920, 1, id="one-more-round-fits"),
    ],
)
def test_stress_is_run_again_only_when_one_more_round_fits_in_the_test_duration(
    time_left, expected_rounds, info_event, framework_event
):
    """A round starts only while the time of the last one, and the margin, are left; else a warning event."""
    # no nemesis ever ends: only the duration of the test stops the rounds
    test = RoundsLongevityTest(minimum=5, during_round=lambda _: test.leave_time(100))
    test.leave_time(time_left)

    test.run_rounds(first_round_took=600)

    assert test.rounds == expected_rounds
    framework_event.return_value.publish.assert_called_once_with()
    assert framework_event.call_args.kwargs["severity"] == Severity.WARNING
    message = framework_event.call_args.kwargs["message"]
    assert message.startswith("Only 0 of the minimum of 5 nemeses were executed, and stress_cmd is not run again")
    if expected_rounds:  # the round that was run took no time, and even so the 100 seconds left are too few
        assert "the last round took 0 seconds, one more can take 300 seconds longer" in message
        assert messages(info_event) == ["0 of the minimum of 5 nemeses were executed, running stress_cmd again"]
    else:
        assert "the last round took 600 seconds, one more can take 300 seconds longer" in message
        info_event.assert_not_called()


def test_the_time_left_for_a_round_is_counted_from_the_start_of_the_cluster_setup(framework_event):
    """After a long cluster setup no round is started, though the timeout of the test is still far."""
    # the Jenkins stage that runs the test counts test_duration from the start of the setup
    test = RoundsLongevityTest(minimum=5)
    test.setup_start_time = test.start_time - 9.8 * 3600  # the setup took 9.8 of the 10 hours of test_duration

    test.run_rounds(first_round_took=600)

    assert test.rounds == 0
    framework_event.return_value.publish.assert_called_once_with()
    assert framework_event.call_args.kwargs["severity"] == Severity.WARNING
    assert framework_event.call_args.kwargs["message"].endswith(
        "seconds are left of the test_duration, counted from the start of the cluster setup"
    )


def test_stress_is_not_run_again_when_no_nemesis_thread_is_running(framework_event):
    """With every nemesis thread dead, the rounds stop below the minimum with a warning event."""
    test = RoundsLongevityTest(minimum=5)
    test.runner.finish(NemesisStatus.SUCCEEDED)
    test.db_cluster.nemesis_threads = [SimpleNamespace(is_alive=lambda: False)]

    test.run_rounds()

    assert test.rounds == 0
    framework_event.return_value.publish.assert_called_once_with()
    assert framework_event.call_args.kwargs["severity"] == Severity.WARNING
    assert framework_event.call_args.kwargs["message"] == (
        "Only 1 of the minimum of 5 nemeses were executed, and stress_cmd is not run again:"
        " no nemesis thread is running"
    )


def test_stress_is_not_run_again_when_the_test_has_no_nemesis_thread(framework_event):
    """A test with no nemesis thread runs no more rounds, and publishes a warning event."""
    test = RoundsLongevityTest(minimum=5, runners=0)  # the nemesis stage is skipped

    test.run_rounds()

    assert test.rounds == 0
    framework_event.return_value.publish.assert_called_once_with()
    assert framework_event.call_args.kwargs["message"].endswith("no nemesis thread is running")


@pytest.mark.parametrize(
    "attributes",
    [
        pytest.param({}, id="no-timeout"),  # KafkaCDCReaderThread has none
        pytest.param({"timeout": 600}, id="ends-within-its-timeout"),
    ],
)
def test_a_stress_command_that_is_a_plain_thread_is_waited_for(python_thread, attributes):
    """A round that is a plain thread, with no results_futures, is joined before the nemeses are counted."""
    vars(python_thread).update(attributes)
    test = RoundsLongevityTest(minimum=1, during_round=lambda _: test.runner.finish(NemesisStatus.SUCCEEDED))
    python_thread.can_end.set()

    test.run_rounds(first_round=[python_thread])

    assert python_thread.ended.is_set()  # the first round was waited for before the count was checked
    assert test.rounds == 1


def test_a_plain_thread_that_does_not_end_is_not_waited_for_longer_than_its_timeout(monkeypatch, python_thread):
    """A plain thread still running after its timeout, and the margin, raises a TimeoutError that names it."""
    monkeypatch.setattr("longevity_test.STRESS_ROUND_MARGIN", 0.01)
    python_thread.timeout = 0.02
    test = RoundsLongevityTest(minimum=5)

    with pytest.raises(TimeoutError, match="The stress thread KafkaProducerThread is still running after 0.03 seconds"):
        test.run_rounds(first_round=[python_thread])

    assert test.rounds == 0


def test_a_round_that_failed_is_not_run_again_for_the_minimum(info_event, framework_event):
    """A round that failed stops the rounds below the minimum, with an error event."""
    test = RoundsLongevityTest(minimum=5, during_round=lambda _: "fail")

    stress_queue = test.run_rounds()

    assert test.rounds == 1
    assert len(stress_queue) == 2  # the failed round stays queued too, for the final verification
    framework_event.return_value.publish.assert_called_once_with()
    assert framework_event.call_args.kwargs["severity"] == Severity.ERROR
    assert framework_event.call_args.kwargs["message"] == "stress_cmd failed, so it is not run again"
    assert len(info_event.call_args_list) == 1  # no "running stress_cmd again" for the round that was not run


def test_a_round_that_does_not_end_is_not_waited_for_longer_than_its_results(info_event):
    """A round still running after its results_timeout raises a TimeoutError that names its command."""
    # reading the results of a stress thread waits `results_timeout` seconds for its tasks, and so does the round
    test = RoundsLongevityTest(minimum=5)
    stuck = stress_thread(ended=False, results_timeout=0.05)

    with pytest.raises(TimeoutError, match="1 of the 1 stress tasks of 'cassandra-stress write' are still running"):
        test.run_rounds(first_round=[stuck])

    assert test.rounds == 0
    info_event.assert_not_called()


def test_without_a_stress_round_nothing_is_run_for_the_minimum():
    """With no stress round to wait for, no round is run for the minimum."""
    test = RoundsLongevityTest(minimum=5)

    assert test.run_rounds(first_round=[]) == []
    assert test.rounds == 0


def test_after_the_growth_stress_is_run_again_until_the_minimum_is_reached(info_event):
    """After the round on the full-size cluster, more rounds run until the minimum is reached."""
    # the growth ends during the first round; the nemeses end in the round on the full-size cluster and after it
    test = RoundsLongevityTest(
        minimum=2, during_round=lambda number: test.runner.finish(*[NemesisStatus.SUCCEEDED] * (number - 1))
    )
    first_round = round_that_ends_with_the_growth(test)

    test._grow_cluster_under_stress(list(first_round), first_round, keyspace_num=1)

    # the round on the full-size cluster, where no nemesis ended, then one with one nemesis, then one with two
    assert test.rounds == 3
    assert messages(info_event) == [
        "The cluster reached its target size, running stress_cmd once more on the full-size cluster",
        "0 of the minimum of 2 nemeses were executed, running stress_cmd again",
        "1 of the minimum of 2 nemeses were executed, running stress_cmd again",
        "3 nemeses were executed, the minimum of 2 is reached",
    ]


def test_the_round_on_the_full_size_cluster_runs_even_when_the_minimum_is_reached_before_it(info_event):
    """The round on the full-size cluster runs even with the minimum reached during the growth."""
    test = RoundsLongevityTest(minimum=2)
    test.runner.finish(NemesisStatus.SUCCEEDED, NemesisStatus.SUCCEEDED)  # during the growth
    first_round = round_that_ends_with_the_growth(test)

    test._grow_cluster_under_stress(list(first_round), first_round, keyspace_num=1)

    assert test.rounds == 1
    assert messages(info_event) == [
        "The cluster reached its target size, running stress_cmd once more on the full-size cluster",
        "2 nemeses were executed, the minimum of 2 is reached",
    ]


def test_a_growth_failure_is_raised_and_no_round_is_run_for_the_minimum(info_event):
    """A growth failure is raised, and no round is run for the minimum."""
    test = RoundsLongevityTest(minimum=2)

    def grow(**_):
        raise RuntimeError("add_nodes failed")

    test._grow_cluster_to_target_size = grow
    first_round = round_that_ends_with_the_growth(test)

    with pytest.raises(RuntimeError, match="add_nodes failed"):
        test._grow_cluster_under_stress(list(first_round), first_round, keyspace_num=1)

    assert test.rounds == 0
    info_event.assert_not_called()


# ------------------------------------------------------------------ where test_custom_time checks the minimum


@pytest.mark.parametrize(
    "overrides, expected_calls",
    [
        pytest.param(
            {"minimum_nemesis_to_execute": 3},
            # stress_read_cmd starts next to the first stress_cmd round, as it does without a minimum
            # and the start of that round is passed on, for the time that it took
            ["stress_read_cmd", ("rounds", ["stress_cmd round"], "not growing", True)],
            id="minimum",
        ),
        pytest.param({"minimum_nemesis_to_execute": 0}, ["stress_read_cmd"], id="no-minimum"),
        pytest.param(
            {"minimum_nemesis_to_execute": 3, "cluster_target_size": [4], "grow_cluster_during_stress": True},
            # the rounds for the minimum belong to the growth flow: they follow the round on the full-size cluster
            [("rounds", ["stress_cmd round"], "growing", False), "stress_read_cmd"],
            id="minimum-with-growth-under-stress",
        ),
    ],
)
def test_custom_time_runs_stress_again_for_the_minimum_once(monkeypatch, overrides, expected_calls):
    """test_custom_time runs the rounds for the minimum once: in the growth flow, or after stress_read_cmd."""
    monkeypatch.setattr("longevity_test.skip_optional_stage", lambda stage: False)
    params = params_with_nemesis(
        nemesis_config(during_prepare=False),
        stress_cmd=["cassandra-stress write duration=10m"],
        stress_read_cmd=["cassandra-stress read duration=10m"],
        keyspace_num=1,
    )
    params.update(overrides)
    test = FlowLongevityTest(params)

    test.test_custom_time()

    assert test.calls == expected_calls
