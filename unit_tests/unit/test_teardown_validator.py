import logging
from unittest.mock import Mock, mock_open, patch

import pytest

from sdcm.sct_config import SCTConfiguration
from sdcm.teardown_validators.events import ErrorEventsValidator, Severity
from sdcm.teardown_validators.rackaware import RackawareValidator
from sdcm.teardown_validators.sstables import WAIT_DB_UP_TIMEOUT, WAIT_SCRUB_LOGS_TIMEOUT, SstablesValidator

LOGGER = logging.getLogger(__name__)


FAILING_EVENTS = {
    "only_class": {
        "event_class": "Event1",
    },
    "class_and_type": {
        "event_class": "Event2",
        "event_type": "Type2",
    },
    "class_and_type_and_regex": {
        "event_class": "Event3",
        "event_type": "Type3",
        "regex": ".*failing event.*",
    },
}


class FakeSCTConfiguration(SCTConfiguration):
    """SCT configuration that enables the test_error_events teardown validator with the given failing events."""

    failing_events: list

    def __init__(self, failing_events: list):
        super().__init__(failing_events=failing_events)

    def _load_environment_variables(self):
        return {"teardown_validators": {"test_error_events": {"enabled": True, "failing_events": self.failing_events}}}


@pytest.fixture
def tester_mock():
    """Provide a mock tester whose get_test_status the validator replaces."""
    return Mock()


@pytest.fixture
def make_validator(tester_mock):
    """Provide a factory that builds an ErrorEventsValidator for the given failing events."""

    def _make(failing_events):
        params = FakeSCTConfiguration(failing_events)
        validator = ErrorEventsValidator(params, tester_mock)
        return params, validator

    return _make


@pytest.fixture
def make_mocks(tester_mock):
    """Provide a factory that sets the events log path and critical events count and returns an open() mock."""

    def _make(get_events_main_device_mock, event_data, critical_events=None):
        get_events_main_device_mock.return_value.raw_events_log = "raw_events.log"
        tester_mock.get_event_summary.return_value = {Severity.CRITICAL.name: critical_events}
        return mock_open(read_data=event_data)

    return _make


@patch("sdcm.teardown_validators.events.get_events_main_device")
def test_validate_no_failing_events_no_critical_events(
    get_events_main_device_mock, tester_mock, make_validator, make_mocks
):
    """Sets the test status to SUCCESS when no event matches the failing events and no critical event exists."""
    _, validator = make_validator(list(FAILING_EVENTS.values()))
    event_data = (
        '{"severity": "WARNING", "base": "Event1", "type": "Type1", "line": "failing event line"}\n'
        '{"severity": "ERROR", "base": "Event4", "type": "Type1", "line": "failing event line"}\n'
    )
    open_mock = make_mocks(get_events_main_device_mock, event_data, critical_events=0)

    with patch("builtins.open", open_mock):
        validator.validate()
    assert tester_mock.get_test_status() == "SUCCESS"


@patch("sdcm.teardown_validators.events.get_events_main_device")
def test_validate_with_failing_event_class(get_events_main_device_mock, tester_mock, make_validator, make_mocks):
    """Sets the test status to FAILED when an ERROR event matches a failing event class."""
    _, validator = make_validator([FAILING_EVENTS["only_class"]])
    event_data = (
        '{"severity": "WARNING", "base": "Event1", "type": "Type1", "line": "failing event line"}\n'
        '{"severity": "ERROR", "base": "Event1", "type": "null", "line": "null"}\n'
    )
    open_mock = make_mocks(get_events_main_device_mock, event_data, critical_events=0)

    with patch("builtins.open", open_mock):
        validator.validate()
    assert tester_mock.get_test_status() == "FAILED"


@patch("sdcm.teardown_validators.events.get_events_main_device")
def test_validate_with_failing_event_class_and_type(
    get_events_main_device_mock, tester_mock, make_validator, make_mocks
):
    """Sets the test status to FAILED when an ERROR event matches a failing event class and type."""
    _, validator = make_validator([FAILING_EVENTS["class_and_type"]])
    event_data = (
        '{"severity": "WARNING", "base": "Event1", "type": "Type1", "line": "failing event line"}\n'
        '{"severity": "ERROR", "base": "Event2", "type": "Type2", "line": "null"}\n'
    )
    open_mock = make_mocks(get_events_main_device_mock, event_data, critical_events=0)

    with patch("builtins.open", open_mock):
        validator.validate()
    assert tester_mock.get_test_status() == "FAILED"


@patch("sdcm.teardown_validators.events.get_events_main_device")
def test_validate_with_failing_event_class_and_type_and_regex(
    get_events_main_device_mock, tester_mock, make_validator, make_mocks
):
    """Sets the test status to FAILED when an ERROR event matches the class, type and line regex."""
    _, validator = make_validator([FAILING_EVENTS["class_and_type_and_regex"]])
    event_data = (
        '{"severity": "WARNING", "base": "Event1", "type": "Type1", "line": "failing event line"}\n'
        '{"severity": "ERROR", "base": "Event3", "type": "Type3", "line": "This is failing event line"}\n'
    )
    open_mock = make_mocks(get_events_main_device_mock, event_data, critical_events=0)

    with patch("builtins.open", open_mock):
        validator.validate()
    assert tester_mock.get_test_status() == "FAILED"


@patch("sdcm.teardown_validators.events.get_events_main_device")
def test_validate_with_failing_events_with_critical_events(
    get_events_main_device_mock, tester_mock, make_validator, make_mocks
):
    """Sets the test status to FAILED when both a failing event and a critical event exist."""
    _, validator = make_validator([FAILING_EVENTS["class_and_type_and_regex"]])
    event_data = (
        '{"severity": "WARNING", "base": "Event1", "type": "Type1", "line": "failing event line"}\n'
        '{"severity": "ERROR", "base": "Event3", "type": "Type3", "line": "This is failing event line"}\n'
    )
    open_mock = make_mocks(get_events_main_device_mock, event_data, critical_events=1)

    with patch("builtins.open", open_mock):
        validator.validate()
    assert tester_mock.get_test_status() == "FAILED"


def test_rackaware_validator_skips_when_cluster_was_not_created(tester_mock):
    """Skip rack-aware validation when setup failed before creating cluster objects."""
    params = SCTConfiguration()
    params.update({"teardown_validators": {"rackaware": {"enabled": True}}})
    tester_mock.is_rack_aware_policy = True
    tester_mock.db_cluster = tester_mock.loaders = None

    RackawareValidator(params, tester_mock).validate()
    # reaching the traffic comparison would have replaced get_test_status
    tester_mock.get_test_status.assert_not_called()


@pytest.fixture
def scrub_validator(tester_mock):
    """An SstablesValidator with scrub enabled on ks.tbl and a 100s timeout."""
    params = Mock()
    params.get.return_value = {"enabled": True, "keyspace": "ks", "table": "tbl", "timeout": 100}
    return SstablesValidator(params, tester_mock)


@patch("sdcm.teardown_validators.sstables.wait.wait_for", return_value=["Finished scrubbing in validate mode"])
def test_scrub_validator_does_not_retry_nodetool(_, scrub_validator):
    """A retry after a timeout restarts the scrub from the first sstable."""
    node = Mock()

    scrub_validator._run_nodetool_scrub(node, keyspace="ks", table="tbl", timeout=100)

    node.run_nodetool.assert_called_once()
    assert node.run_nodetool.call_args.kwargs["retry"] == 0
    assert node.run_nodetool.call_args.kwargs["timeout"] == 100


@patch("sdcm.teardown_validators.sstables.severity_change_context")
@patch("sdcm.teardown_validators.sstables.ParallelObject")
def test_scrub_validator_parallel_timeout_exceeds_node_worst_case(parallel_object_mock, _, scrub_validator):
    """The nodetool timeout must fire before the ParallelObject one."""
    scrub_validator.validate()

    node_worst_case = WAIT_DB_UP_TIMEOUT + 100 + WAIT_SCRUB_LOGS_TIMEOUT
    assert parallel_object_mock.call_args.kwargs["timeout"] > node_worst_case
