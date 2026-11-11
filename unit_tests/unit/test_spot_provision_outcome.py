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

"""Tests for spot-vs-on-demand provisioning observability (SCT-850).

A spot request that fails falls through to on-demand and the run continues, so without an explicit record a
run "configured for spot" can be billed on-demand with nothing noting it. These tests pin that record down.
"""

import gc
import logging
from unittest.mock import MagicMock, patch

import pytest

import sct
from sdcm.provision.common.provision_plan import ProvisionPlan
from sdcm.provision.common.provisioner import InstanceProvisionerBase, ProvisionParameters
from sdcm.sct_events import Severity
from sdcm.sct_events.base import add_severity_limit_rules, max_severity
from sdcm.sct_events.system import SpotProvisionOutcomeEvent
from sdcm.test_config import TestConfig


class _StubProvisioner(InstanceProvisionerBase):
    """Returns a canned result per provisioning step; `ProvisionPlan` validates the provisioner's type."""

    results: list = []

    def provision(self, *args, **kwargs):  # noqa: ARG002
        return self.results.pop(0) if self.results else []


def _steps(*names):
    return [
        ProvisionParameters(name=name, region_name="eu-west-1", availability_zone="a", spot=name != "OnDemand")
        for name in names
    ]


def _plan(*names, results=None):
    return ProvisionPlan(provision_steps=_steps(*names), provisioner=_StubProvisioner(results=list(results or [])))


def _run(plan, instance_type="i4i.2xlarge"):
    """Run the plan and return the kwargs the outcome event was constructed with."""
    instance_params = MagicMock()
    instance_params.InstanceType = instance_type
    with patch("sdcm.provision.common.spot_outcome.SpotProvisionOutcomeEvent") as mock_event:
        instances = plan.provision_instances(
            instance_parameters=instance_params, node_count=6, node_tags=[{}] * 6, node_names=["n"] * 6
        )
    return instances, mock_event


def _run_real(plan, instance_type="i4i.2xlarge"):
    """Run the plan WITHOUT patching the event class.

    `_run` replaces SpotProvisionOutcomeEvent with a MagicMock, so `event.downgraded` is a truthy Mock and any
    assertion about log level would pass regardless. Anything checking real event behaviour must use this.
    """
    instance_params = MagicMock()
    instance_params.InstanceType = instance_type
    return plan.provision_instances(
        instance_parameters=instance_params, node_count=6, node_tags=[{}] * 6, node_names=["n"] * 6
    )


def test_event_records_spot_success():
    """A plan whose spot step succeeds records requested and realized Spot with the instance type and count."""
    instances, mock_event = _run(_plan("Spot", "OnDemand", results=[["i-123"]]))

    assert instances == ["i-123"]
    kwargs = mock_event.call_args.kwargs
    assert kwargs["requested"] == "Spot"
    assert kwargs["realized"] == "Spot"
    assert kwargs["instance_type"] == "i4i.2xlarge"
    assert kwargs["count"] == 6


def test_event_flags_silent_downgrade_to_on_demand():
    """The core measurement: spot asked for, on-demand actually billed."""
    instances, mock_event = _run(_plan("Spot", "OnDemand", results=[[], ["i-123"]]))

    assert instances == ["i-123"]
    kwargs = mock_event.call_args.kwargs
    assert kwargs["requested"] == "Spot"
    assert kwargs["realized"] == "OnDemand"


def test_event_records_total_failure():
    """A plan where every step fails returns no instances and records no realized step."""
    instances, mock_event = _run(_plan("Spot", "OnDemand", results=[[], []]))

    assert instances == []
    assert mock_event.call_args.kwargs["realized"] is None


def test_event_published_exactly_once_per_plan():
    """A plan publishes a single outcome event, even when it falls through several steps."""
    _, mock_event = _run(_plan("Spot", "OnDemand", results=[[], ["i-123"]]))
    assert mock_event.call_count == 1


def test_on_demand_only_plan_reports_no_downgrade():
    """An on-demand-only plan records OnDemand as both requested and realized."""
    _, mock_event = _run(_plan("OnDemand", results=[["i-123"]]))

    kwargs = mock_event.call_args.kwargs
    assert kwargs["requested"] == "OnDemand"
    assert kwargs["realized"] == "OnDemand"


@pytest.mark.parametrize(
    "requested, realized, downgraded, severity",
    [
        ("Spot", "Spot", False, Severity.NORMAL),
        ("Spot", "OnDemand", True, Severity.WARNING),
        ("OnDemand", "OnDemand", False, Severity.NORMAL),
        ("Spot", None, False, Severity.WARNING),
    ],
)
def test_event_severity_and_downgrade_flag(requested, realized, downgraded, severity):
    """The event flags only a spot-to-on-demand fall-through as a downgrade; downgrades and failures are WARNING."""
    event = SpotProvisionOutcomeEvent(
        requested=requested, realized=realized, region="eu-west-1", availability_zone="a", count=3
    )
    assert event.downgraded is downgraded
    assert event.severity is severity
    # severities.yaml caps this event type; a cap below the constructed severity would silently clamp it,
    # making the WARNING-on-total-failure branch unreachable in practice.
    add_severity_limit_rules([])  # load defaults/severities.yaml
    assert max_severity(event).value >= severity.value


def test_event_message_is_greppable():
    """The event message carries requested, realized, downgraded, region, AZ and count as greppable key=value pairs."""
    event = SpotProvisionOutcomeEvent(
        requested="Spot",
        realized="OnDemand",
        region="eu-west-1",
        availability_zone="c",
        instance_type="i4i.2xlarge",
        count=6,
    )
    message = str(event)
    for fragment in ("requested=Spot", "realized=OnDemand", "downgraded=True", "eu-west-1", "az=c", "count=6"):
        assert fragment in message


def test_missing_instance_type_does_not_break_the_event():
    """An event built without an instance type reports it as "unknown"."""
    event = SpotProvisionOutcomeEvent(requested="Spot", realized="Spot", region="eu-west-1", availability_zone="a")
    assert event.instance_type == "unknown"


def test_no_internal_warning_when_no_events_device(caplog):
    """`provision-resources` runs in a process with no events device.

    Two noise regressions have come from this path already: publishing with a `default_logger` printed a
    NORMAL outcome as ERROR, and skipping publication entirely left the event flagged ready-to-publish so
    `SctEvent.__del__` warned "has not been published or dumped" once per cluster.
    """
    with caplog.at_level(logging.DEBUG):
        _run_real(_plan("Spot", "OnDemand", results=[["i-123"]]))
        gc.collect()

    assert "[SCT internal warning]" not in caplog.text
    assert "Unable to get events main device" not in caplog.text


def test_outcome_logged_at_info_when_not_downgraded(caplog):
    """A spot outcome without a downgrade is logged at INFO."""
    with caplog.at_level(logging.INFO, logger="sdcm.provision.common.provision_plan"):
        _run_real(_plan("Spot", "OnDemand", results=[["i-123"]]))

    record = next(r for r in caplog.records if "Spot provisioning outcome" in r.message)
    assert record.levelno == logging.INFO


@pytest.mark.parametrize("results", [[[], ["i-1"]], [[], []]])
def test_downgrade_and_failure_logged_at_warning(caplog, results):
    """A silent spot->on-demand downgrade is the thing being measured; it must not hide at INFO."""
    with caplog.at_level(logging.INFO, logger="sdcm.provision.common.provision_plan"):
        _run_real(_plan("Spot", "OnDemand", results=results))

    record = next(r for r in caplog.records if "Spot provisioning outcome" in r.message)
    assert record.levelno == logging.WARNING


class TestArgusHandoff:
    """`provision-resources` has no events device, so outcomes reach Argus via an explicit handoff.

    Without this the spot-vs-on-demand split - the entire point of the event - stays unmeasured, visible
    only in a provision-stage log nobody aggregates.
    """

    @staticmethod
    def _provision(results, node_count=3):
        TestConfig.SPOT_PROVISION_OUTCOMES.clear()
        _run_real(_plan("Spot", "OnDemand", results=results))

    def test_outcome_is_recorded_for_handoff(self):
        """A provisioning outcome is stored in TestConfig.SPOT_PROVISION_OUTCOMES for the later Argus handoff."""
        self._provision([["i-1"]])
        assert len(TestConfig.SPOT_PROVISION_OUTCOMES) == 1
        assert TestConfig.SPOT_PROVISION_OUTCOMES[0]["realized"] == "Spot"

    def test_downgrade_recorded_with_warning_severity(self):
        """A silent downgrade at NORMAL would be invisible in Argus - that is the case being measured."""
        self._provision([[], ["i-1"]])
        outcome = TestConfig.SPOT_PROVISION_OUTCOMES[0]
        assert outcome["downgraded"] is True
        assert outcome["severity"] == "WARNING"

    def test_message_is_not_double_prefixed(self):
        """The stored outcome message omits the event class name prefix."""
        self._provision([["i-1"]])
        assert TestConfig.SPOT_PROVISION_OUTCOMES[0]["message"].count("SpotProvisionOutcomeEvent") == 0

    def test_submitter_drains_and_submits(self):
        """The Argus reporter submits each stored outcome as an event and empties the store."""
        self._provision([[], ["i-1"]])
        test_config = MagicMock()
        client = MagicMock()
        test_config.argus_client.return_value = client
        sct._report_spot_provision_outcomes_to_argus(params=MagicMock(), test_config=test_config)

        assert client.submit_event.call_count == 1
        payload = client.submit_event.call_args[0][0]
        assert payload["event_type"] == "SpotProvisionOutcomeEvent"
        assert payload["severity"] == "WARNING"
        assert "downgraded=True" in payload["message"]
        assert TestConfig.SPOT_PROVISION_OUTCOMES == [], "must drain, or a retry double-reports"

    def test_argus_failure_never_breaks_provisioning(self):
        """Provisioning already succeeded by this point; reporting must not turn it into a failure."""
        self._provision([["i-1"]])
        test_config = MagicMock()
        test_config.init_argus_client.side_effect = RuntimeError("argus down")
        sct._report_spot_provision_outcomes_to_argus(params=MagicMock(), test_config=test_config)

    def test_submit_event_failure_is_swallowed(self):
        """The Argus reporter swallows a submit_event error."""
        self._provision([["i-1"]])
        test_config = MagicMock()
        test_config.argus_client.return_value.submit_event.side_effect = RuntimeError("boom")
        sct._report_spot_provision_outcomes_to_argus(params=MagicMock(), test_config=test_config)

    def test_nothing_submitted_when_no_outcomes(self):
        """The Argus reporter skips creating an Argus client when there is no stored outcome."""
        TestConfig.SPOT_PROVISION_OUTCOMES.clear()
        test_config = MagicMock()
        sct._report_spot_provision_outcomes_to_argus(params=MagicMock(), test_config=test_config)
        test_config.init_argus_client.assert_not_called()


def test_missing_placement_fields_render_as_unknown():
    """`record_spot_provision_outcome` accepts None for region/AZ/type, so the event must handle it.

    The annotations used to promise `str` while the recorder's defaults were None, which `str.format`
    papered over by rendering a bare "None" into the message. Normalising here keeps the message readable
    and stops the type signature lying to whoever next reaches for `region` expecting a string.
    """
    event = SpotProvisionOutcomeEvent(requested="spot", realized="spot")

    assert event.region == "unknown"
    assert event.availability_zone == "unknown"
    assert event.instance_type == "unknown"
    assert "None" not in str(event)


class _CountingProvisioner(_StubProvisioner):
    """Also reports which instance types the launched instances turned out to be."""

    type_counts: dict = {}
    count_calls: int = 0

    def count_instance_types(self, provision_parameters, instances):  # noqa: ARG002
        self.count_calls += 1
        return self.type_counts


def _instance_params(*instance_types):
    return [MagicMock(InstanceType=instance_type) for instance_type in instance_types]


def test_fleet_outcome_is_recorded_per_launched_instance_type():
    """With interchangeable types EC2 Fleet picks among them, so one record per type it actually launched."""
    provisioner = _CountingProvisioner(results=[["i-1"] * 6], type_counts={"i7i.large": 4, "i3en.large": 2})
    plan = ProvisionPlan(provision_steps=_steps("Spot Fleet"), provisioner=provisioner)
    with patch("sdcm.provision.common.spot_outcome.SpotProvisionOutcomeEvent") as mock_event:
        plan.provision_instances(
            instance_parameters=_instance_params("i7i.large", "i3en.large"),
            node_count=6,
            node_tags=[{}] * 6,
            node_names=["n"] * 6,
        )

    reported = {call.kwargs["instance_type"]: call.kwargs["count"] for call in mock_event.call_args_list}
    assert reported == {"i7i.large": 4, "i3en.large": 2}


def test_single_instance_type_needs_no_type_lookup():
    """A single-type request records its outcome under that type without looking up the launched types."""
    provisioner = _CountingProvisioner(results=[["i-1"] * 6])
    plan = ProvisionPlan(provision_steps=_steps("Spot"), provisioner=provisioner)
    with patch("sdcm.provision.common.spot_outcome.SpotProvisionOutcomeEvent") as mock_event:
        plan.provision_instances(
            instance_parameters=_instance_params("i7i.large"), node_count=6, node_tags=[{}] * 6, node_names=["n"] * 6
        )

    assert provisioner.count_calls == 0
    mock_event.assert_called_once()
    assert (mock_event.call_args.kwargs["instance_type"], mock_event.call_args.kwargs["count"]) == ("i7i.large", 6)


def test_failed_type_lookup_falls_back_to_the_preferred_type():
    """Reporting must never get in the way: an empty lookup still records the batch, under the preferred type."""
    provisioner = _CountingProvisioner(results=[["i-1"] * 6], type_counts={})
    plan = ProvisionPlan(provision_steps=_steps("Spot Fleet"), provisioner=provisioner)
    with patch("sdcm.provision.common.spot_outcome.SpotProvisionOutcomeEvent") as mock_event:
        plan.provision_instances(
            instance_parameters=_instance_params("i7i.large", "i3en.large"),
            node_count=6,
            node_tags=[{}] * 6,
            node_names=["n"] * 6,
        )

    mock_event.assert_called_once()
    assert (mock_event.call_args.kwargs["instance_type"], mock_event.call_args.kwargs["count"]) == ("i7i.large", 6)
