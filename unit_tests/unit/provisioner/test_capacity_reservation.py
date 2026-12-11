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
# Copyright (c) 2024 ScyllaDB

from unittest.mock import MagicMock, patch

import pytest

from sdcm.exceptions import CapacityReservationError
from sdcm.provision.aws.capacity_reservation import SCTCapacityReservation
from unit_tests.lib.dot_dict import DotDict
from unit_tests.unit.nemesis import nemesis_config


@pytest.fixture(autouse=True)
def reset_reservations(monkeypatch):
    """Give each test an empty reservation map and restore the class-level one afterwards, so no reservation leaks into later tests."""
    monkeypatch.setattr(SCTCapacityReservation, "reservations", {})


@pytest.fixture(name="params")
def params_fixture():
    """Provide single-region AWS on-demand params with capacity reservation on and one DB, loader and monitor node."""
    return DotDict(
        {
            "test_id": "example-test-id",
            "nemesis": nemesis_config(grow_shrink={"add_node_cnt": 0}),
            "region_name": ["us-east-1"],
            "use_capacity_reservation": True,
            "instance_provision": "on_demand",
            "availability_zone": "d",
            "cluster_backend": "aws",
            "region_names": ["us-east-1"],
            "n_db_nodes": [1],
            "instance_type_db": "i4i.large",
            "cluster_target_size": [1],
            "n_loaders": [1],
            "instance_type_loader": "t3.small",
            "n_monitor_nodes": [1],
            "instance_type_monitor": "t3.small",
            "test_duration": 180,
        }
    )


@pytest.fixture(name="mock_ec2")
def mock_ec2_fixture():
    """Patch boto3.client with an EC2 mock whose instance type offerings cover AZs a to d of us-east-1."""
    with patch("boto3.client") as mock_boto3_client:
        mock_ec2 = MagicMock()
        mock_boto3_client.return_value = mock_ec2
        mock_ec2.describe_instance_type_offerings.return_value = {
            "InstanceTypeOfferings": [
                {"Location": "us-east-1a", "InstanceType": "i4i.large"},
                {"Location": "us-east-1b", "InstanceType": "i4i.large"},
                {"Location": "us-east-1d", "InstanceType": "i4i.large"},
                {"Location": "us-east-1a", "InstanceType": "t3.small"},
                {"Location": "us-east-1d", "InstanceType": "t3.small"},
                {"Location": "us-east-1c", "InstanceType": "t3.micro"},
            ]
        }
        yield mock_ec2


def test_reserve_success(mock_ec2, params):
    """Reserving creates one reservation per instance type in the configured AZ and records their ids."""
    mock_ec2.create_capacity_reservation.side_effect = [
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7d"}},
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7e"}},
    ]

    SCTCapacityReservation.reserve(params)
    reservations = SCTCapacityReservation.reservations
    assert len(reservations.keys()) == 1
    for key, value in reservations.items():
        assert key == "d"  # initial availability zone
        assert value == {"i4i.large": "cr-0e2dec33c962ffa7d", "t3.small": "cr-0e2dec33c962ffa7e"}


def test_reserve_failure(mock_ec2, params):
    """Reserving raises CapacityReservationError when no AZ can create a reservation."""
    mock_ec2.create_capacity_reservation.side_effect = Exception("Failed to create capacity reservation")

    with pytest.raises(CapacityReservationError):
        SCTCapacityReservation.reserve(params)


def test_reserve_fallback(mock_ec2, params):
    """When reserving fails in the configured AZ, it moves on to the next AZ and records its reservations."""
    mock_ec2.create_capacity_reservation.side_effect = [
        Exception("Failed to create capacity reservation"),
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7d"}},
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7e"}},
    ]
    SCTCapacityReservation.reserve(params)
    result = SCTCapacityReservation.reservations
    assert len(result.keys()) == 1
    for value in result.values():
        assert value == {"i4i.large": "cr-0e2dec33c962ffa7d", "t3.small": "cr-0e2dec33c962ffa7e"}


def test_reservation_cancelled_when_one_reservation_fails(mock_ec2, params):
    """A partial failure in one AZ cancels that AZ's reservations, reserves in the next AZ, and cancel clears all."""
    mock_ec2.create_capacity_reservation.side_effect = [
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7d"}},
        Exception("Failed to create capacity reservation"),
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7e"}},
        {"CapacityReservation": {"CapacityReservationId": "cr-0e2dec33c962ffa7f"}},
    ]
    SCTCapacityReservation.reserve(params)
    result = SCTCapacityReservation.reservations
    assert len(result.keys()) == 1
    for value in result.values():
        assert value == {"i4i.large": "cr-0e2dec33c962ffa7e", "t3.small": "cr-0e2dec33c962ffa7f"}

    # verify can be cancelled
    SCTCapacityReservation.cancel(params)
    assert SCTCapacityReservation.reservations == {}


def test_request_includes_instance_type_db_target(params):
    """When `instance_type_db_target` is set, reserve it at `n_db_nodes` count.

    Platform-migration tests add the full target cluster (`n_db_nodes` instances)
    of the target arch before decommissioning source nodes.
    """
    params.update(n_db_nodes=4, instance_type_db_target="m6g.large")

    request, _ = SCTCapacityReservation._get_cr_request_based_on_sct_config(params)
    assert request["m6g.large"] == 4
    assert request["i4i.large"] == 1  # cluster_target_size from fixture
    assert request["t3.small"] == 1


@pytest.mark.parametrize(
    ("instance_provision_loader", "reserved_loaders"),
    [
        pytest.param(None, 1, id="loaders-follow-instance-provision"),
        pytest.param("on_demand", 1, id="on-demand-loaders"),
        pytest.param("spot", 0, id="spot-loaders"),
        pytest.param("spot_fleet", 0, id="spot-fleet-loaders"),
    ],
)
def test_reserves_capacity_only_for_on_demand_loaders(params, instance_provision_loader, reserved_loaders):
    """Spot instances never launch into a reservation, so loaders put on spot by their own option get none."""
    params.update(instance_provision_loader=instance_provision_loader)

    request, _ = SCTCapacityReservation._get_cr_request_based_on_sct_config(params)

    assert request.get("t3.small", 0) == reserved_loaders
    assert request["i4i.large"] == 1


@pytest.mark.parametrize(
    "grow_shrink_instance_type, expected_request",
    [
        pytest.param("i4i.xlarge", {"i4i.large": 1, "i4i.xlarge": 3}, id="own_instance_type"),
        pytest.param(None, {"i4i.large": 4}, id="db_instance_type"),
    ],
)
def test_request_includes_grow_shrink_nodes(params, grow_shrink_instance_type, expected_request):
    """Nodes a grow/shrink nemesis adds are reserved as its instance type, or as DB nodes when it has none."""
    params.nemesis = nemesis_config(grow_shrink={"add_node_cnt": 3, "instance_type": grow_shrink_instance_type})

    request, _ = SCTCapacityReservation._get_cr_request_based_on_sct_config(params)

    assert {instance_type: request[instance_type] for instance_type in expected_request} == expected_request


@pytest.mark.parametrize(
    "db_type, expected_present",
    [
        ("mixed_scylla", True),
        ("mixed_cassandra", True),
        ("scylla", False),
    ],
)
def test_oracle_reservation_gated_by_db_type(params, db_type, expected_present):
    """Oracle reservation must follow the `_has_oracle` gate: included only when `db_type` is one of
    `mixed_scylla` / `mixed_cassandra`. `n_test_oracle_db_nodes` as `IntOrList` is summed across regions.
    """
    params.update(
        db_type=db_type,
        instance_type_db_oracle="i3.large",
        n_test_oracle_db_nodes=[1, 2],
    )

    request, _ = SCTCapacityReservation._get_cr_request_based_on_sct_config(params)
    assert ("i3.large" in request) is expected_present
    if expected_present:
        assert request["i3.large"] == 3


def test_can_cancel_reservation(mock_ec2, params):
    """Cancelling cancels the active reservations fetched from AWS for the test."""
    mock_ec2.describe_capacity_reservations.return_value = {
        "CapacityReservations": [
            {
                "AvailabilityZone": "us-east-1b",
                "CapacityReservationId": "cr-0e2dec33c962ffa7d",
                "InstanceType": "i4i.large",
                "State": "active",
            }
        ]
    }
    SCTCapacityReservation.get_cr_from_aws(params)
    SCTCapacityReservation.cancel(params)
    mock_ec2.cancel_capacity_reservation.assert_called_with(CapacityReservationId="cr-0e2dec33c962ffa7d")
