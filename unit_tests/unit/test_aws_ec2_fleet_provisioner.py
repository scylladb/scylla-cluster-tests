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

"""Unit tests for AWSInstanceProvisioner EC2 Fleet provisioning."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.provision.aws.constants import (
    EC2_FLEET_LAUNCH_TEMPLATE_PREFIX,
    EC2_FLEET_MAX_ATTEMPTS,
    EC2_FLEET_MAX_TARGET_CAPACITY,
    EC2_FLEET_RETRY_BACKOFF,
)
from sdcm.provision.aws.instance_parameters import AWSInstanceParams, AWSPlacementInfo
from sdcm.provision.aws.provisioner import AWSInstanceProvisioner
from sdcm.provision.common.provisioner import ProvisionParameters
from sdcm.provision.provisioner import ProvisionError


def make_instance_parameters(instance_type: str) -> AWSInstanceParams:
    """Return AWSInstanceParams for one instance type, with a fixed AMI, key, user data and network interface."""
    return AWSInstanceParams(
        ImageId="ami-1234",
        KeyName="sct-key",
        InstanceType=instance_type,
        UserData="#!/bin/bash\necho hello",
        NetworkInterfaces=[{"DeviceIndex": 0, "SubnetId": "subnet-1234", "Groups": ["sg-1234"]}],
    )


@pytest.fixture
def provision_parameters() -> ProvisionParameters:
    """Provide spot ProvisionParameters for us-east-1a."""
    return ProvisionParameters(name="test", region_name="us-east-1", availability_zone="a", spot=True)


@pytest.fixture
def fleet_mocks():
    """Patch every AWS-facing call used by the EC2 Fleet path."""
    with (
        patch("sdcm.provision.aws.utils.create_launch_template", return_value="lt-1234") as create_template,
        patch("sdcm.provision.aws.utils.delete_launch_template") as delete_template,
        patch("sdcm.provision.aws.utils.create_ec2_fleet_instance_request") as create_fleet,
        patch("sdcm.provision.aws.utils.delete_ec2_fleet") as delete_fleet,
        patch("sdcm.provision.aws.provisioner.set_tags_on_instances"),
        patch(
            "sdcm.provision.aws.provisioner.find_instance_by_id",
            side_effect=lambda region_name, instance_id: instance_id,
        ),
        patch("sdcm.provision.aws.utils.time.sleep") as sleep,
    ):
        yield {
            "create_template": create_template,
            "delete_template": delete_template,
            "create_fleet": create_fleet,
            "delete_fleet": delete_fleet,
            "sleep": sleep,
        }


@pytest.mark.parametrize(
    "instance_parameters, expected_types",
    [
        pytest.param(["i7i.large"], ["i7i.large"], id="single_type"),
        pytest.param(
            ["i7i.large", "i7ie.large", "i4i.large"], ["i7i.large", "i7ie.large", "i4i.large"], id="three_types"
        ),
        pytest.param(["i7i.large", "i7i.large"], ["i7i.large"], id="duplicate_types_collapsed"),
    ],
)
def test_fleet_request_offers_every_configured_instance_type(
    provision_parameters, fleet_mocks, instance_parameters, expected_types
):
    """The fleet request offers every configured type once, in order; on success only the template is deleted."""
    fleet_mocks["create_fleet"].return_value = ("fleet-1", ["i-1", "i-2"], [])
    provisioner = AWSInstanceProvisioner()

    instances = provisioner._execute_ec2_fleet_instance_request(
        provision_parameters=provision_parameters,
        instance_parameters=[make_instance_parameters(instance_type) for instance_type in instance_parameters],
        count=2,
        tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
    )

    assert instances == ["i-1", "i-2"]
    assert fleet_mocks["create_fleet"].call_args.kwargs["instance_types"] == expected_types
    # An `instant` fleet cannot be deleted while keeping its instances, so on success the (inert)
    # fleet record is left for AWS to reap and no delete is attempted -- only the throwaway
    # launch template is cleaned up.
    fleet_mocks["delete_fleet"].assert_not_called()
    fleet_mocks["delete_template"].assert_called_once_with(region_name="us-east-1", template_id="lt-1234")


def test_fleet_is_offered_only_the_types_aws_offers_in_the_az(provision_parameters, fleet_mocks):
    """The fleet is offered only the instance types AWS offers in the AZ."""
    fleet_mocks["create_fleet"].return_value = ("fleet-1", ["i-1", "i-2"], [])
    instance_parameters = [
        make_instance_parameters(instance_type).model_copy(
            update={"Placement": AWSPlacementInfo(AvailabilityZone="us-east-1a")}
        )
        for instance_type in ("i7i.large", "i7ie.large", "i4i.large")
    ]
    with patch(
        "sdcm.provision.aws.utils.filter_instance_types_offered", return_value=["i7i.large", "i4i.large"]
    ) as offered:
        AWSInstanceProvisioner()._execute_ec2_fleet_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=instance_parameters,
            count=2,
            tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
        )

    offered.assert_called_once_with("us-east-1", "us-east-1a", ["i7i.large", "i7ie.large", "i4i.large"])
    assert fleet_mocks["create_fleet"].call_args.kwargs["instance_types"] == ["i7i.large", "i4i.large"]


def test_launch_template_and_fleet_are_tagged_for_cleanup(provision_parameters, fleet_mocks):
    """SCT-779: a template/fleet left behind by a killed process must be discoverable by its tags."""
    fleet_mocks["create_fleet"].return_value = ("fleet-1", ["i-1", "i-2"], [])
    node_tags = {"TestId": "test-1", "RunByUser": "qa", "NodeType": "scylla-db"}
    provisioner = AWSInstanceProvisioner()

    provisioner._execute_ec2_fleet_instance_request(
        provision_parameters=provision_parameters,
        instance_parameters=[make_instance_parameters("i7i.large")],
        count=2,
        tags=[node_tags | {"Name": "db-node-1"}, node_tags | {"Name": "db-node-2"}],
    )

    # the per-node Name is not a property of the shared template/fleet, every other tag is
    expected_tags = [{"Key": key, "Value": value} for key, value in node_tags.items()]
    template_call = fleet_mocks["create_template"].call_args.kwargs
    assert template_call["template_name"].startswith(EC2_FLEET_LAUNCH_TEMPLATE_PREFIX)
    assert template_call["tags"] == expected_tags
    assert fleet_mocks["create_fleet"].call_args.kwargs["tag_specifications"] == [
        {"ResourceType": "fleet", "Tags": expected_tags}
    ]
    # instances are still tagged at launch with the full tag set, Name included
    (instance_tag_spec,) = template_call["instance_parameters"]["TagSpecifications"]
    assert instance_tag_spec["ResourceType"] == "instance"
    assert {"Key": "Name", "Value": "db-node-1"} in instance_tag_spec["Tags"]


def test_partial_fulfillment_is_rolled_back(provision_parameters, fleet_mocks):
    """A half-filled fleet is useless to SCT and would leak instances if kept."""
    fleet_mocks["create_fleet"].return_value = (
        "fleet-1",
        ["i-1"],
        [{"ErrorCode": "InsufficientInstanceCapacity", "ErrorMessage": "no capacity"}],
    )
    provisioner = AWSInstanceProvisioner()

    instances = provisioner._execute_ec2_fleet_instance_request(
        provision_parameters=provision_parameters,
        instance_parameters=[make_instance_parameters("i7i.large")],
        count=3,
        tags=[{"NodeIndex": str(idx)} for idx in range(3)],
    )

    assert instances == []
    fleet_mocks["delete_fleet"].assert_called_once_with(
        region_name="us-east-1", fleet_id="fleet-1", terminate_instances=True, instance_ids=["i-1"]
    )
    fleet_mocks["delete_template"].assert_called_once()
    # running out of capacity is not transient, so it goes straight to the caller's fallback
    fleet_mocks["create_fleet"].assert_called_once()
    fleet_mocks["sleep"].assert_not_called()


def test_transient_fleet_errors_are_retried(provision_parameters, fleet_mocks):
    """A throttled request is rolled back and requested again instead of failing the provisioning."""
    fleet_mocks["create_fleet"].side_effect = [
        ("fleet-1", ["i-1"], [{"ErrorCode": "RequestLimitExceeded", "ErrorMessage": "throttled"}]),
        ("fleet-2", ["i-2", "i-3"], []),
    ]
    provisioner = AWSInstanceProvisioner()

    instances = provisioner._execute_ec2_fleet_instance_request(
        provision_parameters=provision_parameters,
        instance_parameters=[make_instance_parameters("i7i.large")],
        count=2,
        tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
    )

    assert instances == ["i-2", "i-3"]
    assert fleet_mocks["create_fleet"].call_count == 2
    # only the throttled attempt is rolled back; the successful one is handed to the cluster
    fleet_mocks["delete_fleet"].assert_called_once_with(
        region_name="us-east-1", fleet_id="fleet-1", terminate_instances=True, instance_ids=["i-1"]
    )
    fleet_mocks["sleep"].assert_called_once_with(EC2_FLEET_RETRY_BACKOFF)
    # one launch template serves every attempt
    fleet_mocks["create_template"].assert_called_once()
    fleet_mocks["delete_template"].assert_called_once()


def test_transient_fleet_error_retries_are_bounded(provision_parameters, fleet_mocks):
    fleet_mocks["create_fleet"].return_value = ("fleet-1", [], [{"ErrorCode": "RequestLimitExceeded"}])
    provisioner = AWSInstanceProvisioner()

    instances = provisioner._execute_ec2_fleet_instance_request(
        provision_parameters=provision_parameters,
        instance_parameters=[make_instance_parameters("i7i.large")],
        count=2,
        tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
    )

    assert instances == []
    assert fleet_mocks["create_fleet"].call_count == EC2_FLEET_MAX_ATTEMPTS
    assert fleet_mocks["delete_fleet"].call_count == EC2_FLEET_MAX_ATTEMPTS
    # no wait after the last attempt, the caller's fallback takes over right away
    assert fleet_mocks["sleep"].call_count == EC2_FLEET_MAX_ATTEMPTS - 1
    fleet_mocks["delete_template"].assert_called_once()


def test_launch_template_is_deleted_when_fleet_request_raises(provision_parameters, fleet_mocks):
    """The launch template is deleted even when the fleet request raises."""
    fleet_mocks["create_fleet"].side_effect = Exception("boom")
    provisioner = AWSInstanceProvisioner()

    with pytest.raises(Exception, match="boom"):
        provisioner._execute_ec2_fleet_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=2,
            tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
        )

    fleet_mocks["delete_template"].assert_called_once_with(region_name="us-east-1", template_id="lt-1234")


@pytest.mark.parametrize(
    "instance_parameters, expected",
    [
        pytest.param(make_instance_parameters("i7i.large"), 1, id="single_object_is_wrapped"),
        pytest.param([make_instance_parameters("i7i.large")], 1, id="list_passes_through"),
        pytest.param(
            [make_instance_parameters("i7i.large"), make_instance_parameters("i4i.large")], 2, id="multi_type_list"
        ),
    ],
)
def test_as_instance_parameters_list(instance_parameters, expected):
    """_as_instance_parameters_list wraps a single object and passes a list through."""
    assert len(AWSInstanceProvisioner._as_instance_parameters_list(instance_parameters)) == expected


def test_as_instance_parameters_list_rejects_empty_list():
    """_as_instance_parameters_list rejects an empty list."""
    with pytest.raises(AssertionError):
        AWSInstanceProvisioner._as_instance_parameters_list([])


def test_small_batches_still_use_plain_spot_requests(provision_parameters):
    """Below SPOT_CNT_LIMIT nothing changes: no launch template, no fleet."""
    provisioner = AWSInstanceProvisioner()
    with (
        patch.object(provisioner, "_execute_spot_instance_request", return_value=["i-1"]) as spot_request,
        patch.object(provisioner, "_execute_ec2_fleet_instance_request") as fleet_request,
    ):
        provisioner._provision_spot_instances(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large"), make_instance_parameters("i4i.large")],
            count=1,
            tags=[{"NodeIndex": "1"}],
        )

    fleet_request.assert_not_called()
    # single-type APIs only get the preferred instance type
    assert spot_request.call_args.kwargs["instance_parameters"].InstanceType == "i7i.large"


def test_spot_fleet_uses_ec2_fleet_even_for_a_single_node():
    """instance_provision: spot_fleet goes through EC2 Fleet - and so gets the alternatives - at any count."""
    provisioner = AWSInstanceProvisioner()
    fleet_parameters = ProvisionParameters(
        name="Spot Fleet", region_name="us-east-1", availability_zone="a", spot=True, fleet=True
    )
    with (
        patch.object(provisioner, "_execute_ec2_fleet_instance_request", return_value=["i-1"]) as fleet_request,
        patch.object(provisioner, "_execute_spot_instance_request") as spot_request,
    ):
        provisioner._provision_spot_instances(
            provision_parameters=fleet_parameters,
            instance_parameters=[make_instance_parameters("i7i.large"), make_instance_parameters("i4i.large")],
            count=1,
            tags=[{"NodeIndex": "1"}],
        )

    spot_request.assert_not_called()
    assert fleet_request.call_args.kwargs["count"] == 1


def test_large_request_is_one_fleet_request_for_the_whole_count(provision_parameters):
    """No batches: the whole count goes into one all-or-nothing request, so there is nothing to roll back."""
    provisioner = AWSInstanceProvisioner()
    with patch.object(provisioner, "_execute_ec2_fleet_instance_request", return_value=["i"] * 600) as fleet_request:
        provisioner._provision_spot_instances(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=600,
            tags=[{"NodeIndex": str(idx)} for idx in range(600)],
        )

    fleet_request.assert_called_once()
    assert fleet_request.call_args.kwargs["count"] == 600


def test_request_above_all_or_nothing_limit_fails_loudly(provision_parameters, fleet_mocks):
    provisioner = AWSInstanceProvisioner()

    with pytest.raises(ValueError, match=f"at most {EC2_FLEET_MAX_TARGET_CAPACITY} instances"):
        provisioner._execute_ec2_fleet_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=EC2_FLEET_MAX_TARGET_CAPACITY + 1,
            tags=[{"NodeIndex": "1"}],
        )

    # rejected before anything was created in AWS
    fleet_mocks["create_template"].assert_not_called()
    fleet_mocks["create_fleet"].assert_not_called()


def test_partial_plain_spot_request_is_rolled_back(provision_parameters):
    """ProvisionPlan treats any non-empty result as success, so a partial set must become [] for fallback to run."""
    provisioner = AWSInstanceProvisioner()
    partial = [MagicMock(instance_id="i-1"), MagicMock(instance_id="i-2")]
    with (
        patch.object(provisioner, "_execute_spot_instance_request", return_value=partial),
        patch("sdcm.provision.aws.provisioner.terminate_instances_by_id") as terminate,
    ):
        instances = provisioner._provision_spot_instances(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=3,
            tags=[{"NodeIndex": str(idx)} for idx in range(3)],
        )

    assert instances == []
    terminate.assert_called_once_with(region_name="us-east-1", instance_ids=["i-1", "i-2"])


def test_fleet_instances_are_terminated_when_tagging_them_fails(provision_parameters, fleet_mocks):
    """Launched instances belong to no cluster until they are handed back, so a failure here must not leak them."""
    fleet_mocks["create_fleet"].return_value = ("fleet-1", ["i-1", "i-2"], [])
    provisioner = AWSInstanceProvisioner()
    with (
        patch("sdcm.provision.aws.provisioner.set_tags_on_instances", side_effect=RuntimeError("CreateTags failed")),
        patch("sdcm.provision.aws.provisioner.terminate_instances_by_id") as terminate,
        pytest.raises(RuntimeError, match="CreateTags failed"),
    ):
        provisioner._execute_ec2_fleet_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=2,
            tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
        )

    terminate.assert_called_once_with(region_name="us-east-1", instance_ids=["i-1", "i-2"])


def test_fleet_instances_are_terminated_when_their_tags_cannot_be_set(provision_parameters, fleet_mocks):
    """`set_tags_on_instances` reports a persistent failure by returning False, not by raising.

    An instance it couldn't retag keeps the first node's tags, NodeIndex included.
    """
    fleet_mocks["create_fleet"].return_value = ("fleet-1", ["i-1", "i-2"], [])
    provisioner = AWSInstanceProvisioner()
    with (
        patch("sdcm.provision.aws.provisioner.set_tags_on_instances", side_effect=[True, False]),
        patch("sdcm.provision.aws.provisioner.terminate_instances_by_id") as terminate,
        pytest.raises(ProvisionError, match="Failed to tag EC2 Fleet instance i-2"),
    ):
        provisioner._execute_ec2_fleet_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large")],
            count=2,
            tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
        )

    terminate.assert_called_once_with(region_name="us-east-1", instance_ids=["i-1", "i-2"])


def test_abandoned_plain_spot_requests_have_their_instances_terminated(provision_parameters):
    """Cancelling a spot request doesn't terminate the instance it launched, so a timed-out wait must."""
    provisioner = AWSInstanceProvisioner()
    calls = MagicMock()
    with (
        patch("sdcm.provision.aws.provisioner.create_spot_instance_request", return_value=["sir-1", "sir-2"]),
        patch("sdcm.provision.aws.provisioner.wait_for_provision_request_done", return_value=[]),
        patch.object(AWSInstanceProvisioner, "_ec2_client", return_value=calls.ec2),
        patch("sdcm.provision.aws.provisioner.get_spot_request_instance_ids", return_value=["i-1"]) as lookup,
        patch("sdcm.provision.aws.provisioner.terminate_instances_by_id", calls.terminate),
    ):
        instances = provisioner._execute_spot_instance_request(
            provision_parameters=provision_parameters,
            instance_parameters=make_instance_parameters("i7i.large"),
            count=2,
            tags=[{"NodeIndex": "1"}, {"NodeIndex": "2"}],
        )

    assert instances == []
    lookup.assert_called_once_with(region_name="us-east-1", request_ids=["sir-1", "sir-2"])
    # cancelled first, so no request launches another instance after the lookup
    assert [name for name, *_ in calls.mock_calls] == ["ec2.cancel_spot_instance_requests", "terminate"]
    calls.terminate.assert_called_once_with(region_name="us-east-1", instance_ids=["i-1"])


def test_on_demand_uses_preferred_instance_type_only(provision_parameters):
    """On-demand provisioning launches only the preferred instance type."""
    with (
        patch("sdcm.provision.aws.provisioner.ec2_services") as ec2_services,
        patch("sdcm.provision.aws.provisioner.set_tags_on_instances"),
    ):
        service = MagicMock()
        ec2_services.__getitem__.return_value = service
        service.create_instances.return_value = []

        AWSInstanceProvisioner._provision_on_demand_instances(
            provision_parameters=provision_parameters,
            instance_parameters=[make_instance_parameters("i7i.large"), make_instance_parameters("i4i.large")],
            count=1,
            tags=[{"NodeIndex": "1"}],
        )

    assert service.create_instances.call_args.kwargs["InstanceType"] == "i7i.large"
