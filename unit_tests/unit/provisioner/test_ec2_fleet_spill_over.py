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

"""spot_fleet DB nodes spilling into the next AZ on the upfront provision-resources path."""

from unittest.mock import MagicMock, patch

import pytest

from sdcm.provision.aws.az_resolver import AZResolver, is_az_spill_over_enabled
from sdcm.provision.aws.capacity_errors import ProvisioningCapacityExhausted, get_failed_region
from sdcm.sct_provision.aws.cluster import DBCluster

SPILL_OVER_PARAMS = {"instance_provision": "spot_fleet", "simulated_racks": 3}


class _Params(dict):
    @property
    def region_names(self):
        return (self.get("region_name") or "").split()


@pytest.mark.parametrize(
    "overrides, enabled",
    [
        pytest.param({}, True, id="spot_fleet_with_logical_racks"),
        pytest.param({"simulated_racks": 0}, False, id="racks_are_azs"),
        pytest.param({"instance_provision": "spot"}, False, id="plain_spot"),
        pytest.param({"use_placement_group": True}, False, id="placement_group"),
        pytest.param({"use_capacity_reservation": True}, False, id="capacity_reservation"),
        pytest.param({"use_dedicated_host": True}, False, id="dedicated_host"),
    ],
)
def test_spill_over_only_with_spot_fleet_and_logical_racks(overrides, enabled):
    """Spill-over needs spot_fleet and logical racks, and no placement group, reservation or dedicated host."""
    assert is_az_spill_over_enabled(SPILL_OVER_PARAMS | overrides) is enabled


def test_spill_over_azs_offer_the_db_type_have_an_sct_subnet_and_are_not_configured():
    """Spill-over AZs offer the DB type, have an SCT subnet and are not configured already."""
    resolver = AZResolver(_Params({"region_name": "eu-west-1", "availability_zone": "a"}))
    with (
        patch.object(AZResolver, "_common_supported_letters", return_value=["a", "b", "c", "d"]) as supported,
        patch("sdcm.provision.aws.az_resolver.AwsRegion") as aws_region,
    ):
        aws_region.return_value.sct_subnet.side_effect = lambda region_az: None if region_az.endswith("d") else "subnet"

        assert resolver.spill_over_az_letters("eu-west-1", "i7i.large") == ["b", "c"]

    supported.assert_called_once_with(["eu-west-1"], ["a"], ["i7i.large"])


def _db_cluster(node_count=45) -> DBCluster:
    params = _Params(
        {
            "region_name": "eu-west-1",
            "n_db_nodes": node_count,
            "availability_zone": "a",
            "user_prefix": "test",
            "use_zero_nodes": False,
            "n_db_zero_token_nodes": None,
            "db_type": "scylla",
            "instance_type_db": "i7i.large",
            **SPILL_OVER_PARAMS,
        }
    )
    return DBCluster.model_construct(params=params, test_id="testid123", common_tags={})


def _instances(prefix, count):
    return [MagicMock(instance_id=f"i-{prefix}-{index}") for index in range(count)]


def _spill_over(cluster, launched_per_az, spill_letters=("b", "c"), node_count=45):
    """Run DBCluster._provision_with_spill_over with each AZ launching the given number of nodes."""
    tags = [{"NodeIndex": str(index)} for index in range(node_count)]
    names = [f"db-node-{index}" for index in range(node_count)]
    plan = MagicMock()
    plan.provision_instances.side_effect = [
        launched if isinstance(launched, Exception) else _instances(letter, launched)
        for letter, launched in zip(["a", *spill_letters], launched_per_az)
    ]
    with (
        patch.object(DBCluster, "provision_plan", return_value=plan) as provision_plan,
        patch.object(DBCluster, "_instance_parameters", return_value=MagicMock()) as instance_parameters,
        patch.object(AZResolver, "spill_over_az_letters", return_value=list(spill_letters)) as spill_letters_lookup,
        patch("sdcm.sct_provision.aws.cluster.terminate_instances_by_id") as terminate,
    ):
        try:
            result = cluster._provision_with_spill_over(0, 0, tags, names, node_count)
        except Exception as exc:  # noqa: BLE001 - handed back for the test to assert on
            result = exc
    return result, plan, provision_plan, instance_parameters, spill_letters_lookup, terminate


def test_the_rest_spills_into_the_next_az_with_the_next_nodes_tags():
    """Nodes the first AZ can't launch go to the next AZ, with the tags and names of the nodes that come next."""
    instances, plan, provision_plan, instance_parameters, _, terminate = _spill_over(_db_cluster(), [30, 15])

    assert len(instances) == 45
    assert [call.args[1] for call in provision_plan.call_args_list] == ["a", "b"]
    assert all(call.kwargs["spill_over"] for call in provision_plan.call_args_list)
    second = plan.provision_instances.call_args_list[1].kwargs
    assert second["node_count"] == 15
    assert second["node_tags"][0] == {"NodeIndex": "30"}
    assert second["node_names"][0] == "db-node-30"
    assert instance_parameters.call_args_list[1].kwargs == {"region_id": 0, "spill_over_availability_zone": "b"}
    terminate.assert_not_called()


def test_other_azs_are_looked_up_only_once_the_first_runs_out():
    """Other AZs are looked up only once the first AZ runs out of capacity."""
    instances, _, _, _, spill_letters_lookup, _ = _spill_over(_db_cluster(), [45])

    assert len(instances) == 45
    spill_letters_lookup.assert_not_called()


def test_an_az_without_any_capacity_is_skipped():
    """An AZ that launches nothing is skipped and the rest goes to the AZ after it."""
    instances, _, provision_plan, _, _, _ = _spill_over(_db_cluster(), [30, 0, 15])

    assert len(instances) == 45
    assert [call.args[1] for call in provision_plan.call_args_list] == ["a", "b", "c"]


def test_every_az_exhausted_terminates_everything_and_raises_for_the_az_fallback():
    """When every AZ runs out, all launched nodes are terminated and the error names the region for AZ fallback."""
    error, _, _, _, _, terminate = _spill_over(_db_cluster(), [30, 0, 5])

    assert isinstance(error, ProvisioningCapacityExhausted)
    assert "10 of 45 DB nodes" in str(error)
    assert get_failed_region(error) is not None
    terminate.assert_called_once()
    assert len(terminate.call_args.kwargs["instance_ids"]) == 35


def test_an_error_in_a_later_az_terminates_what_the_earlier_ones_launched():
    """An error in a later AZ terminates the instances the earlier AZs launched."""
    error, _, _, _, _, terminate = _spill_over(_db_cluster(), [30, RuntimeError("no subnet")])

    assert isinstance(error, RuntimeError)
    assert terminate.call_args.kwargs["instance_ids"] == [f"i-a-{index}" for index in range(30)]


@pytest.mark.parametrize("enabled", [True, False])
def test_provision_spills_over_only_when_enabled(enabled):
    """provision() takes the spill-over path only when spill-over is enabled, and the single-AZ path otherwise."""
    cluster = _db_cluster(node_count=5)
    with (
        patch("sdcm.sct_provision.aws.cluster.is_az_spill_over_enabled", return_value=enabled),
        patch.object(DBCluster, "_node_tags", return_value=[{}] * 5),
        patch.object(DBCluster, "_node_names", return_value=["db"] * 5),
        patch.object(DBCluster, "_instance_parameters", return_value=MagicMock()),
        patch.object(DBCluster, "_provision_with_spill_over", return_value=_instances("a", 5)) as spill_over,
        patch.object(DBCluster, "_provision_az_instances", return_value=_instances("a", 5)) as single_az,
    ):
        cluster.provision()

    assert spill_over.called is enabled
    assert single_az.called is not enabled
