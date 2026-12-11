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

import os
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from sdcm.cluster import NoMonitorSet
from sdcm.cluster_aws import AWSCluster
from sdcm.exceptions import CapacityReservationError
from sdcm.provision.aws import utils as aws_utils
from sdcm.provision.aws.az_resolver import AZResolver
from sdcm.provision.aws.capacity_errors import (
    InstanceTerminatedAtLaunchError,
    ProvisioningCapacityExhausted,
    RegionAMINotFoundError,
)
from sdcm.provision.aws.region_fallback import cleanup_region, switch_region
from sdcm.sct_provision.aws.layout import SCTProvisionAWSLayout
from sdcm.tester import ClusterTester
from unit_tests.lib.dot_dict import DotDict
from unit_tests.unit.nemesis import nemesis_config


def _capacity_error() -> ClientError:
    return ClientError(
        error_response={"Error": {"Code": "InsufficientInstanceCapacity", "Message": "Insufficient capacity."}},
        operation_name="RunInstances",
    )


def _make_layout_params(**overrides):
    params = DotDict(
        {
            "cluster_backend": "aws",
            "region_name": "us-east-1",
            "availability_zone": "a",
            "instance_type_db": "i4i.large",
            "instance_type_loader": "t3.small",
            "instance_type_monitor": "t3.small",
            "pre_filter_unavailable_availability_zones": True,
            "fallback_to_next_availability_zone": True,
            "aws_fallback_to_next_availability_zone": False,
            "use_capacity_reservation": False,
            "instance_provision": "spot",
            "test_id": "test-id-123",
            "n_db_nodes": 3,
            "nemesis": nemesis_config(),
            **overrides,
        }
    )
    params.region_names = params["region_name"].split()
    return params


@pytest.fixture(name="patched_aws_region")
def patched_aws_region_fixture():
    """Patch AwsRegion in the AZ resolver to report AZs a, b and c of us-east-1."""
    with patch("sdcm.provision.aws.az_resolver.AwsRegion") as mock_cls:
        instance = mock_cls.return_value
        instance.get_common_availability_zones.return_value = ["us-east-1a", "us-east-1b", "us-east-1c"]
        instance.region_name = "us-east-1"
        yield instance


@pytest.fixture(name="patched_capacity_reservation")
def patched_capacity_reservation_fixture():
    """Patch capacity reservation (disabled, reserving nothing) and dedicated hosts in the AWS layout."""
    with (
        patch("sdcm.sct_provision.aws.layout.SCTCapacityReservation") as mock_cr,
        patch("sdcm.sct_provision.aws.layout.SCTDedicatedHosts"),
    ):
        mock_cr.is_capacity_reservation_enabled.return_value = False
        mock_cr.reserve.return_value = None
        yield mock_cr


def test_provision_retries_on_capacity_error(patched_aws_region, patched_capacity_reservation):  # noqa: ARG001
    """Core fallback flow: capacity error -> cleanup -> cache clear -> retry next AZ -> success."""
    params = _make_layout_params()
    layout = SCTProvisionAWSLayout(params)
    seen_azs: list[str] = []

    def fake_do_provision():
        seen_azs.append(params["availability_zone"])
        if len(seen_azs) == 1:
            raise _capacity_error()

    with (
        patch.object(layout, "_do_provision", side_effect=fake_do_provision),
        patch.object(layout, "_cleanup_partial_provision") as mock_cleanup,
        patch.object(layout, "_clear_cluster_caches") as mock_clear,
    ):
        layout.provision()
        assert seen_azs == ["a", "b"]
        mock_cleanup.assert_called_once()
        mock_clear.assert_called_once()
    assert params["availability_zone"] == "b"


def test_provision_non_capacity_error_propagates(patched_aws_region, patched_capacity_reservation):  # noqa: ARG001
    """Non-capacity errors (e.g. AuthFailure) must not trigger AZ retry."""
    layout = SCTProvisionAWSLayout(_make_layout_params())
    other_error = ClientError({"Error": {"Code": "AuthFailure", "Message": "Not authorized"}}, "RunInstances")
    with patch.object(layout, "_do_provision", side_effect=other_error):
        with patch.object(layout, "_cleanup_partial_provision") as mock_cleanup:
            with pytest.raises(ClientError):
                layout.provision()
            mock_cleanup.assert_not_called()


def test_provision_retries_on_spot_capacity_exhausted(patched_aws_region, patched_capacity_reservation):  # noqa: ARG001
    """Spot path raises ProvisioningCapacityExhausted (no ClientError) when capacity is unavailable;
    AZ fallback must treat it the same as an on-demand capacity ClientError.
    """
    params = _make_layout_params(instance_provision="spot")
    layout = SCTProvisionAWSLayout(params)
    seen_azs: list[str] = []

    def fake_do_provision():
        seen_azs.append(params["availability_zone"])
        if len(seen_azs) == 1:
            raise ProvisioningCapacityExhausted("End of provision plan reached, but no instances provisioned")

    with (
        patch.object(layout, "_do_provision", side_effect=fake_do_provision),
        patch.object(layout, "_cleanup_partial_provision") as mock_cleanup,
        patch.object(layout, "_clear_cluster_caches") as mock_clear,
    ):
        layout.provision()
        assert seen_azs == ["a", "b"]
        mock_cleanup.assert_called_once()
        mock_clear.assert_called_once()
    assert params["availability_zone"] == "b"


def test_provision_capacity_reservation_enabled_skips_layout_fallback(patched_aws_region, patched_capacity_reservation):  # noqa: ARG001
    """CR owns AZ iteration; layout-level retry would double-fallback and orphan reservations."""
    patched_capacity_reservation.is_capacity_reservation_enabled.return_value = True
    layout = SCTProvisionAWSLayout(_make_layout_params(use_capacity_reservation=True, instance_provision="on_demand"))
    with patch.object(layout, "_do_provision", side_effect=_capacity_error()) as mock_do:
        with pytest.raises(ClientError):
            layout.provision()
    assert mock_do.call_count == 1


def _fake_instance(instance_id: str, region: str) -> SimpleNamespace:
    """Build a stub with the boto3 Instance shape used by `_cleanup_partial_provision`."""
    return SimpleNamespace(
        instance_id=instance_id,
        meta=SimpleNamespace(client=SimpleNamespace(meta=SimpleNamespace(region_name=region))),
    )


def test_cleanup_partial_provision_groups_terminations_by_region():
    """Partial instances from different regions must be terminated against each region's client."""
    layout = SCTProvisionAWSLayout(_make_layout_params(region_name="us-east-1 eu-west-1"))
    layout.__dict__["db_cluster"] = SimpleNamespace(
        _provisioned_instances=[_fake_instance("i-aaa", "us-east-1"), _fake_instance("i-bbb", "eu-west-1")]
    )
    layout.__dict__["loader_cluster"] = SimpleNamespace(_provisioned_instances=[_fake_instance("i-ccc", "us-east-1")])

    us_client, eu_client = MagicMock(), MagicMock()
    fake_clients = {"us-east-1": us_client, "eu-west-1": eu_client}
    with patch.dict("sdcm.sct_provision.aws.layout.ec2_clients", fake_clients, clear=False):
        layout._cleanup_partial_provision()

    us_client.terminate_instances.assert_called_once()
    eu_client.terminate_instances.assert_called_once()
    assert sorted(us_client.terminate_instances.call_args.kwargs["InstanceIds"]) == ["i-aaa", "i-ccc"]
    assert eu_client.terminate_instances.call_args.kwargs["InstanceIds"] == ["i-bbb"]


def _aws_describe_instance(instance_id: str, az: str, node_index: int = 0) -> dict:
    return {
        "InstanceId": instance_id,
        "Placement": {"AvailabilityZone": az},
        "Tags": [{"Key": "NodeIndex", "Value": str(node_index)}],
    }


def _fake_aws_cluster(availability_zone: str) -> SimpleNamespace:
    return SimpleNamespace(
        region_names=["us-east-1"],
        node_type="scylla-db",
        params={"availability_zone": availability_zone},
        test_config=SimpleNamespace(test_id=lambda: "test-id-123"),
    )


@pytest.fixture(name="patched_ec2_for_get_instances")
def patched_ec2_for_get_instances_fixture():
    """Patch the AWS instance listing and EC2 wrapper; yield the listing mock for the test to fill."""
    with (
        patch("sdcm.cluster_aws.list_instances_aws") as mock_list,
        patch("sdcm.cluster_aws.ec2_client.EC2ClientWrapper") as mock_wrapper_cls,
    ):
        mock_wrapper_cls.return_value.get_instance.side_effect = lambda iid: SimpleNamespace(instance_id=iid)
        yield mock_list


def test_get_instances_finds_instances_relocated_by_az_fallback(patched_ec2_for_get_instances):
    """Instances live in AZ 'b' after fallback while params still say 'a'; az_idx=0 must still find them."""
    patched_ec2_for_get_instances.return_value = {
        "us-east-1": [
            _aws_describe_instance("i-0b1", "us-east-1b", node_index=0),
            _aws_describe_instance("i-0b2", "us-east-1b", node_index=1),
        ]
    }
    instances = AWSCluster._get_instances(_fake_aws_cluster(availability_zone="a"), dc_idx=0, az_idx=0)
    assert [i.instance_id for i in instances] == ["i-0b1", "i-0b2"]


def test_get_instances_returns_empty_when_az_idx_out_of_bounds(patched_ec2_for_get_instances):
    """az_idx beyond the number of populated AZs returns [] rather than raising IndexError."""
    patched_ec2_for_get_instances.return_value = {
        "us-east-1": [_aws_describe_instance("i-0a1", "us-east-1a", node_index=0)],
    }
    result = AWSCluster._get_instances(_fake_aws_cluster(availability_zone="a"), dc_idx=0, az_idx=5)
    assert result == []


def _make_tester_params(**overrides) -> DotDict:
    return DotDict(
        {
            "region_name": "us-east-1",
            "region_names": ["us-east-1"],
            "availability_zone": "a",
            "n_db_nodes": 1,
            "nemesis": nemesis_config(),
            **overrides,
        }
    )


def _make_tester_stub(params: dict, reuse_cluster=None) -> SimpleNamespace:
    """Build a stub with only the attributes the legacy-fallback helpers touch."""
    return SimpleNamespace(
        params=params,
        log=MagicMock(),
        db_cluster=None,
        cs_db_cluster=None,
        loaders=None,
        monitors=None,
        credentials=[],
        test_config=SimpleNamespace(REUSE_CLUSTER=reuse_cluster, test_id=lambda: "test-id-123"),
    )


@pytest.fixture
def terminate_stray_test_instances():
    """Patch the termination of the stray test instances, so that the cleanup calls no AWS API."""
    with patch("sdcm.tester.terminate_stray_test_instances") as terminate:
        yield terminate


def _raise_or_none(queue):
    item = queue.pop(0)
    if isinstance(item, BaseException):
        raise item
    return item


@pytest.mark.usefixtures("terminate_stray_test_instances")
def test_cleanup_destroys_existing_clusters_and_clears_credentials():
    """Legacy partial cleanup destroys the DB, loader and monitor clusters, unsets them and clears the credentials."""
    stub = _make_tester_stub(_make_tester_params())
    db_cluster, loaders, monitors = MagicMock(), MagicMock(), MagicMock()
    stub.db_cluster = db_cluster
    stub.loaders = loaders
    stub.monitors = monitors
    stub.credentials = [MagicMock(), MagicMock()]

    ClusterTester._cleanup_legacy_partial_aws_clusters(stub)

    db_cluster.destroy.assert_called_once()
    loaders.destroy.assert_called_once()
    monitors.destroy.assert_called_once()
    assert stub.db_cluster is None
    assert stub.loaders is None
    assert stub.monitors is None
    assert stub.credentials == []


@pytest.mark.usefixtures("terminate_stray_test_instances")
def test_cleanup_skips_no_monitor_set_and_swallows_destroy_errors():
    """`NoMonitorSet` has no instances to terminate; `destroy()` failures must not propagate."""
    stub = _make_tester_stub(_make_tester_params())
    stub.monitors = NoMonitorSet()
    broken = MagicMock()
    broken.destroy.side_effect = RuntimeError("boom")
    stub.db_cluster = broken

    ClusterTester._cleanup_legacy_partial_aws_clusters(stub)

    broken.destroy.assert_called_once()
    assert stub.db_cluster is None
    assert isinstance(stub.monitors, NoMonitorSet)


def test_cleanup_terminates_the_stray_instances_of_the_test(terminate_stray_test_instances):
    """A failed cluster constructor leaves its started instances in no cluster attribute."""
    stub = _make_tester_stub(_make_tester_params())

    ClusterTester._cleanup_legacy_partial_aws_clusters(stub)

    terminate_stray_test_instances.assert_called_once_with("test-id-123", "us-east-1")


def test_cleanup_keeps_the_instances_of_a_reused_cluster(terminate_stray_test_instances):
    """A reused cluster has the TestId of the test, so the cleanup must not terminate its instances."""
    stub = _make_tester_stub(_make_tester_params(), reuse_cluster="test-id-123")

    ClusterTester._cleanup_legacy_partial_aws_clusters(stub)

    terminate_stray_test_instances.assert_not_called()


@pytest.mark.parametrize(
    ("first_exc", "expected_calls", "expected_cleanup_calls", "expected_final_az"),
    [
        pytest.param(None, 1, 0, "a", id="success_first_attempt"),
        pytest.param(_capacity_error(), 2, 1, "b", id="capacity_error_then_retry"),
        pytest.param(ProvisioningCapacityExhausted("spot empty"), 2, 1, "b", id="spot_exhaustion_then_retry"),
        pytest.param(
            InstanceTerminatedAtLaunchError("Server.InternalError: Internal error on launch"),
            2,
            1,
            "b",
            id="instance_terminated_at_launch_then_retry",
        ),
    ],
)
def test_provision_legacy_with_az_fallback_succeeds(
    first_exc, expected_calls, expected_cleanup_calls, expected_final_az
):
    """Both on-demand capacity errors (ClientError) and spot exhaustion (ProvisioningCapacityExhausted)
    trigger AZ retry; clean first attempts skip cleanup entirely.
    """
    stub = _make_tester_stub(_make_tester_params(availability_zone="a"))
    calls = [first_exc, None]
    stub._provision_legacy_aws_clusters = MagicMock(side_effect=lambda *_a, **_k: _raise_or_none(calls))
    stub._cleanup_legacy_partial_aws_clusters = MagicMock()

    region_exhausted, _ = ClusterTester._provision_legacy_with_az_fallback(
        stub, loader_info={}, db_info={}, monitor_info={}, candidates=[["a"], ["b"]], last_error=None
    )

    assert region_exhausted is False
    assert stub._provision_legacy_aws_clusters.call_count == expected_calls
    assert stub._cleanup_legacy_partial_aws_clusters.call_count == expected_cleanup_calls
    assert stub.params["availability_zone"] == expected_final_az


def test_provision_legacy_with_az_fallback_returns_region_exhausted_when_all_candidates_fail():
    """When every AZ candidate hits a capacity error, legacy fallback reports region exhaustion and the last error."""
    stub = _make_tester_stub(_make_tester_params(availability_zone="a"))
    error = _capacity_error()
    stub._provision_legacy_aws_clusters = MagicMock(side_effect=error)
    stub._cleanup_legacy_partial_aws_clusters = MagicMock()

    region_exhausted, last_error = ClusterTester._provision_legacy_with_az_fallback(
        stub, loader_info={}, db_info={}, monitor_info={}, candidates=[["a"], ["b"]], last_error=None
    )

    assert region_exhausted is True
    assert last_error is error
    assert stub._provision_legacy_aws_clusters.call_count == 2


def test_provision_legacy_with_az_fallback_non_capacity_error_propagates():
    """A non-capacity error from legacy provisioning propagates after the first attempt, without trying the next AZ."""
    stub = _make_tester_stub(_make_tester_params(availability_zone="a"))
    other_error = ClientError({"Error": {"Code": "AuthFailure", "Message": "denied"}}, "RunInstances")
    stub._provision_legacy_aws_clusters = MagicMock(side_effect=other_error)
    stub._cleanup_legacy_partial_aws_clusters = MagicMock()

    with pytest.raises(ClientError):
        ClusterTester._provision_legacy_with_az_fallback(
            stub, loader_info={}, db_info={}, monitor_info={}, candidates=[["a"], ["b"]], last_error=None
        )
    assert stub._provision_legacy_aws_clusters.call_count == 1


class _RegionParams(DotDict):
    """Params stub that derives `region_names` from `region_name` like `SCTConfiguration`."""

    ami_id_params = ["ami_id_db_scylla", "ami_id_loader"]

    @property
    def region_names(self):
        return (self.get("region_name") or "").split()

    def resolve_amis(self, region_names, source_region=None):
        calls = self.setdefault("resolve_amis_calls", [])
        calls.append((list(region_names), source_region))


def _make_region_params(**overrides):
    return _RegionParams(
        {
            "cluster_backend": "aws",
            "region_name": "us-east-1",
            "availability_zone": "a",
            "instance_type_db": "i4i.large",
            "instance_type_loader": "t3.small",
            "instance_type_monitor": "t3.small",
            "fallback_to_next_region": True,
            "fallback_to_next_availability_zone": False,
            "use_capacity_reservation": False,
            "instance_provision": "on_demand",
            "test_id": "test-id-123",
            "n_db_nodes": 1,
            **overrides,
        }
    )


def test_region_fallback_relocates_on_capacity_exhaustion(patched_capacity_reservation):
    """On capacity exhaustion provision() cleans up, switches to the next region, resolves its AMIs and exports it."""
    params = _make_region_params()
    layout = SCTProvisionAWSLayout(params)
    seen_regions = []

    def fake_do_provision():
        seen_regions.append(params["region_name"])
        if len(seen_regions) == 1:
            raise _capacity_error()

    with (
        patch.object(AZResolver, "resolve"),
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        patch.object(layout, "_do_provision", side_effect=fake_do_provision),
        patch.object(layout, "_cleanup_region") as mock_cleanup,
    ):
        layout.provision()

    assert seen_regions == ["us-east-1", "eu-west-1"]
    assert params["region_name"] == "eu-west-1"
    assert os.environ["SCT_REGION_NAME"] == "eu-west-1"
    assert params.get("resolve_amis_calls") == [(["eu-west-1"], "us-east-1")]
    mock_cleanup.assert_called_once()


def test_region_fallback_non_capacity_error_propagates_and_restores(patched_capacity_reservation):
    """A non-capacity error propagates without region cleanup and leaves the original region in place."""
    params = _make_region_params()
    layout = SCTProvisionAWSLayout(params)
    auth_error = ClientError({"Error": {"Code": "AuthFailure", "Message": "denied"}}, "RunInstances")

    with (
        patch.object(AZResolver, "resolve"),
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        patch.object(layout, "_do_provision", side_effect=auth_error),
        patch.object(layout, "_cleanup_region") as mock_cleanup,
    ):
        with pytest.raises(ClientError):
            layout.provision()

    mock_cleanup.assert_not_called()
    assert params["region_name"] == "us-east-1"  # original region restored


def test_legacy_region_fallback_gate_rejects_multi_region():
    """The modern path now supports multi-DC fallback; the legacy path still refuses it via the gate."""
    stub = _make_region_tester_stub(region_name="us-east-1 eu-west-1")
    with pytest.raises(ValueError, match="single configured region"):
        ClusterTester._get_cluster_aws_with_region_fallback(stub, {}, {}, {})


@pytest.mark.parametrize(
    ("region_name", "expect_once", "expect_fallback"),
    [
        pytest.param("eu-west-1 us-west-2", True, False, id="multi_region_uses_once_path"),
        pytest.param("us-east-1", False, True, id="single_region_uses_region_fallback"),
    ],
)
def test_get_cluster_aws_routing_by_region_count(region_name, expect_once, expect_fallback):
    """`get_cluster_aws` routes multi-region to once-path, and single-region to legacy region-fallback path."""
    stub = _make_region_tester_stub(region_name=region_name)
    stub._get_cluster_aws_once = MagicMock()
    stub._get_cluster_aws_with_region_fallback = MagicMock()

    ClusterTester.get_cluster_aws(stub, {}, {}, {})

    assert stub._get_cluster_aws_once.called is expect_once
    assert stub._get_cluster_aws_with_region_fallback.called is expect_fallback


def test_region_fallback_all_regions_exhausted_raises_and_restores(patched_capacity_reservation):
    """When every candidate region is exhausted provision() raises and restores the original region and env."""
    params = _make_region_params()
    layout = SCTProvisionAWSLayout(params)

    with (
        patch.object(AZResolver, "resolve"),
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        patch.object(layout, "_do_provision", side_effect=_capacity_error()),
        patch.object(layout, "_cleanup_region"),
    ):
        with pytest.raises(RuntimeError, match="all fallback candidates"):
            layout.provision()

    assert params["region_name"] == "us-east-1"
    assert os.environ.get("SCT_REGION_NAME") is None


def test_region_fallback_capacity_reservation_exhaustion_relocates(patched_capacity_reservation):
    """A CapacityReservationError triggers relocation to the next region like an EC2 capacity error."""
    patched_capacity_reservation.is_capacity_reservation_enabled.return_value = True
    params = _make_region_params(use_capacity_reservation=True)
    layout = SCTProvisionAWSLayout(params)
    seen_regions = []

    def fake_do_provision():
        seen_regions.append(params["region_name"])
        if len(seen_regions) == 1:
            raise CapacityReservationError("no CR capacity in any AZ")

    with (
        patch.object(AZResolver, "resolve"),
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        patch.object(layout, "_do_provision", side_effect=fake_do_provision),
        patch.object(layout, "_cleanup_region"),
    ):
        layout.provision()

    assert seen_regions == ["us-east-1", "eu-west-1"]
    assert params["region_name"] == "eu-west-1"


def test_region_fallback_skips_region_without_equivalent_ami(patched_capacity_reservation):
    """A candidate region without an equivalent AMI is skipped; with no region left provision() raises and restores."""
    params = _make_region_params()
    layout = SCTProvisionAWSLayout(params)

    def raise_no_ami(region_names, source_region=None):  # noqa: ARG001
        raise RegionAMINotFoundError("no equivalent AMI in eu-west-1")

    params.resolve_amis = raise_no_ami
    with (
        patch.object(AZResolver, "resolve"),
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        patch.object(layout, "_do_provision", side_effect=_capacity_error()),
        patch.object(layout, "_cleanup_region"),
    ):
        with pytest.raises(RuntimeError, match="all fallback candidates"):
            layout.provision()
    assert params["region_name"] == "us-east-1"


def _make_region_tester_stub(**param_overrides):
    params = _RegionParams(
        {
            "region_name": "us-east-1",
            "availability_zone": "a",
            "fallback_to_next_region": True,
            "cluster_backend": "aws",
            "test_id": "t-1",
            **param_overrides,
        }
    )
    stub = SimpleNamespace(params=params, log=MagicMock(), test_config=MagicMock())

    def bind(method):
        return lambda *args, **kwargs: method(stub, *args, **kwargs)

    stub._enforce_single_region_gate = bind(ClusterTester._enforce_single_region_gate)
    stub._switch_region_legacy = bind(ClusterTester._switch_region_legacy)
    stub._restore_region_legacy = bind(ClusterTester._restore_region_legacy)
    stub._cleanup_region_legacy = MagicMock()
    stub.prepare_kms_host = MagicMock()
    return stub


def test_legacy_region_fallback_relocates_on_exhaustion():
    """Legacy path relocates on exhaustion: cleans up, resolves AMIs, persists placement and re-preps the KMS host."""
    stub = _make_region_tester_stub()
    seen_regions = []

    def fake_attempt(loader_info, db_info, monitor_info):  # noqa: ARG001
        seen_regions.append(stub.params["region_name"])
        if len(seen_regions) == 1:
            return True, _capacity_error(), [["a"]]
        return False, None, [["a"]]

    stub._attempt_region_legacy = fake_attempt
    with patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]):
        ClusterTester._get_cluster_aws_with_region_fallback(stub, {}, {}, {})

    assert seen_regions == ["us-east-1", "eu-west-1"]
    assert stub.params["region_name"] == "eu-west-1"
    assert stub.params.get("resolve_amis_calls") == [(["eu-west-1"], "us-east-1")]
    stub._cleanup_region_legacy.assert_called_once()
    stub.test_config.persist_resolved_placement_if_changed.assert_called_once()
    stub.prepare_kms_host.assert_called_once_with()


def test_switch_region_legacy_re_preps_kms_host_for_target_region():
    """_switch_region_legacy sets the target region and prepares the KMS host there."""
    stub = _make_region_tester_stub()

    stub._switch_region_legacy("eu-west-1", ["a"], "us-east-1", {}, {}, {})

    assert stub.params["region_name"] == "eu-west-1"
    stub.prepare_kms_host.assert_called_once_with()


def test_legacy_region_fallback_restores_region_when_switch_region_kms_prep_fails():
    """A KMS prep failure during the region switch propagates and restores the original region and AZ."""
    stub = _make_region_tester_stub()
    stub.prepare_kms_host.side_effect = RuntimeError("KMS alias creation throttled")
    stub._attempt_region_legacy = MagicMock(return_value=(True, _capacity_error(), [["a"]]))

    with (
        patch.object(AZResolver, "get_region_fallback_candidates", return_value=[("eu-west-1", ["a"])]),
        pytest.raises(RuntimeError, match="KMS alias creation throttled"),
    ):
        ClusterTester._get_cluster_aws_with_region_fallback(stub, {}, {}, {})

    assert stub.params["region_name"] == "us-east-1"
    assert stub.params["availability_zone"] == "a"


def test_cleanup_region_deletes_abandoned_kms_alias():
    """cleanup_region runs the partial cleanup, cleans the abandoned region and deletes the test's KMS alias there."""
    partial_cleanup = MagicMock()

    with (
        patch("sdcm.provision.aws.region_fallback.cleanup_abandoned_region") as mock_cleanup_abandoned_region,
        patch("sdcm.provision.aws.region_fallback.AwsKms") as mock_aws_kms,
    ):
        cleanup_region("t-1", "us-east-1", partial_cleanup=partial_cleanup)

    partial_cleanup.assert_called_once()
    mock_cleanup_abandoned_region.assert_called_once_with("t-1", "us-east-1")
    mock_aws_kms.assert_called_once_with(region_names=["us-east-1"])
    mock_aws_kms.return_value.delete_alias.assert_called_once_with("alias/testid-t-1", tolerate_errors=True)


def test_cleanup_region_tolerates_kms_delete_failure():
    """cleanup_region completes when deleting the KMS alias raises."""
    partial_cleanup = MagicMock()

    with (
        patch("sdcm.provision.aws.region_fallback.cleanup_abandoned_region"),
        patch("sdcm.provision.aws.region_fallback.AwsKms") as mock_aws_kms,
    ):
        mock_aws_kms.return_value.delete_alias.side_effect = RuntimeError("no credentials")
        cleanup_region("t-1", "us-east-1", partial_cleanup=partial_cleanup)

    partial_cleanup.assert_called_once()
    mock_aws_kms.return_value.delete_alias.assert_called_once_with("alias/testid-t-1", tolerate_errors=True)


def test_cleanup_region_skips_kms_cleanup_without_region():
    """Without a region, cleanup_region runs only the partial cleanup."""
    partial_cleanup = MagicMock()

    with (
        patch("sdcm.provision.aws.region_fallback.cleanup_abandoned_region") as mock_cleanup_abandoned_region,
        patch("sdcm.provision.aws.region_fallback.AwsKms") as mock_aws_kms,
    ):
        cleanup_region("t-1", None, partial_cleanup=partial_cleanup)

    partial_cleanup.assert_called_once()
    mock_cleanup_abandoned_region.assert_not_called()
    mock_aws_kms.assert_not_called()


def test_switch_region_sets_placement_resolves_amis_and_invalidates():
    """switch_region sets region, AZs and env, clears CR cache, resolves AMIs from source region, invalidates caches."""
    params = DotDict({"region_name": "us-east-1", "availability_zone": "a"})
    params.region_names = ["us-east-1"]
    params.resolve_amis = MagicMock()
    invalidate = MagicMock()

    with patch("sdcm.provision.aws.region_fallback.SCTCapacityReservation") as mock_cr:
        mock_cr.reservations = {"stale": 1}
        switch_region(params, "eu-west-1", ["b", "c"], source_region="us-east-1", invalidate_caches=invalidate)
        assert mock_cr.reservations == {}

    assert os.environ["SCT_REGION_NAME"] == "eu-west-1"
    assert params["region_name"] == "eu-west-1"
    assert params["availability_zone"] == "b,c"
    params.resolve_amis.assert_called_once_with(["eu-west-1"], source_region="us-east-1")
    invalidate.assert_called_once_with()


def test_cleanup_abandoned_region_cancels_crs_and_terminates_non_runner_instances():
    """cleanup_abandoned_region cancels the test's capacity reservations and terminates its non-runner instances."""
    region = "us-east-1"
    instances = [
        {"InstanceId": "i-runner", "Tags": [{"Key": "NodeType", "Value": "sct-runner"}]},
        {"InstanceId": "i-db", "Tags": [{"Key": "NodeType", "Value": "scylla-db"}]},
    ]
    client = MagicMock()

    with (
        patch(
            "sdcm.provision.aws.capacity_reservation.SCTCapacityReservation.cancel_all_regions"
        ) as cancel_all_regions,
        patch("sdcm.provision.aws.utils.list_instances_aws", return_value={region: instances}),
        patch.dict(aws_utils.ec2_clients, {region: client}, clear=False),
    ):
        aws_utils.cleanup_abandoned_region("t-1", region)

    cancel_all_regions.assert_called_once_with("t-1")
    client.terminate_instances.assert_called_once_with(InstanceIds=["i-db"])


def test_cleanup_abandoned_region_never_raises_on_failure():
    """cleanup_abandoned_region swallows failures of reservation cancelling and instance listing."""
    with (
        patch(
            "sdcm.provision.aws.capacity_reservation.SCTCapacityReservation.cancel_all_regions",
            side_effect=RuntimeError("boom"),
        ),
        patch("sdcm.provision.aws.utils.list_instances_aws", side_effect=RuntimeError("boom")),
    ):
        aws_utils.cleanup_abandoned_region("t-1", "us-east-1")  # must not raise


@pytest.mark.parametrize(
    "failure",
    [
        RegionAMINotFoundError("no equivalent AMI in us-west-2"),
        ClientError({"Error": {"Code": "UnauthorizedOperation"}}, "DescribeImages"),
        RuntimeError("KMS alias re-prep blew up"),
    ],
    ids=["no_ami", "client_error", "unexpected"],
)
def test_upfront_spot_relocation_never_fails_provisioning(failure):
    """Relocation is an opt-in optimization run before the first attempt; the configured region is always a
    valid place to start. Anything `_switch_region` raises must degrade to "stay put" - otherwise a tuning
    knob becomes a new way for runs to fail outright.
    """
    params = _make_layout_params(spot_score_region_relocation_margin=3)
    layout = SCTProvisionAWSLayout(params)

    with (
        patch.object(AZResolver, "get_preferred_spot_region", return_value=("us-west-2", ["a"])),
        patch.object(SCTProvisionAWSLayout, "_switch_region", side_effect=failure),
    ):
        layout._relocate_to_preferred_spot_region()

    assert params.region_names == ["us-east-1"], "the configured region must survive a failed relocation"
