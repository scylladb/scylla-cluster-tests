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
# Copyright (c) 2020 ScyllaDB

from unittest.mock import ANY, MagicMock, Mock, patch

import pytest

from sdcm.provision.aws.constants import EC2_FLEET_LAUNCH_TEMPLATE_PREFIX
from sdcm.sct_config import SCTConfiguration
from sdcm.utils import resources_cleanup
from sdcm.utils.resources_cleanup import (
    clean_cloud_resources,
    clean_clusters_gke,
    clean_elastic_ips_aws,
    clean_instances_aws,
    clean_instances_gce,
    clean_instances_oci,
    clean_launch_templates_aws,
    clean_resources_docker,
    clean_spot_fleet_requests_aws,
)
from utils.cloud_cleanup.aws.clean_aws import clean_unattached_security_groups

SCT_RUNNER_AWS = {
    "Tags": [{"Key": "NodeType", "Value": "sct-runner"}],
    "InstanceId": "i-1111",
}


@patch("boto3.client")
class TestCleanInstanceAws:
    """clean_instances_aws(): tag validation, SCT runner protection and termination."""

    def test_empty_tags_dict(self, _):
        """An empty tags dict raises AssertionError."""
        with pytest.raises(AssertionError, match="not provided"):
            clean_instances_aws({})

    def test_empty_list(self, ec2_client):
        """With no matching instances, nothing is terminated."""
        with patch.object(resources_cleanup, "list_instances_aws", Mock(return_value={})) as list_instances_aws:
            resources_cleanup.clean_instances_aws(
                {
                    "TestId": 1111,
                }
            )
        list_instances_aws.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
            group_as_region=True,
        )
        ec2_client().terminate_instances.assert_not_called()

    def test_sct_runner(self, ec2_client):
        """An instance tagged as sct-runner is left running."""
        with patch.object(
            resources_cleanup, "list_instances_aws", Mock(return_value={"eu-north-1": [SCT_RUNNER_AWS]})
        ) as list_instances_aws:
            clean_instances_aws(
                {
                    "TestId": 1111,
                }
            )
        list_instances_aws.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
            group_as_region=True,
        )
        ec2_client().terminate_instances.assert_not_called()

    def test_terminate(self, ec2_client):
        """A matching instance is terminated by its id."""
        with patch.object(
            resources_cleanup, "list_instances_aws", Mock(return_value={"eu-north-1": [{"InstanceId": "i-1111"}]})
        ) as list_instances_aws:
            clean_instances_aws(
                {
                    "TestId": 1111,
                }
            )
        list_instances_aws.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
            group_as_region=True,
        )
        ec2_client().terminate_instances.assert_called_once_with(InstanceIds=["i-1111"])


@patch("boto3.client")
class TestCleanElasticIpsAws:
    """clean_elastic_ips_aws(): tag validation and disassociate-then-release of matching IPs."""

    def test_empty_tags_dict(self, _):
        """An empty tags dict raises AssertionError."""
        with pytest.raises(AssertionError, match="not provided"):
            clean_elastic_ips_aws({})

    def test_empty_list(self, ec2_client):
        """With no matching elastic IPs, nothing is disassociated or released."""
        with patch.object(resources_cleanup, "list_elastic_ips_aws", Mock(return_value={})) as list_elastic_ips_aws:
            clean_elastic_ips_aws(
                {
                    "TestId": 1111,
                }
            )
        list_elastic_ips_aws.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
            group_as_region=True,
        )
        ec2_client().disassociate_address.assert_not_called()
        ec2_client().release_address.assert_not_called()

    def test_release(self, ec2_client):
        """A matching elastic IP is disassociated and then released."""
        return_value = {
            "eu-north-1": [
                {
                    "AssociationId": 2222,
                    "AllocationId": 3333,
                    "PublicIp": "127.0.0.1",
                }
            ]
        }
        with patch.object(
            resources_cleanup, "list_elastic_ips_aws", Mock(return_value=return_value)
        ) as list_elastic_ips_aws:
            clean_elastic_ips_aws(
                {
                    "TestId": 1111,
                }
            )
        list_elastic_ips_aws.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
            group_as_region=True,
        )
        ec2_client().disassociate_address.assert_called_once_with(AssociationId=2222)
        ec2_client().release_address.assert_called_once_with(AllocationId=3333)


class TestCleanClustersGke:
    """clean_clusters_gke(): tag validation and destroying matching clusters."""

    def test_empty_tags_dict(self):
        """An empty tags dict raises AssertionError."""
        with pytest.raises(AssertionError, match="not provided"):
            clean_clusters_gke({})

    def test_destroy(self):
        """A GKE cluster matching the tags is destroyed."""
        cluster = MagicMock()
        with patch.object(resources_cleanup, "list_clusters_gke", Mock(return_value=[cluster])) as list_clusters_gke:
            clean_clusters_gke(
                {
                    "TestId": 1111,
                }
            )
        list_clusters_gke.assert_called_with(
            tags_dict={
                "TestId": 1111,
            }
        )
        cluster.destroy.assert_called_once_with()


class TestCleanInstancesGce:
    """clean_instances_gce(): tag validation and deleting matching instances."""

    def test_empty_tags_dict(self):
        """An empty tags dict raises AssertionError."""
        with pytest.raises(AssertionError, match="not provided"):
            clean_instances_gce({})

    def test_destroy(self):
        """A GCE instance matching the tags is deleted in its project."""
        instance = MagicMock()
        with patch.object(resources_cleanup, "list_instances_gce", Mock(return_value=[instance])) as list_instances_gce:
            with patch.object(
                resources_cleanup,
                "get_gce_compute_instances_client",
                Mock(return_value=(instance, dict(project_id="test"))),
            ):
                clean_instances_gce(
                    {
                        "TestId": 1111,
                    }
                )
        list_instances_gce.assert_called_with(
            tags_dict={
                "TestId": 1111,
            }
        )
        instance.delete.assert_called_once_with(instance=instance.name, project="test", zone=ANY)


@pytest.fixture
def oci_instance():
    """Provide a factory of mock OCI instances tagged with TestId and a given keep_action and state."""

    def _create(keep_action: str = "terminate", lifecycle_state: str = "RUNNING"):
        instance = MagicMock()
        instance.region = "us-ashburn-1"
        instance.id = "ocid1.instance.oc1..example"
        instance.display_name = "test-db-node"
        instance.lifecycle_state = lifecycle_state
        instance.defined_tags = {
            "sct": {
                "TestId": "1111",
                "NodeType": "scylla-db",
                "keep_action": keep_action,
            }
        }
        return instance

    return _create


def test_clean_instances_oci_terminate_calls_argus(oci_instance):
    """keep_action=terminate terminates the OCI instance and marks it terminated in Argus."""
    instance = oci_instance(keep_action="terminate")
    mock_compute_client = MagicMock()
    mock_argus_client = MagicMock()

    with patch.object(resources_cleanup, "list_instances_oci", return_value=[instance]) as list_instances_oci:
        with patch.object(resources_cleanup, "OciService") as service_class:
            with patch.object(
                resources_cleanup,
                "init_argus_client",
                return_value=mock_argus_client,
            ) as init_argus_client:
                with patch.object(resources_cleanup, "terminate_resource_in_argus") as terminate_in_argus:
                    service_class.return_value.get_compute_client.return_value = mock_compute_client
                    clean_instances_oci({"TestId": "1111"})

    list_instances_oci.assert_called_once_with(tags_dict={"TestId": "1111"}, verbose=False)
    init_argus_client.assert_called_once_with("1111")
    mock_compute_client.terminate_instance.assert_called_once_with("ocid1.instance.oc1..example")
    mock_compute_client.instance_action.assert_not_called()
    terminate_in_argus.assert_called_once_with(client=mock_argus_client, resource_name="test-db-node")


def test_clean_instances_oci_stop_when_keep_action_is_not_terminate(oci_instance):
    """keep_action=stop stops the OCI instance, leaving it and its Argus record in place."""
    instance = oci_instance(keep_action="stop")
    mock_compute_client = MagicMock()

    with patch.object(resources_cleanup, "list_instances_oci", return_value=[instance]) as list_instances_oci:
        with patch.object(resources_cleanup, "OciService") as service_class:
            with patch.object(resources_cleanup, "terminate_resource_in_argus") as terminate_in_argus:
                service_class.return_value.get_compute_client.return_value = mock_compute_client
                clean_instances_oci({"TestId": "1111"})

    list_instances_oci.assert_called_once_with(tags_dict={"TestId": "1111"}, verbose=False)
    mock_compute_client.instance_action.assert_called_once_with("ocid1.instance.oc1..example", "STOP")
    mock_compute_client.terminate_instance.assert_not_called()
    terminate_in_argus.assert_not_called()


@pytest.fixture
def oci_block_volume():
    """Provide a factory of mock OCI block volumes tagged with TestId and a given keep_action."""

    def _create(keep_action: str = "terminate"):
        volume = MagicMock()
        volume.id = "ocid1.volume.oc1..example"
        volume.display_name = "test-db-node-vol-0"
        volume.defined_tags = {
            "sct": {
                "TestId": "1111",
                "NodeType": "scylla-db",
                "keep_action": keep_action,
            }
        }
        return volume

    return _create


@pytest.mark.parametrize(
    ("keep_action", "should_delete"),
    [
        pytest.param("terminate", True, id="delete-volume"),
        pytest.param("stop", False, id="keep-volume"),
    ],
)
def test_clean_orphan_block_volumes_oci_keep_action_behavior(oci_block_volume, keep_action, should_delete):
    """An available orphan volume is deleted with keep_action=terminate and kept with keep_action=stop."""
    volume = oci_block_volume(keep_action=keep_action)
    mock_block_storage_client = MagicMock()

    with patch.object(resources_cleanup, "OciService") as service_class:
        with patch.object(resources_cleanup, "get_oci_compartment_id", return_value="ocid1.compartment.test"):
            with patch(
                "sdcm.utils.resources_cleanup.oci.pagination.list_call_get_all_results_generator",
                return_value=[volume],
            ) as pager:
                with patch.object(resources_cleanup, "delete_oci_volume_with_retry") as delete_volume:
                    service_class.return_value.get_block_storage_client.return_value = mock_block_storage_client
                    resources_cleanup.clean_orphan_block_volumes_oci(
                        tags_dict={"TestId": "1111", "NodeType": ["scylla-db"]},
                        regions=["us-ashburn-1"],
                    )

    pager.assert_called_once_with(
        mock_block_storage_client.list_volumes,
        yield_mode="record",
        compartment_id="ocid1.compartment.test",
        lifecycle_state="AVAILABLE",
    )

    if should_delete:
        delete_volume.assert_called_once_with(
            block_storage_client=mock_block_storage_client,
            volume_id="ocid1.volume.oc1..example",
            volume_name="test-db-node-vol-0",
            region="us-ashburn-1",
            logger=resources_cleanup.LOGGER,
        )
    else:
        delete_volume.assert_not_called()


class TestCleanResourcesDocker:
    """clean_resources_docker(): tag validation and force-removal of containers and images."""

    def test_empty_tags_dict(self):
        """An empty tags dict raises AssertionError."""
        with pytest.raises(AssertionError, match="not provided"):
            clean_resources_docker({})

    @staticmethod
    def test_destroy():
        """A matching container (with its volumes) and image are force-removed."""
        image = MagicMock()
        container = MagicMock()
        with patch.object(
            resources_cleanup,
            "list_resources_docker",
            Mock(return_value={"images": [image], "containers": [container]}),
        ) as list_resources_docker:
            clean_resources_docker(
                {
                    "TestId": 1111,
                }
            )
        list_resources_docker.assert_called_with(
            tags_dict={
                "TestId": 1111,
            },
        )
        container.remove.assert_called_once_with(v=True, force=True)
        image.client.images.remove.assert_called_once_with(image=image.id, force=True)


class TestCleanCloudResources:
    """clean_cloud_resources() tag requirements and resilience, with every cleanup step patched."""

    integration = False  # set it to True if you want to run test with actual cloud operations.
    functions_to_patch = (
        "sdcm.utils.resources_cleanup.clean_emr_clusters",
        "sdcm.utils.resources_cleanup.clean_spot_fleet_requests_aws",
        "sdcm.utils.resources_cleanup.clean_instances_aws",
        "sdcm.utils.resources_cleanup.clean_elastic_ips_aws",
        "sdcm.utils.resources_cleanup.clean_clusters_gke",
        "sdcm.utils.resources_cleanup.clean_orphaned_gke_disks",
        "sdcm.utils.resources_cleanup.clean_clusters_eks",
        "sdcm.utils.resources_cleanup.clean_instances_gce",
        "sdcm.utils.resources_cleanup.clean_instances_azure",
        "sdcm.utils.resources_cleanup.clean_instances_oci",
        "sdcm.utils.resources_cleanup.clean_orphan_block_volumes_oci",
        "sdcm.utils.resources_cleanup.clean_resources_docker",
        "sdcm.utils.resources_cleanup.clean_test_security_groups",
        "sdcm.utils.resources_cleanup.clean_load_balancers_aws",
        "sdcm.utils.resources_cleanup.clean_launch_templates_aws",
        "sdcm.utils.resources_cleanup.clean_cloudformation_stacks_aws",
        "sdcm.utils.resources_cleanup.clean_placement_groups_aws",
        "sdcm.utils.resources_cleanup.clean_aws_kms_alias",
        "sdcm.utils.resources_cleanup.SCTCapacityReservation",
        "sdcm.utils.resources_cleanup.SCTDedicatedHosts",
    )

    @pytest.fixture(autouse=True)
    def fixture_config(self, monkeypatch):
        """Set an AWS two-region config and patch all per-resource cleanup functions."""
        monkeypatch.setenv(name="SCT_CLUSTER_BACKEND", value="aws")
        monkeypatch.setenv(name="SCT_REGION_NAME", value="eu-north-1 eu-west-1")

        self.config = SCTConfiguration()

        if not self.integration:
            for func in self.functions_to_patch:
                patch(func).start()
        yield
        patch.stopall()

    def test_no_tag_testid_and_runbyuser(self):
        """With no tags, cleanup is refused and returns a falsy result."""
        params = {}
        res = clean_cloud_resources(params, self.config)
        assert not res

    def test_other_tags_and_no_testid_and_runbyuser(self):
        """Without TestId or RunByUser, other tags alone get cleanup refused."""
        params = {"NodeType": "scylla-db"}
        res = clean_cloud_resources(params, self.config)
        assert not res

    def test_tag_testid_only(self):
        """Cleanup runs when only RunByUser is given."""
        params = {"RunByUser": "test"}
        res = clean_cloud_resources(params, self.config)
        assert res

    def test_tag_runbyuser_only(self):
        """Cleanup runs when only TestId is given."""
        params = {"TestId": "1111"}
        res = clean_cloud_resources(params, self.config)
        assert res

    def test_tags_testid_and_runbyuser(self):
        """Cleanup runs when both TestId and RunByUser are given."""
        params = {"RunByUser": "test", "TestId": "1111"}
        res = clean_cloud_resources(params, self.config)
        assert res

    def test_tags_testid_and_runbyuser_with_other(self):
        """Cleanup runs with TestId and RunByUser plus extra tags."""
        params = {"RunByUser": "test", "TestId": "1111", "NodeType": "monitor"}
        res = clean_cloud_resources(params, self.config)
        assert res

    def test_aws_backend_cleans_only_ec2_fleet_launch_templates(self):
        """The aws backend deletes EC2 Fleet's leaked launch templates (SCT-779), never long-lived ones."""
        clean_cloud_resources({"TestId": "1111"}, self.config)
        resources_cleanup.clean_launch_templates_aws.assert_called_once_with(
            {"TestId": "1111"}, regions=ANY, dry_run=False, name_prefix=EC2_FLEET_LAUNCH_TEMPLATE_PREFIX
        )

    def test_step_failure_does_not_abort_cleanup(self):
        """After a cleanup step raises, the run completes and the next step still runs."""
        # SCT-507: a cleanup step that raises (e.g. an unreachable region) must not
        # abort the whole run; later steps still execute.
        resources_cleanup.SCTDedicatedHosts.release_by_tags.side_effect = RuntimeError("me-south-1 unreachable")
        res = clean_cloud_resources({"RunByUser": "test"}, self.config)
        assert res  # the run completed and did not propagate the exception
        # clean_elastic_ips_aws runs right after the failing dedicated-hosts step
        resources_cleanup.clean_elastic_ips_aws.assert_called()


def _fleet_config(request_id, state, tags):
    return {
        "SpotFleetRequestId": request_id,
        "SpotFleetRequestState": state,
        "Tags": [{"Key": k, "Value": v} for k, v in tags.items()],
    }


def _paginator_returning(configs):
    paginator = MagicMock()
    paginator.paginate.return_value = [{"SpotFleetRequestConfigs": configs}]
    return paginator


# SCT-779: Spot Fleet Requests are tagged with the standard SCT tags at creation, so clean-resources
# discovers and cancels them by tag - like every other resource - even when the process that created
# them was killed before it could cancel them itself.


def test_clean_spot_fleet_requests_aws_cancels_matching_active_request():
    """An active spot fleet request with matching tags is cancelled with its instances."""
    tags = {"TestId": "1111", "RunByUser": "test"}
    configs = [_fleet_config("sfr-match", "active", tags)]
    with patch("boto3.client") as ec2_client_factory:
        ec2_client = ec2_client_factory.return_value
        ec2_client.get_paginator.return_value = _paginator_returning(configs)
        with patch("time.sleep") as sleep_mock:
            clean_spot_fleet_requests_aws(tags, regions=["eu-west-3"])

    ec2_client_factory.assert_called_once_with("ec2", region_name="eu-west-3")
    ec2_client.cancel_spot_fleet_requests.assert_called_once_with(
        SpotFleetRequestIds=["sfr-match"], TerminateInstances=True
    )
    sleep_mock.assert_called_once()


def test_clean_spot_fleet_requests_aws_skips_non_matching_tags():
    """A spot fleet request with other tags is left alone."""
    tags = {"TestId": "1111"}
    configs = [_fleet_config("sfr-other", "active", {"TestId": "2222"})]
    with patch("boto3.client") as ec2_client_factory:
        ec2_client = ec2_client_factory.return_value
        ec2_client.get_paginator.return_value = _paginator_returning(configs)
        clean_spot_fleet_requests_aws(tags, regions=["eu-west-3"])

    ec2_client.cancel_spot_fleet_requests.assert_not_called()


def test_clean_spot_fleet_requests_aws_skips_terminal_state_requests():
    """A spot fleet request already in a terminal state is left alone."""
    tags = {"TestId": "1111"}
    configs = [_fleet_config("sfr-old", "cancelled", tags)]
    with patch("boto3.client") as ec2_client_factory:
        ec2_client = ec2_client_factory.return_value
        ec2_client.get_paginator.return_value = _paginator_returning(configs)
        clean_spot_fleet_requests_aws(tags, regions=["eu-west-3"])

    ec2_client.cancel_spot_fleet_requests.assert_not_called()


def test_clean_spot_fleet_requests_aws_dry_run_does_not_cancel():
    """Dry run leaves a matching spot fleet request in place and returns without waiting."""
    tags = {"TestId": "1111"}
    configs = [_fleet_config("sfr-match", "active", tags)]
    with patch("boto3.client") as ec2_client_factory:
        ec2_client = ec2_client_factory.return_value
        ec2_client.get_paginator.return_value = _paginator_returning(configs)
        with patch("time.sleep") as sleep_mock:
            clean_spot_fleet_requests_aws(tags, regions=["eu-west-3"], dry_run=True)

    ec2_client.cancel_spot_fleet_requests.assert_not_called()
    sleep_mock.assert_not_called()


def test_clean_spot_fleet_requests_aws_matches_list_valued_node_type():
    """A list-valued NodeType filter matches a request whose NodeType is one of the values."""
    # clean_resources_according_post_behavior() passes NodeType as a list of allowed values (like
    # every other clean_*_aws tag filter), while a fleet request's own tag is a scalar string.
    tags = {"TestId": "1111", "NodeType": ["scylla-db", "loader"]}
    configs = [_fleet_config("sfr-match", "active", {"TestId": "1111", "NodeType": "scylla-db"})]
    with patch("boto3.client") as ec2_client_factory:
        ec2_client = ec2_client_factory.return_value
        ec2_client.get_paginator.return_value = _paginator_returning(configs)
        with patch("time.sleep"):
            clean_spot_fleet_requests_aws(tags, regions=["eu-west-3"])

    ec2_client.cancel_spot_fleet_requests.assert_called_once_with(
        SpotFleetRequestIds=["sfr-match"], TerminateInstances=True
    )


def test_clean_spot_fleet_requests_aws_error_in_one_region_does_not_abort_others():
    """An API error in one region is skipped and matching requests in later regions are still cancelled."""
    tags = {"TestId": "1111"}
    match = [_fleet_config("sfr-ok", "active", tags)]
    with patch("boto3.client") as ec2_client_factory:
        broken = MagicMock()
        broken.get_paginator.side_effect = resources_cleanup.ClientError(
            {"Error": {"Code": "UnauthorizedOperation", "Message": "denied"}}, "DescribeSpotFleetRequests"
        )
        ok = MagicMock()
        ok.get_paginator.return_value = _paginator_returning(match)
        ec2_client_factory.side_effect = [broken, ok]
        with patch("time.sleep"):
            clean_spot_fleet_requests_aws(tags, regions=["me-south-1", "eu-west-1"])

    ok.cancel_spot_fleet_requests.assert_called_once_with(SpotFleetRequestIds=["sfr-ok"], TerminateInstances=True)


@pytest.mark.parametrize("state, reported", [("running", True), ("terminated", False), ("shutting-down", False)])
def test_clean_instances_aws_prices_only_instances_it_terminates(state, reported):
    """AWS keeps listing terminated instances; their exact cost was sent when SCT ended them."""
    instance = {"InstanceId": "i-1111", "State": {"Name": state}, "Tags": [{"Key": "Name", "Value": "db-1"}]}
    with (
        patch("boto3.client"),
        patch.object(resources_cleanup, "list_instances_aws", Mock(return_value={"eu-north-1": [instance]})),
        patch.object(resources_cleanup, "init_argus_client"),
        patch.object(resources_cleanup, "terminate_resource_in_argus"),
        patch.object(resources_cleanup, "report_costs_from_tags") as report_costs,
    ):
        clean_instances_aws({"TestId": 1111})
    assert report_costs.called is reported


@pytest.mark.parametrize("state, reported", [("RUNNING", True), ("TERMINATED", False), ("TERMINATING", False)])
def test_clean_instances_oci_prices_only_instances_it_terminates(oci_instance, state, reported):
    """OCI keeps listing terminated instances; their exact cost was sent when SCT ended them."""
    with (
        patch.object(resources_cleanup, "list_instances_oci", return_value=[oci_instance(lifecycle_state=state)]),
        patch.object(resources_cleanup, "OciService"),
        patch.object(resources_cleanup, "init_argus_client"),
        patch.object(resources_cleanup, "terminate_resource_in_argus"),
        patch.object(resources_cleanup, "report_costs_from_tags") as report_costs,
    ):
        clean_instances_oci({"TestId": "1111"})
    assert report_costs.called is reported


def test_unattached_cleanup_keeps_the_builder_security_group():
    """Of two unattached security groups, only the non-builder one is deleted."""
    # builders stop after 10 idle minutes, so the group is often attached to nothing
    groups = [
        {"GroupId": "sg-builder", "GroupName": "SCT-builder-sg", "Tags": [{"Key": "Name", "Value": "SCT-builder-sg"}]},
        {"GroupId": "sg-stale", "GroupName": "SCT-2-sg-leftover", "Tags": []},
    ]
    ec2 = MagicMock()
    ec2.get_paginator.side_effect = lambda name: MagicMock(
        paginate=MagicMock(
            return_value=[{"SecurityGroups": groups}]
            if name == "describe_security_groups"
            else [{"NetworkInterfaces": []}]
        )
    )
    with patch("utils.cloud_cleanup.aws.clean_aws.boto3.Session") as session:
        session.return_value.client.return_value = ec2
        clean_unattached_security_groups("eu-west-1")

    ec2.delete_security_group.assert_called_once_with(GroupId="sg-stale")


def test_clean_launch_templates_aws_name_prefix_limits_deletion():
    """Tag matches alone are not enough: a prefix keeps e.g. the SCT runner's template alive."""
    templates = {
        "eu-west-3": [
            {"LaunchTemplateName": f"{EC2_FLEET_LAUNCH_TEMPLATE_PREFIX}1234", "LaunchTemplateId": "lt-fleet"},
            {"LaunchTemplateName": "sct-runner-1.10", "LaunchTemplateId": "lt-runner"},
        ]
    }
    with (
        patch("sdcm.utils.resources_cleanup.list_launch_templates_aws", return_value=templates),
        patch("boto3.client") as ec2_client_factory,
    ):
        clean_launch_templates_aws(
            {"RunByUser": "QA"}, regions=["eu-west-3"], name_prefix=EC2_FLEET_LAUNCH_TEMPLATE_PREFIX
        )

    ec2_client_factory.return_value.delete_launch_template.assert_called_once_with(
        LaunchTemplateName=f"{EC2_FLEET_LAUNCH_TEMPLATE_PREFIX}1234"
    )
