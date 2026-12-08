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

"""The AZ fallback retries in the next AZ after a node of a multi-node batch fails at launch.

`add_nodes` keeps the nodes of the batch that started, and the failed cluster constructor leaves them in no
tester attribute. The fallback cleanup terminates them, so the next attempt does not find them by their tags.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from sdcm.cluster_aws import AWSCluster
from sdcm.provision.aws import utils as aws_utils
from sdcm.provision.aws.capacity_errors import InstanceTerminatedAtLaunchError
from sdcm.tester import ClusterTester
from unit_tests.lib.dot_dict import DotDict

REGION = "us-east-1"
TEST_ID = "test-id-123"


class FakeEC2:
    """Keep the instances that run in the region, and fail the last instance of the first batch."""

    def __init__(self, params):
        self.params = params
        self.running = [SimpleNamespace(id="i-runner", az="a", node_type="sct-runner")]
        self.batches = 0

    def create_instances(self, count, *_, **__):
        """Launch `count` instances in the current AZ. AWS terminates the failing one at once."""
        self.batches += 1
        az = self.params["availability_zone"]
        instances = []
        for idx in range(count):
            instance = MagicMock(id=f"i-{az}{idx}", az=az, node_type="scylla-db")
            instance.fails_at_launch = self.batches == 1 and idx == count - 1
            instances.append(instance)
        self.running.extend(instance for instance in instances if not instance.fails_at_launch)
        return instances

    def get_instances(self, *_, **__):
        """Like `_get_instances`, find every running DB instance of the test, whatever its AZ."""
        return [instance for instance in self.running if instance.node_type == "scylla-db"]

    def create_node(self, instance, *_, **__):
        """Make a stand-in node, or raise the launch error for the failing instance."""
        if instance.fails_at_launch:
            raise InstanceTerminatedAtLaunchError(f"{instance.id}: Server.InternalError")
        return MagicMock(name=f"node-{instance.id}", instance=instance)

    def list_instances_aws(self, tags_dict, region_name, **_):
        """List the running instances of the test in the shape of `list_instances_aws`."""
        assert tags_dict == {"TestId": TEST_ID}
        return {
            region_name: [
                {"InstanceId": instance.id, "Tags": [{"Key": "NodeType", "Value": instance.node_type}]}
                for instance in self.running
            ]
        }

    def terminate_instances(self, InstanceIds):
        """Stop the given instances, as the EC2 `terminate_instances` call does."""
        self.running = [instance for instance in self.running if instance.id not in InstanceIds]


def make_cluster(params, ec2):
    """A stand-in AWS DB cluster that runs the real `_create_or_find_instances` against `ec2`."""
    cluster = MagicMock(spec=AWSCluster)
    cluster.log = MagicMock()
    cluster.params = params
    cluster.racks_count = 1
    cluster.nodes = []
    cluster._node_index = 0
    cluster._ec2_ami_username = "ubuntu"
    cluster.node_prefix = "test-node"
    cluster.logdir = "/tmp/sct-test"
    cluster.test_config.REUSE_CLUSTER = None
    cluster._create_or_find_instances.side_effect = lambda **kwargs: AWSCluster._create_or_find_instances(
        cluster, **kwargs
    )
    cluster._get_instances.side_effect = ec2.get_instances
    cluster._create_instances.side_effect = ec2.create_instances
    cluster._create_node.side_effect = ec2.create_node
    return cluster


@pytest.fixture
def params():
    """The test parameters of a one-region run that starts in AZ `a`."""
    return DotDict(
        {
            "region_name": REGION,
            "region_names": [REGION],
            "availability_zone": "a",
            "simulated_regions": False,
            "simulated_racks": False,
            "ip_ssh_connections": "private",
        }
    )


@pytest.fixture
def ec2(params):
    """A fake EC2 region, wired to the AWS calls of the stray instance cleanup."""
    fake_ec2 = FakeEC2(params)
    client = MagicMock()
    client.terminate_instances.side_effect = fake_ec2.terminate_instances
    with (
        patch("sdcm.provision.aws.utils.list_instances_aws", side_effect=fake_ec2.list_instances_aws),
        patch.dict(aws_utils.ec2_clients, {REGION: client}, clear=False),
    ):
        yield fake_ec2


def test_az_fallback_launches_in_the_next_az_after_a_launch_failure_in_a_batch(params, ec2):
    """The siblings of a node that AWS terminated at launch do not stop the retry in the next AZ."""
    clusters = []

    def provision_db_cluster(*_, **__):
        """Build a new DB cluster for each attempt, as the cluster constructor does."""
        clusters.append(make_cluster(params, ec2))
        AWSCluster.add_nodes(clusters[-1], count=3)

    tester = SimpleNamespace(
        params=params,
        log=MagicMock(),
        db_cluster=None,
        cs_db_cluster=None,
        loaders=None,
        monitors=None,
        credentials=[],
        test_config=SimpleNamespace(REUSE_CLUSTER=None, test_id=lambda: TEST_ID),
        _provision_legacy_aws_clusters=provision_db_cluster,
    )
    tester._cleanup_legacy_partial_aws_clusters = lambda: ClusterTester._cleanup_legacy_partial_aws_clusters(tester)

    region_exhausted, last_error = ClusterTester._provision_legacy_with_az_fallback(
        tester, loader_info={}, db_info={}, monitor_info={}, candidates=[["a"], ["b"]], last_error=None
    )

    assert region_exhausted is False
    assert isinstance(last_error, InstanceTerminatedAtLaunchError)
    assert params["availability_zone"] == "b"
    assert ec2.batches == 2
    assert [node.instance.az for node in clusters[-1].nodes] == ["b", "b", "b"]
    assert [(instance.id, instance.az) for instance in ec2.running] == [
        ("i-runner", "a"),
        ("i-b0", "b"),
        ("i-b1", "b"),
        ("i-b2", "b"),
    ]
