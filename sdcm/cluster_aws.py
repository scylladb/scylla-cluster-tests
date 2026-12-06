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

import json
import logging
import random
import re
import shlex
import time
from collections.abc import Callable
from contextlib import ExitStack
from datetime import datetime
from functools import cached_property
from typing import Dict, Optional, ParamSpec, TypeVar

import boto3
import botocore.exceptions
import tenacity
from mypy_boto3_ec2 import EC2Client
from mypy_boto3_ec2.service_resource import EC2ServiceResource

from sdcm import cluster, ec2_client, sct_abs_path, wait
from sdcm.cluster_cassandra import BaseCassandraCluster, CassandraNodeMixin
from sdcm.ec2_client import CreateSpotFleetError, CreateSpotInstancesError
from sdcm.kernel_panic_checker import AWSKernelPanicChecker
from sdcm.nemesis.utils.node_allocator import mark_new_nodes_as_running_nemesis
from sdcm.provision.aws.az_resolver import AZResolver, is_az_spill_over_enabled
from sdcm.provision.aws.capacity_errors import INSTANCE_LAUNCH_FAILURE_REASON_CODES, InstanceTerminatedAtLaunchError
from sdcm.provision.aws.constants import SPOT_CAPACITY_NOT_AVAILABLE_ERROR
from sdcm.provision.aws.utils import (
    configure_set_preserve_hostname_script,
    count_instance_types_by_id,
    terminate_instances_by_id,
)
from sdcm.provision.common.spot_outcome import record_spot_provision_outcome
from sdcm.provision.common.utils import configure_hosts_set_hostname_script
from sdcm.provision.helpers.cloud_init import wait_cloud_init_completes
from sdcm.provision.network_configuration import (
    NetworkInterface,
    is_ip_ssh_connections_ipv6,
    network_interfaces_count,
    ssh_connection_ip_type,
)
from sdcm.provision.provisioner import ProvisionError
from sdcm.provision.scylla_yaml import SeedProvider
from sdcm.remote import NETWORK_EXCEPTIONS, shell_script_cmd
from sdcm.sct_events import Severity
from sdcm.sct_events.database import DatabaseLogEvent
from sdcm.sct_events.filters import DbEventsFilter
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.sct_provision.aws.cluster import PlacementGroup
from sdcm.utils.aws_ssm_runner import SSMCommandRunner
from sdcm.utils.aws_utils import EC2NetworkConfiguration, ec2_instance_wait_public_ip, tags_as_ec2_tags
from sdcm.utils.common import MINICLOUD_PENDING_INSTANCES_TIMEOUT, PENDING_INSTANCES_TIMEOUT, list_instances_aws
from sdcm.utils.decorators import retrying
from sdcm.utils.minicloud.endpoint import is_minicloud_active
from sdcm.utils.net import to_inet_ntop_format
from sdcm.utils.parallel_object import ParallelObject
from sdcm.utils.vector_store_utils import (
    VectorStoreClusterMixin,
    VectorStoreNodeMixin,
    is_vector_store_source_build,
    resolve_vector_store_source,
)
from sdcm.wait import exponential_retry

LOGGER = logging.getLogger(__name__)

INSTANCE_PROVISION_ON_DEMAND = "on_demand"
INSTANCE_PROVISION_SPOT = "spot"
INSTANCE_PROVISION_SPOT_FLEET = "spot_fleet"
SPOT_CNT_LIMIT = 10
SPOT_TERMINATION_CHECK_OVERHEAD = 15
INSTANCE_TERMINAL_STATES = ("shutting-down", "terminated")
EBS_VOLUME = "attached"
INSTANCE_STORE = "instance_store"
VECTOR_STORE_INSTALL_SCRIPT = "data_dir/install_vector_store_from_source.sh"

SPOT_TERMINATION_CHECK_DELAY = 0

# transient AWS errors that can happen right after instance termination
TRANSIENT_EIP_RELEASE_ERRORS = ("InvalidNetworkInterfaceID.NotFound", "InvalidIPAddress.InUse")
EIP_RELEASE_RETRIES = 8
EIP_RELEASE_BACKOFF_THRESHOLD = 10

MAX_NODE_INIT_WORKERS = 20
NODE_INIT_TIMEOUT = 40 * 60

P = ParamSpec("P")
R = TypeVar("R")


class TransientEipReleaseError(Exception):
    """Releasing an elastic IP failed with an AWS error that is expected to clear on a retry."""

    def __init__(self, client_error: botocore.exceptions.ClientError):
        super().__init__(str(client_error))
        self.client_error = client_error


def _is_request_limit_exceeded(exception: BaseException) -> bool:
    return (
        isinstance(exception, botocore.exceptions.ClientError)
        and exception.response.get("Error", {}).get("Code") == "RequestLimitExceeded"
    )


# The account shares its ec2:RunInstances request budget with other CI jobs. The botocore retries
# stop after about 9s, which is too short for a throttle of that budget. A capacity error fails at once.
@tenacity.retry(
    retry=tenacity.retry_if_exception(_is_request_limit_exceeded),
    stop=tenacity.stop_after_attempt(5),
    wait=tenacity.wait_exponential(multiplier=5),
    before_sleep=tenacity.before_sleep_log(LOGGER, logging.WARNING),
    reraise=True,
)
def _run_instances(ec2_service: EC2ServiceResource, **params):
    return ec2_service.create_instances(**params)


class AWSCluster(cluster.BaseCluster):
    """Cluster of Node objects, started on Amazon EC2."""

    def __init__(  # noqa: PLR0913
        self,
        ec2_ami_id,
        ec2_subnet_id,
        ec2_security_group_ids,
        services,
        credentials,
        cluster_uuid=None,
        ec2_instance_type="c6i.xlarge",
        ec2_ami_username="root",
        ec2_user_data="",
        ec2_block_device_mappings=None,
        cluster_prefix="cluster",
        node_prefix="node",
        n_nodes=10,
        params=None,
        node_type=None,
        extra_network_interface=False,
        add_nodes=True,
    ):
        region_names = params.region_names
        if len(credentials) > 1 or len(region_names) > 1:
            assert len(credentials) == len(region_names)
        self._ec2_ami_id = ec2_ami_id
        self._ec2_subnet_id = ec2_subnet_id
        self._ec2_security_group_ids = ec2_security_group_ids
        self._ec2_services = services
        self._credentials = credentials
        self._reuse_credentials = None
        self._ec2_instance_type = ec2_instance_type
        self._ec2_ami_username = ec2_ami_username
        if ec2_block_device_mappings is None:
            ec2_block_device_mappings = []
        self._ec2_block_device_mappings = ec2_block_device_mappings
        self._ec2_user_data = ec2_user_data
        self.region_names = region_names
        self.params = params
        self.placement_group_name = PlacementGroup(
            params=params, common_tags=self.test_config.common_tags(), test_id=self.test_config.test_id()
        ).placement_group_name

        super().__init__(
            cluster_uuid=cluster_uuid,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            region_names=self.region_names,
            node_type=node_type,
            extra_network_interface=extra_network_interface,
            add_nodes=add_nodes,
        )

    def __str__(self):
        return "Cluster %s (AMI: %s)" % (self.name, self._ec2_ami_id)

    @property
    def instance_profile_name(self) -> str | None:
        if self.node_type == "scylla-db":
            return self.params.get("aws_instance_profile_name_db")
        if self.node_type == "loader":
            return self.params.get("aws_instance_profile_name_loader")
        return None

    def _create_on_demand_instances(
        self, count, interfaces, ec2_user_data, dc_idx=0, instance_type=None, is_zero_node=False, ami_id=None
    ):
        ami_id = ami_id or self._ec2_ami_id[dc_idx]
        self.log.debug(f"Creating {count} on-demand instances using AMI id '{ami_id}'... ")
        params = dict(
            ImageId=ami_id,
            UserData=ec2_user_data,
            MinCount=count,
            MaxCount=count,
            KeyName=self._credentials[dc_idx].key_pair_name,
            BlockDeviceMappings=self._ec2_block_device_mappings,
            NetworkInterfaces=interfaces,
            InstanceType=instance_type or self._ec2_instance_type,
            TagSpecifications=[{"ResourceType": "instance", "Tags": tags_as_ec2_tags(self.tags)}],
        )
        instance_profile = self.instance_profile_name
        if instance_profile:
            params["IamInstanceProfile"] = {"Name": instance_profile}
        ec2 = ec2_client.EC2ClientWrapper(region_name=self.region_names[dc_idx])
        subnet_info = ec2.get_subnet_info(interfaces[0]["SubnetId"])
        region_name_with_az = subnet_info["AvailabilityZone"]
        ec2.add_placement_group_name_param(params, self.placement_group_name)
        if self.params.get("use_capacity_reservation"):
            ec2.add_capacity_reservation_param(params, region_name_with_az[-1])
        if self.params.get("use_dedicated_host"):
            ec2.add_host_id_param(params, region_name_with_az[-1])
        LOGGER.debug("Sending an On-Demand request with params: %s", params)
        LOGGER.debug(
            "Using EC2 service with DC-index: %s, (associated with region: %s)", dc_idx, self.region_names[dc_idx]
        )
        LOGGER.debug("Using Availability Zone of: %s", region_name_with_az)

        instances = _run_instances(self._ec2_services[dc_idx], **params)

        ec2.add_tags(instances, {"Name": "on_demand"})
        if is_zero_node:
            ec2.add_tags(instances, {"ZeroTokenNode": "True"})

        self.log.debug("Created instances: %s." % instances)
        return instances

    def _spot_request_params(self, count, interfaces, region_az, ec2_user_data, dc_idx, instance_type, ami_id) -> dict:
        return dict(
            instance_type=instance_type or self._ec2_instance_type,
            image_id=ami_id or self._ec2_ami_id[dc_idx],
            region_name=region_az,
            network_if=interfaces,
            key_pair=self._credentials[dc_idx].key_pair_name,
            user_data=ec2_user_data,
            count=count,
            block_device_mappings=self._ec2_block_device_mappings,
            aws_instance_profile=self.instance_profile_name,
            placement_group_name=self.placement_group_name,
            tag_specifications=[{"Tags": tags_as_ec2_tags(self.tags)}],
        )

    def _create_spot_instances(
        self, count, interfaces, ec2_user_data="", dc_idx=0, instance_type=None, is_zero_node=False, ami_id=None
    ):
        ec2 = ec2_client.EC2ClientWrapper(region_name=self.region_names[dc_idx])
        subnet_info = ec2.get_subnet_info(interfaces[0]["SubnetId"])
        spot_params = self._spot_request_params(
            count, interfaces, subnet_info["AvailabilityZone"], ec2_user_data, dc_idx, instance_type, ami_id
        )
        limit = SPOT_CNT_LIMIT
        request_cnt = 1
        tail_cnt = 0
        if count > limit:
            request_cnt = count // limit
            spot_params["count"] = limit
            tail_cnt = count % limit
            if tail_cnt:
                request_cnt += 1
        instances = []
        for i in range(request_cnt):
            if tail_cnt and i == request_cnt - 1:
                spot_params["count"] = tail_cnt

            instances.extend(ec2.create_spot_instances(**spot_params))

        if is_zero_node:
            ec2.add_tags(instances, {"ZeroTokenNode": "True"})

        return instances

    def _create_spot_fleet_instances(
        self, count, interfaces, ec2_user_data="", dc_idx=0, instance_type=None, is_zero_node=False, ami_id=None
    ) -> list[tuple[str, list]]:
        """Launch `count` spot nodes through EC2 Fleet, moving what this AZ can't take into the next one.

        DB nodes added mid-test (cluster growth, nemesis) get the same instance type alternatives as the initial
        cluster. Token-owning DB nodes spill into the region's other AZs when `is_az_spill_over_enabled()`, as on
        the upfront path; everything else needs the whole count in this AZ.

        Returns:
            (AZ name, instances) for every AZ that launched nodes, this one first.

        Raises:
            CreateSpotFleetError: If no AZ can take the rest; everything this call launched is terminated first.
        """
        ec2 = ec2_client.EC2ClientWrapper(region_name=self.region_names[dc_idx])
        instance_type = instance_type or self._ec2_instance_type
        alternatives = self._fleet_alternative_instance_types(instance_type, is_zero_node)
        spill_over = not is_zero_node and self.node_type == "scylla-db" and is_az_spill_over_enabled(self.params)
        launched = []
        missing = count
        try:
            placements = self._fleet_placements(ec2, dc_idx, interfaces, instance_type, spill_over)
            for index, (region_az, az_interfaces) in enumerate(placements):
                if index:
                    self.log.warning(
                        "No spot capacity left for %d of %d nodes; launching them in %s", missing, count, region_az
                    )
                instances = ec2.create_spot_fleet(
                    **self._spot_request_params(
                        missing, az_interfaces, region_az, ec2_user_data, dc_idx, instance_type, ami_id
                    ),
                    alternative_instance_types=alternatives,
                    allow_partial=spill_over,
                )
                if instances:
                    if is_zero_node:
                        ec2.add_tags(instances, {"ZeroTokenNode": "True"})
                    launched.append((region_az, instances))
                missing -= len(instances)
                if missing <= 0:
                    return launched
            raise CreateSpotFleetError(
                error_response={
                    "Error": {
                        "Code": SPOT_CAPACITY_NOT_AVAILABLE_ERROR,
                        "Message": f"No availability zone of {self.region_names[dc_idx]} has spot capacity left for "
                        f"{missing} of {count} nodes",
                    }
                },
                operation_name="create_spot_fleet",
            )
        except Exception:
            if instance_ids := [instance.instance_id for _, instances in launched for instance in instances]:
                terminate_instances_by_id(region_name=self.region_names[dc_idx], instance_ids=instance_ids)
            raise

    def _fleet_placements(self, ec2, dc_idx, interfaces, instance_type, spill_over):
        """Yield (AZ name, network interfaces) to launch in, in order.

        First the interfaces' own AZ, then, with `spill_over`, the region's other AZs offering `instance_type`, with
        their SCT subnets - looked up only once the first runs out.
        """
        region = self.region_names[dc_idx]
        region_az = ec2.get_subnet_info(interfaces[0]["SubnetId"])["AvailabilityZone"]
        yield region_az, interfaces
        if not spill_over:
            return
        for letter in AZResolver(self.params).spill_over_az_letters(region, instance_type):
            if f"{region}{letter}" == region_az:
                continue
            subnet_ids = EC2NetworkConfiguration(regions=[region], availability_zones=[letter], params=self.params)
            az_subnets = subnet_ids.subnets[0][0]
            yield (
                f"{region}{letter}",
                [interface | {"SubnetId": az_subnets[interface["DeviceIndex"]]} for interface in interfaces],
            )

    def _fleet_alternative_instance_types(self, instance_type, is_zero_node=False) -> list[str]:
        """Instance types EC2 Fleet may use instead of the requested one: token-owning `instance_type_db` nodes.

        Zero-token nodes keep a single type even when it is `instance_type_db`, as on the upfront path. Platform
        migration targets ask for their own type explicitly, and loaders and monitors have no alternatives option.
        """
        if is_zero_node or self.node_type != "scylla-db" or instance_type != self.params.get("instance_type_db"):
            return []
        return list(self.params.get("aws_fleet_db_alternative_types") or [])

    def _fleet_instance_type_counts(
        self, instances, dc_idx, instance_type=None, is_zero_node=False
    ) -> list[tuple[str, int]]:
        """(instance type, count) for each type an EC2 Fleet launch actually used.

        Asks AWS only when alternatives were offered - otherwise every instance is the requested type - and
        falls back to the requested type if the lookup fails, since this only feeds reporting.
        """
        requested_type = instance_type or self._ec2_instance_type
        if self._fleet_alternative_instance_types(requested_type, is_zero_node):
            if counts := count_instance_types_by_id(
                self.region_names[dc_idx], [instance.instance_id for instance in instances]
            ):
                return list(counts.items())
        return [(requested_type, len(instances))]

    def _create_instances(
        self, count, ec2_user_data="", dc_idx=0, az_idx=0, instance_type=None, is_zero_node=False, ami_id=None
    ):
        if not count:  # EC2 API fails if we request zero instances.
            return []

        if not ec2_user_data:
            ec2_user_data = self._ec2_user_data
        self.log.debug("Passing user_data '%s' to create_instances", ec2_user_data)
        interfaces_amount = network_interfaces_count(self.params)
        interfaces = []
        for i in range(interfaces_amount):
            LOGGER.debug(
                "SubnetId: %s, dc_idx: %s, az index: %s, interface index: %s", self._ec2_subnet_id, dc_idx, az_idx, i
            )
            interfaces.append(
                {
                    "DeviceIndex": i,
                    "SubnetId": self._ec2_subnet_id[dc_idx][az_idx][i],
                    "Groups": self._ec2_security_group_ids[dc_idx],
                }
            )
        self.log.debug("interfaces: '%s' - to create_instances", interfaces)

        # Can only be associated with a single network interface only with the device index of 0:
        # https://docs.aws.amazon.com/sdkfornet1/latest/apidocs/html/P_Amazon_EC2_Model_InstanceNetworkInterfaceSpecification_
        # AssociatePublicIpAddress.htm
        if interfaces_amount == 1:
            interfaces[0].update({"AssociatePublicIpAddress": True})

        self.log.info(f"Create {self.instance_provision} instance(s)")
        if self.instance_provision == "mixed":
            instances = self._create_mixed_instances(
                count,
                interfaces,
                ec2_user_data,
                dc_idx,
                instance_type=instance_type,
                is_zero_node=is_zero_node,
                ami_id=ami_id,
            )
        elif self.instance_provision == INSTANCE_PROVISION_ON_DEMAND:
            instances = self._create_on_demand_instances(
                count,
                interfaces,
                ec2_user_data,
                dc_idx,
                instance_type=instance_type,
                is_zero_node=is_zero_node,
                ami_id=ami_id,
            )
            # no fallback ladder on this branch, so requested == realized
            self._publish_provision_outcome(
                requested=INSTANCE_PROVISION_ON_DEMAND,
                realized=INSTANCE_PROVISION_ON_DEMAND,
                dc_idx=dc_idx,
                az_idx=az_idx,
                instance_type=instance_type,
                count=count,
            )
        elif self.instance_provision == INSTANCE_PROVISION_SPOT_FLEET:
            # spot or nothing, whatever the count: no ladder, so a failure raises out of here rather than
            # downgrading to on-demand.
            try:
                placements = self._create_spot_fleet_instances(
                    count,
                    interfaces,
                    ec2_user_data,
                    dc_idx,
                    instance_type=instance_type,
                    is_zero_node=is_zero_node,
                    ami_id=ami_id,
                )
            except Exception:
                self._publish_provision_outcome(
                    requested=INSTANCE_PROVISION_SPOT_FLEET,
                    realized=None,
                    dc_idx=dc_idx,
                    az_idx=az_idx,
                    instance_type=instance_type,
                    count=count,
                )
                raise
            instances = []
            # One record per AZ the nodes landed in and per type EC2 Fleet actually launched.
            for region_az, az_instances in placements:
                instances.extend(az_instances)
                for realized_type, realized_count in self._fleet_instance_type_counts(
                    az_instances, dc_idx, instance_type, is_zero_node
                ):
                    self._publish_provision_outcome(
                        requested=INSTANCE_PROVISION_SPOT_FLEET,
                        realized=INSTANCE_PROVISION_SPOT_FLEET,
                        dc_idx=dc_idx,
                        az_idx=az_idx,
                        instance_type=realized_type,
                        count=realized_count,
                        availability_zone=region_az.removeprefix(self.region_names[dc_idx]),
                    )
        else:
            instances = self.fallback_provision_type(
                count,
                interfaces,
                ec2_user_data,
                dc_idx,
                instance_type=instance_type,
                is_zero_node=is_zero_node,
                ami_id=ami_id,
                az_idx=az_idx,
            )

        return instances

    def _publish_provision_outcome(
        self, requested, realized, dc_idx=0, az_idx=0, instance_type=None, count=0, availability_zone=None
    ) -> None:
        """Record requested vs realized provision type for the legacy (in-test) provisioning path.

        `ProvisionPlan` covers the upfront `provision-resources` path; this covers everything that does not go
        through it - mid-test `add_nodes` (nemesis grow/shrink) and whole families such as artifact tests that
        provision via `tester.get_cluster_aws()`. Without it a spot->on-demand downgrade there stays silent.

        Unlike the upfront path this runs inside the tester, where the events device is already up, so the
        shared recorder publishes straight through the normal pipeline - no Argus handoff needed.

        Never raises: this sits on the hot path for every legacy provision and every add_nodes, and a
        reporting failure must not break node creation. `availability_zone` is the AZ letter the nodes landed in,
        when they spilled out of the configured one at `az_idx`.
        """
        azs = [az.strip() for az in (self.params.get("availability_zone") or "").split(",") if az.strip()]
        region = self.region_names[dc_idx] if dc_idx < len(self.region_names) else ""
        record_spot_provision_outcome(
            requested=requested,
            realized=realized,
            region=region,
            availability_zone=availability_zone or (azs[az_idx] if az_idx < len(azs) else ""),
            instance_type=instance_type or self._ec2_instance_type,
            count=count,
        )

    def fallback_provision_type(
        self,
        count,
        interfaces,
        ec2_user_data,
        dc_idx,
        instance_type=None,
        is_zero_node=False,
        ami_id=None,
        az_idx=0,
    ):
        instances = None

        if self.instance_provision.lower() == "spot":
            instances_provision_fallbacks = [INSTANCE_PROVISION_SPOT]
        else:
            instances_provision_fallbacks = [self.instance_provision]

        if self.params.get("instance_provision_fallback_on_demand"):
            instances_provision_fallbacks.append(INSTANCE_PROVISION_ON_DEMAND)

        # first entry is what the test asked for; anything later is a downgrade
        requested = instances_provision_fallbacks[0]
        self.log.debug(f"Instances provision fallbacks : {instances_provision_fallbacks}")

        for instances_provision_type in instances_provision_fallbacks:
            try:
                self.log.info(f"Create {instances_provision_type} instance(s)")
                if instances_provision_type == INSTANCE_PROVISION_ON_DEMAND:
                    instances = self._create_on_demand_instances(
                        count,
                        interfaces,
                        ec2_user_data,
                        dc_idx,
                        instance_type=instance_type,
                        is_zero_node=is_zero_node,
                        ami_id=ami_id,
                    )
                else:
                    instances = self._create_spot_instances(
                        count,
                        interfaces,
                        ec2_user_data,
                        dc_idx,
                        instance_type=instance_type,
                        is_zero_node=is_zero_node,
                        ami_id=ami_id,
                    )
                self._publish_provision_outcome(
                    requested=requested,
                    realized=instances_provision_type,
                    dc_idx=dc_idx,
                    az_idx=az_idx,
                    instance_type=instance_type,
                    count=count,
                )
                break
            except (CreateSpotInstancesError, botocore.exceptions.ClientError) as cl_ex:
                is_last = instances_provision_type == instances_provision_fallbacks[-1]
                if is_last or not self.check_spot_error(str(cl_ex), instances_provision_type):
                    self._publish_provision_outcome(
                        requested=requested,
                        realized=None,
                        dc_idx=dc_idx,
                        az_idx=az_idx,
                        instance_type=instance_type,
                        count=count,
                    )
                    raise

        return instances

    def check_spot_error(self, cl_ex, instance_provision):
        if (
            ec2_client.MAX_SPOT_EXCEEDED_ERROR in cl_ex
            or ec2_client.FLEET_LIMIT_EXCEEDED_ERROR in cl_ex
            or ec2_client.SPOT_CAPACITY_NOT_AVAILABLE_ERROR in cl_ex
            or ec2_client.SPOT_PRICE_TOO_LOW in cl_ex
            or ec2_client.SPOT_STATUS_UNEXPECTED_ERROR in cl_ex
        ):
            self.log.error(f"Cannot create {instance_provision} instance(s): {cl_ex}")
            return True
        return False

    def _create_mixed_instances(
        self, count, interfaces, ec2_user_data, dc_idx, instance_type=None, is_zero_node=False, ami_id=None
    ):
        instances = []
        max_num_on_demand = 2
        if isinstance(self, (ScyllaAWSCluster, CassandraAWSCluster)):
            if count > 2:
                count_on_demand = max_num_on_demand
            elif count == 2:
                count_on_demand = 1
            else:
                count_on_demand = 0

            if self.nodes:
                num_of_on_demand = len([node for node in self.nodes if not node.is_spot])
                if num_of_on_demand < max_num_on_demand:
                    count_on_demand = max_num_on_demand - num_of_on_demand
                else:
                    count_on_demand = 0

            count_spot = count - count_on_demand

            if count_spot > 0:
                self.instance_provision = INSTANCE_PROVISION_SPOT
                instances.extend(
                    self._create_spot_instances(
                        count_spot,
                        interfaces,
                        ec2_user_data,
                        dc_idx,
                        instance_type=instance_type,
                        is_zero_node=is_zero_node,
                        ami_id=ami_id,
                    )
                )
            if count_on_demand > 0:
                self.instance_provision = INSTANCE_PROVISION_SPOT
                instances.extend(
                    self._create_on_demand_instances(
                        count_on_demand,
                        interfaces,
                        ec2_user_data,
                        dc_idx,
                        instance_type=instance_type,
                        is_zero_node=is_zero_node,
                        ami_id=ami_id,
                    )
                )
            self.instance_provision = "mixed"
        elif isinstance(self, LoaderSetAWS):
            self.instance_provision = INSTANCE_PROVISION_SPOT
            instances = self._create_spot_instances(
                count, interfaces, ec2_user_data, dc_idx, instance_type=instance_type
            )
        elif isinstance(self, MonitorSetAWS):
            self.instance_provision = INSTANCE_PROVISION_ON_DEMAND
            instances.extend(
                self._create_on_demand_instances(count, interfaces, ec2_user_data, dc_idx, instance_type=instance_type)
            )
        else:
            raise Exception("Unsuported type of cluster type %s" % self)
        return instances

    def _get_instances(self, dc_idx, az_idx=None):
        test_id = self.test_config.test_id()
        if not test_id:
            raise ValueError("test_id should be configured for using reuse_cluster")
        ec2 = ec2_client.EC2ClientWrapper(region_name=self.region_names[dc_idx])
        region_name = self.region_names[dc_idx]
        results = list_instances_aws(
            tags_dict={"TestId": test_id, "NodeType": self.node_type},
            running=True,
            region_name=region_name,
            group_as_region=True,
            verbose=True,
            pending_timeout=(
                MINICLOUD_PENDING_INSTANCES_TIMEOUT if is_minicloud_active(self.params) else PENDING_INSTANCES_TIMEOUT
            ),
        )
        instances = results[region_name]

        # With logical racks a node's rack doesn't depend on its AZ, and spot_fleet DB nodes may have spilled out of
        # the configured AZ (`is_az_spill_over_enabled`), so every AZ's instances belong to the requested rack.
        if az_idx is not None and instances and not self.params.get("simulated_racks"):
            # bucket by actual AZ letter so instances can be found even if provisioning
            # moved them away from params["availability_zone"] (AZ fallback flow)
            by_az = {}
            for instance in instances:
                by_az.setdefault(instance["Placement"]["AvailabilityZone"][-1], []).append(instance)

            configured_letters = [
                letter.strip() for letter in (self.params.get("availability_zone") or "").split(",") if letter.strip()
            ]
            ordered_letters = configured_letters + sorted(
                letter for letter in by_az if letter not in configured_letters
            )
            ordered_letters = [letter for letter in ordered_letters if letter in by_az]
            instances = by_az[ordered_letters[az_idx]] if az_idx < len(ordered_letters) else []

        def sort_by_index(item):
            for tag in item["Tags"]:
                if tag["Key"] == "NodeIndex":
                    return tag["Value"]
            return "0"

        instances = sorted(instances, key=sort_by_index)
        return [ec2.get_instance(instance["InstanceId"]) for instance in instances]

    @staticmethod
    def update_bootstrap(ec2_user_data, enable_auto_bootstrap):
        """Update --bootstrap argument inside ec2_user_data string."""
        if isinstance(ec2_user_data, dict):
            ec2_user_data["scylla_yaml"]["auto_bootstrap"] = enable_auto_bootstrap
            return ec2_user_data

        if enable_auto_bootstrap:
            if "--bootstrap " in ec2_user_data:
                ec2_user_data.replace("--bootstrap false", "--bootstrap true")
            else:
                ec2_user_data += " --bootstrap true "
        else:  # noqa: PLR5501
            if "--bootstrap " in ec2_user_data:
                ec2_user_data.replace("--bootstrap true", "--bootstrap false")
            else:
                ec2_user_data += " --bootstrap false "
        return ec2_user_data

    def _create_or_find_instances(
        self, count, ec2_user_data, dc_idx, az_idx=0, instance_type=None, is_zero_node=False, ami_id=None
    ):
        is_rack_simulated = self.params.get("simulated_racks")
        # find if nodes in given az already exist
        # skip node.rack comparison if racks are simulated to prevent issue when rack was removed
        nodes = [node for node in self.nodes if node.dc_idx == dc_idx and (node.rack == az_idx or is_rack_simulated)]
        if nodes:
            return self._create_instances(
                count,
                ec2_user_data,
                dc_idx,
                az_idx,
                instance_type=instance_type,
                is_zero_node=is_zero_node,
                ami_id=ami_id,
            )
        if self.test_config.REUSE_CLUSTER:
            instances = self._get_instances(dc_idx, az_idx)
            assert len(instances) == count, f"Found {len(instances)} instances, while expect {count}"
            self.log.info("Found instances to be reused from test [%s] = %s", self.test_config.REUSE_CLUSTER, instances)
            return instances
        if instances := self._get_instances(dc_idx, az_idx):
            if len(instances) < count:
                raise ProvisionError(
                    f"Found only {len(instances)} pre-provisioned instance(s) but {count} were requested "
                    f"for dc_idx={dc_idx}, az_idx={az_idx}. The pre-provisioning step may have partially failed."
                )
            self.log.info("Found provisioned instances = %s", instances)
            return instances
        self.log.info("Found no provisioned instances. Provision them.")
        return self._create_instances(
            count, ec2_user_data, dc_idx, az_idx, instance_type=instance_type, is_zero_node=is_zero_node, ami_id=ami_id
        )

    @mark_new_nodes_as_running_nemesis
    def add_nodes(
        self,
        count,
        ec2_user_data="",
        dc_idx=0,
        rack=0,
        enable_auto_bootstrap=False,
        instance_type=None,
        is_zero_node=False,
        image_id=None,
        after_config=None,
    ):
        if not count:
            return []
        ec2_user_data = self.prepare_user_data(enable_auto_bootstrap=enable_auto_bootstrap)
        # NOTE: if simulated regions/dcs then create all instances in the same region
        instance_dc = 0 if self.params.get("simulated_regions") else dc_idx
        # if simulated_racks, create all instances in the same az
        instance_az = 0 if self.params.get("simulated_racks") else rack
        instances = []
        if instance_az is None:
            # define how many nodes should be created on each rack, e.g. for 3 nodes and 2 racks it will be [2, 1]
            base = count // self.racks_count
            extra = count % self.racks_count
            rack_distribution = [base + 1 if i < extra else base for i in range(self.racks_count)]
        else:
            # otherwise create all nodes on the specified rack
            rack_distribution = [count if i == instance_az else 0 for i in range(self.racks_count)]
        self.log.info("rack distribution: %s", rack_distribution)
        for rack_idx, rack_count in enumerate(rack_distribution):
            if rack_count == 0:
                continue  # when provisioning fewer nodes than racks
            instances.extend(
                self._create_or_find_instances(
                    count=rack_count,
                    ec2_user_data=ec2_user_data,
                    dc_idx=instance_dc,
                    az_idx=rack_idx,
                    instance_type=instance_type,
                    is_zero_node=is_zero_node,
                    ami_id=image_id,
                )
            )
        # node_index and rack follow the instance order, whichever node finishes its init first.
        node_specs = []
        for node_index, instance in enumerate(instances):
            self._node_index += 1
            # in case rack is not specified, spread nodes to different racks
            node_rack = node_index % self.racks_count if rack is None else rack
            node_specs.append((instance, self._node_index, node_rack))

        def _create_and_init_node(node_spec):
            instance, node_index, node_rack = node_spec
            node = self._create_node(
                instance,
                self._ec2_ami_username,
                self.node_prefix,
                node_index,
                self.logdir,
                dc_idx=dc_idx,
                rack=node_rack,
                after_config=after_config,
            )
            node.enable_auto_bootstrap = enable_auto_bootstrap
            if ssh_connection_ip_type(self.params) == "ipv6" and not node.distro.is_ubuntu:
                node.config_ipv6_as_persistent()
            return node

        # _create_node runs node.init(), which waits on EC2, SSH and cloud-init. The nodes that
        # initialized go into self.nodes, in instance order, so teardown terminates them.
        results = ParallelObject(
            objects=node_specs,
            timeout=NODE_INIT_TIMEOUT,
            num_workers=min(len(node_specs), MAX_NODE_INIT_WORKERS),
        ).run(_create_and_init_node, ignore_exceptions=True)
        new_nodes = [result.result for result in results if result.exc is None]
        self.nodes.extend(new_nodes)

        if failed := [result for result in results if result.exc is not None]:
            self.log.error("Failed to initialize %s out of %s node(s)", len(failed), len(node_specs))
            # These instances are not in self.nodes, so teardown would not terminate them. After a
            # timeout some may still be initializing, and the queued ones never started.
            for result in failed:
                instance = result.obj[0]
                try:
                    instance.terminate()
                except botocore.exceptions.ClientError as error:
                    self.log.error("Failed to terminate instance %s: %s", instance.id, error)
            raise failed[0].exc

        self.write_node_public_ip_file()
        self.write_node_private_ip_file()
        # Not `self.nodes[-count:]`: another thread (a nemesis, the cluster growth) can add nodes at the same time,
        # and the tail of the list would then hold its nodes.
        return new_nodes

    def _create_node(
        self, instance, ami_username, node_prefix, node_index, base_logdir, dc_idx, rack, after_config=None
    ):
        ec2_service = self._ec2_services[0 if self.params.get("simulated_regions") else dc_idx]
        credentials = self._credentials[0 if self.params.get("simulated_regions") else dc_idx]
        node = AWSNode(
            ec2_instance=instance,
            ec2_service=ec2_service,
            credentials=credentials,
            parent_cluster=self,
            ami_username=ami_username,
            node_prefix=node_prefix,
            node_index=node_index,
            base_logdir=base_logdir,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )
        node.init()
        return node


class AWSNode(cluster.BaseNode):
    """Wraps EC2.Instance, so that we can also control the instance through SSH."""

    METADATA_BASE_URL = "http://169.254.169.254/latest/meta-data/"
    TOKEN_URL = "http://169.254.169.254/latest/api/token"
    log = LOGGER

    def __init__(
        self,
        ec2_instance,
        ec2_service,
        credentials,
        parent_cluster,
        node_prefix="node",
        node_index=1,
        ami_username="root",
        base_logdir=None,
        dc_idx=0,
        rack=0,
        after_config=None,
    ):
        self.node_index = node_index
        self._instance = ec2_instance
        self._instance_type = ec2_instance.instance_type
        self._ec2_service: EC2ServiceResource = ec2_service
        self.eip_allocation_id = None
        self._aws_metadata_token = {"token": "", "expires": 0}
        ssh_login_info = {"hostname": None, "user": ami_username, "key_file": credentials.key_file}
        super().__init__(
            name=f"{node_prefix}-{self.node_index}",
            parent_cluster=parent_cluster,
            ssh_login_info=ssh_login_info,
            base_logdir=base_logdir,
            node_prefix=node_prefix,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )

    @property
    def network_interfaces(self):
        interfaces_tmp = []
        device_indexes = []
        devices = {}
        if self.remoter:
            devices = self.network_configuration
            self.log.debug("Node %s devices: %s", self.name, devices)

        for interface in self._instance.network_interfaces:
            private_ip_addresses = [
                to_inet_ntop_format(private_address["PrivateIpAddress"])
                for private_address in interface.private_ip_addresses
            ]
            ipv6_addresses = [
                to_inet_ntop_format(ipv6_address["Ipv6Address"]) for ipv6_address in interface.ipv6_addresses
            ]
            device_indexes.append(interface.attachment["DeviceIndex"])
            ipv4_public_address = (
                to_inet_ntop_format(interface.association_attribute["PublicIp"])
                if interface.association_attribute
                else None
            )
            dns_public_name = (
                interface.association_attribute["PublicDnsName"] if interface.association_attribute else None
            )
            interfaces_tmp.append(
                NetworkInterface(
                    ipv4_public_address=ipv4_public_address,
                    ipv6_public_addresses=ipv6_addresses,
                    ipv4_private_addresses=private_ip_addresses,
                    ipv6_private_address="",
                    dns_private_name=interface.private_dns_name,
                    dns_public_name=dns_public_name,
                    device_index=interface.attachment["DeviceIndex"],
                    device_name=devices[interface.mac_address] if devices else "",
                    mac_address=interface.mac_address,
                    use_dns_names=self.use_dns_names,
                )
            )
        # Order interfaces by device_index (set primary interface first)
        interfaces = sorted(interfaces_tmp, key=lambda d: d.device_index)
        self.log.debug("Sorted interfaces: %s", interfaces)
        return interfaces

    @cluster.terminate_on_failure
    def init(self):
        LOGGER.debug(f"Waiting until instance {self._instance} starts running...")
        self._instance_wait_safe(self._instance.wait_until_running)

        if not self.test_config.REUSE_CLUSTER:
            resources_to_tag = [
                self._instance.id,
            ]
            if len(self._instance.network_interfaces) == 2:
                # first we need to configure the both networks so we'll have public ip
                self.allocate_and_attach_elastic_ip(self.parent_cluster, self.dc_idx)
                resources_to_tag.append(self.eip_allocation_id)
            self._ec2_service.create_tags(Resources=resources_to_tag, Tags=tags_as_ec2_tags(self.tags))

        self._wait_public_ip()
        self.scylla_network_configuration = self._build_scylla_network_configuration()
        super().init()
        # Refresh network interfaces info after node remoter init
        self.refresh_network_interfaces_info()
        for tag in self._instance.tags:
            if tag["Key"] == "ZeroTokenNode" and tag["Value"] == "True":
                self._is_zero_token_node = True

    def _create_kernel_panic_checker(self):
        return AWSKernelPanicChecker(
            node_name=self.name,
            instance_id=self._instance.id,
            region=self._ec2_service.meta.client.meta.region_name,
            host=self.external_address,
            logdir=self.logdir,
        )

    @cached_property
    def aws_ssm_runner(self) -> SSMCommandRunner:
        """Run commands through the SSM agent, for log collection when SSH is down."""
        return SSMCommandRunner(
            region_name=self._ec2_service.meta.client.meta.region_name, instance_id=self._instance.id
        )

    def wait_for_cloud_init(self):
        self.remoter.is_up(timeout=300)
        if self.remoter.sudo("bash -c 'command -v cloud-init'", ignore_status=True).ok:
            wait_cloud_init_completes(self.remoter, self)

    @property
    def short_hostname(self):
        """Don't need to get hostname from the system since we already know what it should be"""
        return self.name

    @cached_property
    def tags(self) -> Dict[str, str]:
        return {
            **super().tags,
            "NodeIndex": str(self.node_index),
        }

    def _set_keep_alive(self):
        self._ec2_service.create_tags(Resources=[self._instance.id], Tags=[{"Key": "keep", "Value": "alive"}])
        return super()._set_keep_alive()

    def _set_keep_duration(self, duration_in_hours: int) -> None:
        self._ec2_service.create_tags(
            Resources=[self._instance.id], Tags=[{"Key": "keep", "Value": str(duration_in_hours)}]
        )

    def _add_tags(self, tags: Dict[str, str]) -> None:
        self._ec2_service.create_tags(Resources=[self._instance.id], Tags=tags_as_ec2_tags(tags))

    @property
    def vm_region(self):
        return self._ec2_service.meta.client.meta.region_name

    def _set_hostname(self) -> bool:
        return self.remoter.sudo(f"hostnamectl set-hostname --static {self.name}").ok

    @retrying(n=3, sleep_time=5, allowed_exceptions=NETWORK_EXCEPTIONS, message="Retrying set_hostname")
    def set_hostname(self):
        self.log.debug("Changing hostname to %s", self.name)
        # Using https://aws.amazon.com/premiumsupport/knowledge-center/linux-static-hostname-rhel7-centos7/
        # FIXME: workaround to avoid host rename generating errors on other commands
        if self.distro.is_debian:
            return
        if wait.wait_for(func=self._set_hostname, step=10, text="Retrying set hostname on the node", timeout=300):
            self.log.debug("Hostname has been changed successfully. Apply")
            script = configure_hosts_set_hostname_script(self.name) + configure_set_preserve_hostname_script()
            self.remoter.sudo(f"bash -cxe '{script}'")
        else:
            self.log.warning("Hostname has not been changed. Continue with old name")
        self.log.debug("Continue node %s set up", self.name)

    @property
    def is_spot(self):
        return bool(self._instance.instance_lifecycle and "spot" in self._instance.instance_lifecycle.lower())

    def query_aws_metadata(self, path: str) -> str:
        return self.query_metadata(
            url=f"{self.METADATA_BASE_URL}{path}",
            token_url=self.TOKEN_URL,
            token_ttl_header="X-aws-ec2-metadata-token-ttl-seconds",
            token_header="X-aws-ec2-metadata-token",
        )

    def check_spot_termination(self):
        try:
            self.wait_ssh_up(verbose=False)
            status = self.query_aws_metadata("spot/instance-action")

            if "404 - Not Found" in status:
                return SPOT_TERMINATION_CHECK_DELAY

            if status.strip():
                self.log.warning("Got spot termination notification from AWS %s", status)
                terminate_action = json.loads(status)
                terminate_action_timestamp = time.mktime(
                    datetime.strptime(terminate_action["time"], "%Y-%m-%dT%H:%M:%SZ").timetuple()
                )
                next_check_delay = terminate_action["time-left"] = terminate_action_timestamp - time.time()
                self.report_spot_termination(terminate_action)

                return max(next_check_delay - SPOT_TERMINATION_CHECK_OVERHEAD, 0)

        except Exception as details:  # noqa: BLE001
            self.log.warning("Error during getting spot termination notification %s", details)

        return SPOT_TERMINATION_CHECK_DELAY

    @property
    def is_data_device_lost_after_reboot(self) -> bool:
        if self.parent_cluster.params.get("data_volume_disk_num") > 0:
            return False
        result = self._ec2_service.meta.client.describe_instance_types(InstanceTypes=[self._instance.instance_type])
        if instance_types := result.get("InstanceTypes"):
            return instance_types[0].get("InstanceStorageSupported", False)
        return False

    @cached_property
    def public_dns_name(self) -> str:
        return self.query_aws_metadata("public-hostname")

    def _get_ipv6_ip_address(self) -> Optional[str]:
        return self.scylla_network_configuration.interface_ipv6_address

    def _refresh_instance_state(self):
        if self._instance.state["Name"] in INSTANCE_TERMINAL_STATES:
            return [], []
        self._wait_public_ip()
        self.refresh_network_interfaces_info()
        public_ipv4_addresses = [
            interface.ipv4_public_address
            for interface in self.scylla_network_configuration.network_interfaces
            if interface.ipv4_public_address
        ]
        # AWS allows to have a few private IPv4 addresses per interface. For
        # now the first one address is picking, until we have anything else defined/implemented
        private_ipv4_addresses = [
            interface.ipv4_private_addresses[0] for interface in self.scylla_network_configuration.network_interfaces
        ]
        return public_ipv4_addresses, private_ipv4_addresses

    def allocate_and_attach_elastic_ip(self, parent_cluster, dc_idx):
        for interface in self._instance.network_interfaces:
            if interface.attachment["DeviceIndex"] == 0 and interface.association_attribute is None:
                # create and attach EIP
                client: EC2Client = boto3.client("ec2", region_name=parent_cluster.region_names[dc_idx])
                response = client.allocate_address(Domain="vpc")

                self.eip_allocation_id = response["AllocationId"]
                client.associate_address(
                    AllocationId=self.eip_allocation_id,
                    NetworkInterfaceId=interface.id,
                )
                break

    def _raise_if_instance_terminal(self, method_name: str) -> None:
        """Raise when AWS already terminated the instance, because waiting more cannot help."""
        self._instance.reload()
        state_name = self._instance.state["Name"]
        if state_name not in INSTANCE_TERMINAL_STATES:
            return
        state_reason = self._instance.state_reason or {}
        reason_code = state_reason.get("Code")
        message = (
            f"AWS instance '{self._instance.id}' is in state '{state_name}' while running '{method_name}': "
            f"{reason_code}: {state_reason.get('Message')}"
        )
        if reason_code in INSTANCE_LAUNCH_FAILURE_REASON_CODES:
            raise InstanceTerminatedAtLaunchError(message)
        raise cluster.NodeError(message)

    def _instance_wait_safe(self, instance_method: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
        def run_instance_method() -> R:
            try:
                return instance_method(*args, **kwargs)
            except botocore.exceptions.WaiterError:
                self._raise_if_instance_terminal(instance_method.__name__)
                raise

        try:
            return exponential_retry(
                func=run_instance_method,
                exceptions=(botocore.exceptions.BotoCoreError, botocore.exceptions.ClientError),
                logger=None,
            )
        except tenacity.RetryError:
            try:
                self._instance.reload()
            except Exception as ex:
                LOGGER.exception("Error while reloading instance metadata: %s", ex)
            finally:
                LOGGER.debug(self._instance.meta.data)
                raise cluster.NodeError(
                    f"Timeout while running '{instance_method.__name__}' method on AWS instance '{self._instance.id}'"
                ) from None

    def _wait_public_ip(self):
        ec2_instance_wait_public_ip(self._instance)

    def config_ipv6_as_persistent(self):
        if self.distro.is_ubuntu:
            self.remoter.sudo("sh -c \"echo 'iface eth0 inet6 auto' >> /etc/network/interfaces\"")
            LOGGER.debug("adding ipv6 autogenerated config to /etc/network/interfaces")
        else:
            meta_url = "network/interfaces/macs/"
            mac = self.query_aws_metadata(meta_url)
            ipv6_cidr = self.query_aws_metadata(f"{meta_url}{mac}/subnet-ipv6-cidr-blocks")
            self.remoter.run(
                f"sudo sh -c  \"echo 'sudo ip route add {ipv6_cidr} dev eth0' >> /etc/sysconfig/network-scripts/init.ipv6-global\""
            )

            res = self.remoter.run(f"grep '{ipv6_cidr}' /etc/sysconfig/network-scripts/init.ipv6-global")
            LOGGER.debug("init.ipv6-global was {}updated".format("" if res.stdout.strip else "NOT "))

    def _restart_inner(self):
        # We differentiate between "Restart" and "Reboot".
        # Restart in AWS will be a Stop and Start of an instance.
        # When using storage optimized instances like i2 or i3, the data on disk is deleted upon STOP.  Therefore, we
        # need to setup the instance and treat it as a new instance.
        if self._instance.spot_instance_request_id:
            LOGGER.debug("target node is spot instance, impossible to stop this instance, skipping the restart")
            return

        if self.is_seed:
            # Due to https://github.com/scylladb/scylla/issues/7588, when we restart a node that is defined as "seed",
            # we must state a different, living node as the seed provider in the scylla yaml of the restarted node
            other_nodes = list(set(self.parent_cluster.nodes) - {self})
            free_nodes = [node for node in other_nodes if not node.running_nemesis]
            random_node = random.choice(free_nodes)
            seed_provider = SeedProvider(
                class_name="org.apache.cassandra.locator.SimpleSeedProvider",
                parameters=[{"seeds": f"{random_node.ip_address}"}],
            )

            with self.remote_scylla_yaml() as scylla_yml:
                scylla_yml.seed_provider = [seed_provider]

        with ExitStack() as stack:
            if self.is_data_device_lost_after_reboot:
                # There is no disk yet, lots of the errors here are acceptable, and we'll ignore them.
                for db_filter in (
                    DbEventsFilter(db_event=DatabaseLogEvent.DATABASE_ERROR, node=self),
                    DbEventsFilter(db_event=DatabaseLogEvent.SCHEMA_FAILURE, node=self),
                    DbEventsFilter(db_event=DatabaseLogEvent.NO_SPACE_ERROR, node=self),
                    DbEventsFilter(db_event=DatabaseLogEvent.FILESYSTEM_ERROR, node=self),
                    DbEventsFilter(db_event=DatabaseLogEvent.RUNTIME_ERROR, node=self),
                ):
                    stack.enter_context(db_filter)

                if self.is_replacement_by_host_id_supported:
                    replace_option_name = "replace_node_first_boot"
                    replace_option_value = self.host_id
                else:
                    replace_option_name = "replace_address_first_boot"
                    replace_option_value = self.ip_address
                self.remoter.sudo(
                    shell_script_cmd(f"""\
                    sed -e '/.*scylla/s/^/#/g' -i /etc/fstab
                    sed -e '/auto_bootstrap:.*/s/false/true/g' -i /etc/scylla/scylla.yaml
                    if ! grep ^{replace_option_name}: /etc/scylla/scylla.yaml; then
                        echo '{replace_option_name}: {replace_option_value}' | \
                            tee --append /etc/scylla/scylla.yaml
                    fi
                """)
                )

            self._instance.stop()
            self._instance_wait_safe(self._instance.wait_until_stopped)
            self._instance.start()
            self._instance_wait_safe(self._instance.wait_until_running)
            self._wait_public_ip()

            self.log.debug("Got a new public IP: %s", self._instance.public_ip_address)

            self.refresh_ip_address()
            self.wait_ssh_up()

            if self.is_data_device_lost_after_reboot:
                self.stop_scylla_server(verify_down=False)

                # Moving var-lib-scylla.mount away, since scylla_create_devices fails if it already exists
                mount_path = "/etc/systemd/system/var-lib-scylla.mount"
                if self.remoter.sudo(f"test -e {mount_path}", ignore_status=True).ok:
                    self.remoter.sudo(f"mv {mount_path} /tmp/")

                # The scylla_create_devices has been moved to the '/opt/scylladb' folder in the master branch.
                for create_devices_file in (
                    "/usr/lib/scylla/scylla-ami/scylla_create_devices",
                    "/opt/scylladb/scylla-ami/scylla_create_devices",
                    "/opt/scylladb/scylla-machine-image/scylla_create_devices",
                ):
                    if self.remoter.sudo(f"test -x {create_devices_file}", ignore_status=True).ok:
                        self.remoter.sudo(f"sh -c 'umask 022 && {create_devices_file}'")
                        break
                else:
                    raise IOError("scylla_create_devices file isn't found")

                self.start_scylla_server(verify_up=False)

                self.remoter.sudo(
                    shell_script_cmd("""\
                    sed -e '/auto_bootstrap:.*/s/true/false/g' -i /etc/scylla/scylla.yaml
                    sed -e 's/^replace_address_first_boot:/# replace_address_first_boot:/g' -i /etc/scylla/scylla.yaml
                    sed -e 's/^replace_node_first_boot:/# replace_node_first_boot:/g' -i /etc/scylla/scylla.yaml
                """)
                )

    def hard_reboot(self):
        self._instance_wait_safe(self._instance.reboot)

    def release_address(self):
        self._instance.wait_until_terminated()

        client: EC2Client = boto3.client("ec2", region_name=self.parent_cluster.region_names[self.dc_idx])

        def release_address_once():
            try:
                client.release_address(AllocationId=self.eip_allocation_id)
            except botocore.exceptions.ClientError as exc:
                error_code = exc.response["Error"]["Code"]
                if error_code == "InvalidAllocationID.NotFound":
                    self.log.warning(
                        "Ignoring InvalidAllocationID.NotFound error when releasing address: %s. "
                        "The allocation ID '%s' does not exist, likely already released.",
                        exc,
                        self.eip_allocation_id,
                    )
                    return
                if error_code in TRANSIENT_EIP_RELEASE_ERRORS:
                    raise TransientEipReleaseError(exc) from exc

                raise

        try:
            exponential_retry(
                func=release_address_once,
                exceptions=TransientEipReleaseError,
                threshold=EIP_RELEASE_BACKOFF_THRESHOLD,
                retries=EIP_RELEASE_RETRIES,
                logger=self.log,
            )
        except tenacity.RetryError as retry_error:
            raise retry_error.last_attempt.exception().client_error from None

    def destroy(self):
        self.stop_task_threads()
        self.wait_till_tasks_threads_are_stopped()
        self._instance.terminate()
        self._instance.wait_until_terminated()

        if not self.eip_allocation_id:
            super().destroy()
            return

        try:
            self.release_address()
        except Exception as exc:  # noqa: BLE001
            # the instance is already terminated, so keep teardown going and let test cleanup release the EIP
            self.log.error("Failed to release elastic IP '%s': %s", self.eip_allocation_id, exc)
            TestFrameworkEvent(
                source=self.__class__.__name__,
                source_method="release_address",
                message=(
                    f"Failed to release elastic IP '{self.eip_allocation_id}' of node {self.name}. "
                    "It is left for the cleanup at the end of the test."
                ),
                exception=exc,
                severity=Severity.WARNING,
            ).publish_or_dump()

        super().destroy()

    def get_console_output(self):
        """Get instance console Output

        Get console output of instance which is printed during initiating and loading
        Get only last 64KB of output data.
        """
        result = self._ec2_service.meta.client.get_console_output(
            InstanceId=self._instance.id,
        )
        console_output = result.get("Output", "")

        if not console_output:
            self.log.warning("Some error during getting console output")
        return console_output

    def get_console_screenshot(self):
        result = self._ec2_service.meta.client.get_console_screenshot(InstanceId=self._instance.id)
        imagedata = result.get("ImageData", "")

        if not imagedata:
            self.log.warning("Some error during getting console screenshot")
        return imagedata.encode("ascii")

    @property
    def image(self):
        return self._instance.image_id

    @property
    def ena_support(self) -> bool:
        return self._instance.ena_support


class ScyllaAWSCluster(cluster.BaseScyllaCluster, AWSCluster):
    def __init__(
        self,
        ec2_ami_id,
        ec2_subnet_id,
        ec2_security_group_ids,  # noqa: PLR0913
        services,
        credentials,
        ec2_instance_type="c6i.xlarge",
        ec2_ami_username="centos",
        ec2_block_device_mappings=None,
        user_prefix=None,
        n_nodes=3,
        params=None,
        node_type: str = "scylla-db",
    ):
        # We have to pass the cluster name in advance in user_data
        cluster_uuid = self.test_config.test_id()
        cluster_prefix = cluster.prepend_user_prefix(user_prefix, "db-cluster")
        node_prefix = cluster.prepend_user_prefix(user_prefix, "db-node")

        super().__init__(
            ec2_ami_id=ec2_ami_id,
            ec2_subnet_id=ec2_subnet_id,
            ec2_security_group_ids=ec2_security_group_ids,
            ec2_instance_type=ec2_instance_type,
            ec2_ami_username=ec2_ami_username,
            ec2_block_device_mappings=ec2_block_device_mappings,
            cluster_uuid=cluster_uuid,
            services=services,
            credentials=credentials,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            node_type=node_type,
            extra_network_interface=network_interfaces_count(params) > 1,
        )
        self.version = "2.1"

    def add_nodes(
        self,
        count,
        ec2_user_data="",
        dc_idx=0,
        rack=0,
        enable_auto_bootstrap=False,
        instance_type=None,
        is_zero_node=False,
        after_config=None,
        **kwargs,
    ):
        if not ec2_user_data:
            if self._ec2_user_data and isinstance(self._ec2_user_data, str):
                ec2_user_data = re.sub(
                    r"(--totalnodes\s)(\d*)(\s)", rf"\g<1>{len(self.nodes) + count}\g<3>", self._ec2_user_data
                )
            elif self._ec2_user_data and isinstance(self._ec2_user_data, dict):
                ec2_user_data = self._ec2_user_data
            else:
                ec2_user_data = "--clustername %s --totalnodes %s " % (self.name, count)
        if self.nodes and isinstance(ec2_user_data, str):
            node_ips = [node.ip_address for node in self.nodes if node.is_seed]
            seeds = ",".join(node_ips)

            if not seeds:
                seeds = self.nodes[0].ip_address

            ec2_user_data += " --seeds %s " % seeds

        ec2_user_data = self.update_bootstrap(ec2_user_data, enable_auto_bootstrap)
        added_nodes = super().add_nodes(
            count=count,
            ec2_user_data=ec2_user_data,
            dc_idx=dc_idx,
            rack=rack,
            enable_auto_bootstrap=enable_auto_bootstrap,
            instance_type=instance_type,
            is_zero_node=is_zero_node,
            after_config=after_config,
            **kwargs,
        )
        return added_nodes

    @staticmethod
    def _wait_for_preinstalled_scylla(node):
        node.wait_for_machine_image_configured()

    def _scylla_post_install(self, node: AWSNode, new_scylla_installed: bool, devname: str) -> None:
        super()._scylla_post_install(node, new_scylla_installed, devname)
        if is_ip_ssh_connections_ipv6(self.params):
            node.set_web_listen_address()

    def _reuse_cluster_setup(self, node):
        super()._reuse_cluster_setup(node)
        node.run_startup_script()  # Reconfigure syslog-ng.

    def destroy(self):
        self.stop_nemesis()
        super().destroy()


class CassandraAWSNode(CassandraNodeMixin, AWSNode):
    """AWS node running Cassandra instead of Scylla.

    MRO puts CassandraNodeMixin before AWSNode/BaseNode, so the mixin's
    overrides win.  The explicit forwarding below makes that choice visible
    to static-analysis tools and prevents silent regressions if the
    inheritance order ever changes.
    """

    # --- Explicit MRO forwarding to CassandraNodeMixin ---
    remote_scylla_yaml = CassandraNodeMixin.remote_scylla_yaml
    smp = CassandraNodeMixin.smp
    cpuset = CassandraNodeMixin.cpuset
    _gen_nodetool_cmd = CassandraNodeMixin._gen_nodetool_cmd
    extract_seeds_from_scylla_yaml = CassandraNodeMixin.extract_seeds_from_scylla_yaml
    is_server_encrypt = CassandraNodeMixin.is_server_encrypt
    raft = CassandraNodeMixin.raft
    cql_address = CassandraNodeMixin.cql_address
    wait_native_transport = CassandraNodeMixin.wait_native_transport
    db_up = CassandraNodeMixin.db_up
    config_setup = CassandraNodeMixin.config_setup
    get_scylla_binary_version = CassandraNodeMixin.get_scylla_binary_version


class CassandraAWSCluster(BaseCassandraCluster, AWSCluster):
    """Cassandra cluster provisioned on AWS EC2.

    Installs Cassandra during node_setup() via the official apt repository.
    Uses a standard Ubuntu base AMI (no custom Cassandra-specific AMI needed).
    """

    def __init__(
        self,
        ec2_ami_id,
        ec2_subnet_id,
        ec2_security_group_ids,
        services,
        credentials,
        ec2_instance_type="c6i.xlarge",
        ec2_ami_username="ubuntu",
        ec2_block_device_mappings=None,
        user_prefix=None,
        n_nodes=3,
        params=None,
        node_type: str = "cs-db",
    ):
        cluster_uuid = self.test_config.test_id()
        cluster_prefix = cluster.prepend_user_prefix(user_prefix, "cs-db-cluster")
        node_prefix = cluster.prepend_user_prefix(user_prefix, "cs-db-node")

        super().__init__(
            ec2_ami_id=ec2_ami_id,
            ec2_subnet_id=ec2_subnet_id,
            ec2_security_group_ids=ec2_security_group_ids,
            ec2_instance_type=ec2_instance_type,
            ec2_ami_username=ec2_ami_username,
            ec2_block_device_mappings=ec2_block_device_mappings,
            cluster_uuid=cluster_uuid,
            services=services,
            credentials=credentials,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            node_type=node_type,
        )

    def _create_node(
        self, instance, ami_username, node_prefix, node_index, base_logdir, dc_idx, rack, after_config=None
    ):
        ec2_service = self._ec2_services[0 if self.params.get("simulated_regions") else dc_idx]
        credentials = self._credentials[0 if self.params.get("simulated_regions") else dc_idx]
        node = CassandraAWSNode(
            ec2_instance=instance,
            ec2_service=ec2_service,
            credentials=credentials,
            parent_cluster=self,
            ami_username=ami_username,
            node_prefix=node_prefix,
            node_index=node_index,
            base_logdir=base_logdir,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )
        node.init()
        return node

    # Explicit MRO forwarding: BaseCassandraCluster provides the Cassandra-specific
    # implementations; these overrides make the resolution explicit and avoid silent
    # fallback to AWSCluster/ScyllaCluster methods.
    def node_setup(self, node, verbose=False, timeout=3600):
        return BaseCassandraCluster.node_setup(self, node, verbose=verbose, timeout=timeout)

    def node_startup(self, node, verbose=False, timeout=3600):
        return BaseCassandraCluster.node_startup(self, node, verbose=verbose, timeout=timeout)

    def get_node_ips_param(self, public_ip=True):
        return BaseCassandraCluster.get_node_ips_param(self, public_ip=public_ip)

    @cluster.wait_for_init_wrap
    def wait_for_init(self, node_list=None, verbose=False, timeout=None, check_node_health=True):
        node_list = node_list if node_list else self.nodes

        def _wait_for_node_db_up(node):
            wait.wait_for(
                func=self.check_node_db_up,
                step=10,
                text=f"{node.name}: Waiting for Cassandra to be up (nodetool status UN)",
                timeout=timeout or 1200,
                throw_exc=True,
                node=node,
            )

        # run_func_parallel uses the default ThreadPoolExecutor size, so a cluster larger than that
        # pool is waited on in batches.
        self.run_func_parallel(func=_wait_for_node_db_up, node_list=node_list)


class LoaderSetAWS(cluster.BaseLoaderSet, AWSCluster):
    _INSTANCE_PROVISION_ROLE = "loader"

    def __init__(
        self,
        ec2_ami_id,
        ec2_subnet_id,
        ec2_security_group_ids,
        services,
        credentials,
        ec2_instance_type="c6i.xlarge",
        ec2_block_device_mappings=None,
        ec2_ami_username="centos",
        user_prefix=None,
        n_nodes=10,
        params=None,
    ):
        node_prefix = cluster.prepend_user_prefix(user_prefix, "loader-node")
        node_type = "loader"
        cluster_prefix = cluster.prepend_user_prefix(user_prefix, "loader-set")
        user_data = "--clustername %s --totalnodes %s --bootstrap false --stop-services" % (cluster_prefix, n_nodes)
        cluster.BaseLoaderSet.__init__(self, params=params)

        AWSCluster.__init__(
            self,
            ec2_ami_id=ec2_ami_id,
            ec2_subnet_id=ec2_subnet_id,
            ec2_security_group_ids=ec2_security_group_ids,
            ec2_instance_type=ec2_instance_type,
            ec2_ami_username=ec2_ami_username,
            ec2_user_data=user_data,
            services=services,
            ec2_block_device_mappings=ec2_block_device_mappings,
            credentials=credentials,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            node_type=node_type,
        )


class MonitorSetAWS(cluster.BaseMonitorSet, AWSCluster):
    _INSTANCE_PROVISION_ROLE = "monitor"

    def __init__(  # noqa: PLR0913
        self,
        ec2_ami_id,
        ec2_subnet_id,
        ec2_security_group_ids,
        services,
        credentials,
        ec2_instance_type="c6i.xlarge",
        ec2_block_device_mappings=None,
        ec2_ami_username="centos",
        user_prefix=None,
        n_nodes=10,
        targets=None,
        params=None,
        add_nodes=True,
        monitor_id=None,
    ):
        node_prefix = cluster.prepend_user_prefix(user_prefix, "monitor-node")
        node_type = "monitor"
        cluster_prefix = cluster.prepend_user_prefix(user_prefix, "monitor-set")
        cluster.BaseMonitorSet.__init__(
            self,
            targets=targets,
            params=params,
            monitor_id=monitor_id,
        )

        AWSCluster.__init__(
            self,
            ec2_ami_id=ec2_ami_id,
            ec2_subnet_id=ec2_subnet_id,
            ec2_security_group_ids=ec2_security_group_ids,
            ec2_instance_type=ec2_instance_type,
            ec2_ami_username=ec2_ami_username,
            services=services,
            ec2_block_device_mappings=ec2_block_device_mappings,
            credentials=credentials,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            node_type=node_type,
            add_nodes=add_nodes,
        )


class VectorStoreAWSNode(VectorStoreNodeMixin, AWSNode):
    """AWS EC2 node running Vector Store service"""

    def __init__(
        self,
        ec2_instance,
        ec2_service,
        credentials,
        parent_cluster,
        node_prefix="vs-node",
        node_index=1,
        ami_username="ubuntu",
        base_logdir=None,
        dc_idx=0,
        rack=0,
        after_config=None,
    ):
        super().__init__(
            ec2_instance=ec2_instance,
            ec2_service=ec2_service,
            credentials=credentials,
            parent_cluster=parent_cluster,
            node_prefix=node_prefix,
            node_index=node_index,
            ami_username=ami_username,
            base_logdir=base_logdir,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )

    def init(self):
        super().init()

    @property
    def vector_store_user(self) -> str:
        return self.parent_cluster.params.get("ami_vector_store_user")

    @property
    def vector_store_install_dir(self) -> str:
        """Where vector-store lives on the node, and so where its .env goes.

        The AMI's unit hardcodes /home/ubuntu/vector-store; a source build writes its own unit, for
        the service user's home.
        """
        if is_vector_store_source_build(self.parent_cluster.params):
            return f"/home/{self.vector_store_user}/vector-store"
        return "/home/ubuntu/vector-store"

    def configure_vector_store_service(self):
        """Configure Vector Store service"""
        # Vector Store service can read configuration from .env files
        env_content = (
            f"VECTOR_STORE_URI=0.0.0.0:{self.parent_cluster.params.get('vector_store_port')}\n"
            f"VECTOR_STORE_SCYLLADB_URI={self.scylla_uri}"
        )

        if (threads := self.parent_cluster.params.get("vector_store_threads")) > 0:
            env_content += f"\nVECTOR_STORE_THREADS={threads}"

        if username := self.parent_cluster.params.get("vector_store_scylla_username"):
            env_content += f"\nVECTOR_STORE_SCYLLADB_USERNAME={username}"
        if password := self.parent_cluster.params.get("vector_store_scylla_password"):
            password_file_path = f"{self.vector_store_install_dir}/.scylla_password"
            self.remoter.run(
                f"echo -n '{password}' | sudo tee {password_file_path} > /dev/null && "
                f"sudo chown {self.vector_store_user}: {password_file_path} && "
                f"sudo chmod 600 {password_file_path}",
                verbose=False,
            )
            env_content += f"\nVECTOR_STORE_SCYLLADB_PASSWORD_FILE={password_file_path}"

        env_path = f"{self.vector_store_install_dir}/.env"
        self.remoter.run(f"echo '{env_content}' | sudo tee {env_path} > /dev/null", verbose=True)
        self.remoter.run(f"sudo chown {self.vector_store_user}: {env_path}", verbose=True)

    def install_vector_store_from_source(self):
        """Build and install vector-store from source on the node, with the installer SCT ships."""
        repo, ref = resolve_vector_store_source(self.parent_cluster.params)
        timeout = self.parent_cluster.params.get("vector_store_source_build_timeout")

        self.log.info("Installing vector-store from source: repo=%s ref=%s", repo, ref)

        remote_script = "/tmp/install_vector_store_from_source.sh"
        self.remoter.send_files(sct_abs_path(VECTOR_STORE_INSTALL_SCRIPT), remote_script, verbose=True)
        # NOTE: run it through 'bash' rather than chmod+x'ing it, so a '/tmp' mounted noexec
        #       (hardened AMIs do that) does not turn into a confusing 'Permission denied'.
        #       The repo and the ref come from test params, so quote them properly instead of
        #       trusting them to hold no shell metacharacters.
        install_cmd = (
            f"sudo bash {remote_script} --repo {shlex.quote(repo)} --ref {shlex.quote(ref)} "
            f"--user {shlex.quote(self.vector_store_user)} "
            f"--install-dir {shlex.quote(self.vector_store_install_dir)} --verbose"
        )
        self.remoter.run(install_cmd, verbose=True, timeout=timeout)

        self.log.info("vector-store installed from source successfully")

    def get_vector_store_source_build_info(self) -> tuple[str, str]:
        """Return the '(sha, ref)' of the source build on this node, or ('', '') if there is none.

        Reads the marker the installer leaves behind, see data_dir/install_vector_store_from_source.sh.
        """
        result = self.remoter.run(
            f"cat {self.vector_store_install_dir}/.source-commit", ignore_status=True, verbose=False
        )
        if not result.ok:
            return "", ""
        sha, ref = (result.stdout.split() + ["", ""])[:2]
        return sha, ref

    def get_vector_store_build(self) -> tuple[int | None, str]:
        """A source build's commit time and SHA, else the AMI's creation time and id."""
        if is_vector_store_source_build(self.parent_cluster.params):
            result = self.remoter.run(
                f"cat {self.vector_store_install_dir}/.source-commit", ignore_status=True, verbose=False
            )
            fields = result.stdout.split() if result.ok else []
            if len(fields) == 3 and fields[2].isdigit():
                return int(fields[2]), fields[0]
            # Not the base AMI's date: that is not the build under test.
            LOGGER.warning("No commit time in the source-build marker on %s", self.name)
            return None, ""
        image = self._instance.image
        created = datetime.fromisoformat(image.creation_date.replace("Z", "+00:00"))
        return int(created.timestamp()), image.image_id


class VectorStoreSetAWS(VectorStoreClusterMixin, AWSCluster):
    """Set of Vector Store nodes on AWS"""

    def __init__(
        self,
        ec2_ami_id,
        ec2_subnet_id=None,
        ec2_security_group_ids=(),
        services=None,
        credentials=None,
        ec2_instance_type="c6i.xlarge",
        ec2_block_device_mappings=None,
        ec2_ami_username="ubuntu",
        user_prefix=None,
        n_nodes=1,
        params=None,
        **kwargs,
    ):
        self.scylla_cluster = None

        node_prefix = cluster.prepend_user_prefix(user_prefix, "vs-node")
        node_type = "vector-store"
        cluster_prefix = cluster.prepend_user_prefix(user_prefix, "vs-set")

        super().__init__(
            ec2_ami_id=ec2_ami_id,
            ec2_subnet_id=ec2_subnet_id,
            ec2_security_group_ids=ec2_security_group_ids,
            services=services,
            ec2_instance_type=ec2_instance_type,
            ec2_ami_username=ec2_ami_username,
            ec2_block_device_mappings=ec2_block_device_mappings,
            credentials=credentials,
            cluster_prefix=cluster_prefix,
            node_prefix=node_prefix,
            n_nodes=n_nodes,
            params=params,
            node_type=node_type,
            **kwargs,
        )

    def _reconfigure_vector_store_nodes(self):
        """Reconfigure Vector Store nodes with Scylla cluster information"""
        if not self.nodes:
            return

        self.log.info("Reconfiguring Vector Store nodes with Scylla cluster information")

        def _reconfigure_node(node):
            try:
                # Stopped first: a source build replaces the binary, which a running service holds.
                node.remoter.run("sudo systemctl stop vector-store", ignore_status=True, verbose=True)
                if is_vector_store_source_build(self.params):
                    node.install_vector_store_from_source()
                node.configure_vector_store_service()
                node.remoter.run("sudo systemctl start vector-store", verbose=True)
            except Exception as e:
                self.log.error("Failed to reconfigure Vector Store node %s: %s", node.name, e)
                raise

        # run_func_parallel re-raises the first failure once every node has finished.
        self.run_func_parallel(func=_reconfigure_node)

    def _create_node(
        self, instance, ami_username, node_prefix, node_index, base_logdir, dc_idx, rack, after_config=None
    ):
        ec2_service = self._ec2_services[0 if self.params.get("simulated_regions") else dc_idx]
        credentials = self._credentials[0 if self.params.get("simulated_regions") else dc_idx]
        node = VectorStoreAWSNode(
            ec2_instance=instance,
            ec2_service=ec2_service,
            credentials=credentials,
            parent_cluster=self,
            ami_username=ami_username,
            node_prefix=node_prefix,
            node_index=node_index,
            base_logdir=base_logdir,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )
        node.init()
        return node
