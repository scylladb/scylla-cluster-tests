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
# Copyright (c) 2021 ScyllaDB

import abc
import logging
from collections.abc import Iterator
from functools import cached_property
from typing import List, Tuple

from botocore.exceptions import ClientError
from pydantic import BaseModel, ConfigDict, PrivateAttr, computed_field

from sdcm import cluster
from sdcm.provision.aws.az_resolver import AZResolver, is_az_spill_over_enabled
from sdcm.provision.aws.capacity_errors import ProvisioningCapacityExhausted, attach_failed_region
from sdcm.provision.aws.instance_parameters import AWSInstanceParams
from sdcm.provision.aws.provisioner import AWSInstanceProvisioner
from sdcm.provision.aws.utils import (
    create_cluster_placement_groups_aws,
    terminate_instances_by_id,
)
from sdcm.provision.common.provision_plan import ProvisionPlan
from sdcm.provision.common.provision_plan_builder import ProvisionPlanBuilder
from sdcm.provision.common.provisioner import TagsType
from sdcm.provision.network_configuration import network_interfaces_count
from sdcm.sct_config import SCTConfiguration
from sdcm.sct_provision.aws.instance_parameters_builder import (
    CassandraInstanceParamsBuilder,
    LoaderInstanceParamsBuilder,
    MonitorInstanceParamsBuilder,
    OracleScyllaInstanceParamsBuilder,
    ScyllaInstanceParamsBuilder,
    ScyllaZeroTokenParamsBuilder,
)
from sdcm.sct_provision.aws.user_data import AWSInstanceUserDataBuilder, ScyllaUserDataBuilder
from sdcm.test_config import TestConfig
from sdcm.utils.cloud_backends import instance_provision_for

LOGGER = logging.getLogger(__name__)


class ClusterNode(BaseModel):
    parent_cluster: "ClusterBase" = None
    region_id: int
    az_id: int
    node_num: int
    node_name_prefix: str

    @computed_field
    @property
    def name(self) -> str:
        return self.node_name_prefix + "-" + str(self.node_num)

    @computed_field
    @property
    def tags(self) -> dict[str, str]:
        return self.parent_cluster.tags | {"NodeIndex": str(self.node_num)}


class ClusterBase(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    params: SCTConfiguration
    test_id: str
    common_tags: TagsType
    _NODE_TYPE = None
    _NODE_PREFIX = None
    _INSTANCE_TYPE_PARAM_NAME = None
    # Optional fleet-only param holding a list of interchangeable instance types offered to EC2 Fleet
    # in addition to _INSTANCE_TYPE_PARAM_NAME. None means "no alternatives".
    _INSTANCE_TYPE_ALTERNATIVES_PARAM_NAME = None
    _NODE_NUM_PARAM_NAME = None
    _INSTANCE_PARAMS_BUILDER = None
    _USER_PARAM = None
    _USE_PLACEMENT_GROUP = True
    # The role whose `instance_provision_<role>` option, when it is set, overrides `instance_provision`
    _INSTANCE_PROVISION_ROLE = None
    # tracks instances launched by this cluster (so that AZ-fallback can terminate
    # partial provisions when a later AZ fails)
    _provisioned_instances: list = PrivateAttr(default_factory=list)

    @property
    def _provisioner(self):
        return AWSInstanceProvisioner()

    @computed_field
    @property
    def nodes(self) -> list[ClusterNode]:
        nodes = []
        node_num = 0
        for region_id in self._active_region_ids:
            for idx in range(self._node_nums[region_id]):
                node_num += 1
                nodes.append(
                    ClusterNode(
                        parent_cluster=self,
                        node_num=node_num,
                        region_id=region_id,
                        az_id=idx % len(self._azs),
                        node_name_prefix=self._node_prefix,
                    )
                )
        return nodes

    @property
    def _test_config(self):
        return TestConfig()

    @property
    def _cluster_postfix(self):
        return self._NODE_PREFIX + "-cluster"

    @property
    def _node_postfix(self):
        return self._NODE_PREFIX + "-node"

    @property
    def _user_prefix(self):
        return self.params.get("user_prefix")

    @computed_field
    @property
    def cluster_name(self) -> str:
        return "%s-%s" % (cluster.prepend_user_prefix(self._user_prefix, self._cluster_postfix), self._short_id)

    @computed_field
    @property
    def placement_group_name(self) -> str | None:
        if self.params.get("use_placement_group") and self._USE_PLACEMENT_GROUP:
            return "%s-%s" % (cluster.prepend_user_prefix(self._user_prefix, "placement_group"), self._short_id)
        else:
            return None

    @property
    def _node_prefix(self):
        return "%s-%s" % (cluster.prepend_user_prefix(self._user_prefix, self._node_postfix), self._short_id)

    @property
    def _short_id(self):
        return str(self.test_id)[:8]

    @computed_field
    @property
    def tags(self) -> dict[str, str]:
        return self.common_tags | {"NodeType": str(self._NODE_TYPE), "UserName": self.params.get(self._USER_PARAM)}

    def _az_nodes(self, region_id: int) -> List[int]:
        az_nodes = [0] * len(self._azs)
        for node_num in range(self._node_nums[region_id]):
            az_nodes[node_num % len(self._azs)] += 1
        return az_nodes

    def _node_tags(self, region_id: int, az_id: int) -> List[TagsType]:
        return [node.tags for node in self.nodes if node.region_id == region_id and node.az_id == az_id]

    def _node_names(self, region_id: int, az_id: int) -> List[str]:
        return [node.name for node in self.nodes if node.region_id == region_id and node.az_id == az_id]

    @property
    def _instance_provision(self):
        return instance_provision_for(self.params, self._INSTANCE_PROVISION_ROLE)

    @property
    @abc.abstractmethod
    def _user_data(self) -> str:
        pass

    @cached_property
    def _regions(self) -> List[str]:
        return self.params.region_names

    @cached_property
    def _active_region_ids(self) -> List[int]:
        """Positional indices of regions that host at least one node (zero-node DCs are skipped)."""
        node_nums = self._node_nums
        return [
            region_id
            for region_id in range(len(self.params.region_names))
            if region_id < len(node_nums) and node_nums[region_id] > 0
        ]

    def _region(self, region_id: int) -> str:
        return self.params.region_names[region_id]

    @cached_property
    def _azs(self) -> str:
        return self.params.get("availability_zone").split(",")

    @cached_property
    def _node_nums(self) -> List[int]:
        node_nums = self.params.get(self._NODE_NUM_PARAM_NAME)
        if isinstance(node_nums, list):
            return [int(num) for num in node_nums]
        if isinstance(node_nums, int):
            return [node_nums]
        raise ValueError("Unexpected value of %s parameter" % (self._NODE_NUM_PARAM_NAME,))

    @property
    def _instance_type(self) -> str:
        return self.params.get(self._INSTANCE_TYPE_PARAM_NAME)

    @property
    def _instance_types(self) -> List[str]:
        """Instance types offered to EC2 Fleet, primary first.

        The primary ``instance_type_*`` is always first. Clusters that define a
        fleet-only alternatives param (currently only DB, via ``aws_fleet_db_alternative_types``)
        append their interchangeable alternatives here, de-duplicated. Only the EC2 Fleet
        provisioning path consumes entries beyond the first; every other code path uses
        ``_instance_type``.
        """
        types = [self._instance_type]
        if self._INSTANCE_TYPE_ALTERNATIVES_PARAM_NAME:
            for alt in self.params.get(self._INSTANCE_TYPE_ALTERNATIVES_PARAM_NAME) or []:
                if alt not in types:
                    types.append(alt)
        return types

    @property
    def _test_duration(self) -> int:
        return self.params.get("test_duration")

    def provision_plan(self, region_id: int, availability_zone: str, spill_over: bool = False) -> ProvisionPlan:
        return ProvisionPlanBuilder(
            initial_provision_type=self._instance_provision,
            duration=self._test_duration,
            fallback_provision_on_demand=self.params.get("instance_provision_fallback_on_demand"),
            region_name=self._region(region_id),
            availability_zone=availability_zone,
            provisioner=AWSInstanceProvisioner(),
            spill_over=spill_over,
        ).provision_plan

    def _instance_parameters(
        self, region_id: int, availability_zone: int = 0, spill_over_availability_zone: str | None = None
    ) -> List[AWSInstanceParams]:
        """Build one instance parameter set per configured instance type.

        The builder resolves `InstanceType` to the preferred type, so the remaining configured types
        are applied as copies. The list is ordered by preference and only the EC2 Fleet path uses
        more than the first entry. `spill_over_availability_zone` targets an AZ letter outside the configured
        ones instead of `availability_zone`.
        """
        params_builder = self._INSTANCE_PARAMS_BUILDER(
            params=self.params,
            region_id=region_id,
            user_data_raw=self._user_data,
            availability_zone=0 if spill_over_availability_zone else availability_zone,
            spill_over_availability_zone=spill_over_availability_zone,
            placement_group=self.placement_group_name,
        )
        base_parameters = AWSInstanceParams(
            **params_builder.model_dump(exclude_none=True, exclude_unset=True, exclude_defaults=True)
        )
        return [
            base_parameters
            if instance_type == base_parameters.InstanceType
            else base_parameters.model_copy(update={"InstanceType": instance_type})
            for instance_type in self._instance_types
        ]

    def _provision_az_instances(self, region_id, az_id, instance_parameters, node_tags, node_names, node_count):
        """Provision one (region, az) batch and tag capacity errors with region/AZ for fallback."""
        try:
            instances = self.provision_plan(region_id, self._azs[az_id]).provision_instances(
                instance_parameters=instance_parameters,
                node_tags=node_tags,
                node_names=node_names,
                node_count=node_count,
            )
            if not instances:
                raise ProvisioningCapacityExhausted("End of provision plan reached, but no instances provisioned")
        except (ClientError, ProvisioningCapacityExhausted) as exc:
            attach_failed_region(exc, self._region(region_id), self._azs[az_id])
            raise
        return instances

    def provision(self):
        if self._node_nums == [0]:
            return []
        for region_id in self._active_region_ids:
            az_nodes = self._az_nodes(region_id=region_id)
            for az_id, _ in enumerate(self._azs):
                node_count = az_nodes[az_id]
                if not node_count:
                    continue
                instance_parameters = self._instance_parameters(region_id=region_id, availability_zone=az_id)
                node_tags = self._node_tags(region_id=region_id, az_id=az_id)
                node_names = self._node_names(region_id=region_id, az_id=az_id)
                instances = self._provision_az_instances(
                    region_id, az_id, instance_parameters, node_tags, node_names, node_count
                )
                self._provisioned_instances.extend(instances)
        return list(self._provisioned_instances)


class DBCluster(ClusterBase):
    _NODE_TYPE = "scylla-db"
    _NODE_PREFIX = "db"
    _INSTANCE_TYPE_PARAM_NAME = "instance_type_db"
    _INSTANCE_TYPE_ALTERNATIVES_PARAM_NAME = "aws_fleet_db_alternative_types"
    _NODE_NUM_PARAM_NAME = "n_db_nodes"
    _ZEROTOKEN_NODE_NUM_PARAM_NAME = "n_db_zero_token_nodes"
    _ZEROTOKEN_NODE_INSTANCE_TYPE_PARAM_NAME = "zero_token_instance_type_db"
    _USE_ZERO_NODES_PARAM_NAME = "use_zero_nodes"
    _ZERO_TOKEN_INSTANCE_PARAMS_BUILDER = ScyllaZeroTokenParamsBuilder

    @cached_property
    def _is_cassandra(self) -> bool:
        return self.params.get("db_type") == "cassandra"

    @cached_property
    def _INSTANCE_PARAMS_BUILDER(self):
        return CassandraInstanceParamsBuilder if self._is_cassandra else ScyllaInstanceParamsBuilder

    @cached_property
    def _USER_PARAM(self):
        return "ami_db_scylla_user"

    @property
    def _user_data(self) -> str:
        agent_config = self.params.get("agent")
        return ScyllaUserDataBuilder(
            params=self.params,
            cluster_name=self.cluster_name,
            user_data_format_version=self.params.get("user_data_format_version"),
            syslog_host_port=self._test_config.get_logging_service_host_port(),
            test_config=self._test_config,
            install_agent=agent_config.installed,
            disable_kexec_handover=True,
        ).to_string()

    def _zero_token_instance_parameters(self, region_id: int, availability_zone: int = 0) -> List[AWSInstanceParams]:
        params_builder = self._ZERO_TOKEN_INSTANCE_PARAMS_BUILDER(
            params=self.params,
            region_id=region_id,
            user_data_raw=self._user_data,
            availability_zone=availability_zone,
            placement_group=self.placement_group_name,
        )
        base_parameters = AWSInstanceParams(
            **params_builder.model_dump(exclude_none=True, exclude_unset=True, exclude_defaults=True)
        )
        # Zero-token nodes use the single zero_token_instance_type_db literal (no fleet alternatives).
        return [base_parameters]

    def _az_nodes(self, region_id: int) -> Tuple[List[int], List[int]]:
        az_token_nodes = [0] * len(self._azs)
        az_zerotoken_nodes = [0] * len(self._azs)
        for node_num in range(self._get_data_nodes()[region_id]):
            az_token_nodes[node_num % len(self._azs)] += 1
        if zero_token_nodes := self._get_zero_token_nodes():
            for node_num in range(zero_token_nodes[region_id]):
                az_zerotoken_nodes[node_num % len(self._azs)] += 1

        return az_token_nodes, az_zerotoken_nodes

    def _get_data_nodes(self) -> list[int]:
        node_nums = self.params.get(self._NODE_NUM_PARAM_NAME)
        if isinstance(node_nums, list):
            return [int(num) for num in node_nums]
        elif isinstance(node_nums, int):
            return [node_nums]
        else:
            raise ValueError("Unexpected value of %s parameter" % (self._NODE_NUM_PARAM_NAME,))

    def _get_zero_token_nodes(self) -> list[int]:
        zero_token_nodes_num = self.params.get(self._ZEROTOKEN_NODE_NUM_PARAM_NAME)
        use_zero_nodes = self.params.get(self._USE_ZERO_NODES_PARAM_NAME)
        if not use_zero_nodes or not zero_token_nodes_num:
            return []
        if isinstance(zero_token_nodes_num, list):
            return [int(num) for num in zero_token_nodes_num]
        elif isinstance(zero_token_nodes_num, int):
            return [zero_token_nodes_num]
        else:
            raise ValueError("Unexpected value of %s parameter" % (self._ZEROTOKEN_NODE_NUM_PARAM_NAME,))

    @cached_property
    def _node_nums(self) -> List[int]:
        total_nodes = self._get_data_nodes()
        zero_token_nodes = self._get_zero_token_nodes()
        if zero_token_nodes:
            total_nodes = [n1 + n2 for n1, n2 in zip(total_nodes, zero_token_nodes)]
        return total_nodes

    def provision(self, skip_region_ids: set[int] | None = None):
        if self._node_nums == [0]:
            return []
        skip_region_ids = skip_region_ids or set()
        for region_id in self._active_region_ids:
            if region_id in skip_region_ids:
                continue
            az_nodes, az_zero_nodes = self._az_nodes(region_id=region_id)
            for az_id, _ in enumerate(self._azs):
                node_count = az_nodes[az_id]
                zero_node_count = az_zero_nodes[az_id]
                if node_count:
                    node_tags = self._node_tags(region_id=region_id, az_id=az_id)[:node_count]
                    node_names = self._node_names(region_id=region_id, az_id=az_id)[:node_count]
                    if is_az_spill_over_enabled(self.params):
                        instances = self._provision_with_spill_over(region_id, az_id, node_tags, node_names, node_count)
                    else:
                        instance_parameters = self._instance_parameters(region_id=region_id, availability_zone=az_id)
                        instances = self._provision_az_instances(
                            region_id, az_id, instance_parameters, node_tags, node_names, node_count
                        )
                    self._provisioned_instances.extend(instances)

                if zero_node_count:
                    instance_parameters = self._zero_token_instance_parameters(
                        region_id=region_id, availability_zone=az_id
                    )
                    node_tags = self._node_tags(region_id=region_id, az_id=az_id)[node_count:]
                    for node_tag in node_tags:
                        node_tag.update({"ZeroTokenNode": "True"})
                    node_names = self._node_names(region_id=region_id, az_id=az_id)[node_count:]
                    instances = self._provision_az_instances(
                        region_id, az_id, instance_parameters, node_tags, node_names, zero_node_count
                    )
                    self._provisioned_instances.extend(instances)
        return list(self._provisioned_instances)

    def _provision_with_spill_over(self, region_id, az_id, node_tags, node_names, node_count):
        """Provision one AZ's DB nodes, moving what it can't take into the next AZ (spot_fleet, logical racks).

        Each AZ keeps the nodes it launched, and the rest go to the next AZ, with the next nodes' tags. Only when no
        AZ is left is everything this call launched terminated and the capacity error raised, for the
        whole-cluster AZ and region fallback.
        """
        region = self._region(region_id)
        configured = self._azs[az_id]
        instances = []
        previous = None
        try:
            for letter in self._spill_over_az_letters(region, configured):
                remaining = node_count - len(instances)
                if letter == configured:
                    instance_parameters = self._instance_parameters(region_id=region_id, availability_zone=az_id)
                else:
                    LOGGER.warning(
                        "%s%s has no spot capacity left for %d of %d DB nodes; launching them in %s%s",
                        region,
                        previous,
                        remaining,
                        node_count,
                        region,
                        letter,
                    )
                    instance_parameters = self._instance_parameters(
                        region_id=region_id, spill_over_availability_zone=letter
                    )
                previous = letter
                instances.extend(
                    self.provision_plan(region_id, letter, spill_over=True).provision_instances(
                        instance_parameters=instance_parameters,
                        node_tags=node_tags[len(instances) :],
                        node_names=node_names[len(instances) :],
                        node_count=remaining,
                    )
                )
                if len(instances) >= node_count:
                    return instances
            raise ProvisioningCapacityExhausted(
                f"{region}: no availability zone has spot capacity left for {node_count - len(instances)} of "
                f"{node_count} DB nodes"
            )
        except (ClientError, ProvisioningCapacityExhausted) as exc:
            attach_failed_region(exc, region, configured)
            self._terminate_instances(region, instances)
            raise
        except Exception:
            self._terminate_instances(region, instances)
            raise

    def _spill_over_az_letters(self, region: str, configured: str) -> Iterator[str]:
        """The configured AZ, then - looked up only when it runs out - the region's other AZs offering the DB type."""
        yield configured
        yield from AZResolver(self.params).spill_over_az_letters(region, self._instance_type)

    @staticmethod
    def _terminate_instances(region: str, instances: list) -> None:
        if instances:
            terminate_instances_by_id(region_name=region, instance_ids=[instance.instance_id for instance in instances])


class OracleDBCluster(ClusterBase):
    _NODE_TYPE = "oracle-db"
    _NODE_PREFIX = "oracle"
    _INSTANCE_TYPE_PARAM_NAME = "instance_type_db_oracle"
    _NODE_NUM_PARAM_NAME = "n_test_oracle_db_nodes"
    _INSTANCE_PARAMS_BUILDER = OracleScyllaInstanceParamsBuilder
    _USER_PARAM = "ami_db_scylla_user"

    @property
    def _user_data(self) -> str:
        return ScyllaUserDataBuilder(
            params=self.params,
            cluster_name=self.cluster_name,
            user_data_format_version=self.params.get("oracle_user_data_format_version"),
            syslog_host_port=self._test_config.get_logging_service_host_port(),
            test_config=self._test_config,
            disable_kexec_handover=True,
        ).to_string()


class LoaderCluster(ClusterBase):
    _NODE_TYPE = "loader"
    _NODE_PREFIX = "loader"
    _INSTANCE_TYPE_PARAM_NAME = "instance_type_loader"
    _NODE_NUM_PARAM_NAME = "n_loaders"
    _INSTANCE_PARAMS_BUILDER = LoaderInstanceParamsBuilder
    _USER_PARAM = "ami_loader_user"
    _INSTANCE_PROVISION_ROLE = "loader"

    @property
    def _user_data(self) -> str:
        agent_config = self.params.get("agent")
        return AWSInstanceUserDataBuilder(
            params=self.params,
            syslog_host_port=self._test_config.get_logging_service_host_port(),
            aws_additional_interface=network_interfaces_count(self.params) > 1,
            test_config=self._test_config,
            install_docker=True,
            install_agent=agent_config.installed,
        ).to_string()


class MonitoringCluster(ClusterBase):
    _NODE_TYPE = "monitor"
    _NODE_PREFIX = "monitor"
    _INSTANCE_TYPE_PARAM_NAME = "instance_type_monitor"
    _NODE_NUM_PARAM_NAME = "n_monitor_nodes"
    _INSTANCE_PARAMS_BUILDER = MonitorInstanceParamsBuilder
    _USER_PARAM = "ami_monitor_user"
    _INSTANCE_PROVISION_ROLE = "monitor"
    # disable placement group for monitor nodes, because it doesn't need low-latency network performance
    _USE_PLACEMENT_GROUP = False

    @property
    def _user_data(self) -> str:
        agent_config = self.params.get("agent")
        return AWSInstanceUserDataBuilder(
            params=self.params,
            syslog_host_port=self._test_config.get_logging_service_host_port(),
            test_config=self._test_config,
            install_agent=agent_config.installed,
        ).to_string()


class PlacementGroup(ClusterBase):
    @property
    def _user_data(self) -> str:
        return ""

    def provision(self):
        if self.placement_group_name:
            create_cluster_placement_groups_aws(
                name=self.placement_group_name, tags=self.common_tags, region=self._region(0)
            )


ClusterNode.model_rebuild()
