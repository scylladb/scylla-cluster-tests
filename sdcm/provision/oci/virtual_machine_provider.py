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

import base64
import logging
import shlex
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import oci
from invoke import Result
from oci.compute_instance_agent.models import (
    CreateInstanceAgentCommandDetails,
    InstanceAgentCommandContent,
    InstanceAgentCommandExecution,
    InstanceAgentCommandOutputViaTextDetails,
    InstanceAgentCommandSourceViaTextDetails,
    InstanceAgentCommandTarget,
)
from oci.core.models import (
    AttachVnicDetails,
    CreateVnicDetails,
    CreateVolumeDetails,
    Instance,
    InstanceAgentPluginConfigDetails,
    LaunchAttachParavirtualizedVolumeDetails,
    LaunchInstanceAgentConfigDetails,
    LaunchInstanceDetails,
    LaunchInstanceShapeConfigDetails,
    PreemptibleInstanceConfigDetails,
    PreemptionAction,
)

from sdcm.provision.oci.constants import (
    OCI_REGION_NAMES_MAPPING,
    TAG_NAMESPACE,
)
from sdcm.provision.provisioner import (
    InstanceDefinition,
    PricingModel,
    ProvisionError,
    VmInstance,
)
from sdcm.provision.user_data import UserDataBuilder
from sdcm.utils.oci_utils import (
    OCI_INSTANCE_ACTION_RETRY_STRATEGY,
    OciService,
    build_hostname_label,
    build_image_source_details,
)
from sdcm.utils.parallel_object import ParallelObject
lazy from sdcm.utils.oci_region import OciRegion  # lazy, or it closes a cycle: oci_region -> sdcm.provision -> here

LOGGER = logging.getLogger(__name__)

AZ_FALLBACK_TIMEOUT = 15 * 60
AZ_FALLBACK_ROUND_DELAY = 30


def _is_retryable_launch_error(error: Optional[BaseException]) -> bool:
    """Errors which the SDK retries: 429 and 5xx, 'Out of host capacity' is a 500."""
    return isinstance(error, oci.exceptions.ServiceError) and (error.status == 429 or error.status >= 500)


RUN_COMMAND_PLUGIN = "Compute Instance Run Command"
RUN_COMMAND_FINAL_STATES = (
    InstanceAgentCommandExecution.LIFECYCLE_STATE_SUCCEEDED,
    InstanceAgentCommandExecution.LIFECYCLE_STATE_FAILED,
    InstanceAgentCommandExecution.LIFECYCLE_STATE_TIMED_OUT,
    InstanceAgentCommandExecution.LIFECYCLE_STATE_CANCELED,
)


@dataclass
class VirtualMachineProvider:
    _compartment_id: str
    _region: str
    _az: str
    _oci_service: OciService = OciService()
    _raw_cache: Dict[str, Instance] = field(default_factory=dict)  # Map DisplayName -> Instance Object
    _az_fallback: bool = False  # Launch in any availability domain in scope which has capacity

    def __post_init__(self):
        self._compute_client = self._oci_service.get_compute_client(self._region)
        self._identity_client = self._oci_service.get_identity_client(self._region)
        self._network_client = self._oci_service.get_network_client(self._region)
        self._bs_client = self._oci_service.get_block_storage_client(self._region)
        self._availability_domains: Optional[List] = None

    def _list_availability_domains(self) -> List:
        """Availability domains of the compartment, sorted by name. Cached, the list never changes."""
        if self._availability_domains is None:
            ads = self._identity_client.list_availability_domains(self._compartment_id).data
            self._availability_domains = sorted(ads, key=lambda x: x.name)
        return self._availability_domains

    def _az_list(self) -> List[str]:
        """AZ identifiers this provider is configured with. self._az may hold a list, i.e. "a,b,c"."""
        return [x.strip() for x in str(self._az).split(",")]

    @staticmethod
    def _match_availability_domain(az: str, ads: List) -> Optional[str]:
        """Resolve a single AZ identifier ("1", "a" or a full AD name) to a full AD name."""
        # Check if it's already a full AD name
        for ad in ads:
            if ad.name == az:
                return ad.name

        # Try index mapping
        index = -1
        if az.isdigit():
            index = int(az) - 1
        elif len(az) == 1 and az.isalpha():
            index = ord(az.lower()) - ord("a")
        if 0 <= index < len(ads):
            return ads[index].name

        # Try suffix matching
        for ad in ads:
            if ad.name.endswith(str(az)):
                return ad.name

        return None

    def _availability_domains_in_scope(self) -> set:
        """Full names of the availability domains this provider is responsible for.

        An empty set means "not scoped to any AD", i.e. the whole region.
        """
        if not str(self._az).strip():
            return set()
        ads = self._list_availability_domains()
        in_scope = set()
        for az in self._az_list():
            if ad_name := self._match_availability_domain(az, ads):
                in_scope.add(ad_name)
            else:
                LOGGER.warning(
                    "Failed to resolve the '%s' availability zone (derived from configuration '%s') "
                    "in the '%s' region. Available domains: %s",
                    az,
                    self._az,
                    self._region,
                    [ad.name for ad in ads],
                )
        return in_scope

    def _get_availability_domain(self, definition: Optional[InstanceDefinition] = None) -> str:
        """
        Resolves the full Availability Domain name.
        Uses self._az which can be a single value ("1"), a list ("1,2,3"), or letters ("a,b,c").
        If a list is provided, distributes based on definition's NodeIndex.
        """
        ads = self._list_availability_domains()
        az_list = self._az_list()
        az_to_use = az_list[0]
        if definition and len(az_list) > 1:
            try:
                if definition.rack_index is not None:
                    az_to_use = az_list[definition.rack_index % len(az_list)]
                else:
                    node_index = int(definition.tags.get("NodeIndex", 1))
                    az_to_use = az_list[(node_index - 1) % len(az_list)]
            except ValueError, TypeError:
                LOGGER.warning(
                    "Could not determine valid NodeIndex for instance %s, using first AZ: %s",
                    definition.name,
                    az_to_use,
                )

        if ad_name := self._match_availability_domain(az_to_use, ads):
            return ad_name

        raise ProvisionError(
            f"Invalid or not found Availability Zone identifier '{az_to_use}' (derived from configuration '{self._az}') "
            f"in region {self._region}. Available domains: {[ad.name for ad in ads]}"
        )

    def _fallback_availability_domains(self, preferred: str) -> List[str]:
        """The availability domains this provider is responsible for, starting from `preferred`.

        The order is rotated, not sorted, so the nodes of an exhausted availability domain go to different ones.
        """
        ads = sorted(self._availability_domains_in_scope()) or [ad.name for ad in self._list_availability_domains()]
        if preferred not in ads:
            return [preferred, *ads]
        start = ads.index(preferred)
        return ads[start:] + ads[:start]

    def _create_volumes(self, definition: InstanceDefinition, availability_domain: str) -> list[str]:
        """Useful for non-dense shapes (instance types)"""
        disk_num = getattr(definition, "data_volume_disk_num", 0)
        if disk_num < 1:
            return []
        disk_size = getattr(definition, "data_volume_disk_size", 0)
        disk_type = str(getattr(definition, "data_volume_disk_type", "balanced")).lower()
        vpus_per_gb = 10  # Default Balanced
        if disk_type == "lower_cost":
            vpus_per_gb = 0
        elif disk_type in ("balanced", "gp2", "gp3"):
            vpus_per_gb = 10
        elif disk_type in ("higher_performance", "io1", "io2", "vpuhigh"):
            vpus_per_gb = 20
        elif "ultra" in disk_type:
            vpus_per_gb = 30  # Start of ultra range
        else:
            raise ProvisionError(f"Got unexpected value for the 'data_volume_disk_type' config option: {disk_type}")
        created_volume_ids = []
        for i in range(disk_num):
            vol_name = f"{definition.name}-vol-{i}"
            try:
                LOGGER.info("Creating %sGB volume '%s' in %s...", disk_size, vol_name, availability_domain)
                vol_details = CreateVolumeDetails(
                    compartment_id=self._compartment_id,
                    availability_domain=availability_domain,
                    display_name=vol_name,
                    size_in_gbs=disk_size,
                    vpus_per_gb=vpus_per_gb,
                    defined_tags={TAG_NAMESPACE: self._get_tags(definition)},
                )
                try:
                    vol = self._bs_client.create_volume(vol_details).data
                    vol = self._wait_for_volume_state(vol.id, "AVAILABLE")
                except oci.exceptions.ServiceError as e:
                    raise ProvisionError(f"Failed to create volume {vol_name}: {e}")

                created_volume_ids.append(vol.id)
            except Exception as e:  # noqa: BLE001
                LOGGER.error("Failed to prepare volume %s for instance %s: %s", vol_name, definition.name, e)
                for vid in created_volume_ids:
                    try:
                        self._bs_client.delete_volume(vid)
                    except Exception:  # noqa: BLE001
                        pass
                raise e
        return created_volume_ids

    def _wait_for_volume_state(self, volume_id: str, state: str, timeout: int = 300):
        return oci.wait_until(
            self._bs_client, self._bs_client.get_volume(volume_id), "lifecycle_state", state, max_wait_seconds=timeout
        ).data

    def list_instances(self, test_id: str) -> List[Instance]:
        """List instances of this provider's availability domains, optionally filtered by tags (test_id).

        NOTE: the OCI compute API is regional, so instances must be filtered by availability domain
              here. Without it every per-AD provider of a region reports all the region's instances,
              and callers which merge multiple providers get each instance as many times as there
              are ADs in use.
        """
        ads_in_scope = self._availability_domains_in_scope()
        all_instances = oci.pagination.list_call_get_all_results(
            self._compute_client.list_instances, compartment_id=self._compartment_id
        ).data
        filtered = []
        for inst in all_instances:
            if inst.lifecycle_state == Instance.LIFECYCLE_STATE_TERMINATED:
                continue
            if ads_in_scope and inst.availability_domain not in ads_in_scope:
                continue
            tags = (inst.defined_tags or {}).get(TAG_NAMESPACE, {})
            if test_id and tags.get("TestId") != test_id and test_id not in inst.display_name:
                continue
            filtered.append(inst)
            self._raw_cache[inst.display_name] = inst
        return filtered

    def _get_shape_config(self, definition: InstanceDefinition) -> tuple[str, dict]:
        shape_type, shape_config = definition.type, {}
        if "Flex" in shape_type:
            # NOTE: Flex shapes require explict OCPUs/Memory/NVMe
            #       Support syntax "ShapeName:OCPUs:MemoryGB:NVMe"
            #       Example: "VM.DenseIO.E5.Flex:8:96:1"
            if ":" in shape_type:
                parts = shape_type.split(":")
                shape_type, parts_num = parts[0], len(parts)
                if parts_num > 1:
                    try:
                        shape_config["ocpus"] = float(parts[1])
                    except ValueError, IndexError:
                        LOGGER.warning("Failed to parse out the OCPUs config from the shape %s", definition.type)
                if parts_num > 2:
                    try:
                        shape_config["memory_in_gbs"] = float(parts[2])
                    except ValueError, IndexError:
                        LOGGER.warning("Failed to parse out the Memory config from the shape %s", definition.type)
                if parts_num > 3:
                    try:
                        shape_config["nvmes"] = int(parts[3])
                    except ValueError, IndexError:
                        LOGGER.warning("Failed to parse out the NVMe config from the shape %s", definition.type)
            elif "Dense" in shape_type:
                # NOTE: Dense shapes with local NVMe disks
                shape_config = {"ocpus": 8.0}
            else:
                # NOTE: standard shapes with block storage
                shape_config = {"ocpus": 2.0}

        return shape_type, (shape_config or None)

    def _get_tags(self, definition: InstanceDefinition) -> dict:
        tags = definition.tags.copy()
        tags.update(
            {
                "Name": definition.name,
                "CreatedBy": "SCT",
                "ssh_user": definition.user_name,
                "ssh_key": definition.ssh_key.name,
            }
        )
        # NOTE: OCI strictly forbids null values in defined tags
        tags = {k: (str(v) if v is not None else "") for k, v in tags.items()}
        return tags

    def _build_primary_vnic_details(
        self,
        definition: InstanceDefinition,
        subnet_id: str,
        nsg_id: str,
    ) -> CreateVnicDetails:
        return CreateVnicDetails(
            subnet_id=subnet_id,
            assign_public_ip=definition.use_public_ip,
            assign_ipv6_ip=True,
            assign_private_dns_record=True,
            hostname_label=build_hostname_label(definition.name, "node"),
            display_name=definition.name,
            nsg_ids=[nsg_id],
        )

    def _provision_instance(
        self, oci_region: OciRegion, definition: InstanceDefinition, pricing_model: PricingModel
    ) -> Instance:
        # NOTE: verify instance existence for idempotency
        if definition.name in self._raw_cache:
            LOGGER.info(
                "Instance '%s' already exists (state: %s). Move to the next one.",
                definition.name,
                self._raw_cache[definition.name].lifecycle_state,
            )
            return self._raw_cache[definition.name]

        existing_instances = list(
            oci.pagination.list_call_get_all_results(
                self._compute_client.list_instances,
                compartment_id=self._compartment_id,
                display_name=definition.name,
            ).data
        )
        for current_instance in existing_instances:
            if current_instance.lifecycle_state == Instance.LIFECYCLE_STATE_TERMINATED:
                continue
            LOGGER.info(
                "Instance '%s' already exists (state: %s). Skipping creation.",
                definition.name,
                current_instance.lifecycle_state,
            )
            # NOTE: wait for the instance to be running
            if current_instance.lifecycle_state != Instance.LIFECYCLE_STATE_RUNNING:
                LOGGER.info("Waiting for existing instance '%s' to reach RUNNING state...", definition.name)
                current_instance = self._wait_for_state(  # noqa: PLW2901
                    current_instance.id, Instance.LIFECYCLE_STATE_RUNNING
                )
            return current_instance

        # Prepare parameters for instance launch API
        subnet = oci_region.subnet(public=definition.use_public_ip)
        if not subnet:
            prefix = "Public" if definition.use_public_ip else "Private"
            raise Exception(f"{prefix} subnet not found in region '{self._region}'. Check infrastructure configuration")

        LOGGER.info("Creating '%s' VM in compartment %s (%s)...", definition.name, self._compartment_id, self._region)
        metadata = {"ssh_authorized_keys": definition.ssh_key.public_key.decode("utf-8")}
        if definition.user_data:
            builder = UserDataBuilder(user_data_objects=definition.user_data)
            final_user_data = builder.build_mime_multipart_user_data()
            metadata["user_data"] = base64.b64encode(final_user_data.encode("utf-8")).decode("utf-8")
        shape_type, shape_config = self._get_shape_config(definition)
        shape_config_obj = LaunchInstanceShapeConfigDetails(**shape_config) if shape_config else None
        launch_details = {
            "compartment_id": self._compartment_id,
            "display_name": definition.name,
            "source_details": build_image_source_details(
                image_id=definition.image_id, root_disk_size_gb=definition.root_disk_size, name=definition.name
            ),
            "shape": shape_type,
            "shape_config": shape_config_obj,
            "create_vnic_details": self._build_primary_vnic_details(
                definition=definition,
                subnet_id=subnet.id,
                nsg_id=oci_region.get_or_create_nsg(definition.tags.get("NodeType", definition.name)).id,
            ),
            "metadata": metadata,
            "defined_tags": {TAG_NAMESPACE: self._get_tags(definition)},
            # the log collector's channel to a node whose SSH is down (`run_command()`)
            "agent_config": LaunchInstanceAgentConfigDetails(
                plugins_config=[
                    InstanceAgentPluginConfigDetails(name=RUN_COMMAND_PLUGIN, desired_state="ENABLED"),
                ]
            ),
        }
        if pricing_model == PricingModel.SPOT:
            launch_details["preemptible_instance_config"] = PreemptibleInstanceConfigDetails(
                preemption_action=PreemptionAction(type="TERMINATE"),
            )
        availability_domain = self._get_availability_domain(definition)
        if self._az_fallback:
            return self._launch_instance_in_any_availability_domain(definition, launch_details, availability_domain)
        return self._launch_instance(definition, launch_details, availability_domain)

    def _launch_instance_in_any_availability_domain(
        self, definition: InstanceDefinition, launch_details: dict, preferred_availability_domain: str
    ) -> Instance:
        """Launch the instance in the first availability domain which has capacity for it.

        Capacity of a shape, especially spot capacity, runs out per availability domain and comes back
        in minutes. So each availability domain gets one attempt per round, without the SDK retries,
        which spend about 6 minutes on an exhausted one, and the rounds go on for AZ_FALLBACK_TIMEOUT.
        """
        availability_domains = self._fallback_availability_domains(preferred_availability_domain)
        deadline = time.monotonic() + AZ_FALLBACK_TIMEOUT
        while True:
            for availability_domain in availability_domains:
                try:
                    return self._launch_instance(definition, launch_details, availability_domain, sdk_retries=False)
                except ProvisionError as error:
                    if not _is_retryable_launch_error(error.__cause__):
                        raise
            if time.monotonic() >= deadline:
                raise ProvisionError(
                    f"No capacity for {definition.name} in {availability_domains} for {AZ_FALLBACK_TIMEOUT} seconds"
                )
            LOGGER.warning(
                "No capacity for %s in %s, next round in %s seconds",
                definition.name,
                availability_domains,
                AZ_FALLBACK_ROUND_DELAY,
            )
            time.sleep(AZ_FALLBACK_ROUND_DELAY)

    def _launch_instance(
        self,
        definition: InstanceDefinition,
        launch_details: dict,
        availability_domain: str,
        sdk_retries: bool = True,
    ) -> Instance:
        launch_details = {**launch_details, "availability_domain": availability_domain}
        if created_volume_ids := self._create_volumes(definition, availability_domain):
            launch_details["launch_volume_attachments"] = [
                LaunchAttachParavirtualizedVolumeDetails(
                    type="paravirtualized",
                    volume_id=vol_id,
                    is_shareable=False,
                )
                for vol_id in created_volume_ids
            ]

        # Launch an instance with the prepared parameters
        instance = None
        LOGGER.info("Going to create an instance with the following launch params: %s", launch_details)
        try:
            retry_kwargs = {} if sdk_retries else {"retry_strategy": oci.retry.NoneRetryStrategy()}
            instance = self._compute_client.launch_instance(
                LaunchInstanceDetails(**launch_details), **retry_kwargs
            ).data
            LOGGER.info("Launched instance %s (OCID: %s). Waiting for RUNNING state...", definition.name, instance.id)
            instance = self._wait_for_state(instance.id, Instance.LIFECYCLE_STATE_RUNNING)

            return instance
        except oci.exceptions.ServiceError as e:
            LOGGER.error("Failed to launch instance %s or attach volumes: %s", definition.name, e)
            if instance:
                try:
                    self.terminate(instance.id)
                except Exception as term_err:  # noqa: BLE001
                    LOGGER.warning(
                        "Failed to terminate instance %s after provision error: %s", definition.name, term_err
                    )
            if created_volume_ids:
                LOGGER.info(
                    "Cleaning up %d volumes for failed instance %s...", len(created_volume_ids), definition.name
                )
                for vid in created_volume_ids:
                    try:
                        self._bs_client.delete_volume(vid)
                    except Exception as ve:  # noqa: BLE001
                        LOGGER.warning("Failed to delete volume %s during cleanup: %s", vid, ve)
            raise ProvisionError(f"Failed to launch OCI instance: {e}") from e

    def create_instances(
        self, oci_region: OciRegion, definitions: List[InstanceDefinition], pricing_model: PricingModel
    ) -> List[Instance]:
        parallel_object = ParallelObject(
            objects=[[oci_region, definition, pricing_model] for definition in definitions],
            timeout=1800,
            num_workers=min(len(definitions), 32),
        )
        results = parallel_object.run(self._provision_instance, unpack_objects=True)
        created_instances = []
        for result in results:
            if result.exc:
                if isinstance(result.exc, ProvisionError):
                    raise result.exc
                raise ProvisionError(f"Failed to provision instance: {result.exc}") from result.exc
            instance = result.result
            if instance:
                self._raw_cache[instance.display_name] = instance
                created_instances.append(instance)
        return created_instances

    def _wait_for_state(self, instance_id: str, state: str, timeout: int = 600) -> Instance:
        waiter = oci.wait_until(
            self._compute_client,
            self._compute_client.get_instance(instance_id),
            "lifecycle_state",
            state,
            max_wait_seconds=timeout,
        )
        return waiter.data

    def terminate(self, name_or_id: str, wait: bool = True):
        instance = self._resolve_instance(name_or_id)
        if not instance:
            LOGGER.warning("Instance %s not found for termination.", name_or_id)
            return

        LOGGER.info("Terminating instance %s (%s)...", instance.display_name, instance.id)
        self._compute_client.terminate_instance(instance.id)

        if wait:
            self._wait_for_state(instance.id, Instance.LIFECYCLE_STATE_TERMINATED)

        if instance.display_name in self._raw_cache:
            del self._raw_cache[instance.display_name]

    def run_command(self, name_or_id: str, command: str, timeout: int = 300) -> Result:
        """Run a shell command through the Instance Agent Run Command plugin, without SSH.

        The agent runs commands as `ocarun`, which user-data lets sudo (`OciRunCommandSudoUserDataObject`).
        It needs an IAM policy letting the instance use `instance-agent-command-execution-family`.
        """
        instance = self._resolve_instance(name_or_id)
        if not instance:
            raise ProvisionError(f"Instance {name_or_id} not found to run a command on.")
        agent_client = self._oci_service.get_compute_instance_agent_client(self._region)
        command_id = agent_client.create_instance_agent_command(
            CreateInstanceAgentCommandDetails(
                compartment_id=self._compartment_id,
                execution_time_out_in_seconds=timeout,
                display_name="sct-oob",
                target=InstanceAgentCommandTarget(instance_id=instance.id),
                content=InstanceAgentCommandContent(
                    source=InstanceAgentCommandSourceViaTextDetails(text=f"sudo -n bash -c {shlex.quote(command)}"),
                    output=InstanceAgentCommandOutputViaTextDetails(),
                ),
            )
        ).data.id
        execution = oci.wait_until(
            agent_client,
            agent_client.get_instance_agent_command_execution(command_id, instance.id),
            evaluate_response=lambda response: response.data.lifecycle_state in RUN_COMMAND_FINAL_STATES,
            max_wait_seconds=timeout + 60,
            max_interval_seconds=5,
        ).data
        if execution.lifecycle_state != InstanceAgentCommandExecution.LIFECYCLE_STATE_SUCCEEDED:
            # raise, not a failed Result: the agent never ran it, and the next call would wait as long
            raise ProvisionError(f"Run Command on {name_or_id} ended {execution.lifecycle_state}")
        output = execution.content
        return Result(stdout=output.text or "", stderr=output.message or "", exited=output.exit_code, command=command)

    def _resolve_instance(self, name_or_id: str) -> Optional[Instance]:
        if name_or_id.startswith("ocid1.instance"):
            try:
                return self._compute_client.get_instance(name_or_id).data
            except oci.exceptions.ServiceError:
                return None
        return self._raw_cache.get(name_or_id)

    def get_ip_address(self, name_or_id: str, public: bool = True) -> str:
        instance = self._resolve_instance(name_or_id)
        if not instance:
            raise ProvisionError(f"Instance {name_or_id} not found to get IP.")

        # List VNIC attachments
        vnic_attachments = oci.pagination.list_call_get_all_results(
            self._compute_client.list_vnic_attachments, compartment_id=self._compartment_id, instance_id=instance.id
        ).data

        if not vnic_attachments:
            raise ProvisionError(f"No VNICs attached to {name_or_id}")

        # Get primary VNIC (usually the first one or check is_primary)
        vnic_id = vnic_attachments[0].vnic_id
        vnic = self._network_client.get_vnic(vnic_id).data

        if public:
            if vnic.public_ip:
                return vnic.public_ip
            return ""
        else:
            return vnic.private_ip

    def get_private_dns_name(self, name_or_id: str) -> str:
        """Build OCI private FQDN from VNIC/subnet/VCN DNS labels.

        OCI private DNS name format is: <hostname_label>.<subnet_dns>.<vcn_dns>.oraclevcn.com
        """
        instance = self._resolve_instance(name_or_id)
        if not instance:
            raise ProvisionError(f"Instance '{name_or_id}' not found")

        vnic_attachments = oci.pagination.list_call_get_all_results(
            self._compute_client.list_vnic_attachments,
            compartment_id=self._compartment_id,
            instance_id=instance.id,
        ).data
        if not vnic_attachments:
            raise ProvisionError(f"No VNICs attached to {name_or_id}")

        vnic = self._network_client.get_vnic(vnic_attachments[0].vnic_id).data
        if not (hostname_label := vnic.hostname_label):
            return ""

        subnet = self._network_client.get_subnet(vnic.subnet_id).data
        if not (subnet_dns_label := subnet.dns_label):
            return ""

        vcn = self._network_client.get_vcn(subnet.vcn_id).data
        if not (vcn_dns_label := vcn.dns_label):
            return ""

        return f"{hostname_label}.{subnet_dns_label}.{vcn_dns_label}.oraclevcn.com"

    def convert_to_vm_instance(self, oci_instance: Instance, provisioner_ref) -> VmInstance:
        """Converts OCI SDK Instance model to SCT VmInstance."""
        # NOTE: transform the 'response' object into the instance one.
        if hasattr(oci_instance, "has_next_page") and hasattr(oci_instance, "data"):
            oci_instance = oci_instance.data
        try:
            public_ip = self.get_ip_address(oci_instance.id, public=True)
            private_ip = self.get_ip_address(oci_instance.id, public=False)
            private_dns_name = self.get_private_dns_name(oci_instance.id)
        except Exception as e:  # noqa: BLE001
            LOGGER.warning("Failed to detect the IP address(es): %s", e)
            public_ip = ""
            private_ip = ""
            private_dns_name = ""

        pricing_model = PricingModel.ON_DEMAND
        if oci_instance.preemptible_instance_config:
            pricing_model = PricingModel.SPOT

        # A Flex shape is sized at launch, so the bare shape name says nothing about its size.
        # Carry the OCPU count, as `oci_instance_type_*` and the instance catalog both spell it.
        instance_type = oci_instance.shape
        if oci_instance.shape_config and oci_instance.shape_config.ocpus and "Flex" in instance_type:
            instance_type = f"{instance_type}:{int(oci_instance.shape_config.ocpus)}"

        # Extract SCT metadata from tags if available
        tags = oci_instance.defined_tags or {}
        sct_tags = tags.get(TAG_NAMESPACE, {})
        user_name = sct_tags.get("ssh_user", "scyllaadm")
        ssh_key_name = sct_tags.get("ssh_key", "unknown")

        return VmInstance(
            name=oci_instance.display_name,
            region=OCI_REGION_NAMES_MAPPING.get(oci_instance.region.lower(), self._region),
            user_name=user_name,
            ssh_key_name=ssh_key_name,
            public_ip_address=public_ip,
            private_ip_address=private_ip,
            tags=sct_tags,
            pricing_model=pricing_model,
            image=oci_instance.image_id,
            creation_time=oci_instance.time_created,
            instance_type=instance_type,
            _provisioner=provisioner_ref,
            private_dns_name=private_dns_name,
        )

    def add_tags(self, name_or_id: str, tags: Dict[str, str]):
        inst = self._resolve_instance(name_or_id)
        if not inst:
            LOGGER.warning("Instance %s not found for tagging.", name_or_id)
            return
        current_tags = (inst.defined_tags or {}).get(TAG_NAMESPACE, {})
        current_tags.update(tags)
        details = oci.core.models.UpdateInstanceDetails(
            defined_tags={TAG_NAMESPACE: current_tags},
        )
        self._compute_client.update_instance(inst.id, details)

    def _instance_action(self, instance_id: str, action: str):
        self._compute_client.instance_action(instance_id, action, retry_strategy=OCI_INSTANCE_ACTION_RETRY_STRATEGY)

    def start(self, name_or_id: str, wait: bool = True):
        inst = self._resolve_instance(name_or_id)
        if inst:
            self._instance_action(inst.id, "START")
            if wait:
                self._wait_for_state(inst.id, Instance.LIFECYCLE_STATE_RUNNING)

    def stop(self, name_or_id: str, wait: bool = True):
        inst = self._resolve_instance(name_or_id)
        if inst:
            self._instance_action(inst.id, "STOP")
            if wait:
                self._wait_for_state(inst.id, Instance.LIFECYCLE_STATE_STOPPED)

    def reboot(self, name_or_id: str, wait: bool = True, hard: bool = False):
        """
        Reboots the instance using OCI native actions (SOFTRESET or RESET).
        This ensures that data on local NVMe storage (DenseIO shapes) is preserved,
        unlike STOP/START sequence which deallocates the instance and loses local data.
        """
        inst = self._resolve_instance(name_or_id)
        if inst:
            action = "RESET" if hard else "SOFTRESET"
            self._instance_action(inst.id, action)
            if wait:
                self._wait_for_state(inst.id, Instance.LIFECYCLE_STATE_RUNNING)

    def attach_secondary_vnics(
        self,
        oci_region: OciRegion,
        name_or_id: str,
        nic_count: int,
        display_name_prefix: str,
        nsg_id: str,
    ) -> None:
        """Attach secondary VNICs (nic_index 1..nic_count-1) to an existing instance.

        Each secondary VNIC is placed in a separate private subnet identified by nic_index.
        """
        instance = self._resolve_instance(name_or_id)
        if not instance:
            raise ProvisionError(f"Instance '{name_or_id}' not found for attaching secondary VNICs")

        existing_attachments = self.get_vnic_attachments(instance.id)
        existing_display_names = {a.display_name for a in existing_attachments}

        for nic_index in range(1, nic_count):
            vnic_display_name = f"{display_name_prefix}-nic{nic_index}"
            if vnic_display_name in existing_display_names:
                LOGGER.debug("Secondary VNIC '%s' already attached to '%s'", vnic_display_name, name_or_id)
                continue

            subnet = oci_region.subnet(public=False, nic_index=nic_index)
            if not subnet:
                subnet = oci_region.create_subnet(public=False, nic_index=nic_index)
            if not subnet:
                raise ProvisionError(
                    f"Failed to find/create private subnet for nic_index={nic_index} in region '{oci_region.region_name}'"
                )

            hostname_label = build_hostname_label(vnic_display_name, "nic")
            LOGGER.info(
                "Attaching secondary VNIC (nic_index=%d) to instance '%s' in subnet '%s'",
                nic_index,
                name_or_id,
                subnet.display_name,
            )
            attach_details = AttachVnicDetails(
                instance_id=instance.id,
                create_vnic_details=CreateVnicDetails(
                    subnet_id=subnet.id,
                    assign_public_ip=False,
                    assign_ipv6_ip=True,
                    assign_private_dns_record=True,
                    hostname_label=hostname_label,
                    display_name=vnic_display_name,
                    nsg_ids=[nsg_id],
                ),
                display_name=vnic_display_name,
                # nic_index is only valid for bare-metal shapes with multiple physical NICs
                **({"nic_index": nic_index} if instance.shape.startswith("BM.") else {}),
            )
            response = self._compute_client.attach_vnic(attach_details)
            # Wait for the VNIC attachment to reach ATTACHED state
            oci.wait_until(
                self._compute_client,
                self._compute_client.get_vnic_attachment(response.data.id),
                "lifecycle_state",
                "ATTACHED",
                max_wait_seconds=300,
            )
            LOGGER.info("Secondary VNIC (nic_index=%d) attached to '%s'", nic_index, name_or_id)

    def get_vnic_attachments(self, instance_id: str) -> list:
        """Get all VNIC attachments for an instance, sorted by nic_index."""
        attachments = oci.pagination.list_call_get_all_results(
            self._compute_client.list_vnic_attachments,
            compartment_id=self._compartment_id,
            instance_id=instance_id,
        ).data
        active = [a for a in attachments if a.lifecycle_state == "ATTACHED"]
        active.sort(key=lambda a: a.nic_index or 0)
        return active

    def get_vnic_details(self, vnic_id: str):
        """Get VNIC details (IP addresses, hostname, etc.)."""
        return self._network_client.get_vnic(vnic_id).data

    def get_vnic_ipv6_addresses(self, vnic_id: str) -> list[str]:
        """Get IPv6 addresses assigned to a VNIC via OCI API."""
        try:
            ipv6s = oci.pagination.list_call_get_all_results(
                self._network_client.list_ipv6s,
                vnic_id=vnic_id,
            ).data
            return [ipv6.ip_address for ipv6 in ipv6s if ipv6.ip_address]
        except oci.exceptions.ServiceError:
            return []

    def get_vnic_private_dns_name(self, vnic_id: str) -> str:
        """Build OCI private FQDN from a specific VNIC."""
        vnic = self._network_client.get_vnic(vnic_id).data
        if not (hostname_label := vnic.hostname_label):
            return ""
        subnet = self._network_client.get_subnet(vnic.subnet_id).data
        if not (subnet_dns_label := subnet.dns_label):
            return ""
        vcn = self._network_client.get_vcn(subnet.vcn_id).data
        if not (vcn_dns_label := vcn.dns_label):
            return ""
        return f"{hostname_label}.{subnet_dns_label}.{vcn_dns_label}.oraclevcn.com"
