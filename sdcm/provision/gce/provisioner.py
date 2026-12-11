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

"""Main GCE provisioner implementation."""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Dict, List

from google.cloud import compute_v1
from invoke import Result

from sdcm.keystore import KeyStore
from sdcm.provision.gce.disk_provider import DiskProvider
from sdcm.provision.gce.instance_provider import VirtualMachineProvider
from sdcm.provision.gce.network_provider import NetworkProvider
from sdcm.provision.gce.utils import normalize_instance_name
from sdcm.provision.provisioner import (
    InstanceDefinition,
    PricingModel,
    Provisioner,
    ProvisionError,
    VmInstance,
)
from sdcm.provision.user_data import UserDataBuilder
from sdcm.remote import RemoteCmdRunnerBase
from sdcm.utils.gce_utils import gce_instance_zone, get_gce_compute_instances_client, random_zone
lazy from sdcm.kernel_panic_checker import GCPKernelPanicChecker  # lazy: it imports boto3 and oci

LOGGER = logging.getLogger(__name__)


class GceProvisioner(Provisioner):
    """Provides API for VM provisioning in GCE cloud, tuned for Scylla QA."""

    def __init__(self, test_id: str, region: str, availability_zone: str, network_name: str, **config):
        """
        Initialize the GCE Provisioner.

        Args:
            test_id: Test ID for tagging resources
            region: GCE region (e.g., 'us-east1')
            availability_zone: GCE zone letter (e.g., 'b'), or comma-separated
                letters (e.g., 'a,b,c') to distribute nodes across AZs.
                If None/empty, a random zone is selected.
            network_name: VPC network name (from gce_network SCT parameter)
            **config: Additional configuration options
        """
        # Nodes are spread over every configured zone; which zone a node lands in is derived from its
        # rack - see `_zone_for_definition` - the same contract AWS implements with per-AZ subnets.
        self._zone_names = [f"{region}-{letter}" for letter in self._parse_zone_letters(region, availability_zone)]

        # The first zone is this provisioner's own AZ, used wherever a single zone is expected.
        super().__init__(test_id, region, self._zone_names[0])

        # Get GCE credentials
        credentials = KeyStore().get_gcp_credentials()
        self.project_id = credentials["project_id"]

        # One VM provider per zone: the GCE API is zone-scoped, so every instance operation has to be
        # issued against the zone the instance actually lives in.
        self._network_provider = NetworkProvider(self.project_id, network_name)
        self._vm_providers: Dict[str, VirtualMachineProvider] = {
            zone: self._make_vm_provider(zone) for zone in self._zone_names
        }

        # Cache for instances, and the zone each of them was found in
        self._cache: Dict[str, VmInstance] = {}
        self._instance_zones: Dict[str, str] = {}

        # Populate cache with existing instances from all zones
        for vm_provider in self._vm_providers.values():
            for gce_instance in vm_provider.list():
                try:
                    vm_instance = self._gce_instance_to_vm_instance(gce_instance)
                    self._cache[vm_instance.name] = vm_instance
                except Exception as exc:  # noqa: BLE001
                    LOGGER.warning("Failed to cache instance %s: %s", gce_instance.name, exc)

        LOGGER.debug(
            "Initialized GceProvisioner for test_id=%s, region=%s, zones=%s",
            test_id,
            region,
            self._zone_names,
        )

    @staticmethod
    def _cache_key(name: str) -> str:
        """Key an instance is tracked under: the name GCE gives it, which is the normalized one.

        A definition name can differ from it - anything outside [a-z0-9-] is replaced on creation,
        and a `user_prefix` may well carry a dot - so looking a definition up by its own name would
        never find the instance that was just created for it.
        """
        return normalize_instance_name(name)

    def _make_vm_provider(self, zone: str) -> VirtualMachineProvider:
        """Build a VM provider bound to one zone."""
        return VirtualMachineProvider(
            self.project_id,
            zone,
            self.test_id,
            DiskProvider(self.project_id, zone),
            self._network_provider,
        )

    @staticmethod
    def _parse_zone_letters(region: str, availability_zone: str) -> List[str]:
        """Zone letters to use: 'a,b,c' -> ['a', 'b', 'c']; when unset, one randomly picked zone."""
        letters = [letter.strip() for letter in (availability_zone or "").split(",") if letter.strip()]
        return letters or [random_zone(region)]

    def __str__(self):
        return f"{self.__class__.__name__}(region={self.region}, zone={self.availability_zone})"

    @property
    def zone(self) -> str:
        """Get the full zone name."""
        return self.availability_zone

    @property
    def availability_zones(self) -> List[str]:
        """Full names of every zone this provisioner places instances in."""
        return list(self._zone_names)

    def _zone_for_definition(self, definition: InstanceDefinition) -> str:
        """Zone an instance belongs to: its rack index, falling back to its node index.

        Placement is keyed on the node's identity and never on its position in the batch being
        provisioned, so a node lands in the same zone whether the cluster is created in one call or
        grown a node at a time, and a retry after a partial failure does not move the nodes around.
        """
        if len(self._zone_names) == 1:
            return self._zone_names[0]
        if definition.rack_index is not None:
            return self._zone_names[definition.rack_index % len(self._zone_names)]
        try:
            node_index = int(definition.tags.get("NodeIndex", 1))
        except TypeError, ValueError:
            LOGGER.warning(
                "Could not determine NodeIndex of instance %s, using zone %s", definition.name, self._zone_names[0]
            )
            return self._zone_names[0]
        return self._zone_names[(node_index - 1) % len(self._zone_names)]

    def _provider_for_instance(self, name: str) -> VirtualMachineProvider:
        """VM provider bound to the zone the instance lives in.

        An instance can sit outside the configured zones - runtime AZ fallback relocates one on a
        capacity error - so a provider for its own zone is created on demand. Sending the operation
        to the primary zone instead would either fail silently or hit the wrong instance.
        """
        zone = self._instance_zones.get(self._cache_key(name))
        if zone is None:
            LOGGER.warning(
                "Zone of instance %s is unknown, issuing the operation against %s", name, self.availability_zone
            )
            return self._vm_providers[self.availability_zone]
        if zone not in self._vm_providers:
            LOGGER.warning(
                "Instance %s lives in zone %s, outside the configured zones %s", name, zone, self._zone_names
            )
            self._vm_providers[zone] = self._make_vm_provider(zone)
        return self._vm_providers[zone]

    @classmethod
    def discover_regions(cls, test_id: str, **config) -> List["GceProvisioner"]:
        """
        Discover provisioners for each region where resources exist for the test.

        Args:
            test_id: Test ID to filter resources
            **config: Additional configuration

        Returns:
            List of GceProvisioner instances, one per zone holding resources of the test

        Note:
            This is a discovery/cleanup path, so each provisioner is built for a single zone: the
            zones of a multi-AZ cluster come back as separate single-zone provisioners rather than
            one provisioner covering them all. Every zone is still reachable, but a caller that
            expects one provisioner to span the whole cluster has to iterate all of them.
        """
        # Get GCE credentials
        credentials = KeyStore().get_gcp_credentials()
        project_id = credentials["project_id"]

        instances_client, _ = get_gce_compute_instances_client()

        # Find all zones with instances for this test
        zones_with_instances = set()

        # List instances in all zones (aggregated list)
        try:
            for zone, instances in instances_client.aggregated_list(project=project_id):
                if not zone.startswith("zones/"):
                    continue

                zone_name = zone.split("/")[-1]

                for instance in instances.instances:
                    # Check if instance belongs to this test
                    if instance.metadata and instance.metadata.items:
                        for item in instance.metadata.items:
                            if hasattr(item, "key") and hasattr(item, "value"):
                                if item.key == "TestId" and item.value == test_id:
                                    zones_with_instances.add(zone_name)
                                    break
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("Failed to discover regions: %s", exc)

        # Create provisioners for each zone
        provisioners = []
        for zone_name in zones_with_instances:
            # Split zone into region and zone letter
            # e.g., "us-east1-b" -> region="us-east1", zone="b"
            parts = zone_name.rsplit("-", 1)
            if len(parts) == 2:
                region, zone_letter = parts
                provisioners.append(cls(test_id, region, zone_letter, **config))

        return provisioners

    def get_or_create_instance(
        self, definition: InstanceDefinition, pricing_model: PricingModel = PricingModel.SPOT
    ) -> VmInstance:
        """
        Create an instance specified by an InstanceDefinition.

        Args:
            definition: Instance definition
            pricing_model: Pricing model (spot or on-demand)

        Returns:
            VmInstance object
        """
        return self.get_or_create_instances([definition], pricing_model)[0]

    def get_or_create_instances(
        self, definitions: List[InstanceDefinition], pricing_model: PricingModel = PricingModel.SPOT
    ) -> List[VmInstance]:
        """
        Create a set of instances specified by a list of InstanceDefinition.

        Each instance goes to the zone its rack maps to (`_zone_for_definition`). Instances sharing a
        zone are created in one call, in parallel.

        Args:
            definitions: List of instance definitions
            pricing_model: Pricing model (spot or on-demand)

        Returns:
            List of VmInstance objects, in the same order as `definitions`
        """
        # Separate cached from new, prepare user data
        vms_to_create, user_data_list = [], []
        for definition in definitions:
            if self._cache_key(definition.name) in self._cache:
                continue
            user_data = ""
            if definition.user_data:
                user_data = UserDataBuilder(user_data_objects=definition.user_data).build_user_data_yaml()
            vms_to_create.append(definition)
            user_data_list.append(user_data)

        if vms_to_create:
            # Group definitions by the zone they belong to
            zone_groups: Dict[str, List[tuple[InstanceDefinition, str]]] = {}
            for definition, user_data in zip(vms_to_create, user_data_list):
                zone_groups.setdefault(self._zone_for_definition(definition), []).append((definition, user_data))

            # Create instances in each zone
            for zone, group in zone_groups.items():
                zone_definitions = [definition for definition, _ in group]
                LOGGER.info(
                    "Creating %d instance(s) in zone %s: %s",
                    len(zone_definitions),
                    zone,
                    [definition.name for definition in zone_definitions],
                )
                gce_instances = self._vm_providers[zone].get_or_create(
                    definitions=zone_definitions,
                    pricing_model=pricing_model,
                    user_data_list=[user_data for _, user_data in group],
                    startup_script_list=[""] * len(zone_definitions),
                )
                for gce_instance in gce_instances:
                    vm_instance = self._gce_instance_to_vm_instance(gce_instance)
                    self._cache[vm_instance.name] = vm_instance

        # Callers zip the result with the definitions they passed in, so keep the requested order and
        # never return a short list - a missing instance would silently shift every pairing after it.
        if missing := [
            definition.name for definition in definitions if self._cache_key(definition.name) not in self._cache
        ]:
            raise ProvisionError(f"Provisioning did not return {len(missing)} requested instance(s): {missing}")
        return [self._cache[self._cache_key(definition.name)] for definition in definitions]

    def terminate_instance(self, name: str, wait: bool = False) -> None:
        """
        Terminate instance by name.

        Args:
            name: Instance name
            wait: Whether to wait for termination to complete
        """
        name = self._cache_key(name)
        self._provider_for_instance(name).delete(name, wait=wait)
        self._instance_zones.pop(name, None)
        if name in self._cache:
            del self._cache[name]

    def reboot_instance(self, name: str, wait: bool, hard: bool = False) -> None:
        """
        Reboot instance by name.

        Args:
            name: Instance name
            wait: Whether to wait for reboot to complete
            hard: Whether to perform a hard reboot
        """
        name = self._cache_key(name)
        self._provider_for_instance(name).reboot(name, wait=wait, hard=hard)
        # Invalidate cache
        if name in self._cache:
            del self._cache[name]

    def list_instances(self) -> List[VmInstance]:
        """
        List instances for given provisioner.

        Returns:
            List of VmInstance objects
        """
        return list(self._cache.values())

    def cleanup(self, wait: bool = False) -> None:
        """
        Clean up all resources for this test.

        Instances are deleted concurrently, so a waited cleanup (``wait=True``) does not serialize the
        slow per-instance deletions - all deletes are issued at once and awaited together.

        Args:
            wait: Whether to wait for each deletion to complete
        """
        LOGGER.info("Cleaning up instances for test %s in zones %s", self.test_id, self._zone_names)

        # Delete all cached instances concurrently (deletion is slow; serial wait=True would take minutes).
        instance_names = list(self._cache.keys())
        if instance_names:
            with ThreadPoolExecutor(max_workers=min(len(instance_names), 10)) as executor:
                futures = {executor.submit(self.terminate_instance, name, wait=wait): name for name in instance_names}
                for future in as_completed(futures):
                    try:
                        future.result()
                    except Exception as exc:  # noqa: BLE001
                        LOGGER.warning("Failed to terminate instance %s: %s", futures[future], exc)

        # Clear cache
        self._cache.clear()
        self._instance_zones.clear()
        for vm_provider in self._vm_providers.values():
            vm_provider.clear_cache()

        LOGGER.info("Cleanup completed for test %s", self.test_id)

    def add_instance_tags(self, name: str, tags: Dict[str, str]) -> None:
        """
        Add tags (labels) to instance.

        Args:
            name: Instance name
            tags: Tags to add
        """
        name = self._cache_key(name)
        self._provider_for_instance(name).add_tags(name, tags)

        # Update cache
        if name in self._cache:
            self._cache[name].tags.update(tags)

    def console_checker(self, name: str, logdir: str) -> GCPKernelPanicChecker:
        name = self._cache_key(name)
        return GCPKernelPanicChecker(
            node_name=name,
            instance_name=name,
            project=self.project_id,
            zone=self._instance_zones.get(name, self.availability_zone),
            logdir=logdir,
        )

    def run_command(self, name: str, command: str) -> Result:
        """
        Run command on instance.

        Args:
            name: Instance name
            command: Command to run

        Returns:
            Result object with command output
        """
        name = self._cache_key(name)
        if name not in self._cache:
            raise ProvisionError(f"Instance {name} not found in cache")

        vm_instance = self._cache[name]
        # Create SSH connection
        ssh_login_info = {
            "hostname": vm_instance.public_ip_address or vm_instance.private_ip_address,
            "user": vm_instance.user_name,
            "key_file": f"~/.ssh/{vm_instance.ssh_key_name}",
        }

        remoter = RemoteCmdRunnerBase.create_remoter(**ssh_login_info)
        return remoter.run(command)

    def _gce_instance_to_vm_instance(self, gce_instance: compute_v1.Instance) -> VmInstance:
        """
        Convert a GCE Instance to a VmInstance.

        Args:
            gce_instance: GCE Instance object

        Returns:
            VmInstance object
        """
        # Extract metadata tags
        tags = {}

        if gce_instance.metadata and gce_instance.metadata.items:
            for item in gce_instance.metadata.items:
                if hasattr(item, "key") and hasattr(item, "value"):
                    key = item.key or ""
                    value = item.value or ""
                else:
                    # Fallback for dict-like items
                    key = item.get("key", "") if isinstance(item, dict) else ""
                    value = item.get("value", "") if isinstance(item, dict) else ""

                # Skip special keys
                if key in ("ssh-keys", "block-project-ssh-keys", "startup-script", "user-data"):
                    continue

                tags[key] = value

        # Extract ssh_user and ssh_key from tags (similar to Azure provisioner)
        user_name = tags.pop("ssh_user", "")
        ssh_key_name = tags.pop("ssh_key", "")
        assert user_name, "ssh_user tag is required"
        assert ssh_key_name, "ssh_key tag is required"

        # Extract IP addresses
        public_ip = None
        private_ip = None

        if gce_instance.network_interfaces:
            interface = gce_instance.network_interfaces[0]
            private_ip = interface.network_i_p

            if interface.access_configs:
                public_ip = interface.access_configs[0].nat_i_p

        # Get machine type (extract simple name from full URL)
        instance_type = gce_instance.machine_type.split("/")[-1]

        # Get image (extract from boot disk)
        image = ""
        if gce_instance.disks:
            for disk in gce_instance.disks:
                if disk.boot and disk.source:
                    image = disk.source
                    break

        # Determine pricing model
        pricing_model = PricingModel.ON_DEMAND
        if gce_instance.scheduling:
            if gce_instance.scheduling.provisioning_model == "SPOT":
                pricing_model = PricingModel.SPOT

        # Get creation time - prefer instance property, fallback to tags (like Azure provisioner)
        creation_time = None
        if gce_instance.creation_timestamp:
            creation_time = datetime.fromisoformat(gce_instance.creation_timestamp.replace("Z", "+00:00"))
        elif "creation_time" in tags:
            creation_time = datetime.fromisoformat(tags.pop("creation_time")).replace(tzinfo=timezone.utc)

        # Remember where the instance lives: every GCE instance operation is zone-scoped
        if gce_instance.zone:
            self._instance_zones[gce_instance.name] = gce_instance_zone(gce_instance)

        return VmInstance(
            name=gce_instance.name,
            region=self.region,
            user_name=user_name,
            ssh_key_name=ssh_key_name,
            public_ip_address=public_ip,
            private_ip_address=private_ip,
            tags=tags,
            pricing_model=pricing_model,
            image=image,
            creation_time=creation_time,
            instance_type=instance_type,
            _provisioner=self,
        )
