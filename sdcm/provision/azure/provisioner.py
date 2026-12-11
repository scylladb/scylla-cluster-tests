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
# Copyright (c) 2022 ScyllaDB

import ipaddress
import logging
import string
import time
from datetime import datetime, timezone
from typing import Dict, List

from azure.core.exceptions import ResourceNotFoundError
from azure.mgmt.compute.models import VirtualMachine, VirtualMachinePriorityTypes
from azure.mgmt.network.models import NetworkInterface, PublicIPAddress
from azure.mgmt.resource.resources.models import ResourceGroup
from invoke import Result

from sdcm.provision.azure.ip_provider import IpAddressProvider
from sdcm.provision.azure.network_interface_provider import NetworkInterfaceProvider
from sdcm.provision.azure.network_security_group_provider import NetworkSecurityGroupProvider
from sdcm.provision.azure.resource_group_provider import ResourceGroupProvider
from sdcm.provision.azure.subnet_provider import SubnetProvider
from sdcm.provision.azure.virtual_machine_provider import (
    DEFAULT_STUCK_VM_POLL_INTERVAL,
    DEFAULT_STUCK_VM_TIMEOUT,
    VirtualMachineProvider,
)
from sdcm.provision.azure.virtual_network_provider import VirtualNetworkProvider
from sdcm.provision.network_configuration import DEFAULT_AZURE_SUBNET_NAME
from sdcm.provision.provisioner import (
    InstanceDefinition,
    OperationPreemptedError,
    PricingModel,
    Provisioner,
    ProvisionError,
    ProvisionUnrecoverableError,
    StuckVMProvisioningError,
    VmInstance,
)
from sdcm.provision.security import ScyllaOpenPorts
from sdcm.sct_events import Severity
from sdcm.sct_events.system import InstanceProvisionStuckEvent
from sdcm.utils.azure_utils import AzureService, max_network_interfaces
lazy from sdcm.kernel_panic_checker import AzureKernelPanicChecker  # lazy: it imports boto3 and oci

LOGGER = logging.getLogger(__name__)

DEFAULT_STUCK_VM_RECREATE_ATTEMPTS = 3
DEFAULT_STUCK_VM_TOTAL_TIMEOUT = 4500

# SCT carves one /24 per network interface out of the test VNet's first address prefix, and
# Azure itself caps a VM at 8 NICs, so anything above that cannot be provisioned in any case.
AZURE_SUPPORTED_NETWORK_INTERFACES = 8

# one out-of-band call takes 20-40 seconds; a VM without the agent would keep the call waiting
OOB_RUN_COMMAND_TIMEOUT = 300


class AzureProvisioner(Provisioner):
    """Provides api for VM provisioning in Azure cloud, tuned for Scylla QA."""

    # Run Command returns the last 4096 bytes of stdout, and one call takes 20-40 seconds.
    # A log's last 128 KB gzips to ~16K base64 characters: 6 slices, ~3 minutes per log.
    oob_chunk_size = 3000
    oob_max_chunks = 6
    oob_max_log_bytes = 128 * 1024

    def __init__(
        self, test_id: str, region: str, availability_zone: str, azure_service: AzureService = AzureService(), **config
    ):
        availability_zone = self._convert_az_to_zone(availability_zone)
        super().__init__(test_id, region, availability_zone)
        # NOTE: Enable Azure KMS by default, disable only if configured explicitly
        self._enable_azure_kms = not config.get("enterprise_disable_kms")
        # NIC specs of the test configuration, one per device index. Only creation needs them:
        # teardown discovers the NICs a VM actually has, so a provisioner built without a
        # configuration (discover_regions()) can still clean multi-NIC nodes up.
        self._network_interfaces = config.get("azure_network_interfaces") or [
            {"subnet": DEFAULT_AZURE_SUBNET_NAME, "public_ip": True, "ipv6": False, "public_ipv6": False}
        ]
        stuck_vm_timeout = config.get("azure_provision_stuck_vm_timeout")
        self._stuck_vm_timeout = stuck_vm_timeout if stuck_vm_timeout is not None else DEFAULT_STUCK_VM_TIMEOUT
        stuck_vm_recreate_attempts = config.get("azure_provision_stuck_vm_recreate_attempts")
        self._stuck_vm_recreate_attempts = (
            stuck_vm_recreate_attempts if stuck_vm_recreate_attempts is not None else DEFAULT_STUCK_VM_RECREATE_ATTEMPTS
        )
        stuck_vm_total_timeout = config.get("azure_provision_stuck_vm_total_timeout")
        self._stuck_vm_total_timeout = (
            stuck_vm_total_timeout if stuck_vm_total_timeout is not None else DEFAULT_STUCK_VM_TOTAL_TIMEOUT
        )
        self._azure_service: AzureService = azure_service
        self._cache: Dict[str, VmInstance] = {}
        LOGGER.debug("getting resources for %s...", self._resource_group_name)
        self._rg_provider = ResourceGroupProvider(
            self._resource_group_name, self._region, self._az, self._azure_service
        )
        self._network_sec_group_provider = NetworkSecurityGroupProvider(
            self._resource_group_name, self._region, self._azure_service
        )
        self._vnet_provider = VirtualNetworkProvider(
            self._resource_group_name, self._region, self._az, self._azure_service
        )
        self._subnet_provider = SubnetProvider(self._resource_group_name, self._azure_service)
        self._ip_provider = IpAddressProvider(self._resource_group_name, self._region, self._az, self._azure_service)
        self._nic_provider = NetworkInterfaceProvider(self._resource_group_name, self._region, self._azure_service)
        self._vm_provider = self._make_vm_provider()
        for v_m in self._vm_provider.list():
            try:
                self._cache[v_m.name] = self._vm_to_instance(v_m)
            except KeyError as exc:
                LOGGER.warning("Failed to cache %s instance. Probably is pending deletion. Error: %s", v_m.name, exc)

    def __str__(self):
        return f"{self.__class__.__name__}(region={self.region}, az={self.availability_zone})"

    def _make_vm_provider(self) -> VirtualMachineProvider:
        return VirtualMachineProvider(
            self._resource_group_name,
            self._region,
            self._az,
            self._enable_azure_kms,
            self._azure_service,
            _stuck_vm_timeout=self._stuck_vm_timeout,
            _stuck_vm_poll_interval=DEFAULT_STUCK_VM_POLL_INTERVAL,
        )

    @staticmethod
    def _convert_az_to_zone(availability_zone: str) -> str:
        """Azure uses numbers for availiability zones, while in tests we use letters.
        In case user provides letter instead of zone number, convert it to number.

        E.g.:
        a -> 1, b -> 2
        """
        if availability_zone and availability_zone in (chars := string.ascii_lowercase):
            return str(chars.find(availability_zone) + 1)
        return availability_zone

    @staticmethod
    def _get_az_from_name(resource_group: ResourceGroup) -> str:
        """Gets availability zone from name or return empty string if no az was used."""
        # this method should be removed when all supported branches support az
        if resource_group.name[-2] == "-":
            return resource_group.name[-1]
        else:
            return ""

    @classmethod
    def discover_regions(
        cls, test_id: str = "", regions: list = None, azure_service: AzureService = AzureService(), **kwargs
    ) -> List["AzureProvisioner"]:
        """Discovers provisioners for in each region for given test id.

        If test_id is not provided, it discovers all related to SCT provisioners.
        """
        all_resource_groups: List[ResourceGroup] = [
            rg
            for rg in azure_service.resource.resource_groups.list()
            if rg.name.startswith("SCT-") and (rg.location in regions if regions else True)
        ]
        if test_id:
            provisioner_params = [
                (test_id, rg.location, cls._get_az_from_name(rg), azure_service)
                for rg in all_resource_groups
                if test_id in rg.name
            ]
        else:
            # extract test_id from rg names where rg.name format is: SCT-<test_id>-<region>-<az>
            provisioner_params = [
                (test_id, rg.location, cls._get_az_from_name(rg), azure_service)
                for rg in all_resource_groups
                if (test_id := rg.name.split("SCT-")[-1][:36]) and len(test_id) == 36
            ]
        return [cls(*params) for params in provisioner_params]

    def get_or_create_instance(
        self, definition: InstanceDefinition, pricing_model: PricingModel = PricingModel.SPOT
    ) -> VmInstance:
        """Create virtual machine in provided region, specified by InstanceDefinition.

        Set definition.user_data to empty string when using specialized image.
        """
        return self.get_or_create_instances(definitions=[definition], pricing_model=pricing_model)[0]

    def get_or_create_instances(
        self, definitions: List[InstanceDefinition], pricing_model: PricingModel = PricingModel.SPOT
    ) -> List[VmInstance]:
        """Create a set of instances specified by a list of InstanceDefinition.
        If instances already exist, returns them.
        """
        definitions_to_provision = [definition for definition in definitions if definition.name not in self._cache]
        if definitions_to_provision:
            v_ms = self._provision_with_stuck_recreate(definitions_to_provision, pricing_model)
            v_ms_by_name = {v_m.name: v_m for v_m in v_ms}
            for definition in definitions_to_provision:
                self._cache[definition.name] = self._vm_to_instance(v_ms_by_name[definition.name])
        return [self._cache[definition.name] for definition in definitions]

    def _provision_with_stuck_recreate(
        self, definitions: List[InstanceDefinition], pricing_model: PricingModel
    ) -> List[VirtualMachine]:
        """Provision VMs and recover any that get stuck until the retry or time budget is exhausted.

        A stuck VM is one that Azure accepts but does not reach ``Succeeded`` within the per-VM
        timeout. In that case, the VM is deleted and created again on fresh capacity. Recovery stops
        when either the number of recreate attempt is reached or the total recovery deadline is reached,
        so SCT fails with a clear error instead of letting provisioning run until the Jenkins stage times out.
        """
        deadline = time.monotonic() + self._stuck_vm_total_timeout
        attempt = 0
        while True:
            try:
                return self._provision_resources(definitions, pricing_model, deadline=deadline)
            except OperationPreemptedError:
                self._reset_resource_providers()
                raise
            except StuckVMProvisioningError as exc:
                # do not start another recovery round unless it can finish within the total timeout
                budget_exhausted = time.monotonic() + self._stuck_vm_timeout > deadline
                if attempt >= self._stuck_vm_recreate_attempts or budget_exhausted:
                    if budget_exhausted:
                        reason = f"exceeding the {self._stuck_vm_total_timeout}s total recovery budget"
                    else:
                        reason = f"{self._stuck_vm_recreate_attempts} recovery attempts"
                    for vm_name in exc.vm_names:
                        InstanceProvisionStuckEvent(
                            vm_name=vm_name,
                            attempt=attempt,
                            provisioning_state="Creating",
                            message=f"giving up after {reason}",
                            severity=Severity.WARNING,
                        ).publish_or_dump(default_logger=LOGGER)
                    raise ProvisionUnrecoverableError(
                        f"Azure VM(s) {', '.join(exc.vm_names)} stuck in provisioning, giving up after {reason}"
                    ) from exc
                attempt += 1
                for vm_name in exc.vm_names:
                    InstanceProvisionStuckEvent(
                        vm_name=vm_name,
                        attempt=attempt,
                        provisioning_state="Creating",
                        message="recreating stuck VM on fresh capacity",
                        severity=Severity.NORMAL,
                    ).publish_or_dump(default_logger=LOGGER)
                    self._delete_stuck_node(vm_name)

    def _delete_stuck_node(self, name: str) -> None:
        """Delete a stuck VM and its network resources."""
        self._vm_provider.delete(name, wait=True)
        self._cache.pop(name, None)

        # enumerated off the NICs, so it has to be taken before they go - and deleted after, since
        # Azure refuses to delete a Public IP an ipConfiguration still references
        ip_addresses = self._public_ip_addresses(name)

        for nic in self._nic_provider.get_all(name):
            self._azure_service.network.network_interfaces.begin_delete(self._resource_group_name, nic.name).wait()
            self._nic_provider.delete(nic)

        for ip_address in ip_addresses:
            if getattr(ip_address, "id", None):
                try:
                    self._azure_service.network.public_ip_addresses.begin_delete(
                        self._resource_group_name, ip_address.name
                    ).wait()
                except ResourceNotFoundError:
                    pass
            self._ip_provider.delete(ip_address)

    def _provision_resources(
        self, definitions: List[InstanceDefinition], pricing_model: PricingModel, deadline: float | None = None
    ) -> List[VirtualMachine]:
        """Provision all Azure resources needed for the given VM definitions."""
        # validate before creating anything, so an impossible layout fails in seconds instead of
        # after a resource group, a VNet and a set of NICs already exist
        for definition in definitions:
            self._validate_network_interfaces_count(definition.type)

        self._rg_provider.get_or_create()
        sec_group_id = self._network_sec_group_provider.get_or_create(security_rules=ScyllaOpenPorts).id
        vnet = self._vnet_provider.get_or_create(ipv6=self._ipv6_enabled)
        vnet_name = vnet.name
        address_space = next(
            prefix for prefix in vnet.address_space.address_prefixes if ipaddress.ip_network(prefix).version == 4
        )

        subnet_ids = [
            self._subnet_provider.get_or_create(
                vnet_name,
                sec_group_id,
                subnet_name=interface["subnet"],
                index=index,
                ipv6=interface["ipv6"],
                address_space=address_space,
            ).id
            for index, interface in enumerate(self._network_interfaces)
        ]

        # A public address is only created for an interface configured to carry one, and only for a
        # node that asked for public access at all. An Azure IPv6 Public IP is billed, so an
        # interface without 'public_ipv6' gets a VNet-local address only.
        plans = {definition.name: [] for definition in definitions}
        for index, interface in enumerate(self._network_interfaces):
            for version, wanted in (("IPV4", interface["public_ip"]), ("IPV6", interface["public_ipv6"])):
                self._ip_provider.get_or_create(
                    instance_definitions=definitions if wanted else [], version=version, index=index
                )
            for definition in definitions:
                addresses = {}
                for version, key in (("IPV4", "public_ip"), ("IPV6", "public_ipv6")):
                    address = (
                        self._ip_provider.get(definition.name, version=version, index=index) if interface[key] else None
                    )
                    addresses[version.lower()] = getattr(address, "id", None)
                plans[definition.name].append(
                    {"interface": interface, "subnet_id": subnet_ids[index], "addresses": addresses}
                )

        names = [definition.name for definition in definitions]
        self._nic_provider.get_or_create(plans)
        nics_ids = [[nic.id for nic in self._nic_provider.get_all(name)] for name in names]
        return self._vm_provider.get_or_create(
            definitions=definitions, nics_ids=nics_ids, pricing_model=pricing_model, deadline=deadline
        )

    @property
    def _ipv6_enabled(self) -> bool:
        """True when any configured network interface asks for IPv6."""
        return any(interface["ipv6"] for interface in self._network_interfaces)

    def network_interfaces(self, name: str) -> List[NetworkInterface]:
        """Azure NICs of a VM, ordered by device index."""
        return self._nic_provider.get_all(name)

    def public_ip_address(self, name: str, version: str = "IPV4", index: int = 0) -> str | None:
        """Address of a Public IP of a VM, None when that NIC carries none of this family.

        The provisioner re-reads every Public IP it creates, so it holds the full resource - a NIC
        payload carries only a reference to it.
        """
        return self._ip_provider.get(name, version=version, index=index).ip_address

    def _public_ip_addresses(self, name: str) -> List[PublicIPAddress]:
        """Public IP resources of a VM, one per NIC that carries one.

        Derived from the NICs the VM actually has rather than from the test configuration, so it
        also covers a provisioner discovered without one. Resolve it *before* deleting those NICs:
        teardown drops them from the provider cache, and an already-emptied cache would report the
        VM as having no public IP at all.
        """
        addresses = []
        for nic in self._nic_provider.get_all(name):
            # the device index is read back off the NIC name rather than from the position in the
            # list: the two agree only while the indexes are contiguous
            index = self._nic_provider.get_nic_index(nic.name, name)
            for version in ("IPV4", "IPV6"):
                addresses.append(self._ip_provider.get(name, version=version, index=index))
        return addresses

    def _validate_network_interfaces_count(self, instance_type: str) -> None:
        """Reject a NIC count the VM size cannot carry, before the create call."""
        count = len(self._network_interfaces)
        if count <= 1:
            return

        if count > AZURE_SUPPORTED_NETWORK_INTERFACES:
            raise ProvisionError(
                f"{count} network interfaces were requested, but SCT supports at most "
                f"{AZURE_SUPPORTED_NETWORK_INTERFACES} on Azure. Use fewer 'nic' indexes in "
                f"'scylla_network_config'."
            )

        allowed = max_network_interfaces(instance_type, self._region, self._azure_service)
        if allowed is None:
            LOGGER.warning(
                "Azure does not report 'MaxNetworkInterfaces' for VM size '%s' in %s, "
                "cannot validate the requested %s network interfaces",
                instance_type,
                self._region,
                count,
            )
            return
        if count > allowed:
            raise ProvisionError(
                f"VM size '{instance_type}' supports at most {allowed} network interface(s), but {count} were "
                f"requested. Use fewer 'nic' indexes in 'scylla_network_config' or pick a larger VM size."
            )

    def _reset_resource_providers(self) -> None:
        """Rebuild IP/NIC/VM providers so they rediscover live resources (caches may be stale)."""
        self._ip_provider = IpAddressProvider(self._resource_group_name, self._region, self._az, self._azure_service)
        self._nic_provider = NetworkInterfaceProvider(self._resource_group_name, self._region, self._azure_service)
        self._vm_provider = self._make_vm_provider()

    def terminate_instance(self, name: str, wait: bool = True) -> None:
        """Terminates virtual machine, cleaning attached ip address and network interface."""
        instance = self._cache.get(name)
        if not instance:
            LOGGER.warning("Instance %s does not exist. Shouldn't have called it", name)
            return
        self._vm_provider.delete(name, wait=wait)
        del self._cache[name]
        ip_addresses = self._public_ip_addresses(name)  # enumerated off the NICs, so taken first
        for nic in self._nic_provider.get_all(name):
            self._nic_provider.delete(nic)
        for ip_address in ip_addresses:
            self._ip_provider.delete(ip_address)

    def reboot_instance(self, name: str, wait: bool, hard: bool = False) -> None:
        self._vm_provider.reboot(name, wait, hard)

    def list_instances(self) -> List[VmInstance]:
        """List virtual machines for given provisioner."""
        return list(self._cache.values())

    def cleanup(self, wait: bool = False) -> None:
        """Triggers delete of all resources."""
        tasks = []
        self._rg_provider.delete(wait)
        self._network_sec_group_provider.clear_cache()
        self._vnet_provider.clear_cache()
        self._subnet_provider.clear_cache()
        self._ip_provider.clear_cache()
        self._nic_provider.clear_cache()
        self._vm_provider.clear_cache()
        self._cache = {}
        if wait is True:
            LOGGER.info("Waiting for completion of all resources cleanup")
            for task in tasks:
                task.wait()

    def add_instance_tags(self, name: str, tags: Dict[str, str]) -> None:
        """Adds tags to instance."""
        LOGGER.info("Adding tags '%s' to intance '%s'...", tags, name)
        instance = self._vm_to_instance(self._vm_provider.add_tags(name, tags))
        self._cache[name] = instance
        LOGGER.info("Added tags '%s' to intance '%s'", tags, name)

    def was_reclaimed(self, name: str) -> bool:
        # SCT creates spot VMs with evictionPolicy=Delete: an evicted VM is being deleted, or is gone.
        try:
            v_m = self._azure_service.compute.virtual_machines.get(self._resource_group_name, name)
        except ResourceNotFoundError:
            return True
        return v_m.provisioning_state == "Deleting"

    def run_command(self, name: str, command: str) -> Result:
        """Runs command on instance. A VM without the agent (Scylla images mask it) would never answer."""
        return self._vm_provider.run_command(name, command, timeout=OOB_RUN_COMMAND_TIMEOUT)

    @property
    def _resource_group_name(self):
        name = f"SCT-{self._test_id}-{self._region}"
        if self._az:
            name += f"-{self._az}"
        return name

    @property
    def resource_group_name(self):
        """Public property to access resource group name."""
        return self._resource_group_name

    def console_checker(self, name: str, logdir: str) -> AzureKernelPanicChecker:
        return AzureKernelPanicChecker(
            node_name=name, vm_name=name, region=self._region, resource_group=self._resource_group_name, logdir=logdir
        )

    def _vm_to_instance(self, v_m: VirtualMachine) -> VmInstance:
        pub_address = self._ip_provider.get(v_m.name).ip_address
        nic = self._nic_provider.get(v_m.name)
        priv_address = nic.ip_configurations[0].private_ip_address
        tags = v_m.tags.copy()
        ssh_user = tags.pop("ssh_user", "")
        ssh_key = tags.pop("ssh_key", "")
        creation_time = (
            datetime.fromisoformat(tags.pop("creation_time")).replace(tzinfo=timezone.utc)
            if "creation_time" in tags
            else None
        )
        image = str(v_m.storage_profile.image_reference)
        pricing_model = self._get_pricing_model(v_m)
        instance_type = v_m.hardware_profile.vm_size

        return VmInstance(
            name=v_m.name,
            region=v_m.location,
            user_name=ssh_user,
            ssh_key_name=ssh_key,
            public_ip_address=pub_address,
            private_ip_address=priv_address,
            tags=tags,
            pricing_model=pricing_model,
            image=image,
            creation_time=creation_time,
            instance_type=instance_type,
            _provisioner=self,
        )

    @staticmethod
    def _get_pricing_model(v_m: VirtualMachine) -> PricingModel:
        try:
            priority = VirtualMachinePriorityTypes(v_m.priority)
        except ValueError:
            priority = VirtualMachinePriorityTypes.REGULAR
        if priority is VirtualMachinePriorityTypes.REGULAR:
            pricing_model = PricingModel.ON_DEMAND
        else:
            pricing_model = PricingModel.SPOT
        return pricing_model
