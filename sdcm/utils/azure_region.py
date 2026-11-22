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

from __future__ import annotations

import os
import enum
import logging
import binascii
from typing import TYPE_CHECKING
from functools import cached_property
from contextlib import suppress

from azure.core.exceptions import ResourceNotFoundError
from azure.mgmt.compute.models import TargetRegion
from azure.mgmt.network.models import (
    AddressSpace,
    NetworkInterface,
    NetworkInterfaceIPConfiguration,
    NetworkSecurityGroup,
    PublicIPAddress,
    PublicIPAddressSku,
    SecurityRule,
    Subnet,
    VirtualNetwork,
)

from sdcm.provision.azure.network_security_group_provider import inbound_tcp_rule
from sdcm.utils.azure_utils import AzureService
from sdcm.utils.builder_access import BUILDER_SSH_PORT, flatten_sources

if TYPE_CHECKING:
    from typing import Optional

    from azure.mgmt.compute.models import Gallery, GalleryImageVersion, VirtualMachine


LOGGER = logging.getLogger(__name__)


# Azure offers two main image types, generalized and specialized:
#   1) a generalized image is an image that requires setup to be completed on first boot. For example, on first boot
#      you set the hostname, admin user and other VM-specific configurations;
#   2) a specialize image is an image that are completely configured and not require VM and special parameters,
#      the platform will just turn the VM on.
#
# When you use a specialized image to create an instance you can't alter OS profile (i.e., can't set hostname and
# admin credentials)
#
# See https://docs.microsoft.com/en-us/azure/virtual-machines/linux/imaging#generalized-and-specialized for more.
#
# For SCT Runner image we use the specialized image type because we configure users and don't want to wipe out
# SSH keys we copied to the image during preparation step.
class AzureOsState(enum.Enum):
    GENERALIZED = "Generalized"
    SPECIALIZED = "Specialized"


def region_name_to_location(region_name: str) -> str:
    return region_name.lower().replace(" ", "")  # e.g., "East US" -> "eastus"


# All Azure resources (VMs, networks, public IPs, etc.) should be created in some Resource Group [1].
# Resource group requires to be created in some Azure region but it doesn't limit the region for resources it contains.
# Despite of that we create one resource group per region and use it for all SCT tests running in this region.
#
# Each region contains Virtual Network [2], Subnet [3] and Network Security Group [4].
# Network Security Group is associated with the Subnet and doesn't need to be associated with each Network Interface.
#
# For images we use Shared Image Gallery [5].  We create only one in East US region and will use it for all regions.
# But for images (they called Image Versions in Azure) we require for each region we use to be in the target regions.
#
# [1] https://docs.microsoft.com/en-us/azure/azure-resource-manager/management/overview#resource-groups
# [2] https://docs.microsoft.com/en-us/azure/virtual-network/virtual-networks-overview
# [3] https://docs.microsoft.com/en-us/azure/virtual-network/virtual-network-manage-subnet
# [4] https://docs.microsoft.com/en-us/azure/virtual-network/network-security-groups-overview#network-security-groups
# [5] https://docs.microsoft.com/en-us/azure/virtual-machines/shared-image-galleries
class AzureRegion:
    SCT_GALLERY_REGION = "eastus"
    SCT_RESOURCE_GROUP_NAME_PREFIX = "SCT_IMAGES"

    VIRTUAL_NETWORK_NAME_SUFFIX = "vnet"
    NETWORK_SECURITY_GROUP_NAME_SUFFIX = "nsg"
    PUBLIC_IP_ADDRESS_NAME_SUFFIX = "ip"
    NETWORK_INTERFACE_NAME_SUFFIX = "nic"
    IP_CONFIGURATION_NAME_SUFFIX = "ip-config"

    BUILDER_SUBNET_NAME = "builders"
    BUILDER_SUBNET_PREFIX = "10.0.1.0/24"
    BUILDER_NSG_NAME = "SCT-builder-nsg"

    def __init__(self, region_name: str, azure_service: AzureService | None = None) -> None:
        self.region_name = region_name
        self._azure_service = azure_service

    @cached_property
    def azure_service(self) -> AzureService:
        return self._azure_service or AzureService()

    @cached_property
    def location(self) -> str:
        return region_name_to_location(self.region_name)

    @cached_property
    def sct_gallery_location(self) -> str:
        return region_name_to_location(self.SCT_GALLERY_REGION)

    @cached_property
    def sct_resource_group_name(self) -> str:
        return f"{self.SCT_RESOURCE_GROUP_NAME_PREFIX}-{self.location}"

    @cached_property
    def sct_gallery_resource_group_name(self) -> str:
        return f"{self.SCT_RESOURCE_GROUP_NAME_PREFIX}-{self.sct_gallery_location}"

    @cached_property
    def sct_gallery_name(self) -> str:
        return self.SCT_RESOURCE_GROUP_NAME_PREFIX

    @cached_property
    def sct_network_security_group_name(self) -> str:
        return f"{self.sct_resource_group_name}-{self.NETWORK_SECURITY_GROUP_NAME_SUFFIX}"

    @cached_property
    def sct_virtual_network_name(self) -> str:
        return f"{self.sct_resource_group_name}-{self.VIRTUAL_NETWORK_NAME_SUFFIX}"

    @cached_property
    def sct_subnet_name(self) -> str:
        return "default"

    def common_parameters(self, location: Optional[str] = None, tags: Optional[dict] = None) -> dict:
        return {
            "location": location or self.location,
            "tags": tags or {},
        }

    def create_sct_resource_group(self, tags: Optional[dict] = None) -> None:
        LOGGER.info("Going to create SCT resource group...")
        resource_groups = self.azure_service.resource.resource_groups
        if resource_groups.check_existence(resource_group_name=self.sct_resource_group_name):
            LOGGER.info(
                "Resource group `%s' already exists in region `%s'", self.sct_resource_group_name, self.region_name
            )
            group = resource_groups.get(self.sct_resource_group_name)
            current = group.tags or {}
            if tags and not tags.items() <= current.items():
                LOGGER.info("Adding tags %s to resource group `%s'", tags, self.sct_resource_group_name)
                resource_groups.create_or_update(
                    resource_group_name=self.sct_resource_group_name,
                    parameters={"location": group.location, "tags": current | tags},
                )
            return
        self.azure_service.resource.resource_groups.create_or_update(
            resource_group_name=self.sct_resource_group_name,
            parameters=self.common_parameters(tags=tags),
        )

    @cached_property
    def sct_gallery(self) -> Gallery:
        return self.azure_service.compute.galleries.get(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
        )

    def create_sct_gallery(self, tags: Optional[dict] = None) -> None:
        LOGGER.info("Going to create SCT shared image gallery...")
        with suppress(ResourceNotFoundError):
            LOGGER.info("Gallery `%s' already exists", self.sct_gallery.name)
            return
        self.azure_service.compute.galleries.begin_create_or_update(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
            gallery=self.common_parameters(location=self.sct_gallery_location, tags=tags)
            | {"properties": {"description": "Shared Image Gallery for SCT"}},
        ).wait()

    @cached_property
    def sct_network_security_group(self) -> NetworkSecurityGroup:
        return self.azure_service.network.network_security_groups.get(
            resource_group_name=self.sct_resource_group_name,
            network_security_group_name=self.sct_network_security_group_name,
        )

    def create_sct_network_security_group(self, tags: Optional[dict] = None) -> None:
        LOGGER.info("Going to create SCT network security group...")
        with suppress(ResourceNotFoundError):
            LOGGER.info(
                "Network security group `%s' already exists in resource group `%s'",
                self.sct_network_security_group.name,
                self.sct_resource_group_name,
            )
            return
        self.azure_service.network.network_security_groups.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            network_security_group_name=self.sct_network_security_group_name,
            parameters=NetworkSecurityGroup(
                **self.common_parameters(tags=tags), security_rules=[inbound_tcp_rule("SSH", 22)]
            ),
        ).wait()

    @cached_property
    def sct_virtual_network(self) -> VirtualNetwork:
        return self.azure_service.network.virtual_networks.get(
            resource_group_name=self.sct_resource_group_name,
            virtual_network_name=self.sct_virtual_network_name,
        )

    def create_sct_virtual_network(self, tags: Optional[dict] = None) -> None:
        LOGGER.info("Going to create SCT virtual network...")
        with suppress(ResourceNotFoundError):
            LOGGER.info(
                "Virtual network `%s' already exists in resource group `%s'",
                self.sct_virtual_network.name,
                self.sct_resource_group_name,
            )
            return
        self.azure_service.network.virtual_networks.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            virtual_network_name=self.sct_virtual_network_name,
            parameters=VirtualNetwork(
                **self.common_parameters(tags=tags), address_space=AddressSpace(address_prefixes=["10.0.0.0/16"])
            ),
        ).wait()

    @cached_property
    def sct_subnet(self) -> Subnet:
        return self.azure_service.network.subnets.get(
            resource_group_name=self.sct_resource_group_name,
            virtual_network_name=self.sct_virtual_network_name,
            subnet_name=self.sct_subnet_name,
        )

    def create_sct_subnet(self) -> None:
        LOGGER.info("Going to create SCT subnet...")
        with suppress(ResourceNotFoundError):
            LOGGER.info(
                "Subnet `%s' already exists in network `%s'", self.sct_subnet.name, self.sct_virtual_network_name
            )
            return
        self.azure_service.network.subnets.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            virtual_network_name=self.sct_virtual_network_name,
            subnet_name=self.sct_subnet_name,
            subnet_parameters=Subnet(
                address_prefix="10.0.0.0/24",
                network_security_group=NetworkSecurityGroup(id=self.sct_network_security_group.id),
                default_outbound_access=True,  # newer network API versions make a new subnet private by default
            ),
        ).wait()

    def ensure_builder_network(self, sources: dict[str, list[str]]) -> None:
        """Create or update the Jenkins builder NSG and subnet.

        The NSG allows TCP 22 only from `sources` (see builder_access.py), on top of the Azure default
        rules (VNet traffic allowed, other internet inbound denied). Each run writes the full rule list,
        so stale rules go away.
        """
        rules = [
            SecurityRule(
                name=f"SSH-{role}-{index}",
                description=role,
                protocol="TCP",
                source_port_range="*",
                destination_port_range=str(BUILDER_SSH_PORT),
                source_address_prefix=cidr,
                destination_address_prefix="*",
                access="Allow",
                priority=300 + index,
                direction="Inbound",
            )
            for index, (cidr, role) in enumerate(flatten_sources(sources))
        ]
        LOGGER.info("Updating builder NSG `%s' with %d SSH sources", self.BUILDER_NSG_NAME, len(rules))
        nsg = self.azure_service.network.network_security_groups.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            network_security_group_name=self.BUILDER_NSG_NAME,
            parameters=NetworkSecurityGroup(location=self.location, security_rules=rules),
        ).result()
        LOGGER.info("Updating builder subnet `%s' (%s)", self.BUILDER_SUBNET_NAME, self.BUILDER_SUBNET_PREFIX)
        self.azure_service.network.subnets.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            virtual_network_name=self.sct_virtual_network_name,
            subnet_name=self.BUILDER_SUBNET_NAME,
            subnet_parameters=Subnet(
                address_prefix=self.BUILDER_SUBNET_PREFIX,
                network_security_group=NetworkSecurityGroup(id=nsg.id),
                default_outbound_access=True,
            ),
        ).wait()

    def create_public_ip_address(self, public_ip_address_name: str, tags: Optional[dict] = None) -> PublicIPAddress:
        return self.azure_service.network.public_ip_addresses.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            public_ip_address_name=public_ip_address_name,
            parameters=PublicIPAddress(
                **self.common_parameters(tags=tags),
                sku=PublicIPAddressSku(name="Standard"),
                public_ip_allocation_method="Static",
                public_ip_address_version="IPV4",
            ),
        ).result()

    def create_network_interface(
        self, network_interface_name: str, tags: Optional[dict] = None, create_public_ip_address: bool = True
    ) -> NetworkInterface:
        ip_configuration = NetworkInterfaceIPConfiguration(
            name=f"{network_interface_name}-{self.IP_CONFIGURATION_NAME_SUFFIX}",
            subnet=Subnet(id=self.sct_subnet.id),
        )
        if create_public_ip_address:
            ip_configuration.public_ip_address = PublicIPAddress(
                id=self.create_public_ip_address(
                    public_ip_address_name=f"{network_interface_name}-{self.PUBLIC_IP_ADDRESS_NAME_SUFFIX}",
                    tags=tags,
                ).id,
            )
        parameters = NetworkInterface(
            **self.common_parameters(tags=tags),
            ip_configurations=[ip_configuration],
            enable_accelerated_networking=True,
        )
        return self.azure_service.network.network_interfaces.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            network_interface_name=network_interface_name,
            parameters=parameters,
        ).result()

    def create_virtual_machine(
        self,
        vm_name: str,
        vm_size: str,
        image: dict[str, str],
        os_state: AzureOsState = AzureOsState.GENERALIZED,
        computer_name: Optional[str] = None,
        admin_username: Optional[str] = None,
        admin_public_key: Optional[str] = None,
        disk_size: Optional[int] = None,
        tags: Optional[dict] = None,
        create_public_ip_address: bool = True,
        spot: bool = False,
    ) -> VirtualMachine:
        if os_state is AzureOsState.GENERALIZED:
            assert admin_username and admin_public_key, "Need to provide login and public key for generalized image"
        return self.azure_service.compute.virtual_machines.begin_create_or_update(
            resource_group_name=self.sct_resource_group_name,
            vm_name=vm_name,
            parameters=self.common_parameters(tags=tags)
            | {
                "hardware_profile": {
                    "vm_size": vm_size,
                },
                "storage_profile": {
                    "image_reference": image,
                    "os_disk": {
                        "name": vm_name,
                        "os_type": "linux",
                        "caching": "ReadWrite",
                        "create_option": "FromImage",
                        "managed_disk": {
                            "storage_account_type": "StandardSSD_LRS",  # SSD
                        },
                    }
                    | (
                        {}
                        if disk_size is None
                        else {
                            "disk_size_gb": disk_size,
                        }
                    ),
                },
                "network_profile": {
                    "network_interfaces": [
                        {
                            "id": self.create_network_interface(
                                network_interface_name=f"{vm_name}-{self.NETWORK_INTERFACE_NAME_SUFFIX}",
                                tags=tags,
                                create_public_ip_address=create_public_ip_address,
                            ).id,
                        }
                    ],
                },
            }
            | (
                {}
                if os_state is AzureOsState.SPECIALIZED
                else {
                    "os_profile": {
                        "computer_name": computer_name or vm_name.replace(".", "-"),
                        "admin_username": admin_username,
                        "admin_password": binascii.hexlify(os.urandom(20)).decode(),
                        "linux_configuration": {
                            "disable_password_authentication": True,
                            "ssh": {
                                "public_keys": [
                                    {
                                        "path": f"/home/{admin_username}/.ssh/authorized_keys",
                                        "key_data": admin_public_key,
                                    }
                                ],
                            },
                        },
                    },
                }
            )
            | (
                {}
                if not spot
                else {
                    "priority": "Spot",  # possible values are "Regular", "Low", or "Spot"
                    "eviction_policy": "Deallocate",  # can be "Deallocate" or "Delete"
                    "billing_profile": {
                        "max_price": -1,  # -1 indicates the VM shouldn't be evicted for price reasons
                    },
                }
            ),
        ).result()

    def deallocate_virtual_machine(self, vm_name: str) -> None:
        self.azure_service.compute.virtual_machines.begin_deallocate(
            resource_group_name=self.sct_resource_group_name,
            vm_name=vm_name,
        ).wait()

    def create_gallery_image(
        self, gallery_image_name: str, os_state: AzureOsState, tags: Optional[dict] = None
    ) -> None:
        with suppress(ResourceNotFoundError):
            gallery_image = self.azure_service.compute.gallery_images.get(
                resource_group_name=self.sct_gallery_resource_group_name,
                gallery_name=self.sct_gallery_name,
                gallery_image_name=gallery_image_name,
            )
            LOGGER.info(
                "Gallery image `%s' already exists in the gallery `%s'", gallery_image.name, self.sct_gallery_name
            )
            return
        self.azure_service.compute.gallery_images.begin_create_or_update(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
            gallery_image_name=gallery_image_name,
            gallery_image=self.common_parameters(location=self.sct_gallery_location, tags=tags)
            | {
                "properties": {
                    "hyperVGeneration": "V2",
                    "identifier": {
                        "publisher": "ScyllaDB",
                        "offer": f"qa-{gallery_image_name}",
                        "sku": gallery_image_name,
                    },
                    "osState": os_state.value,
                    "osType": "Linux",
                },
            },
        ).wait()

    def get_gallery_image_version(
        self, gallery_image_name: str, gallery_image_version_name: str
    ) -> GalleryImageVersion:
        return self.azure_service.compute.gallery_image_versions.get(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
            gallery_image_name=gallery_image_name,
            gallery_image_version_name=gallery_image_version_name,
        )

    def create_gallery_image_version(
        self, gallery_image_name: str, gallery_image_version_name: str, source_id: str, tags: Optional[dict] = None
    ) -> None:
        self.azure_service.compute.gallery_image_versions.begin_create_or_update(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
            gallery_image_name=gallery_image_name,
            gallery_image_version_name=gallery_image_version_name,
            gallery_image_version=self.common_parameters(location=self.sct_gallery_location, tags=tags)
            | {
                "storage_profile": {
                    "source": {"virtual_machine_id": source_id},
                },
            },
        ).wait()

    def append_target_region_to_image_version(
        self, gallery_image_name: str, gallery_image_version_name: str, region_name: str
    ) -> None:
        gallery_image_version = self.get_gallery_image_version(
            gallery_image_name=gallery_image_name,
            gallery_image_version_name=gallery_image_version_name,
        )
        gallery_image_version.publishing_profile.target_regions.append(TargetRegion(name=region_name))
        self.azure_service.compute.gallery_image_versions.begin_update(
            resource_group_name=self.sct_gallery_resource_group_name,
            gallery_name=self.sct_gallery_name,
            gallery_image_name=gallery_image_name,
            gallery_image_version_name=gallery_image_version_name,
            gallery_image_version=gallery_image_version,
        ).wait()

    def configure(self, tags: Optional[dict] = None) -> None:
        LOGGER.info("Configuring `%s' region...", self.region_name)
        self.create_sct_resource_group(tags=tags)
        self.create_sct_network_security_group(tags=tags)
        self.create_sct_virtual_network(tags=tags)
        self.create_sct_subnet()
        LOGGER.info("Region `%s' configured successfully.", self.region_name)

        if self.location != self.sct_gallery_location:
            LOGGER.info("Going to configure `%s' region for Shared Image Gallery...", self.SCT_GALLERY_REGION)
            type(self)(region_name=self.SCT_GALLERY_REGION).configure(tags=tags)
        else:
            self.create_sct_gallery(tags=tags)
