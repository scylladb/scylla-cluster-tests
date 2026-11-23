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

from abc import ABC
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Dict, List

from invoke import Result

from sdcm.keystore import SSHKey
from sdcm.provision.user_data import UserDataObject
from sdcm.utils.vm_arch import VmArch
lazy from sdcm.kernel_panic_checker import BaseKernelPanicChecker  # only a type hint here


@dataclass
class DataDisk:
    type: str
    size: int
    iops: int = 0
    count: int = 1


@dataclass
class InstanceDefinition:
    name: str
    image_id: str
    type: str  # instance_type from yaml
    user_name: str
    ssh_key: SSHKey = field(repr=False)
    tags: Dict[str, str] = field(default_factory=dict)
    arch: VmArch = VmArch.X86
    root_disk_size: int | None = None
    root_disk_type: str | None = None
    data_disks: List[DataDisk] | None = None
    user_data: List[UserDataObject] | None = field(
        default_factory=list, repr=False
    )  # None when no cloud-init use at all
    use_public_ip: bool = False
    rack_index: int | None = None  # explicit rack index for rack-aware placement
    network_interfaces_count: int = 1


class ProvisionError(Exception):
    pass


class OperationPreemptedError(Exception):
    pass


class StuckVMProvisioningError(Exception):
    """Raised when one or more accepted VMs never finish provisioning.

    Stores the names of the stuck VMs so the provisioner can recreate only those
    nodes. It intentionally does not inherit from ``ProvisionError``.
    """

    def __init__(self, vm_names: List[str]):
        self.vm_names = vm_names
        super().__init__(f"VMs stuck during provisioning: {', '.join(vm_names)}")


class ProvisionUnrecoverableError(Exception):
    """Base class for provisioning failures that retrying cannot fix (e.g. zone capacity)."""


class ZoneResourcesExhaustedError(ProvisionUnrecoverableError):
    """Raised when the target availability zone has no capacity for the requested resources."""


class InstanceConfigurationError(ProvisionUnrecoverableError):
    """Raised when the requested instance configuration itself is invalid (e.g. a disk type the
    machine type does not support). Deliberately *not* a `ProvisionError`, so the provisioning
    retry in `sdcm.sct_provision.instances_provider` does not re-issue a request that can only
    fail again, in this or any other zone/region.
    """


class InstanceNameTakenError(InstanceConfigurationError):
    """Raised when GCE rejects a create because a VM with that name already exists.

    Names are unique across a project's zones, so a VM left over from an earlier attempt blocks the
    name in every zone and region: retrying the same request a few seconds later can only fail again.
    """


class ZeroQuotaError(InstanceConfigurationError):
    """Raised when the cloud rejects the request on a quota whose limit is 0 in the region.

    Unlike a quota that is used up, a zero limit is never freed by waiting or by another zone of
    the same region; only a quota grant or another region fixes it. It is an
    `InstanceConfigurationError` so that it fails at once: it is never retried, moved to another
    zone, sent to the on-demand last resort, or softened into a nemesis skip. GCE region fallback
    is the one place that acts on it, by moving the cluster to another region (see
    `sdcm.provision.gce.region_fallback.is_region_relocation_error`).
    """


class ProvisionerError(Exception):
    pass


class PricingModel(Enum):
    ON_DEMAND = "on_demand"
    SPOT = "spot"
    SPOT_FLEET = "spot_fleet"

    def is_spot(self) -> bool:
        return self is not PricingModel.ON_DEMAND


@dataclass
class VmInstance:
    name: str
    region: str
    user_name: str
    ssh_key_name: str
    public_ip_address: str | None
    private_ip_address: str
    tags: Dict[str, str]
    pricing_model: PricingModel
    image: str
    creation_time: datetime | None
    instance_type: str
    _provisioner: "Provisioner"
    private_dns_name: str | None = None

    def terminate(self, wait: bool = True) -> None:
        """Terminates VM instance.
        If wait is set to True, waits until deletion, otherwise, returns when termination
        was triggered.
        """
        self._provisioner.terminate_instance(self.name, wait=wait)

    def reboot(self, wait: bool = True, hard: bool = False) -> None:
        """Reboots the instance.
        If wait is set to True, waits until machine is up, otherwise, returns when reboot was triggered.
        """
        self._provisioner.reboot_instance(self.name, wait, hard)

    def add_tags(self, tags: Dict[str, str]) -> None:
        """Adds tags to the instance."""
        self._provisioner.add_instance_tags(self.name, tags)
        self.tags.update(tags)

    @property
    def availability_zone(self) -> str:
        return self._provisioner.availability_zone

    def run_command(self, command: str) -> Result:
        """Runs command on instance."""
        return self._provisioner.run_command(self.name, command)


class Provisioner(ABC):
    """Abstract class for instance (virtual machines) provisioner, cloud-provider and sct agnostic.
    Limits only to machines related to provided test_id.
    """

    # output characters one run_command() call returns, None when run_command() needs SSH:
    # the log collector reads logs through it in slices when SSH is down (`oob_runner_for()`)
    oob_chunk_size: int | None = None
    oob_max_chunks: int = 1
    # the end of a log the collector keeps
    oob_max_log_bytes: int = 8 * 1024 * 1024

    def __init__(self, test_id: str, region: str, availability_zone: str) -> None:
        self._test_id = test_id
        self._region = region
        self._az = availability_zone

    @property
    def test_id(self) -> str:
        return self._test_id

    @property
    def region(self) -> str:
        return self._region

    @property
    def availability_zone(self) -> str:
        return self._az

    @classmethod
    def discover_regions(cls, test_id: str) -> List["Provisioner"]:
        """Returns provisioner class instance for each region where resources exist."""
        raise NotImplementedError()

    def get_or_create_instance(
        self, definition: InstanceDefinition, pricing_model: PricingModel = PricingModel.SPOT
    ) -> VmInstance:
        """Create an instance specified by an InstanceDefinition.
        If instance already exists, returns it.
        """
        raise NotImplementedError()

    def get_or_create_instances(
        self, definitions: List[InstanceDefinition], pricing_model: PricingModel = PricingModel.SPOT
    ) -> List[VmInstance]:
        """Create a set of instances specified by a list of InstanceDefinition.
        If instances already exist, returns them.
        """
        raise NotImplementedError()

    def terminate_instance(self, name: str, wait: bool = False) -> None:
        """Terminate instance by name"""
        raise NotImplementedError()

    def reboot_instance(self, name: str, wait: bool, hard: bool = False) -> None:
        """Reboot instance by name."""
        raise NotImplementedError()

    def list_instances(self) -> List[VmInstance]:
        """List instances for given provisioner."""
        raise NotImplementedError()

    def cleanup(self, wait: bool = False) -> None:
        """Cleans up all the resources. If wait == True, waits till cleanup fully completes."""
        raise NotImplementedError()

    def add_instance_tags(self, name: str, tags: Dict[str, str]) -> None:
        """Adds tags to instance."""
        raise NotImplementedError()

    def run_command(self, name: str, command: str) -> Result:
        """Runs command on instance."""
        raise NotImplementedError()

    def was_reclaimed(self, name: str) -> bool:
        """True when the cloud took this spot instance back. Backends that cannot tell answer False."""
        return False

    def console_checker(self, name: str, logdir: str) -> "BaseKernelPanicChecker | None":
        """The backend's console checker for an instance, never started: its stop() saves the console once.

        For an instance whose SSH never came up, before any node object exists (SCT-1471).
        None when the backend reads no console through its provisioner.
        """
        return None


class ProvisionerFactory:
    def __init__(self) -> None:
        self._classes = {}

    def register_provisioner(self, backend: str, provisioner_class: Provisioner) -> None:
        self._classes[backend] = provisioner_class

    def create_provisioner(
        self, backend: str, test_id: str, region: str, availability_zone: str, **config
    ) -> Provisioner:
        """Creates provisioner for given backend, test_id and region and returns it."""
        provisioner = self._classes.get(backend)
        if not provisioner:
            raise ProvisionerError(
                f"No provisioner found for backend '{backend}'. "
                f"Register it with provisioner_factory.register_provisioner method."
            )
        return provisioner(test_id, region, availability_zone, **config)

    def discover_provisioners(self, backend: str, test_id: str, **config) -> List[Provisioner]:
        """Discovers regions where resources for given test_id are created.
        Returning provisioner class instance for each region.
        """
        provisioner = self._classes.get(backend)
        if not provisioner:
            raise ProvisionerError("Provisioner class was not registered for the '%s' backend" % backend)
        return provisioner.discover_regions(test_id, **config)


provisioner_factory = ProvisionerFactory()
