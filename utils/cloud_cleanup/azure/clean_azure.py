#!/usr/bin/env python3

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
# Copyright (c) 2024 ScyllaDB

import argparse
import os
from datetime import datetime, timezone
from typing import Callable


from sdcm.utils.azure_utils import AzureService
from sdcm.utils.log import setup_stdout_logger
from utils.cloud_cleanup import update_argus_resource_status, should_keep, get_keep_hours_from_tags, DEFAULT_KEEP_HOURS

LOGGER = setup_stdout_logger()
azure_service = AzureService()


def get_vm_creation_time(v_m, resource_group_name):
    try:
        creation_time_str = v_m.tags.get("creation_time", "") if v_m.tags else ""
        creation_time = datetime.fromisoformat(creation_time_str)
    except ValueError:
        LOGGER.info("Error parsing creation time tag of VM: %s", creation_time_str)
        # set creation time to now in instance.tags so next time will be processed properly
        creation_time = datetime.now(timezone.utc)
        tags = v_m.tags or {}
        tags.update({"creation_time": creation_time.isoformat(sep=" ", timespec="seconds")})
        try:
            azure_service.compute.virtual_machines.begin_update(
                resource_group_name,
                v_m.name,
                parameters={
                    "tags": tags,
                },
            )
        except Exception as exc:  # noqa: BLE001
            LOGGER.info(
                "Failed to update VM tags: %s in resource group: %s with exception: %s",
                v_m.name,
                resource_group_name,
                exc,
            )
    return creation_time


def get_rg_creation_time(resource_group):
    try:
        creation_time_str = resource_group.tags.get("creation_time", "") if resource_group.tags else ""
        creation_time = datetime.fromisoformat(creation_time_str)
    except ValueError:
        LOGGER.info("Error parsing creation time tag of RG: %s", creation_time_str)
        creation_time = datetime.now(timezone.utc)
        tags = resource_group.tags or {}
        tags.update({"creation_time": creation_time.isoformat(sep=" ", timespec="seconds")})
        resource_group.tags = tags
        try:
            azure_service.resource.resource_groups.create_or_update(resource_group.name, resource_group)
        except Exception as exc:  # noqa: BLE001
            LOGGER.info("Failed to update RG tags: %s with exception: %s", resource_group.name, exc)
    return creation_time


def get_keep_action(v_m) -> Callable:
    keep_action = v_m.tags.get("keep_action", "terminate").lower() if v_m.tags else "terminate"
    if not keep_action:
        keep_action = "terminate"
    return keep_action


def delete_virtual_machine(resource_group_name, vm_name, test_id, dry_run=False, tags=None, launch_time=None):
    if dry_run:
        LOGGER.info("[DRY RUN] Would delete VM: %s in resource group: %s", vm_name, resource_group_name)
    else:
        LOGGER.info("Deleting VM: %s in resource group: %s", vm_name, resource_group_name)
        try:
            azure_service.compute.virtual_machines.begin_delete(resource_group_name, vm_name)
        except Exception as exc:  # noqa: BLE001
            LOGGER.info(
                "Failed to delete VM: %s in resource group: %s with exception: %s", vm_name, resource_group_name, exc
            )
            return
        update_argus_resource_status(
            test_id=test_id, resource_name=vm_name, action="terminate", tags=tags, launch_time=launch_time
        )


def stop_virtual_machine(resource_group_name, vm_name, test_id, dry_run=False, tags=None, launch_time=None):
    if dry_run:
        LOGGER.info("[DRY RUN] Would stop VM: %s in resource group: %s", vm_name, resource_group_name)
    else:
        LOGGER.info("Stopping VM: %s in resource group: %s", vm_name, resource_group_name)
        try:
            azure_service.compute.virtual_machines.begin_deallocate(resource_group_name, vm_name, test_id)
        except Exception as exc:  # noqa: BLE001
            LOGGER.info(
                "Failed to stop VM: %s in resource group: %s with exception: %s", vm_name, resource_group_name, exc
            )
            return
        update_argus_resource_status(
            test_id=test_id, resource_name=vm_name, action="stop", tags=tags, launch_time=launch_time
        )


def delete_resource_group(resource_group_name, dry_run=False):
    if dry_run:
        LOGGER.info("[DRY RUN] Would delete resource group: %s", resource_group_name)
    else:
        LOGGER.info("Deleting resource group: %s", resource_group_name)
        try:
            azure_service.resource.resource_groups.begin_delete(resource_group_name)
        except Exception as exc:  # noqa: BLE001
            LOGGER.info("Failed to delete resource group: %s with exception: %s", resource_group_name, exc)


def resource_name(resource_id):
    return resource_id.rsplit("/", 1)[-1]


def delete_builder_vm(resource_group_name, v_m, dry_run=False, tags=None, launch_time=None):
    """Delete a builder VM with its NICs, their public IPs, and its OS disk; the group isn't deleted with them."""
    nics = [resource_name(nic.id) for nic in v_m.network_profile.network_interfaces]
    if dry_run:
        LOGGER.info("[DRY RUN] Would delete builder VM: %s, NICs %s and its disk", v_m.name, nics)
        return
    LOGGER.info("Deleting builder VM: %s in resource group: %s", v_m.name, resource_group_name)
    try:
        public_ips = [
            resource_name(ip_config.public_ip_address.id)
            for nic in nics
            for ip_config in azure_service.network.network_interfaces.get(resource_group_name, nic).ip_configurations
            if ip_config.public_ip_address
        ]
        azure_service.compute.virtual_machines.begin_delete(resource_group_name, v_m.name).wait()
        for nic in nics:
            azure_service.network.network_interfaces.begin_delete(resource_group_name, nic).wait()
        for public_ip in public_ips:
            azure_service.network.public_ip_addresses.begin_delete(resource_group_name, public_ip).wait()
        azure_service.compute.disks.begin_delete(resource_group_name, v_m.storage_profile.os_disk.name).wait()
    except Exception as exc:  # noqa: BLE001
        LOGGER.info("Failed to delete builder VM: %s with exception: %s", v_m.name, exc)
        return
    update_argus_resource_status(
        test_id="", resource_name=v_m.name, action="terminate", tags=tags, launch_time=launch_time
    )


def clean_builder_vms(resource_group_name, dry_run=False):
    """Delete the Jenkins builders whose numeric keep ran out; the plugin missed them. Their group is keep=alive."""
    for v_m in azure_service.compute.virtual_machines.list(resource_group_name):
        tags = v_m.tags or {}
        if tags.get("NodeType") != "builder" or not tags.get("keep", "").isdigit():
            continue
        vm_creation_time = get_vm_creation_time(v_m, resource_group_name)
        if not should_keep(creation_time=vm_creation_time, keep_hours=int(tags["keep"])):
            delete_builder_vm(resource_group_name, v_m, dry_run=dry_run, tags=tags, launch_time=vm_creation_time)


def clean_azure_instances(dry_run=False):
    resource_groups = []
    for resource_group in azure_service.resource.resource_groups.list():
        if (resource_group.tags or {}).get("keep", "") == "alive":
            if resource_group.name.startswith("SCT-builders-"):
                clean_builder_vms(resource_group.name, dry_run=dry_run)
        else:
            resource_groups.append(resource_group)
    for resource_group in resource_groups:
        LOGGER.info("Checking resource group: %s", resource_group.name)
        rg_creation_time = get_rg_creation_time(resource_group)
        if should_keep(creation_time=rg_creation_time, keep_hours=4):
            # skip resource group if is too young - someone might not yet provision anything there
            LOGGER.info("skip resource group: %s as it's too young", resource_group.name)
            continue
        clean_group = True
        vms_to_process = []
        for v_m in azure_service.compute.virtual_machines.list(resource_group.name):
            test_id = v_m.tags.get("TestId", "").lower() if v_m.tags else ""
            vm_creation_time = get_vm_creation_time(v_m, resource_group.name)
            if should_keep(
                creation_time=vm_creation_time,
                keep_hours=get_keep_hours_from_tags(v_m.tags if v_m.tags else {}),
            ):
                LOGGER.info("Keeping VM: %s in resource group: %s", v_m.name, resource_group.name)
                clean_group = False  # skip cleaning group if there's at least one VM to keep
            elif get_keep_action(v_m) == "terminate":
                vms_to_process.append((delete_virtual_machine, v_m.name, test_id, v_m.tags or {}, vm_creation_time))
            else:
                vms_to_process.append((stop_virtual_machine, v_m.name, test_id, v_m.tags or {}, vm_creation_time))
                clean_group = False  # skip cleaning group if there's at least one VM to stop

        if clean_group:
            delete_resource_group(resource_group.name, dry_run=dry_run)
            for _, vm_name, test_id, tags, launch_time in vms_to_process:
                update_argus_resource_status(
                    test_id=test_id, resource_name=vm_name, action="terminate", tags=tags, launch_time=launch_time
                )
        else:
            for action, vm_name, test_id, tags, launch_time in vms_to_process:
                action(resource_group.name, vm_name, test_id, dry_run=dry_run, tags=tags, launch_time=launch_time)


if __name__ == "__main__":
    arg_parser = argparse.ArgumentParser("azure_cleanup")
    arg_parser.add_argument(
        "--duration",
        type=int,
        help="duration to keep non-tagged instances running in hours",
        default=os.environ.get("DURATION", DEFAULT_KEEP_HOURS),
    )
    arg_parser.add_argument(
        "--dry-run",
        action=argparse.BooleanOptionalAction,
        help="do not stop or terminate anything",
        default=os.environ.get("DRY_RUN"),
    )

    args = arg_parser.parse_args()

    is_dry_run = bool(args.dry_run)

    if is_dry_run:
        LOGGER.error("'Dry run' mode on")

    clean_azure_instances(dry_run=is_dry_run)
