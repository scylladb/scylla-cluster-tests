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
# Copyright (c) 2025 ScyllaDB

"""Oracle Cloud Infrastructure (OCI) utility functions for SCT."""

from __future__ import annotations

import hashlib
import logging
import re
import time
from functools import (
    cache,
    cached_property,
)

import oci
from oci.compute_instance_agent import ComputeInstanceAgentClient
from oci.core import BlockstorageClient, ComputeClient, VirtualNetworkClient
from oci.core.models import Image, Instance, InstanceSourceViaImageDetails
from oci.exceptions import ServiceError
from oci.identity import IdentityClient
from oci.object_storage import ObjectStorageClient
from oci.work_requests import WorkRequestClient

from sdcm.keystore import KeyStore
from sdcm.utils.metaclasses import Singleton
from sdcm.utils.scylla_sha import scylla_sha_from_version, scylla_version_matches_sha, sha_selector
from sdcm.utils.vm_arch import VmArch

LOGGER = logging.getLogger(__name__)

# OCI refuses to create a boot volume smaller than this.
MIN_BOOT_VOLUME_SIZE_IN_GBS = 50

_OCI_RETRY_STRATEGY_KWARGS = dict(
    max_attempts_check=True,
    max_attempts=10,
    retry_max_wait_between_calls_seconds=60,
    retry_base_sleep_time_seconds=3,
    service_error_retry_on_any_5xx=True,
)
OCI_RETRY_STRATEGY = oci.retry.RetryStrategyBuilder(
    **_OCI_RETRY_STRATEGY_KWARGS,
    service_error_retry_config={429: []},
).get_retry_strategy()

# For power actions (START, STOP, RESET, ...) on an instance, retry a 409 as well.
# OCI rejects a power action with "409 Conflict: instance is currently being modified" while another
# operation on the instance runs, e.g. a console history capture by the kernel panic checker.
# Only the "Conflict" code: "IncorrectState" (e.g. a terminating instance) does not clear, so a retry only delays the error.
# It is safe: the SDK sends the same opc-retry-token on each retry, so OCI runs the action only once.
OCI_INSTANCE_ACTION_RETRY_STRATEGY = oci.retry.RetryStrategyBuilder(
    **_OCI_RETRY_STRATEGY_KWARGS,
    service_error_retry_config={409: ["Conflict"], 429: []},
).get_retry_strategy()

# Suppress verbose OCI SDK logging
logging.getLogger("oci").setLevel(logging.WARNING)


def vmarch_to_oci(arch: VmArch) -> str:
    """Convert VmArch enum to OCI architecture format.

    Args:
        arch: VmArch enum value

    Returns:
        OCI architecture string (x86_64 or aarch64)

    Raises:
        ValueError: If architecture is not supported
    """
    if arch is VmArch.X86:
        return "x86_64"
    elif arch is VmArch.ARM:
        return "aarch64"
    else:
        raise ValueError(f"Unsupported architecture: {arch}")


_OCI_ARM_SHAPE_RE = re.compile(r"\.Standard\.A\d+\.", re.IGNORECASE)


def get_arch_from_oci_shape(shape: str | None) -> VmArch:
    if shape and _OCI_ARM_SHAPE_RE.search(shape):
        return VmArch.ARM
    return VmArch.X86


# Supported OCI regions for SCT
SUPPORTED_REGIONS = [
    "us-ashburn-1",
    "us-phoenix-1",
    "eu-frankfurt-1",
]


@cache
def get_oci_config() -> dict:
    """Get OCI configuration from keystore.

    Returns a dict suitable for use with OCI SDK clients.
    """
    creds = KeyStore().get_oci_credentials()
    return {
        "tenancy": creds["tenancy"],
        "user": creds["user"],
        "fingerprint": creds["fingerprint"],
        "key_content": creds["key_content"],
        "region": creds["region"],
    }


@cache
def get_oci_compartment_id() -> str:
    """Get the default compartment ID from keystore."""
    creds = KeyStore().get_oci_credentials()
    return creds["compartment_id"]


class OciService(metaclass=Singleton):
    """Singleton service class for OCI operations, similar to AzureService."""

    @cached_property
    def oci_credentials(self) -> dict[str, str]:
        return KeyStore().get_oci_credentials()

    @cached_property
    def compartment_id(self) -> str:
        return self.oci_credentials["compartment_id"]

    @cached_property
    def tenancy_id(self) -> str:
        return self.oci_credentials["tenancy"]

    @cached_property
    def config(self) -> dict:
        return get_oci_config()

    def get_compute_client(self, region: str | None = None) -> ComputeClient:
        """Get Compute client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return ComputeClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_compute_instance_agent_client(self, region: str | None = None) -> ComputeInstanceAgentClient:
        """Get Compute Instance Agent client (Run Command) for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return ComputeInstanceAgentClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_identity_client(self, region: str | None = None) -> IdentityClient:
        """Get Identity client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return IdentityClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_network_client(self, region: str | None = None) -> VirtualNetworkClient:
        """Get Virtual Network client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return VirtualNetworkClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_object_storage_client(self, region: str | None = None) -> ObjectStorageClient:
        """Get Object Storage client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return ObjectStorageClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_block_storage_client(self, region: str | None = None) -> BlockstorageClient:
        """Get Block Storage client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return BlockstorageClient(config, retry_strategy=OCI_RETRY_STRATEGY)

    def get_work_request_client(self, region: str | None = None) -> WorkRequestClient:
        """Get Work Request client for specified region."""
        config = self.config.copy()
        if region:
            config["region"] = region
        return WorkRequestClient(config, retry_strategy=OCI_RETRY_STRATEGY)


def get_availability_domains(compartment_id: str, region: str | None = None) -> list[str]:
    """Get list of availability domain names for a compartment/region.

    Args:
        compartment_id: The compartment OCID
        region: OCI region name

    Returns:
        List of availability domain names (e.g., ["Uocm:US-ASHBURN-AD-1", ...])
    """
    identity_client = OciService().get_identity_client(region=region)
    ads = identity_client.list_availability_domains(compartment_id=compartment_id).data
    return [ad.name for ad in ads]


def resolve_availability_domain(compartment_id: str, short_name: str, region: str | None = None) -> str:
    """Resolve short availability domain name to full name.

    Args:
        compartment_id: The compartment OCID
        short_name: Short name like "AD-1", "AD-2", "AD-3" or "1", "2", "3"
        region: OCI region name

    Returns:
        Full availability domain name (e.g., "Uocm:US-ASHBURN-AD-1")

    Raises:
        ValueError: If the short name cannot be resolved
    """
    ads = get_availability_domains(compartment_id, region)

    # Normalize short_name - accept "AD-1", "ad-1", "1", etc.
    short_name = short_name.upper().replace("AD-", "").strip()

    for ad in ads:
        # AD names typically end with "-AD-1", "-AD-2", etc.
        if ad.upper().endswith(f"-AD-{short_name}") or ad.upper().endswith(f"-{short_name}"):
            return ad

    # If only one AD exists (some regions), return it
    if len(ads) == 1:
        return ads[0]

    raise ValueError(f"Could not resolve availability domain '{short_name}' in region. Available: {ads}")


def get_platform_image_ocid(
    compartment_id: str,
    region: str | None = None,
    operating_system: str = "Oracle Linux",
    version: str = "8",
    shape: str | None = None,
    arch: VmArch = VmArch.X86,
) -> str:
    """Get the latest platform image OCID for the specified OS and version.

    Args:
        compartment_id: The compartment OCID (used for API call context)
        region: OCI region name
        operating_system: OS name as recognized by OCI (e.g. "Oracle Linux", "Canonical Ubuntu")
        version: OS version string (e.g. "8", "9", "24.04")
        shape: OCI shape name to filter compatible images (e.g. "VM.DenseIO.E5.Flex")

    Returns:
        OCID of the latest matching platform image

    Raises:
        ValueError: If no matching image is found
    """
    compute_client = OciService().get_compute_client(region=region)

    kwargs = {
        "compartment_id": compartment_id,
        "operating_system": operating_system,
        "operating_system_version": version,
        "sort_by": "TIMECREATED",
        "sort_order": "DESC",
        "lifecycle_state": "AVAILABLE",
    }
    if shape:
        kwargs["shape"] = shape

    images = oci.pagination.list_call_get_all_results_generator(
        compute_client.list_images,
        yield_mode="record",
        **kwargs,
    )

    want_arm = arch is VmArch.ARM
    matching_images = []
    while current_image := next(images, None):
        current_image_name = current_image.display_name.lower()
        is_arm_image = "aarch64" in current_image_name or "arm" in current_image_name
        if is_arm_image == want_arm:
            matching_images.append(current_image)
    if not matching_images:
        shape_msg = f" compatible with shape {shape}" if shape else ""
        raise ValueError(
            f"No {operating_system} {version} {vmarch_to_oci(arch)} image{shape_msg} found in region {region}"
        )

    latest_image = matching_images[0]
    LOGGER.info(
        "Found %d images. Pick latest %s %s image: %s (OCID: %s)",
        len(matching_images),
        operating_system,
        version,
        latest_image.display_name,
        latest_image.id,
    )
    return latest_image.id


def get_ubuntu_image_ocid(
    compartment_id: str,
    region: str | None = None,
    version: str = "24.04",
    arch: VmArch = VmArch.X86,
) -> str:
    """Get the latest Ubuntu image OCID for the specified region.

    Args:
        compartment_id: The compartment OCID (used for API call context)
        region: OCI region name
        version: Ubuntu version (default: "24.04")
        arch: VM architecture to filter by

    Returns:
        OCID of the latest Ubuntu image

    Raises:
        ValueError: If no matching image is found
    """
    return get_platform_image_ocid(
        compartment_id=compartment_id,
        region=region,
        operating_system="Canonical Ubuntu",
        version=version,
        arch=arch,
    )


def list_instances_oci(
    tags_dict: dict | None = None,
    region_name: str | None = None,
    compartment_id: str | None = None,
    running: bool = False,
    verbose: bool = True,
) -> list[Instance]:
    """List OCI instances with optional tag filtering.

    Args:
        tags_dict: Dict of freeform tags to filter by
        region_name: OCI region to search. If None, searches all supported regions.
        compartment_id: Compartment to search. If None, uses default from config.
        running: If True, only return running instances
        verbose: If True, log progress information

    Returns:
        List of OCI Instance objects matching the criteria
    """
    if compartment_id is None:
        compartment_id = get_oci_compartment_id()

    regions = [region_name] if region_name else SUPPORTED_REGIONS
    all_instances = []

    for region in regions:
        if verbose:
            LOGGER.info("Listing OCI instances in region '%s'...", region)
        try:
            compute_client = OciService().get_compute_client(region=region)
            kwargs = {"lifecycle_state": "RUNNING"} if running else {}
            region_instances = list(
                oci.pagination.list_call_get_all_results_generator(
                    compute_client.list_instances, yield_mode="record", compartment_id=compartment_id, **kwargs
                )
            )
            all_instances.extend(region_instances)
            if verbose:
                LOGGER.debug("Found %d instances in region '%s'", len(region_instances), region)
        except oci.exceptions.ServiceError as exc:
            LOGGER.warning("Failed to list instances in region '%s': %s", region, exc.message)

    if tags_dict:
        all_instances = filter_oci_by_tags(tags_dict=tags_dict, instances=all_instances)
    if verbose:
        LOGGER.info("Found total of %d OCI instances", len(all_instances))

    return all_instances


def get_oci_instance_ips(instance: Instance) -> tuple[str | None, str]:
    """Return the (public, private) IP of the primary VNIC of an OCI instance.

    `Instance.region` is a short key (`iad`, `phx`) for the oldest regions, so map it to the full name.
    """
    region = oci.regions.REGIONS_SHORT_NAMES.get(instance.region, instance.region)
    attachments = oci.pagination.list_call_get_all_results(
        OciService().get_compute_client(region=region).list_vnic_attachments,
        compartment_id=instance.compartment_id,
        instance_id=instance.id,
    ).data
    network_client = OciService().get_network_client(region=region)
    vnics = [network_client.get_vnic(a.vnic_id).data for a in attachments if a.lifecycle_state == "ATTACHED"]
    if not (vnic := next((v for v in vnics if v.is_primary), None)):
        raise ValueError(f"No attached primary VNIC on OCI instance {instance.display_name}")
    return vnic.public_ip, vnic.private_ip


def filter_oci_by_tags(tags_dict: dict, instances: list[Instance], tag_namespace: str = "sct") -> list[Instance]:
    """Filter OCI instances by defined tags within a specific namespace.

    Args:
        tags_dict: Dict of tag key-value pairs to match.
        instances: List of OCI Instance objects.
        tag_namespace: The tag namespace to search within. Defaults to "sct".

    Returns:
        Filtered list of instances that match all specified tags
    """
    if not tags_dict:
        return instances
    filtered_instances = []
    for instance in instances:
        defined_tags = instance.defined_tags or {}
        tags = defined_tags.get(tag_namespace, {})
        for tag_k, tag_v in tags_dict.items():
            if tag_k not in tags:
                break
            if isinstance(tag_v, list):
                if tags[tag_k] not in tag_v:
                    break
            elif tags[tag_k] != tag_v:
                break
        else:
            filtered_instances.append(instance)
    return filtered_instances


def oci_keep_action(resource_tags: dict) -> str:
    """Return normalized keep action for OCI resource tags.

    Empty keep_action is treated as "terminate" for backward compatibility.
    """
    keep_action = (resource_tags.get("keep_action") or "terminate").lower()
    return keep_action if keep_action else "terminate"


def is_oci_volume_attached_conflict(exc: Exception) -> bool:
    """Return True when OCI rejects delete due to an attached volume."""
    if not isinstance(exc, ServiceError):
        return False
    return exc.status == 409 and exc.code == "Conflict" and "attached" in (exc.message or "").lower()


def delete_oci_volume_with_retry(
    block_storage_client,
    volume_id: str,
    volume_name: str,
    region: str,
    logger: logging.Logger,
    max_attempts: int = 60,
    retry_wait_sec: int = 5,
) -> None:
    """Delete OCI block volume with retries for transient attach conflicts."""
    for attempt in range(1, max_attempts + 1):
        try:
            block_storage_client.delete_volume(volume_id)
            logger.info("Deleted OCI block volume %s (id: %s)", volume_name, volume_id)
            return
        except Exception as exc:  # noqa: BLE001
            if is_oci_volume_attached_conflict(exc) and attempt < max_attempts:
                logger.info(
                    "OCI block volume %s (id: %s) in region %s is still attached, retrying in %ss (%d/%d)",
                    volume_name,
                    volume_id,
                    region,
                    retry_wait_sec,
                    attempt,
                    max_attempts,
                )
                time.sleep(retry_wait_sec)
                continue
            if is_oci_volume_attached_conflict(exc):
                logger.warning(
                    "Skipping OCI block volume %s (id: %s) in region %s: still attached after %d attempts",
                    volume_name,
                    volume_id,
                    region,
                    max_attempts,
                )
                return
            logger.error("Failed to delete OCI block volume %s (id: %s): %s", volume_name, volume_id, exc)
            return


def oci_public_addresses(
    instance: Instance, compute_client: ComputeClient, network_client: VirtualNetworkClient
) -> list[str]:
    """Get public IP addresses for an OCI instance.

    Args:
        instance: OCI Instance object
        compute_client: OCI Compute client
        network_client: OCI Virtual Network client

    Returns:
        List of public IP addresses
    """
    public_ips = []

    try:
        # Get VNIC attachments for the instance
        vnic_attachments = compute_client.list_vnic_attachments(
            compartment_id=instance.compartment_id,
            instance_id=instance.id,
        ).data

        for vnic_attachment in vnic_attachments:
            if vnic_attachment.lifecycle_state != "ATTACHED":
                continue

            vnic = network_client.get_vnic(vnic_id=vnic_attachment.vnic_id).data
            if vnic.public_ip:
                public_ips.append(vnic.public_ip)

    except oci.exceptions.ServiceError as exc:
        LOGGER.warning("Failed to get public IPs for instance %s: %s", instance.id, exc.message)

    return public_ips


def oci_private_addresses(
    instance: Instance, compute_client: ComputeClient, network_client: VirtualNetworkClient
) -> list[str]:
    """Get private IP addresses for an OCI instance.

    Args:
        instance: OCI Instance object
        compute_client: OCI Compute client
        network_client: OCI Virtual Network client

    Returns:
        List of private IP addresses
    """
    private_ips = []

    try:
        vnic_attachments = compute_client.list_vnic_attachments(
            compartment_id=instance.compartment_id,
            instance_id=instance.id,
        ).data

        for vnic_attachment in vnic_attachments:
            if vnic_attachment.lifecycle_state != "ATTACHED":
                continue

            vnic = network_client.get_vnic(vnic_id=vnic_attachment.vnic_id).data
            if vnic.private_ip:
                private_ips.append(vnic.private_ip)

    except oci.exceptions.ServiceError as exc:
        LOGGER.warning("Failed to get private IPs for instance %s: %s", instance.id, exc.message)

    return private_ips


def wait_for_instance_state(
    compute_client: ComputeClient,
    instance_id: str,
    target_state: str,
    timeout: int = 600,
    poll_interval: int = 10,
) -> Instance:
    """Wait for an OCI instance to reach a specific lifecycle state.

    Args:
        compute_client: OCI Compute client
        instance_id: Instance OCID
        target_state: Target lifecycle state (e.g., "RUNNING", "STOPPED", "TERMINATED")
        timeout: Maximum time to wait in seconds
        poll_interval: Time between status checks in seconds

    Returns:
        The instance in the target state

    Raises:
        TimeoutError: If the instance doesn't reach the target state within timeout
    """
    start_time = time.time()

    while time.time() - start_time < timeout:
        instance = compute_client.get_instance(instance_id=instance_id).data
        LOGGER.debug("Instance %s state: %s (waiting for %s)", instance_id, instance.lifecycle_state, target_state)

        if instance.lifecycle_state == target_state:
            return instance

        if instance.lifecycle_state == "TERMINATED" and target_state != "TERMINATED":
            raise RuntimeError(f"Instance {instance_id} was terminated unexpectedly")

        time.sleep(poll_interval)

    raise TimeoutError(f"Instance {instance_id} did not reach state '{target_state}' within {timeout}s")


def wait_for_image_state(
    compute_client: ComputeClient,
    image_id: str,
    target_state: str = "AVAILABLE",
    timeout: int = 1800,
    poll_interval: int = 30,
) -> Image:
    """Wait for an OCI image to reach a specific lifecycle state.

    Args:
        compute_client: OCI Compute client
        image_id: Image OCID
        target_state: Target lifecycle state (default: "AVAILABLE")
        timeout: Maximum time to wait in seconds (default: 30 minutes)
        poll_interval: Time between status checks in seconds

    Returns:
        The image in the target state

    Raises:
        TimeoutError: If the image doesn't reach the target state within timeout
    """
    start_time = time.time()

    while time.time() - start_time < timeout:
        image = compute_client.get_image(image_id=image_id).data
        LOGGER.debug("Image %s state: %s (waiting for %s)", image_id, image.lifecycle_state, target_state)

        if image.lifecycle_state == target_state:
            return image

        if image.lifecycle_state in ("DELETED", "DISABLED"):
            raise RuntimeError(f"Image {image_id} is in unexpected state: {image.lifecycle_state}")

        time.sleep(poll_interval)

    raise TimeoutError(f"Image {image_id} did not reach state '{target_state}' within {timeout}s")


def wait_for_work_request(
    work_request_client: WorkRequestClient,
    work_request_id: str,
    operation_name: str,
    timeout: int = 3600,
    poll_interval: int = 30,
) -> None:
    """Wait for a work request to complete.

    Args:
        work_request_client: OCI Work Request client
        work_request_id: Work request OCID
        operation_name: Description of the operation for logging
        timeout: Maximum time to wait in seconds (default: 1 hour)
        poll_interval: Time between status checks in seconds

    Raises:
        RuntimeError: If the work request fails
        TimeoutError: If the work request doesn't complete within timeout
    """
    LOGGER.info("Waiting for %s (Work Request ID: %s)...", operation_name, work_request_id)
    start_time = time.time()
    consecutive_errors = 0
    max_consecutive_errors = 5

    while time.time() - start_time < timeout:
        try:
            work_request = work_request_client.get_work_request(work_request_id=work_request_id).data

            # Reset error counter on successful request
            consecutive_errors = 0

            if work_request.status == "SUCCEEDED":
                LOGGER.info("%s completed successfully.", operation_name)
                return

            if work_request.status == "FAILED":
                raise RuntimeError(f"{operation_name} failed. Work Request ID: {work_request_id}")

            LOGGER.debug("%s in progress (status: %s)...", operation_name, work_request.status)

        except (oci.exceptions.RequestException, oci.exceptions.ServiceError) as exc:
            consecutive_errors += 1
            # Extract just the error type for cleaner logging
            error_type = type(exc).__name__
            LOGGER.warning(
                "Network error (%s) while checking work request status (attempt %d/%d). Will retry...",
                error_type,
                consecutive_errors,
                max_consecutive_errors,
            )

            if consecutive_errors >= max_consecutive_errors:
                LOGGER.error("Too many consecutive errors while waiting for %s", operation_name)
                raise

            # Use a shorter sleep on error to retry sooner
            time.sleep(min(poll_interval, 10))
            continue

        time.sleep(poll_interval)

    raise TimeoutError(f"{operation_name} did not complete within {timeout}s")


def wait_for_object_storage_work_request(
    os_client: ObjectStorageClient,
    work_request_id: str,
    operation_name: str,
    timeout: int = 7200,
    poll_interval: int = 30,
) -> None:
    """Wait for an Object Storage work request to complete.

    Args:
        os_client: OCI Object Storage client
        work_request_id: Work request OCID
        operation_name: Description of the operation for logging
        timeout: Maximum time to wait in seconds (default: 2 hours)
        poll_interval: Time between status checks in seconds

    Raises:
        RuntimeError: If the work request fails
        TimeoutError: If the work request doesn't complete within timeout
    """
    LOGGER.info("Waiting for %s (Work Request ID: %s)...", operation_name, work_request_id)
    start_time = time.time()
    consecutive_errors = 0
    max_consecutive_errors = 5

    while time.time() - start_time < timeout:
        try:
            work_request = os_client.get_work_request(work_request_id=work_request_id).data

            # Reset error counter on successful request
            consecutive_errors = 0

            if work_request.status in ("COMPLETED", "SUCCEEDED"):
                LOGGER.info("%s completed successfully.", operation_name)
                return

            if work_request.status == "FAILED":
                raise RuntimeError(f"{operation_name} failed. Work Request ID: {work_request_id}")

            LOGGER.debug("%s in progress (status: %s)...", operation_name, work_request.status)

        except (oci.exceptions.RequestException, oci.exceptions.ServiceError) as exc:
            consecutive_errors += 1
            # Extract just the error type for cleaner logging
            error_type = type(exc).__name__
            LOGGER.warning(
                "Network error (%s) while checking work request status (attempt %d/%d). Will retry...",
                error_type,
                consecutive_errors,
                max_consecutive_errors,
            )

            if consecutive_errors >= max_consecutive_errors:
                LOGGER.error("Too many consecutive errors while waiting for %s", operation_name)
                raise

            # Use a shorter sleep on error to retry sooner
            time.sleep(min(poll_interval, 10))
            continue

        time.sleep(poll_interval)

    raise TimeoutError(f"{operation_name} did not complete within {timeout}s")


def create_bucket_if_missing(
    os_client: ObjectStorageClient,
    bucket_name: str,
    compartment_id: str,
    namespace: str,
) -> None:
    """Create an Object Storage bucket if it doesn't exist.

    Args:
        os_client: OCI Object Storage client
        bucket_name: Name of the bucket
        compartment_id: Compartment OCID
        namespace: Object Storage namespace

    Raises:
        ServiceError: If bucket creation fails for reasons other than already existing
    """
    LOGGER.info("Checking if bucket '%s' exists...", bucket_name)
    try:
        os_client.get_bucket(namespace_name=namespace, bucket_name=bucket_name)
        LOGGER.info("Bucket '%s' already exists.", bucket_name)
    except ServiceError as exc:
        if exc.status == 404:
            LOGGER.info("Bucket '%s' does not exist. Creating it...", bucket_name)
            create_bucket_details = oci.object_storage.models.CreateBucketDetails(
                name=bucket_name,
                compartment_id=compartment_id,
                public_access_type="NoPublicAccess",
            )
            os_client.create_bucket(namespace_name=namespace, create_bucket_details=create_bucket_details)
            LOGGER.info("  Bucket '%s' created successfully.", bucket_name)
        else:
            raise


def export_image_to_object_storage(
    compute_client: ComputeClient,
    work_request_client: WorkRequestClient,
    os_client: ObjectStorageClient,
    image_id: str,
    bucket_name: str,
    namespace: str,
    object_name: str,
) -> None:
    """Export an OCI image to Object Storage.

    Args:
        compute_client: OCI Compute client
        work_request_client: OCI Work Request client
        os_client: OCI Object Storage client
        image_id: Image OCID to export
        bucket_name: Destination bucket name
        namespace: Object Storage namespace
        object_name: Name for the exported object

    Raises:
        ServiceError: If export fails
    """
    # Check if already exported
    LOGGER.info("Checking if image export already exists in bucket %s...", bucket_name)
    try:
        os_client.head_object(namespace_name=namespace, bucket_name=bucket_name, object_name=object_name)
        LOGGER.info("  Image export already exists. Skipping export.")
        return
    except ServiceError as exc:
        if exc.status != 404:
            raise
        LOGGER.info("Image object not found. Proceeding with export.")

    # Ensure image is in a valid state for export
    LOGGER.info("Waiting for source image to be in a valid state for export...")
    image = compute_client.get_image(image_id=image_id).data
    if image.lifecycle_state not in ("AVAILABLE", "EXPORTING"):
        wait_for_image_state(compute_client=compute_client, image_id=image_id, target_state="AVAILABLE")

    # Export the image
    LOGGER.info("Exporting image to Object Storage...")
    export_details = oci.core.models.ExportImageViaObjectStorageTupleDetails(
        bucket_name=bucket_name,
        namespace_name=namespace,
        object_name=object_name,
        export_format="QCOW2",
    )

    response = compute_client.export_image(image_id=image_id, export_image_details=export_details)
    work_request_id = response.headers["opc-work-request-id"]
    wait_for_work_request(work_request_client, work_request_id, "Image Export")


def copy_object_to_region(
    os_client: ObjectStorageClient,
    namespace: str,
    source_bucket: str,
    source_object_name: str,
    dest_region: str,
    dest_bucket: str,
    dest_object_name: str,
) -> None:
    """Copy an Object Storage object to another region.

    Args:
        os_client: OCI Object Storage client (from source region)
        namespace: Object Storage namespace
        source_bucket: Source bucket name
        source_object_name: Source object name
        dest_region: Destination region name
        dest_bucket: Destination bucket name
        dest_object_name: Destination object name

    Raises:
        ServiceError: If copy fails
    """
    LOGGER.info("Copying object to %s...", dest_region)
    copy_details = oci.object_storage.models.CopyObjectDetails(
        source_object_name=source_object_name,
        destination_region=dest_region,
        destination_namespace=namespace,
        destination_bucket=dest_bucket,
        destination_object_name=dest_object_name,
    )

    try:
        response = os_client.copy_object(
            namespace_name=namespace, bucket_name=source_bucket, copy_object_details=copy_details
        )
        work_request_id = response.headers["opc-work-request-id"]
        wait_for_object_storage_work_request(os_client, work_request_id, "Cross-region Copy")
    except ServiceError as exc:
        if "InsufficientServicePermissions" in str(exc):
            LOGGER.error("Cross-region copy failed due to insufficient permissions.")
            LOGGER.error(
                "You may need to create IAM policies to allow object storage service to manage objects across regions."
            )
        raise


def import_image_from_object_storage(
    compute_client: ComputeClient,
    compartment_id: str,
    image_name: str,
    bucket_name: str,
    namespace: str,
    object_name: str,
    defined_tags: dict | None = None,
) -> Image:
    """Import an image from Object Storage.

    Args:
        compute_client: OCI Compute client
        compartment_id: Compartment OCID
        image_name: Display name for the imported image
        bucket_name: Source bucket name
        namespace: Object Storage namespace
        object_name: Source object name
        defined_tags: Optional tags to apply to the image

    Returns:
        The imported image

    Raises:
        ServiceError: If import fails
    """
    LOGGER.info("Importing image from Object Storage...")

    import_details = oci.core.models.CreateImageDetails(
        compartment_id=compartment_id,
        display_name=image_name,
        image_source_details=oci.core.models.ImageSourceViaObjectStorageTupleDetails(
            source_type="objectStorageTuple",
            bucket_name=bucket_name,
            namespace_name=namespace,
            object_name=object_name,
            source_image_type="QCOW2",
        ),
        defined_tags=defined_tags or {},
    )

    response = compute_client.create_image(create_image_details=import_details)
    new_image_id = response.data.id
    LOGGER.info("Image import started. New Image OCID: %s", new_image_id)

    # Wait for import to complete
    image = wait_for_image_state(compute_client=compute_client, image_id=new_image_id, target_state="AVAILABLE")
    LOGGER.info("Image imported successfully: %s", new_image_id)

    return image


def is_shape_available(shape_name: str, region: str) -> bool:
    shape_name = shape_name.split(":", maxsplit=1)[0]
    compute_client = OciService().get_compute_client(region=region)
    shapes = oci.pagination.list_call_get_all_results_generator(
        compute_client.list_shapes,
        yield_mode="record",
        compartment_id=get_oci_compartment_id(),
    )
    while current_shape := next(shapes, None):
        if current_shape.shape == shape_name:
            return True
    return False


def get_image_tags(region: str, image_id: str, tag_namespace: str) -> dict:
    compute_client = OciService().get_compute_client(region=region)
    image = compute_client.get_image(image_id=image_id)
    return image.data.defined_tags.get(tag_namespace, {})


def build_hostname_label(name: str, default_hostname: str = "node") -> str:
    """Build an RFC-compliant and deterministic hostname label for OCI VNICs."""
    hostname = re.sub(r"[^a-z0-9-]", "-", name.lower())
    hostname = re.sub(r"-+", "-", hostname).strip("-")
    if not hostname:
        hostname = default_hostname
    if hostname[0].isdigit() or hostname.isdigit():
        hostname = f"n-{hostname}"
    checksum = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    suffix = f"-{checksum}"
    max_base_len = 63 - len(suffix)
    hostname = hostname[:max_base_len].strip("-") or default_hostname
    return f"{hostname}{suffix}"


def build_image_source_details(
    image_id: str, root_disk_size_gb: int | None, name: str = ""
) -> InstanceSourceViaImageDetails:
    """Pair an image with an explicit boot volume size.

    `LaunchInstanceDetails' has no root disk field, so a bare `image_id' makes OCI size the boot volume
    from the image itself and silently drop whatever root disk size was configured. OCI also refuses
    anything under `MIN_BOOT_VOLUME_SIZE_IN_GBS', so a smaller request is raised to that floor rather
    than failing the launch.
    """
    requested_gb = root_disk_size_gb or MIN_BOOT_VOLUME_SIZE_IN_GBS
    boot_volume_size_in_gbs = max(requested_gb, MIN_BOOT_VOLUME_SIZE_IN_GBS)
    if boot_volume_size_in_gbs != requested_gb:
        LOGGER.info(
            "Requested %sG root disk%s is under the OCI %sG boot volume minimum, using the minimum",
            requested_gb,
            f" for '{name}'" if name else "",
            MIN_BOOT_VOLUME_SIZE_IN_GBS,
        )
    return InstanceSourceViaImageDetails(image_id=image_id, boot_volume_size_in_gbs=boot_volume_size_in_gbs)


def _get_images(region: str | None = None):
    """Get OCI images available in the test compartment."""
    compartment_id = get_oci_compartment_id()
    compute_client = OciService().get_compute_client(region=region)
    return oci.pagination.list_call_get_all_results_generator(
        compute_client.list_images,
        yield_mode="record",
        compartment_id=compartment_id,
        lifecycle_state="AVAILABLE",
        sort_by="TIMECREATED",
        sort_order="DESC",
    )


def get_scylla_images_by_branch(
    branch: str,
    region: str | None = None,
    arch: VmArch = VmArch.X86,
) -> list:
    """Get OCI Scylla images filtered by branch tag.

    Args:
        branch: Branch specifier, e.g. "master:latest", "branch-2024.1:all", or "master:bedcc69" (Scylla SHA)
        region: OCI region. If None, uses config default.
        arch: VM architecture to filter by.

    Returns:
        List of OCI Image objects matching the criteria.
    """
    branch_name, selector = branch.split(":", 1)
    sha = sha_selector(selector)
    filtered_images = []
    for img in _get_images(region=region):
        if img.display_name.startswith("debug-") or "-debug-" in img.display_name:
            continue
        tags = (img.defined_tags or {}).get("scylla", {})
        if tags.get("branch") != branch_name:
            continue
        if tags.get("arch") and tags.get("arch") != vmarch_to_oci(arch):
            continue
        if tags.get("build_mode") and tags.get("build_mode") != "release":
            continue
        if sha and not scylla_version_matches_sha(tags.get("scylla_version"), sha):
            continue
        filtered_images.append(img)

    if selector != "all":
        filtered_images = filtered_images[:1]

    rows = []
    for img in filtered_images:
        tags = (img.defined_tags or {}).get("scylla", {})
        rows.append(
            [
                "OCI",
                img.display_name,
                img.id,
                str(img.time_created.strftime("%Y-%m-%dT%H:%M:%S") if img.time_created else "N/A"),
                scylla_sha_from_version(tags.get("scylla_version")) or "N/A",
                tags.get("arch", "N/A"),
                tags.get("scylla_version", "N/A"),
            ]
        )
    return rows


def get_scylla_images_by_version(
    version: str,
    region: str | None = None,
    arch: VmArch = VmArch.X86,
) -> list[list[str]]:
    """List OCI Scylla images filtered by version.

    Args:
        version: Scylla version string, e.g. "2026.1.0"
        region: OCI region. If None, uses config default.
        arch: VM architecture to filter by.

    Returns:
        List of rows: [Backend, Name, ImageId, CreationDate, ScyllaVersion]
    """
    rows = []
    for img in _get_images(region=region):
        if img.display_name.startswith("debug-") or "-debug-" in img.display_name:
            continue
        tags = (img.defined_tags or {}).get("scylla", {})
        scylla_version = tags.get("scylla_version", "")
        if version != "all" and version not in img.display_name and not scylla_version.startswith(version):
            continue
        if tags.get("arch") and tags.get("arch") != vmarch_to_oci(arch):
            continue
        rows.append(
            [
                "OCI",
                img.display_name,
                img.id,
                str(img.time_created.strftime("%Y-%m-%dT%H:%M:%S") if img.time_created else "N/A"),
                scylla_version or "N/A",
            ]
        )
    return rows


SECONDARY_VNICS_SCRIPT_PATH = "/usr/local/sbin/sct-configure-secondary-vnics.sh"
SECONDARY_VNICS_SERVICE = "sct-secondary-vnics"

# OCI does not configure secondary VNICs in the guest OS at all: addresses, routes and source-based
# policy routing rules all have to be installed by hand, or else replies sourced from a secondary
# VNIC address leave through the primary VNIC default route and get dropped.
# Everything is resolved from IMDS at runtime, so one script works for all the nodes and can safely
# re-run after a reboot or an interface restart.
#
# Source-based policy routing is the method Oracle officially recommends for secondary VNICs:
# https://docs.oracle.com/en-us/iaas/Content/Network/Tasks/managingVNICs.htm
#
# Arguments: $1 - number of VNICs to expect in IMDS, $2 - private IPv4 address of the primary VNIC.
SECONDARY_VNICS_SCRIPT = r"""#!/bin/bash
# auto-generated by SCT - addresses and policy routing for secondary OCI VNICs
set -euo pipefail

EXPECTED_VNICS="${1:?number of expected VNICs is required}"
PRIMARY_IP="${2:?private IP of the primary VNIC is required}"

# --retry-all-errors also retries connection failures during early boot, but needs curl >= 7.71
RETRY_ALL_ERRORS=$(curl --retry-all-errors --version >/dev/null 2>&1 && echo --retry-all-errors || true)

imds_fetch() {
    curl -sf --connect-timeout 10 --retry 5 --retry-max-time 60 $RETRY_ALL_ERRORS \
        -H "Authorization: Bearer Oracle" http://169.254.169.254/opc/v2/vnics/
}

# IMDS may lag behind the OCI API after a VNIC attachment, so wait until all the VNICs show up.
# A failing fetch and an unparsable payload are both retried, but neither may be swallowed forever:
# configuring only a subset of the VNICs leaves the node half-broken in a way that surfaces much
# later, as a confusing connectivity or streaming failure.
METADATA=""
for _attempt in $(seq 1 30); do
    if ! METADATA=$(imds_fetch); then
        echo "IMDS query failed, retrying" >&2
    elif ! VNIC_COUNT=$(echo "$METADATA" | python3 -c "import json,sys; print(len(json.load(sys.stdin)))"); then
        echo "IMDS returned an unparsable VNIC list, retrying" >&2
    elif [ "$VNIC_COUNT" -ge "$EXPECTED_VNICS" ]; then
        break
    else
        echo "IMDS reports $VNIC_COUNT of $EXPECTED_VNICS VNIC(s), retrying" >&2
    fi
    METADATA=""
    sleep 2
done
if [ -z "$METADATA" ]; then
    echo "IMDS did not return a usable VNIC list for all the $EXPECTED_VNICS VNIC(s) after 30 attempts" >&2
    exit 1
fi

echo "$METADATA" | python3 -c '
import json, subprocess, sys

expected_vnics, primary_ip = int(sys.argv[1]), sys.argv[2]
vnics = json.load(sys.stdin)
failures = []


def run(*command):
    # Run an "ip" command, recording anything but a success as a failure.
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        failures.append(" ".join(command) + ": " + (result.stderr.strip() or str(result.returncode)))


def replace_rule(family, selector, table):
    # "ip rule" has no "replace" counterpart, and every "del" removes a single match, so drain
    # whatever a previous run of this script stacked up before adding the rule back exactly once.
    for _ in range(16):
        drained = subprocess.run(
            family + ["rule", "del"] + selector + ["lookup", table], capture_output=True, check=False
        )
        if drained.returncode:
            break
    else:
        failures.append("failed to drain the duplicate ip rules for " + " ".join(selector))
    run(*(family + ["rule", "add"] + selector + ["lookup", table, "priority", table]))


def resolve_iface(mac):
    # "check=True" on purpose: a broken "ip" binary must fail the whole script, not skip a VNIC.
    output = subprocess.run(["ip", "-o", "link"], capture_output=True, text=True, check=True).stdout
    for line in output.splitlines():
        if mac.lower() in line.lower():
            return line.split(": ")[1].rstrip()
    return ""


configured = 0
for idx, vnic in enumerate(vnics):
    pip, mac = vnic.get("privateIp", ""), vnic.get("macAddr", "")
    virtual_router, cidr = vnic.get("virtualRouterIp", ""), vnic.get("subnetCidrBlock", "")
    if pip == primary_ip:
        continue
    if not all([pip, mac, virtual_router, cidr]):
        failures.append(f"VNIC #{idx} metadata is incomplete: {vnic}")
        continue
    if not (iface := resolve_iface(mac)):
        failures.append(f"no OS device with MAC {mac} (VNIC #{idx})")
        continue

    # table 100+N keeps clear of the reserved tables and of the primary VNIC routes
    table = str(100 + idx)
    # the device must be up before any address or route referencing it gets installed
    run("ip", "link", "set", "dev", iface, "up")
    run("ip", "addr", "replace", pip + "/" + cidr.split("/")[-1], "dev", iface)
    replace_rule(["ip"], ["from", pip], table)
    run("ip", "route", "replace", "default", "via", virtual_router, "dev", iface, "table", table)
    run("ip", "route", "replace", cidr, "dev", iface, "table", table)

    for addr in vnic.get("ipv6Addresses", []):
        run("ip", "-6", "addr", "replace", addr + "/128", "dev", iface)
        replace_rule(["ip", "-6"], ["from", addr], table)
    if ipv6_virtual_router := vnic.get("ipv6VirtualRouterIp", ""):
        run("ip", "-6", "route", "replace", "default", "via", ipv6_virtual_router, "dev", iface, "table", table)
    for ipv6_cidr in vnic.get("ipv6SubnetCidrBlocks", []):
        run("ip", "-6", "route", "replace", ipv6_cidr, "dev", iface, "table", table)

    configured += 1

for failure in failures:
    print(failure, file=sys.stderr)
if configured < expected_vnics - 1:
    print(f"configured only {configured} of the {expected_vnics - 1} secondary VNIC(s)", file=sys.stderr)
    sys.exit(1)
if failures:
    sys.exit(1)
print(f"configured addresses and policy routing for {configured} secondary VNIC(s)")
' "$EXPECTED_VNICS" "$PRIMARY_IP"
"""

SECONDARY_VNICS_SERVICE_UNIT_TMPL = """\
[Unit]
Description=SCT secondary VNIC configuration
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart={script_path} {nic_count} {primary_ip}
RemainAfterExit=yes

[Install]
WantedBy=multi-user.target
"""
