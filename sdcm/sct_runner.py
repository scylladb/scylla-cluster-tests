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

import atexit
import base64
import datetime
import glob
import logging
import os
import random
import string
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass, field
from enum import Enum
from functools import cached_property
from itertools import chain
from math import ceil
from pathlib import Path
from textwrap import dedent
from typing import TYPE_CHECKING

import boto3
import google.api_core.exceptions
import oci
import pytz
from azure.core.exceptions import ResourceNotFoundError as AzureResourceNotFoundError
from azure.mgmt.compute.models import GalleryImageVersion, VirtualMachine
from azure.mgmt.resource.resources.models import Tags, TagsPatchOperation, TagsPatchResource
from google.cloud import compute_v1
from mypy_boto3_ec2 import EC2Client
from mypy_boto3_ec2.service_resource import Instance
from oci.core.models import (
    CreateImageDetails,
    CreateVnicDetails,
    LaunchInstanceDetails,
    UpdateInstanceDetails,
)

try:
    from oci.core.models import LaunchInstanceShapeConfigDetails as LaunchInstanceShapeConfig
except ImportError:
    try:
        from oci.core.models import LaunchInstanceShapeConfig
    except ImportError:
        LaunchInstanceShapeConfig = None

from sct_ssh import ssh_run_cmd
from sdcm.cluster_docker import AIO_MAX_NR_RECOMMENDED_VALUE
from sdcm.keystore import KeyStore, materialize_ssh_key
from sdcm.node_exporter_setup import NodeExporterSetup
from sdcm.provision.common.utils import apply_cve_2026_98432_mitigation
from sdcm.provision.network_configuration import DEFAULT_AZURE_SUBNET_NAME, azure_ipv6_enabled
from sdcm.provision.oci.constants import TAG_NAMESPACE
from sdcm.provision.provisioner import InstanceDefinition, PricingModel, VmInstance, provisioner_factory
from sdcm.remote import RemoteCmdRunnerBase, shell_script_cmd
from sdcm.test_config import TestConfig
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.aws_utils import (
    EC2NetworkConfiguration,
    ec2_ami_get_root_device_name,
    ec2_instance_wait_public_ip,
    tags_as_ec2_tags,
)
from sdcm.utils.azure_region import AzureOsState, AzureRegion, region_name_to_location
from sdcm.utils.azure_utils import AzureService, list_instances_azure
from sdcm.utils.common import (
    aws_tags_to_dict,
    convert_name_to_ami_if_needed,
    gce_meta_to_dict,
    list_instances_aws,
    list_instances_gce,
    str_to_bool,
)
from sdcm.utils.context_managers import environment
from sdcm.utils.curl import curl_with_retry
from sdcm.utils.gce_utils import (
    SUPPORTED_PROJECTS,
    create_instance,
    disk_from_image,
    gce_public_addresses,
    gce_set_labels,
    get_gce_compute_addresses_client,
    get_gce_compute_images_client,
    get_gce_compute_instances_client,
    random_zone,
    wait_for_extended_operation,
)
from sdcm.utils.oci_region import OciRegion
from sdcm.utils.oci_utils import (
    OciService,
    build_hostname_label,
    build_image_source_details,
    copy_object_to_region,
    create_bucket_if_missing,
    export_image_to_object_storage,
    get_ubuntu_image_ocid,
    import_image_from_object_storage,
    list_instances_oci,
    oci_public_addresses,
    wait_for_image_state,
    wait_for_instance_state,
)

if TYPE_CHECKING:
    from typing import Any, Optional, Type

    from mypy_boto3_ec2.literals import InstanceTypeType

    from sdcm.keystore import SSHKey
    from sdcm.sct_config import SCTConfiguration


LAUNCH_TIME_FORMAT = "%B %d, %Y, %H:%M:%S"

LOGGER = logging.getLogger(__name__)

# Jenkins builders serve one build each, so this is the longest a build may run before cleanup
# terminates a builder Jenkins lost track of. Longer tests raise it with the builder_keep parameter.
# Changing builder launch settings means a new builder VERSION, so branches opt in through
# getJenkinsLabels and the old clouds keep serving the rest.
BUILDER_KEEP_HOURS = "168"


class ImageType(Enum):
    SOURCE = "source"
    GENERAL = "general"


def get_current_datetime_formatted() -> str:
    return datetime.datetime.now(tz=pytz.utc).strftime(LAUNCH_TIME_FORMAT)


def datetime_from_formatted(date_string: str) -> datetime.datetime:
    return datetime.datetime.strptime(date_string, LAUNCH_TIME_FORMAT).replace(tzinfo=pytz.utc)


@dataclass
class SctRunnerInfo:
    sct_runner_class: Type[SctRunner] = field(repr=False)
    cloud_service_instance: EC2Client | AzureService | None = field(repr=False)
    region_az: str
    instance: VirtualMachine | compute_v1.Instance | Any = field(repr=False)
    instance_name: str
    public_ips: list[str]
    test_id: str | None = None
    launch_time: Optional[datetime.datetime] = None
    keep: Optional[str] = None
    keep_action: Optional[str] = None
    logs_collected: bool = False

    @property
    def cloud_provider(self) -> str:
        return self.sct_runner_class.CLOUD_PROVIDER

    def __str__(self) -> str:
        bits = [
            f"[{self.cloud_provider}/{self.region_az}] {self.instance_name}",
        ]
        if self.launch_time:
            bits.append(f"launched at {self.launch_time:{LAUNCH_TIME_FORMAT}} UTC")
        if self.keep:
            bits.append(f"keep: {self.keep}")
        if self.keep_action:
            bits.append(f"keep_action: {self.keep_action}")
        if self.public_ips:
            bits.append(f"public IPs are {self.public_ips}")
        return ", ".join(bits)

    def terminate(self) -> None:
        LOGGER.info("Terminate %s", self)
        self.sct_runner_class.terminate_sct_runner_instance(sct_runner_info=self)


class SctRunner(ABC):
    """Provision and configure the SCT runner."""

    VERSION = "1.21"  # Version of the Image
    NODE_TYPE = "sct-runner"
    RUNNER_NAME = "SCT-Runner"
    LOGIN_USER = "ubuntu"
    IMAGE_DESCRIPTION = f"SCT runner image {VERSION}"

    CLOUD_PROVIDER: str
    BASE_IMAGE: Any
    SOURCE_IMAGE_REGION: str
    IMAGE_BUILDER_INSTANCE_TYPE: str
    REGULAR_TEST_INSTANCE_TYPE: str
    LONGTERM_TEST_INSTANCE_TYPE: str
    PREREQS_APT_PACKAGES: list[str] = [
        "python3-pip",
        "htop",
        "screen",
        "tree",
        "systemd-coredump",
        "rng-tools",
    ]

    def __init__(self, region_name: str, availability_zone: str, params: SCTConfiguration):
        self.region_name = region_name
        self.availability_zone = availability_zone
        self._instance = None
        # Lifetime manager for the materialised SSH key file. Entered lazily
        # in get_remoter(); closed via atexit since this class has no
        # teardown hook. Closing unlinks the tmpfs key file.
        self._ssh_pkey_stack = ExitStack()
        self._ssh_pkey_path = None
        atexit.register(self._ssh_pkey_stack.close)
        self.params = params

    @abstractmethod
    def region_az(self, region_name: str, availability_zone: str) -> str: ...

    @cached_property
    @abstractmethod
    def image_name(self) -> str: ...

    def instance_type(self, test_duration) -> str:
        if test_duration > 7 * 60:
            return self.LONGTERM_TEST_INSTANCE_TYPE
        return self.REGULAR_TEST_INSTANCE_TYPE

    @staticmethod
    def instance_root_disk_size(test_duration) -> int:
        disk_size = 80  # GB
        if test_duration and test_duration > 1.5 * 24 * 60:  # 1.5 days
            # add 40G more space for jobs which test_duration is longer than 1.5 days
            return disk_size + 40
        return disk_size

    @cached_property
    @abstractmethod
    def key_pair(self) -> SSHKey: ...

    def get_remoter(self, host, connect_timeout: Optional[float] = None) -> RemoteCmdRunnerBase:
        if self._ssh_pkey_path is None:
            # Materialise once per runner instance on /dev/shm (tmpfs) with
            # 0600 perms; unlinked when self._ssh_pkey_stack is closed at
            # interpreter exit.
            self._ssh_pkey_path = self._ssh_pkey_stack.enter_context(materialize_ssh_key(self.key_pair.name))
        return RemoteCmdRunnerBase.create_remoter(
            hostname=host, user=self.LOGIN_USER, key_file=str(self._ssh_pkey_path), connect_timeout=connect_timeout
        )

    def _prereqs_apt_install_cmd(self) -> str:
        packages = " ".join(self.PREREQS_APT_PACKAGES)
        return f"apt-get -qq install --no-install-recommends {packages}"

    def install_prereqs(self, public_ip: str, connect_timeout: Optional[int] = None) -> None:
        LOGGER.info("Connecting instance...")
        remoter = self.get_remoter(host=public_ip, connect_timeout=connect_timeout)

        LOGGER.info("Installing required packages...")
        login_user = self.LOGIN_USER

        # Build the two helper files as base64 blobs so they can be written safely
        # inside the single-quoted bash -c '...' that shell_script_cmd() produces.
        # Heredocs (cat << 'EOF') do not work inside bash -c '...single-quoted...'
        # because the shell sees the entire string as a literal; base64 | tee avoids that.
        _sync_script = dedent("""\
            #!/bin/bash
            set -euo pipefail

            LOGIN_USER="${1:-ubuntu}"
            SOURCE="/home/${LOGIN_USER}/.ssh/authorized_keys"
            TARGET="/home/jenkins/.ssh/authorized_keys"

            # Wait for cloud provider to populate the source authorized_keys (up to 120s)
            MAX_WAIT=120
            WAITED=0
            while [ ! -s "$SOURCE" ] && [ "$WAITED" -lt "$MAX_WAIT" ]; do
                sleep 2
                WAITED=$(( WAITED + 2 ))
            done

            if [ ! -s "$SOURCE" ]; then
                echo "ERROR: $SOURCE not populated after ${MAX_WAIT}s" >&2
                exit 1
            fi

            mkdir -p /home/jenkins/.ssh
            cp "$SOURCE" "$TARGET"
            chmod 600 "$TARGET"
            chown jenkins:jenkins "$TARGET"
            chown jenkins:jenkins /home/jenkins/.ssh

            echo "Synced SSH keys from $SOURCE to $TARGET"
        """)
        _unit_file = dedent(f"""\
            [Unit]
            Description=Sync SSH authorized keys from {login_user} to jenkins user
            After=cloud-init.service cloud-config.service
            After=google-guest-agent.service google-accounts-daemon.service
            After=walinuxagent.service
            Wants=cloud-init.service

            [Service]
            Type=oneshot
            RemainAfterExit=yes
            ExecStart=/usr/local/bin/sct-sync-jenkins-ssh-keys.sh {login_user}

            [Install]
            WantedBy=multi-user.target
        """)
        sync_script_b64 = base64.b64encode(_sync_script.encode()).decode()
        unit_file_b64 = base64.b64encode(_unit_file.encode()).decode()
        cve_mitigation_b64 = base64.b64encode(apply_cve_2026_98432_mitigation().encode()).decode()

        docker_gpg_curl = curl_with_retry(
            "https://download.docker.com/linux/ubuntu/gpg",
            silent=True,
            follow_redirects=True,
            fail_early=True,
            output="/etc/apt/keyrings/docker.asc",
            extra_flags="-S",
        )
        kubectl_stable_curl = curl_with_retry(
            "https://dl.k8s.io/release/stable.txt", silent=True, follow_redirects=True
        )
        kubectl_curl = curl_with_retry(
            f'"https://dl.k8s.io/release/$({kubectl_stable_curl})/bin/linux/amd64/kubectl"',
            follow_redirects=True,
            extra_flags="-O",
        )

        result = remoter.sudo(
            shell_script_cmd(
                quote="'",
                cmd=dedent(f"""\
            # Make sure that cloud-init finished running.
            until [ -f /var/lib/cloud/instance/boot-finished ]; do sleep 1; done

            echo "fs.aio-max-nr = {AIO_MAX_NR_RECOMMENDED_VALUE}" > /etc/sysctl.d/99-sct-runner.conf
            sysctl --system
            echo "{login_user} soft nofile 65536" >> /etc/security/limits.conf
            echo "jenkins soft nofile 65536" >> /etc/security/limits.conf
            echo "root soft nofile 65536" >> /etc/security/limits.conf

            # Configure default user account.
            sudo -u {login_user} mkdir -p /home/{login_user}/.ssh || true
            mkdir -p -m 777 /home/{login_user}/sct-results
            echo "cd ~/sct-results" >> /home/{login_user}/.bashrc
            chown -R {login_user}:{login_user} /home/{login_user}/

             # Disable apt-key warnings and set non-interactive frontend.
            export APT_KEY_DONT_WARN_ON_DANGEROUS_USAGE=1
            export DEBIAN_FRONTEND=noninteractive
            export PIP_BREAK_SYSTEM_PACKAGES=true

            # Wait for any existing apt processes to finish and release the lock
            echo "Waiting for apt to be available..."
            max_attempts=300  # 5 minutes timeout
            attempt=0
            while [ $attempt -lt $max_attempts ]; do
                if ! pgrep -x apt > /dev/null && ! pgrep -x apt-get > /dev/null; then
                    # Try to acquire the lock
                    if sudo flock -n /var/lib/apt/lists/lock echo "apt lock available"; then
                        break
                    fi
                fi
                attempt=$((attempt + 1))
                sleep 1
            done

            if [ $attempt -ge $max_attempts ]; then
                echo "WARNING: apt lock still held after timeout, proceeding anyway"
                # Kill any lingering apt processes
                sudo pkill -9 apt || true
                sudo pkill -9 apt-get || true
                sleep 2
            fi

            apt-get -qq clean
            apt-get -qq update
            {self._prereqs_apt_install_cmd()}
            pip3 install awscli

            # disable unattended-upgrades
            sudo systemctl disable --now unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service

            # CVE-2026-98432 / RHSB-2026-016: drop IPv4 TCP with IP options, runners and builders (SCT-1425)
            printf %s {cve_mitigation_b64} | base64 -d | bash

            # Install Docker.
            apt-get -qq install --no-install-recommends \
                apt-transport-https ca-certificates curl gnupg-agent software-properties-common
            install -m 0755 -d /etc/apt/keyrings
            {docker_gpg_curl}
            chmod a+r /etc/apt/keyrings/docker.asc
            echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" | tee /etc/apt/sources.list.d/docker.list > /dev/null
            apt-get -qq update
            apt-get -qq install --no-install-recommends docker-ce docker-ce-cli containerd.io
            usermod -aG docker {login_user}

            # Configure Docker to use Google Container Registry mirrors.
            mkdir -p /etc/docker
            printf "%s\n" "{{" "  \\"registry-mirrors\\": [" "    \\"https://mirror.gcr.io\\"" "  ]" "}}" > /etc/docker/daemon.json

            # Install kubectl.
            {kubectl_curl}
            install -o root -g root -m 0755 kubectl /usr/local/bin/kubectl

            # Configure Jenkins user.
            apt-get -qq install --no-install-recommends openjdk-21-jre-headless  # https://www.jenkins.io/doc/administration/requirements/java/
            adduser --disabled-password --gecos "" jenkins || true
            usermod -aG docker jenkins
            mkdir -p /home/jenkins/.ssh
            chown -R jenkins:jenkins /home/jenkins
            echo "jenkins ALL=(ALL) NOPASSWD: ALL" | tee /etc/sudoers.d/jenkins

            printf %s {sync_script_b64} | base64 -d | tee /usr/local/bin/sct-sync-jenkins-ssh-keys.sh
            chmod +x /usr/local/bin/sct-sync-jenkins-ssh-keys.sh

            printf %s {unit_file_b64} | base64 -d | tee /etc/systemd/system/sct-jenkins-ssh-sync.service
            systemctl daemon-reload
            systemctl enable sct-jenkins-ssh-sync.service

            # Jenkins pipelines run /bin/sh for some reason.
            ln -sf /bin/bash /bin/sh
        """),
            ),
            ignore_status=True,
        )

        node_exporter_setup = NodeExporterSetup()
        node_exporter_setup.install(remoter=remoter)

        remoter.stop()
        if result.ok:
            LOGGER.info("All packages successfully installed.")
        else:
            raise Exception(f"Unable to install required packages:\n{result.stdout}{result.stderr}")

    @abstractmethod
    def _image(self, image_type: ImageType = ImageType.SOURCE) -> Any: ...

    @property
    def source_image(self) -> Any:
        return self._image(image_type=ImageType.SOURCE)

    @property
    def image(self) -> Any:
        return self._image(image_type=ImageType.GENERAL)

    @cached_property
    def image_tags(self) -> dict[str, str]:
        return {
            "Name": self.image_name,
            "Version": self.VERSION,
        }

    @property
    @abstractmethod
    def instance(self): ...

    @instance.setter
    @abstractmethod
    def instance(self, new_instance_value): ...

    @abstractmethod
    def _create_instance(
        self,
        instance_type: str,
        base_image: Any,
        tags: dict[str, str],
        instance_name: str,
        root_disk_size_gb: int = 0,
        region_az: str = "",
        test_duration: int | None = None,
        address_pool: str | None = None,
    ) -> Any: ...

    @staticmethod
    @abstractmethod
    def set_tags(sct_runner_info: SctRunnerInfo, tags: dict): ...

    @abstractmethod
    def _stop_image_builder_instance(self, instance: Any) -> None: ...

    @abstractmethod
    def _terminate_image_builder_instance(self, instance: Any) -> None: ...

    @abstractmethod
    def _get_instance_id(self) -> Any: ...

    @abstractmethod
    def get_instance_public_ip(self, instance: Any) -> str: ...

    @abstractmethod
    def _create_image(self, instance: Any) -> Any: ...

    @abstractmethod
    def _get_image_id(self, image: Any) -> Any: ...

    @abstractmethod
    def _copy_source_image_to_region(self) -> None: ...

    def create_image(self) -> None:
        """Create SCT Runner image in specified region.

        If the image exists in SOURCE_REGION it will be copied to the destination region.

        WARNING: this can't run in parallel!
        """
        LOGGER.info("Looking for source SCT Runner Image in `%s'...", self.SOURCE_IMAGE_REGION)
        source_image = self.source_image
        if not source_image:
            LOGGER.info("Source SCT Runner Image not found. Creating...")
            instance = self._create_instance(
                instance_type=self.IMAGE_BUILDER_INSTANCE_TYPE,
                base_image=self.BASE_IMAGE,
                tags={
                    "RunByUser": "qa",
                    "keep": "1",
                    "keep_action": "terminate",
                    "Version": self.VERSION,
                },
                instance_name=f"{self.image_name}-builder-{self.SOURCE_IMAGE_REGION}",
                region_az=self.region_az(
                    region_name=self.SOURCE_IMAGE_REGION,
                    availability_zone=self.availability_zone,
                ),
            )
            self.install_prereqs(public_ip=self.get_instance_public_ip(instance=instance), connect_timeout=120)

            LOGGER.info("Stopping the SCT Image Builder instance...")
            self._stop_image_builder_instance(instance=instance)

            LOGGER.info("SCT Image Builder instance stopped.\nCreating image...")
            self._create_image(instance=instance)

            builder_instance_id = self._get_instance_id()
            try:
                LOGGER.info("Terminating SCT Image Builder instance `%s'...", builder_instance_id)
                self._terminate_image_builder_instance(instance=instance)
            except Exception as ex:  # noqa: BLE001
                LOGGER.warning(
                    "Was not able to terminate `%s': %s\nPlease terminate manually!!!", builder_instance_id, ex
                )
        else:
            LOGGER.info(
                "SCT Runner image exists in the source region `%s'! ID: %s",
                self.SOURCE_IMAGE_REGION,
                self._get_image_id(image=source_image),
            )

        if self.region_name != self.SOURCE_IMAGE_REGION and self.image is None:
            LOGGER.info("Copying %s to %s...\nNOTE: it can take 5-15 minutes.", self.image_name, self.region_name)
            self._copy_source_image_to_region()
            LOGGER.info("Finished copying %s to %s", self.image_name, self.region_name)
        else:
            LOGGER.info("No need to copy SCT Runner image since it already exists in `%s'", self.region_name)

    @abstractmethod
    def _get_base_image(self, image: Optional[Any] = None) -> Any: ...

    def create_instance(
        self,
        test_id: str,
        test_name: str,
        test_duration: int,
        instance_type: str = "",
        root_disk_size_gb: int = 0,
        restore_monitor: bool = False,
        restored_test_id: str = "",
        address_pool: str | None = None,
    ) -> Any:
        LOGGER.info("Creating SCT Runner instance...")
        image = self.image
        if not image:
            LOGGER.error(
                "SCT Runner image was not found in %s! Use `hydra create-runner-image --cloud-provider %s --region %s'",
                self.region_name,
                self.CLOUD_PROVIDER,
                self.region_name,
            )
            return None

        tags = TestConfig.common_tags(self.params)
        tags.update(
            {
                "TestId": test_id,
                "TestName": test_name,
                "NodeType": self.NODE_TYPE,
                "keep": str(ceil(test_duration / 60) + 6),  # keep SCT Runner for 6h more than test_duration
                "keep_action": "terminate",
                "UserName": self.LOGIN_USER,
                "bastion": "true",
            }
        )
        if restore_monitor and restored_test_id:
            tags.update({"RestoredTestId": restored_test_id})

        return self._create_instance(
            instance_type=instance_type or self.instance_type(test_duration=test_duration),
            base_image=self._get_base_image(self.image),
            root_disk_size_gb=root_disk_size_gb,
            tags=tags,
            instance_name=f"{self.image_name}-{'restored-monitor-' if restore_monitor else ''}instance-{test_id[:8]}",
            region_az=self.region_az(
                region_name=self.region_name,
                availability_zone=self.availability_zone,
            ),
            test_duration=test_duration,
            address_pool=address_pool,
        )

    @classmethod
    @abstractmethod
    def list_sct_runners(cls, verbose: bool = True) -> list[SctRunnerInfo]: ...

    @staticmethod
    @abstractmethod
    def terminate_sct_runner_instance(sct_runner_info: SctRunnerInfo) -> None: ...


class AwsSctRunner(SctRunner):
    """Provision and configure the SCT Runner on AWS."""

    CLOUD_PROVIDER = "aws"
    BASE_IMAGE = "resolve:ssm:/aws/service/canonical/ubuntu/server/26.04/stable/current/amd64/hvm/ebs-gp3/ami-id"  # Canonical, Ubuntu, 26.04 LTS
    SOURCE_IMAGE_REGION = "eu-west-2"  # where the source Runner image will be created and copied to other regions
    IMAGE_BUILDER_INSTANCE_TYPE = "t3.small"
    REGULAR_TEST_INSTANCE_TYPE = "m7i-flex.large"  # 2 vcpus, 8G
    LONGTERM_TEST_INSTANCE_TYPE = "m7i-flex.xlarge"  # 4 vcpus, 16G

    def __init__(self, region_name: str, availability_zone: str, params: SCTConfiguration):
        availability_zone = availability_zone or params.get("availability_zone")
        assert availability_zone, "Availability zone is required for AWS"
        availability_zone = availability_zone.split(",")[0]  # in case multiple AZs are given, take the first one
        assert len(availability_zone) == 1, f"Invalid AZ: {availability_zone}, availability-zone is one-letter a-z."

        super().__init__(region_name=region_name, availability_zone=availability_zone, params=params)
        if region_name.endswith(tuple(string.ascii_lowercase)):
            region_name = region_name[:-1]
        self.aws_region = AwsRegion(region_name=region_name)
        self.aws_region_source = AwsRegion(region_name=self.SOURCE_IMAGE_REGION)

    def region_az(self, region_name: str, availability_zone: str) -> str:
        return f"{region_name}{availability_zone}"

    @cached_property
    def image_name(self) -> str:
        return f"sct-runner-{self.VERSION}"

    @property
    def instance(self) -> Instance:
        return self._instance

    @instance.setter
    def instance(self, new_instance_value: Instance):
        self._instance = new_instance_value

    @cached_property
    def key_pair(self) -> SSHKey:
        return KeyStore().get_ssh_key_pair(name="scylla_test_id_ed25519")

    def _image(self, image_type: ImageType = ImageType.SOURCE) -> Any:
        if image_type == ImageType.SOURCE:
            aws_region = self.aws_region_source
        elif image_type == ImageType.GENERAL:
            aws_region = self.aws_region
        else:
            raise ValueError(f"Unknown Image type: {image_type}")

        amis = aws_region.client.describe_images(
            Owners=["self"],
            Filters=[
                {"Name": "tag:Name", "Values": [self.image_name]},
                {"Name": "tag:Version", "Values": [self.VERSION]},
            ],
        )
        LOGGER.debug("Found SCT Runner AMIs: %s", amis)

        existing_amis = amis.get("Images")

        if not existing_amis:
            return None

        assert len(existing_amis) == 1, (
            f"More than 1 SCT Runner AMI with {self.image_name}:{self.VERSION} "
            f"found in {self.region_name}: {existing_amis}"
        )

        return aws_region.resource.Image(existing_amis[0]["ImageId"])

    NESTED_VIRTUALIZATION_INSTANCE_FAMILIES = ("c8i", "m8i", "r8i")

    def _create_instance(  # noqa: PLR0914
        self,
        instance_type: InstanceTypeType,
        base_image: Any,
        tags: dict[str, str],
        instance_name: str,
        root_disk_size_gb: int = 0,
        region_az: str = "",
        test_duration: int | None = None,
        address_pool: str | None = None,
    ) -> Any:
        if region_az.startswith(self.SOURCE_IMAGE_REGION):
            aws_region: AwsRegion = self.aws_region_source
        else:
            aws_region: AwsRegion = self.aws_region
        ec2_network_configuration_subnets = EC2NetworkConfiguration(
            regions=[aws_region.region_name], availability_zones=[self.availability_zone], params=self.params
        ).subnets_per_region
        assert ec2_network_configuration_subnets, (
            f"No SCT subnet found in the source region. "
            f"Use `hydra prepare-regions --cloud-provider aws --region-name {aws_region.region_name}' "
            f"to create cloud env!"
        )

        subnets = ec2_network_configuration_subnets[aws_region.region_name][self.availability_zone]

        interfaces = []
        for i, subnet in enumerate(subnets):
            interfaces.append(
                {
                    "DeviceIndex": i,
                    "SubnetId": subnet,
                    "Groups": [aws_region.sct_security_group.group_id, aws_region.sct_ssh_security_group.group_id],
                    "DeleteOnTermination": True,
                }
            )
            if len(subnets) == 1:
                interfaces[-1]["AssociatePublicIpAddress"] = not address_pool

        LOGGER.info("Creating instance...")
        base_image = convert_name_to_ami_if_needed(
            ami_id_param=base_image, region_names=tuple([aws_region.region_name])
        )

        instance_family = instance_type.split(".")[0] if "." in instance_type else ""
        nested_virt = instance_family in self.NESTED_VIRTUALIZATION_INSTANCE_FAMILIES
        if nested_virt:
            LOGGER.info(
                "Enabling nested virtualization for instance type %s (family: %s)", instance_type, instance_family
            )

        create_kwargs = {
            "ImageId": base_image,
            "InstanceType": instance_type,
            "MinCount": 1,
            "MaxCount": 1,
            "KeyName": aws_region.SCT_KEY_PAIR_NAME,
            "NetworkInterfaces": interfaces,
            "TagSpecifications": [
                {
                    "ResourceType": "instance",
                    "Tags": [{"Key": key, "Value": value} for key, value in tags.items()]
                    + [{"Key": "Name", "Value": instance_name}],
                }
            ],
            "BlockDeviceMappings": [
                {
                    "DeviceName": ec2_ami_get_root_device_name(image_id=base_image, region_name=aws_region.region_name),
                    "Ebs": {
                        "VolumeSize": root_disk_size_gb or self.instance_root_disk_size(test_duration),
                        "VolumeType": "gp3",
                    },
                }
            ],
        }
        if nested_virt:
            create_kwargs["CpuOptions"] = {"NestedVirtualization": "enabled"}

        result = aws_region.resource.create_instances(**create_kwargs)
        instance = result[0]

        LOGGER.info("Instance created. Waiting until it becomes running... ")
        instance.wait_until_running()

        if address_pool:
            LOGGER.info("Associating an EIP from `%s' pool...", address_pool)
            unassigned_addresses = [
                addr
                for addr in aws_region.resource.vpc_addresses.filter(
                    Filters=[{"Name": "tag:sct-runner-pool", "Values": [address_pool]}]
                )
                if not addr.instance_id
            ]
            if not unassigned_addresses:
                raise Exception(f"There are no unassigned EIPs in `{address_pool}' pool")
            aws_region.client.associate_address(
                AllocationId=random.choice(unassigned_addresses).allocation_id,
                InstanceId=instance.instance_id,
                AllowReassociation=False,
            )
            instance = aws_region.resource.Instance(id=instance.instance_id)

        if len(instance.network_interfaces) > 1:
            for interface in instance.network_interfaces:
                if interface.attachment["DeviceIndex"] == 0 and interface.association_attribute is None:
                    response = aws_region.client.allocate_address(Domain="vpc")
                    eip_allocation_id = response["AllocationId"]
                    aws_region.client.associate_address(
                        AllocationId=eip_allocation_id,
                        NetworkInterfaceId=interface.id,
                    )
                    aws_region.resource.create_tags(
                        Resources=[eip_allocation_id], Tags=tags_as_ec2_tags(TestConfig().common_tags(self.params))
                    )
                    break

        LOGGER.info("Instance `%s' is running. Waiting for public IP...", instance.instance_id)
        ec2_instance_wait_public_ip(instance=instance)

        LOGGER.info("Got public IP: %s", instance.public_ip_address)
        self.instance = instance

        # If the SCT runner instance is used as a Docker backend for tests
        if self.params and self.params.get("cluster_backend") == "docker":
            LOGGER.info("Configure unused disks to use as a persistent storage for Docker.")
            LOGGER.debug("Connecting to instance...")
            remoter = self.get_remoter(host=instance.public_ip_address, connect_timeout=120)

            LOGGER.debug("Getting unused disks...")
            disks = self._get_unused_disks(remoter)
            LOGGER.debug("The following unused disks are detected: %s", disks)
            if disks:
                mount_point = "/mnt/docker-persistent-storage"
                self._setup_disks(remoter, disks, mount_point)
                LOGGER.debug("Disks are configured.")
                self._set_docker_data_root(remoter, mount_point)
                LOGGER.debug("Persistent storage for Docker is configured.")
            else:
                LOGGER.debug("No unused disks found.")

            remoter.stop()

        return instance

    @staticmethod
    def _get_unused_disks(remoter: Any) -> list[str]:
        result = remoter.run("lsblk -dnpo NAME,TYPE | grep disk | cut -d' ' -f1")
        devices = result.stdout.strip().splitlines()

        unused = []
        for device in devices:
            dev = device.replace("/dev/", "")
            if len(glob.glob(f"/sys/class/block/{dev}/{dev}*")) == 0:
                unused.append(device)
        return unused

    @staticmethod
    def _setup_disks(remoter: Any, disks: list, mount_point: str) -> None:
        raid_device = "/dev/md0"
        raid_level = 0
        # Create RAID if more than one unused disk is available
        if len(disks) != 1:
            remoter.sudo(
                f"mdadm --create --verbose {raid_device} --level={raid_level} "
                f"--raid-devices={len(disks)} " + " ".join(disks)
            )
            remoter.sudo(f"mkfs.xfs {raid_device}")
        else:
            remoter.sudo(f"mkfs.xfs {disks[0]}")

        mount_dev = disks[0] if len(disks) == 1 else raid_device
        remoter.sudo(f"mkdir -p {mount_point}")
        remoter.sudo(f"mount {mount_dev} {mount_point}")

        # Ensure that the configured device mounts on boot
        remoter.sudo(f"sh -c \"echo '{mount_dev} {mount_point} xfs defaults 0 0' >> /etc/fstab\"")

    @staticmethod
    def _set_docker_data_root(remoter: Any, docker_data_dir: str) -> None:
        remoter.sudo("systemctl stop docker")
        remoter.sudo(f"rsync -a /var/lib/docker/ {docker_data_dir}")
        remoter.sudo("rm -rf /var/lib/docker")
        remoter.sudo(f"ln -s {docker_data_dir} /var/lib/docker")
        remoter.sudo("systemctl start docker")

    def _stop_image_builder_instance(self, instance: Any) -> None:
        instance.stop()
        instance.wait_until_stopped()

    def _terminate_image_builder_instance(self, instance: Any) -> None:
        instance.terminate()

    def _get_instance_id(self) -> Any:
        return self.instance.instance_id

    def get_instance_public_ip(self, instance: Any) -> str:
        return instance.public_ip_address

    def tag_image(self, image_id, image_type) -> None:
        if image_type == ImageType.SOURCE:
            aws_region = self.aws_region_source
        elif image_type == ImageType.GENERAL:
            aws_region = self.aws_region
        else:
            raise ValueError(f"Unknown Image type: {image_type}")

        runner_image = aws_region.resource.Image(image_id)
        runner_image.wait_until_exists()

        LOGGER.info("Waiting for image '%s' to become available...", image_id)
        waiter = aws_region.client.get_waiter("image_available")
        waiter.wait(ImageIds=[image_id])

        LOGGER.info("Image '%s' is available. Tagging...", image_id)
        runner_image.create_tags(Tags=[{"Key": key, "Value": value} for key, value in self.image_tags.items()])
        LOGGER.info("Tagging completed.")

    def _create_image(self, instance: Any) -> Any:
        result = self.aws_region_source.client.create_image(
            Description=self.IMAGE_DESCRIPTION, InstanceId=instance.instance_id, Name=self.image_name, NoReboot=False
        )
        self.tag_image(image_id=result["ImageId"], image_type=ImageType.SOURCE)

    def _get_image_id(self, image: Any) -> Any:
        return image.image_id

    def _copy_source_image_to_region(self) -> None:
        result = self.aws_region.client.copy_image(
            Description=self.IMAGE_DESCRIPTION,
            Name=self.image_name,
            SourceImageId=self.source_image.image_id,
            SourceRegion=self.SOURCE_IMAGE_REGION,
        )
        LOGGER.info("Image copied, id: `%s'.", result["ImageId"])
        self.tag_image(image_id=result["ImageId"], image_type=ImageType.GENERAL)

    def _get_base_image(self, image=None):
        if image is None:
            image = self.image
        return image.id

    @classmethod
    def list_sct_runners(cls, verbose: bool = True) -> list[SctRunnerInfo]:
        all_instances = list_instances_aws(tags_dict={"NodeType": cls.NODE_TYPE}, group_as_region=True, verbose=verbose)
        sct_runners = []
        for region_name, instances in all_instances.items():
            client = boto3.client("ec2", region_name=region_name)
            for instance in instances:
                tags = aws_tags_to_dict(instance.get("Tags"))
                instance_name = instance["InstanceId"]
                if "Name" in tags:
                    instance_name = f"{tags['Name']} ({instance_name})"
                sct_runners.append(
                    SctRunnerInfo(
                        sct_runner_class=cls,
                        cloud_service_instance=client,
                        region_az=instance["Placement"]["AvailabilityZone"],
                        instance=instance,
                        test_id=tags.get("TestId"),
                        instance_name=instance_name,
                        public_ips=[
                            public_ip,
                        ]
                        if (public_ip := instance.get("PublicIpAddress"))
                        else [],
                        launch_time=instance["LaunchTime"],
                        keep=tags.get("keep"),
                        keep_action=tags.get("keep_action"),
                        logs_collected=str_to_bool(tags.get("logs_collected")),
                    )
                )
        return sct_runners

    @staticmethod
    def terminate_sct_runner_instance(sct_runner_info: SctRunnerInfo) -> None:
        sct_runner_info.cloud_service_instance.terminate_instances(
            InstanceIds=[
                sct_runner_info.instance["InstanceId"],
            ],
        )

    @staticmethod
    def set_tags(sct_runner_info: SctRunnerInfo, tags: dict) -> None:
        tags_to_create = []
        for key, value in tags.items():
            tags_to_create.append({"Key": str(key), "Value": str(value)})

        cloud_instance: EC2Client = sct_runner_info.cloud_service_instance
        # extract instance id from SctRunner.instance_name, e.g. sct-runner-1.5-instance-81d39f6f (i-02e72ea7f5aac9d65)
        cloud_instance_name = sct_runner_info.instance_name.split("(")[1].replace(")", "")
        LOGGER.info("Updating SCT Runner %s with tags: %s...", cloud_instance_name, tags_to_create)
        cloud_instance.create_tags(Resources=[cloud_instance_name], Tags=tags_to_create)
        LOGGER.info("Updated SCT Runner %s with tags: %s successfully.", cloud_instance_name, tags_to_create)


class GceSctRunner(SctRunner):
    """Provision and configure the SCT runner on GCE."""

    CLOUD_PROVIDER = "gce"
    BASE_IMAGE = (
        "https://www.googleapis.com/compute/v1/projects/ubuntu-os-cloud/global/images/family/ubuntu-2604-lts-amd64"
    )
    SOURCE_IMAGE_REGION = "us-east1"  # where the source Runner image will be created and copied to other regions
    IMAGE_BUILDER_INSTANCE_TYPE = "e2-standard-2"
    REGULAR_TEST_INSTANCE_TYPE = "e2-standard-2"  # 2 vcpus, 8G
    LONGTERM_TEST_INSTANCE_TYPE = "e2-standard-4"  # 2 vcpus, 16G,

    FAMILY = "sct-runner-image"
    SCT_NETWORK = "qa-vpc"

    # GCE nested virtualization rules out E2, H4D, every memory-optimized series (M1, M2, M3,
    # M4, X4) and everything on AMD or Arm silicon - which drops N2D, C2D, C3D (AMD EPYC) and
    # T2D/T2A along with the GPU series. That leaves the Intel general- and compute-optimized
    # families below.
    # See: https://docs.cloud.google.com/compute/docs/instances/nested-virtualization/overview
    NESTED_VIRTUALIZATION_INSTANCE_FAMILIES = ("n1", "n2", "c2", "c3")

    def __init__(self, region_name: str, availability_zone: str, params: SCTConfiguration):
        availability_zone = availability_zone or params.get("availability_zone") or random_zone(region_name)
        assert availability_zone, "Availability zone is required for GCE"
        availability_zone = availability_zone.split(",")[0]  # in case multiple AZs are given, take the first one
        assert len(availability_zone) == 1, f"Invalid AZ: {availability_zone}, availability-zone is one-letter a-z."

        super().__init__(region_name=region_name, availability_zone=availability_zone, params=params)
        self.gce_region = region_name
        self.gce_source_region = self.SOURCE_IMAGE_REGION
        self.images_client, info = get_gce_compute_images_client()
        self.project_name = info["project_id"]
        self.instances_client, _ = get_gce_compute_instances_client()
        self._instance_name = None

    def region_az(self, region_name: str, availability_zone: str) -> str:
        if availability_zone:
            return f"{region_name}-{availability_zone}"
        return region_name

    @cached_property
    def zone(self) -> str:
        return self.region_az(region_name=self.region_name, availability_zone=self.availability_zone)

    @property
    def instance_name(self) -> str:
        return self._instance_name

    @instance_name.setter
    def instance_name(self, new_name: str) -> None:
        self._instance_name = new_name

    @property
    def instance(self) -> compute_v1.Instance:
        return self.instances_client.get(project=self.project_name, zone=self.zone, instance=self.instance_name)

    @cached_property
    def image_name(self) -> str:
        return f"sct-runner-{self.VERSION.replace('.', '-')}"

    @cached_property
    def key_pair(self) -> SSHKey:
        return KeyStore().get_ssh_key_pair(name="scylla_test_id_ed25519")

    def _image(self, image_type: ImageType = ImageType.SOURCE) -> Any:
        try:
            return self.images_client.get(image=self.image_name, project=self.project_name)
        except google.api_core.exceptions.NotFound:
            return None

    @staticmethod
    def set_tags(sct_runner_info: SctRunnerInfo, tags: dict):
        tags_to_create = {str(k): str(v).lower() for k, v in tags.items()}
        LOGGER.info("Setting SCT runner labels to: %s", tags_to_create)
        instances_client, info = get_gce_compute_instances_client()
        gce_set_labels(
            instances_client=instances_client,
            instance=sct_runner_info.instance,
            new_labels=tags_to_create,
            project=info["project_id"],
            zone=sct_runner_info.region_az,
        )
        LOGGER.info("SCT runner tags set to: %s", tags_to_create)

    @staticmethod
    def tags_to_labels(tags: dict[str, str]) -> dict[str, str]:
        return {key.lower(): value.lower().replace(".", "_") for key, value in tags.items()}

    def _create_instance(
        self,
        instance_type: str,
        base_image: Any,
        tags: dict[str, str],
        instance_name: str,
        root_disk_size_gb: int = 0,
        region_az: str = "",
        test_duration: int | None = None,
        address_pool: str | None = None,
    ) -> Any:
        LOGGER.info("Creating instance...")
        disks = [
            disk_from_image(
                disk_type=f"projects/{self.project_name}/zones/{region_az}/diskTypes/pd-ssd",
                disk_size_gb=root_disk_size_gb or self.instance_root_disk_size(test_duration),
                boot=True,
                source_image=base_image,
                auto_delete=True,
            )
        ]

        if address_pool:
            LOGGER.info("Use External IP address from `%s' pool...", address_pool)
            addresses_client, info = get_gce_compute_addresses_client()
            unassigned_addresses = list(
                addresses_client.list(
                    request=compute_v1.ListAddressesRequest(
                        project=info["project_id"],
                        region=region_az.rsplit("-", maxsplit=1)[0],
                        filter=f"labels.sct-runner-pool={address_pool} AND status=RESERVED",
                    )
                )
            )
            if not unassigned_addresses:
                raise Exception(f"There are no unassigned External IP addresses in `{address_pool}' pool")
            external_ipv4 = random.choice(unassigned_addresses).address
        else:
            external_ipv4 = None

        instance_family = instance_type.split("-", maxsplit=1)[0] if "-" in instance_type else ""
        nested_virt = instance_family in self.NESTED_VIRTUALIZATION_INSTANCE_FAMILIES
        if nested_virt:
            LOGGER.info(
                "Enabling nested virtualization for instance type %s (family: %s)", instance_type, instance_family
            )

        instance = create_instance(
            project_id=self.project_name,
            zone=region_az,
            machine_type=instance_type,
            instance_name=instance_name,
            network_name=self.SCT_NETWORK,
            disks=disks,
            external_access=True,
            external_ipv4=external_ipv4,
            enable_nested_virtualization=nested_virt,
            metadata=tags
            | {
                "launch_time": get_current_datetime_formatted(),
                "block-project-ssh-keys": "true",
                "ssh-keys": f"{self.LOGIN_USER}:{self.key_pair.public_key.decode()}",
            },
            service_accounts=[
                {
                    "email": KeyStore().get_gcp_credentials()["client_email"],
                    "scopes": ["https://www.googleapis.com/auth/cloud-platform"],
                }
            ],
        )
        LOGGER.info("Got public IP: %s", self.get_instance_public_ip(instance))
        self.instance_name = instance_name

        return instance

    def _stop_image_builder_instance(self, instance: Any) -> None:
        operation = self.instances_client.stop(instance=instance.name, project=self.project_name, zone=self.zone)
        wait_for_extended_operation(operation, "Wait for the image builder instance to stop")

    def _terminate_image_builder_instance(self, instance: Any) -> None:
        self.instances_client.delete(instance=instance.name, project=self.project_name, zone=self.zone)

    def _get_instance_id(self) -> Any:
        return self.instance.name

    def get_instance_public_ip(self, instance: Any) -> str:
        return gce_public_addresses(instance)[0]

    def _create_image(self, instance: Any) -> Any:
        images_client, _ = get_gce_compute_images_client()

        image = compute_v1.Image()
        image.name = self.image_name
        image.source_disk = instance.disks[0].source
        image.description = self.IMAGE_DESCRIPTION
        image.family = self.FAMILY
        image.labels = self.tags_to_labels(tags=self.image_tags)

        operation = images_client.insert(project=self.project_name, image_resource=image)
        wait_for_extended_operation(operation, "Wait for image creation")

        return images_client.get(project=self.project_name, image=self.image_name)

    def _get_image_id(self, image: Any) -> Any:
        return image.id

    def _copy_source_image_to_region(self) -> None:
        LOGGER.debug("gce images are global, not need to copy")

    def _get_base_image(self, image: Optional[Any] = None) -> Any:
        if image is None:
            image = self.image
        return image.self_link

    @classmethod
    def list_sct_runners(cls, verbose: bool = True) -> list[SctRunnerInfo]:
        sct_runners = []
        instances = []
        for project in SUPPORTED_PROJECTS:
            with environment(SCT_GCE_PROJECT=project):
                instances += list_instances_gce(tags_dict={"NodeType": cls.NODE_TYPE}, verbose=verbose)
        for instance in instances:
            tags = gce_meta_to_dict(instance.metadata)
            region = instance.zone.split("/")[-1]
            if launch_time := tags.get("launch_time"):
                try:
                    launch_time = datetime_from_formatted(date_string=launch_time)
                except ValueError as exc:
                    LOGGER.warning("Value of `launch_time' tag is invalid: %s", exc)
                    launch_time = None
            if not launch_time:
                create_time = instance.creation_timestamp
                LOGGER.info("`launch_time' tag is empty or invalid, fallback to creation time: %s", create_time)
                launch_time = datetime.datetime.fromisoformat(create_time)
            sct_runners.append(
                SctRunnerInfo(
                    sct_runner_class=cls,
                    cloud_service_instance=None,  # we don't need it for GCE
                    region_az=region,
                    instance=instance,
                    instance_name=instance.name,
                    public_ips=gce_public_addresses(instance),
                    test_id=tags.get("TestId"),
                    launch_time=launch_time,
                    keep=tags.get("keep"),
                    keep_action=tags.get("keep_action"),
                    logs_collected=str_to_bool(tags.get("logs_collected")),
                )
            )
        return sct_runners

    @staticmethod
    def terminate_sct_runner_instance(sct_runner_info: SctRunnerInfo) -> None:
        instance = sct_runner_info.instance
        instances_client, info = get_gce_compute_instances_client()
        res = instances_client.delete(
            instance=instance.name, project=info["project_id"], zone=instance.zone.split("/")[-1]
        )
        res.done()


class AzureSctRunner(SctRunner):
    """Provision and configure the SCT runner on Azure."""

    CLOUD_PROVIDER = "azure"
    GALLERY_IMAGE_NAME = "sct-runner"
    GALLERY_IMAGE_VERSION = f"{SctRunner.VERSION}.0"  # Azure requires to have it in `X.Y.Z' format
    BASE_IMAGE = {
        "publisher": "canonical",
        "offer": "ubuntu-26_04-lts",
        "sku": "server",
        "version": "latest",
    }
    SOURCE_IMAGE_REGION = AzureRegion.SCT_GALLERY_REGION
    IMAGE_BUILDER_INSTANCE_TYPE = "Standard_D2_v4"
    REGULAR_TEST_INSTANCE_TYPE = "Standard_D2_v4"  # 2 vcpus, 8G, recommended by Ubuntu 20.04 LTS image publisher
    LONGTERM_TEST_INSTANCE_TYPE = "Standard_E2s_v3"  # 2 vcpus, 16G, recommended by Ubuntu 20.04 LTS image publisher

    def __init__(self, region_name: str, availability_zone: str, params: SCTConfiguration):
        super().__init__(region_name=region_name, availability_zone=availability_zone, params=params)
        self.azure_service = AzureService.real_cloud()
        self.azure_region = AzureRegion(region_name=region_name, azure_service=self.azure_service)
        self.azure_region_source = AzureRegion(region_name=self.SOURCE_IMAGE_REGION, azure_service=self.azure_service)
        self._instance = None

    def region_az(self, region_name: str, availability_zone: str) -> str:
        return f"{region_name}-{availability_zone}"

    @property
    def instance(self) -> VmInstance | VirtualMachine:
        return self._instance

    @instance.setter
    def instance(self, new_instance_value: VmInstance | VirtualMachine):
        self._instance = new_instance_value

    @cached_property
    def image_name(self) -> str:
        return f"sct-runner-{self.VERSION}"

    @cached_property
    def key_pair(self) -> SSHKey:
        return KeyStore().get_ssh_key_pair(name="scylla_test_id_ed25519")

    def _image(self, image_type: ImageType = ImageType.SOURCE) -> Any:
        with suppress(AzureResourceNotFoundError):
            gallery_image_version = self.azure_region.get_gallery_image_version(
                gallery_image_name=self.GALLERY_IMAGE_NAME,
                gallery_image_version_name=self.GALLERY_IMAGE_VERSION,
            )
            if image_type is ImageType.SOURCE:
                return gallery_image_version
            elif image_type is ImageType.GENERAL:
                for target_region in gallery_image_version.publishing_profile.target_regions:
                    if region_name_to_location(target_region.name) == self.azure_region.location:
                        return gallery_image_version
        return None

    def _create_instance(
        self,
        instance_type: str,
        base_image: Any,
        tags: dict[str, str],
        instance_name: str,
        root_disk_size_gb: int = 0,
        region_az: str = "",
        test_duration: int | None = None,
        address_pool: str | None = None,
    ) -> Any:
        if address_pool:
            raise NotImplementedError("--address-pool is not implement for Azure yet")

        if base_image is self.BASE_IMAGE:
            azure_region = self.azure_region_source
            additional_kwargs = {
                "os_state": AzureOsState.GENERALIZED,
                "computer_name": self.image_name.replace(".", "-"),
                "admin_username": self.LOGIN_USER,
                "admin_public_key": self.key_pair.public_key.decode(),
                "enable_accelerated_networking": False,
            }
            self.instance = azure_region.create_virtual_machine(
                vm_name=instance_name,
                vm_size=instance_type,
                image=base_image,
                disk_size=root_disk_size_gb or self.instance_root_disk_size(test_duration=test_duration),
                tags=tags | {"launch_time": get_current_datetime_formatted()},
                **additional_kwargs,
            )

            return self.instance
        else:
            test_id = tags["TestId"]
            provisioner = provisioner_factory.create_provisioner(
                backend="azure",
                test_id=test_id,
                region=self.azure_region.location,
                availability_zone=self.availability_zone,
                azure_network_interfaces=self._network_interfaces(),
                azure_service=self.azure_service,
            )
            vm_params = InstanceDefinition(
                name=instance_name,
                image_id=base_image["id"],
                type=instance_type,
                user_name=self.LOGIN_USER,
                ssh_key=self.key_pair,
                tags=tags | {"launch_time": get_current_datetime_formatted()},
                root_disk_size=root_disk_size_gb or self.instance_root_disk_size(test_duration=test_duration),
                user_data=None,
                use_public_ip=True,
            )
            self.instance = provisioner.get_or_create_instance(
                definition=vm_params, pricing_model=PricingModel.ON_DEMAND
            )
            return self.instance

    def _network_interfaces(self) -> list[dict]:
        """The single NIC of the runner, dual-stack when the test configuration enables IPv6.

        The runner always has one interface - 'scylla_network_config' describes the DB nodes -
        but it needs a routable IPv6 address whenever it has to reach them over IPv6. An Azure IPv6
        Public IP is billed, so an IPv4-only run gets none.

        The runner shares its resource group with the nodes of the same test, so requesting IPv6
        here also makes the VNet dual-stack from the start, before the first node is created.
        """
        ipv6 = azure_ipv6_enabled(self.params)
        return [{"subnet": DEFAULT_AZURE_SUBNET_NAME, "public_ip": True, "ipv6": ipv6, "public_ipv6": ipv6}]

    def _stop_image_builder_instance(self, instance: Any) -> None:
        self.azure_region_source.deallocate_virtual_machine(vm_name=instance.name)

    def _terminate_image_builder_instance(self, instance: Any) -> None:
        self.azure_service.delete_virtual_machine(virtual_machine=instance)

    def _get_instance_id(self) -> Any:
        return self.instance.id or self.instance.vm_id

    def get_instance_public_ip(self, instance: Any) -> str:
        if isinstance(instance, VmInstance):
            return instance.public_ip_address
        return self.azure_service.get_virtual_machine_ips(virtual_machine=instance).public_ip

    def _create_image(self, instance: Any) -> Any:
        self.azure_region.create_gallery_image(
            gallery_image_name=self.GALLERY_IMAGE_NAME,
            os_state=AzureOsState.SPECIALIZED,
        )
        self.azure_region.create_gallery_image_version(
            gallery_image_name=self.GALLERY_IMAGE_NAME,
            gallery_image_version_name=self.GALLERY_IMAGE_VERSION,
            source_id=instance.id,
            tags=self.image_tags,
        )

    def _get_image_id(self, image: Any) -> Any:
        return image.name

    def _copy_source_image_to_region(self) -> None:
        self.azure_region.append_target_region_to_image_version(
            gallery_image_name=self.GALLERY_IMAGE_NAME,
            gallery_image_version_name=self.GALLERY_IMAGE_VERSION,
            region_name=self.region_name,
        )

    def _get_base_image(self, image: Optional[Any] = None) -> Any:
        if image is None:
            image = self.image
        if isinstance(image, GalleryImageVersion):
            return {"id": image.id}
        return image

    @classmethod
    def list_sct_runners(cls, verbose: bool = True) -> list[SctRunnerInfo]:
        azure_service = AzureService.real_cloud()
        sct_runners = []
        for instance in list_instances_azure(
            tags_dict={"NodeType": cls.NODE_TYPE}, verbose=verbose, azure_service=azure_service
        ):
            if launch_time := instance.tags.get("launch_time") or None:
                try:
                    launch_time = datetime_from_formatted(date_string=launch_time)
                except ValueError as exc:
                    LOGGER.warning("Value of `launch_time' tag is invalid: %s", exc)
                    launch_time = None
            region_az = instance.location + "" if not instance.zones else instance.zones[0]
            sct_runners.append(
                SctRunnerInfo(
                    sct_runner_class=cls,
                    cloud_service_instance=azure_service,
                    region_az=region_az,
                    instance=instance,
                    instance_name=instance.name,
                    public_ips=[azure_service.get_virtual_machine_ips(virtual_machine=instance).public_ip],
                    launch_time=launch_time,
                    test_id=instance.tags.get("TestId"),
                    keep=instance.tags.get("keep"),
                    keep_action=instance.tags.get("keep_action"),
                    logs_collected=str_to_bool(instance.tags.get("logs_collected")),
                )
            )
        return sct_runners

    @staticmethod
    def terminate_sct_runner_instance(sct_runner_info: SctRunnerInfo) -> None:
        sct_runner_info.cloud_service_instance.delete_virtual_machine(virtual_machine=sct_runner_info.instance)

    @staticmethod
    def set_tags(sct_runner_info: SctRunnerInfo, tags: dict):
        resource_mgmt_client = sct_runner_info.cloud_service_instance.resource
        instance: VirtualMachine = sct_runner_info.instance

        tags_to_create = {str(k): str(v) for k, v in tags.items()}
        params = TagsPatchResource(operation=TagsPatchOperation.MERGE, properties=Tags(tags=tags_to_create))
        LOGGER.info("Setting SCT runner labels to: %s", tags_to_create)
        resource_mgmt_client.tags.begin_update_at_scope(scope=instance.id, parameters=params)
        LOGGER.info("SCT runner tags set to: %s", tags_to_create)


class OciSctRunner(SctRunner):
    """Provision and configure the SCT runner on OCI."""

    CLOUD_PROVIDER = "oci"
    SOURCE_IMAGE_REGION = "us-ashburn-1"  # where the source Runner image will be created and copied to other regions
    IMAGE_BUILDER_INSTANCE_TYPE = "VM.Standard.E4.Flex-2-2"
    REGULAR_TEST_INSTANCE_TYPE = "VM.Standard.E4.Flex-2-8"  # 2 vcpus, 8G
    LONGTERM_TEST_INSTANCE_TYPE = "VM.Standard.E4.Flex-4-16"  # 4 vcpus, 16G
    OCI_CLI_VERSION = "3.76.2"  # Pinned version for reproducibility

    # Custom Ubuntu 26.04 image created by upgrading 24.04 in-place.
    # OCI marketplace does not have Ubuntu 26.04 yet; this image was built
    # from the marketplace 24.04 image via do-release-upgrade -d.
    # Switch to get_ubuntu_image_ocid(version="26.04") once Canonical publishes
    # an official 26.04 image to the OCI marketplace.
    BASE_IMAGE = "ocid1.image.oc1.iad.aaaaaaaa25pea47rb7sjmv7wwrap2y53nbr6iumxqxxdffil4nfjjtqqjtiq"

    # TODO: use following instead of the hardcoded custom image ID when OCI gets official Ubuntu26
    # @cached_property
    # def BASE_IMAGE(self) -> str:
    #     """Get the latest Ubuntu 26.04 image for the source region."""
    #     return get_ubuntu_image_ocid(
    #         compartment_id=self.oci_region_src.compartment_id,
    #         region=self.SOURCE_IMAGE_REGION,
    #         version="26.04",
    #     )

    def __init__(self, region_name: str, availability_zone: str, params: SCTConfiguration):
        availability_zone = availability_zone or (params.get("availability_zone") if params else "")
        assert availability_zone, "Availability zone is required for OCI"
        availability_zone = availability_zone.split(",")[0]  # in case multiple AZs are given, take the first one

        super().__init__(region_name=region_name, availability_zone=availability_zone, params=params)
        self.oci_service = OciService()

        self.oci_region = OciRegion(region_name=region_name)
        self.compute_client = self.oci_service.get_compute_client(region_name)
        self.network_client = self.oci_service.get_network_client(region_name)

        self.oci_region_src = OciRegion(region_name=self.SOURCE_IMAGE_REGION)
        self.compute_client_src = self.oci_service.get_compute_client(self.SOURCE_IMAGE_REGION)
        self.network_client_src = self.oci_service.get_network_client(self.SOURCE_IMAGE_REGION)

        self._instance = None
        # Map availability_zone to full AD name if needed (e.g., 'a' -> 'us-ashburn-1-AD-1')
        self._full_availability_domain = self._map_to_full_ad(self.oci_region, availability_zone)
        self._full_availability_domain_source = self._map_to_full_ad(self.oci_region_src, "a")

    def _map_to_full_ad(self, oci_region: OciRegion, az_input: str) -> str:
        """Map availability zone input to full OCI AD name.

        OCI expects full AD names like 'us-ashburn-1-AD-1'.
        Input can be a single letter ('a', 'b', etc.) or a number ('1', '2', etc.).
        """
        available_ads = oci_region.availability_domains

        if not available_ads:
            raise ValueError(f"No availability domains found in region {oci_region.region_name}")

        # If input is already a full AD name, use it
        if az_input in available_ads:
            return az_input

        # If input is a letter (a, b, c...), convert to index
        if len(az_input) == 1 and az_input.isalpha():
            index = ord(az_input.lower()) - ord("a")
        # If input is a number, use it as index
        elif az_input.isdigit():
            index = int(az_input) - 1
        else:
            # Try to find by suffix match
            for ad in available_ads:
                if ad.endswith(f"-AD-{az_input}"):
                    return ad
            raise ValueError(f"Invalid availability zone: {az_input} not found in {available_ads}")

        if 0 <= index < len(available_ads):
            return available_ads[index]

        raise ValueError(f"Availability Domain index {index} out of range for {available_ads}")

    def region_az(self, region_name: str, availability_zone: str) -> str:
        # For OCI, return a string that identifies the region-az combination
        # Format: "region-name-availability-domain" (e.g., 'us-ashburn-1-us-ashburn-1-AD-1')
        # This allows _create_instance to detect which region by checking startswith(region_name)
        if availability_zone:
            # If AZ already contains region name, just return it
            if availability_zone.startswith(region_name):
                return availability_zone
            # Otherwise prepend the region name for compatibility
            return f"{region_name}-{availability_zone}"
        return region_name

    @cached_property
    def image_name(self) -> str:
        return f"sct-runner-{self.VERSION}".replace(".", "-")

    @property
    def instance(self) -> oci.core.models.Instance:
        return self._instance

    @instance.setter
    def instance(self, new_instance_value: oci.core.models.Instance):
        self._instance = new_instance_value

    def get_compute_and_network_clients_for_instance(self, instance: Any):
        region = instance.region
        if region == self.region_name:
            return (self.compute_client, self.network_client)
        elif region == self.SOURCE_IMAGE_REGION:
            return (self.compute_client_src, self.network_client_src)
        else:
            return (
                self.oci_service.get_compute_client(region),
                self.oci_service.get_network_client(region),
            )

    @cached_property
    def key_pair(self) -> SSHKey:
        return KeyStore().get_ssh_key_pair(name="scylla_test_id_ed25519")

    def install_prereqs(self, public_ip: str, connect_timeout: Optional[int] = None) -> None:
        super().install_prereqs(public_ip=public_ip, connect_timeout=connect_timeout)

        LOGGER.info("Installing OCI CLI v%s using the official Oracle installer...", self.OCI_CLI_VERSION)
        remoter = self.get_remoter(host=public_ip, connect_timeout=connect_timeout)

        oci_installer_curl = curl_with_retry(
            "https://raw.githubusercontent.com/oracle/oci-cli/master/scripts/install/install.sh",
            silent=True,
            follow_redirects=True,
            fail_early=True,
            output="/tmp/oci_install.sh",
            extra_flags="-S",
        )
        remoter.sudo(
            shell_script_cmd(
                quote="'",
                cmd=f"{oci_installer_curl} && chmod +x /tmp/oci_install.sh",
            )
        )
        remoter.sudo(
            shell_script_cmd(
                quote="'",
                cmd=(
                    f"OCI_CLI_SUPPRESS_PROMPT=True bash /tmp/oci_install.sh"
                    f" --oci-cli-version {self.OCI_CLI_VERSION}"
                    f" --install-dir /opt/oracle/oci-cli"
                    f" --exec-dir /usr/local/bin"
                    f" --accept-all-defaults"
                ),
            )
        )

        result = remoter.sudo(shell_script_cmd(quote="'", cmd="/usr/local/bin/oci --version"))
        LOGGER.info("OCI CLI installed: %s", result.stdout.strip())

        remoter.sudo(shell_script_cmd(quote="'", cmd="rm -f /tmp/oci_install.sh"))
        # Flush all dirty pages to disk before we stop the instance.
        # OCI's SOFTSTOP sends ACPI shutdown but we belt-and-suspenders
        # with an explicit sync so pip-generated entry-point scripts
        # (which are NOT fsynced by pip) survive the snapshot.
        remoter.sudo(shell_script_cmd(quote="'", cmd="sync"))
        remoter.stop()

    def _image(self, image_type: ImageType = ImageType.SOURCE) -> Any:
        if image_type == ImageType.SOURCE:
            compute_client = self.compute_client_src
        elif image_type == ImageType.GENERAL:
            compute_client = self.compute_client
        else:
            raise ValueError(f"Unknown Image type: {image_type}")

        try:
            images = oci.pagination.list_call_get_all_results_generator(
                compute_client.list_images,
                yield_mode="record",
                compartment_id=self.oci_region.compartment_id,
                display_name=self.image_name,
                sort_by="TIMECREATED",
                sort_order="DESC",
            )
            desired_states = {"AVAILABLE", "EXPORTING"}
            while current_image := next(images, None):
                if current_image.lifecycle_state in desired_states:
                    # Return the most recent image
                    return current_image
        except oci.exceptions.ServiceError as exc:
            LOGGER.debug("Error listing images: %s", exc)

        return None

    def _create_instance(  # noqa: PLR0914
        self,
        instance_type: str,
        base_image: Any,
        tags: dict[str, str],
        instance_name: str,
        root_disk_size_gb: int = 0,
        region_az: str = "",
        test_duration: int | None = None,
        address_pool: str | None = None,
    ) -> Any:
        if address_pool:
            raise NotImplementedError("--address-pool is not implemented for OCI yet")

        compute_client = self.compute_client
        oci_region = self.oci_region
        full_ad = self._full_availability_domain
        network_client = self.network_client

        # Get or create public subnet for the SCT runner instance
        subnet = oci_region.subnet(public=True)
        if not subnet:
            LOGGER.info("Public subnet not found in %s, creating it...", self.oci_region.region_name)
            # Ensure the VCN and security list exist first
            _ = oci_region.vcn  # This will create VCN if it doesn't exist
            _ = oci_region.security_list  # This will create security list if it doesn't exist
            _ = oci_region.internet_gateway  # This will create internet gateway for outbound connectivity
            # Create the subnet
            subnet = oci_region.create_subnet(public=True)
            if not subnet:
                raise Exception(
                    f"Failed to get and/or create a public subnet in {self.oci_region.region_name}. "
                    f"Use `hydra prepare-regions --cloud-provider oci --region-name {self.region_name}' "
                    f"to create cloud env!"
                )

        oci_region.validate_dns_infrastructure(subnet=subnet, public=True)

        LOGGER.info("Creating instance...")

        vnic_details = CreateVnicDetails(
            subnet_id=subnet.id,
            assign_public_ip=True,
            assign_ipv6_ip=True,
            assign_private_dns_record=True,
            hostname_label=build_hostname_label(instance_name, "runner"),
            defined_tags={TAG_NAMESPACE: tags},
        )

        # For flexible instances, we need to specify ShapeConfig
        # Standard.E4.Flex can have 1-32 OCPUs and 1-192 GB memory
        # Determine OCPU and memory based on instance type
        shape_type, ocpus, memory_in_gbs = instance_type.split("-")
        ocpus = float(ocpus)
        memory_in_gbs = float(memory_in_gbs)

        # Create shape config based on available class
        if LaunchInstanceShapeConfig:
            shape_config = LaunchInstanceShapeConfig(
                ocpus=ocpus,
                memory_in_gbs=memory_in_gbs,
            )
        else:
            # Fallback: pass as dict if class is not available
            shape_config = {
                "ocpus": ocpus,
                "memory_in_gbs": memory_in_gbs,
            }

        cloud_init_script = (Path(__file__).parent / "runner_configs" / "oci-sct-runner-cloud-config.yaml").read_text()
        # Prepare metadata with optional cloud-init script
        metadata = {
            "ssh_authorized_keys": self.key_pair.public_key.decode(),
            "user_data": base64.b64encode(cloud_init_script.encode()).decode(),
        }

        # Without explicit source details OCI sizes the boot volume from the image (50G), regardless of
        # `root_disk_size_runner' / `--root-disk-size-gb', which left OCI runners with roughly a third of
        # the space their AWS/GCE/Azure counterparts get and ran them out of disk during log collection.
        source_details = build_image_source_details(
            image_id=base_image,
            root_disk_size_gb=root_disk_size_gb or self.instance_root_disk_size(test_duration),
            name=instance_name,
        )

        instance_details = LaunchInstanceDetails(
            availability_domain=full_ad,
            compartment_id=oci_region.compartment_id,
            display_name=instance_name,
            source_details=source_details,
            shape=shape_type,
            shape_config=shape_config,
            create_vnic_details=vnic_details,
            metadata=metadata,
            defined_tags={TAG_NAMESPACE: tags | {"launch_time": get_current_datetime_formatted()}},
        )

        response = compute_client.launch_instance(instance_details)
        instance = response.data

        LOGGER.info("Instance created: %s. Waiting for it to be running...", instance.id)
        instance = wait_for_instance_state(
            compute_client=compute_client,
            instance_id=instance.id,
            target_state="RUNNING",
            timeout=600,
        )

        LOGGER.info("Instance %s is running. Waiting for public IP...", instance.id)
        self.instance = instance

        public_ips = oci_public_addresses(
            instance=instance,
            compute_client=compute_client,
            network_client=network_client,
        )

        if public_ips:
            LOGGER.info("Got public IP: %s", public_ips[0])
        else:
            LOGGER.warning("No public IP found for instance %s", instance.id)

        return instance

    def _stop_image_builder_instance(self, instance: Any) -> None:
        compute_client, _ = self.get_compute_and_network_clients_for_instance(instance)
        # SOFTSTOP sends an ACPI shutdown signal so the OS flushes dirty
        # pages before powering off. The default STOP is a hard power-off
        # that can leave freshly-written files (e.g. pip entry-points)
        # as 0-byte in the resulting image snapshot.
        compute_client.instance_action(instance_id=instance.id, action="SOFTSTOP")
        wait_for_instance_state(
            compute_client=compute_client,
            instance_id=instance.id,
            target_state="STOPPED",
        )

    def _terminate_image_builder_instance(self, instance: Any) -> None:
        compute_client, _ = self.get_compute_and_network_clients_for_instance(instance)
        compute_client.terminate_instance(instance_id=instance.id)

    def _get_instance_id(self) -> Any:
        return self.instance.id

    def get_instance_public_ip(self, instance: Any) -> str:
        compute_client, network_client = self.get_compute_and_network_clients_for_instance(instance)
        public_ips = oci_public_addresses(
            instance=instance,
            compute_client=compute_client,
            network_client=network_client,
        )
        if public_ips:
            return public_ips[0]
        raise Exception(f"No public IP found for instance {instance.id}")

    def _create_image(self, instance: Any) -> Any:
        image_details = CreateImageDetails(
            compartment_id=self.oci_region_src.compartment_id,
            display_name=self.image_name,
            instance_id=instance.id,
            defined_tags={TAG_NAMESPACE: self.image_tags},
        )

        response = self.compute_client_src.create_image(image_details)
        image_id = response.data.id

        LOGGER.info("Image created: %s. Waiting for it to be available...", image_id)
        image = wait_for_image_state(
            compute_client=self.compute_client_src,
            image_id=image_id,
            target_state="AVAILABLE",
        )

        return image

    def _get_image_id(self, image: Any) -> Any:
        return image.id

    def _copy_source_image_to_region(self) -> None:
        """Copy the source image from SOURCE_IMAGE_REGION to the target region.

        OCI doesn't have a direct image copy API like AWS. The process involves:
        1. Export the source image to Object Storage in the source region
        2. Copy the object to the destination region's Object Storage
        3. Import the image from Object Storage in the destination region
        """
        if self.region_name == self.SOURCE_IMAGE_REGION:
            LOGGER.info("Image is already in the source region, skipping copy")
            return

        # Check if image already exists in destination region
        existing_image = self._image(image_type=ImageType.GENERAL)
        if existing_image:
            LOGGER.info(
                "Image '%s' already exists in %s (OCID: %s). Skipping copy.",
                self.image_name,
                self.region_name,
                existing_image.id,
            )
            return

        LOGGER.info("Starting image copy from %s to %s", self.SOURCE_IMAGE_REGION, self.region_name)

        # Get clients for source and destination regions
        source_os_client = self.oci_service.get_object_storage_client(region=self.SOURCE_IMAGE_REGION)
        source_wr_client = self.oci_service.get_work_request_client(region=self.SOURCE_IMAGE_REGION)

        dest_os_client = self.oci_service.get_object_storage_client(region=self.region_name)

        # Get Object Storage namespace
        namespace = source_os_client.get_namespace().data
        LOGGER.info("Using Object Storage namespace: %s", namespace)

        # Setup bucket names and object name
        source_bucket = f"scylla-image-export-{self.SOURCE_IMAGE_REGION}"
        dest_bucket = f"scylla-image-export-{self.region_name}"
        object_name = f"{self.image_name}.oci"

        # Get source image
        source_image = self._image(image_type=ImageType.SOURCE)
        if not source_image:
            raise RuntimeError(f"Source image '{self.image_name}' not found in {self.SOURCE_IMAGE_REGION}")

        # Step 1: Ensure buckets exist
        LOGGER.info("Step 1/4: Ensuring Object Storage buckets exist...")
        create_bucket_if_missing(
            os_client=source_os_client,
            bucket_name=source_bucket,
            compartment_id=self.oci_region_src.compartment_id,
            namespace=namespace,
        )
        create_bucket_if_missing(
            os_client=dest_os_client,
            bucket_name=dest_bucket,
            compartment_id=self.oci_region.compartment_id,
            namespace=namespace,
        )

        # Check if object already exists in destination bucket
        try:
            dest_os_client.head_object(namespace_name=namespace, bucket_name=dest_bucket, object_name=object_name)
            LOGGER.info("Object '%s' already exists in destination bucket. Skipping export and copy.", object_name)
            skip_export_copy = True
        except oci.exceptions.ServiceError:
            skip_export_copy = False

        if not skip_export_copy:
            # Step 2: Export image to Object Storage in source region
            LOGGER.info("Step 2/4: Exporting image to Object Storage in %s...", self.SOURCE_IMAGE_REGION)
            export_image_to_object_storage(
                compute_client=self.compute_client_src,
                work_request_client=source_wr_client,
                os_client=source_os_client,
                image_id=source_image.id,
                bucket_name=source_bucket,
                namespace=namespace,
                object_name=object_name,
            )

            # Step 3: Copy object to destination region
            LOGGER.info("Step 3/4: Copying object to %s...", self.region_name)
            copy_object_to_region(
                os_client=source_os_client,
                namespace=namespace,
                source_bucket=source_bucket,
                source_object_name=object_name,
                dest_region=self.region_name,
                dest_bucket=dest_bucket,
                dest_object_name=object_name,
            )
        else:
            LOGGER.info("Skipping Step 2 (Export) and Step 3 (Copy) as object already exists in destination.")

        # Step 4: Import image in destination region
        LOGGER.info("Step 4/4: Importing image in %s...", self.region_name)

        # Check one more time if image was created while we were copying
        existing_image = self._image(image_type=ImageType.GENERAL)
        if existing_image:
            LOGGER.info(
                "Image '%s' already exists in %s (OCID: %s). Skipping import.",
                self.image_name,
                self.region_name,
                existing_image.id,
            )
            return

        imported_image = import_image_from_object_storage(
            compute_client=self.compute_client,
            compartment_id=self.oci_region.compartment_id,
            image_name=self.image_name,
            bucket_name=dest_bucket,
            namespace=namespace,
            object_name=object_name,
            defined_tags={TAG_NAMESPACE: self.image_tags},
        )

        LOGGER.info("✓ Image successfully copied to %s (OCID: %s)", self.region_name, imported_image.id)

    def _get_base_image(self, image: Optional[Any] = None) -> Any:
        if image is None:
            image = self.image
        if image:
            return image.id
        # Fallback to getting the latest Ubuntu image if no custom image found
        return get_ubuntu_image_ocid(
            compartment_id=self.oci_region.compartment_id,
            region=self.region_name,
            version="24.04",
        )

    @classmethod
    def list_sct_runners(cls, verbose: bool = True) -> list[SctRunnerInfo]:
        sct_runners = []
        instances = list_instances_oci(
            tags_dict={"NodeType": cls.NODE_TYPE},
            verbose=verbose,
        )

        for instance in instances:
            tags = (instance.defined_tags or {}).get(TAG_NAMESPACE, {})
            if launch_time := tags.get("launch_time"):
                try:
                    launch_time = datetime_from_formatted(date_string=launch_time)
                except ValueError as exc:
                    LOGGER.warning("Value of `launch_time' tag is invalid: %s", exc)
                    launch_time = None

            if not launch_time:
                create_time = instance.time_created
                LOGGER.info("`launch_time' tag is empty or invalid, fallback to creation time: %s", create_time)
                launch_time = create_time.replace(tzinfo=pytz.utc) if hasattr(create_time, "replace") else create_time

            # Get compute and network clients for this region
            oci_service = OciService()
            compute_client = oci_service.get_compute_client(instance.region)
            network_client = oci_service.get_network_client(instance.region)

            public_ips = oci_public_addresses(
                instance=instance,
                compute_client=compute_client,
                network_client=network_client,
            )

            sct_runners.append(
                SctRunnerInfo(
                    sct_runner_class=cls,
                    cloud_service_instance=compute_client,
                    region_az=instance.availability_domain,
                    instance=instance,
                    instance_name=instance.display_name,
                    public_ips=public_ips,
                    test_id=tags.get("TestId"),
                    launch_time=launch_time,
                    keep=tags.get("keep"),
                    keep_action=tags.get("keep_action"),
                    logs_collected=str_to_bool(tags.get("logs_collected")),
                )
            )

        return sct_runners

    @staticmethod
    def terminate_sct_runner_instance(sct_runner_info: SctRunnerInfo) -> None:
        compute_client: Any = sct_runner_info.cloud_service_instance
        compute_client.terminate_instance(instance_id=sct_runner_info.instance.id)

    @staticmethod
    def set_tags(sct_runner_info: SctRunnerInfo, tags: dict) -> None:
        compute_client: Any = sct_runner_info.cloud_service_instance
        instance: oci.core.models.Instance = sct_runner_info.instance

        tags_to_create = {str(k): str(v) for k, v in tags.items()}
        LOGGER.info("Setting SCT runner defined tags to: %s", tags_to_create)

        existing_defined_tags = instance.defined_tags or {}
        our_tags = existing_defined_tags.get(TAG_NAMESPACE, {})
        our_tags.update(tags_to_create)
        existing_defined_tags[TAG_NAMESPACE] = our_tags

        update_details = UpdateInstanceDetails(defined_tags=existing_defined_tags)
        compute_client.update_instance(instance_id=instance.id, update_instance_details=update_details)
        LOGGER.info("SCT runner tags set to: %s", tags_to_create)


def get_sct_runner(
    cloud_provider: str, region_name: str, availability_zone: str, params: SCTConfiguration
) -> SctRunner:
    if cloud_provider == "aws":
        return AwsSctRunner(region_name=region_name, availability_zone=availability_zone, params=params)
    if cloud_provider == "gce":
        return GceSctRunner(region_name=region_name, availability_zone=availability_zone, params=params)
    if cloud_provider == "azure":
        return AzureSctRunner(region_name=region_name, availability_zone=availability_zone, params=params)
    if cloud_provider == "oci":
        return OciSctRunner(region_name=region_name, availability_zone=availability_zone, params=params)
    raise Exception(f"Unsupported Cloud provider: `{cloud_provider}")


def _get_runner_user_tag(sct_runner_info: SctRunnerInfo) -> str | None:
    if sct_runner_info.cloud_provider == "aws":
        tags = aws_tags_to_dict(sct_runner_info.instance.get("Tags", []))
        return tags.get("RunByUser")
    elif sct_runner_info.cloud_provider == "gce":
        tags = gce_meta_to_dict(sct_runner_info.instance.metadata)
        return tags.get("RunByUser")
    elif sct_runner_info.cloud_provider == "azure":
        if hasattr(sct_runner_info.instance, "tags") and sct_runner_info.instance.tags:
            return sct_runner_info.instance.tags.get("RunByUser")
    elif sct_runner_info.cloud_provider == "oci":
        tags = (sct_runner_info.instance.defined_tags or {}).get(TAG_NAMESPACE, {})
        return tags.get("RunByUser")
    return None


@contextmanager
def _real_cloud_api():
    """Talk to the real cloud API even while this process runs against minicloud.

    An sct-runner is a real instance, so discovering, tagging or terminating one has to reach
    the real provider - but a minicloud process has AWS_ENDPOINT_URL/GCE_ENDPOINT_URL pointing
    at the emulator, which answers with the emulated *guests* instead. Their DescribeInstances
    output has no LaunchTime, so runner enumeration died with `KeyError: 'LaunchTime'`:
    collect-logs then never tagged `logs_collected`, and cleanup kept the runner for 48h
    (minicloud-artifact-ami-test #23).

    Applied to the whole operation rather than the lookup alone, because not every provider
    reuses the client the lookup built: GceSctRunner.set_tags() calls
    get_gce_compute_instances_client() itself, so a scope that ended with enumeration would
    leave GCE tagging - and therefore the same 48h retention - pointed at the emulator. AWS
    reuses SctRunnerInfo.cloud_service_instance, which is constructed inside the scope.

    Used as a decorator on the entry points; everything else in the process keeps talking to
    the emulator. contextlib's ContextDecorator recreates the manager per call, so nesting
    (clean_sct_runners -> list_sct_runners) is safe.

    Azure runner code does not rely on this scope: AzureService is a singleton that may already
    hold minicloud clients, so AzureSctRunner uses AzureService.real_cloud() explicitly.
    """
    saved = {
        var: os.environ.pop(var)
        for var in ("AWS_ENDPOINT_URL", "GCE_ENDPOINT_URL", "AZURE_ENDPOINT_URL")
        if var in os.environ
    }
    try:
        yield
    finally:
        os.environ.update(saved)


@_real_cloud_api()
def list_sct_runners(
    backend: str = None, test_runner_ip: str = None, user: str = None, test_id: str | tuple = None, verbose: bool = True
) -> list[SctRunnerInfo]:
    if verbose:
        log = LOGGER.info
    else:
        log = LOGGER.debug
    log("Looking for SCT runner instances (backend is '%s')...", backend)
    if "aws" in (backend or "") or backend in ("k8s-eks", "docker"):
        sct_runner_classes = (AwsSctRunner,)
    elif "gce" in (backend or "") or backend == "k8s-gke":
        sct_runner_classes = (GceSctRunner,)
    elif "azure" in (backend or ""):
        sct_runner_classes = (AzureSctRunner,)
    elif "oci" in (backend or ""):
        sct_runner_classes = (OciSctRunner,)
    else:
        sct_runner_classes = (
            AwsSctRunner,
            GceSctRunner,
            AzureSctRunner,
            OciSctRunner,
        )
    sct_runners = chain.from_iterable(cls.list_sct_runners(verbose=False) for cls in sct_runner_classes)

    filtered_runners = []
    for runner in sct_runners:
        if test_runner_ip and test_runner_ip not in runner.public_ips:
            continue
        if user and _get_runner_user_tag(runner) != user:
            continue
        if test_id:
            if isinstance(test_id, (tuple, list)) and runner.test_id not in test_id:
                continue
            elif runner.test_id != test_id:
                continue

        filtered_runners.append(runner)

    if not filtered_runners:
        if test_runner_ip:
            LOGGER.warning("No SCT Runners were found (Backend: '%s', IP: '%s')", backend, test_runner_ip)
        elif user or test_id:
            filter_desc = []
            if user:
                filter_desc.append(f"User: '{user}'")
            if test_id:
                filter_desc.append(
                    f"TestIds: {list(test_id) if isinstance(test_id, (tuple, list)) else f'TestId: {test_id}'}"
                )
            LOGGER.warning("No SCT Runners were found (Backend: '%s', Filters: %s)", backend, ", ".join(filter_desc))
        return []

    log("%d SCT runner(s) found:\n    %s", len(filtered_runners), "\n    ".join(map(str, filtered_runners)))

    return filtered_runners


@_real_cloud_api()
def update_sct_runner_tags(backend: str = None, test_runner_ip: str = None, test_id: str = None, tags: dict = None):
    LOGGER.info("Test runner ip in update_sct_runner_tags: %s; test_id: %s", test_runner_ip, test_id)
    if not test_runner_ip and not test_id:
        raise ValueError(
            "update_sct_runner_tags requires either the test_runner_ip or test_id argument to find the runner"
        )

    runner_to_update = None

    try:
        if test_runner_ip:
            runner_to_update = list_sct_runners(backend=backend, test_runner_ip=test_runner_ip)
        elif test_id:
            runner_to_update = list_sct_runners(backend=backend, test_id=test_id, verbose=False)
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning(
            "Could not look up the SCT runner (IP: %s, test_id: %s) to update tags: %s", test_runner_ip, test_id, exc
        )
        return

    if not runner_to_update:
        LOGGER.warning(
            "Could not find SCT runner with IP: %s, test_id: %s to update tags for.", test_runner_ip, test_id
        )
        return

    try:
        runner_to_update = runner_to_update[0]
        runner_to_update.sct_runner_class.set_tags(runner_to_update, tags=tags)
        LOGGER.info("Tags on SCT runner updated with: %s", tags)
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("Could not set SCT runner tags to: %s due to exc:\n%s", tags, exc)


def _manage_runner_keep_tag_value(
    utc_now: datetime, timeout_flag: bool, test_status: str, sct_runner_info: SctRunnerInfo, dry_run: bool = False
) -> SctRunnerInfo:
    LOGGER.info(
        "Managing runner's tags. Timeout flag: %s, logs_collected: %s, dry_run: %s",
        timeout_flag,
        sct_runner_info.logs_collected,
        dry_run,
    )
    current_run_time_hrs = int((utc_now - sct_runner_info.launch_time).total_seconds() // 3600)
    if timeout_flag and sct_runner_info.logs_collected:
        new_keep_value = int(sct_runner_info.keep) - current_run_time_hrs + 6

        if new_keep_value > 0:
            if not dry_run:
                sct_runner_info.sct_runner_class.set_tags(sct_runner_info, {"keep": str(new_keep_value)})
            sct_runner_info.keep = new_keep_value
        return sct_runner_info

    if sct_runner_info.logs_collected:
        if not dry_run:
            sct_runner_info.sct_runner_class.set_tags(sct_runner_info, {"keep": "0", "keep_action": "terminate"})
        sct_runner_info.keep = 0
        sct_runner_info.keep_action = "terminate"
        return sct_runner_info
    else:
        new_keep_value = current_run_time_hrs + 48
        if not dry_run:
            sct_runner_info.sct_runner_class.set_tags(sct_runner_info, {"keep": str(new_keep_value)})
        sct_runner_info.keep = new_keep_value
        return sct_runner_info


def _process_sct_runner(
    sct_runner_info: SctRunnerInfo,
    test_status: str,
    test_runner_ip: str,
    dry_run: bool,
    force: bool,
) -> bool:
    """SSH-check, tag-manage, and optionally terminate a single SCT runner.

    Returns True if the runner was terminated, False otherwise.
    """
    LOGGER.info("Managing SCT runner: %s in region: %s", sct_runner_info.instance_name, sct_runner_info.region_az)
    cmd = 'cat /home/ubuntu/sct-results/latest/events_log/critical.log | grep "TestTimeoutEvent"'

    if sct_runner_info.cloud_provider == "aws":
        sct_runner_name = sct_runner_info.instance_name.split(" ")[0]
    else:
        sct_runner_name = sct_runner_info.instance_name

    timeout_flag = False
    # ssh_run_cmd currently only works on AWS, no point of wasting time
    # trying to lookup on AWS instance from GCP/Azure
    if sct_runner_info.public_ips and sct_runner_info.cloud_provider == "aws":
        ssh_run_cmd_result = ssh_run_cmd(
            command=cmd, test_id=sct_runner_info.test_id, node_name=sct_runner_name, force_use_public_ip=True
        )
        timeout_flag = bool(ssh_run_cmd_result.stdout) if ssh_run_cmd_result else False

    utc_now = datetime.datetime.now(tz=datetime.timezone.utc)
    LOGGER.info("UTC now: %s", utc_now)

    if not dry_run and test_runner_ip:
        _manage_runner_keep_tag_value(
            test_status=test_status,
            utc_now=utc_now,
            timeout_flag=timeout_flag,
            sct_runner_info=sct_runner_info,
            dry_run=dry_run,
        )

    if not force and sct_runner_info.keep:
        if sct_runner_info.keep_action != "terminate":
            LOGGER.info("Skip %s because keep_action `keep_action' != `terminate'", sct_runner_info)
            return False
        if sct_runner_info.launch_time is None:
            LOGGER.info("Skip %s because `launch_time' is not set", sct_runner_info)
            return False
        try:
            if (utc_now - sct_runner_info.launch_time).total_seconds() < int(sct_runner_info.keep) * 3600:
                LOGGER.info("Skip %s, too early to terminate", sct_runner_info)
                return False
        except ValueError as exc:
            LOGGER.warning("Value of `keep' tag is invalid: %s", exc)

    if dry_run:
        LOGGER.info("Skip %s because of dry-run", sct_runner_info)
        return False

    try:
        sct_runner_info.terminate()
        return True
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("Exception raised during termination of %s: %s", sct_runner_info, exc)
        return False


@_real_cloud_api()
def clean_sct_runners(
    test_status: str,
    test_runner_ip: str = None,
    backend: str = None,
    user: str = None,
    test_id: str | tuple = None,
    dry_run: bool = False,
    force: bool = False,
) -> None:
    sct_runners_list = list_sct_runners(backend=backend, test_runner_ip=test_runner_ip, user=user, test_id=test_id)

    if not dry_run and test_runner_ip and force:
        sct_runner_info = sct_runners_list[0]
        sct_runner_info.terminate()
        LOGGER.info("Forcibly terminated runner: %s", sct_runner_info)
        return

    with ThreadPoolExecutor(max_workers=min(len(sct_runners_list), 32) or 1) as executor:
        futures = [
            executor.submit(
                _process_sct_runner,
                sct_runner_info=sct_runner_info,
                test_status=test_status,
                test_runner_ip=test_runner_ip,
                dry_run=dry_run,
                force=force,
            )
            for sct_runner_info in sct_runners_list
        ]
        runners_terminated = sum(f.result() for f in as_completed(futures))

    if runners_terminated:
        LOGGER.info("Number of cleaned runners: %d", runners_terminated)
    else:
        LOGGER.info("No runners have been terminated")


class AwsFipsSctRunner(AwsSctRunner):
    VERSION = f"{SctRunner.VERSION}-v2-fips"
    BASE_IMAGE = "resolve:ssm:/aws/service/marketplace/prod-k6fgbnayirmrc/latest"
    SOURCE_IMAGE_REGION = "us-east-1"  # FIPS marketplace AMI is only available in us-east-1

    def _prereqs_apt_install_cmd(self) -> str:
        # The certified `fips` channel stays on kernel 5.4.0-1021, which has CVE-2026-98432.
        # `fips-updates` carries the fixed FIPS kernel (5.4.0-1169.180+fips1 and later) (SCT-1616)
        lines = [
            "pro enable fips-updates --assume-yes",
            "apt-get -qq -o Acquire::http::Timeout=60 -o Acquire::Retries=3 update",
            "apt-get -qq -y -o Acquire::http::Timeout=60 -o Acquire::Retries=3"
            " -o Dpkg::Options::=--force-confold full-upgrade",
        ]
        for pkg in self.PREREQS_APT_PACKAGES:
            lines.append(
                f"apt-get -qq install --no-install-recommends {pkg}"
                f' || echo "WARNING: {pkg} install failed (may conflict with FIPS-held packages), skipping"'
            )
        return "\n            ".join(lines)
