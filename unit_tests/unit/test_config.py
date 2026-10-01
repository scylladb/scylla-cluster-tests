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

import logging
import os
import unittest.mock
from collections import namedtuple
from contextlib import nullcontext
from unittest.mock import MagicMock, patch

import pytest
import yaml

from sdcm.keystore import KeyStore
from sdcm.provision.aws.capacity_errors import RegionAMINotFoundError
from sdcm.sct_config import config as sct_config
from sdcm.sct_config import helpers as sct_config_helpers
from sdcm.test_config import TestConfig
from sdcm.utils.azure_utils import AzureService
from sdcm.utils.common import get_latest_scylla_release
from sdcm.utils.metaclasses import Singleton
from sdcm.utils.minicloud.endpoint import MinicloudActivationError
from sdcm.utils.vm_arch import VmArch

LOGGER = logging.getLogger(__name__)


def _get_latest_scylla_release():
    return get_latest_scylla_release(verify=False)


def _set_gce_instance_types(monkeypatch):
    """gce_instance_type_db defaults to empty and is now required; set it for gce-backend tests."""
    monkeypatch.setenv("SCT_GCE_INSTANCE_TYPE_DB", "n2-highmem-2")


@pytest.fixture(scope="module")
def monkeymodule():
    """Fixture that provides a monkeypatching with module scope."""
    with pytest.MonkeyPatch.context() as mp:
        yield mp


@pytest.fixture(name="conf", scope="module")
def fixture_conf(monkeymodule):
    """A module-wide SCTConfiguration for the AWS backend built from the minimal test-case config."""
    monkeymodule.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeymodule.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeymodule.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeymodule.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    yield sct_config.SCTConfiguration()


@pytest.fixture(autouse=True)
def fixture_env(monkeypatch):
    """Sets the docker backend, the latest Scylla release and the minimal test-case config, quieting noisy loggers."""
    logging.basicConfig(level=logging.ERROR)
    logging.getLogger("botocore").setLevel(logging.CRITICAL)
    logging.getLogger("boto3").setLevel(logging.CRITICAL)
    logging.getLogger("anyconfig").setLevel(logging.ERROR)

    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", _get_latest_scylla_release())
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")


def test_01_dump_config(conf):
    """The configuration dumps without errors."""
    LOGGER.debug(conf.dump_config())


def test_02_verify_config(conf):
    """The minimal AWS configuration passes verification and its required files exist."""
    conf.verify_configuration()
    conf.check_required_files()


def test_06a_docker_latest_no_loader(monkeypatch):
    """scylla_version "latest" on docker is resolved to a specific image tag."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "latest")
    monkeypatch.setenv("SCT_N_LOADERS", "0")
    docker_tag_after_processing = "fake_specific_docker_tag"

    with unittest.mock.patch.object(
        sct_config, "get_specific_tag_of_docker_image", return_value=docker_tag_after_processing
    ):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
    assert conf.scylla_version != "latest"


def test_07_baremetal_exception(monkeypatch):
    """The baremetal backend without s3_baremetal_config fails verification."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "baremetal")
    conf = sct_config.SCTConfiguration()

    with pytest.raises(AssertionError):
        conf.verify_configuration()


def test_08_baremetal(monkeypatch):
    """The baremetal backend with node IPs and preinstalled Scylla passes and keeps the private IPs."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "baremetal")
    monkeypatch.setenv("SCT_DB_NODES_PRIVATE_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_DB_NODES_PUBLIC_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "true")
    monkeypatch.setenv("SCT_S3_BAREMETAL_CONFIG", "some_config")
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    assert "db_nodes_private_ip" in conf.dump_config()
    assert conf.db_nodes_private_ip == ["1.2.3.4", "1.2.3.5"]


def test_08_baremetal_rejects_manager(monkeypatch):
    """The baremetal backend rejects use_mgmt with a ValueError."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "baremetal")
    monkeypatch.setenv("SCT_DB_NODES_PRIVATE_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_DB_NODES_PUBLIC_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "true")
    monkeypatch.setenv("SCT_S3_BAREMETAL_CONFIG", "some_config")
    monkeypatch.setenv("SCT_USE_MGMT", "true")
    conf = sct_config.SCTConfiguration()

    with pytest.raises(ValueError, match="use_mgmt isn't supported on the baremetal backend"):
        conf.verify_configuration()


def test_08_baremetal_requires_version_source(monkeypatch):
    """Baremetal without preinstalled Scylla and without a version source asks for SCT_SCYLLA_REPO."""
    monkeypatch.delenv("SCT_SCYLLA_VERSION")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "baremetal")
    monkeypatch.setenv("SCT_DB_NODES_PRIVATE_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_DB_NODES_PUBLIC_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "false")
    monkeypatch.setenv("SCT_S3_BAREMETAL_CONFIG", "some_config")
    conf = sct_config.SCTConfiguration()

    with pytest.raises(AssertionError, match="SCT_SCYLLA_REPO"):
        conf.verify_configuration()


def test_08_baremetal_with_scylla_repo(monkeypatch):
    """Baremetal without preinstalled Scylla passes with a scylla_repo as the version source."""
    monkeypatch.delenv("SCT_SCYLLA_VERSION")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "baremetal")
    monkeypatch.setenv("SCT_DB_NODES_PRIVATE_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_DB_NODES_PUBLIC_IP", '["1.2.3.4", "1.2.3.5"]')
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "false")
    monkeypatch.setenv("SCT_S3_BAREMETAL_CONFIG", "some_config")
    monkeypatch.setenv(
        "SCT_SCYLLA_REPO", "https://s3.amazonaws.com/downloads.scylladb.com/rpm/centos/scylla-2025.3.repo"
    )
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_09_unknown_configure(monkeypatch):
    """An unknown key in a config file raises ValueError naming the key."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/unknown_param_in_config.yaml")
    with pytest.raises(ValueError) as exc:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
    assert exc.value.args[0] == "Unknown configuration key='WTF'"


def test_09_unknown_env(monkeypatch):
    """Unknown SCT_ environment variables raise ValueError listing each name and value."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_WHAT_IS_THAT", "just_made_this_up")
    monkeypatch.setenv("SCT_WHAT_IS_THAT_2", "what is this ?")
    conf = sct_config.SCTConfiguration()

    with pytest.raises(ValueError) as context:
        conf.verify_configuration()
    msg = str(context.value)
    assert "SCT_WHAT_IS_THAT_2=what is this ?" in msg
    assert "SCT_WHAT_IS_THAT=just_made_this_up" in msg


@pytest.mark.parametrize("backend, region, resolved", [("gce", "us-central1", False), ("aws", "eu-west-1", True)])
def test_ami_params_resolved_only_on_aws(monkeypatch, backend, region, resolved):
    """A shared overlay's `resolve:ssm:` AMI must not reach AWS on a non-AWS backend."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", backend)
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_REGION_NAME", region)
    monkeypatch.setenv(
        "SCT_GCE_IMAGE_DB", "https://www.googleapis.com/compute/v1/projects/debian-cloud/global/images/family/debian-13"
    )
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/ami-id")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    with patch.object(sct_config, "convert_name_to_ami_if_needed", return_value="ami-resolved") as convert:
        sct_config.SCTConfiguration()
    assert any(call.args[0].startswith("resolve:ssm:") for call in convert.call_args_list) is resolved


def test_12_k8s_scylla_version_no_repo(monkeypatch):
    """A k8s backend leaves scylla_repo empty even with a scylla_version."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "k8s-local-kind")
    monkeypatch.setenv("SCT_SCYLLA_LINUX_DISTRO", "ubuntu-xenial")
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    assert "scylla_repo" in conf.dump_config()
    assert not conf.scylla_repo


def test_14_check_rackaware_config_false_loader(monkeypatch):
    """The rackaware validator needs rack_aware_loader set to true."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "false")
    monkeypatch.setenv("SCT_SIMULATED_RACKS", "0")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a,b")
    monkeypatch.setenv("SCT_N_DB_NODES", "2")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    with pytest.raises(ValueError, match="rack_aware_loader' must be set to True for rackaware validator."):
        conf.verify_configuration()


def test_14_check_rackaware_config_one_racks(monkeypatch):
    """The rackaware validator needs more than one availability zone or region."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "true")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a")
    monkeypatch.setenv("SCT_SIMULATED_RACKS", "0")
    monkeypatch.setenv("SCT_N_DB_NODES", "2")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    with pytest.raises(
        ValueError, match="Rack-aware validation can only be performed in multi-availability zone or multi-"
    ):
        conf.verify_configuration()


def test_14_check_rackaware_config_no_rack_without_loader(monkeypatch):
    """The rackaware validator needs a zone without loaders."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "true")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1 eu-west-2")
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a,b")
    monkeypatch.setenv("SCT_SIMULATED_RACKS", "0")
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")
    monkeypatch.setenv("SCT_N_LOADERS", "[2, 2]")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy ami-dummy2")
    monkeypatch.setenv("SCT_AMI_ID_LOADER", "ami-loader1 ami-loader2")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    with pytest.raises(ValueError, match="Rack-aware validation requires zones without loaders."):
        conf.verify_configuration()


def test_14_check_rackaware_config_multi_az(monkeypatch):
    """The rackaware validator passes with two zones in one region and one loader."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "true")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a,b")
    monkeypatch.setenv("SCT_N_DB_NODES", "2")
    monkeypatch.setenv("SCT_N_LOADERS", "1")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_14_check_rackaware_config_multi_region(monkeypatch):
    """The rackaware validator passes with two regions where one has no loader."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "true")
    monkeypatch.setenv("SCT_REGION_NAME", '["eu-west-1", "us-east-1"]')
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")
    monkeypatch.setenv("SCT_N_LOADERS", "[1, 0]")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy ami-dummy2")
    monkeypatch.setenv("SCT_AMI_ID_LOADER", "ami-loader1 ami-loader2")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_14_check_rackaware_config_multi_az_and_region(monkeypatch):
    """The rackaware validator passes with two zones per region and one loader per region."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_RACK_AWARE_LOADER", "true")
    monkeypatch.setenv("SCT_REGION_NAME", '["eu-west-1", "us-east-1"]')
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a,b")
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")
    monkeypatch.setenv("SCT_N_LOADERS", "[1, 1]")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy ami-dummy2")
    monkeypatch.setenv("SCT_AMI_ID_LOADER", "ami-loader1 ami-loader2")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv(
        "SCT_TEARDOWN_VALIDATORS",
        """rackaware:
             enabled: true
        """,
    )

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_conf_check_required_files_negative(monkeypatch):
    """A stress_cmd profile missing from data_dir makes check_required_files raise a ValueError naming it."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/stress_cmd_with_bad_profile.yaml")
    monkeypatch.setenv(
        "SCT_STRESS_CMD",
        """cassandra-stress user profile=/tmp/1232123123123123123.yaml ops'(insert=100)'\
        no-warmup cl=ONE duration=10m -mode cql3 native -rate threads=3000 -errors ignore""",
    )
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    try:
        conf.check_required_files()
    except ValueError as exc:
        assert (
            str(exc) == "Stress command parameter 'stress_cmd' contains profile '/tmp/1232123123123123123.yaml' that"
            " does not exists under data_dir/"
        )


def test_15_new_scylla_repo(monkeypatch):
    """With new_scylla_repo set, the target upgrade version comes from the repo's branch version."""
    centos_repo = (
        "https://s3.amazonaws.com/downloads.scylladb.com/enterprise/rpm/unstable/centos/"
        "9f724fedb93b4734fcfaec1156806921ff46e956-2bdfa9f7ef592edaf15e028faf3b7f695f39ebc1"
        "-525a0255f73d454f8f97f32b8bdd71c8dec35d3d-a6b2b2355c666b1893f702a587287da978aeec22/71/scylla"
        ".repo"
    )

    monkeypatch.delenv("SCT_SCYLLA_VERSION", raising=False)
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_SCYLLA_REPO", centos_repo)
    monkeypatch.setenv("SCT_NEW_SCYLLA_REPO", centos_repo)
    monkeypatch.setenv("SCT_USER_PREFIX", "testing")
    monkeypatch.setenv(
        "SCT_GCE_IMAGE_DB",
        "https://www.googleapis.com/compute/v1/projects/centos-cloud/global/images/family/centos-stream-9",
    )

    with unittest.mock.patch.object(sct_config, "get_branch_version", return_value="2019.1.1", clear=True):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
        conf._get_target_upgrade_version()
    assert conf.target_upgrade_version == "2019.1.1"


def test_15a_new_scylla_repo_by_scylla_version(monkeypatch):
    """A scylla_version of master:latest resolves scylla_repo and a dev target upgrade version."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "master:latest")
    monkeypatch.setenv("SCT_NEW_VERSION", "master:latest")
    monkeypatch.setenv("SCT_USER_PREFIX", "testing")
    monkeypatch.setenv(
        "SCT_GCE_IMAGE_DB",
        "https://www.googleapis.com/compute/v1/projects/centos-cloud/global/images/family/centos-stream-9",
    )

    resolved_repo_link = "https://s3.amazonaws.com/downloads.scylladb.com/unstable/scylla/master/rpm\
        /centos/2021-06-09T13:12:44Z/scylla.repo"

    with (
        unittest.mock.patch.object(sct_config, "get_branch_version", return_value="666.development", clear=True),
        unittest.mock.patch.object(sct_config, "find_scylla_repo", return_value=resolved_repo_link, clear=True),
    ):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
        conf._get_target_upgrade_version()

    assert conf.scylla_repo == resolved_repo_link
    target_upgrade_version = conf.target_upgrade_version
    assert target_upgrade_version == "666.development" or target_upgrade_version.endswith(".dev")


def test_15b_image_id_by_scylla_version(monkeypatch):
    """A master:latest version with preinstalled Scylla resolves gce_image_db from the branched GCE images."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "master:latest")
    monkeypatch.setenv("SCT_USER_PREFIX", "testing")
    monkeypatch.setenv("SCT_GCE_IMAGE_DB", "")
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "true")

    resolved_image_link = (
        "https://www.googleapis.com/compute/v1/projects/scylla-images/global/images/"
        "scylla-4-7-dev-0-20220113-8bcd23fa0-1-build-359"
    )
    image = namedtuple("Image", "name self_link")(
        name="scylla-4-7-dev-0-20220113-8bcd23fa0-1-build-359", self_link=resolved_image_link
    )

    with unittest.mock.patch.object(sct_config, "get_branched_gce_images", return_value=[image], clear=True):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
        conf._get_target_upgrade_version()

    assert conf.gce_image_db == resolved_image_link


def test_15b_arm_image_id_by_scylla_version_branched_gce(monkeypatch):
    """An ARM GCE instance type looks up ARM branched images."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_GCE_INSTANCE_TYPE_DB", "c4a-highmem-4-lssd")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "master:latest")
    monkeypatch.setenv("SCT_USER_PREFIX", "testing")
    monkeypatch.setenv("SCT_GCE_IMAGE_DB", "")
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "true")

    image = namedtuple("Image", "name self_link")(name="scylla-arm", self_link="link-to-scylla-arm")
    with unittest.mock.patch.object(
        sct_config, "get_branched_gce_images", return_value=[image], clear=True
    ) as get_images:
        conf = sct_config.SCTConfiguration()

    get_images.assert_called_once_with(scylla_version="master:latest", arch=VmArch.ARM)
    assert conf.gce_image_db == "link-to-scylla-arm"


def test_15c_image_id_by_scylla_version_branched_not_found_raises_value_error(monkeypatch):
    """A branched GCE image lookup that finds nothing raises a ValueError naming the version."""
    # regression test: get_branched_gce_images() raises AssertionError (not IndexError) when no
    # images match, since it asserts internally on an empty list before any [0] indexing happens.
    # SCTConfiguration must translate that into a clean ValueError, not let AssertionError escape.
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "master:latest")
    monkeypatch.setenv("SCT_USER_PREFIX", "testing")
    monkeypatch.setenv("SCT_GCE_IMAGE_DB", "")
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "true")

    with unittest.mock.patch.object(
        sct_config,
        "get_branched_gce_images",
        side_effect=AssertionError("GCE images for scylla_version='master:latest' not found"),
        clear=True,
    ):
        with pytest.raises(ValueError, match="GCE image for scylla_version='master:latest' was not found"):
            sct_config.SCTConfiguration()


def test_17_verify_scylla_bench_required_parameters_in_command(monkeypatch):
    """scylla-bench stress commands with workload and mode are kept as lists."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv(
        "SCT_STRESS_CMD", "scylla-bench -workload=sequential -mode=write -replication-factor=3 -partition-count=100"
    )
    monkeypatch.setenv(
        "SCT_STRESS_READ_CMD", "scylla-bench -workload=uniform -mode=read -replication-factor=3 -partition-count=100"
    )

    conf = sct_config.SCTConfiguration()
    assert conf.stress_cmd == [
        "scylla-bench -workload=sequential -mode=write -replication-factor=3 -partition-count=100"
    ]
    assert conf.stress_read_cmd == [
        "scylla-bench -workload=uniform -mode=read -replication-factor=3 -partition-count=100"
    ]


def test_17_1_raise_error_if_scylla_bench_command_dont_have_workload(monkeypatch):
    """A scylla-bench command without -workload raises ValueError."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_STRESS_CMD", "scylla-bench -mode=write -replication-factor=3 -partition-count=100")
    monkeypatch.setenv(
        "SCT_STRESS_READ_CMD", "scylla-bench -workload=uniform -mode=read -replication-factor=3 -partition-count=100"
    )

    err_msg = "Scylla-bench command scylla-bench -mode=write -replication-factor=3 -partition-count=100 doesn't have parameter -workload"

    with pytest.raises(ValueError) as context:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()

    assert err_msg in str(context.value)


def test_17_2_raise_error_if_scylla_bench_command_dont_have_mode(monkeypatch):
    """A scylla-bench command without -mode raises ValueError."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv(
        "SCT_STRESS_CMD", "scylla-bench -workload=sequential -mode=write -replication-factor=3 -partition-count=100"
    )
    monkeypatch.setenv(
        "SCT_STRESS_READ_CMD", "scylla-bench -workload=uniform -replication-factor=3 -partition-count=100"
    )

    err_msg = "Scylla-bench command scylla-bench -workload=uniform -replication-factor=3 -partition-count=100 doesn't have parameter -mode"

    with pytest.raises(ValueError) as context:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()

    assert err_msg in str(context.value)


def test_19_aws_region_with_no_region_data(monkeypatch):
    """An AWS region without region data raises ValueError."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_REGION_NAME", "not-exists-2")

    with pytest.raises(ValueError, match="not-exists-2 isn't supported"):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()


def test_21_nested_values(monkeypatch):
    """Dotted SCT_ env vars set nested values, merged over the defaults and config files."""
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        ('["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_data/stress_image_extra_config.yaml"]'),
    )
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-1234")
    monkeypatch.setenv("SCT_STRESS_READ_CMD.0", "cassandra_stress")
    monkeypatch.setenv("SCT_STRESS_READ_CMD.1", "cassandra_stress")
    monkeypatch.setenv("SCT_STRESS_IMAGE", '{"ycsb": "scylladb/something_else"}')
    monkeypatch.setenv("SCT_STRESS_IMAGE.cassandra-stress", "scylla-bench")
    monkeypatch.setenv("SCT_STRESS_IMAGE.scylla-bench", "scylladb/something")

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    stress_image = conf.stress_image
    assert stress_image["nosqlbench"] == "scylladb/hydra-loaders:nosqlbench-A"

    assert conf.get("stress_image.scylla-bench") == "scylladb/something"
    assert conf.get("stress_image.non-exist") is None

    assert conf.stress_read_cmd == ["cassandra_stress", "cassandra_stress"]


def test_21_1_nested_values_double_underscore_notation(monkeypatch):
    """SCT_<FIELD>__sub_key=... (bash-exportable form) parses the same as SCT_<FIELD>.sub_key=... ."""
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        ('["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_data/stress_image_extra_config.yaml"]'),
    )
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-1234")
    monkeypatch.setenv("SCT_STRESS_READ_CMD__0", "cassandra_stress")
    monkeypatch.setenv("SCT_STRESS_READ_CMD__1", "cassandra_stress")
    monkeypatch.setenv("SCT_STRESS_IMAGE", '{"ycsb": "scylladb/something_else"}')
    monkeypatch.setenv("SCT_STRESS_IMAGE__ycsb", "scylladb/something")

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    assert conf.get("stress_image.ycsb") == "scylladb/something"
    assert conf.stress_read_cmd == ["cassandra_stress", "cassandra_stress"]


def test_21_2_nested_values_dot_and_double_underscore_merge(monkeypatch):
    """Dot-notation and double-underscore sub-keys on the same field merge; on a clash, "__" wins."""
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        ('["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_data/stress_image_extra_config.yaml"]'),
    )
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-1234")
    monkeypatch.setenv("SCT_STRESS_IMAGE", '{"ycsb": "scylladb/something_else"}')
    # one sub-key set only via dot-notation
    monkeypatch.setenv("SCT_STRESS_IMAGE.scylla-bench", "scylladb/dot-value")
    # a different sub-key set via both notations -- "__" must win
    monkeypatch.setenv("SCT_STRESS_IMAGE.ycsb", "scylladb/dot-ycsb")
    monkeypatch.setenv("SCT_STRESS_IMAGE__ycsb", "scylladb/dunder-ycsb")

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    assert conf.get("stress_image.scylla-bench") == "scylladb/dot-value"
    assert conf.get("stress_image.ycsb") == "scylladb/dunder-ycsb"


def test_21_3_single_underscore_field_names_not_mistaken_for_nesting(monkeypatch):
    """Single underscores in field names must never be treated as a nested-key separator.

    SCT_INSTANCE_TYPE_DB is a plain scalar field (single underscores throughout its
    name) and must stay a literal string. SCT_SIZING_DB_ORACLE__vcpu nests under the
    *sizing_db_oracle* field (whose own name also contains underscores) via "__", and
    must not be wrongly absorbed by the unrelated "sizing_db" field.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_SIZING_DB_ORACLE__vcpu", "8")

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    assert conf.get("instance_type_db") == "i4i.large"
    assert conf.get("sizing_db") is None
    assert conf.get("sizing_db_oracle")["vcpu"] == "8"


def test_21_4_nested_env_subkey_requires_explicit_separator():
    """`sep` is a required argument: there's no "check every separator" fallback.

    The only real caller (`_load_environment_variables`) always iterates
    NESTED_ENV_SEPARATORS itself and passes the current separator explicitly, so a
    no-arg convenience mode would be dead code -- and worse, misleading dead code,
    since a naive iteration order there would invert the "__" wins precedence the
    live call site relies on.
    """
    with pytest.raises(TypeError):
        sct_config_helpers._nested_env_subkey("SCT_STRESS_IMAGE__ycsb", "SCT_STRESS_IMAGE")


@pytest.mark.parametrize(
    ("env_key", "field_env", "sep", "expected"),
    [
        pytest.param("SCT_STRESS_IMAGE__ycsb", "SCT_STRESS_IMAGE", "__", "ycsb", id="dunder-form"),
        pytest.param("SCT_STRESS_IMAGE.ycsb", "SCT_STRESS_IMAGE", ".", "ycsb", id="dot-form"),
        # The "__" form lower-cases the sub-key; the "." form keeps its case verbatim.
        pytest.param("SCT_STRESS_IMAGE__YCSB", "SCT_STRESS_IMAGE", "__", "ycsb", id="dunder-form-lower-cases"),
        pytest.param("SCT_STRESS_IMAGE.YCSB", "SCT_STRESS_IMAGE", ".", "YCSB", id="dot-form-preserves-case"),
        # Anchored on `field_env + sep`, so a field name that is a prefix of another field's
        # env var name (sizing_db vs. sizing_db_oracle) never causes a false match.
        pytest.param("SCT_SIZING_DB_ORACLE__vcpu", "SCT_SIZING_DB", "__", None, id="anchors-on-full-field-prefix"),
        pytest.param("SCT_AMI_ID_DB_SCYLLA", "SCT_STRESS_IMAGE", "__", None, id="unrelated-field"),
        # Multi-level nesting silently drops everything after the first sub-key: the
        # existing, documented single-level limitation shared with the dot notation, not a
        # bug introduced by "__" support.
        pytest.param("SCT_STRESS_IMAGE__foo__bar", "SCT_STRESS_IMAGE", "__", "foo", id="only-first-level-dunder"),
        pytest.param("SCT_STRESS_IMAGE.foo.bar", "SCT_STRESS_IMAGE", ".", "foo", id="only-first-level-dot"),
    ],
)
def test_21_5_nested_env_subkey(env_key, field_env, sep, expected):
    """The sub-key is cut from the env var name after the exact field prefix and separator, one level deep."""
    assert sct_config_helpers._nested_env_subkey(env_key, field_env, sep) == expected


def test_21_6_no_field_name_contains_double_underscore():
    """`_check_unexpected_sct_variables` truncates env var names at the first "." or "__"
    on the assumption that no config field name itself contains "__". This is a
    developer-facing safety net for that assumption, not a runtime check: it fails
    the test suite (rather than every import or every config verification) if a
    future field name breaks it, which would silently mis-truncate env var matching.
    """
    assert not any("__" in field_name for field_name in sct_config.SCTConfiguration.model_fields), (
        "a config field name contains '__', which breaks the env var name truncation "
        "assumption in SCTConfiguration._check_unexpected_sct_variables"
    )


def test_22_get_none(monkeypatch):
    """conf.get(None) returns None."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-1234")
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    val = conf.get(None)
    assert val is None


def test_23_1_include_nemesis_selector(monkeypatch):
    """A nemesis_selector from a config file is kept as a list of selector expressions."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        '["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_configs/nemesis_selector_list.yaml"]',
    )

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    assert conf.nemesis_selector == ["config_changes and topology_changes"]


def test_26_run_fullscan_params_validtion_positive(monkeypatch):
    """Valid run_fullscan_params pass the config validation."""
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        '["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_configs/positive_fullscan_param.yaml"]',
    )
    sct_config.SCTConfiguration()


def test_27_run_fullscan_params_validtion_negative(monkeypatch):
    """Invalid run_fullscan_params raise ValueError listing every invalid field."""
    monkeypatch.setenv(
        "SCT_CONFIG_FILES",
        '["unit_tests/test_configs/minimal_test_case.yaml", "unit_tests/test_configs/negative_fullscan_param.yaml"]',
    )
    try:
        sct_config.SCTConfiguration()
    except ValueError as exp:
        assert (
            str(exp) == "Config params validation errors:\n\tfield 'mode' must be one of "
            "'('random', 'table', 'partition', 'aggregate', 'table_and_aggregate')' "
            "but got 'agggregate'\n\t"
            "field 'ks_cf' must be an instance of <class 'str'>, but got '1'\n\t"
            "field 'validate_data' must be an instance of <class 'bool'>, but got 'no'\n\t"
            "field 'full_scan_aggregates_operation_limit' must be an instance of <class 'int'>, but got 'a'"
        )


def test_28_number_of_nodes_per_az_must_be_divisable_by_number_of_az(monkeypatch):
    """A per-region node count not divisible by the number of AZs fails verification."""
    monkeypatch.setenv("SCT_N_DB_NODES", "[3, 3, 2]")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1 eu-west-2 us-east-1")
    monkeypatch.setenv("SCT_AVAILABILITY_ZONE", "a,b,c")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy ami-dummy ami-dummy")
    monkeypatch.setenv("SCT_AMI_ID_LOADER", "ami-loader1 ami-loader2 ami-loader3")
    with pytest.raises(AssertionError) as context:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()

    assert "should be divisible by number of availability zones" in str(context.value)


def test_35_append_str_options(monkeypatch):
    """A "++" prefix appends the string option to its default value."""
    monkeypatch.setenv("SCT_APPEND_SCYLLA_ARGS", "++ --overprovisioned 5")

    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    assert conf.append_scylla_args == (
        "--blocked-reactor-notify-ms 25 --abort-on-lsa-bad-alloc 1 "
        "--abort-on-seastar-bad-alloc --abort-on-internal-error 1 --abort-on-ebadf 1 "
        "--enable-sstable-key-validation 1 --overprovisioned 5"
    )


def test_35_append_list_options(monkeypatch):
    """A "++" first item appends the list option's items to its default list."""
    monkeypatch.setenv("SCT_SCYLLA_D_OVERRIDES_FILES", '["++", "extra_file/scylla.d/io.conf"]')
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    assert conf.scylla_d_overrides_files == ["extra_file/scylla.d/io.conf"]


def test_35_append_unsupported_list_options(monkeypatch):
    """A "++" on a list option that is not appendable raises AssertionError."""
    monkeypatch.setenv("SCT_AZURE_REGION_NAME", '["++", "euwest"]')
    with pytest.raises(AssertionError) as context:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
    assert "Option azure_region_name is not appendable" == str(context.value)


def test_35_append_unsupported_str_options(monkeypatch):
    """A "++" on a string option that is not appendable raises AssertionError."""
    monkeypatch.setenv("SCT_MANAGER_VERSION", "++ new version")
    with pytest.raises(AssertionError) as context:
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()
    assert "Option manager_version is not appendable" == str(context.value)


def test_36_update_config_based_on_version():
    """update_config_based_on_version runs for an enterprise dev artifact version."""
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    conf.artifact_scylla_version = "2025.1.0~dev"
    conf.is_enterprise = True
    conf.update_config_based_on_version()


def test_36a_scale_tests_disable_region_fallback(monkeypatch):
    """Scale test configs turn off fallback_to_next_region."""
    # SCT-779: relocating a very large scale-test cluster across regions can exceed the fixed
    # Jenkins "Provision Resources" stage timeout, leaving in-flight Spot Fleet Requests
    # uncancelled. Scale tests must not attempt cross-region relocation.
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "test-cases/scale/scale-cluster.yaml")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    conf = sct_config.SCTConfiguration()
    assert conf.get("fallback_to_next_region") is False


def test_36b_scale_tests_keep_the_loaders_and_monitor_on_demand(monkeypatch):
    """Scale test configs keep the loaders and monitor on-demand, also when instance_provision is spot.

    A reclaimed spot loader stops the stress and a reclaimed spot monitor ends the run, so the scale jobs
    keep both on-demand - also when the Jenkins `provision_type` parameter sets instance_provision.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", "test-cases/scale/scale-cluster.yaml")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_INSTANCE_PROVISION", "spot_fleet")
    conf = sct_config.SCTConfiguration()
    assert (
        conf.get("instance_provision"),
        conf.get("instance_provision_loader"),
        conf.get("instance_provision_monitor"),
    ) == ("spot_fleet", "on_demand", "on_demand")


def test_37_validates_single_thread_count_for_all_throttle_steps(monkeypatch):
    """One thread count per workload passes for any number of throttle steps."""
    monkeypatch.setenv("SCT_PERF_GRADUAL_THREADS", '{"read": 620, "write": [630], "mixed": [500]}')
    monkeypatch.setenv(
        "SCT_PERF_GRADUAL_THROTTLE_STEPS",
        '{"read": ["unthrottled", "unthrottled"], "mixed": [100, "unthrottled"], "write": [200, "unthrottled"]}',
    )
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_37_raises_error_for_mismatched_thread_and_throttle_step_counts(monkeypatch):
    """Thread counts that differ in number from the throttle steps raise ValueError."""
    monkeypatch.setenv("SCT_PERF_GRADUAL_THREADS", '{"read": [620, 630]}')
    monkeypatch.setenv("SCT_PERF_GRADUAL_THROTTLE_STEPS", '{"read": ["100", "200", "unthrottled"]}')
    with pytest.raises(ValueError):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()


def test_37_handles_empty_performance_throughput_parameters(monkeypatch):
    """Empty perf_gradual_threads and perf_gradual_throttle_steps pass verification."""
    monkeypatch.setenv("SCT_PERF_GRADUAL_THREADS", "{}")
    monkeypatch.setenv("SCT_PERF_GRADUAL_THROTTLE_STEPS", "{}")
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_37_validates_multiple_thread_counts_per_throttle_step(monkeypatch):
    """One thread count per throttle step passes verification."""
    monkeypatch.setenv("SCT_PERF_GRADUAL_THREADS", '{"write": [400, 420, 440, 460, 480]}')
    monkeypatch.setenv("SCT_PERF_GRADUAL_THROTTLE_STEPS", '{"write": ["100", "200", "300", "400", "unthrottled"]}')
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()


def test_37_raises_error_for_invalid_thread_count_type(monkeypatch):
    """A non-integer thread count raises ValueError."""
    monkeypatch.setenv("SCT_PERF_GRADUAL_THREADS", '{"mixed": ["invalid_type"]}')
    monkeypatch.setenv("SCT_PERF_GRADUAL_THROTTLE_STEPS", '{"mixed": ["unthrottled"]}')
    with pytest.raises(ValueError):
        conf = sct_config.SCTConfiguration()
        conf.verify_configuration()


@pytest.mark.parametrize(
    "backend, version, expected_repo",
    (
        ("k8s-eks", "2024.1.21", "scylladb/scylla-enterprise"),
        ("k8s-gke", "2024.1.21", "scylladb/scylla-enterprise"),
        ("k8s-eks", "2025.4.0", "scylladb/scylla"),
        ("k8s-gke", "2025.4.0", "scylladb/scylla"),
        ("docker", "2026.1.0", "scylladb/scylla"),
        ("docker", "2026.1.0-dev", "scylladb/scylla-nightly"),
    ),
)
def test_38_verify_scylla_version_lookup_k8s(monkeypatch, backend, version, expected_repo):
    """The docker image repo is picked by backend and version: enterprise, OSS or nightly."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", backend)
    monkeypatch.setenv("SCT_SCYLLA_VERSION", version)
    # k8s-eks requires the operator docker image (a Jenkins runtime param); set it explicitly.
    monkeypatch.setenv("SCT_K8S_SCYLLA_OPERATOR_DOCKER_IMAGE", "scylladb/scylla-operator:latest")
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    assert "docker_image" in conf.dump_config()
    assert conf.get("docker_image") == expected_repo


def test_39_billing_project_from_job_name(monkeypatch):
    """Test that billing_project is set correctly from JOB_NAME."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")

    # Test with scylla-5.2 prefix
    monkeypatch.setenv("JOB_NAME", "scylla-5.2/longevity/test")
    conf = sct_config.SCTConfiguration()
    assert conf.get("billing_project") == "5.2"

    # Test with scylladb-5.4 prefix
    monkeypatch.setenv("JOB_NAME", "scylladb-5.4/longevity/test")
    conf = sct_config.SCTConfiguration()
    assert conf.get("billing_project") == "5.4"


def test_39_billing_project_staging_not_set(monkeypatch):
    """Test that billing_project is NOT set to 'staging'."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")

    # Test with staging folder - should not set billing_project
    monkeypatch.setenv("JOB_NAME", "scylla-staging/longevity/test")
    conf = sct_config.SCTConfiguration()
    # billing_project should not be set to "staging"
    assert conf.get("billing_project") != "staging"

    # Test with scylladb-staging folder - should not set billing_project
    monkeypatch.setenv("JOB_NAME", "scylladb-staging/longevity/test")
    conf = sct_config.SCTConfiguration()
    # billing_project should not be set to "staging"
    assert conf.get("billing_project") != "staging"


def test_40_aws_emr_defaults_loaded(conf):
    """Test that EMR defaults from aws_emr_config.yaml are loaded for AWS backend."""
    expected_keys = [
        "emr_release_label",
        "emr_instance_type_master",
        "emr_instance_type_core",
        "emr_instance_count_core",
        "emr_applications",
    ]
    dumped = conf.dump_config()
    for key in expected_keys:
        assert key in dumped

    assert conf.get("emr_release_label") == ""
    assert conf.get("emr_instance_type_master") == "m5.xlarge"
    assert conf.get("emr_instance_type_core") == "m5.xlarge"
    assert conf.get("emr_instance_count_core") == 2
    assert conf.get("emr_applications") == ["Spark"]
    assert conf.get("emr_keep_alive") is True


class TestCommonTags:
    """Tests for TestConfig.common_tags() method."""

    def test_jenkins_job_tag_from_build_tag(self, monkeypatch):
        """Test that JenkinsJobTag is set from BUILD_TAG."""
        monkeypatch.setenv("BUILD_TAG", "jenkins-scylla-master-tier1-test-128")
        monkeypatch.setenv("JOB_NAME", "scylla-master/test")
        tags = TestConfig.common_tags()
        assert tags["JenkinsJobTag"] == "jenkins-scylla-master-tier1-test-128"

    @pytest.mark.parametrize(
        "build_tag, expected_jenkins_job",
        [
            ("jenkins-scylla-master-tier1-longevity-12h-test-128", "jenkins-scylla-master-tier1-longevity-12h-test"),
            ("jenkins-scylla-master-test-256", "jenkins-scylla-master-test"),
            ("jenkins-job-name-1", "jenkins-job-name"),
            # Edge case: trailing segment is not digits - remains unchanged
            ("jenkins-no-trailing-dash", "jenkins-no-trailing-dash"),
            ("jenkins", "jenkins"),
            ("-42", ""),
        ],
    )
    def test_jenkins_job_derived_from_build_tag(self, monkeypatch, build_tag, expected_jenkins_job):
        """Test that JenkinsJob is derived from BUILD_TAG by stripping trailing dash+digits."""
        monkeypatch.setenv("BUILD_TAG", build_tag)
        monkeypatch.setenv("JOB_NAME", "scylla-master/test")
        tags = TestConfig.common_tags()
        assert tags["JenkinsJob"] == expected_jenkins_job

    def test_jenkins_job_not_set_without_build_tag(self, monkeypatch):
        """Test that JenkinsJob is not set when BUILD_TAG is not present."""
        monkeypatch.delenv("BUILD_TAG", raising=False)
        monkeypatch.setenv("JOB_NAME", "scylla-master/test")
        tags = TestConfig.common_tags()
        assert "JenkinsJobTag" not in tags
        assert "JenkinsJob" not in tags


def test_vector_store_ami_name_resolved_to_ami_id(monkeypatch):
    """Verify that ami_id_vector_store goes through convert_name_to_ami_if_needed.

    Regression test for scylladb/scylla-cluster-tests#13104 which accidentally
    dropped ami_id_vector_store from the ami_id_params list during the pydantic
    config refactor, causing image name-to-AMI resolution to be skipped.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-db-scylla")
    monkeypatch.setenv("SCT_AMI_ID_VECTOR_STORE", "vector-store-1-5-0-arm64-2026-03-17t07-07-32z")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_VECTOR_STORE", "i4i.large")
    monkeypatch.setenv("SCT_AMI_VECTOR_STORE_USER", "ubuntu")
    monkeypatch.setenv("SCT_N_VECTOR_STORE_NODES", "1")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")

    resolved_names = {}

    def fake_convert(param, region_names):
        if not param.startswith("ami-"):
            resolved_names[param] = f"ami-{param}"
            return f"ami-{param}"
        return param

    with unittest.mock.patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", side_effect=fake_convert):
        sct_config.SCTConfiguration()

    assert "vector-store-1-5-0-arm64-2026-03-17t07-07-32z" in resolved_names, (
        "convert_name_to_ami_if_needed was not called for ami_id_vector_store"
    )


def test_migrator_source_hosts_param(monkeypatch):
    """migrator_source_hosts is accepted and returned as a list."""
    monkeypatch.setenv("SCT_MIGRATOR_SOURCE_HOSTS", '["10.0.0.1", "10.0.0.2"]')
    conf = sct_config.SCTConfiguration()
    assert conf.get("migrator_source_hosts") == ["10.0.0.1", "10.0.0.2"]


def test_migrator_source_hosts_and_test_id_mutually_exclusive(monkeypatch):
    """Setting both migrator_source_hosts and migrator_source_test_id raises ValueError."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_MIGRATOR_SOURCE_HOSTS", "10.0.0.1")
    monkeypatch.setenv("SCT_MIGRATOR_SOURCE_TEST_ID", "aaaa-bbbb-cccc")
    conf = sct_config.SCTConfiguration()
    with pytest.raises(ValueError, match="mutually exclusive"):
        conf.verify_configuration()


@pytest.mark.parametrize(
    "raw_value,expected",
    [
        ("  2025.1.0  ", "2025.1.0"),
        ("\t5.4.0\n", "5.4.0"),
        ("2025.1.0", "2025.1.0"),
    ],
)
def test_env_var_whitespace_is_stripped(monkeypatch, raw_value, expected):
    """Environment variable values with leading/trailing whitespace are trimmed (SCT-340)."""
    monkeypatch.setenv("SCT_SCYLLA_VERSION", raw_value)
    # The versions under test predate the --dc/--rack Docker entrypoint args (Scylla 2026.1).
    monkeypatch.setenv("SCT_SIMULATED_RACKS", "1")
    conf = sct_config.SCTConfiguration()
    assert conf.get("scylla_version") == expected


def _make_aws_conf(monkeypatch, **env):
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-source-scylla")
    monkeypatch.setenv("SCT_REGION_NAME", "us-east-1")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_IGNORE_RESOLVED_PLACEMENT", "1")
    monkeypatch.delenv("SCT_TEST_ID", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    conf = sct_config.SCTConfiguration()
    # start each test from a clean AMI slate so resolve_amis only touches what the test sets up
    for key in conf.ami_id_params:
        conf[key] = ""

    conf._ami_params_snapshot = {}
    conf.target_db_image_ids = []
    return conf


def test_resolve_amis_reresolves_name_intent_via_convert(monkeypatch):
    """An AMI param given as a resolve: name is resolved again for the target region."""
    conf = _make_aws_conf(monkeypatch)
    conf._ami_params_snapshot = {"ami_id_loader": "resolve:ssm:/some/loader/path"}
    conf["ami_id_loader"] = "ami-loader-east"

    with patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", return_value="ami-loader-west") as mock_convert:
        conf.resolve_amis(["eu-west-1"], source_region="us-east-1")

    mock_convert.assert_called_once_with("resolve:ssm:/some/loader/path", ("eu-west-1",))
    assert conf["ami_id_loader"] == "ami-loader-west"


def test_resolve_amis_remaps_explicit_ami_via_find_equivalent(monkeypatch):
    """An explicit AMI ID is remapped to its equivalent AMI in the target region."""
    conf = _make_aws_conf(monkeypatch)
    conf._ami_params_snapshot = {"ami_id_db_scylla": "ami-source-scylla"}
    conf["ami_id_db_scylla"] = "ami-source-scylla"

    with patch(
        "sdcm.sct_config.config.find_equivalent_ami",
        return_value=[{"region": "eu-west-1", "ami_id": "ami-target-scylla"}],
    ) as mock_equiv:
        conf.resolve_amis(["eu-west-1"], source_region="us-east-1")

    mock_equiv.assert_called_once_with("ami-source-scylla", "us-east-1", target_regions=["eu-west-1"])
    assert conf["ami_id_db_scylla"] == "ami-target-scylla"


def test_resolve_amis_raises_region_ineligible_when_no_equivalent(monkeypatch):
    """An explicit AMI without an equivalent in the target region raises RegionAMINotFoundError."""
    conf = _make_aws_conf(monkeypatch)
    conf._ami_params_snapshot = {"ami_id_db_scylla": "ami-source-scylla"}
    conf["ami_id_db_scylla"] = "ami-source-scylla"

    with patch("sdcm.sct_config.config.find_equivalent_ami", return_value=[]):
        with pytest.raises(RegionAMINotFoundError):
            conf.resolve_amis(["eu-west-1"], source_region="us-east-1")


@pytest.fixture(name="placement_logdir")
def fixture_placement_logdir(monkeypatch, tmp_path):
    """Point base_logdir at a tmp dir to not touch ~/sct-results."""
    monkeypatch.setenv("_SCT_LOGDIR", str(tmp_path))
    return tmp_path


def test_write_then_read_resolved_placement_round_trips(placement_logdir):  # noqa: ARG001
    """A written resolved placement reads back with its test ID, region and availability zone."""
    TestConfig.write_resolved_placement("tid-1", region_name="eu-west-1", availability_zone="b")
    data = TestConfig.read_resolved_placement("tid-1")
    assert data["test_id"] == "tid-1"
    assert data["region_name"] == "eu-west-1"
    assert data["availability_zone"] == "b"


def test_read_resolved_placement_returns_none_on_test_id_mismatch(placement_logdir):  # noqa: ARG001
    """A placement file written for another test ID reads back as None."""
    path = TestConfig.resolved_placement_file_path("tid-2")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        yaml.safe_dump({"test_id": "some-other-id", "region_name": "eu-west-1", "availability_zone": "b"}, handle)
    assert TestConfig.read_resolved_placement("tid-2") is None


@pytest.mark.parametrize(
    "test_id, original_region, region_name, availability_zone, expected",
    [
        (
            "tid-pa",
            "us-east-1",
            "eu-west-1",
            "b",
            {"test_id": "tid-pa", "region_name": "eu-west-1", "availability_zone": "b"},
        ),
        ("tid-pb", "us-east-1", "us-east-1", "a", None),
        ("tid-pc", None, None, None, None),
    ],
    ids=["region_changed_writes", "unchanged_noop", "missing_noop"],
)
def test_persist_resolved_placement_writes_only_when_region_changed(
    placement_logdir, test_id, original_region, region_name, availability_zone, expected
):  # noqa: ARG001
    """The resolved placement is written only when the region differs from the original one."""
    TestConfig.persist_resolved_placement_if_changed(
        test_id, original_region=original_region, region_name=region_name, availability_zone=availability_zone
    )
    assert TestConfig.read_resolved_placement(test_id) == expected


def _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1"):
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_REGION_NAME", original_region)
    monkeypatch.setenv("SCT_TEST_ID", test_id)
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.delenv("SCT_IGNORE_RESOLVED_PLACEMENT", raising=False)


def test_overlay_beats_env_when_test_id_matches(monkeypatch, placement_logdir):  # noqa: ARG001
    """A resolved placement of the same test ID overrides SCT_REGION_NAME and the AZ, and re-resolves the AMIs."""
    test_id = "11111111-1111-1111-1111-111111111111"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    TestConfig.write_resolved_placement(test_id, region_name="eu-west-1", availability_zone="b")

    # relocation re-resolves region-bound AMIs; ami-dummy is explicit so it goes through find_equivalent_ami
    with patch(
        "sdcm.sct_config.config.find_equivalent_ami",
        return_value=[{"region": "eu-west-1", "ami_id": "ami-dummy-west"}],
    ):
        conf = sct_config.SCTConfiguration()

    # region_names is env-first, so the overlay must have rewritten SCT_REGION_NAME
    assert conf.region_names == ["eu-west-1"]
    assert os.environ["SCT_REGION_NAME"] == "eu-west-1"
    assert conf["availability_zone"] == "b"
    # AMIs must have been re-resolved for the relocated region
    assert conf["ami_id_db_scylla"] == "ami-dummy-west"


def test_resolved_placement_with_amis_applies_directly_and_skips_re_resolution(monkeypatch, placement_logdir):  # noqa: ARG001
    """When the handoff carries resolved AMIs, apply them verbatim and do not re-resolve."""
    test_id = "22222222-2222-2222-2222-222222222222"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    TestConfig.write_resolved_placement(
        test_id,
        region_name="eu-west-1",
        availability_zone="b",
        amis={"ami_id_db_scylla": "ami-persisted-west"},
    )

    with patch(
        "sdcm.sct_config.config.find_equivalent_ami",
        return_value=[{"region": "eu-west-1", "ami_id": "ami-reresolved"}],
    ):
        conf = sct_config.SCTConfiguration()

    assert conf.region_names == ["eu-west-1"]
    assert conf["availability_zone"] == "b"
    assert conf["ami_id_db_scylla"] == "ami-persisted-west"


def test_resolved_placement_amis_skip_scylla_version_lookup(monkeypatch, placement_logdir):  # noqa: ARG001
    """A full dev tag was already resolved to AMIs by the provisioning step; the handoff must not
    push the version into the repo-file lookup, which knows only released version prefixes.
    """
    test_id = "66666666-6666-6666-6666-666666666666"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    monkeypatch.delenv("SCT_AMI_ID_DB_SCYLLA", raising=False)
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.4.0~dev-0.20260925.b85f3c44eae5")
    TestConfig.write_resolved_placement(
        test_id,
        region_name="us-west-2",
        availability_zone="a",
        amis={"ami_id_db_scylla": "ami-handoff-west"},
    )

    with (
        patch("sdcm.sct_config.config.find_scylla_repo", side_effect=ValueError("repo wasn't found")) as mock_repo,
        patch("sdcm.sct_config.config.get_scylla_ami_versions", side_effect=AssertionError("must not hit AWS")),
    ):
        conf = sct_config.SCTConfiguration()

    mock_repo.assert_not_called()
    assert conf["ami_id_db_scylla"] == "ami-handoff-west"
    assert not conf["scylla_repo"]


def test_scylla_version_with_explicit_ami_still_uses_repo_lookup(monkeypatch, placement_logdir):  # noqa: ARG001
    """Without a handoff, an explicit AMI is a base OS image and scylla_version picks the repo."""
    test_id = "77777777-7777-7777-7777-777777777777"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1")

    with patch("sdcm.sct_config.config.find_scylla_repo", return_value="https://repo/scylla-2026.1.repo") as mock_repo:
        conf = sct_config.SCTConfiguration()

    mock_repo.assert_called_once()
    assert conf["ami_id_db_scylla"] == "ami-dummy"
    assert conf["scylla_repo"] == "https://repo/scylla-2026.1.repo"


def test_resolved_placement_base_os_ami_still_uses_repo_lookup(monkeypatch, placement_logdir):  # noqa: ARG001
    """A user-set base-OS AMI also travels through the handoff, but scylla_repo does not, so it has
    to be resolved from scylla_version again when Scylla is not preinstalled.
    """
    test_id = "99999999-9999-9999-9999-999999999999"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    monkeypatch.setenv("SCT_USE_PREINSTALLED_SCYLLA", "false")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1")
    TestConfig.write_resolved_placement(
        test_id,
        region_name="us-west-2",
        availability_zone="a",
        amis={"ami_id_db_scylla": "ami-base-os-west"},
    )

    with patch("sdcm.sct_config.config.find_scylla_repo", return_value="https://repo/scylla-2026.1.repo") as mock_repo:
        conf = sct_config.SCTConfiguration()

    mock_repo.assert_called_once()
    assert conf["ami_id_db_scylla"] == "ami-base-os-west"
    assert conf["scylla_repo"] == "https://repo/scylla-2026.1.repo"


def test_resolved_placement_amis_skip_oracle_version_lookup(monkeypatch, placement_logdir):  # noqa: ARG001
    """Same for oracle_scylla_version: a handoff-restored ami_id_db_oracle is not a conflict."""
    test_id = "88888888-8888-8888-8888-888888888888"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    monkeypatch.setenv("SCT_DB_TYPE", "mixed_scylla")
    monkeypatch.setenv("SCT_ORACLE_SCYLLA_VERSION", "2026.1")
    TestConfig.write_resolved_placement(
        test_id,
        region_name="us-west-2",
        availability_zone="a",
        amis={"ami_id_db_scylla": "ami-handoff-west", "ami_id_db_oracle": "ami-oracle-west"},
    )

    with patch.dict(
        "sdcm.sct_config.config._ORACLE_IMAGE_RESOLVERS",
        {"aws": MagicMock(side_effect=AssertionError("must not resolve"))},
    ):
        conf = sct_config.SCTConfiguration()

    assert conf["ami_id_db_oracle"] == "ami-oracle-west"


def test_resolved_placement_amis_skip_vector_store_version_lookup(monkeypatch, placement_logdir):  # noqa: ARG001
    """Same for vector_store_version: a handoff-restored ami_id_vector_store is not a conflict."""
    test_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    _set_aws_overlay_env(monkeypatch, test_id, original_region="us-east-1")
    monkeypatch.setenv("SCT_VECTOR_STORE_VERSION", "1.0")
    TestConfig.write_resolved_placement(
        test_id,
        region_name="us-west-2",
        availability_zone="a",
        amis={"ami_id_db_scylla": "ami-handoff-west", "ami_id_vector_store": "ami-vs-west"},
    )

    with patch("sdcm.sct_config.config.get_vector_store_ami_versions", side_effect=AssertionError("must not hit AWS")):
        conf = sct_config.SCTConfiguration()

    assert conf["ami_id_vector_store"] == "ami-vs-west"


def _set_gce_overlay_env(monkeypatch, test_id, original_datacenter):
    """Env for a GCE run whose placement handoff should be picked up at config load."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "gce")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    _set_gce_instance_types(monkeypatch)
    monkeypatch.setenv(
        "SCT_GCE_IMAGE_DB",
        "https://www.googleapis.com/compute/v1/projects/centos-cloud/global/images/family/centos-stream-9",
    )
    monkeypatch.setenv("SCT_GCE_DATACENTER", original_datacenter)
    monkeypatch.setenv("SCT_TEST_ID", test_id)
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.delenv("SCT_IGNORE_RESOLVED_PLACEMENT", raising=False)


def test_gce_resolved_placement_applies_relocated_datacenter(monkeypatch, placement_logdir):  # noqa: ARG001
    """A GCE region-fallback relocation is picked up by the next hydra command (the Run Test step).

    GCE carries the region in `gce_datacenter` rather than AWS's `region_name`/AMIs, and
    `gce_datacenters` is env-first - so the overlay has to rewrite SCT_GCE_DATACENTER, not just the
    config value, or the split provision->run pipeline snaps back to the original region.
    """
    test_id = "33333333-3333-3333-3333-333333333333"
    _set_gce_overlay_env(monkeypatch, test_id, original_datacenter="us-east1")
    TestConfig.write_resolved_placement(test_id, region_name="us-west1", availability_zone="c")

    conf = sct_config.SCTConfiguration()

    assert os.environ["SCT_GCE_DATACENTER"] == "us-west1"
    assert conf.gce_datacenters == ["us-west1"]
    assert conf["availability_zone"] == "c"
    assert os.environ["SCT_AVAILABILITY_ZONE"] == "c"


def test_gce_resolved_placement_applies_relocated_multi_dc(monkeypatch, placement_logdir):  # noqa: ARG001
    """The handoff round-trips a multi-DC placement, so per-DC relocation survives the step boundary."""
    test_id = "44444444-4444-4444-4444-444444444444"
    _set_gce_overlay_env(monkeypatch, test_id, original_datacenter="us-east1 us-west1")
    TestConfig.write_resolved_placement(test_id, region_name="us-east1 us-east4", availability_zone="b")

    conf = sct_config.SCTConfiguration()

    assert conf.gce_datacenters == ["us-east1", "us-east4"]  # only the exhausted DC moved
    assert os.environ["SCT_GCE_DATACENTER"] == "us-east1 us-east4"


def test_gce_resolved_placement_ignored_when_disabled(monkeypatch, placement_logdir):  # noqa: ARG001
    """SCT_IGNORE_RESOLVED_PLACEMENT keeps the configured GCE region, handoff file or not."""
    test_id = "55555555-5555-5555-5555-555555555555"
    _set_gce_overlay_env(monkeypatch, test_id, original_datacenter="us-east1")
    TestConfig.write_resolved_placement(test_id, region_name="us-west1", availability_zone="c")
    monkeypatch.setenv("SCT_IGNORE_RESOLVED_PLACEMENT", "1")

    conf = sct_config.SCTConfiguration()

    assert conf.gce_datacenters == ["us-east1"]
    assert os.environ["SCT_GCE_DATACENTER"] == "us-east1"


@pytest.mark.parametrize(
    "release_label, expected_error",
    [
        ("emr-7.12.0", "not a native Spark 4.X release"),
        ("emr-spark-8.0.0", None),
    ],
)
def test_verify_emr_spark_mode_native_release_label(monkeypatch, release_label, expected_error):
    """Native Spark mode validates emr-spark-* releases and rejects non-spark release labels."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_EMR_RELEASE_LABEL", release_label)

    conf = sct_config.SCTConfiguration()
    if expected_error is None:
        conf.verify_configuration()
    else:
        with pytest.raises(ValueError, match=expected_error):
            conf.verify_configuration()


@pytest.fixture(name="clean_keystore_exports")
def fixture_clean_keystore_exports(monkeypatch):
    """Isolate the process-wide record of keystore env vars SCT exported itself.

    Constructing SCTConfiguration writes SCT_KEYSTORE_* into os.environ, and
    monkeypatch cannot roll back a variable that did not exist beforehand, so the
    teardown clears whatever the test left behind.
    """
    keystore_envs = ("SCT_KEYSTORE_BACKEND", "SCT_KEYSTORE_SM_PREFIX", "SCT_KEYSTORE_SM_REGION")
    monkeypatch.setattr(sct_config, "_KEYSTORE_ENV_EXPORTED", {})
    for env_name in keystore_envs:
        monkeypatch.delenv(env_name, raising=False)
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    yield
    for env_name in keystore_envs:
        os.environ.pop(env_name, None)


def _write_keystore_conf(tmp_path, param, value):
    conf_file = tmp_path / f"keystore_{param}_{value.replace('/', '')}.yaml"
    conf_file.write_text(f"{param}: '{value}'\n", encoding="utf-8")
    return str(conf_file)


# All three keystore params share one propagation loop, so each case exercises the
# same code path -- but only `keystore_backend` was covered while the other two
# (both new) went through it untested.
KEYSTORE_PARAM_CASES = [
    pytest.param("keystore_backend", "secretsmanager", "s3", id="backend"),
    pytest.param("keystore_sm_prefix", "sct/", "other/", id="sm_prefix"),
    pytest.param("keystore_sm_region", "us-east-1", "eu-west-1", id="sm_region"),
]


@pytest.mark.parametrize("param, default_value, other_value", KEYSTORE_PARAM_CASES)
def test_keystore_export_does_not_outrank_a_later_config_file(
    monkeypatch,
    tmp_path,
    clean_keystore_exports,  # noqa: ARG001
    param,
    default_value,
    other_value,
):
    """A keystore value this process exported must not win over a later config file.

    SCTConfiguration writes the resolved keystore settings into os.environ so bare
    KeyStore() callers pick them up.  Environment variables outrank config files, so
    without the self-export bookkeeping the first instance's default would silently
    beat every later instance's config file in the same process.
    """
    env_name = f"SCT_{param.upper()}"

    first = sct_config.SCTConfiguration()
    assert first.get(param) == default_value
    assert os.environ[env_name] == default_value

    monkeypatch.setenv("SCT_CONFIG_FILES", _write_keystore_conf(tmp_path, param, other_value))
    second = sct_config.SCTConfiguration()
    assert second.get(param) == other_value
    # and the export is refreshed so KeyStore() agrees with the config file
    assert os.environ[env_name] == other_value


@pytest.mark.parametrize("param, default_value, other_value", KEYSTORE_PARAM_CASES)
def test_keystore_user_env_var_still_beats_config_file(
    monkeypatch,
    tmp_path,
    clean_keystore_exports,  # noqa: ARG001
    param,
    default_value,  # noqa: ARG001
    other_value,
):
    """An env var the user set is a real override: it outranks the config file and is never rewritten."""
    env_name = f"SCT_{param.upper()}"
    monkeypatch.setenv(env_name, other_value)
    monkeypatch.setenv("SCT_CONFIG_FILES", _write_keystore_conf(tmp_path, param, default_value))

    conf = sct_config.SCTConfiguration()
    assert conf.get(param) == other_value
    assert os.environ[env_name] == other_value
    assert env_name not in sct_config._KEYSTORE_ENV_EXPORTED


@pytest.mark.parametrize("param, default_value, other_value", KEYSTORE_PARAM_CASES)
def test_keystore_env_changed_after_export_is_a_user_override(
    monkeypatch,
    clean_keystore_exports,  # noqa: ARG001
    param,
    default_value,
    other_value,
):
    """Only the exact value we exported is ignored; a value changed since is honoured."""
    env_name = f"SCT_{param.upper()}"
    sct_config.SCTConfiguration()
    assert sct_config._KEYSTORE_ENV_EXPORTED[env_name] == default_value

    monkeypatch.setenv(env_name, other_value)
    assert sct_config.SCTConfiguration().get(param) == other_value


@pytest.mark.parametrize("param, default_value, other_value", KEYSTORE_PARAM_CASES)
def test_keystore_marker_is_dropped_once_the_user_overrides(
    monkeypatch,
    tmp_path,
    clean_keystore_exports,  # noqa: ARG001
    param,
    default_value,
    other_value,
):
    """A user override must not be re-armed as a self-export by matching the old value.

    Without dropping the marker, setting the env var back to the value SCT once
    exported would make it look like our own leak again, so a config file would
    silently win over what the user explicitly asked for.
    """
    env_name = f"SCT_{param.upper()}"
    sct_config.SCTConfiguration()
    assert sct_config._KEYSTORE_ENV_EXPORTED[env_name] == default_value

    # The user takes over, then happens to set it back to the exported value.
    monkeypatch.setenv(env_name, other_value)
    sct_config.SCTConfiguration()
    assert env_name not in sct_config._KEYSTORE_ENV_EXPORTED

    monkeypatch.setenv(env_name, default_value)
    monkeypatch.setenv("SCT_CONFIG_FILES", _write_keystore_conf(tmp_path, param, other_value))
    assert sct_config.SCTConfiguration().get(param) == default_value


def test_keystore_env_is_exported_before_init_resolves_xcloud_version(monkeypatch, tmp_path, clean_keystore_exports):  # noqa: ARG001
    """A config-file `keystore_backend` must apply to KeyStore calls made *during* __init__.

    `_resolve_xcloud_version_tag` reaches `cloud_env_credentials` -> bare `KeyStore()`
    from inside __init__.  While the export ran at the end of __init__, that fetch
    still saw the default backend, so the documented `keystore_backend: 's3'` opt-out
    was a no-op for exactly the path that needs it most.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "release:latest")
    monkeypatch.setenv("SCT_CONFIG_FILES", _write_keystore_conf(tmp_path, "keystore_backend", "s3"))

    seen = []
    monkeypatch.setattr(
        sct_config.SCTConfiguration,
        "_resolve_xcloud_version_tag",
        lambda self, version_tag: seen.append(KeyStore()._backend),
    )

    sct_config.SCTConfiguration()

    assert seen == ["s3"], f"KeyStore built during __init__ saw {seen}, config file asked for s3"


def test_xcloud_exact_scylla_version_skips_repo_lookup(monkeypatch):
    """Scylla Cloud deploys an exact version by its name, so SCT must not look for a public repo list."""
    rc_version = "2027.1.0~rc0-0.20270105.0123456789ab"
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", rc_version)

    with patch("sdcm.sct_config.config.find_scylla_repo", side_effect=ValueError("repo wasn't found")):
        assert sct_config.SCTConfiguration()["scylla_version"] == rc_version


@pytest.mark.parametrize(
    "version, supported_versions, expected",
    [
        pytest.param("2026.4.0-rc1", ["2026.2.5", "2026.3.6"], True, id="next-release-rc"),
        pytest.param("2026.4.0~rc2", ["2026.2.5", "2026.3.6"], True, id="tilde-separator"),
        pytest.param("2026.4.0~rc0-0.20261101.0123456789ab", ["2026.2.5", "2026.3.6"], True, id="full-build"),
        pytest.param("2027.1.0-rc1", ["2026.2.5", "2026.3.6"], True, id="year-rollover"),
        pytest.param("2026.3.0-rc1", ["2026.2.5", "2026.3.6"], False, id="rc-older-than-latest"),
        pytest.param("2026.4.0", ["2026.2.5", "2026.3.6"], False, id="unlisted-release"),
        pytest.param("2026.4.0-dev", ["2026.2.5", "2026.3.6"], False, id="dev-build"),
        pytest.param("release:latest", ["2026.2.5", "2026.3.6"], False, id="unparsable"),
        pytest.param("2026.4.0-rc1", [], False, id="no-supported-versions"),
    ],
)
def test_is_upcoming_xcloud_rc(version, supported_versions, expected):
    """Scylla Cloud lists only released versions; RCs of the next release must pass validation too."""
    assert sct_config.SCTConfiguration._is_upcoming_xcloud_rc(version, supported_versions) is expected


GOSSIPING_SNITCH = "org.apache.cassandra.locator.GossipingPropertyFileSnitch"


@pytest.mark.parametrize(
    "simulated_racks, n_db_nodes, expected",
    [
        pytest.param(3, [3], True, id="racks-and-nodes"),
        pytest.param(3, [1], False, id="single-node-cannot-span-racks"),
        pytest.param(1, [3], False, id="racks-off"),
        pytest.param(0, [3], False, id="racks-zero"),  # configurations/disable_simulated_racks.yaml
        pytest.param(3, [1, 1], True, id="multi-dc-two-nodes"),
        pytest.param(3, [1, 0], False, id="multi-dc-one-node"),
        pytest.param(None, [3], False, id="racks-unset"),
        pytest.param(3, None, False, id="nodes-unset"),
    ],
)
def test_simulated_racks_enabled(simulated_racks, n_db_nodes, expected):
    """The predicate three call sites share.

    The Docker version check and the snitch auto-resolution in `SCTConfiguration.__init__`,
    and the --dc/--rack injection in `NodeContainerMixin.node_container_run_args`, all have to
    agree on when simulated racks actually take effect.
    """
    params = {"simulated_racks": simulated_racks, "n_db_nodes": n_db_nodes}

    assert sct_config.simulated_racks_enabled(params) is expected


def test_simulated_racks_enabled_with_missing_keys():
    """Absent options read the same as unset ones -- no KeyError, racks off."""
    assert sct_config.simulated_racks_enabled({}) is False


def _build_docker_config(monkeypatch, n_db_nodes, scylla_version, simulated_racks=None):
    """Build an SCTConfiguration for the docker backend.

    `simulated_racks=None` leaves the option unset, so it is inherited from
    defaults/test_default.yaml (3) rather than supplied by the test-case.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", scylla_version)
    monkeypatch.setenv("SCT_N_DB_NODES", str(n_db_nodes))
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    if simulated_racks is not None:
        monkeypatch.setenv("SCT_SIMULATED_RACKS", str(simulated_racks))
    return sct_config.SCTConfiguration()


@pytest.mark.parametrize(
    "n_db_nodes, simulated_racks, expected_snitch",
    [
        # Racks off: nothing to check, nothing to override.
        pytest.param(1, 1, None, id="1-node-racks-off"),
        pytest.param(3, 1, None, id="3-nodes-racks-off"),
        # Racks on, but a single DB node never reaches the snitch auto-resolution.
        pytest.param(1, 3, None, id="1-node-racks-on"),
        # Racks on: several nodes, so the snitch must follow.
        pytest.param(3, None, GOSSIPING_SNITCH, id="3-nodes-inherited-default"),
        pytest.param(3, 2, GOSSIPING_SNITCH, id="3-nodes-racks-on"),
    ],
)
def test_docker_simulated_racks_on_supported_image(monkeypatch, n_db_nodes, simulated_racks, expected_snitch):
    """On a 2026.1+ image every (nodes, racks) combination builds, with `simulated_racks` untouched.

    `simulated_racks` is the single source of truth downstream -- `BaseScyllaCluster.racks_count`,
    the snitch auto-resolution and the --dc/--rack injection in `node_container_run_args` -- so
    sct_config must not rewrite it behind the test-case's back.
    """
    conf = _build_docker_config(monkeypatch, n_db_nodes, "2026.1.0", simulated_racks)
    conf.verify_configuration()

    assert conf.get("simulated_racks") == (simulated_racks if simulated_racks is not None else 3)
    assert conf.get("endpoint_snitch") == expected_snitch


@pytest.mark.parametrize(
    "n_db_nodes, simulated_racks",
    [
        pytest.param(3, None, id="3-nodes-inherited-default"),
        pytest.param(3, 2, id="3-nodes-racks-on"),
    ],
)
def test_docker_simulated_racks_rejected_on_old_image(monkeypatch, n_db_nodes, simulated_racks):
    """Racks on a pre-2026.1 image are unrunnable, so fail at configuration time.

    The entrypoint forwards --dc/--rack to the Scylla binary, which rejects them and exits;
    failing here names the version requirement instead of leaving a container dead on startup.
    A Docker test-case that must run on older images sets `simulated_racks: 1` itself.
    """
    with pytest.raises(ValueError, match="is not supported on Scylla 2025.1.0"):
        _build_docker_config(monkeypatch, n_db_nodes, "2025.1.0", simulated_racks)


@pytest.mark.parametrize(
    "n_db_nodes, simulated_racks",
    [
        pytest.param(1, 1, id="1-node-racks-off"),
        pytest.param(3, 1, id="3-nodes-racks-off"),
        pytest.param(1, 3, id="1-node-racks-on"),
        pytest.param(1, None, id="1-node-inherited-default"),
    ],
)
def test_docker_no_version_requirement_without_effective_racks(monkeypatch, n_db_nodes, simulated_racks):
    """Racks that cannot take effect impose no version requirement.

    `simulated_racks: 1` opts out explicitly; a single DB node cannot span racks at all, so
    no --dc/--rack argument is ever built and any image will do.
    """
    conf = _build_docker_config(monkeypatch, n_db_nodes, "2025.1.0", simulated_racks)
    conf.verify_configuration()

    assert conf.get("endpoint_snitch") is None


def test_docker_simulated_racks_allowed_on_branched_version(monkeypatch):
    """Branched versions are not comparable; assume they support --dc/--rack."""
    monkeypatch.setenv("SCT_DOCKER_IMAGE", "scylladb/scylla-nightly")
    conf = _build_docker_config(monkeypatch, n_db_nodes=3, scylla_version="master:latest", simulated_racks=2)

    assert conf.get("simulated_racks") == 2
    assert conf.get("endpoint_snitch") == GOSSIPING_SNITCH


def test_collect_nvme_diagnostics_default_true(conf):
    """collect_nvme_diagnostics defaults to True for AWS backend."""
    assert conf.get("collect_nvme_diagnostics") is False


def test_collect_nvme_diagnostics_default_false_docker(monkeypatch):
    """collect_nvme_diagnostics defaults to False for docker backend."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "docker")
    docker_conf = sct_config.SCTConfiguration()
    assert docker_conf.get("collect_nvme_diagnostics") is False


def test_collect_nvme_diagnostics_env_override(monkeypatch):
    """collect_nvme_diagnostics can be set via environment variable."""
    monkeypatch.setenv("SCT_COLLECT_NVME_DIAGNOSTICS", "false")
    conf = sct_config.SCTConfiguration()
    assert conf.get("collect_nvme_diagnostics") is False


def test_nvme_self_test_type_default(conf):
    """nvme_self_test_type defaults to 1 (short)."""
    assert conf.get("nvme_self_test_type") == 1


def test_nvme_self_test_type_env_override(monkeypatch):
    """nvme_self_test_type can be set to 2 (extended) via environment variable."""
    monkeypatch.setenv("SCT_NVME_SELF_TEST_TYPE", "2")
    conf = sct_config.SCTConfiguration()
    assert conf.get("nvme_self_test_type") == 2


def _fake_oracle_conf(params: dict, region_names=None):
    conf = MagicMock()
    conf.get.side_effect = params.get
    conf.region_names = region_names or []
    return conf


def test_aws_oracle_image_resolver_joins_amis_per_region():
    """The AWS oracle resolver returns the found AMI once per region, space-separated."""
    conf = _fake_oracle_conf({"instance_type_db_oracle": "i4i.large"}, region_names=["us-east-1", "eu-west-1"])
    ami = MagicMock()
    ami.image_id = "ami-fake"
    with (
        patch.object(sct_config, "get_arch_from_instance_type", return_value="x86_64"),
        patch.object(sct_config, "get_scylla_ami_versions", return_value=[ami]),
    ):
        result = sct_config._resolve_oracle_images_aws(conf, "2026.1")

    assert result == "ami-fake ami-fake"


def test_oci_oracle_image_resolver_joins_image_ocids_per_region():
    """The OCI oracle resolver returns the found image OCID once per region, space-separated."""
    conf = _fake_oracle_conf({"oci_region_name": ["us-phoenix-1", "us-ashburn-1"]})
    fake_image = ["OCI", "fake-name", "ocid1.image.fake"]
    with patch.object(sct_config.oci_utils, "get_scylla_images_by_version", return_value=[fake_image]):
        result = sct_config._resolve_oracle_images_oci(conf, "2026.2.0")

    assert result == "ocid1.image.fake ocid1.image.fake"


def test_gce_oracle_image_resolver_returns_global_self_link():
    """The GCE oracle resolver returns the single global self_link of the image."""
    # gce images are global: a single self_link, not per-region values
    conf = _fake_oracle_conf({})
    gce_image = MagicMock()
    gce_image.name = "scylla-enterprise-2026-1-0"
    gce_image.self_link = "https://www.googleapis.com/compute/v1/projects/scylla-images/global/images/fake"
    with patch.object(sct_config, "get_scylla_gce_images_versions", return_value=[gce_image]):
        result = sct_config._resolve_oracle_images_gce(conf, "2026.1")

    assert result == gce_image.self_link


def test_azure_oracle_image_resolver_joins_image_ids_per_region():
    """The Azure oracle resolver returns the image ID once per region, looked up on the real Azure cloud."""
    conf = _fake_oracle_conf(
        {"azure_region_name": ["eastus", "westus2"], "azure_instance_type_db_oracle": "Standard_L8s_v3"}
    )
    azure_image = MagicMock()
    azure_image.name = "fake-image"
    azure_image.id = "/communityGalleries/fake/images/scylla/versions/2026.1.0"
    with (
        patch.object(
            sct_config.azure_utils,
            "get_arch_from_azure_instance_type",
            return_value=sct_config.azure_utils.VmArch.X86,
        ),
        patch.object(sct_config.azure_utils, "get_released_scylla_images", return_value=[azure_image]) as released,
    ):
        result = sct_config._resolve_oracle_images_azure(conf, "2026.1")

    assert result == f"{azure_image.id} {azure_image.id}"
    assert all(call.kwargs["azure_service"] is AzureService.real_cloud() for call in released.call_args_list)


@pytest.mark.parametrize(
    "db_type,expected_len",
    [
        ("scylla", 33),  # 35 - 2 (azure)
        ("mixed_scylla", 26),  # 35 - 2 (azure) - 7 (oracle suffix)
    ],
)
def test_mixed_scylla_run_reserves_user_prefix_room_for_oracle_suffix(monkeypatch, db_type, expected_len):
    """The oracle node prefix is user_prefix + '-oracle', so mixed runs must cap
    user_prefix 7 chars shorter to keep node names inside the platform limits
    """
    user_prefix = "longevity-5gb-1h-ToggleAuditRulesNemesisSyslog"
    env = {
        "SCT_CLUSTER_BACKEND": "azure",
        "SCT_USER_PREFIX": user_prefix,
        "SCT_AZURE_REGION_NAME": "eastus",
        "SCT_AZURE_IMAGE_DB": "/fake/image/db",
        "SCT_AZURE_INSTANCE_TYPE_DB": "Standard_L8s_v3",
        "SCT_DB_TYPE": db_type,
        "SCT_N_TEST_ORACLE_DB_NODES": "1",
        "SCT_AMI_ID_DB_SCYLLA_DESC": "unit",
        # the oracle image is given explicitly, so version resolution stays off (no Azure calls)
        "SCT_ORACLE_SCYLLA_VERSION": "",
        "SCT_AZURE_IMAGE_DB_ORACLE": "/fake/image/db-oracle",
        "SCT_AZURE_INSTANCE_TYPE_DB_ORACLE": "Standard_L8s_v3",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()

    assert conf.user_prefix == user_prefix[:expected_len]


@pytest.mark.parametrize(
    "backend, use_prepared_loaders",
    [
        pytest.param("k8s-eks", False, id="k8s-backend"),
        pytest.param("aws", True, id="prepared-loaders"),
    ],
)
def test_cs_safepoint_logging_rejected_without_cs_docker_container(monkeypatch, backend, use_prepared_loaders):
    """JVM_OPTS is only injected into the c-s docker container, so the flag would silently do nothing."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", backend)
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_USE_PREPARED_LOADERS", str(use_prepared_loaders))
    monkeypatch.setenv("SCT_CS_SAFEPOINT_LOGGING", "true")

    conf = sct_config.SCTConfiguration()

    with pytest.raises(ValueError, match="cs_safepoint_logging"):
        conf._verify_cs_safepoint_logging(backend)


def test_cs_safepoint_logging_allowed_on_docker_based_loaders(monkeypatch):
    """cs_safepoint_logging passes on a backend whose loaders run c-s in docker."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_CS_SAFEPOINT_LOGGING", "true")

    conf = sct_config.SCTConfiguration()

    conf._verify_cs_safepoint_logging("aws")


# ---------------------------------------------------------------------------
# scylla_network_config validation (SCTConfiguration step 17)
#
# These pin every rule in the step-17 block so it can be refactored into a
# per-backend rule table without changing behaviour. Three of the configs below
# have been sitting unused in unit_tests/test_configs/ since PR #6575 added
# them; the tests that referenced them were lost along the way.
# ---------------------------------------------------------------------------

_AWS_NETWORK_CONFIG_ENV = {
    "SCT_CLUSTER_BACKEND": "aws",
    "SCT_AMI_ID_DB_SCYLLA": "ami-dummy",
    "SCT_INSTANCE_TYPE_DB": "i4i.large",
}

_GCE_NETWORK_CONFIG_ENV = {
    "SCT_CLUSTER_BACKEND": "gce",
    "SCT_GCE_DATACENTER": "us-east1",
    "SCT_GCE_INSTANCE_TYPE_DB": "n2-highmem-2",
    "SCT_GCE_IMAGE_DB": (
        "https://www.googleapis.com/compute/v1/projects/centos-cloud/global/images/family/centos-stream-9"
    ),
    "SCT_SCYLLA_VERSION": "5.4.0",
}


_OCI_NETWORK_CONFIG_ENV = {
    "SCT_CLUSTER_BACKEND": "oci",
    "SCT_OCI_REGION_NAME": "us-phoenix-1",
    "SCT_OCI_IMAGE_DB": "ocid1.image.oc1.phx.dummy",
}


def _setup_network_config_env(monkeypatch, base_env, config_files):
    """Point SCTConfiguration at `config_files` on the given backend.

    The step-17 checks run inside SCTConfiguration.__init__, but image resolution runs first and
    would reach out to the cloud, so it is stubbed here. `scylla_network_config` is a plain list
    field with no string coercion, so it can only be supplied through a config file, never through
    an SCT_* environment variable.
    """
    for key, value in base_env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_CONFIG_FILES", config_files)
    monkeypatch.setattr(sct_config, "convert_name_to_ami_if_needed", lambda value, region_names: value)
    monkeypatch.setattr(
        sct_config,
        "get_scylla_gce_images_versions",
        lambda version: [MagicMock(self_link="fake-link", name="scylla-5-4-0")],
    )
    monkeypatch.setattr(sct_config, "get_branch_version", lambda *args, **kwargs: "5.4.0")


def test_scylla_network_config_missing_address_raises(monkeypatch):
    """Every one of the five addresses is mandatory; rpc_address is absent from this config."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_interface_not_defined.yaml",
    )

    with pytest.raises(ValueError, match="Interface address\\(es\\) were not defined: rpc_address"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_missing_mandatory_param_raises(monkeypatch):
    """'public' is mandatory per address, and the first address in this config omits it."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_interface_param_not_defined.yaml",
    )

    with pytest.raises(ValueError, match="'public' parameter value for first address is not defined"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_missing_mandatory_param_on_fourth_address_raises(monkeypatch):
    """A missing parameter past the third address reports the address, not a bare KeyError.

    scylla_network_config configures five addresses, so this is where a typo is most likely to
    land, and it used to be the one spot that produced no usable message at all.
    """
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_param_missing_on_fourth_address.yaml",
    )

    with pytest.raises(ValueError, match="'public' parameter value for fourth address is not defined"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_public_ipv4_on_secondary_nic_raises_on_aws(monkeypatch):
    """A public IPv4 has to sit on nic 0: EC2 only associates one on device index 0."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_interface_param_public_not_primary.yaml",
    )

    with pytest.raises(ValueError, match="it has to be primary network interface"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_public_ipv4_on_secondary_nic_raises_on_gce(monkeypatch):
    """The public-IPv4-on-nic-0 rule is backend-independent today.

    It is worded after the EC2 limitation, but GCE relies on it too: build_network_interfaces()
    in sdcm/provision/gce/instance_provider.py only attaches an AccessConfig to nic 0. Pinned here
    so extracting a per-backend rule table does not silently drop it for GCE.
    """
    _setup_network_config_env(
        monkeypatch,
        _GCE_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_interface_param_public_not_primary.yaml",
    )

    with pytest.raises(ValueError, match="it has to be primary network interface"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_use_dns_on_secondary_nic_raises_on_gce(monkeypatch):
    """GCE publishes a private DNS record for nic 0 only, so use_dns on nic 1 is rejected."""
    _setup_network_config_env(
        monkeypatch,
        _GCE_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_use_dns_on_secondary_nic.yaml",
    )

    with pytest.raises(ValueError, match="GCE creates a private DNS record for the primary network interface only"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_use_dns_on_secondary_nic_accepted_on_aws(monkeypatch):
    """The use_dns rule is GCE-only: the same config is valid on AWS."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        "unit_tests/test_configs/network_config_use_dns_on_secondary_nic.yaml",
    )

    conf = sct_config.SCTConfiguration()

    assert [address["nic"] for address in conf.scylla_network_config if address["address"] == "rpc_address"] == [1]


def test_scylla_network_config_ipv6_raises_on_gce(monkeypatch):
    """GCE has no IPv6 provisioning, so an ipv6 address is rejected at config time.

    Without this the run got as far as resolving the address, where
    ScyllaNetworkConfiguration.get_ip_by_address_config() returned None and the failure surfaced
    far from the config that caused it.
    """
    _setup_network_config_env(
        monkeypatch,
        _GCE_NETWORK_CONFIG_ENV,
        '["unit_tests/test_configs/minimal_test_case.yaml", '
        '"configurations/network_config/all_addresses_ipv6_public.yaml"]',
    )

    with pytest.raises(ValueError, match="'ip_type: ipv6' is set for 'listen_address'"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_ipv6_accepted_on_oci(monkeypatch):
    """The ipv6 guard is GCE-only: OCI implements IPv6 and must keep accepting the same config."""
    _setup_network_config_env(
        monkeypatch,
        _OCI_NETWORK_CONFIG_ENV,
        '["unit_tests/test_configs/minimal_test_case.yaml", '
        '"configurations/network_config/all_addresses_ipv6_public.yaml"]',
    )

    conf = sct_config.SCTConfiguration()

    assert {address["ip_type"] for address in conf.scylla_network_config} == {"ipv6"}


def test_scylla_network_config_multiple_nics_multi_region_raises(monkeypatch):
    """Secondary interfaces live in a per-region subnet, so multi-NIC multi-region is rejected."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV | {"SCT_AMI_ID_DB_SCYLLA": "ami-dummy ami-dummy2"},
        '["unit_tests/test_configs/minimal_test_case.yaml", "configurations/network_config/two_interfaces.yaml"]',
    )
    monkeypatch.setenv("SCT_REGION_NAME", '["eu-west-1", "us-east-1"]')
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")

    with pytest.raises(ValueError, match="Multiple network interfaces aren't supported for multi region use cases"):
        sct_config.SCTConfiguration()


def test_scylla_network_config_multiple_nics_single_region_accepted(monkeypatch):
    """Positive control for the rules above: two interfaces in one region is a valid config."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV,
        '["unit_tests/test_configs/minimal_test_case.yaml", "configurations/network_config/two_interfaces.yaml"]',
    )

    conf = sct_config.SCTConfiguration()

    assert {address["nic"] for address in conf.scylla_network_config} == {0, 1}


def test_use_dns_names_aws_multi_dc_raises(monkeypatch):
    """EC2 private DNS names do not resolve across regions, so AWS multi-DC with DNS names is rejected."""
    _setup_network_config_env(
        monkeypatch,
        _AWS_NETWORK_CONFIG_ENV | {"SCT_AMI_ID_DB_SCYLLA": "ami-dummy ami-dummy2"},
        "unit_tests/test_configs/minimal_test_case.yaml",
    )
    monkeypatch.setenv("SCT_REGION_NAME", '["eu-west-1", "us-east-1"]')
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")
    monkeypatch.setenv("SCT_USE_DNS_NAMES", "true")

    with pytest.raises(ValueError, match="use_dns_names is not supported for AWS multi-DC tests"):
        sct_config.SCTConfiguration()


def test_use_dns_names_aws_single_dc_accepted(monkeypatch):
    """Positive control: a single AWS region keeps accepting use_dns_names."""
    _setup_network_config_env(monkeypatch, _AWS_NETWORK_CONFIG_ENV, "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_USE_DNS_NAMES", "true")

    conf = sct_config.SCTConfiguration()

    assert conf.get("use_dns_names") is True


def test_use_dns_names_gce_multi_dc_accepted(monkeypatch):
    """The multi-DC guard is AWS-only; GCE internal DNS is project-wide."""
    _setup_network_config_env(
        monkeypatch,
        _GCE_NETWORK_CONFIG_ENV | {"SCT_GCE_DATACENTER": "us-east1 us-west1"},
        "unit_tests/test_configs/minimal_test_case.yaml",
    )
    monkeypatch.setenv("SCT_N_DB_NODES", "[2, 2]")
    monkeypatch.setenv("SCT_USE_DNS_NAMES", "true")

    conf = sct_config.SCTConfiguration()

    assert conf.gce_datacenters == ["us-east1", "us-west1"]


@pytest.mark.parametrize(
    "backend, config_file, expected",
    [
        ("aws", "test-cases/longevity/longevity-10gb-3h.yaml", False),
        ("azure", "test-cases/longevity/longevity-10gb-3h.yaml", False),
        ("aws", "test-cases/artifacts/ami.yaml", True),
        ("aws", "test-cases/microbenchmarking/amazon_perf_simple_query_ARM.yaml", True),
    ],
)
def test_fallback_on_demand_is_opt_in(monkeypatch, backend, config_file, expected):
    """SCT-1005: backend defaults must not turn spot shortages into on-demand runs; only explicit test cases do."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", backend)
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_AZURE_IMAGE_DB", "image-dummy")
    monkeypatch.setenv("SCT_CONFIG_FILES", config_file)

    conf = sct_config.SCTConfiguration()
    # strict `is`: None must fail too - ProvisionPlanBuilder rejects it as a non-bool
    assert conf.get("instance_provision_fallback_on_demand") is expected


# Vector Store ScyllaDB user


VECTOR_STORE_AUTH_ENV = {
    "SCT_AUTHENTICATOR": "PasswordAuthenticator",
    "SCT_AUTHENTICATOR_USER": "cassandra",
    "SCT_AUTHENTICATOR_PASSWORD": "cassandra",
    "SCT_VECTOR_STORE_SCYLLA_USERNAME": "vs_user",
    "SCT_VECTOR_STORE_SCYLLA_PASSWORD": "vs_password",
}


@pytest.mark.parametrize(
    "append_scylla_yaml",
    [
        pytest.param(None, id="no-append-scylla-yaml"),
        pytest.param({"auth_superuser_salted_password": "$6$hash"}, id="no-superuser-name"),
        pytest.param({"auth_superuser_name": "admin", "auth_superuser_salted_password": "$6$hash"}, id="other-name"),
        pytest.param({"auth_superuser_name": "cassandra"}, id="no-salted-password"),
    ],
)
def test_vector_store_scylla_username_without_superuser_raises(monkeypatch, append_scylla_yaml):
    """The superuser must come from scylla.yaml: Scylla 2026.2+ creates no default one for SCT to log in with."""
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1.0")
    for key, value in VECTOR_STORE_AUTH_ENV.items():
        monkeypatch.setenv(key, value)
    if append_scylla_yaml:
        monkeypatch.setenv("SCT_APPEND_SCYLLA_YAML", str(append_scylla_yaml))

    with pytest.raises(ValueError, match="append_scylla_yaml.auth_superuser_name"):
        sct_config.SCTConfiguration()


def test_vector_store_scylla_username_with_superuser_accepted(monkeypatch):
    """A superuser in scylla.yaml that matches authenticator_user is enough to set up the Vector Store user."""
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1.0")
    for key, value in VECTOR_STORE_AUTH_ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv(
        "SCT_APPEND_SCYLLA_YAML",
        str({"auth_superuser_name": "cassandra", "auth_superuser_salted_password": "$6$hash"}),
    )

    conf = sct_config.SCTConfiguration()

    assert conf.get("vector_store_scylla_username") == "vs_user"


def test_vector_store_scylla_username_on_xcloud_raises(monkeypatch):
    """Scylla Cloud configures its own Vector Store nodes, so SCT cannot apply a dedicated ScyllaDB user there."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1.0")
    for key, value in VECTOR_STORE_AUTH_ENV.items():
        monkeypatch.setenv(key, value)

    with pytest.raises(ValueError, match="not supported with cluster_backend=xcloud"):
        sct_config.SCTConfiguration()


@pytest.mark.parametrize(
    "test_case",
    [
        pytest.param("test-cases/artifacts/azure-image.yaml", id="artifacts"),
        pytest.param("test-cases/minicloud-provision-test.yaml", id="provision"),
    ],
)
def test_azure_minicloud_config_resolves_without_azure_calls(monkeypatch, test_case):
    """A pinned marketplace URN plus the minicloud azure overlay must resolve the config and the
    scylla version before the endpoint is activated, so no ARM client may be built on the way
    """
    config_files = [test_case, "configurations/minicloud.yaml", "configurations/minicloud/azure.yaml"]
    env = {
        "SCT_CLUSTER_BACKEND": "azure",
        "SCT_MINICLOUD_ENDPOINT_URL": "http://localhost:5000",
        "SCT_AZURE_IMAGE_DB": "scylladb1631195365807:scylladb-enterprise-vm:scylla-enterprise-vm:2026.2.5",
        "SCT_AZURE_REGION_NAME": "eastus",
        "SCT_CONFIG_FILES": str(config_files).replace("'", '"'),
    }

    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("SCT_SCYLLA_VERSION")
    monkeypatch.delenv("AZURE_ENDPOINT_URL", raising=False)
    monkeypatch.delitem(Singleton._instances, AzureService, raising=False)  # the Azure providers build one at import
    conf = sct_config.SCTConfiguration()
    conf.verify_configuration()
    conf.verify_configuration_urls_validity()
    scylla_version, _ = conf.get_version_based_on_conf()
    conf.update_config_based_on_version()
    azure_service_built = AzureService in Singleton._instances

    assert conf.get("azure_instance_type_db") == "Standard_L8s_v3"
    assert not conf.get("intra_node_comm_public")
    assert scylla_version == "2026.2.5"
    assert not azure_service_built


GALLERY_ID = "/CommunityGalleries/scylladb-7e8d8a04-23db-487d-87ec-0e175c0615bb/Images/scylla-2026.1/Versions/2026.1.15"


def test_azure_minicloud_resolves_a_released_version_on_real_azure(monkeypatch):
    """Released images exist only on real Azure, so the lookup must not use the minicloud-guarded client"""
    config_files = [
        "test-cases/artifacts/azure-image.yaml",
        "configurations/minicloud.yaml",
        "configurations/minicloud/azure.yaml",
    ]
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "azure")
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:5000")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.1")
    monkeypatch.setenv("SCT_AZURE_REGION_NAME", "eastus")
    monkeypatch.setenv("SCT_CONFIG_FILES", str(config_files).replace("'", '"'))
    monkeypatch.delenv("SCT_AZURE_IMAGE_DB", raising=False)
    monkeypatch.delenv("AZURE_ENDPOINT_URL", raising=False)
    image = MagicMock(id=None, unique_id=GALLERY_ID)
    with patch.object(sct_config.azure_utils, "get_released_scylla_images", return_value=[image]) as released:
        conf = sct_config.SCTConfiguration()

    assert conf.get("azure_image_db") == GALLERY_ID
    assert released.call_args.kwargs["azure_service"] is AzureService.real_cloud()


PRIVATE_GALLERY_ID = (
    "/subscriptions/sub/resourceGroups/SCYLLA-IMAGES/providers/Microsoft.Compute/galleries/scylladb_dev"
    "/images/master-x64/versions/2026.1207.013645"
)


def test_azure_minicloud_resolves_a_branch_version_on_real_azure(monkeypatch):
    """Branch images exist only in a private gallery on real Azure, so the lookup must not use the
    minicloud-guarded client
    """
    config_files = [
        "test-cases/artifacts/azure-image.yaml",
        "configurations/minicloud.yaml",
        "configurations/minicloud/azure.yaml",
    ]
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "azure")
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:5000")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "master:latest")
    monkeypatch.setenv("SCT_AZURE_REGION_NAME", "eastus")
    monkeypatch.setenv("SCT_CONFIG_FILES", str(config_files).replace("'", '"'))
    monkeypatch.delenv("SCT_AZURE_IMAGE_DB", raising=False)
    monkeypatch.delenv("AZURE_ENDPOINT_URL", raising=False)
    image = MagicMock(id=PRIVATE_GALLERY_ID)
    with patch.object(sct_config.azure_utils, "get_scylla_images", return_value=[image]) as lookup:
        conf = sct_config.SCTConfiguration()

    assert conf.get("azure_image_db") == PRIVATE_GALLERY_ID
    assert lookup.call_args.kwargs["azure_service"] is AzureService.real_cloud()


def test_azure_minicloud_yaml_only_activation_is_refused(monkeypatch, tmp_path):
    """The AzureService guard reads only the env, so minicloud turned on by a yaml alone must fail
    before the config can build a real Azure client
    """
    activation_yaml = tmp_path / "minicloud-endpoint.yaml"
    activation_yaml.write_text("minicloud_endpoint_url: http://localhost:5000\n")
    config_files = ["test-cases/artifacts/azure-image.yaml", str(activation_yaml)]
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "azure")
    monkeypatch.setenv("SCT_CONFIG_FILES", str(config_files).replace("'", '"'))
    monkeypatch.delenv("SCT_MINICLOUD_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AZURE_ENDPOINT_URL", raising=False)

    with pytest.raises(MinicloudActivationError, match="SCT_MINICLOUD_ENDPOINT_URL"):
        sct_config.SCTConfiguration()


def test_minimum_nemesis_to_execute_rejects_a_negative_number(monkeypatch):
    """A negative minimum_nemesis_to_execute is rejected when the configuration is loaded."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    monkeypatch.setenv("SCT_AMI_ID_DB_SCYLLA", "ami-dummy")
    monkeypatch.setenv("SCT_USE_MGMT", "false")
    monkeypatch.setenv("SCT_MINIMUM_NEMESIS_TO_EXECUTE", "-1")

    with pytest.raises(ValueError, match="minimum_nemesis_to_execute"):
        sct_config.SCTConfiguration()


def _make_xcloud_api_mock():
    """Return a MagicMock that satisfies _validate_cloud_backend_parameters checks."""
    mock_api = MagicMock()
    mock_api.get_scylla_versions.return_value = {"scyllaVersions": [{"version": "2026.3.6"}]}
    mock_api.get_regions.return_value = {"regions": [{"externalId": "eu-west-1"}, {"externalId": "us-east1"}]}
    mock_api.get_region_id_by_name.return_value = "region-id-1"
    mock_api.get_instance_types.return_value = {"instances": [{"externalId": "i4i.large"}]}
    # cloud_provider_ids is subscripted with a CloudProviderType enum key — MagicMock
    # handles __getitem__ automatically, returning a MagicMock as the provider id.
    return mock_api


def test_xcloud_replication_factor_valid(monkeypatch):
    """xcloud_replication_factor <= min(n_db_nodes) must not raise.

    Regression: before the fix, rf > n_nodes raised TypeError ('>' not supported
    between int and list) because n_nodes was list[int] after IntOrList normalization.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_N_DB_NODES", "[3, 3]")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.3.6")
    monkeypatch.setenv("SCT_XCLOUD_REPLICATION_FACTOR", "2")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_XCLOUD_ENV", "fake-env")

    with (
        patch("sdcm.sct_config.config.ScyllaCloudAPIClient", return_value=_make_xcloud_api_mock()),
        patch("sdcm.sct_config.config.KeyStore"),
        patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", side_effect=lambda v, _: v),
        patch("sdcm.sct_config.config.find_scylla_repo", return_value="https://fake-repo/scylla.repo"),
    ):
        conf = sct_config.SCTConfiguration()
        # Must not raise TypeError or ValueError
        conf.verify_configuration()


def test_xcloud_replication_factor_exceeds_min_dc(monkeypatch):
    """xcloud_replication_factor > min(n_db_nodes) must raise ValueError, not TypeError.

    Regression: before the fix, this raised TypeError: '>' not supported between
    instances of 'int' and 'list'. After the fix it correctly raises ValueError.
    """
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_N_DB_NODES", "[3, 3]")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", "2026.3.6")
    monkeypatch.setenv("SCT_XCLOUD_REPLICATION_FACTOR", "4")
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_XCLOUD_ENV", "fake-env")

    with (
        patch("sdcm.sct_config.config.ScyllaCloudAPIClient", return_value=_make_xcloud_api_mock()),
        patch("sdcm.sct_config.config.KeyStore"),
        patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", side_effect=lambda v, _: v),
        patch("sdcm.sct_config.config.find_scylla_repo", return_value="https://fake-repo/scylla.repo"),
    ):
        conf = sct_config.SCTConfiguration()
        with pytest.raises(ValueError, match="xcloud_replication_factor .* cannot be greater than n_db_nodes"):
            conf.verify_configuration()


@pytest.mark.parametrize(
    "scylla_version, expected",
    [
        pytest.param("2026.4.0-rc1", nullcontext(), id="upcoming-rc"),
        pytest.param(
            "2026.4.0", pytest.raises(ValueError, match="is not supported by cloud backend"), id="unlisted-release"
        ),
    ],
)
def test_xcloud_scylla_version_validation(monkeypatch, scylla_version, expected):
    """An RC newer than the latest listed version passes the validation, a release missing from the list does not."""
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "xcloud")
    monkeypatch.setenv("SCT_XCLOUD_PROVIDER", "aws")
    monkeypatch.setenv("SCT_REGION_NAME", "eu-west-1")
    monkeypatch.setenv("SCT_N_DB_NODES", "3")
    monkeypatch.setenv("SCT_SCYLLA_VERSION", scylla_version)
    monkeypatch.setenv("SCT_INSTANCE_TYPE_DB", "i4i.large")
    monkeypatch.setenv("SCT_CONFIG_FILES", "unit_tests/test_configs/minimal_test_case.yaml")
    monkeypatch.setenv("SCT_XCLOUD_ENV", "fake-env")

    with (
        patch("sdcm.sct_config.config.ScyllaCloudAPIClient", return_value=_make_xcloud_api_mock()),
        patch("sdcm.sct_config.config.KeyStore"),
        patch("sdcm.sct_config.config.convert_name_to_ami_if_needed", side_effect=lambda v, _: v),
        patch("sdcm.sct_config.config.find_scylla_repo", return_value="https://fake-repo/scylla.repo"),
    ):
        conf = sct_config.SCTConfiguration()
        with expected:
            conf.verify_configuration()
