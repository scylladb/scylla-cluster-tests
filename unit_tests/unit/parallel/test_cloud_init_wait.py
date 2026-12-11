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

"""The cloud-init wait in `provision_instances_with_fallback()`, which GCE, Azure and OCI provision through."""

import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from sdcm.kernel_panic_checker import BaseKernelPanicChecker
from sdcm.logcollector import FileLog
from sdcm.provision.azure.provisioner import AzureProvisioner
from sdcm.provision.gce.provisioner import GceProvisioner
from sdcm.provision.helpers.cloud_init import CloudInitError
from sdcm.provision.provisioner import InstanceDefinition, PricingModel
from sdcm.sct_provision.instances_provider import provision_instances_with_fallback
from sdcm.test_config import TestConfig
from sdcm.utils.parallel_object import ParallelObjectException


def definition(index: int, use_public_ip: bool = False) -> InstanceDefinition:
    """Return a GCE-style InstanceDefinition named after the given index."""
    return InstanceDefinition(
        name=f"node-{index}",
        image_id="image-1",
        type="n2-highmem-16",
        user_name="scyllaadm",
        ssh_key=MagicMock(),
        use_public_ip=use_public_ip,
    )


def vm(index: int) -> MagicMock:
    """Return a stand-in provisioned VM with name and IP addresses derived from the given index."""
    instance = MagicMock(
        public_ip_address=f"1.2.3.{index}",
        private_ip_address=f"10.0.0.{index}",
        user_name="scyllaadm",
        ssh_key_name="test-key",
    )
    instance.name = f"node-{index}"
    return instance


def provision(definitions, instances, wait_side_effect, provisioner=None):
    """Provision through a stubbed provisioner; return the result and the patched remoter class."""
    provisioner = provisioner or MagicMock()
    provisioner.get_or_create_instances.return_value = instances
    with (
        patch("sdcm.sct_provision.instances_provider.record_spot_provision_outcome"),
        patch("sdcm.sct_provision.instances_provider.wait_cloud_init_completes", side_effect=wait_side_effect),
        patch("sdcm.sct_provision.instances_provider.RemoteCmdRunnerBase") as remoter_class,
    ):
        result = provision_instances_with_fallback(
            provisioner=provisioner,
            definitions=definitions,
            pricing_model=PricingModel.ON_DEMAND,
            fallback_on_demand=False,
        )
    return result, remoter_class


def test_cloud_init_waits_overlap():
    """Provisioning fails unless the cloud-init waits of all the nodes run at the same time."""
    count = 4
    barrier = threading.Barrier(count, timeout=5)
    instances = [vm(index) for index in range(1, count + 1)]

    result, _ = provision(
        [definition(index) for index in range(1, count + 1)], instances, lambda remoter, instance: barrier.wait()
    )

    assert result == instances


def test_each_node_is_waited_on_once_at_its_own_address():
    """Each node is waited on once, over SSH to the address its definition asks for."""
    waited = []
    definitions = [definition(1, use_public_ip=True), definition(2, use_public_ip=False)]

    _, remoter_class = provision(definitions, [vm(1), vm(2)], lambda remoter, instance: waited.append(instance.name))

    assert sorted(waited) == ["node-1", "node-2"]
    hostnames = sorted(call.kwargs["hostname"] for call in remoter_class.create_remoter.call_args_list)
    # node-1 asked for its public address, node-2 for its private one
    assert hostnames == ["1.2.3.1", "10.0.0.2"]


def test_cloud_init_failure_on_one_node_fails_provisioning():
    """A cloud-init failure on one node fails provisioning with that error, after every node was waited on."""
    waited = []

    def wait(remoter, instance):
        waited.append(instance.name)
        if instance.name == "node-2":
            raise CloudInitError("cloud-init failed on node-2")

    with pytest.raises(ParallelObjectException) as error:
        provision([definition(index) for index in range(1, 4)], [vm(index) for index in range(1, 4)], wait)

    assert "cloud-init failed on node-2" in str(error.value)
    assert sorted(waited) == ["node-1", "node-2", "node-3"]


class SerialConsole(BaseKernelPanicChecker):
    """A console checker whose console shows the node's sshd line."""

    def _get_console_output(self) -> str:
        return f"{self.node_name} sshd[1881]: Server listening on 0.0.0.0 port 22.\n"

    def _get_instance_identifier(self) -> str:
        return self.node_name


def test_a_node_without_ssh_gets_its_console_saved_for_the_log_collector(tmp_path):
    """Azure build #5: SSH never came up on the loader, no node object existed, and its console was never saved."""
    provisioner = MagicMock()
    provisioner.console_checker.side_effect = lambda name, logdir: SerialConsole(node_name=name, logdir=logdir)

    def wait(remoter, instance):
        if instance.name == "node-2":
            raise CloudInitError("SSH never came up on node-2")

    with (
        patch.object(TestConfig, "logdir", return_value=str(tmp_path)),
        pytest.raises(ParallelObjectException),
    ):
        provision([definition(1), definition(2)], [vm(1), vm(2)], wait, provisioner=provisioner)

    assert "sshd[1881]" in (tmp_path / "node-2" / "console_output.log").read_text()
    # where the log collector looks for it
    assert FileLog.find_local_files(str(tmp_path), "node-2/console_output.log")
    assert not (tmp_path / "node-1").exists()


def test_a_console_that_cannot_be_read_keeps_the_original_error():
    """A failure to save the console doesn't hide why SSH never came up."""
    provisioner = MagicMock()
    provisioner.console_checker.side_effect = RuntimeError("no boot diagnostics")

    with pytest.raises(ParallelObjectException) as error:
        provision(
            [definition(1)],
            [vm(1)],
            MagicMock(side_effect=CloudInitError("SSH never came up")),
            provisioner=provisioner,
        )

    assert "SSH never came up" in str(error.value)


def test_azure_and_gce_read_the_console_of_the_instance_by_name(tmp_path):
    """Azure and GCE build the console checker of the instance named by the provisioner."""
    azure = SimpleNamespace(_region="eastus", _resource_group_name="SCT-16fa3e36-eastus")
    gce = SimpleNamespace(
        _cache_key=GceProvisioner._cache_key,
        project_id="sct-project",
        _instance_zones={"loader-node-1": "us-east1-c"},
        availability_zone="us-east1-b",
    )

    with (
        patch("sdcm.utils.azure_utils.AzureService"),
        patch("sdcm.utils.gce_utils.get_gce_compute_instances_client", return_value=(MagicMock(), None)),
    ):
        azure_checker = AzureProvisioner.console_checker(azure, "loader-node-1", str(tmp_path))
        gce_checker = GceProvisioner.console_checker(gce, "loader-node-1", str(tmp_path))

    assert (azure_checker.vm_name, azure_checker.resource_group) == ("loader-node-1", "SCT-16fa3e36-eastus")
    # the zone it was created in, not the provisioner's primary one
    assert (gce_checker.instance_name, gce_checker.zone) == ("loader-node-1", "us-east1-c")


def test_no_instances_skips_the_wait():
    """Nothing is waited on when no instance was provisioned."""
    result, remoter_class = provision([], [], MagicMock(side_effect=AssertionError("must not be called")))

    assert result == []
    remoter_class.create_remoter.assert_not_called()
