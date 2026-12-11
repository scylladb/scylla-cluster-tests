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
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from invoke.runners import Result

from sdcm.logcollector import OOB_COLLECT_TIMEOUT, LoaderLogCollector, LogCollector
from sdcm.provision.azure.provisioner import AzureProvisioner
from sdcm.provision.azure.virtual_machine_provider import VirtualMachineProvider as AzureVirtualMachineProvider
from sdcm.provision.oci.provisioner import OciProvisioner
from sdcm.utils.oob_runner import ProvisionerCommandRunner, oob_runner_for

AZURE_OUTPUT_LIMIT = 4096
NO_TAIL_LIMIT = 8 * 1024 * 1024


class LocalAgentInstance:
    """A VmInstance whose run_command() runs locally, keeping only the last 4 KB of stdout like Azure."""

    name = "loader-node-1"

    def __init__(self):
        self.calls = []

    def run_command(self, command: str) -> Result:
        """Run the command locally and keep the last 4 KB of stdout."""
        self.calls.append(command)
        done = subprocess.run(["bash", "-c", command], capture_output=True, text=True, check=False)
        return Result(stdout=done.stdout[-AZURE_OUTPUT_LIMIT:], stderr=done.stderr, exited=done.returncode)


def _journal(lines: int) -> str:
    return "".join(
        f"Nov 17 10:00:{n % 60:02} loader sshd[42]: Connection closed by user ubuntu {n} [preauth]\n"
        for n in range(lines)
    )


def test_a_log_larger_than_the_agent_output_comes_back_whole(tmp_path):
    """A log over the agent's output limit is read back whole, in slices, and the staged file is removed."""
    source, local = tmp_path / "journal.txt", tmp_path / "out" / "journal.log"
    source.write_text(_journal(20_000))  # ~1.6 MB, far over 4 KB per call
    local.parent.mkdir()
    instance = LocalAgentInstance()
    runner = ProvisionerCommandRunner(instance, chunk_size=3000, max_chunks=100, max_log_bytes=NO_TAIL_LIMIT)

    assert runner.run_command_and_save_output(f"cat {source}", str(local)).ok

    assert local.read_text() == source.read_text()
    assert len(instance.calls) > 3  # staged, then read in slices
    assert instance.calls[-1].startswith("dd ") and "rm -f /tmp/sct-oob-" in instance.calls[-1]
    assert not list(Path("/tmp").glob(instance.calls[-1].split("rm -f /tmp/")[1] + "*"))


def test_azure_keeps_the_end_of_a_journal_within_its_call_budget(tmp_path):
    """Azure build #2: 24 slices of a journal took ~12 minutes, past the 300s per-node timeout."""
    source, local = tmp_path / "journal.txt", tmp_path / "journal.log"
    source.write_text(_journal(20_000))
    instance = LocalAgentInstance()
    runner = ProvisionerCommandRunner(
        instance,
        chunk_size=AzureProvisioner.oob_chunk_size,
        max_chunks=AzureProvisioner.oob_max_chunks,
        max_log_bytes=AzureProvisioner.oob_max_log_bytes,
    )

    assert runner.run_command_and_save_output(f"cat {source}", str(local)).ok

    assert local.read_bytes() == source.read_bytes()[-AzureProvisioner.oob_max_log_bytes :]
    assert len(instance.calls) <= AzureProvisioner.oob_max_chunks + 1  # stage + slices


def _incompressible(path):
    path.write_bytes(
        subprocess.run(["head", "-c", "200000", "/dev/urandom"], capture_output=True, check=True).stdout.hex().encode()
    )


def test_a_log_that_compresses_badly_keeps_its_end_with_a_shorter_tail(tmp_path):
    """A log that doesn't fit the call budget keeps its end, with a halved tail."""
    source, local = tmp_path / "journal.txt", tmp_path / "journal.log"
    _incompressible(source)
    instance = LocalAgentInstance()
    runner = ProvisionerCommandRunner(
        instance,
        chunk_size=AzureProvisioner.oob_chunk_size,
        max_chunks=AzureProvisioner.oob_max_chunks,
        max_log_bytes=AzureProvisioner.oob_max_log_bytes,
    )

    assert runner.run_command_and_save_output(f"cat {source}", str(local)).ok

    collected = local.read_bytes()
    assert len(collected) >= AzureProvisioner.oob_max_log_bytes // 8
    assert source.read_bytes().endswith(collected)
    assert len(instance.calls) <= AzureProvisioner.oob_max_chunks + 1


def test_a_log_over_the_call_budget_keeps_what_arrived(tmp_path):
    """Past the call cap, the slices that arrived are still decoded and saved."""
    source, local = tmp_path / "journal.txt", tmp_path / "journal.log"
    _incompressible(source)
    runner = ProvisionerCommandRunner(LocalAgentInstance(), chunk_size=3000, max_chunks=2, max_log_bytes=NO_TAIL_LIMIT)

    assert runner.run_command_and_save_output(f"cat {source}", str(local)).ok

    collected = local.read_text()
    assert collected and source.read_text().startswith(collected)


def test_a_node_whose_agent_failed_once_is_not_called_again(tmp_path):
    """Scylla images mask the cloud agent: each call to such a DB node waits out its timeout (OCI: 6 minutes)."""
    instance = Mock(run_command=Mock(side_effect=TimeoutError("agent never picked the command up")))
    instance.name = "db-node-1"
    runner = ProvisionerCommandRunner(instance, chunk_size=3000, max_chunks=6, max_log_bytes=NO_TAIL_LIMIT)
    node = SimpleNamespace(name="db-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner)

    for log in ("cloud-init-output.log", "cloud-init.log", "system.log"):
        assert LogCollector.collect_log_remotely(node, f"cat /var/log/{log}", str(tmp_path / log)) == (None, False)

    instance.run_command.assert_called_once()


def test_only_provisioners_with_a_command_channel_get_a_runner():
    """Azure and OCI get a runner; GCE and nodes without a provisioner don't."""

    def instance_of(provisioner):
        return SimpleNamespace(name="node", _provisioner=provisioner)

    assert oob_runner_for(instance_of(Mock(spec=AzureProvisioner, oob_chunk_size=3000, oob_max_chunks=24)))
    assert oob_runner_for(instance_of(Mock(spec=OciProvisioner, oob_chunk_size=500_000, oob_max_chunks=20)))
    assert oob_runner_for(instance_of(Mock(oob_chunk_size=None))) is None  # GCE: run_command() needs SSH
    assert oob_runner_for(SimpleNamespace(name="gce-instance")) is None  # a GCE compute Instance
    assert oob_runner_for(None) is None
    assert AzureProvisioner.oob_chunk_size < AZURE_OUTPUT_LIMIT


def test_db_nodes_get_no_runner_since_scylla_images_mask_the_agent():
    """Scylla images mask the cloud agent, so DB nodes get no runner, while loaders do."""
    azure = Mock(spec=AzureProvisioner, oob_chunk_size=3000, oob_max_chunks=6)
    db_node = SimpleNamespace(name="db-node-1", tags={"NodeType": "scylla-db"}, _provisioner=azure)
    loader = SimpleNamespace(name="loader-node-1", tags={"NodeType": "loader"}, _provisioner=azure)

    assert oob_runner_for(db_node) is None
    assert oob_runner_for(loader)


def test_a_run_command_node_needs_no_remote_dir(tmp_path):
    """The runner saves logs locally: a remote mkdir would be one more slow call, before any log."""
    runner = Mock(spec=ProvisionerCommandRunner, instance_id="loader-node-1")
    node = SimpleNamespace(name="loader-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner)
    collector = LoaderLogCollector([node], test_id="e811512f", storage_dir=str(tmp_path), params={})

    assert collector.create_remote_storage_dir(node) == f"{collector.node_remote_dir}/loader-node-1"
    runner.run.assert_not_called()


def test_an_azure_call_that_never_finishes_raises():
    """A VM without the agent never answers: the Azure call raises after its timeout."""
    poller = Mock(result=Mock(return_value=None))
    provider = SimpleNamespace(
        _cache={"loader-node-1": object()},
        _resource_group_name="SCT-rg",
        _azure_service=Mock(compute=Mock(virtual_machines=Mock(begin_run_command=Mock(return_value=poller)))),
    )

    with pytest.raises(TimeoutError, match="loader-node-1"):
        AzureVirtualMachineProvider.run_command(provider, "loader-node-1", "journalctl", timeout=300)

    poller.result.assert_called_once_with(timeout=300)


def test_collect_log_remotely_goes_through_the_runner_of_a_node_without_ssh(tmp_path):
    """Without SSH, a boot log is collected through the runner into a local file."""
    source, local = tmp_path / "cloud-init.log", tmp_path / "node" / "cloud-init.log"
    source.write_text(_journal(500))
    runner = ProvisionerCommandRunner(LocalAgentInstance(), chunk_size=3000, max_chunks=24, max_log_bytes=NO_TAIL_LIMIT)
    node = SimpleNamespace(name="loader-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner)

    assert LogCollector.collect_log_remotely(node, f"cat {source}", str(local)) == (str(local), False)
    assert local.read_text() == source.read_text()


def test_collect_log_remotely_through_run_command_skips_all_but_the_boot_logs(tmp_path):
    """A DB node has ~30 command logs: through Azure Run Command they took longer than the collect timeout."""
    runner = Mock(spec=ProvisionerCommandRunner, instance_id="db-node-1")
    node = SimpleNamespace(name="db-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner)

    assert LogCollector.collect_log_remotely(node, "nodetool status", str(tmp_path / "nodetool-status.log")) == (
        None,
        False,
    )
    runner.run_command_and_save_output.assert_not_called()


def test_collect_log_remotely_survives_an_sdk_error(tmp_path):
    """A cloud SDK error yields no log instead of stopping the node's collection."""
    runner = Mock(run_command_and_save_output=Mock(side_effect=OSError("agent unreachable")), instance_id="node")
    node = SimpleNamespace(name="loader-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner)

    assert LogCollector.collect_log_remotely(node, "journalctl", str(tmp_path / "system.log")) == (None, False)


def _azure_loader_without_ssh():
    instance = SimpleNamespace(name="loader-node-1", _provisioner=Mock(spec=AzureProvisioner))
    runner = Mock(instance_id="loader-node-1", run_command_and_save_output=Mock(return_value=Mock(ok=True)))
    return SimpleNamespace(
        name="loader-node-1", remoter=Mock(is_up=Mock(return_value=False)), oob_runner=runner, _instance=instance
    )


def test_a_node_without_ssh_gets_the_cloud_init_logs_before_the_journal(tmp_path):
    """Azure build #2: the journal went first, and the per-node timeout hit before the cloud-init logs."""
    node = _azure_loader_without_ssh()
    collector = LoaderLogCollector([node], test_id="e811512f", storage_dir=str(tmp_path), params={})

    with patch.object(LoaderLogCollector, "archive_to_tarfile", return_value=None):
        collector.collect_node_logs()

    commands = [call.kwargs["command"] for call in node.oob_runner.run_command_and_save_output.call_args_list]
    assert "cat /var/log/cloud-init.log" in commands
    assert commands[-1].startswith("sudo journalctl")


def test_nodes_with_a_run_command_channel_get_the_longer_collect_timeout(tmp_path):
    """A collector with a Run Command node waits OOB_COLLECT_TIMEOUT, not its own timeout."""
    collector = LoaderLogCollector(
        [_azure_loader_without_ssh()], test_id="e811512f", storage_dir=str(tmp_path), params={}
    )

    with patch("sdcm.logcollector.ParallelObject") as parallel:
        parallel.return_value.run.return_value = []
        collector.collect_node_logs()

    assert parallel.call_args.kwargs["timeout"] == OOB_COLLECT_TIMEOUT
