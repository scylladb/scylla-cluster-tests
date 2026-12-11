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

"""Unit test to verify provision_resources sends error events to Argus."""

from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner
from ssh2.exceptions import AuthenticationError

from sct import provision_resources
from sdcm.remote.base import RetryableNetworkException
from sdcm.remote.libssh2_client.exceptions import ConnectTimeout, FailedToRunCommand
from sdcm.sct_config.sections.agent import AgentConfig
from sdcm.test_config import TestConfig
from sdcm.utils.common import get_testrun_dir


def _remoter_error(ssh_error: Exception) -> RetryableNetworkException:
    """Build the error that 'remoter.run()' raises when the SSH connection fails."""
    return RetryableNetworkException(str(ssh_error), original=FailedToRunCommand(MagicMock(), ssh_error))


def test_provision_resources_sends_error_event_to_argus():
    """A provisioning failure reaches Argus as a CRITICAL event, error status and finalized run, so it is visible there."""
    # Mock the necessary components
    with (
        patch("sct.init_and_verify_sct_config") as mock_config,
        patch("sct.get_test_config") as mock_test_config,
        patch("sct.LocalHost"),
        patch("sct.SCTProvisionLayout") as mock_layout,
        patch("sct.add_file_logger"),
    ):
        # Setup mocks
        mock_params = MagicMock()
        mock_params.get.side_effect = lambda key, default=None: {
            "user_prefix": "test",
            "test_id": "test-id-12345",
            "logs_transport": "none",
            "agent": AgentConfig(enabled=False),
        }.get(key, default)
        mock_config.return_value = mock_params

        test_config_instance = MagicMock()
        test_config_instance.test_id.return_value = "test-id-12345"
        mock_argus_client = MagicMock()
        test_config_instance.argus_client.return_value = mock_argus_client
        mock_test_config.return_value = test_config_instance

        # Make provision fail with an exception
        provision_error = Exception("InsufficientInstanceCapacity: Not enough instances available")
        mock_layout.return_value.provision.side_effect = provision_error

        # SCT_CLUSTER_BACKEND is set via --backend flag, no env var needed

        # Use Click's CliRunner to invoke the command
        runner = CliRunner()
        result = runner.invoke(provision_resources, ["--backend", "aws", "--test-name", "test"])

        # Verify command exited with error code 1
        assert result.exit_code == 1

        # Verify argus_client was initialized
        test_config_instance.init_argus_client.assert_called_once()

        # Verify submit_event was called
        assert mock_argus_client.submit_event.called

        # Get the event payload that was submitted
        call_args = mock_argus_client.submit_event.call_args
        event_payload = call_args[0][0] if call_args[0] else call_args[1].get("event_payload")

        # Verify the event payload structure
        assert event_payload is not None
        assert event_payload["run_id"] == "test-id-12345"
        assert event_payload["severity"] == "CRITICAL"
        assert event_payload["event_type"] == "TestFrameworkEvent"
        assert "Failed to provision aws resources" in event_payload["message"]

        # Verify TEST_ERROR status was set
        mock_argus_client.set_sct_run_status.assert_called_once()

        # Verify the run was finalized
        mock_argus_client.finalize_sct_run.assert_called_once()

        # The test never runs: collect-logs finds this logdir, and the consoles saved in it, by its test_id file
        test_config_instance.mark_logdir_with_test_id.assert_called_once()


def test_a_logdir_marked_after_failed_provisioning_is_the_one_collect_logs_searches(tmp_path):
    """Azure build #7: provisioning failed, no logdir had a test_id file, and the loader's saved console was lost."""
    logdir = tmp_path / "20261210-124054-808274"
    logdir.mkdir()
    (tmp_path / "20261210-125645-400817-collect-logs").mkdir()

    with (
        patch.object(TestConfig, "logdir", return_value=str(logdir)),
        patch.object(TestConfig, "_test_id", "07132433"),
    ):
        TestConfig.mark_logdir_with_test_id()

    assert get_testrun_dir(str(tmp_path), "07132433") == str(logdir)


@pytest.mark.parametrize(
    "tunnel_env_val,expected_use_tunnel",
    [
        pytest.param("true", True, id="ssh-tunnel-on"),
        pytest.param("false", False, id="ssh-tunnel-off"),
    ],
)
def test_provision_resources_reports_config_init_failure_to_argus(monkeypatch, tunnel_env_val, expected_use_tunnel):
    """A config init failure is reported to Argus through a client built from the env test_id and tunnel flag.

    This covers the scenario where the unified package download fails with 404,
    raising a FileNotFoundError before provisioning even begins.
    When params is None, get_argus_client is used directly to bypass the
    enable_argus check that would silently swallow the error with MagicMock.
    Verifies use_tunnel is derived from SCT_ARGUS_USE_SSH_TUNNEL env var.
    """
    monkeypatch.setenv("SCT_TEST_ID", "test-id-67890")
    monkeypatch.setenv("SCT_ARGUS_USE_SSH_TUNNEL", tunnel_env_val)

    with (
        patch("sct.init_and_verify_sct_config") as mock_config,
        patch("sct.get_test_config") as mock_test_config,
        patch("sct.get_argus_client") as mock_get_argus_client,
        patch("sct.add_file_logger"),
    ):
        # init_and_verify_sct_config raises FileNotFoundError (unified package 404)
        config_error = FileNotFoundError(
            "Unified package not found or failed to download: "
            "https://downloads.scylladb.com/unstable/scylla/master/relocatable/latest/"
            "scylla-unified-2026.2.0~dev-0.20260330.x86_64.tar.gz. "
            "The URL may not exist or is not accessible."
        )
        mock_config.side_effect = config_error

        test_config_instance = MagicMock()
        test_config_instance.test_id.return_value = "test-id-67890"
        mock_test_config.return_value = test_config_instance

        # Mock get_argus_client to return a real mock client
        mock_argus_client = MagicMock()
        mock_get_argus_client.return_value = mock_argus_client

        runner = CliRunner()
        result = runner.invoke(provision_resources, ["--backend", "aws", "--test-name", "test"])

        # Verify command exited with error code 1
        assert result.exit_code == 1

        # Verify get_argus_client was called directly with test_id and use_tunnel (not via test_config.init_argus_client)
        mock_get_argus_client.assert_called_once_with(run_id="test-id-67890", use_tunnel=expected_use_tunnel)

        # Verify test_config.init_argus_client was NOT called (params is None)
        test_config_instance.init_argus_client.assert_not_called()

        # Verify test_id was set from environment variable
        test_config_instance.set_test_id_only.assert_called_with("test-id-67890")

        # Verify submit_event was called on the directly-created client
        assert mock_argus_client.submit_event.called

        # Get the event payload that was submitted
        call_args = mock_argus_client.submit_event.call_args
        event_payload = call_args[0][0] if call_args[0] else call_args[1].get("event_payload")

        # Verify the event payload contains FileNotFoundError details
        assert event_payload is not None
        assert event_payload["run_id"] == "test-id-67890"
        assert event_payload["severity"] == "CRITICAL"
        assert event_payload["event_type"] == "TestFrameworkEvent"
        assert "FileNotFoundError" in event_payload["message"]
        assert "Failed to provision aws resources" in event_payload["message"]

        # Verify TEST_ERROR status was set
        mock_argus_client.set_sct_run_status.assert_called_once()

        # Verify the run was finalized
        mock_argus_client.finalize_sct_run.assert_called_once()


def test_provision_resources_without_test_id_skips_argus_report(monkeypatch):
    """Without a test_id there is no Argus run to report to, so provisioning failures stay local."""
    monkeypatch.delenv("SCT_TEST_ID", raising=False)

    with (
        patch("sct.init_and_verify_sct_config") as mock_config,
        patch("sct.get_test_config") as mock_test_config,
        patch("sct.add_file_logger"),
    ):
        # init_and_verify_sct_config raises an error
        mock_config.side_effect = FileNotFoundError("Package not found")

        test_config_instance = MagicMock()
        mock_argus_client = MagicMock()
        test_config_instance.argus_client.return_value = mock_argus_client
        mock_test_config.return_value = test_config_instance

        runner = CliRunner()
        result = runner.invoke(provision_resources, ["--backend", "aws", "--test-name", "test"])

        # Verify command exited with error code 1
        assert result.exit_code == 1

        # Verify argus_client was NOT initialized (no test_id available)
        test_config_instance.init_argus_client.assert_not_called()

        # Verify submit_event was NOT called
        assert not mock_argus_client.submit_event.called


@pytest.mark.parametrize(
    "create_instance_effect,expected_error",
    [
        pytest.param(
            {"return_value": None},
            "RuntimeError: SCT runner image was not found in us-east-1",
            id="image_not_found",
        ),
        pytest.param(
            {"side_effect": Exception("InsufficientInstanceCapacity")},
            "Exception: InsufficientInstanceCapacity",
            id="create_instance_raises",
        ),
    ],
)
def test_create_runner_instance_reports_creation_failure_to_argus(
    monkeypatch, tmp_path, create_instance_effect, expected_error
):
    """A run whose SCT runner could not be created gets a CRITICAL event in Argus."""
    monkeypatch.setenv("SCT_TEST_ID", "runner-test-id")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "aws")
    # The command deletes and writes ./sct_runner_ip, keep it away from a real one.
    monkeypatch.chdir(tmp_path)

    with (
        patch("sct.SCTConfiguration") as mock_config,
        patch("sct.get_sct_runner") as mock_get_sct_runner,
        patch("sct.get_test_config") as mock_test_config,
        patch("sct.add_file_logger"),
        patch("sdcm.utils.sct_cmd_helpers.get_all_regions", return_value=["us-east-1"]),
    ):
        mock_config.return_value.get.side_effect = lambda key, default=None: {"test_id": "runner-test-id"}.get(
            key, default
        )
        mock_get_sct_runner.return_value.create_instance.configure_mock(**create_instance_effect)
        mock_argus_client = MagicMock()
        mock_test_config.return_value.argus_client.return_value = mock_argus_client

        from sct import create_runner_instance  # noqa: PLC0415

        result = CliRunner().invoke(
            create_runner_instance,
            ["--cloud-provider", "aws", "--region", "us-east-1", "--test-id", "runner-test-id", "--duration", "60"],
        )

    assert result.exit_code == 1
    event_payload = mock_argus_client.submit_event.call_args.args[0]
    assert event_payload["run_id"] == "runner-test-id"
    assert event_payload["severity"] == "CRITICAL"
    assert f"Failed to provision aws SCT runner: {expected_error}" in event_payload["message"]
    mock_argus_client.set_sct_run_status.assert_called_once()
    mock_argus_client.finalize_sct_run.assert_called_once()


def test_create_runner_instance_reports_ssh_failure_to_argus(monkeypatch, tmp_path):
    """The case from SCT-245: the runner is created, but SSH to it fails with an authentication error.

    A stale SCT_TEST_ID left in the environment must not take the event away from the --test-id run.
    """
    monkeypatch.setenv("SCT_TEST_ID", "stale-test-id")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "oci")
    monkeypatch.chdir(tmp_path)

    with (
        patch("sct.SCTConfiguration") as mock_config,
        patch("sct.get_sct_runner") as mock_get_sct_runner,
        patch("sct.get_test_config") as mock_test_config,
        patch("sct.add_file_logger"),
        patch("sdcm.utils.sct_cmd_helpers.get_all_regions", return_value=["us-ashburn-1"]),
        patch("sct.time.sleep"),
    ):
        mock_config.return_value.get.side_effect = lambda key, default=None: {"test_id": "stale-test-id"}.get(
            key, default
        )
        sct_runner = mock_get_sct_runner.return_value
        sct_runner.get_instance_public_ip.return_value = "10.0.0.1"
        # ssh2-python raises it with no message
        sct_runner.get_remoter.return_value.run.side_effect = _remoter_error(AuthenticationError())
        mock_argus_client = MagicMock()
        mock_test_config.return_value.argus_client.return_value = mock_argus_client

        from sct import create_runner_instance  # noqa: PLC0415

        result = CliRunner().invoke(
            create_runner_instance,
            ["--cloud-provider", "oci", "--region", "us-ashburn-1", "--test-id", "runner-test-id", "--duration", "60"],
        )

    assert result.exit_code == 1
    assert sct_runner.get_remoter.return_value.run.call_count == 3
    event_payload = mock_argus_client.submit_event.call_args.args[0]
    assert event_payload["run_id"] == "runner-test-id"
    assert (
        "Failed to provision oci SCT runner: RuntimeError: Unable to SSH to the SCT runner at 10.0.0.1: "
        "the runner refused the SSH key (AuthenticationError)"
    ) in event_payload["message"]
    mock_argus_client.set_sct_run_status.assert_called_once()


def test_verify_runner_ssh_does_not_retry_unreachable_runner():
    """An unreachable runner already used the whole connect timeout, so it fails at once."""
    remoter = MagicMock()
    remoter.run.side_effect = _remoter_error(ConnectTimeout("Failed to connect in 240 seconds"))

    from sct import _verify_runner_ssh  # noqa: PLC0415

    with patch("sct.time.sleep") as mock_sleep, pytest.raises(RuntimeError, match="ConnectTimeout"):
        _verify_runner_ssh(remoter=remoter, host="10.0.0.1")

    remoter.run.assert_called_once_with("true", timeout=200, verbose=False, retry=0, new_session=True)
    mock_sleep.assert_not_called()


def test_verify_runner_ssh_retries_failed_login():
    """A login that fails once, right after the runner comes up, passes on the next attempt."""
    remoter = MagicMock()
    remoter.run.side_effect = [_remoter_error(AuthenticationError()), MagicMock()]

    from sct import _verify_runner_ssh  # noqa: PLC0415

    with patch("sct.time.sleep") as mock_sleep:
        _verify_runner_ssh(remoter=remoter, host="10.0.0.1")

    assert remoter.run.call_count == 2
    mock_sleep.assert_called_once_with(30)
