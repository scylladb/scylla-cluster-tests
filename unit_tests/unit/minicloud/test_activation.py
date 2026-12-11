"""Tests for minicloud activation predicates, endpoint resolution and the health probe."""

import os
from unittest.mock import MagicMock, patch

import pytest
import requests

from sdcm.utils.azure_utils import AzureService
from sdcm.utils.metaclasses import Singleton
from sdcm.utils.minicloud.activation import (
    MINICLOUD_IO_PROPERTIES,
    apply_minicloud_exhausted_capacity,
    check_minicloud_reachability,
    set_minicloud_endpoint_env,
    set_minicloud_exhausted_capacity,
    validate_minicloud_params,
)
from sdcm.utils.minicloud.config import MinicloudError
from sdcm.utils.minicloud.endpoint import (
    MINICLOUD_PORT,
    MinicloudActivationError,
    get_minicloud_endpoint,
    is_minicloud_active,
)
from unit_tests.unit.minicloud.conftest import _patch_probe_session


def test_is_minicloud_active_from_aws_endpoint_url(monkeypatch):
    """A localhost AWS_ENDPOINT_URL activates minicloud."""
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:5000")
    assert is_minicloud_active() is True


def test_is_minicloud_active_from_sct_env(monkeypatch):
    """SCT_MINICLOUD_ENDPOINT_URL activates minicloud."""
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:5000")
    assert is_minicloud_active() is True


def test_minicloud_docker_env_does_not_activate(monkeypatch):
    """No bare MINICLOUD_* env var may redirect a run by itself — activation is explicit."""
    monkeypatch.setenv("MINICLOUD_DOCKER", "minicloud:latest")
    assert is_minicloud_active() is False


def test_is_minicloud_active_from_params():
    """A test-case yaml can only switch minicloud on through the param, not the environment."""
    assert is_minicloud_active(params={"minicloud_endpoint_url": "http://localhost:5000"}) is True
    assert get_minicloud_endpoint(params={"minicloud_endpoint_url": "http://localhost:6000"}) == "http://localhost:6000"


def test_is_minicloud_inactive_for_empty_params():
    """Empty params or an empty minicloud_endpoint_url leave minicloud inactive."""
    assert is_minicloud_active(params={}) is False
    assert is_minicloud_active(params={"minicloud_endpoint_url": ""}) is False


def test_minicloud_endpoint_env_beats_params(monkeypatch):
    """SCT_MINICLOUD_ENDPOINT_URL takes precedence over the minicloud_endpoint_url param."""
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:7000")
    assert get_minicloud_endpoint(params={"minicloud_endpoint_url": "http://localhost:6000"}) == "http://localhost:7000"


def test_is_minicloud_inactive_by_default():
    """With no endpoint env vars or params minicloud is inactive."""
    assert is_minicloud_active() is False


def test_is_minicloud_inactive_for_real_aws_endpoint(monkeypatch):
    """A real-cloud AWS_ENDPOINT_URL leaves minicloud inactive."""
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://ec2.us-east-1.amazonaws.com")
    assert is_minicloud_active() is False


def test_get_minicloud_endpoint_from_env(monkeypatch):
    """The endpoint resolves from a localhost AWS_ENDPOINT_URL."""
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:9999")
    assert get_minicloud_endpoint() == "http://localhost:9999"


def test_get_minicloud_endpoint_ignores_real_cloud_aws_endpoint(monkeypatch):
    """Endpoint resolution must mirror activation: only a localhost SDK override counts.

    A host exporting a real-cloud AWS_ENDPOINT_URL would otherwise hijack the endpoint of
    a yaml-activated run, and the manager would probe/start the wrong port.
    """
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://ec2.us-east-1.amazonaws.com")
    params = {"minicloud_endpoint_url": "http://localhost:6000"}
    assert get_minicloud_endpoint(params=params) == "http://localhost:6000"


def test_get_minicloud_endpoint_from_gce_env(monkeypatch):
    """GCE_ENDPOINT_URL activates minicloud, so it must resolve as an endpoint too."""
    monkeypatch.setenv("GCE_ENDPOINT_URL", "http://localhost:9099")
    assert get_minicloud_endpoint() == "http://localhost:9099"


def test_get_minicloud_endpoint_default():
    """The endpoint defaults to localhost on MINICLOUD_PORT."""
    assert get_minicloud_endpoint() == f"http://localhost:{MINICLOUD_PORT}"


def test_check_minicloud_reachability_success():
    """A 200 response to the DescribeVpcs probe reports minicloud reachable."""
    mock_response = MagicMock()
    mock_response.status_code = 200
    patcher, session = _patch_probe_session(response=mock_response)
    with patcher:
        assert check_minicloud_reachability("http://localhost:5000") is True
    assert session.post.call_args.kwargs["data"]["Action"] == "DescribeVpcs"


def test_check_minicloud_reachability_400_is_unhealthy():
    """An HTTP 400 probe response raises RuntimeError."""
    mock_response = MagicMock()
    mock_response.status_code = 400
    mock_response.text = "<Error><Code>UnsupportedOperation</Code></Error>"
    patcher, _ = _patch_probe_session(response=mock_response)
    with patcher:
        with pytest.raises(RuntimeError, match="HTTP 400"):
            check_minicloud_reachability("http://localhost:5000")


def test_check_minicloud_reachability_connection_error():
    """A connection error during the probe raises RuntimeError saying minicloud is unreachable."""
    patcher, _ = _patch_probe_session(side_effect=requests.ConnectionError("refused"))
    with patcher:
        with pytest.raises(RuntimeError, match="minicloud is not reachable"):
            check_minicloud_reachability("http://localhost:5000")


def test_check_minicloud_reachability_timeout():
    """A probe timeout raises RuntimeError mentioning the timeout."""
    patcher, _ = _patch_probe_session(side_effect=requests.Timeout("timed out"))
    with patcher:
        with pytest.raises(RuntimeError, match="timed out"):
            check_minicloud_reachability("http://localhost:5000")


def test_check_minicloud_reachability_other_requests_errors_are_runtime_errors():
    """Every probe failure must surface as RuntimeError — callers retry on that alone.

    A escaping RequestException (InvalidURL from a malformed endpoint, TooManyRedirects)
    would bypass ensure_minicloud_ready's retry loop and abort the run.
    """
    patcher, _ = _patch_probe_session(side_effect=requests.exceptions.InvalidURL("bad url"))
    with patcher:
        with pytest.raises(RuntimeError, match="probe against"):
            check_minicloud_reachability("http://localhost:5000")


def _capacity_reply(status_code, body):
    response = MagicMock(status_code=status_code, text=str(body))
    if isinstance(body, list):
        response.json.return_value = body
    else:
        response.json.side_effect = ValueError("not json")
    return response


def test_set_exhausted_capacity_puts_the_scopes():
    """The scopes go to /minicloud/capacity, with the endpoint's trailing slash dropped."""
    scopes = ["spot:us-east-1a", "eu-west-1"]
    patcher, session = _patch_probe_session()
    session.put.return_value = _capacity_reply(200, scopes)
    with patcher:
        set_minicloud_exhausted_capacity(scopes, "http://localhost:5000/")
    session.put.assert_called_once_with("http://localhost:5000/minicloud/capacity", json=scopes, timeout=10)


@pytest.mark.parametrize(
    "reply",
    [
        _capacity_reply(200, ""),  # an older image: the PUT reached S3 instead
        _capacity_reply(200, ["eu-west-1"]),
        _capacity_reply(400, "unknown market"),
    ],
)
def test_set_exhausted_capacity_fails_unless_echoed(reply):
    """Only a 200 that echoes the list back counts: anything else means the image lacks the endpoint."""
    patcher, session = _patch_probe_session()
    session.put.return_value = reply
    with patcher:
        with pytest.raises(MinicloudError, match="minicloud#456"):
            set_minicloud_exhausted_capacity(["spot:us-east-1a"], "http://localhost:5000")


def test_apply_exhausted_capacity_clears_what_a_reused_emulator_kept():
    """With no scopes set, scopes an earlier run left on the emulator are cleared."""
    patcher, session = _patch_probe_session()
    session.get.return_value = _capacity_reply(200, ["spot:eu-west-1a"])
    session.put.return_value = _capacity_reply(200, [])
    with patcher:
        apply_minicloud_exhausted_capacity([], "http://localhost:5000")
    session.put.assert_called_once_with("http://localhost:5000/minicloud/capacity", json=[], timeout=10)


@pytest.mark.parametrize(
    "reply",
    [
        _capacity_reply(200, []),  # nothing left over
        _capacity_reply(403, "<Error><Code>AccessDenied</Code></Error>"),  # an older image: S3 answered
    ],
)
def test_apply_exhausted_capacity_leaves_a_clean_or_older_emulator_alone(reply):
    """No PUT when nothing is left over, or when an older image answers the GET from S3."""
    patcher, session = _patch_probe_session()
    session.get.return_value = reply
    with patcher:
        apply_minicloud_exhausted_capacity([], "http://localhost:5000")
    session.put.assert_not_called()


@pytest.mark.parametrize("instance_provision", ["on_demand", "spot", "spot_fleet"])
@pytest.mark.parametrize(
    "io_properties", [MINICLOUD_IO_PROPERTIES, "configurations/minicloud/scylla.d/mini-spider1/io_properties.yaml"]
)
def test_validate_minicloud_params_accepts_overlay_values(instance_provision, io_properties):
    """Overlay params (on_demand/spot/spot_fleet, private SSH, KMS off, no iotune, minicloud IO files) pass validation."""
    validate_minicloud_params(
        params={
            "instance_provision": instance_provision,
            "ip_ssh_connections": "private",
            "enterprise_disable_kms": True,
            "force_run_iotune": False,
            "scylla_d_overrides_files": ["configurations/minicloud/scylla.d/io.conf", io_properties],
        }
    )


def test_validate_minicloud_params_rejects_missing_overlay():
    """Default params (public-IP SSH, KMS on) mean the overlay was not layered — fail fast."""
    with pytest.raises(MinicloudError, match="configurations/minicloud.yaml"):
        validate_minicloud_params(
            params={
                "instance_provision": "spot",
                "ip_ssh_connections": "public",
                "enterprise_disable_kms": False,
            }
        )


@pytest.mark.parametrize("backend", ["aws", "gce", "azure"])
def test_validate_minicloud_params_rejects_backend_defaults_without_overlay(backend):
    """On aws, gce and azure the defaults pass every other check: only the IO properties show the overlay is missing."""
    with pytest.raises(MinicloudError, match="scylla_d_overrides_files"):
        validate_minicloud_params(
            params={
                "cluster_backend": backend,
                "instance_provision": "spot",
                "ip_ssh_connections": "private",
                "enterprise_disable_kms": False,
                "force_run_iotune": False,
                "scylla_d_overrides_files": [],
            }
        )


def test_validate_minicloud_params_allows_kms_on_minicloud_backends_only():
    """KMS left enabled passes validation on aws, gce and azure and is rejected on other backends."""
    params = {
        "instance_provision": "on_demand",
        "ip_ssh_connections": "private",
        "enterprise_disable_kms": False,
        "force_run_iotune": False,
        "scylla_d_overrides_files": [MINICLOUD_IO_PROPERTIES],
    }
    for backend in ("aws", "gce", "azure"):
        validate_minicloud_params(params={**params, "cluster_backend": backend})
    with pytest.raises(MinicloudError, match="enterprise_disable_kms"):
        validate_minicloud_params(params={**params, "cluster_backend": "gce-siren"})


def test_set_endpoint_env_exports_azure_vars_for_azure_backend():
    """For the azure backend the endpoint env exports AZURE_ENDPOINT_URL on the HTTPS port and the CA bundle."""
    set_minicloud_endpoint_env("http://localhost:5000", "azure", ca_bundle="/tmp/bundle.pem")
    assert os.environ["AZURE_ENDPOINT_URL"] == "https://localhost:5443"
    assert os.environ["REQUESTS_CA_BUNDLE"] == "/tmp/bundle.pem"
    assert os.environ["AWS_ENDPOINT_URL"] == "http://localhost:5000"


@pytest.fixture
def fresh_azure_service(monkeypatch):
    """Start each test from a new AzureService: the provider classes build one at import time"""
    monkeypatch.delitem(Singleton._instances, AzureService, raising=False)
    monkeypatch.setattr(AzureService, "_real_cloud_instance", None, raising=False)
    monkeypatch.delenv("SCT_CLUSTER_BACKEND", raising=False)


@pytest.mark.parametrize(
    "client_property, client_class",
    [
        ("compute", "ComputeManagementClient"),
        ("network", "NetworkManagementClient"),
        ("resource", "ResourceManagementClient"),
        ("keyvault", "KeyVaultManagementClient"),
        ("subscription", "SubscriptionClient"),
        ("resource_graph", "ResourceGraphClient"),
    ],
)
def test_every_arm_client_is_redirected(fresh_azure_service, monkeypatch, client_property, client_class):
    """Every Azure ARM client is built with minicloud's fake credential, base URL and scopes, skipping KeyStore."""
    monkeypatch.setenv("AZURE_ENDPOINT_URL", "https://localhost:5443")
    with (
        patch("sdcm.utils.azure_utils.KeyStore") as keystore,
        patch("sdcm.utils.azure_utils.ClientSecretCredential") as credential,
        patch(f"sdcm.utils.azure_utils.{client_class}") as client,
    ):
        _ = getattr(AzureService(), client_property)
    keystore.assert_not_called()
    credential.assert_called_once_with(
        tenant_id="00000000-0000-0000-0000-000000000000",
        client_id="minicloud",
        client_secret="minicloud",
        authority="https://localhost:5443",
        disable_instance_discovery=True,
    )
    client.assert_called_once()
    assert client.call_args.kwargs["credential"] is credential.return_value
    assert client.call_args.kwargs["base_url"] == "https://localhost:5443"
    assert client.call_args.kwargs["credential_scopes"] == ["https://localhost:5443/.default"]


def test_guard_refuses_arm_clients_before_activation(fresh_azure_service, monkeypatch):
    """With minicloud active for azure and AZURE_ENDPOINT_URL unset, ARM clients raise MinicloudActivationError."""
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:5000")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "azure")
    with (
        patch("sdcm.utils.azure_utils.KeyStore") as keystore,
        pytest.raises(MinicloudActivationError, match="AZURE_ENDPOINT_URL"),
    ):
        _ = AzureService().compute
    keystore.assert_not_called()


def test_real_cloud_service_ignores_minicloud(fresh_azure_service, monkeypatch):
    """Runner management from a redirected process needs real Azure: a separate, cached instance
    that neither the guard nor the endpoint redirect applies to.
    """
    monkeypatch.setenv("SCT_MINICLOUD_ENDPOINT_URL", "http://localhost:5000")
    monkeypatch.setenv("SCT_CLUSTER_BACKEND", "azure")
    real = AzureService.real_cloud()
    assert real is AzureService.real_cloud()
    assert real is not AzureService()
    assert real.minicloud_endpoint is None  # the singleton would raise MinicloudActivationError here
    monkeypatch.setenv("AZURE_ENDPOINT_URL", "https://localhost:5443")
    assert AzureService.real_cloud()._arm_client_kwargs() == {}
    assert AzureService().minicloud_endpoint == "https://localhost:5443"
