"""Activating a run against minicloud: reachability probe, env wiring, param validation."""

import logging
import os
from pathlib import Path
from urllib.parse import urlparse

import requests

from sdcm.utils.minicloud.config import MINICLOUD_HEALTH_ACTION, MinicloudError
from sdcm.utils.minicloud.endpoint import (
    AZURE_BACKENDS,
    MINICLOUD_PORT,
    get_minicloud_endpoint,
    get_minicloud_tls_endpoint,
)
from sdcm.utils.session import create_retry_session

LOGGER = logging.getLogger(__name__)

MINICLOUD_IO_PROPERTIES = "configurations/minicloud/scylla.d/io_properties.yaml"


def check_minicloud_reachability(endpoint: str | None = None, timeout: int = 5) -> bool:
    """Check if minicloud is reachable at the given endpoint.

    Uses DescribeVpcs as the probe: it is implemented by minicloud, served locally
    (no passthrough to real AWS), and cheap. Do not use DescribeRegions — minicloud
    rejects it as an unimplemented action and logs a warning on every probe.

    Returns True if minicloud responds, raises RuntimeError with actionable message if not.
    """
    endpoint = endpoint or get_minicloud_endpoint()
    try:
        # retries=0: this is a liveness probe — failure IS the signal, and callers
        # (_wait_for_health, ensure_minicloud_ready) already poll in their own loops.
        response = create_retry_session(retries=0).post(
            endpoint,
            data={"Action": MINICLOUD_HEALTH_ACTION, "Version": "2016-11-15"},
            timeout=timeout,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"minicloud at {endpoint} answered the {MINICLOUD_HEALTH_ACTION} health probe with "
                f"HTTP {response.status_code} instead of 200: {response.text[:500]}"
            )
        return True
    except requests.ConnectionError as exc:
        raise RuntimeError(
            f"minicloud is not reachable at {endpoint}. "
            f"Ensure minicloud is running: minicloud --port {MINICLOUD_PORT}\n"
            f"Connection error: {exc}"
        ) from exc
    except requests.Timeout as exc:
        raise RuntimeError(
            f"minicloud at {endpoint} timed out after {timeout}s. Is it overloaded or starting up?"
        ) from exc
    except requests.RequestException as exc:
        # Everything else the probe can raise (InvalidURL from a malformed
        # minicloud_endpoint_url, TooManyRedirects, ...) must still come out as
        # RuntimeError: callers retry on that alone, and an escaping RequestException
        # would bypass the retry loop and abort the run.
        raise RuntimeError(f"minicloud probe against {endpoint} failed: {exc}") from exc


def set_minicloud_endpoint_env(endpoint: str, backend: str, ca_bundle: str | None = None) -> None:
    """Point the cloud SDKs at the minicloud endpoint for this process.

    Overwrites (never setdefault): a stale AWS_ENDPOINT_URL from an earlier container on
    a different port must not survive, and on GCE backends GCE_ENDPOINT_URL has to be set
    here too — env changes made by an earlier ``start-minicloud`` process never propagate
    to the next hydra invocation. Azure backends get the TLS endpoint, plus the CA bundle
    (when given) so the Azure SDK trusts minicloud certificate.
    """
    if backend in AZURE_BACKENDS and urlparse(get_minicloud_tls_endpoint(endpoint)).hostname != "localhost":
        raise MinicloudError(
            f"the azure backend needs a localhost minicloud endpoint, got {endpoint}: "
            "minicloud's TLS certificate is issued for localhost only"
        )
    os.environ["AWS_ENDPOINT_URL"] = endpoint
    os.environ["SCT_MINICLOUD_ENDPOINT_URL"] = endpoint
    if backend in ("gce", "gce-siren"):
        os.environ["GCE_ENDPOINT_URL"] = endpoint
    if backend in AZURE_BACKENDS:
        os.environ["AZURE_ENDPOINT_URL"] = get_minicloud_tls_endpoint(endpoint)
        if ca_bundle:
            os.environ["REQUESTS_CA_BUNDLE"] = ca_bundle


def set_minicloud_exhausted_capacity(scopes: list[str], endpoint: str | None = None) -> None:
    """Tell minicloud which AWS scopes have no capacity; ``[]`` restores them all.

    A scope is ``[spot:|on-demand:]<region or zone>``. Callable mid-test too, to change
    capacity between steps. The reply must echo the list back: on an image without the
    endpoint an unsigned PUT of that path reaches S3 instead, which can answer 200.
    """
    url = f"{(endpoint or get_minicloud_endpoint()).rstrip('/')}/minicloud/capacity"
    response = create_retry_session(retries=0).put(url, json=scopes, timeout=10)
    try:
        echoed = response.json()
    except ValueError:
        echoed = None
    if response.status_code != 200 or echoed != scopes:
        raise MinicloudError(
            f"minicloud did not set the exhausted capacity {scopes} (HTTP {response.status_code}: "
            f"{response.text[:300]}). The image needs /minicloud/capacity (scylladb/minicloud#456)"
        )


def apply_minicloud_exhausted_capacity(scopes: list[str], endpoint: str) -> None:
    """Set the configured scopes, or clear the ones a reused emulator kept from an earlier run.

    minicloud holds the list in memory, so a kept-alive emulator carries it into the next run.
    Clearing needs a GET first: an image without the endpoint answers it from S3 (not a JSON
    list), and a blind ``PUT []`` there would fail the echo check.
    """
    if scopes:
        LOGGER.info("Marking minicloud capacity as exhausted in: %s", scopes)
        set_minicloud_exhausted_capacity(scopes, endpoint)
        return
    try:
        current = create_retry_session(retries=0).get(f"{endpoint.rstrip('/')}/minicloud/capacity", timeout=10).json()
    except requests.RequestException, ValueError:
        return
    if isinstance(current, list) and current:
        LOGGER.warning("Clearing exhausted capacity %s left on the reused minicloud by an earlier run", current)
        set_minicloud_exhausted_capacity([], endpoint)


def validate_minicloud_params(params) -> None:
    """Fail fast when a minicloud run is missing the configurations/minicloud.yaml overlay.

    The overlay is the single delivery mechanism for the params a minicloud run requires
    (public-IP SSH, iotune and, outside the aws, gce and azure backends, KMS are all
    unsupported by the emulator). Env exports cannot substitute for it — SCTConfiguration is
    built before the manager starts — so a config list without the overlay would otherwise fail
    far from the cause: SSH to unreachable public IPs, or KMS calls against an endpoint that
    serves no KMS API, or Scylla refusing to start without IO properties. On the aws, gce and
    azure backends minicloud serves KMS, so a run may turn it on. instance_provision is not
    checked: minicloud fulfils spot requests with ordinary VMs that are never reclaimed, so any
    value works. ip_ssh_connections defaults to private and KMS is allowed on aws, gce and azure,
    so on those backends the IO properties file is what shows that the overlay is missing.
    """
    problems = []
    # a host overlay may list its own io_properties.yaml instead of the shared one
    if not any(Path(path).name == "io_properties.yaml" for path in params.get("scylla_d_overrides_files") or []):
        problems.append(
            f"scylla_d_overrides_files has no io_properties.yaml such as {MINICLOUD_IO_PROPERTIES} "
            "(no iotune, so Scylla won't start)"
        )
    if params.get("ip_ssh_connections") != "private":
        problems.append(f"ip_ssh_connections={params.get('ip_ssh_connections')!r} (need 'private')")
    if not params.get("enterprise_disable_kms") and params.get("cluster_backend") not in ("aws", "gce", "azure"):
        problems.append(
            "enterprise_disable_kms is off (minicloud emulates KMS for the aws, gce and azure backends only)"
        )
    if params.get("force_run_iotune"):
        problems.append("force_run_iotune is on (iotune is pointless against emulated storage)")
    if problems:
        raise MinicloudError(
            "minicloud is active but the run is missing its parameter overlay: "
            + "; ".join(problems)
            + ". Add configurations/minicloud.yaml after the test-case yaml in the config list."
        )
