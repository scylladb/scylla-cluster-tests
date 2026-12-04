"""Activating a run against minicloud: reachability probe, env wiring, param validation."""

import os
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


def validate_minicloud_params(params) -> None:
    """Fail fast when a minicloud run is missing the configurations/minicloud.yaml overlay.

    The overlay is the single delivery mechanism for the params a minicloud run requires
    (spot instances, public-IP SSH, iotune and, outside the aws, gce and azure backends, KMS are all
    unsupported by the emulator). Env exports cannot substitute for it — SCTConfiguration is
    built before the manager starts — so a config list without the overlay would otherwise fail
    far from the cause: spot-provisioning errors, SSH to unreachable public IPs, or KMS calls
    against an endpoint that serves no KMS API. On the aws, gce and azure backends minicloud serves KMS,
    so a run may turn it on.
    """
    problems = []
    if params.get("instance_provision") != "on_demand":
        problems.append(f"instance_provision={params.get('instance_provision')!r} (need 'on_demand'; no spot market)")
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
