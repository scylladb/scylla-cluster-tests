"""ensure_minicloud_ready: adopt a healthy container or auto-start a fresh one."""

import logging
import time

from sdcm.utils.minicloud.activation import (
    apply_minicloud_exhausted_capacity,
    check_minicloud_reachability,
    set_minicloud_endpoint_env,
    validate_minicloud_params,
)
from sdcm.utils.minicloud.config import MinicloudConfig
from sdcm.utils.minicloud.endpoint import get_minicloud_endpoint
from sdcm.utils.minicloud.manager import MinicloudManager, resolve_minicloud_sizing
from sdcm.utils.minicloud.tls import ca_bundle_for

LOGGER = logging.getLogger(__name__)


def ensure_minicloud_ready(backend: str = "aws", params=None) -> None:
    """Ensure minicloud is running and the endpoint env vars are set.

    If minicloud is already running, validates reachability and sets env vars.
    If not running after retries, auto-starts it with keep_alive=True.

    Retries reachability with exponential backoff to handle transient
    unavailability (e.g., minicloud briefly overloaded or restarting).

    Never call this from evidence-collection or cleanup paths: the auto-start
    force-removes a dead container. Those paths must use
    ``check_minicloud_reachability`` and fail closed instead.
    """
    endpoint = get_minicloud_endpoint(params)
    if params is not None:
        resolve_minicloud_sizing(params)
    cfg = MinicloudConfig.from_env(params=params)
    if not cfg.backend:
        cfg.backend = backend

    max_retries = 4
    for attempt in range(max_retries):
        try:
            check_minicloud_reachability(endpoint, timeout=5)
            # rebuild the CA bundle here: the env of the process that started minicloud is not inherited
            set_minicloud_endpoint_env(endpoint, backend, ca_bundle=ca_bundle_for(cfg, backend))
            # Adopting a running container skips manager.preflight_check() below, and with it
            # the overlay validation. A standalone provision-resources against an already-healthy
            # emulator would then proceed with public-IP SSH or KMS still enabled, and fail
            # on the unsupported operation instead of here. Only the parameter check is repeated -
            # the host-level checks (KVM, docker, credentials, memory) were satisfied by whoever
            # started the container.
            if params is not None:
                validate_minicloud_params(params)
                # the container may hold another run's scopes; prepare_regions() is not run here
                if backend in ("aws", "aws-siren"):
                    apply_minicloud_exhausted_capacity(cfg.exhausted_capacity, endpoint)
            return
        except RuntimeError:
            if attempt < max_retries - 1:
                wait = 2**attempt
                LOGGER.warning(
                    "Minicloud not reachable at %s (attempt %d/%d), retrying in %ds...",
                    endpoint,
                    attempt + 1,
                    max_retries,
                    wait,
                )
                time.sleep(wait)

    LOGGER.info("Minicloud not reachable after %d attempts — auto-starting", max_retries)
    manager = MinicloudManager(cfg)
    manager.keep_alive = True
    # Full preflight: this path is also the FIRST start for standalone run-test /
    # provision-resources invocations, where nothing has validated credentials or host
    # memory yet. Skipping validation here deferred bad credentials into opaque
    # image-download/S3 failures mid-provisioning.
    manager.preflight_check(params=params)
    manager.start()
    if backend in ("aws", "aws-siren"):
        manager.prepare_regions()
    elif backend in ("gce", "gce-siren"):
        manager.prepare_gce_network()
