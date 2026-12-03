import datetime
import json
import logging
import os
import re
import tempfile
from pathlib import Path
import threading
from typing import Optional
from uuid import UUID

from argus.client.sct.client import ArgusSCTClient
from argus.client.base import ArgusClientError

from sdcm.keystore import KeyStore

LOGGER = logging.getLogger(__name__)

TEST_ERROR_PATTERNS = (
    re.compile(r"SpotTerminationEvent", re.IGNORECASE),
    re.compile(r"ZonalAllocationFailed", re.IGNORECASE),
    re.compile(r"source=[\w]+.SetUp\(\).+exception=403 FORBIDDEN QUOTA_EXCEEDED", re.IGNORECASE | re.DOTALL),
    re.compile(r"source=[\w]+.SetUp\(\).+InsufficientInstanceCapacity", re.IGNORECASE | re.DOTALL),
)


def is_test_error(events: dict[str, list[str]]) -> bool:
    """
    Test whether or not the result of the test can be considered as a TEST_ERROR
    status for Argus. TEST_ERROR status is used for times when the SCT failure is caused by
    either infrastructure or problems within SCT itself.

    """
    return any(
        pattern.search(event)
        for event in [*events.get("CRITICAL"), *events.get("ERROR")]
        for pattern in TEST_ERROR_PATTERNS
    )


class Argus:
    INSTANCE: Optional[ArgusSCTClient] = None
    INIT_DONE = threading.Event()

    def __init__(self, client: ArgusSCTClient):
        self._client = client

    @classmethod
    def init_global(cls, client: ArgusSCTClient):
        if cls.INIT_DONE.is_set():
            return
        cls.INSTANCE = cls(client)
        cls.INIT_DONE.set()

    @classmethod
    def get(cls, init_default=False) -> "Argus":
        if init_default and not cls.INIT_DONE.is_set():
            cls.init_global(
                get_argus_client(
                    run_id=os.environ.get("SCT_TEST_ID"), init_global=False, use_tunnel=get_argus_use_tunnel_from_env()
                )
            )
        return cls.INSTANCE

    @property
    def client(self) -> ArgusSCTClient:
        return self._client


class ArgusError(Exception):
    def __init__(self, message: str, *args: list) -> None:
        self._message = message
        super().__init__(*args)

    @property
    def message(self):
        return self._message


def get_argus_use_tunnel_from_env() -> bool:
    val = os.environ.get("SCT_ARGUS_USE_SSH_TUNNEL", "false")
    return val.lower() in ("true", "yes", "y", "1")


def is_uuid(uuid) -> bool:
    if isinstance(uuid, UUID):
        return True

    try:
        UUID(uuid)
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def get_argus_client(
    run_id: UUID | str, use_tunnel: bool, init_global=True, log_dir: str | None = None
) -> ArgusSCTClient:
    if not is_uuid(run_id):
        raise ArgusError("Malformed UUID provided")

    creds = KeyStore().get_argus_rest_credentials_per_provider()
    # 0.16.0 always creates a request replay log, so a log_dir is required; default it
    # to a temp dir since SCT does not rely on the replay log on this branch.
    argus_client = ArgusSCTClient(
        run_id=run_id,
        auth_token=creds["token"],
        base_url=creds["baseUrl"],
        extra_headers=creds.get("extra_headers"),
        use_tunnel=use_tunnel,
        log_dir=log_dir or tempfile.gettempdir(),
    )

    if init_global:
        Argus.init_global(argus_client)

    return argus_client


def terminate_resource_in_argus(client: ArgusSCTClient, resource_name: str):
    try:
        client.terminate_resource(name=resource_name, reason="clean-resources: Graceful Termination")
    except ArgusClientError as exc:
        if len(exc.args) >= 3 and exc.args[2] == 404:
            LOGGER.warning("%s doesn't exist in Argus", resource_name)
        else:
            LOGGER.error("Failure to communicate resource deletion to Argus", exc_info=True)


def report_scylla_yaml_to_argus(tester):
    if not tester:
        LOGGER.warning("Unable to report scylla yaml - no tester object provided.")
        return
    if not tester.db_cluster:
        LOGGER.warning("Unable to report scylla yaml - cluster isn't set up.")
        return
    node = next(iter(tester.db_cluster.nodes), None)
    if not node:
        LOGGER.warning("Unable to report scylla yaml - no nodes available.")
        return
    if not node.remoter:
        LOGGER.warning("Unable to report scylla yaml - remoter is not available.")
        return
    with node.remote_scylla_yaml() as scylla_yml:
        content = json.dumps(scylla_yml.dict())
        client = node.test_config.argus_client()
        try:
            client.sct_submit_config(name="scylla_yaml", content=content)
        except ArgusClientError:
            LOGGER.warning("Backend exception reporting scylla.yaml to Argus.", exc_info=True)
        except Exception:  # noqa: BLE001
            LOGGER.warning("General error reporting scylla yaml.", exc_info=True)


def report_stress_command(client: ArgusSCTClient, stress_cmd: str, loader_name: str, log_path: str):
    try:
        client.add_stress_command(
            command=stress_cmd,
            ts=datetime.datetime.now(datetime.UTC).timestamp(),
            log_name=Path(log_path).name,
            loader_name=loader_name,
        )
    except ArgusClientError:
        LOGGER.warning("Backend exception reporting a stress command to Argus", exc_info=True)
    except Exception:  # noqa: BLE001
        LOGGER.warning("Unable to report stress command.", exc_info=True)
