"""MinicloudManager: container or native-process lifecycle, forensics and region preparation."""

import atexit
import collections
import json
import logging
import os
import shutil
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path
from typing import NamedTuple

from sdcm.node_exporter_setup import NODE_EXPORTER_DEFAULT_PORT, NODE_EXPORTER_VERSION
from sdcm.sct_events import Severity
from sdcm.sct_events.system import TestFrameworkEvent
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.minicloud.activation import (
    apply_minicloud_exhausted_capacity,
    check_minicloud_reachability,
    set_minicloud_endpoint_env,
    validate_minicloud_params,
)
from sdcm.utils.minicloud.azure import setup_azure_credentials, wait_for_tls
from sdcm.utils.minicloud.config import (
    AUTO_SIZE_PARAMS,
    MINICLOUD_BINARY,
    MINICLOUD_HEALTH_INTERVAL,
    MINICLOUD_HEALTH_TIMEOUT,
    MINICLOUD_TUND_SOCKET,
    MinicloudConfig,
    MinicloudError,
    is_auto,
)
from sdcm.utils.minicloud.endpoint import AZURE_BACKENDS, SCT_ENDPOINT_ENV_VARS
from sdcm.utils.minicloud.gcp import prepare_gce_network, setup_gcp_credentials
from sdcm.utils.minicloud.log_collection import _decode_exit, collect_native_minicloud_log, redact_docker_inspect
from sdcm.utils.minicloud.networking import setup_host_networking
from sdcm.utils.minicloud.preflight import (
    check_aws_credentials,
    check_host_memory,
    check_scylla_memory_budget,
    parse_memory_gib,
    sum_node_counts,
)
from sdcm.utils.minicloud.sizing import resolve_auto_sizing

LOGGER = logging.getLogger(__name__)
DOCKER_LOGS_TIMEOUT = 20
# serves the host metrics where the run Prometheus scrapes the SCT runner (`dc=sct-runner`)
HOST_NODE_EXPORTER_CONTAINER = "minicloud-node-exporter"
HOST_NODE_EXPORTER_TIMEOUT = 120  # an uncached image is pulled first


def start_host_node_exporter() -> None:
    """Serve the metrics of the minicloud host on port 9100, unless something already serves them there.

    An sct-runner has node_exporter in its image. A lab agent has none, so run it as a container.
    """
    try:
        socket.create_connection(("localhost", NODE_EXPORTER_DEFAULT_PORT), timeout=2).close()
        LOGGER.info("port %s already serves the host metrics", NODE_EXPORTER_DEFAULT_PORT)
        return
    except OSError:
        pass
    stop_host_node_exporter()
    cmd = [
        "docker",
        "run",
        "-d",
        "--name",
        HOST_NODE_EXPORTER_CONTAINER,
        "--net=host",
        "--pid=host",
        "-v",
        "/:/host:ro,rslave",
        f"prom/node-exporter:v{NODE_EXPORTER_VERSION}",
        "--path.rootfs=/host",
    ]  # fmt: skip
    # the metrics help the investigation, the run does not need them: a failed or stalled
    # start (an uncached image on a slow pull) only costs the host metrics
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=HOST_NODE_EXPORTER_TIMEOUT)
    except subprocess.TimeoutExpired:
        LOGGER.warning("the host node_exporter did not start in %ss, no host metrics", HOST_NODE_EXPORTER_TIMEOUT)
        return
    if result.returncode:
        LOGGER.warning("cannot start the host node_exporter: %s", result.stderr.strip())


def stop_host_node_exporter() -> None:
    try:
        subprocess.run(
            ["docker", "rm", "-f", HOST_NODE_EXPORTER_CONTAINER],
            capture_output=True,
            check=False,
            timeout=HOST_NODE_EXPORTER_TIMEOUT,
        )
    except subprocess.TimeoutExpired:
        LOGGER.warning(
            "cannot remove the %s container in %ss", HOST_NODE_EXPORTER_CONTAINER, HOST_NODE_EXPORTER_TIMEOUT
        )


class MinicloudManager:
    """Manages the minicloud Docker container lifecycle for SCT tests.

    Usage:
        with MinicloudManager() as mc:
            # minicloud container is running, AWS_ENDPOINT_URL is set
            # run your test...
            pass
        # minicloud container is stopped
    """

    def __init__(self, config: MinicloudConfig | None = None):
        self.config = config or MinicloudConfig.from_env()
        self.port = self.config.port
        self._container_log_process: subprocess.Popen | None = None
        self._container_log_file = None
        self._stopped = False
        self._owner_pid = os.getpid()
        self.keep_alive = False
        # Container ID of the container we started/adopted. Everything that inspects or
        # removes the container goes through this rather than the name: a concurrent
        # `docker run --name minicloud` recycles the name, and acting on the name would
        # then hit somebody else's container.
        self._container_id: str | None = None
        self._stopping = False
        self._state_snapshotted = False
        self._death_watcher: threading.Thread | None = None
        # minicloud CA bundle, and the old REQUESTS_CA_BUNDLE that stop() restores
        self._ca_bundle: str | None = None
        self._previous_requests_ca_bundle: str | None = None

    def preflight_check(self, skip_aws_creds: bool = False, params=None, enforce_overlay: bool = True) -> None:
        """Verify prerequisites before starting minicloud container.

        Pass ``params`` (an SCTConfiguration) wherever one exists: it is the only thing that
        knows the test's node counts after the yaml+env merge, and without them the memory
        check below cannot run - the failure then arrives mid-test as a cgroup OOM kill
        (container exit 137) and a wall of SSH timeouts, far from the cause.

        ``enforce_overlay=False`` downgrades the configurations/minicloud.yaml overlay
        check to a warning — for the container-management CLI paths where the caller gave
        no --config at all (a bare `hydra start-minicloud -b aws` builds default params
        that legitimately fail the overlay check but runs no test with them).
        """
        if self.config.native:
            self._check_native_host()
        else:
            if not Path("/dev/kvm").exists():
                raise MinicloudError(
                    "/dev/kvm is not available. Ensure KVM is enabled on this host and the current "
                    "user is in the 'kvm' group: sudo usermod -aG kvm $USER"
                )
            if not shutil.which("docker"):
                raise MinicloudError(
                    "docker is not available on PATH. Install Docker to run minicloud in container mode."
                )
        if params is not None:
            self._check_host_memory(params)
            self._check_scylla_memory_budget(params)
            if enforce_overlay:
                validate_minicloud_params(params)
            else:
                try:
                    validate_minicloud_params(params)
                except MinicloudError as exc:
                    LOGGER.warning("%s", exc)
        if not skip_aws_creds:
            self._check_aws_credentials()

    def _check_native_host(self) -> None:
        """Verify the macOS host can run the native minicloud binary.

        A healthy endpoint is enough on its own: whoever started that minicloud already
        satisfied the rest.
        """
        if self.is_endpoint_healthy():
            return
        if not shutil.which(MINICLOUD_BINARY):
            raise MinicloudError(
                f"'{MINICLOUD_BINARY}' is not on PATH. Install it with "
                "'brew tap scylladb/minicloud https://github.com/scylladb/minicloud && brew install --HEAD minicloud', "
                f"or build it from scylladb/minicloud with 'cargo build --release' and put "
                f"target/release/{MINICLOUD_BINARY} on PATH."
            )
        tund_socket = self._tund_socket()
        if not Path(tund_socket).exists():
            raise MinicloudError(
                f"{tund_socket} does not exist, so minicloud cannot get its utun device. "
                "Install the helper one time. After a brew install: "
                'sudo MINICLOUD_VPC_ROUTES=10.160.0.0/11,172.31.0.0/16 "$(brew --prefix)/bin/minicloud-setup.sh" '
                '--tund "$(brew --prefix)/bin/minicloud-tund". From a minicloud checkout: '
                "sudo MINICLOUD_VPC_ROUTES=10.160.0.0/11,172.31.0.0/16 ./minicloud-setup.sh"
            )
        if self.config.lock_guest_memory:
            raise MinicloudError(
                "minicloud cannot lock guest memory on macOS. Layer configurations/minicloud/macos.yaml, "
                "or set minicloud_lock_guest_memory: false."
            )

    @staticmethod
    def _tund_socket() -> str:
        """Socket of the minicloud-tund helper. minicloud reads the same MINICLOUD_TUND_SOCKET variable."""
        return os.environ.get("MINICLOUD_TUND_SOCKET") or MINICLOUD_TUND_SOCKET

    # thin delegates to sdcm.utils.minicloud.preflight — kept as methods so existing
    # call sites and test patch targets on the class stay valid
    _sum_node_counts = staticmethod(sum_node_counts)
    _parse_memory_gib = staticmethod(parse_memory_gib)

    def _check_host_memory(self, params) -> None:
        try:
            check_host_memory(self.config, params)
        except MinicloudError as exc:
            if self.running_lightweight_cmd() is not None:
                how = (
                    f"the process in {self.config.pid_file}"
                    if self.config.native
                    else f"docker rm -f {self.config.container_name}"
                )
                exc.add_note(
                    f"A running minicloud set these sizes. To size 'auto' params from the host again, stop it ({how})."
                )
            raise

    def running_lightweight_cmd(self) -> list[str] | None:
        """Arguments of the running minicloud (`auto` sizes reuse them).

        Checks the container or process, not the health probe. A busy minicloud that misses
        a probe must still be reused, or start() restarts it and kills every guest.
        """
        if not self.config.native and self._inspect_container("{{json .State.Running}}") is not True:
            return None
        cmd = self._running_cmd()
        return [str(arg) for arg in cmd] if cmd else None

    @staticmethod
    def _check_scylla_memory_budget(params) -> None:
        check_scylla_memory_budget(params)

    @staticmethod
    def _check_aws_credentials() -> None:
        check_aws_credentials()

    def is_endpoint_healthy(self) -> bool:
        """Quick check if minicloud is already responding on the configured endpoint."""
        endpoint = f"http://localhost:{self.config.port}"
        try:
            check_minicloud_reachability(endpoint, timeout=2)
            return True
        except RuntimeError:
            return False

    @property
    def backend(self) -> str:
        """Effective backend — from SCT params when available, else the env var."""
        return self.config.backend or os.environ.get("SCT_CLUSTER_BACKEND", "")

    def _get_running_image(self) -> str:
        """Return the image name of the running minicloud container, or empty string."""
        result = subprocess.run(
            ["docker", "inspect", self.config.container_name, "--format", "{{.Config.Image}}"],
            capture_output=True,
            check=False,
        )
        if result.returncode == 0:
            return result.stdout.decode().strip()
        return ""

    def version_info(self) -> MinicloudVersion:
        """Return the version, commit SHA, commit date and image of the running minicloud.

        The values come from `minicloud --version --json` (minicloud 0.18.0 and later). An older
        minicloud ignores `--json` and prints only `minicloud X.Y.Z`. When the output has no known SHA, the
        SHA comes from the OCI revision label of the container image. A value that is not known is an
        empty string. A native minicloud has no image.
        """
        if self.config.native:
            cmd = [MINICLOUD_BINARY, "--version", "--json"]
        else:
            cmd = ["docker", "exec", self.config.container_name, MINICLOUD_BINARY, "--version", "--json"]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=30)
        except (OSError, subprocess.TimeoutExpired) as exc:
            LOGGER.warning("cannot read the minicloud version: %s", exc)
            return MinicloudVersion("", "", "", "")

        version = revision = date = ""
        if result.returncode == 0:
            output = result.stdout.strip()
            try:
                fields = json.loads(output)
            except json.JSONDecodeError:
                fields = None
            if isinstance(fields, dict):
                version, revision, date = (
                    known_value(fields.get(key)) for key in ("version", "commit_sha", "commit_date")
                )
            else:
                version = output.removeprefix(MINICLOUD_BINARY).strip()

        if self.config.native:
            return MinicloudVersion(version, revision, date, "")
        if not revision:
            label = self._inspect_container('{{json (index .Config.Labels "org.opencontainers.image.revision")}}')
            revision = known_value(label)

        return MinicloudVersion(version, revision, date, self._get_running_image())

    def _inspect_container(self, go_template: str):
        """Return a JSON-decoded `docker inspect` field, or None if unavailable."""
        result = subprocess.run(
            ["docker", "inspect", self.config.container_name, "--format", go_template],
            capture_output=True,
            check=False,
        )
        if result.returncode != 0:
            return None
        try:
            return json.loads(result.stdout.decode())
        except json.JSONDecodeError:
            return None

    def _resolve_container_id(self) -> str | None:
        """Look up the ID of the container currently holding the minicloud name."""
        container_id = self._inspect_container("{{json .Id}}")
        return container_id if isinstance(container_id, str) else None

    def _container_log_tail(self, lines: int = 30) -> str:
        """Return the container last log lines, or "" on any error so the caller error is kept."""
        if not self._container_id:
            return ""
        try:
            result = subprocess.run(
                ["docker", "logs", "--tail", str(lines), self._container_id],
                capture_output=True,
                text=True,
                timeout=DOCKER_LOGS_TIMEOUT,
                check=False,
            )
        except OSError, subprocess.SubprocessError:
            return ""
        if result.returncode != 0:
            return ""
        return (result.stdout + result.stderr).strip()

    def _native_log_tail(self, lines: int = 30) -> str:
        """Return the last lines of the native minicloud log, or "" on any error so the caller error is kept."""
        try:
            with open(self.config.native_log_file, errors="replace") as log_fh:
                return "".join(collections.deque(log_fh, maxlen=lines)).strip()
        except OSError:
            return ""

    def _snapshot_container_state(self, reason: str) -> dict | None:
        """Record the container's exit state while it can still be inspected.

        Must run before any `docker rm -f`: removal destroys the exit code, which is the
        only thing that distinguishes "minicloud crashed on its own" from "something
        outside killed it". Writes minicloud-inspect.json next to the streamed log and
        appends a banner to the log itself, so the evidence lands in the file that gets
        collected either way. Idempotent and never raises.
        """
        if self._state_snapshotted or not self._container_id:
            return None
        self._state_snapshotted = True

        result = subprocess.run(["docker", "inspect", self._container_id], capture_output=True, check=False)
        if result.returncode != 0:
            LOGGER.warning(
                "minicloud container %s was removed before it could be inspected (%s): %s",
                self._container_id[:12],
                reason,
                result.stderr.decode(errors="replace").strip(),
            )
            return None

        log_path = Path(self.config.log_file)
        try:
            (log_path.parent / "minicloud-inspect.json").write_bytes(redact_docker_inspect(result.stdout))
            state = json.loads(result.stdout)[0]["State"]
        except (OSError, json.JSONDecodeError, IndexError, KeyError) as exc:
            LOGGER.warning("Could not record minicloud container state (%s): %s", reason, exc)
            return None

        exited = state.get("Status") != "running"
        if exited:
            banner = (
                f"=== minicloud container {self._container_id[:12]} EXITED at {state.get('FinishedAt')} "
                f"[{reason}]: ExitCode={state.get('ExitCode')} ({_decode_exit(state.get('ExitCode'))}) "
                f"OOMKilled={state.get('OOMKilled')} Error={state.get('Error')!r} - every VM it hosted "
                f"is gone, so all further SSH to node IPs will time out ===\n"
            )
        else:
            banner = (
                f"=== minicloud container {self._container_id[:12]} still running at {reason}; "
                f"state recorded to minicloud-inspect.json ===\n"
            )
        try:
            with open(log_path, "a") as fh:
                fh.write(banner)
        except OSError as exc:
            LOGGER.warning("Could not append minicloud state banner to %s: %s", log_path, exc)
        (LOGGER.error if exited else LOGGER.info)(banner.strip())
        return state

    def _watch_container_death(self, log_process: subprocess.Popen) -> None:
        """Snapshot the container's state the moment it dies.

        `docker logs -f` returns exactly when the container exits, so waiting on the
        streamer we already spawn is a precise death signal that costs nothing - and the
        snapshot then happens while the exit code is still there to read.
        """
        log_process.wait()
        # keep_alive deliberately NOT in this condition: keep_alive controls teardown,
        # and CI (which always sets it) is exactly where an unexpected mid-test death
        # must still produce the snapshot and the root-cause event.
        if self._stopping or self._stopped:
            return  # we tore it down ourselves, nothing to report
        state = self._snapshot_container_state(reason="died while the test was still running")
        TestFrameworkEvent(
            source="MinicloudManager",
            message=(
                f"minicloud container died mid-test (ExitCode={(state or {}).get('ExitCode')}); "
                f"all VMs it hosted are gone - any SSH failure after this is a consequence, not the cause"
            ),
            severity=Severity.ERROR,
        ).publish_or_dump()

    def _running_cmd(self) -> list | None:
        """Arguments of the running minicloud: the container command, or the native process arguments."""
        if self.config.native:
            return self._native_process_args(pid) if (pid := self._native_pid()) else None
        return self._inspect_container("{{json .Config.Cmd}}")

    def _running_env(self) -> list | None:
        """Environment of the running minicloud as NAME=value entries.

        For the native process, ``ps -E`` puts the environment after the arguments, so the
        argument list holds both. The gap checks only look for a NAME= prefix.
        """
        if self.config.native:
            return self._running_cmd()
        return self._inspect_container("{{json .Config.Env}}")

    def _container_gce_gaps(self) -> list[str]:
        """Return the reasons a running container cannot serve the gce backend.

        Both of these are start-time only — neither can be added to a live container:

        * GOOGLE_APPLICATION_CREDENTIALS — without it minicloud's gcp_auth falls back to
          the GCE metadata service, absent in the container, and every GCP call fails with
          'no available authentication method found'.
        * --gcs-bucket — without it image downloads fail with
          '500 Internal error: --gcs-bucket is required for GCP image downloads'.

        A container missing either still answers EC2 health probes, so liveness alone is
        not enough to decide the container is reusable.
        """
        gaps = []
        env = self._running_env()
        if not any(str(entry).startswith("GOOGLE_APPLICATION_CREDENTIALS=") for entry in env or []):
            gaps.append("no GOOGLE_APPLICATION_CREDENTIALS")
        cmd = self._running_cmd()
        if "--gcs-bucket" not in [str(arg) for arg in cmd or []]:
            gaps.append("no --gcs-bucket")
        return gaps

    def _container_azure_gaps(self) -> list[str]:
        """Return the reasons a running container cannot serve the azure backend.

        AZURE_CLIENT_ID and --azure-subscription are set only at docker run, and minicloud needs
        both to download guest images from real Azure. A container without them still passes
        health probes.
        """
        gaps = []
        env = self._running_env()
        if not any(str(entry).startswith("AZURE_CLIENT_ID=") for entry in env or []):
            gaps.append("no AZURE_CLIENT_ID")
        cmd = self._running_cmd()
        if "--azure-subscription" not in [str(arg) for arg in cmd or []]:
            gaps.append("no --azure-subscription")
        return gaps

    def _container_sizing_gaps(self) -> list[str]:
        """Return the ways a running container's sizing differs from what this run asked for.

        Every sizing knob is start-time only — the guest sizing is a minicloud CLI argument and
        the docker caps are cgroup limits fixed at ``docker run`` — so reuse silently keeps the
        previous run's sizing: a rerun with a new ``SCT_MINICLOUD_LIGHTWEIGHT_MEMORY`` (or a new
        loader or monitor size) would get the old guests, and a changed
        ``minicloud_container_memory`` would leave the host-memory gate measuring against a cap
        nothing enforces.

        A container that cannot be inspected yields no gaps: absence of evidence is not a reason
        to throw away a working emulator (and every VM it hosts) mid-workflow.
        """
        cmd = self._running_cmd()
        if cmd is None:
            return []
        cmd = [str(arg) for arg in cmd]
        gaps = []

        def running_arg(flag: str) -> str:
            index = cmd.index(flag) + 1 if flag in cmd else 0
            return cmd[index] if 0 < index < len(cmd) else ""

        if self.config.lightweight != ("--lightweight" in cmd):
            gaps.append(f"lightweight mode is {'--lightweight' in cmd}, this run wants {self.config.lightweight}")
        elif self.config.lightweight:
            wanted_memory, wanted_vcpus = self.config.lightweight_flag_values()
            for flag, wanted in (("--lightweight-memory", wanted_memory), ("--lightweight-vcpus", wanted_vcpus)):
                if (running := running_arg(flag)) != wanted:
                    gaps.append(f"{flag} is {running or 'unset'}, this run wants {wanted}")

        # The memlock ulimit, IPC_LOCK and --memory-swap all come and go with this flag, so
        # comparing it alone tells whether the container was started for the other locking mode.
        if self.config.lock_guest_memory != ("--lock-guest-memory" in cmd):
            gaps.append(
                f"--lock-guest-memory is {'--lock-guest-memory' in cmd}, this run wants {self.config.lock_guest_memory}"
            )

        # --intercept-s3 is fixed at container start, so a container started without it needs a restart
        if "--intercept-s3" not in cmd:
            gaps.append("no --intercept-s3")

        # A native process has no docker caps.
        if self.config.native:
            return gaps

        # docker's own caps, read back from HostConfig: an unset cap means no flag, which docker
        # reports as 0 - so the same "0" stands for both sides of "no limit".
        memory_gib = self._container_memory_gib()
        caps = [
            ("Memory", memory_gib, "--memory", 1024**3),
            ("NanoCpus", float(self.config.container_cpus or 0), "--cpus", 10**9),
        ]
        if self.config.lock_guest_memory:
            caps.append(("MemorySwap", memory_gib, "--memory-swap", 1024**3))
        for field, wanted, flag, divisor in caps:
            raw = self._inspect_container(f"{{{{json .HostConfig.{field}}}}}")
            if not isinstance(raw, (int, float)):
                continue
            # format both through :g so the GiB->flag rounding docker was given is the same
            # rounding this comparison sees, and an unchanged config never looks like a change
            if f"{raw / divisor:g}" != f"{wanted:g}":
                gaps.append(f"{flag} is {raw / divisor:g}, this run wants {wanted:g}")
        return gaps

    def _reuse_gaps_reason(self, kind: str) -> str:
        """Why a running minicloud cannot serve this run, or an empty string when it can.

        The container and the native process share these checks. ``kind`` names the running
        minicloud in the reason.
        """
        if self.backend in ("gce", "gce-siren") and (gaps := self._container_gce_gaps()):
            return f"running {kind} is not usable for the '{self.backend}' backend: {', '.join(gaps)}"
        if self.backend in AZURE_BACKENDS and (gaps := self._container_azure_gaps()):
            return f"running {kind} is not usable for the '{self.backend}' backend: {', '.join(gaps)}"
        if sizing_gaps := self._container_sizing_gaps():
            return f"running {kind} was started with different sizing: {', '.join(sizing_gaps)}"
        return ""

    def _container_memory_gib(self) -> float:
        """The container's --memory in GiB, 0 for no flag.

        The configured cap if there is one. Without a cap, guest-memory locking still needs a
        --memory value, because docker only accepts --memory-swap together with --memory: the
        host's MemTotal stands in, limiting nothing the host would not. 0 when not locking, or
        when there is no /proc/meminfo - a non-Linux box cannot run the container.
        """
        if self.config.container_memory:
            return parse_memory_gib(self.config.container_memory, "minicloud_container_memory")
        if not self.config.lock_guest_memory:
            return 0.0
        meminfo = Path("/proc/meminfo")
        if not meminfo.exists():
            return 0.0
        for line in meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) / 1024**2
        return 0.0

    def _force_stop_container(self) -> None:
        if self.config.native:
            self._stop_native_process()
            return
        # Target the ID we started when we know it, so we can never remove a different
        # container that has meanwhile taken over the 'minicloud' name.
        target = self._container_id or self.config.container_name
        subprocess.run(["docker", "rm", "-f", target], capture_output=True, check=False)
        subprocess.run(["docker", "network", "disconnect", "-f", "host", target], capture_output=True, check=False)

    def _setup_gcp_credentials(self) -> None:
        setup_gcp_credentials(self.config, self.backend)

    def _setup_azure_credentials(self) -> None:
        setup_azure_credentials(self.config, self.backend)

    def _wait_for_azure_tls(self) -> None:
        """Wait for minicloud's Azure API over TLS and keep the CA bundle that verified it."""
        if self.backend not in AZURE_BACKENDS:
            return
        self._ca_bundle = wait_for_tls(self.config)

    def prepare_gce_network(self) -> None:
        prepare_gce_network(self.config)

    def _setup_host_networking(self) -> None:
        setup_host_networking(self.config)

    def start(self) -> None:
        """Start minicloud Docker container and wait for it to become healthy.

        If minicloud is already running with the expected image and the credentials the
        current backend needs, reuse it. Otherwise stop it and start fresh — a container
        that merely answers health probes may still be unusable for this backend.
        """
        if self.config.unresolved_auto:
            raise MinicloudError(
                "the minicloud sizes are still 'auto': resolve_minicloud_sizing() has to run before start()"
            )
        self._setup_gcp_credentials()
        if self.config.native:
            self._start_native()
            return
        self._setup_host_networking()
        start_host_node_exporter()
        try:
            self._start_container()
        except BaseException:
            # atexit is not registered and a failed `with` entry skips __exit__: nothing else removes it
            stop_host_node_exporter()
            raise

    def _start_container(self) -> None:
        if self.is_endpoint_healthy():
            running_image = self._get_running_image()
            expected_image = self.config.docker_image
            if running_image and running_image != expected_image:
                restart_reason = f"running image '{running_image}' != expected '{expected_image}'"
            else:
                restart_reason = self._reuse_gaps_reason("container")
            if restart_reason:
                LOGGER.info("minicloud restarting — %s", restart_reason)
                self._force_stop_container()
            else:
                endpoint = f"http://localhost:{self.config.port}"
                LOGGER.info("minicloud already running at %s (image: %s), reusing", endpoint, running_image)
                self._container_id = self._resolve_container_id()
                self._wait_for_azure_tls()
                self.set_env_overrides()
                self._start_log_streaming()
                return

        container_name = self.config.container_name
        image = self.config.docker_image

        self._force_stop_container()
        self._setup_azure_credentials()

        docker_cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            container_name,
            "--device",
            "/dev/kvm",
            "--device",
            "/dev/net/tun",
            "--network",
            "host",
            "--cap-add",
            "NET_ADMIN",
            "-v",
            f"{self.config.state_dir}:/root/.cache/minicloud",
        ]

        # Guest RAM swapped out on the host freezes every guest at once, and Scylla reads that as
        # a cluster-wide network outage. minicloud_lock_guest_memory picks one of two answers:
        # on - minicloud locks and preallocates guest RAM (--lock-guest-memory, below), which
        #      needs mlockall() in the container: an unlimited memlock rlimit and IPC_LOCK, neither
        #      a docker default. The container also gets no swap (--memory-swap == --memory).
        # off - none of that here; the guests drop Scylla's own --lock-memory instead, so they
        #      only take the host RAM they touch (BaseScyllaCluster.node_setup).
        if self.config.lock_guest_memory:
            docker_cmd += ["--ulimit", "memlock=-1:-1", "--cap-add", "IPC_LOCK"]

        # Optional docker limits. Unset means no cap, so the container stays bounded only by the
        # host - what every run did before these were configurable. A cap is what stops a
        # runaway emulator from taking the whole dev box (or CI agent) down with it.
        if memory_gib := self._container_memory_gib():
            # docker --memory speaks b/k/m/g, not the GiB form the rest of the minicloud config
            # uses, so convert rather than make the user remember two unit styles.
            docker_cmd += ["--memory", f"{memory_gib:g}g"]
            if self.config.lock_guest_memory:
                docker_cmd += ["--memory-swap", f"{memory_gib:g}g"]
        if self.config.container_cpus:
            docker_cmd += ["--cpus", str(self.config.container_cpus)]

        # Name-only --env: docker reads the values from this process's environment, so no
        # credential ever appears in argv (visible via ps/procfs) or in the logged command.
        if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
            docker_cmd += ["-e", "AWS_ACCESS_KEY_ID", "-e", "AWS_SECRET_ACCESS_KEY"]
            if os.environ.get("AWS_SESSION_TOKEN"):
                docker_cmd += ["-e", "AWS_SESSION_TOKEN"]
        else:
            aws_dir = Path.home() / ".aws"
            if aws_dir.is_dir():
                docker_cmd += ["-v", f"{aws_dir}:/root/.aws:ro"]

        docker_cmd += ["-e", f"AWS_REGION={self.config.region}"]

        gcs_key = os.environ.get("GCS_KEY_FILE") or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")
        if gcs_key and Path(gcs_key).is_file():
            docker_cmd += [
                "-v",
                f"{gcs_key}:/etc/minicloud/gcs-key.json:ro",
                "-e",
                "GOOGLE_APPLICATION_CREDENTIALS=/etc/minicloud/gcs-key.json",
                "-e",
                f"GOOGLE_CLOUD_PROJECT={self.config.gcp_project}",
            ]

        if self.backend in AZURE_BACKENDS:
            docker_cmd += ["--env-file", self.config.azure_env_file]

        docker_cmd.append(image)

        full_cmd = docker_cmd + self._minicloud_args()
        # safe to log: the command holds credential names and the --env-file path, not secret values
        LOGGER.info("Starting minicloud container: %s", " ".join(full_cmd))
        # `docker run -d` prints the container ID - keep it, it is what we inspect and
        # remove later, and it stays valid even if the name gets taken over.
        run_result = subprocess.run(full_cmd, capture_output=True, text=True, check=False)
        if run_result.returncode != 0:
            raise MinicloudError(
                f"docker run failed (exit {run_result.returncode}) for image {image}: {run_result.stderr.strip()}"
            )
        self._container_id = run_result.stdout.strip() or self._resolve_container_id()
        LOGGER.info("minicloud container id: %s", self._container_id)

        endpoint = f"http://localhost:{self.config.port}"
        try:
            self._wait_for_health(endpoint)
            self._wait_for_azure_tls()
        except Exception as exc:
            # atexit is not registered yet, so remove the container here to avoid leaking it
            self._snapshot_container_state(reason="failed to become healthy during start")
            if tail := self._container_log_tail():
                LOGGER.error("last lines of the minicloud container log:\n%s", tail)
                exc.add_note(f"last lines of the minicloud container log:\n{tail}")
            self._force_stop_container()
            raise
        self.set_env_overrides()
        self._start_log_streaming()

        atexit.register(self._atexit_stop)
        LOGGER.info("minicloud container is ready")

    def _minicloud_args(self) -> list[str]:
        """Minicloud's own arguments, the same for the container and the native binary."""
        minicloud_args = [
            "--port",
            str(self.config.port),
            "--aws-region",
            self.config.region,
            "--s3-passthrough-buckets",
            ",".join(self.config.s3_passthrough_buckets),
            # A cross-arch instance type (aarch64 on an x86-64 host) boots under TCG emulation,
            # many times slower - fail the launch fast instead of silently crawling.
            "--cross-arch=fail",
        ]
        if self.config.gcs_bucket:
            minicloud_args += ["--gcs-bucket", self.config.gcs_bucket]
        minicloud_args += ["--gcp-project", self.config.gcp_project]
        if self.backend in AZURE_BACKENDS:
            minicloud_args += [
                "--tls-port",
                str(self.config.tls_port),
                "--azure-subscription",
                self.config.azure_subscription_id,
                "--azure-scratch-resource-group",
                self.config.azure_scratch_resource_group,
            ]
        if self.config.lock_guest_memory:
            minicloud_args.append("--lock-guest-memory")
        # guest S3 names resolve to minicloud, so Manager backups reach the local store
        minicloud_args.append("--intercept-s3")
        if self.config.lightweight:
            lightweight_memory, lightweight_vcpus = self.config.lightweight_flag_values()
            minicloud_args += [
                "--lightweight",
                "--lightweight-memory",
                lightweight_memory,
                "--lightweight-vcpus",
                lightweight_vcpus,
            ]
        return minicloud_args

    def _start_native(self) -> None:
        """Start the native minicloud binary as a host process and wait for it to become healthy.

        The process runs in its own session, so it outlives this process when keep_alive is
        set. Its PID goes to the state dir, so the next hydra invocation finds the same process.

        A process that an earlier run left behind is reused only when its arguments and
        environment match this run, with the same checks as a reused container. A healthy
        endpoint without a known PID belongs to a minicloud that SCT did not start, for example
        the `brew services` one on port 5050. SCT cannot check or stop that process, so the
        start fails.
        """
        endpoint = f"http://localhost:{self.config.port}"
        if self.is_endpoint_healthy():
            if (pid := self._native_pid()) is None:
                raise MinicloudError(
                    f"a minicloud that SCT did not start serves {endpoint}, so SCT cannot check its "
                    f"arguments or stop it. Stop it, for example with 'brew services stop minicloud', "
                    f"and run again."
                )
            restart_reason = self._reuse_gaps_reason("process")
            if not restart_reason:
                LOGGER.info("minicloud already running at %s (pid %s), reusing", endpoint, pid)
                self._wait_for_azure_tls()
                self.set_env_overrides()
                self._start_log_streaming()
                return
            LOGGER.info("minicloud restarting — %s", restart_reason)

        self._stop_native_process()
        self._setup_azure_credentials()
        os.makedirs(self.config.state_dir, exist_ok=True)
        # minicloud builds its own AWS client from the environment. An SCT endpoint variable
        # points that client at minicloud itself, and then no AMI lookup reaches real AWS.
        env = {name: value for name, value in os.environ.items() if name not in SCT_ENDPOINT_ENV_VARS}
        if self.backend in AZURE_BACKENDS:
            # the same file the container reads with --env-file
            for line in Path(self.config.azure_env_file).read_text().splitlines():
                if "=" in line:
                    name, value = line.split("=", 1)
                    env[name] = value
        env["AWS_REGION"] = self.config.region
        gcs_key = os.environ.get("GCS_KEY_FILE") or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")
        if gcs_key and Path(gcs_key).is_file():
            env["GOOGLE_APPLICATION_CREDENTIALS"] = gcs_key
            env["GOOGLE_CLOUD_PROJECT"] = self.config.gcp_project
        cmd = [MINICLOUD_BINARY, *self._minicloud_args(), "--cache-dir", self.config.state_dir]
        LOGGER.info("Starting native minicloud: %s", " ".join(cmd))
        with open(self.config.native_log_file, "w") as log_fh:
            process = subprocess.Popen(
                cmd, stdin=subprocess.DEVNULL, stdout=log_fh, stderr=subprocess.STDOUT, env=env, start_new_session=True
            )
        Path(self.config.pid_file).write_text(str(process.pid))
        LOGGER.info("minicloud pid: %s, log: %s", process.pid, self.config.native_log_file)

        try:
            self._wait_for_health(endpoint)
            self._wait_for_azure_tls()
        except Exception as exc:
            self._stop_native_process()
            if tail := self._native_log_tail():
                LOGGER.error("last lines of %s:\n%s", self.config.native_log_file, tail)
                exc.add_note(f"last lines of {self.config.native_log_file}:\n{tail}")
            raise
        self.set_env_overrides()
        self._start_log_streaming()

        atexit.register(self._atexit_stop)
        LOGGER.info("native minicloud is ready")

    def _native_pid(self) -> int | None:
        """PID of the live minicloud process that the PID file names, else None.

        The PID file is in the state dir, so it survives a reboot or a crash. Its PID can then
        belong to an unrelated process, and stop() would signal that process. A PID counts only
        when the process runs the minicloud binary. A stale PID file is removed.
        """
        pid_file = Path(self.config.pid_file)
        try:
            pid = int(pid_file.read_text().strip())
        except OSError, ValueError:
            return None
        try:
            # When this process started minicloud, a dead minicloud stays a zombie until it is
            # reaped, and os.kill(pid, 0) succeeds on a zombie.
            if os.waitpid(pid, os.WNOHANG)[0] == pid:
                pid_file.unlink(missing_ok=True)
                return None
        except ChildProcessError:
            pass
        try:
            os.kill(pid, 0)
        except OSError:
            pid_file.unlink(missing_ok=True)
            return None
        if self._native_process_args(pid) is None:
            pid_file.unlink(missing_ok=True)
            return None
        return pid

    @staticmethod
    def _native_process_args(pid: int) -> list[str] | None:
        """Arguments and environment of ``pid`` when it runs the minicloud binary, else None.

        ``ps -E`` adds the environment of the process after its arguments. The result is never
        logged, because the environment holds the cloud credentials.
        """
        result = subprocess.run(
            ["ps", "-E", "-ww", "-o", "args=", "-p", str(pid)], capture_output=True, text=True, check=False
        )
        tokens = result.stdout.split()
        if result.returncode != 0 or not tokens or Path(tokens[0]).name != MINICLOUD_BINARY:
            return None
        return tokens

    def _stop_native_process(self) -> None:
        """Stop the native minicloud process with SIGTERM, then SIGKILL after 30 seconds."""
        if pid := self._native_pid():
            os.kill(pid, signal.SIGTERM)
            deadline = time.time() + 30
            while time.time() < deadline and self._native_pid():
                time.sleep(MINICLOUD_HEALTH_INTERVAL)
            if self._native_pid():
                os.kill(pid, signal.SIGKILL)
        Path(self.config.pid_file).unlink(missing_ok=True)

    def _watch_native_death(self) -> None:
        """Publish an ERROR event when the native minicloud process dies mid-test.

        _start_log_streaming() starts this watcher only for a known live PID, so the first
        missing PID means that the process died.
        """
        while not (self._stopping or self._stopped):
            if self._native_pid() is None:
                if self._stopping or self._stopped:
                    return
                TestFrameworkEvent(
                    source="MinicloudManager",
                    message=(
                        f"native minicloud process died mid-test (see {self.config.native_log_file}); "
                        f"all VMs it hosted are gone - any SSH failure after this is a consequence, not the cause"
                    ),
                    severity=Severity.ERROR,
                ).publish_or_dump()
                return
            time.sleep(5)

    def stop(self) -> None:
        """Stop and remove the minicloud Docker container, or stop the native process."""
        if self._stopped:
            return
        if self.keep_alive:
            if self.config.native:
                # `docker logs -f` ends with its container, but `tail -F` follows the native log
                # forever. Left running, it appends the log of every later minicloud to this file.
                self._stop_log_streaming()
            LOGGER.info("minicloud keep_alive is set, skipping stop")
            return
        container_name = self.config.container_name
        # Set before terminating the streamer: that terminate wakes the death watcher, and
        # this flag is how it tells our own teardown apart from an external kill.
        self._stopping = True
        self._stop_log_streaming()
        if self.config.native:
            LOGGER.info("Stopping native minicloud (pid %s)...", self._native_pid())
        else:
            LOGGER.info("Stopping minicloud container '%s'...", container_name)
        # Snapshot before removal - `docker rm -f` destroys the exit code for good.
        self._snapshot_container_state(reason="teardown")
        self._force_stop_container()
        if not self.config.native:
            stop_host_node_exporter()
        if self.config.native and self.config.log_file:
            # After the process exits, so the copy holds its shutdown output.
            collect_native_minicloud_log(os.path.dirname(self.config.log_file), self.config.native_log_file)
        os.environ.pop("AWS_ENDPOINT_URL", None)
        os.environ.pop("GCE_ENDPOINT_URL", None)
        os.environ.pop("AZURE_ENDPOINT_URL", None)
        os.environ.pop("SCT_MINICLOUD_ENDPOINT_URL", None)
        if self._ca_bundle:
            if self._previous_requests_ca_bundle is None:
                os.environ.pop("REQUESTS_CA_BUNDLE", None)
            else:
                os.environ["REQUESTS_CA_BUNDLE"] = self._previous_requests_ca_bundle
        self._stopped = True
        LOGGER.info("minicloud stopped")

    def _atexit_stop(self) -> None:
        """Atexit handler — only stops if we own the process and haven't stopped yet."""
        if os.getpid() != self._owner_pid:
            return
        if not self._stopped:
            self.stop()

    def _stop_log_streaming(self) -> None:
        if self._container_log_process:
            self._container_log_process.terminate()
            try:
                self._container_log_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self._container_log_process.kill()
            self._container_log_process = None
        self._close_log_file()

    def _close_log_file(self) -> None:
        if self._container_log_file:
            try:
                self._container_log_file.close()
            except OSError:
                LOGGER.debug("Closing minicloud log file failed", exc_info=True)
            self._container_log_file = None

    def _start_log_streaming(self) -> None:
        """Stream minicloud container logs to the configured log file.

        The file handle is owned by the manager (not a `with` block: the streamer child
        outlives this method) and is closed in stop() — and here first, so re-entry via a
        second start() never leaks the previous handle.
        """
        log_path = Path(self.config.log_file)
        os.makedirs(log_path.parent, exist_ok=True)
        self._close_log_file()
        self._container_log_file = open(log_path, "a")  # noqa: SIM115
        if self.config.native:
            follow_cmd = ["tail", "-n", "+1", "-F", self.config.native_log_file]
        else:
            follow_cmd = ["docker", "logs", "-f", self._container_id or self.config.container_name]
        self._container_log_process = subprocess.Popen(
            follow_cmd,
            stdout=self._container_log_file,
            stderr=self._container_log_file,
        )
        LOGGER.info("minicloud logs streaming to %s", log_path)
        if self.config.native:
            # `tail -F` never returns on its own, so the PID is the death signal here.
            if self._native_pid() is None:
                LOGGER.warning("native minicloud PID is not known, so no watcher reports its death")
                return
            self._death_watcher = threading.Thread(
                target=self._watch_native_death, name="minicloud-death-watcher", daemon=True
            )
            self._death_watcher.start()
            return
        # `docker logs -f` returns exactly when the container exits, so waiting on the
        # streamer we already spawn is a free, precise death signal.
        self._death_watcher = threading.Thread(
            target=self._watch_container_death,
            args=(self._container_log_process,),
            name="minicloud-death-watcher",
            daemon=True,
        )
        self._death_watcher.start()

    def prepare_regions(self) -> None:
        """Configure every region in the config via AwsRegion.configure().

        Must be called only after AWS_ENDPOINT_URL is set (i.e., after start()).
        SSM configuration failures are logged as warnings and do not abort.

        All regions are prepared, not just the one the test names: minicloud keeps EC2
        resources per region, so a region that was skipped has no VPC, subnets or
        security group and provisioning into it fails outright.
        """
        LOGGER.info("Preparing %d AWS region(s) for minicloud: %s", len(self.config.regions), self.config.regions)
        for region_name in self.config.regions:
            LOGGER.info("Preparing AWS region '%s' for minicloud...", region_name)
            region = AwsRegion(region_name=region_name)
            try:
                region.configure()
            except Exception as exc:  # noqa: BLE001
                exc_str = str(exc).lower()
                if "ssm" in exc_str or "systems manager" in exc_str:
                    LOGGER.warning("SSM configuration failed (expected on minicloud, ignoring): %s", exc)
                else:
                    raise
            LOGGER.info("Region '%s' prepared.", region_name)
        apply_minicloud_exhausted_capacity(self.config.exhausted_capacity, f"http://localhost:{self.config.port}")

    def set_env_overrides(self) -> None:
        """Point the cloud SDKs at this manager's endpoint.

        Endpoint variables only. Everything else a minicloud run needs
        (instance_provision, ip_ssh_connections, KMS off, iotune off)
        is delivered by the configurations/minicloud.yaml overlay: SCT_* param exports
        made here run after SCTConfiguration is already built, so they never reach
        params — validate_minicloud_params() enforces that the overlay was applied.

        Azure backends also get REQUESTS_CA_BUNDLE once the TLS wait has built the bundle;
        the value it replaces is recorded so that stop() can restore it.
        """
        if self._ca_bundle and os.environ.get("REQUESTS_CA_BUNDLE") != self._ca_bundle:
            self._previous_requests_ca_bundle = os.environ.get("REQUESTS_CA_BUNDLE")
        set_minicloud_endpoint_env(f"http://localhost:{self.config.port}", self.backend, ca_bundle=self._ca_bundle)
        LOGGER.info("minicloud endpoint env vars applied")

    def _wait_for_health(self, endpoint: str) -> None:
        """Wait for minicloud to respond to health checks."""
        deadline = time.time() + MINICLOUD_HEALTH_TIMEOUT
        last_error = None

        while time.time() < deadline:
            try:
                check_minicloud_reachability(endpoint, timeout=2)
                LOGGER.info("minicloud is healthy at %s", endpoint)
                return
            except RuntimeError as exc:
                last_error = exc
                time.sleep(MINICLOUD_HEALTH_INTERVAL)

        raise RuntimeError(
            f"minicloud did not become healthy within {MINICLOUD_HEALTH_TIMEOUT}s.\nLast error: {last_error}"
        )

    @property
    def is_running(self) -> bool:
        """Check if minicloud container or native process is running."""
        if self.config.native:
            return self._native_pid() is not None
        result = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", self.config.container_name],
            capture_output=True,
            text=True,
            check=False,
        )
        return result.returncode == 0 and "true" in result.stdout

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop()
        return False


def resolve_minicloud_sizing(params) -> bool:
    """Replace `auto` sizes in ``params`` with the running minicloud sizes, or else size them from the host.

    Call it before minicloud starts and before anything reads a size. Returns whether any size was `auto`.
    """
    if not any(is_auto(params.get(knob)) for knob in AUTO_SIZE_PARAMS):
        return False
    manager = MinicloudManager(MinicloudConfig.from_env(params=params))
    resolve_auto_sizing(params, manager.config, manager.running_lightweight_cmd())
    return True


class MinicloudVersion(NamedTuple):
    """The values that `MinicloudManager.version_info()` reads. A field that is not known is ""."""

    version: str
    revision: str
    date: str
    image: str


def known_value(value) -> str:
    """Return ``value``, or "" when minicloud reports it as `unknown` or when it is not a string."""
    return value if isinstance(value, str) and value != "unknown" else ""
