"""Host-side minicloud operations: the preflight of the host traps, `down` and `reclaim`.

Stdlib only and Python 3.9 compatible, on purpose. A Jenkins lab agent runs this module with its
own python3, outside hydra:

    python3 -m sdcm.utils.minicloud.host preflight|down|reclaim ...

The checks are about the agent process itself - its groups (/dev/kvm), its memlock limit, its
USER and HOME - and a hydra container cannot see any of that. `sct.py minicloud preflight|down|
reclaim` call the same functions, so a laptop, a script and Jenkins run one implementation.

Exact RAM sizing is not here: it needs the resolved test config, so it stays in
MinicloudManager.preflight_check(), which `sct.py minicloud preflight -c ...` and `up` run.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import grp
import json
import os
import platform
import re
import resource
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from sdcm.utils.minicloud.addressing import MINICLOUD_HOST_VPC_ROUTES, MINICLOUD_TUN_ADDR

TUN_NAME = "minicloud0"
TRUSTED_ZONE = "trusted"
# What minicloud-setup.sh routed before scylladb/minicloud#187. It black-holes Argus and the QA
# infra from a host inside AWS. See networking.LEGACY_BLANKET_ROUTE.
LEGACY_BLANKET_ROUTE = "10.0.0.0/8"
DEFAULT_PORT = 5000
DEFAULT_CONTAINER_NAME = "minicloud"
DEFAULT_STATE_DIR = "~/.cache/minicloud"
MINICLOUD_IMAGE_RE = re.compile(r"^(ghcr\.io/scylladb|scylladb)/minicloud:")
VALUES_FILE = Path(__file__).resolve().parents[3] / "defaults/docker_images/minicloud/values_minicloud.yaml"
GIB = 1024**3
KVM_DEVICE = "/dev/kvm"
PROC_MODULES = Path("/proc/modules")
PROC_MEMINFO = Path("/proc/meminfo")
# A named tuple, not `except (A, B):` - ruff (target py315) rewrites that into the PEP 758
# `except A, B:`, which a Python older than 3.14 cannot parse.
_PROBE_ERRORS = (OSError, subprocess.TimeoutExpired)


def env_flag(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None or value == "":
        return default
    return value.strip().lower() not in ("false", "0", "no", "off")


def default_container_name() -> str:
    return os.environ.get("SCT_MINICLOUD_CONTAINER_NAME") or DEFAULT_CONTAINER_NAME


def default_state_dir() -> str:
    return os.path.expanduser(os.environ.get("SCT_MINICLOUD_STATE_DIR") or DEFAULT_STATE_DIR)


def _run(cmd: list[str], timeout: int = 30) -> subprocess.CompletedProcess | None:
    """Run a probe. None when the binary is missing or the probe hangs: both are findings, not crashes."""
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
    except _PROBE_ERRORS:
        return None


def _ok(cmd: list[str], timeout: int = 30) -> bool:
    result = _run(cmd, timeout)
    return result is not None and result.returncode == 0


def _stdout(cmd: list[str], timeout: int = 30) -> str:
    result = _run(cmd, timeout)
    return result.stdout.strip() if result is not None and result.returncode == 0 else ""


# --- preflight ---------------------------------------------------------------------------------


@dataclasses.dataclass
class HostReport:
    failures: list[str] = dataclasses.field(default_factory=list)
    warnings: list[str] = dataclasses.field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failures

    def as_dict(self) -> dict:
        return {"ok": self.ok, "failures": self.failures, "warnings": self.warnings}


def _user_and_groups() -> str:
    names = []
    for gid in os.getgroups():
        try:
            names.append(grp.getgrgid(gid).gr_name)
        except KeyError:
            names.append(str(gid))
    return f"{os.environ.get('USER') or os.getuid()} (groups: {' '.join(names)})"


def _check_kvm(report: HostReport) -> None:
    # modprobe first: after a reboot without module auto-load /dev/kvm does not exist yet.
    try:
        modules = PROC_MODULES.read_text()
    except OSError:
        modules = ""
    if not re.search(r"^(kvm_intel|kvm_amd) ", modules, re.MULTILINE):
        if not any(_ok(["sudo", "-n", "modprobe", module]) for module in ("kvm_intel", "kvm_amd")):
            report.failures.append(
                "no kvm_intel/kvm_amd module loaded and it could not be modprobe'd without a password"
            )
    if not os.path.exists(KVM_DEVICE):
        report.failures.append("/dev/kvm is missing - this host cannot run minicloud guests")
    elif not os.access(KVM_DEVICE, os.W_OK):
        # os.access checks the groups of THIS process: a `usermod -aG kvm` does not reach a
        # process (or a Jenkins agent) that started before it.
        report.failures.append(
            f"/dev/kvm is not writable by {_user_and_groups()} - add the user to the 'kvm' group, then start "
            "a new login session (a Jenkins agent: RESTART the agent process, reconnecting is not enough)"
        )


def _check_docker(report: HostReport) -> bool | None:
    """Return whether the daemon is rootless, or None when docker is unusable."""
    if not shutil.which("docker"):
        report.failures.append("docker is not on PATH")
        return None
    result = _run(["docker", "info", "--format", "{{json .SecurityOptions}}"])
    if result is None or result.returncode != 0:
        report.failures.append(
            f"docker is on PATH but 'docker info' failed - the daemon is down, or {_user_and_groups()} "
            "is not in the 'docker' group"
        )
        return None
    return "rootless" in result.stdout


def _check_memlock(report: HostReport, rootless: bool | None, lock_guest_memory: bool) -> None:
    # The container runs with `--ulimit memlock=-1:-1` when guest memory is locked. Rootful docker
    # grants that; rootless docker cannot raise the limit above the user's hard limit, and the
    # container then fails to start.
    if not (lock_guest_memory and rootless):
        return
    hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)[1]
    if hard != resource.RLIM_INFINITY:
        report.failures.append(
            f"rootless docker with a memlock hard limit of {hard} bytes - minicloud_lock_guest_memory needs "
            "an unlimited one: add '<user> hard memlock unlimited' to /etc/security/limits.conf and log in "
            "again, or set minicloud_lock_guest_memory: false (SCT_MINICLOUD_LOCK_GUEST_MEMORY=false)"
        )


def _route_on_tun(route: str) -> bool:
    return f"dev {TUN_NAME}" in _stdout(["ip", "route", "show", route])


def _check_tun(report: HostReport, sudo_ok: bool) -> None:
    # Full `inet <addr>/<prefix>` token: '10.127.0.1' alone also matches 10.127.0.10/24.
    addr = _stdout(["ip", "addr", "show", TUN_NAME])
    if not re.search(rf"inet {re.escape(MINICLOUD_TUN_ADDR)}(\s|$)", addr):
        if not sudo_ok:
            report.failures.append(
                f"{TUN_NAME} does not carry {MINICLOUD_TUN_ADDR} and there is no passwordless sudo to create it - "
                "pre-create it with a boot-time unit (preferred) or grant sudo -n"
            )
        return
    problems = [f"{route} is not routed through it" for route in MINICLOUD_HOST_VPC_ROUTES if not _route_on_tun(route)]
    if _route_on_tun(LEGACY_BLANKET_ROUTE):
        problems.append(f"it still carries the legacy {LEGACY_BLANKET_ROUTE} route, which black-holes Argus")
    for problem in problems:
        message = f"{TUN_NAME} exists but {problem}"
        if sudo_ok:
            report.warnings.append(f"{message} - `minicloud up` re-runs minicloud-setup.sh to fix it")
        else:
            report.failures.append(f"{message} - re-run minicloud-setup.sh with MINICLOUD_VPC_ROUTES, or grant sudo -n")


def _firewall_read(*args: str) -> subprocess.CompletedProcess | None:
    """A read-only firewall-cmd query, retried with sudo when polkit denies the caller (Fedora agents)."""
    result = _run(["firewall-cmd", *args])
    if result is not None and result.returncode != 0 and "not running" not in result.stdout + result.stderr:
        result = _run(["sudo", "-n", "firewall-cmd", *args])
    return result


def _check_firewalld(report: HostReport, sudo_ok: bool) -> None:
    # The binding is runtime-only: a `firewall-cmd --reload` drops it, and the guests then boot,
    # get DHCP, and never fetch their SSH key (AuthenticationError after ~25 min).
    if not shutil.which("firewall-cmd"):
        return
    state = _firewall_read("--state")
    if state is None or state.returncode != 0:
        output = "" if state is None else (state.stdout + state.stderr).strip()
        if "not running" not in output:
            report.warnings.append(f"could not query the firewalld state ({output or 'no output'})")
        return
    if not _ok(["ip", "link", "show", TUN_NAME]):
        return
    zone = _firewall_read(f"--get-zone-of-interface={TUN_NAME}")
    current = zone.stdout.strip() if zone is not None and zone.returncode == 0 else "no zone"
    if current == TRUSTED_ZONE:
        return
    message = f"firewalld runs and {TUN_NAME} is in '{current}', not the '{TRUSTED_ZONE}' zone (a firewall-cmd --reload drops it)"
    if sudo_ok:
        report.warnings.append(f"{message} - `minicloud up` / scripts/minicloud-firewalld-zone.sh moves it")
    else:
        report.failures.append(
            f"{message}, and there is no passwordless sudo to move it - guests would never reach IMDS. Run "
            f"'sudo firewall-cmd --zone={TRUSTED_ZONE} --change-interface={TUN_NAME}', or add it to the boot-time "
            "unit that creates the device"
        )


def _endpoint_answers(port: int) -> bool:
    # Same probe as activation.check_minicloud_reachability: a form POST of DescribeVpcs (an unsigned
    # GET is routed to S3 ListBuckets), and DescribeVpcs because DescribeRegions answers too early.
    url = f"http://localhost:{port}/"
    data = b"Action=DescribeVpcs&Version=2016-11-15"
    try:
        with urllib.request.urlopen(url, data=data, timeout=10) as response:  # noqa: S310 - fixed localhost URL
            return response.status == 200
    except Exception:  # noqa: BLE001 - any failure means "does not answer"
        return False


def _container_running(name: str) -> bool:
    return _stdout(["docker", "ps", "--filter", f"name=^{name}$", "--format", "{{.Names}}"]) == name


def _container_exists(name: str) -> bool:
    return name in _stdout(["docker", "ps", "-a", "--format", "{{.Names}}"]).splitlines()


def _check_port(report: HostReport, port: int, container_name: str) -> None:
    if f":{port} " not in _stdout(["ss", "-ltn"]):
        return
    if not _container_running(container_name):
        report.failures.append(
            f"port {port} is in use but no container named '{container_name}' runs - something else owns it"
        )
    elif _endpoint_answers(port):
        report.warnings.append(
            f"port {port} is held by a responding '{container_name}' container - it is reused or replaced"
        )
    else:
        report.failures.append(
            f"the '{container_name}' container holds port {port} but does not answer DescribeVpcs - it is wedged; "
            f"remove it with 'docker rm -f {container_name}'"
        )


def _check_env(report: HostReport) -> None:
    # hydra.sh runs `id -u "${USER}"` under `set -eo pipefail`: an unset USER (systemd-launched JNLP
    # agents) kills it with a bare "id: '': no such user".
    if not os.environ.get("USER"):
        report.failures.append("USER is not set - hydra.sh dies on it (common on systemd-launched JNLP agents)")
    home = os.environ.get("HOME")
    if not home:
        report.failures.append("HOME is not set")
    elif not os.access(home, os.W_OK):
        report.failures.append(f"HOME ({home}) is not writable - the ~/.cache/minicloud image cache lives there")


def _free_gib(path: str) -> int | None:
    try:
        return shutil.disk_usage(path).free // GIB
    except OSError:
        return None


def _check_disk(report: HostReport, workspace: str, min_home_gib: int, min_workspace_gib: int) -> None:
    home = os.environ.get("HOME") or "/"
    home_free = _free_gib(home)
    if home_free is not None and home_free < min_home_gib:
        report.failures.append(
            f"only {home_free}GiB free in {home} - need {min_home_gib}GiB for the minicloud image cache"
        )
    ws_free = _free_gib(workspace)
    if ws_free is not None and ws_free < min_workspace_gib:
        report.failures.append(
            f"only {ws_free}GiB free in {os.path.abspath(workspace)} - need {min_workspace_gib}GiB for logs and guest images"
        )


def _mem_available_gib() -> int | None:
    try:
        meminfo = PROC_MEMINFO.read_text()
    except OSError:
        return None
    match = re.search(r"^MemAvailable:\s+(\d+)", meminfo, re.MULTILINE)
    return int(match.group(1)) // (1024 * 1024) if match else None


def _warn_leftovers(report: HostReport, container_name: str) -> None:
    if _container_exists(container_name):
        report.warnings.append(f"a container named '{container_name}' already exists - it will be replaced")
    qemu = _stdout(["pgrep", "-c", "-f", "qemu-system-"])
    if qemu.isdigit() and int(qemu) > 0:
        report.warnings.append(f"{qemu} qemu-system process(es) already run - they hold RAM this run needs")
    mem = _mem_available_gib()
    if mem is not None and mem < 8:
        report.warnings.append(f"only {mem}GiB MemAvailable - the exact sizing is checked against the test config")


PREFLIGHT_CHECKS = ("kvm", "docker", "memlock", "tun", "firewalld", "port", "env", "disk", "leftovers")


def check_host(
    *,
    port: int = DEFAULT_PORT,
    container_name: str | None = None,
    workspace: str = ".",
    min_home_gib: int = 80,
    min_workspace_gib: int = 20,
    lock_guest_memory: bool | None = None,
) -> HostReport:
    """Check the known host traps and report all of them in one pass."""
    report = HostReport()
    if platform.system() != "Linux":
        report.warnings.append("the host checks are Linux-only; the native macOS checks run in `minicloud up`")
        return report
    container_name = container_name or default_container_name()
    if lock_guest_memory is None:
        lock_guest_memory = env_flag("SCT_MINICLOUD_LOCK_GUEST_MEMORY", True)
    sudo_ok = _ok(["sudo", "-n", "true"])

    _check_kvm(report)
    rootless = _check_docker(report)
    _check_memlock(report, rootless, lock_guest_memory)
    _check_tun(report, sudo_ok)
    _check_firewalld(report, sudo_ok)
    if rootless is not None:
        _check_port(report, port, container_name)
    _check_env(report)
    _check_disk(report, workspace, min_home_gib, min_workspace_gib)
    if rootless is not None:
        _warn_leftovers(report, container_name)
    return report


def format_report(report: HostReport) -> str:
    lines = [f"minicloud preflight WARNING: {warning}" for warning in report.warnings]
    if report.failures:
        lines.append(f"=== This host cannot run minicloud ({len(report.failures)} problem(s)) ===")
        lines += [f" * {failure}" for failure in report.failures]
        lines.append("See docs/minicloud.md for the host prerequisites.")
    else:
        lines.append("minicloud preflight passed")
    return "\n".join(lines)


# --- down --------------------------------------------------------------------------------------


def _inspect(name: str, template: str) -> str:
    return _stdout(["docker", "inspect", name, "--format", template])


def _created_epoch(name: str) -> float:
    """When the container was created. 0 when unknown: then every serial log is collected, not none."""
    created = _inspect(name, "{{.Created}}")
    try:
        return (
            datetime.datetime.strptime(created[:19], "%Y-%m-%dT%H:%M:%S")
            .replace(tzinfo=datetime.timezone.utc)
            .timestamp()
        )
    except ValueError:
        return 0.0


def down(
    *, container_name: str | None = None, logs_dir: str = "minicloud-logs", keep: bool = False, dry_run: bool = False
) -> dict:
    """Save the container log and this run's guest serial logs, then remove the container.

    Run it last, after collect-logs: `docker rm -f` kills every guest with the container. With
    `keep` (the post_behavior_* keep modes) the container stays, because on minicloud the container
    IS the cluster.
    """
    name = container_name or default_container_name()
    result = {"container": name, "logs_dir": logs_dir, "keep": keep, "dry_run": dry_run}
    if not _container_exists(name):
        return {**result, "action": "none", "reason": f"no container named '{name}'"}
    result["action"] = "keep" if keep else "remove"
    if dry_run:
        return result

    # The workspace outlives the build on a static agent: start from an empty dir, or an earlier
    # build's logs are archived again as this one's.
    logs = Path(logs_dir)
    shutil.rmtree(logs, ignore_errors=True)
    logs.mkdir(parents=True)
    container_log = _run(["docker", "logs", "--tail", "5000", name], timeout=120)
    if container_log is not None:
        (logs / "minicloud-container.log").write_text(container_log.stdout + container_log.stderr)

    # Each guest's serial console is the only view inside a node SCT never reached. The state dir is
    # shared with earlier runs, so only logs written since this container was created belong to it.
    state_dir = _inspect(
        name, '{{range .Mounts}}{{if eq .Destination "/root/.cache/minicloud"}}{{.Source}}{{end}}{{end}}'
    )
    created = _created_epoch(name)
    serials = sorted(Path(state_dir, "instances").glob("*/serial.log")) if state_dir else []
    serial_logs = []
    for serial in serials:
        try:
            if serial.stat().st_mtime > created:
                target = logs / f"minicloud-serial-{serial.parent.name}.log"
                shutil.copyfile(serial, target)
                serial_logs.append(str(target))
        except OSError as exc:
            result.setdefault("errors", []).append(f"{serial}: {exc}")
    result["serial_logs"] = serial_logs

    if not keep:
        result["removed"] = _ok(["docker", "rm", "-f", name], timeout=120)
    return result


# --- reclaim -----------------------------------------------------------------------------------


def _first_line_image(values_file: Path) -> str:
    try:
        for line in values_file.read_text().splitlines():
            key, _, value = line.strip().partition(":")
            if key == "image" and value.strip():
                return value.strip()
    except OSError:
        pass
    return ""


def _reclaim_image(container_name: str) -> str:
    """A local minicloud image to delete root-owned state with. Never pulls: reclaim must not start a multi-GiB pull."""
    candidates = [
        _inspect(container_name, "{{.Config.Image}}"),
        os.environ.get("SCT_MINICLOUD_DOCKER_IMAGE", ""),
        _first_line_image(VALUES_FILE),
        *[
            image
            for image in _stdout(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"]).splitlines()
            if MINICLOUD_IMAGE_RE.match(image)
        ],
    ]
    for candidate in candidates:
        if candidate and _ok(["docker", "image", "inspect", candidate]):
            return candidate
    return ""


def _disk_bytes(path: str) -> int:
    try:
        return os.lstat(path).st_blocks * 512
    except OSError:
        return 0


def _du_bytes(path: Path) -> int:
    """Disk usage like `du`: allocated blocks, so a sparse qcow2 counts for what it holds."""
    if not path.is_dir() or path.is_symlink():
        return _disk_bytes(str(path))
    return sum(
        _disk_bytes(entry)
        for root, _, files in os.walk(path)
        for entry in [root, *(os.path.join(root, f) for f in files)]
    )


def _atime(path: Path) -> float:
    try:
        return os.lstat(path).st_atime
    except OSError:
        return 0.0


def _entries(directory: Path) -> list[Path]:
    try:
        return sorted(directory.iterdir())
    except OSError:
        return []


def _older_than(path: Path, days: int, field: str) -> bool:
    try:
        return getattr(os.lstat(path), field) < time.time() - days * 86400
    except OSError:
        return False


def _select_over_cap(entries: list[Path], max_bytes: int) -> list[Path]:
    """Least recently read first, until the rest fits under max_bytes. Picked up front, so an entry
    that cannot be removed cannot make this spin.
    """
    sizes = {entry: _du_bytes(entry) for entry in entries}
    used = sum(sizes.values())
    evict = []
    for entry in sorted(entries, key=_atime):
        if used <= max_bytes:
            break
        evict.append(entry)
        used -= sizes[entry]
    return evict


def _remove(targets: list[Path], state_dir: str, image: str) -> list[str]:
    """Delete as root through a throwaway container (the state is written by root), then as this
    user. Return what survived: a silent failure here is how one agent grew 1.7 TB (SCT-1116).
    """
    if not targets:
        return []
    if image:
        _run(
            ["docker", "run", "--rm", "--pull", "never", "--network", "none", "--user", "root", "--entrypoint", "rm",
             "-v", f"{state_dir}:{state_dir}", image, "-rf", "--", *map(str, targets)],
            timeout=600,
        )  # fmt: skip
    for target in targets:
        if target.is_dir() and not target.is_symlink():
            shutil.rmtree(target, ignore_errors=True)
        else:
            try:
                target.unlink()
            except OSError:
                pass
    return [str(target) for target in targets if os.path.lexists(target)]


def reclaim(
    *,
    state_dir: str | None = None,
    container_name: str | None = None,
    at_end: bool = False,
    keep_days: int = 3,
    keep_image_days: int = 14,
    max_image_cache_gib: float = 10,
    dry_run: bool = False,
) -> dict:
    """Reclaim disk on a long-lived host.

    at_end: this run's own leftovers - the container and every guest disk.
    otherwise: what earlier runs left - the container, guest disks older than keep_days, and the
    image cache by last use (atime) older than keep_image_days, then down to max_image_cache_gib,
    least recently used first. Docker images and minicloud0 are never touched: the host is shared.
    """
    state_dir = os.path.expanduser(state_dir) if state_dir else default_state_dir()
    name = container_name or default_container_name()
    instances = Path(state_dir, "instances")
    amis = Path(state_dir, "amis")
    warnings = []

    if at_end:
        targets = _entries(instances)
    else:
        targets = [entry for entry in _entries(instances) if _older_than(entry, keep_days, "st_mtime")]
        if amis.is_dir():
            if "noatime" in _stdout(["findmnt", "-no", "OPTIONS", "-T", str(amis)]).split(","):
                warnings.append(f"{amis} is on a noatime mount - image cache eviction falls back to download age")
            images = _entries(amis)
            aged = [entry for entry in images if _older_than(entry, keep_image_days, "st_atime")]
            rest = [entry for entry in images if entry not in aged]
            targets += aged + _select_over_cap(rest, int(max_image_cache_gib * GIB))

    result = {
        "state_dir": state_dir,
        "container": name,
        "at_end": at_end,
        "dry_run": dry_run,
        "targets": [str(target) for target in targets],
        "warnings": warnings,
    }
    if dry_run:
        return result
    # Pick the image before removing the container that may be its only user, and remove the
    # container before the disks: its guests hold the qcow2 overlays open.
    image = _reclaim_image(name)
    result["container_removed"] = _container_exists(name) and _ok(["docker", "rm", "-f", name], timeout=120)
    leftovers = _remove(targets, state_dir, image)
    if leftovers:
        warnings.append(f"could not remove {len(leftovers)} entr(y/ies) - clear them as root: {' '.join(leftovers)}")
    result["leftovers"] = leftovers
    return result


# --- CLI for hosts without the SCT virtualenv ----------------------------------------------------


def emit(result: dict, as_json: bool, text: str = "") -> None:
    if as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    if text:
        print(text)
        return
    print("\n".join(f"{key}: {value}" for key, value in result.items() if key != "warnings"))
    for warning in result.get("warnings", []):
        print(f"WARNING: {warning}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m sdcm.utils.minicloud.host", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    pre = sub.add_parser("preflight", help="Check the host traps (kvm group, memlock, firewalld zone, ...)")
    pre.add_argument("--min-home-gib", type=int, default=80)
    pre.add_argument("--min-workspace-gib", type=int, default=20)

    dwn = sub.add_parser("down", help="Save the container and guest serial logs, then remove the container")
    dwn.add_argument("--logs-dir", default="minicloud-logs")
    dwn.add_argument("--keep", action="store_true", help="Keep the container and its guests (post_behavior keep)")

    rec = sub.add_parser("reclaim", help="Reclaim the disk of the minicloud state dir")
    rec.add_argument("--at-end", action="store_true", help="This run's leftovers instead of the aged ones")
    rec.add_argument("--keep-days", type=int, default=3)
    rec.add_argument("--keep-image-days", type=int, default=14)
    rec.add_argument("--max-image-cache-gib", type=float, default=10)

    for command in (pre, dwn, rec):
        command.add_argument("--json", action="store_true", help="Print the result as JSON")
        command.add_argument("--dry-run", action="store_true", help="Change nothing, print what would happen")
    args = parser.parse_args(argv)

    if args.command == "preflight":
        if args.dry_run:
            emit({"dry_run": True, "checks": list(PREFLIGHT_CHECKS)}, args.json)
            return 0
        report = check_host(min_home_gib=args.min_home_gib, min_workspace_gib=args.min_workspace_gib)
        emit(report.as_dict(), args.json, format_report(report))
        return 0 if report.ok else 1
    if args.command == "down":
        emit(down(logs_dir=args.logs_dir, keep=args.keep, dry_run=args.dry_run), args.json)
        return 0
    emit(
        reclaim(
            at_end=args.at_end,
            keep_days=args.keep_days,
            keep_image_days=args.keep_image_days,
            max_image_cache_gib=args.max_image_cache_gib,
            dry_run=args.dry_run,
        ),
        args.json,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
