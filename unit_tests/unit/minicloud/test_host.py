"""Tests for the host-side minicloud operations in sdcm/utils/minicloud/host.py."""

import ast
import datetime
import json
import os
import re
import resource
import subprocess
import sys
import threading
import time
from collections import namedtuple
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from sdcm.utils.minicloud import host

GIB = 1024**3
DiskUsage = namedtuple("DiskUsage", "total used free")


class FakeCommands:
    """Stands in for host._run: the longest matching command prefix decides the result."""

    def __init__(self):
        self.responses = {}
        self.calls = []

    def set(self, *prefix, rc=0, out="", err=""):
        self.responses[prefix] = (rc, out, err)

    def __call__(self, cmd, timeout=30):
        self.calls.append(list(cmd))
        matches = [prefix for prefix in self.responses if tuple(cmd[: len(prefix)]) == prefix]
        if not matches:
            return None  # the binary is not installed
        rc, out, err = self.responses[max(matches, key=len)]
        return subprocess.CompletedProcess(cmd, rc, out, err)

    def called(self, *prefix):
        return [call for call in self.calls if tuple(call[: len(prefix)]) == prefix]


class FakeHost:
    """A healthy Linux minicloud host. Each test breaks one thing."""

    def __init__(self, monkeypatch, tmp_path):
        self.monkeypatch = monkeypatch
        self.cmds = FakeCommands()
        self.binaries = {"docker": "/usr/bin/docker"}
        self.kvm_writable = True
        self.memlock_hard = resource.RLIM_INFINITY
        self.free_gib = 500
        self.home = tmp_path / "home"
        self.home.mkdir()

        kvm = tmp_path / "kvm"
        kvm.touch()
        modules = tmp_path / "modules"
        modules.write_text("kvm_intel 397312 0 - Live 0x0\nkvm 1032192 1 kvm_intel, Live 0x0\n")
        meminfo = tmp_path / "meminfo"
        meminfo.write_text(f"MemTotal: 65000000 kB\nMemAvailable: {64 * 1024 * 1024} kB\n")
        monkeypatch.setattr(host, "KVM_DEVICE", str(kvm))
        monkeypatch.setattr(host, "PROC_MODULES", modules)
        monkeypatch.setattr(host, "PROC_MEMINFO", meminfo)
        monkeypatch.setattr(host, "_run", self.cmds)
        monkeypatch.setattr(host.platform, "system", lambda: "Linux")
        monkeypatch.setattr(host.shutil, "which", self.binaries.get)
        monkeypatch.setattr(host.shutil, "disk_usage", lambda path: DiskUsage(1000 * GIB, 0, self.free_gib * GIB))
        monkeypatch.setattr(host.resource, "getrlimit", lambda _: (self.memlock_hard, self.memlock_hard))
        real_access = os.access
        monkeypatch.setattr(
            host.os,
            "access",
            lambda path, mode: self.kvm_writable if path == str(kvm) else real_access(path, mode),
        )
        monkeypatch.setenv("USER", "jenkins")
        monkeypatch.setenv("HOME", str(self.home))
        monkeypatch.delenv("SCT_MINICLOUD_LOCK_GUEST_MEMORY", raising=False)
        monkeypatch.delenv("SCT_MINICLOUD_CONTAINER_NAME", raising=False)

        self.cmds.set("sudo", "-n", "true", rc=1)
        self.cmds.set("docker", "info", out='["name=seccomp,profile=builtin"]')
        self.cmds.set("ip", "addr", "show", "minicloud0", out="inet 10.127.0.1/24 scope global minicloud0")
        self.cmds.set("ip", "route", "show", "10.160.0.0/11", out="10.160.0.0/11 dev minicloud0 scope link")
        self.cmds.set("ip", "route", "show", "172.31.0.0/16", out="172.31.0.0/16 dev minicloud0 scope link")
        self.cmds.set("ip", "route", "show", "10.0.0.0/8", out="")
        self.cmds.set("ip", "link", "show", "minicloud0", out="4: minicloud0: <UP>")
        self.cmds.set("ss", "-ltn", out="LISTEN 0 4096 0.0.0.0:22 0.0.0.0:*")
        self.cmds.set("docker", "ps", out="")
        self.cmds.set("pgrep", rc=1, out="0")

    def with_sudo(self):
        self.cmds.set("sudo", "-n", "true")

    def with_firewalld(self, zone):
        self.binaries["firewall-cmd"] = "/usr/bin/firewall-cmd"
        self.cmds.set("firewall-cmd", "--state", out="running")
        self.cmds.set("firewall-cmd", "--get-zone-of-interface=minicloud0", out=zone)

    def with_port_5000(self, container_running, answers):
        self.cmds.set("ss", "-ltn", out="LISTEN 0 4096 0.0.0.0:5000 0.0.0.0:*")
        self.cmds.set("docker", "ps", "--filter", out="minicloud" if container_running else "")
        self.monkeypatch.setattr(host, "_endpoint_answers", lambda port: answers)


@pytest.fixture
def fake_host(monkeypatch, tmp_path):
    return FakeHost(monkeypatch, tmp_path)


def test_check_host_passes_on_a_healthy_host(fake_host):
    assert host.check_host().as_dict() == {"ok": True, "failures": [], "warnings": []}


def _no_kvm_module(fake):
    host.PROC_MODULES.write_text("ext4 1 0\n")
    fake.cmds.set("sudo", "-n", "modprobe", rc=1)


def _rootless(fake):
    fake.cmds.set("docker", "info", out='["name=rootless","name=seccomp"]')
    fake.memlock_hard = 64 * 1024


def _legacy_route(fake):
    fake.cmds.set("ip", "route", "show", "10.0.0.0/8", out="10.0.0.0/8 dev minicloud0 scope link")


@pytest.mark.parametrize(
    "breakage, expected",
    [
        pytest.param(lambda f: setattr(f, "kvm_writable", False), "/dev/kvm is not writable by jenkins", id="kvm-group"),
        pytest.param(lambda f: os.unlink(host.KVM_DEVICE), "/dev/kvm is missing", id="kvm-missing"),
        pytest.param(_no_kvm_module, "could not be modprobe'd without a password", id="kvm-module"),
        pytest.param(lambda f: f.cmds.set("docker", "info", rc=1), "'docker info' failed", id="docker-down"),
        pytest.param(lambda f: f.binaries.pop("docker"), "docker is not on PATH", id="docker-missing"),
        pytest.param(_rootless, "rootless docker with a memlock hard limit of 65536 bytes", id="memlock"),
        pytest.param(lambda f: f.cmds.set("ip", "addr", "show", "minicloud0", rc=1), "no passwordless sudo to create it", id="tun-missing"),
        pytest.param(_legacy_route, "legacy 10.0.0.0/8 route", id="tun-legacy-route"),
        pytest.param(lambda f: f.with_firewalld("FedoraServer"), "is in 'FedoraServer', not the 'trusted' zone", id="firewalld-zone"),
        pytest.param(lambda f: f.with_port_5000(container_running=False, answers=False), "something else owns it", id="port-foreign"),
        pytest.param(lambda f: f.with_port_5000(container_running=True, answers=False), "it is wedged", id="port-wedged"),
        pytest.param(lambda f: f.monkeypatch.delenv("USER"), "USER is not set", id="no-user"),
        pytest.param(lambda f: setattr(f, "free_gib", 10), "only 10GiB free in", id="disk"),
    ],
)  # fmt: skip
def test_check_host_fails_on_each_host_trap(fake_host, breakage, expected):
    breakage(fake_host)

    report = host.check_host()

    assert not report.ok
    assert any(expected in failure for failure in report.failures), report.failures


@pytest.mark.parametrize(
    "breakage, expected",
    [
        pytest.param(_legacy_route, "`minicloud up` re-runs minicloud-setup.sh", id="tun-legacy-route"),
        pytest.param(lambda f: f.with_firewalld("public"), "minicloud-firewalld-zone.sh moves it", id="firewalld-zone"),
    ],
)
def test_check_host_only_warns_when_sudo_can_fix_it(fake_host, breakage, expected):
    fake_host.with_sudo()
    breakage(fake_host)

    report = host.check_host()

    assert report.failures == []
    assert any(expected in warning for warning in report.warnings), report.warnings


def test_check_host_skips_memlock_when_guest_memory_is_not_locked(fake_host):
    _rootless(fake_host)

    assert host.check_host(lock_guest_memory=False).ok


def test_check_host_reads_memlock_choice_from_environment(fake_host, monkeypatch):
    _rootless(fake_host)
    monkeypatch.setenv("SCT_MINICLOUD_LOCK_GUEST_MEMORY", "false")

    assert host.check_host().ok


def test_check_host_retries_firewalld_reads_with_sudo_when_polkit_denies(fake_host):
    fake_host.with_firewalld("FedoraServer")
    fake_host.cmds.set("firewall-cmd", "--get-zone-of-interface=minicloud0", rc=4, err="Authorization failed.")
    fake_host.cmds.set("sudo", "-n", "firewall-cmd", "--get-zone-of-interface=minicloud0", out="trusted")

    assert host.check_host().ok


def test_check_host_warns_on_a_reusable_minicloud(fake_host):
    fake_host.with_port_5000(container_running=True, answers=True)

    report = host.check_host()

    assert report.failures == []
    assert report.warnings == ["port 5000 is held by a responding 'minicloud' container - it is reused or replaced"]


class _MinicloudLikeHandler(BaseHTTPRequestHandler):
    """Answers like minicloud: an unsigned GET is S3 ListBuckets (200, but not EC2)."""

    def do_GET(self):  # noqa: N802 - http.server API
        self.send_response(200)
        self.end_headers()

    def do_POST(self):  # noqa: N802 - http.server API
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200 if b"Action=DescribeVpcs" in body else 400)
        self.end_headers()

    def log_message(self, *args):
        pass


def test_endpoint_probe_posts_describe_vpcs():
    server = HTTPServer(("localhost", 0), _MinicloudLikeHandler)
    threading.Thread(target=server.handle_request, daemon=True).start()

    try:
        assert host._endpoint_answers(server.server_port) is True
    finally:
        server.server_close()


def test_check_host_is_a_warning_off_linux(fake_host, monkeypatch):
    monkeypatch.setattr(host.platform, "system", lambda: "Darwin")

    report = host.check_host()

    assert report.as_dict() == {
        "ok": True,
        "failures": [],
        "warnings": ["the host checks are Linux-only; the native macOS checks run in `minicloud up`"],
    }
    assert fake_host.cmds.calls == []


def test_preflight_cli_exits_nonzero_with_json_report(fake_host, capsys):
    fake_host.kvm_writable = False

    rc = host.main(["preflight", "--json"])

    output = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert output["ok"] is False
    assert len(output["failures"]) == 1


# --- down ----------------------------------------------------------------------------------------


@pytest.fixture
def running_container(fake_host, tmp_path):
    """A minicloud container created at 10:00, with one serial log from before it and one from after."""
    state_dir = tmp_path / "state"
    created = datetime.datetime(2026, 11, 30, 10, tzinfo=datetime.timezone.utc).timestamp()
    for instance, mtime in (("i-old", created - 3600), ("i-new", created + 60)):
        serial = state_dir / "instances" / instance / "serial.log"
        serial.parent.mkdir(parents=True)
        serial.write_text(f"{instance} console\n")
        os.utime(serial, (mtime, mtime))
    fake_host.cmds.set("docker", "ps", "-a", out="other\nminicloud\n")
    fake_host.cmds.set("docker", "logs", out="emulator log\n")
    fake_host.cmds.set(
        "docker", "inspect", "minicloud", "--format", "{{.Created}}", out="2026-11-30T10:00:00.123456789Z"
    )
    mounts = '{{range .Mounts}}{{if eq .Destination "/root/.cache/minicloud"}}{{.Source}}{{end}}{{end}}'
    fake_host.cmds.set("docker", "inspect", "minicloud", "--format", mounts, out=str(state_dir))
    fake_host.cmds.set("docker", "rm", "-f", "minicloud")
    return fake_host


def test_down_saves_logs_of_this_run_and_removes_the_container(running_container, tmp_path):
    logs = tmp_path / "logs"
    (logs / "stale").mkdir(parents=True)

    result = host.down(logs_dir=str(logs))

    assert sorted(path.name for path in logs.iterdir()) == ["minicloud-container.log", "minicloud-serial-i-new.log"]
    assert (logs / "minicloud-container.log").read_text() == "emulator log\n"
    assert result["serial_logs"] == [str(logs / "minicloud-serial-i-new.log")]
    assert result["removed"] is True
    assert running_container.cmds.called("docker", "rm", "-f", "minicloud") == [["docker", "rm", "-f", "minicloud"]]


def test_down_keep_collects_logs_but_leaves_the_container(running_container, tmp_path):
    result = host.down(logs_dir=str(tmp_path / "logs"), keep=True)

    assert result["action"] == "keep"
    assert result["serial_logs"]
    assert running_container.cmds.called("docker", "rm") == []


def test_down_dry_run_changes_nothing(running_container, tmp_path):
    result = host.down(logs_dir=str(tmp_path / "logs"), dry_run=True)

    assert result["action"] == "remove"
    assert not (tmp_path / "logs").exists()
    assert running_container.cmds.called("docker", "logs") == []
    assert running_container.cmds.called("docker", "rm") == []


def test_down_without_a_container_is_a_no_op(fake_host, tmp_path):
    result = host.down(logs_dir=str(tmp_path / "logs"))

    assert result["action"] == "none"
    assert not (tmp_path / "logs").exists()
    assert fake_host.cmds.called("docker", "rm") == []


# --- reclaim -------------------------------------------------------------------------------------


def _entry(path: Path, days_old: float, size: int = 4096, atime_days_old: float | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(os.urandom(size))  # random, so the file is not sparse and du counts all of it
    now = time.time()
    atime = now - (days_old if atime_days_old is None else atime_days_old) * 86400
    os.utime(path, (atime, now - days_old * 86400))
    return path


@pytest.fixture
def state_dir(fake_host, tmp_path):
    fake_host.cmds.set("docker", "ps", "-a", out="minicloud\n")
    fake_host.cmds.set("docker", "rm", "-f", "minicloud")
    fake_host.cmds.set("docker", "image", "inspect", rc=1)  # no local image: delete as this user
    fake_host.cmds.set("findmnt", out="rw,relatime")
    fake_host.monkeypatch.setattr(host, "VALUES_FILE", tmp_path / "missing.yaml")
    return tmp_path / "state"


def test_reclaim_at_end_removes_every_guest_disk_and_keeps_the_image_cache(state_dir):
    new_disk = _entry(state_dir / "instances" / "i-new", days_old=0)
    image = _entry(state_dir / "amis" / "ami-1.qcow2", days_old=30)

    result = host.reclaim(state_dir=str(state_dir), at_end=True)

    assert result["targets"] == [str(new_disk)]
    assert result["container_removed"] is True
    assert result["leftovers"] == []
    assert not new_disk.exists()
    assert image.exists()


def test_reclaim_at_start_ages_disks_by_mtime_and_images_by_atime_then_caps_the_cache(state_dir):
    old_disk = _entry(state_dir / "instances" / "i-old", days_old=5)
    new_disk = _entry(state_dir / "instances" / "i-new", days_old=1)
    # downloaded long ago but read yesterday: atime, not mtime, keeps it
    used = _entry(state_dir / "amis" / "ami-used.qcow2", days_old=60, atime_days_old=1, size=1024 * 1024)
    unused = _entry(state_dir / "amis" / "ami-unused.qcow2", days_old=60, atime_days_old=20)
    lru = _entry(state_dir / "amis" / "ami-lru.qcow2", days_old=2, atime_days_old=2, size=1024 * 1024)

    result = host.reclaim(state_dir=str(state_dir), max_image_cache_gib=1.5 / 1024)

    assert result["targets"] == [str(old_disk), str(unused), str(lru)]
    assert [path.exists() for path in (old_disk, new_disk, used, unused, lru)] == [False, True, True, False, False]


def test_reclaim_dry_run_lists_targets_and_removes_nothing(state_dir, fake_host):
    old_disk = _entry(state_dir / "instances" / "i-old", days_old=5)

    result = host.reclaim(state_dir=str(state_dir), dry_run=True)

    assert result["targets"] == [str(old_disk)]
    assert old_disk.exists()
    assert fake_host.cmds.called("docker", "rm") == []


def test_reclaim_deletes_as_root_through_a_local_minicloud_image(state_dir, fake_host, tmp_path):
    values = tmp_path / "values.yaml"
    values.write_text("minicloud:\n  image: ghcr.io/scylladb/minicloud:0.14.0\n")
    fake_host.monkeypatch.setattr(host, "VALUES_FILE", values)
    fake_host.cmds.set("docker", "image", "inspect", "ghcr.io/scylladb/minicloud:0.14.0")
    disk = _entry(state_dir / "instances" / "i-new", days_old=0)

    host.reclaim(state_dir=str(state_dir), at_end=True)

    assert fake_host.cmds.called("docker", "run") == [
        ["docker", "run", "--rm", "--pull", "never", "--network", "none", "--user", "root", "--entrypoint", "rm",
         "-v", f"{state_dir}:{state_dir}", "ghcr.io/scylladb/minicloud:0.14.0", "-rf", "--", str(disk)]
    ]  # fmt: skip


def test_reclaim_reports_what_it_could_not_remove(state_dir, fake_host):
    fake_host.monkeypatch.setattr(host.shutil, "rmtree", lambda *args, **kwargs: None)
    disk = state_dir / "instances" / "i-stuck"
    _entry(disk / "disk.qcow2", days_old=0)

    result = host.reclaim(state_dir=str(state_dir), at_end=True)

    assert result["leftovers"] == [str(disk)]
    assert result["warnings"] == [f"could not remove 1 entr(y/ies) - clear them as root: {disk}"]


def test_reclaim_warns_on_a_noatime_cache(state_dir, fake_host):
    (state_dir / "amis").mkdir(parents=True)
    fake_host.cmds.set("findmnt", out="rw,noatime")

    result = host.reclaim(state_dir=str(state_dir), dry_run=True)

    assert result["warnings"] == [
        f"{state_dir / 'amis'} is on a noatime mount - image cache eviction falls back to download age"
    ]


# --- the module runs on an agent's own python3 -------------------------------------------------


# `python3 -m sdcm.utils.minicloud.host` runs the package __init__ files before host.py itself.
@pytest.mark.parametrize(
    "module",
    [
        "sdcm/__init__.py",
        "sdcm/utils/__init__.py",
        "sdcm/utils/minicloud/__init__.py",
        "sdcm/utils/minicloud/host.py",
        "sdcm/utils/minicloud/addressing.py",
    ],
)
def test_host_module_parses_on_python_3_9_and_imports_only_stdlib(module):
    source = (Path(host.__file__).resolve().parents[3] / module).read_text()

    tree = ast.parse(source, feature_version=(3, 9))  # rejects e.g. PEP 758 `except A, B:`

    assert not re.search(r"^\s*lazy (import|from) ", source, re.MULTILINE)
    imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    imported |= {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
    assert {name for name in imported if name.split(".")[0] not in sys.stdlib_module_names} <= {
        "sdcm.utils.minicloud.addressing"
    }
