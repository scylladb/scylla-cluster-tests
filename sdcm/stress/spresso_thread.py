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

"""Spresso: the Rune workload core of Latte on a choice of CQL drivers.

Spresso takes the command line of Latte, runs the same rune scripts, prints the same report and
writes the same HDR log. A 'spresso ...' stress command is a Latte command run by the 'latte'
binary of a spresso image, so the thread reuses all of LatteStressThread and changes the
container only: the image of the selected driver, the eBPF capabilities, and a port for the
Prometheus endpoint of the bench.
"""

import contextlib
import logging
import re
import shlex
import threading
from collections.abc import Iterator
from functools import cached_property

from sdcm.reporting.tooling_reporter import SpressoVersionReporter
from sdcm.sct_events.loaders import SpressoStressEvent
from sdcm.stress.latte_thread import LatteStressThread

LOGGER = logging.getLogger(__name__)

SPRESSO_CMD_RE = re.compile(r"^\s*spresso\b")
LATTE_CMD_RE = re.compile(r"^\s*latte\b")
SPRESSO_DRIVERS = ("rust", "gocql", "java")
DEFAULT_SPRESSO_DRIVER = "rust"

# The ports of the Prometheus endpoint of each spresso container on a loader. The monitor scrapes
# all of them. Port 9190, the default of spresso, stays out of the range: a 'latte schema' call
# binds it when free, and a run that asked for it would then fail to start.
SPRESSO_METRICS_PORTS = tuple(range(9191, 9199))

# The ports that the containers of this run hold, by loader address. Loaders that share a host,
# such as the docker loaders on 127.0.0.1, share one set, because the containers use the host network.
_PORTS_IN_USE: dict[str, set[int]] = {}
_HOST_LOCKS: dict[str, threading.Lock] = {}
_PORTS_LOCK = threading.Lock()

# On x86_64 spresso reads the time from the TSC, and it stops at start when the TSC rate can change.
SPRESSO_TSC_FLAGS = ("constant_tsc", "nonstop_tsc")
# The TSC flags that each checked loader lacks, by loader name.
_MISSING_TSC_FLAGS: dict[str, tuple[str, ...]] = {}


def to_latte_cmd(stress_cmd: str) -> str:
    """Give the Latte command line of a 'spresso' stress command."""
    return SPRESSO_CMD_RE.sub("latte", stress_cmd, count=1)


def to_spresso_cmd(stress_cmd: str) -> str:
    """Give the 'spresso' command of a Latte command line that to_latte_cmd() made."""
    return LATTE_CMD_RE.sub("spresso", stress_cmd, count=1)


def spresso_image(image_template: str, driver: str) -> str:
    """Give the image of *driver* from a 'scylladb/spresso:{driver}-driver-<version>' template."""
    if driver not in SPRESSO_DRIVERS:
        raise ValueError(f"Unknown spresso driver {driver!r}: use one of {', '.join(SPRESSO_DRIVERS)}")
    return image_template.replace("{driver}", driver)


def missing_tsc_flags(cpu_report: str) -> tuple[str, ...]:
    """Give the TSC flags that spresso needs and the CPU lacks.

    *cpu_report* is the output of 'uname -m' and then the 'flags' line of /proc/cpuinfo.
    Only x86_64 needs the flags.
    """
    arch, _, flags_line = cpu_report.strip().partition("\n")
    if arch.strip() != "x86_64":
        return ()
    flags = set(flags_line.partition(":")[2].split())
    return tuple(flag for flag in SPRESSO_TSC_FLAGS if flag not in flags)


def check_tsc(loader) -> None:
    """Raise when the CPU of *loader* lacks a TSC flag that spresso needs. Checks each loader once."""
    if loader.name not in _MISSING_TSC_FLAGS:
        cpu_report = loader.remoter.run(
            "uname -m; grep -m1 '^flags' /proc/cpuinfo", ignore_status=True, verbose=False
        ).stdout
        _MISSING_TSC_FLAGS[loader.name] = missing_tsc_flags(cpu_report)
    if missing := _MISSING_TSC_FLAGS[loader.name]:
        raise RuntimeError(
            f"spresso needs the {' and '.join(SPRESSO_TSC_FLAGS)} CPU flags on x86_64, "
            f"and the CPU of {loader.name} lacks {', '.join(missing)}"
        )


def _host_lock(host: str) -> threading.Lock:
    with _PORTS_LOCK:
        return _HOST_LOCKS.setdefault(host, threading.Lock())


def port_is_free(loader, port: int) -> bool:
    """Give False when a process on the host of *loader* listens on *port*, such as the spresso of another run.

    Gives True when 'ss' cannot tell, so a host without it still serves metrics.
    """
    result = loader.remoter.run(f"ss -Htln 'sport = :{port}'", ignore_status=True, verbose=False)
    return not (result.ok and result.stdout.strip())


@contextlib.contextmanager
def metrics_port(loader) -> Iterator[int | None]:
    """Hold a free port of SPRESSO_METRICS_PORTS on the host of *loader* while the container runs.

    Gives None when all ports of the host are in use: the bench then serves no metrics.
    """
    host = loader.ip_address
    with _host_lock(host):
        in_use = _PORTS_IN_USE.setdefault(host, set())
        port = next((p for p in SPRESSO_METRICS_PORTS if p not in in_use and port_is_free(loader, p)), None)
        if port is not None:
            in_use.add(port)
    try:
        yield port
    finally:
        if port is not None:
            with _host_lock(host):
                _PORTS_IN_USE[host].discard(port)


class SpressoStressThread(LatteStressThread):
    """Runs a 'spresso' command in the image of the driver of 'spresso_driver'.

    *stress_cmd* becomes the Latte command line, which the 'latte' binary of the image runs. The
    events and the logs show it as the 'spresso' command. The thread reuses all of
    LatteStressThread and overrides its hooks only.
    """

    DOCKER_IMAGE_PARAM_NAME = "stress_image.spresso"
    STRESS_EVENT = SpressoStressEvent
    TOOL_NAME = "spresso"

    def __init__(self, *args, stress_cmd, **kwargs):
        super().__init__(*args, stress_cmd=to_latte_cmd(stress_cmd), **kwargs)

    @property
    def driver(self) -> str:
        return self.params.get("spresso_driver") or DEFAULT_SPRESSO_DRIVER

    @cached_property
    def docker_image_name(self):
        if not (image_template := self.params.get(self.DOCKER_IMAGE_PARAM_NAME)):
            return image_template
        return spresso_image(image_template, self.driver)

    @property
    def bpf_groups(self) -> str:
        return str(self.params.get("spresso_bpf") or "off")

    def event_cmd(self, stress_cmd: str) -> str:
        return to_spresso_cmd(stress_cmd)

    def log_name_prefix(self) -> str:
        return f"spresso-{self.driver}"

    def docker_opts(self) -> str:
        """The docker options that spresso needs on top of the Latte ones.

        The probes keep the events of the process ID that the bench reads from inside the
        container, and the kernel gives them host process IDs. So the container shares the PID
        namespace of the host. Without CAP_BPF and CAP_PERFMON the bench runs without the eBPF
        metrics.
        """
        opts = f"-e SPRESSO_BPF={shlex.quote(self.bpf_groups)}"
        if self.bpf_groups != "off":
            opts += " --pid=host --cap-add BPF --cap-add PERFMON"
        return opts

    @contextlib.contextmanager
    def extra_run_args(self, loader) -> Iterator[str]:
        """Yield the '--metrics-address' option of a run, and hold its port while the container runs.

        Only 'latte run' takes the option. Each container on a loader needs a port of its own.
        """
        if "latte run" not in self.stress_cmd:
            yield ""
            return
        with metrics_port(loader) as port:
            yield f" --metrics-address {f'0.0.0.0:{port}' if port else 'off'}"

    def check_loader(self, loader) -> None:
        check_tsc(loader)

    def report_version(self, cmd_runner, loader, stress_cmd: str) -> None:
        try:
            SpressoVersionReporter(
                driver=self.driver,
                runner=cmd_runner,
                command_prefix=stress_cmd.split("latte", maxsplit=1)[0],
                argus_client=loader.parent_cluster.test_config.argus_client(),
            ).report()
        except Exception:  # noqa: BLE001
            LOGGER.info("Failed to collect spresso version information", exc_info=True)
