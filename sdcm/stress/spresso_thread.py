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
import os
import re
import shlex
import threading
import uuid
from collections.abc import Iterator
from functools import cached_property

from sdcm.loader import LatteExporter, LatteHDRExporter, LatteKeyspaceHolder
from sdcm.prometheus import nemesis_metrics_obj
from sdcm.reporting.tooling_reporter import SpressoVersionReporter
from sdcm.sct_events.loaders import SpressoStressEvent
from sdcm.stress.latte_thread import LatteStressThread, find_latte_tags
from sdcm.utils.docker_remote import RemoteDocker
from sdcm.utils.remote_logger import HDRHistogramFileLogger

LOGGER = logging.getLogger(__name__)

SPRESSO_CMD_RE = re.compile(r"^\s*spresso\b")
SPRESSO_DRIVERS = ("rust", "gocql", "java")
DEFAULT_SPRESSO_DRIVER = "rust"

# The ports of the Prometheus endpoint of each spresso container on a loader. The monitor scrapes
# all of them. Port 9190, the default of spresso, stays out of the range: a 'latte schema' call
# binds it when free, and a run that asked for it would then fail to start.
SPRESSO_METRICS_PORTS = tuple(range(9191, 9199))

_PORTS_IN_USE: dict[str, set[int]] = {}
_PORTS_LOCK = threading.Lock()

# On x86_64 spresso reads the time from the TSC, and it stops at start when the TSC rate can change.
SPRESSO_TSC_FLAGS = ("constant_tsc", "nonstop_tsc")
# The TSC flags that each checked loader lacks, by loader name.
_MISSING_TSC_FLAGS: dict[str, tuple[str, ...]] = {}


def to_latte_cmd(stress_cmd: str) -> str:
    """Give the Latte command line of a 'spresso' stress command."""
    return SPRESSO_CMD_RE.sub("latte", stress_cmd, count=1)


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


@contextlib.contextmanager
def metrics_port(loader_name: str) -> Iterator[int | None]:
    """Hold a free port of SPRESSO_METRICS_PORTS on the loader while the container runs.

    Gives None when all ports of the loader are in use: the bench then serves no metrics.
    """
    with _PORTS_LOCK:
        in_use = _PORTS_IN_USE.setdefault(loader_name, set())
        port = next((p for p in SPRESSO_METRICS_PORTS if p not in in_use), None)
        if port is not None:
            in_use.add(port)
    try:
        yield port
    finally:
        if port is not None:
            with _PORTS_LOCK:
                _PORTS_IN_USE[loader_name].discard(port)


class SpressoStressThread(LatteStressThread):
    """Runs a 'spresso' command in the image of the driver of 'spresso_driver'.

    *spresso_cmd* keeps the 'spresso' command for the events and the logs. *stress_cmd* is its
    Latte command line, which the 'latte' binary of the image runs.
    """

    DOCKER_IMAGE_PARAM_NAME = "stress_image.spresso"

    def __init__(self, *args, stress_cmd, **kwargs):
        self.spresso_cmd = stress_cmd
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

    def _run_container(self, loader, loader_idx, cpu_idx, mounts):
        with metrics_port(loader.name) as port:
            return self._run_spresso_container(loader, loader_idx, cpu_idx, mounts, port)

    def _report_staging_failure(self, loader, exc: Exception) -> SpressoStressEvent:
        with SpressoStressEvent(node=loader, stress_cmd=self.spresso_cmd) as stress_event:
            self.configure_event_on_failure(stress_event=stress_event, exc=exc)
        return stress_event

    def _report_version(self, cmd_runner, loader, stress_cmd):
        try:
            SpressoVersionReporter(
                driver=self.driver,
                runner=cmd_runner,
                command_prefix=stress_cmd.split("latte", maxsplit=1)[0],
                argus_client=loader.parent_cluster.test_config.argus_client(),
            ).report()
        except Exception:  # noqa: BLE001
            LOGGER.info("Failed to collect spresso version information", exc_info=True)

    def _run_spresso_container(self, loader, loader_idx, cpu_idx, mounts, port):  # noqa: PLR0914
        cpu_options = ""
        if self.stress_num > 1:
            cpu_options = f'--cpuset-cpus="{cpu_idx}"'

        os.makedirs(loader.logdir, exist_ok=True)

        first_tag_or_op = "-" + (find_latte_tags(self.stress_cmd) or [self.stress_operation])[0]
        log_file_name = os.path.join(
            loader.logdir,
            f"spresso-{self.driver}{first_tag_or_op}-l{loader_idx}-c{cpu_idx}-{uuid.uuid4()}.log",
        )
        LOGGER.debug("spresso local log: %s", log_file_name)

        log_id = self._build_log_file_id(loader_idx, cpu_idx, "")
        remote_hdr_file_name = f"hdrh-spresso-{self.stress_operation}-{log_id}.hdr"
        local_hdr_file_name = os.path.join(loader.logdir, remote_hdr_file_name)
        LOGGER.debug("spresso HDR local file %s", local_hdr_file_name)

        loader.remoter.run(f"touch $HOME/{remote_hdr_file_name}", ignore_status=False, verbose=False)
        remote_hdr_file_name_full_path = loader.remoter.run(
            f"realpath $HOME/{remote_hdr_file_name}", ignore_status=False, verbose=False
        ).stdout.strip()
        cmd_runner = cleanup_context = RemoteDocker(
            loader,
            self.docker_image_name,
            command_line="-c 'tail -f /dev/null'",
            extra_docker_opts=(
                "--network=host "
                "--security-opt seccomp=unconfined "
                f"{self.docker_opts()} "
                f"--entrypoint /bin/bash {cpu_options} --label shell_marker={self.shell_marker}"
                f" -v {remote_hdr_file_name_full_path}:/{remote_hdr_file_name}:z"
                # The script path in the command is relative, so it resolves against the workdir.
                f" --workdir / {mounts}"
            ),
        )
        hosts = " ".join([i.cql_address for i in self.node_list])
        result, keyspace_holder = {}, LatteKeyspaceHolder()
        with (
            cleanup_context,
            SpressoStressEvent(node=loader, stress_cmd=self.spresso_cmd, log_file_name=log_file_name) as stress_event,
        ):
            try:
                check_tsc(loader)
                stress_cmd = self.build_stress_cmd(cmd_runner, loader, hosts)
                if "latte run" in stress_cmd:
                    stress_cmd += f" --metrics-address {f'0.0.0.0:{port}' if port else 'off'}"
                if self.records_hdr():
                    stress_cmd += f" --hdrfile={remote_hdr_file_name}"
                stress_cmd += f" -- {hosts} "
                stress_event.stress_cmd = stress_cmd
                self._report_version(cmd_runner, loader, stress_cmd)

                if self.records_hdr():
                    hdrh_logger_context = HDRHistogramFileLogger(
                        node=loader,
                        remote_log_file=remote_hdr_file_name_full_path,
                        target_log_file=local_hdr_file_name,
                    )
                    # Start to read before the command starts, so no early HDR record is lost.
                    hdrh_logger_context.start()
                else:
                    hdrh_logger_context = contextlib.nullcontext()

                LOGGER.debug("running spresso with the %s driver: %s", self.driver, stress_cmd)
                with (
                    hdrh_logger_context,
                    LatteExporter(
                        keyspace=keyspace_holder,
                        instance_name=loader.ip_address,
                        metrics=nemesis_metrics_obj(),
                        stress_operation=self.stress_operation,
                        stress_log_filename=log_file_name,
                        loader_idx=loader_idx,
                        cpu_idx=cpu_idx,
                    ),
                    LatteHDRExporter(
                        keyspace=keyspace_holder,
                        instance_name=loader.ip_address,
                        hdr_tags=self.hdr_tags,
                        metrics=nemesis_metrics_obj(),
                        stress_operation=self.stress_operation,
                        stress_log_filename=local_hdr_file_name,
                        loader_idx=loader_idx,
                        cpu_idx=cpu_idx,
                    ),
                ):
                    result = cmd_runner.run(
                        cmd=stress_cmd,
                        timeout=self.timeout + self.shutdown_timeout,
                        log_file=log_file_name,
                        retry=0,
                        timestamp_logs=True,
                    )
                    result = self.parse_final_output(result)
            except Exception as exc:  # noqa: BLE001
                self.configure_event_on_failure(stress_event=stress_event, exc=exc)

        return loader, result, stress_event
