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
# Copyright (c) 2023 ScyllaDB

import concurrent.futures
import contextlib
import logging
import os
import posixpath
import re
import shlex
import threading
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

from sdcm.loader import (
    LatteExporter,
    LatteHDRExporter,
    LatteKeyspaceHolder,
)
from sdcm.prometheus import nemesis_metrics_obj
from sdcm.provision.helpers.certificate import SCYLLA_SSL_CONF_DIR, TLSAssets
from sdcm.remote.libssh2_client.exceptions import Failure
from sdcm.reporting.tooling_reporter import LatteVersionReporter
from sdcm.sct_events import Severity
from sdcm.sct_events.loaders import LatteStressEvent
from sdcm.stress.base import DockerBasedStressThread
from sdcm.utils.common import get_sct_root_path
from sdcm.utils.docker_remote import RemoteDocker
from sdcm.utils.remote_logger import HDRHistogramFileLogger

LATTE_FN_NAME_RE = r"(?:-f|--function)[ =]([\w\s\d:,]+)|--functions[ =]([\w\s\d:,]+)"
LATTE_TAG_RE = r"--tag(?:\s+|=)([\w-]+(?:,[\w-]+)*)\b"
LOGGER = logging.getLogger(__name__)


def find_latte_fn_names(stress_cmd):
    fn_names = []
    matches = re.findall(LATTE_FN_NAME_RE, stress_cmd)
    for group in matches:
        for item in group:
            if not item.strip():
                continue
            # 'write:1,read:2'
            sub_items = item.split(",")
            for sub_item in sub_items:
                # 'write' and 'read'
                fn_names.append(sub_item.split(":")[0].strip())
    return fn_names


def find_latte_tags(stress_cmd):
    tags = []
    matches = re.findall(LATTE_TAG_RE, stress_cmd)
    for item in matches:
        if not item.strip():
            continue
        sub_items = item.split(",")
        for sub_item in sub_items:
            tags.append(sub_item.strip())
    return tags


def get_latte_operation_type(stress_cmd):
    write_found, counter_write, read_found, counter_read = False, False, False, False
    for fn in find_latte_fn_names(stress_cmd):
        if fn == "counter_write":
            counter_write = True
        elif fn == "counter_read":
            counter_read = True
        elif re.findall(r"(?:^|_)(write|insert|update|delete)(?:_|$)", fn):
            write_found = True
        elif re.findall(r"(?:^|_)(read|select|get|count|search)(?:_|$)", fn):
            read_found = True
        else:
            return "user"
    if write_found and not (counter_write or counter_read or read_found):
        return "write"
    elif read_found and not (counter_write or counter_read or write_found):
        return "read"
    elif counter_write and not (write_found or read_found or counter_read):
        return "counter_write"
    elif counter_read and not (write_found or read_found or counter_write):
        return "counter_read"
    else:
        return "mixed"


# What this run sent to loader hosts: (loader name, host path) -> (local path, size, mtime) of the
# file sent there. Only these count as sent -- a file an earlier run left on a host may hold anything.
_SENT_TO_LOADERS: dict[tuple[str, str], tuple[str, int, int]] = {}
_SEND_LOCKS: dict[tuple[str, str], threading.Lock] = {}
_LOADER_HOMES: dict[str, str] = {}
_LOADER_FILES_LOCK = threading.Lock()
# Keeps apart the runs (and test workers) that share a host and loader names -- a docker host, say.
_STAGING_RUN = uuid.uuid4().hex[:8]


def loader_path(loader, relative: str) -> str:
    """Where *relative* lives on *loader*'s host, under 'latte-staging/<run>/<loader name>' in its
    home.

    Docker loaders all run on one host; the loader name keeps their files apart. The home is
    resolved, not written as '$HOME': rsync sends the destination with '--secluded-args', so no
    remote shell expands it.
    """
    with _LOADER_FILES_LOCK:
        home = _LOADER_HOMES.get(loader.name)
    if home is None:
        home = loader.remoter.run("echo $HOME", verbose=False).stdout.strip()
        if not home.startswith("/"):
            raise RuntimeError(f"Cannot resolve the home directory on {loader.name}: got {home!r}")
        with _LOADER_FILES_LOCK:
            _LOADER_HOMES[loader.name] = home
    return posixpath.join(home, "latte-staging", _STAGING_RUN, loader.name, relative.lstrip("/"))


def _fingerprint(local_path: str) -> tuple[str, int, int]:
    stat = os.stat(local_path)
    return local_path, stat.st_size, stat.st_mtime_ns


def _send_lock(key: tuple[str, str]) -> threading.Lock:
    with _LOADER_FILES_LOCK:
        return _SEND_LOCKS.setdefault(key, threading.Lock())


def send_to_loader(loader, files: list[tuple[str, str]]) -> None:
    """Send '(local_path, host_path)' pairs to *loader*'s host, skipping a file this run already sent
    there unchanged.
    """
    pending = [
        (local_path, host_path)
        for local_path, host_path in files
        if _SENT_TO_LOADERS.get((loader.name, host_path)) != _fingerprint(local_path)
    ]
    if not pending:
        return
    parents = sorted({posixpath.dirname(host_path) for _, host_path in pending})
    loader.remoter.run(f"mkdir -p {' '.join(map(shlex.quote, parents))}", verbose=False)
    for local_path, host_path in pending:
        key = (loader.name, host_path)
        with _send_lock(key):
            fingerprint = _fingerprint(local_path)
            if _SENT_TO_LOADERS.get(key) == fingerprint:
                continue
            # One call per file: the local and agent runners take a single path, not a list.
            if not loader.remoter.send_files(local_path, host_path, verbose=False):
                raise RuntimeError(f"Failed to send {local_path} to {loader.name}:{host_path}")
            _SENT_TO_LOADERS[key] = fingerprint


def remove_from_loader(loader, host_paths: list[str]) -> None:
    """Remove staged files from *loader*'s host. Never raises: it runs from 'finally' blocks, where
    a dropped connection must not replace the outcome of the command it cleans up after.
    """
    for host_path in host_paths:
        _SENT_TO_LOADERS.pop((loader.name, host_path), None)
    try:
        loader.remoter.run(f"rm -f {' '.join(map(shlex.quote, host_paths))}", verbose=False, ignore_status=True)
    except Exception:  # noqa: BLE001
        LOGGER.warning("Could not remove %s from %s", host_paths, loader.name, exc_info=True)


def staged_file_path(loader, container_path: str) -> str:
    """Where an 'extra_files_to_stage' file for *container_path* lives on *loader*'s host."""
    return loader_path(loader, f"files{container_path}")


class HdrFile(NamedTuple):
    """The HDR file of one command: its name in the container, and its paths on the loader and the runner."""

    name: str
    remote_path: str
    local_path: str


class LatteStressThread(DockerBasedStressThread):
    """Runs a 'latte' command in a container of its own on a loader.

    A subclass that runs the same command line in another image overrides the hooks: STRESS_EVENT,
    TOOL_NAME, event_cmd(), log_name_prefix(), docker_opts(), extra_run_args(), check_loader() and
    report_version().
    """

    DOCKER_IMAGE_PARAM_NAME = "stress_image.latte"
    STRESS_EVENT = LatteStressEvent
    TOOL_NAME = "latte"
    SCHEMA_CMD_CALL_COUNTER = {}

    def __init__(self, *args, extra_files_to_stage=None, record_hdr=True, loader=None, **kwargs):
        """*extra_files_to_stage* is a list of '(local_path, container_path)' pairs only this
        invocation needs, such as a dataset shard: each is sent to the host of the loader the
        command runs on, mounted read-only at its container path and removed afterwards.

        *record_hdr* set to False skips the HDR histogram of this invocation even when
        'use_hdrhistogram' is on, for a command whose latency nobody reads.

        *loader* runs the command on that loader only, instead of the next one round-robin or all
        of them -- for a caller that sent its staged files to that loader ahead of the command.
        """
        super().__init__(*args, **kwargs)
        self.extra_files_to_stage: list[tuple[str, str]] = extra_files_to_stage or []
        self.record_hdr = record_hdr
        self.pinned_loader = loader
        for _, container_path in self.extra_files_to_stage:
            if not container_path.startswith("/"):
                raise ValueError(f"Container path {container_path!r} of a staged file is not absolute")
        # NOTE: a staged file's place on the host follows from its loader and container path, so two
        #       commands on one loader would share it and the first to finish would remove it.
        #       Round-robin runs a single command whatever 'stress_num' says.
        if self.extra_files_to_stage and self.stress_num > 1 and not self.round_robin:
            raise ValueError("Files are staged per loader, so 'extra_files_to_stage' needs stress_num=1")
        if self.extra_files_to_stage and "k8s" in self.params.get("cluster_backend"):
            raise ValueError("'extra_files_to_stage' mounts files from a loader's docker host, which k8s loaders lack")

    def configure_executer(self):
        if self.pinned_loader is None:
            super().configure_executer()
            return
        self.stress_num = 1
        self.loaders = [self.pinned_loader]
        self.max_workers = 1
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)

    def records_hdr(self) -> bool:
        # 'latte schema' takes no '--hdrfile'
        return self.record_hdr and bool(self.params.get("use_hdrhistogram")) and "latte schema" not in self.stress_cmd

    @contextlib.contextmanager
    def _staged_files(self, loader):
        """Put 'extra_files_to_stage' on *loader*'s host for the command, and yield the docker
        options mounting them. They are removed afterwards, whether the command ran or not.
        """
        if not self.extra_files_to_stage:
            yield ""
            return
        files = [(local, staged_file_path(loader, container)) for local, container in self.extra_files_to_stage]
        try:
            send_to_loader(loader, files)
            # 'z' relabels the file for SELinux loaders, like every other stress tool mount.
            yield "".join(
                " -v " + shlex.quote(f"{host_path}:{container_path}:ro,z")
                for (_, host_path), (_, container_path) in zip(files, self.extra_files_to_stage)
            )
        finally:
            remove_from_loader(loader, [host_path for _, host_path in files])

    def set_stress_operation(self, stress_cmd):
        return get_latte_operation_type(self.stress_cmd)

    def _script_name(self) -> str:
        return re.search(r"([/\w-]*\.rn)", self.stress_cmd).group(0)

    def _build_ssl_config(self, cmd_runner, loader):
        """Build SSL configuration flags and upload SSL files to the loader."""
        if not self.params["client_encrypt"]:
            return ""

        for ssl_file in loader.ssl_conf_dir.iterdir():
            if ssl_file.is_file():
                cmd_runner.send_files(str(ssl_file), str(SCYLLA_SSL_CONF_DIR / ssl_file.name), verbose=True)

        ssl_config = (
            f" --ssl --ssl-ca {SCYLLA_SSL_CONF_DIR}/{TLSAssets.CA_CERT} "
            f"--ssl-cert {SCYLLA_SSL_CONF_DIR}/{TLSAssets.CLIENT_CERT} "
            f"--ssl-key {SCYLLA_SSL_CONF_DIR}/{TLSAssets.CLIENT_KEY}"
        )

        if self.params["peer_verification"]:
            ssl_config += " --ssl-peer-verification"

        return ssl_config

    def _build_datacenter_rack_flags(self, loader):
        """Build --datacenter and --rack flags for topology-aware routing."""
        datacenter, rack = "", ""
        if self.params.get("rack_aware_loader"):
            rack_names = self.loader_set.get_rack_names_per_datacenter_and_rack_idx(db_nodes=self.node_list)
            if len(set(rack_names.values())) > 1:
                if loader_rack := rack_names.get((str(loader.region), str(loader.rack))):
                    rack = f"--rack {loader_rack} "
        if self.loader_set.test_config.MULTI_REGION or rack:
            # The datacenter name can be received from "nodetool status" output. It's possible for DB nodes only,
            # not for loader nodes. So call next function for DB nodes
            datacenter_name_per_region = self.loader_set.get_datacenter_name_per_region(db_nodes=self.node_list)
            if loader_dc := datacenter_name_per_region.get(loader.region):
                datacenter = f"--datacenter {loader_dc} "
            else:
                LOGGER.error(
                    "Not found datacenter for loader region '%s'. Datacenter per loader dict: %s",
                    loader.region,
                    datacenter_name_per_region,
                )
                if rack:
                    # NOTE: fail fast if we cannot find proper dc value when rack-awareness is enabled
                    raise RuntimeError(f"Could not find proper dc-pair for the loader rack value: {rack}")
        return datacenter, rack

    def _script_dir_mount(self, loader) -> str:
        """Send the top-level files of the rune script's directory to the loader host, and return the
        docker option mounting them where the command looks for the script.

        Every latte call gets a container of its own, so copying them into the container cost a
        transfer per file per call; on the host they are sent once, and again only if changed.
        """
        script_dir = Path(self._script_name()).parent
        host_dir = loader_path(loader, f"scripts/{script_dir}")
        files = sorted(path for path in (Path(get_sct_root_path()) / script_dir).iterdir() if path.is_file())
        send_to_loader(loader, [(str(path), f"{host_dir}/{path.name}") for path in files])
        return "-v " + shlex.quote(f"{host_dir}:/{str(script_dir).lstrip('/')}:ro,z")

    def build_stress_cmd(self, cmd_runner, loader, hosts):
        script_name = self._script_name()
        if script_name not in self.SCHEMA_CMD_CALL_COUNTER:
            self.SCHEMA_CMD_CALL_COUNTER[script_name] = 0

        ssl_config = self._build_ssl_config(cmd_runner, loader)

        auth_config = ""
        if credentials := self.loader_set.get_db_auth():
            auth_config = f" --user {credentials[0]} --password {credentials[1]}"

        datacenter, rack = self._build_datacenter_rack_flags(loader)

        custom_schema_params = ""
        if latte_schema_parameters := self.params["latte_schema_parameters"]:
            # NOTE: string parameters in latte must be wrapped into escaped double-quotes: foo="\"bar\""
            for k, v in latte_schema_parameters.items():
                processed_v = v
                try:
                    processed_v = int(v)
                except Exception:  # noqa: BLE001
                    if v not in ("true", "false"):
                        processed_v = r"\"%s\"" % v
                custom_schema_params += f" -P {k}={processed_v}"
        first_tag_or_op = (find_latte_tags(self.stress_cmd) or [self.stress_operation])[0]
        # NOTE: use superuser creds for the 'latte schema' cmd because test users will only be created with it.
        schema_cmd = f"latte schema {script_name} {ssl_config}{auth_config}{custom_schema_params} -- {hosts}"
        # NOTE: allow schema creation repetition for non-argus usages (unit and integration tests)
        if LatteStressThread.SCHEMA_CMD_CALL_COUNTER[script_name] < 1 or not self.params.get("enable_argus"):
            LOGGER.debug("Calling following 'latte schema' (tag: %s) cmd: %s", first_tag_or_op, schema_cmd)
            result = cmd_runner.run(cmd=schema_cmd, timeout=self.timeout, retry=0)
            try:
                LOGGER.debug(
                    "Output for 'latte schema' (tag: %s) cmd\nstdout: %s\nstderr: %s",
                    first_tag_or_op,
                    result.stdout,
                    result.stderr,
                )
            except Exception as e:  # noqa: BLE001
                LOGGER.error("Failed to print out the results of the `latte schema` command. e: %s", e)
            # NOTE: it should not require any locking because practically we have multiple seconds
            #       diff reaching this code out by different stress threads.
            LatteStressThread.SCHEMA_CMD_CALL_COUNTER[script_name] += 1
            tester = self.loader_set.test_config.tester_obj()
            if hasattr(tester, "run_post_latte_schema_cmd"):
                tester.run_post_latte_schema_cmd()
        else:
            LOGGER.debug("Skip calling following 'latte schema' (tag: %s) cmd: %s", first_tag_or_op, schema_cmd)

        # NOTE: set '--user' and '--password' params only if not defined explicitly
        if " --user" in self.stress_cmd and " --password" in self.stress_cmd:
            auth_config = ""
        # NOTE: 'latte schema' doesn't support '-q', but other subcommands (e.g. 'latte run') do.
        quiet_flag = "" if "latte schema" in self.stress_cmd else "-q "
        stress_cmd = f"{self.stress_cmd} {ssl_config}{auth_config}{custom_schema_params} {datacenter}{rack}{quiet_flag}"
        self.set_hdr_tags(self.stress_cmd)

        return stress_cmd

    def set_hdr_tags(self, stress_cmd):
        # NOTE: latte HDR histogram tags are constructed like "fn--foo" where 'foo' is a rune function name.
        #       There will be HDR tags for every rune function used in a stress command.
        self.hdr_tags = [f"fn--{fn_name}" for fn_name in find_latte_fn_names(stress_cmd)]

    @staticmethod
    def parse_final_output(result):
        """
        Parse latte final results to match what we get out of cassandra-stress
        latencies returned in milliseconds

        :param result: output of latte stats
        :return: dict
        """
        ops_regex = re.compile(r"\s*Throughput(.*?)\[op\/s\]\s*(?P<op_rate>\d*)\s")
        latency_99_regex = re.compile(r"\s* 99 \s*(?P<latency_99th_percentile>\d*\.\d*)\s")
        latency_mean_regex = re.compile(
            r"\s*(?:Mean resp\. time|Request latency)\s*(?:\[(ms|s)\])?\s*(?P<latency_mean>\d+\.\d+)"
        )

        output = {"latency 99th percentile": 0, "latency mean": 0, "op rate": 0}
        for line in result.stdout.split("SUMMARY STATS")[-1].splitlines():
            if match := ops_regex.match(line):
                output["op rate"] = match.groupdict()["op_rate"]
                continue
            if match := latency_99_regex.match(line):
                output["latency 99th percentile"] = float(match.groupdict()["latency_99th_percentile"])
                continue
            if match := latency_mean_regex.match(line):
                output["latency mean"] = float(match.groupdict()["latency_mean"])
                continue

        # output back to strings
        output = {k: str(v) for k, v in output.items()}
        return output

    def _run_stress(self, loader, loader_idx, cpu_idx):
        with contextlib.ExitStack() as staging:
            try:
                mounts = self._script_dir_mount(loader) + staging.enter_context(self._staged_files(loader))
            except Exception as exc:  # noqa: BLE001
                # Staging runs before the container starts, so outside the stress event. Reported as a
                # failed run, so that it stops the test the same way.
                return loader, {}, self._report_staging_failure(loader, exc)
            return self._run_container(loader, loader_idx, cpu_idx, mounts)

    def _report_staging_failure(self, loader, exc: Exception) -> LatteStressEvent:
        with self.STRESS_EVENT(node=loader, stress_cmd=self.event_cmd(self.stress_cmd)) as stress_event:
            self.configure_event_on_failure(stress_event=stress_event, exc=exc)
        return stress_event

    def event_cmd(self, stress_cmd: str) -> str:
        """Give the command that the events and the logs show for *stress_cmd*."""
        return stress_cmd

    def log_name_prefix(self) -> str:
        return self.TOOL_NAME

    def docker_opts(self) -> str:
        """Give the docker options that the tool needs on top of the common ones."""
        return ""

    @contextlib.contextmanager
    def extra_run_args(self, loader) -> Iterator[str]:
        """Yield the options that the tool adds to the command on *loader*, and hold what they need while it runs."""
        yield ""

    def check_loader(self, loader) -> None:
        """Raise when *loader* cannot run the tool. Runs inside the stress event."""

    def report_version(self, cmd_runner, loader, stress_cmd: str) -> None:
        try:
            LatteVersionReporter(
                runner=cmd_runner,
                command_prefix=stress_cmd.split("latte", maxsplit=1)[0],
                argus_client=loader.parent_cluster.test_config.argus_client(),
            ).report()
        except Exception:  # noqa: BLE001
            LOGGER.info("Failed to collect %s version information", self.TOOL_NAME, exc_info=True)

    def local_log_file(self, loader, loader_idx, cpu_idx) -> str:
        """Give the path of the local log of the command, named after the first tag or operation."""
        os.makedirs(loader.logdir, exist_ok=True)
        first_tag_or_op = "-" + (find_latte_tags(self.stress_cmd) or [self.stress_operation])[0]
        log_file_name = os.path.join(
            loader.logdir, f"{self.log_name_prefix()}{first_tag_or_op}-l{loader_idx}-c{cpu_idx}-{uuid.uuid4()}.log"
        )
        LOGGER.debug("%s local log: %s", self.TOOL_NAME, log_file_name)
        return log_file_name

    def hdr_file(self, loader, loader_idx, cpu_idx) -> HdrFile:
        """Create the HDR file on the loader, so docker mounts a file and not a new directory."""
        # TODO: fix usage of the "$HOME". Code works when home is "/". It will fail for non-root.
        log_id = self._build_log_file_id(loader_idx, cpu_idx, "")
        name = f"hdrh-{self.TOOL_NAME}-{self.stress_operation}-{log_id}.hdr"
        loader.remoter.run(f"touch $HOME/{name}", ignore_status=False, verbose=False)
        remote_path = loader.remoter.run(f"realpath $HOME/{name}", ignore_status=False, verbose=False).stdout.strip()
        return HdrFile(name=name, remote_path=remote_path, local_path=os.path.join(loader.logdir, name))

    def start_container(self, loader, cpu_idx, mounts: str, hdr_file: HdrFile) -> RemoteDocker:
        """Start the container that the commands run in. Leaving the returned context removes it."""
        cpu_options = f'--cpuset-cpus="{cpu_idx}"' if self.stress_num > 1 else ""
        tool_opts = f"{opts} " if (opts := self.docker_opts()) else ""
        return RemoteDocker(
            loader,
            self.docker_image_name,
            command_line="-c 'tail -f /dev/null'",
            extra_docker_opts=(
                "--network=host "
                "--security-opt seccomp=unconfined "
                f"{tool_opts}"
                f"--entrypoint /bin/bash {cpu_options} --label shell_marker={self.shell_marker}"
                f" -v {hdr_file.remote_path}:/{hdr_file.name}:z"
                # The script path in the command is relative, so it resolves against the workdir.
                f" --workdir / {mounts}"
            ),
        )

    def hdr_logger(self, loader, hdr_file: HdrFile):
        """Start to copy the HDR file to the runner before the command starts, so no early record is lost.

        With dozens of commands on one runner, a command can start before its HDR file is read.
        """
        if not self.records_hdr():
            return contextlib.nullcontext()
        logger = HDRHistogramFileLogger(
            node=loader, remote_log_file=hdr_file.remote_path, target_log_file=hdr_file.local_path
        )
        logger.start()
        return logger

    def exporters(self, loader, loader_idx, cpu_idx, log_file_name: str, hdr_file: HdrFile) -> contextlib.ExitStack:
        """Export the metrics of the log and of the HDR file to the Prometheus of the runner while the command runs."""
        keyspace_holder = LatteKeyspaceHolder()
        stack = contextlib.ExitStack()
        stack.enter_context(
            LatteExporter(
                keyspace=keyspace_holder,
                instance_name=loader.ip_address,
                metrics=nemesis_metrics_obj(),
                stress_operation=self.stress_operation,
                stress_log_filename=log_file_name,
                loader_idx=loader_idx,
                cpu_idx=cpu_idx,
            )
        )
        stack.enter_context(
            LatteHDRExporter(
                keyspace=keyspace_holder,
                instance_name=loader.ip_address,
                hdr_tags=self.hdr_tags,
                metrics=nemesis_metrics_obj(),
                stress_operation=self.stress_operation,
                stress_log_filename=hdr_file.local_path,
                loader_idx=loader_idx,
                cpu_idx=cpu_idx,
            )
        )
        return stack

    def full_stress_cmd(self, cmd_runner, loader, hosts: str, extra_args: str, hdr_file: HdrFile) -> str:
        """Build the command line that the container runs. 'latte schema' runs here, on the first call per script."""
        stress_cmd = self.build_stress_cmd(cmd_runner, loader, hosts) + extra_args
        if self.records_hdr():
            stress_cmd += f" --hdrfile={hdr_file.name}"
        return stress_cmd + f" -- {hosts} "

    def _run_container(self, loader, loader_idx, cpu_idx, mounts):
        log_file_name = self.local_log_file(loader, loader_idx, cpu_idx)
        hdr_file = self.hdr_file(loader, loader_idx, cpu_idx)
        cmd_runner = self.start_container(loader, cpu_idx, mounts, hdr_file)
        hosts = " ".join([i.cql_address for i in self.node_list])
        result = {}
        with (
            cmd_runner,
            self.extra_run_args(loader) as extra_args,
            self.STRESS_EVENT(
                node=loader, stress_cmd=self.event_cmd(self.stress_cmd), log_file_name=log_file_name
            ) as stress_event,
        ):
            # Everything that can fail runs inside the event, so a failure reaches the event and
            # the 'with' above removes the container.
            try:
                self.check_loader(loader)
                stress_cmd = self.full_stress_cmd(cmd_runner, loader, hosts, extra_args, hdr_file)
                stress_event.stress_cmd = self.event_cmd(stress_cmd)
                self.report_version(cmd_runner, loader, stress_cmd)
                LOGGER.debug("running: %s", stress_cmd)
                with (
                    self.hdr_logger(loader, hdr_file),
                    self.exporters(loader, loader_idx, cpu_idx, log_file_name, hdr_file),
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

    def configure_event_on_failure(self, stress_event: LatteStressEvent, exc: Exception | Failure):
        error_msg = format_stress_cmd_error(exc)
        if (hasattr(exc, "result") and exc.result.failed) and exc.result.exited == 137:
            error_msg = f"Stress killed by test/teardown\n{error_msg}"
            stress_event.severity = Severity.WARNING
        elif self.stop_test_on_failure:
            stress_event.severity = Severity.CRITICAL
        else:
            stress_event.severity = Severity.ERROR
        stress_event.add_error(errors=[error_msg])


def format_stress_cmd_error(exc: Exception) -> str:
    """Format nicely the exception from a stress command failure."""
    if hasattr(exc, "result") and exc.result.failed:
        # NOTE: print only last 2 lines in common case or whole 'panic' message
        last_n_lines, line_index = exc.result.stderr.splitlines()[-30:], -2
        for current_line_index, line in enumerate(last_n_lines):
            if "panicked at" in line:
                line_index = current_line_index
                break
        message = "\n".join(last_n_lines[line_index:])
        return f"Stress command completed with bad status {exc.result.exited}: {message}"
    return f"Stress command execution failed with: {exc}"
