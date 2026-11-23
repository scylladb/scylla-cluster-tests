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
# Copyright (c) 2020 ScyllaDB

import datetime
import fnmatch
import json
import logging
import os
import re
import shutil
import tempfile
import time
import traceback
import urllib.parse
from collections import OrderedDict
from contextvars import ContextVar
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import List, Optional, Tuple

import requests
from invoke.exceptions import Failure as InvokeFailure
from invoke.exceptions import UnexpectedExit
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import sdcm.monitorstack.ui as monitoring_ui
from sdcm.db_stats import PrometheusDBStats
from sdcm.keystore import KeyStore
from sdcm.localhost import LocalHost
from sdcm.paths import (
    SCYLLA_MANAGER_AGENT_YAML_PATH,
    SCYLLA_MANAGER_YAML_PATH,
    SCYLLA_PROPERTIES_PATH,
    SCYLLA_YAML_PATH,
)
from sdcm.provision import provisioner_factory
from sdcm.provision.network_configuration import ssh_connection_ip_type
from sdcm.provision.provisioner import ProvisionerError
from sdcm.remote import LocalCmdRunner, RemoteCmdRunnerBase
from sdcm.remote.libssh2_client import UnexpectedExit as Libssh2_UnexpectedExit
from sdcm.remote.libssh2_client.exceptions import Failure as Libssh2_Failure
from sdcm.sct_events.events_device import EVENTS_LOG_DIR, RAW_EVENTS_LOG
from sdcm.test_config import TestConfig
from sdcm.utils.aws_ssm_runner import SSMCommandRunner
from sdcm.utils.baremetal_hosts import host_ssh_address
from sdcm.utils.common import (
    S3Storage,
    create_remote_storage_dir,
    filter_aws_instances_by_type,
    filter_gce_instances_by_type,
    gce_meta_to_dict,
    get_sct_root_path,
    get_testrun_dir,
    list_instances_aws,
    list_instances_gce,
    normalize_ipv6_url,
    remove_files,
    search_test_id_in_latest,
)
from sdcm.utils.context_managers import environment
from sdcm.utils.decorators import retrying
from sdcm.utils.distro import Distro
from sdcm.utils.docker_utils import get_docker_bridge_gateway
from sdcm.utils.gce_utils import gce_private_addresses, gce_public_addresses
from sdcm.utils.grafana_api import GRAFANA_ANNOTATIONS_API_PATH, GRAFANA_SEARCH_API_PATH
from sdcm.utils.k8s import KubernetesOps
from sdcm.utils.oob_runner import ProvisionerCommandRunner, oob_runner_for
from sdcm.utils.parallel_object import ParallelObject
from sdcm.utils.s3_remote_uploader import upload_remote_files_directly_to_s3
from sdcm.xcloud.api_client import ScyllaCloudAPIClient

LOGGER = logging.getLogger(__name__)

# per-node budget when logs may come through Run Command: ~3 minutes per log on Azure
OOB_COLLECT_TIMEOUT = 1800
# Run Command is slow (Azure: 20-40s per call), so without SSH only the logs that tell why the
# node never came up go through it. A DB node has ~30 command logs that would take ~40 minutes.
RUN_COMMAND_LOGS = ("system.log", "cloud-init-output.log", "cloud-init.log")

# SSH state of the node whose logs this thread collects, checked once per node:
# on a node without SSH each is_up() waits 30s, and every log entity used to ask again.
_NODE_SSH_UP: ContextVar[bool | None] = ContextVar("node_ssh_up", default=None)


def _node_ssh_up(node) -> bool:
    if (ssh_up := _NODE_SSH_UP.get()) is None:
        ssh_up = node.remoter.is_up()
    return ssh_up


def _create_retry_session(retries: int = 3) -> requests.Session:
    retry_strategy = Retry(
        total=retries,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["HEAD", "GET", "PUT", "DELETE", "OPTIONS", "TRACE", "POST"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class CollectingNode:
    logdir = None

    def __init__(
        self, name, ssh_login_info=None, instance=None, global_ip=None, grafana_ip=None, tags=None, logdir=None
    ):
        if logdir:
            self.logdir = logdir
        self._containers = {}
        self.name = name
        if ssh_login_info is None:
            self.remoter = LocalCmdRunner()
        else:
            self.remoter = RemoteCmdRunnerBase.create_remoter(**ssh_login_info)
        self.ssh_login_info = ssh_login_info
        self._instance = instance
        self.external_address = global_ip
        if grafana_ip is None:
            self.grafana_address = global_ip
        else:
            self.grafana_address = grafana_ip
        self.tags = {
            **(tags or {}),
            "Name": self.name,
        }

    @cached_property
    def distro(self):
        LOGGER.debug("Trying to detect Linux distribution...")
        _distro = Distro.from_os_release(self.remoter.run("cat /etc/os-release", ignore_status=True, retry=5).stdout)
        LOGGER.info("Detected Linux distribution: %s", _distro.name)
        return _distro

    @cached_property
    def is_aws(self) -> bool:
        return isinstance(self._instance, dict) and self._instance.get("InstanceId") is not None

    @cached_property
    def oob_runner(self) -> SSMCommandRunner | ProvisionerCommandRunner | None:
        if self.is_aws:
            region = self._instance.get("Placement").get("AvailabilityZone")[:-1]
            return SSMCommandRunner(region_name=region, instance_id=self._instance.get("InstanceId"))
        return oob_runner_for(self._instance)

    @retrying(
        n=30,
        sleep_time=15,
        allowed_exceptions=(
            UnexpectedExit,
            Libssh2_UnexpectedExit,
        ),
    )
    def install_package(self, package_name: str, package_version: str = None, ignore_status: bool = False) -> None:
        if self.distro.is_rhel_like:
            pkg_cmd = "yum"
            package_name = f"{package_name}-{package_version}*" if package_version else package_name
        elif self.distro.is_sles:
            pkg_cmd = "zypper"
            package_name = f"{package_name}-{package_version}" if package_version else package_name
        else:
            pkg_cmd = (
                "DEBIAN_FRONTEND=noninteractive apt-get "
                '-o DPkg::Lock::Timeout=120 -o Dpkg::Options::="--force-confold" -o Dpkg::Options::="--force-confdef"'
            )
            version_prefix = f"={package_version}*" if package_version else ""
            if version_prefix:
                # get versioned dependencies as apt always get's the latest version which are not compatible
                result = self.remoter.run(
                    f'apt-cache depends --recurse {package_name}{version_prefix} | grep {package_name} | grep Depends | cut -d ":" -f 2',
                    ignore_status=ignore_status,
                )
                packages_to_install = [
                    f"{pkg}{version_prefix}" for pkg in [package_name] + list(set(result.stdout.splitlines()))
                ]
                package_name = " ".join(packages_to_install)
        self.remoter.sudo(f"{pkg_cmd} install -y {package_name}", ignore_status=ignore_status)


class PrometheusSnapshotErrorException(Exception):
    pass


class BaseLogEntity:
    """Base class for log entity

    LogEntity any file, command, operation, complex actions
    which require to be logged, stored locally, uploaded to
    S3 storage
    """

    collect_timeout = 300
    _params = {}

    def __init__(self, name, command="", search_locally=False, collect_from_parent=False):
        """
        collect_from_parent: relevant for cluster:
                           - there are logs of every node
                           - there are logs that relevant for whole cluster
                           If this parameter is True - collect logs on cluster level (cluster folder), not under node folder
        """
        self.name = name
        self.cmd = command
        self.search_locally = search_locally
        self.collect_from_parent = collect_from_parent

    def set_params(self, params):
        self._params = params

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None):
        raise Exception("Should be implemented in child class")


class BaseMonitoringEntity(BaseLogEntity):
    def get_monitoring_base_dir(self, node):
        # Avoid cyclic dependencies
        if hasattr(node, "parent_cluster") and node.parent_cluster:
            return node.parent_cluster.monitor_install_path_base
        return self.get_monitoring_stack(self._params.get("cluster_backend")).get_monitor_install_path_base(node)

    @staticmethod
    def get_monitoring_stack(backend):
        if backend == "aws":
            from sdcm.cluster_aws import MonitorSetAWS  # noqa: PLC0415

            return MonitorSetAWS
        elif backend == "docker":
            from sdcm.cluster_docker import MonitorSetDocker  # noqa: PLC0415

            return MonitorSetDocker
        elif backend == "gce":
            from sdcm.cluster_gce import MonitorSetGCE  # noqa: PLC0415

            return MonitorSetGCE
        elif backend == "baremetal":
            from sdcm.cluster_baremetal import MonitorSetPhysical  # noqa: PLC0415

            return MonitorSetPhysical
        from sdcm.cluster import BaseMonitorSet  # noqa: PLC0415

        return BaseMonitorSet

    def get_monitoring_version(self, node):
        try:
            basedir = self.get_monitoring_base_dir(node)
            result = node.remoter.run(
                rf"ls {basedir} | grep 'scylla-monitoring-src\|scylla-grafana-monitoring-scylla-monitoring'",
                ignore_status=True,
                verbose=False,
            )
            name = result.stdout.strip()
            if not name:
                LOGGER.error("Dir with scylla monitoring stack was not found")
                return None, None, None
            result = node.remoter.run(f"cat {basedir}/{name}/monitor_version", ignore_status=True, verbose=False)
        except Exception as details:  # noqa: BLE001
            LOGGER.error("Failed to get monitoring version: %s", details)
            return None, None, None

        try:
            monitor_version, scylla_version = result.stdout.strip().split(":")[:2]
        except ValueError:
            monitor_version = None
            scylla_version = None
        return name, monitor_version, scylla_version


class CommandLog(BaseLogEntity):
    """Command to get log and save output result to file on remote host

    CommandLog which allow to save the output (usually log output)
    to file. The log output should be produced by the command

    Extends:
        BaseLogEntity
    """

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None) -> Optional[str]:
        if not node or not node.remoter or remote_dst is None:
            return None

        remote_logfile, is_file_remote = LogCollector.collect_log_remotely(
            node=node, cmd=self.cmd, log_filename=os.path.join(remote_dst, self.name)
        )
        if not remote_logfile:
            LOGGER.warning(
                "Nothing to collect. Command '%s' did not prepare log file on remote host '%s'", self.cmd, node.name
            )
            return None
        local_path = Path(local_dst) / Path(remote_logfile).name
        if is_file_remote:
            LogCollector.receive_log(
                node=node, remote_log_path=remote_logfile, local_dir=local_dst, timeout=self.collect_timeout
            )
        else:
            # copy locally
            shutil.copyfile(remote_logfile, str(local_path))
        return str(local_path)


class FileLog(CommandLog):
    """Log File Entinty

    Allow to find log file locally first, if it have not
    found
    Run command to collect log data remotely if command provided

    Extends:
        CommandLogEntity
    """

    @staticmethod
    def find_local_files(search_in_dir, search_pattern, except_patterns="collected_logs"):
        local_files = []
        for root, _, files in os.walk(search_in_dir):
            for f in files:
                full_path = os.path.join(root, f)
                if except_patterns in full_path:
                    continue
                if full_path.endswith(search_pattern) or fnmatch.fnmatch(full_path, f"*{search_pattern}"):
                    if os.path.islink(full_path):
                        full_path = os.path.realpath(full_path)
                    local_files.append(full_path)
        return local_files

    @staticmethod
    def find_on_builder(builder, file_name, search_in_dir="/"):
        result = builder.remoter.run("find {search_in_dir} -name {file_name}".format(**locals()), ignore_status=True)
        if not result.exited and not result.stderr:
            path = result.stdout.strip()
        else:
            path = None

        return path

    def _is_file_collected(self, local_dst):
        for collected_file in os.listdir(local_dst):
            if self.name in collected_file or fnmatch.fnmatch(collected_file, f"*{self.name}"):
                return True
        return False

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None):
        os.makedirs(local_dst, exist_ok=True)
        if self.search_locally and local_search_path:
            search_pattern = self.name if not node else f"{node.name}/{self.name}"
            local_logfiles = self.find_local_files(local_search_path, search_pattern)
            for logfile in local_logfiles:
                shutil.copy(src=logfile, dst=local_dst)

        if self.cmd and not self._is_file_collected(local_dst):
            super().collect(node, local_dst, remote_dst)

        return local_dst

    def collect_from_builder(self, builder, local_dst, search_in_dir) -> None:
        if file_path := self.find_on_builder(builder, self.name, search_in_dir):
            builder.remoter.receive_files(file_path, local_dst, timeout=self.collect_timeout)


class DirLog(FileLog):
    """Get files that match provided filter keeping their dir placement the same.

    It is useful when you want to copy whole dir with lots of files,
    which could have dynamic names.

    Usage example:
         DirLog(name='some-dir-name-with-files/*', search_locally=True)
    """

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None):
        os.makedirs(local_dst, exist_ok=True)
        dst_logfiles = []
        if self.search_locally and local_search_path:
            local_logfiles = self.find_local_files(local_search_path, self.name)
            for logfile in local_logfiles:
                relative_path = logfile.split(local_search_path)[-1]
                if relative_path[0] == "/":
                    relative_path = relative_path[1:]
                current_dst = Path(local_dst) / relative_path
                os.makedirs(str(current_dst).rsplit("/", 1)[0], exist_ok=True)
                shutil.copy(src=logfile, dst=current_dst)
                dst_logfiles.append(str(current_dst))
        return dst_logfiles

    def collect_from_builder(self, builder, local_dst, search_in_dir) -> None:
        # TODO: implement it to be able to gather whole dirs on remote nodes
        LOGGER.warning(
            "'DirLog' class doesn't support 'collect_from_builder' method. "
            "It is to be implemented. Ignoring gathering following logs: '%s'",
            self.name,
        )


class RemoteDirArchiveLog(BaseLogEntity):
    """Archive a directory that lives on the remote node and fetch the archive.

    Neither of the other entities can do this: `DirLog` only copies directories that
    are already on the local side, and `CommandLog` cannot carry a binary payload,
    since `collect_log_remotely()` merges stderr into the output file. The archiving
    runs under sudo, so a directory written by a root-owned service can be collected.

    Usage example:
        RemoteDirArchiveLog(name="perf-data", remote_dir="/var/log/scylla-perf")
    """

    collect_timeout = 600

    def __init__(self, name: str, remote_dir: str, **kwargs):
        super().__init__(name=name, **kwargs)
        self.remote_dir = remote_dir.rstrip("/")

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None) -> Optional[str]:
        if not node or not node.remoter or remote_dst is None:
            return None

        # one root command tells both whether there is anything to collect and how much: `find`
        # fails on a missing directory and prints nothing for an empty one, which is the normal
        # state of a node where the service never ran (the package creates the directory)
        listing = node.remoter.sudo(
            f"find '{self.remote_dir}' -type f -printf '%s\\n'", ignore_status=True, verbose=False
        )
        sizes = [int(size) for size in listing.stdout.split()] if listing.ok else []
        if not sizes:
            LOGGER.debug("Nothing to collect: `%s' is missing or empty on %s", self.remote_dir, node.name)
            return None
        LOGGER.info(
            "Collecting `%s' from %s (%d files, %.1f MiB)",
            self.remote_dir,
            node.name,
            len(sizes),
            sum(sizes) / 2**20,
        )

        # the archive goes to the node's remote storage dir: the login user cannot write
        # next to the source, and the source itself is owned by root
        archive = LogCollector.archive_log_remotely(
            node=node,
            log_filename=self.remote_dir,
            archive_name=self.name,
            archive_dst=remote_dst,
            use_sudo=True,
        )
        if not archive:
            return None

        LogCollector.receive_log(node=node, remote_log_path=archive, local_dir=local_dst, timeout=self.collect_timeout)
        return str(Path(local_dst) / os.path.basename(archive))


class PrometheusSnapshots(BaseMonitoringEntity):
    """Get Prometheus snapshot entity

    Specific for Prometheus Log entity which allow to
    collect Prometheus snapshot or data dir

    Extends:
        BaseLogEntity
    """

    monitoring_data_dir_name = "scylla-monitoring-data"
    collect_timeout = 3000

    def __init__(self, *args, **kwargs):
        self.monitoring_data_dir = kwargs.pop("monitoring_data_dir", None)
        super().__init__(*args, **kwargs)

        self.current_datetime = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")

    @retrying(
        n=3,
        sleep_time=10,
        allowed_exceptions=(PrometheusSnapshotErrorException, Exception),
        message="Create prometheus snapshot",
    )
    def create_prometheus_snapshot(self, node):
        prometheus_client = PrometheusDBStats(host=node.external_address)
        result = prometheus_client.create_snapshot()
        if result and "success" in result["status"]:
            snapshot_dir = os.path.join(self.monitoring_data_dir, "snapshots", result["data"]["name"])
            return snapshot_dir
        else:
            raise PrometheusSnapshotErrorException(result)

    def get_prometheus_snapshot_remote(self, node) -> Optional[str]:
        try:
            snapshot_dir = self.create_prometheus_snapshot(node)
        except (PrometheusSnapshotErrorException, Exception) as details:  # noqa: BLE001
            LOGGER.warning("Create prometheus snapshot failed %s.\nUse prometheus data directory", details)
            node.remoter.run("docker stop aprom", ignore_status=True)
            snapshot_dir = self.monitoring_data_dir

        LOGGER.info(snapshot_dir)
        archive_logfile = LogCollector.archive_log_remotely(node, snapshot_dir, f"{self.name}_{self.current_datetime}")
        node.remoter.run("docker start aprom", ignore_status=True)

        if not archive_logfile:
            return None

        LOGGER.info(archive_logfile)
        return archive_logfile

    def setup_monitor_data_dir(self, node):
        if self.monitoring_data_dir:
            return
        base_dir = self.get_monitoring_base_dir(node)
        self.monitoring_data_dir = os.path.join(base_dir, self.monitoring_data_dir_name)

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None) -> Optional[str]:
        # Skip if no monitor nodes configured - no point collecting monitoring data
        if not sum(self._params.get("n_monitor_nodes")):
            LOGGER.info("Skipping Prometheus snapshot collection - no monitor nodes configured (n_monitor_nodes=0)")
            return None
        self.setup_monitor_data_dir(node)
        if remote_snapshot_archive := self.get_prometheus_snapshot_remote(node):
            LogCollector.receive_log(
                node, remote_log_path=remote_snapshot_archive, local_dir=local_dst, timeout=self.collect_timeout
            )
            return os.path.join(local_dst, os.path.basename(remote_snapshot_archive))
        return None


class MonitoringStack(BaseMonitoringEntity):
    """LogEntinty to collect MonitoringStack

    Collect monitoring stack

    Extends:
        BaseLogEntity

    Variables:
        grafana_port {number} -- Grafana server port
    """

    grafana_port = 3000
    collect_timeout = 1800

    def get_monitoring_data_stack(self, node, local_dist) -> str:
        monitor_base_dir = self.get_monitoring_base_dir(node)
        monitor_install_dir_name, monitor_branch, monitor_version = self.get_monitoring_version(node)

        LOGGER.info("%s, %s, %s", monitor_install_dir_name, monitor_branch, monitor_version)

        if not monitor_branch or not monitor_version:
            return ""

        with open(os.path.join(tempfile.mkdtemp(), "annotations.json"), "w", encoding="utf-8") as annotations_file:
            annotations_file.write(self.get_grafana_annotations(node.grafana_address))
        node.remoter.send_files(
            src=annotations_file.name,
            dst=os.path.join(monitor_base_dir, monitor_install_dir_name, "sct_monitoring_addons"),
        )

        archive_name = os.path.join(
            monitor_base_dir, f"monitoring_data_stack_{monitor_branch}_{monitor_version}.tar.gz"
        )
        if not node.remoter.run(
            f"tar czvf '{archive_name}' --exclude='gpx_scylladb_*' -C '{monitor_base_dir}' '{monitor_install_dir_name}'",
            ignore_status=True,
        ).ok:
            return ""
        if not check_archive(node.remoter, archive_name):
            LOGGER.error("Archive with monitoring data stack (%s) is corrupted.", archive_name)
            return ""
        node.remoter.receive_files(src=archive_name, dst=local_dist, timeout=self.collect_timeout)

        return os.path.join(local_dist, os.path.basename(archive_name))

    def get_grafana_annotations(self, grafana_ip: str) -> str:
        try:
            session = _create_retry_session()
            res = session.get(f"http://{grafana_ip}:{self.grafana_port}" + GRAFANA_ANNOTATIONS_API_PATH)
            if res.ok:
                return res.text
        except Exception as details:  # noqa: BLE001
            LOGGER.warning("Unable to get Grafana annotations [%s]", details)
        return ""

    @staticmethod
    @retrying(n=3, sleep_time=3, message="Search dashboard...", raise_on_exceeded=False)
    def search_dashboard(grafana_ip: str, port: int, query: str) -> list:
        search_api_url = f"http://{grafana_ip}:{port}" + GRAFANA_SEARCH_API_PATH + f"?query={query}"
        session = _create_retry_session()
        resp = session.get(search_api_url)
        if not resp.ok:
            LOGGER.error("Search dashboards by query '%s' failed: %s %s", query, resp.status_code, resp.content)
            return []
        return resp.json()

    @staticmethod
    def get_dashboard_by_title(grafana_ip: str, port: int, title: str) -> Optional[dict]:
        dashboards = MonitoringStack.search_dashboard(grafana_ip, port, title)
        if not dashboards:
            LOGGER.error("Dashboard with title '%s' was not found", title)
            return None
        return next((dashboard for dashboard in dashboards if title in dashboard["title"]), None)

    @staticmethod
    def get_panel_by_title(grafana_ip: str, port: int, dashboard_uid: str, panel_title: str) -> Optional[int]:
        """Return the panel ID for the first panel whose title contains *panel_title*, or None.

        Searches recursively through nested panels (row panels, collapsed groups).
        """
        api_url = f"http://{grafana_ip}:{port}/api/dashboards/uid/{dashboard_uid}"
        session = _create_retry_session()
        resp = session.get(api_url)
        if not resp.ok:
            LOGGER.error("Get dashboard by uid '%s' failed: %s %s", dashboard_uid, resp.status_code, resp.content)
            return None
        panels = resp.json().get("dashboard", {}).get("panels", [])
        return MonitoringStack._find_panel_id(panels, panel_title)

    @staticmethod
    def _find_panel_id(panels: list, panel_title: str) -> Optional[int]:
        for panel in panels:
            title = panel.get("title") or ""
            if panel_title in title:
                return panel.get("id")
            nested = panel.get("panels", [])
            if nested:
                result = MonitoringStack._find_panel_id(nested, panel_title)
                if result is not None:
                    return result
        return None

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None):
        # Skip if no monitor nodes configured - no point collecting monitoring data
        if not sum(self._params.get("n_monitor_nodes")):
            LOGGER.info("Skipping monitoring stack collection - no monitor nodes configured (n_monitor_nodes=0)")
            return None
        local_archive = self.get_monitoring_data_stack(node, local_dst)
        if not local_archive:
            LOGGER.error("Monitoring stack were not collected")
        return local_archive


class GrafanaEntity(BaseMonitoringEntity):
    """Base Gragana log entity

    Base class to support various Grafana log entity

    Extends:
        BaseLogEntity

    Variables:
        grafana_entity_names {list} -- list of links to collect
        grafana_port {number} -- Grafana server port
        grafana_entity_url_tmpl {str} -- template of grafana url to collect
        phantomjs_base {str} -- name and version of phantomjs package
    """

    base_grafana_dashboards = [
        monitoring_ui.OverviewDashboard(),
        monitoring_ui.ServerMetricsNemesisDashboard(),
    ]

    grafana_port = 3000
    grafana_entity_url_tmpl = "http://{node_ip}:{grafana_port}/render{path}?from={st}&to=now&refresh=1d"
    sct_base_path = get_sct_root_path()

    def __init__(self, *args, **kwargs):
        test_start_time = kwargs.pop("test_start_time", None)
        if not test_start_time:
            # set test start time previous 6 hours
            test_start_time = time.time() - (6 * 3600)
        self.start_time = str(test_start_time).split(".", maxsplit=1)[0] + "000"
        super().__init__(*args, **kwargs)

    def get_version(self, node):
        _, _, version = self.get_monitoring_version(node)
        if version:
            version = version.replace(".", "-")
            return version
        LOGGER.warning("Monitoring version was not found")
        return None


class GrafanaScreenShot(GrafanaEntity):
    """Collect Grafana screenshot

    Collect grafana screenshot

    Extends:
        GrafanaEntity
    """

    @property
    def dashboards(self) -> list:
        """The static dashboards plus any panels configured via `grafana_screenshot_panels`."""
        return self.base_grafana_dashboards + list(self._params.get("grafana_screenshot_panels") or [])

    def get_grafana_screenshot(self, node, local_dst):
        """Take a screenshot of each configured Grafana dashboard (or panel) and return local paths."""
        screenshots = []
        version = self.get_version(node)
        if not version:
            return screenshots

        grafana_ip = normalize_ipv6_url(node.grafana_address)
        try:
            for dashboard in self.dashboards:
                try:
                    dashboard_metadata = MonitoringStack.get_dashboard_by_title(
                        grafana_ip=grafana_ip,
                        port=self.grafana_port,
                        title=dashboard.title,
                    )
                    if not dashboard_metadata:
                        LOGGER.error("Dashboard with title '%s' was not found", dashboard.title)
                        continue

                    # Panel screenshots use the d-solo path; full-dashboard screenshots use the normal path.
                    if dashboard.panel_title:
                        path = dashboard_metadata["url"].replace("d/", "d-solo/")
                    else:
                        path = dashboard_metadata["url"]

                    grafana_url = self.grafana_entity_url_tmpl.format(
                        node_ip=grafana_ip,
                        grafana_port=self.grafana_port,
                        path=path,
                        st=self.start_time,
                    )

                    screenshot_name = f"{self.name}-{dashboard.name}"
                    # a whole dashboard is rendered at full height (height=-1), a single panel at its own
                    request_params: dict = {"width": dashboard.resolution[0], "height": -1}

                    if dashboard.panel_title:
                        panel_id = MonitoringStack.get_panel_by_title(
                            grafana_ip=grafana_ip,
                            port=self.grafana_port,
                            dashboard_uid=dashboard_metadata["uid"],
                            panel_title=dashboard.panel_title,
                        )
                        if panel_id is None:
                            LOGGER.error(
                                "Panel '%s' not found in dashboard '%s'",
                                dashboard.panel_title,
                                dashboard.title,
                            )
                            continue
                        request_params["panelId"] = panel_id
                        request_params["height"] = dashboard.resolution[1]
                        panel_slug = re.sub(r"[^\w\-]", "_", dashboard.panel_title)
                        screenshot_name += f"-{panel_slug}"

                    screenshot_path = os.path.join(
                        local_dst,
                        f"{screenshot_name}-{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}-{node.name}.png",
                    )
                    LOGGER.debug("Get screenshot for url %s, save to %s", grafana_url, screenshot_path)
                    # deliberately specifying params as string to be able to use kiosk mode
                    # since requests can put a param without value, if using dict
                    # https://github.com/psf/requests/issues/2651
                    params_str = f"{urllib.parse.urlencode(request_params)}&kiosk"
                    session = _create_retry_session()
                    with session.get(grafana_url, stream=True, params=params_str) as response:
                        response.raise_for_status()
                        with open(screenshot_path, "wb") as output_file:
                            for chunk in response.iter_content(chunk_size=8192):
                                output_file.write(chunk)
                    screenshots.append(screenshot_path)
                except Exception as details:
                    LOGGER.error("Error get screenshot %s: %s", dashboard.name, details, exc_info=True)

            return screenshots

        except Exception as details:  # noqa: BLE001
            LOGGER.error("Error taking monitor screenshot: %s, traceback: %s", details, traceback.format_exc())
            return []

    def collect(self, node, local_dst, remote_dst=None, local_search_path=None):
        # Skip if no monitor nodes configured - no point collecting monitoring data
        if not sum(self._params.get("n_monitor_nodes")):
            LOGGER.info("Skipping Grafana screenshot collection - no monitor nodes configured (n_monitor_nodes=0)")
            return []
        node.logdir = local_dst
        os.makedirs(local_dst, exist_ok=True)
        return self.get_grafana_screenshot(node, local_dst)


class LogCollector:
    """Base class for LogCollector types

    Base class implements interface for collecting
    various LogEntities on different types of Clusters/RemoteHosts

    Variables:
        node_remote_dir {str} -- name of remote dir on remote host
        _current_run {str} -- DateTime of current collecting log run
        cluster_log_type {str} -- Type of cluster
        log_entities {list} -- List of log entities, which should be collected on remote hosts
        USER {str} -- name of user, for which search local file log versions
    """

    _current_run = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    cluster_log_type = "base"
    cluster_dir_prefix = "base"
    log_entities = []
    node_remote_dir = "/tmp"
    collect_timeout = 300

    @property
    def current_run(self):
        return LogCollector._current_run

    def __init__(self, nodes, test_id, storage_dir, params, cluster_log_type: str | None = None):
        self.test_id = test_id
        self.nodes = nodes
        if cluster_log_type:
            self.cluster_log_type = cluster_log_type
        self.local_dir = self.create_local_storage_dir(storage_dir)
        self.params = params
        for entity in self.log_entities:
            if self.params:
                entity.set_params(self.params)

    def create_local_storage_dir(self, base_local_dir):
        local_dir = os.path.join(base_local_dir, self.current_run, f"{self.cluster_log_type}-{self.test_id[:8]}")
        try:
            os.makedirs(local_dir, exist_ok=True)
        except OSError as details:
            if not os.path.exists(local_dir):
                LOGGER.error(f"Folder is not created. {details}")
                raise
        return local_dir

    def create_remote_storage_dir(self, node, path=""):
        if not path:
            path = node.name
        remote_dir = os.path.join(self.node_remote_dir, path)

        if ssh_connected := _node_ssh_up(node):
            try:
                result = node.remoter.run(f"mkdir -p {remote_dir}", ignore_status=True)

                if result.exited > 0:
                    LOGGER.error(f"Remote storing folder not created.\n{result}")
                    remote_dir = self.node_remote_dir

            except (Libssh2_Failure, InvokeFailure) as details:
                LOGGER.error("Error during creating remote directory %s", details)
        elif not ssh_connected and isinstance(node.oob_runner, ProvisionerCommandRunner):
            pass  # it saves the output locally, under the same path: no remote dir, and no slow first call
        elif not ssh_connected and (oob_runner := node.oob_runner):
            try:
                oob_result = oob_runner.run(f"mkdir -p {remote_dir}", ignore_status=True)
                ok = oob_result.ok
                if not ok:
                    LOGGER.error("Out-of-band command failed for instance %s: mkdir", oob_runner.instance_id)

            # Not only ClientError: botocore raises e.g. EndpointConnectionError, and an error here
            # would stop the whole node collection, before the local files like console_output.log
            except Exception as e:  # noqa: BLE001
                LOGGER.error("Failed to run out-of-band command: %r", e)
                remote_dir = self.node_remote_dir
        else:
            remote_dir = self.node_remote_dir

        return remote_dir

    @staticmethod
    def collect_log_remotely(node, cmd: str, log_filename: str) -> Tuple[Optional[str], bool]:
        if not node.remoter:
            return None, False

        is_file_remote = True
        ok = False

        if ssh_connected := _node_ssh_up(node):
            try:
                collect_log_command = f"{cmd} > '{log_filename}' 2>&1"
                node.remoter.run(collect_log_command, ignore_status=True, verbose=True)
                result = node.remoter.run(f"test -f '{log_filename}'", ignore_status=True)
                ok = result.ok
            except Libssh2_Failure, InvokeFailure:
                ssh_connected = False

        # SSH is down: AWS SSM, or the Run Command of Azure and OCI
        if not ssh_connected and (oob_runner := node.oob_runner):
            if isinstance(oob_runner, ProvisionerCommandRunner) and Path(log_filename).name not in RUN_COMMAND_LOGS:
                return None, False
            LOGGER.info("Collecting Node %s out-of-band: %s", node.name, log_filename)
            Path(log_filename).parent.mkdir(parents=True, exist_ok=True)

            # Run the command through the cloud API and save it to a local file
            is_file_remote = False

            try:
                collect_log_command = f"{cmd}"
                oob_result = oob_runner.run_command_and_save_output(
                    command=collect_log_command,
                    local_output_file=log_filename,
                    comment=f"Collect log {log_filename}",
                    ignore_status=True,
                )
                ok = oob_result.ok
                if not oob_result.ok:
                    LOGGER.error(
                        "Out-of-band command failed for instance %s: %s ", oob_runner.instance_id, collect_log_command
                    )
                    return None, is_file_remote
            # any cloud SDK error: it must not stop the collection of the node's local files
            except Exception as e:  # noqa: BLE001
                LOGGER.error("Failed to run out-of-band command: %r", e)
                return None, is_file_remote
        return log_filename if ok else None, is_file_remote

    @staticmethod
    def archive_log_remotely(
        node,
        log_filename: str,
        archive_name: Optional[str] = None,
        archive_dst: Optional[str] = None,
        use_sudo: bool = False,
    ) -> Optional[str]:
        """Archive a file or a directory on the remote node, by default next to the source.

        archive_dst: put the archive there instead, for a source directory the login user
                     cannot write next to (e.g. anything under /var/log).
        use_sudo: archive as root, for a source written by a root-owned service.
        """
        if not node.remoter:
            return None
        source_dir, log_filename = os.path.split(log_filename)
        archive_name = os.path.join(archive_dst or source_dir, archive_name or log_filename) + ".tar.zst"
        node.install_package("zstd", ignore_status=True)
        run_cmd = node.remoter.sudo if use_sudo else node.remoter.run
        result = run_cmd(
            f"tar --zstd --warning=no-file-changed -cf '{archive_name}' -C '{source_dir}' '{log_filename}'",
            ignore_status=True,
        )
        # GNU tar exits with 1 when a file changed while it was being read (the warning is
        # silenced, the exit code is not) - e.g. a recording that is still being written.
        # The archive is complete otherwise, and check_archive() below still verifies it.
        if result.exit_status not in (0, 1):
            LOGGER.error("Unable to archive log `%s' to `%s'", log_filename, archive_name)
            return None
        if use_sudo:
            # sudo's tar leaves the archive owned by root, and it is verified and fetched
            # as the login user - say so here, or the failure surfaces as a misleading archive error
            if not node.remoter.sudo(f"chmod a+r '{archive_name}'", ignore_status=True).ok:
                LOGGER.warning("Unable to make `%s' readable by the login user, fetching it will fail", archive_name)
        if not check_archive(node.remoter, archive_name):
            return None
        return archive_name

    @staticmethod
    def receive_log(node, remote_log_path, local_dir, timeout=300):
        os.makedirs(local_dir, exist_ok=True)
        if node.remoter:
            node.remoter.receive_files(src=remote_log_path, dst=local_dir, timeout=timeout)
        return local_dir

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        return self.collect_node_logs(local_search_path)

    def collect_node_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        """Collect the logs of `self.nodes` only, without the subclasses' scan for inactive nodes."""

        def collect_logs_per_node(node):
            LOGGER.info("Collecting logs on host: %s", node.name)
            # Set in the worker thread, so each node keeps its own answer
            ssh_up = bool(node.remoter and node.remoter.is_up())
            ssh_up_token = _NODE_SSH_UP.set(ssh_up)
            log_entities = self.log_entities
            if not ssh_up and getattr(node, "oob_runner", None):
                # each out-of-band call takes up to a minute: the short logs first, the journal last
                log_entities = sorted(log_entities, key=lambda entity: entity.name == "system.log")
            try:
                remote_node_dir = self.create_remote_storage_dir(node)
                local_node_dir = os.path.join(self.local_dir, node.name)
                local_parent_dir = self.local_dir
                for log_entity in log_entities:
                    try:
                        log_entity.collect(
                            node=node,
                            local_dst=local_parent_dir if log_entity.collect_from_parent else local_node_dir,
                            remote_dst=remote_node_dir,
                            local_search_path=local_search_path,
                        )
                    except Exception as details:  # noqa: BLE001
                        LOGGER.error(
                            "Error occured during collecting of %s on host: %s\n%s",
                            log_entity.name,
                            node.name,
                            details,
                        )
            finally:
                _NODE_SSH_UP.reset(ssh_up_token)

        LOGGER.debug("Nodes list %s", [node.name for node in self.nodes])

        if not self.nodes and not os.listdir(self.local_dir):
            LOGGER.warning("No nodes found for %s cluster. Logs will not be collected", self.cluster_log_type)
            return []
        if workers_number := len(self.nodes):
            workers_number = min(workers_number, 30)
            timeout = self.collect_timeout
            if any(oob_runner_for(getattr(node, "_instance", None)) for node in self.nodes):
                # Azure Run Command calls are slow, a few minutes per log
                timeout = max(timeout, OOB_COLLECT_TIMEOUT)
            try:
                results = ParallelObject(self.nodes, num_workers=workers_number, timeout=timeout).run(
                    collect_logs_per_node, ignore_exceptions=True
                )
                for result in results:
                    if result.exc:
                        LOGGER.error("Failed to collect logs on host %s: %r", result.obj.name, result.exc)
            except Exception as details:  # noqa: BLE001
                LOGGER.error("Error occured during collecting logs %s", details)

        if not os.listdir(self.local_dir):
            LOGGER.warning("Directory %s is empty", self.local_dir)
            return []

        final_archive = self.archive_to_tarfile(self.local_dir)
        if not final_archive:
            return []
        s3_link = upload_archive_to_s3(final_archive, f"{self.test_id}/{self.current_run}")
        remove_files(self.local_dir)
        remove_files(final_archive)
        return [s3_link]

    def collect_logs_for_inactive_nodes(self, local_search_path=None):
        node_names = {node.name for node in self.nodes}
        if not local_search_path:
            return
        for root, _, _ in os.walk(local_search_path):
            if self.cluster_dir_prefix in root:
                for entity in self.log_entities:
                    entity.collect(CollectingNode(name=root), self.local_dir, local_search_path=root)
                    node_dirs = {
                        dir_name for dir_name in os.listdir(root) if os.path.isdir(os.path.join(root, dir_name))
                    }
                    if len(node_names) != len(node_dirs):
                        inactive_nodes = node_dirs.difference(node_names)
                        for dir_name in inactive_nodes:
                            entity.collect(
                                CollectingNode(name=dir_name),
                                os.path.join(self.local_dir, dir_name),
                                local_search_path=os.path.join(root, dir_name),
                            )

    def update_db_info(self):
        pass

    def _compress_file(self, src_path: str, src_name: str) -> str:
        archive_name = f"{src_name}.tar.zst"
        archive_dir, log_filename = os.path.split(src_path)

        LocalCmdRunner().run(
            cmd=f"tar --zstd --warning=no-file-changed -cf '{archive_name}' -C '{archive_dir}' --transform 's/{log_filename}/{src_name}/' '{log_filename}'"
        )

        return archive_name

    def archive_to_tarfile(self, src_path: str, add_test_id_to_archive: bool = False) -> str:
        src_name = os.path.basename(src_path)
        if add_test_id_to_archive:
            # Add test_id to the archive name when archive is created per log file, like: sct.log
            extension = f".{src_name.split('.')[-1]}"
            if extension in [".log", ".json"]:
                src_name = src_name.replace(extension, f"-{self.test_id.split('-')[0]}{extension}")
        try:
            return self._compress_file(src_path, src_name)
        except Exception as details:  # noqa: BLE001
            LOGGER.error("Error during archive creation. Details: \n%s", details)
            return None


def cat_scylla_conf(path: str) -> str:
    """`cat` a Scylla config file, falling back to the nonroot offline-install copy under ~/scylladb."""
    return f"{{ cat {path} 2>/dev/null || cat ~/scylladb{path}; }}"


class ScyllaLogCollector(LogCollector):
    """ScyllaDB cluster log collecting

    Collect on each node the logs for Scylla DB cluster

    Extends:
        LogCollector

    Variables:
        log_entities {list} -- LogEntities to collect
        cluster_log_type {str} -- cluster type name
    """

    log_entities = [
        FileLog(
            name="system.log",
            command="sudo journalctl --no-tail --no-pager -u scylla-ami-setup.service "
            "-u scylla-image-setup.service -u scylla-io-setup.service -u scylla-server.service "
            "-u scylla-jmx.service -o short-precise",
            search_locally=True,
        ),
        FileLog(name="console_output.log", search_locally=True),
        FileLog(name="system_*", search_locally=True),
        FileLog(name="kallsyms_*", search_locally=True),
        FileLog(name="lsof_*", search_locally=True),
        FileLog(name="netstat_*", search_locally=True),
        FileLog(name="nvme_error_log_*", search_locally=True),
        FileLog(name="schema.log", search_locally=True, collect_from_parent=True),
        FileLog(name="system_schema_tables.log", search_locally=True, collect_from_parent=True),
        FileLog(name="system_truncated.log", search_locally=True, collect_from_parent=True),
        FileLog(name="schema_with_internals.log", search_locally=True, collect_from_parent=True),
        CommandLog(name="cpu_info", command="cat /proc/cpuinfo"),
        CommandLog(name="mem_info", command="cat /proc/meminfo"),
        CommandLog(name="interrupts", command="cat /proc/interrupts"),
        CommandLog(name="vmstat", command="cat /proc/vmstat"),
        CommandLog(name="scylla.yaml", command=cat_scylla_conf(SCYLLA_YAML_PATH)),
        CommandLog(name="coredumps.info", command="sudo coredumpctl info"),
        CommandLog(name="io-properties.yaml", command=cat_scylla_conf("/etc/scylla.d/io_properties.yaml")),
        CommandLog(name="dmesg.log", command="sudo dmesg -P"),
        # a node which is up locally but unreachable for its peers and loaders (SCT-479) can
        # only be diagnosed with the netfilter rules and the routing state of the node at hand
        CommandLog(
            name="network_state.log",
            command=(
                "( echo '=== iptables-save ==='; sudo iptables-save; "
                "echo '=== ip6tables-save ==='; sudo ip6tables-save; "
                # the iptables wrappers do not show the rules written natively through nft
                "echo '=== nft list ruleset ==='; sudo nft list ruleset; "
                "echo '=== listening sockets ==='; sudo ss -ltnp; "
                "echo '=== addresses ==='; ip -d addr; "
                "echo '=== routes ==='; ip route; ip -6 route; "
                "echo '=== routing rules ==='; ip rule; ip -6 rule; "
                "echo '=== neighbours ==='; ip neigh; "
                "echo '=== firewall services ==='; sudo systemctl status --full --no-pager "
                "netfilter-persistent nftables firewalld iptables ufw )"
            ),
        ),
        CommandLog(name="systemctl.status", command="sudo systemctl status --all --full --no-pager"),
        # system.log here filters to scylla units only, so capture vector.dev's status/journal/config separately
        CommandLog(
            name="vector.log",
            command=(
                "( echo '=== systemctl status vector.service ==='; "
                "sudo systemctl status vector.service --full --no-pager; "
                "echo '=== journalctl -u vector.service ==='; "
                "sudo journalctl --no-tail --no-pager -u vector.service -o short-precise; "
                "echo '=== vector validate /etc/vector/vector.yaml ==='; "
                "sudo vector validate /etc/vector/vector.yaml )"
            ),
        ),
        CommandLog(name="cassandra-rackdc.properties", command=cat_scylla_conf(SCYLLA_PROPERTIES_PATH)),
        CommandLog(name="scylla-manager-agent.yaml", command=f"cat {SCYLLA_MANAGER_AGENT_YAML_PATH}"),
        CommandLog(
            name="scylla-manager-agent.log",
            command="sudo journalctl --no-tail --no-pager -u scylla-manager-agent.service -o short-precise",
        ),
        CommandLog(name="setup_scripts_errors.log", command="for i in /var/tmp/scylla/*.log;do echo [$i]; cat $i;done"),
        CommandLog(name="scylla_doctor.vitals.json", command="cat *.vitals.json"),
        CommandLog(name="cloud-init-output.log", command="cat /var/log/cloud-init-output.log"),
        CommandLog(name="cloud-init.log", command="cat /var/log/cloud-init.log"),
        # NVMe diagnostics — conditional on nvme-cli being installed.
        # Uses "command -v nvme" guard so the commands are silently skipped on
        # nodes without nvme-cli (docker, EBS-only instances).
        CommandLog(
            name="nvme_smart_log.log",
            command=(
                "( command -v nvme > /dev/null 2>&1 && "
                "for dev in $(sudo nvme list -o json 2>/dev/null "
                '| python3 -c "import sys,json; '
                "d=json.load(sys.stdin); "
                "devs=d.get('Devices',d.get('devices',[])); "
                "[print(ns.get('DevicePath',ns.get('device',ns.get('NameSpace','')))) "
                "for item in devs "
                "for ns in (item.get('Namespaces',[item]) if isinstance(item,dict) and 'Namespaces' in item else [item])]"
                '" 2>/dev/null); do echo "=== $dev ==="; sudo nvme smart-log $dev 2>&1; done '
                "|| true )"
            ),
        ),
        CommandLog(
            name="nvme_error_log.log",
            command=(
                "( command -v nvme > /dev/null 2>&1 && "
                "for dev in $(sudo nvme list -o json 2>/dev/null "
                '| python3 -c "import sys,json; '
                "d=json.load(sys.stdin); "
                "devs=d.get('Devices',d.get('devices',[])); "
                "[print(ns.get('DevicePath',ns.get('device',ns.get('NameSpace','')))) "
                "for item in devs "
                "for ns in (item.get('Namespaces',[item]) if isinstance(item,dict) and 'Namespaces' in item else [item])]"
                '" 2>/dev/null); do echo "=== $dev ==="; sudo nvme error-log $dev 2>&1; done '
                "|| true )"
            ),
        ),
        CommandLog(
            name="nvme_self_test_log.log",
            # Reading log page 06h from a controller that does not implement
            # Device Self-test is rejected, and the rejected command is recorded
            # in the device Error Information Log. Gate the read on OACS bit 4
            # so collection does not leave errors behind on AWS Nitro SSDs.
            command=(
                "( command -v nvme > /dev/null 2>&1 && "
                "for dev in $(sudo nvme list -o json 2>/dev/null "
                '| python3 -c "import sys,json; '
                "d=json.load(sys.stdin); "
                "devs=d.get('Devices',d.get('devices',[])); "
                "[print(ns.get('DevicePath',ns.get('device',ns.get('NameSpace','')))) "
                "for item in devs "
                "for ns in (item.get('Namespaces',[item]) if isinstance(item,dict) and 'Namespaces' in item else [item])]"
                '" 2>/dev/null); do echo "=== $dev ==="; '
                "if sudo nvme id-ctrl $dev -o json 2>/dev/null "
                '| python3 -c "import sys,json; '
                "sys.exit(0 if json.load(sys.stdin).get('oacs',0) & 16 else 1)"
                '" 2>/dev/null; then sudo nvme self-test-log $dev 2>&1; '
                'else echo "device self-test not supported by controller (OACS bit 4 clear)"; fi; done '
                "|| true )"
            ),
        ),
        # perf recordings of the scylla-perf-collector service (scylladb/scylladb#30076).
        # `perf record --switch-output=1d` only finalizes a recording when it rotates or exits,
        # so the run's own samples are readable here thanks to ClusterTester.stop_perf_collector(),
        # which stops the service at the start of teardown - well before logs are collected.
        RemoteDirArchiveLog(name="perf-data", remote_dir="/var/log/scylla-perf"),
    ]

    cmd = "test -f /etc/scylla/ssl_conf/{0} && cat /etc/scylla/ssl_conf/{0}"
    log_entities.extend(
        [
            FileLog(name="db.crt", command=cmd.format("db.crt")),
            FileLog(name="client-facing.crt", command=cmd.format("client-facing.crt")),
            FileLog(name="cqlshrc", command=cmd.format("client/cqlshrc")),
        ]
    )

    cluster_log_type = "db-cluster"
    cluster_dir_prefix = "db-cluster"
    collect_timeout = 600

    def collect_logs(self, local_search_path=None) -> list[str]:
        self.collect_logs_for_inactive_nodes(local_search_path)
        return super().collect_logs(local_search_path)


class CassandraLogCollector(LogCollector):
    """Cassandra cluster log collecting.

    Collects Cassandra-specific logs, configuration files, and system info.
    Skips Scylla-specific paths that don't exist on Cassandra nodes.
    """

    log_entities = [
        # Cassandra application logs (file-based, not journald — need sudo)
        CommandLog(
            name="cassandra-system.log",
            command="sudo cat /var/log/cassandra/system.log 2>/dev/null || echo 'not found'",
        ),
        CommandLog(
            name="cassandra-debug.log", command="sudo cat /var/log/cassandra/debug.log 2>/dev/null || echo 'not found'"
        ),
        CommandLog(
            name="cassandra-gc.log", command="sudo cat /var/log/cassandra/gc.log 2>/dev/null || echo 'not found'"
        ),
        # Cassandra service journal (captures start-stop-daemon messages)
        FileLog(
            name="system.log",
            command="sudo journalctl --no-tail --no-pager -u cassandra.service -o short-precise",
            search_locally=True,
        ),
        FileLog(name="system_*", search_locally=True),
        FileLog(name="schema.log", search_locally=True, collect_from_parent=True),
        # Cassandra configuration files
        CommandLog(
            name="cassandra.yaml", command="sudo cat /etc/cassandra/cassandra.yaml 2>/dev/null || echo 'not found'"
        ),
        CommandLog(
            name="cassandra-env.sh", command="sudo cat /etc/cassandra/cassandra-env.sh 2>/dev/null || echo 'not found'"
        ),
        CommandLog(
            name="cassandra-rackdc.properties",
            command="sudo cat /etc/cassandra/cassandra-rackdc.properties 2>/dev/null || echo 'not found'",
        ),
        CommandLog(
            name="jvm.options",
            command="sudo cat /etc/cassandra/jvm.options 2>/dev/null || echo 'not found'",
        ),
        CommandLog(
            name="jvm11-server.options",
            command="sudo cat /etc/cassandra/jvm11-server.options 2>/dev/null || echo 'not found'",
        ),
        # System info
        CommandLog(name="cpu_info", command="cat /proc/cpuinfo"),
        CommandLog(name="mem_info", command="cat /proc/meminfo"),
        CommandLog(name="interrupts", command="cat /proc/interrupts"),
        CommandLog(name="vmstat", command="cat /proc/vmstat"),
        CommandLog(name="dmesg.log", command="sudo dmesg -P"),
        CommandLog(name="systemctl.status", command="sudo systemctl status --all --full --no-pager"),
        CommandLog(name="df.log", command="df -h"),
        CommandLog(name="cloud-init-output.log", command="sudo cat /var/log/cloud-init-output.log 2>/dev/null"),
        CommandLog(name="cloud-init.log", command="sudo cat /var/log/cloud-init.log 2>/dev/null"),
        # Cassandra data directory info (sizes, not contents)
        CommandLog(
            name="cassandra-data-sizes.log",
            command="sudo du -sh /var/lib/cassandra/* 2>/dev/null || echo 'no data'",
        ),
        # Cassandra nodetool diagnostics
        CommandLog(name="nodetool-status.log", command="nodetool status 2>&1 || echo 'nodetool failed'"),
        CommandLog(name="nodetool-info.log", command="nodetool info 2>&1 || echo 'nodetool failed'"),
        CommandLog(name="nodetool-cfstats.log", command="nodetool cfstats 2>&1 || echo 'nodetool failed'"),
        CommandLog(name="nodetool-tpstats.log", command="nodetool tpstats 2>&1 || echo 'nodetool failed'"),
    ]

    cluster_log_type = "db-cluster"
    cluster_dir_prefix = "db-cluster"
    collect_timeout = 600

    def collect_logs(self, local_search_path=None) -> list[str]:
        self.collect_logs_for_inactive_nodes(local_search_path)
        return super().collect_logs(local_search_path)


def save_kallsyms_map(node):
    LOGGER.info("Saving kallsyms map from host: %s", node.name)
    if remote_node_dir := create_remote_storage_dir(node):
        uptime = datetime.datetime.strptime(
            node.remoter.run("uptime -s", ignore_status=True).stdout.strip(), "%Y-%m-%d %H:%M:%S"
        ).strftime("%Y%m%d_%H%M%S")
        kallsyms_name = f"kallsyms_{uptime}"
        kallsyms_file_path = os.path.join(node.logdir, kallsyms_name)
        if os.path.exists(kallsyms_file_path):
            LOGGER.debug(
                "The kallsyms file '%s' already exists and not changed. Not collecting it's map", kallsyms_file_path
            )
            return
        log_entity = CommandLog(name=kallsyms_name, command="sudo cat /proc/kallsyms")

        try:
            log_entity.collect(node, node.logdir, remote_node_dir)
        except Exception as details:  # noqa: BLE001
            LOGGER.error("Error occurred during collecting kallsyms on host: %s\n%s", node.name, details)


def collect_diagnostic_data(node):
    log_entities = [
        # make names unique to avoid skipping
        CommandLog(name=f"lsof_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}", command="sudo lsof"),
        CommandLog(name=f"netstat_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}", command="sudo netstat -tanp"),
    ]
    collect_log_entities(node, log_entities)


def collect_log_entities(node, log_entities: List[BaseLogEntity]):
    """Collects diagnostics data from node - used during the test.

    Log Entities should have unique names, otherwise won't be collected.
    """
    LOGGER.info("Collecting diagnostics data from: %s", node.name)
    if remote_node_dir := create_remote_storage_dir(node):
        for log_entity in log_entities:
            if os.path.exists(os.path.join(node.logdir, log_entity.name)):
                LOGGER.debug(
                    "Diagnostic file '%s' already exists and not changed. Skipping collection.", log_entity.name
                )
                continue
            try:
                log_entity.collect(node, node.logdir, remote_dst=remote_node_dir)
                LOGGER.debug("Diagnostic file '%s' collected", log_entity.name)
            except Exception as details:  # noqa: BLE001
                LOGGER.error("Error occurred during collecting diagnostics data on host: %s\n%s", node.name, details)


class LoaderLogCollector(LogCollector):
    cluster_log_type = "loader-set"
    cluster_dir_prefix = "loader-set"

    log_entities = [
        FileLog(name="system.log", command="sudo journalctl --no-tail --no-pager", search_locally=True),
        FileLog(name="*cassandra-stress*.log", search_locally=True),
        FileLog(name="*ycsb*.log", search_locally=True),
        FileLog(name="*gemini-l*.log", search_locally=True),
        FileLog(name="*gemini_*_statements_*.log", search_locally=True),
        FileLog(name="gemini_result*.log", search_locally=True),
        FileLog(name="gemini-summary-*.txt", search_locally=True),
        FileLog(name="cdclogreader*.log", search_locally=True),
        FileLog(name="scylla-bench-*.log", search_locally=True),
        FileLog(name="kcl-l*.log", search_locally=True),
        FileLog(name="*cassandra-harry*.log", search_locally=True),
        FileLog(name="hdrh-*.hdr", search_locally=True),
        FileLog(name="cs-safepoint-*.log", search_locally=True),
        FileLog(name="*latte*", search_locally=True),
        FileLog(
            name="test.crt",
            command="test -f /etc/scylla/ssl_conf/{0} && cat /etc/scylla/ssl_conf/{0}".format("test.crt"),
        ),
        CommandLog(name="cloud-init-output.log", command="cat /var/log/cloud-init-output.log"),
        CommandLog(name="cloud-init.log", command="cat /var/log/cloud-init.log"),
        FileLog(name="console_output.log", search_locally=True),
        FileLog(name="cdc-replicator.log", search_locally=True),
    ]

    def collect_logs(self, local_search_path=None) -> list[str]:
        self.collect_logs_for_inactive_nodes(local_search_path)
        return super().collect_logs(local_search_path)


class MonitorLogCollector(LogCollector):
    """SCT monitor set log collector

    Collect required log entites for Monitor set nodes

    Extends:
        LogCollector

    """

    log_entities = [
        FileLog(name="system.log", command="sudo journalctl --no-tail --no-pager", search_locally=True),
        CommandLog(name="aprom.log", command="docker logs --details -t aprom"),
        CommandLog(name="agraf.log", command="docker logs --details -t agraf"),
        CommandLog(name="aalert.log", command="docker logs --details -t aalert"),
        CommandLog(name="scylla-manager.yaml", command=f"cat {SCYLLA_MANAGER_YAML_PATH}"),
        FileLog(
            name="scylla_manager.log",
            command="sudo journalctl -u scylla-manager.service --no-tail",
            search_locally=True,
        ),
        FileLog(
            name="manager_scylla_backend.log",
            command="sudo journalctl -u scylla-server.service -u scylla-jmx.service --no-tail",
            search_locally=True,
        ),
        PrometheusSnapshots(name="prometheus_data"),
        MonitoringStack(name="monitoring-stack"),
        GrafanaScreenShot(name="grafana-screenshot"),
        CommandLog(name="cloud-init-output.log", command="cat /var/log/cloud-init-output.log"),
        CommandLog(name="cloud-init.log", command="cat /var/log/cloud-init.log"),
        FileLog(name="console_output.log", search_locally=True),
    ]
    cluster_log_type = "monitor-set"
    cluster_dir_prefix = "monitor-set"
    collect_timeout = 3600


class SirenManagerLogCollector(LogCollector):
    log_entities = [
        FileLog(name="system.log", command="sudo journalctl --no-tail --no-pager", search_locally=True),
        FileLog(
            name="scylla_manager.log",
            command="sudo journalctl -u scylla-manager.service --no-tail",
            search_locally=True,
        ),
        CommandLog(name="scylla.yaml", command=f"cat {SCYLLA_YAML_PATH}"),
    ]
    cluster_log_type = "siren-manager-set"
    cluster_dir_prefix = "siren-manager-set"
    collect_timeout = 3600


class VectorStoreLogCollector(LogCollector):
    log_entities = [
        FileLog(name="system.log", command="sudo journalctl --no-tail --no-pager", search_locally=True),
        FileLog(
            name="vector_store.log", command="sudo journalctl -u vector-store.service --no-tail", search_locally=True
        ),
    ]
    cluster_log_type = "vector-store-set"
    cluster_dir_prefix = "vector-store-set"
    collect_timeout = 3600


class BaseSCTLogCollector(LogCollector):
    """logs for hydra test run

    Find and collect local version of files
    for sct

    Extends:
        LogCollector

    """

    log_entities = [
        FileLog(name="profile.stats", search_locally=True),
        FileLog(name="left_processes.log", search_locally=True),
        FileLog(name="raw_events.log", search_locally=True),
        FileLog(name="events.log", search_locally=True),
        FileLog(name="output.log", search_locally=True),
        FileLog(name="critical.log", search_locally=True),
        FileLog(name="warning.log", search_locally=True),
        FileLog(name="error.log", search_locally=True),
        FileLog(name="normal.log", search_locally=True),
        FileLog(name="debug.log", search_locally=True),
        FileLog(name="summary.log", search_locally=True),
        FileLog(name="cdc-replicator.log", search_locally=True),
        FileLog(name="scylla-migrate.log", search_locally=True),
        FileLog(name="argus.log", search_locally=True),
        FileLog(name="argus_replay_log_*.jsonl", search_locally=True),
        FileLog(name="search_results.jsonl", search_locally=True),
        FileLog(name="actions.log", search_locally=True),
        FileLog(name=r"*debug.json", search_locally=True),
        FileLog(name="result_gradual_increase.log", search_locally=True),
        FileLog(name="partition_range_scan_diff_*.log", search_locally=True),
        FileLog(name="junit.xml", search_locally=True),
        FileLog(name="cdc-replicator.log", search_locally=True),
        FileLog(name="minicloud.log", search_locally=True),
        # the complete container log, pulled at collection time. minicloud.log above is the
        # manager's streamed copy and always stops where its streamer was killed, so this is
        # the only one carrying the teardown ending
        FileLog(name="minicloud-teardown.log", search_locally=True),
        # the emulator's crash evidence: stderr and the (credential-redacted) container
        # state snapshot carrying the exit code and OOMKilled flag
        FileLog(name="minicloud-stderr.log", search_locally=True),
        FileLog(name="minicloud-inspect.json", search_locally=True),
        # each emulated guest's serial console — the only view inside a node SCT never
        # managed to SSH into, where every per-node archive comes back empty
        FileLog(name="minicloud-serial-*.log", search_locally=True),
        # hydra's builder <-> runner transport watchdog samples (SCT-1044). The runner appends one
        # sample every few minutes. The console gets only the anomalous ones and a periodic sample.
        FileLog(name="hydra-watchdog.log", search_locally=True),
    ]
    cluster_log_type = "sct-runner-events"
    cluster_dir_prefix = "sct-runner-events"
    too_big_log_size = 1 * 1024 * 1024 * 1024

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        for ent in self.log_entities:
            ent.collect(None, self.local_dir, None, local_search_path=local_search_path)
        if not os.listdir(self.local_dir):
            error_msg = (
                f"No local files found for {self.cluster_log_type}. SCT runner logs should be available locally."
            )
            LOGGER.error(error_msg)
            raise FileNotFoundError(error_msg)

        return self.create_archive_and_upload()

    def get_files_size(self) -> int:
        total_size = 0
        for dirpath, _, filenames in os.walk(self.local_dir):
            for filename in filenames:
                filepath = os.path.join(dirpath, filename)
                # skip if it is symbolic link
                if not os.path.islink(filepath):
                    total_size += os.path.getsize(filepath)
        return total_size

    @property
    def is_collect_to_a_single_archive(self) -> bool:
        return self.get_files_size() < self.too_big_log_size

    def create_single_archive_and_upload(self) -> list[str]:
        final_archive = self.archive_to_tarfile(self.local_dir)

        s3_link = upload_archive_to_s3(final_archive, f"{self.test_id}/{self.current_run}")
        remove_files(self.local_dir)
        remove_files(final_archive)
        return [s3_link]

    def create_archive_per_file_and_upload(self) -> list[str]:
        s3_links = []
        for root, _, files in os.walk(self.local_dir):
            for current_file in files:
                file_path = os.path.join(root, current_file)
                LOGGER.info(file_path)
                file_archive = self.archive_to_tarfile(file_path, add_test_id_to_archive=True)
                LOGGER.info(file_archive)
                s3_link = upload_archive_to_s3(file_archive, f"{self.test_id}/{self.current_run}")
                s3_links.append(s3_link)
                remove_files(file_path)
                remove_files(file_archive)
        return s3_links

    def create_archive_and_upload(self) -> list[str]:
        if self.is_collect_to_a_single_archive:
            s3_links = self.create_single_archive_and_upload()
        else:
            LOGGER.info("SCT log files are too big, uploading them separately")
            s3_links = self.create_archive_per_file_and_upload()

        return s3_links


class PythonSCTLogCollector(BaseSCTLogCollector):
    log_entities = [
        FileLog(name="sct.log", search_locally=True),
    ]
    cluster_log_type = "sct-runner-python-log"
    cluster_dir_prefix = "sct-runner-python-log"

    def _compress_file(self, src_path: str, src_name: str) -> list[str]:
        """
        In case of big SCT.log file, it will be split into several GZ files by bash script
        that uses minimum disc space to mitigate concern: larger SCT disks translates to higher costs.
        Also, GZ is used instead of TAR.GZ because of the same concern
        and because the TAR cli cannot be used to read the anonymous pipeline,
        only files, that will double the used space.
        """
        if os.path.getsize(src_path) < self.too_big_log_size:
            return [super()._compress_file(src_path, src_name)]
        else:
            runner = LocalCmdRunner()
            runner.run(
                f"bash {os.path.join(os.path.dirname(__file__), 'log_archive.sh')} "
                f"{src_path} {self.too_big_log_size} {src_name}"
            )
            res = runner.run(f"ls *{src_name}.zst")
            return res.stdout.rstrip("\n").split("\n")

    def create_archive_and_upload(self) -> list[str]:
        file_archives = self.archive_to_tarfile(os.path.join(self.local_dir, "sct.log"), add_test_id_to_archive=True)
        s3_links = []

        def _upload_and_cleanup(file_archive):
            link = upload_archive_to_s3(file_archive, f"{self.test_id}/{self.current_run}")
            remove_files(file_archive)
            return link

        parallel = ParallelObject(file_archives, timeout=3600, num_workers=min(len(file_archives), 4))
        results = parallel.run(_upload_and_cleanup, ignore_exceptions=True)
        for result in results:
            if result.exc:
                LOGGER.error("Failed to upload archive chunk: %s", result.exc)
            else:
                s3_links.append(result.result)

        remove_files(self.local_dir)
        return s3_links


class KubernetesAPIServerLogCollector(BaseSCTLogCollector):
    """Gather K8S API server logs."""

    log_entities = [
        DirLog(name="kube-apiserver/*", search_locally=True),
    ]
    audit_file_name_prefix = "kube-apiserver-audit"
    api_call_stats_filename = "api-call-stats.json"

    cluster_log_type = "kubernetes-apiserver"
    cluster_dir_prefix = "k8s-"
    collect_timeout = 600

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        logfiles, apiserver_logdir = [], ""
        for ent in self.log_entities:
            output = ent.collect(None, self.local_dir, None, local_search_path=local_search_path)
            if isinstance(output, list):
                logfiles.extend(output)
            elif isinstance(output, str):
                logfiles.append(output)
        for logfile in logfiles:
            if "kube-apiserver" in logfile:
                apiserver_logdir = logfile.rsplit("/", maxsplit=1)[0]
                break
        if not apiserver_logdir:
            LOGGER.warning("No log files found at '%s' related to K8S API server", local_search_path)
            return []
        else:
            LOGGER.info("Found K8S API server logs at '%s'. Calculating API call stats", apiserver_logdir)
            self.generate_apiserver_call_stats_file(apiserver_logdir)
            return self.create_single_archive_and_upload()

    def generate_apiserver_call_stats_file(self, apiserver_logdir: str) -> None:
        dst_file_path = f"{apiserver_logdir}/{self.api_call_stats_filename}"
        results, results_list = {}, []

        if os.path.exists(dst_file_path):
            LOGGER.warning("Kube API call stats file already exists at '%s'", dst_file_path)
            return
        if not os.path.exists(apiserver_logdir):
            LOGGER.warning(
                "Kube API server logs dir '%s' doesn't exist. Cannot calculate Kube API call stats", apiserver_logdir
            )
            return

        # Parse the K8S API server logs
        for log_file in os.listdir(apiserver_logdir):
            if not log_file.startswith(self.audit_file_name_prefix):
                continue
            with open(f"{apiserver_logdir}/{log_file}", mode="r", encoding="utf-8") as current_log_file:
                for line in current_log_file.readlines():
                    data = json.loads(line)
                    username = data.get("user", {}).get("username")
                    if not username:
                        continue
                    if username not in results:
                        results[username] = {"user": username, "total": 0, "verbs": {}}
                    verb = data.get("verb")
                    if not verb:
                        continue
                    if verb not in results[username]["verbs"]:
                        results[username]["verbs"][verb] = 1
                    else:
                        results[username]["verbs"][verb] += 1
                    results[username]["total"] += 1

        # Sort the end data
        for result in results.values():
            result["verbs"] = OrderedDict(sorted(result["verbs"].items()))
            results_list.append(result)
        results_list = sorted(results_list, key=lambda datum: datum["total"], reverse=True)

        # Write the end data to the file
        with open(dst_file_path, mode="w", encoding="utf-8") as dst_file:
            dst_file.write(json.dumps(results_list, indent=2, sort_keys=False))
        LOGGER.info("Created K8S API call stats file at '%s'.", dst_file_path)


class KubernetesLogCollector(BaseSCTLogCollector):
    """Gather K8S logs."""

    log_entities = [
        DirLog(name="cert_manager.log", search_locally=True),
        DirLog(name="scylla_manager.log", search_locally=True),
        DirLog(name="scylla_operator.log", search_locally=True),
        DirLog(name="haproxy_ingress.log", search_locally=True),
        DirLog(name="*_cluster_events.log", search_locally=True),
        DirLog(name="kubectl.version", search_locally=True),
        DirLog(name="cluster-scoped-resources/*", search_locally=True),
        DirLog(name="namespace-scoped-resources/*", search_locally=True),
    ]
    cluster_log_type = "kubernetes"
    cluster_dir_prefix = "k8s-"
    collect_timeout = 600

    def _find_test_run_subdir_by_test_id(self, base_logdir) -> str:
        for sub_dir in next(os.walk(base_logdir))[1]:
            if sub_dir == "latest":
                continue
            sub_test_id_file = os.path.join(base_logdir, sub_dir, "test_id")
            if not os.path.isfile(sub_test_id_file):
                continue
            with open(sub_test_id_file, mode="r", encoding="utf8") as test_id_file:
                if test_id_file.read().strip() == self.test_id:
                    return os.path.join(base_logdir, sub_dir)
        return ""

    def _find_k8s_subdirs(self, test_run_logdir) -> str:
        k8s_subdirs = []
        for sub_dir in next(os.walk(test_run_logdir))[1]:
            if self.test_id[:6] not in sub_dir:
                continue
            sub_files = next(os.walk(os.path.join(test_run_logdir, sub_dir)))[2]
            if any(file_name in sub_files for file_name in ("cert_manager.log", "scylla_operator.log")):
                k8s_subdirs.append(os.path.join(test_run_logdir, sub_dir))
        return k8s_subdirs

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        try:
            base_logdir = TestConfig.base_logdir()
            test_run_logdir = self._find_test_run_subdir_by_test_id(base_logdir)
            if not test_run_logdir:
                return super().collect_logs(local_search_path=local_search_path)
            k8s_logdirs = self._find_k8s_subdirs(test_run_logdir)
            with environment(_SCT_TEST_LOGDIR=test_run_logdir):
                for k8s_logdir in k8s_logdirs:
                    if os.path.isdir(k8s_logdir) and not os.path.isdir(os.path.join(k8s_logdir, "namespaces")):
                        for _, _, current_k8s_logdir_sub_file in next(os.walk(os.path.join(k8s_logdir, ".kube"))):
                            if not current_k8s_logdir_sub_file.endswith("config"):
                                continue
                            with environment(KUBECONFIG=os.path.join(k8s_logdir, ".kube", current_k8s_logdir_sub_file)):
                                KubernetesOps.gather_k8s_logs(k8s_logdir)
                                break
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("Got following failure processing the K8S logs: %s", exc)
        return super().collect_logs(local_search_path=local_search_path)


class KubernetesMustGatherLogCollector(BaseSCTLogCollector):
    """Gather K8S logs using the 'must-gather' scylla-operator command."""

    log_entities = [
        DirLog(name="must-gather/*", search_locally=True),
    ]
    cluster_log_type = "kubernetes-must-gather"
    cluster_dir_prefix = "k8s-"
    collect_timeout = 600

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        return super().collect_logs(local_search_path=local_search_path)


class JepsenLogCollector(LogCollector):
    cluster_log_type = "jepsen-data"
    cluster_dir_prefix = "jepsen-data"

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        s3_link = []
        if self.nodes:
            jepsen_node = self.nodes[0]
            if jepsen_archive := self.archive_log_remotely(jepsen_node, "./jepsen-scylla", "jepsen-data"):
                self.receive_log(jepsen_node, jepsen_archive, self.local_dir)
                s3_link.append(
                    upload_archive_to_s3(
                        archive_path=os.path.join(self.local_dir, os.path.basename(jepsen_archive)),
                        storing_path=f"{self.test_id}/{self.current_run}",
                    )
                )
            remove_files(self.local_dir)
        return s3_link


class SSTablesCollector(BaseSCTLogCollector):
    """Collect corrupted sstables from db node."""

    cluster_log_type = "corrupted-sstables"
    cluster_dir_prefix = "corrupted-sstables"
    sstable_path_regexp = re.compile(r"[./\w\-]+\.db")

    def get_sstable_details(self, error_msg: str) -> Tuple[str, str, str, str]:
        sstable_path = self.sstable_path_regexp.findall(error_msg)[0]
        data_path, keyspace, table_dir, sstable_name = sstable_path.rsplit("/", 3)
        return f"{data_path}/{keyspace}/{table_dir}", keyspace, table_dir.split("-")[0], sstable_name

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        try:
            raw_events_file_path = Path(self.local_dir).parent.parent.parent / EVENTS_LOG_DIR / RAW_EVENTS_LOG
            with open(raw_events_file_path, "r", encoding="utf-8") as events_file:
                for raw_line in events_file.readlines():
                    event = json.loads(raw_line)
                    if event.get("type") == "CORRUPTED_SSTABLE" and event.get("severity") == "CRITICAL":
                        try:
                            sstable_dir, keyspace, table_name, sstable_name = self.get_sstable_details(
                                event.get("line")
                            )
                            node_name = event.get("node")
                            break
                        except IndexError:
                            LOGGER.warning("Couldn't get sstable details from event line.")
                else:
                    LOGGER.info("CORRUPTED_SSTABLE error event not found. Skipping sstables collection.")
                    return []
            node: CollectingNode = [node for node in self.nodes if node.name == node_name][0]
            LOGGER.info("Collecting sstables for node %s...", node.name)
            result = node.remoter.run(f"nodetool snapshot {keyspace} -cf {table_name}")
            try:
                snapshot_dir = result.stdout.split("Snapshot directory: ")[1].strip()
            except IndexError:
                LOGGER.error("Cannot extract snapshot directory from stdout: %s", result.stdout)
                return []
            snapshot_path = f"{sstable_dir}/snapshots/{snapshot_dir}"
            s3_link = upload_remote_files_directly_to_s3(
                node.ssh_login_info,
                [snapshot_path],
                s3_bucket=S3Storage.bucket_name,
                s3_key=f"{self.test_id}/{self.current_run}/corrupted-sstables-{keyspace}-{table_name}.tar.gz",
                max_size_gb=20,
                public_read_acl=True,
            )
            if not s3_link:
                # upload malformed sstable along with several others and schema file
                malformed_files = node.remoter.run(
                    f"ls {snapshot_path}/{sstable_name.rsplit('-', 1)[0]}*", ignore_status=True
                ).stdout.split()
                recent_sstables = node.remoter.run(f"ls -t {snapshot_path}/m?-* | head -n30").stdout.split()
                s3_link = upload_remote_files_directly_to_s3(
                    node.ssh_login_info,
                    malformed_files + recent_sstables + [f"{snapshot_path}/schema.cql"],
                    s3_bucket=S3Storage.bucket_name,
                    s3_key=f"{self.test_id}/{self.current_run}/corrupted-sstables-{keyspace}-{table_name}.tar.gz",
                    max_size_gb=80,
                    public_read_acl=True,
                )
        except Exception as error:
            LOGGER.exception("failed collecting malformed sstables:\n%s", error, exc_info=error)
            return []
        return [s3_link]


class SSLConfCollector(BaseSCTLogCollector):
    """
    Cluster SSL/TLS configuration collector.

    Collects all SSL/TLS artifacts generated by the SCT runner for the test.
    This includes:
        - Certificates and keys for nodes and the CA
        - Java truststore for c-s commands
        - cqlshrc configuration file
    """

    log_entities = [
        DirLog(name="ssl_conf/*", search_locally=True),
    ]
    cluster_log_type = "ssl-conf"


class DiagnosticsLogCollector(BaseSCTLogCollector):
    log_entities = [
        DirLog(name="diagnostics/*", search_locally=True),
    ]
    cluster_log_type = "diagnostics"

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        # Diagnostics artifacts are optional - they are produced only when a diagnostics collector
        # (e.g. MV/SI collector) runs during the test. Unlike other BaseSCTLogCollector subclasses,
        # absence of these files is not a failure, so don't raise when nothing was collected.
        for ent in self.log_entities:
            ent.collect(None, self.local_dir, None, local_search_path=local_search_path)
        if not os.listdir(self.local_dir):
            LOGGER.debug("No diagnostics artifacts found - nothing to collect for %s", self.cluster_log_type)
            return []
        return self.create_archive_and_upload()


class Collector:
    """Collector instance

    Collector instance which should be run to collect logs and additional info
    as separate stage in pipeline on as subcommand in hydra

    """

    def __init__(self, test_id=None, test_dir=None, params=None):
        """Constructor of Collector object

        Build Collector instance to run collecting log processes for running instances

        Keyword Arguments:
            test_id {str} -- Test Id. Name of hydra docker or from log file. if
                             not defined, then test id will be search localy (default: {None})
            test_dir {str} -- where to search and store log files (default: {None})
            params  {SCTConfiguration}  -- SCTConfiguration object (sdcm/sct_config.py)
        """
        self.base_dir = os.environ.get("HOME")
        self._test_id = test_id
        self.backend = params["cluster_backend"]
        self.params = params
        self.storage_dir = None
        self._test_dir = test_dir
        self.db_cluster = []
        self.monitor_set = []
        self.siren_manager_set = []
        self.vector_store_set = []
        self.loader_set = []
        self.kubernetes_set = []
        self.sct_set = []
        self.cluster_log_collectors = {}
        self.localhost = None
        if self.backend.startswith("k8s"):
            self.cluster_log_collectors |= {
                KubernetesLogCollector: self.kubernetes_set,
                KubernetesMustGatherLogCollector: self.kubernetes_set,
                KubernetesAPIServerLogCollector: self.kubernetes_set,
            }
        db_collector = (
            CassandraLogCollector if params.get("db_type") in ("cassandra", "mixed_cassandra") else ScyllaLogCollector
        )
        self.cluster_log_collectors |= {
            db_collector: self.db_cluster,
            SchemaLogCollector: self.sct_set,
            FailureStatisticsCollector: self.sct_set,
            BaseSCTLogCollector: self.sct_set,
            PythonSCTLogCollector: self.sct_set,
            LoaderLogCollector: self.loader_set,
            MonitorLogCollector: self.monitor_set,
            SirenManagerLogCollector: self.siren_manager_set,
            VectorStoreLogCollector: self.vector_store_set,
            SSTablesCollector: self.db_cluster,
            JepsenLogCollector: self.loader_set,
            DiagnosticsLogCollector: self.sct_set,
        }
        if self.params.get("server_encrypt") or self.params.get("client_encrypt"):
            self.cluster_log_collectors[SSLConfCollector] = self.sct_set

    @property
    def test_id(self):
        return self._test_id

    @cached_property
    def tags(self):
        return TestConfig().common_tags()

    @property
    def sct_result_dir(self):
        return self._test_dir if self._test_dir else os.path.join(self.base_dir, "sct-results")

    def define_test_id(self):
        if not self._test_id:
            self._test_id = search_test_id_in_latest(self.sct_result_dir)

    def find_and_append_cloud_manager_instance_to_collecting_nodes(self):
        try:
            from cluster_cloud import get_manager_instance_by_cluster_id  # noqa: PLC0415
        except ImportError:
            LOGGER.error("Couldn't collect Siren manager logs, cluster_cloud module isn't installed")
            return

        cloud_cluster_id = self.params.get("cloud_cluster_id")
        if not cloud_cluster_id:
            LOGGER.error("Cloud cluster id is not found. Probably the cluster has not been created")
            return

        try:
            instance = get_manager_instance_by_cluster_id(cluster_id=cloud_cluster_id)
            if not instance:
                raise ValueError(f"Cloud manager for the cluster {cloud_cluster_id} not found")
        except Exception as exc:  # noqa: BLE001
            LOGGER.error("Failed to get cloud manager instance. Error: %s", exc)
            return

        LOGGER.info("Manager instance: %s", instance)

        ip_address = instance["privateip"] if instance["publicip"].startswith("proxy://") else instance["publicip"]
        ssh_login_info = {
            "hostname": ip_address,
            "user": "centos",
            "key_file": self.params.get("cloud_credentials_path"),
        }

        LOGGER.info("Manager instance ssh_login_info: %s", ssh_login_info)

        self.siren_manager_set.append(
            CollectingNode(
                name=instance["externalid"],
                ssh_login_info=ssh_login_info,
                instance=instance,
                global_ip=ip_address,
            ),
        )

    def get_aws_ip_address(self, instance):
        return (
            instance["PublicIpAddress"]
            if ssh_connection_ip_type(self.params) == "public"
            else instance["PrivateIpAddress"]
        )

    def get_aws_instances_by_testid(self):
        instances = list_instances_aws({"TestId": self.test_id}, running=True)
        filtered_instances = filter_aws_instances_by_type(instances)

        node_types = {
            "db_nodes": ("db_cluster", "ami_db_scylla_user", "scylla-db"),
            "monitor_nodes": ("monitor_set", "ami_monitor_user", "monitor"),
            "loader_nodes": ("loader_set", "ami_loader_user", "loader"),
            "kubernetes_nodes": ("kubernetes_set", "ami_loader_user", "loader"),
            "vs_nodes": ("vector_store_set", "ami_vector_store_user", "vector-store"),
        }
        for node_type, (attr, user_key, node_tag) in node_types.items():
            for instance in filtered_instances[node_type]:
                name = next((tag["Value"] for tag in instance["Tags"] if tag["Key"] == "Name"), None)
                ssh_login_info = {
                    "hostname": self.get_aws_ip_address(instance),
                    "user": self.params.get(user_key),
                    "key_file": self.params.get("user_credentials_path"),
                }
                getattr(self, attr).append(
                    CollectingNode(
                        name=name,
                        ssh_login_info=ssh_login_info,
                        instance=instance,
                        global_ip=self.get_aws_ip_address(instance),
                        tags={**self.tags, "NodeType": node_tag},
                    )
                )

        if self.params.get("use_cloud_manager"):
            self.find_and_append_cloud_manager_instance_to_collecting_nodes()

    def get_gce_ip_address(self, instance):
        return (
            gce_public_addresses(instance)[0]
            if ssh_connection_ip_type(self.params) == "public"
            else gce_private_addresses(instance)[0]
        )

    def get_gce_instances_by_testid(self):
        instances = list_instances_gce({"TestId": self.test_id}, running=True)
        filtered_instances = filter_gce_instances_by_type(instances)
        for instance in filtered_instances["db_nodes"]:
            self.db_cluster.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": self.params.get("gce_image_username"),
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": gce_meta_to_dict(instance.metadata).get("NodeType", "scylla-db"),
                    },
                )
            )
        for instance in filtered_instances["monitor_nodes"]:
            self.monitor_set.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": self.params.get("gce_image_username"),
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": "monitor",
                    },
                )
            )
        for instance in filtered_instances["loader_nodes"]:
            self.loader_set.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": self.params.get("gce_image_username"),
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": "loader",
                    },
                )
            )
        for instance in filtered_instances["kubernetes_nodes"]:
            self.kubernetes_set.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": self.params.get("gce_image_username"),
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": "loader",
                    },
                )
            )
        if self.params.get("use_cloud_manager"):
            self.find_and_append_cloud_manager_instance_to_collecting_nodes()

    def create_collecting_nodes(self):
        try:
            provisioners = provisioner_factory.discover_provisioners(backend=self.backend, test_id=self.test_id)
            # NOTE: discovered provisioners may report overlapping sets of instances, i.e. when there is
            #       one provisioner per availability zone of the same region. Collecting one node more
            #       than once makes the parallel collectors race for the same remote archive paths and
            #       corrupt them, so keep a single entry per instance name.
            instances = {}
            for provisioner in provisioners:
                for instance in provisioner.list_instances():
                    instances.setdefault(instance.name, instance)
            collecting_nodes = [
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": instance.public_ip_address or instance.private_ip_address,
                        "user": instance.user_name,
                        "key_file": f"~/.ssh/{instance.ssh_key_name}",
                    },
                    instance=instance,
                    global_ip=instance.public_ip_address or instance.private_ip_address,
                    tags=instance.tags,
                )
                for instance in instances.values()
            ]
            for c_node in collecting_nodes:
                match c_node.tags.get("NodeType"):
                    case "scylla-db" | "oracle-db":
                        self.db_cluster.append(c_node)
                    case "monitor":
                        self.monitor_set.append(c_node)
                    case "loader":
                        self.loader_set.append(c_node)
            if self.params.get("use_cloud_manager"):
                self.find_and_append_cloud_manager_instance_to_collecting_nodes()
        except ProvisionerError:
            LOGGER.debug("get_running_cluster_sets: unknown backend type: %s", self.backend)

    def get_docker_instances_by_testid(self):
        instances = list_instances_gce({"TestId": self.test_id}, running=True)
        filtered_instances = filter_gce_instances_by_type(instances)
        for instance in filtered_instances["db_nodes"]:
            self.db_cluster.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": "scylla-test",
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": "scylla-db",
                    },
                )
            )
        self.monitor_set.append(
            CollectingNode(
                name=f"monitor-node-{self.test_id}-0",
                global_ip="127.0.0.1",
                grafana_ip=get_docker_bridge_gateway(LocalCmdRunner()),
                tags={
                    **self.tags,
                    "NodeType": "monitor",
                },
            )
        )
        for instance in filtered_instances["loader_nodes"]:
            self.loader_set.append(
                CollectingNode(
                    name=instance.name,
                    ssh_login_info={
                        "hostname": self.get_gce_ip_address(instance),
                        "user": "scylla-test",
                        "key_file": self.params.get("user_credentials_path"),
                    },
                    instance=instance,
                    global_ip=self.get_gce_ip_address(instance),
                    tags={
                        **self.tags,
                        "NodeType": "loader",
                    },
                )
            )

    def _add_xcloud_node_to_collecting_set(
        self, cluster_id: str, node_data: dict, node_type: str, collecting_set: list, ssh_method_name: str
    ) -> None:
        node_id = node_data.get("id")
        ssh_login_info = getattr(self.localhost, ssh_method_name)(
            node=XCloudNodeMock(
                _cluster_id=cluster_id, _node_id=node_id, parent_cluster=XCloudParentClusterMock(self.params)
            )
        )

        collecting_set.append(
            CollectingNode(name=str(node_id), ssh_login_info=ssh_login_info, tags={**self.tags, "NodeType": node_type})
        )

    def get_xcloud_instances_by_testid(self):
        xcloud_provider = self.params.get("xcloud_provider")
        if xcloud_provider == "aws":
            self.get_aws_instances_by_testid()
        elif xcloud_provider == "gce":
            self.get_gce_instances_by_testid()

        if not self.localhost.xcloud_connect_supported(self.params):
            LOGGER.warning("XCloud connectivity is not supported, can't collect db logs")
            return

        TestConfig().configure_xcloud_connectivity(self.localhost, self.params)

        api_client = ScyllaCloudAPIClient(
            api_url=self.params.cloud_env_credentials["base_url"],
            auth_token=self.params.cloud_env_credentials["api_token"],
        )

        account_id = api_client.get_account_details().get("accountId")
        clusters = api_client.get_clusters(account_id=account_id, enriched=True)
        LOGGER.info("Found %s cluster(s) in Scylla Cloud account", len(clusters))

        for cluster_data in clusters:
            cluster_name = cluster_data.get("clusterName", "")
            cluster_id = cluster_data.get("id")

            if self.test_id and str(self.test_id)[:8] in cluster_name:
                break
        else:
            LOGGER.info("No cluster found in Scylla Cloud account matching test_id: %s", self.test_id)
            return

        cluster_nodes = api_client.get_cluster_nodes(account_id=account_id, cluster_id=cluster_id, enriched=True)
        for node_data in cluster_nodes:
            self._add_xcloud_node_to_collecting_set(
                cluster_id, node_data, "scylla-db", self.db_cluster, "xcloud_connect_get_ssh_address"
            )

        if self.params.get("n_vector_store_nodes") > 0:
            try:
                dc_id = cluster_data.get("dataCenters", [{}])[0].get("id")
                vs_info = api_client.get_vector_search_nodes(account_id=account_id, cluster_id=cluster_id, dc_id=dc_id)
                vs_node_list = [node for az in vs_info.get("availabilityZones", []) for node in az.get("nodes", [])]

                for vs_node_data in vs_node_list:
                    self._add_xcloud_node_to_collecting_set(
                        cluster_id,
                        vs_node_data,
                        "vector-store",
                        self.vector_store_set,
                        "xcloud_connect_get_vs_ssh_address",
                    )
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning("Failed to add Vector Store nodes for log collection: %s", exc)

        try:
            manager_node_data = {"id": f"manager-{cluster_id}"}
            self._add_xcloud_node_to_collecting_set(
                cluster_id,
                manager_node_data,
                "manager",
                self.siren_manager_set,
                "xcloud_connect_get_manager_ssh_address",
            )
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("Failed to add Manager node for log collection: %s", exc)

    def get_baremetal_instances_by_testid(self):
        """Get baremetal instances from the baremetal config file.

        Baremetal nodes are statically configured via a JSON config file
        retrieved from S3 via KeyStore. This method reads the config and
        creates CollectingNode instances for db_nodes, loader_nodes, and monitor_nodes.
        """
        s3_baremetal_config = self.params.get("s3_baremetal_config")
        if not s3_baremetal_config:
            LOGGER.warning("No s3_baremetal_config parameter found, cannot collect baremetal logs")
            return

        try:
            baremetal_info = KeyStore().get_baremetal_config(s3_baremetal_config)
        except Exception as exc:  # noqa: BLE001
            LOGGER.error("Failed to get baremetal config from KeyStore: %s", exc)
            return

        user_credentials_path = self.params.get("user_credentials_path")
        run_ip_type = ssh_connection_ip_type(self.params)

        node_types = {
            "db_nodes": ("db_cluster", "scylla-db"),
            "loader_nodes": ("loader_set", "loader"),
            "monitor_nodes": ("monitor_set", "monitor"),
        }

        for config_key, (attr, node_tag) in node_types.items():
            node_config = baremetal_info.get(config_key, {})
            ssh_username = node_config.get("username", "root")
            node_list = node_config.get("node_list", [])
            ip_type = node_config.get("ip_ssh_connections") or run_ip_type

            for idx, node_info in enumerate(node_list):
                private_ip = node_info.get("private_ip")
                public_ip = node_info.get("public_ip", private_ip)
                # `private_ip` is required in the hosts config (`NodeInfo`): the run itself can't start without it, so
                # a host with only a public address took no part in the run and has no logs to collect
                if not private_ip and not node_info.get("access"):
                    LOGGER.warning("No address found for baremetal node %s-%d, skipping", config_key, idx)
                    continue

                node_name = f"{node_tag}-node-{self.test_id[:8]}-{idx}"
                ssh_login_info = {"user": ssh_username, "key_file": user_credentials_path}
                try:
                    ssh_login_info |= host_ssh_address(node_info, ip_type, self.localhost)
                except Exception as exc:  # noqa: BLE001
                    # A lab access lookup that fails loses this host's logs only, not the other hosts'
                    LOGGER.warning("Can't reach baremetal node %s-%d, skipping: %s", config_key, idx, exc)
                    continue

                collecting_node = CollectingNode(
                    name=node_name,
                    ssh_login_info=ssh_login_info,
                    instance=None,
                    global_ip=public_ip or private_ip,
                    tags={
                        **self.tags,
                        # The monitor's install directory is named after the run (MonitorSetPhysical)
                        "TestId": self.test_id,
                        "NodeType": node_tag,
                    },
                )
                getattr(self, attr).append(collecting_node)

        LOGGER.info(
            "Baremetal log collection: found %d db nodes, %d loader nodes, %d monitor nodes",
            len(self.db_cluster),
            len(self.loader_set),
            len(self.monitor_set),
        )

    def get_running_cluster_sets(self, backend):
        if backend in ("aws", "aws-siren", "k8s-eks"):
            self.get_aws_instances_by_testid()
        elif backend in ("gce", "gce-siren", "k8s-gke"):
            self.get_gce_instances_by_testid()
        elif backend == "docker":
            self.get_docker_instances_by_testid()
        elif backend == "xcloud":
            self.get_xcloud_instances_by_testid()
        elif backend == "baremetal":
            self.get_baremetal_instances_by_testid()
        else:
            self.create_collecting_nodes()

    def run(self):
        """Run collect logs process as standalone operation

        Run collect log operations as standalon process or run
        as single stage in pipeline for defined cluster sets

        Returns:
            tuple: (results dict, error_msg str or None)
                - results: dict of collected logs by cluster type
                - error_msg: error message if critical collectors failed, None otherwise
        """
        results = {}
        failed_critical_collectors = []
        self.localhost = LocalHost(user_prefix=self.params.get("user_prefix"), test_id=self.test_id)

        self.define_test_id()
        if not self.test_id:
            LOGGER.warning("No test_id provided or found")
            return results, None
        self.get_running_cluster_sets(self.backend)

        local_dir_with_logs = get_testrun_dir(self.sct_result_dir, self.test_id)
        LOGGER.info("Found sct result directory with logs: %s", local_dir_with_logs)

        self.create_base_storage_dir(local_dir_with_logs)
        LOGGER.info("Created directory to storing collected logs: %s", self.storage_dir)
        for cluster_log_collector, nodes in self.cluster_log_collectors.items():
            log_collector = cluster_log_collector(
                nodes, test_id=self.test_id, storage_dir=self.storage_dir, params=self.params
            )
            LOGGER.info("Start collect logs for cluster %s", log_collector.cluster_log_type)
            try:
                if result := log_collector.collect_logs(local_search_path=local_dir_with_logs):
                    results[log_collector.cluster_log_type] = result
                    LOGGER.info("collected data for %s\n%s\n", log_collector.cluster_log_type, result)
                else:
                    LOGGER.warning("There are no logs collected for %s", log_collector.cluster_log_type)
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning(
                    "%s is not able to collect logs. Moving to the next log collector",
                    log_collector.__class__.__name__,
                    exc_info=True,
                )
                # Track critical collector failures (SCT runner logs)
                # Check if collector is BaseSCTLogCollector or any of its subclasses
                if issubclass(cluster_log_collector, BaseSCTLogCollector):
                    failed_critical_collectors.append((log_collector.cluster_log_type, str(exc)))

        self.localhost.destroy()

        # Prepare error message if critical SCT logs are missing, but don't raise yet
        # Allow caller to handle the error after uploading logs to Argus
        error_msg = None
        if failed_critical_collectors:
            error_msg = "Failed to collect critical SCT runner logs: " + ", ".join(
                f"{collector_type} ({error})" for collector_type, error in failed_critical_collectors
            )
            LOGGER.error(error_msg)

        return results, error_msg

    def create_base_storage_dir(self, test_dir=None):
        date_time_formatted = datetime.datetime.now().strftime("%Y%m%d-%H%M%S-%f")
        log_dir = os.path.basename(test_dir) if test_dir else date_time_formatted
        self.storage_dir = os.path.join(self.sct_result_dir, log_dir, "collected_logs")
        os.makedirs(self.storage_dir, exist_ok=True)
        if not os.path.exists(os.path.join(os.path.dirname(self.storage_dir), "test_id")):
            with open(os.path.join(os.path.dirname(self.storage_dir), "test_id"), "w", encoding="utf-8") as f:
                f.write(self.test_id)


class SchemaLogCollector(BaseSCTLogCollector):
    log_entities = [
        FileLog(name="schema.log", search_locally=True),
        FileLog(name="system_schema_tables.log", search_locally=True),
        FileLog(name="system_truncated.log", search_locally=True),
        FileLog(name="schema_with_internals.log", search_locally=True),
        FileLog(name="system_tablets.log", search_locally=True),
    ]
    cluster_log_type = "schema-logs"
    cluster_dir_prefix = "schema-logs"

    def collect_logs(self, local_search_path: Optional[str] = None) -> list[str]:
        # the schema is dumped only when a DB node was ready at teardown, so a run that never got
        # Scylla up has none; that is not a lost runner log and must not fail the collection
        for ent in self.log_entities:
            ent.collect(None, self.local_dir, None, local_search_path=local_search_path)
        if not os.listdir(self.local_dir):
            LOGGER.warning("No schema dumps found for %s; no DB node was ready to dump the schema", self.test_id)
            return []
        return self.create_archive_and_upload()


class FailureStatisticsCollector(LogCollector):
    """Failure diagnostic statistics log collector

    Collects diagnostic files generated on test failure:
    - nodetool status, gossipinfo, compactionstats outputs
    - scylla-doctor vitals and logs (if enabled)

    Extends:
        LogCollector
    """

    log_entities = [
        FileLog(name="nodetool_status_failure.log", search_locally=True),
        FileLog(name="nodetool_gossipinfo_failure_*", search_locally=True),
        FileLog(name="nodetool_compactionstats_failure_*", search_locally=True),
        FileLog(name="scylla_doctor_*_vitals.json", search_locally=True),
        FileLog(name="scylla_doctor_*_logs.tar.gz", search_locally=True),
    ]
    cluster_log_type = "failure-statistics"
    cluster_dir_prefix = "failure-statistics"


def check_archive(remoter, path: str) -> bool:
    """Ensure that given path is a good and not empty archive."""
    if path.endswith(".tar.gz"):
        cmd = f"tar tzf '{path}'"
    elif path.endswith(".tar.zst"):
        cmd = f"tar --zstd -tf '{path}'"
    elif path.endswith(".zip"):
        cmd = f"unzip -qql '{path}'"
    elif path.endswith(".zst"):
        cmd = f"zstd -t '{path}' && zstd -lv '{path}'"
    elif path.endswith(".gz"):
        cmd = f"gzip -t '{path}' && gzip -lv '{path}'"
    else:
        raise ValueError(f"Unsupported archive type: {path}")
    result = remoter.run(cmd, ignore_status=True)
    archive_is_ok = result.ok and bool(result.stdout.strip())
    if not archive_is_ok:
        LOGGER.error(
            "Archive `%s' is corrupted: `%s' returns %d\n-- STDOUT: --\n%s\n\n-- STDERR: --\n%s",
            path,
            cmd,
            result.exit_status,
            result.stdout,
            result.stderr,
        )

    return archive_is_ok


def upload_archive_to_s3(archive_path: str, storing_path: str) -> Optional[str]:
    if not check_archive(LocalCmdRunner(), archive_path):
        LOGGER.error("File `%s' will not be uploaded", archive_path)
        return None
    return S3Storage().upload_file(file_path=archive_path, dest_dir=storing_path, public=False)


class XCloudParentClusterMock:
    def __init__(self, params):
        self.params = params
        # Add any other attributes needed for compatibility


@dataclass
class XCloudNodeMock:
    _cluster_id: str
    _node_id: str
    parent_cluster: XCloudParentClusterMock
    _instance_name: str = None

    def __post_init__(self):
        if self._instance_name is None:
            self._instance_name = self._node_id
