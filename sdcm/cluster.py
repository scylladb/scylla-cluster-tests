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
# Copyright (c) 2016 ScyllaDB

from __future__ import annotations

import contextlib
import copy
import ipaddress
import itertools
import json
import logging
import os
import queue
import random
import re
import shlex
import shutil
import socket
import ssl
import sys
import tempfile
import threading
import time
import traceback
import uuid
from collections import Counter, defaultdict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import ROUND_UP, Decimal
from functools import cached_property, lru_cache, partial, wraps
from pathlib import Path
from textwrap import dedent
from typing import IO, Any, AnyStr, Callable, ContextManager, Dict, Iterable, List, Literal, Optional, Set, Union

import packaging.version
import requests
import yaml
from azure.core.exceptions import ResourceNotFoundError as AzureResourceNotFoundError
from cassandra import ConsistencyLevel, DriverException
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster as ClusterDriver
from cassandra.cluster import ConnectionShutdown, ControlConnectionQueryFallback, NoHostAvailable
from cassandra.policies import LoadBalancingPolicy, RackAwareRoundRobinPolicy, RetryPolicy, WhiteListRoundRobinPolicy
from cassandra.query import SimpleStatement
from google.cloud.exceptions import GoogleCloudError
from invoke.exceptions import Failure, UnexpectedExit
from invoke.runners import Result
from paramiko import SSHException
from pydantic import BaseModel
from tenacity import RetryError

from argus.client.sct.types import LogLink
from argus.common.enums import ResourceState
from sdcm import mgmt, wait
from sdcm.coredump import CoredumpExportSystemdThread
from sdcm.db_log_reader import DbLogReader
from sdcm.exceptions import (
    FirewallNotDisabled,
    KillNemesis,
    NodeNotReady,
    SstablesNotFound,
    WaitForTimeoutError,
)
from sdcm.keystore import KeyStore
from sdcm.log import SDCMAdapter
from sdcm.logcollector import (
    GrafanaScreenShot,
    LoaderLogCollector,
    MonitorLogCollector,
    PrometheusSnapshots,
    ScyllaLogCollector,
    collect_diagnostic_data,
    save_kallsyms_map,
    upload_archive_to_s3,
)
from sdcm.mgmt import AnyManagerCluster, ScyllaManagerError
from sdcm.mgmt.common import get_manager_repo, get_manager_scylla_backend
from sdcm.node_exporter_setup import NODE_EXPORTER_DEFAULT_PORT, NodeExporterSetup
from sdcm.paths import (
    SCYLLA_MANAGER_AGENT_YAML_PATH,
    SCYLLA_MANAGER_TLS_CERT_FILE,
    SCYLLA_MANAGER_TLS_KEY_FILE,
    SCYLLA_MANAGER_YAML_PATH,
    SCYLLA_PROPERTIES_PATH,
    SCYLLA_YAML_PATH,
)
from sdcm.prometheus import AlertSilencer, PrometheusAlertManagerListener, start_metrics_server
from sdcm.provision.azure.kms_provider import AzureKmsProvider
from sdcm.provision.common.configuration_script import ConfigurationScriptBuilder
from sdcm.provision.common.utils import (
    CVE_2026_98432_NFT_TABLE,
    configure_vector_target_script,
    disable_daily_apt_triggers,
)
from sdcm.provision.common.utils import (
    disable_firewall as disable_firewall_script,
)
from sdcm.provision.gce.kms_provider import GcpKmsProvider
from sdcm.provision.helpers.certificate import (
    CA_CERT_FILE,
    CA_KEY_FILE,
    JKS_TRUSTSTORE_FILE,
    TLSAssets,
    create_certificate,
    export_pem_cert_to_pkcs12_keystore,
    install_client_certificate,
    install_encryption_at_rest_files,
)
from sdcm.provision.network_configuration import (
    ScyllaNetworkConfiguration,
    network_interfaces_count,
)
from sdcm.provision.scylla_yaml import ScyllaYamlNodeAttrBuilder
from sdcm.provision.scylla_yaml.certificate_builder import ScyllaYamlCertificateAttrBuilder
from sdcm.provision.scylla_yaml.cluster_builder import ScyllaYamlClusterAttrBuilder
from sdcm.provision.scylla_yaml.scylla_yaml import ScyllaYaml
from sdcm.remote import (
    LOCALRUNNER,
    NETWORK_EXCEPTIONS,
    RemoteCmdRunnerBase,
    RetryableNetworkException,
    shell_script_cmd,
)
from sdcm.remote.agent_cmd_runner import AgentCmdRunner
from sdcm.remote.libssh2_client import UnexpectedExit as Libssh2_UnexpectedExit
from sdcm.remote.remote_file import dict_to_yaml_file, remote_file, yaml_file_to_dict
from sdcm.remote.remote_long_running import run_long_running_cmd
from sdcm.sct_events import Severity
from sdcm.sct_events.base import LogEvent, add_severity_limit_rules, max_severity
from sdcm.sct_events.continuous_event import ContinuousEventsRegistry
from sdcm.sct_events.database import (
    SYSTEM_ERROR_EVENTS,
    SYSTEM_ERROR_EVENTS_PATTERNS,
    ScyllaHelpErrorEvent,
    ScyllaYamlUpdateEvent,
    get_system_error_events_patterns,
)
from sdcm.sct_events.decorators import raise_event_on_failure
from sdcm.sct_events.filters import EventsSeverityChangerFilter
from sdcm.sct_events.grafana import set_grafana_url
from sdcm.sct_events.health import ClusterHealthValidatorEvent
from sdcm.sct_events.nodetool import NodetoolEvent
from sdcm.sct_events.system import (
    INSTANCE_STATUS_EVENTS_PATTERNS,
    AwsKmsEvent,
    InfoEvent,
    SpotTerminationEvent,
    TestFrameworkEvent,
)
from sdcm.sct_provision.aws.user_data import ScyllaUserDataBuilder
from sdcm.snitch_configuration import SnitchConfig
from sdcm.test_config import TestConfig
from sdcm.utils import cdc, properties
from sdcm.utils.adaptive_timeouts import AdaptiveTimeoutStore, Operations, adaptive_timeout
from sdcm.utils.apt import apt_cmd, apt_lock_wait
from sdcm.utils.auto_ssh import AutoSshContainerMixin
from sdcm.utils.aws_kms import AwsKms
from sdcm.utils.azure_utils import AzureService
from sdcm.utils.benchmarks import ScyllaClusterBenchmarkManager
from sdcm.utils.ci_tools import get_test_name
from sdcm.utils.cloud_backends import backend_to_cloud, instance_provision_for
from sdcm.utils.cloud_catalog.cost import InstanceRate, get_hourly_rate
from sdcm.utils.common import (
    PageFetcher,
    S3Storage,
    ScyllaCQLSession,
    download_dir_from_cloud,
    generate_random_string,
    get_data_dir_path,
    get_sct_root_path,
    normalize_ipv6_url,
    prepare_and_start_saslauthd_service,
    raise_exception_in_thread,
    verify_scylla_repo_file,
)
from sdcm.utils.context_managers import DbNodeLogger
from sdcm.utils.cost_reporting import ON_DEMAND, SPOT, instance_cost_item, price_tags, report_cost_items
from sdcm.utils.cql_utils import cql_quote_if_needed
from sdcm.utils.curl import curl_with_retry
from sdcm.utils.database_query_utils import is_system_keyspace
from sdcm.utils.decorators import NoValue, log_run_info, optional_cached_property, optional_stage, retrying
from sdcm.utils.distro import Distro
from sdcm.utils.docker_utils import ContainerManager, NotFound, docker_hub_login
from sdcm.utils.features import get_enabled_features, is_tablets_feature_enabled
from sdcm.utils.file import File
from sdcm.utils.gcp_kms import GcpKms
from sdcm.utils.grafana_api import (
    DEFAULT_GRAFANA_TIMEOUT,
    GRAFANA_ANNOTATIONS_API_PATH,
    upload_dashboard,
)
from sdcm.utils.health_checker import (
    CHECK_NODE_HEALTH_MAX_RETRY_DELAY,
    CHECK_NODE_HEALTH_RETRIES,
    check_group0_tokenring_consistency,
    check_node_status_in_gossip_and_nodetool_status,
    check_nodes_status,
    check_nulls_in_peers,
    check_schema_agreement_in_gossip_and_peers,
    check_schema_version,
)
from sdcm.utils.install import InstallMode
from sdcm.utils.ldap import (
    DEFAULT_PWD_SUFFIX,
    LDAP_BASE_OBJECT,
    LDAP_PASSWORD,
    LDAP_PORT,
    LDAP_SSH_TUNNEL_LOCAL_PORT,
    LDAP_USERS,
)
from sdcm.utils.minicloud.endpoint import MINICLOUD_GUEST_CA_URL, is_minicloud_active
from sdcm.utils.minicloud.io_properties import override_content
from sdcm.utils.minicloud.preflight import scylla_reserve_memory
from sdcm.utils.net import get_my_ip, to_inet_ntop_format
from sdcm.utils.node import build_node_api_command
from sdcm.utils.nvme_diagnostics import collect_all_smart_logs, install_nvme_cli, store_baseline_smart_logs
from sdcm.utils.object_storage import backup_bucket_region, object_storage_endpoints
from sdcm.utils.raft import get_raft_mode, validate_raft_on_node, validate_same_raft_mode
from sdcm.utils.remote_logger import get_system_logging_thread
from sdcm.utils.replication_strategy_utils import DataCenterTopologyRfControl, ReplicationStrategy
from sdcm.utils.rpm import rpm_cmd
from sdcm.utils.sct_agent_installer import DEFAULT_AGENT_CERTS_DIR, reconfigure_agent_script
from sdcm.utils.scylla_args import ScyllaArgParser
from sdcm.utils.session import create_retry_session
from sdcm.utils.sstable.sstable_utils import SstableUtils
from sdcm.utils.version_utils import (
    SCYLLA_VERSION_RE,
    ComparableScyllaVersion,
    assume_version,
    get_gemini_version,
    get_systemd_version,
    is_enterprise,
)
from sdcm.wait import exponential_backoff_delay, wait_for_log_lines

# Test duration (min). Parameter used to keep instances produced by tests that
# are supposed to run longer than 24 hours from being killed
SCYLLA_DIR = "/var/lib/scylla"
APT_SCYLLA_SOURCE = "/etc/apt/sources.list.d/scylla.list"

# Key files Releng publishes next to the repos (scylla-pkg create_repo.py and the RPM .repo files
# use the same URLs). fetch_apt_keys() tries these before any public keyserver.
# Not mapped: downloads/gpg/scylladb-2024.gpg (491C93B9DE7496A7) is a stale copy that expired 2026-01-31.
SCYLLA_APT_KEY_URLS = {
    "A43E06657BAC99E3": "https://downloads.scylladb.com/downloads/gpg/scylladb-2024-rsa.gpg",
    "C503C686B007F39E": "https://downloads.scylladb.com/downloads/gpg/scylladb-2026-rsa.gpg",
}

DB_LOG_PATTERN_RESHARDING_START = "(?i)database - Resharding"
DB_LOG_PATTERN_RESHARDING_FINISH = "(?i)storage_service - Restarting a node in NORMAL"

SPOT_TERMINATION_CHECK_DELAY = 5
DECODING_QUEUE_POLL_SECONDS = 0.1

MINUTE_IN_SEC: int = 60
HOUR_IN_SEC: int = 60 * MINUTE_IN_SEC
MAX_TIME_WAIT_FOR_NEW_NODE_UP: int = HOUR_IN_SEC * 8
MAX_TIME_WAIT_FOR_ALL_NODES_UP: int = MAX_TIME_WAIT_FOR_NEW_NODE_UP + HOUR_IN_SEC
MAX_TIME_WAIT_FOR_DECOMMISSION: int = HOUR_IN_SEC * 6
# cooldown for this build after backtrace service failure
BACKTRACE_SERVICE_COOLDOWN_SEC: int = 15 * MINUTE_IN_SEC

# Time budget for the report `wait_db_up()` collects when it gives up on a node. It runs once
# the wait is already over, so what it delays is the caller's own failure handling.
DB_UP_DIAGNOSTICS_BUDGET: int = 90

# How long and how often `configure_remote_logging()` checks that vector.service is active.
# A unit that crashes right after start is `active` for a moment, so the check repeats after the settle time.
VECTOR_ACTIVE_TIMEOUT: int = 30
VECTOR_ACTIVE_CHECK_STEP: int = 5
VECTOR_SETTLE_TIME: int = 5
# Timeouts for the remote commands of that check, so a hung command cannot block the node setup.
# A restart waits up to 90s for vector to stop (TimeoutStopSec), so it gets a longer timeout.
VECTOR_COMMAND_TIMEOUT: int = 30
VECTOR_RESTART_TIMEOUT: int = 180

# Dumps of the live netfilter rules, in the order they are collected. iptables-save covers the
# nft backend the iptables wrappers use as well, `nft list ruleset` only adds the rules written
# natively, which the wrappers do not show.
FIREWALL_RULE_DUMP_COMMANDS = ("iptables-save", "ip6tables-save", "nft list ruleset")

# how `ss` prints a listener bound to every address of the node, per address family
CQL_WILDCARD_ADDRESSES = frozenset({"0.0.0.0", "*", "::"})

# Tools the monitoring stack's scripts need on the monitor host, installed only when missing
MONITOR_PREREQ_PACKAGES = ("curl", "unzip", "python3", "python3-pip")

# Prints what the monitor host lacks: package names from MONITOR_PREREQ_PACKAGES, `python-libs` when the
# scylla-monitoring scripts can't import their modules, `docker-group` when only root can use Docker and
# `docker` when Docker doesn't work at all
MONITOR_PREREQS_PROBE = """
    for tool in curl unzip python3; do command -v $tool > /dev/null || echo $tool; done
    if ! python3 -c "import yaml, psutil" 2> /dev/null; then
        echo python-libs
        command -v pip3 > /dev/null || echo python3-pip
    fi
    if ! docker info > /dev/null 2>&1; then
        if sudo -n docker info > /dev/null 2>&1; then echo docker-group; else echo docker; fi
    fi
"""

# Oldest Docker Engine SCT accepts on loaders and monitors, whatever its packaging (docker-ce, moby-engine,
# docker.io). 20.10 is the oldest line still shipped by the supported distros.
DOCKER_MIN_VERSION = (20, 10)
DOCKER_UNUSABLE = (
    "Docker is not running, or the SSH user can't use it, and SCT doesn't install or change Docker on this host: "
    "install and start Docker, and add the user to the `docker` group"
)

MONITOR_PYTHON_LIBS_INSTALL_SCRIPT = """
    # PEP 668 distros refuse system-wide pip installs unless asked to
    if pip3 install --help | grep -q break-system-packages; then
        PIP_ARGS=--break-system-packages
    fi
    pip3 install $PIP_ARGS pyyaml psutil
"""

DOCKER_INSTALL_SCRIPT = f"""
    install_docker() {{
        local max_retries=3
        local attempt=0
        while [ $attempt -lt $max_retries ]; do
            echo "Installing Docker (attempt $((attempt+1))/$max_retries)..."
            {curl_with_retry("https://get.docker.com", follow_redirects=True, fail_early=True, output="get-docker.sh")} && bash get-docker.sh && return 0
            attempt=$((attempt+1))
            echo "Docker installation failed, retrying in 10 seconds..."
            sleep 10
        done
        # Fallback for Rocky Linux: use CentOS repo (Rocky repo has no packages)
        # See: https://github.com/docker/docker-install/pull/557
        if . /etc/os-release && [ "$ID" = "rocky" ]; then
            echo "Falling back to CentOS Docker repo for Rocky Linux..."
            {curl_with_retry("https://download.docker.com/linux/centos/docker-ce.repo", follow_redirects=True, fail_early=True, output="/etc/yum.repos.d/docker-ce.repo")}
            dnf install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin && return 0
        fi
        echo "Docker installation failed after $max_retries attempts."
        exit 1
    }}
    # get.docker.com runs apt-get update, which fails at once while another apt holds the lists lock
    {apt_lock_wait(lock_timeout=600)}
    install_docker
    systemctl start docker
"""

# Prints where Docker keeps image layers. With the containerd image store (the default since Docker 29, and Fedora's
# moby-engine) that is containerd's root, not DockerRootDir.
DOCKER_IMAGE_STORE_PROBE = """
    if docker info --format "{{json .DriverStatus}}" | grep -q io.containerd.snapshotter; then
        echo /var/lib/containerd
    else
        docker info --format "{{.DockerRootDir}}"
    fi
"""

# Ports the monitoring stack takes on the monitor host: SCT starts it on the host network (start-all.sh -l)
MONITORING_STACK_PORTS = {
    3000: "Grafana",
    8081: "Grafana renderer",
    9090: "Prometheus",
    9093: "Alertmanager",
    9094: "Alertmanager gossip",
    3100: "Loki",
    9095: "Loki gRPC",
    9080: "Promtail",
    1514: "Promtail syslog",
}

LOGGER = logging.getLogger(__name__)


DNS_FAILURE_PATTERNS = (
    "Temporary failure resolving",
    "Could not resolve",
    "Name or service not known",
)


def _dns_resolves(node: "BaseNode", dns_host: str) -> bool:
    remoter = node.remoter
    assert remoter is not None
    result = remoter.run(
        f"getent hosts {dns_host}",
        ignore_status=True,
        verbose=False,
    )
    return getattr(result, "exit_status", 1) == 0


def _get_command_error_output(exc: Failure | UnexpectedExit | Libssh2_UnexpectedExit) -> str:
    result = getattr(exc, "result", None)
    error_output = ""
    if result is not None:
        error_output += getattr(result, "stdout", "") or ""
        error_output += getattr(result, "stderr", "") or ""
    if error_output:
        return error_output

    for arg in getattr(exc, "args", ()):
        if arg:
            error_output += str(arg)
    if error_output:
        return error_output

    return exc.__class__.__name__


def _is_dns_network_error(output: str) -> bool:
    return any(pattern in output for pattern in DNS_FAILURE_PATTERNS)


class _ScyllaSetupDnsRetryError(Exception):
    def __init__(self, original_exception: Failure | UnexpectedExit | Libssh2_UnexpectedExit):
        super().__init__(str(original_exception))
        self.original_exception = original_exception


class _ScyllaSetupNonRetryableError(Exception):
    def __init__(self, original_exception: Failure | UnexpectedExit | Libssh2_UnexpectedExit):
        super().__init__(str(original_exception))
        self.original_exception = original_exception


class NodeError(Exception):
    def __init__(self, msg=None):
        super().__init__()
        self.msg = msg

    def __str__(self):
        if self.msg is not None:
            return self.msg
        else:
            return ""


class CqlAddressUnresolvableError(Exception):
    """raised when `cql_address` is a DNS name that the sct-runner cannot resolve"""


class PrometheusSnapshotErrorException(Exception):
    pass


class ScyllaRequirementError(Exception):
    pass


class ClusterHealthCheckError(Exception):
    """Raised when one or more nodes fail their health check during parallel execution."""


class NodeStayInClusterAfterDecommission(Exception):
    """raise after decommission finished but node stay in cluster"""


class NodeCleanedAfterDecommissionAborted(Exception):
    """raise after decommission aborted and node cleaned from group0(Raft)"""


def reconfigure_vector_on_node(node, params, test_config):
    """Update vector config on a reused node to point to the current runner's vector container."""
    if params.get("logs_transport") != "vector" or not test_config.VECTOR_ADDRESS:
        return

    host, port = test_config.VECTOR_ADDRESS
    node.log.info("Reconfiguring vector to %s:%s", host, port)
    script = configure_vector_target_script(host=host, port=port)
    node.remoter.sudo(shell_script_cmd(script, quote="'"))
    node.remoter.sudo("systemctl restart vector.service")


def prepend_user_prefix(user_prefix: str, base_name: str):
    return "%s-%s" % (user_prefix, base_name)


class UserRemoteCredentials:
    def __init__(self, key_file):
        self.type = "user"
        self.key_file = key_file
        self.name = os.path.basename(self.key_file)
        self.key_pair_name = self.name

    def __str__(self):
        return "Key Pair %s -> %s" % (self.name, self.key_file)

    def write_key_file(self):
        pass

    def destroy(self):
        pass


@dataclass
class TokenRingMember:
    """Representation of a member in the token ring with hostid and IP address"""

    host_id: str
    ip_address: str

    def __getitem__(self, item):
        return getattr(self, item)


def terminate_on_failure(func):
    """Decorator for node init() that terminates the node if initialization fails.

    If initialization raises, the node's parent_cluster.terminate_node() is called
    (which collects logs and destroys the cloud instance) before re-raising.
    The console output is saved first: when SSH never came up, it is the only node-side log.
    scylla_shards=0 is passed to avoid SSH calls on a node that never completed init.
    """

    @wraps(func)
    def wrapper(self, *args, **kwargs):
        try:
            return func(self, *args, **kwargs)
        except Exception:  # noqa: BLE001
            if self.parent_cluster:
                # exc_info: print the actual failure BEFORE the log-collection/termination
                # noise below buries it — the re-raise surfaces it again only much later
                self.log.error(
                    "Failed to initialize node %s, collecting logs and terminating", self.name, exc_info=True
                )
                self.save_console_output()
                try:
                    self.parent_cluster.terminate_node(self, scylla_shards=0)
                except Exception:  # noqa: BLE001
                    self.log.error("Failed to terminate node %s after init failure", self.name)
            raise

    return wrapper


class BaseNode(AutoSshContainerMixin):
    # set by report_spot_termination(); a class default so nodes built without __init__ have it too
    spot_reclaimed = False
    CQL_PORT = 9042
    CQL_SSL_PORT = 9142
    MANAGER_AGENT_PORT = 10001
    MANAGER_SERVER_PORT = 5080
    OLD_MANAGER_PORT = 56080
    # how long `cql_address` may stay unresolvable before it is treated as a hard failure
    CQL_ADDRESS_RESOLVE_TIMEOUT = 120
    CQL_ADDRESS_RESOLVE_STEP = 5

    log = LOGGER
    _instance_type = "N/A"
    scylla_network_configuration: Optional[ScyllaNetworkConfiguration] = None

    # Class-level defaults, so that instances built by test fakes that bypass `__init__`
    # (and any subclass that does the same) still resolve these attributes.
    _public_ip_address_resolved = False
    _private_ip_address_resolved = False
    _ipv6_ip_address_resolved = False
    destroyed = False
    # Where the SSH log followers start reading the node's journal, as `journalctl --since` @<seconds since the epoch>.
    # None reads the whole journal, which is what a node created for this run wants: it holds this run's logs only,
    # boot included.
    journal_since: str | None = None
    # A host that outlives the run (bare metal) keeps one journal for every run on it
    journal_outlives_run: bool = False
    # Where the host's node_exporter serves, set by NodeExporterSetup.install on loaders and monitors
    node_exporter_port: int = NODE_EXPORTER_DEFAULT_PORT
    # a host shared with other jobs keeps its apt-daily timers and unattended-upgrades
    keeps_daily_apt_triggers: bool = False

    GOSSIP_STATUSES_FILTER_OUT = [
        "LEFT",  # in case the node was decommissioned
        "removed",  # in case the node was removed by nodetool removenode
        "BOOT",  # node during boot and not exists in the cluster yet and they will remain
        # in the gossipinfo 3 days.
        # It's expected behaviour and we won't send the error in this case
        "shutdown",  # when node was removed it may take more time to update the gossip info
    ]

    SYSTEM_EVENTS_PATTERNS = SYSTEM_ERROR_EVENTS_PATTERNS + INSTANCE_STATUS_EVENTS_PATTERNS

    def __init__(
        self,
        name,
        parent_cluster,
        ssh_login_info=None,
        base_logdir=None,
        node_prefix=None,
        dc_idx=0,
        rack=0,
        after_config=None,
    ):
        self.name = name
        self.rack = rack
        self.parent_cluster = parent_cluster  # reference to the Cluster object that the node belongs to
        self.test_config = TestConfig()
        self.ssh_login_info = ssh_login_info
        self.logdir = os.path.join(base_logdir, self.name) if base_logdir else None
        self.dc_idx = dc_idx
        self.after_config = after_config  # Optional callback to configure node after install, before startup

        self._containers = {}
        self.is_seed = False

        self.remoter: Optional[RemoteCmdRunnerBase] = None

        self._spot_monitoring_thread = None
        self._journal_thread = None
        self._docker_log_process = None
        self._public_ip_address_cached = None
        self._private_ip_address_cached = None
        self._ipv6_ip_address_cached = None
        self._public_ip_address_resolved = False
        self._private_ip_address_resolved = False
        self._ipv6_ip_address_resolved = False
        self.destroyed = False
        # When this node's instance-hours start, for the cost reported at teardown. Taken here
        # rather than from the cloud's launch time, so a reused node is costed for this run only.
        self._created_at = datetime.now(tz=timezone.utc)
        self.hourly_rate: InstanceRate | None = None
        self._maximum_number_of_cores_to_publish = 10

        self.last_line_no = 1
        self.last_log_position = 0
        self._continuous_events_registry = ContinuousEventsRegistry()
        self._coredump_thread: Optional[CoredumpExportSystemdThread] = None
        self._db_log_reader_thread = None
        self._scylla_manager_journal_thread = None
        self._decoding_backtraces_thread = None
        self._backtrace_service_cooldown: dict[str, float] = {}

        self._short_hostname = None
        self._alert_manager: Optional[PrometheusAlertManagerListener] = None

        self.termination_event = threading.Event()
        self.stop_wait_db_up_event = threading.Event()
        self.lock = threading.Lock()

        self.kernel_panic_checker = None
        self.running_nemesis = None

        # We should disable bootstrap when we create nodes to establish the cluster,
        # if we want to add more nodes when the cluster already exists, then we should
        # enable bootstrap.
        self.enable_auto_bootstrap = True

        # If a node is a replacement for a dead node, store a dead node's private ip/host id here
        self.replacement_node_ip = None
        self.replacement_host_id = None

        self._kernel_version = None
        self.scylla_network_configuration = None
        self._datacenter_name = None
        self._node_rack = None
        self._is_zero_token_node = False
        self._metadata_token = {"token": None, "expires": 0}

    def _is_node_ready_run_scylla_commands(self) -> bool:
        """
        When node is just created and started to configure, during first node initializing, it is impossible to connect to the node yet and
        `remoter` object is None. So we cannot connect to the node and run there needed commands.

        When `remoter` is ready but cluster is not configured yet, `nodetool status` (and other Scylla commands) cannot be run.
        Wait when it became available.
        """
        # A reclaimed node is gone: each command would wait out its SSH timeout (40 minutes of diagnostics in SCT-707)
        if self.spot_reclaimed:
            self.log.warning("Spot instance was reclaimed, skipping Scylla commands")
            return False

        # During first cluster remoter is not available and may cause to failure
        if not self.remoter:
            self.log.warning("Remoter is not available")
            return False

        # During first cluster initializing the status info is not available and may cause to failure
        if not self.db_up():
            self.log.warning("Running Scylla commands are not available. Scylla cluster is not configured yet")
            return False

        return True

    @property
    def datacenter(self) -> str:
        if not self._datacenter_name:
            # Get datacenter name from `nodetool status` for DB nodes
            # "db" node_type is in kubernetes cluster
            if self.parent_cluster.node_type in ["scylla-db", "db"]:
                if self._is_node_ready_run_scylla_commands():
                    datacenter_name_per_region = self.parent_cluster.get_datacenter_name_per_region(db_nodes=[self])
                    self._datacenter_name = (
                        datacenter_name_per_region[self.region] if datacenter_name_per_region else None
                    )
            else:
                self._datacenter_name = self.region

        return self._datacenter_name

    @property
    def node_rack(self) -> str:
        if not self._node_rack:
            # Get rack value from `nodetool status` for DB nodes
            if self.parent_cluster.node_type == "scylla-db":
                if self._is_node_ready_run_scylla_commands():
                    rack_names = self.parent_cluster.get_rack_names_per_datacenter_and_rack_idx(db_nodes=[self])
                    self._node_rack = next(iter(rack_names.values()), None)
            else:
                if not (rack_names := self.test_config.tester_obj().rack_names_per_datacenter_and_rack_idx_map):
                    return self._node_rack

                if node_rack := [
                    rack_name
                    for dc_rack_id, rack_name in rack_names.items()
                    if dc_rack_id[0] == self.datacenter and dc_rack_id[1] == str(self.rack)
                ]:
                    self._node_rack = node_rack[0]
                else:
                    self._node_rack = str(self.rack)
            LOGGER.debug("Node rack name: %s", self._node_rack)
        return self._node_rack

    def cache_dc_and_rack_names(self, dc_name: str | None, rack_name: str | None) -> None:
        """Keep the names that `nodetool status` of another node reported for this node.

        `datacenter` and `node_rack` return a kept name without running `nodetool status` on this node.
        A name that the node already has is not replaced.

        Args:
            dc_name: the datacenter name of this node, or None when it is not known.
            rack_name: the rack name of this node, or None when it is not known.
        """
        self._datacenter_name = self._datacenter_name or dc_name
        self._node_rack = self._node_rack or rack_name

    @property
    def network_interfaces(self):
        raise NotImplementedError()

    def do_default_installations(self):
        """Install default packages for all types of nodes"""
        # TODO: consider moving this to cloud-init, since it's has nothing todo with scylla
        self.install_package("rsync")

    def init(self) -> None:
        if self.logdir:
            os.makedirs(self.logdir, exist_ok=True)
        # `__str__` reads only the already-resolved addresses, so they are resolved once here:
        # the log prefix built below is computed a single time and reused for every log record
        # of this node.
        self.resolve_ip_addresses()
        self.log = SDCMAdapter(self.log, extra={"prefix": str(self)})
        if self.ssh_login_info:
            self.ssh_login_info.update(self._ssh_address())

            self.remoter = RemoteCmdRunnerBase.create_remoter(**self.ssh_login_info)

            # Start task threads after ssh is up, otherwise the dense ssh attempts from task
            # threads will make SCT builder to be blocked by sshguard of gce instance.
            self.wait_ssh_up(verbose=True)
            # A reclaim during the rest of the setup (cloud-init can take minutes) must be reported too,
            # or SCT-707 cannot tell it from a real setup failure.
            self.start_spot_monitoring_if_needed()
            self.wait_for_cloud_init()

            self._reconfigure_agent(self.remoter)

        self._init_remoter(self.ssh_login_info)
        if not self.test_config.REUSE_CLUSTER:
            self.set_hostname()
            self.configure_remote_logging()
        self.do_default_installations()
        self.start_task_threads()
        if self.test_config.REUSE_CLUSTER:
            ContainerManager.destroy_unregistered_containers(self)
        self._init_port_mapping()

        self.set_keep_alive()
        self._record_hourly_rate()
        if (
            self.node_type == "db"
            and not self.is_kubernetes()
            and not self.is_cloud()
            and self.parent_cluster.params.get("print_kernel_callstack")
        ):
            if self.is_docker():
                LOGGER.warning("Enabling the 'print_kernel_callstack' on docker backend is not supported")
            else:
                try:
                    self.remoter.sudo(
                        shell_script_cmd("""\
                    echo 'kernel.perf_event_paranoid = 0' > /etc/sysctl.d/99-sct-perf.conf
                    sysctl --system
                    """),
                        verbose=True,
                    )
                except Exception:
                    LOGGER.error(
                        "Encountered an unhadled exception while changing 'perf_event_paranoid' value", exc_info=True
                    )
        self._add_node_to_argus()
        self._start_kernel_panic_checker()

    def _create_kernel_panic_checker(self):
        return None

    def save_console_output(self) -> None:
        """Save the cloud console output to `console_output.log` in the node logdir, without SSH.

        The kernel panic checker saves it, but it starts only after init has passed the SSH wait.
        """
        if self.kernel_panic_checker:
            return
        try:
            if checker := self._create_kernel_panic_checker():
                checker.stop()  # stop() of a checker never started fetches and saves the console once
        except Exception:  # noqa: BLE001
            self.log.warning("Failed to save the console output", exc_info=True)

    @property
    def aws_ssm_runner(self):
        """No SSM outside AWS: the log collector falls back to it when SSH is down."""
        return None

    def _start_kernel_panic_checker(self):
        if not self.parent_cluster.params.get("enable_kernel_panic_checker"):
            return
        self.kernel_panic_checker = self._create_kernel_panic_checker()
        if self.kernel_panic_checker:
            # No nemesis disrupts loaders or monitors, so one that stops answering is dead: fail the test right away
            # instead of letting every stress command and nemesis that uses it hang on SSH timeouts
            self.kernel_panic_checker.fail_on_ssh_lost = self.node_type in ("loader", "monitor")
            self.kernel_panic_checker.start()
            LOGGER.debug("Started kernel panic monitoring for node %s", self.name)

    def _stop_kernel_panic_checker(self):
        if self.kernel_panic_checker:
            LOGGER.debug("Stopping kernel panic monitoring for node %s", self.name)
            self.kernel_panic_checker.stop()
            self.kernel_panic_checker.join(timeout=5)
            self.kernel_panic_checker = None

    def _add_node_to_argus(self):
        try:
            client = self.test_config.argus_client()
            shards = -1 if "db" in self.node_type else self.cpu_cores
            client.create_resource(
                name=self.name,
                resource_type=self.node_type,
                public_ip=self.public_ip_address,
                private_ip=self.ip_address,
                dc_name="",
                rack_name="",
                region=self.region,
                provider=self.parent_cluster.cluster_backend,
                shards_amount=shards,
                state=ResourceState.RUNNING,
                instance_type=self._instance_type,
            )
        except Exception:
            LOGGER.error("Encountered an unhandled exception while interacting with Argus", exc_info=True)

    def update_shards_in_argus(self):
        try:
            client = self.test_config.argus_client()
            shards = self.scylla_shards if "db" in self.node_type else self.cpu_cores
            shards = int(shards) if shards else 0
            client.update_shards_for_resource(name=self.name, new_shards=shards)
        except Exception:
            LOGGER.error("Encountered an unhandled exception while interacting with Argus", exc_info=True)

    def update_rack_info_in_argus(self, dc_name: str, rack_name: str):
        try:
            client = self.test_config.argus_client()
            client.update_resource(
                name=self.name, update_data={"instance_info": {"rack_name": rack_name, "dc_name": dc_name}}
            )
        except Exception:
            LOGGER.error("Encountered an unhandled exception while updating resource in Argus", exc_info=True)

    def _terminate_node_in_argus(self):
        try:
            client = self.test_config.argus_client()
            self._report_cost_in_argus(client)
            reason = self.running_nemesis if self.running_nemesis else "GracefulShutdown"
            client.terminate_resource(name=self.name, reason=reason)
        except Exception:
            self.log.error("Error saving resource state to Argus", exc_info=True)

    def _setup_agent_tls_certs(self, ssh_remoter):
        """Generate and push TLS certificates for the SCT agent."""
        if not CA_CERT_FILE.exists():
            raise FileNotFoundError(f"CA certificate not found: {CA_CERT_FILE}")

        certs_dir = DEFAULT_AGENT_CERTS_DIR
        local_cert_dir = Path(get_data_dir_path("ssl_conf")) / "agent" / self.ip_address
        local_cert_dir.mkdir(parents=True, exist_ok=True)

        cert_file = local_cert_dir / "server.crt"
        key_file = local_cert_dir / "server.key"

        create_certificate(
            cert_file=cert_file,
            key_file=key_file,
            cname=self.name,
            ca_cert_file=CA_CERT_FILE,
            ca_key_file=CA_KEY_FILE,
            ip_addresses=list({addr for addr in [self.ip_address, self.public_ip_address] if addr}),
            dns_names=list({name for name in [self.public_dns_name, self.private_dns_name] if name}),
        )

        ssh_remoter.run(f"sudo mkdir -p {certs_dir}", verbose=False)
        ssh_remoter.send_files(src=str(cert_file), dst="/tmp/agent_server.crt")
        ssh_remoter.send_files(src=str(key_file), dst="/tmp/agent_server.key")
        ssh_remoter.run("chmod 600 /tmp/agent_server.key", verbose=False)
        ssh_remoter.run(
            f"sudo mv /tmp/agent_server.crt {certs_dir}/server.crt && "
            f"sudo mv /tmp/agent_server.key {certs_dir}/server.key && "
            f"sudo chmod 600 {certs_dir}/server.key && "
            f"sudo chmod 644 {certs_dir}/server.crt",
            verbose=False,
        )

        self.log.info("Agent TLS certificates installed on %s", self.name)
        return f"{certs_dir}/server.crt", f"{certs_dir}/server.key"

    def _reconfigure_agent(self, ssh_remoter):
        """Reconfigure SCT agent with current API key and optionally enable TLS"""
        agent_config = self.parent_cluster.params.get("agent")
        agent_enabled = agent_config.enabled and self.parent_cluster.node_type in (
            "scylla-db",
            "loader",
            "monitor",
        )
        agent_api_key = self.test_config.agent_api_key()

        if not (agent_enabled and agent_api_key):
            return

        if ssh_remoter.run("systemctl is-active sct-agent.service", ignore_status=True, verbose=False).exited != 0:
            return

        agent_tls = agent_config.tls
        tls_cert_file, tls_key_file = self._setup_agent_tls_certs(ssh_remoter) if agent_tls else ("", "")

        self.log.info("Reconfiguring SCT agent on node %s (tls=%s)", self.name, agent_tls)
        script = reconfigure_agent_script(
            api_keys=[agent_api_key],
            port=agent_config.port,
            max_concurrent_jobs=agent_config.max_concurrent_jobs,
            log_level=agent_config.log_level,
            tls=agent_tls,
            tls_cert_file=tls_cert_file,
            tls_key_file=tls_key_file,
        )

        ssh_remoter.run(f"sudo bash -cxe {shlex.quote(script)}", verbose=True)

    def _init_remoter(self, ssh_login_info):
        # A new remoter may point at a different host, so the MAC to device mapping cached from
        # the previous one has to go.
        self.invalidate_network_configuration_cache()
        agent_config = self.parent_cluster.params.get("agent")
        agent_enabled = agent_config.enabled and self.parent_cluster.node_type in (
            "scylla-db",
            "loader",
            "monitor",
        )
        agent_api_key = self.test_config.agent_api_key()

        if agent_enabled and agent_api_key:
            agent_hostname = (
                self.public_ip_address or self.external_address
                if self.ip_ssh_connections == "public"
                else self.private_ip_address
            )
            agent_tls = agent_config.tls

            self.remoter = AgentCmdRunner(
                hostname=agent_hostname,
                api_key=agent_api_key,
                port=agent_config.port,
                user=ssh_login_info.get("user", "root") if ssh_login_info else "root",
                tls=agent_tls,
                ca_cert=str(CA_CERT_FILE) if agent_tls else None,
            )
            self.log.info(
                "Using SCT agent for command execution at %s:%s (tls=%s)",
                agent_hostname,
                agent_config.port,
                agent_tls,
            )
        else:
            if agent_enabled:
                self.log.info("SCT agent is enabled but API key is not available, falling back to SSH")
            self.remoter = RemoteCmdRunnerBase.create_remoter(**ssh_login_info)

        self.log.debug(self.remoter.ssh_debug_cmd())

    def _init_port_mapping(self):
        if self.ip_ssh_connections == "public":
            tunnels = []  # (container name, runner port, node port)
            if self.test_config.SYSLOGNG_ADDRESS:
                tunnels.append(
                    (
                        "auto_ssh:syslog_ng",
                        self.test_config.SYSLOGNG_ADDRESS[1],
                        self.test_config.SYSLOGNG_SSH_TUNNEL_LOCAL_PORT,
                    )
                )
            if self.test_config.VECTOR_ADDRESS:
                tunnels.append(
                    (
                        "auto_ssh:vector",
                        self.test_config.VECTOR_ADDRESS[1],
                        self.test_config.VECTOR_SSH_TUNNEL_LOCAL_PORT,
                    )
                )
            if self.test_config.LDAP_ADDRESS and self.parent_cluster.node_type == "scylla-db":
                tunnels.append(("auto_ssh:ldap", self.test_config.LDAP_ADDRESS[1], LDAP_SSH_TUNNEL_LOCAL_PORT))
            # NOTE: not the syslog-ng port: syslog-ng runs confined and can only send to `syslogd_port_t`
            self._allow_reverse_tunnel_ports_in_selinux(
                [node_port for name, _, node_port in tunnels if name != "auto_ssh:syslog_ng"]
            )
            for name, runner_port, node_port in tunnels:
                try:
                    ContainerManager.destroy_container(self, name, ignore_keepalive=True)
                except NotFound:
                    pass
                ContainerManager.run_container(self, name, local_port=runner_port, remote_port=node_port)

    def _allow_reverse_tunnel_ports_in_selinux(self, ports: list[int]) -> None:
        """Let sshd listen on the reverse SSH tunnel ports, which enforcing SELinux allows only for `ssh_port_t`."""
        try:
            if (
                not ports
                or self.remoter.run("getenforce", ignore_status=True, verbose=False).stdout.strip() != "Enforcing"
            ):
                return
            if not self.remoter.run("command -v semanage", ignore_status=True, verbose=False).ok:
                self.install_package("policycoreutils-python-utils")
            for port in ports:
                # NOTE: `-a` also relabels a port the policy already defines, with an "already defined" warning
                self.remoter.sudo(f"semanage port -a -t ssh_port_t -p tcp {port}")
        except Exception as exc:  # noqa: BLE001
            self.log.warning(
                "Could not allow SSH tunnel ports %s in SELinux, their tunnels may not open: %s", ports, exc
            )

    @property
    def vm_region(self):
        raise NotImplementedError()

    @property
    def region(self):
        if (self.parent_cluster.params.get("simulated_regions") or 0) > 1:
            return f"{self.vm_region}-s{self.dc_idx + 1}"
        return self.vm_region

    @property
    def host_id(self) -> str | None:
        info = self.parent_cluster.get_nodetool_info(self, ignore_status=True, publish_event=False) or {}
        return info.get("ID")

    @property
    def db_node_instance_type(self) -> Optional[str]:
        backend, instance_type, params = self.parent_cluster.cluster_backend, None, self.parent_cluster.params
        if backend in ("aws", "aws-siren"):
            if self._instance_type not in (None, "", "N/A"):
                # The type EC2 actually launched: with `aws_fleet_db_use_alternatives`, EC2 Fleet may have
                # picked an alternative rather than instance_type_db.
                instance_type = self._instance_type
            elif self._is_zero_token_node:
                instance_type = params.get("zero_token_instance_type_db") or params.get("instance_type_db")
            else:
                instance_type = params.get("instance_type_db")
        elif backend in ("gce", "gce-siren"):
            instance_type = params.get("gce_instance_type_db")
        elif backend == "azure":
            instance_type = params.get("azure_instance_type_db")
        elif backend == "oci":
            instance_type = params.get("oci_instance_type_db")
        elif backend == "docker":
            instance_type = "docker"
        else:
            self.log.warning("Unrecognized backend type, defaulting to 'None' for db instance type.")
        return instance_type

    @property
    def _proposed_scylla_yaml_properties(self) -> dict:
        node_params_builder = ScyllaYamlNodeAttrBuilder(params=self.parent_cluster.params, node=self)
        certificate_params_builder = ScyllaYamlCertificateAttrBuilder(params=self.parent_cluster.params, node=self)
        return node_params_builder.model_dump(exclude_none=True) | certificate_params_builder.model_dump(
            exclude_none=True
        )

    @property
    def proposed_scylla_yaml(self) -> ScyllaYaml:
        """
        A scylla yaml that is suggested for the node, it is calculated of the SCTConfiguration,
        and BaseNode entity is providing ip addresses
        """
        scylla_yml = ScyllaYaml(**self._proposed_scylla_yaml_properties)
        if self.enable_auto_bootstrap is not None:
            scylla_yml.auto_bootstrap = self.enable_auto_bootstrap
        if self.replacement_node_ip:
            scylla_yml.replace_address_first_boot = self.replacement_node_ip
        if self.replacement_host_id:
            scylla_yml.replace_node_first_boot = self.replacement_host_id
        if self._is_zero_token_node:
            scylla_yml.join_ring = False
        if append_scylla_yaml := copy.deepcopy(self.parent_cluster.params.get("append_scylla_yaml")) or {}:
            if self.parent_cluster.node_type == "oracle-db":
                # KMS / encryption-at-rest is a Scylla-only feature configured for the tested cluster only.
                # The Oracle cluster (used as a reference in mixed_scylla/mixed_cassandra tests) must never
                # run with KMS, so drop those keys before applying 'append_scylla_yaml'.
                for kms_key in ("kms_hosts", "user_info_encryption", "system_info_encryption"):
                    append_scylla_yaml.pop(kms_key, None)
            if any(
                key in append_scylla_yaml for key in ("system_key_directory", "system_info_encryption", "kmip_hosts")
            ):
                install_encryption_at_rest_files(self.remoter)
            for kms_host_name, kms_host_data in append_scylla_yaml.get("kms_hosts", {}).items():
                if kms_host_data["aws_region"] == "auto":
                    append_scylla_yaml["kms_hosts"][kms_host_name]["aws_region"] = self.vm_region
            if append_scylla_yaml.get("object_storage_endpoints"):
                append_scylla_yaml["object_storage_endpoints"] = object_storage_endpoints(self.parent_cluster.params)
            scylla_yml.update(append_scylla_yaml)
        if self.parent_cluster.node_type == "oracle-db":
            scylla_yml.experimental_features = []  # Oracle Scylla does not use experimental features
        return scylla_yml

    def refresh_ip_address(self):
        # Invalidate ip address cache
        self.invalidate_ip_address_cache()
        self.__dict__.pop("cql_address", None)
        self.__dict__.pop("public_dns_name", None)
        self.__dict__.pop("private_dns_name", None)
        ssh_address = self._ssh_address()
        if all(self.ssh_login_info.get(key) == value for key, value in ssh_address.items()):
            return

        self.ssh_login_info.update(ssh_address)
        self.remoter.stop()
        self._init_remoter(self.ssh_login_info)
        self._init_port_mapping()

    @cached_property
    def tags(self) -> Dict[str, str]:
        return {
            **self.parent_cluster.tags,
            "Name": str(self.name),
            "UserName": str(self.ssh_login_info.get("user")) if self.ssh_login_info else "",
        }

    def _set_keep_alive(self):
        ContainerManager.set_all_containers_keep_alive(self)
        return True

    def _add_tags(self, tags: Dict[str, str]) -> None:
        """Add tags to this node's cloud instance. Only cloud backends have an instance to tag."""
        raise NotImplementedError()

    def _record_hourly_rate(self) -> None:
        """Price this node at the lifecycle it actually got, and write that price on its instance.

        The in-memory rate is what this node's own teardown reports. The tag is for whatever
        else may terminate the instance - a cleanup or reaper job in another process sees only
        the cloud instance, so the price has to be on it. Best-effort: a node that cannot be
        priced or tagged reports no cost, which Argus shows as unknown rather than zero.
        """
        params = self.parent_cluster.params if self.parent_cluster else {}
        cloud = backend_to_cloud(params.get("cluster_backend"), params.get("xcloud_provider"))
        if not cloud or self._instance_type in (None, "", "N/A"):
            return
        try:
            self.hourly_rate = get_hourly_rate(cloud, self.vm_region, self._instance_type, is_spot=self.is_spot)
            if tags := price_tags(self.hourly_rate):
                self._add_tags(tags)
        except NotImplementedError:
            self.log.debug("No cloud instance to tag with this node's hourly price")
        except Exception:  # noqa: BLE001
            self.log.warning("Could not record this node's hourly price", exc_info=True)

    def _report_cost_in_argus(self, client) -> None:
        """Send this node's final cost: its hourly rate times the time since it was created.

        Priced at the lifecycle the node actually got, so a spot node that fell back to
        on-demand reports on-demand. A node without a known rate sends nothing.
        """
        if not self.hourly_rate or not self.hourly_rate.known:
            return
        node_type = self.parent_cluster.node_type if self.parent_cluster else self.node_type
        if self._is_zero_token_node:
            node_type = "zero-token-db"
        report_cost_items(
            client,
            [
                instance_cost_item(
                    name=self.name,
                    node_type=node_type,
                    price_per_hour=self.hourly_rate.price_per_hour,
                    pricing_tier=SPOT if self.hourly_rate.is_spot else ON_DEMAND,
                    started_at=self._created_at,
                )
            ],
        )

    def _set_keep_duration(self, duration_in_hours: int) -> None:
        raise NotImplementedError()

    def set_keep_alive(self):
        node_type = None if self.parent_cluster is None else self.parent_cluster.node_type
        if self.test_config.should_keep_alive(node_type) and self._set_keep_alive():
            self.log.info("Keep this node alive")
        else:
            # same extra time as in getJobTimeouts.groovy (collection + resources cleanup + sending email report)
            self._set_keep_duration(
                int(Decimal((self.test_config.TEST_DURATION + 125) / 60).quantize(Decimal("1"), ROUND_UP))
            )

    @property
    def short_hostname(self):
        if not self._short_hostname:
            try:
                self._short_hostname = self.remoter.run("hostname -s").stdout.strip()
            except Exception:  # noqa: BLE001
                return "no_booted_yet"
        return self._short_hostname

    @property
    def system_log(self):
        orig_log_path = os.path.join(self.logdir, "system.log")

        if self.test_config.SYSLOGNG_ADDRESS or self.test_config.VECTOR_ADDRESS:
            syslogng_log_path = os.path.join(self.test_config.logdir(), "hosts", self.short_hostname, "messages.log")
            if os.path.exists(syslogng_log_path) and (not os.path.islink(orig_log_path)):
                os.symlink(os.path.relpath(syslogng_log_path, self.logdir), orig_log_path)
            return syslogng_log_path
        else:
            return orig_log_path

    database_log = system_log

    @property
    def continuous_events_registry(self) -> ContinuousEventsRegistry:
        return self._continuous_events_registry

    @cached_property
    def distro(self):
        self.log.debug("Trying to detect Linux distribution...")
        _distro = Distro.from_os_release(self.remoter.run("cat /etc/os-release", ignore_status=True, retry=5).stdout)
        self.log.info("Detected Linux distribution: %s", _distro.name)
        return _distro

    @cached_property
    def offline_install_dir(self) -> Path:
        home = Path(self.remoter.run("echo $HOME").stdout.strip())
        return home / "scylladb"

    @cached_property
    def is_nonroot_install(self):
        return self.parent_cluster.params.get("unified_package") and self.parent_cluster.params.get(
            "nonroot_offline_install"
        )

    @cached_property
    def is_scylla_logging_to_journal(self):
        return self.remoter.run("sudo test -e /var/log/journal", ignore_status=True).exit_status == 0

    @property
    def is_client_encrypt(self):
        result = self.remoter.run(
            f"grep ^client_encryption_options: {self.add_install_prefix(SCYLLA_YAML_PATH)} "
            f"-A 3 | grep enabled | awk '{{print $2}}'",
            ignore_status=True,
        )
        return "true" in result.stdout.lower()

    @property
    def is_native_transport_port_ssl(self):
        result = self.remoter.run(
            cmd=f"grep '^native_transport_port_ssl:' {self.add_install_prefix(SCYLLA_YAML_PATH)}",
            ignore_status=True,
        )
        return "native_transport_port_ssl" in result.stdout

    @property
    def cpu_cores(self) -> Optional[int]:
        try:
            result = self.remoter.run("nproc", ignore_status=True)
            # NOTE: there may be additional print outs before expected integer in the stdout.
            #       One of such examples - K8S setups.
            return int(([s for s in result.stdout.splitlines() if s.isdigit()] or [result.stdout])[0])
        except Exception as details:  # noqa: BLE001
            self.log.error("Failed to get number of cores due to the %s", details)
        return None

    @property
    def scylla_shards(self) -> int:
        """
        Priority of selecting number of shards for Scylla is defined in
        <dist.common.scripts.scylla_util.scylla_cpuinfo.nr_shards> and has following order:
        1) SMP
        2) CPUSET
        3) Number of cores on the machine
        """
        shards = self.smp or self.cpuset or self.cpu_cores
        try:
            return int(shards)
        except Exception:  # noqa: BLE001
            self.log.error("Failed to convert to integer shards value: %s", shards)
            return 0

    @property
    def cpuset(self):
        # If Scylla is installed as nonroot then we can't run scylla_prepare
        # and perftune so cpuset doesn't help (by Avi). So, Ignore it.
        if self.is_nonroot_install:
            return ""

        try:
            # Possible output of grep:
            #   'CPUSET="--cpuset 1 "'
            # or
            #   'CPUSET="--cpuset 1-7 "'
            # or
            #   'CPUSET="--cpuset 1-7,9 "'
            # or
            #   'CPUSET="--cpuset 1,9-15 "'
            # or
            #   'CPUSET="--cpuset 1-7,9-15 "'
            # or
            #   'CPUSET="--cpuset 1-7,9-15,17-23,25-31 "'
            # And so on...
            cpuset_file_lines = self.remoter.run("cat /etc/scylla.d/cpuset.conf").stdout
        except Exception as exc:  # noqa: BLE001
            self.log.error(f"Failed to get CPUSET. Error: {exc}")
            return ""

        for cpuset_file_line in cpuset_file_lines.split("\n"):
            if not cpuset_file_line.startswith("CPUSET="):
                continue
            scylla_cpu_set = re.findall(r"(\d+)-(\d+)|(\d+)", cpuset_file_line)
            self.log.debug(f"CPUSET on node {self.name}: {cpuset_file_line}")
            break
        else:
            self.log.debug("Didn't find the 'CPUSET' configuration.")
            return ""
        core_counter = 0
        for range_or_singular in scylla_cpu_set:
            # Output of finding is of the following structure:
            #   [('1', '7', ''), ('', '', '15')]
            # First element is caught range, second element is caught singular
            core_counter += 1
            if not range_or_singular[2]:
                core_counter += int(range_or_singular[1]) - int(range_or_singular[0])
        return core_counter or ""

    @property
    def smp(self):
        """
        Example of SCYLLA_ARGS:
        SCYLLA_ARGS="--blocked-reactor-notify-ms 500 --abort-on-lsa-bad-alloc 1 --abort-on-seastar-bad-alloc
        --abort-on-internal-error 1 --abort-on-ebadf 1 --enable-sstable-key-validation 1 --smp 6 --log-to-syslog 1
        --log-to-stdout 0 --default-log-level info --network-stack posix"
        """
        # If Scylla is installed as nonroot, we don't append SCYLLA_ARGS in the sysconfig/scylla-server.
        # So it's not needed to check SMP
        if self.is_nonroot_install:
            return ""

        try:
            grep_result = self.remoter.sudo(f'grep "^SCYLLA_ARGS=" {self.scylla_server_sysconfig_path}')
        except Exception as exc:  # noqa: BLE001
            self.log.error(f"Failed to get SCYLLA_ARGS. Error: {exc}")
            return ""

        scylla_smp = re.search(r"--smp\s(\d+)", grep_result.stdout)
        self.log.debug(f"SMP on node {self.name}: {scylla_smp.groups() if scylla_smp else scylla_smp}")

        return scylla_smp.group(1) if scylla_smp else ""

    @property
    def scylla_server_sysconfig_path(self):
        return f"/etc/{'sysconfig' if self.distro.is_rhel_like or self.distro.is_sles else 'default'}/scylla-server"

    def scylla_random_shards(self):
        max_shards = self.cpu_cores
        min_shards = round(self.cpu_cores / 2)
        scylla_shards = random.randrange(start=min_shards, stop=max_shards)
        # scylla_shards value (will be used as SMP) shouldn't exceed CPUs amount in cpuset.conf
        if self.cpuset and scylla_shards > self.cpuset:
            scylla_shards = self.cpuset

        self.log.info(f"Random shards: {scylla_shards}")
        return scylla_shards

    @property
    def is_server_encrypt(self):
        result = self.remoter.run(
            f"grep '^server_encryption_options:' {self.add_install_prefix(SCYLLA_YAML_PATH)}", ignore_status=True
        )
        return "server_encryption_options" in result.stdout.lower()

    def extract_seeds_from_scylla_yaml(self):
        yaml_dst_path = os.path.join(tempfile.mkdtemp(prefix="sct"), "scylla.yaml")
        wait.wait_for(
            func=self.remoter.receive_files,
            step=10,
            text="Waiting for copying scylla.yaml",
            timeout=300,
            throw_exc=True,
            src=str(self.add_install_prefix(SCYLLA_YAML_PATH)),
            dst=yaml_dst_path,
        )
        with open(yaml_dst_path, encoding="utf-8") as yaml_stream:
            try:
                conf_dict = yaml.safe_load(yaml_stream)
            except Exception:
                yaml_stream.seek(0)
                self.log.error("Parsing failed. Scylla YAML config contents:")
                self.log.exception(yaml_stream.read())
                raise

            try:
                node_seeds = conf_dict["seed_provider"][0]["parameters"][0].get("seeds")
            except Exception as details:  # noqa: BLE001
                self.log.debug("Loaded YAML data structure: %s", conf_dict)
                raise ValueError("Exception determining seed node ips") from details

            if node_seeds:
                return node_seeds.split(",")
            else:
                raise Exception("Seeds not found in the scylla.yaml")

    @cached_property
    def raft(self):
        return get_raft_mode(self)

    def drop_raft_property(self):
        self.__dict__.pop("raft", None)

    @staticmethod
    def is_kubernetes() -> bool:
        return False

    @staticmethod
    def is_docker() -> bool:
        return False

    @staticmethod
    def is_gce() -> bool:
        return False

    @staticmethod
    def is_cloud() -> bool:
        return False

    def scylla_pkg(self):
        return "scylla-enterprise" if self.is_product_enterprise else "scylla"

    def file_exists(self, file_path: str) -> Optional[bool]:
        try:
            return self.remoter.sudo(f"test -e '{file_path}'", ignore_status=True).ok
        except Exception as details:  # noqa: BLE001
            self.log.error("Error checking if file %s exists: %s", file_path, details)
            return None

    def _secondary_network_interface_name(self) -> str:
        """Return a network interface the network nemesis may take down.

        Any interface other than the one carrying `test_communication`: that one is the SSH
        path from the test to the node, so downing it would also cut the connection the
        nemesis needs to bring the interface back up.
        """
        if network_config := self.scylla_network_configuration:
            ssh_nic = network_config.test_communication_nic
            for interface in network_config.network_interfaces:
                if interface.device_index != ssh_nic and interface.device_name:
                    return interface.device_name

        return "eth1"

    def stop_network_interface(self, interface_name=None):
        interface_name = interface_name or self._secondary_network_interface_name()
        if self.distro.is_rhel_like:
            shutdown_interface_command = "/sbin/ifdown {}"
        else:
            shutdown_interface_command = "ip link set {} down"
        with DbNodeLogger([self], "stop network interface", target_node=self, additional_info=interface_name):
            self.remoter.sudo(shutdown_interface_command.format(interface_name))

    def start_network_interface(self, interface_name=None):
        interface_name = interface_name or self._secondary_network_interface_name()
        if self.distro.is_rhel_like:
            startup_interface_command = "/sbin/ifup {}"
        elif (
            self.distro.uses_systemd
            and self.remoter.run("systemctl is-active --quiet systemd-networkd.service", ignore_status=True).ok
        ):
            startup_interface_command = "networkctl reconfigure {}"
        else:
            startup_interface_command = "ip link set {} up"
        with DbNodeLogger([self], "start network interface", target_node=self, additional_info=interface_name):
            self.remoter.sudo(startup_interface_command.format(interface_name))

    def traffic_control(self, tcconfig_params=None):
        """Run tcconfig locally to generate tc commands, then execute them on the node.

        :param tcconfig_params: commandline arguments for tcset, if None will call tcdel
        :return: None
        """
        device = self._secondary_network_interface_name()
        self.remoter.run("sudo modprobe sch_netem")

        if tcconfig_params is None:
            tc_command = LOCALRUNNER.run(f"tcdel {device} --tc-command", ignore_status=True).stdout
            self.remoter.run('sudo bash -cxe "%s"' % tc_command, ignore_status=True)
        else:
            tc_command = LOCALRUNNER.run(f"tcset {device} {tcconfig_params} --tc-command").stdout
            self.remoter.run('sudo bash -cxe "%s"' % tc_command)

    def has_traffic_control(self) -> bool:
        # assumes the image ships tc out of the box (true for SMI-based AMIs/GCE
        # images); the caller nemesis skips when this returns False
        return self.remoter.run("/sbin/tc -h", ignore_status=True).ok

    @property
    def is_enterprise(self) -> bool:
        return is_enterprise(self.scylla_version)

    @optional_cached_property
    def is_product_enterprise(self) -> bool | None:
        _is_enterprise = None

        if self.distro.is_rhel_like:
            oss_command = "yum info scylla"
            enterprise_command = "yum info scylla-enterprise"
        elif self.distro.is_sles:
            oss_command = "zypper info scylla"
            enterprise_command = "zypper info scylla-enterprise"
        elif self.distro.is_debian_like:
            oss_command = "apt-cache show scylla"
            enterprise_command = "apt-cache show scylla-enterprise"
        else:
            raise ValueError(f"Unsupported OS [{self.distro}]")

        oss_installed = self.remoter.sudo(oss_command, ignore_status=True).ok
        enterprise_installed = "scylla-enterprise" in self.remoter.sudo(enterprise_command, ignore_status=True).stdout
        if oss_installed or enterprise_installed:
            _is_enterprise = enterprise_installed
        else:
            raise NoValue

        return _is_enterprise

    @property
    def public_ip_address(self) -> Optional[str]:
        # Primary network interface public IP.
        # A `None` result is cached as well: nodes provisioned without a public IP
        # (`ip_ssh_connections: private`) would otherwise re-run the whole instance-state
        # refresh - a cloud API call plus an `ip -j link` over SSH - on every single access.
        if not self._public_ip_address_resolved:
            self._public_ip_address_cached = self._get_public_ip_address()
            self._public_ip_address_resolved = True
        return self._public_ip_address_cached

    @property
    def public_dns_name(self) -> str:
        return self.name

    @property
    def private_dns_name(self) -> str:
        network_config = self.scylla_network_configuration
        return network_config.dns_private_name if network_config else self.name

    def _get_public_ip_address(self) -> Optional[str]:
        public_ips, _ = self._refresh_instance_state()
        if public_ips:
            return to_inet_ntop_format(public_ips[0])
        else:
            return None

    @property
    def private_ip_address(self) -> Optional[str]:
        # Primary network interface private IP
        if not self._private_ip_address_resolved:
            self._private_ip_address_cached = to_inet_ntop_format(self._get_private_ip_address())
            self._private_ip_address_resolved = True
        return self._private_ip_address_cached

    def _get_private_ip_address(self) -> Optional[str]:
        _, private_ips = self._refresh_instance_state()
        if private_ips:
            return to_inet_ntop_format(private_ips[0])
        else:
            return None

    @property
    def ipv6_ip_address(self) -> Optional[str]:
        # Primary network interface public IPv6
        if not self._ipv6_ip_address_resolved:
            self._ipv6_ip_address_cached = to_inet_ntop_format(self._get_ipv6_ip_address())
            self._ipv6_ip_address_resolved = True
        return self._ipv6_ip_address_cached

    def _get_ipv6_ip_address(self) -> Optional[str]:
        if self.scylla_network_configuration:
            return self.scylla_network_configuration.interface_ipv6_address
        return None

    def get_all_ip_addresses(self):
        ips = [ip for ip in (self.private_ip_address, self.public_ip_address, self.ipv6_ip_address) if ip]
        if self.scylla_network_configuration:
            # NOTE: Scylla may advertise an address of any NIC ('broadcast_address' and 'broadcast_rpc_address'
            #       on a secondary NIC in split-network setups), and with 'use_dns_names' the configuration gives
            #       DNS names instead of IPs for some of them. So take the IPs of every NIC of the node instead.
            for interface in self.scylla_network_configuration.network_interfaces:
                for ip in (
                    interface.ipv4_public_address,
                    *interface.ipv4_private_addresses,
                    interface.ipv6_private_address,
                    *interface.ipv6_public_addresses,
                ):
                    if ip and (ip := to_inet_ntop_format(ip)) not in ips:
                        ips.append(ip)
        return ips

    def invalidate_ip_address_cache(self) -> None:
        """Drop the cached addresses so that the next access resolves them again."""
        self._private_ip_address_cached = self._public_ip_address_cached = self._ipv6_ip_address_cached = None
        self._private_ip_address_resolved = self._public_ip_address_resolved = self._ipv6_ip_address_resolved = False

    def resolve_ip_addresses(self) -> None:
        """Populate the address cache, so that `__str__` has something to print.

        `__str__` never resolves addresses on its own (it would run cloud API calls and SSH
        commands from inside a log record), so the addresses are resolved here instead, while
        the node is known to be reachable.
        """
        for ip_address_property in ("private_ip_address", "public_ip_address"):
            try:
                getattr(self, ip_address_property)
            except Exception as exc:  # noqa: BLE001
                self.log.debug("Node %s: failed to resolve %s: %s", self.name, ip_address_property, exc)
        if self.test_config.IP_SSH_CONNECTIONS == "ipv6":
            try:
                self.ipv6_ip_address
            except Exception as exc:  # noqa: BLE001
                self.log.debug("Node %s: failed to resolve ipv6_ip_address: %s", self.name, exc)

    def _wait_public_ip(self):
        public_ips, _ = self._refresh_instance_state()
        while not public_ips:
            time.sleep(1)
            public_ips, _ = self._refresh_instance_state()

    def _wait_private_ip(self):
        _, private_ips = self._refresh_instance_state()
        while not private_ips:
            time.sleep(1)
            _, private_ips = self._refresh_instance_state()

    @cached_property
    def network_configuration(self) -> dict[str, str]:
        """Query the MAC address to device name mapping from the node."""
        remoter = self.remoter
        if not remoter or self.destroyed:
            return {}

        network_devices = {}
        network_config_json = remoter.run("ip -j link", ignore_status=True).stdout.strip()
        if network_config_json:
            interfaces = json.loads(network_config_json)
            network_devices = {
                interface["address"]: interface["ifname"]
                for interface in interfaces
                if interface.get("ifname") != "lo" and interface.get("address")
            }
        if not network_devices:
            ip_link_cmd = """ip -o link | awk '$2 != "lo:" {gsub(/:/,"",$2);print $17": " $2}'"""
            network_config = remoter.run(ip_link_cmd).stdout.strip()
            network_devices = yaml.safe_load(network_config)

        self.log.debug("Node %s ethernets: %s", self.name, network_devices)
        return network_devices

    def invalidate_network_configuration_cache(self) -> None:
        """Drop the cached MAC address to device name mapping.

        The mapping is a property of the node itself, so it only goes stale when the remoter is
        replaced (see `_init_remoter`) - it must not be dropped on every instance-state refresh,
        which would re-run `ip -j link` over SSH for each access (scylladb/scylla-cluster-tests#10217).
        """
        self.__dict__.pop("network_configuration", None)

    def refresh_network_interfaces_info(self):
        if self.scylla_network_configuration:
            self.scylla_network_configuration.network_interfaces = self.network_interfaces

    def _build_scylla_network_configuration(self) -> Optional[ScyllaNetworkConfiguration]:
        """Build node network configuration from `scylla_network_config`."""
        scylla_network_config = self.parent_cluster.params.get("scylla_network_config")
        if not scylla_network_config:
            return None

        network_configuration = ScyllaNetworkConfiguration(
            network_interfaces=self.network_interfaces,
            scylla_network_config=scylla_network_config,
        )
        self.log.debug("Node %s scylla_network_config: %s", self.name, scylla_network_config)
        self.log.debug("Node %s network_interfaces: %s", self.name, network_configuration.network_interfaces)
        return network_configuration

    def _refresh_instance_state(self):
        raise NotImplementedError()

    @cached_property
    def cql_address(self):
        if self.scylla_network_configuration:
            address = (
                self.scylla_network_configuration.test_communication
                if self.ip_ssh_connections == "public"
                else self.scylla_network_configuration.broadcast_rpc_address
            )
            self.log.debug("cql_address is: %s", address)
            return address
        if self.ip_ssh_connections == "public":
            return self.external_address
        with self.remote_scylla_yaml() as scylla_yaml:
            cql_address = scylla_yaml.broadcast_rpc_address if scylla_yaml.broadcast_rpc_address else self.ip_address
            return cql_address

    @property
    def ip_address(self):
        if self.scylla_network_configuration:
            return self.scylla_network_configuration.broadcast_address
        if self.test_config.IP_SSH_CONNECTIONS == "ipv6":
            return self.ipv6_ip_address
        elif self.test_config.INTRA_NODE_COMM_PUBLIC:
            return self.public_ip_address
        else:
            return self.private_ip_address

    def _ssh_address(self) -> dict:
        """Where the runner opens SSH to: `ssh_login_info` keys to set, `hostname` at least."""
        return {"hostname": self.external_address}

    @property
    def ip_ssh_connections(self) -> str:
        """How the runner reaches this node: its cluster's own setting, else the run's `ip_ssh_connections`.

        A run can mix nodes the runner reaches directly (lab hosts next to a runner in the lab) with nodes it reaches
        over public addresses and reverse SSH tunnels (a DB node in a cloud).
        """
        return self.parent_cluster.ip_ssh_connections or self.test_config.IP_SSH_CONNECTIONS

    @property
    def external_address(self):
        """
        The communication address for usage between the test and the nodes
        :return:
        """
        if self.scylla_network_configuration:
            self.log.debug("external_address is: %s", self.scylla_network_configuration.test_communication)
            return self.scylla_network_configuration.test_communication
        if self.test_config.IP_SSH_CONNECTIONS == "ipv6":
            return self.ipv6_ip_address
        elif self.ip_ssh_connections == "public" or self.test_config.INTRA_NODE_COMM_PUBLIC:
            return self.public_ip_address
        else:
            return self.private_ip_address

    @property
    def grafana_address(self):
        """
        The communication address for usage between the test and grafana server
        :return:
        """
        return self.external_address

    @cached_property
    def use_dns_names(self) -> bool:
        """Return whether this node should use DNS names instead of IP addresses."""
        return bool(self.parent_cluster and self.parent_cluster.params.get("use_dns_names"))

    @property
    def scylla_listen_address(self) -> str:
        """The address the Scylla is bound.

        Use it for localhost connections (e.g., cqlsh)
        """
        if self.use_dns_names:
            return self.private_dns_name
        return self.ip_address

    @property
    def instance_name(self) -> str:
        """Return name of the instance related to the node, when node is running in the cloud, or on the docker"""
        return self.name

    @property
    def is_spot(self):
        return False

    def check_spot_termination(self):
        """Check if a spot instance termination was initiated by the cloud.

        :return: a delay to a next check if the instance termination was started, otherwise 0
        """
        raise NotImplementedError("Derived classes must implement check_spot_termination")

    def spot_monitoring_thread(self):
        while True:
            next_check_delay = self.check_spot_termination() or SPOT_TERMINATION_CHECK_DELAY
            if self.termination_event.wait(next_check_delay):
                self.check_spot_termination()
                break

    def start_spot_monitoring_thread(self):
        self._spot_monitoring_thread = threading.Thread(
            target=self.spot_monitoring_thread, name="SpotMonitoringThread", daemon=True
        )
        self._spot_monitoring_thread.start()

    def report_spot_termination(self, message):
        """Mark the node as reclaimed, so teardown stops running commands on it, and publish the event."""
        self.spot_reclaimed = True
        SpotTerminationEvent(node=self, message=message).publish()

    def start_spot_monitoring_if_needed(self):
        if (self.is_spot or self.is_gce()) and self._spot_monitoring_thread is None:
            self.start_spot_monitoring_thread()

    def start_journal_thread(self):
        logs_transport = self.parent_cluster.params.get("logs_transport")
        self._journal_thread = get_system_logging_thread(
            logs_transport=logs_transport,
            node=self,
            target_log_file=self.system_log,
        )
        if self._journal_thread:
            self.log.debug("Use %s as logging daemon", type(self._journal_thread).__name__)
            self._journal_thread.start()
        elif logs_transport == "syslog-ng":
            self.log.debug("Use no logging daemon since log transport is syslog-ng")
        elif logs_transport == "vector":
            self.log.debug("Use no logging daemon since log transport is vector")
        else:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                source_method="start_journal_thread",
                message="Got no logging daemon by unknown reason",
            ).publish_or_dump()

    def start_coredump_thread(self):
        self._coredump_thread = CoredumpExportSystemdThread(self, self._maximum_number_of_cores_to_publish)
        self._coredump_thread.start()

    def start_db_log_reader_thread(self):
        self._db_log_reader_thread = DbLogReader(
            system_log=self.system_log,
            remoter=self.remoter,
            node_name=str(self.name),
            system_event_patterns=get_system_error_events_patterns(
                self.parent_cluster.params.get("topology_barrier_stall_events")
            ),
            decoding_queue=self.test_config.DECODING_QUEUE,
            log_lines=self.parent_cluster.params.get("logs_transport") in ["syslog-ng", "vector"],
            backtrace_stall_decoding=self.parent_cluster.params.get("backtrace_stall_decoding"),
            backtrace_decoding_disable_regex=self.parent_cluster.params.get("backtrace_decoding_disable_regex"),
        )
        self._db_log_reader_thread.start()

    def start_alert_manager_thread(self):
        self._alert_manager = PrometheusAlertManagerListener(self.external_address, stop_flag=self.termination_event)
        self._alert_manager.start()

    def silence_alert(self, alert_name, duration=None, start=None, end=None):
        return AlertSilencer(self._alert_manager, alert_name, duration, start, end)

    def _dc_info_str(self):
        # Called from `__str__` only, so it must stay I/O free: the cached values are read
        # directly instead of the `datacenter`/`node_rack` properties, which run `nodetool`
        # on the node when their cache is empty.
        dc_info = []

        # Example: `ManagerPodCluser` - the `params` is not needed and may be not passed there. Manager always created in the first DC
        if not hasattr(self.parent_cluster, "params"):
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message="The parent cluster has not 'params' attribute",
                trace=sys._getframe().f_back,
                severity=Severity.ERROR,
            ).publish()
        # We want to figure out all places where "params" attribute has type that not consistent
        elif not isinstance(self.parent_cluster.params, BaseModel):
            TestFrameworkEvent(
                source=self.__class__.__name__,
                message=f"The 'params' attribute expected to be a config model (`SCTConfiguration`), "
                f"but actually it is a `{type(self.parent_cluster.params)}`",
                trace=sys._getframe().f_back,
                severity=Severity.ERROR,
            ).publish()

        elif len(self.parent_cluster.params.region_names) > 1 and self._datacenter_name:
            dc_info.append(f"dc name: {self._datacenter_name}")

        # Workaround for 'k8s-local-kind*' backend.
        # "node.init()" is called in `sdcm.cluster_k8s.mini_k8s.LocalMinimalClusterBase.host_node` when Scylla cluster, that hold
        # "racks_count" parameter, is not created yet
        if hasattr(self.parent_cluster, "racks_count") and self.parent_cluster.racks_count > 1 and self._node_rack:
            dc_info.append(f"rack: {self._node_rack}")

        return f" ({', '.join(dc_info)})" if dc_info else ""

    def __str__(self):
        # `__str__` is called from log records and event messages, so it must never perform
        # cloud API calls or run commands over SSH: a node that is unreachable (terminated by
        # a nemesis, for example) would make every log line that mentions it block for minutes
        # and emit spurious errors. Only already-resolved addresses are used here.
        # If multiple network interface is defined on the node (AWS), private address in the `nodetool status`
        # is IP that defined in broadcast_address. Keep this output in correlation with `nodetool status`
        if (
            self.scylla_network_configuration
            and self.scylla_network_configuration.broadcast_address_ip_type == "private"
        ):
            node_private_ip = self.scylla_network_configuration.broadcast_address
        else:
            node_private_ip = self._private_ip_address_cached

        return "Node %s [%s | %s%s] (Type: %s)%s" % (
            self.name,
            self._public_ip_address_cached,
            node_private_ip,
            " | %s" % self._ipv6_ip_address_cached if self.test_config.IP_SSH_CONNECTIONS == "ipv6" else "",
            self._instance_type,
            self._dc_info_str(),
        )

    def _restart_inner(self):
        raise NotImplementedError("Derived classes must implement _restart_inner")

    def restart(self):
        """Restart the node via the backend-specific mechanism.

        Some backends implement restart as a stop/start or reboot of the underlying
        cloud instance (see e.g. `OciNode._restart_inner()`), which can trip the same
        false-positive kernel-panic detection as `reboot()` — e.g. OCI reports the
        instance as STOPPED/STOPPING while it is intentionally down (SCT-459, SCT-658).
        Suspend the kernel panic checker for the duration of the restart, mirroring
        `reboot()`'s behavior below, so every code path that stops/starts or reboots
        the underlying instance goes through the same suppression window.
        """
        if self.kernel_panic_checker:
            with self.kernel_panic_checker.suspended():
                self._restart_inner()
        else:
            self._restart_inner()

    def hard_reboot(self):
        # Need to re-implement this method if the backend supports hard reboot.
        raise Exception("The backend doesn't support hard_reboot")

    def soft_reboot(self):
        try:
            self.remoter.run("sudo reboot", ignore_status=True, retry=0)
        except Exception:  # noqa: BLE001
            pass

    def restart_binary_protocol(self, verify_up=True):
        """Restart the native transport."""
        # Disable cql interface, so all connections will be dropped, but the node will still function as replica
        self.run_nodetool(sub_cmd="disablebinary")
        # Bring cql interface back
        self.run_nodetool(sub_cmd="enablebinary")

        if verify_up:
            self.wait_db_up(timeout=60)

    @property
    def uptime(self):
        return datetime.strptime(self.remoter.run("uptime -s", ignore_status=True).stdout.strip(), "%Y-%m-%d %H:%M:%S")

    def _reboot_inner(self, hard, verify_ssh, uptime_changed):
        """Execute the reboot sequence: trigger reboot, wait for uptime change, optionally verify SSH.

        Args:
            hard: If True, perform a hard reboot (power cycle). If False, perform a soft reboot via SSH.
            verify_ssh: If True, wait for SSH connectivity to be restored after reboot.
            uptime_changed: Callable returning True once the node's uptime reflects a fresh boot.
        """
        if hard:
            self.log.debug("Hardly rebooting node")
            with DbNodeLogger([self], "hard reboot node", target_node=self):
                self.hard_reboot()
        else:
            self.log.debug("Softly rebooting node")
            if not self.remoter.is_up(60):
                raise RuntimeError("Target host is down")
            with DbNodeLogger([self], "soft reboot node", target_node=self):
                self.soft_reboot()

        # wait until the reboot is executed
        wait.wait_for(func=uptime_changed, step=10, timeout=60 * 45, throw_exc=True)

        if verify_ssh:
            self.wait_ssh_up()

    def reboot(self, hard=True, verify_ssh=True):
        pre_uptime = self.uptime

        def uptime_changed():
            try:
                post_uptime = self.uptime
                # In one job, I found the `uptime -s` result increased 1 second without real
                # reboot, it might be caused by normal timedrift. So we should not treat it as
                # reboot finish if the uptime change is very short.
                #
                # The uptime is the time kernel to start, so the normal time gap between two
                # uptime should contain system start time of first reboot, and the bios reset
                # time of second reboot. In the problem job, one complete reboot costed 3 mins
                # and 27 seconds.
                #
                # The real gap time is effected many factors (instance type, system load, cloud
                # platform load, enabled services in system, etc), so here we just expect the gap
                # time is larger than 5 seconds.
                #
                # The added a time gap check will ignore short uptime change before real reboot.
                return pre_uptime != post_uptime and (post_uptime - pre_uptime).seconds > 5
            except SSHException as ex:
                self.log.debug("Network isn't available, reboot might already start, %s" % ex)
                return False
            except Exception as ex:  # noqa: BLE001
                self.log.debug("Failed to get uptime during reboot, %s" % ex)
                return False

        if self.kernel_panic_checker:
            with self.kernel_panic_checker.suspended():
                self._reboot_inner(hard, verify_ssh, uptime_changed)
        else:
            self._reboot_inner(hard, verify_ssh, uptime_changed)

    @cached_property
    def node_type(self) -> "str":
        if "db-node" in self.name:
            self.log.info("node_type = db")
            return "db"
        if "monitor" in self.name:
            self.log.info("node_type = monitor")
            return "monitor"
        if "loader" in self.name:
            self.log.info("node_type = loader")
            return "loader"
        return "unknown"

    @log_run_info
    def start_task_threads(self):
        self.start_journal_thread()
        self.start_spot_monitoring_if_needed()
        if self.node_type == "db":
            self.start_coredump_thread()
            self.start_db_log_reader_thread()
        elif self.node_type == "loader":
            self.start_coredump_thread()
        elif self.node_type == "monitor":
            # TODO: start alert manager thread here when start_task_threads will be run after node setup
            # self.start_alert_manager_thread()
            if self.test_config.BACKTRACE_DECODING:
                self.start_decode_on_monitor_node_thread()

    def get_backtraces(self):
        if not self._coredump_thread:
            return
        self._coredump_thread.process_coredumps()

    @property
    def n_coredumps(self):
        if not self._coredump_thread:
            return 0
        return self._coredump_thread.n_coredumps

    @log_run_info
    def stop_task_threads(self):
        if self.kernel_panic_checker:
            # Teardown terminates the instance before the checker is stopped, the node going away is expected now
            self.kernel_panic_checker.fail_on_ssh_lost = False
        if self.termination_event.is_set():
            return
        self.log.info("Set termination_event")
        self.termination_event.set()
        if self._coredump_thread and self._coredump_thread.is_alive():
            self._coredump_thread.stop()
        if self._db_log_reader_thread and self._db_log_reader_thread.is_alive():
            self._db_log_reader_thread.stop()
        if self._alert_manager and self._alert_manager.is_alive():
            self._alert_manager.stop()
        if self._journal_thread:
            self._journal_thread.stop(timeout=5)

    @log_run_info
    def wait_till_tasks_threads_are_stopped(self, timeout: float = 120):
        await_bucket = []
        if self._spot_monitoring_thread and self._spot_monitoring_thread.is_alive():
            await_bucket.append(self._spot_monitoring_thread)
        if self._db_log_reader_thread and self._db_log_reader_thread.is_alive():
            await_bucket.append(self._db_log_reader_thread)
        if self._alert_manager and self._alert_manager.is_alive():
            await_bucket.append(self._alert_manager)
        if self._decoding_backtraces_thread and self._decoding_backtraces_thread.is_alive():
            await_bucket.append(self._decoding_backtraces_thread)
        end_time = time.perf_counter() + timeout
        for thread in await_bucket:
            thread.join(max(0, end_time - time.perf_counter()))

        if self._coredump_thread:
            self._coredump_thread.join(300)
            if self._coredump_thread.is_alive():
                self.log.warning("Coredump thread still alive after 300s, abandoning")
        if self._journal_thread:
            self._journal_thread.stop(timeout // 10)
        if self._scylla_manager_journal_thread:
            self.stop_scylla_manager_log_capture(timeout // 10)
        self._decoding_backtraces_thread = None
        if self._docker_log_process:
            self._docker_log_process.kill()

    def get_installed_packages(self):
        """Get installed packages on node

        Execute package manager command and get
        list of all installed packages
        """
        if self.distro.is_ubuntu or self.distro.is_debian:
            cmd = "dpkg-query --show"
        else:
            cmd = "rpm -qa"

        try:
            result = self.remoter.run(cmd, verbose=False)
            return result.stdout.strip()
        except Exception as details:  # noqa: BLE001
            self.log.error("Error retrieving installed packages: %s", details)
            return None

    def destroy(self):
        self._stop_kernel_panic_checker()
        self.stop_task_threads()
        if self.remoter:
            self.remoter.stop()
            # The instance is gone, so drop the remoter as well: it is kept reachable through
            # `cluster.dead_nodes_list` and `nemesis.target_node`, and any later attempt to run
            # a command on it would block until the SSH connect timeout expires, several times
            # over, for every access.
            self.remoter = None
        self.destroyed = True
        ContainerManager.destroy_all_containers(self)
        self._terminate_node_in_argus()
        LOGGER.info("%s destroyed", self)

    def wait_ssh_up(self, verbose=True, timeout=500):
        text = None
        if verbose:
            text = "%s: Waiting for SSH to be up" % self.name

        ssh_timeout_multiplier = 3
        with adaptive_timeout(Operations.SSH_CONNECTIVITY, node=self, timeout=timeout, node_available=False):
            try:
                wait.wait_for(
                    func=self.remoter.is_up,
                    step=10 * ssh_timeout_multiplier,
                    text=text,
                    timeout=timeout * ssh_timeout_multiplier,
                    throw_exc=True,
                )
            except WaitForTimeoutError as exc:
                reason = f"as {self.remoter.user}@{self.remoter.hostname}"
                if (last_error := self.remoter.last_is_up_error) is not None:
                    reason += f", last SSH error: {last_error!r}"
                raise WaitForTimeoutError(f"{exc} ({reason})") from exc

    def is_port_used(self, port: int, service_name: str) -> bool:
        """Wait for the port to be used for the specified timeout. Returns True if used and False otherwise."""
        try:
            socket.create_connection((self.cql_address, port)).close()
            return True
        except socket.gaierror as details:
            # gaierror is an OSError, so without this branch an unresolvable `cql_address` is
            # indistinguishable from "the port is not open yet" and the caller just times out
            self.log.error(
                "Cannot resolve '%s' while checking for '%s' on port %s: %s",
                self.cql_address,
                service_name,
                port,
                details,
            )
            return False
        except OSError:
            return False
        except Exception as details:  # noqa: BLE001
            self.log.error("Error checking for '%s' on port %s: %s", service_name, port, details)
            return False

    def db_up(self):
        return self.is_port_used(port=self.CQL_PORT, service_name="scylla-server")

    def jmx_up(self):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return True
        return (
            self.remoter.run(
                f"{self.systemctl} is-active scylla-jmx.service && "
                f"{self.systemctl} status scylla-jmx.service | grep 'JMX is enabled to receive remote connections on port'",
                timeout=10,
                ignore_status=True,
            ).return_code
            == 0
        )

    def cs_installed(self, cassandra_stress_bin=None):
        if cassandra_stress_bin is None:
            cassandra_stress_bin = "/usr/bin/cassandra-stress"
        return self.file_exists(cassandra_stress_bin)

    @staticmethod
    def _parse_cfstats(cfstats_output):
        stat_dict = {}
        for line in cfstats_output.splitlines()[1:]:
            # Example of line of cfstats output:
            #       Space used (total): 123456
            stat_line = [element for element in line.strip().split(":") if element]
            if stat_line:
                try:
                    try:
                        # Fix for space_node_threshold: if there are a few tables in the keyspace and space is used by the
                        # table, that arrives last in the cfstats output, will be less then space_node_threshold,
                        # the nemesis never will be run. Because of this, we sum space of all tables in the keyspace
                        # This function is used just for wait_total_space_used_per_node, so I fix "Space used.." statistics only
                        current_value = (
                            stat_dict[stat_line[0]] if "Space used" in stat_line[0] and stat_line[0] in stat_dict else 0
                        )
                        if "." in stat_line[1].split()[0]:
                            stat_dict[stat_line[0]] = float(stat_line[1].split()[0]) + current_value
                        else:
                            stat_dict[stat_line[0]] = int(stat_line[1].split()[0]) + current_value
                    except IndexError:
                        continue
                except ValueError:
                    stat_dict[stat_line[0]] = stat_line[1].split()[0]
        return stat_dict

    def _is_storage_virtualized(self):
        return self.is_docker()

    def fstrim_scylla_disks(self):
        if not self._is_storage_virtualized():
            result = self.remoter.sudo("fstrim -v /var/lib/scylla", ignore_status=True)
            if result.failed:
                TestFrameworkEvent(
                    source=self.__class__.__name__,
                    source_method="fstrim_scylla_disks",
                    message=f"fstrim'ming of Scylla disks was failed: stdout: {result.stdout}, stderr: {result.stderr}",
                    severity=Severity.ERROR,
                ).publish_or_dump()
        else:
            TestFrameworkEvent(
                source=self.__class__.__name__,
                source_method="fstrim_scylla_disks",
                message="fstrim'ming of Scylla disks was skipped",
                severity=Severity.WARNING,
            ).publish_or_dump()

    def get_cfstats(self, keyspace):
        def keyspace_available():
            self.run_nodetool("flush", ignore_status=True, timeout=300)
            res = self.run_nodetool(sub_cmd="cfstats", args=keyspace, ignore_status=True, timeout=300)
            return res.exit_status == 0

        wait.wait_for(
            keyspace_available,
            timeout=600,
            step=60,
            text=f"Waiting until keyspace {keyspace} is available",
            throw_exc=False,
        )
        # Don't need NodetoolEvent when waiting for space_node_threshold before start the nemesis, not publish it
        result = self.run_nodetool(
            sub_cmd="cfstats",
            args=keyspace,
            timeout=300,
            warning_event_on_exception=(
                Failure,
                UnexpectedExit,
                Libssh2_UnexpectedExit,
            ),
            publish_event=False,
        )

        return self._parse_cfstats(result.stdout)

    def wait_jmx_up(self, verbose=True, timeout=None):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return

        text = None
        if verbose:
            text = "%s: Waiting for JMX service to be up" % self.name
        wait.wait_for(func=self.jmx_up, step=60, text=text, timeout=timeout, throw_exc=True)

    def wait_jmx_down(self, verbose=True, timeout=None):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return

        text = None
        if verbose:
            text = "%s: Waiting for JMX service to be down" % self.name
        wait.wait_for(func=lambda: not self.jmx_up(), step=60, text=text, timeout=timeout, throw_exc=True)

    def verify_cql_address_resolvable(self, timeout: int = CQL_ADDRESS_RESOLVE_TIMEOUT) -> None:
        """Fail fast when `cql_address` is a DNS name the sct-runner cannot resolve.

        With `use_dns_names`, `cql_address` is the node's cloud-internal DNS name. A name that
        does not resolve never starts resolving on its own, yet every CQL probe then fails with
        `socket.gaierror` - an `OSError`, so it looks exactly like "the port is not open yet"
        and the caller burns its whole timeout in silence. Resolving once up front turns that
        into an immediate, named failure.
        """
        deadline = time.time() + timeout
        while True:
            try:
                socket.getaddrinfo(self.cql_address, self.CQL_PORT, proto=socket.IPPROTO_TCP)
                return
            except socket.gaierror as details:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise CqlAddressUnresolvableError(
                        f"{self.name}: cql_address '{self.cql_address}' did not resolve within {timeout}s: {details}. "
                        f"On AWS this happens when the cluster was relocated to a region other than the "
                        f"sct-runner's, because EC2 private DNS names do not resolve from another region's VPC."
                    ) from details
                # never sleep past the caller's deadline - `timeout` is an upper bound, not a hint
                time.sleep(min(self.CQL_ADDRESS_RESOLVE_STEP, remaining))

    def wait_db_up(self, verbose=True, timeout=3600):
        """Wait until the node answers on its CQL port, reporting a node which never did.

        Args:
            verbose: log a line on every poll saying which node is being waited for.
            timeout: seconds to keep polling before raising. A falsey timeout polls forever,
                and so never reports anything - there is no giving up to report on.

        Raises:
            WaitForTimeoutError: the port did not open within `timeout`. Why it stayed
                unreachable is reported first, see `log_cql_unreachable_diagnostics()`.
            ExitByEventError: the wait was stopped through `stop_wait_db_up_event`. Nothing
                is reported, the wait was cut short on purpose and the node is not at fault.
        """
        text = None
        if verbose:
            text = "%s: Waiting for DB services to be up" % self.name

        self.verify_cql_address_resolvable(timeout=min(self.CQL_ADDRESS_RESOLVE_TIMEOUT, timeout))
        try:
            wait.wait_for(
                func=self.db_up,
                step=5,
                text=text,
                timeout=timeout,
                throw_exc=True,
                stop_event=self.stop_wait_db_up_event,
            )
        except WaitForTimeoutError:
            # the node is still up at this point, and about to be torn down or replaced by
            # whoever was waiting for it: last chance to tell a node which is up but
            # unreachable from one which never started (SCT-479)
            self.log_cql_unreachable_diagnostics()
            raise

    def log_cql_unreachable_diagnostics(self) -> None:
        """Report why the CQL port stayed unreachable for the whole of `wait_db_up()`.

        A node which serves CQL locally but is unreachable from SCT looks exactly like a node
        which never started: both keep `db_up()` returning False until the timeout expires,
        an hour later (SCT-479). Tell the two apart while the node is still there to look at.

        Best-effort by design: a node which cannot be reached over SSH either leaves the wait
        to fail with nothing said about it, exactly as it did before.
        """
        command_timeout = DB_UP_DIAGNOSTICS_BUDGET // 3
        try:
            listening = self.remoter.run("ss -ltn", ignore_status=True, verbose=False, timeout=command_timeout)
            bound_to = self.cql_listening_addresses(listening.stdout) if listening.ok else set()
            if not bound_to:
                self.log.debug("Node %s does not listen on the CQL port yet", self.name)
                return
            # a listener on an address SCT does not connect to is a local bind problem, and
            # blaming the network for it sends whoever reads this down the wrong path
            if not bound_to & (CQL_WILDCARD_ADDRESSES | {self.cql_address}):
                message = (
                    f"Node {self.name} listens on the CQL port at {', '.join(sorted(bound_to))}, and not on "
                    f"{self.cql_address} which SCT connects to - Scylla bound CQL to the wrong address."
                )
                self.log.warning(message)
                InfoEvent(message=message, severity=Severity.WARNING).publish()
                return
            message = (
                f"Node {self.name} listens on the CQL port locally, but {self.cql_address}:{self.CQL_PORT} "
                f"is not reachable from SCT. The node itself is up, so the traffic to it is being dropped "
                f"on the way - its netfilter rules and routing state are in the node log."
            )
            self.log.warning(message)
            self.log.warning("netfilter rules on %s:\n%s", self.name, self.get_firewall_rules())
            network_state = self.remoter.run(
                "ip -d addr; ip route; ip -6 route; ip rule; ip -6 rule; ip neigh; ip -6 neigh",
                ignore_status=True,
                verbose=False,
                timeout=command_timeout,
            )
            self.log.warning("network state of %s:\n%s", self.name, network_state.stdout)
            # WARNING, not ERROR: this only says why the wait failed, the failure itself gets
            # its own event from whoever was waiting for the node
            InfoEvent(message=message, severity=Severity.WARNING).publish()
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Failed to collect the diagnostics of the unreachable node %s: %s", self.name, exc)

    def cql_listening_addresses(self, ss_output: str) -> set[str]:
        """The addresses the CQL port is bound to, read from the output of `ss -ltn`.

        Args:
            ss_output: the listening sockets of the node, as `ss -ltn` prints them.

        Returns:
            The local addresses of the listeners on the CQL port, with the wildcards
            (`0.0.0.0`, `*`, `::`) kept as they are. Empty when nothing listens on it.
        """
        addresses = set()
        for line in ss_output.splitlines():
            fields = line.split()
            if len(fields) < 4:
                continue
            address, _, port = fields[3].rpartition(":")
            if port == str(self.CQL_PORT):
                addresses.add(address.strip("[]"))
        return addresses

    def is_manager_agent_up(self, port=None):
        port = port if port else self.MANAGER_AGENT_PORT
        # When the agent is IP, it should answer an https request of https://NODE_IP:10001/ping with status code 204
        # Scylla Manager Agent uses Scylla listen/broadcast address - https://manager.docs.scylladb.com/stable/config/
        # scylla-manager-agent-config.html#:~:text=value.%0A%23auth_token%3A-,%23%20Bind%20REST%20API%20to,-the%20specified%20TCP
        http_address = f"https://{normalize_ipv6_url(self.scylla_listen_address)}:{port}/ping"
        curl_output = self.remoter.run(
            cmd=f'''curl -k --write-out "%{{http_code}}\n" --silent --output /dev/null "{http_address}"''',
            verbose=True,
            ignore_status=True,
        )
        LOGGER.debug("curl with scylla_listen_address stdout: %s", curl_output.stdout)
        http_status_code = int(curl_output.stdout.strip())
        return http_status_code == 204

    def wait_manager_agent_up(self, verbose=True, timeout=180):
        text = None
        if verbose:
            text = "%s: Waiting for manager agent to be up" % self.name
        wait.wait_for(func=self.is_manager_agent_up, step=10, text=text, timeout=timeout, throw_exc=True)

    def is_manager_server_up(self, port=None):
        port = port if port else self.MANAGER_SERVER_PORT
        # When the manager has started,
        # it should answer an http request of https://127.0.0.1:5080/ping with status code 204
        # The port is only open locally, hence using curl instead
        curl_output = self.remoter.run(
            f'''curl --write-out "%{{http_code}}\n" --silent --output /dev/null "http://127.0.0.1:{port}/ping"''',
            verbose=True,
            ignore_status=True,
        )
        http_status_code = int(curl_output.stdout.strip())
        return http_status_code == 204

    def wait_manager_server_up(self, verbose=True, timeout=300, port=None):
        text = None
        if verbose:
            text = "%s: Waiting for manager server to be up" % self.name
        try:
            wait.wait_for(
                func=self.is_manager_server_up, port=port, step=10, text=text, timeout=timeout, throw_exc=True
            )
        except RetryError:
            wait.wait_for(
                func=self.is_manager_server_up,
                port=self.OLD_MANAGER_PORT,
                step=10,
                text=text,
                timeout=timeout,
                throw_exc=True,
            )

    def restart_manager_server(self, port=None):
        self.remoter.sudo("systemctl restart scylla-manager")
        self.wait_manager_server_up(port=port)

    # Configuration node-exporter.service when use IPv6

    def set_web_listen_address(self):
        node_exporter_file = "/usr/lib/systemd/system/node-exporter.service"
        find_web_param = self.remoter.run('grep "web.listen-address" %s' % node_exporter_file, ignore_status=True)
        if find_web_param.exit_status == 1:
            cmd = (
                """sudo sh -c "sed -i 's|ExecStart=/usr/bin/node_exporter  --collector.interrupts|"""
                """ExecStart=/usr/bin/node_exporter  --collector.interrupts """
                """--web.listen-address="[%s]:9100"|g' %s" """ % (self.ip_address, node_exporter_file)
            )
            self.remoter.run(cmd)
            self.remoter.run("sudo systemctl restart node-exporter.service")

    def wait_db_down(self, verbose=True, timeout=3600, check_interval=60):
        text = None
        if verbose:
            text = "%s: Waiting for DB services to be down" % self.name
        wait.wait_for(func=lambda: not self.db_up(), step=check_interval, text=text, timeout=timeout, throw_exc=True)

    def wait_cs_installed(self, verbose=True):
        text = None
        if verbose:
            text = "%s: Waiting for cassandra-stress" % self.name
        wait.wait_for(func=self.cs_installed, step=60, text=text, throw_exc=False)

    def mark_log(self):
        """
        Returns "a mark" to the current position of this node Cassandra log.
        This is for use with the from_mark parameter of watch_log_for_* methods,
        allowing to watch the log from the position when this method was called.
        """
        if not os.path.exists(self.system_log):
            return 0
        with open(self.system_log, encoding="utf-8") as log_file:
            log_file.seek(0, os.SEEK_END)
            return log_file.tell()

    def follow_system_log(
        self, patterns: Optional[List[Union[str, re.Pattern, LogEvent]]] = None, start_from_beginning: bool = False
    ) -> Iterable[str]:
        stream = File(self.system_log)
        if not start_from_beginning:
            stream.move_to_end()
        if not patterns:
            patterns = [p[0] for p in SYSTEM_ERROR_EVENTS_PATTERNS]
        regexps = []
        for pattern in patterns:
            if isinstance(pattern, re.Pattern):
                regexps.append(pattern)
            elif isinstance(pattern, str):
                regexps.append(re.compile(pattern, flags=re.IGNORECASE))
            elif isinstance(pattern, LogEvent):
                regexps.append(re.compile(pattern.regex, flags=re.IGNORECASE))
        return stream.read_lines_filtered(*regexps)

    @contextlib.contextmanager
    def open_system_log(self, on_datetime: Optional[datetime] = None) -> IO[AnyStr]:
        """Opens system log file and seeks to the given datetime."""
        with open(self.system_log, "r", encoding="utf-8") as log_file:
            if not on_datetime:
                yield log_file
                return
            else:
                # ignore microseconds because log lines don't have them
                on_datetime = on_datetime.replace(microsecond=0)
            left, right = 0, log_file.seek(0, 2)
            log_size = right
            while left <= right:
                mid = (left + right) // 2
                log_file.seek(mid)
                log_file.readline()  # skip line fragment
                line = log_file.readline()
                if not line:  # EOF
                    right = mid - 1
                    continue
                while True:
                    try:
                        log_time = datetime.fromisoformat(line.split(" ")[0]).replace(tzinfo=None)
                    except ValueError:
                        # in case it gets to split line fragment
                        line = log_file.readline()
                        if not line:
                            return
                        continue
                    break
                if log_time < on_datetime:
                    left = mid + 1
                elif log_time >= on_datetime:
                    right = mid - 1
            self.log.debug(
                "Asked to open log at %s, the closest log line is %s. log size: %s, line: <%s>...",
                on_datetime,
                log_time,
                log_size,
                line[:100],
            )
            yield log_file

    def start_decode_on_monitor_node_thread(self):
        self._decoding_backtraces_thread = threading.Thread(
            target=self.decode_backtrace, name="DecodeBacktraceThread", daemon=True
        )
        self._decoding_backtraces_thread.daemon = True
        self._decoding_backtraces_thread.start()

    @lru_cache(maxsize=None)
    @retrying(
        n=3,
        sleep_time=5,
        allowed_exceptions=(requests.RequestException,),
        message="Decoding backtrace via backtrace.scylladb.com",
    )
    def _decode_via_external_service(self, build_id: str, raw_backtrace: str) -> str:
        """Decode backtrace using the external backtraces.scylladb.com service.

        Transient HTTP/network errors (404, 5xx, timeouts, connection errors) are retried;
        a reply with success=false is a processing error on the service side and is final.

        Args:
            build_id: hex build ID of the scylla binary
            raw_backtrace: raw backtrace string (newline-separated addresses)

        Returns:
            decoded backtrace string (stdout from the service)

        Raises:
            requests.RequestException: on network/HTTP error after all retries
            ValueError: if the service returns success=false
        """
        response = requests.post(
            "https://backtrace.scylladb.com/api/backtrace",
            json={"build_id": build_id, "input": "Backtrace:\n" + raw_backtrace},
            timeout=120,
        )
        response.raise_for_status()
        result = response.json()
        if not result.get("success"):
            raise ValueError(f"External backtrace service failed: {result.get('stderr', 'unknown error')}")
        return result["stdout"]

    def decode_backtrace(self):
        while True:
            event = None
            try:
                obj = self.test_config.DECODING_QUEUE.get(timeout=DECODING_QUEUE_POLL_SECONDS)
                event = obj["event"]
                self.log.debug("Event origin severity: %s", event.severity)
                event.build_id = obj["build_id"]
                if decoded := self._decode_backtrace_via_service(event.build_id, event.raw_backtrace):
                    event.backtrace = decoded
            except queue.Empty:
                # each decoder stops on its own termination_event, the queue is shared by all monitors.
                # only a timed-out get() proves the queue is drained, empty() lags put() on a multiprocessing queue
                if self.termination_event.is_set():
                    break
            except Exception as details:  # noqa: BLE001
                self.log.error("failed to decode backtrace %s", details)
                if "is closed" in str(details):
                    break
            finally:
                if event:
                    event.ready_to_publish()
                    event.publish()

    def _decode_backtrace_via_service(self, build_id: Optional[str], raw_backtrace: str) -> Optional[str]:
        """Decode a backtrace with backtrace.scylladb.com, or return None to publish it undecoded.

        Backtraces are never decoded locally. An undecoded backtrace can still be decoded later from
        the build id and the raw addresses.
        """
        if not build_id:
            self.log.warning("No build-id known for this backtrace, publishing it undecoded")
            return None

        if time.monotonic() < self._backtrace_service_cooldown.get(build_id, 0):
            self.log.debug("Backtrace service is in cooldown for build_id=%s, publishing raw backtrace", build_id)
            return None

        try:
            decoded = self._decode_via_external_service(build_id, raw_backtrace)
        except Exception as exc:  # noqa: BLE001
            self._backtrace_service_cooldown[build_id] = time.monotonic() + BACKTRACE_SERVICE_COOLDOWN_SEC
            self.log.warning(
                "External backtrace service failed for build_id=%s (%s); publishing the raw backtrace, "
                "it can be decoded later. Not asking the service about this build for the next %d min",
                build_id,
                exc,
                BACKTRACE_SERVICE_COOLDOWN_SEC // MINUTE_IN_SEC,
            )
            return None
        self.log.debug("Decoded backtrace via external service for build_id=%s", build_id)
        return decoded

    def get_scylla_build_id(self) -> Optional[str]:
        for scylla_executable in (
            "/usr/bin/scylla",
            "/opt/scylladb/libexec/scylla",
        ):
            build_id_result = self.remoter.run(
                f"{self.add_install_prefix(scylla_executable)} --build-id", ignore_status=True
            )
            if build_id_result.ok:
                return build_id_result.stdout.strip()
        return None

    def _remote_yaml(self, path, sudo=True):
        self.log.debug("Update %s YAML file", path)
        return remote_file(
            remoter=self.remoter,
            remote_path=path,
            serializer=dict_to_yaml_file,
            deserializer=yaml_file_to_dict,
            sudo=sudo,
        )

    def _remote_properties(self, path):
        self.log.debug("Update %s properties configuration file", path)
        return remote_file(
            remoter=self.remoter,
            remote_path=path,
            serializer=properties.serialize,
            deserializer=properties.deserialize,
            sudo=True,
        )

    def remote_cassandra_rackdc_properties(self):
        return self._remote_properties(path=self.add_install_prefix(abs_path=SCYLLA_PROPERTIES_PATH))

    @contextlib.contextmanager
    def remote_scylla_yaml(self) -> ContextManager[ScyllaYaml]:
        with self._remote_yaml(path=self.add_install_prefix(abs_path=SCYLLA_YAML_PATH)) as scylla_yaml:
            new_scylla_yaml = ScyllaYaml(**scylla_yaml)
            old_scylla_yaml = new_scylla_yaml.copy()
            yield new_scylla_yaml
            diff = old_scylla_yaml.diff(new_scylla_yaml)
            if not diff:
                ScyllaYamlUpdateEvent(
                    node_name=self.name, message=f"ScyllaYaml has not been changed on node: {self.name}"
                ).publish()
                return
            scylla_yaml.clear()
            scylla_yaml.update(
                new_scylla_yaml.model_dump(
                    exclude_none=True,
                    exclude_unset=True,
                    exclude_defaults=True,
                    # NOTE: explicit fields included into yaml no matter what,
                    #  they are needed for nodetool to operate properly
                    explicit=["partitioner", "commitlog_sync", "commitlog_sync_period_in_ms", "endpoint_snitch"],
                )
            )
            ScyllaYamlUpdateEvent(
                node_name=self.name, message=f"ScyllaYaml has been changed on node: {self.name}. Diff: {diff}"
            ).publish()

    def remote_manager_yaml(self):
        return self._remote_yaml(path=SCYLLA_MANAGER_YAML_PATH)

    def remote_manager_agent_yaml(self):
        return self._remote_yaml(path=SCYLLA_MANAGER_AGENT_YAML_PATH)

    def get_saslauthd_config(self):
        if self.test_config.LDAP_ADDRESS is None:
            return {}
        ldap_server_ip = "127.0.0.1" if self.ip_ssh_connections == "public" else self.test_config.LDAP_ADDRESS[0]
        ldap_port = (
            LDAP_SSH_TUNNEL_LOCAL_PORT if self.ip_ssh_connections == "public" else self.test_config.LDAP_ADDRESS[1]
        )
        return {
            "ldap_servers": f"ldap://{ldap_server_ip}:{ldap_port}/",
            "ldap_search_base": f"ou=Person,{LDAP_BASE_OBJECT}",
            "ldap_bind_dn": f"cn=admin,{LDAP_BASE_OBJECT}",
            "ldap_bind_pw": LDAP_PASSWORD,
        }

    @staticmethod
    def get_saslauthd_ms_ad_config():
        ldap_ms_ad_credentials = KeyStore().get_ldap_ms_ad_credentials()
        ldap_server_ip = ldap_ms_ad_credentials["server_address"]
        ldap_port = LDAP_PORT
        ldap_search_base = f"OU=People,{LDAP_BASE_OBJECT}"
        ldap_bind_dn = ldap_ms_ad_credentials["ldap_bind_dn"]
        ldap_bind_pw = ldap_ms_ad_credentials["admin_password"]

        return {
            "ldap_servers": f"ldap://{ldap_server_ip}:{ldap_port}/",
            "ldap_search_base": ldap_search_base,
            "ldap_filter": "(cn=%u)",
            "ldap_bind_dn": ldap_bind_dn,
            "ldap_bind_pw": ldap_bind_pw,
        }

    def config_setup(self, append_scylla_args="", debug_install=False, **_):
        with self.remote_scylla_yaml() as scylla_yml:
            scylla_yml.update(self.parent_cluster.proposed_scylla_yaml, self.proposed_scylla_yaml)

        self.process_scylla_args(append_scylla_args)

        if debug_install:
            if self.distro.is_rhel_like:
                self.remoter.sudo(rpm_cmd("yum", "install -y scylla-gdb"), verbose=True, ignore_status=True)
            elif self.distro.is_sles:
                self.remoter.sudo("zypper install -y scylla-gdb", verbose=True, ignore_status=True)

        self.fix_scylla_server_systemd_config()

    def fix_scylla_server_systemd_config(self):
        if self.is_docker():
            # we don't have systemd working inside docker
            return

        if self.systemd_version >= 240:
            self.log.debug("systemd version %d >= 240: we can change FinalKillSignal", self.systemd_version)
            self.remoter.sudo(
                shell_script_cmd("""\
                mkdir -p /etc/systemd/system/scylla-server.service.d
                cat <<EOF > /etc/systemd/system/scylla-server.service.d/override.conf
                [Service]
                FinalKillSignal=SIGABRT
                EOF
                systemctl daemon-reload
            """)
            )

    def process_scylla_args(self, append_scylla_args=""):
        if append_scylla_args:
            scylla_help = self.remoter.run(
                f"{self.add_install_prefix('/usr/bin/scylla')} --help", ignore_status=True, verbose=False
            ).stdout
            scylla_help_seastar = self.remoter.run(
                f"{self.add_install_prefix('/usr/bin/scylla')} --help-seastar", ignore_status=True, verbose=False
            ).stdout
            scylla_arg_parser = ScyllaArgParser.from_scylla_help(
                help_text=f"{scylla_help}\n{scylla_help_seastar}",
                duplicate_cb=lambda dups: ScyllaHelpErrorEvent.duplicate(
                    message=f"Scylla help contains duplicate for the following arguments: {','.join(dups)}"
                ).publish(),
            )
            append_scylla_args = scylla_arg_parser.filter_args(
                append_scylla_args,
                unknown_args_cb=lambda args: ScyllaHelpErrorEvent.filtered(
                    message="Following arguments are filtered out: " + ",".join(args)
                ).publish(),
            )
        if self.parent_cluster.params.get("db_nodes_shards_selection") == "random":
            append_scylla_args += f" --smp {self.scylla_random_shards()}"

        if append_scylla_args:
            self.log.debug("Append following args to scylla: `%s'", append_scylla_args)
            self.remoter.sudo(
                f"sed -i '/{append_scylla_args}/! s/SCYLLA_ARGS=\"/&{append_scylla_args} /' "
                f"{self.scylla_server_sysconfig_path}"
            )

    def config_client_encrypt(self):
        install_client_certificate(self.remoter, self.ip_address)

    def create_node_certificate(
        self, cert_file, cert_key, csr_file=None, extra_ip_addresses=None, extra_dns_names=None
    ):
        ip_addresses = [self.ip_address, self.public_ip_address]
        if extra_ip_addresses:
            ip_addresses.extend(extra_ip_addresses)
        dns_names = [self.public_dns_name, self.private_dns_name]
        if extra_dns_names:
            dns_names.extend(extra_dns_names)
        create_certificate(
            cert_file,
            cert_key,
            self.name,
            ca_cert_file=CA_CERT_FILE,
            ca_key_file=CA_KEY_FILE,
            server_csr_file=csr_file,
            ip_addresses=ip_addresses,
            dns_names=dns_names,
        )

    @cached_property
    def ssl_conf_dir(self):
        ssl_dir = Path(get_data_dir_path("ssl_conf")) / self.ip_address
        ssl_dir.mkdir(parents=True, exist_ok=True)
        return ssl_dir

    @retrying(n=3, sleep_time=10, allowed_exceptions=(AssertionError,), message="Retrying on getting scylla repo")
    def download_scylla_repo(self, scylla_repo, scylla_source_only: bool = False):
        """Add the Scylla package repo to the node and refresh the package lists.

        Args:
            scylla_repo: URL of the repo file.
            scylla_source_only: On apt, refresh the lists of the Scylla source only. For a caller
                which refreshed the other sources minutes ago: the full refresh goes to every
                mirror again, and a slow one costs minutes.
        """
        if not scylla_repo:
            self.log.error("Scylla YUM repo file url is not provided, it should be defined in configuration YAML!!!")
            return
        if self.distro.is_rhel_like:
            repo_path = "/etc/yum.repos.d/scylla.repo"
            self.remoter.sudo(curl_with_retry(scylla_repo, output=repo_path, follow_redirects=True), retry=3)
            self.remoter.sudo("chown root:root %s" % repo_path)
            self.remoter.sudo("chmod 644 %s" % repo_path)
            result = self.remoter.run("cat %s" % repo_path, verbose=True)
            verify_scylla_repo_file(result.stdout, is_rhel_like=True)
        elif self.distro.is_sles:
            repo_path = "/etc/zypp/repos.d/scylla.repo"
            self.remoter.sudo(curl_with_retry(scylla_repo, output=repo_path, follow_redirects=True), retry=3)
            self.remoter.sudo("chown root:root %s" % repo_path)
            self.remoter.sudo("chmod 644 %s" % repo_path)
            result = self.remoter.run("cat %s" % repo_path, verbose=True)
            verify_scylla_repo_file(result.stdout, is_rhel_like=True)
        else:
            repo_path = APT_SCYLLA_SOURCE
            self.remoter.sudo(curl_with_retry(scylla_repo, output=repo_path, follow_redirects=True), retry=3)
            result = self.remoter.run("cat %s" % repo_path, verbose=True)
            verify_scylla_repo_file(result.stdout, is_rhel_like=False)
            self.install_package("gnupg2")
            self.fetch_apt_keys()
            if scylla_source_only:
                self.update_apt_source_lists(repo_path)
                return
        self.update_repo_cache()

    def download_scylla_manager_repo(self, scylla_repo: str) -> None:
        if self.distro.is_rhel_like:
            repo_path = "/etc/yum.repos.d/scylla-manager.repo"
        elif self.distro.is_sles:
            repo_path = "/etc/zypp/repos.d/scylla-manager.repo"
        else:
            repo_path = "/etc/apt/sources.list.d/scylla-manager.list"
        self.remoter.sudo(
            curl_with_retry(scylla_repo, output=repo_path, follow_redirects=True, retry_max_time=100), retry=3
        )

        # Prevent issue https://github.com/scylladb/scylla/issues/9683
        self.remoter.sudo(f"chmod 644 {repo_path}")

        if self.distro.is_debian_like:
            self.fetch_apt_keys()
            self.remoter.sudo(apt_cmd("update"), ignore_status=True)

    def fetch_apt_keys(self):
        """
        Fetch and install GPG keys for ScyllaDB's APT repository.

        Uses a temporary keyring in /tmp to fetch and export the keys, then installs them
        into /etc/apt/keyrings/scylladb.gpg. This approach is required for compatibility
        with Debian 13 and newer, which have changed how APT keys are managed and require
        keys to be stored in /etc/apt/keyrings rather than the legacy /etc/apt/trusted.gpg.
        The temporary keyring avoids polluting the system keyring and ensures the correct
        format for APT to use.

        Each key is tried from these sources in order, until one works:
        1. the key file Releng publishes on downloads.scylladb.com (SCYLLA_APT_KEY_URLS), the host
           the packages come from, so the setup does not depend on a public keyserver (SCT-871:
           a Canonical outage took keyserver.ubuntu.com down, and no other keyserver had the keys);
        2. HKP keyservers;
        3. keyserver.ubuntu.com over HTTPS.
        An HTTPS import counts only when the keyring then holds the requested key id, and only the
        requested keys are exported, so a file that carries an extra key cannot add it to apt.
        Every gpg invocation is followed by `gpgconf --kill all` so its forked helper daemons
        (`dirmngr`/`gpg-agent`) do not outlive the call inside the persistent SSH session.
        """
        self.remoter.sudo("mkdir -m 0755 -p /etc/apt/keyrings")
        temp_keyring = f"/tmp/temp-{uuid.uuid4()}.gpg"
        gpg_temp = f"gpg --homedir /tmp --no-default-keyring --keyring {temp_keyring}"
        # gpg forks dirmngr/gpg-agent, which then get stuck in the SSH session's systemd scope,
        # delaying session teardown and tripping SSH_CONNECTIVITY soft timeouts.
        kill_gpg_daemons = "gpgconf --homedir /tmp --kill all"
        hkp_keyservers = ["hkp://keyserver.ubuntu.com:80", "hkp://keys.openpgp.org", "hkp://pgp.mit.edu"]
        apt_keys = self.parent_cluster.params.get("scylla_apt_keys")

        def https_import(url: str, apt_key: str) -> str:
            curl_cmd = curl_with_retry(
                f"'{url}'",
                silent=True,
                follow_redirects=True,
                fail_early=True,
                retry=3,
                retry_max_time=60,
                extra_flags="-S",
            )
            # --list-keys fails unless the file held the key we asked for
            return shell_script_cmd(f"{curl_cmd} | {gpg_temp} --import && {gpg_temp} --list-keys {apt_key}")

        try:
            for apt_key in apt_keys:
                published_url = SCYLLA_APT_KEY_URLS.get(apt_key)
                sources = [(published_url, https_import(published_url, apt_key))] if published_url else []
                sources += [
                    (
                        keyserver,
                        f"timeout 30 {gpg_temp} --keyserver {keyserver} --keyserver-options timeout=10 --recv-keys {apt_key}",
                    )
                    for keyserver in hkp_keyservers
                ]
                lookup_url = f"https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x{apt_key}&options=mr"
                sources.append((lookup_url, https_import(lookup_url, apt_key)))
                for source, cmd in sources:
                    result = self.remoter.sudo(cmd, retry=1, ignore_status=True, timeout=120)
                    self.remoter.sudo(kill_gpg_daemons, ignore_status=True, verbose=False, timeout=60)
                    if result.ok:
                        LOGGER.debug("Fetched GPG key %s from %s", apt_key, source)
                        break
                else:
                    raise NodeSetupFailed(
                        node=self,
                        error_msg=f"Failed to fetch GPG key {apt_key} from downloads.scylladb.com, the keyservers and the HTTPS fallback",
                    )

            # Export only the requested keys to the keyring file
            self.remoter.sudo(
                shell_script_cmd(
                    f"{gpg_temp} --export --armor {' '.join(apt_keys)} | gpg --dearmor > /etc/apt/keyrings/scylladb.gpg"
                ),
                retry=3,
            )
        finally:
            # Ensure cleanup
            self.remoter.sudo(kill_gpg_daemons, ignore_status=True, verbose=False, timeout=60)
            self.remoter.sudo(f"rm -f {temp_keyring}", ignore_status=True)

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
            pkg_mgr = next(
                mgr
                for mgr in ["microdnf", "yum", "dnf"]
                if self.remoter.run(f"test -e /usr/bin/{mgr}", ignore_status=True).ok
            )
            if not pkg_mgr:
                raise NodeSetupFailed(
                    node=self,
                    error_msg="No supported RPM package manager found (expected one of: microdnf, yum, dnf)",
                )
            package_name = f"{package_name}-{package_version}*" if package_version else package_name
            install_cmd = rpm_cmd(pkg_mgr, f"install -y {package_name}")
            update_cmd = rpm_cmd(pkg_mgr, "update -y")
        elif self.distro.is_sles:
            package_name = f"{package_name}-{package_version}" if package_version else package_name
            install_cmd = f"zypper install -y {package_name}"
            update_cmd = "zypper update -y"
        else:
            pkg_cmd = apt_cmd()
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
            install_cmd = f"{pkg_cmd} install -y {package_name}"
            update_cmd = f"{pkg_cmd} update"
        if self.is_kubernetes():
            # NOTE: run "update" command because on K8S after each pod recreation we lose previous "update" results.
            #       And running some old Scylla docker images we may get errors refering to old/removed mirrors.
            self.remoter.sudo(update_cmd, ignore_status=ignore_status)
        try:
            self.remoter.sudo(install_cmd, ignore_status=ignore_status)
        except UnexpectedExit, Libssh2_UnexpectedExit:
            if self.distro.is_rhel_like or self.distro.is_sles:
                raise
            # NOTE: stale apt lists (e.g. baked into an image and never refreshed on the node) make
            #       the install fail the same way on every retry, so refresh them before the next attempt.
            #       Not done for yum/zypper: their `update_cmd` upgrades the system, and both refresh
            #       expired repo metadata on their own.
            self.remoter.sudo(apt_cmd("update", lock_wait=True), ignore_status=True)
            raise

    def remove_package(self, package_name: str, ignore_status: bool = True) -> None:
        """Uninstall a package, tolerating it not being installed at all."""
        if self.distro.is_rhel_like:
            pkg_mgr = next(
                (
                    mgr
                    for mgr in ["microdnf", "yum", "dnf"]
                    if self.remoter.run(f"test -e /usr/bin/{mgr}", ignore_status=True).ok
                ),
                None,
            )
            if not pkg_mgr:
                raise NodeSetupFailed(
                    node=self,
                    error_msg="No supported RPM package manager found (expected one of: microdnf, yum, dnf)",
                )
            remove_cmd = rpm_cmd(pkg_mgr, f"remove -y {package_name}")
        elif self.distro.is_sles:
            remove_cmd = f"zypper remove -y {package_name}"
        else:
            remove_cmd = apt_cmd(f"remove -y {package_name}")
        self.remoter.sudo(remove_cmd, ignore_status=ignore_status)

    def install_manager_agent(self, package_path: Optional[str] = None) -> None:
        package_name = "scylla-manager-agent"
        package_version = None
        if package_path:
            package_name = f"{package_path}scylla-manager-agent*"
        elif self.parent_cluster.params.get("scylla_mgmt_agent_address"):
            self.download_scylla_manager_repo(self.parent_cluster.params.get("scylla_mgmt_agent_address"))
        else:
            manager_version = self.parent_cluster.params.get("manager_version")
            agent_repo_url = get_manager_repo(manager_version, self.distro)
            self.download_scylla_manager_repo(agent_repo_url)
            # If patch version, this specific patch version should be installed. Otherwise, the latest is installed.
            if len(manager_version.split(".")) == 3:
                package_version = manager_version

        self.install_package(package_name, package_version)

        tls_cert_file = tls_key_file = None
        if self.remoter.sudo("scyllamgr_ssl_cert_gen", ignore_status=True).ok:
            tls_cert_file = SCYLLA_MANAGER_TLS_CERT_FILE
            tls_key_file = SCYLLA_MANAGER_TLS_KEY_FILE

        with self.remote_manager_agent_yaml() as manager_agent_yaml:
            manager_agent_yaml["auth_token"] = self.test_config.test_id()
            manager_agent_yaml["tls_cert_file"] = tls_cert_file
            manager_agent_yaml["tls_key_file"] = tls_key_file
            manager_agent_yaml["prometheus"] = f":{self.parent_cluster.params.get('manager_prometheus_port')}"

    def install_minicloud_ca(self) -> None:
        """Trust the minicloud CA, which signs its HTTPS endpoints (S3 etc.).

        Temporary until minicloud injects the CA itself.
        """
        if not is_minicloud_active(self.parent_cluster.params):
            return

        if self.distro.is_rhel_like:
            ca_file, update_cmd = "/etc/pki/ca-trust/source/anchors/minicloud.crt", "update-ca-trust"
        else:
            ca_file, update_cmd = "/usr/local/share/ca-certificates/minicloud.crt", "update-ca-certificates"
        self.remoter.sudo(f"curl -fsS -o {ca_file} {MINICLOUD_GUEST_CA_URL}")
        self.remoter.sudo(update_cmd)

    def update_manager_agent_backup_config(
        self, region: Optional[str] = None, general_config: Optional[dict[str, str]] = None
    ) -> None:
        """Update manager agent yaml configuration:
        1. Backup backend configuration (s3, gcs or azure section in scylla-manager-agent.yaml) - is updated always,
        independently on input parameters.
        2. Backup general configuration (rclone section in scylla-manager-agent.yaml) - is updated only
        if general_config is provided.
        """
        backup_backend = self.parent_cluster.params.get("backup_bucket_backend")
        cluster_backend = self.parent_cluster.params.get("cluster_backend")
        backup_backend_config = {}
        if backup_backend == "s3":
            # OCI is compatible with S3, so we use the S3 backend for OCI
            # but requires different endpoint and region configuration, as well as access keys.
            # object_storage_endpoints is a list of endpoints, we take the first one
            oci_endpoints = object_storage_endpoints(self.parent_cluster.params)
            if cluster_backend == "oci" and not oci_endpoints:
                self.log.warning(
                    "No object_storage_endpoints in append_scylla_yaml; "
                    "manager agent s3 backend is left unconfigured for OCI, backup will not work"
                )
            elif cluster_backend == "oci":
                backup_backend_config["endpoint"] = oci_endpoints[0]["name"]
                backup_backend_config["region"] = oci_endpoints[0]["aws_region"]
                backup_backend_config["access_key_id"] = self.test_config.backup_oci_credentials["access_key_id"]
                backup_backend_config["secret_access_key"] = self.test_config.backup_oci_credentials[
                    "secret_access_key"
                ]
                # forces path-style addressing, e.g.endpoint/bucket instead of bucket.endpoint
                # OCI is a subcase of AWS, but it's URLs are created different
                # AWS -> us-east-1.aws.com vs OCI -> oci.com/us-phoenix-1
                # See https://scylladb.atlassian.net/browse/CLOUD-4499
                backup_backend_config["provider"] = "Other"
            elif region and region != self.region:
                backup_backend_config["region"] = region
        elif backup_backend == "gcs":
            backup_backend_config["endpoint"] = "https://storage.googleapis.com"
        elif backup_backend == "azure":
            backup_backend_config["account"] = self.test_config.backup_azure_blob_credentials["account"]
            backup_backend_config["key"] = self.test_config.backup_azure_blob_credentials["key"]
        else:
            raise ValueError(f"{backup_backend=} is not supported")

        with self.remote_manager_agent_yaml() as manager_agent_yaml:
            manager_agent_yaml[backup_backend] = backup_backend_config
            if general_config:
                manager_agent_yaml["rclone"] = general_config

    def upgrade_manager_agent(self, scylla_mgmt_address: str, start_agent_after_upgrade: bool = True) -> None:
        self.download_scylla_manager_repo(scylla_mgmt_address)
        if self.distro.is_rhel_like:
            self.remoter.sudo("yum update scylla-manager-agent -y")
        elif self.distro.is_sles:
            self.remoter.sudo("zypper update scylla-manager-agent -y")
        else:
            self.remoter.sudo(apt_cmd("update"), ignore_status=True)
            self.remoter.sudo(apt_cmd("install -y scylla-manager-agent"))
        self.remoter.sudo("scyllamgr_agent_setup -y")
        if start_agent_after_upgrade:
            if self.is_docker():
                self.remoter.sudo("supervisorctl start scylla-manager-agent")
            else:
                self.remoter.sudo("systemctl start scylla-manager-agent")

    def clean_scylla_data(self):
        """Clean all scylla data file

        Commands are taken from instruction in docs.
        See https://docs.scylladb.com/operating-scylla/procedures/cluster-management/clear_data/
        """
        clean_commands_list = [
            "rm -rf /var/lib/scylla/data/*",
            "find /var/lib/scylla/commitlog -type f -delete",
            "find /var/lib/scylla/hints -type f -delete",
            "find /var/lib/scylla/view_hints -type f -delete",
        ]
        self.log.debug("Clean all files from scylla data dirs")
        for cmd in clean_commands_list:
            self.remoter.sudo(cmd, ignore_status=True)

    def clean_scylla(self):
        """Uninstall scylla"""
        self.stop_scylla_server(verify_down=False, ignore_status=True)
        refresh_repo_cache = True
        if self.distro.is_rhel_like:
            self.remoter.sudo("yum remove -y scylla\\*")
        elif self.distro.is_sles:
            self.remoter.sudo("zypper remove -y scylla\\*", ignore_status=True)
        else:
            # The apt refresh goes to every mirror, and a slow one costs minutes: on a fresh node,
            # which has no Scylla source to drop yet, the lists node_setup() refreshed stay valid.
            refresh_repo_cache = self.remoter.run(f"test -e {APT_SCYLLA_SOURCE}", ignore_status=True).ok
            self.remoter.sudo(f"rm -f {APT_SCYLLA_SOURCE}")
            self.remoter.sudo("apt-get remove -y scylla\\*", ignore_status=True)
        if refresh_repo_cache:
            self.update_repo_cache()
        self.clean_scylla_data()

    def update_repo_cache(self):
        """Clean the package manager cache and refresh the repo metadata."""
        try:
            if self.distro.is_rhel_like:
                # The yum makecache command was removed from here since not needed and recommended.
                # In the past it also caused ERROR 404 of yum, reference https://wiki.centos.org/yum-errors
                # This fixes https://github.com/scylladb/scylla-cluster-tests/issues/4977
                self.remoter.sudo(rpm_cmd("yum", "clean all"), retry=3)
                self.remoter.sudo("rm -rf /var/cache/yum/")
            elif self.distro.is_sles:
                self.remoter.sudo("zypper clean all", retry=3)
                self.remoter.sudo("rm -rf /var/cache/zypp/")
                self.remoter.sudo("zypper refresh", retry=3)
            else:
                # NOTE: it is `apt-get clean`, not `apt-get clean all`: unlike yum, apt-get clean
                #       takes no arguments
                self.remoter.sudo(apt_cmd("clean", dpkg_options=False, lock_wait=True), retry=3)
                self.remoter.sudo("rm -rf /var/cache/apt/")
                self.remoter.sudo(apt_cmd("update", lock_wait=True), retry=3)
        except Exception as ex:
            raise NodeSetupFailed(node=self, error_msg=f"Failed to update repo cache: {ex}") from ex

    def update_apt_source_lists(self, sources_list: str) -> None:
        """Refresh the apt lists of the sources in one file, and keep the lists of all the others.

        Args:
            sources_list: Absolute path of a one-line-style sources file, e.g. /etc/apt/sources.list.d/scylla.list.
        """
        options = {
            "Dir::Etc::sourcelist": sources_list,
            # "-" is not a directory, so apt reads no other sources files
            "Dir::Etc::sourceparts": "-",
            # without it apt deletes the lists of the sources it was not told about
            "APT::Get::List-Cleanup": "0",
        }
        try:
            self.remoter.sudo(apt_cmd("update", options=options, dpkg_options=False, lock_wait=True), retry=3)
        except Exception as ex:
            raise NodeSetupFailed(node=self, error_msg=f"Failed to update the lists of {sources_list}: {ex}") from ex

    def upgrade_system(self):
        if self.distro.is_rhel_like:
            # update system to latest
            result = self.remoter.run("ls /etc/yum.repos.d/epel.repo", ignore_status=True)
            if result.exit_status == 0:
                self.remoter.run("sudo yum update -y --skip-broken --disablerepo=epel", retry=3)
            else:
                self.remoter.run("sudo yum update -y --skip-broken", retry=3)
        elif self.distro.is_sles:
            self.remoter.sudo("zypper update -y -l")
        else:
            self.remoter.run(
                "sudo DEBIAN_FRONTEND=noninteractive apt-get "
                '-o Dpkg::Options::="--force-confold" '
                '-o Dpkg::Options::="--force-confdef" '
                "upgrade -y ",
                retry=3,
            )
        # update repo cache after upgrade
        self.update_repo_cache()

    def install_scylla(self, scylla_repo, scylla_version=None, scylla_source_only: bool = False):
        """
        Download and install scylla on node
        :param scylla_repo: scylla repo file URL
        :param scylla_version: optional param to specify version
        :param scylla_source_only: refresh the lists of the Scylla source only, see download_scylla_repo()
        """
        self.log.info("Installing Scylla...")

        self.download_scylla_repo(scylla_repo, scylla_source_only=scylla_source_only)
        if self.distro.is_rhel_like:
            # `screen' package is missed in CentOS/RHEL 8. Should be installed from EPEL repository.
            if (
                self.distro.is_centos9
                or self.distro.is_rhel8
                or self.distro.is_oel8
                or self.distro.is_rocky8
                or self.distro.is_rocky9
            ):
                self.install_epel()
            self.remoter.run("sudo yum remove -y abrt")  # https://docs.scylladb.com/operating-scylla/admin/#core-dumps
            version = f"-{scylla_version}*" if scylla_version else ""
            self.remoter.run(f"sudo {rpm_cmd('yum', f'install -y {self.scylla_pkg()}{version}')}", retry=3, timeout=600)
            # scylla-node-exporter is now independently versioned and may not be pulled
            # as a dependency of the scylla meta-package, so install it explicitly.
            self.remoter.run(f"sudo {rpm_cmd('yum', 'install -y scylla-node-exporter')}", ignore_status=True)
        elif self.distro.is_sles15:
            self.remoter.sudo("SUSEConnect --product sle-module-legacy/15.3/x86_64")
            self.remoter.sudo("SUSEConnect --product sle-module-python2/15.3/x86_64")
            version = f"-{scylla_version}" if scylla_version else ""
            self.remoter.sudo(f"zypper install -y {self.scylla_pkg()}{version}")
            self.remoter.sudo("zypper install -y scylla-node-exporter", ignore_status=True)
        else:
            if self.distro.is_debian11 or self.distro.is_debian12:
                self.install_package(package_name="software-properties-common")
            if self.distro.is_debian11:
                self.install_package(package_name="apt-transport-https gnupg1-curl dirmngr openjdk-11-jre")
            elif self.distro.is_debian12:
                self.install_package(package_name="apt-transport-https gnupg1-curl dirmngr openjdk-17-jre")
            self.install_package(self.scylla_pkg(), package_version=scylla_version)
            self.install_package(package_name="scylla-node-exporter", ignore_status=True)

    def offline_install_scylla(self, unified_package, nonroot):
        """Offline install scylla by unified package."""
        # Validate architecture match between unified package and node
        node_arch = self.remoter.run("uname -m", verbose=False).stdout.strip()
        pkg_url_lower = unified_package.lower()
        for pkg_arch in ("aarch64", "x86_64"):
            if pkg_arch in pkg_url_lower and node_arch != pkg_arch:
                raise NodeSetupFailed(
                    node=self,
                    error_msg=(
                        f"Architecture mismatch: unified package is for {pkg_arch} but node architecture is {node_arch}. "
                        f"Package URL: {unified_package}"
                    ),
                )

        # Download unified package
        self.remoter.run(
            curl_with_retry(
                unified_package,
                follow_redirects=True,
                fail_early=True,
                output="./unified_package.tar.gz",
                retry_max_time=100,
            ),
            retry=3,
        )

        if not nonroot:
            self.install_package(package_name="xfsprogs mdadm")
        if self.distro.is_rhel_like:
            self.install_package(package_name="tar")

        package_version_cmds_v2 = dedent("""
            tar -xzO --wildcards -f ./unified_package.tar.gz .relocatable_package_version
        """)
        package_version_cmds_v3 = dedent("""
            tar -xzO --wildcards -f ./unified_package.tar.gz scylla-*/.relocatable_package_version
        """)
        result = self.remoter.run('bash -cxe "%s"' % package_version_cmds_v3, ignore_status=True)
        if not result.ok:
            LOGGER.info("v3 version of .relocatable_package_version does not detected, retry with v2 version")
            result = self.remoter.run('bash -cxe "%s"' % package_version_cmds_v2)
        package_version = packaging.version.parse(result.stdout.strip())

        if nonroot:
            # Make sure env variable (XDG_RUNTIME_DIR) is set, which is necessary for systemd user
            if not "XDG_RUNTIME_DIR=" in self.remoter.run("env").stdout:
                # Reload the env variables by ssh reconnect
                self.remoter.run("env", verbose=True, change_context=True)
                assert "XDG_RUNTIME_DIR" in self.remoter.run("env", verbose=True).stdout

            self.remoter.run("mkdir -p $HOME/.config/systemd/user", verbose=True)

            if package_version < packaging.version.parse("3"):
                install_cmds = dedent("""
                    tar xvfz ./unified_package.tar.gz
                    ./install.sh --nonroot
                    sudo rm -f /tmp/scylla.yaml
                """)
            else:
                install_cmds = dedent("""
                    tar xvfz ./unified_package.tar.gz
                    echo 'export PATH="$HOME/scylladb/share/cassandra/bin:$HOME/scylladb/bin:$PATH"' >> ~/.bashrc
                    echo 'export PATH="$HOME/scylladb/share/cassandra/bin:$HOME/scylladb/bin:$PATH"' >> ~/.bash_profile
                    cd ./scylla-*
                    ./install.sh --nonroot
                    cd -
                    sudo rm -f /tmp/scylla.yaml
                """)
            # Known issue: https://github.com/scylladb/scylla/issues/7071
            self.remoter.run('bash -cxe "%s"' % install_cmds)
        else:
            if package_version < packaging.version.parse("3"):
                install_cmds = dedent("""
                    tar xvfz ./unified_package.tar.gz
                    ./install.sh
                    rm -f /tmp/scylla.yaml
                """)
            else:
                install_cmds = dedent("""
                    tar xvfz ./unified_package.tar.gz
                    cd ./scylla-*
                    ./install.sh
                    cd -
                    rm -f /tmp/scylla.yaml
                """)
            self.remoter.run('sudo bash -cxe "%s"' % install_cmds)

    def web_install_scylla(self, scylla_version: Optional[str] = None) -> None:
        """
        Install scylla by Scylla Web Installer Script. Try to use install the latest
        unstable build for the test branch, generally it should install same version
        as the unstable scylla_repo.

        https://github.com/scylladb/scylla-web-install
        """
        version = assume_version(self.parent_cluster.params, scylla_version)
        self.remoter.run(
            f"{curl_with_retry('https://get.scylladb.com/server', silent=True, fail_early=True)} "
            f"| sudo bash -s -- --scylla-version {version}",
            retry=3,
        )

    def is_scylla_installed(self, raise_if_not_installed=False):
        if self.get_scylla_binary_version():
            return True
        elif raise_if_not_installed:
            raise Exception(f"There is no pre-installed ScyllaDB on {self}")
        return False

    def get_scylla_binary_version(self) -> Optional[str]:
        result = self.remoter.run(f"{self.add_install_prefix('/usr/bin/scylla')} --version", ignore_status=True)
        if result.ok:
            return result.stdout.strip()
        self.log.debug(
            "Unable to get ScyllaDB version using `%s':\n%s\n%s", result.command, result.stdout, result.stderr
        )
        return None

    def get_scylla_package_version(self) -> Optional[str]:
        if self.distro.is_rhel_like:
            cmd = f"rpm --query --queryformat '%{{VERSION}}' {self.scylla_pkg()}"
        else:
            cmd = f"dpkg-query --show --showformat '${{Version}}' {self.scylla_pkg()}"
        result = self.remoter.run(cmd, ignore_status=True)
        if result.ok:
            return result.stdout.strip()
        self.log.debug(
            "Unable to get ScyllaDB version using `%s':\n%s\n%s", result.command, result.stdout, result.stderr
        )
        return None

    @optional_cached_property
    def scylla_version_detailed(self) -> Optional[str]:
        scylla_version = self.get_scylla_binary_version()
        if scylla_version is None:
            if scylla_version := self.get_scylla_package_version():
                return scylla_version.replace("~", ".")
            self.log.warning("All attempts to get ScyllaDB version failed. Looks like there is no ScyllaDB installed.")
            raise NoValue
        if build_id := self.get_scylla_build_id():
            scylla_version += f" with build-id {build_id}"
            self.log.info("Found ScyllaDB version with details: %s", scylla_version)
        self.log.debug(f"self.scylla_version_detailed={scylla_version}")
        return scylla_version

    @optional_cached_property
    def scylla_build_mode(self) -> Optional[str]:
        result = self.remoter.run(f"{self.add_install_prefix('/usr/bin/scylla')} --build-mode", ignore_status=True)
        if result.ok:
            return result.stdout.strip()
        self.log.debug(
            "Unable to get ScyllaDB build-mode using `%s':\n%s\n%s", result.command, result.stdout, result.stderr
        )
        return None

    @optional_cached_property
    def scylla_version(self) -> Optional[str]:
        if scylla_version := self.scylla_version_detailed:
            if match := SCYLLA_VERSION_RE.match(scylla_version):
                scylla_version = match.group()
                self.log.info("Found ScyllaDB version: %s", scylla_version)
                return scylla_version
            self.log.debug("Unable to parse ScyllaDB version string: `%s'", scylla_version)
        raise NoValue

    def forget_scylla_version(self) -> None:
        self.__dict__.pop("scylla_version_detailed", None)
        self.__dict__.pop("scylla_version", None)
        self.__dict__.pop("is_enterprise", None)

    @log_run_info("Detecting disks")
    def detect_disks(self, nvme=True):
        """
        Detect local disks
        :param nvme: NVMe(True) or SCSI(False) disk
        :return: list of disk names
        """
        patt = (r"nvme*n*", r"nvme\d+n\d+") if nvme else (r"sd[b-z]", r"sd\w+")
        result = self.remoter.run(f"ls /dev/{patt[0]}", ignore_status=True)
        disks = re.findall(rf"/dev/{patt[1]}", result.stdout)
        # filter out the used disk, the free disk doesn't have partition.
        disks = [i for i in disks if disks.count(i) == 1]
        assert disks, "Failed to find disks!"
        self.log.debug("Found disks: %s", disks)
        return disks

    @property
    def kernel_version(self):
        if not self._kernel_version:
            res = self.remoter.run("uname -r", ignore_status=True)
            if res.exit_status:
                self._kernel_version = "unknown"
            else:
                self._kernel_version = res.stdout.strip()
            self.log.info(f"Found kernel version: {self._kernel_version}")
        return self._kernel_version

    def increase_jmx_heap_memory(self, jmx_memory):
        if self.is_service_exists(service_name="scylla-jmx"):
            jmx_file = "/opt/scylladb/jmx/scylla-jmx"
            self.log.info("changing scylla-jmx heap memory to avoid 5k crashing jmx")
            self.remoter.run(f"sudo sed -i 's/Xmx256m/Xmx{jmx_memory}m/' {jmx_file}")
            self.log.info("changed scylla-jmx heap memory")
            self.remoter.run(f"sudo grep Xmx {jmx_file}")
            self.log.info("result after changing scylla-jmx heap above")

    def check_dns_ready(self, timeout=60, interval=5, dns_host="scylladb.com"):
        """Check that DNS resolution is working on the node.

        Uses wait.wait_for() for consistent retry behavior with the rest of SCT.

        Args:
            timeout: Maximum time in seconds to wait for DNS readiness.
            interval: Time in seconds between retries.
            dns_host: Hostname to resolve for the check.

        Returns:
            True if DNS resolution succeeds within the timeout, False otherwise.
        """
        try:
            wait.wait_for(
                lambda: _dns_resolves(self, dns_host),
                step=interval,
                text=f"DNS readiness on {self.name}",
                timeout=timeout,
            )
            return True
        except WaitForTimeoutError:
            self.log.error("DNS readiness check failed after %d seconds", timeout)
            self._capture_dns_diagnostics()
            return False

    def _capture_dns_diagnostics(self):
        """Capture DNS/network diagnostic information for debugging."""
        remoter = self.remoter
        assert remoter is not None
        resolv_conf_result = remoter.run("cat /etc/resolv.conf", ignore_status=True, verbose=False)
        self.log.info("DNS diagnostics [%s]:\n%s", "cat /etc/resolv.conf", resolv_conf_result.stdout)

        resolver_status_result = remoter.run(
            "resolvectl status 2>/dev/null || systemd-resolve --status 2>/dev/null || true",
            ignore_status=True,
            verbose=False,
        )
        self.log.info(
            "DNS diagnostics [%s]:\n%s",
            "resolvectl status 2>/dev/null || systemd-resolve --status 2>/dev/null || true",
            resolver_status_result.stdout,
        )

        network_status_result = remoter.run("nmcli device show 2>/dev/null || true", ignore_status=True, verbose=False)
        self.log.info(
            "DNS diagnostics [%s]:\n%s", "nmcli device show 2>/dev/null || true", network_status_result.stdout
        )

    def _refresh_package_cache_after_dns_error(self):
        remoter = self.remoter
        assert remoter is not None
        if self.distro.is_rhel_like:
            remoter.run("sudo yum makecache", ignore_status=True)
            return
        remoter.run(f"sudo {apt_cmd('update')}", ignore_status=True)

    @retrying(n=3, sleep_time=10, allowed_exceptions=(_ScyllaSetupDnsRetryError,))
    def _run_scylla_setup_with_dns_retry(self, setup_cmd):
        """Run scylla_setup command, retrying on DNS/network errors after refreshing package cache.

        Uses @retrying pattern but with DNS-specific error filtering: only DNS/network
        errors trigger a retry, all other failures are raised immediately.

        Args:
            setup_cmd: The full scylla_setup command to execute.

        Raises:
            Failure, UnexpectedExit, Libssh2_UnexpectedExit: If the command fails
                with a non-DNS error or after exhausting retries.
        """
        remoter = self.remoter
        assert remoter is not None
        try:
            remoter.run(setup_cmd)
        except (Failure, UnexpectedExit, Libssh2_UnexpectedExit) as exc:
            error_output = _get_command_error_output(exc)
            if _is_dns_network_error(error_output):
                self.log.warning(
                    "scylla_setup failed with DNS/network error, retrying after refreshing package cache",
                )
                self._capture_dns_diagnostics()
                self._refresh_package_cache_after_dns_error()
                raise _ScyllaSetupDnsRetryError(exc) from exc
            raise _ScyllaSetupNonRetryableError(exc) from exc

    def _append_minicloud_no_io_setup(self, args: str) -> str:
        """Add --no-io-setup on minicloud: iotune on an emulated disk measures the host page cache."""
        if not is_minicloud_active(self.parent_cluster.params):
            return args

        if any(token.split("=", 1)[0] in ("--io-setup", "--no-io-setup") for token in args.split()):
            return args

        self.log.info("minicloud: scylla_setup without iotune (--no-io-setup)")
        return f"{args} --no-io-setup".strip()

    @log_run_info
    def scylla_setup(self, disks, devname: str):
        """
        TestConfig scylla
        :param disks: list of disk names, empty to leave /var/lib/scylla on the root filesystem (--no-raid-setup)
        """
        extra_setup_args = self._append_minicloud_no_io_setup(
            self.parent_cluster.params.get("append_scylla_setup_args") or ""
        )
        remoter = self.remoter
        assert remoter is not None
        result = remoter.run("sudo /usr/lib/scylla/scylla_setup --help")
        if "--swap-directory" in result.stdout:
            # swap setup is supported
            extra_setup_args += " --swap-directory / "
        if self.parent_cluster.params.get("unified_package"):
            extra_setup_args += " --no-verify-package "
        # scylla_setup_no_raid: without disks, /var/lib/scylla stays a directory on the root filesystem
        disk_args = f"--disks {','.join(disks)} --setup-nic-and-disks" if disks else "--no-raid-setup"
        setup_cmd = f"sudo /usr/lib/scylla/scylla_setup --nic {devname} {disk_args} {extra_setup_args}"
        try:
            self._run_scylla_setup_with_dns_retry(setup_cmd)
        except (_ScyllaSetupDnsRetryError, _ScyllaSetupNonRetryableError) as exc:
            raise exc.original_exception from exc

        if disks:
            result = remoter.run("cat /proc/mounts")
            assert " /var/lib/scylla " in result.stdout, "RAID setup failed, scylla directory isn't mounted correctly"
        remoter.run("sudo sync")
        self.log.info("io.conf right after setup")
        remoter.run("sudo cat /etc/scylla.d/io.conf")

        remoter.run("sudo systemctl enable scylla-server.service")
        if self.is_service_exists(service_name="scylla-jmx"):
            remoter.run("sudo systemctl enable scylla-jmx.service")

    def upgrade_mgmt(self, scylla_mgmt_address, start_manager_after_upgrade=True):
        self.log.debug("Upgrade scylla-manager via repo: %s", scylla_mgmt_address)
        self.download_scylla_manager_repo(scylla_mgmt_address)
        if self.distro.is_rhel_like:
            self.remoter.sudo("yum update scylla-manager-server scylla-manager-client -y")
        elif self.distro.is_sles:
            self.remoter.sudo("zypper update scylla-manager-server scylla-manager-client -y")
        else:
            self.remoter.sudo(apt_cmd("update"), ignore_status=True)
            self.remoter.sudo(apt_cmd("install -y scylla-manager-server scylla-manager-client"))
        time.sleep(3)
        if start_manager_after_upgrade:
            if self.is_docker():
                self.remoter.sudo("supervisorctl start scylla-manager")
            else:
                self.remoter.sudo("systemctl restart scylla-manager.service")
            time.sleep(5)

    def install_mgmt(self, package_url: Optional[str] = None) -> None:
        self.log.debug("Install scylla-manager")

        if self.is_docker():
            self.remoter.sudo(
                "yum remove -y scylla scylla-jmx scylla-tools scylla-tools-core scylla-server scylla-conf"
            )

        if self.distro.is_rhel_like:
            self.install_epel()
            self.install_package("python3-PyYAML")
        elif self.distro.is_sles:
            self.remoter.sudo("zypper install python36-PyYAML -y", retry=3)
        elif not self.distro.is_debian_like:
            raise ValueError(f"Unsupported Linux distribution: {self.distro}")

        package_names = ["scylla-manager-server", "scylla-manager-client"]
        package_version = None

        if package_url:
            package_names = [f"{package_url}scylla-manager-server*", f"{package_url}scylla-manager-client*"]
        elif self.parent_cluster.params.get("scylla_mgmt_address"):
            self.download_scylla_manager_repo(self.parent_cluster.params.get("scylla_mgmt_address"))
        else:
            manager_version = self.parent_cluster.params.get("manager_version")
            manager_repo_url = get_manager_repo(manager_version, self.distro)
            self.download_scylla_manager_repo(manager_repo_url)
            # If patch version, this specific patch version should be installed. Otherwise, the latest is installed.
            if len(manager_version.split(".")) == 3:
                package_version = manager_version

        for package_name in package_names:
            self.install_package(package_name, package_version)

        if self.is_docker():
            try:
                self.remoter.run("echo no | sudo scyllamgr_setup")
            except Exception as ex:  # noqa: BLE001
                self.log.warning(ex)
        else:
            self.remoter.run("echo yes | sudo scyllamgr_setup")

        # Copy the private SSH key and generate the public key.
        self.remoter.send_files(src=self.ssh_login_info["key_file"], dst="/tmp/scylla-test")
        self.remoter.sudo(
            shell_script_cmd("""\
            chmod 0400 /tmp/scylla-test
            chown scylla-manager:scylla-manager /tmp/scylla-test
            ssh-keygen -y -f /tmp/scylla-test > /tmp/scylla-test-pub
        """)
        )

        tls_cert_file = tls_key_file = None
        if self.remoter.sudo("scyllamgr_ssl_cert_gen", ignore_status=True).ok:
            tls_cert_file = SCYLLA_MANAGER_TLS_CERT_FILE
            tls_key_file = SCYLLA_MANAGER_TLS_KEY_FILE

        with self.remote_manager_yaml() as manager_yaml:
            manager_yaml["tls_cert_file"] = tls_cert_file
            manager_yaml["tls_key_file"] = tls_key_file
            manager_yaml["prometheus"] = f":{self.parent_cluster.params.get('manager_prometheus_port')}"

            # `config_cache` parameter was introduced in version 3.2.7-0.20240509, skip this for older versions.
            version = self.remoter.run(
                "sctool version | grep 'Client version:' | awk -F': ' '{print $2}'"
            ).stdout.strip()
            # example of version returned - 3.2.3~0.20231019.5b0db89a
            if ComparableScyllaVersion(version) >= "3.2.7-0.20240509":
                manager_yaml["config_cache"] = {"update_frequency": "1m"}

        if self.is_docker():
            self.remoter.sudo("supervisorctl restart scylla-manager")
            res = self.remoter.sudo("supervisorctl status scylla-manager")
        else:
            self.remoter.sudo("systemctl restart scylla-manager.service")
            res = self.remoter.sudo("systemctl status scylla-manager.service")

        if not res or "Active: failed" in res.stdout:
            raise ScyllaManagerError(f"Scylla-Manager is not properly installed or not running: {res}")

        self.start_scylla_manager_log_capture()

    def retrieve_scylla_manager_log(self):
        mgmt_log_name = os.path.join(self.logdir, "scylla_manager.log")
        cmd = "sudo journalctl -u scylla-manager -f"
        self.remoter.run(cmd, ignore_status=True, verbose=True, log_file=mgmt_log_name)

    def scylla_manager_log_thread(self):
        while not self.termination_event.is_set():
            self.retrieve_scylla_manager_log()

    def start_scylla_manager_log_capture(self):
        self._scylla_manager_journal_thread = threading.Thread(
            target=self.scylla_manager_log_thread, name="ScyllaManagerJournalThread", daemon=True
        )
        self._scylla_manager_journal_thread.start()

    def stop_scylla_manager_log_capture(self, timeout=10):
        from sdcm.remote.agent_cmd_runner import AgentCmdRunner  # noqa: PLC0415

        if isinstance(self.remoter, AgentCmdRunner):
            self.remoter.cancel_streaming_command("sudo journalctl -u scylla-manager -f")
        else:
            self.remoter.run('sudo pkill -f "sudo journalctl -u scylla-manager -f"', ignore_status=True, verbose=True)

        self._scylla_manager_journal_thread.join(timeout)
        self._scylla_manager_journal_thread = None

    def wrap_cmd_with_permission(self, cmd):
        """Generate commandline prefix according to the privilege"""
        if self.is_nonroot_install:
            return f"{cmd} --user"
        else:
            return f"sudo {cmd}"

    @property
    def systemctl(self):
        return self.wrap_cmd_with_permission("systemctl")

    @property
    def journalctl(self):
        return self.wrap_cmd_with_permission("journalctl")

    def add_install_prefix(self, abs_path) -> Path:
        """
        Nonroot install included all files inside a install root directory,
        it's different with root install.
        """
        assert os.path.isabs(abs_path), f"abs_path ({abs_path}) should be an absolute path"
        if not self.is_nonroot_install:
            return abs_path
        checklist = {
            SCYLLA_YAML_PATH: self.offline_install_dir / SCYLLA_YAML_PATH[1:],
            SCYLLA_PROPERTIES_PATH: self.offline_install_dir / SCYLLA_PROPERTIES_PATH[1:],
            "/etc/scylla.d/io.conf": self.offline_install_dir / "etc/scylla.d/io.conf",
            "/usr/bin/scylla": self.offline_install_dir / "bin/scylla",
            "/usr/bin/nodetool": self.offline_install_dir / "bin/nodetool",
            "/usr/bin/cqlsh": self.offline_install_dir / "share/cassandra/bin/cqlsh",
            "/usr/bin/cassandra-stress": self.offline_install_dir / "share/cassandra/bin/cassandra-stress",
            "/opt/scylladb/scripts/perftune.py": self.offline_install_dir / "scripts/perftune.py",
            "/etc/scylla.d/perftune.yaml": self.offline_install_dir / "etc/scylla.d/perftune.yaml",
        }
        return checklist.get(abs_path, self.offline_install_dir / abs_path)

    def _service_cmd(self, service_name: str, cmd: str, timeout: int = 500, ignore_status=False):
        cmd = f"{self.systemctl} {cmd} {service_name}.service"
        return self.remoter.run(cmd, timeout=timeout, ignore_status=ignore_status)

    def get_service_status(self, service_name: str, timeout: int = 500, ignore_status=False):
        return self._service_cmd(service_name=service_name, cmd="status", timeout=timeout, ignore_status=ignore_status)

    def is_service_exists(self, service_name: str, timeout: int = 500) -> bool:
        return (
            self.remoter.run(
                f"{self.systemctl} list-unit-files | grep {service_name}.service", timeout=timeout, ignore_status=True
            ).return_code
            == 0
        )

    def start_service(self, service_name: str, timeout: int = 500, ignore_status=False):
        with DbNodeLogger([self], f"start {service_name}", target_node=self):
            self._service_cmd(service_name=service_name, cmd="start", timeout=timeout, ignore_status=ignore_status)

    def stop_service(self, service_name: str, timeout=500, ignore_status=False):
        with DbNodeLogger([self], f"stop {service_name}", target_node=self):
            self._service_cmd(service_name=service_name, cmd="stop", timeout=timeout, ignore_status=ignore_status)

    def restart_service(self, service_name: str, timeout=500, ignore_status=False):
        with DbNodeLogger([self], f"restart {service_name}", target_node=self):
            self._service_cmd(service_name=service_name, cmd="restart", timeout=timeout, ignore_status=ignore_status)

    @property
    def verify_up_timeout(self):
        return 300

    def start_scylla_server(self, verify_up=True, verify_down=False, timeout=500, verify_up_timeout=None):
        verify_up_timeout = verify_up_timeout or self.verify_up_timeout
        if verify_down:
            self.wait_db_down(timeout=timeout)
        self.start_service(service_name="scylla-server", timeout=timeout * 4)
        if verify_up:
            self.wait_db_up(timeout=verify_up_timeout)

    def start_scylla_jmx(self, verify_up=True, verify_down=False, timeout=300, verify_up_timeout=300):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return
        if verify_down:
            self.wait_jmx_down(timeout=timeout)
        self.start_service(service_name="scylla-jmx", timeout=timeout)
        if verify_up:
            self.wait_jmx_up(timeout=verify_up_timeout)

    @log_run_info
    def start_scylla(self, verify_up=True, verify_down=False, timeout=500):
        self.start_scylla_server(verify_up=verify_up, verify_down=verify_down, timeout=timeout)
        if verify_up:
            self.wait_jmx_up(timeout=timeout)

    @retrying(
        n=3, sleep_time=5, allowed_exceptions=NETWORK_EXCEPTIONS, message="Failed to stop scylla.server, retrying..."
    )
    def stop_scylla_server(self, verify_up=False, verify_down=True, timeout=300, ignore_status=False):
        if verify_up:
            self.wait_db_up(timeout=timeout)
        try:
            self.stop_service(service_name="scylla-server", timeout=timeout, ignore_status=ignore_status)
        except Exception as details:  # noqa: BLE001
            if isinstance(details, RetryableNetworkException):
                details = details.original
            if details.__class__.__name__.endswith("CommandTimedOut"):
                LOGGER.error(
                    "timeout during stopping scylla-server, collect diagnostic data and wait for systemd to kill it"
                )
                collect_diagnostic_data(self)
                wait.wait_for(
                    func=lambda: (
                        self._service_cmd(
                            service_name="scylla-server", cmd="is-active", timeout=timeout, ignore_status=True
                        ).stdout.strip()
                        == "inactive"
                    ),
                    step=60,
                    text="still waiting for scylla-server to stop",
                    timeout=900,
                    throw_exc=True,
                )

            else:
                raise
        if verify_down:
            self.wait_db_down(timeout=timeout)

    def stop_scylla_jmx(self, verify_up=False, verify_down=True, timeout=300):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return
        if verify_up:
            self.wait_jmx_up(timeout=timeout)
        self.stop_service(service_name="scylla-jmx", timeout=timeout)
        if verify_down:
            self.wait_jmx_down(timeout=timeout)

    @log_run_info
    def stop_scylla(self, verify_up=False, verify_down=True, timeout=300):
        self.stop_scylla_server(verify_up=verify_up, verify_down=verify_down, timeout=timeout)
        if verify_down:
            self.wait_jmx_down(timeout=timeout)

    def restart_scylla_server(self, verify_up_before=False, verify_up_after=True, timeout=1800, verify_up_timeout=None):
        verify_up_timeout = verify_up_timeout or self.verify_up_timeout
        if verify_up_before:
            self.wait_db_up(timeout=verify_up_timeout)
        with adaptive_timeout(
            operation=Operations.RESTART_SCYLLA, node=self, timeout=timeout, stats_storage=AdaptiveTimeoutStore()
        ):
            self.restart_service(service_name="scylla-server", timeout=timeout * 2)
        if verify_up_after:
            self.wait_db_up(timeout=verify_up_timeout)

    def restart_scylla_jmx(self, verify_up_before=False, verify_up_after=True, timeout=300):
        if not self.is_service_exists(service_name="scylla-jmx"):
            return
        if verify_up_before:
            self.wait_jmx_up(timeout=timeout)
        self.restart_service(service_name="scylla-jmx", timeout=timeout)
        if verify_up_after:
            self.wait_jmx_up(timeout=timeout)

    @log_run_info
    def restart_scylla(self, verify_up_before=False, verify_up_after=True, timeout=1800):
        self.restart_scylla_server(verify_up_before=verify_up_before, verify_up_after=verify_up_after, timeout=timeout)
        if verify_up_after:
            self.wait_jmx_up(timeout=timeout)

    def prepare_files_for_archive(self, fileslist):
        """Prepare files for creating archives on node

        Create directories structure and copy files
        from absolute path of files in fileslist
        in node /tmp/node_name and return path to created
        structure
        Ex.:
            filelists = ['/proc/cpuinfo', /var/log/system.log]

            result directory:
            /tmp/<node_name>/proc/cpuinfo
                            /var/log/system.log

        Arguments:
            fileslist {list} -- list of file with fullpaths on node

        Returns:
            [type] -- path to created directory structure
        """
        root_dir = "/tmp/%s" % self.name
        self.remoter.run("mkdir -p %s" % root_dir, ignore_status=True)
        for f in fileslist:
            if self.file_exists(f):
                old_full_path = os.path.dirname(f)[1:]
                new_full_path = os.path.join(root_dir, old_full_path)
                self.remoter.run("mkdir -p %s" % new_full_path, ignore_status=True)
                self.remoter.run("cp -r %s %s" % (f, new_full_path), ignore_status=True)
        return root_dir

    def generate_coredump_file(self, restart_scylla=True, node_name: str = None, message: str = None):
        message = message or "Generating a Scylla core dump by SIGQUIT..\n"
        if node_name:
            message += f"Node: {node_name}"
        InfoEvent(severity=Severity.ERROR, message=message)
        self.remoter.sudo("pkill -f --signal 3 /usr/bin/scylla")
        self.wait_db_down(timeout=600)
        if restart_scylla:
            self.log.debug("Restart scylla server")
            self.stop_scylla(timeout=600)
            self.start_scylla(timeout=600)

    def get_console_output(self):
        # TODO add to each type of node
        # comment raising exception. replace with log warning
        # raise NotImplementedError('Derived classes must implement get_console_output')
        self.log.warning("Method get_console_output is not implemented for %s" % self.__class__.__name__)
        return ""

    def get_console_screenshot(self):
        # TODO add to each type of node
        # comment raising exception. replace with log warning
        # raise NotImplementedError('Derived classes must implement get_console_output')
        self.log.warning("Method get_console_screenshot is not implemented for %s" % self.__class__.__name__)
        return b""

    # Default value of murmur3_partitioner_ignore_msb_bits parameter is 12
    def restart_node_with_resharding(self, murmur3_partitioner_ignore_msb_bits: int = 12) -> None:
        """Resharding is started during Scylla startup and Scylla initialization has to wait until resharding done"""
        self.stop_scylla()
        # Change murmur3_partitioner_ignore_msb_bits parameter to cause resharding.
        with self.remote_scylla_yaml() as scylla_yml:
            scylla_yml.murmur3_partitioner_ignore_msb_bits = murmur3_partitioner_ignore_msb_bits

        resharding_details = f"Resharding: (murmur3_partitioner_ignore_msb_bits={murmur3_partitioner_ignore_msb_bits})"

        with wait_for_log_lines(
            node=self,
            start_line_patterns=[DB_LOG_PATTERN_RESHARDING_START],
            end_line_patterns=[DB_LOG_PATTERN_RESHARDING_FINISH],
            start_timeout=600,
            end_timeout=900,
            error_msg_ctx=resharding_details,
        ):
            start_scylla_timeout = 7200
            self.start_scylla(timeout=start_scylla_timeout)

    def _gen_nodetool_cmd(self, sub_cmd, args, options):
        credentials = self.parent_cluster.get_db_auth()
        if credentials:
            options += "-u {} -pw '{}' ".format(*credentials)
        return f"{self.add_install_prefix('/usr/bin/nodetool')} {options} {sub_cmd} {args}"

    def run_nodetool(
        self,
        sub_cmd: str,
        args: str = "",
        options: str = "",
        timeout: int = None,  # noqa: PLR0913
        ignore_status: bool = False,
        verbose: bool = True,
        coredump_on_timeout: bool = False,
        warning_event_on_exception: Exception = None,
        error_message: str = "",
        publish_event: bool = True,
        retry: int = 1,
        long_running: bool = False,
    ) -> Result:
        """
            Wrapper for nodetool command.
            Command format: nodetool [options] command [args]

        :param sub_cmd: subcommand like status
        :param args: arguments for the subcommand
        :param options: nodetool options:
            -h  --host  Hostname or IP address.
            -p  --port  Port number.
            -pwf    --password-file Password file path.
            -pw --password  Password.
            -u  --username  Username.
        :param timeout: time for command execution
        :param ignore_status: don't throw exception if the command fails
        :param coredump_on_timeout: Send signal SIGQUIT to scylla process
        :param warning_event_on_exception: create WARNING instead of ERROR NodetoolEvent severity if the exception is
                                           in the list
        :param error_message: additional error message to exception message
        :param publish_event: publish event or not
        :param long_running: command would be executed on host, and polled for results
        :return: Remoter result object
        """
        cmd = self._gen_nodetool_cmd(sub_cmd, args, options)

        with NodetoolEvent(
            nodetool_command=sub_cmd, node=self.name, options=options, publish_event=publish_event
        ) as nodetool_event:
            try:
                if long_running:
                    runner = partial(run_long_running_cmd, self.remoter)
                else:
                    runner = self.remoter.run
                with DbNodeLogger([self], f"nodetool {cmd}", target_node=self):
                    result = runner(cmd, timeout=timeout, ignore_status=ignore_status, verbose=verbose, retry=retry)

                self.log.debug("Command '%s' duration -> %s s" % (result.command, result.duration))

                nodetool_event.duration = result.duration
                return result
            except Exception as details:  # noqa: BLE001
                if isinstance(details, RetryableNetworkException):
                    details = details.original
                if coredump_on_timeout and details.__class__.__name__.endswith("CommandTimedOut"):
                    message = f"Generating a Scylla core dump by SIGQUIT due to a nodetool command '{sub_cmd}' timeout"
                    collect_diagnostic_data(self)
                    self.generate_coredump_file(node_name=self.name, message=message)

                nodetool_event.add_error([f"{error_message}{details!s}"])
                nodetool_event.full_traceback = traceback.format_exc()

                if warning_event_on_exception and isinstance(details, warning_event_on_exception):
                    nodetool_event.severity = Severity.WARNING
                else:
                    raise

    def node_health_events(self) -> Iterator[ClusterHealthValidatorEvent]:
        nodes_status = self.get_nodes_status()
        peers_details = self.get_peers_info() or {}
        gossip_info = self.get_gossip_info() or {}
        group0_members = self.raft.get_group0_members()
        tokenring_members = self.get_token_ring_members()

        return itertools.chain(
            check_nodes_status(
                nodes_status=nodes_status,
                current_node=self,
                removed_nodes_list=self.parent_cluster.dead_nodes_ip_address_list,
            ),
            check_node_status_in_gossip_and_nodetool_status(
                gossip_info=gossip_info, nodes_status=nodes_status, current_node=self
            ),
            check_schema_version(
                gossip_info=gossip_info, peers_details=peers_details, nodes_status=nodes_status, current_node=self
            ),
            check_nulls_in_peers(gossip_info=gossip_info, peers_details=peers_details, current_node=self),
            check_group0_tokenring_consistency(
                group0_members=group0_members, tokenring_members=tokenring_members, current_node=self
            ),
        )

    def check_node_health(self, retries: int = CHECK_NODE_HEALTH_RETRIES) -> None:
        # Task 1443: ClusterHealthCheck is bottle neck in scale test and create a lot of noise in 5000 tables test.
        # Disable it
        if not self.parent_cluster.params.get("cluster_health_check"):
            return

        for retry_n in range(1, retries + 1):
            LOGGER.debug("Check the health of the node `%s' [attempt #%d]", self.name, retry_n)
            events = self.node_health_events()
            event = next(events, None)
            if event is None:
                LOGGER.debug("Node `%s' is healthy", self.name)
                break
            if retry_n == retries:  # publish health validation events on the last retry.
                LOGGER.debug("One or more node `%s' health validation has failed", self.name)
                event.publish()
                for event in events:
                    event.publish()
                break

            event.dont_publish()

            delay = exponential_backoff_delay(retry_n, CHECK_NODE_HEALTH_MAX_RETRY_DELAY)
            LOGGER.debug(
                "Wait for %d secs before next try to validate the health of the node `%s'",
                delay,
                self.name,
            )
            time.sleep(delay)

    def get_nodes_status(self, nodes: list[BaseNode] | None = None) -> dict[BaseNode, dict]:
        nodes_status = {}
        try:
            statuses = self.parent_cluster.get_nodetool_status(verification_node=self)
            node_ip_map = self.parent_cluster.get_ip_to_node_map(nodes=nodes)
            partial = nodes is not None
            for dc, dc_status in statuses.items():
                for node_ip, node_properties in dc_status.items():
                    if node := node_ip_map.get(node_ip):
                        nodes_status[node] = {
                            "status": node_properties["state"],
                            "dc": dc,
                            "rack": node_properties["rack"],
                        }
                    elif node_ip and not partial:
                        LOGGER.error("Get nodes statuses. Failed to find a node in cluster by IP: %s", node_ip)

        except Exception as error:  # noqa: BLE001
            ClusterHealthValidatorEvent.NodeStatus(
                severity=Severity.WARNING,
                node=self.name,
                message=f"Unable to get nodetool status from `{self.name}': {error=}",
            ).publish()
        return nodes_status

    @retrying(n=5, sleep_time=5, raise_on_exceeded=False)
    def get_peers_info(self):
        columns = (
            "peer",
            "data_center",
            "host_id",
            "rack",
            "release_version",
            "rpc_address",
            "schema_version",
            "supported_features",
        )
        peers_details = {}
        with self.parent_cluster.cql_connection_patient_exclusive(self) as session:
            result = session.execute(f"select {', '.join(columns)} from system.peers")
            cql_results = result.all()
        err = ""
        node_ip_map = self.parent_cluster.get_ip_to_node_map()
        for row in cql_results:
            peer = row.peer
            try:
                peer = to_inet_ntop_format(row.peer)
            except ValueError as exc:
                current_err = f"Peer '{peer}' is not an IP address, err: {exc}\n"
                LOGGER.warning(current_err)
                err += current_err
                continue

            if node := node_ip_map.get(peer):
                peers_details[node] = row._asdict()
            else:
                current_err = f"'get_peers_info' failed to find a node by IP: {peer}\n"
                LOGGER.error(current_err)
                err += current_err

        if not (peers_details or err):
            LOGGER.error(
                "No data, no errors. Check the output from the cql command for the correctness:\n%s", cql_results
            )
        return peers_details

    @retrying(n=10, sleep_time=5, raise_on_exceeded=False)
    def get_gossip_info(self) -> dict[BaseNode, dict]:
        gossip_info = self.run_nodetool(
            "gossipinfo", verbose=False, warning_event_on_exception=(Exception,), publish_event=False
        )
        LOGGER.debug("get_gossip_info: %s", gossip_info)
        gossip_node_schemas = {}
        schema = ip = status = dc = ""
        node_ip_map = self.parent_cluster.get_ip_to_node_map()
        for line in gossip_info.stdout.split():
            if line.startswith("SCHEMA:"):
                schema = line.replace("SCHEMA:", "")
            elif line.startswith("RPC_ADDRESS:"):
                ip = to_inet_ntop_format(line.replace("RPC_ADDRESS:", ""))
            elif line.startswith("STATUS:"):
                status = line.replace("STATUS:", "").split(",")[0]
            elif line.startswith("DC:"):
                dc = line.replace("DC:", "").split(",")[0]

            if schema and ip and status and dc:
                if node := node_ip_map.get(ip):
                    gossip_node_schemas[node] = {"schema": schema, "status": status, "dc": dc}
                elif status in self.GOSSIP_STATUSES_FILTER_OUT:
                    LOGGER.debug(
                        "Get gossip info. Node with IP %s is not found in the cluster. Node status is: %s", ip, status
                    )
                else:
                    LOGGER.error(
                        "Get gossip info. Failed to find a node with status %s in the cluster by IP: %s", status, ip
                    )

                schema = ip = status = dc = ""

        return gossip_node_schemas

    def print_node_running_nemesis(self, node_ip):
        node = self.parent_cluster.get_node_by_ip(node_ip)
        if not node:
            return ""

        return f" ({node.running_nemesis} nemesis target node)" if node.running_nemesis else " (not target node)"

    @property
    def is_replacement_by_host_id_supported(self):
        return ComparableScyllaVersion(self.scylla_version) > "5.2.0~dev"

    def _gen_cqlsh_cmd(self, command, keyspace, timeout, connect_timeout):
        """Cqlsh [options] [host [port]]"""
        credentials = self.parent_cluster.get_db_auth()
        auth_params = "-u {} -p '{}'".format(*credentials) if credentials else ""
        use_keyspace = f"--keyspace {keyspace}" if keyspace else ""
        ssl_params = "--ssl" if self.parent_cluster.params.get("client_encrypt") else ""
        options = (
            f"--no-color {auth_params} {use_keyspace} --request-timeout={timeout} "
            f"--connect-timeout={connect_timeout} {ssl_params}"
        )

        # cqlsh uses rpc_address/broadcast_rps_address.
        host = "" if self.is_docker() or self.is_cloud() else self.cql_address
        # escape double quotes, that might be on keyspace/tables names
        command = '"{}"'.format(command.strip().replace('"', '\\"'))

        cqlsh_cmd = self.add_install_prefix("/usr/bin/cqlsh")
        return f"{cqlsh_cmd} {options} -e {command} {host}"

    def run_cqlsh(
        self,
        cmd,
        keyspace=None,
        timeout=120,
        verbose=True,
        split=False,
        connect_timeout=60,
        num_retry_on_failure=1,
        retry_interval=3,
    ):
        """Runs CQL command using cqlsh utility"""
        cmd = self._gen_cqlsh_cmd(command=cmd, keyspace=keyspace, timeout=timeout, connect_timeout=connect_timeout)
        while num_retry_on_failure:
            try:
                cqlsh_out = self.remoter.run(
                    cmd,
                    timeout=timeout + 120,  # we give 30 seconds to cqlsh timeout mechanism to work
                    verbose=verbose,
                )
                break
            except Exception:  # noqa: BLE001
                num_retry_on_failure -= 1
                if not num_retry_on_failure:
                    raise
                time.sleep(retry_interval)

        # stdout of cqlsh example:
        #      pk
        #      ----
        #       2
        #       3
        #
        #      (10 rows)
        return cqlsh_out if not split else list(map(str.strip, cqlsh_out.stdout.splitlines()))

    def run_startup_script(self):
        remote_home_dir = self.remoter.run("echo $HOME").stdout.strip()
        startup_script_remote_path = f"{remote_home_dir}/startup_script.sh"

        with tempfile.NamedTemporaryFile(mode="w+", delete=False, encoding="utf-8") as tmp_file:
            tmp_file.write(self.test_config.get_startup_script())
            tmp_file.flush()
            self.remoter.send_files(src=tmp_file.name, dst=startup_script_remote_path)

        cmds = dedent(
            f"""
                chmod +x {startup_script_remote_path}
                {startup_script_remote_path}
            """
        )

        result = self.remoter.run("sudo bash -ce '%s'" % cmds)
        LOGGER.debug(result.stdout)

    def wait_for_cloud_init(self):
        raise NotImplementedError()

    def set_hostname(self):
        self.log.warning("Method set_hostname is not implemented for %s" % self.__class__.__name__)

    def configure_remote_logging(self):
        if self.parent_cluster.params.get("logs_transport") not in ["syslog-ng", "vector"]:
            return
        log_file = ""
        if "db-node" in self.name and self.is_nonroot_install and not self.is_scylla_logging_to_journal:
            log_file = str(self.offline_install_dir / "scylla-server.log")
        script = ConfigurationScriptBuilder(
            syslog_host_port=self.test_config.get_logging_service_host_port(self.ip_ssh_connections),
            logs_transport=self.parent_cluster.params.get("logs_transport"),
            hostname=self.name,
            log_file=log_file,
            # NOTE: only before the run start is marked: a later call keeps the checkpoint of this run
            vector_journal_from_now=self.journal_outlives_run and not self.journal_since,
            test_config=self.test_config,
            disable_apt_triggers=not self.keeps_daily_apt_triggers,
            # NOTE: no 'disable_guest_firewall' here on purpose - this one re-runs on a live node
            #       to re-point the logs, long after boot, and flushing the tables there would
            #       take the rules of a running network nemesis with it
        ).to_string()
        self.remoter.sudo(shell_script_cmd(script, quote="'"))
        if self.parent_cluster.params.get("logs_transport") == "vector":
            self._ensure_vector_is_active()

    def _vector_is_active(self) -> bool:
        result = self.remoter.run(
            "systemctl is-active vector.service", timeout=VECTOR_COMMAND_TIMEOUT, ignore_status=True, verbose=False
        )
        return result.stdout.strip() == "active"

    def _vector_stays_active(self) -> bool:
        if not self._vector_is_active():
            return False

        time.sleep(VECTOR_SETTLE_TIME)
        return self._vector_is_active()

    def _wait_for_vector_to_stay_active(self, text: str) -> bool:
        return bool(
            wait.wait_for(
                func=self._vector_stays_active,
                step=VECTOR_ACTIVE_CHECK_STEP,
                timeout=VECTOR_ACTIVE_TIMEOUT,
                throw_exc=False,
                text=text,
            )
        )

    def _vector_diagnostics(self) -> str:
        outputs = []
        for cmd in (
            "systemctl status vector.service --no-pager --full",
            "journalctl -u vector.service --no-pager -n 50",
        ):
            try:
                output = self.remoter.sudo(
                    cmd, timeout=VECTOR_COMMAND_TIMEOUT, ignore_status=True, verbose=False
                ).stdout
            except Exception as exc:  # noqa: BLE001
                # the diagnostics only explain the failure, they must not replace it
                output = f"failed to read: {exc!r}"
            outputs.append(f"$ {cmd}\n{output}")
        return "\n".join(outputs)

    def _ensure_vector_is_active(self) -> None:
        """Restart vector.service once if it is not active. Fail the node setup if it is still not active.

        The logging scripts ignore a failed vector restart, so without this check a node joins the cluster with no logs.
        """
        if self._wait_for_vector_to_stay_active(text=f"Waiting for vector.service to stay active on {self.name}"):
            return
        self.log.warning(
            "could not confirm that vector.service is active on node %s, restarting it once:\n%s",
            self.name,
            self._vector_diagnostics(),
        )
        try:
            self.remoter.sudo(
                "systemctl reset-failed vector.service", timeout=VECTOR_COMMAND_TIMEOUT, ignore_status=True
            )
            self.remoter.sudo("systemctl restart vector.service", timeout=VECTOR_RESTART_TIMEOUT, ignore_status=True)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Failed to restart vector.service on node %s: %r", self.name, exc)

        if self._wait_for_vector_to_stay_active(
            text=f"Waiting for vector.service to stay active on {self.name} after its restart"
        ):
            return

        raise NodeSetupFailed(
            node=self,
            error_msg=(
                f"could not confirm that vector.service is active on node {self.name} after remote logging was "
                "configured:\n"
                f"{self._vector_diagnostics()}"
            ),
        )

    @property
    def scylla_packages_installed(self) -> List[str]:
        if self.distro.is_rhel_like or self.distro.is_sles:
            cmd = "rpm -qa 'scylla*'"
        else:
            cmd = "dpkg-query --show 'scylla*'"
        result = self.remoter.run(cmd, ignore_status=True)
        if result.exited == 0:
            return result.stdout.splitlines()
        return []

    def get_scylla_config_param(self, config_param_name, verbose=True):
        """Get Scylla configuration parameter that not exists in the scylla.yaml"""
        try:
            request_out = self.remoter.run(
                f"sudo curl --request GET http://localhost:10000/v2/config/{config_param_name}"
            )
            if "No such config entry" in request_out.stdout:
                self.log.error(
                    f"Failed to retreive value of {config_param_name} parameter. Error: {request_out.stdout}"
                )
                return None
            if verbose:
                self.log.debug(f"{config_param_name} parameter value: {request_out.stdout}")
            return request_out.stdout
        except Exception as e:  # noqa: BLE001
            self.log.error(f"Failed to retreive value of {config_param_name} parameter. Error: {e}")
            return None

    def set_scylla_config_param(self, config_param_name: str, value: str) -> bool:
        """
        Live-update a Scylla configuration parameter on this node, without a restart.

        Works only for options declared with liveness::LiveUpdate in scylladb.
        This method itself does not touch scylla.yaml, so a node restart reverts the change
        unless the caller also persists it there.
        Returns True on success, False otherwise (e.g. node down or CQL unavailable).
        """
        try:
            with self.parent_cluster.cql_connection_patient_exclusive(self) as session:
                session.execute("UPDATE system.config SET value=%s WHERE name=%s", (value, config_param_name))
            self.log.debug(f"Live-updated scylla config: {config_param_name}={value}")
            return True
        except Exception as e:  # noqa: BLE001
            self.log.error(f"Failed to set {config_param_name}={value}. Error: {e}")
            return False

    def install_epel(self):
        """
        Standard repositories might not provide all the packages that can be installed on CentOS, RHEL,
        or Amazon Linux-based distributions. Enabling the EPEL repository provides additional options for
        package installation.
        """
        if not self.distro.is_rhel_like:
            raise Exception("EPEL can only be installed for RHEL like distros")

        if self.distro.is_fedora:
            # EPEL is built from Fedora packages, so Fedora already carries them and has no `epel-release'
            self.log.debug("Skipping EPEL installation: not needed on Fedora")
            return

        if self.distro.is_rhel8:
            self.remoter.run(
                f"sudo {rpm_cmd('yum', 'install -y https://dl.fedoraproject.org/pub/epel/epel-release-latest-8.noarch.rpm')}",
                retry=3,
            )
        elif self.distro.is_oel8:
            self.remoter.run(f"sudo {rpm_cmd('yum', 'install -y oracle-epel-release-el8')}", retry=3)
        else:
            self.remoter.run(f"sudo {rpm_cmd('yum', 'install -y epel-release')}", retry=3)

    def is_machine_image_configured(self):
        smi_configured_path = "/etc/scylla/machine_image_configured"
        result = self.remoter.run(cmd=f"test -e {smi_configured_path}", ignore_status=True, verbose=False)
        return result.ok

    def wait_for_machine_image_configured(self):
        self.log.info("Waiting for Scylla Machine Image setup to finish...")
        wait.wait_for(self.is_machine_image_configured, step=10, timeout=600, throw_exc=True)

    def get_sysctl_properties(self) -> Dict[str, str]:
        sysctl_properties = {}
        result = self.remoter.sudo("sysctl -a", ignore_status=True)

        if not result.ok:
            self.log.error(f"sysctl command failed: {result}")
            return sysctl_properties

        for line in result.stdout.strip().split("\n"):
            try:
                name, value = line.strip().split("=", 1)
                sysctl_properties.update({name.strip(): value.strip()})
            except ValueError:
                self.log.error(f"Could not parse sysctl line: {line}")

        return sysctl_properties

    def set_seed_flag(self, is_seed):
        self.is_seed = is_seed
        if hasattr(self.log, "extra"):
            self.log.extra["prefix"] = str(self)

    def disable_daily_triggered_services(self):
        if self.keeps_daily_apt_triggers:
            return
        if self.distro.uses_systemd and (self.distro.is_ubuntu or self.distro.is_debian):
            self.remoter.sudo(shell_script_cmd(disable_daily_apt_triggers(), quote="'"))

    def get_nic_devices(self) -> List:
        """Returns list of ethernet network interfaces"""
        if self.scylla_network_configuration:
            return [self.scylla_network_configuration.device]

        result = self.remoter.run("/sbin/ip -o link show |grep ether |awk -F\": \" '{print $2}'", verbose=True)
        return result.stdout.strip().split()

    def run_scylla_sysconfig_setup(self) -> bool:
        """
        Run the scylla_sysconfig_setup script that
        sets the values in /etc/scylla.d for:
        - cpuset.conf
        - perftune.yaml
        These values are used by Scylla to decide
        on how to balance rx queues with the logical
        core number.

        Returns a bool indicating if a restart is
        required if the previous values
        of cpuset.conf are different from the
        new ones. Note: restarting might trigger a
        resharding in Scylla.

        Created to implement the procedure described in:
        https://github.com/scylladb/scylla-docs/issues/4126
        """
        # backup old config if it exists
        self.log.info("Move current config files before running scylla_sysconfig setup...")
        self.remoter.sudo("mv /etc/scylla.d/cpuset.conf /etc/scylla.d/cpuset.conf.old", ignore_status=True)
        self.remoter.sudo("mv /etc/scylla.d/perftune.yaml /etc/scylla.d/perftune.yaml.old", ignore_status=True)

        # run as sudo scylla_sysconfig_setup
        self.log.info("Running scylla_sysconfig_setup as sudo...")
        nic_name = self.get_nic_devices()[0]
        syscofnig_result = self.remoter.sudo(
            f"scylla_sysconfig_setup --nic {nic_name} --homedir /var/lib/scylla --confdir /etc/scylla"
        )
        self.log.debug(
            "Sysconfig command result:\nstdout: %s\nstderr: %s", syscofnig_result.stdout, syscofnig_result.stderr
        )

        # compare old output witn new in scylla.d, use diff -q so we'll only get output if there is a difference
        self.log.info("Comparing old config files vs new ones after running scylla_sysconfig_setup...")
        cpuset_diff = self.remoter.run(
            "diff -q /etc/scylla.d/cpuset.conf /etc/scylla.d/cpuset.conf.old", ignore_status=True
        )

        self.log.info("Comparison result:\nstdout: %s\nstderr: %s", cpuset_diff.stdout, cpuset_diff.stderr)

        # if the diff command failed, we don't have all the needed config files, so revert the backup
        if cpuset_diff.return_code != 0:
            self.remoter.sudo("mv /etc/scylla.d/cpuset.conf.old /etc/scylla.d/cpuset.conf", ignore_status=True)
            self.remoter.sudo("mv /etc/scylla.d/perftune.yaml.old /etc/scylla.d/perftune.yaml", ignore_status=True)
            self.log.info("Finished running scylla_sysconfig_setup")
            return False

        # restart is needed if the config files differ
        restart_needed = bool(cpuset_diff.stdout)

        self.log.info("Finished running scylla_sysconfig_setup")
        return restart_needed

    def get_perftune_yaml(self) -> str:
        cmd = self.remoter.run("sudo cat /etc/scylla.d/perftune.yaml", ignore_status=True)
        if cmd.return_code == 0:
            return cmd.stdout
        else:
            return cmd.stderr

    def get_list_of_sstables(self, keyspace_name: str, table_name: str, suffix: str = "-Statistics.db") -> List[str]:
        statistics_files = []
        find_cmd = f"find /var/lib/scylla/data/{keyspace_name}/{table_name}-* -name *{suffix}"

        result = self.remoter.run(find_cmd, ignore_status=True, verbose=True)

        if result.ok:
            statistics_files = result.stdout.strip().split()

        return statistics_files

    def get_tables_with_sstable_folder(self) -> set[str]:
        """Return "ks.table" of every table with a data folder, with one SSH call instead of one per table."""
        table_dirs = self.remoter.sudo(
            "find /var/lib/scylla/data -mindepth 2 -maxdepth 2 -type d", ignore_status=True, verbose=False
        ).stdout.split()
        # paths are /var/lib/scylla/data/<ks>/<table>-<uuid>
        return {
            f"{keyspace}.{table_dir.rsplit('-', 1)[0]}"
            for keyspace, table_dir in (path.rsplit("/", 2)[-2:] for path in table_dirs)
        }

    def reload_config(self):
        """
        Reloads scylla configuration without restarting scylla.
        Works only for some parameters (marked as liveUpdate in config.cc)
        """
        result = self.remoter.run("ps -C scylla -o pid --no-headers", ignore_status=True)
        if result.ok:
            pid = result.stdout.strip()
        else:
            LOGGER.error("Failed to obtain scylla pid - config not reloaded")
            return
        self.remoter.run(f"sudo kill -s SIGHUP {pid}")

    @retrying(n=5, sleep_time=5, raise_on_exceeded=False)
    def get_token_ring_members(self) -> list[TokenRingMember]:
        self.log.debug("Get token ring members")
        token_ring_members = []
        token_ring_members_cmd = build_node_api_command("/storage_service/host_id")
        result = self.remoter.run(token_ring_members_cmd, ignore_status=True, verbose=True)
        if not result.stdout:
            return []
        try:
            result_json = json.loads(result.stdout)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Error getting token-ring data: %s", exc)
            return []

        for member in result_json:
            host_id = member.get("value")
            ip_address = member.get("key")
            # Filter out members with None/null values to prevent downstream issues
            if host_id is None or ip_address is None:
                error_msg = f"Token ring member has null values: host_id={host_id}, ip_address={ip_address}"
                self.log.warning(error_msg)
                ClusterHealthValidatorEvent.Group0TokenRingInconsistency(
                    severity=Severity.ERROR,
                    node=self.name,
                    error=error_msg,
                ).publish()
                continue
            token_ring_members.append(TokenRingMember(host_id=host_id, ip_address=ip_address))
        return token_ring_members

    @retrying(n=360, sleep_time=10, allowed_exceptions=NodeNotReady, message="Waiting for native_transport")
    def wait_native_transport(self):
        path = "/storage_service/native_transport"
        self.log.debug(f"Checking if node is fully started, using API call to {path}")
        native_transport_query = build_node_api_command(path_url=path)
        res = self.remoter.run(native_transport_query, ignore_status=True, verbose=False)
        if res.return_code != 0:
            raise NodeNotReady(f"Node {self.name} API server not ready yet (curl exit code {res.return_code})")

    def wait_node_fully_start(self, verbose=True, timeout=3600):
        self.log.info("Waiting scylla services to start after node boot or reboot")
        self.wait_db_up(verbose=verbose, timeout=timeout)
        self.log.info("Waiting JMX services to start after node boot or reboot")
        self.wait_jmx_up(verbose=verbose, timeout=timeout)
        self.log.info("Waiting for all nodes to be Up Normal")
        self.parent_cluster.wait_for_nodes_up_and_normal(nodes=[self])
        self.log.info("Waiting for native_transport to be ready")
        self.wait_native_transport()
        if self.parent_cluster.params.get("use_mgmt"):
            self.log.info("Waiting for scylla-manager-agent to be ready")
            self.wait_manager_agent_up(verbose=verbose, timeout=180)

    def disable_firewall(self, verify: bool = True) -> None:
        """Disable the guest firewall, in a way which survives a reboot.

        The cloud images used on OCI ship a restrictive ruleset (only port 22 is accepted,
        everything else is REJECTed with icmp-host-prohibited) which is re-applied on every
        boot. Flushing the live tables is therefore not enough: after a reboot the node
        serves CQL locally but looks unreachable to its peers, to the loaders and to
        `wait_db_up()`, while SSH keeps working. So the boot-time restore has to go as well.

        The nodes get this done at first boot from cloud-init already
        (`DisableFirewallUserDataObject`); this runs the very same script at node setup, for
        the images and the backends that path does not cover, and verifies the outcome either
        way. The script needs no distro branch of its own: every command in it is guarded, so
        the tools a distro does not have simply contribute nothing.

        Args:
            verify: raise `FirewallNotDisabled` when the node still rejects inbound traffic
                after this ran. Pass False only where a caller handles the state itself.
        """
        self.remoter.sudo(shell_script_cmd(disable_firewall_script(), quote="'"), ignore_status=True)

        if verify:
            self.verify_firewall_disabled()

    def get_firewall_rules(self, strict: bool = False) -> str:
        """Return the live netfilter rules of the node: IPv4, IPv6 and native nftables.

        Every tool is queried on its own, and one which is not installed contributes nothing -
        a node with no ip6tables has no IPv6 rules to block anything with.

        Args:
            strict: raise `FirewallNotDisabled` when an installed tool fails to dump its rules,
                instead of reporting the failure as part of the output. A failed dump must not
                read as "no rules" to a caller which is verifying that nothing blocks traffic.

        Returns:
            The concatenated dumps, each under a `# <command>` header.

        Raises:
            FirewallNotDisabled: in strict mode, when the rules cannot be read.
        """
        dumps = []
        for command in FIREWALL_RULE_DUMP_COMMANDS:
            tool = command.split()[0]
            # one round trip per tool: a missing tool exits 0 with no output, a broken one fails
            result = self.remoter.sudo(
                f"bash -c 'command -v {tool} >/dev/null || exit 0; {command}'",
                ignore_status=True,
                verbose=False,
                timeout=60,
            )
            if not result.ok:
                if strict:
                    raise FirewallNotDisabled(
                        f"Node {self.name}: cannot tell whether the firewall is disabled, "
                        f"`{command}` failed: {result.stderr.strip() or result.return_code}"
                    )
                dumps.append(f"# {command} FAILED: {result.stderr.strip() or result.return_code}")
                continue
            if result.stdout.strip():
                dumps.append(f"# {command}\n{result.stdout}")
        return "\n".join(dumps)

    def verify_firewall_disabled(self) -> None:
        """Fail loudly when the node still rejects the traffic coming to it.

        `disable_firewall()` ignores the status of every command it runs, since which of them
        applies depends on the distro and on the image. A firewall which silently stayed up is
        exactly the failure this check exists to catch, so the result has to be verified.

        Only what blocks inbound traffic counts - see `find_blocking_firewall_rules()`.

        Raises:
            FirewallNotDisabled: when a blocking rule is found, or the rules cannot be read.
        """
        blocking = self.find_blocking_firewall_rules(self.get_firewall_rules(strict=True))
        if blocking:
            raise FirewallNotDisabled(
                f"Node {self.name} still has firewall rules which may block the traffic to it:\n" + "\n".join(blocking)
            )

    def find_blocking_firewall_rules(self, rules: str) -> list[str]:
        """The rules of a netfilter dump which can block the traffic coming to the node.

        Only the inbound paths count: the INPUT chain of either iptables family, and the
        nftables chains hooked into input - both their default policy and the rules which
        drop or reject a packet under a policy which accepts it. FORWARD is left alone, it
        carries the DROP rules docker installs for its own bridges on every loader.

        After `disable_firewall()` has run an input chain has no such rule left, so anything
        found here is a ruleset which came back, or was never taken down.

        The table of the CVE-2026-98432 mitigation (`apply_cve_2026_98432_mitigation()`) is left
        out: its one rule drops only IPv4 TCP packets with IP options, which SCT never sends.

        Args:
            rules: the dumps `get_firewall_rules()` returns, headers included.

        Returns:
            The offending rules, as they appear in the dump. Empty when nothing blocks.
        """
        blocking = []
        depth = 0
        input_chain_depth = None
        skipped_table_depth = None
        for dumped in rules.splitlines():
            rule = dumped.strip()
            if rule.startswith("#"):
                # the header of the next dump: nothing of the previous one is still open
                depth, input_chain_depth, skipped_table_depth = 0, None, None
                continue
            if skipped_table_depth is None and re.match(rf"table\s+inet\s+{CVE_2026_98432_NFT_TABLE}\b", rule):
                skipped_table_depth = depth
            if skipped_table_depth is not None:
                depth += rule.count("{") - rule.count("}")
                if depth <= skipped_table_depth:
                    skipped_table_depth = None
                continue
            if re.match(r"-A INPUT .*-j\s+(REJECT|DROP)", rule) or re.match(r":INPUT\s+(DROP|REJECT)", rule):
                blocking.append(rule)
            elif input_chain_depth == depth and re.search(r"\b(drop|reject)\b", rule):
                blocking.append(rule)
            elif "hook input" in rule:
                input_chain_depth = depth
                if re.search(r"policy\s+(drop|reject)", rule):
                    blocking.append(rule)
            depth += rule.count("{") - rule.count("}")
            if input_chain_depth is not None and depth < input_chain_depth:
                input_chain_depth = None
        return blocking

    def upgrade_ssh_packages(self) -> None:
        """
        Upgrade `openssl` and `openssh` together on RHEL-like distros to avoid
        potential `sshd` crashes caused by version mismatches between the packages.
        """
        self.remoter.sudo("yum update -y openssl openssh-server openssh-clients", ignore_status=True, retry=3)

    def log_message(self, message: str, level: str = "info") -> None:
        try:
            self.remoter.run(
                f"logger -p {level} -t scylla-cluster-tests {shlex.quote(message)}",
                ignore_status=True,
                verbose=False,
                retry=0,
                timeout=10,
                suppress_errors=True,
            )
        except Exception:  # noqa: BLE001
            pass

    def query_metadata(
        self,
        url: str,
        headers: dict = None,
        token_url: str = None,
        token_header: str = None,
        token_ttl_header: str = None,
        token_ttl: int = 21600,
    ) -> str:
        """Query metadata service with optional token handling"""
        if token_url and self._metadata_token["expires"] < time.time():
            self._metadata_token["token"] = self.remoter.run(
                f'curl -X PUT "{token_url}" -H "{token_ttl_header}: {token_ttl}"'
            ).stdout.strip()
            self._metadata_token["expires"] = round(time.time()) + token_ttl - 100

        headers = headers or {}
        curl_headers = " ".join([f'-H "{k}: {v}"' for k, v in headers.items()])

        if self._metadata_token["token"]:
            curl_headers += f' -H "{token_header}: {self._metadata_token["token"]}"'

        return self.remoter.run(curl_with_retry(url, silent=True, extra_flags=curl_headers)).stdout.strip()

    @cached_property
    def systemd_version(self) -> int:
        return get_systemd_version(self.remoter.run("systemctl --version", ignore_status=True).stdout)


class FlakyRetryPolicy(RetryPolicy):
    """A retry policy that retries 5 times"""

    def _retry_message(self, msg, retry_num):
        if retry_num < 5:
            LOGGER.debug("%s. Attempt #%d", msg, retry_num)
            return self.RETRY, None
        return self.RETHROW, None

    def on_read_timeout(self, query, consistency, required_responses, received_responses, data_retrieved, retry_num):
        return self._retry_message(msg="Retrying read after timeout", retry_num=retry_num)

    def on_write_timeout(self, query, consistency, write_type, required_responses, received_responses, retry_num):
        return self._retry_message(msg="Retrying write after timeout", retry_num=retry_num)

    def on_unavailable(self, query, consistency, required_replicas, alive_replicas, retry_num):
        return self._retry_message(msg="Retrying request after UE", retry_num=retry_num)

    def on_request_error(self, query, consistency, error, retry_num):
        """
        Override to log the first 5 server errors, defer to parent for retry-next-host,
        then after 5 attempts give up and rethrow.
        """
        if retry_num < 5:
            LOGGER.debug(
                "Server error on query=%r (consistency=%s) attempt #%d: %s", query, consistency, retry_num, error
            )
            return super().on_request_error(query, consistency, error, retry_num)

        return self.RETHROW, None


@dataclass
class DeadNode:
    name: str
    public_ip: str
    private_ip: str
    ipv6_ip: str
    ip_address: str  # it's depend on SSH connection type (ip_ssh_connections): private|public|ipv6
    shards: int
    termination_time: str
    terminated_by_nemesis: str = ""
    ip: str = ""

    def __post_init__(self):
        if not self.ip:
            self.ip = f"{self.public_ip} | {self.private_ip}{f' | {self.ipv6_ip}' if self.ipv6_ip else ''}"


class BaseCluster:
    """Cluster of Node objects."""

    # How the runner reaches this cluster's nodes, when it differs from the run's `ip_ssh_connections`
    ip_ssh_connections: str | None = None
    # The role whose `instance_provision_<role>` option, when it is set, overrides `instance_provision`
    _INSTANCE_PROVISION_ROLE: str | None = None

    def __init__(
        self,
        cluster_uuid=None,
        cluster_prefix="cluster",
        node_prefix="node",
        n_nodes=3,
        params=None,
        region_names=None,
        node_type=None,
        extra_network_interface=False,
        add_nodes=True,
    ):
        self.extra_network_interface = extra_network_interface
        if params is None:
            params = {}
        if cluster_uuid is None:
            self.uuid = self.test_config.test_id()
        else:
            self.uuid = cluster_uuid
        self.node_type: Literal["scylla-db", "oracle-db", "loader", "monitor"] = node_type
        self.shortid = str(self.uuid)[:8]
        self.name = "%s-%s" % (cluster_prefix, self.shortid)
        self.node_prefix = "%s-%s" % (node_prefix, self.shortid)
        self._node_index = 0
        # I wanted to avoid some parameter passing
        # from the tester class to the cluster test.

        self.init_log_directory()

        self.log = SDCMAdapter(LOGGER, extra={"prefix": str(self)})
        self.log.info("Init nodes")
        self.nodes: List[BaseNode] = []
        self.instance_provision = self._initial_instance_provision(params)
        self.params = params
        self.datacenter = region_names or []
        self.dead_nodes_list = []
        self.use_ldap_authentication = self.params.get("use_ldap_authentication")
        # default 'cassandra' password is weak password, MS AD doesn't allow to use it.
        self.added_password_suffix = False
        self.node_benchmark_manager = ScyllaClusterBenchmarkManager()
        self.racks_count = (
            simulated_racks
            if (simulated_racks := self.params.get("simulated_racks"))
            else len(self.params.get("availability_zone").split(","))
            if self.params.get("availability_zone")
            else 1
        )

        if self.test_config.REUSE_CLUSTER:
            # get_node_ips_param should be defined in child
            self._node_public_ips = self.params.get(self.get_node_ips_param(public_ip=True)) or []
            self._node_private_ips = self.params.get(self.get_node_ips_param(public_ip=False)) or []
            self.log.debug(f"Node public IPs: {self._node_public_ips}, private IPs: {self._node_private_ips}")

        # NOTE: following is needed in case of K8S where we init multiple DB clusters first
        #       and only then we add nodes to it calling code in parallel.
        # round-robin racks when backend supports multiple az's
        azs = (
            len(self.params.get("availability_zone").split(","))
            if self.params.get("cluster_backend") in ("aws", "oci")
            else 1
        )
        if add_nodes:
            if isinstance(n_nodes, list):
                for dc_idx, num in enumerate(n_nodes):
                    # spread nodes evenly across AZ's
                    nodes_per_az = [0] * azs
                    for idx in range(num):
                        nodes_per_az[idx % azs] += 1
                    for az_index in range(azs):
                        # NOTE: OCI and GCE pre-provisioners place VMs using per-node round-robin
                        #       so rack must be 'None' to let the 'add_nodes' derive it from the 'node_index'.
                        if self.params.get("simulated_racks") or self.params.get("cluster_backend") in ("oci", "gce"):
                            rack = None
                        else:
                            rack = az_index
                        self.add_nodes(
                            nodes_per_az[az_index], dc_idx=dc_idx, rack=rack, enable_auto_bootstrap=self.auto_bootstrap
                        )
            elif isinstance(n_nodes, int):  # legacy type
                # spread nodes evenly across AZ's
                nodes_per_az = [0] * azs
                for idx in range(n_nodes):
                    nodes_per_az[idx % azs] += 1
                for az_index in range(azs):
                    if self.params.get("simulated_racks") or self.params.get("cluster_backend") in ("oci", "gce"):
                        rack = None
                    else:
                        rack = az_index
                    self.add_nodes(nodes_per_az[az_index], rack=rack, enable_auto_bootstrap=self.auto_bootstrap)
            else:
                raise ValueError(f"Unsupported type: {type(n_nodes)}")
            self.run_node_benchmarks()
        self.coredumps = {}
        super().__init__()

    def _initial_instance_provision(self, params) -> str:
        """Return how this cluster's nodes are provisioned: spot, on_demand or spot_fleet."""
        return instance_provision_for(params, self._INSTANCE_PROVISION_ROLE)

    @lru_cache(maxsize=None)
    def get_keyspace_info(self, keyspace_name: str, db_node: BaseNode):
        replication_strategy = ReplicationStrategy.get(db_node, keyspace_name)
        LOGGER.debug("Replication strategy for keyspace %s: %s", keyspace_name, replication_strategy)
        return replication_strategy

    def __str__(self):
        return f"{self.__class__.__name__}:{self.name}"

    @cached_property
    def test_config(self) -> TestConfig:
        return TestConfig()

    @property
    def auto_bootstrap(self):
        """When enabled scylla nodes will be bootstraped automatically on first boot"""
        return not self.params.get("use_legacy_cluster_init")

    @cached_property
    def tags(self) -> Dict[str, str]:
        key = self.node_type if "db" not in self.node_type else "db"
        action = self.params.get(f"post_behavior_{key}_nodes")
        return {
            **self.test_config.common_tags(),
            "Name": self.name,
            "NodeType": str(self.node_type),
            "keep_action": "terminate" if action == "destroy" else "",
        }

    @property
    def dead_nodes_ip_address_list(self):
        return [node.ip_address for node in self.dead_nodes_list]

    def get_ip_to_node_map(self, nodes: list[BaseNode] | None = None) -> dict[str, BaseNode]:
        """Returns {ip: node} map for nodes in the cluster.

        Args:
            nodes: Subset of nodes to include. Defaults to all nodes.
        """
        nodes = nodes if nodes is not None else self.nodes
        return {ip: node for node in nodes for ip in node.get_all_ip_addresses()}

    @retrying(n=3, sleep_time=5)
    def get_nodetool_status(
        self, verification_node: Optional[BaseNode] = None, dc_aware: bool = True
    ) -> dict[str, dict]:
        """
            Runs nodetool status and generates status structure.
            Status format if dc_aware = True (default):
            status = {
                "datacenter1": {
                    "ip1": {
                        'state': state,
                        'load': load,
                        'tokens': tokens,
                        'owns': owns,
                        'host_id': host_id,
                        'rack': rack
                    }
                }
            }
            Status format if dc_aware = False:
            status = {
                "ip1": {
                        'state': state,
                        'load': load,
                        'tokens': tokens,
                        'owns': owns,
                        'host_id': host_id,
                        'rack': rack
                    }
            }
        :param verification_node: node to run the nodetool on
        :param dc_aware: return with dc if True, return without dc if False
        :return: dict
        """
        if not verification_node:
            verification_node = random.choice(self.nodes)
        status = {}
        res = verification_node.run_nodetool("status", publish_event=False)

        data_centers = res.stdout.split("Datacenter: ")
        # see TestNodetoolStatus test in test_cluster.py
        pattern = re.compile(
            r"(?P<state>\w{2})\s+"
            r"(?P<ip>[\w:.]+)\s+"
            r"(?P<load>[\d.]+ [\w]+|\?)\s+"
            r"(?P<tokens>[\d]+)\s+"
            r"(?P<owns>[\w?]+)\s+"
            r"(?P<host_id>[\w-]+)\s+"
            r"(?P<rack>[\w-]+|$)"
        )

        for dc in data_centers:
            if not dc:
                continue
            lines = dc.splitlines()
            dc_name = lines[0]
            status[dc_name] = {}
            for line in lines[1:]:
                match = pattern.match(line)
                if not match:
                    continue
                node_info = match.groupdict()
                node_ip = to_inet_ntop_format(node_info.pop("ip"))
                # NOTE: following replacement is needed for the K8S case where
                #       registered IP is different than the one used for network connections
                if verification_node.is_kubernetes():
                    for node in self.nodes:
                        if node_ip in node.get_all_ip_addresses() and node_ip != node.ip_address:
                            node_ip = node.ip_address
                node_info["load"] = node_info["load"].replace(" ", "")
                status[dc_name][node_ip] = node_info

        if not dc_aware:
            status = {key: value for dc_value in status.values() for key, value in dc_value.items()}

        return status

    def init_log_directory(self):
        assert "_SCT_TEST_LOGDIR" in os.environ
        self.logdir = os.path.join(os.environ["_SCT_TEST_LOGDIR"], self.name)
        os.makedirs(self.logdir, exist_ok=True)

    def nodes_by_region(self, nodes=None) -> dict:
        """:returns {region_name: [list of nodes]}"""
        nodes = nodes if nodes else self.nodes
        grouped_by_region = defaultdict(list)
        for node in nodes:
            grouped_by_region[node.region].append(node)
        return grouped_by_region

    def nodes_by_racks_idx_and_regions(
        self, nodes: list[BaseNode] | None = None
    ) -> dict[tuple[str, str], list[BaseNode]]:
        """:returns {(region, rack): [list of nodes]}"""
        nodes = nodes if nodes else self.nodes
        grouped_by_racks = defaultdict(list)
        for node in nodes:
            grouped_by_racks[(str(node.region), str(node.rack))].append(node)
        return grouped_by_racks

    def get_datacenter_name_per_region(self, db_nodes=None):
        datacenter_name_per_region = {}
        for region, nodes in self.nodes_by_region(nodes=db_nodes).items():
            node = next((node for node in nodes if node.db_up()), None)
            if node is None:
                LOGGER.error("No DB up node found in region %s to get datacenter name", region)
                continue
            if status := node.get_nodes_status():
                # If `nodetool status` failed to get status for the node
                if dc_name := status.get(node, {}).get("dc"):
                    datacenter_name_per_region[region] = dc_name
            else:
                LOGGER.error("Failed to get nodes status from node %s", node.name)

        return datacenter_name_per_region

    def get_rack_names_per_datacenter_and_rack_idx(self, db_nodes: list[BaseNode] | None = None):
        db_nodes = db_nodes if db_nodes else self.nodes
        status = db_nodes[0].get_nodes_status(nodes=db_nodes)

        # intersection of asked nodes and nodes returned by nodetool status
        # since topology might change during this command execution
        actual_db_nodes = set(status.keys()).intersection(db_nodes)

        rack_names_mapping = {}
        for (region, rack), nodes in self.nodes_by_racks_idx_and_regions(nodes=actual_db_nodes).items():
            # If `nodetool status` failed to get status for the node
            if rack_name := status.get(nodes[0], {}).get("rack"):
                rack_names_mapping[(region, rack)] = rack_name

        return rack_names_mapping

    @staticmethod
    def get_rack_names_per_datacenter_from_rack_mapping(rack_mapping) -> dict[str, list[str]]:
        by_region_rack_names = defaultdict(list)
        for (region, _), v in rack_mapping.items():
            by_region_rack_names.setdefault(region, []).append(v)
        return by_region_rack_names

    def get_nodes_per_datacenter_and_rack_idx(self, db_nodes: list[BaseNode] | None = None):
        db_nodes = db_nodes if db_nodes else self.nodes
        nodes_mapping = {}
        for (region, rack), nodes in self.nodes_by_racks_idx_and_regions(nodes=db_nodes).items():
            nodes_mapping[(region, rack)] = nodes

        return nodes_mapping

    def send_file(self, src, dst, verbose=False):
        for loader in self.nodes:
            loader.remoter.send_files(src=src, dst=dst, verbose=verbose)

    def run(self, cmd, verbose=False):
        for loader in self.nodes:
            loader.remoter.run(cmd=cmd, verbose=verbose)

    def run_func_parallel(self, func, node_list=None):
        if node_list is None:
            node_list = self.nodes

        with ThreadPoolExecutor() as executor:
            futures = [executor.submit(func, node) for node in node_list]
            results = [future.result() for future in as_completed(futures)]

        return results

    def get_backtraces(self):
        for node in self.nodes:
            try:
                node.get_backtraces()
                if node.n_coredumps > 0:
                    self.coredumps[node.name] = node.n_coredumps
            except Exception as ex:
                self.log.exception(f"Unable to get coredump status from node {node}: {ex}")

    def node_setup(self, node, verbose=False, timeout=3600):
        raise NotImplementedError("Derived class must implement 'node_setup' method!")

    def node_startup(self, node, verbose=False, timeout=3600):
        raise NotImplementedError("Derived class must implement 'node_startup' method!")

    def get_node_ips_param(self, public_ip=True):
        raise NotImplementedError("Derived class must implement 'get_node_ips_param' method!")

    def wait_for_init(self):
        raise NotImplementedError("Derived class must implement 'wait_for_init' method!")

    def add_nodes(
        self,
        count,
        ec2_user_data="",
        dc_idx=0,
        rack=0,
        enable_auto_bootstrap=False,
        instance_type=None,
        image_id=None,
        after_config=None,
    ):
        """
        :param count: number of nodes to add
        :param ec2_user_data:
        :param dc_idx: datacenter index, used as an index for self.datacenter list
        :param instance_type: type of instance to use, can override what's defined in configuration
        :param image_id: image ID to use, can override what's defined in configuration
        :param after_config: Optional callback function to configure node after installation but before startup.
                               Called with (node: BaseNode) -> None. Executed in node_setup() after config_setup().
        :return: list of Nodes
        """
        raise NotImplementedError("Derived class must implement 'add_nodes' method!")

    def prepare_user_data(self, enable_auto_bootstrap=False):
        user_data_format_version = "3"

        # Using pre-built images, hence read the format version from configuration
        if self.params.get("use_preinstalled_scylla"):
            if self.node_type == "scylla-db":
                user_data_format_version = self.params.get("user_data_format_version") or user_data_format_version
            elif self.node_type == "oracle-db":
                user_data_format_version = (
                    self.params.get("oracle_user_data_format_version") or user_data_format_version
                )

        agent_config = self.params.get("agent")
        supported_node_types = ("scylla-db", "loader", "monitor")
        user_data_builder = ScyllaUserDataBuilder(
            cluster_name=self.name,
            bootstrap=enable_auto_bootstrap,
            user_data_format_version=user_data_format_version,
            params=self.params,
            syslog_host_port=self.test_config.get_logging_service_host_port(),
            test_config=self.test_config,
            install_docker=self.node_type == "loader",
            install_agent=(agent_config.enabled and self.node_type in supported_node_types),
            disable_kexec_handover=self.node_type in ("scylla-db", "oracle-db"),
        )
        return user_data_builder.to_string()

    def get_node_private_ips(self):
        return [node.private_ip_address for node in self.nodes]

    def get_node_public_ips(self):
        return [node.public_ip_address for node in self.nodes if node.public_ip_address]

    def get_node_cql_ips(self, nodes: list[BaseNode] | None = None):
        nodes = nodes if nodes else self.nodes
        return [node.cql_address for node in nodes]

    def get_node_database_errors(self):
        errors = {}
        for node in self.nodes:
            node_errors = list(node.follow_system_log(start_from_beginning=True))
            if node_errors:
                errors.update({node.name: node_errors})
        return errors

    def destroy(self):
        self.log.info("Destroy nodes")
        for node in self.nodes:
            node.destroy()

    def terminate_node(self, node: BaseNode, scylla_shards: int | None = None) -> None:
        # NOTE: BaseNode.scylla_shards uses SSH commands to get actual numbers which is not possible on a dead node.
        #       In such cases, a caller needs to get the number of shards before the node dies and provide it.
        if node.ip_address not in self.dead_nodes_ip_address_list:
            self.dead_nodes_list.append(
                DeadNode(
                    name=node.name,
                    public_ip=node.public_ip_address,
                    private_ip=node.private_ip_address,
                    ipv6_ip=node.ipv6_ip_address if self.test_config.IP_SSH_CONNECTIONS == "ipv6" else "",
                    ip_address=node.ip_address,
                    shards=node.scylla_shards if scylla_shards is None else scylla_shards,
                    termination_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f"),
                    terminated_by_nemesis=node.running_nemesis,
                )
            )
        if node in self.nodes:
            self.nodes.remove(node)
        collector_class = {"loader": LoaderLogCollector, "monitor": MonitorLogCollector}.get(
            node.node_type, ScyllaLogCollector
        )
        try:
            # local_search_path: pick up what SCT saved locally without SSH, like console_output.log.
            # collect_node_logs: the inactive-node scan of collect_logs() would copy those files a second time.
            log_links = collector_class(
                [node],
                test_id=self.test_config.test_id(),
                storage_dir=os.path.join(self.logdir, "collected_logs"),
                params=self.params,
                cluster_log_type=node.name,
            ).collect_node_logs(local_search_path=node.logdir)
            if log_links:
                self.test_config.argus_client().submit_sct_logs([LogLink(log_name=node.name, log_link=log_links[0])])
            else:
                self.log.warning("No logs were collected for node %s", node.name)
        except Exception as exc:  # noqa: BLE001
            self.log.error("Failed to collect logs for node %s: %s", node.name, exc)
        with DbNodeLogger(self.nodes, "terminate node", target_node=node):
            node.destroy()

    def get_db_auth(self):
        if self.params.get("use_ldap") and TestConfig().LDAP_USERS_ON_SCYLLA:
            user = LDAP_USERS[0]
            password = LDAP_PASSWORD
        else:
            user = self.params.get("authenticator_user")
            password = self.params.get("authenticator_password")
            # default password of Role cassandra is `cassandra`, the weak password isn't allowed in MS-AD.
            if self.added_password_suffix:
                password = self.params.get("authenticator_password") + DEFAULT_PWD_SUFFIX
        return (user, password) if user and password else None

    def write_node_public_ip_file(self):
        public_ip_file_path = os.path.join(self.logdir, "public_ips")
        with open(public_ip_file_path, "w", encoding="utf-8") as public_ip_file:
            public_ip_file.write("%s" % "\n".join(self.get_node_public_ips()))
            public_ip_file.write("\n")

    def write_node_private_ip_file(self):
        private_ip_file_path = os.path.join(self.logdir, "private_ips")
        with open(private_ip_file_path, "w", encoding="utf-8") as private_ip_file:
            private_ip_file.write("%s" % "\n".join(self.get_node_private_ips()))
            private_ip_file.write("\n")

    def set_keep_alive_on_failure(self):
        for node in self.nodes:
            if hasattr(node, "set_keep_alive"):
                node.set_keep_alive()

    def get_node_by_ip(self, node_ip, datacenter=None):
        full_node_ip = f"{datacenter}.{node_ip}" if datacenter else node_ip
        for node in self.nodes:
            region_ip = f"{node.datacenter}.{node.ip_address}" if datacenter else node.ip_address
            if region_ip == full_node_ip:
                return node
        return None

    @staticmethod
    def create_ssl_context(keyfile: str, certfile: str, truststore: str):
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ssl_context.load_cert_chain(certfile=certfile, keyfile=keyfile)
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        ssl_context.load_verify_locations(cafile=truststore)
        return ssl_context

    def _create_session(
        self,
        node,
        keyspace,
        user,
        password,
        compression,
        protocol_version,
        load_balancing_policy=None,
        port=None,  # noqa: PLR0913
        ssl_context=None,
        node_ips=None,
        connect_timeout=None,
        verbose=True,
    ):
        if not port:
            port = node.CQL_PORT

        if protocol_version is None:
            protocol_version = 3

        if user is None and password is None:
            credentials = self.get_db_auth()
            user, password = credentials if credentials else (None, None)

        if user is not None:
            auth_provider = PlainTextAuthProvider(username=user, password=password)
        else:
            auth_provider = None

        if ssl_context is None and self.params.get("client_encrypt"):
            if "db" in node.node_type:
                cert_name, key_name = TLSAssets.DB_CERT, TLSAssets.DB_KEY
            else:
                cert_name, key_name = TLSAssets.CLIENT_CERT, TLSAssets.CLIENT_KEY
            ssl_context = self.create_ssl_context(
                keyfile=node.ssl_conf_dir / key_name, certfile=node.ssl_conf_dir / cert_name, truststore=CA_CERT_FILE
            )
        self.log.debug("ssl_context: %s", str(ssl_context))

        kwargs = dict(contact_points=node_ips, port=port, ssl_context=ssl_context)
        if node.ip_ssh_connections == "public":
            kwargs["allow_control_connection_query_fallback"] = ControlConnectionQueryFallback.SkipPoolCreation
        elif self.params.get("use_zero_nodes"):
            kwargs["allow_control_connection_query_fallback"] = ControlConnectionQueryFallback.Fallback
        cluster_driver = ClusterDriver(
            auth_provider=auth_provider,
            compression=compression,
            protocol_version=protocol_version,
            load_balancing_policy=load_balancing_policy,
            default_retry_policy=FlakyRetryPolicy(),
            connect_timeout=connect_timeout,
            **kwargs,
        )
        session = cluster_driver.connect()

        # temporarily increase client-side timeout to 1m to determine
        # if the cluster is simply responding slowly to requests
        session.default_timeout = 60.0

        if keyspace is not None:
            session.set_keyspace(keyspace)

        # override driver default consistency level of LOCAL_QUORUM
        session.default_consistency_level = ConsistencyLevel.ONE

        return ScyllaCQLSession(session, cluster_driver, verbose)

    def get_load_balancing_policy(
        self, whitelist_nodes: Optional[list[BaseNode]] = None
    ) -> tuple[LoadBalancingPolicy, list[str | None]]:
        """
        Determines and returns the appropriate load balancing policy along with the list of node IPs.

        This method selects a load balancing policy based on the cluster configuration and the provided
        whitelist of nodes. By default, it uses the `WhiteListRoundRobinPolicy` with the IPs of the nodes
        in the cluster. If the cluster is configured with multiple racks/availability zones and the
        "rack_aware_loader" parameter is enabled, it switches to the `RackAwareRoundRobinPolicy`.

        Args:
            whitelist_nodes (list[BaseNode], optional): A list of nodes to be included in the load balancing
                policy. If not provided, all nodes in the cluster are used.

        Returns:
            tuple[LoadBalancingPolicy, list[str | None]]: A tuple containing:
                - The selected load balancing policy (`WhiteListRoundRobinPolicy` or `RackAwareRoundRobinPolicy`).
                - A list of node IPs used in the policy.

        Notes:
            - The `RackAwareRoundRobinPolicy` is used only if:
                1. The "rack_aware_loader" parameter is enabled.
                2. The cluster has more than one rack/availability zone.
            - The `RackAwareRoundRobinPolicy` is configured based on the rack and datacenter of the first
              loader node in the cluster.
            - The `whitelist_nodes` parameter is typically used by nemeses that pass a list of alive nodes.
        """
        node_ips = self.get_node_cql_ips(nodes=whitelist_nodes if whitelist_nodes else self.nodes)
        wlrr = WhiteListRoundRobinPolicy(node_ips)
        if self.params.get("rack_aware_loader") and self.racks_count > 1:
            # - if there are multiple rack/AZs configured, we'll try to configue RackAwareRoundRobinPolicy
            # - if there is only one rack configured, we'll use WhiteListRoundRobinPolicy

            # - The only nemeses, that pass 'whitelist_nodes', are 'disrupt_refuse_connection_with_'.
            # The whitelist_nodes keeps the alive nodes.
            loader = self.nodes[0].test_config.tester_obj().loaders.nodes[0]
            loader_rack = loader.node_rack
            loader_dc = loader.datacenter
            datacenter_name_per_region = self.get_datacenter_name_per_region(db_nodes=self.nodes)
            datacenter_name = datacenter_name_per_region.get(loader_dc) if datacenter_name_per_region else loader_dc
            wlrr = RackAwareRoundRobinPolicy(local_dc=datacenter_name, local_rack=loader_rack)
            LOGGER.debug(
                "Using RackAwareRoundRobinPolicy. Loader rack: %s. Loader datacenter: %s. Node IPs: %s",
                loader_rack,
                loader_dc,
                node_ips,
            )
        return wlrr, node_ips

    def cql_connection(
        self,
        node,
        keyspace=None,
        user=None,
        password=None,
        compression=True,
        protocol_version=None,
        port=None,
        ssl_context=None,
        connect_timeout=100,
        verbose=True,
        whitelist_nodes: list[BaseNode] | None = None,
    ):
        """
        Establishes a CQL connection to a specified node in the cluster.

        Args:
            node (BaseNode): The target node to connect to.
            keyspace (str, optional): The keyspace to use for the connection. Defaults to None.
            user (str, optional): The username for authentication. Defaults to None.
            password (str, optional): The password for authentication. Defaults to None.
            compression (bool, optional): Whether to enable compression for the connection. Defaults to True.
            protocol_version (int, optional): The CQL protocol version to use. Defaults to None.
            port (int, optional): The port to connect to. Defaults to None.
            ssl_context (ssl.SSLContext, optional): The SSL context for secure connections. Defaults to None.
            connect_timeout (int, optional): The timeout for establishing the connection, in seconds. Defaults to 100.
            verbose (bool, optional): Whether to enable verbose logging. Defaults to True.
            whitelist_nodes (list[BaseNode] | None, optional): A list of nodes to use for the WhiteListRoundRobinPolicy. Defaults to None.

        Returns:
            Session: A CQL session object for interacting with the cluster.

        Notes:
            - If a connection bundle file is available in the parent cluster, it will be used for the connection.
            - If no connection bundle file is provided, the method will use the WhiteListRoundRobinPolicy with the specified nodes.
        """
        wlrr, node_ips = self.get_load_balancing_policy(whitelist_nodes=whitelist_nodes)
        return self._create_session(
            node=node,
            keyspace=keyspace,
            user=user,
            password=password,
            compression=compression,
            protocol_version=protocol_version,
            load_balancing_policy=wlrr,
            port=port,
            ssl_context=ssl_context,
            node_ips=node_ips,
            connect_timeout=connect_timeout,
            verbose=verbose,
        )

    def cql_connection_exclusive(
        self,
        node,
        keyspace=None,
        user=None,
        password=None,
        compression=True,
        protocol_version=None,
        port=None,
        ssl_context=None,
        connect_timeout=100,
        verbose=True,
    ):
        # Use WhiteListRoundRobinPolicy with a single node IP.
        # RackAwareRoundRobinPolicy is not applicable for exclusive node connections,
        # as it operates based on rack and datacenter, not individual nodes.
        node_ips = [node.cql_address]
        wlrr = WhiteListRoundRobinPolicy(node_ips)
        return self._create_session(
            node=node,
            keyspace=keyspace,
            user=user,
            password=password,
            compression=compression,
            protocol_version=protocol_version,
            load_balancing_policy=wlrr,
            port=port,
            ssl_context=ssl_context,
            node_ips=node_ips,
            connect_timeout=connect_timeout,
            verbose=verbose,
        )

    @retrying(n=30, sleep_time=10, allowed_exceptions=(NoHostAvailable, ConnectionShutdown, DriverException))
    def cql_connection_patient(
        self,
        node,
        keyspace=None,
        user=None,
        password=None,
        compression=True,
        protocol_version=None,
        port=None,
        ssl_context=None,
        connect_timeout=100,
        verbose=True,
        whitelist_nodes: list[BaseNode] | None = None,
    ):
        """
        Establishes a CQL connection to a specified node, retrying until successful or until the timeout is exceeded.

        Parameters:
        - node: The target node to connect to.
        - keyspace (str, optional): The keyspace to use for the connection. Defaults to None.
        - user (str, optional): The username for authentication. Defaults to None.
        - password (str, optional): The password for authentication. Defaults to None.
        - compression (bool, optional): Whether to enable compression for the connection. Defaults to True.
        - protocol_version (int, optional): The CQL protocol version to use. Defaults to None.
        - port (int, optional): The port to connect to. Defaults to None.
        - ssl_context (ssl.SSLContext, optional): The SSL context for secure connections. Defaults to None.
        - connect_timeout (int, optional): The maximum time (in seconds) to wait for a connection. Defaults to 100.
        - verbose (bool, optional): Whether to enable verbose logging. Defaults to True.
        - whitelist_nodes (list[BaseNode] | None, optional): A list of nodes for white-label round-robin load balancing. Defaults to None.

        Returns:
        - A connection object after successfully establishing a connection.

        Raises:
        - Exception: If the timeout is exceeded and a connection cannot be established.

        Note:
        - Retries up to 30 times with 10 second intervals to handle transient connection issues (up to 5 minutes)
        - Handles NoHostAvailable, ConnectionShutdown, and DriverException (e.g., bad file descriptor errors)
        - See: https://github.com/scylladb/python-driver/issues/614

        """
        kwargs = locals()
        del kwargs["self"]
        return self.cql_connection(**kwargs)

    @retrying(n=30, sleep_time=10, allowed_exceptions=(NoHostAvailable, ConnectionShutdown, DriverException))
    def cql_connection_patient_exclusive(
        self,
        node,
        keyspace=None,
        user=None,
        password=None,
        compression=True,
        protocol_version=None,
        port=None,
        ssl_context=None,
        connect_timeout=100,
        verbose=True,
    ):
        """
        Returns a connection after it stops throwing NoHostAvailables or ConnectionShutdown exceptions.

        This method establishes an exclusive connection to a single node with retry logic
        to handle transient connection failures, including the "Bad file descriptor" error.

        Note:
        - Retries up to 30 times with 10 second intervals to handle transient connection issues (up to 5 minutes)
        - Handles NoHostAvailable, ConnectionShutdown, and DriverException
        - See: https://github.com/scylladb/python-driver/issues/614

        If the maximum number of retries is exceeded, the exception is raised.
        """
        kwargs = locals()
        del kwargs["self"]
        return self.cql_connection_exclusive(**kwargs)

    def is_ks_rf_one(self, keyspace_name: str, node: BaseNode, **kwarg) -> bool:
        ks_rf = self.get_keyspace_info(keyspace_name, node)
        self.log.debug("%s replication_factors", set(ks_rf.replication_factors))
        return set(ks_rf.replication_factors) == {1}

    @staticmethod
    def _parse_cfstats_partitions(cfstats_output: str) -> dict[str, int]:
        """Map 'ks.table' to its 'Number of partitions (estimate)' from plain 'nodetool cfstats' output."""
        partitions = {}
        keyspace = table = None
        for line in map(str.strip, cfstats_output.splitlines()):
            if match := re.match(r"Keyspace\s*:\s*(.+)$", line):
                keyspace, table = match.group(1), None
            elif match := re.match(r"Table:\s*(.+)$", line):
                table = match.group(1)
            elif keyspace and table and (match := re.match(r"Number of partitions \(estimate\):\s*(\d+)", line)):
                partitions[f"{keyspace}.{table}"] = int(match.group(1))
        return partitions

    def get_non_system_ks_cf_with_tablets_list(
        self,
        db_node,
        filter_out_table_with_counter=False,
        filter_out_mv=False,
        filter_empty_tables=True,
        filter_func: Callable[..., bool] = None,
    ) -> List[str]:
        with self.cql_connection_patient(db_node, connect_timeout=600) as session:
            session.default_timeout = 60.0 * 5
            keyspaces = [
                row.keyspace_name for row in session.execute("select keyspace_name from system_schema.scylla_keyspaces")
            ]
            self.log.debug("Keyspaces with tablets enabled %s", keyspaces)

        return self.get_any_ks_cf_list(
            db_node,
            filter_out_table_with_counter=filter_out_table_with_counter,
            filter_out_mv=filter_out_mv,
            filter_empty_tables=filter_empty_tables,
            filter_out_system=True,
            filter_out_cdc_log_tables=True,
            filter_by_keyspace=keyspaces,
            filter_func=filter_func,
            filter_out_paxos_tables=True,
        )

    def get_non_system_ks_cf_list(
        self,
        db_node,
        filter_out_table_with_counter=False,
        filter_out_mv=False,
        filter_empty_tables=True,
        filter_by_keyspace: list = None,
        filter_func: Callable[..., bool] = None,
        filter_out_paxos_tables: bool = True,
    ) -> List[str]:
        return self.get_any_ks_cf_list(
            db_node,
            filter_out_table_with_counter=filter_out_table_with_counter,
            filter_out_mv=filter_out_mv,
            filter_empty_tables=filter_empty_tables,
            filter_out_system=True,
            filter_out_cdc_log_tables=True,
            filter_by_keyspace=filter_by_keyspace,
            filter_func=filter_func,
            filter_out_paxos_tables=filter_out_paxos_tables,
        )

    def get_any_ks_cf_list(
        self,
        db_node,
        filter_out_table_with_counter=False,
        filter_out_mv=False,
        filter_empty_tables=True,
        filter_out_system=False,
        filter_out_cdc_log_tables=False,
        filter_by_keyspace: list = None,
        filter_func: Callable[..., bool] = None,
        filter_out_paxos_tables: bool = False,
    ) -> List[str]:
        regular_column_names = ["keyspace_name", "table_name"]
        materialized_view_column_names = ["keyspace_name", "view_name"]
        regular_table_names, materialized_view_table_names = set(), set()
        where_clause = ""

        if filter_by_keyspace:
            where_clause = ", ".join([f"'{ks}'" for ks in filter_by_keyspace])
            where_clause = f" WHERE keyspace_name in ({where_clause})"

        def execute_cmd(cql_session, entity_type):
            result = set()
            counter_tables = set()
            is_column_type = entity_type == "column"
            column_names = regular_column_names
            if is_column_type:
                cmd = f"SELECT {column_names[0]}, {column_names[1]}, type FROM system_schema.columns{where_clause}"
            elif entity_type == "view":
                column_names = materialized_view_column_names
                cmd = f"SELECT {column_names[0]}, {column_names[1]} FROM system_schema.views{where_clause}"
            else:
                raise ValueError(f"The following value '{entity_type}' not supported")

            cql_session.default_fetch_size = 1000
            cql_session.default_timeout = 60.0 * 5
            cql_session.default_consistency_level = ConsistencyLevel.ONE
            execute_result = cql_session.execute_async(cmd)
            fetcher = PageFetcher(execute_result).request_all(timeout=120)
            current_rows = fetcher.all_data()

            for row in current_rows:
                table_name = f"{getattr(row, column_names[0])}.{getattr(row, column_names[1])}"
                if filter_out_paxos_tables and getattr(row, column_names[1]).endswith("$paxos"):
                    continue

                if filter_out_system and is_system_keyspace(getattr(row, column_names[0])):
                    continue

                if is_column_type and (filter_out_table_with_counter and "counter" in row.type):
                    counter_tables.add(table_name)
                    continue

                if filter_out_cdc_log_tables and getattr(row, column_names[1]).endswith(
                    cdc.options.CDC_LOGTABLE_SUFFIX
                ):
                    continue

                if filter_func is not None:
                    if filter_func(
                        keyspace_name=getattr(row, column_names[0]),
                        node=db_node,
                        table_name=getattr(row, column_names[1]),
                    ):
                        continue

                result.add(table_name)

            if is_column_type and filter_empty_tables:
                # one cfstats for all tables, not one SSH call per table (5000 tables) or per keyspace (1000 keyspaces)
                try:
                    self.log.debug(f"Getting partition estimates of {len(result)} tables")
                    res = db_node.run_nodetool(
                        sub_cmd="cfstats",
                        # covers all tables of the node: up to 96 s measured for 5000 tables on 16 shards
                        timeout=max(300, 0.1 * len(result)),
                        warning_event_on_exception=(
                            Failure,
                            UnexpectedExit,
                            Libssh2_UnexpectedExit,
                        ),
                        publish_event=False,
                        retry=3,
                        verbose=False,
                    )
                    partitions = self._parse_cfstats_partitions(res.stdout)
                    if not partitions:
                        raise ValueError("no partition estimates in cfstats output")
                    result = {table_name for table_name in result if partitions.get(table_name)}
                except Exception as exc:  # noqa: BLE001
                    # the filter is best-effort: an empty list would skip or break the callers
                    self.log.warning(
                        f"Failed to get partition estimates, empty tables are not filtered out. Error: {exc}"
                    )

            if filter_func is not None:
                self.get_keyspace_info.cache_clear()
            result = result - counter_tables
            return result

        with self.cql_connection_patient(db_node, connect_timeout=600) as session:
            regular_table_names = execute_cmd(cql_session=session, entity_type="column")
            if regular_table_names and filter_out_mv:
                materialized_view_table_names = execute_cmd(cql_session=session, entity_type="view")
        if not regular_table_names:
            return []

        ks_cf_list = list(regular_table_names - materialized_view_table_names)
        ks_cf_list = [".".join([cql_quote_if_needed(v) for v in ks_cf.split(".", maxsplit=1)]) for ks_cf in ks_cf_list]
        return ks_cf_list

    def is_table_has_data(self, session, table_name: str) -> (bool, Optional[Exception]):
        """
        Return True if `table_name` has data in it.
        Checking if a result page with any data is received.
        """
        try:
            result = session.execute(SimpleStatement(f"SELECT * FROM {table_name}", fetch_size=10))
            return result and bool(len(result.one())), None

        except Exception as exc:  # noqa: BLE001
            self.log.warning(f"Failed to get rows from {table_name} table. Error: {exc}")
            return False, exc

    def get_all_tables_with_cdc(self, db_node: BaseNode) -> List[str]:
        """Return list of all tables with enabled cdc feature

        Get all non system keyspaces and tables and return
        list of keyspace.table with enable cdc feature
        :param db_node: [description]
        :type db_node: BaseNode
        :returns: [description]
        :rtype: {List[str]}
        """
        all_ks_cf = self.get_any_ks_cf_list(db_node, filter_out_system=True, filter_out_mv=True)
        self.log.debug(all_ks_cf)
        ks_tables_with_cdc = [
            ks_cf_cdc[: -len(cdc.options.CDC_LOGTABLE_SUFFIX)]
            for ks_cf_cdc in all_ks_cf
            if ks_cf_cdc.endswith(cdc.options.CDC_LOGTABLE_SUFFIX)
        ]
        self.log.debug(ks_tables_with_cdc)

        return ks_tables_with_cdc

    def get_all_tables_with_twcs(self, db_node: BaseNode) -> List[Dict[str, Union[Dict[str, Any], int, str]]]:
        """Get list of keyspace.table with TWCS
        example of returning dict: {
            "name": ks.test,
            "compaction": {"class": "TimeWindowCompactionStrategy",
                            "compaction_window_size": 1,
                            "compaction_window_unit": "MINUTES"},
            "gc": 100,
            "dttl": 100,
            }
        """
        all_ks_cf = self.get_any_ks_cf_list(db_node, filter_out_system=True, filter_out_mv=True)
        self.log.debug("Found user's tables: %s", all_ks_cf)
        twcs_tables_list = []
        twcs_query_search = (
            "SELECT default_time_to_live as dttl, gc_grace_seconds as gc, compaction from system_schema.tables\
                             WHERE keyspace_name='{ks}' and table_name='{cf}'"
        )

        with self.cql_connection_patient(db_node) as session:
            for ks_cf in all_ks_cf:
                ks, cf = ks_cf.split(".")
                result = session.execute(twcs_query_search.format(ks=ks, cf=cf))

                if result and result[0].compaction["class"] == "TimeWindowCompactionStrategy":
                    twcs_tables_list.append(
                        {
                            "name": ks_cf,
                            "compaction": dict(result[0].compaction),
                            "gc": result[0].gc,
                            "dttl": result[0].dttl,
                        }
                    )

        return twcs_tables_list

    def run_node_benchmarks(self):
        if not self.params.get("run_db_node_benchmarks") or not self.nodes:
            return
        if "db-cluster" not in self.name:
            return
        try:
            self.node_benchmark_manager.add_nodes(self.data_nodes)
            self.node_benchmark_manager.install_benchmark_tools()
            self.node_benchmark_manager.run_benchmarks()
        except Exception as ex:  # noqa: BLE001
            self.log.error("Failed to run node benchmarks: %s", ex)

    def get_node_benchmarks_results(self):
        if not self.params.get("run_db_node_benchmarks") or not self.nodes:
            return None

        return self.node_benchmark_manager.comparison

    @property
    def cluster_backend(self):
        return self.params.get("cluster_backend")


class NodeSetupFailed(Exception):
    def __init__(self, node, error_msg, traceback_str=""):
        super().__init__(error_msg)
        self.node = node
        self.error_msg = error_msg
        self.traceback_str = "\n" + traceback_str if traceback_str else ""

    def __str__(self):
        return f"[{self.node}] NodeSetupFailed: {self.error_msg}{self.traceback_str}"

    def __repr__(self):
        return self.__str__()


def ensure_docker_version(node: BaseNode) -> None:
    """Preflight: the node runs Docker Engine at DOCKER_MIN_VERSION or newer.

    SCT never upgrades Docker: on a shared host that restarts the daemon under other jobs' containers. A too old one
    fails the setup, naming both versions, so the host owner can act. The server is asked as the SSH user, the way the
    run uses it, so a stopped Docker or a user outside the `docker` group fails here too.
    """
    client = node.remoter.run("docker --version", ignore_status=True)
    if client.failed:
        raise NodeSetupFailed(node=node, error_msg="Docker is not installed")
    if "podman" in client.stdout.lower():
        raise NodeSetupFailed(node=node, error_msg="`docker` is the Podman shim, SCT needs Docker Engine")
    server = node.remoter.run("docker version --format '{{.Server.Version}}'", ignore_status=True)
    found = server.stdout.strip()
    # An empty version: the client talks to no server, e.g. a docker context pointing elsewhere
    if server.failed or not found:
        raise NodeSetupFailed(node=node, error_msg=DOCKER_UNUSABLE)
    if tuple(int(part) for part in re.findall(r"\d+", found)[:2]) >= DOCKER_MIN_VERSION:
        return
    needed = ".".join(map(str, DOCKER_MIN_VERSION))
    raise NodeSetupFailed(node=node, error_msg=f"Docker {found} is older than {needed}, upgrade it on the host")


def ensure_docker_free_space(node: BaseNode, min_free_gb: int) -> None:
    """Fail before the first image pull when the node's Docker image store can't take the run's images.

    Images no container uses are removed first. Setup fails only if the space is still short, naming the store and both
    sizes, instead of a pull failing mid-test with "no space left on device".
    """
    if not min_free_gb:
        return
    # ponytail: assumes containerd's default root; a host with a custom `root` in containerd's config is measured wrong
    store = node.remoter.sudo(shell_script_cmd(DOCKER_IMAGE_STORE_PROBE, quote="'"), verbose=False).stdout.split()[-1]

    def free_gb() -> int:
        # No pipe: a df failure (e.g. a missing store) fails the run with df's own error
        return int(node.remoter.run(f"df --output=avail -BG {store}", verbose=False).stdout.split()[-1].rstrip("G"))

    if (free := free_gb()) >= min_free_gb:
        return
    node.log.warning("Only %sGB free in %s, removing images no container uses", free, store)
    node.remoter.sudo("docker image prune --all --force", ignore_status=True)
    if (free := free_gb()) < min_free_gb:
        raise NodeSetupFailed(
            node=node,
            error_msg=f"Docker image store {store} has {free}GB free, the run needs {min_free_gb}GB "
            "(docker_min_free_space_gb_loader/_monitor)",
        )


@dataclass
class _DockerHostCheck:
    lock: threading.Lock = field(default_factory=threading.Lock)
    # The Docker roles (loader, monitor) this run has on the host, registered before any role's setup starts
    roles: set[str] = field(default_factory=set)
    checked: bool = False


# Hosts of this run, by private address. A host with several roles (a lab host that is both loader and monitor) is
# checked once, by the first role to reach it, against the sum of all its roles' space, before either role pulls.
_DOCKER_HOST_CHECKS: dict[str, _DockerHostCheck] = {}


def register_docker_host_role(address: str, role: str) -> None:
    """Record that this run uses the host at `address` as a loader or monitor, for its Docker preflight."""
    _DOCKER_HOST_CHECKS.setdefault(address, _DockerHostCheck()).roles.add(role)


def docker_host_preflight(node: BaseNode, params, role: str) -> None:
    """Preflight of the Docker a loader or monitor runs on: version, then free space for the images of every role the
    host has in this run.
    """
    host = _DOCKER_HOST_CHECKS.setdefault(node.private_ip_address, _DockerHostCheck())
    with host.lock:
        if host.checked:
            return
        ensure_docker_version(node)
        min_free_gb = sum(params.get(f"docker_min_free_space_gb_{each}") or 0 for each in host.roles | {role})
        ensure_docker_free_space(node, min_free_gb)
        host.checked = True


def ensure_monitoring_ports_free(node: BaseNode) -> None:
    """Preflight: the monitoring stack's ports are free on the monitor host.

    A taken port fails the setup naming the port and what holds it, before any container starts. Lab host owners keep
    these ports free (e.g. Fedora's Cockpit, on 9090, is disabled on lab hosts).
    """
    taken = {}
    for line in node.remoter.sudo("ss -Hltnp", verbose=False).stdout.splitlines():
        fields = line.split()
        port = int(fields[3].rsplit(":", 1)[1])
        if service := MONITORING_STACK_PORTS.get(port):
            taken.setdefault(port, f"{port} ({service}) is held by {fields[5] if len(fields) > 5 else 'a process'}")
    if taken:
        raise NodeSetupFailed(node=node, error_msg=f"Monitoring stack ports are taken: {'; '.join(taken.values())}")


class NodeSetupTimeout(Exception):
    pass


class NodeSetupAborted(NodeSetupTimeout):
    """Cluster setup stopped waiting for its nodes because the test was killed or setUp failed.

    A NodeSetupTimeout, so the handlers that clean up half-added nodes on a timeout run for it too.
    """


def _drain_queued_failures(task_queue: queue.Queue) -> list[tuple]:
    """Pop every result already waiting on `task_queue` and return the failed ones."""
    failures = []
    while True:
        try:
            node, exception_details = task_queue.get_nowait()
        except queue.Empty:
            return failures
        if exception_details:
            failures.append((node, exception_details))


def _report_dc_and_rack_to_argus(node: BaseNode) -> None:
    """Report the datacenter and the rack name of `node` to Argus. A failure is logged and not raised."""
    try:
        node.update_rack_info_in_argus(node.datacenter, node.node_rack)
    except Exception:  # noqa: BLE001
        LOGGER.warning("Failure setting dc/rack information for %s in Argus.", node)
        LOGGER.debug("Exception details:\n", exc_info=True)


def _check_db_nodes_up_and_normal(cl_inst: "BaseScyllaCluster", node_list: list[BaseNode], timeout) -> None:
    """Check that the DB nodes in `node_list` are UN with the same raft mode, then report their dc and rack to Argus."""
    validate_same_raft_mode(node_list)
    cl_inst.wait_for_nodes_up_and_normal(nodes=node_list, verification_node=node_list[0], timeout=timeout)
    try:
        cl_inst.read_dc_and_rack_names(nodes=node_list, verification_node=node_list[0])
    except Exception:  # noqa: BLE001
        LOGGER.warning("Failure reading dc/rack names from nodetool status of %s.", node_list[0])
        LOGGER.debug("Exception details:\n", exc_info=True)
    cl_inst.run_func_parallel(func=_report_dc_and_rack_to_argus, node_list=node_list)


def wait_for_init_wrap(method):
    """
    Wraps wait_for_init class method.
    Run setup of nodes simultaneously and wait for all the setups finished.
    Raise exception if setup failed or timeout expired.
    """

    @wraps(method)
    def wrapper(*args, **kwargs):
        cl_inst = args[0]
        LOGGER.debug("Class instance: %s", cl_inst)
        LOGGER.debug("Method kwargs: %s", kwargs)

        # fail wait_for_init in case of *Startup failed* message in SYSTEM_ERROR_EVENTS, can be overwritten
        default_critical_events = [
            {"event": type(event), "regex": r".*Startup failed.*"} for event in SYSTEM_ERROR_EVENTS
        ]
        critical_events = kwargs.pop("critical_node_setup_events", default_critical_events)
        node_list = kwargs.get("node_list", None) or cl_inst.nodes
        timeout = kwargs.get("timeout", None)
        # remove all arguments which are not supported by BaseScyllaCluster.node_setup method
        setup_kwargs = {
            k: v for k, v in kwargs.items() if k not in ["node_list", "check_node_health", "wait_for_db_logs"]
        }

        setup_queue, setup_results = queue.Queue(), []
        startup_queue, startup_results = queue.Queue(), []

        @raise_event_on_failure
        def node_setup(_node: BaseNode, task_queue: queue.Queue):
            exception_details = None
            try:
                cl_inst.node_setup(_node, **setup_kwargs)
                # a reused node's setup leaves scylla.yaml as the last run wrote it, with all of that run's seeds
                if isinstance(cl_inst, BaseScyllaCluster) and not TestConfig.REUSE_CLUSTER:
                    cl_inst.validate_seeds_on_node(_node)
            except Exception as ex:  # noqa: BLE001
                exception_details = (str(ex), traceback.format_exc())
            try:
                _node.update_shards_in_argus()
                LOGGER.info("DC: %s | Rack: %s", _node.datacenter, _node.node_rack)
                _node.update_rack_info_in_argus(_node.datacenter, _node.node_rack)
            except Exception:  # noqa: BLE001
                LOGGER.warning("Failure settings shards for node %s in Argus.", _node)
                LOGGER.debug("Exception details:\n", exc_info=True)
            task_queue.put((_node, exception_details))
            task_queue.task_done()

        @raise_event_on_failure
        def node_startup(_node: BaseNode, task_queue: queue.Queue):
            exception_details = None
            try:
                cl_inst.node_startup(_node, **setup_kwargs)
                if isinstance(cl_inst, BaseScyllaCluster):
                    validate_raft_on_node(_node)
            except Exception as ex:  # noqa: BLE001
                exception_details = (str(ex), traceback.format_exc())
            task_queue.put((_node, exception_details))
            task_queue.task_done()

        def raise_if_cluster_setup_stopped(ready: int):
            if TestConfig.STOP_CLUSTER_SETUP.is_set():
                msg = "Stopped waiting for node(-s) setup/startup (%d/%d): cluster setup was stopped" % (
                    ready,
                    len(node_list),
                )
                cl_inst.log.warning(msg)
                raise NodeSetupAborted(msg)

        def verify_node_setup_or_startup(start_time, task_queue: queue.Queue, results: list):
            time_elapsed = time.perf_counter() - start_time
            try:
                node, setup_exception = task_queue.get(block=True, timeout=5)
                if setup_exception:
                    # nodes usually fail together on a shared cause, and only the first result off
                    # the queue is ever reported - log whatever else already failed so the shared
                    # cause is visible instead of looking like a single-node problem
                    for other_node, other_exception in _drain_queued_failures(task_queue):
                        cl_inst.log.error("Node %s also failed setup/startup: %s", other_node, other_exception[0])
                    raise NodeSetupFailed(node=node, error_msg=setup_exception[0], traceback_str=setup_exception[1])
                results.append(node)
                cl_inst.log.info(
                    "(%d/%d) nodes ready, node %s. Time elapsed: %d s",
                    len(results),
                    len(node_list),
                    str(node),
                    int(time_elapsed),
                )
            except queue.Empty:
                pass
            raise_if_cluster_setup_stopped(len(results))
            if timeout and time_elapsed > timeout:
                msg = "TIMEOUT [%d s]: Waiting for node(-s) setup/startup(%d/%d) expired!" % (
                    timeout,
                    len(results),
                    len(node_list),
                )
                cl_inst.log.error(msg)
                raise NodeSetupTimeout(msg)

        @contextmanager
        def critical_node_setup_events():
            for critical_event in critical_events:
                event_obj = critical_event["event"]()
                critical_event["default_severity"] = max_severity(event_obj).name
                rule_pattern = []
                for key in (event_obj.base, event_obj.type, event_obj.subtype):
                    if key:
                        rule_pattern.append(key)
                critical_event["rule_pattern"] = ".".join(rule_pattern)

            add_severity_limit_rules([f"{e['rule_pattern']}=CRITICAL" for e in critical_events])

            with ExitStack() as stack:
                for critical_event in critical_events:
                    stack.enter_context(
                        EventsSeverityChangerFilter(
                            new_severity=Severity.CRITICAL,
                            event_class=critical_event["event"],
                            regex=critical_event["regex"],
                        )
                    )
                yield

            add_severity_limit_rules([f"{e['rule_pattern']}={e['default_severity']}" for e in critical_events])

        start_time = time.perf_counter()

        if isinstance(cl_inst, BaseScyllaCluster):
            # Update installed scylla before node setup, scylla server will be start at the end of node_setup
            cl_inst.update_db_binary(node_list, start_service=False)
            cl_inst.update_db_packages(node_list, start_service=False)

        with critical_node_setup_events():
            start_time = time.perf_counter()
            # setup in parallel
            for node in node_list:
                current_setup_thread = threading.Thread(target=node_setup, args=(node, setup_queue), daemon=True)
                current_setup_thread.start()
            while len(setup_results) != len(node_list):
                verify_node_setup_or_startup(start_time, setup_queue, setup_results)
            # startup
            for started, node in enumerate(node_list):
                if cl_inst.parallel_startup:
                    threading.Thread(target=node_startup, args=(node, startup_queue), daemon=True).start()
                else:
                    raise_if_cluster_setup_stopped(started)
                    node_startup(node, startup_queue)
            while len(startup_results) != len(node_list):
                verify_node_setup_or_startup(start_time, startup_queue, startup_results)
            # Check DB nodes for UN
            if isinstance(cl_inst, BaseScyllaCluster):
                _check_db_nodes_up_and_normal(cl_inst, node_list, timeout)
            else:
                # A node of another cluster type takes its rack name from the tester, which asks the DB cluster
                # on every call, so these nodes are not asked all at once.
                for node in node_list:
                    _report_dc_and_rack_to_argus(node)

        time_elapsed = time.perf_counter() - start_time
        cl_inst.log.debug("TestConfig duration -> %s s", int(time_elapsed))

        method(*args, **kwargs)

    return wrapper


class ClusterNodesNotReady(Exception):
    pass


# cap of the threads that check the nodes of a cluster at the same time, each thread opens its own SSH connection
NODES_CHECK_MAX_WORKERS = 50


def _check_nodes_in_parallel(check: Callable[[BaseNode], Any], nodes: list[BaseNode]) -> None:
    """Run `check(node)` for every node, on up to NODES_CHECK_MAX_WORKERS nodes at the same time.

    Raises the exception of the first failed node, in the order of `nodes`, the same one a serial loop
    would raise. Nodes after it may already be checked by then. The checks that did not start yet are
    cancelled, and the running ones are waited for.
    """
    if not nodes:
        return
    with ThreadPoolExecutor(
        max_workers=min(len(nodes), NODES_CHECK_MAX_WORKERS), thread_name_prefix="NodesCheck"
    ) as executor:
        list(executor.map(check, nodes))


class BaseScyllaCluster:
    name: str
    nodes: List[BaseNode]
    log: logging.Logger
    # Set by RaftFeature once the feature reads True; feature flags never turn off
    group0_limited_voters_enabled: bool = False

    def __init__(self, *args, **kwargs):
        self.nemesis_termination_event = threading.Event()
        self.nemesis = []
        self.nemesis_threads = []
        self.nemesis_count = 0
        self.kms_key_rotation_stop_event = threading.Event()
        self.kms_key_rotation_threads = []
        self.test_config = TestConfig()
        self._node_cycle = None
        self.vector_store_cluster = None
        self.params = kwargs.get("params", {})
        force_gossip = (self.params.get("append_scylla_yaml") or {}).get("force_gossip_topology_changes", False)
        self.parallel_node_operations = False if force_gossip else self.params.get("parallel_node_operations") or False
        super().__init__(*args, **kwargs)

    @property
    def data_nodes(self):
        return [node for node in self.nodes if not node._is_zero_token_node]

    @property
    def zero_nodes(self):
        return [node for node in self.nodes if node._is_zero_token_node]

    def get_node_ips_param(self, public_ip=True):
        if self.test_config.MIXED_CLUSTER:
            return "oracle_db_nodes_public_ip" if public_ip else "oracle_db_nodes_private_ip"
        return "db_nodes_public_ip" if public_ip else "db_nodes_private_ip"

    def get_scylla_args(self):
        args = (
            self.params.get("append_scylla_args_oracle")
            if self.name.find("oracle") > 0
            else self.params.get("append_scylla_args")
        )
        return self._append_minicloud_cpu_overcommit(self._append_minicloud_reserve_memory(args or ""))

    def _append_minicloud_reserve_memory(self, args: str) -> str:
        """Leave the guest OS room to breathe on a lightweight minicloud guest.

        Appended rather than configured, because append_scylla_args is one flat string: a
        minicloud overlay that set it would replace whatever the test-case yaml put there,
        silently dropping the abort-on-* guards every run relies on.
        """
        if not is_minicloud_active(self.params):
            return args

        tokens = args.split()
        has_mem_arg = any(
            token in ("-m", "--memory", "--reserve-memory") or token.startswith(("--memory=", "--reserve-memory="))
            for token in tokens
        )
        if has_mem_arg:
            return args

        if not (reserve := scylla_reserve_memory(self.params)):
            return args

        self.log.info("minicloud: reserving %s of guest memory for the OS (--reserve-memory)", reserve)
        return f"{args} --reserve-memory {reserve}".strip()

    def _append_minicloud_cpu_overcommit(self, args: str) -> str:
        """Turn off reactor polling on minicloud guests, which share the host CPUs.

        A polling reactor burns CPU even when idle, starving other guests.
        Appended for the same reason as --reserve-memory.
        """
        if not is_minicloud_active(self.params) or not self.params.get("minicloud_scylla_overcommitted_cpu"):
            return args

        polling_flags = ("--idle-poll-time-us", "--poll-aio", "--overprovisioned")
        if any(token.split("=", 1)[0] in polling_flags for token in args.split()):
            return args

        self.log.info("minicloud: starting Scylla without reactor polling (--idle-poll-time-us 0 --poll-aio 0)")
        return f"{args} --idle-poll-time-us 0 --poll-aio 0".strip()

    def _drop_minicloud_scylla_memory_lock(self, node: BaseNode) -> None:
        """Start Scylla without --lock-memory on a minicloud guest that is not locked in the host.

        scylla_setup (and so every Scylla machine image) writes --lock-memory=1 to memory.conf,
        and with it Seastar prefaults all of its memory: every guest soon takes its whole RAM
        from the host. With minicloud_lock_guest_memory off, guests should only take the host
        RAM they touch. Developer mode does not turn the lock off; only memory.conf does.
        """
        if not is_minicloud_active(self.params) or self.params.get("minicloud_lock_guest_memory"):
            return
        node.log.info("minicloud: dropping --lock-memory from /etc/scylla.d/memory.conf")
        node.remoter.sudo(
            "sed -i 's/--lock-memory=1//' /etc/scylla.d/memory.conf",
            ignore_status=True,  # no memory.conf means nothing locks memory anyway
        )

    def get_rack_nodes(self, rack: int) -> list:
        return sorted([node for node in self.nodes if node.rack == rack], key=lambda n: n.name)

    @cached_property
    def parallel_startup(self):
        parallel_startup = False
        if self.parallel_node_operations:
            node = self.nodes[0]
            if node.is_enterprise:
                parallel_startup = ComparableScyllaVersion(node.scylla_version) >= "2024.2.0~dev"
            else:
                parallel_startup = ComparableScyllaVersion(node.scylla_version) >= "6.0.0"
        if parallel_startup:
            LOGGER.info("Starting nodes in parallel")
        else:
            LOGGER.info("Starting nodes sequentially")
            self.parallel_node_operations = False  # disable parallel operations regardless of test config

        return parallel_startup

    @cached_property
    def proposed_scylla_yaml(self) -> ScyllaYaml:
        """
        A scylla yaml that cluster imposes on nodes, it is calculated of the SCTConfiguration,
        and TestConfig is providing LDAP-related information
        """
        cluster_params_builder = ScyllaYamlClusterAttrBuilder(
            cluster_name=self.name,
            params=self.params,
            test_config=self.test_config,
            msldap_server_info=KeyStore().get_ldap_ms_ad_credentials(),
            ip_ssh_connections=self.ip_ssh_connections,
        )
        return ScyllaYaml(**cluster_params_builder.model_dump(exclude_unset=True, exclude_none=True))

    @property
    def racks(self) -> Set[int]:
        return {node.rack for node in self.nodes}

    def set_seeds(self, wait_for_timeout=300, first_only=False):
        seeds_selector = self.params.get("seeds_selector")
        seeds_num = self.params.get("seeds_num")

        seed_nodes_addresses = None
        if first_only:
            node = self.nodes[0]
            node.wait_ssh_up()
            seed_nodes_addresses = [node.scylla_listen_address]
        elif seeds_selector == "all":
            seed_nodes_addresses = [node.scylla_listen_address for node in self.nodes]
        elif self.test_config.REUSE_CLUSTER or self.params.get("db_type") == "cloud_scylla":
            node = self.nodes[0]
            node.wait_ssh_up()
            seed_nodes_addresses = wait.wait_for(
                self.read_seed_info_from_scylla_yaml,
                step=10,
                text="Waiting for seed read from scylla yaml",
                timeout=wait_for_timeout,
                throw_exc=True,
            )
        else:
            if seeds_selector == "random":
                selected_nodes = random.sample(self.nodes, seeds_num)
            # seeds_selector == 'first'
            else:
                selected_nodes = self.nodes[:seeds_num]

            seed_nodes_addresses = [node.scylla_listen_address for node in selected_nodes]

        for node in self.nodes:
            if node.scylla_listen_address in seed_nodes_addresses:
                node.set_seed_flag(True)

        assert seed_nodes_addresses, "We should have at least one selected seed by now"

    @property
    def seed_nodes_addresses(self):
        if self.nodes and self.nodes[0].use_dns_names:
            seed_nodes_addresses = [node.private_dns_name for node in self.nodes if node.is_seed]
        else:
            seed_nodes_addresses = [node.ip_address for node in self.nodes if node.is_seed]
        assert seed_nodes_addresses, "We should have at least one selected seed by now"
        return seed_nodes_addresses

    @property
    def seed_nodes(self):
        seed_nodes = [node for node in self.nodes if node.is_seed]
        assert seed_nodes, "We should have at least one selected seed by now"
        return seed_nodes

    @property
    def non_seed_nodes(self):
        return [node for node in self.nodes if not node.is_seed]

    def validate_seeds_on_node(self, node):
        """Check that the seeds in `node`'s scylla.yaml are this cluster's seed nodes.

        wait_for_init_wrap calls it in each node's setup thread, so the nodes are checked in parallel.
        """
        expected_seeds = set(self.seed_nodes_addresses)
        for ip in node.extract_seeds_from_scylla_yaml():
            assert ip in expected_seeds, (
                f"Wrong seed IP {ip} in the scylla.yaml on the {node.name} node. Expected {sorted(expected_seeds)}"
            )

    def _update_db_binary(self, new_scylla_bin, node_list, start_service=True):
        self.log.debug("User requested to update DB binary...")

        def update_scylla_bin(node):
            node.log.info("Updating DB binary")
            node.remoter.send_files(new_scylla_bin, "/tmp/scylla", verbose=True)

            # scylla binary is moved to different directory after relocation
            # check if the installed binary is the relocated one or not
            relocated_binary = "/opt/scylladb/libexec/scylla.bin"
            if node.file_exists(relocated_binary):
                binary_path = relocated_binary
            else:
                binary_path = "/usr/bin/scylla"

            self._wait_for_preinstalled_scylla(node)
            # replace the binary
            node.remoter.sudo(
                shell_script_cmd(f"""\
                cp -f {binary_path} {binary_path}.origin
                cp -f /tmp/scylla {binary_path}
                chown root:root {binary_path}
                chmod +x {binary_path}
            """)
            )

        def stop_scylla(node):
            node.stop_scylla(verify_down=True, verify_up=False)

        def start_scylla(node):
            node.start_scylla(verify_down=True, verify_up=True)

        start_time = time.time()

        # First, stop *all* non seed nodes
        self.run_func_parallel(func=stop_scylla, node_list=self.non_seed_nodes)
        # First, stop *all* seed nodes
        self.run_func_parallel(func=stop_scylla, node_list=self.seed_nodes)
        # Then, update bin only on requested nodes
        self.run_func_parallel(func=update_scylla_bin, node_list=node_list)
        if start_service:
            # Start all seed nodes
            self.run_func_parallel(func=start_scylla, node_list=self.seed_nodes)
            # Start all non seed nodes
            self.run_func_parallel(func=start_scylla, node_list=self.non_seed_nodes)

        time_elapsed = time.time() - start_time
        self.log.debug("Update DB binary duration -> %s s", int(time_elapsed))

    def _update_db_packages(self, new_scylla_bin, node_list, start_service=True):
        self.log.debug("User requested to update DB packages...")

        def check_package_suites_distro(node, extension):
            files_fit_extension = node.remoter.run(f"ls /tmp/scylla/*.{extension}", ignore_status=True, verbose=True)
            if not files_fit_extension.ok:
                TestFrameworkEvent(
                    source=self.__class__.__name__,
                    source_method="update_scylla_packages",
                    message="Did not get the right packages for this distro",
                    severity=Severity.CRITICAL,
                ).publish()

        def update_scylla_packages(node):
            node.log.info("Updating DB packages")
            node.remoter.run("mkdir -p /tmp/scylla")
            node.remoter.send_files(new_scylla_bin, "/tmp/scylla", verbose=True)

            self._wait_for_preinstalled_scylla(node)
            LOGGER.info("unzipping any tar.gz rpms")
            node.remoter.run("tar -xvf /tmp/scylla/*.tar.gz -C /tmp/scylla/", ignore_status=True, verbose=True)

            # replace the packages
            node.log.debug("Node distro is %s, will check the package suffix received", node.distro)
            if node.distro.is_rhel_like:
                check_package_suites_distro(node, "rpm")
                node.log.info("Installed RPMs before replacing with new RPM files")
                node.remoter.run("yum list installed | grep scylla", verbose=True)
                node.log.debug("Will replace the RPM files with the ones provided as a parameter to the test")
                node.remoter.sudo("rpm -URvh --replacefiles /tmp/scylla/*.rpm", ignore_status=False, verbose=True)
                node.log.info("Installed RPMs after replacing with new RPM files")
                node.remoter.run("yum list installed | grep scylla", verbose=True)
            elif node.distro.is_ubuntu:
                check_package_suites_distro(node, "deb")

                @retrying(
                    n=6,
                    sleep_time=10,
                    allowed_exceptions=(
                        UnexpectedExit,
                        Libssh2_UnexpectedExit,
                    ),
                )
                def dpkg_force_install():
                    node.remoter.sudo(
                        shell_script_cmd("yes Y | dpkg --force-depends -i /tmp/scylla/scylla*"),
                        ignore_status=False,
                        verbose=True,
                    )

                node.log.info("Installed .deb packages before replacing with new .DEB files")
                node.log.info(node.scylla_packages_installed)
                dpkg_force_install()
                node.log.info("Installed .deb packages after replacing with new .DEB files")
                node.log.info(node.scylla_packages_installed)

        def stop_scylla(node):
            node.remoter.sudo("systemctl stop scylla-server.service")
            wait.wait_for(func=lambda: not is_scylla_active(node), step=10, timeout=300)

        def start_scylla(node):
            node.remoter.sudo("systemctl start scylla-server.service")
            wait.wait_for(func=lambda: is_scylla_active(node), step=10, timeout=500)

        def is_scylla_active(node):
            return (
                node.remoter.run("systemctl is-active scylla-server.service", ignore_status=True).stdout.strip()
                == "active"
            )

        start_time = time.time()

        self.run_func_parallel(func=stop_scylla, node_list=node_list)
        self.run_func_parallel(func=update_scylla_packages, node_list=node_list)
        if start_service:
            self.run_func_parallel(func=start_scylla, node_list=node_list)

        time_elapsed = time.time() - start_time
        self.log.info("Update DB packages duration -> %s s", int(time_elapsed))

    def update_seed_provider(self):
        def _update_node_seed_provider(node):
            with node.remote_scylla_yaml() as scylla_yml:
                scylla_yml.seed_provider = node.proposed_scylla_yaml.seed_provider

        self.run_func_parallel(func=_update_node_seed_provider)

    def update_db_binary(self, node_list=None, start_service=True):
        if node_list is None:
            node_list = self.nodes

        new_scylla_bin = self.params.get("update_db_binary")
        if new_scylla_bin:
            self._update_db_binary(new_scylla_bin, node_list, start_service=start_service)

    def update_db_packages(self, node_list=None, start_service=True):
        new_scylla_bin = self.params.get("update_db_packages")
        if new_scylla_bin:
            if node_list is None:
                node_list = self.nodes
            self._update_db_packages(new_scylla_bin, node_list, start_service=start_service)

    @staticmethod
    def get_nodetool_info(node, **kwargs):
        """
        Runs nodetool info and generates status structure.
        Info format:

        :param node: node to run the nodetool on
        :return: dict
        """
        res = node.run_nodetool("info", **kwargs)
        # Removing unnecessary lines from the output
        proper_yaml_output = "\n".join([line for line in res.stdout.splitlines() if ":" in line])
        info_res = yaml.safe_load(proper_yaml_output)
        return info_res

    def check_cluster_health(self):
        # Task 1443: ClusterHealthCheck is bottle neck in scale test and create a lot of noise in 5000 tables test.
        # Disable it
        if not self.params.get("cluster_health_check"):
            self.log.debug("Cluster health check disabled")
            return

        with ClusterHealthValidatorEvent() as chc_event:
            # Don't run health check in case parallel nemesis.
            # TODO: find how to recognize, that nemesis on the node is running
            if self.nemesis_count == 1:
                node_for_timeout = next((n for n in self.nodes if not n.running_nemesis), self.nodes[0])
                with adaptive_timeout(Operations.HEALTHCHECK, node=node_for_timeout, timeout=len(self.nodes) * 30):
                    # Parallel health check execution
                    parallel_workers = self.params.get("cluster_health_check_parallel_workers")
                    # Ensure at least 1 worker. Values above 10 are not recommended:
                    # higher parallelism risks API rate limiting and connection exhaustion,
                    # and testing shows diminishing returns beyond 10 workers.
                    parallel_workers = max(1, parallel_workers)

                    if parallel_workers == 1 or len(self.nodes) == 1:
                        # Sequential execution for single worker or single node
                        for node in self.nodes:
                            node.check_node_health()
                    else:
                        # Parallel execution
                        self.log.debug(
                            "Running health checks on %d nodes with %d parallel workers",
                            len(self.nodes),
                            parallel_workers,
                        )
                        failed_nodes = []
                        with ThreadPoolExecutor(max_workers=parallel_workers) as executor:
                            futures = {executor.submit(node.check_node_health): node for node in self.nodes}
                            for future in as_completed(futures):
                                node = futures[future]
                                try:
                                    future.result()
                                except Exception as exc:  # noqa: BLE001
                                    failed_nodes.append((node, exc))
                                    # Log and publish error event for visibility in Argus
                                    self.log.error(
                                        "Health check for node %s generated an exception: %s",
                                        node.name,
                                        exc,
                                    )
                                    ClusterHealthValidatorEvent.ParallelHealthCheckFailure(
                                        node=node,
                                        error=f"Health check failed with exception: {exc}",
                                        severity=Severity.ERROR,
                                    ).publish()
                        if failed_nodes:
                            for node, exc in failed_nodes:
                                self.log.error("Health check failure details for %s: %s", node.name, exc, exc_info=exc)
                            names = ", ".join(n.name for n, _ in failed_nodes)
                            raise ClusterHealthCheckError(
                                f"Health check failed on {len(failed_nodes)} node(s): {names}"
                            ) from failed_nodes[0][1]
            else:
                chc_event.message = "Test runs with parallel nemesis. Nodes health checks are disabled."
                return

            self.check_nodes_running_nemesis_count()
            if partitions_attrs := self.test_config.tester_obj().partitions_attrs:
                partitions_attrs.validate_rows_per_partitions()
            chc_event.message = "Cluster health check finished"

    def check_nodes_running_nemesis_count(self):
        nodes_running_nemesis = [node for node in self.nodes if node.running_nemesis]

        # Support parallel nemesis: nemesis_count is amount of nemesises that runs in parallel
        if len(nodes_running_nemesis) <= self.nemesis_count:
            return

        message = "; ".join(
            f"{node.ip_address} ({'seed' if node.is_seed else 'non-seed'}): {node.running_nemesis}"
            for node in nodes_running_nemesis
        )
        ClusterHealthValidatorEvent.NodesNemesis(
            severity=Severity.WARNING,
            message=f"There are more then expected nodes running nemesis: {message}",
        ).publish()

    @retrying(n=10, sleep_time=5, allowed_exceptions=(AssertionError,))
    def wait_for_schema_agreement(self):
        nodes_to_check = [node for node in self.nodes if not node.running_nemesis]
        assert nodes_to_check, "All nodes are under active nemesis, schema agreement could not be verified"

        def check_node(node):
            err = check_schema_agreement_in_gossip_and_peers(node)
            assert not err, err

        _check_nodes_in_parallel(check_node, nodes_to_check)
        self.log.debug("Schema agreement is reached")
        return True

    def check_nodes_up_and_normal(
        self, nodes: Optional[list[BaseNode]] = None, verification_node: Optional[BaseNode] = None
    ):
        """Checks via nodetool executed on verification node that nodes joined the cluster and reached 'UN' state"""
        if not nodes:
            nodes = self.nodes
        status = self.get_nodetool_status(verification_node=verification_node, dc_aware=False)
        down_nodes = []
        for node in nodes:
            ip_status = status.get(node.ip_address)
            if not ip_status or ip_status["state"] != "UN":
                down_nodes.append(node)
        if down_nodes:
            raise ClusterNodesNotReady(
                "Nodes %s didn't join to the cluster", ",".join([node.name for node in down_nodes])
            )

    def get_nodes_up_and_normal(self, verification_node=None):
        """Checks via nodetool that node joined the cluster and reached 'UN' state"""
        status = self.get_nodetool_status(verification_node=verification_node, dc_aware=False)
        up_nodes = []
        for node in self.nodes:
            ip_status = status.get(node.ip_address)
            if ip_status and ip_status["state"] == "UN":
                up_nodes.append(node)
        return up_nodes

    def get_node_status_dictionary(self, ip_address=None, verification_node=None):
        """Get node status dictionary via nodetool (in case it's not found return None)"""
        node_status = None
        if ip_address is None:
            return node_status
        status = self.get_nodetool_status(verification_node=verification_node, dc_aware=False)
        return status.get(ip_address, None)

    def read_dc_and_rack_names(self, nodes: list[BaseNode], verification_node: BaseNode) -> None:
        """Read the datacenter and the rack names of `nodes` from one `nodetool status` and keep them on the nodes.

        A node that the status does not list keeps no name, and neither does any node when `verification_node`
        cannot run Scylla commands. Such a node runs `nodetool status` on itself when it is asked for a name.

        Args:
            nodes: the nodes to keep the names on.
            verification_node: the node that runs `nodetool status`.
        """
        if not verification_node._is_node_ready_run_scylla_commands():
            return
        status = verification_node.get_nodes_status(nodes=nodes)
        for node in nodes:
            node_status = status.get(node, {})
            node.cache_dc_and_rack_names(dc_name=node_status.get("dc"), rack_name=node_status.get("rack"))

    def wait_for_nodes_up_and_normal(self, nodes=None, verification_node=None, iterations=60, sleep_time=3, timeout=0):
        @retrying(
            n=iterations,
            sleep_time=sleep_time,
            allowed_exceptions=NETWORK_EXCEPTIONS + (ClusterNodesNotReady,),
            message="Waiting for nodes to join the cluster",
            timeout=timeout,
        )
        def _wait_for_nodes_up_and_normal():
            self.check_nodes_up_and_normal(nodes=nodes, verification_node=verification_node)

        _wait_for_nodes_up_and_normal()

    def get_test_keyspaces(self, db_node=None):
        """Function returning a list of non-system keyspaces (created by test)"""
        db_node = db_node or self.nodes[0]
        keyspaces = db_node.run_cqlsh("describe keyspaces").stdout.split()
        return [ks for ks in keyspaces if not is_system_keyspace(ks)]

    def cfstat_reached_threshold(self, key, threshold, keyspaces=None):
        """
        Find whether a certain cfstat key in all nodes reached a certain value.

        :param key: cfstat key, example, 'Space used (total)'.
        :param threshold: threshold value for cfstats key. Example, 2432043080.
        :param keyspace: keyspace name or table full name(example: 'keyspace1.standard1'). If keyspaces is None,
                         receive all
        :return: Whether all nodes reached that threshold or not.
        """
        if not keyspaces:
            keyspaces = self.get_test_keyspaces()

        self.log.debug("Waiting for threshold: %s" % (threshold))
        node = self.data_nodes[0]
        node_space = 0
        # Calculate space on the disk of all test keyspaces on the one node.
        # It's decided to check the threshold on one node only
        for keyspace_name in keyspaces:
            self.log.debug("Get cfstats on the node %s for %s keyspace" % (node.name, keyspace_name))
            node_space += node.get_cfstats(keyspace_name)[key]
        self.log.debug("Current cfstats on the node %s for %s keyspaces: %s" % (node.name, keyspaces, node_space))
        reached_threshold = True
        if node_space < threshold:
            reached_threshold = False
        if reached_threshold:
            self.log.debug("Done waiting on cfstats: %s" % node_space)
        return reached_threshold

    @optional_stage("wait_total_space_used")
    def wait_total_space_used_per_node(self, size=None, keyspace="keyspace1"):
        if size is None:
            size = int(self.params.get("space_node_threshold"))
        if size:
            if keyspace and not isinstance(keyspace, list):
                keyspace = [keyspace]
            key = "Space used (total)"
            wait.wait_for(
                func=self.cfstat_reached_threshold,
                step=10,
                timeout=600,
                text="Waiting until cfstat '%s' reaches value '%s'" % (key, size),
                key=key,
                threshold=size,
                keyspaces=keyspace,
                throw_exc=False,
            )

    @optional_stage("nemesis")
    def add_nemesis(self, nemesis, tester_obj, hdr_tags: list[str] = None):
        for nem in nemesis:
            nemesis_obj = nem["nemesis"](
                tester_obj=tester_obj,
                termination_event=self.nemesis_termination_event,
                nemesis_selector=nem["nemesis_selector"],
                nemesis_seed=nem["nemesis_seed"],
            )
            if hdr_tags:
                nemesis_obj.hdr_tags = hdr_tags
            self.nemesis.append(nemesis_obj)
        self.nemesis_count = len(nemesis)

    def clean_nemesis(self):
        self.nemesis = []

    @optional_stage("nemesis")
    @log_run_info("Start nemesis threads on cluster")
    def start_nemesis(self, interval=None, cycles_count: int = -1):
        self.log.info("Clear _nemesis_termination_event")
        self.nemesis_termination_event.clear()
        for nemesis in self.nemesis:
            nemesis_thread = threading.Thread(
                target=nemesis.run, name="NemesisThread", args=(interval, cycles_count), daemon=True
            )
            nemesis_thread.start()
            self.nemesis_threads.append(nemesis_thread)

    @optional_stage("nemesis")
    @log_run_info("Stop nemesis threads on cluster")
    def stop_nemesis(self, timeout=10):
        if self.nemesis_termination_event.is_set():
            return
        self.log.info("Set _nemesis_termination_event")
        self.log.debug("There are %s nemesis threads currently running", len(self.nemesis_threads))
        self.nemesis_termination_event.set()
        threads_tracebacks = []

        current_thread_frames = sys._current_frames()
        for nemesis_thread in self.nemesis_threads:
            raise_exception_in_thread(nemesis_thread, KillNemesis)
            nemesis_thread.join(timeout)
            if nemesis_thread.is_alive():
                stack_trace = traceback.format_stack(current_thread_frames[nemesis_thread.ident])
                threads_tracebacks.append("\n".join(stack_trace))

    def get_ks_cf_with_most_sstables(self, db_node: BaseNode) -> str:
        """Non-system table with the most sstables on db_node, using one SSH call instead of a cfstats per table."""
        ks_cf_list = self.get_non_system_ks_cf_list(
            db_node=db_node, filter_out_table_with_counter=True, filter_out_mv=True, filter_empty_tables=False
        )
        data_files = db_node.remoter.sudo(
            "find /var/lib/scylla/data -mindepth 3 -maxdepth 3 -name '*-Data.db'", ignore_status=True, verbose=False
        ).stdout.split()
        # paths are /var/lib/scylla/data/<ks>/<table>-<uuid>/<sstable>-Data.db
        sstables_count = Counter(
            f"{keyspace}.{table_dir.rsplit('-', 1)[0]}"
            for keyspace, table_dir, _ in (path.rsplit("/", 3)[-3:] for path in data_files)
        )

        def sstables_num(ks_cf):
            return sstables_count[ks_cf.replace('"', "")]

        return max(filter(sstables_num, ks_cf_list), key=sstables_num, default="keyspace1.standard1")

    def start_kms_key_rotation_thread(self) -> None:
        if self.params.get("cluster_backend") != "aws":
            return None
        if not self.params.get("enable_kms_key_rotation"):
            return None
        kms_key_rotation_interval = self.params.get("kms_key_rotation_interval") or 60
        kms_key_alias_name = ""
        append_scylla_yaml = self.params.get("append_scylla_yaml") or {}
        for kms_host_name, kms_host_data in append_scylla_yaml.get("kms_hosts", {}).items():
            if "auto" in kms_host_name:
                kms_key_alias_name = kms_host_data["master_key"]
                break
        if not kms_key_alias_name:
            self.log.debug("Automatic KMS key is not configured. Skip creation of it's rotation thread.")
            return None

        @raise_event_on_failure
        def _rotate_kms_key(kms_key_alias_name, kms_key_rotation_interval, db_cluster):
            while not self.kms_key_rotation_stop_event.wait(kms_key_rotation_interval * 60):
                try:
                    aws_kms.rotate_kms_key(kms_key_alias_name=kms_key_alias_name)
                except Exception:  # noqa: BLE001
                    AwsKmsEvent(
                        message=f"Failed to rotate AWS KMS key for the '{kms_key_alias_name}' alias",
                        traceback=traceback.format_exc(),
                    ).publish()
                # Teardown may have asked to stop during the rotation: don't start a check of the nodes then
                if self.kms_key_rotation_stop_event.is_set():
                    break
                try:
                    ready_nodes = [node for node in db_cluster.data_nodes if node.remoter and node.db_up()]
                    if not ready_nodes:
                        self.log.warning("No ready nodes available for KMS encryption check, skipping this iteration")
                        continue
                    nemesis_node_allocator = self.test_config.tester_obj().nemesis_allocator
                    with nemesis_node_allocator.run_nemesis(
                        nemesis_label="KMS encryption check", node_list=ready_nodes
                    ) as target_node:
                        self.log.debug("Target node for 'rotate_kms_key' is %s", target_node.name)

                        chosen_ks_cf = db_cluster.get_ks_cf_with_most_sstables(db_node=target_node)
                        # One SSH call per sstable makes a check run for minutes: teardown stops it between sstables
                        SstableUtils(db_node=target_node, ks_cf=chosen_ks_cf).check_that_sstables_are_encrypted(
                            stop_event=self.kms_key_rotation_stop_event
                        )
                except SstablesNotFound as exc:
                    self.log.warning(f"Couldn't check the fact of encryption (KMS) for sstables: {exc}")
                except IndexError:
                    AwsKmsEvent(
                        message="Failed to get any table for the KMS key rotation thread",
                        traceback=traceback.format_exc(),
                    ).publish()
                except Exception:  # noqa: BLE001
                    AwsKmsEvent(
                        message="Failed to check the fact of encryption (KMS) for sstables",
                        traceback=traceback.format_exc(),
                    ).publish()

        self.log.info("Start KMS key rotation thread for the '%s' alias", kms_key_alias_name)
        aws_kms = AwsKms(region_names=self.params.region_names)
        kms_key_rotation_thread = threading.Thread(
            name="KmsKeyRotationThread",
            target=_rotate_kms_key,
            kwargs={
                "kms_key_alias_name": kms_key_alias_name,
                "kms_key_rotation_interval": kms_key_rotation_interval,
                "db_cluster": self,
            },
            daemon=True,
        )
        kms_key_rotation_thread.start()
        self.kms_key_rotation_threads.append(kms_key_rotation_thread)
        return None

    def start_azure_kms_key_rotation_thread(self) -> None:
        if self.params.get("cluster_backend") != "azure":
            return None
        if not self.params.get("enable_kms_key_rotation"):
            return None

        test_id = str(self.test_config.test_id())
        region = self.params.get("azure_region_name")[0]

        def _rotate():
            azure_service = AzureService()
            vault_uri = AzureKmsProvider.get_vault_uri(region, azure_service)
            key_name = AzureKmsProvider.get_key_name_for_test(test_id)

            while not self.kms_key_rotation_stop_event.wait(self.params.get("kms_key_rotation_interval") * 60):
                try:
                    rotated_key_id = azure_service.rotate_vault_key(vault_uri, key_name)
                    self.log.info(f"Azure KMS key rotated for test {test_id}: {rotated_key_id}")
                except AzureResourceNotFoundError as e:
                    self.log.error(f"Azure KMS key not found for rotation: {e}")

        rotation_thread = threading.Thread(target=_rotate, daemon=True, name="AzureKmsRotationThread")
        rotation_thread.start()
        self.kms_key_rotation_threads.append(rotation_thread)
        self.log.info("Started Azure KMS rotation thread for test: %s", test_id)
        return None

    def start_gcp_key_rotation_thread(self) -> None:
        if self.params.get("cluster_backend") != "gce":
            return None
        if not self.params.get("enable_kms_key_rotation"):
            return None

        test_id = str(self.test_config.test_id())

        def _rotate():
            gcp_credentials = KeyStore().get_gcp_credentials()
            gcp_kms_config = KeyStore().get_gcp_kms_config()

            project_id = gcp_credentials["project_id"]
            location = gcp_kms_config["keyring_location"]
            key_name = GcpKmsProvider.get_key_name_for_test(test_id)
            gcp_kms = GcpKms(project_id, location, key_name)
            while not self.kms_key_rotation_stop_event.wait(self.params.get("kms_key_rotation_interval") * 60):
                try:
                    gcp_kms.rotate_key()
                    self.log.info("GCP KMS key rotated")
                except GoogleCloudError:
                    self.log.error("Failed to rotate GCP KMS key")

        rotation_thread = threading.Thread(target=_rotate, daemon=True, name="GcpKmsRotationThread")
        rotation_thread.start()
        self.kms_key_rotation_threads.append(rotation_thread)
        self.log.info("Started GCP KMS rotation thread for test: %s", test_id)
        return None

    def stop_kms_key_rotation_threads(self, timeout: float = 120) -> None:
        """End the KMS key rotation loops of all backends.

        Teardown calls it, so the keys stop rotating and the nodes stop being checked while the logs are
        collected and the cluster is destroyed or kept.
        """
        self.kms_key_rotation_stop_event.set()
        for rotation_thread in self.kms_key_rotation_threads:
            rotation_thread.join(timeout)
            if rotation_thread.is_alive():
                self.log.warning("%s is still running %ss after the stop request", rotation_thread.name, timeout)

    def scylla_configure_non_root_installation(self, node, devname):
        node.stop_scylla_server(verify_down=False)
        node.remoter.run(
            f"{node.offline_install_dir}/sbin/scylla_setup --nic {devname} --no-raid-setup",
            verbose=True,
            ignore_status=True,
        )
        # simple config
        node.remoter.run(f"echo 'cluster_name: \"{self.name}\"' >> {node.offline_install_dir}/etc/scylla/scylla.yaml")
        # the cluster's seeds, as config_setup writes them on a root install: wait_for_init_wrap validates them
        # in this node's setup thread, before update_seed_provider rewrites them
        seeds = ",".join(self.seed_nodes_addresses)
        node.remoter.run(
            f"sed -ie 's/- seeds: .*/- seeds: {seeds}/g' {node.offline_install_dir}/etc/scylla/scylla.yaml"
        )
        node.remoter.run(
            f"sed -ie 's/^listen_address: .*/listen_address: {node.ip_address}/g' {node.offline_install_dir}/etc/scylla/scylla.yaml"
        )
        node.remoter.run(
            f"sed -ie 's/^rpc_address: .*/rpc_address: {node.ip_address}/g' {node.offline_install_dir}/etc/scylla/scylla.yaml"
        )

    def _deploy_scylla_d_overrides(self, node: BaseNode) -> None:
        for config_file_path in self.params.get("scylla_d_overrides_files"):
            config_file = Path(get_sct_root_path()) / config_file_path
            text = config_file.read_text()
            content = override_content(config_file, text, self.params)
            if content != text:
                self.log.info(
                    "minicloud: %s for %s is the host figure scaled per db guest:\n%s",
                    config_file.name,
                    node.name,
                    content,
                )
            remote_path = f"/etc/scylla.d/{config_file.name}"
            with remote_file(remoter=node.remoter, remote_path=remote_path, sudo=True) as fobj:
                fobj.truncate(0)  # first clear the file
                fobj.write(content)

    def node_setup(self, node: BaseNode, verbose: bool = False, timeout: int = 3600):  # noqa: PLR0912, PLR0914, PLR0915
        node.wait_ssh_up(verbose=verbose, timeout=timeout)
        node.install_minicloud_ca()

        if node.distro.is_rhel_like or self.params.get("cluster_backend") == "oci":
            node.disable_firewall()
            node.upgrade_ssh_packages()

        if self.params.get("logs_transport") == "ssh":
            node.install_package("python3")

        # check fips enabled only if we specify it in sct config (so we can use ubuntu pro in other cases)
        if node.distro.is_ubuntu and "fips" in (self.params.get("assert_linux_distro_features") or []):
            # https://canonical-ubuntu-pro-client.readthedocs-hosted.com/en/latest/explanations/status_columns.html
            # https://ubuntu.com/tutorials/using-the-ua-client-to-enable-fips#4-enabling-fips-crypto-modules
            pro_status = node.remoter.sudo("pro status", ignore_status=True)
            fibs_enabled = node.remoter.run("cat /proc/sys/crypto/fips_enabled", ignore_status=True)
            assert "ENTITLED" in pro_status.stdout and int(fibs_enabled.stdout) == 1, (
                "Even though Ubuntu pro is enabled, FIPS is not enabled"
            )

        node.update_repo_cache()
        node.install_package("lsof net-tools")
        install_scylla = True

        if self.params.get("use_preinstalled_scylla") and node.is_scylla_installed(raise_if_not_installed=True):
            install_scylla = False

        if self.test_config.REUSE_CLUSTER:
            self._reuse_cluster_setup(node)
            if (self.params.get("server_encrypt") or self.params.get("client_encrypt")) and not (
                node.ssl_conf_dir / TLSAssets.DB_CERT
            ).exists():
                self._generate_db_node_certs(node)
                install_client_certificate(node.remoter, node.ip_address, force=True)
            # warm up raft cached_property per node to avoid rapid TLS session cycling
            # during validate_raft_on_node (https://github.com/scylladb/python-driver/issues/614 workaround)
            _ = node.raft
            return

        node.disable_daily_triggered_services()

        nic_devname = node.get_nic_devices()[0]
        if install_scylla:
            self._scylla_install(node)
        else:
            node.log.info("Waiting for preinstalled Scylla")
            self._wait_for_preinstalled_scylla(node)
            node.log.info("Done waiting for preinstalled Scylla")
        if self.params.get("print_kernel_callstack"):
            save_kallsyms_map(node=node)
        if node.is_nonroot_install:
            self.scylla_configure_non_root_installation(node=node, devname=nic_devname)
            if node.distro.is_rhel_like and not node.is_scylla_logging_to_journal:
                # In case of nonroot installation on CentOS/Rocky, scylla-server log is redirected to a
                # log file (as described in the https://github.com/scylladb/scylladb/issues/7131).
                # To allow syslog-ng to read logs from the file and send them to test runner, we need to:
                # - change SELinux context of the scylla installation directory
                # - allow syslog-ng to use the port of the remote log destination
                node.remoter.sudo(f"chcon -R -t var_log_t {node.offline_install_dir}")
                self._allow_logging_port_in_selinux(node)
                if self.params.get("logs_transport") == "syslog-ng":
                    node.remoter.sudo("systemctl restart syslog-ng")
            return
        if "no-selinux-setup" in (self.params.get("append_scylla_setup_args") or ""):
            # If Scylla doesn't configure SELinux policies, allow syslog-ng to use the remote log destination port
            self._allow_logging_port_in_selinux(node)
            if self.params.get("logs_transport") == "syslog-ng":
                node.remoter.sudo("systemctl restart syslog-ng")
        simulated_regions_num = self.params.get("simulated_regions")
        if self.test_config.MULTI_REGION or simulated_regions_num > 1 or self.params.get("simulated_racks") > 1:
            if simulated_regions_num > 1:
                datacenters = [f"{self.datacenter[0]}-s{i}" for i in range(1, simulated_regions_num + 1)]
            else:
                datacenters = self.datacenter
            SnitchConfig(node=node, datacenters=datacenters).apply()

        if any([self.params.get("server_encrypt"), self.params.get("client_encrypt")]):
            self._generate_db_node_certs(node)
        node.config_setup(append_scylla_args=self.get_scylla_args())

        # Execute custom configuration callback if provided
        # This allows nemesis operations to configure nodes after installation but before startup
        if node.after_config:
            node.log.info("Executing custom configuration callback")
            node.after_config(node)

        self._scylla_post_install(node, install_scylla, nic_devname)
        # prepare and start saslauthd service
        if self.params.get("prepare_saslauthd"):
            prepare_and_start_saslauthd_service(node)

        node.stop_scylla_server(verify_down=False)
        node.clean_scylla_data()
        node.remoter.sudo(cmd="rm -f /etc/scylla/ami_disabled", ignore_status=True)

        if network_interfaces_count(self.params) > 1:
            node.run_scylla_sysconfig_setup()

        if append_scylla_node_exporter_args := self.params.get("append_scylla_node_exporter_args"):
            configuration_file = "/etc/default/scylla-node-exporter"
            with remote_file(
                remoter=node.remoter,
                remote_path=configuration_file,
                serializer=properties.serialize,
                deserializer=properties.deserialize,
                sudo=True,
            ) as properties_file:
                current_args = properties_file.get("SCYLLA_NODE_EXPORTER_ARGS", "")
                if append_scylla_node_exporter_args not in current_args:
                    current_args += f" {append_scylla_node_exporter_args}"
                    properties_file["SCYLLA_NODE_EXPORTER_ARGS"] = current_args
            node.remoter.sudo("systemctl restart scylla-node-exporter", verbose=True)

        if self.is_additional_data_volume_used():
            result = node.remoter.sudo(cmd="scylla_io_setup")
            if result.ok:
                node.log.info("Scylla_io_setup result: %s", result.stdout)

        if self.params.get("force_run_iotune"):
            node.remoter.sudo(cmd="scylla_io_setup", timeout=600)
            if self.params.get("cluster_backend") == "azure":
                node.remoter.sudo(cmd="/opt/scylladb/scripts/perftune.py --nic eth1 --tune net", timeout=600)

        if self.params.get("gce_setup_hybrid_raid"):
            gce_n_local_ssd_disk_db = self.params.get("gce_n_local_ssd_disk_db")
            gce_pd_ssd_disk_size_db = self.params.get("gce_pd_ssd_disk_size_db")
            if not (gce_n_local_ssd_disk_db > 0 and gce_pd_ssd_disk_size_db > 0):
                msg = (
                    f"Hybrid RAID cannot be configured without NVMe ({gce_n_local_ssd_disk_db}) "
                    f"and PD-SSD ({gce_pd_ssd_disk_size_db})"
                )
                raise ValueError(msg)

            # The script to configure a hybrid RAID is named "hybrid_raid.py" and located on the private repository.
            hybrid_raid_script = "hybrid_raid.py"
            target_path = os.path.join("/tmp", hybrid_raid_script)
            node.remoter.send_files(
                src=f"{get_sct_root_path()}/scylla-qa-internal/custom_d1/{hybrid_raid_script}", dst=target_path
            )

            # /dev/sdb is the additional SSD that is used for creting RAID-1 along with the other NVMEs (RAID-0)
            hybrid_raid_setup_cmd = (
                f"sudo python3 {target_path} --nvme-raid-level 0 --write-mostly-device /dev/sdb --duplex"
            )
            # The timeout value is dependent on the SSD size and might have to be adjusted if a fixed "standard"
            # disk size is agreed to be used (should be around 370GB).
            # So this make sure the "mdadm --create" command will get enough time to finish.
            node.remoter.run('sudo bash -cxe "%s"' % hybrid_raid_setup_cmd, timeout=7200)

        self._deploy_scylla_d_overrides(node)
        self._drop_minicloud_scylla_memory_lock(node)

        # code to increase java heap memory to scylla-jmx (because of #7609)
        if jmx_memory := self.params.get("jmx_heap_memory"):
            node.increase_jmx_heap_memory(jmx_memory)

        if self.params.get("use_mgmt") and self.node_type == "scylla-db":
            self.install_scylla_manager(node)

        if self.params.get("collect_nvme_diagnostics"):
            self._setup_nvme_diagnostics(node)

    def _setup_nvme_diagnostics(self, node: BaseNode) -> None:
        """Install nvme-cli and collect baseline SMART logs for NVMe data disks.

        Skips gracefully when nvme-cli cannot be installed or no NVMe data
        disks are found (e.g. docker backend, EBS-only instances).
        """
        if not install_nvme_cli(node):
            node.log.info("NVMe diagnostics: nvme-cli not available, skipping")
            return

        baseline_logs = collect_all_smart_logs(node)
        if not baseline_logs:
            node.log.info("NVMe diagnostics: no NVMe data disks found, skipping")
            return

        # Error and media counters are lifetime totals, so the teardown health
        # check compares against this baseline instead of against zero.
        store_baseline_smart_logs(node, baseline_logs)

        for smart_log in baseline_logs:
            node.log.info(
                "NVMe baseline SMART for %s: temperature=%d°C, available_spare=%d%%, "
                "percentage_used=%d%%, media_errors=%d, error_log_entries=%d, power_on_hours=%d",
                smart_log.device_path,
                smart_log.temperature_celsius,
                smart_log.available_spare,
                smart_log.percentage_used,
                smart_log.media_errors,
                smart_log.num_err_log_entries,
                smart_log.power_on_hours,
            )

    def node_startup(self, node: BaseNode, verbose: bool = False, timeout: int = 3600):
        if not self.test_config.REUSE_CLUSTER:
            node.log.debug(
                "io.conf before reboot: %s",
                node.remoter.sudo(f"cat {node.add_install_prefix('/etc/scylla.d/io.conf')}").stdout,
            )
            node.start_scylla_server(verify_up=False)
            if self.params.get("jmx_heap_memory"):
                node.restart_scylla_jmx()
            node.log.debug(
                "io.conf right after reboot: %s",
                node.remoter.sudo(f"cat {node.add_install_prefix('/etc/scylla.d/io.conf')}").stdout,
            )
            if self.params.get("use_mgmt") and self.node_type == "scylla-db":
                node.remoter.sudo(
                    shell_script_cmd("""\
                    systemctl restart scylla-manager-agent
                    systemctl enable scylla-manager-agent
                """)
                )
                node.wait_manager_agent_up()
                manager_agent_version = node.remoter.run("scylla-manager-agent --version").stdout
                node.log.info("node %s has scylla-manager-agent version %s", node.name, manager_agent_version)

        node.wait_db_up(verbose=verbose, timeout=timeout)
        nodes_status = node.get_nodes_status()
        check_nodes_status(nodes_status=nodes_status, current_node=node)
        self.clean_replacement_node_options(node)

    def install_scylla_manager(self, node):
        pkgs_url = self.params.get("scylla_mgmt_pkg")
        pkg_path = None
        if pkgs_url:
            pkg_path = download_dir_from_cloud(pkgs_url)
            node.remoter.run(f"mkdir -p {pkg_path}")
            node.remoter.send_files(src=f"{pkg_path}*.rpm", dst=pkg_path)
        node.install_manager_agent(package_path=pkg_path)

        if self.params.get("mgmt_agent_backup_config"):
            agent_backup_general_config = self.params.get("mgmt_agent_backup_config").dict()
        else:
            agent_backup_general_config = None
        node.update_manager_agent_backup_config(
            region=backup_bucket_region(self.params),
            general_config=agent_backup_general_config,
        )

    def _scylla_install(self, node):
        # No refresh of the package lists here: node_setup() refreshed them, and clean_scylla()
        # refreshes them again when it drops a Scylla source a previous install left.
        node.clean_scylla()

        install_mode = self.params.get("install_mode")
        try:
            mode = InstallMode(install_mode)
        except Exception as ex:  # noqa: BLE001
            raise ValueError(f"Invalid install mode: {install_mode}, err: {ex}") from ex

        if mode == InstallMode.WEB:
            node.web_install_scylla(scylla_version=self.params.get("scylla_version"))

        if self.params.get("unified_package"):
            node.offline_install_scylla(
                unified_package=self.params.get("unified_package"), nonroot=self.params.get("nonroot_offline_install")
            )
        else:
            scylla_repo = self.params.get("scylla_repo")
            version = None
            if ":" in scylla_repo.rsplit("/", 1)[-1]:
                scylla_repo, version = scylla_repo.rsplit(":", 1)
            node.install_scylla(scylla_repo=scylla_repo, scylla_version=version, scylla_source_only=True)
        # remove dependency when using scylla ami but installing from repo
        node.remoter.sudo(
            "sudo rm /etc/systemd/system/scylla-server.service.requires/scylla-image-*", ignore_status=True
        )
        # Ensure node-exporter is running after any install method.
        # The unified package may not include scylla-node-exporter, so install standalone node_exporter
        # as a fallback when the scylla-node-exporter service doesn't exist or cannot be started.
        node.remoter.sudo("systemctl daemon-reload", ignore_status=True)
        node_exporter_setup = NodeExporterSetup()
        node_exporter_service_exists = node.is_service_exists("scylla-node-exporter")
        node_exporter_enable_result = None
        if node_exporter_service_exists:
            node_exporter_enable_result = node.remoter.sudo(
                "systemctl enable --now scylla-node-exporter", ignore_status=True
            )
        if not node_exporter_service_exists or (
            node_exporter_enable_result is not None and node_exporter_enable_result.failed
        ):
            node_exporter_setup.install(node)

    def _allow_logging_port_in_selinux(self, node: BaseNode) -> None:
        """Allow syslog-ng to use the remote log destination port under the syslogd_port_t SELinux context."""
        if self.params.get("logs_transport") != "syslog-ng":
            # NOTE: vector runs unconfined, and relabelling its port would take it away from its reverse SSH tunnel
            return
        node.install_package("policycoreutils-python-utils")
        _, syslogng_port = self.test_config.get_logging_service_host_port(node.ip_ssh_connections)
        node.remoter.sudo(f"semanage port -a -t syslogd_port_t -p tcp {syslogng_port}")

    @staticmethod
    def _wait_for_preinstalled_scylla(node):
        pass

    @staticmethod
    def _scylla_post_install(node: BaseNode, new_scylla_installed: bool, devname: str) -> None:
        if new_scylla_installed:
            if not node.check_dns_ready():
                raise NodeSetupFailed(
                    node=node,
                    error_msg="DNS readiness check failed before scylla_setup. "
                    "Network/DNS is not available on the node. "
                    "Check network connectivity and DNS configuration. "
                    "Diagnostics have been captured in the node log.",
                )
            if node.parent_cluster.params.get("scylla_setup_no_raid"):
                disks = []
            else:
                try:
                    disks = node.detect_disks(nvme=True)
                except AssertionError:
                    disks = node.detect_disks(nvme=False)
            node.scylla_setup(disks, devname)

    def _reuse_cluster_setup(self, node):
        reconfigure_vector_on_node(node, self.params, self.test_config)

    def _generate_db_node_certs(self, node):
        """Generate per-node SSL certificates for a DB node"""
        node.create_node_certificate(
            cert_file=node.ssl_conf_dir / TLSAssets.DB_CERT,
            cert_key=node.ssl_conf_dir / TLSAssets.DB_KEY,
            csr_file=node.ssl_conf_dir / TLSAssets.DB_CSR,
        )
        # For the client-facing certificate, include broadcast_rpc_address identities
        # in the SANs. In split-network topologies (e.g. scylla_addresses_on_different_interfaces),
        # broadcast_rpc_address is on a different NIC than broadcast_address, and the Java
        # driver verifies the TLS cert against the RPC endpoint it connects to.
        extra_ip_addresses = []
        extra_dns_names = []
        if node.scylla_network_configuration:
            broadcast_rpc_addr = node.scylla_network_configuration.broadcast_rpc_address
            if broadcast_rpc_addr and broadcast_rpc_addr != node.ip_address:
                # broadcast_rpc_address may be a DNS name (when use_dns_names is enabled)
                # or an IP address. Route it to the appropriate SAN list.
                try:
                    ipaddress.ip_address(broadcast_rpc_addr)
                    extra_ip_addresses.append(broadcast_rpc_addr)
                except ValueError:
                    extra_dns_names.append(broadcast_rpc_addr)
            dns_rpc_name = node.scylla_network_configuration.dns_broadcast_rpc_name
            if dns_rpc_name and dns_rpc_name != node.private_dns_name:
                extra_dns_names.append(dns_rpc_name)
        node.create_node_certificate(
            node.ssl_conf_dir / TLSAssets.DB_CLIENT_FACING_CERT,
            node.ssl_conf_dir / TLSAssets.DB_CLIENT_FACING_KEY,
            extra_ip_addresses=extra_ip_addresses,
            extra_dns_names=extra_dns_names,
        )
        for src in (CA_CERT_FILE, JKS_TRUSTSTORE_FILE):
            shutil.copy(src, node.ssl_conf_dir)

    @staticmethod
    def clean_replacement_node_options(node):
        # NOTE: If this is a replacement node then we need to set back the configuration
        #       for case when scylla-server process gets restarted.
        if node.replacement_node_ip:
            node.replacement_node_ip = None
            node.remoter.run(
                f'sudo sed -i -e "s/^replace_address_first_boot:/# replace_address_first_boot:/g" '
                f"{node.add_install_prefix(SCYLLA_YAML_PATH)}"
            )
        if node.replacement_host_id:
            node.replacement_host_id = None
            node.remoter.run(
                f'sudo sed -i -e "s/^replace_node_first_boot:/# replace_node_first_boot:/g" '
                f"{node.add_install_prefix(SCYLLA_YAML_PATH)}"
            )

    @staticmethod
    def verify_logging_from_nodes(nodes_list):
        absent = []
        for node in nodes_list:
            if not os.path.exists(node.system_log):
                absent.append(node)
        if absent:
            raise Exception(
                "No db log from the following nodes:\n%s\nfiles expected to be find:\n%s"
                % ("\n".join(map(lambda node: node.name, absent)), "\n".join(map(lambda node: node.system_log, absent)))
            )
        return True

    @wait_for_init_wrap
    def wait_for_init(self, node_list=None, verbose=False, timeout=None, check_node_health=True):
        node_list = node_list or self.nodes
        wait.wait_for(
            func=self.verify_logging_from_nodes,
            step=20,
            text="wait for db logs",
            timeout=300,
            throw_exc=True,
            nodes_list=node_list,
        )
        self.log.info("%s nodes configured and started.", node_list)

        # If wait_for_init is called during cluster initialization we may want this validation will be performed,
        # but if it was called from nemesis, we don't need it in the middle of nemesis. It may cause to not relevant
        # failures
        if check_node_health:
            node_list[0].check_node_health()

    def restart_scylla(self, nodes=None, random_order=False, *, random_generator: random.Random | None = None):
        """Restart Scylla on ``nodes`` (all by default) one after another.

        :param random_generator: shuffles the nodes when ``random_order`` is set. Nemesis code passes
            ``NemesisRunner.random`` so the order replays from nemesis_seed; other callers leave it unset.
        """
        nodes_to_restart = (nodes or self.nodes)[:]  # create local copy of nodes list
        if random_order:
            random_generator = random_generator or random.Random()
            random_generator.shuffle(nodes_to_restart)
        self.log.info("Going to restart Scylla on %s", [n.name for n in nodes_to_restart])
        for node in nodes_to_restart:
            node.stop_scylla(verify_down=True)
            node.start_scylla(verify_up=True)
            self.log.debug("'%s' restarted.", node.name)

    @retrying(n=30, sleep_time=10, allowed_exceptions=ClusterNodesNotReady)
    def wait_all_nodes_un(self):
        _check_nodes_in_parallel(lambda node: self.check_nodes_up_and_normal(verification_node=node), self.nodes)

    def restart_binary_protocol(self, nodes=None, random_order=False, verify_up=True):
        nodes_to_restart = (nodes or self.nodes)[:]  # create local copy of nodes list
        if random_order:
            random.shuffle(nodes_to_restart)
        for node in nodes_to_restart:
            self.log.info("Restart native transport on %s", node.name)
            node.restart_binary_protocol(verify_up=verify_up)
            self.log.debug("Restarted native transport on %s", node.name)

    def read_seed_info_from_scylla_yaml(self, node=None):
        if not node:
            node = self.nodes[0]

        seed_nodes_addresses = node.extract_seeds_from_scylla_yaml()
        # When cluster just started, seed IP in the scylla.yaml may be like '127.0.0.1'
        # In this case we want to ignore it and wait, when reflector will select real node and update scylla.yaml
        return [n.ip_address for n in self.nodes if n.ip_address in seed_nodes_addresses]

    def get_node(self):
        if not self._node_cycle:
            self._node_cycle = itertools.cycle(self.nodes)
        return next(self._node_cycle)

    def backup_keyspace(self, ks):
        backup_name = generate_random_string(10)
        for node in self.nodes:
            node.run_nodetool("drain")
            node.run_nodetool("flush")

        for node in self.nodes:
            node.stop_scylla_server()

        for node in self.nodes:
            node.remoter.sudo(f'cp -r "/var/lib/scylla/data/{ks}" "/var/lib/scylla/data/{backup_name}"')

        for node in self.nodes:
            node.start_scylla_server()

        return ks, backup_name

    def restore_keyspace(self, backup_data):
        ks, backup_name = backup_data
        for node in self.nodes:
            node.stop_scylla_server()

        for node in self.nodes:
            node.remoter.sudo(
                shell_script_cmd(f"""\
                rm -rf '/var/lib/scylla/data/{ks}'
                cp -r '/var/lib/scylla/data/{backup_name}' '/var/lib/scylla/data/{ks}'
            """)
            )

        for node in self.nodes:
            node.start_scylla_server()

        for node in self.nodes:
            node.run_nodetool("repair")

    def verify_decommission(self, node: BaseNode):
        def get_node_ip_list(verification_node):
            try:
                ip_node_list = []
                status = self.get_nodetool_status(verification_node)
                for nodes_ips in status.values():
                    ip_node_list.extend(nodes_ips.keys())
                return ip_node_list
            except Exception as details:  # noqa: BLE001
                LOGGER.error(str(details))
                return None

        target_node_ip = node.ip_address
        node_allocator = self.test_config.tester_obj().nemesis_allocator
        verification_candidates = [n for n in self.data_nodes if n != node]
        with node_allocator.run_nemesis(
            nemesis_label="verify decommission", node_list=verification_candidates
        ) as verification_node:
            node_ip_list = get_node_ip_list(verification_node)
            missing_host_ids = verification_node.raft.search_inconsistent_host_ids()

            decommission_done = list(
                node.follow_system_log(patterns=["DECOMMISSIONING: done"], start_from_beginning=True)
            )

            if target_node_ip in node_ip_list and not missing_host_ids and not decommission_done:
                # Decommission was interrupted during streaming data.
                cluster_status = self.get_nodetool_status(verification_node)
                error_msg = "Node that was decommissioned %s still in the cluster. Cluster status info: %s" % (
                    node,
                    cluster_status,
                )

                LOGGER.error("Decommission %s FAIL", node)
                LOGGER.error(error_msg)
                raise NodeStayInClusterAfterDecommission(error_msg)

            self.log.debug("Difference between token ring and group0 is %s", missing_host_ids)
            if missing_host_ids and not decommission_done:
                # decommission was aborted after all data was streamed and node removed from
                # token ring but left in group0. we can safely removenode and terminate it
                # terminate node to be sure that it want return back to cluster,
                # because node was just rebooted and could cause unpredictable cluster state.
                if verification_node.raft.is_cluster_topology_consistent():
                    error_msg = f"Decommissioned Node {node.name} was bootstrapped again"
                    LOGGER.warning(error_msg)
                    raise NodeStayInClusterAfterDecommission(error_msg)
                node.stop_scylla(verify_down=False)
                LOGGER.debug("Terminate node %s", node.name)
                self.terminate_node(node)
                self.test_config.tester_obj().monitors.reconfigure_scylla_monitoring()
                self.log.debug("Node %s was terminated", node.name)
                verification_node.raft.clean_group0_garbage(raise_exception=True)
                LOGGER.error("Decommission for node %s was aborted", node)
                raise NodeCleanedAfterDecommissionAborted(f"Decommission for node {node} was aborted")

        LOGGER.info("Decommission %s PASS", node)
        self.terminate_node(node)
        self.test_config.tester_obj().monitors.reconfigure_scylla_monitoring()

    def decommission(self, node: BaseNode, timeout: int | float = None) -> DataCenterTopologyRfControl | None:
        if not node._is_zero_token_node:
            if tablets_enabled := is_tablets_feature_enabled(node):
                dc_topology_rf_change = DataCenterTopologyRfControl(target_node=node)
                dc_topology_rf_change.decrease_keyspaces_rf()
        with adaptive_timeout(operation=Operations.DECOMMISSION, node=node):
            node.run_nodetool("decommission", timeout=timeout, long_running=True, retry=0)
        self.verify_decommission(node)
        if node._is_zero_token_node:
            return None
        return dc_topology_rf_change if tablets_enabled else None

    @property
    def scylla_manager_node(self) -> BaseNode:
        return self.test_config.tester_obj().monitors.nodes[0]

    @property
    def scylla_manager_auth_token(self) -> str:
        return self.test_config.tester_obj().monitors.mgmt_auth_token

    @property
    def scylla_manager_cluster_name(self):
        return self.name

    def get_cluster_manager(
        self,
        create_if_not_exists: bool = True,
        force_add: bool = False,
        retry_listing: bool = False,
        **add_cluster_extra_params,
    ) -> AnyManagerCluster:
        """Get the Manager cluster if it already exists, otherwise create it.

        Args:
            create_if_not_exists: If True, create the cluster if it does not exist.
            force_add: If True, re-add the cluster (delete and add again) even if it already added.
            retry_listing: If True, retry `sctool cluster list` attempt
            add_cluster_extra_params: Pass additional parameters (like 'client_encrypt') to the add_cluster method.
        """
        if not self.params.get("use_mgmt"):
            raise ScyllaManagerError("Scylla-manager configuration is not defined!")

        cluster_name = self.scylla_manager_cluster_name

        manager_tool = mgmt.get_scylla_manager_tool(manager_node=self.scylla_manager_node, scylla_cluster=self)
        mgr_cluster = manager_tool.get_cluster(cluster_name, retry_listing=retry_listing)

        if mgr_cluster and force_add:
            LOGGER.debug("Cluster '%s' already exists in Manager. Deleting and adding it again", cluster_name)
            mgr_cluster.delete()
            return self.create_cluster_manager(
                cluster_name=cluster_name, manager_tool=manager_tool, **add_cluster_extra_params
            )

        if not mgr_cluster and create_if_not_exists:
            LOGGER.debug("Could not find cluster '%s'. Adding it to Manager", cluster_name)
            return self.create_cluster_manager(
                cluster_name=cluster_name, manager_tool=manager_tool, **add_cluster_extra_params
            )

        return mgr_cluster

    def create_cluster_manager(
        self, cluster_name: str, manager_tool=None, **add_cluster_extra_params
    ) -> AnyManagerCluster:
        """Adds a cluster to the Scylla Manager.

        Args:
            cluster_name: The name of the cluster to be added to the Scylla Manager.
            manager_tool: An instance of the Scylla Manager tool. If not provided, it will be initialized.
            **add_cluster_extra_params: Additional parameters ('client_encrypt') to customize the cluster creation.
        """
        if manager_tool is None:
            manager_tool = mgmt.get_scylla_manager_tool(manager_node=self.scylla_manager_node, scylla_cluster=self)

        host_ip = add_cluster_extra_params.pop("host_ip", None) or self.nodes[0].scylla_listen_address

        add_cluster_params = {
            "auth_token": self.scylla_manager_auth_token,
            "credentials": self.get_db_auth(),
            "force_non_ssl_session_port": manager_tool.is_force_non_ssl_session_port(db_cluster=self),
            "host": host_ip,
            "name": cluster_name,
            **add_cluster_extra_params,
        }

        return manager_tool.add_cluster(**add_cluster_params)

    def is_additional_data_volume_used(self) -> bool:
        """Return true if additional data volume is configured

        :returns: if ebs volumes attached return true
        :rtype: {bool}
        """
        return self.params.get("data_volume_disk_num") > 0 or self.params.get("gce_pd_standard_disk_size_db") > 0

    def fstrim_scylla_disks_on_nodes(self):
        # if used ebs volumes with aws backend fstrim is not supported
        # fstrim: /var/lib/scylla: the discard operation is not supported
        if self.is_additional_data_volume_used():
            self.log.info("fstrim is not supported on additional data volume")
            return

        for node in self.nodes:
            node.fstrim_scylla_disks()

    def get_db_nodes_cpu_mode(self):
        results = {}

        for node in self.nodes:
            perftune_config = node.get_perftune_yaml()
            pattern = re.compile(r"(?!mode: )\wq")
            if "mode" in perftune_config:
                results.update({node.name: pattern.search(perftune_config).group()})
            else:
                results.update({node.name: perftune_config})

        self.log.info("DB nodes CPU modes: %s", results)
        return results

    def is_features_enabled_on_node(self, feature_list: list[str], node: BaseNode):
        enabled_features_state = []
        with self.cql_connection_patient_exclusive(node) as session:
            enabled_features = get_enabled_features(session)
            for feature in feature_list:
                enabled_features_state.append(feature in enabled_features)
        return all(enabled_features_state)

    def log_message(self, message: str, level: str = "info") -> None:
        for node in self.nodes:
            node.log_message(message, level)

    def unlock_ear_key(self, ignore_status: bool = False) -> None:
        """Unlock EaR key from Cloud cluster.

        Key unlock after test execution makes it reusable with the same backup snapshot, for example,
        while testing Scylla Manager 1-1-restore. If not unlocked, the key is deleted together with cluster.
        """
        raise NotImplementedError("The method should come from siren-tests sct_plugin module")

    def get_ear_key(self):
        """Get EaR key of Cloud cluster"""
        raise NotImplementedError("The method should come from siren-tests sct_plugin module")


class BaseLoaderSet:
    # False for a host other jobs share: setup then leaves its Docker alone, and the preflight check fails a missing one
    owns_host = True

    def __init__(self, params):
        self._loader_cycle = None
        self.params = params
        self._gemini_version = None
        self.sb_write_timeseries_ts = None

    @property
    def gemini_version(self):
        if not self._gemini_version:
            try:
                result = self.nodes[0].remoter.run(
                    f"docker run --rm {self.params.get('stress_image.gemini')} --version-json", ignore_status=True
                )
                if result.ok:
                    self._gemini_version = get_gemini_version(result.stdout)
            except Exception as details:  # noqa: BLE001
                self.log.error("Error get gemini version: %s", details)
        return self._gemini_version

    @property
    def parallel_startup(self):
        return False

    def node_setup(self, node, verbose=False, **kwargs):
        node.log.info("Setup in BaseLoaderSet")
        node.wait_ssh_up(verbose=verbose)
        node.install_minicloud_ca()

        if self.params.get("cluster_backend") == "oci":
            node.disable_firewall()

        if node.distro.is_rhel_like:
            node.install_epel()

        node.disable_daily_triggered_services()
        # update repo cache and system after system is up
        node.update_repo_cache()

        # The address the monitor scrapes the loader at. A reused loader finds the exporter setup started, so the
        # monitor's reconfigure_scylla_monitoring writes its target with the right port
        node.node_exporter_port = NodeExporterSetup().install(node, scrape_host=normalize_ipv6_url(node.ip_address))

        if TestConfig().REUSE_CLUSTER:
            self.kill_stress_thread()
            reconfigure_vector_on_node(node, self.params, TestConfig())
            if self.params.get("client_encrypt") and not (node.ssl_conf_dir / TLSAssets.CLIENT_CERT).exists():
                self._generate_loader_certs(node)
                install_client_certificate(node.remoter, node.ip_address, force=True)
            return

        if self.params.get("bare_loaders"):
            node.log.info("Don't install anything because bare loaders requested")
            return

        if self.params.get("client_encrypt"):
            self._generate_loader_certs(node)

            if self.params.get("use_prepared_loaders"):
                node.config_client_encrypt()

        result = node.remoter.run("test -e ~/PREPARED-LOADER", ignore_status=True)
        node.remoter.sudo(
            "bash -cxe \"echo '*\t\thard\tcore\t\tunlimited\n*\t\tsoft\tcore\t\tunlimited' "
            '>> /etc/security/limits.d/20-coredump.conf"'
        )
        if result.exit_status == 0:
            # Its Docker and images come with the image: a prune for space would remove the pre-pulled images
            node.log.debug("Skip loader setup for using a prepared AMI")
        else:
            if self.owns_host:
                if node.distro.is_fedora:
                    self._install_docker_on_fedora(node)
                node.remoter.run("sudo usermod -aG docker $USER", change_context=True)
            docker_host_preflight(node, self.params, "loader")
        # Login to Docker Hub.
        docker_hub_login(remoter=node.remoter)

    @staticmethod
    def _install_docker_on_fedora(node):
        """Install Docker from the Fedora repos, if missing.

        Stock Fedora hosts (e.g. bare-metal loaders) come without Docker, while loader images of the other
        distros have it preinstalled. Without it, `usermod -aG docker' fails, since the `docker' group
        does not exist yet.
        """
        if node.remoter.run("command -v docker", ignore_status=True).ok:
            return
        node.log.info("Docker is not installed, installing it from the Fedora repos")
        node.install_package("moby-engine")
        node.remoter.sudo("systemctl enable --now docker", timeout=60)

    def _generate_loader_certs(self, node):
        """Generate SSL client certificates for a loader node"""
        node.create_node_certificate(
            node.ssl_conf_dir / TLSAssets.CLIENT_CERT, node.ssl_conf_dir / TLSAssets.CLIENT_KEY
        )
        for src in (CA_CERT_FILE, JKS_TRUSTSTORE_FILE):
            shutil.copy(src, node.ssl_conf_dir)
        export_pem_cert_to_pkcs12_keystore(
            node.ssl_conf_dir / TLSAssets.CLIENT_CERT,
            node.ssl_conf_dir / TLSAssets.CLIENT_KEY,
            node.ssl_conf_dir / TLSAssets.PKCS12_KEYSTORE,
        )

    def node_startup(self, node, verbose=False, **kwargs):
        pass

    @wait_for_init_wrap
    def wait_for_init(self, verbose=False):
        pass

    @staticmethod
    def get_node_ips_param(public_ip=True):
        return "loaders_public_ip" if public_ip else "loaders_private_ip"

    def get_loader(self):
        if not self._loader_cycle:
            self._loader_cycle = itertools.cycle(self.nodes)
        return next(self._loader_cycle)

    def kill_stress_thread(self):
        if self.nodes and self.nodes[0].is_kubernetes():
            for node in self.nodes:
                node.remoter.stop()
        else:  # noqa: PLR5501
            self.kill_docker_loaders()
            if self.params.get("use_prepared_loaders"):
                self.kill_cassandra_stress_thread()

    def kill_cassandra_stress_thread(self):
        search_cmds = ["pgrep -f .*cassandra.*", "pgrep -f cassandra.stress", "pgrep -f cassandra-stress"]

        def kill_cs_process(loader, filter_cmd):
            list_of_processes = loader.remoter.run(cmd=filter_cmd, verbose=True, ignore_status=True)
            if not list_of_processes.stdout.strip():
                return True
            loader.remoter.run(cmd=f"{filter_cmd} | xargs -I{{}}  kill -TERM {{}}", verbose=True, ignore_status=True)
            return False

        for loader in self.nodes:
            try:
                for search_cmd in search_cmds:
                    wait.wait_for(
                        kill_cs_process,
                        text="Search and kill c-s processes",
                        timeout=30,
                        throw_exc=False,
                        loader=loader,
                        filter_cmd=search_cmd,
                    )

            except Exception as ex:  # noqa: BLE001
                self.log.warning("failed to kill stress-command on [%s]: [%s]", str(loader), str(ex))

    def kill_docker_loaders(self):
        test_id = self.tags.get("TestId")
        for loader in self.nodes:
            try:
                # NOTE: every container of the run carries 'TestId', which on the docker backend includes the db,
                #       monitoring and vector-store ones sharing the loader host. Narrow it down to the stress
                #       containers with 'shell_marker', set at every 'RemoteDocker' call site - but not by
                #       'NoSQLBenchStressThread', whose containers carry no labels at all and never matched.
                loader.remoter.run(
                    cmd=(
                        f"docker ps -a -q --filter label=TestId={test_id} --filter label=shell_marker"
                        " | xargs -r docker rm -f"
                    ),
                    verbose=True,
                    ignore_status=True,
                    # NOTE: a connection opened earlier to a vanished host never fails: opening a channel on it
                    #       waits in 'select()' with no timeout. A new session fails on its connect timeout.
                    new_session=True,
                )
                self.log.info("Killed docker loader on node: %s", loader.name)
            except Exception as ex:  # noqa: BLE001
                self.log.warning("failed to kill docker stress command on [%s]: [%s]", str(loader), str(ex))
                # NOTE: the loader can't be reached (e.g. a preempted spot instance), so its stress commands
                #       won't end by themselves: a vanished host never resets the SSH connection, and the
                #       stress thread would wait for the whole stress duration, holding the process exit.
                loader.remoter.abort_running_commands()

    def update_rack_info_in_argus(self):
        for loader in self.nodes:
            LOGGER.debug("Update rack info in Argus for loader '%s'", loader.name)
            loader.update_rack_info_in_argus(loader.datacenter, loader.node_rack)

    def log_message(self, message: str, level: str = "info") -> None:
        for node in self.nodes:
            node.log_message(message, level)


class BaseMonitorSet:
    # This is a Mixin for monitoring cluster and should not be inherited
    DB_NODES_IP_ADDRESS = "ip_address"
    # False for a host other jobs share: setup then leaves its Docker, firewall and packages alone, and fails a stack
    # that doesn't start instead of restarting it
    owns_host = True
    json_file_params_for_replace = {"$test_name": get_test_name()}
    # Parallel callers (e.g. parallel decommissions) race on the same targets files
    _reconfigure_lock = threading.Lock()
    # Grafana starts in less than a minute. After this time, setup logs the dashboard as not registered and continues.
    GRAFANA_DASHBOARD_REGISTER_TIMEOUT = 600

    def __init__(self, targets, params, monitor_id: str = None):
        self.targets = targets
        self.params = params
        self.local_metrics_addr = start_metrics_server()  # start prometheus metrics server locally and return local ip
        self.sct_ip_port = self.set_local_sct_ip()
        self.grafana_port = 3000
        self.prometheus_port = 9090
        self.prometheus_retention = "365d"
        self.monitor_branch = self.params.get("monitor_branch")
        self.grafana_start_time = 0
        self._sct_dashboard_json_file = None
        self.test_config = TestConfig()
        self.monitor_id = monitor_id or self.test_config.test_id()
        self.promproxy_config = None

    @property
    def parallel_startup(self):
        return False

    @cached_property
    def is_formal_monitor_image(self):
        return self._is_formal_monitor_image(self.nodes[0]) and not self.monitor_branch

    @staticmethod
    def _is_formal_monitor_image(node):
        home = Path("/home/ubuntu")
        formal_monitoring_file = home / "scylla-grafana-monitoring-scylla-monitoring" / "CURRENT_VERSION.sh"
        formal_image = node.remoter.run(f"test -e {formal_monitoring_file}", ignore_status=True)
        return formal_image.ok

    @staticmethod
    @retrying(n=5)
    def get_monitor_install_path_base(node) -> Path:
        home = Path(node.remoter.run("echo $HOME").stdout.strip())
        if BaseMonitorSet._is_formal_monitor_image(node):
            return Path("/home/ubuntu")
        else:
            return home / "sct-monitoring"

    @cached_property
    def monitor_install_path_base(self) -> Path:
        return self.get_monitor_install_path_base(self.nodes[0])

    @property
    def monitor_install_path(self) -> Path:
        if self.is_formal_monitor_image:
            return self.monitor_install_path_base / "scylla-grafana-monitoring-scylla-monitoring"
        else:
            return self.monitor_install_path_base / "scylla-monitoring-src"

    @property
    def monitoring_conf_dir(self) -> Path:
        return self.monitor_install_path / "config"

    @property
    def monitoring_data_dir(self):
        return self.monitor_install_path_base / "scylla-monitoring-data"

    @staticmethod
    def get_node_ips_param(public_ip=True):
        param_name = "monitor_nodes_public_ip" if public_ip else "monitor_nodes_private_ip"
        return param_name

    @property
    def monitoring_version(self):
        if scylla_version := self.params.get("scylla_version"):
            # scylla version can be branch-version:latest, or master:latest
            # only version is needed
            return scylla_version.lstrip("branch-").split(":")[0]
        scylla_version = self.targets["db_cluster"].params.artifact_scylla_version
        self.log.debug("Using %s ScyllaDB version to derive monitoring version", scylla_version)
        if scylla_version and "dev" not in scylla_version:
            if version := re.match(r"(\d+\.\d+)", scylla_version):
                return version.group(1)
        return "master"

    @property
    def sct_dashboard_json_file(self):
        if not self._sct_dashboard_json_file:
            sct_dashboard_json_filename = f"scylla-dash-per-server-nemesis.{self.monitoring_version}.json"
            sct_dashboard_json_path = get_data_dir_path(sct_dashboard_json_filename)
            if not os.path.exists(sct_dashboard_json_path):
                sct_dashboard_json_filename = "scylla-dash-per-server-nemesis.master.json"
                sct_dashboard_json_path = get_data_dir_path(sct_dashboard_json_filename)

            # NOTE: use separate path per monitoring to support multi-tenant setups in K8S
            original_path_parts = sct_dashboard_json_path.split("/")
            current_sct_dashboard_json_path = "/".join(
                original_path_parts[:-1] + [f"sct-monitor-{generate_random_string(5)}-{original_path_parts[-1]}"]
            )
            shutil.copyfile(sct_dashboard_json_path, current_sct_dashboard_json_path)

            self._sct_dashboard_json_file = current_sct_dashboard_json_path
            self.sct_dashboard_json_file_content_update(
                update_params=self.json_file_params_for_replace, json_file=self._sct_dashboard_json_file
            )
        return self._sct_dashboard_json_file

    @cached_property
    def uses_spresso(self) -> bool:
        return "spresso" in getattr(self.params, "list_of_stress_tools", ())

    @cached_property
    def spresso_dashboard_json_file(self):
        if not self.uses_spresso:
            return None
        return get_data_dir_path("spresso-grafana-dashboard.json")

    @cached_property
    def gemini_dashboard_json_file(self):
        if not self.params.get("gemini_cmd"):
            return None
        return get_data_dir_path("gemini-grafana-dashboard.json")

    @staticmethod
    def sct_dashboard_json_file_content_update(update_params: dict, json_file: str):
        # Read json data to the string
        with open(json_file, encoding="utf-8") as file:
            json_data = file.read()

        for param, value in update_params.items():
            json_data = json_data.replace(param, value)

        with open(json_file, "w", encoding="utf-8") as file:
            json.dump(json.loads(json_data), file, indent=2)

    @property
    def manager_on_monitor_node(self) -> bool:
        # xcloud clusters come with their own Manager node
        return self.params.get("use_mgmt") and self.params.get("cluster_backend") != "xcloud"

    def node_setup(self, node, **kwargs):
        node.log.info("TestConfig in BaseMonitorSet")
        node.wait_ssh_up()
        node.install_minicloud_ca()

        if self.owns_host and (node.distro.is_rhel_like or self.params.get("cluster_backend") == "oci"):
            node.disable_firewall()
            node.upgrade_ssh_packages()

        node.disable_daily_triggered_services()
        # update repo cache and system after system is up
        node.update_repo_cache()
        self.mgmt_auth_token = self.monitor_id

        if self.test_config.REUSE_CLUSTER:
            reconfigure_vector_on_node(node, self.params, self.test_config)
            # Finds the exporter setup started: reconfigure_scylla_monitoring rewrites the monitor's target with its port
            node.node_exporter_port = self.install_node_exporter(node)
            self.configure_scylla_monitoring(node)
            self.restart_scylla_monitoring(sct_metrics=True)
            set_grafana_url(f"http://{normalize_ipv6_url(node.external_address)}:{self.grafana_port}")
            return

        self.install_scylla_monitoring(node)
        self.configure_scylla_monitoring(node)
        self.configure_overview_template(node)
        try:
            self.start_scylla_monitoring(node)
        except Failure, UnexpectedExit, Libssh2_UnexpectedExit:
            if not self.owns_host:
                raise
            self.restart_scylla_monitoring()
        # The time will be used in url of Grafana monitor,
        # the data from this point to the end of test will
        # be captured.
        self.grafana_start_time = time.time()
        set_grafana_url(f"http://{normalize_ipv6_url(node.external_address)}:{self.grafana_port}")
        # since monitoring node is started last (after db nodes and loader) we can't actually set the timeout
        # for starting the alert manager thread (since it depends on DB cluster size and num of loaders)
        node.start_alert_manager_thread()  # remove when start task threads will be started after node setup
        if self.manager_on_monitor_node:
            self.install_scylla_manager(node)

    def node_startup(self, node, **kwargs):
        pass

    def install_scylla_manager(self, node):
        if self.params.get("scylla_repo_m"):
            scylla_repo = self.params.get("scylla_repo_m")
        else:
            manager_scylla_backend_version = self.params.get("manager_scylla_backend_version")
            scylla_repo = get_manager_scylla_backend(manager_scylla_backend_version, node.distro)
        # The monitoring image ships its own, independently versioned scylla-node-exporter
        # (epoch based, e.g. `1:1.11.1-2`). The manager backend is an older Scylla release
        # whose `scylla` package still pins it exactly -- `Depends: scylla-node-exporter
        # (= 2025.4.10-...)` -- and the package manager will not downgrade across the epoch,
        # so the install dies with "held broken packages". Drop it first; install_scylla
        # pulls the matching version back in as a dependency.
        node.remove_package("scylla-node-exporter")
        node.install_scylla(scylla_repo=scylla_repo)
        package_path = self.params.get("scylla_mgmt_pkg")
        if package_path:
            node.remoter.run(f"mkdir -p {package_path}")
            node.remoter.send_files(src=f"{package_path}*.rpm", dst=package_path)
        node.install_mgmt(package_url=package_path)
        self.nodes[0].wait_manager_server_up()

    def configure_ngrok(self):
        port = self.local_metrics_addr.split(":")[1]

        requests.delete("http://localhost:4040/api/tunnels/sct")

        tunnel = {"addr": port, "proto": "http", "name": "sct", "bind_tls": False}
        res = requests.post("http://localhost:4040/api/tunnels", json=tunnel)
        assert res.ok, f"failed to add a ngrok tunnel [{res}, {res.text}]"
        ngrok_address = res.json()["public_url"].replace("http://", "")

        return f"{ngrok_address}:80"

    def set_local_sct_ip(self):
        ngrok_name = self.params.get("sct_ngrok_name")
        if ngrok_name:
            return self.configure_ngrok()

        sct_public_ip = self.params.get("sct_public_ip")
        if sct_public_ip:
            return sct_public_ip + ":" + self.local_metrics_addr.split(":")[1]
        else:
            return self.local_metrics_addr

    def _allow_runner_metrics_ports_on_oci(self) -> None:
        if self.params.get("cluster_backend") != "oci" or not self.sct_ip_port:
            return

        match = re.search(r"(\d+)$", self.sct_ip_port)
        if not match:
            self.log.warning("Failed to parse SCT metrics port from '%s'", self.sct_ip_port)
            return

        metrics_port = match.group(1)
        cmd = dedent(f"""
            sudo iptables -C INPUT -p tcp --dport 9100 -j ACCEPT || sudo iptables -I INPUT -p tcp --dport 9100 -j ACCEPT
            sudo iptables -C INPUT -p tcp --dport {metrics_port} -j ACCEPT || sudo iptables -I INPUT -p tcp --dport {metrics_port} -j ACCEPT
            sudo ip6tables -C INPUT -p tcp --dport 9100 -j ACCEPT || sudo ip6tables -I INPUT -p tcp --dport 9100 -j ACCEPT
            sudo ip6tables -C INPUT -p tcp --dport {metrics_port} -j ACCEPT || sudo ip6tables -I INPUT -p tcp --dport {metrics_port} -j ACCEPT
            sudo ufw allow 9100/tcp || true
            sudo ufw allow {metrics_port}/tcp || true
        """)
        LOCALRUNNER.run(cmd, ignore_status=True)

    @wait_for_init_wrap
    def wait_for_init(self, *args, **kwargs):
        pass

    def install_scylla_monitoring_prereqs(self, node):
        prepared_image = node.remoter.run("test -e ~/PREPARED-MONITOR", ignore_status=True)
        if prepared_image.ok or self.is_formal_monitor_image:
            node.log.debug("Skip monitor `install_scylla_monitoring_prereqs` for using a prepared AMI")
            if self.is_formal_monitor_image:
                # own the monitoring folder, since in some of the images (GCE), it's under the same user we
                # are using for testing
                user = node.ssh_login_info["user"]
                node.remoter.sudo(f"chown -R {user}:{user} {self.monitor_install_path_base}")

                node.install_package("unzip")
                node.remoter.run("sudo usermod -aG docker $USER", change_context=True)
                node.remoter.run(cmd="sudo systemctl restart docker", timeout=60)
                docker_hub_login(remoter=node.remoter)
            return

        missing = node.remoter.run(shell_script_cmd(MONITOR_PREREQS_PROBE, quote="'"), verbose=False).stdout.split()
        node.log.info("Missing monitor prerequisites: %s", missing or "none")

        # node_setup refreshed the repo cache just before
        if packages := [item for item in missing if item in MONITOR_PREREQ_PACKAGES]:
            node.install_package(" ".join(packages))

        if "python-libs" in missing:
            node.remoter.sudo(shell_script_cmd(MONITOR_PYTHON_LIBS_INSTALL_SCRIPT, quote="'"))

        if docker_problem := {"docker", "docker-group"}.intersection(missing):
            if not self.owns_host:
                raise NodeSetupFailed(node=node, error_msg=DOCKER_UNUSABLE)
            if "docker" in docker_problem:
                node.remoter.sudo(shell_script_cmd(DOCKER_INSTALL_SCRIPT, quote="'"))
            node.remoter.run("sudo usermod -aG docker $USER", change_context=True)

        node.node_exporter_port = self.install_node_exporter(node)

        docker_hub_login(remoter=node.remoter)

    @staticmethod
    def install_node_exporter(node) -> int:
        # The monitor's own target is its private address
        return NodeExporterSetup().install(node, scrape_host=normalize_ipv6_url(node.private_ip_address))

    def preflight_check(self, node):
        """Fail before any image pull or container start if the host can't run the monitoring stack."""
        docker_host_preflight(node, self.params, "monitor")
        # A formal monitoring image may start its own stack at boot, on these same ports
        if not self.is_formal_monitor_image:
            ensure_monitoring_ports_free(node)

    def download_scylla_monitoring(self, node):
        install_script = dedent(
            f"""
            rm -rf {self.monitor_install_path_base}
            mkdir -p {self.monitor_install_path_base}
            cd {self.monitor_install_path_base}
            {curl_with_retry(f"https://github.com/scylladb/scylla-monitoring/archive/{self.monitor_branch}.zip", follow_redirects=True, fail_early=True, output=f"{self.monitor_branch}.zip")}
            rm -rf ./tmp {self.monitor_install_path} 2>/dev/null
            unzip {self.monitor_branch}.zip -d ./tmp
            mv ./tmp/scylla-monitoring-{self.monitor_branch}/ {self.monitor_install_path}
            rm -rf ./tmp 2>/dev/null
        """
        )
        node.remoter.run("bash -ce '%s'" % install_script)
        if node.distro.is_ubuntu:
            node.remoter.run(f'sed -i "s/python3/python3.6/g" {self.monitor_install_path}/*.py')

    @property
    def monitoring_template(self) -> Path:
        return Path(get_data_dir_path("monitoring-dash-template.json"))

    def configure_overview_template(self, node: BaseNode):
        def contains_alert_table(group):
            return any(
                row.get("class") == "row"
                and len(row.get("panels", [])) > 0
                and row["panels"][0].get("class", "") == "alert_table"
                for row in group.get("rows", [])
            )

        with remote_file(
            remoter=node.remoter,
            remote_path=str((self.monitor_install_path / "grafana" / "scylla-overview.template.json").absolute()),
        ) as file:
            sct_addon_template = json.load(self.monitoring_template.open("rt"))
            template = json.load(file)
            try:
                template["dashboard"]["spec/title"] = (
                    f"[{self.json_file_params_for_replace['$test_name']}] SCT Metrics & Cluster Overview"
                )
            except KeyError:
                LOGGER.warning("Unable to set title for overview dashboard - key not found")

            rows = template["dashboard"]["rows"]
            index = next((i for i, group in enumerate(rows) if contains_alert_table(group)), -1)
            if index < 0:
                LOGGER.warning("Unable to find the cluster overview row - appending SCT rows at the end")
                index = len(rows) - 1
            template["dashboard"]["rows"] = [*rows[: index + 1], *sct_addon_template["rows"], *rows[index + 1 :]]

            template["dashboard"].setdefault("spec/variables", []).extend(sct_addon_template["variables"])

            try:
                variable = next(
                    var
                    for var in template["dashboard"]["spec/variables"]
                    if var.get("kind", "") == "CustomVariable" and var.get("spec", {}).get("name", "") == "by"
                )
                for value in variable["spec"]["options"]:
                    value["selected"] = False
                variable["spec"]["current"]["text"] = "Instance"
                variable["spec"]["current"]["value"] = "instance"
                by_instance_option = next(opt for opt in variable["spec"]["options"] if opt["text"] == "Instance")
                by_instance_option["selected"] = True
            except StopIteration, KeyError:
                LOGGER.warning("Unable to change defaults for the template", exc_info=True)

            template["dashboard"].setdefault("spec/annotations", []).extend(sct_addon_template["annotations"])

            file.seek(0)
            file.truncate()
            json.dump(template, file, indent=4)

        script = dedent(f"""
            cd -P {self.monitor_install_path}
            ./generate-dashboards.sh -F -v {self.monitor_branch or self.monitoring_version or "master"} -P "sct-tests"
        """)
        node.remoter.run(f"bash -ce '{script}'")

    @staticmethod
    def _build_xcloud_scrape_config(promproxy_config):
        """Build the scrape job from the Scylla Cloud promproxy config."""
        scrape_configs = (yaml.safe_load(promproxy_config) or {}).get("scrape_configs") or []
        return scrape_configs[0] if scrape_configs else None

    @staticmethod
    def _build_xcloud_cluster_relabel_config(xcloud_scrape_config):
        """Create a relabel rule that adds the Scylla Cloud cluster label to SCT-scraped metrics."""
        if match := re.search(r"/cluster/(\d+)/", xcloud_scrape_config.get("metrics_path") or ""):
            return {
                "source_labels": ["cluster"],
                "regex": "^$",
                "target_label": "cluster",
                "replacement": f"#{match[1]}",
            }
        return None

    def configure_scylla_monitoring(self, node, sct_metrics=True, alert_manager=True):  # noqa: PLR0914
        cloud_prom_bearer_token = self.params.get("cloud_prom_bearer_token")

        if sct_metrics and not self.params.get("reuse_cluster"):
            temp_dir = tempfile.mkdtemp()
            template_fn = "prometheus.yml.template"
            prometheus_yaml_template = os.path.join(self.monitor_install_path, "prometheus", template_fn)
            local_template_tmp = os.path.join(temp_dir, template_fn + ".orig")
            local_template = os.path.join(temp_dir, template_fn)
            node.remoter.receive_files(src=prometheus_yaml_template, dst=local_template_tmp)
            with open(local_template_tmp, encoding="utf-8") as output_file:
                templ_yaml = yaml.safe_load(output_file)
                self.log.debug("Configs %s" % templ_yaml)

            def update_scrape_configs(base_scrape_configs, static_config_list, job_name="node_exporter"):
                for i, scrape_config in enumerate(base_scrape_configs):
                    # NOTE: monitoring-4.7 expects that node export metrics are part of exactly the "node_export" job
                    if scrape_config.get("job_name", "unknown") != job_name:
                        continue
                    if "static_configs" not in scrape_config:
                        base_scrape_configs[i]["static_configs"] = []
                    base_scrape_configs[i]["static_configs"] += static_config_list
                    break
                else:
                    base_scrape_configs.append(
                        {
                            "job_name": "node_exporter",
                            "honor_labels": True,
                            "static_configs": static_config_list,
                        }
                    )

            scrape_configs = templ_yaml["scrape_configs"]

            if cloud_prom_bearer_token:
                cloud_prom_path = self.params.get("cloud_prom_path")
                cloud_prom_host = self.params.get("cloud_prom_host")
                scrape_configs.append(
                    dict(
                        job_name="scylla_cloud_cluster",
                        honor_labels=True,
                        scrape_interval="15s",
                        metrics_path=cloud_prom_path,
                        scheme="https",
                        params={"match[]": ['{job=~".+"}']},
                        bearer_token=cloud_prom_bearer_token,
                        static_configs=[dict(targets=[cloud_prom_host])],
                    )
                )

            if self.params.get("cluster_backend") == "xcloud" and self.promproxy_config:
                if xcloud_config := self._build_xcloud_scrape_config(self.promproxy_config):
                    scrape_configs.append(xcloud_config)
                    if cluster_relabel := self._build_xcloud_cluster_relabel_config(xcloud_config):
                        for scrape_config in scrape_configs:
                            if scrape_config.get("job_name") == "node_exporter":
                                scrape_config.setdefault("metric_relabel_configs", []).append(cluster_relabel)
                                break
                    else:
                        self.log.warning(
                            "Could not derive cluster id from promproxy config; "
                            "non-DB node metrics will not be visible on host dashboards"
                        )

            if self.params.get("gemini_cmd"):
                gemini_loader_targets_list = [
                    "%s:2112" % getattr(node, self.DB_NODES_IP_ADDRESS) for node in self.targets["loaders"].nodes
                ]
                scrape_configs.append(
                    dict(
                        job_name="gemini_metrics",
                        honor_labels=True,
                        static_configs=[dict(targets=gemini_loader_targets_list)],
                    )
                )

            if self.uses_spresso:
                from sdcm.stress.spresso_thread import SPRESSO_METRICS_PORTS  # noqa: PLC0415 - circular dependency

                # Loaders that share a host, such as the docker loaders, share its ports: one target per host and port.
                spresso_targets = sorted(
                    {
                        f"{normalize_ipv6_url(node.ip_address)}:{port}"
                        for node in self.targets["loaders"].nodes
                        for port in SPRESSO_METRICS_PORTS
                    }
                )
                scrape_configs.append(
                    dict(
                        job_name="spresso_metrics",
                        honor_labels=True,
                        static_configs=[dict(targets=spresso_targets)],
                    )
                )

            nosqlbench_cmds = self.params.get("stress_cmd")
            if nosqlbench_cmds and "nosqlbench" in nosqlbench_cmds[0]:
                graphite_exporter_target_list = [f"{node.ip_address}:9108" for node in self.targets["loaders"].nodes]
                scrape_configs.append(
                    dict(
                        job_name="nosqlbench_metrics",
                        honor_labels=True,
                        static_configs=[dict(targets=graphite_exporter_target_list)],
                    )
                )

            # Add Cassandra exporter targets if db_cluster is a Cassandra cluster
            from sdcm.cluster_cassandra import BaseCassandraCluster  # noqa: PLC0415 - circular dependency

            if isinstance(self.targets["db_cluster"], BaseCassandraCluster):
                from sdcm.cassandra_exporter_setup import CASSANDRA_EXPORTER_PORT  # noqa: PLC0415

                cassandra_targets = [
                    f"{getattr(n, self.DB_NODES_IP_ADDRESS)}:{CASSANDRA_EXPORTER_PORT}"
                    for n in self.targets["db_cluster"].nodes
                ]
                scrape_configs.append(
                    dict(
                        job_name="cassandra_exporter",
                        honor_labels=True,
                        static_configs=[dict(targets=cassandra_targets)],
                    )
                )

            if self.sct_ip_port:
                self._allow_runner_metrics_ports_on_oci()
                sct_targets = [{"targets": [self.sct_ip_port], "labels": {"dc": "sct-runner"}}]
                update_scrape_configs(scrape_configs, sct_targets)
            with open(local_template, "w", encoding="utf-8") as output_file:
                yaml.safe_dump(templ_yaml, output_file, default_flow_style=False)  # to remove tag !!python/unicode
            node.remoter.send_files(src=local_template, dst=prometheus_yaml_template, delete_dst=True)

            self.log.debug("Updated prometheus config: %s", templ_yaml)
            LOCALRUNNER.run(f"rm -rf {temp_dir}", ignore_status=True)

        self.reconfigure_scylla_monitoring()
        if alert_manager:
            self.configure_alert_manager(node)

    def configure_alert_manager(self, node):
        alertmanager_conf_file = os.path.join(self.monitor_install_path, "prometheus", "prometheus.rules.yml")
        conf = dedent("""

            # Alert for 99% cassandra stress write spikes
              - alert: CassandraStressWriteTooSlow
                expr: sct_cassandra_stress_write_gauge{type="lat_perc_99"} > 1000
                for: 1s
                labels:
                  severity: "1"
                  sct_severity: "ERROR"
                annotations:
                  description: "Cassandra Stress write latency more than 1000ms"
                  summary: "Cassandra Stress write latency is more than 1000ms during 1 sec period of time"

            # Alert for YCSB error spikes
              - alert: YCSBTooManyErrors
                expr: sum(rate(sct_ycsb_read_failed_gauge{type="count"}[1m])) > 5 OR sum(rate(sct_ycsb_update_failed_gauge{type="count"}[1m])) > 5  OR sum(rate(sct_ycsb_insert_failed_gauge{type="count"}[1m])) > 5
                for: 1s
                labels:
                  severity: "4"
                  sct_severity: "CRITICAL"
                annotations:
                  description: "YCSB errors more than 5 errors per min"
                  summary:  "YCSB errors more than 5 errors per min"

            # Alert for YCSB validation error spikes
              - alert: YCSBTooManyVerifyErrors
                expr: sum(rate(sct_ycsb_verify_gauge{type="ERROR"}[1m])) > 5 OR sum(rate(sct_ycsb_verify_gauge{type="UNEXPECTED_STATE"}[1m])) > 5
                for: 1s
                labels:
                  severity: "4"
                  sct_severity: "CRITICAL"
                annotations:
                  description: "YCSB verify errors more than 5 errors per min"
                  summary:  "YCSB verify errors more than 5 errors per min"
        """)
        with tempfile.NamedTemporaryFile("w") as alert_cont_tmp_file:
            alert_cont_tmp_file.write(conf)
            alert_cont_tmp_file.flush()
            node.remoter.send_files(src=alert_cont_tmp_file.name, dst=alert_cont_tmp_file.name)
            node.remoter.run("bash -ce 'cat %s >> %s'" % (alert_cont_tmp_file.name, alertmanager_conf_file))

    @retrying(
        n=5,
        sleep_time=10,
        allowed_exceptions=(Failure, UnexpectedExit),
        message="Waiting for restarting scylla monitoring",
    )
    def restart_scylla_monitoring(self, sct_metrics=False):
        for node in self.nodes:
            self.stop_scylla_monitoring(node)
            # We use sct_metrics=False, alert_manager=False since they should be configured once
            self.configure_scylla_monitoring(node, sct_metrics=sct_metrics, alert_manager=False)
            self.start_scylla_monitoring(node)

    @retrying(
        n=5,
        sleep_time=10,
        allowed_exceptions=(Failure, UnexpectedExit),
        message="Waiting for reconfiguring scylla monitoring",
    )
    def reconfigure_scylla_monitoring(self):
        with self._reconfigure_lock:
            scylla_targets_per_dc = {}
            node_export_targets_per_dc = {
                "sct-runner": {
                    "labels": {"dc": "sct-runner"},
                    "targets": [f"{normalize_ipv6_url(get_my_ip())}:9100"],
                }
            }
            if is_minicloud_active(self.params):
                # the runner is the host the guests run on: name it, hosts differ in CPU and disks
                node_export_targets_per_dc["sct-runner"]["labels"]["minicloud_host"] = socket.gethostname()
            for db_node in getattr(self.targets.get("db_cluster"), "nodes", []):
                if db_node.region not in scylla_targets_per_dc:
                    scylla_targets_per_dc[db_node.region] = []
                if db_node.region not in node_export_targets_per_dc:
                    node_export_targets_per_dc[db_node.region] = {"labels": {"dc": db_node.region}, "targets": []}
                db_node_as_target = f"{normalize_ipv6_url(getattr(db_node, self.DB_NODES_IP_ADDRESS))}"
                scylla_targets_per_dc[db_node.region].append(db_node_as_target)

                # NOTE: DB host node metrics
                node_export_targets_per_dc[db_node.region]["targets"].append(db_node_as_target)
                # NOTE: DB node syslog-ng metrics
                node_export_targets_per_dc[db_node.region]["targets"].append(
                    f"{normalize_ipv6_url(getattr(db_node, self.DB_NODES_IP_ADDRESS))}:9577"
                )
            # NOTE: per-dc metrics get configured like the following:
            #       genconfig.py ... -dc dc1:192.168.1.1,192.168.1.2 -dc dc2:192.168.2.1,192.168.2.2
            scylla_targets = ""
            for region, targets_list in scylla_targets_per_dc.items():
                targets = ",".join(targets_list)
                scylla_targets += f"-dc {region}:{targets} "

            # Loaders pick their node_exporter port while the monitors set up, so their targets are written here, where
            # every call (and the one after setup) rewrites them, rather than once in prometheus.yml
            loader_targets_per_dc = {}
            for loader in getattr(self.targets.get("loaders"), "nodes", []):
                if loader_ip_addr := getattr(loader, self.DB_NODES_IP_ADDRESS):
                    loader_targets_per_dc.setdefault(loader.region, {"labels": {"dc": loader.region}, "targets": []})[
                        "targets"
                    ].append(f"{normalize_ipv6_url(loader_ip_addr)}:{loader.node_exporter_port}")
            # With cloud Prometheus the DB targets come from there, only the loaders are scraped from here
            cloud_prometheus = self.params.get("cloud_prom_bearer_token") or (
                self.params.get("cluster_backend") == "xcloud" and self.promproxy_config
            )

            for node in self.nodes:
                if "monitor" not in node_export_targets_per_dc:
                    node_export_targets_per_dc["monitor"] = {"labels": {"dc": "monitor"}, "targets": []}
                node_export_targets_per_dc["monitor"]["targets"].append(
                    f"{normalize_ipv6_url(node.private_ip_address)}:{node.node_exporter_port}"
                )

            for node in self.nodes:
                node.remoter.run(
                    shell_script_cmd(f"""\
                    cd {self.monitor_install_path}
                    mkdir -p {self.monitoring_conf_dir}
                    export PATH=/usr/local/bin:$PATH  # hack to enable running on docker
                    python3 genconfig.py -s -n -d {self.monitoring_conf_dir} {scylla_targets}
                """),
                    verbose=True,
                )

                with node._remote_yaml(
                    f"{self.monitoring_conf_dir}/node_exporter_servers.yml", sudo=False
                ) as exporter_yaml:
                    exporter_yaml.clear()
                    exporter_yaml.extend(loader_targets_per_dc.values())
                    if not cloud_prometheus:
                        exporter_yaml.extend(node_export_targets_per_dc.values())

                if cloud_prometheus:
                    node.remoter.run(
                        shell_script_cmd(f"""\
                        echo "targets: [] " > {self.monitoring_conf_dir}/scylla_servers.yml
                    """),
                        verbose=True,
                    )

                if self.params.get("scylla_rsyslog_setup"):
                    for db_node in self.targets["db_cluster"].nodes:
                        db_node.remoter.sudo(
                            shell_script_cmd(
                                f"[ -f /etc/rsyslog.d/scylla.conf ] || scylla_rsyslog_setup --remote-server {node.ip_address}"
                            ),
                            verbose=True,
                        )

    def _create_manager_prometheus_yaml(self, node):
        manager_prometheus_port = self.params.get("manager_prometheus_port")
        # Manager server prometheus:
        targets = [f"127.0.0.1:{manager_prometheus_port}"] if self.manager_on_monitor_node else []
        full_yaml_string = f"- targets: {json.dumps(targets)}\n"

        node.remoter.run(
            f"echo '{full_yaml_string!s}' > {self.monitor_install_path}/prometheus/scylla_manager_servers.yml"
        )
        # Writing directly to the yaml in the conf dir results in permission denied
        node.remoter.run(
            f"cp {self.monitor_install_path}/prometheus/scylla_manager_servers.yml "
            f"{self.monitoring_conf_dir}/scylla_manager_servers.yml"
        )

    def start_scylla_monitoring(self, node):
        self._create_manager_prometheus_yaml(node=node)
        # Write labels to a file on the remote node so Docker can read them via
        # --label-file, avoiding shell word-splitting issues with values that
        # contain spaces (e.g. billing_project="Trie-based index").
        # start-all.sh expands $DOCKER_PARAM unquoted in `docker run`, so no
        # shell quoting of individual --label flags can survive.
        labels_file = f"{self.monitor_install_path}/docker_labels.txt"
        labels_content = "\n".join(f"{key}={value}" for key, value in node.tags.items())
        node.remoter.run(f"printf '%s' {shlex.quote(labels_content)} > {labels_file}")
        scylla_manager_servers_arg = ""
        if self.params.get("use_mgmt"):
            scylla_manager_servers_arg = f'-N `realpath "{self.monitoring_conf_dir}/scylla_manager_servers.yml"`'

        # clear alert manager configuration to the minimal need config
        with node._remote_yaml(
            f"{self.monitor_install_path}/prometheus/rule_config.yml", sudo=False
        ) as alert_manager_config:
            alert_manager_config.clear()
            alert_manager_config["global"] = dict(resolve_timeout="5m")
            alert_manager_config["route"] = dict(
                receiver="null", group_by=["job"], group_wait="30s", group_interval="5m", repeat_interval="12h"
            )
            alert_manager_config["receivers"] = [{"name": "null"}]

        run_script = dedent(f"""
            cd -P {self.monitor_install_path}
            mkdir -p {self.monitoring_data_dir}
            echo "" > UA.sh
            PATH=$PATH:/usr/sbin ./start-all.sh \
            -D "--label-file {labels_file} --env RENDERING_VIEWPORT_MAX_HEIGHT=15000 --env RENDERING_VIEWPORT_DEVICE_SCALE_FACTOR=4" \
            -s `realpath "{self.monitoring_conf_dir}/scylla_servers.yml"` \
            -n `realpath "{self.monitoring_conf_dir}/node_exporter_servers.yml"` \
            {scylla_manager_servers_arg} \
            -d `realpath "{self.monitoring_data_dir}"` -l -v master,{self.monitoring_version} \
            -b "--web.enable-admin-api --storage.tsdb.retention.time={self.prometheus_retention}" \
            -c 'GF_USERS_DEFAULT_THEME=dark'
        """)
        node.remoter.run("bash -ce '%s'" % run_script, verbose=True)
        self.add_sct_dashboards_to_grafana(node)
        self.save_sct_dashboards_config(node)
        self.save_monitoring_version(node)
        Path(self.sct_dashboard_json_file).unlink(missing_ok=True)
        end_time = self.params["test_duration"] * 60 + time.time() + 120 * 60  # 2h margin
        self.update_default_time_range(time.time(), end_time)

    def save_monitoring_version(self, node):
        node.remoter.run(
            f'echo "{self.monitor_branch}:{self.monitoring_version}" > \
            {self.monitor_install_path}/monitor_version',
            ignore_status=True,
        )

    def add_sct_dashboards_to_grafana(self, node):
        def _register_grafana_json(json_filename):
            base_url = f"http://{normalize_ipv6_url(node.external_address)}:{self.grafana_port}"
            with open(json_filename, encoding="utf-8") as f:
                legacy_payload = json.load(f)
            try:
                result = upload_dashboard(base_url, legacy_payload)
            except requests.ConnectionError:
                # grafana is still starting up, wait_for will call us again
                return False
            if not result.ok:
                LOGGER.warning("failed to register grafana dashboard %s: %s", json_filename, result.text)
            return result.ok

        wait.wait_for(
            _register_grafana_json,
            step=10,
            timeout=self.GRAFANA_DASHBOARD_REGISTER_TIMEOUT,
            text="Waiting to register '%s'..." % self.sct_dashboard_json_file,
            json_filename=self.sct_dashboard_json_file,
            throw_exc=False,
        )
        if gemini_dashboard := self.gemini_dashboard_json_file:
            wait.wait_for(
                _register_grafana_json,
                step=10,
                timeout=self.GRAFANA_DASHBOARD_REGISTER_TIMEOUT,
                text="Waiting to register '%s'..." % gemini_dashboard,
                json_filename=gemini_dashboard,
                throw_exc=False,
            )
        if spresso_dashboard := self.spresso_dashboard_json_file:
            wait.wait_for(
                _register_grafana_json,
                step=10,
                timeout=self.GRAFANA_DASHBOARD_REGISTER_TIMEOUT,
                text="Waiting to register '%s'..." % spresso_dashboard,
                json_filename=spresso_dashboard,
                throw_exc=False,
            )

        # Register Cassandra monitoring dashboard if a Cassandra cluster exists
        from sdcm.cluster_cassandra import BaseCassandraCluster  # noqa: PLC0415 - circular dependency

        if isinstance(self.targets.get("db_cluster"), BaseCassandraCluster):
            cassandra_dash = get_data_dir_path("cassandra-monitoring-dashboard.json")
            if os.path.exists(cassandra_dash):
                wait.wait_for(
                    _register_grafana_json,
                    step=10,
                    timeout=self.GRAFANA_DASHBOARD_REGISTER_TIMEOUT,
                    text="Waiting to register Cassandra dashboard...",
                    json_filename=cassandra_dash,
                    throw_exc=False,
                )

    def save_sct_dashboards_config(self, node):
        sct_monitoring_addons_dir = os.path.join(self.monitor_install_path, "sct_monitoring_addons")

        node.remoter.run(f"mkdir -p {sct_monitoring_addons_dir}", ignore_status=True)
        node.remoter.send_files(src=self.sct_dashboard_json_file, dst=sct_monitoring_addons_dir)
        if gemini_dashboard := self.gemini_dashboard_json_file:
            node.remoter.send_files(src=gemini_dashboard, dst=sct_monitoring_addons_dir)
        if spresso_dashboard := self.spresso_dashboard_json_file:
            node.remoter.send_files(src=spresso_dashboard, dst=sct_monitoring_addons_dir)

        from sdcm.cluster_cassandra import BaseCassandraCluster  # noqa: PLC0415 - avoid circular import

        if isinstance(self.targets.get("db_cluster"), BaseCassandraCluster):
            cassandra_dash = get_data_dir_path("cassandra-monitoring-dashboard.json")
            if os.path.exists(cassandra_dash):
                node.remoter.send_files(src=cassandra_dash, dst=sct_monitoring_addons_dir)

    def update_default_time_range(self, start_timestamp: float, end_timestamp: float) -> None:
        """
        Specify the Grafana time range for all dashboards by updating the JSON files.

        This method will find all JSON files in the `grafana/build/<subdir>` directories and replace
        the "from" and "to" time range values with the provided start and end timestamps.
        """
        if not self.nodes:
            return  # no monitor nodes
        start_iso = datetime.fromtimestamp(start_timestamp, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        end_iso = datetime.fromtimestamp(end_timestamp, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        cmd = (
            f"find {os.path.join(self.monitor_install_path, 'grafana/build/')} -name '*.json' -exec "
            f'sed -i \'s/"from": "[^"]*"/"from": "{start_iso}"/; '
            f's/"to": "[^"]*"/"to": "{end_iso}"/\' {{}} +'
        )
        for node in self.nodes:
            try:
                node.remoter.run(cmd)
            except Exception:
                LOGGER.error(f"Failed to update time range for Grafana dashboards on {node}", exc_info=True)

    @log_run_info
    def install_scylla_monitoring(self, node):
        self.install_scylla_monitoring_prereqs(node)
        self.preflight_check(node)
        if not self.is_formal_monitor_image:
            self.download_scylla_monitoring(node)

    def _grafana_annotations_url(self, node):
        return f"http://{normalize_ipv6_url(node.grafana_address)}:{self.grafana_port}{GRAFANA_ANNOTATIONS_API_PATH}"

    def get_grafana_annotations(self, node):
        try:
            res = create_retry_session().get(
                url=f"{self._grafana_annotations_url(node)}?limit=10000", timeout=DEFAULT_GRAFANA_TIMEOUT
            )
            if res.ok:
                return res.content
        except Exception as ex:  # noqa: BLE001
            LOGGER.warning("unable to get grafana annotations [%s]", str(ex))
        return ""

    def set_grafana_annotations(self, node, annotations_data):
        res = create_retry_session().post(
            url=self._grafana_annotations_url(node),
            data=annotations_data,
            headers={"Content-Type": "application/json"},
            timeout=DEFAULT_GRAFANA_TIMEOUT,
        )
        self.log.info("posting annotations result: %s", res)

    def stop_scylla_monitoring(self, node):
        kill_script = dedent(f"""
            cd {self.monitor_install_path}
            ./kill-all.sh
        """)
        node.remoter.run("bash -ce '%s'" % kill_script)

    def get_grafana_screenshots_from_all_monitors(self, test_start_time: Optional[float] = None) -> list[str]:
        """Take screenshot of the Grafana per-server-metrics dashboard and upload to S3"""
        if not test_start_time:
            self.log.error("No start time for test")
            return {}

        screenshot_links = []
        for node in self.nodes:
            screenshot_links.extend(self.get_grafana_screenshots(node, test_start_time))

        return screenshot_links

    def get_grafana_screenshots(self, node: BaseNode, test_start_time: float) -> list[str]:
        screenshot_links = []
        date_time = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

        screenshot_collector = GrafanaScreenShot(name="grafana-screenshot", test_start_time=test_start_time)
        screenshot_collector.set_params(self.params)
        screenshot_files = screenshot_collector.collect(node, self.logdir)
        for screenshot in screenshot_files:
            s3_path = f"{self.test_config.test_id()}/{date_time}"
            screenshot_links.append(S3Storage().upload_file(screenshot, s3_path))

        return screenshot_links

    def upload_annotations_to_s3(self):
        annotations_url = ""
        if not self.nodes:
            return annotations_url
        try:
            annotations = self.get_grafana_annotations(self.nodes[0])
            if annotations:
                annotations_url = S3Storage().generate_url("annotations.json", self.monitor_id)
                self.log.info(f"Uploading 'annotations.json' to {annotations_url}")
                response = requests.put(
                    annotations_url, data=annotations, headers={"Content-type": "application/json; charset=utf-8"}
                )
                response.raise_for_status()
        except Exception:
            self.log.exception("failed to upload annotations to S3")

        return annotations_url

    @log_run_info
    def download_monitor_data(self) -> str:
        if not self.nodes:
            return ""
        try:
            prometheus = PrometheusSnapshots(name="prometheus_snapshot")
            prometheus.set_params(self.params)
            if snapshot_archive := prometheus.collect(self.nodes[0], self.logdir):
                self.log.debug("Snapshot local path: %s", snapshot_archive)
                return upload_archive_to_s3(snapshot_archive, self.monitor_id)
        except Exception as details:  # noqa: BLE001
            self.log.error("Error downloading prometheus data dir: %s", details)
        return ""


class NoMonitorSet:
    def __init__(self):
        self.log = SDCMAdapter(LOGGER, extra={"prefix": str(self)})
        self.nodes = []

    def __str__(self):
        return "NoMonitorSet"

    def wait_for_init(self):
        self.log.info("Monitor nodes disabled for this run")

    def get_backtraces(self):
        pass

    def get_monitor_snapshot(self):
        pass

    def reconfigure_scylla_monitoring(self):
        pass

    def download_monitor_data(self):
        pass

    def destroy(self):
        pass

    def collect_logs(self, storage_dir):
        pass

    def get_grafana_screenshots_from_all_monitors(self, test_start_time=None):
        return []

    def update_default_time_range(self, start_timestamp: float, end_timestamp: float) -> None:
        pass


class LocalNode(BaseNode):
    def __init__(
        self,
        name,
        parent_cluster,
        ssh_login_info=None,
        base_logdir=None,
        node_prefix=None,
        dc_idx=0,
        rack=0,
        after_config=None,
    ):
        super().__init__(
            name=name,
            parent_cluster=parent_cluster,
            ssh_login_info=ssh_login_info,
            base_logdir=base_logdir,
            node_prefix=node_prefix,
            dc_idx=dc_idx,
            rack=rack,
            after_config=after_config,
        )

    @property
    def network_interfaces(self):
        raise NotImplementedError()

    def _init_port_mapping(self):
        pass

    def wait_for_cloud_init(self):
        pass

    def _init_remoter(self, ssh_login_info):
        self.remoter = LOCALRUNNER

    def _refresh_instance_state(self):
        return ["127.0.0.1"], ["127.0.0.1"]

    @property
    def vm_region(self):
        return "local"

    @property
    def region(self):
        return "local"

    def set_keep_alive(self):
        pass

    def restart(self):
        pass

    def _get_ipv6_ip_address(self):
        pass

    def check_spot_termination(self):
        pass

    @property
    def private_dns_name(self):
        raise NotImplementedError()

    @property
    def public_dns_name(self) -> str:
        raise NotImplementedError()


class LocalK8SHostNode(LocalNode):
    def configure_remote_logging(self):
        self.log.debug("No need to configure remote logging on k8s")

    @property
    def private_dns_name(self):
        raise NotImplementedError()

    @property
    def public_dns_name(self) -> str:
        raise NotImplementedError()

    @property
    def network_interfaces(self):
        raise NotImplementedError()
