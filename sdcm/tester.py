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
import configparser
import contextlib
import importlib
import json
import logging
import os
import random
import re
import shutil
import signal
import sys
import threading
import time
import traceback
import unittest
from collections import defaultdict
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from copy import deepcopy
from functools import cache, partial, wraps
from pathlib import Path
from typing import Any, List, NamedTuple, Optional, Union
from uuid import uuid4

import botocore
import pytest
import yaml
from cassandra import ConsistencyLevel
from cassandra.cluster import Session
from cassandra.concurrent import execute_concurrent_with_args
from invoke.exceptions import Failure, UnexpectedExit

from argus.client.base import ArgusClientError
from argus.client.sct.client import ArgusSCTClient
from argus.client.sct.types import LogLink, Package
from argus.common.enums import TestStatus
from sdcm import cluster_baremetal, cluster_docker, cluster_k8s, nemesis, wait
from sdcm.cassandra_harry_thread import CassandraHarryThread
from sdcm.cdclog_reader_thread import CDCLogReaderThread
from sdcm.cluster import (
    MINUTE_IN_SEC,
    SCYLLA_DIR,
    BaseCluster,
    BaseLoaderSet,
    BaseMonitorSet,
    BaseNode,
    BaseScyllaCluster,
    NoMonitorSet,
    TestConfig,
    UserRemoteCredentials,
)
from sdcm.cluster_aws import CassandraAWSCluster, LoaderSetAWS, MonitorSetAWS, ScyllaAWSCluster, VectorStoreSetAWS
from sdcm.cluster_azure import LoaderSetAzure, MonitorSetAzure, ScyllaAzureCluster
from sdcm.cluster_cassandra import BaseCassandraCluster
from sdcm.cluster_cloud import ScyllaCloudCluster
from sdcm.cluster_gce import LoaderSetGCE, MonitorSetGCE, ScyllaGCECluster
from sdcm.cluster_k8s import eks, gke, mini_k8s
from sdcm.cluster_k8s.eks import MonitorSetEKS
from sdcm.cluster_oci import LoaderSetOci, MonitorSetOci, ScyllaOciCluster
from sdcm.commit_log_check_thread import CommitLogCheckThread
from sdcm.cql_stress_cassandra_stress_thread import CqlStressCassandraStressThread
from sdcm.db_stats import PrometheusDBStats
from sdcm.exceptions import CapacityReservationError, TestFailedByEvents
from sdcm.gemini_thread import GeminiStressThread
from sdcm.kafka.kafka_cluster import LocalKafkaCluster
from sdcm.kafka.kafka_consumer import KafkaCDCReaderThread
from sdcm.kafka.kafka_producer import KafkaProducerThread, KafkaValidatorThread
from sdcm.kcl_thread import CompareTablesSizesThread, KclStressThread
from sdcm.keystore import KeyStore
from sdcm.logcollector import (
    BaseSCTLogCollector,
    CassandraLogCollector,
    KubernetesAPIServerLogCollector,
    KubernetesLogCollector,
    KubernetesMustGatherLogCollector,
    LoaderLogCollector,
    MonitorLogCollector,
    PythonSCTLogCollector,
    ScyllaLogCollector,
    SirenManagerLogCollector,
    VectorStoreLogCollector,
)
from sdcm.mgmt import get_scylla_manager_tool
from sdcm.nemesis.utils.node_allocator import NemesisNodeAllocator
from sdcm.nosql_thread import NoSQLBenchStressThread
from sdcm.provision.aws.az_resolver import (
    AZResolver,
    run_pre_flight_capacity_probe,
)
from sdcm.provision.aws.capacity_errors import (
    InstanceTerminatedAtLaunchError,
    ProvisioningCapacityExhausted,
    RegionAMINotFoundError,
    is_capacity_error,
)
from sdcm.provision.aws.capacity_reservation import SCTCapacityReservation
from sdcm.provision.aws.dedicated_host import SCTDedicatedHosts
from sdcm.provision.aws.emr_provisioner import EmrClusterProvisioner, ensure_emr_roles
from sdcm.provision.aws.region_fallback import (
    cleanup_region,
    enforce_single_region_gate,
    restore_region,
    switch_region,
)
from sdcm.provision.aws.utils import terminate_stray_test_instances
from sdcm.provision.azure.kms_provider import AzureKmsProvider
from sdcm.provision.azure.provisioner import AzureProvisioner
from sdcm.provision.azure.utils import azure_provisioner_config
from sdcm.provision.common.fallback import is_az_fallback_enabled, is_region_fallback_enabled
from sdcm.provision.common.oracle import (
    ORACLE_IMAGE_PARAMS,
    ORACLE_INSTANCE_TYPE_PARAMS,
    ORACLE_USER_PREFIX_SUFFIX,
)
from sdcm.provision.gce import region_fallback as gce_region_fallback
from sdcm.provision.gce.kms_provider import GcpKmsProvider
from sdcm.provision.gce.provisioner import GceProvisioner
from sdcm.provision.gce.zone_resolver import GceAZResolver
from sdcm.provision.helpers.certificate import (
    CA_CERT_FILE,
    CLIENT_FACING_CERTFILE,
    CLIENT_FACING_KEYFILE,
    SCYLLA_SSL_CONF_DIR,
    cleanup_ssl_config,
    create_ca,
    update_certificate,
)
from sdcm.provision.network_configuration import ssh_connection_ip_type
from sdcm.provision.oci.provisioner import OciProvisioner
from sdcm.provision.provisioner import (
    OperationPreemptedError,
    ProvisionError,
    ProvisionUnrecoverableError,
    provisioner_factory,
)
from sdcm.remote import LOCALRUNNER, RemoteCmdRunnerBase
from sdcm.reporting.tooling_reporter import MinicloudVersionReporter, PythonDriverReporter
from sdcm.scan_operation_thread import ScanOperationThread
from sdcm.sct_config import init_and_verify_sct_config
from sdcm.sct_events import Severity
from sdcm.sct_events.events_analyzer import stop_events_analyzer
from sdcm.sct_events.file_logger import get_events_grouped_by_category, get_logger_event_summary
from sdcm.sct_events.grafana import start_posting_grafana_annotations
from sdcm.sct_events.group_common_events import oversized_allocation_filter
from sdcm.sct_events.setup import (
    enable_default_filters,
    enable_teardown_filters,
    start_events_device,
    stop_events_device,
)
from sdcm.sct_events.system import (
    InfoEvent,
    SpotTerminationEvent,
    TestFrameworkEvent,
    TestResultEvent,
    TestTimeoutEvent,
)
from sdcm.scylla_bench_thread import ScyllaBenchThread
from sdcm.spark_migrator import build_spark4_bootstrap_actions
from sdcm.stress.latte_thread import LatteStressThread
from sdcm.stress_thread import (
    CassandraStressThread,
    apply_gemini_stress_duration,
    extract_gemini_seed,
    get_timeout_from_stress_cmd,
)
from sdcm.teardown_validators import teardown_validators_list
from sdcm.tombstone_gc_verification_thread import TombstoneGcVerificationThread
from sdcm.utils import alternator
from sdcm.utils.action_logger import get_action_logger
from sdcm.utils.alternator.consts import NO_LWT_TABLE_NAME
from sdcm.utils.argus import ReplayOnlyArgusSCTClient, is_test_error, report_scylla_yaml_to_argus
from sdcm.utils.auth_context import temp_authenticator
from sdcm.utils.aws_kms import AwsKms
from sdcm.utils.aws_region import AwsRegion
from sdcm.utils.aws_utils import (
    ec2_ami_get_root_device_name,
    get_common_params,
    get_ec2_services,
    init_db_info_from_params,
    init_monitoring_info_from_params,
)
from sdcm.utils.ci_tools import get_job_name, get_job_url
from sdcm.utils.cloud_catalog.cost import estimate_run_cost
from sdcm.utils.cluster_config import ConfigScope, set_cluster_config
from sdcm.utils.common import (
    change_default_password,
    download_dir_from_cloud,
    download_encrypt_keys,
    get_data_dir_path,
    get_post_behavior_actions,
    get_testrun_status,
    make_threads_be_daemonic_by_default,
    parse_python_thread_command,
    rows_to_list,
    wait_ami_available,
)
from sdcm.utils.cost_reporting import report_estimated_cost
from sdcm.utils.cql_utils import cql_quote_if_needed
from sdcm.utils.database_query_utils import PartitionsValidationAttributes, fetch_all_rows
from sdcm.utils.decorators import log_run_info, measure_time, optional_stage, retrying
from sdcm.utils.features import is_tablets_feature_enabled
from sdcm.utils.gce_utils import get_gce_compute_instances_client
from sdcm.utils.get_username import get_username
from sdcm.utils.git import clone_repo, get_git_commit_id, get_git_status_info
from sdcm.utils.hdrhistogram import (
    make_hdrhistogram_summary,
    make_hdrhistogram_summary_by_interval,
)
from sdcm.utils.issues import SkipPerIssues
from sdcm.utils.ldap import (
    LDAP_BASE_OBJECT,
    LDAP_PASSWORD,
    LDAP_ROLE,
    LDAP_USERS,
    LdapConfigurationError,
    LdapServerType,
)
from sdcm.utils.log import configure_logging, handle_exception
from sdcm.utils.log_time_consistency import DbLogTimeConsistencyAnalyzer
from sdcm.utils.minicloud.config import MinicloudConfig
from sdcm.utils.minicloud.endpoint import is_minicloud_active
from sdcm.utils.minicloud.manager import MinicloudManager, resolve_minicloud_sizing
from sdcm.utils.minicloud.sizing import host_record, load_sizing_record, submit_minicloud_sizing_to_argus
from sdcm.utils.net import get_my_ip, get_sct_runner_ip
from sdcm.utils.object_storage import drop_object_storage_keyspaces, object_storage_endpoints
from sdcm.utils.operations_thread import ThreadParams
from sdcm.utils.parallel_object import ParallelObject
from sdcm.utils.replication_strategy_utils import LocalReplicationStrategy, NetworkTopologyReplicationStrategy
from sdcm.utils.sstable.s3_uploader import upload_system_table_to_s3
from sdcm.utils.subtest_utils import SUBTESTS_FAILURES
from sdcm.utils.tablets.common import TabletsConfiguration
from sdcm.utils.threads_and_processes_alive import (
    gather_live_processes_and_dump_to_file,
    gather_live_threads_and_dump_to_file,
)
from sdcm.utils.version_utils import (
    ComparableScyllaVersion,
    get_relocatable_pkg_url,
)
from sdcm.xcloud.api_client import ScyllaCloudAPIClient
from sdcm.ycsb_thread import YcsbStressThread
from test_lib.compaction import CompactionStrategy

# latte --duration/-d with a time value (240m, 1h30m); a cycle count has no unit and is left alone
LATTE_TIME_DURATION_RE = r"\s(?:--duration|-d)[ =](?:\d+[smhd])+(?=\s|$)"
CLUSTER_CLOUD_IMPORT_ERROR = ""
try:
    import cluster_cloud
except ImportError as import_exc:
    cluster_cloud = None
    CLUSTER_CLOUD_IMPORT_ERROR = str(import_exc)

try:
    from botocore.vendored.requests.packages.urllib3.contrib.pyopenssl import extract_from_urllib3

    # Don't use pyOpenSSL in urllib3 - it causes an ``OpenSSL.SSL.Error``
    # exception when we try an API call on an idled persistent connection.
    # See https://github.com/boto/boto3/issues/220
    extract_from_urllib3()
except ImportError:
    pass


TEST_LOG = logging.getLogger(__name__)

# timeout for the full scylla-doctor collection during failure handling
SCYLLA_DOCTOR_TEARDOWN_TIMEOUT = 30 * 60

# scylla-server helper that runs a system-wide `perf record`, rotating its output daily
PERF_COLLECTOR_SERVICE = "scylla-perf-collector"

# the frame of the reactor task queue growth that minicloud runs hit in teardown
MINICLOUD_TASK_QUEUE_ALLOCATION_SYMBOL = (
    "seastar::shared_future<seastar::with_clock<seastar::lowres_clock>>::shared_state::run_and_dispose"
)

PYTHON_THREAD_LIST = (KafkaCDCReaderThread, KafkaProducerThread, KafkaValidatorThread)


def _chained_preemption(exc: BaseException | None) -> OperationPreemptedError | None:
    """The OperationPreemptedError in *exc*'s cause/context chain, if any."""
    while exc is not None:
        if isinstance(exc, OperationPreemptedError):
            return exc
        exc = exc.__cause__ or exc.__context__
    return None


def teardown_on_exception(method):
    """
    Ensure that resources used in test are cleaned upon unhandled exceptions. and every process are stopped, and logs
    are uploaded

    :param method: ScyllaClusterTester method to wrap.
    :return: Wrapped method.
    """

    @wraps(method)
    def wrapper(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except (Exception, CriticalTestFailure) as exc:
            # unittest skips tearDown after a failed setUp, so this is where it runs for a test killed during setUp,
            # also by a CriticalTestFailure (SCT-1734). A CriticalEventFailure comes from the SIGUSR2 handler after a
            # CRITICAL event killed the test: that event is already published and the failure recorded. A
            # CriticalTestFailure raised directly, as when provisioning exhausts every AZ or region, gets its event
            # here like any other exception, or Argus would mark the run as passed.
            if not isinstance(exc, CriticalEventFailure):
                # Provisioning errors are always forced to CRITICAL to trigger
                # EventsAnalyzer interrupts (exc.severity is NOT preserved for them).
                # Non-provisioning exceptions forward exc.severity when present;
                # otherwise leave as None so TestFrameworkEvent defaults to ERROR.
                if isinstance(exc, (ProvisionError, ProvisionUnrecoverableError)):
                    severity = Severity.CRITICAL
                else:
                    severity = getattr(exc, "severity", None)
                TestFrameworkEvent(
                    source=args[0].__class__.__name__,
                    source_method="SetUp",
                    exception=exc,
                    severity=severity,
                ).publish_or_dump()
                # A spot preemption that reached setUp is final - the on-demand fallback already had its chance - so
                # report it as one: `spot-retry-decision` only reads SpotTerminationEvent (SCT-707).
                if preemption := _chained_preemption(exc):
                    SpotTerminationEvent(node="provisioning", message=str(preemption)).publish_or_dump()
            TEST_LOG.exception("Exception in %s. Will call tearDown", method.__name__)
            # Try to initialize Argus if it hasn't been done yet, so the failure
            # is reported with proper TEST_ERROR status.
            tester = args[0]
            if hasattr(tester, "params") and tester.params and not hasattr(tester, "argus_heartbeat_stop_signal"):
                try:
                    if not tester.test_config.test_id():
                        reuse_id = tester.params.get("reuse_cluster")
                        tester.test_config.set_test_id(reuse_id or tester.params.get("test_id") or uuid4())
                    tester.init_argus_run()
                    tester.argus_heartbeat_stop_signal = tester.start_argus_heartbeat_thread()
                except Exception:  # noqa: BLE001
                    TEST_LOG.warning("Failed to initialize Argus for error reporting", exc_info=True)
            args[0].tearDown()
            raise

    return wrapper


def update_cqlshrc(cqlshrc_file: str) -> None:
    """Update cqlshrc file according to SSL configuration of the test"""
    config = configparser.ConfigParser()
    config.read(cqlshrc_file)

    config.setdefault("connection", {})["ssl"] = "true"
    config.setdefault("ssl", {})
    config["ssl"] = {
        "validate": "true",
        "certfile": f"{SCYLLA_SSL_CONF_DIR / CA_CERT_FILE.name}",
        "userkey": f"{SCYLLA_SSL_CONF_DIR / CLIENT_FACING_KEYFILE.name}",
        "usercert": f"{SCYLLA_SSL_CONF_DIR / CLIENT_FACING_CERTFILE.name}",
    }
    with open(cqlshrc_file, "w", encoding="utf-8") as file:
        config.write(file)


class silence:
    """
    A decorator and context manager that catch, log and store any exception that
        happened within wrapped function or within context clause.
    Two ways of using it:
    1) as decorator
        class someclass:
            @silence(verbose=True)
            def my_method(self):
                ...

    2) as context manager
        class someclass:
            def my_method(self):
                with silence(parent=self, name='Step #1'):
                    ...
                with silence(parent=self, name='Step #2'):
                    ...
    """

    test = None
    name: str = None

    def __init__(self, parent=None, name: str = None, verbose: bool = False, raise_error_event=True):
        self.parent = parent
        self.name = name
        self.verbose = verbose
        self.raise_error_event = raise_error_event
        self.log = logging.getLogger(self.__class__.__name__)

    def __enter__(self):
        pass

    def __call__(self, funct):
        def decor(*args, **kwargs):
            if self.name is None:
                name = funct.__name__
            else:
                name = self.name
            result = None
            try:
                self.log.debug("Silently running '%s'", name)
                result = funct(*args, **kwargs)
                self.log.debug("Finished '%s'. No errors were silenced.", name)
            except Exception as exc:  # noqa: BLE001
                self.log.debug("Finished '%s'. %s exception was silenced.", name, str(type(exc)))
                self.log.debug("Stacktrace is %s", traceback.format_exc())
                self._store_test_result(args[0], exc, exc.__traceback__, name)
            return result

        return decor

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_val is None:
            self.log.debug("Finished '%s'. No errors were silenced.", self.name)
        else:
            self.log.debug("Finished '%s'. %s exception was silenced.", self.name, str(exc_type))
            self._store_test_result(self.parent, exc_val, exc_tb, self.name)
        return True

    def _store_test_result(self, parent, exc_val, exc_tb, name):
        if not self.raise_error_event:
            return

        TestFrameworkEvent(
            source=parent.__class__.__name__,
            source_method=name,
            message=f"{name} (silenced) failed with:",
            exception=exc_val,
            severity=getattr(exc_val, "severity", Severity.ERROR),
            trace=exc_tb.tb_frame,
        ).publish_or_dump(default_logger=parent.log)


class CriticalTestFailure(BaseException):
    pass


class CriticalEventFailure(CriticalTestFailure):
    """What the SIGUSR2 handler raises in the main thread once a published CRITICAL event killed the test.

    Code that raises CriticalTestFailure itself, such as the AWS AZ/region and GCE region fallbacks when every
    candidate is exhausted, publishes no event, so only this subclass means an event was already published.
    """


def critical_failure_handler(signum, frame):
    # SCT-1734: logged to time when the main thread acts on kill_test()'s SIGUSR2.
    TEST_LOG.warning("SIGUSR2 handler running in thread %s", threading.current_thread().name)
    try:
        if TestConfig().tester_obj().teardown_started:
            TEST_LOG.info("A critical event happened during tearDown")
            return
    except Exception:  # noqa: BLE001
        pass
    raise CriticalEventFailure("Critical Error has failed the test")


signal.signal(signal.SIGUSR2, critical_failure_handler)


_CLUSTER_SETUP_LOCK = threading.Lock()
_CLUSTER_SETUP_RUNNING = threading.Event()


def stop_cluster_setup() -> None:
    """Set TestConfig.STOP_CLUSTER_SETUP if setUp is creating the clusters in cluster_setup_thread_pool().

    Does nothing at any other time. A nemesis that adds or replaces a node also waits in wait_for_init, and stopping
    it there would make its NodeSetupTimeout handler terminate the new node while tearDown stops the nemesis.
    """
    with _CLUSTER_SETUP_LOCK:
        if _CLUSTER_SETUP_RUNNING.is_set():
            TestConfig.STOP_CLUSTER_SETUP.set()


@contextmanager
def cluster_setup_thread_pool(max_workers: int) -> Iterator[ThreadPoolExecutor]:
    """Thread pool in which setUp creates the clusters, and which stops cluster setup when the block fails.

    A plain `with ThreadPoolExecutor()` block waits for its running threads without stopping them, which kept a test
    killed during setUp running until its cluster finished starting, up to an hour (SCT-1734). On a failure this one
    sets TestConfig.STOP_CLUSTER_SETUP, so threads waiting in wait_for_init stop within about 5 s, cancels the tasks
    that haven't started, and then waits for the running pool threads, so none of them runs next to tearDown. The
    per-node setup and startup threads that wait_for_init starts are not waited for, and may still run. Not waiting
    wouldn't end the process sooner: Python joins the executor's threads at exit.

    The flag is cleared when the pool starts, not when it ends: a second CRITICAL event can interrupt the wait for the
    running threads, and those threads must still see the flag. After a failed setUp nothing calls wait_for_init, and
    a CRITICAL event after setUp doesn't set the flag (see stop_cluster_setup()), so one left set is harmless.
    """
    executor = ThreadPoolExecutor(max_workers=max_workers)
    with _CLUSTER_SETUP_LOCK:
        TestConfig.STOP_CLUSTER_SETUP.clear()
        _CLUSTER_SETUP_RUNNING.set()
    try:
        yield executor
    except BaseException:
        TestConfig.STOP_CLUSTER_SETUP.set()
        executor.shutdown(wait=True, cancel_futures=True)
        raise
    else:
        executor.shutdown(wait=True)
    finally:
        with _CLUSTER_SETUP_LOCK:
            _CLUSTER_SETUP_RUNNING.clear()


class SchemaVersion(NamedTuple):
    schema_id: str
    node_ips: List[str]


class ClusterInformation(NamedTuple):
    name: str
    snitch: str
    partitioner: str
    schema_versions: List[SchemaVersion]


class ClusterTester(unittest.TestCase):
    log = None
    actions_log = None
    localhost = None
    events_processes_registry = None
    monitors: BaseMonitorSet = None
    loaders: Union[BaseLoaderSet, LoaderSetAWS, LoaderSetGCE] = None
    db_cluster: Union[BaseCluster, BaseScyllaCluster] = None

    @property
    def k8s_cluster(self):
        return self.k8s_clusters[0] if getattr(self, "k8s_clusters", None) else None

    def __init__(self, methodName="runTest"):
        self.result = None
        super().__init__(methodName=methodName)
        # Initialize test_config (was previously done in TestStatsMixin which was removed)
        self.test_config = TestConfig()
        self.prepare_phase_active = threading.Event()
        self.minicloud: MinicloudManager | None = None
        # a minicloud size param was `auto`: setUp() resolved it, init_resources() reports the sizes
        self.minicloud_auto_sizing = False

    def _init_test_duration(self):
        self._stress_duration: int = self.params.get("stress_duration")
        self._prepare_stress_duration: int = self.params.get("prepare_stress_duration")
        if self._stress_duration:
            self._duration = (
                int(self._prepare_stress_duration) + int(self._stress_duration) + self.test_config.TEST_WARMUP_TEARDOWN
            )

            self.log.info(
                "SCT Test duration: %s; Stress duration: %s; Prepare duration: %s",
                self._duration,
                self._stress_duration,
                self._prepare_stress_duration,
            )
        else:
            self._duration = self.params.get("test_duration")

    def init_argus_run(self):
        try:
            self.test_config.init_argus_client(self.params)
            self.test_config.start_argus_event_pipeline()
            git_status = get_git_status_info()
            self.test_config.argus_client().submit_sct_run(
                job_name=get_job_name(),
                job_url=get_job_url(),
                started_by=get_username(),
                commit_id=git_status.get("branch.oid", get_git_commit_id()),
                origin_url=git_status.get("upstream.url"),
                branch_name=git_status.get("branch.upstream"),
                sct_config=self.params.model_dump(),
            )
            self.log.info("Submitted Argus TestRun with test id %s", self.test_config.argus_client().run_id)
            self.test_config.argus_client().set_sct_runner(
                public_ip=get_sct_runner_ip(),
                private_ip=get_my_ip(),
                region="N/A",
                backend=self.params.get("cluster_backend"),
            )
            self.log.info("sct_runner info in Argus TestRun is updated")
            self.test_config.argus_client().sct_submit_config(name="sct_config", content=self.params.model_dump_json())
            self.log.info("Submitted SCTConfiguration to Argus.")
            # Also sent by the pipeline's estimate stage, before anything is provisioned. Repeated
            # here because some pipelines create the Argus run only after that stage, and local
            # runs have no such stage at all; a repeat replaces the stored estimate.
            report_estimated_cost(self.test_config.argus_client(), estimate_run_cost(self.params))
        except ArgusClientError:
            self.log.error("Failed to submit data to Argus", exc_info=True)
        except Exception:  # noqa: BLE001
            self.log.error("General Error submitting data to Argus", exc_info=True)

    def pre_nemesis(self):
        """Runs before nemesis execution"""

    def post_nemesis(self):
        """Runs after each nemesis execution"""

    @contextlib.contextmanager
    def run_nemesis_hooks(self):
        """Runs hooks around nemesis invocation"""
        try:
            self.pre_nemesis()
        except Exception:  # noqa: BLE001
            self.log.error("pre_nemesis hook failed", exc_info=True)
        try:
            yield
        finally:
            try:
                self.post_nemesis()
            except Exception:  # noqa: BLE001
                self.log.error("post_nemesis hook failed", exc_info=True)

    def start_argus_heartbeat_thread(self) -> threading.Event:
        def send_argus_heartbeat(client: ArgusSCTClient, stop_signal: threading.Event):
            if isinstance(client, ReplayOnlyArgusSCTClient):
                return
            fail_count = 0
            while not stop_signal.is_set():
                if fail_count > 5:
                    break
                try:
                    client.sct_heartbeat()
                    fail_count = 0  # Reset fail_count on success
                except Exception:  # noqa: BLE001
                    self.log.warning("Failed to submit heartbeat to argus, Try #%s", fail_count + 1)
                    fail_count += 1
                stop_signal.wait(timeout=30.0)

        thread_stop_signal = threading.Event()
        thread = threading.Thread(
            name="argus-heartbeat",
            target=send_argus_heartbeat,
            kwargs={"client": self.test_config.argus_client(), "stop_signal": thread_stop_signal},
        )
        thread.daemon = True
        thread.start()

        return thread_stop_signal

    def argus_update_status(self, status: TestStatus):
        try:
            self.test_config.argus_client().set_sct_run_status(new_status=status)
        except Exception:
            self.log.error("Error saving test status to Argus", exc_info=True)

    def get_scylla_versions(self) -> dict:
        """Get installed scylla package versions from the first DB node.

        Returns a dict mapping package names (with '-enterprise' stripped) to
        dicts with 'version', 'date', and 'commit_id' keys.
        """
        versions = {}
        try:
            node = self.db_cluster.nodes[0]
            packages_installed = node.scylla_packages_installed
            for line in packages_installed:
                for package in [
                    "scylla-jmx",
                    "scylla-server",
                    "scylla-tools",
                    "scylla-enterprise-jmx",
                    "scylla-enterprise-server",
                    "scylla-enterprise-tools",
                ]:
                    match = re.search(r"(%s-(\S+)-(0.)?([0-9]{8,8})\.([0-9a-f]{4,12}))" % package, line, re.IGNORECASE)
                    if match:
                        versions[package.replace("-enterprise", "")] = {
                            "version": match.group(2),
                            "date": match.group(4),
                            "commit_id": match.group(5),
                        }
        except Exception:
            self.log.error("Failed getting scylla versions", exc_info=True)
        self.log.debug("Scylla versions found: %s", versions)
        return versions

    def generate_scylla_server_package(self) -> Package:
        """Used for offline tests for tracking scylla versions in Argus."""
        scylla_version = self.db_cluster.nodes[0].scylla_version_detailed

        expr_with_build_id = re.compile(
            r"(?P<version>(?P<main>[\w.~]+)-(0.)?(?P<date>[0-9]{8,8}).(?P<commit>\w+)) with build-id (?P<build_id>[\dabcdef]+)"
        )
        expr_without_build_id = re.compile(r"(?P<version>(?P<main>[\w.~]+)-(0.)?(?P<date>[0-9]{8,8}).(?P<commit>\w+))")
        match = expr_with_build_id.match(scylla_version) or expr_without_build_id.match(scylla_version)
        if not match:
            raise ValueError(f"Unable to parse scylla version: {scylla_version}")
        version_dict = match.groupdict()
        self.log.debug("Parsed scylla version: %s", version_dict)

        return Package(
            name="scylla-server",
            version=version_dict.get("main", "#NO_VERSION").replace("~", "."),
            revision_id=version_dict.get("commit", "#NO_COMMIT"),
            build_id=version_dict.get("build_id", "#NO_BUILDID"),
            date=version_dict.get("date", "#NO_DATE"),
        )

    def argus_collect_packages(self):
        try:
            self.log.info("Collecting packages for Argus...")
            packages_to_submit = []
            kernel_version = self.db_cluster.nodes[0].kernel_version
            kernel_package = Package(name="kernel", date="", version=kernel_version, revision_id="", build_id="")
            packages_to_submit.append(kernel_package)

            if isinstance(self.db_cluster, BaseCassandraCluster):
                cassandra_version = (
                    self.db_cluster.nodes[0].get_scylla_binary_version() or self.db_cluster.cassandra_version
                )
                packages_to_submit.append(
                    Package(name="cassandra", date="", version=cassandra_version, revision_id="", build_id="")
                )
            else:
                versions = self.get_scylla_versions()
                for package_name, package_info in versions.items():
                    package = Package(
                        name=package_name,
                        date=package_info.get("date", "#NO_DATE"),
                        version=package_info.get("version", "#NO_VERSION"),
                        revision_id=package_info.get("commit_id", "#NO_COMMIT"),
                        build_id=package_info.get("build_id", "#NO_BUILDID"),
                    )
                    packages_to_submit.append(package)
                if len(versions) == 0:
                    packages_to_submit.append(self.generate_scylla_server_package())

            self.log.debug("Collected packages: %s", packages_to_submit)

            packages_to_submit.extend(self.generate_operator_packages())

            self.log.info("Saving collected packages...")
            self.test_config.argus_client().submit_packages(packages_to_submit)
        except Exception:
            self.log.error("Unable to collect package versions for Argus - skipping...", exc_info=True)

    def argus_collect_manager_version(self):
        # NOTE: K8S runs manager server in a pod on a non-monitor node.
        #       Moreover, manager version is known in this case by the docker image tags.
        if not self.params.get("use_mgmt") or self.k8s_clusters:
            return
        # NOTE: xcloud runs manager server on the Cloud Manager node, other backends on the first monitor node.
        if self.params.get("cluster_backend") != "xcloud" and not self.monitors.nodes:
            return
        if manager_node := getattr(self.db_cluster, "scylla_manager_node", None):
            manager_tool = get_scylla_manager_tool(manager_node=manager_node)
            self.log.info("Saving manager version in Argus...")
            # sctool.version output:
            #   [['Client version: 3.2.8-0.20240517.5f324acd2'], ['Server version: 3.2.8-0.20240517.5f324acd2']]
            client_version, server_version, *_ = (
                version[0].split(":")[1].strip() for version in manager_tool.sctool.version
            )
            manager_packages = [
                Package(name="scylla-manager-client", date="", version=client_version, revision_id="", build_id=""),
                Package(name="scylla-manager-server", date="", version=server_version, revision_id="", build_id=""),
            ]
            self.test_config.argus_client().submit_packages(manager_packages)

    def generate_operator_packages(self) -> list[Package]:
        operator_packages = []
        if self.k8s_clusters:
            operator_helm_chart_version = self.k8s_clusters[0].scylla_operator_chart_version
            operator_packages.append(
                Package(
                    name="operator-chart", date="", version=operator_helm_chart_version, revision_id="", build_id=""
                )
            )
            operator_image_version = self.k8s_clusters[0].get_operator_image()
            operator_packages.append(
                Package(name="operator-image", date="", version=operator_image_version, revision_id="", build_id="")
            )

            operator_helm_repo = self.params.get("k8s_scylla_operator_helm_repo")
            operator_packages.append(
                Package(name="operator-helm-repo", date="", version=operator_helm_repo, revision_id="", build_id="")
            )
        return operator_packages

    def argus_get_scylla_version(self):
        try:
            self.log.info("Collection Scylla version for argus...")
            version_str = self.db_cluster.nodes[0].get_scylla_binary_version()
            if version_str:
                version_regex = re.compile(r"(([\w.~]+)-(0.)?([0-9]{8,8}).(\w+).)")
                if match := version_regex.match(version_str):
                    version = match.group(2)
                else:
                    version = version_str.strip()
                self.test_config.argus_client().update_scylla_version(version=version)
                return
        except Exception:
            self.log.error("Error getting scylla version for argus", exc_info=True)

        TestFrameworkEvent(
            source=self.__class__.__name__,
            source_method="argus_get_scylla_version",
            message="Failed to get scylla version for argus",
            severity=Severity.ERROR,
        )

    def argus_finalize_test_run(self):
        try:
            stat_map = {"SUCCESS": TestStatus.PASSED, "FAILED": TestStatus.FAILED}

            last_events = get_events_grouped_by_category(limit=100, _registry=self.events_processes_registry)
            test_status = stat_map.get(self.get_test_status(), TestStatus.FAILED)
            if test_status == TestStatus.FAILED and is_test_error(last_events):
                test_status = TestStatus.TEST_ERROR
            self.argus_update_status(test_status)

            self.test_config.argus_client().finalize_sct_run()
        except Exception:
            self.log.error("Error finalizing test run in Argus", exc_info=True)

    def argus_collect_logs(self, log_links: dict[str, list[str] | str]):
        try:
            logs_to_save = []
            for name, link in log_links.items():
                argus_link = LogLink(log_name=name, log_link=link)
                logs_to_save.append(argus_link)
            self.test_config.argus_client().submit_sct_logs(logs_to_save)
        except Exception:
            self.log.error("Error saving logs to Argus", exc_info=True)

    def argus_collect_gemini_results(self):
        try:
            if not hasattr(self, "gemini_results"):
                return

            if self.loaders:
                gemini_version = self.loaders.gemini_version
            else:
                self.log.warning("Failed to get gemini version as loader instance is not created")
                gemini_version = ""

            seed = self.params.get("gemini_seed")
            gemini_command, *_ = self.gemini_results["cmd"]
            if not seed:
                seed = extract_gemini_seed(gemini_command)

            results = self.gemini_results["results"]
            results = results[0] if len(results) > 0 else None
            if not results or not isinstance(results, dict):
                self.log.warning("Results object is not a dictionary: %s\nReplacing with empty dict.", results)
                results = {}

            self.test_config.argus_client().submit_gemini_results(
                {
                    "gemini_command": "\n".join(self.gemini_results["cmd"]),
                    "gemini_read_errors": results.get("read_errors", -1),
                    "gemini_read_ops": results.get("read_ops", -1),
                    "gemini_seed": seed,
                    "gemini_status": self.gemini_results["status"],
                    "gemini_version": gemini_version,
                    "gemini_write_errors": results.get("write_errors", -1),
                    "gemini_write_ops": results.get("write_ops", -1),
                    "oracle_node_ami_id": self.params.get(ORACLE_IMAGE_PARAMS.get(self.params.get("cluster_backend"))),
                    "oracle_node_instance_type": self.params.get(
                        ORACLE_INSTANCE_TYPE_PARAMS.get(self.params.get("cluster_backend"))
                    ),
                    "oracle_node_scylla_version": self.cs_db_cluster.params.artifact_scylla_version
                    if self.cs_db_cluster
                    else "N/A",
                    "oracle_nodes_count": self.params.get("n_test_oracle_db_nodes"),
                }
            )
        except Exception:  # noqa: BLE001
            self.log.warning("Error submitting gemini results to argus", exc_info=True)

    def collect_ssl_conf(self):
        shutil.copytree(Path(get_data_dir_path("ssl_conf")), Path(self.logdir) / "ssl_conf", dirs_exist_ok=True)

    def _init_data_validation(self):
        if data_validation := self.params.get("data_validation"):
            data_validation_params = yaml.safe_load(data_validation)
            return PartitionsValidationAttributes(tester=self, **data_validation_params)
        return None

    def _init_ldap(self):
        self.test_config.LDAP_USERS_ON_SCYLLA = False

        match self.params.get("ldap_server_type"):
            case LdapServerType.MS_AD:
                self.log.debug("Configuring LDAP for MS Active Directory Services")
                self._init_ldap_ms_ad()
            case LdapServerType.OPENLDAP:
                self.log.debug("Configuring LDAP for OpenLDAP Server")
                self._init_ldap_openldap()
            case _:
                raise LdapConfigurationError("LDAP Configuration requested, but no mode provided")

    def _init_ldap_ms_ad(self):
        ldap_ms_ad_credentials = KeyStore().get_ldap_ms_ad_credentials()
        self.test_config.LDAP_ADDRESS = ldap_ms_ad_credentials["server_address"]

    def _init_ldap_openldap(self):
        self.configure_ldap(node=self.localhost, use_ssl=False)

    def _setup_ldap_roles(self, db_cluster: BaseScyllaCluster):
        self.log.debug("Configuring LDAP Roles.")
        node = db_cluster.nodes[0]
        node.run_cqlsh(f"CREATE ROLE '{LDAP_ROLE}' WITH SUPERUSER=true")
        for user in LDAP_USERS:
            node.run_cqlsh(f"CREATE ROLE '{user}' WITH login=true")
        node.run_cqlsh(f"ALTER ROLE '{LDAP_USERS[0]}' with SUPERUSER=true and password='{LDAP_PASSWORD}'")
        self.test_config.LDAP_USERS_ON_SCYLLA = True

    def configure_ldap(self, node, use_ssl=False):
        self.test_config.configure_ldap(node=node, use_ssl=use_ssl)
        ldap_username = f"cn=admin,{LDAP_BASE_OBJECT}"
        ldap_role = LDAP_ROLE
        ldap_users = LDAP_USERS.copy()
        ldap_address = list(self.test_config.LDAP_ADDRESS).copy()
        unique_members_list = [f"uid={user},ou=Person,{LDAP_BASE_OBJECT}" for user in ldap_users]
        user_password = LDAP_PASSWORD  # not in use not for authorization, but must be in the config
        role_entry = [
            f"cn={ldap_role},{LDAP_BASE_OBJECT}",
            ["groupOfUniqueNames", "simpleSecurityObject", "top"],
            {"uniqueMember": unique_members_list, "userPassword": user_password},
        ]
        self.localhost.add_ldap_entry(
            ip=ldap_address[0],
            ldap_port=ldap_address[1],
            user=ldap_username,
            password=LDAP_PASSWORD,
            ldap_entry=role_entry,
        )

        organizational_unit_entry = [f"ou=Person,{LDAP_BASE_OBJECT}", ["organizationalUnit", "top"], {"ou": "Person"}]
        self.localhost.add_ldap_entry(
            ip=ldap_address[0],
            ldap_port=ldap_address[1],
            user=ldap_username,
            password=LDAP_PASSWORD,
            ldap_entry=organizational_unit_entry,
        )

        # Built-in user also need to be added in ldap server, otherwise it can't log in to create LDAP_USERS
        for user in [self.params.get("authenticator_user")] + LDAP_USERS:
            password = LDAP_PASSWORD if user in LDAP_USERS else self.params.get("authenticator_password")
            user_entry = [
                f"uid={user},ou=Person,{LDAP_BASE_OBJECT}",
                ["uidObject", "organizationalPerson", "top"],
                {"userPassword": password, "sn": "PersonSn", "cn": "PersonCn"},
            ]
            self.localhost.add_ldap_entry(
                ip=ldap_address[0],
                ldap_port=ldap_address[1],
                user=ldap_username,
                password=LDAP_PASSWORD,
                ldap_entry=user_entry,
            )

    def _init_test_timeout_thread(self) -> threading.Timer:
        start_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.start_time))
        end_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(self.start_time + int(self.test_duration) * 60))
        self.log.info(
            "Test start time %s, duration is %s and timeout set to %s", start_time, self.test_duration, end_time
        )
        self.argus_update_status(TestStatus.RUNNING)

        def kill_the_test(start: float, duration: int):
            TestTimeoutEvent(start_time=start, duration=duration).publish()

        thread = threading.Timer(
            60 * int(self.test_duration),
            kill_the_test,
            kwargs={"start": self.start_time, "duration": self.test_duration},
        )
        thread.daemon = True
        thread.start()
        return thread

    def _init_localhost(self):
        # lazy import to pick up reloaded version of LocalHost after cloning scylla-qa-internal
        from sdcm.localhost import LocalHost  # noqa: PLC0415

        return LocalHost(user_prefix=self.params.get("user_prefix"), test_id=self.test_config.test_id())

    def _ensure_scylla_qa_internal(self):
        scylla_qa_internal_path = Path(__file__).resolve().parents[1] / "scylla-qa-internal"
        if not scylla_qa_internal_path.exists():
            self.log.info("scylla-qa-internal not found, cloning...")
            try:
                clone_repo(
                    remoter=LOCALRUNNER,
                    repo_url="git@github.com:scylladb/scylla-qa-internal.git",
                    destination_dir_name=str(scylla_qa_internal_path),
                    clone_as_root=False,
                    branch="master",
                )
                self.log.info("Successfully cloned scylla-qa-internal")

                scylla_qa_internal_path_str = str(scylla_qa_internal_path)
                if scylla_qa_internal_path_str not in sys.path:
                    sys.path.insert(0, scylla_qa_internal_path_str)

                # reload modules to pick up XCloudConnectivityContainerMixin from scylla-qa-internal (not a dummy one)
                if "sdcm.utils.internal_modules" in sys.modules:
                    importlib.reload(sys.modules["sdcm.utils.internal_modules"])
                if "sdcm.localhost" in sys.modules:
                    importlib.reload(sys.modules["sdcm.localhost"])
                self.log.info("Reloaded internal modules to use real XCloud implementation")
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Failed to clone scylla-qa-internal: %s", exc)

    def _init_params(self):
        self.params = init_and_verify_sct_config()

    def _init_logging(self):
        self.log = logging.getLogger(self.__class__.__name__)
        self.actions_log = get_action_logger("tester")
        self.logdir = self.test_config.logdir()

    def run(self, result=None):
        self.result = self.defaultTestResult() if result is None else result
        result = super().run(self.result)
        return result

    @property
    def latency_results_file(self):
        return TestConfig.latency_results_file()

    @property
    def reliable_replication_factor(self) -> int:
        """
        Calculates reliable replication factor for tables to have for a test.
        Needed in a case when you want to create a table to run queries on it,
          but don't know what is the replication factor to set to make sure that
          queries won't fail due to the lack of nodes in the cluster.
        :return:
        """
        n_db_nodes = self.params.get("n_db_nodes")
        min_nodes_dc = min(n_db_nodes)

        # In case tablets are enabled, it's better to set RF smaller than dc-nodes-number, so decommission is allowed.
        tablets_enabled = is_tablets_feature_enabled(self.db_cluster.nodes[0])
        rf_candidate = max([min_nodes_dc - 1, 1]) if tablets_enabled else min_nodes_dc
        # NOTE: use RF=3 at max to avoid problems on big setups
        rf_candidate = min(rf_candidate, 3)
        scylla_yaml = self.params.get("append_scylla_yaml") or {}
        racks_enforced = scylla_yaml.get("rf_rack_valid_keyspaces") or scylla_yaml.get("enforce_rack_list")
        if tablets_enabled and racks_enforced:
            # either option makes Scylla reject a tablets keyspace with RF above the rack count
            rf_candidate = min(rf_candidate, max(self.db_cluster.racks_count, 1))
        return rf_candidate

    @property
    def test_id(self):
        return TestConfig.test_id()

    @property
    def test_duration(self):
        return self._duration

    def get_duration(self, duration: int):
        """Calculate duration based on test_duration

        Calculate duration for stress threads

        Arguments:
            duration {int} -- time duration in minutes

        Returns:
            int -- time duration in seconds
        """
        if not duration:
            duration = self.test_duration
        return duration * 60 + 600

    @staticmethod
    def legacy_init_nodes(db_cluster):
        db_cluster.set_seeds()

        # Init seed nodes
        db_cluster.wait_for_init(node_list=db_cluster.seed_nodes)

        # Init non-seed nodes
        if db_cluster.non_seed_nodes:
            db_cluster.wait_for_init(node_list=db_cluster.non_seed_nodes)

    @staticmethod
    def init_nodes(db_cluster):
        db_cluster.set_seeds(first_only=True)
        db_cluster.wait_for_init(node_list=db_cluster.nodes)
        db_cluster.set_seeds()
        db_cluster.update_seed_provider()

    @property
    def rack_names_per_datacenter_and_rack_idx_map(self):
        if self.db_cluster is None:
            return None
        if ready_nodes := [node for node in self.db_cluster.nodes if node._is_node_ready_run_scylla_commands()]:
            return self.db_cluster.get_rack_names_per_datacenter_and_rack_idx(db_nodes=ready_nodes)
        return None

    @staticmethod
    def update_certificate():
        update_certificate()

    def get_event_summary(self) -> dict:
        return get_logger_event_summary(_registry=self.events_processes_registry)

    def get_test_status(self) -> str:
        summary = self.get_event_summary()
        if summary.get("ERROR", 0) or summary.get("CRITICAL", 0):
            return "FAILED"
        return "SUCCESS"

    @contextlib.contextmanager
    def subTest(self, *args, **params):
        """`unittest.TestCase.subTest` that lets a critical failure end the test.

        unittest records any exception of a subtest as that subtest's failure and goes on with the next one, so
        `kill_test` (a spot reclaim, the test duration running out) would only fail one subtest, and the rest
        would run against dead nodes until the job timeout. The failure is still recorded on the subtest.
        """
        critical = None
        with super().subTest(*args, **params):
            try:
                yield
            except CriticalTestFailure as exc:
                critical = exc
                raise
        if critical:
            raise critical

    def kill_test(self, backtrace_with_reason):
        test_pid = os.getpid()
        stop_cluster_setup()
        # SCT-1734: logged to time each step from the CRITICAL event to the main thread stopping the test.
        TEST_LOG.warning(
            "Killing the test from thread %s: recording the failure, then sending SIGUSR2 to pid %s",
            threading.current_thread().name,
            test_pid,
        )
        self.result.addFailure(self.test_config.tester_obj(), backtrace_with_reason)
        os.kill(test_pid, signal.SIGUSR2)
        TEST_LOG.warning("Sent SIGUSR2 to pid %s", test_pid)

    def download_db_packages(self):
        # download rpms for update_db_packages
        self.params["update_db_packages"] = download_dir_from_cloud(self.params.get("update_db_packages"))

    def download_encrypt_keys(self):
        download_encrypt_keys()

    @property
    def is_encrypt_keys_needed(self):
        append_scylla_yaml = self.params.get("append_scylla_yaml")
        return append_scylla_yaml and (
            "system_key_directory" in append_scylla_yaml
            or "system_info_encryption" in append_scylla_yaml
            or "kmip_hosts" in append_scylla_yaml
        )

    def prepare_kms_host(self) -> None:  # noqa: PLR0911
        if self.params.get("cluster_backend") != "aws":
            TEST_LOG.debug("Skip configuring AWS KMS, test is not running on AWS")
            return
        if not self.params.is_enterprise:
            TEST_LOG.debug("Skip configuring AWS KMS, not running enterprise version")
            return
        if ComparableScyllaVersion(self.params.artifact_scylla_version) < "2023.1.3":
            TEST_LOG.debug("Skip configuring AWS KMS, version does not support KMS")
            return
        if self.params.get("enterprise_disable_kms"):
            TEST_LOG.debug("Skip configuring AWS KMS, `enterprise_disable_kms` is set in the config")
            return
        # NOTE: KMS is a Scylla-only, enterprise feature. In mixed_scylla/mixed_cassandra setups
        # (e.g. gemini), it is configured for the tested Scylla cluster only; the Oracle cluster is
        # excluded from KMS in BaseNode.proposed_scylla_yaml (node_type == "oracle-db").
        # The tested cluster is already gated as enterprise above, so we no longer skip mixed tests.

        if not (scylla_encryption_options := self.params.get("scylla_encryption_options")):
            TEST_LOG.debug(
                "Configuring AWS KMS: `scylla_encryption_options` is not set in the config, using default values"
            )
            self.params["scylla_encryption_options"] = (
                "{ 'cipher_algorithm' : 'AES/ECB/PKCS5Padding', 'secret_key_strength' : 128, 'key_provider': 'KmsKeyProviderFactory', 'kms_host': 'auto'}"
            )
            scylla_encryption_options = self.params.get("scylla_encryption_options")

        if "auto" not in (kms_host := (yaml.safe_load(scylla_encryption_options) or {}).get("kms_host") or ""):
            return
        # Create a KMS key alias in each of the regions used by the current test run
        aws_kms = AwsKms(region_names=self.params.region_names)
        alias_name = f"alias/testid-{self.test_config.test_id()}"
        aws_kms.create_alias(kms_key_alias_name=alias_name)

        # Add kms_host with the dynamically created alias to the 'append_scylla_yaml'
        append_scylla_yaml = self.params.get("append_scylla_yaml") or {}
        if "kms_hosts" not in append_scylla_yaml:
            append_scylla_yaml["kms_hosts"] = {}
        append_scylla_yaml["kms_hosts"][kms_host] = {
            "master_key": alias_name,
            "aws_use_ec2_credentials": True,
            # NOTE: the 'aws_region' will be changed per each node separately depending on it's region
            "aws_region": "auto",
        }
        append_scylla_yaml["user_info_encryption"] = {
            "enabled": True,
            "key_provider": "KmsKeyProviderFactory",
            "kms_host": kms_host,
        }
        append_scylla_yaml["system_info_encryption"] = {
            "enabled": True,
            "key_provider": "KmsKeyProviderFactory",
            "kms_host": kms_host,
        }

        if SkipPerIssues("scylladb/scylla-enterprise#4246", self.params):
            # until https://github.com/scylladb/scylla-enterprise/issues/4246 would be solved
            # we should disable the enterprise file streaming feature
            append_scylla_yaml["enable_file_stream"] = False

        self.log.warning("`user_info_encryption` and `system_info_encryption` are configured to use KMS by default")
        self.params["append_scylla_yaml"] = append_scylla_yaml
        return

    def prepare_azure_kms(self) -> None:  # noqa: PLR0911
        if self.params.get("cluster_backend") != "azure":
            TEST_LOG.debug("Skip configuring Azure KMS, test is not running on Azure")
            return
        if self.params.get("enterprise_disable_kms"):
            TEST_LOG.debug("Skip configuring Azure KMS, `enterprise_disable_kms` is set in the config")
            return
        if self.params.get("db_type") in ("mixed_scylla", "mixed_cassandra"):
            TEST_LOG.debug("Skip configuring Azure KMS, test uses mixed cluster versions")
            return
        try:
            scylla_version = ComparableScyllaVersion(self.params.artifact_scylla_version)
            if not (scylla_version >= "2025.4.0~dev"):
                TEST_LOG.debug(f"Skip configuring Azure KMS, Scylla version {scylla_version} does not support KMS")
                return
        except ValueError as e:
            InfoEvent(
                message=f"When checking if should enable Azure KMS, version check raised an error: {e}. Trying to enable it anyway.",
                severity=Severity.ERROR,
            ).publish()

        if not (scylla_encryption_options := self.params.get("scylla_encryption_options")):
            TEST_LOG.debug(
                "Configuring Azure KMS:`scylla_encryption_options` is not set in the config, using default values"
            )
            self.params["scylla_encryption_options"] = (
                "{ 'cipher_algorithm' : 'AES/ECB/PKCS5Padding', 'secret_key_strength' : 128, 'key_provider': 'AzureKeyProviderFactory', 'azure_host': 'scylla-azure-kms'}"
            )
            scylla_encryption_options = self.params.get("scylla_encryption_options")

        if not (azure_host := (yaml.safe_load(scylla_encryption_options) or {}).get("azure_host") or ""):
            return

        test_id = str(self.test_config.test_id())
        append_scylla_yaml = self.params.get("append_scylla_yaml") or {}
        if "azure_hosts" not in append_scylla_yaml:
            append_scylla_yaml["azure_hosts"] = {}

        regions = self.params.get("azure_region_name")
        if len(regions) > 1:
            raise NotImplementedError("Azure KMS multi-dc support is not yet implemented")
        key_uri = AzureKmsProvider.get_key_uri_for_test(regions[0], test_id)

        append_scylla_yaml["azure_hosts"][azure_host] = {"master_key": key_uri}

        append_scylla_yaml["user_info_encryption"] = {
            "enabled": True,
            "key_provider": "AzureKeyProviderFactory",
            "azure_host": azure_host,
        }
        append_scylla_yaml["system_info_encryption"] = {
            "enabled": True,
            "key_provider": "AzureKeyProviderFactory",
            "azure_host": azure_host,
        }

        self.params["append_scylla_yaml"] = append_scylla_yaml
        return

    def prepare_gcp_kms(self) -> None:  # noqa: PLR0911
        if self.params.get("cluster_backend") != "gce":
            TEST_LOG.debug("Skip configuring GCP KMS, test is not running on GCE")
            return
        if self.params.get("enterprise_disable_kms"):
            TEST_LOG.debug("Skip configuring GCP KMS, `enterprise_disable_kms` is set in the config")
            return
        if self.params.get("db_type") in ("mixed_scylla", "mixed_cassandra"):
            TEST_LOG.debug("Skip configuring GCP KMS, test uses mixed cluster versions")
            return

        if not (scylla_encryption_options := self.params.get("scylla_encryption_options")):
            TEST_LOG.debug(
                "Configuring GCP KMS: `scylla_encryption_options` is not set in the config, using default values"
            )
            self.params["scylla_encryption_options"] = (
                "{ 'cipher_algorithm' : 'AES/ECB/PKCS5Padding', 'secret_key_strength' : 128, 'key_provider': 'GcpKeyProviderFactory', 'gcp_host': 'scylla-gcp-kms'}"
            )
            scylla_encryption_options = self.params.get("scylla_encryption_options")

        if not (gcp_host := (yaml.safe_load(scylla_encryption_options) or {}).get("gcp_host") or ""):
            return

        test_id = str(self.test_config.test_id())
        append_scylla_yaml = self.params.get("append_scylla_yaml") or {}
        if "gcp_hosts" not in append_scylla_yaml:
            append_scylla_yaml["gcp_hosts"] = {}

        gcp_kms_provider = GcpKmsProvider()
        key_info = gcp_kms_provider.get_or_create_keys_pool(test_id)
        if not key_info:
            self.log.error("Failed to setup GCP KMS key pool")
            return

        append_scylla_yaml["gcp_hosts"][gcp_host] = {
            "gcp_project_id": key_info["project_id"],
            "gcp_location": key_info["location"],
            "master_key": key_info["key_uri"],
        }

        append_scylla_yaml["user_info_encryption"] = {
            "enabled": True,
            "key_provider": "GcpKeyProviderFactory",
            "gcp_host": gcp_host,
        }
        append_scylla_yaml["system_info_encryption"] = {
            "enabled": True,
            "key_provider": "GcpKeyProviderFactory",
            "gcp_host": gcp_host,
        }

        self.params["append_scylla_yaml"] = append_scylla_yaml
        return

    def kafka_configure(self):
        if self.kafka_cluster:
            for connector_config in self.params.get("kafka_connectors"):
                self.kafka_cluster.create_connector(db_cluster=self.db_cluster, connector_config=connector_config)

    @teardown_on_exception
    @log_run_info
    def setUp(self):  # noqa: PLR0912, PLR0915
        self._results = []
        self.status = "RUNNING"
        self.start_time = time.time()
        # `start_time` is set again when the setup ends, for the timeout of the test. This one stays: the
        # Jenkins stage that runs the test counts test_duration from here.
        self.setup_start_time = self.start_time
        self.teardown_started = False
        self._init_params()
        if is_minicloud_active(self.params):
            # before init_argus_run(), so the config stored in Argus holds the numbers
            self.minicloud_auto_sizing = resolve_minicloud_sizing(self.params)
        reuse_cluster_id = self.params.get("reuse_cluster")
        if reuse_cluster_id:
            self.test_config.reuse_cluster(True)
            self.test_config.set_test_id(reuse_cluster_id)
        else:
            # Test id is set by Hydra or generated if running without Hydra
            self.test_config.set_test_id(self.params.get("test_id") or uuid4())
        self.test_config.set_test_name(self.id())
        self.test_config.set_tester_obj(self)
        RemoteCmdRunnerBase.set_default_ssh_transport(self.params.get("ssh_transport"))

        ip_ssh_connections = ssh_connection_ip_type(self.params)
        self.test_config.set_ip_ssh_connections(ip_ssh_connections)
        self._init_test_duration()
        post_behavior_db_nodes = self.params.get("post_behavior_db_nodes")
        self.log.debug("Post behavior for db nodes %s", post_behavior_db_nodes)
        self.test_config.keep_cluster(node_type="db_nodes", val=post_behavior_db_nodes)
        post_behavior_monitor_nodes = self.params.get("post_behavior_monitor_nodes")
        self.log.debug("Post behavior for monitor nodes %s", post_behavior_monitor_nodes)
        self.test_config.keep_cluster(node_type="monitor_nodes", val=post_behavior_monitor_nodes)
        post_behavior_loader_nodes = self.params.get("post_behavior_loader_nodes")
        self.log.debug("Post behavior for loader nodes %s", post_behavior_loader_nodes)
        self.test_config.keep_cluster(node_type="loader_nodes", val=post_behavior_loader_nodes)
        post_behavior_vector_store_nodes = self.params.get("post_behavior_vector_store_nodes")
        self.log.debug("Post behavior for vector store nodes %s", post_behavior_vector_store_nodes)
        self.test_config.keep_cluster(node_type="vector_store_nodes", val=post_behavior_vector_store_nodes)
        post_behavior_emr_cluster = self.params.get("post_behavior_emr_cluster")
        self.log.debug("Post behavior for EMR cluster %s", post_behavior_emr_cluster)
        self.test_config.keep_cluster(node_type="emr_cluster", val=post_behavior_emr_cluster)
        self.test_config.set_duration(self._duration)
        cluster_backend = self.params.get("cluster_backend")
        if cluster_backend in ("aws", "k8s-eks"):
            self.test_config.set_multi_region(
                (self.params.get("simulated_regions") or 0) > 1 or len(self.params.region_names) > 1
            )
        elif cluster_backend in ("gce", "k8s-gke"):
            self.test_config.set_multi_region(
                (self.params.get("simulated_regions") or 0) > 1 or len(self.params.gce_datacenters) > 1
            )
        elif cluster_backend == "azure":
            self.test_config.set_multi_region((self.params.get("simulated_regions") or 0) > 1)
        elif cluster_backend == "oci":
            regions = self.params.get("oci_region_name")
            if isinstance(regions, str):
                regions = [regions]
            self.test_config.set_multi_region((self.params.get("simulated_regions") or 0) > 1 or len(regions) > 1)

        if self.params.get("backup_bucket_backend") == "azure":
            self.test_config.set_backup_azure_blob_credentials()

        # every OCI backup credentials consumer (Scylla native S3, manager agent, bucket access) needs the endpoint
        if self.params.get("cluster_backend") == "oci" and object_storage_endpoints(self.params):
            self.test_config.set_backup_oci_credentials()

        self.test_config.BACKTRACE_DECODING = self.params.get("backtrace_decoding")
        if self.test_config.BACKTRACE_DECODING:
            self.test_config.set_decoding_queue()
        self.test_config.set_intra_node_comm_public(self.params.get("intra_node_comm_public"))

        # for saving test details in DB
        self.scylla_dir = SCYLLA_DIR
        self.scylla_hints_dir = os.path.join(self.scylla_dir, "hints")
        self._logs = {}
        self.timeout_thread = None
        self.resolve_nemesis_seeds()
        self.init_argus_run()
        self.argus_heartbeat_stop_signal = self.start_argus_heartbeat_thread()
        PythonDriverReporter(argus_client=self.test_config.argus_client()).report()

        if self.params.get("cluster_backend") == "xcloud":
            self._ensure_scylla_qa_internal()

        self.localhost = self._init_localhost()

        if self.params.get("logs_transport") == "syslog-ng":
            self.test_config.configure_syslogng(self.localhost)
        if self.params.get("logs_transport") == "vector":
            self.test_config.configure_vector(self.localhost)
        if self.params.get("cluster_backend") == "xcloud":
            self.test_config.configure_xcloud_connectivity(self.localhost, self.params)

        self.test_config.ensure_agent_api_key()

        self.alternator: alternator.api.Alternator = alternator.api.Alternator(sct_params=self.params)
        self.alternator = alternator.api.Alternator(sct_params=self.params)

        if self.params.get("use_ldap"):
            self._init_ldap()

        self.partitions_attrs: PartitionsValidationAttributes | None = self._init_data_validation()
        enable_default_filters(sct_config=self.params)

        self.skip_test_stages = defaultdict(lambda: False, self.params.get("skip_test_stages") or {})

        time.sleep(0.5)
        InfoEvent(message=f"TEST_START test_id={self.test_config.test_id()}").publish()
        self.bisect_ref_value = None
        self.bisect_result_value = None
        self.stress_cmd = self.params.get("stress_cmd")

        self.credentials = []
        self.db_cluster = None

        self.cs_db_cluster = None
        self.loaders = None
        self.monitors = None
        self.siren_manager = None
        self.kafka_cluster = None
        self.emr_cluster = None
        self.k8s_clusters = []
        self.connections = []
        make_threads_be_daemonic_by_default()

        needs_ca = any(
            [
                self.params.get("client_encrypt"),
                self.params.get("server_encrypt"),
                self.params.get("agent").tls,
            ]
        )
        if not self.params.get("cluster_backend").startswith("k8s") and needs_ca:
            create_ca(self.localhost)
            if self.params.get("client_encrypt"):
                update_cqlshrc(get_data_dir_path("ssl_conf", "client", "cqlshrc"))

        # download rpms for update_db_packages
        if self.params.get("update_db_packages"):
            self.download_db_packages()
        if self.is_encrypt_keys_needed:
            self.download_encrypt_keys()
        if not is_minicloud_active(self.params):
            self.prepare_kms_host()
            self.prepare_gcp_kms()
        self.prepare_azure_kms()

        self.nemesis_allocator = NemesisNodeAllocator(self)

        self.init_resources()

        if self.k8s_clusters and self.params.get("k8s_use_chaos_mesh"):
            for k8s_cluster in self.k8s_clusters:
                if not k8s_cluster.chaos_mesh.initialized:
                    k8s_cluster.chaos_mesh.initialize()

        def _create_db_clusters():
            if not (self.db_cluster and self.db_cluster.nodes):
                return
            if self.params.get("use_legacy_cluster_init"):
                self.legacy_init_nodes(db_cluster=self.db_cluster)
            else:
                self.init_nodes(db_cluster=self.db_cluster)

            if self.params.get("use_ldap"):
                with temp_authenticator(self.db_cluster.nodes[0], "org.apache.cassandra.auth.PasswordAuthenticator"):
                    # running `set_system_auth_rf()` before changing authorization/authentication protocols
                    self.set_system_auth_rf(db_cluster=self.db_cluster)

                    self._setup_ldap_roles(db_cluster=self.db_cluster)
                    if self.params.get("ldap_server_type") == LdapServerType.MS_AD:
                        change_default_password(
                            node=self.db_cluster.nodes[0],
                            user=self.params.get("authenticator_user"),
                            password=self.params.get("authenticator_password"),
                        )
                        # TODO: Replace with strong password generation
            else:
                self.set_system_auth_rf(db_cluster=self.db_cluster)

            for option, value in (self.params.get("cluster_level_config") or {}).items():
                set_cluster_config(self.db_cluster.data_nodes[0], option, value, ConfigScope.CLUSTER)

            if self.db_cluster.vector_store_cluster:
                self.db_cluster.vector_store_cluster.configure_with_scylla_cluster(self.db_cluster)
                self.db_cluster.vector_store_cluster.wait_for_init()

        def _create_loaders():
            if self.loaders:
                self.loaders.wait_for_init()

        def _create_gemini_cluster():
            # cs_db_cluster is created in case MIXED_CLUSTER. For example, gemini test
            if self.cs_db_cluster:
                self.init_nodes(db_cluster=self.cs_db_cluster)

        def _create_monitors():
            if self.monitors:
                self.monitors.wait_for_init()

        with cluster_setup_thread_pool(max_workers=4) as executor:
            futures = [
                executor.submit(_create_db_clusters),
                executor.submit(_create_loaders),
                executor.submit(_create_monitors),
                executor.submit(_create_gemini_cluster),
            ]

            # SCT-1734: a CRITICAL event during this wait took 43 minutes to stop the test. These two lines
            # show when the main thread enters and leaves it, next to the kill_test() and SIGUSR2 handler logs.
            self.log.info("Waiting for the cluster setup threads to finish")
            try:
                for future in as_completed(futures):
                    future.result()
            except BaseException as exc:
                # Such as the CriticalTestFailure that kill_test()'s SIGUSR2 raises here; the threads may still run
                self.log.warning("Stopped waiting for the cluster setup threads on %s", type(exc).__name__)
                raise
            self.log.info("The cluster setup threads finished")

            if self.loaders and self.monitors:
                # The monitors' setup may have written the loader targets before the loaders picked their port
                self.monitors.reconfigure_scylla_monitoring()

            if self.params.get("use_ldap") and self.params.get("ldap_server_type") == LdapServerType.MS_AD:
                if self.loaders:
                    self.loaders.added_password_suffix = True
                if self.monitors:
                    self.monitors.added_password_suffix = True

            futures = [
                executor.submit(self.argus_collect_packages),
                executor.submit(self.argus_get_scylla_version),
                executor.submit(self.argus_collect_manager_version),
                executor.submit(partial(report_scylla_yaml_to_argus, self)),
            ]

            if self.db_cluster:
                self.db_cluster.start_kms_key_rotation_thread()
                self.db_cluster.start_azure_kms_key_rotation_thread()
                self.db_cluster.start_gcp_key_rotation_thread()

            for future in as_completed(futures):
                future.result()

        # cancel reuse cluster - for new nodes added during the test
        self.test_config.reuse_cluster(False)
        if self.monitors and self.monitors.nodes:
            self.prometheus_db = PrometheusDBStats(host=self.monitors.nodes[0].external_address)
        else:
            self.prometheus_db = None

        self.start_time = time.time()
        self.timeout_thread = self._init_test_timeout_thread()

        if self.params.get("run_commit_log_check_thread"):
            self.run_commit_log_check_thread(self.get_duration(None))

        # The loaders are configured in parallel with DB cluster. Collection of rack information fails because the DB nodes may be not
        # available yet. Update rack info in Argus for loaders in the end of set up.
        if self.loaders:
            self.loaders.update_rack_info_in_argus()
        self.actions_log.info("initialized test")

    def set_system_auth_rf(self, db_cluster=None):
        db_cluster = db_cluster or self.db_cluster
        # No need to change system tables when running via scylla-cloud
        # Also, when running a Alternator via scylla-cloud, we don't have CQL access to the cluster
        if self.params.get("db_type") == "cloud_scylla" or self.params.get("cluster_backend") in (
            "baremetal",
            "xcloud",
        ):
            # TODO: move this skip to siren-tools when possible
            self.log.warning("Skipping this function due this job run from Siren cloud!")
            return
        # no need to change rf if 1 node in cluster (artifact tests)
        if len(db_cluster.nodes) == 1:
            self.log.debug("Skipping change rf for system_auth on single node tests")
            return
        if self.test_config.REUSE_CLUSTER:
            self.log.debug("Skipping change rf of system_auth for reusing cluster")
            return
        if db_cluster.nodes[0].raft.is_consistent_topology_changes_enabled:
            self.log.debug("Skipping change rf of system_auth because with consistent topology auth-v2 is enabled")
            return
        if isinstance(db_cluster, BaseCassandraCluster):
            self.log.debug("Skipping change rf of system_auth for Cassandra cluster")
            return
        self.set_ks_strategy_to_network_and_rf_according_to_cluster(keyspace="system_auth", db_cluster=db_cluster)

    def set_ks_strategy_to_network_and_rf_according_to_cluster(
        self, keyspace, db_cluster=None, repair_after_alter=True
    ):
        db_cluster = db_cluster or self.db_cluster
        node = random.choice([node for node in self.db_cluster.nodes if not node.running_nemesis])
        nodes_by_region = self.db_cluster.nodes_by_region()
        dc_by_region = self.db_cluster.get_datacenter_name_per_region(db_cluster.nodes)
        datacenters = {}
        for region in nodes_by_region:
            datacenters.update({dc_by_region[region]: len(nodes_by_region[region])})
        self.log.debug("Number of nodes by datacenter %s", datacenters)
        NetworkTopologyReplicationStrategy(**datacenters).apply(node, keyspace)
        res = node.run_cqlsh(f"DESC KEYSPACE {cql_quote_if_needed(keyspace)}", num_retry_on_failure=3)
        self.log.debug("%s description: %s", keyspace, res.stdout)
        if repair_after_alter:
            self.log.info("repair %s keyspace ...", keyspace)
            for node in self.db_cluster.nodes:
                node.run_nodetool(sub_cmd=f"repair -pr {keyspace}", timeout=MINUTE_IN_SEC * 20)
            self.log.info("repair %s keyspace done", keyspace)

    @optional_stage("prepare_write")
    @cache
    def pre_create_alternator_tables(self, create_no_lwt_table: bool = True):
        """Create the Alternator tables that the YCSB workloads use.

        :param create_no_lwt_table: also create the ``usertable_no_lwt`` table (FORBID_RMW isolation). Set to False
            when the test uses only ``usertable``.
        """
        node = self.db_cluster.nodes[0]
        if self.params.get("alternator_port"):
            self.log.info("Going to create alternator tables")
            self.alternator.set_credentials(node=node)

            tablets_enabled = is_tablets_feature_enabled(node)
            prepare_cmd = self.params.get("prepare_write_cmd")
            stress_cmd = self.params.get("stress_cmd")
            is_ttl_in_workload = any("dynamodb.ttlKey" in str(cmd) for cmd in [prepare_cmd, stress_cmd])

            # Enable tablets with Alternator TTL requires (#16567).
            tablets_support_ttl = not SkipPerIssues(issues="scylladb/scylladb#16567", params=self.params)

            # Enable tablets for Alternator with LWT requires issue: "[Epic] tablets: support LWT #18068"
            tablets_support_lwt = not SkipPerIssues(issues="scylladb/scylladb#18068", params=self.params)

            tablets_supported_alternator_workload = not is_ttl_in_workload or tablets_support_ttl
            schema = self.params.get("dynamodb_primarykey_type")
            self.alternator.create_table(
                node=node,
                schema=schema,
                tablets_enabled=tablets_enabled and tablets_support_lwt and tablets_supported_alternator_workload,
            )
            if create_no_lwt_table:
                self.alternator.create_table(
                    node=node,
                    schema=schema,
                    isolation=alternator.enums.WriteIsolation.FORBID_RMW,
                    table_name=NO_LWT_TABLE_NAME,
                    tablets_enabled=tablets_enabled and tablets_supported_alternator_workload,
                )

            if is_ttl_in_workload:
                self.alternator.update_table_ttl(node=node, table_name=alternator.consts.TABLE_NAME)
                if create_no_lwt_table:
                    self.alternator.update_table_ttl(node=node, table_name=alternator.consts.NO_LWT_TABLE_NAME)

    def resolve_nemesis_seeds(self):
        """Fill ``nemesis_seed`` when the job left it unset, before the configuration goes to Argus.

        One seed per ``nemesis_class_name`` entry, and at least one, since the operations threads
        and runners built outside ``add_nemesis`` read the first entry. Resolving here, once, makes
        the "SCT Configuration" of the run in Argus show the seeds the nemesis threads use, so an
        unseeded run can be replayed from it.
        """
        if self.params.get("nemesis_seed"):
            return
        seeds = [random.randint(0, 1000) for _ in range(max(1, len(self.params.get("nemesis_class_name") or [])))]
        self.params["nemesis_seed"] = seeds
        self.log.info("nemesis_seed is not set, using %s", seeds)

    def get_nemesis_class(self):
        """
        Get a Nemesis class from parameters.

        :return: list of dicts, each with keys 'nemesis', 'nemesis_selector', 'nemesis_seed'.
        :rtype: list[dict]
        """
        nemesis_threads = []
        list_class_name = self.params.get("nemesis_class_name")
        nemesis_selectors = self.params.get("nemesis_selector")
        nemesis_seeds = self.params.get("nemesis_seed")

        # Build the flat list of class names.  The old 'Class:N' count syntax and
        # space-separated strings are no longer supported — use an explicit YAML list.
        nemesis_class_names = []
        for entry in list_class_name:
            name = entry.strip()
            if ":" in name:
                raise ValueError(
                    f"The 'Class:N' count syntax is no longer supported in 'nemesis_class_name'. "
                    f"Got: {name!r}. Use an explicit YAML list to repeat a class, e.g.\n"
                    f"  nemesis_class_name: ['SisyphusMonkey', 'SisyphusMonkey', 'SisyphusMonkey']"
                )
            if " " in name:
                raise ValueError(
                    f"Space-separated 'nemesis_class_name' values are no longer supported. "
                    f"Got: {name!r}. Use an explicit YAML list instead, e.g.\n"
                    f"  nemesis_class_name: ['SisyphusMonkey', 'SisyphusMonkey']"
                )
            nemesis_class_names.append(name)

        for i, nemesis_name in enumerate(nemesis_class_names):
            # Selector: single value broadcasts to all threads; exact-length list maps 1:1.
            # Length parity is enforced at config-load time by _validate_nemesis_parallel_config.
            if not nemesis_selectors:
                nemesis_selector = ""
            elif len(nemesis_selectors) == 1:
                nemesis_selector = nemesis_selectors[0]
            else:
                nemesis_selector = nemesis_selectors[i]

            runner_clazz = getattr(nemesis, nemesis_name)
            if not issubclass(runner_clazz, nemesis.NemesisRunner):
                if issubclass(runner_clazz, nemesis.NemesisBaseClass):
                    raise ValueError(
                        "The 'nemesis_class_name' config option is allowed to store only nemesis classes "
                        "which are 'NemesisRunner' class subclasses. "
                        "Basic non-runner nemesis can be used in the 'nemesis_selector' config option only."
                    )
                else:
                    raise ValueError(f"Nemesis class {runner_clazz} should be subclass of NemesisRunner.")

            # Seed: single value broadcasts to all threads; exact-length list maps 1:1.
            if not nemesis_seeds:
                nemesis_seed = None
            elif len(nemesis_seeds) == 1:
                nemesis_seed = int(nemesis_seeds[0])
            else:
                nemesis_seed = int(nemesis_seeds[i])

            nemesis_threads.append(
                {
                    "nemesis": runner_clazz,
                    "nemesis_selector": nemesis_selector,
                    "nemesis_seed": nemesis_seed,
                }
            )

        self.log.debug("Nemesis threads %s", nemesis_threads)
        return nemesis_threads

    def get_cluster_gce(self, loader_info, db_info, monitor_info):
        """Provision GCE cluster with optional region fallback (whole-cluster or per-DC)."""
        if is_region_fallback_enabled(self.params):
            self._get_cluster_gce_with_region_fallback(loader_info, db_info, monitor_info)
            return
        self._get_cluster_gce_once(loader_info, db_info, monitor_info)

    def _get_cluster_gce_with_region_fallback(self, loader_info, db_info, monitor_info):
        """Provision via the centralized GCE fallback router.

        Single-region configs relocate the whole cluster on capacity exhaustion; multi-region configs
        relocate the exhausted DC. GCE images are global and the SCT network is a single global VPC, so
        relocation is a plain region switch with no image re-resolution or peering checks.
        """
        gce_region_fallback.provision_with_fallback(
            params=self.params,
            test_id=str(TestConfig().test_id()),
            network_name=self.params.get("gce_network"),
            provision_once=lambda: self._get_cluster_gce_once(loader_info, db_info, monitor_info),
            partial_cleanup=self._cleanup_legacy_partial_gce_clusters,
            error_factory=CriticalTestFailure,
        )

    def _cleanup_legacy_partial_gce_clusters(self) -> None:
        """Destroy GCE clusters created during a failed region attempt and drop stale references.

        Resetting each attribute to None (and clearing credentials) mirrors the AWS cleanup so a later
        fallback retry - or the test teardown, if fallback fails entirely - does not touch a destroyed
        cluster or append duplicate credentials on each retry.
        """
        for attr in ("db_cluster", "cs_db_cluster", "loaders", "monitors"):
            cluster = getattr(self, attr, None)
            if cluster is None or isinstance(cluster, NoMonitorSet):
                continue
            try:
                cluster.destroy()
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Region fallback: failed to destroy %s during cleanup: %s", attr, exc)
            setattr(self, attr, None)

        self.credentials = []

    def _get_cluster_gce_once(self, loader_info, db_info, monitor_info):  # noqa: PLR0912, PLR0914
        GceAZResolver(self.params).resolve()

        datacenters = self.params.gce_datacenters
        test_id = str(TestConfig().test_id())
        provisioners: List[GceProvisioner] = []
        for datacenter in datacenters:
            provisioners.append(
                provisioner_factory.create_provisioner(
                    backend="gce",
                    test_id=test_id,
                    region=datacenter,
                    availability_zone=self.params.get("availability_zone"),
                    network_name=self.params.get("gce_network"),
                )
            )
        if db_info["n_nodes"] is None:
            db_info["n_nodes"] = self.params.get("n_db_nodes")
        cpu = self.params.get("gce_instance_type_cpu_db")
        # unit is GB
        mem = self.params.get("gce_instance_type_mem_db")
        if cpu and mem:
            db_info["type"] = f"custom-{cpu}-{int(mem) * 1024}-ext"
        if db_info["type"] is None:
            db_info["type"] = self.params.get("gce_instance_type_db")
        if loader_info["n_nodes"] is None:
            loader_info["n_nodes"] = self.params.get("n_loaders")
        gce_image = self.params.get("gce_image_db").strip()
        user_prefix = self.params.get("user_prefix")
        self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))
        cluster_additional_disks = {
            "pd-ssd": self.params.get("gce_pd_ssd_disk_size_db"),
            "pd-standard": self.params.get("gce_pd_standard_disk_size_db"),
        }
        gce_service = get_gce_compute_instances_client()

        db_type = self.params.get("db_type")
        common_params = dict(
            gce_image_username=self.params.get("gce_image_username"),
            gce_network=self.params.get("gce_network"),
            credentials=self.credentials,
            user_prefix=user_prefix,
            params=self.params,
            gce_datacenter=datacenters,
            gce_service=gce_service,
        )
        if db_type == "cloud_scylla":
            cloud_credentials = self.params.get("cloud_credentials_path")

            credentials = [UserRemoteCredentials(key_file=cloud_credentials)]
            params = dict(
                n_nodes=[0],
                user_prefix=self.params.get("user_prefix"),
                credentials=credentials,
                params=self.params,
            )
            if not cluster_cloud:
                raise ImportError(f"cluster_cloud isn't installed. {CLUSTER_CLOUD_IMPORT_ERROR}")
            self.db_cluster = cluster_cloud.ScyllaCloudCluster(**params)
        else:
            self.db_cluster = ScyllaGCECluster(
                gce_image=gce_image,
                gce_image_type=self.params.get("gce_root_disk_type_db"),
                gce_image_size=db_info.get("disk_size") or self.params.get("root_disk_size_db"),
                gce_instance_type=db_info["type"],
                gce_n_local_ssd=self.params.get("gce_n_local_ssd_disk_db"),
                n_nodes=db_info["n_nodes"],
                add_disks=cluster_additional_disks,
                provisioners=provisioners,
                **common_params,
            )
        self.loaders = LoaderSetGCE(
            gce_image=self.params.get("gce_image_loader"),
            gce_image_type=self.params.get("gce_root_disk_type_loader"),
            gce_image_size=loader_info.get("disk_size") or self.params.get("root_disk_size_loader"),
            gce_instance_type=loader_info.get("type") or self.params.get("gce_instance_type_loader"),
            gce_n_local_ssd=self.params.get("gce_n_local_ssd_disk_loader"),
            n_nodes=loader_info["n_nodes"],
            provisioners=provisioners,
            **common_params,
        )
        if monitor_info["n_nodes"] is None:
            monitor_info["n_nodes"] = self.params.get("n_monitor_nodes")
        if sum(monitor_info["n_nodes"]) > 0:
            gce_image_monitor = self.params.get("gce_image_monitor")
            if not gce_image_monitor:
                gce_image_monitor = self.params.get("gce_image")
            self.monitors = MonitorSetGCE(
                gce_image=gce_image_monitor,
                gce_instance_type=monitor_info.get("type") or self.params.get("gce_instance_type_monitor"),
                gce_image_size=monitor_info.get("disk_size") or self.params.get("root_disk_size_monitor"),
                gce_image_type=self.params.get("gce_root_disk_type_monitor"),
                gce_n_local_ssd=self.params.get("gce_n_local_ssd_disk_monitor"),
                n_nodes=self.params.get("n_monitor_nodes"),
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                provisioners=provisioners,
                **common_params,
            )
        else:
            self.monitors = NoMonitorSet()

        if db_type == "mixed_scylla":
            self.cs_db_cluster = self._create_oracle_cluster(
                ScyllaGCECluster,
                common_params,
                user_prefix,
                gce_image=self.params.get("gce_image_db_oracle"),
                gce_image_type=self.params.get("gce_root_disk_type_db"),
                gce_image_size=db_info.get("disk_size") or self.params.get("root_disk_size_db"),
                gce_instance_type=self.params.get("gce_instance_type_db_oracle"),
                gce_n_local_ssd=self.params.get("gce_n_local_ssd_disk_db"),
                add_disks=cluster_additional_disks,
                provisioners=provisioners,
            )

    def get_cluster_azure(self, loader_info, db_info, monitor_info):
        regions = self.params.get("azure_region_name")
        test_id = str(TestConfig().test_id())
        provisioners: List[AzureProvisioner] = []
        for region in regions:
            provisioners.append(
                provisioner_factory.create_provisioner(
                    backend="azure",
                    test_id=test_id,
                    region=region,
                    availability_zone=self.params.get("availability_zone"),
                    **azure_provisioner_config(self.params),
                )
            )
        if db_info["n_nodes"] is None:
            db_info["n_nodes"] = self.params.get("n_db_nodes")
        db_info["type"] = self.params.get("azure_instance_type_db")
        if loader_info["n_nodes"] is None:
            loader_info["n_nodes"] = self.params.get("n_loaders")
        azure_image = self.params.get("azure_image_db").strip()
        user_prefix = self.params.get("user_prefix")
        self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))

        common_params = dict(
            credentials=self.credentials,
            user_prefix=user_prefix,
            params=self.params,
            region_names=regions,
        )
        self.db_cluster = ScyllaAzureCluster(
            image_id=azure_image,
            root_disk_size=db_info["disk_size"],
            instance_type=db_info["type"],
            provisioners=provisioners,
            n_nodes=db_info["n_nodes"],
            user_name=self.params.get("azure_image_username"),
            **common_params,
        )
        self.loaders = LoaderSetAzure(
            image_id=self.params.get("azure_image_loader"),
            root_disk_size=loader_info["disk_size"],
            instance_type="Standard_D2_v4",
            provisioners=provisioners,
            n_nodes=loader_info["n_nodes"],
            user_name=self.params.get("ami_loader_user"),
            **common_params,
        )
        if monitor_info["n_nodes"] is None:
            monitor_info["n_nodes"] = self.params.get("n_monitor_nodes")
        if sum(monitor_info["n_nodes"]) > 0:
            azure_image_monitor = self.params.get("azure_image_monitor")
            if not azure_image_monitor:
                azure_image_monitor = self.params.get("azure_image")
            self.monitors = MonitorSetAzure(
                image_id=azure_image_monitor,
                instance_type=self.params.get("azure_instance_type_monitor"),
                root_disk_size=self.params.get("azure_root_disk_type_monitor"),
                provisioners=provisioners,
                n_nodes=self.params.get("n_monitor_nodes"),
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                user_name=self.params.get("ami_monitor_user"),
                **common_params,
            )
        else:
            self.monitors = NoMonitorSet()

        db_type = self.params.get("db_type")
        if db_type == "mixed_scylla":
            self.cs_db_cluster = self._create_oracle_cluster(
                ScyllaAzureCluster,
                common_params,
                user_prefix,
                image_id=self.params.get("azure_image_db_oracle"),
                root_disk_size=db_info["disk_size"],
                instance_type=self.params.get("azure_instance_type_db_oracle"),
                provisioners=provisioners,
                user_name=self.params.get("azure_image_username"),
            )

    def _create_oracle_cluster(self, cluster_class, common_params: dict, user_prefix: str, **backend_kwargs):
        """Create the oracle cluster used when db_type is mixed_scylla."""
        self.test_config.mixed_cluster(True)

        oracle_user_prefix = user_prefix + ORACLE_USER_PREFIX_SUFFIX
        cluster_params = common_params | {"user_prefix": oracle_user_prefix}

        return cluster_class(
            n_nodes=self.params.get("n_test_oracle_db_nodes"),
            node_type="oracle-db",
            **backend_kwargs,
            **cluster_params,
        )

    def get_cluster_oci(self, loader_info, db_info, monitor_info):
        regions = self.params.get("oci_region_name")
        if isinstance(regions, str):
            regions = [regions]
        test_id = str(TestConfig().test_id())
        provisioners: List[OciProvisioner] = []
        for region in regions:
            provisioners.append(
                provisioner_factory.create_provisioner(
                    backend="oci",
                    test_id=test_id,
                    region=region,
                    availability_zone=self.params.get("availability_zone"),
                    fallback_to_next_availability_zone=is_az_fallback_enabled(self.params),
                )
            )
        if db_info["n_nodes"] is None:
            db_info["n_nodes"] = self.params.get("n_db_nodes")
        db_info["type"] = self.params.get("oci_instance_type_db")
        if loader_info["n_nodes"] is None:
            loader_info["n_nodes"] = self.params.get("n_loaders")
        oci_image = self.params.get("oci_image_db").strip()
        user_prefix = self.params.get("user_prefix")
        self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))

        common_params = dict(
            credentials=self.credentials,
            user_prefix=user_prefix,
            params=self.params,
            region_names=regions,
        )
        self.db_cluster = ScyllaOciCluster(
            image_id=oci_image,
            root_disk_size=db_info["disk_size"],
            instance_type=db_info["type"],
            provisioners=provisioners,
            n_nodes=db_info["n_nodes"],
            user_name=self.params.get("oci_image_username"),
            **common_params,
        )
        self.loaders = LoaderSetOci(
            image_id=self.params.get("oci_image_loader"),
            root_disk_size=loader_info["disk_size"],
            instance_type=self.params.get("oci_instance_type_loader"),
            provisioners=provisioners,
            n_nodes=loader_info["n_nodes"],
            user_name=self.params.get("ami_loader_user"),
            **common_params,
        )

        if monitor_info["n_nodes"] is None:
            monitor_info["n_nodes"] = self.params.get("n_monitor_nodes")
        if sum(monitor_info["n_nodes"]) > 0:
            self.monitors = MonitorSetOci(
                image_id=self.params.get("oci_image_monitor"),
                root_disk_size=monitor_info["disk_size"],
                instance_type=self.params.get("oci_instance_type_monitor"),
                provisioners=provisioners,
                n_nodes=monitor_info["n_nodes"],
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                user_name=self.params.get("ami_monitor_user"),
                **common_params,
            )
        else:
            self.monitors = NoMonitorSet()

        db_type = self.params.get("db_type")
        if db_type == "mixed_scylla":
            self.cs_db_cluster = self._create_oracle_cluster(
                ScyllaOciCluster,
                common_params,
                user_prefix,
                image_id=self.params.get("oci_image_db_oracle"),
                root_disk_size=db_info["disk_size"],
                instance_type=self.params.get("oci_instance_type_db_oracle"),
                provisioners=provisioners,
                user_name=self.params.get("oci_image_username"),
            )

    def get_cluster_aws(self, loader_info, db_info, monitor_info):
        """Provision AWS cluster with optional region fallback."""
        if is_region_fallback_enabled(self.params) and len(self.params.region_names) == 1:
            self._get_cluster_aws_with_region_fallback(loader_info, db_info, monitor_info)
            return
        self._get_cluster_aws_once(loader_info, db_info, monitor_info)

    def _get_cluster_aws_once(self, loader_info, db_info, monitor_info):
        """Provision AWS clusters in the configured region with AZ fallback only."""
        region_exhausted, last_error, candidates = self._attempt_region_legacy(loader_info, db_info, monitor_info)
        if region_exhausted:
            attempted_azs = ", ".join("+".join(candidate) for candidate in candidates)
            raise CriticalTestFailure(
                f"Failed creating AWS clusters in all {len(candidates)} AZ candidate(s) [{attempted_azs}]: {last_error}"
            ) from last_error

    def _attempt_region_legacy(self, loader_info, db_info, monitor_info):
        """Provision the entire cluster in the currently configured region."""
        AZResolver(self.params).resolve()

        # capacity reservation handles its own AZ fallback internally
        cr_enabled = SCTCapacityReservation.is_capacity_reservation_enabled(self.params)
        fallback_enabled = is_az_fallback_enabled(self.params) and not cr_enabled

        self._populate_aws_info_dicts(loader_info, db_info, monitor_info)

        original_az = self.params.get("availability_zone")
        if fallback_enabled and (az_candidates := AZResolver(self.params).get_fallback_candidates()):
            candidates = az_candidates
        else:
            candidates = [original_az.split(",") if original_az else []]

        region_exhausted, last_error = self._provision_legacy_with_az_fallback(
            loader_info, db_info, monitor_info, candidates, last_error=None
        )

        if region_exhausted:
            self.params["availability_zone"] = original_az
        return region_exhausted, last_error, candidates

    def _get_cluster_aws_with_region_fallback(self, loader_info, db_info, monitor_info):
        """Provision in the configured AWS region, then relocate to fallback regions on capacity exhaustion."""
        self._enforce_single_region_gate()

        original_region = self.params.region_names[0] if self.params.region_names else None
        original_az = self.params.get("availability_zone")
        original_env_region = os.environ.get("SCT_REGION_NAME")

        source_region = original_region
        region_candidates = AZResolver(self.params).get_region_fallback_candidates()
        last_error = None

        for attempt_idx, candidate in enumerate([None, *region_candidates]):
            if attempt_idx > 0:
                target_region, az_letters = candidate
                self.log.warning(
                    "Region '%s' exhausted; relocating whole cluster to '%s' (region attempt %d/%d)",
                    source_region,
                    target_region,
                    attempt_idx + 1,
                    len(region_candidates) + 1,
                )
                try:
                    self._switch_region_legacy(
                        target_region, az_letters, source_region, loader_info, db_info, monitor_info
                    )
                except RegionAMINotFoundError as exc:
                    last_error = exc
                    self.log.warning("Region '%s' ineligible (no equivalent AMI): %s", target_region, exc)
                    continue
                except Exception:
                    self._restore_region_legacy(original_region, original_az, original_env_region)
                    raise
                source_region = target_region

            try:
                region_exhausted, attempt_error, _ = self._attempt_region_legacy(loader_info, db_info, monitor_info)
            except CapacityReservationError as exc:
                region_exhausted, attempt_error = True, exc
            except Exception:
                self._restore_region_legacy(original_region, original_az, original_env_region)
                raise

            if not region_exhausted:
                current_region = self.params.region_names[0] if self.params.region_names else None
                self.test_config.persist_resolved_placement_if_changed(
                    self.test_config.test_id(),
                    original_region=original_region,
                    region_name=current_region,
                    availability_zone=self.params.get("availability_zone"),
                    amis={key: self.params.get(key) for key in self.params.ami_id_params if self.params.get(key)},
                )
                return

            last_error = attempt_error or last_error
            self._cleanup_region_legacy(source_region)

        self._restore_region_legacy(original_region, original_az, original_env_region)
        tried_regions = ", ".join(region for region, _ in region_candidates) or "(no eligible candidates)"
        raise CriticalTestFailure(
            f"Failed creating AWS clusters in region '{original_region}' and all fallback candidates [{tried_regions}]: "
            f"{last_error}"
        ) from last_error

    def _enforce_single_region_gate(self) -> None:
        enforce_single_region_gate(self.params)

    def _switch_region_legacy(self, region, az_letters, source_region, loader_info, db_info, monitor_info):
        def reset_info_device_mappings():
            # recompute AMI-root-based mappings after region switch
            for info in (loader_info, db_info, monitor_info):
                info["device_mappings"] = None

        switch_region(self.params, region, az_letters, source_region, invalidate_caches=reset_info_device_mappings)
        # region_names is env-first (see switch_region) and this path is gated to a single region,
        # so self.params.region_names already resolves to [region] here.
        self.prepare_kms_host()

    def _restore_region_legacy(self, region, availability_zone, env_region):
        restore_region(self.params, region, availability_zone, env_region)

    def _cleanup_region_legacy(self, region):
        cleanup_region(self.test_config.test_id(), region, partial_cleanup=self._cleanup_legacy_partial_aws_clusters)

    def _populate_aws_info_dicts(self, loader_info: dict, db_info: dict, monitor_info: dict) -> None:
        """Fill missing AWS info values for the current region."""
        regions = self.params.get("region_name").split()

        if loader_info["n_nodes"] is None:
            loader_info["n_nodes"] = self.params.get("n_loaders")
        if loader_info["type"] is None:
            loader_info["type"] = self.params.get("instance_type_loader")
        if loader_info["disk_size"] is None:
            loader_info["disk_size"] = self.params.get("root_disk_size_loader")
        if loader_info["device_mappings"] is None:
            if loader_info["disk_size"]:
                loader_info["device_mappings"] = [
                    {
                        "DeviceName": ec2_ami_get_root_device_name(
                            image_id=self.params.get("ami_id_loader").split()[0], region_name=regions[0]
                        ),
                        "Ebs": {"VolumeSize": loader_info["disk_size"], "VolumeType": "gp3"},
                    }
                ]
            else:
                loader_info["device_mappings"] = []

        init_db_info_from_params(db_info, params=self.params, regions=regions)
        init_monitoring_info_from_params(monitor_info, params=self.params, regions=regions)

    def _provision_legacy_with_az_fallback(
        self,
        loader_info: dict,
        db_info: dict,
        monitor_info: dict,
        candidates: list[list[str]],
        last_error: Exception | None,
    ) -> tuple[bool, Exception | None]:
        """Try AZ candidates in the current region.

        Return `(False, last_error)` on success, or `(True, last_error)` if all
        candidates fail with capacity errors.
        """
        for attempt_idx, candidate in enumerate(candidates, start=1):
            if candidate:
                self.params["availability_zone"] = ",".join(candidate)

            if attempt_idx > 1:
                self.log.warning(
                    "Capacity error in previous AZ; retrying in '%s' (attempt %d/%d)",
                    self.params["availability_zone"],
                    attempt_idx,
                    len(candidates),
                )
                self._cleanup_legacy_partial_aws_clusters()

            try:
                self._provision_legacy_aws_clusters(loader_info, db_info, monitor_info)
                return False, last_error
            except (
                botocore.exceptions.ClientError,
                ProvisioningCapacityExhausted,
                InstanceTerminatedAtLaunchError,
            ) as exc:
                if isinstance(exc, botocore.exceptions.ClientError) and not is_capacity_error(exc):
                    raise
                last_error = exc
                self.log.warning(
                    "Provision failed with capacity error in AZ '%s': %s",
                    self.params.get("availability_zone"),
                    exc,
                )

        return True, last_error

    def _cleanup_legacy_partial_aws_clusters(self) -> None:
        """Destroy partially created AWS clusters before retrying provisioning."""
        for attr in ("db_cluster", "cs_db_cluster", "loaders", "monitors"):
            cluster = getattr(self, attr, None)
            if cluster is None or isinstance(cluster, NoMonitorSet):
                continue
            with contextlib.suppress(Exception):
                cluster.destroy()
            setattr(self, attr, None)

        # A failed cluster constructor leaves its started instances in no cluster attribute. The next
        # attempt would find them by their tags. A reused cluster has the same TestId, so keep it.
        if not self.test_config.REUSE_CLUSTER:
            for region in self.params.region_names:
                terminate_stray_test_instances(self.test_config.test_id(), region)

        self.credentials = []

    def _provision_legacy_aws_clusters(self, loader_info, db_info, monitor_info):
        """Provision AWS clusters using the current region and availability zone.

        Used by `get_cluster_aws` to retry provisioning with different AZs.
        """
        run_pre_flight_capacity_probe(self.params)

        regions = self.params.get("region_name").split()
        services = get_ec2_services(regions)
        user_prefix = self.params.get("user_prefix")
        user_credentials = self.params.get("user_credentials_path")

        for _ in regions:
            self.credentials.append(UserRemoteCredentials(key_file=user_credentials))

        ami_ids = self.params.get("ami_id_db_scylla").split()
        for idx, ami_id in enumerate(ami_ids):
            wait_ami_available(services[idx].meta.client, ami_id)

        common_params = get_common_params(
            params=self.params, regions=regions, credentials=self.credentials, services=services
        )

        def _get_instance_params() -> dict:
            return dict(
                ec2_instance_type=db_info["type"],
                ec2_block_device_mappings=db_info["device_mappings"],
                n_nodes=db_info["n_nodes"],
            )

        def create_cluster(db_type="scylla"):  # noqa: PLR0911
            cl_params = _get_instance_params()
            cl_params.update(common_params)
            if db_type == "scylla":
                return ScyllaAWSCluster(
                    ec2_ami_id=self.params.get("ami_id_db_scylla").split(),
                    ec2_ami_username=self.params.get("ami_db_scylla_user"),
                    **cl_params,
                )
            elif db_type == "cassandra":
                return CassandraAWSCluster(
                    ec2_ami_id=self.params.get("ami_id_db_cassandra").split(),
                    ec2_ami_username="ubuntu",
                    **cl_params,
                )
            elif db_type == "mixed_cassandra":
                self.test_config.mixed_cluster(True)
                ami_id = self.params.get("ami_id_db_cassandra") or self.params.get("ami_id_loader")
                return CassandraAWSCluster(
                    ec2_ami_id=ami_id.split(),
                    ec2_ami_username="ubuntu",
                    ec2_instance_type=self.params.get("instance_type_db_oracle"),
                    ec2_block_device_mappings=db_info["device_mappings"],
                    n_nodes=self.params.get("n_test_oracle_db_nodes"),
                    node_type="oracle-db",
                    **(common_params | {"user_prefix": user_prefix + "-cassandra-oracle"}),
                )
            elif db_type == "mixed_scylla":
                return self._create_oracle_cluster(
                    ScyllaAWSCluster,
                    common_params,
                    user_prefix,
                    ec2_ami_id=self.params.get("ami_id_db_oracle").split(),
                    ec2_ami_username=self.params.get("ami_db_scylla_user"),
                    ec2_instance_type=self.params.get("instance_type_db_oracle"),
                    ec2_block_device_mappings=db_info["device_mappings"],
                )
            elif db_type == "cloud_scylla":
                cloud_credentials = self.params.get("cloud_credentials_path")

                credentials = [UserRemoteCredentials(key_file=cloud_credentials)]
                params = dict(
                    n_nodes=[0],
                    user_prefix=self.params.get("user_prefix"),
                    credentials=credentials,
                    params=self.params,
                )
                if not cluster_cloud:
                    raise ImportError(f"cluster_cloud isn't installed. {CLUSTER_CLOUD_IMPORT_ERROR}")
                return cluster_cloud.ScyllaCloudCluster(**params)
            return None

        db_type = self.params.get("db_type")
        if db_type in ("scylla", "cassandra"):
            self.db_cluster = create_cluster(db_type)
        elif db_type == "mixed":
            self.db_cluster = create_cluster("scylla")
            self.cs_db_cluster = create_cluster("cassandra")
        elif db_type == "mixed_scylla":
            self.db_cluster = create_cluster("scylla")
            self.cs_db_cluster = create_cluster("mixed_scylla")
        elif db_type == "mixed_cassandra":
            self.db_cluster = create_cluster("scylla")
            self.cs_db_cluster = create_cluster("mixed_cassandra")
        elif db_type == "cloud_scylla":
            self.db_cluster = create_cluster("cloud_scylla")
        else:
            self.log.error("Incorrect parameter db_type: %s", self.params.get("db_type"))

        self.loaders = LoaderSetAWS(
            ec2_ami_id=self.params.get("ami_id_loader").split(),
            ec2_ami_username=self.params.get("ami_loader_user"),
            ec2_instance_type=loader_info["type"],
            ec2_block_device_mappings=loader_info["device_mappings"],
            n_nodes=loader_info["n_nodes"],
            **common_params,
        )

        if sum(monitor_info["n_nodes"]) > 0:
            self.monitors = MonitorSetAWS(
                ec2_ami_id=self.params.get("ami_id_monitor").split(),
                ec2_ami_username=self.params.get("ami_monitor_user"),
                ec2_instance_type=monitor_info["type"],
                ec2_block_device_mappings=monitor_info["device_mappings"],
                n_nodes=monitor_info["n_nodes"],
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                **common_params,
            )
        else:
            self.monitors = NoMonitorSet()

        if self.params.get("n_vector_store_nodes") > 0:
            self.db_cluster.vector_store_cluster = VectorStoreSetAWS(
                ec2_ami_id=self.params.get("ami_id_vector_store").split(),
                ec2_ami_username=self.params.get("ami_vector_store_user"),
                ec2_instance_type=self.params.get("instance_type_vector_store"),
                n_nodes=[self.params.get("n_vector_store_nodes")],
                **common_params,
            )

    def get_cluster_docker(self):
        self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))

        container_node_params = dict(
            docker_image=self.params.get("docker_image"),
            docker_image_tag=self.params.get("scylla_version"),
            node_key_file=self.credentials[0].key_file,
        )
        common_params = dict(user_prefix=self.params.get("user_prefix"), params=self.params)

        db_type = self.params.get("db_type")
        if db_type == "cassandra":
            self.db_cluster = cluster_docker.CassandraDockerCluster(
                docker_image=self.params.get("docker_image_cassandra"),
                docker_image_tag=self.params.get("cassandra_version"),
                node_key_file=self.credentials[0].key_file,
                n_nodes=self.params.get("n_db_nodes"),
                **common_params,
            )
        else:
            self.db_cluster = cluster_docker.ScyllaDockerCluster(
                n_nodes=self.params.get("n_db_nodes"),
                **container_node_params,
                **common_params,
            )

        if self.params.get("n_vector_store_nodes") > 0:
            self.db_cluster.vector_store_cluster = cluster_docker.VectorStoreSetDocker(
                params=self.params,
                vs_docker_image=self.params.get("vector_store_docker_image"),
                vs_docker_image_tag=self.params.get("vector_store_version"),
                cluster_prefix=self.params.get("user_prefix"),
                n_nodes=self.params.get("n_vector_store_nodes"),
                node_key_file=self.credentials[0].key_file,
            )

        self.loaders = cluster_docker.LoaderSetDocker(
            n_nodes=self.params.get("n_loaders"), **container_node_params, **common_params
        )
        if sum(self.params.get("n_monitor_nodes")) > 0:
            self.monitors = cluster_docker.MonitorSetDocker(
                n_nodes=self.params.get("n_monitor_nodes"),
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                **common_params,
            )
        else:
            self.monitors = NoMonitorSet()

    def get_cluster_baremetal(self):
        baremetal_info: cluster_baremetal.BareMetalCredentials = KeyStore().get_baremetal_config(
            self.params.get("s3_baremetal_config")
        )
        user_credentials = self.params.get("user_credentials_path")
        self.credentials.append(UserRemoteCredentials(key_file=user_credentials))

        def role(section: str) -> dict:
            hosts = baremetal_info[section]
            return dict(
                n_nodes=len(hosts["node_list"]),
                # a lab host often has its private address only
                public_ips=[host.get("public_ip", host["private_ip"]) for host in hosts["node_list"]],
                private_ips=[host["private_ip"] for host in hosts["node_list"]],
                access_names=[host.get("access") for host in hosts["node_list"]],
                ssh_username=hosts["username"],
                ip_ssh_connections=hosts.get("ip_ssh_connections"),
            )

        common = dict(
            user_prefix=self.params.get("user_prefix"),
            credentials=self.credentials,
            params=self.params,
            region_names=["dummy_region"],
        )
        self.db_cluster = cluster_baremetal.ScyllaPhysicalCluster(**common, **role("db_nodes"))
        self.loaders = cluster_baremetal.LoaderSetPhysical(**common, **role("loader_nodes"))
        self.monitors = cluster_baremetal.MonitorSetPhysical(
            **common, **role("monitor_nodes"), targets=dict(db_cluster=self.db_cluster, loaders=self.loaders)
        )

    def get_cluster_k8s_local_kind_cluster(self):
        k8s_cluster = mini_k8s.LocalKindCluster(
            software_version=self.params.get("mini_k8s_version"),
            user_prefix=self.params.get("user_prefix"),
            params=self.params,
        )
        self.k8s_clusters.append(k8s_cluster)
        k8s_cluster.deploy()

        auxiliary_pool = mini_k8s.MinimalK8SNodePool(
            k8s_cluster=k8s_cluster,
            name=k8s_cluster.AUXILIARY_POOL_NAME,
            num_nodes=self.params.get("k8s_n_auxiliary_nodes") or 2,
            image_type="fake-image-type",
            instance_type="fake-instance-type",
        )
        k8s_cluster.deploy_node_pool(auxiliary_pool, wait_till_ready=False)
        for namespace in ("kube-system", "local-path-storage"):
            k8s_cluster.set_nodeselector_for_deployments(pool_name=k8s_cluster.AUXILIARY_POOL_NAME, namespace=namespace)

        loader_pool = None
        if sum(self.params.get("n_loaders")) > 0:
            loader_pool = mini_k8s.MinimalK8SNodePool(
                k8s_cluster=k8s_cluster,
                name=k8s_cluster.LOADER_POOL_NAME,
                num_nodes=sum(self.params.get("n_loaders")),
                image_type="fake-image-type",
                instance_type="fake-instance-type",
            )
            k8s_cluster.deploy_node_pool(loader_pool, wait_till_ready=False)

        scylla_pool = mini_k8s.MinimalK8SNodePool(
            k8s_cluster=k8s_cluster,
            name=k8s_cluster.SCYLLA_POOL_NAME,
            num_nodes=sum(self.params.get("n_db_nodes")),
            image_type="fake-image-type",
            instance_type="fake-instance-type",
        )
        k8s_cluster.deploy_node_pool(scylla_pool, wait_till_ready=False)
        if self.params.get("k8s_local_volume_provisioner_type") == "static":
            k8s_cluster.install_static_local_volume_provisioner(node_pools=scylla_pool)
        else:
            k8s_cluster.install_dynamic_local_volume_provisioner(node_pools=scylla_pool)

        k8s_cluster.deploy_cert_manager(pool_name=k8s_cluster.AUXILIARY_POOL_NAME)
        if self.params.get("k8s_enable_sni"):
            k8s_cluster.deploy_ingress_controller(pool_name=k8s_cluster.AUXILIARY_POOL_NAME)
        k8s_cluster.deploy_scylla_operator(pool_name=k8s_cluster.AUXILIARY_POOL_NAME)
        if self.params.get("use_mgmt"):
            k8s_cluster.deploy_scylla_manager(pool_name=k8s_cluster.AUXILIARY_POOL_NAME)

        n_monitor_nodes = self.params.get("k8s_n_monitor_nodes") or sum(self.params.get("n_monitor_nodes") or [])
        if n_monitor_nodes > 0:
            monitor_pool = mini_k8s.MinimalK8SNodePool(
                k8s_cluster=k8s_cluster,
                name=k8s_cluster.MONITORING_POOL_NAME,
                num_nodes=n_monitor_nodes,
                image_type="fake-image-type",
                instance_type="fake-instance-type",
            )
            k8s_cluster.deploy_node_pool(monitor_pool, wait_till_ready=True)
            k8s_cluster.deploy_prometheus_operator()

        self.db_cluster = mini_k8s.LocalMinimalScyllaPodCluster(
            k8s_clusters=[k8s_cluster],
            scylla_cluster_name=self.params.get("k8s_scylla_cluster_name"),
            user_prefix=self.params.get("user_prefix"),
            n_nodes=self.params.get("k8s_n_scylla_pods_per_cluster") or self.params.get("n_db_nodes"),
            params=self.params,
            node_pool_name=scylla_pool.name,
            add_nodes=False,
        )

        if sum(self.params.get("n_loaders")) > 0:
            self.loaders = cluster_k8s.LoaderPodCluster(
                k8s_clusters=[k8s_cluster],
                loader_cluster_name=self.params.get("k8s_loader_cluster_name"),
                user_prefix=self.params.get("user_prefix"),
                n_nodes=self.params.get("k8s_n_loader_pods_per_cluster") or self.params.get("n_loaders"),
                params=self.params,
                node_pool_name=loader_pool.name,
                add_nodes=False,
            )

        self._add_and_wait_for_cluster_nodes_in_parallel([self.db_cluster, self.loaders])

        # Deploy optional K8S-based monitoring
        if self.params.get("k8s_deploy_monitoring"):
            cluster_name, namespace = self.db_cluster.scylla_cluster_name, self.db_cluster.namespace
            k8s_cluster.deploy_scylla_cluster_monitoring(cluster_name=cluster_name, namespace=namespace)
            k8s_cluster.register_sct_grafana_dashboard(cluster_name=cluster_name, namespace=namespace)

        # Deploy main VM-based monitoring
        if sum(self.params.get("n_monitor_nodes")) > 0:
            self.monitors = cluster_docker.MonitorSetDocker(
                n_nodes=self.params.get("n_monitor_nodes"),
                targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                user_prefix=self.params.get("user_prefix"),
                params=self.params,
            )
        else:
            self.monitors = NoMonitorSet()

    def get_cluster_kafka(self):
        if kafka_backend := self.params.get("kafka_backend"):
            if kafka_backend == "localstack":
                self.kafka_cluster = LocalKafkaCluster(params=self.params)
                self.kafka_cluster.start()
            else:
                raise NotImplementedError(f"{kafka_backend=} not implemented")

    def get_cluster_emr(self):
        """Provision an EMR cluster if emr_release_label is configured."""
        if not self.params.get("emr_release_label"):
            return
        region_name = self.params.region_names[0]
        self.log.info("Provisioning EMR cluster in region %s...", region_name)

        ensure_emr_roles(region_name)

        aws_region = AwsRegion(region_name=region_name)
        self.emr_cluster = EmrClusterProvisioner(
            region_name=region_name,
            params=self.params,
        )

        # Get VPC subnet for same-network placement with Scylla cluster
        subnet_id = None
        if aws_region.sct_vpc:
            subnets = aws_region.sct_subnet(region_name + (self.params.get("availability_zone") or "a"))
            if subnets:
                subnet_id = subnets.id

        bootstrap_actions = None
        if self.params.get("emr_install_spark4_via_bootstrap"):
            bootstrap_actions = build_spark4_bootstrap_actions(region_name)

        self.emr_cluster.create_emr_cluster(
            test_id=self.test_config.test_id(),
            user=get_username(),
            vpc_subnet_id=subnet_id,
            test_name=self.params.get("user_prefix"),
            version=self.params.get("scylla_version"),
            bootstrap_actions=bootstrap_actions,
        )
        self.emr_cluster.wait_for_emr_cluster_ready()
        self.log.info("EMR cluster %s is ready", self.emr_cluster.cluster_id)

    @staticmethod
    def _add_and_wait_for_cluster_nodes_in_parallel(clusters):
        def _add_and_wait_for_cluster_nodes(cluster):
            if cluster.node_type == "loader":
                count = cluster.params.get("k8s_n_loader_pods_per_cluster") or sum(cluster.params.get("n_loaders"))
            elif cluster.node_type == "monitor":
                count = 1
            else:
                count = cluster.params.get("k8s_n_scylla_pods_per_cluster") or sum(cluster.params.get("n_db_nodes"))
            cluster.add_nodes(count=count, enable_auto_bootstrap=cluster.auto_bootstrap)

        add_nodes_in_parallel = ParallelObject(
            timeout=3600, objects=[[cluster] for cluster in clusters], num_workers=len(clusters)
        )
        add_nodes_in_parallel.run(func=_add_and_wait_for_cluster_nodes, unpack_objects=True, ignore_exceptions=False)

    def get_cluster_k8s_gke(self, n_k8s_clusters: int):
        gce_datacenters = self.params.gce_datacenters
        availability_zones = self.params.get("availability_zone").split(",")
        for _ in range(n_k8s_clusters):
            self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))
        for i in range(n_k8s_clusters):
            self.k8s_clusters.append(
                gke.init_k8s_gke_cluster(
                    gce_datacenter=gce_datacenters[i % len(gce_datacenters)],
                    availability_zone=availability_zones[i % len(availability_zones)],
                    cluster_uuid=(
                        f"{self.test_config.test_id()[:8]}"
                        if n_k8s_clusters < 2
                        else f"{self.test_config.test_id()[:6]}-{i + 1}"
                    ),
                    params=self.params,
                )
            )
        ParallelObject(timeout=7200, num_workers=n_k8s_clusters, objects=self.k8s_clusters).run(
            func=gke.deploy_k8s_gke_cluster, unpack_objects=True, ignore_exceptions=False
        )

        self.db_cluster = gke.GkeScyllaPodCluster(
            k8s_clusters=self.k8s_clusters,
            scylla_cluster_name=self.params.get("k8s_scylla_cluster_name"),
            user_prefix=self.params.get("user_prefix"),
            n_nodes=self.params.get("k8s_n_scylla_pods_per_cluster") or self.params.get("n_db_nodes"),
            params=deepcopy(self.params),
            node_pool_name=self.k8s_clusters[0].SCYLLA_POOL_NAME,
            add_nodes=False,
        )

        if sum(self.params.get("n_loaders")) > 0:
            self.loaders = cluster_k8s.LoaderPodCluster(
                k8s_clusters=self.k8s_clusters,
                loader_cluster_name=self.params.get("k8s_loader_cluster_name"),
                user_prefix=self.params.get("user_prefix"),
                n_nodes=self.params.get("k8s_n_loader_pods_per_cluster") or self.params.get("n_loaders"),
                params=self.params,
                node_pool_name=self.k8s_clusters[0].LOADER_POOL_NAME,
                add_nodes=False,
            )

        # NOTE: wait for Scylla and loader clusters nodes creation
        self._add_and_wait_for_cluster_nodes_in_parallel([c for c in [self.db_cluster, self.loaders] if c])

        # Deploy optional K8S-based monitoring
        if self.params.get("k8s_deploy_monitoring"):
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.deploy_prometheus_operator()
                cluster_name, namespace = self.db_cluster.scylla_cluster_name, self.db_cluster.namespace
                k8s_cluster.deploy_scylla_cluster_monitoring(cluster_name=cluster_name, namespace=namespace)
                k8s_cluster.register_sct_grafana_dashboard(cluster_name=cluster_name, namespace=namespace)

        # Deploy main VM-based monitoring
        if sum(self.params.get("n_monitor_nodes")) > 0:
            test_id = str(self.test_config.test_id())
            provisioners: List[GceProvisioner] = []
            for datacenter in gce_datacenters:
                provisioners.append(
                    provisioner_factory.create_provisioner(
                        backend="k8s-gke",
                        test_id=test_id,
                        region=datacenter,
                        availability_zone=self.params.get("availability_zone"),
                        network_name=self.params.get("gce_network"),
                    )
                )
            self.monitors = gke.MonitorSetGKE(
                gce_image=self.params.get("gce_image_monitor"),
                gce_image_username=self.params.get("gce_image_username"),
                gce_image_type=self.params.get("gce_root_disk_type_monitor"),
                gce_image_size=self.params.get("root_disk_size_monitor"),
                gce_network=self.params.get("gce_network"),
                gce_instance_type=self.params.get("gce_instance_type_monitor"),
                gce_n_local_ssd=self.params.get("gce_n_local_ssd_disk_monitor"),
                gce_datacenter=gce_datacenters,
                gce_service=get_gce_compute_instances_client(),
                credentials=self.credentials,
                provisioners=provisioners,
                user_prefix=self.params.get("user_prefix"),
                n_nodes=self.params.get("n_monitor_nodes"),
                targets={
                    "db_cluster": self.db_cluster,
                    "loaders": self.loaders,
                },
                params=self.params,
                add_nodes=False,
                monitor_id=self.test_config.test_id(),
            )
            # NOTE: add callback for the monitoring reconfiguration when
            #       Scylla pods of the appropriate Scylla cluster get new IP addresses
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.scylla_pods_ip_change_tracker_thread.register_callbacks(
                    callbacks=self.monitors.reconfigure_scylla_monitoring,
                    namespace=self.db_cluster.namespace,
                )
            self._add_and_wait_for_cluster_nodes_in_parallel([self.monitors])
        else:
            self.monitors = NoMonitorSet()

    def get_cluster_k8s_eks(self, n_k8s_clusters: int):
        region_names = self.params.region_names
        availability_zones = self.params.get("availability_zone").split(",")
        for _ in range(n_k8s_clusters):
            self.credentials.append(UserRemoteCredentials(key_file=self.params.get("user_credentials_path")))
        for i in range(n_k8s_clusters):
            self.k8s_clusters.append(
                eks.init_k8s_eks_cluster(
                    region_name=region_names[i % len(region_names)],
                    availability_zone=availability_zones[i % len(availability_zones)],
                    cluster_uuid=(
                        f"{self.test_config.test_id()[:8]}"
                        if n_k8s_clusters < 2
                        else f"{self.test_config.test_id()[:6]}-{i + 1}"
                    ),
                    params=self.params,
                    credentials=self.credentials,
                )
            )
        ParallelObject(timeout=7200, num_workers=n_k8s_clusters, objects=self.k8s_clusters).run(
            func=eks.deploy_k8s_eks_cluster, unpack_objects=True, ignore_exceptions=False
        )

        self.db_cluster = eks.EksScyllaPodCluster(
            k8s_clusters=self.k8s_clusters,
            scylla_cluster_name=self.params.get("k8s_scylla_cluster_name"),
            user_prefix=self.params.get("user_prefix"),
            n_nodes=self.params.get("k8s_n_scylla_pods_per_cluster") or self.params.get("n_db_nodes"),
            params=deepcopy(self.params),
            node_pool_name=self.k8s_clusters[0].SCYLLA_POOL_NAME,
            add_nodes=False,
        )
        if self.params.get("use_mgmt"):
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.create_iamserviceaccount_for_s3_access(
                    db_cluster_name=self.db_cluster.scylla_cluster_name,
                    namespace=self.db_cluster.namespace,
                )

        if sum(self.params.get("n_loaders")) > 0:
            self.loaders = cluster_k8s.LoaderPodCluster(
                k8s_clusters=self.k8s_clusters,
                loader_cluster_name=self.params.get("k8s_loader_cluster_name"),
                user_prefix=self.params.get("user_prefix"),
                n_nodes=self.params.get("k8s_n_loader_pods_per_cluster") or self.params.get("n_loaders"),
                params=self.params,
                node_pool_name=self.k8s_clusters[0].LOADER_POOL_NAME,
                add_nodes=False,
            )

        # NOTE: wait for Scylla and loader clusters nodes creation
        self._add_and_wait_for_cluster_nodes_in_parallel([c for c in [self.db_cluster, self.loaders] if c])

        # Deploy optional K8S-based monitoring
        if self.params.get("k8s_deploy_monitoring"):
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.deploy_prometheus_operator()
                cluster_name, namespace = self.db_cluster.scylla_cluster_name, self.db_cluster.namespace
                k8s_cluster.deploy_scylla_cluster_monitoring(cluster_name=cluster_name, namespace=namespace)
                k8s_cluster.register_sct_grafana_dashboard(cluster_name=cluster_name, namespace=namespace)

        # Deploy main VM-based monitoring
        monitor_info = {
            "n_nodes": None,
            "type": None,
            "disk_size": None,
            "disk_type": None,
            "n_local_ssd": None,
            "device_mappings": None,
        }
        init_monitoring_info_from_params(monitor_info, params=self.params, regions=region_names)
        if sum(monitor_info["n_nodes"]) > 0:
            common_params = get_common_params(
                params=self.params,
                regions=region_names,
                credentials=self.credentials,
                services=get_ec2_services(region_names),
            )
            self.monitors = MonitorSetEKS(
                ec2_ami_id=self.params.get("ami_id_monitor").split(),
                ec2_ami_username=self.params.get("ami_monitor_user"),
                ec2_instance_type=monitor_info["type"],
                ec2_block_device_mappings=monitor_info["device_mappings"],
                n_nodes=monitor_info["n_nodes"],
                targets={
                    "db_cluster": self.db_cluster,
                    "loaders": self.loaders,
                },
                add_nodes=False,
                monitor_id=self.test_config.test_id(),
                **common_params,
            )
            # NOTE: add callback for the monitoring reconfiguration when
            #       Scylla pods of the appropriate Scylla cluster get new IP addresses
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.scylla_pods_ip_change_tracker_thread.register_callbacks(
                    callbacks=self.monitors.reconfigure_scylla_monitoring,
                    namespace=self.db_cluster.namespace,
                )
            self._add_and_wait_for_cluster_nodes_in_parallel([self.monitors])
        else:
            self.monitors = NoMonitorSet()

    def get_cluster_cloud(self, loader_info, db_info, monitor_info):  # noqa: PLR0912, PLR0914
        cloud_api_client = ScyllaCloudAPIClient(
            api_url=self.params.cloud_env_credentials["base_url"],
            auth_token=self.params.cloud_env_credentials["api_token"],
            raise_for_status=True,
        )

        user_prefix = self.params.get("user_prefix")

        if db_info["n_nodes"] is None:
            db_info["n_nodes"] = self.params.get("n_db_nodes")

        if loader_info["n_nodes"] is None:
            loader_info["n_nodes"] = self.params.get("n_loaders")

        # create loaders first as their IPs should be allowed in Scylla Cloud cluster
        cloud_provider = self.params.get("xcloud_provider").lower()

        if loader_info["type"] is None:
            loader_info["type"] = self.params.cloud_provider_params.get("instance_type_loader")
        if loader_info["disk_size"] is None:
            loader_info["disk_size"] = self.params.cloud_provider_params.get("root_disk_size_loader")

        self.log.info("Creating LoaderSet for Scylla Cloud cluster on '%s' cloud provider", cloud_provider)
        if cloud_provider == "aws":
            regions = [
                self.params.cloud_provider_params.get("region"),
            ]
            init_monitoring_info_from_params(monitor_info, params=self.params, regions=regions)
            services = get_ec2_services(regions)

            user_credentials = self.params.get("user_credentials_path")
            for _ in regions:
                self.credentials.append(UserRemoteCredentials(key_file=user_credentials))

            common_params = get_common_params(
                params=self.params, regions=regions, credentials=self.credentials, services=services
            )

            if loader_info["device_mappings"] is None:
                if loader_info["disk_size"]:
                    loader_info["device_mappings"] = [
                        {
                            "DeviceName": ec2_ami_get_root_device_name(
                                image_id=self.params.get("ami_id_loader").split()[0], region_name=regions[0]
                            ),
                            "Ebs": {
                                "VolumeType": "gp3",
                                "VolumeSize": int(loader_info["disk_size"]),
                            },
                        }
                    ]
                else:
                    loader_info["device_mappings"] = []

            self.loaders = LoaderSetAWS(
                ec2_ami_id=self.params.get("ami_id_loader").split(),
                ec2_ami_username=self.params.get("ami_loader_user"),
                ec2_instance_type=loader_info["type"],
                ec2_block_device_mappings=loader_info["device_mappings"],
                n_nodes=loader_info["n_nodes"],
                **common_params,
            )

            if sum(monitor_info["n_nodes"]) > 0:
                self.monitors = MonitorSetAWS(
                    ec2_ami_id=self.params.get("ami_id_monitor").split(),
                    ec2_ami_username=self.params.get("ami_monitor_user"),
                    ec2_instance_type=monitor_info["type"],
                    ec2_block_device_mappings=monitor_info["device_mappings"],
                    n_nodes=monitor_info["n_nodes"],
                    targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                    **common_params,
                )
            else:
                self.monitors = NoMonitorSet()

        elif cloud_provider == "gce":
            gce_datacenter = self.params.cloud_provider_params.get("region")
            loader_additional_disks = {"pd-ssd": self.params.get("gce_pd_ssd_disk_size_loader")}

            user_credentials = self.params.get("user_credentials_path")
            self.credentials.append(UserRemoteCredentials(key_file=user_credentials))

            if loader_info["disk_type"] is None:
                loader_info["disk_type"] = self.params.cloud_provider_params.get("root_disk_type_loader")

            if monitor_info["n_nodes"] is None:
                monitor_info["n_nodes"] = self.params.get("n_monitor_nodes")
            if monitor_info["type"] is None:
                monitor_info["type"] = self.params.get("gce_instance_type_monitor")
            if monitor_info["disk_type"] is None:
                monitor_info["disk_type"] = self.params.get("gce_root_disk_type_monitor")
            if monitor_info["disk_size"] is None:
                monitor_info["disk_size"] = self.params.get("root_disk_size_monitor")
            if monitor_info["n_local_ssd"] is None:
                monitor_info["n_local_ssd"] = self.params.get("gce_n_local_ssd_disk_monitor")

            datacenters = gce_datacenter.split() if isinstance(gce_datacenter, str) else [gce_datacenter]
            provisioners: List[GceProvisioner] = []
            for datacenter in datacenters:
                provisioners.append(
                    provisioner_factory.create_provisioner(
                        backend="gce",
                        test_id=str(self.test_config.test_id()),
                        region=datacenter,
                        availability_zone=self.params.get("availability_zone"),
                        network_name=self.params.get("gce_network"),
                    )
                )

            common_params = dict(
                gce_image_username=self.params.get("gce_image_username"),
                gce_network=self.params.get("gce_network"),
                credentials=self.credentials,
                user_prefix=user_prefix,
                params=self.params,
                gce_datacenter=datacenters,
                gce_service=get_gce_compute_instances_client(),
            )

            self.loaders = LoaderSetGCE(
                gce_image=self.params.get("gce_image_loader"),
                gce_image_type=loader_info.get("disk_type"),
                gce_image_size=loader_info.get("disk_size"),
                gce_n_local_ssd=loader_info.get("n_local_ssd"),
                gce_instance_type=loader_info["type"],
                n_nodes=loader_info["n_nodes"],
                add_disks=loader_additional_disks,
                provisioners=provisioners,
                **common_params,
            )

            if sum(monitor_info["n_nodes"]) > 0:
                monitor_additional_disks = {"pd-ssd": self.params.get("gce_pd_ssd_disk_size_monitor")}
                self.monitors = MonitorSetGCE(
                    gce_image=self.params.get("gce_image_monitor").strip(),
                    gce_image_type=monitor_info["disk_type"],
                    gce_image_size=monitor_info["disk_size"],
                    gce_n_local_ssd=monitor_info["n_local_ssd"],
                    gce_instance_type=monitor_info["type"],
                    n_nodes=monitor_info["n_nodes"],
                    add_disks=monitor_additional_disks,
                    targets=dict(db_cluster=self.db_cluster, loaders=self.loaders),
                    provisioners=provisioners,
                    **common_params,
                )
            else:
                self.monitors = NoMonitorSet()
        else:
            self.log.warning(
                "Unsupported cloud provider '%s' for loaders, skipping loader provisioning", cloud_provider
            )
            self.loaders = None

        loader_ips = (
            [node.public_ip_address for node in self.loaders.nodes if node.public_ip_address] if self.loaders else []
        )

        self.log.info("Creating Scylla Cloud cluster with allowed IPs: client + %d loader nodes", len(loader_ips))
        self.db_cluster = ScyllaCloudCluster(
            cloud_api_client=cloud_api_client,
            user_prefix=user_prefix,
            n_nodes=db_info["n_nodes"][0],
            params=self.params,
            add_nodes=True,
            allowed_ips=loader_ips,
        )

        if sum(monitor_info["n_nodes"]) > 0:
            self.monitors.targets["db_cluster"] = self.db_cluster
            self.monitors.promproxy_config = self.db_cluster.get_promproxy_config()

    @staticmethod
    def filter_minicloud_oversized_allocations() -> None:
        """Downgrade, for the whole run, the oversized allocation every minicloud run hits in teardown.

        A shared_future wakes ~32k waiters at once and the reactor task queue grows to 262144 bytes.
        Seen on 2026.2.11 and 2026.3 minicloud provision runs, not filed against Scylla. Kept a WARNING,
        so it still reaches Argus.
        """
        oversized_allocation_filter(MINICLOUD_TASK_QUEUE_ALLOCATION_SYMBOL).publish()

    def _report_minicloud_sizing(self, config: MinicloudConfig) -> None:
        """Publish which host ran minicloud, and the guest sizes derived from it when a size knob was `auto`."""
        record = load_sizing_record(config) if self.minicloud_auto_sizing else None
        if record:
            InfoEvent(message=f"minicloud sizing derived from the host: {json.dumps(record)}").publish()
        else:
            record = host_record(config)
            InfoEvent(message=f"minicloud host: {json.dumps(record)}").publish()
        try:
            submit_minicloud_sizing_to_argus(self.test_config.argus_client(), record)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("cannot submit the minicloud host to Argus: %s", exc)

    def init_resources(self, loader_info=None, db_info=None, monitor_info=None):
        if loader_info is None:
            loader_info = {
                "n_nodes": None,
                "type": None,
                "disk_size": None,
                "disk_type": None,
                "n_local_ssd": None,
                "device_mappings": None,
            }
        if db_info is None:
            db_info = {
                "n_nodes": None,
                "type": None,
                "disk_size": None,
                "disk_type": None,
                "n_local_ssd": None,
                "device_mappings": None,
            }

        if monitor_info is None:
            monitor_info = {
                "n_nodes": None,
                "type": None,
                "disk_size": None,
                "disk_type": None,
                "n_local_ssd": None,
                "device_mappings": None,
            }

        cluster_backend = self.params.get("cluster_backend")
        if cluster_backend is None:
            cluster_backend = "aws"

        if is_minicloud_active(self.params) and self.minicloud is None:
            cfg = MinicloudConfig.from_env(params=self.params)
            cfg.log_file = os.path.join(self.logdir, "minicloud.log")
            manager = MinicloudManager(cfg)
            manager.keep_alive = bool(self.params.get("minicloud_keep_alive"))
            # params gives the memory preflight the test's node counts - without it the check
            # cannot run, and an oversized test dies mid-run as a container OOM kill instead.
            # Credentials are validated only when we are about to start a fresh container:
            # a healthy pre-started one (the CI flow) already has them mounted.
            manager.preflight_check(skip_aws_creds=manager.is_endpoint_healthy(), params=self.params)
            manager.start()
            if cluster_backend in ("aws", "aws-siren"):
                manager.prepare_regions()
                # read the capacity reservations again, now from minicloud
                SCTCapacityReservation.get_cr_from_aws(self.params)
                # the KMS setup calls AWS through boto3, so on minicloud it waits for the endpoint
                self.prepare_kms_host()
            elif cluster_backend in ("gce", "gce-siren"):
                manager.prepare_gce_network()
                self.prepare_gcp_kms()
            self.minicloud = manager
            self._report_minicloud_sizing(cfg)
            info = manager.version_info()
            MinicloudVersionReporter(
                version=info.version,
                revision_id=info.revision,
                date=info.date,
                image=info.image,
                argus_client=self.test_config.argus_client(),
            ).report()
            self.filter_minicloud_oversized_allocations()

        self.get_cluster_kafka()
        self.get_cluster_emr()

        if cluster_backend in ("aws", "aws-siren"):
            self.get_cluster_aws(loader_info=loader_info, db_info=db_info, monitor_info=monitor_info)
        elif cluster_backend in ("gce", "gce-siren"):
            self.get_cluster_gce(loader_info=loader_info, db_info=db_info, monitor_info=monitor_info)
        elif cluster_backend == "docker":
            self.get_cluster_docker()
        elif cluster_backend == "baremetal":
            self.get_cluster_baremetal()
        elif cluster_backend in ("k8s-local-kind", "k8s-local-kind-aws", "k8s-local-kind-gce"):
            self.get_cluster_k8s_local_kind_cluster()
        elif cluster_backend == "k8s-gke":
            self.get_cluster_k8s_gke(n_k8s_clusters=len(self.params.gce_datacenters))
        elif cluster_backend == "k8s-eks":
            self.get_cluster_k8s_eks(n_k8s_clusters=len(self.params.region_names))
        elif cluster_backend == "azure":
            self.get_cluster_azure(loader_info=loader_info, db_info=db_info, monitor_info=monitor_info)
        elif cluster_backend == "oci":
            self.get_cluster_oci(loader_info=loader_info, db_info=db_info, monitor_info=monitor_info)
        elif cluster_backend == "xcloud":
            self.get_cluster_cloud(loader_info=loader_info, db_info=db_info, monitor_info=monitor_info)

        # NOTE: following starts processing of the monitoring inbound events which will be posted
        #       for each of the Grafana instances (may be more than 1 in case of K8S multi-tenant setup)
        start_posting_grafana_annotations()

    def run_stress(self, stress_cmd, duration=None):
        cs_thread_pool = self.run_stress_thread(stress_cmd=stress_cmd, duration=duration)
        self.verify_stress_thread(cs_thread_pool)

    def run_stress_thread(  # noqa: PLR0911, PLR0913
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        keyspace_num=1,
        profile=None,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        keyspace_name=None,
        compaction_strategy="",
        use_single_loader=False,
        stop_test_on_failure=True,
        node_list=None,
    ):
        params = dict(
            stress_cmd=stress_cmd,
            duration=duration,
            stress_num=stress_num,
            keyspace_num=keyspace_num,
            keyspace_name=keyspace_name,
            profile=profile,
            prefix=prefix,
            round_robin=round_robin,
            stats_aggregate_cmds=stats_aggregate_cmds,
            use_single_loader=use_single_loader,
            node_list=node_list,
        )
        if "cql-stress-cassandra-stress" in stress_cmd:
            params["stop_test_on_failure"] = stop_test_on_failure
            params["compaction_strategy"] = compaction_strategy
            return self.run_cql_stress_cassandra_thread(**params)
        elif "cassandra-stress" in stress_cmd:  # cs cmdline might started with JVM_OPTION
            params["stop_test_on_failure"] = stop_test_on_failure
            params["compaction_strategy"] = compaction_strategy
            return self.run_stress_cassandra_thread(**params)
        elif stress_cmd.startswith("scylla-bench"):
            params["stop_test_on_failure"] = stop_test_on_failure
            return self.run_stress_thread_bench(**params)
        elif "cassandra-harry" in stress_cmd:
            params["stop_test_on_failure"] = stop_test_on_failure
            return self.run_stress_thread_harry(**params)
        elif stress_cmd.startswith("bin/ycsb"):
            return self.run_ycsb_thread(**params)
        elif stress_cmd.startswith("latte"):
            params["stop_test_on_failure"] = stop_test_on_failure
            return self.run_latte_thread(**params)
        elif stress_cmd.startswith("hydra-kcl"):
            return self.run_hydra_kcl_thread(**params)
        elif stress_cmd.startswith("nosqlbench"):
            params["stop_test_on_failure"] = stop_test_on_failure
            return self.run_nosqlbench_thread(**params)
        elif stress_cmd.startswith("gemini"):
            return self.run_gemini(
                cmd=stress_cmd.removeprefix("gemini").strip(),
                duration=duration,
                stress_num=stress_num,
                round_robin=round_robin,
                stop_test_on_failure=stop_test_on_failure,
            )
        elif stress_cmd.startswith("table_compare"):
            return self.run_table_compare_thread(**params)
        elif stress_cmd.startswith("python_thread"):
            return self.run_python_thread(**params)
        else:
            raise ValueError(f'Unsupported stress command: "{stress_cmd[:50]}..."')

    def run_stress_cassandra_thread(  # noqa: PLR0913
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        keyspace_num=1,
        profile=None,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        keyspace_name=None,
        compaction_strategy="",
        stop_test_on_failure=True,
        params=None,
        node_list=None,
        **_,
    ):
        if duration:
            timeout = self.get_duration(duration)
            if " duration" in stress_cmd:
                stress_cmd = re.sub(r"\sduration=\d+[mhd]\s", f" duration={duration}m ", stress_cmd)
        elif self._stress_duration and " duration=" in stress_cmd:
            timeout = self.get_duration(self._stress_duration)
            stress_cmd = re.sub(r"\sduration=\d+[mhd]\s", f" duration={self._stress_duration}m ", stress_cmd)
        else:
            timeout = get_timeout_from_stress_cmd(stress_cmd) or self.get_duration(duration)

        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure
        cs_thread = CassandraStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            keyspace_num=keyspace_num,
            compaction_strategy=compaction_strategy,
            profile=profile,
            node_list=node_list or self.db_cluster.nodes,
            round_robin=round_robin,
            client_encrypt=self.params.get("client_encrypt"),
            keyspace_name=keyspace_name,
            stop_test_on_failure=stop_test_on_failure,
            params=params or self.params,
        ).run()
        self.alter_test_tables_encryption(stress_command=stress_cmd)
        return cs_thread

    def run_cql_stress_cassandra_thread(  # noqa: PLR0913
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        keyspace_num=1,
        profile=None,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        keyspace_name=None,
        compaction_strategy="",
        stop_test_on_failure=True,
        params=None,
        **_,
    ):
        if duration:
            timeout = self.get_duration(duration)
            if " duration" in stress_cmd:
                stress_cmd = re.sub(r"\sduration=\d+[mhd]\s", f" duration={duration}m ", stress_cmd)
        elif self._stress_duration and " duration=" in stress_cmd:
            timeout = self.get_duration(self._stress_duration)
            stress_cmd = re.sub(r"\sduration=\d+[mhd]\s", f" duration={self._stress_duration}m ", stress_cmd)
        else:
            timeout = get_timeout_from_stress_cmd(stress_cmd) or self.get_duration(duration)

        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure
        cs_thread = CqlStressCassandraStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            keyspace_num=keyspace_num,
            compaction_strategy=compaction_strategy,
            profile=profile,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            client_encrypt=self.params.get("client_encrypt"),
            keyspace_name=keyspace_name,
            stop_test_on_failure=stop_test_on_failure,
            params=params or self.params,
        ).run()
        self.alter_test_tables_encryption(stress_command=stress_cmd)
        return cs_thread

    def run_stress_thread_bench(
        self, stress_cmd, duration=None, round_robin=False, stats_aggregate_cmds=True, stop_test_on_failure=True, **_
    ):
        if duration:
            timeout = self.get_duration(duration)
        elif self._stress_duration and "-duration=" in stress_cmd:
            timeout = self.get_duration(self._stress_duration)
            stress_cmd = re.sub(r"\s-duration[=\s]+\d+[mhd]+\s*", f" -duration={self._stress_duration}m ", stress_cmd)
        else:
            timeout = get_timeout_from_stress_cmd(stress_cmd) or self.get_duration(duration)
        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure

        bench_thread = ScyllaBenchThread(
            stress_cmd,
            loader_set=self.loaders,
            timeout=timeout,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            stop_test_on_failure=stop_test_on_failure,
            params=self.params,
        )
        bench_thread.run()

        self.alter_test_tables_encryption(stress_command=stress_cmd)
        return bench_thread

    def run_stress_thread_harry(
        self, stress_cmd, duration=None, round_robin=False, stats_aggregate_cmds=True, stop_test_on_failure=True, **_
    ):
        timeout = self.get_duration(duration)

        if not self.params.get("stop_test_on_stress_failure"):
            stop_test_on_failure = False

        harry_thread = CassandraHarryThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            stop_test_on_failure=stop_test_on_failure,
            params=self.params,
            credentials=self.db_cluster.get_db_auth(),
        )
        harry_thread.run()
        return harry_thread

    def run_ycsb_thread(
        self, stress_cmd, duration=None, stress_num=1, prefix="", round_robin=False, stats_aggregate_cmds=True, **_
    ):
        timeout = self.get_duration(duration)

        return YcsbStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            params=self.params,
            cluster_tester=self,
        ).run()

    def run_latte_thread(
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        stop_test_on_failure=True,
        node_list=None,
        extra_files_to_stage=None,
        record_hdr=True,
        loader=None,
        **_,
    ):
        if duration:
            timeout = self.get_duration(duration)
            stress_cmd = re.sub(LATTE_TIME_DURATION_RE, f" --duration {duration}m", stress_cmd)
        elif self._stress_duration and (" --duration" in stress_cmd or " -d" in stress_cmd):
            timeout = self.get_duration(self._stress_duration)
            stress_cmd = re.sub(LATTE_TIME_DURATION_RE, f" --duration {self._stress_duration}m", stress_cmd)
        else:
            timeout = get_timeout_from_stress_cmd(stress_cmd) or self.get_duration(duration)

        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure
        return LatteStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=node_list or self.db_cluster.nodes,
            round_robin=round_robin,
            stop_test_on_failure=stop_test_on_failure,
            params=self.params,
            extra_files_to_stage=extra_files_to_stage,
            record_hdr=record_hdr,
            loader=loader,
        ).run()

    def run_hydra_kcl_thread(
        self, stress_cmd, duration=None, stress_num=1, prefix="", round_robin=False, stats_aggregate_cmds=True, **_
    ):
        timeout = self.get_duration(duration)

        return KclStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            params=self.params,
        ).run()

    def run_nosqlbench_thread(
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        stop_test_on_failure=True,
        **_,
    ):
        timeout = self.get_duration(duration)

        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure
        return NoSQLBenchStressThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            stop_test_on_failure=stop_test_on_failure,
            params=self.params,
        ).run()

    def run_table_compare_thread(self, stress_cmd, duration=None, stress_num=1, round_robin=False, **_):
        timeout = self.get_duration(duration)

        return CompareTablesSizesThread(
            loader_set=self.loaders,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=self.db_cluster.nodes,
            round_robin=round_robin,
            params=self.params,
        ).run()

    def run_cdclog_reader_thread(
        self,
        stress_cmd,
        duration=None,
        stress_num=1,
        prefix="",
        round_robin=False,
        stats_aggregate_cmds=True,
        enable_batching=True,
        keyspace_name=None,
        base_table_name=None,
    ):
        timeout = self.get_duration(duration)

        return CDCLogReaderThread(
            loader_set=self.loaders,
            termination_event=self.db_cluster.nemesis_termination_event,
            stress_cmd=stress_cmd,
            timeout=timeout,
            stress_num=stress_num,
            node_list=self.db_cluster.nodes,
            keyspace_name=keyspace_name,
            base_table_name=base_table_name,
            enable_batching=enable_batching,
            round_robin=round_robin,
            params=self.params,
        ).run()

    def run_gemini(self, cmd, duration=None, stress_num=1, round_robin=False, stop_test_on_failure=True, **_):
        if duration:
            timeout = self.get_duration(duration)
        elif self._stress_duration:
            timeout = self.get_duration(self._stress_duration)
            cmd = apply_gemini_stress_duration(cmd, self._stress_duration)
        else:
            timeout = get_timeout_from_stress_cmd(cmd) or self.get_duration(duration)
        stop_test_on_failure = False if not self.params.get("stop_test_on_stress_failure") else stop_test_on_failure
        return GeminiStressThread(
            test_cluster=self.db_cluster,
            oracle_cluster=self.cs_db_cluster,
            loaders=self.loaders,
            stress_cmd=cmd,
            timeout=timeout,
            params=self.params,
            stress_num=stress_num,
            round_robin=round_robin,
            stop_test_on_failure=stop_test_on_failure,
        ).run()

    def run_python_thread(self, stress_cmd, duration=None, **_):
        timeout = self.get_duration(duration)

        options = parse_python_thread_command(stress_cmd)
        klass_thread = next(iter([t for t in PYTHON_THREAD_LIST if options.get("thread") == t.__name__]), None)
        assert klass_thread
        thread = klass_thread(tester=self, timeout=timeout, params=self.params, **options)
        thread.start()
        return thread

    def kill_stress_thread(self):
        if self.loaders:  # the test can fail on provision step and loaders are still not provisioned
            self.loaders.kill_stress_thread()

    def verify_stress_thread(self, thread_pool: list, error_handler: callable = None) -> bool:
        """
        Waits for all provided stress threads to be completed, parses their results, and determines whether
        stress commands have completed successfully in ALL threads.

        An optional error handler can be provided to execute a custom post-stress action if errors are detected.
        For example, if a 'prepare test table' pre-condition stress command fails, the handler can be used to abort the
        nemesis early and prevent proceeding with the main stress.

        :param thread_pool: list, a pool of stress threads to wait for completion
        :param error_handler: (optional) callable, a custom handler for stress errors

        :return: bool, indication whether all stress threads have completed successfully
        """
        results, errors = thread_pool.parse_results()
        if not results:
            self.log.warning("There is no stress results, probably stress thread has failed.")

        # split errors by severity so WARNING-severity errors do not trigger test failure
        real_errors, warnings = {}, {}
        if isinstance(errors, dict):
            for loader_name, errs in errors.items():
                for severity, msg in errs:
                    target = warnings if severity == Severity.WARNING else real_errors
                    target.setdefault(loader_name, []).append(msg)
        else:
            real_errors = errors

        if warnings:
            warnings_msg = "\n".join(f"{node}:\n  " + "\n  ".join(msgs[-5:]) for node, msgs in warnings.items() if msgs)
            self.log.warning("stress warnings on nodes:\n%s", warnings_msg)

        if error_handler:
            error_handler(thread_pool, real_errors)
        if real_errors:
            # Sometimes, we might have an epic error messages list
            # that will make small machines driving the test
            # to run out of memory when writing the XML report. Since
            # the error message is merely informational, let's simply
            # use the last 5 lines for the final error message.
            if isinstance(real_errors, dict):
                filtered_errors = {k: v[-5:] for k, v in real_errors.items() if v}
                errors_msg = "\n".join(
                    f"{node}:\n  " + "\n  ".join(err_list) for node, err_list in filtered_errors.items()
                )
            elif isinstance(real_errors, list):
                errors_msg = "\n  ".join(real_errors[-5:])  # Use last 5 entries from the list
            self.log.warning("stress errors on nodes:\n%s", errors_msg)
        return results and not real_errors

    def get_stress_results(self, queue, store_results=True) -> list[dict | None]:
        results = queue.parse_results()[0]
        return results

    def get_stress_results_bench(self, queue):
        results = queue.get_stress_results_bench()
        return results

    def verify_cdclog_reader_results(self, cdcreadstessors_queue, update_es=False):
        results = cdcreadstessors_queue.get_results()
        if not results:
            self.log.warning("There are no cdclog_reader results")

        return results

    @staticmethod
    def get_gemini_results(queue):
        return queue.get_gemini_results()

    def verify_gemini_results(self, queue):
        results = queue.get_gemini_results()

        stats = {"results": [], "errors": {}}
        if not results:
            self.log.error("Gemini results are not found")
            stats["status"] = "FAILED"
        else:
            result = queue.verify_gemini_results(results)
            stats.update(result)

        return stats

    @staticmethod
    def run_fullscan_thread(fullscan_params: ThreadParams, thread_name: str):
        """Run thread of cql command select *

        Calculate test duration and timeout interval between
        requests and execute the thread with cqlsh command to
        db node 'select * from ks.cf, where ks and cf are
        random choosen from current configuration'

        Keyword Arguments:
            fullscan_params: FullScanParams object with params relevant for starting
            the ScanOperationThread
        """
        ScanOperationThread(thread_params=fullscan_params, thread_name=thread_name).start()

    def run_commit_log_check_thread(self, duration):
        CommitLogCheckThread.run(self, duration)

    def run_tombstone_gc_verification_thread(
        self, duration=None, interval=600, propagation_delay_in_seconds=3600, **kwargs
    ):
        """Run a thread of tombstones gc verification.

        1. Search for repair history.
        2. Go over node sstables, created after last repair.
        3. Run an sstable dump to get sstables data.
        4. Go over the output, searching for tombstones.
        5. If a tombstone creation time (+propagation-delay) is earlier than last repair then ==>
            raise a tombstone-gc-verification error.

        Keyword Arguments:
            interval {number} -- interval between requests in seconds (default: {600})
            duration {int} -- duration of running thread in min (default: {None})
        """
        TombstoneGcVerificationThread(
            db_cluster=self.db_cluster,
            duration=self.get_duration(duration),
            interval=interval,
            termination_event=self.db_cluster.nemesis_termination_event,
            propagation_delay_in_seconds=propagation_delay_in_seconds,
            **kwargs,
        ).start()

    @staticmethod
    def is_keyspace_in_cluster(session, keyspace_name):
        query_result = session.execute("SELECT * FROM system_schema.keyspaces;")
        keyspace_list = [row.keyspace_name.lower() for row in query_result.current_rows]
        return keyspace_name.lower() in keyspace_list

    def wait_validate_keyspace_existence(self, session, keyspace_name, timeout=180, step=5):
        text = f'waiting for the keyspace "{keyspace_name}" to be created in the cluster'
        does_keyspace_exist = wait.wait_for(
            func=self.is_keyspace_in_cluster,
            step=step,
            text=text,
            timeout=timeout,
            session=session,
            keyspace_name=keyspace_name,
            throw_exc=False,
        )
        return does_keyspace_exist

    def create_keyspace(self, keyspace_name, replication_factor, tablets_config: Optional[TabletsConfiguration] = None):
        """
        If replication_factor is int, the all DC's will have the same replication factor, if 0, use LocalReplicationStrategy
        If replication_factor is dict, the keys are the DC's names and the values are the replication factor for each DC
        e.g.
        {"dc_name1": 4, "dc_name2": 6, "<dc_name>": <int>...}
        """
        execution_node, validation_node = self.db_cluster.nodes[0], self.db_cluster.nodes[-1]
        with self.db_cluster.cql_connection_patient(execution_node) as session:
            if isinstance(replication_factor, int):
                if replication_factor == 0:
                    replication_strategy = LocalReplicationStrategy()
                else:
                    replication_strategy = NetworkTopologyReplicationStrategy(default_rf=replication_factor)
            else:
                replication_strategy = NetworkTopologyReplicationStrategy(**replication_factor)

            cmd = "CREATE KEYSPACE IF NOT EXISTS %s WITH replication=%s" % (keyspace_name, str(replication_strategy))
            if tablets_config:
                cmd += " AND TABLETS = %s" % tablets_config
            execution_result = session.execute(cmd)
            self.actions_log.info(f"Keyspace {keyspace_name} created with statement: {cmd}")

        if execution_result:
            self.log.debug(f"keyspace creation result: {execution_result.response_future}")
        with self.db_cluster.cql_connection_patient(validation_node) as session:
            does_keyspace_exist = self.wait_validate_keyspace_existence(session, keyspace_name)
        return does_keyspace_exist

    def create_table(
        self,
        name,
        key_type="varchar",  # noqa: PLR0913
        speculative_retry=None,
        read_repair=None,
        compression=None,
        gc_grace=None,
        columns=None,
        compaction=None,
        compact_storage=False,
        scylla_encryption_options=None,
        keyspace_name=None,
        sstable_size=None,
    ):
        additional_columns = ""
        if columns is not None:
            for key, value in columns.items():
                additional_columns = "%s, %s %s" % (additional_columns, key, value)

        if additional_columns == "":
            query = (
                "CREATE COLUMNFAMILY IF NOT EXISTS %s (key %s, c varchar, v varchar, "
                "PRIMARY KEY(key, c)) WITH comment='test cf'" % (name, key_type)
            )
        else:
            query = "CREATE COLUMNFAMILY IF NOT EXISTS %s (key %s PRIMARY KEY%s) WITH comment='test cf'" % (
                name,
                key_type,
                additional_columns,
            )

        if compression is not None:
            query = "%s AND compression = { 'sstable_compression': '%sCompressor' }" % (query, compression)
        else:
            # if a compression option is omitted, C*
            # will default to lz4 compression
            query += " AND compression = {}"

        if compaction is not None or sstable_size:
            compaction = compaction or self.params.get("compaction_strategy")
            prefix = " AND compaction={"
            postfix = "}"
            compaction_clause = " 'class': '%s'" % compaction
            if sstable_size and compaction in [CompactionStrategy.LEVELED.value, CompactionStrategy.INCREMENTAL.value]:
                compaction_clause += ", 'sstable_size_in_mb' : '%s'" % sstable_size
            query += prefix + compaction_clause + postfix

        if read_repair is not None:
            query = "%s AND read_repair_chance=%f" % (query, read_repair)
        if gc_grace is not None:
            query = "%s AND gc_grace_seconds=%d" % (query, gc_grace)
        if speculative_retry is not None:
            query = "%s AND speculative_retry='%s'" % (query, speculative_retry)
        if scylla_encryption_options:
            query = "%s AND scylla_encryption_options=%s" % (query, scylla_encryption_options)
        if compact_storage:
            query += " AND COMPACT STORAGE"
        self.log.debug(f"CQL query to execute: {query}")
        with self.db_cluster.cql_connection_patient(node=self.db_cluster.nodes[0], keyspace=keyspace_name) as session:
            session.execute(query)
        self.actions_log.info(f"Created {name} table with statement: {query}")
        time.sleep(0.2)

    def truncate_cf(self, ks_name: str, table_name: str, session: Session, truncate_timeout_sec: int | None = None):
        try:
            timeout = f" USING TIMEOUT {truncate_timeout_sec}s" if truncate_timeout_sec else ""
            session.execute(f"TRUNCATE TABLE {ks_name}.{table_name}{timeout}")
        except Exception as ex:  # noqa: BLE001
            self.log.debug(f"Failed to truncate base table {ks_name}.{table_name}. Error: {ex!s}")

    def _wait_for_view(self, scylla_cluster, session, key_space, view):
        self.log.debug(f"Waiting for view {key_space}.{view} to finish building...")

        def _view_build_finished(live_nodes_amount):
            result = self.rows_to_list(
                session.execute(
                    "SELECT status FROM system_distributed.view_build_status WHERE "
                    f"keyspace_name='{key_space}' "
                    f"AND view_name='{view}'"
                )
            )
            self.log.debug(f"View build status result: {result}")
            return len([status for status in result if status[0] == "SUCCESS"]) >= live_nodes_amount

        attempts = 20
        nodes_status = scylla_cluster.get_nodetool_status()
        live_nodes_amount = 0
        for dc in nodes_status.itervalues():
            for ip in dc.itervalues():
                if ip["state"] == "UN":
                    live_nodes_amount += 1

        while attempts > 0:
            if _view_build_finished(live_nodes_amount):
                return
            time.sleep(3)
            attempts -= 1

        raise Exception(f"View {key_space}.{view} not built")

    def _wait_for_view_build_start(self, session, key_space, view, seconds_to_wait=20):
        def _check_build_started():
            result = self.rows_to_list(
                session.execute(
                    "SELECT last_token FROM system.views_builds_in_progress "
                    f"WHERE keyspace_name='{key_space}' AND view_name='{view}'"
                )
            )
            self.log.debug(f"View build in progress: {result}")
            return result != []

        self.log.debug("Ensure view building started.")
        start = time.time()
        while not _check_build_started():
            if time.time() - start > seconds_to_wait:
                raise Exception(f"View building didn't start in {seconds_to_wait} seconds")

    @staticmethod
    def rows_to_list(rows):
        return [list(row) for row in rows]

    def copy_table(self, node, src_keyspace, src_table, dest_keyspace, dest_table, columns_list=None, copy_data=False):
        """
        Create table with same structure as <src_keyspace>.<src_table>.
        If columns_list is supplied, the table with create with the columns that in the columns_list
        Copy data from <src_keyspace>.<src_view> to <dest_keyspace>.<dest_table> if copy_data is True
        """
        result = True
        create_statement = "SELECT * FROM system_schema.table where table_name = '%s' and keyspace_name = '%s'" % (
            src_table,
            src_keyspace,
        )
        if not self.create_table_as(
            node, src_keyspace, src_table, dest_keyspace, dest_table, create_statement, columns_list
        ):
            return False

        if copy_data:
            try:
                result = self.copy_data_between_tables(
                    node, src_keyspace, src_table, dest_keyspace, dest_table, columns_list
                )
            except Exception as error:  # noqa: BLE001
                self.log.error("Copying data from %s to %s failed with error: %s", src_table, dest_table, error)
                return False

        return result

    def copy_view(self, node, src_keyspace, src_view, dest_keyspace, dest_table, columns_list=None, copy_data=False):
        """
        Create table with same structure as <src_keyspace>.<src_view>.
        If columns_list is supplied, the table with create with the columns that in the columns_list
        Copy data from <src_keyspace>.<src_view> to <dest_keyspace>.<dest_table> if copy_data is True
        """
        result = True
        create_statement = "SELECT * FROM system_schema.views where view_name = '%s' and keyspace_name = '%s'" % (
            src_view,
            src_keyspace,
        )
        self.log.debug(f"Start create table with statement: {create_statement}")
        if not self.create_table_as(
            node, src_keyspace, src_view, dest_keyspace, dest_table, create_statement, columns_list
        ):
            return False
        self.log.debug("Finish create table")
        if copy_data:
            try:
                result = self.copy_data_between_tables(
                    node, src_keyspace, src_view, dest_keyspace, dest_table, columns_list
                )
            except Exception as error:  # noqa: BLE001
                self.log.error("Copying data from %s to %s failed with error %s", src_view, dest_table, error)
                return False

        return result

    def create_table_as(
        self, node, src_keyspace, src_table, dest_keyspace, dest_table, create_statement, columns_list=None
    ):
        """Create table with same structure as another table or view
        If columns_list is supplied, the table with create with the columns that in the columns_list
        """
        with self.db_cluster.cql_connection_patient(node) as session:
            result = rows_to_list(session.execute(create_statement))
            if result:
                result = session.execute(f"SELECT * FROM {src_keyspace}.{src_table} LIMIT 1")

                primary_keys = []
                # Create table with table/view structure
                columns = list(zip(result.column_names, [typelist.typename for typelist in result.column_types]))

                # if columns list was supplied, create the table with those columns only
                if columns_list:
                    column_types = []
                    for column in columns_list:
                        column_types.extend(column_type for column_type in columns if column == column_type[0])
                    columns = column_types

                if not columns:
                    self.log.error(
                        "Wrong supplied columns list: %s. The columns do not exist in the %s.%s table",
                        columns,
                        src_keyspace,
                        src_table,
                    )
                    return False

                for column in columns_list or result.column_names:
                    column_kind = session.execute(
                        f"select kind from system_schema.columns where keyspace_name='{src_keyspace}' "
                        f"and table_name='{src_table}' and column_name='{column}'"
                    )
                    if column_kind.current_rows[0].kind in ["partition_key", "clustering"]:
                        primary_keys.append(column)

                if not primary_keys:
                    primary_keys.append(columns[0][0])

                create_cql = "create table {keyspace}.{name} ({columns}, PRIMARY KEY ({pk}))".format(
                    keyspace=dest_keyspace,
                    name=dest_table,
                    columns=", ".join(["%s %s" % (c[0], c[1]) for c in columns]),
                    pk=", ".join(primary_keys),
                )
                self.log.debug(f"Create new table with cql: {create_cql}")
                session.execute(create_cql)
                return True
            return False

    def copy_data_between_tables(self, node, src_keyspace, src_table, dest_keyspace, dest_table, columns_list=None):
        """Copy all data from one table/view to another table
        Structure of the tables has to be same
        """
        self.log.debug("Start copying data")
        with self.db_cluster.cql_connection_patient(node, verbose=False) as session:
            # Copy data from source to the destination table
            statement = "SELECT {columns} FROM {keyspace}.{table}".format(
                keyspace=src_keyspace, table=src_table, columns=",".join(columns_list) if columns_list else "*"
            )
            # Get table columns list
            result = session.execute(statement + " LIMIT 1")
            columns = result.column_names

            # Fetch all rows from view / table
            source_table_rows = fetch_all_rows(session=session, default_fetch_size=5000, statement=statement)
            if not source_table_rows:
                self.log.error("Can't copy data from %s. Fetch all rows failed, see error above", src_table)
                return False

            # TODO: Temporary function. Will be removed
            self.log.debug(f"Rows in the {src_table} MV before saving: {len(source_table_rows)}")

            insert_statement = session.prepare(
                "insert into {keyspace}.{name} ({columns}) values ({values})".format(
                    keyspace=dest_keyspace,
                    name=dest_table,
                    columns=", ".join(columns),
                    values=", ".join(["?" for _ in columns]),
                )
            )

            # Save all rows
            # Workers = Parallel queries = (nodes in cluster) x (cores in node) x 3
            # (from https://www.scylladb.com/2017/02/13/efficient-full-table-scans-with-scylla-1-6/)
            cores = self.db_cluster.nodes[0].cpu_cores
            if not cores:
                # If CPU core didn't find, put 8 as default
                cores = 8
            max_workers = len(self.db_cluster.nodes) * cores * 3

            session.default_consistency_level = ConsistencyLevel.QUORUM

            results = execute_concurrent_with_args(
                session=session,
                statement=insert_statement,
                parameters=source_table_rows,
                concurrency=max_workers,
                results_generator=True,
            )

            try:
                succeeded_rows = sum(1 for (success, result) in results if success)
                if succeeded_rows != len(source_table_rows):
                    self.log.warning(
                        "Problem during copying data. Not all rows were inserted. "
                        "Rows expected to be inserted: %s; "
                        "Actually inserted rows: %s.",
                        len(source_table_rows),
                        succeeded_rows,
                    )
                    return False
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Problem during copying data: %s", exc)
                return False

            result = session.execute(f"SELECT count(*) FROM {dest_keyspace}.{dest_table}")
            if result:
                if result.current_rows[0].count != len(source_table_rows):
                    self.log.warning(
                        "Problem during copying data. Rows in source table: %s; Rows in destination table: %s.",
                        len(source_table_rows),
                        len(result.current_rows),
                    )
                    return False
        self.log.debug("All rows have been copied from %s to %s", src_table, dest_table)
        return True

    def get_describecluster_info(self) -> Optional[ClusterInformation]:
        """
        Runs the 'nodetool describecluster' command on a node.

        Example output:

        nodetool describecluster

        Cluster Information:
             Name: Test Cluster
             Snitch: org.apache.cassandra.locator.SimpleSnitch
             Partitioner: org.apache.cassandra.dht.Murmur3Partitioner
             Schema versions:
                     86a67fc7-1d7c-3dc3-9be9-9c86b27e2506: [172.17.0.2]

        The output is then packaged into a ClusterInformation
        namedtuple, for easier access to the fields.
        """
        node = self.db_cluster.get_node()
        describecluster_output = node.run_nodetool(sub_cmd="describecluster")

        if describecluster_output.ok:
            desc_stdout = describecluster_output.stdout
            name_pattern = re.compile(r"((?<=Name: )[\w _-]*)")
            snitch_pattern = re.compile(r"((?<=Snitch: )[\w.]*)")
            partitioner_pattern = re.compile(r"((?<=Partitioner: )[\w.]*)")
            schema_versions_pattern = re.compile(r"([a-z0-9-]{36}: \[[\d., ]*\])")

            name = name_pattern.search(desc_stdout).group()
            snitch = snitch_pattern.search(desc_stdout).group()
            partitioner = partitioner_pattern.search(desc_stdout).group()
            schemas = schema_versions_pattern.findall(desc_stdout)
            schema_versions = []
            if schemas:
                for item in schemas:
                    split = item.split(":")
                    schema_id = split[0].strip()
                    node_ips = split[-1].strip()
                    schema_versions.append(SchemaVersion(schema_id=schema_id, node_ips=node_ips))

            return ClusterInformation(
                name=name, snitch=snitch, partitioner=partitioner, schema_versions=schema_versions
            )

        return None

    def get_nemesis_report(self, cluster):
        for current_nemesis in cluster.nemesis:
            with silence(parent=self, name=f"get_nemesis_report(cluster={cluster!s})"):
                current_nemesis.report()

    @silence()
    def stop_nemesis(self, cluster):
        cluster.stop_nemesis(timeout=1800)

    @silence()
    def stop_kms_key_rotation_threads(self, cluster):
        cluster.stop_kms_key_rotation_threads()

    @silence()
    def stop_resources_stop_tasks_threads(self, cluster):
        nodes = list(cluster.nodes)
        for node in nodes:
            node.stop_task_threads()

        def wait_till_tasks_threads_are_stopped(node):
            with silence(parent=self, name=f"stop_resources_stop_tasks_threads(cluster={cluster!s})"):
                node.wait_till_tasks_threads_are_stopped()

        # the waits are mostly local, for threads that already got the stop signal, so the cap only keeps
        # a cluster of hundreds of nodes from getting a thread for each node
        ParallelObject(objects=nodes, timeout=None, num_workers=50, disable_logging=True).run(
            wait_till_tasks_threads_are_stopped, ignore_exceptions=True
        )

    @silence()
    def get_backtraces(self, cluster):
        cluster.get_backtraces()

    @silence()
    def stop_resources(self):
        self.log.debug("Stopping all resources")
        SCTCapacityReservation.cancel(self.params)
        SCTDedicatedHosts.release(self.params)
        with silence(parent=self, name="Kill Stress Threads"):
            self.kill_stress_thread()

        if self.db_cluster:
            self.get_nemesis_report(self.db_cluster)
            self.stop_resources_stop_tasks_threads(self.db_cluster)
            self.get_backtraces(self.db_cluster)

        if self.loaders:
            self.get_backtraces(self.loaders)
            self.stop_resources_stop_tasks_threads(self.loaders)

        if self.monitors:
            self.get_backtraces(self.monitors)
            self.stop_resources_stop_tasks_threads(self.monitors)

    @silence()
    def destroy_cluster(self, cluster):
        cluster.destroy()

    @silence()
    def set_keep_alive_on_failure(self, cluster):
        cluster.set_keep_alive_on_failure()

    @silence()
    def destroy_credentials(self):
        if self.credentials is not None:
            for credential in self.credentials:
                credential.destroy()
            self.credentials = []

    @property
    def left_processes_log(self):
        return os.path.join(TestConfig().logdir(), "left_processes.log")

    @silence()
    def show_alive_threads(self):
        return gather_live_threads_and_dump_to_file(self.left_processes_log)

    @silence()
    def show_alive_processes(self):
        return gather_live_processes_and_dump_to_file(self.left_processes_log)

    def _stop_all_node_task_threads(self):
        """Stop DbLogReader and other task threads on all nodes.

        Prevents daemon threads from feeding events into a dead queue
        after event consumers are stopped, which would cause the process
        to hang on exit (QueueFeederThread blocked on write to dead pipe).
        """
        for cluster in [self.db_cluster, self.loaders, self.monitors]:
            if not cluster:
                continue
            for node in cluster.nodes:
                node.stop_task_threads()

    @silence()
    def clean_resources(self):
        self._stop_all_node_task_threads()
        if not self.params.get("execute_post_behavior"):
            self.log.info("Resources will continue to run")
            if getattr(self, "minicloud", None) is not None:
                self.minicloud.keep_alive = True
                self.log.info("minicloud keep_alive set (execute_post_behavior=false)")
            return

        actions_per_cluster_type = get_post_behavior_actions(self.params)
        critical_events = get_testrun_status(self.test_config.test_id(), self.logdir, only_critical=True)

        if self.db_cluster and self.db_cluster.vector_store_cluster:
            action = actions_per_cluster_type["vector_store_nodes"]["action"]
            self.log.info("Action for vector store nodes is %s", action)
            if (action == "destroy") or (action == "keep-on-failure" and not critical_events):
                self.destroy_cluster(self.db_cluster.vector_store_cluster)
                self.db_cluster.vector_store_cluster = None
            elif action == "keep-on-failure" and critical_events:
                self.log.info("Critical errors found. Set keep flag for vector store nodes")
                self.test_config.keep_cluster(node_type="vector_store_nodes", val="keep")
                self.set_keep_alive_on_failure(self.db_cluster.vector_store_cluster)

        if self.db_cluster is not None:
            action = actions_per_cluster_type["db_nodes"]["action"]
            self.log.info("Action for db nodes is %s", action)
            if (action == "destroy") or (action == "keep-on-failure" and not critical_events):
                self.destroy_cluster(self.db_cluster)
                self.db_cluster = None
                if self.cs_db_cluster:
                    self.destroy_cluster(self.cs_db_cluster)
            elif action == "keep-on-failure" and critical_events:
                self.log.info("Critical errors found. Set keep flag for db nodes")
                self.test_config.keep_cluster(node_type="db_nodes", val="keep")
                self.set_keep_alive_on_failure(self.db_cluster)
                if self.cs_db_cluster:
                    self.set_keep_alive_on_failure(self.cs_db_cluster)

        if self.loaders is not None:
            action = actions_per_cluster_type["loader_nodes"]["action"]
            self.log.info("Action for loader nodes is %s", action)
            if (action == "destroy") or (action == "keep-on-failure" and not critical_events):
                self.destroy_cluster(self.loaders)
                self.loaders = None
            elif action == "keep-on-failure" and critical_events:
                self.log.info("Critical errors found. Set keep flag for loader nodes")
                self.test_config.keep_cluster(node_type="loader_nodes", val="keep")
                self.set_keep_alive_on_failure(self.loaders)

        if self.monitors is not None:
            action = actions_per_cluster_type["monitor_nodes"]["action"]
            self.log.info("Action for monitor nodes is %s", action)
            if (action == "destroy") or (action == "keep-on-failure" and not critical_events):
                self.destroy_cluster(self.monitors)
                self.monitors = None
            elif action == "keep-on-failure" and critical_events:
                self.log.info("Critical errors found. Set keep flag for monitor nodes")
                self.test_config.keep_cluster(node_type="monitor_nodes", val="keep")
                self.set_keep_alive_on_failure(self.monitors)

        if self.emr_cluster and self.emr_cluster.cluster_id:
            action = actions_per_cluster_type["emr_cluster"]["action"]
            self.log.info("Action for EMR cluster is %s", action)
            if (action == "destroy") or (action == "keep-on-failure" and not critical_events):
                self.emr_cluster.terminate_emr_cluster()
                self.emr_cluster = None
            elif action == "keep-on-failure" and critical_events:
                self.log.info("Critical errors found. Keeping EMR cluster %s", self.emr_cluster.cluster_id)
                self.test_config.keep_cluster(node_type="emr_cluster", val="keep")

        if getattr(self, "minicloud", None) is not None:
            # every cluster still standing above lives inside the minicloud container as a
            # QEMU guest, so removing the container would destroy exactly the nodes the
            # post behavior just decided to keep.
            if any(cluster is not None for cluster in (self.db_cluster, self.loaders, self.monitors)):
                self.minicloud.keep_alive = True
                self.log.info("minicloud keep_alive set (post behavior kept some nodes)")
            if not self.minicloud.keep_alive:
                self.minicloud.stop()
                self.minicloud = None
            else:
                self.log.info("minicloud keep_alive is set, leaving it running")

        self.destroy_credentials()

    @silence(name="Save node schema", raise_error_event=False)
    def save_cqlsh_output_in_file(self, node, cmd: str, log_file: str):
        self.log.info("Save command '%s' output in the file %s/%s. Node %s", cmd, self.logdir, log_file, node.name)

        log_file_path = Path(self.logdir) / log_file
        self.log.debug("Schema file path: %s", log_file_path)
        if not (result := node.run_cqlsh(cmd).stdout):
            return

        with open(log_file_path, "w", encoding="utf-8") as res_file:
            res_file.write(result.strip())

    @silence(name="Save nodetool output", raise_error_event=False)
    def save_nodetool_output_in_file(self, node, sub_cmd: str, log_file: str):
        """
        Save nodetool command output to a file.

        :param node: Node to run the command on
        :param sub_cmd: nodetool subcommand (e.g., 'status', 'gossipinfo')
        :param log_file: filename to save output to
        """
        self.log.info("Save nodetool %s output to %s/%s from node %s", sub_cmd, self.logdir, log_file, node.name)

        log_file_path = Path(self.logdir) / log_file
        try:
            result = node.run_nodetool(sub_cmd=sub_cmd, ignore_status=True, publish_event=False, timeout=300)
            if result.ok:
                log_file_path.write_text(result.stdout.strip(), encoding="utf-8")
            else:
                self.log.warning("Failed to run nodetool %s on node %s: %s", sub_cmd, node.name, result.stderr)
        except (UnexpectedExit, Failure, OSError) as exc:
            self.log.warning("Exception while running nodetool %s on node %s: %s", sub_cmd, node.name, exc)

    @silence(name="Gather failure statistics")
    def gather_failure_statistics(self):
        """
        Gather extra statistics on test failure for debugging purposes.
        Collects nodetool status, gossipinfo, compactionstats, and optionally scylla-doctor output.
        """
        if self.db_cluster is None:
            return

        self.log.info("Gathering failure statistics from cluster nodes...")

        # collect nodetool status from first available node
        for node in self.db_cluster.nodes:
            if node._is_node_ready_run_scylla_commands():
                self.save_nodetool_output_in_file(node, "status", "nodetool_status_failure.log")
                break

        ready_nodes = [node for node in self.db_cluster.nodes if node._is_node_ready_run_scylla_commands()]
        if not ready_nodes:
            self.log.warning("No ready nodes found for collecting gossipinfo and compactionstats")
            return

        def collect_node_stats(node):
            try:
                self.save_nodetool_output_in_file(node, "gossipinfo", f"nodetool_gossipinfo_failure_{node.name}.log")
                self.save_nodetool_output_in_file(
                    node, "compactionstats", f"nodetool_compactionstats_failure_{node.name}.log"
                )
                return node.name, True, None
            except Exception as exc:  # noqa: BLE001
                return node.name, False, str(exc)

        with ThreadPoolExecutor(max_workers=len(ready_nodes)) as executor:
            for future in as_completed(executor.submit(collect_node_stats, node) for node in ready_nodes):
                node_name, success, error = future.result()
                if not success:
                    self.log.warning("Failed to collect stats from node %s: %s", node_name, error)

        if self.params.get("use_scylla_doctor_on_failure"):
            self.log.info("Running scylla-doctor on failure...")
            try:
                from utils.scylla_doctor import ScyllaDoctor, ScyllaDoctorException  # noqa: PLC0415

                def run_scylla_doctor_on_node(node):
                    try:
                        doctor = ScyllaDoctor(node=node, test_config=self.test_config, offline_install=True)
                        doctor.install_scylla_doctor()
                        doctor.run_scylla_doctor_and_collect_results()

                        download_with_sudo = not node.is_nonroot_install
                        if doctor.json_result_file:
                            local_json_path = os.path.join(self.logdir, f"scylla_doctor_{node.name}_vitals.json")
                            node.remoter.receive_files(
                                src=doctor.json_result_file, dst=local_json_path, sudo=download_with_sudo
                            )
                            self.log.debug("Downloaded scylla-doctor vitals from %s to %s", node.name, local_json_path)

                        if doctor.scylla_logs_file:
                            local_logs_path = os.path.join(self.logdir, f"scylla_doctor_{node.name}_logs.tar.gz")
                            node.remoter.receive_files(
                                src=doctor.scylla_logs_file, dst=local_logs_path, sudo=download_with_sudo
                            )
                            self.log.debug("Downloaded scylla-doctor logs from %s to %s", node.name, local_logs_path)

                        if doctor.is_full_edition:
                            self.log.info("Running scylla-doctor analysis phase (full edition) on %s...", node.name)
                            doctor.run_analysis_phase()
                            if doctor.analysis_report_file:
                                local_analysis_path = os.path.join(
                                    self.logdir, f"scylla_doctor_{node.name}_analysis.json"
                                )
                                node.remoter.receive_files(
                                    src=doctor.analysis_report_file, dst=local_analysis_path, sudo=download_with_sudo
                                )
                                self.log.debug(
                                    "Downloaded scylla-doctor analysis from %s to %s",
                                    node.name,
                                    local_analysis_path,
                                )

                        self.log.info("Scylla-doctor completed for node %s", node.name)
                    except (ScyllaDoctorException, UnexpectedExit, Failure, AssertionError) as exc:
                        # Swallow per-node scylla-doctor failures so one bad node does not prevent
                        # collection from the rest; the outer parallel loop keeps going.
                        self.log.warning("Failed to run scylla-doctor on node %s: %s", node.name, exc)

                # Run scylla-doctor on all nodes in parallel. It installs, runs and downloads results
                # per node and can take tens of minutes per node, so a serial pass over a large
                # cluster (e.g. 60 nodes) previously took 40+ minutes. Workers are capped to avoid
                # spawning an unbounded number of threads/SSH sessions on very large clusters.
                # Timed out nodes are reported and skipped so tearDown can continue collecting logs
                executor = ThreadPoolExecutor(max_workers=min(len(ready_nodes), 20))
                futures = {executor.submit(run_scylla_doctor_on_node, node): node for node in ready_nodes}
                try:
                    for future in as_completed(futures, timeout=SCYLLA_DOCTOR_TEARDOWN_TIMEOUT):
                        # run_scylla_doctor_on_node handles its own errors; guard against unexpected ones.
                        try:
                            future.result()
                        except Exception as exc:  # noqa: BLE001
                            self.log.warning(
                                "Unexpected error running scylla-doctor on node %s: %s", futures[future].name, exc
                            )
                except TimeoutError:
                    self.log.warning(
                        "scylla-doctor did not finish within %s seconds on nodes %s, giving up on them",
                        SCYLLA_DOCTOR_TEARDOWN_TIMEOUT,
                        [node.name for future, node in futures.items() if not future.done()],
                    )
                finally:
                    executor.shutdown(wait=False, cancel_futures=True)
            except Exception as exc:  # noqa: BLE001
                self.log.warning("Unexpected error when collecting scylla-doctor info: %s", exc)

        self.log.info("Failure statistics collection completed")

    def stop_perf_collector(self):
        """Stop scylla-server's perf-collector helper on the DB nodes.

        The helper (scylladb/scylladb#30076) runs a system-wide `perf record`, which keeps
        sampling and writing to disk for as long as it runs, and only finalizes a recording
        on its daily rotation or on exit. Teardown is where the perf data of a performance
        run gets finalized and collected, so stop the collector before any of it happens
        instead of leaving it recording over the teardown itself.

        A node that has no such service (older Scylla) or no systemd to ask about it
        (the containerized backends, and xcloud which exposes no ssh login info) is skipped.
        Failing to stop it is logged and not raised: the measurement is already over by
        teardown, and one unreachable node must not keep the collector running on the rest.
        """
        self._set_perf_collector_running(running=False)

    def start_perf_collector(self):
        """Start the perf-collector helper again on DB nodes that outlive the test.

        A kept or reused cluster would otherwise stay without samples until its nodes are
        rebooted, which is not what the next run on it, or whoever investigates it, expects.
        """
        self._set_perf_collector_running(running=True)

    def _db_nodes_outlive_test(self) -> bool:
        """Whether the DB nodes stay up after the test, by their post behavior.

        `db_cluster` is still set after `clean_resources()` whenever the teardown did not destroy it,
        which includes every run with `execute_post_behavior` off, the default: there the pipeline
        applies the post behavior after the logs are collected, and destroys the nodes on `destroy`.
        So the post behavior itself decides, as `clean_resources()` does when it applies it.
        """
        if not self.db_cluster:
            return False
        action = get_post_behavior_actions(self.params)["db_nodes"]["action"]
        if action == "keep":
            return True
        return action == "keep-on-failure" and bool(
            get_testrun_status(self.test_config.test_id(), self.logdir, only_critical=True)
        )

    def clean_object_storage(self):
        """Delete from the bucket the data of the keyspaces that the test kept on object storage.

        A failure only leaves the data in the bucket, so it is a warning and not a test failure.
        """
        try:
            if dropped := drop_object_storage_keyspaces(self.db_cluster):
                self.log.info("Dropped the keyspaces on object storage: %s", dropped)
        except Exception as exc:  # noqa: BLE001
            TestFrameworkEvent(
                source=self.__class__.__name__,
                source_method="clean_object_storage",
                message="Failed to drop the keyspaces on object storage, their data stays in the bucket",
                exception=exc,
                severity=Severity.WARNING,
            ).publish_or_dump()

    def _set_perf_collector_running(self, running: bool):
        if not self.db_cluster:
            return
        action, doing = ("start", "starting") if running else ("stop", "stopping")

        def on_node(node):
            if node.is_kubernetes() or node.is_docker() or not node.ssh_login_info or node.spot_reclaimed:
                self.log.debug("%s: no systemd access, skipping %s", node.name, PERF_COLLECTOR_SERVICE)
                return
            try:
                if not node.is_service_exists(service_name=PERF_COLLECTOR_SERVICE):
                    self.log.debug("%s: %s service is not installed", node.name, PERF_COLLECTOR_SERVICE)
                    return
                self.log.info("%s: %s %s service", node.name, doing, PERF_COLLECTOR_SERVICE)
                service_action = node.start_service if running else node.stop_service
                service_action(service_name=PERF_COLLECTOR_SERVICE, ignore_status=True)
            except Exception as exc:  # noqa: BLE001
                self.log.warning("%s: failed to %s %s: %s", node.name, action, PERF_COLLECTOR_SERVICE, exc)

        self.db_cluster.run_func_parallel(func=on_node)

    def save_schema(self):
        """Saves the node's schema including internal metadata."""
        if self.db_cluster is None:
            self.log.error("Didn't find the nodes in the cluster for saving the schema and schema with internals")
            return

        self.log.info("Save nodes user schema in the files under folder: %s", self.logdir)
        # Collect schema info from one node only. Not need to collect from every node
        found_live_node = False
        for node in self.db_cluster.nodes:
            if not node._is_node_ready_run_scylla_commands():
                continue
            found_live_node = True
            self.save_cqlsh_output_in_file(node=node, cmd="desc schema", log_file="schema.log")
            self.save_cqlsh_output_in_file(
                node=node, cmd="select JSON * from system_schema.tables", log_file="system_schema_tables.log"
            )
            self.save_cqlsh_output_in_file(
                node=node, cmd="select JSON * from system.truncated", log_file="system_truncated.log"
            )
            self.save_cqlsh_output_in_file(
                node=node, cmd="select JSON * from system.tablets", log_file="system_tablets.log"
            )
            # Upload system.compaction_history directly to S3 to avoid loading large data into memory.
            # The upload opens an SSH session of its own: the containerized backends run no sshd, and
            # the xcloud nodes are reached through a tunnel which exposes no ssh login info.
            if not node.is_docker() and node.ssh_login_info:
                s3_link, s3_filename = upload_system_table_to_s3(
                    node=node, table_name="system.compaction_history", test_id=self.test_config.test_id()
                )
                if s3_link:
                    self.argus_collect_logs({s3_filename: s3_link})
            self.save_cqlsh_output_in_file(
                node=node, cmd="desc schema with internals", log_file="schema_with_internals.log"
            )
            break

        if not found_live_node:
            self.log.error("Didn't find any live node for saving the schema.")

    def tearDown(self):
        self.teardown_started = True
        if not hasattr(self, "params"):
            self.log.info("setUp failed before SCT configuration was initialized - running reduced teardown")
            with silence(parent=self, name="Enabling teardown filters"):
                enable_teardown_filters()
            with silence(parent=self, name="Sending test end event"):
                InfoEvent(message="TEST_END").publish()
            self.stop_timeout_thread()
            with silence(parent=self, name="Stopping event analyzer"):
                self.stop_event_analyzer()
            return
        # Stop nemesis first — if still running, it keeps disrupting nodes and
        # diagnostic commands (gather_failure_statistics, validators) hang indefinitely.
        if self.db_cluster:
            self.stop_nemesis(self.db_cluster)
            # Right after the nemeses: the AWS loop takes nodes from the nemesis allocator to check them over SSH
            self.stop_kms_key_rotation_threads(self.db_cluster)
        # After stop_nemesis() on purpose: a nemesis rebooting a node brings the collector
        # back up with it (scylla_setup enables it at boot), so stopping it any earlier can be undone.
        with silence(parent=self, name="Stopping perf-collector"):
            self.stop_perf_collector()
        with silence(parent=self, name="Enabling teardown filters"):
            enable_teardown_filters()
        with silence(parent=self, name="Sending test end event"):
            InfoEvent(message="TEST_END").publish()
        self.save_schema()

        test_status = self.get_test_status()
        if test_status == "FAILED":
            self.gather_failure_statistics()

        self.log.info("Post test validators are starting...")
        for validator_class in teardown_validators_list:
            validator_class(self.params, self).validate()
        self.log.info("TearDown is starting...")
        self.stop_timeout_thread()
        self.stop_event_analyzer()
        self.stop_resources()

        with silence(parent=self, name="closing decoding queue as needed"):
            if self.test_config.BACKTRACE_DECODING and hasattr(self.test_config.DECODING_QUEUE, "close"):
                self.test_config.DECODING_QUEUE.close()

        # NOTE: running on K8S we need to gather logs otherwise a lot of
        # debugging info is lost
        if self.k8s_clusters:
            for k8s_cluster in self.k8s_clusters:
                k8s_cluster.gather_k8s_logs_by_operator()
                k8s_cluster.gather_k8s_logs()

        if self.kafka_cluster:
            with silence(parent=self, name="stopping kafka"):
                self.kafka_cluster.stop()
        if self.monitors is not None:
            self.monitors.update_default_time_range(self.start_time, time.time())
        if self.params.get("collect_logs"):
            self.collect_logs()
        self.collect_ssl_conf()
        # NOTE: collect artifacts before clean_resources() destroys db_cluster/monitors/loaders
        self.collect_relocatable_package()
        self.collect_grafana_screenshots()
        with silence(parent=self, name="Collecting test artifacts"):
            self.collect_test_artifacts()
        time.sleep(1)  # Sleep is needed to let events from artifact collection being processed
        # A keyspace in a bucket needs `object_storage_endpoints`, and kept DB nodes need their data
        if object_storage_endpoints(self.params) and self.db_cluster and not self._db_nodes_outlive_test():
            self.clean_object_storage()
        self.clean_resources()
        with silence(parent=self, name="Starting perf-collector on the kept cluster"):
            if self._db_nodes_outlive_test():
                self.start_perf_collector()
        time.sleep(1)  # Sleep is needed to let final event being saved into files
        self.argus_collect_gemini_results()
        self.destroy_localhost()
        if not self.test_config.KEEP_ALIVE_DB_NODES:
            with silence(parent=self, name="Cleaning up SSL config directory"):
                cleanup_ssl_config()

        self.log.info(f"Test ID: {self.test_config.test_id()}")

    @pytest.fixture(scope="session", autouse=True)
    def configure_logging_fixture(self):
        configure_logging(exception_handler=handle_exception, variables={"log_dir": TestConfig().logdir()})

    @pytest.fixture(autouse=True, name="setup_logging")
    def fixture_setup_logging(self, configure_logging_fixture):
        self._init_logging()

    @pytest.fixture(autouse=True, name="event_system")
    def fixture_event_system(self, setup_logging):
        # NOTE: in multi-tenant configuration to prevent event device double initiate
        # it's getting it from `self._registry` and not from `self.events_processes_registry`
        start_events_device(
            log_dir=self.logdir, _registry=getattr(self, "_registry", None) or self.events_processes_registry
        )
        yield
        self.stop_event_device()

    @pytest.fixture(autouse=True, name="threads_checks", scope="session")
    def fixture_threads_checks(self):
        yield

        self._check_alive_routines_and_report_them()
        self._check_if_db_log_time_consistency_looks_good()
        TEST_LOG.debug("Threads and processes at the end of the test:")
        for t in threading.enumerate():
            TEST_LOG.debug(f"Active thread: {t.name} (id={t.ident}, daemon={t.daemon}, repr={t!r})")

    @silence()
    def _check_if_db_log_time_consistency_looks_good(self):
        result = DbLogTimeConsistencyAnalyzer.analyze_dir(TestConfig().logdir())
        looks_good = True
        for value in result["TOTAL"].values():
            if value > 0:
                looks_good = False
                break
        if looks_good:
            TEST_LOG.info("DB logs time consistency is perfect")
        else:
            TEST_LOG.error(
                "DB logs time consistency is NOT perfect, details:\n%s", yaml.safe_dump(result, sort_keys=False)
            )

    def _check_alive_routines_and_report_them(self):
        threads_alive = self.show_alive_threads()
        processes_alive = self.show_alive_processes()
        if processes_alive or threads_alive:
            TEST_LOG.error("Please check %s log to see them", self.left_processes_log)

    def _get_test_result_event(self) -> TestResultEvent:
        return TestResultEvent(
            test_status=self.get_test_status(),
            events=get_events_grouped_by_category(limit=1, _registry=self.events_processes_registry),
        )

    @staticmethod
    def _remove_errors_from_unittest_results(result):
        to_remove = []
        for error in result.errors:
            if error[1] is not None:
                to_remove.append(error)
        for error in to_remove:
            result.errors.remove(error)

    @pytest.fixture(autouse=True, name="teardown_fail_by_events")
    def fixture_teardown_fail_by_events(self, request, event_system):
        yield

        self.finalize_teardown()

    def finalize_teardown(self):
        final_event = self._get_test_result_event()
        if final_event.test_status == "SUCCESS":
            self.log.info(str(final_event))
            return
        else:
            # log it only in log, pytest would print it anyway on stdout, as a fixture finalizer that failed
            self.log.debug(str(final_event))
            raise TestFailedByEvents(f"\n{final_event}")

    @pytest.fixture(autouse=True, name="validate")
    def fixture_validate(self):
        # This is needed only for unit tests to help
        # order the fixture execution, so we can validate the events
        # generated by `report_failures_as_event`
        pass

    @pytest.fixture(autouse=True)
    def report_failures_as_event(self, request: pytest.FixtureRequest, event_system, validate, argus_finalize):
        yield
        if subtests_results := SUBTESTS_FAILURES.pop(request.node.nodeid, None):
            for report in subtests_results:
                TestFrameworkEvent(
                    source=self.__class__.__name__,
                    source_method=report.nodeid + " - " + report.context.msg,
                    exception=f"Subtests failed:\n{report.longreprtext}",
                    severity=Severity.ERROR,
                ).publish_or_dump(default_logger=self.log)

        if rep_call := getattr(request.node, "rep_call", None):
            if rep_call.failed:
                TestFrameworkEvent(
                    source=self.__class__.__name__,
                    source_method=request.node.name,
                    exception=request.node.rep_call.longreprtext,
                    severity=Severity.ERROR,
                ).publish_or_dump(default_logger=self.log)

    @pytest.fixture(autouse=True, name="argus_finalize")
    def fixture_argus_finalize(self):
        """Fixture to handle Argus cleanup operations after test completion."""
        yield
        self.argus_finalize_test_run()
        if hasattr(self, "argus_heartbeat_stop_signal"):
            self.argus_heartbeat_stop_signal.set()

    @silence()
    def destroy_localhost(self):
        if self.localhost:
            self.localhost.destroy()

    @silence()
    def stop_event_analyzer(self):
        stop_events_analyzer(_registry=self.events_processes_registry)

    @silence()
    def stop_timeout_thread(self):
        if getattr(self, "timeout_thread", None):
            self.timeout_thread.cancel()

    @silence()
    def collect_sct_logs(self):
        s3_link = []
        for log_collector in [BaseSCTLogCollector, PythonSCTLogCollector]:
            s3_link.extend(
                log_collector(
                    [], self.test_config.test_id(), os.path.join(self.logdir, "collected_logs"), params=self.params
                ).collect_logs(self.logdir)
            )
        if s3_link:
            self.log.info(s3_link)
            self.argus_collect_logs({"sct_job_log": s3_link})

    @silence()
    def stop_event_device(self):
        stop_events_device(_registry=self.events_processes_registry)

    @silence()
    def update_test_with_errors(self):
        coredumps = []
        if self.db_cluster:
            coredumps = self.db_cluster.coredumps
        test_events = get_events_grouped_by_category(_registry=self.events_processes_registry)
        self.update_test_details(errors=test_events["ERROR"] + test_events["CRITICAL"], coredumps=coredumps)

    def populate_data_parallel(self, size_in_gb: int, replication_factor: int = 3, blocking=True, read=False):
        base_cmd = "cassandra-stress write cl=QUORUM "
        if read:
            base_cmd = "cassandra-stress read cl=ONE "
        stress_fixed_params = (
            f" -schema 'replication(strategy=NetworkTopologyStrategy,replication_factor={replication_factor}) "
            "compaction(strategy=LeveledCompactionStrategy)' "
            "-mode cql3 native -rate threads=200 -col 'size=FIXED(1024) n=FIXED(1)' "
        )
        stress_keys = "n="
        population = " -pop seq="

        total_keys = size_in_gb * 1024 * 1024
        n_loaders = sum(self.params.get("n_loaders"))
        keys_per_node = total_keys // n_loaders

        write_queue = []
        start = 1
        for i in range(1, n_loaders + 1):
            stress_cmd = (
                base_cmd
                + stress_keys
                + str(keys_per_node)
                + population
                + str(start)
                + ".."
                + str(keys_per_node * i)
                + stress_fixed_params
            )
            start = keys_per_node * i + 1

            write_queue.append(self.run_stress_thread(stress_cmd=stress_cmd, round_robin=True))
            time.sleep(3)

        if blocking:
            for stress in write_queue:
                self.verify_stress_thread(stress)

        return write_queue

    def alter_table_encryption(self, table, scylla_encryption_options=None, upgradesstables=True):
        """Update table encryption"""
        if not scylla_encryption_options:
            self.log.debug(
                "scylla_encryption_options is not set, skipping to enable encryption at-rest for all test tables"
            )
        else:
            with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0]) as session:
                query = f"ALTER TABLE {table} WITH scylla_encryption_options = {scylla_encryption_options};"
                self.log.debug("enable encryption at-rest for table {table}, query:\n\t{query}".format(**locals()))
                session.execute(query)
            if upgradesstables:
                self.log.debug("upgrade sstables after encryption update")
                for node in self.db_cluster.nodes:
                    node.remoter.run("nodetool upgradesstables", verbose=True, ignore_status=True)

    def disable_table_encryption(self, table, upgradesstables=True):
        self.alter_table_encryption(
            table, scylla_encryption_options="{'key_provider': 'none'}", upgradesstables=upgradesstables
        )

    def alter_test_tables_encryption(self, upgradesstables=True, stress_command=""):
        """
        Configure encryption at-rest for all test tables if needed,
        sleep a while to wait the workload starts and test tables are created
        """
        append_scylla_yaml = self.params.get("append_scylla_yaml") or {}

        if (
            (scylla_encryption_options := self.params.get("scylla_encryption_options"))
            and "write" in stress_command
            and "user_info_encryption" not in append_scylla_yaml
        ):
            time.sleep(60)  # waiting enough time for stress to start and have the schema created
            for table in self.db_cluster.get_non_system_ks_cf_list(self.db_cluster.nodes[0], filter_out_mv=True):
                self.alter_table_encryption(
                    table, scylla_encryption_options=scylla_encryption_options, upgradesstables=upgradesstables
                )
            self.db_cluster.wait_for_schema_agreement()

    def get_num_of_hint_files(self, node):
        result = node.remoter.run(f"sudo find {self.scylla_hints_dir} -name *.log -type f| wc -l", verbose=True)
        total_hint_files = int(result.stdout.strip())
        self.log.debug("Number of hint files on '%s': %s.", node.name, total_hint_files)
        return total_hint_files

    def get_num_shards(self, node):
        result = node.remoter.run(f"sudo ls -1 {self.scylla_hints_dir}| wc -l", verbose=True)
        return int(result.stdout.strip())

    @retrying(n=3, sleep_time=15, allowed_exceptions=(AssertionError,))
    def hints_sending_in_progress(self):
        query = "sum(rate(scylla_hints_manager_sent_total{}[1m]))"
        now = time.time()
        # One point at now, so the [1m] rate window is the whole lookback.
        results = self.prometheus_db.query(query=query, start=now, end=now)
        self.log.debug("scylla_hints_manager_sent_total: %s", results)
        assert results, "No results from Prometheus"
        # if all are zeros the result will be False, otherwise we are still sending
        return any((float(v[1]) for v in results[0]["values"]))

    @retrying(n=30, sleep_time=60, allowed_exceptions=(AssertionError, UnexpectedExit, Failure))
    def wait_for_hints_to_be_sent(self, node, num_dest_nodes):
        num_shards = self.get_num_shards(node)
        hints_after_send_completed = num_shards * num_dest_nodes
        # after hints were sent to all nodes, the number of files should be 1 per shard per destination
        assert self.get_num_of_hint_files(node) <= hints_after_send_completed, (
            "Waiting until the number of hint files will be %s." % hints_after_send_completed
        )
        assert self.hints_sending_in_progress() is False, "Waiting until Prometheus hints counter will not change"

    def verify_no_drops_and_errors(self, starting_from):
        q_dropped = "sum(rate(scylla_hints_manager_dropped{}[1m]))"
        q_errors = "sum(rate(scylla_hints_manager_errors{}[1m]))"
        queries_to_check = [q_dropped, q_errors]
        for query in queries_to_check:
            results = self.prometheus_db.query(query=query, start=starting_from, end=time.time())
            err_msg = "There were hint manager %s detected during the test!" % (
                "drops" if "dropped" in query else "errors"
            )
            assert any((float(v[1]) for v in results[0]["values"])) is False, err_msg

    def get_data_set_size(self, cs_cmd):
        """:returns value of n in stress comand, that is approximation and currently doesn't take in consideration
        column size definitions if they present in the command
        """
        try:
            return int(re.search(r"n=(\d+) ", cs_cmd).group(1))
        except Exception:  # noqa: BLE001
            self.fail("Unable to get data set size from cassandra-stress command: %s" % cs_cmd)
            return None

    def get_c_s_column_definition(self, cs_cmd):
        """:returns value of -col in stress comand, that is approximation and currently doesn't take in consideration
        column definitions if they present in the command
        """
        try:
            # Example:  -col 'size=FIXED(200) n=FIXED(5)'
            if search_res := re.search(r".* -col ('.*') .*", cs_cmd):
                return search_res.group(1)
            return None
        except Exception:  # noqa: BLE001
            self.fail("Unable to get column definition from cassandra-stress command: %s" % cs_cmd)
            return None

    @retrying(n=60, sleep_time=60, allowed_exceptions=(AssertionError,))
    def wait_data_dir_reaching(self, size, node):
        query = (
            f'(sum(node_filesystem_size_bytes{{mountpoint="{self.scylla_dir}", '
            f'instance=~"{node.private_ip_address}"}})-sum(node_filesystem_avail_bytes{{mountpoint="{self.scylla_dir}", '
            f'instance=~"{node.private_ip_address}"}}))'
        )
        res = self.prometheus_db.query(query=query, start=time.time(), end=time.time())
        assert res, "No results from Prometheus"
        used = int(res[0]["values"][0][1]) / (2**10)
        assert used >= size, f"Waiting for Scylla data dir to reach '{size}', current size is: '{used}'"

    @property
    def is_compaction_running(self):
        compaction_query = "sum(scylla_compaction_manager_compactions{})"
        now = time.time()
        results = self.prometheus_db.query(query=compaction_query, start=now - 60, end=now)
        self.log.debug("scylla_compaction_manager_compactions: {results}".format(**locals()))
        assert results or results == [], "No results from Prometheus"
        # if any result values is not zero - there are running compactions.
        return any((float(v[1]) for v in results[0]["values"]))

    def wait_compactions_are_running(self, n=20, sleep_time=60):
        # Wait until there are running compactions
        @retrying(n=n, sleep_time=sleep_time, allowed_exceptions=(AssertionError,))
        def _is_compaction_running():
            assert self.is_compaction_running, "Waiting for compaction to start"

        _is_compaction_running()

    @measure_time
    def wait_no_compactions_running(self, n=80, sleep_time=60):
        # Wait until there are no running compactions
        @retrying(n=n, sleep_time=sleep_time, allowed_exceptions=(AssertionError,))
        def _is_no_compaction_running():
            assert not self.is_compaction_running, "Waiting until all compactions settle down"

        _is_no_compaction_running()

    @measure_time
    def wait_for_no_tablets_splits(self, n=3, sleep_time=180):
        # Wait until there are no tablets splits happened
        @retrying(n=n, sleep_time=sleep_time, allowed_exceptions=(AssertionError,))
        def _is_no_tablets_splits():
            query = "select resize_type from system.tablets"
            with self.db_cluster.cql_connection_patient(self.db_cluster.nodes[0], connect_timeout=600) as session:
                query_result = session.execute(query)

            # resize_type is NULL for tablets that were never involved in a resize (equivalent to
            # the string "none" - no resize in progress), so normalize before comparing.
            results_set = {result_row.resize_type or "none" for result_row in query_result}
            self.log.debug("resize_type all results: %s", results_set)
            assert results_set == {"none"} or not results_set, (
                "Tablet splits or merges still in progress: %s" % results_set
            )

        if not is_tablets_feature_enabled(self.db_cluster.nodes[0]):
            self.log.debug("Tablets are not enabled, skipping wait for no tablets splits")
            return

        _is_no_tablets_splits()

    def metric_has_data(
        self,
        metric_query,
        n=80,
        sleep_time=60,
    ):
        """
        Wait for any prometheus metric to have data in it

        example: wait 5 mins for cassandra stress to start writing:

            self.metric_has_data(metric_query='sct_cassandra_stress_write_gauge{type="ops"}', n=5)

        :param metric_query:
        :param n: number of loop to try
        :param sleep_time: sleep time between each loop
        :return: None
        """

        @retrying(n=n, sleep_time=sleep_time, allowed_exceptions=(AssertionError,))
        def is_metric_has_data():
            now = time.time()
            results = self.prometheus_db.query(query=metric_query, start=now - 60, end=now)
            self.log.debug("metric_has_data: %s", results)
            assert results, f"No results from Prometheus for metric: {metric_query}"
            if results:
                assert any((float(v[1]) for v in results[0]["values"])) > 0, f"{metric_query} didn't has data in it"

        is_metric_has_data()

    def run_fstrim_on_all_db_nodes(self):
        """
        This function will run fstrim command all db nodes in the cluster to clear any bad state of the disks.
        :return:
        """
        self.db_cluster.fstrim_scylla_disks_on_nodes()

    def _get_vector_store_nodes(self):
        if not self.db_cluster or not self.db_cluster.vector_store_cluster:
            return None
        return self.db_cluster.vector_store_cluster.nodes

    @silence()
    def collect_logs(self) -> None:
        if not self.params.get("collect_logs"):
            self.log.warning("Collect logs is disabled")
            return

        self.log.info("Start collect logs...")
        logs_dict = {
            "db_cluster_log": "",
            "loader_log": "",
            "monitoring_log": "",
            "prometheus_data": "",
            "monitoring_stack": "",
            "siren_manager": "",
            "vector_store_log": "",
        }
        storage_dir = os.path.join(self.logdir, "collected_logs")
        os.makedirs(storage_dir, exist_ok=True)
        self.log.info("Storage dir is %s", storage_dir)

        clusters = (
            {
                "name": "db_cluster",
                "nodes": self.db_cluster and self.db_cluster.nodes,
                "collector": CassandraLogCollector
                if isinstance(self.db_cluster, BaseCassandraCluster)
                else ScyllaLogCollector,
                "logname": "db_cluster_log",
            },
            {
                "name": "cs_db_cluster",
                "nodes": self.cs_db_cluster and self.cs_db_cluster.nodes,
                "collector": CassandraLogCollector
                if isinstance(self.cs_db_cluster, BaseCassandraCluster)
                else ScyllaLogCollector,
                "logname": "cs_db_cluster_log",
            },
            {
                "name": "loaders",
                "nodes": self.loaders and self.loaders.nodes,
                "collector": LoaderLogCollector,
                "logname": "loader_log",
            },
            {
                "name": "monitors",
                "nodes": self.monitors and self.monitors.nodes,
                "collector": MonitorLogCollector,
                "logname": "monitoring_log",
            },
            {
                "name": "siren_manager",
                "nodes": self.db_cluster
                and (
                    [self.db_cluster.scylla_manager_node]
                    if self.params.get("cluster_backend") == "xcloud"
                    else getattr(self.db_cluster, "manager_instance", None)
                ),
                "collector": SirenManagerLogCollector,
                "logname": "monitoring_log",
            },
            {
                "name": "vector_store",
                "nodes": self._get_vector_store_nodes(),
                "collector": VectorStoreLogCollector,
                "logname": "vector_store_log",
            },
            {
                "name": "k8s_cluster_api",
                "nodes": [],
                "collector": KubernetesAPIServerLogCollector,
                "logname": "k8s_log",
            },
            {
                "name": "k8s_cluster",
                "nodes": [],
                "collector": KubernetesLogCollector,
                "logname": "k8s_log",
            },
            {
                "name": "k8s_cluster_must_gather",
                "nodes": [],
                "collector": KubernetesMustGatherLogCollector,
                "logname": "k8s_log",
            },
        )

        for cluster in clusters:
            if not cluster["nodes"]:
                continue
            with silence(parent=self, name=f"Collect and publish {cluster['name']} logs"):
                collector = cluster["collector"](cluster["nodes"], self.test_config.test_id(), storage_dir, self.params)
                if s3_link := collector.collect_logs(self.logdir):
                    self.log.info(s3_link)
                    logs_dict[cluster["logname"]] = s3_link
                else:
                    self.log.warning("There are no logs for %s uploaded", cluster["name"])
        self.argus_collect_logs(logs_dict)

        self.log.info(
            "Logs collected. Run command `hydra investigate show-logs %s' to get links", self.test_config.test_id()
        )

    def stop_all_nodes_except_for(self, node):
        self.log.debug(f"Stopping all nodes except for: {node.name}")

        for c_node in [n for n in self.db_cluster.nodes if n != node]:
            self.log.debug(f"Stopping node: {c_node.name}")
            c_node.stop_scylla_server()

    def start_all_nodes(self):
        self.log.debug("Starting all nodes")
        # restarting all nodes twice in order to pervent no-seed node issues
        for c_node in self.db_cluster.nodes * 2:
            self.log.debug(f"Starting node: {c_node.name} ({c_node.public_ip_address})")
            c_node.start_scylla_server(verify_up=False)
            time.sleep(10)
        self.log.debug("Wait DB is up after all nodes were started")
        for c_node in self.db_cluster.nodes:
            c_node.wait_db_up()

    def start_all_nodes_except_for(self, node):
        self.log.debug(f"Starting all nodes except for: {node.name}")
        node_list = [n for n in self.db_cluster.nodes if n != node]

        # Start down seed nodes first, if exists
        for c_node in [n for n in node_list if n.is_seed]:
            self.log.debug(f"Starting seed node: {c_node.name}")
            c_node.start_scylla_server()

        for c_node in [n for n in node_list if not n.is_seed]:
            self.log.debug(f"Starting non-seed node: {c_node.name}")
            c_node.start_scylla_server()

        node.wait_db_up()

    def get_used_capacity(self, node) -> float:
        # node_filesystem_size_bytes{
        #     mountpoint="/var/lib/scylla", instance=~".*?10.0.79.46.*?"}-node_filesystem_avail_bytes{
        #         mountpoint="/var/lib/scylla", instance=~".*?10.0.79.46.*?"}
        fs_size_metric = "node_filesystem_size_bytes"
        fs_size_metric_old = "node_filesystem_size"
        avail_size_metric = "node_filesystem_avail_bytes"
        avail_size_metric_old = "node_filesystem_avail"

        instance_filter = f'instance=~".*?{node.private_ip_address}.*?"'

        capacity_query_postfix = f'{{mountpoint="{self.scylla_dir}", {instance_filter}}}'
        filesystem_capacity_query = f"{fs_size_metric}{capacity_query_postfix}"

        used_capacity_query = f"{filesystem_capacity_query}-{avail_size_metric}{capacity_query_postfix}"

        self.log.debug("filesystem_capacity_query: %s", filesystem_capacity_query)

        fs_size_res = self.prometheus_db.query(
            query=filesystem_capacity_query, start=int(time.time()) - 5, end=int(time.time())
        )
        assert fs_size_res, "No results from Prometheus"
        if not fs_size_res[0]:  # if no returned values - try the old metric names.
            filesystem_capacity_query = f"{fs_size_metric_old}{capacity_query_postfix}"
            used_capacity_query = f"{filesystem_capacity_query}-{avail_size_metric_old}{capacity_query_postfix}"
            self.log.debug("filesystem_capacity_query: %s", filesystem_capacity_query)
            fs_size_res = self.prometheus_db.query(
                query=filesystem_capacity_query, start=int(time.time()) - 5, end=int(time.time())
            )

        assert fs_size_res[0], "Could not resolve capacity query result."
        kb_size = 2**10
        mb_size = kb_size * 1024
        self.log.debug(f"fs_size_res: {fs_size_res}")
        self.log.debug(f"used_capacity_query: {used_capacity_query}")

        used_cap_res = self.prometheus_db.query(
            query=used_capacity_query, start=int(time.time()) - 5, end=int(time.time())
        )
        self.log.debug(f"used_cap_res: {used_cap_res}")

        assert used_cap_res, "No results from Prometheus"
        used_size_mb = float(used_cap_res[0]["values"][0][1]) / float(mb_size)
        used_size_gb = float(used_size_mb / 1024)
        self.log.debug(
            f"The used filesystem capacity on node {node.public_ip_address} is: {used_size_mb} MB/ {used_size_gb} GB"
        )
        return used_size_mb

    def print_nodes_used_capacity(self):
        for node in self.db_cluster.nodes:
            used_capacity = self.get_used_capacity(node=node)
            self.log.debug(f"Node {node.name} ({node.private_ip_address}) used capacity is: {used_capacity}")

    @silence()
    def collect_relocatable_package(self):
        """Submits the relocatable package (unified installer) url to Argus, if resolvable.

        What is relocatable package:
        https://docs.scylladb.com/stable/getting-started/install-scylla/unified-installer.html
        """
        alive_node = self._get_live_node()
        scylla_version = alive_node.scylla_version_detailed if alive_node else None
        if not scylla_version:
            return
        if relocatable_pkg := get_relocatable_pkg_url(scylla_version):
            self.test_config.argus_client().submit_packages(
                [Package(name="relocatable_pkg", date="", version=relocatable_pkg, revision_id="", build_id="")]
            )

    @silence()
    def collect_grafana_screenshots(self):
        grafana_screenshots = (
            self.monitors.get_grafana_screenshots_from_all_monitors(self.start_time) if self.monitors else {}
        )
        self.argus_collect_screenshots(grafana_screenshots)

    def argus_collect_screenshots(self, grafana_screenshots: list) -> None:
        if grafana_screenshots:
            self.test_config.argus_client().submit_screenshots(grafana_screenshots)

    def collect_test_artifacts(self):
        """Hook for subclasses to collect test-type-specific artifacts during teardown."""

    def get_test_results(self, source, severity=None):
        output = []
        for result in getattr(self, "_results", []):
            if result.get("source", None) != source:
                continue
            if severity is not None and severity != result["severity"]:
                continue
            output.append(result["message"])
        return output

    def _get_live_node(self) -> Optional[BaseNode]:
        if not self.db_cluster or not self.db_cluster.nodes:
            self.log.error("Cluster object was not initialized")
            return None
        parallel_obj = ParallelObject(objects=self.db_cluster.nodes)
        parallel_obj_results = parallel_obj.run(self._check_ssh_node_connectivity, ignore_exceptions=True)

        for result in parallel_obj_results:
            if not result.exc:
                return result.result
        return None

    @staticmethod
    def _check_ssh_node_connectivity(node: BaseNode) -> Optional[BaseNode]:
        node.wait_ssh_up(verbose=False, timeout=50)

        return node

    @property
    def is_rack_aware_policy(self) -> bool:
        all_events = get_events_grouped_by_category()
        for event_str in all_events["NORMAL"]:
            if "type=RackAwarePolicy" in event_str:
                return True

        # TODO: temporary workaround to test rack-aware policy with stress tool, different from cassandra-stress.
        #  It is because tools like scylla-bench does not print info about RackAwarePolicy using, like cassandra-stress prints.
        #  https://github.com/scylladb/scylla-bench/issues/198
        if self.params.get("rack_aware_loader"):
            return True

        return False

    @property
    def is_rack_aware_validation_enabled(self) -> bool:
        if not self.is_rack_aware_policy:
            return False

        count_loaders = len(self.loaders.nodes) if self.loaders else 0
        return count_loaders == 1 and self.db_cluster.racks_count > 1

    def get_hdrhistogram(
        self, hdr_tags: list[str], stress_operation: str, start_time: float, end_time: float
    ) -> dict[str, Any]:
        if not self.params["use_hdrhistogram"]:
            return {}
        self.log.info(
            "Build HDR histogram (tags: %s) with start time: %s, end time: %s; for operation: %s",
            hdr_tags,
            start_time,
            end_time,
            stress_operation,
        )
        histogram_data = make_hdrhistogram_summary(
            hdr_tags=hdr_tags,
            stress_operation=stress_operation,
            start_time=start_time,
            end_time=end_time,
            base_path=self.loaders.logdir,
        )
        self.log.info("HDR histogram summary result: %s", histogram_data)
        return histogram_data[0] if histogram_data else {}

    def get_hdrhistogram_by_interval(
        self, hdr_tags: list[str], stress_operation: str, start_time: float, end_time: float, time_interval: int = 600
    ) -> list[dict[str, Any]]:
        if not self.params["use_hdrhistogram"]:
            return []
        self.log.info(
            "Build HDR histogram (tags: %s) with start time: %s, end time: %s, time interval: %s for operation: %s",
            hdr_tags,
            start_time,
            end_time,
            time_interval,
            stress_operation,
        )
        histogram_data = make_hdrhistogram_summary_by_interval(
            hdr_tags=hdr_tags,
            stress_operation=stress_operation,
            path=self.loaders.logdir,
            start_time=start_time,
            end_time=end_time,
            interval=time_interval,
        )
        self.log.info("HDR histogram summary result: %s", histogram_data)
        return histogram_data

    @property
    def all_db_nodes(self) -> list[BaseNode]:
        """Returns a list of all DB nodes from the DB cluster."""
        return list(self.db_cluster.nodes) if self.db_cluster else []

    def download_artifacts_from_s3(self):
        """Downloads artifacts from an S3 to specified local directories.

        This method retrieves S3 download configurations from SCT `download_from_s3` parameter and performs
        the downloads for each configured source and destination mapping.
        """
        if download_config := self.params.get("download_from_s3"):
            self.log.info("Starting download of artifacts from S3 with config: %s", download_config)
            for dst_src_mapping in download_config:
                dst_dir = list(dst_src_mapping.keys())[0]
                for src_dir_s3_url in dst_src_mapping[dst_dir]:
                    download_dir_from_cloud(url=src_dir_s3_url, dst_dir=dst_dir, skip_if_dst_dir_exists=False)
