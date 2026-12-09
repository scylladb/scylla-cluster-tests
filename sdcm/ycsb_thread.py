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

import glob
import logging
import os
import re
import tempfile
import time
import uuid
from functools import cached_property
from textwrap import dedent

from sdcm.prometheus import nemesis_metrics_obj
from sdcm.remote import FailuresWatcher
from sdcm.reporting.tooling_reporter import YcsbVersionReporter
from sdcm.sct_events import Severity
from sdcm.sct_events.base import EventPeriod
from sdcm.sct_events.loaders import YcsbStressEvent
from sdcm.stress.base import DockerBasedStressThread
from sdcm.utils import alternator
from sdcm.utils.common import FileFollowerThread, generate_random_string
from sdcm.utils.docker_remote import RemoteDocker
from sdcm.utils.remote_logger import HDRHistogramFileLogger

LOGGER = logging.getLogger(__name__)


class YcsbStatsPublisher(FileFollowerThread):
    METRICS = {}
    collectible_ops = ["read", "insert", "update", "read-failed", "update-failed", "verify"]

    def __init__(self, loader_node, loader_idx, ycsb_log_filename):
        super().__init__()
        self.loader_node = loader_node
        self.loader_idx = loader_idx
        self.ycsb_log_filename = ycsb_log_filename
        self.uuid = generate_random_string(10)
        for operation in self.collectible_ops:
            gauge_name = self.gauge_name(operation)
            if gauge_name not in self.METRICS:
                metrics = nemesis_metrics_obj()
                self.METRICS[gauge_name] = metrics.create_gauge(
                    gauge_name, "Gauge for ycsb metrics", ["instance", "loader_idx", "uuid", "type"]
                )

    @staticmethod
    def gauge_name(operation):
        return "sct_ycsb_%s_gauge" % operation.replace("-", "_")

    def set_metric(self, operation, name, value):
        metric = self.METRICS[self.gauge_name(operation)]
        metric.labels(self.loader_node.ip_address, self.loader_idx, self.uuid, name).set(value)

    def handle_verify_metric(self, line):
        verify_status_regex = re.compile(r"Return\((?P<status>.*?)\)=(?P<value>\d*)")
        verify_regex = re.compile(r"\[VERIFY:(.*?)\]")
        found = verify_regex.findall(line)
        if not found:
            return
        verify_content = found[0]

        for status_match in verify_status_regex.finditer(verify_content):
            stat = status_match.groupdict()
            self.set_metric("verify", stat["status"], float(stat["value"]))

    def run(self):
        # 729.39 current ops/sec;
        # [READ: Count=510, Max=195327, Min=2011, Avg=4598.69, 90=5743, 99=12583, 99.9=194815, 99.99=195327]
        # [CLEANUP: Count=5, Max=3, Min=0, Avg=0.6, 90=3, 99=3, 99.9=3, 99.99=3]
        # [UPDATE: Count=490, Max=190975, Min=2004, Avg=3866.96, 90=4395, 99=6755, 99.9=190975, 99.99=190975]

        regex_dict = {}
        for operation in self.collectible_ops:
            regex_dict[operation] = re.compile(
                rf"\[{operation.upper()}:\sCount=(?P<count>\d*?),"
                rf".*?Max=(?P<max>\d*?),.*?Min=(?P<min>\d*?),"
                rf".*?Avg=(?P<avg>.*?),.*?90=(?P<p90>\d*?),"
                rf".*?99=(?P<p99>\d*?),.*?99.9=(?P<p999>\d*?),"
                rf".*?99.99=(?P<p9999>\d*?)[\],\s]"
            )

        while not self.stopped():
            exists = os.path.isfile(self.ycsb_log_filename)
            if not exists:
                time.sleep(0.5)
                continue

            for _, line in enumerate(self.follow_file(self.ycsb_log_filename)):
                if self.stopped():
                    break
                try:
                    for operation, regex in regex_dict.items():
                        match = regex.search(line)
                        if match:
                            if operation == "verify":
                                self.handle_verify_metric(line)

                            for key, value in match.groupdict().items():
                                if not key == "count":
                                    try:
                                        value = float(value) / 1000.0  # noqa: PLW2901
                                    except ValueError:
                                        value = float(0)  # noqa: PLW2901
                                self.set_metric(operation, key, float(value))

                    # [VERIFY: Return(OK/UNEXPECTED_STATE/ERROR)=N] lines are final summary lines
                    # that do NOT match the stats regex (no Count/Max/Min/Avg fields), so
                    # handle_verify_metric would never be called for them from inside the
                    # stats regex loop above. Handle them separately here.
                    if "[VERIFY:" in line and "Return(" in line:
                        self.handle_verify_metric(line)

                except Exception:
                    LOGGER.exception("fail to send metric")


class YcsbStressThread(DockerBasedStressThread):
    DOCKER_IMAGE_PARAM_NAME = "stress_image.ycsb"
    WORK_TYPES = {
        "READ": "read",
        "SCAN": "read",
        "UPDATE": "write",
        "INSERT": "write",
        "DELETE": "write",
        "WRITE": "write",
    }

    def __init__(self, *args, cluster_tester, **kwargs):
        super().__init__(*args, **kwargs)
        self._uuid_val = uuid.uuid4()
        self.directory_for_hdr_files = os.path.join(self.loader_set.logdir, f"hdrh-{self._uuid_val}")
        LOGGER.debug("HDR files directory: %s", self.directory_for_hdr_files)
        os.makedirs(self.directory_for_hdr_files, exist_ok=True)
        self.cluster_tester = cluster_tester

    def _hdr_files_directory_inside_ycsb_container(self, loader_idx, cpu_idx):
        return f"/tmp/hdr-output-directory/{self._uuid_val}/{loader_idx}/{cpu_idx}"

    def _hdr_files_directory_on_master_node(self):
        return self.directory_for_hdr_files

    def _hdr_main_dir_on_loaders_node(self):
        return f"/tmp/hdr-output-directory/{self._uuid_val}"

    def _hdr_files_directory_on_loaders_node(self, loader_idx, cpu_idx):
        return f"{self._hdr_main_dir_on_loaders_node()}/{loader_idx}/{cpu_idx}"

    def copy_template(self, cmd_runner, loader, memo={}):  # noqa: B006
        loader_name = loader.name
        if loader_name in memo:
            return None
        web_protocol = "http"
        is_kubernetes = self.node_list[0].is_kubernetes()
        if is_kubernetes:
            target_address = self.node_list[0].k8s_lb_dns_name
            web_protocol = "http" + ("s" if self.params.get("alternator_port") == 8043 else "")
        elif self.params.get("alternator_use_dns_routing"):
            target_address = "alternator"
        else:  # noqa: PLR5501
            if hasattr(self.node_list[0], "parent_cluster"):
                target_address = self.node_list[0].parent_cluster.get_node().cql_address
            else:
                target_address = self.node_list[0].cql_address

        if "dynamodb" in self.stress_cmd:
            dynamodb_teample = dedent(
                """
                measurementtype=hdrhistogram
                dynamodb.endpoint = {0}://{1}:{2}
                dynamodb.connectMax = 2500
                requestdistribution = uniform
                dynamodb.consistentReads = true
            """.format(web_protocol, target_address, self.params.get("alternator_port"))
            )

            dynamodb_primarykey_type = self.params.get("dynamodb_primarykey_type")
            if isinstance(dynamodb_primarykey_type, alternator.enums.YCSBSchemaTypes):
                dynamodb_primarykey_type = dynamodb_primarykey_type.value

            if dynamodb_primarykey_type == alternator.enums.YCSBSchemaTypes.HASH_AND_RANGE.value:
                # The key names are swapped on purpose. In HASH_AND_RANGE mode YCSB writes its record key into
                # "dynamodb.primaryKey" and the constant "dynamodb.hashKeyValue" (default "YCSB_0") into
                # "dynamodb.hashKeyName". With the names that YCSB documents (hash key in hashKeyName), every item
                # would go into a single partition. Here the record key goes into the hash key and the constant
                # into the range key, so each partition holds exactly one item. Tests that do not need the range
                # key should use the HASH schema instead.
                dynamodb_teample += dedent(f"""
                    dynamodb.primaryKey = {alternator.consts.HASH_KEY_NAME}
                    dynamodb.hashKeyName = {alternator.consts.RANGE_KEY_NAME}
                    dynamodb.primaryKeyType = {alternator.enums.YCSBSchemaTypes.HASH_AND_RANGE.value}
                """)
            elif dynamodb_primarykey_type == alternator.enums.YCSBSchemaTypes.HASH_SCHEMA.value:
                dynamodb_teample += dedent(f"""
                    dynamodb.primaryKey = {alternator.consts.HASH_KEY_NAME}
                    dynamodb.primaryKeyType = {alternator.enums.YCSBSchemaTypes.HASH_SCHEMA.value}
                """)
            access_key = self.params.get("alternator_access_key_id")
            if self.params.get("alternator_enforce_authorization"):
                secret_key = alternator.api.Alternator.get_salted_hash(node=self.node_list[0], username=access_key)
            else:
                secret_key = self.params.get("alternator_secret_access_key")

            dns_loadbalancing = self.params.get("alternator_use_dns_routing")
            native_loading = self.params.get("alternator_loadbalancing")
            if dns_loadbalancing:
                native_loading = False

            if dns_loadbalancing == False and native_loading == False:
                LOGGER.error(
                    "Both 'alternator_use_dns_routing' and 'alternator_loadbalancing' options are set to False, "
                    "alternator must use some form of load balancing to distribute the load between the nodes in the cluster "
                    ", or alternator will not be able to start as it will look for DEFAULT AWS address"
                )
                raise ValueError(
                    "One of the 'alternator_use_dns_routing' or 'alternator_loadbalancing' options must be set to True"
                )

            alternator_port = self.params.get("alternator_port")
            trustAllCerts = self.params.get("alternator_trust_all_certificates")

            if not alternator_port:
                alternator_port = -1
            if not trustAllCerts:
                trustAllCerts = True

            # This is a workaround to make AWS SDK v2 Happy
            # as it will fail if the credentials are not provided,
            # even if the alternator is running in a mode that does not require authentication.
            if access_key is None or access_key == "":
                access_key = "test"
            if secret_key is None or secret_key == "":
                secret_key = "test"

            with tempfile.NamedTemporaryFile(mode="w+", encoding="utf-8") as tmp_file:
                tmp_file.write(dynamodb_teample)
                tmp_file.write(
                    dedent(f"""
                    dynamodb.debug = false
                    dynamodb.alternator.port = {alternator_port}
                    dynamodb.alternator.loadbalancing = {native_loading}
                    dynamodb.virtualThreads = true
                    dynamodb.alternator.trustAllCertificates = {trustAllCerts}
                    dynamodb.awsAccessKey = {access_key}
                    dynamodb.awsSecretKey = {secret_key}
                    aws.accessKeyId = {access_key}
                    aws.secretKey = {secret_key}
                """)
                )
                # Only write datacenter/rack when non-empty. Java's Properties.getProperty()
                # returns "" for empty values (not null), so `datacenter != null` would be
                # true for "", creating DatacenterScope.of("") which routes to a non-existent
                # datacenter and causes all operations to fail.
                loader_datacenter = getattr(loader, "datacenter", "")
                loader_rack = getattr(loader, "rack", "")
                if loader_datacenter:
                    tmp_file.write(f"dynamodb.alternator.datacenter = {loader_datacenter}\n")
                if loader_rack:
                    tmp_file.write(f"dynamodb.alternator.rack = {loader_rack}\n")
                tmp_file.flush()
                cmd_runner.send_files(tmp_file.name, os.path.join("/tmp", "dynamodb.properties"))
            if is_kubernetes:
                if web_protocol == "https":
                    if ca_bundle_path := getattr(self.node_list[0], "alternator_ca_bundle_path", None):
                        # NOTE: the '/tmp/alternator-ca.crt' path is part of the loader pod templates
                        #       located at 'sdcm/k8s_configs/loaders/*' path.
                        #       So, if need to change this path then do it in all the places.
                        cmd_runner.send_files(ca_bundle_path, "/tmp/alternator-ca.crt")
                    else:
                        LOGGER.warning("Alternator CA was not provided to the '%s' loader", loader_name)
                # NOTE: running on K8S it makes no sense to copy files more than once.
                memo[loader_name] = "done"
        return None

    def build_stress_cmd(self, loader_idx, cpu_idx):
        hosts = ",".join([i.cql_address for i in self.node_list])

        stress_cmd = f"{self.stress_cmd} -s "
        if "dynamodb" in self.stress_cmd:
            stress_cmd += " -P /tmp/dynamodb.properties"
        if "scylla" in self.stress_cmd:
            stress_cmd += (
                f" -p hosts={hosts} -p scylla.readconsistencylevel=QUORUM -p scylla.writeconsistencylevel=QUORUM"
            )
        if "scylla" in self.stress_cmd:
            stress_cmd += f" -p scylla.hosts={hosts}"
            if self.params.get("authenticator") == "PasswordAuthenticator":
                stress_cmd += f" -p scylla.username={self.params.get('authenticator_user')}"
                stress_cmd += f" -p scylla.password={self.params.get('authenticator_password')}"

        if "maxexecutiontime" not in stress_cmd:
            stress_cmd += f" -p maxexecutiontime={self.timeout}"
        if self.params.get("use_hdrhistogram"):
            stress_cmd += " -p measurement.interval=intended -p measurementtype=hdrhistogram -p hdrhistogram.fileoutput=true -p status.interval=1"
            stress_cmd += f" -p hdrhistogram.tag=true -p hdrhistogram.output.path={self._hdr_files_directory_inside_ycsb_container(loader_idx, cpu_idx)}/hdrh-"
        return stress_cmd

    @staticmethod
    def parse_final_output(result):
        """
        Parse ycsb final results to match what we get out of cassandra-stress
        latencies returned in milliseconds

        :param result: output of ycsb command
        :return: dict
        """
        ops_regex = re.compile(r"\[OVERALL\],\sThroughput\(ops/sec\),\s(?P<op_rate>.*)")
        latency_99_regex = re.compile(
            r"\[(READ|INSERT|UPDATE)\],\s99thPercentileLatency\(us\),\s(?P<latency_99th_percentile>.*)"
        )
        latency_mean_regex = re.compile(r"\[(READ|INSERT|UPDATE)\],\sAverageLatency\(us\),\s(?P<latency_mean>.*)")

        output = {"latency 99th percentile": 0, "latency mean": 0, "op rate": 0}
        for line in result.stdout.splitlines():
            match = ops_regex.match(line)
            if match:
                output["op rate"] = match.groupdict()["op_rate"]
            match = latency_99_regex.match(line)
            if match:
                output["latency 99th percentile"] += float(match.groups()[1]) / 1000.0
                output["latency 99th percentile"] /= 2
            match = latency_mean_regex.match(line)
            if match:
                output["latency mean"] += float(match.groups()[1]) / 1000.0
                output["latency mean"] /= 2

        # output back to strings
        output = {k: str(v) for k, v in output.items()}
        return output

    def _initialize_hdr_logger(self, loader, loader_idx, cpu_idx):
        class HDRHistogramFileLoggerCheckForExistingFile(HDRHistogramFileLogger):
            @cached_property
            def _logger_cmd_template(self) -> str:
                return f"test -f {self._remote_log_file} && tail -f {self._remote_log_file} -c +0"

            def stop(self):
                LOGGER.debug(f"Stopping HDR logger {self._remote_log_file} -> {self.target_log_file}")
                super().stop()
                try:
                    if os.path.isfile(self.target_log_file) and os.path.getsize(self.target_log_file) == 0:
                        LOGGER.debug(f"Removing empty hdr file {self.target_log_file}")
                        os.remove(self.target_log_file)
                except Exception as e:
                    LOGGER.exception(f"Error removing empty hdr file {self.target_log_file}, error is ignored: {e}")

        contextes = []
        for work_type in self.WORK_TYPES:
            loaders_node_path = self._hdr_files_directory_on_loaders_node(loader_idx, cpu_idx)
            master_node_path = self._hdr_files_directory_on_master_node()
            LOGGER.debug(f"Creating masters node HDR files directory: {master_node_path}")
            os.makedirs(master_node_path, exist_ok=True)
            LOGGER.debug(
                f"Initializing HDR logger with remote={loaders_node_path}/hdrh-{work_type}.hdr and target={master_node_path}/hdrh-{loader_idx}-{work_type}-{cpu_idx}.hdr"
            )
            hdrh_logger = HDRHistogramFileLoggerCheckForExistingFile(
                node=loader,
                remote_log_file=f"{loaders_node_path}/hdrh-{work_type}.hdr",
                target_log_file=f"{master_node_path}/hdrh-{loader_idx}-{work_type}-{cpu_idx}.hdr",
            )
            contextes.append(hdrh_logger)
            hdrh_logger.remove_remote_log_file()
            hdrh_logger.start()
        return contextes

    def _terminate_hdr_loggers(self, contextes, loader_idx, cpu_idx):
        LOGGER.debug("Terminating HDR loggers")
        for hdrh_logger in contextes:
            hdrh_logger.stop()

    def _prepare_directory_for_hdr_files_on_loader_node(self, loader_idx, cpu_idx):
        loaders_node_path = self._hdr_files_directory_on_loaders_node(loader_idx, cpu_idx)
        LOGGER.debug(f"Preparing HDR files directory: {loaders_node_path}")
        os.makedirs(loaders_node_path, exist_ok=True)
        files = glob.glob(f"{loaders_node_path}/*.hdr")
        for f in files:
            LOGGER.debug(f"removing old hdr file: {f}")
            os.remove(f)
        try:
            os.chmod(self._hdr_main_dir_on_loaders_node(), 0o777)
        except Exception:
            LOGGER.exception(f"chmod failed for {self._hdr_main_dir_on_loaders_node()}")
        return loaders_node_path

    def _run_stress(self, loader, loader_idx, cpu_idx):  # noqa: PLR0914
        LOGGER.debug(f"running stress command with loader {loader.name} loader_idx {loader_idx} cpu_idx {cpu_idx}")
        if "k8s" in self.params.get("cluster_backend"):
            cmd_runner = loader.remoter
            cmd_runner_name = loader.name
            if self.params.get("alternator_use_dns_routing"):
                LOGGER.info(
                    "Ignoring the 'alternator_use_dns_routing' option running on K8S,"
                    " because it is always used in this case."
                )
        else:
            alternator_port = self.params.get("alternator_port")
            # EXPERIMENT (do not merge): raise the DNS server's TCP listen backlog from the
            # socketserver default of 5 to 128, to test whether accept-queue overflow on the
            # DNS-over-TCP server (use-vc) causes the 1 s / 3 s YCSB latency stalls.
            dns_patch = (
                "import socketserver,runpy,sys;"
                "socketserver.TCPServer.request_queue_size=128;"
                'print("DNS TCP backlog", socketserver.TCPServer.request_queue_size, flush=True);'
                "sys.argv=sys.argv[1:];"
                'runpy.run_path(sys.argv[0],run_name="__main__")'
            )
            dns_cmd = f"python3 -c '{dns_patch}' /dns_server.py {self.db_node_to_query(loader)} {alternator_port}"
            dns_image = self.params.get("stress_image.alternator-dns")
            docker_network = self.params.get("docker_network")
            use_dns_routing = self.params.get("alternator_use_dns_routing")
            dns_options, cpu_options = "", ""
            network_options = "--network=host" if not use_dns_routing and not docker_network else ""
            if self.stress_num > 1:
                cpu_options = f'--cpuset-cpus="{cpu_idx}"'
            if use_dns_routing:
                dns = RemoteDocker(
                    loader,
                    dns_image,
                    command_line=dns_cmd,
                    extra_docker_opts=f"--cap-add=NET_BIND_SERVICE --label shell_marker={self.shell_marker}",
                    docker_network=docker_network,
                )
                dns_ip = dns.internal_ip_address
                # Wait for the DNS server to be ready (port 53/tcp)
                for attempt in range(30):
                    result = loader.remoter.run(
                        f"timeout 1 bash -c 'echo > /dev/tcp/{dns_ip}/53' 2>/dev/null",
                        ignore_status=True,
                    )
                    if result.ok:
                        break
                    if attempt == 29:
                        dns_logs = loader.remoter.run(f"docker logs {dns.docker_id} 2>&1", ignore_status=True).stdout
                        raise RuntimeError(f"DNS container failed to bind port 53 after 30s. Logs:\n{dns_logs}")
                    time.sleep(1)
                # EXPERIMENT (do not merge): --dns-search . disables search domains, so the
                # resolver asks only for "alternator" and the DNS server never proxies a
                # search-domain lookup (e.g. alternator.<region>.compute.internal) to 8.8.8.8.
                dns_options += f"--dns {dns_ip} --dns-option use-vc --dns-search ."
            extra_docker_opts = (
                f"{network_options} {dns_options} {cpu_options} "
                f"--entrypoint /bin/bash --label shell_marker={self.shell_marker}"
            )
            if self.params["use_hdrhistogram"]:
                hdr_files_directory = self._prepare_directory_for_hdr_files_on_loader_node(loader_idx, cpu_idx)
                extra_docker_opts += f" -v {hdr_files_directory}:{self._hdr_files_directory_inside_ycsb_container(loader_idx, cpu_idx)}:z"

            cmd_runner = RemoteDocker(
                loader,
                self.docker_image_name,
                command_line="-c 'tail -f /dev/null'",
                extra_docker_opts=extra_docker_opts,
                docker_network=docker_network,
            )
            cmd_runner_name = str(loader)

        self.copy_template(cmd_runner, loader)
        stress_cmd = self.build_stress_cmd(loader_idx, cpu_idx)

        try:
            reporter = YcsbVersionReporter(
                cmd_runner, "", loader.parent_cluster.test_config.argus_client(), stress_cmd=self.stress_cmd
            )
            reporter.report()
        except Exception:  # noqa: BLE001
            LOGGER.info("Failed to collect ycsb version information", exc_info=True)

        if not os.path.exists(loader.logdir):
            os.makedirs(loader.logdir, exist_ok=True)
        log_file_name = os.path.join(loader.logdir, "ycsb-l%s-c%s-%s.log" % (loader_idx, cpu_idx, uuid.uuid4()))
        LOGGER.debug("ycsb-stress local log: %s", log_file_name)

        LOGGER.debug("running: %s", stress_cmd)
        stress_cmd = stress_cmd.replace("bin/ycsb", "bin/ycsb.sh")
        node_cmd = f"cd /usr/local/share/scylla-ycsb && {stress_cmd}"

        ycsb_event = YcsbStressEvent(node=cmd_runner_name, stress_cmd=stress_cmd, log_file_name=log_file_name)

        def raise_event_callback(sentinel, line):
            if not line:
                return
            # Report each error line as it shows up, instead of waiting for the stress command to end,
            # and tie it to the stress load it came from by reusing its event_id.
            error_event = YcsbStressEvent(
                node=cmd_runner_name,
                stress_cmd=stress_cmd,
                log_file_name=log_file_name,
                severity=Severity.ERROR,
                errors=[line],
            )
            error_event.event_id = ycsb_event.event_id
            error_event.period_type = EventPeriod.INFORMATIONAL.value
            error_event.publish()

        ycsb_event.begin_event()

        result = {}
        LOGGER.debug(f"starting YCSB stress command: {node_cmd}")
        with YcsbStatsPublisher(loader, loader_idx, ycsb_log_filename=log_file_name):
            try:
                if self.params["use_hdrhistogram"]:
                    contextes = self._initialize_hdr_logger(loader, loader_idx, cpu_idx)
                LOGGER.debug(f"running YCSB stress command: {node_cmd}")
                result = cmd_runner.run(
                    cmd=node_cmd,
                    timeout=self.timeout + self.shutdown_timeout,
                    log_file=log_file_name,
                    watchers=[
                        FailuresWatcher(
                            r"\sERROR|=UNEXPECTED_STATE|=ERROR", callback=raise_event_callback, raise_exception=False
                        )
                    ],
                    retry=0,
                    timestamp_logs=True,
                )
                result = self.parse_final_output(result)
                LOGGER.debug(f"YCSB stress command finished: {result}")
            except Exception as exc:
                LOGGER.exception(f"YCSB stress command failed: {exc}")
                self.configure_event_on_failure(stress_event=ycsb_event, exc=exc)
                raise
            finally:
                LOGGER.debug("YCSB stress command finished, cleaning up")
                ycsb_event.end_event()
                if self.params["use_hdrhistogram"]:
                    self._terminate_hdr_loggers(contextes, loader_idx, cpu_idx)
        LOGGER.debug("YCSB stress command done")
        return loader, result, ycsb_event
