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
# Copyright (c) 2019 ScyllaDB

import concurrent.futures
import logging
import random
import uuid
from datetime import datetime
from functools import cached_property

from sdcm.cluster import BaseLoaderSet
from sdcm.remote.libssh2_client.exceptions import Failure
from sdcm.sct_events import Severity
from sdcm.sct_events.stress_events import StressEvent
from sdcm.utils.common import generate_random_string
from sdcm.utils.docker_remote import RemoteDocker

LOGGER = logging.getLogger(__name__)

MAX_TIMEOUT_EXTENSION_SEC = 15 * 60

ParseResults = tuple[list[dict], dict[str, list[tuple[Severity, str]]]]


class DockerBasedStressThread:
    DOCKER_IMAGE_PARAM_NAME = ""  # test yaml param that stores image

    def __init__(
        self,
        loader_set,
        stress_cmd,
        timeout,
        stress_num=1,
        node_list=None,
        round_robin=False,
        params=None,
        stop_test_on_failure=True,
    ):
        self.loader_set: BaseLoaderSet = loader_set
        self.stress_cmd = stress_cmd
        self.timeout = timeout
        # The cap makes sure that SCT kills a long stress command that hangs after its
        # duration before the 60-minute TEST_WARMUP_TEARDOWN part of the test ends.
        self.hard_timeout = self.timeout + min(int(self.timeout * 0.1), MAX_TIMEOUT_EXTENSION_SEC)
        self.soft_timeout = self.timeout + min(int(self.timeout * 0.05), MAX_TIMEOUT_EXTENSION_SEC // 2)

        self.stress_num = stress_num
        self.node_list = node_list or []
        self.round_robin = round_robin
        self.params = params or {}
        self.loaders = []

        self.executor = None
        self.results_futures = []
        self.max_workers = 0
        self.shell_marker = generate_random_string(20)
        self.shutdown_timeout = 180  # extra 3 minutes
        self.stop_test_on_failure = stop_test_on_failure
        self.hdr_tags = []
        self.stress_operation = self.set_stress_operation(stress_cmd)

        if "k8s" not in self.params.get("cluster_backend") and self.docker_image_name:
            for loader in self.loader_set.nodes:
                RemoteDocker.pull_image(loader, self.docker_image_name)

    def set_stress_operation(self, stress_cmd):
        return ""

    @cached_property
    def docker_image_name(self):
        return self.params.get(self.DOCKER_IMAGE_PARAM_NAME)

    def configure_executer(self):
        if self.round_robin:
            self.stress_num = 1
            loaders = [self.loader_set.get_loader()]
            LOGGER.debug(f"Round-Robin through loaders, Selected loader is {loaders} ")
        else:
            loaders = self.loader_set.nodes
        self.loaders = loaders

        self.max_workers = len(loaders) * self.stress_num
        LOGGER.debug("Starting %d %s Worker threads", self.max_workers, self.__class__.__name__)
        self.executor = concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers)

    def run(self):
        self.configure_executer()
        for loader in self.loaders:
            for cpu_idx in range(self.stress_num):
                self.results_futures += [self.executor.submit(self._run_stress, *(loader, loader.node_index, cpu_idx))]
        LOGGER.debug("Scheduled %d stress tasks on worker pool of size %d", len(self.results_futures), self.max_workers)
        return self

    def _run_stress(self, loader, loader_idx, cpu_idx):
        raise NotImplementedError()

    @property
    def results_timeout(self) -> int:
        """Seconds to wait for the stress tasks to end: their hard timeout, the shutdown, and a margin."""
        return self.hard_timeout + self.shutdown_timeout + 120

    def get_results(self):
        results = []
        LOGGER.debug(
            "Wait for %d stress tasks results on worker pool of size %d", len(self.results_futures), self.max_workers
        )
        for future in concurrent.futures.as_completed(self.results_futures, timeout=self.results_timeout):
            results.append(future.result())

        return results

    def parse_results(self) -> ParseResults:
        """
        Parses the raw results from the finished stress threads

        :returns: tuple of (results, errors), where:
            - results: list of results from the stress threads that finished successfully
            - errors: dict keyed by loader name with list of (severity, message) tuples so callers
                can distinguish real errors from WARNING-severity failures (e.g. stress killed by
                test teardown via SIGKILL)
        """
        results = []
        errors = {}

        stress_results = self.get_results()
        for loader, result, event in stress_results:
            if result:
                if hasattr(self, "_parse_stress_summary"):
                    output = result.stdout + result.stderr
                    if stress_summary := self._parse_stress_summary(output.splitlines()):
                        results.append(stress_summary)
                else:
                    results.append(result)

            if event and getattr(event, "errors", None):
                errors.setdefault(loader.name, []).extend((event.severity, msg) for msg in event.errors)

        return results, errors

    def kill(self):
        if self.loaders and self.loaders[0].is_kubernetes():
            for loader in self.loaders:
                loader.remoter.stop()
        else:
            for loader in self.loaders:
                loader.remoter.run(
                    cmd=f"docker rm -f `docker ps -a -q --filter label=shell_marker={self.shell_marker}`",
                    timeout=60,
                    ignore_status=True,
                )

    def db_node_to_query(self, loader):
        """Select DB node in the same region as loader node to query"""
        if self.params.get("region_aware_loader"):
            nodes_in_region = self.loader_set.nodes_by_region(self.node_list).get(loader.region)
            assert nodes_in_region, f"No DB nodes found in {loader.region}"
            db_nodes = [db_node for db_node in nodes_in_region if not db_node.running_nemesis]
            assert db_nodes, "No node to query, nemesis runs on all DB nodes!"
            node_to_query = random.choice(db_nodes)
            LOGGER.debug("Selected '%s' to query for local nodes", node_to_query)
            return node_to_query.cql_address
        return self.node_list[0].cql_address

    def configure_event_on_failure(
        self, stress_event: StressEvent, exc: Exception | Failure, error_msg: str | None = None
    ):
        error_msg = error_msg or format_stress_cmd_error(exc)
        if (hasattr(exc, "result") and exc.result.failed) and exc.result.exited == 137:
            error_msg = f"Stress killed by test/teardown\n{error_msg}"
            stress_event.severity = Severity.WARNING
        elif self.stop_test_on_failure:
            stress_event.severity = Severity.CRITICAL
        else:
            stress_event.severity = Severity.ERROR
        stress_event.add_error(errors=[error_msg])

    @staticmethod
    def _build_log_file_id(loader_idx, cpu_idx, keyspace_idx):
        keyspace_suffix = f"-k{keyspace_idx}" if keyspace_idx else ""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        return f"l{loader_idx}-c{cpu_idx}{keyspace_suffix}-{timestamp}-{uuid.uuid4()}"


def format_stress_cmd_error(exc: Exception) -> str:
    """Format nicely the exception from a stress command failure."""
    if hasattr(exc, "result") and exc.result.failed:
        # Report only first two lines
        message = "\n".join(exc.result.stderr.splitlines()[:2])
        return f"Stress command completed with bad status {exc.result.exited}: {message}"
    return f"Stress command execution failed with: {exc}"
