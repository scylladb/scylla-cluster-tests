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

import re
import time

import pytest
import requests

from sdcm.stress.spresso_thread import SpressoStressThread
from unit_tests.lib.dummy_remote import LocalLoaderSetDummy

pytestmark = [
    pytest.mark.integration,
    pytest.mark.usefixtures("events"),
]

WORKLOAD = "docker/latte/workloads/workload.rn"


@pytest.fixture
def run_spresso(request, docker_scylla, params):
    """Start a spresso command on the docker Scylla node, and kill it at the end of the test.

    The loader set is made when the command starts, so it takes the params that the test sets.
    """
    params["enable_argus"] = False

    def run(stress_cmd, loader_set=None):
        thread = SpressoStressThread(
            loader_set or LocalLoaderSetDummy(params=params),
            stress_cmd=stress_cmd,
            node_list=[docker_scylla],
            timeout=5,
            params=params,
        )
        request.addfinalizer(thread.kill)
        thread.run()
        return thread

    return run


def test_spresso_schema(run_spresso):
    """Creates the schema of the workload with 'spresso schema'."""
    run_spresso(f"spresso schema {WORKLOAD}").get_results()


def test_spresso_load(run_spresso):
    """Loads the data of the workload with 'spresso load'."""
    run_spresso(f"spresso load {WORKLOAD}").get_results()


def test_spresso_run_publishes_its_metrics(run_spresso, prom_address):
    """Exports non-zero latency and throughput samples while 'spresso run' runs, and parses its summary."""
    thread = run_spresso(f"spresso run --function run -d 10s {WORKLOAD} --generate-report")

    # NOTE: matching only sample lines, because the '# HELP'/'# TYPE' lines of the gauge show up as soon
    #       as the exporter is constructed, before it has parsed a single sample line.
    sample_regex = re.compile(
        r'^sct_latte_user_gauge\{[^}]*type="(?P<type>[^"]+)"[^}]*\}\s+(?P<value>[-+0-9.eE]+)$', re.MULTILINE
    )

    # NOTE: poll the metrics while the stress task runs. The last sampling period of a run is an all-zero
    #       line, which is what the exporter publishes last.
    metrics, published = "", False
    while not published and not all(future.done() for future in thread.results_futures):
        metrics = requests.get(f"http://{prom_address}/metrics").text
        samples = {match["type"]: float(match["value"]) for match in sample_regex.finditer(metrics)}
        # NOTE: 'errors' is legitimately 0 on a healthy run, so only latency and throughput must be positive.
        positive = {name: value for name, value in samples.items() if name != "errors"}
        published = bool(positive) and all(value > 0 for value in positive.values())
        time.sleep(0.5)

    # NOTE: check the errors first, because a failed command also leaves the metrics empty.
    output, errors = thread.parse_results()
    assert not errors, f"spresso stress command failed: {errors}"
    assert published, f"spresso exporter has not published any non-zero sample during the run:\n{metrics}"
    assert float(output[0]["latency mean"]) > 0
    assert float(output[0]["latency 99th percentile"]) > 0
    assert int(output[0]["op rate"]) > 0


@pytest.mark.docker_scylla_args(ssl=True)
def test_spresso_run_with_client_encryption(params, docker_scylla, run_spresso):
    """Runs 'spresso run' with the client certificates of the loader against a TLS node."""
    params["client_encrypt"] = True
    loader_set = LocalLoaderSetDummy(params=params)
    # dedicated SSL certs directory for the test, to avoid conflicts during parallel tests execution
    if ssl_dir := getattr(docker_scylla, "ssl_conf_dir", None):
        for loader_node in loader_set.nodes:
            loader_node.__class__.ssl_conf_dir = property(lambda self: ssl_dir)

    output, _ = run_spresso(f"spresso run -d 10s {WORKLOAD} --generate-report", loader_set).parse_results()

    assert float(output[0]["latency mean"]) > 0
    assert float(output[0]["latency 99th percentile"]) > 0
