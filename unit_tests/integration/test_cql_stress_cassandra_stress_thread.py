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

import re

import pytest
import requests

from sdcm.cql_stress_cassandra_stress_thread import CqlStressCassandraStressThread
from sdcm.utils.decorators import timeout
from unit_tests.integration.conftest import require_stress_results
from unit_tests.lib.dummy_remote import LocalLoaderSetDummy

pytestmark = [
    pytest.mark.usefixtures("events"),
    pytest.mark.integration,
    pytest.mark.xdist_group("docker_heavy"),
]


def test_01_cql_stress_cassandra_stress(request, docker_scylla, prom_address, params):
    """A cql-stress c-s write publishes positive Prometheus write gauges and reports positive mean and p99 latencies."""
    loader_set = LocalLoaderSetDummy(params=params)

    cmd = (
        """cql-stress-cassandra-stress write cl=ONE duration=1m """
        """-schema 'replication(strategy=NetworkTopologyStrategy,replication_factor=1) """
        """compaction(strategy=SizeTieredCompactionStrategy)' -mode cql3 """
        """-rate threads=10 -pop seq=1..10000000"""
    )

    cs_thread = CqlStressCassandraStressThread(loader_set, cmd, node_list=[docker_scylla], timeout=120, params=params)

    def cleanup_thread():
        cs_thread.kill()

    request.addfinalizer(cleanup_thread)

    cs_thread.run()

    @timeout(timeout=60)
    def check_metrics():
        output = requests.get(f"http://{prom_address}/metrics").text
        regex = re.compile(r"^sct_cql_stress_cassandra_stress_write_gauge.*?([0-9\.]*?)$", re.MULTILINE)
        assert "sct_cql_stress_cassandra_stress_write_gauge" in output

        matches = regex.findall(output)
        assert all(float(i) > 0 for i in matches), output

    check_metrics()

    output = require_stress_results(cs_thread)
    assert "latency mean" in output[0]
    assert float(output[0]["latency mean"]) > 0

    assert "latency 99th percentile" in output[0]
    assert float(output[0]["latency 99th percentile"]) > 0


def test_02_cql_stress_cassandra_stress_multi_region(request, docker_scylla, params):
    """cql-stress c-s in multi-region mode against a single node reports positive mean and p99 latencies."""
    loader_set = LocalLoaderSetDummy(params=params)
    loader_set.test_config.set_multi_region(True)
    request.addfinalizer(lambda: loader_set.test_config.set_multi_region(False))
    cmd = (
        """cql-stress-cassandra-stress write cl=ONE duration=1m """
        """-schema 'replication(strategy=NetworkTopologyStrategy,replication_factor=1) """
        """compaction(strategy=SizeTieredCompactionStrategy)' """
        """-rate threads=10 -pop seq=1..10000000"""
    )

    cs_thread = CqlStressCassandraStressThread(loader_set, cmd, node_list=[docker_scylla], timeout=120, params=params)

    def cleanup_thread():
        cs_thread.kill()

    request.addfinalizer(cleanup_thread)

    cs_thread.run()

    output = require_stress_results(cs_thread)
    assert "latency mean" in output[0]
    assert float(output[0]["latency mean"]) > 0

    assert "latency 99th percentile" in output[0]
    assert float(output[0]["latency 99th percentile"]) > 0


def test_03_cql_stress_cassandra_stress_mixed(request, docker_scylla, prom_address, params):
    """A cql-stress c-s mixed run after a write load publishes positive mixed gauges and positive latencies."""
    loader_set = LocalLoaderSetDummy(params=params)

    cmd = (
        """cql-stress-cassandra-stress write cl=ONE n=500000 """
        """-schema 'replication(strategy=NetworkTopologyStrategy,replication_factor=1) """
        """compaction(strategy=SizeTieredCompactionStrategy)' -mode cql3 """
        """-rate threads=10 -pop seq=1..10000000"""
    )

    write_cs_thread = CqlStressCassandraStressThread(
        loader_set, cmd, node_list=[docker_scylla], timeout=120, params=params
    )

    def cleanup_write_thread():
        write_cs_thread.kill()

    request.addfinalizer(cleanup_write_thread)

    write_cs_thread.run()
    write_cs_thread.get_results()

    cmd = (
        """cql-stress-cassandra-stress mixed cl=ONE n=500000 """
        """-schema 'replication(strategy=NetworkTopologyStrategy,replication_factor=1) """
        """compaction(strategy=SizeTieredCompactionStrategy)' -mode cql3 """
        """-rate threads=10 -pop seq=1..10000000"""
    )

    cs_thread = CqlStressCassandraStressThread(loader_set, cmd, node_list=[docker_scylla], timeout=120, params=params)

    def cleanup_thread():
        cs_thread.kill()

    request.addfinalizer(cleanup_thread)

    cs_thread.run()

    @timeout(timeout=60)
    def check_metrics():
        output = requests.get(f"http://{prom_address}/metrics").text
        regex = re.compile(r"^sct_cql_stress_cassandra_stress_mixed_gauge.*?([0-9\.]*?)$", re.MULTILINE)
        assert "sct_cql_stress_cassandra_stress_mixed_gauge" in output

        matches = regex.findall(output)
        assert all(float(i) > 0 for i in matches), output

    check_metrics()

    output = require_stress_results(cs_thread)
    assert "latency mean" in output[0]
    assert float(output[0]["latency mean"]) > 0

    assert "latency 99th percentile" in output[0]
    assert float(output[0]["latency 99th percentile"]) > 0
