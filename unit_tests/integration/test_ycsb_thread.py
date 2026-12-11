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
# Copyright (c) 2021 ScyllaDB

import re
from unittest.mock import MagicMock

import pytest
import requests
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster

from sdcm.utils import alternator
from sdcm.utils.decorators import timeout
from sdcm.ycsb_thread import YcsbStressThread
from unit_tests.integration.conftest import require_stress_results
from unit_tests.lib.alternator_utils import ALTERNATOR_PORT
from unit_tests.lib.docker_access import container_ip_reachable
from unit_tests.lib.dummy_remote import LocalLoaderSetDummy

pytestmark = [
    pytest.mark.usefixtures("events"),
    pytest.mark.integration,
    pytest.mark.xdist_group("docker_heavy"),
]


@pytest.fixture(scope="function", name="alternator_api")
def fixture_alternator_api(params):
    """Return an Alternator API client with enforced auth whose endpoint URL works inside or outside docker."""
    params.update(
        dict(
            dynamodb_primarykey_type="HASH_AND_RANGE",
            alternator_port=ALTERNATOR_PORT,
            alternator_loadbalancing=True,
            alternator_use_dns_routing=False,
            alternator_enforce_authorization=True,
            alternator_access_key_id="alternator",
            alternator_secret_access_key="password",
            docker_network="ycsb_net",
        )
    )

    def create_endpoint_url(node):
        if container_ip_reachable():
            endpoint_url = f"http://{node.internal_ip_address}:{ALTERNATOR_PORT}"
        else:
            address = node.get_port(f"{ALTERNATOR_PORT}")
            endpoint_url = f"http://{address}"
        return endpoint_url

    alternator_api = alternator.api.Alternator(sct_params=params)

    alternator_api.create_endpoint_url = create_endpoint_url

    return alternator_api


@pytest.fixture(scope="function", name="cql_driver")
def fixture_cql_driver(docker_scylla):
    """Return a CQL driver Cluster for docker_scylla, authenticating as cassandra."""
    if container_ip_reachable():
        address = f"{docker_scylla.internal_ip_address}:9042"
    else:
        address = docker_scylla.get_port("9042")
    node_ip, port = address.split(":")
    port = int(port)
    return Cluster(
        [node_ip], port=port, auth_provider=PlainTextAuthProvider(username="cassandra", password="cassandra")
    )


@pytest.fixture(scope="function")
def create_table(docker_scylla, cql_driver, alternator_api, params):
    """Create the Alternator superuser role over CQL and the default Alternator test table."""
    with cql_driver.connect() as session:
        session.execute(
            "CREATE ROLE %s WITH PASSWORD = %s AND login = true AND superuser = true",
            (params.get("alternator_access_key_id"), params.get("alternator_secret_access_key")),
        )

    setattr(docker_scylla, "name", "mock-node")
    alternator_api.create_table(node=docker_scylla, table_name=alternator.consts.TABLE_NAME)


@pytest.fixture(scope="function")
def create_cql_ks_and_table(cql_driver):
    """Create the ycsb keyspace and its ten-field usertable over CQL."""
    session = cql_driver.connect()
    session.execute(
        """create keyspace ycsb WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor': 1 };"""
    )
    session.execute(
        """CREATE TABLE ycsb.usertable (
                        y_id varchar primary key,
                        field0 varchar,
                        field1 varchar,
                        field2 varchar,
                        field3 varchar,
                        field4 varchar,
                        field5 varchar,
                        field6 varchar,
                        field7 varchar,
                        field8 varchar,
                        field9 varchar);"""
    )


@pytest.mark.usefixtures("create_table")
@pytest.mark.docker_scylla_args(docker_network="ycsb_net")
def test_01_dynamodb_api(request, docker_scylla, prom_address, params):
    """YCSB over the DynamoDB API publishes read/update gauges and reports positive mean and p99 latencies."""
    loader_set = LocalLoaderSetDummy(params=params)

    cmd = (
        "bin/ycsb run dynamodb -P workloads/workloada -threads 5 -p recordcount=1000000 "
        "-p fieldcount=10 -p fieldlength=1024 -p operationcount=200200300 -p status.interval=2 -s"
    )
    ycsb_thread = YcsbStressThread(
        loader_set, cmd, node_list=[docker_scylla], timeout=5, params=params, cluster_tester=MagicMock()
    )

    def cleanup_thread():
        ycsb_thread.kill()

    request.addfinalizer(cleanup_thread)

    ycsb_thread.run()

    @timeout(timeout=60)
    def check_metrics():
        output = requests.get(f"http://{prom_address}/metrics").text
        regex = re.compile(r"^sct_ycsb_update_gauge.*?([0-9\.]*?)$", re.MULTILINE)
        assert "sct_ycsb_read_gauge" in output
        assert "sct_ycsb_update_gauge" in output

        matches = regex.findall(output)
        assert any(float(i) > 0 for i in matches), output

    check_metrics()

    output = require_stress_results(ycsb_thread)
    assert "latency mean" in output[0]
    assert float(output[0]["latency mean"]) > 0

    assert "latency 99th percentile" in output[0]
    assert float(output[0]["latency 99th percentile"]) > 0


@pytest.mark.usefixtures("create_table")
@pytest.mark.docker_scylla_args(docker_network="ycsb_net")
def test_02_dynamodb_api_dataintegrity(request, docker_scylla, prom_address, events, params):
    """YCSB data-integrity reads of rows written without it publish UNEXPECTED_STATE and ERROR events."""
    loader_set = LocalLoaderSetDummy(params=params)

    # 2. do write without dataintegrity=true
    cmd = (
        "bin/ycsb load dynamodb -P workloads/workloada -threads 5 -p recordcount=50 -p fieldcount=1 -p fieldlength=100"
    )
    ycsb_thread1 = YcsbStressThread(
        loader_set, cmd, node_list=[docker_scylla], timeout=30, params=params, cluster_tester=MagicMock()
    )

    def cleanup_thread1():
        ycsb_thread1.kill()

    request.addfinalizer(cleanup_thread1)

    ycsb_thread1.run()
    ycsb_thread1.get_results()
    ycsb_thread1.kill()

    # 3. do read with dataintegrity=true
    cmd = (
        "bin/ycsb run dynamodb -P workloads/workloada -threads 5 -p recordcount=100 "
        "-p fieldcount=10 -p fieldlength=512 -p dataintegrity=true -p operationcount=30000"
    )
    ycsb_thread2 = YcsbStressThread(
        loader_set, cmd, node_list=[docker_scylla], timeout=30, params=params, cluster_tester=MagicMock()
    )

    def cleanup_thread2():
        ycsb_thread2.kill()

    request.addfinalizer(cleanup_thread2)

    # 4. wait for expected metrics to be available
    @timeout(timeout=120)
    def check_metrics():
        output = requests.get(f"http://{prom_address}/metrics").text
        regex = re.compile(r"^sct_ycsb_verify_gauge.*?([0-9\.]*?)$", re.MULTILINE)

        assert "sct_ycsb_verify_gauge" in output
        assert 'type="UNEXPECTED_STATE"' in output
        assert 'type="ERROR"' in output
        matches = regex.findall(output)
        assert all(float(i) >= 0 for i in matches), output

    file_logger = events.get_events_logger()
    with events.wait_for_n_events(file_logger, count=3, timeout=60):
        ycsb_thread2.run()
        check_metrics()
        ycsb_thread2.get_results()

    # 5. check that events with the expected error were raised
    cat = file_logger.get_events_by_category()
    assert len(cat["ERROR"]) == 2
    assert "=UNEXPECTED_STATE" in cat["ERROR"][0]
    assert "=ERROR" in cat["ERROR"][1]


@pytest.mark.usefixtures("create_cql_ks_and_table")
@pytest.mark.docker_scylla_args(docker_network="ycsb_net")
def test_03_cql(request, docker_scylla, prom_address, params):
    """YCSB over CQL publishes insert gauges and reports positive latencies and op rate."""
    params["docker_network"] = "ycsb_net"
    loader_set = LocalLoaderSetDummy(params=params)

    cmd = (
        "bin/ycsb load scylla -P workloads/workloada -threads 5 -p recordcount=1000000 "
        "-p fieldcount=10 -p fieldlength=1024 -p operationcount=200200300 -p status.interval=2 -s"
    )
    ycsb_thread = YcsbStressThread(
        loader_set,
        cmd,
        node_list=[docker_scylla],
        timeout=30,
        params=params,
        cluster_tester=MagicMock(),
    )

    def cleanup_thread():
        ycsb_thread.kill()

    request.addfinalizer(cleanup_thread)

    ycsb_thread.run()

    @timeout(timeout=60)
    def check_metrics():
        output = requests.get(f"http://{prom_address}/metrics").text
        regex = re.compile(r"^sct_ycsb_insert_gauge.*?([0-9\.]*?)$", re.MULTILINE)
        assert "sct_ycsb_insert_gauge" in output

        matches = regex.findall(output)
        assert any(float(i) > 0 for i in matches), output

    check_metrics()
    results = require_stress_results(ycsb_thread)

    assert float(results[0]["latency 99th percentile"]) > 0
    assert float(results[0]["latency mean"]) > 0
    assert float(results[0]["op rate"]) > 0


@pytest.mark.usefixtures("create_table")
def test_04_insert_new_data(docker_scylla, alternator_api):
    """Items batch-written through Alternator come back unchanged from a table scan."""
    schema = alternator.schemas.HASH_AND_STR_RANGE_SCHEMA
    schema_keys = [key_details["AttributeName"] for key_details in schema["KeySchema"]]
    new_items = [
        {schema_keys[0]: "test_0", schema_keys[1]: "NFinQpNuCnaNOxsAkyrZ"},
        {schema_keys[0]: "test_1", schema_keys[1]: "hScfTVnCctqqTQcLrIQd"},
        {schema_keys[0]: "test_2", schema_keys[1]: "OpvrbHJNNMHptWYQSWvm"},
        {schema_keys[0]: "test_3", schema_keys[1]: "nzxHPebRwNaxLlXUbbCW"},
        {schema_keys[0]: "test_4", schema_keys[1]: "WfHQIwRNHflFHYWwOcFA"},
        {schema_keys[0]: "test_5", schema_keys[1]: "ipcTlIvLbcbrOFDynEBU"},
        {schema_keys[0]: "test_6", schema_keys[1]: "judYKbqgDAejlpPdqLdx"},
        {schema_keys[0]: "test_7", schema_keys[1]: "mMYdekljccLeOMWLBTLL"},
        {schema_keys[0]: "test_8", schema_keys[1]: "NqsNVTtJeWRzrjHmOwop"},
        {schema_keys[0]: "test_9", schema_keys[1]: "YrRvsqXAtppgCLiHhiQn"},
    ]

    alternator_api.batch_write_actions(
        node=docker_scylla,
        new_items=new_items,
        schema=alternator.schemas.HASH_AND_STR_RANGE_SCHEMA,
    )
    data = alternator_api.scan_table(node=docker_scylla)
    assert {row[schema_keys[0]]: row[schema_keys[1]] for row in new_items} == {
        row[schema_keys[0]]: row[schema_keys[1]] for row in data
    }
