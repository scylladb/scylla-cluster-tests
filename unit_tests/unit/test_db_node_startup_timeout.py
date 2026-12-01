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

"""`wait_for_init_wrap` gives each DB node `db_node_startup_timeout` to start, unless the caller passes a timeout."""

import logging
from unittest.mock import MagicMock

import pytest

from sdcm.cluster import BaseScyllaCluster, wait_for_init_wrap

CONFIGURED_TIMEOUT = 7200


class RecordingScyllaCluster(BaseScyllaCluster):
    """A DB cluster that only records the arguments of `node_startup`."""

    parallel_startup = True

    def update_db_binary(self, node_list=None, start_service=True):
        pass

    def update_db_packages(self, node_list=None, start_service=True):
        pass

    def node_setup(self, node, verbose=False, timeout=3600):
        pass

    def node_startup(self, node, verbose=False, timeout=3600):
        self.startup_kwargs.append({"verbose": verbose, "timeout": timeout})

    def wait_for_nodes_up_and_normal(self, nodes=None, verification_node=None, iterations=60, sleep_time=3, timeout=0):
        pass

    def read_dc_and_rack_names(self, nodes, verification_node):
        pass

    def run_func_parallel(self, func, node_list=None):
        pass

    @wait_for_init_wrap
    def wait_for_init(self, node_list=None, verbose=False, timeout=None, check_node_health=True):
        pass


def recording_scylla_cluster() -> RecordingScyllaCluster:
    """Make the cluster without `BaseScyllaCluster.__init__`, which would create real nodes."""
    cluster = object.__new__(RecordingScyllaCluster)
    cluster.log = logging.getLogger(__name__)
    cluster.nodes = [MagicMock(name="db-node-1"), MagicMock(name="db-node-2")]
    cluster.params = {"db_node_startup_timeout": CONFIGURED_TIMEOUT}
    cluster.startup_kwargs = []
    return cluster


@pytest.mark.parametrize(
    ("init_kwargs", "expected_timeout"),
    [
        pytest.param({}, CONFIGURED_TIMEOUT, id="configured"),
        pytest.param({"timeout": 600}, 600, id="caller-timeout"),
    ],
)
def test_node_startup_gets_the_db_node_startup_timeout(events_function_scope, init_kwargs, expected_timeout):
    cluster = recording_scylla_cluster()

    cluster.wait_for_init(node_list=cluster.nodes, **init_kwargs)

    assert [kwargs["timeout"] for kwargs in cluster.startup_kwargs] == [expected_timeout] * len(cluster.nodes)
