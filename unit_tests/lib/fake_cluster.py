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

"""Shared dummy/fake cluster and node implementations for unit tests.

These classes were extracted from test_cluster.py and test_utils_common.py
to break cross-test imports. They provide lightweight stubs of BaseCluster,
BaseScyllaCluster, and BaseNode for tests that don't need real infrastructure.
"""

import logging
import threading
from typing import List

from invoke import Result

from sdcm import sct_config
from sdcm.cluster import BaseCluster, BaseNode, BaseScyllaCluster
from sdcm.utils.distro import Distro


class FakeSstableRemoter:
    """Minimal remoter stub that writes predefined sstable-loader lines to a log file."""

    LINES = [
        "[shard 11] sstables_loader - load_and_stream: started ops_uuid=a2661989-6836-418f-aa67-2c5466499848, process [0-1] out",
        "[shard  2] sstables_loader - Done loading new SSTables for keyspace=keyspace_refresh, table=standard1, load_and_stream=true, "
        "primary_replica_only=false, status=succeeded",
    ]

    def __init__(self, system_log):
        self.system_log = system_log

    def run(self, *args, **kwargs):
        """Append a load_and_stream start line and a successful SSTables load line to the system log."""
        with open(self.system_log, "a", encoding="utf-8") as file:
            file.writelines(f"{line}\n" for line in self.LINES)


class LaggingLogClock:
    """Fake `time` module for `sdcm.wait`, whose local log copy lags the node.

    Lines in `held_back` reach the log only on the next sleep.
    """

    def __init__(self, system_log):
        self.system_log = system_log
        self.now = 0.0
        self.held_back = []

    def time(self):
        """Return the fake current time."""
        return self.now

    def sleep(self, seconds):
        """Advance the clock, then append the held-back lines to the log."""
        self.now += seconds
        with open(self.system_log, "a", encoding="utf-8") as file:
            file.writelines(f"{line}\n" for line in self.held_back)
        self.held_back.clear()


class DummyNode(BaseNode):
    """Lightweight BaseNode stub for unit tests.

    Returns 127.0.0.1 for all addresses and disables background threads.
    Uses FakeSstableRemoter as a fake remoter after init().
    """

    _system_log = None
    is_enterprise = False
    is_product_enterprise = False
    distro = Distro.CENTOS7

    def init(self):
        """Run BaseNode init, then swap the remoter for a FakeSstableRemoter writing to the system log."""
        super().init()
        self.remoter.stop()
        self.remoter = FakeSstableRemoter(self.system_log)

    def do_default_installations(self):
        """No-op: unit tests install nothing on the node."""

    def _set_keep_duration(self, duration_in_hours: int) -> None:
        pass

    def _get_private_ip_address(self) -> str:
        return "127.0.0.1"

    def _get_public_ip_address(self) -> str:
        return "127.0.0.1"

    @property
    def cql_address(self):
        """Return the loopback address."""
        return "127.0.0.1"

    def start_task_threads(self) -> None:
        """No-op: background task threads stay off."""

    @property
    def system_log(self) -> str:
        """Return the path of the node system log."""
        return self._system_log

    @system_log.setter
    def system_log(self, log: str):
        self._system_log = log

    def wait_for_cloud_init(self):
        """No-op: the node has no cloud-init to wait for."""

    def set_hostname(self) -> None:
        """No-op: the hostname stays as is."""

    def configure_remote_logging(self):
        """No-op: remote logging stays unconfigured."""

    def wait_ssh_up(self, verbose=True, timeout=500) -> None:
        """No-op: the node counts as reachable at once."""

    @property
    def is_nonroot_install(self) -> bool:
        """Report a root install."""
        return False

    @property
    def scylla_shards(self):
        """Report zero Scylla shards."""
        return 0

    @property
    def cpu_cores(self) -> int:
        """Report zero CPU cores."""
        return 0

    def jmx_up(self):
        """Report JMX as up."""
        return True

    def db_up(self):
        """Report the database as up."""
        return True


class DummyDbCluster(BaseCluster, BaseScyllaCluster):
    """Lightweight BaseCluster + BaseScyllaCluster stub for unit tests.

    Merged from test_cluster.py and test_utils_common.py versions.
    Accepts an optional params argument; creates a fresh SCTConfiguration when omitted.
    """

    def __init__(self, nodes, params=None):
        self.nodes = nodes
        self.params = params or sct_config.SCTConfiguration()
        self.params["region_name"] = "test_region"
        self.racks_count = 0
        self.added_password_suffix = False
        self.log = logging.getLogger(__name__)
        self.node_type = "scylla-db"
        self.name = "dummy_db_cluster"
        self.vector_store_cluster = None
        # BaseScyllaCluster.__init__ is skipped, and the tester's tearDown stops the KMS key rotation threads
        self.kms_key_rotation_stop_event = threading.Event()
        self.kms_key_rotation_threads = []

    def add_nodes(self, count, ec2_user_data="", dc_idx=0, rack=0, enable_auto_bootstrap=False, instance_type=None):
        """Grow the cluster by repeating its last node count times."""
        for _ in range(count):
            self.nodes += [self.nodes[-1]]

    def wait_for_init(self, *_, node_list=None, verbose=False, timeout=None, **__):
        """No-op: the nodes count as initialized at once."""

    def start_nemesis(self):
        """No-op: no nemesis threads are started."""


class NodetoolDummyNode(BaseNode):
    """Stub node that returns a canned nodetool stdout response."""

    def __init__(self, resp, myregion=None, myname=None, myrack=None, db_up=True):
        self.resp = resp
        self.myregion = myregion
        self.myname = myname
        self.parent_cluster = None
        self.rack = myrack
        self._db_up = db_up

    @property
    def region(self):
        """Return the region given at construction."""
        return self.myregion

    @property
    def name(self):
        """Return the name given at construction."""
        return self.myname

    def run_nodetool(self, *args, **kwargs):
        """Return a successful nodetool Result whose stdout is the canned response."""
        return Result(exited=0, stderr="", stdout=self.resp)

    def db_up(self):
        """Return True if the database is up
        Couldn't be a property, because BaseNode.db_up is a method
        """
        return self._db_up


class DummyScyllaCluster(BaseScyllaCluster, BaseCluster):
    """Stub Scylla cluster backed by NodetoolDummyNode instances."""

    nodes: List["NodetoolDummyNode"]

    def __init__(self, params):
        self.nodes = params
        self.name = "dummy_cluster"
        self.added_password_suffix = False
        self.log = logging.getLogger(self.name)

    def get_ip_to_node_map(self, nodes=None):
        """Returns {ip: node} map for all nodes in cluster to get node by ip"""
        source = nodes if nodes is not None else self.nodes
        return {node.myname: node for node in source}
