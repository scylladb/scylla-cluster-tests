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

"""Stand-ins shared by the tests of `LongevityTest.test_custom_time`."""

from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import MagicMock

from longevity_test import LongevityTest


def stress_thread(failed: bool = False, ended: bool = True, results_timeout: float = 10) -> SimpleNamespace:
    """A stand-in for a stress thread: one that already ended, unless `ended` is False.

    A round waits for its `results_futures`, for `results_timeout` seconds at most, and `failed` is what its
    verification finds.
    """
    future = Future()
    if ended:
        future.set_result(None)
    return SimpleNamespace(
        results_futures=[future], failed=failed, results_timeout=results_timeout, stress_cmd="cassandra-stress write"
    )


class StubbedLongevityTest(LongevityTest):
    """A LongevityTest with no cluster: the steps of `test_custom_time` around the stress are mocks.

    `calls` is for the subclasses, to record the steps that they follow.
    """

    def __init__(self, params: dict):  # skip the full ClusterTester.__init__
        self.params = params
        self.calls = []
        self.log = MagicMock()
        self.partitions_attrs = None
        self.validate_large_collections = False
        self.db_cluster = MagicMock()
        self.get_nemesis_class = MagicMock()
        self.download_artifacts_from_s3 = MagicMock()
        self.pre_create_alternator_tables = MagicMock()
        self.run_pre_create_keyspace = MagicMock()
        self.run_pre_create_schema = MagicMock()
        self.kafka_configure = MagicMock()
        self._get_scan_operation_params = MagicMock(return_value=None)
        self._get_tombstone_gc_verification_params = MagicMock(return_value=None)

    def verify_stress_thread(self, thread_pool, error_handler=None):
        """A stress thread passes, unless it is a stand-in that says that it failed, see `stress_thread`."""
        return not getattr(thread_pool, "failed", False)
