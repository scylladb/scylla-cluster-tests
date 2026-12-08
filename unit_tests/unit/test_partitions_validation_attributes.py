"""Tests for PartitionsValidationAttributes partition-range attributes and row counts.

The partition-range attributes are read unconditionally by the delete nemesis
(sdcm/nemesis/monkey/data_operations.py), so they must always be defined - also when
data_validation configures no validated range at all.
"""

from collections import namedtuple
from unittest.mock import MagicMock, patch

import pytest

from sdcm.utils.database_query_utils import PartitionsValidationAttributes

CountRow = namedtuple("CountRow", ["count"])
PkRow = namedtuple("PkRow", ["pk"])


def build_attrs(max_partitions=None, partition_range=None, limit_rows_number=0, tester=None):
    """Build PartitionsValidationAttributes for scylla_bench.test with the given max partitions and range."""
    return PartitionsValidationAttributes(
        tester=tester or MagicMock(),
        table_name="scylla_bench.test",
        primary_key_column="pk",
        limit_rows_number=limit_rows_number,
        max_partitions_in_test_table=max_partitions,
        partition_range_with_data_validation=partition_range,
    )


def test_get_count_pk_rows_query_with_limit_reads_limited_rows():
    """A row limit must bound the read, so the query selects rows with LIMIT and does not use count(*)."""
    attrs = build_attrs()

    query = attrs.get_count_pk_rows_query(key=7, limit_rows_number=20000)

    assert query == "select pk from scylla_bench.test where pk = 7 LIMIT 20000 using timeout 5m"


def test_get_count_pk_rows_query_without_limit_counts_all_rows():
    """Without a row limit, the query counts all rows of the partition with count(*)."""
    attrs = build_attrs()

    query = attrs.get_count_pk_rows_query(key=7)

    assert query == "select count(*) from scylla_bench.test where pk = 7 using timeout 5m"


@pytest.mark.parametrize(
    "ignore_limit,fetched_rows,expected_count",
    [
        pytest.param(False, [PkRow(pk=1)] * 3, 3, id="limited-counts-fetched-rows"),
        pytest.param(True, [CountRow(count=10_000_000)], 10_000_000, id="unlimited-reads-count-column"),
    ],
)
def test_collect_partitions_info_counts_rows_per_partition(tmp_path, ignore_limit, fetched_rows, expected_count):
    """A limited count uses the number of fetched rows, an unlimited count uses the count column."""
    attrs = build_attrs(limit_rows_number=3, tester=MagicMock(logdir=str(tmp_path)))

    with (
        patch("sdcm.utils.database_query_utils.get_partition_keys", return_value=[1, 2]),
        patch("sdcm.utils.database_query_utils.fetch_all_rows", return_value=fetched_rows) as fetch_all_rows,
    ):
        partitions = attrs.collect_partitions_info(ignore_limit_rows_number=ignore_limit)

    assert partitions == {1: expected_count, 2: expected_count}
    statement = fetch_all_rows.call_args.kwargs["statement"]
    assert ("count(*)" in statement) is ignore_limit


def test_partition_range_attributes_default_without_validated_range():
    """Without a validated range, the range is 0-0 and every partition in the table is non-validated."""
    attrs = build_attrs(max_partitions="1000")

    assert attrs.partition_start_range == 0
    assert attrs.partition_end_range == 0
    # No protected range, so the whole table counts as non-validated.
    assert attrs.non_validated_partitions == 1000


def test_partition_range_attributes_default_without_any_data_validation():
    """Without max partitions or a validated range, all range and count attributes are zero."""
    attrs = build_attrs()

    assert attrs.max_partitions_in_test_table is None
    assert attrs.partition_start_range == 0
    assert attrs.partition_end_range == 0
    assert attrs.non_validated_partitions == 0


def test_partition_range_attributes_with_validated_range():
    """A validated range "0-800" of 1000 partitions leaves 200 non-validated partitions."""
    attrs = build_attrs(max_partitions="1000", partition_range="0-800")

    assert attrs.partition_start_range == 0
    assert attrs.partition_end_range == 800
    assert attrs.non_validated_partitions == 200


def test_non_validated_partitions_stays_zero_when_max_partitions_unset():
    """With a validated range but no max partitions, the non-validated count is zero."""
    attrs = build_attrs(partition_range="0-800")

    assert attrs.partition_end_range == 800
    assert attrs.non_validated_partitions == 0


@pytest.mark.parametrize("max_partitions,partition_range", [("400", "0-100"), ("10", "0-5")])
def test_partition_range_attributes_are_always_defined(max_partitions, partition_range):
    """Every combination used by the shipped test-cases must expose all three attributes."""
    attrs = build_attrs(max_partitions=max_partitions, partition_range=partition_range)

    assert attrs.non_validated_partitions == int(max_partitions) - attrs.partition_end_range
