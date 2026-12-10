import random
from unittest.mock import MagicMock, patch

import pytest
from cassandra import InvalidRequest

from sdcm.exceptions import UnsupportedNemesis
from sdcm.nemesis.utils.indexes import (
    cql_type_references,
    create_materialized_view_for_random_column,
    get_column_names,
    get_random_column_name,
)

COLUMNS = [
    MagicMock(column_name="id", type="int"),
    MagicMock(column_name="username", type="text"),
    MagicMock(column_name="tags", type="list<text>"),
    MagicMock(column_name="scores", type="set<int>"),
    MagicMock(column_name="metadata", type="map<text, text>"),
    MagicMock(column_name="counter_col", type="counter"),
    MagicMock(column_name="duration_col", type="duration"),
]

# The column types that gemini generates for a gemini-1tb-10h schema.
GEMINI_COLUMNS = [
    MagicMock(column_name="col0", type="bigint"),
    MagicMock(column_name="col1", type="frozen<tuple<int, duration>>"),
    MagicMock(column_name="col2", type="frozen<udt_1234>"),
    MagicMock(column_name="col3", type="frozen<map<int, duration>>"),
    MagicMock(column_name="col4", type="frozen<udt_5678>"),
    MagicMock(column_name="col5", type="frozen<list<timeuuid>>"),
]

GEMINI_USER_TYPES = [
    MagicMock(type_name="udt_1234", field_types=["text", "duration"]),
    MagicMock(type_name="udt_5678", field_types=["int", "text"]),
]


def make_session(columns, user_types=()):
    """Return a mocked session that answers the system_schema.columns and system_schema.types queries."""
    session = MagicMock()
    session.execute.side_effect = lambda query: list(user_types if "system_schema.types" in query else columns)
    return session


@pytest.fixture
def mocked_session():
    """Provide a CQL session mock whose schema query returns scalar, collection, counter and duration columns."""
    return make_session(COLUMNS)


def test_get_column_names_no_filters(mocked_session):
    """Without filters every column of the table is returned."""
    result = set(get_column_names(mocked_session, "ks", "cf"))
    expected = {"id", "username", "tags", "scores", "metadata", "counter_col", "duration_col"}
    assert result == expected


def test_get_column_names_filter_collections(mocked_session):
    """filter_out_collections drops list, set and map columns and keeps the rest."""
    result = set(get_column_names(mocked_session, "ks", "cf", filter_out_collections=True))
    excluded = {"tags", "scores", "metadata"}
    included = {"id", "username", "counter_col", "duration_col"}
    assert excluded.isdisjoint(result)
    assert included.issubset(result)


def test_get_column_names_filter_unsupported(mocked_session):
    """filter_out_column_types drops columns of the listed types and keeps the rest."""
    result = set(get_column_names(mocked_session, "ks", "cf", filter_out_column_types=["counter", "duration"]))
    excluded = {"counter_col", "duration_col"}
    included = {"id", "username", "tags", "scores", "metadata"}
    assert excluded.isdisjoint(result)
    assert included.issubset(result)


def test_get_column_names_combined_filters(mocked_session):
    """Both filters together leave only the plain scalar columns."""
    result = set(
        get_column_names(
            mocked_session, "ks", "cf", filter_out_collections=True, filter_out_column_types=["counter", "duration"]
        )
    )
    expected = {"id", "username"}
    assert result == expected


def test_get_random_column_name_with_random_generator_is_reproducible(mocked_session):
    """Two generators with the same seed pick the same columns in the same order, so an index or
    view nemesis replays from nemesis_seed; the picks stay within the table's columns.
    """
    generator_a, generator_b = random.Random(9), random.Random(9)

    picks_a = [get_random_column_name(mocked_session, "ks", "cf", random_generator=generator_a) for _ in range(10)]
    picks_b = [get_random_column_name(mocked_session, "ks", "cf", random_generator=generator_b) for _ in range(10)]

    assert picks_a == picks_b
    assert set(picks_a) <= {"id", "username", "tags", "scores", "metadata", "counter_col", "duration_col"}


def test_get_column_names_filter_type_nested_in_gemini_types():
    """A materialized view cannot use a column that contains a duration in its primary key.
    The filter finds the duration in a tuple, a frozen map and the fields of a user-defined type.
    """
    session = make_session(GEMINI_COLUMNS, GEMINI_USER_TYPES)

    result = get_column_names(
        session, "ks1", "table1", filter_out_collections=True, filter_out_column_types=["duration", "counter"]
    )

    assert result == ["col0", "col4", "col5"]


@pytest.mark.parametrize(
    "cql_type, expected",
    [
        ("duration", True),
        ("int", False),
        ("frozen<list<duration>>", True),
        ('frozen<"MyType">', True),
        ('frozen<"a""b">', True),
        ("frozen<outer_udt>", True),
        ("frozen<looping_udt>", False),
        ("timeuuid", False),
    ],
)
def test_cql_type_references(cql_type, expected):
    """Find duration nested in collections, quoted UDT names and nested UDTs, and stop on a UDT loop."""
    user_types = {
        "MyType": ["duration"],
        'a"b': ["duration"],
        "outer_udt": ["text", "frozen<inner_udt>"],
        "inner_udt": ["frozen<tuple<int, duration>>"],
        "looping_udt": ["frozen<looping_udt>", "int"],
    }

    assert cql_type_references(cql_type, {"duration"}, user_types) is expected


VIEW_KEY_COLUMNS = [
    MagicMock(column_name="col_udt", type="udt_1234"),
    MagicMock(column_name="col_int", type="int"),
]


@pytest.fixture
def mv_session():
    """Provide a CQL session mock whose table has a non-frozen UDT column and an int column."""
    return make_session(VIEW_KEY_COLUMNS)


def test_create_materialized_view_for_random_column_tries_next_column(mv_session):
    """Scylla rejects a non-frozen UDT column as a view key, so the function creates the view on the next column.
    Seed 0 puts the UDT column first.
    """

    def reject_udt(session, ks, cf, view, partition_key, *args, **kwargs):
        if partition_key == ["col_udt"]:
            raise InvalidRequest("Cannot use MultiCell column 'col_udt' in PRIMARY KEY of materialized view")

    with (
        patch("sdcm.nemesis.utils.indexes.create_materialized_view", side_effect=reject_udt) as create_view,
        patch("sdcm.nemesis.utils.indexes.InfoEvent"),
        patch("sdcm.nemesis.utils.indexes.EventsFilter"),
    ):
        column = create_materialized_view_for_random_column(
            mv_session, "ks", "cf", "cf_view", random_generator=random.Random(0)
        )

    assert column == "col_int"
    assert [call.args[4] for call in create_view.call_args_list] == [["col_udt"], ["col_int"]]


def test_create_materialized_view_for_random_column_all_rejected(mv_session):
    """When Scylla rejects every column as a view key, the function tries each one and skips the nemesis."""
    with (
        patch(
            "sdcm.nemesis.utils.indexes.create_materialized_view", side_effect=InvalidRequest("rejected")
        ) as create_view,
        patch("sdcm.nemesis.utils.indexes.InfoEvent"),
        patch("sdcm.nemesis.utils.indexes.EventsFilter"),
        pytest.raises(UnsupportedNemesis, match="rejects every column"),
    ):
        create_materialized_view_for_random_column(mv_session, "ks", "cf", "cf_view", random_generator=random.Random(1))

    assert create_view.call_count == len(VIEW_KEY_COLUMNS)
