import json
from typing import Any, cast

import pyarrow as pa
import pyarrow.compute as pc
import pytest

from lakelog.actions import schema_to_arrow
from lakelog.stats import PREFIX, Filter, _upper, expression, file_stats, may_match, resolve
from tests.builders import f

FIELDS = (
    f(1, "s", (f(2, "a", "int64"), f(3, "b", "string"))),
    f(4, "n", "int64"),
    f(5, "flag", "bool"),
    f(6, "empty", "string"),
    f(7, "long", "string"),
)
SCHEMA = schema_to_arrow(FIELDS)
MIN64, MAX64 = -(2**63), 2**63 - 1


def hand_built() -> pa.Table:
    s = pa.StructArray.from_arrays(
        [pa.array([100, -3, 7], pa.int64()), pa.array(["q", "zeta", None], pa.string())],
        fields=list(SCHEMA.field("s").type),
        mask=pa.array([True, False, False]),
    )
    return pa.Table.from_arrays(
        [
            s,
            pa.array([5, None, MIN64], pa.int64()),
            pa.array([True, False, True]),
            pa.array([None, None, None], pa.string()),
            pa.array(["x" * 40, "b", None], pa.string()),
        ],
        schema=SCHEMA,
    )


def stats_of(data: pa.Table) -> Any:
    return json.loads(file_stats(data, SCHEMA))


def one_column(values: list[str | None]) -> pa.Table:
    rows = [{"s": None, "n": None, "flag": None, "empty": None, "long": v} for v in values]
    return pa.Table.from_pylist(rows, schema=SCHEMA)


HAND_BUILT_STATS = {
    "num_records": 3,
    "null_count": {"2": 1, "3": 2, "4": 1, "5": 0, "6": 3, "7": 1},
    "min": {"2": -3, "3": "zeta", "4": MIN64, "5": False, "7": "b"},
    "max": {"2": 7, "3": "zeta", "4": 5, "5": True, "7": "x" * 31 + "y"},
}


def test_file_stats_of_a_hand_built_file_are_exact_per_leaf_id_and_hide_values_under_a_null_parent() -> None:
    assert stats_of(hand_built()) == HAND_BUILT_STATS


def test_file_stats_of_a_sliced_table_count_only_the_rows_in_the_slice() -> None:
    assert stats_of(hand_built().slice(1)) == {
        "num_records": 2,
        "null_count": {"2": 0, "3": 1, "4": 1, "5": 0, "6": 2, "7": 1},
        "min": {"2": -3, "3": "zeta", "4": MIN64, "5": False, "7": "b"},
        "max": {"2": 7, "3": "zeta", "4": MIN64, "5": True, "7": "b"},
    }


def test_file_stats_of_a_multi_chunk_table_equal_those_of_one_chunk() -> None:
    data = hand_built()
    assert stats_of(pa.concat_tables([data.slice(0, 1), data.slice(1, 1), data.slice(2)])) == HAND_BUILT_STATS


def test_a_long_string_min_is_its_prefix_and_its_max_is_the_incremented_prefix() -> None:
    found = stats_of(one_column(["c" * 40, "d"]))
    assert (found["min"]["7"], found["max"]["7"]) == ("c" * PREFIX, "d")
    found = stats_of(one_column(["d", "c" * 40]))
    assert (found["min"]["7"], found["max"]["7"]) == ("c" * PREFIX, "d")
    found = stats_of(one_column(["k" * 40]))
    assert (found["min"]["7"], found["max"]["7"]) == ("k" * 32, "k" * 31 + "l")


def test_a_string_of_exactly_prefix_length_keeps_exact_bounds() -> None:
    found = stats_of(one_column(["e" * 32]))
    assert found["min"]["7"] == found["max"]["7"] == "e" * 32


def test_string_bounds_follow_code_point_order_not_utf16_order() -> None:
    found = stats_of(one_column(["\ufffd", "\U0001f600", "z"]))
    assert (found["min"]["7"], found["max"]["7"]) == ("z", "\U0001f600")


def test_a_string_column_of_only_u10ffff_runs_has_a_min_but_no_max() -> None:
    found = stats_of(one_column(["\U0010ffff" * 40]))
    assert found["min"]["7"] == "\U0010ffff" * 32
    assert "7" not in found["max"]


def test_prefix_is_thirty_two_code_points() -> None:
    assert PREFIX == 32


@pytest.mark.parametrize(
    ("value", "upper"),
    [
        ("abc", "abc"),
        ("a" * 32, "a" * 32),
        ("a" * 33, "a" * 31 + "b"),
        ("a" * 31 + "\ud7ff" + "x", "a" * 31 + "\ue000"),
        ("a" * 31 + "\U0001f600" + "x", "a" * 31 + "\U0001f601"),
        ("a" * 31 + "\U0010ffff" + "zzz", "a" * 30 + "b"),
        ("z" * 31 + "\U0010ffff" * 2, "z" * 30 + "{"),
        ("a" * 30 + "\U0010ffff" * 3, "a" * 29 + "b"),
        ("\U0010ffff" * 33, None),
    ],
    ids=[
        "short-exact",
        "prefix-length-exact",
        "one-over",
        "d7ff-steps-to-e000",
        "non-bmp-tail",
        "10ffff-tail-drops",
        "10ffff-tail-carries-into-z",
        "two-10ffff-tail-drops",
        "all-10ffff",
    ],
)
def test_upper_bound_of_a_string(value: str, upper: str | None) -> None:
    assert _upper(value) == upper


def test_a_truncated_upper_bound_is_above_every_string_sharing_the_prefix() -> None:
    bound = _upper("a" * 31 + "\ud7ff" + "x")
    assert bound is not None
    assert all(bound > "a" * 31 + "\ud7ff" + tail for tail in ["", "x", "\U0010ffff" * 9])


GOOD_FILTERS: list[Filter] = [
    [("s.a", ">", 1)],
    [("n", "in", [1, 2])],
    [("n", "in", (MAX64,))],
    [("n", "==", MIN64)],
    [("empty", "is_null", None)],
    [("flag", "==", True)],
    [("long", "!=", "x"), ("n", "<=", 3)],
]


@pytest.mark.parametrize("filter", GOOD_FILTERS)
def test_resolve_accepts_well_typed_terms_on_leaves(filter: Filter) -> None:
    assert len(resolve(filter, FIELDS)) == len(filter)


BAD_FILTERS: dict[str, Any] = {
    "empty": [],
    "struct-not-leaf": [("s", "==", 1)],
    "unknown-column": [("nope", "==", 1)],
    "unknown-child": [("s.zz", "==", 1)],
    "string-for-int": [("n", "==", "1")],
    "bool-for-int": [("n", "==", True)],
    "float-for-int": [("n", "==", 1.0)],
    "nan": [("n", "==", float("nan"))],
    "above-int64": [("n", "==", 2**63)],
    "below-int64": [("n", "==", -(2**63) - 1)],
    "int-for-bool": [("flag", "==", 1)],
    "none-for-comparison": [("n", "==", None)],
    "none-for-string": [("long", "<", None)],
    "empty-in": [("n", "in", [])],
    "mixed-in": [("n", "in", [1, "2"])],
    "bytes-for-in": [("n", "in", b"\x01")],
    "bytearray-for-in": [("n", "in", bytearray(b"\x01"))],
    "lone-surrogate": [("long", "==", "\ud800")],
    "lone-surrogate-in": [("long", "in", ["a", "\udfff"])],
    "value-for-is-null": [("n", "is_null", 0)],
    "unknown-op": [("n", "like", 1)],
    "expression": pc.field("n") == 1,
}


@pytest.mark.parametrize("filter", BAD_FILTERS.values(), ids=BAD_FILTERS.keys())
def test_resolve_rejects_a_malformed_filter_with_value_error(filter: Any) -> None:
    with pytest.raises(ValueError):
        resolve(cast(Filter, filter), FIELDS)


def kept_rows(filter: Filter) -> list[dict[str, Any]]:
    return cast(list[dict[str, Any]], hand_built().filter(expression(resolve(filter, FIELDS))).to_pylist())


def rows_at(*indices: int) -> list[dict[str, Any]]:
    return cast(list[dict[str, Any]], hand_built().take(pa.array(indices, pa.int64())).to_pylist())


EXPRESSIONS: list[tuple[Filter, tuple[int, ...]]] = [
    ([("s.a", ">", 0)], (2,)),
    ([("s.a", "<", 100)], (1, 2)),
    ([("n", "!=", 5)], (2,)),
    ([("n", "is_null", None)], (1,)),
    ([("s.b", "is_null", None)], (0, 2)),
    ([("flag", "==", True), ("n", "<", 0)], (2,)),
    ([("n", "in", [5, 9])], (0,)),
    ([("long", ">=", "b")], (0, 1)),
    ([("empty", "==", "x")], ()),
]


@pytest.mark.parametrize(("filter", "expected"), EXPRESSIONS)
def test_expression_selects_the_hand_derived_rows_with_sql_null_semantics(
    filter: Filter, expected: tuple[int, ...]
) -> None:
    assert kept_rows(filter) == rows_at(*expected)


MM_FIELDS = (
    f(1, "n", "int64"),
    f(2, "s", "string"),
    f(3, "b", "bool"),
    f(4, "st", (f(5, "x", "int64"),)),
)
RANGE = {
    "num_records": 5,
    "null_count": {"1": 0, "2": 0, "3": 0, "5": 2},
    "min": {"1": 10, "2": "k", "3": False, "5": 3},
    "max": {"1": 20, "2": "k", "3": False, "5": 3},
}
ALL_NULL = {"num_records": 4, "null_count": {"1": 4}, "min": {}, "max": {}}
TRUNCATED = {"num_records": 2, "null_count": {"2": 0}, "min": {"2": "a" * 32}, "max": {"2": "a" * 31 + "b"}}

MAY_MATCH: list[tuple[str, dict[str, Any], Filter, bool]] = [
    ("eq-below-min", RANGE, [("n", "==", 9)], False),
    ("eq-on-min", RANGE, [("n", "==", 10)], True),
    ("eq-inside", RANGE, [("n", "==", 15)], True),
    ("eq-on-max", RANGE, [("n", "==", 20)], True),
    ("eq-above-max", RANGE, [("n", "==", 21)], False),
    ("in-all-outside", RANGE, [("n", "in", [1, 9, 21, 30])], False),
    ("in-one-inside", RANGE, [("n", "in", [1, 15])], True),
    ("ne-range", RANGE, [("n", "!=", 15)], True),
    ("lt-min", RANGE, [("n", "<", 10)], False),
    ("lt-above-min", RANGE, [("n", "<", 11)], True),
    ("le-min", RANGE, [("n", "<=", 10)], True),
    ("le-below-min", RANGE, [("n", "<=", 9)], False),
    ("gt-max", RANGE, [("n", ">", 20)], False),
    ("gt-below-max", RANGE, [("n", ">", 19)], True),
    ("ge-max", RANGE, [("n", ">=", 20)], True),
    ("ge-above-max", RANGE, [("n", ">=", 21)], False),
    ("is-null-no-nulls", RANGE, [("n", "is_null", None)], False),
    ("ne-exact-single-value", RANGE, [("s", "!=", "k")], False),
    ("ne-other-value", RANGE, [("s", "!=", "j")], True),
    ("eq-string-outside", RANGE, [("s", "==", "j")], False),
    ("eq-bool-outside", RANGE, [("b", "==", True)], False),
    ("eq-bool-inside", RANGE, [("b", "==", False)], True),
    ("nested-is-null-with-nulls", RANGE, [("st.x", "is_null", None)], True),
    ("nested-ne-exact", RANGE, [("st.x", "!=", 3)], False),
    ("and-one-term-rules-out", RANGE, [("n", "==", 15), ("s", "==", "j")], False),
    ("and-all-may-match", RANGE, [("n", "==", 15), ("s", "==", "k")], True),
    ("all-null-eq", ALL_NULL, [("n", "==", 1)], False),
    ("all-null-ne", ALL_NULL, [("n", "!=", 1)], False),
    ("all-null-lt", ALL_NULL, [("n", "<", 1)], False),
    ("all-null-ge", ALL_NULL, [("n", ">=", 1)], False),
    ("all-null-in", ALL_NULL, [("n", "in", [1])], False),
    ("all-null-is-null", ALL_NULL, [("n", "is_null", None)], True),
    ("truncated-ne-min", TRUNCATED, [("s", "!=", "a" * 32)], True),
    ("truncated-eq-long-value", TRUNCATED, [("s", "==", "a" * 40)], True),
    ("truncated-eq-above", TRUNCATED, [("s", "==", "b")], False),
    ("truncated-lt-min", TRUNCATED, [("s", "<", "a" * 32)], False),
    ("truncated-gt-max", TRUNCATED, [("s", ">", "a" * 31 + "b")], False),
    ("only-min-gt", {"num_records": 5, "null_count": {"1": 0}, "min": {"1": 10}}, [("n", ">", 99)], True),
    ("only-min-lt", {"num_records": 5, "null_count": {"1": 0}, "min": {"1": 10}}, [("n", "<", 5)], False),
    ("no-null-count-eq", {"num_records": 5, "min": {"1": 10}, "max": {"1": 20}}, [("n", "==", 99)], False),
    (
        "no-null-count-is-null",
        {"num_records": 5, "min": {"1": 10}, "max": {"1": 20}},
        [("n", "is_null", None)],
        True,
    ),
    ("no-num-records", {"null_count": {"1": 5}}, [("n", "==", 1)], True),
    ("text-null-count", {"num_records": 5, "null_count": {"1": "0"}}, [("n", "is_null", None)], True),
    (
        "bool-as-int-bound",
        {"num_records": 5, "null_count": {"1": 0}, "min": {"1": True}},
        [("n", "<", 0)],
        True,
    ),
    (
        "text-as-int-bound",
        {"num_records": 5, "null_count": {"1": 0}, "max": {"1": "20"}},
        [("n", ">", 99)],
        True,
    ),
    (
        "int-as-text-bound",
        {"num_records": 5, "null_count": {"2": 0}, "max": {"2": 5}},
        [("s", ">", "z")],
        True,
    ),
    (
        "id-absent",
        {"num_records": 5, "null_count": {"2": 0}, "min": {"2": "a"}, "max": {"2": "a"}},
        [("n", "==", 1)],
        True,
    ),
    ("empty-object", {}, [("n", "==", 1)], True),
]


@pytest.mark.parametrize(
    ("stats", "filter", "expected"), [c[1:] for c in MAY_MATCH], ids=[c[0] for c in MAY_MATCH]
)
def test_may_match_skips_only_when_one_term_proves_no_row_matches(
    stats: dict[str, Any], filter: Filter, expected: bool
) -> None:
    assert may_match(json.dumps(stats), resolve(filter, MM_FIELDS)) is expected


ANY_TERM: list[Filter] = [
    [("n", "==", 1)],
    [("n", "!=", 1)],
    [("n", "<", 1)],
    [("n", ">=", 1)],
    [("n", "in", [1])],
    [("n", "is_null", None)],
]


@pytest.mark.parametrize(
    "stats",
    [None, "not json", '{"num_records":', "[]", "[" * 200_000],
    ids=["none", "text", "cut", "list", "deep"],
)
@pytest.mark.parametrize("filter", ANY_TERM)
def test_missing_or_unparsable_stats_may_match_every_term(stats: str | None, filter: Filter) -> None:
    assert may_match(stats, resolve(filter, MM_FIELDS)) is True
