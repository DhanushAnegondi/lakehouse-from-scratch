import json
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from lakelog.actions import schema_to_arrow
from lakelog.stats import Filter, file_stats, may_match, resolve
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import arrow_filter, f, ordered

pytestmark = pytest.mark.timeout(600)

FIELDS = (
    f(1, "s", (f(2, "a", "int64"), f(3, "b", "string"))),
    f(4, "n", "int64"),
    f(5, "t", "string"),
    f(6, "flag", "bool"),
)
SCHEMA = schema_to_arrow(FIELDS)
LEAVES = {"s.a": "int64", "s.b": "string", "n": "int64", "t": "string", "flag": "bool"}
LEAF_IDS = {"s.a": "2", "s.b": "3", "n": "4", "t": "5", "flag": "6"}
SPECIAL = [
    "a" * 31 + "\ud7ff" + "x",
    "a" * 31 + "\ud7ff",
    "a" * 32,
    "a" * 33,
    "a" * 31 + "\U0010ffff" + "b",
    "\U0010ffff" * 33,
    "\U0010ffff" * 32,
    "\ue000",
    "\U0001f600" * 40,
    "",
]

ints = st.one_of(st.integers(-3, 3), st.integers(-(2**63), 2**63 - 1))
texts = st.one_of(
    st.sampled_from(SPECIAL),
    st.text(st.characters(exclude_categories=["Cs"]), max_size=40),
    st.text(st.characters(exclude_categories=["Cs"]), min_size=31, max_size=40),
    st.text(st.sampled_from("a\ud7ff\ue000\U0010ffff"), min_size=30, max_size=36),
)
VALUES: dict[str, st.SearchStrategy[Any]] = {"int64": ints, "string": texts, "bool": st.booleans()}


@st.composite
def tables(draw: st.DrawFn) -> pa.Table:
    size = draw(st.integers(1, 12))

    def column(kind: str) -> list[Any]:
        return draw(st.lists(st.none() | VALUES[kind], min_size=size, max_size=size))

    hidden = draw(st.lists(st.booleans(), min_size=size, max_size=size))
    s = pa.StructArray.from_arrays(
        [pa.array(column("int64"), pa.int64()), pa.array(column("string"), pa.string())],
        fields=list(SCHEMA.field("s").type),
        mask=pa.array(hidden),
    )
    data = pa.Table.from_arrays(
        [
            s,
            pa.array(column("int64"), pa.int64()),
            pa.array(column("string"), pa.string()),
            pa.array(column("bool"), pa.bool_()),
        ],
        schema=SCHEMA,
    )
    if size > 1 and draw(st.booleans()):
        data = data.slice(1)
    if data.num_rows > 1 and draw(st.booleans()):
        cut = draw(st.integers(1, data.num_rows - 1))
        data = pa.concat_tables([data.slice(0, cut), data.slice(cut)])
    return data


def column_values(data: pa.Table, path: str) -> list[Any]:
    head, *rest = path.split(".")
    column = data.column(head).combine_chunks()
    for name in rest:
        column = column.field(name)
    return [v for v in column.to_pylist() if v is not None]


def draw_filter(draw: st.DrawFn, data: pa.Table) -> Filter:
    terms: list[Any] = []
    for _ in range(draw(st.integers(1, 2))):
        path = draw(st.sampled_from(sorted(LEAVES)))
        kind = LEAVES[path]
        present = sorted(column_values(data, path))
        from_data = draw(st.booleans())
        edges = st.sampled_from([present[0], present[-1]]) if present else VALUES[kind]
        value = edges | st.sampled_from(present) if present and from_data else VALUES[kind]
        ops = ["==", "!=", "in", "is_null"] + ([] if kind == "bool" else ["<", "<=", ">", ">="])
        op = draw(st.sampled_from(ops))
        if op == "is_null":
            terms.append((path, op, None))
        elif op == "in":
            terms.append((path, op, draw(st.lists(value, min_size=1, max_size=3))))
        else:
            terms.append((path, op, draw(value)))
    return terms


@st.composite
def file_and_filter(draw: st.DrawFn) -> tuple[pa.Table, Filter, int]:
    data = draw(tables())
    return data, draw_filter(draw, data), draw(st.sampled_from([1, 2, 64 * 1024 * 1024]))


@st.composite
def batches_and_filter(draw: st.DrawFn) -> tuple[list[pa.Table], Filter]:
    batches = draw(st.lists(tables(), min_size=1, max_size=4))
    return batches, draw_filter(draw, pa.concat_tables(batches))


def written(data: pa.Table, row_group_size: int) -> pa.Table:
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink, row_group_size=row_group_size)
    return pq.read_table(pa.BufferReader(sink.getvalue()))


LONG = pa.Table.from_pylist(
    [{"s": {"a": 1, "b": "b" * 40}, "n": 1, "t": "a" * 31 + "\ud7ff" + "x", "flag": True}], schema=SCHEMA
)


@settings(max_examples=300, deadline=None)
@example(case=(LONG, [("t", "==", "a" * 31 + "\ud7ff" + "x")], 1))
@example(case=(LONG, [("s.b", ">=", "b" * 40)], 1))
@given(case=file_and_filter())
def test_stats_describe_the_written_bytes_and_never_rule_out_a_file_holding_a_match(
    case: tuple[pa.Table, Filter, int],
) -> None:
    data, filter, row_group_size = case
    stats = file_stats(data, SCHEMA)
    reread = written(data, row_group_size)
    bounds = json.loads(stats)
    assert bounds == json.loads(file_stats(reread, SCHEMA))
    for path, key in LEAF_IDS.items():
        low, high = bounds["min"], bounds["max"]
        assert all(low.get(key, v) <= v <= high.get(key, v) for v in column_values(reread, path)), path
    if reread.filter(arrow_filter(filter)).num_rows:
        assert may_match(stats, resolve(filter, FIELDS))


@settings(max_examples=100, deadline=None)
@given(case=batches_and_filter())
def test_a_pruned_scan_equals_a_full_scan_filtered_in_arrow_and_skips_no_file_with_a_match(
    case: tuple[list[pa.Table], Filter],
) -> None:
    batches, filter = case
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    for data in batches:
        table.append(data)
    full = table.scan()
    assert ordered(table.scan(filter=filter).to_pylist()) == ordered(
        full.filter(arrow_filter(filter)).to_pylist()
    )
    terms = resolve(filter, FIELDS)
    for path, add in table.snapshot().files.items():
        one = pq.read_table(pa.BufferReader(store.get(f"t/{path}")))
        if one.filter(arrow_filter(filter)).num_rows:
            assert may_match(add.stats, terms), path
