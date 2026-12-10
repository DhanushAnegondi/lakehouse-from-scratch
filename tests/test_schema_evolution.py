from collections.abc import Callable
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import Add, Field, Metadata, Protocol, Version, check_evolution, schema_to_arrow
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import Conflict, CorruptTable, SchemaMismatch
from lakelog.log import read_commit
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import FIXTURE_FIELDS, ClaimHook, Clock, f, log_keys, ordered
from tests.conftest import FIXTURE_SCHEMA

Rows = list[dict[str, Any]]


def created(rows: pa.Table, store: MemoryStore | None = None) -> tuple[MemoryStore, Table]:
    store = MemoryStore() if store is None else store
    table = Table.create(store, "wiki", rows.schema, clock=Clock(1000))
    table.append(rows)
    return store, table


def scanned(table: Table, version: int | None = None, **kwargs: Any) -> Rows:
    return ordered(table.scan(None if version is None else Version(version), **kwargs).to_pylist())


def renamed(row: dict[str, Any], **names: str) -> dict[str, Any]:
    return {names.get(k, k): v for k, v in row.items()}


def data_files(store: MemoryStore) -> int:
    return len(store.list("wiki/data/"))


def test_add_column_takes_the_next_field_id_and_old_files_read_it_as_null(rows: pa.Table) -> None:
    _, table = created(rows)
    assert table.add_column("score", pa.int64()) == 2
    meta = table.snapshot().metadata
    assert meta.schema == (*FIXTURE_FIELDS, f(23, "score", "int64"))
    assert meta.next_field_id == 24
    assert table.history()[0][1].operation == "add_column"
    new = rows.slice(0, 3).append_column("score", pa.array([1, 2, 3], pa.int64()))
    assert table.append(new) == 3
    result = table.scan()
    assert result.schema == FIXTURE_SCHEMA.append(pa.field("score", pa.int64()))
    old = [r | {"score": None} for r in rows.to_pylist()]
    assert ordered(result.to_pylist()) == ordered(old + new.to_pylist())
    assert scanned(table, filter=[("score", "is_null", None)]) == ordered(old)
    assert scanned(table, filter=[("score", "==", 2)]) == [rows.to_pylist()[1] | {"score": 2}]


def test_add_column_of_a_struct_numbers_parent_then_children_and_old_rows_hold_a_null_struct(
    rows: pa.Table,
) -> None:
    _, table = created(rows.slice(0, 4))
    geo = pa.struct([("country", pa.string()), ("city", pa.string())])
    table.add_column("geo", geo)
    meta = table.snapshot().metadata
    assert meta.schema == (
        *FIXTURE_FIELDS,
        f(23, "geo", (f(24, "country", "string"), f(25, "city", "string"))),
    )
    assert meta.next_field_id == 26
    assert table.scan().column("geo").to_pylist() == [None] * 4


def test_time_travel_to_before_add_column_shows_the_old_schema(rows: pa.Table) -> None:
    _, table = created(rows)
    table.add_column("score", pa.int64())
    before = table.scan(Version(1))
    assert before.schema == FIXTURE_SCHEMA
    assert ordered(before.to_pylist()) == ordered(rows.to_pylist())


RENAMED_FIELDS = tuple(
    f(10, "site", "string")
    if fd.id == 10
    else f(13, "length", (f(14, "old", "int64"), f(15, "new_len", "int64")))
    if fd.id == 13
    else fd
    for fd in FIXTURE_FIELDS
)


def test_rename_by_id_keeps_old_values_under_new_names_and_time_travel_keeps_old_names(
    rows: pa.Table,
) -> None:
    store, table = created(rows)
    assert table.rename_column("length.new", "new_len") == 2
    assert table.snapshot().protocol == Protocol(1, 2)
    assert table.rename_column("wiki", "site") == 3
    meta = table.snapshot().metadata
    assert (meta.schema, meta.next_field_id) == (RENAMED_FIELDS, 23)
    assert [Protocol(1, 2) in read_commit(store, "wiki", Version(v)).actions for v in (2, 3)] == [True, False]
    assert [info.operation for _, info in table.history()[:2]] == ["rename_column", "rename_column"]
    expected = [
        renamed(r, wiki="site") | {"length": {"old": r["length"]["old"], "new_len": r["length"]["new"]}}
        for r in rows.to_pylist()
    ]
    assert scanned(table) == ordered(expected)
    assert scanned(table, 1) == ordered(rows.to_pylist())
    enwiki = ordered([r for r in rows.to_pylist() if r["wiki"] == "enwiki"])
    assert len(enwiki) == 33
    assert scanned(table, 1, filter=[("wiki", "==", "enwiki")]) == enwiki
    assert scanned(table, filter=[("site", "==", "enwiki")]) == ordered(
        [e for e in expected if e["site"] == "enwiki"]
    )
    assert len(scanned(table, filter=[("length.new_len", ">", 5000)])) == 72
    with pytest.raises(ValueError):
        table.scan(filter=[("wiki", "==", "enwiki")])


def test_append_after_a_rename_takes_the_new_names_and_refuses_the_old_ones(rows: pa.Table) -> None:
    store, table = created(rows.slice(0, 5))
    table.rename_column("wiki", "site")
    files = data_files(store)
    with pytest.raises(SchemaMismatch):
        table.append(rows.slice(5, 2))
    assert data_files(store) == files
    fresh = rows.slice(5, 2).rename_columns(["site" if n == "wiki" else n for n in rows.column_names])
    assert table.append(fresh) == 3
    assert scanned(table) == ordered([renamed(r, wiki="site") for r in rows.slice(0, 7).to_pylist()])


def test_renaming_a_struct_keeps_its_children_and_values(rows: pa.Table) -> None:
    _, table = created(rows.slice(0, 6))
    table.rename_column("length", "size")
    assert table.scan().column("size").to_pylist() == rows.slice(0, 6).column("length").to_pylist()


def test_a_name_freed_by_a_rename_is_reused_by_add_column_under_a_new_id(rows: pa.Table) -> None:
    _, table = created(rows)
    table.rename_column("title", "old_title")
    table.add_column("title", pa.string())
    meta = table.snapshot().metadata
    assert meta.schema[-1] == f(23, "title", "string")
    assert f(9, "old_title", "string") in meta.schema
    assert scanned(table) == ordered(
        [renamed(r, title="old_title") | {"title": None} for r in rows.to_pylist()]
    )


def test_renaming_a_child_keeps_a_null_parent_null() -> None:
    schema = pa.schema([("s", pa.struct([("a", pa.int64()), ("b", pa.string())])), ("x", pa.int64())])
    table = Table.create(MemoryStore(), "t", schema)
    table.append(
        pa.Table.from_pylist([{"s": None, "x": 1}, {"s": {"a": 1, "b": "p"}, "x": 2}], schema=schema)
    )
    table.rename_column("s.a", "aa")
    assert sorted(table.scan().to_pylist(), key=lambda r: r["x"]) == [
        {"s": None, "x": 1},
        {"s": {"aa": 1, "b": "p"}, "x": 2},
    ]


def hand_file(store: MemoryStore, table: Table, data: pa.Table, **write: Any) -> str:
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink, **write)
    body = sink.getvalue().to_pybytes()
    path = f"data/hand-{len(store.list('t/data/'))}.parquet"
    store.put(f"t/{path}", body)
    commit(store, "t", Transaction(table.snapshot(), (Add(path, len(body)),), "append"), Clock(9000))
    return path


A_ONLY = (f(1, "a", "string"),)


def test_an_old_file_of_three_row_groups_reads_an_added_column_as_null() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", pa.schema([("a", pa.string())]))
    old = pa.Table.from_pylist([{"a": "p"}, {"a": "q"}, {"a": None}], schema=schema_to_arrow(A_ONLY))
    path = hand_file(store, table, old, row_group_size=1)
    assert pq.ParquetFile(pa.BufferReader(store.get(f"t/{path}"))).num_row_groups == 3
    table.add_column("b", pa.int64())
    assert table.scan().to_pylist() == [{"a": "p", "b": None}, {"a": "q", "b": None}, {"a": None, "b": None}]


def ided(name: str, type: pa.DataType, id: bytes) -> pa.Field:
    return pa.field(name, type, metadata={b"PARQUET:field_id": id})


A = pa.schema([("a", pa.string())])
UNREADABLE: dict[str, tuple[pa.Schema, pa.Table]] = {
    "column-without-field-id": (A, pa.table({"a": pa.array(["p"], pa.string())})),
    "id-not-in-schema": (
        A,
        pa.Table.from_pylist([{"a": "p", "z": 1}], schema=schema_to_arrow((*A_ONLY, f(9, "z", "int64")))),
    ),
    "same-id-other-type": (
        A,
        pa.Table.from_pylist([{"a": 1}], schema=schema_to_arrow((f(1, "a", "int64"),))),
    ),
    "non-integer-field-id": (A, pa.table([["p"]], schema=pa.schema([ided("a", pa.string(), b"x")]))),
    "duplicate-field-id": (
        A,
        pa.table(
            [["p"], ["q"]], schema=pa.schema([ided("a", pa.string(), b"1"), ided("b", pa.string(), b"1")])
        ),
    ),
    "missing-non-nullable-column": (
        pa.schema([pa.field("a", pa.string(), nullable=False), ("b", pa.string())]),
        pa.table([["q"]], schema=pa.schema([ided("b", pa.string(), b"2")])),
    ),
    "missing-child-of-a-struct": (
        pa.schema([("s", pa.struct([("x", pa.string()), ("y", pa.string())]))]),
        pa.table(
            [pa.array([{"x": "p"}])],
            schema=pa.schema([ided("s", pa.struct([ided("x", pa.string(), b"2")]), b"1")]),
        ),
    ),
}


@pytest.mark.parametrize(("schema", "data"), UNREADABLE.values(), ids=UNREADABLE.keys())
def test_a_live_file_that_does_not_project_onto_the_schema_by_id_raises_corrupt_table(
    schema: pa.Schema, data: pa.Table
) -> None:
    store = MemoryStore()
    table = Table.create(store, "t", schema)
    hand_file(store, table, data)
    with pytest.raises(CorruptTable):
        table.scan()


def test_delete_after_a_rename_rewrites_the_kept_rows_under_the_current_names(rows: pa.Table) -> None:
    store, table = created(rows)
    table.rename_column("wiki", "site")
    table.delete_where([("site", "==", "enwiki")])
    assert scanned(table) == ordered(
        [renamed(r, wiki="site") for r in rows.to_pylist() if r["wiki"] != "enwiki"]
    )
    [path] = table.snapshot().files
    names = pq.read_schema(pa.BufferReader(store.get(f"wiki/{path}"))).names
    assert "site" in names and "wiki" not in names


def test_write_handed_old_nested_names_raises_schema_mismatch_instead_of_null_filling(rows: pa.Table) -> None:
    store, table = created(rows.slice(0, 3))
    table.rename_column("length.new", "new_len")
    files = data_files(store)
    with pytest.raises(SchemaMismatch):
        table._write(rows.slice(0, 3), schema_to_arrow(table.snapshot().metadata.schema))
    assert data_files(store) == files


def test_an_append_with_the_schema_a_stale_handle_read_is_rejected_after_add_column(rows: pa.Table) -> None:
    store, writer = created(rows.slice(0, 3))
    stale = Table.open(store, "wiki")
    stale.snapshot()
    writer.add_column("score", pa.int64())
    before, files = log_keys(store, "wiki"), data_files(store)
    with pytest.raises(SchemaMismatch):
        stale.append(rows.slice(3, 3))
    assert (log_keys(store, "wiki"), data_files(store)) == (before, files)


ADD_REJECTS: dict[str, tuple[str, pa.DataType]] = {
    "empty-name": ("", pa.string()),
    "dotted-name": ("a.b", pa.string()),
    "existing-sibling": ("wiki", pa.string()),
    "float": ("x", pa.float64()),
    "int32": ("x", pa.int32()),
    "timestamp": ("x", pa.timestamp("ms")),
    "list": ("x", pa.list_(pa.int64())),
    "struct-with-float": ("x", pa.struct([("y", pa.float64())])),
    "struct-with-dotted-child": ("x", pa.struct([("y.z", pa.string())])),
    "empty-struct": ("x", pa.struct([])),
}


@pytest.mark.parametrize(("name", "kind"), ADD_REJECTS.values(), ids=ADD_REJECTS.keys())
def test_add_column_rejects_an_unsafe_column_with_value_error_and_commits_nothing(
    rows: pa.Table, name: str, kind: pa.DataType
) -> None:
    store, table = created(rows.slice(0, 2))
    before = log_keys(store, "wiki")
    with pytest.raises(ValueError):
        table.add_column(name, kind)
    assert log_keys(store, "wiki") == before


RENAME_REJECTS: dict[str, tuple[str, str]] = {
    "unknown-column": ("nope", "x"),
    "unknown-child": ("meta.nope", "x"),
    "to-existing-sibling": ("wiki", "title"),
    "to-existing-nested-sibling": ("length.new", "old"),
    "to-empty": ("wiki", ""),
    "to-dotted": ("wiki", "a.b"),
    "nested-to-dotted": ("length.new", "a.b"),
    "to-its-own-name": ("wiki", "wiki"),
    "nested-to-its-own-name": ("length.new", "new"),
}


@pytest.mark.parametrize(("column", "new_name"), RENAME_REJECTS.values(), ids=RENAME_REJECTS.keys())
def test_rename_column_rejects_an_unsafe_rename_with_value_error_and_commits_nothing(
    rows: pa.Table, column: str, new_name: str
) -> None:
    store, table = created(rows.slice(0, 2))
    before = log_keys(store, "wiki")
    with pytest.raises(ValueError):
        table.rename_column(column, new_name)
    assert log_keys(store, "wiki") == before
    assert table.snapshot().protocol == Protocol(1, 1)


CREATE_REJECTS: dict[str, pa.Schema] = {
    "dotted-top": pa.schema([("a.b", pa.int64())]),
    "empty-top": pa.schema([("", pa.int64())]),
    "dotted-nested": pa.schema([("s", pa.struct([("x.y", pa.int64())]))]),
    "empty-nested": pa.schema([("s", pa.struct([("", pa.int64())]))]),
}


@pytest.mark.parametrize("schema", CREATE_REJECTS.values(), ids=CREATE_REJECTS.keys())
def test_create_rejects_an_empty_or_dotted_field_name_and_writes_nothing(schema: pa.Schema) -> None:
    store = MemoryStore()
    with pytest.raises(ValueError):
        Table.create(store, "wiki", schema)
    assert store.list("wiki/") == []


X, Y = f(3, "x", "int64"), f(4, "y", "string")
A, S = f(1, "a", "string"), f(2, "s", (X, Y))
BASE = (A, S)
Evolve = Callable[[str], Metadata]

REJECTED: dict[str, Evolve] = {
    "table-id-changed": lambda t: Metadata("other", BASE, 8),
    "next-field-id-lowered": lambda t: Metadata(t, BASE, 6),
    "top-column-dropped": lambda t: Metadata(t, (S,), 8),
    "nested-column-dropped": lambda t: Metadata(t, (A, f(2, "s", (X,))), 8),
    "moved-into-a-struct": lambda t: Metadata(t, (f(2, "s", (X, Y, A)),), 8),
    "moved-to-the-top": lambda t: Metadata(t, (A, f(2, "s", (Y,)), X), 8),
    "made-required": lambda t: Metadata(t, (Field(1, "a", "string", False), S), 8),
    "leaf-type-changed": lambda t: Metadata(t, (f(1, "a", "int64"), S), 8),
    "struct-became-leaf": lambda t: Metadata(t, (A, f(2, "s", "string")), 8),
    "leaf-became-struct": lambda t: Metadata(t, (f(1, "a", (f(8, "z", "string"),)), S), 9),
    "added-inside-an-old-struct": lambda t: Metadata(t, (A, f(2, "s", (X, Y, f(8, "z", "string")))), 9),
    "new-id-below-old-next": lambda t: Metadata(t, (A, S, f(6, "b", "string")), 8),
    "new-field-required": lambda t: Metadata(t, (A, S, Field(8, "b", "string", False)), 9),
}

ALLOWED: dict[str, Evolve] = {
    "unchanged": lambda t: Metadata(t, BASE, 8),
    "next-field-id-raised": lambda t: Metadata(t, BASE, 20),
    "top-renamed": lambda t: Metadata(t, (f(1, "aa", "string"), S), 8),
    "nested-renamed": lambda t: Metadata(t, (A, f(2, "s", (f(3, "xx", "int64"), Y))), 8),
    "struct-renamed": lambda t: Metadata(t, (A, f(2, "ss", (X, Y))), 8),
    "top-leaf-added": lambda t: Metadata(t, (A, S, f(8, "b", "bool")), 9),
    "top-struct-added": lambda t: Metadata(t, (A, S, f(8, "g", (f(9, "h", "int64"),))), 10),
    "added-above-next": lambda t: Metadata(t, (A, S, f(12, "b", "string")), 13),
    "name-reused-after-rename": lambda t: Metadata(t, (f(1, "old_a", "string"), S, f(8, "a", "string")), 9),
}


def evolvable() -> tuple[MemoryStore, Table]:
    store = MemoryStore()
    schema = pa.schema([("a", pa.string()), ("s", pa.struct([("x", pa.int64()), ("y", pa.string())]))])
    table = Table.create(store, "t", schema, clock=Clock(1000))
    meta = table.snapshot().metadata
    assert meta.schema == BASE
    commit(
        store, "t", Transaction(table.snapshot(), (Metadata(meta.table_id, BASE, 8),), "evolve"), Clock(1000)
    )
    return store, table


@pytest.mark.parametrize("make", REJECTED.values(), ids=REJECTED.keys())
def test_check_evolution_rejects_an_unsafe_schema_change(make: Evolve) -> None:
    with pytest.raises(ValueError):
        check_evolution(Metadata("t", BASE, 8), make("t"))


@pytest.mark.parametrize("make", ALLOWED.values(), ids=ALLOWED.keys())
def test_check_evolution_allows_a_safe_schema_change(make: Evolve) -> None:
    check_evolution(Metadata("t", BASE, 8), make("t"))


@pytest.mark.parametrize("make", REJECTED.values(), ids=REJECTED.keys())
def test_commit_refuses_a_hand_built_unsafe_metadata_and_leaves_the_log_unchanged(make: Evolve) -> None:
    store, table = evolvable()
    read = table.snapshot()
    before = log_keys(store, "t")
    with pytest.raises(ValueError):
        commit(store, "t", Transaction(read, (make(read.metadata.table_id),), "evolve"), Clock(9000))
    assert log_keys(store, "t") == before


@pytest.mark.parametrize("make", ALLOWED.values(), ids=ALLOWED.keys())
def test_commit_lands_a_hand_built_safe_metadata(make: Evolve) -> None:
    store, table = evolvable()
    read = table.snapshot()
    new = make(read.metadata.table_id)
    assert commit(store, "t", Transaction(read, (new,), "evolve"), Clock(9000)) == 2
    assert table.snapshot().metadata == new


def two_handles(rows: pa.Table) -> tuple[ClaimHook, Table, Table]:
    store = ClaimHook()
    _, first = created(rows.slice(0, 10), store)
    second = Table.open(store, "wiki", clock=Clock(1000))
    second.snapshot()
    return store, first, second


def test_add_column_rebases_over_a_concurrent_append(rows: pa.Table) -> None:
    store, first, second = two_handles(rows)
    store.before_next_claim = lambda: first.append(rows.slice(10, 5))
    assert second.add_column("score", pa.int64()) == 3
    assert second.snapshot().metadata.schema[-1] == f(23, "score", "int64")
    assert scanned(second) == ordered([r | {"score": None} for r in rows.slice(0, 15).to_pylist()])


def test_an_append_loses_to_a_concurrent_add_column_with_metadata_changed(rows: pa.Table) -> None:
    store, first, second = two_handles(rows)
    store.before_next_claim = lambda: first.add_column("score", pa.int64())
    with pytest.raises(Conflict) as raised:
        second.append(rows.slice(10, 5))
    assert raised.value.kind == "MetadataChanged"
    assert second.snapshot().version == 2
    assert scanned(second) == ordered([r | {"score": None} for r in rows.slice(0, 10).to_pylist()])


def test_an_append_loses_to_a_concurrent_first_rename_with_protocol_changed(rows: pa.Table) -> None:
    store, first, second = two_handles(rows)
    store.before_next_claim = lambda: first.rename_column("wiki", "site")
    with pytest.raises(Conflict) as raised:
        second.append(rows.slice(10, 5))
    assert raised.value.kind == "ProtocolChanged"
    assert second.snapshot().version == 2


def test_a_delete_loses_to_a_concurrent_add_column_with_metadata_changed(rows: pa.Table) -> None:
    store, first, second = two_handles(rows)
    store.before_next_claim = lambda: first.add_column("score", pa.int64())
    with pytest.raises(Conflict) as raised:
        second.delete_where([("wiki", "==", "commonswiki")])
    assert raised.value.kind == "MetadataChanged"
    assert second.scan().num_rows == 10


def test_the_second_of_two_concurrent_add_columns_loses_its_field_id_claim(rows: pa.Table) -> None:
    store, first, second = two_handles(rows)
    store.before_next_claim = lambda: first.add_column("a1", pa.string())
    with pytest.raises(Conflict) as raised:
        second.add_column("a2", pa.int64())
    assert raised.value.kind == "MetadataChanged"
    meta = second.snapshot().metadata
    assert (meta.schema[-1], meta.next_field_id) == (f(23, "a1", "string"), 24)
