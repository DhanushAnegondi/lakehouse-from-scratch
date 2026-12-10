import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import Add, Commit, Protocol, Remove, Version, encode_commit
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import CorruptTable, NotFound, SchemaMismatch, UnsupportedProtocol, VersionExists
from lakelog.store import LocalStore, MemoryStore
from lakelog.table import Table
from tests.builders import FIXTURE_FIELDS, Clock, genesis, log_keys, put_commit
from tests.builders import commit as build_commit

BATCHES = [(0, 100), (100, 120), (220, 80)]


class LostAck(MemoryStore):
    armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        super().put_if_absent(key, data)
        if self.armed and "/_log/" in key:
            self.armed = False
            raise VersionExists(key)


class RivalFirst(MemoryStore):
    armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if self.armed and "/_log/" in key:
            self.armed = False
            super().put_if_absent(key, encode_commit(build_commit(2000, Add("data/rival.parquet", 1))))
        super().put_if_absent(key, data)


def by_event_id(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda r: r["meta"]["id"])


def appended(table: Table, rows: pa.Table) -> list[Version]:
    return [table.append(rows.slice(start, length)) for start, length in BATCHES]


def test_a_created_table_is_empty_at_version_zero(rows: pa.Table) -> None:
    table = Table.create(MemoryStore(), "wiki", rows.schema, clock=Clock(1000))
    snap = table.snapshot()
    assert (snap.version, snap.timestamp_ms) == (0, 1000)
    assert dict(snap.files) == {}
    assert snap.protocol == Protocol(1, 1)
    empty = table.scan()
    assert empty.num_rows == 0
    assert empty.schema == rows.schema
    history = table.history()
    assert [(v, info.operation) for v, info in history] == [(0, "create")]


def test_create_numbers_the_fixture_schema_by_field_id(rows: pa.Table) -> None:
    meta = Table.create(MemoryStore(), "wiki", rows.schema).snapshot().metadata
    assert meta.schema == FIXTURE_FIELDS
    assert meta.next_field_id == 23


def test_create_on_an_existing_table_raises_version_exists(rows: pa.Table) -> None:
    store = MemoryStore()
    Table.create(store, "wiki", rows.schema)
    with pytest.raises(VersionExists):
        Table.create(store, "wiki", rows.schema)


def test_create_with_an_unsupported_type_raises_value_error_and_writes_nothing() -> None:
    store = MemoryStore()
    with pytest.raises(ValueError):
        Table.create(store, "wiki", pa.schema([("x", pa.int64()), ("y", pa.float64())]))
    assert store.list("wiki/") == []


def test_create_with_an_empty_struct_raises_value_error_and_writes_nothing() -> None:
    store = MemoryStore()
    with pytest.raises(ValueError):
        Table.create(store, "wiki", pa.schema([("x", pa.int64()), ("s", pa.struct([]))]))
    assert store.list("wiki/") == []


def test_open_of_a_missing_table_raises_not_found() -> None:
    with pytest.raises(NotFound):
        Table.open(MemoryStore(), "wiki")


def test_snapshot_past_the_latest_version_raises_not_found(rows: pa.Table) -> None:
    table = Table.create(MemoryStore(), "wiki", rows.schema)
    with pytest.raises(NotFound):
        table.snapshot(Version(1))


def test_fixture_in_three_batches_on_local_store_reads_back_at_every_version(
    rows: pa.Table, tmp_path: Path
) -> None:
    table = Table.create(LocalStore(tmp_path), "wiki", rows.schema)
    assert appended(table, rows) == [1, 2, 3]

    expected_counts = {0: 0, 1: 100, 2: 220, 3: 300}
    for v, count in expected_counts.items():
        scanned = table.scan(Version(v))
        assert scanned.num_rows == count
        assert by_event_id(scanned.to_pylist()) == by_event_id(rows.slice(0, count).to_pylist())

    history = table.history()
    assert [(v, info.operation) for v, info in history] == [
        (3, "append"),
        (2, "append"),
        (1, "append"),
        (0, "create"),
    ]
    stamps = [info.timestamp_ms for _, info in history]
    assert stamps == sorted(stamps, reverse=True) and len(set(stamps)) == 4

    reopened = Table.open(LocalStore(tmp_path), "wiki")
    assert reopened.snapshot() == table.snapshot()
    assert reopened.history() == history


@pytest.mark.parametrize(("version", "count"), [(3, 300), (2, 220), (1, 100)])
def test_duckdb_reading_the_snapshot_files_counts_the_same_rows(
    rows: pa.Table, tmp_path: Path, version: int, count: int
) -> None:
    table = Table.create(LocalStore(tmp_path), "wiki", rows.schema)
    appended(table, rows)
    files = [str(tmp_path / "wiki" / path) for path in table.snapshot(Version(version)).files]
    with duckdb.connect() as con:
        result = con.execute("select count(*) from read_parquet($files)", {"files": files}).fetchone()
    assert result == (count,)


def test_appended_parquet_footer_carries_nested_field_ids(rows: pa.Table) -> None:
    store = MemoryStore()
    table = Table.create(store, "wiki", rows.schema)
    table.append(rows.slice(0, 10))
    [path] = table.snapshot().files
    assert re.fullmatch(r"data/[0-9a-f]{32}\.parquet", path)
    footer = pq.read_schema(pa.BufferReader(store.get(f"wiki/{path}")))
    assert footer.field("meta").metadata[b"PARQUET:field_id"] == b"1"
    assert footer.field("meta").type.field("offset").metadata[b"PARQUET:field_id"] == b"4"
    assert footer.field("_cursor").metadata[b"PARQUET:field_id"] == b"22"


def other_columns(_: pa.Table) -> pa.Table:
    return pa.table({"x": pa.array([1], pa.int64())})


def missing_column(rows: pa.Table) -> pa.Table:
    return rows.drop_columns(["_cursor"])


def other_type(rows: pa.Table) -> pa.Table:
    return rows.set_column(rows.schema.get_field_index("id"), "id", rows["id"].cast(pa.float64()))


@pytest.mark.parametrize("make_bad", [other_columns, missing_column, other_type])
def test_append_with_the_wrong_schema_raises_schema_mismatch_and_commits_nothing(
    rows: pa.Table, make_bad: Callable[[pa.Table], pa.Table]
) -> None:
    store = MemoryStore()
    table = Table.create(store, "wiki", rows.schema)
    with pytest.raises(SchemaMismatch):
        table.append(make_bad(rows))
    assert table.snapshot().version == 0
    assert store.list("wiki/data/") == []


def test_append_of_zero_rows_commits_a_version_without_a_file(rows: pa.Table) -> None:
    store = MemoryStore()
    table = Table.create(store, "wiki", rows.schema)
    assert table.append(rows.slice(0, 0)) == 1
    assert dict(table.snapshot().files) == {}
    assert store.list("wiki/data/") == []


def test_append_append_remove_then_time_travel_to_each_version(rows: pa.Table) -> None:
    store = MemoryStore()
    clock = Clock(1000)
    table = Table.create(store, "wiki", rows.schema, clock=clock)
    table.append(rows.slice(0, 5))
    [a] = table.snapshot().files
    table.append(rows.slice(5, 5))
    [b] = set(table.snapshot().files) - {a}
    remove_a = Transaction(read=table.snapshot(), actions=(Remove(a),), operation="delete")
    assert commit(store, "wiki", remove_a, clock) == 3

    assert set(table.snapshot(Version(1)).files) == {a}
    assert set(table.snapshot(Version(2)).files) == {a, b}
    assert set(table.snapshot().files) == {b}
    assert set(table.snapshot().tombstones) == {a}
    assert table.scan(Version(1)).num_rows == 5
    assert table.scan().num_rows == 5


def test_an_open_table_sees_commits_made_through_another_handle(rows: pa.Table) -> None:
    store = MemoryStore()
    writer = Table.create(store, "wiki", rows.schema)
    reader = Table.open(store, "wiki")
    writer.append(rows.slice(0, 7))
    assert reader.snapshot().version == 1
    assert reader.scan().num_rows == 7


def test_append_whose_commit_landed_but_whose_ack_was_lost_returns_that_version_once(rows: pa.Table) -> None:
    store = LostAck()
    table = Table.create(store, "wiki", rows.schema)
    store.armed = True
    assert table.append(rows.slice(0, 4)) == 1
    assert log_keys(store, "wiki") == [
        "wiki/_log/00000000000000000000.json",
        "wiki/_log/00000000000000000001.json",
    ]
    assert table.scan().num_rows == 4


def test_append_that_loses_the_version_to_a_rival_rebases_and_commits_at_v2(rows: pa.Table) -> None:
    store = RivalFirst()
    table = Table.create(store, "wiki", rows.schema, clock=Clock(1000))
    store.armed = True
    assert table.append(rows.slice(0, 4)) == 2
    assert log_keys(store, "wiki") == [f"wiki/_log/{v:020d}.json" for v in range(3)]
    [ours] = set(table.snapshot().files) - {"data/rival.parquet"}
    assert set(table.snapshot().files) == {"data/rival.parquet", ours}
    assert len(store.list("wiki/data/")) == 1
    history = table.history()
    assert history[1][1].commit_id == "c2000"
    assert history[0][1].timestamp_ms == 2001


def test_append_refuses_a_table_with_a_newer_writer_version(rows: pa.Table) -> None:
    store = MemoryStore()
    table = Table.create(store, "wiki", rows.schema, clock=Clock(1000))
    put_commit(store, "wiki", 1, build_commit(2000, Protocol(1, 3)))
    assert table.snapshot().protocol == Protocol(1, 3)
    before = log_keys(store, "wiki")
    with pytest.raises(UnsupportedProtocol):
        table.append(rows.slice(0, 4))
    assert log_keys(store, "wiki") == before
    assert store.list("wiki/data/") == []


UNKNOWN_TAG = b'{"domain_metadata":{}}\n'


@pytest.mark.parametrize(
    "log",
    [
        {0: genesis(1000), 1: build_commit(1001), 3: build_commit(1003)},
        {0: genesis(1000), 1: build_commit(999)},
        {0: genesis(1000), 1: build_commit(1000)},
        {0: genesis(1000), 1: encode_commit(build_commit(1001)) + UNKNOWN_TAG},
        {0: genesis(1000), 1: encode_commit(build_commit(1001)) * 2},
        {0: build_commit(1000, Protocol(1, 1), op="create")},
        {
            0: genesis(1000),
            1: encode_commit(build_commit(1001)) + UNKNOWN_TAG,
            2: build_commit(1002, Protocol(2, 2)),
        },
        {0: genesis(1000), 1: build_commit(500), 2: build_commit(1002, Protocol(2, 2))},
    ],
    ids=[
        "gap",
        "timestamp-goes-back",
        "equal-timestamps",
        "unknown-tag-in-v1",
        "second-commit-info-in-v1",
        "v0-without-metadata",
        "unknown-tag-in-v1-then-reader-bump",
        "timestamp-goes-back-then-reader-bump",
    ],
)
def test_history_of_a_log_that_snapshot_rejects_raises_corrupt_table(log: dict[int, Commit | bytes]) -> None:
    store = MemoryStore()
    for version, c in log.items():
        put_commit(store, "wiki", version, c)
    table = Table.open(store, "wiki")
    with pytest.raises(CorruptTable):
        table.snapshot()
    with pytest.raises(CorruptTable):
        table.history()


def test_history_of_a_log_deleted_after_open_raises_not_found_like_snapshot(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    table = Table.create(store, "t", pa.schema([("x", pa.int64())]))
    for info in store.list("t/_log/"):
        store.delete(info.key)
    with pytest.raises(NotFound):
        table.snapshot()
    with pytest.raises(NotFound):
        table.history()
