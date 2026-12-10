import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import Add, Protocol, Txn, Version
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import CorruptTable, NotFound, UnsupportedProtocol
from lakelog.log import load_snapshot, read_checkpoint
from lakelog.store import LocalStore, MemoryStore
from lakelog.table import Table
from tests.builders import Clock, log_key, put_commit
from tests.builders import commit as build_commit
from tests.checkpoints import (
    SCHEMA,
    FailsPut,
    Requests,
    batch,
    checkpointed,
    ckpt_key,
    folded,
    grown,
    only,
    pointer,
    pointer_key,
    read_raw,
    replayed,
    rows_of,
    warnings,
)


@pytest.fixture(autouse=True)
def capture_checkpoint_logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.checkpoint")


def rows(data: bytes) -> list[dict[str, object]]:
    return list(pq.read_table(pa.BufferReader(data)).to_pylist())


def test_a_checkpoint_holds_the_header_protocol_and_adds_of_its_version_and_moves_the_pointer() -> None:
    store = MemoryStore()
    grown(store, 25)
    assert checkpointed(store) == [10, 20]
    assert pointer(store) == {"version": 20}
    found = rows(store.get(ckpt_key("t", 20)))
    assert only(found, "header") == {
        "version": 20,
        "timestamp_ms": 1020,
        "commit_id": read_raw(store, "t", 20).info.commit_id,
        "adds": 20,
        "txns": 0,
        "tombstones": 0,
    }
    assert only(found, "protocol") == {"min_reader_version": 1, "min_writer_version": 1}
    assert [r["add"]["path"] for r in rows_of(found, "add")] == sorted(replayed(store, "t", 20).files)


def test_a_checkpoint_after_a_delete_and_a_txn_append_holds_the_txn_and_the_tombstone() -> None:
    store = MemoryStore()
    table = grown(store, 8)
    assert table.append(batch(100), Txn("ingest", 7, "cursor-7")) == 9
    assert table.delete_where([("id", "==", 3)]) == 10
    assert checkpointed(store) == []
    assert table.checkpoint() == 10
    assert checkpointed(store) == [10]
    found = rows(store.get(ckpt_key("t", 10)))
    assert [r["txn"] for r in rows_of(found, "txn")] == [
        {"app_id": "ingest", "version": 7, "cursor": "cursor-7"}
    ]
    [tombstone] = [r["tombstone"] for r in rows_of(found, "tombstone")]
    assert tombstone["removed_ms"] == 1010
    assert load_snapshot(store, "t", Version(10)) == replayed(store, "t", 10)


def test_bare_commit_calls_never_checkpoint() -> None:
    store = MemoryStore()
    Table.create(store, "t", batch(0).schema, clock=Clock(1000))
    for i in range(12):
        read = load_snapshot(store, "t")
        commit(store, "t", Transaction(read, (Add(f"data/{i}", 1),), "append"), Clock(1000))
    assert checkpointed(store) == []
    with pytest.raises(NotFound):
        store.get(pointer_key("t"))


def test_a_failing_pointer_put_leaves_a_checkpoint_that_pinned_reads_find_by_listing() -> None:
    inner = MemoryStore()
    table = grown(inner, 9)
    table.append(batch(9))
    table.store = FailsPut(inner, "_last_checkpoint")
    with pytest.raises(OSError):
        table.checkpoint()
    assert checkpointed(inner) == [10]
    with pytest.raises(NotFound):
        inner.get(pointer_key("t"))
    table.store = inner
    table.append(batch(10))
    table.append(batch(11))
    counted = Requests(inner)
    assert load_snapshot(counted, "t", Version(12)) == replayed(inner, "t", 12)
    expected = [pointer_key("t"), ckpt_key("t", 10), *(log_key("t", v) for v in (10, 11, 12))]
    assert sorted(counted.gets()) == sorted(expected)
    assert counted.lists() == 1


def test_an_explicit_checkpoint_at_a_non_multiple_moves_the_pointer_there() -> None:
    store = MemoryStore()
    table = grown(store, 25)
    assert table.checkpoint() == 25
    assert pointer(store) == {"version": 25}
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert sorted(counted.gets()) == sorted(
        [pointer_key("t"), ckpt_key("t", 25), log_key("t", 25), log_key("t", 26)]
    )


def test_an_explicit_checkpoint_refuses_a_table_with_a_newer_writer_version() -> None:
    store = MemoryStore()
    grown(store, 12)
    put_commit(store, "t", 13, build_commit(2000, Protocol(1, 3)))
    with pytest.raises(UnsupportedProtocol):
        Table.open(store, "t").checkpoint()
    assert checkpointed(store) == [10]
    assert pointer(store) == {"version": 10}


def test_an_explicit_checkpoint_raises_when_its_put_fails() -> None:
    inner = MemoryStore()
    grown(inner, 5)
    with pytest.raises(OSError):
        Table.open(FailsPut(inner, ".checkpoint.parquet"), "t").checkpoint()


def reset_behind(store: MemoryStore) -> Table:
    stale = grown(store, 3)
    for o in store.list("t/_log/"):
        store.delete(o.key)
    fresh = Table.create(store, "t", SCHEMA, clock=Clock(2000))
    for i in range(7):
        fresh.append(batch(100 + i))
    return stale


def test_a_handle_that_outlived_a_table_reset_appends_without_checkpointing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = MemoryStore()
    stale = reset_behind(store)
    assert [stale.append(batch(200 + i)) for i in range(3)] == [8, 9, 10]
    assert checkpointed(store) == []
    assert warnings(caplog) == []
    assert load_snapshot(store, "t") == replayed(store, "t", 10)
    # Its private cache stays mixed (no hook drops it now), but nothing it publishes is: D-029 closed.
    assert stale.checkpoint() == 10
    assert read_checkpoint(store, "t", Version(10)) == replayed(store, "t", 10)


def test_a_checkpoint_from_a_handle_that_outlived_a_table_reset_is_of_the_table_in_the_store() -> None:
    store = MemoryStore()
    stale = reset_behind(store)
    assert stale.checkpoint() == 7
    assert checkpointed(store) == [7]
    assert load_snapshot(store, "t") == replayed(store, "t", 7)


def test_a_checkpoint_from_a_handle_ahead_of_a_reset_table_is_of_the_table_in_the_store() -> None:
    store = MemoryStore()
    stale = grown(store, 12)
    for o in store.list("t/_log/"):
        store.delete(o.key)
    fresh = Table.create(store, "t", SCHEMA, clock=Clock(2000))
    fresh.append(batch(100))
    assert stale.checkpoint() == 1
    assert load_snapshot(store, "t") == replayed(store, "t", 1)


class ServesStale(Requests):
    def __init__(self, inner: MemoryStore, key: str, data: bytes) -> None:
        super().__init__(inner)
        self.key, self.data = key, data

    def get(self, key: str) -> bytes:
        return self.data if key == self.key else super().get(key)


def test_a_stale_get_never_publishes_the_old_tables_state_under_the_reset_path() -> None:
    store = MemoryStore()
    grown(store, 10)
    old_ten = store.get(log_key("t", 10))
    for o in store.list("t/_log/"):
        if o.key.endswith(".json"):
            store.delete(o.key)
    fresh = Table.create(store, "t", SCHEMA, clock=Clock(2000))
    for i in range(12):
        fresh.append(batch(100 + i))
    # A proxy still serves the old commit 10, so the old checkpoint 10 validates and anchors the load (L-011).
    with pytest.raises(CorruptTable):
        Table.open(ServesStale(store, log_key("t", 10), old_ten), "t").checkpoint()
    assert checkpointed(store) == [10]
    assert pointer(store) == {"version": 10}


def test_the_next_checkpoint_supersedes_a_corrupt_pointed_one(caplog: pytest.LogCaptureFixture) -> None:
    store = MemoryStore()
    table = grown(store, 20)
    store.put(ckpt_key("t", 20), store.get(ckpt_key("t", 20))[:100])
    table.append(batch(20))
    assert Table.open(store, "t").checkpoint() == 21
    caplog.clear()
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 21)
    assert sorted(counted.gets()) == sorted(
        [pointer_key("t"), ckpt_key("t", 21), log_key("t", 21), log_key("t", 22)]
    )
    assert warnings(caplog) == []


@pytest.mark.parametrize("damage", ["corrupt", "missing"])
def test_a_checkpoint_repairs_the_pointed_one_when_it_does_not_load(damage: str) -> None:
    store = MemoryStore()
    table = grown(store, 20)
    if damage == "corrupt":
        store.put(ckpt_key("t", 20), b"corrupt")
    else:
        store.delete(ckpt_key("t", 20))
    assert table.checkpoint() == 20
    assert read_checkpoint(store, "t", Version(20)) == replayed(store, "t", 20)


@pytest.mark.timeout(60)
def test_concurrent_checkpointers_of_one_version_write_equal_bytes(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    grown(store, 25)
    start = threading.Barrier(8, timeout=10)

    def checkpointer() -> Version:
        table = Table.open(store, "t")
        start.wait()
        return table.checkpoint()

    with ThreadPoolExecutor(8) as pool:
        assert [f.result(timeout=30) for f in [pool.submit(checkpointer) for _ in range(8)]] == [25] * 8
    raced = store.get(ckpt_key("t", 25))
    assert Table.open(store, "t").checkpoint() == 25
    assert store.get(ckpt_key("t", 25)) == raced
    assert load_snapshot(store, "t") == replayed(store, "t", 25)


@pytest.mark.timeout(60)
def test_checkpointers_racing_a_committer_leave_every_version_loading_exactly(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    committer = grown(store, 15)
    done = threading.Event()

    def checkpointer() -> None:
        table = Table.open(store, "t")
        for _ in range(50):
            if done.is_set():
                return
            table.checkpoint()

    with ThreadPoolExecutor(4) as pool:
        racers = [pool.submit(checkpointer) for _ in range(4)]
        for i in range(15, 30):
            committer.append(batch(i))
        done.set()
        for f in racers:
            f.result(timeout=30)
    assert 10 in checkpointed(store)
    reference = folded(store, "t", 30)
    assert [load_snapshot(store, "t", Version(v)) for v in range(31)] == reference
    assert load_snapshot(store, "t") == reference[30]


def test_no_table_write_checkpoints() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA, clock=Clock(1000))
    for i in range(23):
        table.append(batch(i))
    assert table.append(batch(23), Txn("ingest", 1, "c1")) == 24
    assert table.delete_where([("id", "==", 3)]) == 25
    assert checkpointed(store) == []
    with pytest.raises(NotFound):
        store.get(pointer_key("t"))


def test_checkpoint_comes_from_a_cold_load() -> None:
    store = MemoryStore()
    cached = grown(store, 5)
    assert cached.snapshot().version == 5
    for v in (3, 4, 5):
        store.delete(log_key("t", v))
    for v in (3, 4, 5, 6):
        put_commit(store, "t", v, build_commit(2000 + v, Add(f"data/rewritten{v}", 1)))
    assert cached.checkpoint() == 6
    assert read_checkpoint(store, "t", Version(6)) == replayed(store, "t", 6)
    assert pointer(store) == {"version": 6}
    counted = cached.store = Requests(store)
    assert cached.checkpoint() == 6
    assert [op for op, _ in counted.calls if op.startswith("put")] == []
