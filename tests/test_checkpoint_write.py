import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from lakelog.actions import Add, Protocol, Txn, Version
from lakelog.commit import RetryPolicy, Transaction, commit
from lakelog.errors import CorruptTable, NotFound, UnsupportedProtocol
from lakelog.log import load_snapshot, read_checkpoint
from lakelog.store import LocalStore, MemoryStore
from lakelog.table import Table
from tests.builders import Clock, Sleeps, log_key, put_commit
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


def test_every_tenth_table_write_checkpoints_and_then_moves_the_pointer() -> None:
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


def test_a_delete_or_a_txn_append_landing_on_a_multiple_also_checkpoints() -> None:
    store = MemoryStore()
    table = grown(store, 8)
    assert table.append(batch(100), Txn("ingest", 7, "cursor-7")) == 9
    assert table.delete_where(pc.field("id") == 3) == 10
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


@pytest.mark.parametrize("error", [OSError, RuntimeError, ValueError])
def test_a_failing_checkpoint_put_never_fails_the_commit_it_follows(
    error: type[Exception], caplog: pytest.LogCaptureFixture
) -> None:
    inner = MemoryStore()
    table = grown(inner, 9)
    table.store = FailsPut(inner, ".checkpoint.parquet", error)
    assert table.append(batch(9)) == 10
    assert read_raw(inner, "t", 10).info.operation == "append"
    with pytest.raises(NotFound):
        inner.get(log_key("t", 11))
    assert checkpointed(inner) == []
    assert "failed" in warnings(caplog)
    assert table.append(batch(10)) == 11


def test_a_failing_pointer_put_leaves_a_checkpoint_that_pinned_reads_use(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inner = MemoryStore()
    table = grown(inner, 9)
    table.store = FailsPut(inner, "_last_checkpoint")
    assert table.append(batch(9)) == 10
    assert "failed" in warnings(caplog)
    assert checkpointed(inner) == [10]
    with pytest.raises(NotFound):
        inner.get(pointer_key("t"))
    table.append(batch(10))
    table.append(batch(11))
    counted = Requests(inner)
    assert load_snapshot(counted, "t", Version(12)) == replayed(inner, "t", 12)
    assert sorted(counted.gets()) == sorted([ckpt_key("t", 10), *(log_key("t", v) for v in (10, 11, 12))])
    assert counted.lists() == 0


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


def test_an_uncontended_checkpointing_append_reads_only_its_own_commit_and_commit_zero() -> None:
    inner = MemoryStore()
    table = grown(inner, 29)
    store = table.store = Requests(inner)
    assert table.append(batch(29)) == 30
    claimed = store.calls.index(("put_if_absent", log_key("t", 30)))
    assert store.calls[claimed + 1 :] == [
        ("get", log_key("t", 30)),
        ("get", log_key("t", 0)),
        ("put", ckpt_key("t", 30)),
        ("put", pointer_key("t")),
    ]


def test_an_explicit_checkpoint_refuses_a_table_with_a_newer_writer_version() -> None:
    store = MemoryStore()
    grown(store, 12)
    put_commit(store, "t", 13, build_commit(2000, Protocol(1, 2)))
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


def test_a_handle_that_outlived_a_table_reset_never_checkpoints_its_mix_of_two_histories(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = MemoryStore()
    stale = reset_behind(store)
    assert [stale.append(batch(200 + i)) for i in range(3)] == [8, 9, 10]
    assert checkpointed(store) == []
    assert warnings(caplog) == ["failed"]
    assert load_snapshot(store, "t") == replayed(store, "t", 10)
    assert stale.snapshot() == replayed(store, "t", 10)


def test_an_explicit_checkpoint_from_a_handle_that_outlived_a_table_reset_raises_and_drops_its_cache() -> (
    None
):
    store = MemoryStore()
    stale = reset_behind(store)
    with pytest.raises(CorruptTable):
        stale.checkpoint()
    assert checkpointed(store) == []
    assert stale.checkpoint() == 7
    assert load_snapshot(store, "t") == replayed(store, "t", 7)


def test_an_explicit_checkpoint_from_a_handle_ahead_of_a_reset_table_raises_and_drops_its_cache() -> None:
    store = MemoryStore()
    stale = grown(store, 12)
    for o in store.list("t/_log/"):
        store.delete(o.key)
    fresh = Table.create(store, "t", SCHEMA, clock=Clock(2000))
    fresh.append(batch(100))
    with pytest.raises(CorruptTable):
        stale.checkpoint()
    assert stale.checkpoint() == 1
    assert load_snapshot(store, "t") == replayed(store, "t", 1)


def test_rewriting_a_corrupt_checkpoint_repairs_it(caplog: pytest.LogCaptureFixture) -> None:
    store = MemoryStore()
    grown(store, 20)
    store.put(ckpt_key("t", 20), store.get(ckpt_key("t", 20))[:100])
    assert Table.open(store, "t").checkpoint() == 20
    caplog.clear()
    counted = Requests(store)
    assert load_snapshot(counted, "t", Version(20)) == replayed(store, "t", 20)
    assert sorted(counted.gets()) == sorted([ckpt_key("t", 20), log_key("t", 20)])
    assert warnings(caplog) == []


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
    assert {10, 20, 30} <= set(checkpointed(store))
    reference = folded(store, "t", 30)
    assert [load_snapshot(store, "t", Version(v)) for v in range(31)] == reference
    assert load_snapshot(store, "t") == reference[30]


class RivalsFirst(Requests):
    def __init__(self, inner: MemoryStore, at: int, rivals: int) -> None:
        super().__init__(inner)
        self.at, self.rivals = at, rivals
        self.armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if self.armed and key == log_key("t", self.at):
            self.armed = False
            rival = Table.open(self.inner, "t", clock=Clock(1000))
            for i in range(self.rivals):
                rival.append(batch(1000 + i))
        super().put_if_absent(key, data)


def test_a_committer_rebased_onto_a_multiple_checkpoints_its_own_commit(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inner = MemoryStore()
    grown(inner, 8)
    store = RivalsFirst(inner, at=9, rivals=1)
    table = Table.open(store, "t", clock=Clock(1000), retry=RetryPolicy(sleep=Sleeps()))
    table.snapshot()
    store.armed = True
    assert table.append(batch(8)) == 10
    assert read_checkpoint(inner, "t", Version(10)) == replayed(inner, "t", 10)
    assert warnings(caplog) == []


def test_a_committer_far_behind_after_rebases_loads_a_pinned_base_for_its_checkpoint() -> None:
    inner = MemoryStore()
    grown(inner, 5)
    store = RivalsFirst(inner, at=6, rivals=24)
    table = Table.open(store, "t", clock=Clock(1000), retry=RetryPolicy(sleep=Sleeps()))
    table.snapshot()
    store.armed = True
    assert table.append(batch(5)) == 30
    claimed = store.calls.index(("put_if_absent", log_key("t", 30)))
    after = store.calls[claimed + 1 :]
    hook_gets = [key for op, key in after if op == "get"]
    assert sorted(hook_gets) == sorted([ckpt_key("t", 20), *(log_key("t", v) for v in (0, *range(20, 31)))])
    assert not [op for op, _ in after if op == "list"]
    assert checkpointed(inner) == [10, 20, 30]
    counted = Requests(inner)
    assert load_snapshot(counted, "t", Version(30)) == replayed(inner, "t", 30)
    assert sorted(counted.gets()) == sorted([ckpt_key("t", 30), log_key("t", 30)])


class RivalsCheckpointThenOneMiss(Requests):
    def __init__(self, inner: MemoryStore) -> None:
        super().__init__(inner)
        self.armed = False
        self.reads_of_8 = 0

    def put_if_absent(self, key: str, data: bytes) -> None:
        if self.armed and key == log_key("t", 6):
            self.armed = False
            rival = Table.open(self.inner, "t", clock=Clock(1000))
            for i in range(4):
                rival.append(batch(1000 + i))
            rival.checkpoint()
        super().put_if_absent(key, data)

    def get(self, key: str) -> bytes:
        if key == log_key("t", 8):
            self.reads_of_8 += 1
            if self.reads_of_8 == 2:  # the rebase reads it; the hook's catch-up misses it once
                raise NotFound(key)
        return super().get(key)


def test_a_hook_whose_catch_up_stops_short_of_its_version_writes_nothing_and_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    inner = MemoryStore()
    grown(inner, 5)
    store = RivalsCheckpointThenOneMiss(inner)
    table = Table.open(store, "t", clock=Clock(1000), retry=RetryPolicy(sleep=Sleeps()))
    table.snapshot()
    store.armed = True
    assert table.append(batch(5)) == 10
    assert checkpointed(inner) == [9]
    assert pointer(inner) == {"version": 9}
    assert warnings(caplog) == ["failed"]
