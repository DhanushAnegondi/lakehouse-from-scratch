from typing import Any

import pyarrow as pa
import pytest

from lakelog.actions import Add, Txn, encode_commit
from lakelog.errors import VersionExists
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import Clock, log_keys
from tests.builders import commit as build_commit

SCHEMA = pa.schema([("id", pa.string())])


def events(lo: int, hi: int) -> pa.Table:
    return pa.table({"id": pa.array([f"e{i}" for i in range(lo, hi)], pa.string())})


def ids(table: Table) -> list[str]:
    return sorted(table.scan().column("id").to_pylist())


def listing(store: MemoryStore) -> tuple[list[str], list[str]]:
    return log_keys(store, "t"), [o.key for o in store.list("t/data/")]


class UnknownOutcome(MemoryStore):
    armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        super().put_if_absent(key, data)
        if self.armed and "/_log/" in key:
            self.armed = False
            raise ConnectionError("response lost after the commit landed")


class LostAck(MemoryStore):
    armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        super().put_if_absent(key, data)
        if self.armed and "/_log/" in key:
            self.armed = False
            raise VersionExists(key)


class TwinFirst(MemoryStore):
    armed = False

    def put_if_absent(self, key: str, data: bytes) -> None:
        if self.armed and "/_log/" in key:
            self.armed = False
            twin = build_commit(2000, Add("data/twin.parquet", 1), Txn("j", 5))
            super().put_if_absent(key, encode_commit(twin))
        super().put_if_absent(key, data)


def test_replaying_a_batch_twice_leaves_the_table_unchanged() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    assert table.append(events(0, 100), txn=Txn("j", 5)) == 1
    before, scanned = listing(store), ids(table)
    assert table.append(events(0, 100), txn=Txn("j", 5)) is None
    assert listing(store) == before
    assert ids(table) == scanned == sorted(f"e{i}" for i in range(100))


def test_an_older_batch_replayed_after_a_newer_one_is_skipped() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    table.append(events(0, 10), txn=Txn("j", 5))
    before = listing(store)
    assert table.append(events(0, 5), txn=Txn("j", 4)) is None
    assert listing(store) == before


def test_a_replay_through_a_fresh_handle_is_skipped_too() -> None:
    store = MemoryStore()
    Table.create(store, "t", SCHEMA).append(events(0, 10), txn=Txn("j", 5))
    before = listing(store)
    assert Table.open(store, "t").append(events(0, 10), txn=Txn("j", 5)) is None
    assert listing(store) == before


def test_a_commit_whose_outcome_was_unknown_then_retried_commits_once() -> None:
    store = UnknownOutcome()
    table = Table.create(store, "t", SCHEMA)
    store.armed = True
    with pytest.raises(ConnectionError):
        table.append(events(0, 50), txn=Txn("j", 1))
    assert table.append(events(0, 50), txn=Txn("j", 1)) is None
    assert log_keys(store, "t") == [f"t/_log/{v:020d}.json" for v in range(2)]
    assert len(store.list("t/data/")) == 1
    assert ids(table) == sorted(f"e{i}" for i in range(50))


def test_a_lost_ack_returns_the_version_and_a_retry_of_the_batch_is_skipped() -> None:
    store = LostAck()
    table = Table.create(store, "t", SCHEMA)
    store.armed = True
    assert table.append(events(0, 50), txn=Txn("j", 1)) == 1
    assert table.append(events(0, 50), txn=Txn("j", 1)) is None
    assert log_keys(store, "t") == [f"t/_log/{v:020d}.json" for v in range(2)]
    assert ids(table) == sorted(f"e{i}" for i in range(50))


def test_two_apps_are_independent() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    assert table.append(events(0, 10), txn=Txn("j", 5)) == 1
    assert table.append(events(10, 20), txn=Txn("k", 5)) == 2
    assert table.append(events(10, 20), txn=Txn("k", 5)) is None
    assert table.append(events(20, 30), txn=Txn("k", 6)) == 3
    assert table.append(events(30, 40), txn=Txn("j", 6)) == 4
    assert dict(table.snapshot().txns) == {"j": Txn("j", 6), "k": Txn("k", 6)}
    assert ids(table) == sorted(f"e{i}" for i in range(40))


def test_a_quiet_batch_with_zero_rows_still_records_its_txn() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    assert table.append(events(0, 0), txn=Txn("j", 6, "c6")) == 1
    assert table.snapshot().txns["j"] == Txn("j", 6, "c6")
    assert store.list("t/data/") == []
    assert table.append(events(0, 0), txn=Txn("j", 6, "c6")) is None
    assert table.snapshot().version == 1


def test_the_txn_rides_in_the_same_commit_as_the_add() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    table.append(events(0, 3), txn=Txn("j", 1, "c3"))
    [(_, info), *_] = table.history()
    assert info.operation == "append"
    snap = table.snapshot()
    assert snap.version == 1
    assert snap.txns["j"] == Txn("j", 1, "c3")
    assert len(snap.files) == 1


def test_a_recut_batch_skips_and_the_job_resumes_from_the_committed_cursor() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    for n, (lo, hi) in enumerate([(0, 100), (100, 200), (200, 300)], start=1):
        table.append(events(lo, hi), txn=Txn("j", n, f"c{hi}"))
    assert table.append(events(300, 400), txn=Txn("j", 4, "c400")) == 4
    assert table.append(events(300, 380), txn=Txn("j", 4, "c380")) is None
    cursor = table.snapshot().txns["j"].cursor
    assert cursor == "c400"
    resume = int(cursor.removeprefix("c")) if cursor else 0
    table.append(events(resume, 450), txn=Txn("j", 5, "c450"))
    scanned = ids(table)
    assert len(scanned) == len(set(scanned))
    assert scanned == sorted(f"e{i}" for i in range(450))


def test_a_twin_that_commits_the_batch_first_makes_the_rebased_append_skip() -> None:
    store = TwinFirst()
    table = Table.create(store, "t", SCHEMA, clock=Clock(1000))
    store.armed = True
    assert table.append(events(0, 10), txn=Txn("j", 5)) is None
    assert log_keys(store, "t") == [f"t/_log/{v:020d}.json" for v in range(2)]
    assert set(table.snapshot().files) == {"data/twin.parquet"}


def test_append_without_a_txn_never_skips() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    assert table.append(events(0, 5)) == 1
    assert table.append(events(0, 5)) == 2
    assert len(ids(table)) == 10


@pytest.mark.parametrize(
    "fields",
    [("j", 1, [{"offset": 6652847045}]), ("j", 1, 12345), ("j", 1.0), ("j", True), (7, 1)],
    ids=["cursor-list", "cursor-int", "version-float", "version-bool", "app-id-int"],
)
def test_a_txn_no_reader_could_decode_is_refused_and_the_table_stays_writable(
    fields: tuple[Any, ...],
) -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    with pytest.raises(ValueError, match="no reader can decode"):
        table.append(events(0, 5), Txn(*fields))
    assert log_keys(store, "t") == ["t/_log/00000000000000000000.json"]
    assert Table.open(store, "t").append(events(0, 5), Txn("j", 1, "c5")) == 1


class CountingGets(MemoryStore):
    log_gets = 0

    def get(self, key: str) -> bytes:
        if "/_log/" in key:
            self.log_gets += 1
        return super().get(key)


def test_a_handle_appends_without_rereading_the_log_it_already_holds() -> None:
    store = CountingGets()
    table = Table.create(store, "t", SCHEMA)
    for i in range(30):
        table.append(events(i, i + 1))
    store.log_gets = 0
    table.append(events(30, 31))
    assert store.log_gets <= 2
