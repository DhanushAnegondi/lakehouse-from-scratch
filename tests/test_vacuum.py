import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from lakelog.actions import Protocol, Version, wall_ms
from lakelog.errors import NotFound, UnsupportedProtocol
from lakelog.store import TMP, LocalStore, MemoryStore
from lakelog.table import Table
from tests.builders import Clock, ordered, put_commit
from tests.builders import commit as build_commit
from tests.checkpoints import SCHEMA, Requests, batch
from tests.pipeline import HOUR, data_keys

DAY = 24 * HOUR
ORPHAN = "data/orphan.parquet"


def added(table: Table, i: int) -> str:
    before = set(table.snapshot().files)
    table.append(batch(i))
    [path] = set(table.snapshot().files) - before
    return path


def reasons(found: list[tuple[str, str]]) -> set[tuple[str, str]]:
    return {(key.removeprefix("t/"), reason) for key, reason in found}


def aged() -> tuple[MemoryStore, Table, Clock, list[str]]:
    clock = Clock(500)
    store = MemoryStore(clock=clock)
    table = Table.create(store, "t", SCHEMA, clock=clock)
    clock.now = 1000
    f1 = added(table, 1)
    clock.now = 2000
    f2 = added(table, 2)
    clock.now = 3000
    assert table.compact() == 3
    [f3] = table.snapshot().files
    clock.now = 3500
    store.put(f"t/{ORPHAN}", b"a crashed writer's file")
    return store, table, clock, [f1, f2, f3]


def test_vacuum_ages_tombstones_by_removal_and_orphans_by_mtime() -> None:
    store, table, clock, (f1, f2, f3) = aged()
    every = {f1, f2, f3, ORPHAN}
    clock.now = 3500 + DAY + 1
    assert reasons(table.vacuum(retention_ms=DAY, dry_run=True)) == {
        (f1, "tombstoned"),
        (f2, "tombstoned"),
        (ORPHAN, "orphan"),
    }
    assert data_keys(store, "t") == every
    clock.now = 3000 + DAY - 1
    assert table.vacuum(retention_ms=DAY) == []
    assert data_keys(store, "t") == every
    clock.now = 3000 + DAY + 1
    assert reasons(table.vacuum(retention_ms=DAY)) == {(f1, "tombstoned"), (f2, "tombstoned")}
    assert data_keys(store, "t") == {f3, ORPHAN}
    clock.now = 3500 + DAY + 1
    assert reasons(table.vacuum(retention_ms=DAY)) == {(ORPHAN, "orphan")}
    assert data_keys(store, "t") == {f3}
    assert table.vacuum(retention_ms=DAY) == []
    assert sorted(table.scan().column("id").to_pylist()) == [1, 2]


def test_vacuum_refuses_a_table_with_a_newer_writer_version_and_deletes_nothing() -> None:
    store, table, clock, (f1, f2, f3) = aged()
    put_commit(store, "t", 4, build_commit(3001, Protocol(1, 3)))
    clock.now = 3500 + DAY + 1
    with pytest.raises(UnsupportedProtocol):
        table.vacuum(retention_ms=DAY)
    assert data_keys(store, "t") == {f1, f2, f3, ORPHAN}


def test_reading_a_version_whose_files_vacuum_removed_names_the_version_and_the_retention() -> None:
    _, table, clock, _ = aged()
    clock.now = 3000 + DAY + 1
    table.vacuum(retention_ms=DAY)
    with pytest.raises(NotFound, match=r"version 2 .*retention"):
        table.scan(Version(2))
    assert sorted(table.scan().column("id").to_pylist()) == [1, 2]


def test_vacuum_refuses_a_retention_under_an_hour_before_listing() -> None:
    store, table, clock, (f1, f2, _) = aged()
    counted = table.store = Requests(store)
    with pytest.raises(ValueError):
        table.vacuum(retention_ms=HOUR - 1)
    assert counted.calls == []
    table.store = store
    clock.now = 3500 + HOUR + 1
    assert reasons(table.vacuum(retention_ms=HOUR)) == {
        (f1, "tombstoned"),
        (f2, "tombstoned"),
        (ORPHAN, "orphan"),
    }


def test_vacuum_keeps_every_file_visible_inside_retention() -> None:
    clock = Clock(500)
    store = MemoryStore(clock=clock)
    table = Table.create(store, "t", SCHEMA, clock=clock)
    for now, step in [(1000, 1), (2000, 2), (3000, 0), (4000, 4), (5000, 5), (6000, 0), (7000, -4)]:
        clock.now = now
        if step > 0:
            table.append(batch(step))
        elif step == 0:
            assert table.compact() is not None
        else:
            assert table.delete_where([("id", "==", -step)]) is not None
    clock.now = 4500 + HOUR
    moments = [4500, *(info.timestamp_ms for _, info in table.history() if info.timestamp_ms >= 4500)]
    assert len(moments) == 4

    def scans() -> list[list[dict[str, object]]]:
        return [ordered(table.scan(as_of=t).to_pylist()) for t in moments]

    before = scans()
    assert table.vacuum(retention_ms=HOUR)
    assert scans() == before


class HoldsTheClaim(MemoryStore):
    def __init__(self, clock: Clock) -> None:
        super().__init__(clock=clock)
        self.armed = False
        self.reached, self.release = threading.Event(), threading.Event()

    def put_if_absent(self, key: str, data: bytes) -> None:
        if self.armed:
            self.armed = False
            self.reached.set()
            assert self.release.wait(10)
        super().put_if_absent(key, data)


def test_vacuum_concurrent_with_ingest_keeps_the_in_flight_file() -> None:
    clock = Clock(1000)
    store = HoldsTheClaim(clock)
    table = Table.create(store, "t", SCHEMA, clock=clock)
    table.append(batch(1))
    clock.now = 1000 + 2 * HOUR
    store.armed = True
    with ThreadPoolExecutor(1) as pool:
        writer = pool.submit(Table.open(store, "t", clock=clock).append, batch(2))
        assert store.reached.wait(10)
        assert table.vacuum(retention_ms=HOUR) == []
        store.release.set()
        assert writer.result(timeout=10) == 2
    assert sorted(Table.open(store, "t").scan().column("id").to_pylist()) == [1, 2]


def test_two_concurrent_vacuums_converge(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    table = Table.create(store, "t", SCHEMA)
    small = [added(table, i) for i in range(3)]
    assert table.compact() is not None
    store.put(f"t/{ORPHAN}", b"a crashed writer's file")
    later = Clock(wall_ms() + 2 * HOUR)
    start = threading.Barrier(2, timeout=10)

    def vacuum(handle: Table) -> list[tuple[str, str]]:
        start.wait()
        return handle.vacuum(retention_ms=HOUR)

    with ThreadPoolExecutor(2) as pool:
        runs = [pool.submit(vacuum, Table.open(store, "t", clock=later)) for _ in range(2)]
        found = [f.result(timeout=30) for f in runs]
    assert reasons(found[0] + found[1]) == {(p, "tombstoned") for p in small} | {(ORPHAN, "orphan")}
    assert data_keys(store, "t") == set(Table.open(store, "t").snapshot().files)
    assert Table.open(store, "t", clock=later).vacuum(retention_ms=HOUR) == []
    assert sorted(Table.open(store, "t").scan().column("id").to_pylist()) == [0, 1, 2]


def test_a_memory_store_stamps_objects_with_its_own_clock() -> None:
    clock = Clock(1234)
    store = MemoryStore(clock=clock)
    store.put("t/data/a", b"a")
    clock.now = 5678
    store.put_if_absent("t/data/b", b"b")
    assert [(o.key, o.mtime_ms) for o in store.list("t/data/")] == [("t/data/a", 1234), ("t/data/b", 5678)]


def test_sweep_temp_deletes_only_temp_files_older_than_the_cutoff(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    store.put("t/data/kept", b"live")
    temp = tmp_path / TMP
    temp.mkdir(exist_ok=True)
    for name, age_s in [("old", 7200), ("fresh", 0)]:
        (temp / name).write_bytes(b"torn")
        stamp = time.time() - age_s
        os.utime(temp / name, (stamp, stamp))
    cutoff = wall_ms() - HOUR
    store.sweep_temp(cutoff, dry_run=True)
    assert sorted(p.name for p in temp.iterdir()) == ["fresh", "old"]
    store.sweep_temp(cutoff, dry_run=False)
    assert sorted(p.name for p in temp.iterdir()) == ["fresh"]
    assert store.get("t/data/kept") == b"live"
