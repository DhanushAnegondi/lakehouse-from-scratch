import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import pytest

from jobs.ingest_wikimedia import SCHEMA, FixtureSource, ingest
from lakelog.actions import wall_ms
from lakelog.errors import Conflict
from lakelog.store import ObjectStore
from lakelog.table import Table
from tests.builders import Clock
from tests.chaos.harness import minio_store
from tests.conftest import FIXTURE_PATH
from tests.pipeline import APP, HOUR, IDS, Event, KillAt, Killed, Ticker, counts, meta_ids, orphans, resent

pytestmark = [pytest.mark.integration, pytest.mark.timeout(300)]


class Throttled:
    def __init__(self, every: int, pause_s: float) -> None:
        self.inner = FixtureSource(FIXTURE_PATH, 1000)
        self.every, self.pause_s = every, pause_s

    def events(self, cursor: str | None) -> Iterator[Event]:
        for i, found in enumerate(self.inner.events(cursor), start=1):
            yield found
            if i % self.every == 0:
                time.sleep(self.pause_s)


def compact_five_times(store: ObjectStore, ingesting: threading.Event) -> tuple[int, int]:
    table = Table.open(store, "t")
    done = conflicts = 0
    while done < 5 and conflicts < 5:
        try:
            version = table.compact()
        except Conflict:
            conflicts += 1
            continue
        if version is not None:
            done += 1
        elif not ingesting.is_set():
            break
        else:
            time.sleep(0.02)
    return done, conflicts


def test_compaction_concurrent_with_ingest_on_minio() -> None:
    store = minio_store()
    Table.create(store, "t", SCHEMA)
    ingesting = threading.Event()
    ingesting.set()

    def run_ingest() -> None:
        try:
            ingest(store, "t", Throttled(15, 0.2), app_id=APP, batch_events=15, clock=Ticker())
        finally:
            ingesting.clear()

    with ThreadPoolExecutor(2) as pool:
        writer = pool.submit(run_ingest)
        keeper = pool.submit(compact_five_times, store, ingesting)
        writer.result(timeout=240)
        assert keeper.result(timeout=240) == (5, 0)
    table = Table.open(store, "t")
    assert table.snapshot().txns[APP].version == 20
    assert meta_ids(table) == IDS
    assert len(table.snapshot().files) < 20


def test_ingest_kill_restart_and_vacuum_on_minio() -> None:
    store = minio_store()
    with pytest.raises(Killed):
        ingest(
            KillAt(store, "t", "after_put", 3),
            "t",
            FixtureSource(FIXTURE_PATH, 1000),
            app_id=APP,
            batch_events=50,
            clock=Ticker(),
        )
    ingest(store, "t", FixtureSource(FIXTURE_PATH, 1000), app_id=APP, batch_events=50, clock=Ticker())
    table = Table.open(store, "t")
    assert meta_ids(table) == IDS
    found = counts(store, "t")
    assert sum(c["n"] - c["dup"] - c["drop"] for c in found) == 300
    assert sum(c["dup"] for c in found) == resent(99)
    [orphan] = orphans(store, "t")
    live = set(table.snapshot().files)
    before = meta_ids(table)
    later = Table.open(store, "t", clock=Clock(wall_ms() + 2 * HOUR))
    assert [(key.removeprefix("t/"), reason) for key, reason in later.vacuum(retention_ms=HOUR)] == [
        (orphan.removeprefix("t/"), "orphan")
    ]
    assert orphans(store, "t") == []
    assert {o.key.removeprefix("t/") for o in store.list("t/data/")} == live
    assert meta_ids(Table.open(store, "t")) == before
