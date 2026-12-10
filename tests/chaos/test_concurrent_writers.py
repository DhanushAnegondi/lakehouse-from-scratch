import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pytest

from lakelog.log import load_snapshot
from lakelog.store import LocalStore, MemoryStore, ObjectStore
from lakelog.table import Table
from tests.chaos.harness import ROOT, SCHEMA, acked, append_in_a_process, minio_store, new_table, race
from tests.chaos.oracle import observe, verify, verify_checkpoints


def make_store(kind: str, tmp_path: Path) -> ObjectStore:
    if kind == "memory":
        return MemoryStore()
    if kind == "local":
        return LocalStore(tmp_path)
    return minio_store()


@pytest.mark.timeout(120)
@pytest.mark.parametrize("kind", ["memory", "local"])
def test_threads_racing_appends_and_deletes_keep_every_invariant(kind: str, tmp_path: Path) -> None:
    store = make_store(kind, tmp_path)
    journal, tables = race(
        new_table(store),
        appenders=4,
        appends_each=25,
        deleters=2,
        deletes_each=5,
        maintainers=1,
        maintain_every_s=0.05,
    )
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 100
    assert acked(journal, "delete")
    latest = load_snapshot(store, ROOT)
    assert acked(journal, "compact") or len(latest.files) < 2
    assert all(t.snapshot() == latest for t in tables)


@pytest.mark.timeout(120)
def test_threads_sharing_one_handle_commit_every_append_once() -> None:
    store = MemoryStore()
    Table.create(store, ROOT, SCHEMA)
    shared = Table.open(store, ROOT)
    journal, _ = race(lambda: shared, appenders=4, appends_each=25, txn_appenders=2)
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 100
    assert load_snapshot(store, ROOT).version == 100
    assert shared.snapshot() == load_snapshot(store, ROOT)


@pytest.mark.timeout(120)
def test_processes_racing_appends_on_local_store_keep_every_invariant(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    Table.create(store, ROOT, SCHEMA)
    jobs = [(str(tmp_path), f"p{w}", 10) for w in range(4)]
    with ProcessPoolExecutor(4, mp_context=multiprocessing.get_context("spawn")) as pool:
        journal = [op for ops in pool.map(append_in_a_process, jobs) for op in ops]
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 40
    assert load_snapshot(store, ROOT).version == 40


SPEC_STORES = [
    pytest.param("local", marks=pytest.mark.timeout(1200)),
    pytest.param("s3", marks=[pytest.mark.integration, pytest.mark.timeout(3600)]),
]


@pytest.mark.chaos
@pytest.mark.parametrize("kind", SPEC_STORES)
def test_sixteen_writers_x_500_commits_every_version_once_no_lost_add(kind: str, tmp_path: Path) -> None:
    store = make_store(kind, tmp_path)
    journal, _ = race(new_table(store), appenders=16, appends_each=500, txn_appenders=8, maintainers=1)
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 8000
    assert acked(journal, "compact")
    assert seen.listed == list(range(8001 + len(acked(journal, "compact"))))
    assert not [op for op in journal if op.outcome == "skipped"]
    txns = load_snapshot(store, ROOT).txns
    assert {app: txns[app].version for app in txns} == {f"a{w}": 499 for w in range(8)}


MIX_STORES = [
    pytest.param("local", marks=pytest.mark.timeout(1200)),
    pytest.param("s3", marks=[pytest.mark.integration, pytest.mark.timeout(1800)]),
]


@pytest.mark.chaos
@pytest.mark.parametrize("kind", MIX_STORES)
def test_conflict_mix_write_serializable_keeps_every_invariant(kind: str, tmp_path: Path) -> None:
    store = make_store(kind, tmp_path)
    journal, _ = race(
        new_table(store), appenders=4, appends_each=100, deleters=2, deletes_each=25, seed=7, maintainers=1
    )
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 400
    assert acked(journal, "delete")


@pytest.mark.chaos
@pytest.mark.parametrize("kind", MIX_STORES)
def test_conflict_mix_serializable_deletes_commit_in_the_quiet_phase(kind: str, tmp_path: Path) -> None:
    store = make_store(kind, tmp_path)
    open_table = new_table(store)
    busy, _ = race(
        open_table,
        appenders=4,
        appends_each=100,
        deleters=2,
        deletes_each=12,
        isolation="serializable",
        seed=11,
        maintainers=1,
    )
    quiet, _ = race(open_table, deleters=2, deletes_each=13, isolation="serializable", seed=23, tag="q")
    seen = observe(store, ROOT)
    verify(seen, busy + quiet)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(busy, "append")) == 400
    assert acked(quiet, "delete")


@pytest.mark.integration
@pytest.mark.timeout(600)
def test_mixed_run_on_minio_keeps_every_invariant() -> None:
    store = minio_store()
    journal, _ = race(
        new_table(store), appenders=8, appends_each=50, deleters=2, deletes_each=10, seed=3, maintainers=1
    )
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert len(acked(journal, "append")) == 400
    assert acked(journal, "delete")
