import itertools
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from lakelog.actions import Txn, wall_ms
from lakelog.errors import Conflict, VersionExists
from lakelog.log import load_snapshot
from lakelog.stats import Filter
from lakelog.store import LocalStore, ObjectStore
from lakelog.table import HOUR_MS, Table
from tests.builders import log_key
from tests.chaos.faults import KILLED, DroppingProxy, Fault, When, killed, raises, reap, start_writer
from tests.chaos.harness import ROOT, SCHEMA, acked, batch, minio_store, new_table, race, s3_at
from tests.chaos.oracle import Op, observe, verify, verify_checkpoints
from tests.checkpoints import checkpointed, pointer, replayed
from tests.pipeline import data_keys

pytestmark = [pytest.mark.chaos, pytest.mark.timeout(120)]
STORES = ["local", pytest.param("s3", marks=pytest.mark.integration)]
KILL_POINTS = [
    ("local", "before"),
    ("local", "mid"),
    ("local", "after"),
    pytest.param("s3", "before", marks=pytest.mark.integration),
    pytest.param("s3", "after", marks=pytest.mark.integration),
]
SEED = ("seed-0-0", "seed-0-1")
KILLED_ROWS = ("k-0-0", "k-0-1")
SEEDED = Op("seed", "append", "acked", 1, SEED)
UNKNOWN = Op("k", "append", "unknown", rows=KILLED_ROWS)
MINUTE_MS = 60_000
T0 = 1_700_000_000_000


def make_store(kind: str, tmp_path: Path) -> ObjectStore:
    return LocalStore(tmp_path) if kind == "local" else minio_store()


def seeded(store: ObjectStore) -> Table:
    table = new_table(store)()
    assert table.append(batch("seed", 0)) == 1
    return table


def ids(table: Table) -> list[str]:
    return sorted(table.scan().column("id").to_pylist())


def check_log(store: ObjectStore, journal: list[Op], top: int) -> None:
    seen = observe(store, ROOT)
    verify(seen, journal)
    verify_checkpoints(store, ROOT, seen)
    assert seen.listed == list(range(top + 1))


@pytest.mark.parametrize("kind", STORES)
def test_mode_1_sixteen_writers_released_on_one_version_one_put_wins_and_fifteen_get_412_then_land_later(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    Table.create(store, ROOT, SCHEMA)
    gate = threading.Barrier(16, timeout=60)
    taps = [Fault(store, log_key(ROOT, 1), "before", gate.wait) for _ in range(16)]

    def write(w: int) -> Op:
        data = batch(f"w{w}", 0)
        version = Table.open(taps[w], ROOT).append(data)
        return Op(f"w{w}", "append", "acked", version, tuple(data.column("id").to_pylist()))

    with ThreadPoolExecutor(16) as pool:
        journal = list(pool.map(write, range(16)))
    check_log(store, journal, top=16)
    assert sorted(op.version or 0 for op in journal) == list(range(1, 17))
    assert all(tap.fired == 1 for tap in taps)
    claims = [tap.claims() for tap in taps]
    assert Counter(c[0] for c in claims) == {(log_key(ROOT, 1), "ok"): 1, (log_key(ROOT, 1), "412"): 15}
    for op, tap, claim in zip(journal, taps, claims, strict=True):
        assert op.version is not None
        keys = [key for key, _ in claim]
        assert [outcome for _, outcome in claim] == ["412"] * (len(claim) - 1) + ["ok"]
        assert keys == sorted(set(keys))
        assert keys[-1] == log_key(ROOT, op.version)
        assert (op.version > 1) == (len(claim) > 1)
        assert set(keys[:-1]) <= set(tap.gets())


@pytest.mark.parametrize("kind", STORES)
def test_mode_2_a_writer_sigkilled_after_its_parquet_upload_leaves_an_orphan_no_reader_sees_until_vacuum(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    table = seeded(store)
    live = set(table.snapshot().files)
    killed(store, "append", part="/data/", when="after")
    check_log(store, [SEEDED, UNKNOWN], top=1)
    assert set(Table.open(store, ROOT).snapshot().files) == live
    assert ids(Table.open(store, ROOT)) == list(SEED)
    [orphan] = data_keys(store, ROOT) - live
    now = wall_ms()
    early = Table.open(store, ROOT, clock=lambda: now + HOUR_MS - MINUTE_MS)
    assert early.vacuum(HOUR_MS) == []
    assert data_keys(store, ROOT) == live | {orphan}
    late = Table.open(store, ROOT, clock=lambda: now + HOUR_MS + MINUTE_MS)
    assert late.vacuum(HOUR_MS) == [(f"{ROOT}/{orphan}", "orphan")]
    assert data_keys(store, ROOT) == live
    assert ids(Table.open(store, ROOT)) == list(SEED)


@pytest.mark.parametrize("kind", STORES)
def test_mode_3_the_second_of_two_jobs_removing_one_file_fails_delete_delete_after_a_single_claim(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    [path] = seeded(store).snapshot().files
    everything: Filter = [("bucket", "in", (0, 1))]
    rival = Table.open(store, ROOT)
    won: list[int | None] = []
    tap = Fault(store, "/_log/", "before", lambda: won.append(rival.delete_where(everything)))
    with pytest.raises(Conflict) as lost:
        Table.open(tap, ROOT).delete_where(everything)
    assert won == [2]
    assert (lost.value.kind, lost.value.version, lost.value.path) == ("ConcurrentDeleteDelete", 2, path)
    assert tap.claims() == [(log_key(ROOT, 2), "412")]
    journal = [
        SEEDED,
        Op("d0", "delete", "acked", 2, buckets=(0, 1)),
        Op("d1", "delete", "conflict", buckets=(0, 1)),
    ]
    check_log(store, journal, top=2)
    assert ids(Table.open(store, ROOT)) == []


@pytest.mark.parametrize(("kind", "when"), KILL_POINTS)
def test_mode_4_a_checkpointer_sigkilled_before_the_pointer_moves_leaves_readers_on_the_previous_checkpoint(
    kind: str, when: When, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    table = new_table(store)()
    journal = []
    for n in range(10):
        data = batch("a", n)
        journal.append(Op("a", "append", "acked", table.append(data), tuple(data.column("id").to_pylist())))
        if n == 4:
            assert table.checkpoint() == 5
    killed(store, "checkpoint", part=".checkpoint.parquet", when=when)
    assert pointer(store, ROOT) == {"version": 5}
    assert checkpointed(store, ROOT) == ([5, 10] if when == "after" else [5])
    tap = Fault(store)
    assert load_snapshot(tap, ROOT) == replayed(store, ROOT, 10)
    assert [k for k in tap.gets() if k.endswith(".json")] == [log_key(ROOT, v) for v in range(5, 12)]
    check_log(store, journal, top=10)
    assert ids(Table.open(store, ROOT)) == sorted(f"a-{n}-{i}" for n in range(10) for i in range(2))
    assert Table.open(store, ROOT).checkpoint() == 10
    assert pointer(store, ROOT) == {"version": 10}
    assert load_snapshot(store, ROOT) == replayed(store, ROOT, 10)
    if isinstance(store, LocalStore):
        assert len(store.sweep_temp(wall_ms() + MINUTE_MS)) == (when == "mid")


@pytest.mark.parametrize("kind", STORES)
def test_mode_5_a_writer_ten_minutes_behind_is_stamped_previous_plus_1_ms_and_as_of_stays_monotonic(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    Table.create(store, ROOT, SCHEMA, clock=lambda: T0)
    clocks = [T0 + 10 * MINUTE_MS, T0, T0 + 5, T0 + 10 * MINUTE_MS + 500]
    journal = []
    for n, now in enumerate(clocks):
        data = batch("c", n)
        version = Table.open(store, ROOT, clock=lambda now=now: now).append(data)  # type: ignore[misc]
        journal.append(Op("c", "append", "acked", version, tuple(data.column("id").to_pylist())))
    check_log(store, journal, top=4)
    reader = Table.open(store, ROOT)
    assert [(v, info.timestamp_ms - T0) for v, info in reader.history()] == [
        (4, 600_500),
        (3, 600_002),
        (2, 600_001),
        (1, 600_000),
        (0, 0),
    ]
    asked = [0, 599_999, 600_000, 600_001, 600_002, 600_499, 600_500]
    assert [reader.snapshot(as_of=T0 + ms).version for ms in asked] == [0, 0, 1, 2, 3, 3, 4]
    late = sorted(reader.scan(as_of=T0 + 600_001).column("id").to_pylist())
    assert late == ["c-0-0", "c-0-1", "c-1-0", "c-1-1"]


@pytest.mark.parametrize("kind", STORES)
def test_mode_5_racing_writers_half_of_them_ten_minutes_behind_keep_stamps_strictly_increasing(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    Table.create(store, ROOT, SCHEMA)
    turn = itertools.count()

    def open_table() -> Table:
        behind = 10 * MINUTE_MS * (next(turn) % 2)
        return Table.open(store, ROOT, clock=lambda: wall_ms() - behind)

    journal, _ = race(open_table, appenders=8, appends_each=10)
    check_log(store, journal, top=80)
    assert len(acked(journal, "append")) == 80
    reader = Table.open(store, ROOT)
    stamps = [info.timestamp_ms for _, info in reversed(reader.history())]
    assert all(a < b for a, b in itertools.pairwise(stamps))
    assert [reader.snapshot(as_of=at).version for at in stamps] == list(range(81))


@pytest.mark.parametrize(("kind", "when"), KILL_POINTS)
def test_mode_6_a_writer_sigkilled_around_its_commit_put_commits_at_most_once_and_its_rerun_makes_it_once(
    kind: str, when: When, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    seeded(store)
    killed(store, "append", part="/_log/", when=when)
    landed = when == "after"
    check_log(store, [SEEDED, UNKNOWN], top=2 if landed else 1)
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED if landed else SEED)
    rerun = Table.open(store, ROOT).append(batch("k", 0), txn=Txn("k", 0))
    assert rerun == (None if landed else 2)
    check_log(
        store,
        [SEEDED, UNKNOWN] if landed else [SEEDED, UNKNOWN, Op("k", "append", "acked", 2, KILLED_ROWS)],
        2,
    )
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED)
    if isinstance(store, LocalStore):
        assert len(store.sweep_temp(wall_ms() + MINUTE_MS)) == (when == "mid")


@pytest.mark.integration
def test_mode_6_a_writer_sigkilled_while_minio_answers_its_commit_put_has_committed_and_its_rerun_skips() -> (
    None
):
    store = minio_store()
    seeded(store)
    writers: list[Any] = []
    spawned = threading.Event()

    def kill_writer() -> None:
        assert spawned.wait(timeout=30)
        writers[0].kill()

    with DroppingProxy(lands=True, on_drop=kill_writer) as proxy:
        writers.append(start_writer(s3_at(store.bucket, proxy.endpoint), "append"))
        spawned.set()
        try:
            assert writers[0].wait(timeout=90) == KILLED, writers[0].stderr.read()
        finally:
            reap(writers[0])
    assert proxy.dropped == 1
    check_log(store, [SEEDED, UNKNOWN], top=2)
    assert Table.open(store, ROOT).append(batch("k", 0), txn=Txn("k", 0)) is None
    check_log(store, [SEEDED, UNKNOWN], top=2)
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED)


@pytest.mark.parametrize("kind", STORES)
def test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit(
    kind: str, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    seeded(store)
    tap = Fault(store, "/_log/", "after", raises(VersionExists("ack lost, the retry saw 412")))
    assert Table.open(tap, ROOT).append(batch("k", 0)) == 2
    assert tap.fired == 1
    assert tap.claims() == [(log_key(ROOT, 2), "ok")]
    assert tap.gets().count(log_key(ROOT, 2)) == 2
    check_log(store, [SEEDED, Op("k", "append", "acked", 2, KILLED_ROWS)], top=2)
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED)


@pytest.mark.parametrize("kind", STORES)
@pytest.mark.parametrize("when", ["before", "after"])
def test_mode_7_a_commit_put_whose_error_reaches_the_caller_is_committed_once_by_the_rerun_of_its_txn(
    kind: str, when: When, tmp_path: Path
) -> None:
    store = make_store(kind, tmp_path)
    seeded(store)
    tap = Fault(store, "/_log/", when, raises(ConnectionError("network dropped")))
    with pytest.raises(ConnectionError):
        Table.open(tap, ROOT).append(batch("k", 0), txn=Txn("k", 0))
    landed = when == "after"
    check_log(store, [SEEDED, UNKNOWN], top=2 if landed else 1)
    rerun = Table.open(tap, ROOT).append(batch("k", 0), txn=Txn("k", 0))
    assert rerun == (None if landed else 2)
    assert tap.claims() == [(log_key(ROOT, 2), "ok")]
    check_log(
        store,
        [SEEDED, UNKNOWN] if landed else [SEEDED, UNKNOWN, Op("k", "append", "acked", 2, KILLED_ROWS)],
        2,
    )
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED)


@pytest.mark.integration
@pytest.mark.parametrize("lands", [True, False])
def test_mode_7_a_connection_dropped_on_the_commit_put_to_minio_still_ends_in_exactly_one_commit(
    lands: bool,
) -> None:
    store = minio_store()
    seeded(store)
    with DroppingProxy(lands) as proxy:
        tap = Fault(s3_at(store.bucket, proxy.endpoint))
        assert Table.open(tap, ROOT).append(batch("k", 0)) == 2
    assert proxy.dropped == 1
    assert tap.claims() == [(log_key(ROOT, 2), "412" if lands else "ok")]
    check_log(store, [SEEDED, Op("k", "append", "acked", 2, KILLED_ROWS)], top=2)
    assert ids(Table.open(store, ROOT)) == sorted(KILLED_ROWS + SEED)
