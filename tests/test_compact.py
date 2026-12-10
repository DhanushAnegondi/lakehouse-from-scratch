import json
from collections.abc import Callable

import pyarrow as pa
import pytest

from lakelog.actions import Add, Remove, Txn, Version
from lakelog.errors import Conflict
from lakelog.log import load_snapshot, read_commit
from lakelog.stats import file_stats
from lakelog.store import MemoryStore, ObjectStore
from lakelog.table import Table
from tests.builders import ClaimHook, Clock, ordered
from tests.conftest import FIXTURE_SCHEMA
from tests.pipeline import APP, LINES, chunk, orphans

DT = "3"
SHUFFLED = [5, 3, 0, 4, 1, 2]


def chunked(store: ObjectStore, order: list[int]) -> tuple[Table, dict[int, str]]:
    table = Table.create(store, "t", FIXTURE_SCHEMA, clock=Clock(1000))
    paths: dict[int, str] = {}
    for k in order:
        before = set(table.snapshot().files)
        table.append(chunk(k, FIXTURE_SCHEMA))
        [paths[k]] = set(table.snapshot().files) - before
    return table, paths


def rows_of(*chunks: int) -> list[dict[str, object]]:
    return ordered([row for k in chunks for row in LINES[50 * k : 50 * k + 50]])


def changes(store: ObjectStore, version: int) -> tuple[list[Add], list[Remove]]:
    actions = read_commit(store, "t", Version(version)).actions
    return [a for a in actions if isinstance(a, Add)], [a for a in actions if isinstance(a, Remove)]


def test_compaction_rewrites_small_files_with_stats() -> None:
    store = MemoryStore()
    table, paths = chunked(store, SHUFFLED)
    assert table.compact() == 7
    assert read_commit(store, "t", Version(7)).info.operation == "compact"
    adds, removes = changes(store, 7)
    assert sorted(r.path for r in removes) == sorted(paths.values())
    assert not any(a.data_change for a in adds) and not any(r.data_change for r in removes)
    snap = table.snapshot()
    [add] = snap.files.values()
    assert adds == [add]
    scanned = table.scan()
    assert json.loads(add.stats or "") == json.loads(file_stats(scanned, scanned.schema))
    stats = json.loads(add.stats or "")
    assert stats["num_records"] == 300
    assert stats["min"][DT] == min(line["meta"]["dt"] for line in LINES)
    assert stats["max"][DT] == max(line["meta"]["dt"] for line in LINES)
    assert ordered(scanned.to_pylist()) == rows_of(*range(6))


def test_compaction_stops_at_the_target_and_picks_the_earliest_files_by_meta_dt() -> None:
    store = MemoryStore()
    table, paths = chunked(store, SHUFFLED)
    sizes = {p: a.size for p, a in table.snapshot().files.items()}
    assert table.compact(target=sizes[paths[0]] + sizes[paths[1]] + sizes[paths[2]] - 1) == 7
    _, removes = changes(store, 7)
    assert sorted(r.path for r in removes) == sorted(paths[k] for k in (0, 1, 2))
    assert len(table.snapshot().files) == 4
    assert ordered(table.scan().to_pylist()) == rows_of(*range(6))


def test_compaction_commits_nothing_without_two_small_files() -> None:
    store = MemoryStore()
    table, _ = chunked(store, [0])
    assert table.compact() is None
    table.append(chunk(1, FIXTURE_SCHEMA))
    assert table.compact(small=1) is None
    assert load_snapshot(store, "t").version == 2


def test_a_file_of_exactly_the_small_size_is_not_small() -> None:
    store = MemoryStore()
    table, _ = chunked(store, [0, 1])
    biggest = max(a.size for a in table.snapshot().files.values())
    assert table.compact(small=biggest) is None
    assert table.compact(small=biggest + 1) == 3


def test_compaction_plans_from_the_latest_version_not_the_handle_cache() -> None:
    store = MemoryStore()
    table, _ = chunked(store, [0, 1])
    Table.open(store, "t").append(chunk(2, FIXTURE_SCHEMA))
    assert table.compact() == 4
    assert len(table.snapshot().files) == 1


def test_compaction_projects_files_written_before_a_schema_change() -> None:
    store = MemoryStore()
    table, _ = chunked(store, [0, 1])
    table.add_column("score", pa.int64())
    late = chunk(2, FIXTURE_SCHEMA).append_column("score", pa.array(range(50), pa.int64()))
    table.append(late)
    before = ordered(table.scan().to_pylist())
    assert table.compact() == 5
    assert len(table.snapshot().files) == 1
    assert ordered(table.scan().to_pylist()) == before


def test_time_travel_reads_across_a_compaction() -> None:
    store = MemoryStore()
    table, _ = chunked(store, [0, 1, 2])
    stamp = table.snapshot().timestamp_ms
    assert table.compact() == 4
    assert ordered(table.scan(Version(3)).to_pylist()) == rows_of(0, 1, 2)
    assert ordered(table.scan(as_of=stamp).to_pylist()) == rows_of(0, 1, 2)
    assert ordered(table.scan(Version(2)).to_pylist()) == rows_of(0, 1)
    assert len(load_snapshot(store, "t", Version(3)).files) == 3


def rival_appends(store: ClaimHook) -> Callable[[], object]:
    return lambda: Table.open(store, "t").append(chunk(3, FIXTURE_SCHEMA), Txn(APP, 1, "c1"))


def rival_compacts(store: ClaimHook) -> Callable[[], object]:
    return lambda: Table.open(store, "t").compact()


def test_compaction_and_ingest_commit_in_either_order_when_ingest_lands_first() -> None:
    store = ClaimHook()
    table, _ = chunked(store, [0, 1, 2])
    store.before_next_claim = rival_appends(store)
    assert table.compact() == 5
    assert read_commit(store, "t", Version(4)).info.operation == "append"
    assert len(load_snapshot(store, "t").files) == 2
    assert ordered(Table.open(store, "t").scan().to_pylist()) == rows_of(0, 1, 2, 3)


def test_compaction_and_ingest_commit_in_either_order_when_compaction_lands_first() -> None:
    store = ClaimHook()
    table, _ = chunked(store, [0, 1, 2])
    store.before_next_claim = rival_compacts(store)
    assert table.append(chunk(3, FIXTURE_SCHEMA), Txn(APP, 1, "c1")) == 5
    assert read_commit(store, "t", Version(4)).info.operation == "compact"
    snap = load_snapshot(store, "t")
    assert len(snap.files) == 2
    assert snap.txns[APP].version == 1
    assert ordered(Table.open(store, "t").scan().to_pylist()) == rows_of(0, 1, 2, 3)


def test_compaction_loses_to_a_delete_of_a_picked_file() -> None:
    store = ClaimHook()
    table, _ = chunked(store, [0, 1, 2])
    victim = LINES[0]["meta"]["id"]
    store.before_next_claim = lambda: Table.open(store, "t").delete_where([("meta.id", "==", victim)])
    with pytest.raises(Conflict) as raised:
        table.compact()
    assert raised.value.kind == "ConcurrentDeleteDelete"
    assert load_snapshot(store, "t").version == 4
    assert read_commit(store, "t", Version(4)).info.operation == "delete"
    assert len(orphans(store, "t")) == 1
    expected = ordered([row for row in LINES[:150] if row["meta"]["id"] != victim])
    assert ordered(Table.open(store, "t").scan().to_pylist()) == expected
