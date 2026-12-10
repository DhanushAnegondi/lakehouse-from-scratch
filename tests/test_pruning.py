import json
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

from lakelog.actions import Add, Remove, Version
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import Conflict
from lakelog.log import read_checkpoint, read_commit
from lakelog.stats import Filter
from lakelog.store import LocalStore, MemoryStore, ObjectStore
from lakelog.table import Table
from tests.builders import ClaimHook, Clock, arrow_filter, ordered
from tests.checkpoints import Requests, checkpointed
from tests.conftest import FIXTURE_PATH, FIXTURE_SCHEMA

Rows = list[dict[str, Any]]

SORTED: Rows = sorted(
    (json.loads(line) for line in FIXTURE_PATH.read_text().splitlines()),
    key=lambda r: (r["meta"]["dt"], r["meta"]["id"]),
)
DTS = [r["meta"]["dt"] for r in SORTED]
LONGEST = max((r["title"] for r in SORTED), key=len)
IDS = (SORTED[0]["id"], SORTED[150]["id"], SORTED[299]["id"])
LEAF_IDS = {str(i) for i in range(2, 23)} - {"13", "16"}


def by_dt(start: int, length: int) -> pa.Table:
    return pa.Table.from_pylist(SORTED[start : start + length], schema=FIXTURE_SCHEMA)


def grown(store: ObjectStore, files: int, rows_each: int) -> tuple[Table, list[str]]:
    table = Table.create(store, "t", FIXTURE_SCHEMA, clock=Clock(1000))
    paths: list[str] = []
    for i in range(files):
        before = set(table.snapshot().files)
        table.append(by_dt(i * rows_each, rows_each))
        [path] = set(table.snapshot().files) - before
        paths.append(path)
    return table, paths


def data_gets(counted: Requests) -> list[str]:
    return sorted(key for key in counted.gets() if key.startswith("t/data/"))


def keys(*paths: str) -> list[str]:
    return sorted(f"t/{p}" for p in paths)


@pytest.fixture(scope="module")
def hundred(tmp_path_factory: pytest.TempPathFactory) -> tuple[Path, list[str]]:
    root = tmp_path_factory.mktemp("hundred")
    _, paths = grown(LocalStore(root), 100, 3)
    return root, paths


def test_the_hundred_file_fixture_holds_the_sorted_events_three_per_file(
    hundred: tuple[Path, list[str]],
) -> None:
    root, _ = hundred
    table = Table.open(LocalStore(root), "t")
    assert len(table.snapshot().files) == 100
    assert ordered(table.scan().to_pylist()) == ordered(SORTED)
    assert DTS[290] < DTS[291] and DTS[8] < DTS[9]


@pytest.mark.parametrize(
    ("filter", "files", "rows"),
    [([("meta.dt", ">=", DTS[291])], (97, 98, 99), 9), ([("meta.dt", "<", DTS[9])], (0, 1, 2), 9)],
    ids=["dt-at-least-291", "dt-below-9"],
)
def test_a_clustered_predicate_reads_three_of_a_hundred_files_and_returns_exactly_the_matching_rows(
    hundred: tuple[Path, list[str]], filter: Filter, files: tuple[int, ...], rows: int
) -> None:
    root, paths = hundred
    counted = Requests(LocalStore(root))
    table = Table.open(counted, "t")
    table.snapshot()
    counted.calls.clear()
    result = table.scan(filter=filter)
    assert data_gets(counted) == keys(*(paths[i] for i in files))
    skipped = 1 - len(data_gets(counted)) / 100
    assert skipped >= 0.9
    expected = SORTED[291:] if files[0] == 97 else SORTED[:9]
    assert result.num_rows == rows
    assert ordered(result.to_pylist()) == ordered(expected)


ORACLE: dict[str, tuple[Filter, str, list[Any]]] = {
    "dt-at-least-291": ([("meta.dt", ">=", DTS[291])], "meta.dt >= ?", [DTS[291]]),
    "dt-below-9": ([("meta.dt", "<", DTS[9])], "meta.dt < ?", [DTS[9]]),
    "wiki-enwiki": ([("wiki", "==", "enwiki")], "wiki = ?", ["enwiki"]),
    "length-new-over-5000": ([("length.new", ">", 5000)], '"length".new > ?', [5000]),
    "minor-is-null": ([("minor", "is_null", None)], "minor IS NULL", []),
    "longest-title": ([("title", "==", LONGEST)], "title = ?", [LONGEST]),
    "id-in-three": ([("id", "in", IDS)], "id IN (?, ?, ?)", list(IDS)),
    "type-not-categorize": ([("type", "!=", "categorize")], '"type" != ?', ["categorize"]),
}


@pytest.mark.parametrize(("filter", "sql", "params"), ORACLE.values(), ids=ORACLE.keys())
def test_a_pruned_scan_equals_duckdb_over_the_live_files_and_a_full_scan_filtered_in_arrow(
    hundred: tuple[Path, list[str]], filter: Filter, sql: str, params: list[Any]
) -> None:
    root, _ = hundred
    table = Table.open(LocalStore(root), "t")
    files = [str(root / "t" / p) for p in sorted(table.snapshot().files)]
    with duckdb.connect() as con:
        oracle = con.sql(
            f"SELECT * FROM read_parquet(?) WHERE {sql}", params=[files, *params]
        ).to_arrow_table()
    pruned = ordered(table.scan(filter=filter).to_pylist())
    assert pruned == ordered(oracle.to_pylist())
    assert pruned == ordered(table.scan().filter(arrow_filter(filter)).to_pylist())
    assert len(pruned) > 0


def test_the_unclustered_oracle_predicates_select_the_hand_counted_rows() -> None:
    assert sum(r["wiki"] == "enwiki" for r in SORTED) == 33
    assert sum((r["length"]["new"] or 0) > 5000 for r in SORTED) == 72
    assert sum(r["minor"] is None for r in SORTED) == 185
    assert len(LONGEST) == 128
    assert sum(r["type"] != "categorize" for r in SORTED) == 131


def test_scan_with_an_empty_filter_raises_value_error(hundred: tuple[Path, list[str]]) -> None:
    root, _ = hundred
    with pytest.raises(ValueError):
        Table.open(LocalStore(root), "t").scan(filter=[])


def test_an_append_records_stats_on_every_leaf_keyed_by_field_id() -> None:
    table = Table.create(MemoryStore(), "t", FIXTURE_SCHEMA)
    table.append(by_dt(0, 3))
    [add] = table.snapshot().files.values()
    assert add.stats is not None
    stats = json.loads(add.stats)
    assert stats["num_records"] == 3
    assert set(stats["null_count"]) == LEAF_IDS
    assert (stats["min"]["3"], stats["max"]["3"]) == (DTS[0], DTS[2])
    assert stats["null_count"]["12"] == sum(r["minor"] is None for r in SORTED[:3])
    assert stats["min"]["22"] == '[{"topic":"eqiad.mediawiki.recen'
    assert stats["max"]["22"] == '[{"topic":"eqiad.mediawiki.receo'


def fresh_hundred() -> tuple[ClaimHook, Requests, Table, list[str]]:
    store = ClaimHook()
    counted = Requests(store)
    table, paths = grown(counted, 100, 3)
    table.snapshot()
    return store, counted, table, paths


def test_delete_where_reads_and_removes_only_the_three_files_its_stats_may_match() -> None:
    store, counted, table, paths = fresh_hundred()
    counted.calls.clear()
    assert table.delete_where([("meta.dt", "<", DTS[9])]) == 101
    assert data_gets(counted) == keys(*paths[:3])
    landed = read_commit(store, "t", Version(101))
    assert set(landed.actions) == {Remove(p) for p in paths[:3]}
    assert ordered(table.scan().to_pylist()) == ordered(SORTED[9:])


def test_delete_where_rebases_when_a_rival_removes_a_file_it_pruned() -> None:
    store, _, table, paths = fresh_hundred()
    rival = Table.open(store, "t", clock=Clock(1000))

    def remove_file_fifty() -> None:
        snap = rival.snapshot()
        txn = Transaction(snap, (Remove(paths[50]),), "delete", frozenset({paths[50]}), lambda _: True)
        commit(store, "t", txn, Clock(1000))

    store.before_next_claim = remove_file_fifty
    assert table.delete_where([("meta.dt", "<", DTS[9])]) == 102
    assert ordered(table.scan().to_pylist()) == ordered(SORTED[9:150] + SORTED[153:])


def test_delete_where_still_conflicts_when_a_rival_removes_a_file_it_read() -> None:
    store, _, table, paths = fresh_hundred()
    rival = Table.open(store, "t", clock=Clock(1000))
    store.before_next_claim = lambda: rival.delete_where([("meta.dt", "==", DTS[4])])
    with pytest.raises(Conflict) as raised:
        table.delete_where([("meta.dt", "<", DTS[9])])
    assert raised.value.kind == "ConcurrentDeleteDelete"
    assert raised.value.path == paths[1]


def test_stats_survive_a_checkpoint_and_a_cold_reader_still_prunes() -> None:
    store = MemoryStore()
    table, paths = grown(store, 10, 30)
    assert table.checkpoint() == 10
    assert checkpointed(store) == [10]
    logged = {
        a.path: a.stats
        for v in range(1, 11)
        for a in read_commit(store, "t", Version(v)).actions
        if isinstance(a, Add)
    }
    assert all(s is not None for s in logged.values())
    restored = read_checkpoint(store, "t", Version(10))
    assert restored is not None
    assert {p: a.stats for p, a in restored.files.items()} == logged
    counted = Requests(store)
    result = Table.open(counted, "t").scan(filter=[("meta.dt", ">=", DTS[291])])
    assert data_gets(counted) == keys(paths[9])
    assert ordered(result.to_pylist()) == ordered(SORTED[291:])


def test_files_from_before_add_column_are_read_for_score_is_null_and_filtered_for_score_equals() -> None:
    _, counted, table, _ = fresh_hundred()
    table.add_column("score", pa.int64())
    late = by_dt(0, 3).append_column("score", pa.array([1, 2, 3], pa.int64()))
    table.append(late)
    counted.calls.clear()
    assert table.scan(filter=[("score", "==", 2)]).to_pylist() == [SORTED[1] | {"score": 2}]
    assert len(data_gets(counted)) == 101
    assert table.scan(filter=[("score", "is_null", None)]).num_rows == 300
