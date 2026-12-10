import pyarrow as pa
import pytest

from lakelog.actions import Add, Metadata, Remove, Version
from lakelog.commit import RetryPolicy, commit
from lakelog.conflict import Transaction
from lakelog.errors import Conflict
from lakelog.log import load_snapshot, read_commit
from lakelog.stats import Filter
from lakelog.store import MemoryStore
from lakelog.table import Table
from tests.builders import ClaimHook, Clock, Sleeps
from tests.checkpoints import Requests

SCHEMA = pa.schema([("id", pa.string()), ("bucket", pa.int64())])
NO_WAIT = RetryPolicy(rng=lambda: 0.0, sleep=Sleeps())


def rows(*pairs: tuple[str, int | None]) -> pa.Table:
    return pa.Table.from_pylist([{"id": i, "bucket": b} for i, b in pairs], schema=SCHEMA)


def ids(table: Table, version: Version | None = None) -> list[str]:
    return sorted(table.scan(version).column("id").to_pylist())


def bucket(k: int) -> Filter:
    return [("bucket", "==", k)]


def two_files() -> tuple[ClaimHook, Table, Table]:
    store = ClaimHook()
    first = Table.create(store, "t", SCHEMA, clock=Clock(1000), retry=NO_WAIT)
    first.append(rows(("x1", 1), ("x2", 2), ("x3", 3)))
    first.append(rows(("y1", 1), ("y4", 4)))
    second = Table.open(store, "t", clock=Clock(1000), retry=NO_WAIT)
    return store, first, second


def removes(store: MemoryStore) -> list[str]:
    top = load_snapshot(store, "t").version
    return [
        a.path
        for v in range(top + 1)
        for a in read_commit(store, "t", Version(v)).actions
        if isinstance(a, Remove)
    ]


def test_delete_where_drops_matching_rows_and_keeps_the_rest() -> None:
    _, table, _ = two_files()
    assert table.delete_where(bucket(1)) == 3
    assert ids(table) == ["x2", "x3", "y4"]
    assert ids(table, Version(2)) == ["x1", "x2", "x3", "y1", "y4"]
    assert table.history()[0][1].operation == "delete"


def test_a_file_whose_rows_all_match_is_removed_without_a_rewrite() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    table.append(rows(("x1", 1), ("x2", 1)))
    [path] = table.snapshot().files
    table.delete_where(bucket(1))
    landed = read_commit(store, "t", table.snapshot().version)
    assert landed.actions == (Remove(path),)
    assert table.snapshot().files == {}
    assert table.scan().num_rows == 0


def test_a_file_without_hits_stays_live_untouched() -> None:
    _, table, _ = two_files()
    before = dict(table.snapshot().files)
    table.delete_where(bucket(4))
    after = dict(table.snapshot().files)
    [kept] = set(before) & set(after)
    assert after[kept] == before[kept]
    assert len(after) == 2
    assert ids(table) == ["x1", "x2", "x3", "y1"]


def test_the_delete_commit_records_read_files_effect_and_read_version() -> None:
    store, table, _ = two_files()
    live = set(table.snapshot().files)
    table.delete_where(bucket(1))
    landed = read_commit(store, "t", Version(3))
    removed = {a.path for a in landed.actions if isinstance(a, Remove)}
    added = [a for a in landed.actions if isinstance(a, Add)]
    assert removed == live
    assert len(added) == 2
    assert all(a.data_change for a in added)
    assert landed.info.read_version == 2


def test_no_hits_anywhere_commits_nothing_and_returns_none() -> None:
    _, table, _ = two_files()
    assert table.delete_where(bucket(9)) is None
    assert table.snapshot().version == 2


def test_running_the_same_delete_twice_is_idempotent() -> None:
    _, table, _ = two_files()
    assert table.delete_where(bucket(1)) == 3
    assert table.delete_where(bucket(1)) is None
    assert ids(table) == ["x2", "x3", "y4"]


def test_a_row_whose_predicate_is_null_is_kept() -> None:
    store = MemoryStore()
    table = Table.create(store, "t", SCHEMA)
    table.append(rows(("n", None), ("one", 1), ("two", 2)))
    table.delete_where([("bucket", "!=", 1)])
    assert ids(table) == ["n", "one"]
    table.delete_where(bucket(1))
    assert ids(table) == ["n"]


def test_delete_where_on_an_empty_table_returns_none() -> None:
    table = Table.create(MemoryStore(), "t", SCHEMA)
    assert table.delete_where(bucket(1)) is None


def test_two_deletes_of_rows_in_one_file_conflict_and_the_loser_commits_nothing() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.delete_where(bucket(1))
    with pytest.raises(Conflict) as raised:
        second.delete_where(bucket(2))
    assert raised.value.kind == "ConcurrentDeleteDelete"
    assert ids(first) == ["x2", "x3", "y4"]
    assert first.snapshot().version == 3
    paths = removes(store)
    assert len(paths) == len(set(paths))


def test_the_loser_of_a_delete_delete_conflict_succeeds_when_rerun() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.delete_where(bucket(1))
    with pytest.raises(Conflict):
        second.delete_where(bucket(2))
    assert second.delete_where(bucket(2)) == 4
    assert ids(second) == ["x3", "y4"]
    paths = removes(store)
    assert len(paths) == len(set(paths))


def test_a_delete_whose_read_file_was_removed_by_another_delete_conflicts_as_delete_read() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.delete_where(bucket(4))
    with pytest.raises(Conflict) as raised:
        second.delete_where(bucket(3))
    assert raised.value.kind == "ConcurrentDeleteRead"
    assert ids(first) == ["x1", "x2", "x3", "y1"]


def test_write_serializable_delete_rebases_over_a_blind_append_and_the_appended_rows_survive() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.append(rows(("late", 1)))
    assert second.delete_where(bucket(1)) == 4
    assert ids(second) == ["late", "x2", "x3", "y4"]
    assert read_commit(store, "t", Version(4)).info.read_version == 2


def test_serializable_delete_conflicts_with_a_concurrent_append_that_may_match_and_commits_nothing() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.append(rows(("late", 1)))
    with pytest.raises(Conflict) as raised:
        second.delete_where(bucket(1), isolation="serializable")
    assert raised.value.kind == "ConcurrentAppend"
    assert raised.value.version == 3
    assert ids(second) == ["late", "x1", "x2", "x3", "y1", "y4"]


def test_serializable_delete_rebases_over_an_append_whose_stats_rule_out_a_match() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.append(rows(("late", 7)))
    assert second.delete_where(bucket(1), isolation="serializable") == 4
    assert ids(second) == ["late", "x2", "x3", "y4"]


def test_serializable_delete_conflicts_with_an_appended_file_that_has_no_stats() -> None:
    store, first, second = two_files()

    def bare_add() -> None:
        txn = Transaction(first.snapshot(), (Add("data/no-stats", 1),), "append")
        commit(store, "t", txn, Clock(1000))

    store.before_next_claim = bare_add
    with pytest.raises(Conflict) as raised:
        second.delete_where(bucket(1), isolation="serializable")
    assert raised.value.kind == "ConcurrentAppend"
    assert raised.value.path == "data/no-stats"


def test_a_blind_append_rebases_over_a_delete_and_both_land() -> None:
    store, first, second = two_files()
    store.before_next_claim = lambda: first.delete_where(bucket(1))
    assert second.append(rows(("new", 1))) == 4
    assert ids(second) == ["new", "x2", "x3", "y4"]


def test_a_delete_loses_to_a_metadata_change() -> None:
    store, first, second = two_files()
    current = first.snapshot().metadata

    def evolve() -> None:
        snap = first.snapshot()
        meta = Metadata(current.table_id, current.schema, current.next_field_id)
        commit(store, "t", Transaction(read=snap, actions=(meta,), operation="evolve"), Clock(1000))

    store.before_next_claim = evolve
    with pytest.raises(Conflict) as raised:
        second.delete_where(bucket(1))
    assert raised.value.kind == "MetadataChanged"
    assert ids(second) == ["x1", "x2", "x3", "y1", "y4"]


def three_files() -> tuple[ClaimHook, Requests, Table, Table, list[str]]:
    store = ClaimHook()
    counted = Requests(store)
    first = Table.create(counted, "t", SCHEMA, clock=Clock(1000), retry=NO_WAIT)
    paths: list[str] = []
    for batch in (
        rows(("x1", 1), ("x2", 2), ("x3", 3)),
        rows(("y4", 4), ("y6", 6)),
        rows(("z7", 7), ("z8", 8)),
    ):
        before = set(first.snapshot().files)
        first.append(batch)
        [path] = set(first.snapshot().files) - before
        paths.append(path)
    second = Table.open(counted, "t", clock=Clock(1000), retry=NO_WAIT)
    second.snapshot()
    return store, counted, first, second, paths


def data_gets(counted: Requests) -> set[str]:
    return {key for key in counted.gets() if key.startswith("t/data/")}


def test_delete_where_reads_only_the_files_whose_stats_may_match() -> None:
    _, counted, _, second, [x, y, _] = three_files()
    counted.calls.clear()
    assert second.delete_where([("bucket", "in", (2, 5))]) == 4
    assert data_gets(counted) == {f"t/{x}", f"t/{y}"}
    assert ids(second) == ["x1", "x3", "y4", "y6", "z7", "z8"]


def test_a_delete_rebases_when_a_rival_removes_a_file_its_stats_pruned() -> None:
    store, _, first, second, _ = three_files()
    store.before_next_claim = lambda: first.delete_where([("bucket", ">=", 7)])
    assert second.delete_where([("bucket", "in", (2, 5))]) == 5
    assert ids(second) == ["x1", "x3", "y4", "y6"]


def test_a_delete_still_conflicts_when_a_rival_rewrites_a_surviving_file_without_hits() -> None:
    store, _, first, second, _ = three_files()
    store.before_next_claim = lambda: first.delete_where(bucket(4))
    with pytest.raises(Conflict) as raised:
        second.delete_where([("bucket", "in", (2, 5))])
    assert raised.value.kind == "ConcurrentDeleteRead"
    assert ids(first) == ["x1", "x2", "x3", "y6", "z7", "z8"]


def test_delete_where_with_an_empty_filter_raises_value_error_and_commits_nothing() -> None:
    _, table, _ = two_files()
    with pytest.raises(ValueError):
        table.delete_where([])
    assert table.snapshot().version == 2
