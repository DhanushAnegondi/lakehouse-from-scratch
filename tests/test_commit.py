import pytest

from lakelog.actions import Action, Add, Metadata, Protocol, Remove, decode_commit
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import UnsupportedProtocol
from lakelog.log import load_snapshot
from lakelog.store import MemoryStore
from tests.builders import SMALL_SCHEMA, Clock, genesis, log_key, log_keys, put_commit
from tests.builders import commit as build_commit


def created(ts: int = 1000) -> MemoryStore:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(ts))
    return store


def stage(store: MemoryStore, *actions: Action, op: str = "append") -> Transaction:
    return Transaction(read=load_snapshot(store, "t"), actions=actions, operation=op)


def test_commit_without_a_read_snapshot_creates_version_zero() -> None:
    store = MemoryStore()
    txn = Transaction(read=None, actions=(Protocol(1, 1), Metadata("t", SMALL_SCHEMA, 2)), operation="create")
    assert commit(store, "t", txn, Clock(5000)) == 0
    snap = load_snapshot(store, "t")
    assert (snap.version, snap.timestamp_ms) == (0, 5000)
    assert snap.metadata == Metadata("t", SMALL_SCHEMA, 2)


def test_commit_claims_the_version_after_the_read_snapshot() -> None:
    store = created()
    assert commit(store, "t", stage(store, Add("data/a", 1)), Clock(5000)) == 1
    assert dict(load_snapshot(store, "t").files) == {"data/a": Add("data/a", 1)}


def test_commit_timestamp_follows_the_clock_when_it_is_ahead() -> None:
    store = created(1000)
    commit(store, "t", stage(store), Clock(5000))
    assert load_snapshot(store, "t").timestamp_ms == 5000


@pytest.mark.parametrize("now", [1000, 999, 0], ids=["clock-repeats", "clock-goes-back", "clock-at-zero"])
def test_commit_timestamp_is_one_past_the_previous_when_the_clock_lags(now: int) -> None:
    store = created(1000)
    commit(store, "t", stage(store), Clock(now))
    assert load_snapshot(store, "t").timestamp_ms == 1001


def test_commit_records_the_operation_and_a_fresh_commit_id_per_call() -> None:
    store = created()
    commit(store, "t", stage(store, op="noop"), Clock(5000))
    commit(store, "t", stage(store, op="noop"), Clock(6000))
    first, second = (decode_commit(store.get(log_key("t", v))).info for v in (1, 2))
    assert first.operation == second.operation == "noop"
    assert first.commit_id != second.commit_id


def test_commit_refuses_a_newer_writer_version_and_leaves_the_log_unchanged() -> None:
    store = created()
    put_commit(store, "t", 1, build_commit(1001, Protocol(1, 3)))
    before = log_keys(store, "t")
    with pytest.raises(UnsupportedProtocol):
        commit(store, "t", stage(store, Add("data/a", 1)), Clock(5000))
    assert log_keys(store, "t") == before


@pytest.mark.parametrize(
    "action",
    [Remove("data/never"), Remove("data/gone"), Add("data/live", 9)],
    ids=["remove-never-added", "remove-tombstoned", "add-live-path"],
)
def test_commit_rejects_writer_rule_violations_and_leaves_the_log_unchanged(action: Action) -> None:
    store = created()
    put_commit(store, "t", 1, build_commit(1001, Add("data/live", 1), Add("data/gone", 1)))
    put_commit(store, "t", 2, build_commit(1002, Remove("data/gone")))
    before = log_keys(store, "t")
    with pytest.raises(ValueError):
        commit(store, "t", stage(store, action), Clock(5000))
    assert log_keys(store, "t") == before


def test_commit_on_a_stale_read_rebases_onto_the_rival_and_commits_at_v2() -> None:
    store = created()
    txn = stage(store, Add("data/mine", 1))
    rival = build_commit(1001, Add("data/rival", 1))
    put_commit(store, "t", 1, rival)
    assert commit(store, "t", txn, Clock(5000)) == 2
    assert log_keys(store, "t") == [f"t/_log/{v:020d}.json" for v in range(3)]
    assert dict(load_snapshot(store, "t").files) == {
        "data/rival": Add("data/rival", 1),
        "data/mine": Add("data/mine", 1),
    }


def test_a_clock_below_int64_is_refused_before_the_claim() -> None:
    store = MemoryStore()
    txn = Transaction(read=None, actions=(Protocol(1, 1), Metadata("t", SMALL_SCHEMA, 2)), operation="create")
    with pytest.raises(ValueError):
        commit(store, "t", txn, Clock(-(2**63) - 1000))
    assert log_keys(store, "t") == []
