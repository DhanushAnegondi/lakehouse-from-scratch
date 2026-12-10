import contextlib
import itertools
import logging
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from lakelog.actions import (
    Action,
    Add,
    Commit,
    Metadata,
    Protocol,
    Remove,
    Txn,
    Version,
    decode_commit,
    encode_commit,
)
from lakelog.commit import RetryPolicy, commit
from lakelog.conflict import Isolation, Transaction
from lakelog.errors import Conflict, CorruptTable, NotFound, VersionExists
from lakelog.log import load_snapshot, read_commit
from lakelog.store import MemoryStore
from tests.builders import (
    EVOLVED,
    SMALL_SCHEMA,
    A,
    B,
    C,
    Clock,
    D,
    Firehose,
    Sleeps,
    genesis,
    log_keys,
    put_commit,
)
from tests.builders import commit as build_commit

ROOT = "t"
A2, A3 = "data/a2", "data/a3"


class Claims(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.claims: list[Commit] = []
        self.rival_on: set[int] = set()
        self.always_rival = False
        self.lost_ack_on: set[int] = set()

    def seed(self, version: int, c: Commit) -> None:
        super().put_if_absent(f"{ROOT}/_log/{version:020d}.json", encode_commit(c))

    def put_if_absent(self, key: str, data: bytes) -> None:
        if "/_log/" not in key:
            super().put_if_absent(key, data)
            return
        self.claims.append(decode_commit(data))
        n = len(self.claims)
        if self.always_rival or n in self.rival_on:
            version = int(key.rsplit("/", 1)[1][:20])
            rival = build_commit(100_000 + version, Add(f"data/rival{version}", 1))
            super().put_if_absent(key, encode_commit(rival))
        super().put_if_absent(key, data)
        if n in self.lost_ack_on:
            raise VersionExists(key)


def at_v1() -> Claims:
    store = Claims()
    store.seed(0, genesis(1000))
    store.seed(1, build_commit(1001, Add(A, 1), Add(B, 1)))
    return store


def stage(
    store: MemoryStore,
    *actions: Action,
    op: str = "append",
    read_files: frozenset[str] = frozenset(),
    everything: bool = False,
    isolation: Isolation = "write_serializable",
) -> Transaction:
    return Transaction(
        read=load_snapshot(store, ROOT),
        actions=actions,
        operation=op,
        read_files=read_files,
        read_predicate=(lambda _: True) if everything else None,
        isolation=isolation,
    )


def delete_a(store: MemoryStore) -> Transaction:
    return stage(store, Remove(A), Add(A2, 1), op="delete", read_files=frozenset({A, B}), everything=True)


def policy(sleeps: Sleeps, max_attempts: int = 100, rng: Callable[[], float] = lambda: 0.5) -> RetryPolicy:
    return RetryPolicy(max_attempts=max_attempts, base_ms=10, cap_ms=1000, rng=rng, sleep=sleeps)


def keys_up_to(version: int) -> list[str]:
    return [f"{ROOT}/_log/{v:020d}.json" for v in range(version + 1)]


def live(store: MemoryStore) -> set[str]:
    return set(load_snapshot(store, ROOT).files)


def test_a_loser_rebases_over_a_blind_append_and_commits_at_the_next_version() -> None:
    store, sleeps = at_v1(), Sleeps()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(D, 1)))
    assert commit(store, ROOT, txn, Clock(5000), policy(sleeps)) == 3
    assert live(store) == {A, B, C, D}
    assert len(store.claims) == 2
    assert sleeps == pytest.approx([0.005])


def test_the_rebased_commit_keeps_the_staged_actions_and_the_original_read_version() -> None:
    store = at_v1()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(D, 1)))
    commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    landed = read_commit(store, ROOT, Version(3))
    assert landed.actions == (Add(C, 1),)
    assert landed.info.read_version == 1
    assert landed.info.operation == "append"


def test_an_uncontended_commit_records_its_read_version() -> None:
    store = at_v1()
    commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(Sleeps()))
    assert read_commit(store, ROOT, Version(2)).info.read_version == 1


def test_create_records_no_read_version() -> None:
    store = Claims()
    txn = Transaction(read=None, actions=(Protocol(1, 1), Metadata("t", SMALL_SCHEMA, 2)), operation="create")
    assert commit(store, ROOT, txn, Clock(1000), policy(Sleeps())) == 0
    assert read_commit(store, ROOT, Version(0)).info.read_version is None


def test_a_loser_catches_up_over_every_winner_including_those_landing_during_its_backoff() -> None:
    store, sleeps = at_v1(), Sleeps()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(D, 1)))

    def a_third_writer_lands_v3(seconds: float) -> None:
        sleeps(seconds)
        if len(sleeps) == 1:
            store.seed(3, build_commit(1003, Add("data/f", 1)))

    retry = RetryPolicy(
        max_attempts=100, base_ms=10, cap_ms=1000, rng=lambda: 0.5, sleep=a_third_writer_lands_v3
    )
    assert commit(store, ROOT, txn, Clock(5000), retry) == 4
    assert len(store.claims) == 2
    assert live(store) == {A, B, C, D, "data/f"}


CONFLICTS = [
    pytest.param(
        delete_a, (Remove(A), Add(A3, 1)), ("ConcurrentDeleteDelete", 2, A), {B, A3}, id="delete-delete"
    ),
    pytest.param(delete_a, (Remove(B),), ("ConcurrentDeleteRead", 2, B), {A}, id="delete-read"),
    pytest.param(
        lambda s: stage(s, Add(C, 1)), (EVOLVED,), ("MetadataChanged", 2, None), {A, B}, id="metadata"
    ),
    pytest.param(
        lambda s: stage(s, Add(C, 1)), (Protocol(1, 1),), ("ProtocolChanged", 2, None), {A, B}, id="protocol"
    ),
    pytest.param(
        lambda s: stage(s, Add(C, 1), Txn("j", 5)),
        (Txn("j", 4),),
        ("ConcurrentTransaction", 2, None),
        {A, B},
        id="txn-same-app-older-version",
    ),
    pytest.param(
        lambda s: stage(
            s,
            Remove(A),
            Add(A2, 1),
            op="delete",
            read_files=frozenset({A, B}),
            everything=True,
            isolation="serializable",
        ),
        (Add(D, 1),),
        ("ConcurrentAppend", 2, D),
        {A, B, D},
        id="serializable-delete-vs-append",
    ),
]


@pytest.mark.parametrize(("make", "winner", "expected", "files"), CONFLICTS)
def test_a_conflicting_winner_raises_the_named_conflict_and_is_never_retried(
    make: Callable[[MemoryStore], Transaction],
    winner: tuple[Action, ...],
    expected: tuple[str, int, str | None],
    files: set[str],
) -> None:
    store, sleeps = at_v1(), Sleeps()
    txn = make(store)
    store.seed(2, build_commit(1002, *winner))
    with pytest.raises(Conflict) as raised:
        commit(store, ROOT, txn, Clock(5000), policy(sleeps))
    assert (raised.value.kind, raised.value.version, raised.value.path) == expected
    assert len(store.claims) == 1
    assert log_keys(store, ROOT) == keys_up_to(2)
    assert live(store) == files


@pytest.mark.parametrize(
    ("make", "winner", "expected", "files"),
    [c for c in CONFLICTS if c.id != "serializable-delete-vs-append"],  # its v2 Add d would be the conflict
)
def test_a_conflicting_winner_after_a_blind_append_is_found_at_its_own_version(
    make: Callable[[MemoryStore], Transaction],
    winner: tuple[Action, ...],
    expected: tuple[str, int, str | None],
    files: set[str],
) -> None:
    store = at_v1()
    txn = make(store)
    store.seed(2, build_commit(1002, Add(D, 1)))
    store.seed(3, build_commit(1003, *winner))
    with pytest.raises(Conflict) as raised:
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    kind, _, path = expected
    assert (raised.value.kind, raised.value.version, raised.value.path) == (kind, 3, path)
    assert len(store.claims) == 1
    assert log_keys(store, ROOT) == keys_up_to(3)
    assert live(store) == files | {D}


@pytest.mark.parametrize(("make", "winner", "expected", "files"), CONFLICTS)
def test_a_conflicting_winner_on_the_last_attempt_raises_its_conflict_not_exhaustion(
    make: Callable[[MemoryStore], Transaction],
    winner: tuple[Action, ...],
    expected: tuple[str, int, str | None],
    files: set[str],
) -> None:
    store, sleeps = at_v1(), Sleeps()
    txn = make(store)
    store.seed(2, build_commit(1002, *winner))
    with pytest.raises(Conflict) as raised:
        commit(store, ROOT, txn, Clock(5000), policy(sleeps, max_attempts=1))
    assert (raised.value.kind, raised.value.version, raised.value.path) == expected
    assert sleeps == []
    assert log_keys(store, ROOT) == keys_up_to(2)
    assert live(store) == files


def test_a_winner_holding_our_txn_on_the_last_attempt_skips_instead_of_exhausting() -> None:
    store, sleeps = at_v1(), Sleeps()
    txn = stage(store, Add(C, 1), Txn("j", 5))
    store.seed(2, build_commit(1002, Txn("j", 5)))
    assert commit(store, ROOT, txn, Clock(5000), policy(sleeps, max_attempts=1)) is None
    assert sleeps == []
    assert log_keys(store, ROOT) == keys_up_to(2)
    assert C not in live(store)


def test_a_stale_remove_is_never_written_even_when_the_checker_misses_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def blind_checker(txn: Transaction, winners: object) -> None:
        return None

    monkeypatch.setattr("lakelog.conflict.check", blind_checker)
    monkeypatch.setattr("lakelog.commit.check", blind_checker, raising=False)
    store = at_v1()
    txn = delete_a(store)
    store.seed(2, build_commit(1002, Remove(A)))
    with pytest.raises(Conflict) as raised:
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    assert raised.value.kind == "ConcurrentDeleteDelete"
    assert log_keys(store, ROOT) == keys_up_to(2)
    assert live(store) == {B}
    assert A2 not in live(store)


def test_an_add_whose_path_a_winner_made_live_is_a_caller_bug_and_writes_nothing() -> None:
    store = at_v1()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(C, 7)))
    with pytest.raises(ValueError):
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    assert log_keys(store, ROOT) == keys_up_to(2)


@pytest.mark.timeout(10)
def test_attempts_are_bounded_and_exhaustion_raises_version_exists_with_nothing_of_ours_committed() -> None:
    store, sleeps = at_v1(), Sleeps()
    store.always_rival = True
    with pytest.raises(VersionExists):
        commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(sleeps, max_attempts=5))
    assert len(store.claims) == 5
    assert sleeps == pytest.approx([0.005, 0.010, 0.020, 0.040])
    assert log_keys(store, ROOT) == keys_up_to(6)
    assert C not in live(store)
    assert [read_commit(store, ROOT, Version(v)).info.commit_id for v in range(2, 7)] == [
        f"c{100_000 + v}" for v in range(2, 7)
    ]


def test_backoff_is_full_jitter_on_a_capped_exponential() -> None:
    store, sleeps = at_v1(), Sleeps()
    store.always_rival = True
    draws: Iterator[float] = iter([1.0, 0.0, 0.25, 1.0])
    retry = RetryPolicy(max_attempts=5, base_ms=10, cap_ms=30, rng=lambda: next(draws), sleep=sleeps)
    with pytest.raises(VersionExists):
        commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), retry)
    assert sleeps == pytest.approx([0.010, 0.0, 0.0075, 0.030])


def test_retry_policy_defaults_match_the_design() -> None:
    retry = RetryPolicy()
    assert (retry.max_attempts, retry.base_ms, retry.cap_ms) == (100, 10, 1000)


def test_create_is_never_retried() -> None:
    store, sleeps = Claims(), Sleeps()
    store.seed(0, genesis(1000))
    txn = Transaction(read=None, actions=(Protocol(1, 1), Metadata("t", SMALL_SCHEMA, 2)), operation="create")
    with pytest.raises(VersionExists):
        commit(store, ROOT, txn, Clock(5000), policy(sleeps))
    assert len(store.claims) == 1
    assert sleeps == []
    assert log_keys(store, ROOT) == keys_up_to(0)


def test_case_13_create_whose_ack_was_lost_returns_version_zero() -> None:
    store = Claims()
    store.lost_ack_on = {1}
    txn = Transaction(read=None, actions=(Protocol(1, 1), Metadata("t", SMALL_SCHEMA, 2)), operation="create")
    assert commit(store, ROOT, txn, Clock(5000), policy(Sleeps())) == 0
    assert log_keys(store, ROOT) == keys_up_to(0)


def test_case_13_a_lost_ack_on_the_last_attempt_returns_our_version() -> None:
    store, sleeps = at_v1(), Sleeps()
    store.rival_on = {1, 2}
    store.lost_ack_on = {3}
    assert commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(sleeps, max_attempts=3)) == 4
    assert log_keys(store, ROOT) == keys_up_to(4)
    assert [read_commit(store, ROOT, Version(v)).actions for v in (2, 3, 4)] == [
        (Add("data/rival2", 1),),
        (Add("data/rival3", 1),),
        (Add(C, 1),),
    ]
    assert len(sleeps) == 2


def test_own_write_resolution_still_works_mid_retry_and_commits_once() -> None:
    store = at_v1()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(D, 1)))
    store.lost_ack_on = {2}
    assert commit(store, ROOT, txn, Clock(5000), policy(Sleeps())) == 3
    assert log_keys(store, ROOT) == keys_up_to(3)
    ours = [v for v in range(4) if read_commit(store, ROOT, Version(v)).actions == (Add(C, 1),)]
    assert ours == [3]


def test_every_attempt_of_one_commit_call_carries_the_same_commit_id() -> None:
    store = at_v1()
    store.rival_on = {1, 2}
    commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(Sleeps()))
    ids = {c.info.commit_id for c in store.claims}
    assert len(store.claims) == 3
    assert len(ids) == 1
    assert read_commit(store, ROOT, Version(4)).info.commit_id in ids


def test_two_commit_calls_carry_different_commit_ids() -> None:
    store = at_v1()
    commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(Sleeps()))
    commit(store, ROOT, stage(store, Add(D, 1)), Clock(5000), policy(Sleeps()))
    assert store.claims[0].info.commit_id != store.claims[1].info.commit_id


def test_a_rebased_timestamp_is_one_past_the_winner_when_the_clock_stands_still() -> None:
    store = at_v1()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(5000, Add(D, 1)))
    assert commit(store, ROOT, txn, Clock(1000), policy(Sleeps())) == 3
    snap = load_snapshot(store, ROOT)
    assert (snap.version, snap.timestamp_ms) == (3, 5001)


def test_timestamps_strictly_increase_when_the_clock_goes_backward_between_attempts() -> None:
    store = at_v1()
    store.rival_on = {1, 2, 3}
    ticks: Iterator[int] = iter(range(100_003, 0, -1000))
    assert commit(store, ROOT, stage(store, Add(C, 1)), lambda: next(ticks), policy(Sleeps())) == 5
    stamps = [read_commit(store, ROOT, Version(v)).info.timestamp_ms for v in range(6)]
    assert stamps == [1000, 1001, 100_002, 100_003, 100_004, 100_005]
    assert all(a < b for a, b in itertools.pairwise(stamps))
    assert load_snapshot(store, ROOT).version == 5


CASE_11 = [
    pytest.param([(Txn("j", 5),)], None, None, id="same-version-skips"),
    pytest.param([(Txn("j", 7),)], None, None, id="newer-version-skips"),
    pytest.param([(Txn("j", 4),)], ("ConcurrentTransaction", 2, None), None, id="older-version-conflicts"),
    pytest.param([(Txn("k", 9),)], None, 3, id="other-app-rebases"),
    pytest.param([(EVOLVED,), (Txn("j", 5),)], None, None, id="skip-runs-before-the-metadata-conflict"),
]


@pytest.mark.parametrize(("winners", "conflict", "version"), CASE_11)
def test_case_11_txn_winners(
    winners: list[tuple[Action, ...]], conflict: tuple[str, int, None] | None, version: int | None
) -> None:
    store = at_v1()
    txn = stage(store, Add(C, 1), Txn("j", 5))
    for i, actions in enumerate(winners):
        store.seed(2 + i, build_commit(1002 + i, *actions))
    if conflict is not None:
        with pytest.raises(Conflict) as raised:
            commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
        assert (raised.value.kind, raised.value.version, raised.value.path) == conflict
        assert log_keys(store, ROOT) == keys_up_to(1 + len(winners))
        return
    assert commit(store, ROOT, txn, Clock(5000), policy(Sleeps())) == version
    assert len(store.claims) == (1 if version is None else 2)
    expected_top = 1 + len(winners) if version is None else version
    assert log_keys(store, ROOT) == keys_up_to(expected_top)
    assert (C in live(store)) == (version is not None)


@pytest.mark.parametrize("logged", [None, 3, 9], ids=["none-done", "one-done", "both-done"])
def test_two_txns_for_one_app_are_refused_whatever_the_log_holds(logged: int | None) -> None:
    store = at_v1()
    if logged is not None:
        store.seed(2, build_commit(1002, Txn("a", logged)))
    txn = stage(store, Add(C, 1), Txn("a", 5), Txn("a", 1))
    with pytest.raises(ValueError, match="one Txn per app_id"):
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    assert log_keys(store, ROOT) == keys_up_to(1 if logged is None else 2)


MULTI_TXN = [
    pytest.param((Txn("j", 5), Txn("k", 1)), None, id="every-txn-done-skips"),
    pytest.param((Txn("j", 5),), ("ConcurrentTransaction", 2, None), id="one-txn-done-conflicts"),
    pytest.param(
        (Txn("j", 5), Txn("k", 0)), ("ConcurrentTransaction", 2, None), id="one-done-one-older-conflicts"
    ),
]


@pytest.mark.parametrize("rebased", [False, True], ids=["in-read", "on-rebase"])
@pytest.mark.parametrize(("winner", "conflict"), MULTI_TXN)
def test_a_commit_with_several_txns_skips_only_when_every_one_is_done(
    winner: tuple[Action, ...], conflict: tuple[str, int, None] | None, rebased: bool
) -> None:
    store = at_v1()
    if not rebased:
        store.seed(2, build_commit(1002, *winner))
    txn = stage(store, Add(C, 1), Txn("j", 5), Txn("k", 1))
    if rebased:
        store.seed(2, build_commit(1002, *winner))
    if conflict is None:
        assert commit(store, ROOT, txn, Clock(5000), policy(Sleeps())) is None
    else:
        with pytest.raises(Conflict) as raised:
            commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
        assert (raised.value.kind, raised.value.version, raised.value.path) == conflict
    assert len(store.claims) == int(rebased)
    assert log_keys(store, ROOT) == keys_up_to(2)
    assert C not in live(store)


def test_a_txn_already_in_the_read_snapshot_skips_without_any_claim() -> None:
    store = at_v1()
    store.seed(2, build_commit(1002, Txn("j", 5)))
    assert commit(store, ROOT, stage(store, Add(C, 1), Txn("j", 5)), Clock(5000), policy(Sleeps())) is None
    assert store.claims == []
    assert log_keys(store, ROOT) == keys_up_to(2)


def records(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return [r.__dict__["lakelog"] for r in caplog.records if r.name == "lakelog.commit"]


def test_commit_logs_one_record_per_call_with_outcome_attempts_and_versions(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.commit")
    store = at_v1()
    txn = stage(store, Add(C, 1))
    store.seed(2, build_commit(1002, Add(D, 1)))
    commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    [record] = records(caplog)
    assert record["outcome"] == "committed"
    assert (record["version"], record["read_version"], record["attempts"]) == (3, 1, 2)
    assert record["conflict"] is None


@pytest.mark.parametrize(
    ("winner", "outcome", "kind"),
    [((Txn("j", 5),), "skipped", None), ((Txn("j", 4),), "conflict", "ConcurrentTransaction")],
    ids=["skipped", "conflict"],
)
def test_commit_logs_skips_and_conflicts(
    caplog: pytest.LogCaptureFixture, winner: tuple[Action, ...], outcome: str, kind: str | None
) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.commit")
    store = at_v1()
    txn = stage(store, Add(C, 1), Txn("j", 5))
    store.seed(2, build_commit(1002, *winner))
    with contextlib.suppress(Conflict):
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps()))
    [record] = records(caplog)
    assert (record["outcome"], record["conflict"]) == (outcome, kind)


@pytest.mark.timeout(10)
def test_exhaustion_is_logged_as_exhausted(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.commit")
    store = at_v1()
    store.always_rival = True
    with pytest.raises(VersionExists):
        commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(Sleeps(), max_attempts=3))
    [record] = records(caplog)
    assert (record["outcome"], record["attempts"]) == ("exhausted", 3)


class ClaimedButUnreadable(MemoryStore):
    def put_if_absent(self, key: str, data: bytes) -> None:
        if "/_log/" in key and key.endswith(f"{2:020d}.json"):
            raise VersionExists(key)
        super().put_if_absent(key, data)

    def get(self, key: str) -> bytes:
        if key.endswith(f"{2:020d}.json"):
            raise NotFound(key)
        return super().get(key)


def test_a_lost_claim_whose_version_then_reads_as_missing_is_a_corrupt_table_not_our_commit() -> None:
    store = ClaimedButUnreadable()
    store.put_if_absent(f"{ROOT}/_log/{0:020d}.json", encode_commit(genesis(1000)))
    store.put_if_absent(f"{ROOT}/_log/{1:020d}.json", encode_commit(build_commit(1001, Add(A, 1), Add(B, 1))))
    with pytest.raises(CorruptTable):
        commit(store, ROOT, stage(store, Add(C, 1)), Clock(5000), policy(Sleeps()))


@pytest.mark.timeout(30)
def test_a_firehose_of_winners_exhausts_the_attempts_instead_of_catching_up_forever() -> None:
    store = Firehose(ROOT)
    put_commit(store, ROOT, 0, genesis(1000))
    put_commit(store, ROOT, 1, build_commit(1001, Add(A, 1)))
    txn = stage(store, Add(C, 1))
    put_commit(store, ROOT, 2, build_commit(1002, Add("data/fire2", 1)))
    store.next = 3
    with pytest.raises(VersionExists, match="lost all 2 attempts"):
        commit(store, ROOT, txn, Clock(5000), policy(Sleeps(), max_attempts=2))
    store.next = None
    assert C not in live(store)


@pytest.mark.parametrize(
    ("max_attempts", "base_ms", "cap_ms"),
    [(0, 10, 1000), (1, -1, 1000), (1, 10, -1)],
    ids=["no-attempts", "negative-base", "negative-cap"],
)
def test_a_retry_policy_out_of_bounds_is_refused(max_attempts: int, base_ms: int, cap_ms: int) -> None:
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=max_attempts, base_ms=base_ms, cap_ms=cap_ms)


def test_backoff_of_any_attempt_number_stays_within_the_cap() -> None:
    assert RetryPolicy(rng=lambda: 1.0).backoff_s(2**64) == 1.0
