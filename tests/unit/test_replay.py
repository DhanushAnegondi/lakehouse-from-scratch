from collections.abc import Iterator

import pytest

from lakelog.actions import Add, Commit, Metadata, Protocol, Remove, Txn, Unknown, Version
from lakelog.errors import CorruptTable, UnsupportedProtocol
from lakelog.replay import replay
from tests.builders import SMALL_SCHEMA, commit, f, genesis, log


def test_genesis_gives_an_empty_snapshot_at_version_zero() -> None:
    snap = replay(log(genesis(1000)))
    assert snap.version == 0
    assert snap.timestamp_ms == 1000
    assert snap.protocol == Protocol(1, 1)
    assert snap.metadata == Metadata("t", SMALL_SCHEMA, 2)
    assert dict(snap.files) == {}
    assert dict(snap.txns) == {}
    assert dict(snap.tombstones) == {}


def test_add_add_remove_folds_to_the_surviving_file() -> None:
    a, b = Add("data/a", 1), Add("data/b", 2)
    commits = log(genesis(1000), commit(1001, a), commit(1002, b), commit(1003, Remove("data/a")))
    assert dict(replay(commits[:2]).files) == {"data/a": a}
    assert dict(replay(commits[:3]).files) == {"data/a": a, "data/b": b}
    snap = replay(commits)
    assert dict(snap.files) == {"data/b": b}
    assert (snap.version, snap.timestamp_ms) == (3, 1003)


def test_remove_of_a_live_path_tombstones_it_at_the_commit_time() -> None:
    snap = replay(log(genesis(1000), commit(1001, Add("data/a", 1)), commit(1500, Remove("data/a"))))
    assert dict(snap.files) == {}
    assert dict(snap.tombstones) == {"data/a": 1500}


def test_re_adding_a_tombstoned_path_clears_its_tombstone() -> None:
    a = Add("data/a", 7)
    commits = log(
        genesis(1000), commit(1001, Add("data/a", 1)), commit(1002, Remove("data/a")), commit(1003, a)
    )
    snap = replay(commits)
    assert dict(snap.files) == {"data/a": a}
    assert dict(snap.tombstones) == {}


def test_remove_of_a_never_added_path_is_a_no_op() -> None:
    a = Add("data/a", 1)
    snap = replay(log(genesis(1000), commit(1001, a), commit(1002, Remove("data/x"))))
    assert dict(snap.files) == {"data/a": a}
    assert dict(snap.tombstones) == {}
    assert snap.version == 2


def test_remove_of_a_tombstoned_path_keeps_the_first_tombstone_time() -> None:
    commits = log(
        genesis(1000),
        commit(1001, Add("data/a", 1)),
        commit(1002, Remove("data/a")),
        commit(1003, Remove("data/a")),
    )
    assert dict(replay(commits).tombstones) == {"data/a": 1002}


def test_a_later_add_of_a_live_path_replaces_its_entry() -> None:
    newer = Add("data/a", 20)
    snap = replay(log(genesis(1000), commit(1001, Add("data/a", 10)), commit(1002, newer)))
    assert dict(snap.files) == {"data/a": newer}


def test_latest_txn_per_app_wins_even_when_its_version_is_lower() -> None:
    commits = log(
        genesis(1000),
        commit(1001, Txn("a", 5, "c5"), Txn("b", 1)),
        commit(1002, Txn("a", 3, "c3")),
    )
    assert dict(replay(commits).txns) == {"a": Txn("a", 3, "c3"), "b": Txn("b", 1)}


def test_latest_metadata_and_protocol_replace_the_previous_ones() -> None:
    wider = Metadata("t", (*SMALL_SCHEMA, f(2, "b", "int64")), 3)
    snap = replay(log(genesis(1000), commit(1001, wider, Protocol(1, 2))))
    assert snap.metadata == wider
    assert snap.protocol == Protocol(1, 2)


def test_snapshot_mappings_are_read_only() -> None:
    commits = log(genesis(1000), commit(1001, Add("data/a", 1), Txn("a", 1)), commit(1002, Remove("data/a")))
    snap = replay(commits)
    with pytest.raises(TypeError):
        snap.files["data/b"] = Add("data/b", 1)  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.txns["b"] = Txn("b", 1)  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.tombstones["data/a"] = 0  # type: ignore[index]
    assert (dict(snap.txns), dict(snap.tombstones)) == ({"a": Txn("a", 1)}, {"data/a": 1002})


def test_replaying_twice_gives_equal_snapshots() -> None:
    commits = log(genesis(1000), commit(1001, Add("data/a", 1), Txn("a", 1)), commit(1002, Remove("data/a")))
    assert replay(commits) == replay(commits)


@pytest.mark.parametrize(
    "commits",
    [
        [],
        [(Version(1), genesis(1000))],
        [(Version(0), genesis(1000)), (Version(1), commit(1001)), (Version(3), commit(1003))],
        [(Version(0), genesis(1000)), (Version(1), commit(1001)), (Version(1), commit(1002))],
        log(commit(1000, Metadata("t", SMALL_SCHEMA, 2), op="create")),
        log(commit(1000, Protocol(1, 1), op="create")),
        log(commit(1000, Metadata("t", SMALL_SCHEMA, 2), op="create"), commit(1001, Protocol(1, 1))),
        log(commit(1000, Protocol(1, 1), op="create"), commit(1001, Metadata("t", SMALL_SCHEMA, 2))),
        log(genesis(1000), commit(1000)),
        log(genesis(1000), commit(1002), commit(1001)),
        log(genesis(1000), commit(1001, Unknown("domain_metadata"))),
    ],
    ids=[
        "empty",
        "starts-at-one",
        "gap",
        "duplicate-version",
        "v0-without-protocol",
        "v0-without-metadata",
        "v0-without-protocol-that-v1-supplies",
        "v0-without-metadata-that-v1-supplies",
        "equal-timestamps",
        "timestamp-goes-back",
        "unknown-tag-in-a-v1-log",
    ],
)
def test_replay_raises_corrupt_table(commits: list[tuple[Version, Commit]]) -> None:
    with pytest.raises(CorruptTable):
        replay(commits)


def test_a_commit_after_a_base_must_be_stamped_after_the_base() -> None:
    base = replay(log(genesis(1000), commit(1005)))
    with pytest.raises(CorruptTable):
        replay([(Version(2), commit(1005))], base)


def test_protocol_gate_wins_over_an_unknown_tag_in_the_same_commit() -> None:
    commits = log(genesis(1000), commit(1001, Unknown("domain_metadata"), Protocol(2, 2)))
    with pytest.raises(UnsupportedProtocol):
        replay(commits)


def test_protocol_gate_stops_before_pulling_later_commits() -> None:
    def lazy() -> Iterator[tuple[Version, Commit]]:
        yield Version(0), genesis(1000)
        yield Version(1), commit(1001, Protocol(2, 2))
        raise AssertionError("replay pulled a commit past the reader-version bump")

    with pytest.raises(UnsupportedProtocol):
        replay(lazy())
