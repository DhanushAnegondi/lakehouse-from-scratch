import pyarrow as pa
import pytest

from lakelog.actions import Add, Remove, Version
from lakelog.errors import CorruptTable
from lakelog.log import catch_up, load_snapshot
from lakelog.replay import replay
from lakelog.store import MemoryStore, ObjectInfo
from lakelog.table import Table
from tests.builders import A, B, C, Clock, D, Firehose, commit, genesis, log, put_commit

LOG = log(
    genesis(1000),
    commit(1001, Add(A, 1), Add(B, 1)),
    commit(1002, Add(C, 1)),
    commit(1003, Remove(A), Add(D, 1)),
)


class NoList(MemoryStore):
    def list(self, prefix: str) -> list[ObjectInfo]:
        raise AssertionError("catch-up must probe with GETs, never LIST")


class HidesOnce(MemoryStore):
    def __init__(self, hidden: str) -> None:
        super().__init__()
        self.hidden: str | None = hidden

    def list(self, prefix: str) -> list[ObjectInfo]:
        found = super().list(prefix)
        if self.hidden is not None and prefix.endswith("_log/"):
            hidden, self.hidden = self.hidden, None
            return [o for o in found if o.key != hidden]
        return found


class Gets(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.keys: list[str] = []

    def get(self, key: str) -> bytes:
        self.keys.append(key)
        return super().get(key)


def fill(store: MemoryStore) -> MemoryStore:
    for version, c in LOG:
        put_commit(store, "t", version, c)
    return store


def test_catch_up_reads_every_newer_commit_in_order_and_returns_them_as_winners() -> None:
    snap, winners = catch_up(fill(MemoryStore()), "t", replay(LOG[:2]))
    assert snap == replay(LOG)
    assert winners == LOG[2:]
    assert set(snap.files) == {B, C, D}


def test_catch_up_uses_the_lost_version_the_loser_already_read_and_gets_only_the_rest() -> None:
    store = Gets()
    fill(store)
    snap, winners = catch_up(store, "t", replay(LOG[:2]), LOG[2][1])
    assert (snap, winners) == (replay(LOG), LOG[2:])
    assert store.keys == [f"t/_log/{v:020d}.json" for v in (3, 4)]


def test_catch_up_with_nothing_newer_returns_the_base_and_no_winners() -> None:
    base = replay(LOG)
    snap, winners = catch_up(fill(MemoryStore()), "t", base)
    assert snap == base
    assert winners == []


def test_catch_up_never_lists_the_log() -> None:
    snap, _ = catch_up(fill(NoList()), "t", replay(LOG[:1]))
    assert snap.version == 3


def test_catch_up_leaves_the_base_snapshot_unchanged() -> None:
    base = replay(LOG[:2])
    files, tombstones = dict(base.files), dict(base.tombstones)
    catch_up(fill(MemoryStore()), "t", base)
    assert (dict(base.files), dict(base.tombstones)) == (files, tombstones)


def test_load_snapshot_is_complete_when_a_lagging_list_hides_a_middle_version_once() -> None:
    store = fill(HidesOnce("t/_log/00000000000000000002.json"))
    snap = load_snapshot(store, "t")
    assert snap == replay(LOG)
    assert C in snap.files


def test_load_snapshot_of_a_true_hole_below_the_listed_max_raises_corrupt_table() -> None:
    store = fill(MemoryStore())
    store.delete("t/_log/00000000000000000002.json")
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")


def test_replay_on_a_base_starts_at_the_next_version() -> None:
    with pytest.raises(CorruptTable):
        replay(LOG[3:], base=replay(LOG[:2]))


def test_replay_on_a_base_requires_a_timestamp_after_the_base() -> None:
    stale = (Version(2), commit(1001, Add(C, 1)))
    with pytest.raises(CorruptTable):
        replay([stale], base=replay(LOG[:2]))


def test_replay_of_no_commits_on_a_base_is_the_base() -> None:
    base = replay(LOG[:2])
    assert replay([], base=base) == base


def test_catch_up_of_an_undecodable_winner_raises_corrupt_table() -> None:
    store = fill(MemoryStore())
    store.put_if_absent("t/_log/00000000000000000004.json", b"not json\n")
    with pytest.raises(CorruptTable):
        catch_up(store, "t", replay(LOG))


def test_catch_up_stops_at_its_limit_with_the_consistent_snapshot_reached_so_far() -> None:
    store = Gets()
    fill(store)
    snap, winners = catch_up(store, "t", replay(LOG[:1]), limit=2)
    assert (snap, winners) == (replay(LOG[:3]), LOG[1:3])
    assert len(store.keys) == 2


def test_catch_up_counts_the_lost_version_toward_its_limit() -> None:
    store = Gets()
    fill(store)
    snap, winners = catch_up(store, "t", replay(LOG[:1]), LOG[1][1], limit=1)
    assert (snap, winners) == (replay(LOG[:2]), LOG[1:2])
    assert store.keys == []


@pytest.mark.timeout(30)
def test_a_warm_handle_returns_a_snapshot_while_writers_outrun_its_reads() -> None:
    store = Firehose("t", max_log_gets=100_000)
    table = Table.create(store, "t", pa.schema([("id", pa.string())]), clock=Clock(1000))
    table.snapshot()
    put_commit(store, "t", 1, commit(1001, Add("data/fire1", 1)))
    store.next = 2
    first = table.snapshot()
    second = table.snapshot()
    store.next = None
    assert 0 < first.version < second.version
    assert first == load_snapshot(store, "t", first.version)
