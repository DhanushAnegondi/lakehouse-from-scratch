from pathlib import Path

import pytest

from lakelog.actions import Version
from lakelog.errors import CorruptTable, NotFound
from lakelog.log import load_snapshot, version_at
from lakelog.store import LocalStore, MemoryStore, ObjectStore
from lakelog.table import Table
from tests.builders import Clock, log_key
from tests.checkpoints import SCHEMA, Requests, batch, grown

STAMPS = [1000, 5000, 5001, 5002, 6000]


@pytest.fixture(params=["memory", "local"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> ObjectStore:
    return MemoryStore() if request.param == "memory" else LocalStore(tmp_path)


def skewed(store: ObjectStore) -> Table:
    clock = Clock(1000)
    table = Table.create(store, "t", SCHEMA, clock=clock)
    for i, now in enumerate([5000, 3000, 4000, 6000]):
        clock.now = now
        table.append(batch(i))
    return table


def test_a_clock_going_backward_still_stamps_strictly_increasing_times(store: ObjectStore) -> None:
    table = skewed(store)
    assert [info.timestamp_ms for _, info in reversed(table.history())] == STAMPS


@pytest.mark.parametrize(
    ("as_of", "version"),
    [(1000, 0), (3000, 0), (4999, 0), (5000, 1), (5001, 2), (5500, 3), (6000, 4)],
)
def test_as_of_resolves_to_the_highest_version_stamped_at_or_before_it(
    store: ObjectStore, as_of: int, version: int
) -> None:
    skewed(store)
    assert Table.open(store, "t").snapshot(as_of=as_of).version == version
    assert Table.open(store, "t").scan(as_of=as_of).equals(Table.open(store, "t").scan(Version(version)))


@pytest.mark.parametrize("as_of", [999, 6001], ids=["before-version-zero", "after-the-latest"])
def test_as_of_outside_the_stamped_range_is_not_found(store: ObjectStore, as_of: int) -> None:
    skewed(store)
    with pytest.raises(NotFound):
        Table.open(store, "t").snapshot(as_of=as_of)
    with pytest.raises(NotFound):
        Table.open(store, "t").scan(as_of=as_of)


def test_passing_both_a_version_and_as_of_is_a_value_error(store: ObjectStore) -> None:
    table = skewed(store)
    with pytest.raises(ValueError):
        table.snapshot(Version(1), as_of=1)
    with pytest.raises(ValueError):
        table.scan(Version(1), as_of=1)


def test_an_as_of_answer_never_changes_once_given(store: ObjectStore) -> None:
    table = skewed(store)
    assert table.snapshot(as_of=5500).version == 3
    table.clock = Clock(5600)
    table.append(batch(9))
    table.clock = Clock(7000)
    table.append(batch(10))
    assert [info.timestamp_ms for _, info in table.history()[:2]] == [7000, 6001]
    assert table.snapshot(as_of=5500).version == 3
    assert table.snapshot(as_of=6000).version == 4
    assert table.snapshot(as_of=6001).version == 5
    assert table.snapshot(as_of=6999).version == 5
    assert Table.open(store, "t").snapshot(as_of=7000).version == 6


def test_as_of_across_a_hole_below_the_latest_is_corrupt_not_a_wrong_version(store: ObjectStore) -> None:
    table = grown(store, 6)
    table.snapshot()
    for v in range(1, 6):
        store.delete(log_key("t", v))
    with pytest.raises(CorruptTable):
        table.snapshot(as_of=1003)


def test_as_of_with_version_zero_missing_below_the_latest_is_corrupt(store: ObjectStore) -> None:
    table = grown(store, 12)
    table.snapshot()
    store.delete(log_key("t", 0))
    with pytest.raises(CorruptTable):
        table.snapshot(as_of=1005)
    with pytest.raises(CorruptTable):
        version_at(store, "t", 1005, load_snapshot(store, "t"))


def test_as_of_before_a_table_of_one_version_is_not_found_without_reading_version_zero() -> None:
    inner = MemoryStore()
    table = Table.create(inner, "t", SCHEMA, clock=Clock(1000))
    table.snapshot()
    store = table.store = Requests(inner)
    with pytest.raises(NotFound):
        table.snapshot(as_of=999)
    assert store.gets() == [log_key("t", 1)]


def test_a_pinned_or_as_of_read_of_the_cached_latest_version_returns_the_cache() -> None:
    inner = MemoryStore()
    table = grown(inner, 25)
    latest = table.snapshot()
    store = table.store = Requests(inner)
    assert table.snapshot(Version(25)) == latest
    assert store.calls == []
    assert table.snapshot(as_of=latest.timestamp_ms) == latest
    assert store.calls == [("get", log_key("t", 26))]
