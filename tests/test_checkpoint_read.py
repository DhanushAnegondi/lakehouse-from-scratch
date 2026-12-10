import logging
from collections.abc import Callable
from pathlib import Path

import pytest

from lakelog.actions import Add, Version
from lakelog.errors import CorruptTable, NotFound
from lakelog.log import load_snapshot
from lakelog.store import LocalStore, MemoryStore, ObjectStore
from lakelog.table import Table
from tests.builders import Firehose, commit, genesis, log_key, put_commit
from tests.checkpoints import (
    STALE,
    Requests,
    Rows,
    ckpt_key,
    doctor,
    grown,
    pointer_key,
    replayed,
    warnings,
    with_extra_column,
)


@pytest.fixture(params=["memory", "local"])
def store(request: pytest.FixtureRequest, tmp_path: Path) -> ObjectStore:
    return MemoryStore() if request.param == "memory" else LocalStore(tmp_path)


@pytest.fixture(autouse=True)
def capture_checkpoint_logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="lakelog.checkpoint")


def logs(*versions: int) -> list[str]:
    return [log_key("t", v) for v in versions]


def test_a_cold_latest_load_reads_pointer_checkpoint_and_tail_with_no_list(store: ObjectStore) -> None:
    grown(store, 25)
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 0
    expected = [pointer_key("t"), ckpt_key("t", 20), *logs(20, 21, 22, 23, 24, 25, 26)]
    assert sorted(counted.gets()) == sorted(expected)


@pytest.mark.parametrize(
    ("version", "anchor", "tail", "lists"),
    [
        (17, 10, range(10, 18), 1),
        (20, 20, range(20, 21), 0),
        (25, 20, range(20, 26), 0),
        (10, 10, range(10, 11), 1),
        (5, None, range(6), 1),
    ],
    ids=[
        "below-the-pointer",
        "on-the-pointer",
        "above-the-pointer",
        "on-an-older-checkpoint",
        "below-every-checkpoint",
    ],
)
def test_a_pinned_load_anchors_on_the_pointer_within_stale_else_lists_once(
    store: ObjectStore, version: int, anchor: int | None, tail: range, lists: int
) -> None:
    grown(store, 25)
    counted = Requests(store)
    assert load_snapshot(counted, "t", Version(version)) == replayed(store, "t", version)
    assert counted.lists() == lists
    expected = [pointer_key("t"), *([] if anchor is None else [ckpt_key("t", anchor)]), *logs(*tail)]
    assert sorted(counted.gets()) == sorted(expected)


def checkpointed_at_7_and_23(top: int) -> MemoryStore:
    store = MemoryStore()
    put_commit(store, "t", 0, genesis(1000))
    for v in range(1, top + 1):
        put_commit(store, "t", v, commit(1000 + v, Add(f"data/{v}", 1)))
        if v in (7, 23):
            assert Table.open(store, "t").checkpoint() == v
    return store


@pytest.mark.parametrize(
    ("version", "anchor", "lists"),
    [(25, 23, 0), (122, 23, 0), (123, 23, 1), (20, 7, 1), (7, 7, 1), (5, None, 1)],
    ids=[
        "above-the-pointer",
        "stale-minus-one-above",
        "stale-above",
        "between",
        "on-the-older",
        "below-both",
    ],
)
def test_pinned_load_anchors_on_newest_checkpoint_below(
    version: int, anchor: int | None, lists: int, caplog: pytest.LogCaptureFixture
) -> None:
    store = checkpointed_at_7_and_23(125)
    counted = Requests(store)
    assert load_snapshot(counted, "t", Version(version)) == replayed(store, "t", version)
    assert counted.lists() == lists
    start = 0 if anchor is None else anchor
    expected = [
        pointer_key("t"),
        *([] if anchor is None else [ckpt_key("t", anchor)]),
        *logs(*range(start, version + 1)),
    ]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == []


def ckpt20(edit: Callable[[bytes], bytes]) -> Callable[[ObjectStore], None]:
    return lambda s: s.put(ckpt_key("t", 20), edit(s.get(ckpt_key("t", 20))))


def header(field: str, value: object) -> Callable[[Rows], None]:
    def edit(rows: Rows) -> None:
        for r in rows:
            if r["header"] is not None:
                r["header"][field] = value

    return edit


def reader_two(rows: Rows) -> None:
    for r in rows:
        if r["protocol"] is not None:
            r["protocol"] = {"min_reader_version": 2, "min_writer_version": 2}


def newer_than_the_log(s: ObjectStore) -> None:
    s.put(ckpt_key("t", 30), doctor(s.get(ckpt_key("t", 20)), header("version", 30)))
    s.put(pointer_key("t"), b'{"version":30}')


DAMAGE: dict[str, Callable[[ObjectStore], None]] = {
    "torn-half": ckpt20(lambda b: b[: len(b) // 2]),
    "not-parquet": ckpt20(lambda b: b"garbage"),
    "header-count-off-by-one": ckpt20(lambda b: doctor(b, header("adds", 19))),
    "extra-column": ckpt20(with_extra_column),
    "another-history": lambda s: s.put(
        ckpt_key("t", 20), grown(MemoryStore(), 25).store.get(ckpt_key("t", 20))
    ),
    "foreign-timestamp": ckpt20(lambda b: doctor(b, header("timestamp_ms", 1))),
    "header-version-not-its-key": ckpt20(lambda b: doctor(b, header("version", 30))),
    "reader-two-protocol": ckpt20(lambda b: doctor(b, reader_two)),
    "checkpoint-deleted": lambda s: s.delete(ckpt_key("t", 20)),
    "newer-than-any-commit": newer_than_the_log,
    "pointer-to-a-missing-checkpoint": lambda s: s.put(pointer_key("t"), b'{"version":30}'),
}


@pytest.mark.parametrize("damage", DAMAGE.values(), ids=DAMAGE.keys())
def test_a_damaged_checkpoint_or_pointer_falls_back_to_the_log_with_a_warning(
    store: ObjectStore, damage: Callable[[ObjectStore], None], caplog: pytest.LogCaptureFixture
) -> None:
    grown(store, 25)
    damage(store)
    assert load_snapshot(store, "t") == replayed(store, "t", 25)
    assert Table.open(store, "t").snapshot() == replayed(store, "t", 25)
    for version in (20, 23, 25):
        assert load_snapshot(store, "t", Version(version)) == replayed(store, "t", version)
    assert warnings(caplog)


UNPARSABLE = {
    "pointer-torn": b"{",
    "pointer-version-true": b'{"version": true}',
    "pointer-version-float": b'{"version": 20.0}',
    "pointer-version-negative": b'{"version": -1}',
    "pointer-not-an-object": b"[20]",
    "pointer-version-2**63": b'{"version": 9223372036854775808}',
}


@pytest.mark.parametrize("data", UNPARSABLE.values(), ids=UNPARSABLE.keys())
def test_an_unparsable_pointer_is_warned_about_and_only_listed_checkpoints_are_fetched(
    store: ObjectStore, data: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    grown(store, 25)
    store.put(pointer_key("t"), data)
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 1
    expected = [pointer_key("t"), ckpt_key("t", 20), *logs(*range(20, 27))]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == ["invalid"]


def test_a_pointer_or_pinned_version_too_long_for_a_file_name_never_reaches_the_store(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = LocalStore(tmp_path)
    grown(store, 25)
    store.put(pointer_key("t"), b'{"version":%d}' % 10**300)
    assert load_snapshot(store, "t") == replayed(store, "t", 25)
    assert warnings(caplog) == ["invalid"]
    for version in (2**63, 10**300):
        counted = Requests(store)
        with pytest.raises(NotFound):
            load_snapshot(counted, "t", Version(version))
        assert counted.calls == []


def test_an_invalid_newest_listed_checkpoint_falls_back_to_the_next_listed_one(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = MemoryStore()
    grown(store, 35)
    store.delete(pointer_key("t"))
    store.put(ckpt_key("t", 30), store.get(ckpt_key("t", 30))[:100])
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 35)
    assert counted.lists() == 1
    expected = [pointer_key("t"), ckpt_key("t", 30), ckpt_key("t", 20), *logs(*range(20, 37))]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == ["invalid"]


def test_a_torn_pointed_checkpoint_is_read_and_warned_about_once(caplog: pytest.LogCaptureFixture) -> None:
    store = MemoryStore()
    grown(store, 25)
    store.put(ckpt_key("t", 20), b"torn")
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 1
    expected = [pointer_key("t"), ckpt_key("t", 20), ckpt_key("t", 10), *logs(*range(10, 27))]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == ["invalid"]


def test_a_missing_pointer_re_anchors_from_one_list_without_a_warning(
    store: ObjectStore, caplog: pytest.LogCaptureFixture
) -> None:
    grown(store, 25)
    store.delete(pointer_key("t"))
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 1
    expected = [pointer_key("t"), ckpt_key("t", 20), *logs(20, 21, 22, 23, 24, 25, 26)]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == []


def test_a_regressed_pointer_within_stale_is_used_as_is() -> None:
    store = MemoryStore()
    grown(store, 25)
    store.put(pointer_key("t"), b'{"version":10}')
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 25)
    assert counted.lists() == 0
    assert len(counted.gets()) == 3 + 15 + 1


@pytest.mark.parametrize(
    ("top", "anchors", "gets"),
    [(130, [20, 130], 3 + STALE + 2 + 1), (125, [20], 3 + STALE + 5 + 1)],
    ids=["a-checkpoint-above-the-cut", "none-above-the-cut"],
)
def test_a_regressed_pointer_beyond_stale_re_anchors_above_the_cut_and_never_at_or_below_it(
    top: int, anchors: list[int], gets: int, caplog: pytest.LogCaptureFixture
) -> None:
    store = MemoryStore()
    grown(store, top)
    store.put(pointer_key("t"), b'{"version":20}')
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", top)
    assert counted.lists() == 1
    assert [k for k in counted.gets() if k.endswith(".checkpoint.parquet")] == [
        ckpt_key("t", c) for c in anchors
    ]
    assert len(counted.gets()) == gets
    assert "pointer_stale" in warnings(caplog)


def frozen_at_ten(store: MemoryStore) -> Table:
    table = grown(store, 10)
    for v in range(11, 1211):
        put_commit(store, "t", v, commit(2000 + v, Add(f"data/h{v}", 1)))
    return table


def test_a_frozen_pointer_still_reads_the_exact_latest_with_one_list(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = MemoryStore()
    frozen_at_ten(store)
    counted = Requests(store)
    assert load_snapshot(counted, "t") == replayed(store, "t", 1210)
    assert counted.lists() == 1
    assert len(counted.gets()) == 1 + 1 + 1 + STALE + 1100 + 1
    assert "pointer_stale" in warnings(caplog)
    assert Table.open(store, "t").snapshot(as_of=2000 + 1210).version == 1210


def test_a_warm_snapshot_whose_catch_up_is_cut_reloads_the_exact_latest() -> None:
    store = MemoryStore()
    table = frozen_at_ten(store)
    assert table.snapshot() == replayed(store, "t", 1210)


def test_a_firehose_reader_returns_a_committed_state_after_two_cuts_with_one_list(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = Firehose("t")
    put_commit(store, "t", 0, genesis(1000))
    for v in range(1, 11):
        put_commit(store, "t", v, commit(1000 + v, Add(f"data/{v}", 1)))
    assert Table.open(store, "t").checkpoint() == 10
    store.next = 11
    counted = Requests(store)
    snap = load_snapshot(counted, "t")
    store.next = None
    m = snap.version - 1000
    assert counted.lists() == 1
    assert store.log_gets <= STALE + 1000 + (m - 110) + 3
    assert snap == replayed(store, "t", snap.version)
    found = warnings(caplog)
    assert found.index("pointer_stale") < found.index("tail_cut")


@pytest.mark.parametrize(
    ("damage", "c20_gets", "warned"),
    [
        (lambda s: s.delete(ckpt_key("t", 20)), 0, []),
        (lambda s: s.put(ckpt_key("t", 20), b"torn"), 1, ["invalid"]),
    ],
    ids=["deleted", "torn-and-listed"],
)
def test_a_pinned_load_with_its_checkpoint_damaged_anchors_on_the_next_listed_one(
    damage: Callable[[ObjectStore], None], c20_gets: int, warned: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    store = MemoryStore()
    grown(store, 35)
    damage(store)
    counted = Requests(store)
    assert load_snapshot(counted, "t", Version(25)) == replayed(store, "t", 25)
    assert counted.lists() == 1
    expected = [pointer_key("t"), *[ckpt_key("t", 20)] * c20_gets, ckpt_key("t", 10), *logs(*range(10, 26))]
    assert sorted(counted.gets()) == sorted(expected)
    assert warnings(caplog) == warned


def test_a_pinned_load_past_the_latest_with_its_checkpoint_damaged_lists_once() -> None:
    store = MemoryStore()
    grown(store, 25)
    store.delete(ckpt_key("t", 20))
    counted = Requests(store)
    with pytest.raises(NotFound):
        load_snapshot(counted, "t", Version(26))
    assert counted.lists() == 1


def test_a_pinned_load_past_the_latest_is_not_found_and_over_a_hole_is_corrupt(store: ObjectStore) -> None:
    grown(store, 25)
    with pytest.raises(NotFound):
        load_snapshot(store, "t", Version(26))
    store.delete(log_key("t", 23))
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t", Version(25))
    assert load_snapshot(store, "t", Version(22)) == replayed(store, "t", 22)


def test_a_hole_above_the_pointed_checkpoint_ends_latest_reads_below_it(store: ObjectStore) -> None:
    grown(store, 25)
    store.delete(log_key("t", 23))
    assert load_snapshot(store, "t") == replayed(store, "t", 22)  # accepted cost, design 03 section 6
    store.delete(pointer_key("t"))
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")


class LandsAfterTheMiss(Requests):
    def __init__(self, inner: ObjectStore, version: int) -> None:
        super().__init__(inner)
        self.version: int | None = version

    def get(self, key: str) -> bytes:
        try:
            return super().get(key)
        except NotFound:
            if self.version is not None and key == log_key("t", self.version):
                put_commit(self.inner, "t", self.version, commit(5000, Add("data/late", 1)))
                self.version = None
            raise


@pytest.mark.parametrize("top", [5, 25], ids=["no-checkpoint", "past-a-checkpoint"])
def test_a_pinned_load_of_a_version_landing_between_its_404_and_the_list_returns_it(top: int) -> None:
    inner = MemoryStore()
    grown(inner, top)
    assert load_snapshot(LandsAfterTheMiss(inner, top + 1), "t", Version(top + 1)) == replayed(
        inner, "t", top + 1
    )


def test_open_checks_existence_with_one_get_of_version_zero_and_no_list() -> None:
    store = MemoryStore()
    grown(store, 3)
    counted = Requests(store)
    Table.open(counted, "t")
    assert counted.calls == [("get", log_key("t", 0))]
    empty = Requests(MemoryStore())
    with pytest.raises(NotFound):
        Table.open(empty, "t")
    assert empty.lists() == 0
