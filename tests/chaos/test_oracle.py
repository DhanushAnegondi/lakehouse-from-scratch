import dataclasses
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import (
    Action,
    Add,
    Commit,
    CommitInfo,
    Metadata,
    Protocol,
    Remove,
    schema_from_arrow,
    schema_to_arrow,
)
from lakelog.conflict import Isolation
from lakelog.errors import CorruptTable
from lakelog.log import write_checkpoint
from lakelog.replay import replay
from lakelog.store import MemoryStore
from tests.builders import put_commit
from tests.chaos.harness import ROOT, SCHEMA
from tests.chaos.oracle import Observed, Op, observe, verify, verify_checkpoints

FIELDS = schema_from_arrow(SCHEMA)


class History:
    def __init__(self) -> None:
        self.store = MemoryStore()
        self.version = 0
        put_commit(
            self.store,
            ROOT,
            0,
            Commit(CommitInfo(1000, "create", "c0"), (Protocol(1, 1), Metadata("t", FIELDS, 3))),
        )

    def file(self, name: str, *rows: tuple[str, int]) -> Add:
        data = pa.Table.from_pylist([{"id": i, "bucket": b} for i, b in rows], schema=SCHEMA)
        sink = pa.BufferOutputStream()
        pq.write_table(data.cast(schema_to_arrow(FIELDS)), sink)
        self.store.put(f"{ROOT}/data/{name}", sink.getvalue().to_pybytes())
        return Add(f"data/{name}", 1)

    def commit(self, operation: str, *actions: Action, read_version: int | None = None, cid: str = "") -> int:
        self.version += 1
        info = CommitInfo(
            1000 + self.version, operation, cid or f"c{self.version}", read_version=read_version
        )
        put_commit(self.store, ROOT, self.version, Commit(info, actions))
        return self.version

    def seen(self) -> Observed:
        return observe(self.store, ROOT)


def append(writer: str, version: int, *rows: str) -> Op:
    return Op(writer, "append", "acked", version, rows)


def delete(version: int, bucket: int, isolation: Isolation = "write_serializable") -> Op:
    return Op("d", "delete", "acked", version, buckets=(bucket,), isolation=isolation)


def two_appends_and_a_delete() -> tuple[History, list[Op]]:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    fb = h.file("fb", ("b1", 1), ("b2", 2))
    h.commit("append", fa)
    h.commit("append", fb)
    h.commit(
        "delete",
        Remove(fa.path),
        Remove(fb.path),
        h.file("fa2", ("a1", 0)),
        h.file("fb2", ("b2", 2)),
        read_version=2,
    )
    return h, [append("a", 1, "a1", "a2"), append("b", 2, "b1", "b2"), delete(3, 1)]


def delete_over_a_later_append(isolation: Isolation, later_bucket: int = 1) -> tuple[History, list[Op]]:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    h.commit("append", fa)
    h.commit("append", h.file("fc", ("c1", later_bucket)))
    h.commit("delete", Remove(fa.path), h.file("fa2", ("a1", 0)), read_version=1)
    return h, [append("a", 1, "a1", "a2"), append("c", 2, "c1"), delete(3, 1, isolation)]


def test_a_serial_history_passes() -> None:
    h, journal = two_appends_and_a_delete()
    verify(h.seen(), journal)


def test_a_write_serializable_delete_ordered_before_a_later_blind_append_passes() -> None:
    h, journal = delete_over_a_later_append("write_serializable")
    verify(h.seen(), journal)


def test_o1_a_listing_with_a_gap_fails() -> None:
    h, journal = two_appends_and_a_delete()
    seen = h.seen()
    with pytest.raises(AssertionError, match="O1"):
        verify(dataclasses.replace(seen, listed=[0, 1, 3]), journal)


def test_o1_timestamps_that_do_not_increase_fail() -> None:
    h, journal = two_appends_and_a_delete()
    seen = h.seen()
    v2, c2 = seen.log[2]
    stale = Commit(dataclasses.replace(c2.info, timestamp_ms=1), c2.actions)
    with pytest.raises(CorruptTable):
        verify(dataclasses.replace(seen, log=[*seen.log[:2], (v2, stale), *seen.log[3:]]), journal)


def test_o2_a_commit_id_landing_twice_fails() -> None:
    h = History()
    h.commit("append", h.file("fa", ("a1", 0)), cid="same")
    h.commit("append", h.file("fb", ("b1", 0)), cid="same")
    with pytest.raises(AssertionError, match="O2"):
        verify(h.seen(), [append("a", 1, "a1"), append("b", 2, "b1")])


def test_o3_an_ack_for_a_version_holding_other_rows_fails() -> None:
    h, journal = two_appends_and_a_delete()
    with pytest.raises(AssertionError, match="O3"):
        verify(h.seen(), [append("a", 2, "a1", "a2"), journal[2]])


def test_o3_a_delete_commit_nobody_acked_fails() -> None:
    h, journal = two_appends_and_a_delete()
    with pytest.raises(AssertionError, match="O3"):
        verify(h.seen(), journal[:2])


def test_o4_a_stale_remove_fails() -> None:
    h = History()
    fa = h.file("fa", ("a1", 1))
    h.commit("append", fa)
    h.commit("delete", Remove(fa.path), read_version=1)
    h.commit("delete", Remove(fa.path), read_version=1)
    with pytest.raises(AssertionError, match="O4"):
        verify(h.seen(), [append("a", 1, "a1"), delete(2, 1), delete(3, 1)])


def test_o5_a_rewrite_that_invents_a_row_fails() -> None:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    h.commit("append", fa)
    h.commit("delete", Remove(fa.path), h.file("fa2", ("a1", 0), ("zz", 0)), read_version=1)
    with pytest.raises(AssertionError, match="O5"):
        verify(h.seen(), [append("a", 1, "a1", "a2"), delete(2, 1)])


def test_o5_a_delete_that_drops_a_row_outside_its_filter_fails() -> None:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    h.commit("append", fa)
    h.commit("delete", Remove(fa.path), read_version=1)
    with pytest.raises(AssertionError, match="O5"):
        verify(h.seen(), [append("a", 1, "a1", "a2"), delete(2, 1)])


def test_o6_a_write_serializable_delete_that_eats_a_later_append_fails() -> None:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    fc = h.file("fc", ("c1", 1))
    h.commit("append", fa)
    h.commit("append", fc)
    h.commit("delete", Remove(fa.path), Remove(fc.path), h.file("fa2", ("a1", 0)), read_version=1)
    with pytest.raises(AssertionError, match="O6"):
        verify(h.seen(), [append("a", 1, "a1", "a2"), append("c", 2, "c1"), delete(3, 1)])


def test_o6_a_serializable_delete_committed_over_a_later_append_fails() -> None:
    h, journal = delete_over_a_later_append("serializable")
    with pytest.raises(AssertionError, match="O6"):
        verify(h.seen(), journal)


def test_a_serializable_delete_rebased_over_a_later_append_its_filter_does_not_match_passes() -> None:
    h, journal = delete_over_a_later_append("serializable", later_bucket=2)
    verify(h.seen(), journal)


def test_o6_a_delete_without_a_read_version_fails() -> None:
    h = History()
    fa = h.file("fa", ("a1", 1))
    h.commit("append", fa)
    h.commit("delete", Remove(fa.path))
    with pytest.raises(AssertionError, match="O6"):
        verify(h.seen(), [append("a", 1, "a1"), delete(2, 1)])


def test_o7_rows_appended_twice_fail() -> None:
    h = History()
    h.commit("append", h.file("fa", ("a1", 0)))
    h.commit("append", h.file("fb", ("a1", 0)))
    with pytest.raises(AssertionError, match="O7"):
        verify(h.seen(), [append("a", 1, "a1")])


def test_o7_an_op_reported_as_failed_whose_rows_landed_fails() -> None:
    h = History()
    h.commit("append", h.file("fa", ("a1", 0)))
    h.commit("append", h.file("fb", ("b1", 0)))
    failed = Op("b", "append", "conflict", rows=("b1",))
    with pytest.raises(AssertionError, match="O7"):
        verify(h.seen(), [append("a", 1, "a1"), failed])


def test_o7_an_unknown_outcome_may_land_once() -> None:
    h = History()
    h.commit("append", h.file("fa", ("a1", 0)))
    h.commit("append", h.file("fb", ("b1", 0)))
    verify(h.seen(), [append("a", 1, "a1"), Op("b", "append", "unknown", rows=("b1",))])


def twelve_appends_checkpointed_at(version: int, dropped: int = 0) -> History:
    h = History()
    for i in range(12):
        h.commit("append", h.file(f"f{i}", (f"r{i}", 0)))
    write_checkpoint(h.store, ROOT, replay(h.seen().log[:11]), "c10")
    snap = replay(h.seen().log[: version + 1])
    files = dict(snap.files)
    for path in sorted(files)[:dropped]:
        del files[path]
    write_checkpoint(h.store, ROOT, dataclasses.replace(snap, files=MappingProxyType(files)), f"c{version}")
    return h


def test_o8_an_honest_checkpoint_passes() -> None:
    h = twelve_appends_checkpointed_at(10)
    verify_checkpoints(h.store, ROOT, h.seen())


def test_o8_a_checkpoint_at_a_multiple_of_k_missing_an_add_fails() -> None:
    h = twelve_appends_checkpointed_at(10, dropped=1)
    with pytest.raises(AssertionError, match=r"O8: load_snapshot\(10\).*data/f0"):
        verify_checkpoints(h.store, ROOT, h.seen())


def test_o8_a_latest_load_from_a_pointed_checkpoint_missing_an_add_fails() -> None:
    h = twelve_appends_checkpointed_at(11, dropped=1)
    with pytest.raises(AssertionError, match=r"O8: (a cold latest load|load_snapshot\(11\)).*data/f0"):
        verify_checkpoints(h.store, ROOT, h.seen())


def test_o8_a_table_with_no_checkpoint_passes() -> None:
    h = History()
    for i in range(12):
        h.commit("append", h.file(f"f{i}", (f"r{i}", 0)))
    verify_checkpoints(h.store, ROOT, h.seen())


def test_o8_a_listed_checkpoint_no_checked_load_reads_missing_an_add_fails() -> None:
    h = History()
    for i in range(12):
        h.commit("append", h.file(f"f{i}", (f"r{i}", 0)))
    snap = replay(h.seen().log[:8])
    files = {p: a for p, a in snap.files.items() if p != "data/f0"}
    write_checkpoint(h.store, ROOT, dataclasses.replace(snap, files=MappingProxyType(files)), "c7")
    write_checkpoint(h.store, ROOT, replay(h.seen().log[:9]), "c8")
    write_checkpoint(h.store, ROOT, replay(h.seen().log[:12]), "c11")
    with pytest.raises(AssertionError, match=r"O8: (checkpoint 7|load_snapshot\(7\)) .*data/f0"):
        verify_checkpoints(h.store, ROOT, h.seen())


def compacted(*rows: tuple[str, int]) -> tuple[History, list[Op]]:
    h = History()
    fa = h.file("fa", ("a1", 0), ("a2", 1))
    fb = h.file("fb", ("b1", 1))
    h.commit("append", fa)
    h.commit("append", fb)
    h.commit(
        "compact",
        Remove(fa.path, data_change=False),
        Remove(fb.path, data_change=False),
        dataclasses.replace(h.file("fab", *rows), data_change=False),
        read_version=2,
    )
    compact = Op("m", "compact", "acked", 3)
    return h, [append("a", 1, "a1", "a2"), append("b", 2, "b1"), compact]


def test_a_compaction_that_keeps_every_row_passes() -> None:
    h, journal = compacted(("a1", 0), ("a2", 1), ("b1", 1))
    verify(h.seen(), journal)


@pytest.mark.parametrize(
    "rows",
    [(("a1", 0), ("a2", 1)), (("a1", 0), ("a2", 1), ("b1", 1), ("b1", 1)), (("a1", 0), ("a2", 1), ("zz", 1))],
    ids=["lost-a-row", "doubled-a-row", "invented-a-row"],
)
def test_o5_a_compaction_that_changes_the_rows_fails(rows: tuple[tuple[str, int], ...]) -> None:
    h, journal = compacted(*rows)
    with pytest.raises(AssertionError, match="O5"):
        verify(h.seen(), journal)
