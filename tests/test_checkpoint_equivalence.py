import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import (
    Commit,
    CommitInfo,
    Metadata,
    Protocol,
    Txn,
    Version,
    encode_commit,
    schema_to_arrow,
)
from lakelog.commit import commit
from lakelog.conflict import Transaction
from lakelog.errors import CorruptTable, UnsupportedProtocol
from lakelog.log import load_snapshot, read_checkpoint
from lakelog.replay import Snapshot
from lakelog.store import LocalStore, MemoryStore, ObjectStore
from lakelog.table import Table
from tests.builders import Clock, f, put_commit
from tests.checkpoints import (
    SCHEMA,
    Rows,
    checkpointed,
    ckpt_key,
    doctor,
    folded,
    grown,
    replayed,
)

pytestmark = [pytest.mark.equivalence, pytest.mark.timeout(300)]

TOP = 200 + 20 + 1 + 1 + 2
TXN_CURSORS = {5: None, 20: "", 35: "c35", 50: "c50", 65: "c65", 120: "c120", 150: "c150", 180: "c180"}


def build(root: Path) -> None:
    store = LocalStore(root)
    clock = Clock(1000)
    table = Table.create(store, "t", SCHEMA, clock=clock)

    def wrote() -> None:
        read = table.snapshot()
        if read.version % 10 == 0 and read.version not in (150, 170):
            assert table.checkpoint() == read.version
        if read.version == 137:
            assert table.checkpoint() == 137
        if read.version == 149:
            meta = Metadata(read.metadata.table_id, read.metadata.schema, read.metadata.next_field_id + 3)
            assert commit(store, "t", Transaction(read, (meta,), "evolve"), clock) == 150
            wrote()
        if read.version == 169:
            reborn = sorted(read.tombstones)[0]
            info = {"commit_id": "hand-170", "operation": "append", "timestamp_ms": read.timestamp_ms + 1}
            add = {"path": reborn, "size": len(store.get(f"t/{reborn}")), "unknown_field": 1}
            line = json.dumps({"commit_info": info}) + "\n" + json.dumps({"add": add}) + "\n"
            put_commit(store, "t", 170, line.encode())
            wrote()
        if read.version == 159:
            assert table.add_column("note", pa.string()) == 160
            wrote()
        if read.version == 179:
            assert table.rename_column("note", "remark") == 180
            wrote()

    for i in range(200):
        current = schema_to_arrow(table.snapshot().metadata.schema)
        rows = pa.Table.from_pylist([{"id": 3 * i + k} for k in range(3)], schema=current)
        if i in TXN_CURSORS:
            table.append(rows, Txn("ingest", i, TXN_CURSORS[i]))
        else:
            table.append(rows)
        wrote()
        if i % 10 == 9:
            j = i - 5
            if i // 10 % 2 == 0:
                table.delete_where([("id", "==", 3 * j + 1)])
            else:
                table.delete_where([("id", ">=", 3 * j), ("id", "<=", 3 * j + 2)])
            wrote()
    assert table.snapshot().version == TOP


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("equivalence")
    build(root)
    return root


@pytest.fixture(scope="module")
def reference(built: Path) -> list[Snapshot]:
    return folded(LocalStore(built), "t", TOP)


def copied(built: Path, tmp_path: Path) -> LocalStore:
    shutil.copytree(built, tmp_path / "copy")
    return LocalStore(tmp_path / "copy")


def mismatches(store: ObjectStore, reference: list[Snapshot]) -> list[int]:
    return [n for n, ref in enumerate(reference) if load_snapshot(store, "t", Version(n)) != ref]


def test_the_fixture_covers_txns_tombstones_a_re_added_path_and_off_cadence_checkpoints(
    built: Path, reference: list[Snapshot]
) -> None:
    found = checkpointed(LocalStore(built))
    assert 137 in found
    assert {150, 170}.isdisjoint(found)
    assert {100, 110, 140, 220} <= set(found)
    top = reference[TOP]
    assert top.txns["ingest"] == Txn("ingest", 180, "c180")
    assert len(top.tombstones) >= 15
    assert reference[170].files.keys() - reference[169].files.keys() == {sorted(reference[169].tombstones)[0]}
    assert reference[150].metadata.next_field_id == reference[149].metadata.next_field_id + 3
    assert reference[160].metadata.schema == (f(1, "id", "int64"), f(5, "note", "string"))
    assert reference[TOP].metadata.schema == (f(1, "id", "int64"), f(5, "remark", "string"))
    assert (reference[179].protocol, reference[TOP].protocol) == (Protocol(1, 1), Protocol(1, 2))


def test_every_version_loads_equal_to_the_replay_of_the_log_up_to_it(
    built: Path, reference: list[Snapshot]
) -> None:
    store = LocalStore(built)
    assert mismatches(store, reference) == []
    assert [c for c in checkpointed(store) if read_checkpoint(store, "t", Version(c)) != reference[c]] == []
    assert load_snapshot(store, "t") == reference[TOP]
    assert Table.open(store, "t").snapshot() == reference[TOP]


def scanned_ids(store: ObjectStore, snap: Snapshot) -> pa.Table:
    files = [pq.read_table(pa.BufferReader(store.get(f"t/{p}")), columns=["id"]) for p in sorted(snap.files)]
    return pa.concat_tables(files)


@pytest.mark.parametrize("version", [140, 139, 165, 185, TOP])
def test_a_cold_scan_equals_the_scan_of_the_replayed_snapshot_as_tables(
    built: Path, reference: list[Snapshot], version: int
) -> None:
    store = LocalStore(built)
    cold = Table.open(store, "t").scan(Version(version))
    assert cold.schema == schema_to_arrow(reference[version].metadata.schema)
    assert cold.select(["id"]).equals(scanned_ids(store, reference[version]))
    assert Table.open(store, "t").scan().select(["id"]).equals(scanned_ids(store, reference[TOP]))


def test_a_reader_two_commit_fails_the_latest_on_both_paths_and_leaves_older_versions_equal(
    built: Path, reference: list[Snapshot], tmp_path: Path
) -> None:
    store = copied(built, tmp_path)
    upgrade = Commit(CommitInfo(reference[TOP].timestamp_ms + 1, "upgrade", "up"), (Protocol(2, 2),))
    put_commit(store, "t", TOP + 1, encode_commit(upgrade))
    with pytest.raises(UnsupportedProtocol):
        load_snapshot(store, "t")
    with pytest.raises(UnsupportedProtocol):
        replayed(store, "t", TOP + 1)
    for version in (TOP, 140, 137):
        assert load_snapshot(store, "t", Version(version)) == reference[version]


def test_an_unknown_action_tag_under_reader_one_is_corrupt_on_both_paths() -> None:
    store = MemoryStore()
    grown(store, 12)
    info = b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":9000}}\n'
    put_commit(store, "t", 13, info + b'{"domain_metadata":{}}\n')
    with pytest.raises(CorruptTable):
        load_snapshot(store, "t")
    with pytest.raises(CorruptTable):
        replayed(store, "t", 13)
    assert load_snapshot(store, "t", Version(12)) == replayed(store, "t", 12)


def first(column: str, field: str, change: Callable[[Any], Any]) -> Callable[[Rows], None]:
    def edit(rows: Rows) -> None:
        row = next(r for r in rows if r[column] is not None)
        row[column][field] = change(row[column][field])

    return edit


DOCTORED: dict[str, Callable[[Rows], None]] = {
    "add-swapped-for-another-path": first("add", "path", lambda _: "data/0"),
    "tombstone-removed-ms-plus-one": first("tombstone", "removed_ms", lambda ms: ms + 1),
    "stale-txn-cursor": first("txn", "cursor", lambda _: "stale"),
}


@pytest.mark.parametrize("edit", DOCTORED.values(), ids=DOCTORED.keys())
def test_the_checker_reports_exactly_the_versions_a_doctored_checkpoint_serves(
    built: Path, reference: list[Snapshot], tmp_path: Path, edit: Callable[[Rows], None]
) -> None:
    store = copied(built, tmp_path)
    store.put(ckpt_key("t", 100), doctor(store.get(ckpt_key("t", 100)), edit))
    assert mismatches(store, reference) == list(range(100, 110))
