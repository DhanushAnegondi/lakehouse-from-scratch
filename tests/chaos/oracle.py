from collections import Counter
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq

from lakelog.actions import Add, Commit, Metadata, Protocol, Remove, Version
from lakelog.conflict import Isolation
from lakelog.log import data_key, list_versions, load_snapshot, read_checkpoint, read_commit
from lakelog.replay import Snapshot, replay
from lakelog.store import ObjectStore
from lakelog.table import Table
from tests.checkpoints import checkpointed

Row = Mapping[str, Any]
Kind = Literal["append", "delete", "evolve", "compact"]
Outcome = Literal["acked", "skipped", "nothing", "conflict", "exhausted", "unknown"]


@dataclass(frozen=True, slots=True)
class Op:
    writer: str
    kind: Kind
    outcome: Outcome
    version: int | None = None
    rows: tuple[str, ...] = ()
    buckets: tuple[int, ...] = ()
    isolation: Isolation = "write_serializable"


@dataclass(frozen=True, slots=True)
class Observed:
    listed: list[int]
    log: list[tuple[Version, Commit]]
    rows_of: Mapping[str, list[Row]]
    scanned: list[Row]


def observe(store: ObjectStore, root: str, threads: int = 16) -> Observed:
    listed = list_versions(store, root)
    with ThreadPoolExecutor(threads) as pool:
        commits = list(pool.map(lambda v: read_commit(store, root, v), listed))
        paths = sorted({a.path for c in commits for a in c.actions if isinstance(a, Add)})
        tables = pool.map(lambda p: pq.read_table(pa.BufferReader(store.get(data_key(root, p)))), paths)
        rows_of = {p: t.to_pylist() for p, t in zip(paths, tables, strict=True)}
    scanned = Table.open(store, root).scan().to_pylist()
    return Observed(list(listed), list(zip(listed, commits, strict=True)), rows_of, scanned)


def matches(op: Op, row: Row) -> bool:
    return row["bucket"] in op.buckets


def is_blind_append(c: Commit) -> bool:
    return not any(isinstance(a, Remove | Metadata | Protocol) for a in c.actions)


def verify(seen: Observed, journal: Sequence[Op]) -> None:
    log = seen.log
    top = len(log) - 1
    assert seen.listed == list(range(top + 1)), f"O1: listed versions {seen.listed} are not 0..{top}"
    replay(log)

    commit_ids = Counter(c.info.commit_id for _, c in log)
    twice = sorted(i for i, n in commit_ids.items() if n > 1)
    assert not twice, f"O2: commit ids {twice} appear more than once"

    acked: dict[int, Op] = {}
    for op in journal:
        if op.outcome == "acked":
            assert op.version is not None, f"O3: acked op without a version: {op}"
            assert op.version not in acked, f"O3: two ops acked at v{op.version}: {acked[op.version]}, {op}"
            acked[op.version] = op

    def row_ids(adds: Sequence[Add]) -> list[str]:
        return [r["id"] for a in adds for r in seen.rows_of[a.path]]

    for v, op in acked.items():
        assert 0 < v <= top, f"O3: {op} acked v{v} outside 1..{top}"
        c = log[v][1]
        assert c.info.operation == op.kind, f"O3: v{v} is {c.info.operation!r}, acked as {op}"
        if op.kind == "append":
            adds = [a for a in c.actions if isinstance(a, Add)]
            assert sorted(row_ids(adds)) == sorted(op.rows), f"O3: v{v} does not hold the rows of {op}"

    live: set[str] = set()
    model: dict[str, Row] = {}
    appended_at: dict[int, list[str]] = {}
    appended = Counter[str]()
    deleted: set[str] = set()
    for v, c in log:
        adds = [a for a in c.actions if isinstance(a, Add)]
        rems = [a for a in c.actions if isinstance(a, Remove)]
        stale = sorted(r.path for r in rems if r.path not in live)
        assert not stale, f"O4: v{v} removes {stale}, not live in snapshot(v{v - 1})"
        live = (live - {r.path for r in rems}) | {a.path for a in adds}
        if c.info.operation == "compact":
            before, after = (
                Counter(r["id"] for x in rems for r in seen.rows_of[x.path]),
                Counter(row_ids(adds)),
            )
            assert before == after, (
                f"O5: compact v{v} lost {sorted(before - after)[:5]}, added {sorted(after - before)[:5]}"
            )
        elif c.info.operation == "delete":
            deleter = acked.get(v)
            assert deleter is not None, f"O3: delete commit v{v} has no acked delete"
            assert deleter.kind == "delete", f"O3: delete commit v{v} acked as {deleter}"
            by_id = {r["id"]: r for x in rems for r in seen.rows_of[x.path]}
            removed = Counter(r["id"] for x in rems for r in seen.rows_of[x.path])
            kept = Counter(row_ids(adds))
            assert not kept - removed, f"O5: v{v} rewrote rows it never removed: {sorted(kept - removed)}"
            gone = removed - kept
            assert all(matches(deleter, by_id[i]) for i in gone), f"O5: v{v} deleted rows outside its filter"
            assert not any(matches(deleter, by_id[i]) for i in kept), f"O5: v{v} kept rows its filter matches"
            read_version = c.info.read_version
            assert read_version is not None and read_version < v, f"O6: v{v} has read_version {read_version}"
            exempt = {i for u in range(read_version + 1, v) for i in appended_at.get(u, [])}
            if (
                deleter.isolation == "serializable"
            ):  # M4: it may rebase over appends whose stats rule out a match
                slipped = sorted(i for i in exempt if i in model and matches(deleter, model[i]))
                assert not slipped, (
                    f"O6: serializable delete v{v} committed over rows appended after v{read_version} "
                    f"that its filter matches: {slipped[:5]}"
                )
            for i in [i for i, row in model.items() if matches(deleter, row) and i not in exempt]:
                del model[i]
                deleted.add(i)
        elif adds and is_blind_append(c):
            new = row_ids(adds)
            appended.update(new)
            appended_at[v] = new
            for a in adds:
                for row in seen.rows_of[a.path]:
                    model[row["id"]] = row

    twice = sorted(i for i, n in appended.items() if n > 1)
    assert not twice, f"O7: rows {twice[:5]} were appended more than once"
    scanned = Counter(r["id"] for r in seen.scanned)
    expected = Counter(model.keys())
    assert scanned == expected, (
        f"O6: scan differs from the serial model: missing {sorted(expected - scanned)[:5]}, "
        f"extra {sorted(scanned - expected)[:5]}"
    )

    for op in journal:
        if op.kind != "append":
            continue
        copies = {appended[i] for i in op.rows}
        if op.outcome == "acked":
            lost = [i for i in op.rows if i not in model and i not in deleted]
            assert not lost, f"O7: acked rows {lost[:5]} of {op} are gone without a delete"
        elif op.outcome in ("conflict", "exhausted", "skipped"):
            assert copies <= {0}, f"O7: {op} reported nothing committed, yet its rows are in the log"
        else:
            assert copies <= {0, 1}, f"O7: {op} committed more than once"


def verify_checkpoints(store: ObjectStore, root: str, seen: Observed) -> None:
    def differ(a: Snapshot, b: Snapshot) -> list[str]:
        return sorted(a.files.keys() ^ b.files.keys())[:5]

    folds: list[Snapshot] = []
    for v, c in seen.log:
        folds.append(replay([(v, c)], folds[-1] if folds else None))
    # Pinned loads on and just past each checkpoint plus 20 evenly spaced versions. Every 10th version is
    # quadratic once checkpoints come only from maintain: each load replays from its anchor (L-013).
    anchors = checkpointed(store, root)
    sample = {0, *anchors, *(c + 1 for c in anchors), *range(0, len(folds), max(1, len(folds) // 20))}
    for n in sorted(v for v in sample if v < len(folds)):
        pinned = load_snapshot(store, root, Version(n))
        assert pinned == folds[n], f"O8: load_snapshot({n}) differs from the fold: {differ(pinned, folds[n])}"
    latest = load_snapshot(store, root)
    fold = folds[-1]
    assert latest == fold, f"O8: a cold latest load differs from fold {fold.version}: {differ(latest, fold)}"
    for at in checkpointed(store, root):
        found = read_checkpoint(store, root, Version(at))
        assert found == folds[at], f"O8: checkpoint {at} differs: {found and differ(found, folds[at])}"
