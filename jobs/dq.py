import argparse
import json
import logging
import sys
import tempfile
from collections.abc import Callable, Sequence
from functools import cache
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from jobs.common import setup_logging, store_at
from jobs.ingest_wikimedia import FIXTURE
from lakelog.actions import Add, Commit, Remove, Txn, Version, wall_ms
from lakelog.errors import NotFound
from lakelog.log import data_key, read_commit
from lakelog.replay import Snapshot
from lakelog.table import Table

logger = logging.getLogger("lakelog.dq")
Row = tuple[str, str, str, bool]  # lakelog, duckdb, source, ok


def rows_of(add: Add) -> int:
    return int(json.loads(add.stats or "{}").get("num_records", 0))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="jobs.dq")
    parser.add_argument("--table", default="data/wikimedia")
    parser.add_argument("--app-id", default="wikimedia-recentchange")
    parser.add_argument("--max-lag-s", type=float, default=900)
    parser.add_argument("--source", default="live")
    args = parser.parse_args(argv)
    setup_logging()
    kind, _, path = args.source.partition(":")
    try:
        if kind not in ("live", "fixture") or (kind == "live" and path):
            raise ValueError(f"--source {args.source!r}: use live or fixture[:path]")
        store, root = store_at(args.table)
    except ValueError as e:
        logger.error("bad arguments: %s", e, extra={"lakelog": {"outcome": "stopped"}})
        return 2
    try:
        table = Table.open(store, root)
    except NotFound as e:
        logger.error("no table at %s: %r", args.table, e, extra={"lakelog": {"outcome": "no_table"}})
        return 2
    fixture_ids = (
        {json.loads(x)["meta"]["id"] for x in Path(path or FIXTURE).read_text().splitlines() if x.strip()}
        if kind == "fixture"
        else None
    )
    want = None if fixture_ids is None else len(fixture_ids)
    tmp = tempfile.TemporaryDirectory()

    # Loaded lazily, inside the checks: a missing commit or file fails checks, never crashes dq.
    @cache
    def snap() -> Snapshot:
        return table.snapshot()

    @cache
    def commits() -> list[tuple[Version, Commit]]:
        return [(v, read_commit(store, root, v)) for v in map(Version, range(1, snap().version + 1))]

    def ingest() -> list[tuple[Version, Commit, Txn]]:
        return [
            (i, c, t)
            for i, c in commits()
            for t in c.actions
            if isinstance(t, Txn) and t.app_id == args.app_id
        ]

    def live_rows() -> int:
        return sum(rows_of(a) for a in snap().files.values())

    @cache
    def scanned() -> pa.Table:
        return table.scan(version=snap().version)

    @cache
    def fetched() -> str:
        for k, p in enumerate(sorted(snap().files)):
            (Path(tmp.name) / f"{k}.parquet").write_bytes(store.get(data_key(root, p)))
        return f"read_parquet('{tmp.name}/*.parquet')"

    def duck(select: str) -> tuple[Any, ...]:
        found = duckdb.execute(f"select {select} from {fetched()}").fetchone() if snap().files else None
        return found or (0, 0)

    def c1() -> Row:  # the rows read == the rows the log committed, on both engines
        n, d, committed = scanned().num_rows, duck("count(*)")[0], live_rows()
        return f"{n}/{committed}", str(d), str(want or "-"), n == d == committed and want in (None, n)

    def c2() -> Row:
        ids = [m["id"] for m in scanned().column("meta").to_pylist() if m]
        total = scanned().num_rows
        distinct, nulls = duck("count(distinct meta.id), count(*) filter (where meta.id is null)")
        ok = len(set(ids)) == total == len(ids) and distinct == total and nulls == 0
        return (
            f"{len(set(ids))}/{total}",
            f"{distinct}/{total}",
            str(want or "-"),
            ok and (fixture_ids is None or set(ids) == fixture_ids),
        )

    def c3() -> Row:
        versions = [t.version for _, _, t in ingest()]
        expected = list(range(1, len(versions) + 1))
        held = snap().txns.get(args.app_id)
        return (
            str(len(versions)),
            "-",
            str(held.version if held else 0),
            versions == expected and (held.version if held else 0) == len(versions),
        )

    def c4() -> Row:
        bad, total = 0, 0
        for _, c, t in ingest():
            cur = json.loads(t.cursor or "null")
            counts = [cur.get(k, -1) if isinstance(cur, dict) else -1 for k in ("n", "dup", "drop")]
            n = sum(rows_of(a) for a in c.actions if isinstance(a, Add))
            total += n
            valid = all(type(x) is int and x >= 0 for x in counts)
            bad += not valid or n != counts[0] - counts[1] - counts[2]
        return str(live_rows()), "-", str(total), bad == 0 and live_rows() == total

    def c5() -> Row:
        known: dict[str, int] = {}
        bad = 0
        for _, c in commits():
            if c.info.operation == "compact":
                gone = sum(known[a.path] for a in c.actions if isinstance(a, Remove))
                bad += gone != sum(rows_of(a) for a in c.actions if isinstance(a, Add))
            known.update({a.path: rows_of(a) for a in c.actions if isinstance(a, Add)})
        return str(sum(c.info.operation == "compact" for _, c in commits())), "-", str(bad), bad == 0

    def c6() -> Row:
        if not args.max_lag_s:
            return "off", "-", "-", True
        lag = (wall_ms() - max((c.info.timestamp_ms for _, c, _ in ingest()), default=0)) / 1000
        return f"{lag:.0f}s", "-", f"{args.max_lag_s:.0f}s", lag <= args.max_lag_s

    checks: list[tuple[str, Callable[[], Row]]] = [
        ("C1", c1),
        ("C2", c2),
        ("C3", c3),
        ("C4", c4),
        ("C5", c5),
        ("C6", c6),
    ]
    failed = False
    try:
        pinned = str(snap().version)
    except Exception as e:
        pinned = repr(e)[:40]
    print(f"{'check':<5} | {'lakelog':<10} | {'duckdb':<10} | {'source':<10} | verdict (version {pinned})")
    with tmp:
        for name, run in checks:
            try:
                a, b, s, ok = run()
            except Exception as e:
                a, b, s, ok = repr(e)[:40], "-", "-", False
            failed |= not ok
            print(f"{name:<5} | {a:<10} | {b:<10} | {s:<10} | {'pass' if ok else 'FAIL'}")
            logger.info(
                "%s %s",
                name,
                "pass" if ok else "fail",
                extra={"lakelog": {"check": name, "lakelog": a, "duckdb": b, "source": s}},
            )
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
