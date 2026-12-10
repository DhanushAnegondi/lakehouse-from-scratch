import argparse
import functools
import hashlib
import http.client
import json
import logging
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa

from jobs.common import setup_logging, store_at
from lakelog.actions import Txn, Version, schema_to_arrow, wall_ms
from lakelog.errors import Conflict, NotFound, SchemaMismatch
from lakelog.stats import Filter, may_match, resolve
from lakelog.store import ObjectStore
from lakelog.table import HOUR_MS, Table

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
FIXTURE = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "recentchange.jsonl"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
PAIR = pa.struct([pa.field("old", pa.int64()), pa.field("new", pa.int64())])
META = pa.struct(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
        pa.field("offset", pa.int64()),
        pa.field("partition", pa.int64()),
    ]
)
SCHEMA = pa.schema(
    [
        pa.field("meta", META, nullable=False),
        pa.field("id", pa.int64()),
        pa.field("type", pa.string()),
        pa.field("namespace", pa.int64()),
        pa.field("title", pa.string()),
        pa.field("wiki", pa.string()),
        pa.field("bot", pa.bool_()),
        pa.field("minor", pa.bool_()),
        pa.field("length", PAIR),
        pa.field("revision", PAIR),
        pa.field("timestamp", pa.int64()),
        pa.field("server_name", pa.string()),
        pa.field("user_hash", pa.string()),
        pa.field("_cursor", pa.string()),
    ]
)
logger = logging.getLogger("lakelog.ingest")

Event = tuple[str, dict[str, Any]]


class SourceGap(Exception):
    pass


class SourceRefused(Exception):
    pass


class DropBreaker(Exception):
    pass


class Source(Protocol):
    def events(self, cursor: str | None) -> Iterator[Event]: ...


def normal_dt(dt: Any) -> str | None:
    try:
        parsed = datetime.fromisoformat(dt) if isinstance(dt, str) else None
        if parsed is None or parsed.tzinfo is None:
            return None
        return parsed.astimezone(UTC).isoformat(timespec="milliseconds").removesuffix("+00:00") + "Z"
    except (ValueError, OverflowError):  # past year 1 or 9999 in UTC
        return None


def dt_ms(event: dict[str, Any]) -> int | None:
    meta = event.get("meta")
    dt = normal_dt(meta.get("dt")) if isinstance(meta, dict) else None
    return None if dt is None else (datetime.fromisoformat(dt) - EPOCH) // timedelta(milliseconds=1)


def cursor_ms(sse_id: str) -> int | None:
    stamps = [int(e["timestamp"]) for e in json.loads(sse_id) if "timestamp" in e]
    return max(stamps) if stamps else None  # the stream head: a quiet DC's entry stays old


def _stamps(sse_id: str | None) -> dict[tuple[Any, Any], int]:
    entries = json.loads(sse_id) if sse_id else []
    return {(e.get("topic"), e.get("partition")): int(e["timestamp"]) for e in entries if "timestamp" in e}


def advance_cursor(prev: str | None, nxt: str) -> str:
    if prev is None:
        return nxt
    merged = {(e.get("topic"), e.get("partition")): e for e in json.loads(prev)}
    for e in json.loads(nxt):
        old = merged.get((e.get("topic"), e.get("partition")))
        if old is None or "timestamp" not in old or int(e.get("timestamp", -1)) > int(old["timestamp"]):
            merged[(e.get("topic"), e.get("partition"))] = e
    entries = list(merged.values())
    if entries == json.loads(nxt):
        return nxt
    return prev if entries == json.loads(prev) else json.dumps(entries, separators=(",", ":"))


def rewind(sse_id: str, lookback_ms: int) -> str:
    entries = [
        e | {"timestamp": int(e["timestamp"]) - lookback_ms} if "timestamp" in e else e
        for e in json.loads(sse_id)
    ]
    return json.dumps(entries, separators=(",", ":"))


def _fits(value: Any, kind: pa.DataType, nullable: bool) -> bool:
    if value is None:
        return nullable
    if pa.types.is_struct(kind):
        return isinstance(value, dict) and all(_fits(value.get(f.name), f.type, f.nullable) for f in kind)
    if pa.types.is_int64(kind):
        return type(value) is int and -(2**63) <= value < 2**63
    if pa.types.is_string(kind):
        return isinstance(value, str) and not any("\ud800" <= c <= "\udfff" for c in value)
    return type(value) is bool


def _pair(value: Any) -> Any:
    value = {} if value is None else value
    return {"old": value.get("old"), "new": value.get("new")} if isinstance(value, dict) else value


def _hash(user: Any) -> Any:
    return (
        hashlib.sha256(user.encode(errors="surrogatepass")).hexdigest()[:12]
        if isinstance(user, str)
        else user
    )


def clean(raw: dict[str, Any], sse_id: str) -> dict[str, Any] | None:
    meta = raw.get("meta") if isinstance(raw, dict) else None
    if not isinstance(meta, dict) or meta.get("domain") == "canary":
        return None
    row = {k: raw.get(k) for k in SCHEMA.names} | {
        "meta": {"id": meta.get("id"), "dt": normal_dt(meta.get("dt"))}
        | {k: meta.get(k) for k in ("offset", "partition")},
        "length": _pair(raw.get("length")),
        "revision": _pair(raw.get("revision")),
        "user_hash": _hash(raw["user"]) if "user" in raw else raw.get("user_hash"),
        "_cursor": sse_id,
    }
    return row if all(_fits(row[f.name], f.type, f.nullable) for f in SCHEMA) else None


class FixtureSource:
    def __init__(self, path: Path, lookback_ms: int) -> None:
        self.path, self.lookback_ms = Path(path), lookback_ms

    def events(self, cursor: str | None) -> Iterator[Event]:
        lines = [json.loads(line) for line in self.path.read_text().splitlines() if line.strip()]
        start = 0
        if cursor is not None and (since := cursor_ms(cursor)) is not None:
            threshold = since - self.lookback_ms
            start = next(
                (i for i, line in enumerate(lines) if (ms := dt_ms(line)) is not None and ms >= threshold),
                len(lines),
            )
        for line in lines[start:]:
            yield line["_cursor"], line


def _frames(response: Any) -> Iterator[Event]:
    sse_id: str | None = None
    data: list[str] = []
    while raw := response.readline():
        line = raw.decode(errors="replace").rstrip("\r\n")
        if line.startswith("id:"):
            sse_id = line[3:].removeprefix(" ")
        elif line.startswith("data:"):
            data.append(line[5:].removeprefix(" "))
        elif not line:
            if data and sse_id is not None:
                try:
                    found = json.loads("\n".join(data))
                except (ValueError, RecursionError):  # dropped by clean, never retried
                    found = {}
                yield sse_id, found if isinstance(found, dict) else {}
            data = []


class SseSource:
    def __init__(
        self,
        contact: str,
        *,
        lookback_ms: int = 5000,
        accept_gap: bool = False,
        since: str | None = None,
        opener: Callable[..., Any] = urllib.request.urlopen,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.agent = (
            f"lakelog-ingest/0.1 ({contact}) python-urllib/{sys.version_info[0]}.{sys.version_info[1]}"
        )
        self.lookback_ms, self.accept_gap, self.since = lookback_ms, accept_gap, since
        self.opener, self.sleep = opener, sleep

    def events(self, cursor: str | None) -> Iterator[Event]:
        last, pause = cursor, 1.0
        while True:
            try:
                with self.opener(self._request(last), timeout=60) as response:
                    stamps = _stamps(last)
                    mark, waiting, checked = max(stamps.values(), default=0), set(stamps), set()
                    for sse_id, found in _frames(response):
                        if waiting and (seen := dt_ms(found)) is not None:
                            dc = (found["meta"].get("topic"), found["meta"].get("partition"))
                            if dc not in checked:  # each DC's first event, against the newest point seen
                                self._check_gap(mark, seen)
                                checked.add(dc)
                            mark = max(mark, seen)
                            waiting.discard(dc)
                        last, pause = advance_cursor(last, sse_id), 1.0
                        yield sse_id, found
                reason = "eof"
            except urllib.error.HTTPError as e:
                if e.code != 429 and e.code < 500:
                    raise SourceRefused(f"HTTP {e.code} from {URL}") from e
                reason = f"HTTP {e.code}"
            except (OSError, http.client.HTTPException) as e:
                reason = repr(e)
            logger.info(
                "reconnect", extra={"lakelog": {"outcome": "reconnect", "reason": reason, "pause_s": pause}}
            )
            self.sleep(pause)
            pause = min(60.0, pause * 2)

    def _request(self, last: str | None) -> urllib.request.Request:
        headers = {"User-Agent": self.agent, "Accept": "text/event-stream"}
        query = ""
        if last is not None:
            headers["Last-Event-ID"] = rewind(last, self.lookback_ms)
        elif self.since:
            query = "?" + urllib.parse.urlencode({"since": self.since})
        return urllib.request.Request(URL + query, headers=headers)

    def _check_gap(self, since: int, seen: int) -> None:
        if seen - since <= HOUR_MS:
            return
        gap = {"outcome": "source_gap", "cursor_ms": since, "first_event_ms": seen}
        logger.warning("source_gap: first event %d ms after the cursor", seen - since, extra={"lakelog": gap})
        if not self.accept_gap:
            raise SourceGap(f"first event {seen - since} ms after the cursor; rerun with --accept-gap")


def _batches(
    events: Iterator[Event], size: int, seconds: float, clock: Callable[[], float]
) -> Iterator[list[Event]]:
    batch: list[Event] = []
    started = 0.0
    for found in events:
        now = clock()
        if batch and now - started >= seconds:
            yield batch
            batch = []
        if not batch:
            started = now
        batch.append(found)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def _commit(table: Table, app_id: str, version: int, batch: list[Event], last: str) -> Version | None:
    rows: dict[str, dict[str, Any]] = {}
    dup = drop = 0
    for sse_id, raw in batch:
        row = clean(raw, sse_id)
        if row is None:
            drop += 1
        elif row["meta"]["id"] in rows:
            dup += 1
        else:
            rows[row["meta"]["id"]] = row
    if len(batch) >= 100 and drop > 0.1 * len(batch):
        raise DropBreaker(f"{drop} of {len(batch)} events dropped in batch {version}")
    snap = table.snapshot()
    if schema_to_arrow(snap.metadata.schema) != SCHEMA:  # before the probe resolves meta.dt and meta.id
        raise SchemaMismatch(f"table schema differs from the ingest schema:\n{snap.metadata.schema}")
    probe_files = 0
    if rows:
        probe: Filter = [
            ("meta.dt", ">=", min(r["meta"]["dt"] for r in rows.values())),
            ("meta.id", "in", list(rows)),
        ]
        terms = resolve(probe, snap.metadata.schema)
        probe_files = sum(may_match(add.stats, terms) for add in snap.files.values())
        for meta in table.scan(filter=probe).column("meta").to_pylist():
            dup += rows.pop(meta["id"], None) is not None
    cursor = json.dumps({"id": last, "n": len(batch), "dup": dup, "drop": drop}, separators=(",", ":"))
    landed = table.append(
        pa.Table.from_pylist(list(rows.values()), schema=SCHEMA), Txn(app_id, version, cursor)
    )
    newest = max((dt_ms(r) or 0 for r in rows.values()), default=None)
    record = {
        "app_id": app_id,
        "batch": version,
        "version": landed,
        "n": len(batch),
        "dup": dup,
        "drop": drop,
        "rows": len(rows),
        "probe_files": probe_files,
        "lag_ms": None if newest is None else wall_ms() - newest,
        "outcome": "committed" if landed is not None else "skipped",
    }
    logger.info("batch %s", record["outcome"], extra={"lakelog": record})
    return landed


def ingest(
    store: ObjectStore,
    root: str,
    source: Source,
    *,
    app_id: str,
    batch_events: int = 500,
    batch_seconds: float = 10.0,
    max_batches: int = 0,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    try:
        table = Table.open(store, root)
    except NotFound:
        table = Table.create(store, root, SCHEMA)
    committed = skipped = 0
    while True:
        txn = table.snapshot().txns.get(app_id)
        version = txn.version if txn else 0
        cursor = json.loads(txn.cursor)["id"] if txn and txn.cursor else None
        for batch in _batches(source.events(cursor), batch_events, batch_seconds, clock):
            seen = (sse_id for sse_id, _ in batch[1:])
            last = functools.reduce(advance_cursor, seen, advance_cursor(cursor, batch[0][0]))
            if _commit(table, app_id, version + 1, batch, last) is None:
                skipped += 1
                if skipped == 2:  # one late PUT of a dead life explains one skip; a second is a twin
                    raise Conflict("ConcurrentTransaction", version + 1)
                break
            version, committed, cursor = version + 1, committed + 1, last
            if committed == max_batches:
                return
        else:
            return


def _source(spec: str, args: argparse.Namespace) -> Source:
    kind, _, path = spec.partition(":")
    if kind == "fixture":
        return FixtureSource(Path(path) if path else FIXTURE, args.lookback_ms)
    contact = args.contact or os.environ.get("LAKELOG_CONTACT")
    if kind != "live" or path or not contact:
        raise ValueError(f"--source {spec!r}: use live (with --contact or LAKELOG_CONTACT) or fixture[:path]")
    return SseSource(contact, lookback_ms=args.lookback_ms, accept_gap=args.accept_gap, since=args.since)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="jobs.ingest_wikimedia")
    parser.add_argument("--table", default="data/wikimedia")
    parser.add_argument("--app-id", default="wikimedia-recentchange")
    parser.add_argument("--source", default="live")
    parser.add_argument("--batch-events", type=int, default=500)
    parser.add_argument("--batch-seconds", type=float, default=10.0)
    parser.add_argument("--max-batches", type=int, default=0)
    parser.add_argument("--since")
    parser.add_argument("--lookback-ms", type=int, default=5000)
    parser.add_argument("--accept-gap", action="store_true")
    parser.add_argument("--contact")
    args = parser.parse_args(argv)
    setup_logging()
    try:
        source = _source(args.source, args)
        store, root = store_at(args.table)
    except ValueError as e:
        logger.error("bad arguments: %s", e, extra={"lakelog": {"outcome": "stopped", "error": repr(e)}})
        return 2
    try:
        ingest(
            store,
            root,
            source,
            app_id=args.app_id,
            batch_events=args.batch_events,
            batch_seconds=args.batch_seconds,
            max_batches=args.max_batches,
        )
    except (SourceRefused, DropBreaker, SchemaMismatch, SourceGap, Conflict) as e:
        logger.error("ingest stopped: %r", e, extra={"lakelog": {"outcome": "stopped", "error": repr(e)}})
        return 2
    except Exception as e:
        logger.exception("ingest failed: %r", e, extra={"lakelog": {"outcome": "failed", "error": repr(e)}})
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
