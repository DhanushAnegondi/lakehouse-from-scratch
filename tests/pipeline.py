import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa

from lakelog.actions import Txn, Version
from lakelog.log import load_snapshot, read_commit
from lakelog.store import LocalStore, ObjectStore
from lakelog.table import Table
from tests.builders import log_key
from tests.checkpoints import Requests
from tests.conftest import FIXTURE_PATH

Event = tuple[str, dict[str, Any]]
LINES: list[dict[str, Any]] = [json.loads(line) for line in FIXTURE_PATH.read_text().splitlines()]
IDS = sorted(line["meta"]["id"] for line in LINES)
APP = "wikimedia-recentchange"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
HOUR = 3_600_000


def dt_ms(dt: str) -> int:
    return (datetime.strptime(dt, "%Y-%m-%dT%H:%M:%S.%f%z") - EPOCH) // timedelta(milliseconds=1)


def iso(ms: int) -> str:
    return (EPOCH + timedelta(milliseconds=ms)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def cursor_ms(sse_id: str) -> int:
    return min(int(e["timestamp"]) for e in json.loads(sse_id) if "timestamp" in e)


def resent(cut: int, lookback_ms: int = 1000) -> int:
    threshold = cursor_ms(LINES[cut]["_cursor"]) - lookback_ms
    first = next(i for i, line in enumerate(LINES) if dt_ms(line["meta"]["dt"]) >= threshold)
    return max(0, cut - first + 1)


def cursor(last: dict[str, Any], n: int, dup: int = 0, drop: int = 0) -> str:
    return json.dumps({"id": last["_cursor"], "n": n, "dup": dup, "drop": drop}, separators=(",", ":"))


def chunk(k: int, schema: pa.Schema, size: int = 50) -> pa.Table:
    return pa.Table.from_pylist(LINES[k * size : (k + 1) * size], schema=schema)


def ingest_txns(store: ObjectStore, root: str, app: str = APP) -> list[Txn]:
    top = load_snapshot(store, root).version
    return [
        a
        for v in range(1, top + 1)
        for a in read_commit(store, root, Version(v)).actions
        if isinstance(a, Txn) and a.app_id == app
    ]


def counts(store: ObjectStore, root: str) -> list[dict[str, Any]]:
    return [json.loads(t.cursor or "") for t in ingest_txns(store, root)]


def meta_ids(table: Table) -> list[str]:
    return sorted(m["id"] for m in table.scan().column("meta").to_pylist())


def orphans(store: ObjectStore, root: str) -> list[str]:
    snap = load_snapshot(store, root)
    known = snap.files.keys() | snap.tombstones.keys()
    return [o.key for o in store.list(f"{root}/data/") if o.key.removeprefix(f"{root}/") not in known]


def data_keys(store: ObjectStore, root: str) -> set[str]:
    return {o.key.removeprefix(f"{root}/") for o in store.list(f"{root}/data/")}


def local_table(uri: Path) -> Table:
    return Table.open(LocalStore(uri.parent), uri.name)


class Ticker:
    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class Listed:
    def __init__(self, events: list[Event]) -> None:
        self.items = events

    def events(self, cursor: str | None) -> Iterator[Event]:
        yield from self.items


class Paced:
    def __init__(self, inner: Any, clock: Ticker | None = None, jump_at: str | None = None) -> None:
        self.inner, self.clock, self.jump_at = inner, clock, jump_at
        self.cursors: list[str | None] = []

    def events(self, cursor: str | None) -> Iterator[Event]:
        self.cursors.append(cursor)
        for sse_id, event in self.inner.events(cursor):
            if self.clock is not None and event["meta"].get("id") == self.jump_at:
                self.jump_at = None
                self.clock.now += 11.0
            yield sse_id, event


class Killed(BaseException):
    pass


class KillAt(Requests):
    def __init__(self, inner: ObjectStore, root: str, point: str, batch: int) -> None:
        super().__init__(inner)
        self.root, self.point, self.batch = root, point, batch
        self.data_puts = 0

    def put(self, key: str, data: bytes) -> None:
        if self.point == "before_put" and key.startswith(f"{self.root}/data/"):
            self.data_puts += 1
            if self.data_puts == self.batch:
                raise Killed(key)
        super().put(key, data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        claim = key == log_key(self.root, self.batch)
        if claim and self.point == "after_put":
            raise Killed(key)
        super().put_if_absent(key, data)
        if claim and self.point == "after_commit":
            raise Killed(key)
