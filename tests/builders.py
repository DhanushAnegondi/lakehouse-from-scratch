import json
from collections.abc import Callable
from typing import Any

import pyarrow.compute as pc

from lakelog.actions import (
    Action,
    Add,
    Commit,
    CommitInfo,
    Field,
    Metadata,
    Primitive,
    Protocol,
    Unknown,
    Version,
    encode_commit,
)
from lakelog.store import MemoryStore, ObjectStore


def f(id: int, name: str, type: Primitive | tuple[Field, ...]) -> Field:
    return Field(id=id, name=name, type=type, nullable=True)


FIXTURE_FIELDS = (
    f(
        1,
        "meta",
        (f(2, "id", "string"), f(3, "dt", "string"), f(4, "offset", "int64"), f(5, "partition", "int64")),
    ),
    f(6, "id", "int64"),
    f(7, "type", "string"),
    f(8, "namespace", "int64"),
    f(9, "title", "string"),
    f(10, "wiki", "string"),
    f(11, "bot", "bool"),
    f(12, "minor", "bool"),
    f(13, "length", (f(14, "old", "int64"), f(15, "new", "int64"))),
    f(16, "revision", (f(17, "old", "int64"), f(18, "new", "int64"))),
    f(19, "timestamp", "int64"),
    f(20, "server_name", "string"),
    f(21, "user_hash", "string"),
    f(22, "_cursor", "string"),
)

SMALL_SCHEMA = (f(1, "a", "string"),)


def commit(ts: int, *actions: Action | Unknown, op: str = "append") -> Commit:
    return Commit(info=CommitInfo(timestamp_ms=ts, operation=op, commit_id=f"c{ts}"), actions=actions)


def genesis(ts: int = 1000) -> Commit:
    return commit(
        ts, Protocol(1, 1), Metadata(table_id="t", schema=SMALL_SCHEMA, next_field_id=2), op="create"
    )


def log(*commits: Commit) -> list[tuple[Version, Commit]]:
    return [(Version(v), c) for v, c in enumerate(commits)]


def log_key(root: str, version: int) -> str:
    return f"{root}/_log/{version:020d}.json"


def put_commit(store: ObjectStore, root: str, version: int, data: Commit | bytes) -> None:
    store.put_if_absent(log_key(root, version), data if isinstance(data, bytes) else encode_commit(data))


def log_keys(store: ObjectStore, root: str) -> list[str]:
    return [o.key for o in store.list(f"{root}/_log/")]


class Clock:
    def __init__(self, now: int) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


A, B, C, D, E, Z = "data/a", "data/b", "data/c", "data/d", "data/e", "data/z"
EVOLVED = Metadata(table_id="t", schema=(*SMALL_SCHEMA, f(2, "b", "string")), next_field_id=3)


def at_v1_with_a_and_b(store: ObjectStore, root: str = "t") -> None:
    put_commit(store, root, 0, genesis(1000))
    put_commit(store, root, 1, commit(1001, Add(A, 1), Add(B, 1)))


class Sleeps(list[float]):
    def __call__(self, seconds: float) -> None:
        self.append(seconds)


class Firehose(MemoryStore):
    def __init__(self, root: str, max_log_gets: int = 5000) -> None:
        super().__init__()
        self.root, self.max_log_gets = root, max_log_gets
        self.next: int | None = None
        self.log_gets = 0

    def get(self, key: str) -> bytes:
        if self.next is not None and "/_log/" in key:
            self.log_gets += 1
            assert self.log_gets <= self.max_log_gets, "the log was read without end"
            put_commit(self, self.root, self.next, commit(1000 + self.next, Add(f"data/fire{self.next}", 1)))
            self.next += 1
        return super().get(key)


class ClaimHook(MemoryStore):
    def __init__(self) -> None:
        super().__init__()
        self.before_next_claim: Callable[[], object] | None = None

    def put_if_absent(self, key: str, data: bytes) -> None:
        hook = self.before_next_claim
        if hook is not None and "/_log/" in key:
            self.before_next_claim = None
            hook()
        super().put_if_absent(key, data)


def ordered(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True))


def arrow_filter(filter: Any) -> pc.Expression:
    ops: dict[str, Callable[[pc.Expression, Any], pc.Expression]] = {
        "==": lambda e, v: e == v,
        "!=": lambda e, v: e != v,
        "<": lambda e, v: e < v,
        "<=": lambda e, v: e <= v,
        ">": lambda e, v: e > v,
        ">=": lambda e, v: e >= v,
        "in": lambda e, v: e.isin(list(v)),
        "is_null": lambda e, v: e.is_null(),
    }
    terms = [ops[op](pc.field(*path.split(".")), value) for path, op, value in filter]
    expression = terms[0]
    for term in terms[1:]:
        expression = expression & term
    return expression
