import hashlib
import json
import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakelog.actions import (
    Add,
    Commit,
    CommitInfo,
    Field,
    Metadata,
    Protocol,
    Remove,
    Txn,
    Version,
    decode_commit,
)
from lakelog.actions import encode_commit as encode
from lakelog.replay import Snapshot, replay
from lakelog.store import LocalStore, ObjectInfo, ObjectStore
from lakelog.table import Table
from tests.builders import Clock, log_key

K = 10
STALE = 10 * K
SCHEMA = pa.schema([("id", pa.int64())])
Rows = list[dict[str, Any]]


def ckpt_key(root: str, version: int) -> str:
    return f"{root}/_log/{version:020d}.checkpoint.parquet"


def pointer_key(root: str) -> str:
    return f"{root}/_log/_last_checkpoint"


def checkpointed(store: ObjectStore, root: str = "t") -> list[int]:
    prefix = f"{root}/_log/"
    names = (o.key.removeprefix(prefix) for o in store.list(prefix))
    return sorted(int(n[:20]) for n in names if n.endswith(".checkpoint.parquet"))


def pointer(store: ObjectStore, root: str = "t") -> Any:
    return json.loads(store.get(pointer_key(root)))


def read_raw(store: ObjectStore, root: str, version: int) -> Commit:
    return decode_commit(store.get(log_key(root, version)))


def replayed(store: ObjectStore, root: str, top: int) -> Snapshot:
    return replay((Version(v), read_raw(store, root, v)) for v in range(top + 1))


def folded(store: ObjectStore, root: str, top: int) -> list[Snapshot]:
    snaps: list[Snapshot] = []
    for v in range(top + 1):
        snaps.append(replay([(Version(v), read_raw(store, root, v))], snaps[-1] if snaps else None))
    return snaps


def batch(i: int) -> pa.Table:
    return pa.table({"id": [i]}, schema=SCHEMA)


def grown(store: ObjectStore, appends: int, root: str = "t") -> Table:
    table = Table.create(store, root, SCHEMA, clock=Clock(1000))
    for i in range(appends):
        if table.append(batch(i)) % K == 0:
            assert table.checkpoint() == i + 1
    return table


def doctor(data: bytes, edit: Callable[[Rows], None]) -> bytes:
    table = pq.read_table(pa.BufferReader(data))
    rows = table.to_pylist()
    edit(rows)
    return parquet(pa.Table.from_pylist(rows, schema=table.schema))


def with_extra_column(data: bytes) -> bytes:
    table = pq.read_table(pa.BufferReader(data))
    return parquet(table.append_column("extra", pa.array([None] * table.num_rows, pa.string())))


def parquet(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd")
    return bytes(sink.getvalue().to_pybytes())


def only(rows: Rows, column: str) -> dict[str, Any]:
    [value] = [r[column] for r in rows if r[column] is not None]
    return dict(value)


def rows_of(rows: Rows, column: str) -> list[dict[str, Any]]:
    return [r for r in rows if r[column] is not None]


def warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.__dict__["lakelog"]["outcome"]
        for r in caplog.records
        if r.name == "lakelog.checkpoint" and r.levelno == logging.WARNING
    ]


class Requests:
    def __init__(self, inner: ObjectStore) -> None:
        self.inner = inner
        self.calls: list[tuple[str, str]] = []

    def gets(self) -> list[str]:
        return [key for op, key in self.calls if op == "get"]

    def lists(self) -> int:
        return sum(op == "list" for op, _ in self.calls)

    def get(self, key: str) -> bytes:
        self.calls.append(("get", key))
        return self.inner.get(key)

    def put(self, key: str, data: bytes) -> None:
        self.calls.append(("put", key))
        self.inner.put(key, data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        self.calls.append(("put_if_absent", key))
        self.inner.put_if_absent(key, data)

    def list(self, prefix: str) -> list[ObjectInfo]:
        self.calls.append(("list", prefix))
        return self.inner.list(prefix)

    def delete(self, key: str) -> None:
        self.calls.append(("delete", key))
        self.inner.delete(key)


class FailsPut(Requests):
    def __init__(self, inner: ObjectStore, suffix: str, error: type[Exception] = OSError) -> None:
        super().__init__(inner)
        self.suffix, self.error = suffix, error

    def put(self, key: str, data: bytes) -> None:
        if key.endswith(self.suffix):
            raise self.error(f"injected failure on {key}")
        super().put(key, data)


TEN_K = 10_000
TEN_K_CHECKPOINT = 9_990
AS_OF_CHECKPOINT = 7_770  # c1 of the as_of target 7777, which the committer writes on a real table
STATS = '{"numRecords":1,"minValues":{"id":0},"maxValues":{"id":99999},"nullCount":{"id":0},"pad":"xx"}'


def ten_k_path(v: int) -> str:  # uuid-length names, so the checkpoint is as big as a real table's
    return f"data/{hashlib.md5(str(v).encode()).hexdigest()}.parquet"


def ten_k_commit(v: int) -> Commit:
    info = CommitInfo(1000 + 2 * v, "create" if v == 0 else "append", f"c{v}")
    if v == 0:
        return Commit(info, (Protocol(1, 1), Metadata("t", (Field(1, "id", "int64", True),), 2)))
    actions: list[Add | Remove | Txn] = [Add(ten_k_path(v), 1000 + v, STATS)]
    if v % 100 == 0:
        actions.append(Remove(ten_k_path(v - 50)))
    if v % 7 == 0:
        actions.append(Txn("ingest", v, f"cursor-{v}"))
    return Commit(info, tuple(actions))


def write_ten_k(root: Path) -> list[tuple[Version, Commit]]:
    log = [(Version(v), ten_k_commit(v)) for v in range(TEN_K)]
    (root / "t" / "_log").mkdir(parents=True)
    written = 0
    for top in (AS_OF_CHECKPOINT, TEN_K_CHECKPOINT):
        for v, c in log[written : top + 1]:
            (root / log_key("t", v)).write_bytes(encode(c))
        assert Table.open(LocalStore(root), "t").checkpoint() == top
        written = top + 1
    for v, c in log[TEN_K_CHECKPOINT + 1 :]:
        (root / log_key("t", v)).write_bytes(encode(c))
    return log
