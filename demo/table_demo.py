"""Walk the lakelog table API end to end: `make demo` (LocalStore) or `make demo ARGS=--s3` (MinIO)."""

import argparse
import logging
import os
import shutil
import tempfile
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa

from lakelog.actions import Version
from lakelog.errors import Conflict
from lakelog.store import LocalStore, ObjectInfo, ObjectStore, S3Store
from lakelog.table import HOUR_MS, Table

SCHEMA = pa.schema([("id", pa.int64()), ("city", pa.string())])
CITIES = ["Oslo", "Pune", "Lima", "Kyiv", "Nara"]


class Spy:
    """Wraps a store: counts reads, and runs a hook just before the next commit claim (a rival writer)."""

    def __init__(self, inner: ObjectStore) -> None:
        self.inner, self.data_reads, self.log_reads = inner, 0, 0
        self.rival: Callable[[], object] | None = None

    def get(self, key: str) -> bytes:
        self.data_reads += "/data/" in key
        self.log_reads += "/_log/" in key
        return self.inner.get(key)

    def put(self, key: str, data: bytes) -> None:
        self.inner.put(key, data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        rival, self.rival = (self.rival, None) if "/_log/" in key else (None, self.rival)
        if rival:
            rival()
        self.inner.put_if_absent(key, data)

    def list(self, prefix: str) -> list[ObjectInfo]:
        return self.inner.list(prefix)

    def delete(self, key: str) -> None:
        self.inner.delete(key)


def rows(first: int, n: int = 3) -> pa.Table:
    return pa.table({"id": range(first, first + n), "city": [CITIES[i % 5] for i in range(first, first + n)]})


def run(store: ObjectStore) -> None:
    attempts: list[int] = []

    class Tap(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            attempts.append(getattr(record, "lakelog", {}).get("attempts", 0))

    logging.getLogger("lakelog.commit").addHandler(Tap())
    logging.getLogger("lakelog.commit").setLevel(logging.INFO)
    now = [1_800_000_000_000]

    def clock() -> int:
        now[0] += 1000
        return now[0]

    spy = Spy(store)
    t = Table.create(spy, "t", SCHEMA, clock=clock)
    versions = [t.append(rows(i * 10)) for i in range(1, 4)]
    print(f"1. create + append: v0, then v{versions[0]}..v{versions[-1]}, {len(t.snapshot().files)} files")

    a, b = Table.open(spy, "t", clock=clock), Table.open(spy, "t", clock=clock)
    won: list[Version | None] = []
    spy.rival = lambda: won.append(a.append(rows(40)))
    attempts.clear()
    vb = b.append(rows(50))
    print(
        f"2. race: A took v{won[0]} mid-commit; B lost the claim, retried, landed v{vb} (attempts {attempts})"
    )

    spy.rival = lambda: won.append(a.delete_where([("id", "==", 10)]))
    try:
        b.delete_where([("id", "==", 10)])
    except Conflict as e:
        print(f"3. conflict: both deleted id 10; A won v{won[1]}, B got {e.kind} and committed nothing")

    stamp = t.history()[::-1][3][1].timestamp_ms
    by_v, by_t = t.scan(versions[-1]).num_rows, t.scan(as_of=stamp).num_rows
    print(f"4. time travel: v3 has {by_v} rows by version, {by_t} by timestamp; now {t.scan().num_rows}")

    t.add_column("score", pa.int64())
    t.rename_column("city", "town")
    t.append(pa.Table.from_pylist([{"id": 100, "town": "Oslo", "score": 7}], schema=t.scan().schema))
    old = t.scan(filter=[("id", "==", 20)]).to_pylist()
    print(f"5. evolve: columns {t.scan().schema.names}; a pre-evolution row still reads: {old}")

    spy.data_reads = 0
    hit = t.scan(filter=[("id", ">=", 100)])
    print(f"6. scan id >= 100: {hit.num_rows} row, read {spy.data_reads} of {len(t.snapshot().files)} files")

    spy.log_reads = 0
    Table.open(spy, "t", clock=clock).snapshot()
    before, ckpt = spy.log_reads, t.checkpoint()
    spy.log_reads = 0
    cold = Table.open(spy, "t", clock=clock).snapshot()
    print(
        f"7. checkpoint v{ckpt}: cold load read {before} log objects before, {spy.log_reads} after "
        f"(v{cold.version}, {len(cold.files)} files)"
    )

    now[0] += 2 * HOUR_MS
    found = t.vacuum(HOUR_MS, dry_run=True)
    gone = t.vacuum(HOUR_MS)
    print(
        f"8. vacuum (clock +2h, retention 1h): dry run found {len(found)}, deleted {len(gone)}; "
        f"{len(t.snapshot().files)} live files, {t.scan().num_rows} rows intact"
    )


def main(argv: Sequence[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="demo.table_demo")
    ap.add_argument("--s3", action="store_true", help="use MinIO (make up) instead of a temp LocalStore")
    ap.add_argument("--root", type=Path, help="LocalStore directory (default: a temp dir, removed after)")
    args = ap.parse_args(argv)
    if not args.s3:
        root = args.root or Path(tempfile.mkdtemp(prefix="lakelog-demo-"))
        print(f"store: LocalStore at {root}")
        try:
            run(LocalStore(root))
        finally:
            if args.root is None:
                shutil.rmtree(root, ignore_errors=True)
        return 0
    endpoint = os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000")
    client: Any = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
    )
    bucket = f"demo-{uuid.uuid4().hex[:12]}"
    client.create_bucket(Bucket=bucket)
    print(f"store: S3Store on {endpoint}, bucket {bucket}")
    try:
        run(S3Store(client, bucket, "lakelog"))
    finally:
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if keys:
                client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
        client.delete_bucket(Bucket=bucket)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
