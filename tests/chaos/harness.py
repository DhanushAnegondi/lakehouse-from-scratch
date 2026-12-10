import os
import random
import threading
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import pyarrow as pa
from botocore.config import Config

from lakelog.actions import Txn, Version
from lakelog.conflict import Isolation
from lakelog.errors import Conflict, VersionExists
from lakelog.store import LocalStore, ObjectStore, S3Store
from lakelog.table import Table
from tests.chaos.oracle import Op, Outcome

ROOT = "t"
SCHEMA = pa.schema([("id", pa.string()), ("bucket", pa.int64())])
BUCKETS = 4
CONFLICT_RERUNS = 3


def batch(writer: str, n: int) -> pa.Table:
    ids = [f"{writer}-{n}-{i}" for i in range(2)]
    return pa.table(
        {
            "id": pa.array(ids, pa.string()),
            "bucket": pa.array([(n + i) % BUCKETS for i in range(2)], pa.int64()),
        }
    )


def run_appender(
    table: Table, writer: str, commits: int, use_txn: bool, start: threading.Barrier | None
) -> list[Op]:
    if start is not None:
        start.wait()
    journal: list[Op] = []
    acked, n = 0, 0
    while acked < commits:
        assert n < 3 * commits, f"{writer}: {n} ops for {acked} acked commits"
        data = batch(writer, n)
        rows = tuple(data.column("id").to_pylist())
        txn = Txn(writer, acked) if use_txn else None
        for rerun in range(CONFLICT_RERUNS + 1):
            try:
                version: Version | None = table.append(data) if txn is None else table.append(data, txn=txn)
            except Conflict:
                if rerun < CONFLICT_RERUNS:
                    continue
                journal.append(Op(writer, "append", "conflict", rows=rows))
            except VersionExists:
                journal.append(Op(writer, "append", "exhausted", rows=rows))
            else:
                outcome: Outcome = "skipped" if version is None else "acked"
                journal.append(Op(writer, "append", outcome, version, rows))
                acked += version is not None
            break
        n += 1
    return journal


def run_deleter(
    table: Table, writer: str, ops: int, isolation: Isolation, seed: int, start: threading.Barrier | None
) -> list[Op]:
    if start is not None:
        start.wait()
    rng = random.Random(seed)
    journal: list[Op] = []
    for _ in range(ops):
        k = rng.randrange(BUCKETS)
        chosen = (k,) if rng.random() < 0.5 else tuple(sorted({k, (k + 1) % BUCKETS}))
        for rerun in range(CONFLICT_RERUNS + 1):
            try:
                version = table.delete_where([("bucket", "in", chosen)], isolation=isolation)
            except Conflict:
                if rerun < CONFLICT_RERUNS:
                    continue
                journal.append(Op(writer, "delete", "conflict", buckets=chosen, isolation=isolation))
            except VersionExists:
                journal.append(Op(writer, "delete", "exhausted", buckets=chosen, isolation=isolation))
            else:
                done: Outcome = "nothing" if version is None else "acked"
                journal.append(Op(writer, "delete", done, version, buckets=chosen, isolation=isolation))
            break
    return journal


def run_maintainer(table: Table, writer: str, done: threading.Event, every_s: float) -> list[Op]:
    journal: list[Op] = []
    while True:
        last = done.is_set()  # one pass after the writers stop, since every racing pass may lose to a delete
        for rerun in range(CONFLICT_RERUNS + 1):
            try:
                version = table.compact()
            except Conflict:
                if rerun < CONFLICT_RERUNS:
                    continue
                journal.append(Op(writer, "compact", "conflict"))
            else:
                journal.append(Op(writer, "compact", "nothing" if version is None else "acked", version))
            break
        table.checkpoint()
        if last:
            return journal
        done.wait(every_s)


def race(
    open_table: Callable[[], Table],
    *,
    appenders: int = 0,
    appends_each: int = 0,
    txn_appenders: int = 0,
    deleters: int = 0,
    deletes_each: int = 0,
    isolation: Isolation = "write_serializable",
    seed: int = 0,
    tag: str = "",
    maintainers: int = 0,
    maintain_every_s: float = 2.0,
) -> tuple[list[Op], list[Table]]:
    writers = appenders + deleters
    if deleters:  # one row in every bucket, so each deleter's first op has work even before an append lands
        ids = pa.array([f"s{tag}-{b}" for b in range(BUCKETS)], pa.string())
        open_table().append(pa.table({"id": ids, "bucket": pa.array(range(BUCKETS), pa.int64())}))
    start = threading.Barrier(writers)
    tables = [open_table() for _ in range(writers)]
    done = threading.Event()
    with ThreadPoolExecutor(writers + maintainers) as pool:
        keepers = [
            pool.submit(run_maintainer, open_table(), f"m{tag}{m}", done, maintain_every_s)
            for m in range(maintainers)
        ]
        futures = [
            pool.submit(run_appender, tables[w], f"a{tag}{w}", appends_each, w < txn_appenders, start)
            for w in range(appenders)
        ] + [
            pool.submit(
                run_deleter, tables[appenders + d], f"d{tag}{d}", deletes_each, isolation, seed + d, start
            )
            for d in range(deleters)
        ]
        try:
            journal = [op for f in futures for op in f.result()]
        finally:
            done.set()
        journal += [op for f in keepers for op in f.result()]
    return journal, tables


def append_in_a_process(args: tuple[str, str, int]) -> list[Op]:
    root, writer, commits = args
    table = Table.open(LocalStore(Path(root)), ROOT)
    return run_appender(table, writer, commits, use_txn=False, start=None)


def s3_at(bucket: str, endpoint: str | None = None) -> S3Store:
    client = boto3.client(
        "s3",
        endpoint_url=endpoint or os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
        config=Config(max_pool_connections=32),
    )
    return S3Store(client, bucket, "lakelog")


def minio_store() -> S3Store:
    store = s3_at(f"chaos-{uuid.uuid4().hex[:12]}")
    store.client.create_bucket(Bucket=store.bucket)
    return store


def new_table(store: ObjectStore) -> Callable[[], Table]:
    Table.create(store, ROOT, SCHEMA)
    return lambda: Table.open(store, ROOT)


def acked(journal: list[Op], kind: str) -> list[Op]:
    return [op for op in journal if op.kind == kind and op.outcome == "acked"]
