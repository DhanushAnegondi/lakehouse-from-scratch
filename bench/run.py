"""T62 benchmarks: commit latency, snapshot load, conflict rate, checkpoint cost. See bench/README.md."""

import argparse
import contextlib
import json
import logging
import math
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from mypy_boto3_s3.type_defs import ObjectIdentifierTypeDef

from lakelog.actions import Add, Commit, CommitInfo, Version, encode_commit, wall_ms
from lakelog.commit import RetryPolicy
from lakelog.log import checkpoint_key, load_snapshot, pointer_key, write_commit
from lakelog.store import LocalStore, ObjectInfo, ObjectStore, S3Store
from lakelog.table import Table

SEED = 62
SCHEMA = pa.schema([("id", pa.string()), ("bucket", pa.int64())])
ROWS = 10  # rows per blind append
WRITERS = (1, 2, 4, 8, 16)
TAIL = 50  # commits after the checkpoint in the "near the head" case (STALE is 100)
TARGETS = {
    "commit_p99_s3_ms": 300.0,
    "snapshot_ckpt_s": 2.0,
    "append_attempts": 5,
}
Json = dict[str, Any]


def ms(ns: float) -> float:
    return round(ns / 1e6, 3)


def pct(sorted_ns: list[int], q: float) -> int:
    return sorted_ns[min(len(sorted_ns) - 1, math.ceil(q * len(sorted_ns)) - 1)]


def summary(ns: list[int]) -> Json:
    s = sorted(ns)
    return dict(
        n=len(s),
        min_ms=ms(s[0]),
        p50_ms=ms(pct(s, 0.50)),
        p95_ms=ms(pct(s, 0.95)),
        p99_ms=ms(pct(s, 0.99)),
        max_ms=ms(s[-1]),
        mean_ms=ms(statistics.fmean(s)),
        stdev_ms=ms(statistics.stdev(s)) if len(s) > 1 else 0.0,
    )


def verdict(ok: bool | None) -> str:
    return "n/a" if ok is None else "pass" if ok else "fail"


def timed(fn: Callable[..., object], *args: Any) -> int:
    t0 = time.perf_counter_ns()
    fn(*args)
    return time.perf_counter_ns() - t0


class Tap(logging.Handler):
    """Collects the per-commit record lakelog already logs (attempts, elapsed_ms, backoff_ms, outcome)."""

    def __init__(self, name: str) -> None:
        super().__init__()
        self.name, self.records = name, []  # type: str, list[Json]

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(dict(getattr(record, "lakelog", {})))

    def __enter__(self) -> "Tap":
        log = logging.getLogger(self.name)
        log.setLevel(logging.INFO)
        log.addHandler(self)
        return self

    def __exit__(self, *exc: object) -> None:
        logging.getLogger(self.name).removeHandler(self)


class Counting:
    """Wraps a store and counts calls, so a load's GET count is on record next to its time."""

    def __init__(self, inner: ObjectStore) -> None:
        self.inner, self.calls = inner, dict(get=0, put=0, put_if_absent=0, list=0)

    def get(self, key: str) -> bytes:
        self.calls["get"] += 1
        return self.inner.get(key)

    def put(self, key: str, data: bytes) -> None:
        self.calls["put"] += 1
        self.inner.put(key, data)

    def put_if_absent(self, key: str, data: bytes) -> None:
        self.calls["put_if_absent"] += 1
        self.inner.put_if_absent(key, data)

    def list(self, prefix: str) -> list[ObjectInfo]:
        self.calls["list"] += 1
        return self.inner.list(prefix)

    def delete(self, key: str) -> None:
        self.inner.delete(key)


def batch(rng: random.Random, tag: str) -> pa.Table:
    return pa.table(
        {
            "id": pa.array([f"{tag}-{i}" for i in range(ROWS)], pa.string()),
            "bucket": pa.array([rng.randrange(4) for _ in range(ROWS)], pa.int64()),
        }
    )


def parquet_bytes(data: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(data, sink)
    return bytes(sink.getvalue().to_pybytes())


def synthetic(v: int, base_ms: int) -> Commit:
    info = CommitInfo(base_ms + v, "append", f"{v:032x}", v - 1)
    return Commit(info, (Add(f"data/{v:08d}.parquet", 1024),))


def build_log(store: ObjectStore, root: str, first: int, last: int, base_ms: int) -> None:
    """Commits first..last as tiny synthetic adds written through lakelog's own write_commit, 16 at a time."""
    with ThreadPoolExecutor(16) as pool:
        list(
            pool.map(
                lambda v: write_commit(store, root, Version(v), synthetic(v, base_ms)), range(first, last + 1)
            )
        )


def new_log(store: ObjectStore, root: str, n: int) -> tuple[Table, int]:
    table = Table.create(store, root, SCHEMA)
    base = wall_ms() + 1
    build_log(store, root, 1, n, base)
    return table, base


def drop_checkpoint(store: ObjectStore, root: str, version: int) -> None:
    store.delete(pointer_key(root))
    store.delete(checkpoint_key(root, version))


def hardware() -> Json:
    cpu = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in Path("/proc/cpuinfo").read_text().splitlines()
            if ln.startswith("model name")
        ),
        "unknown",
    )
    mem_kb = next(
        int(ln.split()[1])
        for ln in Path("/proc/meminfo").read_text().splitlines()
        if ln.startswith("MemTotal")
    )
    return dict(
        cpu_model=cpu,
        cores_logical=os.cpu_count(),
        cores_usable=len(os.sched_getaffinity(0)),
        ram_gib=round(mem_kb / 1024 / 1024, 2),
        loadavg_at_start=Path("/proc/loadavg").read_text().split()[:3],
    )


def git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=False).stdout.strip()


# 1. uncontended commit latency -------------------------------------------------------------------------


def bench_commit_latency(name: str, store: ObjectStore, n: int, warmup: int) -> Json:
    rng = random.Random(SEED)
    table = Table.create(store, "lat", SCHEMA, retry=RetryPolicy(rng=random.Random(SEED).random))
    for i in range(warmup):
        table.append(batch(rng, f"w{i}"))
    data = [batch(rng, f"m{i}") for i in range(n)]
    with Tap("lakelog.commit") as tap:
        total = [timed(table.append, d) for d in data]
    commit_only = [int(r["elapsed_ms"] * 1e6) for r in tap.records]  # lakelog's own monotonic clock
    sample = parquet_bytes(data[0])
    snap = load_snapshot(store, "lat")
    commit_bytes = len(encode_commit(synthetic(1, 0)))
    base = wall_ms() + 1
    put_commit = [timed(write_commit, store, "putonly", Version(v), synthetic(v, base)) for v in range(n)]
    put_data = [timed(store.put, f"putonly/data/{i}.parquet", sample) for i in range(n)]
    attempts = [r["attempts"] for r in tap.records]
    p99 = summary(total)["p99_ms"]
    return dict(
        store=name,
        n=n,
        warmup=warmup,
        rows_per_commit=ROWS,
        data_file_bytes=len(sample),
        commit_json_bytes=commit_bytes,
        append_total=summary(total),
        within_append_commit_call=summary(commit_only),
        put_commit_alone=summary(put_commit),
        put_data_file_alone=summary(put_data),
        max_attempts_seen=max(attempts),
        live_files_after=len(snap.files),
        target=dict(p99_ms_lt=TARGETS["commit_p99_s3_ms"], applies_to="s3"),
        result="n/a" if name != "s3" else verdict(p99 < TARGETS["commit_p99_s3_ms"]),
    )


# 2. snapshot load ----------------------------------------------------------------------------------------


def cold_loads(store: ObjectStore, root: str, runs: int, expect: int) -> Json:
    counted = Counting(store)
    ns: list[int] = []
    for i in range(runs + 1):  # first run is the warmup
        counted.calls.update(get=0, list=0)
        t0 = time.perf_counter_ns()
        snap = load_snapshot(counted, root)
        dt = time.perf_counter_ns() - t0
        assert snap.version == expect and len(snap.files) == expect, (snap.version, len(snap.files))
        if i:
            ns.append(dt)
    return dict(
        runs=runs,
        median_ms=ms(statistics.median(ns)),
        **summary(ns),
        gets_per_load=counted.calls["get"],
        lists_per_load=counted.calls["list"],
    )


def bench_snapshot(name: str, store: ObjectStore, n: int, runs: int, replay_runs: int) -> Json:
    tail = min(TAIL, n // 10)
    table, base = new_log(store, "snap", n - tail)
    ckpt_at = table.checkpoint()
    build_log(store, "snap", n - tail + 1, n, base)
    with_ckpt = cold_loads(store, "snap", runs, n)
    drop_checkpoint(store, "snap", ckpt_at)
    replay = cold_loads(store, "snap", replay_runs, n)
    return dict(
        store=name,
        commits=n,
        checkpoint_version=ckpt_at,
        commits_after_checkpoint=tail,
        add_bytes_declared_per_commit=1024,
        rows_per_commit=0,
        note="synthetic adds, no data files: measures log read and replay only",
        with_checkpoint=with_ckpt,
        no_checkpoint_full_replay=replay,
        target=dict(median_s_lt=TARGETS["snapshot_ckpt_s"], applies_to="with_checkpoint"),
        result=verdict(with_ckpt["median_ms"] / 1000 < TARGETS["snapshot_ckpt_s"]),
    )


# 3. conflict rate vs writers -----------------------------------------------------------------------------


def bench_conflicts(store: ObjectStore, writers: int, commits: int) -> Json:
    root = f"conf{writers}"
    Table.create(store, root, SCHEMA)
    barrier = threading.Barrier(writers + 1)
    lat: list[list[int]] = [[] for _ in range(writers)]
    errors: list[str] = []

    def writer(w: int) -> None:
        rng = random.Random(SEED + w)
        table = Table.open(store, root, retry=RetryPolicy(rng=random.Random(SEED + 1000 + w).random))
        data = [batch(rng, f"{w}-{i}") for i in range(commits)]
        barrier.wait()
        for d in data:
            try:
                lat[w].append(timed(table.append, d))
            except (
                Exception
            ) as e:  # a lost-all-attempts VersionExists or a Conflict counts as a failed commit
                errors.append(repr(e))

    with Tap("lakelog.commit") as tap:
        threads = [threading.Thread(target=writer, args=(w,)) for w in range(writers)]
        for t in threads:
            t.start()
        barrier.wait()
        t0 = time.perf_counter_ns()
        for t in threads:
            t.join()
        wall = time.perf_counter_ns() - t0
    recs = [r for r in tap.records if r["outcome"] == "committed"]
    attempts = [r["attempts"] for r in recs]
    total_attempts = sum(r["attempts"] for r in tap.records)
    retries = sorted(a - 1 for a in attempts)
    retried = [int(r["elapsed_ms"] * 1e6) for r in recs if r["attempts"] > 1]
    ok = len(recs) == writers * commits and not errors and max(attempts) <= TARGETS["append_attempts"]
    return dict(
        writers=writers,
        commits_per_writer=commits,
        commits_ok=len(recs),
        commits_failed=len(errors),
        errors=errors[:5],
        attempts_per_commit=round(total_attempts / max(1, len(recs)), 3),
        attempts_max=max(attempts, default=0),
        conflict_rate=round((total_attempts - len(recs)) / max(1, total_attempts), 4),
        retries_per_commit_p99=retries[min(len(retries) - 1, math.ceil(0.99 * len(retries)) - 1)]
        if retries
        else 0,
        retried_commit_latency=summary(retried) if retried else None,
        append_latency=summary([x for xs in lat for x in xs]),
        throughput_commits_per_s=round(len(recs) / (wall / 1e9), 2),
        wall_s=round(wall / 1e9, 3),
        within_5_attempts=sum(a <= TARGETS["append_attempts"] for a in attempts),
        target=dict(all_commits_within_attempts=TARGETS["append_attempts"]),
        result=verdict(ok),
    )


# 4. checkpoint cost --------------------------------------------------------------------------------------


def bench_checkpoint(name: str, store: ObjectStore, n: int, runs: int) -> Json:
    root = f"ckpt{n}"
    table, _ = new_log(store, root, n)
    total, load, write, size = [], [], [], 0
    with Tap("lakelog.checkpoint") as tap:
        for i in range(runs + 1):  # first run is the warmup
            load_ns = timed(load_snapshot, store, root)
            tap.records.clear()
            t0 = time.perf_counter_ns()
            version = table.checkpoint()
            dt = time.perf_counter_ns() - t0
            written = [r for r in tap.records if r.get("outcome") == "written"]
            assert len(written) == 1 and version == n, (written, version)
            if i:
                total.append(dt)
                load.append(load_ns)
                write.append(int(written[0]["elapsed_ms"] * 1e6))
                size = written[0]["bytes"]
            drop_checkpoint(store, root, version)
    return dict(
        store=name,
        commits=n,
        runs=runs,
        checkpoint_bytes=size,
        checkpoint_total=summary(total),
        of_which_cold_load=summary(load),
        of_which_encode_and_put=summary(write),
        target=dict(spec="none; informational, revisits D-028/D-032 (hook cost was 19-25% on MinIO)"),
        result="n/a",
    )


# driver --------------------------------------------------------------------------------------------------


@contextlib.contextmanager
def open_store(name: str) -> Iterator[ObjectStore]:
    if name == "local":
        with tempfile.TemporaryDirectory(prefix="lakelog-bench-") as d:
            yield LocalStore(Path(d))
        return
    client = boto3.client(
        "s3",
        endpoint_url=os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000"),
        aws_access_key_id="minioadmin",
        aws_secret_access_key="minioadmin",
        region_name="us-east-1",
        config=Config(max_pool_connections=32),
    )
    bucket = f"bench-{uuid.uuid4().hex[:12]}"
    client.create_bucket(Bucket=bucket)
    try:
        yield S3Store(client, bucket, "lakelog")
    finally:
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            keys: list[ObjectIdentifierTypeDef] = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if keys:
                client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
        client.delete_bucket(Bucket=bucket)


def line(label: str, **kv: object) -> None:
    print(f"{label:<28} " + "  ".join(f"{k}={v}" for k, v in kv.items()), flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quick", action="store_true", help="small N, local store only (smoke run)")
    ap.add_argument("--stores", help="comma list of local,s3 (default: local with --quick, else local,s3)")
    ap.add_argument(
        "--out", help="output path (default bench/results.json, bench/results-quick.json for --quick)"
    )
    args = ap.parse_args()
    quick = args.quick
    stores = (args.stores or ("local" if quick else "local,s3")).split(",")
    p: Json = (
        dict(
            n=30,
            warmup=3,
            snap_n=300,
            snap_runs=3,
            replay_runs=2,
            ckpt_ns=(100, 300),
            ckpt_runs=2,
            writers=(1, 2, 4),
            per_writer=3,
        )
        if quick
        else dict(
            n=500,
            warmup=20,
            snap_n=10_000,
            snap_runs=7,
            replay_runs=3,
            ckpt_ns=(1_000, 10_000),
            ckpt_runs=5,
            writers=WRITERS,
            per_writer=50,
        )
    )
    out = Path(args.out or Path(__file__).parent / ("results-quick.json" if quick else "results.json"))
    started = datetime.now(UTC)
    results: Json = dict(commit_latency={}, snapshot_load={}, conflict_rate={}, checkpoint_cost={})
    for name in stores:
        with open_store(name) as store:
            r = results["commit_latency"][name] = bench_commit_latency(name, store, p["n"], p["warmup"])
            line(
                f"commit latency [{name}]",
                **{k: r["append_total"][k] for k in ("p50_ms", "p95_ms", "p99_ms")},
                put_commit_p50=r["put_commit_alone"]["p50_ms"],
                put_data_p50=r["put_data_file_alone"]["p50_ms"],
                result=r["result"],
            )
            r = results["snapshot_load"][name] = bench_snapshot(
                name, store, p["snap_n"], p["snap_runs"], p["replay_runs"]
            )
            line(
                f"snapshot load [{name}]",
                commits=r["commits"],
                ckpt_median_ms=r["with_checkpoint"]["median_ms"],
                ckpt_gets=r["with_checkpoint"]["gets_per_load"],
                replay_median_ms=r["no_checkpoint_full_replay"]["median_ms"],
                replay_gets=r["no_checkpoint_full_replay"]["gets_per_load"],
                result=r["result"],
            )
            results["checkpoint_cost"][name] = []
            for n in p["ckpt_ns"]:
                r = bench_checkpoint(name, store, n, p["ckpt_runs"])
                results["checkpoint_cost"][name].append(r)
                line(
                    f"checkpoint [{name}] {n}",
                    median_ms=r["checkpoint_total"]["p50_ms"],
                    load_median_ms=r["of_which_cold_load"]["p50_ms"],
                    put_median_ms=r["of_which_encode_and_put"]["p50_ms"],
                    bytes=r["checkpoint_bytes"],
                )
            if name == "s3":
                results["conflict_rate"][name] = []
                for w in p["writers"]:
                    r = bench_conflicts(store, w, p["per_writer"])
                    results["conflict_rate"][name].append(r)
                    line(
                        f"conflicts [{name}] W={w}",
                        attempts_per_commit=r["attempts_per_commit"],
                        conflict_rate=r["conflict_rate"],
                        retries_p99=r["retries_per_commit_p99"],
                        commits_per_s=r["throughput_commits_per_s"],
                        attempts_max=r["attempts_max"],
                        result=r["result"],
                    )
    doc: Json = dict(
        meta=dict(
            quick=quick,
            started_utc=started.isoformat(timespec="seconds"),
            lakelog_sha=git("rev-parse", "--short", "HEAD"),
            lakelog_tree_dirty=bool(git("status", "--porcelain", "--", "src")),
            hardware=hardware(),
            os=platform.platform(),
            python=sys.version.split()[0],
            stores=stores,
            local_store_dir=tempfile.gettempdir(),
            s3_endpoint=os.environ.get("LAKELOG_S3_ENDPOINT", "http://localhost:9000")
            if "s3" in stores
            else None,
            seed=SEED,
        ),
        method=dict(
            timer="time.perf_counter_ns",
            parameters={k: list(v) if isinstance(v, tuple) else v for k, v in p.items()},
            warmup="commit latency: warmup appends dropped; cold loads, checkpoints: first run dropped",
            percentile="nearest-rank on the sorted samples",
            conflict_source="record['attempts'] in lakelog.commit's INFO log record, read by a handler",
            threads="one Table handle and one Python thread per writer, released together by a barrier",
        ),
        targets=TARGETS,
        results=results,
    )
    out.write_text(json.dumps(doc, indent=2) + "\n")
    print(f"wrote {out} (quick={quick})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
