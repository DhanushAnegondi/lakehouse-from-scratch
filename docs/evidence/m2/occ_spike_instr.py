"""Spike: W writer threads x N blind-append commits with incremental catch-up (LIST start_after + GET winners).

Measures wall time, attempts per commit and requests per commit on LocalStore and MinIO, with and without backoff.
Usage: python occ_spike.py local|s3 W N base_ms cap_ms
"""

import collections
import os
import random
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import boto3

from lakelog.actions import Add, Commit, CommitInfo, Metadata, Protocol, Version, decode_commit, encode_commit
from lakelog.errors import VersionExists
from lakelog.log import COMMIT_NAME, commit_key
from lakelog.store import LocalStore, S3Store

ROOT = "t"


def list_after_local(store: LocalStore, after: int) -> list[int]:
    names = os.listdir(store.root / ROOT / "_log")
    floor = f"{after:020d}.json"
    return sorted(int(n[:20]) for n in names if COMMIT_NAME.fullmatch(n) and n > floor)


def list_after_s3(store: S3Store, after: int) -> list[int]:
    prefix = f"{store.prefix}{ROOT}/_log/"
    pages = store.client.get_paginator("list_objects_v2").paginate(
        Bucket=store.bucket, Prefix=prefix, StartAfter=f"{prefix}{after:020d}.json"
    )
    names = (o["Key"].removeprefix(prefix) for p in pages for o in p.get("Contents", []))
    return [int(n[:20]) for n in names if COMMIT_NAME.fullmatch(n)]


def main() -> None:
    kind, w, n, base_ms, cap_ms = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5])
    relist = len(sys.argv) > 6 and sys.argv[6] == "relist"
    buckets = collections.defaultdict(lambda: [0, 0])
    if kind == "local":
        store = LocalStore(Path(tempfile.mkdtemp()))
        list_after = list_after_local
    else:
        client = boto3.client(
            "s3", endpoint_url="http://localhost:9000", aws_access_key_id="minioadmin",
            aws_secret_access_key="minioadmin", region_name="us-east-1",
        )
        bucket = f"spike-{uuid.uuid4().hex[:8]}"
        client.create_bucket(Bucket=bucket)
        store = S3Store(client, bucket, "")
        list_after = list_after_s3
    meta = Metadata("x", (), 1)
    store.put_if_absent(commit_key(ROOT, 0), encode_commit(Commit(CommitInfo(1, "create", "c0"), (Protocol(1, 1), meta))))

    attempts: list[int] = []
    req = collections.Counter()
    lock = threading.Lock()

    def writer(wid: int) -> None:
        rng = random.Random(wid)
        version, ts, files = 0, 1, {}
        local_att, local_req = [], collections.Counter()
        for i in range(n):
            path = f"data/{uuid.uuid4().hex}.parquet"
            store.put(f"{ROOT}/{path}", b"x" * 1024)
            local_req["put_data"] += 1
            cid = uuid.uuid4().hex
            a = 0
            while True:
                a += 1
                fetched = 0
                while True:
                    new = list_after(store, version)
                    local_req["list"] += 1
                    if new:
                        files = dict(files)
                    for v in new:
                        c = decode_commit(store.get(commit_key(ROOT, v)))
                        local_req["get"] += 1
                        fetched += 1
                        for act in c.actions:
                            if isinstance(act, Add):
                                files[act.path] = act
                        version, ts = v, c.info.timestamp_ms
                    if not (relist and new):
                        break
                bk = min(fetched, 40) // 5 * 5
                ts = max(time.time_ns() // 1_000_000, ts + 1)
                staged = Commit(CommitInfo(ts, "append", cid), (Add(path, 1024),))
                try:
                    store.put_if_absent(commit_key(ROOT, version + 1), encode_commit(staged))
                    local_req["put_commit"] += 1
                    files = dict(files)
                    files[path] = staged.actions[0]
                    version += 1
                    with lock:
                        buckets[bk][0] += 1
                    break
                except VersionExists:
                    local_req["put_commit"] += 1
                    with lock:
                        buckets[bk][1] += 1
                    if base_ms:
                        time.sleep(rng.uniform(0, min(cap_ms, base_ms * 2 ** (a - 1))) / 1000)
            local_att.append(a)
        with lock:
            attempts.extend(local_att)
            req.update(local_req)

    t0 = time.perf_counter()
    threads = [threading.Thread(target=writer, args=(k,)) for k in range(w)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - t0
    final = list_after(store, -1)
    total = w * n
    assert final == list(range(total + 1)), "gap or missing version"
    attempts.sort()
    print(
        f"{kind} W={w} N={n} base={base_ms}ms cap={cap_ms}ms commits={total} wall={wall:.1f}s "
        f"rate={total / wall:.0f}/s attempts mean={sum(attempts) / total:.2f} p50={attempts[total // 2]} "
        f"p99={attempts[int(total * 0.99)]} max={attempts[-1]} req/commit="
        + ",".join(f"{k}:{v / total:.1f}" for k, v in sorted(req.items()))
        + f" relist={relist}"
    )
    for k in sorted(buckets):
        won, lost = buckets[k]
        print(f"  winners fetched {k}-{k+4}: attempts={won+lost} loss_rate={lost/(won+lost):.2f}")


if __name__ == "__main__":
    main()
