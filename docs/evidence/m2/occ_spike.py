"""Spike for docs/design/02-concurrency.md: W writer threads x N blind-append commits.

Two catch-up arms:
  list   the draft's loop: LIST _log/ after the read version, GET each newer commit, claim; on a loss sleep and repeat.
  probe  the approved loop: GET read.version+1, +2, ... until NotFound, then claim at once; on a loss GET the lost
         version (own-commit check), sleep, probe again until NotFound, claim.
Measures wall time, attempts per commit and requests per commit on LocalStore and MinIO (`make up`).
Usage: uv run python docs/evidence/m2/occ_spike.py local|s3 W N base_ms cap_ms list|probe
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

from lakelog.actions import Add, Commit, CommitInfo, Metadata, Protocol, decode_commit, encode_commit
from lakelog.errors import NotFound, VersionExists
from lakelog.log import COMMIT_NAME, commit_key
from lakelog.store import LocalStore, S3Store

ROOT = "t"


def list_after_local(store, after):
    names = os.listdir(store.root / ROOT / "_log")
    floor = f"{after:020d}.json"
    return sorted(int(n[:20]) for n in names if COMMIT_NAME.fullmatch(n) and n > floor)


def list_after_s3(store, after):
    prefix = f"{store.prefix}{ROOT}/_log/"
    pages = store.client.get_paginator("list_objects_v2").paginate(
        Bucket=store.bucket, Prefix=prefix, StartAfter=f"{prefix}{after:020d}.json"
    )
    names = (o["Key"].removeprefix(prefix) for p in pages for o in p.get("Contents", []))
    return [int(n[:20]) for n in names if COMMIT_NAME.fullmatch(n)]


def main() -> None:
    kind, w, n = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    base_ms, cap_ms, arm = float(sys.argv[4]), float(sys.argv[5]), sys.argv[6]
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
    req: collections.Counter[str] = collections.Counter()
    lock = threading.Lock()

    def writer(wid: int) -> None:
        rng = random.Random(wid)
        st = {"version": 0, "ts": 1, "files": {}}
        local_att, local_req = [], collections.Counter()

        def apply(c):
            st["files"] = dict(st["files"])
            for act in c.actions:
                if isinstance(act, Add):
                    st["files"][act.path] = act
            st["version"], st["ts"] = st["version"] + 1, c.info.timestamp_ms

        def probe():
            while True:
                try:
                    raw = store.get(commit_key(ROOT, st["version"] + 1))
                except NotFound:
                    local_req["get_404"] += 1
                    return
                local_req["get"] += 1
                apply(decode_commit(raw))

        def list_catch_up():
            new = list_after(store, st["version"])
            local_req["list"] += 1
            for v in new:
                assert v == st["version"] + 1, f"gap: listed {v} after {st['version']}"
                apply(decode_commit(store.get(commit_key(ROOT, v))))
                local_req["get"] += 1

        for _ in range(n):
            path = f"data/{uuid.uuid4().hex}.parquet"
            store.put(f"{ROOT}/{path}", b"x" * 1024)
            local_req["put_data"] += 1
            cid = uuid.uuid4().hex
            a = 0
            if arm == "probe":
                probe()  # the snapshot cache's catch-up at the start of every append
            while True:
                a += 1
                if arm == "list":
                    list_catch_up()
                ts = max(time.time_ns() // 1_000_000, st["ts"] + 1)
                staged = Commit(CommitInfo(ts, "append", cid), (Add(path, 1024),))
                local_req["put_commit"] += 1
                try:
                    store.put_if_absent(commit_key(ROOT, st["version"] + 1), encode_commit(staged))
                    apply(staged)
                    break
                except VersionExists:
                    if arm == "probe":
                        lost = decode_commit(store.get(commit_key(ROOT, st["version"] + 1)))
                        local_req["get"] += 1
                        assert lost.info.commit_id != cid
                        apply(lost)
                    if base_ms:
                        time.sleep(rng.uniform(0, min(cap_ms, base_ms * 2 ** (a - 1))) / 1000)
                    if arm == "probe":
                        probe()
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
        f"{kind} arm={arm} W={w} N={n} base={base_ms}ms cap={cap_ms}ms commits={total} wall={wall:.1f}s "
        f"rate={total / wall:.0f}/s attempts mean={sum(attempts) / total:.2f} p50={attempts[total // 2]} "
        f"p99={attempts[int(total * 0.99)]} max={attempts[-1]} req/commit="
        + ",".join(f"{k}:{v / total:.1f}" for k, v in sorted(req.items()))
    )


if __name__ == "__main__":
    main()
