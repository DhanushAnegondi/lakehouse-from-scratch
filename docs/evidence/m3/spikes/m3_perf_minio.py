"""M3 perf on MinIO: the 10k-commit fixture uploaded, then cold loads and a cold as_of (needs make up)."""

import statistics
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from lakelog.replay import replay
from lakelog.table import Table
from tests.chaos.harness import minio_store
from tests.checkpoints import Requests, write_ten_k

with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    log = write_ten_k(root)
    store = minio_store()
    files = [p for p in root.rglob("*") if p.is_file() and ".lakelog-tmp" not in p.parts]
    t = time.perf_counter()
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda p: store.put(p.relative_to(root).as_posix(), p.read_bytes()), files))
    print(f"uploaded {len(files):,} objects in {time.perf_counter() - t:.1f} s")
    expected = replay(log)
    for label, call, check in (
        ("cold Table.open().snapshot() at v9999", lambda t: t.snapshot(), lambda s: s == expected),
        ("cold snapshot(as_of=ts(7777))", lambda t: t.snapshot(as_of=1000 + 2 * 7777), lambda s: s.version == 7777),
    ):
        walls, gets = [], set()
        for _ in range(7):
            counted = Requests(store)
            t = time.perf_counter()
            snap = call(Table.open(counted, "t"))
            walls.append(time.perf_counter() - t)
            assert check(snap) and counted.lists() == 0
            gets.add(len(counted.gets()))
        print(f"MinIO {label}: p50 {statistics.median(walls) * 1e3:.0f} ms, max {max(walls) * 1e3:.0f} ms "
              f"over 7 runs; GETs {sorted(gets)}, LISTs [0]")
