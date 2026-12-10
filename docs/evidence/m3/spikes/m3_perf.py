"""M3 perf: the 10k-commit fixture (tests/checkpoints.write_ten_k) on LocalStore, cold load, as_of, codec."""

import statistics
import sys
import tempfile
import time
from pathlib import Path

import pyarrow as pa

from lakelog.actions import Version
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.log import checkpoint_key, read_commit
from lakelog.replay import replay
from lakelog.store import LocalStore
from lakelog.table import Table
from tests.checkpoints import Requests, write_ten_k

RUNS = 7


def ms(xs: list[float]) -> str:
    return f"p50 {statistics.median(xs) * 1e3:.1f} ms, max {max(xs) * 1e3:.1f} ms over {len(xs)} runs"


print("pyarrow", pa.__version__, "python", sys.version.split()[0])
with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    t = time.perf_counter()
    log = write_ten_k(root)
    print(f"fixture: 10,000 commits + checkpoints at 7770 and 9990 written in {time.perf_counter() - t:.2f} s")
    expected = replay(log)
    walls, gets, lists = [], set(), set()
    for _ in range(RUNS):
        store = Requests(LocalStore(root))
        t = time.perf_counter()
        snap = Table.open(store, "t").snapshot()
        walls.append(time.perf_counter() - t)
        assert snap == expected
        gets.add(len(store.gets()))
        lists.add(store.lists())
    print(f"cold Table.open().snapshot() at v9999: {ms(walls)}; GETs {sorted(gets)}, LISTs {sorted(lists)}; == replay")
    ts = 1000 + 2 * 7777
    for label, warm in (("warm", True), ("cold", False)):
        walls, gets = [], set()
        for _ in range(RUNS):
            store = Requests(LocalStore(root))
            table = Table.open(store, "t")
            if warm:
                table.snapshot()
                store.calls.clear()
            t = time.perf_counter()
            assert table.snapshot(as_of=ts).version == 7777
            walls.append(time.perf_counter() - t)
            gets.add(len(store.gets()))
            assert store.lists() == 0
        print(f"{label} snapshot(as_of=ts(7777)) -> 7777: {ms(walls)}; GETs {sorted(gets)}, LISTs [0]")
    store = LocalStore(root)
    data = store.get(checkpoint_key("t", 9990))
    base, cid = decode_checkpoint(data)
    print(f"checkpoint 9990: {len(data):,} bytes, {len(base.files):,} adds, {len(base.tombstones)} tombstones, "
          f"{len(base.txns)} txn apps")
    enc, dec = [], []
    for _ in range(RUNS):
        t = time.perf_counter()
        again = encode_checkpoint(base, cid)
        enc.append(time.perf_counter() - t)
        t = time.perf_counter()
        decode_checkpoint(again)
        dec.append(time.perf_counter() - t)
    print(f"encode_checkpoint: {ms(enc)}; byte-equal to the file: {again == data}")
    print(f"decode_checkpoint: {ms(dec)}")
    walls = []
    for _ in range(3):
        t = time.perf_counter()
        Table.open(store, "t").checkpoint()
        walls.append(time.perf_counter() - t)
    print(f"Table.checkpoint() at v9999 (cold load + GET + encode + 2 fsync'd puts): {ms(walls)}")
    t = time.perf_counter()
    full = replay((Version(v), read_commit(store, "t", Version(v))) for v in range(10_000))
    print(f"reference, M2-style full replay by 10,000 GETs: {(time.perf_counter() - t) * 1e3:.0f} ms (1 run); "
          f"equal {full == expected}")
