"""M4 perf: checkpoint size and hook cost at 10k live files, stats (lakelog.stats.file_stats) vs M3 (no stats).

Usage: PYTHONPATH=. uv run python docs/evidence/m4/spikes/m4_perf.py [minio]
The 10k files are distinct 30-row files drawn from the fixture with a seeded RNG (the design spike's generator,
04-schema-stats section 5); only their Add rows are built, so the checkpoint is the one a real 10k-file table holds.
"""

import hashlib
import json
import random
import statistics
import sys
import tempfile
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pyarrow as pa

from lakelog.actions import Add, Metadata, Protocol, Version, schema_from_arrow, schema_to_arrow
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.log import write_checkpoint
from lakelog.replay import Snapshot
from lakelog.stats import file_stats, may_match, resolve
from lakelog.store import LocalStore, ObjectStore
from lakelog.table import Table
from tests.builders import Clock
from tests.conftest import FIXTURE_PATH, FIXTURE_SCHEMA

RUNS, N, PER = 7, 10_000, 30


def timed(fn: Callable[[], Any], runs: int = RUNS) -> tuple[Any, list[float]]:
    walls = []
    for _ in range(runs):
        t = time.perf_counter()
        out = fn()
        walls.append(time.perf_counter() - t)
    return out, walls


def ms(xs: list[float]) -> str:
    return f"p50 {statistics.median(xs) * 1e3:.1f} ms, max {max(xs) * 1e3:.1f} ms over {len(xs)} runs"


fields = schema_from_arrow(FIXTURE_SCHEMA)
schema = schema_to_arrow(fields)
base = [json.loads(line) for line in FIXTURE_PATH.read_text().splitlines()]
rng = random.Random(7)
t0 = time.perf_counter()
stats, gen = [], []
for i in range(N):
    part = []
    for j in range(PER):
        r = json.loads(json.dumps(rng.choice(base)))
        r["meta"]["id"] = str(uuid.UUID(int=rng.getrandbits(128)))
        sec = 1796843330 + i * 6 + j * 6 // PER
        r["meta"]["dt"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + f".{rng.randrange(1000):03d}Z"
        r["meta"]["offset"] += i * 1000 + j
        r["id"] = None if r["id"] is None else r["id"] + i * 1000 + j
        r["timestamp"] = sec
        r["title"] = r["title"] + f" {rng.randrange(10**6)}"
        r["user_hash"] = "%012x" % rng.getrandbits(48)
        part.append(r)
    data = pa.Table.from_pylist(part, schema=schema)
    t = time.perf_counter()
    stats.append(file_stats(data, schema))
    gen.append(time.perf_counter() - t)
print("pyarrow", pa.__version__, "python", sys.version.split()[0])
print(f"generated {N:,} files x {PER} rows in {time.perf_counter() - t0:.1f} s; "
      f"file_stats p50 {statistics.median(gen) * 1e3:.2f} ms, max {max(gen) * 1e3:.2f} ms per file")
sizes = sorted(len(s) for s in stats)
print(f"stats per Add: p50 {statistics.median(sizes):.0f} B, max {sizes[-1]} B; "
      f"JSON-escaped in a commit line p50 {statistics.median(len(json.dumps(s)) - 2 for s in stats):.0f} B")

stores: list[tuple[str, Callable[[], ObjectStore]]] = []
tmp = tempfile.TemporaryDirectory()
stores.append(("LocalStore", lambda: LocalStore(Path(tmp.name))))
if "minio" in sys.argv[1:]:
    from tests.chaos.harness import minio_store

    stores.append(("MinIO", minio_store))

dt_id = resolve([("meta.dt", "==", "")], fields)[0].id
cut = sorted(json.loads(s)["min"][str(dt_id)] for s in stats)[int(N * 0.97)]
terms = resolve([("meta.dt", ">=", cut)], fields)
written: dict[str, dict[str, float]] = {}
for label, column in (("M3, no stats", [None] * N), ("M4, stats on all 19 leaves", stats)):
    adds = {}
    for i in range(N):
        p = "data/" + hashlib.md5(str(i).encode()).hexdigest() + ".parquet"
        adds[p] = Add(p, 6000, column[i])
    snap = Snapshot(Version(9999), 10**12, Metadata("t" * 32, fields, 23), Protocol(1, 1),
                    MappingProxyType(adds), MappingProxyType({}), MappingProxyType({}))
    data, enc = timed(lambda: encode_checkpoint(snap, "c" * 32))
    _, dec = timed(lambda: decode_checkpoint(data))
    print(f"\n## {label}\ncheckpoint {len(data):,} B")
    print(f"encode_checkpoint {ms(enc)}\ndecode_checkpoint {ms(dec)}")
    if column[0] is not None:
        kept, walls = timed(lambda: sum(may_match(a.stats, terms) for a in snap.files.values()))
        print(f"may_match meta.dt >= p97 over {N:,} Adds: kept {kept}, {ms(walls)}")
    for name, make in stores:
        store = make()
        _, walls = timed(lambda: write_checkpoint(store, "t", snap, "c" * 32))
        written.setdefault(name, {})[label] = statistics.median(walls)
        print(f"{name} write_checkpoint (encode + checkpoint PUT + pointer PUT): {ms(walls)}")

print("\n## A plain 30-row append (the commit the hook rides on, K = 10)")
for name, make in stores:
    table = Table.create(make(), "a", FIXTURE_SCHEMA, clock=Clock(1000))
    rows = pa.Table.from_pylist(base[:PER], schema=FIXTURE_SCHEMA)
    _, walls = timed(lambda: table.append(rows), runs=9)  # versions 1-9: no checkpoint fires
    append = statistics.median(walls)
    m3, m4 = written[name]["M3, no stats"], written[name]["M4, stats on all 19 leaves"]
    print(f"{name} append {ms(walls)}; hook write_checkpoint M3 {m3 * 1e3:.1f} -> M4 {m4 * 1e3:.1f} ms "
          f"(+{(m4 - m3) * 1e3:.1f}); amortized over K=10 appends: M3 {m3 / (10 * append):.0%}, M4 {m4 / (10 * append):.0%}")
