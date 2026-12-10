import json, random, statistics, sys, time, uuid
from types import MappingProxyType
sys.path.insert(0, sys.argv[1])
import ckpt_spike as k
from lakelog.actions import Add, Metadata, Protocol, Txn, Version
from lakelog.replay import Snapshot
from tests.builders import FIXTURE_FIELDS
rnd = random.Random(7)
def stats():
    cols = {f"c{i}": "".join(rnd.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(16)) for i in range(12)}
    return json.dumps({"numRecords": rnd.randint(1, 10**6), "minValues": cols, "maxValues": cols, "nullCount": {c: 0 for c in cols}})
for n in (10_000, 100_000):
    files = {(p := f"data/{uuid.uuid4().hex}.parquet"): Add(p, 6000, stats()) for _ in range(n)}
    snap = Snapshot(Version(n), 10**12, Metadata("t", FIXTURE_FIELDS, 23), Protocol(1, 1), MappingProxyType(files),
                    MappingProxyType({"ingest": Txn("ingest", n, "c")}), MappingProxyType({}))
    enc, dec = [], []
    for _ in range(7 if n == 10_000 else 3):
        t = time.perf_counter(); data = k.encode(snap, "id"); enc.append(time.perf_counter() - t)
        t = time.perf_counter(); back = k.decode(data); dec.append(time.perf_counter() - t)
    avg = sum(len(a.stats) for a in files.values()) / n
    print(f"n={n} stats~{avg:.0f}B bytes={len(data)} encode p50={statistics.median(enc)*1e3:.0f}ms max={max(enc)*1e3:.0f}ms "
          f"decode p50={statistics.median(dec)*1e3:.0f}ms max={max(dec)*1e3:.0f}ms equal={back == snap} runs={len(enc)}")
