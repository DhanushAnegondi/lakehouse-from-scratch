import hashlib, json, random, statistics, sys, time, uuid
from types import MappingProxyType
import pyarrow as pa, pyarrow.compute as pc

sys.path.insert(0, ".")
sys.path.insert(0, sys.argv[1])
from spike import file_stats, may_match, leaves, timed, fields, schema, rows, ids  # noqa
from lakelog.actions import Add, Metadata, Protocol, Version
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.replay import Snapshot

rng = random.Random(7)
base = rows.to_pylist()
N, PER = 10_000, int(sys.argv[2])
stats, stats_cut = [], []
drop = {ids["_cursor"], ids["title"], ids["meta.id"], ids["user_hash"]}
t0 = time.perf_counter()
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
    t = pa.Table.from_pylist(part, schema=schema)
    stats.append(file_stats(t, fields))
    stats_cut.append(file_stats(t, fields, drop=drop))
print(f"generated {N} files x {PER} rows in {time.perf_counter() - t0:.1f} s")
for label, ss in (("none", [None] * N), ("all 19 leaves", stats), ("cut 4 long strings", stats_cut)):
    sz = [len(s) for s in ss if s]
    if sz:
        print(f"{label}: stats bytes per Add p50 {statistics.median(sz):.0f} max {max(sz)}")
    adds = {}
    for i in range(N):
        p = "data/" + hashlib.md5(str(i).encode()).hexdigest() + ".parquet"
        adds[p] = Add(p, 6000, ss[i])
    snap = Snapshot(Version(9999), 10**12, Metadata("t" * 32, fields, 23), Protocol(1, 1), MappingProxyType(adds), MappingProxyType({}), MappingProxyType({}))
    data, e50, emax = timed(lambda: encode_checkpoint(snap, "c" * 32))
    _, d50, dmax = timed(lambda: decode_checkpoint(data))
    print(f"  checkpoint {len(data):,} B; encode p50 {e50:.1f} max {emax:.1f} ms; decode p50 {d50:.1f} max {dmax:.1f} ms")
    if sz:
        lo = sorted(json.loads(s)["min"][str(ids["meta.dt"])] for s in ss)[int(N * 0.97)]
        terms = [(ids["meta.dt"], ">=", lo)]
        kept, m50, mmax = timed(lambda: sum(may_match(a.stats, terms) for a in snap.files.values()))
        print(f"  may_match meta.dt >= p97 over 10k: kept {kept}, p50 {m50:.1f} max {mmax:.1f} ms")
if len(sys.argv) > 3:
    open(sys.argv[3], "w").write("\n".join(stats) + "\n")
