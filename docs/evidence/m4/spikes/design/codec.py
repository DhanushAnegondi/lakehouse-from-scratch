import hashlib, json, random, statistics, sys, time
import pyarrow as pa, pyarrow.parquet as pq
sys.path.insert(0, ".")
from lakelog.checkpoint import SCHEMA

lines = [l for l in open(sys.argv[1]) if l.startswith("{")]
rows = [{"add": dict(path="data/" + hashlib.md5(str(i).encode()).hexdigest() + ".parquet", size=6000, stats=s.strip(), data_change=True)} for i, s in enumerate(lines)]
print(len(rows), "adds")
def t(fn, n=7):
    ts = []
    for _ in range(n):
        a = time.perf_counter(); r = fn(); ts.append((time.perf_counter() - a) * 1000)
    return r, statistics.median(ts), max(ts)
tbl, b50, bmax = t(lambda: pa.Table.from_pylist(rows, schema=SCHEMA))
print(f"from_pylist p50 {b50:.1f} max {bmax:.1f} ms")
for codec in ("zstd", "lz4", "snappy", "none"):
    def enc():
        sink = pa.BufferOutputStream(); pq.write_table(tbl, sink, compression=codec, write_page_checksum=True); return sink.getvalue()
    d, e50, emax = t(enc)
    print(f"{codec:7s} {d.size:>10,} B  write p50 {e50:.1f} max {emax:.1f} ms")
