import hashlib, json, statistics, sys, time
from pathlib import Path
from types import MappingProxyType
import duckdb
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

sys.path.insert(0, ".")
from tests.conftest import FIXTURE_PATH, FIXTURE_SCHEMA
from lakelog.actions import Add, Field, Metadata, Protocol, Version, schema_from_arrow, schema_to_arrow, walk
from lakelog.checkpoint import decode_checkpoint, encode_checkpoint
from lakelog.replay import Snapshot

PREFIX = 32
SKIP = range(0xD800, 0xE000)


def upper(s):
    if len(s) <= PREFIX:
        return s
    chars = list(s[:PREFIX])
    while chars:
        c = ord(chars.pop()) + 1
        if c in SKIP:
            c = 0xE000
        if c <= 0x10FFFF:
            return "".join(chars) + chr(c)
    return None


def leaves(fields, path=()):
    for f in fields:
        if isinstance(f.type, tuple):
            yield from leaves(f.type, path + (f.name,))
        else:
            yield f, path + (f.name,)


def file_stats(t, fields, cap=32, drop=()):
    flat = t.flatten() if False else None
    lo, hi, nulls = {}, {}, {}
    for f, path in list(leaves(fields))[:cap]:
        if f.id in drop:
            continue
        col = t.column(path[0])
        for name in path[1:]:
            col = pc.struct_field(col, name) if False else pa.chunked_array([c.flatten().field(c.type.get_field_index(name)) if False else _child(c, name) for c in col.chunks], col.type.field(name).type)
        k = str(f.id)
        nulls[k] = col.null_count
        mm = pc.min_max(col).as_py()
        if mm["min"] is not None:
            lo[k] = mm["min"][:PREFIX] if f.type == "string" else mm["min"]
            m = upper(mm["max"]) if f.type == "string" else mm["max"]
            if m is not None:
                hi[k] = m
    return json.dumps({"max": hi, "min": lo, "null_count": nulls, "num_records": t.num_rows}, sort_keys=True, separators=(",", ":"))


def _child(c, name):
    return c.flatten()[c.type.get_field_index(name)]  # StructArray.flatten merges parent validity


def may_match(stats, terms):
    if stats is None:
        return True
    s = json.loads(stats)
    n = s["num_records"]
    for fid, op, v in terms:
        k = str(fid)
        nc = s["null_count"].get(k)
        if op == "is_null":
            if nc == 0:
                return False
            continue
        if nc == n:
            return False
        lo, hi = s["min"].get(k), s["max"].get(k)
        if op in ("<", "<=", "==") and lo is not None and (lo > v if op != "<" else lo >= v):
            return False
        if op in (">", ">=", "==") and hi is not None and (hi < v if op != ">" else hi <= v):
            return False
    return True


rows = pa.Table.from_pylist([json.loads(l) for l in FIXTURE_PATH.read_text().splitlines()], schema=FIXTURE_SCHEMA)
fields = schema_from_arrow(FIXTURE_SCHEMA)
schema = schema_to_arrow(fields)
ids = {".".join(p): f.id for f, p in leaves(fields)}
print("leaves", len(list(leaves(fields))), "ids", ids)

dt = pc.struct_field(rows.column("meta"), "dt")
srt = rows.take(pc.sort_indices(dt)).cast(schema)

out = Path(sys.argv[1]); (out / "data").mkdir(parents=True, exist_ok=True)
files = []
for i in range(100):
    part = srt.slice(3 * i, 3)
    p = out / "data" / f"{i:03d}.parquet"
    pq.write_table(part, p)
    files.append((str(p), file_stats(part, fields)))
sizes = [len(s) for _, s in files]
print(f"stats bytes per Add, 3-row files: p50 {statistics.median(sizes)} max {max(sizes)}")
big = file_stats(srt, fields)
print("stats bytes, one 300-row file:", len(big))
per_col = {}
for name, fid in ids.items():
    s = json.loads(big)
    per_col[name] = sum(len(json.dumps(s[x].get(str(fid)))) + len(str(fid)) + 4 for x in ("min", "max", "null_count"))
print("bytes per column (300-row file):", sorted(per_col.items(), key=lambda kv: -kv[1])[:6])
drop = {ids["_cursor"], ids["title"], ids["meta.id"], ids["user_hash"]}
print("stats bytes without _cursor,title,meta.id,user_hash:", len(file_stats(srt, fields, drop=drop)))

# read file back: field ids preserved?
back = pq.read_table(files[0][0]).schema
print("field_id meta.dt back:", back.field("meta").type.field("dt").metadata)

# pruning on the clustered predicate vs DuckDB oracle
dts = sorted(dt.to_pylist())
for label, terms_named in [
    ("meta.dt >= p97", [("meta.dt", ">=", dts[291])]),
    ("meta.dt < p3", [("meta.dt", "<", dts[9])]),
    ("wiki == enwiki", [("wiki", "==", "enwiki")]),
    ("length.new > 5000", [("length.new", ">", 5000)]),
    ("minor is_null", [("minor", "is_null", None)]),
    ("title == long", [("title", "==", max(rows.column("title").to_pylist(), key=len))]),
]:
    terms = [(ids[c], op, v) for c, op, v in terms_named]
    kept = [p for p, s in files if may_match(s, terms)]
    expr = None
    for c, op, v in terms_named:
        fld = pc.field(*c.split("."))
        e = {"<": fld < v, "<=": fld <= v, ">": fld > v, ">=": fld >= v, "==": fld == v, "is_null": fld.is_null()}[op]
        expr = e if expr is None else expr & e
    got = pa.concat_tables([schema.empty_table()] + [pq.read_table(p) for p in kept]).filter(expr)
    full = srt.filter(expr)
    sql = " AND ".join(
        f"{c} IS NULL" if op == "is_null" else f"{c} {'=' if op == '==' else op} ?" for c, op, v in terms_named
    )
    params = [v for _, op, v in terms_named if op != "is_null"]
    oracle = duckdb.execute(f"SELECT meta.id AS mid FROM read_parquet(?) WHERE {sql}", [[p for p, _ in files], *params]).fetchall()
    ok = sorted(pc.struct_field(got.column("meta"), "id").to_pylist()) == sorted(r[0] for r in oracle) == sorted(pc.struct_field(full.column("meta"), "id").to_pylist())
    print(f"{label:20s} files read {len(kept):3d}/100 skipped {100 - len(kept)}%  rows {got.num_rows:3d} oracle {len(oracle):3d} equal {ok}")

# 10k-file cost: checkpoint with and without stats, may_match cost
gen = [s for _, s in files]
def snap(with_stats):
    adds = {}
    for i in range(10_000):
        p = "data/" + hashlib.md5(str(i).encode()).hexdigest() + ".parquet"
        adds[p] = Add(p, 6000, gen[i % 100] if with_stats == "3row" else (big if with_stats == "300row" else None))
    meta = Metadata("t" * 32, fields, 23)
    return Snapshot(Version(9999), 10**12, meta, Protocol(1, 1), MappingProxyType(adds), MappingProxyType({}), MappingProxyType({}))

def timed(fn, n=7):
    ts = []
    for _ in range(n):
        t0 = time.perf_counter(); r = fn(); ts.append((time.perf_counter() - t0) * 1000)
    return r, statistics.median(ts), max(ts)

for kind in (None, "3row", "300row"):
    s = snap(kind)
    data, e50, emax = timed(lambda: encode_checkpoint(s, "c" * 32))
    _, d50, dmax = timed(lambda: decode_checkpoint(data))
    print(f"10k adds stats={kind}: checkpoint {len(data):,} B; encode p50 {e50:.1f} max {emax:.1f} ms; decode p50 {d50:.1f} max {dmax:.1f} ms")
    if kind:
        terms = [(ids["meta.dt"], ">=", dts[291])]
        _, m50, mmax = timed(lambda: sum(may_match(a.stats, terms) for a in s.files.values()))
        print(f"   may_match over 10k files: p50 {m50:.1f} max {mmax:.1f} ms")

_, f50, fmax = timed(lambda: file_stats(srt, fields), 20)
print(f"file_stats on 300 rows: p50 {f50:.2f} max {fmax:.2f} ms")
