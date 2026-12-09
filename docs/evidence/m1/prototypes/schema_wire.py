import base64, json, sys, timeit, io
import pyarrow as pa, pyarrow.json as pj, pyarrow.parquet as pq

t = pj.read_json(sys.argv[1])
def with_ids(s):
    n = [0]
    def f(fld):
        n[0] += 1; fid = n[0]
        typ = fld.type
        if pa.types.is_struct(typ):
            typ = pa.struct([f(c) for c in typ])
        return fld.with_type(typ).with_metadata({b"PARQUET:field_id": str(fid).encode()})
    return pa.schema([f(x) for x in s])
s = with_ids(t.schema)

# A: base64 Arrow IPC
a = base64.b64encode(s.serialize().to_pybytes()).decode()
a2 = base64.b64encode(pa.ipc.read_schema(pa.py_buffer(base64.b64decode(a))).serialize().to_pybytes()).decode()

# B: JSON field list
PRIM = {"bool": pa.bool_(), "int64": pa.int64(), "double": pa.float64(), "string": pa.string(),
        "null": pa.null(), "timestamp[ms, tz=UTC]": pa.timestamp("ms", "UTC")}
def enc(fld):
    d = {"id": int(fld.metadata[b"PARQUET:field_id"]), "name": fld.name, "nullable": fld.nullable}
    if pa.types.is_struct(fld.type): d["type"] = "struct"; d["fields"] = [enc(c) for c in fld.type]
    elif pa.types.is_list(fld.type): d["type"] = "list"; d["element"] = enc(fld.type.value_field)
    else: d["type"] = str(fld.type)
    return d
def dec(d):
    if d["type"] == "struct": typ = pa.struct([dec(c) for c in d["fields"]])
    elif d["type"] == "list": typ = pa.list_(dec(d["element"]))
    else: typ = PRIM[d["type"]]
    return pa.field(d["name"], typ, d["nullable"], {b"PARQUET:field_id": str(d["id"]).encode()})
b = json.dumps([enc(f) for f in s], sort_keys=True, separators=(",", ":"))
sb = pa.schema([dec(x) for x in json.loads(b)])

print("pyarrow", pa.__version__, "| fields top/total:", len(s), sum(1 for _ in b.split('"id"')) - 1)
print("A ipc-b64: bytes=%d byte_stable=%s roundtrip=%s" % (len(a), a == a2,
      pa.ipc.read_schema(pa.py_buffer(base64.b64decode(a))).equals(s, check_metadata=True)))
print("B json:    bytes=%d roundtrip=%s" % (len(b), sb.equals(s, check_metadata=True)))
na = timeit.timeit(lambda: pa.ipc.read_schema(pa.py_buffer(base64.b64decode(a))), number=2000) / 2000 * 1e6
nb = timeit.timeit(lambda: pa.schema([dec(x) for x in json.loads(b)]), number=2000) / 2000 * 1e6
print("decode us/op: A=%.1f B=%.1f" % (na, nb))
print("A head:", a[:72])
print("B meta:", json.dumps(enc(s.field("meta")), sort_keys=True, separators=(",", ":"))[:150])
# nested field ids reach Parquet?
buf = io.BytesIO(); pq.write_table(t.cast(s), buf)
ps = pq.ParquetFile(io.BytesIO(buf.getvalue())).schema
print("parquet nested ids:", [(ps.column(i).path, ) for i in range(3)], pq.read_schema(io.BytesIO(buf.getvalue())).field("meta").type.field("id").metadata)
