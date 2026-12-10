import json, sys
import pyarrow as pa
from lakelog.actions import Add, Remove, Txn
from lakelog.commit import Transaction
from lakelog.store import MemoryStore
from lakelog.table import Table
from lakelog.actions import schema_to_arrow

FIX = sys.argv[1]
i64, s = pa.int64(), pa.string()
SCHEMA = pa.schema([
    pa.field("meta", pa.struct([pa.field("id", s, nullable=False), pa.field("dt", s, nullable=False), ("offset", i64), ("partition", i64)]), nullable=False),
    ("id", i64), ("namespace", i64), ("timestamp", i64), ("type", s), ("title", s), ("wiki", s), ("server_name", s),
    ("bot", pa.bool_()), ("minor", pa.bool_()), ("length", pa.struct([("old", i64), ("new", i64)])),
    ("revision", pa.struct([("old", i64), ("new", i64)])), ("user_hash", s), ("_cursor", s)])
rows = [json.loads(l) for l in open(FIX)]

class Counting(MemoryStore):
    gets: list
    def get(self, key):
        self.gets.append(key); return super().get(key)

store = Counting(); store.gets = []
t = Table.create(store, "t", SCHEMA)
def batch(tab, b):
    part = rows[b * 50:(b + 1) * 50]
    return tab.append(pa.Table.from_pylist(part, schema=SCHEMA), Txn("app", b + 1, json.dumps({"id": str(b * 50 + 49)})))

def compact(tab, read=None):
    read = read or tab.snapshot()
    schema = schema_to_arrow(read.metadata.schema)
    picks = sorted(read.files)
    new = tab._write(pa.concat_tables([tab._read(p, schema) for p in picks]), schema)
    acts = tuple(Remove(p, data_change=False) for p in picks) + (Add(new.path, new.size, new.stats, data_change=False),)
    return tab._commit(Transaction(read, acts, "compact", frozenset(picks)))

for b in range(4): batch(t, b)
# order 1: ingest lands between compaction's read and its claim
rival = Table.open(store, "t")
read = t.snapshot()
batch(rival, 4)
v = compact(t, read)
print("compaction claimed after a rival ingest append: version", v, "live files", len(t.snapshot().files))
# order 2: compaction lands between ingest's snapshot and its claim
ing = Table.open(store, "t"); ing.snapshot()
compact(t)
print("ingest after a rival compaction: version", batch(ing, 5), "live files", len(ing.snapshot().files))
print("rows", t.scan().num_rows, "distinct ids", len(set([m["id"] for m in t.scan().column("meta").to_pylist()])), "txn", t.snapshot().txns["app"].version)
print("time travel v4 rows", t.scan(version=4).num_rows, "| v6 (after 1st compaction)", t.scan(version=6).num_rows)
# dedupe probe on the nested path, GET count after compaction
redeliver = rows[295:300]
store.gets.clear()
hits = t.scan(filter=[("meta.dt", ">=", min(r["meta"]["dt"] for r in redeliver)), ("meta.id", "in", [r["meta"]["id"] for r in redeliver])])
data = [k for k in store.gets if "/data/" in k]
print("probe hits", hits.num_rows, "of 5; data GETs", len(data), "bytes", sum(len(MemoryStore.get(store, k)) for k in data), "of table bytes", sum(a.size for a in t.snapshot().files.values()))
