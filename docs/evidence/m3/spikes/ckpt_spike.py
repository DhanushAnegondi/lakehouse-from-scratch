"""M3 spike: checkpoint encode/decode cost at 10k live files; LIST and replay cost on LocalStore at 10k commits."""

import json
import sys
import tempfile
import time
import uuid
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq

from lakelog.actions import Add, Commit, CommitInfo, Metadata, Protocol, Remove, Txn, Version, encode_commit
from lakelog.log import commit_key, list_versions, load_snapshot, read_commit
from lakelog.replay import Snapshot, replay
from lakelog.store import LocalStore
from tests.builders import FIXTURE_FIELDS

N = 10_000
ROOT = "t"

HEADER = pa.struct([("version", pa.int64()), ("timestamp_ms", pa.int64()), ("commit_id", pa.string())])
SCHEMA = pa.schema(
    [
        ("header", HEADER),
        ("protocol", pa.struct([("min_reader_version", pa.int64()), ("min_writer_version", pa.int64())])),
        ("metadata", pa.string()),
        ("txn", pa.struct([("app_id", pa.string()), ("version", pa.int64()), ("cursor", pa.string())])),
        (
            "add",
            pa.struct(
                [("path", pa.string()), ("size", pa.int64()), ("stats", pa.string()), ("data_change", pa.bool_())]
            ),
        ),
        ("tombstone", pa.struct([("path", pa.string()), ("removed_ms", pa.int64())])),
    ]
)


def timed(label: str, fn, reps: int = 5):
    best = float("inf")
    for _ in range(reps):
        t = time.perf_counter()
        out = fn()
        best = min(best, time.perf_counter() - t)
    print(f"{label}: {best * 1000:.1f} ms (best of {reps})")
    return out


def build_log() -> list[tuple[Version, Commit]]:
    md = Metadata("t", FIXTURE_FIELDS, 23)
    commits = [(Version(0), Commit(CommitInfo(1000, "create", "c0"), (Protocol(1, 1), md)))]
    stats = json.dumps({"numRecords": 30, "minValues": {"id": 1, "wiki": "aawiki"}, "maxValues": {"id": 9, "wiki": "zzwiki"}})
    for v in range(1, N + 1):
        acts: list = [Add(f"data/{uuid.uuid4().hex}.parquet", 6000, stats)]
        if v % 100 == 0:
            acts.append(Remove(commits[v - 50][1].actions[0].path))
        if v % 7 == 0:
            acts.append(Txn("ingest", v, f"cursor-{v}"))
        commits.append((Version(v), Commit(CommitInfo(1000 + v, "append", f"c{v}"), tuple(acts))))
    return commits


def encode(s: Snapshot, commit_id: str) -> bytes:
    from lakelog.actions import _action_json

    rows: list[dict] = [{"header": {"version": s.version, "timestamp_ms": s.timestamp_ms, "commit_id": commit_id}}]
    rows.append({"protocol": {"min_reader_version": s.protocol.min_reader_version, "min_writer_version": s.protocol.min_writer_version}})
    rows.append({"metadata": json.dumps(_action_json(s.metadata), sort_keys=True, separators=(",", ":"))})
    rows += [{"txn": {"app_id": t.app_id, "version": t.version, "cursor": t.cursor}} for _, t in sorted(s.txns.items())]
    rows += [{"add": {"path": a.path, "size": a.size, "stats": a.stats, "data_change": a.data_change}} for _, a in sorted(s.files.items())]
    rows += [{"tombstone": {"path": p, "removed_ms": ms}} for p, ms in sorted(s.tombstones.items())]
    table = pa.Table.from_pylist(rows, schema=SCHEMA)
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression="zstd", write_page_checksum=True)
    return sink.getvalue().to_pybytes()


def decode(data: bytes) -> Snapshot:
    from lakelog.actions import _action

    t = pq.read_table(pa.BufferReader(data), page_checksum_verification=True)
    assert t.schema.equals(SCHEMA)
    cols = {name: t.column(name).to_pylist() for name in SCHEMA.names}
    [h] = [r for r in cols["header"] if r]
    [p] = [r for r in cols["protocol"] if r]
    [m] = [r for r in cols["metadata"] if r]
    files = {r["path"]: Add(**r) for r in cols["add"] if r}
    txns = {r["app_id"]: Txn(**r) for r in cols["txn"] if r}
    tombs = {r["path"]: r["removed_ms"] for r in cols["tombstone"] if r}
    return Snapshot(
        Version(h["version"]), h["timestamp_ms"], _action("metadata", json.loads(m)), Protocol(**p),
        MappingProxyType(files), MappingProxyType(txns), MappingProxyType(tombs),
    )


def main() -> None:
    print("pyarrow", pa.__version__, "python", sys.version.split()[0])
    commits = build_log()
    snap = timed("replay 0..10k in memory (decoded commits)", lambda: replay(commits), 3)
    print("live files", len(snap.files), "tombstones", len(snap.tombstones), "txns", len(snap.txns))
    data = timed("encode checkpoint (typed, zstd, page crc)", lambda: encode(snap, "c10000"))
    print("checkpoint bytes", len(data))
    print("byte-deterministic", encode(snap, "c10000") == encode(snap, "c10000"))
    back = timed("decode checkpoint -> Snapshot", lambda: decode(data))
    print("round trip equal", back == snap)
    print("mappingproxy eq", MappingProxyType({1: 2}) == MappingProxyType({1: 2}))
    # torn parquet
    for cut in (len(data) - 1, len(data) // 2, 10):
        try:
            decode(data[:cut])
            print("torn", cut, "DECODED?!")
        except Exception as e:
            print("torn", cut, "->", type(e).__name__)
    flipped = bytearray(data)
    flipped[len(data) // 3] ^= 0xFF
    try:
        print("bitflip decoded; equal:", decode(bytes(flipped)) == snap)
    except Exception as e:
        print("bitflip ->", type(e).__name__)

    with tempfile.TemporaryDirectory() as d:
        store = LocalStore(Path(d))
        t = time.perf_counter()
        for v, c in commits:
            p = Path(d) / commit_key(ROOT, v)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(encode_commit(c))
        print(f"write 10k commit files directly (no fsync): {(time.perf_counter() - t) * 1000:.0f} ms")
        t = time.perf_counter()
        store.put_if_absent(f"{ROOT}/_log/probe.json", b"x")
        for i in range(20):
            store.put_if_absent(f"{ROOT}/_log/probe{i}.json", b"x")
        print(f"LocalStore.put_if_absent with fsync: {(time.perf_counter() - t) / 21 * 1000:.2f} ms each")
        timed("LocalStore LIST of _log/ (10k+)", lambda: list_versions(store, ROOT), 3)
        timed("LocalStore GET+decode 1 commit", lambda: read_commit(store, ROOT, Version(5000)), 20)
        timed("load_snapshot full replay 10k (M2 path)", lambda: load_snapshot(store, ROOT), 1)
        store.put(f"{ROOT}/_log/{N - 9:020d}.checkpoint.parquet", encode(replay(commits[: N - 8]), "x"))

        def ckpt_path() -> Snapshot:
            base = decode(store.get(f"{ROOT}/_log/{N - 9:020d}.checkpoint.parquet"))
            read_commit(store, ROOT, base.version)
            from lakelog.log import catch_up

            return catch_up(store, ROOT, base)[0]

        s2 = timed("checkpoint at 9991 + 9 tail GETs + 404 (LocalStore)", ckpt_path)
        print("equal to full replay", s2 == snap)


main()
