from types import MappingProxyType
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from lakelog.actions import Add, Protocol, Remove, Txn, Version, metadata_from_json, metadata_json
from lakelog.errors import CorruptTable
from lakelog.replay import Snapshot

INTERVAL = 10
_i64, _str = pa.int64(), pa.string()
SCHEMA = pa.schema(
    [
        (
            "header",
            pa.struct(
                [
                    ("version", _i64),
                    ("timestamp_ms", _i64),
                    ("commit_id", _str),
                    ("adds", _i64),
                    ("txns", _i64),
                    ("tombstones", _i64),
                ]
            ),
        ),
        ("protocol", pa.struct([("min_reader_version", _i64), ("min_writer_version", _i64)])),
        ("metadata", _str),
        ("txn", pa.struct([("app_id", _str), ("version", _i64), ("cursor", _str)])),
        ("add", pa.struct([("path", _str), ("size", _i64), ("stats", _str), ("data_change", pa.bool_())])),
        ("tombstone", pa.struct([("path", _str), ("removed_ms", _i64)])),
    ]
)
COUNTS = {"add": "adds", "txn": "txns", "tombstone": "tombstones"}
NULLABLE = {"stats", "cursor"}


def encode_checkpoint(snap: Snapshot, commit_id: str) -> bytes:
    header = dict(
        version=snap.version,
        timestamp_ms=snap.timestamp_ms,
        commit_id=commit_id,
        adds=len(snap.files),
        txns=len(snap.txns),
        tombstones=len(snap.tombstones),
    )
    p = snap.protocol
    rows: list[dict[str, Any]] = [
        {"header": header},
        {"protocol": dict(min_reader_version=p.min_reader_version, min_writer_version=p.min_writer_version)},
        {"metadata": metadata_json(snap.metadata)},
        *(
            {"txn": dict(app_id=t.app_id, version=t.version, cursor=t.cursor)}
            for _, t in sorted(snap.txns.items())
        ),
        *(
            {"add": dict(path=a.path, size=a.size, stats=a.stats, data_change=a.data_change)}
            for _, a in sorted(snap.files.items())
        ),
        *({"tombstone": dict(path=k, removed_ms=ms)} for k, ms in sorted(snap.tombstones.items())),
    ]
    sink = pa.BufferOutputStream()
    pq.write_table(
        pa.Table.from_pylist(rows, schema=SCHEMA), sink, compression="zstd", write_page_checksum=True
    )
    return bytes(sink.getvalue().to_pybytes())


def decode_checkpoint(data: bytes) -> tuple[Snapshot, str]:
    try:
        table = pq.read_table(pa.BufferReader(data), page_checksum_verification=True)
    except (pa.ArrowException, OSError) as e:
        raise CorruptTable(f"unreadable checkpoint: {e!r}") from e
    if not table.schema.equals(SCHEMA):
        raise CorruptTable(f"checkpoint schema is not lakelog's:\n{table.schema}")
    try:
        snap, commit_id = _snapshot(table.to_pylist())
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError) as e:
        raise CorruptTable(f"malformed checkpoint: {e!r}") from e
    if snap.protocol.min_reader_version > 1:
        raise CorruptTable(f"checkpoint claims reader version {snap.protocol.min_reader_version}")
    return snap, commit_id


def _snapshot(rows: list[dict[str, Any]]) -> tuple[Snapshot, str]:
    found: dict[str, list[Any]] = {name: [] for name in SCHEMA.names}
    for row in rows:
        [(column, value)] = [(k, v) for k, v in row.items() if v is not None]
        found[column].append(value)
    [header], [protocol], [metadata] = map(_non_null, found["header"]), found["protocol"], found["metadata"]
    kept: dict[str, dict[str, Any]] = {
        "add": {a.path: a for a in (Add(**_non_null(r)) for r in found["add"])},
        "txn": {t.app_id: t for t in (Txn(**_non_null(r)) for r in found["txn"])},
        "tombstone": {Remove(r["path"]).path: r["removed_ms"] for r in map(_non_null, found["tombstone"])},
    }
    for column, count in COUNTS.items():
        if not len(kept[column]) == len(found[column]) == header[count]:
            raise ValueError(
                f"{len(found[column])} {column} rows, {len(kept[column])} unique, {header[count]} in header"
            )
    if header["version"] < 0 or kept["add"].keys() & kept["tombstone"].keys():
        raise ValueError(f"version {header['version']} is negative or a path is both added and tombstoned")
    snap = Snapshot(
        Version(header["version"]),
        header["timestamp_ms"],
        metadata_from_json(metadata),
        Protocol(**_non_null(protocol)),
        MappingProxyType(kept["add"]),
        MappingProxyType(kept["txn"]),
        MappingProxyType(kept["tombstone"]),
    )
    return snap, header["commit_id"]


def _non_null(row: dict[str, Any]) -> dict[str, Any]:  # Arrow columns are typed; only a null can slip through
    if any(v is None for k, v in row.items() if k not in NULLABLE):
        raise ValueError(f"a required field is null in {row}")
    return row
