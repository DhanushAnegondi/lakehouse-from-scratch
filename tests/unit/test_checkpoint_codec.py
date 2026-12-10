import contextlib
import json
from collections.abc import Callable

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lakelog.actions import (
    Action,
    Add,
    Field,
    Metadata,
    Protocol,
    Remove,
    Txn,
    encode_commit,
    metadata_from_json,
    metadata_json,
)
from lakelog.checkpoint import INTERVAL, SCHEMA, decode_checkpoint, encode_checkpoint
from lakelog.errors import CorruptTable
from lakelog.replay import replay
from tests.builders import commit, genesis, log
from tests.checkpoints import Rows, doctor, with_extra_column

DEEP = (Field(5, "x", "bool", True),)
NESTED = Metadata(
    "t",
    (
        Field(1, "id", "int64", False),
        Field(
            2,
            "meta",
            (Field(3, "dt", "string", True), Field(4, "deep", (Field(5, "x", "bool", True),), True)),
            True,
        ),
    ),
    9,
)
RICH = replay(
    log(
        commit(1000, Protocol(1, 1), NESTED, op="create"),
        commit(
            1001,
            Add("data/b", 2, '{"n":1}'),
            Add("data/a", 1),
            Add("data/été", 3, None, False),
            Txn("z", 1),
            Txn("a", 2, ""),
        ),
        commit(1002, Remove("data/b"), Add("data/c", 4), Txn("m", 3, "é")),
    )
)
DATA = encode_checkpoint(RICH, "c1002")


def test_the_format_is_the_designed_schema_and_interval() -> None:
    i64, s = pa.int64(), pa.string()
    expected = pa.schema(
        [
            (
                "header",
                pa.struct(
                    [
                        ("version", i64),
                        ("timestamp_ms", i64),
                        ("commit_id", s),
                        ("adds", i64),
                        ("txns", i64),
                        ("tombstones", i64),
                    ]
                ),
            ),
            ("protocol", pa.struct([("min_reader_version", i64), ("min_writer_version", i64)])),
            ("metadata", s),
            ("txn", pa.struct([("app_id", s), ("version", i64), ("cursor", s)])),
            ("add", pa.struct([("path", s), ("size", i64), ("stats", s), ("data_change", pa.bool_())])),
            ("tombstone", pa.struct([("path", s), ("removed_ms", i64)])),
        ]
    )
    assert SCHEMA.equals(expected)
    assert pq.read_table(pa.BufferReader(DATA)).schema.equals(expected)
    assert INTERVAL == 10


def test_a_checkpoint_decodes_to_the_snapshot_and_commit_id_it_was_encoded_from() -> None:
    assert decode_checkpoint(DATA) == (RICH, "c1002")
    assert encode_checkpoint(RICH, "c1002") == DATA


def test_an_empty_table_round_trips() -> None:
    empty = replay(log(genesis(1000)))
    assert decode_checkpoint(encode_checkpoint(empty, "c0")) == (empty, "c0")


def test_rows_are_header_protocol_metadata_then_txns_adds_and_tombstones_each_sorted() -> None:
    rows = pq.read_table(pa.BufferReader(DATA)).to_pylist()
    kinds = [next(k for k, v in r.items() if v is not None) for r in rows]
    assert kinds == ["header", "protocol", "metadata", "txn", "txn", "txn", "add", "add", "add", "tombstone"]
    assert rows[0]["header"] == {
        "version": 2,
        "timestamp_ms": 1002,
        "commit_id": "c1002",
        "adds": 3,
        "txns": 3,
        "tombstones": 1,
    }
    assert [r["txn"]["app_id"] for r in rows[3:6]] == ["a", "m", "z"]
    assert [r["add"]["path"] for r in rows[6:9]] == ["data/a", "data/c", "data/été"]
    assert rows[9]["tombstone"] == {"path": "data/b", "removed_ms": 1002}
    assert metadata_from_json(rows[2]["metadata"]) == NESTED


def test_metadata_json_is_the_commit_wire_body() -> None:
    [_, wire] = encode_commit(commit(1000, NESTED)).splitlines()
    assert json.loads(metadata_json(NESTED)) == json.loads(wire)["metadata"]
    assert metadata_from_json(metadata_json(NESTED)) == NESTED


def set_in(column: str, field: str, value: object, nth: int = 0) -> Callable[[Rows], None]:
    def edit(rows: Rows) -> None:
        [r for r in rows if r[column] is not None][nth][column][field] = value

    return edit


def drop(column: str, nth: int = 0) -> Callable[[Rows], None]:
    return lambda rows: rows.remove([r for r in rows if r[column] is not None][nth])


def duplicate(column: str) -> Callable[[Rows], None]:
    return lambda rows: rows.append({k: v for k, v in next(r for r in rows if r[column] is not None).items()})


def two_columns_in_one_row(rows: Rows) -> None:
    rows[1]["metadata"] = rows[2]["metadata"]
    del rows[2]


def bad_metadata(rows: Rows) -> None:
    rows[2]["metadata"] = "not json"


GATE: dict[str, Callable[[bytes], bytes]] = {
    "empty": lambda b: b"",
    "truncated": lambda b: b[: len(b) // 2],
    "extra-column": with_extra_column,
    "reader-two": lambda b: doctor(b, set_in("protocol", "min_reader_version", 2)),
    "header-adds-high": lambda b: doctor(b, set_in("header", "adds", 4)),
    "header-tombstones-low": lambda b: doctor(b, set_in("header", "tombstones", 0)),
    "add-row-dropped": lambda b: doctor(b, drop("add")),
    "txn-row-dropped": lambda b: doctor(b, drop("txn")),
    "two-headers": lambda b: doctor(b, duplicate("header")),
    "two-protocols": lambda b: doctor(b, duplicate("protocol")),
    "no-metadata": lambda b: doctor(b, drop("metadata")),
    "two-columns-in-one-row": lambda b: doctor(b, two_columns_in_one_row),
    "duplicate-add-path": lambda b: doctor(b, set_in("add", "path", "data/a", nth=1)),
    "duplicate-txn-app": lambda b: doctor(b, set_in("txn", "app_id", "a", nth=1)),
    "negative-size": lambda b: doctor(b, set_in("add", "size", -1)),
    "path-outside-table": lambda b: doctor(b, set_in("add", "path", "../escape")),
    "metadata-not-json": lambda b: doctor(b, bad_metadata),
    "required-field-null": lambda b: doctor(b, set_in("tombstone", "removed_ms", None)),
    "negative-header-version": lambda b: doctor(b, set_in("header", "version", -1)),
    "path-both-added-and-tombstoned": lambda b: doctor(b, set_in("add", "path", "data/b")),
}


@pytest.mark.parametrize("damage", GATE.values(), ids=GATE.keys())
def test_every_damaged_or_foreign_checkpoint_decodes_only_to_corrupt_table(
    damage: Callable[[bytes], bytes],
) -> None:
    with pytest.raises(CorruptTable):
        decode_checkpoint(damage(DATA))


def small() -> tuple[Action, ...]:
    adds = tuple(Add(f"data/f{i:02d}", i, f'{{"n":{i}}}') for i in range(53))
    return (*adds, *(Txn(f"app{i}", i, None if i % 2 else f"c{i}") for i in range(4)))


SMALL = replay(
    log(genesis(1000), commit(1001, *small()), commit(1002, *(Remove(f"data/f{i:02d}") for i in range(3))))
)


@pytest.mark.timeout(300)
def test_any_single_bit_flip_decodes_equal_or_raises_corrupt_table() -> None:
    data = encode_checkpoint(SMALL, "c1002")
    for i in range(len(data)):
        flipped = bytearray(data)
        flipped[i] ^= 1 << (i % 8)
        try:
            found = decode_checkpoint(bytes(flipped))
        except CorruptTable:
            continue
        assert found == (SMALL, "c1002"), f"byte {i} bit {i % 8} decoded to a different snapshot"


texts = st.text(st.characters(categories=["Cs"]) | st.characters(), max_size=8)
ints = st.integers(0, 2**64)


@settings(max_examples=300, deadline=None)
@given(name=texts, stats=st.none() | texts, size=ints, app=texts, version=ints, cursor=st.none() | texts)
def test_an_action_either_fails_at_its_constructor_or_checkpoints_fine(
    name: str, stats: str | None, size: int, app: str, version: int, cursor: str | None
) -> None:
    actions: list[Action] = []
    for build in (lambda: Add(f"data/{name}", size, stats), lambda: Txn(app, version, cursor)):
        with contextlib.suppress(ValueError):
            actions.append(build())
    snap = replay(log(genesis(1000), commit(1001, *actions)))
    assert decode_checkpoint(encode_checkpoint(snap, "c1001")) == (snap, "c1001")
