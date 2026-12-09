import json
from typing import Any

import pytest

from lakelog.actions import (
    Action,
    Add,
    Commit,
    CommitInfo,
    Field,
    Metadata,
    Protocol,
    Remove,
    Txn,
    Unknown,
    decode_commit,
    encode_commit,
)
from lakelog.errors import CorruptTable, UnsupportedProtocol
from tests.builders import SMALL_SCHEMA, commit, f

INFO = b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":7}}\n'
SMALL_METADATA = (
    b'{"metadata":{"next_field_id":2,"schema":{"fields":[{"id":1,"name":"a","nullable":true,'
    b'"type":"string"}]},"table_id":"t"}}\n'
)
FIXTURE_CURSOR = (
    '[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":-1},'
    '{"topic":"codfw.mediawiki.recentchange","partition":0,"timestamp":1796843331012}]'
)


def test_field_rejects_a_type_outside_the_closed_set() -> None:
    float64: Any = "float64"
    with pytest.raises(ValueError):
        Field(id=1, name="x", type=float64, nullable=True)


@pytest.mark.parametrize(
    ("schema", "next_field_id"),
    [
        ((f(1, "a", "string"), f(1, "b", "string")), 2),
        ((f(1, "a", "string"),), 1),
        ((f(1, "s", (f(2, "x", "int64"),)),), 2),
        ((f(1, "a", "string"), f(2, "a", "int64")), 3),
        ((f(1, "s", (f(2, "x", "int64"), f(3, "x", "bool"))),), 4),
    ],
    ids=["duplicate-id", "id-equals-next", "nested-id-above-next", "duplicate-name", "duplicate-nested-name"],
)
def test_metadata_rejects_an_invalid_schema(schema: tuple[Field, ...], next_field_id: int) -> None:
    with pytest.raises(ValueError):
        Metadata(table_id="t", schema=schema, next_field_id=next_field_id)


def test_metadata_allows_one_name_in_different_structs() -> None:
    schema = (f(1, "a", (f(2, "x", "int64"),)), f(3, "b", (f(4, "x", "int64"),)), f(5, "x", "bool"))
    assert Metadata(table_id="t", schema=schema, next_field_id=6).schema == schema


@pytest.mark.parametrize(
    "actions",
    [
        (Add("data/a", 1), Remove("data/a")),
        (Add("data/a", 1), Add("data/a", 2)),
        (Remove("data/a"), Remove("data/a")),
        (Metadata("t", SMALL_SCHEMA, 2), Metadata("t", SMALL_SCHEMA, 2)),
        (Protocol(1, 1), Protocol(1, 1)),
        (Txn("a", 1), Txn("a", 2)),
    ],
    ids=["add-remove", "add-add", "remove-remove", "two-metadata", "two-protocol", "two-txn-one-app"],
)
def test_commit_rejects_conflicting_actions(actions: tuple[Action, ...]) -> None:
    with pytest.raises(ValueError):
        commit(1, *actions)


def test_commit_allows_txns_for_different_apps() -> None:
    assert len(commit(1, Txn("a", 1), Txn("b", 1)).actions) == 2


def test_encode_writes_commit_info_first_then_actions_in_staged_order_with_sorted_compact_keys() -> None:
    c = Commit(
        CommitInfo(1796843331012, "append", "9b1f"),
        (Add("data/4c2e.parquet", 5982), Remove("data/0a7d.parquet"), Txn("ingest", 42)),
    )
    assert encode_commit(c) == (
        b'{"commit_info":{"commit_id":"9b1f","operation":"append","timestamp_ms":1796843331012}}\n'
        b'{"add":{"path":"data/4c2e.parquet","size":5982}}\n'
        b'{"remove":{"path":"data/0a7d.parquet"}}\n'
        b'{"txn":{"app_id":"ingest","version":42}}\n'
    )


def test_encode_writes_protocol_and_nested_schema_with_ids() -> None:
    schema = (Field(1, "s", (Field(2, "x", "bool", False),), True),)
    c = Commit(CommitInfo(5, "create", "z"), (Protocol(1, 1), Metadata("t", schema, 3)))
    assert encode_commit(c) == (
        b'{"commit_info":{"commit_id":"z","operation":"create","timestamp_ms":5}}\n'
        b'{"protocol":{"min_reader_version":1,"min_writer_version":1}}\n'
        b'{"metadata":{"next_field_id":3,"schema":{"fields":[{"id":1,"name":"s","nullable":true,'
        b'"type":{"struct":[{"id":2,"name":"x","nullable":false,"type":"bool"}]}}]},"table_id":"t"}}\n'
    )


def test_golden_file_decodes_ignoring_unknown_fields_and_keeping_unknown_tags() -> None:
    golden = (
        b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":7}}\n'
        b'{"add":{"data_change":true,"path":"data/a.parquet","size":3,"stats":"{}"}}\n'
        b'{"txn":{"app_id":"a","version":4}}\n'
        b'{"domain_metadata":{"domain":"x"}}\n'
    )
    assert decode_commit(golden) == Commit(
        CommitInfo(7, "append", "k"),
        (Add("data/a.parquet", 3, "{}"), Txn("a", 4), Unknown("domain_metadata")),
    )


def test_txn_cursor_round_trips_and_none_is_absent_on_the_wire() -> None:
    c = commit(9, Txn("ingest", 1, FIXTURE_CURSOR), Txn("other", 2))
    wire = encode_commit(c)
    assert decode_commit(wire) == c
    lines = wire.splitlines()
    assert json.loads(lines[1]) == {"txn": {"app_id": "ingest", "cursor": FIXTURE_CURSOR, "version": 1}}
    assert lines[2] == b'{"txn":{"app_id":"other","version":2}}'


def test_equal_commits_encode_to_equal_bytes() -> None:
    def build() -> Commit:
        return commit(3, Add("data/a", 1), Txn("a", 1, "c"), Metadata("t", SMALL_SCHEMA, 2))

    assert encode_commit(build()) == encode_commit(build())
    assert encode_commit(decode_commit(encode_commit(build()))) == encode_commit(build())


@pytest.mark.parametrize(
    "data",
    [
        b"",
        INFO + b'{"add":\n',
        b"not json\n",
        b'{"add":{"path":"data/a","size":1}}\n',
        b'{"add":{"path":"data/a","size":1}}\n' + INFO,
        INFO + b'{"metadata":{"next_field_id":2,"schema":{"fields":[{"id":1,"name":"x","nullable":true,'
        b'"type":"float64"}]},"table_id":"t"}}\n',
        INFO + b'{"add":{"path":"data/a","size":1}}\n{"remove":{"path":"data/a"}}\n',
        INFO + b'{"add":{"path":"data/a","size":1}}\n{"add":{"path":"data/a","size":2}}\n',
        INFO + b'{"protocol":{"min_reader_version":1,"min_writer_version":1}}\n' * 2,
        INFO + SMALL_METADATA * 2,
        INFO + b'{"metadata":{"next_field_id":1,"schema":{"fields":[{"id":1,"name":"x","nullable":true,'
        b'"type":"string"}]},"table_id":"t"}}\n',
        INFO + b'{"add":{"path":"data/a","size":1},"add":{"path":"data/b","size":1}}\n',
        INFO + b'{"add":{"path":"data/a","path":"data/b","size":1}}\n',
        b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":7},'
        b'"commit_info":{"commit_id":"j","operation":"append","timestamp_ms":8}}\n',
    ],
    ids=[
        "empty",
        "bad-json-line",
        "bad-json-first-line",
        "missing-commit-info",
        "commit-info-not-first",
        "unknown-type-string",
        "add-and-remove-one-path",
        "add-twice-one-path",
        "two-protocols",
        "two-metadata",
        "id-not-below-next-field-id",
        "duplicate-tag-in-one-line",
        "duplicate-key-in-an-action",
        "duplicate-commit-info-in-one-line",
    ],
)
def test_decode_raises_corrupt_table(data: bytes) -> None:
    with pytest.raises(CorruptTable):
        decode_commit(data)


def metadata_line(field: str, table_id: str = '"t"', next_field_id: str = "2") -> bytes:
    return (
        f'{{"metadata":{{"next_field_id":{next_field_id},"schema":{{"fields":[{field}]}},'
        f'"table_id":{table_id}}}}}\n'
    ).encode()


STRING_FIELD = '{"id":1,"name":"a","nullable":true,"type":"string"}'


@pytest.mark.parametrize(
    "data",
    [
        b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":"1000"}}\n',
        b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":true}}\n',
        b'{"commit_info":{"commit_id":"k","operation":"append","timestamp_ms":7.0}}\n',
        b'{"commit_info":{"commit_id":null,"operation":"append","timestamp_ms":7}}\n',
        b'{"commit_info":{"commit_id":"k","operation":1,"timestamp_ms":7}}\n',
        INFO + b'{"add":{"path":null,"size":"big"}}\n',
        INFO + b'{"add":{"path":"data/a","size":"1"}}\n',
        INFO + b'{"add":{"path":"data/a","size":false}}\n',
        INFO + b'{"add":{"path":"data/a","size":1,"stats":{}}}\n',
        INFO + b'{"remove":{"path":7}}\n',
        INFO + b'{"protocol":{"min_reader_version":"1","min_writer_version":1}}\n',
        INFO + b'{"protocol":{"min_reader_version":true,"min_writer_version":1}}\n',
        INFO + b'{"txn":{"app_id":"a","version":"1"}}\n',
        INFO + b'{"txn":{"app_id":"a","version":1,"cursor":5}}\n',
        INFO + metadata_line('{"id":1,"name":"a","nullable":"false","type":"string"}'),
        INFO + metadata_line('{"id":true,"name":"a","nullable":true,"type":"string"}'),
        INFO + metadata_line('{"id":1,"name":5,"nullable":true,"type":"string"}'),
        INFO + metadata_line('{"id":1,"name":"s","nullable":true,"type":{"struct":[]}}'),
        INFO + metadata_line('{"id":1,"name":"s","nullable":true,"type":{"struct":{"x":1}}}'),
        INFO + metadata_line(STRING_FIELD, table_id="7"),
        INFO + metadata_line(STRING_FIELD, next_field_id='"2"'),
        INFO + b'{"metadata":{"next_field_id":2,"schema":{"fields":{}},"table_id":"t"}}\n',
    ],
    ids=[
        "timestamp-as-string",
        "timestamp-as-bool",
        "timestamp-as-float",
        "commit-id-null",
        "operation-as-int",
        "add-path-null-size-string",
        "add-size-as-string",
        "add-size-as-bool",
        "add-stats-as-object",
        "remove-path-as-int",
        "reader-version-as-string",
        "reader-version-as-bool",
        "txn-version-as-string",
        "txn-cursor-as-int",
        "nullable-as-string",
        "field-id-as-bool",
        "field-name-as-int",
        "empty-struct",
        "struct-as-object",
        "table-id-as-int",
        "next-field-id-as-string",
        "fields-as-object",
    ],
)
def test_decode_of_a_wrongly_typed_value_raises_corrupt_table(data: bytes) -> None:
    with pytest.raises(CorruptTable):
        decode_commit(data)


@pytest.mark.parametrize(
    "action",
    [
        lambda: Add("_log/00000000000000000000.json", 1),
        lambda: Add("x.parquet", 1),
        lambda: Remove("other/x.parquet"),
        lambda: Add("data/a\x00b", 1),
        lambda: Add("data/a", -1),
        lambda: Txn("ingest", -1),
        lambda: Protocol(0, 1),
        lambda: f(0, "x", "int64"),
    ],
    ids=[
        "add-log-file",
        "add-outside-data",
        "remove-outside-data",
        "nul",
        "neg-size",
        "neg-txn",
        "protocol-0",
        "id-0",
    ],
)
def test_an_action_value_out_of_range_raises_value_error(action: Any) -> None:
    with pytest.raises(ValueError):
        action()


def test_decode_accepts_null_for_optional_stats_and_cursor() -> None:
    data = (
        INFO
        + b'{"add":{"path":"data/a","size":1,"stats":null}}\n'
        + b'{"txn":{"app_id":"a","version":1,"cursor":null}}\n'
    )
    assert decode_commit(data) == Commit(CommitInfo(7, "append", "k"), (Add("data/a", 1), Txn("a", 1)))


def test_decode_checks_the_reader_version_before_decoding_any_other_action() -> None:
    newer = (
        INFO + b'{"metadata":{"next_field_id":2,"schema":{"fields":[{"id":1,"name":"d","nullable":true,'
        b'"type":"date32"}]},"table_id":"t"}}\n'
        b'{"domain_metadata":{"domain":"x"}}\n'
        b'{"protocol":{"min_reader_version":2,"min_writer_version":2}}\n'
    )
    with pytest.raises(UnsupportedProtocol):
        decode_commit(newer)


def test_decode_accepts_a_newer_writer_version() -> None:
    data = INFO + b'{"protocol":{"min_reader_version":1,"min_writer_version":2}}\n'
    assert decode_commit(data) == Commit(CommitInfo(7, "append", "k"), (Protocol(1, 2),))


def nested_struct_field(depth: int) -> str:
    field = '{"id":1,"name":"a","nullable":true,"type":"string"}'
    for field_id in range(2, depth + 2):
        field = f'{{"id":{field_id},"name":"s","nullable":true,"type":{{"struct":[{field}]}}}}'
    return field


@pytest.mark.parametrize(
    "data",
    [
        b"[" * 100_000,
        b'{"x":' + b"[" * 100_000 + b"]" * 100_000 + b"}\n",
        INFO + metadata_line(nested_struct_field(5000), next_field_id="5002"),
    ],
    ids=["unclosed-arrays", "deep-arrays", "deep-struct-schema"],
)
def test_decode_of_a_pathologically_nested_commit_raises_corrupt_table(data: bytes) -> None:
    with pytest.raises(CorruptTable):
        decode_commit(data)


@pytest.mark.parametrize("path", ["../x", "", "/abs", "data/../../x", "data//a", "./a"])
@pytest.mark.parametrize(
    "action", ['{{"add":{{"path":"{}","size":1}}}}', '{{"remove":{{"path":"{}"}}}}'], ids=["add", "remove"]
)
def test_decode_of_an_action_path_outside_the_table_raises_corrupt_table(action: str, path: str) -> None:
    with pytest.raises(CorruptTable):
        decode_commit(INFO + action.format(path).encode() + b"\n")


@pytest.mark.parametrize("next_field_id", [0, -5])
def test_metadata_needs_a_positive_next_field_id_even_with_no_fields(next_field_id: int) -> None:
    with pytest.raises(ValueError):
        Metadata(table_id="t", schema=(), next_field_id=next_field_id)
