import json
from collections.abc import Iterable

import pyarrow as pa
import pytest

from lakelog.actions import Metadata, decode_commit, encode_commit, schema_from_arrow, schema_to_arrow
from tests.builders import FIXTURE_FIELDS, commit, f

FIELD_ID = b"PARQUET:field_id"


def test_schema_from_arrow_numbers_every_field_depth_first_parent_before_children(rows: pa.Table) -> None:
    assert schema_from_arrow(rows.schema) == FIXTURE_FIELDS


def test_schema_to_arrow_sets_a_field_id_on_every_nested_field(rows: pa.Table) -> None:
    schema = schema_to_arrow(FIXTURE_FIELDS)
    assert schema == rows.schema
    meta = schema.field("meta")
    assert meta.metadata[FIELD_ID] == b"1"
    assert meta.type.field("offset").metadata[FIELD_ID] == b"4"
    assert schema.field("length").type.field("new").metadata[FIELD_ID] == b"15"
    assert schema.field("_cursor").metadata[FIELD_ID] == b"22"


def arrow_ids(fields: Iterable[pa.Field]) -> list[tuple[str, bytes]]:
    found: list[tuple[str, bytes]] = []
    for field in fields:
        found.append((field.name, field.metadata[FIELD_ID]))
        if pa.types.is_struct(field.type):
            found += arrow_ids(field.type.fields)
    return found


def test_schema_to_arrow_writes_each_fields_own_id_not_a_renumbering() -> None:
    fields = (f(40, "s", (f(7, "x", "int64"), f(3, "y", "bool"))), f(12, "z", "string"))
    assert arrow_ids(schema_to_arrow(fields)) == [("s", b"40"), ("x", b"7"), ("y", b"3"), ("z", b"12")]


def test_schema_from_arrow_rejects_a_type_outside_the_closed_set() -> None:
    with pytest.raises(ValueError):
        schema_from_arrow(pa.schema([("x", pa.int64()), ("y", pa.float64())]))


def test_fixture_schema_wire_round_trip_keeps_nested_ids() -> None:
    c = commit(1, Metadata("t", FIXTURE_FIELDS, 23))
    wire = encode_commit(c)
    assert decode_commit(wire) == c
    fields = json.loads(wire.splitlines()[1])["metadata"]["schema"]["fields"]
    assert fields[0] == {
        "id": 1,
        "name": "meta",
        "nullable": True,
        "type": {
            "struct": [
                {"id": 2, "name": "id", "nullable": True, "type": "string"},
                {"id": 3, "name": "dt", "nullable": True, "type": "string"},
                {"id": 4, "name": "offset", "nullable": True, "type": "int64"},
                {"id": 5, "name": "partition", "nullable": True, "type": "int64"},
            ]
        },
    }


def test_schema_from_arrow_numbers_from_first_depth_first_for_an_added_column() -> None:
    geo = pa.schema(
        [("geo", pa.struct([("country", pa.string()), ("city", pa.string())])), ("n", pa.int64())]
    )
    assert schema_from_arrow(geo, first=23) == (
        f(23, "geo", (f(24, "country", "string"), f(25, "city", "string"))),
        f(26, "n", "int64"),
    )
