import json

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


def test_arrow_round_trip_keeps_every_id() -> None:
    assert schema_from_arrow(schema_to_arrow(FIXTURE_FIELDS)) == FIXTURE_FIELDS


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


def test_schema_equality_detects_a_changed_nested_id() -> None:
    changed = (
        *FIXTURE_FIELDS[:9],
        f(16, "revision", (f(99, "old", "int64"), f(18, "new", "int64"))),
        *FIXTURE_FIELDS[10:],
    )
    assert changed != FIXTURE_FIELDS
    assert Metadata("t", changed, 100) != Metadata("t", FIXTURE_FIELDS, 100)
    assert schema_to_arrow(changed) == schema_to_arrow(FIXTURE_FIELDS)
