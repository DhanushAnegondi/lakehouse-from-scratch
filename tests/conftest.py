import json
from pathlib import Path

import pyarrow as pa
import pytest

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "recentchange.jsonl"

FIXTURE_SCHEMA = pa.schema(
    [
        (
            "meta",
            pa.struct(
                [("id", pa.string()), ("dt", pa.string()), ("offset", pa.int64()), ("partition", pa.int64())]
            ),
        ),
        ("id", pa.int64()),
        ("type", pa.string()),
        ("namespace", pa.int64()),
        ("title", pa.string()),
        ("wiki", pa.string()),
        ("bot", pa.bool_()),
        ("minor", pa.bool_()),
        ("length", pa.struct([("old", pa.int64()), ("new", pa.int64())])),
        ("revision", pa.struct([("old", pa.int64()), ("new", pa.int64())])),
        ("timestamp", pa.int64()),
        ("server_name", pa.string()),
        ("user_hash", pa.string()),
        ("_cursor", pa.string()),
    ]
)


@pytest.fixture
def rows() -> pa.Table:
    lines = FIXTURE_PATH.read_text().splitlines()
    return pa.Table.from_pylist([json.loads(line) for line in lines], schema=FIXTURE_SCHEMA)
