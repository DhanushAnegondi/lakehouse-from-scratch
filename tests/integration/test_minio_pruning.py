import json

import pyarrow as pa
import pytest

from lakelog.table import Table
from tests.builders import Clock, ordered
from tests.chaos.harness import minio_store
from tests.checkpoints import Requests
from tests.conftest import FIXTURE_PATH, FIXTURE_SCHEMA

pytestmark = [pytest.mark.integration, pytest.mark.timeout(300)]


def test_a_clustered_predicate_on_minio_reads_one_of_ten_files_and_returns_the_matching_rows() -> None:
    events = sorted(
        (json.loads(line) for line in FIXTURE_PATH.read_text().splitlines()),
        key=lambda r: (r["meta"]["dt"], r["meta"]["id"]),
    )
    store = minio_store()
    table = Table.create(store, "t", FIXTURE_SCHEMA, clock=Clock(1000))
    paths = []
    for i in range(10):
        before = set(table.snapshot().files)
        table.append(pa.Table.from_pylist(events[30 * i : 30 * i + 30], schema=FIXTURE_SCHEMA))
        [path] = set(table.snapshot().files) - before
        paths.append(path)
    counted = Requests(store)
    result = Table.open(counted, "t").scan(filter=[("meta.dt", ">=", events[291]["meta"]["dt"])])
    assert [k for k in counted.gets() if k.startswith("t/data/")] == [f"t/{paths[9]}"]
    assert ordered(result.to_pylist()) == ordered(events[291:])
