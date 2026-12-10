"""M4 pruning: files read per predicate on the 100-file clustered table, and the DuckDB oracle over the live files.

Usage: PYTHONPATH=. uv run python docs/evidence/m4/spikes/m4_pruning.py
Table: the fixture sorted by (meta.dt, meta.id), 100 appends of 3 rows (tests/test_pruning.py `hundred`), LocalStore.
"""

import tempfile
from pathlib import Path

import duckdb
import pyarrow as pa

from lakelog.store import LocalStore
from lakelog.table import Table
from tests.builders import arrow_filter, ordered
from tests.checkpoints import Requests
from tests.test_pruning import IDS, LONGEST, ORACLE, SORTED, grown

print("pyarrow", pa.__version__, "duckdb", duckdb.__version__)
with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    _, paths = grown(LocalStore(root), 100, 3)
    table = Table.open(LocalStore(root), "t")
    files = [str(root / "t" / p) for p in sorted(table.snapshot().files)]
    full = table.scan()
    print(f"table: {len(files)} live files, {full.num_rows} rows; longest title {len(LONGEST)} chars; id in {IDS}")
    print(f"{'predicate':<22} {'files read':>10} {'skipped':>8} {'rows':>5} {'duckdb':>6} {'arrow':>6}  equal")
    for name, (filter, sql, params) in ORACLE.items():
        counted = Requests(LocalStore(root))
        reader = Table.open(counted, "t")
        reader.snapshot()
        counted.calls.clear()
        pruned = ordered(reader.scan(filter=filter).to_pylist())
        read = sum(k.startswith("t/data/") for k in counted.gets())
        with duckdb.connect() as con:
            oracle = ordered(
                con.sql(f"SELECT * FROM read_parquet(?) WHERE {sql}", params=[files, *params]).to_arrow_table().to_pylist()
            )
        arrow = ordered(full.filter(arrow_filter(filter)).to_pylist())
        print(f"{name:<22} {read:>6} of {len(files)} {1 - read / len(files):>7.0%} {len(pruned):>5} {len(oracle):>6} "
              f"{len(arrow):>6}  {pruned == oracle == arrow}")
    dts = [r["meta"]["dt"] for r in SORTED]
    counted = Requests(LocalStore(root))
    writer = Table.open(counted, "t")
    writer.snapshot()
    counted.calls.clear()
    version = writer.delete_where([("meta.dt", "<", dts[9])])
    read = sorted(k for k in counted.gets() if k.startswith("t/data/"))
    print(f"delete_where meta.dt < dts[9]: version {version}, data GETs {len(read)} of 100, "
          f"= files 0-2: {read == sorted(f't/{p}' for p in paths[:3])}; rows left {writer.scan().num_rows}")
