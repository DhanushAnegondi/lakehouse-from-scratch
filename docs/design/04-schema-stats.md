# 04. Schema evolution and stats (M4 design gate)

Status: **proposed** (2026-12-10). Author: `data-architect` (T40, T41). One reviewer, one round (PLAN section 10). Builds on
[01-log.md](01-log.md) (M4 row: `Add.stats` is opaque JSON owned by `stats.py`; the schema is a `Field` tree with ids and
`next_field_id`), [02-concurrency.md](02-concurrency.md) (R5; `read_predicate = lambda add: stats.may_match(add.stats, f)`) and
[03-checkpoints.md](03-checkpoints.md) (ADR-003 at its 25% trigger, D-028). Card: **PS** ([parquet statistics](../sources/parquet-statistics.md)).
*Measured* numbers come from the spike in the session scratchpad (`m4-spike/spike.py`, `spike10k.py`, `codec.py`; filed under
`docs/evidence/m4/` with T41's RED run), 7 runs, this laptop, pyarrow 26.0.1, duckdb 2.0.1, load average 6-8 (noisy).

## 1. Schema evolution API (T40)

```python
Table.add_column(name: str, type: pa.DataType) -> Version       # top level, always nullable; a struct of the closed set is allowed
Table.rename_column(column: str, new_name: str) -> Version      # column = dotted path ("length.new"); same id, same parent
```

| Rule | Decision |
|---|---|
| Ids | `add_column` numbers the new subtree depth-first from `next_field_id` (`schema_from_arrow(schema, first=next_field_id)`, one new parameter) and sets `next_field_id` past it. Rename keeps the id. Ids are never reused |
| Commit | One `Metadata` action, `operation="add_column"` / `"rename_column"`, empty read set, no predicate. No protocol bump (section 6) |
| Rejected, `ValueError` before any commit | Empty name or a name with `.`; a sibling with that name already (the `Metadata` constructor already rejects it); a type outside the closed set (`string`, `int64`, `bool`, structs of them); an unknown path |
| Rejected as a writer rule in `commit()` (`actions.check_evolution(old, new)`, also catches hand-built `Metadata`) | `table_id` changed; `next_field_id` lowered; an old id missing (drop), moved to another parent, or with another type or nullability; a new id below the old `next_field_id` (collision); a new field that is not nullable (old files hold no value for it) |
| Allowed on purpose (not offered: drop, widening, adding inside a struct, nullability changes) | **Name reuse after a rename:** `rename title -> old_title`, then `add_column("title", string)` gets a new id; old files show their values under `old_title` and nulls under `title`. Unsafe only by name, safe by id |

**Reading old files with the new schema.** `Table._read(path, schema)` projects each file onto the snapshot's schema by
`PARQUET:field_id` (written on every field, nested too; read back intact, *measured*: `meta.dt` -> `b'3'`):

| File column vs schema field | Result |
|---|---|
| Same id, same type | Taken, under the schema's current name (struct children recurse, parent validity kept) |
| Id absent from the file (added later) | `pa.nulls(num_rows, type)` |
| Id in the file, not in the schema (a newer or foreign schema) | Ignored. A lakelog writer cannot produce it: every live file was written under the schema current at its commit, because any `Metadata` winner makes appends and deletes lose with `MetadataChanged` (R1, R3) |
| Same id, other type; a column with no `PARQUET:field_id` | `CorruptTable` (lakelog never writes either; silently null-filling a foreign file would hide data) |
| File schema `equals` the target with `check_metadata=True` | Returned as is (the common case, no copy) |

`scan`, `delete_where` (its rewritten keep-file gets the current schema) and time travel (each version uses its own schema, so
`scan(version=before_rename)` shows the old names) all go through `_read`. **Writer check unchanged:** `append` data must equal
the current Arrow schema (names, types, nullability; 01-log), so after a rename the caller uses the new name.

**Concurrency: 02 R5 confirmed, text amended** to "M4 allows additive nullable columns and renames by id; old files stay readable
by id". A schema commit as loser vs added or removed files: no conflict (it rebases; the winner's old-schema file reads by id). As
winner: every concurrent append, delete or schema change loses with `MetadataChanged` (R1-R6, card C, as Delta). Two concurrent
`add_column`s cannot share an id: the second loses its claim, catches up, and raises `MetadataChanged`. **Not amended:** letting a
blind append rebase over an additive winner would be safe by id, but it adds a matrix cell for a rare operator action. The M5
ingest job builds batches with its own Arrow schema, so after a schema change it stops loudly with `SchemaMismatch` until updated.

## 2. Stats format in `Add.stats` (T41)

```json
{"max":{"3":"2026-12-09T19:08:55.549Z","6":3559097829,"22":"[{\"topic\":\"eqiad.mediawiki.receo"},"min":{...},"null_count":{"3":0,"12":15},"num_records":30}
```

| Decision | Why |
|---|---|
| Keys are **field ids** (JSON strings), one flat map per bound, snake_case (D-021) | A rename changes no stats and no file; an added column is simply absent in old files. Keyed by name, a rename would rewrite every `Add` or lose pruning. Ids are unique across nesting, so no nested JSON |
| Stats on **leaves** only, depth-first, first `LEAVES = 32` (Delta's default count, *unverified*, no card) | The fixture has 19 leaves, so all of them. Columns added later come last and lose stats past 32 |
| `null_count` per leaf counts rows where the leaf **or an ancestor** is null | `StructArray.flatten` merges parent validity (*measured*), which is what `pc.field("meta","dt").is_null()` and DuckDB's `meta.dt IS NULL` see |
| `min`/`max` for `int64`, `string` and `bool` (one code path: `pc.min_max`) | The closed type set. An all-null leaf has `null_count == num_records` and no bounds |
| Strings: `min` = first `PREFIX = 32` code points; `max` = first 32 with the last code point incremented (U+D7FF steps to U+E000, never a surrogate, so the checkpoint stays Arrow-safe); a U+10FFFF tail drops a char and increments the previous; all U+10FFFF: **no `max`** | PS: bounds "may be ... values that do not exist", "instead of storing "Blart Versenwald III", a writer may set min_value="B", max_value="C"". So `max` is only an upper bound and `min` only a lower bound. Code-point order = UTF-8 byte order = Arrow's compare; the DuckDB oracle checks the rest |
| `min == max` implies both exact | A truncated `max` is > every value >= `min`; a truncated `min` is < every value <= `max`. So `!=` may skip on `min == max == v` |
| NaN, timestamps | Unreachable: no float or timestamp type exists. Adding one is a new type string, so a reader-version bump (01-log), and it brings its rule. `meta.dt` is an ISO string (all 300 are 24 chars, one shape), so string bounds order it in time |
| Computed by `stats.file_stats(data, schema)` from the cast Arrow table that `_write` writes, not from the Parquet footer | Invariant 6: stats describe the written bytes. PyArrow's footer truncation is *unverified* (PS). 0.65 ms per 300-row file *measured* |
| Reader: unparsable stats, or a bound of the wrong JSON type for the column, count as absent | Stats are a hint; missing means "may match" (PS: "readers MUST NOT assume zero when absent") |

**Size per `Add`** (*measured*, 10k distinct 30-row files from the fixture, seeded): **892 B p50** (1,047 max), 1,061 B once
JSON-escaped in a commit line. Stats size grows with columns, not rows. Top costs: `title` 130 B, `_cursor` 93, `meta.id` 84.

## 3. Filter for `scan(filter=)` and `delete_where(filter)`

`Filter = Sequence[tuple[str, Op, Any]]`, an AND of terms, the shape of pyarrow's `filters=`;
`Op = Literal["==", "!=", "<", "<=", ">", ">=", "in", "is_null"]`. `stats.resolve(filter, schema) -> tuple[Term, ...]` is the parse
boundary: a dotted path must name a leaf; the value's type must be the leaf's (`type(v) is int` for `int64`, so `True` is no int),
`in` takes a non-empty tuple, `is_null` takes `None`, an empty filter is rejected; all `ValueError`. `stats.expression(terms)` builds
`pc.field(*path) <op> v` (own 8 lines: `pq.filters_to_expression` turns `"meta.dt"` into a top-level `pc.field("meta.dt")`, *measured*).
`Expression` is rejected as the input: it has no public tree to evaluate on stats.

`may_match(stats, terms) -> bool` is true unless one term proves no row matches. `n` = `num_records`, `nc` = `null_count[id]`:

| Term | File skipped only when |
|---|---|
| any, stats `None` (M1-M3 files) or id absent (capped, added later) | never |
| `==` v / `in` vs | `nc == n`, or `min > v` or `max < v` (for `in`: for every value) |
| `!=` v | `nc == n`, or `min == max == v` |
| `<` / `<=` v | `nc == n`, or `min >= v` / `min > v` |
| `>` / `>=` v | `nc == n`, or `max <= v` / `max < v` |
| `is_null` | `nc == 0` |

A missing bound never skips. Null rows match no comparison (SQL; DuckDB and Arrow agree). After pruning, `scan` reads the
survivors through `_read` and applies `expression(terms)` with Arrow, so the result is exact. `delete_where` reads only the
survivors, splits each as today (`keep = ~e | e.is_null()`), and commits `read_files = survivors`,
`read_predicate = lambda add: may_match(add.stats, terms)`: the 02 M4 row, no type change. A skipped file holds no matching row,
so a winner that removes it cannot change the delete's result (R3 stays sound). **Deviation from 01-log's "defaulted only":**
`delete_where`'s parameter changes from `pc.Expression` to `Filter`; its 25 call sites (tests, chaos harness, rival injection)
move mechanically (`isin(chosen)` -> `("bucket", "in", chosen)`).

## 4. Done-when

| Check | Setup | Expected |
|---|---|---|
| **T41 skip** | `LocalStore`; fixture sorted by `meta.dt`, 100 appends of 3 rows = 100 files; `scan(filter=[("meta.dt", ">=", dts[291])])`; data GETs counted | **3 of 100 files read (97% skipped)**, 9 rows (*measured* in the spike); `meta.dt < dts[9]` also 3 of 100 |
| **T41 zero wrong rows** | Same table; DuckDB `SELECT * FROM read_parquet(<live files>) WHERE <same predicate>` | Equal to `scan(filter=)` and to a full scan filtered in Arrow, as sorted row lists. Spike: equal on all 6 predicates below |
| Unclustered, correctness only | `wiki == "enwiki"`, `length.new > 5000` (nulls), `minor is_null`, `title ==` the 128-char title (truncated bounds), `id in (...)`, `type != "categorize"` | Oracle-equal. Spike skip: 35%, 42%, 7%, 36% |
| Invariant 6 property | Hypothesis tables: long, non-BMP and U+10FFFF strings, U+D7FF tails, nulls under null parents; every term shape | If any row matches `expression(terms)`, `may_match` is true; `file_stats` equals stats recomputed from the re-read file |
| `may_match` units | Hand-derived rows for each table line in section 3, plus `_upper("a"*31 + "퟿" + "x")` and an all-U+10FFFF string | As derived by hand |
| `delete_where` | Same 100-file table, `[("meta.dt", "<", dts[9])]` | 3 data GETs; `read_files` = those 3; all 02 cases green after the migration |
| **T40 old files** | Append 300 fixture rows; `add_column("score", int64)`; append rows with `score` | Old rows `score` null, new rows as written |
| **T40 rename by id** | Then `rename_column("length.new", "new_len")`, `rename_column("wiki", "site")` | Old values under new names; `scan(version=before)` has old names; `[("site", "==", "enwiki")]` skips exactly as `wiki` did before (stats keyed by id) |
| Name reuse | `rename title -> old_title`, `add_column("title", string)` | Old values in `old_title`; `title` null for old files |
| Rejections | Each row of section 1 via the API and via a hand-built `Metadata` through `commit()` | `ValueError`; log unchanged |
| Concurrency | Rival-injecting store: `add_column` vs append (both orders); two `add_column`s | Append loses `MetadataChanged`; `add_column` rebases over the append; second `add_column` `MetadataChanged` |
| Equivalence | Add one `add_column` and one rename to the 03 equivalence run | Invariant 5 holds for every N |
| Mutations (one per suite) | (1) `_upper` truncates without incrementing; (2) `_read` projects by name | (1) invariant 6 property red; (2) rename test red |

## 5. Cost at 10k live files (*measured*, distinct stats, 30-row files)

| | M3, no stats | M4, all 19 leaves (pick) | M4, minus `title`, `_cursor`, `meta.id`, `user_hash` |
|---|---|---|---|
| Stats per `Add` | 0 | 892 B | 591 B |
| Checkpoint size | 198 KB | **1.72 MB** | 975 KB |
| `encode_checkpoint` p50 / max | 22.5 / 56.7 ms | **77.6 / 102.8 ms** | 47.6 / 100.3 ms |
| `decode_checkpoint` p50 | 66 ms | 90 ms | 70 ms |
| `may_match` over 10k files (one JSON parse each) | n/a | 115 ms | 88 ms |

zstd stays: lz4 and snappy write 3.0-3.2 MB for 5 ms less, `none` 9.7 MB (*measured*, `codec.py`). **Hook cost, estimate:** D-028's
~79 ms per checkpoint on MinIO (~25%) plus +55 ms encode and +1.5 MB PUT (~10 ms *estimate*) is ~145 ms, **~45% of commit
latency: over ADR-003's 25% trigger**, as 03 section 7 predicted (32-45%). The scan-side cost (115 ms) replaces 9,700 GETs
(~63 s on MinIO) for a 97% skip. The cut columns prune nothing anyway (random UUIDs and hashes; every `_cursor` shares its
32-char prefix), but picking columns per table is a config nobody asked for.

**If T62 confirms the trip, cut in this order:** (1) ADR-003 option B, pre-agreed: the M5 `maintain` unit checkpoints and
committers stop, so the cost leaves the commit path with no format change; (2) lower `PREFIX` or `LEAVES` (one constant each;
stats are self-describing per file, so old and new files mix); (3) typed stats columns in the checkpoint (Delta's
`stats_parsed`): a per-table checkpoint schema, a format change that old readers treat as invalid and replay (03: a cache).

## 6. Forks, module changes, open points

| Fork | Pick | Rejected, and why |
|---|---|---|
| Stats key | Field id | Name: a rename rewrites every `Add` or loses pruning |
| Stats home | JSON in `Add.stats` (01-log binding) | Typed checkpoint columns now: a format change before T62 says it is needed (lever 3) |
| Filter input | Own conjunction list | `pc.Expression` (no inspectable tree); `pq.filters_to_expression` (no nested paths); Substrait (a dependency for 8 ops) |
| Protocol | No bump for rename or add | Rename by id is a new reader rule, but no pre-M4 reader is deployed (one repo, no release), and an M3 reader fails loudly (`concat_tables` schema mismatch). Revisit at the first release |

| Module | Change | Lines *estimate* |
|---|---|---|
| `stats.py` (new, pure) | `PREFIX`, `LEAVES`, `Op`, `Filter`, `Term`, `resolve`, `expression`, `file_stats`, `may_match`, `_upper` | ~90 |
| `actions.py` | `schema_from_arrow(schema, first=1)`; `check_evolution(old, new)` | ~15 |
| `commit.py` | Writer rule: a `Metadata` in a non-create transaction passes `check_evolution(read.metadata, m)` | ~3 |
| `table.py` | `add_column`, `rename_column`, `scan(filter=)`, `delete_where(filter: Filter)` with pruning, stats in `_write`, `_read` by id | ~55 |
| `conflict.py`, `checkpoint.py`, `log.py`, `replay.py`, `store.py` | None (stats ride in the existing `add.stats` column; metadata is already wire JSON) | 0 |

Arrows (no cycles): `stats -> actions, errors`; `table -> stats` plus its existing arrows; `conflict` stays stats-free (the
predicate is a closure built in `table`). **Open:** whether `may_match` should cache parsed stats per `Snapshot` (115 ms per
10k-file scan); not before a consumer measures it.
