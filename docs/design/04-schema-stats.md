# 04. Schema evolution and stats (M4 design gate)

Status: **approved (review folded in)** (2026-12-10). Author: `data-architect` (T40, T41). Reviewer: Fable 5.2, one round, APPROVE
WITH CHANGES, no blocking finding ([review](../evidence/m4/review-design-fable.md); folded in per the Review log below). Builds on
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
| Commit | One `Metadata` action, `operation="add_column"` / `"rename_column"`, empty read set, no predicate. `rename_column` on a writer-1 table also commits `Protocol(1, 2)` (section 6) |
| Rejected, `ValueError` before any commit | Empty name or a name with `.` (also every field name in `Table.create`, not in `Field`, which would turn an existing log into `CorruptTable`); a sibling with that name already (the `Metadata` constructor already rejects it); a type outside the closed set (`string`, `int64`, `bool`, structs of them); an unknown path |
| Rejected as a writer rule in `commit()` (`actions.check_evolution(old, new)`, also catches hand-built `Metadata`) | `table_id` changed; `next_field_id` lowered; an old id missing (drop), moved to another parent, or changed in nullability or kind: **a leaf compares by primitive type, a struct only by being a struct** (its `type` tuple holds child names, so `==` would reject the T40 rename); a new id whose parent is an old id (adding inside a struct); a new id below the old `next_field_id` (collision); a new field that is not nullable |
| Allowed on purpose (not offered: drop, widening, nullability changes) | **Name reuse after a rename:** `rename title -> old_title`, then `add_column("title", string)` gets a new id; old files show their values under `old_title` and nulls under `title`. Safe by id only: file column names are stale, so only `Table.scan` is correct (DuckDB over the files unions by name) |

**Reading old files with the new schema.** `Table._read(path, schema)` projects each file onto the snapshot's schema by
`PARQUET:field_id` (written on every field, nested too; M1-M3 files re-read equal to the target, *measured* by the reviewer). It
works on every chunk (a file of 3 row groups reads as 3 chunks) or after `combine_chunks()`:

| File column vs schema field | Result |
|---|---|
| File schema `equals` the target with `check_metadata=True` | Returned as is (the common case, no copy) |
| Same id, same type | Taken, under the schema's current name (struct children recurse, `mask=parent.is_null()`) |
| Id absent from the file (a top-level column added later; nothing is added inside a struct) | `pa.nulls(num_rows, type)` |
| Id in the file, not in the schema; same id, other type; a column with no `PARQUET:field_id` | `CorruptTable`. A lakelog writer produces none of them: every live file was written under the schema current at its commit, because a `Metadata` winner makes appends and deletes lose (R1, R3) |

`scan`, `delete_where` (its rewritten keep-file gets the current schema) and time travel (each version uses its own schema, so
`scan(version=before_rename)` shows the old names) all go through `_read`. **Writer check:** `append` data must equal the current
Arrow schema (01-log), and `_write` raises `SchemaMismatch` unless `data.schema.equals(schema)` before its cast: a pyarrow struct
cast matches children by name and null-fills a missing one, so old nested names would lose data silently.

**Concurrency: 02 R5 confirmed, text amended** to "M4 allows additive nullable columns and renames by id; old files stay readable
by id". A schema commit as loser vs added or removed files: no conflict (it rebases). As winner: every concurrent append, delete
or schema change loses with `MetadataChanged` (`ProtocolChanged` for the first rename, which carries the `Protocol`; R1-R6, card
C). Two concurrent `add_column`s cannot share an id: the second loses its claim and raises `MetadataChanged`. **Not amended:**
letting a blind append rebase over an additive winner is safe by id but adds a matrix cell for a rare operator action; the M5
ingest job stops loudly with `SchemaMismatch` after a schema change until updated.

## 2. Stats format in `Add.stats` (T41)

```json
{"max":{"3":"2026-12-09T19:08:55.549Z","6":3559097829,"22":"[{\"topic\":\"eqiad.mediawiki.receo"},"min":{...},"null_count":{"3":0,"12":15},"num_records":30}
```

| Decision | Why |
|---|---|
| Keys are **field ids** (JSON strings), one flat map per bound, snake_case (D-021) | A rename changes no stats and no file; an added column is simply absent in old files. Ids are unique across nesting, so no nested JSON |
| Stats on **every leaf**, no count cap | The fixture has 19 leaves. Stats are self-describing per file, so a cap can come later with no format change |
| `null_count` per leaf counts rows where the leaf **or an ancestor** is null | `StructArray.flatten` merges parent validity (*measured*), which is what `pc.field("meta","dt").is_null()` and DuckDB's `meta.dt IS NULL` see |
| `min`/`max` for `int64`, `string` and `bool` (one code path: `pc.min_max`) | The closed type set. An all-null leaf has `null_count == num_records` and no bounds |
| Strings: `min` = first `PREFIX = 32` code points; `max` = first 32 with the last code point incremented (U+D7FF steps to U+E000, never a surrogate); a U+10FFFF tail drops a char and increments the previous; all U+10FFFF: **no `max`** | PS: bounds "may be ... values that do not exist". Code-point order = UTF-8 byte order = Arrow's compare (reviewer: 0 violations over 2,801 edge strings) |
| `min == max` implies both exact | A truncated `max` is > every value >= `min`; a truncated `min` is < every value <= `max`. So `!=` may skip on `min == max == v` |
| NaN, timestamps | Unreachable: no float or timestamp type exists; adding one is a reader-version bump (01-log). `meta.dt` filters are **string** comparisons: right only while every value has the 24-char millisecond shape (all 300 do), so M5 ingest asserts that shape |
| Computed by `stats.file_stats(data, schema)` from the cast Arrow table that `_write` writes, not from the Parquet footer | Invariant 6: stats describe the written bytes. PyArrow's footer truncation is *unverified* (PS). 0.65 ms per 300-row file *measured* |
| Reader: unparsable stats, a missing key, or a bound of the wrong JSON type (`type(b) is int`, so JSON `true` is no int64) count as absent | Stats are a hint; absent means "may match" (PS: "readers MUST NOT assume zero when absent"), never `null_count = 0` |

**Size per `Add`** (*measured*, 10k distinct 30-row files from the fixture, seeded): **892 B p50** (1,047 max), 1,061 B once
JSON-escaped in a commit line. Stats size grows with columns, not rows. Top costs: `title` 130 B, `_cursor` 93, `meta.id` 84.

## 3. Filter for `scan(filter=)` and `delete_where(filter)`

`Filter = Sequence[tuple[str, Op, Any]]`, an AND of terms, the shape of pyarrow's `filters=`;
`Op = Literal["==", "!=", "<", "<=", ">", ">=", "in", "is_null"]`. `stats.resolve(filter, schema) -> tuple[Term, ...]` is the parse
boundary: a dotted path must name a leaf (unambiguous, since no name holds `.`); the value's type must be the leaf's (`type(v) is
int` and inside int64 for `int64`), `in` takes any non-empty sequence (stored as a tuple), `is_null` takes `None`, an empty filter
is rejected; all `ValueError`. `stats.expression(terms)` builds `pc.field(*path) <op> v` (own 8 lines: `pq.filters_to_expression`
turns `"meta.dt"` into a top-level `pc.field("meta.dt")`, *measured*). `Expression` is rejected as input: no public tree.

`may_match(stats, terms) -> bool` is true unless one term proves no row matches. `n` = `num_records`, `nc` = `null_count[id]`:

| Term | File skipped only when |
|---|---|
| any, stats `None` (M1-M3 files) or id absent (column added later) | never |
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
`delete_where` takes `Filter`, not `pc.Expression`; its 25 call sites move mechanically (`isin(chosen)` -> `("bucket", "in", chosen)`).

## 4. Done-when

| Check | Setup | Expected |
|---|---|---|
| **T41 skip** | `LocalStore`; fixture sorted by `meta.dt`, 100 appends of 3 rows = 100 files; `scan(filter=[("meta.dt", ">=", dts[291])])`; data GETs counted | **3 of 100 files read (97% skipped)**, 9 rows (*measured* in the spike); `meta.dt < dts[9]` also 3 of 100 |
| **T41 zero wrong rows** | Same table (never renamed); DuckDB `SELECT * FROM read_parquet(<live files>) WHERE <same predicate>` | Equal to `scan(filter=)` and to a full scan filtered in Arrow, as sorted row lists, on all 6 predicates below. Spike: equal on the 2 clustered and 4 unclustered it ran |
| Unclustered, correctness only | `wiki == "enwiki"`, `length.new > 5000` (nulls), `minor is_null`, `title ==` the 128-char title (truncated bounds), `id in (...)`, `type != "categorize"` | Oracle-equal. Spike skip: 35%, 42%, 7%, 36%; `in` and `!=` **not spiked** (units and the property cover them) |
| Invariant 6 property | Hypothesis tables: long, non-BMP and U+10FFFF strings, U+D7FF tails, nulls under null parents, sliced (`slice(1)`) and multi-row-group tables; every term shape | If any row matches `expression(terms)`, `may_match` is true; `file_stats` equals stats recomputed from the re-read file |
| `may_match` units | Hand-derived rows for each table line in section 3, plus `_upper("a"*31 + "퟿" + "x")` and an all-U+10FFFF string | As derived by hand |
| `delete_where` | Same 100-file table, `[("meta.dt", "<", dts[9])]` | 3 data GETs; `read_files` = those 3; all 02 cases green after the migration |
| **T40 old files** | Append 300 fixture rows; `add_column("score", int64)`; append rows with `score` | Old rows `score` null, new rows as written; `filter=[("score", "is_null", None)]` returns all 300 old rows; `[("score", "==", x)]` only new rows |
| **T40 rename by id** | Then `rename_column("length.new", "new_len")`, `rename_column("wiki", "site")` | Old values under new names; `protocol == Protocol(1, 2)`; `scan(version=before)` has old names and `scan(version=before, filter=[("wiki", "==", "enwiki")])` equals the pre-rename result; `[("site", "==", "enwiki")]` skips exactly as `wiki` did |
| Name reuse | `rename title -> old_title`, `add_column("title", string)` | Old values in `old_title`; `title` null for old files |
| Rejections | Each row of section 1 via the API and via a hand-built `Metadata` through `commit()`, including a child added inside an old struct, a `.` or empty name in `Table.create`, and `_write` handed old nested names | `ValueError` (`SchemaMismatch` for `_write`); log unchanged |
| Concurrency | Rival-injecting store: `add_column` vs append (both orders); two `add_column`s | Append loses `MetadataChanged`; `add_column` rebases over the append; second `add_column` `MetadataChanged` |
| Equivalence | Add one `add_column` and one rename to the 03 equivalence run | Invariant 5 holds for every N |
| Mutations (one per suite) | (1) `_upper` truncates without incrementing; (2) `_read` projects by name | (1) invariant 6 property red; (2) rename test red |
| Chaos | `commit.py` and the chaos harness change (PLAN 10, L-007) | The orchestrator runs `make chaos` once for M4, in the background |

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
(~63 s on MinIO) for a 97% skip. The cut columns prune nothing (random UUIDs and hashes; every `_cursor` shares its 32-char
prefix), but picking columns per table is a config nobody asked for.

**If T62 confirms the trip, cut in this order:** (1) ADR-003 option B, pre-agreed: the M5 `maintain` unit checkpoints and
committers stop, so the cost leaves the commit path with no format change; (2) drop bounds for named non-pruning columns, or
typed stats columns in the checkpoint (Delta's `stats_parsed`: a per-table checkpoint schema, a format change old readers treat
as invalid and replay). `PREFIX` is **not** a lever: its floor is 24 (`meta.dt`'s length; at 20 T41's `>=` reads 24 of 100
files), and 24 saves ~4% (880 -> 842 B p50, reviewer's sweep).

## 6. Forks, module changes, open points

| Fork | Pick | Rejected, and why |
|---|---|---|
| Stats key | Field id | Name: a rename rewrites every `Add` or loses pruning |
| Stats home | JSON in `Add.stats` (01-log binding) | Typed checkpoint columns now: a format change before T62 says it is needed |
| Filter input | Own conjunction list | `pc.Expression` (no inspectable tree); `pq.filters_to_expression` (no nested paths); Substrait (a dependency for 8 ops) |
| Protocol | **Rename bumps the writer to 2** (`Protocol(1, 2)`, once); M4's `check_writable` accepts 2. `add_column` needs none: an M3 writer appends correctly or fails loudly (top-level cast `ValueError`) | No bump: an M3 writer's `delete_where` on a nested rename commits a file with the renamed column all null (reviewer reproduced: 284 rows, 0 non-null). The reader stays 1: an M3 reader fails loudly (`concat_tables` mismatch) |

| Module | Change | Lines *estimate* |
|---|---|---|
| `stats.py` (new, pure) | `PREFIX`, `Op`, `Filter`, `Term`, `resolve`, `expression`, `file_stats`, `may_match`, `_upper` | ~90 |
| `actions.py` | `schema_from_arrow(schema, first=1)`; `check_evolution(old, new)` | ~20 |
| `commit.py` | `check_writable` accepts writer 2; a `Metadata` in a non-create transaction passes `check_evolution(read.metadata, m)` | ~5 |
| `table.py` | `add_column`, `rename_column` (+`Protocol(1, 2)`), name rule in `create`, `scan(filter=)`, `delete_where(filter: Filter)` with pruning, stats and the schema guard in `_write`, `_read` by id | ~60 |
| `conflict.py`, `checkpoint.py`, `log.py`, `replay.py`, `store.py` | None (stats ride in `add.stats`; metadata is already wire JSON) | 0 |

Arrows (no cycles): `stats -> actions, errors`; `table -> stats` plus its existing arrows; `conflict` stays stats-free (the
predicate is a closure built in `table`). **Open:** whether `may_match` should cache parsed stats per `Snapshot` (115 ms per
10k-file scan); not before a consumer measures it.

## Review log (Fable 5.2, 2026-12-10)

All 5 should-fix items applied. Protocol: option (a), since option (b) leaves a known silent null-fill. Its cost: the 3 writer-gate
tests that use `Protocol(1, 2)` as "too new" (`test_table.py:241`, `test_commit.py:61`, `test_checkpoint_write.py:155`) move to
`Protocol(1, 3)`. The `_write` guard was simulated on today's code (wrapping `Table._write`): 692 passed, so no current caller
trips it. Nits applied: `LEAVES` cut; int64 range and any-sequence `in` in `resolve`; JSON `true` is not an int bound; chaos run
listed; DuckDB oracle on never-renamed tables; `in`/`!=` marked not spiked; sliced and multi-chunk tables in the property; an
unknown id is `CorruptTable`; `meta.dt` is a string comparison. Not taken: the reviewer's mutation swaps (the two above stay,
one per suite; the `score is_null` row covers the absent-`null_count` mutant).
