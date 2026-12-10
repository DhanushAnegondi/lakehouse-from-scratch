# M4 design review (Fable 5.2), verbatim

Target: [docs/design/04-schema-stats.md](../../design/04-schema-stats.md). Verdict: **APPROVE WITH CHANGES**. Folded in by
`data-architect` (see the doc's Review log).

## Reviewer

Fable 5.2 (M4 design review of /home/user/Downloads/DE_Projects/lakehouse-from-scratch/docs/design/04-schema-stats.md; lenses: data-modeling, attack-the-premise, interrogate). Prototypes in /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m4-design-review/ (p1.py to p4.py). No repo file was edited and nothing was committed.

What held up under attack (prototyped, pyarrow 26.0.1):
- String bounds: exhaustive check of the spike's `upper` over 2,801 strings from an edge alphabet (NUL, U+D7FF, U+E000, U+FFFF, U+10000, U+10FFFF) at PREFIX=2 gave 0 cases where the bound is below the value, 0 non-encodable bounds, and 0 cases in 300k pairs where `min == max` without both being exact. Python str order, UTF-8 byte order and Arrow `min_max` agree on those strings. So the `==`, range and `!=` skip rules are sound.
- Nulls: `isin` returns false (not null) for a null row, so the `~e | e.is_null()` split keeps null rows. `StructArray.flatten` on a sliced struct with null parents gives the merged validity the doc relies on.
- Old files: today's `_write` already stores `PARQUET:field_id` on every field, nested too, and a re-read file equals the target schema with `check_metadata=True` (also when the appended table carried schema metadata). So M1-M3 files take the fast path and are not `CorruptTable` under the new `_read`.
- `_read` by id is about 12 lines (`StructArray.from_arrays(..., mask=parent.is_null())`); rename, added struct column and null parents round-trip and pass `validate(full=True)`.
- NaN and timestamps are unreachable through the closed type set (`Field.__post_init__`). Absent stats and absent ids never skip. `check_evolution` does not break existing tests that commit a `Metadata` through `commit()`.
- Checkpoint budget: about 45% against the 25% trigger is stated openly, with ADR-003 option B pre-agreed. Not blocking; T62 decides.

Verdict reasoning: no blocking finding. Five should-fix items are text or test-row changes the builder can take while building; no second design round is needed.

## Findings

### 1. should-fix

- **Where:** Section 6, Protocol row: "an M3 reader fails loudly (concat_tables schema mismatch)"
- **Scenario:** True for a reader, false for a writer. Reproduced with today's code (p3.py): append the 300 fixture rows, commit a `Metadata` that renames `length.new` to `new_len` (what `rename_column` will write), then run the current `delete_where(pc.field("type") == "log")`. It commits version 3 and the rewritten file has 0 non-null `new_len` in 284 rows (the column summed to 1,261,456 before). Cause: `_write` does `data.cast(schema)`, and a pyarrow struct cast matches children by name and null-fills a missing nullable child. `min_writer_version` stays 1, so `check_writable` passes. A top-level rename does fail loudly (`ValueError`). The same cast is a trap inside M4: any path that hands `_write` a table with old nested names loses data silently.
- **Fix:** Pick one and say so in section 6: (a) `rename_column` also commits `Protocol(1, 2)` and M4's `check_writable` accepts 2 (about 4 lines; the R-matrix already has `ProtocolChanged`), or (b) keep no bump, correct the sentence to say a pre-M4 writer silently nulls a nested renamed column, and record the risk. Either way add a one-line guard in `_write`: raise unless `data.schema.equals(schema)` before the cast, so the null-fill cannot happen in M4 code.

### 2. should-fix

- **Where:** Section 1, `check_evolution` row ("with another type or nullability") and the "Allowed on purpose (not offered: ... adding inside a struct ...)" row
- **Scenario:** A struct's `Field.type` is the tuple of its children, names included. If the builder compares `type` with `==`, renaming `length.new` changes the parent's type and the writer rule rejects the design's own T40 rename. If the builder compares structs by kind only, a hand-built `Metadata` that adds a nullable child inside an old struct passes `commit()`; `_read` then needs the nested null-fill path, which no done-when row tests. The doc does not say which holds.
- **Fix:** State it: leaves compare by primitive type, structs by "is a struct", and a new id whose parent is an old id is rejected (one line in `check_evolution`, one line in the Rejections test row). Then `_read` only null-fills at the top level and the untested path is gone.

### 3. should-fix

- **Where:** Section 4 done-when: T40 rows never use `filter=`
- **Scenario:** The riskiest pruning case for an added column is untested: after `add_column("score", int64)`, old files have stats without id `score`. An implementation that reads a missing `null_count` as 0 skips every old file on `[("score", "is_null", None)]` and returns 0 of the 300 old rows; `s["null_count"][k]` with a KeyError would crash instead. Section 3's table has the right rule (id absent: never skip), but only a hand-derived unit row guards it, with no table-level check and no time travel with a filter.
- **Fix:** Add to the "T40 old files" row: `scan(filter=[("score", "is_null", None)])` returns all 300 old rows, `[("score", "==", x)]` returns only new rows, and `scan(version=before_rename, filter=[("wiki", "==", "enwiki")])` equals the pre-rename result. No new suite.

### 4. should-fix

- **Where:** Section 3, `stats.resolve`: "a dotted path must name a leaf"; section 1 rejects `.` only for new names
- **Scenario:** `Table.create` and `Field` accept a name containing `.` today. A table created with a top-level column `a.b` plus a struct `a` with child `b`: `delete_where([("a.b", "==", v)])` resolves to the struct child and deletes rows by the wrong column, with no error. With only the top-level `a.b`, the column cannot be filtered or renamed at all.
- **Fix:** `Table.create` rejects a field name that is empty or contains `.` with `ValueError`, the same rule as `add_column` and `rename_column`. Do not put it in `Field`, which would turn an existing log into `CorruptTable`. One row in the Rejections test.

### 5. should-fix

- **Where:** Section 5, cut order item (2): "lower `PREFIX` or `LEAVES` (one constant each)"
- **Scenario:** The 300 events span 5.7 seconds, so `meta.dt` values differ only from character 18 on. Measured on the T41 setup (p2.py): PREFIX 32 or 24 reads 3 of 100 files; 23 or 22 reads 3 and 4; 20 reads 24 of 100 for `>=` (76% skipped, under T41's 90% bar); 16 reads 100 of 100. The saving is also small: PREFIX=24 takes the stats from about 880 B to about 842 B p50. So the lever cannot go below 24 without failing T41, and at 24 it buys about 4%.
- **Fix:** Rewrite lever (2): PREFIX has a floor of 24 (the length of `meta.dt`) and saves about 4%, so it is not a real lever; if T62 trips the trigger, go from option B straight to dropping bounds for named columns or to typed stats. Or cluster on the `timestamp` int64 column, which makes PREFIX irrelevant, but it has only 10 distinct values in the fixture, so T41 would need re-measuring.

### 6. nit

- **Where:** Section 2, `LEAVES = 32` ("Delta's default count, unverified, no card")
- **Scenario:** The fixture has 19 leaves, no test reaches the cap, and the number is uncarded. It adds a constant, a slice, and the "capped" case in section 3 for a situation that needs 13 more columns to occur.
- **Fix:** Cut `LEAVES`. Stats are self-describing per file, so a cap can be added later without a format change, as section 5 already notes.

### 7. nit

- **Where:** Section 3, `resolve`: `type(v) is int` for `int64`; `in` takes a tuple
- **Scenario:** `[("id", "==", 2**70)]` passes the type check, then `pc.field("id") == 2**70` raises `OverflowError` (not a `ValueError`) when the expression is built. `tests/chaos/harness.py:79` and `tests/property/test_rival_injection.py:101` pass `chosen` to `isin`; if it is a list, the "mechanical" migration to `("bucket", "in", chosen)` raises under a tuple-only rule.
- **Fix:** `resolve` rejects an int outside int64 with `ValueError` (`_arrow_safe` already has the range test) and accepts any non-empty sequence for `in`, stored as a tuple. In `may_match`, check bound types with `type(b) is int` so a JSON `true` is not read as an int64 bound.

### 8. nit

- **Where:** Section 6, module table (`commit.py` +3 lines) and section 3 (chaos harness call sites move)
- **Scenario:** PLAN section 10 runs `make chaos` "only when commit, conflict or store code changed". M4 changes `commit.py` and `tests/chaos/harness.py`, so the gate applies, but the doc lists no chaos run. A builder following L-007 will not run it.
- **Fix:** One line in section 4: the orchestrator runs `make chaos` once for M4, in the background, because `commit.py` and the harness change.

### 9. nit

- **Where:** Section 1, name reuse; section 4, DuckDB oracle; PLAN section 3 ("reader: ... PyArrow / DuckDB")
- **Scenario:** After `rename title -> old_title` and `add_column("title")`, old Parquet files still carry the name `title`. DuckDB `read_parquet(<live files>)` unions by name, so it shows old titles under `title`, the opposite of `scan()`. The T41 oracle is valid only on a table with no rename.
- **Fix:** One sentence in section 1: after a rename, file column names are stale and only `Table.scan` (by id) is correct; keep the DuckDB oracle on never-renamed tables.

### 10. nit

- **Where:** Section 4, "Spike: equal on all 6 predicates below" with four skip numbers
- **Scenario:** `spike.py` ran 2 clustered and 4 unclustered predicates. `id in (...)` and `type != "categorize"` were never run, and the spike's `may_match` has no `in` or `!=` branch. The row reads as if all six were measured.
- **Fix:** Mark `in` and `!=` as not spiked. The rules are sound (see the brute-force result in the reviewer note); the planned unit rows and the Hypothesis property cover them.

### 11. nit

- **Where:** Section 1, `_read` table; section 4, invariant 6 property
- **Scenario:** A file with several row groups reads back with several chunks per column (3 chunks for 3 row groups, p4.py), and a caller may append a sliced table. A projection or `file_stats` written against `chunk(0)` drops rows or misreads offsets. Separately, an id present in the file but not in the schema is "Ignored", while a column with no field id is `CorruptTable`: both are things lakelog never writes, treated differently.
- **Fix:** Add sliced (`table.slice(1)`) and multi-chunk tables to the Hypothesis strategy; `_read` works per chunk or after `combine_chunks()`. Make an unknown id `CorruptTable` too, or say why it differs.

### 12. nit

- **Where:** Section 2, NaN and timestamps row: "`meta.dt` is an ISO string ... so string bounds order it in time"
- **Scenario:** This holds only while every value has the 24-character millisecond shape. If the live stream in M5 emits `...:55Z`, it sorts after `...:55.549Z` (`Z` is above `.`), so a time-range filter by string returns the wrong side of that second. Pruning and the exact Arrow filter still agree with each other, so there are no wrong rows against the oracle; it is a semantic trap for the user.
- **Fix:** State that filters on `meta.dt` are string comparisons, and have M5 ingest assert the 24-character shape or normalise it.

## Mutations

- Keep the design's two: (1) `_upper` truncates without incrementing, caught by the invariant 6 property; (2) `_read` projects by name, caught by the rename test.
- If one is swapped or added at no extra round: `may_match` reads an absent `null_count` as 0. It should be caught by the proposed `score is_null` row on old files; nothing table-level in the current section 4 catches it.
- Candidate for the `stats` suite: `file_stats` takes a struct child with `.field()` instead of `flatten()` (parent validity lost). It should be caught by the "nulls under null parents" strategy in the invariant 6 property.
- Candidate for the T40 suite: `check_evolution` compares struct types with `==`. It should be caught by the `rename_column("length.new", "new_len")` row (the rename is rejected).
- Not run as code mutations (design stage, no M4 code exists). Run as prototypes instead: an exhaustive `upper` and `min == max` check (0 violations), a PREFIX sweep on the T41 setup, and a pre-M4 writer on a renamed table (silent null-fill reproduced).

## Verdict

APPROVE WITH CHANGES
