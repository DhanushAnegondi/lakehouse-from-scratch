# 05. The real pipeline: ingest, maintain, data quality (M5 design gate)

Status: **proposed** (2026-12-10). Author: `data-architect` (T50; T51 + T60 as one `maintain` unit, PLAN 10; T52). Builds on
[01-log](01-log.md) (crash table: orphans, `.lakelog-tmp`; `ObjectInfo.mtime_ms` is storage time), [02](02-concurrency.md) (R1-R3,
section 5's skip), [03](03-checkpoints.md) (`STALE`, re-anchor), [04](04-schema-stats.md) (stats; `meta.dt` compares as a string),
D-022 E / L-002 (`Txn.version` = the job's batch counter, never `meta.offset`), D-032 (ADR-003 option B; closes D-029). Card **W**
([eventstreams](../sources/wikimedia-eventstreams.md)). Numbers are *estimates* at 6.5 ms per MinIO request (03). Out:
partitioning (stats prune on `wiki` and `meta.dt`), a scheduler, `cli.py`.

## 1. Dataset contract

| Item | Decision |
|---|---|
| Grain, key, writers | One row per recentchange event, key `meta.id` (W: "Unique ID of this event"), append-only. Written by `jobs/ingest_wikimedia.py`, one live instance per `app_id` (a twin raises `ConcurrentTransaction`, 02 section 5); `maintain` only rewrites |
| Promise | No duplicate `meta.id`; no gap after the committed cursor; rows visible <= T + one commit after arrival (~10-20 s) |
| Personal data | `user` -> `user_hash` = sha256(user)[:12] (pseudonymous, grouping only); `comment`, `parsedcomment` dropped (data-source.md) |

Schema = the fixture's (created on first run, `Table.create(SCHEMA)`; any later schema change stops ingest with `SchemaMismatch`, 04):

| Column | Arrow type | Null | From the raw event |
|---|---|---|---|
| `meta` | struct{`id` string, `dt` string, `offset` int64, `partition` int64} | `meta`, `id`, `dt`: **not null** | `dt` normalised to `YYYY-MM-DDTHH:MM:SS.mmmZ` (24 chars, so 04's string bounds stay ordered); `offset` is informational (L-002) |
| `id`, `namespace`, `timestamp` | int64 | yes | rcid, namespace, unix seconds |
| `type`, `title`, `wiki`, `server_name`; `bot`, `minor` | string; bool | yes | as is; `minor` is null for non-edits |
| `length`, `revision` | struct{`old` int64, `new` int64} | yes | `ev.get(k) or {}`, flattened to old/new |
| `user_hash`, `_cursor` | string | yes | hash above; the SSE `id:` line that delivered the event |

## 2. Ingest job (T50)

| Part | Decision |
|---|---|
| Source | `Source` protocol: `events(cursor: str \| None) -> Iterator[tuple[str, dict]]` (SSE id, raw event). **`SseSource`**: urllib GET of `/v2/stream/recentchange` with `Accept: text/event-stream`, `User-Agent: lakelog-ingest/0.1 (<contact>) python-urllib/3.12` (`--contact` or `LAKELOG_CONTACT`, required for live: W Etiquette), `Last-Event-ID: <cursor>` when resuming, `since` only on a first run. Parses `id:` and `data:`, skips `:` comments and `event:`. EOF (W: 15-min cut) or a connection error: reconnect with the last id seen, backoff 1 s doubling to 60 s; a 4xx other than 429 raises. **`FixtureSource(path, redeliver=5)`**: id = line index; a resume from cursor c restarts at line `c + 1 - redeliver`, mimicking W's timestamp ids that "may re-deliver" |
| Clean | `clean(raw, sse_id) -> row \| None`: drop canaries (`meta.domain == "canary"`), events without `meta.id`, with an unparsable `meta.dt`, or with a value of the wrong type (dropped, counted `drop`; deterministic, so never retried: streaming rule 5). Idempotent: a row already clean (has `user_hash`, no `user`) passes unchanged, so the fixture source reuses it |
| Batch | Closes at `N = 500` consumed events or `T = 10 s` after its first event (injected monotonic clock); a source that ends (fixture) flushes the rest. No events, no commit |
| Dedupe | **Inside the batch:** keep the first copy per `meta.id`. **Against the table:** `scan(filter=[("meta.dt", ">=", min batch dt), ("meta.id", "in", batch ids)])`; hits are dropped. A redelivered event carries the same `meta.dt`, so its first copy is always in range; stats pruning reads only the files whose `meta.dt` max reaches the batch (usually 1-2 GETs). Both count as `dup` |
| Breaker | `drop > 10%` of a batch with `n >= 100` raises before the commit (a schema break, not bad rows: streaming rule 6) |
| Commit | One `append(rows, Txn(app_id, version, cursor))` per batch, even with 0 rows left (the cursor and counts still move). `version = txns[app].version + 1` (first batch 1). `cursor = {"id": <last SSE id>, "n": consumed, "dup": d, "drop": r}` (compact JSON) |
| Start = resume | Open the table (create on `NotFound`); `txns.get(app)` -> (version, cursor); the source restarts from `cursor["id"]`. **`append` returning `None`** (02 section 5: a late PUT of an earlier cut landed) takes the same path: re-read `txns[app]`, restart the source. Any exception exits 1; the supervisor loop restarts (crash-only, no in-process retry) |

**Exactly-once, by kill point** (batch n; "ack" = the job's in-memory advance and log record):

| Killed | Durable state | Restart does | Rows |
|---|---|---|---|
| Before the data `put` | Log at n-1 | Resume from c(n-1) as batch n | Redelivered tail of n-1: dropped by the table probe |
| After the `put`, before the claim | + orphan `data/<uuid>` | Same; vacuum ages the orphan (section 3) | Same |
| After the commit, before the ack | Log at n, `Txn(app, n, c(n))` | Resume from c(n) as batch n+1 | Same |
| PUT landed after a restart cut batch n differently | Log at n | `append` -> `None`; resume from the table's c(n) | 02 section 5 case |

**No gap:** the cursor moves only inside the commit that holds its rows, and a resume re-delivers rather than skips (W). **No
duplicate:** a row is written only if its `meta.id` is absent from the batch and from every committed row with `meta.dt` at or above
it; one instance per `app_id` means no other writer adds those ids meanwhile (`maintain` preserves rows). Logged per batch on
`lakelog.ingest`: app_id, batch, version, n, dup, drop, rows, probe_files, lag_ms (`now - max meta.dt`), outcome.

## 3. maintain unit (T51 + T60): compact, then checkpoint, then vacuum

`jobs/maintain.py` runs the three steps once and exits; each step is a `Table` method so it can use `_read`/`_write`.

| Step | Decision |
|---|---|
| `compact(small=16 MiB, target=128 MiB) -> Version \| None` | Pick live files with `size < small` in path order until their sum reaches `target`; fewer than 2: no commit. Read each by `_read` (projects old files to the current schema), concat, `_write` (stats from the written table, invariant 6). One commit: `Remove(p, data_change=False)` per pick + `Add(new, data_change=False)`, `operation="compact"`, `read_files = picks`, no predicate (R3) |
| vs ingest | No conflict in either order: compaction as loser vs added files is "—" (R3; 02's Delta card: "COMPACTION vs INSERT Cannot conflict"); ingest as loser vs removed files is "—" (R1/R2, it read nothing) |
| vs a delete or a second compaction of a picked file | Compaction loses `ConcurrentDeleteDelete` (its re-validation also catches it); a `delete_where` that read a file compaction removed loses `ConcurrentDeleteRead` (or `-Delete`). The loser's output is an orphan. A `Metadata` winner: `MetadataChanged` |
| Write amplification | An output under `small` is re-picked with the next small files: ~3 rewrites until it passes 16 MiB at ~6 MB per 10 min |
| `checkpoint()` | **The hook in `Table._commit` is removed** (`_checkpoint_at`, `INTERVAL` go). `checkpoint()` builds from a cold `load_snapshot(store, path)`, never the handle's cache, so a stale cache cannot be persisted: **closes D-029**. The commit-0 identity check stays (L-011) |
| Pinned reads | Checkpoints no longer sit at multiples of 10, so `_pinned` drops the `c1 = v - v % 10` probe (it would 404 and WARN `invalid` on almost every call) and always does 1 LIST, then anchors on the newest valid checkpoint <= v. `STALE = 100` becomes a literal |
| `vacuum(retention_ms=7 d, *, dry_run=False) -> list[(key, reason)]` | `cutoff = clock() - retention`; retention < 1 h raises `ValueError` before any LIST (covers a writer's put-to-commit gap and clock skew). LIST `data/` **first**, then the latest snapshot. Live: keep. Tombstoned: delete iff removal stamp < cutoff. Neither (orphan): delete iff `mtime_ms` < cutoff. LocalStore: `sweep_temp(cutoff, dry_run)` deletes `.lakelog-tmp` files with mtime < cutoff. Dry run returns the same list and deletes nothing. One log record: count and bytes per reason |

**Vacuum safety (invariant 7).** `scan(as_of=t)` for t >= cutoff sees live files plus files removed after t, whose tombstones are
newer than the cutoff, so kept; a file committed between the LIST and the load is live. A reader pinned before the cutoff may get
`NotFound` (Delta's contract). **Idempotent, concurrent:** decisions depend only on store state and the clock, deleting a missing
key is a no-op, new files are fresher than any cutoff, a second vacuum deletes a subset. **`_log/` is never vacuumed:** `open()` and
the identity check GET v0; `version_at`, `history()` and the equivalence job read 0..N; a pinned read below the oldest checkpoint
replays from 0; a missing commit is a hole that 03 turns into `CorruptTable`.

**Cadence and cold-load cost.** Ingest commits <= 6 per minute up to 50 events/s (T = 10 s; ~3.5 at 30 events/s, N = 500). The
commit path loses the hook's ~31% (D-032); warm handles (the ingest job) are unchanged. A cold latest load pays pointer +
checkpoint + commit + tail + 404, with tail = commits since the last maintain run. **Run maintain every 10 min:** tail
<= ~61, ~65 GETs, ~0.4 s on MinIO. It must run at least every ~16 min (`STALE` / 6) to stay off the re-anchor path. A dead
maintain degrades to exact-but-slow reads: 100 + 1 LIST + tail GETs and WARNING `pointer_stale` per cold load (03 section 5).
**Crashes:** after the compacted `put` -> an orphan (vacuum ages it; the next run re-picks); checkpoint parts but no pointer -> the
pointer lags (03 section 6); mid-vacuum -> the next run recomputes and finishes.

## 4. Data quality (T52): `make dq`

`jobs/dq.py` pins one snapshot S (version v) and prints one row per check (check, lakelog, DuckDB, source, verdict), plus a log record.

| # | Check | Fails when |
|---|---|---|
| C1 | `scan(version=v)` row count == DuckDB `count(*)` over S's live files (fetched with `store.get` into a temp dir, read by `read_parquet`) | Unequal |
| C2 | `count(DISTINCT meta.id)` == rows, on both engines; `meta.id IS NULL` count == 0 | Any duplicate or null id |
| C3 | The app's ingest commits (`history()` up to v) carry `Txn` versions 1..M with no gap or repeat, and `txns[app].version == M` | Gap or repeat |
| C4 | Per batch: rows in its `Add`s (`stats.num_records`) == `n - dup - drop` from its cursor; total rows == the sum over batches (in = published + rejected) | Any mismatch |
| C5 | Per `compact` commit: rows removed == rows added (from stats) | Unequal |

Exit 0 when all pass, 1 when any fails, 2 when there is no table. DuckDB reads by name: right for a never-renamed table (ingest
never renames). A `delete_where` fails C4 by design. `history()` reads every commit: ~65 s at 10k commits on MinIO, hourly is fine.

## 5. Operator surface

| Target | Runs | `ARGS=` flags (defaults) |
|---|---|---|
| `make ingest` | `uv run python -m jobs.ingest_wikimedia` | `--table data/wikimedia` (or `s3://bucket/prefix/table`, endpoint `LAKELOG_S3_ENDPOINT`), `--app-id wikimedia-recentchange`, `--source live\|fixture[:path]`, `--batch-events 500`, `--batch-seconds 10`, `--max-batches 0` (forever), `--since` (first run only), `--contact` |
| `make maintain` | `uv run python -m jobs.maintain` | `--table`, `--retention-hours 168`, `--small-mb 16`, `--target-mb 128`, `--dry-run` (changes nothing: lists picks and deletions) |
| `make dq` | `uv run python -m jobs.dq` | `--table`, `--app-id` |

No scheduler: the runbook gives `until make ingest; do sleep 5; done`, cron `*/10 * * * * make maintain` and `0 * * * * make dq`.
`jobs/common.py`: `open_table(uri)`, `setup_logging()` (one JSON line per record, the existing `extra={"lakelog": ...}` merged).
Exit codes: ingest 0 at fixture end or `--max-batches`, else 1; maintain 0 (a lost compaction is logged `conflict`), 1 if a step
raised anything else (later steps still run); dq as section 4.

## 6. Done-when and RED tests (hand-derived; fixture = 300 events, 300 distinct `meta.id`)

| Test | Expected | Gate |
|---|---|---|
| `test_clean_pseudonymises_drops_and_flattens`; `test_clean_is_idempotent_on_the_fixture` | Raw event with `user="Alice"`, comment, parsedcomment, `meta.dt="2026-12-09T19:08:51Z"` -> `user_hash == sha256("Alice")[:12]`, no `user`/comment keys, dt `...51.000Z`; canary and id-less events -> `None`. `clean(row) == row` for all 300 fixture rows, all cast to `SCHEMA` | check |
| `test_sse_resumes_with_last_event_id_and_user_agent` | Fake opener: `:ok`, 3 frames, EOF; the 2nd request sends `Last-Event-ID` = 3rd id and a UA starting `lakelog-ingest/` with the contact; a 400 raises | check |
| `test_batches_close_at_n_or_t`; `test_ingest_commits_one_txn_append_per_batch` | T = 10 s on a fake clock: 7 events then an 11 s gap -> a batch of 7. N = 50 over the fixture: log versions 1..6, `txns[app] == Txn(app, 6, '{"id":"299","n":50,"dup":0,"drop":0}')`, 300 rows | check |
| **`test_kill_and_restart_is_exactly_once[point, batch]`** (T50 done-when; 3 points x batches 1-6) | 300 rows, 300 distinct ids == the fixture's; `Txn` versions contiguous; sum of `n - dup - drop` == 300; sum of `dup` == 5 (0 when killed before batch 1's commit); 1 orphan for "after put", else 0 | check |
| `test_a_skipped_append_resumes_from_the_committed_cursor`; `test_redelivery_inside_and_across_batches_is_dropped` | A rival lands batch 4 (lines 150-199, cursor 199) just before the job claims its own batch 4 (150-189, closed by T): `append` -> `None`, the job resumes at 199; 300 distinct rows. Source `[a, b, a]`, then `[b, c]` -> rows a, b, c; `dup` 1 and 1 | check |
| `test_drop_breaker_and_schema_change_stop_ingest` | 100 events, 11 without `meta.id` -> raises, log unchanged; after `add_column` -> `SchemaMismatch`, exit 1 | check |
| `test_compaction_rewrites_small_files_with_stats` | 6 files -> 1 live, `data_change=False`; stats == `file_stats(scan())`; `meta.dt` min/max == min of mins / max of maxes; sorted scan unchanged | check |
| `test_compaction_and_ingest_commit_in_either_order` | Rival store lands an ingest append before the compaction claim, and the reverse: both commit, no `Conflict`, 2 live files | check |
| `test_compaction_loses_to_a_delete_of_a_picked_file`; `test_maintain_exits_zero_after_a_lost_conflict` | `ConcurrentDeleteDelete`; log holds the delete only; the output is an orphan; scan == rows after the delete. Through `maintain`: logged `conflict`, checkpoint and vacuum still run, exit 0 | check |
| `test_checkpoint_comes_from_a_cold_load` (D-029) | Handle A cached at v5; commits 3-5 replaced out of band with a new 3-6; `A.checkpoint()` == replay of the store's 0..6 (red today: A persists its mix) | check |
| `test_no_table_write_checkpoints`; `test_pinned_load_anchors_on_newest_checkpoint_below` | 25 appends: no `.checkpoint.parquet`, no pointer. Checkpoints at 7 and 23; `load_snapshot(20)`: 1 LIST, GETs ckpt 7 and commits 7-20; no WARNING | check |
| `test_vacuum_ages_tombstones_and_orphans` | Clock c shared by `MemoryStore(clock=c)` and the table; append f1 @1000, f2 @2000, compact @3000, orphan put @3500, retention 1 d (R). Now = 3000 + R - 1: nothing. Now = 3000 + R + 1: f1, f2. Now = 3500 + R + 1: + orphan. f3 never. Dry run lists and keeps; R < 1 h raises | check |
| `test_vacuum_keeps_every_file_visible_inside_retention`; `test_vacuum_sweeps_old_tmp_and_converges` | After vacuum, `scan(as_of=t)` for t = cutoff and every commit stamp t >= cutoff equals its pre-vacuum result. LocalStore: an old `.lakelog-tmp` file goes, a fresh one stays; two concurrent vacuums: no error, same final listing | check |
| `test_dq_passes_then_fails_on_planted_defects` | Fixture table: exit 0, rows 300/300/300; a duplicate row appended -> C2, exit 1; an ingest commit with `n=10` and 9 rows -> C4, exit 1 | check |
| `test_compaction_concurrent_with_ingest_on_minio` (T51 done-when) | 20 batches of 15 while maintain compacts 5 times: 0 `Conflict`, `txns[app].version == 20`, 300 distinct rows, live files < 20 | it |
| `test_ingest_kill_restart_and_vacuum_on_minio` | Kill after commit at batch 3: exactly-once as above; vacuum (retention 1 h, table clock at wall + 2 h) deletes the orphan (aged by `LastModified`), keeps live files; scan unchanged | it |
| Chaos (orchestrator, once: the commit path changed) | Scenarios gain a maintain actor (compact + checkpoint every ~2 s). **O8 adapted:** every listed checkpoint == the fold at its version; pinned load == fold at every 10th version; cold latest == fold. **O5:** a `compact` commit's rows added == rows removed (multiset); O6 treats it as a no-op | chaos |

Adapted: `test_checkpoint_write.py` hook tests collapse into `test_no_table_write_checkpoints`; `test_checkpoint_read.py` pinned cases
expect 1 LIST; the equivalence run, `tests/checkpoints.py` and `test_minio_checkpoints.py` call `checkpoint()` every 10 versions;
`test_checkpoint_codec.py` drops `INTERVAL == 10`.
Mutations (one per new suite): (1) skip the table probe -> the kill matrix finds duplicates; (2) vacuum ages tombstoned files by
`mtime_ms` -> the vacuum test deletes f1 at 3000 + R - 1; (3) dq C2 counts rows, not distinct ids -> the planted duplicate passes.

## 7. Forks, modules, open points

| Fork | Pick | Rejected, and why |
|---|---|---|
| Cross-batch dedupe | Table probe pruned by `meta.dt` (stateless, exact under any redelivery, ~2 GETs per batch) | Last batch's ids in memory or in the cursor: lost on restart, or exact only if W re-sends no more than the boundary millisecond (unverified) |
| Batch counts | In `Txn.cursor` JSON | Log lines only: not durable, so C4 could not reconcile |

| Module | Change | Lines *est.* |
|---|---|---|
| `table.py` | Hook and `_checkpoint_at` out; `checkpoint()` cold; `compact`, `vacuum` | +70 / -15 |
| `log.py`, `checkpoint.py` | `_pinned` LIST-anchor; `STALE = 100`; `INTERVAL` removed | -5 |
| `store.py` | `MemoryStore(clock=wall_ms)` (promised in 01-log, not built); `LocalStore.sweep_temp(before_ms, dry_run)` | +15 |
| `jobs/` (new, outside the library); `Makefile`, `pyproject.toml` | `common.py` ~30, `ingest_wikimedia.py` ~150, `maintain.py` ~40, `dq.py` ~70; targets `ingest`, `maintain`, `dq`; mypy `files` and isort first-party gain `jobs` | ~300 |

Arrows (no cycles): `jobs.* -> jobs.common -> lakelog.table, lakelog.store`; `jobs.dq -> jobs.ingest_wikimedia` (cursor parse),
`duckdb` (dev group, run through `uv`); `lakelog.table -> lakelog.store` (adds `LocalStore` for the sweep). `lakelog` never imports
`jobs`. **Open:** tombstones never leave the snapshot and `_log/` keeps every checkpoint, so at ~8k tombstones a day each
checkpoint grows ~0.3 MB a day and `_log/` ~1 GB a day by day 30 (*estimate*). Trigger: maintain logs checkpoint `bytes`; past 8 MB,
add tombstone expiry in `replay` (Delta drops tombstones older than retention from checkpoints) plus checkpoint cleanup, as a design
change of its own.
