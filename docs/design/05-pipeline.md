# 05. The real pipeline: ingest, maintain, data quality (M5 design gate)

Status: **approved (review folded in)** (2026-12-10). Author: `data-architect` (T50; T51 + T60 as one `maintain` unit, PLAN 10;
T52). Reviewer: Fable 5.2, one round, APPROVE WITH CHANGES: 1 blocking, 4 should-fix, 5 nits, all applied
([review](../evidence/m5/review-design-fable.md), probes in [`review-probes/`](../evidence/m5/review-probes/); Review log below).
Builds on [01-log](01-log.md) (crash table: orphans, `.lakelog-tmp`; `ObjectInfo.mtime_ms` is storage time), [02](02-concurrency.md)
(R1-R3, section 5's skip), [03](03-checkpoints.md) (`STALE`, re-anchor), [04](04-schema-stats.md) (stats; `meta.dt` compares as a
string), D-022 E / L-002 (`Txn.version` = the job's batch counter, never `meta.offset`), D-032 (ADR-003 option B; closes D-029).
Card **W** ([eventstreams](../sources/wikimedia-eventstreams.md), resume rule corrected by this review). Numbers are *estimates*
at 6.5 ms per MinIO request (03) unless marked *measured*. Out: partitioning (stats prune on `wiki` and `meta.dt`), a scheduler,
`cli.py`.

## 1. Dataset contract

| Item | Decision |
|---|---|
| Grain, key, writers | One row per recentchange event, key `meta.id` (W: "Unique ID of this event"), append-only. Written by `jobs/ingest_wikimedia.py`, one live instance per `app_id` (a twin's same-version append skips, 02 section 5; its second skip in one life raises `ConcurrentTransaction`, exit 2); `maintain` only rewrites |
| Promise | No duplicate `meta.id`; no gap after the committed cursor while the cursor is inside the stream's history (~9 days, *measured*) and a late event trails by less than the lookback L (section 2); past either, ingest stops with `source_gap`. Rows visible <= T + one commit after arrival (~10-20 s); dq C6 flags a stale table |
| Personal data | `user` -> `user_hash` = sha256(user)[:12] (pseudonymous, grouping only); `comment`, `parsedcomment` dropped (data-source.md) |

Schema = the fixture's (created on first run, `Table.create(SCHEMA)`; any later schema change stops ingest with `SchemaMismatch`, 04):

| Column | Arrow type | Null | From the raw event |
|---|---|---|---|
| `meta` | struct{`id` string, `dt` string, `offset` int64, `partition` int64} | `meta`, `id`, `dt`: **not null** | `dt` normalised to `YYYY-MM-DDTHH:MM:SS.mmmZ` (24 chars, so 04's string bounds stay ordered); `offset` is informational (L-002) |
| `id`, `namespace`, `timestamp` | int64 | yes | rcid, namespace, unix seconds |
| `type`, `title`, `wiki`, `server_name`; `bot`, `minor` | string; bool | yes | as is; `minor` is null for non-edits |
| `length`, `revision` | struct{`old` int64, `new` int64} | yes | `ev.get(k) or {}`, flattened to old/new |
| `user_hash`, `_cursor` | string | yes | hash above; the SSE `id:` line that delivered the event (kept because the fixture has it; `FixtureSource` reads it as the id) |

## 2. Ingest job (T50)

| Part | Decision |
|---|---|
| Source | `Source` protocol: `events(cursor: str \| None) -> Iterator[tuple[str, dict]]` (SSE id, raw event). **`SseSource`**: urllib GET of `/v2/stream/recentchange`, `urlopen(timeout=60)`, `Accept: text/event-stream`, `User-Agent: lakelog-ingest/0.1 (<contact>) python-urllib/3.12` (`--contact` or `LAKELOG_CONTACT`, required for live: W Etiquette). Every resume (restart and in-process reconnect) sends `Last-Event-ID` = the id with L ms (`--lookback-ms 5000`) subtracted from each `timestamp` entry; `since` only on a first run. Parses `id:` and `data:`, skips `:` comments and `event:`. EOF (W: 15-min cut), a read timeout, a connection error or a 429: reconnect with the newest id seen per (topic, partition), backoff 1 s doubling to 60 s; any other 4xx raises `SourceRefused`. **Gap check**, on every resume: if the first event with a parsable `meta.dt` is more than 1 h after the id's newest timestamp (the stream head; one DC may sit quiet for hours), one WARNING `source_gap` with both timestamps, then `SourceGap` unless `--accept-gap`. **`FixtureSource(path, lookback_ms)`**: id = the line's `_cursor`; a resume from id c restarts at the first line whose `meta.dt` >= c's newest timestamp - L (the measured server rule, below) |
| Clean | `clean(raw, sse_id) -> row \| None`: drop canaries (`meta.domain == "canary"`), events without `meta.id`, with an unparsable or out-of-range `meta.dt`, a data frame too deep to parse, or with a value of the wrong type (dropped, counted `drop`; deterministic, so never retried: streaming rule 5). Idempotent: a row already clean (has `user_hash`, no `user`) passes unchanged, so the fixture source reuses it |
| Batch | Closes at `N = 500` consumed events or `T = 10 s` after its first event (injected monotonic clock); a source that ends (fixture) flushes the rest. No events, no commit |
| Dedupe | **Inside the batch:** keep the first copy per `meta.id`. **Against the table:** `scan(filter=[("meta.dt", ">=", min batch dt), ("meta.id", "in", batch ids)])`; hits are dropped. A re-sent event carries the same `meta.dt`, so its first copy is always in range; stats pruning reads only the files whose `meta.dt` max reaches the batch (usually 1-2 GETs). Both count as `dup` |
| Breaker | `drop > 10%` of a batch with `n >= 100` raises `DropBreaker` before the commit (a schema break, not bad rows: streaming rule 6) |
| Commit | One `append(rows, Txn(app_id, version, cursor))` per batch, even with 0 rows left (the cursor and counts still move). `version = txns[app].version + 1` (first batch 1). `cursor = {"id": <last SSE id>, "n": consumed, "dup": d, "drop": r}` (compact JSON); the id keeps the newest timestamp per (topic, partition) over the committed id and every id in the batch (`advance_cursor`), so re-sent events never move any DC's cursor back |
| Start = resume | Open the table (create on `NotFound`); `txns.get(app)` -> (version, cursor); the source resumes from `cursor["id"]`. **`append` returning `None`** (02 section 5: a late PUT of an earlier cut landed) takes the same path: re-read `txns[app]`, resume. **Exit 2** (stop, call a human: the same input fails again) on `SourceRefused`, `DropBreaker`, `SchemaMismatch`, `SourceGap`, `Conflict` (a twin: one late PUT of a dead life explains one skip per life, a second skip does not); any other exception exits 1 and the supervisor loop restarts (crash-only, no in-process retry) |

**A resume skips; it does not re-deliver (*measured*, W corrected).** The SSE id is the delivering event's Kafka timestamp + 1 ms
(278 of 300 fixture rows: `meta.dt` + 1), and the server resumes at the first event with a timestamp >= it. A same-millisecond
sibling after the cut, or a late event (72 of 2,500 live, up to 686 ms late), is never sent, and nothing before the cut is: 8 of
8 live cuts after the first of two same-id events lost the sibling; on the fixture, 17 of 299 cuts lose 19 events at L = 0 and
none at 1 ms or 1 s ([sim](../evidence/m5/fold-fixture-resume-sim.txt)). Two live trials still lost one event at 1 ms, so L is in
seconds: 1 s and 5 s lost 0 of 200 in 3 trials each and re-send ~20 and ~120 events per resume, which the table probe drops. A
cursor older than the history (20, 45 and 400 days) resumes silently at the oldest retained event with HTTP 200: hence the gap check.

**Exactly-once, by kill point** (batch n; "ack" = the job's in-memory advance and log record):

| Killed | Durable state | Restart does | Rows |
|---|---|---|---|
| Before the data `put` | Log at n-1 | Resume from c(n-1) - L as batch n | The lookback (`meta.dt` >= c(n-1) - L) is re-sent: dropped by the table probe |
| After the `put`, before the claim | + orphan `data/<uuid>` | Same; vacuum ages the orphan (section 3) | Same |
| After the commit, before the ack | Log at n, `Txn(app, n, c(n))` | Resume from c(n) - L as batch n+1 | Same |
| PUT landed after a restart cut batch n differently | Log at n | `append` -> `None`; resume from the table's c(n) | 02 section 5 case |

**No gap:** the cursor moves only inside the commit that holds its rows, and every resume starts L before it, so a sibling or an
event less than L late is re-sent, not skipped; a cursor past the history stops on `source_gap`. **No duplicate:** a row is written
only if its `meta.id` is absent from the batch and from every committed row with `meta.dt` at or above it; one instance per `app_id`
means no other writer adds those ids meanwhile (`maintain` preserves rows). Logged per batch on `lakelog.ingest`: app_id, batch,
version, n, dup, drop, rows, probe_files, lag_ms (`now - max meta.dt`), outcome.

## 3. maintain unit (T51 + T60): compact, then checkpoint, then vacuum

`jobs/maintain.py` builds the store, runs the three steps once and exits; each step is a `Table` method so it can use `_read`/`_write`.

| Step | Decision |
|---|---|
| `compact(small=16 MiB, target=128 MiB) -> Version \| None` | Pick live files with `size < small`, ordered by `meta.dt` min from `Add.stats` (path breaks ties; uuid paths are random in time, so a backlog would mix its whole range into every output), until their sum reaches `target`; fewer than 2: no commit. Read each by `_read` (projects old files to the current schema), concat, `_write` (stats from the written table, invariant 6). One commit: `Remove(p, data_change=False)` per pick + `Add(new, data_change=False)`, `operation="compact"`, `read_files = picks`, no predicate (R3) |
| vs ingest | No conflict in either order: compaction as loser vs added files is "—" (R3; 02's Delta card: "COMPACTION vs INSERT Cannot conflict"); ingest as loser vs removed files is "—" (R1/R2, it read nothing). Prototyped on the real commit code: 300 rows, 300 distinct ids ([proto](../evidence/m5/review-probes/proto_compact.out)) |
| vs a delete or a second compaction of a picked file | Compaction loses `ConcurrentDeleteDelete` (its re-validation also catches it); a `delete_where` that read a file compaction removed loses `ConcurrentDeleteRead` (or `-Delete`). The loser's output is an orphan. A `Metadata` winner: `MetadataChanged` |
| Write amplification | An output under `small` is re-picked with the next small files: ~3 rewrites until it passes 16 MiB at ~6 MB per 10 min |
| `checkpoint()` | **The hook in `Table._commit` is removed** (`_checkpoint_at`, `INTERVAL` go). `checkpoint()` builds from a cold `load_snapshot(store, path)`, never the handle's cache, so a stale cache cannot be persisted: **closes D-029**. Skips when the pointer already equals that version. The commit-0 identity check stays (L-011) |
| Pinned reads | Checkpoints no longer sit at multiples of 10, so `_pinned` drops the `c1 = v - v % 10` probe. It GETs the pointer first: pointed c <= v and v - c < `STALE` -> anchor on c, no LIST (recent versions and the dq pin). Otherwise 1 LIST of `_log/` (keys / 1000 requests: ~61k keys, 62 calls on day 7; 260k on day 30) and anchor on the newest valid checkpoint <= v; an invalid pointed checkpoint falls back to the LIST. `STALE = 100` becomes a literal |
| `vacuum(retention_ms=7 d, *, dry_run=False) -> list[(key, reason)]` | `cutoff = clock() - retention`; retention < 1 h raises `ValueError` before any LIST (covers a writer's put-to-commit gap and clock skew). LIST `data/` **first**, then a cold `load_snapshot(store, path)` like `checkpoint()`. Live: keep. Tombstoned: delete iff removal stamp < cutoff. Neither (orphan): delete iff `mtime_ms` < cutoff. Dry run returns the same list and deletes nothing. One log record: count and bytes per reason. `jobs/maintain.py` then calls `LocalStore.sweep_temp(cutoff, dry_run)` (deletes `.lakelog-tmp` files with mtime < cutoff) when the store it built is a `LocalStore` |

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
| C1 | `scan(version=v)` row count == DuckDB `count(*)` over S's live files (fetched once with `store.get` into a temp dir, read by `read_parquet`) == the sum of `stats.num_records` over S's live files | Unequal (a file rewritten or truncated out of band fails here without `--source fixture`) |
| C2 | `count(DISTINCT meta.id)` == rows, on both engines; `meta.id IS NULL` count == 0. With `--source fixture[:path]` the source column is the fixture's 300 ids and the table's id set must equal it | Any duplicate or null id; an id set other than the fixture's |
| C3 | The app's ingest commits (`history()` up to v) carry `Txn` versions 1..M with no gap or repeat, and `txns[app].version == M` | Gap or repeat |
| C4 | Per batch: rows in its `Add`s (`stats.num_records`) == `n - dup - drop` from its cursor; total rows == the sum over batches (in = published + rejected) | Any mismatch |
| C5 | Per `compact` commit: rows removed == rows added (from stats) | Unequal |
| C6 | Freshness: now - timestamp of the app's newest ingest commit <= `--max-lag-s` (0 turns it off, as the fixture run does) | A dead or hung ingest |

Exit 0 when all pass, 1 when any fails, 2 only on a bad `--source` or `--table` or when `Table.open` raises `NotFound` (a later `NotFound`, such as a live file
vacuumed by mistake, is a failed check). `make` turns any failing recipe into 2 ([measured](../evidence/m5/fold-make-exit-code.txt)),
so anything that branches on the code calls the module. DuckDB reads by name: right for a never-renamed table (ingest never
renames). A `delete_where` fails C4 by design. **Bound:** `history()` reads every commit (~65 s at 10k commits = 28 h of ingest
on MinIO) and C1 downloads every live file, so dq is sized for runs of hours to a few days; past that, window C3-C5 to the commits
since the last checkpoint (not built).

## 5. Operator surface

| Target | Runs | `ARGS=` flags (defaults) |
|---|---|---|
| `make ingest` | `uv run python -m jobs.ingest_wikimedia` | `--table data/wikimedia` (or `s3://bucket/prefix/table`, endpoint `LAKELOG_S3_ENDPOINT`), `--app-id wikimedia-recentchange`, `--source live\|fixture[:path]`, `--batch-events 500`, `--batch-seconds 10`, `--max-batches 0` (forever), `--since` (first run only), `--lookback-ms 5000`, `--accept-gap`, `--contact` |
| `make maintain` | `uv run python -m jobs.maintain` | `--table`, `--retention-hours 168`, `--dry-run` (changes nothing: lists picks and deletions); `small` and `target` stay method defaults |
| `make dq` | `uv run python -m jobs.dq` | `--table`, `--app-id`, `--max-lag-s 900`, `--source live\|fixture[:path]` |

No scheduler. Runbook: `while uv run python -m jobs.ingest_wikimedia $ARGS; [ $? -eq 1 ]; do sleep 5; done` (restarts on 1 only;
exit 2 stops the loop instead of reconnecting to Wikimedia every 5 s), cron `*/10 * * * * make maintain` and `0 * * * * make dq`.
`jobs/common.py`: `store_at(uri)`, `setup_logging()` (one JSON line per record, the existing `extra={"lakelog": ...}` merged).
Exit codes: ingest 0 at fixture end or `--max-batches`, 2 on a stop (section 2), else 1; maintain 0 (a lost compaction is logged
`conflict`), 1 if a step raised anything else (later steps still run); dq as section 4.

## 6. Done-when and RED tests (hand-derived; fixture = 300 events, 300 distinct `meta.id`)

| Test | Expected | Gate |
|---|---|---|
| `test_clean_pseudonymises_drops_and_flattens`; `test_clean_is_idempotent_on_the_fixture` | Raw event with `user="Alice"`, comment, parsedcomment, `meta.dt="2026-12-09T19:08:51Z"` -> `user_hash == sha256("Alice")[:12]`, no `user`/comment keys, dt `...51.000Z`; canary and id-less events -> `None`. `clean(row) == row` for all 300 fixture rows, all cast to `SCHEMA` | check |
| `test_sse_resumes_with_a_lookback_and_user_agent`; `test_sse_stops_on_refusal_and_gap` | Fake opener: `:ok`, 3 frames, EOF; the 2nd request sends `Last-Event-ID` = the 3rd id with each `timestamp` minus L, and a UA starting `lakelog-ingest/` with the contact; a read timeout reconnects like EOF; a 429 backs off and reconnects. A 400 raises `SourceRefused`; a first event 2 h after the cursor raises `SourceGap` (passes with `accept_gap`) | check |
| `test_batches_close_at_n_or_t`; `test_ingest_commits_one_txn_append_per_batch` | T = 10 s on a fake clock: 7 events then an 11 s gap -> a batch of 7. N = 50 over the fixture: log versions 1..6, `txns[app].version == 6`, its cursor `{"id": <line 299's _cursor>, "n": 50, "dup": 0, "drop": 0}`, 300 rows | check |
| **`test_kill_and_restart_is_exactly_once[point, batch]`** (T50 done-when; 3 points x batches 1-6; L = 1000 ms, since 5 s re-sends most of the 5.7 s fixture) | 300 rows, 300 distinct ids == the fixture's; `Txn` versions contiguous; sum of `n - dup - drop` == 300; sum of `dup` == the lines the rule re-sends at that cut (0 when killed before batch 1's commit); 1 orphan for "after put", else 0 | check |
| `test_a_skipped_append_resumes_from_the_committed_cursor`; `test_redelivery_inside_and_across_batches_is_dropped` | A rival lands batch 4 (lines 150-199, cursor = line 199's id) just before the job claims its own batch 4 (150-189, closed by T): `append` -> `None`, the job resumes from line 199's id by the rule; 300 distinct rows. Source `[a, b, a]`, then `[b, c]` -> rows a, b, c; `dup` 1 and 1 | check |
| `test_drop_breaker_and_schema_change_stop_ingest` | 100 events, 11 without `meta.id` -> `DropBreaker`, exit 2, log unchanged; after `add_column` -> `SchemaMismatch`, exit 2 | check |
| `test_compaction_rewrites_small_files_with_stats` | 6 files -> 1 live, `data_change=False`; stats == `file_stats(scan())`; `meta.dt` min/max == min of mins / max of maxes; sorted scan unchanged; with `target` reached after 3 files, the 3 earliest by `meta.dt` min are picked | check |
| `test_compaction_and_ingest_commit_in_either_order` | Rival store lands an ingest append before the compaction claim, and the reverse: both commit, no `Conflict`, 2 live files | check |
| `test_compaction_loses_to_a_delete_of_a_picked_file`; `test_maintain_exits_zero_after_a_lost_conflict` | `ConcurrentDeleteDelete`; log holds the delete only; the output is an orphan; scan == rows after the delete. Through `maintain`: logged `conflict`, checkpoint and vacuum still run, exit 0 | check |
| `test_checkpoint_comes_from_a_cold_load` (D-029) | Handle A cached at v5; commits 3-5 replaced out of band with a new 3-6; `A.checkpoint()` == replay of the store's 0..6 (red today: A persists its mix); a second call writes nothing | check |
| `test_no_table_write_checkpoints`; `test_pinned_load_anchors_on_newest_checkpoint_below` | 25 appends: no `.checkpoint.parquet`, no pointer. Checkpoints at 7 and 23, pointer 23: `load_snapshot(25)`: 0 LIST, GETs pointer, ckpt 23, commits 23-25; `load_snapshot(20)`: 1 LIST, GETs ckpt 7 and commits 7-20; no WARNING | check |
| `test_vacuum_ages_tombstones_and_orphans` | Clock c shared by `MemoryStore(clock=c)` and the table; append f1 @1000, f2 @2000, compact @3000, orphan put @3500, retention 1 d (R). Now = 3000 + R - 1: nothing. Now = 3000 + R + 1: f1, f2. Now = 3500 + R + 1: + orphan. f3 never. Dry run lists and keeps; R < 1 h raises | check |
| `test_vacuum_keeps_every_file_visible_inside_retention`; `test_vacuum_sweeps_old_tmp_and_converges` | After vacuum, `scan(as_of=t)` for t = cutoff and every commit stamp t >= cutoff equals its pre-vacuum result. LocalStore through `maintain`: an old `.lakelog-tmp` file goes, a fresh one stays; two concurrent vacuums: no error, same final listing | check |
| `test_dq_passes_then_fails_on_planted_defects` | Fixture table, `--source fixture --max-lag-s 0`: exit 0, rows 300/300/300; a duplicate row appended -> C2, exit 1; an ingest commit with `n=10` and 9 rows -> C4, exit 1; one fixture id deleted -> C2, exit 1; `--max-lag-s 60` with now = newest ingest commit + 61 s -> C6, exit 1; no table -> exit 2 | check |
| `test_compaction_concurrent_with_ingest_on_minio` (T51 done-when) | 20 batches of 15 while maintain compacts 5 times: 0 `Conflict`, `txns[app].version == 20`, 300 distinct rows, live files < 20 | it |
| `test_ingest_kill_restart_and_vacuum_on_minio` | Kill after commit at batch 3: exactly-once as above; vacuum (retention 1 h, table clock at wall + 2 h) deletes the orphan (aged by `LastModified`), keeps live files; scan unchanged | it |
| Chaos (orchestrator, once: the commit path changed) | Scenarios gain a maintain actor (compact + checkpoint every ~2 s). **O8 adapted:** every listed checkpoint == the fold at its version; pinned load == fold at every 10th version; cold latest == fold. **O5:** a `compact` commit's rows added == rows removed (multiset); O6 treats it as a no-op | chaos |

Adapted: `test_checkpoint_write.py` hook tests collapse into `test_no_table_write_checkpoints`; `test_checkpoint_read.py` pinned cases
expect 0 LIST within `STALE` above the pointer, else 1 LIST; the equivalence run, `tests/checkpoints.py` and
`test_minio_checkpoints.py` call `checkpoint()` every 10 versions; `test_checkpoint_codec.py` drops `INTERVAL == 10`.
Mutations: (1) L = 0 (send the stored id unchanged) -> the kill matrix finds fewer than 300 distinct ids; (2) skip the table probe
-> duplicates; (3) vacuum ages tombstoned files by `mtime_ms` -> the vacuum test deletes f1 at 3000 + R - 1; (4) dq C2 counts rows,
not distinct ids -> the planted duplicate passes; (5) drop C6 -> the stale table exits 0.

## 7. Forks, modules, open points

| Fork | Pick | Rejected, and why |
|---|---|---|
| Cross-batch dedupe | Table probe pruned by `meta.dt` (stateless, exact under any re-send, ~2 GETs per batch) | Last batch's ids in memory or in the cursor: lost on restart, and the lookback re-sends up to ~120 events, more than one batch boundary |
| Batch counts | In `Txn.cursor` JSON | Log lines only: not durable, so C4 could not reconcile |

| Module | Change | Lines *est.* |
|---|---|---|
| `table.py` | Hook and `_checkpoint_at` out; `checkpoint()` cold; `compact`, `vacuum` | +70 / -15 |
| `log.py`, `checkpoint.py` | `_pinned` pointer-then-LIST anchor; `STALE = 100`; `INTERVAL` removed | +5 |
| `store.py` | `MemoryStore(clock=wall_ms)` (promised in 01-log, not built); `LocalStore.sweep_temp(before_ms, dry_run)` | +15 |
| `jobs/` (new, outside the library); `Makefile`, `pyproject.toml` | `common.py` ~30, `ingest_wikimedia.py` ~170, `maintain.py` ~40, `dq.py` ~80; targets `ingest`, `maintain`, `dq`; mypy `files` and isort first-party gain `jobs` | ~320 |

Arrows (no cycles): `jobs.* -> jobs.common -> lakelog.table, lakelog.store`; `jobs.dq -> jobs.ingest_wikimedia` (cursor parse),
`duckdb` (dev group, run through `uv`). `lakelog` never imports `jobs`. **Open:** tombstones never leave the snapshot and `_log/`
keeps every checkpoint, so at ~8k tombstones a day each checkpoint grows ~0.3 MB a day and `_log/` ~1 GB a day by day 30
(*estimate*). Trigger: maintain logs checkpoint `bytes`; past 8 MB, add tombstone expiry in `replay` (Delta drops tombstones older
than retention from checkpoints) plus checkpoint cleanup, as a design change of its own.

## Review log (Fable 5.2, 2026-12-10)

All findings applied: the blocking resume gap (lookback L = 5 s, `FixtureSource` on the measured rule, mutation 1, W card
corrected), `source_gap`, exit 2 plus `timeout=60`, C6 and `NotFound` -> 2 only at open, pointer-first pinned reads, and the five
nits. Re-checked before folding, piped from the real commands: the fixture sim reproduces 17 of 299 cuts losing 19 events at L = 0
([sim](../evidence/m5/fold-fixture-resume-sim.txt)); the id equals `meta.dt` + 1 ms for 278 of 300 fixture rows, not 286 of 286 (in 22
late rows the id's timestamp is 18-299 ms above `meta.dt`, [checks](../evidence/m5/fold-fixture-checks.txt)), which only strengthens the lookback.
**One adjustment:** the runbook loop calls the module, not `make ingest`, because make exits 2 for any failing recipe
([measured](../evidence/m5/fold-make-exit-code.txt)) and would turn every crash into a stop. L = 5 s, not 1 s: 7x the largest
measured lateness, for ~120 re-sent events per resume. Kill matrix at L = 1 s so resumes stay partial on the 5.7 s fixture.
