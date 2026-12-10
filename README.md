# lakelog: a lakehouse table format from scratch

[![ci](https://github.com/DhanushAnegondi/lakehouse-from-scratch/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/DhanushAnegondi/lakehouse-from-scratch/actions/workflows/ci.yml)

`lakelog` is a small Python library that turns a folder of Parquet files on object storage into a table. Each commit is
one JSON file in `_log/`, and the store's put-if-absent picks the one writer that gets each version. Readers replay the
log, or a Parquet checkpoint plus the tail of the log, into an immutable snapshot. On top of that it has optimistic
concurrency with conflict checks, time travel by version and by timestamp, schema evolution by field id, per-file
stats that prune scans, compaction and a retention-gated vacuum.

A real pipeline writes into it. `jobs/ingest_wikimedia.py` reads the Wikimedia `recentchange` stream (server-sent
events) and commits each micro-batch together with its resume cursor. `jobs/maintain.py` compacts, checkpoints and
vacuums. `jobs/dq.py` reconciles the table against DuckDB and the ingest cursors.

It follows the DE Proving Ground spec de-01 ("a mini Delta/Iceberg in Python"), cut down as described in
[PLAN.md](PLAN.md). It is knowingly not Delta-compatible, because the wire keys are snake_case
([D-021](ledger/decisions.md)).

## Caveats

- **"S3" means MinIO in local Docker, not AWS S3.** Every S3 number below was measured against the `pgsty/minio`
  image on the same machine as the client ([bench/results.json](bench/results.json), `meta.s3_backend`). No run has
  touched AWS.
- **One spec target is missed.** "Every blind append succeeds within 5 attempts" fails at 8 and 16 saturated writers.
  In the final benchmark run (MinIO, 50 appends per writer), the worst commit took 7 and 11 attempts
  ([bench/results.json](bench/results.json), `conflict_rate`). Two earlier runs reached 13 and 15
  ([D-035](ledger/decisions.md)), and the M2 spike at 16 writers x 500 appends reached 26
  ([s3_16x500_probe.txt](docs/evidence/m2/s3_16x500_probe.txt)). The cause is structural ([Limits](#limits)).
- **An append without a `Txn` is at-least-once.** If a commit PUT fails in a way that reaches the caller (for example
  the connection drops after the PUT landed), and the caller retries, the rows can land twice. Pass a
  `Txn(app_id, version)` for an idempotent append. The ingest job always does ([D-034](ledger/decisions.md),
  [chaos report](docs/evidence/m6/chaos-report.md), mode 7). The double landing is derived from the code path of
  `commit()`. No test demonstrates it. Mode 7 tests the `Txn` case.
- **Gate results are local runs.** Every number in this README comes from a local run piped to a file under
  [docs/evidence/](docs/evidence/). CI ([ci.yml](.github/workflows/ci.yml)) runs on each push to `main`. Its current
  result is the badge above.

## Demo

`make demo` walks the table API in eight steps on a temporary LocalStore. This is the captured run, verbatim
([docs/evidence/m7/demo-local.txt](docs/evidence/m7/demo-local.txt)):

```text
rev d60599a (m7-readme, working tree with demo/), 2026-12-10T18:11:36Z
$ make demo
uv run python -m demo.table_demo 
store: LocalStore at /tmp/lakelog-demo-p6y1nm09
1. create + append: v0, then v1..v3, 3 files
2. race: A took v4 mid-commit; B lost the claim, retried, landed v5 (attempts [1, 2])
3. conflict: both deleted id 10; A won v6, B got ConcurrentDeleteDelete and committed nothing
4. time travel: v3 has 9 rows by version, 9 by timestamp; now 14
5. evolve: columns ['id', 'town', 'score']; a pre-evolution row still reads: [{'id': 20, 'town': 'Oslo', 'score': None}]
6. scan id >= 100: 1 row, read 1 of 6 files
7. checkpoint v9: cold load read 13 log objects before, 5 after (v9, 6 files)
8. vacuum (clock +2h, retention 1h): dry run found 2, deleted 2; 6 live files, 15 rows intact
```

`make up` then `make demo ARGS=--s3` runs the same eight steps on MinIO and prints the same eight lines
([docs/evidence/m7/demo-minio.txt](docs/evidence/m7/demo-minio.txt)). The script is
[demo/table_demo.py](demo/table_demo.py), and [tests/test_demo.py](tests/test_demo.py) is its smoke test.

### The table API from Python

This script creates a table, appends with and without a `Txn`, deletes, scans with a filter, and reads version 1 by
version and by timestamp. The script and its output are captured in
[docs/evidence/m7/api-snippet.txt](docs/evidence/m7/api-snippet.txt).

```python
import tempfile
from pathlib import Path

import pyarrow as pa

from lakelog.actions import Txn
from lakelog.store import LocalStore
from lakelog.table import Table

store = LocalStore(Path(tempfile.mkdtemp()))
t = Table.create(store, "cities", pa.schema([("id", pa.int64()), ("city", pa.string())]))
v1 = t.append(pa.table({"id": [1, 2, 3], "city": ["Oslo", "Pune", "Lima"]}))
batch = pa.table({"id": [4], "city": ["Kyiv"]})
print("txn append:", t.append(batch, Txn("loader", 1)), "rerun:", t.append(batch, Txn("loader", 1)))
print("delete id 2:", t.delete_where([("id", "==", 2)]))
print("scan id >= 3:", t.scan(filter=[("id", ">=", 3)]).to_pylist())
stamp = t.snapshot(v1).timestamp_ms
print("v1 rows by version:", t.scan(v1).num_rows, "by timestamp:", t.scan(as_of=stamp).num_rows)
```

```text
txn append: 2 rerun: None
delete id 2: 3
scan id >= 3: [{'id': 3, 'city': 'Lima'}, {'id': 4, 'city': 'Kyiv'}]
v1 rows by version: 3 by timestamp: 3
```

The rerun of a committed `Txn` commits nothing and returns `None`.

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/figures/stack/architecture-dark.png">
  <img alt="As-built stack: Wikimedia sources feed the jobs (ingest, maintain, dq with DuckDB), which call the lakelog Table API over store.py, backed by local disk or MinIO; a tests, bench and CI tier below; a Not built box lists CI run on GitHub, tombstone expiry, partitioning, scheduler and group commit" src="docs/figures/stack/architecture.png">
</picture>

The as-built stack. Jobs sit outside the library, and `lakelog` never imports `jobs`. Checked against the code in the
[figure audit](docs/evidence/m7/figures-audit.md).

| Module | Lines | Owns |
|---|---|---|
| [`actions.py`](src/lakelog/actions.py) | 326 | Frozen action records and the JSON-lines wire format, with strict decode |
| [`store.py`](src/lakelog/store.py) | 215 | `ObjectStore` protocol and three adapters: `MemoryStore`, `LocalStore`, `S3Store` |
| [`replay.py`](src/lakelog/replay.py) | 73 | The fold from commits to a `Snapshot` |
| [`log.py`](src/lakelog/log.py) | 223 | Commit I/O, snapshot loads, `as_of` search, checkpoint reads |
| [`commit.py`](src/lakelog/commit.py) | 163 | The optimistic commit loop: claim, catch up, conflict check, rebase, retry |
| [`conflict.py`](src/lakelog/conflict.py) | 51 | The conflict rules per isolation level |
| [`checkpoint.py`](src/lakelog/checkpoint.py) | 118 | Checkpoint Parquet codec (pure, no I/O) |
| [`stats.py`](src/lakelog/stats.py) | 161 | Per-file stats keyed by field id, and `may_match` for pruning |
| [`table.py`](src/lakelog/table.py) | 370 | `Table`: the one public entry point |
| [`errors.py`](src/lakelog/errors.py) | 41 | `Conflict`, `VersionExists`, `CorruptTable` and the other errors |

Line counts are `wc -l src/lakelog/*.py` at this commit.

## Data

The table holds edits from the Wikimedia [EventStreams](https://stream.wikimedia.org/?doc) `recentchange` stream, one
row per event ([source card](docs/sources/wikimedia-eventstreams.md)).

| Input | What it is |
|---|---|
| Live | Server-sent events from `stream.wikimedia.org/v2/stream/recentchange`, read with a descriptive User-Agent |
| Fixture | [tests/fixtures/recentchange.jsonl](tests/fixtures/recentchange.jsonl): 300 real events captured once, so tests and `make ingest ARGS="--source fixture"` need no network |

Table schema ([jobs/ingest_wikimedia.py](jobs/ingest_wikimedia.py), `SCHEMA`):

| Column | Type | Note |
|---|---|---|
| `meta` | struct `id` string, `dt` string, `offset` int64, `partition` int64 | `meta.id` is the dedupe key; `meta.dt` is normalised to UTC |
| `id`, `type`, `namespace`, `title`, `wiki`, `server_name` | int64 / string | As sent by Wikimedia |
| `bot`, `minor` | bool | |
| `length`, `revision` | struct `old`, `new` int64 | |
| `timestamp` | int64 | Event time, epoch seconds |
| `user_hash` | string | First 12 hex chars of SHA-256 of the user name. The name itself is never stored |
| `_cursor` | string | The SSE event id the row came from; the resume cursor is committed with the rows |

Cleaning, per event: canary events are dropped. An event whose values do not fit the schema is dropped and counted;
more than 10% of a batch of 100 or more dropped stops the job. Each batch is deduped on
`meta.id`, within the batch and against rows already in the table (a stats-pruned scan from the batch's earliest
`meta.dt`). That catches the events a restart re-reads through its 5 s lookback ([D-033](ledger/decisions.md)). A live
run of 12 batches of 67 events landed 469 rows with 469 distinct `meta.id`, 335 duplicates removed and 0 dropped ([live-ingest.txt](docs/evidence/m5/live-ingest.txt)).

## How it works, in figures

![Two writers race for version N+1; put_if_absent lets exactly one create succeed, and the loser checks its own commit, backs off, catches up, checks Txn and conflicts, then rebases or raises](docs/figures/commit-protocol.png)

The commit protocol. `put_if_absent` picks the winner, and the loser rebases or raises `Conflict`.

![Conflict matrix: rows are what the winning commit did, columns are the loser's isolation level; a blind append only loses to Protocol, Metadata and Txn changes](docs/figures/conflict-matrix.png)

The conflict rules. A blind append loses only to a Protocol, Metadata or same-app Txn change.

![Commits v0 to v10 fold in order into a snapshot with live files, tombstones, metadata and txns; commits above the pinned version are never read](docs/figures/log-replay.png)

Replay. A snapshot is a fold of the commits up to one version, and the commits above it are never read.

![Full replay reads every commit; with a checkpoint the reader reads the pointer, the checkpoint and only the tail; the maintain job writes the Parquet first, then the pointer](docs/figures/checkpoint.png)

Checkpoints. With a current checkpoint, a cold load reads the pointer, that checkpoint and the tail, not the whole
log. With no valid checkpoint it replays from v0.

![Time travel by timestamp: a binary search over commit stamps finds the last version stamped at or before as_of; stamps are max of the clock and the previous stamp plus one](docs/figures/time-travel.png)

Time travel. `as_of=t` picks the last commit stamped at or before `t`, and stamps never go backward.

![The pipeline: ingest batches, cleans and dedupes events and appends them with a Txn cursor in the same commit; maintain compacts, checkpoints and vacuums; dq reconciles six checks](docs/figures/pipeline.png)

The pipeline. Rows and the resume cursor land in one commit, so a restart re-reads at most the lookback.

## Spec targets and measured results

Hardware: 8-core AMD EPYC, 15.62 GiB RAM, ext4, Python 3.12.3, pyarrow 26.0.1, at load average 6.01 when the run
started ([bench/results.json](bench/results.json), `meta`). The load came from a remote-desktop streamer outside the
project ([bench.txt](docs/evidence/m6/bench.txt)). Method and definitions are in [bench/README.md](bench/README.md);
the verdicts are in [docs/evidence/m6/slo.md](docs/evidence/m6/slo.md).

| Spec target | Measured | Verdict | Source |
|---|---|---|---|
| Uncontended commit p99 < 300 ms on S3 | MinIO p99 24.434 ms, median 15.46 ms, n = 500 appends of 10 rows | pass (MinIO, not AWS) | [results.json](bench/results.json) `commit_latency.s3` |
| Snapshot load at 10k commits < 2 s with a checkpoint | MinIO median 176.907 ms, LocalStore 60.853 ms, 54 GETs and 0 LIST each. Without a checkpoint: 21,324 ms and 731 ms, 10,003 GETs and 1 LIST | pass | [results.json](bench/results.json) `snapshot_load` |
| 0 lost or duplicated commits with 16 concurrent writers | 16 writers x 500 appends on LocalStore and MinIO, with a compactor running: 8,000 acked appends, every version once. Part of `make chaos`: 35 passed | pass | [chaos.txt](docs/evidence/m6/chaos.txt), [test](tests/chaos/test_concurrent_writers.py) |
| Every blind append succeeds within 5 attempts | MinIO, 50 appends per writer: 0 failed commits at every writer count. Max attempts: 1, 3, 5, 7, 11 at 1, 2, 4, 8, 16 writers. Within 5: 393 of 400 at 8 writers, 747 of 800 at 16. Earlier runs reached 13 and 15 | **miss at 8 and 16 writers** | [results.json](bench/results.json) `conflict_rate.s3`, [D-035](ledger/decisions.md) |
| Checkpoint vs full replay mismatch 0 in every CI run | `make equivalence` at M7: 12 passed. At M3, a checkpoint mutation that drops tombstones was caught. Chaos oracle O8 checks every checkpoint in every chaos run | pass locally; the CI job has not run on GitHub | [m7/equivalence.txt](docs/evidence/m7/equivalence.txt), [m3/ckpt-equivalence.txt](docs/evidence/m3/ckpt-equivalence.txt), [chaos report](docs/evidence/m6/chaos-report.md) |

Two notes on these numbers:

- The snapshot-load and checkpoint benchmarks use a synthetic 10,000-commit log with no data files, so only `_log/`
  is read ([bench/README.md](bench/README.md)).
- The conflict benchmark is a closed loop: Python threads, no think time, one `Table` handle each. Python threads share
  the GIL, so at high writer counts it partly measures the client ([bench/README.md](bench/README.md)).

## Failure modes, and the test that proves each one

The spec names five failure modes. The suite adds two more: a writer killed during its commit PUT, and a connection
dropped during it. Every scenario ends with a model checker over the final log (oracle O1-O8). Result, from the run
after the last change to the fault tests: 29 passed in 30.08 s on LocalStore and MinIO
([fix-neon-faults.txt](docs/evidence/m6/fix-neon-faults.txt)). 10 of 10 deliberate bugs were caught
([chaos report](docs/evidence/m6/chaos-report.md), [mutants.txt](docs/evidence/m6/mutants.txt)).

All tests are in [tests/chaos/test_faults.py](tests/chaos/test_faults.py).

| # | Fault injected | What must hold | Test |
|---|---|---|---|
| 1 | 16 writers read v0, then all release their PUT of v1 at once | One PUT wins, 15 get HTTP 412; each loser checks the winner, rebases and lands; v1..v16 each acked once | `test_mode_1_sixteen_writers_released_on_one_version_one_put_wins_and_fifteen_get_412_then_land_later` |
| 2 | A writer SIGKILLs itself right after its Parquet upload | The log does not move and no reader sees the file; vacuum keeps the orphan 1 min before the 1 h retention and deletes it 1 min after | `test_mode_2_a_writer_sigkilled_after_its_parquet_upload_leaves_an_orphan_no_reader_sees_until_vacuum` |
| 3 | A rival deletes the same file between the second job's read and its commit | The second job raises `Conflict("ConcurrentDeleteDelete")` after exactly one claim | `test_mode_3_the_second_of_two_jobs_removing_one_file_fails_delete_delete_after_a_single_claim` |
| 4 | The checkpointer is SIGKILLed before, during (LocalStore only) and after the checkpoint PUT, before the pointer moves | Readers stay on the previous checkpoint and equal a replay from v0; the next checkpoint moves the pointer | `test_mode_4_a_checkpointer_sigkilled_before_the_pointer_moves_leaves_readers_on_the_previous_checkpoint` |
| 5 | Writers whose clock is 10 min behind, alone and racing 8 writers | Late commits are stamped previous + 1 ms; stamps strictly increase and `as_of` stays monotonic | `test_mode_5_a_writer_ten_minutes_behind_is_stamped_previous_plus_1_ms_and_as_of_stays_monotonic`, `test_mode_5_racing_writers_half_of_them_ten_minutes_behind_keep_stamps_strictly_increasing` |
| 6 | A writer SIGKILLed before, during (LocalStore only) and after its commit PUT; on MinIO also killed while it waits for the response | Rows land at most once; a rerun of the same `Txn` makes them land exactly once | `test_mode_6_a_writer_sigkilled_around_its_commit_put_commits_at_most_once_and_its_rerun_makes_it_once`, `test_mode_6_a_writer_sigkilled_while_minio_answers_its_commit_put_has_committed_and_its_rerun_skips` |
| 7 | The commit PUT lands but the client sees 412 or a dropped connection; a real TCP proxy cuts the connection to MinIO | `commit()` recognises its own write by `commit_id`; with a `Txn`, the rerun skips or commits; always one commit | `test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit`, `test_mode_7_a_commit_put_whose_error_reaches_the_caller_is_committed_once_by_the_rerun_of_its_txn`, `test_mode_7_a_connection_dropped_on_the_commit_put_to_minio_still_ends_in_exactly_one_commit` |

The deviations from the spec's wording are listed in the [chaos report](docs/evidence/m6/chaos-report.md). For example,
mode 5 injects a `clock` callable instead of using libfaketime.

## Why the results can be trusted

- **Tests came first, and were seen failing.** Milestones M1 to M5 saved the RED run before the code existed, then the GREEN
  run (for example [m5/red.txt](docs/evidence/m5/red.txt) and [m5/green.txt](docs/evidence/m5/green.txt)).
- **Every suite was checked by breaking the code on purpose.** Examples: the chaos suite caught 10 of 10 mutants
  ([chaos report](docs/evidence/m6/chaos-report.md)); the M5 fix rounds caught 16 of 16 and 17 of 17
  ([fix-mutation.txt](docs/evidence/m5/fix-mutation.txt), [fix-neon-mutation.txt](docs/evidence/m5/fix-neon-mutation.txt)).
  When a mutant survived, a test was added ([E-008](ledger/errors.md)).
- **A model checker checks every chaos run.** It keeps its own serial model of the final log and checks unique
  versions, every acked add present and no double remove (O1-O7). It shares two pieces with the library. It reads
  commits through lakelog's decoder, and O8 compares checkpoints and loads against `lakelog.replay`. A bug in either
  would sit on both sides of a check ([tests/chaos/oracle.py](tests/chaos/oracle.py)).
- **The platform premise was tested before the format was written.** The first integration test proves MinIO answers
  412 to `If-None-Match: *` ([test](tests/integration/test_minio_conditional_put.py), [G-001](ledger/good-choices.md)).
- **Reviewers from two vendors.** Gemini 4 Neon reviewed the code of every milestone. A Claude model (Opus or Fable)
  reviewed the design of M1 to M5. They found different bugs ([L-005](ledger/lessons.md)). Every verdict is filed:

  | Milestone | Reviews |
  |---|---|
  | M1 log and replay | [design, Neon](docs/evidence/m1/review-design-neon.md), [design, Opus](docs/evidence/m1/review-design-opus.md), [code, Neon round 1: REJECT](docs/evidence/m1/review-code-neon.md), [code, Neon round 2: APPROVE](docs/evidence/m1/review-code-neon-2.md), [code, Opus](docs/evidence/m1/review-code-opus.md) |
  | M2 concurrency | [design, Fable](docs/evidence/m2/review-design-fable.md), [design, Opus](docs/evidence/m2/review-design-opus.md), [code, Neon](docs/evidence/m2/review-code-neon.md) |
  | M3 checkpoints | [design, Fable](docs/evidence/m3/review-design-fable.md), [design, Opus](docs/evidence/m3/review-design-opus.md), [code, Neon](docs/evidence/m3/review-code-neon.md) |
  | M4 schema and stats | [design, Fable](docs/evidence/m4/review-design-fable.md), [code, Neon](docs/evidence/m4/review-code-neon.md) |
  | M5 pipeline | [design, Fable](docs/evidence/m5/review-design-fable.md), [code, Neon](docs/evidence/m5/review-code-neon.md) |
  | M6 chaos and bench | [code, Neon](docs/evidence/m6/review-code-neon.md) |
  | M7 final panel | [README fact-check, Fable: FAIL, 2 blocking](docs/evidence/m7/review-final-fable.md), [code, Opus](docs/evidence/m7/review-final-opus.md), [system, Neon](docs/evidence/m7/review-final-neon.md); every finding fixed or listed, code fixes test-first ([red](docs/evidence/m7/fix-final-red.txt), [green](docs/evidence/m7/fix-final-green.txt)) |

- **Evidence is piped from the command, never typed.** A typed evidence file was caught once and regenerated
  ([L-012](ledger/lessons.md)). Since [L-015](ledger/lessons.md), the integration, chaos and benchmark captures
  record their git revision and load average before they measure anything. The M7 demo and `make check` captures
  record the revision only.
- **Mistakes are written down.** [ledger/errors.md](ledger/errors.md) has every error with its root cause and the check
  that now catches it; [ledger/lessons.md](ledger/lessons.md) has the patterns behind them.

## Design, with numbers

The design docs are [01 log](docs/design/01-log.md), [02 concurrency](docs/design/02-concurrency.md),
[03 checkpoints](docs/design/03-checkpoints.md), [04 schema and stats](docs/design/04-schema-stats.md) and
[05 pipeline](docs/design/05-pipeline.md). Each decision is in [ledger/decisions.md](ledger/decisions.md). The main
choices and the numbers behind them:

| Choice | Evidence | Source |
|---|---|---|
| One JSON commit per version, plus Parquet checkpoints, not a manifest tree (ADR-001) | A cold load at 10,000 commits on MinIO reads 54 objects in 177 ms with a checkpoint, and 10,003 objects in 21.3 s without | [results.json](bench/results.json), [D-013](ledger/decisions.md) |
| Put-if-absent on the commit file, then rebase, not a lease object or a lock table (ADR-002) | Both rejected options still need the conditional PUT for fencing, and both add a liveness hazard. In the M2 spike at 16 writers x 500 commits on MinIO, the commit loop averaged 2.84 attempts, max 26, at 15 commits/s | [02 section 9](docs/design/02-concurrency.md), [s3_16x500_probe.txt](docs/evidence/m2/s3_16x500_probe.txt) |
| Find new versions by GET until 404, never by LIST | In a design-review prototype on LocalStore, a directory LIST (readdir) taken while a writer published commits in order showed version k+1 without k in 564 of 813 lists | [E-011](ledger/errors.md), [D-025](ledger/decisions.md) |
| Retry with full jitter, base 10 ms, cap 1 s, at most 100 attempts | 100 is about 4 times the M2 spike's worst case of 26. A backoff sweep at 16 writers lowered the mean attempts, not the max | [results.json](bench/results.json) `method.retry_policy`, [D-025](ledger/decisions.md), [retry-sweep.txt](docs/evidence/m6/retry-sweep.txt) |
| Checkpoints written by the maintain job, not by every 10th commit | With stats on every file, the commit-path hook cost 28% of commit latency on MinIO at 10k files, and about 31% with the hook's two GETs (about 13 ms, from the M3 measure), over the 25% trigger. Measured at load average 5.6 to 6.6. At 10,000 commits on MinIO, a steady-state checkpoint costs a median 234 ms and a first one 20.7 s (LocalStore: 98 ms and 879 ms) | [m4/perf.txt](docs/evidence/m4/perf.txt), [results.json](bench/results.json) `checkpoint_cost`, [D-032](ledger/decisions.md), [D-036](ledger/decisions.md) |
| Per-file stats prune scans, instead of partition folders | On a table clustered by `meta.dt`, a range filter read 3 of 100 files and returned the same rows as DuckDB. `wiki` is skewed: commonswiki is 196 of 300 fixture events | [m4/pruning.txt](docs/evidence/m4/pruning.txt), [D-019](ledger/decisions.md) |
| Schema evolution and stats keyed by field id | A rename keeps the id, so old files still read. Demo step 5 reads a row written before the schema changed | [04](docs/design/04-schema-stats.md), [D-031](ledger/decisions.md), [demo](docs/evidence/m7/demo-local.txt) |
| `Txn.version` is the job's own batch counter, not Wikimedia's `meta.offset` | `meta.offset` goes backward in the fixture (from 6652847045 on line 145 to 2230017768 on line 146), so keying on it would skip new batches | [01 section 2](docs/design/01-log.md), [L-002](ledger/lessons.md) |
| Commit stamp is `max(clock(), previous + 1)` | A writer 10 min behind is stamped previous + 1 ms, so `as_of` stays monotonic (chaos mode 5) | [chaos report](docs/evidence/m6/chaos-report.md) |

## Operations

There is no scheduler. The three jobs are plain modules with `make` wrappers. Flags and defaults are in
[05 section 5](docs/design/05-pipeline.md).

| Job | Command | Does |
|---|---|---|
| Ingest | `make ingest ARGS="--source live --contact <you>"` | Reads the stream in batches of 500 events or 10 s, cleans, dedupes by `meta.id`, and appends each batch with `Txn(app_id, n, cursor)` |
| Maintain | `make maintain` | Compact, then checkpoint, then vacuum. Run it every 10 minutes |
| Data quality | `make dq` | Pins one version and runs checks C1-C6 against DuckDB and the ingest cursors |

### Exit codes

The jobs are crash-only. They do not retry a failure in-process. They exit, and the supervisor loop or a human decides
what happens next.

| Job | 0 | 1 | 2 |
|---|---|---|---|
| Ingest | Fixture end or `--max-batches` reached | Any unexpected error. **Restart it.** | Stop and page a human: bad arguments, HTTP 4xx other than 429, more than 10% of a batch of 100+ dropped, schema mismatch, a source gap over 1 h, any `Conflict` from the append (for example `MetadataChanged` from a rival), or a second skipped append in one process life (a twin writer) |
| Maintain | Done, including a compaction that lost a conflict (logged, the next run re-picks) | A step raised, and the later steps still ran. Or `Table.open` failed, and no step ran | Only the argument parser's usage error |
| DQ | All checks pass | Any check fails | Bad `--source` or `--table`, or no table at open |

Source: [05 sections 2, 4 and 5](docs/design/05-pipeline.md), [jobs/ingest_wikimedia.py](jobs/ingest_wikimedia.py),
[jobs/maintain.py](jobs/maintain.py), [jobs/dq.py](jobs/dq.py).

### Runbook

```bash
# Ingest: restart on exit 1 only. Exit 2 stops the loop instead of reconnecting to Wikimedia every 5 s.
while uv run python -m jobs.ingest_wikimedia $ARGS; [ $? -eq 1 ]; do sleep 5; done

# cron starts in $HOME with a minimal PATH: cd to the repository and pass an absolute --table.
PATH=/home/you/.local/bin:/usr/local/bin:/usr/bin:/bin
*/10 * * * * cd /abs/path/to/lakehouse-from-scratch && make maintain ARGS="--table /abs/path/to/data/wikimedia"
0 * * * *    cd /abs/path/to/lakehouse-from-scratch && make dq ARGS="--table /abs/path/to/data/wikimedia"
```

- `uv` must be on cron's `PATH`, or `make` finds no `uv` and the job never runs. The `PATH=` line above is an example.
  Put the directory that `command -v uv` prints in it.

- Call the module in the loop, not `make ingest`. `make` turns any failing recipe into exit 2
  ([fold-make-exit-code.txt](docs/evidence/m5/fold-make-exit-code.txt)), so every crash would look like a stop.
- Run maintain at least every 16 minutes at the ingest's commit rate. Past 100 commits since the last checkpoint, every
  cold load pays a LIST of `_log/` plus the tail and logs `pointer_stale` ([05 section 3](docs/design/05-pipeline.md)).
- Before restoring `_log/` from a backup, stop every writer, and open fresh handles after the restore
  ([D-029](ledger/decisions.md)).
- Every job logs one JSON line per event to stderr. A commit line carries `attempts`, `conflict` and `elapsed_ms`; an
  ingest line carries `n`, `dup`, `drop`, `rows` and `lag_ms` ([jobs/common.py](jobs/common.py),
  [live-ingest.txt](docs/evidence/m5/live-ingest.txt)).

### Maintain, in order

| Step | Rule |
|---|---|
| 1. Compact | Live files under 16 MiB, oldest `meta.dt` first, up to 128 MiB, rewritten as one file with `data_change=False`. It never conflicts with ingest appends |
| 2. Checkpoint | Built from a cold load of the head, never from a cached handle. Parquet first, then the `_last_checkpoint` pointer. Skipped when the pointed checkpoint is current and valid |
| 3. Vacuum | Retention 168 h, floor 1 h. Deletes tombstoned files by removal stamp and orphans by storage mtime. `_log/` is never vacuumed |

Source: [05 section 3](docs/design/05-pipeline.md), [jobs/maintain.py](jobs/maintain.py).

### Data-quality checks

| Check | Fails when |
|---|---|
| C1 | Row count differs between the lakelog scan, DuckDB over the same files, and the sum of `num_records` in the stats |
| C2 | A `meta.id` is duplicate or null on either engine |
| C3 | The ingest `Txn` versions have a gap or repeat |
| C4 | For a batch, rows written differ from `n - dup - drop` in its cursor |
| C5 | A compaction changed the row count |
| C6 | The newest ingest commit is older than `--max-lag-s` (default 900) |

Source: [05 section 4](docs/design/05-pipeline.md), [jobs/dq.py](jobs/dq.py).

A captured fixture run with a kill and restart, then maintain, then dq, passes C1-C5 with 300 rows on both engines.
C6 is off for a fixture run ([m5/e2e.txt](docs/evidence/m5/e2e.txt)). That capture is from M5, before two later
changes to `jobs/dq.py`, so its C1 cell prints `300` where the current code prints `300/300`. A live run on the real
stream was stopped cleanly, restarted, SIGKILLed and resumed. It ended with 12 contiguous `Txn` versions, 469 rows,
469 distinct `meta.id` and 0 orphans ([live-ingest.txt](docs/evidence/m5/live-ingest.txt)). What those restarts show,
and what they do not, is in the postmortem below.

## Postmortem: the stream resume skipped events

This break was caught at the design review of the ingest job, before the job was built, so no shipped table lost data.
The facts are from [D-033](ledger/decisions.md), [G-008](ledger/good-choices.md), the
[review](docs/evidence/m5/review-design-fable.md) and its [probe outputs](docs/evidence/m5/review-probes/).

**What we assumed.** The Wikimedia source card and the first pipeline design said a resume with `Last-Event-ID` may
re-deliver events. The plan was to dedupe the repeats on `meta.id`. The fixture source in the tests modelled only
re-delivery.

**What the stream does.** The reviewer (Fable 5.2) ran probes against the live stream on 2026-12-10 and found the
opposite.

- The SSE id is the delivering event's Kafka timestamp + 1 ms. In the fixture, 278 of 300 ids equal `meta.dt` + 1 ms
  ([fold-fixture-checks.txt](docs/evidence/m5/fold-fixture-checks.txt)).
- On resume, the server starts at the first event with a timestamp at or above that id. An event after the cut that
  shares the cut event's millisecond, or arrives late, is never sent, and nothing before the cut is sent again.
- In the filed probe outputs, every cut placed right after the first of two same-id events lost events and re-sent
  nothing. That is 10 of 10: 4 in [sse_probe.out](docs/evidence/m5/review-probes/sse_probe.out), and 3 each at rewind
  0 ms in [sse_probe2.out](docs/evidence/m5/review-probes/sse_probe2.out) and
  [sse_probe3.out](docs/evidence/m5/review-probes/sse_probe3.out). The review and D-033 report 8 of 8 for
  `sse_probe.out` and `sse_probe3.out`, which hold 7.
- 72 of 2,500 live events arrived behind an earlier event, up to 686 ms late
  ([sse_probe4.out](docs/evidence/m5/review-probes/sse_probe4.out)).
- On the committed fixture under the same rule, 17 of 299 cut points lose 19 events
  ([fold-fixture-resume-sim.txt](docs/evidence/m5/fold-fixture-resume-sim.txt)).

**Impact if it had shipped.** Every kill and restart, and every reconnect after the server's 15-minute cut, is a cut
point. The reviewer estimated a loss of about one event a day or more. No check would have seen it. The kill-and-restart
tests stayed green because the fixture source re-delivered, and dq checks C1-C5 passed because `n` counts only the
events the job received ([review](docs/evidence/m5/review-design-fable.md)).

**Root cause.** The design trusted the source card's reading of the documentation over the source's behaviour. The
test double encoded the same assumption, so the tests could not disagree with the design.

**Fix.** Every resume, on restart and on reconnect, rewinds each timestamp in the stored id by a lookback L before it
sends `Last-Event-ID`. Dedupe then drops the repeats. The first copy wins inside a batch, and a table probe
(`scan(filter=[meta.dt >= min, meta.id in ids])`) covers repeats across batches. L is 5,000 ms:

| Rewind | Result | Source |
|---|---|---|
| 0 ms | Fixture: 17 of 299 cuts lose events | [fold-fixture-resume-sim.txt](docs/evidence/m5/fold-fixture-resume-sim.txt) |
| 1 ms | Fixture: 0 of 299 cuts lose events. Live: the review reports that 2 of 12 trials still lost one event, not diagnosed. The filed outputs hold 13 trials at 1 ms (3, 3 and 7), and both losses are in `sse_probe2.out` | [fold-fixture-resume-sim.txt](docs/evidence/m5/fold-fixture-resume-sim.txt), [review](docs/evidence/m5/review-design-fable.md), [sse_probe2.out](docs/evidence/m5/review-probes/sse_probe2.out), [sse_probe3.out](docs/evidence/m5/review-probes/sse_probe3.out), [sse_probe4.out](docs/evidence/m5/review-probes/sse_probe4.out) |
| 1 s and 5 s | Live: 0 of 200 lost in 3 trials each, with about 20 and 120 events re-sent per resume | [review](docs/evidence/m5/review-design-fable.md), [sse_probe3.out](docs/evidence/m5/review-probes/sse_probe3.out) |

5 s is about 7 times the largest lateness measured (686 ms). The fixture source now models the measured server rule,
and the source card is corrected ([wikimedia-eventstreams.md](docs/sources/wikimedia-eventstreams.md)).

**Found with it.** The same probes showed that a `Last-Event-ID` 20, 45 or 400 days old resumes silently at the oldest
retained event, about 9 days back ([sse_probe2.out](docs/evidence/m5/review-probes/sse_probe2.out)). The review
reports that the server answered HTTP 200 with no error ([review](docs/evidence/m5/review-design-fable.md)). The job now
stops with exit 2 when a data centre's first event after a resume is more than 1 h past the newest cursor stamp
(checked per data centre since the final review). The code review later found that
repeated short disconnects walked the id back by one lookback each time; that is fixed and its mutant is caught
([review-code-neon.md](docs/evidence/m5/review-code-neon.md), [fix-neon-mutation.txt](docs/evidence/m5/fix-neon-mutation.txt)).

**Verified after the build.** The live run in [live-ingest.txt](docs/evidence/m5/live-ingest.txt) ran three processes
on one table.

1. The first committed batches 1 to 3 and stopped cleanly at `--max-batches 3`.
2. The second restarted after that clean exit. Its first batch re-read 50 events and dropped them as duplicates.
   Over batches 4 to 7 it dropped 201 re-read events in all. A SIGKILL ended it after batch 10.
3. The third resumed after the SIGKILL. Both of its batches, 134 events, were duplicates and were dropped. It stopped
   at `--max-batches 2` before any new event arrived.

The table ended with 469 rows and 469 distinct ids. The run confirms dedupe across a clean restart and a SIGKILL. It
does not show that the events after the kill point arrive. A resume that runs past the lookback would show that.

**Gap.** The design lists a mutation that sets L to 0 and expects the kill-and-restart test to fail. No captured run of
that mutation is filed in [docs/evidence/m5/](docs/evidence/m5/).

**Lesson.** Measure the live source before trusting its documentation, and make the test double model the measured
behaviour ([G-008](ledger/good-choices.md)).

## Limits

- **Retry tail under saturation.** A put-if-absent log grants one winner per version and has no queue, so a loser can
  keep losing. Sweeping the backoff at 16 writers moved the mean from 2.9 to 2.309 attempts, but the max stayed at 8 to
  10 ([retry-sweep.txt](docs/evidence/m6/retry-sweep.txt), [D-035](ledger/decisions.md)). Delta and Iceberg behave the
  same way. The fix is fewer writers per table or group commit, not a looser target.
- **At-least-once without a `Txn`.** See [Caveats](#caveats). Re-reading the log
  for the `commit_id` after an error would only move the unknown window, not close it ([D-034](ledger/decisions.md)).
- **Tombstones never expire.** Each checkpoint grows by an estimated 0.3 MB a day. The trigger to design expiry is a
  checkpoint over 8 MB ([D-033](ledger/decisions.md)).
- **`_log/` is never trimmed.** A pinned read of a version below the pointer, or 100 or more versions above it, pays a
  paginated LIST of `_log/` ([05 section 3](docs/design/05-pipeline.md), `_pinned` in
  [log.py](src/lakelog/log.py)).
- **Time travel reaches back only as far as the vacuum retention** (168 h in `make maintain`). Vacuum deletes the
  data files that older versions still list, so a scan of such a version raises `NotFound` naming the first deleted
  file ([final review](docs/evidence/m7/review-final-opus.md), S1).
- **dq is sized for hours to a few days of data.** It reads every commit and downloads every live file
  ([05 section 4](docs/design/05-pipeline.md)).

### Not built

| Item | Status |
|---|---|
| Partitioning | Stats pruning instead ([D-019](ledger/decisions.md)) |
| Tombstone expiry and checkpoint cleanup | Open, with a trigger ([D-033](ledger/decisions.md)) |
| Group commit | Stretch ([D-035](ledger/decisions.md)) |
| Catalog CAS backend (Postgres) | Stretch S1 ([D-003](ledger/decisions.md), [PLAN.md](PLAN.md) section 5) |
| A run on AWS S3 | Stretch S2 ([PLAN.md](PLAN.md) section 5) |
| A scheduler | Out of scope; cron lines above ([05](docs/design/05-pipeline.md)) |
| A `lakelog` CLI | Out of scope for M5 ([05](docs/design/05-pipeline.md)) |

## Run it

Prerequisites: [uv](https://docs.astral.sh/uv/) (developed on 0.12.0), which installs Python 3.12 from
`.python-version`. Docker runs MinIO for the S3 path; the LocalStore path needs no Docker.

```bash
git clone https://github.com/DhanushAnegondi/lakehouse-from-scratch
cd lakehouse-from-scratch
make setup                 # uv sync --locked, then install the pre-commit hooks
make demo                  # the eight-step demo on a temp LocalStore
make up                    # MinIO in Docker, waits for health
make demo ARGS=--s3        # the same demo on MinIO
make ingest ARGS="--source fixture --table data/wikimedia"   # the 300-event fixture, no network
make maintain ARGS="--table data/wikimedia"
make dq ARGS="--table data/wikimedia --source fixture --max-lag-s 0"
make down                  # stops MinIO and removes its volume
```

A live ingest needs `--source live --contact <your contact>`, because Wikimedia asks for a descriptive User-Agent.

For a table on MinIO, the jobs take `--table s3://bucket/prefix/table`. They use boto3's default credentials and do
not create the bucket ([jobs/common.py](jobs/common.py)). Set the MinIO endpoint and credentials, and create the bucket
once:

```bash
export LAKELOG_S3_ENDPOINT=http://localhost:9000 AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
uv run python -c "import boto3, os; boto3.client('s3', endpoint_url=os.environ['LAKELOG_S3_ENDPOINT']).create_bucket(Bucket='lakelog')"
make ingest ARGS="--source fixture --table s3://lakelog/tables/wikimedia"
```

## Tests and checks

| Command | Runs | Last captured result |
|---|---|---|
| `make check` | ruff, ruff format check, mypy `--strict`, pytest without integration and chaos | 1094 passed, 71 deselected ([check.txt](docs/evidence/m7/check.txt)) |
| `make it` | Integration tests against MinIO (`make up` first) | 36 passed ([it.txt](docs/evidence/m6/it.txt)) |
| `make chaos` | 16 x 500 writer races and the fault scenarios, LocalStore and MinIO | 35 passed in 18 min after the final code fixes ([chaos.txt](docs/evidence/m7/chaos.txt)); 35 in 17 min at M6 ([chaos.txt](docs/evidence/m6/chaos.txt)) |
| `make equivalence` | Checkpoint N equals replay of 0..N | 12 passed ([equivalence.txt](docs/evidence/m7/equivalence.txt)) |
| `make bench` | The four benchmarks, writes `bench/results.json` | Full run in 8 min 39 s ([bench.txt](docs/evidence/m6/bench.txt)) |

Each capture's first line names the git revision it ran at. `make it`, `make chaos` and `make bench` were captured
during M6, before the demo and its smoke test existed. `make check` and `make equivalence` were captured during M7, and
the `make check` count includes the demo smoke test. The pre-commit hook runs
`make check` before each commit and push ([.pre-commit-config.yaml](.pre-commit-config.yaml)). The CI workflow runs
`make check`, then `make it` and `make equivalence` in parallel, with actions pinned to commit SHAs
([ci.yml](.github/workflows/ci.yml), [D-012](ledger/decisions.md)).

## How it was built

Claude Code agents built it in milestones M0 to M7. Milestones M1 to M5 each had a design doc, tests first, the build
and a review. M6 had tests, the build and a review. The plan and the process are in [PLAN.md](PLAN.md). The agent
skills and models are listed in [docs/tooling.md](docs/tooling.md). The project memory is in [ledger/](ledger/):
[decisions](ledger/decisions.md), [errors](ledger/errors.md), [lessons](ledger/lessons.md) and
[good choices](ledger/good-choices.md).

Each milestone was built on its own branch and merged to `main` with `--no-ff`, so each merge commit on `main` marks
one milestone. Every branch is on GitHub.

| Milestone | Merge | Branch commits | What landed | `make check` / `make it` at merge |
|---|---|---|---|---|
| M0 | `6afaeca` (first commit) | | Scaffold, plan, ledger, CI | |
| M1 | `7101b61` | 9 | Actions, stores, replay, snapshot, append and scan | 242 / 30 |
| M2 | `f8eed99` | 5 | `put_if_absent` on S3, conflict rules, retry with rebase, `Txn` | 511 / 31 |
| M3 | `261150c` | 13 | Time travel by timestamp, Parquet checkpoints | 673 / 33 |
| M4 | `247c98e` | 7 | Schema evolution by field id, file stats, scan pruning | 948 / 34 |
| M5 | `ed00f60` | 7 | Ingest, maintain and dq jobs | 1043 / 36 |
| M6 | `d60599a` | 8 | 29 fault scenarios, benchmarks against the spec SLOs | 1077 / 36 |
| M7 | `7023354` | 5 | README, figures, demo, final review fixes | 1094 / 36 |

## Repository layout

| Path | What it holds |
|---|---|
| `src/lakelog/` | The library |
| `jobs/` | Ingest, maintain and dq jobs; `common.py` builds the store and the JSON logger |
| `demo/` | `make demo` |
| `bench/` | `run.py`, its README and `results.json` |
| `tests/` | Unit, property (Hypothesis), contract, integration and chaos tests; `fixtures/recentchange.jsonl` is the 300-event fixture |
| `docs/design/` | The five design docs |
| `docs/evidence/` | Captured output per milestone: RED and GREEN runs, mutations, reviews, chaos, perf |
| `docs/figures/` | The figures above and their HTML sources |
| `docs/sources/` | Source cards: S3 and MinIO conditional writes, Delta protocol, Wikimedia EventStreams, Parquet stats |
| `ledger/` | Decisions, errors, lessons, good choices, session logs |
| `.github/workflows/` | CI |
