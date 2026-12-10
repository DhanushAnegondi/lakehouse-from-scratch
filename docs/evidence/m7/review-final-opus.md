# Final review, whole project (Opus)

- Rev: `4e8a5d8` on `m7-readme`. Trace: M7/T75-opus. Reviewer role: `uni-core/code-reviewer`, with the ponytail-audit and
  ponytail-review lenses.
- Scope: `src/lakelog/*.py`, `jobs/*.py`, `bench/run.py`, `demo/table_demo.py`, read in full against `README.md`,
  `ledger/STATE.md` and `ledger/decisions.md`. Tests were read only where they back a claim.
- Gate, run by the reviewer at this rev: `make check` passed with 1078 passed and 71 deselected in 133 s. That matches the
  README's row for `make check`.
- Assumed load: one ingest process per `app_id`, maintain every 10 min, dq hourly. Up to 16 concurrent writers for the
  library, as the chaos suite assumes.

## Verdict: APPROVE WITH CHANGES

I found no defect that loses or corrupts data, and no place where the README claims something the code does not do.
These held up under the interleavings I traced:

- **Commit protocol.** I traced put-if-absent, then the `commit_id` self-check, catch-up, Txn skip, conflict check and
  rebase. The interleavings were: a lost 412 ack, a botocore retry of our own landed PUT, a 409
  `ConditionalRequestConflict` retry, a rival at v+1 to v+k, and a late PUT from a dead life. Each one ends in exactly one
  commit, or in a typed `Conflict`.
- **Conflict matrix** (`conflict.check`). These pairs are classified correctly: a blind append against Protocol,
  Metadata, same-app Txn and compaction; a delete under both isolation levels against an append, a compaction and another
  delete; a compaction against a delete, a rename and another compaction. Compaction never conflicts with ingest, as the
  README says.
- **Stamps and time travel.** `max(clock, read.ts + 1)` targets `read.version + 1`, so stamps strictly increase.
  `version_at` keeps `ts(lo) <= as_of < ts(hi)`. Every `as_of` answer is final.
- **Checkpoints.** The Parquet is written before the pointer. On read, the header is cross-checked against commit N's
  stamp and `commit_id`. Every invalid case falls back to an older checkpoint or a replay. `Table.checkpoint()` builds
  from a cold load and checks the `table_id`.
- **Vacuum.** It LISTs `data/` before the cold load. Live files are never deleted, even when the load returns a
  `tail_cut` snapshot behind the head. A file committed after that snapshot was PUT moments before its commit, so its
  mtime keeps it. The only remaining hazard is clock skew larger than the retention, which the 1 h floor is documented
  to cover.
- **Ingest exactly-once.** Rows and the cursor land in one commit. Dedupe works inside a batch and, through the table
  probe, across batches. The "second skip means a twin" rule holds, because a SIGKILLed life can leave at most one PUT
  in flight. The C1 to C6 checks in dq read one pinned version.

I tested one ponytail candidate and dropped it. That candidate was the post-rebase `check_live` at `commit.py:163`, which
looked dead given `conflict.check`. On a scratch copy without it, 1 of 1078 tests fails:
`test_a_stale_remove_is_never_written_even_when_the_checker_misses_it`. It is a deliberate guard against a checker bug,
so it is not a finding.

Counts: **BLOCKING 0, SHOULD-FIX 2, NIT 8.**

## SHOULD-FIX

### S1. Vacuum silently ends time travel past the retention, and the README never says so
- Where: `src/lakelog/table.py:218-240` (vacuum), `src/lakelog/table.py:262-263` (`_read`), and the Limits section of
  `README.md:339-352`.
- Scenario (run at this rev on a `MemoryStore`): create a table, then two appends (v1, v2), then `compact` (v3). Move the
  clock forward 2 h and run `vacuum(HOUR_MS)`, which deletes 2 files. Then `t.scan(2)` raises
  `NotFound: t/data/3a0a….parquet`. The README sells "time travel by version and by timestamp" and a "retention-gated
  vacuum", but never says that time travel only reaches back as far as the retention. The error names a data key, so a
  user cannot tell it apart from "no such version".
- Fix: add one bullet under Limits: "Time travel reaches back only as far as the vacuum retention (168 h by default).
  Reading an older version raises `NotFound` for its first vacuumed file." To make the error clearer as well, wrap the
  GET in `_read` and re-raise `NotFound(f"{path} was vacuumed or is missing")`. That is about 3 lines.

### S2. The runbook's cron lines fail when copied as written
- Where: `README.md:233-235`.
- Scenario: `*/10 * * * * make maintain` runs in cron's working directory, which is `$HOME`, usually with a minimal
  `PATH`. `make` finds no Makefile there ("No rule to make target 'maintain'"), and `uv` may not be on the `PATH`. The
  job's own default `--table data/wikimedia` is also relative. Maintain and dq then never run. Nothing in the table
  shows it: checkpoints stop, so after 100 commits every cold load logs `pointer_stale` and pays a LIST. Vacuum also
  stops, so orphans and tombstoned files pile up.
- Fix: `*/10 * * * * cd /path/to/lakehouse-from-scratch && make maintain ARGS="--table /abs/path/to/table"`, and the
  same for dq. Add one sentence that cron needs `uv` on its `PATH`.

## NIT

### N1. A Txn-less append of zero rows commits an empty version
- Where: `src/lakelog/table.py:108-111`.
- Scenario (run): `t.append(S.empty_table())` on a table at v3 returns 4. The new commit holds no actions. Every
  accidental empty append grows the log and moves `as_of`.
- Fix: when `txn is None` and `data.num_rows == 0`, return `read.version` without committing. That keeps the overload's
  `Version` type. A Txn-only commit for an empty ingest batch is still needed for C3 contiguity, so keep that path.

### N2. `history()` finds its top by LIST, the only head lookup that still does
- Where: `src/lakelog/table.py:242-252` and `src/lakelog/log.py:63-67`.
- Case: `history()` uses `latest_listed`, while every other head lookup probes by GET (D-025). Under the LocalStore
  readdir race (E-011), it can return fewer versions than `snapshot()` just showed.
- Fix: `top = self.snapshot().version`, then delete `latest_listed` (5 lines). `list_versions` stays, because the chaos
  oracle uses it. This also makes an empty log raise `NotFound` from both calls, which closes D-024's accepted mismatch.
  The pinning test will need updating.

### N3. Two copies of the wall-clock helper
- Where: `src/lakelog/store.py:53-54` (`_wall_ms`) and `src/lakelog/actions.py:21-22` (`wall_ms`).
- Fix: in `store.py`, import `wall_ms` from `lakelog.actions`. `actions` imports nothing from `store`, so there is no
  cycle. Saves 3 lines.

### N4. Two copies of `HOUR_MS`
- Where: `jobs/ingest_wikimedia.py:29` and `src/lakelog/table.py:54`. `jobs/maintain.py` already imports it from
  `table`.
- Fix: `from lakelog.table import HOUR_MS, Table`. Saves 1 line.

### N5. `Transaction` is re-exported through `commit.py`
- Where: `src/lakelog/commit.py:22` (`from lakelog.conflict import Transaction as Transaction`) and
  `src/lakelog/table.py:31`.
- Fix: `table.py` already imports `Isolation` from `lakelog.conflict`, so it can import `Transaction` from there too.
  That leaves `commit.py` with a plain import and no re-export to keep in sync.

### N6. `in_order` is a single-caller generator that repeats replay's own bookkeeping
- Where: `src/lakelog/replay.py:20-30`, called only at `replay.py:40`.
- Case: `replay` already tracks `version` and `ts`. `in_order` tracks both again so it can check order and stamps.
- Fix: move its two checks into `replay`'s loop, before `ts = commit.info.timestamp_ms`. Keep an `expected` counter that
  starts at `0 if base is None else base.version + 1`. Saves about 7 lines and one function.

### N7. `_pinned`'s retry bookkeeping is harder to follow than it needs to be
- Where: `src/lakelog/log.py:186-203` (the `listing`, `fresh` and `past` flags across two `try` blocks).
- Fix: on the first `NotFound`, always take a fresh `_listing`. If the version is above the newest listed commit, raise
  `NotFound`. Otherwise retry `_replay_to` once, and raise `CorruptTable` if it fails again. The outcomes are the same.
  The cost is one extra LIST, only on the error path, and only when the anchor listing already exists. Saves about
  5 lines. Check the LIST-count assertions in `tests/test_catch_up.py` and `tests/test_checkpoint_read.py` first.

### N8. The MinIO setup and teardown is copied between demo and bench
- Where: `demo/table_demo.py:318-336` and `bench/run.py:462-479` (client with `minioadmin` credentials, random bucket,
  paginated delete, `delete_bucket`).
- Fix: keep one `minio_bucket()` context manager next to `store_at` in `jobs/common.py`, and use it from both scripts.
  Saves about 15 lines.
- Also, a smaller point: in `jobs/dq.py:111`, `c3` shadows the outer `want` (the fixture row count) with a list of
  versions. Rename it to `expected`.

## Not checked

- `make it`, `make chaos`, `make equivalence` and `make bench` were not run, as the brief asked. Their claims rest on the
  filed evidence from M6. I checked the bench code against the README's request counts, for example the 54 GETs and
  0 LIST of a load near the pointer, but I did not re-measure them.
- I did not exercise the live Wikimedia SSE path. I reviewed the resume, lookback and gap logic by reading it only.
- The evidence files and figures linked from the README were not re-verified. That is the separate figure and link
  audit.

Verdict: APPROVE WITH CHANGES. BLOCKING 0, SHOULD-FIX 2, NIT 8.
