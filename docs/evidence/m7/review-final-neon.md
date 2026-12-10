# Final Cross-Vendor Review (M7, pre-publication)

- **Reviewer:** Gemini 4 Neon (cross-vendor final review)
- **Target:** `/home/user/Downloads/DE_Projects/lakehouse-from-scratch` (`m7-readme`, HEAD `4e8a5d8`)
- **Scope:** Full-system evaluation across `README.md`, `src/lakelog/`, `jobs/`, `demo/`, `tests/`, `tests/chaos/`, `bench/run.py`, `bench/results.json`, `ledger/decisions.md`, and `docs/evidence/`.
- **Verification run (read-only):** Verified all 180 links/images and internal anchors in `README.md` (0 broken); ran `uv run pytest tests/test_checkpoint_equivalence.py -q` (`12 passed in 19.14s`); ran minimal in-memory repros for findings SF-1 through SF-4.

## Verdict: APPROVE WITH CHANGES

Counts: **0 BLOCKING**, **4 SHOULD-FIX**, **3 NIT**.

The core table format (`src/lakelog/`, 1,745 LOC) is remarkably clean, tight, and disciplined. The commit protocol, conflict matrix, checkpoint codec/fallback, stats pruning, time travel, and crash-only pipeline hold up well under adversarial inspection. Every finding below is small and surgical; fixing SF-1 through SF-4 (plus the minor README count/env-var polish in N-1/N-2) closes the last concrete edge cases before publication.

---

## Direct Answers to the Review Questions

### 1. Remaining correctness holes (commit protocol, conflict checks, checkpoint validation, vacuum, time travel, ingest)

- **Commit protocol (`src/lakelog/commit.py`, `store.py`, `log.py`):** No data-loss or duplicate-commit hole found under normal operation (put-if-absent, `commit_id` own-write resolution on 412, `fsync` after `flush` + dir `fsync`, `GET`-until-404 catch-up, bounded `CUT` catch-up all hold). One minor misclassification hole exists on the final attempt (`attempts == max_attempts`): losing to a `Conflict` or an already-committed `Txn` raises `VersionExists` instead of `Conflict` / returning `None` (**SF-4**).
- **Conflict checks (`src/lakelog/conflict.py`, `table.py`):** Checked all 25 operation pairs across `append`, `delete_where` (`write_serializable` and `serializable`), `compact`, `add_column`, and `rename_column`, including `compact` (`data_change=False`) racing `delete_where`, stats-pruned `read_files`, and multi-`Txn` commits. No serializability or write-serializability violation found.
- **Checkpoint validation (`src/lakelog/checkpoint.py`, `log.py`, `table.py`):** Footer/page-CRC verification, exact schema check, non-null field validation, count/uniqueness/disjointness checks, and cross-checking `(version, timestamp_ms, commit_id)` against `_log/{v:020d}.json` are solid. `Table.checkpoint()` builds from a cold load (closing D-029) and checks `v0` `table_id` before writing (L-011). Note that if `_last_checkpoint` already equals `snap.version` and passes `read_checkpoint`, `Table.checkpoint()` returns early before the `table_id` check (`src/lakelog/table.py:191-195`), which is benign (it writes nothing).
- **Vacuum (`src/lakelog/table.py:218-240`):** `LIST(data/)` before `load_snapshot()` closes the in-flight upload-to-commit race when upload-to-commit stays under the 1 h floor. However, **`Table.vacuum()` is the only mutating method on `Table` that omits `check_writable(snap)`** (**SF-1**): on a table with `Protocol(1, 3)`, `compact` and `checkpoint` refuse with `UnsupportedProtocol`, while `vacuum` proceeds and deletes files under `data/`. Also noted in **N-3**: clock skew exceeding `retention_ms` on an idle table or an out-of-band deleted commit above `_last_checkpoint` within `STALE` (an accepted cost in `03-checkpoints` section 6) can cause early deletion.
- **Time travel (`src/lakelog/log.py:94-112`, `table.py:172-186`):** Strict monotonicity of commit timestamps (`max(clock(), read.timestamp_ms + 1)`), binary search over `commit_info`, and raising `NotFound` for `as_of > latest.timestamp_ms` (D-027) ensure every returned answer is final and repeatable. No hole found.
- **Ingest exactly-once path (`jobs/ingest_wikimedia.py`):** The `Txn(app_id, version)` sequential counter strictly serializes batches of one `app_id`, preventing two instances from passing the dedupe probe against the same snapshot and both committing; the 5 s lookback + `meta.dt`/`meta.id` probe + `advance_cursor` monotonic merge handle restarts cleanly. Two concrete holes remain:
  1. Renaming `meta`, `meta.id`, or `meta.dt` raises `ValueError` in `resolve(probe, ...)` before `table.append()` checks `SchemaMismatch`, causing `main()` to exit `1` (infinite 5 s restart loop under the runbook) instead of `2` (**SF-2**).
  2. In multi-DC `SseSource` resumes, `_check_gap` only inspects the first event with a `dt` against `max(all DCs)` and clears `resumed = None`; if a quiet DC's rewound event arrives before an active DC's gapped event, a >1 h gap on the active DC goes undetected (**SF-3**).

### 2. README honesty and accuracy

Every major caveat is honest, prominent, and backed by captured evidence:
- **MinIO not AWS S3:** Stated in Caveats (`README.md:19-21`), the SLO table (`README.md:117`), and Not Built (`README.md:363`).
- **Within-5-attempts miss at W >= 8 (D-035):** Stated in Caveats (`README.md:22-24`), bolded in the SLO table with exact `393/400` and `747/800` counts (`README.md:120`), and explained structurally in Limits (`README.md:341-344`).
- **Txn-less retry duplicate (D-034):** Stated in Caveats (`README.md:25-28`) and Limits (`README.md:345-346`).
- **CI not yet run on GitHub (E-005):** Stated in Caveats (`README.md:29-31`), SLO table (`README.md:121`), Not Built (`README.md:358`), Run it (`README.md:388-389`), and Tests and checks (`README.md:404`).
- **Numbers & links:** All 180 links/images and internal anchors resolve; `wc -l src/lakelog/*.py`, `bench/results.json`, `demo-local.txt`, `demo-minio.txt`, `chaos.txt`, `faults.txt`, `it.txt`, `bench.txt`, `e2e.txt`, and `live-ingest.txt` match the README.

Two small accuracy nits found (neither is an overclaim):
- `README.md:121, 398, 401` report `make equivalence: 10 passed` from M3 (`docs/evidence/m3/ckpt-equivalence.txt`) and state "These results were captured during M6, before the M7 demo and its smoke test were added," whereas HEAD actually has **12** equivalence tests (passing) and `make check` (`docs/evidence/m7/check.txt`, 1078 passed) was captured in M7 *with* `test_demo.py` (**N-1**).
- `README.md:385-386` tells readers to pass `--table s3://bucket/prefix/table` and set `LAKELOG_S3_ENDPOINT` for jobs on MinIO, omitting `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` and bucket creation that `jobs/common.py:19` needs (**N-2**).

### 3. Credibility to a staff data engineer & top 1–2 small changes

**Verdict on credibility:** Strongly credible. A staff data engineer will immediately notice the right engineering instincts:
- Putting `Caveats` and a missed SLO above the fold instead of hiding them.
- Real fault injection (`SIGKILL` subprocesses + a TCP `DroppingProxy` in front of MinIO), an independent model-checker oracle (O1–O8), and mutation testing to prove the tests actually catch bugs.
- The Wikimedia SSE resume postmortem (`README.md:276-338`): measuring live server behavior, catching a silent data-loss assumption before shipping, fixing the test double to match reality, and even disclosing the uncaptured `L=0` mutation gap.
- Pre-agreed architectural reverse triggers (ADR-003 tripped in M4 -> checkpoints moved off the commit path in M5).

**Two small changes that would raise it most:**
1. **Fix SF-1 and SF-2 (plus SF-3/SF-4) with targeted tests (~20–30 lines total):** Closes the `vacuum` protocol-version gap and the `ingest` schema-rename exit-code bug so every invariant in the README holds literally.
2. **Complete the first GitHub push so CI runs green (and add a 15-line Python API snippet to `README.md`):** Getting a real green GitHub Actions run eliminates the loudest publication friction ("CI has never run on GitHub" / "`git clone` doesn't work yet"). Alongside that, a short Python snippet in the README showing `Table.create` / `append` / `delete_where` / `scan(as_of=..., filter=...)` lets a staff reader judge the library ergonomics in 10 seconds without opening `demo/table_demo.py`.

---

## Findings

### [SHOULD-FIX] SF-1: `Table.vacuum()` omits `check_writable(snap)` and deletes files on unsupported writer protocol versions
- **Location:** `src/lakelog/table.py:218-240` (specifically after `snap = load_snapshot(self.store, self.path)` at line `224`)
- **Failure scenario:** Create a table, append and delete a file so it becomes a tombstone, then commit `Protocol(min_reader_version=1, min_writer_version=3)` (representing a future writer version that may introduce new file-reference or retention semantics under `data/`). Advance the clock past `retention_ms` and run `maintain` (or `table.vacuum()`). `compact()` and `checkpoint()` both call `check_writable(...)` and refuse with `UnsupportedProtocol`, but `vacuum()` does not—it proceeds and permanently deletes the files from `data/` (reproduced at HEAD).
- **Fix:** Add `check_writable(snap)` right after `snap = load_snapshot(self.store, self.path)` at `src/lakelog/table.py:224`. Add a regression test in `tests/test_vacuum.py` asserting `UnsupportedProtocol` and zero deletions when `min_writer_version > 2`.

### [SHOULD-FIX] SF-2: `ingest_wikimedia` exits `1` (restart loop) instead of `2` when `meta`, `meta.id`, or `meta.dt` is renamed
- **Location:** `jobs/ingest_wikimedia.py:293-306` (specifically `resolve(probe, snap.metadata.schema)` at line `299`) and `jobs/ingest_wikimedia.py:399-404`
- **Failure scenario:** Apply `table.rename_column("meta.dt", "event_dt")` (or rename `meta.id` / `meta`) on an existing Wikimedia table, then run `jobs.ingest_wikimedia`. `_commit()` resolves `probe = [("meta.dt", ">=", ...), ("meta.id", "in", ...)]` against `snap.metadata.schema` *before* `table.append()` checks `data.schema != schema`. `resolve()` raises `ValueError("filter path 'meta.dt' names no field")`, which `main()` catches in `except Exception:` (line `402`) and returns exit code `1` instead of `2` (reproduced at HEAD). Under the README runbook loop (`while ...; [ $? -eq 1 ]; do sleep 5; done`), the process reconnects to Wikimedia every 5 s indefinitely. (For other schema changes like `add_column`, `_commit()` also pays an unnecessary `table.scan(filter=probe)` before failing in `table.append()`.)
- **Fix:** In `_commit()` (`jobs/ingest_wikimedia.py:293`), fetch `snap = table.snapshot()` and check `if schema_to_arrow(snap.metadata.schema) != SCHEMA: raise SchemaMismatch(...)` before building/resolving `probe` and scanning. Add a test in `tests/test_ingest.py` using `rename_column("meta.dt", "event_dt")` asserting exit code `2`.

### [SHOULD-FIX] SF-3: Multi-DC `SourceGap` check is bypassed if a quiet DC's rewound event arrives before an active DC's gapped event
- **Location:** `jobs/ingest_wikimedia.py:220-226` and `jobs/ingest_wikimedia.py:249-256`
- **Failure scenario:** Saved cursor holds two DCs: `eqiad` quiet at `T0` and `codfw` active at `T0 + 2h`. After a 2-hour outage, ingest resumes at `T0 + 4h` with `Last-Event-ID` rewound by 5 s on both entries. If the stream delivers a rewound `eqiad` event at `T0` first, followed by a gapped `codfw` event at `T0 + 4h`, `_check_gap` compares `T0` against `cursor_ms(resumed) = max(T0, T0 + 2h) = T0 + 2h` (`-2h <= 1h`), clears `resumed = None`, and never checks the 2-hour gap on `codfw` (reproduced at HEAD).
- **Fix:** Track per-`(topic, partition)` resume expectations from `resumed` (matching each event's `meta.topic`/`meta.partition` if present, or checking until a non-rewound event `dt_ms(found) >= cursor_ms(resumed)` is observed per DC) rather than clearing `resumed` on the first event whose timestamp is below `cursor_ms`. Add a unit test in `tests/test_ingest.py` covering the quiet-DC-first interleaving.

### [SHOULD-FIX] SF-4: `commit()` on its last attempt misclassifies a `Conflict` or already-committed `Txn` as `VersionExists` ("exhausted")
- **Location:** `src/lakelog/commit.py:148-159`
- **Failure scenario:** A transaction configured with `RetryPolicy(max_attempts=1)` (or on its final attempt after `max_attempts - 1` blind-append retries) loses `write_commit` to a rival that deleted the same file (`ConcurrentDeleteDelete`), changed metadata (`MetadataChanged`), or already committed the caller's `Txn`. Because line `148` checks `if record["attempts"] >= retry.max_attempts:` before `_skips()` and `check()`, it logs `outcome="exhausted"` and raises `VersionExists` instead of raising `Conflict` or returning `None` (reproduced at HEAD with `max_attempts=1` on a delete-delete race).
- **Fix:** When `record["attempts"] >= retry.max_attempts` (after confirming `lost.info.commit_id != commit_id` and `read is not None`), fold `lost` onto `read` (without sleeping or probing further) and run `_skips` and `check(txn, [(version, lost)])` before raising `VersionExists`.

### [NIT] N-1: Stale `make equivalence` test count (10 vs 12) and M6 provenance note in `README.md`
- **Location:** `README.md:121`, `README.md:398`, `README.md:401`
- **Failure scenario:** `README.md:121` and `README.md:398` state `make equivalence: 10 passed` citing `docs/evidence/m3/ckpt-equivalence.txt`, while at HEAD `tests/test_checkpoint_equivalence.py` has 12 tests (all 12 pass). Line `401` says *"These results were captured during M6, before the M7 demo and its smoke test were added"*, which contradicts line `395` (`docs/evidence/m7/check.txt`, 1078 passed, captured in M7 *with* `test_demo.py`) and line `398` (captured in M3).
- **Fix:** Re-capture `make equivalence` to `docs/evidence/m7/ckpt-equivalence.txt` (`12 passed`), update lines `121` and `398` to `12 passed`, and clarify line `401` to distinguish the M6 MinIO/bench/chaos captures from the M7 `check`/`equivalence` captures.

### [NIT] N-2: `README.md` MinIO job command omits AWS credentials and bucket setup
- **Location:** `README.md:385-386` (cross-reference `jobs/common.py:19`)
- **Failure scenario:** A reader following `README.md:385-386` ("For a table on MinIO, pass `--table s3://bucket/prefix/table` and set `LAKELOG_S3_ENDPOINT`") against `make up` MinIO on a machine without `~/.aws/credentials` hits `botocore.exceptions.NoCredentialsError` (or `NoSuchBucket`), because unlike `demo/table_demo.py:140-148`, `jobs/common.py:19` uses the default boto3 credential chain and expects the bucket to exist.
- **Fix:** Mention `AWS_ACCESS_KEY_ID=minioadmin`, `AWS_SECRET_ACCESS_KEY=minioadmin`, and creating the bucket first (or point to `demo/table_demo.py` for the MinIO defaults).

### [NIT] N-3: Minor boundary edge cases (base-level, low risk)
- **Locations:** `src/lakelog/actions.py:25-39`, `src/lakelog/table.py:267-273`, `src/lakelog/table.py:218-240`
- **Failure scenarios:**
  1. `Field.__post_init__` (`actions.py:32-38`) does not call `_arrow_safe(self.name)`: `Table.add_column`/`rename_column` already reject lone surrogates via PyArrow, so only a raw `commit()` constructing `Field(1, "bad\ud800", ...)` can land a commit that passes `write_commit` (via `json.dumps` ASCII escaping) and later fails `Table.scan()` with `UnicodeEncodeError`.
  2. `Table._read` (`table.py:267-273`) iterates `rows.to_batches()`, so a hand-crafted 0-row Parquet file with missing/corrupt `PARQUET:field_id` metadata skips `_project()` instead of raising `CorruptTable` (`Table` never writes 0-row files).
  3. As already noted in `table.py:219` and `03-checkpoints` section 6, `vacuum()` relies on clock skew staying within the 1 h retention floor and on `_log/` having no out-of-band deleted commit above `_last_checkpoint` within `STALE` (otherwise `load_snapshot()` stops before the hole and newer live files aged past `retention_ms` would look like orphans).
- **Fix:** Optionally add `_arrow_safe(self.name)` to `Field.__post_init__` (and `_arrow_safe(self.table_id)` to `Metadata.__post_init__`) and validate `rows.schema` in `_read` even when `rows.num_rows == 0`. No change needed for (3) beyond keeping the existing documented preconditions.
