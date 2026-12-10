# M6 Cross-Vendor Code Review (Gemini 4 Neon)

Scope: `git diff ed00f60..8e7bf67` (`tests/chaos/faults.py`, `tests/chaos/test_faults.py`, `tests/chaos/harness.py`, `tests/chaos/test_concurrent_writers.py`, `bench/run.py`, `bench/README.md`, `Makefile`, `pyproject.toml`, `.gitignore`, `docs/evidence/m6/*`), plus uncommitted `PLAN.md` and `ledger/` edits for context. Review is read-only (no tests or benchmarks executed).

## Verdict

**APPROVE WITH CHANGES**

Every spec failure mode (1–5) plus kill/drop mid-put (6–7) genuinely injects the claimed fault and kills its corresponding library mutant, the flaky-test fix in `tests/chaos/test_concurrent_writers.py:41` (`acked(journal, "compact") or len(latest.files) < 2`) is exact and backed by the 150-run diagnosis, the "Deviations from the spec" section in `docs/evidence/m6/chaos-report.md` is honest and accurate, and `bench/run.py` stays clean and free of speculative abstraction. No blocking defect breaks HEAD, but there are 7 `SHOULD-FIX` issues — most notably a benchmark decomposition bug where a reported "part" exceeds the "whole", understated 10k-commit synthetic checkpoint payloads, a chaos test that passes silently if its fault stops firing (contradicting `chaos-report.md`), and leaked `DroppingProxy` sockets/threads.

---

## Summary by Review Area

- **(a) Chaos fault injection & assertions:** Modes 1–6 and 7b–7c genuinely trigger and fail on non-firing faults or library regressions. Mode 7a (`test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit`) fires at HEAD (M7 kills it), but its own assertions pass silently if `Fault` never fires (see S1). `DroppingProxy` leaks its server socket/thread per test, and subprocess timeouts don't kill/reap children (S2).
- **(b) Deviations from spec (`docs/evidence/m6/chaos-report.md:30-40`):** Honest and accurate. Mode 5's injected `clock` is verified to be the sole clock source in `commit.py:133`; Mode 4 accurately maps single-file checkpoint + pointer to the two-put boundary plus local temp-file publish; Modes 2/4/6/7 and the trimmed scenario count (PLAN §10) are transparently documented. (The only misstatement is in the mutation summary at line 21; see S1.)
- **(c) `bench/run.py`:** Good structure, `perf_counter_ns` timer, clean S3 bucket cleanup, and accurate SLO pass/fail predicates for `commit_latency` (`p99 < 300 ms` on S3), `snapshot_load` (`median < 2.0 s`), and `conflict_rate` (`100%` committed with `max(attempts) <= 5`). Methodological flaws to fix: `of_which_cold_load` is measured in a separate call and exceeds `checkpoint_total` in captured output (S3); `synthetic()` drops `stats` and UUID entropy so 10k checkpoints are unrealistically tiny (S4); `p50_ms` vs `median_ms` disagree on even `N` and `summary([])` crashes if all writers fail (S5); `barrier.wait()` has no timeout (S6); and `results.json` has small reproducibility gaps (S7).
- **(d) Correctness & simplicity:** No speculative abstraction; `Fault`, `DroppingProxy`, `Tap`, and `Counting` are minimal and idiomatic. Pre-existing base note: `tests/chaos/harness.py:173-176` (`minio_store`) creates MinIO buckets without deleting them on teardown (cleaned up by `make down`).

---

## Findings

### SHOULD-FIX

#### S1. Mode 7a passes silently when `Fault` never fires; `chaos-report.md` misstates M8
- **Location:** `tests/chaos/test_faults.py:249-259`, `tests/chaos/faults.py:84-86`, `docs/evidence/m6/chaos-report.md:21`
- **Failure scenario:** In `Fault._send` (`tests/chaos/faults.py:84-86`), `self.calls.append((op, key, "ok"))` runs *before* `if hit and self.when == "after": self.act()`. When `act` raises `VersionExists`, `tap.claims()` is `[(log_key(ROOT, 2), "ok")]` — identical to when `Fault` never fires at all. The repo's own mutation run (`docs/evidence/m6/mutants.txt:117-141`) confirms this: under M8 (`hit = False`), 23 tests ran and 7 passed; 5 of the 7 don't use `Fault`, and the remaining 2 are `test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit[local]` and `[s3]`. `docs/evidence/m6/chaos-report.md:21` nevertheless states *"M8 and M9 show that a fault that does not fire fails the scenario instead of passing it."* (M8 also omitted `mode_1` from its `-k` filter.)
- **Suggested fix:** Add a `fired: int = 0` counter to `Fault` (incremented when `hit` is true) and assert `tap.fired == 1` in `test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit` (plus `tap.gets().count(log_key(ROOT, 2)) == 2` to confirm the post-412 read-back) and `all(t.fired == 1 for t in taps)` in `mode_1`. Re-run M8 including `mode_1` and update `chaos-report.md:21` so every `Fault`-using test is actually killed.

#### S2. `DroppingProxy` leaks listening sockets/threads, and subprocess helpers leak children on timeout
- **Location:** `tests/chaos/faults.py:89-136`, `tests/chaos/faults.py:148-156`, `tests/chaos/test_faults.py:239-242`, `tests/chaos/test_faults.py:292-298`
- **Failure scenario:**
  1. `DroppingProxy` binds `self.server = socket.create_server(("127.0.0.1", 0))` and spawns a daemon thread targeting `self._accept`. Because the blocked accept thread holds a strong reference to `self` and `DroppingProxy` has no `close()` / context manager, every proxy instance leaks its listening socket, ephemeral port, and thread until pytest exits.
  2. In `faults.py:155` (`writer.communicate(timeout=90)`) and `test_faults.py:241` (`writers[0].wait(timeout=90)`), `subprocess.TimeoutExpired` does *not* kill the child process; on a hang, the child writer keeps running in the background. On the happy path of `test_faults.py:241`, `writers[0].stderr` is never closed.
  3. In `DroppingProxy._relay` (`faults.py:117-135`), abruptly SIGKILLing the writer (`writers[0].kill()`) can raise `ConnectionResetError` / `BrokenPipeError` on idle keep-alive sockets in sibling `_relay` threads, emitting unhandled thread exceptions in pytest.
- **Suggested fix:** Make `DroppingProxy` a context manager whose `__exit__` closes `self.server`, suppress `OSError` around `recv`/`sendall` in `_relay`, use `with DroppingProxy(...) as proxy:` at `test_faults.py:239` and `292`, and kill/reap/close pipes in a `try/finally` around `start_writer` / `killed`.

#### S3. `bench_checkpoint`: `of_which_cold_load` is a separate call (part > whole in captured run) and lacks a prior checkpoint
- **Location:** `bench/run.py:343-372`, `bench/README.md:22-24`, `docs/evidence/m6/bench-quick-s3.txt:10`
- **Failure scenario:**
  1. `bench_checkpoint` times a standalone `load_snapshot` *before* calling `table.checkpoint()` (`line 349`), yet reports it as `of_which_cold_load` alongside `checkpoint_total` and `of_which_encode_and_put`. Because it is a separate call (which also warms caches right before `table.checkpoint()`), the reported part can exceed the whole — which literally occurred in `docs/evidence/m6/bench-quick-s3.txt:10` (`median_ms=797.96`, `load_median_ms=825.336`). It also doubles the number of full 10k-commit replays on S3.
  2. Because `drop_checkpoint` deletes the checkpoint after each run with no earlier checkpoint present, `table.checkpoint()` replays all 1k / 10k commits from v0 on every iteration. That measures a pathological never-checkpointed table rather than steady-state checkpointing (where a previous checkpoint exists ~50–100 commits back), swamping `checkpoint_total` with full-replay time.
- **Suggested fix:** Drop the duplicate `load_snapshot` call and derive `of_which_load_and_verify` directly from the same `table.checkpoint()` invocation (`dt - write_ns`), so parts sum to the whole and runtime halves. Either add a steady-state case with a prior checkpoint 50 commits below head (which actually revisits D-028/D-032) or state explicitly in `results.json` and `bench/README.md` that `checkpoint_total` includes a full from-v0 replay.

#### S4. `synthetic()` omits per-file `stats`, UUID path entropy, and tombstones, understating checkpoint size/cost and breaking the "equal-size" claim
- **Location:** `bench/run.py:142-144`, `bench/run.py:210-212`, `bench/run.py:270-272`, `bench/README.md:12`, `bench/README.md:14`
- **Failure scenario:** Omitting Parquet data files is valid for `load_snapshot` (which only reads `_log/`). However, `synthetic()` writes `Add(f"data/{v:08d}.parquet", 1024)` with `stats=None`, sequential 8-digit names, and no tombstones/txns. Under zstd compression (`encode_checkpoint`), sequential filenames with null stats compress to ~1.8 B/file (`bench-quick.txt:5-6`: 100 commits = 7,138 B, 300 commits = 7,507 B — only 369 B for 200 extra files). Compare `tests/checkpoints.py:162-178`, which deliberately used MD5-hex UUID-length paths, per-file `STATS` JSON, and periodic `Remove`/`Txn` *"so the checkpoint is as big as a real table's"*. This understates 10k checkpoint bytes, transfer time, and Arrow/Python encode+decode work in both `bench_snapshot` and `bench_checkpoint`, while `note` only mentions missing data files. Similarly, in `bench_commit_latency` (`lines 210-212`), `put_commit` and `commit_json_bytes` use `synthetic()` despite `bench/README.md:12` claiming an "equal-size commit" (missing ~120 B of `stats` JSON + 32-char UUID path).
- **Suggested fix:** Give `synthetic()` deterministic 32-hex paths and realistic `stats` JSON matching `SCHEMA` (and optional periodic `Remove`/`Txn`), or document the missing `stats`/UUID entropy explicitly in `results.json` (`note`) and `bench/README.md`. In `bench_commit_latency`, compute `commit_json_bytes` from an actual committed JSON in `"lat"` and use a matching-size commit for `put_commit_alone`.

#### S5. `p50_ms` vs `median_ms` diverge on even `N`, small-`N` `p95`/`p99` collapse to `max`, and `summary([])` crashes `bench_conflicts` on total failure
- **Location:** `bench/run.py:53-68`, `bench/run.py:248-254`, `bench/run.py:331`, `bench/run.py:474-476`
- **Failure scenario:**
  1. `pct(s, 0.50)` computes `s[ceil(0.5 * n) - 1]`. For even `n` (e.g., `replay_runs=2` and `ckpt_runs=2` in `--quick`), `p50_ms` equals `s[0]` (`min_ms`), disagreeing with `median_ms` (`statistics.median`) in the same `cold_loads` dict (`lines 250-251`). At `lines 474-476`, `p50_ms` is printed with the label `median_ms=`.
  2. `summary()` reports `p95_ms` and `p99_ms` for `n=3`, `n=5`, and `n=7`, where nearest-rank silently equals `max_ms`.
  3. At `line 331`, `append_latency=summary([x for xs in lat for x in xs])` is unguarded; if every writer fails (e.g., MinIO down or all commits hit `VersionExists`), `summary([])` raises `IndexError` instead of recording `result="fail"` and `errors`.
- **Suggested fix:** Guard `summary([])` (or guard `line 331` as `summary(all_lat) if all_lat else None` like `line 330`). Report `median_ms` from `statistics.median` consistently in `summary()` and the `checkpoint` printout, and omit `p95_ms`/`p99_ms` when `n < 20` (or note small-N collapse to `max_ms` in `method`).

#### S6. `bench_conflicts` can deadlock indefinitely on `barrier.wait()` if a writer fails during setup
- **Location:** `bench/run.py:286`, `bench/run.py:294`, `bench/run.py:307`
- **Failure scenario:** `threading.Barrier(writers + 1)` has no timeout. If any thread raises in `Table.open(...)` or `batch(...)` before calling `barrier.wait()`, all remaining threads and the main thread block forever.
- **Suggested fix:** Use `threading.Barrier(writers + 1, timeout=60)` (matching `tests/chaos/test_faults.py:67`) and abort the barrier if a writer raises before waiting.

#### S7. `results.json` reproducibility gaps and `--quick` stamping `result="pass"` on 300 commits
- **Location:** `bench/run.py:276`, `bench/run.py:494-518`
- **Failure scenario:**
  1. `lakelog_tree_dirty` (`line 498`) only checks `git status --porcelain -- src`, so uncommitted changes to `bench/run.py` report `dirty=False`.
  2. `meta`/`method` omit `pyarrow`/`boto3`/`botocore` versions, `RetryPolicy` parameters (`max_attempts`, `base_ms`, `cap_ms`) that govern `conflict_rate`, `finished_utc` and `loadavg_at_end` (needed to spot mid-run interference on multi-minute runs), local `/tmp` filesystem type (`tmpfs` vs disk matters heavily because `LocalStore` fsyncs files and dirs), and MinIO version / local-Docker vs AWS S3 distinction.
  3. In `--quick` mode (`commits=300`), `bench_snapshot` (`line 276`) still stamps `result="pass"` against the 10k-commit SLO (`< 2.0 s`).
- **Suggested fix:** Check `-- src bench` for dirty state (or add `bench_tree_dirty`), record dependency versions, `RetryPolicy` params, `finished_utc`, `loadavg_at_end`, and storage backend info in `meta`/`method`, and emit `result="n/a"` in `bench_snapshot` when `n < 10_000`.

---

### NIT

#### N1. Mode 4 (`local-mid`) does not assert temp-file sweep
- **Location:** `tests/chaos/test_faults.py:137-160`
- **Failure scenario:** Unlike Mode 6 (`lines 228-229`), Mode 4 doesn't assert `len(store.sweep_temp(wall_ms() + MINUTE_MS)) == (when == "mid")` on `LocalStore` to confirm the torn checkpoint temp file was left in `.lakelog-tmp/` and invisible to `list`.
- **Suggested fix:** Add the same `if isinstance(store, LocalStore): assert len(store.sweep_temp(wall_ms() + MINUTE_MS)) == (when == "mid")` check.

#### N2. Theoretical `writers[0]` ordering race in Mode 6 MinIO proxy test
- **Location:** `tests/chaos/test_faults.py:238-240`
- **Failure scenario:** `writers.append(start_writer(...))` appends after `Popen` spawns the child, while `on_drop` indexes `writers[0]`. Benign in practice due to Python startup time, but fragile under extreme scheduling skew.
- **Suggested fix:** Store the process handle before arming the proxy (or synchronize via a `threading.Event` set once `writers.append` completes).

#### N3. `DroppingProxy` hardcodes default upstream port 80
- **Location:** `tests/chaos/faults.py:92`
- **Failure scenario:** If `LAKELOG_S3_ENDPOINT` is an `https://` URL without an explicit port, `url.port or 80` connects to port 80 instead of 443.
- **Suggested fix:** Use `url.port or (443 if url.scheme == "https" else 80)`.

#### N4. Duplicated percentile expression in `bench_conflicts`
- **Location:** `bench/run.py:327`
- **Failure scenario:** Inline nearest-rank indexing duplicates `pct(retries, 0.99)`.
- **Suggested fix:** Replace with `pct(retries, 0.99) if retries else 0`.

#### N5. `open_store` silently treats any unknown `--stores` value as S3
- **Location:** `bench/run.py:379-384`, `bench/run.py:417`
- **Failure scenario:** A typo like `--stores local,minio` silently opens MinIO under name `"minio"`, then marks `commit_latency` as `"n/a"` and skips `conflict_rate`.
- **Suggested fix:** Validate `stores` against `{"local", "s3"}` in `main()`.

#### N6. `put_commit` generates `read_version=-1` for `v=0` and `parquet_bytes` omits `PARQUET:field_id`
- **Location:** `bench/run.py:208`, `bench/run.py:212`
- **Failure scenario:** `range(n)` passes `v=0` to `synthetic(v, base)` producing `read_version=-1`; `parquet_bytes(data[0])` serializes without the `PARQUET:field_id` schema metadata `Table._write` attaches, slightly understating `data_file_bytes`.
- **Suggested fix:** Use `range(1, n + 1)` for `put_commit`, and cast `data[0]` to `schema_to_arrow(snap.metadata.schema)` (or inspect the written file size from `snap.files`) for `data_file_bytes`.
