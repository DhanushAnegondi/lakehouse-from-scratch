# M6 / T61: chaos for the spec's failure modes

Run: `uv run pytest -m chaos tests/chaos/test_faults.py -p no:randomly -v --durations=5`, 2026-12-10, branch `m6-chaos-bench`,
MinIO from `make up`. Result: **29 passed, 0 failed, 0 skipped in 34 s** (`faults.txt`).
Every scenario ends with the model checker over the final log: `oracle.verify` (O1-O7) and `oracle.verify_checkpoints` (O8).

| # | Inject | Expect | Test (`tests/chaos/test_faults.py`) | Stores | Result | Evidence |
|---|---|---|---|---|---|---|
| 1 | 16 writers read v0, then wait on one barrier inside the put of v1 and are released together | One put of v1 succeeds, 15 get 412; each loser reads the winner (conflict check), claims only higher versions and lands; v1..v16 each acked once | `test_mode_1_sixteen_writers_released_on_one_version_one_put_wins_and_fifteen_get_412_then_land_later` | LocalStore, MinIO | pass (2) | `faults.txt`, `mutants.txt` M1a, M1b |
| 2 | Writer subprocess SIGKILLs itself right after its Parquet put | Log stays at v1, scan unchanged, one orphan object; vacuum 1 min short of the 1 h retention deletes nothing, 1 min past it deletes only the orphan | `test_mode_2_a_writer_sigkilled_after_its_parquet_upload_leaves_an_orphan_no_reader_sees_until_vacuum` | LocalStore, MinIO | pass (2) | `faults.txt`, `mutants.txt` M2 |
| 3 | A rival commits a delete of the same file in the window between the second job's read and its commit put | Second job raises `Conflict("ConcurrentDeleteDelete", version 2, that path)` after exactly one claim (one 412, no retry); log is v0..v2 | `test_mode_3_the_second_of_two_jobs_removing_one_file_fails_delete_delete_after_a_single_claim` | LocalStore, MinIO | pass (2) | `faults.txt`, `mutants.txt` M3 |
| 4 | Checkpointer subprocess SIGKILLed before the checkpoint put, mid-put (temp file written, not published; local only) and after it but before the pointer put | Pointer still names checkpoint 5; a cold reader fetches commits 5..10 plus the probe of 11 and equals a replay from 0; a later checkpoint moves the pointer to 10 | `test_mode_4_a_checkpointer_sigkilled_before_the_pointer_moves_leaves_readers_on_the_previous_checkpoint` | LocalStore (3 kill points), MinIO (2) | pass (5) | `faults.txt`, `mutants.txt` M4 |
| 5 | Writers whose injected `clock` is 10 min behind: a fixed-clock sequence, and a race of 8 writers with every second one behind | Late commits are stamped previous + 1 ms (600 001, 600 002 after 600 000); `as_of` resolves to versions 0,0,1,2,3,3,4 for the 7 probes; in the race the 81 stamps strictly increase and `as_of=stamp(v)` returns v | `test_mode_5_a_writer_ten_minutes_behind_is_stamped_previous_plus_1_ms_and_as_of_stays_monotonic`, `test_mode_5_racing_writers_half_of_them_ten_minutes_behind_keep_stamps_strictly_increasing` | LocalStore, MinIO | pass (4) | `faults.txt`, `mutants.txt` M5 |
| 6 | Writer subprocess SIGKILLed before the commit `put_if_absent`, mid-put (local: temp file fsynced, link not made) and after it; on MinIO also killed from outside while blocked on the response (proxy forwards the PUT, then the parent kills the writer) | Not landed: log stays at v1, rerun of the same `Txn` commits v2. Landed: v2 holds the rows, the rerun returns None. Rows are present exactly once either way; the mid-put temp file is invisible to `list` and swept by `sweep_temp` | `test_mode_6_a_writer_sigkilled_around_its_commit_put_commits_at_most_once_and_its_rerun_makes_it_once`, `test_mode_6_a_writer_sigkilled_while_minio_answers_its_commit_put_has_committed_and_its_rerun_skips` | LocalStore (3), MinIO (2 + 1 proxy) | pass (6) | `faults.txt`, `mutants.txt` M6 |
| 7 | (a) put lands, then the store reports 412 as an SDK retry would; (b) put lands or never lands and `ConnectionError` reaches the caller; (c) a real TCP proxy in front of MinIO closes the connection on the commit PUT, either before forwarding it or after MinIO answered | (a), (c): `append` returns v2, resolved by `commit_id` when the retry sees 412; one commit. (b): the rerun of the same `Txn` returns None if it had landed, else commits v2. Log is always v0..v2 with the rows once | `test_mode_7_a_put_that_landed_and_then_answers_412_to_the_retry_is_resolved_as_our_own_commit`, `test_mode_7_a_commit_put_whose_error_reaches_the_caller_is_committed_once_by_the_rerun_of_its_txn`, `test_mode_7_a_connection_dropped_on_the_commit_put_to_minio_still_ends_in_exactly_one_commit` | LocalStore, MinIO (wrapper); MinIO (proxy) | pass (8) | `faults.txt`, `mutants.txt` M6, M7 |

## Mutation check (`mutants.txt`, script `mutants.py.txt`)
Run on a scratch copy of `src/` and `tests/`, never on the working tree. Baseline on the copy: 29 passed.
**10 of 10 mutants killed** (pytest exit 1): M1a link to replace, M1b no `If-None-Match`, M2 vacuum ignores retention, M3 no delete-delete
check, M4 pointer before checkpoint, M5 raw clock, M6 txn never found, M7 own write not recognised, M8 the `Fault` wrapper never fires,
M9 the proxy never drops. `mutants.txt` ran M8 on a narrower `-k` (no `mode_1`) and mode 7a survived it, because it passed with a
fault that never fired. `Fault` now counts `fired`, and mode 1 and mode 7a assert it (7a also the two GETs of the v2 key). Re-run in
`fix-neon-mutants.txt` over all modes: M8 fails 20 of 29, including mode 1 and mode 7a on both stores. The 9 that pass use no
in-process `Fault` hit: mode 5 (4), the two MinIO proxy tests for modes 6 and 7 (3), and the `local-mid` cases of modes 4 and 6 (2),
which fault `os.link`/`os.replace` in the writer subprocess. M9 shows the proxy tests fail when the proxy never drops.

## Fault helpers (`tests/chaos/faults.py`)
- `Fault`: store wrapper that runs one action before or after the first put whose key matches, records every claim and its outcome,
  and forwards every other attribute.
- `killed` / `start_writer`: run a writer or checkpointer as a subprocess (`python -m tests.chaos.faults`); the scenario requires exit
  status -9.
- `DroppingProxy`: one-shot TCP relay in front of MinIO that drops the connection on a commit PUT.

## Deviations from the spec
- Mode 5 uses an injected `clock` callable (`Table.open(..., clock=...)`), not libfaketime. The commit path reads time only through it.
- Mode 4: a lakelog checkpoint is one Parquet object plus the `_last_checkpoint` pointer, not a multi-part file. "Half of its parts"
  is realised as the kill between the two puts, plus a kill with the checkpoint's temp file written but not published (LocalStore).
- Modes 2, 4, 6: the SIGKILL is real (`os.kill(getpid(), SIGKILL)` at the exact store call, exit status -9 asserted). Only the
  MinIO mid-put case is killed from outside the process.
- Mode 3 is a forced interleaving (the rival commits inside the loser's read-to-put window), not a timing race, so it cannot pass by
  the second job simply reading after the first.
- Mode 7 "unknown outcome" on LocalStore and the wrapper cases on MinIO raise from a store wrapper; only the proxy cases cut a real
  connection, and there botocore's own retry is what meets the 412.
- No scenario count target (PLAN section 10): 29 cases.

## Finding, not a defect
`commit()` resolves its own write by `commit_id` only when the store answers 412. If the put's error reaches the caller, the
outcome stays unknown to it; a rerun is exactly-once only when the append carries a `Txn` (asserted in mode 7b). An append without
a `Txn` that is retried by the caller after such an error would be written twice. No `src/` bug was found.

## Flaky test
`test_threads_racing_appends_and_deletes_keep_every_invariant[memory]`: **flaky, test-side cause, fixed.**
2 failures in 30 runs (`flaky-loop.txt`), both at `assert acked(journal, "compact")`. Diagnosis over 150 runs
(`flaky-diagnosis.txt`, script `flaky-diagnosis.py.txt`): 22 runs had no acked compact, and in all 22 the table ends with 0 live files. On MemoryStore the
appenders finish before the last deletes, the two deleters cover all four buckets, and the maintainer's final pass has nothing to
compact. The assertion is now `acked(journal, "compact") or len(latest.files) < 2`, which is exact: the final pass runs with no
rival. After the fix: 30 of 30 runs passed, both params (`flaky-loop-after-fix.txt`).

## `make check`
1077 passed, 71 deselected (`check.txt`); ruff and mypy --strict clean.
