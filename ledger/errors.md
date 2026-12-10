# Errors

Every error hit while building. Newest on top. Format: symptom, root cause, fix, the check that now catches it.

## E-020 (2026-12-10) The first README misattributed two runs
- Symptom: the Fable fact-check (review-final-fable.md) failed the README: the postmortem credited a dedupe batch to the SIGKILL restart
  when it followed a clean exit, and a "captured during M6" line covered results from M3 and M7. 12 more numbers were stale or
  missing their conditions (store, run, N).
- Root cause: the writer summarised evidence files by name and milestone instead of re-reading each run's header and order.
- Fix: every number re-read against its file, the run named next to it, a fresh equivalence run (docs/evidence/m7/equivalence.txt).
- Check: a hostile fact-check lens in the final panel, separate from the writer; the link checker covers paths, not meaning.

## E-019 (2026-12-10) results.json named a commit the run did not measure
- Symptom: the full bench on 05114d6 recorded lakelog_sha 967b74a, and loadavg_at_start equal to loadavg_at_end.
- Root cause: bench/run.py read the SHA, the dirty flag and the start loadavg when it wrote results.json, at the end. Mid-run, another
  session committed PLAN.md and my staged ledger edits on this branch (967b74a; no src or bench change).
- Fix: read all three before the run (263b047). The rerun then said dirty=True: the check counted the untracked results.json of
  the run before. It now ignores untracked files (a01b460); a third full run is the one committed.
- Check: meta.started_utc, lakelog_sha and lakelog_tree_dirty come from one moment, over tracked files only.

## E-018 (2026-12-10) `test_threads_racing_appends_and_deletes_keep_every_invariant[memory]` was flaky
- Symptom: 2 failures in 30 runs, at `assert acked(journal, "compact")`.
- Root cause: On MemoryStore the racing deletes can empty the table, so the maintainer's last pass had nothing to compact
  (22 of 22 failing runs in 150 diagnostic runs ended with 0 live files). Test-side, not a library bug.
- Fix: assert `acked(journal, "compact") or len(latest.files) < 2` (fe79140). Check: 30/30 after the fix
  (docs/evidence/m6/flaky-loop-after-fix.txt).

## E-015 (2026-12-10) The CI agent could not commit: the pre-commit hook stashes unstaged files
- Symptom: The cicd-engineer staged only Makefile and ci.yml. The hook ran `make check` against a tree without the uncommitted M3
  library and failed.
- Root cause: pre-commit stashes unstaged changes before it runs hooks, and the M3 build agent had left src and tests uncommitted (E-016).
- Fix: Round-1 fix agent committed the verified tree as 38395b2, then the CI change on top.
- Check: Briefs now commit the library before any dependent agent starts; the orchestrator checks `git status` between stages.

## E-017 (2026-12-10) Neon M4 review failed: Antigravity quota reached
- Symptom: `delegate_task` to gemini-4-neon ended at once with "Individual quota reached ... Resets in 41m31s".
- Root cause: The period's Antigravity quota was used up by the earlier Neon reviews (M2, M3) and the other session's Neon fact-checks.
- Fix: Retry after the reset. Meanwhile chaos runs and the small Fable nits are batched.
- Check: Neon is the one cross-vendor reviewer. If the quota blocks it again, the milestone waits for it rather than swapping in a Claude
  model, because the point is a reviewer from a different vendor.

## E-016 (2026-12-10) The M3 build agent ran out of turn time inside `make chaos` (repeat of E-013)
- Symptom: The build returned with no commit and no chaos result; chaos was still running in the background when it returned.
- Root cause: The brief asked a single agent to build, run a 17-minute chaos suite and then commit. L-007 said the orchestrator runs chaos.
  The M3 brief did not follow the lesson.
- Fix: The orchestrator runs chaos after the verify loop.
- Check: L-007 now applies to every workflow template: no agent brief contains `make chaos`.

## E-014 (2026-12-10) Workflow `agentType: 'python-agent'` not found
- Symptom: the M2 Neon-fix workflow failed at its first agent: "agent type 'python-agent' not found".
- Root cause: Unishare agents live in nested folders (`.claude/agents/uni-de/python-agent.md`), which the workflow agent registry does not load. Only built-in types are registered.
- Fix: briefs now say "Act as the agent defined in .claude/agents/<pack>/<name>.md (read it)" and drop `agentType`.
- Check: the relaunched run (wf_5c21d1ab-cf2) got past its first agent.

## E-013 (2026-12-10) Fix rounds ran out of wall time before committing
- Symptom: verify-loop fix agents for M2 rounds 1 and 2 returned with GREEN `make check` but uncommitted work, because the
  25-minute chaos suite was still running.
- Root cause: The fix brief required the chaos rerun before commit, and the agent turn ended first.
- Fix: The orchestrator finished by hand: two tests for the round-3 survivors, mutation proof, `make it` and `make chaos`, then commit.
- Lesson: L-007.

## E-012 (2026-12-10) A Txn with a wrongly typed cursor bricked the table
- Symptom: `append(data, Txn('job', 1, 12345))` committed v1; every later read raised `CorruptTable`.
- Root cause: The constructor and encoder did not check runtime types, and only the decoder did, so the writer could produce a log no reader accepts.
- Fix: `write_commit` encodes, then decodes, before `put_if_absent`; it refuses a commit no reader can decode (all action types).
- Check: 5 cases in tests/test_idempotent_append.py. Found by the idempotency verifier (round 1 and 2, flagged blocking).

## E-011 (2026-12-10) Directory LIST is not a point-in-time view
- Symptom (Fable design-review prototype): while one writer links commits in order, LIST shows version k+1 without k in 564 of 813 lists.
- Root cause: readdir over a changing directory is not a snapshot. S3 LIST has similar lag semantics.
- Fix: catch-up probes by GET; full loads GET 0..max(listed). Check: `test_load_snapshot_is_complete_when_a_lagging_list_hides_a_middle_version_once`.

## E-010 (2026-12-09) fsync before flush: commits durable at 0 bytes (found by Gemini 4 Neon)
- Symptom: A monkeypatched `os.fsync` saw the temp file at size 0, expecting 71 or 72. `make check` was green: no test looked at durability.
- Root cause: `open("wb")` is buffered. `os.fsync(f.fileno())` ran before `flush()`, so the bytes were still in Python's buffer and not yet in the OS.
- Fix: `f.flush()` before `os.fsync` (d5b42fa). Check: `test_local_write_fsyncs_the_temp_file_with_every_byte_in_it[put|put_if_absent]`.
  A verifier mutation (remove the flush) was CAUGHT in rounds 2 and 3.

## E-009 (2026-12-09) Trust boundary accepted wrongly typed values
- Symptom: `"timestamp_ms":"1000"` raised a bare `TypeError` later; `"nullable":"false"` silently became nullable=True;
  `True` passed as an int; a duplicate JSON key silently dropped an `Add`; deep nesting raised `RecursionError`.
- Root cause: `decode_commit` checked structure, not value types; `json.loads` resolves duplicate keys as last-wins.
- Fix: exact type checks via type hints, `object_pairs_hook` that rejects duplicate keys, and `RecursionError` mapped to `CorruptTable`
  (rounds 1 to 3). Action value ranges were bounded in 71b81ee. Check: 30+ decode cases plus a 200k-input fuzz run by the boundary verifier.

## E-008 (2026-12-09) A surviving mutation exposed an untested `delete` key check, and three later survivors exposed a gap check
- M4 (round 0): dropping `checked()` in `delete` passed all 136 tests. M29, M32 and M48 (round 2): the in-loop v0 check, the
  gap-in-target check and the negative-version bound all survived. All were killed by new tests in rounds 1 to 3.
- Lesson: L-004.

## E-007 (2026-12-09) mypy: constrained TypeVar rejects a union argument
- Symptom: `Value of type variable T cannot be Add | Remove | Protocol | Txn` in actions.py.
- Root cause: A constrained TypeVar (`TypeVar("T", A, B)`) must resolve to exactly one listed type; a union never matches.
- Fix: A bound TypeVar (`T: Add | Remove | Protocol | Txn | CommitInfo`). Check: mypy --strict in `make check`.

## E-006 (2026-12-09) Pre-commit ruff re-sorted imports that `make check` accepted
- Symptom: The hook's `ruff check --fix` moved `from lakelog...` imports into a different block in 9 test files, although `make check` passed.
- Root cause: isort first-party detection differed between whole-tree runs and per-file hook runs (`lakelog` lives in `src/`; `tests` is a package).
- Fix: `[tool.ruff.lint.isort] known-first-party = ["lakelog", "tests"]`. Check: hook and gate now agree (the commit passed both).

## E-005 (2026-12-09) Cannot create the GitHub repo from this session
- Symptom: `gh repo create` -> `does not have the correct permissions to execute CreateRepository`.
- Root cause: The session token is a GitHub App user token (`ghu_`) without repo-creation scope.
- Fix: The user created the empty public repo.
- Follow-up: `git push` -> 403, although `permissions.push` is true. Root cause: a GitHub App user token can write only to
  repos in the App's installation; the new repo is not in it. **Waiting on the user** to add the repo to the App's
  repository access. Commits stay local and green until then.
- Resolved (2026-12-10): pushed with a fine-grained token scoped to this repo (Contents and Workflows: read and write),
  passed through a credential helper for the push only, not stored in git config. The `ghu_` tokens still cannot push.

## E-004 (2026-12-09) `uvx` not on PATH with uv 0.12.0
- Fix: use `uv tool run`. Check: none needed; noted for agents.

## E-003 (2026-12-09) Parallel agent's file broke `make check`
- Symptom: `ruff format --check` failed on `scripts/capture_fixture.py`, written by T04 in parallel with T02.
- Root cause: The file was written before the formatter gate existed, and two agents had overlapping write paths.
- Fix: `ruff format`. Check: the pre-commit hook and CI `make check` now block unformatted files.
- Lesson: L-001.

## E-002 (2026-12-09) Official MinIO images cannot be pulled
- Symptom: `docker pull minio/minio` -> `denied`; `quay.io/minio/minio` -> `no such manifest`.
- Root cause: The MinIO community project is archived and its images are withdrawn (docs/sources/minio-conditional-writes.md).
- Fix: `pgsty/minio` pinned by digest (D-011). Check: `make up` fails loudly if the image disappears, and the premise test asserts the 412.

## E-001 (2026-12-09) `diagram-design`, `stack-diagram`, `prototype`, `blast-radius` reported as "kept project copy"
- Symptom: Unishare attach skipped 4 of its own skills.
- Root cause: Fresh upstream clones were linked first under the same names. Attach never replaces a project skill (by design).
- Fix: None needed. The fresh upstream versions are intended.
- Check: `tools/attach.py` prints every skip; this is recorded here.
