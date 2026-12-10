# M3 code review: Gemini 4 Neon (second opinion)

- Reviewer: Gemini 4 Neon (provider reported `gemini-4-neon-high`), via `delegate_task`
- Target: branch `m3-checkpoints` at `8a02a3d`, `git diff main..HEAD -- src tests Makefile .github`
- Date: 2026-12-10
- Verdict: **APPROVE WITH CHANGES** (0 blocking, 4 should-fix, 3 nits)

## Checks run by the reviewer
- `make check`: 674 passed. `make equivalence`: 10 passed.
- No path was found where a reader returns a wrong snapshot or a wrong `as_of` version under: stale, regressed or missing pointers; torn
  or corrupt Parquet; checkpoints ahead of the log; concurrent checkpointers; a crash between the parquet and the pointer; pinned reads;
  Unknown actions and the protocol gate; nested field ids; a clock that goes backward.
- The commit hook cannot fail a durable commit or cause a double commit. Every loop that waits on writers is bounded (L-009).

## Findings
1. **[should-fix]** `log.py` `_pointer`: a pointer holding an integer of 250+ digits passes the guard and builds a file name longer than
   255 bytes. `LocalStore.get` then raises `OSError(ENAMETOOLONG)` and the read fails instead of falling back. Fix: `0 <= version < 2**63`
   in `_pointer` and in `_pinned`.
2. **[should-fix]** `log.py` `version_at`: when commit 0 is missing below the latest version, `as_of` leaks `NotFound` instead of
   `CorruptTable` (design 03 line 47).
3. **[should-fix]** `table.py` `_checkpoint_at`: if `catch_up` stops early on a missed GET, `snap.version < version` and the hook writes a
   checkpoint at the wrong version and moves the pointer back without a WARNING. Design 03 line 98 says "if it is not v, skip with
   WARNING". The round-2 fix had removed that guard as unreachable. Repro: a store that misses one GET leaves the pointer at 7, regressed
   from 9.
4. **[should-fix]** The chaos addition O8 (design 03 section 6: fold incrementally and compare every multiple of K with a pinned load, and
   a cold latest load with the final fold) is not implemented.
5. **[nit]** `CommitInfo.commit_id` and `Protocol.min_writer_version` are not Arrow-safe checked. A hand-written commit with them passes
   `write_commit` and then breaks `encode_checkpoint`.
6. **[nit]** `decode_checkpoint` accepts a negative `header.version` and a path that is both an add and a tombstone.
7. **[nit]** `Table._commit` hook condition has no `version > 0` (design line 97).

## Disposition
- 1, 2, 3, 5, 6: accepted, fixed test-first in 40a938c (fix-neon-red.txt and fix-neon-green.txt).
- 4: accepted, O8 added to the chaos oracle in f66529c. The Fable re-verify showed that O8 passed when no checkpoint was ever used, so 7d8cd10
  also requires a valid checkpoint at every multiple of K.
- 7: won't fix. Round 3 removed `version > 0` on purpose as dead code (N3): `Table.create` calls `commit()` directly, so `_commit` never
  sees v0, and a mutant of it survives every test.
