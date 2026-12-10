# 2026-12-10

- M2 workflow wf_880f26f8-27b (18 agents): design gate (Opus) + Fable and Opus design reviews, RED tests (Opus), conflict checker (Fable),
  commit loop/txn/delete_where (Opus), 3 verify rounds (serializability, idempotency, tests lenses) with 2 fix rounds.
- Orchestrator finished fix rounds 1-2 (uncommitted at turn end), added tests for survivors X27 and X29, proved both mutants killed.
- `make chaos`: 6 passed in 1147 s.
- Neon M2 review (gemini-4-neon-high): APPROVE WITH CHANGES, 2 should-fix (multi-Txn partial skip, unbounded catch_up), 2 nits
  (`data_change=1` default check, RetryPolicy bounds). Saved to docs/evidence/m2/review-code-neon.md.
- Push retried: still 403 (E-005).
- Workflow m2-neon-fixes failed on agentType (E-014); relaunched as wf_5c21d1ab-cf2 (fix -> 3-lens verify -> repair).
- wf_5c21d1ab-cf2 (5 agents): fixed F1-F4 test-first (red: 13 failed). The Fable/Opus panel returned 4 nits; the repair round fixed them
  (duplicate app_id refused before the skip decision, design doc updated for the catch_up limit, D-026 added, firehose guard headroom).
  make check: 511 passed.
- Gates after the Neon fixes: make check 511, make it 31, make chaos 6 passed (16 min 48 s). Committed 4d8c32d; merged M2 to main
  (f8eed99, --no-ff). Push still 403.
- M3 started on branch m3-checkpoints: workflow wf_71808695-f54 (design gate with Fable and Opus reviews -> RED tests -> build
  -> CI equivalence job (Sonnet) -> 5-lens verify loop, up to 3 rounds).
- wf_71808695-f54 finished (24 agents, 3.3M tokens, 3 h 25 min). Commits: design 7fb2560 and 5a7bb96, build 38395b2, fix rounds
  27f9a03 and 7a56e79. Verify rounds: 7/7/2 non-nit findings, then 2 should-fix (a stale-handle checkpoint after a table reset, and the
  `_anchor` multi-candidate test gap).
- Wrote D-027 (M3 design, D-009 amended), D-028 (hook cost), E-015, E-016, L-010.
- results/evidence-pack/ is untracked. Another session made it (06:01 UTC, "as-built architecture at 7a56e79"). Left untouched and not committed.
- Repair workflow wf_252d9278-fd8 started: fix the round-3 findings, then a Fable and Opus re-verify.
- wf_252d9278-fd8: round-3 repair bb002c4. The S1 check uses commit 0's table_id: the asked (timestamp, commit_id) check could not fire on the
  repro. Fold bd4942a. Re-verify: Fable found that a restore keeping commit 0 still slips past (D-029, accepted with a runbook line) and that
  an explicit checkpoint() from a handle ahead of a reset table raises NotFound forever. The orchestrator fixed the second test-first and
  corrected the ADR-003 cost to ~19-25% (at the trigger's edge).
- The agents committed through clean worktrees because the other session's results/ failed ruff. Added `results/` to .git/info/exclude
  (local only; ruff respects it), so make check is green in the shared tree.
