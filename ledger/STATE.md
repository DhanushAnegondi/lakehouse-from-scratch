# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0-M3 done and merged to local main. M3: `snapshot(as_of=)` (binary search, D-009 amended), Parquet checkpoints every K=10 by the
  committer (best effort, parts then pointer), validated reads with fallback, the `make equivalence` CI job, chaos oracle O8.
- M3 reviews: 3 rounds of a 5-lens panel, a round-3 repair with re-verify, then Neon APPROVE WITH CHANGES (4 should-fix, 3 nits). All fixed
  except nit 7 (dead code); D-029 accepts a log restore that keeps commit 0 (runbook).
- Gates at the M3 merge: `make check` 692; `make it` 33; `make chaos` 6 passed in 29 min (with O8). 10k-commit cold load 61 ms on
  LocalStore and 114 ms on MinIO, 14 GETs and 0 LIST. Hook cost ~19-25% on MinIO (D-028, at the trigger's edge).
- Process from M4 on: PLAN section 10 (trimmed loop, D-030). results/evidence-pack belongs to another session; ruff skips it.
- next: M4 (T40 schema evolution by field id, T41 per-file stats plus `scan(filter=)` pruning, >= 90% skip, DuckDB oracle).

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
