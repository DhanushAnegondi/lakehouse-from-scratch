# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0, M1, M2 done and merged to local main. M2: conflict checker (Fable), commit loop with rebase and bounded jittered retry,
  bounded catch-up (limit 1000, D-026), idempotent multi-Txn writer (all-or-nothing), `delete_where`.
- M2 reviews: 3 internal verify rounds, then Neon APPROVE WITH CHANGES (2 should-fix, 2 nits), all fixed test-first and re-verified by a 3-lens panel.
- Gates at the M2 merge: `make check` 511 passed; `make it` 31 passed; `make chaos` 6 passed in 17 min (16x500 LocalStore and MinIO).
- next: M3 (scan(as_of=ts), Parquet checkpoints every 10 commits, checkpoint-equivalence CI job, load under 2 s at 10k commits).

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
