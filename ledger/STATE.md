# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0, M1 done (merged to local main 7101b61). M2 built on `m2-concurrency`: conflict checker (Fable), commit loop, rebase,
  idempotent txn writer, `delete_where`. Workflow verify loop ran 3 rounds; the orchestrator finished the last fixes.
- Gates at M2 HEAD: `make check` 492 passed; `make it` 31 passed; `make chaos` 6 passed in 19 min (16x500 LocalStore and MinIO, oracle O1-O7).
- next: Neon review of M2, then merge. Then M3 (time travel by timestamp, Parquet checkpoints) and M4 (schema evolution, stats pruning).

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
