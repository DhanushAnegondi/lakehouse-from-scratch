# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0-M4 done and merged to local main. M4: `add_column` and `rename_column` by field id (the first rename bumps the writer protocol to 2);
  old files projected by `PARQUET:field_id`; per-leaf stats in `Add.stats`; `scan(filter=)` and `delete_where(filter)` with
  conservative pruning (97% skipped on the clustered fixture, equal to DuckDB).
- M4 reviews (trimmed loop, PLAN section 10): one Fable design review; one Fable verify lens (80-seed fuzz with 0 mismatches, 10/10 mutants
  caught); Neon APPROVE WITH CHANGES (1 should-fix, 2 nits), all fixed.
- Gates at the M4 merge: `make check` 948; `make it` 34; `make chaos` 6 passed in 35 min (on ed4625f; the fixes since then do not touch
  commit, conflict or store code).
- D-032: stats push the committer checkpoint to ~31% on MinIO, so M5's `maintain` unit takes over checkpoints (ADR-003 option B).
- next: M5 (Wikimedia ingest job with txn and cursor; the `maintain` unit: compact, checkpoint, vacuum; data-quality reconciliation).

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
