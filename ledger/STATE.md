# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0-M5 done and merged to local main. M5: `jobs/ingest_wikimedia.py` is a crash-only SSE ingest:
  - Txn(app, batch counter, cursor); the cursor keeps each datacenter's newest stamp;
  - a 5 s resume lookback, because the live server skips same-millisecond events;
  - dedupe inside a batch and through a table probe.
- `jobs/maintain.py` runs compact -> checkpoint (cold load; the committer hook is gone, D-032) -> retention vacuum (7 days, floor 1 h).
- `jobs/dq.py` runs checks C1-C6 against DuckDB and the cursors. A live smoke run ingested 469 rows: 469 distinct ids, reconciled.
- M5 reviews:
  - the Fable design review caught a BLOCKING premise error: the live resume skips events (D-033, G-008);
  - one Fable verify lens found 4 should-fix;
  - Neon APPROVE WITH CHANGES had 2 blocking (multi-DC cursor, checkpoint repair) and 2 should-fix; all were fixed and Fable re-verified.
- Gates at the M5 merge: `make check` 1077; `make it` 36; `make chaos` 6 passed in 19 min. O8 was bounded after it went quadratic (L-013).
- Watch: `test_threads_racing_appends_and_deletes_keep_every_invariant[memory]` failed once in two runs (timing); check it in M6.
- next: M6 per PLAN section 10:
  - T61 chaos covers the 5 spec failure modes plus kill and drop mid-put, with no 50-scenario target;
  - T62 benchmarks;
  - T60 vacuum is already done in M5.
  Then M7: README, figures from results/evidence-pack, demo.

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
