# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0-M6 done and merged to local main. M5: crash-only Wikimedia SSE ingest (Txn cursor, 5 s resume lookback, dedupe), `jobs/maintain.py`
  (compact -> checkpoint from a cold load -> retention vacuum), `jobs/dq.py` (C1-C6). D-033.
- M6: `tests/chaos/test_faults.py` covers the spec's 5 failure modes + kill and drop mid-put: 29 scenarios on LocalStore and MinIO,
  every one checked by the O1-O8 oracle, 10/10 mutants killed. The flaky compact assertion is fixed (E-018).
  `bench/run.py` + `make bench` -> `bench/results.json`; SLO table in `docs/evidence/m6/slo.md`:
  commit p99 24 ms on MinIO (pass), 10k-commit load 177 ms with a checkpoint (pass), 0 lost commits (pass),
  "within 5 attempts" missed at 8 and 16 saturated writers (D-035, structural), checkpoints stay in maintain (D-036).
  A Txn-less append retried after an unknown outcome can land twice (D-034); the README must say so.
- M6 review: Neon APPROVE WITH CHANGES (0 blocking, 7 should-fix, 6 nits), all fixed in 05114d6.
- Gates at the M6 merge: `make check` 1077; `make it` 36; `make chaos` 35 passed in 17 min; full `make bench` on a01b460.
- next: M7 per PLAN section 10: copy results/evidence-pack/figures to docs/figures; demo from results/evidence-pack/table_demo.py
  (LocalStore and MinIO); as-built stack diagram; detailed README with evidence (SLO table, chaos report, D-034/D-035 caveats);
  final review panel.

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
