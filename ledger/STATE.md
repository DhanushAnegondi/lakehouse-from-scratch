# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0-M7 done, merged to main and pushed to GitHub with every milestone branch (E-005 resolved). Stretch S1-S3 not started.
- M6: 29 fault scenarios for the spec's 5 failure modes + kill/drop mid-put (tests/chaos/test_faults.py); bench/run.py + make bench;
  SLOs in docs/evidence/m6/slo.md: commit p99 24 ms on MinIO, 10k-commit load 177 ms with a checkpoint, 0 lost commits; the
  "within 5 attempts" target is missed at 8 and 16 saturated writers (D-035). D-034 Txn-less retry caveat; D-036.
- M7: README.md (evidence-led, caveats first, postmortem D-033), docs/figures (audited, pipeline figure added), make demo + smoke test.
  Final panel: Fable fact-check FAIL -> fixed (E-020, L-016); Opus and Neon APPROVE WITH CHANGES -> code fixed test-first (D-037).
- Gates at the M7 merge (7244439 code): make check 1094; make it 36; make chaos 35 in 18 min; make equivalence 12; README 104 links OK.
- Open, small: 4 figure drawing nits (docs/evidence/m7/figures-audit.md "Open figure nits"); dq e2e capture predates two dq fixes;
  the lookback-0 mutation from design 05 was never captured.
- README: Data section (source, schema, cleaning, live-run counts) and a milestone and merge table added; CI badge replaces
  the "CI has not run" caveat.
- next: check the first CI run on main; stretch only after it is green.
  Stretch only after that: S1 catalog CAS on Postgres, group commit for the W>=8 tail (D-035).

## Waiting on the user
- Confirm the README template (D-005).
