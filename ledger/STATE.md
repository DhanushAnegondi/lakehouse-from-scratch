# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0 done. M1 on branch `m1-log-replay` (HEAD 71b81ee): 239 unit/property tests + 30 MinIO integration tests green.
- M1 review: Neon REJECT (2 blockers) -> 3-round fix-and-verify workflow -> round 4 hardening. Neon re-review of HEAD running.
- next: on Neon APPROVE, merge `m1-log-replay` into main. Then M2 (T20 is mostly done already: S3Store runs in `make it`; T21 conflict checker on Fable).

## Tests
- `make check`: 239 passed. `make it`: 30 passed (26 S3 contract cases + 2 premise + 2 new).

## Waiting on the user
- GitHub push returns 403: add `lakehouse-from-scratch` to the GitHub App installation's repository access (E-005).
- Confirm the README template (D-005).
