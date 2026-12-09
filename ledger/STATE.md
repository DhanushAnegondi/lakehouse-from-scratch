# STATE

Rewrite in place at every stage end. 8 KB max. History goes in `ledger/<date>/logs.md`.

## Status
- M0 done (commit 6afaeca): tooling, plan, ledger, scaffold, premise test (412 on MinIO), source cards, data fixture.
- M1: T10 design written (`docs/design/01-log.md`). Under review by data-reviewer (Opus) and Gemini 4 Neon.
- next: fold the review findings into the design, then T11 (RED tests) and T12 (build).

## Tests
- `make check` green (1 unit test). `make it` green (2 MinIO premise tests).

## Findings
- Official MinIO images are withdrawn; using pgsty/minio pinned by digest (D-011).

## Waiting on the user
- Add `lakehouse-from-scratch` to the GitHub App installation (push 403, E-005). The repo exists and is empty.
- Confirm the README template (D-005).

## U-turns

## Dead ends
