# Reviewer brief

## What this project is
`lakelog`: a mini Delta Lake in Python. JSON commit log on object storage, put-if-absent commits, optimistic
concurrency, snapshots, time travel, checkpoints, stats pruning and vacuum. Spec: `PLAN.md`; invariants in §3.

## What good means here
- Each of the 8 invariants in PLAN §3 has a test that fails if the invariant breaks.
- Storage is touched only through `ObjectStore`. Replay is pure. No hidden global state.
- Lazy-senior code (ponytail): the smallest code that holds the invariant. No speculative layers.

## Checks the reviewer must run
- `make check` and the milestone's own done-when command; read the output, not the claim.
- Look for: write-then-check commits, retry with stale removes, listing-order dependence, vacuum without
  retention, truncated string stats treated as exact, wall-clock timestamps that can go backward.
- Mutation: break one invariant line and confirm a test fails.
