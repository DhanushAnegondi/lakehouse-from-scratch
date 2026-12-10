# M2 code review: Gemini 4 Neon (second opinion)

- Reviewer: Gemini 4 Neon (provider reported `gemini-4-neon-high`), via `delegate_task`
- Target: branch `m2-concurrency` at `f74910e`, `git diff main..HEAD -- src tests`
- Date: 2026-12-10
- Verdict: **APPROVE WITH CHANGES**

## Findings

1. **[should-fix]** A commit with several `Txn` actions is skipped as soon as the first one is already
   committed (`commit.py` `committed_txn`). The other apps' `Txn`s and the data are dropped silently, and a
   `ConcurrentTransaction` on another app is masked.
   Repro: `Transaction(snap, (Add("data/ab.parquet", 10), Txn("app_a", 5), Txn("app_b", 1)), "append")` with
   `snap.txns == {"app_a": Txn("app_a", 5)}` returns `None`.
   Fix asked: skip only when every `Txn` is committed; on partial overlap raise `ConcurrentTransaction`.
2. **[should-fix]** `catch_up()` probes `GET v+1, v+2, ...` with no bound. A warm `Table` handle whose
   GETs are slower than the writers' commit rate never returns from `snapshot()`, and `commit()` never
   reaches `max_attempts`.
   Repro: writer commits every 5 ms, reader GET delay 15 ms, guard at 25 GETs: both `snapshot()` and
   `commit(..., RetryPolicy(max_attempts=2))` spin.
   Fix asked: bound `catch_up()` and return the consistent snapshot reached at the cap.
3. **[nit]** `_flat_json()` compares with `!=` against the default `True`, so `data_change=1` is dropped
   as "default" and passes the round-trip check, while `data_change=0` is rejected.
4. **[nit]** `RetryPolicy` has no bounds: `max_attempts=0` still runs one attempt; `base_ms << (attempt-1)`
   grows without limit.

## Checks the reviewer ran

- `make check`: 492 passed. `make it` on MinIO: 31 passed.
- Custom 9-thread race on LocalStore with 20% injected lost acks, NULL rows under concurrent
  `delete_where`, twin `app_id` writers, concurrent `scan()` and `history()`: 86 commits, 15 lost acks
  resolved, oracle O1-O7 and null preservation held.
- Audited and found sound: the conflict matrix and the blind-append departure under `serializable`,
  stale-remove prevention, `commit_id` resolution, timestamp monotonicity after rebase, `delete_where`
  null handling, and snapshot cache immutability.

## Disposition

All four findings accepted and fixed test-first. See `fix-neon-red.txt`, `fix-neon-green.txt` and
ledger D-026.
