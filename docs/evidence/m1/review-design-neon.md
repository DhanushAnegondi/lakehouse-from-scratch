# M1 design review: Gemini 4 Neon (independent second opinion)

Reviewer: gemini-4-neon-high (Antigravity). Read-only. Doc: docs/design/01-log.md. Verdict: **APPROVE WITH CHANGES**.

| # | Severity | Finding | Fix |
|---|---|---|---|
| 1 | blocking | S3Store's 412 byte-compare breaks the ObjectStore contract: identical-bytes racers all "win" on S3 but not on Memory or Local | `put_if_absent` always raises `VersionExists`; `commit()` checks `commit_id` on `VersionExists` |
| 2 | blocking | `Metadata` equality ignores `PARQUET:field_id` (pa.Schema `__eq__` drops metadata) | Custom equality with `check_metadata=True`, or a typed JSON schema |
| 3 | should-fix | LocalStore temp leaks on a lost race; no directory fsync on `put`; `list` on a missing dir | `finally: unlink(temp)`, fsync parent dirs, return `[]`, vacuum sweeps temp files |
| 4 | should-fix | Protocol check runs after decode, so a newer-protocol log shows as `CorruptTable` | Check `Protocol` before rejecting unknown tags, and during the fold |
| 5 | should-fix | Base64 IPC schema contradicts D-002 "debuggable with cat"; no `next_field_id`; nested ids unassigned | Readable JSON schema (~50 LOC) or amend D-002; add `next_field_id` |
| 6 | should-fix | `Operation` literal too narrow; no `read_predicate` hook for M2; Add-after-Remove must clear the tombstone (M3/M6) | `operation: str`; add `read_predicate` to the M2 plug-in; `tombstones.pop` on Add |
| 7 | nit | Replay does not reject non-monotonic timestamps; small fixes in formulas | Guard in replay |
