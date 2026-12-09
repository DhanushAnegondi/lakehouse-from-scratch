# M1 code review: Gemini 4 Neon (independent second opinion)

Commit 30c1e2c. Verdict: **REJECT** (2 blocking). `make check` was green, which shows a green suite alone was not enough.

| # | Severity | Finding | Repro / fix |
|---|---|---|---|
| 1 | **blocking** | `LocalStore._write` fsyncs before `flush()`: every commit under 8 KB is fsynced at **0 bytes**, so power loss can leave a 0-byte commit owning its version | Monkeypatched `os.fsync` saw size `[0]`, expected `[71]`. Fix: `f.flush()` before `os.fsync` |
| 2 | **blocking** | `decode_commit` does not type-check values: `"timestamp_ms":"1000"` gives a `TypeError`, `"nullable":"false"` silently becomes nullable=True, `True` passes as an int | Exact runtime type checks, so decode always raises `CorruptTable` |
| 3 | should-fix | `append` writes an orphan Parquet file before the writer-version gate; the test does not assert `data/` is empty | Gate before the data put, and assert no files |
| 4 | should-fix | `checked_prefix` accepts `/a`, `..`, `a/..`; the contract test skips `delete` and `list` | Reject those prefixes; extend the contract |
| 5 | should-fix | `history()` ignores gaps and backward timestamps that `snapshot()` rejects | Share the validation |
| 6 | should-fix | S3 retries any 409, not only `ConditionalRequestConflict`; prefix not normalised (`//`) | Check `Error.Code`; strip `/` |
| 7 | nit | `\d{20}` matches Unicode digits; `list` races deletes; `get` on a directory; empty struct; two weak tests | See thread |
