# M5 code review: Gemini 4 Neon (second opinion)

- Reviewer: Gemini 4 Neon (provider reported `gemini-4-neon-high`), via `delegate_task`
- Target: branch `m5-pipeline` at `613fb36`, `git diff main..HEAD -- src jobs tests Makefile`
- Date: 2026-12-10
- Verdict: **APPROVE WITH CHANGES** (2 blocking, 2 should-fix, 3 nits)

## Checks run by the reviewer
- `make check`: 1043 passed.
- 150 kill/restart cuts across the fixture at every same-millisecond and out-of-order boundary, at `before_put`, `after_put` and
  `after_commit`: 0 losses and 0 duplicates.
- Sound:
  - compaction vs blind append (both commit);
  - compaction vs `delete_where` (conflicts on picked or read files; a clean rebase on disjoint files);
  - vacuum retention (LIST before the cold load, 1 h floor, `_log/` untouched);
  - pointer-first pinned anchoring;
  - twin-writer fencing.

## Findings
- **B1 [blocking]** `jobs/ingest_wikimedia.py` `cursor_ms` uses `min` over a multi-datacenter SSE id (eqiad and codfw). When one DC is
  quiet for more than an hour, `_check_gap` raises a false `SourceGap` (exit 2) on a healthy stream. On replay, the active DC's cursor can
  also move backward (-1,640 ms on the real fixture). Fix: `max` for stream-head time, and an `advance_cursor` that keeps the highest
  timestamp per (topic, partition).
- **B2 [blocking]** `Table.checkpoint()` skips when the pointer already equals the latest version, so a corrupt or missing pointed
  checkpoint is never repaired by `make maintain` (D-027's overwrite-repairs property). Fix: skip only if that checkpoint validates.
- **SF1 [should-fix]** `SseSource.events()`:
  - repeated short disconnects walk `Last-Event-ID` backward by a lookback each time;
  - an unparsable first resumed frame clears the gap check.
- **SF2 [should-fix]** `jobs/dq.py`:
  - a typo in `--source` silently passes;
  - a commit missing below a checkpoint raises an uncaught NotFound;
  - C4 passes a batch whose cursor is missing.
- **N1** `store_at("s3://b/p/t/")` gives an empty table name.
- **N2** `normal_dt` does not zero-pad years below 1000.
- **N3** `_pair` coerces falsy non-dicts.

Repro scripts: copied to the session scratchpad (`neon-m5/`).

## Disposition
All accepted and fixed test-first, with a re-verify because two findings were blocking (PLAN section 10).
