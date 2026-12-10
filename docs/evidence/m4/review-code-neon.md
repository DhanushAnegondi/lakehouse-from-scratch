# M4 code review: Gemini 4 Neon (second opinion)

- Reviewer: Gemini 4 Neon (provider reported `gemini-4-neon-high`), via `delegate_task` (two runs failed on quota first, E-017)
- Target: branch `m4-schema-stats` at `d37777a`, `git diff main..HEAD -- src tests`
- Date: 2026-12-10
- Verdict: **APPROVE WITH CHANGES** (0 blocking, 1 should-fix, 2 nits)

## Checks run by the reviewer (zero discrepancies against PyArrow full scans and DuckDB)
- `make check`: 939 passed.
- Stats and pruning: these cases were tested:
  - string bounds at U+D7FF to U+E000 and at U+10FFFF, NUL, combining characters and ZWJ emoji;
  - int64 at its bounds;
  - bool with every op;
  - SQL null semantics;
  - 3-level null struct parents and multi-chunk tables;
  - 15 hostile stats payloads.
- Schema evolution: 3-level nested renames, a sibling swap, a child renamed to its parent's name, name reuse with a different type,
  multi-row-group old files, time travel with filters, `delete_where` under the current schema, and the protocol bump on the first rename only.
- Concurrency: schema commits against rival appends, deletes and evolutions. A serializable `delete_where` that rebases over appends
  whose stats rule out its filter is serializable in commit order, and the relaxed O6 is sound.
- Checkpoints: stats, evolved Metadata and `Protocol(1, 2)` round-trip.

## Findings
1. **[should-fix]** `table.py` `_field_id` and `_project`: three kinds of corrupt file do not raise `CorruptTable`:
   - a non-integer `PARQUET:field_id` leaks a raw ValueError;
   - a duplicate field id silently overwrites a column;
   - a missing id is null-filled even for a non-nullable or nested target.
2. **[nit]** `stats.resolve`: `bytes` is accepted as a sequence of ints for `in`. A lone-surrogate string passes resolve and then fails late
   in Arrow with UnicodeEncodeError.
3. **[nit]** Coverage and doc gaps:
   - no positive unit test for the relaxed O6;
   - the bool ordering ops are excluded from the stats property;
   - D-031 says "first 32 leaves", but the design and code record every leaf.
- Pre-existing note (M2 oracle): O6 compares the scanned rows with the model only at the end. A lost delete that a later delete on the same
  bucket masks would pass.

## Disposition
All three are accepted and fixed test-first (fix-neon-red.txt, fix-neon-green.txt). The pre-existing O6 note goes to M6 T61 (chaos).
