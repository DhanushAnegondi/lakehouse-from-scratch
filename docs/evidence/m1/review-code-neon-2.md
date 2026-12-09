# M1 code re-review: Gemini 4 Neon at 71b81ee

Verdict: **APPROVE**. All 7 earlier findings were reproduced and are **FIXED**:

| # | Output at 71b81ee |
|---|---|
| 1 | `F1 (fsync after flush): synced_sizes=[72], expected=[72], ok=True` |
| 2 | `F2: {'ts_str','nullable_str','bool_as_int','add_size_bool','proto_reader_bool'} -> all CorruptTable` |
| 3 | `F3 (writer gate before data put): err=UnsupportedProtocol, data_files=[], ok=True` |
| 4 | `F4 (checked_prefix & delete): list={'ValueError'}, delete={'ValueError'}, ok=True` |
| 5 | `F5 (history shared validation): gap, backward_ts, equal_ts -> CorruptTable` |
| 6 | `F6 (S3 409 & prefix): non_conflict_409=OperationAborted, prefixes=('a/', '', '')` |
| 7 | `F7 nits: unicode_versions=[], get_dir=NotFound, empty_struct=ValueError, list_race ok` |

Regression hunt: make check 239 passed; make it 30 passed on MinIO; lakelog's own logs (nested structs, stats, cursor,
size=0, Remove, Txn) are never rejected by the stricter decoder. New: 2 nits (history NotFound on empty log;
next_field_id >= 1). Both were fixed test-first in the next commit.
