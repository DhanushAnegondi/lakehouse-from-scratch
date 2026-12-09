# M1 design review: data-reviewer (Opus 5.5)

Verdict: **APPROVE WITH CHANGES**. No blockers. Four wire-format items must be folded in before T11.

Prototype output (scripts in `prototypes/`, pyarrow 26.0.1, ext4):

```
link_race.py   threads 16x200 rounds: exactly-one-winner rounds=200 torn_reads=0 temp_left=0
               procs   16x30 rounds:  exactly-one-winner rounds=30 torn_reads=0 temp_left=0
schema_wire.py A ipc-b64: bytes=3160 roundtrip=True | B json: bytes=1273 roundtrip=True | decode us/op A=29.0 B=91.3
fixture        meta.offset is NOT monotonic (drops at row 144: 6652847045 -> 2230017768)
```

| # | Severity | Finding | Fix |
|---|---|---|---|
| 1 | should-fix | Unknown action tag decodes to `CorruptTable` before `Protocol` is seen; writer never checks `min_writer_version` | `Unknown(tag)`; replay raises `UnsupportedProtocol`; `commit()` checks the writer version |
| 2 | should-fix | Vacuum cannot age orphan files: `list` returns names only | `list` returns `(key, mtime_ms)` from storage, not from the writer's clock |
| 3 | should-fix | `Txn.version = meta.offset` loses data, because the offset goes backward | `Txn.version` = the job's own batch counter; optional `Txn.cursor` holds the SSE id |
| 4 | should-fix | Nested fields get no ids in M1 | Number every field depth-first at `create` (~6 lines) |
| 5 | should-fix | Base64 schema undercuts "debuggable with cat" | JSON field list with a closed type set (~14 lines, 2.5x smaller) |
| 6 | should-fix | No crash table; "no M1 signature changes" is false | Crash table; "additive, defaulted changes only" |
| 7 | nit | A blind append must still conflict with a winner's Metadata, Protocol, or same-app Txn | M2 rule |
| 8 | nit | Tombstone rules undefined | Define now |
| 9 | nit | Temp files can leak; temp names must be uuid4 | Vacuum sweeps temp files |
| 10 | nit | A future-dated clock pins every later stamp | Record in D-009; M3 test |
