# Delta Lake: in-commit timestamps and timestamp time travel

- URLs:
  - https://github.com/delta-io/delta/blob/master/PROTOCOL.md, section "In-Commit Timestamps" (master, last change to file cae6a9e54c, 2026-12-08)
  - https://docs.delta.io/delta-batch/ , section "Query an older snapshot of a table (time travel)" (Delta Lake OSS docs, no version shown)
- Retrieved: 2026-12-09

## Quotes
Protocol:
> "The In-Commit Timestamps writer feature strongly associates a monotonically increasing timestamp with each commit by storing it in the commit's metadata."

Protocol, the monotonic rule (writer requirement 3):
> "One millisecond later than the previous commit's `inCommitTimestamp`"

(`inCommitTimestamp` is "the larger of two values": the time the writer attempted the commit, or previous commit's `inCommitTimestamp` + 1 ms.)

docs.delta.io, without ICT the timestamp is the log file's:
> "The timestamp of each version N depends on the timestamp of the log file corresponding to the version N in Delta table log."

## Findings
- ICT: `commitInfo` must be the first action in the commit and must include `inCommitTimestamp` (long, ms since epoch). Enabled by table property `delta.enableInCommitTimestamps` and writer feature `inCommitTimestamp`.
- Readers should use `inCommitTimestamp` for time travel and DESCRIBE HISTORY. For commits before ICT was enabled, use the file modification time, tracked via `delta.inCommitTimestampEnablementVersion` and `delta.inCommitTimestampEnablementTimestamp`.
- Docs warn that timestamp time travel "can break if you copy the entire Delta table directory to a new location" because file times change; version time travel is unaffected.
- Time travel syntax: `TIMESTAMP AS OF <ts expr>` / `VERSION AS OF <n>`; Python options `timestampAsOf`, `versionAsOf`. A version needs its log and data files retained (default log retention 30 days, deleted-file retention 7 days).
- Unverified: the exact resolution rule for a timestamp that falls between two commits (the commit with greatest timestamp <= X) and the handling of a timestamp later than the last commit. Checked: PROTOCOL.md (only the ICT enablement-boundary rule: use versions >= enablementVersion when X >= enablementTimestamp) and docs.delta.io/delta-batch. The docs do not state it, so lakelog must define and document its own rule.

## What lakelog does with this
lakelog stamps every commit with `commitInfo.timestamp_ms = max(now_ms, previous + 1)` (the ICT rule), so commit time is monotonic regardless of the object store's LastModified. Timestamp time travel resolves to the highest version whose timestamp is <= X (lakelog's own documented rule, since Delta's docs do not state it); versions are authoritative, timestamps are a convenience.
