# Delta Lake protocol: transaction log, actions, checkpoints, reconciliation

- URL: https://github.com/delta-io/delta/blob/master/PROTOCOL.md (fetched via raw.githubusercontent.com)
- Version: master branch; last commit touching the file cae6a9e54c, 2026-12-08. The file has no single version number (protocol versions are per table).
- Retrieved: 2026-12-09

## Quotes
> "Delta files are the unit of atomicity for a table, and are named using the next available version number, zero-padded to 20 digits."

> "Writers MUST never overwrite an existing log entry. When ever possible they should use atomic primitives of the underlying filesystem to ensure concurrent writers do not overwrite each other's entries."

> "Rather than list the entire directory, readers can locate a recent checkpoint by looking at the `_delta_log/_last_checkpoint` file."

> "The latest `protocol` action seen wins"

## Findings
- Log entries: `_delta_log/00000000000000000000.json`, newline-delimited JSON, one action per line. File for version v holds the atomic set of actions applied on top of v-1.
- Actions covered: `metaData` ("Subsequent `metaData` actions completely overwrite the current metadata"), `add`, `remove` (carries a timestamp, stays as a tombstone until expired), `protocol`, `txn` (appId + version, idempotent external writes), `commitInfo` (free-form provenance).
- Reconciliation: replay commits in ascending version. Latest `protocol` wins, latest `metaData` wins, `txn`: latest version per appId wins, `add`/`remove`: keep the newest reference per logical file (path + deletion vector id). A file cannot be in both `add` and `remove` sets. `commitInfo` only counts at the snapshot version. Snapshot reads use only `add`; `remove` tombstones exist for VACUUM.
- Checkpoints: stored in `_delta_log`, `n.checkpoint.parquet` for classic ones with `n` zero padded to 20. A checkpoint is the reconciled state up to that version. For time travel "the checkpoint used must not be newer than the time travel version". Multi-part checkpoints with missing parts must be ignored by readers.
- `_last_checkpoint` is JSON with `version`, `size`, optional `parts`, `sizeInBytes`, `numOfAddFiles`, `checkpointSchema`, `tags`, `checksum`.
- Zero padding makes lexicographic listing equal to version order.

## What lakelog does with this
lakelog copies a subset: JSON commits `_log/<20-digit>.json` with `metaData`, `add`, `remove`, `txn`, `commitInfo`; a checkpoint every N commits plus `_last_checkpoint`; snapshot = reconcile (latest per path, remove wins over older add). Not copied (out of scope, state in the design doc): deletion vectors, domainMetadata, V2 checkpoints, catalog-managed tables, `protocol` features beyond a version number.
