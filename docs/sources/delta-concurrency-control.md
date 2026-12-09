# Delta Lake concurrency control and isolation levels

- URLs:
  - https://docs.delta.io/concurrency-control/ (served at /latest/concurrency-control.html; Delta Lake OSS docs, no version shown on page)
  - https://docs.databricks.com/aws/en/optimizations/isolation/isolation-levels (Databricks on AWS docs, no version shown; markdown twin at the same path + `.md`)
- Retrieved: 2026-12-09

## Quotes
docs.delta.io:
> "Before committing the changes, checks whether the proposed changes conflict with any other changes that may have been concurrently committed since the snapshot that was read."

docs.delta.io, ConcurrentAppendException:
> "This exception occurs when a concurrent operation adds files in the same partition (or anywhere in an unpartitioned table) that your operation reads."

Databricks:
> "Ensures that only write operations (not reads) are serializable."

## Findings (conflict types, all from docs.delta.io)
- ConcurrentAppendException: concurrent op added files in a partition your op reads.
- ConcurrentDeleteReadException: concurrent op deleted a file your op read (rewrite via DELETE/UPDATE/MERGE).
- ConcurrentDeleteDeleteException: concurrent op deleted a file your op also deletes (e.g. two compactions of the same files).
- MetadataChangedException: concurrent txn updated table metadata (ALTER TABLE, schema-changing writes).
- ProtocolChangedException: table upgraded to a new protocol, or concurrent create/replace, or writes to an empty path.
- ConcurrentTransactionException: same streaming checkpoint location run twice concurrently (same `txn` appId).
- Write-pair table (docs.delta.io): INSERT vs INSERT "Cannot conflict"; INSERT vs UPDATE/DELETE/MERGE "Can conflict"; UPDATE/DELETE/MERGE vs itself "Can conflict"; COMPACTION (dataChange=false) vs INSERT "Cannot conflict", vs UPDATE/DELETE/MERGE and vs COMPACTION "Can conflict". Whether "can conflict" fires depends on whether the two ops touch the same files.
- Isolation: WriteSerializable (default) lets a DELETE/UPDATE/MERGE that started before a concurrent insert still commit after it, so table contents can differ from replaying history order. Serializable fails that case with a conflict. Under Serializable "Appends that don't read the table never conflict under WriteSerializable but can conflict under Serializable."
- Not stated on these pages: how the conflict check is implemented (it is described only as "checks whether the proposed changes conflict"). The mechanism that makes the commit atomic (put-if-absent on the next version file) is in the protocol card, not here.

## What lakelog does with this
Optimistic loop: read snapshot at version v, stage new data files, try to write v+1 with put-if-absent; on 412 reload the commits v+1..latest and check them against this transaction's read set. lakelog implements a small version of the checks: append vs append never conflicts; a delete/rewrite conflicts with a concurrent commit that added or removed files in its read set (same file set, per the doc); metadata change conflicts with everything; same `txn` appId conflicts. Default isolation is WriteSerializable; Serializable is not implemented unless the design doc says so.
