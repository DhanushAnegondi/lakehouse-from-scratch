# 02. Concurrency (M2 design gate)

Status: proposed (2026-12-09). Author: `data-architect` (T20-T23). Builds on [01-log.md](01-log.md), whose M2 plug-in rows bind
this design: **only defaulted parameters and defaulted fields**; no M1 public call site breaks. Cards: **C**
([concurrency](../sources/delta-concurrency-control.md)), **T** ([timestamps](../sources/delta-timestamps-time-travel.md)),
**S3** ([conditional writes](../sources/s3-conditional-writes.md)), **P** ([protocol](../sources/delta-protocol-log.md)).
Measured numbers come from a spike (`occ_spike.py`, section 6); everything else marked *estimate*.

M2 lets many writers commit to one table at once. Each commit claims `read.version + 1` with put-if-absent (M1). A loser reads
only the commits it missed, checks them against what it read, and either retries on top of them (rebase), skips (its `Txn` is
already in), or fails with a named conflict. A stale `Remove` is never written.

## 1. Shape additions (all defaulted)

| Where | Addition | Why, and how later milestones extend it |
|---|---|---|
| `Add`, `Remove` | `data_change: bool = True` | `False` marks a rewrite with the same rows (M5 compaction). Its `Add`s never count as new data in the append check (C: "COMPACTION (dataChange=false) vs INSERT Cannot conflict"). Its `Remove`s still count: the file is gone either way |
| `CommitInfo` | `read_version: int \| None = None` | The version the actions were computed from, kept across rebases. The model checker (section 6) needs it to rebuild the WriteSerializable order from the log alone. `None` for `create` and for M1 commits |
| Wire rule | A field equal to its declared default is left out (M1: "`None` fields are left out") | Every M1 commit encodes to the same bytes; `"data_change":true` never costs a byte. Decode defaults fill them back |
| `Transaction` (moves to `conflict.py`; `commit.py` re-exports it) | `read_files: frozenset[str] = frozenset()` | Paths whose rows the actions depend on. M2 `delete_where`: every live file it scanned (no stats, so all of them). M4: only the files that survive stats pruning |
| | `read_predicate: Predicate \| None = None`, `Predicate = Callable[[Add], bool]` | "May this added file hold rows my read would have seen?" `None` = read no rows (blind). M2 `delete_where` passes `lambda add: True` (no stats, every new file may match). **M4 extends it with no type change:** `lambda add: stats.may_match(add.stats, filter)`. In-memory only, never on the wire |
| | `isolation: Isolation = "write_serializable"`, `Isolation = Literal["write_serializable", "serializable"]` | Changes exactly one cell of the matrix (R4 x added files). Opt-in per call: `delete_where(..., isolation="serializable")` |
| `commit()` | `retry: RetryPolicy = RetryPolicy()`; returns `Version \| None` (`None` = skipped by `Txn`, section 5) | `RetryPolicy(max_attempts=100, base_ms=10, cap_ms=1000, rng=random.random, sleep=time.sleep)`, frozen. Tests inject `rng` and `sleep` |

The loser's own `Txn` is read from its actions (at most one per app, D-017), not duplicated as a field. "Winner is a blind append"
is derived, not stored: a commit with no `Remove`, `Metadata` or `Protocol`. In M2 every such commit came from `append`.

## 2. Conflict rule matrix

`check(txn, winners) -> Conflict | None` in `conflict.py` is pure. Rows are what the loser did; a transaction can match several
rows (a `delete_where` is R3 and R4) and conflicts if any row does. Cells are the same under both isolation levels unless split
as **WS / S**. Names mirror the Delta exceptions in C; `—` means no conflict.

| Loser \ Winner did | Added files (`data_change=True`) | Removed files | Changed metadata | Changed protocol | `Txn` same app | `Txn` other app |
|---|---|---|---|---|---|---|
| R1 blind append | — (C: INSERT vs INSERT "Cannot conflict") | — (read nothing) | `MetadataChanged` | `ProtocolChanged` | n/a | — |
| R2 append with `Txn(a, n)` | — | — | `MetadataChanged` | `ProtocolChanged` | rebased `txns[a].version >= n`: **skip**; else `ConcurrentTransaction` | — |
| R3 removes files it read | — (C: COMPACTION vs INSERT "Cannot conflict") | path in loser's `Remove`s: `ConcurrentDeleteDelete`; else path in `read_files`: `ConcurrentDeleteRead` | `MetadataChanged` | `ProtocolChanged` | as R2 if it carries a `Txn` | — |
| R4 read with predicate | **WS:** `ConcurrentAppend` if the winner is not a blind append and `read_predicate(add)` / **S:** `ConcurrentAppend` if `read_predicate(add)` | via `read_files` (R3) | `MetadataChanged` | `ProtocolChanged` | as R2 | — |
| R5 metadata change | — (M4 allows only additive nullable columns, so old files stay valid) | — | `MetadataChanged` | `ProtocolChanged` | as R2 | — |
| R6 protocol change | — | — | `MetadataChanged` | `ProtocolChanged` | as R2 | — |

| Rule | Source and reasoning |
|---|---|
| R4, WS vs S | C: WriteSerializable "lets a DELETE/UPDATE/MERGE that started before a concurrent insert still commit after it"; Serializable fails it. ConcurrentAppend: "adds files in the same partition (or anywhere in an unpartitioned table) that your operation reads" |
| R3 | C findings: ConcurrentDeleteReadException (a concurrent op deleted a file this op read) and ConcurrentDeleteDeleteException (it deleted a file this op also deletes, for example two compactions of the same files) |
| Metadata, protocol columns | C: MetadataChangedException, ProtocolChangedException. 01-log (binding): a blind append "still conflicts with a winner that changes `Metadata` or `Protocol`" |
| `Txn` same app | C findings: ConcurrentTransactionException (one `txn` appId run twice concurrently). The skip pre-empts it when the batch is already in (section 5) |
| **Knowing deviation** | C (Databricks) says appends that do not read the table "can conflict under Serializable". lakelog's R1 never conflicts on data under S: its actions depend on nothing it read, so "winners, then loser" is a valid serial order. The S oracle (section 6) checks this |
| `create` (`read is None`) | Never retried. `VersionExists` at once (01-log) |

**Check order** (makes the reported conflict deterministic): winners in version order; inside one winner: protocol, metadata,
`Txn`, removes (delete-delete before delete-read), adds; paths in sorted order. The first hit is returned as
`Conflict(kind, version, path)` (`path` is `None` for metadata, protocol and `Txn`). A winner "changed" metadata or protocol
when it carries that action at all, even one equal to the current value (no deep compare: one rule, no false negatives).

**Hand-derived cases for T21** (`read` at v1 holds `{a, b}`; winners start at v2; `D` = `delete_where` shape:
`Remove a`, `Add a2`, `read_files={a, b}`, predicate `lambda _: True`):

| # | Loser | Winners | Expected |
|---|---|---|---|
| 1 | `Add c` | v2 `Add d` | `None` (rebase, commit at v3) |
| 2 | `Add c` | v2 `Add d`; v3 `Protocol(1, 1)` | `ProtocolChanged`, v3 |
| 3 | `Add c` | v2 `Metadata(...)` (one more nullable column) | `MetadataChanged`, v2 |
| 4 | `D` | v2 `Remove a`, `Add a3` | `ConcurrentDeleteDelete`, v2, `a` |
| 5 | `D` | v2 `Remove b` | `ConcurrentDeleteRead`, v2, `b` |
| 6 | `D`, WS | v2 `Add d` (blind) | `None` |
| 7 | `D`, S | v2 `Add d` (blind) | `ConcurrentAppend`, v2, `d` |
| 8 | `D`, WS | v2 `Add d` (blind); v3 `Remove d`, `Add e` (a delete) | `ConcurrentAppend`, v3, `e` |
| 9 | `D`, WS and S | v2 `Add d` (blind); v3 `Remove d dc=False`, `Add e dc=False` | WS `None`; S `ConcurrentAppend`, v2, `d` |
| 10 | `D` | v2 `Metadata(...)`, `Remove a` | `MetadataChanged`, v2 (order) |
| 11 | `Add c`, `Txn(j, 5)` | v2 `Txn(j, 5)` / `Txn(j, 7)` / `Txn(j, 4)` / `Txn(k, 9)` | skip / skip / `ConcurrentTransaction`, v2 / `None` |
| 12 | `D`; checker mutated to ignore removes | v2 `Remove a` | `commit()` still raises `ConcurrentDeleteDelete` from re-validation; log unchanged |

Cases 1-10 test `check()` alone, under both isolation levels unless marked. Cases 11-12 test `commit()` over a `MemoryStore`
with pre-written winners: the skip is decided before `check()`, which on its own returns `ConcurrentTransaction` for any same-app winner.

## 3. The commit loop

```mermaid
stateDiagram-v2
    [*] --> Prepare
    Prepare --> Skipped: Txn already in
    Prepare --> Claim
    Claim --> Landed: put_if_absent ok
    Claim --> Lost: VersionExists
    Lost --> Failed: create, or attempts = max (VersionExists)
    Lost --> CatchUp: after jittered sleep
    CatchUp --> Landed: winner at the lost version has our commit_id
    CatchUp --> Skipped: rebased txns[app] >= ours
    CatchUp --> Failed: check() or re-validation -> Conflict
    CatchUp --> Claim: rebased, new timestamp
    Landed --> [*]
    Skipped --> [*]
    Failed --> [*]
```

| State | Does | Next |
|---|---|---|
| Prepare | Writer gate (`UnsupportedProtocol`), writer rules against `read` (`ValueError`: caller bug), `Txn` skip test, `commit_id = uuid4` **once per `commit()` call**, `ts = max(clock(), read.timestamp_ms + 1)`, `attempt = 1` | Skipped, or Claim(`read.version + 1`) |
| Claim(v) | `write_commit(v)` with `read_version` = the original read version | ok: Landed(v). `VersionExists`: Lost. Any other error: re-raise, outcome unknown (crash table) |
| Lost | `create`: re-raise. `attempt == max_attempts`: re-raise `VersionExists` (message says how many). Else `sleep(rng() * min(cap_ms, base_ms * 2**(attempt-1)) / 1000)`, `attempt += 1` | CatchUp |
| CatchUp | `log.catch_up(store, root, read)`: `list(_log/, start_after=key(read.version))`, GET each newer commit, `replay(winners, base=read)`. **Never a full reload.** If the commit at the lost version carries our `commit_id`, our PUT landed (botocore retried it, D-022 A): Landed | Decide |
| Decide | (1) `Txn` skip test on the new snapshot: Skipped. (2) `check(txn, winners)`: raise `Conflict`. (3) Re-run the writer rules against the new snapshot; a non-live `Remove` raises `Conflict("ConcurrentDeleteDelete")`, never `ValueError` and never a blind retry. (4) `read = new`, `ts = max(clock(), read.timestamp_ms + 1)` | Claim(`read.version + 1`) |

- **Rebase keeps the actions** and the data files they name; only the version, timestamp and base move. Under WS this is
  sound because every winner that could change the loser's result was a conflict. The `read_version` field still names the
  snapshot the actions were computed from.
- **Why a stale remove must never be retried.** Loser rewrote `a` to `a2`; a winner also rewrote `a` to `a3`. Committed
  blindly, `Remove a` is a replay no-op (01-log D-016) and `Add a2` brings back rows the winner deleted: duplicated rows,
  invariant 3 broken, and replay cannot see it. `check()` catches it as row R3; re-validation is the backstop (case 12).
- **Sleep before catch-up**, so the snapshot is as fresh as possible when we claim (the spike's order). The rare own-write case
  pays one sleep.
- **Empty catch-up after `VersionExists`** (the store claimed the key exists but lists nothing newer): `CorruptTable`. A gap
  in the listed versions: `CorruptTable` from `replay`.
- **Bounds.** Full jitter, base 10 ms, cap 1 s, `max_attempts = 100`: the spike's worst writer needed 60 to 77 attempts at
  16 writers x 50 (section 6); the 16 x 500 maximum is still being measured and T22 raises the bound if it comes close. The bound exists to stop a broken store from spinning, not to shed load.

## 4. New public operations

```python
class Table:
    @overload
    def append(self, data: pa.Table) -> Version: ...
    @overload
    def append(self, data: pa.Table, txn: Txn) -> Version | None: ...     # None: skipped, already committed
    def delete_where(self, filter: pc.Expression, *, isolation: Isolation = "write_serializable") -> Version | None: ...
    # create/open gain retry: RetryPolicy = RetryPolicy(); the Table caches its latest Snapshot
```

| Op | Behaviour | Why it earns its place (100x simple) |
|---|---|---|
| `append(data, txn=None)` | As M1, plus: with a `Txn`, the skip test runs **before** the data `put` (no orphan on a replay), and the `Txn` rides in the same commit as the `Add` (0 rows: a commit with only the `Txn`, so a quiet batch still records progress). Data file written once, reused by every retry | T23's done-when and the M5 ingest job need it; the overload keeps every M1 call typed `Version` |
| `delete_where(filter, isolation=)` | Latest snapshot; for each live file in path order: read it, `hit = t.filter(filter)`, `keep = t.filter(~filter \| filter.is_null())` (SQL: a null predicate keeps the row; `~filter` alone drops it, verified on pyarrow 26), assert `hit + keep == rows`. A file with hits: `Remove` it and, if `keep` has rows, `Add` a rewritten file. No hits anywhere: no commit, return `None`. Commits `operation="delete"`, `read_files = all scanned`, `read_predicate = lambda _: True` | The only op that writes a `Remove`. Without it rows R3 and R4 and invariant 3 ("no resurrected remove") cannot be exercised end to end. PLAN section 3 already lists it. About 30 lines. Re-running it is naturally idempotent: the second run finds no hits |
| Snapshot cache | `snapshot()` (latest) = `catch_up(cached)`; `snapshot(v)` is a full load as in M1 | Without it every `append` replays the whole log: 16 x 500 would need about 32M GETs before retries (section 6) |

**Rejected:** `overwrite` (a `delete_where` with an always-true filter covers its conflict shape; M5 owns compaction);
public `set_metadata` and protocol upgrade (T21 drives `commit()` with hand-built `Transaction`s; M4 brings schema evolution);
a table-level isolation property (one keyword on the one op it affects); a `Predicate` class in M2 (a callable is the whole need).

## 5. Idempotent writers (T23)

| Situation | Result | Reported as |
|---|---|---|
| Before the data `put`: `snapshot.txns[app].version >= txn.version` | No file, no commit | `append` returns `None`; log record `outcome="skipped"`, both versions |
| After a rebase: a winner carried `Txn(app, m)` and the rebased `txns[app].version >= n` | No commit; the data file is an orphan (M6 vacuum ages it out) | Same. A concurrent twin of the same job committed the batch first, so skipping is the exactly-once answer |
| After a rebase: a winner carried `Txn(app, m)`, `m < n` (two live instances of one job) | `Conflict("ConcurrentTransaction")` | Raised. Refusing beats guessing: two instances of one `app_id` is an operator bug |
| Our own PUT landed (matched `commit_id`) | Returns the version | Not a skip: this call committed it |

- The test reads the **latest** `txns[app]` (replay's latest-wins rule, 01-log), not a max. `Txn.version` is the job's own
  counter (L-002), so a counter reset shows as every batch skipped; the log record carries both versions so that is visible.
- `delete_where` needs no `Txn`: re-running it after a crash finds nothing to delete.
- T23 done-when: append batch 5 with `Txn(j, 5)`, append it again: second call returns `None`, versions and the `data/` listing
  are unchanged, `scan()` equal.

## 6. Done-when tests, model checker, performance

**Oracle** (`tests/chaos/oracle.py`, pure, input = final log + data files + each writer's ack journal of
`(op, returned version or exception, row ids, filter)`). Rows carry a unique `id = f"{writer}-{seq}"`.

| # | Check | Catches |
|---|---|---|
| O1 | `_log/` keys are exactly `0..N`; `replay` of all succeeds (strict timestamps, invariant 8) | Gap, double claim |
| O2 | No `commit_id` appears twice | A retried commit landing twice |
| O3 | Each acked version holds that writer's commit (its row ids in its `Add`s) | An ack for a commit that is not there |
| O4 | Every `Remove` at v names a path live in `snapshot(v-1)` | Stale remove (replay would hide it) |
| O5 | Delete commit: rows(removed) - rows(added) all match its filter; rows(added) match none and are a sub-multiset of rows(removed) | A rewrite that loses or invents rows |
| O6 | **Serial-order oracle.** Fold a row model over versions: append adds its rows; a delete at v with `read_version r` removes the rows matching its filter **except** rows added by blind appends at versions in `(r, v)` (WS order: the delete is placed before them). Under S that exception set must be empty. Final model == `scan()` as a multiset | Lost add, resurrected or duplicated row |
| O7 | Every acked append's rows are in the model unless a delete removed them; unacked ops (exception) appear 0 or 1 times | Lost acked add, duplicate batch |

| Run | Where | Size | Expected time |
|---|---|---|---|
| Matrix, cases 1-12; RetryPolicy sleeps with `rng=lambda: 0.5` (5, 10, 20 ms ... capped) | `make check` | Unit | < 1 s |
| Hypothesis: 3 writers (append, append+`Txn`, `delete_where`) on a stepping `MemoryStore` that interleaves their store calls; O1-O7 | `make check` | 200 examples | ~10 s *estimate* |
| Threads: 4 appenders x 25 + 2 deleters x 5, `MemoryStore` and `LocalStore` | `make check` | 110 ops | ~5 s *estimate* |
| Mixed run on MinIO | `make it` (CI) | 8 x 50 appends + 2 x 10 deletes | ~45 s *estimate* (spike: 32 commits/s at 4 writers; deletes read up to 400 files each) |
| **Spec done-when:** 16 writers x 500 commits, appends (8 with `Txn`) | `make chaos`, `LocalStore` and MinIO | 8,000 commits | ~2 to 5 min LocalStore, ~7 min MinIO *estimate* (16 x 50 rates: 110 and 19 commits/s) |
| Conflict mix: 4 appenders x 100 + 2 deleters x 25, WS and S | `make chaos`, both stores | 450 ops | ~1 min *estimate* |

Deletes stay out of the 16 x 500 run: without M4 stats each delete reads every live file (up to 8,000 GETs per delete).

**Spike** (blind appends, threads, 1 KB data, real `LocalStore`/MinIO from `make up`, this laptop, 8 cores; `occ_spike.py`):

| Run | Commits/s | Attempts mean / p99 / max | Requests per commit (GET, LIST, commit PUT, data PUT) |
|---|---|---|---|
| MinIO, 1 writer | 51 | 1 / 1 / 1 | 0, 1, 1, 1 (about 6.5 ms per request) |
| MinIO, 16 x 50, no backoff | 12 | 8.5 / 43 / 73 | 14.1, 8.5, 8.5, 1 |
| MinIO, 16 x 50, base 10 ms, cap 1 s | 19 | 2.1 / 31 / 60 | 8.9, 2.1, 2.1, 1 |
| LocalStore, 16 x 50, no backoff / base 10 ms, cap 1 s | 20 / 110 | 9.9 / 45 / 77, 2.2 / 12 / 16 | 14.0, 9.9, 9.9, 1 / 10.8, 2.2, 2.2, 1 |
| 16 x 500, both stores | not finished when this draft closed; the orchestrator files the result with the script | | |

**Arithmetic.** Each writer must read every commit it did not write once, so GETs over the run are about
`W x N_total = 16 x 8,000 = 128k`, plus `attempts x (1 LIST + 1 PUT)` and 8k data PUTs: about 170k requests. Without the
snapshot cache (M1 `append` reloads the log) GETs are `sum(v) x attempts ~ 8,000^2 / 2 x 2 = 64M`: at 6.5 ms and 16 threads,
about 7 hours, so the cache is what makes the run feasible before M3. Python cost per catch-up: one copy of the file map
(up to 8,000 entries, about 0.2 ms *estimate*). `LocalStore.list(start_after)` filters names before `stat` so a LIST stays
O(directory names), not O(stat calls). The log is a serial resource: throughput is bounded by one LIST + GET + PUT per version
(about 20 ms on MinIO, so <= 50 commits/s), and backoff spends idle time instead of losing PUTs.

## 7. Crash table and observability

| Crash or fault point | Visible state | Recovery |
|---|---|---|
| After the data `put`, during any attempt, catch-up or sleep | Orphan data file(s); log has none of ours | Retry the op. M6 vacuum ages orphans out by `mtime_ms` |
| Rebased PUT landed, process dies before return | Commit visible at the rebased version | With `Txn`: the retry skips. `delete_where`: the retry finds nothing. Plain `append`: at-least-once (01-log) |
| PUT landed, response lost, botocore retried and got 412 | Our commit at the lost version | CatchUp matches `commit_id` (fixed per call): returns it, no duplicate |
| `put_if_absent` raises something else (409 retries spent, network) | Unknown | Re-raised. Same recovery as the "process dies" row |
| `Conflict` raised | Nothing of ours committed | Caller re-runs the op on a fresh snapshot (`delete_where` re-scans) |
| Attempts exhausted | Nothing committed: each attempt's 412 proved our bytes did not land | `VersionExists` raised; caller retries later |
| Checker bug lets a stale `Remove` through | Never written: re-validation raises before the PUT | Case 12 test, mutation check |
| Clock goes backward between attempts | `ts` recomputed as `max(clock(), latest + 1)` | Invariant 8 holds (T) |

**Observability, not a framework.** `commit()` writes one stdlib `logging` record per call on logger `lakelog.commit`,
`extra={"lakelog": {...}}` with: `table`, `operation`, `outcome` (`committed`, `skipped`, `conflict`, `exhausted`, `error`),
`version`, `read_version`, `attempts` (`commit_retries = attempts - 1`), `winners_read`, `conflict` (kind or `None`),
`backoff_ms`, `elapsed_ms`. The chaos run and T62 attach a handler and aggregate conflict counts by kind; M6/T62 decide the
rendering.

## 8. Module changes

| Module | Change | Lines *estimate* |
|---|---|---|
| `conflict.py` (new, pure) | `Isolation`, `Predicate`, `Transaction` (moved), `is_blind_append`, `check(txn, winners) -> Conflict \| None` | ~60 |
| `errors.py` | `Conflict(LakelogError)` with `kind`, `version`, `path` | ~8 |
| `actions.py` | `data_change` on `Add`/`Remove`, `CommitInfo.read_version`, "omit defaults" in the encoder | ~6 |
| `store.py` | `list(prefix, start_after="")` on the protocol and 3 adapters (Memory: filter before sort; Local: filter before `stat`; S3: `StartAfter`, which the spike used on MinIO; `make it` pins it with a contract case) | ~10 |
| `replay.py` | `replay(commits, base=None)`: start from copies of `base`'s maps, expect `base.version + 1`, timestamps after `base.timestamp_ms` (M3 reuses it for checkpoints) | ~8 |
| `log.py` | `list_versions(..., after=None)`; `catch_up(store, root, base) -> tuple[Snapshot, list[tuple[Version, Commit]]]` | ~12 |
| `commit.py` | `RetryPolicy`, the loop of section 3, the log record | ~50 |
| `table.py` | Snapshot cache, `append(txn=)`, `delete_where`, `retry` on `create`/`open` | ~45 |

Arrows (no cycles; `conflict` touches no store): `conflict -> actions, replay, errors`;
`log -> store, actions, replay, errors`; `commit -> conflict, log, actions, replay, errors`;
`table -> commit, conflict, log, store, actions, replay, errors`. **Changed M1 test:** "append that loses the version to a
rival raises `VersionExists`" now commits at v2 on top of the rival (the 01-log M2 row); T22 rewrites it, it is not deleted.

## 9. ADR-002: optimistic commits (put-if-absent + rebase), not a lock

**Context.** Writers: one ingest job, one maintenance job, occasional deletes (PLAN section 3), so 1 to 3 concurrent writers in
production and 16 in the stress test. Put-if-absent is already the commit primitive (D-003, 01-log). Costs per commit from the
spike: one MinIO request is about 6.5 ms. Rows marked *estimate* are not measured.

| Per commit | A: OCC, put-if-absent + rebase (pick) | B: lease object on the same store (`_log/_lock`, put-if-absent with expiry) | C: lock table in an external service (Postgres row / DynamoDB item) |
|---|---|---|---|
| Requests, 1 writer | 3 (data PUT, LIST, commit PUT): 20 ms measured | 5 (+ acquire PUT, release DELETE): ~33 ms *estimate* | 3 store + 2 service calls (~1 ms each local): ~22 ms *estimate* |
| 16 writers | 2.1 attempts mean, 19 commits/s measured (16 x 50) | No lost PUTs; critical section acquire, LIST, GETs, PUT, release ~5 requests: <= ~30 commits/s *estimate*, waiters poll the lock | Critical section ~3 store requests: <= ~50 commits/s *estimate* |
| Crashed holder | Nothing held; nobody waits | Table blocked until the lease expires (TTL, e.g. 30 s) | Same as B, unless the service ties the lock to a session |
| Still needs put-if-absent on the version? | It is the mechanism | **Yes:** a paused holder whose lease expired can still write, so the version PUT must stay conditional (fencing) | Yes, for the same reason, or a two-phase log-store with its own recovery path |
| New moving parts | None | Lease clock, expiry, a stale-lock sweeper | A second service and a second durable state to keep in step with the log (D-001 forbids extra services) |

**Pick: A.** At 1 to 3 writers it is the cheapest path and has no state to recover after a crash; B and C keep A's
conditional PUT anyway and add a liveness hazard. **What A gives up:** under a hot 16-writer loop a lock wastes no PUTs and
may commit faster (estimate above), and a starved writer can need tens of attempts (spike max 77 at 16 x 50).
**Reverse trigger:** T62 shows mean attempts above 3 or p99 commit latency above 2 s at the production writer count. Then add B
as an advisory pre-step in front of A (A stays the correctness mechanism, so the change is reversible). **Reversible:** yes;
the log format does not change. **Status:** proposed.
