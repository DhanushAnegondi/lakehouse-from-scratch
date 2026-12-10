# 02. Concurrency (M2 design gate)

Status: **approved (reviews folded in)** (2026-12-09). Author: `data-architect` (T20-T23). Reviews: Fable 5.2 and Opus
`data-reviewer`, both APPROVE WITH CHANGES, saved verbatim in [docs/evidence/m2/](../evidence/m2/) and answered in section 10.
Builds on [01-log.md](01-log.md), whose M2 plug-in rows bind this design: **only defaulted parameters and defaulted fields**;
no M1 public call site breaks (one knowing deviation, section 1). Cards: **C**
([concurrency](../sources/delta-concurrency-control.md)), **T** ([timestamps](../sources/delta-timestamps-time-travel.md)),
**S3** ([conditional writes](../sources/s3-conditional-writes.md)), **P** ([protocol](../sources/delta-protocol-log.md)).
Measured numbers come from [`occ_spike.py`](../evidence/m2/occ_spike.py) (section 6); everything else marked *estimate*.

M2 lets many writers commit to one table at once. Each commit claims `read.version + 1` with put-if-absent (M1). A loser reads
only the commits it missed by GET `v+1, v+2, ...` until `NotFound`, checks them against what it read, and either retries on top
of them (rebase), skips (its `Txn` is already in), or fails with a named conflict. A claim is always made right after a read
that found nothing newer. A stale `Remove` is never written.

## 1. Shape additions (all defaulted)

| Where | Addition | Why, and how later milestones extend it |
|---|---|---|
| `Add`, `Remove` | `data_change: bool = True` | `False` marks a rewrite with the same rows (M5 compaction). Its `Add`s never count as new data in the append check (C: "COMPACTION (dataChange=false) vs INSERT Cannot conflict"). Its `Remove`s still count: the file is gone either way |
| `CommitInfo` | `read_version: int \| None = None` | The version the actions were computed from, kept across rebases. The oracle (O6) needs it to rebuild the WriteSerializable order from the log alone. `None` for `create` and for M1 commits |
| Wire rule | A field equal to its declared default is left out (M1: "`None` fields are left out") | Every M1 commit encodes to the same bytes; `"data_change":true` never costs a byte. Decode defaults fill them back |
| `Transaction` (moves to `conflict.py`; `commit.py` re-exports it) | `read_files: frozenset[str] = frozenset()` | Paths whose rows the actions depend on. M2 `delete_where`: every live file it scanned (no stats, so all of them). M4: only the files that survive stats pruning |
| | `read_predicate: Predicate \| None = None`, `Predicate = Callable[[Add], bool]` | "May this added file hold rows my read would have seen?" `None` = read no rows (blind). M2 `delete_where` passes `lambda add: True` (no stats, every new file may match). **M4 extends it with no type change:** `lambda add: stats.may_match(add.stats, filter)`. In-memory only, never on the wire |
| | `isolation: Isolation = "write_serializable"`, `Isolation = Literal["write_serializable", "serializable"]` | Changes exactly one cell of the matrix (R4 x added files). Opt-in per call: `delete_where(..., isolation="serializable")` |
| `commit()` | `retry: RetryPolicy = RetryPolicy()`; returns `Version \| None` (`None` = skipped by `Txn`, section 5) | `RetryPolicy(max_attempts=100, base_ms=10, cap_ms=1000, rng=random.random, sleep=time.sleep)`, frozen. Tests inject `rng` and `sleep` |

**Knowing deviation from 01-log:** widening `commit()`'s return type is not a defaulted parameter or field. It is the only
one. No M1 public call site breaks: `Table.append(data)` without a `Txn` can never skip, so it narrows to `Version` (an
`assert`, typed by the overloads in section 4). The `ObjectStore` protocol does not change (the draft's `list(start_after)` is
gone, section 3).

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
| `create` (`read is None`) | Never retried. `VersionExists` at once (01-log), after the own-commit check (section 3) |

- **S starves long readers behind blind appends; accepted.** A `delete_where` under S reads every live file (up to 400 GETs,
  1.3-2.6 s on MinIO *estimate*) while appends land at about 30 per second, so it loses to `ConcurrentAppend` for as long as
  appenders run. No PLAN consumer needs S (ingest, maintenance, occasional deletes); WS is the default.
- **The WS blind-append exemption holds only while "Remove-free and Metadata-free" means "read no rows".** Any future
  operation that reads rows and only adds (insert-from-select, insert-only merge) must carry a non-`None` `read_predicate`, must
  not be classified blind, and at that point the flag is stored in `CommitInfo`.
- **Two cells are conservative in M2** (delete-read in R3; "not a blind append" in R4 WS): the reviewer's exhaustive model
  found 0 anomalies with either removed. Both match Delta and stay. A mutation in either survives O1-O7, so cases 5 and 8 are
  their only guard; the chaos mutation is taken from delete-delete plus re-validation, which the oracle catches.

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
| 5 | `D` | v2 `Remove b` / v2 `Remove b`; v3 `Add d` (blind) | `ConcurrentDeleteRead`, v2, `b` (both: every winner is checked, not the last) |
| 6 | `D`, WS | v2 `Add d` (blind) | `None` |
| 7 | `D`, S | v2 `Add d` (blind) | `ConcurrentAppend`, v2, `d` |
| 8 | `D`, WS | v2 `Add d` (blind); v3 `Remove d`, `Add e` (a delete) | `ConcurrentAppend`, v3, `e` |
| 9 | `D`, WS and S | v2 `Add d` (blind); v3 `Remove d dc=False`, `Add e dc=False` | WS `None`; S `ConcurrentAppend`, v2, `d` |
| 10 | `D` | v2 `Metadata(...)`, `Remove a` | `MetadataChanged`, v2 (order) |
| 11 | `Add c`, `Txn(j, 5)` | v2 `Txn(j, 5)` / `Txn(j, 7)` / `Txn(j, 4)` / `Txn(k, 9)` / v2 `Metadata(...)`; v3 `Txn(j, 5)` | skip / skip / `ConcurrentTransaction`, v2 / `None` / skip (the skip runs before `check()`) |
| 12 | `D`; checker mutated to ignore removes | v2 `Remove a` | `commit()` still raises `ConcurrentDeleteDelete` from re-validation; log unchanged |
| 13 | `create`; and `Add c` on attempt `max_attempts` | store double: `put_if_absent` stores our bytes, then raises `VersionExists` (lost ack) | both return the version; no exception, log holds one commit of ours |

Cases 1-10 test `check()` alone, under both isolation levels unless marked. Cases 11-13 test `commit()` over a `MemoryStore`
with pre-written winners or a store double: the skip is decided before `check()`, which on its own returns
`ConcurrentTransaction` for any same-app winner.

## 3. The commit loop

```mermaid
stateDiagram-v2
    [*] --> Prepare
    Prepare --> Skipped: Txn already in
    Prepare --> Claim
    Claim --> Landed: put_if_absent ok
    Claim --> Lost: VersionExists
    Lost --> Landed: lost version has our commit_id
    Lost --> Failed: create, or attempt = max (VersionExists)
    Lost --> CatchUp: jittered sleep
    CatchUp --> Decide: GET until NotFound
    Decide --> Skipped: rebased txns[app] >= ours
    Decide --> Failed: check() or re-validation -> Conflict
    Decide --> Claim: rebased, new timestamp
    Landed --> [*]
    Skipped --> [*]
    Failed --> [*]
```

| State | Does | Next |
|---|---|---|
| Prepare | Writer gate (`UnsupportedProtocol`), writer rules against `read` (`ValueError`: caller bug), `Txn` skip test, `commit_id = uuid4` **once per `commit()` call**, `ts = max(clock(), read.timestamp_ms + 1)`, `attempt = 1` | Skipped, or Claim(`read.version + 1`) |
| Claim(v) | `write_commit(v)` with `read_version` = the original read version | ok: Landed(v). `VersionExists`: Lost(v). Any other error: re-raise, outcome unknown (crash table) |
| Lost(v) | **First** GET v (it exists: the store just said so; `NotFound` here is `CorruptTable`). If it carries our `commit_id`, our PUT landed (botocore retried it, D-022 A): Landed(v), **for `create` and on the last attempt too** (M1 does this for every version). Else keep it as the first winner; `create`: re-raise; `attempt == max_attempts`: re-raise `VersionExists` (message says how many); else `sleep(rng() * min(cap_ms, base_ms * 2**(attempt-1)) / 1000)`, `attempt += 1` | CatchUp |
| CatchUp | `log.catch_up(store, root, read, first)`: GET `v+1, v+2, ...` until `NotFound` or `limit` winners (default 1000, D-026), then `replay(winners, base=read)`. **Never a LIST, never a full reload.** A final `NotFound` is the freshness check for the next claim; a catch-up cut at `limit` makes the next claim lose, which counts toward `max_attempts` | Decide |
| Decide | (1) `Txn` skip test on the new snapshot: Skipped. (2) `check(txn, winners)`: raise `Conflict`. (3) Re-run the writer rules against the new snapshot: a non-live `Remove` raises `Conflict("ConcurrentDeleteDelete")`, never `ValueError` and never a blind retry; an `Add` whose path is now live raises `ValueError`, as in Prepare (uuid paths: a caller bug). (4) `read = new`, `ts = max(clock(), read.timestamp_ms + 1)`. Pure CPU, no request | Claim(`read.version + 1`) at once |

- **Rebase keeps the actions** and the data files they name; only the version, timestamp and base move. Under WS this is
  sound because every winner that could change the loser's result was a conflict. The `read_version` field still names the
  snapshot the actions were computed from.
- **Why a stale remove must never be retried.** Loser rewrote `a` to `a2`; a winner also rewrote `a` to `a3`. Committed
  blindly, `Remove a` is a replay no-op (01-log D-016) and `Add a2` brings back rows the winner deleted: duplicated rows,
  invariant 3 broken, and replay cannot see it. `check()` catches it as row R3; re-validation is the backstop (case 12).
- **Claim right after a read that found nothing newer.** The draft slept, LISTed, GOT each winner, then claimed. On MinIO the
  GETs are what made it stale: the loss rate per attempt was 0.47 with 0-4 winners fetched and 0.97-1.00 with 5 or more, so
  a writer that slept longer lost again (starvation feedback, max 308 attempts at 16 x 500). Probing ends with a 404 for
  exactly the version we claim, so the window is one GET plus one PUT however many winners were read. The sleep stays before
  the catch-up.
- **Why probe GETs, not a LIST.** A directory LIST taken while writers link files is not point-in-time: the Fable reviewer's
  prototype saw version k+1 listed without k in 18 of 25 `list_versions` calls on `LocalStore` (re-run: 7 of 13, [gap.txt](../evidence/m2/gap.txt)). The draft would have raised
  `CorruptTable` on a healthy table, and a loop without a contiguity check would silently drop the unseen winners. A GET is
  strongly consistent on all three stores (S3 since 2020, MinIO, `os.link`), and probing visits versions in order, so it
  cannot skip one. Request count is the same (one 404 GET replaces one LIST). On AWS a GET of a missing key returns 404 only
  with `s3:ListBucket` (403 otherwise); lakelog already needs that permission for `load_snapshot`.
- **A true hole** (k missing while k+1 exists) can only come from deleting a log file outside lakelog. A prober cannot see it.
  `load_snapshot` detects it (section 8) and O1 checks the final log with a quiesced LIST.
- **Bounds.** Full jitter, base 10 ms, cap 1 s, `max_attempts = 100`: the probe loop's worst writer at 16 x 500 needed 26 attempts on MinIO and 21 on `LocalStore` (one run each, section 6), so 100 is about 4x headroom; a writer that spends all 100 sleeps about 50 s in total. The bound exists to stop a broken store
  from spinning, not to shed load.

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
| Snapshot cache | `snapshot()` (latest) = `catch_up(cached)`; `snapshot(v)` is a full load as in M1. The cache is one attribute assignment, no lock: two threads sharing a `Table` may store v10 then v8, which only costs extra GETs on the next catch-up | Without it every `append` replays the whole log: 16 x 500 would need about 32M GETs (section 6) |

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

- **Caller contract after `None`: resume from the committed cursor, never your own.** The skip proves that batch `n` is in,
  not that it held the same rows. Case: batch 4 (events 301-400, cursor c400) times out with the PUT in flight; the job
  restarts and cuts batch 4 as 301-380 (c380); the old PUT lands first and the new call returns `None`. Continuing from c380
  writes 381-400 twice. So after a `None` the job reads `snapshot().txns[app].cursor` (c400) and continues from there. The
  M5 ingest job is the only consumer and does this on every `None`, as it already does on restart.
- The test reads the **latest** `txns[app]` (replay's latest-wins rule, 01-log), not a max. `Txn.version` is the job's own
  counter (L-002), so a counter reset shows as every batch skipped; the log record carries both versions so that is visible.
- `delete_where` needs no `Txn`: re-running it after a crash finds nothing to delete.
- T23 done-when: (a) append batch 5 with `Txn(j, 5)`, append it again: second call returns `None`, versions and the `data/`
  listing are unchanged, `scan()` equal. (b) Land batch 4 cut as 301-400, replay batch 4 cut as 301-380: `None`; resume from
  the committed cursor; the final `scan()` has no duplicate `id`.

## 6. Done-when tests, model checker, performance

**Oracle** (`tests/chaos/oracle.py`, pure, input = final log + data files + each writer's ack journal of
`(op, returned version or exception, row ids, filter)`). Rows carry a unique `id = f"{writer}-{seq}"`.

| # | Check | Catches |
|---|---|---|
| O1 | A quiesced LIST of `_log/` is exactly `0..N`; `replay` of all succeeds (strict timestamps, invariant 8) | Gap, hole, double claim |
| O2 | No `commit_id` appears twice | A retried commit landing twice |
| O3 | Each acked version holds that writer's commit (its row ids in its `Add`s) | An ack for a commit that is not there |
| O4 | Every `Remove` at v names a path live in `snapshot(v-1)` | Stale remove (replay would hide it) |
| O5 | Delete commit: rows(removed) - rows(added) all match its filter; rows(added) match none and are a sub-multiset of rows(removed) | A rewrite that loses or invents rows |
| O6 | **Serial-order oracle.** Fold a row model over versions: append adds its rows; a delete at v with `read_version r` removes the rows matching its filter **except** rows added by blind appends at versions in `(r, v)` (WS order: the delete is placed before them). Under S that exception set must be empty. Final model == `scan()` as a multiset | Lost add, resurrected or duplicated row |
| O7 | Every acked append's rows are in the model unless a delete removed them; ops that raised `Conflict` or exhausted `VersionExists` appear 0 times; other unacked ops (unknown outcome) 0 or 1 times | Lost acked add, duplicate batch, a false "nothing committed" |

**Harness rule (every chaos run).** On `Conflict` an op is re-run on a fresh snapshot at most 3 times, then journaled as
failed. On exhausted `VersionExists` it is journaled unacked and re-run as a new op with new row ids, so each writer still
reaches its acked-commit count. Conflict counts by kind come from the log records and are reported, not asserted, except where
a row below says so.

| Run | Where | Size | Expected time |
|---|---|---|---|
| Matrix, cases 1-13; RetryPolicy sleeps with `rng=lambda: 0.5` (5, 10, 20 ms ... capped) | `make check` | Unit | < 1 s |
| **Decision model** (no store, no threads): `check()` plus the Decide steps against a pure row model, over interleavings of 2 appends and 2 `delete_where`s with drawn filters; asserts O4-O6 and a serial order exists. The reviewer's enumeration of 204,120 histories per level found 0 anomalies, and 8,400 with R3 and re-validation removed | `make check` (Hypothesis, 500 examples); exhaustive in `make chaos` | 9 x 9 filter pairs | ~5 s; < 1 min exhaustive |
| **`commit()` with a rival-injecting store**: a `MemoryStore` wrapper that, just before our `put_if_absent`, commits Hypothesis-drawn rivals (append, `Txn` append, delete, `Metadata`). No threads. O1-O7 | `make check` | 200 examples | ~10 s *estimate* |
| **Increment equals rebuild**: on the T11 machine, for every split k, `replay(c[k+1:], base=replay(c[:k+1])) == replay(c)` on every field (files, tombstones, txns, `timestamp_ms`) | `make check` | T11 examples | ~2 s *estimate* |
| **Store doubles**: a LIST that hides version k once (`load_snapshot` still complete; a GET 404 below the listed max is `CorruptTable`); a `put_if_absent` that stores then raises (case 13) | `make check` | Unit | < 1 s |
| Threads: 4 appenders x 25 + 2 deleters x 5, `MemoryStore` and `LocalStore`; then `Table.snapshot()` (cached) == `load_snapshot()` | `make check` | 110 ops | ~5 s *estimate* |
| Mixed run on MinIO | `make it` (CI) | 8 x 50 appends + 2 x 10 deletes, WS | ~45 s *estimate* (spike: 32 commits/s at 4 writers; deletes read up to 400 files each) |
| **Spec done-when:** 16 writers x 500 commits, appends (8 with `Txn`) | `make chaos`, `LocalStore` and MinIO | 8,000 commits | ~2 min `LocalStore`, ~9 min MinIO (probe spike: 121.8 s and 533.7 s) |
| Conflict mix, WS: 4 appenders x 100 + 2 deleters x 25 | `make chaos`, both stores | 450 ops | ~1 min *estimate*; O1-O7 |
| Conflict mix, S: same, then a quiet phase with appenders stopped in which the deleters run their remaining ops | `make chaos`, both stores | 450 ops | Deletes may all fail while appends run; in the quiet phase at least one commits; O1-O7 hold |

Deletes stay out of the 16 x 500 run: without M4 stats each delete reads every live file (up to 8,000 GETs per delete).
T22/T24 mutation targets are the two reviews' `mutations` lists ([fable](../evidence/m2/review-design-fable.md),
[opus](../evidence/m2/review-design-opus.md)).

**Spike** (blind appends, threads, 1 KB data, real `LocalStore`/MinIO from `make up`, this laptop, 8 cores;
[`occ_spike.py`](../evidence/m2/occ_spike.py), outputs beside it). "Draft" = sleep, LIST, GET winners, PUT; "probe" = the
section 3 loop.

| Run | Commits/s | Attempts mean / p99 / max | Requests per commit |
|---|---|---|---|
| MinIO, 1 writer | 51 | 1 / 1 / 1 | data PUT, LIST (draft) or 404 GET (probe), commit PUT (about 6.5 ms per request) |
| MinIO, 16 x 200, draft / draft + re-LIST until empty (Opus reviewer) | 13 / 11 | 2.87 / 48 / 117, 4.15 / 21 / 45 | LIST 2.9 / 9.4 |
| **MinIO, 16 x 500, draft** | 17 (458.5 s) | 2.27 / 41 / **308** | GET 11.8, LIST 2.3, PUT 2.3 |
| **LocalStore, 16 x 500, draft** | 32 (248.9 s) | 3.08 / 18 / 40 | GET 13.6, LIST 3.1, PUT 3.1 |
| **MinIO, 16 x 500, probe** | 15 (533.7 s) | 2.84 / 12 / **26** | GET 14.6, 404 GET 2.8, PUT 2.8 |
| **LocalStore, 16 x 500, probe** | 66 (121.8 s) | 2.84 / 12 / 21 | GET 14.1, 404 GET 2.8, PUT 2.8 |

The probe loop cuts the MinIO tail from 308 to 26 attempts for about 12 % less throughput (17 -> 15 commits/s).

**Arithmetic.** Each writer must read every commit it did not write once, so GETs over the run are about
`W x N_total = 16 x 8,000 = 128k`, plus one 404 GET and one PUT per attempt and 8k data PUTs: about 170k requests. Without
the snapshot cache (M1 `append` reloads the log) the reload at the start of each call costs `sum(v) ~ 8,000^2 / 2 = 32M`
GETs (the rebase is incremental either way): at 6.5 ms over 16 threads about 3.6 hours, so the cache is what makes the run
feasible before M3. Python cost per catch-up: one copy of the file map (up to 8,000 entries, about 0.2 ms *estimate*). The
log is a serial resource: throughput is bounded by one GET plus one PUT per version (about 13 ms on MinIO, so <= 75
commits/s), and backoff spends idle time instead of losing PUTs. `LocalStore` throughput fell from 110 commits/s (16 x 50) to 32 (16 x 500) under the draft because each LIST is O(directory); the probe loop never lists, and runs at 66.

## 7. Crash table and observability

| Crash or fault point | Visible state | Recovery |
|---|---|---|
| After the data `put`, during any attempt, catch-up or sleep | Orphan data file(s); log has none of ours | Retry the op. M6 vacuum ages orphans out by `mtime_ms` |
| Rebased PUT landed, process dies before return | Commit visible at the rebased version | With `Txn`: the retry skips (then resume from the committed cursor, section 5). `delete_where`: the retry finds nothing. Plain `append`: at-least-once (01-log) |
| PUT landed, response lost, botocore retried and got 412 | Our commit at the lost version | Lost GETs that version before any exit, `create` and the last attempt included, and matches `commit_id` (fixed per call): returns it, no duplicate (case 13) |
| `put_if_absent` raises something else (409 retries spent, network) | Unknown | Re-raised. Same recovery as the "process dies" row |
| `Conflict` raised | Nothing of ours committed | Caller re-runs the op on a fresh snapshot (`delete_where` re-scans); the chaos harness bounds this at 3 re-runs (section 6) |
| Attempts exhausted | Nothing committed: every lost version was read and held another `commit_id`, and an in-flight PUT of ours cannot land later because its key is taken | `VersionExists` raised; caller retries later (O7 asserts 0 copies) |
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
| `store.py` | None. The draft's `list(prefix, start_after)` is dropped with the LIST catch-up | 0 |
| `replay.py` | `replay(commits, base=None)`: start from copies of `base`'s maps, expect `base.version + 1`, timestamps after `base.timestamp_ms` (M3 reuses it for checkpoints) | ~8 |
| `log.py` | `catch_up(store, root, base, first=None, *, limit=1000) -> tuple[Snapshot, list[tuple[Version, Commit]]]`: probe GETs from `base.version + 1` (`first` = the commit Lost already read) until `NotFound` or `limit` winners; the next claim then loses and counts toward `max_attempts` (D-026). `load_snapshot` GETs `0..max(listed)` by number instead of the listed keys: a lagging LIST no longer raises, and a `NotFound` below the listed max is a real hole (`CorruptTable`) | ~14 |
| `commit.py` | `RetryPolicy`, the loop of section 3, the log record | ~50 |
| `table.py` | Snapshot cache, `append(txn=)`, `delete_where`, `retry` on `create`/`open` | ~45 |

Arrows (no cycles; `conflict` touches no store): `conflict -> actions, replay, errors`;
`log -> store, actions, replay, errors`; `commit -> conflict, log, actions, replay, errors`;
`table -> commit, conflict, log, store, actions, replay, errors`. **Changed M1 tests** (rewritten by T22, not deleted; the
01-log M2 row): `tests/test_table.py::test_append_that_loses_the_version_to_a_rival_raises_version_exists` and
`tests/test_commit.py::test_commit_on_a_stale_read_raises_version_exists_and_keeps_the_rival` both now commit at v2 on top of
the rival.

## 9. ADR-002: optimistic commits (put-if-absent + rebase), not a lock

**Context.** Writers: one ingest job, one maintenance job, occasional deletes (PLAN section 3), so 1 to 3 concurrent writers in
production and 16 in the stress test. Put-if-absent is already the commit primitive (D-003, 01-log). Costs per commit from the
spike: one MinIO request is about 6.5 ms. Rows marked *estimate* are not measured.

| Per commit | A: OCC, put-if-absent + rebase (pick) | B: lease object on the same store (`_log/_lock`, put-if-absent with expiry) | C: lock table in an external service (Postgres row / DynamoDB item) |
|---|---|---|---|
| Requests, 1 writer | 3 (data PUT, 404 GET, commit PUT): ~20 ms | 5 (+ acquire PUT, release DELETE): ~33 ms *estimate* | 3 store + 2 service calls (~1 ms each local): ~22 ms *estimate* |
| 16 writers | 2.84 attempts mean, max 26, 15 commits/s measured (16 x 500, MinIO) | No lost PUTs; critical section acquire, GETs, PUT, release ~5 requests: <= ~30 commits/s *estimate*, waiters poll the lock | Critical section ~3 store requests: <= ~50 commits/s *estimate* |
| Crashed holder | Nothing held; nobody waits | Table blocked until the lease expires (TTL, e.g. 30 s) | Same as B, unless the service ties the lock to a session |
| Still needs put-if-absent on the version? | It is the mechanism | **Yes:** a paused holder whose lease expired can still write, so the version PUT must stay conditional (fencing) | Yes, for the same reason, or a two-phase log-store with its own recovery path |
| New moving parts | None | Lease clock, expiry, a stale-lock sweeper | A second service and a second durable state to keep in step with the log (D-001 forbids extra services) |

**Pick: A.** At 1 to 3 writers it is the cheapest path and has no state to recover after a crash; B and C keep A's
conditional PUT anyway and add a liveness hazard. **What A gives up:** under a hot 16-writer loop a lock wastes no PUTs and
may commit faster (estimate above), and a starved writer needs many attempts (max 26 at 16 x 500 on MinIO with the probe loop; 308 with the draft's LIST loop).
**Reverse trigger:** T62 shows mean attempts above 3 or p99 commit latency above 2 s at the production writer count. Then add B
as an advisory pre-step in front of A (A stays the correctness mechanism, so the change is reversible). **Reversible:** yes;
the log format does not change. **Status:** accepted.

## 10. Review log

| Finding (reviewer, severity) | Resolution |
|---|---|
| LIST is not point-in-time on `LocalStore`; gap raises `CorruptTable` or drops winners (Fable, blocking) | Catch-up probes GETs until `NotFound` (section 3); `start_after` dropped; `load_snapshot` GETs by number (section 8); store-double test (section 6) |
| 16 x 500 MinIO max 308 > `max_attempts = 100`; starvation feedback from the catch-up GETs (Fable and Opus, blocking) | Claim right after a 404 (section 3); probe loop re-measured at 16 x 500 on both stores (section 6); `max_attempts` set from that max with headroom; ADR "gives up" corrected; spike and outputs filed in `docs/evidence/m2/`; harness rule for exhausted retries (section 6). Opus's T22 fork (re-LIST vs draft) is not needed: probing is the re-check, and all three arms are measured |
| Own-commit check after the `create` and last-attempt exits (Fable should-fix, Opus blocking) | Lost GETs the lost version first (section 3); crash-table row corrected; case 13 |
| `None` from a `Txn` skip lets a re-cut batch duplicate rows (Fable, should-fix) | Caller contract (resume from `txns[app].cursor`) and T23 done-when (b) (section 5). Kept `None` rather than returning the `Txn`: the only consumer is our M5 job, and a third return type spreads to every call site |
| S starves deletes in the conflict mix; no harness rule (Fable and Opus, should-fix) | Harness rule; expected S outcome with a quiet phase; S starvation stated as accepted in section 2 |
| Incremental snapshot never compared with a full replay (Opus, should-fix) | Increment-equals-rebuild property and cached-vs-loaded check (section 6) |
| Stepping `MemoryStore` interleaver unspecified and costly (Opus, should-fix) | Replaced by a pure decision model and a rival-injecting store wrapper, no threads; thread runs kept for the real loop (section 6) |
| Nits: future read-only-add ops; cache regression; live `Add` at re-validation; conservative cells; 32M vs 64M; return-type deviation; both changed M1 tests; check order pinned (11, last sub-case) and every-winner check (5) | All applied (sections 1-4, 6, 8) |
