# 03. Time travel and checkpoints (M3 design gate)

Status: **proposed** (2026-12-10). Author: `data-architect` (T30-T32). Builds on [01-log.md](01-log.md) and
[02-concurrency.md](02-concurrency.md), both approved. 01-log's M3 plug-in row binds this design: **defaulted parameters and
fields only**, `replay(commits, base=)` (built in M2), `load_snapshot` reads `_last_checkpoint` first, checkpoints carry
`tombstones`, `scan(as_of=)` under D-009. Cards: **P** ([protocol](../sources/delta-protocol-log.md)),
**T** ([timestamps](../sources/delta-timestamps-time-travel.md)). Numbers marked *measured* come from a spike (`ckpt_spike.py`,
this laptop, 8 cores, pyarrow 26.0.1, Python 3.12.3; script and output are in the handoff, to be filed under
`docs/evidence/m3/`). Everything else is an *estimate*, using 6.5 ms per MinIO request (02 section 6).

## 1. Premise check

| Claim in the brief | What the spike says | Consequence |
|---|---|---|
| "Snapshot load at 10k commits under 2 s on LocalStore" needs checkpoints | M2 full replay (LIST + 10k GETs) of 10k one-file commits on LocalStore: **825 ms measured**, 428 ms of it the LIST | On LocalStore the timing passes **without** checkpoints. The real guard is a **request count**: 0 LISTs and at most K+4 GETs (section 7). The 2 s claim matters on MinIO: 10k GETs is about **65 s** *estimate* |
| A checkpoint must be "torn-safe" | `put` is temp + fsync + `os.replace` (Local) or one PUT (S3), so lakelog never publishes a torn object | Torn and corrupt checkpoints only arrive from outside lakelog, as bit rot or a copy. The reader still validates them (section 5) |
| `Table.open` is cheap | `open` LISTs `_log/`: 428 ms at 10k on LocalStore *measured* | `open` GETs v0 instead (1 request) |

## 2. Time travel (T30)

`Table.snapshot(version=None, *, as_of: int | None = None)` and `scan(version=None, *, as_of=None)`. `as_of` is ms since epoch
(the `Clock` unit). Passing both raises `ValueError`.

| Case (`L` = latest snapshot) | Result | Why |
|---|---|---|
| `ts(0) <= as_of <= ts(L)` | The **highest version v with `ts(v) <= as_of`** | lakelog's documented rule. Card T marks Delta's exact rule *unverified*, so lakelog defines its own (T, "What lakelog does") |
| `as_of < ts(0)` | `NotFound("table did not exist at ...")` | Nothing to read. Same error as a version past the latest |
| `as_of > ts(L)` | `NotFound("after the latest commit at ts(L); use snapshot()")` | **Repeatability.** A commit landing later is stamped `max(clock, ts(L)+1)`, which can still be `<= as_of`, so the answer could change. When `as_of <= ts(L)`, every later stamp is `> ts(L) >= as_of`, so every answer lakelog returns is final (invariant 4) |
| `as_of == ts(v)` | v | `<=` |

**Clock going backward.** Resolution uses commit stamps, never wall time. M2 forces `ts = max(clock(), prev+1)` (invariant 8),
and replay rejects a log whose stamps do not strictly increase. A writer with a fast clock pins later stamps to prev+1 until
wall time catches up (D-009 addendum). A commit made at wall time 3000 inside that window is stamped after 5000, so
`as_of=3000` does not see it. That is the documented cost of monotonic stamps.

**Lookup without reading every commit** (`log.version_at(store, root, as_of, latest) -> Version`). `latest` comes from
`Table.snapshot()`, so it is cached, or loaded as in section 5. GET v0 for `ts(0)`. Then binary search over `[0, L.version]` with
`lo` such that `ts(lo) <= as_of` and `hi` such that `ts(hi) > as_of`, reading each probe's `commit_info` with `read_commit`
(GET). This is valid because stamps strictly increase. Cost: `1 + ceil(log2(L))` GETs, **15 at 10k**, then a pinned load of
v (section 5, at most 11 GETs). Total about 26 requests, ~170 ms on MinIO *estimate*. Rejected: a timestamp index inside the
checkpoint (a second copy of the stamps that can disagree with the log, and it still needs the tail), and LIST plus
object mtimes (T: mtimes change when a table is copied).

**`history()` stays as is**: LIST plus a GET of every commit, newest first. Asking for every `CommitInfo` is O(n) by nature, and
it is not on the done-when path. A `limit=` parameter comes with `cli.py history` if the runbook needs one.

## 3. Checkpoint format (T31)

One Parquet object per checkpoint: `<table>/_log/<N:020d>.checkpoint.parquet` (P: "`n.checkpoint.parquet` ... zero padded
to 20"). It holds the full `Snapshot` at N. It has one row per entry, and exactly one column is non-null in each row (the
Delta layout). `COMMIT_NAME` (`^\d{20}\.json$`) already ignores the file.

```python
SCHEMA = pa.schema([                                                   # checkpoint.py, compared with Schema.equals on read
  ("header",    pa.struct([("version", int64), ("timestamp_ms", int64), ("commit_id", string)])),   # exactly 1 row
  ("protocol",  pa.struct([("min_reader_version", int64), ("min_writer_version", int64)])),        # exactly 1 row
  ("metadata",  pa.string()),            # exactly 1 row: the commit-wire JSON body of Metadata (01-log section 2)
  ("txn",       pa.struct([("app_id", string), ("version", int64), ("cursor", string)])),           # 1 row per app
  ("add",       pa.struct([("path", string), ("size", int64), ("stats", string), ("data_change", bool_)])),  # 1 per live file
  ("tombstone", pa.struct([("path", string), ("removed_ms", int64)])),                             # 1 per tombstone
])
```

| Decision | Why |
|---|---|
| Typed columns for `add`, `txn` and `tombstone` | Decoding 9,900 adds plus 100 tombstones to a `Snapshot` takes **34 ms measured**, about 3.4 us per file. M2's JSON path costs ~40 us per commit read and decoded ((825 - 428 ms of LIST) / 10k, *measured*), about 10x more. DuckDB can query `add.path` for the runbook |
| `metadata` as the 01-log wire JSON (new public `actions.metadata_json` / `metadata_from_json`, ~6 lines) | The schema is a recursive `Field` tree with an id on every nested field, and Arrow columns cannot hold unbounded depth. Reusing the one wire codec means nested ids and `next_field_id` round-trip exactly as in commits (verified there with `check_metadata=True`), and M4 schema changes need no checkpoint change. Delta stores `schemaString` as JSON for the same reason |
| `header.commit_id` | Identity: the reader checks it against commit N in the log (section 5), so a checkpoint from another history at the same path is never used |
| Every tombstone kept | 01-log binding. Expiring tombstones only in checkpoints would break `checkpoint == replay`. M6 decides expiry for both paths together |
| Every `Txn` kept, latest per app | Same as replay (latest wins, the cursor rides along) |
| No `Unknown` and no reader version above 1 | A checkpoint is encoded only from a `Snapshot`, and replay already raised `CorruptTable` (unknown tag under v1) or `UnsupportedProtocol` before one existed. So the writer cannot meet either |
| Reader gate | `decode_checkpoint`: (1) the Parquet read fails (truncated, bad CRC) -> `CorruptTable`; (2) the schema is not equal to `SCHEMA` -> `CorruptTable`, **including a newer lakelog's richer format**, which then falls back to log replay, and that replay applies the log's own protocol gate; (3) `protocol.min_reader_version > 1` -> `UnsupportedProtocol`, raised as is: the log at N has the same protocol, so replay would raise it too; (4) wrong row counts, a duplicate path or app, or a constructor `ValueError` -> `CorruptTable` |
| Determinism | Rows are sorted: header, protocol, metadata, txns by `app_id`, adds by path, tombstones by path. Fixed writer options: `compression="zstd"`, `write_page_checksum=True`, read with `page_checksum_verification=True`. **Logical** determinism is the contract: equal snapshots decode equal. **Byte** determinism holds per pyarrow version (*measured*: equal bytes twice), because the footer's `created_by` names the pyarrow version |
| Size | 198 KB at 10k live files with 100 B stats each *measured* (zstd) |

`checkpoint.py` is pure, like `actions.py`: `encode_checkpoint(snap, commit_id) -> bytes` and
`decode_checkpoint(data) -> tuple[Snapshot, str]`. All I/O stays in `log.py`, the only module that builds layout keys (01-log
section 4).

## 4. Write protocol

| Step | Rule |
|---|---|
| Who | (a) `Table._commit`, after `commit()` returns version v with `v > 0 and v % K == 0`, `K = checkpoint.INTERVAL = 10`. It applies to every Table write (`append`, `delete_where`). `commit()` itself does not change. (b) `Table.checkpoint() -> Version`, explicit (operator, M5 `maintain.py`), at the latest version. Bare `commit()` calls (tests, harness) never checkpoint |
| Snapshot at v | The committer folds forward from `txn.read`: `catch_up(store, root, txn.read, limit=v - txn.read.version)`. That is usually **1 GET** (its own commit), and the last winner gives v's `commit_id`. A rebase makes it more GETs, never a full load. `Table.checkpoint()` uses `snapshot()` plus `read_commit(v)` for the id |
| Parts first | `put(checkpoint_key(v), encode_checkpoint(snap, commit_id))`. **`put` (overwrite), not `put_if_absent`**: the content is a pure function of the immutable commits 0..v, so concurrent writers write equal content, and the last one wins harmlessly. Overwriting also repairs a corrupt or foreign checkpoint N on rewrite. `put_if_absent` would make corruption permanent and buys nothing, since a checkpoint is never a claim |
| Pointer last | `put("_log/_last_checkpoint", b'{"version":v}')`. That is the whole content. **No size, no hash**: the checkpoint validates itself (footer, page CRC, schema, header version, commit_id). A second copy of size or hash could disagree, and would disagree legitimately after an overwrite by another pyarrow version (01-log: "two copies ... can disagree") |
| Pointer race | Unconditional `put`, no read-before-write. Two checkpointers can finish out of order (v20's pointer lands after v30's), so the pointer **regresses**. That is harmless: readers never assume the pointer is newest, the tail is longer, and the next checkpoint repairs it. A read-then-put guard was rejected because the likely stall is a hung pointer PUT, which a guard does not cover |
| Best effort | In (a), any `Exception` from the checkpoint path is logged at WARNING (`lakelog.checkpoint`, `outcome="failed"`) and swallowed, and `append` returns v. **A checkpoint must never turn a durable commit into a raised error**: the caller would retry, and a plain `append` would commit twice (at-least-once, 01-log). `Table.checkpoint()` raises |
| No runtime round trip (L-008 weighed) | L-008 guards against a writer bricking the table. A checkpoint cannot do that: the reader rejects a bad one and replays the log. A lossy codec (one that decodes, but wrong) is invariant 5's job (section 8). The round trip would cost +34 ms per checkpoint *measured*, which puts the amortized cost over ADR-001's 25% trigger (section 7) |
| Store needs | None. `ObjectStore.put` exists and is atomic and durable on all three adapters: Memory assigns under the lock, Local does temp + fsync + `os.replace` + directory fsync, S3 does one `put_object` |

## 5. Read protocol

`log.load_snapshot(store, root, version=None)` keeps its signature (19 call sites in `test_log.py`). It now starts from a
checkpoint, and M2's LIST-plus-GET-by-number path stays as the fallback. A **valid checkpoint c** passes
`decode_checkpoint`, **and** GET commit c exists, **and** its `commit_id` and `timestamp_ms` equal the header's.

| Read | Steps | Requests at 10k |
|---|---|---|
| Latest | GET pointer -> c. Validate c. `catch_up(store, root, ckpt_snapshot)`: GET c+1.. until `NotFound`, bounded by `limit=1000` (D-026, L-009). **No LIST**: freshness comes only from the 404 (L-006) | pointer + checkpoint + commit c + <=9 tail + one 404 = **<=13** |
| Pinned v | Candidates in order: c1 = `v - v % K` if > 0, then c2 = pointer if `c2 <= v` (P: "the checkpoint used must not be newer than the time travel version"). Use the first valid one. Tail = `catch_up(limit=v - c)`. If it stops below v, one LIST decides: `v > listed max` -> `NotFound`, otherwise `CorruptTable` (hole, M2 rule) | c1 valid: checkpoint + commit c + <=9 tail = **<=11**, no LIST |
| `as_of` | Section 2, then Pinned | ~26 |

| Situation | Behaviour | Logged |
|---|---|---|
| Pointer missing (table younger than K, or first pointer PUT not landed) | Pinned: probe c1. Latest: M2 path (LIST + GET 0..top) | No (normal) |
| Pointer unparsable (not a JSON object with an int `version >= 0`) | As missing | WARNING `checkpoint_invalid` |
| Pointer names a missing, torn or corrupt checkpoint (bad CRC, bad schema, bad rows) | Next candidate, else M2 path. **Never fail a read that the log can answer** | WARNING, with key and reason |
| Checkpoint newer than any commit (log truncated outside lakelog) | The identity GET of commit c returns `NotFound` -> invalid -> M2 path, which reports what the log holds | WARNING |
| Checkpoint from another history (table deleted and recreated at the same path, objects copied) | `commit_id` mismatch -> invalid. The next checkpoint at that N overwrites it | WARNING |
| Pointer older than a newer checkpoint (crash between parts and pointer; regressed pointer) | Used as is. The tail is longer (<= 2K typically), and the result is still exact | No |
| Tail reaches `limit` (pointer lags by more than 1000 versions, or a firehose outruns the reader) | Return the snapshot at the cut version. It is an exact committed state, but may be older than a commit that finished before the call. That needs a pointer more than 1000 behind, which lasts at most K commits, or writers outrunning the reader, where "latest" has no stable meaning. A `Table`'s own commits are never affected: its `snapshot()` catches up from its cache, not from the pointer | WARNING `tail_cut` |
| `UnsupportedProtocol` from a checkpoint or the tail | Raised; no fallback, because the log says the same | n/a |

`Table.open` checks existence with GET v0 (`NotFound` -> "no table"), not a LIST. That cuts 428 ms at 10k on LocalStore
*measured*, and 10 LIST pages on S3.

## 6. Crash table and concurrency

| Crash or fault | Visible state | Recovery |
|---|---|---|
| Committer dies after its commit lands, before the checkpoint | No checkpoint at v; the pointer lags | Next multiple of K. Readers use an older checkpoint plus a longer tail |
| During the parquet `put` | Local: temp in `.lakelog-tmp/` with the final name absent or old (`os.replace` is atomic). S3: absent or whole | As above. M6 sweeps temps |
| After the parquet, before the pointer | Checkpoint v exists, pointer at v-K or missing | Latest reads use v-K (or replay). Pinned reads in `[v, v+K)` find v via c1. Heals at v+K |
| Pointer `put` and power loss (Local) | Old or new pointer (`os.replace` + dir fsync); never torn | Both valid |
| Torn or bit-rotted parquet (outside lakelog) | Truncation -> `ArrowInvalid`; flipped byte -> `OSError` (page CRC); both *measured* | Fallback + WARNING. An explicit `checkpoint()` or the next multiple writes a newer one; v itself is rewritten only if v is checkpointed again (runbook: delete the file) |
| Checkpoint `put` raises (network, 409, bug) | Commit durable | `append` still returns v; WARNING `failed` |
| Two checkpointers, same v (`Table.checkpoint()` racing the committer) | Equal content; last `put` wins | None needed |
| Slow checkpointer regresses the pointer | Pointer < newest checkpoint | Longer tail; next checkpoint repairs |

**Concurrency with M2.** Checkpoint and pointer keys are not commit keys, so a checkpoint never claims a version, never
takes part in `put_if_absent`, and never causes a `Conflict`. The commit loop never reads checkpoints: `catch_up` rebases
from the in-memory `read`. Checkpointing runs **after** `commit()` returns, outside the retry loop. It adds latency to every
K-th Table write only (section 7) and blocks no one. Its content depends only on immutable commits 0..v, so no interleaving
can make it wrong. **Chaos addition:** after each `make chaos` run, a cold `load_snapshot()` and a pinned load at every
multiple of K must equal full replay (O8). The 16 x 500 run writes about 800 checkpoints, so it exercises races and pointer
regressions for free.

## 7. Performance

| Per 10k commits, 10k live files | M2 (no checkpoint) | M3 latest read | M3 checkpoint write (every K) |
|---|---|---|---|
| Requests | 1 LIST (10 pages on S3) + 10k GETs | open GET v0 + <=13 (section 5) = **<=14**, 0 LIST | 1 GET (own commit) + 2 PUTs |
| LocalStore | **825 ms measured** | **33 ms measured** (checkpoint at 9,991 + 9 tail GETs + 404, excluding pointer and open) | encode **22 ms measured** + 2 fsync'd puts (~2.3 ms each *measured*) = ~27 ms |
| MinIO | ~65 s *estimate* | 14 x 6.5 ms + 34 ms decode + 198 KB transfer = **~0.15 s** *estimate* | 22 ms + 3 x 6.5 ms = ~42 ms, so **~4.2 ms per commit amortized**, 21% of a 19.6 ms uncontended commit (02: 51 commits/s). Under ADR-001's 25% trigger, but close |

**Scaling of the checkpoint itself:** decode ~3.4 us and encode ~2.2 us per live file *measured*, so linear. At 100k live files
that is ~0.35 s decode and ~0.22 s encode (~25 ms per commit amortized with the 2 MB PUT, over the trigger). Compaction (M5) is the first lever
and multi-part checkpoints are the second (ADR-001 scale-out).

**10k-commit fixture.** Encode 10k commits in memory (1 `Add` each with 100 B stats, a `Remove` every 100, a `Txn` every
7) and write each with `encode_commit` + `Path.write_bytes` straight into a `LocalStore` root: **0.92 s measured**.
`write_commit` would fsync each one: 2.34 ms x 10k = **23 s measured**. The read path is identical either way (same bytes,
same keys), and fsync durability is what M1/M2 tests already cover. The checkpoint and pointer are written with the **real**
`write_checkpoint`, at 9,990 with a 10-commit tail (the worst tail). This is a session-scoped pytest fixture.

| Test | Tier | Asserts |
|---|---|---|
| 10k load, LocalStore | `make check` (~1.5 s *estimate*) | cold `Table.open(...).snapshot()` < 2 s; via a counting store, **0 LIST and <= 14 GETs**; result == in-memory `replay` (8 ms *measured*) |
| 10k `as_of`, LocalStore | `make check` | resolves the stamp of v7,777 to 7,777 with <= 15 commit GETs for the search |
| 10k load, MinIO | `make it` (fixture uploaded with 16 threads, ~5 s *estimate*) | < 2 s, same request bounds |
| Benchmark (p50/p99 over runs, hardware) | T62 `bench/` | Not M3 |

## 8. Invariant 5 and the CI job (T32)

**Invariant 5:** for every N, `load_snapshot(store, root, N)` either equals `replay(read_commits(0..N))` or raises the same
exception class. It covers the codec (encode/decode) **and** the read path (candidates, identity, tail).

| Layer | Test | Tier |
|---|---|---|
| Codec | Hypothesis, reusing T11's commit strategies: for each prefix N, `decode_checkpoint(encode_checkpoint(s, id)) == (s, id)` and `replay(c[N+1:], base=decoded) == replay(c)`. Covers `cursor` None vs `""`, `stats` None, nested ids, empty `files`, unicode names. Encoding twice gives equal bytes | `make check` |
| End to end, `tests/test_checkpoint_equivalence.py`, marker `equivalence` | LocalStore table, about 250 versions: 200 appends (8 with `Txn(ingest, n, cursor)`), 20 `delete_where` (removes, rewrites, tombstones, a re-added path), one additive `Metadata` change via `commit()` at ~v150, one hand-written commit with an unknown field inside an `add` (ignored by decode), and an explicit `Table.checkpoint()` at a non-multiple (v137). Assert invariant 5 for **every** N plus a cold latest load. Then append a `Protocol(2, 2)` commit: latest raises `UnsupportedProtocol` on both paths, N below it stays equal. A second table with an unknown tag under v1 raises `CorruptTable` on both paths | `make check` and the CI job |
| Checker self-test (doctored data) | Put a **doctored** checkpoint at 100: valid Parquet with the correct header and `commit_id`, but one `Add` dropped. The checker must report exactly versions 100..109. Same for a tombstone `removed_ms` + 1 and a stale `Txn` cursor | same |
| Code mutations (L-004), each must turn `make equivalence` red, output saved to `docs/evidence/m3/mutation.txt` | (1) encode skips tombstones; (2) decode drops `cursor`; (3) the tail starts at c+2; (4) the identity check always passes, so the doctored-identity case returns a wrong snapshot | once, by the builder |

**Makefile:** `equivalence:` -> `uv run pytest -m equivalence` (added to `.PHONY`); pyproject marker
`"equivalence: checkpoint N equals replay 0..N (invariant 5)"`. The marker is not excluded by `addopts`, so `make check` runs it
too. **ci.yml:** a job `checkpoint-equivalence` with `needs: check` and the same pinned checkout and setup-uv steps,
`timeout-minutes: 10`, `permissions: contents: read`, and `run: make equivalence`. The named job is PLAN section 4's CI row: a red
check named after the invariant. ~10 s *estimate*.

**Hand-derived cases for T30/T31** (K = 10; GET counts read from a counting store):

| # | Setup | Expected |
|---|---|---|
| 1 | create at clock 1000; appends at clock 5000, 3000, 4000, 6000 | stamps 1000, 5000, 5001, 5002, 6000. `as_of`: 999 `NotFound`; 1000 -> 0; 4999 -> 0; 5000 -> 1; 5001 -> 2; 5500 -> 3; 6000 -> 4; 6001 `NotFound`. `snapshot(1, as_of=1)` `ValueError` |
| 2 | 25 appends | checkpoints at 10 and 20 only; pointer `{"version":20}`. A cold latest load does 9 GETs (pointer, ckpt 20, commit 20, 21..25, 404 at 26), 0 LIST |
| 3 | same, pinned 17 / 5 | 17: ckpt 10, commit 10, 11..17, 0 LIST. 5: no probe, M2 path |
| 4 | ckpt 20 truncated to half / one byte flipped / extra column / foreign `commit_id` / pointer `b"{"` / pointer -> 30 | every load == full replay; one WARNING each |
| 5 | store raising on `.checkpoint.parquet` puts / on the pointer put | `append` returns 10, log has v10, WARNING `failed` / ckpt 10 exists, no pointer, pinned 12 uses it |
| 6 | pointer reset to 10 after ckpt 20 | equal result; GETs = 3 + 15 + 1 |
| 7 | `Firehose` store with a checkpoint | returns with log GETs <= 1000 + 3; WARNING `tail_cut` (L-009) |
| 8 | explicit `checkpoint()` at 25 | pointer 25; cold load = 4 GETs |

## 9. Module changes

| Module | Change | Lines *estimate* |
|---|---|---|
| `checkpoint.py` (new, pure) | `INTERVAL = 10`, `SCHEMA`, `encode_checkpoint`, `decode_checkpoint` (gate order in section 3) | ~70 |
| `actions.py` | `metadata_json(m) -> str`, `metadata_from_json(s) -> Metadata` (wrap the existing private codec) | ~6 |
| `log.py` | `checkpoint_key`, `POINTER`, `write_checkpoint(store, root, snap, commit_id)`, `read_checkpoint(store, root, v) -> Snapshot \| None` (validate + WARNING), `load_snapshot` (section 5), `version_at` (section 2) | ~55 |
| `table.py` | `snapshot`/`scan(as_of=)`, `checkpoint()`, the best-effort hook in `_commit`, `open` by GET v0 | ~30 |
| `store.py`, `replay.py`, `commit.py`, `conflict.py` | None | 0 |
| `Makefile`, `pyproject.toml`, `ci.yml` | `equivalence` target and marker; `checkpoint-equivalence` job | ~15 |

Arrows (no cycles): `checkpoint -> actions, replay, errors`; `log -> store, actions, replay, checkpoint, errors`;
`table -> commit, conflict, log, checkpoint (INTERVAL), store, actions, replay, errors`. **Deviation from PLAN's module row:**
PLAN puts `write_checkpoint`/`load_latest` in `checkpoint.py`. Here the format is in `checkpoint.py` and the I/O in `log.py`,
because `log.load_snapshot` must call the checkpoint reader. Putting the I/O in `checkpoint.py` would need `log -> checkpoint
-> log` (a cycle) or a rename of `load_snapshot` across 19 test sites. Logging: logger `lakelog.checkpoint`,
`extra={"lakelog": {table, version, outcome: written|failed|invalid|tail_cut, reason, bytes, files, elapsed_ms}}` (M2 style).

## 10. ADR-003: the committer checkpoints every K=10, best effort

**Context.** Without checkpoints a cold load is O(versions): 10k GETs, ~65 s on MinIO *estimate*. PLAN fixes K = 10 and a
2 s load at 10k. Writers: one ingest job, one maintenance job, occasional deletes, so the commit rate is about 0.2-30 per
second (02 section 6). Costs are at 1x = 10k commits / 10k live files and 10x = 100k / 100k, worst case before compaction.

| | A: committer of v (v % 10 == 0), synchronous, best effort (pick) | B: maintenance job (`maintain.py`) checkpoints every T = 60 s | C: no checkpoints; LIST to find versions, replay all |
|---|---|---|---|
| Cold load, 1x | <=14 requests, ~0.15 s MinIO *est*, 33 ms Local *measured* | tail = rate x T: 12 GETs at 0.2/s, **900 GETs (~6 s)** at 15/s | 10 LIST pages + 10k GETs: 825 ms Local *measured*, ~65 s MinIO *est* |
| Cold load, 10x | <=14 requests + 0.35 s decode: ~0.5 s *est* | same tail problem, plus 0.35 s | ~11 min MinIO *est* |
| Write cost, 1x | ~42 ms per 10 commits: 4.2 ms per commit (21%), paid on every 10th commit's latency | ~42 ms per minute, off the commit path | 0 |
| Write cost, 10x | ~0.25 s per 10 commits (over the 25% trigger) | ~0.25 s per minute | 0 |
| Load bound holds when | any writer runs; it is tied to the version count | the job is alive. A dead job degrades to C without anyone noticing | never at scale |
| New moving parts | none (a hook in `Table._commit`) | schedule, liveness alert | none |

**Pick: A.** It is the only option whose tail is bounded by **versions** (<= K-1) rather than by time or by job liveness, and
it needs no new component. B keeps a role anyway: `maintain.py` calls `Table.checkpoint()` after compaction (T51), so the pointer
also moves when the committers are quiet. **What A gives up:** every 10th write carries ~42 ms more latency at 10k files (a p90
bump, not p50), and the checkpoint cost grows with live files (ADR-001's known cost). **Reverse trigger:** T62 measures the
amortized checkpoint write above 25% of uncontended commit latency at the production file count (after compaction), or the
p99 commit latency over 2 s. Then committers stop checkpointing and B takes over, with K kept as the job's trigger in versions.
**Reversible:** yes. Checkpoints are a cache: readers validate them and fall back to the log, so who writes them, K, and even
the file format can change without migration (an old reader treats a new schema as invalid and replays).
**Status:** proposed.
