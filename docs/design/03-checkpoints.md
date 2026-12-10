# 03. Time travel and checkpoints (M3 design gate)

Status: **approved (reviews folded in)** (2026-12-10). Author: `data-architect` (T30-T32). Reviews: Fable 5.2 and Opus,
saved verbatim in [`docs/evidence/m3/`](../evidence/m3/); resolutions in section 11. Builds on [01-log.md](01-log.md) and
[02-concurrency.md](02-concurrency.md), both approved. 01-log's M3 plug-in row binds this design: **defaulted parameters and
fields only**, `replay(commits, base=)` (built in M2), `load_snapshot` reads `_last_checkpoint` first, checkpoints carry
`tombstones`, `scan(as_of=)` under D-009 (amended in section 2). **Declared deviations from that row and ADR-001:**
`list(prefix, start_after="")` is not built, and the tail is read by GET-until-404 instead of a LIST, because no M3 path
LISTs the tail and a LIST is not a point-in-time view (L-006). Cards: **P** ([protocol](../sources/delta-protocol-log.md)),
**T** ([timestamps](../sources/delta-timestamps-time-travel.md)). Numbers marked *measured* come from two spikes on this laptop
(8 cores, pyarrow 26.0.1, Python 3.12.3): `ckpt_spike.py` (single runs, ~100 B stats) and `m3-fold-bench.py` (p50 and max over
7 runs, ~800 B stats). Both scripts and their output are filed under `docs/evidence/m3/` in T31's first commit. Everything else
is an *estimate*, using 6.5 ms per MinIO request (02 section 6).

## 1. Premise check

| Claim in the brief | What the spike says | Consequence |
|---|---|---|
| "Snapshot load at 10k commits under 2 s on LocalStore" needs checkpoints | M2 full replay (LIST + 10k GETs) of 10k one-file commits on LocalStore: **825-980 ms measured**, 428 ms of it the LIST | On LocalStore the timing passes **without** checkpoints. The real guard is a **request count**: 0 LISTs and at most K+4 GETs, quiescent (section 7). The 2 s claim matters on MinIO: 10k GETs is about **65 s** *estimate* |
| A checkpoint must be "torn-safe" | `put` is temp + fsync + `os.replace` (Local) or one PUT (S3), so lakelog never publishes a torn object | Torn and corrupt checkpoints only arrive from outside lakelog, as bit rot or a copy. Page CRCs do **not** cover the Parquet footer (Fable: 5 of 51,368 single-bit flips decoded to a wrong table), so the reader checks counts too (section 3) |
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

**D-009 amended (for the orchestrator to file).** D-009 says "a t after the latest commit resolves to the latest". This design
reverses that clause: t > ts(L) raises `NotFound`, for the repeatability reason above. Cost: `scan(as_of=wall_ms())` raises
unless a commit lands after t; such a caller wants `scan()`. Delta's behaviour here is *unverified* (card T). Reversible: yes.

**Clock going backward.** Resolution uses commit stamps, never wall time. M2 forces `ts = max(clock(), prev+1)` (invariant 8),
and replay rejects a log whose stamps do not strictly increase. A writer with a fast clock pins later stamps to prev+1 until
wall time catches up (D-009 addendum). A commit made at wall time 3000 inside that window is stamped after 5000, so
`as_of=3000` does not see it. That is the documented cost of monotonic stamps.

**Lookup without reading every commit** (`log.version_at(store, root, as_of, latest) -> Version`). `latest` comes from
`Table.snapshot()`, so it is cached, or loaded as in section 5. GET v0 for `ts(0)`. Then binary search over `[0, L.version]` with
`lo` such that `ts(lo) <= as_of` and `hi` such that `ts(hi) > as_of`, reading each probe's `commit_info` with `read_commit`
(GET). This is valid because stamps strictly increase. A probe that gets `NotFound` raises `CorruptTable` (a hole below L).
Cost: `1 + ceil(log2(L))` GETs, **15 at 10k**, then a pinned load of v (section 5, at most 11 GETs quiescent). With a warm L
that is ~26 requests; a cold `scan(as_of=)` adds the latest load (<=14), so **~40 requests**, ~0.26 s on MinIO *estimate*.
**Limitation:** `as_of` needs the latest snapshot, so after a later `Protocol(2, _)` commit `snapshot(version=100)` works but
`snapshot(as_of=ts(100))` raises `UnsupportedProtocol`. Rejected: a timestamp index inside the checkpoint (a second copy of the
stamps that can disagree with the log, and it still needs the tail), and LIST plus object mtimes (T: mtimes change on copy).

**`history()` stays as is**: LIST plus a GET of every commit, newest first. Asking for every `CommitInfo` is O(n) by nature, and
it is not on the done-when path. A `limit=` parameter comes with `cli.py history` if the runbook needs one.

## 3. Checkpoint format (T31)

One Parquet object per checkpoint: `<table>/_log/<N:020d>.checkpoint.parquet` (P: "`n.checkpoint.parquet` ... zero padded
to 20"). It holds the full `Snapshot` at N. It has one row per entry, and exactly one column is non-null in each row (the
Delta layout). `COMMIT_NAME` (`^\d{20}\.json$`) already ignores the file.

```python
SCHEMA = pa.schema([                                                   # checkpoint.py, compared with Schema.equals on read
  ("header",    pa.struct([("version", int64), ("timestamp_ms", int64), ("commit_id", string),
                           ("adds", int64), ("txns", int64), ("tombstones", int64)])),                # exactly 1 row
  ("protocol",  pa.struct([("min_reader_version", int64), ("min_writer_version", int64)])),        # exactly 1 row
  ("metadata",  pa.string()),            # exactly 1 row: the commit-wire JSON body of Metadata (01-log section 2)
  ("txn",       pa.struct([("app_id", string), ("version", int64), ("cursor", string)])),           # 1 row per app
  ("add",       pa.struct([("path", string), ("size", int64), ("stats", string), ("data_change", bool_)])),  # 1 per live file
  ("tombstone", pa.struct([("path", string), ("removed_ms", int64)])),                             # 1 per tombstone
])
```

| Decision | Why |
|---|---|
| Typed columns for `add`, `txn` and `tombstone` | Decoding 9,900 adds plus 100 tombstones to a `Snapshot` takes **34 ms measured** (~100 B stats; 50 ms p50 at ~800 B), about 3.4-5 us per file. M2's JSON path costs ~40 us per commit read and decoded ((825 - 428 ms of LIST) / 10k, *measured*), about 10x more. DuckDB can query `add.path` for the runbook |
| `metadata` as the 01-log wire JSON (new public `actions.metadata_json` / `metadata_from_json`, ~6 lines) | The schema is a recursive `Field` tree with an id on every nested field, and Arrow columns cannot hold unbounded depth. Reusing the one wire codec means nested ids and `next_field_id` round-trip exactly as in commits (verified there with `check_metadata=True`), and M4 schema changes need no checkpoint change. Delta stores `schemaString` as JSON for the same reason |
| `header.commit_id` | Identity: the reader checks it against commit N in the log (section 5), so a checkpoint from another history at the same path is never used |
| `header` counts (`adds`, `txns`, `tombstones`) | The footer's row counts are not CRC-covered; a flipped count truncates the table to well-formed rows (Fable, measured). The header values sit in a CRC-covered page, so a mismatch with the decoded rows rejects the file. Cheaper than a sha256 in the pointer, which would also be a second copy that can disagree |
| Every tombstone kept | 01-log binding. Expiring tombstones only in checkpoints would break `checkpoint == replay`. M6 decides expiry for both paths together |
| Every `Txn` kept, latest per app | Same as replay (latest wins, the cursor rides along) |
| Arrow-safe actions (L-008 for checkpoints) | JSON escapes a lone surrogate and holds any int, Arrow does neither: such a value would round-trip in `write_commit` and then fail every later checkpoint (the `Txn` stays latest per app). So the action constructors reject what a checkpoint cannot hold: `Add.path`, `Add.stats`, `Remove.path`, `Txn.app_id`, `Txn.cursor` must `str.encode()` as UTF-8, and `Add.size`, `Txn.version` must be < 2**63 (~8 lines in `actions.py`). `write_commit` then refuses them before the claim, and decode raises `CorruptTable` for a hand-written one. `CommitInfo.timestamp_ms` gets the same int64 bound. No `Unknown` and no reader version above 1 reach a `Snapshot` (replay raised first) |
| Reader gate | `decode_checkpoint` raises only `CorruptTable`, in this order: (1) the Parquet read fails (truncated, bad page CRC); (2) the schema is not equal to `SCHEMA`, **including a newer lakelog's richer format**, which then falls back to log replay and its own protocol gate; (3) shape: every row has exactly one non-null column; exactly one header, protocol and metadata row; add, txn and tombstone row counts equal the header's; no duplicate path or app; a constructor `ValueError` or `TypeError`; (4) `protocol.min_reader_version > 1`: lakelog never writes one, so it is damage or a foreign file. **Every** failure makes the checkpoint invalid; the log raises `UnsupportedProtocol` itself when it is real |
| Determinism | Rows are sorted: header, protocol, metadata, txns by `app_id`, adds by path, tombstones by path. Fixed writer options: `compression="zstd"`, `write_page_checksum=True`, read with `page_checksum_verification=True`. **Logical** determinism is the contract: equal snapshots decode equal. **Byte** determinism holds per pyarrow version (*measured*: equal bytes twice), because the footer's `created_by` names the pyarrow version |
| Size at 10k live files (zstd) | 198 KB with ~100 B stats (M3: no stats yet); **1.63 MB** with ~800 B stats (M4, ADR-001's ~1.5 MB) *measured* |

`checkpoint.py` is pure, like `actions.py`: `encode_checkpoint(snap, commit_id) -> bytes` and
`decode_checkpoint(data) -> tuple[Snapshot, str]`. All I/O stays in `log.py`, the only module that builds layout keys (01-log
section 4). **Scan order:** `Table.scan` iterates `sorted(snap.files)` (as `delete_where` already does), so row order is by
path, not commit order, and does not depend on whether the snapshot came from a checkpoint, a replay or a warm cache.

## 4. Write protocol

| Step | Rule |
|---|---|
| Who | (a) `Table._commit`, after `commit()` returns version v with `v > 0 and v % K == 0`, `K = checkpoint.INTERVAL = 10`. It applies to every Table write (`append`, `delete_where`). `commit()` itself does not change. (b) `Table.checkpoint() -> Version`, explicit (operator, M5 `maintain.py`), at the latest version. Bare `commit()` calls (tests, harness) never checkpoint |
| Snapshot at v | Base = `txn.read` if `v - txn.read.version <= K`, else (a far-behind cache after rebases) the pinned `load_snapshot(store, root, v - 1)` (section 5: ckpt v-K + commit + <= K-1 GETs). Then `catch_up(store, root, base, limit=v - base.version)`: usually **1 GET** (its own commit), never more than K; the last winner gives v's `commit_id`. Either way the key comes from `snap.version`; if it is not v, skip with WARNING. `Table.checkpoint()` uses `snapshot()` plus `read_commit(v)`. **Identity (verify round 3):** before either PUT, GET commit 0 and compare its `table_id` with the snapshot's; a mismatch means the handle cached the table before an out-of-band reset, so it drops its cache and raises `CorruptTable` (the hook swallows it as `failed`). +1 GET per checkpoint |
| Parts first | `put(checkpoint_key(v), encode_checkpoint(snap, commit_id))`. **`put` (overwrite), not `put_if_absent`**: the content is a pure function of the immutable commits 0..v, so concurrent writers write equal content, and the last one wins harmlessly. Overwriting also repairs a corrupt or foreign checkpoint N on rewrite. `put_if_absent` would make corruption permanent and buys nothing, since a checkpoint is never a claim |
| Pointer last | `put("_log/_last_checkpoint", b'{"version":v}')`. That is the whole content. **No size, no hash**: the checkpoint is validated by footer, page CRC, schema, shape, header counts and identity (section 3). A second copy of size or hash could disagree, and would disagree legitimately after an overwrite by another pyarrow version (01-log: "two copies ... can disagree") |
| Pointer race | Unconditional `put`, no read-before-write. Two checkpointers can finish out of order (v20's pointer lands after v30's), so the pointer **regresses**. Readers never assume the pointer is newest: a long tail re-anchors from a LIST (section 5), so a regressed or frozen pointer costs requests, never freshness |
| Best effort | In (a), any `Exception` from the checkpoint path is logged at WARNING (`lakelog.checkpoint`, `outcome="failed"`) and swallowed, and `append` returns v. **A checkpoint must never turn a durable commit into a raised error**: the caller would retry, and a plain `append` would commit twice (at-least-once, 01-log). `Table.checkpoint()` raises |
| No runtime round trip (L-008 weighed) | L-008 guards against a writer bricking the table. A checkpoint cannot do that: the reader validates it (now including counts and shape) and falls back to the log. A lossy codec (one that decodes, but wrong) is invariant 5's job (section 8). That is the reason; the cost (+34 ms per checkpoint) is not, since A is already at the ADR-001 trigger (section 7) |
| Store needs | None. `ObjectStore.put` exists and is atomic and durable on all three adapters: Memory assigns under the lock, Local does temp + fsync + `os.replace` + directory fsync, S3 does one `put_object` |

## 5. Read protocol

`log.load_snapshot(store, root, version=None)` keeps its signature (19 call sites in `test_log.py`). A **valid checkpoint c**
passes `decode_checkpoint`, **and** GET commit c exists, **and** its `commit_id` and `timestamp_ms` equal the header's. Every
loop that waits on writers is bounded (L-009); a tail to a **fixed** target is bounded by the target.

**Anchor from a LIST** (`_anchor(listing, target, floor)`, one helper used by every fallback): from one LIST of `_log/`, take
the listed `*.checkpoint.parquet` names in `(floor, target]`, newest first, and use the first valid one; none valid -> the
floor snapshot (the cut, or base None: full replay). Then the tail to `target` by GET. The LIST only proposes candidates and the max version; each candidate is
validated by the identity GET, and freshness comes from the 404 (L-006). A name the LIST missed only means an older anchor.

| Read | Steps | Requests at 10k (quiescent) |
|---|---|---|
| Latest | GET pointer -> c (a JSON object with `type(version) is int` and `>= 0`). Validate c. Tail: GET c+1.. until `NotFound`, `limit=STALE = 10 * K = 100`. Reached the 404: done. **No LIST** | pointer + checkpoint + commit c + <=9 tail + one 404 = **<=13** |
| Latest, re-anchor | Pointer missing, unparsable or invalid, **or** the tail hit `STALE` (pointer regressed or frozen): one LIST -> m = max listed commit (none -> `NotFound`). Base = `_anchor(m, floor=` the cut snapshot, if any`)`. Tail to m, then `catch_up(limit=1000)` to the 404. If that is cut too (writers outrun the reader), return it with WARNING `tail_cut`: it is >= m, so it holds every commit acked before the call | 1 LIST + anchor + tail; exact. Only a true firehose returns at a cut |
| Pinned v | v < K: base None, GET 0..v. Otherwise c1 = `v - v % K`; if invalid, `_anchor(v)`. Tail to v. The pointer is not consulted (P: "the checkpoint used must not be newer than the time travel version"; c1 covers every checkpointed multiple, the LIST finds the rest). A tail that stops below v uses the LIST (one, reused if already taken): `v > listed max` -> `NotFound`, otherwise replay once more (v may have landed after the 404; commits are immutable) and a second miss is `CorruptTable` (hole, M2 rule) | c1 valid: checkpoint + commit c + <=9 tail = **<=11**, no LIST |
| `as_of` | Section 2, then Pinned | ~26 warm, ~40 cold |

`Table.snapshot()` warm path: if its `catch_up` from the cache is cut (limit 1000, M2), it drops the cache and does the cold
latest load above (pre-existing M2 gap, one line).

| Situation | Behaviour | Logged |
|---|---|---|
| Pointer missing (table younger than K, or first pointer PUT not landed) | Latest: re-anchor. Pinned: unaffected | No (normal) |
| Pointer unparsable (`{"version": true}` included) | As missing | WARNING `checkpoint_invalid` |
| A missing, torn, corrupt or foreign-protocol checkpoint | Next candidate from the LIST, else full replay. **Never fail a read that the log can answer** | WARNING, with key and reason |
| Checkpoint newer than any commit (log truncated outside lakelog) | The identity GET returns `NotFound` -> invalid | WARNING |
| Checkpoint from another history (table recreated at the same path, objects copied) | `commit_id` mismatch -> invalid. The next checkpoint at that N overwrites it | WARNING |
| A long-lived handle outlives a reset (`_log` removed, `Table.create` again): its cache is a mix of both histories | Never persisted: the writer's commit-0 `table_id` check fails, the hook skips and `Table.checkpoint()` raises `CorruptTable`; both drop the cache, so the handle's next read is cold and exact | WARNING `failed` (hook) |
| A long-lived handle outlives a same-table restore (commits above r deleted outside lakelog, then new commits at r..): commit 0 and `table_id` are unchanged | Not detected: the `table_id` check covers only a reset that rewrites commit 0, so the handle's next checkpoint persists its mixed cache for every reader | **Accepted cost** (verify round 4). Detecting it needs a GET per folded batch tip, not 1 per checkpoint (a cold-load anchor stays at v0 for an appending handle). Runbook: stop every writer before a restore and open fresh handles after it |
| Pointer regressed or frozen (crash before the pointer, slow pointer PUT, checkpoints failing for good) | Tail <= `STALE`: used as is, exact. Beyond: re-anchor; still exact. A frozen pointer with no newer checkpoint costs `STALE` + 1 LIST + a tail to m per cold read (slow, exact), and WARNING each time, so an operator sees it | WARNING `pointer_stale` |
| Tail cut twice (firehose) | Return the cut, an exact committed state >= m | WARNING `tail_cut` |
| `UnsupportedProtocol` | Only from the log (tail or replay), where it is genuine | n/a |

`Table.open` checks existence with GET v0 (`NotFound` -> "no table"), not a LIST. That cuts 428 ms at 10k on LocalStore
*measured*, and 10 LIST pages on S3.

## 6. Crash table and concurrency

| Crash or fault | Visible state | Recovery |
|---|---|---|
| Committer dies after its commit lands, before the checkpoint | No checkpoint at v; the pointer lags | Next multiple of K. Readers use an older checkpoint plus a longer tail |
| During the parquet `put` | Local: temp in `.lakelog-tmp/` with the final name absent or old (`os.replace` is atomic). S3: absent or whole | As above. M6 sweeps temps |
| After the parquet, before the pointer | Checkpoint v exists, pointer at v-K or missing | Latest reads use v-K (or re-anchor). Pinned reads in `[v, v+K)` find v via c1. Heals at v+K |
| Pointer `put` and power loss (Local) | Old or new pointer (`os.replace` + dir fsync); never torn | Both valid |
| Torn or bit-rotted parquet (outside lakelog) | Truncation -> `ArrowInvalid`; data-page flip -> `OSError` (page CRC); footer flip -> count or shape mismatch (section 3) | Fallback + WARNING. An explicit `checkpoint()` or the next multiple writes a newer one; v itself is rewritten only if v is checkpointed again (runbook: delete the file) |
| A commit above the pointed checkpoint deleted (outside lakelog; lakelog never writes a hole) | Latest reads stop at the hole with no WARNING (GET tail, no LIST by design); pinned reads past it and latest reads without the pointer raise `CorruptTable` | **Accepted cost.** A writer that reads the stale latest claims the hole and forks history over the surviving commits. Runbook: restore the commit; a hole above the newest checkpoint is invisible to latest reads, and writers will fill it |
| Checkpoint `put` raises (network, 409, IAM, bug), once or for good | Commit durable | `append` still returns v; WARNING `failed`. Readers stay exact (section 5, frozen pointer) |
| Two checkpointers, same v (`Table.checkpoint()` racing the committer) | Equal content; last `put` wins | None needed |
| Slow checkpointer regresses the pointer | Pointer < newest checkpoint | Longer tail or re-anchor; next checkpoint repairs |

**Concurrency with M2.** Checkpoint and pointer keys are not commit keys, so a checkpoint never claims a version, never
takes part in `put_if_absent`, and never causes a `Conflict`. The commit loop never reads checkpoints: `catch_up` rebases
from the in-memory `read`. Checkpointing runs **after** `commit()` returns, outside the retry loop. It adds latency to every
K-th Table write only (section 7) and blocks no one. Its content depends only on immutable commits 0..v, so no interleaving
can make it wrong. Under 16 writers the latest tail is K plus whatever landed meanwhile, so request bounds are asserted on
static fixtures only. **Chaos addition (O8):** after each `make chaos` run, one incremental fold over 0..top (`replay` of each
next commit onto the previous snapshot, ~8k GETs for 16 x 500) yields the reference snapshot at each multiple of K; each is
compared with a pinned `load_snapshot(k)` (~11 requests each, ~800 loads), plus one cold latest load against the final fold.
About 17k requests, ~2 min on MinIO *estimate*. The run writes about 800 checkpoints, so it exercises races and pointer
regressions for free.

## 7. Performance

| Per 10k commits, 10k live files | M2 (no checkpoint) | M3 latest read | M3 checkpoint write (every K) |
|---|---|---|---|
| Requests | 1 LIST (10 pages on S3) + 10k GETs | open GET v0 + <=13 (section 5) = **<=14**, 0 LIST, quiescent | 2 GETs (own commit, commit 0) + 2 PUTs |
| LocalStore | **825 ms measured** | **33 ms measured** (checkpoint at 9,991 + 9 tail GETs + 404, excluding pointer and open) | encode 22-39 ms (~100 B stats) + 2 fsync'd puts (~2.3 ms each) *measured* |
| MinIO, ~100 B stats (M3) | ~65 s *estimate* | ~0.15 s *estimate* | ~30 ms + 3 x 6.5 ms = ~50 ms, **~5 ms per commit = ~25%** of a 19.6 ms commit (02: 51 commits/s): **at** ADR-001's trigger |
| MinIO, ~800 B stats (M4) | same | 14 x 6.5 ms + 50 ms decode + 1.6 MB transfer = **~0.16 s** *estimate* | encode **53 ms p50, 102 ms max** *measured* + 3 requests + 1.6 MB PUT = ~65-90 ms, **~6.5-9 ms per commit = 32-45%**: **over** the trigger |

**Scaling** (100k live files, ~800 B stats, *measured*: encode 944 ms p50 / 1,075 ms max, decode 518 ms, 16 MB): a cold read
is ~0.8 s on MinIO *estimate*, so the 2 s bound holds at 10x; the write is ~1.1 s per 10 commits, **~110 ms per commit
amortized** *estimate*. **Plainly:** synchronous checkpointing at K=10 sits at the 25% trigger at 10k live files today and is
over it once M4 stats land. T62 is expected to trip the reverse trigger before compaction; option B (ADR-003) is the
pre-agreed fallback. Compaction (M5) is the first lever and multi-part checkpoints the second (ADR-001 scale-out).

**10k-commit fixture.** Encode 10k commits in memory (1 `Add` each with 100 B stats, a `Remove` every 100, a `Txn` every
7, stamps `1000 + 2v` so `ts(v)+1` lies strictly between versions) and write each with `encode_commit` +
`Path.write_bytes` straight into a `LocalStore` root: **0.92 s measured**. `write_commit` would fsync each one: 2.34 ms x 10k
= **23 s measured**. The read path is identical either way (same bytes, same keys), and fsync durability is what M1/M2 tests
already cover. The checkpoint and pointer are written with the **real** `write_checkpoint`, at 9,990 with a 10-commit tail
(the worst quiescent tail). This is a session-scoped pytest fixture.

| Test | Tier | Asserts |
|---|---|---|
| 10k load, LocalStore | `make check` (~1.5 s *estimate*) | cold `Table.open(...).snapshot()` < 2 s; via a counting store, **0 LIST and <= 14 GETs**; result == in-memory `replay` (8 ms *measured*) |
| 10k `as_of`, LocalStore | `make check` | `ts(7777) - 1` -> 7,776; `ts(7777)` -> 7,777; `ts(7777) + 1` -> 7,777; each with <= 15 commit GETs for the search |
| 10k load, MinIO | `make it` (fixture uploaded with 16 threads, ~5 s *estimate*) | < 2 s, same request bounds |
| Benchmark (p50/p99 over runs, hardware) | T62 `bench/` | Not M3 |

## 8. Invariant 5 and the CI job (T32)

**Invariant 5:** for every N **of an intact log 0..N**, `load_snapshot(store, root, N)` either equals
`replay(read_commits(0..N))` or raises the same exception class. It covers the codec and the read path (candidates, identity,
anchor, tail). Where the log below a valid checkpoint c is gone or damaged, the checkpoint read may succeed while replay raises;
that is intended (M6 log cleanup relies on it).

| Layer | Test | Tier |
|---|---|---|
| Codec | Hypothesis, reusing T11's commit strategies: for each prefix N, `decode_checkpoint(encode_checkpoint(s, id)) == (s, id)` and `replay(c[N+1:], base=decoded) == replay(c)`. Covers `cursor` None vs `""`, `stats` None, nested ids, empty `files`, unicode names. Encoding twice gives equal bytes. **Arrow safety:** strings drawn with `st.characters(categories=["Cs"])` mixed in and ints up to 2**64: each either fails at the constructor or checkpoints fine; explicit cases `Txn("ingest", 1, os.fsdecode(b"\xff"))` and `Add(p, 2**63)` raise `ValueError` | `make check` |
| Bit-flip property | A small checkpoint (~50 adds, 4 txns, 3 tombstones, ~6 KB): for every byte i, flip bit `i % 8`; the result raises `CorruptTable` or decodes equal (~6k decodes, a few s). The builder runs the full 8-bit sweep once and files its output in `docs/evidence/m3/` | `make check` |
| End to end, `tests/test_checkpoint_equivalence.py`, marker `equivalence` | LocalStore table, about 250 versions: 200 appends (8 with `Txn(ingest, n, cursor)`), 20 `delete_where` (removes, rewrites, tombstones, a re-added path), one additive `Metadata` change via `commit()` at ~v150, one hand-written commit with an unknown field inside an `add` (ignored by decode), and an explicit `Table.checkpoint()` at a non-multiple (v137). Assert invariant 5 for **every** N plus a cold latest load. `Table.scan(N)` from a cold `Table` equals the scan of the replayed snapshot **as tables** (`pa.Table.equals`) at a checkpointed N, at N-1 and at latest. Then append a `Protocol(2, 2)` commit: latest raises `UnsupportedProtocol` on both paths, N below it stays equal. A second table with an unknown tag under v1 raises `CorruptTable` on both paths | `make check` and the CI job |
| Checker self-test (doctored data) | Put a **doctored** checkpoint at 100: valid Parquet with the correct header, counts and `commit_id`, but one `Add` swapped for another path. The checker must report exactly versions 100..109. Same for a tombstone `removed_ms` + 1 and a stale `Txn` cursor | same |
| Code mutations (L-004), each must turn `make equivalence` or `make check` red, output saved to `docs/evidence/m3/mutation.txt` | (1) encode skips tombstones; (2) decode drops `cursor`; (3) the tail starts at c+2; (4) the identity check always passes; (5) decode skips the header count check (bit-flip property red); (6) a reader-2 checkpoint raises instead of falling back (case 4); (7) latest returns at the first cut (case 10); (8) `scan` iterates unsorted (scan-as-tables red); (9) the fallback ignores listed checkpoints (case 9 GET count); (10) `version_at` uses `<` (case 1) | once, by the builder |

**Makefile:** `equivalence:` -> `uv run pytest -m equivalence` (added to `.PHONY`); pyproject marker
`"equivalence: checkpoint N equals replay 0..N (invariant 5)"`. The marker is not excluded by `addopts`, so `make check` runs it
too. **ci.yml:** a job `checkpoint-equivalence` with `needs: check` and the same pinned checkout and setup-uv steps,
`timeout-minutes: 10`, `permissions: contents: read`, and `run: make equivalence`. The named job is PLAN section 4's CI row: a red
check named after the invariant. ~10 s *estimate*.

**Hand-derived cases for T30/T31** (K = 10, `STALE` = 100; GET counts read from a counting store; static, quiescent):

| # | Setup | Expected |
|---|---|---|
| 1 | create at clock 1000; appends at clock 5000, 3000, 4000, 6000 | stamps 1000, 5000, 5001, 5002, 6000. `as_of`: 999 `NotFound`; 1000 -> 0; 4999 -> 0; 5000 -> 1; 5001 -> 2; 5500 -> 3; 6000 -> 4; 6001 `NotFound` (D-009 amended). `snapshot(1, as_of=1)` `ValueError` |
| 2 | 25 appends | checkpoints at 10 and 20 only; pointer `{"version":20}`. A cold latest load does 9 GETs (pointer, ckpt 20, commit 20, 21..25, 404 at 26), 0 LIST |
| 3 | same, pinned 17 / 5 | 17: ckpt 10, commit 10, 11..17 = 9 GETs, 0 LIST. 5: GET 0..5 = 6 GETs, 0 LIST |
| 4 | ckpt 20 truncated to half / a footer row count flipped / extra column / foreign `commit_id` / `Protocol(2, 2)` in a correctly-identified ckpt 20 / pointer `b"{"` / pointer `{"version": true}` / pointer -> 30 | every load == full replay, none raises; one WARNING each |
| 5 | store raising on `.checkpoint.parquet` puts / on the pointer put | `append` returns 10, log has v10, WARNING `failed` / ckpt 10 exists, no pointer, pinned 12 uses it |
| 6 | pointer reset to 10 after ckpt 20 | equal result; GETs = 3 + 15 + 1, 0 LIST |
| 7 | `Firehose` store with a checkpoint | returns with log GETs <= 100 + 1000 + the tail to m + 3, 1 LIST; WARNING `pointer_stale` then `tail_cut` (L-009) |
| 8 | explicit `checkpoint()` at 25 | pointer 25; cold load = 4 GETs |
| 9 | 35 appends; ckpt 20 deleted; pointer 30; pinned 25 | GET ckpt 20 (404), 1 LIST, ckpt 10 + commit 10 + 11..25 = **18 GETs**; == replay(0..25) |
| 10 | frozen pointer: ckpt and pointer at 10, then 1,200 commits written by the builder with no checkpoint | cold latest == replay(0..1210); pointer + ckpt 10 + commit 10 + 100 (11..110, cut) + 1 LIST + 1,100 (111..1210) + 404 = **1,204 GETs**, 1 LIST; WARNING `pointer_stale`. `as_of=ts(1210)` -> 1210 |
| 11 | regressed pointer on a quiet table: 130 commits, checkpoints at every multiple, pointer reset to 20 | cold latest == replay(0..130), version 130: 3 + 100 (21..120, cut) + 1 LIST + ckpt 130 + commit 130 + 404 = **106 GETs**, 1 LIST |
| 12 | committer whose `read` is at 5 commits at 30 after rebases (25 winners > K) | the hook loads pinned 29 (ckpt 20, commit 20, 21..29), then GETs 30: **12 GETs**, 0 LIST; ckpt 30 == replay(0..30) |

## 9. Module changes

| Module | Change | Lines *estimate* |
|---|---|---|
| `checkpoint.py` (new, pure) | `INTERVAL = 10`, `SCHEMA`, `encode_checkpoint`, `decode_checkpoint` (gate order in section 3) | ~80 |
| `actions.py` | `metadata_json(m) -> str`, `metadata_from_json(s) -> Metadata`; Arrow-safe checks in `Add`, `Remove`, `Txn`, `CommitInfo` | ~14 |
| `log.py` | `checkpoint_key`, `POINTER`, `STALE`, `write_checkpoint`, `read_checkpoint(store, root, v) -> Snapshot \| None` (validate + WARNING), `_anchor`, `load_snapshot` (section 5), `version_at` (section 2) | ~70 |
| `table.py` | `snapshot`/`scan(as_of=)`, `scan` sorted, `checkpoint()`, the best-effort hook in `_commit`, warm-cut fallback, `open` by GET v0 | ~35 |
| `store.py`, `replay.py`, `commit.py`, `conflict.py` | None (`start_after` not needed: no M3 path LISTs the tail) | 0 |
| `Makefile`, `pyproject.toml`, `ci.yml` | `equivalence` target and marker; `checkpoint-equivalence` job | ~15 |

Arrows (no cycles): `checkpoint -> actions, replay, errors`; `log -> store, actions, replay, checkpoint, errors`;
`table -> commit, conflict, log, checkpoint (INTERVAL), store, actions, replay, errors`. **Deviation from PLAN's module row:**
PLAN puts `write_checkpoint`/`load_latest` in `checkpoint.py`. Here the format is in `checkpoint.py` and the I/O in `log.py`,
because `log.load_snapshot` must call the checkpoint reader. Putting the I/O in `checkpoint.py` would need `log -> checkpoint
-> log` (a cycle) or a rename of `load_snapshot` across 19 test sites. Logging: logger `lakelog.checkpoint`,
`extra={"lakelog": {table, version, outcome: written|failed|invalid|pointer_stale|tail_cut, reason, bytes, files, elapsed_ms}}`.

## 10. ADR-003: the committer checkpoints every K=10, best effort

**Context.** Without checkpoints a cold load is O(versions): 10k GETs, ~65 s on MinIO *estimate*. PLAN fixes K = 10 and a
2 s load at 10k. Writers: one ingest job, one maintenance job, occasional deletes, so the commit rate is about 0.2-30 per
second (02 section 6). Costs at 1x = 10k commits / 10k live files and 10x = 100k / 100k, worst case before compaction,
with ADR-001's M4 adds (~800 B stats measured, ~1.6 MB checkpoint).

| | A: committer of v (v % 10 == 0), synchronous, best effort (pick) | B: maintenance job (`maintain.py`) checkpoints every T = 60 s | C: no checkpoints; LIST to find versions, replay all |
|---|---|---|---|
| Cold load, 1x | <=14 requests, ~0.16 s MinIO *est*, 33 ms Local *measured* | tail = rate x T: 12 GETs at 0.2/s; at 15/s the tail passes `STALE` and re-anchors on the same checkpoint: **~900 GETs (~6 s)** | 10 LIST pages + 10k GETs: 825 ms Local *measured*, ~65 s MinIO *est* |
| Cold load, 10x | <=14 requests + 0.52 s decode + 16 MB: ~0.8 s *est* | same tail problem, plus ~0.7 s | ~11 min MinIO *est* |
| Write cost, 1x | ~65-90 ms per 10 commits: **32-45%** of commit latency (M3 without stats: ~25%), paid on every 10th commit | ~65-90 ms per minute, off the commit path | 0 |
| Write cost, 10x | ~1.1 s per 10 commits, ~110 ms per commit amortized | ~1.1 s per minute | 0 |
| Load bound holds when | any writer runs and checkpoints succeed. If they stop, reads stay **exact** and pay a re-anchor (section 5) | the job is alive. A dead job degrades to exact-but-slow reads (a C-like tail from the last checkpoint), with WARNING `pointer_stale` | never at scale |
| New moving parts | none (a hook in `Table._commit`) | schedule, liveness alert | none |

**Pick: A.** It is the only option whose tail is bounded by **versions** (<= K-1, quiescent) rather than by time or by job
liveness, and it needs no new component. B keeps a role anyway: `maintain.py` calls `Table.checkpoint()` after compaction
(T51), so the pointer also moves when the committers are quiet. **What A gives up:** every 10th write carries ~65-90 ms more
latency at 10k files with M4 stats (a p90 bump, not p50), and the cost grows with live files (ADR-001's known cost). **A is at
the reverse trigger at 10k live files now and over it once M4 stats land**; T62 is expected to trip it before compaction.
**Reverse trigger:** T62 measures the amortized checkpoint write above 25% of uncontended commit latency at the production file
count (after compaction), or the p99 commit latency over 2 s. Then committers stop checkpointing and B takes over, with K kept
as the job's trigger in versions. B is the pre-agreed fallback, not a new decision. **Reversible:** yes. Checkpoints are a cache:
readers validate them and fall back to the log, so who writes them, K, and even the file format can change without migration
(an old reader treats a new schema as invalid and replays). **Status:** accepted with this design.

**Measured (M3, verify round 3, [perf.txt](../evidence/m3/perf.txt)).** On MinIO, the production-shaped store, the hook costs
~19-25% once the round-3 identity GET (~6.5 ms per checkpoint) is counted (mean append +17.7% -> ~+18.9%; per checkpoint
+72.6 ms -> ~79 ms p50 at 9,999 live files = ~25% amortized): **at the edge** of the 25% reverse trigger, not under it. LocalStore is over it (+34.5% mean) because fsync dominates there, and it is the dev store. T62 re-measures on a
quiet machine (load average was 8-24).

## 11. Review log

| Finding (reviewer, severity) | Resolution |
|---|---|
| Footer bit flip decodes a truncated table or a garbled protocol (Fable, blocking) | Header counts, shape checks before the protocol check, every decode failure is `CorruptTable` (section 3); bit-flip property replaces "one byte flipped" (section 8, case 4) |
| Frozen or regressed pointer gives stale latest reads indefinitely (Fable and Opus, blocking) | Re-anchor from one LIST when the tail passes `STALE`; `tail_cut` only on a second cut (section 5); warm-cut fallback; ADR-003 rows; cases 10, 11. **Addition:** the first tail is capped at `STALE = 100`, not 1000, so a frozen pointer costs ~100 wasted GETs per cold read instead of 1000 (6.5 s on MinIO). Under 16 writers a tail over 100 only costs a LIST |
| Lone surrogates and ints >= 2**63 pass `write_commit` but fail the checkpoint (Fable blocking part, Opus should-fix) | Option (a): constructors reject them (section 3), so `write_commit` refuses before the claim; surrogate and big-int property cases (section 8). Not (b) JSON-escaped columns: that changes the format for a value no real writer needs. Side effect: a hand-written log holding such a value now decodes as `CorruptTable`; no table exists yet that could hold one |
| Fallback cliff to O(n) when c1 is missing (Fable, should-fix) | `_anchor` from the same LIST (section 5); case 9 |
| Scan order depends on the load path (Fable, should-fix) | `scan` iterates `sorted(snap.files)`; scan-as-tables check (sections 3, 8) |
| 21% write-cost margin is noise; 100 B stats understate (Fable and Opus, should-fix) | Section 7 and ADR-003 restated at ~100 B and ~800 B stats with p50 and max; A stated at/over the trigger with B pre-agreed; the round trip is skipped because the reader validates (section 4). **Filing:** this commit was scoped by the orchestrator to the doc and the two reviews, so `ckpt_spike.py`, `m3-fold-bench.py` and their output are filed under `docs/evidence/m3/` in T31's first commit, before any M3 code |
| O8 does 800 full replays (Fable, should-fix) | One incremental fold compared with 800 pinned loads (section 6) |
| Checkpoint hook re-reads every winner, uncapped (Fable, should-fix) | Pinned loader when `v - read.version > K`; key from `snap.version` (section 4, case 12) |
| D-009 reversed silently (Opus, should-fix) | "D-009 amended" paragraph (section 2); case 1 follows it |
| Protocol gate before identity fails a readable table (Opus, should-fix) | Same fix as the footer finding |
| Nits: invariant-5 precondition; `as_of` limitation, probe `NotFound` -> `CorruptTable`, `ts +- 1` asserts; `start_after` and tail-LIST deviation; quiescent bounds; pointer `type(v) is int`; pinned v < K GETs 0..v; c2 pointer candidate dropped; cold `as_of` ~40 requests | All applied (header, sections 2, 5, 7, 8, 9). Kept the `timestamp_ms` identity comparison (Fable, optional): one comparison that also catches a doctored header |
