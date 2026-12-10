# M3 design review: Opus data-reviewer

Saved verbatim as received at the design gate (docs/design/03-checkpoints.md at 7fb2560). Scratch paths named inside are the reviewer's own run directory.

```json
{
  "reviewer": "Opus data-reviewer (M3 design gate, docs/design/03-checkpoints.md, branch m3-checkpoints; no files in the repo were edited)",
  "findings": [
    {
      "severity": "blocking",
      "where": "docs/design/03-checkpoints.md:113 (tail_cut row), :101 (Latest), :88-89 (pointer race / best effort), :226 (ADR-003 col B)",
      "scenario": "If checkpoints stop being written for any lasting reason, the pointer stays at c. Causes include a persistent encode error (see the next finding), a pointer PUT denied by IAM, the maintenance job dead after the ADR-003 reverse trigger moves checkpointing to B, or a hung or paused pointer PUT that lands >1000 versions late. Every writer swallows the error at WARNING. Once the table passes c+1000, every cold `Table.open().snapshot()` returns version c+1000 as 'latest', and it keeps doing so with no time limit. The claim 'lasts at most K commits' only holds if a later checkpoint succeeds. Proven with the real `catch_up` on MemoryStore (scratchpad m3-design-opus/frozen_pointer.py): latest committed 1100, cold latest through a pointer at 10 = 1010, so 90 acked commits are missing from 'latest'. `version_at` then takes that stale L, so `scan(as_of=t)` for t in (ts(1010), ts(1100)] raises NotFound('after the latest commit') even though those versions exist. M2's LIST-based load could not do this. A missing pointer gives a slow but correct answer; a frozen pointer gives a fast but wrong one. ADR-003 says 'a dead job degrades to C'; under this read protocol it degrades to stale reads.",
      "fix": "When the latest-read tail reaches `limit`, do not return the cut snapshot. Make one LIST to get m = listed max, do the pinned load of m (c1(m), otherwise the M2 path), then one more bounded catch_up to the 404. Return the cut only if that second catch_up is also cut; that result is at or above m, so it still includes every commit acked before the call, and L-009 still holds. That is about 3 lines plus a hand-derived test: pointer frozen 1,200 versions behind -> cold latest == replay(0..latest), with 1 LIST. Do the same for the warm `Table.snapshot()` cut, which already exists in M2 (one line: pre-existing). Change the tail_cut row and ADR-003 column B to match."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/03-checkpoints.md:71 (no Unknown / writer cannot meet failures), :90 (no runtime round trip), :172 (Hypothesis 'unicode names')",
      "scenario": "The commit codec takes strings the checkpoint codec rejects. A `Txn` cursor such as `os.fsdecode(b'file-\\xff.json')`, which holds a lone surrogate, round-trips through `encode_commit`/`decode_commit` (True), but Arrow encoding of the checkpoint raises `UnicodeEncodeError: surrogates not allowed`. Both results were measured in codec_spike.py. The same applies to app_id and to Add paths written with bare `commit()`. The Txn stays in every later snapshot (latest per app), so every later checkpoint also fails and is swallowed, which feeds the blocking finding above. Hypothesis `st.text()` leaves out surrogates by default, so the planned property test will not catch this. This is L-008 applied to the checkpoint: the writer can produce state that its own checkpoint writer refuses.",
      "fix": "Choose one: (a) reject lone surrogates in the `Txn`/`Add` constructors, so `write_commit` refuses them before the claim; or (b) store app_id/cursor/path in the checkpoint as JSON-escaped strings. Add `st.characters(categories=['Cs'])` or an explicit surrogate case to the codec property test."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/03-checkpoints.md:28, :187 (case 1, 6001 -> NotFound); ledger D-009; 01-log.md:217",
      "scenario": "01-log's M3 row binds `scan(as_of=)` under D-009. D-009 says 'A t after the latest commit resolves to the latest.' The design raises NotFound instead. A job that runs `scan(as_of=wall_ms())` gets NotFound unless some commit lands after its t. The repeatability argument is sound and matches Delta's actual behaviour, but the doc reverses a recorded decision without naming it as a reversal.",
      "fix": "Make the reversal explicit: either a 'D-009 amended' line in the doc for the orchestrator to file, with the reason, or follow D-009 and state that an answer for t > ts(L) is not repeatable. Hand-derived case 1 must match whichever rule is chosen."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/03-checkpoints.md:74, :145-149, :222-225 (ADR-003 cost rows)",
      "scenario": "The cost arithmetic uses 100 B stats (198 KB checkpoint). ADR-001's binding cost table uses ~600 B M4 adds and a ~1.5 MB checkpoint. Measured here (codec_spike.py, the design's own SCHEMA, zstd, page checksums, random stats): 9,900 files at ~150 B stats gives 521 KB, encode 38 ms, decode 42 ms. At ~570 B stats: 1.79 MB, encode 39 ms, decode 44 ms. At 99k files with ~570 B stats: 17.5 MB, encode 765 ms, decode 494 ms. On MinIO the write is ~39 ms + 1 GET + 2 PUTs, one of them 1.8 MB, so ~60-65 ms per 10 commits, ~6.3 ms per commit, ~32% of the 19.6 ms commit. That is over ADR-001's 25% trigger at 1x once M4 stats land, not '21%, under'. At 10x it is ~80 ms per commit amortized, not ~25 ms. The 2 s read still holds (~0.2 s at 1x). The 'measured' spike (ckpt_spike.py) is not in the repo, so the doc's numbers cannot be re-run.",
      "fix": "Restate the 1x and 10x write cost at ADR-001's 600 B adds. Say that pick A crosses the reverse trigger before compaction once M4 stats exist, and keep the trigger tied to the post-compaction file count. File ckpt_spike.py and its output under docs/evidence/m3/ before approval."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/03-checkpoints.md:72 (gate step 3), :114",
      "scenario": "`decode_checkpoint` raises UnsupportedProtocol in step 3, before `read_checkpoint` runs the identity GET. Example: an old table at path P was written by a newer engine with Protocol(2,2), its JSON commits were deleted and lakelog recreated the table. Pinned v=15 probes c1=10, the leftover foreign checkpoint, and the read raises UnsupportedProtocol even though the log at 10 has reader 1. That breaks the doc's own rule 'Never fail a read that the log can answer' and invariant 5 (load raises an exception class that replay does not).",
      "fix": "Treat every decode failure, protocol included, as an invalid checkpoint (WARNING, next candidate, M2 path). The log replay raises UnsupportedProtocol whenever it is genuine. This removes a branch."
    },
    {
      "severity": "nit",
      "where": "docs/design/03-checkpoints.md:85 (Snapshot at v)",
      "scenario": "`catch_up(txn.read, limit=v - read.version)` returns early, without an error, if a GET returns NotFound below v. Code that then writes the key `checkpoint_key(v)` from commit()'s v would store a v-1 snapshot under name v. The reader would reject it on identity, but the window would be wasted.",
      "fix": "Take the key from `snap.version` and assert it equals v; otherwise skip and log a WARNING."
    },
    {
      "severity": "nit",
      "where": "docs/design/03-checkpoints.md:102, :189 (case 3 'pinned 5: M2 path')",
      "scenario": "A pinned v < K, an as_of that resolves below 10, or a pinned v whose c1 is corrupt while the pointer is above v, takes the M2 path. That path LISTs the whole log (428 ms at 10k on LocalStore, 10 S3 pages) to read at most v+1 commits.",
      "fix": "GET 0..v directly and LIST only when a GET returns NotFound (the same rule as the pinned tail). Fold the c2 pointer candidate into this, or drop it: c1 covers every v >= K that the committer checkpointed."
    },
    {
      "severity": "nit",
      "where": "docs/design/03-checkpoints.md:108 (pointer parse)",
      "scenario": "`{\"version\": true}` passes an 'int version >= 0' check written with isinstance and is read as version 1.",
      "fix": "Use `type(v) is int`, as `actions._typed` already does."
    },
    {
      "severity": "nit",
      "where": "docs/design/03-checkpoints.md:5-6, :204 (store.py: none)",
      "scenario": "01-log's binding M3 row lists `list(prefix, start_after=\"\")`, and this design drops it without saying so. The drop is correct, since no M3 path lists the tail, but a reader of the doc cannot tell whether it was missed or rejected. Separately, the as_of cost of '~26 requests' leaves out the cold latest load that supplies L (<=14), so a cold `scan(as_of=)` costs ~40 requests.",
      "fix": "Add one line: 'start_after not needed: no M3 path LISTs the tail.' Restate the cold as_of cost as ~40 requests."
    }
  ],
  "mutations": [
    "Latest read returns the cut snapshot on tail_cut (current design) -> test: pointer frozen 1,200 behind; cold latest must equal replay(0..latest)",
    "encode_checkpoint skips tombstones -> make equivalence red",
    "decode_checkpoint drops Txn.cursor (None vs '') -> codec property red",
    "Tail starts at c+2 -> in_order CorruptTable on both paths, invariant-5 test red",
    "Identity check always passes -> doctored/foreign commit_id case returns wrong snapshot",
    "Protocol gate before identity: foreign reader-2 checkpoint at c1 must still load from the log",
    "version_at uses < instead of <= -> hand case 1 (as_of=5000 -> 1, 6000 -> 4) red",
    "Pinned candidate uses pointer when pointer > v -> pinned 17 with pointer 20 must use ckpt 10",
    "Checkpoint hook re-raises -> case 5: append must still return 10",
    "Codec accepts only non-surrogate strings -> Txn cursor os.fsdecode(b'\\xff') must either be refused at commit or checkpoint fine"
  ],
  "verdict": "APPROVE WITH CHANGES"
}
```
