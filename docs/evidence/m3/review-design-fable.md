# M3 design review: Fable 5.2

Saved verbatim as received at the design gate (docs/design/03-checkpoints.md at 7fb2560). Scratch paths named inside are the reviewer's own run directory.

```json
{
  "reviewer": "Fable 5.2 storage-correctness reviewer (M3 design gate, docs/design/03-checkpoints.md)",
  "verdict": "APPROVE WITH CHANGES",
  "findings": [
    {
      "severity": "blocking",
      "where": "Section 3 'Reader gate', section 4 'Pointer last' (\"the checkpoint validates itself\"), section 6 'Torn or bit-rotted parquet', hand case 4",
      "scenario": "A single bit flip in the Parquet footer makes a reader return a wrong snapshot, because page CRCs do not cover the footer. Prototype: the doc's SCHEMA, zstd, write_page_checksum=True, read with page_checksum_verification=True, 50 adds + 4 txns + 3 tombstones (6,421 B, footer from byte 2,883), every single-bit flip tried. Of 51,368 flips, 35,568 raised, 15,795 were harmless and 5 decoded to a different table. Four of those (bits 1, 4, 5, 6 of byte 4,871, a row-count field) return 56, 49, 41 or 25 rows instead of 60, with every surviving row well-formed and exactly one non-null column. Rows are sorted adds-then-tombstones, so the loss is tombstones and tail adds: scan() silently misses live files. The fifth flip (byte 3,622, mask 0x80) decodes protocol as {min_reader_version: 9990, min_writer_version: None}. Gate (3) runs before gate (4) and raises UnsupportedProtocol 'as is, no fallback', so a healthy table becomes unreadable, against 'never fail a read that the log can answer'. It also propagates: the committer folds forward from its cached snapshot, so a writer that loaded the truncated checkpoint writes every later checkpoint from the wrong state. Hand case 4 ('one byte flipped') passes or fails depending on which byte the test picks.",
      "fix": "(1) Add adds, txns and tombstones counts to the header row (the header sits in a CRC-covered page); the reader rejects on any mismatch, and on any row that does not have exactly one non-null column. (2) Run all shape and count checks before the protocol gate, and treat UnsupportedProtocol from a checkpoint as invalid, falling back to the log (the log raises the same error if it is real). (3) Replace 'one byte flipped' in case 4 with a property: for every byte of a small checkpoint, the flipped file either raises CorruptTable or decodes equal (about 6k decodes, a few seconds; or footer bytes only). A sha256 of the file bytes costs 0.14 ms at 10k files if a stronger check is wanted, but the counts are the smallest fix that closes the measured cases."
    },
    {
      "severity": "blocking",
      "where": "Section 5 'Tail reaches limit' row, section 4 'Best effort' and 'Pointer race', section 3 'No Unknown...' row (\"the writer cannot meet either\")",
      "scenario": "A cold latest read returns a stale snapshot indefinitely. The doc says the cut 'lasts at most K commits'; two paths break that. (a) Un-checkpointable snapshot: a commit containing a lone-surrogate string (path, stats, app_id or cursor) or an int above 2^63 (size, Txn.version) passes write_commit's L-008 round trip, because JSON escapes it (prototype: decode_commit(encode_commit(c)) == c). pyarrow then raises UnicodeEncodeError or OverflowError building the checkpoint columns (prototype confirmed). The best-effort hook swallows it at WARNING on every multiple of K while that row is live or tombstoned (tombstones are never expired in M3), so the pointer freezes at c. Once the table passes c+1000, every Table.open().snapshot() and scan() returns version c+1000 with only a tail_cut WARNING. Process A's append returns v=c+5000, process B then opens and scans and does not see it. as_of between ts(c+1000) and the true latest raises NotFound 'after the latest commit'. (b) Regressed pointer on a quiet table: a checkpointer paused after its parquet PUT at v20 lands its pointer PUT when the table is at v5000, then writes stop (nightly batch done). Cold readers get v1020 until someone commits a multiple of K. M2's cold path (LIST + replay) did not have this; M3 introduces it.",
      "fix": "A cold latest load must not return at the cut. When the tail hits limit: LIST once, take the newest listed checkpoint at or below the listed max (the LIST already returns the *.checkpoint.parquet names), load it, then GET-until-404 again; emit tail_cut only if that second tail is also cut (a true firehose, which keeps the L-009 bound). Separately, close the L-008 gap for checkpoints: either validate at commit encode what Arrow needs (strings UTF-8 encodable, ints within int64), or state the gap and add a test that an un-checkpointable snapshot still gives exact cold reads. Add hand cases for both (a) and (b)."
    },
    {
      "severity": "should-fix",
      "where": "Section 5 'Pointer missing / corrupt' rows and 'Pinned v' candidates; section 2 as_of cost (\"at most 11 GETs\")",
      "scenario": "The fallback is a cliff from about 13 requests to O(n). Pinned read at v=9,995 where checkpoint 9,990 is missing (committer crashed, best-effort failure, or v9,990 was written by a bare commit() such as the harness or M5 compaction) and the pointer is at 10,000 (> v, so excluded): the M2 path does a LIST plus 9,996 GETs, about 65 s on MinIO. The same holds for a latest read with a missing or unparsable pointer on a 10k table, and for every as_of that resolves into such a decade. The fallback already pays for a LIST that returns every checkpoint name and then ignores them.",
      "fix": "In the fallback, pick the highest listed checkpoint <= target from the same LIST result, validate it, and replay only the tail; full replay only when none validates. This is the same step as the tail-cut fix above, so one code path covers both. Add a hand case: 'ckpt 20 missing, pointer 30, pinned 25 -> uses ckpt 10, GET count bounded'."
    },
    {
      "severity": "should-fix",
      "where": "Section 3 'Determinism' (adds sorted by path) vs src/lakelog/table.py scan() (iterates snap.files in insertion order)",
      "scenario": "A checkpoint-loaded snapshot has files in path order; a replayed or warm-cache snapshot has them in commit order. Snapshot equality (dict ==) ignores order, so invariant 5 and the equivalence job pass, but Table.scan(v) returns rows in a different order from a cold Table than from a warm Table at the same version, and at v=19 (replay) vs v=20 (checkpoint). Paths are uuid4, so path order is effectively random relative to append order. Any consumer or test comparing scan() tables, or taking head(n), sees a behaviour change that depends on whether a checkpoint exists.",
      "fix": "Make scan order independent of the load path: iterate sorted(snap.files) in scan() (delete_where already does), and state that row order is by path, not commit order. Add to the equivalence test: scan(N) from a cold load equals scan(N) from full replay as tables, not only Snapshot ==."
    },
    {
      "severity": "should-fix",
      "where": "Section 7 MinIO write row (\"22 ms ... 21%, under the 25% trigger\"), section 4 'No runtime round trip' (rejected because +34 ms goes over the trigger)",
      "scenario": "The margin that justifies dropping the L-008 round trip is inside measurement noise. My spike of the same schema and options (Table.from_pylist + write_table, same laptop class) measured encode at 27-39 ms for 10k files (230 KB) and 250-290 ms at 100k, versus 22 ms and 0.22 s in the doc. At 30 ms the amortized cost is (30 + 19.5) / 10 = 4.95 ms = 25.3% of 19.6 ms, already at the trigger at exactly 10k files and over it for any larger table, before the 198 KB PUT is assumed to cost more than a 300 B one. Decode was 9-21 ms warm and 55-68 ms on first call in a cold process. The 2 s read bound is met with wide margin either way.",
      "fix": "State plainly that K=10 synchronous checkpointing sits at the ADR-001 trigger at 10k live files and that T62 is expected to trip it before compaction, with option B as the pre-agreed fallback. Do not use the 21% figure as the reason to skip the round trip; the reason that stands is 'the reader validates and falls back', which only holds once the footer finding above is fixed. Record encode p50 and max over several runs in docs/evidence/m3/, not a single number."
    },
    {
      "severity": "should-fix",
      "where": "Section 6 'Chaos addition' (O8: a pinned load at every multiple of K must equal full replay)",
      "scenario": "Read literally, the 16 x 500 MinIO run does 800 full replays averaging about 4,000 GETs each: 3.2M GETs, about 5.8 hours at 6.5 ms. That repeats the L-007 failure (verification that does not fit the run budget).",
      "fix": "Specify one incremental fold over 0..8000 that yields the reference snapshot at each multiple of K (8k GETs total), compared against the 800 pinned loads (about 11 requests each)."
    },
    {
      "severity": "should-fix",
      "where": "Section 4 'Snapshot at v' (catch_up(store, root, txn.read, limit=v - txn.read.version))",
      "scenario": "The hook re-reads every winner the commit loop already fetched, on the committer's own latency and with no 1000 cap. A writer whose Table cache is far behind (read at v1010, commit lands at v5000 after rebases) does about 4,000 more GETs, roughly 26 s on MinIO, inside append() before returning a commit that was already durable. Under the 16-writer run it doubles winner GETs on every 10th commit.",
      "fix": "Bound it: when v - txn.read.version > K, build the snapshot with the pinned loader (previous checkpoint + at most K GETs) instead of folding from txn.read. Alternatively let commit() hand back the rebased snapshot, but the doc rules out changing commit(), so the pinned loader is the smaller change."
    },
    {
      "severity": "nit",
      "where": "Section 8 'Invariant 5' wording",
      "scenario": "'Equals replay or raises the same exception class' is false when the log below a checkpoint has a hole or a corrupt commit: replay(0..N) raises CorruptTable while the checkpoint path returns a snapshot. This is the desired behaviour and what M6 log cleanup will depend on, but the invariant as written forbids it.",
      "fix": "Add the precondition 'for an intact log 0..N', and say that a checkpoint read is allowed to succeed where the log below c is gone."
    },
    {
      "severity": "nit",
      "where": "Section 2 lookup and case table; section 7 as_of test",
      "scenario": "(a) as_of needs the latest snapshot, so on a table whose protocol was later raised to reader version 2, snapshot(version=100) works but snapshot(as_of=ts(100)) raises UnsupportedProtocol. (b) A binary-search probe that hits a missing commit surfaces NotFound rather than CorruptTable. (c) The 10k test resolves only the exact stamp of v7,777, which a search off by one in the strict direction can still pass. The binary-search arithmetic itself is right: 14 probes + v0 = 15 GETs at 10k.",
      "fix": "Document (a) as a limitation, map NotFound inside the search to CorruptTable, and assert ts(7777)-1 -> 7776 and ts(7777)+1 -> 7777 in the 10k test (stamps are at least 1 ms apart, so +1 is only valid when ts(7778) > ts(7777)+1; pick the fixture clock accordingly)."
    },
    {
      "severity": "nit",
      "where": "Header paragraph and section 4 'Store needs: None' vs 01-log section 6 M3 row and ADR-001 cost table",
      "scenario": "The binding M3 row lists list(prefix, start_after=\"\") and ADR-001 costs a load as 'GET pointer, GET checkpoint, LIST tail, GET at most 9 commits'. The design drops start_after and replaces the tail LIST with GET-until-404. That is the better choice (L-006), but only the module-layout deviation is declared.",
      "fix": "Add one line declaring the deviation and why, so the 01-log row is not read as unmet."
    },
    {
      "severity": "nit",
      "where": "Section 5 request bound (\"<=9 tail\", \"<= 14 GETs\") and section 3 identity check",
      "scenario": "The tail bound of K-1 holds only when quiescent. Between commit c+K landing and its checkpoint and pointer landing, and under 16 writers, the tail is K plus whatever landed meanwhile. The static 10k fixture hides this. Separately, comparing timestamp_ms as well as a uuid4 commit_id adds nothing to identity.",
      "fix": "Word the bound as 'quiescent', and keep the GET-count assert on the static fixture only. Dropping the timestamp comparison is optional."
    }
  ],
  "mutations": [
    "RAN (prototype, /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m3-design-fable/fuzz2.py): every single-bit flip of a 6,421 B checkpoint in the doc's schema with page checksums on. 5 of 51,368 flips decode to a wrong table without raising; 4 of them (footer byte 4,871) pass an exactly-one-non-null-per-row check and silently drop or add rows.",
    "RAN (prototype, /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m3-design-fable/spike.py): encode 27-39 ms, decode 9-21 ms warm (55-68 ms first call), 230 KB at 10k files; encode 250-290 ms, decode 80-170 ms, 2.19 MB at 100k. Bytes equal across two encodes; truncation at three offsets raises ArrowInvalid; stats None vs \"\" and cursor None vs \"\" round-trip.",
    "RAN (against src/lakelog): Commit with Add path 'data/a\\ud800.parquet', size 2**70, Txn version 2**64 and cursor '\\ud800' round-trips through encode_commit/decode_commit, while pa.array of the same values raises UnicodeEncodeError and OverflowError. MappingProxyType equality ignores insertion order (so Snapshot == cannot see the scan-order change).",
    "NOT RUN: make check, and no code mutation of the repo. This is a design gate with no M3 code yet; nothing in the project tree was edited.",
    "PROPOSED for T31/T32 (each must turn the suite red): decode skips the header row-count check (truncated-footer checkpoint returns fewer adds)",
    "PROPOSED: the protocol gate runs before the shape checks, or UnsupportedProtocol from a checkpoint is raised without fallback (garbled-protocol checkpoint makes a healthy table unreadable)",
    "PROPOSED: the cold latest load returns at tail_cut instead of re-anchoring (pointer frozen 1,500 versions behind returns a stale version)",
    "PROPOSED: the pinned loader accepts a pointer checkpoint with c2 > v (pinned read returns state newer than v)",
    "PROPOSED: scan() iterates snap.files unsorted (cold vs warm scan(N) differ as tables)",
    "PROPOSED: the fallback ignores listed checkpoints (GET-count assert on 'ckpt 20 missing, pointer 30, pinned 25' fails)",
    "PROPOSED: version_at uses < instead of <= (as_of == ts(v) resolves to v-1), plus the doc's four mutations in section 8, which are sound as written"
  ]
}
```
