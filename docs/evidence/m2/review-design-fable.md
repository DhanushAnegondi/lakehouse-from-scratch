# M2 design review: Fable 5.2

Saved verbatim as received at the design gate (docs/design/02-concurrency.md at ab88742). Scratch paths named inside are the reviewer's own run directory; the spike script and its outputs are re-filed in this folder.

```json
{
  "reviewer": "Fable 5.2 concurrency reviewer (M2 design gate, docs/design/02-concurrency.md at ab88742, branch m2-concurrency; doc not edited)",
  "verdict": "APPROVE WITH CHANGES",
  "findings": [
    {
      "severity": "blocking",
      "where": "Section 3 CatchUp row and bullet 'A gap in the listed versions: CorruptTable from replay'; section 8 store.py `list(prefix, start_after)` and log.py `catch_up`",
      "scenario": "A directory LIST taken while writers publish is not a point-in-time view on LocalStore: it can return version k+1 without k, although k was linked first. Prototype /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m2-design-fable/gap.py (one writer linking 5,000 commits in order into a 3,000-entry _log/, 3 readers): os.listdir (the spike's lister) showed a gap in 564 of 813 lists, and the real LocalStore.list via list_versions in 18 of 25 (e.g. 3034-3036 missing while 3037 was listed). Under the design, every such list makes a healthy writer raise CorruptTable, so the LocalStore threads test and the LocalStore 16x500 run fail. The spike did not notice because its loop is `for v in new` with no contiguity check: it jumps `version` over the unseen commits, so its file map silently drops their Adds. If T22 copies that loop, the cached snapshot loses adds and check() never sees the skipped winners, so a skipped winner that removed a file the loser rewrites lets a stale Remove through to re-validation only. On MinIO I saw 0 gaps in 1,306 lists with one sequential writer (gap_s3.py); that is a small sample, not a guarantee. M1 load_snapshot has the same exposure for a reader concurrent with a writer (base problem, one line).",
      "fix": "Do not derive the winner set from a LIST. Catch up by probing: GET read.version+1, +2, ... until NotFound, then claim. Request count is the same (one 404 GET replaces one LIST), every store already supports it, and it removes the `start_after` parameter from the ObjectStore protocol and three adapters (section 8, about 10 lines not written). If LIST is kept, use only the contiguous prefix after read.version and treat a later gap as 'not yet visible', never CorruptTable. Add a test with a store double that hides version k from one listing."
    },
    {
      "severity": "blocking",
      "where": "Section 1 `RetryPolicy(max_attempts=100, base_ms=10, cap_ms=1000)`; section 3 Bounds; section 6 spec done-when row and the unfinished 16x500 spike row",
      "scenario": "The 16x500 MinIO spike finished during this review (sibling run, /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m2-design-opus/s3_16x500.txt): 8,000 commits, 458.5 s, 17 commits/s, attempts mean 2.27, p99 41, max 308. With max_attempts=100 at least one writer raises VersionExists, so T22's done-when ('every version once, no lost add') fails on MinIO as designed. LocalStore 16x500 measured max 40 (local_16x500.txt), so only MinIO breaks. The cause is starvation, not load: a writer that just won is already current and claims again after one request, while a loser sleeps up to 1 s, then needs one GET per missed commit (about 6.5 ms each) and is stale again before its PUT. My event model of the section-3 loop (sim.py in the scratch dir) reproduces it: max attempts 197-211 in 20 of 20 runs at 16x500, while p99 stays low. Lowering cap_ms does not help in the model (cap 200: max about 870; cap 20: about 170). Raising max_attempts only hides it: 308 attempts at a mean 0.5 s sleep is about 150 s for one commit.",
      "fix": "Change the loop so a claim is always made right after a read that found nothing newer: catch up, then re-check (probe GET until NotFound, or re-LIST until empty) before the PUT. In the model (sim_probe.py) this brings the 16x500 max to 21-30 attempts with cap 1 s, at about 21 requests per commit; that is a model result, so re-run the real spike with the changed loop before fixing numbers. Then set max_attempts from the measured 16x500 max with stated headroom, replace the '16 x 500 not finished' row with the measured rows, and commit occ_spike.py and its outputs under docs/evidence/m2/ (the doc cites a script that is not in the repo)."
    },
    {
      "severity": "should-fix",
      "where": "Section 3 state table, Lost row ('create: re-raise'; 'attempt == max_attempts: re-raise VersionExists'); section 7 row 'Attempts exhausted: each attempt's 412 proved our bytes did not land'",
      "scenario": "The own-commit check (match commit_id at the lost version) lives only in CatchUp, which is reached after the create and max-attempts exits. (1) Table.create: the PUT of v0 lands, the response is lost, botocore retries and gets 412. M1 returns the version (01-log section 6 step 5, a binding row, applies to every commit); this design raises VersionExists for a table this call created. (2) Same fault on the final attempt of an append: VersionExists is raised although the commit is in the log. A plain append caller retries and the batch lands twice, and the crash table's claim that nothing committed is false for exactly the D-022 A case.",
      "fix": "On every VersionExists, first GET the lost version and compare commit_id; if ours, Landed. Only then apply the create and max-attempts exits. Correct the crash-table row. Add both cases to the T22 tests with a store double whose put_if_absent stores the bytes and then raises VersionExists."
    },
    {
      "severity": "should-fix",
      "where": "Section 5 (skip reported as `append` returns None) and section 4 `append(data, txn)`",
      "scenario": "The skip equates 'same or higher Txn.version' with 'same batch content'. Job j sends batch 4 (events 301-400, cursor c400); the PUT times out with the request still in flight; the job crashes and restarts, reads txns[j]=3, and cuts batch 4 differently (events 301-380, cursor c380, since batches are cut by N events or T seconds). The old PUT lands first; the new call loses, sees txns[j].version=4 and returns None. If the job then continues from its own in-memory cursor c380, events 381-400 are written twice. The design is correct only if the caller resumes from the committed cursor, and nothing in the doc or the return value says so.",
      "fix": "State the contract in section 5: after a None the job must resume from `snapshot().txns[app].cursor`, not its own cursor. Add it to the T23 done-when (replay with a differently cut batch 4, assert no duplicate ids after resuming from the committed cursor), or return the committed Txn instead of None so the caller cannot ignore it."
    },
    {
      "severity": "should-fix",
      "where": "Section 6 'Conflict mix: 4 appenders x 100 + 2 deleters x 25, WS and S' and section 7 row 'Conflict raised: caller re-runs the op'",
      "scenario": "Under Serializable a delete_where conflicts with any blind append that lands between its read and its claim. A delete reads every live file (up to 400 GETs, about 2.6 s on MinIO) while appends land at about 19 per second, so every delete loses its first claim and raises ConcurrentAppend for as long as appenders run. A harness that re-runs on Conflict until success spins until the appenders finish; one that asserts some deletes succeed fails. The doc gives neither the harness policy nor the expected outcome.",
      "fix": "State the harness rule (bounded re-runs, then record the Conflict in the ack journal as a failed op) and the expected S result (deletes may all fail while appends run; O1-O7 still hold). Say in section 2 that S starves long readers behind blind appends, as the accepted cost."
    },
    {
      "severity": "nit",
      "where": "Section 1 'Winner is a blind append is derived, not stored' and the R4 WS cell",
      "scenario": "The WS exemption is sound in M2 only because every Remove-free, Metadata-free commit came from `append`, and because delete_where's rewrite of a file is a subset of it (checked by hand: D read v1; v2 blind Add d; v3 a delete that removes d outright; D commits v4; the order D, v2, v3 gives the same table). A later add-only operation that reads the table (insert-from-select, insert-only merge) would be classified blind and a WS delete would rebase over it without a check.",
      "fix": "Add one sentence to section 2: any future operation that reads rows must carry a non-None read_predicate and must not be classified blind; store the flag in CommitInfo at that point."
    },
    {
      "severity": "nit",
      "where": "Section 4 'the Table caches its latest Snapshot'; section 3 Decide step 3",
      "scenario": "Two threads sharing one Table can store snapshots out of order (v10, then v8). That is harmless only if the cache is a plain reference swap that tolerates going backward, which the doc does not say. Separately, re-validation names the outcome for a non-live Remove but not for an Add whose path is now live (uuid paths make it near impossible, yet the loop needs a defined result).",
      "fix": "Say the cache is one attribute assignment and that a regression only costs extra GETs. Say that an Add whose path is already live at re-validation raises ValueError, as in Prepare."
    },
    {
      "severity": "nit",
      "where": "Whole design: checks that found nothing",
      "scenario": "Conflict matrix: I walked every cell and cases 1-12 by hand for a lost add, a resurrected file, a double delete and a serial order under WS and S, and found no unsound cell. Rebase checks only the new winners each round, which is correct because earlier winners were already cleared. Incremental replay equals full replay on 40,593 split points of 3,000 random logs (rebase_eq.py), provided the winner list is complete (see the first finding). Timestamps stay strictly increasing because a claim at v implies a read of v-1. Txn cases checked: a lost ack with a late-landing PUT, a twin ahead, a twin behind; each ends in exactly one commit or a raised ConcurrentTransaction. Arithmetic in section 6 reproduces: 170k requests, 64M GETs and about 7 hours without the cache, 7 min on MinIO (measured 458.5 s). `data_change`, `read_predicate` and `isolation` are bound by the 01-log M2 row, so I do not count them as over-engineering.",
      "fix": "None needed."
    }
  ],
  "mutations": [
    "catch_up accepts a non-contiguous winner list (skips a version one listing or probe did not show): a store double that hides version k once must make the test fail, not pass with a short file map",
    "own-commit_id check moved after the create and max_attempts exits: a store double whose put_if_absent stores the bytes then raises VersionExists must still return the version for create and for the final attempt",
    "new commit_id per attempt instead of per commit() call: the own-write test on attempt 2 or later must fail",
    "check() ignores winner Removes: case 12 (re-validation still raises ConcurrentDeleteDelete, log unchanged)",
    "re-validation removed while check() ignores Removes: oracle O4 (stale Remove) and O6 (duplicated rows) must fail",
    "WS cell drops 'winner is not a blind append': case 6 must fail; S cell gains it: case 7 must fail",
    "data_change=False Adds counted as new data: case 9 WS must fail",
    "Txn skip test changed from >= to >: case 11 first sub-case and the T23 replay-twice test must fail",
    "Txn skip test moved after check(): winners v2 Metadata then v3 Txn(j,5) against loser Txn(j,5) must still skip (add this case; no listed case pins the order)",
    "timestamp not recomputed after a rebase: O1 strict-timestamp replay must fail with a clock that stands still",
    "read_version written as the rebased version instead of the original: O6 must fail on a WS delete rebased over a blind append whose rows match the filter",
    "check() run against only the last winner: case 8 variant with the conflicting commit first and a blind append last must fail",
    "max_attempts exit removed: the test with a store that always raises VersionExists must not hang (injected sleep counts calls)"
  ]
}
```
