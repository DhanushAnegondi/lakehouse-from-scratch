# M2 design review: Opus data-reviewer

Saved verbatim as received at the design gate (docs/design/02-concurrency.md at ab88742). Scratch paths named inside are the reviewer's own run directory; the spike script and its outputs are re-filed in this folder.

```json
{
  "reviewer": "Opus data-reviewer (M2 concurrency design gate, docs/design/02-concurrency.md at ab88742, branch m2-concurrency). Evidence scripts and outputs are in /tmp/claude-1000/-home-user-Downloads-DE-Projects/56a18c81-e4f2-49db-bb42-5c557169c891/scratchpad/m2-design-opus/. Nothing in the repo or ledger was edited.",
  "findings": [
    {
      "severity": "blocking",
      "where": "docs/design/02-concurrency.md:116-117 (Bounds), :112-113 (sleep before catch-up), :190 (16x500 row left empty), :253 (ADR-002 'spike max 77')",
      "scenario": "I ran the design's own spike (occ_spike.py, full jitter, base 10 ms, cap 1 s) at the spec done-when size, 16 x 500 on MinIO. It took 458.5 s at 17 commits/s, with attempts mean 2.27, p99 41 and max 308. With max_attempts = 100, at least one writer in `make chaos` raises VersionExists, so the done-when run fails as designed. LocalStore 16 x 500 fits (249 s, max 40). The tail comes from a feedback loop, so raising the bound only hides it. The window between LIST and PUT includes a GET for every missed winner. A writer that slept longer misses more winners, so its window is longer and it loses again. An instrumented MinIO run at 16 x 200 measured the loss rate per attempt against the number of winners fetched before the claim: 0.47 for 0-4 winners, 0.97 for 5-9, 0.99 for 10-14 and 1.00 for 15-24 (max 117 attempts). The premise at :112 ('so the snapshot is as fresh as possible when we claim') does not hold on MinIO: freshness is lost during the catch-up GETs, not during the sleep.",
      "fix": "(a) After catch-up, LIST again and catch up again, with no sleep, until a LIST comes back empty; then claim. This keeps the window at one LIST plus one PUT. Measured (one run, MinIO 16 x 200): loss stays at 0.71-0.89 whatever the number of winners fetched, max 117 -> 45, p99 48 -> 21; the cost is mean 2.87 -> 4.15 and 13 -> 11 commits/s. T22 should treat this as a fork and record both arms. (b) Bound the retries by elapsed time (for example a 120 s deadline) or set max_attempts from the measured 16 x 500 MinIO maximum with headroom, not from the 16 x 50 numbers. (c) Fill in the :190 row with these numbers and correct ADR-002's 'what A gives up' (max 308, not 77). (d) State what the chaos harness does when a writer exhausts its retries: count the op as unacked and retry it, so each writer still makes 500 commits."
    },
    {
      "severity": "blocking",
      "where": "docs/design/02-concurrency.md:102 (Lost state), :87 (Lost -> Failed edge), :209 (crash table 'Attempts exhausted: nothing committed')",
      "scenario": "Lost re-raises VersionExists for `create`, and on the final attempt, before CatchUp gets to compare the commit_id. Case: on S3, the final attempt's PUT lands, the response is lost, botocore retries and gets 412. commit() raises VersionExists while our commit is in the log. The caller retries a plain append and the batch lands twice. The same happens with `create`: it raises VersionExists although it created v0. M1's commit() (src/lakelog/commit.py:40-42) checks the commit_id for every version, create included, so this is a regression, and the crash-table claim that a 412 proves our bytes did not land is false. A literal transcription of the state table (loop_lastattempt.py) printed: 'create, lost ack: design raises VersionExists; v0 in log is ours=True' and 'append, final attempt lost ack: design raises VersionExists; log commit_ids=[rival, <ours>]; data/mine live=True'.",
      "fix": "In Lost, GET the lost version and compare commit_id first, then apply the create and max_attempts exits. That is one GET, and M1 already does it. Fix the :209 row. Add hand case 13: LostAck on `create` and on the final attempt, each returning the version."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/02-concurrency.md:103 (catch_up), :135 (snapshot cache), :227 (replay(commits, base)), section 6 test plan",
      "scenario": "Every writer decision (the Txn skip, check(), re-validation) runs on the incremental snapshot `replay(winners, base=read)`, but no test shows that it equals a full replay. O1-O7 compare files only, through scan(). A catch_up that drops base.tombstones or base.txns would pass O1-O6: tombstones are never checked, and a lost txns entry shows up only if a duplicate Txn batch happens to be generated. de-design-principles rule 4 requires an increment-equals-rebuild test.",
      "fix": "Add a Hypothesis property on the existing T11 machine: for every split k, replay(c[k+1:], base=replay(c[:k+1])) == replay(c), comparing all fields including tombstones, txns and timestamp_ms. Also assert that Table.snapshot() through the cache equals load_snapshot() after concurrent writes."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/02-concurrency.md:178 (conflict mix, WS and S), :22 and :127 (isolation='serializable')",
      "scenario": "Under S, the conflict mix starves the deleters. A delete_where reads every live file, up to 400 GETs, which is about 1.3-2.6 s on MinIO at 6.5 ms per request. The 4 appenders commit at roughly 30 commits/s during that time (spike: 32 commits/s at 4 writers). So about 40 blind appends land inside each delete's read window, and under S nearly every delete raises ConcurrentAppend. The doc gives no expected outcome. A harness that re-runs failed deletes would retry forever; one that doesn't would exercise almost nothing under S. This arithmetic is an estimate; I did not run it. No PLAN consumer needs S (ingest, maintenance, occasional deletes).",
      "fix": "State the expected outcome per isolation level. For example: under S, assert that each delete either commits or raises ConcurrentAppend, and count both; or run the S deleters with the appenders paused. Alternatively keep S only in the unit matrix (cases 7 and 9) and drop it from the chaos runs, which is simpler."
    },
    {
      "severity": "should-fix",
      "where": "docs/design/02-concurrency.md:174 (Hypothesis on a stepping MemoryStore)",
      "scenario": "commit() is synchronous, so interleaving the store calls of 3 writers needs threads plus a scheduler that hands control between them. The design does not specify this, and it is the costliest piece of the test plan. A pure model check is cheaper and stronger. I enumerated every interleaving of 2 appends and 2 delete_wheres over 9 x 9 filter pairs (204,120 histories per isolation level, under a minute) using the matrix as written. Result: WS and S both gave 0 non-serializable histories, 0 O6 mismatches and 0 stale removes written. The oracle catches real bugs: with R3 and re-validation both removed it flagged 8,400 histories.",
      "fix": "Test check() and the decision procedure as a pure exhaustive or Hypothesis model, like matrix_check.py. For commit() itself, use a store wrapper that commits Hypothesis-drawn rival commits just before our put_if_absent, with no threads. Keep the thread runs for the real loop."
    },
    {
      "severity": "nit",
      "where": "docs/design/02-concurrency.md:38-39 (R3 delete-read, R4 WS 'not a blind append' clause)",
      "scenario": "With the M2 operations (blind append plus monotone delete_where), two cells are redundant. Removing the delete-read rule gave 0 anomalies in 204,120 histories, even without re-validation. Treating WS non-blind adds as non-conflicting also gave 0. Both cells are conservative and match Delta, so keep them. But a mutation in either cell would survive O1-O7; only cases 5 and 8 catch it.",
      "fix": "Keep both cells. Pick the chaos-suite mutation from delete-delete plus re-validation, which the oracle catches (8,400 anomalies), and say in the doc that cases 5 and 8 are the only guard for those two cells."
    },
    {
      "severity": "nit",
      "where": "docs/design/02-concurrency.md:135 vs :193-194",
      "scenario": "Section 4 says 32M GETs without the cache; section 6 says 64M ('x attempts'). In M2 the rebase is incremental either way, so only the full reload at the start of each call costs sum(v), which is about 8,000^2 / 2 = 32M GETs, or about 3.6 h at 6.5 ms over 16 threads. The conclusion stands either way. Measured GETs per commit with the cache: 11.8 on MinIO and 13.6 on LocalStore, close to the 16-per-commit estimate. LocalStore throughput fell from 110 commits/s (16 x 50) to 32 commits/s (16 x 500) because each LIST is O(directory).",
      "fix": "Use 32M in both places and note the LocalStore slowdown next to the done-when timing."
    },
    {
      "severity": "nit",
      "where": "docs/design/02-concurrency.md:23 (commit() -> Version | None), :234-235 (changed M1 tests)",
      "scenario": "Widening commit()'s return type is not a 'defaulted parameter or field', which is the binding rule in 01-log. Separately, tests/test_commit.py:84 test_commit_on_a_stale_read_raises_version_exists_and_keeps_the_rival will also change meaning in M2 (it will rebase to v2), but the doc lists only the test_table rival test as changed.",
      "fix": "Record the return-type change as a knowing deviation and list both changed M1 tests."
    }
  ],
  "mutations": [
    "matrix_check.py exhaustive model (2 appends + 2 delete_where, 9x9 filter pairs, all 2520 begin/commit interleavings -> 204,120 histories per mode): WS revalidate on/off and S revalidate on/off -> 0 non-serializable, 0 O6 mismatch, 0 stale remove written",
    "Mutant: R3 delete-delete + delete-read removed AND re-validation off (mut_noremove.py ws 0) -> 8,400 non-serializable, 8,400 O6 mismatches, 11,176 histories with a stale remove written (oracle has teeth)",
    "Mutant: R3 removed, re-validation on (mut_noremove.py ws/s 1) -> 0 anomalies (re-validation alone is the real guard, confirms case 12's role)",
    "Mutant: delete-read rule only removed, no re-validation (mut_nodelread.py ws 0) -> 0 anomalies (cell is conservative in M2)",
    "Mutant: WS R4 treats non-blind winners like blind (mut_ws_blind.py ws 1) -> 0 non-serializable; 1 O6 mismatch shown is an oracle-model artifact of the mutant, not a lost row (cell conservative in M2)",
    "loop_lastattempt.py, literal transcription of section 3 Lost state: create with lost ack -> VersionExists while v0 is ours; final-attempt lost ack -> VersionExists while our Add is live (bug confirmed)",
    "occ_spike.py LocalStore 16x500 base 10/cap 1000: 248.9 s, 32/s, attempts mean 3.08 p99 18 max 40",
    "occ_spike.py MinIO 16x500 base 10/cap 1000: 458.5 s, 17/s, attempts mean 2.27 p99 41 max 308 (exceeds max_attempts=100)",
    "occ_spike_instr.py MinIO 16x200 baseline: max 117, loss rate 0.47 at 0-4 winners fetched vs 0.97-1.00 at >=5 (starvation feedback)",
    "occ_spike_instr.py MinIO 16x200 relist-until-empty before claim: max 45, p99 21, loss 0.71-0.89 flat, mean 4.15, 11/s"
  ],
  "verdict": "APPROVE WITH CHANGES"
}
```
