# Decisions

Every decision, newest on top. Format: id, date, context, options, pick, why, reversible?, decided by.

## D-037 (2026-12-10) Final panel code fixes change four behaviours; all are stricter, none looser
- Source: review-final-neon.md SF-1..SF-4, review-final-opus.md should-fix 1; commit 7244439, RED in fix-final-red.txt.
- vacuum checks the writer version first (it was the one mutating Table method that did not); the last commit attempt reports its
  real Conflict, or skips an already-committed Txn, before "exhausted"; ingest exits 2 (page a human) on a renamed probe column
  instead of 1 (restart forever); the >1 h gap check runs per data centre, measured from the newest stamp so a quiet DC is no gap.
- A read of a vacuumed version keeps NotFound but names the version and the retention.
- Skipped on purpose: zero-row Txn-less append (semantics change), folding in_order, _pinned flags (LIST counts tests assert).
- Reversible: yes. Decided by: orchestrator from three independent reviews.

## D-035 (2026-12-10) Report the "100% within 5 attempts" target as missed at 8 and 16 saturated writers; do not tune it away
- Evidence: bench/results.json and docs/evidence/m6/retry-sweep.txt. Blind appends on MinIO, closed loop, no think time: W<=4 max
  attempts 5 (pass, at the edge); W=8 max 7 and W=16 max 11 (fail; 13 and 15 in the two earlier runs). Every commit landed (0 lost, 0 failed, max_attempts=100). Sweeping the
  backoff (base 10-200 ms, cap 1-4 s) at W=16 moves the mean from 2.9 to 2.3 attempts but keeps the max at 8-10.
- Why: a per-version put-if-absent log grants one winner per version and has no queue, so a loser can keep losing; the tail is
  structural, not a tuning gap. Delta and Iceberg behave the same; the spec's own observability rule says retries p99 > 3 means fix
  the job schedule before raising retry limits.
- Options: (a) report the miss with its cause; (b) group commit (one committer batches many writers' adds); (c) raise the target.
- Pick: (a) now; (b) is a stretch item; never (c). Reversible: yes. Decided by: orchestrator; the README states the miss.

## D-036 (2026-12-10) D-032 holds on quiet-run numbers: checkpoints stay in the maintain job
- Evidence: bench/results.json (T62). At 10k commits on MinIO, a steady-state checkpoint (prior checkpoint 50 commits below head)
  costs 234 ms, about 15 median commits (15.5 ms); with no prior checkpoint it is 20.7 s, 99.8% of it the from-v0 cold load.
- Pick: keep checkpoints out of the commit path. In the path, the unlucky writer pays a 15x latency spike, or a 20 s one on a table
  that has never been checkpointed. In maintain, the cost is off the write path and the commit p99 stays at its measured value.
- Reversible: yes. Decided by: orchestrator, on the measured numbers.

## D-034 (2026-12-10) A blind append without a Txn is at-least-once when the caller retries an unknown outcome
- Context: T61 mode 7. `commit()` resolves its own write through commit_id only when the store answers 412 to its own retry. If the
  put's error reaches the caller (connection dropped, put may have landed), a caller-level retry of a Txn-less append can land twice.
- Options: (a) keep it and document; (b) make every append carry a generated Txn; (c) re-read the log for the commit_id after an error.
- Pick: (a). Delta and Iceberg give the same contract: idempotency comes from the app id + version (Txn), which the ingest job always
  uses. (b) adds a txn entry per append to every snapshot; (c) only moves the unknown window, it cannot close it.
- Reversible: yes, (c) can be added inside `commit()` later. Decided by: orchestrator, from the Fable T61 finding; README states it.

## D-033 (2026-12-10) M5 pipeline design: crash-only ingest with a resume lookback, maintain owns checkpoints, retention vacuum
Source: docs/design/05-pipeline.md (approved after one Fable review), workflow wf_3165174f-9d5.
- **The live resume skips events (Fable, measured live).** The SSE id is the delivered event's Kafka timestamp + 1 ms, and the server
  restarts at the first event with dt >= that timestamp. Same-millisecond siblings and late events after the cut are never sent, and
  nothing is redelivered (8 of 8 live cuts lost the sibling per the review; the filed probe outputs hold 7 of them, M7 audit). Pick: every resume rewinds the id by L = 5000 ms (`--lookback-ms`), and
  dedupe drops the repeats: first copy wins inside a batch, and a table probe `scan(filter=[meta.dt >= min, meta.id in ids])` covers
  repeats across batches. The FixtureSource models the measured rule.
- Txn(app_id, version = batch counter, cursor = JSON {id, n, dup, drop}). The cursor never moves backward. A second skipped append in one
  process life raises ConcurrentTransaction, so a twin writer stops.
- Crash-only: exit 1 lets the runbook loop restart; exit 2 (refused, drop breaker, schema mismatch, source gap > 1 h) stops and calls a human.
- maintain = compact -> checkpoint (cold load; the committer hook is gone, D-032, which closes D-029) -> vacuum (retention 7 days, floor 1 h;
  tombstones aged by removal stamp, orphans by mtime; `.lakelog-tmp` sweep). `_log/` is never vacuumed. Run maintain every 10 minutes.
- dq C1-C6: scan == DuckDB == sum(num_records); meta.id unique; Txn contiguity; consumed = written + dup + drop per batch; compaction
  conserves rows; freshness.
- Open, with a trigger: tombstones never expire, so checkpoints grow about 0.3 MB a day. When a checkpoint passes 8 MB, design
  tombstone expiry and checkpoint cleanup.
- Reversible: yes. Decided by: data-architect plus the Fable review.

## D-032 (2026-12-10) M4 stats trip ADR-003's reverse trigger: checkpoints move to the maintain job in M5 (option B)
- Context: With stats on every Add (~892 B), the checkpoint at 10k files grows from 198 KB to 1.72 MB and takes 77.6 ms to build instead
  of 22.5 ms. The committer hook then costs about 31% of commit latency on MinIO (T41 build, docs/evidence/m4/perf.txt), over the 25% trigger.
- Options: (a) keep the hook and cut stats (lower the leaf cap or the string prefix); (b) ADR-003 option B: the M5 `maintain` unit (PLAN
  section 10 merges T51 and T60) writes checkpoints from a cold pinned load, and the commit path stops checkpointing; (c) typed stats
  columns in the checkpoint.
- Pick: (b), the option agreed in advance. Pruning needs full stats. Option B also closes D-029, because a cold pinned load has no stale
  cache. T62 re-measures on a quiet machine; until M5 lands the hook stays.
- Reversible: yes. Decided by: orchestrator, from the M4 perf numbers and ADR-003's pre-agreed reverse trigger.

## D-031 (2026-12-10) M4 design: schema evolution by field id, stats keyed by field id, conjunctive filters
Source: docs/design/04-schema-stats.md (approved after one Fable review, PLAN section 10).
- `add_column(name, type)`: nullable only, with ids from next_field_id. `rename_column(path, new)` keeps the id, and the first rename also
  commits `Protocol(1, 2)`, so pre-M4 writers that would write by name stop. `check_evolution` refuses unsafe changes before the claim
  (L-008). Old files are projected by `PARQUET:field_id`.
- Stats: JSON keyed by leaf field id (num_records, min, max, null_count) for every leaf (the design review cut the 32-leaf cap). A string keeps the first 32 code points;
  its max is incremented, or omitted when it cannot be. Stats that are absent, unparsable or hostile count as "may match".
- Filter: a list of (column, op, value) terms joined by AND. Pruning is conservative and rows are filtered exactly afterwards.
  `delete_where` takes the same filter, so its read_files and read_predicate shrink to the surviving files. This changes the
  delete_where parameter type, and the M1 "defaulted parameters only" rule is waived once. Chaos oracle O6 was relaxed to match: a
  serializable delete may rebase over an append whose stats rule out its filter.
- Rejected: pyarrow Expressions as input (not inspectable); letting appends rebase over a schema change (Delta does not either).
- Reversible: yes. Decided by: data-architect plus the Fable review.

## D-030 (2026-12-10) Follow PLAN section 10 (trimmed process) from M4 on
- Context: PLAN.md section 10 was added in another session at the user's request. It caps each milestone at a one-page design with
  one reviewer, one builder per unit, and one verify round (Neon plus one Claude lens). It runs chaos only when commit, conflict or
  store code changed, and reuses results/evidence-pack figures and its demo.
- Pick: This session follows it from M4 on. M3 finishes under the old loop because its verify rounds had already run.
- Fallout: results/ is excluded from ruff (it is that session's working area) and not ignored by git.
- Decided by: the user (PLAN section 10); recorded by the orchestrator.

## D-029 (2026-12-10) Accept that a log restore that keeps commit 0 can slip past the checkpoint identity check
- Context: The round-3 fix checks commit 0's `table_id` before a handle persists a checkpoint from its cache. That catches a table recreated
  with `Table.create`. Fable (re-verify round 4) showed that a log restored to an earlier version and then diverging keeps the same
  `table_id`, so a long-lived handle can still publish a mixed checkpoint.
- Options: (a) document it as an accepted cost, with a runbook line; (b) re-check the cache tip on every append (+1 GET per append);
  (c) build every checkpoint from a pinned store replay instead of the cache (~12 GETs plus a checkpoint decode every K commits).
- Pick: (a). Both (b) and (c) cost a GET per append or about double the hook, and the hook is already at the 25% trigger (D-028). The case
  needs out-of-band operator damage (a log restore while writers are alive). It sits beside the existing accepted row for commits deleted
  outside lakelog. Delta also builds its checkpoints from the committer's in-memory snapshot. Runbook: stop every writer before a restore
  and open fresh handles after it.
- Revisit: if M5 moves checkpoints to the maintenance job (ADR-003 option B), that job builds from a cold pinned load, which closes this
  case at no extra commit-path cost.
- Reversible: yes. Decided by: orchestrator, from re-verify round 4.

## D-028 (2026-12-10) Checkpoint hook cost: keep committer checkpoints (ADR-003) on measured numbers
- Context: The M3 perf lens measured the K=10 committer checkpoint. On MinIO the mean append went from 44.6 to 52.4 ms (+17.7%); each
  checkpoint costs 72.6 ms at 9,999 live files, about 23% amortized. On LocalStore the mean went from 10.98 to 14.77 ms (+34.5%), about 45%
  near 10k files. ADR-001's reverse trigger is 25%.
- Options: (a) keep committer checkpoints; (b) move checkpoints to the M5 maintenance job now; (c) raise K.
- Update (re-verify round 4): with the identity GET added in round 3 the MinIO cost is ~19-25%, at the edge of the trigger, not under it.
- Pick: (a). MinIO is the production-shaped store and sits at the trigger's edge, not over it. LocalStore is the dev store and its cost is fsync. T62
  re-measures on a quiet machine (the numbers came from a load average of 8 to 24); M5 compaction cuts live files, which is the cost driver.
- Reversible: yes (ADR-003 option B). Decided by: orchestrator, from the round-3 perf lens.

## D-027 (2026-12-10) M3 design: time travel by timestamp and Parquet checkpoints (ADR-003)
Source: docs/design/03-checkpoints.md (approved after Fable and Opus reviews), workflow wf_71808695-f54.
- **D-009 amended:** an `as_of` after the latest commit raises `NotFound` and no longer returns the latest. A later commit can still be
  stamped <= that time, so the answer would not be repeatable. Every answer that is returned is final.
- `as_of` is a binary search over `commit_info` read with GETs (1 + ceil(log2 n), 15 GETs at 10k). Rejected: a timestamp index in the
  checkpoint (a second copy of the stamps) and LIST plus mtimes (copying a table changes mtimes).
- Checkpoint: one Parquet file per version N with an explicit schema. Adds, tombstones and txns are typed columns; metadata is stored as the
  wire JSON, so nested field ids round-trip exactly. The rows are sorted (logically deterministic) and written with zstd and page CRCs.
- Write: the committer of v with v % 10 == 0 writes it best effort after its commit lands (a failure is logged, never raised, so an append is
  never retried and committed twice). The parquet goes first with a plain put (overwrite repairs a corrupt file), then the
  `_last_checkpoint` pointer `{"version": N}`. `Table.checkpoint()` does the same on demand.
- Read: GET the pointer; validate the checkpoint (footer, schema, header version, cross-check against commit N's timestamp and commit_id);
  catch up the tail by GET probing (no LIST, L-006). Every invalid case falls back to an older listed checkpoint or to a replay, logs a
  WARNING, and never returns a wrong snapshot.
- The premise was attacked first. A full replay of 10k commits on LocalStore already takes 825 ms, so the 2 s target is met without
  checkpoints. The real guard is the request count (0 LIST, at most 14 GETs per cold load). MinIO is where checkpoints pay: about 65 s
  without them, about 0.12 s with them.
- `checkpoint.py` is a pure codec and the I/O lives in `log.py`. This deviates from the PLAN module row and avoids an import cycle.
- Reversible: yes. Decided by: data-architect plus the design reviews.

## D-026 (2026-12-10) M2 fixes from the Neon code review
Source: docs/evidence/m2/review-code-neon.md, verified by the fix panel.
- A commit with several `Txn`s skips only when every one is already committed; a partial overlap raises
  `ConcurrentTransaction`. Two `Txn`s for one `app_id` raise `ValueError` before any skip decision, whatever the log holds.
- `catch_up(..., limit=1000)` stops after `limit` winners and returns the consistent snapshot it reached. A warm
  `snapshot()` returns while writers outrun its reads; in `commit()` the next claim loses and counts toward `max_attempts`.
- The encoder drops `data_change` only when it is exactly `True`; `RetryPolicy` refuses `max_attempts < 1` and negative
  delays, and caps the backoff shift.
- Reversible: yes. Decided by: python-agent, Neon fix round.

## D-025 (2026-12-10) M2 concurrency design (ADR-002) and build choices
Source: docs/design/02-concurrency.md (approved after Fable and Opus design reviews), workflow wf_880f26f8-27b.
- ADR-002: OCC with put-if-absent plus rebase, not a lease object or a lock table. Both alternatives still need the conditional PUT for
  fencing and add a liveness hazard. Reverse trigger: T62 mean attempts above 3 or p99 above 2 s at production writer count.
- **Catch-up probes by GET until NotFound, never by LIST.** Fable's prototype showed a LocalStore directory LIST shows a gap in 564 of 813
  lists while a writer publishes. `load_snapshot`/`history` GET 0..max(listed) and treat a missing middle version as a real hole.
- `read_predicate` is a callable `Add -> bool`; M4 swaps in stats-based `may_match` with no type change.
- Blind append (no Remove, Metadata, Protocol) is derived from the commit. `CommitInfo.read_version` is stored so the oracle can rebuild
  the write-serializable order. Blind appends never conflict on data, even under serializable (a documented departure from the Databricks wording).
- One `Conflict(kind, version, path)` exception with six kinds. Exhaustion re-raises `VersionExists`, so M1 callers keep working.
- Retry: full jitter, base 10 ms, cap 1 s, max 100 attempts (about 4x the measured max). rng and sleep are injected.
- Txn: skip when `txns[app].version >= ours` (append returns None). A same-app winner with a lower version raises
  `ConcurrentTransaction` (two live instances of one job is a bug to surface).
- The encoder leaves out any field equal to its default, so M1 commits keep identical bytes.
- `Table` caches the latest snapshot and catches up incrementally; without it 16x500 needs about 64M GETs (~7 h).
- `make it` runs `integration and not chaos`; `make chaos` runs the 16x500 suites (~25 min), outside default CI.

## D-024 (2026-12-09) M1 hardening rules (from the fix-and-verify rounds)
- `delete` of a directory path is a silent no-op on every store, consistent with "delete of a missing key is fine". `get` on a directory raises `NotFound`.
- `schema_from_arrow` renumbers ids by design. The round-trip test checks that `schema_to_arrow` writes each field's own id.
- Keys under `.lakelog-tmp` and keys containing NUL are rejected on every store (reserved temp space, one key grammar).
- Add and Remove paths must be `data/<name>`, so a log cannot point a table at its own commit files. Ranges: size >= 0, txn version >= 0,
  protocol >= 1, field id >= 1.
- Duplicate JSON keys in a commit line raise `CorruptTable` (last-wins would silently drop an action).
- `history()` shares replay's validation lazily; on an empty log it raises `CorruptTable` while `snapshot()` raises `NotFound` (accepted edge case).

## D-023 (2026-12-09) M1 build choices (T12, python-agent, Opus)
- `load_snapshot(v)` raises `CorruptTable` when v falls inside a gap; otherwise it would silently return v-1.
- Keys with empty or `.` segments are rejected in every store, so Memory and Local agree on what a key is.
- `S3Store.list` relies on S3's lexicographic key order (no client-side sort). Unverified until T20.
- `MemoryStore(clock=)` deferred to M6 (added later as a defaulted parameter).
- Open items handed to the T13 review: `decode_commit` does not type-check values; `append` writes the data file before the writer-version gate fires (leaves an orphan).

## D-022 (2026-12-09) M1 design rulings after two reviews (orchestrator)
Sources: docs/evidence/m1/review-design-neon.md (Gemini 4 Neon) and review-design-opus.md (data-reviewer, Opus). Both returned APPROVE WITH CHANGES.
- A. `S3Store.put_if_absent` always raises `VersionExists` on a 412; `commit()` resolves its own retried write through
  `commit_id`. Why: all stores share one contract (Neon #1).
- B. Schema is a readable JSON field list with a closed type set, ids on every field (nested too), and `next_field_id`.
  **Overturns D-015.** Why: "debuggable with cat" (D-002), equality that sees ids, and a cost of about 14 lines (Opus #4, #5; Neon #2, #5).
- C. Unknown action -> `Unknown(tag)`; `UnsupportedProtocol` on the reader and writer sides (Opus #1, Neon #4).
- D. `list()` returns `(key, mtime_ms)` from storage time, so vacuum can age orphans without trusting writer clocks (Opus #2).
- E. `Txn.version` = the job's batch counter, plus an optional `cursor`. **Why: the real fixture shows `meta.offset` going backward**,
  so using it as the version would silently skip batches (Opus #3).
- F. LocalStore hygiene: uuid4 temp names, `finally: unlink`, directory fsync, missing dir -> `[]` (both reviews).
- G to K. `operation: str`; `read_predicate` for M2; tombstone rules; strictly increasing timestamps checked in replay; crash table; at-least-once until T23.

## D-013..D-021 (2026-12-09) M1 design gate proposals (T10, data-architect, Opus). Status: under review
Full text is in `docs/design/01-log.md`. Each entry is proposed and becomes final after the data-reviewer gate and the Neon review.
- D-013 ADR-001: one JSON commit per version plus a Parquet checkpoint every 10 commits, not a manifest tree.
  Estimated: 2.2 vs 4 requests per commit; 12 vs 102 requests per snapshot load at 10k commits. One-way door.
  Reverse trigger: snapshot load over 2 s after M3.
- D-014 `LocalStore.put_if_absent`: temp file, fsync, `os.link`, then fsync of the directory. `O_EXCL` was rejected
  because a reader could see a partial file and a crash would leave a broken commit owning its version.
- D-015 Schema as base64 Arrow IPC with `PARQUET:field_id`. **Challenged by the orchestrator:** it undercuts
  "debuggable with cat". Sent to the reviewers.
- D-016 Removing a never-added path: a no-op in replay (Delta rule), a `ValueError` in the writer.
- D-017 One commit cannot touch a path twice or carry 2 Metadata, 2 Protocol, or 2 Txn for one app.
- D-018 S3: on a 412, read back and compare bytes (`commit_id`), since botocore may have retried our own
  successful PUT. On a 409, retry the same PUT up to 3 times.
- D-019 Flat `data/<uuid>.parquet` with no partition folders. `wiki` is skewed (commonswiki is 196 of 300 events), and stats prune instead.
- D-020 Modules: `snapshot.py` merged into `replay.py`; `log.py` and `errors.py` added; `commit.py` is the seam M2 plugs into.
- D-021 snake_case wire keys: lakelog is knowingly not Delta-compatible.

## D-012 (2026-12-09) CI runs the same `make up` / `make it` as local
- Pick: CI starts MinIO through docker compose with `--wait` instead of a raw `docker run`. Ruff and mypy run as
  local `uv run` hooks, so there is one tool version (from `uv.lock`). Actions are pinned to commit SHAs, and
  the workflow has `permissions: {}`.
- Why: One image pin, and CI runs exactly what a developer runs. Decided by: cicd-engineer (T02), accepted by main.

## D-011 (2026-12-09) MinIO image: `pgsty/minio` fork, pinned by tag and digest
- Context: Official `minio/minio` and `quay.io/minio/minio` images are withdrawn, and the community repo is archived (E-002).
- Options: pgsty/minio fork; build MinIO from source; switch to another S3 API (SeaweedFS, Garage).
- Pick: pgsty/minio `RELEASE.2026-08-04T00-00-00Z@sha256:b6bf...2372`. It is MinIO's own build, and a digest
  pin blocks tag swaps (supply chain).
- Why: The premise test proves it returns 412 on `If-None-Match: *`, which is the one feature the design needs.
- Reversible: yes. The adapter is plain S3, so any S3 API that passes `tests/integration/test_minio_conditional_put.py` works.

## D-010 (2026-12-09) Data source confirmed: Wikimedia `recentchange` (T04)
- Options scored in `docs/data-source.md`: Wikimedia SSE, USGS earthquakes (runner-up, too low volume), OpenSky
  (no unique event id), Open-Meteo (grids, not events).
- Pick: Wikimedia. 300-event fixture; `user` pseudonymised to `user_hash` (sha256, 12 hex chars); comments dropped.
- Dedupe key: `meta.id`, because SSE resume after `Last-Event-ID` can re-deliver events (docs/sources/wikimedia-eventstreams.md).

## D-009 (2026-12-09) Timestamp time travel resolution rule (Delta docs are silent)
- Rule: `as_of=t` resolves to the latest version with commit timestamp <= t. A t before version 0 raises an error.
  A t after the latest commit resolves to the latest.
- Why: The Delta docs do not define between or after cases (T03 unverified list). We define the rule and test it.

## D-008 (2026-12-09) Review lane model
- Context: The user asked for "the neon model" as reviewer or second opinion.
- Options: Gemini 4 Neon via Antigravity `delegate_task`; "Orchestrator (Neon)".
- Pick: `gemini-4-neon` at thought_level high, as a reviewer only. It never builds.
- Why: A different vendor reviews without being anchored on the builder's reading (pstack panel rule).
- Reversible: yes. Decided by: main session.

## D-007 (2026-12-09) mattpocock `tdd` skipped; pstack `tdd` kept
- Context: Both packs ship a skill named `tdd`, and two skills cannot share a name.
- Pick: pstack's `tdd`, because the user required pstack. mattpocock's version stays readable at
  `vendor/skills/skills/engineering/tdd/SKILL.md`.
- Reversible: yes. Decided by: main session.

## D-006 (2026-12-09) Vendor clones are local, not committed
- Context: The user asked for every repo inside the project folder, and the GitHub repo must hold working code only.
- Pick: Clone into `vendor/` (git-ignored) and link skills into `.claude/skills` (links git-ignored).
  `docs/tooling.md` lists every source and how to reinstall it.
- Why: Committing 170 MB of other people's code adds no value and muddies licensing.
- Reversible: yes. Decided by: main session.

## D-005 (2026-12-09) README template
- Context: The user asked for a README like their "pipeline patterns project". No repo with that exact name
  exists on their GitHub or disk.
- Pick: The System-Design-DE README plus case-study format (demo GIF, captured proof, "why it can be trusted",
  run, tests, layout).
- Reversible: yes. **Waiting on the user** to confirm the template.

## D-004 (2026-12-09) Data source: Wikimedia EventStreams `recentchange`
- Options: Wikimedia SSE; NYC TLC trip Parquet; USGS earthquakes feed; APIs from public-apis.
- Pick: Wikimedia SSE, with a recorded fixture for CI.
- Why: Real streaming volume, event time, stable ids, natural partitions, and replay via `since`. That replay
  exercises the `txn` idempotency path, which batch files would not. Confirmed or overturned by T04.
- Reversible: yes. Decided by: main session, pending T04.

## D-003 (2026-12-09) Commit primitive: put-if-absent; catalog CAS is a stretch goal
- Source: the de-01 spec decision "conditional put by default, catalog CAS as pluggable backend".
- Why: No extra service, one writer per version, and the `ObjectStore` seam keeps CAS possible later.
- Reversible: yes (behind the seam).

## D-002 (2026-12-09) Metadata layout: JSON per commit plus Parquet checkpoints
- Source: the de-01 spec. JSON is debuggable with `cat`; the manifest tree is the documented scale-out path.
- Reversible: no once tables exist (one-way door), so it gets ADR-001 in M1.

## D-001 (2026-12-09) Scope cut ("100x simple")
- Pick: one package, about 8 modules, three store adapters, one source, two jobs, docker compose with MinIO only.
  AWS and Terraform become stretch goals.
- Why: The user asked for simple, effective and production-type. Every spec invariant is kept; extra services are dropped.
