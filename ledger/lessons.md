# Lessons

Mistakes to learn from. Newest on top. Format: pattern, why it happened, the check that now catches it.

## L-016 (2026-12-10) A results page needs a reader who tries to break each number, not one who checks links
- Pattern: 96 links resolved and the README still said two false things about which run proved what.
- Why: link checks prove a file exists; only reading the file proves the sentence. Final reviews by code lenses would not catch it.
- Check: every evidence-led doc gets a fact-checker pass that opens each cited file and checks store, N, run and order.

## L-015 (2026-12-10) Stamp provenance when a run starts, not when it ends
- Pattern: a 10-minute run described itself with facts read at its end (SHA, load), and the branch moved under it.
- Why: the metadata block was built next to the results it described, so "when" looked like a formatting detail.
- Check: every captured run reads its SHA, tree state and load before the first measurement; the evidence header does the same.

## L-014 (2026-12-10) Assert what a background actor did only when its precondition held
- Pattern: a test required the maintainer to have compacted, but racing deletes could leave nothing to compact.
- Why: the assertion encoded the usual schedule, not the contract. A "failed once in two runs" note (M5) waited a milestone for a loop.
- Check: a timing-sensitive failure gets a 30-run loop and a diagnosis script at once, with both saved as evidence.

## L-001 (2026-12-09) Parallel agents must own disjoint paths and run the gate on the whole tree
- Pattern: An agent's file passed its own checks but failed the repo-wide formatter, which another agent added at the same time.
- Why: Gates are repo-wide but briefs were path-scoped.
- Check now: Every brief ends with "run `make check` on the whole tree", and the orchestrator runs it again before commit.

## L-002 (2026-12-09) Never use a source's offset as an idempotency version without checking monotonicity
- Pattern: The design example said `Txn.version = meta.offset`. Wikimedia offsets are per partition and go backward across partitions.
- Why: The assumption came from Kafka-style mental models, not the data.
- Check now: The T11 test plan includes a fixture check, and `Txn.version` is the job's own counter (D-022 E).

## L-003 (2026-12-09) A commit landed while `make check` was red
- Pattern: The pre-commit hook ran ruff only on staged files; `make check` (whole tree, including a ruff format of Markdown code blocks) ran only at pre-push. Commit c0dccba's first version was red and was caught before push and amended.
- Why: Hook scope (staged files) differed from the gate scope (whole tree).
- Check now: `make check` runs at pre-commit **and** pre-push. `docs/` is excluded from ruff because it holds no project code.

## L-004 (2026-12-09) A green suite is not evidence of correctness; mutation runs are
- Pattern: M1 shipped with 136 green tests, yet a 0-byte durability bug, an unchecked trust boundary and 4 untested checks survived.
- Why: The tests were derived from the design's happy-path cases. Nothing exercised durability or hostile input.
- Check now: Every milestone ends with a fix-and-verify loop (durability, boundary and test-strength lenses, plus mutations) and a Neon review.
  A milestone merges only when mutations that survive `make test` are caught by `make it` (which CI runs).

## L-005 (2026-12-09) Different reviewers find different bugs; never skip the cross-vendor lane
- Neon alone found fsync-before-flush. Opus alone found the surviving delete mutation and the untested S3Store. The Opus verifiers
  alone found the duplicate-JSON-key drop and the gap-in-target mutation.
- Check now: PLAN section 5 review tasks always include Neon plus at least one Claude reviewer with a different lens.

## L-006 (2026-12-10) Never trust a LIST to tell you what was committed
- Pattern: The M1 loader read whatever LIST returned. Under concurrent writers a LIST can skip a middle version, and that would have made a
  healthy table look corrupt (or, with a lagging tail, stale).
- Why: We treated LIST like a transactional read. It is eventually consistent on S3 and not atomic on POSIX.
- Check now: version discovery is by GET-until-NotFound. The test hides a middle version from one LIST.

## L-007 (2026-12-10) Budget long verification runs outside agent turns
- Pattern: Agents told to rerun a 25-minute chaos suite before committing ran out of turn time with uncommitted work.
- Check now: Fix agents run `make check` and `make it` and commit. The orchestrator runs `make chaos` once per milestone in the background.

## L-008 (2026-12-10) A writer must never be able to produce a log its own reader rejects
- Pattern: Strict decode (M1) plus a lax encode let a bad Txn brick the table.
- Check now: encode-then-decode round trip inside `write_commit` before the claim.

## L-009 (2026-12-10) Every loop that waits on other writers needs a bound, including "read until NotFound"
- Pattern: `catch_up` was correct and linearizable, but it had no upper bound. A reader slower than the writers could spin forever, and that spin also bypassed `RetryPolicy.max_attempts`.
- Why: The tests modelled writers that stop. Nobody modelled a writer that outruns the reader.
- Check now: The `Firehose` test store (tests/builders.py) produces a new winner on every GET. Any new catch-up-style loop gets a firehose test with a GET guard, so a regression fails fast instead of hanging.

## L-010 (2026-12-10) A durable cache turns a private stale view into a shared wrong answer
- Pattern: In M2 a Table handle's stale snapshot cache only hurt that handle. In M3 the handle writes a checkpoint from that cache, and
  then every reader trusts it. An identity check against the new commit passed because the header carried the writer's own fresh commit_id.
- Why: A checkpoint validates its header, not the base it was folded from.
- Check now: Before a cached base is persisted, it is re-checked against the stored commit at base.version (round-3 repair S1).

## L-011 (2026-12-10) "Unreachable" is a claim about today's stores, not about every store
- Pattern: Round 2 deleted the hook's `snap.version != version` guard as unreachable. Neon then reached it with a store that misses one GET.
  The approved design had asked for that guard. A transient 404 on read-after-write is legal on some object stores and proxies.
- Why: The mutation lens rated a guard that no test can trigger as "equivalent" and the ponytail lens deleted it. Nobody checked the
  guard against the design or against fault injection.
- Check now: A defensive guard that the design asks for stays in. If no test can reach it, write a fault-injecting store to reach it.
  Do not delete it.

## L-012 (2026-12-10) Evidence files are piped from the command, never typed
- Pattern: A fix agent wrote fix-neon-green.txt by hand from what it saw on screen, because the full run had not been saved.
- Why: Evidence that a person or agent types can drift from what actually ran, and the README cites these files as proof.
- Check now: Every brief says "pipe with `| tee` or `> file`". The orchestrator regenerates any typed evidence before a merge.

## L-013 (2026-12-10) An oracle's cost grows with the design it checks: re-cost it when the design moves
- Pattern: O8 did a pinned load at every 10th version. That was cheap while the committer checkpointed every 10 commits. Once maintain
  became the only checkpointer (D-032), each pinned load replayed a long tail. O8 went quadratic: 44-56 s at 16x150, projected ~90 min at
  16x500 on MinIO. `make chaos` then hit its 60-minute limit after 1 of 6 tests.
- Why: The M5 design adapted O8's assertions but not its cost; nobody timed the chaos suite before handing it over.
- Check now: O8 samples pinned loads on and just past each checkpoint plus 20 evenly spaced versions (4.5 s at 16x150). Every milestone
  that changes checkpoint or commit cadence profiles one scaled-down chaos run by phase before the full run.
