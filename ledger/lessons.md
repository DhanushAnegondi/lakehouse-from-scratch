# Lessons

Mistakes to learn from. Newest on top. Format: pattern, why it happened, the check that now catches it.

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
