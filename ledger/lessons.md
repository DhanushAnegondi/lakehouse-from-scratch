# Lessons

Mistakes to learn from. Newest on top. Format: pattern, why it happened, the check that now catches it.

## L-001 (2026-12-09) Parallel agents must own disjoint paths and run the gate on the whole tree
- Pattern: An agent's file passed its own checks but failed the repo-wide formatter, which another agent added at the same time.
- Why: Gates are repo-wide but briefs were path-scoped.
- Check now: Every brief ends with "run `make check` on the whole tree", and the orchestrator runs it again before commit.
