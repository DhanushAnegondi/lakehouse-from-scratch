# Good choices

Choices that paid off, with the evidence. Newest on top.

## G-001 (2026-12-09) Test the platform premise before writing the format
- The very first integration test proves MinIO returns 412 to `If-None-Match: *` and that 16 racing puts give exactly one winner (passed 25 out of 25 times).
- It paid off immediately: it surfaced the withdrawn MinIO images (E-002) on day one, not in M2.
- Principle: pstack `principle-attack-the-premise`.

## G-002 (2026-12-09) Two-vendor design review before any code
- Gemini 4 Neon and the Opus data-reviewer found **different** defects. Neon found the S3 contract break; Opus ran
  prototypes and found that `meta.offset` in the real fixture goes backward, which would have made idempotent ingest lose data.
- Cost: two review runs. Saved: a wire-format change after tables exist (a one-way door).
- Principle: pstack panel rule ("a second opinion is the same prompt on another vendor's model").

## G-003 (2026-12-09) Reviewer prototypes over opinions
- The data-reviewer settled two disputes by running code: 16 threads x 200 and 16 processes x 30 races on `os.link`
  (0 torn reads, 0 leftover temp files), and JSON vs IPC schema size and speed.
- Principle: poteto "a fork you could settle by running something: prototype it".

## G-004 (2026-12-09) Lens-split adversarial verification loop (Workflow)
- Builder then 3 verifiers (durability, trust boundary, test strength), looped until no blocking findings or surviving mutations.
  It converged in 3 rounds. Over 90 mutations ran, and the final round caught every one (S3-only ones via `make it`).
- Real attack evidence: 16 processes racing with SIGKILLed writers gave 0 torn reads across ~15.7k reads; 8-process append races on
  Local and MinIO gave 120/120 contiguous versions; a lost S3 ACK was resolved through `commit_id`.
- Evidence: docs/evidence/m1/workflow-fix-verify.md.

## G-005 (2026-12-10) Spikes before numbers in design docs
- The M2 architect ran a real OCC spike on LocalStore and MinIO before choosing retry parameters. It found that the snapshot cache is mandatory
  (64M GETs without it) and that jittered backoff raises MinIO throughput from 12 to 19 commits/s at 16 writers.

## G-006 (2026-12-10) Independent oracle in chaos runs
- The chaos suite checks the final log with a model checker (O1-O7: unique versions, every acknowledged add present, no double remove,
  serial-order equivalence). It caught a blind-rebase mutation as "O4: v8 removes a file not live in v7".

## G-007 (2026-12-10) A different-vendor reviewer after our own three-lens panel
- Three Opus and Fable verify rounds approved M2, and Gemini 4 Neon still found two real should-fix bugs (a partial multi-`Txn` skip and an unbounded `catch_up`). Both were reproduced and are now test-guarded.
- The fix itself then went through a 3-lens panel (Fable concurrency, ponytail code, ponytail tests). That panel found a duplicate-`app_id` edge case and stale design text, both fixed.
- Principle: pstack `agent-council`; review diversity beats review count.

## G-008 (2026-12-10) The design reviewer measured the live source instead of trusting the docs
- Fable ran probes against the real Wikimedia stream. They showed that a resume with Last-Event-ID skips same-millisecond and late events
  instead of redelivering them, which the source card and the design had both assumed. Fixing that before any code saved an
  exactly-once bug that unit tests on a fixture could never show.
- Principle: pstack `principle-attack-the-premise`; uni-de "real engines, real runs".
