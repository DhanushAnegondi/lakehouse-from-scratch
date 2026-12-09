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
