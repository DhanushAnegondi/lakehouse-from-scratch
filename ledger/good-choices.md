# Good choices

Choices that paid off, with the evidence. Newest on top.

## G-001 (2026-12-09) Test the platform premise before writing the format
- The very first integration test proves MinIO returns 412 to `If-None-Match: *` and that 16 racing puts give exactly one winner (passed 25 out of 25 times).
- It paid off immediately: it surfaced the withdrawn MinIO images (E-002) on day one, not in M2.
- Principle: pstack `principle-attack-the-premise`.
