# M1 fix-and-verify workflow (run wf_8b79e7c8-20b)

12 agents on Opus 5.5: one builder per round, then three independent verifiers (durability, trust boundary, test strength). The loop stopped after round 3.

| Round | Fix commit | Verdicts (durability / boundary / tests) | Non-nit findings | Mutations run | Survived |
|---|---|---|---|---|---|
| 1 | d5b42fa | APPROVE WITH CHANGES / APPROVE WITH CHANGES / APPROVE WITH CHANGES | 6 | 5 | 0 |
| 2 | 98a4be7 | APPROVE WITH CHANGES / APPROVE WITH CHANGES / APPROVE WITH CHANGES | 4 | 50 | 4 |
| 3 | b7f0777 | APPROVE WITH CHANGES / APPROVE / APPROVE | 1 | 37 | 3 |

Round 3 survivors (M26, M30, M31) are S3-only mutations. `make test` does not catch them, but `make it` does, and CI runs it.
The remaining round-3 should-fix item (reserve `.lakelog-tmp`) and the boundary nits were fixed in 71b81ee (round 4, by the orchestrator, test-first).

## Selected attack results (verbatim from the verifiers)

- r1 durability: atomicity and durability of LocalStore, MemoryStore and S3Store (fsync order, os.link claim, temp cleanup, directory fsync, key/prefix validation, list semantics, NotFound mapping, S3 412/409). Runs at d5b42fa: make check 198 passed; make up + make it 28 passed against MinIO. Adversarial
- r1 boundary (decode_commit, schema JSON decoding, history() vs snapshot() consistency). make check at d5b42fa: 198 passed. I ran about 110 hand-made malformed commits through decode_commit (probe_decode.py), plus 200k random mutations of a valid commit (fuzz.py): 0 bare exceptions apart from RecursionE
- r1 tests (test strength via mutation, read-only review of M1 after review round 1, branch m1-log-replay @ d5b42fa)
- r2 durability (LocalStore / MemoryStore / S3Store: fsync order, os.link claims, temp cleanup, directory fsync, key/prefix validation, list semantics, NotFound mapping, S3 412/409 mapping). Ran: make check (218 passed), make up + make it (28 passed on MinIO). Scratch scripts are in /tmp/claude-1000/-hom
- r2 boundary: decode_commit and schema JSON decoding, history() vs snapshot() consistency (HEAD 98a4be7, branch m1-log-replay; make check green: 218 passed, 28 deselected)
- r2 tests (mutation strength of the M1 suite at HEAD 98a4be7, branch m1-log-replay)
- r3 durability: LocalStore, MemoryStore and S3Store (fsync order, os.link claim, temp cleanup, directory fsync, key and prefix checks, list semantics, NotFound mapping, S3 412/409 mapping). Checked at HEAD b7f0777 on m1-log-replay. `make check`: 227 passed. `make up` then `make it`: 28 passed, and the S
- r3 boundary: decode_commit and schema JSON decoding at the trust boundary, plus history() vs snapshot() consistency. I tried to break M1 at HEAD b7f0777 (round 3) and found no blocking or should-fix issue. Evidence: I fed 90 hand-made commit files to decode_commit (probe.py) and 30 hand-made logs to Ta
- r3 tests (test strength via mutation, M1 at b7f0777 on m1-log-replay, after review round 3)
