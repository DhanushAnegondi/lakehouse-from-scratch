# M7 final review of README.md (Fable 5.2, fact-checker + design-reviewer lens)

Target: `README.md` at `4e8a5d8` (branch `m7-readme`). Trace: M7/T75-fable. Read-only review; nothing but this file was written.

## Verdict: FAIL

2 BLOCKING, 12 SHOULD-FIX, 11 NIT.

The benchmark table, the caveats and the demo hold up. Every number in `bench/results.json`, `bench.txt`, `chaos.txt`,
`retry-sweep.txt`, the M2 probe, `m4/perf.txt`, `m4/pruning.txt` and the fixture checks is in its source with the store and N the
README states. The two blocking findings are both statements about which run a number came from.

Tags: BLOCKING = the README states something false about a result or a run. SHOULD-FIX = stale, overstated, or missing a
condition that changes the reading. NIT = wording.

## How it was checked

- Every linked evidence file was opened and each README number compared by hand (about 90 numeric claims).
- Code claims were read against `src/lakelog/*.py` and `jobs/*.py` at HEAD.
- Run at HEAD, output to the scratchpad only:
  - `.venv/bin/python -m demo.table_demo`: the eight lines equal `demo-local.txt` apart from the temp path.
  - `pytest -m equivalence`: **12 passed**, 1137 deselected.
  - The "Run it" fixture sequence (ingest, maintain, dq `--max-lag-s 0`): exit 0, 0, 0; C1-C5 pass, C6 `off`.
- All 180 link targets exist. All eight embedded PNGs were viewed.
- Not run: `make it`, `make chaos`, `make bench`, the MinIO demo.

## BLOCKING

### B1. README 329-331: the "50 events" belong to a different restart

- README: "The live run ... was SIGKILLed and resumed. The first batch after the restart re-read 50 events and dropped them as
  duplicates."
- Source (`docs/evidence/m5/live-ingest.txt`): three processes ran.
  1. `--max-batches 3`, batches 1-3, **exit 0** (a clean stop).
  2. The `timeout -s KILL 5` process, batches 4-10. Batch 4 is `n=67, dup=50, rows=17`. This is the 50, and it follows the
     clean exit, not a kill. That restart re-read 201 duplicates in all (50 + 67 + 67 + 17 over batches 4-7).
  3. The resume after the SIGKILL, `--max-batches 2`, batches 11-12: `n=67, dup=67, rows=0` each.
- So the first batch after the SIGKILL re-read 67 events, not 50. The resumed run committed 0 new rows and stopped at
  `--max-batches 2` while still inside the lookback window. The run shows dedupe, contiguous Txn versions and no orphans. It
  does not show that events after the kill point arrive.
- Fix: "After the SIGKILL, both resumed batches (134 events) were all duplicates and were dropped; the run stopped at
  `--max-batches 2` before any new event. An earlier restart after a clean exit re-read 201 events. The table ended with 469
  rows and 469 distinct ids." Say that this confirms dedupe, not the absence of a skip. A resume that runs past the lookback
  would be the stronger capture.

### B2. README 401: "These results were captured during M6, before the M7 demo and its smoke test were added"

- False for two of the five rows above it.
  - `make check`, line 395: `docs/evidence/m7/check.txt` is headed `rev b6dec22 + README.md (uncommitted) 2026-12-10T18:27:39`.
    That is M7, after the demo commit `3030fc1`. Its 1078 passed includes `tests/test_demo.py`; the M6 gate was 1077
    (`chaos-report.md`, `ledger/STATE.md`).
  - `make equivalence`, line 398: `docs/evidence/m3/ckpt-equivalence.txt` is an M3 run (commit `38395b2`, 687 tests collected).
- True for `it.txt` (8e7bf67), `chaos.txt` (05114d6) and `bench.txt` (a01b460).
- Fix: "`make it`, `make chaos` and `make bench` were captured during M6, before the demo and its smoke test existed.
  `make check` was captured in M7 with the demo test. `make equivalence` is from M3 (see S1)."

## SHOULD-FIX

### S1. README 121 and 398: `make equivalence` "10 passed" is an M3 number

- Source: `m3/ckpt-equivalence.txt`, 10 passed of 687 collected, before file stats (M4) and before checkpoints moved to the
  maintain job (M5).
- At HEAD the marker selects 12 tests: 12 passed, 1137 deselected (my run, not a filed capture).
- Fix: capture `make equivalence` at HEAD into `docs/evidence/m7/` and cite "12 passed". The tombstone-drop mutation in the M3
  file can stay as the mutation evidence, labelled M3.

### S2. README 22-23 and 120: "the worst commit took 7 and 11 attempts" is one run of 50 appends per writer

- The numbers are in `bench/results.json` (`attempts_max` 7 and 11, MinIO, `per_writer: 50`).
- Not the worst seen: D-035 records "13 and 15 in the two earlier runs"; `retry-sweep.txt` has max 10 at the default policy
  (16 x 20); the M2 probe has max 26 at 16 x 500 (README line 193 quotes it).
- Fix: "In the final run (MinIO, 50 appends per writer) the worst commit took 7 and 11 attempts; earlier runs reached 13 and
  15, and a 16 x 500 run reached 26." Add "MinIO, 50 appends per writer" to the Measured cell on line 120.

### S3. README 133-134: `faults.txt` is superseded

- README: "29 passed in 34.22 s ... ([faults.txt])".
- `faults.txt` was committed at `fe79140`, before the Neon fix `05114d6` changed `test_faults.py` (the `fired` counters). It has
  no revision header.
- Later runs of the same 29: `m6/fix-neon-faults.txt` (29 passed in 30.08 s) and `chaos.txt` at `05114d6`.
- Fix: cite `fix-neon-faults.txt` and its time.

### S4. README 160-162: the oracle is not "separate from the library code"

- `tests/chaos/oracle.py` lines 10-15 import `list_versions`, `read_commit`, `load_snapshot`, `read_checkpoint` from
  `lakelog.log`, `replay` from `lakelog.replay`, and `Table`.
- O1-O7 use the oracle's own serial model, but read the log through lakelog's decoder. O8's reference fold is
  `lakelog.replay.replay` (line 169), so a replay bug would be on both sides of that comparison.
- Fix: "It keeps its own serial model for O1-O7. It reads commits through lakelog's decoder, and O8 compares checkpoints and
  loads against `lakelog.replay`."

### S5. README 194: "564 of 813 lists" has no store

- D-025: "a **LocalStore** directory LIST shows a gap in 564 of 813 lists". E-011: "readdir over a changing directory".
  It was a design-review prototype on local disk, not MinIO or S3.
- Fix: "a LocalStore directory LIST (readdir) showed ... in 564 of 813 lists in a design-review prototype".

### S6. README 271-272: "passes all six" with C6 switched off, on a capture older than the dq code

- `m5/e2e.txt` runs dq with `--max-lag-s 0`; its C6 row reads `off`. Five checks ran.
- The file was committed at `1667687`; `jobs/dq.py` changed twice after (`613fb36`, `cae6e68`). The C1 cell is `300` in the
  file and `300/300` from the code at HEAD.
- Fix: "passes C1-C5 with 300 rows on both engines; C6 is off for a fixture run". Recapture `e2e.txt` at HEAD.

### S7. README 178-179: "a captured run records its git revision and load average"

- The two M7 captures the README cites record a revision but no load average: `m7/demo-local.txt` (the header is quoted on
  README line 39) and `m7/check.txt`.
- Fix: narrow the claim to benchmark, integration and chaos runs, or add the load average to the M7 headers.

### S8. README 349-350: the pinned-read LIST is understated

- README: "A pinned read 100 or more versions from the pointer pays a paginated LIST."
- Code (`log.py` `_pinned`): the pointer is used only when `pointed <= version and version - pointed < STALE`. Any version
  **below** the pointer also LISTs. That is the usual time-travel case. Design 05 section 3 says the same.
- Fix: "A pinned read of a version below the pointer, or 100 or more above it, pays a paginated LIST."

### S9. README 293-296: "the filed outputs hold these 7"

- `sse_probe.out` has 4 and `sse_probe3.out` has 3, as stated.
- `sse_probe2.out`, filed in the same folder and cited on line 324, has 3 more rewind-0 cuts placed after a same-id pair
  (`sse_probe2.py` takes `pairs[:3]`): missing 2, 2 and 1, redelivered 0.
- The filed outputs hold 10 such cuts, all lossy, not 7.
- Fix: "10 of 10 in the filed outputs (4, 3 and 3)", or limit the sentence to the two files named.

### S10. README 408: "Milestones M1 to M6 each had a design doc"

- `docs/design/` holds five docs, 01 to 05. README line 423 says "the five design docs" and line 154 says RED runs exist for M1
  to M5. M6 has no design doc and no `red.txt`.
- Fix: "M1 to M5 each had a design doc, tests first, the build and a review; M6 had tests, the build and a review."

### S11. README 64-65: the figure audit cites lines that do not exist

- `figures-audit.md` cites `replay.py:262-275` (log-replay row) and `replay.py:242` (time-travel row). `replay.py` has 73
  lines.
- The labels printed inside the figures are right: `conflict.py:47`, `table.py:140`, `table.py:156-157`, `commit.py:133`,
  `log.py:94-112` all match HEAD.
- Fix: correct the two audit references (the fold is `replay.py:33-73`, `in_order` is `replay.py:20-30`).

### S12. Figure style: the architecture figure does not follow `docs/style/figure-style.md`

- CLAUDE.md: "Figures follow `docs/style/figure-style.md`." That file asks for a pure white background, no grid, no rounded
  cards, no icons except small brand marks, the listed palette, and 1456 px width.
- `docs/figures/stack/architecture.png` has a grid-paper background, rounded tinted panels, rounded icon tiles with generic
  line icons, a blue and orange palette, and is 2400 px wide.
- The other six figures follow the style.
- Fix: add one line to `figure-style.md` that exempts the `stack-diagram` output and names its style, or redraw.

## NIT

- N1. Line 98, "never the whole log". With no valid checkpoint a cold load replays from v0; line 118 reports 10,003 GETs for
  that case and the figure says "full replay from v0 if none". Say "with a current checkpoint".
- N2. Line 196. "234 ms" and "20.7 s" are MinIO at 10,000 commits (LocalStore: 98 ms and 879 ms); the sentence names neither,
  and the Source cell has no `bench/results.json`. "About 31%" is 28% measured plus about 13 ms carried over from the M3
  measure, at load 5.6-6.6 (`m4/perf.txt`).
- N3. Line 199, "row 144". The values are right. The index is 0-based; the drop is between file lines 145 and 146.
- N4. Line 220. Exit 2 also covers bad arguments and every `Conflict` from the append, for example `MetadataChanged` from a
  rival (`ingest_wikimedia.py`, the `except (..., Conflict)` clause). Line 221: maintain also exits 1 when `Table.open` fails,
  and then no step runs.
- N5. Line 317, "2 of 12" matches the review; the filed outputs hold 13 trials at 1 ms (3 + 3 + 7). Line 324, "HTTP 200" is
  in the review, not in `sse_probe2.out`.
- N6. Lines 144 and 146. The "during" kill point is LocalStore only (chaos report: "local only"). The README does not say so.
- N7. Lines 25-28. The caveat matches the code: `commit()` resolves only `VersionExists`. No test shows a Txn-less append
  landing twice; mode 7b asserts the `Txn` case. Say "derived from the code path, not demonstrated by a test".
- N8. `time-travel.png`, "four probes". `version_at` also reads v0's stamp first (`log.py:106`), so it is 5 commit GETs.
- N9. `architecture.png`. "Not built" lists 5 items and the README table lists 8 (catalog CAS, AWS run and CLI are absent).
  "Stats + schema / stats.py": the schema code is in `actions.py`. The label "checkpoint Parquet" abuts the PyArrow tile and
  "put_if_absent / GET / LIST" sits on the `store.py` border.
- N10. `conflict-matrix.png`. Two closing lines under two footnotes; the style asks for one caption. The "checked top to
  bottom" line touches footnote 2.
- N11. `commit-protocol.png`. The last line of the "Back off" box sits about 13 px from the border.

## Caveats (task 3): all four present, prominent and accurate

| Caveat | Where | Result |
|---|---|---|
| MinIO is not AWS S3 | Lines 19-21, first bullet of "Caveats"; again on 117 ("pass (MinIO, not AWS)") and 363 | Accurate. `meta.s3_backend` names the `pgsty/minio` image and "not AWS S3"; `docker-compose.yml` pins the same digest |
| "Within 5 attempts" missed at W >= 8 (D-035) | Lines 22-24, 120 (bold), 341-344 | Accurate: 393 of 400 and 747 of 800, max 7 and 11, 0 failed. See S2 for the run condition |
| A Txn-less retried append can land twice (D-034) | Lines 25-28, 345-346 | Accurate against `commit.py` and D-034. See N7 |
| CI has not run on GitHub (E-005) | Lines 29-31, 121, 358, 388, 404, 428 | Accurate. `ci.yml` has three jobs, SHA-pinned actions, `check` then two parallel jobs |

## Demo (task 4): pass

- README lines 39-50 are byte-identical to `docs/evidence/m7/demo-local.txt` (`diff` exit 0, including the trailing space
  after `demo.table_demo`). The temp path is the same string in both.
- `make demo` exists (`Makefile:50`) and runs `uv run python -m demo.table_demo $(ARGS)`.
- A re-run at HEAD prints the same eight lines apart from the temp path.
- `demo-minio.txt` holds the same eight lines as the local file.
- `tests/test_demo.py` asserts the eight step prefixes on LocalStore.

## Figures (task 5)

Each PNG was viewed. Labels were compared with the code at HEAD.

| Figure | Labels vs code | Style | Slop tells |
|---|---|---|---|
| `stack/architecture.png` and `-dark.png` | Match: jobs outside lakelog, three stores, `os.link`, `IfNoneMatch=*`, MinIO only, "defined, not yet run". See N9 | Off-style, S12 | 4: grid-paper background; rounded pastel panels; generic line icons in rounded tiles; about 40% dead space (right half of `store.py`, lower half of "Table layout", "Not built" and "Backends") |
| `commit-protocol.png` | Match `commit.py:130-164`: own-commit check, exhaustion at 100, full jitter `min(1000 ms, 10 ms * 2^(n-1))`, `catch_up` to 404 (at most 1000), `_skips`, `check`, `check_live`, rebase | Follows | 0 |
| `conflict-matrix.png` | All 21 cells match `conflict.py:27-51`; footnote line references are right | Follows; see N10 | 1: footnote density |
| `log-replay.png` | Fold rules match `replay.py`; the checkpoint note is conditional on maintain | Follows | 0 |
| `checkpoint.png` | 54 GETs, 0 LIST, 61 ms and 177 ms, 10,003 GETs + 1 LIST, 731 ms and 21.3 s match `results.json`; the LIST fallback at 100 matches `STALE`; Parquet then pointer matches `write_checkpoint` | Follows | 0 |
| `time-travel.png` | Probe sequence 10, 15, 12, 13 is right for lo=0, hi=20; the four `as_of` outcomes match `version_at`; `commit.py:133` and `log.py:94-112` are right. See N8 | Follows | 0 |
| `pipeline.png` | Batch 500 or 10 s, dedupe, 5 s rewind, exit-2 causes, 16 MiB and 128 MiB, 168 h with 1 h floor, C1-C6, 900 s all match `jobs/` and `table.py` | Follows | 0 |

No figure has clipped or overlapping text. The architecture figure is over the two-tell budget; the rest are within it.

## Checked and found correct (no action)

- Module line counts (line 69-78) equal `wc -l src/lakelog/*.py`.
- Hardware line 110 and all of lines 117-120, 192-193, 195, 197 against `results.json`, `bench.txt`, the M2 probe,
  `retry-sweep.txt` and `pruning.txt`. `commonswiki` is 196 of 300 in the fixture.
- `chaos.txt`: 35 passed in 17 min at `05114d6`; the 16 x 500 test asserts 8,000 acked appends on both stores with a maintainer.
- `mutants.txt`: 10 of 10. M5: 16 of 16 and 17 of 17.
- Exit codes, runbook loop, `make` exit 2, maintain order, compaction never conflicting with a blind append, vacuum scope
  (`data/` only), dq C1-C6 definitions, the 1 h gap stop, the 16-minute maintain bound.
- Postmortem numbers: 278 of 300, 17 of 299 losing 19, 0 of 299 at 1 ms, 72 of 2,500 up to 686 ms, about 20 and 120 re-sent,
  about 9 days of retention, 469 rows and 12 Txn versions.
- Review table: every file exists; M1 Neon round 1 is REJECT and round 2 is APPROVE.
