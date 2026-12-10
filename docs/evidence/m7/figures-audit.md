# M7 figure audit (T70-T71)

Checked at `d60599a` (branch `m7-readme`) against `src/lakelog/*.py`, `jobs/*.py`, `bench/results.json`, `Makefile`,
`.github/workflows/ci.yml`, `ledger/decisions.md` (D-028, D-032, D-033, D-035, D-036) and `ledger/STATE.md`.
Originals: `results/evidence-pack/figures/` (read only, untouched). Copies: `docs/figures/`.

All conceptual PNGs in `docs/figures/` are 1456 px wide (1x render of the 1456 px SVG, per `docs/style/figure-style.md`).
The stack figure is 2400 px wide, and `figure-style.md` exempts it (PLAN.md T71 assigns it to `stack-diagram`);
the old `log-replay.png` and `time-travel.png` were 2912 px wide and are now fixed. Render command: Playwright
Chromium, `device_scale_factor=1`, element screenshot of the `<svg>` (stack figure: `stack-diagram/scripts/render_png.py --scale 2`).

| Figure | Verdict | What changed | Source line |
|---|---|---|---|
| `commit-protocol` | OK | Copied; PNG re-rendered from the same HTML. Every step matches: own-commit check, back-off after the exhaustion exit, `catch_up` reusing N+1, Txn skip, conflict check plus `check_live`, rebase at `new.version+1`, 412 and `os.link` EEXIST. | `commit.py:140-164`, `commit.py:44-45`, `log.py:206-221`, `store.py:128`, `store.py:194-197` |
| `conflict-matrix` | STALE (footnote 2 and source comment) | Footnote said `delete_where` "reads every live file" and that row 7 needs two or more winners. Now: it reads only files that survive stats pruning, with a stats predicate, so one winner suffices if stats pruned the file. Cells unchanged. | `table.py:140` (survivors), `table.py:156-157` (`read_files`, `may_match` predicate), `conflict.py:42,45-49` |
| `log-replay` | STALE (one label) | "k=10 has a checkpoint: reader may start there" read as if commits make checkpoints. Now conditional: "if a checkpoint exists at k (maintain writes it)". Fold rules unchanged and true. PNG re-rendered at 1456 px (was 2912). | `table.py:188-204`, `jobs/maintain.py:38`, `log.py:180-191`, `replay.py:33-73` (the fold), `replay.py:20-30` (`in_order`) |
| `time-travel` | STALE (two file:line labels) | Label `commit.py:119` is now `commit.py:133` (line 119 is `check_writable`); `log.py:94-109` is now `log.py:94-112`. Probes and results unchanged and true. PNG re-rendered at 1456 px (was 2912). | `commit.py:133`, `log.py:94-112`, `replay.py:27-28` (stamps must increase) |
| `demo-operations` | STALE (checkpoint callouts) | The recorded run wrote `10.checkpoint.parquet` and `20.checkpoint.parquet` from a commit-path hook ("commit v10 durable, then checkpoint written"). That hook is gone. Callout now says "recorded before D-032; maintain now writes it", title says "Recorded demo", legend says "(maintain since D-032)". Operations, versions and rows unchanged. | `table.py:259-260` (`_commit` has no checkpoint call), `table.py:188-204`, `jobs/maintain.py:36-40`, D-032 |
| `checkpoint` | STALE (re-drawn) | Wrong: write path "Table._commit, v % INTERVAL == 0, errors swallowed" and caption "a checkpoint every 10 commits". Now: write path is `Table.checkpoint()` run by `jobs.maintain` (cold load, skip if current, `put N.checkpoint.parquet`, then `_last_checkpoint`). Read path unchanged (pointer, checkpoint, tail, LIST fallback at 100 commits). Numbers replaced by the as-built bench: 10,000-commit log, checkpoint 9950, 50 commits after it: 54 GETs, 0 LIST, 61 ms LocalStore, 177 ms MinIO; no checkpoint: 10,003 GETs + 1 LIST, 731 ms, 21.3 s. The M3 figures (14 GETs, 9-commit tail, 575 ms) were measured before stats and the hook removal. 54 = pointer 1 + checkpoint 1 + header commit 1 + 50 tail + 1 probe. | `table.py:188-204`, `jobs/maintain.py:36-40`, `log.py:70-77,143,80-83,156-177,206-221`, `bench/results.json:189-243`, `docs/evidence/m6/slo.md`, D-032, D-036 |
| `stack/architecture` | STALE (re-drawn) | Wrong: "Not built" listed the ingest pipeline, file stats/pruning, vacuum and schema evolution (all built, M4/M5); no `jobs/`, DuckDB, `bench/`, demo, or stats node; tests tier lacked bench. Now: Sources (SSE, fixture) -> `jobs/` (ingest_wikimedia, maintain, dq, DuckDB) -> lakelog (Table API, Stats + schema, Commit + conflict, Log + replay, Checkpoints) -> `store.py` -> MinIO / local disk; PyArrow outside lakelog; tests/bench/CI tier (pytest + hypothesis, Integration, Chaos, Equivalence, Bench, Demo, GitHub Actions). "Not built" now lists only what is missing. Light and dark PNG. | `jobs/ingest_wikimedia.py:27`, `jobs/maintain.py:36-40`, `jobs/dq.py:11,89-91`, `src/lakelog/stats.py`, `Makefile` targets, `.github/workflows/ci.yml:14-65`, `docker-compose.yml`, `ledger/STATE.md` (push 403, E-005), D-033 (tombstone expiry open), D-035 (group commit stretch), `docs/design/05-pipeline.md:10` (partitioning, scheduler out) |
| `pipeline` (new) | NEW | M5 pipeline: SSE -> ingest (batch 500 events or 10 s, clean, dedupe by `meta.id`, `Txn(app_id, n, cursor)` in the same append) -> Table; restart reads the Txn cursor and rewinds 5 s; maintain compact -> checkpoint -> vacuum; dq C1-C6 against DuckDB and the cursors. | `ingest_wikimedia.py:203,244,259-276,280-305,330-331,341-350,251-256,290`, `table.py:106-107,206-240`, `maintain.py:30-54`, `dq.py:93-145,175`, `docs/design/05-pipeline.md` |

## Known gaps, not figure errors

- `GitHub Actions` is drawn "defined, not yet run": `ledger/STATE.md` still lists the GitHub push 403 (E-005).
- `time-travel`'s backward-clock example is illustrative, as its own note says; the demo clock never ran backward.
- The `checkpoint` bench numbers come from a synthetic log with no data files (`bench/README.md`), on MinIO in Docker, not AWS S3.
- `docs/figures/stack/` holds `arch.src.html` and `icons/` so the stack figure can be rebuilt with `stack-diagram/scripts/build.py`.

## Open figure nits from the final review (not redrawn)

From `docs/evidence/m7/review-final-fable.md`. The figures were not edited in the M7 docs fix.

- N8 `time-travel`: "four probes" counts the binary search only. `version_at` also reads v0's stamp first
  (`log.py:106`), so a lookup is 5 commit GETs.
- N9 `stack/architecture`: "Not built" lists 5 items; the README table lists 8 (catalog CAS, an AWS run and a CLI are
  missing from the figure). The schema code sits in `actions.py`, not under "Stats + schema / stats.py". The
  "checkpoint Parquet" label touches the PyArrow tile, and "put_if_absent / GET / LIST" sits on the `store.py` border.
- N10 `conflict-matrix`: two closing lines under two footnotes, where the style asks for one caption. The "checked top
  to bottom" line touches footnote 2.
- N11 `commit-protocol`: the last line of the "Back off" box sits about 13 px from the border.
