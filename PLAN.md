# Plan: `lakelog`, a lakehouse table format from scratch

Source spec: DE Proving Ground, project **de-01** ("A mini Delta/Iceberg in Python: JSON commit log on S3,
atomic commits, optimistic concurrency, time travel"). This plan cuts that spec down to what one person can
ship, run and defend in an interview. It keeps every invariant in the spec and drops anything that only adds
surface area.

## 1. Goal and the smallest thing that meets it

**Goal.** A Python library that turns a folder of Parquet files on object storage into a real table:
concurrent writers never lose or duplicate a commit, readers always see a consistent snapshot, and you can read
the table as of any past version or timestamp. A real streaming ingest job (Wikimedia recent changes) writes
into it, so the format is proven under a production workload, not only in unit tests.

**100x simple means:**

- One package, `lakelog`, with about 8 modules. No framework, no server, no plugin system.
- One storage seam (`ObjectStore`, 5 methods) with three adapters: in-memory (tests), local disk, S3/MinIO.
- One commit primitive, put-if-absent. The catalog-CAS backend from the spec is a stretch goal, behind the
  same seam.
- One real data source, one ingest job, one maintenance job.
- One command for each job: `make check`, `make up`, `make demo`, `make chaos`, `make bench`.

**Production-type means:** typed and linted code, property tests, a chaos suite, CI on every push with MinIO
as a service container, structured logs and metrics, a runbook, a design doc with measured numbers, and a ledger
of every decision and mistake.

## 2. The data

| | Choice | Why |
|---|---|---|
| Primary source | **Wikimedia EventStreams `recentchange`** (SSE, public, no key) | A real, high-volume event stream with event time (`meta.dt`), a stable id (`meta.id`) and natural partitions (`wiki`). The `since` parameter allows replay, which exercises idempotent writes. |
| Batch backfill | Wikimedia EventStreams replayed from a timestamp | The same source and schema, so a backfill rehearses replay and the `txn` idempotency path. |
| Discovery | `agent-browser` over `public-apis/public-apis`, plus Wikimedia docs | Finds and documents alternatives. The pick and the rejected options go in `ledger/decisions.md`. |
| Fallback | Seeded synthetic events with the same schema (`data-smith`) | CI must not depend on a live public stream. |

Seed and CI data stays small (about 300 rows per table, per de rules). Chaos and bench runs use generated data
at the sizes stated in their reports.

## 3. Architecture

```
            Wikimedia SSE ──► ingest job (micro-batch, txn appId+offset)
                                     │ write Parquet           │ commit N+1
                                     ▼                         ▼
   object store:  table/data/*.parquet          table/_log/00000000000000000N.json   (put-if-absent)
                                                table/_log/_last_checkpoint, N.checkpoint.parquet
                                     ▲                         ▲
         maintenance job (compact small files, checkpoint, vacuum with retention)
                                     │
                  reader: pin version → checkpoint + tail replay → file list → stats pruning → PyArrow / DuckDB
```

### Modules (deep modules, small interfaces)

| Module | Public surface | Owns |
|---|---|---|
| `actions.py` | `Add`, `Remove`, `Metadata`, `Protocol`, `Txn`, `CommitInfo`; `encode`/`decode` | Typed, frozen action records and the JSON-lines wire format |
| `store.py` | `ObjectStore` protocol: `get`, `put`, `put_if_absent`, `list`, `delete`; `MemoryStore`, `LocalStore`, `S3Store` | The only code that touches storage. `put_if_absent` raises `VersionExists` |
| `replay.py` | `replay(actions) -> Snapshot` | A pure fold: file map keyed by path, latest metadata, txn versions |
| `snapshot.py` | `Snapshot` (version, schema, files, txns, timestamp) | Immutable table state at one version |
| `commit.py` | `Transaction` (read version, staged actions, isolation) and `commit()` | Conflict detection, bounded retry with jitter, monotonic timestamps |
| `checkpoint.py` | `write_checkpoint`, `load_latest` | Parquet checkpoint, written parts first, pointer last |
| `stats.py` | `file_stats(table)`, `may_match(stats, predicate)` | Min/max/null stats, truncation-safe string bounds, pruning |
| `table.py` | `Table.create/open`, `append`, `delete_where`, `overwrite`, `scan(version=, as_of=)`, `history`, `vacuum` | The one public entry point |
| `cli.py` | `lakelog history|scan|stats|vacuum|checkpoint` | Operator surface for the runbook |

Jobs live outside the library: `jobs/ingest_wikimedia.py`, `jobs/maintain.py`. Chaos and benchmarks live in
`chaos/` and `bench/`.

### Invariants (each one is a test, not a comment)

1. Replay is deterministic and depends only on version order.
2. Exactly one writer claims each version, and the claim is durable before `commit()` returns.
3. The committed history is equivalent to some serial order (no lost add, no resurrected remove).
4. A pinned snapshot never changes while it is being read.
5. Checkpoint N equals replay of 0..N.
6. Stats describe the bytes actually written, and pruning never skips a file that holds a match.
7. Vacuum never deletes a file referenced by any snapshot inside retention.
8. Commit timestamps strictly increase per table.

## 4. Stack

| Layer | Pick | Rejected | Why |
|---|---|---|---|
| Language and packaging | Python 3.12, `uv`, `pyproject.toml` | pip + requirements.txt | Locked, reproducible envs, and fast in CI |
| Columnar I/O | PyArrow (Parquet read and write, datasets) | pandas | Zero-copy, typed schemas and real Parquet statistics |
| Object store | MinIO in Docker (S3 API), boto3 | LocalStack | MinIO is S3-compatible and supports conditional writes (to verify from MinIO docs, T03) |
| Read validation | DuckDB | Spark | A second engine proves the files are plain Parquet and the snapshot is right |
| Tests | pytest, Hypothesis (stateful tests), `pytest-xdist` for chaos | unittest | Property-based model checking is what proves invariants 1 to 3 |
| Quality gates | ruff (lint and format), mypy `--strict`, pre-commit, ponytail-review | flake8 + black | One fast tool, strict types at boundaries |
| Observability | `structlog` JSON logs, a metrics emitter written to `_metrics/` and rendered by `lakelog stats` | Prometheus and Grafana stack | The spec's five metrics with zero extra services. The dashboard is a static HTML report in `docs/evidence/` |
| CI | GitHub Actions: lint, type, unit, property, MinIO integration, chaos smoke, checkpoint-equivalence | Jenkins | Free, and the MinIO service container gives a real S3 API in CI |
| Infra | `docker compose` (MinIO only) | Terraform on AWS | The spec's AWS path (S3 `If-None-Match`) is the same adapter. It is documented and stays a stretch goal, so the repo runs offline for free |

## 5. Milestones, tasks, owners

Every task names its **agent** (definition file in `.claude/agents/`), the **skills** it must load, the
**model**, and its **done-when** check. Tasks inside a milestone run in the order listed unless marked ∥
(parallel). Each milestone ends in a green `make check`, a commit, a ledger entry and a push.

Model routing:

- **Opus 5.5**: builders and architecture.
- **Fable 5.2**: the two hardest correctness units, the conflict checker and the chaos model checker (named by the user).
- **Sonnet 5.5**: data, docs research, diagrams, scribe and capture work.
- **Gemini 4 Neon** (Antigravity, via `delegate_task`): the independent second-opinion reviewer on every
  milestone. It is a different vendor, so it is not anchored on our reading.

Every brief starts with `Read .claude/skills/poteto-mode/worker.md before anything else.` (pstack), names the
goal, the owned paths and the done-when check, and ends with the agent-contract handoff.

### M0. Workspace, ledger, repo (done in session 1)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T00 | Clone repos, link skills, attach Unishare packs, install the ponytail plugin and the agent-browser CLI | main | `setup-pstack`, `stack-selection` | Opus | `ls .claude/skills` shows all packs; `agent-browser --version` |
| T01 | Write PLAN.md, ledger files and the figure style profile | main | `apiv-method`, `to-spec`, `technical-writing`, `unslop` | Opus | Files exist and are reviewed |
| T02 | Scaffold: pyproject, src layout, ruff, mypy, pytest, pre-commit, Makefile, compose, CI skeleton, GitHub repo | `cicd-engineer` | `cicd-data`, `python-standards`, `codebase-design`, `principle-build-the-lever` | Opus | `make check` green locally and in CI on the first push |
| T03 ∥ | Verify facts: S3 `If-None-Match` semantics, MinIO support, Delta conflict rules, Wikimedia SSE `since` | `docs-researcher` | `official-docs-only`, `firecrawl`, `agent-browser` | Sonnet | Source cards in `docs/sources/` with URL and quote |
| T04 ∥ | Dataset discovery and fixture: browse public-apis, pick and justify, capture a 300-row seeded fixture | `data-smith` | `legit-data`, `agent-browser`, `research` | Sonnet | `tests/fixtures/recentchange.jsonl` and a decision entry |

### M1. Log and replay (spec phase 1)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T10 | Design gate: data shapes for actions, snapshot and store; ADR-001 (JSON log over a manifest tree) | `data-architect` | `lld-principles`, `domain-modeling`, `principle-model-the-domain`, `principle-type-system-discipline`, `architect` | Opus | `docs/design/01-log.md` approved by `data-reviewer` |
| T11 | Tests first: a Hypothesis stateful model of append, remove and metadata against a dict model | `pipeline-tester` | `tdd` (pstack), `software-testing`, `principle-test-behavior-not-implementation` | Opus | RED output saved in `docs/evidence/m1/red.txt` |
| T12 | Build `actions`, `store` (Memory and Local), `replay`, `snapshot`, `Table.append`, `scan(version)` | `python-agent` | `python-standards`, `ponytail`, `principle-subtract-before-you-add`, `implement` | Opus | 1,000 random action sequences replay to the model state (spec done-when) |
| T13 | Review: ponytail-review on code and, separately, on tests; plus Neon second opinion | `code-reviewer` + Neon | `ponytail-review`, `code-review` (mattpocock) | Opus + Neon | No blocking findings |

### M2. Atomic commit and concurrency (spec phase 2)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T20 | `S3Store.put_if_absent` with `IfNoneMatch="*"` (LocalStore already uses temp file + `os.link`, D-014) | `python-agent` | `python-standards`, `principle-make-operations-idempotent` | Opus | Integration test on MinIO: two puts, exactly one 412 |
| T21 | Conflict checker: blind append, delete-delete, read-predicate vs new adds, metadata and protocol; WriteSerializable by default | `python-agent` | `principle-model-the-domain`, `statechart`, `interrogate` | **Fable** | Table-driven tests: a rule matrix with hand-derived verdicts |
| T22 | Bounded retry with jitter and rebase onto winners; monotonic timestamp | `python-agent` | `principle-fix-root-causes`, `de-design-principles` | Opus | 16 writers x 500 commits on MinIO: every version once, no lost add |
| T23 | Idempotent writer: `Txn(app_id, version)` skip | `etl-developer` | `pipeline-design-patterns`, `principle-make-operations-idempotent` | Opus | Replaying a batch twice leaves the table unchanged |
| T24 | Review panel: Opus `data-reviewer`, Fable, and Neon on the concurrency code | `data-reviewer` + Neon | `arena`, `code-review`, `blast-radius` | Opus, Fable, Neon | Findings fixed or recorded as won't-fix with reasons |

### M3. Snapshots, time travel, checkpoints (spec phase 3)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T30 | `scan(as_of=ts)` over monotonic stamps; `history()` | `python-agent` | `python-standards` | Opus | Tests with a clock that goes backward (spec failure 5) |
| T31 | Parquet checkpoint every K=10 commits, parts first and pointer last; the reader loads the checkpoint plus the tail | `python-agent` | `principle-make-operations-idempotent`, `performance-optimization` | Opus | Torn-checkpoint test passes; snapshot load at 10k commits under 2 s |
| T32 | Checkpoint-equivalence check as a CI job | `cicd-engineer` | `cicd-data`, `verification-gate` | Sonnet | The CI job fails on a deliberately broken checkpoint (mutation check) |

### M4. Schema and stats (spec phase 4)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T40 | Schema evolution: add nullable column, stable field ids; reject unsafe changes | `python-agent` | `data-modeling`, `principle-type-system-discipline` | Opus | Old files read with the new schema; a rename by id works |
| T41 | Per-file stats in `Add`; truncation-safe string max; pruning in `scan(filter=)` | `python-agent` | `performance-optimization`, `principle-explain-the-number` | Opus | Skips at least 90% of files on a clustered predicate with zero wrong rows vs a full scan (DuckDB oracle) |

### M5. The real pipeline

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T50 | `jobs/ingest_wikimedia.py`: SSE consumer, micro-batches every N events or T seconds, `Txn(app, last_event_offset)`, resumable | `etl-developer` | `streaming`, `pipeline-design-patterns`, `python-standards` | Opus | Kill and restart mid-stream: no duplicate `meta.id` and no gap after the restart offset |
| T51 | `jobs/maintain.py`: compact small files (remove plus add in one commit), checkpoint, vacuum with retention | `data-engineer` | `orchestration`, `pipeline-operations` | Opus | Compaction concurrent with ingest: both commit (no conflict); file count drops |
| T52 | Data quality: row counts and `meta.id` uniqueness reconciled against a DuckDB oracle | `data-quality-checker` | `data-quality`, `pipeline-testing` | Sonnet | `make dq` prints a reconciliation report |

### M6. Vacuum and chaos (spec phase 5)

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T60 | Retention-gated vacuum using tombstones and pinned readers | `python-agent` | `principle-make-operations-idempotent` | Opus | Crashed-writer files are removed only after retention |
| T61 | Fault injector and chaos suite: the spec's 5 failure modes plus kill mid-put and drop network mid-put; at least 50 scenarios; a model checker over the final log | `pipeline-tester` | `create-verification-skill`, `pipeline-testing`, `principle-prove-it-works` | **Fable** | `make chaos` passes 50 scenarios; report in `docs/evidence/m6/` |
| T62 | Benchmarks: uncontended commit p99, snapshot load at 10k commits, conflict rate vs writers | `results-capturer` | `results-capture`, `principle-explain-the-number` | Sonnet | `bench/results.json` plus the hardware, data size and method |

### M7. Evidence, diagrams, demo, README

| # | Task | Agent | Skills | Model | Done when |
|---|---|---|---|---|---|
| T70 | Figures in the article style: commit protocol, log replay, conflict matrix, checkpoint, time travel, ingest flow | `diagram-maker` | `diagram-design` (profile `grootendorst-editorial`), `docs/style/figure-style.md` | Sonnet | PNGs rendered and looked at; `design-reviewer` pass |
| T71 ∥ | As-built stack diagram | `diagram-maker` | `stack-diagram` | Sonnet | `docs/figures/stack.png` |
| T72 | Demo: a scripted terminal run (ingest, a concurrent writer, a conflict, time travel, vacuum) recorded to GIF, plus an agent-browser capture of the HTML metrics report | `results-capturer` | `results-capture`, `agent-browser` | Sonnet | `docs/figures/demo.gif` |
| T73 | Design doc with numbers; runbook; postmortem of one real break | `software-engineer` | `technical-writing`, `hld-principles`, `pipeline-operations` | Opus | `docs/design.md`, `docs/runbook.md`, `docs/postmortem.md` |
| T74 | README in the System-Design-DE format: what it is, demo, figures, evidence, why it can be trusted, run it, tests, layout | `software-engineer` | `technical-writing`, `unslop`, `verification-gate` | Opus | Every number in the README links to a captured file |
| T75 | Final review: Opus `code-reviewer`, Fable, and Neon panel; `ponytail-audit`; `/simplify` | panel | `ponytail-audit`, `code-review`, `simplify` | Opus, Fable, Neon | Blocking findings fixed |

### Stretch (only after M7 is green)

- S1 Catalog-CAS backend over a Postgres row (`UPDATE ... WHERE version = $n`), with a latency comparison to put-if-absent.
- S2 Real AWS S3 run with `If-None-Match`, with Terraform for one bucket.
- S3 An ontology over the ingested table with `nvidia-ontology-setup` (auto-ontology), so an agent can ask "edits per wiki by bots last hour" and get checked SQL.

## 6. How agents and skills hand work to each other

```
 data-architect ──design doc──► data-reviewer (gate) ──approved──► pipeline-tester (RED)
        ▲                                                                   │
        │ ADR on dispute (agent-council / interrogate)                      ▼
   Neon review ◄──── code-reviewer (ponytail-review) ◄──GREEN── python-agent / etl-developer
        │                                                                   │
        └──findings──► fresh builder ──► make check ──► scribe (ledger) ──► commit + push
```

- The main session is the orchestrator. It writes each brief, reviews each diff itself, and owns the commit.
- A builder never reviews its own unit. The reviewer never patches: it returns findings, and a fresh builder fixes them.
- Every disputed one-way-door choice goes through `interrogate` or `agent-council` and is written as an ADR.
- `scribe` (Sonnet) writes the ledger from the run's events after each milestone.

## 7. Quality bar (what "only working code on GitHub" means)

- `make check` = ruff + ruff format --check + mypy --strict + pytest (unit and property) must pass before any commit.
  A pre-commit hook runs it, and pre-push runs the MinIO integration tests too.
- CI must be green on `main`. Work happens on short branches `m<N>-<slug>`, merged when green.
- Every bug gets a failing test first (`debugging`, `diagnosing-bugs`), then the fix, then a ledger entry in `errors.md`.
- One mutation check per suite (break the code on purpose, see the test fail, record it).
- Ponytail-review on code and separately on tests at every milestone.

## 8. Ledger

`ledger/` is the project memory that agents read before they act:

| File | Holds |
|---|---|
| `STATE.md` | Current status, next action, waiting-on-user. Rewritten in place, 8 KB max |
| `decisions.md` | Every decision: context, options, pick, why, reversible?, who decided |
| `errors.md` | Every error hit: symptom, root cause, fix, the check that now catches it |
| `good-choices.md` | Choices that paid off, with the evidence |
| `practices.md` | Practices this project follows, and where each is enforced |
| `lessons.md` | Mistakes to learn from: pattern, why, the check that now catches it |
| `<date>/logs.md` | Per-session log of what ran |

## 9. Risks

| Risk | Mitigation |
|---|---|
| MinIO conditional-write semantics differ from S3 | T03 verifies from docs. The integration test asserts the 412. `LocalStore` uses `O_EXCL` as a second real backend |
| The Wikimedia stream is down or rate-limited in CI | CI uses the recorded fixture; the live stream runs only in `make demo` |
| Chaos tests are flaky | Seeded randomness. Every failing seed is logged and becomes a regression test |
| Scope creep from the 8-week spec | Stretch list is explicit. Nothing in it starts before M7 is green |

## 10. Trimmed process (2026-12-10, user request; overrides sections 5 and 7 where they conflict)

M0-M3 took about 11 hours, most of it in verify loops (M3: 4 rounds of a 5-lens panel, 30+ mutants a round).
From M4 on, the loop per milestone is fixed and short:

| Step | Bound |
|---|---|
| Design | One page in `docs/design/`, one reviewer (Fable or Opus), no second design round |
| Build | Tests first; one builder per unit; `make check` green |
| Verify | One round: Neon review plus one Claude lens. One mutation per new suite. A second round only for a blocking finding |
| Gates | `make check` per commit; `make it` once per milestone; `make chaos` only when commit, conflict or store code changed |
| Evidence | RED, GREEN, mutation and perf text files; figures reuse `results/evidence-pack/figures/` |

Scope cuts:
- M5 T51 and M6 T60 merge into one `maintain` unit (compact, checkpoint, vacuum).
- T61 chaos covers the spec's 5 failure modes plus kill and drop mid-put; no 50-scenario target.
- T70 and T71 are done (`results/evidence-pack/figures/`): copy to `docs/figures/` at M7 instead of redrawing. T72 uses
  `results/evidence-pack/table_demo.py` on LocalStore and MinIO instead of a GIF. T73 folds into the README.
- Postgres stays in stretch S1 (catalog CAS), the one place it fits this design.

Docker: MinIO with `/data` on tmpfs is ready in 0.76 s and leaves nothing on disk (`results/evidence-pack/docker-run.txt`).
Measure the chaos run's data size before moving `docker-compose.yml` to tmpfs. Remove the image when the project is done.
