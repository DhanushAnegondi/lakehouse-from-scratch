<!-- unishare: copy of de/RULES.md. Edit it in the layer, then run attach.py --sync-all. -->
# Unishare de (data engineering)

## Routing
| Work | Agent |
|---|---|
| Design gate: new or changed table, partitioning, write path, file format, engine | `data-architect` |
| Pipeline topology, scheduling, backfills | `data-engineer` |
| Ingestion, CDC, merge, Spark, streams | `etl-developer` |
| Incidents, runbooks, recovery, reruns | `pipeline-maintainer` |
| Python in a data project | `python-agent` |
| SQL and dbt models | `sql-agent` |
| Schema, migrations, indexes, DB internals | `db-developer` |
| CI, release, deploy | `cicd-engineer` |
| Pipeline tests | `pipeline-tester` |
| Data checks, contracts, reconciliation | `data-quality-checker` |
| Review of pipeline or data work | `data-reviewer` |
| Real or seed data generation | `data-smith` |

## Skills: when to load
- Design: `de-design-principles`, `pipeline-design-patterns`, `data-modeling` (grain, keys, SCD, metrics).
- Build: `python-standards`, `sql-standards`, `db-development`, `spark-engineering`, `streaming`, `orchestration`.
- Change or rerun: `pipeline-change` (checks before and after), `pipeline-operations`.
- Verify: `pipeline-testing`, `data-quality`. CI/CD: `cicd-data`. Access and lineage: `data-governance`.
- Data shown anywhere: `legit-data`.

## Rules
- Design doc and spec before code; the architect gates any new table or write path.
- Real engines, real runs: a pipeline claim shows the engine's own output. Whole architectures are explained from official docs, not run.
- Seed data stays small (about 300 rows per table). Scale up only on request.
- Tests first with hand-derived expectations, never copied from program output. Save RED and GREEN output; one mutation check per suite.
- Writes are idempotent and restartable; every backfill and rerun states its checks before and after.
- Never run heavy full-dataset jobs in parallel; one at a time, memory is the limit.
- Run only the tests of the unit you changed; a shared component change reruns each dependent unit, one at a time.
- Screenshots and run logs stay local and git-ignored; the repo holds code and text results.
- Agents deploy to dev only; prod needs the user's approval.
