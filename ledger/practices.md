# Practices

What this project does every time, and where it is enforced.

| Practice | Enforced by |
|---|---|
| Tests first; RED output saved before GREEN | `pipeline-tester` brief; `docs/evidence/m*/red.txt` |
| `make check` green before every commit | pre-commit hook, CI |
| Only green code on `main` | CI required on PR; short `m<N>-<slug>` branches |
| Builder never reviews its own unit | Orchestrator routing (PLAN §6) |
| Second opinion from another vendor (Gemini 4 Neon) per milestone | PLAN §5 review tasks |
| ponytail-review on code and, separately, on tests | Review tasks T13, T24, T75 |
| Every bug: failing test, then fix, then an `errors.md` entry | `debugging` skill, reviewer checklist |
| Every number in docs links to a captured file | `verification-gate`, README review |
| Facts about tools come from official docs (source cards) | `official-docs-only`, `docs/sources/` |
| One mutation check per suite | `pipeline-testing`, recorded in evidence |
