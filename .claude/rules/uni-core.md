<!-- unishare: copy of core/RULES.md. Edit it in the layer, then run attach.py --sync-all. -->
# Unishare core

Shared skills and agents, packs: core, de, ai, design; opt-in vendor: pstack, ponytail, firecrawl. Skill index: `.claude/unishare/CATALOG.md`. Names are bare.

## Routing
Delegate to the agent that owns the work, not a generic one. Set `model` on every spawn.

| Work | Agent |
|---|---|
| App code: feature, bug, CLI, service, library | `software-engineer` |
| Tests for app code | `test-engineer` |
| Review of a finished unit | `code-reviewer` |
| Ledger, catalog, logs, mechanical checks | `scribe` |
| Screenshots, renders, captured run output | `results-capturer` |
| Agent failure, loop or odd behavior | `trace-debugger` (starts from the trace) |
| Tool or framework facts | `docs-researcher` (primary sources only) |
| Check a claim, number or citation | `fact-checker` |

Pipelines, SQL, models and UI route to the de, ai and design packs when attached.

## Skills: when to load
- `apiv-method` for any new project or direction; `delivery-loop` for Standard or High changes. Record the tier and reason first.
- `verification-gate` before any claim of done, fixed or passing. Evidence from the real artifact only.
- `blast-radius` before a PR, merge, migration or data rewrite.
- `stack-selection` before choosing a language, framework, library, database or service.
- `official-docs-only` for facts about tools; an unsettled fact is written "unverified".
- `software-testing` for test design; `debugging` for any failure, before a fix.
- `project-notebook` for lessons and decisions; `session-logging` for tier-sized logs.
- `agent-council` for contested or hard-to-reverse choices; log the outcome, reverse it on evidence.
- `agent-contract`, `agent-observability` when writing or briefing agents: end-of-run report and a trace context in every brief.

## Rules
- Smallest change, the project's own style, no speculative abstraction. Defend each line in one sentence.
- Same result twice: stop and escalate. Same tool and arguments more than twice: stop.
- Commit locally after each green unit; push only when asked. Agents deploy to local or dev only.
- Background long commands, wait for the notification; never sleep or poll.

## Vendor packs (opt-in)
- `pstack`: principles and playbooks; start non-trivial work with `poteto-mode`.
- `ponytail`: lazy-senior coding style; `ponytail-review` on code and, separately, on tests.
- `firecrawl`: web scraping and search; official docs first, scrape as fallback.
- Attach: `python .claude/unishare/tools/attach.py . --packs core,design,pstack`

## Diagrams
Every sprint needs an as-built stack diagram (`stack-diagram`, design pack). Core expects design attached; attach it or the sprint is not done.
