# Project rules

<!-- What this project is, in two lines. Project rules below override the shared layer where they conflict. -->

## Session start
- Resume from `ledger/STATE.md` only. Never reread old handoffs.

## Project rules
- Plan: `PLAN.md`. Task owners, skills and models are in PLAN section 5. Follow PLAN section 6 for handoffs.
- Ledger: record every decision in `ledger/decisions.md`, every error in `ledger/errors.md`, choices that paid off in
  `ledger/good-choices.md`, mistakes in `ledger/lessons.md`, and session events in `ledger/<date>/logs.md`.
- Every subagent brief starts with: `Read .claude/skills/poteto-mode/worker.md before anything else.`
- Code style: ponytail (lazy senior). Run `ponytail-review` on code and, separately, on tests at each milestone.
- Only green code is pushed: `make check` before commit, CI green on `main`.
- Figures follow `docs/style/figure-style.md`.
- `vendor/` holds upstream clones (git-ignored). Do not edit them except the diagram-design style profile.

<!-- unishare:begin -->
## Shared layer (Unishare_asc)

Packs: core, de, design, vendor/ponytail, vendor/firecrawl. Their rules load from `.claude/rules/uni-*.md`; skills and agents are linked from `/home/user/Downloads/DE_Projects/Unishare_asc`. Catalog: `.claude/unishare/CATALOG.md`. Change packs: `python .claude/unishare/tools/attach.py . --packs ...`.
<!-- unishare:end -->
