# 2026-12-09

- Read de-01 spec from the DE Proving Ground artifact.
- Cloned into vendor/: ponytail, cursor/plugins (pstack, sparse), NVIDIA/auto-ontology, caru-ini/stack-diagram,
  cathrynlavery/diagram-design, mattpocock/skills, vercel-labs/agent-browser.
- `npx skills add vercel-labs/agent-browser -a claude-code -y`; `npm i -g agent-browser` (0.45.0); `agent-browser install` (chromium).
- `claude plugin marketplace add DietrichGebert/ponytail --scope project`; `claude plugin install ponytail@ponytail --scope project`.
- Linked skills: pstack (all), mattpocock engineering (minus tdd), diagram-design, stack-diagram, auto-ontology (3).
- Unishare attach: core, de, design (+ponytail, firecrawl auto-added). 168 skills total.
- Used agent-browser to study the Grootendorst article figures; references saved locally (git-ignored).
- Wrote PLAN.md, ledger, figure style.
- M1: design (Opus) -> reviews (Neon, Opus) -> RED tests (Opus) -> build (Opus) -> reviews (Neon REJECT, Opus) -> 3-round fix-and-verify workflow -> Neon APPROVE -> merged.
