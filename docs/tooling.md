# Tooling: agent skills and tools used to build this repo

The build was run by Claude Code agents with these skill packs. They are not committed (see `ledger/decisions.md` D-006).
To recreate the workspace:

```bash
mkdir -p vendor && cd vendor
git clone --depth 1 https://github.com/dietrichgebert/ponytail
git clone --depth 1 --filter=blob:none --sparse https://github.com/cursor/plugins cursor-plugins && (cd cursor-plugins && git sparse-checkout set pstack)
git clone --depth 1 https://github.com/NVIDIA/auto-ontology
git clone --depth 1 https://github.com/caru-ini/stack-diagram
git clone --depth 1 https://github.com/cathrynlavery/diagram-design
git clone --depth 1 https://github.com/mattpocock/skills
git clone --depth 1 https://github.com/vercel-labs/agent-browser
cd ..
npx skills add vercel-labs/agent-browser -a claude-code -y
npm i -g agent-browser && agent-browser install
claude plugin marketplace add DietrichGebert/ponytail --scope project
claude plugin install ponytail@ponytail --scope project
# link skills: vendor/cursor-plugins/pstack/skills/*, vendor/skills/skills/engineering/* (minus tdd),
# vendor/diagram-design/skills/diagram-design, vendor/stack-diagram/skills/stack-diagram,
# vendor/auto-ontology/skills/* -> .claude/skills/
python ../Unishare_asc/tools/attach.py . --packs core,de,design
```

| Source | Used for |
|---|---|
| pstack (cursor/plugins) | `poteto-mode` worker contract, principles, `tdd`, `interrogate`, `arena`, `architect`, `unslop`, `technical-writing` |
| ponytail | Lazy-senior code style, `ponytail-review`, `ponytail-audit` |
| mattpocock/skills engineering | `codebase-design`, `domain-modeling`, `diagnosing-bugs`, `to-spec`, `to-tickets`, `implement`, `code-review`, `research` |
| diagram-design | Conceptual figures in the style of `docs/style/figure-style.md` |
| stack-diagram | The as-built stack diagram |
| agent-browser | Dataset discovery, docs research and demo capture |
| NVIDIA auto-ontology | Stretch S3: an ontology over the ingested table |
| Unishare_asc (core, de, design) | Role agents (data-architect, python-agent, pipeline-tester, ...) and DE skills |

Models: Opus 5.5 (builders), Fable 5.2 (conflict checker, chaos model checker), Sonnet 5.5 (data, docs,
diagrams, ledger), Gemini 4 Neon (independent reviewer).
