<!-- unishare: copy of design/RULES.md. Edit it in the layer, then run attach.py --sync-all. -->
# Unishare design

## Routing
| Work | Agent |
|---|---|
| UI, components, pages, accessibility | `ui-engineer` |
| Design review against taste and the slop budget | `design-reviewer` |
| Architecture, flow and process diagrams | `diagram-maker` |
| Animation, transitions, gestures | `motion-designer` |

## Skills: when to load
- Diagrams: `stack-diagram` (as-built architecture, every sprint), `diagram-design` (internal-process figures), `block-diagram`, `archify`, `archify-pr`, `hairline-create`, `hairline-adopt`, `whiteboard`.
- Taste: `design-taste-frontend`, `taste-keeper`, `learn-taste`, `emil-design-eng`, `unslop-design`.
- Build: `engineering-components`, `pick-ui-library`, `prototype`, `accessibility-engineering`.
- Motion: `motion-design`, `animate`, `choreograph`, `gestures`, `animation-vocabulary`, `animation-performance`, `find-animation-opportunities`, `improve-animations`, `review-animations`, `remove-animations`.
- Verify: `verify-ui`, `break-ui`, `first-five-minutes-audit`.

## Rules
- Taste comes from the project's taste file and its sources, not an agent's defaults.
- Build from the user's prototype components; reuse components, not prototype page shells.
- Each component and view is built, tested, reviewed and approved on its own dev-only lab route before pages compose it. A change request names one component and view; rerun only that.
- Light theme first, finished and approved; dark is the second pass.
- Slop budget: at most 2 tells from the slop list per page, no hard bans; the reviewer lists each tell used and why.
- One accent colour, 4-point spacing, one radius scale. Motion only for state and interaction; respect `prefers-reduced-motion`.
- Run `first-five-minutes-audit` before showing any page; score 14 or more.
- Diagrams use official logos and the project's own components; render to PNG and look at it before reporting.
- No UI claim without a real look: drive the real page in a headless browser. Committed regression specs are `@playwright/test` files.
- Check layouts at 390 px (no overflow) and for console errors.
- Real data and licensed, credited images; no placeholders or lorem.
- Seed and demo data stay small. Screenshots stay local and git-ignored unless the user asks for a curated set.
