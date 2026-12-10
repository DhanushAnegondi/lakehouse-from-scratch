# Figure style: "editorial explainer"

All conceptual figures in this repo copy the visual language of Maarten Grootendorst's *A Visual Guide to Agent
Harnesses* (reference crops are in `docs/style-reference/`, which is git-ignored and never redistributed). We copy
the **style** only. Every figure's content is our own.

Exemption: the as-built stack diagram (`docs/figures/stack/architecture.png` and `architecture-dark.png`) does not
follow this file. PLAN.md T71 assigns it to the `stack-diagram` skill, and it keeps that skill's visual language: grid
background, rounded panels, icon tiles, the skill's palette and a 2x render at 2400 px. Everything below applies to the
conceptual figures.

Build with the `diagram-design` skill as hand-written SVG in HTML, render to PNG at 2x with agent-browser or
Playwright, then **look at the PNG** before it is used anywhere.

## Canvas

- Pure white `#FFFFFF` background, no grid, no shadows, no gradients, no rounded cards.
- Width 1456 px (2x of 728). Height fits the content. Generous outer margin of about 32 px.
- Flat 2D only. No 3D, no isometric, no icons except small brand marks when a tool is named.

## Type

| Role | Font | Size (2x) | Weight | Colour |
|---|---|---|---|---|
| Figure heading over a box ("Parent Agent") | Inter | 30 | 700 | `#000000` |
| Box label | Inter | 26 to 34 | 700 | `#000000` |
| Box sublabel (inside dark tabs) | Inter | 20 | 400 | `#DADADA` |
| Code chip, file name, command | JetBrains Mono | 22 to 24 | 700 | depends on chip |
| Inline annotation | Inter | 22 | 400, key word 700 | `#222222` |
| Caption under figure | Inter Italic | 22 | 400, key word 700 | `#555555` |
| De-emphasised heading | Inter | 28 | 700 | `#555555` |

## Shapes

- Boxes: square corners, **2.5 px solid black** stroke (`#000`). Inner nested boxes use 3 px `#333`.
- Dashed container ("plug in any LLM", "prompt"): 2 px black, dash `6 4`, white fill.
- Tab row: solid black rectangles `#000` with white bold text, butted under a box, 4 px gaps.
- Chips: small rectangles with 6 px radius (the only rounded shape), 2 px stroke.
- Terminal block: `#262626` fill, 12 px radius, three dots (`#F28B82`, `#FDD663`, `#A8DAB5`), mono text
  `#EDEDED`, highlighted errors `#F4B6B6`.
- Bracket `]` marks to group lines; brace-style dimension lines with end ticks for "used / unused".

## Fills (the only palette)

| Name | Hex | Used for |
|---|---|---|
| mint | `#EEF7EE` | Main system container (the "table", the "harness") |
| cream | `#F2EBDC` | Secondary or external container |
| lavender | `#DCDFF3` with text `#5B6BC0` | The focal engine (here: the commit protocol, or the reader) |
| mustard | `#F1CB7A` | Files and documents (`_last_checkpoint`, `N.json`) |
| red chip | `#C83E3E`, dashed `#5A1010` stroke, white mono text | Actions and calls (`put_if_absent()`, `add`, `remove`) |
| charcoal chip | `#333333`, white mono text | Shell commands (`$ make chaos`) |
| purple | `#A64BD0`, white text | The result that flows back (a summary, a winning commit) |
| grey blocks | `#666666` / white outlined | Bars in a "context" or log strip |
| light grey | `#F3F3F3` | De-emphasised panels |

## Arrows and lines

- 2.5 px solid black, filled triangular head, orthogonal elbows with a small radius.
- Dotted vertical connector, 2 px, dash `3 5`, starting from a small hollow circle on a box edge.
- Hand-drawn style curved arrow allowed once per figure, for a pointed annotation.
- Dashed vertical separators (2 px, dash `5 5`) between parallel columns.

## Writing

- Labels are nouns or literal code. Annotations are short, lowercase, and bold the one word that matters
  ("**never enters** parent").
- One italic caption per figure that states the takeaway: "same log + a different version = **a different table**".

## Figures to make (T70)

1. `commit-protocol`: two writers, the conflict check, `put_if_absent(N+1.json)`, 412 for the loser, rebase and retry.
2. `log-replay`: log strip `0..N` as blocks, fold into a file map, pinned version arrow.
3. `checkpoint`: checkpoint + tail vs full replay, with the dimension line "replay only the tail".
4. `conflict-matrix`: a table figure in the article's table style (thick border, bold header row).
5. `time-travel`: versions on a timeline, monotonic stamps, a clock going backward bumped to previous plus 1 ms.
6. `ingest-flow`: Wikimedia SSE to micro-batch to Parquet plus commit, with `txn(app, offset)` making restarts idempotent.
7. `vacuum`: live, tombstoned and orphan files, retention window, pinned reader.
