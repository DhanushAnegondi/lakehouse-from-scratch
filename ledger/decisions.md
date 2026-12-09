# Decisions

Every decision, newest on top. Format: id, date, context, options, pick, why, reversible?, decided by.

## D-012 (2026-12-09) CI runs the same `make up` / `make it` as local
- Pick: CI starts MinIO through docker compose with `--wait` instead of a raw `docker run`. Ruff and mypy run as
  local `uv run` hooks, so there is one tool version (from `uv.lock`). Actions are pinned to commit SHAs, and
  the workflow has `permissions: {}`.
- Why: One image pin, and CI runs exactly what a developer runs. Decided by: cicd-engineer (T02), accepted by main.

## D-011 (2026-12-09) MinIO image: `pgsty/minio` fork, pinned by tag and digest
- Context: Official `minio/minio` and `quay.io/minio/minio` images are withdrawn, and the community repo is archived (E-002).
- Options: pgsty/minio fork; build MinIO from source; switch to another S3 API (SeaweedFS, Garage).
- Pick: pgsty/minio `RELEASE.2026-08-04T00-00-00Z@sha256:b6bf...2372`. It is MinIO's own build, and a digest
  pin blocks tag swaps (supply chain).
- Why: The premise test proves it returns 412 on `If-None-Match: *`, which is the one feature the design needs.
- Reversible: yes. The adapter is plain S3, so any S3 API that passes `tests/integration/test_minio_conditional_put.py` works.

## D-010 (2026-12-09) Data source confirmed: Wikimedia `recentchange` (T04)
- Options scored in `docs/data-source.md`: Wikimedia SSE, USGS earthquakes (runner-up, too low volume), OpenSky
  (no unique event id), Open-Meteo (grids, not events).
- Pick: Wikimedia. 300-event fixture; `user` pseudonymised to `user_hash` (sha256, 12 hex chars); comments dropped.
- Dedupe key: `meta.id`, because SSE resume after `Last-Event-ID` can re-deliver events (docs/sources/wikimedia-eventstreams.md).

## D-009 (2026-12-09) Timestamp time travel resolution rule (Delta docs are silent)
- Rule: `as_of=t` resolves to the latest version with commit timestamp <= t. A t before version 0 raises an error.
  A t after the latest commit resolves to the latest.
- Why: The Delta docs do not define between or after cases (T03 unverified list). We define the rule and test it.

## D-008 (2026-12-09) Review lane model
- Context: The user asked for "the neon model" as reviewer or second opinion.
- Options: Gemini 4 Neon via Antigravity `delegate_task`; "Orchestrator (Neon)".
- Pick: `gemini-4-neon` at thought_level high, as a reviewer only. It never builds.
- Why: A different vendor reviews without being anchored on the builder's reading (pstack panel rule).
- Reversible: yes. Decided by: main session.

## D-007 (2026-12-09) mattpocock `tdd` skipped; pstack `tdd` kept
- Context: Both packs ship a skill named `tdd`, and two skills cannot share a name.
- Pick: pstack's `tdd`, because the user required pstack. mattpocock's version stays readable at
  `vendor/skills/skills/engineering/tdd/SKILL.md`.
- Reversible: yes. Decided by: main session.

## D-006 (2026-12-09) Vendor clones are local, not committed
- Context: The user asked for every repo inside the project folder, and the GitHub repo must hold working code only.
- Pick: Clone into `vendor/` (git-ignored) and link skills into `.claude/skills` (links git-ignored).
  `docs/tooling.md` lists every source and how to reinstall it.
- Why: Committing 170 MB of other people's code adds no value and muddies licensing.
- Reversible: yes. Decided by: main session.

## D-005 (2026-12-09) README template
- Context: The user asked for a README like their "pipeline patterns project". No repo with that exact name
  exists on their GitHub or disk.
- Pick: The System-Design-DE README plus case-study format (demo GIF, captured proof, "why it can be trusted",
  run, tests, layout).
- Reversible: yes. **Waiting on the user** to confirm the template.

## D-004 (2026-12-09) Data source: Wikimedia EventStreams `recentchange`
- Options: Wikimedia SSE; NYC TLC trip Parquet; USGS earthquakes feed; APIs from public-apis.
- Pick: Wikimedia SSE, with a recorded fixture for CI.
- Why: Real streaming volume, event time, stable ids, natural partitions, and replay via `since`. That replay
  exercises the `txn` idempotency path, which batch files would not. Confirmed or overturned by T04.
- Reversible: yes. Decided by: main session, pending T04.

## D-003 (2026-12-09) Commit primitive: put-if-absent; catalog CAS is a stretch goal
- Source: the de-01 spec decision "conditional put by default, catalog CAS as pluggable backend".
- Why: No extra service, one writer per version, and the `ObjectStore` seam keeps CAS possible later.
- Reversible: yes (behind the seam).

## D-002 (2026-12-09) Metadata layout: JSON per commit plus Parquet checkpoints
- Source: the de-01 spec. JSON is debuggable with `cat`; the manifest tree is the documented scale-out path.
- Reversible: no once tables exist (one-way door), so it gets ADR-001 in M1.

## D-001 (2026-12-09) Scope cut ("100x simple")
- Pick: one package, about 8 modules, three store adapters, one source, two jobs, docker compose with MinIO only.
  AWS and Terraform become stretch goals.
- Why: The user asked for simple, effective and production-type. Every spec invariant is kept; extra services are dropped.
