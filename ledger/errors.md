# Errors

Every error hit while building. Newest on top. Format: symptom, root cause, fix, the check that now catches it.

## E-005 (2026-12-09) Cannot create the GitHub repo from this session
- Symptom: `gh repo create` -> `does not have the correct permissions to execute CreateRepository`.
- Root cause: The session token is a GitHub App user token (`ghu_`) without repo-creation scope.
- Fix: The user created the empty public repo.
- Follow-up: `git push` -> 403, although `permissions.push` is true. Root cause: a GitHub App user token can write only to
  repos in the App's installation; the new repo is not in it. **Waiting on the user** to add the repo to the App's
  repository access. Commits stay local and green until then.

## E-004 (2026-12-09) `uvx` not on PATH with uv 0.12.0
- Fix: use `uv tool run`. Check: none needed; noted for agents.

## E-003 (2026-12-09) Parallel agent's file broke `make check`
- Symptom: `ruff format --check` failed on `scripts/capture_fixture.py`, written by T04 in parallel with T02.
- Root cause: The file was written before the formatter gate existed, and two agents had overlapping write paths.
- Fix: `ruff format`. Check: the pre-commit hook and CI `make check` now block unformatted files.
- Lesson: L-001.

## E-002 (2026-12-09) Official MinIO images cannot be pulled
- Symptom: `docker pull minio/minio` -> `denied`; `quay.io/minio/minio` -> `no such manifest`.
- Root cause: The MinIO community project is archived and its images are withdrawn (docs/sources/minio-conditional-writes.md).
- Fix: `pgsty/minio` pinned by digest (D-011). Check: `make up` fails loudly if the image disappears, and the premise test asserts the 412.

## E-001 (2026-12-09) `diagram-design`, `stack-diagram`, `prototype`, `blast-radius` reported as "kept project copy"
- Symptom: Unishare attach skipped 4 of its own skills.
- Root cause: Fresh upstream clones were linked first under the same names. Attach never replaces a project skill (by design).
- Fix: None needed. The fresh upstream versions are intended.
- Check: `tools/attach.py` prints every skip; this is recorded here.
