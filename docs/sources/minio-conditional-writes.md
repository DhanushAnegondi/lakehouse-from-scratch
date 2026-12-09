# MinIO conditional writes (If-None-Match on PutObject)

- Sources:
  - https://min.io/docs/minio/linux/reference/s3-api-compatibility.html (MinIO AIStor documentation, "Conditional headers")
  - https://github.com/minio/minio/pull/19682 (project PR "support ETag value to be '*'", merged 2024-05-07)
  - https://github.com/minio/minio/issues/20346 (issue and maintainer replies, Aug 2024)
  - https://github.com/minio/minio/issues/21526 (issue, Aug-Sep 2025)
  - https://github.com/minio/minio/blob/master/README.md
- Retrieved: 2026-12-09 (docs page has no version number; GitHub API checks done on the same day)

## Quotes
Docs page:
> "MinIO AIStor supports conditional operations using the following HTTP headers:"

(The table that follows lists `If-None-Match` as supported for GetObject, HeadObject, PutObject, CopyObject, CreateMultipartUpload.)

PR 19682 body:
> "This supports '*' as per behavior to comply with AWS S3 behavior for"

(then lists `If-Match: *` and `If-None-Match: *`.)

Repo README banner:
> "THIS REPOSITORY IS NO LONGER MAINTAINED."

## Findings
- The If-None-Match "*" wildcard was added by PR 19682, merged 2024-05-07T00:08Z. The GitHub compare API shows tag `RELEASE.2024-05-07T06-41-25Z` contains that commit and `RELEASE.2024-05-01T01-11-10Z` does not. So the first community release with `*` is `RELEASE.2024-05-07T06-41-25Z`. This release mapping is derived from the compare API, not stated in a changelog.
- Before that, MinIO expected an exact ETag in If-None-Match (stated in issue 20346). Older Go client versions (before minio-go v7.0.72) sent the header quoted (`"*"`), which broke it. This is a client caveat, from the maintainer thread in issue 20346.
- If-Match on a non-existent key succeeded in an Aug 2025 report (issue 21526, fixed by PR 21550, closed 2025-09-06); If-None-Match "*" semantics were not the subject.
- The `minio/minio` community repo is archived (GitHub API `archived: true`, last push 2026-04-24) and its README says it is no longer maintained. Use a pinned image of a 2024-05-07 or later release.
- Unverified: the official docs page I found describes AIStor, not the community edition, and gives no release number or 412 wording for the community edition. I did not run a MinIO container. Checked: the min.io docs page above, docs.min.io/community landing page (reachable, no conditional-write detail), the GitHub issues and PR above.

## What lakelog does with this
Local dev uses MinIO with the same commit call as S3. Pin an image at or after RELEASE.2024-05-07T06-41-25Z and use a recent client library that sends `If-None-Match: *` unquoted. A first task is a contract test: two concurrent PutObject calls on one key, exactly one 200 and one 412 (verified by running it, not assumed). Because the community repo is unmaintained, record the pinned image tag in the ledger.
