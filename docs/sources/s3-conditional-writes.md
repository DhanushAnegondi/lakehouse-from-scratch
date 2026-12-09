# S3 conditional writes: PutObject If-None-Match "*"

- Source A: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html (S3 User Guide, "latest")
- Source B: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html (S3 API Reference, "latest")
- Source C: https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html (S3 User Guide, consistency)
- Retrieved: 2026-12-09 (AWS pages show no version number; "latest")

## Quotes

Source A, success and 412:
> "If there's no existing object with the same key name in the bucket, the write operation succeeds, resulting in a 200 OK response. If there's an existing object, the write operation fails, resulting in a 412 Precondition Failed response."

Source A, concurrent writers and 409:
> "If multiple conditional writes or copies occur for the same object name, the first write operation to finish succeeds. Amazon S3 then fails subsequent writes with a 412 Precondition Failed response."

Source B (PutObject API), exact 409 name and retry advice:
> "If a conflicting operation occurs during the upload S3 returns a 409 ConditionalRequestConflict response. On a 409 failure you should retry the upload."

Source A, the 409 trigger is a racing delete:
> "You can also receive a 409 Conflict response in the case of concurrent requests if a delete request to an object succeeds before a conditional write operation on that object completes."

Source C, consistency (general S3 model, not specific to conditional writes):
> "Amazon S3 provides strong read-after-write consistency for PUT and DELETE requests of objects in your Amazon S3 bucket in all AWS Regions."

## Findings
- 412 PreconditionFailed: key already exists (with versioning, current version exists and is not a delete marker).
- 409 ConditionalRequestConflict: a conflicting operation was in flight, named exactly `ConditionalRequestConflict` on the PutObject API page. The user guide says 409 Conflict arises when a concurrent delete succeeds first. Retry the upload.
- Among racing If-None-Match writers on one key, the first to finish wins; the rest get 412.
- Value must be `*`. Not supported for directory buckets (API page: "This functionality is not supported for directory buckets").
- Strongly consistent: S3 documents strong read-after-write consistency generally. No page I read states "conditional writes are strongly consistent" in those words; that conclusion is inferred. Treat as unverified wording.

## What lakelog does with this
Commit = PutObject of `_log/<20-digit version>.json` with `If-None-Match: *`. 412 means another writer took that version: reload the log, run conflict checks, retry at the next version. 409 means retry the same PutObject (it is not a lost race by itself; re-check with HEAD or retry, the retry will return 412 if the key now exists). Keep the commit object small (single PutObject, not multipart) so the atomic path is the simple one.
