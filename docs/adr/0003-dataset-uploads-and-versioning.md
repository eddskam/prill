# 3. Streamed dataset uploads and append-only versions

**Status:** Accepted (Day 2)

## Upload path
Browser → BFF (multipart) → Catalog (gRPC client-streaming) → object store +
Postgres. The BFF forwards chunks as they arrive and never buffers a whole
file. The stream protocol is `header`, then `chunk*`, then
`finish{total_bytes}`; a stream that ends without `finish`, or whose byte
count doesn't match, is rejected, so a dropped connection can never commit a
truncated dataset. Limit: 50 MiB, enforced in both services.

The Catalog writes the original file to the object store first and the
database rows second, in one transaction. If the transaction fails, the blob
is deleted. The worst case is an unreferenced blob, never a version row
pointing at a missing file.

*Rejected for now:* presigned direct-to-bucket uploads. That design scales
better but needs the object store reachable from browsers (CORS, public
endpoint). It's revisited for the hosted deployment.

## Versioning
Two tables per concept: a mutable head (`datasets`, `evals`: name,
description, `latest_version`) and immutable version rows
(`dataset_versions`, `eval_versions`). A new version claims its number with
`UPDATE ... SET latest_version = latest_version + 1 RETURNING`, whose row lock
serialises concurrent uploads (covered by a test with 8 parallel uploads). An
eval version points at an exact dataset version, so a run can always be
reproduced.
