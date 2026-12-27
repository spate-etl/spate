**A store that throttles for a few seconds no longer fails the S3 lister** (`spate-object-store`)

The S3 lister now tries each listing page up to eight times, with the same waits as an object read. It does the same for each step at the job location: the fingerprint, the checkpoint and the end marker. This covers throttling, a lost connection and every other error the lister does not treat as a refusal. In previous versions the run failed once the S3 client's own retries were spent, which took about three seconds against a store that refused every request. On the in-process feed that failed the whole pipeline run.

- A page is asked for again with the same continuation token, so the listing does not start over.
- Each failed attempt but the last logs a WARN, and the final error gives the number of attempts.
- A `401` or `403`, a listing answered `404`, and a TLS rejection still fail the run at once.
- A run now takes longer to fail: about 40 seconds against a store that refuses every request, and about 24 minutes for one request against a store that never answers. Check a deadline set around the run, such as a Kubernetes Job's `activeDeadlineSeconds`.
