**The SQS feed refreshes AWS credentials minutes before they expire** (`spate-sqs`)

The feed now loads new credentials from 15 minutes before the ones in use expire. It starts from 5 minutes before for credentials loaded with 20 minutes or less left, and from an hour before for credentials loaded with 90 minutes or more. A short outage of STS, SSO or instance metadata in that time fails no call. In previous versions the feed loaded them 10 seconds before the expiry. Credentials from a `credential_process` are still loaded 10 seconds before.

- When refreshes keep failing, calls fail from 90 seconds before the expiry, with the cause of the failed load. A role that STS refuses while the feed runs stops the pipeline at that point.
- A refresh that takes longer than half a second no longer holds up a call while the credentials in use have more than 90 seconds left. The AWS SDK logs `Credential refresh failed` for it, with `the credentials are still loading after 500ms`.
- When SQS answers `ExpiredToken` to credentials that have not reached their expiry, the call is sent again with new ones. The answer still stops the pipeline on a publish, which makes one attempt, and when a refresh failed or took longer than half a second shortly before.
- A provider that returns credentials past their expiry is a failed load, which the feed retries. During an outage of instance metadata the feed no longer signs with credentials past their expiry. A host whose clock runs ahead by more than the credentials' lifetime can no longer run the feed.
- An SSO login that has ended fails with `the SSO token has expired`, and the feed no longer sends the expired token to SSO.

A call that fails for lack of credentials in those last 90 seconds, or after the expiry, reads `non-recoverable identity resolution error: a non-recoverable error occurred while loading credentials: <cause>`, including when the feed retries it. In previous versions it read `an error occurred while loading credentials: <cause>`.

If a host's clock runs ahead, correct it before upgrading.
