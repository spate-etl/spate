**Breaking:** **SSO refusing a profile's role stops the SQS feed** (`spate-sqs`)

SSO answering 403 to the role an AWS profile names is fatal in the SQS feed: connecting fails as refused, and after startup the feed returns the error to every call and the pipeline stops. SSO gives this answer when the login holds no permission set for the profile's `sso_role_name` and `sso_account_id`. In previous versions the feed retried such a load on every call. Assign the permission set or correct the profile, and restart the pipeline.

These credential failures are still retried: SSO answering 401, which it gives to an expired or revoked login; an SSO login that has expired and cannot be refreshed; a `credential_process` that fails or prints output the SDK cannot read; and a refusal from the container credentials endpoint or from instance metadata.
