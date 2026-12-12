**Breaking:** **Instance metadata refusing credentials stops the SQS feed** (`spate-sqs`)

Instance metadata answering 403 to a credentials load is fatal in the SQS feed: connecting fails as refused, the kind of failure that starting again does not fix. Instance metadata gives this answer when it is turned off for the instance or does not allow the request. In previous versions connecting failed as unavailable, the kind of failure that may pass. Turn instance metadata on for the instance, or give the feed credentials from another source.

Once a load has succeeded, the AWS SDK answers a failed load with the last credentials instance metadata gave, so a refusal after startup does not stop the feed until those credentials expire. Instance metadata answering 401, which it gives to a session token that is no longer valid, and an instance role that does not trust EC2 are still retried.
