**The SQS feed's client retries sooner and charges most retries more of its per-region quota** (`spate-sqs`)

The SQS feed now builds on the AWS SDK's current retry behavior. Inside one call, a retry after an error other than throttling waits up to 50 milliseconds at first. In previous versions it waited up to 1 second. Retries after throttling still start at up to 1 second.

The SDK's retries draw on a quota that every SQS client in the process shares for one region. A retry after an error other than throttling now costs more of it, and a retry after throttling costs the same. Under a burst of failures the SDK stops retrying sooner and hands the error to the feed, which retries the call itself. `spate_sqs_feed_retries_total` can read higher than before for the same failures. A receive that fails this way returns only after the wait its retry would have taken.

An `x-amz-retry-after` header from SQS is now followed for at most 5 seconds beyond the SDK's own wait. In previous versions it was followed for up to 20 seconds.

The feed's timeouts, the number of attempts per call and the new connection after a 5xx answer are unchanged.
