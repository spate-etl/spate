**`/metrics` describes the SQS feed's metrics** (`spate-sqs`)

`spate_sqs_feed_extensions_refused_total`, `spate_sqs_feed_fails_dropped_total` and `spate_sqs_feed_retries_total` now have a `# HELP` line on `/metrics`, with the same text as [the page of the feed](https://spate.kainth.dev/docs/user/connectors/feeds/sqs#metrics). Their names, types and labels are unchanged.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on one of these metrics.
