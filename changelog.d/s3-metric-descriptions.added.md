**`/metrics` describes the S3 source's metrics** (`spate-object-store`)

Each of the 8 `spate_s3_source_*` metrics now has a `# HELP` line on `/metrics`, with the same text as [the page of the source](https://spate.kainth.dev/docs/user/connectors/sources/s3#metrics). Their names, types and labels are unchanged.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on one of these metrics.
