**`/metrics` describes every framework metric** (`spate-core`)

Each `spate_*` metric of the framework now has a `# HELP` line on `/metrics`, with the same text as [the metrics reference](https://spate.kainth.dev/docs/user/reference/metrics). Names, types and labels are unchanged. The metrics that a connector or your own code registers through a `Meter` have no `HELP` line yet.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on a framework metric. Spate describes the metric with no unit, and the recorder then clears the stored one.
