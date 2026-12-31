**`/metrics` describes every framework metric** (`spate-core`)

Each `spate_*` metric of the framework now has a `# HELP` line on `/metrics`, with the same text as [the metrics reference](https://spate.kainth.dev/docs/user/reference/metrics). Names, types and labels are unchanged. The metrics that a connector or your own code registers through a `Meter` have no `HELP` line yet.
