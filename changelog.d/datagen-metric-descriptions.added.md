**`/metrics` describes the Datagen source's metrics** (`spate-datagen`, `spate-core`)

Each `spate_datagen_source_*` metric now has a `# HELP` line on `/metrics`, with the same text as [the page of the source](https://spate.kainth.dev/docs/user/connectors/sources/datagen#metrics). Their names, types and labels are unchanged.

`spate_core::metrics::Partition` is now public. Use it as the `partition` label of a metric that your connector declares with `metric!`.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on one of these metrics.
