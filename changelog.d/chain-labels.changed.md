**Breaking:** **A chain takes its metric labels when it starts** (`spate-core`)

`chain` and `chain_owned` take the `pipeline` and `component` labels after the deserializer, as in `chain_owned::<Row, _>(deserializer, &ctx.pipeline, "main")`. Every chain registers its stage and deserializer metrics, so a record that a `Skip` policy drops is always counted. In previous versions only `ChainBuilder::with_metrics` registered them, and a chain built without it dropped a skipped record with only a rate-limited `WARN` log.

`ChainBuilder::with_metrics` is removed. To migrate, move its two arguments into the `chain` or `chain_owned` call. A chain that did not call `with_metrics` now publishes `spate_operator_*` and `spate_deser_*` series. Under `metrics: { exporter: none }` they record nothing.
