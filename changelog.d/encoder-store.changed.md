**A sink's `encoder:` block may name a store** (`spate-core`)

`store: <name>` may sit beside the format key of a sink's `encoder:` block, as it does on the `deserializer:` section. The named store is attached to the block, counts as used, and a name no `stores:` entry declares fails at load at `sink.encoder.store` or `sinks.<name>.encoder.store`. A format reads the store with `ComponentConfig::store_of`. The JSON, CSV and TSV formats read none and refuse it. In previous versions a `store` key on the block failed at load with "found 2 keys", and `PipelineConfig::validate` refused a store named on the block in code with "this section takes no `store`".

`store` beside the format key is now a store name, so an `encoder:` block whose only key is a format kind named `store` fails at load with "encoder: the block names no format". In previous versions it loaded. A block with no key, or with two format keys, now fails with "encoder: the block names no format" or "encoder: the block must name exactly one format beside `store`", in place of the single-key mapping error.

If a format of your own has the kind `store`, rename the kind.
