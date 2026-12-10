**Breaking:** **The `deserializer:` section may name a store** (`spate-core`)

`store: <name>` may sit beside the format key of the `deserializer:` section, as it does on `source`, a sink section and `feed`. The named store is attached to the section, counts as used, and a name no `stores:` entry declares fails at load at `deserializer.store`. A format that reads a remote system reads the store with `ComponentConfig::store_of`. The Avro format reads a `schema_registry` store in mode `confluent` and refuses a store in the others. The JSON, CSV and TSV formats read none and refuse it.

`store` beside the format key is now a store name, so a deserializer whose only key is a kind named `store` fails at load with "`deserializer:` names no format". In previous versions it loaded. Rename the format kind. A store named on the deserializer in code with `with_store_name` is no longer refused by `PipelineConfig::validate`.
