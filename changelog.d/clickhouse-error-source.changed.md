**Breaking:** **ClickHouse sink errors carry the client's error as their source** (`spate-clickhouse`)

A `SinkError` from a failed insert or probe now holds the ClickHouse client's error as its `source()`, and its `reason()` says what the sink was doing: `inserting a batch` or `probing the replica`. In previous versions the reason held the client's text. `SchemaError::Fetch`, `SchemaError::Settings` and `DistributedCheckError::Fetch` replace their `reason` field with a `source` field holding the client's error, or the `startup_timeout` bound that passed. Their `Display` names the check and the replica. Logs and the error `connect` returns print the client's text after it, as `spate::error::chain` renders it. The source is for logging, and its type can change when Spate updates its ClickHouse client.

For a certificate from an unknown issuer, the reason or the check's `Display` ends with the hint to add the issuing CA, and the TLS error follows in the source.
