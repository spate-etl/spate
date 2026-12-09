**Breaking:** **`KafkaSource::new` validates its config** (`spate-kafka`)

`KafkaSource::new` returns `Result<KafkaSource, ConfigError>` and refuses what `KafkaSourceConfig::validate` and `KafkaStoreConfig::validate` refuse, including a TLS or SASL passthrough on a build without the `tls` feature. In previous versions it returned the source, and an invalid config was refused only when the pipeline opened the source, as a fatal error whose reason held the config error's text. `KafkaSource::from_component_config` already refused an invalid config when it built the source.
