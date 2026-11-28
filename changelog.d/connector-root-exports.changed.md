**Breaking:** **Every connector type is reached from its crate root, and spate-datagen's Avro feature is named after its dependency** (`spate-kafka`, `spate-clickhouse`, `spate-datagen`, `spate`)

The modules `spate_kafka::sink`, `spate_kafka::feed`, `spate_clickhouse::config`, `spate_clickhouse::router` and `spate_datagen::storefront` are no longer public. Every type they held is exported from its crate root. Change an import such as `spate_kafka::feed::KafkaFeed` to `spate_kafka::KafkaFeed`, or `spate::kafka::sink::KafkaBytesEncoder` to `spate::kafka::KafkaBytesEncoder`. The types that were reachable only through those modules are now at the root: `KafkaFeed`, `KafkaFeedPublisher`, `KafkaCompression`, `KafkaEndpoint`, `KeyFn`, `BytesKeyFn` and `ClickHouseShardSection`.

spate-datagen's `avro` feature is renamed `apache-avro`, and the `datagen-avro` feature of the `spate` facade is renamed `datagen-apache-avro`. Avro payloads still need `encoding: avro` in the source's config.
