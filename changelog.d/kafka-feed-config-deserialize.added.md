**`KafkaFeedConfig` implements `Deserialize` (`spate-kafka`)**

Code can now decode a `KafkaFeedConfig` from the keys under `feed.kafka`, as it can a `KafkaSourceConfig` or a `KafkaSinkConfig`. Decoding it directly does not read `feed.attempt_cap`, so the config holds the default of 10, and does not check the values. `KafkaFeedConfig::from_section` still does both. Pipeline files need no change.
