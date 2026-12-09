**Breaking:** **The Kafka feed builds from a public `KafkaFeedConfig`** (`spate-kafka`)

`KafkaFeed::connect` and `KafkaFeedPublisher::connect` take a `KafkaFeedConfig` in place of the `feed:` section, beside the `KafkaStoreConfig` that holds the connection. Code that passed the section calls `KafkaFeed::from_section(&section, io)` or `KafkaFeedPublisher::from_section(&section, io)` instead. Code that builds its pipeline without a file starts from `KafkaFeedConfig::new(group_id, topic, retry_topic, dead_letter_topic, attempt_topic)` and sets the public fields it needs, `attempt_cap` among them. Both `connect`s run `KafkaFeedConfig::validate` before they create a client, and refuse each value it refuses as a configuration error.

`KafkaFeedConfig` is exported at the crate root and is `#[non_exhaustive]`, so code outside the crate builds it through `new` or `from_section`. The YAML keys and their defaults are unchanged, apart from `brokers`, which the `kafka` store holds.
