**Breaking:** **Kafka errors carry librdkafka's error as their source** (`spate-kafka`)

The source's `SourceError`, the sink's `SinkError`, and the feed's `FeedError` and `ConnectError` hold librdkafka's `KafkaError`, or its error code, in their `source()` chain. Their `reason()` says what failed, such as `consumer poll` or `sync commit`, followed by librdkafka's error callback text where the client gave one, such as a rejected login or a failed TLS handshake. In previous versions the reason also held the `KafkaError`'s text. Logs and the pipeline's failure reason print it after the reason, as `spate::error::chain` renders it. Code that read librdkafka's text from `reason()` or from `Display` reads it with `spate::error::chain` instead. The source is for logging, and its type can change when Spate updates its Kafka client.

The source's `no partition assignment` error carries the last consumer error as its source, and its reason ends with how long ago that error arrived. A start position that could not be settled, and a rebalance error that gave up every partition, count as the last consumer error.

A client configuration or creation error is never attached: librdkafka quotes the rejected value in it, so the reason keeps naming the key alone.
