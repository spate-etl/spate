**`/metrics` describes the Kafka metrics** (`spate-kafka`)

Each `spate_kafka_source_*`, `spate_kafka_sink_*` and `spate_kafka_feed_*` metric now has a `# HELP` line on `/metrics`, with the same text as the pages of [the source](https://spate.kainth.dev/docs/user/connectors/sources/kafka#metrics), [the sink](https://spate.kainth.dev/docs/user/connectors/sinks/kafka#metrics) and [the feed](https://spate.kainth.dev/docs/user/connectors/feeds/kafka#metrics). Their names, types and labels are unchanged.

The pages of the sink and the feed said that `tx_messages_total` and `tx_message_bytes_total` count messages that the brokers confirmed. They count messages that the producer put in a request, before it sends the request.

A recorder that stores units, such as `metrics_cloudwatch_embedded`, loses a unit that your program set on one of these metrics.
