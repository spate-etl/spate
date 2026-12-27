**Breaking:** **A sink's readiness probe names the replica that failed, and ends each replica's probe at 10 seconds** (`spate-core`, `spate-clickhouse`, `spate-kafka`, `spate-test`)

A probe built by `spate_core::sink::endpoint_probe`, which the ClickHouse and capture sinks use, and the Kafka sink's probe now name the shard and the replica in their error. When a shard has no replica that answers, the probe fails with the error of the shard's last replica to fail, which keeps its class and reads `shard <n> has no replica that answers; replica <label>: <reason>`. A replica with no answer within 10 seconds of its own start counts as failed, with the reason `did not answer within 10s` and class `Retryable`. The label is the one the sink's per-replica metrics use: the redacted URL for ClickHouse, `<brokers>/<topic>` for Kafka. In previous versions the `sink probe failed` warning named no replica, and a replica that never answered held the probe.

`endpoint_probe` takes the replica labels as a third argument, in the same `[shard][replica]` shape as the endpoints, and panics when the shapes differ. The bound is `spate_core::sink::REPLICA_PROBE_TIMEOUT`. The probe must run on a tokio runtime with its timer enabled.

A Kafka store now refuses a `brokers` entry with userinfo, such as `user:secret@host:9092`, at load. librdkafka does not read userinfo there, and the label would print it.

To migrate:

- In a call to `endpoint_probe`, pass the labels the sink gives `SinkParts::with_replica_labels`, or `spate_core::sink::default_replica_labels` for a sink that sets none.
- If a Kafka `brokers` entry holds a login, set it as `sasl.username` and `sasl.password` in `rdkafka`.
