**A failed sink write is logged with the sink, the shard and the replica's label** (`spate-core`)

The `sink write failed` warning now carries the fields `sink`, `shard` and `replica`, where `replica` is the replica's label, such as its redacted URL for ClickHouse. The readiness probe's warnings and the `replica` label on the sink's metrics name a replica the same way. In previous versions the warning carried only the replica's index within its shard, so on a sink with several shards it did not say which replica failed. In JSON logs, `replica` on this line is now a string and was a number.

The sink's other log lines about a shard, such as `all replicas quarantined; sink is back-pressuring the source` and `abandoning sink batch; data will replay after restart`, now carry both `sink` and `shard`. The warning about an unbounded retry and the error for a sink drain that panicked now carry `sink`.

A label given to `SinkParts::with_replica_labels` now reaches the log on every failed write, so a custom sink must keep credentials out of it.
