**Breaking:** **The Kafka sink ends the run on a partition left off its leader** (`spate-kafka`)

`KafkaSink` now ends the run as failed when its producer keeps writing to a partition through a broker that does not lead it for longer than the new setting `misplaced_partition_timeout`, `60s` by default. The error names the partition and both brokers. A partition leader move can leave librdkafka in this state, and the client never moves the partition back. In previous versions, the sink sent the batch again without end, and its records stayed unacknowledged until the process was restarted.

The sink reads each partition's broker and leader from the statistics snapshots, and waits for three snapshots in a row that show it. A restart connects to the leader and reads every record since the last commit again. The check is off when `statistics_interval` is `0s`, and startup then logs a warning while `misplaced_partition_timeout` is above zero.

To keep the previous behavior, set `misplaced_partition_timeout: 0s` under `sink.kafka`.
