**Breaking:** **The Kafka feed stops on a partition left off its leader** (`spate-kafka`)

`KafkaFeed` and `KafkaFeedPublisher` now stop with a fatal error when one of their clients keeps using a broker that does not lead a partition for longer than the new setting `misplaced_partition_timeout`, `60s` by default. The error names the client, the partition and both brokers. A partition leader move can leave librdkafka in this state, and the client never moves the partition back. In previous versions, the feed stopped reading the partition with no error, or sent a write to it again without end, and a publish failed as retryable each time.

The feed reads each partition's broker and leader from the statistics snapshots, and waits for three snapshots in a row that show it. A restart reads every unit since the last commit again, and a unit with a recorded attempt has used that attempt. The check is off when `statistics_interval` is `0s`. When an `rdkafka` map sets a non-empty `client.rack`, the check covers only the producer.

To keep the previous behavior, set `misplaced_partition_timeout: 0s` under `feed.kafka`. Set it too if the brokers send fetches to a follower without `client.rack`.
