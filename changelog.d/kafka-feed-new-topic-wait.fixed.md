**The Kafka feed waits for a topic that was just created** (`spate-kafka`)

The Kafka feed and its publisher no longer fail to connect when a broker has not learned of a new topic yet. Each broker in a cluster learns of a topic on its own, so a job that created its topics and started at once could fail with `does not exist; the feed never creates a topic`. Connecting now reads the topic again for up to 5 seconds, and logs one `INFO` line when it starts to wait.

A topic that is missing still fails with the same error, 5 seconds later than before. So does a user without the `DescribeConfigs` permission, because the Kafka client reports both cases the same way.
