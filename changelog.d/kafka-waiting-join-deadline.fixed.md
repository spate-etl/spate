**A restarted Kafka source waits for its group** (`spate-kafka`)

A Kafka source that has joined its group no longer fails at `startup_timeout` while it waits for its first partitions. It logs a `WARN` and waits until `assignment_timeout`, counted from the start. In previous versions a pipeline that was killed and restarted at once exited with `no partition assignment within 30s`, because the group kept the killed member's partitions until its session timed out, 45 seconds by default. A member that drained slowly before giving up its partitions caused the same exit.

A source that cannot reach the brokers still fails at `startup_timeout`. So does a source without a `group.instance.id` that names a missing topic.

A join that the group never completes now ends the run at `assignment_timeout`, `5m` by default. With `assignment_timeout: 0s` it does not end the run. Set `assignment_timeout` if a supervisor relies on the exit.
