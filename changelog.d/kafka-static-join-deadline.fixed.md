**A new static Kafka member waits for its group** (`spate-kafka`)

A Kafka source with a `group.instance.id` that is new to its group no longer fails at `startup_timeout` while the group waits for other consumers to give up their partitions. Shortly before `startup_timeout`, the source asks the group coordinator whether the group holds its join. If it does, the source logs a `WARN` and waits until `assignment_timeout`, counted from the start. In previous versions the pipeline exited with `no partition assignment within 30s`, for example when it replaced a killed consumer under a new identity.

A source that the group refuses still fails at `startup_timeout`. So does a source that cannot reach the brokers, or that names a missing topic.

A static join that the group never completes now ends the run at `assignment_timeout`, `5m` by default. With `assignment_timeout: 0s` it does not end the run. Set `assignment_timeout` if a supervisor relies on the exit.
