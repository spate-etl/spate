**Breaking:** **Kafka topic names the brokers refuse fail at load** (`spate-kafka`)

Loading a Kafka source, sink or feed refuses a topic name that Apache Kafka and Redpanda refuse: a name of more than 249 characters, the names `.` and `..`, and a name holding a character other than an ASCII letter, a digit, `.`, `_` or `-`. In previous versions such a name loaded, and the sink checked only librdkafka's 512-byte limit. A config with such a name never delivered a record, and now fails at load with the topic key in its error.

A sink or feed write the broker refuses as an invalid topic now fails as fatal, and the sink's error names its `topic` field. In previous versions the sink retried such a write until the drain deadline, and the feed sent it again.
