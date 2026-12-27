**A long unit id is cut in the Kafka feed's log lines** (`spate-kafka`)

The Kafka feed's log lines for a retried or dead-lettered unit now print at most the first 1,024 characters of the unit's id, followed by `…` when the id is longer. The id is the message's key. In previous versions these lines printed the whole key, so a very long key wrote a very long log line. The copies on the retry and dead-letter topics still carry the whole key.
