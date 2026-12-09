**A Kafka feed keeps reading while one attempt partition cannot be read** (`spate-kafka`)

Once its 128-unit buffer is full, the Kafka feed parks the units whose attempt partition it cannot read. A parked unit keeps its offset unfinished and drops its body, so the units of the other attempt partitions keep reaching the reader. When the partition can be read again, a new refetch thread reads the parked units back from the work or retry topic on a client of its own, and they reach the reader with their attempt recorded once. In previous versions those units waited at the gate, and once they filled the buffer the feed paused every work partition until that attempt partition returned. The feed parks at most 65,536 units, and past that it pauses as before.

An attempt write that fails and waits to be sent again counts against a bound of its own, 128 writes, and no longer against the buffer.

A parked unit whose message retention deletes before the feed reads it back is never read. The feed logs a `warn` line and counts its offset in `spate_kafka_feed_offsets_skipped_total`.

The feed runs one more client, with `client.id` `spate-feed-refetch` unless the store's or the feed's `rdkafka` map sets one, and one more thread, `spate-kafka-feed-refetch`.
