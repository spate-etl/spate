**A revocation no longer waits for a missing schema** (`spate-core`)

A pipeline thread that holds a batch because its deserializer is not ready, such as for an Avro schema the registry has not served, now gives the batch up when a revocation takes its partition. The batch is not acknowledged, so the partition's next owner reads it again, and records read from it before the hold can reach the sink twice. In previous versions the revocation waited until the schema arrived, for up to `checkpoint.drain_timeout` (25 seconds by default), and the source delivered no other event during that time.

A revocation that takes only other partitions of the thread still waits, because the thread keeps the held batch.
