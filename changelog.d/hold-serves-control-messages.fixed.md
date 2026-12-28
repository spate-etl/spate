**A revocation of other partitions no longer waits for a missing schema** (`spate-core`)

A pipeline thread that holds a batch because its deserializer is not ready, such as for an Avro schema the registry has not served, now answers a revocation of its other partitions during the hold and keeps the batch. In previous versions the revocation waited until the schema arrived, for up to `checkpoint.drain_timeout` (25 seconds by default), and the source delivered no other event during that time.

Records from the thread's earlier batches now reach the sink and commit during the hold. In previous versions a partly filled chunk stayed in the thread until the hold ended.
