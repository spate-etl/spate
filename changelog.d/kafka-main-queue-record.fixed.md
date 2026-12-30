**A Kafka partition added to a topic no longer stalls after a reassignment** (`spate-kafka`)

With `consumers` above 1, a source could be assigned a partition that was just added to the topic, and then assign it again before its client had the partition's metadata. The client then delivered the partition's records outside its queue. In previous versions the source moved the partition back to the record each time, so the partition made no progress. If that move failed, the source could skip the record and commit past it, and it logged `seek for main-queue rewind failed`. The source now reads the partition.

If the client still delivers a record outside its partition's queue, the source stops with a fatal error that contains `outside its lane` and names the partition and the offset. A restart resumes the partition from its committed offset.
