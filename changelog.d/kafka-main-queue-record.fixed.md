**A Kafka record that the client delivers in the wrong place stops the pipeline** (`spate-kafka`)

The Kafka source stops with a fatal error when the client delivers a record outside its partition's queue. The error names the partition and the offset, and a restart resumes the partition from its committed offset. In previous versions the source moved the partition back to the record and continued. If that move failed, the source skipped the record and committed past it, and logged `seek for main-queue rewind failed`.

No known case makes the client deliver a record this way, so this change needs no action.
