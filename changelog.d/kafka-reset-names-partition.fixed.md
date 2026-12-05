**The Kafka source's fatal error for an offset reset under `auto.offset.reset: error` names the partition** (`spate-kafka`)

A partition whose committed offset is past the log end, or below its start, or missing, fails the run with an error that names the partition, such as `partition 0 poll: …`. In previous versions a reset librdkafka reported while the source was still accepting the assignment arrived as `consumer poll: …` without the partition. The run stopped with a fatal error in both cases, and the error class is unchanged.
