**Breaking:** **The sink encoder trait is named `ChunkEncoder`** (`spate-core`)

`spate_core::sink::RowEncoder` is renamed `ChunkEncoder`. Its methods and their contract are unchanged: `encode`, `buffered_bytes` and `finish_chunk`. A custom sink renames its `impl` and its imports; nothing else in its code changes. The name says where the bytes go: a chunk encoder appends each record to the chunk that shard workers batch and write, and a `PayloadEncoder` writes one message body. Encoders that ship with Spate keep their names, such as `ClickHouseFormatEncoder` and `KafkaEncoder`.
