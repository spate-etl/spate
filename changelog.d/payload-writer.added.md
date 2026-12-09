**`PayloadWriter` lets a serializer write into an encoder's buffer** (`spate-core`)

`sink::PayloadWriter` is an `io::Write` that appends to the `BytesMut` a `PayloadEncoder` or `ChunkEncoder` writes into, for a serializer such as `serde_json::to_writer`. Every write appends the whole slice and succeeds.
