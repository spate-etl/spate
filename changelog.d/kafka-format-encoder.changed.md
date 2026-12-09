**Breaking:** **The Kafka sink writes any format through `KafkaFormatEncoder`** (`spate-kafka`)

`KafkaFormatEncoder` writes each message's payload with any `PayloadEncoder`, and keys it with `with_key_fn` over the record or `with_bytes_key_fn` over a record that is bytes. `KafkaSink::encoder(payload)` hands out a keyless one with the sink's `max_message_bytes` guard. `KafkaBytesEncoder` and `KafkaSink::encoder_bytes` are removed.

`KafkaMessage::payload_mut` returns `&mut BytesMut`, so a payload encoder writes into the message with no copy. `BytesMut` does not implement `io::Write`; wrap it in `spate_core::sink::PayloadWriter`.

`{:?}` of a `KafkaMessage`, and of the `KafkaEncoder` that holds one, shows the key and payload sizes and the header count, and no record bytes.

To migrate:

- `sink.encoder_bytes()` is `sink.encoder(BytesPassthrough)`.
- `KafkaBytesEncoder::new()` is `KafkaFormatEncoder::new(BytesPassthrough)`.
- `KafkaBytesEncoder::with_key_fn(f)`, a constructor in 0.5, is `KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(f)`.
- `serde_json::to_writer(msg.payload_mut(), &value)` is `serde_json::to_writer(PayloadWriter::new(msg.payload_mut()), &value)`.
