**Breaking:** **The Kafka encoder's message size limit is set with a `with_*` setter** (`spate-kafka`)

`KafkaEncoder::with_max_message_bytes` is a setter on an encoder from `new`. In previous versions it was a constructor.

To migrate, `KafkaEncoder::with_max_message_bytes(inner, n)` is `KafkaEncoder::new(inner).with_max_message_bytes(n)`.
