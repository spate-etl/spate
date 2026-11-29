**Breaking:** **Kafka encoder limits and keys are set with `with_*` setters** (`spate-kafka`)

`KafkaEncoder::with_max_message_bytes`, `KafkaBytesEncoder::with_key_fn` and `KafkaJsonEncoder::with_key_fn` are setters on an encoder from `new`. In previous versions each was a constructor. The setters chain in any order, so `with_simd_json` holds when `with_key_fn` follows it.

To migrate:

- `KafkaEncoder::with_max_message_bytes(inner, n)` is `KafkaEncoder::new(inner).with_max_message_bytes(n)`.
- `KafkaBytesEncoder::with_key_fn(f)` is `KafkaBytesEncoder::new().with_key_fn(f)`.
- `KafkaJsonEncoder::with_key_fn(f)` is `KafkaJsonEncoder::new().with_key_fn(f)`.
