**Breaking:** **JSON encoding moves from the Kafka sink to the JSON format** (`spate-json`, `spate-kafka`, `spate`)

`JsonFormat::encoder` hands out a `JsonEncoder`, which writes each record as one JSON document. It is a `PayloadEncoder`, so any message sink takes it, and the sink adds the key and headers. It writes with `serde_json`, or with `simd-json` from a format that called `with_simd_json`. `KafkaJsonEncoder`, `KafkaSink::encoder_json`, the `json-simd` feature of `spate-kafka` and the `kafka-json-simd` feature of the `spate` facade are removed.

`encoder` returns a `Result`. It refuses `on_error` set to `fail` and `reject_duplicate_keys` set to `true`, which only reading uses, with an error at `<path>.on_error` or `<path>.reject_duplicate_keys`. A pipeline that reads JSON with either key set and also writes JSON builds a second `JsonFormat` for writing.

To migrate, with `json` a `JsonFormat`:

- `sink.encoder_json::<F>()` is `sink.encoder(json.encoder::<F>()?)`.
- `KafkaJsonEncoder::new()` is `KafkaFormatEncoder::new(json.encoder::<F>()?)`.
- `KafkaJsonEncoder::with_key_fn(f)`, a constructor in 0.5, is `KafkaFormatEncoder::new(json.encoder::<F>()?).with_key_fn(f)`.
- `KafkaJsonEncoder::new().with_simd_json()` is an encoder from `JsonFormat::default().with_simd_json()`.
- The `json-simd` feature of `spate-kafka` is the `simd-json` feature of `spate-json`. The `kafka-json-simd` feature of the facade is `kafka` and `json-simd`.
