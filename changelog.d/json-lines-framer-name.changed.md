**Breaking:** **The JSON framer carries the connector's name** (`spate-json`)

`NdjsonFramer` is renamed `JsonLinesFramer`, and `JsonFormat::framer(max_record_bytes)` hands it out. It frames the same records at the same indexes. `NdjsonFramer::new` has no public counterpart: code that called it calls `JsonFormat::default().framer(max_record_bytes)`, or `framer` on the `JsonFormat` its deserializer comes from. The S3 source's error for a missing framer names the new type.
