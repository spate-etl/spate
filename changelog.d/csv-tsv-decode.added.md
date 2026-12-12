**CSV and TSV records decode into serde types or untyped rows** (`spate-csv`, `spate`)

The new `spate-csv` crate, feature `csv` on the `spate` facade, reads `deserializer: { csv: ... }` and `deserializer: { tsv: ... }` sections. `CsvFormat` and `TsvFormat` hand out a deserializer into your own serde type (`serde_deserializer::<T>()`) or into an untyped `CsvRow` (`row_deserializer()`). Each refuses a section under another format's key. Under the default `CsvFraming::Single` one payload is one record. Under `CsvFraming::Document` one payload holds many records, with an optional header. Each format's `framer_factory(max_record_bytes)` returns the factory the S3 source takes. The factory opens one framer per object, and the framer cuts the object into records.

TSV fields read backslash escapes, and an unquoted `\N` is null in both sections by default. A bad record is skipped and counted in `spate_csv_deser_records_dropped_total` or `spate_tsv_deser_records_dropped_total` under `on_error: skip`, the default, or fails its payload under `on_error: fail`.

A CSV or TSV framer declares `\n` as its resync byte when every line feed ends a record and there is no header, so the S3 source can cut a large object into byte ranges under those settings. Under the default `quoted_newlines: true`, objects are read whole.
