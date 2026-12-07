**CSV and TSV records decode into serde types or untyped rows** (`spate-csv`, `spate`)

The new `spate-csv` crate, feature `csv` on the `spate` facade, reads `deserializer: { csv: ... }` and `deserializer: { tsv: ... }` sections. `CsvDeserializerBuilder` and `TsvDeserializerBuilder` build a deserializer into your own serde type (`build_serde::<T>()`) or into an untyped `CsvRow` (`build_row()`). Under the default `CsvFraming::Single` one payload is one record. Under `CsvFraming::Document` one payload holds many records, with an optional header. Each builder's `framer` returns a `CsvFramer` or `TsvFramer` that cuts an object into records for the S3 source.

Field rules follow ClickHouse's `CSV` and `TabSeparated` formats, including the TSV backslash escapes and the `\N` null marker. Six defaults differ from ClickHouse 26.8, and the CSV and TSV page lists each with the setting that restores ClickHouse's behaviour. A bad record is skipped and counted in `spate_csv_deser_records_dropped_total` or `spate_tsv_deser_records_dropped_total` under `on_error: skip`, the default, or fails its payload under `on_error: fail`.

A CSV or TSV framer declares `\n` as its resync byte when every line feed ends a record and there is no header, so the S3 source can cut a large object into byte ranges under those settings. Under the default `quoted_newlines: true`, objects are read whole.
