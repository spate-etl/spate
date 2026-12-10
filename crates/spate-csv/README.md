# spate-csv

The CSV and TSV format (`spate-csv`, feature `csv` on the `spate` facade)
decodes delimited text from a source into records, either your own serde types
or untyped `CsvRow` records. One payload is one record, or many under
`CsvFraming::Document`. The crate also builds framers that cut an object into
records for a streaming source.

## Enable

Turn on feature `csv` on the [`spate`](https://crates.io/crates/spate) facade.
The facade README has the Cargo snippet.

## Configuration

Two sections, each read into its own config type. Every key has a default, so
`csv: {}` and `tsv: {}` are complete sections. An unknown key is rejected.

```yaml
deserializer:
  csv:
    delimiter: ","
    quote: "\""
    header: false
    columns: [ts, ip, asn]
    empty_as: "null"
    on_error: skip
```

```yaml
deserializer:
  tsv:
    escapes: true
    escaped_newlines: false
    on_error: skip
```

The [CSV and TSV page](https://spate.kainth.dev/docs/user-guide/connectors/formats/csv)
lists every key with its default.

## Formats

`CsvFormat` reads a `csv:` section and `TsvFormat` a `tsv:` section, through
`from_component_config`, or `new` for a config built in code. A format hands
out `serde_deserializer::<T>()` for your own serde types, `row_deserializer()`
for untyped rows, and `framer(max_record_bytes)`. A section under another
format's key is refused, and so is a section that names a store, since neither
format reads a remote system.

## Framings

`with_framing` on a format sets the framing in code, and a `framing` key in
the section is rejected.

- `CsvFraming::Single`, the default: the payload is one record, and may end in
  one line ending. An empty payload is a tombstone.
- `CsvFraming::Document`: the payload holds one record per line, with a header
  first when `header: true`.

`framer(max_record_bytes)` on a format returns a `CsvFramer` or `TsvFramer`
for a source that frames its own stream. It cuts records quote-aware for CSV
and escape-aware for TSV, skips blank lines and the header, and checks the
header against `columns`.

## Errors

A malformed record, or one that does not match the record type, is skipped and
counted under `on_error: skip`, the default. Under `on_error: fail` the
deserializer returns an error, and a `Document` payload emits nothing. The
chain's deserializer error policy then stops the pipeline or drops the
payload. Error text names the column and the kind of failure, and holds
nothing from the record.

## Sharp edges

- **Default CSV objects are read whole.** A framer declares a resync byte only
  when every line feed ends a record and there is no header. Under the default
  `quoted_newlines: true` the S3 source cannot cut an object into byte ranges.
- **Binding by name under a framer needs `columns`.** A framer takes the header
  and passes no names on.

## Metrics

On a chain built with `with_metrics`, `spate_csv_deser_records_dropped_total`
and `spate_tsv_deser_records_dropped_total` count dropped records by `reason`:
`malformed`, or `header` for a `Document` payload whose header is malformed,
not UTF-8 text, or different from `columns`.

## Related

- [`spate`](https://crates.io/crates/spate) — the facade an application depends
  on, with the Cargo snippet.
- [CSV and TSV page](https://spate.kainth.dev/docs/user-guide/connectors/formats/csv)
  — every key and the field rules.
- [S3 source](https://spate.kainth.dev/docs/user-guide/connectors/sources/s3) —
  takes this crate's framers to cut objects into records.
