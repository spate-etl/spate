---
description: "CSV and TSV records take an index by fixed framing rules, and a framer declares a resync byte only where every line feed ends a record and there is no header."
---

# ADR-0123 — CSV and TSV records take their index by fixed framing rules, and range only where a line feed always ends one

- **Status:** accepted
- **Date:** 2026-12-07
- **Supersedes:** —
- **Superseded by:** —

## Context and problem statement

An object source resumes by replaying an object and discarding the number of
records it had already handed on, so the CSV and TSV framers must give every
record the same index on every read. The S3 source cuts an object into byte
ranges only for a framer that declares a resync byte, and
[ADR-0054](0054-s3-byte-range-subdivision.md) records that a format with a
header, a byte-order mark or quoted delimiters cannot range. `spate-csv`'s
`CsvFramer` and `TsvFramer`, and its deserializers under `CsvFraming::Document`,
have to settle which bytes are records and when a framer may declare `\n`.

## Considered options

- Fixed rules shared by the framers and `Document`: a blank line, the header
  and a byte-order mark take no index; the byte-order mark is skipped at every
  record start; `\n` is declared only when every line feed ends a record and
  there is no header
- Strip the byte-order mark at the stream's start only, as ClickHouse and
  `csv-core` do, and never declare a resync byte for CSV or TSV
- Give a blank line an index, as an empty record

## Decision outcome

Chosen option: "fixed rules shared by the framers and `Document`", because they
keep a record's index independent of how an object is read, and they let a
user who gives up quoted line feeds split large objects.

The rules:

- A line with no bytes before its LF or CRLF takes no index. A line of spaces
  is data.
- A UTF-8 byte-order mark is skipped at the start of every record, before the
  blank-line rule, so a line holding only one is blank.
- The header takes no index. An empty object and an object holding only a
  header yield zero records.
- A line ends at LF, and a CR right before it is dropped, in CSV and TSV.
- A framer declares `\n` as its resync byte for CSV with `quoted_newlines:
  false` or `quote: none`, and for TSV with `escaped_newlines: false`, each
  with `header: false`. It declares none otherwise.

The field rules, and the defaults that differ from ClickHouse 26.8, are on the
[CSV and TSV page](../user-guide/04-connectors/formats/csv/README.mdx#clickhouse-defaults).

### Consequences

- Good, because a range that starts after any `\n` frames the same records as
  the whole object, so a large CSV or TSV object splits under the settings
  above, which refines ADR-0054's statement for these formats.
- Good, because a blank line or a stray byte-order mark between records moves
  no later record's index.
- Bad, because an unquoted first field that starts with U+FEFF loses it on
  every record, where ClickHouse keeps it after the stream's first record.
- Bad, because under the default `quoted_newlines: true` no CSV object splits,
  and with it off a quoted line feed cuts a record in two bad records.
- Bad, because the rules are pinned: changing one moves record indexes and
  breaks resume across the change.

### Confirmation

`spate-csv`'s proptests `records_do_not_depend_on_chunking` and
`a_declared_resync_byte_splits_the_stream_cleanly`, the scanner test
`cutting_then_splitting_each_record_equals_one_pass`, and the fuzz targets
`csv_framing`, `tsv_framing`, `csv_deser` and `tsv_deser`.

## More information

The pull request that adds `spate-csv`'s decoding. The rules are described for
users on the [CSV and TSV page](../user-guide/04-connectors/formats/csv/README.mdx#what-is-not-a-record),
and the resync contract is `RecordFramer::resync_delimiter` in
`crates/spate-core/src/framing/mod.rs`.
