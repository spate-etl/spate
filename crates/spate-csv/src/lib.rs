//! CSV and TSV for the Spate framework.
//!
//! Two deserializer sections, `csv:` and `tsv:`, decode the records a source
//! carries into your own serde types ([`CsvSerdeDeserializer`]) or untyped
//! [`CsvRow`] records ([`CsvRowDeserializer`]). Field rules follow
//! ClickHouse's `CSV` and `TabSeparated` formats, and the CSV and TSV
//! connector guide lists where a default differs.
//!
//! Two framings, set with [`CsvDeserializerBuilder::with_framing`] or
//! [`TsvDeserializerBuilder::with_framing`], map onto the framework's
//! "one payload → 0..N records" contract:
//!
//! - **`Single`**: the whole payload is one record, as a Kafka message
//!   usually is. An empty payload is a tombstone.
//! - **`Document`**: the payload holds many records, one per line, as a
//!   file or a batched message does. With `header: true` its first record
//!   is its header.
//!
//! A source that streams an object in pieces runs a framer instead:
//! [`CsvFramer`] or [`TsvFramer`], built from the same builder, cuts the
//! stream into records and hands each to the deserializer under `Single`.
//!
//! # Errors and metrics
//!
//! A record that is malformed, or does not match the record type, is a
//! record-level error. Under `on_error: skip` (the default) it is dropped,
//! counted in `spate_csv_deser_records_dropped_total{reason="malformed"}`
//! (or the `spate_tsv_deser_*` family) on a chain built with
//! `with_metrics`, and the decode continues. Under `on_error: fail` the
//! payload fails with nothing emitted, and the chain's deserializer error
//! policy then stops the pipeline or drops the payload. Error text names
//! the column and the kind of failure, and holds nothing from the record.

mod config;
mod de;
mod deser;
mod field;
mod framer;
mod metrics;
mod row;
mod scan;

pub use config::{
    CsvDeserializerBuilder, CsvDeserializerConfig, CsvEmptyAs, CsvFraming, CsvRagged,
    TsvDeserializerBuilder, TsvDeserializerConfig,
};
pub use deser::{CsvRowDeserializer, CsvSerdeDeserializer};
pub use framer::{CsvFramer, TsvFramer};
pub use row::{CsvField, CsvRow};
