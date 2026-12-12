//! CSV and TSV for the Spate framework.
//!
//! Two sections, `csv:` and `tsv:`, each read by a format: [`CsvFormat`] or
//! [`TsvFormat`]. A format hands out a deserializer that decodes the records
//! a source carries into your own serde types ([`CsvSerdeDeserializer`]) or
//! untyped [`CsvRow`] records ([`CsvRowDeserializer`]), a framer for a
//! source that streams its bytes, and a [`CsvEncoder`] that writes serde
//! types as payloads for a message sink. The CSV and TSV connector guide
//! states the field rules for reading and writing.
//!
//! Two framings, set with [`CsvFormat::with_framing`] or
//! [`TsvFormat::with_framing`], map onto the framework's
//! "one payload → 0..N records" contract:
//!
//! - **`Single`**: the whole payload is one record, as a Kafka message
//!   usually is. An empty payload is a tombstone.
//! - **`Document`**: the payload holds many records, one per line, as a
//!   file or a batched message does. With `header: true` its first record
//!   is its header.
//!
//! A source that streams an object in pieces takes a framer factory instead,
//! from [`CsvFormat::framer_factory`] or [`TsvFormat::framer_factory`]. The
//! factory opens one framer per object. The framer cuts the object's bytes
//! into records, and the source hands each record to the deserializer under
//! `Single`.
//!
//! The encoder writes each record as one line with no line feed, which the
//! same section's deserializer reads back under `Single`.
//!
//! # Errors and metrics
//!
//! On reading, a record that is malformed, or does not match the record
//! type, is a record-level error. Under `on_error: skip` (the default) it is dropped,
//! counted in `spate_csv_deser_records_dropped_total{reason="malformed"}`
//! (or the `spate_tsv_deser_*` family) on a chain built with
//! `with_metrics`, and the decode continues. Under `on_error: fail` the
//! payload fails with nothing emitted, and the chain's deserializer error
//! policy then stops the pipeline or drops the payload. Error text names
//! the column and the kind of failure, and holds nothing from the record.

mod config;
mod de;
mod deser;
mod encoder;
mod field;
mod framer;
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod fuzz_seams;
mod metrics;
mod row;
mod scan;
mod ser;

pub use config::{
    CsvEmptyAs, CsvFormat, CsvFormatConfig, CsvFraming, CsvRagged, TsvFormat, TsvFormatConfig,
};
pub use deser::{CsvRowDeserializer, CsvSerdeDeserializer};
pub use encoder::CsvEncoder;
pub use row::{CsvField, CsvRow};
