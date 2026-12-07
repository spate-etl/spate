//! The CSV and TSV deserializers.
//!
//! Both share [`DecoderCore`]: cut the payload into records and fields, read
//! a `Document` payload's header, decode each record into the record type,
//! and emit it with the payload's metadata and a clone of the batch ack. An
//! empty payload is a tombstone: zero records.
//!
//! Backpressure is handled by the chain between payloads, so the decoder
//! emits every record of a payload and ignores the [`Flow`](spate_core::record::Flow)
//! each emit returns.

use crate::config::{CsvFraming, Dialect};
use crate::de::{DeError, RowDe};
use crate::field::{self, HeaderFault};
use crate::metrics::{CsvDeserMetrics, REASON_HEADER, REASON_MALFORMED};
use crate::row::CsvRow;
use crate::scan::{self, RecordSpan, Span};
use serde::de::DeserializeOwned;
use spate_core::checkpoint::AckRef;
use spate_core::clock::{Clock, SystemClock};
use spate_core::config::{ConfigError, SectionPath};
use spate_core::deser::{DeserMetricsCtx, Deserializer, EmitRecord, Owned};
use spate_core::error::{DeserError, ErrorPolicy};
use spate_core::framing::FramingContract;
use spate_core::record::{RawPayload, Record, RecordMeta};
use spate_core::telemetry::RateLimit;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

/// Rate-limits the per-record skip warning so a run of bad records cannot
/// flood the logs. A chain built with `with_metrics` counts every drop.
static SKIP_WARN: RateLimit = RateLimit::hot_path();

/// Log one record dropped under `on_error: skip`, through `limiter`, at
/// `now`. It names where the record is and why, and holds nothing from it.
pub(crate) fn warn_skipped(
    limiter: &RateLimit,
    now: Instant,
    component: &str,
    reason: &str,
    meta: &RecordMeta,
    record: usize,
    error: &dyn fmt::Display,
) {
    spate_core::rate_limited_warn!(
        limiter,
        at: now,
        reason,
        partition = meta.partition.0,
        offset = meta.offset,
        record,
        error = %error,
        "{component} record skipped by on_error policy"
    );
}

/// Turns one record's fields into the record type.
type Make<P> =
    fn(&Dialect, &[u8], &[Span], Option<&Arc<[Box<str>]>>, &mut Vec<u8>) -> Result<P, DeError>;

fn make_serde<T: DeserializeOwned>(
    dialect: &Dialect,
    buf: &[u8],
    spans: &[Span],
    names: Option<&Arc<[Box<str>]>>,
    scratch: &mut Vec<u8>,
) -> Result<T, DeError> {
    T::deserialize(RowDe {
        dialect,
        buf,
        spans,
        names: names.map(|n| &**n),
        scratch,
    })
}

fn make_row(
    dialect: &Dialect,
    buf: &[u8],
    spans: &[Span],
    names: Option<&Arc<[Box<str>]>>,
    scratch: &mut Vec<u8>,
) -> Result<CsvRow, DeError> {
    CsvRow::read(dialect, buf, spans, names, scratch)
}

/// Shared framing, error-policy and scratch state behind both deserializers.
#[derive(Clone, Debug)]
pub(crate) struct DecoderCore {
    dialect: Arc<Dialect>,
    framing: CsvFraming,
    metrics: Option<CsvDeserMetrics>,
    spans: Vec<Span>,
    records: Vec<RecordSpan>,
    scratch: Vec<u8>,
}

impl DecoderCore {
    pub(crate) fn new(dialect: Arc<Dialect>, framing: CsvFraming) -> DecoderCore {
        DecoderCore {
            dialect,
            framing,
            metrics: None,
            spans: Vec::new(),
            records: Vec::new(),
            scratch: Vec::new(),
        }
    }

    fn attach_metrics(&mut self, cx: DeserMetricsCtx) {
        self.metrics = cx.meter.as_ref().map(CsvDeserMetrics::new);
    }

    /// Refuse a `Document` framing under a source that frames one record per
    /// payload, and a header under a source whose payloads are each one
    /// record.
    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        let at = SectionPath::deserializer(self.dialect.component);
        match (source, self.framing) {
            (FramingContract::PerRecord, CsvFraming::Document) => Err(at.error(
                "splits each payload as `CsvFraming::Document`, but the source already frames \
                 one record per payload; build the deserializer with \
                 `with_framing(CsvFraming::Single)`, or use a source that leaves framing to the \
                 deserializer",
            )),
            (FramingContract::WholePayload, CsvFraming::Single) if self.dialect.header => Err(at
                .error(
                    "has `header: true`, but each payload is one record, so every payload would \
                     be read as a header; frame the stream with the builder's `framer`, or build \
                     the deserializer with `with_framing(CsvFraming::Document)`",
                )),
            _ => Ok(()),
        }
    }

    /// Decode `raw` into 0..N records and emit them.
    fn run<'buf, P>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, P>,
        make: Make<P>,
    ) -> Result<(), DeserError> {
        let bytes = raw.bytes;
        if bytes.is_empty() {
            return Ok(()); // tombstone
        }
        let DecoderCore {
            dialect,
            framing,
            metrics,
            spans,
            records,
            scratch,
        } = self;
        spans.clear();
        records.clear();
        match framing {
            CsvFraming::Single => scan::fields(bytes, dialect.syntax, spans, records),
            CsvFraming::Document => scan::split(bytes, dialect.syntax, spans, records),
        }
        // Every record of one payload shares its metadata, and computing it
        // hashes the whole key.
        let meta = raw.meta();
        let mut names = dialect.columns.clone();
        let mut rows = &records[..];
        if *framing == CsvFraming::Document && dialect.header {
            let Some((&head, rest)) = rows.split_first() else {
                return Ok(());
            };
            match field::header(dialect, bytes, head, spans, scratch) {
                Ok(n) => names = Some(n),
                Err(fault) => return header_fault(dialect, metrics.as_ref(), &meta, &fault),
            }
            rows = rest;
        }
        let decode = |r: RecordSpan, scratch: &mut Vec<u8>| -> Result<P, DeError> {
            if let Some((column, defect)) = r.defect {
                return Err(DeError::at(column, defect.text()));
            }
            make(
                dialect,
                bytes,
                &spans[r.first..r.end],
                names.as_ref(),
                scratch,
            )
        };
        match dialect.on_error {
            ErrorPolicy::Fail => {
                // All or nothing: decode every record before emitting any, so
                // a bad record returns the error with nothing emitted. A
                // prefix emitted before the error would let the chain's Skip
                // policy commit past the records after it.
                let mut decoded = Vec::with_capacity(rows.len());
                for (i, &r) in rows.iter().enumerate() {
                    let payload = decode(r, scratch)
                        .map_err(|e| failed(*framing, REASON_MALFORMED, i, &e))?;
                    decoded.push(payload);
                }
                for payload in decoded {
                    let _ = out.emit(Record {
                        payload,
                        meta,
                        ack: ack.clone(),
                    });
                }
            }
            _ => {
                for (i, &r) in rows.iter().enumerate() {
                    match decode(r, scratch) {
                        Ok(payload) => {
                            let _ = out.emit(Record {
                                payload,
                                meta,
                                ack: ack.clone(),
                            });
                        }
                        Err(e) => {
                            if let Some(m) = metrics {
                                m.dropped_malformed();
                            }
                            warn_skipped(
                                &SKIP_WARN,
                                SystemClock.now(),
                                dialect.component,
                                REASON_MALFORMED,
                                &meta,
                                i,
                                &e,
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// The error for a payload failed under `on_error: fail`. A `Document`
/// payload's error names the record.
fn failed(framing: CsvFraming, reason: &str, record: usize, e: &dyn fmt::Display) -> DeserError {
    match framing {
        CsvFraming::Single => DeserError::malformed(format!("{reason}: {e}")),
        _ => DeserError::malformed(format!("{reason}: record {record}, {e}")),
    }
}

/// A `Document` payload whose header does not match: counted once and its
/// records dropped under `on_error: skip`, and the payload failed under
/// `fail`.
fn header_fault(
    dialect: &Dialect,
    metrics: Option<&CsvDeserMetrics>,
    meta: &RecordMeta,
    fault: &HeaderFault,
) -> Result<(), DeserError> {
    if dialect.on_error == ErrorPolicy::Fail {
        return Err(DeserError::malformed(format!("{REASON_HEADER}: {fault}")));
    }
    if let Some(m) = metrics {
        m.dropped_header();
    }
    warn_skipped(
        &SKIP_WARN,
        SystemClock.now(),
        dialect.component,
        REASON_HEADER,
        meta,
        0,
        fault,
    );
    Ok(())
}

/// Typed deserializer: decodes each record into your own
/// `T: serde::de::DeserializeOwned`.
///
/// A struct binds by name when the section sets `columns` or a `Document`
/// payload has a header, and by position otherwise. A one-field target such
/// as `String` or `Option<u32>` reads a record of one field.
pub struct CsvSerdeDeserializer<T> {
    core: DecoderCore,
    _t: PhantomData<fn() -> T>,
}

// Manual `Clone`/`Debug` so the record type `T` need not be `Clone`/`Debug`.
impl<T> Clone for CsvSerdeDeserializer<T> {
    fn clone(&self) -> Self {
        CsvSerdeDeserializer {
            core: self.core.clone(),
            _t: PhantomData,
        }
    }
}

impl<T> fmt::Debug for CsvSerdeDeserializer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsvSerdeDeserializer")
            .field("core", &self.core)
            .finish_non_exhaustive()
    }
}

impl<T> CsvSerdeDeserializer<T> {
    pub(crate) fn new(core: DecoderCore) -> Self {
        CsvSerdeDeserializer {
            core,
            _t: PhantomData,
        }
    }
}

impl<T> Deserializer<Owned<T>> for CsvSerdeDeserializer<T>
where
    T: DeserializeOwned + Send + 'static,
{
    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, T>,
    ) -> Result<(), DeserError> {
        self.core.run(raw, ack, out, make_serde::<T>)
    }

    fn component_type(&self) -> &str {
        self.core.dialect.component
    }

    fn attach_metrics(&mut self, cx: DeserMetricsCtx) {
        self.core.attach_metrics(cx);
    }

    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        self.core.check_source_framing(source)
    }
}

/// Untyped deserializer: emits a [`CsvRow`] per record.
#[derive(Clone, Debug)]
pub struct CsvRowDeserializer {
    core: DecoderCore,
}

impl CsvRowDeserializer {
    pub(crate) fn new(core: DecoderCore) -> Self {
        CsvRowDeserializer { core }
    }
}

impl Deserializer<Owned<CsvRow>> for CsvRowDeserializer {
    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, CsvRow>,
    ) -> Result<(), DeserError> {
        self.core.run(raw, ack, out, make_row)
    }

    fn component_type(&self) -> &str {
        self.core.dialect.component
    }

    fn attach_metrics(&mut self, cx: DeserMetricsCtx) {
        self.core.attach_metrics(cx);
    }

    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        self.core.check_source_framing(source)
    }
}
