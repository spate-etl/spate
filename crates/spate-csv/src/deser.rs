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
use crate::metrics::{CsvDeserMetrics, DropReason};
use crate::row::CsvRow;
use crate::scan::{self, RecordSpan, Span};
use serde::de::DeserializeOwned;
use spate_core::checkpoint::AckRef;
use spate_core::clock::{Clock, SystemClock};
use spate_core::config::ConfigError;
use spate_core::deser::{DeserMetricsCtx, Deserializer, EmitRecord, Owned, emit_all_or_none};
use spate_core::error::{DeserError, ErrorPolicy};
use spate_core::framing::FramingContract;
use spate_core::metrics::MetricLabel;
use spate_core::record::{RawPayload, Record, RecordMeta};
use spate_core::telemetry::RateLimit;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

/// Rate-limits the per-record skip warning so a run of bad records cannot
/// flood the logs. The chain counts every drop.
static SKIP_WARN: RateLimit = RateLimit::hot_path();

/// Log one record dropped under `on_error: skip`, through `limiter`, at
/// `now`. It names where the record is and why, and holds nothing from it.
pub(crate) fn warn_skipped(
    limiter: &RateLimit,
    now: Instant,
    component: &str,
    reason: DropReason,
    meta: &RecordMeta,
    record: usize,
    error: &dyn fmt::Display,
) {
    spate_core::rate_limited_warn!(
        limiter,
        at: now,
        reason = &*reason.value(),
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
        let at = &self.dialect.at;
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
                     be read as a header; frame the stream with the format's `framer`, or build \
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
            ErrorPolicy::Skip => {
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
                                DropReason::Malformed,
                                &meta,
                                i,
                                &e,
                            );
                        }
                    }
                }
            }
            _ => emit_all_or_none(
                rows.iter().enumerate().map(|(i, &r)| {
                    decode(r, scratch).map_err(|e| failed(*framing, DropReason::Malformed, i, &e))
                }),
                meta,
                ack,
                out,
            )?,
        }
        Ok(())
    }
}

/// The error for a payload failed under any policy but `on_error: skip`. A
/// `Document` payload's error names the record.
fn failed(
    framing: CsvFraming,
    reason: DropReason,
    record: usize,
    e: &dyn fmt::Display,
) -> DeserError {
    let reason = reason.value();
    match framing {
        CsvFraming::Single => DeserError::malformed(format!("{reason}: {e}")),
        _ => DeserError::malformed(format!("{reason}: record {record}, {e}")),
    }
}

/// A `Document` payload whose header is malformed, not UTF-8 text, or
/// different from `columns`: counted once and its records dropped under
/// `on_error: skip`, and the payload failed under any other policy.
fn header_fault(
    dialect: &Dialect,
    metrics: Option<&CsvDeserMetrics>,
    meta: &RecordMeta,
    fault: &HeaderFault,
) -> Result<(), DeserError> {
    if dialect.on_error != ErrorPolicy::Skip {
        let reason = DropReason::Header.value();
        return Err(DeserError::malformed(format!("{reason}: {fault}")));
    }
    if let Some(m) = metrics {
        m.dropped_header();
    }
    warn_skipped(
        &SKIP_WARN,
        SystemClock.now(),
        dialect.component,
        DropReason::Header,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CSV, CsvFormat, CsvFormatConfig, TSV, TsvFormat, TsvFormatConfig};
    use serde::Deserialize;
    use spate_core::clock::SystemClock;
    use spate_core::config::ErrorPolicyWire;
    use spate_core::metrics::{Meter, MetricRole};
    use spate_test::{EmitCollector, LogCapture, ack_ref, raw_payload, render_metrics};
    use std::time::Duration;
    use tracing::Level;

    const DROPPED: &str = "_deser_records_dropped_total";

    fn metrics(component_type: &str, pipeline: &str) -> DeserMetricsCtx {
        let meter = Meter::runtime_scope(
            component_type,
            MetricRole::Deser,
            pipeline.to_owned(),
            "main.deserializer",
        )
        .expect("the component type scopes a family");
        DeserMetricsCtx::new(Some(meter))
    }

    /// The rendered count of `reason` drops for `component_type` in `pipeline`.
    fn dropped(rendered: &str, component_type: &str, pipeline: &str, reason: DropReason) -> u64 {
        let reason = reason.value();
        let series = format!(
            r#"spate_{component_type}{DROPPED}{{pipeline="{pipeline}",component="main.deserializer",component_type="{component_type}",reason="{reason}"}} "#
        );
        let line = rendered
            .lines()
            .find(|l| l.starts_with(&series))
            .unwrap_or_else(|| panic!("no series {series} in\n{rendered}"));
        line[series.len()..].parse().expect("a count")
    }

    fn csv(on_error: ErrorPolicyWire, f: impl FnOnce(&mut CsvFormatConfig)) -> CsvFormat {
        let mut cfg = CsvFormatConfig {
            on_error,
            ..CsvFormatConfig::default()
        };
        f(&mut cfg);
        CsvFormat::new(cfg).expect("the config validates")
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct Ev {
        id: u32,
        name: String,
    }

    fn run<T: Send + 'static>(
        d: &mut impl Deserializer<Owned<T>>,
        bytes: &[u8],
    ) -> (Result<(), DeserError>, Vec<T>) {
        let mut out = EmitCollector::new();
        let result = d.deserialize(&raw_payload(bytes), &ack_ref(), &mut out);
        (result, out.records.into_iter().map(|r| r.payload).collect())
    }

    /// An empty payload is a tombstone: no record and no drop, under either
    /// framing and either policy.
    #[test]
    fn an_empty_payload_is_a_tombstone() {
        const PIPELINE: &str = "tombstones";
        let rendered = render_metrics(|| {
            for framing in [CsvFraming::Single, CsvFraming::Document] {
                for on_error in [ErrorPolicyWire::Skip, ErrorPolicyWire::Fail] {
                    let mut d = csv(on_error, |c| c.header = true)
                        .with_framing(framing)
                        .serde_deserializer::<Ev>();
                    d.attach_metrics(metrics(CSV, PIPELINE));
                    let (result, got) = run(&mut d, b"");
                    result.unwrap();
                    assert!(got.is_empty(), "{framing:?} {on_error:?}");
                }
            }
        });
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Malformed), 0);
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Header), 0);
    }

    /// A `Single` payload may end in one line feed or CRLF. A line feed
    /// anywhere else makes it a bad record whose text points at `Document`.
    #[test]
    fn a_single_payload_owns_one_trailing_line_ending() {
        const PIPELINE: &str = "single-ends";
        let rendered = render_metrics(|| {
            let mut d = csv(ErrorPolicyWire::Skip, |_| ()).serde_deserializer::<(u32, String)>();
            d.attach_metrics(metrics(CSV, PIPELINE));
            for ok in [&b"1,a\n"[..], b"1,a\r\n", b"1,a"] {
                let (result, got) = run(&mut d, ok);
                result.unwrap();
                assert_eq!(got, vec![(1, "a".to_owned())]);
            }
            let (result, got) = run(&mut d, b"1,a\n2,b");
            result.unwrap();
            assert!(got.is_empty());
        });
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Malformed), 1);
        let mut d = csv(ErrorPolicyWire::Fail, |_| ()).serde_deserializer::<(u32, String)>();
        let err = run(&mut d, b"1,a\n2,b").0.unwrap_err();
        assert_eq!(
            err.reason(),
            format!(
                "malformed: column 1: {}",
                crate::scan::Defect::Newline.text()
            )
        );
    }

    /// Under `skip` a bad record in a `Document` is dropped and counted and
    /// the rest are emitted. Under `fail` the payload emits nothing.
    #[test]
    fn a_bad_record_is_skipped_or_fails_the_whole_payload() {
        const PIPELINE: &str = "document-policies";
        let doc = b"1,a\nx,b\n3,c\n";
        let rendered = render_metrics(|| {
            let mut d = csv(ErrorPolicyWire::Skip, |_| ())
                .with_framing(CsvFraming::Document)
                .serde_deserializer::<(u32, String)>();
            d.attach_metrics(metrics(CSV, PIPELINE));
            let (result, got) = run(&mut d, doc);
            result.unwrap();
            assert_eq!(got, vec![(1, "a".to_owned()), (3, "c".to_owned())]);
        });
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Malformed), 1);
        let mut d = csv(ErrorPolicyWire::Fail, |_| ())
            .with_framing(CsvFraming::Document)
            .serde_deserializer::<(u32, String)>();
        let (result, got) = run(&mut d, doc);
        assert_eq!(
            result.unwrap_err().reason(),
            "malformed: record 1, column 0: the field is not an integer in the field type's range"
        );
        assert!(got.is_empty());
    }

    /// A `Document` header that differs from `columns` is counted once as
    /// `header` and drops the payload's records under `skip`, and fails the
    /// payload under `fail`.
    #[test]
    fn a_header_mismatch_is_one_header_drop() {
        const PIPELINE: &str = "header-mismatch";
        let columns = |c: &mut CsvFormatConfig| {
            c.header = true;
            c.columns = Some(vec!["id".into(), "name".into()]);
        };
        let doc = b"id,secret\n1,a\n2,b\n";
        let rendered = render_metrics(|| {
            let mut d = csv(ErrorPolicyWire::Skip, columns)
                .with_framing(CsvFraming::Document)
                .serde_deserializer::<Ev>();
            d.attach_metrics(metrics(CSV, PIPELINE));
            let (result, got) = run(&mut d, doc);
            result.unwrap();
            assert!(got.is_empty());
            let (result, got) = run(&mut d, b"id,name\n1,a\n");
            result.unwrap();
            assert_eq!(
                got,
                vec![Ev {
                    id: 1,
                    name: "a".into()
                }]
            );
        });
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Header), 1);
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Malformed), 0);
        let mut d = csv(ErrorPolicyWire::Fail, columns)
            .with_framing(CsvFraming::Document)
            .serde_deserializer::<Ev>();
        assert_eq!(
            run(&mut d, doc).0.unwrap_err().reason(),
            "header: header column 1 differs from `columns`"
        );
    }

    /// With no `columns`, a `Document` header that is malformed or not UTF-8
    /// text is still a bad header: one `header` drop under `skip`, and the
    /// payload failed under `fail`.
    #[test]
    fn a_bad_header_without_columns_is_one_header_drop() {
        const PIPELINE: &str = "bad-header";
        let header = |c: &mut CsvFormatConfig| c.header = true;
        let not_text: &[u8] = b"id,\xff\n1,a\n";
        let malformed: &[u8] = b"id,na\"me\n1,a\n";
        let rendered = render_metrics(|| {
            let mut d = csv(ErrorPolicyWire::Skip, header)
                .with_framing(CsvFraming::Document)
                .row_deserializer();
            d.attach_metrics(metrics(CSV, PIPELINE));
            for doc in [not_text, malformed] {
                let (result, got) = run(&mut d, doc);
                result.unwrap();
                assert!(got.is_empty());
            }
        });
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Header), 2);
        assert_eq!(dropped(&rendered, CSV, PIPELINE, DropReason::Malformed), 0);
        let mut d = csv(ErrorPolicyWire::Fail, header)
            .with_framing(CsvFraming::Document)
            .row_deserializer();
        assert_eq!(
            run(&mut d, not_text).0.unwrap_err().reason(),
            "header: header column 1 is not UTF-8 text"
        );
    }

    /// Each `Document` payload's records bind to that payload's own header.
    #[test]
    fn each_payload_binds_to_its_own_header() {
        let mut d = csv(ErrorPolicyWire::Fail, |c| c.header = true)
            .with_framing(CsvFraming::Document)
            .serde_deserializer::<Ev>();
        let (r, first) = run(&mut d, b"id,name\n1,a\n");
        r.unwrap();
        let (r, second) = run(&mut d, b"name,id\nb,2\n");
        r.unwrap();
        assert_eq!(
            first,
            vec![Ev {
                id: 1,
                name: "a".into()
            }]
        );
        assert_eq!(
            second,
            vec![Ev {
                id: 2,
                name: "b".into()
            }]
        );
        // A payload of only a header is no records.
        assert!(run(&mut d, b"id,name\n").1.is_empty());
    }

    /// A `Document` under a source that frames each record is refused, and so
    /// is a header under `Single` when each payload is one record. The
    /// refusal starts at the format's path: its component type for a format
    /// built in code.
    #[test]
    fn framings_that_cannot_work_are_refused() {
        use FramingContract::{PerRecord, WholePayload};
        let doc = csv(ErrorPolicyWire::Skip, |_| ()).with_framing(CsvFraming::Document);
        let err = doc
            .row_deserializer()
            .check_source_framing(PerRecord)
            .unwrap_err();
        assert!(
            err.to_string().starts_with("csv: splits each payload"),
            "{err}"
        );
        doc.row_deserializer()
            .check_source_framing(WholePayload)
            .unwrap();

        let header = csv(ErrorPolicyWire::Skip, |c| c.header = true);
        let err = header
            .row_deserializer()
            .check_source_framing(WholePayload)
            .unwrap_err();
        assert!(
            err.to_string().starts_with("csv: has `header: true`"),
            "{err}"
        );
        header
            .row_deserializer()
            .check_source_framing(PerRecord)
            .unwrap();
        header
            .with_framing(CsvFraming::Document)
            .row_deserializer()
            .check_source_framing(WholePayload)
            .unwrap();
        csv(ErrorPolicyWire::Skip, |_| ())
            .serde_deserializer::<Ev>()
            .check_source_framing(WholePayload)
            .unwrap();
        let typed = doc.serde_deserializer::<Ev>();
        assert!(typed.check_source_framing(PerRecord).is_err());
        assert!(
            format!("{typed:?}").starts_with("CsvSerdeDeserializer { core: "),
            "{typed:?}"
        );

        let tsv = TsvFormat::new(TsvFormatConfig::default())
            .unwrap()
            .with_framing(CsvFraming::Document);
        let err = tsv
            .row_deserializer()
            .check_source_framing(PerRecord)
            .unwrap_err();
        assert!(
            err.to_string().starts_with("tsv: splits each payload"),
            "{err}"
        );
    }

    /// A format read from a section in a pipeline config refuses a framing
    /// under that section's path.
    #[test]
    fn a_framing_refusal_names_the_sections_path() {
        use spate_core::config::PipelineConfig;

        let cfg = PipelineConfig::from_str(
            "pipeline: { name: csv-framing-path, threads: 1, io_threads: 1 }\n\
             source: { memory: {} }\nsink: { memory: {} }\n\
             deserializer: { csv: { header: true } }\n",
        )
        .unwrap();
        let section = cfg.deserializer.as_ref().expect("a deserializer section");
        let err = CsvFormat::from_component_config(section)
            .unwrap()
            .row_deserializer()
            .check_source_framing(FramingContract::WholePayload)
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("deserializer.csv: has `header: true`"),
            "{err}"
        );
    }

    /// Each key reports its own component type, and so its own family.
    #[test]
    fn each_key_has_its_own_component_type() {
        const PIPELINE: &str = "component-types";
        assert_eq!(
            csv(ErrorPolicyWire::Skip, |_| ())
                .row_deserializer()
                .component_type(),
            CSV
        );
        let tsv = TsvFormat::new(TsvFormatConfig::default()).unwrap();
        assert_eq!(tsv.serde_deserializer::<Ev>().component_type(), TSV);
        let rendered = render_metrics(|| {
            let mut d = tsv.row_deserializer();
            d.attach_metrics(metrics(TSV, PIPELINE));
            run(&mut d, b"a\\x4\tb").0.unwrap();
        });
        assert_eq!(dropped(&rendered, TSV, PIPELINE, DropReason::Malformed), 1);
    }

    /// Pins that `/metrics` describes the metric under each prefix.
    #[test]
    fn each_drop_counter_has_a_description() {
        let rendered = render_metrics(|| {
            let mut d = csv(ErrorPolicyWire::Skip, |_| ()).row_deserializer();
            d.attach_metrics(metrics(CSV, "described-drops"));
            let mut d = TsvFormat::new(TsvFormatConfig::default())
                .unwrap()
                .row_deserializer();
            d.attach_metrics(metrics(TSV, "described-drops"));
        });
        let mut help: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("# HELP"))
            .collect();
        help.sort_unstable();
        let text = "Records that `on_error: skip` dropped. With the reason `header`, one count \
                    is a whole `Document` payload with a bad header.";
        assert_eq!(
            help,
            [CSV, TSV].map(|ty| format!("# HELP spate_{ty}{DROPPED} {text}"))
        );
    }

    /// The skip warning allows five lines in a burst, then one carrying the
    /// count it held back once the window has passed.
    #[test]
    fn the_skip_warning_is_rate_limited() {
        let limiter = RateLimit::hot_path();
        let meta = raw_payload(b"x").meta();
        let at = SystemClock.now();
        let logs = LogCapture::new();
        logs.during(Level::WARN, || {
            for i in 0..1_000 {
                warn_skipped(
                    &limiter,
                    at,
                    CSV,
                    DropReason::Malformed,
                    &meta,
                    i,
                    &"column 0: x",
                );
            }
        });
        assert_eq!(logs.lines().len(), 5, "{:#?}", logs.lines());
        logs.during(Level::WARN, || {
            warn_skipped(
                &limiter,
                at + Duration::from_secs(10),
                CSV,
                DropReason::Malformed,
                &meta,
                0,
                &"column 0: x",
            );
        });
        let lines = logs.lines();
        assert_eq!(lines.len(), 6);
        assert!(lines[5].contains("suppressed=995"), "{}", lines[5]);
        assert!(
            lines[5].contains("csv record skipped by on_error policy"),
            "{}",
            lines[5]
        );
    }

    /// After a large record, small records reuse the buffers it grew: their
    /// capacity does not change. Under `Document` the buffers hold one
    /// payload's offsets, so their size follows the largest payload.
    #[test]
    fn buffers_do_not_grow_per_record() {
        let mut big = b"\"".to_vec();
        big.extend(std::iter::repeat_n(b"a\"\"".as_slice(), 1 << 18).flatten());
        big.extend_from_slice(b"\",1");
        let mut d = csv(ErrorPolicyWire::Fail, |_| ()).row_deserializer();
        run(&mut d, &big).0.unwrap();
        let caps = |d: &CsvRowDeserializer| {
            (
                d.core.spans.capacity(),
                d.core.records.capacity(),
                d.core.scratch.capacity(),
            )
        };
        let after_big = caps(&d);
        assert!(after_big.2 >= 1 << 19, "the big record used scratch");
        for _ in 0..1_000 {
            run(&mut d, b"\"x\"\"y\",2").0.unwrap();
        }
        assert_eq!(caps(&d), after_big);
    }

    /// `ragged: strict` checks a row only against known column names, and never
    /// checks a list.
    #[test]
    fn a_list_and_a_row_without_names_take_any_number_of_fields() {
        let format = |columns: Option<&[&str]>| {
            csv(ErrorPolicyWire::Fail, |c| {
                c.columns = columns.map(|names| names.iter().map(|&n| n.to_owned()).collect());
            })
        };
        let named: &[&str] = &["a", "b"];
        for bytes in [&b"1"[..], b"1,2,3"] {
            let fields = bytes.split(|&b| b == b',').count();

            let (result, rows) = run(&mut format(None).row_deserializer(), bytes);
            result.unwrap();
            assert_eq!(rows[0].len(), fields);
            let (result, _) = run(&mut format(Some(named)).row_deserializer(), bytes);
            assert_eq!(
                result.unwrap_err().reason(),
                format!("malformed: {}", crate::de::RAGGED)
            );

            for columns in [None, Some(named)] {
                let mut list = format(columns).serde_deserializer::<Vec<String>>();
                let (result, rows) = run(&mut list, bytes);
                result.unwrap();
                assert_eq!(rows[0].len(), fields);
            }
        }
    }

    /// The untyped row: null, empty, escapes undone, names and padding.
    #[test]
    fn a_row_holds_each_field_as_null_or_bytes() {
        use crate::row::CsvField;
        let mut d = csv(ErrorPolicyWire::Fail, |c| {
            c.columns = Some(vec!["a".into(), "b".into(), "c".into(), "d".into()]);
            c.ragged = crate::config::CsvRagged::Pad;
        })
        .row_deserializer();
        let (r, rows) = run(&mut d, b"\\N,,\"x\"\"y\"");
        r.unwrap();
        let row = &rows[0];
        assert_eq!(row.len(), 4);
        assert!(!row.is_empty());
        assert_eq!(
            row.names()
                .map(|n| n.iter().map(|s| &**s).collect::<Vec<_>>()),
            Some(vec!["a", "b", "c", "d"])
        );
        assert_eq!(row.get(0), Some(CsvField::Null));
        assert_eq!(row.get(1), Some(CsvField::Null));
        assert_eq!(
            row.get_by_name("c").and_then(CsvField::as_str),
            Some("x\"y")
        );
        assert_eq!(row.get_by_name("d"), Some(CsvField::Null));
        assert_eq!(row.get(4), None);
        assert_eq!(row.get_by_name("e"), None);
        assert_eq!(row.iter().filter(|f| f.is_null()).count(), 3);

        let mut d = csv(ErrorPolicyWire::Fail, |c| {
            c.empty_as = crate::config::CsvEmptyAs::EmptyString
        })
        .row_deserializer();
        let (r, rows) = run(&mut d, b",\xFF");
        r.unwrap();
        assert_eq!(rows[0].get(0), Some(CsvField::Value(b"")));
        assert_eq!(rows[0].get(1).and_then(CsvField::as_str), None);
        assert_eq!(
            rows[0].get(1).and_then(CsvField::as_bytes),
            Some(&b"\xFF"[..])
        );
        assert_eq!(rows[0].names(), None);
    }

    /// TSV decodes its escapes, `\N` and empty text by default.
    #[test]
    fn tsv_decodes_escapes_null_and_empty_text() {
        let mut d = TsvFormat::new(TsvFormatConfig::default())
            .unwrap()
            .serde_deserializer::<(String, Option<String>, String, String)>();
        let (r, got) = run(&mut d, b"a\\tb\\nc\t\\N\t\tO\\'Neil\n");
        r.unwrap();
        assert_eq!(
            got,
            vec![("a\tb\nc".into(), None, String::new(), "O'Neil".into())]
        );
    }
}
