//! The payload encoder a message sink writes CSV or TSV with: one record per
//! payload, on one line, read back by the same section's deserializer.

use crate::config::{CsvFormatConfig, Dialect, TsvFormatConfig};
use crate::scan::Syntax;
use crate::ser::Writer;
use serde::Serialize;
use spate_core::bytes::BytesMut;
use spate_core::config::ConfigError;
use spate_core::deser::RecFamily;
use spate_core::error::{ErrorPolicy, SinkError};
use spate_core::record::Record;
use spate_core::sink::PayloadEncoder;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

/// Writes each record as one CSV or TSV line, with no line feed, for a
/// message sink. [`CsvFormat::encoder`](crate::CsvFormat::encoder) and
/// [`TsvFormat::encoder`](crate::TsvFormat::encoder) hand it out.
///
/// `F` is the record family, such as `Owned<T>`, whose records implement
/// `Serialize`. A struct, tuple or sequence is one field per element.
///
/// # What is quoted or escaped
///
/// CSV with a `quote` quotes text that holds the delimiter, the quote, a CR or a line feed,
/// that equals `null_marker`, or that starts or ends with a space or tab, and
/// text in the first field that starts with a UTF-8 byte-order mark. Inside
/// quotes, a quote and the `escape` character are doubled. Empty text is
/// `""`. With `quote: none`, text is written as it is, and text that would not
/// read back fails the record.
///
/// TSV with `escapes` writes `\\`, `\t`, `\n`, `\r`, `\0`, `\b`, `\f` and
/// `\'`, and a delimiter other than a tab as `\xHH`. Text that starts with a
/// byte-order mark in the first field, or whose escaped form equals
/// `null_marker`, has its first byte written as `\xHH`.
///
/// Floats are written in the shortest form that reads back to the same value,
/// and a non-finite one as `NaN`, `inf` or `-inf`. Text that starts with `=`,
/// `+`, `-` or `@` is written as given.
///
/// # Errors
///
/// A record whose shape has no columns to write (a map, which a
/// `#[serde(flatten)]` struct also serializes as, a nested value, or an enum
/// variant with data) stops the pipeline when it is the first record this
/// encoder sees, since every record of most such types fails the same way.
/// After the first record it fails that record alone. A clone checks its own
/// first record.
///
/// These fail one record: a field that cannot be written so it reads back, a
/// record that writes no bytes, and a `Serialize` that returns an error.
pub struct CsvEncoder<F> {
    writer: Arc<Writer>,
    checked: bool,
    _row: PhantomData<fn(F)>,
}

impl<F> CsvEncoder<F> {
    /// Check that `dialect` can be written, and settle its write rules.
    pub(crate) fn new(dialect: &Dialect) -> Result<CsvEncoder<F>, ConfigError> {
        check_read_only(dialect)?;
        Ok(CsvEncoder {
            writer: Arc::new(Writer::new(dialect)),
            checked: false,
            _row: PhantomData,
        })
    }
}

impl<F> Clone for CsvEncoder<F> {
    fn clone(&self) -> Self {
        CsvEncoder {
            writer: Arc::clone(&self.writer),
            checked: false,
            _row: PhantomData,
        }
    }
}

impl<F> fmt::Debug for CsvEncoder<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsvEncoder")
            .field("writer", &self.writer)
            .finish_non_exhaustive()
    }
}

impl<F> PayloadEncoder<F> for CsvEncoder<F>
where
    F: RecFamily,
    for<'b> F::Rec<'b>: Serialize,
{
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        out: &mut BytesMut,
    ) -> Result<(), SinkError> {
        let first = !self.checked;
        self.checked = true;
        self.writer.record(&rec.payload, out).map_err(|e| {
            let reason = format!("cannot write the record as {}: {e}", self.writer.component);
            if e.shape && first {
                SinkError::fatal(reason)
            } else {
                SinkError::record_level(reason)
            }
        })
    }
}

/// Refuse each key only reading uses when it is set away from its default.
fn check_read_only(d: &Dialect) -> Result<(), ConfigError> {
    // Both sections share these keys' defaults.
    let csv = CsvFormatConfig::default();
    let tsv = TsvFormatConfig::default();
    let shared = [
        ("header", d.header != csv.header),
        ("columns", d.columns.is_some() != csv.columns.is_some()),
        ("ragged", d.ragged != csv.ragged),
        ("on_error", d.on_error != ErrorPolicy::from(csv.on_error)),
    ];
    let own = match d.syntax {
        Syntax::Csv(s) => ("lazy_quotes", s.lazy_quotes != csv.lazy_quotes),
        Syntax::Tsv(s) => (
            "escaped_newlines",
            s.escaped_newlines != tsv.escaped_newlines,
        ),
    };
    match shared.into_iter().chain([own]).find(|&(_, set)| set) {
        Some((key, _)) => Err(d.at.read_only(key)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CSV, CsvFormat, TSV, TsvFormat};
    use spate_core::deser::Owned;
    use spate_core::error::ErrorClass;
    use spate_test::{component_config, record};

    fn encode<F, T>(enc: &mut CsvEncoder<F>, payload: T) -> Result<String, SinkError>
    where
        F: for<'b> RecFamily<Rec<'b> = T>,
        T: Serialize,
    {
        let mut out = BytesMut::new();
        enc.encode(&record(payload), &mut out)?;
        Ok(String::from_utf8(out.to_vec()).expect("utf-8"))
    }

    fn class<F, T>(enc: &mut CsvEncoder<F>, payload: T) -> ErrorClass
    where
        F: for<'b> RecFamily<Rec<'b> = T>,
        T: Serialize,
    {
        encode(enc, payload).expect_err("refused").class()
    }

    fn csv_encoder<T>() -> CsvEncoder<Owned<T>>
    where
        T: Serialize + Send + 'static,
    {
        CsvFormat::default().encoder().expect("the default writes")
    }

    /// A shape error on the first record an encoder sees stops the pipeline,
    /// since every record of most such types fails the same way. After a
    /// record has been seen it fails that record alone, for a type whose
    /// records differ. A clone checks its own first record.
    #[test]
    fn a_shape_error_is_fatal_only_on_the_first_record() {
        use serde_json::{Value, json};
        let mut enc = csv_encoder::<Value>();
        assert_eq!(class(&mut enc, json!({ "a": 1 })), ErrorClass::Fatal);
        let mut enc = csv_encoder::<Value>();
        assert_eq!(encode(&mut enc, json!(["1", "2"])).unwrap(), "1,2");
        assert_eq!(class(&mut enc, json!({ "a": 1 })), ErrorClass::RecordLevel);
        assert_eq!(
            class(&mut enc.clone(), json!({ "a": 1 })),
            ErrorClass::Fatal
        );

        type Row = (i64, Option<Vec<u8>>);
        let mut enc = csv_encoder::<Row>();
        assert_eq!(class(&mut enc, (1, Some(vec![1]))), ErrorClass::Fatal);
        let mut enc = csv_encoder::<Row>();
        assert_eq!(encode(&mut enc, (1, None)).unwrap(), "1,\\N");
        assert_eq!(class(&mut enc, (1, Some(vec![1]))), ErrorClass::RecordLevel);
    }

    /// A text rule fails that record alone, even on the first record.
    #[test]
    fn a_text_refusal_is_record_level_on_the_first_record() {
        let mut enc: CsvEncoder<Owned<(String,)>> = CsvFormat::new(CsvFormatConfig {
            quote: None,
            ..CsvFormatConfig::default()
        })
        .unwrap()
        .encoder()
        .unwrap();
        let e = encode(&mut enc, ("a,b".to_owned(),)).expect_err("refused");
        assert_eq!(e.class(), ErrorClass::RecordLevel);
        assert_eq!(
            e.reason(),
            "cannot write the record as csv: column 0: the field holds the delimiter, a CR or a line feed, which this section cannot write"
        );
    }

    /// A payload is appended after the bytes already in `out`, which stay as
    /// they were.
    #[test]
    fn encode_appends_after_existing_bytes() {
        let mut enc = csv_encoder::<(&'static str, i64)>();
        let mut out = BytesMut::from(&b"before|"[..]);
        enc.encode(&record(("a", 1)), &mut out).unwrap();
        assert_eq!(&out[..], b"before|a,1");
    }

    /// `Debug` shows the settings and nothing of a record written.
    #[test]
    fn debug_holds_no_record_bytes() {
        let mut enc = csv_encoder::<(&'static str,)>();
        encode(&mut enc, ("secret-value",)).unwrap();
        let got = format!("{enc:?}");
        assert!(!got.contains("secret"), "{got}");
        assert!(
            got.starts_with("CsvEncoder { writer: Writer { component: \"csv\""),
            "{got}"
        );
    }

    fn csv_err(yaml: &str) -> Option<String> {
        CsvFormat::from_component_config(&component_config(CSV, yaml))
            .expect("the section reads")
            .encoder::<Owned<(i64,)>>()
            .err()
            .map(|e| e.to_string())
    }

    fn tsv_err(yaml: &str) -> Option<String> {
        TsvFormat::from_component_config(&component_config(TSV, yaml))
            .expect("the section reads")
            .encoder::<Owned<(i64,)>>()
            .err()
            .map(|e| e.to_string())
    }

    const READ_ONLY: &str =
        "only reading uses this key; leave it at its default to build an encoder";

    /// Each key only reading uses is refused set away from its default and
    /// accepted at it.
    #[test]
    fn a_read_only_key_is_refused_away_from_its_default() {
        for (yaml, key) in [
            ("header: true", "header"),
            ("columns: [a]", "columns"),
            ("ragged: pad", "ragged"),
            ("on_error: fail", "on_error"),
            ("lazy_quotes: true", "lazy_quotes"),
        ] {
            assert_eq!(
                csv_err(yaml),
                Some(format!("csv.{key}: {READ_ONLY}")),
                "{yaml}"
            );
        }
        for (yaml, key) in [
            ("header: true", "header"),
            ("columns: [a]", "columns"),
            ("ragged: pad", "ragged"),
            ("on_error: fail", "on_error"),
            ("escaped_newlines: true", "escaped_newlines"),
        ] {
            assert_eq!(
                tsv_err(yaml),
                Some(format!("tsv.{key}: {READ_ONLY}")),
                "{yaml}"
            );
        }
        let defaults = "header: false\nragged: strict\non_error: skip\n";
        assert_eq!(csv_err(&format!("{defaults}lazy_quotes: false\n")), None);
        assert_eq!(
            tsv_err(&format!("{defaults}escaped_newlines: false\n")),
            None
        );
    }

    /// The refusal starts at the section's path, whether the section sits
    /// under a sink's `encoder:` or a `deserializer:`.
    #[test]
    fn a_read_only_key_is_refused_at_the_sections_path() {
        use spate_core::config::PipelineConfig;
        use spate_core::pipeline::Pipeline;

        let cfg = PipelineConfig::from_str(
            "pipeline: { name: csv-encode, threads: 1, io_threads: 1 }\n\
             admin: { listen: none }\nmetrics: { exporter: none }\n\
             source: { memory: {} }\n\
             deserializer: { csv: { header: true } }\n\
             sinks:\n  out:\n    memory: {}\n    encoder: { csv: { header: true } }\n",
        )
        .unwrap();
        let deser = cfg.deserializer.clone().expect("a deserializer section");
        let refusal = |section| {
            CsvFormat::from_component_config(section)
                .unwrap()
                .encoder::<Owned<(i64,)>>()
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            refusal(&deser),
            format!("deserializer.csv.header: {READ_ONLY}")
        );
        let pipeline = Pipeline::from_config(cfg).unwrap();
        let section = pipeline
            .claim_encoder("out")
            .unwrap()
            .expect("an encoder block");
        assert_eq!(
            refusal(section),
            format!("sinks.out.encoder.csv.header: {READ_ONLY}")
        );
    }

    /// A space quote without `trim` writes: text holding a space is quoted
    /// with the space doubled, and empty text is two quotes.
    #[test]
    fn a_space_quote_without_trim_writes() {
        let mut enc = CsvFormat::from_component_config(&component_config(CSV, "quote: ' '"))
            .and_then(|f| f.encoder::<Owned<(&str, &str)>>())
            .expect("a space quote without trim writes");
        assert_eq!(encode(&mut enc, ("", "a b")).unwrap(), "  , a  b ");
    }
}
