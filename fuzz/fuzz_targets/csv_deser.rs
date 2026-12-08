//! CSV decoding of arbitrary bytes under arbitrary settings.
//!
//! The payload is decoded three ways under `on_error: skip`: as one
//! `Document` into `CsvRow`, cut by the framer and each record decoded
//! under `Single` into `CsvRow`, and as one `Document` into a typed
//! record. None may panic. The two untyped paths must give the same rows,
//! which holds the one-pass splitter to the framer's cut followed by the
//! per-record splitter. The typed path must keep exactly the records the
//! untyped one keeps, with the same fields under `empty_as: null`.
//! Before any of it, the SIMD search this CPU runs must cut the payload
//! into the records and fields the portable `memchr` search cuts.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use serde::Deserialize;
use spate_core::checkpoint::AckRef;
use spate_core::config::ErrorPolicyWire;
use spate_core::deser::{Deserializer, EmitRecord, Owned};
use spate_core::framing::RecordFramer;
use spate_core::record::{Flow, PartitionId, RawPayload, Record};
use spate_csv::{
    CsvDeserializerBuilder, CsvDeserializerConfig, CsvEmptyAs, CsvFraming, CsvRagged, CsvRow,
};

fn empty_as(n: u8) -> CsvEmptyAs {
    match n % 3 {
        0 => CsvEmptyAs::Null,
        1 => CsvEmptyAs::Default,
        _ => CsvEmptyAs::EmptyString,
    }
}

/// The CSV settings, with no header and no column names, so the two paths
/// compared below see the same records.
#[derive(Arbitrary, Debug)]
struct Dialect {
    delimiter: u8,
    quote: Option<u8>,
    escape: Option<u8>,
    null_marker: Option<String>,
    empty_as: u8,
    quoted_newlines: bool,
    pad: bool,
    lazy_quotes: bool,
    trim: bool,
}

/// A builder for `d`, or `None` when the section would not validate.
fn builder(d: &Dialect) -> Option<CsvDeserializerBuilder> {
    let mut c = CsvDeserializerConfig::default();
    c.delimiter = char::from(d.delimiter);
    c.quote = d.quote.map(char::from);
    c.escape = d.escape.map(char::from);
    c.null_marker.clone_from(&d.null_marker);
    c.empty_as = empty_as(d.empty_as);
    c.quoted_newlines = d.quoted_newlines;
    c.ragged = if d.pad {
        CsvRagged::Pad
    } else {
        CsvRagged::Strict
    };
    c.lazy_quotes = d.lazy_quotes;
    c.trim = d.trim;
    c.on_error = ErrorPolicyWire::Skip;
    CsvDeserializerBuilder::new(c).ok()
}

#[derive(Arbitrary, Debug)]
struct Input {
    dialect: Dialect,
    payload: Vec<u8>,
}

/// A field's bytes, read through `deserialize_byte_buf` so text that is not
/// UTF-8 decodes as it does into `CsvRow`.
#[derive(Debug, PartialEq)]
struct Bytes(Vec<u8>);

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Bytes;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<Bytes, E> {
                Ok(Bytes(v.to_vec()))
            }
        }
        d.deserialize_byte_buf(V)
    }
}

/// Keeps each record's payload.
struct Collect<T>(Vec<T>);

impl<T> EmitRecord<'_, T> for Collect<T> {
    fn emit(&mut self, rec: Record<T>) -> Flow {
        self.0.push(rec.payload);
        Flow::Continue
    }
}

fn decode<T: Send + 'static>(d: &mut dyn Deserializer<Owned<T>>, bytes: &[u8]) -> Vec<T> {
    let mut out = Collect(Vec::new());
    let raw = RawPayload::new(bytes, PartitionId(0), 0, 0);
    d.deserialize(&raw, &AckRef::test_pair().0, &mut out)
        .expect("under on_error: skip a payload never fails");
    out.0
}

fn fields(row: &CsvRow) -> Vec<Option<Vec<u8>>> {
    row.iter()
        .map(|f| f.as_bytes().map(<[u8]>::to_vec))
        .collect()
}

fuzz_target!(|input: Input| {
    let Some(builder) = builder(&input.dialect) else {
        return;
    };
    let payload = input.payload.as_slice();
    assert!(
        spate_csv::fuzz_seams::csv_searches_agree(&builder, payload),
        "the CPU's search reads the payload differently from the portable one"
    );
    let document = builder.clone().with_framing(CsvFraming::Document);

    let rows = decode(&mut document.build_row(), payload);

    let mut framer = builder.framer(usize::MAX);
    framer.push(payload).expect("no cap to exceed");
    framer.finish().expect("no cap to exceed");
    let mut single = builder.build_row();
    let per_record: Vec<CsvRow> = std::iter::from_fn(|| framer.pop())
        .flat_map(|record| decode(&mut single, &record))
        .collect();
    assert_eq!(
        rows, per_record,
        "the one-pass split differs from cut then split"
    );

    let typed: Vec<Vec<Option<Bytes>>> = decode(&mut document.build_serde(), payload);
    assert_eq!(
        typed.len(),
        rows.len(),
        "the typed and untyped paths keep different records"
    );
    if empty_as(input.dialect.empty_as) == CsvEmptyAs::Null {
        let typed: Vec<Vec<Option<Vec<u8>>>> = typed
            .into_iter()
            .map(|r| r.into_iter().map(|f| f.map(|b| b.0)).collect())
            .collect();
        let untyped: Vec<Vec<Option<Vec<u8>>>> = rows.iter().map(fields).collect();
        assert_eq!(typed, untyped);
    }
});
