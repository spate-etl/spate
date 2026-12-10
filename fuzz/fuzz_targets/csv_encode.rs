//! CSV encoding of arbitrary records under arbitrary settings.
//!
//! A record is encoded with the section's `CsvEncoder`. It must not panic.
//! When it writes, the payload holds no trailing line feed, and the same
//! section's `Single` deserializer must read it back to the same record,
//! floats compared by their bits and NaN by `is_nan`.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use serde::{Deserialize, Serialize};
use spate_core::bytes::BytesMut;
use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, EmitRecord, Owned};
use spate_core::record::{Flow, PartitionId, RawPayload, Record, RecordMeta};
use spate_core::sink::PayloadEncoder;
use spate_csv::{CsvEmptyAs, CsvFormat, CsvFormatConfig};

fn empty_as(n: u8) -> CsvEmptyAs {
    match n % 3 {
        0 => CsvEmptyAs::Null,
        1 => CsvEmptyAs::Default,
        _ => CsvEmptyAs::EmptyString,
    }
}

/// The CSV settings the encoder reads. The keys only reading uses stay at
/// their defaults, which the encoder requires.
#[derive(Arbitrary, Debug)]
struct Dialect {
    delimiter: u8,
    quote: Option<u8>,
    escape: Option<u8>,
    null_marker: Option<String>,
    empty_as: u8,
    quoted_newlines: bool,
    trim: bool,
}

/// A format for `d`, or `None` when the section would not validate.
fn format(d: &Dialect) -> Option<CsvFormat> {
    let mut c = CsvFormatConfig::default();
    c.delimiter = char::from(d.delimiter);
    c.quote = d.quote.map(char::from);
    c.escape = d.escape.map(char::from);
    c.null_marker.clone_from(&d.null_marker);
    c.empty_as = empty_as(d.empty_as);
    c.quoted_newlines = d.quoted_newlines;
    c.trim = d.trim;
    CsvFormat::new(c).ok()
}

/// A record of the field kinds a typed row holds.
#[derive(Arbitrary, Clone, Debug, Serialize, Deserialize)]
struct Rec {
    text: String,
    opt: Option<String>,
    int: i64,
    float: f64,
    flag: bool,
    small: Option<u8>,
}

impl PartialEq for Rec {
    fn eq(&self, o: &Rec) -> bool {
        let float = if self.float.is_nan() {
            o.float.is_nan()
        } else {
            self.float.to_bits() == o.float.to_bits()
        };
        float
            && self.text == o.text
            && self.opt == o.opt
            && self.int == o.int
            && self.flag == o.flag
            && self.small == o.small
    }
}

#[derive(Arbitrary, Debug)]
struct Input {
    dialect: Dialect,
    rec: Rec,
}

/// Keeps each record's payload.
struct Collect(Vec<Rec>);

impl EmitRecord<'_, Rec> for Collect {
    fn emit(&mut self, rec: Record<Rec>) -> Flow {
        self.0.push(rec.payload);
        Flow::Continue
    }
}

fuzz_target!(|input: Input| {
    let Some(format) = format(&input.dialect) else {
        return;
    };
    let Ok(mut encoder) = format.encoder::<Owned<Rec>>() else {
        return;
    };
    let (ack, _rx) = AckRef::test_pair();
    let record = Record {
        payload: input.rec.clone(),
        meta: RecordMeta {
            partition: PartitionId(0),
            offset: 0,
            event_time_ms: 0,
            key_hash: None,
        },
        ack: ack.clone(),
    };
    let mut out = BytesMut::new();
    if encoder.encode(&record, &mut out).is_err() {
        return;
    }
    assert!(!out.ends_with(b"\n"), "a payload ends in a line feed");
    let mut got = Collect(Vec::new());
    let raw = RawPayload::new(&out, PartitionId(0), 0, 0);
    let mut reader = format.serde_deserializer::<Rec>();
    let read = reader.deserialize(&raw, &ack, &mut got);
    assert!(read.is_ok(), "a written payload fails to read: {out:?}");
    assert_eq!(
        got.0,
        [input.rec],
        "the payload reads back as another record: {out:?}"
    );
});
