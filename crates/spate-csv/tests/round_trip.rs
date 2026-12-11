//! The encoder against the reader: every record a dialect can write reads
//! back as itself, on its own through a `Single` deserializer and, with the
//! payloads joined by line feeds, through the framer and then the
//! deserializer.
//!
//! The dialects and records are drawn from what the encoder documents it
//! writes, so an encode that fails is a refusal where quoting or escaping
//! would do. Each refusal has its own unit test beside the writer.

use proptest::prelude::*;
use serde::{Deserialize, Serialize};
use spate_core::bytes::BytesMut;
use spate_core::config::ConfigError;
use spate_core::deser::{Deserializer, Owned};
use spate_core::framing::RecordFramer;
use spate_core::sink::PayloadEncoder;
use spate_csv::{CsvEmptyAs, CsvFormat, CsvFormatConfig, TsvFormat, TsvFormatConfig};
use spate_test::{EmitCollector, ack_ref, raw_payload, record};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Rec {
    a: String,
    b: Option<String>,
    n: i64,
    f: f64,
    flag: bool,
}

impl PartialEq for Rec {
    fn eq(&self, o: &Rec) -> bool {
        let same_float = if self.f.is_nan() {
            o.f.is_nan()
        } else {
            self.f.to_bits() == o.f.to_bits()
        };
        self.a == o.a && self.b == o.b && self.n == o.n && same_float && self.flag == o.flag
    }
}

/// What the writer needs to know of a dialect to tell which values it
/// documents as writable.
#[derive(Clone, Debug)]
struct Rules {
    delimiter: char,
    /// CSV with a quote: any byte is writable, LF only under
    /// `quoted_newlines`.
    quoted: Option<bool>,
    /// TSV with escapes: any byte is writable.
    escaped: bool,
    trim: bool,
    marker: Option<String>,
    empty_as: CsvEmptyAs,
}

#[derive(Clone, Debug)]
enum Dialect {
    Csv(CsvFormatConfig),
    Tsv(TsvFormatConfig),
}

impl Dialect {
    fn rules(&self) -> Rules {
        match self {
            Dialect::Csv(c) => Rules {
                delimiter: c.delimiter,
                quoted: c.quote.map(|_| c.quoted_newlines),
                escaped: false,
                trim: c.trim,
                marker: c.null_marker.clone(),
                empty_as: c.empty_as,
            },
            Dialect::Tsv(c) => Rules {
                delimiter: c.delimiter,
                quoted: None,
                escaped: c.escapes,
                trim: false,
                marker: c.null_marker.clone(),
                empty_as: c.empty_as,
            },
        }
    }
}

const BOM: char = '\u{feff}';

impl Rules {
    /// Whether text is written with no quoting or escape to fall back on.
    fn raw(&self) -> bool {
        self.quoted.is_none() && !self.escaped
    }

    /// Whether an empty field reads back as empty text.
    fn empty_is_text(&self, in_option: bool) -> bool {
        if self.quoted.is_some() {
            return true;
        }
        match self.empty_as {
            CsvEmptyAs::EmptyString => true,
            CsvEmptyAs::Default => !in_option,
            _ => false,
        }
    }

    /// Whether `t` is written as it is in a dialect with no quoting or
    /// escape.
    fn raw_ok(&self, t: &str, column: usize) -> bool {
        let blanks = |c: Option<char>| matches!(c, Some(' ' | '\t'));
        !t.contains([self.delimiter, '\r', '\n'])
            && self.marker.as_deref() != Some(t)
            && !(column == 0 && t.starts_with(BOM))
            && !(self.trim && (blanks(t.chars().next()) || blanks(t.chars().last())))
    }

    /// `t` changed only where the dialect documents it as unwritable.
    fn text(&self, mut t: String, column: usize, in_option: bool) -> String {
        if self.raw() {
            t.retain(|c| c != self.delimiter && c != '\r' && c != '\n');
            loop {
                let before = t.len();
                if self.trim {
                    t = t.trim_matches([' ', '\t']).to_owned();
                }
                if column == 0 {
                    t = t.trim_start_matches(BOM).to_owned();
                }
                if t.len() == before {
                    break;
                }
            }
            // No drawn delimiter is `z`.
            if self.marker.as_deref() == Some(t.as_str()) {
                t.push('z');
            }
        }
        if self.quoted == Some(false) {
            t.retain(|c| c != '\n');
        }
        if t.is_empty() && !self.empty_is_text(in_option) {
            t.push('e');
        }
        t
    }

    fn rec(&self, r: Rec) -> Rec {
        // With no marker, `None` is an unquoted empty field, which reads
        // back as `None` unless empty fields are text.
        let none_ok = self.marker.is_some() || self.empty_as != CsvEmptyAs::EmptyString;
        let b = match r.b {
            Some(b) => Some(self.text(b, 1, true)),
            None if none_ok => None,
            None => Some(self.text("n".to_owned(), 1, true)),
        };
        let (mut n, mut f, mut flag) = (r.n, r.f, r.flag);
        if self.raw() {
            // A number or a bool collides with the delimiter or the marker
            // as text does; take a value that does not.
            if !self.raw_ok(itoa::Buffer::new().format(n), 2) {
                n = 1;
            }
            if !self.raw_ok(ryu::Buffer::new().format(f), 3) {
                f = [1.5, 1e20]
                    .into_iter()
                    .find(|&v| self.raw_ok(ryu::Buffer::new().format(v), 3))
                    .expect("one fallback writes");
            }
            if !self.raw_ok(if flag { "true" } else { "false" }, 4) {
                flag = !flag;
            }
        }
        Rec {
            a: self.text(r.a, 0, false),
            b,
            n,
            f,
            flag,
        }
    }
}

fn arb_csv() -> impl Strategy<Value = Dialect> {
    (
        prop::sample::select(vec![',', ';', '|', '\t', '.', '-', ' ']),
        prop::sample::select(vec![Some('"'), Some('\''), None]),
        any::<bool>(),
        prop::sample::select(vec![None, Some("\\N"), Some("NULL"), Some("0")]),
        prop::sample::select(vec![
            CsvEmptyAs::Null,
            CsvEmptyAs::EmptyString,
            CsvEmptyAs::Default,
        ]),
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(
            |(delimiter, quote, escape, marker, empty_as, quoted_newlines, trim)| {
                let mut c = CsvFormatConfig::default();
                c.delimiter = delimiter;
                c.quote = quote;
                c.escape = (escape && quote.is_some() && delimiter != '\\').then_some('\\');
                c.null_marker = marker.map(str::to_owned);
                c.empty_as = empty_as;
                c.quoted_newlines = quoted_newlines;
                c.trim = trim && !matches!(delimiter, ' ' | '\t');
                Dialect::Csv(c)
            },
        )
}

fn arb_tsv() -> impl Strategy<Value = Dialect> {
    (
        // Escape letters and `x` included: a backslash takes the next byte,
        // so `\n` or `\x2C` stays one field. A digit is never a delimiter
        // the writer can escape, so it is left out.
        prop::sample::select(vec!['\t', ',', '|', 'n', 't', 'x', 'N', '\'']),
        any::<bool>(),
        prop::sample::select(vec![None, Some("\\N"), Some("NULL"), Some("0")]),
        prop::sample::select(vec![
            CsvEmptyAs::Null,
            CsvEmptyAs::EmptyString,
            CsvEmptyAs::Default,
        ]),
    )
        .prop_map(|(delimiter, escapes, marker, empty_as)| {
            let mut c = TsvFormatConfig::default();
            c.delimiter = delimiter;
            c.escapes = escapes;
            // A marker holding the delimiter is refused at startup.
            c.null_marker = marker.filter(|m| !m.contains(delimiter)).map(str::to_owned);
            c.empty_as = empty_as;
            Dialect::Tsv(c)
        })
}

/// Text over every byte a writer treats apart.
fn arb_text() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop::sample::select(vec![
            ",", ";", "|", ".", "-", "\t", " ", "\"", "'", "\\", "\r", "\n", "\r\n", "\u{feff}",
            "\0", "\u{8}", "\u{c}", "a", "n", "t", "x", "N", "NULL", "\\N", "0", "é",
        ]),
        0..6,
    )
    .prop_map(|parts| parts.concat())
}

fn arb_rec() -> impl Strategy<Value = Rec> {
    (
        arb_text(),
        prop::option::of(arb_text()),
        any::<i64>(),
        prop_oneof![
            any::<f64>(),
            Just(f64::NAN),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            Just(-0.0),
            Just(1e300),
            Just(5e-324),
        ],
        any::<bool>(),
    )
        .prop_map(|(a, b, n, f, flag)| Rec { a, b, n, f, flag })
}

/// The dialect's encoder, `Single` deserializer and framer.
struct Halves {
    encoder: Box<dyn PayloadEncoder<Owned<Rec>>>,
    single: Box<dyn Deserializer<Owned<Rec>>>,
    framer: Box<dyn RecordFramer>,
}

fn halves(d: &Dialect) -> Result<Halves, ConfigError> {
    Ok(match d {
        Dialect::Csv(c) => {
            let f = CsvFormat::new(c.clone())?;
            Halves {
                encoder: Box::new(f.encoder::<Owned<Rec>>()?),
                single: Box::new(f.serde_deserializer::<Rec>()),
                framer: f.framer_factory(1 << 20)(),
            }
        }
        Dialect::Tsv(c) => {
            let f = TsvFormat::new(c.clone())?;
            Halves {
                encoder: Box::new(f.encoder::<Owned<Rec>>()?),
                single: Box::new(f.serde_deserializer::<Rec>()),
                framer: f.framer_factory(1 << 20)(),
            }
        }
    })
}

fn decode(d: &mut dyn Deserializer<Owned<Rec>>, payload: &[u8]) -> Result<Vec<Rec>, String> {
    let mut out = EmitCollector::new();
    d.deserialize(&raw_payload(payload), &ack_ref(), &mut out)
        .map_err(|e| e.reason().to_owned())?;
    Ok(out.records.into_iter().map(|r| r.payload).collect())
}

fn round_trip(d: &Dialect, recs: Vec<Rec>) -> Result<(), TestCaseError> {
    // The reader's own validation decides which dialects exist.
    let Ok(mut h) = halves(d) else {
        let read = match d {
            Dialect::Csv(c) => CsvFormat::new(c.clone()).map(drop),
            Dialect::Tsv(c) => TsvFormat::new(c.clone()).map(drop),
        };
        prop_assert!(
            read.is_err(),
            "a readable dialect the encoder refuses: {d:?}"
        );
        return Ok(());
    };
    let rules = d.rules();
    let recs: Vec<Rec> = recs.into_iter().map(|r| rules.rec(r)).collect();
    let mut joined = Vec::new();
    for rec in &recs {
        let mut out = BytesMut::new();
        h.encoder
            .encode(&record(rec.clone()), &mut out)
            .map_err(|e| {
                TestCaseError::fail(format!("{rec:?} refused under {d:?}: {}", e.reason()))
            })?;
        prop_assert!(
            !out.ends_with(b"\n"),
            "a payload ends in a line feed: {out:?}"
        );
        let got = decode(&mut *h.single, &out)
            .map_err(|e| TestCaseError::fail(format!("{out:?} under {d:?}: {e}")))?;
        prop_assert_eq!(&got, &vec![rec.clone()], "payload {:?} under {:?}", out, d);
        joined.extend_from_slice(&out);
        joined.push(b'\n');
    }
    h.framer
        .push(&joined)
        .and_then(|()| h.framer.finish())
        .map_err(|e| TestCaseError::fail(format!("framer: {e} under {d:?}")))?;
    let mut framed = Vec::new();
    while let Some(line) = h.framer.pop() {
        let got = decode(&mut *h.single, &line)
            .map_err(|e| TestCaseError::fail(format!("{line:?} under {d:?}: {e}")))?;
        framed.extend(got);
    }
    prop_assert_eq!(framed, recs, "joined {:?} under {:?}", joined, d);
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn csv_records_read_back(d in arb_csv(), recs in prop::collection::vec(arb_rec(), 1..6)) {
        round_trip(&d, recs)?;
    }

    #[test]
    fn tsv_records_read_back(d in arb_tsv(), recs in prop::collection::vec(arb_rec(), 1..6)) {
        round_trip(&d, recs)?;
    }
}
