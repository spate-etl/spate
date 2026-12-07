//! CSV framing under arbitrary chunking and arbitrary settings.
//!
//! The record sequence must not depend on how bytes are split across
//! `push` calls, which is what makes resume-by-record-index deterministic.
//! The target frames one stream whole and split at fuzzer-chosen offsets and
//! compares the two. The record cap comes from the input, so the cap error
//! is reached under both chunkings or neither.
//!
//! Where the framer declares a resync byte, framing the bytes through any
//! such byte and the bytes after it separately must give the whole stream's
//! records. The target cuts after a fuzzer-chosen one and compares.
//!
//! Every `push` returns, so a framer that loops on some input hangs the
//! target and the fuzzer reports a timeout.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use spate_core::framing::RecordFramer;
use spate_csv::{CsvDeserializerBuilder, CsvDeserializerConfig};

/// The CSV settings that change how a stream is cut.
#[derive(Arbitrary, Debug)]
struct Dialect {
    delimiter: u8,
    quote: Option<u8>,
    escape: Option<u8>,
    header: bool,
    quoted_newlines: bool,
    lazy_quotes: bool,
    trim: bool,
}

/// A builder for `d`, or `None` when the section would not validate.
fn builder(d: &Dialect) -> Option<CsvDeserializerBuilder> {
    let mut c = CsvDeserializerConfig::default();
    c.delimiter = char::from(d.delimiter);
    c.quote = d.quote.map(char::from);
    c.escape = d.escape.map(char::from);
    c.header = d.header;
    c.quoted_newlines = d.quoted_newlines;
    c.lazy_quotes = d.lazy_quotes;
    c.trim = d.trim;
    CsvDeserializerBuilder::new(c).ok()
}

#[derive(Arbitrary, Debug)]
struct Input {
    dialect: Dialect,
    /// One below the framer's `max_record_bytes`, so the cap is at least 1.
    max_record_bytes_minus_one: u16,
    stream: Vec<u8>,
    /// Offsets into `stream`, taken modulo its length plus one.
    cuts: Vec<u16>,
    /// Which resync byte to cut after, taken modulo their count.
    resync: u16,
}

/// Feed `chunks` through a new framer and collect every record, or the
/// error's text.
fn frame(framer: &mut dyn RecordFramer, chunks: &[&[u8]]) -> Result<Vec<Vec<u8>>, String> {
    for chunk in chunks {
        framer.push(chunk).map_err(|e| e.to_string())?;
    }
    framer.finish().map_err(|e| e.to_string())?;
    Ok(std::iter::from_fn(|| framer.pop()).collect())
}

fuzz_target!(|input: Input| {
    let Some(builder) = builder(&input.dialect) else {
        return;
    };
    let cap = usize::from(input.max_record_bytes_minus_one) + 1;
    let stream = input.stream.as_slice();
    let new = || builder.framer(cap);

    let mut cuts: Vec<usize> = input
        .cuts
        .iter()
        .map(|cut| usize::from(*cut) % (stream.len() + 1))
        .collect();
    cuts.sort_unstable();
    let mut chunks: Vec<&[u8]> = Vec::with_capacity(cuts.len() + 1);
    let mut start = 0;
    for cut in cuts {
        chunks.push(&stream[start..cut]);
        start = cut;
    }
    chunks.push(&stream[start..]);

    let whole = frame(&mut new(), &[stream]);
    assert_eq!(
        whole,
        frame(&mut new(), &chunks),
        "framing of {stream:02x?} under {:?} at cap {cap} depends on the chunking",
        input.dialect
    );

    let Some(delimiter) = new().resync_delimiter() else {
        return;
    };
    let delimiters: Vec<usize> = (0..stream.len())
        .filter(|&d| stream[d] == delimiter)
        .collect();
    if let (Ok(whole), false) = (&whole, delimiters.is_empty()) {
        let d = delimiters[usize::from(input.resync) % delimiters.len()];
        let mut halves = frame(&mut new(), &[&stream[..=d]]).expect("a prefix of a clean stream");
        halves.extend(frame(&mut new(), &[&stream[d + 1..]]).expect("a suffix of a clean stream"));
        assert_eq!(
            &halves, whole,
            "framing of {stream:02x?} under {:?} changes when cut after byte {d}",
            input.dialect
        );
    }
});
