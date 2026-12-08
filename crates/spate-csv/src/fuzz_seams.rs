//! Entry points the fuzz targets need into work this crate does not
//! otherwise expose.
//!
//! Behind the off-by-default `testing` feature and `#[doc(hidden)]`, so it
//! is not part of this crate's semver surface and no consumer of the `spate`
//! facade can see it. It exports functions over this crate's public
//! builders, and no type of its own.

use crate::config::{CsvDeserializerBuilder, TsvDeserializerBuilder};
use crate::scan::{self, Memchr, Needles, RecordCutter, Syntax};

/// Whether the search this CPU runs reads `payload` as the portable search
/// does under the builder's settings: the one-pass split, the one-record
/// split, and the stream cutter's record ends.
pub fn csv_searches_agree(builder: &CsvDeserializerBuilder, payload: &[u8]) -> bool {
    searches_agree(builder.dialect.syntax, payload)
}

/// [`csv_searches_agree`] for TSV.
pub fn tsv_searches_agree(builder: &TsvDeserializerBuilder, payload: &[u8]) -> bool {
    searches_agree(builder.dialect.syntax, payload)
}

fn searches_agree(syntax: Syntax, buf: &[u8]) -> bool {
    let n = Needles::of(syntax);
    let read = |cpu: bool, one_record: bool| {
        let (mut spans, mut records) = (Vec::new(), Vec::new());
        let portable = &mut Memchr::new(buf, n);
        match (cpu, one_record) {
            (true, false) => scan::split(buf, syntax, &mut spans, &mut records),
            (true, true) => scan::fields(buf, syntax, &mut spans, &mut records),
            (false, false) => scan::split_with(buf, syntax, portable, &mut spans, &mut records),
            (false, true) => scan::fields_with(buf, syntax, portable, &mut spans, &mut records),
        }
        (spans, records)
    };
    let cuts = |cpu: bool| {
        let mut cutter = RecordCutter::new(syntax);
        let mut ends = Vec::new();
        let mut on_end = |lf| {
            ends.push(lf);
            Ok(())
        };
        let cut = if cpu {
            cutter.cut(buf, on_end)
        } else {
            cutter.cut_with(buf, &mut Memchr::new(buf, n), &mut on_end)
        };
        cut.is_ok().then_some(ends)
    };
    read(true, false) == read(false, false)
        && read(true, true) == read(false, true)
        && (RecordCutter::every_line_feed_ends_a_record(syntax) || cuts(true) == cuts(false))
}
