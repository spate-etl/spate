//! Streaming CSV and TSV record framing: [`CsvFramer`] and [`TsvFramer`].

use crate::config::Dialect;
use crate::field;
use crate::scan::{self, RecordCutter, RecordSpan, Span};
use spate_core::framing::RecordFramer;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

/// The framer behind [`CsvFramer`] and [`TsvFramer`].
#[derive(Debug)]
pub(crate) struct Framer {
    dialect: Arc<Dialect>,
    cutter: RecordCutter,
    /// The current record's bytes so far.
    partial: Vec<u8>,
    /// Completed records, in order.
    ready: VecDeque<Vec<u8>>,
    decoded_bytes: u64,
    max_record_bytes: usize,
    /// The header is still to come.
    header_pending: bool,
    spans: Vec<Span>,
    records: Vec<RecordSpan>,
    scratch: Vec<u8>,
    /// The record ends in the chunk being pushed, kept between pushes for
    /// its capacity: one entry per byte of the largest chunk at most.
    ends: Vec<usize>,
}

impl Framer {
    pub(crate) fn new(dialect: Arc<Dialect>, max_record_bytes: usize) -> Framer {
        Framer {
            cutter: RecordCutter::new(dialect.syntax),
            header_pending: dialect.header,
            dialect,
            partial: Vec::new(),
            ready: VecDeque::new(),
            decoded_bytes: 0,
            max_record_bytes,
            spans: Vec::new(),
            records: Vec::new(),
            scratch: Vec::new(),
            ends: Vec::new(),
        }
    }

    /// Extend the current record with `bytes`, holding its bytes before the
    /// line feed to the cap. `terminated` says `bytes` ends with the record's
    /// line feed.
    fn extend(&mut self, bytes: &[u8], terminated: bool) -> io::Result<()> {
        let body = if terminated {
            &bytes[..bytes.len() - 1]
        } else {
            bytes
        };
        let len = self
            .partial
            .len()
            .checked_add(body.len())
            .ok_or_else(|| self.too_long())?;
        if len > self.max_record_bytes {
            self.check_past_cap(len, body)?;
        }
        self.partial.extend_from_slice(bytes);
        Ok(())
    }

    /// The cap check for a record of `len` bytes, past `max_record_bytes`. A
    /// CR before the record's line feed does not count, so a record one byte
    /// past the cap that ends in CR still fits until a byte other than its
    /// line feed follows.
    #[cold]
    #[inline(never)]
    fn check_past_cap(&self, len: usize, body: &[u8]) -> io::Result<()> {
        let last = body.last().or(self.partial.last());
        if len - 1 == self.max_record_bytes && last == Some(&b'\r') {
            return Ok(());
        }
        Err(self.too_long())
    }

    fn too_long(&self) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "a {} record exceeds the configured max_record_bytes ({})",
                self.dialect.component, self.max_record_bytes
            ),
        )
    }

    /// Complete the current record: skip it when blank, take it as the
    /// header when one is due, or queue it.
    fn complete(&mut self) -> io::Result<()> {
        let record = std::mem::take(&mut self.partial);
        if scan::is_blank(&record[scan::skip_bom(&record, 0)..]) {
            return Ok(());
        }
        if self.header_pending {
            self.header_pending = false;
            return field::header_record(
                &self.dialect,
                &record,
                &mut self.spans,
                &mut self.records,
                &mut self.scratch,
            )
            .map(|_| ())
            .map_err(|fault| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: {fault}", self.dialect.component),
                )
            });
        }
        self.ready.push_back(record);
        Ok(())
    }

    fn push(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.decoded_bytes = self.decoded_bytes.saturating_add(bytes.len() as u64);
        let mut ends = std::mem::take(&mut self.ends);
        ends.clear();
        self.cutter.ends(bytes, &mut ends);
        let mut start = 0;
        let mut cut = || {
            for &lf in &ends {
                self.extend(&bytes[start..=lf], true)?;
                self.complete()?;
                start = lf + 1;
            }
            self.extend(&bytes[start..], false)
        };
        let result = cut();
        self.ends = ends;
        result
    }

    fn finish(&mut self) -> io::Result<()> {
        if self.partial.is_empty() {
            return Ok(());
        }
        // Unterminated, so a CR at its end is data and counts.
        if self.partial.len() > self.max_record_bytes {
            self.partial.clear();
            return Err(self.too_long());
        }
        self.complete()
    }
}

/// CSV record framing as a streaming [`RecordFramer`], built with
/// [`CsvDeserializerBuilder::framer`](crate::CsvDeserializerBuilder::framer).
///
/// [`CsvFramer`] and [`TsvFramer`] cut a byte stream, such as an object an
/// object source streams, into records, so the source can hand the
/// deserializer one record per payload. Build one from the section's builder,
/// so the framer and the deserializer read the same settings:
///
/// ```
/// use spate_csv::{CsvDeserializerBuilder, CsvDeserializerConfig};
///
/// let builder = CsvDeserializerBuilder::new(CsvDeserializerConfig::default())?;
/// let max_record_bytes = 64 << 20;
/// let factory = move || {
///     Box::new(builder.framer(max_record_bytes)) as Box<dyn spate_core::framing::RecordFramer>
/// };
/// # let _ = factory();
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
///
/// Framing rules (pinned: changing one changes record indexes, which breaks
/// resume for a source that checkpoints by index):
///
/// - A line feed ends a record unless it sits inside a quoted CSV field with
///   `quoted_newlines: true`, or follows a TSV backslash with
///   `escaped_newlines: true`. A quote opens a quoted field only as the
///   field's first byte.
/// - A UTF-8 byte-order mark at the start of any record is skipped.
/// - A record with no bytes before its line ending, after a byte-order mark,
///   is blank: it is skipped and takes no index.
/// - With `header: true` the first record is the header. It takes no index.
///   A header that is malformed or not UTF-8 text fails the stream, and so
///   does one that differs from `columns` when they are set.
/// - An unterminated final record is a record.
/// - Each record keeps its line ending, which the deserializer reads as the
///   record's own.
/// - A record is at most `max_record_bytes` bytes, not counting its line
///   feed or the CR before it.
#[derive(Debug)]
pub struct CsvFramer(pub(crate) Framer);

/// TSV record framing as a streaming [`RecordFramer`], built with
/// [`TsvDeserializerBuilder::framer`](crate::TsvDeserializerBuilder::framer).
/// It follows the framing rules on [`CsvFramer`].
#[derive(Debug)]
pub struct TsvFramer(pub(crate) Framer);

macro_rules! record_framer {
    ($t:ty) => {
        impl RecordFramer for $t {
            fn push(&mut self, bytes: &[u8]) -> io::Result<()> {
                self.0.push(bytes)
            }

            fn finish(&mut self) -> io::Result<()> {
                self.0.finish()
            }

            fn pop(&mut self) -> Option<Vec<u8>> {
                self.0.ready.pop_front()
            }

            fn decoded_bytes(&self) -> u64 {
                self.0.decoded_bytes
            }

            /// A line feed, when every line feed ends a record and there is
            /// no header: CSV with `quoted_newlines: false` or `quote: none`,
            /// or TSV with `escaped_newlines: false`. Otherwise `None`.
            fn resync_delimiter(&self) -> Option<u8> {
                self.0.dialect.resync_delimiter()
            }
        }
    };
}

record_framer!(CsvFramer);
record_framer!(TsvFramer);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{
        CsvDeserializerBuilder, CsvDeserializerConfig, TsvDeserializerBuilder,
        TsvDeserializerConfig,
    };
    use crate::scan::tests::{arb_stream, chunked};
    use proptest::prelude::*;

    const CAP: usize = 1 << 20;

    fn csv(cfg: CsvDeserializerConfig, cap: usize) -> Box<dyn RecordFramer> {
        Box::new(CsvDeserializerBuilder::new(cfg).unwrap().framer(cap))
    }

    fn tsv(cfg: TsvDeserializerConfig, cap: usize) -> Box<dyn RecordFramer> {
        Box::new(TsvDeserializerBuilder::new(cfg).unwrap().framer(cap))
    }

    /// Feed `chunks` through `f` and collect every record, or the error.
    fn frame_all(mut f: Box<dyn RecordFramer>, chunks: &[&[u8]]) -> io::Result<Vec<Vec<u8>>> {
        for chunk in chunks {
            f.push(chunk)?;
        }
        f.finish()?;
        let mut out = Vec::new();
        while let Some(r) = f.pop() {
            out.push(r);
        }
        Ok(out)
    }

    fn whole(f: Box<dyn RecordFramer>, stream: &[u8]) -> Vec<Vec<u8>> {
        frame_all(f, &[stream]).unwrap()
    }

    /// A framer for each section shape the rules branch on.
    fn arb_framer() -> impl Strategy<Value = (String, bool)> {
        (0..6usize, any::<bool>()).prop_map(|(i, header)| {
            (
                ["csv", "csv-lf", "csv-none", "tsv", "tsv-lf", "tsv-raw"][i].to_owned(),
                header,
            )
        })
    }

    fn build(kind: &str, header: bool) -> Box<dyn RecordFramer> {
        match kind {
            "csv" => csv(
                CsvDeserializerConfig {
                    header,
                    ..Default::default()
                },
                CAP,
            ),
            "csv-lf" => csv(
                CsvDeserializerConfig {
                    header,
                    quoted_newlines: false,
                    ..Default::default()
                },
                CAP,
            ),
            "csv-none" => csv(
                CsvDeserializerConfig {
                    header,
                    quote: None,
                    ..Default::default()
                },
                CAP,
            ),
            "tsv" => tsv(
                TsvDeserializerConfig {
                    header,
                    escaped_newlines: true,
                    ..Default::default()
                },
                CAP,
            ),
            "tsv-lf" => tsv(
                TsvDeserializerConfig {
                    header,
                    ..Default::default()
                },
                CAP,
            ),
            _ => tsv(
                TsvDeserializerConfig {
                    header,
                    escapes: false,
                    ..Default::default()
                },
                CAP,
            ),
        }
    }

    proptest! {
        /// The records do not depend on how the stream is split across
        /// `push` calls.
        #[test]
        fn records_do_not_depend_on_chunking(
            (kind, header) in arb_framer(),
            stream in arb_stream(),
            cuts in proptest::collection::vec(any::<usize>(), 0..6),
        ) {
            let chunks = chunked(&stream, &cuts);
            let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
            let fed = frame_all(build(&kind, header), &chunks).map_err(|e| e.to_string());
            let one = frame_all(build(&kind, header), &[&stream]).map_err(|e| e.to_string());
            prop_assert_eq!(fed, one);
        }

        /// Where a framer declares a resync byte, framing the stream up to
        /// and including any such byte, then the rest with a fresh framer,
        /// gives the records of the whole.
        #[test]
        fn a_declared_resync_byte_splits_the_stream_cleanly(
            (kind, header) in arb_framer(),
            stream in arb_stream(),
        ) {
            let Some(delim) = build(&kind, header).resync_delimiter() else {
                return Ok(());
            };
            let all = whole(build(&kind, header), &stream);
            for d in (0..stream.len()).filter(|&d| stream[d] == delim) {
                let mut parts = whole(build(&kind, header), &stream[..=d]);
                parts.extend(whole(build(&kind, header), &stream[d + 1..]));
                prop_assert_eq!(&parts, &all, "split after byte {}", d);
            }
        }
    }

    /// A resync byte is declared exactly when every line feed ends a record
    /// and there is no header.
    #[test]
    fn only_line_framings_without_a_header_declare_a_resync_byte() {
        for (kind, header, want) in [
            ("csv", false, None),
            ("csv-lf", false, Some(b'\n')),
            ("csv-lf", true, None),
            ("csv-none", false, Some(b'\n')),
            ("tsv", false, None),
            ("tsv-lf", false, Some(b'\n')),
            ("tsv-lf", true, None),
            ("tsv-raw", false, Some(b'\n')),
        ] {
            assert_eq!(
                build(kind, header).resync_delimiter(),
                want,
                "{kind} header={header}"
            );
        }
    }

    /// Each record keeps its line ending; blank lines and the header are not
    /// records.
    #[test]
    fn records_keep_their_line_endings_and_skip_blanks_and_the_header() {
        let got = whole(
            csv(
                CsvDeserializerConfig {
                    header: true,
                    ..Default::default()
                },
                CAP,
            ),
            b"h1,h2\r\n\r\na,\"b\nc\"\r\n\xEF\xBB\xBF\nd,e",
        );
        assert_eq!(got, vec![b"a,\"b\nc\"\r\n".to_vec(), b"d,e".to_vec()]);
        assert!(
            whole(
                csv(
                    CsvDeserializerConfig {
                        header: true,
                        ..Default::default()
                    },
                    CAP
                ),
                b"h\n"
            )
            .is_empty()
        );
        assert!(whole(csv(CsvDeserializerConfig::default(), CAP), b"").is_empty());
    }

    /// A bad header fails the stream with text that names positions only:
    /// one that differs from `columns`, and, with or without `columns`, one
    /// that is malformed or not UTF-8 text.
    #[test]
    fn a_header_is_checked_against_columns() {
        let cfg = |columns: &[&str]| CsvDeserializerConfig {
            header: true,
            columns: Some(columns.iter().map(|c| (*c).to_owned()).collect()),
            ..Default::default()
        };
        assert_eq!(
            whole(csv(cfg(&["a", "b"]), CAP), b"a,b\n1,2\n"),
            vec![b"1,2\n".to_vec()]
        );
        let err = frame_all(csv(cfg(&["a", "c"]), CAP), &[b"a,secret\n1,2\n"]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "csv: header column 1 differs from `columns`"
        );
        let err = frame_all(csv(cfg(&["a"]), CAP), &[b"a,b\n"]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "csv: the header has 2 columns and `columns` names 1"
        );
        let err = frame_all(csv(cfg(&["a"]), CAP), &[b"\"a\n"]).unwrap_err();
        assert_eq!(
            err.to_string(),
            "csv: header column 0: a quoted field has no closing quote"
        );
        let no_columns = CsvDeserializerConfig {
            header: true,
            ..Default::default()
        };
        let err = frame_all(csv(no_columns, CAP), &[b"a,\xff\n1,2\n"]).unwrap_err();
        assert_eq!(err.to_string(), "csv: header column 1 is not UTF-8 text");
    }

    /// A record of exactly `max_record_bytes` bytes passes, with or without
    /// a CR before its line feed, and one byte more fails without quoting
    /// the record.
    #[test]
    fn the_cap_holds_at_its_bound() {
        let at = |stream: &[u8]| frame_all(csv(CsvDeserializerConfig::default(), 4), &[stream]);
        assert_eq!(at(b"abcd\n").unwrap(), vec![b"abcd\n".to_vec()]);
        assert_eq!(at(b"abcd\r\n").unwrap(), vec![b"abcd\r\n".to_vec()]);
        assert_eq!(at(b"abcd").unwrap(), vec![b"abcd".to_vec()]);
        for over in [&b"abcde\n"[..], b"abcd\rx\n", b"abcde", b"abcd\r"] {
            let err = at(over).unwrap_err();
            assert_eq!(
                err.to_string(),
                "a csv record exceeds the configured max_record_bytes (4)"
            );
        }
        // The same bound, fed a byte at a time.
        let mut f = csv(CsvDeserializerConfig::default(), 4);
        for b in b"abcd\r" {
            f.push(&[*b]).unwrap();
        }
        assert!(f.push(b"x").is_err());
    }

    /// Empty pushes, a byte at a time and a second `finish` all return, and
    /// change nothing.
    /// The record-end buffer grows to one chunk's line feeds and keeps that
    /// size: ten more chunks of the same size leave its capacity as it was,
    /// on the stateful CSV cut and on the TSV cut at every line feed.
    #[test]
    fn the_record_end_buffer_holds_one_chunk_at_most() {
        let csv = CsvDeserializerBuilder::new(CsvDeserializerConfig::default()).unwrap();
        let tsv = TsvDeserializerBuilder::new(TsvDeserializerConfig::default()).unwrap();
        for (dialect, row) in [
            (&csv.dialect, &b"a,b\n"[..]),
            (&tsv.dialect, &b"a\tb\n"[..]),
        ] {
            let chunk = row.repeat(1000);
            let mut f = Framer::new(Arc::clone(dialect), CAP);
            f.push(&chunk).unwrap();
            assert_eq!(f.ready.len(), 1000);
            let held = f.ends.capacity();
            for _ in 0..10 {
                f.ready.clear();
                f.push(&chunk).unwrap();
                assert_eq!(f.ready.len(), 1000);
            }
            assert_eq!(f.ends.capacity(), held, "{}", dialect.component);
        }
    }

    #[test]
    fn the_framer_progresses_on_any_input() {
        let mut f = csv(CsvDeserializerConfig::default(), CAP);
        f.push(&[]).unwrap();
        for b in b"a,\"b\nc\"\nd" {
            f.push(&[*b]).unwrap();
            f.push(&[]).unwrap();
        }
        f.finish().unwrap();
        f.finish().unwrap();
        assert_eq!(f.decoded_bytes(), 9);
        let mut out = Vec::new();
        while let Some(r) = f.pop() {
            out.push(r);
        }
        assert_eq!(out, vec![b"a,\"b\nc\"\n".to_vec(), b"d".to_vec()]);
    }
}
