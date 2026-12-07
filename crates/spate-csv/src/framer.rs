//! Streaming CSV and TSV record framing.
//!
//! [`CsvFramer`] and [`TsvFramer`] cut a byte stream, such as an object an
//! object source streams, into records, so the source can hand the
//! deserializer one record per payload. Build one from the section's builder,
//! so the framer and the deserializer read the same settings:
//!
//! ```
//! use spate_csv::{CsvDeserializerBuilder, CsvDeserializerConfig};
//!
//! let builder = CsvDeserializerBuilder::new(CsvDeserializerConfig::default())?;
//! let max_record_bytes = 64 << 20;
//! let factory = move || {
//!     Box::new(builder.framer(max_record_bytes)) as Box<dyn spate_core::framing::RecordFramer>
//! };
//! # let _ = factory();
//! # Ok::<(), spate_core::config::ConfigError>(())
//! ```
//!
//! Framing rules (pinned: changing one changes record indexes, which breaks
//! resume for a source that checkpoints by index):
//!
//! - A line feed ends a record unless it sits inside a quoted CSV field with
//!   `quoted_newlines: true`, or follows a TSV backslash with
//!   `escaped_newlines: true`. A quote opens a quoted field only as the
//!   field's first byte.
//! - A UTF-8 byte-order mark at the start of any record is skipped.
//! - A record with no bytes before its line ending, after a byte-order mark,
//!   is blank: it is skipped and takes no index.
//! - With `header: true` the first record is the header. It takes no index,
//!   and when `columns` is set it must match them.
//! - An unterminated final record is a record.
//! - Each record keeps its line ending, which the deserializer reads as the
//!   record's own.
//! - A record is at most `max_record_bytes` bytes, not counting its line
//!   feed or the CR before it.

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
}

/// `a + b`, or `None` past `usize::MAX`.
pub(crate) fn checked_len(a: usize, b: usize) -> Option<usize> {
    a.checked_add(b)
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
        let len = checked_len(self.partial.len(), body.len()).ok_or_else(|| self.too_long())?;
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
        let mut rest = bytes;
        while let Some(lf) = self.cutter.next_end(rest) {
            self.extend(&rest[..=lf], true)?;
            self.complete()?;
            rest = &rest[lf + 1..];
        }
        self.extend(rest, false)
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
/// The [module documentation](self) states its rules.
#[derive(Debug)]
pub struct CsvFramer(pub(crate) Framer);

/// TSV record framing as a streaming [`RecordFramer`], built with
/// [`TsvDeserializerBuilder::framer`](crate::TsvDeserializerBuilder::framer).
/// The [module documentation](self) states its rules.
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
