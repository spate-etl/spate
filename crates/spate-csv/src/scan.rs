//! Finding the records and fields in CSV and TSV bytes.
//!
//! [`split`] cuts a payload into records and their fields in one pass.
//! [`fields`] cuts one record. [`RecordCutter`] finds where each record ends
//! in a stream fed in pieces. The three apply one set of rules, so cutting a
//! stream into records and splitting each gives what `split` gives for the
//! whole stream.
//!
//! A line feed ends a record unless it sits inside a quoted CSV field with
//! `quoted_newlines` on, or follows a TSV backslash with `escaped_newlines`
//! on. A UTF-8 byte-order mark at the start of a record is skipped. A record
//! with no bytes before its line ending is blank and is not a record.

mod block;

use std::io;

/// The UTF-8 byte-order mark.
pub(crate) const BOM: &[u8; 3] = b"\xEF\xBB\xBF";
const LF: u8 = b'\n';
const CR: u8 = b'\r';
const BACKSLASH: u8 = b'\\';

/// The structural bytes a search stops at, as a set of the bits below.
pub(crate) type Stops = u8;
const AT_DELIMITER: Stops = 1;
const AT_LF: Stops = 2;
const AT_QUOTE: Stops = 4;
const AT_ESCAPE: Stops = 8;
/// Where an unquoted field ends.
const FIELD_END: Stops = AT_DELIMITER | AT_LF;
/// Where an unquoted CSV field ends, or a bare quote in it.
const FIELD_END_OR_QUOTE: Stops = FIELD_END | AT_QUOTE;
/// Where a TSV field ends, or an escape in it.
const FIELD_END_OR_ESCAPE: Stops = FIELD_END | AT_ESCAPE;
/// Where a TSV record can end, or an escape that may keep it going.
const LF_OR_ESCAPE: Stops = AT_LF | AT_ESCAPE;
/// Where a quoted CSV field can end, or an escape in it.
const QUOTE_OR_ESCAPE: Stops = AT_QUOTE | AT_ESCAPE;
/// The same, when a line feed in a quoted field ends the record.
const LF_OR_QUOTE: Stops = AT_LF | AT_QUOTE;
/// The same, with an escape.
const LF_QUOTE_OR_ESCAPE: Stops = LF_OR_QUOTE | AT_ESCAPE;

/// `f.find(from, if pick { a } else { b })` as two calls, so each search
/// sees a constant set and [`Memchr`] picks its search when it is compiled.
#[inline(always)]
fn find_either<F: Find + ?Sized>(
    f: &mut F,
    from: usize,
    pick: bool,
    a: Stops,
    b: Stops,
) -> Option<usize> {
    if pick {
        f.find(from, a)
    } else {
        f.find(from, b)
    }
}

/// The bytes [`Stops`] names. A syntax without a quote or an escape never
/// searches for one, so its slot holds the delimiter.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Needles {
    delimiter: u8,
    quote: u8,
    escape: u8,
}

impl Needles {
    pub(crate) fn of(syntax: Syntax) -> Needles {
        match syntax {
            Syntax::Csv(s) => Needles {
                delimiter: s.delimiter,
                quote: s.quote.unwrap_or(s.delimiter),
                escape: s.escape.unwrap_or(s.delimiter),
            },
            Syntax::Tsv(s) => Needles {
                delimiter: s.delimiter,
                quote: s.delimiter,
                escape: BACKSLASH,
            },
        }
    }
}

/// A search for the next structural byte in one buffer.
pub(crate) trait Find {
    /// The index of the first byte at or after `from` that is in `stops`.
    /// `stops` names at most three bytes.
    fn find(&mut self, from: usize, stops: Stops) -> Option<usize>;
}

/// The portable search: one `memchr` call per search.
pub(crate) struct Memchr<'a> {
    buf: &'a [u8],
    n: Needles,
}

impl<'a> Memchr<'a> {
    pub(crate) fn new(buf: &'a [u8], n: Needles) -> Memchr<'a> {
        Memchr { buf, n }
    }
}

impl Find for Memchr<'_> {
    #[inline(always)]
    fn find(&mut self, from: usize, stops: Stops) -> Option<usize> {
        let rest = self.buf.get(from..)?;
        let Needles {
            delimiter: d,
            quote: q,
            escape: e,
        } = self.n;
        const DQ: Stops = AT_DELIMITER | AT_QUOTE;
        const DE: Stops = AT_DELIMITER | AT_ESCAPE;
        const DQE: Stops = DQ | AT_ESCAPE;
        // A match on the set, so a set known only at run time picks its
        // search in one jump.
        let hit = match stops {
            AT_DELIMITER => memchr::memchr(d, rest),
            AT_LF => memchr::memchr(LF, rest),
            AT_QUOTE => memchr::memchr(q, rest),
            AT_ESCAPE => memchr::memchr(e, rest),
            FIELD_END => memchr::memchr2(d, LF, rest),
            DQ => memchr::memchr2(d, q, rest),
            DE => memchr::memchr2(d, e, rest),
            LF_OR_QUOTE => memchr::memchr2(LF, q, rest),
            LF_OR_ESCAPE => memchr::memchr2(LF, e, rest),
            QUOTE_OR_ESCAPE => memchr::memchr2(q, e, rest),
            FIELD_END_OR_QUOTE => memchr::memchr3(d, LF, q, rest),
            FIELD_END_OR_ESCAPE => memchr::memchr3(d, LF, e, rest),
            DQE => memchr::memchr3(d, q, e, rest),
            LF_QUOTE_OR_ESCAPE => memchr::memchr3(LF, q, e, rest),
            _ => unreachable!("a search names one to three bytes"),
        };
        hit.map(|j| from + j)
    }
}

/// The field's bytes sat between quotes.
pub(crate) const QUOTED: u8 = 1;
/// The field holds an escape to undo before its bytes are read.
pub(crate) const ESCAPED: u8 = 2;

/// The settings that decide where a record or a field ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Syntax {
    Csv(CsvSyntax),
    Tsv(TsvSyntax),
}

/// CSV's settings. Each byte is ASCII, and `escape` differs from `quote`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CsvSyntax {
    pub(crate) delimiter: u8,
    pub(crate) quote: Option<u8>,
    /// Inside a quoted field, takes the next byte as data.
    pub(crate) escape: Option<u8>,
    pub(crate) quoted_newlines: bool,
    pub(crate) lazy_quotes: bool,
    /// Spaces and tabs around a field are not part of it. Never set with a
    /// space or tab delimiter.
    pub(crate) trim: bool,
}

/// TSV's settings. The delimiter is ASCII and not a backslash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TsvSyntax {
    pub(crate) delimiter: u8,
    /// A backslash takes the next byte as an escape.
    pub(crate) escapes: bool,
    /// A backslash before a line feed keeps the line feed in the field.
    /// Only with `escapes`.
    pub(crate) escaped_newlines: bool,
}

/// One field: where its bytes sit in the scanned buffer, without the quotes
/// around them or the blanks `trim` removes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) flags: u8,
}

impl Span {
    pub(crate) fn quoted(self) -> bool {
        self.flags & QUOTED != 0
    }

    pub(crate) fn escaped(self) -> bool {
        self.flags & ESCAPED != 0
    }
}

/// Why a record is malformed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Defect {
    UnclosedQuote,
    TextAfterQuote,
    BareQuote,
    DanglingEscape,
    /// A line feed ends a record before the end of a payload that is one
    /// record.
    Newline,
}

impl Defect {
    /// The fixed text for an error. It holds nothing from the record.
    pub(crate) fn text(self) -> &'static str {
        match self {
            Defect::UnclosedQuote => "a quoted field has no closing quote",
            Defect::TextAfterQuote => "bytes follow a closing quote before the delimiter",
            Defect::BareQuote => "a quote inside an unquoted field",
            Defect::DanglingEscape => "a backslash ends the record",
            Defect::Newline => {
                "a line ending inside a payload framed as one record; \
                 build the deserializer with `CsvFraming::Document`"
            }
        }
    }
}

/// One record: its fields, as a range of the span list, and its first
/// defect with the column it is in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RecordSpan {
    pub(crate) first: usize,
    pub(crate) end: usize,
    pub(crate) defect: Option<(usize, Defect)>,
}

/// How a record's scan ended.
enum End {
    /// At the line feed at this index.
    Lf(usize),
    /// At the end of the buffer.
    Eof,
}

/// The index after a byte-order mark at `pos`, or `pos`.
pub(crate) fn skip_bom(buf: &[u8], pos: usize) -> usize {
    if buf.get(pos..pos + 3) == Some(BOM.as_slice()) {
        pos + 3
    } else {
        pos
    }
}

/// Whether `record`, after its byte-order mark, is a blank line: no bytes,
/// or a line ending alone.
pub(crate) fn is_blank(record: &[u8]) -> bool {
    matches!(record, [] | [LF] | [CR, LF])
}

/// Cut `buf` into records and their fields, appending to both lists. A blank
/// line is skipped.
pub(crate) fn split(
    buf: &[u8],
    syntax: Syntax,
    spans: &mut Vec<Span>,
    records: &mut Vec<RecordSpan>,
) {
    struct Split<'a> {
        buf: &'a [u8],
        syntax: Syntax,
        spans: &'a mut Vec<Span>,
        records: &'a mut Vec<RecordSpan>,
    }
    impl block::Job for Split<'_> {
        type Out = ();
        #[inline(always)]
        fn run<F: Find>(self, mut f: F) {
            split_with(self.buf, self.syntax, &mut f, self.spans, self.records);
        }
    }
    let job = Split {
        buf,
        syntax,
        spans,
        records,
    };
    block::run(buf, Needles::of(syntax), job);
}

#[inline(always)]
pub(crate) fn split_with<F: Find + ?Sized>(
    buf: &[u8],
    syntax: Syntax,
    f: &mut F,
    spans: &mut Vec<Span>,
    records: &mut Vec<RecordSpan>,
) {
    let mut pos = 0;
    // `pos` never passes the end: each step moves it to just after a line
    // feed it found, and the empty rest ends the loop.
    loop {
        let start = skip_bom(buf, pos);
        match &buf[start..] {
            [] => break,
            [LF, ..] => {
                pos = start + 1;
                continue;
            }
            [CR, LF, ..] => {
                pos = start + 2;
                continue;
            }
            _ => {}
        }
        let first = spans.len();
        let (end, defect) = record(buf, start, syntax, f, spans);
        records.push(RecordSpan {
            first,
            end: spans.len(),
            defect,
        });
        match end {
            End::Lf(i) => pos = i + 1,
            End::Eof => break,
        }
    }
}

/// Below this many bytes [`fields`] searches with `memchr`: on a record
/// this short, loading the blocks costs more than walking them saves. A
/// target that loads the last block in place has a lower limit, because it
/// saves the copy.
const SHORT_RECORD: usize = match block::IN_PLACE_FROM {
    Some(n) => n,
    None => 64,
};

/// Cut `buf`, which holds one record, into its fields. One line ending at
/// the very end is the record's own. A line ending anywhere else that would
/// end a record is [`Defect::Newline`]. A blank `buf` adds no record.
pub(crate) fn fields(
    buf: &[u8],
    syntax: Syntax,
    spans: &mut Vec<Span>,
    records: &mut Vec<RecordSpan>,
) {
    struct Fields<'a> {
        buf: &'a [u8],
        syntax: Syntax,
        spans: &'a mut Vec<Span>,
        records: &'a mut Vec<RecordSpan>,
    }
    impl block::Job for Fields<'_> {
        type Out = ();
        const ONE_RECORD: bool = block::IN_PLACE_FROM.is_some();
        #[inline(always)]
        fn run<F: Find>(self, mut f: F) {
            fields_with(self.buf, self.syntax, &mut f, self.spans, self.records);
        }
    }
    let n = Needles::of(syntax);
    if buf.len() < SHORT_RECORD {
        fields_with(buf, syntax, &mut Memchr::new(buf, n), spans, records);
        return;
    }
    let job = Fields {
        buf,
        syntax,
        spans,
        records,
    };
    block::run(buf, n, job);
}

#[inline(always)]
pub(crate) fn fields_with<F: Find + ?Sized>(
    buf: &[u8],
    syntax: Syntax,
    f: &mut F,
    spans: &mut Vec<Span>,
    records: &mut Vec<RecordSpan>,
) {
    let start = skip_bom(buf, 0);
    if is_blank(&buf[start..]) {
        return;
    }
    let first = spans.len();
    let (end, mut defect) = record(buf, start, syntax, f, spans);
    if let End::Lf(i) = end
        && i + 1 != buf.len()
        && defect.is_none()
    {
        defect = Some((spans[first..].len() - 1, Defect::Newline));
    }
    records.push(RecordSpan {
        first,
        end: spans.len(),
        defect,
    });
}

/// Scan one record from `start`, appending its fields.
#[inline(always)]
fn record<F: Find + ?Sized>(
    buf: &[u8],
    start: usize,
    syntax: Syntax,
    f: &mut F,
    spans: &mut Vec<Span>,
) -> (End, Option<(usize, Defect)>) {
    match syntax {
        Syntax::Csv(s) => csv_record(buf, start, &s, f, spans),
        Syntax::Tsv(s) => tsv_record(buf, start, &s, f, spans),
    }
}

/// A byte `trim` strips from a field's ends.
pub(crate) fn is_blank_byte(b: u8) -> bool {
    b == b' ' || b == b'\t'
}

/// Keep the first defect a record has.
fn note(defect: &mut Option<(usize, Defect)>, column: usize, d: Defect) {
    if defect.is_none() {
        *defect = Some((column, d));
    }
}

#[inline(always)]
fn csv_record<F: Find + ?Sized>(
    buf: &[u8],
    mut pos: usize,
    s: &CsvSyntax,
    f: &mut F,
    spans: &mut Vec<Span>,
) -> (End, Option<(usize, Defect)>) {
    let len = buf.len();
    let mut defect = None;
    let mut column = 0;
    loop {
        let mut p = pos;
        if s.trim {
            while p < len && is_blank_byte(buf[p]) {
                p += 1;
            }
        }
        if let Some(q) = s.quote
            && p < len
            && buf[p] == q
        {
            let (field_end, flags, after) = match csv_quoted(buf, p, q, s, f) {
                Ok(field) => field,
                // A bad record's fields are never read, so an unclosed field
                // adds none.
                Err(end) => {
                    note(&mut defect, column, Defect::UnclosedQuote);
                    return (end, defect);
                }
            };
            spans.push(Span {
                start: p + 1,
                end: field_end,
                flags,
            });
            let mut k = after;
            if s.trim {
                while k < len && is_blank_byte(buf[k]) {
                    k += 1;
                }
            }
            match buf.get(k) {
                None => return (End::Eof, defect),
                Some(&b) if b == s.delimiter => {
                    pos = k + 1;
                    column += 1;
                    continue;
                }
                Some(&LF) => return (End::Lf(k), defect),
                Some(&CR) if buf.get(k + 1) == Some(&LF) => return (End::Lf(k + 1), defect),
                Some(_) => {
                    note(&mut defect, column, Defect::TextAfterQuote);
                    // The record is bad from here, so no later column is
                    // reported; the scan goes on only to find where it ends.
                    match f.find(k, FIELD_END) {
                        None => return (End::Eof, defect),
                        Some(j) if buf[j] == LF => return (End::Lf(j), defect),
                        Some(j) => {
                            pos = j + 1;
                            continue;
                        }
                    }
                }
            }
        }
        // Unquoted, from `pos`: blanks before a field that is not quoted are
        // trimmed with the rest.
        let bare = match s.quote {
            Some(q) if !s.lazy_quotes => Some(q),
            _ => None,
        };
        let mut i = pos;
        let stop = loop {
            match find_either(f, i, bare.is_some(), FIELD_END_OR_QUOTE, FIELD_END) {
                None => break None,
                Some(j) if Some(buf[j]) == bare => {
                    note(&mut defect, column, Defect::BareQuote);
                    i = j + 1;
                }
                Some(j) => break Some(j),
            }
        };
        let raw_end = stop.unwrap_or(len);
        let mut end = raw_end;
        if stop.is_some_and(|e| buf[e] == LF) && end > pos && buf[end - 1] == CR {
            end -= 1;
        }
        let mut start = pos;
        if s.trim {
            while start < end && is_blank_byte(buf[start]) {
                start += 1;
            }
            while end > start && is_blank_byte(buf[end - 1]) {
                end -= 1;
            }
        }
        spans.push(Span {
            start,
            end,
            flags: 0,
        });
        match stop {
            None => return (End::Eof, defect),
            Some(e) if buf[e] == LF => return (End::Lf(e), defect),
            Some(e) => {
                pos = e + 1;
                column += 1;
            }
        }
    }
}

/// Scan a quoted field whose opening quote is at `open`. Returns the end of
/// its bytes, its flags and the index after its closing quote, or, when it
/// has no closing quote, where the record ends.
#[inline(always)]
fn csv_quoted<F: Find + ?Sized>(
    buf: &[u8],
    open: usize,
    q: u8,
    s: &CsvSyntax,
    f: &mut F,
) -> Result<(usize, u8, usize), End> {
    let mut flags = QUOTED;
    let mut i = open + 1;
    let escape = s.escape.is_some();
    loop {
        let found = if s.quoted_newlines {
            find_either(f, i, escape, QUOTE_OR_ESCAPE, AT_QUOTE)
        } else {
            find_either(f, i, escape, LF_QUOTE_OR_ESCAPE, LF_OR_QUOTE)
        };
        let Some(j) = found else {
            return Err(End::Eof);
        };
        let b = buf[j];
        if b == LF {
            return Err(End::Lf(j));
        }
        if b == q {
            if buf.get(j + 1) == Some(&q) {
                flags |= ESCAPED;
                i = j + 2;
                continue;
            }
            return Ok((j, flags, j + 1));
        }
        // The escape byte.
        match buf.get(j + 1) {
            None => return Err(End::Eof),
            Some(&LF) if !s.quoted_newlines => return Err(End::Lf(j + 1)),
            Some(_) => {
                flags |= ESCAPED;
                i = j + 2;
            }
        }
    }
}

#[inline(always)]
fn tsv_record<F: Find + ?Sized>(
    buf: &[u8],
    mut pos: usize,
    s: &TsvSyntax,
    f: &mut F,
    spans: &mut Vec<Span>,
) -> (End, Option<(usize, Defect)>) {
    let len = buf.len();
    let mut defect = None;
    let mut column = 0;
    loop {
        let mut flags = 0;
        // Bytes before `i` have been read; a CR before `i` was escaped.
        let mut i = pos;
        loop {
            let Some(j) = find_either(f, i, s.escapes, FIELD_END_OR_ESCAPE, FIELD_END) else {
                spans.push(Span {
                    start: pos,
                    end: len,
                    flags,
                });
                return (End::Eof, defect);
            };
            let b = buf[j];
            if b == s.delimiter {
                spans.push(Span {
                    start: pos,
                    end: j,
                    flags,
                });
                pos = j + 1;
                column += 1;
                break;
            }
            if b == LF {
                let end = if j > i && buf[j - 1] == CR { j - 1 } else { j };
                spans.push(Span {
                    start: pos,
                    end,
                    flags,
                });
                return (End::Lf(j), defect);
            }
            // A backslash.
            match buf.get(j + 1) {
                None => {
                    note(&mut defect, column, Defect::DanglingEscape);
                    spans.push(Span {
                        start: pos,
                        end: len,
                        flags,
                    });
                    return (End::Eof, defect);
                }
                Some(&LF) if !s.escaped_newlines => {
                    note(&mut defect, column, Defect::DanglingEscape);
                    spans.push(Span {
                        start: pos,
                        end: j + 1,
                        flags,
                    });
                    return (End::Lf(j + 1), defect);
                }
                Some(_) => {
                    flags |= ESCAPED;
                    i = j + 2;
                }
            }
        }
    }
}

/// Finds where each record ends in a stream fed in pieces, keeping what it
/// needs across pieces: whether it is inside a quoted CSV field, or just past
/// a TSV backslash.
#[derive(Clone, Debug)]
pub(crate) struct RecordCutter {
    syntax: Syntax,
    state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// At a record's start, having matched this many bytes of a
    /// byte-order mark.
    Start(u8),
    FieldStart,
    Unquoted,
    InQuote,
    /// Just past the escape byte inside a quoted field.
    InQuoteEscape,
    /// Just past a quote inside a quoted field: a closing quote, or the
    /// first of two.
    AfterQuote,
    /// Just past a TSV backslash.
    Escaped,
}

impl RecordCutter {
    pub(crate) fn new(syntax: Syntax) -> RecordCutter {
        RecordCutter {
            syntax,
            state: State::Start(0),
        }
    }

    /// Whether every line feed ends a record, so a record's end needs no
    /// state from before it.
    pub(crate) fn every_line_feed_ends_a_record(syntax: Syntax) -> bool {
        match syntax {
            Syntax::Csv(s) => s.quote.is_none() || !s.quoted_newlines,
            Syntax::Tsv(s) => !(s.escapes && s.escaped_newlines),
        }
    }

    /// Call `on_end` with the index of each line feed in `buf` that ends a
    /// record, reading on from where the last call stopped, and stop at the
    /// first error it returns. The next call reads on from the end of `buf`.
    ///
    /// For a syntax where a line feed can be data. Where
    /// [`Self::every_line_feed_ends_a_record`], the caller searches for line
    /// feeds itself.
    pub(crate) fn cut(
        &mut self,
        buf: &[u8],
        on_end: impl FnMut(usize) -> io::Result<()>,
    ) -> io::Result<()> {
        struct Cut<'a, G> {
            cutter: &'a mut RecordCutter,
            buf: &'a [u8],
            on_end: G,
        }
        impl<G: FnMut(usize) -> io::Result<()>> block::Job for Cut<'_, G> {
            type Out = io::Result<()>;
            #[inline(always)]
            fn run<F: Find>(mut self, mut f: F) -> io::Result<()> {
                self.cutter.cut_with(self.buf, &mut f, &mut self.on_end)
            }
        }
        block::run(
            buf,
            Needles::of(self.syntax),
            Cut {
                cutter: self,
                buf,
                on_end,
            },
        )
    }

    /// [`Self::cut`] for a syntax where a line feed can be data, with `f`
    /// searching `buf`.
    #[inline(always)]
    pub(crate) fn cut_with<F: Find + ?Sized>(
        &mut self,
        buf: &[u8],
        f: &mut F,
        on_end: &mut impl FnMut(usize) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut from = 0;
        while let Some(lf) = match self.syntax {
            Syntax::Csv(s) => self.csv_next_end(buf, from, &s, f),
            Syntax::Tsv(_) => self.tsv_next_end(buf, from, f),
        } {
            on_end(lf)?;
            from = lf + 1;
        }
        Ok(())
    }

    /// The next line feed at or after `from` that ends a record.
    #[inline(always)]
    fn csv_next_end<F: Find + ?Sized>(
        &mut self,
        buf: &[u8],
        from: usize,
        s: &CsvSyntax,
        f: &mut F,
    ) -> Option<usize> {
        let q = s.quote.expect("a stateful CSV cut has a quote");
        let mut i = from;
        loop {
            match self.state {
                State::Start(k) => {
                    let b = *buf.get(i)?;
                    if b == BOM[usize::from(k)] {
                        self.state = if k == 2 {
                            State::FieldStart
                        } else {
                            State::Start(k + 1)
                        };
                        i += 1;
                    } else if k > 0 {
                        // A partial mark is data.
                        self.state = State::Unquoted;
                    } else {
                        self.state = State::FieldStart;
                    }
                }
                State::FieldStart => {
                    let b = *buf.get(i)?;
                    if s.trim && is_blank_byte(b) {
                        i += 1;
                    } else if b == q {
                        self.state = State::InQuote;
                        i += 1;
                    } else if b == s.delimiter {
                        i += 1;
                    } else if b == LF {
                        self.state = State::Start(0);
                        return Some(i);
                    } else {
                        // Neither a delimiter nor a line feed, so the
                        // unquoted search can start on it.
                        self.state = State::Unquoted;
                    }
                }
                State::Unquoted => {
                    let j = f.find(i, FIELD_END)?;
                    if buf[j] == LF {
                        self.state = State::Start(0);
                        return Some(j);
                    }
                    // `FieldStart` steps over the delimiter.
                    self.state = State::FieldStart;
                    i = j;
                }
                State::InQuote => {
                    let j = find_either(f, i, s.escape.is_some(), QUOTE_OR_ESCAPE, AT_QUOTE)?;
                    self.state = if buf[j] == q {
                        State::AfterQuote
                    } else {
                        State::InQuoteEscape
                    };
                    i = j + 1;
                }
                State::InQuoteEscape => {
                    buf.get(i)?;
                    self.state = State::InQuote;
                    i += 1;
                }
                State::AfterQuote => {
                    let b = *buf.get(i)?;
                    if b == q {
                        self.state = State::InQuote;
                    } else if b == s.delimiter {
                        self.state = State::FieldStart;
                    } else if b == LF {
                        self.state = State::Start(0);
                        return Some(i);
                    } else {
                        self.state = State::Unquoted;
                    }
                    i += 1;
                }
                State::Escaped => unreachable!("a TSV state in a CSV cut"),
            }
        }
    }

    #[inline(always)]
    fn tsv_next_end<F: Find + ?Sized>(
        &mut self,
        buf: &[u8],
        from: usize,
        f: &mut F,
    ) -> Option<usize> {
        let mut i = from;
        loop {
            if self.state == State::Escaped {
                buf.get(i)?;
                // No byte-order mark holds a line feed or a backslash, so the
                // cutter keeps no state for one and `Start` is its plain state.
                self.state = State::Start(0);
                i += 1;
                continue;
            }
            let j = f.find(i, LF_OR_ESCAPE)?;
            if buf[j] == LF {
                return Some(j);
            }
            self.state = State::Escaped;
            i = j + 1;
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use proptest::prelude::*;

    /// One record as bytes: each field's bytes and flags, and its defect.
    pub(crate) type Cut = (Vec<(Vec<u8>, u8)>, Option<(usize, Defect)>);

    fn cuts(buf: &[u8], spans: &[Span], records: &[RecordSpan]) -> Vec<Cut> {
        records
            .iter()
            .map(|r| {
                let fields = spans[r.first..r.end]
                    .iter()
                    .map(|s| (buf[s.start..s.end].to_vec(), s.flags))
                    .collect();
                (fields, r.defect)
            })
            .collect()
    }

    pub(crate) fn split_cuts(buf: &[u8], syntax: Syntax) -> Vec<Cut> {
        let (mut spans, mut records) = (Vec::new(), Vec::new());
        split(buf, syntax, &mut spans, &mut records);
        cuts(buf, &spans, &records)
    }

    fn fields_cuts(buf: &[u8], syntax: Syntax) -> Vec<Cut> {
        let (mut spans, mut records) = (Vec::new(), Vec::new());
        fields(buf, syntax, &mut spans, &mut records);
        cuts(buf, &spans, &records)
    }

    /// Cut `stream`, fed as `chunks`, into records as a framer does: each
    /// record keeps its line feed, and a blank one is dropped.
    pub(crate) fn cutter_records(syntax: Syntax, chunks: &[&[u8]]) -> Vec<Vec<u8>> {
        let mut cutter = RecordCutter::new(syntax);
        let mut partial = Vec::new();
        let mut out = Vec::new();
        let mut keep = |record: Vec<u8>| {
            if !is_blank(&record[skip_bom(&record, 0)..]) {
                out.push(record);
            }
        };
        let every_lf = RecordCutter::every_line_feed_ends_a_record(syntax);
        for chunk in chunks {
            let mut start = 0;
            if every_lf {
                for lf in memchr::memchr_iter(LF, chunk) {
                    partial.extend_from_slice(&chunk[start..=lf]);
                    keep(std::mem::take(&mut partial));
                    start = lf + 1;
                }
                partial.extend_from_slice(&chunk[start..]);
                continue;
            }
            cutter
                .cut(chunk, |lf| {
                    partial.extend_from_slice(&chunk[start..=lf]);
                    keep(std::mem::take(&mut partial));
                    start = lf + 1;
                    Ok(())
                })
                .unwrap();
            partial.extend_from_slice(&chunk[start..]);
        }
        if !partial.is_empty() {
            keep(partial);
        }
        out
    }

    pub(crate) fn csv() -> CsvSyntax {
        CsvSyntax {
            delimiter: b',',
            quote: Some(b'"'),
            escape: None,
            quoted_newlines: true,
            lazy_quotes: false,
            trim: false,
        }
    }

    pub(crate) fn tsv() -> TsvSyntax {
        TsvSyntax {
            delimiter: b'\t',
            escapes: true,
            escaped_newlines: false,
        }
    }

    fn f(bytes: &[u8], flags: u8) -> (Vec<u8>, u8) {
        (bytes.to_vec(), flags)
    }

    /// A defect names the column it is in, counting past a quoted field in
    /// CSV and past a delimiter in TSV.
    #[test]
    fn a_defect_names_its_column() {
        let bare = split_cuts(b"\"a\",x\"y\n", Syntax::Csv(csv()));
        assert_eq!(bare[0].1, Some((1, Defect::BareQuote)));
        let dangling = split_cuts(b"a\tb\\", Syntax::Tsv(tsv()));
        assert_eq!(dangling[0].1, Some((1, Defect::DanglingEscape)));
    }

    /// A one-record payload names the column a stray line feed ends, a line
    /// feed as its first byte included.
    #[test]
    fn a_stray_line_feed_names_its_column() {
        let two = fields_cuts(b"a,b\nc,d", Syntax::Csv(csv()));
        assert_eq!(two[0].1, Some((1, Defect::Newline)));
        let leading = fields_cuts(b"\na", Syntax::Csv(csv()));
        assert_eq!(leading[0].1, Some((0, Defect::Newline)));
        let quoted = fields_cuts(b"\"a\"\r\n", Syntax::Csv(csv()));
        assert_eq!(quoted, vec![(vec![f(b"a", QUOTED)], None)]);
    }

    /// Under `trim` a quoted field may be followed by blanks up to the end of
    /// the input.
    #[test]
    fn trim_reads_blanks_after_a_closing_quote_to_the_end() {
        let trim = CsvSyntax {
            trim: true,
            ..csv()
        };
        let cuts = split_cuts(b"\"a\"  ", Syntax::Csv(trim));
        assert_eq!(cuts, vec![(vec![f(b"a", QUOTED)], None)]);
    }

    /// A TSV record ending in CRLF keeps the CR out of its last field.
    #[test]
    fn tsv_drops_the_cr_of_a_crlf_ending() {
        let cuts = split_cuts(b"a\tb\r\nc\r\n", Syntax::Tsv(tsv()));
        assert_eq!(
            cuts,
            vec![
                (vec![f(b"a", 0), f(b"b", 0)], None),
                (vec![f(b"c", 0)], None),
            ]
        );
    }

    /// Without quoted line feeds, an escape byte before a line feed inside a
    /// quoted field does not keep the field open: the line feed ends the
    /// record, and the next record starts after it.
    #[test]
    fn an_escaped_line_feed_ends_a_quoted_field_without_quoted_newlines() {
        let s = CsvSyntax {
            escape: Some(b'\\'),
            quoted_newlines: false,
            ..csv()
        };
        let cuts = split_cuts(b"\"a\\\nb\",c\nx,y\n", Syntax::Csv(s));
        assert_eq!(cuts.len(), 3, "{cuts:?}");
        assert_eq!(cuts[0].1, Some((0, Defect::UnclosedQuote)));
        assert_eq!(cuts[1].1, Some((0, Defect::BareQuote)));
        assert_eq!(cuts[2], (vec![f(b"x", 0), f(b"y", 0)], None));
    }

    /// The stream cutter reads a partial byte-order mark as data, trims
    /// blanks at a field's start, and steps over an escaped quote.
    #[test]
    fn the_cutter_handles_marks_blanks_and_escapes() {
        let partial: Vec<&[u8]> = vec![b"\xEF\"a\n", b"b\",c\n"];
        assert_eq!(
            cutter_records(Syntax::Csv(csv()), &[b"\xEF\"a\nb\",c\n"]),
            partial
        );
        let trim = CsvSyntax {
            trim: true,
            ..csv()
        };
        let quoted: Vec<&[u8]> = vec![b"x,  \"a\nb\"  ,c\n", b"d\n"];
        assert_eq!(
            cutter_records(Syntax::Csv(trim), &[b"x,  \"a\nb\"  ,c\nd\n"]),
            quoted
        );
        let empty: Vec<&[u8]> = vec![b"x,,\"a\nb\"\n", b"c\n"];
        assert_eq!(
            cutter_records(Syntax::Csv(csv()), &[b"x,,\"a\nb\"\nc\n"]),
            empty
        );
        let escape = CsvSyntax {
            escape: Some(b'\\'),
            ..csv()
        };
        let escaped: Vec<&[u8]> = vec![b"\"a\\\"\nb\"\n", b"c\n"];
        assert_eq!(
            cutter_records(Syntax::Csv(escape), &[b"\"a\\\"\nb\"\nc\n"]),
            escaped
        );
    }

    /// The field rules of the CSV scanner, one case per rule.
    #[test]
    fn csv_fields_follow_the_quote_rules() {
        let s = Syntax::Csv(csv());
        let cases: &[(&[u8], Vec<Cut>)] = &[
            (b"a,b\n", vec![(vec![f(b"a", 0), f(b"b", 0)], None)]),
            (
                b"a,\"b,c\"\n",
                vec![(vec![f(b"a", 0), f(b"b,c", QUOTED)], None)],
            ),
            (
                b"\"a\nb\",c",
                vec![(vec![f(b"a\nb", QUOTED), f(b"c", 0)], None)],
            ),
            (
                b"\"a\"\"b\"",
                vec![(vec![f(b"a\"\"b", QUOTED | ESCAPED)], None)],
            ),
            (
                b"a,b\r\nc\r\n",
                vec![
                    (vec![f(b"a", 0), f(b"b", 0)], None),
                    (vec![f(b"c", 0)], None),
                ],
            ),
            (b"a,\n", vec![(vec![f(b"a", 0), f(b"", 0)], None)]),
            (b"\"\",x", vec![(vec![f(b"", QUOTED), f(b"x", 0)], None)]),
            (
                b"a\"b,c",
                vec![(
                    vec![f(b"a\"b", 0), f(b"c", 0)],
                    Some((0, Defect::BareQuote)),
                )],
            ),
            (
                b"\"a\"x,c",
                vec![(
                    vec![f(b"a", QUOTED), f(b"c", 0)],
                    Some((0, Defect::TextAfterQuote)),
                )],
            ),
            (
                b"x,\"a",
                vec![(vec![f(b"x", 0)], Some((1, Defect::UnclosedQuote)))],
            ),
            (b"a\rb\n", vec![(vec![f(b"a\rb", 0)], None)]),
            (b"a,b\r", vec![(vec![f(b"a", 0), f(b"b\r", 0)], None)]),
        ];
        for (input, want) in cases {
            assert_eq!(
                &split_cuts(input, s),
                want,
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    /// A byte-order mark is skipped at the start of every record, and a
    /// line holding only one is blank.
    #[test]
    fn a_byte_order_mark_is_skipped_at_every_record_start() {
        let s = Syntax::Csv(csv());
        let input = b"\xEF\xBB\xBFa\n\xEF\xBB\xBF\"b\nc\"\n\xEF\xBB\xBF\n\xEF\xBB\xBF\r\nd";
        assert_eq!(
            split_cuts(input, s),
            vec![
                (vec![f(b"a", 0)], None),
                (vec![f(b"b\nc", QUOTED)], None),
                (vec![f(b"d", 0)], None),
            ]
        );
    }

    /// Blank lines are skipped; a line of blanks is data.
    #[test]
    fn blank_lines_are_skipped_and_spaces_are_data() {
        let s = Syntax::Csv(csv());
        assert_eq!(
            split_cuts(b"\n\r\na\n \n\n", s),
            vec![(vec![f(b"a", 0)], None), (vec![f(b" ", 0)], None)]
        );
    }

    /// `trim` drops spaces and tabs around a field, and lets a quote after
    /// them open a quoted field.
    #[test]
    fn trim_drops_blanks_around_fields() {
        let s = Syntax::Csv(CsvSyntax {
            trim: true,
            ..csv()
        });
        assert_eq!(
            split_cuts(b" a ,\t\"b,c\" , \n", s),
            vec![(vec![f(b"a", 0), f(b"b,c", QUOTED), f(b"", 0)], None)]
        );
    }

    /// The escape byte takes the next byte as data inside a quoted field,
    /// and is data outside one.
    #[test]
    fn the_escape_byte_works_inside_quotes_only() {
        let s = Syntax::Csv(CsvSyntax {
            escape: Some(b'\\'),
            ..csv()
        });
        assert_eq!(
            split_cuts(b"\"a\\\"b\",c\\d\n", s),
            vec![(vec![f(b"a\\\"b", QUOTED | ESCAPED), f(b"c\\d", 0)], None)]
        );
    }

    /// With quoted newlines off, a quoted line feed cuts the record in two,
    /// and under `lazy_quotes: false` both halves are malformed.
    #[test]
    fn a_quoted_line_feed_without_quoted_newlines_cuts_two_malformed_records() {
        let strict = Syntax::Csv(CsvSyntax {
            quoted_newlines: false,
            ..csv()
        });
        let got = split_cuts(b"\"a\nb\",c\n", strict);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].1, Some((0, Defect::UnclosedQuote)));
        assert_eq!(got[1].1, Some((0, Defect::BareQuote)));
        let lazy = Syntax::Csv(CsvSyntax {
            quoted_newlines: false,
            lazy_quotes: true,
            ..csv()
        });
        let got = split_cuts(b"\"a\nb\",c\n", lazy);
        assert_eq!(got[1], (vec![f(b"b\"", 0), f(b"c", 0)], None));
    }

    /// With `quote: none` a quote is data and every line feed ends a record.
    #[test]
    fn no_quote_makes_quotes_data() {
        let s = Syntax::Csv(CsvSyntax {
            quote: None,
            ..csv()
        });
        assert_eq!(
            split_cuts(b"\"a,b\"\n", s),
            vec![(vec![f(b"\"a", 0), f(b"b\"", 0)], None)]
        );
    }

    /// The TSV scanner: a backslash takes the next byte, so a backslash-tab
    /// is data, and a backslash before a line feed is data only with
    /// `escaped_newlines`.
    #[test]
    fn tsv_fields_follow_the_backslash_rules() {
        let s = Syntax::Tsv(tsv());
        assert_eq!(
            split_cuts(b"a\\\tb\tc\n", s),
            vec![(vec![f(b"a\\\tb", ESCAPED), f(b"c", 0)], None)]
        );
        assert_eq!(
            split_cuts(b"x\\\ny\n", s),
            vec![
                (vec![f(b"x\\", 0)], Some((0, Defect::DanglingEscape))),
                (vec![f(b"y", 0)], None),
            ]
        );
        let newlines = Syntax::Tsv(TsvSyntax {
            escaped_newlines: true,
            ..tsv()
        });
        assert_eq!(
            split_cuts(b"x\\\ny\n", newlines),
            vec![(vec![f(b"x\\\ny", ESCAPED)], None)]
        );
        assert_eq!(
            split_cuts(b"a\\", s),
            vec![(vec![f(b"a\\", 0)], Some((0, Defect::DanglingEscape)))]
        );
        // An escaped CR before the line feed is data.
        assert_eq!(
            split_cuts(b"a\\\r\n", s),
            vec![(vec![f(b"a\\\r", ESCAPED)], None)]
        );
        let raw = Syntax::Tsv(TsvSyntax {
            escapes: false,
            ..tsv()
        });
        assert_eq!(
            split_cuts(b"a\\\tb\n", raw),
            vec![(vec![f(b"a\\", 0), f(b"b", 0)], None)]
        );
    }

    /// One payload that is one record: a single line ending at its end is
    /// the record's own, and any other is a defect.
    #[test]
    fn a_single_record_owns_only_its_final_line_ending() {
        let s = Syntax::Csv(csv());
        assert_eq!(
            fields_cuts(b"a,b\n", s),
            vec![(vec![f(b"a", 0), f(b"b", 0)], None)]
        );
        assert_eq!(
            fields_cuts(b"a,b\r\n", s),
            vec![(vec![f(b"a", 0), f(b"b", 0)], None)]
        );
        assert_eq!(fields_cuts(b"a,b\nc,d", s)[0].1, Some((1, Defect::Newline)));
        assert_eq!(fields_cuts(b"a,b\n\n", s)[0].1, Some((1, Defect::Newline)));
        assert!(fields_cuts(b"\n", s).is_empty());
        assert!(fields_cuts(b"\xEF\xBB\xBF\r\n", s).is_empty());
        assert!(fields_cuts(b"", s).is_empty());
    }

    fn arb_syntax() -> impl Strategy<Value = Syntax> {
        let csv = (
            proptest::option::of(Just(b'"')),
            proptest::option::of(Just(b'\\')),
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
        )
            .prop_map(|(quote, escape, quoted_newlines, lazy_quotes, trim)| {
                Syntax::Csv(CsvSyntax {
                    delimiter: b',',
                    quote,
                    escape: quote.and(escape),
                    quoted_newlines,
                    lazy_quotes,
                    trim,
                })
            });
        let tsv = (any::<bool>(), any::<bool>()).prop_map(|(escapes, newlines)| {
            Syntax::Tsv(TsvSyntax {
                delimiter: b'\t',
                escapes,
                escaped_newlines: escapes && newlines,
            })
        });
        prop_oneof![csv, tsv]
    }

    /// A stream from the bytes the rules turn on: the delimiters, the quote,
    /// a backslash, CR, LF, a byte-order mark after a line feed, a space and
    /// two letters.
    pub(crate) fn arb_stream() -> impl Strategy<Value = Vec<u8>> {
        arb_stream_of(64)
    }

    /// [`arb_stream`] with up to `tokens` tokens.
    fn arb_stream_of(tokens: usize) -> impl Strategy<Value = Vec<u8>> {
        let token = prop_oneof![
            Just(b",".to_vec()),
            Just(b"\t".to_vec()),
            Just(b"\"".to_vec()),
            Just(b"\\".to_vec()),
            Just(b"\r".to_vec()),
            Just(b"\n".to_vec()),
            Just(b"\n\xEF\xBB\xBF".to_vec()),
            Just(b" ".to_vec()),
            Just(b"a".to_vec()),
            Just(b"N".to_vec()),
        ];
        proptest::collection::vec(token, 0..tokens).prop_map(|t| t.concat())
    }

    /// `stream` split at the given fractions.
    pub(crate) fn chunked(stream: &[u8], cuts: &[usize]) -> Vec<Vec<u8>> {
        let mut at: Vec<usize> = cuts.iter().map(|c| c % (stream.len() + 1)).collect();
        at.sort_unstable();
        let mut out = Vec::new();
        let mut prev = 0;
        for a in at {
            out.push(stream[prev..a].to_vec());
            prev = a;
        }
        out.push(stream[prev..].to_vec());
        out
    }

    proptest! {
        /// Cutting a stream fed in any pieces into records, then splitting
        /// each, gives what one pass over the whole stream gives.
        #[test]
        fn cutting_then_splitting_each_record_equals_one_pass(
            syntax in arb_syntax(),
            stream in arb_stream(),
            cuts in proptest::collection::vec(any::<usize>(), 0..4),
        ) {
            let chunks = chunked(&stream, &cuts);
            let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
            let per_record: Vec<Cut> = cutter_records(syntax, &chunks)
                .iter()
                .flat_map(|r| fields_cuts(r, syntax))
                .collect();
            prop_assert_eq!(per_record, split_cuts(&stream, syntax));
        }
    }

    /// One record is cut into the fields `memchr` finds at every length around
    /// [`SHORT_RECORD`] and the block edges.
    #[test]
    fn one_record_is_cut_the_same_at_every_length() {
        let quoted: &[u8] = b"ab,\"c\"\"d\",e,";
        let escaped: &[u8] = b"ab\tc\\td\te\t";
        for (syntax, pattern) in [(Syntax::Csv(csv()), quoted), (Syntax::Tsv(tsv()), escaped)] {
            for len in 1..=70 {
                let buf: Vec<u8> = pattern.iter().copied().cycle().take(len).collect();
                let (mut spans, mut records) = (Vec::new(), Vec::new());
                let f = &mut Memchr::new(&buf, Needles::of(syntax));
                fields_with(&buf, syntax, f, &mut spans, &mut records);
                assert_eq!(
                    fields_cuts(&buf, syntax),
                    cuts(&buf, &spans, &records),
                    "{syntax:?}, {len} bytes"
                );
            }
        }
    }

    /// The record ends a cutter finds in `stream`, fed whole, with the
    /// search named `path`.
    fn cutter_ends(syntax: Syntax, stream: &[u8], path: &str) -> Vec<usize> {
        let mut searches = block::tests::searches(stream, Needles::of(syntax));
        let (_, f) = searches
            .iter_mut()
            .find(|(name, _)| *name == path)
            .expect("the search runs on this CPU");
        let mut ends = Vec::new();
        RecordCutter::new(syntax)
            .cut_with(stream, &mut **f, &mut |lf| {
                ends.push(lf);
                Ok(())
            })
            .unwrap();
        ends
    }

    proptest! {
        /// Every search the CPU has cuts a stream into the same records and
        /// fields: the SIMD blocks find what `memchr` finds, across block
        /// edges and in the tail past the last whole block.
        #[test]
        fn every_search_reads_a_stream_the_same(
            syntax in arb_syntax(),
            stream in arb_stream_of(256),
        ) {
            let n = Needles::of(syntax);
            let read = |f: &mut dyn Find, one_record: bool| {
                let (mut spans, mut records) = (Vec::new(), Vec::new());
                if one_record {
                    fields_with(&stream, syntax, f, &mut spans, &mut records);
                } else {
                    split_with(&stream, syntax, f, &mut spans, &mut records);
                }
                cuts(&stream, &spans, &records)
            };
            for one_record in [false, true] {
                let want = read(&mut Memchr::new(&stream, n), one_record);
                for (path, f) in &mut block::tests::searches(&stream, n) {
                    prop_assert_eq!(&read(&mut **f, one_record), &want, "{}", path);
                }
            }
            if !RecordCutter::every_line_feed_ends_a_record(syntax) {
                let want = cutter_ends(syntax, &stream, "memchr");
                for (path, _) in block::tests::searches(&stream, n) {
                    prop_assert_eq!(&cutter_ends(syntax, &stream, path), &want, "{}", path);
                }
            }
        }
    }

    /// Records of well-formed quoted CSV: each field is quoted when it holds
    /// a special byte or is empty, so no record is a blank line.
    fn arb_well_formed() -> impl Strategy<Value = (Vec<Vec<Vec<u8>>>, Vec<u8>)> {
        let field = proptest::collection::vec(
            prop_oneof![
                Just(b'a'),
                Just(b'b'),
                Just(b','),
                Just(b'"'),
                Just(b'\n'),
                Just(b' ')
            ],
            0..6,
        );
        let record = proptest::collection::vec(field, 1..5);
        proptest::collection::vec(record, 0..6).prop_map(|records| {
            let mut text = Vec::new();
            for record in &records {
                for (i, field) in record.iter().enumerate() {
                    if i > 0 {
                        text.push(b',');
                    }
                    if field.is_empty() || field.iter().any(|b| b",\"\n".contains(b)) {
                        text.push(b'"');
                        for &b in field {
                            if b == b'"' {
                                text.push(b'"');
                            }
                            text.push(b);
                        }
                        text.push(b'"');
                    } else {
                        text.extend_from_slice(field);
                    }
                }
                text.push(b'\n');
            }
            (records, text)
        })
    }

    /// csv-core's reading of `input`: each record's fields, unescaped.
    fn csv_core_records(input: &[u8]) -> Vec<Vec<Vec<u8>>> {
        let mut reader = csv_core::Reader::new();
        let mut out = vec![0; input.len() + 1];
        let mut ends = vec![0; input.len() + 1];
        let mut records = Vec::new();
        let mut rest = input;
        loop {
            let (result, read, _, n_ends) = reader.read_record(rest, &mut out, &mut ends);
            rest = &rest[read..];
            match result {
                csv_core::ReadRecordResult::Record => {
                    let mut start = 0;
                    records.push(
                        ends[..n_ends]
                            .iter()
                            .map(|&end| {
                                let field = out[start..end].to_vec();
                                start = end;
                                field
                            })
                            .collect(),
                    );
                }
                csv_core::ReadRecordResult::InputEmpty => {}
                csv_core::ReadRecordResult::End => return records,
                other => panic!("csv-core needs more room: {other:?}"),
            }
        }
    }

    proptest! {
        /// On well-formed quoted CSV the scanner, with escapes undone, reads
        /// what csv-core reads.
        #[test]
        fn the_scanner_agrees_with_csv_core((records, text) in arb_well_formed()) {
            let s = Syntax::Csv(csv());
            let ours: Vec<Vec<Vec<u8>>> = split_cuts(&text, s)
                .into_iter()
                .map(|(fields, defect)| {
                    assert_eq!(defect, None);
                    fields
                        .into_iter()
                        .map(|(bytes, _)| {
                            let mut out = Vec::new();
                            crate::field::csv_unescape(&bytes, Some(b'"'), None, &mut out);
                            out
                        })
                        .collect()
                })
                .collect();
            prop_assert_eq!(&ours, &records);
            prop_assert_eq!(&ours, &csv_core_records(&text));
        }
    }
}
