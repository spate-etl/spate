//! Reading one field: telling a null or empty field from text, and undoing
//! the escapes in text.

use crate::config::Dialect;
use crate::scan::{self, RecordSpan, Span, Syntax};
use std::sync::Arc;

/// One field, read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Raw<'a> {
    /// An unquoted field equal to the null text.
    Null,
    /// An unquoted field with no bytes.
    Empty,
    /// The field's bytes, escapes undone. A quoted `""` is empty text.
    Text(&'a [u8]),
}

/// Why a field's bytes could not be read.
pub(crate) const BAD_HEX: &str = "a `\\x` escape is not followed by two hex digits";

/// Read the field at `span` of `buf`. Text with escapes is written to
/// `scratch` and borrowed from there.
///
/// # Errors
///
/// [`BAD_HEX`] for a TSV `\x` escape without two hex digits.
pub(crate) fn read<'a>(
    dialect: &Dialect,
    buf: &'a [u8],
    span: Span,
    scratch: &'a mut Vec<u8>,
) -> Result<Raw<'a>, &'static str> {
    let bytes = &buf[span.start..span.end];
    if !span.quoted() {
        if dialect.null.as_deref() == Some(bytes) {
            return Ok(Raw::Null);
        }
        if bytes.is_empty() {
            return Ok(Raw::Empty);
        }
    }
    if !span.escaped() {
        return Ok(Raw::Text(bytes));
    }
    scratch.clear();
    match dialect.syntax {
        Syntax::Csv(s) => csv_unescape(bytes, s.quote, s.escape, scratch),
        Syntax::Tsv(_) => tsv_unescape(bytes, scratch)?,
    }
    Ok(Raw::Text(scratch))
}

/// Undo a quoted CSV field's escapes: a doubled quote is one, and the
/// escape byte takes the next byte as data.
pub(crate) fn csv_unescape(bytes: &[u8], quote: Option<u8>, escape: Option<u8>, out: &mut Vec<u8>) {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if (Some(b) == escape || Some(b) == quote) && i + 1 < bytes.len() {
            out.push(bytes[i + 1]);
            i += 2;
        } else {
            out.push(b);
            i += 1;
        }
    }
}

/// Undo a TSV field's backslash escapes.
///
/// `\a \b \e \f \n \r \t \v \0` and `\xHH` decode to their byte. `\N`
/// decodes to nothing. Before `\ ' " ` / =` or a control byte the backslash
/// is dropped and the byte kept. Before any other byte both are kept.
///
/// # Errors
///
/// [`BAD_HEX`] for `\x` without two hex digits after it.
pub(crate) fn tsv_unescape(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), &'static str> {
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b != b'\\' || i + 1 == bytes.len() {
            out.push(b);
            i += 1;
            continue;
        }
        let next = bytes[i + 1];
        i += 2;
        match next {
            b'x' => {
                let digits = bytes.get(i..i + 2).ok_or(BAD_HEX)?;
                let hi = hex(digits[0]).ok_or(BAD_HEX)?;
                let lo = hex(digits[1]).ok_or(BAD_HEX)?;
                out.push((hi << 4) + lo);
                i += 2;
            }
            b'N' => {}
            _ => {
                let decoded = match next {
                    b'a' => 0x07,
                    b'b' => 0x08,
                    b'e' => 0x1B,
                    b'f' => 0x0C,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'v' => 0x0B,
                    b'0' => 0,
                    other => other,
                };
                let keeps_backslash = !matches!(decoded, b'\\' | b'\'' | b'"' | b'`' | b'/' | b'=')
                    && decoded >= 0x20;
                if keeps_backslash {
                    out.push(b'\\');
                }
                out.push(decoded);
            }
        }
    }
    Ok(())
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Why a header does not match.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HeaderFault {
    Malformed(usize, &'static str),
    NotText(usize),
    Count { header: usize, columns: usize },
    Name(usize),
}

impl std::fmt::Display for HeaderFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HeaderFault::Malformed(c, text) => write!(f, "header column {c}: {text}"),
            HeaderFault::NotText(c) => write!(f, "header column {c} is not UTF-8 text"),
            HeaderFault::Count { header, columns } => write!(
                f,
                "the header has {header} columns and `columns` names {columns}"
            ),
            HeaderFault::Name(c) => write!(f, "header column {c} differs from `columns`"),
        }
    }
}

/// Read a header record's names, and check them against `columns` when the
/// section sets them. The names are shared by the records that bind to them.
///
/// # Errors
///
/// A [`HeaderFault`] naming positions only, never the header's text.
pub(crate) fn header(
    dialect: &Dialect,
    buf: &[u8],
    record: RecordSpan,
    spans: &[Span],
    scratch: &mut Vec<u8>,
) -> Result<Arc<[Box<str>]>, HeaderFault> {
    if let Some((c, d)) = record.defect {
        return Err(HeaderFault::Malformed(c, d.text()));
    }
    let mut names = Vec::with_capacity(record.end - record.first);
    for (c, &span) in spans[record.first..record.end].iter().enumerate() {
        let text = match read(dialect, buf, span, scratch) {
            Ok(Raw::Text(t)) => t,
            Ok(Raw::Null | Raw::Empty) => &[],
            Err(e) => return Err(HeaderFault::Malformed(c, e)),
        };
        let name = std::str::from_utf8(text).map_err(|_| HeaderFault::NotText(c))?;
        names.push(Box::<str>::from(name));
    }
    if let Some(columns) = &dialect.columns {
        if columns.len() != names.len() {
            return Err(HeaderFault::Count {
                header: names.len(),
                columns: columns.len(),
            });
        }
        if let Some(c) = columns.iter().zip(&names).position(|(a, b)| a != b) {
            return Err(HeaderFault::Name(c));
        }
        return Ok(Arc::clone(columns));
    }
    Ok(names.into())
}

/// Cut and check one header record held whole in `buf`.
///
/// # Errors
///
/// As [`header`].
pub(crate) fn header_record(
    dialect: &Dialect,
    buf: &[u8],
    spans: &mut Vec<Span>,
    records: &mut Vec<RecordSpan>,
    scratch: &mut Vec<u8>,
) -> Result<Arc<[Box<str>]>, HeaderFault> {
    spans.clear();
    records.clear();
    scan::fields(buf, dialect.syntax, spans, records);
    let record = records.first().copied().unwrap_or(RecordSpan {
        first: 0,
        end: 0,
        defect: None,
    });
    header(dialect, buf, record, spans, scratch)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tsv(bytes: &[u8]) -> Result<Vec<u8>, &'static str> {
        let mut out = Vec::new();
        tsv_unescape(bytes, &mut out).map(|()| out)
    }

    /// Each named escape decodes to its byte.
    #[test]
    fn tsv_escapes_decode_to_their_bytes() {
        let cases: &[(&[u8], &[u8])] = &[
            (b"\\a", b"\x07"),
            (b"\\b", b"\x08"),
            (b"\\e", b"\x1B"),
            (b"\\f", b"\x0C"),
            (b"\\n", b"\n"),
            (b"\\r", b"\r"),
            (b"\\t", b"\t"),
            (b"\\v", b"\x0B"),
            (b"\\0", b"\0"),
            (b"\\x41\\x6a", b"Aj"),
            (b"ab\\x4Fc", b"abOc"),
            (b"\\xAB\\xff", b"\xAB\xff"),
            (b"a\\Nb", b"ab"),
        ];
        for (input, want) in cases {
            assert_eq!(
                tsv(input).unwrap(),
                *want,
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    /// Before `\ ' " ` / =` or a control byte the backslash is dropped; before
    /// any other byte it is kept.
    #[test]
    fn tsv_keeps_the_backslash_only_before_other_bytes() {
        let dropped: &[(&[u8], &[u8])] = &[
            (b"\\\\", b"\\"),
            (b"\\'", b"'"),
            (b"\\\"", b"\""),
            (b"\\`", b"`"),
            (b"\\/", b"/"),
            (b"\\=", b"="),
            (b"\\\t", b"\t"),
            (b"\\\n", b"\n"),
        ];
        for (input, want) in dropped {
            assert_eq!(
                tsv(input).unwrap(),
                *want,
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
        assert_eq!(tsv(b"100\\%").unwrap(), b"100\\%");
        assert_eq!(tsv(b"\\q").unwrap(), b"\\q");
    }

    /// `\x` needs two hex digits after it.
    #[test]
    fn a_short_or_bad_hex_escape_is_refused() {
        for input in [&b"\\x"[..], b"\\x4", b"\\x4g", b"\\xzz"] {
            assert_eq!(
                tsv(input),
                Err(BAD_HEX),
                "{:?}",
                String::from_utf8_lossy(input)
            );
        }
    }

    /// Inside a quoted CSV field two quotes are one, and the escape byte
    /// takes the next byte.
    #[test]
    fn csv_unescape_undoes_doubled_quotes_and_the_escape() {
        let mut out = Vec::new();
        csv_unescape(b"a\"\"b", Some(b'"'), None, &mut out);
        assert_eq!(out, b"a\"b");
        out.clear();
        csv_unescape(b"a\\\"b\\\\c", Some(b'"'), Some(b'\\'), &mut out);
        assert_eq!(out, b"a\"b\\c");
    }

    /// A quote, escape or backslash as the last byte has nothing after it to
    /// take, so it is kept as data. The scanners refuse such a field first;
    /// this pins that the helpers do not read past the end.
    #[test]
    fn a_trailing_escape_byte_is_kept() {
        let mut out = Vec::new();
        csv_unescape(b"ab\\", Some(b'"'), Some(b'\\'), &mut out);
        assert_eq!(out, b"ab\\");
        out.clear();
        csv_unescape(b"ab\"", Some(b'"'), None, &mut out);
        assert_eq!(out, b"ab\"");
        assert_eq!(tsv(b"ab\\").unwrap(), b"ab\\");
    }
}
