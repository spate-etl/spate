//! Writing one record as one line, with no line feed, that the same
//! section's deserializer reads back to the same values.
//!
//! A struct, tuple or sequence is a record of one field per element, in
//! order. Any other value is a record of one field. Text is quoted (CSV) or
//! escaped (TSV) where the plain bytes would read back as something else, and
//! CSV text with outer spaces or tabs is quoted too, since a reader that trims
//! would drop them. Error text is fixed per kind, with the column it is in,
//! and holds nothing from the record.

use crate::config::{CsvEmptyAs, Dialect};
use crate::scan::{BOM, Syntax, is_blank_byte};
use serde::ser::{self, Impossible, Serialize};
use spate_core::bytes::BytesMut;
use std::fmt;

/// A record that could not be written: the column, when one is to blame,
/// fixed text, and whether the record's shape is to blame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SerError {
    pub(crate) column: Option<usize>,
    pub(crate) text: &'static str,
    /// The record's shape has no columns this format can write: a map row,
    /// a nested value, or an enum variant with data. Every record of some
    /// types fails this way, and only some records of others.
    pub(crate) shape: bool,
}

impl SerError {
    fn at(column: usize, text: &'static str) -> SerError {
        SerError {
            column: Some(column),
            text,
            shape: false,
        }
    }

    fn shape(column: Option<usize>, text: &'static str) -> SerError {
        SerError {
            column,
            text,
            shape: true,
        }
    }
}

impl fmt::Display for SerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.column {
            Some(c) => write!(f, "column {c}: {}", self.text),
            None => f.write_str(self.text),
        }
    }
}

impl std::error::Error for SerError {}

impl ser::Error for SerError {
    fn custom<T: fmt::Display>(_msg: T) -> Self {
        SerError {
            column: None,
            text: CUSTOM,
            shape: false,
        }
    }
}

pub(crate) const CUSTOM: &str = "the record type's `Serialize` failed";
pub(crate) const NESTED: &str = "a field cannot hold a nested value";
pub(crate) const MAP_ROW: &str = "a record that serializes as a map has no fixed column order";
pub(crate) const BLANK: &str = "the record writes no bytes, which reads back as a blank line";
pub(crate) const UNWRITABLE: &str =
    "the field holds the delimiter, a CR or a line feed, which this section cannot write";
pub(crate) const LINE_FEED: &str =
    "the field holds a line feed, which ends the record under `quoted_newlines: false`";
pub(crate) const IS_NULL_TEXT: &str =
    "the field's text equals `null_marker`, which this section cannot write as text";
pub(crate) const EMPTY_IS_NULL: &str =
    "empty text reads back as null under this section's `empty_as`";
pub(crate) const NULL_IS_TEXT: &str =
    "this section has no way to write a null that reads back as null";
pub(crate) const BLANKS: &str =
    "the field's outer spaces or tabs are removed by `trim`, and `quote` is `none`";
pub(crate) const LEADING_BOM: &str =
    "the record starts with a byte-order mark, which the reader removes";

/// The bytes a writer must treat apart, per byte value.
type Table = [bool; 256];

fn table(bytes: &[u8]) -> Table {
    let mut t = [false; 256];
    for &b in bytes {
        t[usize::from(b)] = true;
    }
    t
}

/// A section's write rules, settled once.
pub(crate) struct Writer {
    /// `csv` or `tsv`.
    pub(crate) component: &'static str,
    kind: Kind,
    delimiter: u8,
    null: Option<Box<[u8]>>,
    empty_as: CsvEmptyAs,
    /// CSV: the bytes that make a field quoted. TSV: the bytes that are
    /// escaped, or that cannot be written at all without escapes.
    special: Table,
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Csv {
        quote: Option<u8>,
        escape: Option<u8>,
        quoted_newlines: bool,
        trim: bool,
    },
    Tsv {
        escapes: bool,
    },
}

/// The ASCII hex digits of `b`, upper case, else lower case, whichever holds
/// no `delimiter`. A digit equal to the delimiter would end the field.
fn hex_escape(b: u8, delimiter: u8) -> Option<[u8; 4]> {
    const UPPER: &[u8; 16] = b"0123456789ABCDEF";
    const LOWER: &[u8; 16] = b"0123456789abcdef";
    [UPPER, LOWER].into_iter().find_map(|digits| {
        let hi = digits[usize::from(b >> 4)];
        let lo = digits[usize::from(b & 0x0F)];
        (hi != delimiter && lo != delimiter).then_some([b'\\', b'x', hi, lo])
    })
}

/// Whether `trim` would strip a byte from the text's ends.
pub(crate) fn has_outer_blanks(t: &[u8]) -> bool {
    let blank = |b: Option<&u8>| b.is_some_and(|&b| is_blank_byte(b));
    blank(t.first()) || blank(t.last())
}

impl Writer {
    pub(crate) fn new(dialect: &Dialect) -> Writer {
        let (kind, delimiter, special) = match dialect.syntax {
            Syntax::Csv(s) => {
                let mut special = table(&[s.delimiter, b'\r', b'\n']);
                if let Some(q) = s.quote {
                    special[usize::from(q)] = true;
                }
                let kind = Kind::Csv {
                    quote: s.quote,
                    escape: s.escape,
                    quoted_newlines: s.quoted_newlines,
                    trim: s.trim,
                };
                (kind, s.delimiter, special)
            }
            Syntax::Tsv(s) => {
                let special = if s.escapes {
                    table(&[
                        b'\\',
                        b'\t',
                        b'\n',
                        b'\r',
                        0,
                        0x08,
                        0x0C,
                        b'\'',
                        s.delimiter,
                    ])
                } else {
                    table(&[s.delimiter, b'\r', b'\n'])
                };
                (Kind::Tsv { escapes: s.escapes }, s.delimiter, special)
            }
        };
        Writer {
            component: dialect.component,
            kind,
            delimiter,
            null: dialect.null.clone(),
            empty_as: dialect.empty_as,
            special,
        }
    }

    /// Whether an unquoted empty field reads back as empty text, into an
    /// `Option` or into a field that is not one.
    fn empty_reads_as_text(&self, in_option: bool) -> bool {
        match self.empty_as {
            CsvEmptyAs::EmptyString => true,
            CsvEmptyAs::Default => !in_option,
            CsvEmptyAs::Null => false,
        }
    }

    /// Append `rec` to `buf` as one line, with no line feed.
    ///
    /// # Errors
    ///
    /// A [`SerError`] naming the column and the kind of failure. `buf` may
    /// then hold part of the record.
    pub(crate) fn record<T: Serialize + ?Sized>(
        &self,
        rec: &T,
        buf: &mut BytesMut,
    ) -> Result<(), SerError> {
        let start = buf.len();
        rec.serialize(RowSer {
            out: Out {
                w: self,
                buf,
                column: 0,
            },
        })?;
        if buf.len() == start {
            return Err(SerError {
                column: None,
                text: BLANK,
                shape: false,
            });
        }
        Ok(())
    }
}

/// The settings, without the byte table they were settled into.
impl fmt::Debug for Writer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Writer")
            .field("component", &self.component)
            .field("kind", &self.kind)
            .field("delimiter", &char::from(self.delimiter))
            .field(
                "null_marker",
                &self.null.as_deref().map(String::from_utf8_lossy),
            )
            .field("empty_as", &self.empty_as)
            .finish()
    }
}

/// Where one record's fields go.
struct Out<'a> {
    w: &'a Writer,
    buf: &'a mut BytesMut,
    column: usize,
}

impl Out<'_> {
    fn err(&self, text: &'static str) -> SerError {
        SerError::at(self.column, text)
    }

    /// Start the next field: a delimiter before every field but the first.
    fn next_field(&mut self) {
        if self.column > 0 {
            self.buf.extend_from_slice(&[self.w.delimiter]);
        }
    }

    /// Write a null field: the null marker as it is, since the reader
    /// compares a field with it before undoing any escape, or an unquoted
    /// empty field when the section has none and an empty field reads back
    /// as null. The encoder refuses a marker that holds a byte which would
    /// end or change the field, so only a byte-order mark at the record's
    /// start is left to refuse here.
    fn null(&mut self) -> Result<(), SerError> {
        match &self.w.null {
            Some(m) => {
                if self.column == 0 && m.starts_with(BOM) {
                    return Err(self.err(NULL_IS_TEXT));
                }
                self.buf.extend_from_slice(m);
                Ok(())
            }
            None if self.w.empty_reads_as_text(true) => Err(self.err(NULL_IS_TEXT)),
            None => Ok(()),
        }
    }

    /// Whether `t` is written as it is, unquoted and unescaped: it reads
    /// back as itself, and CSV with quoting has no outer blanks to keep.
    fn plain(&self, t: &[u8]) -> bool {
        if t.iter().any(|&b| self.w.special[usize::from(b)]) {
            return false;
        }
        if self.w.null.as_deref() == Some(t) {
            return false;
        }
        if self.column == 0 && t.starts_with(BOM) {
            return false;
        }
        !matches!(self.w.kind, Kind::Csv { trim, quote, .. }
            if (trim || quote.is_some()) && has_outer_blanks(t))
    }

    /// Write text, quoted or escaped where it must be.
    fn text(&mut self, t: &[u8], in_option: bool) -> Result<(), SerError> {
        if t.is_empty() {
            return self.empty_text(in_option);
        }
        match self.w.kind {
            Kind::Csv {
                quote,
                escape,
                quoted_newlines,
                ..
            } => self.csv_text(t, quote, escape, quoted_newlines),
            Kind::Tsv { escapes: true } => self.tsv_text(t),
            Kind::Tsv { escapes: false } => self.raw_text(t),
        }
    }

    /// Empty text: `""` in CSV with quoting, and an empty field elsewhere
    /// when it reads back as empty text.
    fn empty_text(&mut self, in_option: bool) -> Result<(), SerError> {
        if let Kind::Csv { quote: Some(q), .. } = self.w.kind {
            self.buf.extend_from_slice(&[q, q]);
            return Ok(());
        }
        if self.w.empty_reads_as_text(in_option) {
            Ok(())
        } else {
            Err(self.err(EMPTY_IS_NULL))
        }
    }

    /// Text that no quoting or escape can change: written as it is, or
    /// refused.
    fn raw_text(&mut self, t: &[u8]) -> Result<(), SerError> {
        if self.plain(t) {
            self.buf.extend_from_slice(t);
            return Ok(());
        }
        let text = if t.iter().any(|&b| self.w.special[usize::from(b)]) {
            UNWRITABLE
        } else if self.w.null.as_deref() == Some(t) {
            IS_NULL_TEXT
        } else if self.column == 0 && t.starts_with(BOM) {
            LEADING_BOM
        } else {
            BLANKS
        };
        Err(self.err(text))
    }

    fn csv_text(
        &mut self,
        t: &[u8],
        quote: Option<u8>,
        escape: Option<u8>,
        quoted_newlines: bool,
    ) -> Result<(), SerError> {
        let Some(q) = quote else {
            return self.raw_text(t);
        };
        if self.plain(t) {
            self.buf.extend_from_slice(t);
            return Ok(());
        }
        if !quoted_newlines && memchr::memchr(b'\n', t).is_some() {
            return Err(self.err(LINE_FEED));
        }
        self.buf.extend_from_slice(&[q]);
        let mut rest = t;
        // A quote is doubled, and the escape byte escapes itself.
        while let Some(i) = memchr::memchr2(q, escape.unwrap_or(q), rest) {
            self.buf.extend_from_slice(&rest[..=i]);
            self.buf.extend_from_slice(&[rest[i]]);
            rest = &rest[i + 1..];
        }
        self.buf.extend_from_slice(rest);
        self.buf.extend_from_slice(&[q]);
        Ok(())
    }

    fn tsv_text(&mut self, t: &[u8]) -> Result<(), SerError> {
        let start = self.buf.len();
        if self.column == 0 && t.starts_with(BOM) {
            // An escaped first byte keeps the reader from removing the mark.
            self.hex(t[0])?;
            self.tsv_escaped(&t[1..])?;
        } else {
            self.tsv_escaped(t)?;
        }
        if self.w.null.as_deref() != Some(&self.buf[start..]) {
            return Ok(());
        }
        // The written bytes read as null: escape the first byte as hex.
        self.buf.truncate(start);
        self.hex(t[0])?;
        self.tsv_escaped(&t[1..])?;
        if self.w.null.as_deref() == Some(&self.buf[start..]) {
            return Err(self.err(IS_NULL_TEXT));
        }
        Ok(())
    }

    fn hex(&mut self, b: u8) -> Result<(), SerError> {
        let e = hex_escape(b, self.w.delimiter).ok_or_else(|| self.err(UNWRITABLE))?;
        self.buf.extend_from_slice(&e);
        Ok(())
    }

    /// Write `t` with ClickHouse's TSV escapes, and any other delimiter as
    /// `\xHH`.
    fn tsv_escaped(&mut self, t: &[u8]) -> Result<(), SerError> {
        let mut from = 0;
        for (i, &b) in t.iter().enumerate() {
            if !self.w.special[usize::from(b)] {
                continue;
            }
            self.buf.extend_from_slice(&t[from..i]);
            from = i + 1;
            let named = match b {
                b'\\' => b'\\',
                b'\t' => b't',
                b'\n' => b'n',
                b'\r' => b'r',
                0 => b'0',
                0x08 => b'b',
                0x0C => b'f',
                b'\'' => b'\'',
                _ => {
                    self.hex(b)?;
                    continue;
                }
            };
            self.buf.extend_from_slice(&[b'\\', named]);
        }
        self.buf.extend_from_slice(&t[from..]);
        Ok(())
    }

    /// An integer, written in full. Its digits and sign still pass the text
    /// rules, since a delimiter or a null marker can hold them.
    fn integer(&mut self, v: impl itoa::Integer) -> Result<(), SerError> {
        self.text(itoa::Buffer::new().format(v).as_bytes(), false)
    }

    /// A float in the shortest form that reads back to the same value, and
    /// `NaN`, `inf` or `-inf` for one that is not finite.
    fn float(&mut self, v: impl ryu::Float) -> Result<(), SerError> {
        self.text(ryu::Buffer::new().format(v).as_bytes(), false)
    }
}

/// The record as a whole.
struct RowSer<'a> {
    out: Out<'a>,
}

impl<'a> RowSer<'a> {
    /// A record of one field.
    fn one<T: Serialize + ?Sized>(mut self, v: &T) -> Result<(), SerError> {
        v.serialize(FieldSer {
            out: &mut self.out,
            in_option: false,
        })
    }

    fn fields(self) -> Fields<'a> {
        Fields { out: self.out }
    }
}

macro_rules! one_field {
    ($($method:ident $t:ty;)*) => {
        $(
            fn $method(self, v: $t) -> Result<(), SerError> {
                self.one(&v)
            }
        )*
    };
}

impl<'a> ser::Serializer for RowSer<'a> {
    type Ok = ();
    type Error = SerError;
    type SerializeSeq = Fields<'a>;
    type SerializeTuple = Fields<'a>;
    type SerializeTupleStruct = Fields<'a>;
    type SerializeTupleVariant = Impossible<(), SerError>;
    type SerializeMap = Impossible<(), SerError>;
    type SerializeStruct = Fields<'a>;
    type SerializeStructVariant = Impossible<(), SerError>;

    one_field! {
        serialize_bool bool; serialize_i8 i8; serialize_i16 i16; serialize_i32 i32;
        serialize_i64 i64; serialize_i128 i128; serialize_u8 u8; serialize_u16 u16;
        serialize_u32 u32; serialize_u64 u64; serialize_u128 u128; serialize_f32 f32;
        serialize_f64 f64; serialize_char char; serialize_str &str; serialize_bytes &[u8];
    }

    fn serialize_none(self) -> Result<(), SerError> {
        self.one(&None::<()>)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> Result<(), SerError> {
        self.one(&Some(v))
    }

    fn serialize_unit(self) -> Result<(), SerError> {
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), SerError> {
        Ok(())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), SerError> {
        self.one(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        v: &T,
    ) -> Result<(), SerError> {
        v.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _v: &T,
    ) -> Result<(), SerError> {
        Err(SerError::shape(None, NESTED))
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Fields<'a>, SerError> {
        Ok(self.fields())
    }

    fn serialize_tuple(self, _len: usize) -> Result<Fields<'a>, SerError> {
        Ok(self.fields())
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Fields<'a>, SerError> {
        Ok(self.fields())
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, SerError> {
        Err(SerError::shape(None, NESTED))
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, SerError> {
        Err(SerError::shape(None, MAP_ROW))
    }

    fn serialize_struct(self, _name: &'static str, _len: usize) -> Result<Fields<'a>, SerError> {
        Ok(self.fields())
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, SerError> {
        Err(SerError::shape(None, NESTED))
    }
}

/// A record's fields, one per element.
struct Fields<'a> {
    out: Out<'a>,
}

impl Fields<'_> {
    fn field<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), SerError> {
        self.out.next_field();
        v.serialize(FieldSer {
            out: &mut self.out,
            in_option: false,
        })?;
        self.out.column += 1;
        Ok(())
    }
}

impl ser::SerializeSeq for Fields<'_> {
    type Ok = ();
    type Error = SerError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), SerError> {
        self.field(v)
    }

    fn end(self) -> Result<(), SerError> {
        Ok(())
    }
}

impl ser::SerializeTuple for Fields<'_> {
    type Ok = ();
    type Error = SerError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), SerError> {
        self.field(v)
    }

    fn end(self) -> Result<(), SerError> {
        Ok(())
    }
}

impl ser::SerializeTupleStruct for Fields<'_> {
    type Ok = ();
    type Error = SerError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, v: &T) -> Result<(), SerError> {
        self.field(v)
    }

    fn end(self) -> Result<(), SerError> {
        Ok(())
    }
}

impl ser::SerializeStruct for Fields<'_> {
    type Ok = ();
    type Error = SerError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _key: &'static str,
        v: &T,
    ) -> Result<(), SerError> {
        self.field(v)
    }

    /// A skipped field is written as null, so the columns after it keep
    /// their positions.
    fn skip_field(&mut self, _key: &'static str) -> Result<(), SerError> {
        self.field(&None::<()>)
    }

    fn end(self) -> Result<(), SerError> {
        Ok(())
    }
}

/// The struct `serde_json` writes a `Number` as under its
/// `arbitrary_precision` feature: one field holding the number's text.
const JSON_NUMBER: &str = "$serde_json::private::Number";

/// A `serde_json` number's one field, written as the number's text.
struct JsonNumber<'o, 'a> {
    out: &'o mut Out<'a>,
    written: bool,
}

impl ser::SerializeStruct for JsonNumber<'_, '_> {
    type Ok = ();
    type Error = SerError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _key: &'static str,
        v: &T,
    ) -> Result<(), SerError> {
        if self.written {
            return Err(SerError::shape(Some(self.out.column), NESTED));
        }
        self.written = true;
        v.serialize(FieldSer {
            out: &mut *self.out,
            in_option: false,
        })
    }

    fn end(self) -> Result<(), SerError> {
        Ok(())
    }
}

/// One field.
struct FieldSer<'o, 'a> {
    out: &'o mut Out<'a>,
    in_option: bool,
}

impl FieldSer<'_, '_> {
    fn nested(&self) -> SerError {
        SerError::shape(Some(self.out.column), NESTED)
    }
}

macro_rules! number_field {
    ($kind:ident; $($method:ident $t:ty;)*) => {
        $(
            fn $method(self, v: $t) -> Result<(), SerError> {
                self.out.$kind(v)
            }
        )*
    };
}

impl<'o, 'a> ser::Serializer for FieldSer<'o, 'a> {
    type Ok = ();
    type Error = SerError;
    type SerializeSeq = Impossible<(), SerError>;
    type SerializeTuple = Impossible<(), SerError>;
    type SerializeTupleStruct = Impossible<(), SerError>;
    type SerializeTupleVariant = Impossible<(), SerError>;
    type SerializeMap = Impossible<(), SerError>;
    type SerializeStruct = JsonNumber<'o, 'a>;
    type SerializeStructVariant = Impossible<(), SerError>;

    number_field! {
        integer;
        serialize_i8 i8; serialize_i16 i16; serialize_i32 i32; serialize_i64 i64;
        serialize_i128 i128; serialize_u8 u8; serialize_u16 u16; serialize_u32 u32;
        serialize_u64 u64; serialize_u128 u128;
    }

    number_field! {
        float;
        serialize_f32 f32; serialize_f64 f64;
    }

    fn serialize_bool(self, v: bool) -> Result<(), SerError> {
        let t: &[u8] = if v { b"true" } else { b"false" };
        self.out.text(t, false)
    }

    fn serialize_char(self, v: char) -> Result<(), SerError> {
        let mut b = [0; 4];
        self.out
            .text(v.encode_utf8(&mut b).as_bytes(), self.in_option)
    }

    fn serialize_str(self, v: &str) -> Result<(), SerError> {
        self.out.text(v.as_bytes(), self.in_option)
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<(), SerError> {
        self.out.text(v, self.in_option)
    }

    fn serialize_none(self) -> Result<(), SerError> {
        self.out.null()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> Result<(), SerError> {
        v.serialize(FieldSer {
            out: self.out,
            in_option: true,
        })
    }

    /// A unit reads back from an empty field or a null one.
    fn serialize_unit(self) -> Result<(), SerError> {
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<(), SerError> {
        Ok(())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<(), SerError> {
        self.out.text(variant.as_bytes(), false)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        v: &T,
    ) -> Result<(), SerError> {
        v.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _v: &T,
    ) -> Result<(), SerError> {
        Err(self.nested())
    }

    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, SerError> {
        Err(self.nested())
    }

    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, SerError> {
        Err(self.nested())
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleStruct, SerError> {
        Err(self.nested())
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, SerError> {
        Err(self.nested())
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, SerError> {
        Err(self.nested())
    }

    fn serialize_struct(
        self,
        name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, SerError> {
        if name == JSON_NUMBER {
            Ok(JsonNumber {
                out: self.out,
                written: false,
            })
        } else {
            Err(self.nested())
        }
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, SerError> {
        Err(self.nested())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CsvFormat, CsvFormatConfig, TsvFormat, TsvFormatConfig};
    use serde::Serialize;
    use spate_core::hash::FastMap;

    fn csv(f: impl FnOnce(&mut CsvFormatConfig)) -> Writer {
        let mut c = CsvFormatConfig::default();
        f(&mut c);
        Writer::new(&CsvFormat::new(c).expect("the config validates").0.dialect)
    }

    fn tsv(f: impl FnOnce(&mut TsvFormatConfig)) -> Writer {
        let mut c = TsvFormatConfig::default();
        f(&mut c);
        Writer::new(&TsvFormat::new(c).expect("the config validates").0.dialect)
    }

    fn write<T: Serialize + ?Sized>(w: &Writer, rec: &T) -> Result<Vec<u8>, SerError> {
        let mut buf = BytesMut::new();
        w.record(rec, &mut buf)?;
        Ok(buf.to_vec())
    }

    fn ok<T: Serialize + ?Sized>(w: &Writer, rec: &T) -> String {
        String::from_utf8(write(w, rec).expect("the record writes")).expect("utf-8")
    }

    fn refused<T: Serialize + ?Sized>(w: &Writer, rec: &T) -> (Option<usize>, &'static str) {
        let e = write(w, rec).expect_err("the record is refused");
        assert!(!e.shape, "a text rule is not a shape error: {e:?}");
        (e.column, e.text)
    }

    fn shape<T: Serialize + ?Sized>(w: &Writer, rec: &T) -> (Option<usize>, &'static str) {
        let e = write(w, rec).expect_err("the record is refused");
        assert!(e.shape, "a shape error: {e:?}");
        (e.column, e.text)
    }

    /// Each byte TSV names an escape for is written as that escape, byte for
    /// byte; the delimiter, when it is not a tab, as `\xHH`.
    #[test]
    fn tsv_writes_each_named_escape() {
        let w = tsv(|_| {});
        assert_eq!(
            ok(&w, &("a\\b\tc\nd\re\0f\u{8}g\u{c}h'i",)),
            "a\\\\b\\tc\\nd\\re\\0f\\bg\\fh\\'i"
        );
        let w = tsv(|c| c.delimiter = '|');
        assert_eq!(ok(&w, &("a|b\tc", 1)), "a\\x7Cb\\tc|1");
    }

    /// Each serde shape a record or a field can take writes the bytes the
    /// reader reads back: a bare `Option` or newtype as a record of one
    /// field, a tuple struct, a skipped field as null, and a `char`, bytes,
    /// a unit variant and a newtype inside a field. A newtype variant inside
    /// a field is a nested value.
    #[test]
    fn each_serde_shape_writes() {
        #[derive(Serialize)]
        struct Id(i64);
        #[derive(Serialize)]
        struct Pair(i64, &'static str);
        #[derive(Serialize)]
        struct Sparse {
            a: i64,
            #[serde(skip_serializing_if = "Option::is_none")]
            b: Option<i64>,
            c: i64,
        }
        #[derive(Serialize)]
        enum Color {
            Red,
            Tagged(i64),
        }
        struct Raw(&'static [u8]);
        impl Serialize for Raw {
            fn serialize<S: ser::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_bytes(self.0)
            }
        }
        let w = csv(|_| {});
        assert_eq!(ok(&w, &None::<i64>), "\\N");
        assert_eq!(ok(&w, &Some(5)), "5");
        assert_eq!(ok(&w, &Id(7)), "7");
        assert_eq!(ok(&w, &Pair(1, "x")), "1,x");
        assert_eq!(
            ok(
                &w,
                &Sparse {
                    a: 1,
                    b: None,
                    c: 3
                }
            ),
            "1,\\N,3"
        );
        assert_eq!(
            ok(
                &w,
                &Sparse {
                    a: 1,
                    b: Some(2),
                    c: 3
                }
            ),
            "1,2,3"
        );
        assert_eq!(
            ok(&w, &('q', Raw(b"a,b"), Color::Red, Id(4))),
            "q,\"a,b\",Red,4"
        );
        assert_eq!(shape(&w, &(1, Color::Tagged(2))), (Some(1), NESTED));
    }

    /// A `serde_json` number writes as its text whether or not
    /// `arbitrary_precision` is on, which writes it as a one-field struct.
    /// Any other struct inside a field is nested, and so is that struct with
    /// a second field.
    #[test]
    fn a_json_number_writes_as_its_text() {
        struct Precise(&'static str, usize);
        impl Serialize for Precise {
            fn serialize<S: ser::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                use ser::SerializeStruct;
                let mut st = s.serialize_struct(JSON_NUMBER, self.1)?;
                for _ in 0..self.1 {
                    st.serialize_field(JSON_NUMBER, self.0)?;
                }
                st.end()
            }
        }
        #[derive(Serialize)]
        struct Other {
            a: i64,
        }
        let w = csv(|_| {});
        assert_eq!(ok(&w, &serde_json::json!([1, 2.5, -3])), "1,2.5,-3");
        assert_eq!(
            ok(&w, &(Precise("1.50", 1), Some(Precise("7", 1)))),
            "1.50,7"
        );
        assert_eq!(
            ok(&w, &Precise("12345678901234567890123", 1)),
            "12345678901234567890123"
        );
        assert_eq!(shape(&w, &(1, Precise("1", 2))), (Some(1), NESTED));
        assert_eq!(shape(&w, &(1, Other { a: 1 })), (Some(1), NESTED));
        let w = csv(|c| c.delimiter = '.');
        assert_eq!(ok(&w, &(Precise("1.5", 1), 2)), "\"1.5\".2");
    }

    /// The default TSV section writes `None` as its `\N` marker, which the
    /// reader compares before undoing escapes, and no record ends in a line
    /// feed.
    #[test]
    fn tsv_writes_none_as_its_marker() {
        let w = tsv(|_| {});
        assert_eq!(ok(&w, &(None::<String>, 1)), "\\N\t1");
        assert_eq!(ok(&w, &("a", None::<i64>)), "a\t\\N");
    }

    /// Under `quote: none` and `trim`, outer blanks are refused for the
    /// blanks in any column, and a byte-order mark after the first is data.
    #[test]
    fn a_later_column_is_refused_for_its_own_rule() {
        let w = csv(|c| {
            c.quote = None;
            c.trim = true;
        });
        assert_eq!(refused(&w, &(" a", "b")), (Some(0), BLANKS));
        assert_eq!(refused(&w, &("a", " b")), (Some(1), BLANKS));
        assert_eq!(ok(&w, &("a", "\u{feff}b")), "a,\u{feff}b");
    }

    /// Inside quotes CSV doubles each quote byte, and the escape byte when
    /// one is set.
    #[test]
    fn csv_doubles_quotes_and_the_escape_byte() {
        let w = csv(|_| {});
        assert_eq!(ok(&w, &("a\"b\"\"", 1)), "\"a\"\"b\"\"\"\"\",1");
        let w = csv(|c| c.escape = Some('\\'));
        assert_eq!(ok(&w, &("a\\b\"c", 1)), "\"a\\\\b\"\"c\",1");
    }

    /// CSV quotes text with outer spaces or tabs whatever `trim` says, since a
    /// reader that trims would drop them. Without quoting they are written
    /// plain when `trim` is off and refused when it is on.
    #[test]
    fn csv_quotes_outer_blanks() {
        let w = csv(|_| {});
        assert_eq!(
            ok(&w, &(" lead", "trail\t", "mid dle")),
            "\" lead\",\"trail\t\",mid dle"
        );
        let w = csv(|c| c.quote = None);
        assert_eq!(ok(&w, &(" lead", "trail\t")), " lead,trail\t");
        let w = csv(|c| {
            c.quote = None;
            c.trim = true;
        });
        assert_eq!(refused(&w, &("a", " lead")), (Some(1), BLANKS));
    }

    /// A byte-order mark starting the first field is quoted (CSV) or its first
    /// byte escaped (TSV), so the reader does not remove it. Later fields are
    /// written as they are.
    #[test]
    fn a_leading_bom_is_kept() {
        let w = csv(|_| {});
        assert_eq!(
            ok(&w, &("\u{feff}x", "\u{feff}y")),
            "\"\u{feff}x\",\u{feff}y"
        );
        let w = tsv(|_| {});
        assert_eq!(
            write(&w, &("\u{feff}x", "\u{feff}y")).unwrap(),
            b"\\xEF\xBB\xBFx\t\xEF\xBB\xBFy"
        );
    }

    /// A `None` in the first field under a marker that starts with a
    /// byte-order mark is refused, since the reader removes the mark there.
    /// In any later field the marker is written.
    #[test]
    fn a_bom_led_marker_is_refused_only_in_the_first_field() {
        let w = csv(|c| c.null_marker = Some("\u{feff}N".to_owned()));
        assert_eq!(refused(&w, &(None::<i64>, 1)), (Some(0), NULL_IS_TEXT));
        assert_eq!(ok(&w, &(1, None::<i64>)), "1,\u{feff}N");
    }

    /// Text equal to the marker is quoted (CSV) or escaped (TSV), so it reads
    /// back as text; a marker with no escape in it gets its first byte as
    /// `\xHH`.
    #[test]
    fn text_equal_to_the_marker_reads_back_as_text() {
        assert_eq!(ok(&csv(|_| {}), &("\\N", 1)), "\"\\N\",1");
        assert_eq!(ok(&tsv(|_| {}), &("\\N", 1)), "\\\\N\t1");
        let w = tsv(|c| c.null_marker = Some("NULL".to_owned()));
        assert_eq!(ok(&w, &("NULL", None::<i64>)), "\\x4EULL\tNULL");
    }

    /// Without quoting or escapes, text equal to the marker and text starting
    /// with a byte-order mark cannot be written so they read back.
    #[test]
    fn unquoted_text_that_reads_back_as_something_else_is_refused() {
        let none = csv(|c| c.quote = None);
        let raw = tsv(|c| c.escapes = false);
        for w in [&none, &raw] {
            assert_eq!(refused(w, &("a", "\\N")), (Some(1), IS_NULL_TEXT));
            assert_eq!(refused(w, &("\u{feff}x", 1)), (Some(0), LEADING_BOM));
        }
    }

    /// Empty text and `None` under each `empty_as`, with a marker and
    /// without. CSV writes empty text as `""`, which is never null.
    #[test]
    fn empty_text_and_none_under_each_empty_as() {
        use CsvEmptyAs::{Default, EmptyString, Null};
        let some_empty = (Some(""), "x");
        let none = (None::<&str>, "x");
        let empty = ("", "x");
        let w = csv(|c| {
            c.null_marker = None;
            c.empty_as = Null;
        });
        assert_eq!(ok(&w, &some_empty), "\"\",x");
        assert_eq!(ok(&w, &none), ",x");
        assert_eq!(ok(&w, &empty), "\"\",x");
        let w = csv(|c| {
            c.null_marker = None;
            c.empty_as = EmptyString;
        });
        assert_eq!(refused(&w, &none), (Some(0), NULL_IS_TEXT));

        // TSV: (empty_as, marker) → Some(""), None, "".
        type Want = (
            Result<&'static str, &'static str>,
            Result<&'static str, &'static str>,
            Result<&'static str, &'static str>,
        );
        let cases: [(CsvEmptyAs, bool, Want); 6] = [
            (EmptyString, true, (Ok("\tx"), Ok("\\N\tx"), Ok("\tx"))),
            (
                Null,
                true,
                (Err(EMPTY_IS_NULL), Ok("\\N\tx"), Err(EMPTY_IS_NULL)),
            ),
            (Default, true, (Err(EMPTY_IS_NULL), Ok("\\N\tx"), Ok("\tx"))),
            (
                EmptyString,
                false,
                (Ok("\tx"), Err(NULL_IS_TEXT), Ok("\tx")),
            ),
            (
                Null,
                false,
                (Err(EMPTY_IS_NULL), Ok("\tx"), Err(EMPTY_IS_NULL)),
            ),
            (Default, false, (Err(EMPTY_IS_NULL), Ok("\tx"), Ok("\tx"))),
        ];
        for (empty_as, marker, want) in cases {
            let w = tsv(|c| {
                c.empty_as = empty_as;
                if !marker {
                    c.null_marker = None;
                }
            });
            let got = |r: Result<Vec<u8>, SerError>| {
                r.map(|b| -> &'static str { String::from_utf8(b).unwrap().leak() })
                    .map_err(|e| e.text)
            };
            let got = (
                got(write(&w, &some_empty)),
                got(write(&w, &none)),
                got(write(&w, &empty)),
            );
            assert_eq!(got, want, "{empty_as:?}, marker {marker}");
        }
    }

    /// Bytes that no quoting or escape lets this section write are refused;
    /// a TSV delimiter other than tab is written as `\xHH`.
    #[test]
    fn unwritable_bytes_are_refused() {
        let w = csv(|c| c.quoted_newlines = false);
        assert_eq!(refused(&w, &("a", "b\nc")), (Some(1), LINE_FEED));
        assert_eq!(ok(&w, &("a", "b\rc")), "a,\"b\rc\"");
        let w = csv(|c| c.quote = None);
        assert_eq!(refused(&w, &("a,b",)), (Some(0), UNWRITABLE));
        assert_eq!(refused(&w, &("a\rb",)), (Some(0), UNWRITABLE));
        let w = tsv(|c| c.escapes = false);
        assert_eq!(refused(&w, &("a\rb",)), (Some(0), UNWRITABLE));
        let w = tsv(|c| c.delimiter = ',');
        assert_eq!(ok(&w, &("a,b", "c\td")), "a\\x2Cb,c\\td");
    }

    /// The hex escape picks the case whose digits hold no delimiter, and
    /// refuses a byte whose hex holds the delimiter in both cases: a digit
    /// delimiter's own byte.
    #[test]
    fn the_hex_escape_avoids_the_delimiter() {
        let w = tsv(|c| c.delimiter = 'E');
        assert_eq!(write(&w, &("\u{feff}x",)).unwrap(), b"\\xef\xBB\xBFx");
        let w = tsv(|c| c.delimiter = '3');
        assert_eq!(refused(&w, &("a", "b3")), (Some(1), UNWRITABLE));
        assert_eq!(ok(&w, &("a", "b")), "a3b");
    }

    /// A number whose bytes hold the delimiter, or equal the marker, is
    /// quoted or escaped as text is.
    #[test]
    fn a_number_that_collides_is_quoted_or_escaped() {
        assert_eq!(ok(&csv(|c| c.delimiter = '.'), &(1.5, 2)), "\"1.5\".2");
        assert_eq!(ok(&tsv(|c| c.delimiter = '.'), &(1.5, 2)), "1\\x2E5.2");
        assert_eq!(
            ok(&csv(|c| c.null_marker = Some("0".to_owned())), &(0, 1)),
            "\"0\",1"
        );
        assert_eq!(
            ok(&tsv(|c| c.null_marker = Some("0".to_owned())), &(0, 1)),
            "\\x30\t1"
        );
    }

    /// Floats are written in the shortest form that reads back to the same
    /// value, at most 24 bytes, and integers in full, at most 40. A colliding
    /// dialect adds its quotes or escapes on top.
    #[test]
    fn numbers_are_short_and_exact() {
        let w = csv(|_| {});
        let cases: [(f64, &str); 8] = [
            (1e300, "1e300"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e308"),
            (-1.797_693_134_862_315_5e-308, "-1.7976931348623155e-308"),
            (-0.0, "-0.0"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
        ];
        for (v, want) in cases {
            assert_eq!(ok(&w, &(v,)), want);
            assert!(want.len() <= 24, "{want}");
        }
        assert_eq!(ok(&w, &(1.1_f32,)), "1.1");
        let min = ok(&w, &(i128::MIN,));
        assert_eq!(min, i128::MIN.to_string());
        assert_eq!(min.len(), 40);
        assert_eq!(ok(&w, &(u128::MAX,)), u128::MAX.to_string());

        let v = -1.797_693_134_862_315_5e-308_f64;
        let quoted = ok(&csv(|c| c.delimiter = '.'), &(v,));
        assert_eq!(quoted, "\"-1.7976931348623155e-308\"");
        assert_eq!(quoted.len(), 26);
        assert_eq!(
            ok(&tsv(|c| c.delimiter = '-'), &(v,)),
            "\\x2D1.7976931348623155e\\x2D308"
        );
    }

    /// A unit writes an empty field. `Some(None)` writes as `None` does, and
    /// `Some(())` as an empty field. A record that writes no bytes is refused,
    /// since it would read back as a blank line.
    #[test]
    fn units_and_nested_options() {
        let w = csv(|_| {});
        assert_eq!(ok(&w, &(1, (), 2)), "1,,2");
        assert_eq!(ok(&w, &(Some(None::<i64>), Some(()), 3)), "\\N,,3");
        assert_eq!(refused(&w, &((),)), (None, BLANK));
        #[derive(Serialize)]
        struct Nothing {}
        assert_eq!(refused(&w, &Nothing {}), (None, BLANK));
    }

    /// A record of the wrong shape is a shape error, which the encoder
    /// classes by whether it is the first record; text rules are not.
    #[test]
    fn shape_errors_are_marked() {
        #[derive(Serialize)]
        struct Inner {
            a: i64,
        }
        #[derive(Serialize)]
        struct Flat {
            a: i64,
            #[serde(flatten)]
            rest: FastMap<String, i64>,
        }
        #[derive(Serialize)]
        struct WithVec {
            a: i64,
            b: Vec<u8>,
        }
        #[derive(Serialize)]
        struct WithMap {
            a: i64,
            b: FastMap<String, i64>,
        }
        #[derive(Serialize)]
        struct WithStruct {
            a: i64,
            b: Inner,
        }
        #[derive(Serialize)]
        enum Row {
            Unit,
            Newtype(i64),
            Tuple(i64, i64),
            Struct { a: i64 },
        }
        let w = csv(|_| {});
        assert_eq!(shape(&w, &FastMap::from_iter([("a", 1)])), (None, MAP_ROW));
        let flat = Flat {
            a: 1,
            rest: FastMap::default(),
        };
        assert_eq!(shape(&w, &flat), (None, MAP_ROW));
        assert_eq!(shape(&w, &serde_json::json!({ "a": 1 })), (None, MAP_ROW));
        assert_eq!(ok(&w, &serde_json::json!(["1", "b"])), "1,b");
        let with_vec = WithVec { a: 1, b: vec![1] };
        assert_eq!(shape(&w, &with_vec), (Some(1), NESTED));
        let with_map = WithMap {
            a: 1,
            b: FastMap::default(),
        };
        assert_eq!(shape(&w, &with_map), (Some(1), NESTED));
        let with_struct = WithStruct {
            a: 1,
            b: Inner { a: 2 },
        };
        assert_eq!(shape(&w, &with_struct), (Some(1), NESTED));
        assert_eq!(ok(&w, &(1, None::<Vec<u8>>)), "1,\\N");
        assert_eq!(shape(&w, &(1, Some(vec![1_u8]))), (Some(1), NESTED));
        assert_eq!(ok(&w, &Row::Unit), "Unit");
        assert_eq!(shape(&w, &Row::Newtype(1)), (None, NESTED));
        assert_eq!(shape(&w, &Row::Tuple(1, 2)), (None, NESTED));
        assert_eq!(shape(&w, &Row::Struct { a: 1 }), (None, NESTED));
    }

    /// A `Serialize` impl's own message never reaches the error, since it
    /// could hold the record's values.
    #[test]
    fn a_custom_error_drops_its_message() {
        struct Leaky;
        impl Serialize for Leaky {
            fn serialize<S: ser::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(ser::Error::custom(format_args!("secret {}", 4111)))
            }
        }
        let e = write(&csv(|_| {}), &(1, Leaky)).expect_err("refused");
        let text = e.to_string();
        assert!(!text.contains("secret") && !text.contains("4111"), "{text}");
        assert_eq!(text, CUSTOM);
    }

    /// The writer's `Debug` holds its settings, with no byte table.
    #[test]
    fn debug_shows_the_settings() {
        let got = format!("{:?}", tsv(|_| {}));
        assert_eq!(
            got,
            "Writer { component: \"tsv\", kind: Tsv { escapes: true }, delimiter: '\\t', \
             null_marker: Some(\"\\\\N\"), empty_as: EmptyString }"
        );
    }
}
