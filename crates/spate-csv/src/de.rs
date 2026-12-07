//! A serde `Deserializer` over one record's fields.
//!
//! A struct binds its fields to columns by name when the record has names
//! (`columns`, or a `Document` header), and by position otherwise. A
//! primitive or `Option` target reads a record of one field. Error text is
//! fixed per kind, with the column it is in, and holds nothing from the
//! record: serde's own messages quote the value, so they are replaced.

use crate::config::{CsvEmptyAs, CsvRagged, Dialect};
use crate::field::{self, Raw};
use crate::scan::Span;
use serde::de::{self, DeserializeSeed, IntoDeserializer, MapAccess, SeqAccess, Visitor};
use std::cmp::Ordering;
use std::fmt;

/// A record that could not be decoded: the column, when one is to blame,
/// and fixed text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DeError {
    pub(crate) column: Option<usize>,
    pub(crate) text: &'static str,
}

impl DeError {
    pub(crate) fn at(column: usize, text: &'static str) -> DeError {
        DeError {
            column: Some(column),
            text,
        }
    }

    /// Blame `column` when nothing narrower is known.
    fn in_column(mut self, column: usize) -> DeError {
        self.column.get_or_insert(column);
        self
    }
}

impl fmt::Display for DeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.column {
            Some(c) => write!(f, "column {c}: {}", self.text),
            None => f.write_str(self.text),
        }
    }
}

impl std::error::Error for DeError {}

pub(crate) const MISMATCH: &str = "the field does not match the record type";
pub(crate) const MISSING: &str = "the record has no column for a field of the record type";
pub(crate) const UNKNOWN: &str = "a column has no field in the record type";
pub(crate) const RAGGED: &str = "the record has a different number of fields than expected";
pub(crate) const NEED_NAMES: &str = "binding by name needs `columns` or a header";
pub(crate) const NULL_FIELD: &str = "a null field into a field that is not an `Option`";
pub(crate) const EMPTY_FIELD: &str = "an empty field into a field that is not an `Option`";
pub(crate) const EMPTY_NOT_TEXT: &str = "an empty field into a field that is not text";
pub(crate) const NOT_TEXT: &str = "the field is not UTF-8 text";
pub(crate) const NOT_INT: &str = "the field is not an integer in the field type's range";
pub(crate) const NOT_FLOAT: &str = "the field is not a number";
pub(crate) const NOT_BOOL: &str = "the field is not `true`, `false`, `1` or `0`";
pub(crate) const NOT_CHAR: &str = "the field is not one character";
pub(crate) const NOT_UNIT: &str = "the field is not empty";
pub(crate) const NESTED: &str = "a field cannot hold a nested value";

impl de::Error for DeError {
    fn custom<T: fmt::Display>(_msg: T) -> Self {
        DeError {
            column: None,
            text: MISMATCH,
        }
    }

    fn missing_field(_field: &'static str) -> Self {
        DeError {
            column: None,
            text: MISSING,
        }
    }

    fn unknown_field(_field: &str, _expected: &'static [&'static str]) -> Self {
        DeError {
            column: None,
            text: UNKNOWN,
        }
    }
}

/// How many fields a record of `n` fields is read as, given the `expected`
/// count when one is known.
///
/// # Errors
///
/// [`RAGGED`] when the counts differ and padding cannot close the gap.
pub(crate) fn width(
    ragged: CsvRagged,
    n: usize,
    expected: Option<usize>,
) -> Result<usize, DeError> {
    let Some(e) = expected else {
        return Ok(n);
    };
    match (n.cmp(&e), ragged) {
        (Ordering::Equal, _) | (Ordering::Less, CsvRagged::Pad) => Ok(e),
        _ => Err(DeError {
            column: None,
            text: RAGGED,
        }),
    }
}

/// One record's fields, as serde reads them.
pub(crate) struct RowDe<'r, 's> {
    pub(crate) dialect: &'r Dialect,
    pub(crate) buf: &'r [u8],
    pub(crate) spans: &'r [Span],
    pub(crate) names: Option<&'r [Box<str>]>,
    pub(crate) scratch: &'s mut Vec<u8>,
}

impl RowDe<'_, '_> {
    /// Field `i`, or null past the record's last field.
    fn field(&mut self, i: usize) -> Result<FieldDe<'_>, DeError> {
        let raw = match self.spans.get(i) {
            Some(&span) => field::read(self.dialect, self.buf, span, self.scratch)
                .map_err(|text| DeError::at(i, text))?,
            None => Raw::Null,
        };
        Ok(FieldDe {
            raw,
            empty_as: self.dialect.empty_as,
            column: i,
        })
    }

    fn width(&self, expected: Option<usize>) -> Result<usize, DeError> {
        width(self.dialect.ragged, self.spans.len(), expected)
    }

    /// The record's one field, for a target that is not a sequence or map.
    fn one(&mut self) -> Result<FieldDe<'_>, DeError> {
        self.width(Some(1))?;
        self.field(0)
    }

    fn seq<'de, V: Visitor<'de>>(self, width: usize, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_seq(Fields {
            row: self,
            next: 0,
            width,
        })
    }
}

macro_rules! forward_to_one_field {
    ($($method:ident)*) => {
        $(
            fn $method<V: Visitor<'de>>(mut self, visitor: V) -> Result<V::Value, DeError> {
                self.one()?.$method(visitor)
            }
        )*
    };
}

impl<'de> de::Deserializer<'de> for RowDe<'_, '_> {
    type Error = DeError;

    forward_to_one_field! {
        deserialize_bool deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64
        deserialize_i128 deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64
        deserialize_u128 deserialize_f32 deserialize_f64 deserialize_char deserialize_str
        deserialize_string deserialize_bytes deserialize_byte_buf deserialize_option
        deserialize_identifier
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        if self.names.is_some() {
            self.deserialize_map(visitor)
        } else {
            self.deserialize_seq(visitor)
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        let width = self.width(None)?;
        self.seq(width, visitor)
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        let width = self.width(Some(len))?;
        self.seq(width, visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        let Some(names) = self.names else {
            return Err(DeError {
                column: None,
                text: NEED_NAMES,
            });
        };
        // Under `pad` a short record reads its missing fields as null, so the
        // map always has one entry per name.
        self.width(Some(names.len()))?;
        visitor.visit_map(Named {
            row: self,
            names,
            next: 0,
        })
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        if self.names.is_some() {
            self.deserialize_map(visitor)
        } else {
            self.deserialize_tuple(fields.len(), visitor)
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        mut self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.one()?.deserialize_enum(name, variants, visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_unit()
    }
}

/// The fields of a record, by position.
struct Fields<'r, 's> {
    row: RowDe<'r, 's>,
    next: usize,
    width: usize,
}

impl<'de> SeqAccess<'de> for Fields<'_, '_> {
    type Error = DeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, DeError> {
        if self.next >= self.width {
            return Ok(None);
        }
        let i = self.next;
        self.next += 1;
        let field = self.row.field(i)?;
        seed.deserialize(field)
            .map(Some)
            .map_err(|e| e.in_column(i))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.width - self.next)
    }
}

/// The fields of a record, by name.
struct Named<'r, 's> {
    row: RowDe<'r, 's>,
    names: &'r [Box<str>],
    next: usize,
}

impl<'de> MapAccess<'de> for Named<'_, '_> {
    type Error = DeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, DeError> {
        let Some(name) = self.names.get(self.next) else {
            return Ok(None);
        };
        let key: de::value::StrDeserializer<'_, DeError> = name.as_ref().into_deserializer();
        seed.deserialize(key)
            .map(Some)
            .map_err(|e| e.in_column(self.next))
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, DeError> {
        let i = self.next;
        self.next += 1;
        let field = self.row.field(i)?;
        seed.deserialize(field).map_err(|e| e.in_column(i))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.names.len() - self.next)
    }
}

/// One field, as serde reads it.
pub(crate) struct FieldDe<'a> {
    raw: Raw<'a>,
    empty_as: CsvEmptyAs,
    column: usize,
}

impl<'a> FieldDe<'a> {
    fn err(&self, text: &'static str) -> DeError {
        DeError::at(self.column, text)
    }

    /// The value for a null or empty field into a field that is not text
    /// and not an `Option`: the type's zero under `empty_as: default`, and a
    /// bad record otherwise.
    fn zero_or<V>(&self, zero: impl FnOnce() -> Result<V, DeError>) -> Result<V, DeError> {
        match (self.raw, self.empty_as) {
            (Raw::Null | Raw::Empty, CsvEmptyAs::Default) => zero(),
            (Raw::Null, _) => Err(self.err(NULL_FIELD)),
            (Raw::Empty, CsvEmptyAs::Null) => Err(self.err(EMPTY_FIELD)),
            (Raw::Empty, _) => Err(self.err(EMPTY_NOT_TEXT)),
            (Raw::Text(_), _) => unreachable!("text is parsed, not zeroed"),
        }
    }

    /// The field's text, for a text target. A null or empty field is `""`
    /// where `empty_as` allows it.
    fn text(&self) -> Result<&'a [u8], DeError> {
        match (self.raw, self.empty_as) {
            (Raw::Text(t), _) => Ok(t),
            (Raw::Null, CsvEmptyAs::Default) => Ok(b""),
            (Raw::Empty, CsvEmptyAs::Default | CsvEmptyAs::EmptyString) => Ok(b""),
            (Raw::Null, _) => Err(self.err(NULL_FIELD)),
            (Raw::Empty, _) => Err(self.err(EMPTY_FIELD)),
        }
    }

    fn str(&self) -> Result<&'a str, DeError> {
        std::str::from_utf8(self.text()?).map_err(|_| self.err(NOT_TEXT))
    }

    /// Parse a number or `bool` from text, or zero a null or empty field.
    fn parse<T: std::str::FromStr>(&self, what: &'static str, zero: T) -> Result<T, DeError> {
        match self.raw {
            Raw::Text(t) => std::str::from_utf8(t)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| self.err(what)),
            _ => self.zero_or(|| Ok(zero)),
        }
    }
}

macro_rules! parse_number {
    ($($method:ident $visit:ident $t:ty, $what:expr, $zero:expr;)*) => {
        $(
            fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
                let n: $t = self.parse($what, $zero)?;
                visitor.$visit(n)
            }
        )*
    };
}

impl<'de> de::Deserializer<'de> for FieldDe<'_> {
    type Error = DeError;

    parse_number! {
        deserialize_i8 visit_i8 i8, NOT_INT, 0;
        deserialize_i16 visit_i16 i16, NOT_INT, 0;
        deserialize_i32 visit_i32 i32, NOT_INT, 0;
        deserialize_i64 visit_i64 i64, NOT_INT, 0;
        deserialize_i128 visit_i128 i128, NOT_INT, 0;
        deserialize_u8 visit_u8 u8, NOT_INT, 0;
        deserialize_u16 visit_u16 u16, NOT_INT, 0;
        deserialize_u32 visit_u32 u32, NOT_INT, 0;
        deserialize_u64 visit_u64 u64, NOT_INT, 0;
        deserialize_u128 visit_u128 u128, NOT_INT, 0;
        deserialize_f32 visit_f32 f32, NOT_FLOAT, 0.0;
        deserialize_f64 visit_f64 f64, NOT_FLOAT, 0.0;
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match (self.raw, self.empty_as) {
            (Raw::Null, _) | (Raw::Empty, CsvEmptyAs::Null) => visitor.visit_none(),
            (Raw::Empty, _) => visitor.visit_str(""),
            (Raw::Text(t), _) => match std::str::from_utf8(t) {
                Ok(s) => visitor.visit_str(s),
                Err(_) => visitor.visit_bytes(t),
            },
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        let b = match self.raw {
            Raw::Text(b"true" | b"1") => true,
            Raw::Text(b"false" | b"0") => false,
            Raw::Text(_) => return Err(self.err(NOT_BOOL)),
            _ => self.zero_or(|| Ok(false))?,
        };
        visitor.visit_bool(b)
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        let s = self.str()?;
        let mut chars = s.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) => visitor.visit_char(c),
            _ => Err(self.err(NOT_CHAR)),
        }
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_str(self.str()?)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_bytes(self.text()?)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match (self.raw, self.empty_as) {
            (Raw::Null, _) | (Raw::Empty, CsvEmptyAs::Null | CsvEmptyAs::Default) => {
                visitor.visit_none()
            }
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        match self.raw {
            Raw::Null | Raw::Empty => visitor.visit_unit(),
            Raw::Text(_) => Err(self.err(NOT_UNIT)),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, DeError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, DeError> {
        Err(self.err(NESTED))
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, DeError> {
        Err(self.err(NESTED))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, DeError> {
        Err(self.err(NESTED))
    }

    fn deserialize_map<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, DeError> {
        Err(self.err(NESTED))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, DeError> {
        Err(self.err(NESTED))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, DeError> {
        let variant = match self.raw {
            Raw::Text(_) => self.str()?,
            _ => return self.zero_or(|| Err(self.err(MISMATCH))),
        };
        let column = self.column;
        let name: de::value::StrDeserializer<'_, DeError> = variant.into_deserializer();
        visitor.visit_enum(name).map_err(|e| e.in_column(column))
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, DeError> {
        visitor.visit_unit()
    }
}
