//! A recording serializer: drives a row's `Serialize` impl once and
//! captures each field's *shape* (what the RowBinary serializer would
//! write) instead of bytes, plus a class-based compatibility check
//! between shapes and parsed ClickHouse types.
//!
//! Shape-vs-type checking is permissive: a `u32` field may feed `UInt32`,
//! `DateTime`, or `IPv4`, and unknown server types always pass. Two hard
//! rules apply. The `Nullable` prefix byte is a wire-format difference, so
//! `Option`-ness must match exactly in both directions. A nested struct's
//! field names must equal the names of its `Tuple`'s elements, in order.

use super::typeparse::{ChType, TupleElement};
use serde::ser::{self, Serialize};
use std::{fmt, ops::RangeInclusive};

/// What the RowBinary serializer would write for one value.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Shape {
    /// One byte, 0/1.
    Bool,
    /// Little-endian fixed-width integers.
    I8,
    /// See [`Shape::I8`].
    I16,
    /// See [`Shape::I8`].
    I32,
    /// See [`Shape::I8`].
    I64,
    /// See [`Shape::I8`].
    I128,
    /// See [`Shape::I8`].
    U8,
    /// See [`Shape::I8`].
    U16,
    /// See [`Shape::I8`].
    U32,
    /// See [`Shape::I8`].
    U64,
    /// See [`Shape::I8`].
    U128,
    /// Little-endian IEEE 754.
    F32,
    /// See [`Shape::F32`].
    F64,
    /// LEB128 length + bytes (a `String` column).
    Str,
    /// LEB128 length + bytes (a `String` column, via `serde_bytes`).
    Bytes,
    /// Null-prefix byte + inner value (`Nullable`).
    Option(Box<Shape>),
    /// LEB128 count + homogeneous elements (`Array`); inner shape is
    /// [`Shape::Unknown`] when the first record's sequence is empty.
    Seq(Box<Shape>),
    /// LEB128 count + alternating key, value (`Map`).
    Map(Box<Shape>, Box<Shape>),
    /// Elements back-to-back, no length (`Tuple`, `FixedString`, and the
    /// fixed-byte wire types).
    Tuple(Vec<Shape>),
    /// A nested struct, with the same wire as a `Tuple`. Its field names are
    /// compared with a named tuple's elements.
    Struct(Vec<FieldShape>),
    /// A newtype wrapper: transparent bytes, observable name (the hook
    /// for this crate's wire wrapper types).
    Newtype(&'static str, Box<Shape>),
    /// Nothing observable (empty containers, `None`, `Variant` values) —
    /// always compatible.
    Unknown,
}

/// One top-level row field: its name and recorded shape.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FieldShape {
    /// The struct field's name.
    pub(crate) name: &'static str,
    /// The recorded shape.
    pub(crate) shape: Shape,
}

/// Probing failed, so the row type cannot be validated (and could not be
/// encoded either).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub(crate) enum ProbeError {
    /// The payload is not a struct with named fields.
    #[error("row type must be a struct with named fields to validate against columns (got {0})")]
    NotAStruct(&'static str),
    /// A field's type has no RowBinary representation.
    #[error("type has no RowBinary representation: {0}")]
    Unsupported(&'static str),
    /// A sequence did not report its length.
    #[error("sequences must have a known length ahead of time")]
    SequenceMustHaveLength,
    /// `#[serde(flatten)]`, unsupported on row structs.
    #[error("#[serde(flatten)] is not supported by RowBinary rows")]
    FlattenUnsupported,
    /// `#[serde(skip_serializing_if)]` left a field out.
    #[error(
        "#[serde(skip_serializing_if)] left out field `{0}`: a row must write \
         every field; use an Option<T> field against a Nullable column instead"
    )]
    SkippedField(&'static str),
    /// An error raised by a `Serialize` implementation.
    #[error("serialize error: {0}")]
    Custom(String),
}

impl ser::Error for ProbeError {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        ProbeError::Custom(msg.to_string())
    }
}

/// Record the top-level field shapes of one row value.
pub(crate) fn probe_row<T: Serialize + ?Sized>(row: &T) -> Result<Vec<FieldShape>, ProbeError> {
    match row.serialize(ShapeSer)? {
        Shape::Struct(fields) => Ok(fields),
        other => Err(ProbeError::NotAStruct(kind_name(&other))),
    }
}

fn kind_name(shape: &Shape) -> &'static str {
    match shape {
        Shape::Bool => "a bool",
        Shape::I8 | Shape::I16 | Shape::I32 | Shape::I64 | Shape::I128 => "an integer",
        Shape::U8 | Shape::U16 | Shape::U32 | Shape::U64 | Shape::U128 => "an integer",
        Shape::F32 | Shape::F64 => "a float",
        Shape::Str | Shape::Bytes => "a string",
        Shape::Option(_) => "an Option",
        Shape::Seq(_) => "a sequence",
        Shape::Map(..) => "a map",
        Shape::Tuple(_) => "a tuple",
        Shape::Struct(_) => "a struct",
        Shape::Newtype(..) => "a newtype",
        Shape::Unknown => "an opaque value",
    }
}

struct ShapeSer;

impl ser::Serializer for ShapeSer {
    type Ok = Shape;
    type Error = ProbeError;
    type SerializeSeq = SeqShape;
    type SerializeTuple = TupleShape;
    type SerializeTupleStruct = TupleShape;
    type SerializeTupleVariant = ser::Impossible<Shape, ProbeError>;
    type SerializeMap = MapShape;
    type SerializeStruct = StructShape;
    type SerializeStructVariant = ser::Impossible<Shape, ProbeError>;

    fn serialize_bool(self, _: bool) -> Result<Shape, ProbeError> {
        Ok(Shape::Bool)
    }
    fn serialize_i8(self, _: i8) -> Result<Shape, ProbeError> {
        Ok(Shape::I8)
    }
    fn serialize_i16(self, _: i16) -> Result<Shape, ProbeError> {
        Ok(Shape::I16)
    }
    fn serialize_i32(self, _: i32) -> Result<Shape, ProbeError> {
        Ok(Shape::I32)
    }
    fn serialize_i64(self, _: i64) -> Result<Shape, ProbeError> {
        Ok(Shape::I64)
    }
    fn serialize_i128(self, _: i128) -> Result<Shape, ProbeError> {
        Ok(Shape::I128)
    }
    fn serialize_u8(self, _: u8) -> Result<Shape, ProbeError> {
        Ok(Shape::U8)
    }
    fn serialize_u16(self, _: u16) -> Result<Shape, ProbeError> {
        Ok(Shape::U16)
    }
    fn serialize_u32(self, _: u32) -> Result<Shape, ProbeError> {
        Ok(Shape::U32)
    }
    fn serialize_u64(self, _: u64) -> Result<Shape, ProbeError> {
        Ok(Shape::U64)
    }
    fn serialize_u128(self, _: u128) -> Result<Shape, ProbeError> {
        Ok(Shape::U128)
    }
    fn serialize_f32(self, _: f32) -> Result<Shape, ProbeError> {
        Ok(Shape::F32)
    }
    fn serialize_f64(self, _: f64) -> Result<Shape, ProbeError> {
        Ok(Shape::F64)
    }
    fn serialize_char(self, _: char) -> Result<Shape, ProbeError> {
        Err(ProbeError::Unsupported("char"))
    }
    fn serialize_str(self, _: &str) -> Result<Shape, ProbeError> {
        Ok(Shape::Str)
    }
    fn serialize_bytes(self, _: &[u8]) -> Result<Shape, ProbeError> {
        Ok(Shape::Bytes)
    }

    fn serialize_none(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Option(Box::new(Shape::Unknown)))
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Shape, ProbeError> {
        let inner = value.serialize(ShapeSer)?;
        if matches!(inner, Shape::Option(_)) {
            return Err(ProbeError::Unsupported("nested Option (Option<Option<T>>)"));
        }
        Ok(Shape::Option(Box::new(inner)))
    }

    fn serialize_unit(self) -> Result<Shape, ProbeError> {
        Err(ProbeError::Unsupported("()"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<Shape, ProbeError> {
        Err(ProbeError::Unsupported("unit struct"))
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<Shape, ProbeError> {
        Err(ProbeError::Unsupported("unit enum variant"))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Shape, ProbeError> {
        Ok(Shape::Newtype(name, Box::new(value.serialize(ShapeSer)?)))
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<Shape, ProbeError> {
        // A Variant column value: the column type parses to Other, which
        // always passes, so nothing further needs recording.
        Ok(Shape::Unknown)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<SeqShape, ProbeError> {
        if len.is_none() {
            return Err(ProbeError::SequenceMustHaveLength);
        }
        Ok(SeqShape { first: None })
    }

    fn serialize_tuple(self, _: usize) -> Result<TupleShape, ProbeError> {
        Ok(TupleShape { elems: Vec::new() })
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<TupleShape, ProbeError> {
        Ok(TupleShape { elems: Vec::new() })
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, ProbeError> {
        Err(ProbeError::Unsupported("tuple enum variant"))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<MapShape, ProbeError> {
        if len.is_none() {
            // A length-less map is serde's #[serde(flatten)] lowering.
            return Err(ProbeError::FlattenUnsupported);
        }
        Ok(MapShape {
            key: None,
            value: None,
        })
    }

    fn serialize_struct(self, _: &'static str, len: usize) -> Result<StructShape, ProbeError> {
        Ok(StructShape {
            fields: Vec::with_capacity(len),
        })
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, ProbeError> {
        Err(ProbeError::Unsupported("struct enum variant"))
    }

    #[inline]
    fn is_human_readable(&self) -> bool {
        false
    }
}

struct SeqShape {
    first: Option<Shape>,
}

impl ser::SerializeSeq for SeqShape {
    type Ok = Shape;
    type Error = ProbeError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        if self.first.is_none() {
            self.first = Some(value.serialize(ShapeSer)?);
        }
        Ok(())
    }

    fn end(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Seq(Box::new(self.first.unwrap_or(Shape::Unknown))))
    }
}

struct TupleShape {
    elems: Vec<Shape>,
}

impl ser::SerializeTuple for TupleShape {
    type Ok = Shape;
    type Error = ProbeError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.elems.push(value.serialize(ShapeSer)?);
        Ok(())
    }

    fn end(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Tuple(self.elems))
    }
}

impl ser::SerializeTupleStruct for TupleShape {
    type Ok = Shape;
    type Error = ProbeError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.elems.push(value.serialize(ShapeSer)?);
        Ok(())
    }

    fn end(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Tuple(self.elems))
    }
}

struct MapShape {
    key: Option<Shape>,
    value: Option<Shape>,
}

impl ser::SerializeMap for MapShape {
    type Ok = Shape;
    type Error = ProbeError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), ProbeError> {
        if self.key.is_none() {
            self.key = Some(key.serialize(ShapeSer)?);
        }
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        if self.value.is_none() {
            self.value = Some(value.serialize(ShapeSer)?);
        }
        Ok(())
    }

    fn end(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Map(
            Box::new(self.key.unwrap_or(Shape::Unknown)),
            Box::new(self.value.unwrap_or(Shape::Unknown)),
        ))
    }
}

struct StructShape {
    fields: Vec<FieldShape>,
}

impl ser::SerializeStruct for StructShape {
    type Ok = Shape;
    type Error = ProbeError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), ProbeError> {
        self.fields.push(FieldShape {
            name: key,
            shape: value.serialize(ShapeSer)?,
        });
        Ok(())
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), ProbeError> {
        Err(ProbeError::SkippedField(key))
    }

    fn end(self) -> Result<Shape, ProbeError> {
        Ok(Shape::Struct(self.fields))
    }
}

/// Which encoder is asking. `FixedString(N)` is the one column class the two
/// wire formats take a different Rust field for, so the check has to know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wire {
    /// Row-wise: every field is exactly the column's width.
    RowBinary,
    /// Columnar: the writer pads a short `FixedString` value.
    Native,
}

/// Why a recorded shape cannot feed a column type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Misfit {
    /// The type classes differ.
    Type,
    /// A nested struct's field is not the `Tuple` element at its position.
    Name {
        /// The struct field's serialized name.
        field: &'static str,
        /// The element's name, as the server reported it.
        element: String,
    },
}

/// Class-based compatibility between a recorded shape and a parsed
/// column type. Permissive except for the `Nullable` hard rule and the names
/// of a nested struct's fields.
///
/// # Errors
///
/// The first [`Misfit`] in field order.
pub(crate) fn compatible(shape: &Shape, ty: &ChType, wire: Wire) -> Result<(), Misfit> {
    // LowCardinality is wire-transparent on insert.
    if let ChType::LowCardinality(inner) = ty {
        return compatible(shape, inner, wire);
    }

    // The Nullable null-prefix byte is a wire-format difference:
    // Option-ness must match exactly, both directions, before any
    // permissiveness applies.
    match (shape, ty) {
        (Shape::Option(inner), ChType::Nullable(t)) => return compatible(inner, t, wire),
        (Shape::Option(_), _) | (_, ChType::Nullable(_)) => return Err(Misfit::Type),
        _ => {}
    }

    if matches!(shape, Shape::Unknown) {
        return Ok(());
    }

    // Unknown server types never fail validation, neither unparsed
    // constructors (Other) nor parameterless names outside the known
    // set. Failing on a type this parser has never heard of would be a
    // false positive.
    if is_unknown_type(ty) {
        return Ok(());
    }

    // Wire wrapper newtypes carry their intended column class in the
    // name; unknown newtype names are transparent.
    if let Shape::Newtype(name, inner) = shape {
        if let Some((precision, scale)) = decimal_wrapper(name) {
            return fits(matches!(ty, ChType::Decimal { precision: p, scale: s }
                if precision.contains(p) && *s == scale));
        }
        return match newtype_rule(name) {
            Some(rule) => fits(rule(ty)),
            None => compatible(inner, ty, wire),
        };
    }

    // Geo columns are structural aliases over tuples and arrays.
    if let ChType::Named(n) = ty
        && let Some(equiv) = geo_equiv(n)
    {
        return compatible(shape, &equiv, wire);
    }

    fits(match shape {
        Shape::Bool => is_named(ty, &["Bool", "UInt8", "Int8"]),
        Shape::I8 => is_named(ty, &["Int8"]) || *ty == ChType::Enum8,
        Shape::I16 => is_named(ty, &["Int16"]) || *ty == ChType::Enum16,
        Shape::I32 => {
            is_named(ty, &["Int32", "Date32", "Time"])
                || matches!(ty, ChType::Decimal { precision, .. } if (1..=9).contains(precision))
        }
        Shape::I64 => {
            is_named(ty, &["Int64"])
                || matches!(ty, ChType::DateTime64 { .. } | ChType::Time64 { .. })
                || matches!(ty, ChType::Decimal { precision, .. } if (10..=18).contains(precision))
        }
        Shape::I128 => {
            is_named(ty, &["Int128"])
                || matches!(ty, ChType::Decimal { precision, .. } if (19..=38).contains(precision))
        }
        Shape::U8 => is_named(ty, &["UInt8", "Bool"]),
        Shape::U16 => is_named(ty, &["UInt16", "Date"]),
        Shape::U32 => is_named(ty, &["UInt32", "IPv4"]) || matches!(ty, ChType::DateTime { .. }),
        Shape::U64 => is_named(ty, &["UInt64"]),
        Shape::U128 => is_named(ty, &["UInt128"]),
        Shape::F32 => is_named(ty, &["Float32"]),
        Shape::F64 => is_named(ty, &["Float64"]),
        // Native pads a short value into `FixedString(N)`; a RowBinary row
        // has to supply exactly `N` bytes, which probes as a tuple of `u8`.
        Shape::Str | Shape::Bytes => {
            is_named(ty, &["String", "JSON"])
                || (wire == Wire::Native && matches!(ty, ChType::FixedString(_)))
        }
        Shape::Seq(inner) => {
            return match ty {
                ChType::Array(t) => compatible(inner, t, wire),
                _ => Err(Misfit::Type),
            };
        }
        Shape::Map(k, v) => {
            return match ty {
                ChType::Map(kt, vt) => {
                    compatible(k, kt, wire)?;
                    compatible(v, vt, wire)
                }
                _ => Err(Misfit::Type),
            };
        }
        Shape::Tuple(elems) => {
            let elems: Vec<_> = elems.iter().map(|s| (None, s)).collect();
            return tuple_compatible(&elems, ty, wire);
        }
        Shape::Struct(fields) => {
            let elems: Vec<_> = fields.iter().map(|f| (Some(f.name), &f.shape)).collect();
            return tuple_compatible(&elems, ty, wire);
        }
        // Handled by the early returns above.
        Shape::Option(_) | Shape::Newtype(..) | Shape::Unknown => true,
    })
}

fn fits(yes: bool) -> Result<(), Misfit> {
    if yes { Ok(()) } else { Err(Misfit::Type) }
}

/// [`compatible`] for a tuple, whose elements have no names, or a nested
/// struct, whose elements are its fields.
fn tuple_compatible(
    elems: &[(Option<&'static str>, &Shape)],
    ty: &ChType,
    wire: Wire,
) -> Result<(), Misfit> {
    let all_u8 = || elems.iter().all(|(_, s)| matches!(s, Shape::U8));
    fits(match ty {
        ChType::Tuple(ts) => {
            fits(elems.len() == ts.len())?;
            for (&(field, shape), TupleElement { name, ty }) in elems.iter().zip(ts) {
                if let (Some(field), Some(element)) = (field, name)
                    && field != element
                {
                    return Err(Misfit::Name {
                        field,
                        element: element.clone(),
                    });
                }
                compatible(shape, ty, wire)?;
            }
            true
        }
        // [u8; N] probes as N U8 elements, the same wire as FixedString(N).
        ChType::FixedString(n) => elems.len() == *n as usize && all_u8(),
        // Ipv6Addr's default impl probes as 16 U8s.
        ChType::Named(n) if n == "IPv6" => elems.len() == 16 && all_u8(),
        // serde::uuid writes the two 64-bit halves as a tuple.
        ChType::Named(n) if n == "UUID" => {
            matches!(elems, [(_, Shape::U64), (_, Shape::U64)])
        }
        // Raw 32-byte arrays may feed the 256-bit integers.
        ChType::Named(n) if n == "Int256" || n == "UInt256" => elems.len() == 32 && all_u8(),
        _ => false,
    })
}

/// Parameterless type names the class matrix understands.
const KNOWN_NAMED: &[&str] = &[
    "Bool",
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "Int128",
    "Int256",
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "UInt128",
    "UInt256",
    "Float32",
    "Float64",
    "String",
    "UUID",
    "IPv4",
    "IPv6",
    "Date",
    "Date32",
    "Time",
    "JSON",
    "Point",
    "Ring",
    "LineString",
    "Polygon",
    "MultiLineString",
    "MultiPolygon",
];

fn is_unknown_type(ty: &ChType) -> bool {
    match ty {
        ChType::Other(_) => true,
        ChType::Named(n) => !KNOWN_NAMED.contains(&n.as_str()),
        _ => false,
    }
}

fn is_named(ty: &ChType, names: &[&str]) -> bool {
    matches!(ty, ChType::Named(n) if names.contains(&n.as_str()))
}

fn geo_equiv(name: &str) -> Option<ChType> {
    fn point() -> ChType {
        let coordinate = || TupleElement {
            name: None,
            ty: ChType::Named("Float64".into()),
        };
        ChType::Tuple(vec![coordinate(), coordinate()])
    }
    fn array(t: ChType) -> ChType {
        ChType::Array(Box::new(t))
    }
    Some(match name {
        "Point" => point(),
        "Ring" | "LineString" => array(point()),
        "Polygon" | "MultiLineString" => array(array(point())),
        "MultiPolygon" => array(array(array(point()))),
        _ => return None,
    })
}

/// The registration table mapping this crate's wire wrapper names (as
/// written by their `serialize_newtype_struct` calls) to the column
/// classes they intend. New wrappers in `types.rs` register here, apart
/// from the decimal wrappers, whose names carry a scale and are matched
/// by [`decimal_wrapper`]. Unknown names stay transparent, so
/// user-defined newtypes keep working.
fn newtype_rule(name: &str) -> Option<fn(&ChType) -> bool> {
    Some(match name {
        "DateDays" => |ty| is_named(ty, &["Date", "UInt16"]),
        "Date32Days" => |ty| is_named(ty, &["Date32", "Int32"]),
        "DateTimeSeconds" => {
            |ty| is_named(ty, &["UInt32"]) || matches!(ty, ChType::DateTime { .. })
        }
        "DateTime64Secs" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::DateTime64 { precision: 0, .. })
        }
        "DateTime64Millis" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::DateTime64 { precision: 3, .. })
        }
        "DateTime64Micros" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::DateTime64 { precision: 6, .. })
        }
        "DateTime64Nanos" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::DateTime64 { precision: 9, .. })
        }
        "TimeSeconds" => |ty| is_named(ty, &["Time", "Int32"]),
        "Time64Secs" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::Time64 { precision: 0 })
        }
        "Time64Millis" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::Time64 { precision: 3 })
        }
        "Time64Micros" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::Time64 { precision: 6 })
        }
        "Time64Nanos" => {
            |ty| is_named(ty, &["Int64"]) || matches!(ty, ChType::Time64 { precision: 9 })
        }
        // A `Decimal` above precision 38 is Int256-wide, and the wrapper is
        // the documented carrier for one: the row holds `value * 10^S`, so
        // the scale is the caller's and nothing here can check it.
        "Int256" => |ty| {
            is_named(ty, &["Int256"])
                || matches!(ty, ChType::Decimal { precision, .. } if (39..=76).contains(precision))
        },
        "UInt256" => |ty| is_named(ty, &["UInt256"]),
        _ => return None,
    })
}

/// A decimal wrapper's name carries its scale (`Decimal64<4>`): the backing
/// integer's precision band, and the scale the field declares.
fn decimal_wrapper(name: &str) -> Option<(RangeInclusive<u8>, u8)> {
    let (base, rest) = name.split_once('<')?;
    let scale: u8 = rest.strip_suffix('>')?.parse().ok()?;
    let precision = match base {
        "Decimal32" => 1..=9,
        "Decimal64" => 10..=18,
        "Decimal128" => 19..=38,
        _ => return None,
    };
    Some((precision, scale))
}

#[cfg(test)]
mod tests {
    use super::super::typeparse::parse;
    use super::*;
    use crate::types::{DateTime64Millis, Decimal32, Decimal64, Decimal128, Int256, UInt256};
    use serde::Serialize;

    /// Whether [`super::compatible`] accepts the shape.
    fn compatible(shape: &Shape, ty: &ChType, wire: Wire) -> bool {
        super::compatible(shape, ty, wire).is_ok()
    }

    fn ok(shape: &Shape, ty: &str) -> bool {
        compatible(shape, &parse(ty), Wire::RowBinary)
    }

    #[test]
    fn probes_a_kitchen_sink_struct() {
        #[derive(Serialize)]
        struct Nested {
            x: f64,
            y: f64,
        }
        #[derive(Serialize)]
        struct Row {
            id: u64,
            name: String,
            score: Option<f64>,
            tags: Vec<String>,
            attrs: std::collections::BTreeMap<String, u32>,
            when: DateTime64Millis,
            point: Nested,
            fixed: [u8; 4],
            empty: Vec<u8>,
        }
        let fields = probe_row(&Row {
            id: 1,
            name: "n".into(),
            score: None,
            tags: vec!["a".into()],
            attrs: [("k".to_string(), 1u32)].into(),
            when: DateTime64Millis(0),
            point: Nested { x: 0.0, y: 0.0 },
            fixed: [0; 4],
            empty: vec![],
        })
        .unwrap();

        let names: Vec<_> = fields.iter().map(|f| f.name).collect();
        assert_eq!(
            names,
            [
                "id", "name", "score", "tags", "attrs", "when", "point", "fixed", "empty"
            ]
        );
        assert_eq!(fields[0].shape, Shape::U64);
        assert_eq!(fields[1].shape, Shape::Str);
        assert_eq!(fields[2].shape, Shape::Option(Box::new(Shape::Unknown)));
        assert_eq!(fields[3].shape, Shape::Seq(Box::new(Shape::Str)));
        assert_eq!(
            fields[4].shape,
            Shape::Map(Box::new(Shape::Str), Box::new(Shape::U32))
        );
        assert_eq!(
            fields[5].shape,
            Shape::Newtype("DateTime64Millis", Box::new(Shape::I64))
        );
        assert!(matches!(fields[6].shape, Shape::Struct(_)));
        assert_eq!(fields[7].shape, Shape::Tuple(vec![Shape::U8; 4]));
        assert_eq!(fields[8].shape, Shape::Seq(Box::new(Shape::Unknown)));
    }

    #[test]
    fn a_field_skipped_by_value_is_refused_by_name() {
        #[derive(Serialize)]
        struct Row {
            id: u8,
            #[serde(skip_serializing_if = "Option::is_none")]
            score: Option<u8>,
            name: String,
        }
        let err = probe_row(&Row {
            id: 1,
            score: None,
            name: "x".into(),
        })
        .unwrap_err();
        assert!(matches!(err, ProbeError::SkippedField("score")), "{err}");
    }

    #[test]
    fn non_struct_rows_are_rejected() {
        assert!(matches!(
            probe_row(&42u64),
            Err(ProbeError::NotAStruct("an integer"))
        ));
        assert!(matches!(
            probe_row(&(1u8, 2u8)),
            Err(ProbeError::NotAStruct(_))
        ));
    }

    #[test]
    fn nullable_is_a_hard_rule_in_both_directions() {
        let opt_u32 = Shape::Option(Box::new(Shape::U32));
        assert!(ok(&opt_u32, "Nullable(UInt32)"));
        assert!(!ok(&opt_u32, "UInt32"), "Option vs plain column");
        assert!(!ok(&Shape::U32, "Nullable(UInt32)"), "plain vs Nullable");
        // Even against unknown types, Option-ness must not silently pass.
        assert!(!ok(&opt_u32, "SomeFutureType(1)"));
        // But Nullable of an unknown inner type is fine.
        assert!(ok(&opt_u32, "Nullable(SomeFutureType(1))"));
    }

    #[test]
    fn simple_aggregate_function_checks_against_its_stored_type() {
        assert!(ok(&Shape::U64, "SimpleAggregateFunction(sum, UInt64)"));
        assert!(!ok(&Shape::Str, "SimpleAggregateFunction(sum, UInt64)"));
        // The Nullable hard rule still applies once the type resolves.
        assert!(!ok(
            &Shape::U32,
            "SimpleAggregateFunction(anyLast, Nullable(UInt32))"
        ));
        assert!(ok(
            &Shape::Option(Box::new(Shape::U32)),
            "SimpleAggregateFunction(anyLast, Nullable(UInt32))"
        ));
    }

    #[test]
    fn class_matrix_is_permissive_where_the_wire_matches() {
        assert!(ok(&Shape::U32, "UInt32"));
        assert!(ok(&Shape::U32, "DateTime"));
        assert!(ok(&Shape::U32, "DateTime('UTC')"));
        assert!(ok(&Shape::U32, "IPv4"));
        assert!(!ok(&Shape::U32, "Int32"));
        assert!(!ok(&Shape::I32, "DateTime"));
        assert!(ok(&Shape::I64, "DateTime64(3)"));
        assert!(ok(&Shape::I64, "Decimal(18, 4)"));
        assert!(
            !ok(&Shape::I64, "Decimal(9, 2)"),
            "Decimal(9,_) is Int32-wide"
        );
        assert!(ok(&Shape::I32, "Decimal(9, 2)"));
        assert!(ok(&Shape::I128, "Decimal(38, 10)"));
        assert!(ok(&Shape::U16, "Date"));
        assert!(ok(&Shape::I8, "Enum8('a' = 1)"));
        assert!(ok(&Shape::I16, "Enum16('a' = 1)"));
        assert!(!ok(&Shape::I8, "Enum16('a' = 1)"));
        assert!(ok(&Shape::Str, "String"));
        assert!(ok(&Shape::Str, "JSON"));
        assert!(ok(&Shape::Str, "LowCardinality(String)"));
        assert!(!ok(&Shape::Str, "FixedString(8)"), "Str is length-prefixed");
        assert!(ok(&Shape::Bool, "Bool"));
        assert!(ok(&Shape::Unknown, "AggregateFunction(sum, UInt64)"));
        assert!(
            ok(&Shape::U64, "SomeFutureType"),
            "unknown named types pass"
        );
    }

    #[test]
    fn containers_recurse() {
        let seq_str = Shape::Seq(Box::new(Shape::Str));
        assert!(ok(&seq_str, "Array(String)"));
        assert!(ok(&seq_str, "Array(LowCardinality(String))"));
        assert!(!ok(&seq_str, "Array(UInt32)"));
        assert!(!ok(&seq_str, "String"));

        let map = Shape::Map(Box::new(Shape::Str), Box::new(Shape::U64));
        assert!(ok(&map, "Map(String, UInt64)"));
        assert!(!ok(&map, "Map(String, Int64)"));

        let empty = Shape::Seq(Box::new(Shape::Unknown));
        assert!(
            ok(&empty, "Array(Tuple(UInt32, String))"),
            "empty seq passes"
        );

        let opt_in_array = Shape::Seq(Box::new(Shape::Option(Box::new(Shape::Str))));
        assert!(ok(&opt_in_array, "Array(Nullable(String))"));
        assert!(!ok(&opt_in_array, "Array(String)"));
    }

    #[test]
    fn fixed_byte_wire_types_match_tuples_of_u8() {
        let bytes16 = Shape::Tuple(vec![Shape::U8; 16]);
        assert!(ok(&bytes16, "IPv6"));
        assert!(ok(&bytes16, "FixedString(16)"));
        assert!(!ok(&bytes16, "FixedString(8)"));
        assert!(!ok(&Shape::Tuple(vec![Shape::U8; 15]), "IPv6"));

        let uuid = Shape::Tuple(vec![Shape::U64, Shape::U64]);
        assert!(ok(&uuid, "UUID"));
        assert!(!ok(&uuid, "String"));
        assert!(!ok(&bytes16, "UUID"), "UUID is two u64 halves, not bytes");
    }

    #[test]
    fn wire_wrapper_newtypes_check_their_column_class() {
        let millis = probe_row(&{
            #[derive(Serialize)]
            struct R {
                t: DateTime64Millis,
            }
            R {
                t: DateTime64Millis(0),
            }
        })
        .unwrap();
        assert!(compatible(
            &millis[0].shape,
            &parse("DateTime64(3)"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &millis[0].shape,
            &parse("Int64"),
            Wire::RowBinary
        ));
        assert!(
            !compatible(&millis[0].shape, &parse("DateTime64(6)"), Wire::RowBinary),
            "precision mismatch is exactly the bug this catches"
        );

        #[derive(Serialize)]
        struct D {
            d: Decimal64<4>,
            big: Int256,
            ubig: UInt256,
        }
        let fields = probe_row(&D {
            d: Decimal64::<4>(1),
            big: Int256::from_i128(1),
            ubig: UInt256::from_u128(1),
        })
        .unwrap();
        assert!(compatible(
            &fields[0].shape,
            &parse("Decimal(18, 4)"),
            Wire::RowBinary
        ));
        assert!(!compatible(
            &fields[0].shape,
            &parse("Decimal(9, 4)"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[1].shape,
            &parse("Int256"),
            Wire::RowBinary
        ));
        assert!(!compatible(
            &fields[1].shape,
            &parse("UInt256"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[2].shape,
            &parse("UInt256"),
            Wire::RowBinary
        ));

        // Unknown newtype names fall through to the inner shape.
        #[derive(Serialize)]
        struct MyWrapper(u32);
        #[derive(Serialize)]
        struct R2 {
            w: MyWrapper,
        }
        let fields = probe_row(&R2 { w: MyWrapper(1) }).unwrap();
        assert!(compatible(
            &fields[0].shape,
            &parse("UInt32"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[0].shape,
            &parse("DateTime"),
            Wire::RowBinary
        ));
    }

    #[test]
    fn decimal_wrapper_scale_must_match_the_column() {
        #[derive(Serialize)]
        struct D {
            small: Decimal32<2>,
            medium: Decimal64<4>,
            large: Decimal128<10>,
        }
        let fields = probe_row(&D {
            small: Decimal32::<2>(1),
            medium: Decimal64::<4>(1),
            large: Decimal128::<10>(1),
        })
        .unwrap();

        assert!(compatible(
            &fields[1].shape,
            &parse("Decimal(18, 4)"),
            Wire::RowBinary
        ));
        assert!(
            !compatible(&fields[1].shape, &parse("Decimal(18, 2)"), Wire::RowBinary),
            "the scale must agree, not just the width"
        );

        // The Decimal64(S) sugar carries the same precision.
        assert!(compatible(
            &fields[1].shape,
            &parse("Decimal64(4)"),
            Wire::RowBinary
        ));
        assert!(!compatible(
            &fields[1].shape,
            &parse("Decimal64(2)"),
            Wire::RowBinary
        ));

        assert!(compatible(
            &fields[0].shape,
            &parse("Decimal(9, 2)"),
            Wire::RowBinary
        ));
        assert!(
            !compatible(&fields[0].shape, &parse("Decimal(18, 2)"), Wire::RowBinary),
            "Decimal32 is Int32-wide"
        );
        assert!(
            compatible(&fields[2].shape, &parse("Decimal(38, 10)"), Wire::RowBinary),
            "a two-digit scale survives the name"
        );
        assert!(
            !compatible(
                &fields[1].shape,
                &parse("Nullable(Decimal(18, 4))"),
                Wire::RowBinary
            ),
            "the Nullable prefix byte needs an Option field"
        );
    }

    /// An `Int256` field carries a `Decimal` wider than precision 38, which is
    /// the crate's documented storage for one.
    ///
    /// Regression for #410.
    #[test]
    fn int256_carries_a_decimal_above_precision_38() {
        #[derive(Serialize)]
        struct D {
            big: Int256,
            ubig: UInt256,
        }
        let fields = probe_row(&D {
            big: Int256::from_i128(1),
            ubig: UInt256::from_u128(1),
        })
        .unwrap();

        assert!(compatible(
            &fields[0].shape,
            &parse("Decimal256(10)"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[0].shape,
            &parse("Decimal(76, 10)"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[0].shape,
            &parse("Decimal(39, 0)"),
            Wire::RowBinary
        ));
        assert!(
            !compatible(&fields[0].shape, &parse("Decimal(38, 2)"), Wire::RowBinary),
            "Decimal(38, _) is Int128-wide"
        );
        assert!(
            !compatible(&fields[1].shape, &parse("Decimal256(10)"), Wire::RowBinary),
            "there is no unsigned decimal"
        );
    }

    /// A date or time column takes the Rust integer whose signedness matches
    /// the column's backing type, so the same eight bytes are accepted for
    /// `Int64`-backed columns and refused for a `u64`.
    #[test]
    fn date_and_time_columns_follow_their_backing_signedness() {
        // Unsigned on the server, unsigned in the row.
        assert!(ok(&Shape::U16, "Date")); // UInt16
        assert!(ok(&Shape::U32, "DateTime")); // UInt32
        assert!(!ok(&Shape::I32, "DateTime"));

        // Signed on the server, signed in the row. `DateTime64` and `Time64`
        // carry instants before 1970 as negative ticks, which a `u64` cannot
        // express, so the widths matching is not enough.
        assert!(ok(&Shape::I32, "Date32")); // Int32
        assert!(ok(&Shape::I32, "Time")); // Int32
        assert!(ok(&Shape::I64, "DateTime64(3)")); // Int64
        assert!(ok(&Shape::I64, "Time64(3)")); // Int64
        assert!(!ok(&Shape::U64, "DateTime64(3)"));
        assert!(!ok(&Shape::U64, "Time64(3)"));
        assert!(!ok(&Shape::U16, "Date32"));
    }

    /// `FixedString(N)` is the one column class whose Rust field differs by
    /// wire format: Native pads a short `String`, RowBinary needs the exact
    /// bytes.
    #[test]
    fn fixed_string_takes_a_string_only_under_native() {
        assert!(compatible(
            &Shape::Str,
            &parse("FixedString(8)"),
            Wire::Native
        ));
        assert!(!compatible(
            &Shape::Str,
            &parse("FixedString(8)"),
            Wire::RowBinary
        ));

        // The exact-width byte array is right under both.
        let bytes = Shape::Tuple(vec![Shape::U8; 8]);
        for wire in [Wire::RowBinary, Wire::Native] {
            assert!(
                compatible(&bytes, &parse("FixedString(8)"), wire),
                "{wire:?}"
            );
        }

        // Nesting carries the format through.
        assert!(compatible(
            &Shape::Seq(Box::new(Shape::Str)),
            &parse("Array(FixedString(4))"),
            Wire::Native
        ));
        assert!(!compatible(
            &Shape::Seq(Box::new(Shape::Str)),
            &parse("Array(FixedString(4))"),
            Wire::RowBinary
        ));
    }

    #[test]
    fn geo_columns_match_their_structural_shapes() {
        let point = Shape::Tuple(vec![Shape::F64, Shape::F64]);
        assert!(ok(&point, "Point"));
        let ring = Shape::Seq(Box::new(point.clone()));
        assert!(ok(&ring, "Ring"));
        assert!(ok(&ring, "LineString"));
        let polygon = Shape::Seq(Box::new(ring.clone()));
        assert!(ok(&polygon, "Polygon"));
        let multi = Shape::Seq(Box::new(polygon.clone()));
        assert!(ok(&multi, "MultiPolygon"));
        assert!(!ok(&point, "Ring"));
    }

    #[test]
    fn nested_structs_check_as_tuple_columns() {
        #[derive(Serialize)]
        struct Inner {
            a: u32,
            b: String,
        }
        #[derive(Serialize)]
        struct Row {
            n: Inner,
        }
        let fields = probe_row(&Row {
            n: Inner {
                a: 1,
                b: "x".into(),
            },
        })
        .unwrap();
        assert!(compatible(
            &fields[0].shape,
            &parse("Tuple(UInt32, String)"),
            Wire::RowBinary
        ));
        assert!(compatible(
            &fields[0].shape,
            &parse("Tuple(a UInt32, b String)"),
            Wire::RowBinary
        ));
        assert!(!compatible(
            &fields[0].shape,
            &parse("Tuple(UInt32)"),
            Wire::RowBinary
        ));
    }
}
