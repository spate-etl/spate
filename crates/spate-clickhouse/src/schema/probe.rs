//! A recording serializer: drives a row's `Serialize` impl and captures each
//! field's *shape* (what the RowBinary serializer would write) instead of
//! bytes, plus a class-based compatibility check between shapes and parsed
//! ClickHouse types.
//!
//! One value need not show its whole shape: a `None` or an empty `Vec` leaves
//! its inner part [`Shape::Unknown`]. [`record`] adds to a shape recorded
//! before, so a later value fills the part in.
//!
//! Shape-vs-type checking is permissive: a `u32` field may feed `UInt32`,
//! `DateTime`, or `IPv4`, and unknown server types always pass. Two hard
//! rules apply. The `Nullable` prefix byte is a wire-format difference, so
//! `Option`-ness must match exactly in both directions. A nested struct's
//! field names must equal the names of its `Tuple`'s elements, in order.
//!
//! A user's newtype is checked as the value it holds. This crate's wire
//! wrappers are newtypes too, and each one is checked by its name.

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
    /// [`Shape::Unknown`] while every sequence seen is empty.
    Seq(Box<Shape>),
    /// LEB128 count + alternating key, value (`Map`).
    Map(Box<Shape>, Box<Shape>),
    /// Elements back-to-back, no length (`Tuple`, `FixedString`, and the
    /// fixed-byte wire types).
    Tuple(Vec<FieldShape>),
    /// A nested struct, with the same wire as a `Tuple`. Its field names are
    /// compared with a named tuple's elements.
    Struct(Vec<FieldShape>),
    /// A newtype wrapper: transparent bytes, observable name (the hook
    /// for this crate's wire wrapper types).
    Newtype(&'static str, Box<Shape>),
    /// An enum newtype variant: a discriminant byte + the value (`Variant`).
    /// The parser reads no `Variant` type, so this is compatible only with a
    /// type it does not know.
    Variant,
    /// Nothing seen yet (inside an empty container or a `None`). Always
    /// compatible.
    Unknown,
}

impl Shape {
    /// The shape that is encoded for this one. A newtype encodes as the value
    /// it holds. A wire wrapper is returned as it is, because its name says
    /// which columns it fits.
    fn written(&self) -> &Shape {
        let mut shape = self;
        while let Shape::Newtype(name, inner) = shape
            && !is_wire_wrapper(name)
        {
            shape = inner;
        }
        shape
    }
}

/// The name a tuple's elements are recorded under.
const ELEMENT: &str = "";

/// One struct field or tuple element: its name and recorded shape.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FieldShape {
    /// The struct field's name, or [`ELEMENT`].
    pub(crate) name: &'static str,
    /// The recorded shape.
    pub(crate) shape: Shape,
    /// Whether a later value can still add to `shape`. [`record`] does not
    /// visit a field that is closed.
    open: bool,
}

impl FieldShape {
    fn new(name: &'static str, shape: Shape) -> FieldShape {
        FieldShape {
            name,
            shape,
            open: true,
        }
    }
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

/// The field shapes one row value shows, as the first record leaves them.
#[cfg(test)]
pub(crate) fn probe_row<T: Serialize + ?Sized>(row: &T) -> Result<Vec<FieldShape>, ProbeError> {
    let mut shape = Shape::Unknown;
    record(&mut shape, row).1?;
    match shape {
        Shape::Struct(fields) => Ok(fields),
        other => Err(ProbeError::NotAStruct(kind_name(&other))),
    }
}

pub(crate) fn kind_name(shape: &Shape) -> &'static str {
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
        Shape::Variant => "an enum variant",
        Shape::Unknown => "an opaque value",
    }
}

/// Records into `row` what `value` shows of the parts still
/// [`Shape::Unknown`], and leaves every recorded part as it is.
///
/// Returns whether it recorded anything, beside the error that ended the walk.
/// Parts recorded before an error stay recorded, except in a container the same
/// walk began and did not finish: that one goes back to [`Shape::Unknown`].
pub(crate) fn record<T: Serialize + ?Sized>(
    row: &mut Shape,
    value: &T,
) -> (bool, Result<(), ProbeError>) {
    let mut added = false;
    let result = value.serialize(Recorder {
        at: row,
        added: &mut added,
    });
    (added, result)
}

/// Fills one [`Shape`] node from one value.
struct Recorder<'a> {
    at: &'a mut Shape,
    /// Set when any node is filled.
    added: &'a mut bool,
}

impl<'a> Recorder<'a> {
    /// Fill the node with `shape` if nothing is recorded there. Returns
    /// whether it was.
    #[inline]
    fn fill(&mut self, shape: impl FnOnce() -> Shape) -> bool {
        let fresh = matches!(self.at, Shape::Unknown);
        if fresh {
            *self.at = shape();
            *self.added = true;
        }
        fresh
    }

    #[inline]
    fn leaf(mut self, shape: Shape) -> Result<(), ProbeError> {
        self.fill(|| shape);
        Ok(())
    }

    fn parts(mut self, shape: impl FnOnce() -> Shape) -> Parts<'a> {
        let fresh = self.fill(shape);
        Parts {
            at: self.at,
            added: self.added,
            next: 0,
            fresh,
        }
    }
}

fn unknown() -> Box<Shape> {
    Box::new(Shape::Unknown)
}

/// Forwards each scalar to [`Recorder::leaf`].
macro_rules! leaves {
    ($($method:ident($ty:ty) => $shape:expr;)*) => {
        $(
            #[inline]
            fn $method(self, _: $ty) -> Result<(), ProbeError> {
                self.leaf($shape)
            }
        )*
    };
}

impl<'a> ser::Serializer for Recorder<'a> {
    type Ok = ();
    type Error = ProbeError;
    type SerializeSeq = Parts<'a>;
    type SerializeTuple = Parts<'a>;
    type SerializeTupleStruct = Parts<'a>;
    type SerializeTupleVariant = ser::Impossible<(), ProbeError>;
    type SerializeMap = Parts<'a>;
    type SerializeStruct = Parts<'a>;
    type SerializeStructVariant = ser::Impossible<(), ProbeError>;

    leaves! {
        serialize_bool(bool) => Shape::Bool;
        serialize_i8(i8) => Shape::I8;
        serialize_i16(i16) => Shape::I16;
        serialize_i32(i32) => Shape::I32;
        serialize_i64(i64) => Shape::I64;
        serialize_i128(i128) => Shape::I128;
        serialize_u8(u8) => Shape::U8;
        serialize_u16(u16) => Shape::U16;
        serialize_u32(u32) => Shape::U32;
        serialize_u64(u64) => Shape::U64;
        serialize_u128(u128) => Shape::U128;
        serialize_f32(f32) => Shape::F32;
        serialize_f64(f64) => Shape::F64;
        serialize_str(&str) => Shape::Str;
        serialize_bytes(&[u8]) => Shape::Bytes;
    }

    fn serialize_char(self, _: char) -> Result<(), ProbeError> {
        Err(ProbeError::Unsupported("char"))
    }

    fn serialize_none(mut self) -> Result<(), ProbeError> {
        self.fill(|| Shape::Option(unknown()));
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(mut self, value: &T) -> Result<(), ProbeError> {
        let fresh = self.fill(|| Shape::Option(unknown()));
        let Shape::Option(inner) = self.at else {
            return Ok(());
        };
        let result = value.serialize(Recorder {
            at: inner,
            added: self.added,
        });
        let result = if matches!(**inner, Shape::Option(_)) {
            **inner = Shape::Unknown;
            Err(ProbeError::Unsupported("nested Option (Option<Option<T>>)"))
        } else {
            result
        };
        if fresh && result.is_err() {
            *self.at = Shape::Unknown;
        }
        result
    }

    fn serialize_unit(self) -> Result<(), ProbeError> {
        Err(ProbeError::Unsupported("()"))
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), ProbeError> {
        Err(ProbeError::Unsupported("unit struct"))
    }
    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
    ) -> Result<(), ProbeError> {
        Err(ProbeError::Unsupported("unit enum variant"))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        mut self,
        name: &'static str,
        value: &T,
    ) -> Result<(), ProbeError> {
        let fresh = self.fill(|| Shape::Newtype(name, unknown()));
        let Shape::Newtype(_, inner) = self.at else {
            return Ok(());
        };
        let result = value.serialize(Recorder {
            at: inner,
            added: self.added,
        });
        if fresh && result.is_err() {
            *self.at = Shape::Unknown;
        }
        result
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<(), ProbeError> {
        self.leaf(Shape::Variant)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Parts<'a>, ProbeError> {
        if len.is_none() {
            return Err(ProbeError::SequenceMustHaveLength);
        }
        Ok(self.parts(|| Shape::Seq(unknown())))
    }

    fn serialize_tuple(self, len: usize) -> Result<Parts<'a>, ProbeError> {
        Ok(self.parts(|| Shape::Tuple(Vec::with_capacity(len))))
    }

    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Parts<'a>, ProbeError> {
        Ok(self.parts(|| Shape::Tuple(Vec::with_capacity(len))))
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

    fn serialize_map(self, len: Option<usize>) -> Result<Parts<'a>, ProbeError> {
        if len.is_none() {
            // A length-less map is serde's #[serde(flatten)] lowering.
            return Err(ProbeError::FlattenUnsupported);
        }
        Ok(self.parts(|| Shape::Map(unknown(), unknown())))
    }

    fn serialize_struct(self, _: &'static str, len: usize) -> Result<Parts<'a>, ProbeError> {
        Ok(self.parts(|| Shape::Struct(Vec::with_capacity(len))))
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

/// Walks the elements, entries or fields of one container.
struct Parts<'a> {
    at: &'a mut Shape,
    added: &'a mut bool,
    /// The position of the next tuple element or struct field.
    next: usize,
    /// Whether this walk began the container and has not reached its end, so
    /// its fields are still being added.
    fresh: bool,
}

impl Parts<'_> {
    /// Record `value` into the part `pick` finds. A value with no part, such
    /// as an element where another kind of container was recorded, is not
    /// visited.
    #[inline]
    fn visit<T: Serialize + ?Sized>(
        &mut self,
        value: &T,
        pick: impl FnOnce(&mut Shape) -> Option<&mut Shape>,
    ) -> Result<(), ProbeError> {
        let Some(at) = pick(self.at) else {
            return Ok(());
        };
        value.serialize(Recorder {
            at,
            added: self.added,
        })
    }

    /// Keep the container: it was walked to its end.
    fn finish(mut self) -> Result<(), ProbeError> {
        self.fresh = false;
        Ok(())
    }

    /// Record the next tuple element or struct field, or skip a closed one.
    ///
    /// Only the skip is inlined. A column that stays empty inside a struct
    /// makes every record pass each settled field beside it.
    #[inline]
    fn field<T: Serialize + ?Sized>(
        &mut self,
        name: &'static str,
        value: &T,
    ) -> Result<(), ProbeError> {
        let i = self.next;
        self.next += 1;
        let open = match &*self.at {
            Shape::Tuple(fields) | Shape::Struct(fields) => {
                self.fresh || fields.get(i).is_some_and(|f| f.open)
            }
            _ => false,
        };
        if open {
            self.open_field(i, name, value)
        } else {
            Ok(())
        }
    }

    /// Record field `i`, unless its name is not the recorded one.
    #[inline(never)]
    fn open_field<T: Serialize + ?Sized>(
        &mut self,
        i: usize,
        name: &'static str,
        value: &T,
    ) -> Result<(), ProbeError> {
        let fresh = self.fresh;
        self.visit(value, |at| {
            let (Shape::Tuple(fields) | Shape::Struct(fields)) = at else {
                return None;
            };
            if fresh {
                fields.push(FieldShape::new(name, Shape::Unknown));
            }
            let field = fields.get_mut(i)?;
            (field.name == name).then_some(&mut field.shape)
        })
    }
}

impl Drop for Parts<'_> {
    /// Forgets a container this walk began and did not finish, whether a value
    /// in it failed or the `Serialize` impl gave up between two values. It
    /// would read as a shorter one.
    fn drop(&mut self) {
        if self.fresh {
            *self.at = Shape::Unknown;
        }
    }
}

impl ser::SerializeSeq for Parts<'_> {
    type Ok = ();
    type Error = ProbeError;

    #[inline]
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.visit(value, |at| match at {
            Shape::Seq(inner) => Some(&mut **inner),
            _ => None,
        })
    }

    fn end(self) -> Result<(), ProbeError> {
        self.finish()
    }
}

impl ser::SerializeTuple for Parts<'_> {
    type Ok = ();
    type Error = ProbeError;

    #[inline]
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.field(ELEMENT, value)
    }

    fn end(self) -> Result<(), ProbeError> {
        self.finish()
    }
}

impl ser::SerializeTupleStruct for Parts<'_> {
    type Ok = ();
    type Error = ProbeError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.field(ELEMENT, value)
    }

    fn end(self) -> Result<(), ProbeError> {
        self.finish()
    }
}

impl ser::SerializeMap for Parts<'_> {
    type Ok = ();
    type Error = ProbeError;

    #[inline]
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), ProbeError> {
        self.visit(key, |at| match at {
            Shape::Map(k, _) => Some(&mut **k),
            _ => None,
        })
    }

    #[inline]
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), ProbeError> {
        self.visit(value, |at| match at {
            Shape::Map(_, v) => Some(&mut **v),
            _ => None,
        })
    }

    fn end(self) -> Result<(), ProbeError> {
        self.finish()
    }
}

impl ser::SerializeStruct for Parts<'_> {
    type Ok = ();
    type Error = ProbeError;

    #[inline]
    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), ProbeError> {
        self.field(key, value)
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), ProbeError> {
        Err(ProbeError::SkippedField(key))
    }

    fn end(self) -> Result<(), ProbeError> {
        self.finish()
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
    // Every rule below reads the shape, so a newtype is looked through first.
    let shape = shape.written();

    // LowCardinality is wire-transparent on insert.
    if let ChType::LowCardinality(inner) = ty {
        return compatible(shape, inner, wire);
    }

    // Nothing seen yet, so nothing to refuse. This comes before the Nullable
    // rule: an empty `Vec<Option<T>>` is valid for `Array(Nullable(T))`.
    if matches!(shape, Shape::Unknown) {
        return Ok(());
    }

    // The Nullable null-prefix byte is a wire-format difference:
    // Option-ness must match exactly, both directions, before any
    // permissiveness applies.
    match (shape, ty) {
        (Shape::Option(inner), ChType::Nullable(t)) => return compatible(inner, t, wire),
        (Shape::Option(_), _) | (_, ChType::Nullable(_)) => return Err(Misfit::Type),
        _ => {}
    }

    // Unknown server types never fail validation, neither unparsed
    // constructors (Other) nor parameterless names outside the known
    // set. Failing on a type this parser has never heard of would be a
    // false positive.
    if is_unknown_type(ty) {
        return Ok(());
    }

    // Wire wrapper newtypes carry their intended column class in the name.
    if let Shape::Newtype(name, _) = shape {
        if let Some((precision, scale)) = decimal_wrapper(name) {
            return fits(matches!(ty, ChType::Decimal { precision: p, scale: s }
                if precision.contains(p) && *s == scale));
        }
        return fits(newtype_rule(name).is_some_and(|rule| rule(ty)));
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
        Shape::Tuple(fields) => return tuple_compatible(fields, false, ty, wire),
        Shape::Struct(fields) => return tuple_compatible(fields, true, ty, wire),
        Shape::Variant => false,
        // Handled by the early returns above.
        Shape::Option(_) | Shape::Newtype(..) | Shape::Unknown => true,
    })
}

fn fits(yes: bool) -> Result<(), Misfit> {
    if yes { Ok(()) } else { Err(Misfit::Type) }
}

/// [`compatible`] for a tuple, or for a nested struct when `named`.
fn tuple_compatible(
    elems: &[FieldShape],
    named: bool,
    ty: &ChType,
    wire: Wire,
) -> Result<(), Misfit> {
    let all_u8 = || elems.iter().all(|e| matches!(e.shape.written(), Shape::U8));
    fits(match ty {
        ChType::Tuple(ts) => {
            fits(elems.len() == ts.len())?;
            for (field, TupleElement { name, ty }) in elems.iter().zip(ts) {
                if named
                    && let Some(element) = name
                    && field.name != element
                {
                    return Err(Misfit::Name {
                        field: field.name,
                        element: element.clone(),
                    });
                }
                compatible(&field.shape, ty, wire)?;
            }
            true
        }
        // [u8; N] probes as N U8 elements, the same wire as FixedString(N).
        ChType::FixedString(n) => elems.len() == *n as usize && all_u8(),
        // Ipv6Addr's default impl probes as 16 U8s.
        ChType::Named(n) if n == "IPv6" => elems.len() == 16 && all_u8(),
        // serde::uuid writes the two 64-bit halves as a tuple.
        ChType::Named(n) if n == "UUID" => {
            elems.len() == 2
                && elems
                    .iter()
                    .all(|e| matches!(e.shape.written(), Shape::U64))
        }
        // Raw 32-byte arrays may feed the 256-bit integers.
        ChType::Named(n) if n == "Int256" || n == "UInt256" => elems.len() == 32 && all_u8(),
        _ => false,
    })
}

/// Marks each tuple element and struct field under `shape` as open when a part
/// of it is still [`Shape::Unknown`]. Returns whether `shape` itself is open.
///
/// Call it on a shape [`compatible`] accepted. A type this parser does not know
/// refuses only an `Option`, bare or in a newtype, so any value recorded for it
/// closes the part.
pub(crate) fn mark_open(shape: &mut Shape, ty: &ChType) -> bool {
    if matches!(shape, Shape::Unknown) {
        return true;
    }
    match ty {
        ChType::LowCardinality(inner) => return mark_open(shape, inner),
        ChType::Named(n) => {
            if let Some(equiv) = geo_equiv(n) {
                return mark_open(shape, &equiv);
            }
        }
        _ => {}
    }
    if is_unknown_type(ty) {
        return false;
    }
    match (shape, ty) {
        (Shape::Option(inner), ChType::Nullable(t)) | (Shape::Seq(inner), ChType::Array(t)) => {
            mark_open(inner, t)
        }
        // A wire wrapper is checked by its name alone.
        (Shape::Newtype(name, inner), _) => !is_wire_wrapper(name) && mark_open(inner, ty),
        (Shape::Map(k, v), ChType::Map(kt, vt)) => {
            let key = mark_open(k, kt);
            mark_open(v, vt) || key
        }
        (Shape::Tuple(fields) | Shape::Struct(fields), ChType::Tuple(ts)) => {
            mark_open_fields(fields, ts.iter().map(|e| &e.ty))
        }
        _ => false,
    }
}

/// [`mark_open`] over the fields of a struct or a tuple, by position. Returns
/// whether any is open.
pub(crate) fn mark_open_fields<'t>(
    fields: &mut [FieldShape],
    types: impl IntoIterator<Item = &'t ChType>,
) -> bool {
    let mut any = false;
    for (field, ty) in fields.iter_mut().zip(types) {
        field.open = mark_open(&mut field.shape, ty);
        any |= field.open;
    }
    any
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

/// Whether `name` is one of this crate's wire wrappers.
fn is_wire_wrapper(name: &str) -> bool {
    decimal_wrapper(name).is_some() || newtype_rule(name).is_some()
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

    /// The tuple recorded from elements of these shapes.
    fn tuple(elems: Vec<Shape>) -> Shape {
        let elems = elems.into_iter().map(|e| FieldShape::new(ELEMENT, e));
        Shape::Tuple(elems.collect())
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
        assert_eq!(fields[7].shape, tuple(vec![Shape::U8; 4]));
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
        let bytes16 = tuple(vec![Shape::U8; 16]);
        assert!(ok(&bytes16, "IPv6"));
        assert!(ok(&bytes16, "FixedString(16)"));
        assert!(!ok(&bytes16, "FixedString(8)"));
        assert!(!ok(&tuple(vec![Shape::U8; 15]), "IPv6"));

        let uuid = tuple(vec![Shape::U64, Shape::U64]);
        assert!(!ok(&uuid, "String"));
        assert!(!ok(&tuple(vec![Shape::U64; 3]), "UUID"));
        assert!(!ok(&tuple(vec![Shape::U8; 2]), "UUID"));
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
        let bytes = tuple(vec![Shape::U8; 8]);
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
        let point = tuple(vec![Shape::F64, Shape::F64]);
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
