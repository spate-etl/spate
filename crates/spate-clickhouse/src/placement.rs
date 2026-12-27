//! What a `Distributed` table places rows by: its sharding expression parsed
//! into a [`Form`] and key columns, each column's type mapped to the bytes
//! ClickHouse hashes, and the per-form hash.
//!
//! [`crate::distributed`] reads the expression and the column types from the
//! server at `connect`; [`crate::router`] reads each record's key bytes and
//! calls [`Placement::hash`].

use crate::hash::{city_hash64, hash128_to_64, int_hash64, xx_hash64};
use crate::schema::Wire;
use crate::schema::typeparse::{ChType, walk};

/// The most arguments a hash call in a sharding expression may have. Each one
/// is read and hashed for every record.
pub(crate) const MAX_ARGS: usize = 8;

/// The expression forms the router reproduces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Form {
    /// A bare integer column.
    Column,
    /// `intHash64(col)`.
    IntHash64,
    /// `xxHash64(col, …)`.
    XxHash64,
    /// `cityHash64(col, …)`.
    CityHash64,
    /// `rand()`.
    Rand,
}

impl Form {
    fn name(self) -> &'static str {
        match self {
            Form::Column => "a bare column",
            Form::IntHash64 => "intHash64",
            Form::XxHash64 => "xxHash64",
            Form::CityHash64 => "cityHash64",
            Form::Rand => "rand",
        }
    }
}

/// A parsed sharding expression: its form and the columns it names, in
/// argument order.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Expr {
    pub(crate) form: Form,
    pub(crate) args: Vec<String>,
}

/// Why a sharding expression was not parsed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ExprError {
    /// Not one of the forms the router reproduces.
    Unsupported,
    /// A hash call with more than [`MAX_ARGS`] arguments.
    TooManyArgs(usize),
}

/// The forms, as a refusal lists them.
pub(crate) const SUPPORTED_FORMS: &str = "<column>, intHash64(<column>), xxHash64(<columns>), \
                                          cityHash64(<columns>), rand()";

/// Parse the sharding expression `text` as `engine_full` prints it.
///
/// An identifier is bare, `` `quoted` `` or `"quoted"`. The scan walks `char`
/// boundaries and keeps no stack, so no input makes it recurse or slice
/// inside a character.
pub(crate) fn parse_expr(text: &str) -> Result<Expr, ExprError> {
    let mut lex = Lexer { rest: text };
    let first = lex.ident().ok_or(ExprError::Unsupported)?;
    if !lex.eat('(') {
        // A bare column. Only a quoted or plain identifier, then the end.
        return if lex.end() {
            Ok(Expr {
                form: Form::Column,
                args: vec![first.name],
            })
        } else {
            Err(ExprError::Unsupported)
        };
    }
    // A function name is never quoted.
    if first.quoted {
        return Err(ExprError::Unsupported);
    }
    let form = match first.name.as_str() {
        "intHash64" => Form::IntHash64,
        "xxHash64" => Form::XxHash64,
        "cityHash64" => Form::CityHash64,
        "rand" => Form::Rand,
        _ => return Err(ExprError::Unsupported),
    };
    let mut args = Vec::new();
    if !lex.eat(')') {
        loop {
            let arg = lex.ident().ok_or(ExprError::Unsupported)?;
            // Counted before it is kept, so the list never grows past the cap
            // plus one.
            if args.len() == MAX_ARGS {
                return Err(ExprError::TooManyArgs(
                    args.len() + 1 + lex.remaining_args(),
                ));
            }
            args.push(arg.name);
            if lex.eat(')') {
                break;
            }
            if !lex.eat(',') {
                return Err(ExprError::Unsupported);
            }
        }
    }
    if !lex.end() {
        return Err(ExprError::Unsupported);
    }
    let arity_ok = match form {
        Form::Rand => args.is_empty(),
        Form::IntHash64 => args.len() == 1,
        Form::XxHash64 | Form::CityHash64 => !args.is_empty(),
        Form::Column => unreachable!("a call is never a bare column"),
    };
    if !arity_ok {
        return Err(ExprError::Unsupported);
    }
    Ok(Expr { form, args })
}

struct Ident {
    name: String,
    quoted: bool,
}

struct Lexer<'a> {
    rest: &'a str,
}

impl Lexer<'_> {
    fn skip_ws(&mut self) {
        self.rest = self
            .rest
            .trim_start_matches(|c: char| c.is_ascii_whitespace());
    }

    fn eat(&mut self, c: char) -> bool {
        self.skip_ws();
        match self.rest.strip_prefix(c) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn end(&mut self) -> bool {
        self.skip_ws();
        self.rest.is_empty()
    }

    /// A bare `[A-Za-z_][A-Za-z0-9_]*` identifier, or one quoted with
    /// backticks or double quotes. A quoted name holding its quote character
    /// or a backslash is not read: the escapes would have to be undone to
    /// compare it with a column name.
    fn ident(&mut self) -> Option<Ident> {
        self.skip_ws();
        let mut chars = self.rest.char_indices();
        let (_, first) = chars.next()?;
        if first == '`' || first == '"' {
            let body = &self.rest[first.len_utf8()..];
            let close = body.find(first)?;
            let name = &body[..close];
            if name.is_empty() || name.contains('\\') {
                return None;
            }
            self.rest = &body[close + first.len_utf8()..];
            return Some(Ident {
                name: name.to_string(),
                quoted: true,
            });
        }
        if !(first.is_ascii_alphabetic() || first == '_') {
            return None;
        }
        let end = chars
            .find(|&(_, c)| !(c.is_ascii_alphanumeric() || c == '_'))
            .map_or(self.rest.len(), |(i, _)| i);
        let name = &self.rest[..end];
        self.rest = &self.rest[end..];
        Some(Ident {
            name: name.to_string(),
            quoted: false,
        })
    }

    /// How many more comma-separated arguments follow, for a refusal's count.
    /// Counts the commas of this call alone, up to its closing parenthesis.
    fn remaining_args(&self) -> usize {
        let mut count = 0;
        // The call's own `)` is unmatched here, and ends the walk.
        let _ = walk(self.rest, |_, c, depth| {
            if c == ',' && depth == 0 {
                count += 1;
            }
        });
        count
    }
}

/// The bytes ClickHouse hashes for one key column, by its declared type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyType {
    /// An integer of at most 8 bytes, `Date`, `Date32` or `DateTime`:
    /// `width` little-endian bytes.
    Int {
        /// Bytes on the wire.
        width: u8,
        /// Whether `intHash64` widens it by sign extension.
        signed: bool,
    },
    /// `UUID` and the 128- and 256-bit integers: `width` raw bytes.
    Wide {
        /// Bytes on the wire.
        width: u8,
    },
    /// `String`: the bytes after the LEB128 length.
    Str,
    /// `FixedString(N)`: all N bytes, padding included.
    FixedStr(u32),
}

/// How the router writes one key column's value: the way the configured
/// wire writes it, so the bytes hashed are the bytes inserted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyWrite {
    /// The RowBinary serializer. Native writes a scalar or a `String` with
    /// the same bytes.
    RowBinary,
    /// Native's raw-bytes writer, for a `FixedString`, `UUID` or 256-bit
    /// column, NUL-padded to `pad_to` when set.
    Raw {
        /// The `FixedString` width a shorter value is padded to.
        pad_to: Option<usize>,
    },
}

/// The [`KeyType`] of a column of type `ty` under `form`, or the reason the
/// router cannot place by it.
pub(crate) fn key_type(form: Form, ty: &ChType) -> Result<KeyType, &'static str> {
    let ty = match ty {
        ChType::Nullable(_) => return Err(NULLABLE),
        ChType::LowCardinality(inner) => match &**inner {
            ChType::Nullable(_) => return Err(NULLABLE),
            inner => inner,
        },
        ty => ty,
    };
    let (key, kind) = match ty {
        ChType::Named(name) => match name.as_str() {
            "Int8" => (int(1, true), Kind::SmallSigned),
            "Int16" => (int(2, true), Kind::SmallSigned),
            "Int32" => (int(4, true), Kind::Plain),
            "Int64" => (int(8, true), Kind::Plain),
            "UInt8" => (int(1, false), Kind::Plain),
            "UInt16" => (int(2, false), Kind::Plain),
            "UInt32" => (int(4, false), Kind::Plain),
            "UInt64" => (int(8, false), Kind::Plain),
            "Date" => (int(2, false), Kind::Date),
            "Date32" => (int(4, true), Kind::Date),
            "Int128" | "UInt128" | "UUID" => (KeyType::Wide { width: 16 }, Kind::Bytes),
            "Int256" | "UInt256" => (KeyType::Wide { width: 32 }, Kind::Bytes),
            "String" => (KeyType::Str, Kind::Bytes),
            _ => return Err(UNHASHABLE),
        },
        ChType::DateTime { .. } => (int(4, false), Kind::Date),
        ChType::FixedString(n) => (KeyType::FixedStr(*n), Kind::Bytes),
        _ => return Err(UNHASHABLE),
    };
    match (form, kind) {
        (Form::Column, Kind::Plain) => Ok(key),
        (Form::Column, Kind::SmallSigned) => Err(SMALL_SIGNED),
        (Form::Column, _) => Err(NOT_AN_INTEGER),
        (Form::IntHash64, Kind::Plain | Kind::SmallSigned | Kind::Date) => Ok(key),
        (Form::IntHash64, Kind::Bytes) => Err(NOT_AN_INT_HASH_INPUT),
        (Form::XxHash64 | Form::CityHash64, _) => Ok(key),
        (Form::Rand, _) => unreachable!("rand() names no column"),
    }
}

/// The write path for a key column of `ty` under `wire`.
pub(crate) fn key_write(ty: &ChType, wire: Wire) -> KeyWrite {
    let inner = match ty {
        ChType::LowCardinality(inner) => inner,
        ty => ty,
    };
    match (wire, inner) {
        (Wire::Native, ChType::FixedString(n)) => KeyWrite::Raw {
            pad_to: Some(*n as usize),
        },
        (Wire::Native, ChType::Named(name))
            if matches!(name.as_str(), "UUID" | "Int256" | "UInt256") =>
        {
            KeyWrite::Raw { pad_to: None }
        }
        _ => KeyWrite::RowBinary,
    }
}

const NULLABLE: &str = "a Nullable sharding key is not supported";
const UNHASHABLE: &str = "the router hashes integer, Date, Date32, DateTime, UUID, String and \
                          FixedString columns only";
const SMALL_SIGNED: &str = "a bare Int8 or Int16 key is placed at one width and pruned at \
                            another, so a read with optimize_skip_unused_shards can miss \
                            rows; shard by intHash64 or a hash of it instead";
const NOT_AN_INTEGER: &str = "a bare sharding column must be Int32, Int64 or an unsigned \
                              integer of at most 64 bits; ClickHouse refuses to insert by \
                              any other";
const NOT_AN_INT_HASH_INPUT: &str = "intHash64 takes an integer of at most 64 bits, Date, \
                                     Date32 or DateTime";

#[derive(Clone, Copy)]
enum Kind {
    /// Int32, Int64 and the unsigned integers up to 64 bits.
    Plain,
    /// Int8 and Int16.
    SmallSigned,
    /// Date, Date32 and DateTime.
    Date,
    /// Hashed as raw bytes.
    Bytes,
}

fn int(width: u8, signed: bool) -> KeyType {
    KeyType::Int { width, signed }
}

/// One argument of the sharding expression: the key column it reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyArg {
    /// The column's name.
    pub(crate) column: String,
    /// The column's type as `system.columns` gives it, for messages.
    pub(crate) raw_type: String,
    /// The bytes hashed.
    pub(crate) key: KeyType,
    /// How the value is written.
    pub(crate) write: KeyWrite,
}

impl KeyArg {
    /// The hashed bytes of a value the router wrote for this column, or
    /// `None` when they do not fit the column's width.
    pub(crate) fn fit<'a>(&self, written: &'a [u8]) -> Option<&'a [u8]> {
        match self.key {
            KeyType::Int { width, .. } | KeyType::Wide { width } => {
                (written.len() == usize::from(width)).then_some(written)
            }
            KeyType::FixedStr(n) => (written.len() == n as usize).then_some(written),
            KeyType::Str => {
                let (len, prefix) = read_leb128(written)?;
                let body = &written[prefix..];
                (u64::try_from(body.len()).ok()? == len).then_some(body)
            }
        }
    }

    /// The width a value must have, for the mismatch warning.
    pub(crate) fn expected(&self) -> String {
        match self.key {
            KeyType::Int { width, .. } | KeyType::Wide { width } => format!("{width} bytes"),
            KeyType::FixedStr(n) => format!("{n} bytes"),
            KeyType::Str => "a length-prefixed string".into(),
        }
    }

    /// This argument's hash under `form`, for bytes [`fit`](Self::fit)
    /// returned.
    fn hash(&self, form: Form, bytes: &[u8]) -> u64 {
        match (form, self.key) {
            (Form::Column, _) => le_u64(bytes),
            (Form::IntHash64, KeyType::Int { width, signed }) => {
                int_hash64(widen(le_u64(bytes), width, signed))
            }
            // `cityHash64` reads an integer through `bit_cast<UInt64>`, which
            // zero-extends a signed value.
            (Form::CityHash64, KeyType::Int { .. }) => int_hash64(le_u64(bytes)),
            (Form::CityHash64, _) => city_hash64(bytes),
            (Form::XxHash64, _) => xx_hash64(bytes),
            (Form::IntHash64, _) | (Form::Rand, _) => {
                unreachable!("refused when the placement is resolved")
            }
        }
    }
}

/// Little-endian bytes, at most 8, zero-extended to 64 bits.
fn le_u64(bytes: &[u8]) -> u64 {
    let mut word = [0u8; 8];
    word[..bytes.len()].copy_from_slice(bytes);
    u64::from_le_bytes(word)
}

/// `v`, read from `width` bytes, sign-extended to 64 bits when `signed`.
fn widen(v: u64, width: u8, signed: bool) -> u64 {
    if !signed || width >= 8 {
        return v;
    }
    let shift = 64 - 8 * u32::from(width);
    // Reinterpreting through i64 is the sign extension.
    #[allow(clippy::cast_possible_wrap, clippy::cast_sign_loss)]
    let extended = (((v << shift) as i64) >> shift) as u64;
    extended
}

/// A LEB128 value and the bytes it took, or `None` when `bytes` ends inside
/// it or it runs past 64 bits.
fn read_leb128(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0u64;
    for (i, &b) in bytes.iter().enumerate().take(10) {
        let part = u64::from(b & 0x7F);
        let shift = 7 * i as u32;
        if shift == 63 && part > 1 {
            return None;
        }
        value |= part << shift;
        if b & 0x80 == 0 {
            return Some((value, i + 1));
        }
    }
    None
}

/// A `Distributed` table's placement as `connect` resolved it.
#[derive(Debug)]
pub(crate) struct Placement {
    /// The `Distributed` table, as messages name it.
    pub(crate) table: String,
    /// The table's cluster, with its macros expanded.
    pub(crate) cluster: String,
    /// The sharding expression as the table's `engine_full` gives it.
    pub(crate) expression: String,
    pub(crate) form: Form,
    /// The key columns in argument order. Empty for `rand()`.
    pub(crate) args: Vec<KeyArg>,
    /// Each shard's weight from `system.clusters`, in `shard_num` order. Not
    /// all zero.
    pub(crate) weights: Vec<u32>,
}

impl Placement {
    /// The sharding expression's value for one record's key bytes, which
    /// [`KeyArg::fit`] returned for each argument in order. ClickHouse
    /// reduces it modulo the total weight.
    pub(crate) fn hash(&self, keys: &[&[u8]]) -> u64 {
        debug_assert_eq!(keys.len(), self.args.len());
        let mut hashes = self
            .args
            .iter()
            .zip(keys)
            .map(|(arg, bytes)| arg.hash(self.form, bytes));
        let first = hashes.next().unwrap_or(0);
        hashes.fold(first, hash128_to_64)
    }

    /// A short name for the form, for logs.
    pub(crate) fn form_name(&self) -> &'static str {
        self.form.name()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::typeparse::parse;

    fn expr(form: Form, args: &[&str]) -> Expr {
        Expr {
            form,
            args: args.iter().map(|a| (*a).to_string()).collect(),
        }
    }

    #[test]
    fn each_form_parses_as_engine_full_prints_it() {
        assert_eq!(
            parse_expr("order_id"),
            Ok(expr(Form::Column, &["order_id"]))
        );
        assert_eq!(
            parse_expr("intHash64(user_id)"),
            Ok(expr(Form::IntHash64, &["user_id"]))
        );
        assert_eq!(
            parse_expr("xxHash64(order_id)"),
            Ok(expr(Form::XxHash64, &["order_id"]))
        );
        assert_eq!(
            parse_expr("cityHash64(name, id)"),
            Ok(expr(Form::CityHash64, &["name", "id"]))
        );
        assert_eq!(parse_expr("rand()"), Ok(expr(Form::Rand, &[])));
    }

    #[test]
    fn quoted_identifiers_and_spacing_parse() {
        assert_eq!(
            parse_expr("cityHash64(`name`, \"id\")"),
            Ok(expr(Form::CityHash64, &["name", "id"]))
        );
        assert_eq!(parse_expr("`k`"), Ok(expr(Form::Column, &["k"])));
        assert_eq!(parse_expr("\"k\""), Ok(expr(Form::Column, &["k"])));
        assert_eq!(
            parse_expr("  xxHash64 ( a ,b )  "),
            Ok(expr(Form::XxHash64, &["a", "b"]))
        );
        // A quoted name may hold what a bare one cannot.
        assert_eq!(
            parse_expr("xxHash64(`a.b`)"),
            Ok(expr(Form::XxHash64, &["a.b"]))
        );
        // Multi-byte text inside quotes is kept whole.
        assert_eq!(parse_expr("`ключ`"), Ok(expr(Form::Column, &["ключ"])));
    }

    #[test]
    fn other_expressions_are_refused() {
        for text in [
            "sipHash64(order_id)",
            "xxHash64(intHash64(order_id))",
            "xxHash64('order_id')",
            "xxHash64(1)",
            "cityhash64(name)",
            "XXHASH64(name)",
            "xxHash64()",
            "intHash64()",
            "intHash64(a, b)",
            "rand(1)",
            "xxHash64(a) + 1",
            "a b",
            "xxHash64(a",
            "xxHash64(a,)",
            "xxHash64(,a)",
            "`unterminated",
            "``",
            "`a\\`b`",
            "`xxHash64`(a)",
            "",
            "ключ",
            "1",
            "-a",
        ] {
            assert_eq!(parse_expr(text), Err(ExprError::Unsupported), "{text:?}");
        }
    }

    #[test]
    fn eight_arguments_parse_and_nine_are_refused_with_the_count() {
        let eight = "xxHash64(a, b, c, d, e, f, g, h)";
        assert_eq!(parse_expr(eight).map(|e| e.args.len()), Ok(8));
        let nine = "cityHash64(a, b, c, d, e, f, g, h, i)";
        assert_eq!(parse_expr(nine), Err(ExprError::TooManyArgs(9)));
        let twelve = "xxHash64(a, b, c, d, e, f, g, h, i, `j,k`, l, m)";
        assert_eq!(parse_expr(twelve), Err(ExprError::TooManyArgs(12)));
        // The commas inside a quoted name past the cap are not arguments.
        let ten = "xxHash64(a, b, c, d, e, f, g, h, i, `j,k,l`)";
        assert_eq!(parse_expr(ten), Err(ExprError::TooManyArgs(10)));
        // An escaped quote does not end the name.
        let escaped = r"xxHash64(a, b, c, d, e, f, g, h, i, `j\`,k`)";
        assert_eq!(parse_expr(escaped), Err(ExprError::TooManyArgs(10)));
        // The commas of a nested call are not arguments, and the argument
        // after it is.
        let nested = "xxHash64(a, b, c, d, e, f, g, h, i, concat(j, ',', k), l)";
        assert_eq!(parse_expr(nested), Err(ExprError::TooManyArgs(11)));
    }

    fn accepts(form: Form, ty: &str) -> Result<KeyType, &'static str> {
        key_type(form, &parse(ty))
    }

    #[test]
    fn a_bare_column_takes_32_and_64_bit_and_unsigned_integers() {
        for ty in [
            "Int32",
            "Int64",
            "UInt8",
            "UInt16",
            "UInt32",
            "UInt64",
            "LowCardinality(UInt64)",
        ] {
            assert!(accepts(Form::Column, ty).is_ok(), "{ty}");
        }
        for ty in ["Int8", "Int16", "LowCardinality(Int8)"] {
            assert_eq!(accepts(Form::Column, ty), Err(SMALL_SIGNED), "{ty}");
        }
        for ty in [
            "Date", "Date32", "DateTime", "Int128", "UInt256", "String", "UUID",
        ] {
            assert_eq!(accepts(Form::Column, ty), Err(NOT_AN_INTEGER), "{ty}");
        }
    }

    #[test]
    fn int_hash64_takes_integers_and_dates_up_to_64_bits() {
        for ty in [
            "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt64", "Date", "Date32", "DateTime",
        ] {
            assert!(accepts(Form::IntHash64, ty).is_ok(), "{ty}");
        }
        for ty in ["String", "UUID", "Int128", "FixedString(4)"] {
            assert_eq!(
                accepts(Form::IntHash64, ty),
                Err(NOT_AN_INT_HASH_INPUT),
                "{ty}"
            );
        }
    }

    #[test]
    fn hash_calls_take_every_supported_type() {
        for form in [Form::XxHash64, Form::CityHash64] {
            for (ty, key) in [
                ("Int8", int(1, true)),
                ("UInt64", int(8, false)),
                ("Date", int(2, false)),
                ("Date32", int(4, true)),
                ("DateTime('UTC')", int(4, false)),
                ("Int128", KeyType::Wide { width: 16 }),
                ("UInt256", KeyType::Wide { width: 32 }),
                ("UUID", KeyType::Wide { width: 16 }),
                ("String", KeyType::Str),
                ("LowCardinality(String)", KeyType::Str),
                ("FixedString(7)", KeyType::FixedStr(7)),
            ] {
                assert_eq!(accepts(form, ty), Ok(key), "{form:?} {ty}");
            }
        }
    }

    #[test]
    fn nullable_and_unhashable_types_are_refused_under_every_form() {
        for form in [
            Form::Column,
            Form::IntHash64,
            Form::XxHash64,
            Form::CityHash64,
        ] {
            for ty in ["Nullable(UInt64)", "LowCardinality(Nullable(String))"] {
                assert_eq!(accepts(form, ty), Err(NULLABLE), "{form:?} {ty}");
            }
            for ty in [
                "Float64",
                "Enum8('a' = 1)",
                "Decimal(10, 2)",
                "DateTime64(3)",
                "Bool",
                "IPv4",
                "Array(UInt64)",
            ] {
                assert_eq!(accepts(form, ty), Err(UNHASHABLE), "{form:?} {ty}");
            }
        }
    }

    #[test]
    fn native_writes_blob_columns_raw_and_pads_fixed_strings() {
        let w = |ty: &str, wire| key_write(&parse(ty), wire);
        assert_eq!(
            w("FixedString(4)", Wire::Native),
            KeyWrite::Raw { pad_to: Some(4) }
        );
        for ty in ["UUID", "Int256", "UInt256"] {
            assert_eq!(w(ty, Wire::Native), KeyWrite::Raw { pad_to: None }, "{ty}");
        }
        for ty in ["UInt64", "String", "Int128", "LowCardinality(String)"] {
            assert_eq!(w(ty, Wire::Native), KeyWrite::RowBinary, "{ty}");
        }
        for ty in ["FixedString(4)", "UUID", "UInt256"] {
            assert_eq!(w(ty, Wire::RowBinary), KeyWrite::RowBinary, "{ty}");
        }
    }

    fn arg(key: KeyType) -> KeyArg {
        KeyArg {
            column: "k".into(),
            raw_type: String::new(),
            key,
            write: KeyWrite::RowBinary,
        }
    }

    #[test]
    fn fit_takes_exactly_the_column_width() {
        let u32_arg = arg(int(4, false));
        assert_eq!(u32_arg.fit(&[1, 2, 3, 4]), Some(&[1, 2, 3, 4][..]));
        assert_eq!(u32_arg.fit(&[1, 2, 3]), None);
        assert_eq!(u32_arg.fit(&[1, 2, 3, 4, 5]), None);
        let fixed = arg(KeyType::FixedStr(3));
        assert_eq!(fixed.fit(b"abc"), Some(&b"abc"[..]));
        assert_eq!(fixed.fit(b"ab"), None);
        let uuid = arg(KeyType::Wide { width: 16 });
        assert_eq!(uuid.fit(&[0; 16]).map(<[u8]>::len), Some(16));
        assert_eq!(uuid.fit(&[0; 17]), None);
    }

    #[test]
    fn fit_strips_a_string_length_and_checks_it() {
        let s = arg(KeyType::Str);
        assert_eq!(s.fit(b"\x03abc"), Some(&b"abc"[..]));
        assert_eq!(s.fit(b"\x00"), Some(&b""[..]));
        assert_eq!(s.fit(b"\x04abc"), None, "short body");
        assert_eq!(s.fit(b"\x02abc"), None, "long body");
        assert_eq!(s.fit(b""), None, "no length");
        assert_eq!(s.fit(b"\x80"), None, "length cut off");
        let mut long = vec![0x80, 0x01];
        long.extend(std::iter::repeat_n(b'x', 128));
        assert_eq!(s.fit(&long).map(<[u8]>::len), Some(128));
        // Eleven continuation bytes run past 64 bits.
        assert_eq!(s.fit(&[0xFF; 11]), None);
        assert_eq!(
            read_leb128(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]),
            Some((u64::MAX, 10))
        );
        assert_eq!(
            read_leb128(&[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02]),
            None
        );
    }

    fn placement(form: Form, keys: &[KeyType]) -> Placement {
        Placement {
            table: "`d`".into(),
            cluster: "c".into(),
            expression: String::new(),
            form,
            args: keys.iter().map(|&k| arg(k)).collect(),
            weights: vec![1],
        }
    }

    #[test]
    fn a_bare_column_is_its_unsigned_value_at_its_own_width() {
        let p = |key| placement(Form::Column, &[key]);
        // Int32 -1 reduces as 0xFFFF_FFFF, which ClickHouse's selector casts
        // to UInt32.
        assert_eq!(p(int(4, true)).hash(&[&(-1i32).to_le_bytes()]), 0xFFFF_FFFF);
        assert_eq!(p(int(8, true)).hash(&[&(-1i64).to_le_bytes()]), u64::MAX);
        assert_eq!(p(int(1, false)).hash(&[&[200]]), 200);
        assert_eq!(p(int(2, false)).hash(&[&513u16.to_le_bytes()]), 513);
    }

    #[test]
    fn int_hash64_sign_extends_and_city_hash64_zero_extends() {
        // `intHash64(toInt8(-1))` widens to u64::MAX; `cityHash64(toInt8(-1))`
        // widens to 0xFF.
        let neg = [0xFFu8];
        assert_eq!(
            placement(Form::IntHash64, &[int(1, true)]).hash(&[&neg]),
            int_hash64(u64::MAX)
        );
        assert_eq!(
            placement(Form::IntHash64, &[int(1, false)]).hash(&[&neg]),
            int_hash64(0xFF)
        );
        assert_eq!(
            placement(Form::CityHash64, &[int(1, true)]).hash(&[&neg]),
            int_hash64(0xFF)
        );
        assert_eq!(widen(0xFFFF, 2, true), u64::MAX);
        assert_eq!(widen(0x7FFF, 2, true), 0x7FFF);
        assert_eq!(widen(0x8000_0000, 4, true), 0xFFFF_FFFF_8000_0000);
        assert_eq!(widen(0x8000_0000, 4, false), 0x8000_0000);
        assert_eq!(widen(u64::MAX, 8, true), u64::MAX);
    }

    #[test]
    fn hash_calls_fold_their_arguments_left_to_right() {
        let p = placement(Form::CityHash64, &[KeyType::Str, int(4, false)]);
        // `cityHash64('abc', toUInt32(7))` on a ClickHouse 26.8 server.
        assert_eq!(
            p.hash(&[b"abc", &7u32.to_le_bytes()]),
            0x1787_5D21_08E5_F55C
        );
        let p = placement(Form::XxHash64, &[KeyType::Str, int(4, false)]);
        // `xxHash64('abc', toUInt32(7))`.
        assert_eq!(
            p.hash(&[b"abc", &7u32.to_le_bytes()]),
            0xAB9D_2C2B_5A1B_A1BF
        );
        // Three arguments fold as ((a, b), c).
        let p = placement(Form::XxHash64, &[KeyType::Str, KeyType::Str, KeyType::Str]);
        let (a, b, c) = (xx_hash64(b"a"), xx_hash64(b"b"), xx_hash64(b"c"));
        assert_eq!(
            p.hash(&[b"a", b"b", b"c"]),
            hash128_to_64(hash128_to_64(a, b), c)
        );
        // Wide and fixed values hash their raw bytes.
        let p = placement(Form::CityHash64, &[KeyType::Wide { width: 16 }]);
        assert_eq!(p.hash(&[&[7; 16]]), city_hash64(&[7; 16]));
    }
}
