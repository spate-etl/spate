//! A minimal ClickHouse type-string parser for schema validation.
//!
//! This is a validator's parser, not a type system: it understands just
//! enough structure (`Nullable`, `LowCardinality`, `Array`, `Map`,
//! `Tuple`, `FixedString`, date/time/decimal parameters, enums) to
//! compare a column against a row struct's serde shape. Anything it does
//! not recognize collapses to [`ChType::Other`], which the comparison
//! treats as compatible with everything except an `Option`; an unknown
//! server type alone must never fail validation.
//! `SimpleAggregateFunction(f, T)` parses as `T`, the type it stores, with no
//! `ChType` variant of its own.

/// A parsed ClickHouse column type, shallow enough for class-based
/// compatibility checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChType {
    /// A parameterless type: `UInt32`, `String`, `Bool`, `UUID`, `IPv4`,
    /// `Date`, `Int256`, `JSON`, `Point`, ...
    Named(String),
    /// `Nullable(T)`.
    Nullable(Box<ChType>),
    /// `LowCardinality(T)`, transparent for compatibility.
    LowCardinality(Box<ChType>),
    /// `Array(T)`.
    Array(Box<ChType>),
    /// `Map(K, V)`.
    Map(Box<ChType>, Box<ChType>),
    /// `Tuple(T1, T2, ...)` or `Tuple(a T1, b T2, ...)`.
    Tuple(Vec<TupleElement>),
    /// `FixedString(N)`.
    FixedString(u32),
    /// `DateTime` / `DateTime('tz')`.
    DateTime {
        /// The column's timezone parameter, if any.
        tz: Option<String>,
    },
    /// `DateTime64(p)` / `DateTime64(p, 'tz')`.
    DateTime64 {
        /// Sub-second precision (0..=9).
        precision: u8,
        /// The column's timezone parameter, if any.
        tz: Option<String>,
    },
    /// `Time64(p)`.
    Time64 {
        /// Sub-second precision (0..=9).
        precision: u8,
    },
    /// `Decimal(P, S)` and the `Decimal32/64/128/256(S)` sugar.
    Decimal {
        /// Total significant digits.
        precision: u8,
        /// Fractional digits.
        scale: u8,
    },
    /// `Enum8('a' = 1, ...)`, whose value list is parsed for tokenizer
    /// correctness then dropped.
    Enum8,
    /// `Enum16(...)`.
    Enum16,
    /// Anything unrecognized, always compatible.
    Other(String),
}

/// One element of a `Tuple`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TupleElement {
    /// The element's name, unquoted. The server names every element of a
    /// tuple or none.
    pub(crate) name: Option<String>,
    /// The element's type.
    pub(crate) ty: ChType,
}

/// The deepest parenthesis nesting [`parse`] is given. [`parse`] and the
/// native column writer recurse once per level, and this depth fits a 2 MiB
/// thread stack in a debug build with room to spare.
pub(crate) const MAX_DEPTH: u32 = 256;

/// The widest `FixedString` ClickHouse creates, in bytes.
pub(crate) const MAX_FIXED_STRING: u32 = 0xFF_FFFF;

/// Why a column type falls outside what ClickHouse itself accepts, or `None`.
///
/// Run before [`parse`] on a type the server sent: [`parse`] recurses once per
/// nesting level, and the native writer pads every `FixedString` value to its
/// declared width.
pub(crate) fn out_of_bounds(s: &str) -> Option<String> {
    let mut deepest = 0;
    // An unbalanced type still counts the levels before the stray parenthesis,
    // and `parse` recurses no further than those.
    walk(s, |_, c, depth| {
        if c == '(' {
            deepest = deepest.max(depth + 1);
        }
    });
    if deepest > MAX_DEPTH {
        return Some(format!(
            "has a type nested more than {MAX_DEPTH} levels deep"
        ));
    }
    widest_fixed_string(&parse(s))
        .filter(|&n| n > MAX_FIXED_STRING)
        .map(|_| format!("has a FixedString wider than {MAX_FIXED_STRING} bytes"))
}

/// The widest `FixedString` anywhere in `t`.
fn widest_fixed_string(t: &ChType) -> Option<u32> {
    match t {
        ChType::FixedString(n) => Some(*n),
        ChType::Nullable(t) | ChType::LowCardinality(t) | ChType::Array(t) => {
            widest_fixed_string(t)
        }
        ChType::Map(k, v) => widest_fixed_string(k).max(widest_fixed_string(v)),
        ChType::Tuple(elems) => elems
            .iter()
            .filter_map(|e| widest_fixed_string(&e.ty))
            .max(),
        _ => None,
    }
}

/// Parse a ClickHouse type string. Total: never fails, degrading to
/// [`ChType::Other`] instead.
pub(crate) fn parse(s: &str) -> ChType {
    let s = s.trim();
    try_parse(s).unwrap_or_else(|| ChType::Other(s.to_string()))
}

fn try_parse(s: &str) -> Option<ChType> {
    let (name, args) = match s.find('(') {
        None => (s.trim(), None),
        Some(i) if s.ends_with(')') => (s[..i].trim(), Some(&s[i + 1..s.len() - 1])),
        Some(_) => return None,
    };
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return None;
    }
    let args = match args {
        None => Vec::new(),
        Some(a) => split_top_level(a)?,
    };

    Some(match (name, args.as_slice()) {
        ("Nullable", [t]) => ChType::Nullable(Box::new(parse(t))),
        ("LowCardinality", [t]) => ChType::LowCardinality(Box::new(parse(t))),
        // The function name can't change the storage type (ClickHouse
        // requires the result type to equal argument_types[0]), so only
        // the first type argument matters; `..` covers the rest since
        // argument_types is not fixed-arity in ClickHouse's own grammar.
        ("SimpleAggregateFunction", [_func, t, ..]) => parse(t),
        ("Array", [t]) => ChType::Array(Box::new(parse(t))),
        ("Map", [k, v]) => ChType::Map(Box::new(parse(k)), Box::new(parse(v))),
        ("Tuple", elems) if !elems.is_empty() => {
            ChType::Tuple(elems.iter().map(|e| parse_tuple_element(e)).collect())
        }
        ("FixedString", [n]) => ChType::FixedString(n.parse().ok()?),
        ("DateTime", []) => ChType::DateTime { tz: None },
        ("DateTime", [tz]) => ChType::DateTime {
            tz: Some(unquote(tz, '\'')?),
        },
        ("DateTime64", [p]) => ChType::DateTime64 {
            precision: p.parse().ok()?,
            tz: None,
        },
        ("DateTime64", [p, tz]) => ChType::DateTime64 {
            precision: p.parse().ok()?,
            tz: Some(unquote(tz, '\'')?),
        },
        ("Time64", [p]) => ChType::Time64 {
            precision: p.parse().ok()?,
        },
        ("Decimal", [p, s]) => ChType::Decimal {
            precision: p.parse().ok()?,
            scale: s.parse().ok()?,
        },
        ("Decimal32", [s]) => ChType::Decimal {
            precision: 9,
            scale: s.parse().ok()?,
        },
        ("Decimal64", [s]) => ChType::Decimal {
            precision: 18,
            scale: s.parse().ok()?,
        },
        ("Decimal128", [s]) => ChType::Decimal {
            precision: 38,
            scale: s.parse().ok()?,
        },
        ("Decimal256", [s]) => ChType::Decimal {
            precision: 76,
            scale: s.parse().ok()?,
        },
        ("Enum8", _) => ChType::Enum8,
        ("Enum16", _) => ChType::Enum16,
        (_, []) => ChType::Named(name.to_string()),
        // A recognized-looking constructor we don't model
        // (AggregateFunction, Variant, JSON(...), Nested, ...).
        _ => return None,
    })
}

/// A named-tuple element is `name Type`; an unnamed one is just `Type`.
/// A top-level space only ever separates a name from its type (spaces
/// inside parameters sit at depth ≥ 1 or inside quotes).
///
/// The server quotes a name that is not a plain identifier in backticks.
fn parse_tuple_element(e: &str) -> TupleElement {
    let e = e.trim();
    match top_level_space(e) {
        Some(i) => {
            let name = &e[..i];
            TupleElement {
                name: Some(unquote(name, '`').unwrap_or_else(|| name.to_string())),
                ty: parse(&e[i..]),
            }
        }
        None => TupleElement {
            name: None,
            ty: parse(e),
        },
    }
}

/// The byte offset of the first space outside parentheses and quotes.
fn top_level_space(s: &str) -> Option<usize> {
    let mut at = None;
    // Balance is checked by the parse of the type after the space.
    let _ = walk(s, |i, c, depth| {
        if at.is_none() && c == ' ' && depth == 0 {
            at = Some(i);
        }
    });
    at
}

/// Split a parameter list at top-level commas, respecting nesting and
/// quoted text (with backslash escapes).
fn split_top_level(s: &str) -> Option<Vec<&str>> {
    let mut parts = Vec::new();
    let mut start = 0;
    walk(s, |i, c, depth| {
        if c == ',' && depth == 0 {
            parts.push(s[start..i].trim());
            start = i + 1;
        }
    })?;
    let last = s[start..].trim();
    if !last.is_empty() || !parts.is_empty() {
        parts.push(last);
    }
    Some(parts)
}

/// Call `each` with every character of `s` outside a `'literal'`, a
/// `` `name` `` or a `"name"`, its byte offset and the parenthesis depth
/// around it. `None` when a parenthesis or a quote is unbalanced; a stray `)`
/// stops the walk there.
///
/// The server prints a type's names in backticks. It prints the names in a
/// table's `engine_full` in the quotes the account's
/// `show_create_query_identifier_quoting_style` sets.
pub(crate) fn walk(s: &str, mut each: impl FnMut(usize, char, u32)) -> Option<()> {
    let mut depth = 0u32;
    let mut quote = None;
    let mut escape = false;
    for (i, c) in s.char_indices() {
        if escape {
            escape = false;
            continue;
        }
        match c {
            '\\' if quote.is_some() => escape = true,
            _ if quote == Some(c) => quote = None,
            _ if quote.is_some() => {}
            '\'' | '`' | '"' => quote = Some(c),
            '(' => {
                each(i, c, depth);
                depth += 1;
            }
            ')' => {
                depth = depth.checked_sub(1)?;
                each(i, c, depth);
            }
            _ => each(i, c, depth),
        }
    }
    (depth == 0 && quote.is_none()).then_some(())
}

/// The text between a pair of `quote` characters, with the server's backslash
/// escapes decoded. An escape it does not know keeps its backslash.
fn unquote(s: &str, quote: char) -> Option<String> {
    let inner = s.trim().strip_prefix(quote)?.strip_suffix(quote)?;
    let mut text = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            text.push(c);
            continue;
        }
        match chars.next() {
            Some('b') => text.push('\u{8}'),
            Some('f') => text.push('\u{c}'),
            Some('n') => text.push('\n'),
            Some('r') => text.push('\r'),
            Some('t') => text.push('\t'),
            Some('0') => text.push('\0'),
            Some(c @ ('\\' | '\'' | '`')) => text.push(c),
            other => {
                text.push('\\');
                text.extend(other);
            }
        }
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn named(s: &str) -> ChType {
        ChType::Named(s.to_string())
    }

    fn tuple(elems: &[(Option<&str>, ChType)]) -> ChType {
        ChType::Tuple(
            elems
                .iter()
                .map(|(name, ty)| TupleElement {
                    name: name.map(str::to_string),
                    ty: ty.clone(),
                })
                .collect(),
        )
    }

    /// Pins `split_top_level` on its edges: one part with no comma is kept,
    /// empty input has no parts, a backslash outside quotes escapes nothing,
    /// and an unclosed parenthesis or quote is refused.
    #[test]
    fn split_top_level_keeps_a_lone_part_and_refuses_unbalanced_input() {
        assert_eq!(split_top_level("UInt8"), Some(vec!["UInt8"]));
        assert_eq!(split_top_level(""), Some(vec![]));
        assert_eq!(split_top_level(r"a\,b"), Some(vec![r"a\", "b"]));
        assert_eq!(split_top_level("Array(UInt8"), None);
        assert_eq!(split_top_level("'a, b"), None);
    }

    /// Pins the bounds `out_of_bounds` holds a server's type to: nesting up
    /// to `MAX_DEPTH` and a `FixedString` up to `MAX_FIXED_STRING` pass, one
    /// past either fails, and a parenthesis inside a quoted literal does not
    /// count.
    #[test]
    fn a_type_past_clickhouse_bounds_is_out_of_bounds() {
        let nested = |n: usize| format!("{}String{}", "Array(".repeat(n), ")".repeat(n));
        let depth = MAX_DEPTH as usize;
        assert_eq!(out_of_bounds(&nested(depth)), None);
        assert_eq!(
            out_of_bounds(&nested(depth + 1)).as_deref(),
            Some("has a type nested more than 256 levels deep")
        );
        let quoted = format!("Enum8('{}' = 1)", "(".repeat(depth + 1));
        assert_eq!(out_of_bounds(&quoted), None);
        // A parenthesis inside a quoted element name does not count, and the
        // levels after it do.
        for name in ["`(`", "`)`"] {
            let tuple = |n| format!("Tuple({name} {})", nested(n));
            assert_eq!(out_of_bounds(&tuple(depth - 1)), None, "{name}");
            assert!(out_of_bounds(&tuple(depth)).is_some(), "{name}");
        }
        let wide = "has a FixedString wider than 16777215 bytes";
        for (ty, want) in [
            ("FixedString(16777215)", None),
            ("FixedString(16777216)", Some(wide)),
            ("Array(FixedString(16777216))", Some(wide)),
            ("Map(String, FixedString(16777216))", Some(wide)),
            ("Map(FixedString(16777216), String)", Some(wide)),
            (
                "Tuple(a UInt8, b LowCardinality(FixedString(16777216)))",
                Some(wide),
            ),
            ("Tuple(a FixedString(16777215), b UInt8)", None),
        ] {
            assert_eq!(out_of_bounds(ty).as_deref(), want, "{ty}");
        }
    }

    #[test]
    fn parses_plain_and_nested_types() {
        assert_eq!(parse("UInt32"), named("UInt32"));
        assert_eq!(parse(" String "), named("String"));
        assert_eq!(
            parse("Nullable(LowCardinality(String))"),
            ChType::Nullable(Box::new(ChType::LowCardinality(Box::new(named("String")))))
        );
        assert_eq!(
            parse("Array(Tuple(UInt32, String))"),
            ChType::Array(Box::new(tuple(&[
                (None, named("UInt32")),
                (None, named("String"))
            ])))
        );
        assert_eq!(
            parse("Map(String, Array(Nullable(Int64)))"),
            ChType::Map(
                Box::new(named("String")),
                Box::new(ChType::Array(Box::new(ChType::Nullable(Box::new(named(
                    "Int64"
                ))))))
            )
        );
    }

    #[test]
    fn parses_named_tuples_with_their_element_names() {
        assert_eq!(
            parse("Tuple(id UInt64, name String)"),
            tuple(&[
                (Some("id"), named("UInt64")),
                (Some("name"), named("String"))
            ])
        );
        // Parameters containing spaces are not mistaken for names.
        assert_eq!(
            parse("Tuple(Decimal(18, 4), price Decimal(9, 2))"),
            tuple(&[
                (
                    None,
                    ChType::Decimal {
                        precision: 18,
                        scale: 4
                    }
                ),
                (
                    Some("price"),
                    ChType::Decimal {
                        precision: 9,
                        scale: 2
                    }
                ),
            ])
        );
    }

    /// Pins the names read from the type strings ClickHouse 26.3, 26.8 and
    /// 26.11 print for quoted tuple elements.
    #[test]
    fn quoted_element_names_are_unquoted_and_unescaped() {
        let names = |ty: &str| -> Vec<String> {
            let ChType::Tuple(elems) = parse(ty) else {
                panic!("{ty} is not a tuple");
            };
            elems
                .into_iter()
                .map(|e| {
                    assert!(matches!(e.ty, ChType::Named(_)), "{:?}", e.ty);
                    e.name.expect("a named element")
                })
                .collect()
        };
        assert_eq!(
            names(
                r"Tuple(x UInt32, `a b` UInt32, `c,d` UInt32, `e)f` UInt32, `g'h` UInt32, `i\`j` UInt32, `k\\l` UInt32, `outer.inner` UInt32, `é` UInt8, `1a` UInt8, Array UInt8, `select` UInt8, type UInt8, `tab\tx` UInt8)"
            ),
            [
                "x",
                "a b",
                "c,d",
                "e)f",
                "g'h",
                "i`j",
                "k\\l",
                "outer.inner",
                "é",
                "1a",
                "Array",
                "select",
                "type",
                "tab\tx"
            ]
        );
        assert_eq!(
            names(
                "Tuple(`n\\nx` UInt8, `r\\rx` UInt8, `b\\bx` UInt8, `f\\fx` UInt8, \
                 `z\\0x` UInt8, `e\x1bx` UInt8)"
            ),
            ["n\nx", "r\rx", "b\u{8}x", "f\u{c}x", "z\0x", "e\x1bx"]
        );
        // An unknown escape keeps its text.
        assert_eq!(names(r"Tuple(`a\qb` UInt8)"), [r"a\qb"]);
        // A double quote inside backticks opens no name.
        assert_eq!(names(r#"Tuple(`a"b` UInt8, `c,d` UInt8)"#), ["a\"b", "c,d"]);
    }

    #[test]
    fn parses_datetime_and_decimal_parameters() {
        assert_eq!(parse("DateTime"), ChType::DateTime { tz: None });
        assert_eq!(
            parse("DateTime('Europe/London')"),
            ChType::DateTime {
                tz: Some("Europe/London".into())
            }
        );
        assert_eq!(
            parse("DateTime64(3, 'Europe/London')"),
            ChType::DateTime64 {
                precision: 3,
                tz: Some("Europe/London".into())
            }
        );
        assert_eq!(
            parse("DateTime64(6)"),
            ChType::DateTime64 {
                precision: 6,
                tz: None
            }
        );
        assert_eq!(parse("Time64(9)"), ChType::Time64 { precision: 9 });
        assert_eq!(
            parse("Decimal(18, 4)"),
            ChType::Decimal {
                precision: 18,
                scale: 4
            }
        );
        assert_eq!(
            parse("Decimal64(4)"),
            ChType::Decimal {
                precision: 18,
                scale: 4
            }
        );
        assert_eq!(parse("FixedString(16)"), ChType::FixedString(16));
    }

    #[test]
    fn enum_value_lists_survive_hostile_quoting() {
        assert_eq!(parse("Enum8('a' = 1, 'b' = 2)"), ChType::Enum8);
        // A quoted value containing commas, parens, and an escaped quote.
        assert_eq!(parse("Enum8('a,b)' = 1, 'c\\'d' = 2)"), ChType::Enum8);
        // A backtick or a double quote inside a literal opens no name.
        assert_eq!(parse("Enum8('a`b' = 1)"), ChType::Enum8);
        assert_eq!(parse("Enum8('a\"b' = 1)"), ChType::Enum8);
        assert_eq!(parse("Enum16('x' = 300)"), ChType::Enum16);
    }

    #[test]
    fn unknown_types_collapse_to_other() {
        for s in [
            "AggregateFunction(sum, UInt64)",
            // Too few arguments for SimpleAggregateFunction's [_func, t, ..].
            "SimpleAggregateFunction(sum)",
            "Variant(Int64, String)",
            "Nested(a UInt32, b String)",
            "Dynamic",
            "SomeFutureType(1, 2)",
        ] {
            match parse(s) {
                ChType::Other(o) => assert_eq!(o, s),
                ChType::Named(n) => assert_eq!(n, s, "parameterless unknowns stay Named"),
                other => panic!("{s} parsed to {other:?}"),
            }
        }
        // Unbalanced input degrades instead of panicking.
        assert!(matches!(parse("Array(UInt32"), ChType::Other(_)));
        assert!(matches!(parse("Tuple)("), ChType::Other(_)));
        assert!(matches!(parse(""), ChType::Other(_)));
    }

    #[test]
    fn simple_aggregate_function_parses_as_its_stored_type() {
        assert_eq!(
            parse("SimpleAggregateFunction(sum, UInt64)"),
            parse("UInt64")
        );
        assert_eq!(
            parse("SimpleAggregateFunction(anyLast, LowCardinality(String))"),
            parse("LowCardinality(String)")
        );
        assert_eq!(
            parse("SimpleAggregateFunction(sumMap, Map(String, UInt64))"),
            parse("Map(String, UInt64)")
        );
        assert_eq!(
            parse("SimpleAggregateFunction(max, Nullable(DateTime))"),
            parse("Nullable(DateTime)")
        );
    }
}
