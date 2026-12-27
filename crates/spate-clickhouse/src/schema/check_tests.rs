//! What each format's encoder accepts and refuses as later records show the
//! types that earlier ones left out.

use crate::encoder::ClickHouseFormatEncoder;
use crate::native::NativeSchema;
use crate::schema::{RowCheck, RowSchema, Wire};
use crate::types::{DateTime64Millis, Decimal64};
use bytes::BytesMut;
use serde::ser::{Error as _, SerializeStruct};
use serde::{Serialize, Serializer};
use spate_core::deser::Owned;
use spate_core::error::{ErrorClass, SinkError};
use spate_core::sink::ChunkEncoder;
use spate_test::record;
use std::collections::BTreeMap;
use std::sync::Arc;

type Encoder<T> = ClickHouseFormatEncoder<Owned<T>>;

const SCALE_2: &str = "Nullable(Decimal(18, 2))";

/// A `Decimal(18, 4)` value, the wrong scale for every column here.
fn scale_4() -> Decimal64<4> {
    Decimal64(1)
}

fn row_binary<T>(cols: &[(&str, &str)]) -> Encoder<T> {
    let schema = RowSchema::from_columns(Wire::RowBinary, "`t`", cols);
    ClickHouseFormatEncoder::row_binary(Arc::new(schema))
}

fn native<T>(cols: &[(&str, &str)]) -> Encoder<T> {
    ClickHouseFormatEncoder::native(NativeSchema::from_columns(cols).expect("schema builds"))
}

fn both<T>(cols: &[(&str, &str)]) -> [Encoder<T>; 2] {
    [row_binary(cols), native(cols)]
}

fn encode<T: Serialize + Send + 'static>(enc: &mut Encoder<T>, row: T) -> Result<(), SinkError> {
    enc.encode(&record(row), &mut BytesMut::new())
}

/// `rows` pass in both formats, and the row after them stops the pipeline
/// with a reason that names the mismatch. Sent again, it is refused again, and
/// so is every row after it.
#[track_caller]
fn refuses_after<T: Serialize + Send + Clone + 'static>(
    cols: &[(&str, &str)],
    rows: &[T],
    wrong: &T,
) {
    for mut enc in both(cols) {
        for row in rows {
            encode(&mut enc, row.clone()).expect("a row that shows no mismatch passes");
        }
        for _ in 0..2 {
            let err = encode(&mut enc, wrong.clone()).expect_err("the mismatch is refused");
            assert_eq!(err.class(), ErrorClass::Fatal, "{enc:?}: {err}");
            assert!(
                err.reason().contains("is not compatible with"),
                "{enc:?}: {err}"
            );
        }
        for row in rows {
            let err = encode(&mut enc, row.clone()).expect_err("the row type is wrong");
            assert_eq!(err.class(), ErrorClass::Fatal, "{enc:?}: {err}");
        }
    }
}

#[track_caller]
fn accepts<T: Serialize + Send + Clone + 'static>(cols: &[(&str, &str)], rows: &[T]) {
    for mut enc in both(cols) {
        for row in rows {
            encode(&mut enc, row.clone()).unwrap_or_else(|e| panic!("{enc:?}: {e}"));
        }
    }
}

#[derive(Clone, Serialize)]
struct One<T> {
    a: T,
}

#[derive(Clone, Serialize)]
struct Two<A, B> {
    a: A,
    b: B,
}

/// A value whose `Serialize` fails when it is `Err`.
#[derive(Clone)]
struct Helper(Result<u16, ()>);

impl Serialize for Helper {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Ok(v) => s.serialize_u16(v),
            Err(()) => Err(serde::ser::Error::custom("out of range")),
        }
    }
}

#[test]
fn an_element_is_checked_when_an_array_first_holds_one() {
    #[derive(Clone, Serialize)]
    struct Short {
        x: u8,
    }
    let cols = [("a", "Array(Tuple(x UInt8, y UInt8))")];
    refuses_after(
        &cols,
        &[One { a: vec![] }],
        &One {
            a: vec![Short { x: 5 }],
        },
    );
}

/// A nested struct's names are compared on the first record that holds one,
/// and in every element of that record.
#[test]
fn nested_names_are_checked_when_a_struct_first_appears() {
    #[derive(Clone, Serialize)]
    struct Swapped {
        y: u32,
        x: u32,
    }
    const SWAPPED: Swapped = Swapped { y: 20, x: 10 };
    fn swap_refused<T: Serialize + Send + Clone + 'static>(ty: &str, empty: T, filled: T) {
        for mut enc in both(&[("a", ty)]) {
            encode(&mut enc, One { a: empty.clone() }).expect("nothing to compare");
            let err = encode(&mut enc, One { a: filled.clone() }).expect_err("a swap");
            assert_eq!(err.class(), ErrorClass::Fatal, "{enc:?}: {err}");
            assert!(
                err.reason()
                    .contains("nested struct field `y` vs Tuple element `x` in column `a`"),
                "{enc:?}: {err}"
            );
        }
    }
    let xy = "Tuple(x UInt32, y UInt32)";
    let nullable = format!("Nullable({xy})");
    swap_refused(&format!("Array({xy})"), vec![], vec![SWAPPED]);
    swap_refused(&nullable, None, Some(SWAPPED));
    swap_refused(
        &format!("Map(String, {xy})"),
        BTreeMap::new(),
        BTreeMap::from([("k".to_owned(), SWAPPED)]),
    );
    swap_refused(
        &format!("Array({nullable})"),
        vec![],
        vec![None, Some(SWAPPED)],
    );
}

/// A struct that skips a field where it first appears is refused for the skip.
/// The fields recorded before the skip do not read as a shorter struct.
#[test]
fn a_field_skipped_where_a_struct_first_appears_is_named() {
    #[derive(Clone, Serialize)]
    struct Skips {
        x: u8,
        #[serde(skip_serializing_if = "Option::is_none")]
        y: Option<u8>,
    }
    for mut enc in both(&[("a", "Array(Tuple(x UInt8, y Nullable(UInt8)))")]) {
        encode(&mut enc, One { a: vec![] }).expect("nothing to compare");
        let row = One {
            a: vec![Skips { x: 1, y: None }],
        };
        let err = encode(&mut enc, row).expect_err("the skip is refused");
        assert_eq!(err.class(), ErrorClass::Fatal, "{enc:?}: {err}");
        assert!(
            err.reason().contains("left out field `y`"),
            "{enc:?}: {err}"
        );
    }
}

#[test]
fn a_tuple_struct_is_checked_by_element() {
    #[derive(Clone, Serialize)]
    struct Pair(u8, Option<Decimal64<4>>);
    let cols = [("a", "Tuple(UInt8, Nullable(Decimal(18, 2)))")];
    let wrong = One {
        a: Pair(1, Some(scale_4())),
    };
    refuses_after(&cols, &[One { a: Pair(1, None) }], &wrong);
}

#[test]
fn a_map_key_and_value_are_checked_when_a_map_first_holds_one() {
    let value = One {
        a: BTreeMap::from([("k".to_owned(), scale_4())]),
    };
    let cols = [("a", "Map(String, Decimal(18, 2))")];
    refuses_after(&cols, &[One { a: BTreeMap::new() }], &value);

    let key = One {
        a: BTreeMap::from([(1u64, 1u8)]),
    };
    let cols = [("a", "Map(String, UInt8)")];
    refuses_after(&cols, &[One { a: BTreeMap::new() }], &key);
}

#[test]
fn the_inside_of_an_option_is_checked_on_its_first_value() {
    let wrong = One { a: Some(scale_4()) };
    refuses_after(&[("a", SCALE_2)], &[One { a: None }], &wrong);
    refuses_after(
        &[("a", "Nullable(Int64)")],
        &[One { a: None }],
        &One { a: Some(1i32) },
    );
}

#[test]
fn every_element_of_one_record_is_checked() {
    let wrong = One {
        a: vec![None, Some(scale_4())],
    };
    refuses_after(&[("a", "Array(Nullable(Decimal(18, 2)))")], &[], &wrong);
    let wrong = One {
        a: vec![vec![], vec![scale_4()]],
    };
    refuses_after(&[("a", "Array(Array(Decimal(18, 2)))")], &[], &wrong);
}

/// One column settling leaves the other open.
#[test]
fn columns_that_fill_on_different_records_are_each_checked() {
    let cols = [("a", "Nullable(UInt8)"), ("b", SCALE_2)];
    let rows = [
        Two { a: None, b: None },
        Two {
            a: Some(1u8),
            b: None,
        },
    ];
    let wrong = Two {
        a: Some(1),
        b: Some(scale_4()),
    };
    refuses_after(&cols, &rows, &wrong);
}

#[test]
fn fields_of_one_element_that_fill_on_different_records_are_each_checked() {
    let cols = [(
        "a",
        "Array(Tuple(a Nullable(UInt8), b Nullable(Decimal(18, 2))))",
    )];
    let row = |a: Option<u8>, b| One {
        a: vec![Two { a, b }],
    };
    let rows = [row(None, None), row(Some(1), None)];
    refuses_after(&cols, &rows, &row(None, Some(scale_4())));
}

#[test]
fn an_empty_container_of_options_is_accepted() {
    let cols = [("a", "Array(Nullable(UInt32))")];
    accepts(
        &cols,
        &[
            One { a: vec![] },
            One {
                a: vec![None, Some(1u32)],
            },
        ],
    );

    let cols = [("a", "Map(String, Nullable(UInt32))")];
    let filled = BTreeMap::from([("k".to_owned(), Some(1u32))]);
    accepts(&cols, &[One { a: BTreeMap::new() }, One { a: filled }]);
}

#[test]
fn an_enum_variant_needs_a_type_the_parser_does_not_know() {
    #[derive(Clone, Serialize)]
    enum Value {
        Number(u32),
    }
    let row = One {
        a: Value::Number(1),
    };
    let err = encode(&mut row_binary(&[("a", "UInt32")]), row.clone()).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("(enum variant)"), "{err}");
    encode(&mut row_binary(&[("a", "Variant(String, UInt32)")]), row).unwrap();
}

/// The record a helper fails on is that record's own error, the first
/// included, and the next record is checked in its place.
#[test]
fn a_helper_error_on_the_first_record_leaves_the_check_to_the_next() {
    let cols = [("a", "Date"), ("b", "Decimal(18, 2)")];
    let mut enc = row_binary(&cols);
    let row = |a| Two {
        a: Helper(a),
        b: scale_4(),
    };
    let err = encode(&mut enc, row(Err(()))).unwrap_err();
    assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    let err = encode(&mut enc, row(Ok(1))).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
}

/// The mismatch wins over the error of a later field: skipping the record
/// would leave the mismatch recorded and never compared.
#[test]
fn a_mismatch_before_a_helper_error_is_fatal() {
    let cols = [("a", SCALE_2), ("b", "Nullable(Date)")];
    let wrong = Two {
        a: Some(scale_4()),
        b: Some(Helper(Err(()))),
    };
    refuses_after(&cols, &[Two { a: None, b: None }], &wrong);
}

/// A tuple cut off by an error is recorded afresh, not as a shorter tuple.
#[test]
fn a_helper_error_inside_a_tuple_does_not_shorten_it() {
    let row = |v| One {
        a: Some((1u8, Helper(v), 2u8)),
    };
    let mut enc = row_binary(&[("a", "Nullable(Tuple(UInt8, UInt16, UInt8))")]);
    encode(&mut enc, One { a: None }).unwrap();
    let err = encode(&mut enc, row(Err(()))).unwrap_err();
    assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    encode(&mut enc, row(Ok(2))).unwrap();
}

#[test]
fn a_nested_option_on_a_later_record_is_that_records_error() {
    let mut enc = row_binary(&[("a", "Array(Nullable(UInt8))")]);
    encode(&mut enc, One { a: vec![] }).unwrap();
    let nested = |v: Option<Option<u8>>| One { a: vec![v] };
    let err = encode(&mut enc, nested(Some(None))).unwrap_err();
    assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    encode(&mut enc, nested(None)).unwrap();
}

#[test]
fn an_unsupported_type_on_a_later_record_is_that_records_error() {
    let mut enc = row_binary(&[("a", "Nullable(String)")]);
    encode(&mut enc, One { a: None }).unwrap();
    let err = encode(&mut enc, One { a: Some('x') }).unwrap_err();
    assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    encode(&mut enc, One { a: None }).unwrap();
}

/// A refused row leaves no part of itself in the block.
#[test]
fn rows_before_a_refused_one_still_make_a_native_block() {
    let cols = [("a", "UInt8"), ("b", SCALE_2)];
    let row = |a: u8, b| Two { a, b };
    let block = |refused| {
        let mut enc = native(&cols);
        encode(&mut enc, row(1, None)).unwrap();
        encode(&mut enc, row(2, None)).unwrap();
        if refused {
            encode(&mut enc, row(3, Some(scale_4()))).unwrap_err();
        }
        let mut buf = BytesMut::new();
        enc.finish_chunk(&mut buf).expect("the block is whole");
        buf
    };
    assert_eq!(block(true), block(false));
}

/// A `Serialize` impl that varies its field count is a mistake the check
/// cannot see after the first record; it must not panic on one.
#[test]
fn a_later_row_of_another_length_does_not_panic() {
    #[derive(Clone)]
    struct Varies(bool);
    impl Serialize for Varies {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let mut row = s.serialize_struct("Varies", 1 + usize::from(self.0))?;
            row.serialize_field("b", &None::<u8>)?;
            if self.0 {
                row.serialize_field("c", &Some(1u8))?;
            }
            row.end()
        }
    }
    let mut enc = row_binary(&[("b", "Nullable(UInt8)")]);
    encode(&mut enc, Varies(false)).unwrap();
    encode(&mut enc, Varies(true)).unwrap();
}

/// A tuple row has no field names to compare, so Native takes it unchecked
/// and RowBinary refuses it.
#[test]
fn a_tuple_row_is_checked_by_neither_format() {
    let cols = [("a", "UInt8"), ("b", "UInt8")];
    let mut enc = native(&cols);
    encode(&mut enc, (1u8, 2u8)).unwrap();
    encode(&mut enc, (3u8, 4u8)).unwrap();
    let err = encode(&mut row_binary(&cols), (1u8, 2u8)).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("got a tuple"), "{err}");
}

/// A row that parses `raw` while it is written, and so can fail between its two
/// fields, or after both when `raw` is `"late"`.
#[derive(Clone)]
struct Parses {
    a: Option<u8>,
    raw: &'static str,
}

impl Serialize for Parses {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut row = s.serialize_struct("Parses", 2)?;
        row.serialize_field("a", &self.a)?;
        let late = self.raw == "late";
        let b = if late { Ok(1) } else { self.raw.parse() };
        row.serialize_field("b", &Decimal64::<4>(b.map_err(S::Error::custom)?))?;
        let row = row.end()?;
        if late {
            return Err(S::Error::custom("too late"));
        }
        Ok(row)
    }
}

/// A first record that fails between two fields, or after the last one, leaves
/// the whole check to the next record.
#[test]
fn a_first_record_that_fails_outside_a_field_leaves_nothing_behind() {
    for raw in ["x", "late"] {
        let bad = Parses { a: None, raw };
        let good = |a| Parses { a, raw: "1" };

        let mut enc = row_binary(&[("a", "Nullable(UInt8)"), ("b", "Decimal(18, 2)")]);
        let err = encode(&mut enc, bad.clone()).unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{raw}: {err}");
        let err = encode(&mut enc, good(None)).expect_err("the scale is wrong");
        assert_eq!(err.class(), ErrorClass::Fatal, "{raw}: {err}");

        let mut enc = row_binary(&[("a", "Nullable(UInt8)"), ("b", "Decimal(18, 4)")]);
        encode(&mut enc, bad).unwrap_err();
        encode(&mut enc, good(None)).expect("the row matches");
        encode(&mut enc, good(Some(1))).expect("the row matches");
    }
}

/// The same inside a column that a later record is the first to fill.
#[test]
fn a_struct_that_fails_between_fields_where_it_first_appears_is_not_a_mismatch() {
    let row = |raw| One {
        a: vec![Parses { a: Some(1), raw }],
    };
    let ty = "Array(Tuple(a Nullable(UInt8), b Decimal(18, 4)))";
    let mut enc = row_binary(&[("a", ty)]);
    encode(&mut enc, One { a: vec![] }).unwrap();
    let err = encode(&mut enc, row("x")).unwrap_err();
    assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    encode(&mut enc, row("1")).expect("the row matches");
}

/// An `Option` is refused for a type the parser does not know, so an empty
/// array of one keeps the check open.
#[test]
fn an_option_for_an_unknown_type_is_refused_when_it_first_appears() {
    let mut enc = row_binary(&[("a", "Array(SomeFutureType)")]);
    encode(&mut enc, One { a: vec![] }).unwrap();
    let err = encode(
        &mut enc,
        One {
            a: vec![Some(1u16)],
        },
    )
    .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
}

/// Whether the check is over after `rows`, which all pass.
#[track_caller]
fn settled<T: Serialize>(ty: &str, rows: &[T]) -> bool {
    let schema = RowSchema::from_columns(Wire::RowBinary, "`t`", &[("a", ty)]);
    let mut check = RowCheck::new(true);
    for a in rows {
        check.check(&schema, &One { a }).expect("the row passes");
    }
    check.done
}

/// The check ends once every part has been seen. Any value ends it for a type
/// the parser does not know.
#[test]
fn the_check_ends_when_nothing_is_left_to_see() {
    type Pairs = BTreeMap<u8, Option<u8>>;
    let none: Option<u8> = None;

    assert!(settled("UInt8", &[1u8]));
    assert!(!settled("Nullable(UInt8)", &[none]));
    assert!(settled("Nullable(UInt8)", &[none, Some(1)]));
    assert!(!settled("LowCardinality(Nullable(UInt8))", &[none]));
    assert!(!settled("Array(Nullable(UInt8))", &[vec![none]]));
    assert!(settled("Array(Nullable(UInt8))", &[vec![none, Some(1)]]));
    assert!(!settled("Ring", &[Vec::<(f64, f64)>::new()]));
    assert!(settled("Ring", &[vec![(1.0f64, 1.0f64)]]));

    let map = "Map(UInt8, Nullable(UInt8))";
    assert!(!settled(map, &[Pairs::new()]));
    assert!(!settled(map, &[Pairs::from([(1, None)])]));
    assert!(settled(map, &[Pairs::from([(1, Some(1))])]));

    let pair = "Tuple(Nullable(UInt8), Nullable(UInt8))";
    assert!(!settled(pair, &[(Some(1u8), none)]));
    assert!(!settled(pair, &[(none, Some(1u8))]));
    assert!(settled(pair, &[(Some(1u8), none), (none, Some(1u8))]));

    assert!(!settled("Nullable(SomeFutureType(1))", &[none]));
    assert!(settled("Nullable(SomeFutureType(1))", &[none, Some(1)]));
    assert!(!settled("Array(SomeFutureType)", &[Vec::<u8>::new()]));
    assert!(settled("Array(SomeFutureType)", &[vec![Vec::<u8>::new()]]));
}

/// A newtype is as open as what it holds, and one of this crate's wrappers is
/// checked by its name.
#[test]
fn a_newtype_stays_open_until_its_inside_is_seen() {
    #[derive(Serialize)]
    struct Mine(Vec<u8>);
    assert!(!settled("Array(UInt8)", &[Mine(vec![])]));
    assert!(settled("Array(UInt8)", &[Mine(vec![]), Mine(vec![1])]));
    assert!(settled("Decimal(18, 4)", &[scale_4()]));
}

#[derive(Clone, Serialize)]
struct Id(u8);

#[derive(Clone, Serialize)]
struct Half(u64);

#[derive(Clone, Serialize)]
struct Score(Option<u8>);

#[derive(Clone, Serialize)]
struct Taken(Option<DateTime64Millis>);

/// The chunk `enc` writes for `row` alone.
#[track_caller]
fn written<T: Serialize + Send + 'static>(mut enc: Encoder<T>, row: T) -> BytesMut {
    let mut buf = BytesMut::new();
    enc.encode(&record(row), &mut buf)
        .unwrap_or_else(|e| panic!("{enc:?}: {e}"));
    enc.finish_chunk(&mut buf).expect("the chunk is whole");
    buf
}

/// In both formats, a column of type `ty` takes `wrapped` and writes the bytes
/// that it writes for `plain`.
#[track_caller]
fn writes_as<W, P>(ty: &str, wrapped: W, plain: P)
where
    W: Serialize + Send + Clone + 'static,
    P: Serialize + Send + Clone + 'static,
{
    let cols = [("a", ty)];
    for (mine, theirs) in both(&cols).into_iter().zip(both(&cols)) {
        let want = written(theirs, One { a: plain.clone() });
        assert_eq!(written(mine, One { a: wrapped.clone() }), want, "{ty}");
    }
}

/// `value` is a fatal mismatch for a column of type `ty`.
#[track_caller]
fn refuses<T: Serialize + Send + Clone + 'static>(ty: &str, value: T) {
    refuses_after(&[("a", ty)], &[], &One { a: value });
}

#[test]
fn a_newtype_around_an_option_is_written_as_the_option() {
    #[derive(Clone, Serialize)]
    struct Outer(Score);
    #[derive(Clone, Serialize)]
    struct Label(Option<String>);
    for v in [None, Some(7)] {
        writes_as("Nullable(UInt8)", Score(v), v);
        writes_as("Nullable(UInt8)", Outer(Score(v)), v);
        writes_as("Array(Nullable(UInt8))", vec![Score(v)], vec![v]);
        writes_as(
            "Map(String, Nullable(UInt8))",
            BTreeMap::from([("k".to_owned(), Score(v))]),
            BTreeMap::from([("k".to_owned(), v)]),
        );
        writes_as("Tuple(UInt8, Nullable(UInt8))", (1u8, Score(v)), (1u8, v));
        writes_as(
            "SimpleAggregateFunction(anyLast, Nullable(UInt8))",
            Score(v),
            v,
        );
    }
    for v in [None, Some("x".to_owned())] {
        writes_as("LowCardinality(Nullable(String))", Label(v.clone()), v);
    }
    for v in [None, Some(DateTime64Millis(1))] {
        writes_as("Nullable(DateTime64(3))", Taken(v), v);
    }
}

/// What a newtype holds is still compared when a later record shows it, and a
/// wire wrapper in there keeps its scale.
#[test]
fn the_inside_of_a_newtype_around_an_option_is_checked_on_its_first_value() {
    refuses_after(
        &[("a", "Nullable(DateTime64(6))")],
        &[One { a: Taken(None) }],
        &One {
            a: Taken(Some(DateTime64Millis(1))),
        },
    );
}

#[test]
fn a_newtype_does_not_hide_whether_it_holds_an_option() {
    refuses("Nullable(UInt8)", Id(7));
    refuses("Nullable(DateTime64(3))", DateTime64Millis(1));
    refuses("UInt8", Score(Some(7)));
    refuses("Nullable(UInt8)", Some(Score(Some(7))));
}

/// Native lays out no type the parser does not know, so only `rowbinary` can
/// meet one.
#[test]
fn a_newtype_around_an_option_is_refused_for_a_type_the_parser_does_not_know() {
    #[track_caller]
    fn refused<T: Serialize + Send + 'static>(ty: &str, a: T) {
        let err = encode(&mut row_binary(&[("a", ty)]), One { a }).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(err.reason().contains("is not compatible with"), "{err}");
    }
    refused("SomeFutureType(1)", Score(Some(7)));
    refused("Nullable(SomeFutureType(1))", Some(Score(Some(7))));
}

#[test]
fn newtype_elements_of_a_fixed_width_value_are_written_as_what_they_hold() {
    fn ids<const N: usize>() -> [Id; N] {
        std::array::from_fn(|i| Id(i as u8))
    }
    fn bytes<const N: usize>() -> [u8; N] {
        std::array::from_fn(|i| i as u8)
    }
    writes_as("FixedString(2)", ids::<2>(), bytes::<2>());
    writes_as("IPv6", ids::<16>(), bytes::<16>());
    for ty in ["Int256", "UInt256"] {
        writes_as(ty, ids::<32>(), bytes::<32>());
    }
    writes_as("UUID", (Half(1), Half(2)), (1u64, 2u64));
    refuses("FixedString(2)", (Half(1), Half(2)));
}

/// While one column stays empty, only the unsettled ones are visited, inside
/// a struct as well.
#[test]
fn a_settled_field_is_not_visited_again() {
    use std::cell::Cell;
    struct Counted<'a>(&'a Cell<u32>);
    impl Serialize for Counted<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            s.serialize_u8(1)
        }
    }
    let visits = Cell::new(0);
    let schema = RowSchema::from_columns(
        Wire::Native,
        "`t`",
        &[
            ("a", "UInt8"),
            ("b", "Array(Tuple(a UInt8, b Nullable(UInt8)))"),
        ],
    );
    let mut check = RowCheck::new(true);
    for _ in 0..3 {
        let row = Two {
            a: Counted(&visits),
            b: vec![Two {
                a: Counted(&visits),
                b: None::<u8>,
            }],
        };
        check.check(&schema, &row).unwrap();
    }
    assert!(!check.done);
    assert_eq!(visits.get(), 2, "each settled field is visited once");
}

/// A newtype around a whole row.
#[derive(Clone, Serialize)]
struct Wrapped<T>(T);

#[test]
fn a_newtype_around_a_row_is_written_as_the_row() {
    let cols = [("a", "UInt8"), ("b", "Nullable(UInt8)")];
    let row = Two {
        a: 1u8,
        b: Some(2u8),
    };
    let plain = both(&cols).map(|enc| written(enc, row.clone()));
    let once = both(&cols).map(|enc| written(enc, Wrapped(row.clone())));
    let twice = both(&cols).map(|enc| written(enc, Wrapped(Wrapped(row.clone()))));
    assert_eq!(once, plain);
    assert_eq!(twice, plain);
}

/// `enc` has one column, `b`, and refuses a wrapped row with the field `a`.
#[track_caller]
fn refuses_the_name(mut enc: Encoder<Wrapped<One<u8>>>) {
    for _ in 0..2 {
        let err = encode(&mut enc, Wrapped(One { a: 1 })).expect_err("the name is wrong");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let names = "struct field `a` vs declared column `b`";
        assert!(err.reason().contains(names), "{err}");
    }
}

#[test]
fn native_compares_the_names_in_a_newtype_around_a_row() {
    refuses_the_name(native(&[("b", "UInt8")]));
}

#[test]
fn rowbinary_compares_the_names_in_a_newtype_around_a_row() {
    refuses_the_name(row_binary(&[("b", "UInt8")]));
}

#[test]
fn a_newtype_around_a_row_is_checked_on_later_records() {
    refuses_after(
        &[("a", SCALE_2)],
        &[Wrapped(One { a: None })],
        &Wrapped(One { a: Some(scale_4()) }),
    );
}

/// The newtype adds no field names to a tuple.
#[test]
fn a_newtype_around_a_tuple_row_is_checked_by_neither_format() {
    let cols = [("a", "UInt8"), ("b", "UInt8")];
    encode(&mut native(&cols), Wrapped((1u8, 2u8))).unwrap();
    let err = encode(&mut row_binary(&cols), Wrapped((1u8, 2u8))).unwrap_err();
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert!(err.reason().contains("got a tuple"), "{err}");
}

/// The name of a wire wrapper says which columns a field fits. It says nothing
/// about a row.
#[test]
fn a_row_newtype_named_like_a_wire_wrapper_is_looked_through() {
    #[derive(Clone, Serialize)]
    struct Int256(One<u8>);
    let row = Int256(One { a: 1 });
    for mut enc in both(&[("a", "UInt8")]) {
        encode(&mut enc, row.clone()).unwrap_or_else(|e| panic!("{enc:?}: {e}"));
    }
    for mut enc in both(&[("b", "UInt8")]) {
        let err = encode(&mut enc, row.clone()).expect_err("the name is wrong");
        assert_eq!(err.class(), ErrorClass::Fatal, "{enc:?}: {err}");
    }
}
