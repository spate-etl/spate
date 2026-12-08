//! Byte-unit tests for the Native encoder: hand-computed block bytes for
//! each mechanism (header, fixed-width, String, Nullable null-map, Array
//! offsets, LowCardinality dictionary). These run without Docker; the
//! server round-trip (`tests/container.rs`) is the ground-truth oracle.

use super::{ClickHouseNativeEncoder, NativeSchema};
use crate::schema::typeparse;
use serde::Serialize;
use spate_core::deser::Owned;
use std::sync::Arc;

fn schema(cols: &[(&str, &str)]) -> Arc<NativeSchema> {
    NativeSchema::from_columns(cols).expect("schema builds")
}

fn block<R: Serialize>(cols: &[(&str, &str)], rows: &[R]) -> Vec<u8> {
    ClickHouseNativeEncoder::<()>::block_of(schema(cols), rows).expect("encode")
}

/// `[VarUInt cols][VarUInt rows]` then per column `[name][type]`.
fn header(cols: u64, rows: u64) -> Vec<u8> {
    vec![cols as u8, rows as u8]
}

/// A value that serializes through `serialize_bytes`.
struct Raw(&'static [u8]);

impl Serialize for Raw {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(self.0)
    }
}

fn string_bytes(s: &str) -> Vec<u8> {
    let mut v = vec![s.len() as u8];
    v.extend_from_slice(s.as_bytes());
    v
}

#[test]
fn single_uint64_column_two_rows() {
    #[derive(Serialize)]
    struct R {
        x: u64,
    }
    let got = block(&[("x", "UInt64")], &[R { x: 1 }, R { x: 2 }]);

    let mut want = header(1, 2);
    want.extend(string_bytes("x")); // name
    want.extend(string_bytes("UInt64")); // type
    want.extend_from_slice(&1u64.to_le_bytes());
    want.extend_from_slice(&2u64.to_le_bytes());
    assert_eq!(got, want);
}

#[test]
fn nullable_string_writes_nullmap_then_dense_values() {
    #[derive(Serialize)]
    struct R {
        s: Option<String>,
    }
    let got = block(
        &[("s", "Nullable(String)")],
        &[
            R {
                s: Some("ab".into()),
            },
            R { s: None },
        ],
    );

    let mut want = header(1, 2);
    want.extend(string_bytes("s"));
    want.extend(string_bytes("Nullable(String)"));
    // null-map: present, NULL.
    want.extend_from_slice(&[0, 1]);
    // dense value stream: "ab", then the empty-string placeholder at NULL.
    want.extend(string_bytes("ab"));
    want.extend(string_bytes(""));
    assert_eq!(got, want);
}

#[test]
fn array_uint32_writes_cumulative_u64_offsets_then_flattened() {
    #[derive(Serialize)]
    struct R {
        a: Vec<u32>,
    }
    let got = block(
        &[("a", "Array(UInt32)")],
        &[R { a: vec![7, 8] }, R { a: vec![] }, R { a: vec![9] }],
    );

    let mut want = header(1, 3);
    want.extend(string_bytes("a"));
    want.extend(string_bytes("Array(UInt32)"));
    // cumulative end offsets: 2, 2, 3.
    want.extend_from_slice(&2u64.to_le_bytes());
    want.extend_from_slice(&2u64.to_le_bytes());
    want.extend_from_slice(&3u64.to_le_bytes());
    // flattened values.
    want.extend_from_slice(&7u32.to_le_bytes());
    want.extend_from_slice(&8u32.to_le_bytes());
    want.extend_from_slice(&9u32.to_le_bytes());
    assert_eq!(got, want);
}

/// A byte value into a `String` column is written as a string.
#[test]
fn bytes_into_a_string_column_write_as_a_string() {
    let got = block(&[("s", "String")], &[(Raw(b"ab"),)]);

    let mut want = header(1, 1);
    want.extend(string_bytes("s"));
    want.extend(string_bytes("String"));
    want.extend(string_bytes("ab"));
    assert_eq!(got, want);
}

#[test]
fn lowcardinality_string_dictionary_and_keys() {
    #[derive(Serialize)]
    struct R {
        c: String,
    }
    let got = block(
        &[("c", "LowCardinality(String)")],
        &[
            R { c: "a".into() },
            R { c: "b".into() },
            R { c: "a".into() },
        ],
    );

    let mut want = header(1, 3);
    want.extend(string_bytes("c"));
    want.extend(string_bytes("LowCardinality(String)"));
    // prefix: serialization version = 1 (Int64 LE).
    want.extend_from_slice(&1i64.to_le_bytes());
    // metadata: HasAdditionalKeys | NeedUpdateDictionary | UInt8 keys.
    want.extend_from_slice(&0x600u64.to_le_bytes());
    // dict_size: reserved "" + "a" + "b" = 3.
    want.extend_from_slice(&3u64.to_le_bytes());
    // dict entries.
    want.extend(string_bytes("")); // slot 0 (default)
    want.extend(string_bytes("a")); // slot 1
    want.extend(string_bytes("b")); // slot 2
    // keys_count then u8 keys.
    want.extend_from_slice(&3u64.to_le_bytes());
    want.extend_from_slice(&[1, 2, 1]);
    assert_eq!(got, want);
}

#[test]
fn lowcardinality_nullable_uses_key_zero_for_null() {
    #[derive(Serialize)]
    struct R {
        c: Option<String>,
    }
    let got = block(
        &[("c", "LowCardinality(Nullable(String))")],
        &[
            R {
                c: Some("x".into()),
            },
            R { c: None },
        ],
    );

    let mut want = header(1, 2);
    want.extend(string_bytes("c"));
    want.extend(string_bytes("LowCardinality(Nullable(String))"));
    want.extend_from_slice(&1i64.to_le_bytes()); // version
    want.extend_from_slice(&0x600u64.to_le_bytes()); // metadata
    // dict_size: reserved [0]=NULL, [1]=default, plus "x" = 3.
    want.extend_from_slice(&3u64.to_le_bytes());
    want.extend(string_bytes("")); // slot 0 NULL placeholder
    want.extend(string_bytes("")); // slot 1 default
    want.extend(string_bytes("x")); // slot 2
    want.extend_from_slice(&2u64.to_le_bytes()); // keys_count
    // "x" -> key 2, NULL -> key 0.
    want.extend_from_slice(&[2, 0]);
    assert_eq!(got, want);
}

/// An empty string takes the reserved default slot, 0 or 1 by nullability,
/// and adds no dictionary entry.
#[test]
fn lowcardinality_empty_string_takes_the_reserved_default_slot() {
    #[derive(Serialize)]
    struct R {
        c: String,
        n: Option<String>,
    }
    let got = block(
        &[
            ("c", "LowCardinality(String)"),
            ("n", "LowCardinality(Nullable(String))"),
        ],
        &[
            R {
                c: String::new(),
                n: Some(String::new()),
            },
            R {
                c: "a".into(),
                n: None,
            },
            R {
                c: String::new(),
                n: Some("x".into()),
            },
        ],
    );

    let mut want = header(2, 3);
    want.extend(string_bytes("c"));
    want.extend(string_bytes("LowCardinality(String)"));
    want.extend_from_slice(&1i64.to_le_bytes()); // version
    want.extend_from_slice(&0x600u64.to_le_bytes()); // metadata
    // dict_size: reserved "" + "a" = 2.
    want.extend_from_slice(&2u64.to_le_bytes());
    want.extend(string_bytes(""));
    want.extend(string_bytes("a"));
    want.extend_from_slice(&3u64.to_le_bytes()); // keys_count
    want.extend_from_slice(&[0, 1, 0]);

    want.extend(string_bytes("n"));
    want.extend(string_bytes("LowCardinality(Nullable(String))"));
    want.extend_from_slice(&1i64.to_le_bytes()); // version
    want.extend_from_slice(&0x600u64.to_le_bytes()); // metadata
    // dict_size: reserved NULL and default, plus "x" = 3.
    want.extend_from_slice(&3u64.to_le_bytes());
    want.extend(string_bytes(""));
    want.extend(string_bytes(""));
    want.extend(string_bytes("x"));
    want.extend_from_slice(&3u64.to_le_bytes()); // keys_count
    want.extend_from_slice(&[1, 0, 2]);
    assert_eq!(got, want);
}

#[test]
fn multi_column_row_interleaves_into_separate_column_streams() {
    #[derive(Serialize)]
    struct R {
        id: u32,
        name: String,
    }
    let got = block(
        &[("id", "UInt32"), ("name", "String")],
        &[
            R {
                id: 1,
                name: "a".into(),
            },
            R {
                id: 2,
                name: "bb".into(),
            },
        ],
    );

    let mut want = header(2, 2);
    // Column 0: all ids together.
    want.extend(string_bytes("id"));
    want.extend(string_bytes("UInt32"));
    want.extend_from_slice(&1u32.to_le_bytes());
    want.extend_from_slice(&2u32.to_le_bytes());
    // Column 1: all names together.
    want.extend(string_bytes("name"));
    want.extend(string_bytes("String"));
    want.extend(string_bytes("a"));
    want.extend(string_bytes("bb"));
    assert_eq!(got, want);
}

#[cfg(feature = "uuid")]
#[test]
fn uuid_is_two_le_u64_halves() {
    #[derive(Serialize)]
    struct R {
        #[serde(with = "crate::serde::uuid")]
        id: uuid::Uuid,
    }
    let id = uuid::Uuid::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);
    let got = block(&[("id", "UUID")], &[R { id }]);

    let (hi, lo) = id.as_u64_pair();
    let mut want = header(1, 1);
    want.extend(string_bytes("id"));
    want.extend(string_bytes("UUID"));
    want.extend_from_slice(&hi.to_le_bytes());
    want.extend_from_slice(&lo.to_le_bytes());
    assert_eq!(got, want);
}

#[test]
fn ipv6_is_sixteen_network_order_octets() {
    #[derive(Serialize)]
    struct R {
        ip: std::net::Ipv6Addr,
    }
    let ip = std::net::Ipv6Addr::LOCALHOST; // ::1
    let got = block(&[("ip", "IPv6")], &[R { ip }]);

    let mut want = header(1, 1);
    want.extend(string_bytes("ip"));
    want.extend(string_bytes("IPv6"));
    want.extend_from_slice(&ip.octets());
    assert_eq!(got, want);
}

#[test]
fn decimal_writes_the_backing_le_integer() {
    use crate::types::Decimal64;
    #[derive(Serialize)]
    struct R {
        d: Decimal64<4>,
    }
    let got = block(
        &[("d", "Decimal(18, 4)")],
        &[R {
            d: Decimal64(-15_000),
        }],
    );

    let mut want = header(1, 1);
    want.extend(string_bytes("d"));
    want.extend(string_bytes("Decimal(18, 4)"));
    want.extend_from_slice(&(-15_000i64).to_le_bytes());
    assert_eq!(got, want);
}

#[test]
fn map_writes_offsets_then_separate_key_and_value_streams() {
    #[derive(Serialize)]
    struct R {
        m: std::collections::BTreeMap<String, u32>,
    }
    let mut m = std::collections::BTreeMap::new();
    m.insert("a".to_string(), 10u32);
    m.insert("b".to_string(), 20u32);
    let got = block(&[("m", "Map(String, UInt32)")], &[R { m }]);

    let mut want = header(1, 1);
    want.extend(string_bytes("m"));
    want.extend(string_bytes("Map(String, UInt32)"));
    // offsets: 2 pairs after row 0.
    want.extend_from_slice(&2u64.to_le_bytes());
    // keys stream (BTreeMap orders a,b), then values stream.
    want.extend(string_bytes("a"));
    want.extend(string_bytes("b"));
    want.extend_from_slice(&10u32.to_le_bytes());
    want.extend_from_slice(&20u32.to_le_bytes());
    assert_eq!(got, want);
}

#[test]
fn tuple_point_writes_one_stream_per_element() {
    #[derive(Serialize)]
    struct R {
        p: (f64, f64),
    }
    let got = block(
        &[("p", "Point")],
        &[R { p: (1.0, 2.0) }, R { p: (3.0, 4.0) }],
    );

    let mut want = header(1, 2);
    want.extend(string_bytes("p"));
    want.extend(string_bytes("Point"));
    // element 0 stream (all x), then element 1 stream (all y).
    want.extend_from_slice(&1.0f64.to_le_bytes());
    want.extend_from_slice(&3.0f64.to_le_bytes());
    want.extend_from_slice(&2.0f64.to_le_bytes());
    want.extend_from_slice(&4.0f64.to_le_bytes());
    assert_eq!(got, want);
}

#[test]
fn array_of_lowcardinality_puts_dictionary_prefix_before_offsets() {
    #[derive(Serialize)]
    struct R {
        tags: Vec<String>,
    }
    let got = block(
        &[("tags", "Array(LowCardinality(String))")],
        &[R {
            tags: vec!["a".into(), "b".into()],
        }],
    );

    // The composite prefix-ordering rule: the inner LowCardinality state
    // prefix (Int64 = 1) must precede the array's cumulative offsets. Exact
    // dictionary bytes are validated against a live server; here we pin the
    // ordering that is the trickiest correctness point.
    let head = 2 + string_bytes("tags").len() + string_bytes("Array(LowCardinality(String))").len();
    assert_eq!(
        &got[head..head + 8],
        &1i64.to_le_bytes(),
        "LowCardinality version prefix must come before the array offsets"
    );
    assert_eq!(
        &got[head + 8..head + 16],
        &2u64.to_le_bytes(),
        "array offset (2 elements) follows the LC prefix"
    );
}

// These tests hold the Native column of the matrix in
// docs/user-guide/04-connectors/sinks/clickhouse/column-types.mdx. A type
// moving between them is a page edit as well as a code change.

#[test]
fn documented_supported_column_types_build() {
    for ty in [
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
        "FixedString(4)",
        "Date",
        "Date32",
        "DateTime",
        "DateTime('UTC')",
        "DateTime64(3, 'UTC')",
        "Decimal(9, 2)",
        "Decimal(18, 4)",
        "Decimal(38, 0)",
        "Decimal32(2)",
        "Decimal64(4)",
        "Decimal128(10)",
        "Enum8('lo' = -1)",
        "Enum16('big' = 300)",
        "UUID",
        "IPv4",
        "IPv6",
        "Nullable(Float64)",
        "Array(Nullable(String))",
        "Tuple(String, UInt32)",
        "Map(LowCardinality(String), UInt64)",
        "LowCardinality(String)",
        "LowCardinality(Nullable(String))",
        "SimpleAggregateFunction(sum, UInt64)",
        "SimpleAggregateFunction(anyLast, LowCardinality(String))",
        "SimpleAggregateFunction(sumMap, Map(String, UInt64))",
        "SimpleAggregateFunction(max, Nullable(DateTime))",
        "Point",
        "Ring",
        "LineString",
        "Polygon",
        "MultiLineString",
        "MultiPolygon",
    ] {
        assert!(
            NativeSchema::from_columns(&[("c", ty)]).is_ok(),
            "`{ty}` is documented as supported by the Native encoder"
        );
    }
}

#[test]
fn documented_unsupported_column_types_are_rejected_at_build() {
    for ty in [
        "Variant(Int64, String)",
        "Dynamic",
        "JSON",
        "Time",
        "Time64(3)",
        "Decimal(39, 0)",
        "Decimal(40, 2)",
        "Decimal256(2)",
        "Nested(a UInt32, b String)",
        "AggregateFunction(sum, UInt64)",
        "SimpleAggregateFunction(anyLast, Time64(3))",
        "LowCardinality(UInt64)",
        "LowCardinality(Nullable(UInt64))",
        "SomeTypeClickHouseHasNotShippedYet",
    ] {
        let err = NativeSchema::from_columns(&[("c", ty)])
            .err()
            .unwrap_or_else(|| panic!("`{ty}` is documented as rejected by the Native encoder"));
        let msg = err.to_string();
        assert!(
            msg.contains("`c`") && msg.contains("not supported by the Native encoder"),
            "rejecting `{ty}` names the column and the encoder: {msg}"
        );
    }
}

/// A type the Native encoder refuses is shown cut to
/// [`SHOWN_TYPE`](crate::schema::SHOWN_TYPE) characters with `…`, since the
/// server sent it and it has no length limit of its own: one it cannot parse,
/// a name it does not know, and an inner type `LowCardinality` cannot hold.
#[test]
fn a_long_refused_type_is_shown_cut() {
    let long = "X".repeat(400);
    let uncut = "X".repeat(crate::schema::SHOWN_TYPE + 1);
    for ty in [
        format!("Array({long}"),
        long.clone(),
        format!("LowCardinality({long})"),
    ] {
        let err =
            NativeSchema::from_columns(&[("c", ty.as_str())]).expect_err("the type is refused");
        let super::NativeError::UnsupportedColumn { ch_type, .. } = err else {
            panic!("expected UnsupportedColumn, got {err:?}");
        };
        assert!(ch_type.contains("X…"), "{ty}: {ch_type}");
        assert!(!ch_type.contains(&uncut), "{ty}: {ch_type}");
    }
}

/// A row that serializes as anything but a struct, tuple or sequence, a
/// flattened struct's map included, is refused as `NotARow`.
#[test]
fn a_row_that_is_not_a_struct_or_tuple_is_refused() {
    #[derive(Serialize)]
    struct Unit;
    #[derive(Serialize)]
    enum Variant {
        Unit,
        Newtype(u32),
        Tuple(u32, u32),
        Struct { id: u32 },
    }
    fn refused<R: Serialize>(row: R) {
        let err = ClickHouseNativeEncoder::<()>::block_of(schema(&[("id", "UInt32")]), &[row])
            .expect_err("a row that is not a struct or tuple");
        assert!(matches!(err, super::NativeError::NotARow), "{err:?}");
    }
    refused(true);
    refused(1i8);
    refused(1i16);
    refused(1i32);
    refused(1i64);
    refused(1i128);
    refused(1u8);
    refused(1u16);
    refused(1u32);
    refused(1u64);
    refused(1u128);
    refused(1f32);
    refused(1f64);
    refused('x');
    refused("x");
    refused(Raw(b"x"));
    refused(None::<u32>);
    refused(Some(1u32));
    refused(());
    refused(Unit);
    refused(Variant::Unit);
    refused(Variant::Newtype(1));
    refused(Variant::Tuple(1, 2));
    refused(Variant::Struct { id: 1 });
    // `#[serde(flatten)]` lowers a struct to a map.
    refused(std::collections::BTreeMap::from([("id", 1u32)]));
}

#[test]
fn zero_rows_produce_no_bytes() {
    #[derive(Serialize)]
    struct R {
        x: u64,
    }
    let got = block::<R>(&[("x", "UInt64")], &[]);
    assert!(got.is_empty(), "a zero-row chunk emits nothing");
}

// The `encode` path (not `block_of`) runs the first-record struct check:
// field names, order and type classes.
mod first_record_check {
    use super::*;
    use crate::schema::RowSchema;
    use crate::types::DateTime64Millis;
    use bytes::BytesMut;
    use spate_core::error::{ErrorClass, SinkError};
    use spate_core::sink::ChunkEncoder;
    use spate_test::record;

    /// A schema as `connect` builds it from a live table.
    fn full_schema(cols: &[(&str, &str)]) -> Arc<NativeSchema> {
        let expected = RowSchema {
            wire: crate::schema::Wire::Native,
            table: "`t`".into(),
            columns: cols
                .iter()
                .map(|(n, t)| ((*n).to_string(), typeparse::parse(t), (*t).to_string()))
                .collect(),
        };
        NativeSchema::from_row_schema(&expected).expect("schema builds")
    }

    fn fatal_reason(err: SinkError) -> String {
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        err.reason().to_owned()
    }

    /// A row that fails part-way through leaves its columns unequal, so the
    /// block is refused at `finish_chunk`. A tuple row reaches the column
    /// writers, as the first-record check cannot probe one.
    #[test]
    fn a_failed_row_poisons_the_block() {
        let mut enc = ClickHouseNativeEncoder::<Owned<(String,)>>::new(schema(&[("id", "UInt32")]));
        let mut buf = BytesMut::new();

        let err = enc
            .encode(&record(("not a number".to_owned(),)), &mut buf)
            .expect_err("a string for a UInt32 column");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(
            err.reason().starts_with("native encoding failed: "),
            "{err}"
        );

        let err = enc
            .finish_chunk(&mut buf)
            .expect_err("the block has unequal columns");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(
            err.reason(),
            "native block abandoned after a failed row",
            "{err}"
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn a_wrapper_scale_mismatch_is_rejected() {
        // The struct declares milli scale via the wire wrapper; the table
        // column is micro precision. Without this check every timestamp
        // would land ~1000x too small (1970-era); the raw Int64 layout
        // cannot notice.
        #[derive(Serialize)]
        struct R {
            ts: DateTime64Millis,
        }
        let mut enc =
            ClickHouseNativeEncoder::<Owned<R>>::new(full_schema(&[("ts", "DateTime64(6)")]));
        let err = enc
            .encode(
                &record(R {
                    ts: DateTime64Millis(1_700_000_000_000),
                }),
                &mut BytesMut::new(),
            )
            .expect_err("scale mismatch must be rejected at the first record");
        let reason = fatal_reason(err);
        assert!(
            reason.contains("DateTime64Millis") && reason.contains("DateTime64(6)"),
            "{reason}"
        );
    }

    #[test]
    fn a_matching_wrapper_scale_encodes_the_raw_int64() {
        #[derive(Serialize)]
        struct R {
            ts: DateTime64Millis,
        }
        let mut enc =
            ClickHouseNativeEncoder::<Owned<R>>::new(full_schema(&[("ts", "DateTime64(3)")]));
        let mut buf = BytesMut::new();
        enc.encode(
            &record(R {
                ts: DateTime64Millis(1_700_000_000_000),
            }),
            &mut buf,
        )
        .expect("matching scale encodes");
        enc.finish_chunk(&mut buf).expect("finish");
        // The wrapper is wire-transparent: the column data is the raw LE i64.
        assert!(
            buf.ends_with(&1_700_000_000_000i64.to_le_bytes()),
            "wrapper must encode as the raw little-endian Int64"
        );
    }

    #[test]
    fn a_class_incompatible_plain_field_is_rejected() {
        // Not just wrappers: the whole class matrix reaches the
        // Native path (a u64 field cannot feed an Int64 column).
        #[derive(Serialize)]
        struct R {
            n: u64,
        }
        let mut enc = ClickHouseNativeEncoder::<Owned<R>>::new(full_schema(&[("n", "Int64")]));
        let err = enc
            .encode(&record(R { n: 1 }), &mut BytesMut::new())
            .expect_err("class mismatch must be rejected");
        let reason = fatal_reason(err);
        assert!(reason.contains("not compatible"), "{reason}");
    }

    #[test]
    fn an_undeclared_scale_cannot_be_checked() {
        // A plain i64 declares no scale, so there is nothing to compare:
        // the docs tell users to declare intent through the wrappers.
        #[derive(Serialize)]
        struct R {
            ts: i64,
        }
        let mut enc =
            ClickHouseNativeEncoder::<Owned<R>>::new(full_schema(&[("ts", "DateTime64(6)")]));
        enc.encode(
            &record(R {
                ts: 1_700_000_000_000,
            }),
            &mut BytesMut::new(),
        )
        .expect("an undeclared scale is not checkable and must pass");
    }

    #[test]
    fn static_schemas_check_the_types_they_declare() {
        // `from_columns` has no fetched truth, so the check compares the row
        // against the type strings the caller wrote. Those are the strings the
        // block puts on the wire, so a disagreement here is one the server
        // would see.
        #[derive(Serialize)]
        struct R {
            ts: DateTime64Millis,
        }
        let mut enc = ClickHouseNativeEncoder::<Owned<R>>::new(schema(&[("ts", "DateTime64(6)")]));
        let err = enc
            .encode(
                &record(R {
                    ts: DateTime64Millis(1),
                }),
                &mut BytesMut::new(),
            )
            .expect_err("millis against a micros column");
        let reason = err.reason();
        assert_eq!(err.class(), ErrorClass::Fatal);
        assert!(reason.contains("DateTime64Millis"), "{reason}");

        let mut ok = ClickHouseNativeEncoder::<Owned<R>>::new(schema(&[("ts", "DateTime64(3)")]));
        ok.encode(
            &record(R {
                ts: DateTime64Millis(1),
            }),
            &mut BytesMut::new(),
        )
        .expect("the scale the wrapper declares");
    }

    #[test]
    fn rejects_a_same_type_field_column_swap() {
        // Struct declares b-then-a; columns are a-then-b (both UInt32). A
        // positional encoder without the name check would silently mis-column.
        #[derive(Serialize)]
        struct Swapped {
            b: u32,
            a: u32,
        }
        let mut enc = ClickHouseNativeEncoder::<Owned<Swapped>>::new(schema(&[
            ("a", "UInt32"),
            ("b", "UInt32"),
        ]));
        let err = enc
            .encode(&record(Swapped { b: 1, a: 2 }), &mut BytesMut::new())
            .expect_err("field-name swap must be rejected");
        let reason = err.reason();
        assert_eq!(err.class(), ErrorClass::Fatal);
        assert!(reason.contains("`b`") && reason.contains("`a`"), "{reason}");
    }

    #[test]
    fn accepts_matching_field_names_and_encodes() {
        #[derive(Serialize)]
        struct Ok2 {
            a: u32,
            b: u32,
        }
        let mut enc =
            ClickHouseNativeEncoder::<Owned<Ok2>>::new(schema(&[("a", "UInt32"), ("b", "UInt32")]));
        let mut buf = BytesMut::new();
        enc.encode(&record(Ok2 { a: 1, b: 2 }), &mut buf)
            .expect("matching names encode");
        enc.finish_chunk(&mut buf).expect("finish");
        assert!(!buf.is_empty(), "a matching row produces a block");
    }

    #[test]
    fn borrowed_rows_encode_identically_to_owned() {
        // A borrowed family produces the same block bytes as its owned
        // equivalent: the Native encoder only needs `Serialize` on the row.
        #[derive(Serialize)]
        struct RowOwned {
            id: u32,
            s: String,
        }
        #[derive(Serialize)]
        struct RowRef<'a> {
            id: u32,
            s: &'a str,
        }
        struct RowRefFam;
        impl spate_core::deser::RecFamily for RowRefFam {
            type Rec<'buf> = RowRef<'buf>;
        }
        let cols = &[("id", "UInt32"), ("s", "String")];

        let mut owned_enc = ClickHouseNativeEncoder::<Owned<RowOwned>>::new(schema(cols));
        let mut owned_buf = BytesMut::new();
        owned_enc
            .encode(
                &record(RowOwned {
                    id: 9,
                    s: "zero".into(),
                }),
                &mut owned_buf,
            )
            .expect("owned encodes");
        owned_enc.finish_chunk(&mut owned_buf).expect("finish");

        let text = String::from("zero");
        let mut ref_enc = ClickHouseNativeEncoder::<RowRefFam>::new(schema(cols));
        let mut ref_buf = BytesMut::new();
        ref_enc
            .encode(&record(RowRef { id: 9, s: &text }), &mut ref_buf)
            .expect("borrowed encodes");
        ref_enc.finish_chunk(&mut ref_buf).expect("finish");

        assert_eq!(owned_buf, ref_buf);
    }
}

// A LowCardinality column at its dictionary limit fails the row through
// either dispatch arm.
mod lowcard_limit {
    use super::super::column::ColumnWriter;
    use super::*;
    use bytes::BytesMut;
    use spate_core::error::ErrorClass;
    use spate_core::sink::ChunkEncoder;
    use spate_test::record;

    const REFUSED: &str = "native encoding failed: a LowCardinality column holds 2^32 \
                           distinct values in one block; lower chunk.target_bytes";

    /// An encoder over one `LowCardinality(String)` column whose dictionary
    /// holds 2^32 entries.
    fn full<F>() -> ClickHouseNativeEncoder<F> {
        let mut enc = ClickHouseNativeEncoder::new(schema(&[("c", "LowCardinality(String)")]));
        let ColumnWriter::LowCard(lc) = &mut enc.columns[0] else {
            panic!("a LowCardinality column");
        };
        lc.set_dict_count(1 << 32);
        enc
    }

    #[test]
    fn a_string_past_the_dictionary_limit_fails_the_row() {
        let mut enc = full::<Owned<(String,)>>();
        let mut buf = BytesMut::new();
        let err = enc
            .encode(&record(("new".to_owned(),)), &mut buf)
            .expect_err("the dictionary is full");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), REFUSED);
        enc.finish_chunk(&mut buf)
            .expect_err("the failed row poisoned the block");
        assert!(buf.is_empty());
    }

    #[test]
    fn bytes_past_the_dictionary_limit_fail_the_row() {
        let mut enc = full::<Owned<(Raw,)>>();
        let mut buf = BytesMut::new();
        let err = enc
            .encode(&record((Raw(b"new"),)), &mut buf)
            .expect_err("the dictionary is full");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), REFUSED);
        enc.finish_chunk(&mut buf)
            .expect_err("the failed row poisoned the block");
        assert!(buf.is_empty());
    }
}

// The terminal stage seals a chunk on `buffered_bytes`, so the encoder's size
// must be the length of the block it would write.
mod block_size {
    use super::*;
    use bytes::BytesMut;
    use spate_core::sink::ChunkEncoder;
    use spate_test::record;
    use std::collections::BTreeMap;

    const COLUMNS: &[(&str, &str)] = &[
        ("id", "UInt64"),
        ("url", "String"),
        ("referrer", "Nullable(String)"),
        ("code", "FixedString(8)"),
        ("peer", "IPv6"),
        ("sizes", "Array(UInt32)"),
        ("attrs", "Map(String, UInt64)"),
        ("span", "Tuple(String, UInt32)"),
        ("country", "LowCardinality(String)"),
        ("city", "LowCardinality(String)"),
        ("tier", "LowCardinality(Nullable(String))"),
        ("tags", "Array(LowCardinality(String))"),
    ];

    #[derive(Serialize)]
    struct Row {
        id: u64,
        url: String,
        referrer: Option<String>,
        code: String,
        peer: std::net::Ipv6Addr,
        sizes: Vec<u32>,
        attrs: BTreeMap<String, u64>,
        span: (String, u32),
        country: String,
        city: String,
        tier: Option<String>,
        tags: Vec<String>,
    }

    /// Row `i`: `city` is distinct on every row, so its dictionary crosses
    /// the 256-entry boundary where keys widen to two bytes. `tags` is empty
    /// for the first rows, so its keys start out empty.
    fn row(i: u64) -> Row {
        Row {
            id: i,
            url: format!("https://example.com/{i}"),
            referrer: (!i.is_multiple_of(3)).then(|| format!("ref-{i}")),
            code: ["us", "gb-1", "jp-tokyo"][i as usize % 3].into(),
            peer: std::net::Ipv6Addr::LOCALHOST,
            sizes: (0..i % 4).map(|n| n as u32).collect(),
            attrs: (0..i % 3).map(|n| (format!("k{n}"), n)).collect(),
            span: (format!("s{i}"), i as u32),
            country: ["US", "GB", "DE"][i as usize % 3].into(),
            city: format!("city-{i}"),
            tier: (!i.is_multiple_of(7)).then(|| ["free", "pro"][i as usize % 2].into()),
            tags: if i < 4 {
                Vec::new()
            } else {
                vec!["a".into(), format!("t{}", i % 5)]
            },
        }
    }

    /// The encoder's buffered size equals the length of the block it emits,
    /// for every row count up to past the two-byte key boundary.
    /// Regression for #1139.
    #[test]
    fn buffered_size_is_the_emitted_block_length() {
        for rows in [1, 2, 4, 5, 17, 255, 256, 257, 300] {
            let mut enc = ClickHouseNativeEncoder::<Owned<Row>>::new(schema(COLUMNS));
            let mut buf = BytesMut::new();
            for i in 0..rows {
                enc.encode(&record(row(i)), &mut buf).expect("row encodes");
            }
            let size = enc.compute_buffered();
            enc.finish_chunk(&mut buf).expect("finish");
            assert_eq!(size, buf.len(), "{rows} rows");
        }
    }

    /// A column type name of 128 bytes or more takes a two-byte length
    /// prefix in the block header, and the buffered size counts it.
    #[test]
    fn buffered_size_counts_a_two_byte_header_prefix() {
        #[derive(Serialize)]
        struct Level {
            v: i8,
        }
        let enum_type = format!(
            "Enum8({})",
            (0..12)
                .map(|n| format!("'variant_{n:02}' = {n}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        assert!(enum_type.len() >= 128);
        let mut enc = ClickHouseNativeEncoder::<Owned<Level>>::new(schema(&[("v", &enum_type)]));
        let mut buf = BytesMut::new();
        enc.encode(&record(Level { v: 1 }), &mut buf)
            .expect("row encodes");
        let size = enc.compute_buffered();
        enc.finish_chunk(&mut buf).expect("finish");
        assert_eq!(size, buf.len());
    }

    /// A schema of 128 columns or more takes a two-byte column count in the
    /// block header, and the buffered size counts it.
    #[test]
    fn buffered_size_counts_a_two_byte_column_count() {
        let names: Vec<String> = (0..130).map(|n| format!("c{n}")).collect();
        let cols: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "UInt8")).collect();
        let mut enc = ClickHouseNativeEncoder::<Owned<Vec<u8>>>::new(schema(&cols));
        let mut buf = BytesMut::new();
        enc.encode(&record(vec![1u8; cols.len()]), &mut buf)
            .expect("row encodes");
        let size = enc.compute_buffered();
        enc.finish_chunk(&mut buf).expect("finish");
        assert_eq!(size, buf.len());
    }

    /// Sealing on `buffered_bytes` the way the terminal stage does yields
    /// blocks of at least the target, overshooting by under one refresh
    /// interval of rows. Regression for #1139.
    #[test]
    fn a_64_kib_target_seals_blocks_of_at_least_64_kib() {
        const TARGET: usize = 64 * 1024;
        let mut enc = ClickHouseNativeEncoder::<Owned<Row>>::new(schema(COLUMNS));
        let mut blocks = Vec::new();
        let mut rows_in_block = 0;
        for i in 0..20_000 {
            let mut buf = BytesMut::new();
            enc.encode(&record(row(i)), &mut buf).expect("row encodes");
            rows_in_block += 1;
            if enc.buffered_bytes() >= TARGET {
                enc.finish_chunk(&mut buf).expect("finish");
                blocks.push((buf.len(), rows_in_block));
                rows_in_block = 0;
            }
        }
        assert!(blocks.len() > 2, "the corpus seals several blocks");
        for (len, rows) in blocks {
            // Under 16 rows of overshoot, at the mean row size.
            let slack = 16 * len / rows;
            assert!(
                (TARGET..TARGET + slack).contains(&len),
                "block of {len} bytes over {rows} rows for a {TARGET}-byte target"
            );
        }
    }
}

#[test]
fn debug_names_the_type_with_its_column_and_row_counts() {
    let enc =
        ClickHouseNativeEncoder::<Owned<u64>>::new(schema(&[("id", "UInt64"), ("name", "String")]));
    assert_eq!(
        format!("{enc:?}"),
        "ClickHouseNativeEncoder { columns: 2, rows: 0 }"
    );
}
