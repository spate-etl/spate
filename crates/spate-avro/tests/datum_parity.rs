//! Differential parity suite: every payload the two-pass path
//! (`serde_deserializer`: a `Value` decode, then `from_value`) decodes, the
//! single-pass path (`serde_datum_deserializer`) must decode to the **same
//! value**. Payloads are encoded with apache-avro itself, so the reference
//! semantics come from the reference implementation, not from this suite's
//! opinion of the spec.
//!
//! The known, documented divergences (skipped-field content validation; the
//! uniform acceptance superset; the depth limits) are pinned by their own
//! tests at the bottom.

#![expect(clippy::disallowed_types, reason = "a user decodes into std's map")]

use apache_avro::Schema;
use apache_avro::types::Value;
use proptest::prelude::*;
use serde::de::{MapAccess, SeqAccess, Visitor};
use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
use spate_core::checkpoint::AckRef;
use spate_core::deser::Deserializer;
use spate_test::{EmitCollector, raw_payload};
use spate_test_support::{avro_datum, sensor};
use std::collections::{BTreeSet, HashMap};
use std::f32::consts::PI;
use std::fmt::Debug;

fn builder(schema_json: &str) -> AvroFormat {
    let settings = AvroFormatConfig::raw(AvroSchemaSection::inline(schema_json));
    let rt = Box::leak(Box::new(
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap(),
    ));
    AvroFormat::new(settings, None, rt.handle()).unwrap()
}

/// Decode `datum` through both typed paths and assert byte-identical
/// results (via `PartialEq`, so float fields should use [`Bits`]).
fn assert_parity<T>(schema_json: &str, datum: &[u8]) -> T
where
    T: serde::de::DeserializeOwned + Send + PartialEq + Debug + 'static,
{
    let b = builder(schema_json);
    let (ack, _rx) = AckRef::test_pair();

    let mut two_pass = EmitCollector::<T>::new();
    b.serde_deserializer::<T>()
        .deserialize(&raw_payload(datum), &ack, &mut two_pass)
        .expect("two-pass decode");
    let mut single_pass = EmitCollector::<T>::new();
    b.serde_datum_deserializer::<T>()
        .unwrap()
        .deserialize(&raw_payload(datum), &ack, &mut single_pass)
        .expect("single-pass decode");

    assert_eq!(two_pass.records.len(), 1);
    assert_eq!(single_pass.records.len(), 1);
    let reference = two_pass.records.pop().unwrap().payload;
    let got = single_pass.records.pop().unwrap().payload;
    assert_eq!(got, reference, "single-pass diverged from two-pass");
    got
}

/// An f64 compared by bit pattern, so NaN payloads still assert equality.
#[derive(Debug, serde::Deserialize)]
#[serde(transparent)]
struct Bits(f64);
impl PartialEq for Bits {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

/// A bytes target that accepts serde's bytes visitors (a `Vec<u8>` field
/// would go through `deserialize_seq` and fail on both paths).
#[derive(Debug, PartialEq)]
struct Blob(Vec<u8>);
impl<'de> serde::Deserialize<'de> for Blob {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Blob;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<Blob, E> {
                Ok(Blob(v.to_vec()))
            }
        }
        d.deserialize_bytes(V)
    }
}

// ---------------------------------------------------------------------------
// The published comparison workload shape
// ---------------------------------------------------------------------------

#[derive(Debug, serde::Deserialize, PartialEq)]
struct SensorBatch {
    batch_id: i64,
    sensor: String,
    region: Option<String>,
    batch_ts_ms: i64,
    send_ts_us: i64,
    events: Vec<Event>,
}

#[derive(Debug, serde::Deserialize, PartialEq)]
struct Event {
    seq: i32,
    name: String,
    unit: String,
    value: i64,
    quality: Option<Bits>,
    tags: Vec<String>,
}

/// One generated event: (seq, name, unit, value, quality, tags).
type EventTuple<'a> = (i32, &'a str, &'a str, i64, Option<f64>, Vec<String>);

fn sensor_batch_datum(batch_id: i64, region: Option<&str>, events: &[EventTuple<'_>]) -> Vec<u8> {
    let events: Vec<sensor::Event<'_>> = events
        .iter()
        .map(|(seq, name, unit, value, quality, tags)| sensor::Event {
            seq: *seq,
            name,
            unit,
            value: *value,
            quality: *quality,
            tags,
        })
        .collect();
    sensor::datum(&sensor::Batch {
        batch_id,
        sensor: &format!("sensor-{batch_id}"),
        region,
        batch_ts_ms: 1_772_000_000_000,
        send_ts_us: 1_772_000_000_000_000,
        events: &events,
    })
}

#[test]
fn sensor_batch_shapes_are_identical() {
    let cases: &[(i64, Option<&str>, Vec<EventTuple<'_>>)] = &[
        (0, None, vec![(0, "metric_0", "count", 1, None, vec![])]),
        (
            1,
            Some("region-1"),
            vec![
                (0, "metric_31", "drop", 5, Some(0.13), vec!["tag-1".into()]),
                (
                    1,
                    "metric_0",
                    "bytes",
                    2_147_483_646,
                    Some(0.99),
                    vec!["tag-2".into(), "tag-3".into(), "tag-4".into()],
                ),
            ],
        ),
        (7, Some("region-0"), vec![]),
    ];
    for (batch_id, region, events) in cases {
        let datum = sensor_batch_datum(*batch_id, *region, events);
        let got: SensorBatch = assert_parity(sensor::SCHEMA, &datum);
        assert_eq!(got.batch_id, *batch_id);
        assert_eq!(got.events.len(), events.len());
    }
}

proptest! {
    #[test]
    fn sensor_batch_parity_holds_for_generated_values(
        batch_id in any::<i64>(),
        region in proptest::option::of("[\\PC]{0,12}"),
        events in proptest::collection::vec(
            (
                any::<i32>(),
                "[\\PC]{0,8}",
                "[\\PC]{0,8}",
                any::<i64>(),
                proptest::option::of(any::<f64>()),
                proptest::collection::vec("[\\PC]{0,6}", 0..4),
            ),
            0..6,
        ),
    ) {
        let events: Vec<EventTuple<'_>> = events
            .iter()
            .map(|(seq, name, unit, value, quality, tags)| {
                (*seq, name.as_str(), unit.as_str(), *value, *quality, tags.clone())
            })
            .collect();
        let datum = sensor_batch_datum(batch_id, region.as_deref(), &events);
        let _: SensorBatch = assert_parity(sensor::SCHEMA, &datum);
    }
}

// ---------------------------------------------------------------------------
// Kitchen sink: every schema node the single-pass path dispatches on
// ---------------------------------------------------------------------------

#[test]
fn scalars_fixed_enum_and_logical_types_are_identical() {
    const SCH: &str = r#"{"type":"record","name":"K","fields":[
        {"name":"b","type":"boolean"},
        {"name":"i","type":"int"},
        {"name":"l","type":"long"},
        {"name":"f","type":"float"},
        {"name":"d","type":"double"},
        {"name":"s","type":"string"},
        {"name":"by","type":"bytes"},
        {"name":"fx","type":{"type":"fixed","name":"F8","size":8}},
        {"name":"e","type":{"type":"enum","name":"Color","symbols":["RED","GREEN","BLUE"]}},
        {"name":"date","type":{"type":"int","logicalType":"date"}},
        {"name":"tms","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"tus","type":{"type":"long","logicalType":"timestamp-micros"}}]}"#;

    #[derive(Debug, serde::Deserialize, PartialEq)]
    enum Color {
        #[serde(rename = "RED")]
        Red,
        #[serde(rename = "GREEN")]
        Green,
        #[serde(rename = "BLUE")]
        Blue,
    }
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct K {
        b: bool,
        i: i32,
        l: i64,
        f: f32,
        d: Bits,
        s: String,
        by: Blob,
        fx: Blob,
        e: Color,
        date: i32,
        tms: i64,
        tus: i64,
    }

    let schema = Schema::parse_str(SCH).unwrap();
    let record = Value::Record(vec![
        ("b".into(), Value::Boolean(true)),
        ("i".into(), Value::Int(-42)),
        ("l".into(), Value::Long(i64::MIN)),
        ("f".into(), Value::Float(PI)),
        ("d".into(), Value::Double(f64::NAN)),
        ("s".into(), Value::String("héllo → wörld".into())),
        ("by".into(), Value::Bytes(vec![0, 255, 128])),
        ("fx".into(), Value::Fixed(8, vec![1, 2, 3, 4, 5, 6, 7, 8])),
        ("e".into(), Value::Enum(1, "GREEN".into())),
        ("date".into(), Value::Date(19_000)),
        ("tms".into(), Value::TimestampMillis(-1_000)), // pre-epoch
        ("tus".into(), Value::TimestampMicros(1_772_000_000_000_000)),
    ]);
    let datum = avro_datum(&schema, record);
    let got: K = assert_parity(SCH, &datum);
    assert_eq!(got.e, Color::Green);
    assert!(got.d.0.is_nan());
    assert_eq!(got.tms, -1_000);
}

#[test]
fn uuid_decodes_to_the_canonical_lowercase_form() {
    const SCH: &str = r#"{"type":"record","name":"U","fields":[
        {"name":"u","type":{"type":"string","logicalType":"uuid"}}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct U {
        u: String,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let uuid = apache_avro::Uuid::parse_str("F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6").unwrap();
    let record = Value::Record(vec![("u".into(), Value::Uuid(uuid))]);
    let datum = avro_datum(&schema, record);
    let got: U = assert_parity(SCH, &datum);
    // Canonicalized: the uppercase input comes out lowercase on both paths.
    assert_eq!(got.u, "f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
}

#[test]
fn uuid_bytes_and_fixed_backing_are_identical() {
    // A uuid may be backed by `string`, `bytes` or a 16-byte `fixed`. The
    // first two are length-prefixed on the wire and the third is not, so the
    // backing decides how the position is read.
    const SCH: &str = r#"{"type":"record","name":"U2","fields":[
        {"name":"ub","type":{"type":"bytes","logicalType":"uuid"}},
        {"name":"uf","type":{"type":"fixed","name":"U16","size":16,"logicalType":"uuid"}}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct U2 {
        ub: String,
        uf: String,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let uuid = apache_avro::Uuid::parse_str("f81d4fae-7dec-11d0-a765-00a0c91e6bf6").unwrap();
    let record = Value::Record(vec![
        ("ub".into(), Value::Uuid(uuid)),
        ("uf".into(), Value::Uuid(uuid)),
    ]);
    let datum = avro_datum(&schema, record);
    let got: U2 = assert_parity(SCH, &datum);
    assert_eq!(got.ub, "f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
    assert_eq!(got.uf, "f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
}

#[test]
fn decimal_bytes_and_fixed_backing_are_identical() {
    // `from_value` emits `Decimal::to_vec()`, which sign-extends the value
    // back to its original wire length, i.e. the bytes as written,
    // including a fixed-backed decimal's sign padding.
    const SCH: &str = r#"{"type":"record","name":"D","fields":[
        {"name":"db","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
        {"name":"df","type":{"type":"fixed","name":"F6","size":6,"logicalType":"decimal","precision":10,"scale":2}}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct D {
        db: Blob,
        df: Blob,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let record = Value::Record(vec![
        (
            "db".into(),
            Value::Decimal(apache_avro::Decimal::new([0xFB, 0x2E]).unwrap()), // -1234
        ),
        (
            "df".into(),
            Value::Decimal(
                apache_avro::Decimal::new([0xFF, 0xFF, 0xFF, 0xFF, 0xFB, 0x2E]).unwrap(),
            ),
        ),
    ]);
    let datum = avro_datum(&schema, record);
    let got: D = assert_parity(SCH, &datum);
    assert_eq!(got.db, Blob(vec![0xFB, 0x2E]));
    assert_eq!(
        got.df,
        Blob(vec![0xFF, 0xFF, 0xFF, 0xFF, 0xFB, 0x2E]),
        "fixed sign padding is preserved, as Decimal::to_vec sign-extends"
    );
}

#[test]
fn maps_and_record_into_map_are_identical() {
    const SCH: &str = r#"{"type":"record","name":"M","fields":[
        {"name":"m","type":{"type":"map","values":"long"}},
        {"name":"flat","type":{"type":"record","name":"Inner","fields":[
            {"name":"x","type":"long"},{"name":"y","type":"long"}]}}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct M {
        m: HashMap<String, i64>,
        // A record decoded into a map target; `#[serde(flatten)]` relies
        // on this acceptance.
        flat: HashMap<String, i64>,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let mut m = HashMap::new();
    m.insert("a".to_string(), Value::Long(1));
    m.insert("κλειδί".to_string(), Value::Long(-2));
    let record = Value::Record(vec![
        ("m".into(), Value::Map(m)),
        (
            "flat".into(),
            Value::Record(vec![
                ("x".into(), Value::Long(10)),
                ("y".into(), Value::Long(20)),
            ]),
        ),
    ]);
    let datum = avro_datum(&schema, record);
    let got: M = assert_parity(SCH, &datum);
    assert_eq!(got.m.len(), 2);
    assert_eq!(got.flat["x"], 10);
}

#[test]
fn multi_branch_union_maps_to_a_positional_rust_enum() {
    const SCH: &str = r#"{"type":"record","name":"W","fields":[
        {"name":"v","type":["long","string","boolean"]}]}"#;
    // Variant order mirrors the union declaration, and selection is
    // positional by wire index on both paths.
    #[derive(Debug, serde::Deserialize, PartialEq)]
    enum V {
        L(i64),
        S(String),
        B(bool),
    }
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct W {
        v: V,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    for (value, expected) in [
        (Value::Union(0, Box::new(Value::Long(9))), V::L(9)),
        (
            Value::Union(1, Box::new(Value::String("s".into()))),
            V::S("s".into()),
        ),
        (Value::Union(2, Box::new(Value::Boolean(true))), V::B(true)),
    ] {
        let record = Value::Record(vec![("v".into(), value)]);
        let datum = avro_datum(&schema, record);
        let got: W = assert_parity(SCH, &datum);
        assert_eq!(got.v, expected);
    }
}

#[test]
fn union_null_into_a_seq_target_reads_as_empty() {
    const SCH: &str = r#"{"type":"record","name":"N","fields":[
        {"name":"xs","type":["null",{"type":"array","items":"long"}]}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct N {
        // Not an Option: `from_value` maps Union(null) to an empty Vec and
        // the single-pass path must reproduce that.
        xs: Vec<i64>,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let record = Value::Record(vec![("xs".into(), Value::Union(0, Box::new(Value::Null)))]);
    let datum = avro_datum(&schema, record);
    let got: N = assert_parity(SCH, &datum);
    assert_eq!(got.xs, Vec::<i64>::new());
}

#[test]
fn nested_option_and_defaults_are_identical() {
    const SCH: &str = r#"{"type":"record","name":"O","fields":[
        {"name":"a","type":["null","long"]},
        {"name":"b","type":["null","string"]},
        {"name":"extra_in_schema","type":"string"}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct O {
        a: Option<i64>,
        b: Option<String>,
        #[serde(default)]
        missing_in_schema: Option<i64>,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let record = Value::Record(vec![
        ("a".into(), Value::Union(1, Box::new(Value::Long(5)))),
        ("b".into(), Value::Union(0, Box::new(Value::Null))),
        ("extra_in_schema".into(), Value::String("skipped".into())),
    ]);
    let datum = avro_datum(&schema, record);
    let got: O = assert_parity(SCH, &datum);
    assert_eq!(
        got,
        O {
            a: Some(5),
            b: None,
            missing_in_schema: None
        }
    );
}

#[test]
fn recursive_named_refs_are_identical() {
    const SCH: &str = r#"{"type":"record","name":"LongList","fields":[
        {"name":"value","type":"long"},
        {"name":"next","type":["null","LongList"]}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct LongList {
        value: i64,
        next: Option<Box<LongList>>,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    let record = Value::Record(vec![
        ("value".into(), Value::Long(1)),
        (
            "next".into(),
            Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("value".into(), Value::Long(2)),
                    ("next".into(), Value::Union(0, Box::new(Value::Null))),
                ])),
            ),
        ),
    ]);
    let datum = avro_datum(&schema, record);
    let got: LongList = assert_parity(SCH, &datum);
    assert_eq!(got.value, 1);
    assert_eq!(got.next.unwrap().value, 2);
}

proptest! {
    #[test]
    fn scalar_extremes_are_identical(
        l in any::<i64>(),
        i in any::<i32>(),
        f in any::<f32>(),
        d in any::<f64>(),
        s in "[\\PC]{0,32}",
    ) {
        const SCH: &str = r#"{"type":"record","name":"S","fields":[
            {"name":"l","type":"long"},
            {"name":"i","type":"int"},
            {"name":"f","type":"float"},
            {"name":"d","type":"double"},
            {"name":"s","type":"string"}]}"#;
        #[derive(Debug, serde::Deserialize)]
        struct S {
            l: i64,
            i: i32,
            f: f32,
            d: Bits,
            s: String,
        }
        impl PartialEq for S {
            fn eq(&self, other: &Self) -> bool {
                self.l == other.l
                    && self.i == other.i
                    && self.f.to_bits() == other.f.to_bits()
                    && self.d == other.d
                    && self.s == other.s
            }
        }
        let schema = Schema::parse_str(SCH).unwrap();
        let record = Value::Record(vec![
            ("l".into(), Value::Long(l)),
            ("i".into(), Value::Int(i)),
            ("f".into(), Value::Float(f)),
            ("d".into(), Value::Double(d)),
            ("s".into(), Value::String(s)),
        ]);
        let datum = avro_datum(&schema, record);
        let _: S = assert_parity(SCH, &datum);
    }
}

// ---------------------------------------------------------------------------
// Documented divergences, pinned
// ---------------------------------------------------------------------------

/// Missing or incomplete union indexes emit no records on every backend.
/// Regression for #878.
#[test]
fn truncated_trailing_option_is_malformed_on_both_paths() {
    const SCH: &str = r#"{"type":"record","name":"T","fields":[{"name":"a","type":"long"},{"name":"b","type":["null","long"]}]}"#;
    #[derive(Debug, serde::Deserialize)]
    #[expect(dead_code, reason = "deserialization target")]
    struct T {
        a: i64,
        b: Option<i64>,
    }
    let b = builder(SCH);
    for bytes in [&[18][..], &[18, 128][..]] {
        let mut value = b.value_deserializer();
        assert_malformed(&mut value, bytes);
        let mut two = b.serde_deserializer::<T>();
        assert_malformed(&mut two, bytes);
        let mut single = b.serde_datum_deserializer::<T>().unwrap();
        assert_malformed(&mut single, bytes);
    }
}

fn assert_malformed<T: Debug + Send + 'static>(
    deser: &mut dyn Deserializer<spate_core::deser::Owned<T>>,
    bytes: &[u8],
) {
    let mut out = EmitCollector::new();
    let result = deser.deserialize(&raw_payload(bytes), &spate_test::ack_ref(), &mut out);
    assert!(
        result
            .as_ref()
            .is_err_and(|e| e.kind() == spate_core::error::DeserErrorKind::Malformed),
        "result={result:?}, emitted={:?}",
        out.records
    );
    assert!(
        out.records.is_empty(),
        "malformed datum emitted {:?}",
        out.records
    );
}

/// String body truncation is malformed with cold and cached readers.
/// Regression for #878.
#[test]
fn value_rejects_truncated_string_body() {
    const SCH: &str = r#"{"type":"record","name":"R","fields":[{"name":"s","type":"string"}]}"#;
    for bytes in [&[0x22][..], &[4, b'a'][..]] {
        for warm in [false, true] {
            let mut deser = builder(SCH).value_deserializer();
            if warm {
                let mut out = EmitCollector::new();
                deser
                    .deserialize(&raw_payload(&[2, b'a']), &spate_test::ack_ref(), &mut out)
                    .unwrap();
                assert_eq!(
                    out.records[0].payload,
                    Value::Record(vec![("s".into(), Value::String("a".into()))])
                );
            }
            assert_malformed(&mut deser, bytes);
        }
    }
}

/// A missing trailing boolean is malformed and emits no records.
/// Regression for #878.
#[test]
fn value_rejects_truncated_boolean() {
    let b = builder(
        r#"{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":"boolean"}]}"#,
    );
    assert_malformed(&mut b.value_deserializer(), &[18]);
}

/// Complete datums retain empty strings, booleans, unions and trailing bytes; empty payloads are tombstones.
#[test]
fn complete_datums_keep_value_backend_semantics() {
    for (field, bytes, expected) in [
        ("\"string\"", vec![0], Value::String(String::new())),
        ("\"boolean\"", vec![0], Value::Boolean(false)),
        ("\"boolean\"", vec![1], Value::Boolean(true)),
        (
            "[\"null\",\"long\"]",
            vec![0],
            Value::Union(0, Box::new(Value::Null)),
        ),
        (
            "[\"null\",\"long\"]",
            vec![2, 10],
            Value::Union(1, Box::new(Value::Long(5))),
        ),
    ] {
        let schema =
            format!(r#"{{"type":"record","name":"R","fields":[{{"name":"b","type":{field}}}]}}"#);
        let mut deser = builder(&schema).value_deserializer();
        for trailing in [false, true] {
            let mut datum = bytes.clone();
            if trailing {
                datum.push(255);
            }
            let mut out = EmitCollector::new();
            deser
                .deserialize(&raw_payload(&datum), &spate_test::ack_ref(), &mut out)
                .unwrap();
            assert_eq!(
                out.payloads(),
                vec![Value::Record(vec![("b".into(), expected.clone())])]
            );
        }
        let mut out = EmitCollector::new();
        deser
            .deserialize(&raw_payload(&[]), &spate_test::ack_ref(), &mut out)
            .unwrap();
        assert!(out.records.is_empty());
    }
}

/// The value backend retains big-decimal logical values.
#[test]
fn value_big_decimal_round_trip() {
    let sch = r#"{"type":"bytes","logicalType":"big-decimal"}"#;
    let expected = Value::BigDecimal("1234.56".parse().unwrap());
    let bytes = avro_datum(&Schema::parse_str(sch).unwrap(), expected.clone());
    let mut out = EmitCollector::new();
    builder(sch)
        .value_deserializer()
        .deserialize(&raw_payload(&bytes), &spate_test::ack_ref(), &mut out)
        .unwrap();
    assert_eq!(out.records[0].payload, expected);
}

#[test]
fn string_into_unit_enum_matches_two_pass() {
    // `from_value` feeds a plain string value into a unit enum by variant
    // name (`EnumUnitDeserializer`); the single-pass path mirrors it.
    const SCH: &str = r#"{"type":"record","name":"T","fields":[
        {"name":"e","type":"string"}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    enum E {
        #[serde(rename = "on")]
        On,
        #[serde(rename = "off")]
        Off,
    }
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct T {
        e: E,
    }
    let datum = avro_datum(
        &Schema::parse_str(SCH).unwrap(),
        Value::Record(vec![("e".into(), Value::String("off".into()))]),
    );
    let got: T = assert_parity(SCH, &datum);
    assert_eq!(got, T { e: E::Off });
    let _ = E::On;
}

#[test]
fn invalid_utf8_in_a_skipped_field_diverges_by_design() {
    // decode_internal UTF-8-validates every string; the single-pass path
    // validates skipped fields structurally only.
    const SCH: &str = r#"{"type":"record","name":"T","fields":[
        {"name":"skip","type":"string"},
        {"name":"keep","type":"long"}]}"#;
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct T {
        keep: i64,
    }
    // skip: a 2-byte string holding invalid UTF-8; keep: 5.
    let datum = [0x04, 0xFF, 0xFE, 0x0A];

    let b = builder(SCH);
    let (ack, _rx) = AckRef::test_pair();

    let mut two_pass = EmitCollector::<T>::new();
    b.serde_deserializer::<T>()
        .deserialize(&raw_payload(&datum), &ack, &mut two_pass)
        .unwrap_err();
    assert!(two_pass.records.is_empty());

    let mut single_pass = EmitCollector::<T>::new();
    b.serde_datum_deserializer::<T>()
        .unwrap()
        .deserialize(&raw_payload(&datum), &ack, &mut single_pass)
        .expect("the single-pass path skips the field structurally");
    assert_eq!(single_pass.records[0].payload, T { keep: 5 });
}

#[test]
fn zero_width_item_bomb_is_refused_on_both_paths() {
    // A four-byte payload claiming 100 000 null items is over the per-datum
    // collection-item budget on both paths, before either walks it.
    const SCH: &str = r#"{"type":"array","items":"null"}"#;
    let datum = avro_datum(
        &Schema::parse_str(SCH).unwrap(),
        Value::Array(vec![Value::Null; 100_000]),
    );

    let b = builder(SCH);
    assert_malformed(&mut b.serde_deserializer::<Vec<()>>(), &datum);
    assert_malformed(
        &mut b.serde_datum_deserializer::<Vec<()>>().unwrap(),
        &datum,
    );
}

#[test]
fn union_into_map_target_diverges_by_design() {
    // The uniform-superset direction: `from_value`'s `deserialize_map`
    // refuses a union value where every single-pass method unwraps the
    // branch, so this shape decodes only on the single-pass path.
    const SCH: &str = r#"["null",{"type":"map","values":"long"}]"#;
    let datum = avro_datum(
        &Schema::parse_str(SCH).unwrap(),
        Value::Union(
            1,
            Box::new(Value::Map(HashMap::from([("a".into(), Value::Long(1))]))),
        ),
    );

    let b = builder(SCH);
    let (ack, _rx) = AckRef::test_pair();

    let mut two_pass = EmitCollector::<HashMap<String, i64>>::new();
    b.serde_deserializer::<HashMap<String, i64>>()
        .deserialize(&raw_payload(&datum), &ack, &mut two_pass)
        .unwrap_err();

    let mut single_pass = EmitCollector::<HashMap<String, i64>>::new();
    b.serde_datum_deserializer::<HashMap<String, i64>>()
        .unwrap()
        .deserialize(&raw_payload(&datum), &ack, &mut single_pass)
        .expect("the single-pass path unwraps the union");
    assert_eq!(
        single_pass.records[0].payload,
        HashMap::from([("a".to_owned(), 1)])
    );
}

#[test]
fn garbage_errors_on_both_paths() {
    let b = builder(sensor::SCHEMA);
    let (ack, _rx) = AckRef::test_pair();
    let garbage = [0xFF, 0xFF, 0xFF, 0xFF, 0x0F];
    let mut out = EmitCollector::<SensorBatch>::new();
    b.serde_deserializer::<SensorBatch>()
        .deserialize(&raw_payload(&garbage), &ack, &mut out)
        .unwrap_err();
    b.serde_datum_deserializer::<SensorBatch>()
        .unwrap()
        .deserialize(&raw_payload(&garbage), &ack, &mut out)
        .unwrap_err();
    assert!(out.records.is_empty());
}

#[test]
fn a_top_level_union_of_records_maps_to_a_positional_rust_enum() {
    // The idiomatic Avro spelling of a sum type: the whole datum is the
    // union, not a field inside a record. `multi_branch_union_maps_to_a_
    // positional_rust_enum` covers the field position; this covers the root,
    // which is what a stream of mixed event kinds decodes through.
    const SCH: &str = r#"[
        {"type":"record","name":"A","fields":[{"name":"id","type":"long"}]},
        {"type":"record","name":"B","fields":[
            {"name":"id","type":"long"},{"name":"why","type":"string"}]}
    ]"#;
    // The variant names deliberately do NOT match the record names: with
    // `A(A)`/`B(B)` a name-keyed implementation would produce the same answer
    // as a positional one, and the test could not tell them apart. Crossed
    // this way, only branch-index selection decodes.
    #[derive(Debug, serde::Deserialize, PartialEq)]
    enum Event {
        Second(A),
        First(B),
    }
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct A {
        id: i64,
    }
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct B {
        id: i64,
        why: String,
    }
    let schema = Schema::parse_str(SCH).unwrap();
    for (value, expected) in [
        (
            Value::Union(
                0,
                Box::new(Value::Record(vec![("id".into(), Value::Long(1))])),
            ),
            Event::Second(A { id: 1 }),
        ),
        (
            Value::Union(
                1,
                Box::new(Value::Record(vec![
                    ("id".into(), Value::Long(2)),
                    ("why".into(), Value::String("damaged".into())),
                ])),
            ),
            Event::First(B {
                id: 2,
                why: "damaged".into(),
            }),
        ),
    ] {
        let datum = avro_datum(&schema, value);
        let got: Event = assert_parity(SCH, &datum);
        assert_eq!(got, expected);
    }
}

/// `char` and the three named-`fixed` integer shapes decode on the two-pass
/// path and error on the single-pass one. A field of any of these types is a
/// per-record error under the deserializer's `ErrorPolicy`.
#[test]
fn char_and_wide_integer_targets_diverge_by_design() {
    fn two_pass_decodes_single_pass_errors<T>(schema_json: &str, datum: &[u8])
    where
        T: serde::de::DeserializeOwned + Send + Debug + 'static,
    {
        let b = builder(schema_json);
        let (ack, _rx) = AckRef::test_pair();

        let mut two_pass = EmitCollector::<T>::new();
        b.serde_deserializer::<T>()
            .deserialize(&raw_payload(datum), &ack, &mut two_pass)
            .expect("the two-pass path decodes this target");
        assert_eq!(two_pass.records.len(), 1);

        let mut single_pass = EmitCollector::<T>::new();
        let err = b
            .serde_datum_deserializer::<T>()
            .unwrap()
            .deserialize(&raw_payload(datum), &ack, &mut single_pass)
            .unwrap_err();
        assert!(
            err.kind() == spate_core::error::DeserErrorKind::Malformed,
            "{err}"
        );
        assert!(single_pass.records.is_empty());
    }

    const CHAR_SCH: &str = r#"{"type":"record","name":"C","fields":[
        {"name":"c","type":"string"}]}"#;
    #[derive(Debug, serde::Deserialize)]
    struct C {
        #[allow(dead_code)]
        c: char,
    }
    let datum = avro_datum(
        &Schema::parse_str(CHAR_SCH).unwrap(),
        Value::Record(vec![("c".into(), Value::String("x".into()))]),
    );
    two_pass_decodes_single_pass_errors::<C>(CHAR_SCH, &datum);

    const U64_SCH: &str = r#"{"type":"record","name":"U","fields":[
        {"name":"n","type":{"type":"fixed","name":"org.apache.avro.rust.u64","size":8}}]}"#;
    #[derive(Debug, serde::Deserialize)]
    struct U {
        #[allow(dead_code)]
        n: u64,
    }
    let datum = avro_datum(
        &Schema::parse_str(U64_SCH).unwrap(),
        Value::Record(vec![(
            "n".into(),
            Value::Fixed(8, u64::MAX.to_le_bytes().to_vec()),
        )]),
    );
    two_pass_decodes_single_pass_errors::<U>(U64_SCH, &datum);
}

// ---------------------------------------------------------------------------
// Targets that stop before the end of an array, map or record
// ---------------------------------------------------------------------------

/// A field and the one after it.
#[derive(Debug, serde::Deserialize, PartialEq)]
struct Followed<T> {
    v: T,
    next: i64,
}

const LONGS: &str = r#"{"type":"array","items":"long"}"#;
const LONG_MAP: &str = r#"{"type":"map","values":"long"}"#;
const TWO_LONGS: &str = r#"{"type":"record","name":"X","fields":[
    {"name":"a","type":"long"},{"name":"b","type":"long"}]}"#;

/// The schema of a [`Followed`] with `v` of type `ty`.
fn followed(ty: &str) -> String {
    format!(
        r#"{{"type":"record","name":"R","fields":[{{"name":"v","type":{ty}}},{{"name":"next","type":"long"}}]}}"#
    )
}

/// Decode `field` and then a long of 7 through both paths, and assert that
/// the second field keeps its value.
fn assert_next_field_kept<T>(ty: &str, field: &[u8], v: T)
where
    T: serde::de::DeserializeOwned + Send + PartialEq + Debug + 'static,
{
    let datum = [field, &[14]].concat();
    let got: Followed<T> = assert_parity(&followed(ty), &datum);
    assert_eq!(got, Followed { v, next: 7 });
}

/// Takes the first element of an array, or the first value of a map or record.
struct FirstValue;
impl<'de> Visitor<'de> for FirstValue {
    type Value = i64;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a collection with a first value")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<i64, A::Error> {
        Ok(seq.next_element()?.expect("an element"))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<i64, A::Error> {
        Ok(map.next_entry::<String, i64>()?.expect("an entry").1)
    }
}

/// Takes the first key of a map or record, and leaves its value.
struct FirstKey;
impl<'de> Visitor<'de> for FirstKey {
    type Value = String;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a map with a first key")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<String, A::Error> {
        Ok(map.next_key()?.expect("a key"))
    }
}

/// Takes every key of a map or record, and no value.
#[derive(Debug, PartialEq)]
struct Keys(BTreeSet<String>);
impl<'de> serde::Deserialize<'de> for Keys {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Keys;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Keys, A::Error> {
                let mut keys = BTreeSet::new();
                while let Some(key) = map.next_key()? {
                    keys.insert(key);
                }
                Ok(Keys(keys))
            }
        }
        d.deserialize_map(V)
    }
}

/// Reads `FirstValue` through `deserialize_any`.
#[derive(Debug, PartialEq)]
struct ValueByAny(i64);
impl<'de> serde::Deserialize<'de> for ValueByAny {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(FirstValue).map(ValueByAny)
    }
}

/// Reads `FirstValue` through `deserialize_map`.
#[derive(Debug, PartialEq)]
struct ValueByMap(i64);
impl<'de> serde::Deserialize<'de> for ValueByMap {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(FirstValue).map(ValueByMap)
    }
}

/// Reads `FirstValue` through `deserialize_struct`.
#[derive(Debug, PartialEq)]
struct ValueByStruct(i64);
impl<'de> serde::Deserialize<'de> for ValueByStruct {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_struct("X", &["a"], FirstValue)
            .map(ValueByStruct)
    }
}

/// Reads `FirstKey` through `deserialize_map`.
#[derive(Debug, PartialEq)]
struct KeyByMap(String);
impl<'de> serde::Deserialize<'de> for KeyByMap {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(FirstKey).map(KeyByMap)
    }
}

/// Regression for #3239.
#[test]
fn a_field_after_an_array_into_a_fixed_size_target_keeps_its_value() {
    for array in [
        // As many items as the target holds.
        &[4, 2, 4, 0][..],
        // One more, in the same block.
        &[6, 2, 4, 6, 0],
        // One more, in a second block.
        &[4, 2, 4, 2, 6, 0],
        // Two more, in blocks that carry their byte size.
        &[5, 6, 2, 4, 6, 1, 2, 8, 0],
    ] {
        assert_next_field_kept(LONGS, array, [1i64, 2]);
    }
    assert_next_field_kept::<[i64; 0]>(LONGS, &[4, 2, 4, 0], []);
    assert_next_field_kept(LONGS, &[4, 2, 4, 0], ValueByAny(1));
}

#[test]
fn a_field_after_an_array_into_a_tuple_shape_keeps_its_value() {
    #[derive(Debug, serde::Deserialize, PartialEq)]
    struct Pair(i64, i64);
    #[derive(Debug, serde::Deserialize, PartialEq)]
    enum Shape {
        Nothing,
        Pair(i64, i64),
    }
    let array = [4, 2, 4, 0];
    assert_next_field_kept(LONGS, &array, (1i64, 2i64));
    assert_next_field_kept(LONGS, &array, Pair(1, 2));

    let nullable = format!(r#"["null",{LONGS}]"#);
    let branch = [2, 4, 2, 4, 0];
    assert_next_field_kept(&nullable, &branch, Some([1i64, 2]));
    assert_next_field_kept(&nullable, &branch, Shape::Pair(1, 2));
    assert_next_field_kept(&nullable, &[0], Shape::Nothing);

    let nested = format!(r#"{{"type":"array","items":{LONGS}}}"#);
    let arrays = [4, 4, 2, 4, 0, 4, 6, 8, 0, 0];
    assert_next_field_kept(&nested, &arrays, vec![[1i64, 2], [3, 4]]);
}

#[test]
fn a_field_after_a_partly_read_map_keeps_its_value() {
    // The values are equal because the two-pass path gives a map's entries in
    // `HashMap` order.
    let map = [4, 2, b'a', 2, 2, b'b', 2, 0];
    assert_next_field_kept(LONG_MAP, &map, ValueByMap(1));
    assert_next_field_kept(LONG_MAP, &map, ValueByAny(1));
    assert_next_field_kept(LONG_MAP, &[2, 2, b'a', 2, 0], KeyByMap("a".into()));
}

#[test]
fn a_field_after_a_partly_read_record_keeps_its_value() {
    let record = [2, 4];
    assert_next_field_kept(TWO_LONGS, &record, ValueByStruct(1));
    assert_next_field_kept(TWO_LONGS, &record, ValueByMap(1));
    assert_next_field_kept(TWO_LONGS, &record, ValueByAny(1));
    assert_next_field_kept(TWO_LONGS, &record, KeyByMap("a".into()));

    let nullable = format!(r#"["null",{TWO_LONGS}]"#);
    assert_next_field_kept(&nullable, &[2, 2, 4], ValueByStruct(1));
}

/// Each datum is the whole payload, so no later field can report the defect.
#[test]
fn a_malformed_rest_is_refused_on_both_paths() {
    fn refused<T: serde::de::DeserializeOwned + Send + Debug + 'static>(ty: &str, datum: &[u8]) {
        let b = builder(ty);
        assert_malformed(&mut b.serde_deserializer::<T>(), datum);
        assert_malformed(&mut b.serde_datum_deserializer::<T>().unwrap(), datum);
    }
    // Cut short after what the target takes.
    refused::<[i64; 1]>(LONGS, &[4, 2]);
    refused::<ValueByMap>(LONG_MAP, &[4, 2, b'a', 2]);
    refused::<ValueByStruct>(TWO_LONGS, &[2]);
    // A key that is not UTF-8, in an entry that the target leaves.
    refused::<ValueByMap>(LONG_MAP, &[4, 2, b'a', 2, 2, 0xFF, 2, 0]);
    // An invalid boolean under the key that the target takes.
    refused::<KeyByMap>(r#"{"type":"map","values":"boolean"}"#, &[2, 2, b'a', 2, 0]);
    refused::<KeyByMap>(
        r#"{"type":"record","name":"X","fields":[{"name":"a","type":"boolean"}]}"#,
        &[2],
    );
}

/// Decode a [`Followed`] that gives different values on the two paths, and
/// return the two-pass result and the single-pass one.
fn decode_both<T>(ty: &str, datum: &[u8]) -> (Option<Followed<T>>, Option<Followed<T>>)
where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    let b = builder(&followed(ty));
    let mut two_pass = EmitCollector::new();
    let _ = b.serde_deserializer().deserialize(
        &raw_payload(datum),
        &spate_test::ack_ref(),
        &mut two_pass,
    );
    let mut single_pass = EmitCollector::new();
    let _ = b.serde_datum_deserializer().unwrap().deserialize(
        &raw_payload(datum),
        &spate_test::ack_ref(),
        &mut single_pass,
    );
    (
        two_pass.records.pop().map(|r| r.payload),
        single_pass.records.pop().map(|r| r.payload),
    )
}

#[test]
fn invalid_utf8_after_a_fixed_size_target_diverges_by_design() {
    let strings = r#"{"type":"array","items":"string"}"#;
    let (two_pass, single_pass) =
        decode_both::<[String; 1]>(strings, &[4, 2, b'a', 2, 0xFF, 0, 14]);
    assert_eq!(two_pass, None);
    let v = ["a".to_owned()];
    assert_eq!(single_pass, Some(Followed { v, next: 7 }));
}

/// A target that returns without reading its value, one that hides a decode
/// error, and one that takes keys without their values leave bytes for the next
/// field.
#[test]
fn a_value_left_unread_diverges_by_design() {
    #[derive(Debug, PartialEq)]
    struct IsSet(bool);
    impl<'de> serde::Deserialize<'de> for IsSet {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = IsSet;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("an option")
                }
                fn visit_some<D: serde::Deserializer<'de>>(self, _: D) -> Result<IsSet, D::Error> {
                    Ok(IsSet(true))
                }
            }
            d.deserialize_option(V)
        }
    }
    let (two_pass, single_pass) = decode_both(r#"["null","long"]"#, &[2, 10, 14]);
    let v = IsSet(true);
    assert_eq!(two_pass, Some(Followed { v, next: 7 }));
    let v = IsSet(true);
    assert_eq!(single_pass, Some(Followed { v, next: 5 }));

    #[derive(Debug, PartialEq)]
    struct OrEmpty(String);
    impl<'de> serde::Deserialize<'de> for OrEmpty {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            Ok(OrEmpty(String::deserialize(d).unwrap_or_default()))
        }
    }
    let keys = || Keys(["a", "b"].map(String::from).into());
    let (two_pass, single_pass) = decode_both(TWO_LONGS, &[2, 4, 14]);
    let v = keys();
    assert_eq!(two_pass, Some(Followed { v, next: 7 }));
    let v = keys();
    assert_eq!(single_pass, Some(Followed { v, next: 2 }));

    let (two_pass, single_pass) = decode_both("\"long\"", &[10, 14]);
    let v = OrEmpty(String::new());
    assert_eq!(two_pass, Some(Followed { v, next: 7 }));
    let v = OrEmpty(String::new());
    assert_eq!(single_pass, Some(Followed { v, next: 5 }));
}
