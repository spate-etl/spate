//! A datum apache-avro refuses for one of its own limits is refused with a
//! reason that names the limit as this process has it set.
//!
//! apache-avro holds its limits process-wide and keeps the first value set,
//! so every test here lowers both to the same values before it decodes
//! anything, and no other test binary sets them.

use apache_avro::util::{max_allocation_bytes, max_decode_recursion_depth};
use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
use spate_core::deser::{Deserializer, Owned};
use spate_core::error::DeserErrorKind;
use spate_test::{EmitCollector, ack_ref, raw_payload};

const ALLOCATION: usize = 1 << 20;
const DEPTH: usize = 8;

/// Lower apache-avro's limits for this process.
fn lower_limits() {
    assert_eq!(max_allocation_bytes(ALLOCATION), ALLOCATION);
    assert_eq!(max_decode_recursion_depth(DEPTH), DEPTH);
}

/// The reason `datum` is refused with under `schema`, through the value
/// deserializer and through the serde one. Both must be malformed-record
/// errors with the same reason.
fn refusal(schema: &str, datum: &[u8]) -> String {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let builder = || {
        let settings = AvroFormatConfig::raw(AvroSchemaSection::inline(schema));
        AvroFormat::new(settings, None, rt.handle()).unwrap()
    };
    let value = reason(&mut builder().value_deserializer(), datum);
    let serde = reason(
        &mut builder().serde_deserializer::<serde::de::IgnoredAny>(),
        datum,
    );
    assert_eq!(value, serde, "the value and serde paths disagree");
    value
}

fn reason<T: Send + 'static + std::fmt::Debug>(
    deser: &mut dyn Deserializer<Owned<T>>,
    datum: &[u8],
) -> String {
    let mut out = EmitCollector::<T>::new();
    match deser.deserialize(&raw_payload(datum), &ack_ref(), &mut out) {
        Err(e) if e.kind() == DeserErrorKind::Malformed => e.reason().to_owned(),
        other => panic!("expected a malformed-record error, got {other:?}"),
    }
}

/// Avro's zigzag varint encoding of a long.
fn zig(n: i64) -> Vec<u8> {
    let mut z = ((n << 1) ^ (n >> 63)).cast_unsigned();
    let mut out = Vec::new();
    while z > 0x7F {
        out.push(0x80 | (z & 0x7F) as u8);
        z >>= 7;
    }
    out.push(z as u8);
    out
}

#[test]
fn a_datum_past_the_allocation_budget_is_refused_with_the_budget() {
    lower_limits();
    // A pad of one byte per item earns the item budget in `check_datum`, and
    // each item is a record of ten `null` fields, which apache-avro charges
    // against its budget though the wire holds nothing for it.
    let fields: Vec<String> = (0..10)
        .map(|i| format!(r#"{{"name":"a{i}","type":"null"}}"#))
        .collect();
    let schema = format!(
        r#"{{"type":"record","name":"B","fields":[{{"name":"pad","type":"bytes"}},{{"name":"items","type":{{"type":"array","items":{{"type":"record","name":"I","fields":[{}]}}}}}}]}}"#,
        fields.join(",")
    );
    let items = 20_000;
    let mut datum = zig(items);
    datum.resize(datum.len() + usize::try_from(items).unwrap(), 0);
    datum.extend(zig(items));
    datum.push(0x00);
    assert_eq!(
        refusal(&schema, &datum),
        "avro datum decode failed: its values claim more than the allocation budget of \
         1048576 bytes"
    );
}

#[test]
fn a_datum_past_the_decode_depth_is_refused_with_the_depth() {
    lower_limits();
    // Arrays nested `DEPTH` deep around a `long`, one item at each level.
    let mut schema = r#""long""#.to_owned();
    for _ in 0..DEPTH {
        schema = format!(r#"{{"type":"array","items":{schema}}}"#);
    }
    let mut datum = vec![0x02; DEPTH];
    datum.push(0x00);
    datum.resize(datum.len() + DEPTH, 0x00);
    assert_eq!(
        refusal(&schema, &datum),
        "avro datum decode failed: it nests past the depth limit of 8"
    );
}
