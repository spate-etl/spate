//! Batch-sized decode corpora: Confluent-framed payloads, one writer schema
//! with the reader schemas it evolves into, a nested writer with a reader that
//! makes its nested records optional, the logical-type, recursive and
//! long-text schemas, and the poison payloads.
//!
//! Included with `#[path]` by `benches/decode_gungraun.rs`,
//! `benches/decode_paths_wall.rs`, `benches/wire_wall.rs` and by
//! `tests/bench_fixtures.rs`, which pins every corpus below. A bench target
//! is its own crate, so two targets can only agree on a workload by
//! compiling the same source.
//!
//! # Why a batch
//!
//! [`BATCH`] payloads, not one. A source hands the chain a poll batch and the
//! deserializer walks it with its schema memo, its reader schema and its
//! compiled decode spec already hot; one payload measures the first of those
//! walks, which is the least representative one. The size is chosen so
//! per-payload decode dominates the once-per-batch memo refresh, and so every
//! case, from the cheapest error return to the most expensive resolved
//! decode, lands inside the counter tier's useful range rather than in the
//! noise below it.
//!
//! # Determinism
//!
//! Every corpus is a pure function of the record index: an instruction count
//! only means something if the merge-base leg and the head leg encoded
//! byte-identical input, and those are different builds in different
//! processes. That rules out `rand` and `DefaultHasher`, and it also rules
//! out **`apache_avro`'s map encoder**: `Value::Map` is a `HashMap`, whose
//! iteration order is seeded per process, so a multi-entry map encoded
//! through `GenericDatumWriter` produces different bytes on every run. The map
//! field in [`shapes_schema`] is therefore framed here by
//! [`encode_map_of_long`] and appended to a head record that carries every
//! other field. `tests/bench_fixtures.rs` decodes the result through the
//! public API, so the hand-framing cannot drift from what the schema says.
//!
//! ## What a deterministic corpus still does not pin
//!
//! Identical input bytes do not make every count bit-identical, and it is
//! worth knowing which cases are not. A `HashMap`'s seed is drawn per
//! process, so where one is *built during the decode* the probe sequence,
//! though not the hash itself, differs between the merge-base leg and the head
//! leg with no code change at all. Three places do that: `apache-avro`'s
//! `resolve_record` builds one per record whenever a reader schema is applied,
//! its two-pass `Value` path resolves the writer schema's names into one per
//! datum, and the logical-type, map-heavy, large-map and nested-map targets hold
//! `HashMap` fields.
//!
//! Running the same binary twice moves these cases and nothing else: the
//! three resolving readers, `nested_optional_records`, `logical_types`,
//! `map_heavy`, `nested_maps` and `decode_value batch50`, each by under five
//! thousandths of a percent, `large_map` by under two hundredths of a percent,
//! and `cache_insert`, whose insert copies the cache's map, by about a tenth of
//! a percent. The writer-only reader, the recursive datum,
//! the Confluent cases and every other case come back bit-identical. Across
//! two *builds* of the same source the same cases are still the only ones
//! that move. The difference is ordinary codegen jitter, which every case is
//! exposed to and which these cases cannot be separated from.
//!
//! So the caveat is narrow: on those cases, do not read a near-zero delta as
//! exactly zero. It is not a reason to change the fixtures. Removing the
//! nondeterminism would mean giving up either the reader schema or a
//! realistic map target, which is the whole of what those cases measure.

// Each bench target compiles this module separately and uses a different
// subset of it: a target that parses framings does not decode every corpus,
// and the fixtures test reads items no bench drives. So an item dead in one
// target is live in another, and the allow is module-wide.
#![allow(dead_code, reason = "each bench target uses a different subset")]
#![expect(clippy::disallowed_types, reason = "a user decodes into std's map")]

use apache_avro::types::Value;
use apache_avro::{Decimal, Schema, Uuid};
use spate_test_support::avro_datum;
use std::collections::HashMap;

/// Payloads in one corpus, a poll batch's worth. See the module docs.
///
/// The floor is set by the cheapest case, not the most expensive one: the
/// Confluent cases that resolve to a missing schema id return before any
/// decode happens, and at half this size that case counts below the range
/// where a counter comparison is worth reading. The ceiling is the recursive
/// datum, which is two orders above it and still well inside.
pub(crate) const BATCH: usize = 2_000;

/// Epoch milliseconds every timestamp derivation counts from.
const BASE_MS: i64 = 1_772_000_000_000;

// ---------------------------------------------------------------------------
// Confluent framing
// ---------------------------------------------------------------------------

/// The schema id the stub registry serves, and the one the warm-memo corpus
/// is framed with.
pub(crate) const READY_ID: u32 = 4_211;

/// A schema id the registry answers `404` for, so it negative-caches and
/// every payload carrying it resolves to `Lookup::Failed`.
pub(crate) const POISON_ID: u32 = 4_212;

/// A schema id that is never fetched at all. The deserializer's runtime is
/// never driven, so the fetcher task never runs and the id stays
/// `Lookup::Missing` for the whole corpus.
pub(crate) const UNKNOWN_ID: u32 = 4_213;

/// [`BATCH`] flat-order datums framed under one schema id.
pub(crate) fn confluent_orders(id: u32) -> Vec<Vec<u8>> {
    order_datums()
        .iter()
        .map(|datum| spate_test::confluent_frame(id, datum))
        .collect()
}

/// The schema ids [`confluent_mixed_orders`] rotates through. All eight carry
/// `orders::SCHEMA`, so the corpus differs from a single-id one in its headers
/// and in nothing else.
pub(crate) const MIXED_IDS: [u32; 8] = [4221, 4222, 4223, 4224, 4225, 4226, 4227, 4228];

/// [`BATCH`] flat-order datums whose headers rotate through [`MIXED_IDS`].
///
/// Eight keys rather than one, so a case over it prices the map probe and the
/// `Arc` clone against the key spread a topic with several subjects produces.
pub(crate) fn confluent_mixed_orders() -> Vec<Vec<u8>> {
    order_datums()
        .iter()
        .enumerate()
        .map(|(i, datum)| spate_test::confluent_frame(MIXED_IDS[i % MIXED_IDS.len()], datum))
        .collect()
}

/// A single-object framing whose fingerprint is deliberately not the
/// configured schema's: magic `0xC3 0x01`, the fingerprint little-endian,
/// then the datum. Every payload resolves to `SchemaUnavailable`, which is
/// what a consumer sees when the producer moves to a schema its fixed
/// configuration no longer matches.
pub(crate) const STALE_FINGERPRINT: u64 = 0xDEAD_BEEF_DEAD_BEEF;

/// [`BATCH`] flat-order datums framed single-object under
/// [`STALE_FINGERPRINT`].
pub(crate) fn stale_single_object() -> Vec<Vec<u8>> {
    single_object(STALE_FINGERPRINT)
}

/// The Rabin fingerprint of `orders::SCHEMA`, the value a producer writing
/// that schema puts in the single-object header.
pub(crate) fn order_fingerprint() -> u64 {
    let schema = Schema::parse_str(crate::orders::SCHEMA).expect("order schema parses");
    let fp = schema.fingerprint::<apache_avro::rabin::Rabin>();
    let bytes: [u8; 8] = fp
        .bytes
        .as_slice()
        .try_into()
        .expect("Rabin is eight bytes");
    u64::from_le_bytes(bytes)
}

/// [`BATCH`] flat-order datums framed single-object under the schema's own
/// fingerprint, so every payload resolves and decodes.
pub(crate) fn matching_single_object() -> Vec<Vec<u8>> {
    single_object(order_fingerprint())
}

/// Frame the flat-order corpus single-object: magic `0xC3 0x01`, the
/// fingerprint little-endian, then the datum.
fn single_object(fingerprint: u64) -> Vec<Vec<u8>> {
    order_datums()
        .iter()
        .map(|datum| spate_avro::single_object_frame(fingerprint, datum))
        .collect()
}

// ---------------------------------------------------------------------------
// The flat-order corpus
// ---------------------------------------------------------------------------

/// [`BATCH`] bare datums of `orders::SCHEMA`, one per index.
///
/// The fields vary with the index rather than repeating one record: both
/// union branches occur, the tag array runs empty through three elements, and
/// the string lengths move, so the walk is not a single wire shape decoded
/// two thousand times.
pub(crate) fn order_datums() -> Vec<Vec<u8>> {
    let schema = Schema::parse_str(crate::orders::SCHEMA).expect("order schema parses");
    (0..BATCH).map(|i| order_datum(&schema, i)).collect()
}

/// The same corpus truncated mid-record, the poison-pill storm's payload.
/// Truncation, not emptiness: an empty payload is a tombstone and decodes to
/// nothing without touching the error path at all.
pub(crate) fn truncated_order_datums() -> Vec<Vec<u8>> {
    order_datums()
        .into_iter()
        .map(|mut datum| {
            datum.truncate(datum.len() / 2);
            datum
        })
        .collect()
}

fn order_datum(schema: &Schema, i: usize) -> Vec<u8> {
    let n = i as i64;
    let mut rec = apache_avro::types::Record::new(schema).expect("order schema is a record");
    rec.put("id", 900_000 + n);
    rec.put("user_id", 70_000 + (n * 7) % 5_000);
    rec.put("sku", format!("SKU-{:04}-{}", i % 10_000, size_of(i)));
    rec.put("quantity", (i % 5) as i32 + 1);
    #[expect(
        clippy::cast_precision_loss,
        reason = "a residue mod 9_999 is exactly representable"
    )]
    rec.put("unit_price", ((i % 9_999) as f64) / 100.0);
    rec.put("currency", ["GBP", "USD", "EUR"][i % 3]);
    rec.put("region", ["emea", "amer", "apac"][i % 3]);
    rec.put("channel", ["web", "app", "pos"][i % 3]);
    rec.put("created_ms", BASE_MS + n);
    rec.put("updated_ms", BASE_MS + n + 60_000);
    // Both union branches, on different periods so they do not move together.
    rec.put(
        "discount",
        if i.is_multiple_of(3) {
            Value::Union(0, Box::new(Value::Null))
        } else {
            #[expect(
                clippy::cast_precision_loss,
                reason = "a residue mod 50 is exactly representable"
            )]
            Value::Union(1, Box::new(Value::Double((i % 50) as f64 / 100.0)))
        },
    );
    rec.put(
        "coupon",
        if i.is_multiple_of(2) {
            Value::Union(0, Box::new(Value::Null))
        } else {
            Value::Union(1, Box::new(Value::String(format!("CPN-{}", i % 97))))
        },
    );
    rec.put(
        "tags",
        Value::Array(
            (0..i % 4)
                .map(|j| Value::String(format!("tag-{}", (i + j) % 16)))
                .collect(),
        ),
    );
    rec.put("priority", (i % 4) as i32);
    rec.put("note", NOTES[i % NOTES.len()]);
    avro_datum(schema, rec)
}

const NOTES: [&str; 4] = [
    "leave at the door",
    "signature required",
    "",
    "ring the bell twice and wait by the side gate",
];

fn size_of(i: usize) -> &'static str {
    ["S", "M", "L", "XL"][i % 4]
}

// ---------------------------------------------------------------------------
// Schema evolution: one writer, four readers; then a nested writer and a
// reader that makes its nested records optional
// ---------------------------------------------------------------------------

/// The writer schema every `decode_resolved` case decodes from.
pub(crate) const EVENT_WRITER: &str = r#"{"type":"record","name":"Event","fields":[
  {"name":"id","type":"int"},
  {"name":"name","type":"string"},
  {"name":"amount","type":"float"},
  {"name":"region","type":"string"},
  {"name":"ts_ms","type":"long"}]}"#;

/// Reader: the same five fields, declared in a different order. Resolution
/// has to match each writer field to a reader field by name and reorder the
/// result.
pub(crate) const EVENT_REORDERED: &str = r#"{"type":"record","name":"Event","fields":[
  {"name":"ts_ms","type":"long"},
  {"name":"region","type":"string"},
  {"name":"amount","type":"float"},
  {"name":"name","type":"string"},
  {"name":"id","type":"int"}]}"#;

/// Reader: `int`→`long` and `float`→`double`, Avro's two numeric widenings.
pub(crate) const EVENT_PROMOTED: &str = r#"{"type":"record","name":"Event","fields":[
  {"name":"id","type":"long"},
  {"name":"name","type":"string"},
  {"name":"amount","type":"double"},
  {"name":"region","type":"string"},
  {"name":"ts_ms","type":"long"}]}"#;

/// Reader: one added field the writer never wrote, filled from its default.
pub(crate) const EVENT_DEFAULTED: &str = r#"{"type":"record","name":"Event","fields":[
  {"name":"id","type":"int"},
  {"name":"name","type":"string"},
  {"name":"amount","type":"float"},
  {"name":"region","type":"string"},
  {"name":"ts_ms","type":"long"},
  {"name":"channel","type":"string","default":"web"}]}"#;

/// Reader: a renamed field carrying the old name as an alias.
///
/// **Not a bench case.** The two-pass path resolves through
/// `apache_avro::types::Value::resolve`, whose `resolve_record` matches
/// writer fields to reader fields by name only, and a reader field alias is
/// registered when the schema is parsed and then never consulted, so this
/// reader rejects every payload the other four resolve.
/// `tests/bench_fixtures.rs` pins that, so the case can be added the day the
/// dependency starts honoring it, which is also why this reader is `allow`ed
/// rather than deleted: it is the input that pin needs.
pub(crate) const EVENT_ALIASED: &str = r#"{"type":"record","name":"Event","fields":[
  {"name":"id","type":"int"},
  {"name":"label","type":"string","aliases":["name"]},
  {"name":"amount","type":"float"},
  {"name":"region","type":"string"},
  {"name":"ts_ms","type":"long"}]}"#;

/// The one decode target every `decode_resolved` case shares.
///
/// A superset of every reader shape, so the only thing that differs between
/// the five counts is the resolution rule under test; a per-reader target
/// would fold each struct's own field count into the comparison. The widths
/// are the promoted ones and serde's integer and float visitors accept the
/// narrower wire values; the two renamed halves and the defaulted field carry
/// `#[serde(default)]` because each is absent from four of the five readers.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct Evolved {
    id: i64,
    #[serde(default)]
    name: String,
    #[serde(default)]
    label: String,
    amount: f64,
    region: String,
    ts_ms: i64,
    #[serde(default)]
    channel: String,
}

/// The writer of the nested-optional case: four records, each the last field
/// of the one above it.
pub(crate) const NESTED_WRITER: &str = r#"{"type":"record","name":"Order","fields":[
  {"name":"id","type":"long"},
  {"name":"region","type":"string"},
  {"name":"customer","type":{"type":"record","name":"Customer","fields":[
    {"name":"id","type":"long"},
    {"name":"name","type":"string"},
    {"name":"address","type":{"type":"record","name":"Address","fields":[
      {"name":"city","type":"string"},
      {"name":"postcode","type":"string"},
      {"name":"geo","type":{"type":"record","name":"Geo","fields":[
        {"name":"lat","type":"double"},
        {"name":"lon","type":"double"}]}}]}}]}}]}"#;

/// Reader: [`NESTED_WRITER`] with each nested record made optional,
/// `["null", R]` with a `null` default. Every datum fills every level, so
/// three unions nest in one another below the root, and the resolution check
/// weighs each of them.
pub(crate) const NESTED_OPTIONAL: &str = r#"{"type":"record","name":"Order","fields":[
  {"name":"id","type":"long"},
  {"name":"region","type":"string"},
  {"name":"customer","default":null,"type":["null",{"type":"record","name":"Customer","fields":[
    {"name":"id","type":"long"},
    {"name":"name","type":"string"},
    {"name":"address","default":null,"type":["null",{"type":"record","name":"Address","fields":[
      {"name":"city","type":"string"},
      {"name":"postcode","type":"string"},
      {"name":"geo","default":null,"type":["null",{"type":"record","name":"Geo","fields":[
        {"name":"lat","type":"double"},
        {"name":"lon","type":"double"}]}]}]}]}]}]}]}"#;

/// [`BATCH`] bare datums of [`NESTED_WRITER`], one per index.
pub(crate) fn nested_datums() -> Vec<Vec<u8>> {
    let schema = Schema::parse_str(NESTED_WRITER).expect("nested writer schema parses");
    (0..BATCH)
        .map(|i| {
            let text = |s: String| Value::String(s);
            #[expect(
                clippy::cast_precision_loss,
                reason = "a residue mod 1_000 is exactly representable"
            )]
            let geo = Value::Record(vec![
                ("lat".into(), Value::Double((i % 1_000) as f64 / 16.0)),
                ("lon".into(), Value::Double(-((i % 700) as f64) / 8.0)),
            ]);
            let address = Value::Record(vec![
                ("city".into(), text(format!("city-{}", i % 97))),
                ("postcode".into(), text(format!("PC{:05}", i % 10_000))),
                ("geo".into(), geo),
            ]);
            let customer = Value::Record(vec![
                ("id".into(), Value::Long((i % 50_000) as i64)),
                ("name".into(), text(format!("customer-{}", i % 512))),
                ("address".into(), address),
            ]);
            let order = Value::Record(vec![
                ("id".into(), Value::Long(i as i64)),
                (
                    "region".into(),
                    text(["emea", "amer", "apac"][i % 3].into()),
                ),
                ("customer".into(), customer),
            ]);
            avro_datum(&schema, order)
        })
        .collect()
}

/// [`BATCH`] bare datums of [`EVENT_WRITER`], one per index.
pub(crate) fn event_datums() -> Vec<Vec<u8>> {
    let schema = Schema::parse_str(EVENT_WRITER).expect("event writer schema parses");
    (0..BATCH)
        .map(|i| {
            let mut rec = apache_avro::types::Record::new(&schema).expect("event is a record");
            rec.put("id", (i % 100_000) as i32);
            rec.put("name", format!("event-{}", i % 512));
            #[expect(
                clippy::cast_precision_loss,
                reason = "a residue mod 1_000 is exactly representable"
            )]
            rec.put("amount", (i % 1_000) as f32 / 8.0);
            rec.put("region", ["emea", "amer", "apac"][i % 3]);
            rec.put("ts_ms", BASE_MS + i as i64);
            avro_datum(&schema, rec)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Schema shapes: logical types, and a recursive named reference
// ---------------------------------------------------------------------------

/// Every field of the logical-type record except the trailing map, which is
/// framed separately (see the module docs on determinism).
const SHAPES_HEAD_FIELDS: &str = r#"
  {"name":"colour","type":{"type":"enum","name":"Colour","symbols":["RED","GREEN","BLUE"]}},
  {"name":"digest","type":{"type":"fixed","name":"F8","size":8}},
  {"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}},
  {"name":"balance","type":{"type":"fixed","name":"F6","size":6,"logicalType":"decimal",
    "precision":10,"scale":2}},
  {"name":"uuid","type":{"type":"string","logicalType":"uuid"}},
  {"name":"day","type":{"type":"int","logicalType":"date"}},
  {"name":"created_ms","type":{"type":"long","logicalType":"timestamp-millis"}},
  {"name":"created_us","type":{"type":"long","logicalType":"timestamp-micros"}}"#;

/// The trailing `map<long>` field.
const SHAPES_MAP_FIELD: &str = r#"{"name":"tags","type":{"type":"map","values":"long"}}"#;

fn shapes_record(fields: &str) -> String {
    format!(r#"{{"type":"record","name":"Shapes","fields":[{fields}]}}"#)
}

/// The full logical-type schema the bench decodes against.
pub(crate) fn shapes_schema() -> String {
    shapes_record(&format!("{SHAPES_HEAD_FIELDS},{SHAPES_MAP_FIELD}"))
}

/// A bytes target: a `Vec<u8>` field would route through `deserialize_seq`
/// and fail on both decode paths.
///
/// `allow` rather than `expect`: the wrapped bytes are read by
/// `tests/bench_fixtures.rs` and by nothing in the bench, and the two targets
/// compile this same source, so an `expect` would fire as unfulfilled in the
/// one that does read it.
#[derive(Debug)]
pub(crate) struct Blob(pub(crate) Vec<u8>);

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

/// The enum target, decoded from the symbol name on both paths.
#[derive(Debug, serde::Deserialize)]
pub(crate) enum Colour {
    #[serde(rename = "RED")]
    Red,
    #[serde(rename = "GREEN")]
    Green,
    #[serde(rename = "BLUE")]
    Blue,
}

/// The logical-type decode target.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct Shapes {
    pub(crate) colour: Colour,
    pub(crate) digest: Blob,
    pub(crate) price: Blob,
    pub(crate) balance: Blob,
    pub(crate) uuid: String,
    pub(crate) day: i32,
    pub(crate) created_ms: i64,
    pub(crate) created_us: i64,
    pub(crate) tags: HashMap<String, i64>,
}

/// Map entries for record `i`: one through four, so the block loop runs more
/// than once and the entry count varies across the corpus.
pub(crate) fn shape_tags(i: usize) -> Vec<(String, i64)> {
    (0..=i % 4)
        .map(|j| (format!("k{}", (i + j) % 23), ((i * 31 + j) % 5_000) as i64))
        .collect()
}

pub(crate) const MAP_HEAVY: &str = r#"{"type":"record","name":"MapHeavy","fields":[
  {"name":"tags","type":{"type":"map","values":"long"}}]}"#;

#[derive(Debug, serde::Deserialize)]
pub(crate) struct MapHeavy {
    pub(crate) tags: HashMap<String, i64>,
}

/// Entries per map, below serde's cautious reservation cap for `(String, i64)`.
pub(crate) const MAP_ENTRIES: usize = 1_024;

/// [`BATCH`] bare datums with one positive-count block of [`MAP_ENTRIES`] distinct keys.
pub(crate) fn map_heavy_datums() -> Vec<Vec<u8>> {
    (0..BATCH).map(|i| map_datum(i, MAP_ENTRIES)).collect()
}

/// Entries per large map.
pub(crate) const LARGE_MAP_ENTRIES: usize = 10_000;

/// Datums in the large-map batch: fewer than [`BATCH`], because one of them
/// costs as much to decode as ten map-heavy ones.
pub(crate) const LARGE_MAP_BATCH: usize = 20;

/// [`LARGE_MAP_BATCH`] datums of [`MAP_HEAVY`], each one block of
/// [`LARGE_MAP_ENTRIES`] distinct keys.
pub(crate) fn large_map_datums() -> Vec<Vec<u8>> {
    (0..LARGE_MAP_BATCH)
        .map(|i| map_datum(i, LARGE_MAP_ENTRIES))
        .collect()
}

pub(crate) const NESTED_MAPS: &str = r#"{"type":"record","name":"NestedMaps","fields":[
  {"name":"groups","type":{"type":"map","values":{"type":"map","values":"long"}}}]}"#;

#[derive(Debug, serde::Deserialize)]
pub(crate) struct NestedMaps {
    pub(crate) groups: HashMap<String, HashMap<String, i64>>,
}

/// Inner maps per nested datum, and entries per inner map.
pub(crate) const NESTED_OUTER: usize = 5_000;
pub(crate) const NESTED_INNER: usize = 50;

/// Datums in the nested batch. Each holds 250,000 inner entries.
pub(crate) const NESTED_BATCH: usize = 2;

/// [`NESTED_BATCH`] datums of [`NESTED_MAPS`], each one block of
/// [`NESTED_OUTER`] maps of [`NESTED_INNER`] entries.
pub(crate) fn nested_maps_datums() -> Vec<Vec<u8>> {
    (0..NESTED_BATCH)
        .map(|i| {
            let mut datum = Vec::new();
            zigzag(NESTED_OUTER as i64, &mut datum);
            for g in 0..NESTED_OUTER {
                let key = format!("g{g}");
                zigzag(key.len() as i64, &mut datum);
                datum.extend_from_slice(key.as_bytes());
                datum.extend(map_datum(i + g, NESTED_INNER));
            }
            zigzag(0, &mut datum);
            datum
        })
        .collect()
}

/// One map of `entries` distinct keys in a single positive-count block, its
/// values derived from `i`.
fn map_datum(i: usize, entries: usize) -> Vec<u8> {
    let entries: Vec<_> = (0..entries)
        .map(|j| (format!("k{j}"), ((i * 31 + j) % 5_000) as i64))
        .collect();
    let mut datum = Vec::new();
    encode_map_of_long(&mut datum, &entries);
    datum
}

/// [`BATCH`] bare datums of [`shapes_schema`], one per index.
pub(crate) fn shapes_datums() -> Vec<Vec<u8>> {
    let head = Schema::parse_str(&shapes_record(SHAPES_HEAD_FIELDS)).expect("shapes head parses");
    (0..BATCH)
        .map(|i| {
            let mut datum = avro_datum(&head, shapes_head_value(i));
            encode_map_of_long(&mut datum, &shape_tags(i));
            datum
        })
        .collect()
}

fn shapes_head_value(i: usize) -> Value {
    let n = i as i64;
    Value::Record(vec![
        (
            "colour".to_owned(),
            Value::Enum((i % 3) as u32, ["RED", "GREEN", "BLUE"][i % 3].to_owned()),
        ),
        (
            "digest".to_owned(),
            Value::Fixed(8, (n as u64).to_be_bytes().to_vec()),
        ),
        (
            "price".to_owned(),
            // Two's-complement big-endian, as a `bytes` decimal is written.
            Value::Decimal(Decimal::new(((i % 30_000) as i16).to_be_bytes()).expect("two bytes")),
        ),
        (
            "balance".to_owned(),
            // Six bytes, the fixed backing's exact width, sign-extended.
            Value::Decimal(
                Decimal::new(&i64::from(-((i % 30_000) as i32)).to_be_bytes()[2..])
                    .expect("six bytes"),
            ),
        ),
        (
            "uuid".to_owned(),
            Value::Uuid(Uuid::from_u128(
                0x0123_4567_89AB_CDEF_0000_0000_0000_0000 | i as u128,
            )),
        ),
        ("day".to_owned(), Value::Date(19_000 + (i % 365) as i32)),
        ("created_ms".to_owned(), Value::TimestampMillis(BASE_MS + n)),
        (
            "created_us".to_owned(),
            Value::TimestampMicros(BASE_MS * 1_000 + n),
        ),
    ])
}

/// Avro's binary map encoding: one block of `entries.len()` (key, value)
/// pairs, then the terminating zero count.
fn encode_map_of_long(out: &mut Vec<u8>, entries: &[(String, i64)]) {
    zigzag(entries.len() as i64, out);
    for (key, value) in entries {
        zigzag(key.len() as i64, out);
        out.extend_from_slice(key.as_bytes());
        zigzag(*value, out);
    }
    zigzag(0, out);
}

/// Avro's zig-zag varint.
fn zigzag(value: i64, out: &mut Vec<u8>) {
    let mut n = ((value << 1) ^ (value >> 63)) as u64;
    loop {
        if n & !0x7F == 0 {
            out.push(n as u8);
            return;
        }
        out.push((n as u8 & 0x7F) | 0x80);
        n >>= 7;
    }
}

/// A schema whose `next` field refers to the record by name, so every level
/// of the datum costs the decode spec's named-type lookup.
pub(crate) const LONG_LIST: &str = r#"{"type":"record","name":"LongList","fields":[
  {"name":"value","type":"long"},
  {"name":"next","type":["null","LongList"]}]}"#;

/// Nodes in each [`LONG_LIST`] datum. A node costs two levels of the datum
/// path's depth guard (the union, then the record it wraps), so this stays
/// comfortably inside the guard's limit while still walking a chain rather
/// than a pair.
pub(crate) const LIST_NODES: usize = 32;

/// The recursive decode target.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct LongList {
    pub(crate) value: i64,
    pub(crate) next: Option<Box<LongList>>,
}

/// [`BATCH`] bare datums of [`LONG_LIST`], each [`LIST_NODES`] long.
pub(crate) fn long_list_datums() -> Vec<Vec<u8>> {
    let schema = Schema::parse_str(LONG_LIST).expect("long list schema parses");
    (0..BATCH)
        .map(|i| {
            let mut node = Value::Record(vec![
                ("value".to_owned(), Value::Long((i * LIST_NODES) as i64)),
                ("next".to_owned(), Value::Union(0, Box::new(Value::Null))),
            ]);
            for depth in 1..LIST_NODES {
                node = Value::Record(vec![
                    (
                        "value".to_owned(),
                        Value::Long((i * LIST_NODES + depth) as i64),
                    ),
                    ("next".to_owned(), Value::Union(1, Box::new(node))),
                ]);
            }
            avro_datum(&schema, node)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Long and non-ASCII strings
// ---------------------------------------------------------------------------

/// Two strings per record, each long enough for UTF-8 validation to work in
/// 64-byte SIMD blocks. Every other corpus holds strings under 64 bytes.
pub(crate) const LONG_TEXT: &str = r#"{"type":"record","name":"LongText","fields":[
  {"name":"ascii","type":"string"},
  {"name":"two_byte","type":"string"}]}"#;

/// Bytes in each `ascii` field.
pub(crate) const ASCII_BYTES: usize = 256;

/// Bytes in each `two_byte` field, every character two bytes long.
pub(crate) const TWO_BYTE_BYTES: usize = 64;

const _: () = assert!(
    ASCII_BYTES >= 64 && TWO_BYTE_BYTES >= 64,
    "a field under 64 bytes measures the short-string path the other corpora already cover"
);

/// The text the `ascii` fields are cut from.
const ASCII_SOURCE: &str = "The parcel was left with the neighbour at number twelve. ";

/// The first of the 25 lowercase Greek letters the `two_byte` fields cycle
/// through, `α` to `ω`, each two bytes in UTF-8.
const FIRST_GREEK: u32 = 0x03B1;

#[derive(Debug, serde::Deserialize)]
pub(crate) struct LongText {
    pub(crate) ascii: String,
    pub(crate) two_byte: String,
}

/// [`BATCH`] bare datums of [`LONG_TEXT`], each field starting at a point
/// that moves with the index.
pub(crate) fn long_text_datums() -> Vec<Vec<u8>> {
    let schema = Schema::parse_str(LONG_TEXT).expect("long text schema parses");
    (0..BATCH)
        .map(|i| {
            let ascii: String = ASCII_SOURCE
                .chars()
                .cycle()
                .skip(i % ASCII_SOURCE.len())
                .take(ASCII_BYTES)
                .collect();
            let two_byte: String = (0..TWO_BYTE_BYTES / 2)
                .map(|j| char::from_u32(FIRST_GREEK + ((i + j) % 25) as u32).expect("Greek"))
                .collect();
            let record = Value::Record(vec![
                ("ascii".to_owned(), Value::String(ascii)),
                ("two_byte".to_owned(), Value::String(two_byte)),
            ]);
            avro_datum(&schema, record)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Corpus digest
// ---------------------------------------------------------------------------

/// FNV-1a over every byte of a corpus, in order, with the payload lengths
/// folded in. `tests/bench_fixtures.rs` pins the result: two calls in one
/// process only prove the generator is pure, and the property the benches
/// need is that the corpus is identical *across revisions*, because the
/// merge-base leg and the head leg run different builds.
///
/// `allow` rather than `expect`, for the reason given on [`Blob`].
pub(crate) fn digest(corpus: &[Vec<u8>]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut fold = |byte: u8| {
        h ^= u64::from(byte);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    };
    for payload in corpus {
        for byte in (payload.len() as u64).to_le_bytes() {
            fold(byte);
        }
        for byte in payload {
            fold(*byte);
        }
    }
    h
}
