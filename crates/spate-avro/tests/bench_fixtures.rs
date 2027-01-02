//! The bench corpora are reproducible, and decode the way the benches claim.
//!
//! An instruction count only means something if both legs of a comparison ran
//! on byte-identical input, so "the corpus is a pure function of the index" is
//! a property worth a test rather than an assumption. The benches themselves
//! cannot carry it: they need Linux, valgrind and a matching runner. This runs
//! everywhere `cargo test` does.
//!
//! It also carries the fixtures' semantics. Every batch case asserts that its
//! whole corpus decodes, or that none of it does; a corpus that silently
//! flipped would re-baseline the case rather than fail it, and here that
//! failure arrives on the pull request instead of after the fact. The
//! hand-framed map and the reader schemas get the same treatment: each is
//! decoded through the public API and checked against what the schema says,
//! so neither the framing nor a resolution rule can silently stop doing what
//! its case is named for, including the field-alias rule, which does not
//! work and is pinned as such.

use spate_avro::{
    AvroFormat, AvroFormatConfig, AvroSchemaSection, AvroValue, SchemaRegistryStoreConfig,
};
use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, EmitRecord, RecFamily};
use spate_core::record::{Flow, Record};
use spate_test::{EmitCollector, raw_payload};
use std::time::Duration;

#[path = "../benches/support/batches.rs"]
mod batches;
#[path = "../benches/support/corpora.rs"]
mod corpora;
#[path = "../benches/support/orders.rs"]
mod orders;
#[path = "../benches/support/registry_stub.rs"]
mod registry_stub;

use registry_stub::{StubRegistry, Warm};

/// A runtime that can drive a registry fetch. Only the stub test needs one.
fn io_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// The runtime a raw-mode builder is handed: it hosts a fetcher that raw mode
/// never uses, so it needs no drivers. Built without them because these
/// helpers make one per call, and a driver-enabled runtime leaves a blocking
/// pool winding down behind every one of them.
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

fn builder(settings: &AvroFormatConfig, rt: &tokio::runtime::Runtime) -> AvroFormat {
    AvroFormat::new(settings.clone(), None, rt.handle()).unwrap()
}

/// A `confluent` builder reading the registry at `url`.
fn confluent_builder(
    settings: &AvroFormatConfig,
    url: &str,
    rt: &tokio::runtime::Runtime,
) -> AvroFormat {
    let registry = SchemaRegistryStoreConfig::new(url);
    AvroFormat::new(settings.clone(), Some(registry), rt.handle()).unwrap()
}

fn raw_settings(schema: &str, reader: Option<&str>) -> AvroFormatConfig {
    let mut config = AvroFormatConfig::raw(AvroSchemaSection::inline(schema));
    config.reader_schema = reader.map(AvroSchemaSection::inline);
    config
}

/// How many of a corpus decode, and how many fail, the pair every batch
/// case's `decodes` flag claims.
fn outcomes<F, D>(mut deser: D, payloads: &[Vec<u8>]) -> (usize, usize)
where
    F: RecFamily,
    D: Deserializer<F>,
{
    let (ack, _rx) = AckRef::test_pair();
    let mut sink = orders::Sink(0);
    let mut ok = 0;
    let mut err = 0;
    for payload in payloads {
        if deser
            .deserialize(&raw_payload(payload), &ack, &mut sink)
            .is_ok()
        {
            ok += 1;
        } else {
            err += 1;
        }
    }
    (ok, err)
}

/// Decode one payload into `T` through the single-pass path.
fn decode_one_datum<T>(schema: &str, payload: &[u8]) -> T
where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    let rt = runtime();
    let mut deser = builder(&raw_settings(schema, None), &rt)
        .serde_datum_deserializer::<T>()
        .unwrap();
    let (ack, _rx) = AckRef::test_pair();
    let mut out = EmitCollector::<T>::new();
    deser
        .deserialize(&raw_payload(payload), &ack, &mut out)
        .unwrap();
    assert_eq!(out.records.len(), 1);
    out.records.pop().unwrap().payload
}

/// Decode one payload into an [`AvroValue`] through the two-pass path,
/// optionally resolved into a reader schema.
fn decode_one_value(schema: &str, reader: Option<&str>, payload: &[u8]) -> AvroValue {
    let rt = runtime();
    let mut deser = builder(&raw_settings(schema, reader), &rt).value_deserializer();
    let (ack, _rx) = AckRef::test_pair();
    let mut out = EmitCollector::<AvroValue>::new();
    deser
        .deserialize(&raw_payload(payload), &ack, &mut out)
        .unwrap();
    assert_eq!(out.records.len(), 1);
    out.records.pop().unwrap().payload
}

fn field<'a>(value: &'a AvroValue, name: &str) -> &'a AvroValue {
    let AvroValue::Record(fields) = value else {
        panic!("expected a record, got {value:?}");
    };
    &fields
        .iter()
        .find(|(n, _)| n == name)
        .unwrap_or_else(|| panic!("no field {name} in {fields:?}"))
        .1
}

// ---------------------------------------------------------------------------
// Reproducibility
// ---------------------------------------------------------------------------

#[test]
fn the_corpora_are_reproducible() {
    assert_eq!(
        corpora::digest(&corpora::order_datums()),
        corpora::digest(&corpora::order_datums())
    );
    assert_eq!(
        corpora::digest(&corpora::shapes_datums()),
        corpora::digest(&corpora::shapes_datums())
    );
}

/// Two calls in one process only prove the generator is pure. The property
/// the benches need is stronger: that the corpus is the same *across
/// revisions*, since a merge-base leg and a head leg run different builds.
/// The digest is the witness: any edit to a derivation, a schema, a batch
/// size or an encoder moves it, and moving it silently would re-baseline
/// every recorded count for the case it feeds.
#[test]
fn the_corpora_are_pinned_across_revisions() {
    let mut drifted: Vec<String> = Vec::new();
    for (name, digest, want) in [
        (
            "order_datums",
            corpora::digest(&corpora::order_datums()),
            0x38c9_8ced_fdf4_47b1u64,
        ),
        (
            "truncated_order_datums",
            corpora::digest(&corpora::truncated_order_datums()),
            0x95ba_6447_27d2_47e3,
        ),
        (
            "confluent_orders",
            corpora::digest(&corpora::confluent_orders(corpora::READY_ID)),
            0xb017_5c6b_afbe_2fff,
        ),
        (
            "stale_single_object",
            corpora::digest(&corpora::stale_single_object()),
            0xefd4_d6fa_5ab3_e7a1,
        ),
        (
            "event_datums",
            corpora::digest(&corpora::event_datums()),
            0x0a08_f98e_1525_2b3c,
        ),
        (
            "nested_datums",
            corpora::digest(&corpora::nested_datums()),
            0x0446_6885_45a5_54f7,
        ),
        (
            "shapes_datums",
            corpora::digest(&corpora::shapes_datums()),
            0x8f3e_6856_dd5e_c3b2,
        ),
        (
            "map_heavy_datums",
            corpora::digest(&corpora::map_heavy_datums()),
            0x6449_d318_7635_dc71,
        ),
        (
            "large_map_datums",
            corpora::digest(&corpora::large_map_datums()),
            0x02d4_c6d3_39ca_ab65,
        ),
        (
            "nested_maps_datums",
            corpora::digest(&corpora::nested_maps_datums()),
            0xded3_bee7_1928_ad01,
        ),
        (
            "long_list_datums",
            corpora::digest(&corpora::long_list_datums()),
            0x77ba_abca_3240_c9a5,
        ),
        (
            "matching_single_object",
            corpora::digest(&corpora::matching_single_object()),
            0x44c0_67e1_7827_c069,
        ),
        (
            "confluent_mixed_orders",
            corpora::digest(&corpora::confluent_mixed_orders()),
            0x5c0d_7feb_cb20_77b3,
        ),
        (
            "order_batches",
            corpora::digest(&batches::order_batches()),
            0x9db5_1177_0fd1_9e1f,
        ),
        (
            "long_text_datums",
            corpora::digest(&corpora::long_text_datums()),
            0xe14b_3d17_6dc7_5bdd,
        ),
    ] {
        // Collected rather than asserted one at a time: a change to a shared
        // derivation moves several corpora at once, and re-running the test
        // per corpus to discover that is a waste of a maintainer's afternoon.
        if digest != want {
            drifted.push(format!("{name}: {digest:#018x} (pinned {want:#018x})"));
        }
    }
    assert!(
        drifted.is_empty(),
        "corpora drifted from their pinned digests — if that is intended, \
         every recorded count for the cases they feed is against a different \
         corpus:\n  {}",
        drifted.join("\n  ")
    );
}

// ---------------------------------------------------------------------------
// The corpora decode the way their cases assert
// ---------------------------------------------------------------------------

#[test]
fn the_decoding_corpora_decode_in_full() {
    let rt = runtime();

    let events = corpora::event_datums();
    for reader in [
        None,
        Some(corpora::EVENT_REORDERED),
        Some(corpora::EVENT_PROMOTED),
        Some(corpora::EVENT_DEFAULTED),
    ] {
        let deser = builder(&raw_settings(corpora::EVENT_WRITER, reader), &rt)
            .serde_deserializer::<corpora::Evolved>();
        assert_eq!(
            outcomes(deser, &events),
            (corpora::BATCH, 0),
            "the evolution corpus stopped resolving into {reader:?}"
        );
    }

    let deser = builder(
        &raw_settings(corpora::NESTED_WRITER, Some(corpora::NESTED_OPTIONAL)),
        &rt,
    )
    .value_deserializer();
    assert_eq!(
        outcomes(deser, &corpora::nested_datums()),
        (corpora::BATCH, 0),
        "the nested corpus stopped resolving into the optional reader"
    );

    let shapes_schema = corpora::shapes_schema();
    let deser = builder(&raw_settings(&shapes_schema, None), &rt)
        .serde_datum_deserializer::<corpora::Shapes>()
        .unwrap();
    assert_eq!(
        outcomes(deser, &corpora::shapes_datums()),
        (corpora::BATCH, 0)
    );

    let deser = builder(&raw_settings(corpora::LONG_LIST, None), &rt)
        .serde_datum_deserializer::<corpora::LongList>()
        .unwrap();
    assert_eq!(
        outcomes(deser, &corpora::long_list_datums()),
        (corpora::BATCH, 0),
        "a {}-node list no longer decodes; the datum path's depth guard is \
         the first thing to check",
        corpora::LIST_NODES
    );

    let deser = builder(&raw_settings(corpora::LONG_TEXT, None), &rt)
        .serde_datum_deserializer::<corpora::LongText>()
        .unwrap();
    assert_eq!(
        outcomes(deser, &corpora::long_text_datums()),
        (corpora::BATCH, 0)
    );
}

/// The batch corpus decodes on every path a case drives it through, including
/// the borrowed one, which is the only target that reaches `datum_deserializer`.
#[test]
fn the_batch_corpus_decodes_on_every_path() {
    let rt = runtime();
    let payloads = batches::order_batches();
    let settings = raw_settings(batches::BATCH_SCHEMA, None);
    let want = (
        usize::try_from(batches::BATCHES).expect("batch count fits usize"),
        0,
    );

    let deser = builder(&settings, &rt).value_deserializer();
    assert_eq!(outcomes(deser, &payloads), want, "the value path");

    let deser = builder(&settings, &rt).serde_deserializer::<batches::OrderPlaced>();
    assert_eq!(outcomes(deser, &payloads), want, "the two-pass typed path");

    let deser = builder(&settings, &rt)
        .serde_datum_deserializer::<batches::OrderPlaced>()
        .unwrap();
    assert_eq!(outcomes(deser, &payloads), want, "the single-pass path");

    let deser = builder(&settings, &rt)
        .datum_deserializer::<batches::BatchRefFam>()
        .unwrap();
    assert_eq!(outcomes(deser, &payloads), want, "the borrowed path");
}

/// The two `lib_*_read_deser` cases drive `apache-avro`'s own single-pass
/// route over the bench corpora. It emits each writer-schema field under that
/// field's name, so a target whose field is *renamed* stops decoding, and it
/// refuses target types the two-pass route accepts. Whether a corpus reaches
/// it is therefore a property of the fixture rather than of the harness. A
/// bench run asserts that by panicking on a machine that runs benches; this
/// asserts it everywhere `cargo test` does.
///
/// Each payload is asserted to be consumed whole, so a target that decoded
/// only a prefix would fail here rather than report a shorter region.
#[test]
fn the_corpora_decode_on_apache_avros_single_pass_route() {
    use apache_avro::reader::datum::GenericDatumReader;

    let flat_schema = apache_avro::Schema::parse_str(orders::SCHEMA).unwrap();
    let reader = GenericDatumReader::builder(&flat_schema).build().unwrap();
    let flat = corpora::order_datums();
    assert_eq!(flat.len(), corpora::BATCH);
    for payload in &flat {
        let mut cursor = payload.as_slice();
        let _: orders::Order = reader
            .read_deser(&mut cursor)
            .expect("the flat corpus decodes on the single-pass library route");
        assert!(cursor.is_empty(), "the datum was not consumed whole");
    }

    let batch_schema = apache_avro::Schema::parse_str(batches::BATCH_SCHEMA).unwrap();
    let reader = GenericDatumReader::builder(&batch_schema).build().unwrap();
    let batches = batches::order_batches();
    assert_eq!(batches.len(), usize::try_from(batches::BATCHES).unwrap());
    for payload in &batches {
        let mut cursor = payload.as_slice();
        let decoded: batches::OrderPlaced = reader
            .read_deser(&mut cursor)
            .expect("the batch corpus decodes on the single-pass library route");
        assert!(cursor.is_empty(), "the datum was not consumed whole");
        assert_eq!(
            decoded.lines.len(),
            usize::try_from(batches::LINES_PER_BATCH).unwrap()
        );
    }
}

/// The flatten both bench arms drive drops the same lines whichever record it
/// walks. The two are separate traversals — one positional over the decoded
/// tree, one over the typed record — so a change to either alone would make
/// the pair of cases measure different work under one name.
#[test]
fn both_flattens_emit_the_same_rows() {
    let rt = runtime();
    let payloads = batches::order_batches();
    let settings = raw_settings(batches::BATCH_SCHEMA, None);
    let schema = apache_avro::Schema::parse_str(batches::BATCH_SCHEMA).unwrap();
    let reader = apache_avro::reader::datum::GenericDatumReader::builder(&schema)
        .build()
        .unwrap();

    let mut from_value = 0u64;
    let mut from_typed = 0u64;
    for payload in &payloads {
        let value = reader.read_value(&mut payload.as_slice()).unwrap();
        batches::flatten_value(&value, |_| from_value += 1);
    }

    let mut deser = builder(&settings, &rt)
        .datum_deserializer::<batches::BatchRefFam>()
        .unwrap();
    let (ack, _rx) = AckRef::test_pair();
    struct Count(u64);
    impl<'buf> EmitRecord<'buf, batches::OrderPlacedRef<'buf>> for Count {
        fn emit(&mut self, rec: Record<batches::OrderPlacedRef<'buf>>) -> Flow {
            batches::flatten_typed(&rec.payload, |_| self.0 += 1);
            Flow::Continue
        }
    }
    let mut sink = Count(0);
    for payload in &payloads {
        deser
            .deserialize(&raw_payload(payload), &ack, &mut sink)
            .unwrap();
    }
    from_typed += sink.0;

    assert_eq!(
        from_value, from_typed,
        "the two flattens no longer drop the same lines"
    );
    assert!(
        from_value > 0 && from_value < batches::LINES,
        "the flatten emitted {from_value} of {} lines; it is meant to drop \
         some and keep some, so a case over it measures a filter rather than \
         a pass-through or an empty loop",
        batches::LINES
    );
}

#[test]
fn the_poison_corpora_fail_on_every_payload() {
    let rt = runtime();
    let truncated = corpora::truncated_order_datums();

    let deser = builder(&raw_settings(orders::SCHEMA, None), &rt)
        .serde_datum_deserializer::<orders::Order>()
        .unwrap();
    assert_eq!(outcomes(deser, &truncated), (0, corpora::BATCH));

    let deser =
        builder(&raw_settings(orders::SCHEMA, None), &rt).serde_deserializer::<orders::Order>();
    assert_eq!(outcomes(deser, &truncated), (0, corpora::BATCH));

    let single_object = AvroFormatConfig::single_object(AvroSchemaSection::inline(orders::SCHEMA));
    let deser = builder(&single_object, &rt).value_deserializer();
    assert_eq!(
        outcomes(deser, &corpora::stale_single_object()),
        (0, corpora::BATCH),
        "the stale fingerprint now matches the configured schema, so the case \
         measures a successful decode instead of the mismatch"
    );
}

/// The single-payload corpora `benches/support/orders.rs` has carried since
/// the bench was written, pinned the same way.
#[test]
fn the_single_payload_fixtures_still_decode_and_fail_as_documented() {
    let rt = runtime();
    let b = builder(&raw_settings(orders::SCHEMA, None), &rt);
    assert_eq!(
        outcomes(b.value_deserializer(), &[orders::order_datum()]),
        (1, 0)
    );
    assert_eq!(
        outcomes(b.value_deserializer(), &[orders::malformed_datum()]),
        (0, 1),
        "the malformed fixture decodes cleanly, so the error-path case is \
         counting the happy path"
    );

    let batch = decode_one_value(orders::BATCH_SCHEMA, None, &orders::batch_datum());
    let AvroValue::Array(lines) = field(&batch, "lines") else {
        panic!("lines is not an array");
    };
    assert_eq!(lines.len() as u64, orders::BATCH_LINES);

    // The array's element *types* are the workload the counted tier compares
    // against, so pin them rather than only their count. A rename may move the
    // field names freely; changing a `long` to an `int` here would move the
    // instruction baseline with nothing else to say it had.
    let AvroValue::Record(fields) = &lines[0] else {
        panic!("a line is not a record");
    };
    let shape: Vec<&str> = fields
        .iter()
        .map(|(_, v)| match v {
            AvroValue::String(_) => "string",
            AvroValue::Long(_) => "long",
            AvroValue::Int(_) => "int",
            other => panic!("unexpected line field {other:?}"),
        })
        .collect();
    assert_eq!(
        shape,
        ["string", "long", "string"],
        "the batch fixture's element types are the measured workload"
    );
}

// ---------------------------------------------------------------------------
// The fixtures mean what their names say
// ---------------------------------------------------------------------------

/// `Value::Map` is a `HashMap`, so a multi-entry map encoded through
/// `GenericDatumWriter` produces different bytes on every run. The corpus frames
/// the map itself; this is what proves the framing agrees with the schema.
#[test]
#[expect(clippy::disallowed_types, reason = "a user decodes into std's map")]
fn the_hand_framed_map_decodes_to_its_entries() {
    let schema = corpora::shapes_schema();
    let datums = corpora::shapes_datums();
    for i in [0usize, 1, 2, 3, 17, corpora::BATCH - 1] {
        let decoded: corpora::Shapes = decode_one_datum(&schema, &datums[i]);
        let want: std::collections::HashMap<String, i64> =
            corpora::shape_tags(i).into_iter().collect();
        assert_eq!(decoded.tags, want, "record {i}'s map framing drifted");
    }
    // Not every record carries the same number of entries, or the map's
    // block loop is a constant.
    let sizes: std::collections::HashSet<usize> =
        (0..8).map(|i| corpora::shape_tags(i).len()).collect();
    assert!(sizes.len() > 1, "every map has the same entry count");
}

/// The map-heavy corpus decodes in full and carries [`corpora::MAP_ENTRIES`]
/// distinct entries in one block.
#[test]
fn the_map_heavy_corpus_decodes_one_block_of_distinct_entries() {
    let datums = corpora::map_heavy_datums();
    assert_eq!(datums.len(), corpora::BATCH);
    for i in [0, 1, 17, corpora::BATCH - 1] {
        assert_eq!(&datums[i][..2], &[0x80, 0x10]); // Positive count of 1,024.
        assert_eq!(datums[i].last(), Some(&0));
        let decoded: corpora::MapHeavy = decode_one_datum(corpora::MAP_HEAVY, &datums[i]);
        assert_eq!(decoded.tags.len(), corpora::MAP_ENTRIES);
        for j in 0..corpora::MAP_ENTRIES {
            assert_eq!(
                decoded.tags[&format!("k{j}")],
                ((i * 31 + j) % 5_000) as i64
            );
        }
    }
    let rt = runtime();
    let deser = builder(&raw_settings(corpora::MAP_HEAVY, None), &rt)
        .serde_datum_deserializer::<corpora::MapHeavy>()
        .unwrap();
    assert_eq!(outcomes(deser, &datums), (corpora::BATCH, 0));
}

/// The large-map corpus decodes in full, each datum to
/// [`corpora::LARGE_MAP_ENTRIES`] distinct entries.
#[test]
fn the_large_map_corpus_decodes_every_entry() {
    let datums = corpora::large_map_datums();
    assert_eq!(datums.len(), corpora::LARGE_MAP_BATCH);
    for (i, datum) in datums.iter().enumerate() {
        let decoded: corpora::MapHeavy = decode_one_datum(corpora::MAP_HEAVY, datum);
        assert_eq!(decoded.tags.len(), corpora::LARGE_MAP_ENTRIES);
        for j in [0, 1, corpora::LARGE_MAP_ENTRIES - 1] {
            assert_eq!(
                decoded.tags[&format!("k{j}")],
                ((i * 31 + j) % 5_000) as i64
            );
        }
    }
}

/// The nested corpus decodes in full, each datum to [`corpora::NESTED_OUTER`]
/// maps of [`corpora::NESTED_INNER`] distinct entries.
#[test]
fn the_nested_maps_corpus_decodes_every_inner_map() {
    let datums = corpora::nested_maps_datums();
    assert_eq!(datums.len(), corpora::NESTED_BATCH);
    for (i, datum) in datums.iter().enumerate() {
        let decoded: corpora::NestedMaps = decode_one_datum(corpora::NESTED_MAPS, datum);
        assert_eq!(decoded.groups.len(), corpora::NESTED_OUTER);
        for g in 0..corpora::NESTED_OUTER {
            let inner = &decoded.groups[&format!("g{g}")];
            assert_eq!(inner.len(), corpora::NESTED_INNER);
            assert_eq!(inner["k49"], (((i + g) * 31 + 49) % 5_000) as i64);
        }
    }
}

#[test]
fn the_logical_type_fixture_carries_every_shape_it_names() {
    let schema = corpora::shapes_schema();
    let decoded: corpora::Shapes = decode_one_datum(&schema, &corpora::shapes_datums()[1]);
    assert_eq!(decoded.digest.0.len(), 8, "the fixed field lost its width");
    assert_eq!(
        decoded.balance.0.len(),
        6,
        "the fixed decimal lost its width"
    );
    assert!(!decoded.price.0.is_empty(), "the bytes decimal is empty");
    assert_eq!(
        decoded.uuid.len(),
        36,
        "the uuid did not decode to its canonical form: {}",
        decoded.uuid
    );
    assert!(decoded.created_us > decoded.created_ms);
}

/// A field that lost its length, or a two-byte field that turned ASCII,
/// would leave the long-text case measuring the short ASCII strings every
/// other case already decodes.
#[test]
fn the_long_text_fixture_holds_long_ascii_and_two_byte_strings() {
    for datum in &corpora::long_text_datums() {
        let decoded: corpora::LongText = decode_one_datum(corpora::LONG_TEXT, datum);
        assert_eq!(decoded.ascii.len(), corpora::ASCII_BYTES);
        assert!(decoded.ascii.is_ascii(), "{}", decoded.ascii);
        assert_eq!(decoded.two_byte.len(), corpora::TWO_BYTE_BYTES);
        assert!(
            decoded.two_byte.chars().all(|c| c.len_utf8() == 2),
            "{}",
            decoded.two_byte
        );
    }
}

#[test]
fn the_recursive_fixture_is_a_chain_not_a_pair() {
    let decoded: corpora::LongList =
        decode_one_datum(corpora::LONG_LIST, &corpora::long_list_datums()[0]);
    let mut nodes = 1;
    let mut node = &decoded;
    while let Some(next) = &node.next {
        node = next;
        nodes += 1;
    }
    assert_eq!(nodes, corpora::LIST_NODES);
}

/// The deserializer resolves a decoded value itself. Each evolution reader
/// gives the value apache-avro's own reader gives when it holds the reader
/// schema.
#[test]
fn the_evolution_readers_resolve_as_apache_avro_resolves_them() {
    let writer = apache_avro::Schema::parse_str(corpora::EVENT_WRITER).unwrap();
    for reader in [
        corpora::EVENT_REORDERED,
        corpora::EVENT_PROMOTED,
        corpora::EVENT_DEFAULTED,
    ] {
        let schema = apache_avro::Schema::parse_str(reader).unwrap();
        let upstream = apache_avro::reader::datum::GenericDatumReader::builder(&writer)
            .reader_schema(&schema)
            .build()
            .unwrap();
        for datum in &corpora::event_datums()[..50] {
            assert_eq!(
                decode_one_value(corpora::EVENT_WRITER, Some(reader), datum),
                upstream.read_value(&mut &datum[..]).unwrap(),
            );
        }
    }
}

/// The nested-optional reader gives the value apache-avro's own reader
/// gives, and that value holds a union inside a union inside a union, which
/// is what makes the case reach the resolution check's union weighing.
#[test]
fn the_nested_optional_reader_resolves_as_apache_avro_and_nests_three_unions() {
    let writer = apache_avro::Schema::parse_str(corpora::NESTED_WRITER).unwrap();
    let reader = apache_avro::Schema::parse_str(corpora::NESTED_OPTIONAL).unwrap();
    let upstream = apache_avro::reader::datum::GenericDatumReader::builder(&writer)
        .reader_schema(&reader)
        .build()
        .unwrap();
    let datums = corpora::nested_datums();
    for datum in &datums[..50] {
        assert_eq!(
            decode_one_value(
                corpora::NESTED_WRITER,
                Some(corpora::NESTED_OPTIONAL),
                datum
            ),
            upstream.read_value(&mut &datum[..]).unwrap(),
        );
    }

    let mut value = decode_one_value(
        corpora::NESTED_WRITER,
        Some(corpora::NESTED_OPTIONAL),
        &datums[3],
    );
    let mut unions = 0;
    for name in ["customer", "address", "geo"] {
        let AvroValue::Union(1, inner) = field(&value, name) else {
            panic!("{name} is not the record branch of its union: {value:?}");
        };
        value = (**inner).clone();
        unions += 1;
    }
    assert_eq!(unions, 3);
    assert!(matches!(field(&value, "lat"), AvroValue::Double(_)));
}

/// Each reader schema has to apply its rule. An alias that silently
/// stopped resolving, or a default that stopped being filled, would leave the
/// case measuring plain identity resolution under an evolution name.
#[test]
fn each_reader_schema_resolves_its_rule() {
    let datum = &corpora::event_datums()[3];
    let writer = corpora::EVENT_WRITER;

    let plain = decode_one_value(writer, None, datum);
    let AvroValue::Record(fields) = &plain else {
        panic!("expected a record");
    };
    let order: Vec<&str> = fields.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(order, ["id", "name", "amount", "region", "ts_ms"]);

    let reordered = decode_one_value(writer, Some(corpora::EVENT_REORDERED), datum);
    let AvroValue::Record(fields) = &reordered else {
        panic!("expected a record");
    };
    let order: Vec<&str> = fields.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        order,
        ["ts_ms", "region", "amount", "name", "id"],
        "the reader schema no longer reorders the resolved record"
    );

    let promoted = decode_one_value(writer, Some(corpora::EVENT_PROMOTED), datum);
    assert!(
        matches!(field(&promoted, "id"), AvroValue::Long(_)),
        "int did not promote to long: {:?}",
        field(&promoted, "id")
    );
    assert!(
        matches!(field(&promoted, "amount"), AvroValue::Double(_)),
        "float did not promote to double"
    );

    let defaulted = decode_one_value(writer, Some(corpora::EVENT_DEFAULTED), datum);
    assert_eq!(
        field(&defaulted, "channel"),
        &AvroValue::String("web".to_owned()),
        "the added field was not filled from its default"
    );
}

/// Why the evolution group has no reader that renames a field.
///
/// The two-pass path resolves through `apache_avro::types::Value::resolve`.
/// Its `resolve_record` matches a writer field to a reader field by the
/// reader field's *name* alone: a reader field alias is registered in the
/// record's lookup table when the schema is parsed, and then never consulted
/// during resolution. A reader that renames a field and carries the old name
/// as an alias therefore rejects every payload, rather than resolving it.
///
/// This is pinned rather than worked around so that a dependency bump which
/// starts honoring a field alias fails this test instead of passing silently.
/// When one does, the bench gains the case it is missing and the crate's
/// documentation gains the rule.
#[test]
fn a_reader_field_alias_does_not_resolve() {
    let rt = runtime();
    let datum = &corpora::event_datums()[3];
    let mut deser = builder(
        &raw_settings(corpora::EVENT_WRITER, Some(corpora::EVENT_ALIASED)),
        &rt,
    )
    .value_deserializer();
    let (ack, _rx) = AckRef::test_pair();
    let mut out = EmitCollector::<AvroValue>::new();
    let err = deser
        .deserialize(&raw_payload(datum), &ack, &mut out)
        .expect_err("a reader field alias resolves after all");
    assert!(
        err.to_string().contains("label"),
        "expected the renamed field to be reported missing, got {err}"
    );
}

#[test]
fn the_confluent_corpus_carries_the_wire_header() {
    let framed = corpora::confluent_orders(corpora::READY_ID);
    let (id, datum) = spate_avro::parse_confluent(&framed[7]).unwrap();
    assert_eq!(id, corpora::READY_ID);
    assert_eq!(datum, corpora::order_datums()[7].as_slice());
}

// ---------------------------------------------------------------------------
// The Confluent warm-up
// ---------------------------------------------------------------------------

/// The Confluent cases reach a warm cache through the public API: a stub
/// registry on a loopback socket, driven once in setup. Everything below runs
/// in the bench's `#[bench]` argument expression, where a failure surfaces as
/// a bench that dies under valgrind on a machine most contributors do not
/// have, so it is exercised here, under plain `cargo test`, first.
#[test]
fn the_stub_registry_warms_a_ready_and_a_poisoned_id() {
    let stub = StubRegistry::start(&[(corpora::READY_ID, orders::SCHEMA)]);
    let mut settings = AvroFormatConfig::confluent();
    settings.negative_cache_ttl = Duration::from_secs(3_600);
    let rt = io_runtime();
    let b = confluent_builder(&settings, &stub.url(), &rt);
    let (ack, _rx) = AckRef::test_pair();

    let ready = corpora::confluent_orders(corpora::READY_ID);
    let mut deser = b.value_deserializer();
    let mut sink = orders::Sink(0);
    registry_stub::warm(&mut deser, &rt, &ack, &mut sink, &ready[0], Warm::Ready);
    // Warmed: the whole corpus now decodes without the runtime running again.
    assert_eq!(outcomes(deser, &ready[..64]), (64, 0));

    let poisoned = corpora::confluent_orders(corpora::POISON_ID);
    let mut deser = b.value_deserializer();
    registry_stub::warm(
        &mut deser,
        &rt,
        &ack,
        &mut sink,
        &poisoned[0],
        Warm::Poisoned,
    );
    assert_eq!(outcomes(deser, &poisoned[..64]), (0, 64));

    stub.shutdown();
}

/// The `unknown_schema_id` rig drives an undriven runtime on purpose: the
/// fetcher never polls, so the id stays missing and nothing opens a socket.
/// The URL points at a port nothing listens on, which is only safe *because*
/// no fetch is ever attempted.
#[test]
fn an_undriven_runtime_leaves_every_id_missing() {
    let mut settings = AvroFormatConfig::confluent();
    settings.negative_cache_ttl = Duration::from_secs(3_600);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let deser = confluent_builder(&settings, "http://127.0.0.1:1", &rt).value_deserializer();
    let payloads = corpora::confluent_orders(corpora::UNKNOWN_ID);
    assert_eq!(outcomes(deser, &payloads[..64]), (0, 64));
}
