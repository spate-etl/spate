//! With a `reader_schema` set, a datum whose nesting through the reader
//! schema's unions passes the resolution limit is dropped before it is
//! resolved, whether or not the reader schema recurses. Every other datum
//! resolves to the value apache-avro's own reader gives.

use apache_avro::Schema;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value;
use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection, AvroValue};
use spate_core::config::PipelineConfig;
use spate_core::deser::{Deserializer, Owned};
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{
    EmitCollector, HANG, PipelineRun, TestEncoder, ack_ref, capture_sink, confluent_frame,
    decode_rows, metric_sum, raw_payload, scripted_source, unique_name,
};
use spate_test_support::{RegistryStub, avro_datum};

/// A linked list: an ordinary recursive schema.
const LIST: &str = r#"{"type":"record","name":"Node","fields":[{"name":"value","type":"long"},{"name":"next","type":["null","Node"]}]}"#;

/// Nodes in the deep datum: past the nine the resolution limit admits, and
/// within the ten the depth limit admits, so the resolution limit is what
/// refuses it. apache-avro decodes this depth on any thread's stack in an
/// unoptimized build.
const DEEP: usize = 10;

#[derive(Debug, serde::Deserialize)]
struct Node {
    next: Option<Box<Node>>,
}

/// A list of `nodes` nodes: per node a zigzag long `0` and the union index of
/// `Node`, with the `null` branch on the last.
fn list(nodes: usize) -> Vec<u8> {
    let mut datum = Vec::with_capacity(nodes * 2);
    for _ in 1..nodes {
        datum.extend([0x00, 0x02]);
    }
    datum.extend([0x00, 0x00]);
    datum
}

/// A writer schema of maps nested `levels` deep. It does not recurse, and a
/// datum under it can stop at any level.
fn maps_schema(levels: usize) -> String {
    let mut schema = r#"{"type":"map","values":["long","null"]}"#.to_owned();
    for _ in 1..levels {
        schema = format!(r#"{{"type":"map","values":["long","null",{schema}]}}"#);
    }
    schema
}

/// The list as nested maps with the keys `value` and `next`, `nodes` deep.
fn maps(nodes: usize) -> Vec<u8> {
    let mut datum = Vec::new();
    for node in 1..=nodes {
        // One block of two entries: `value` on the long branch, then `next`.
        datum.extend([0x04, 0x0a]);
        datum.extend(b"value");
        datum.extend([0x00, 0x00, 0x08]);
        datum.extend(b"next");
        // The map branch, or `null` on the last node.
        datum.push(if node == nodes { 0x02 } else { 0x04 });
    }
    datum.extend(std::iter::repeat_n(0x00, nodes));
    datum
}

fn value_nodes(value: &AvroValue) -> u64 {
    let mut count = 0;
    let mut at = value;
    loop {
        let AvroValue::Record(fields) = at else {
            panic!("node is {at:?}")
        };
        count += 1;
        match &fields[1].1 {
            AvroValue::Union(_, inner) if matches!(**inner, AvroValue::Null) => return count,
            AvroValue::Union(_, inner) => at = inner,
            other => panic!("next is {other:?}"),
        }
    }
}

fn serde_nodes(node: &Node) -> u64 {
    1 + node.next.as_deref().map_or(0, serde_nodes)
}

/// Run `payloads` through a pipeline whose `avro` section holds `avro`, and
/// whose chain maps each record to its node count. A `confluent` section
/// reads the registry at the URL `registry` names. Return the counts the sink
/// was written, and the pipeline's count of records the deserializer dropped.
fn run<T, D>(
    avro: &str,
    registry: Option<&str>,
    reader: &str,
    build: impl FnOnce(&AvroFormat) -> D,
    nodes: fn(&T) -> u64,
    payloads: &[Vec<u8>],
) -> (Vec<u64>, Option<f64>)
where
    T: Send + 'static,
    D: Deserializer<Owned<T>> + Clone + Send + 'static,
{
    let name = unique_name("reader-resolution");
    let store = registry.map_or(String::new(), |url| {
        format!(
            "stores:\n\
             \x20 registry:\n\
             \x20   schema_registry: {{ url: '{url}' }}\n"
        )
    });
    let named = if registry.is_some() {
        "\x20 store: registry\n"
    } else {
        ""
    };
    let yaml = format!(
        "pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}\n\
         admin: {{ listen: none }}\n\
         metrics: {{ exporter: prometheus }}\n\
         checkpoint: {{ interval: 100ms }}\n\
         source: {{ scripted: {{}} }}\n\
         {store}\
         deserializer:\n\
         {named}\
         \x20 avro:\n\
         {avro}\
         \x20   reader_schema:\n\
         \x20     inline: '{reader}'\n\
         sink: {{ capture: {{}} }}\n"
    );
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(&yaml).unwrap()).unwrap();
    let render = pipeline.metrics().render_fn();
    let section = pipeline.config().deserializer.clone().unwrap();
    let deser = build(&AvroFormat::from_component_config(&section, &pipeline.io_handle()).unwrap());
    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let runtime = pipeline
        .sink(sink)
        .unwrap()
        .chains(move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<T, _>(deser.clone())
                .with_metrics(ctx.pipeline.clone(), "main")
                .map(move |rec: T| nodes(&rec).to_le_bytes().to_vec())
                .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
                .build()
        })
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)
        .unwrap();
    let shutdown = runtime.shutdown_handle();
    let running = PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    let mut last = 0;
    for payload in payloads {
        last = handle.push(p, None, payload);
    }
    handle.wait_committed(HANG, p, last + 1);
    shutdown.trigger();
    running
        .wait_exit(HANG)
        .expect("run returns")
        .expect("clean exit");
    let counts = script
        .writes()
        .iter()
        .flat_map(|w| decode_rows(&w.payload))
        .map(|row| u64::from_le_bytes(row.try_into().unwrap()))
        .collect();
    let dropped = metric_sum(
        &render(),
        "spate_deser_records_dropped_total",
        &[("pipeline", &name)],
    );
    (counts, dropped)
}

fn raw() -> String {
    format!(
        "\x20   mode: raw\n\
         \x20   schema:\n\
         \x20     inline: '{LIST}'\n"
    )
}

#[test]
fn a_list_past_the_resolution_limit_is_dropped_on_the_value_path() {
    let (counts, dropped) = run(
        &raw(),
        None,
        LIST,
        |b| b.value_deserializer(),
        value_nodes,
        &[list(1), list(DEEP), list(2)],
    );
    assert_eq!(
        counts,
        [1, 2],
        "the deep list is dropped and the rest delivered"
    );
    assert_eq!(dropped, Some(1.0), "the drop is counted");
}

#[test]
fn a_list_past_the_resolution_limit_is_dropped_on_the_serde_path() {
    let (counts, dropped) = run(
        &raw(),
        None,
        LIST,
        |b| b.serde_deserializer::<Node>(),
        serde_nodes,
        &[list(1), list(DEEP), list(2)],
    );
    assert_eq!(
        counts,
        [1, 2],
        "the deep list is dropped and the rest delivered"
    );
    assert_eq!(dropped, Some(1.0), "the drop is counted");
}

#[test]
fn nested_maps_from_a_registry_schema_are_dropped_past_the_resolution_limit() {
    let stub = RegistryStub::start();
    let body = serde_json::json!({ "schema": maps_schema(DEEP) }).to_string();
    stub.script("/schemas/ids/7", 200, body, 0);
    let registry = format!("http://{}", stub.addr());
    let avro = "\x20   mode: confluent\n";
    let frame = |nodes| confluent_frame(7, &maps(nodes));
    let (counts, dropped) = run(
        avro,
        Some(&registry),
        LIST,
        |b| b.value_deserializer(),
        value_nodes,
        &[frame(1), frame(DEEP), frame(2)],
    );
    assert_eq!(
        counts,
        [1, 2],
        "the deep maps are dropped and the rest delivered"
    );
    assert_eq!(dropped, Some(1.0), "the drop is counted");
}

/// `datum` through the value deserializer.
fn spate(writer: &str, reader: &str, datum: &[u8]) -> Result<AvroValue, String> {
    let mut settings = AvroFormatConfig::raw(AvroSchemaSection::inline(writer));
    settings.reader_schema = Some(AvroSchemaSection::inline(reader));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut deser = AvroFormat::new(settings, None, rt.handle())
        .unwrap()
        .value_deserializer();
    let mut out = EmitCollector::<AvroValue>::new();
    deser
        .deserialize(&raw_payload(datum), &ack_ref(), &mut out)
        .map_err(|e| e.to_string())?;
    Ok(out.records.pop().expect("one record").payload)
}

/// `datum` through apache-avro's reader with the reader schema.
fn upstream(writer: &str, reader: &str, datum: &[u8]) -> Result<AvroValue, String> {
    let writer = Schema::parse_str(writer).unwrap();
    let reader = Schema::parse_str(reader).unwrap();
    GenericDatumReader::builder(&writer)
        .reader_schema(&reader)
        .build()
        .unwrap()
        .read_value(&mut &datum[..])
        // The deserializer leaves apache-avro's text out of a refusal, since
        // it prints the value, and keeps only a missing reader field's name.
        .map_err(|e| match e.details() {
            apache_avro::error::Details::GetField(field) => format!(
                "malformed payload: avro datum decode failed: reader field `{field}` is missing from the record"
            ),
            _ => "malformed payload: avro datum decode failed".to_owned(),
        })
}

fn encode(writer: &str, value: Value) -> Vec<u8> {
    avro_datum(&Schema::parse_str(writer).unwrap(), value)
}

#[test]
fn union_shapes_resolve_as_apache_avro_resolves_them() {
    let inner = r#"{"type":"record","name":"Inner","fields":[{"name":"n","type":"long"}]}"#;
    let record =
        |fields: &str| format!(r#"{{"type":"record","name":"Outer","fields":[{fields}]}}"#);
    let n = |n| Value::Record(vec![("n".into(), Value::Long(n))]);
    let cases: Vec<(String, String, Value)> = vec![
        // A reader union over a writer value that is no union.
        (
            record(&format!(
                r#"{{"name":"a","type":"long"}},{{"name":"b","type":{inner}}}"#
            )),
            record(&format!(
                r#"{{"name":"a","type":["null","long"]}},{{"name":"b","type":["null",{inner}]}}"#
            )),
            Value::Record(vec![("a".into(), Value::Long(7)), ("b".into(), n(8))]),
        ),
        // An array branch and a map branch.
        (
            record(
                r#"{"name":"a","type":["null",{"type":"array","items":"int"}]},{"name":"b","type":["null",{"type":"map","values":"int"}]}"#,
            ),
            record(
                r#"{"name":"a","type":["null",{"type":"array","items":"long"}]},{"name":"b","type":["null",{"type":"map","values":"long"}]}"#,
            ),
            Value::Record(vec![
                (
                    "a".into(),
                    Value::Union(
                        1,
                        Box::new(Value::Array(vec![Value::Int(1), Value::Int(2)])),
                    ),
                ),
                (
                    "b".into(),
                    Value::Union(
                        1,
                        Box::new(Value::Map([("k".to_owned(), Value::Int(3))].into())),
                    ),
                ),
            ]),
        ),
        // A reader field the writer lacks, with a default, under a union of
        // two record branches.
        (
            record(&format!(r#"{{"name":"b","type":{inner}}}"#)),
            record(&format!(
                r#"{{"name":"b","type":["null",{{"type":"record","name":"Other","fields":[{{"name":"m","type":"long"}}]}},{inner}]}},{{"name":"added","type":"string","default":"x"}}"#
            )),
            Value::Record(vec![("b".into(), n(9))]),
        ),
        // A value the reader cannot resolve fails the same way.
        (
            record(r#"{"name":"a","type":"string"}"#),
            record(r#"{"name":"a","type":["null","long"]}"#),
            Value::Record(vec![("a".into(), Value::String("no".into()))]),
        ),
    ];
    for (writer, reader, value) in cases {
        let datum = encode(&writer, value);
        assert_eq!(
            spate(&writer, &reader, &datum),
            upstream(&writer, &reader, &datum)
        );
    }
}

#[test]
fn recursive_shapes_within_the_limit_resolve_as_apache_avro_resolves_them() {
    let namespaced = LIST.replace(r#""name":"Node","#, r#""name":"Node","namespace":"a.b","#);
    assert_eq!(spate(LIST, LIST, &list(9)), upstream(LIST, LIST, &list(9)));
    assert_eq!(
        spate(&namespaced, &namespaced, &list(9)),
        upstream(&namespaced, &namespaced, &list(9))
    );
    let writer = maps_schema(8);
    assert_eq!(
        spate(&writer, LIST, &maps(8)),
        upstream(&writer, LIST, &maps(8))
    );
    assert_eq!(
        spate(LIST, LIST, &list(10)),
        Err(
            "malformed payload: avro datum refused: resolving its nesting against the reader \
             schema's unions exceeds the resolution limit"
                .to_owned()
        )
    );
}

/// The refusal comes before the resolve. This list cannot resolve, because
/// its `value` is a string and the reader's is a long, and the error it
/// fails with is the limit's.
#[test]
fn a_datum_past_the_limit_is_refused_before_it_is_resolved() {
    let strings = LIST.replace(r#""type":"long""#, r#""type":"string""#);
    let mismatch = spate(&strings, LIST, &list(2)).unwrap_err();
    assert!(mismatch.contains("avro datum decode failed"), "{mismatch}");
    let refused = spate(&strings, LIST, &list(DEEP)).unwrap_err();
    assert_eq!(refused, spate(LIST, LIST, &list(DEEP)).unwrap_err());
    assert!(
        refused.contains("exceeds the resolution limit"),
        "{refused}"
    );
}

/// The list with an array of nulls on its first node. A null takes no bytes,
/// so the array adds to the datum's size and nothing to its encoded length.
fn null_padded(nodes: usize) -> (String, Vec<u8>) {
    let writer = LIST.replace(
        r#"{"name":"next","#,
        r#"{"name":"pad","type":{"type":"array","items":"null"},"default":[]},{"name":"next","#,
    );
    fn node(nodes: usize, pad: usize) -> Value {
        let next = match nodes {
            1 => Value::Union(0, Box::new(Value::Null)),
            _ => Value::Union(1, Box::new(node(nodes - 1, 0))),
        };
        Value::Record(vec![
            ("value".into(), Value::Long(0)),
            ("pad".into(), Value::Array(vec![Value::Null; pad])),
            ("next".into(), next),
        ])
    }
    let datum = encode(&writer, node(nodes, 2000));
    (writer, datum)
}

/// The check is given the datum's encoded length. Were it given no cap, the
/// 2,000 nulls would buy the ten nodes their doubling.
#[test]
fn values_that_take_no_bytes_buy_no_doubling_through_the_deserializer() {
    let (writer, datum) = null_padded(10);
    assert_eq!(datum.len(), 32);
    let refused = spate(&writer, LIST, &datum).unwrap_err();
    assert!(
        refused.contains("exceeds the resolution limit"),
        "{refused}"
    );
    let (writer, datum) = null_padded(8);
    assert_eq!(
        spate(&writer, LIST, &datum),
        upstream(&writer, LIST, &datum)
    );
}

/// A later reader field whose alias is `next` does not lift the limit: the
/// resolve still recurses through the field named `next`.
#[test]
fn an_alias_that_shadows_the_recursive_field_does_not_lift_the_limit() {
    let shadowed = LIST.replace(
        "]}",
        r#",{"name":"x","aliases":["next"],"type":"long","default":0}]}"#,
    );
    let admitted = list(9);
    assert_eq!(
        spate(LIST, &shadowed, &admitted),
        upstream(LIST, &shadowed, &admitted)
    );
    let refused = spate(LIST, &shadowed, &list(DEEP)).unwrap_err();
    assert!(
        refused.contains("exceeds the resolution limit"),
        "{refused}"
    );
}

/// Bytes after the datum are not part of it, and buy no doubling either.
#[test]
fn bytes_after_the_datum_buy_no_doubling() {
    let (writer, mut datum) = null_padded(10);
    datum.extend([0u8; 2000]);
    let refused = spate(&writer, LIST, &datum).unwrap_err();
    assert!(
        refused.contains("exceeds the resolution limit"),
        "{refused}"
    );
}

/// Records nested `depth` deep, each with an `int` and, above the innermost,
/// the next record. With `optional`, that field is `["null", <record>]` with a
/// `null` default.
fn nested_records(depth: usize, optional: bool) -> String {
    let mut schema =
        r#"{"type":"record","name":"R0","fields":[{"name":"x","type":"int"}]}"#.to_owned();
    for level in 1..depth {
        let field = if optional {
            format!(r#"{{"name":"f","type":["null",{schema}],"default":null}}"#)
        } else {
            format!(r#"{{"name":"f","type":{schema}}}"#)
        };
        schema = format!(
            r#"{{"type":"record","name":"R{level}","fields":[{{"name":"x","type":"int"}},{field}]}}"#
        );
    }
    schema
}

/// The encoding of an array of `items` longs of `0`.
fn pad(items: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(items + 11);
    if items > 0 {
        let mut count = (items as u64) << 1;
        while count >= 0x80 {
            bytes.push((count as u8) | 0x80);
            count >>= 7;
        }
        bytes.push(count as u8);
        bytes.resize(bytes.len() + items, 0x00);
    }
    bytes.push(0x00);
    bytes
}

/// The longs that buy the doubling of a reader that nests `levels` unions,
/// with a level of margin. They sit outside every union.
fn pad_for(levels: usize) -> usize {
    1 << levels.saturating_sub(2)
}

/// [`nested_records`] with an array of longs, `pad`, first in the outermost
/// record. The array is a field of the root, so it adds no level.
fn padded_records(depth: usize, optional: bool) -> String {
    nested_records(depth, optional).replacen(
        r#""fields":["#,
        r#""fields":[{"name":"pad","type":{"type":"array","items":"long"}},"#,
        1,
    )
}

/// [`padded_records`] with a zigzag `0` for each record after the pad.
fn padded_datum(depth: usize) -> Vec<u8> {
    let mut datum = pad(pad_for(depth));
    datum.resize(datum.len() + depth, 0x00);
    datum
}

/// A plain writer of nested records, read through a reader that makes each
/// nested record optional. Its unions nest, so their resolution compounds,
/// although nothing recurses.
#[test]
fn a_reader_that_makes_nested_records_optional_resolves_ten_and_refuses_eleven() {
    let within = (
        nested_records(10, false),
        nested_records(10, true),
        vec![0; 10],
    );
    assert_eq!(
        spate(&within.0, &within.1, &within.2),
        upstream(&within.0, &within.1, &within.2)
    );
    assert!(spate(&within.0, &within.1, &within.2).is_ok());
    let past = spate(
        &nested_records(11, false),
        &nested_records(11, true),
        &[0; 11],
    );
    assert_eq!(
        past.unwrap_err(),
        "malformed payload: avro datum refused: resolving its nesting against the reader \
         schema's unions exceeds the resolution limit"
    );
}

/// The depth of a value read through a `nested_records` reader: the records
/// down to the first `f` that is null or absent.
fn nested_depth(value: &AvroValue) -> u64 {
    let mut depth = 0;
    let mut at = value;
    loop {
        let AvroValue::Record(fields) = at else {
            panic!("level is {at:?}")
        };
        depth += 1;
        match fields.iter().find(|(name, _)| name == "f") {
            Some((_, AvroValue::Union(_, inner))) if !matches!(**inner, AvroValue::Null) => {
                at = inner;
            }
            _ => return depth,
        }
    }
}

/// Plain writers 2 to 22 records deep, each under a schema id of its own, all
/// read through one reader that makes 22 nested records optional. The datums
/// past the resolution limit are dropped and counted, the rest delivered, and
/// the source commits past every one.
#[test]
fn nested_optional_records_past_the_limit_are_dropped_in_a_pipeline() {
    let stub = RegistryStub::start();
    for depth in 2..=22 {
        let body = serde_json::json!({ "schema": nested_records(depth, false) }).to_string();
        stub.script(&format!("/schemas/ids/{depth}"), 200, body, 0);
    }
    let registry = format!("http://{}", stub.addr());
    let avro = "\x20   mode: confluent\n";
    let payloads: Vec<Vec<u8>> = (2..=22u32)
        .map(|depth| confluent_frame(depth, &vec![0; depth as usize]))
        .collect();
    let (counts, dropped) = run(
        avro,
        Some(&registry),
        &nested_records(22, true),
        |b| b.value_deserializer(),
        nested_depth,
        &payloads,
    );
    assert_eq!(
        counts,
        (2..=10).collect::<Vec<u64>>(),
        "datums to 10 records are delivered"
    );
    assert_eq!(dropped, Some(12.0), "the 12 deeper datums are counted");
}

#[test]
fn a_reader_schema_that_adds_unions_resolves_16_nested_records_and_refuses_17() {
    // One zigzag `0` per record, after a pad that buys the doubling of the
    // nested unions, so the depth limit is what refuses. Each union the reader
    // schema adds is a level of apache-avro's resolution, which allows 32.
    let within = spate(
        &padded_records(16, false),
        &padded_records(16, true),
        &padded_datum(16),
    );
    assert!(within.is_ok(), "{within:?}");
    let past = spate(
        &padded_records(17, false),
        &padded_records(17, true),
        &padded_datum(17),
    );
    assert_eq!(past.unwrap_err(), DEPTH_REFUSED);
    // Under the writer schema alone the same datum resolves.
    let plain = nested_records(17, false);
    assert!(spate(&plain, &plain, &[0; 17]).is_ok());
}

/// The reason a datum carries when its resolution would pass apache-avro's
/// depth limit.
const DEPTH_REFUSED: &str = "malformed payload: avro datum refused: resolving it into the \
                             reader schema exceeds the depth limit of 32";

/// `datum` through the serde deserializer, into any shape.
fn spate_serde(writer: &str, reader: &str, datum: &[u8]) -> Result<(), String> {
    let mut settings = AvroFormatConfig::raw(AvroSchemaSection::inline(writer));
    settings.reader_schema = Some(AvroSchemaSection::inline(reader));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut deser = AvroFormat::new(settings, None, rt.handle())
        .unwrap()
        .serde_deserializer::<serde::de::IgnoredAny>();
    let mut out = EmitCollector::<serde::de::IgnoredAny>::new();
    deser
        .deserialize(&raw_payload(datum), &ack_ref(), &mut out)
        .map_err(|e| e.to_string())
}

#[test]
fn records_past_the_resolution_depth_are_refused_with_the_limit_at_any_depth() {
    // apache-avro reports its depth limit at 17, and from 18 that no union
    // branch takes the value. 22 is the deepest a pad of about a million longs
    // buys the doubling for.
    for depth in [17, 18, 22] {
        let refused = spate(
            &padded_records(depth, false),
            &padded_records(depth, true),
            &padded_datum(depth),
        );
        assert_eq!(refused.unwrap_err(), DEPTH_REFUSED, "{depth} records");
    }
    let serde = |depth| {
        spate_serde(
            &padded_records(depth, false),
            &padded_records(depth, true),
            &padded_datum(depth),
        )
    };
    assert_eq!(serde(16), Ok(()));
    assert_eq!(serde(17).unwrap_err(), DEPTH_REFUSED);
}

/// Each shape resolves through spate exactly when it resolves through
/// apache-avro, and each refusal names the depth limit. Each shape stops two
/// levels past its first refusal, because apache-avro's own refusal of a
/// deeper one costs it twice as much for each level. Each shape is the field
/// `v` of a root record whose array of longs buys the doubling of its nested
/// unions, so the root adds a level to every shape.
#[test]
fn the_resolution_depth_matches_apache_avro_on_each_shape() {
    // `levels` maps or arrays around a `long`. Read through a reader schema
    // that makes each level's values or items optional, a level takes two.
    fn containers(kind: &str, key: &str, levels: usize, optional: bool) -> String {
        let mut schema = r#""long""#.to_owned();
        for _ in 0..levels {
            let inner = if optional {
                format!(r#"["null",{schema}]"#)
            } else {
                schema
            };
            schema = format!(r#"{{"type":"{kind}","{key}":{inner}}}"#);
        }
        schema
    }
    // One block of one entry or item per level, the `long`, and each
    // level's terminating block.
    fn container_datum(levels: usize, entry: &[u8]) -> Vec<u8> {
        let mut datum = entry.repeat(levels);
        datum.push(0x00);
        datum.resize(datum.len() + levels, 0x00);
        datum
    }
    // A writer of plain records `R0` to `R{n-1}`. The reader gives each a
    // nullable field that defines the record below and one that names it, so
    // each level is reached through a reference.
    fn by_name(records: usize, reader: bool) -> String {
        let mut schema =
            r#"{"type":"record","name":"R0","fields":[{"name":"x","type":"long"}]}"#.to_owned();
        for level in 1..records {
            let below = level - 1;
            schema = if reader {
                format!(
                    r#"{{"type":"record","name":"R{level}","fields":[{{"name":"d","type":["null",{schema}],"default":null}},{{"name":"r","type":["null","R{below}"]}}]}}"#
                )
            } else {
                format!(
                    r#"{{"type":"record","name":"R{level}","fields":[{{"name":"r","type":{schema}}}]}}"#
                )
            };
        }
        schema
    }
    type Shape = fn(usize) -> (String, String, Vec<u8>);
    let shapes: [(&str, Shape); 4] = [
        ("records", |n| {
            (
                nested_records(n, false),
                nested_records(n, true),
                vec![0; n],
            )
        }),
        ("maps", |n| {
            (
                containers("map", "values", n, false),
                containers("map", "values", n, true),
                container_datum(n, &[0x02, 0x02, b'k']),
            )
        }),
        ("arrays", |n| {
            (
                containers("array", "items", n, false),
                containers("array", "items", n, true),
                container_datum(n, &[0x02]),
            )
        }),
        ("references", |n| {
            (by_name(n, false), by_name(n, true), vec![0])
        }),
    ];
    for (label, shape) in shapes {
        let (mut admitted, mut refused) = (0, 0);
        for n in 1..=31 {
            let (writer, reader, datum) = shape(n);
            let root = |v: &str| {
                format!(
                    r#"{{"type":"record","name":"Padded","fields":[{{"name":"pad","type":{{"type":"array","items":"long"}}}},{{"name":"v","type":{v}}}]}}"#
                )
            };
            let (writer, reader) = (root(&writer), root(&reader));
            let datum = [pad(pad_for(n)), datum].concat();
            match (
                spate(&writer, &reader, &datum),
                upstream(&writer, &reader, &datum),
            ) {
                (Ok(ours), Ok(theirs)) => {
                    assert_eq!(ours, theirs, "{label} at {n}");
                    admitted += 1;
                }
                (Err(ours), Err(_)) => {
                    assert_eq!(ours, DEPTH_REFUSED, "{label} at {n}");
                    refused += 1;
                    if refused == 3 {
                        break;
                    }
                }
                (ours, theirs) => panic!("{label} at {n}: spate {ours:?}, apache-avro {theirs:?}"),
            }
        }
        assert!(
            admitted > 0 && refused > 0,
            "{label}: {admitted} admitted, {refused} refused"
        );
    }
}

/// A reader union of two record branches that both take the value.
/// apache-avro takes the first whose trial resolves, which the check cannot
/// tell, so it counts the shallower and never refuses a datum apache-avro
/// resolves.
#[test]
fn a_union_of_two_record_branches_counts_the_shallower() {
    // `Top.v` is `["null", Deep, Shallow]`: both records hold `x` and a
    // chain of `chain` records in `y`, nullable at each level in `Deep`.
    let schemas = |chain: usize| {
        let branch = |name: &str, optional: bool| {
            let y = nested_records(chain, optional)
                .replace(r#""name":"R"#, &format!(r#""name":"{name}"#));
            format!(
                r#"{{"type":"record","name":"{name}","fields":[{{"name":"x","type":"long"}},{{"name":"y","type":{y}}}]}}"#
            )
        };
        let top = |v: String| {
            format!(
                r#"{{"type":"record","name":"Top","fields":[{{"name":"pad","type":{{"type":"array","items":"long"}}}},{{"name":"v","type":{v}}}]}}"#
            )
        };
        (
            top(branch("W", false)),
            top(format!(
                r#"["null",{},{}]"#,
                branch("Deep", true),
                branch("Shallow", false)
            )),
        )
    };
    // `Deep` alone takes 35 levels, so its trial fails and apache-avro
    // resolves into `Shallow`.
    // `pad` buys the doubling of `Deep`'s nested unions.
    let (writer, reader) = schemas(17);
    let datum = [pad(pad_for(17)), vec![0; 18]].concat();
    assert_eq!(
        spate(&writer, &reader, &datum),
        upstream(&writer, &reader, &datum)
    );
    assert!(spate(&writer, &reader, &datum).is_ok());
    // `Deep` alone takes 31, so apache-avro resolves into it and passes the
    // limit below `Top`. The check counts `Shallow` and admits the datum, and
    // apache-avro's own refusal names its limit.
    let (writer, reader) = schemas(15);
    let datum = [pad(pad_for(15)), vec![0; 16]].concat();
    assert_eq!(
        spate(&writer, &reader, &datum).unwrap_err(),
        "malformed payload: avro datum decode failed: it nests past the depth limit of 32"
    );
}

/// apache-avro 0.23 checks a decimal against its precision by its number of
/// digits when it resolves one into a reader schema. With no reader schema it
/// does not check.
#[test]
fn a_decimal_under_a_reader_schema_is_held_to_its_precision_in_digits() {
    let decimal = r#"{"type":"bytes","logicalType":"decimal","precision":4,"scale":0}"#;
    // 9,999 and 12,345 as two-byte big-endian two's complement.
    let fits = [0x04, 0x27, 0x0f];
    let over = [0x04, 0x30, 0x39];
    assert!(spate(decimal, decimal, &fits).is_ok());
    assert_eq!(
        spate(decimal, decimal, &over).unwrap_err(),
        "malformed payload: avro datum decode failed"
    );
    let mut settings = AvroFormatConfig::raw(AvroSchemaSection::inline(decimal));
    settings.reader_schema = None;
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut deser = AvroFormat::new(settings, None, rt.handle())
        .unwrap()
        .value_deserializer();
    let mut out = EmitCollector::<AvroValue>::new();
    deser
        .deserialize(&raw_payload(&over), &ack_ref(), &mut out)
        .unwrap();
    assert_eq!(out.records.len(), 1);
}

/// A reader whose optional `payment` record holds a union of `kinds` record
/// types, each with a required field of its own name before its `lines`.
fn payment_methods(kinds: usize) -> String {
    let branches: Vec<String> = (1..=kinds)
        .map(|i| {
            format!(
                r#"{{"type":"record","name":"M{i}","fields":[{{"name":"f{i}","type":"string"}},{{"name":"lines","type":{{"type":"array","items":"long"}}}}]}}"#
            )
        })
        .collect();
    format!(
        r#"{{"type":"record","name":"Root","fields":[{{"name":"id","type":"long"}},{{"name":"payment","type":["null",{{"type":"record","name":"Payment","fields":[{{"name":"amount","type":"long"}},{{"name":"method","type":["null",{}]}}]}}]}}]}}"#,
        branches.join(",")
    )
}

/// apache-avro tries each record type in turn, and a type the value lacks
/// the required field of fails on one copy. A datum on the last of twelve
/// types, with 1,000 longs, resolves as apache-avro resolves it.
#[test]
fn a_union_of_many_record_types_below_an_optional_record_resolves() {
    let schema = payment_methods(12);
    // id 0, payment branch 1, amount 0, method branch 12 (`M12`), `f12`
    // "x", then the longs.
    let mut datum = vec![0x00, 0x02, 0x00, 0x18, 0x02, b'x'];
    datum.extend(pad(1_000));
    let ours = spate(&schema, &schema, &datum).unwrap();
    assert_eq!(ours, upstream(&schema, &schema, &datum).unwrap());
}

/// Optional records `depth` deep, as the reader has them, each requiring a
/// `need` after its optional field; or, for the writer, the same records
/// plain and with no `need`.
fn needing(depth: usize, reader: bool) -> String {
    let need = match reader {
        true => r#",{"name":"need","type":"string"}"#,
        false => "",
    };
    let mut schema = format!(
        r#"{{"type":"record","name":"R0","fields":[{{"name":"p","type":{{"type":"array","items":"long"}}}}{need}]}}"#
    );
    for level in 1..depth {
        let inner = match reader {
            true => format!(r#"{{"name":"a","type":["null",{schema}],"default":null}}"#),
            false => format!(r#"{{"name":"a","type":{schema}}}"#),
        };
        schema = format!(r#"{{"type":"record","name":"R{level}","fields":[{inner}{need}]}}"#);
    }
    schema
}

/// Every trial fails at `need`, at every level, so apache-avro tries each
/// union's branches twice and the cost doubles per level. The datum is
/// refused before it is resolved.
#[test]
fn a_writer_that_lacks_a_required_field_below_nested_unions_is_refused() {
    let datum = pad(20_000);
    let refused = spate(&needing(8, false), &needing(8, true), &datum).unwrap_err();
    assert!(refused.contains("resolution limit"), "{refused}");
}

/// A root with a pad and a union of `Other` and `Node`, where `Node` requires
/// `need` after its own such union and `Other` holds a long.
fn with_a_decoy() -> String {
    let other = r#"{"type":"record","name":"Other","fields":[{"name":"child","type":"long"}]}"#;
    let node = r#"{"type":"record","name":"Node","fields":[{"name":"child","type":["null","Other","Node"],"default":null},{"name":"need","type":"string"}]}"#;
    format!(
        r#"{{"type":"record","name":"Root","fields":[{{"name":"pad","type":{{"type":"array","items":"long"}}}},{{"name":"child","type":["null",{other},{node}],"default":null}}]}}"#
    )
}

/// Plain records `depth` deep under a root with a pad, each with only a
/// `child`; the innermost `child` is a string.
fn decoyed(depth: usize) -> String {
    let mut schema =
        r#"{"type":"record","name":"W0","fields":[{"name":"child","type":"string"}]}"#.to_owned();
    for level in 1..depth {
        schema = format!(
            r#"{{"type":"record","name":"W{level}","fields":[{{"name":"child","type":{schema}}}]}}"#
        );
    }
    format!(
        r#"{{"type":"record","name":"Root","fields":[{{"name":"pad","type":{{"type":"array","items":"long"}}}},{{"name":"child","type":{schema}}}]}}"#
    )
}

/// Every `Node` trial fails at `need` and every `Other` trial at `child`'s
/// type, so apache-avro tries each union's branches twice. `Other` lacks no
/// field, and the walk still doubles what `Node`'s trial resolves.
#[test]
fn a_branch_that_fails_on_a_type_still_doubles_the_trials_beside_it() {
    let mut datum = pad(1_000);
    datum.extend([0x02, b'x']);
    let refused = spate(&decoyed(16), &with_a_decoy(), &datum).unwrap_err();
    assert!(refused.contains("resolution limit"), "{refused}");
}
