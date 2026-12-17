//! The benchmark workload's schema, one sensor's batch of events, and an
//! encoder for one message under it as a bare Avro datum.
//!
//! The caller picks every field's value, so a corpus decides its own sensor
//! names, regions and timestamps.

use std::sync::OnceLock;

use apache_avro::Schema;
use apache_avro::types::Value;

use crate::avro_datum;

/// The schema of one message.
pub const SCHEMA: &str = r#"{"type":"record","name":"SensorBatch","namespace":"rs.etl.bench","fields":[
    {"name":"batch_id","type":"long"},
    {"name":"sensor","type":"string"},
    {"name":"region","type":["null","string"],"default":null},
    {"name":"batch_ts_ms","type":"long"},
    {"name":"send_ts_us","type":"long"},
    {"name":"events","type":{"type":"array","items":{"type":"record","name":"Event","fields":[
        {"name":"seq","type":"int"},
        {"name":"name","type":"string"},
        {"name":"unit","type":"string"},
        {"name":"value","type":"long"},
        {"name":"quality","type":["null","double"],"default":null},
        {"name":"tags","type":{"type":"array","items":"string"}}]}}}]}"#;

/// [`SCHEMA`], parsed once.
///
/// # Panics
///
/// Never: the schema is a constant that parses.
#[must_use]
pub fn schema() -> &'static Schema {
    static PARSED: OnceLock<Schema> = OnceLock::new();
    PARSED.get_or_init(|| Schema::parse_str(SCHEMA).expect("the sensor schema parses"))
}

/// One event of a batch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Event<'a> {
    /// The event's position in its batch.
    pub seq: i32,
    /// The metric's name.
    pub name: &'a str,
    /// The metric's unit.
    pub unit: &'a str,
    /// The reading.
    pub value: i64,
    /// The reading's quality, when the sensor reports one.
    pub quality: Option<f64>,
    /// Free-form tags.
    pub tags: &'a [String],
}

/// One message's fields, in [`SCHEMA`]'s order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Batch<'a> {
    /// The batch's identifier.
    pub batch_id: i64,
    /// The sensor that sent the batch.
    pub sensor: &'a str,
    /// The sensor's region, when it reports one.
    pub region: Option<&'a str>,
    /// When the batch was taken, in milliseconds since the Unix epoch.
    pub batch_ts_ms: i64,
    /// When the batch was sent, in microseconds since the Unix epoch.
    pub send_ts_us: i64,
    /// The batch's events.
    pub events: &'a [Event<'a>],
}

/// `batch` encoded as a bare datum under [`SCHEMA`].
///
/// # Panics
///
/// Never: every value matches [`SCHEMA`].
#[must_use]
pub fn datum(batch: &Batch<'_>) -> Vec<u8> {
    let union = |branch: u32, v: Value| Value::Union(branch, Box::new(v));
    let event = |e: &Event<'_>| {
        Value::Record(vec![
            ("seq".into(), Value::Int(e.seq)),
            ("name".into(), Value::String(e.name.into())),
            ("unit".into(), Value::String(e.unit.into())),
            ("value".into(), Value::Long(e.value)),
            (
                "quality".into(),
                match e.quality {
                    None => union(0, Value::Null),
                    Some(q) => union(1, Value::Double(q)),
                },
            ),
            (
                "tags".into(),
                Value::Array(e.tags.iter().map(|t| Value::String(t.clone())).collect()),
            ),
        ])
    };
    let record = Value::Record(vec![
        ("batch_id".into(), Value::Long(batch.batch_id)),
        ("sensor".into(), Value::String(batch.sensor.into())),
        (
            "region".into(),
            match batch.region {
                None => union(0, Value::Null),
                Some(r) => union(1, Value::String(r.into())),
            },
        ),
        ("batch_ts_ms".into(), Value::Long(batch.batch_ts_ms)),
        ("send_ts_us".into(), Value::Long(batch.send_ts_us)),
        (
            "events".into(),
            Value::Array(batch.events.iter().map(event).collect()),
        ),
    ]);
    avro_datum(schema(), record)
}

#[cfg(test)]
mod tests {
    use apache_avro::reader::datum::GenericDatumReader;
    use apache_avro::types::Value;

    use super::{Batch, Event, datum, schema};

    /// A message reads back under the schema with each field where the
    /// builder put it.
    #[test]
    fn a_message_reads_back_with_its_fields() {
        let tags = ["tag-1".to_owned(), "tag-2".to_owned()];
        let events = [
            Event {
                seq: 0,
                name: "metric_0",
                unit: "count",
                value: 7,
                quality: None,
                tags: &[],
            },
            Event {
                seq: 1,
                name: "metric_31",
                unit: "drop",
                value: -2,
                quality: Some(0.5),
                tags: &tags,
            },
        ];
        let bytes = datum(&Batch {
            batch_id: 42,
            sensor: "sensor-7",
            region: Some("region-1"),
            batch_ts_ms: 1_772_000_000_123,
            send_ts_us: 1_772_000_000_456_789,
            events: &events,
        });
        let read = GenericDatumReader::builder(schema())
            .build()
            .unwrap()
            .read_value(&mut bytes.as_slice())
            .unwrap();
        let Value::Record(fields) = read else {
            panic!("not a record: {read:?}");
        };
        let field = |name: &str| fields.iter().find(|(n, _)| n == name).unwrap().1.clone();
        assert_eq!(field("batch_id"), Value::Long(42));
        assert_eq!(field("sensor"), Value::String("sensor-7".into()));
        assert_eq!(
            field("region"),
            Value::Union(1, Box::new(Value::String("region-1".into())))
        );
        assert_eq!(field("batch_ts_ms"), Value::Long(1_772_000_000_123));
        assert_eq!(field("send_ts_us"), Value::Long(1_772_000_000_456_789));
        let Value::Array(read_events) = field("events") else {
            panic!("events is not an array");
        };
        assert_eq!(read_events.len(), 2);
        assert_eq!(
            read_events[1],
            Value::Record(vec![
                ("seq".into(), Value::Int(1)),
                ("name".into(), Value::String("metric_31".into())),
                ("unit".into(), Value::String("drop".into())),
                ("value".into(), Value::Long(-2)),
                (
                    "quality".into(),
                    Value::Union(1, Box::new(Value::Double(0.5)))
                ),
                (
                    "tags".into(),
                    Value::Array(vec![
                        Value::String("tag-1".into()),
                        Value::String("tag-2".into())
                    ])
                ),
            ])
        );
    }

    #[test]
    fn a_missing_region_and_quality_encode_as_null() {
        let bytes = datum(&Batch {
            batch_id: 0,
            sensor: "s",
            region: None,
            batch_ts_ms: 0,
            send_ts_us: 0,
            events: &[Event {
                seq: 0,
                name: "m",
                unit: "u",
                value: 0,
                quality: None,
                tags: &[],
            }],
        });
        let read = GenericDatumReader::builder(schema())
            .build()
            .unwrap()
            .read_value(&mut bytes.as_slice())
            .unwrap();
        let Value::Record(fields) = read else {
            panic!("not a record");
        };
        assert_eq!(fields[2].1, Value::Union(0, Box::new(Value::Null)));
        let Value::Array(events) = &fields[5].1 else {
            panic!("events is not an array");
        };
        let Value::Record(event) = &events[0] else {
            panic!("event is not a record");
        };
        assert_eq!(event[4].1, Value::Union(0, Box::new(Value::Null)));
    }
}
