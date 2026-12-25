//! The workload of the many-thread check, and the conditions its runs stop
//! and pass on.
//!
//! `benches/arena_threads.rs` produces this corpus to a Kafka topic, then
//! reads it back through one pipeline: Kafka, a borrowed Avro decode, a
//! `flat_map` that turns each message into one row per kept event, and a
//! ClickHouse Native encoder into a sink that counts each batch and drops it.
//! The corpus is a function of `batch_id`, as the benchmark's is: each field
//! below follows its derivation, so the rows a run must deliver are known
//! before it starts.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use spate_clickhouse::{DateTime64Micros, DateTime64Millis};
use spate_core::clock::{Clock as _, SystemClock};
use spate_core::deser::RecFamily;
use spate_core::ops::Emitter;
use spate_test_support::sensor;

/// The topic's partitions. A thread reads whole partitions, so 32 shares
/// evenly between 8 and 16 threads.
pub const PARTITIONS: i32 = 32;

/// Events in every message.
pub const EVENTS_PER_BATCH: u32 = 100;

/// Distinct sensors, and so distinct message keys.
const SENSORS: u64 = 1024;

/// Distinct metric names.
const NAMES: u64 = 32;

/// Distinct tags.
const TAGS: u64 = 16;

/// The units an event takes, one in eight of them the one the flatten drops.
const UNITS: [&str; 8] = [
    "count", "bytes", "ms", "drop", "ratio", "celsius", "volts", "rpm",
];

/// The unit whose events the flatten drops.
const DROP_UNIT: &str = "drop";

/// The flatten drops an event whose quality is below this.
const QUALITY_FLOOR: f64 = 0.2;

/// The first batch's timestamp, in milliseconds since the Unix epoch.
const BASE_TS_MS: i64 = 1_772_000_000_000;

/// The sensor that sends batch `batch_id`, which is also its message key.
#[must_use]
pub fn sensor_of(batch_id: u64) -> String {
    format!("sensor-{}", batch_id % SENSORS)
}

/// The region of batch `batch_id`: none for one batch in ten.
fn region_of(batch_id: u64) -> Option<String> {
    (!batch_id.is_multiple_of(10)).then(|| format!("region-{}", batch_id % 7))
}

/// The metric name of event `seq` of batch `batch_id`.
fn name_of(batch_id: u64, seq: u32) -> String {
    format!("metric_{}", (batch_id * 31 + u64::from(seq)) % NAMES)
}

/// The unit of event `seq` of batch `batch_id`.
fn unit_of(batch_id: u64, seq: u32) -> &'static str {
    UNITS[usize::try_from((batch_id * 7 + u64::from(seq)) % 8).expect("below 8")]
}

/// The reading of event `seq` of batch `batch_id`, below 2^31.
fn value_of(batch_id: u64, seq: u32) -> i64 {
    let v = (batch_id.wrapping_mul(1_000_003) + u64::from(seq) * 97) % 2_147_483_647;
    i64::try_from(v).expect("below 2^31")
}

/// The quality of event `seq` of batch `batch_id`: none for one event in five.
fn quality_of(batch_id: u64, seq: u32) -> Option<f64> {
    let s = u64::from(seq);
    if (batch_id + s).is_multiple_of(5) {
        return None;
    }
    let hundredths = u32::try_from((batch_id * 13 + s * 7) % 100).expect("below 100");
    Some(f64::from(hundredths) / 100.0)
}

/// The tags of event `seq` of batch `batch_id`: zero to three of them.
fn tags_of(batch_id: u64, seq: u32) -> Vec<String> {
    let s = u64::from(seq);
    (0..(batch_id + s) % 4)
        .map(|j| format!("tag-{}", (batch_id + s + j) % TAGS))
        .collect()
}

/// Whether the flatten keeps an event with this unit and quality.
fn kept(unit: &str, quality: Option<f64>) -> bool {
    unit != DROP_UNIT && !matches!(quality, Some(q) if q < QUALITY_FLOOR)
}

/// Whether the flatten keeps event `seq` of batch `batch_id`.
fn keeps(batch_id: u64, seq: u32) -> bool {
    kept(unit_of(batch_id, seq), quality_of(batch_id, seq))
}

/// The partition batch `batch_id` is produced to.
#[must_use]
pub fn partition_of(batch_id: u64) -> i32 {
    let partitions = u64::try_from(PARTITIONS).expect("positive");
    i32::try_from(batch_id % partitions).expect("below the partition count")
}

/// Batch `batch_id` as a bare Avro datum under [`sensor::SCHEMA`].
#[must_use]
pub fn message(batch_id: u64) -> Vec<u8> {
    let names: Vec<String> = (0..EVENTS_PER_BATCH)
        .map(|seq| name_of(batch_id, seq))
        .collect();
    let tags: Vec<Vec<String>> = (0..EVENTS_PER_BATCH)
        .map(|seq| tags_of(batch_id, seq))
        .collect();
    let events: Vec<sensor::Event<'_>> = (0..EVENTS_PER_BATCH)
        .map(|seq| {
            let at = usize::try_from(seq).expect("below 100");
            sensor::Event {
                seq: i32::try_from(seq).expect("below 100"),
                name: &names[at],
                unit: unit_of(batch_id, seq),
                value: value_of(batch_id, seq),
                quality: quality_of(batch_id, seq),
                tags: &tags[at],
            }
        })
        .collect();
    let id = i64::try_from(batch_id).expect("batch_id fits i64");
    let region = region_of(batch_id);
    sensor::datum(&sensor::Batch {
        batch_id: id,
        sensor: &sensor_of(batch_id),
        region: region.as_deref(),
        batch_ts_ms: BASE_TS_MS + id,
        send_ts_us: BASE_TS_MS * 1000 + id,
        events: &events,
    })
}

/// The rows a run over batches `0..messages` writes.
#[must_use]
pub fn expected_rows(messages: u64) -> u64 {
    (0..messages)
        .map(|batch_id| {
            (0..EVENTS_PER_BATCH)
                .filter(|&seq| keeps(batch_id, seq))
                .count() as u64
        })
        .sum()
}

/// One message, decoded borrowed: each string points into the payload.
#[derive(Debug, Deserialize)]
pub struct SensorBatch<'a> {
    /// The batch's identifier.
    pub batch_id: i64,
    /// The sensor that sent it.
    #[serde(borrow)]
    pub sensor: &'a str,
    /// Its region, when it has one.
    #[serde(borrow)]
    pub region: Option<&'a str>,
    /// When it was taken, in milliseconds since the Unix epoch.
    pub batch_ts_ms: i64,
    /// When it was sent, in microseconds since the Unix epoch.
    pub send_ts_us: i64,
    /// Its events. Decoding grows this `Vec` one event at a time.
    #[serde(borrow)]
    pub events: Vec<Event<'a>>,
}

/// One event of a [`SensorBatch`].
#[derive(Debug, Deserialize)]
pub struct Event<'a> {
    /// Its position in the batch.
    pub seq: i32,
    /// The metric's name.
    #[serde(borrow)]
    pub name: &'a str,
    /// The metric's unit.
    #[serde(borrow)]
    pub unit: &'a str,
    /// The reading.
    pub value: i64,
    /// The reading's quality, when there is one.
    pub quality: Option<f64>,
    /// Its tags.
    #[serde(borrow)]
    pub tags: Vec<&'a str>,
}

/// The record family the pipeline decodes into.
#[derive(Debug)]
pub struct BatchFam;

impl RecFamily for BatchFam {
    type Rec<'buf> = SensorBatch<'buf>;
}

/// One row of the benchmark's table, in [`COLUMNS`]' order.
#[derive(Debug, Serialize)]
pub struct Row<'a> {
    /// The batch's identifier.
    pub batch_id: u64,
    /// The event's position in its batch.
    pub event_seq: u16,
    /// The sensor.
    pub sensor: &'a str,
    /// The region, empty when the batch has none.
    pub region: &'a str,
    /// The metric's name in ASCII upper case.
    pub name_upper: String,
    /// The metric's unit.
    pub unit: &'a str,
    /// The reading.
    pub value: i64,
    /// The reading times 1000 over the event's position plus one.
    pub value_scaled: i64,
    /// The reading's quality.
    pub quality: Option<f64>,
    /// The tags, in the `Vec` the decode built.
    pub tags: Vec<&'a str>,
    /// When the batch was taken.
    pub batch_ts: DateTime64Millis,
    /// When the batch was sent.
    pub send_ts: DateTime64Micros,
}

/// The record family the flatten emits.
#[derive(Debug)]
pub struct RowFam;

impl RecFamily for RowFam {
    type Rec<'buf> = Row<'buf>;
}

/// The benchmark table's columns, without the one the server fills. The
/// Native encoder builds a dictionary for each `LowCardinality` column.
pub const COLUMNS: &[(&str, &str)] = &[
    ("batch_id", "UInt64"),
    ("event_seq", "UInt16"),
    ("sensor", "LowCardinality(String)"),
    ("region", "LowCardinality(String)"),
    ("name_upper", "LowCardinality(String)"),
    ("unit", "LowCardinality(String)"),
    ("value", "Int64"),
    ("value_scaled", "Int64"),
    ("quality", "Nullable(Float64)"),
    ("tags", "Array(LowCardinality(String))"),
    ("batch_ts", "DateTime64(3)"),
    ("send_ts", "DateTime64(6)"),
];

/// The flatten: one row for each event the workload keeps.
///
/// # Panics
///
/// Panics on a negative `batch_id` or an event position outside `0..65536`,
/// which the corpus never holds.
pub fn flatten<'buf>(batch: SensorBatch<'buf>, mut emit: impl FnMut(Row<'buf>)) {
    let batch_id = u64::try_from(batch.batch_id).expect("batch_id is not negative");
    let region = batch.region.unwrap_or("");
    for e in batch.events {
        if !kept(e.unit, e.quality) {
            continue;
        }
        let seq = u16::try_from(e.seq).expect("seq fits u16");
        emit(Row {
            batch_id,
            event_seq: seq,
            sensor: batch.sensor,
            region,
            name_upper: e.name.to_ascii_uppercase(),
            unit: e.unit,
            value: e.value,
            value_scaled: e.value * 1000 / (i64::from(seq) + 1),
            quality: e.quality,
            tags: e.tags,
            batch_ts: DateTime64Millis(batch.batch_ts_ms),
            send_ts: DateTime64Micros(batch.send_ts_us),
        });
    }
}

/// [`flatten`] as the pipeline's `flat_map` stage. The emitter keeps any
/// backpressure it meets and the chain reads it after this returns, so
/// every event of the message is emitted.
pub fn explode<'buf>(batch: SensorBatch<'buf>, out: &mut Emitter<'_, RowFam>) {
    flatten(batch, |row| {
        out.emit(row);
    });
}

/// The pipeline's configuration at `threads` threads, named `name`. Its
/// source and sink are built in code.
#[must_use]
pub fn pipeline_yaml(name: &str, threads: usize) -> String {
    format!(
        "pipeline: {{ name: {name}, threads: {threads}, io_threads: 2 }}\n\
         admin: {{ listen: none }}\n\
         metrics: {{ exporter: none }}\n\
         source: {{ kafka: {{}} }}\n\
         sink: {{ discard: {{}} }}\n"
    )
}

/// Waits until `ready` answers true or `deadline` passes, asking every
/// `every`. Returns whether it got there.
pub fn wait_until(ready: impl Fn() -> bool, deadline: Duration, every: Duration) -> bool {
    let end = SystemClock.now() + deadline;
    loop {
        if ready() {
            return true;
        }
        if SystemClock.now() >= end {
            return false;
        }
        std::thread::sleep(every);
    }
}

/// Whether the group committed every partition up to its high watermark, in
/// partition order. A partition with no commit reads as `None`.
///
/// # Errors
///
/// Names the first partition short of its watermark, and a count of
/// partitions that differs.
pub fn caught_up(committed: &[Option<i64>], watermarks: &[i64]) -> Result<(), String> {
    if committed.len() != watermarks.len() {
        return Err(format!(
            "read commits for {} partitions and watermarks for {}",
            committed.len(),
            watermarks.len()
        ));
    }
    for (partition, (commit, high)) in committed.iter().zip(watermarks).enumerate() {
        if *commit != Some(*high) {
            return Err(format!(
                "partition {partition} committed {commit:?} of its watermark {high}"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use spate_core::config::PipelineConfig;

    use super::{
        COLUMNS, caught_up, expected_rows, keeps, partition_of, pipeline_yaml, quality_of,
        region_of, sensor_of, tags_of, unit_of, value_of, wait_until,
    };

    /// The derivations give the benchmark's values for one batch.
    #[test]
    fn a_batch_has_the_benchmarks_fields() {
        assert_eq!(sensor_of(1025), "sensor-1");
        assert_eq!(region_of(20), None);
        assert_eq!(region_of(23).as_deref(), Some("region-2"));
        assert_eq!(unit_of(1, 3), "ms");
        assert_eq!(unit_of(0, 3), "drop");
        assert_eq!(value_of(2, 1), 2_000_103);
        assert_eq!(quality_of(2, 3), None);
        assert_eq!(quality_of(1, 1), Some(0.2));
        assert_eq!(tags_of(1, 2), ["tag-3", "tag-4", "tag-5"]);
        assert!(tags_of(2, 2).is_empty());
        assert_eq!(partition_of(70), 6);
        assert_eq!(partition_of(31), 31);
    }

    /// An event is dropped for the drop unit or a quality under the floor,
    /// and kept at the floor or with no quality.
    #[test]
    fn the_filter_drops_the_unit_and_low_quality() {
        assert!(!keeps(0, 3), "the drop unit");
        assert!(!keeps(0, 1), "quality 0.07");
        assert!(keeps(1, 1), "quality 0.2, at the floor");
        assert!(keeps(0, 0), "no quality");
    }

    /// The count over a range is the sum of each batch's kept events: 100
    /// events, less the drop unit's 12 or 13, less those under the floor.
    #[test]
    fn the_expected_rows_sum_each_batch() {
        assert_eq!(expected_rows(0), 0);
        let one = expected_rows(1);
        assert!((70..88).contains(&one), "batch 0 keeps {one}");
        let two = expected_rows(2);
        assert_eq!(two - one, (0..100).filter(|&s| keeps(1, s)).count() as u64);
    }

    /// The configuration parses, at the thread count asked for.
    #[test]
    fn the_configuration_parses_at_its_thread_count() {
        let config = PipelineConfig::from_str(&pipeline_yaml("arena-threads", 16))
            .expect("the configuration parses");
        assert_eq!(config.pipeline.threads, Some(16));
        assert_eq!(config.pipeline.name, "arena-threads");
    }

    /// The column list names each field of a row, in order.
    #[test]
    fn the_columns_follow_the_row() {
        let names: Vec<&str> = COLUMNS.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            [
                "batch_id",
                "event_seq",
                "sensor",
                "region",
                "name_upper",
                "unit",
                "value",
                "value_scaled",
                "quality",
                "tags",
                "batch_ts",
                "send_ts"
            ]
        );
    }

    /// The wait returns at the first ready answer, and at a zero deadline
    /// it asks once and returns.
    #[test]
    fn the_wait_ends_when_ready_or_at_the_deadline() {
        let asked = Cell::new(0);
        let third = || {
            asked.set(asked.get() + 1);
            asked.get() == 3
        };
        assert!(wait_until(third, Duration::from_secs(3600), Duration::ZERO));
        assert_eq!(asked.get(), 3);
        assert!(wait_until(|| true, Duration::ZERO, Duration::ZERO));
        asked.set(0);
        let never = || {
            asked.set(asked.get() + 1);
            false
        };
        assert!(!wait_until(never, Duration::ZERO, Duration::ZERO));
        assert_eq!(asked.get(), 1);
    }

    /// Every partition has to reach its watermark: one short of it, one with
    /// no commit, or a missing partition fails.
    #[test]
    fn caught_up_needs_every_partition() {
        assert_eq!(caught_up(&[Some(3), Some(0)], &[3, 0]), Ok(()));
        let short = caught_up(&[Some(3), Some(1)], &[3, 2]).unwrap_err();
        assert!(short.starts_with("partition 1 "), "{short}");
        assert!(caught_up(&[None], &[0]).is_err(), "no commit");
        assert!(
            caught_up(&[Some(3)], &[3, 2]).is_err(),
            "a partition missing"
        );
        assert!(caught_up(&[Some(4)], &[3]).is_err(), "past the watermark");
    }
}
