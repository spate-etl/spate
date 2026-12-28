//! Records what the shipped Kafka to ClickHouse example does when ClickHouse
//! goes down, when its own process is killed, and when it is asked to stop.
//! The charts on the documentation site draw these recordings.
//!
//! ```sh
//! cargo xtask bench recovery
//! ```
//!
//! Each run starts its own servers, feeds the topic at a fixed rate, and does
//! one thing to the pipeline. Afterwards the table says which batch each row
//! arrived in. The three files are written together, and only when every
//! record of every run reached the table. A run that lost one exits non-zero
//! and leaves its recording under the target directory.
//!
//! This is a recording of one machine, and no measure of throughput. It lives
//! beside the end-to-end harness it runs on. Nothing runs it in CI.

#![expect(
    clippy::print_stderr,
    reason = "a run of minutes says where it has got to"
)]

#[path = "../tests/e2e_support/mod.rs"]
mod support;

use apache_avro::Schema;
use rdkafka::producer::{BaseRecord, Producer};
use serde::Serialize;
use spate::clock::{Clock as _, Stopwatch, SystemClock, wall_now};
use spate_bench::fingerprint::Host;
use spate_test::{HANG, metric_sum};
use spate_test_support::{container_image, producer, selected_lane, send};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::Harness;
use support::example::{
    Example, ORDER_SCHEMA, ORDER_SCHEMA_ID, ch_env, order, order_line, render_config, spawn_built,
};

const EXAMPLE: &str = "kafka_avro_to_clickhouse";
const TOPIC: &str = "orders";
const PARTITIONS: i32 = 4;
/// Records produced each second.
const RATE: u32 = 20_000;

/// Time between the first rows and the start of the recording, so the records
/// that queued while the consumer group formed are out of the way.
const SETTLE: Duration = Duration::from_secs(3);
/// Normal work recorded before anything happens.
const BEFORE: Duration = Duration::from_secs(10);
/// How long ClickHouse stays down.
const OUTAGE: Duration = Duration::from_secs(60);
/// Time a supervisor takes to start the process again.
const RESTART: Duration = Duration::from_secs(2);
/// Length of each recording.
const OUTAGE_LENGTH: Duration = Duration::from_secs(85);
const RESTART_LENGTH: Duration = Duration::from_secs(30);
/// Time between two readings of the records waiting.
const SAMPLE: Duration = Duration::from_millis(500);

/// The setting the kill and the stop add to the shipped configuration. With a
/// fixed member id the broker gives a restarted process its partitions back at
/// once.
const MEMBER_ID: &str = "group.instance.id: orders-0";

const SCENARIOS: [Scenario; 3] = [Scenario::Outage, Scenario::Kill, Scenario::Stop];

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
enum Scenario {
    Outage,
    Kill,
    Stop,
}

impl Scenario {
    fn name(self) -> &'static str {
        match self {
            Scenario::Outage => "outage",
            Scenario::Kill => "kill",
            Scenario::Stop => "stop",
        }
    }
}

/// One recording, as the site reads it. Times are milliseconds from the start
/// of the recording, and a batch from before it has a negative one.
#[derive(Serialize)]
struct Recording {
    scenario: Scenario,
    conditions: Conditions,
    length_ms: i64,
    /// Records the broker holds.
    produced: u64,
    /// Rows in the table.
    rows: u64,
    /// Different records in the table.
    distinct: u64,
    events: Vec<Event>,
    /// Time, records waiting at the source, and whether the source was paused.
    /// Only the outage has them: a restart resets the count of records read.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    waiting: Vec<(i64, u64, bool)>,
    /// Time, rows, and how many of those rows an earlier batch already held.
    batches: Vec<(i64, u64, u64)>,
}

#[derive(Clone, Serialize)]
struct Conditions {
    /// `git describe` of the last commit that changed the engine or the example.
    spate: String,
    kafka: String,
    clickhouse: String,
    cpu: String,
    cores: usize,
    date: String,
    records_per_second: u32,
    partitions: i32,
}

#[derive(Serialize)]
struct Event {
    at_ms: i64,
    what: &'static str,
}

fn main() {
    let Some(out) = out_dir() else {
        eprintln!("recovery_runs: nothing to do; `cargo xtask bench recovery` records the runs");
        return;
    };
    let spate = engine_version();
    let recordings = SCENARIOS.map(|scenario| record(scenario, &spate));
    std::fs::create_dir_all(&out).expect("create the output directory");
    for (scenario, text) in SCENARIOS.iter().zip(recordings) {
        let path = out.join(format!("{}.json", scenario.name()));
        std::fs::write(&path, text).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    }
    eprintln!("recovery_runs: wrote {}", out.display());
}

/// The directory after `--out`. A plain `cargo bench` runs every target and
/// passes none.
fn out_dir() -> Option<PathBuf> {
    let mut args = std::env::args_os().skip_while(|arg| arg != "--out");
    args.next()?;
    Some(args.next().expect("--out takes a directory").into())
}

/// `git describe` of the last commit that changed the source of the engine or
/// the example, so a recording made on a branch names a commit `main` holds. A
/// commit that changes dependencies alone leaves the name as it was.
///
/// Panics when anything the runs build from has uncommitted changes, because
/// no commit names that code.
fn engine_version() -> String {
    const SOURCE: [&str; 2] = [":(top,glob)crates/*/src/**", ":(top)crates/spate/examples"];
    const BUILD: [&str; 5] = [
        ":(top)Cargo.lock",
        ":(top)Cargo.toml",
        ":(top).cargo",
        ":(top,glob)crates/*/Cargo.toml",
        ":(top,glob)crates/*/build.rs",
    ];
    let changed = git(
        &["status", "--porcelain", "--"],
        &[&SOURCE[..], &BUILD].concat(),
    );
    assert!(
        changed.is_empty(),
        "commit these before recording:\n{changed}"
    );
    let commit = git(&["log", "-1", "--format=%H", "--"], &SOURCE);
    git(&["describe", "--tags", "--match", "v[0-9]*"], &[&commit])
}

fn git(args: &[&str], more: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(args)
        .args(more)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Run one scenario and return its recording as JSON, after checking that
/// every record reached the table.
fn record(scenario: Scenario, spate: &str) -> String {
    eprintln!("recovery_runs: recording the {}", scenario.name());
    let h = Harness::start();
    h.register_schema(ORDER_SCHEMA_ID, ORDER_SCHEMA);
    // The example names its columns, so it never sees `arrived`, which the
    // server fills once per batch.
    h.rt.block_on(
        h.ch_client()
            .query(
                "CREATE TABLE orders (\
                     order_id UInt64, customer_id UInt32, region LowCardinality(String), \
                     placed_at DateTime64(3), total_cents UInt64, \
                     arrived DateTime64(3) MATERIALIZED now64(3)) \
                 ENGINE = MergeTree ORDER BY order_id \
                 SETTINGS non_replicated_deduplication_window = 100",
            )
            .execute(),
    )
    .expect("create the table");
    h.create_topic(TOPIC, PARTITIONS);
    let conditions = conditions(&h, spate);
    let ahead = clock_ahead(&h);

    let start = {
        let config = config(scenario);
        let env = ch_env(&h);
        move |part: u32| {
            let log = format!("recovery-{}-{part}", scenario.name());
            spawn_built(EXAMPLE, "release", &log, Some(&config), &env)
        }
    };
    let mut example = start(1);

    let done = AtomicBool::new(false);
    let (run, sent) = thread::scope(|scope| {
        let feed = scope.spawn(|| produce(&h.brokers, &done));
        // Also set when the run panics, or the scope would wait for the feed.
        let stop = SetOnDrop(&done);
        example
            .wait_for(
                "the first rows",
                || h.count_once(TOPIC),
                |read| read.as_ref().is_ok_and(|&rows| rows > 0),
            )
            .expect("the wait ends on a read");
        thread::sleep(SETTLE);
        let run = act(scenario, &h, example, &start);
        drop(stop);
        (run, feed.join().expect("the feed ends"))
    });

    let produced = broker_end(&h).expect("read the end offsets");
    let distinct_sql = "SELECT uniqExact(order_id) FROM orders";
    let landed = Stopwatch::start(&SystemClock);
    let mut distinct = h.scalar(distinct_sql);
    while distinct < produced && landed.elapsed(&SystemClock) < HANG {
        thread::sleep(SAMPLE);
        distinct = h.scalar(distinct_sql);
    }
    run.example.terminate();

    let origin = unix_ms(run.origin) + ahead;
    let recording = Recording {
        scenario,
        conditions,
        length_ms: millis(run.length),
        produced,
        rows: h.count(TOPIC),
        distinct: h.scalar(distinct_sql),
        events: run.events,
        waiting: run.waiting,
        batches: batches(&h, origin),
    };
    let text = serde_json::to_string(&recording).expect("a recording is JSON") + "\n";
    let kept =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("recovery-{}.json", scenario.name()));
    std::fs::write(&kept, &text).expect("keep the recording");
    eprintln!(
        "recovery_runs: produced {produced}, rows {}, distinct {}",
        recording.rows, recording.distinct
    );
    assert_eq!(
        (sent, recording.distinct),
        (produced, produced),
        "records sent and distinct records in the table, against what the broker holds; \
         the recording is in {}",
        kept.display()
    );
    text
}

/// What happened between the start of a recording and its end.
struct Run {
    origin: SystemTime,
    length: Duration,
    events: Vec<Event>,
    waiting: Vec<(i64, u64, bool)>,
    /// The process running at the end.
    example: Example,
}

fn act(
    scenario: Scenario,
    h: &Harness,
    mut example: Example,
    start: &impl Fn(u32) -> Example,
) -> Run {
    let origin = wall_now();
    let clock = Stopwatch::start(&SystemClock);
    let now = || millis(clock.elapsed(&SystemClock));
    let sleep_until = |at: Duration| thread::sleep(at.saturating_sub(clock.elapsed(&SystemClock)));
    let mut events = Vec::new();
    let mut waiting = Vec::new();
    let mut event = |what| {
        events.push(Event { at_ms: now(), what });
    };

    let (length, example) = match scenario {
        Scenario::Outage => {
            let admin = example.admin();
            let probe = support::probe_consumer(&h.brokers, "recovery-probe");
            let mut sample_until = |until: Duration| {
                let mut next = clock.elapsed(&SystemClock);
                while next < until {
                    sleep_until(next);
                    let at = now();
                    let ends = support::ends_once(&probe, TOPIC, PARTITIONS)
                        .unwrap_or_else(|e| panic!("read the end offsets: {e}"));
                    let (_, body) = support::http_get(admin, "/metrics");
                    let read = metric_sum(&body, "spate_source_records_total", &[])
                        .expect("the records read");
                    let paused = metric_sum(&body, "spate_backpressure_paused", &[])
                        .expect("the pause state");
                    // The end offsets are read first, so a record can be
                    // counted as read and not yet as produced.
                    let left = (ends.iter().sum::<i64>() as f64 - read).max(0.0);
                    waiting.push((at, left as u64, paused > 0.0));
                    next += SAMPLE;
                }
                sleep_until(until);
            };
            sample_until(BEFORE);
            event("destination down");
            h.kill_clickhouse();
            sample_until(BEFORE + OUTAGE);
            h.restart_clickhouse();
            event("destination back");
            sample_until(OUTAGE_LENGTH);
            (OUTAGE_LENGTH, example)
        }
        Scenario::Kill => {
            sleep_until(BEFORE);
            event("killed");
            example.kill();
            sleep_until(BEFORE + RESTART);
            event("restarted");
            let example = start(2);
            sleep_until(RESTART_LENGTH);
            (RESTART_LENGTH, example)
        }
        Scenario::Stop => {
            sleep_until(BEFORE);
            event("asked to stop");
            example.terminate();
            event("exited");
            thread::sleep(RESTART);
            event("restarted");
            let example = start(2);
            sleep_until(RESTART_LENGTH);
            (RESTART_LENGTH, example)
        }
    };
    Run {
        origin,
        length,
        events,
        waiting,
        example,
    }
}

/// The shipped configuration, with a fixed member id on the runs that restart.
fn config(scenario: Scenario) -> PathBuf {
    let shipped = render_config(EXAMPLE);
    let mut text = std::fs::read_to_string(&shipped).expect("read the rendered config");
    if scenario != Scenario::Outage {
        let line = "      auto.offset.reset: earliest\n";
        assert_eq!(text.matches(line).count(), 1, "one place for the member id");
        text = text.replace(line, &format!("{line}      {MEMBER_ID}\n"));
    }
    let path = shipped.with_file_name(format!("recovery-{}.yaml", scenario.name()));
    std::fs::write(&path, text).expect("write the config");
    path
}

struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Produce orders at [`RATE`] until `done`, and return how many.
fn produce(brokers: &str, done: &AtomicBool) -> u64 {
    let producer = producer(brokers).unwrap_or_else(|e| panic!("{e}"));
    let schema = Schema::parse_str(ORDER_SCHEMA).expect("order schema");
    let clock = Stopwatch::start(&SystemClock);
    let mut sent = 0_u64;
    while !done.load(Ordering::Relaxed) {
        let due = (clock.elapsed(&SystemClock).as_secs_f64() * f64::from(RATE)) as u64;
        let deadline = SystemClock.now() + HANG;
        while sent < due {
            let id = i64::try_from(sent).expect("order id");
            let (key, datum) = order(&schema, id, vec![order_line("KBD-01", 2, 7_900)]);
            let payload = spate_test::confluent_frame(ORDER_SCHEMA_ID, &datum);
            let record = BaseRecord::to(TOPIC).payload(&payload).key(&key);
            send(&producer, record, deadline).unwrap_or_else(|e| panic!("{e}"));
            sent += 1;
        }
        producer.poll(Duration::from_millis(5));
    }
    producer.flush(HANG).expect("flush");
    sent
}

fn broker_end(h: &Harness) -> Result<u64, String> {
    let total: i64 = h.end_offsets_once(TOPIC, PARTITIONS)?.iter().sum();
    u64::try_from(total).map_err(|e| e.to_string())
}

/// Each batch in arrival order: its time after `origin`, its rows, and how
/// many of them an earlier batch already held.
fn batches(h: &Harness, origin: i64) -> Vec<(i64, u64, u64)> {
    let text = h.text(&format!(
        "SELECT toJSONString(arraySort(groupArray([at, rows, again]))) FROM (\
             SELECT toInt32(toUnixTimestamp64Milli(arrived) - {origin}) AS at, \
                    toInt32(count()) AS rows, toInt32(countIf(nth > 1)) AS again \
             FROM (SELECT arrived, \
                          row_number() OVER (PARTITION BY order_id ORDER BY arrived) AS nth \
                   FROM orders) \
             GROUP BY at)"
    ));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("read the batches: {e}\n{text}"))
}

/// Milliseconds ClickHouse's clock is ahead of this process's. The server runs
/// in a virtual machine on some hosts, with a clock of its own.
fn clock_ahead(h: &Harness) -> i64 {
    (0..5)
        .map(|_| {
            let before = unix_ms(wall_now());
            let server = h.scalar("SELECT toUInt64(toUnixTimestamp64Milli(now64(3)))");
            let after = unix_ms(wall_now());
            let server = i64::try_from(server).expect("a server time");
            (after - before, server - i64::midpoint(before, after))
        })
        .min()
        .expect("five readings")
        .1
}

fn conditions(h: &Harness, spate: &str) -> Conditions {
    assert_eq!(
        selected_lane("kafka"),
        "apache",
        "the recordings name Apache Kafka; unset SPATE_KAFKA_LANE"
    );
    let host = Host::detect();
    Conditions {
        spate: spate.to_owned(),
        kafka: container_image(&["kafka"]).1,
        clickhouse: h.text("SELECT version()"),
        cpu: host.cpu,
        cores: host.cores,
        date: h.text("SELECT toString(today())"),
        records_per_second: RATE,
        partitions: PARTITIONS,
    }
}

fn unix_ms(at: SystemTime) -> i64 {
    millis(at.duration_since(UNIX_EPOCH).expect("a clock past 1970"))
}

fn millis(span: Duration) -> i64 {
    i64::try_from(span.as_millis()).expect("milliseconds")
}
