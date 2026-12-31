//! The Kafka feed against a real broker, for what the MockCluster does not
//! model: a member that dies is evicted at the session timeout, where the
//! mock evicts an unpolled member on a timer of its own, a topic's
//! configuration, which the mock does not describe, a rebalance held open,
//! which the mock refuses every commit during, a confirmed write's
//! place below the high watermark, and another writer's transaction, whose
//! last stable offset and aborted ranges the mock does not model.
//!
//! Every test needs Docker and is `#[ignore]`d. Run them with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_kafka
//! ```

mod support;

use support::Raw as _;

use rdkafka::Offset;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::Producer as _;
use spate_core::clock::tokio::TestClock as IoTestClock;
use spate_core::clock::{Clock as _, Stopwatch, SystemClock, TestClock};
use spate_core::error::{ConnectError, ConnectErrorKind};
use spate_core::feed::{DEFAULT_SETTLING_WINDOW, DepthOf, Feed, STOP_RESERVE, Unit};
use spate_core::pipeline::ExitState;
use spate_kafka::{KafkaFeed, KafkaFeedPublisher};
use spate_test::{HANG, WriteOutcome, wait_for_value, wait_until};
use spate_test_s3_feed::{
    DRAIN_TIMEOUT, TWO_RANGES, data_dir, recs, sorted, stage, two_range_unit, written,
};
use spate_test_support::{ChildTest, KafkaBroker, SingleBroker};
use std::path::PathBuf;
use std::time::Duration;
use support::feed::{
    ATTEMPT, ATTEMPT_PARTITIONS, BoundedJob, DEAD, FeedClock, HeldUnit, ON_BROKER, RETRY, WORK,
    Worker, assert_stalled, bounded_section, committed, committed_once, create_topics, direct_on,
    direct_with, exists, feed_yaml, group_stable, high_watermark, high_watermark_once, hold_for,
    hold_open, launch_bounded, launch_source, launch_stopping, launch_with, list_once,
    open_transaction_with, produce_raw, produce_with_headers, publish, publisher_on, read_attempts,
    read_depth, run_to_exit,
};
use support::{
    TRANSACTION_TIMEOUT, Transaction, delete_records_below, log_end, log_end_once,
    produce_transaction,
};

/// The members' session timeout. A member that dies holds its partitions
/// for this long after its last heartbeat.
const SESSION: Duration = Duration::from_secs(6);

/// The members' heartbeat interval, as the harness's section sets it. A
/// member's last heartbeat comes at most this long before it dies.
const HEARTBEAT: Duration = Duration::from_secs(2);

/// The variables the parent hands the killed worker.
const CHILD_BROKERS: &str = "SPATE_FEED_CHILD_BROKERS";
const CHILD_GROUP: &str = "SPATE_FEED_CHILD_GROUP";
const CHILD_DATA: &str = "SPATE_FEED_CHILD_DATA";
const CHILD_MARKER: &str = "SPATE_FEED_CHILD_MARKER";
/// The attempt cap the killed worker runs at, when the parent sets one.
const CHILD_CAP: &str = "SPATE_FEED_CHILD_CAP";

/// The `feed:` section both workers run, at the session timeout above.
fn section(brokers: &str, group: &str) -> String {
    section_with(brokers, group, "")
}

/// [`section`] with `extra` added to the section, beside `kafka:`.
fn section_with(brokers: &str, group: &str, extra: &str) -> String {
    feed_yaml(brokers, group, extra, "").replace(
        "session.timeout.ms: \"6000\"",
        &format!("session.timeout.ms: \"{}\"", SESSION.as_millis()),
    )
}

/// The child half of `a_unit_whose_worker_is_killed_mid_read_is_delivered_again`:
/// worker A reads the unit, holds its first write, writes the marker file and
/// waits to be killed. Without the parent's variables it does nothing.
#[test]
#[ignore = "requires Docker"]
fn worker_a_holds_a_unit_until_it_is_killed() {
    let Ok(brokers) = std::env::var(CHILD_BROKERS) else {
        return;
    };
    let group = std::env::var(CHILD_GROUP).unwrap();
    let data = PathBuf::from(std::env::var_os(CHILD_DATA).unwrap());
    let marker = PathBuf::from(std::env::var_os(CHILD_MARKER).unwrap());
    let cap = std::env::var(CHILD_CAP)
        .map_or_else(|_| String::new(), |cap| format!("  attempt_cap: {cap}\n"));
    let a = launch_with(
        ON_BROKER,
        &data,
        &section_with(&brokers, &group, &cap),
        |sink| {
            sink.enqueue_global(WriteOutcome::ok().held());
        },
    );
    wait_until(HANG, "A holds the unit's write", || {
        a.script.held_writes() == 1
    });
    std::fs::write(&marker, b"held").unwrap();
    loop {
        std::thread::park();
    }
}

/// Pins that a unit whose worker dies mid-read returns after the session
/// timeout, and that the read it died in counts: worker A, a child process,
/// is killed with SIGKILL while it holds the unit's write, and worker B,
/// which joins after the kill, reads the unit from its start with 2, writes
/// every row and commits its offset. The attempt record holds 1, then 2,
/// then a tombstone.
#[test]
#[ignore = "requires Docker"]
fn a_unit_whose_worker_is_killed_mid_read_is_delivered_again() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("killed");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let marker = dir.path().join("held");
    let rows = recs("k", 3);
    let unit = stage(&data, "k.ndjson", &rows);
    // As a publish writes it: the id as the key, the body as the value.
    produce_raw(&brokers, WORK, &[(Some(unit.id.as_bytes()), &unit.body)]);

    let a = ChildTest::spawn("worker_a_holds_a_unit_until_it_is_killed", |child| {
        child
            .arg("--ignored")
            .env(CHILD_BROKERS, &brokers)
            .env(CHILD_GROUP, &group)
            .env(CHILD_DATA, &data)
            .env(CHILD_MARKER, &marker)
    });
    wait_until(HANG, "A holds the unit's write", || {
        marker.try_exists().expect("stat the marker")
    });
    let status = a.kill();
    let killed = Stopwatch::start(&SystemClock);
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9), "{status:?}");
    }

    // B's join waits for A's session to lapse, and B is then assigned the
    // partition at the offset A never committed past.
    let b = launch_with(ON_BROKER, &data, &section(&brokers, &group), |_| {});
    wait_until(HANG, "B reads the unit", || {
        !b.recording.deliveries().is_empty()
    });
    assert_eq!(b.recording.deliveries()[0], 2);
    // Elapsed time is the property: B is assigned the partition only once A's
    // session lapses on the broker.
    let waited = killed.elapsed(&SystemClock);
    assert!(
        waited >= SESSION - HEARTBEAT,
        "B read the unit {waited:?} after A was killed, inside A's session"
    );
    wait_for_value(
        HANG,
        "B writes every row and commits the unit's offset",
        || Ok::<_, String>((written(&b.script), committed_once(&brokers, &group, WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted(rows.clone()) && *at == Some(1)
            })
        },
    )
    .expect("the wait ends on a read");
    // The unit's identity, `units/0/0`, hashes to partition 1 of 2.
    let records: Vec<(i32, Option<u32>)> = read_attempts(&brokers, ATTEMPT_PARTITIONS, 3)
        .into_iter()
        .map(|(partition, _, count)| (partition, count))
        .collect();
    assert_eq!(records, [(1, Some(1)), (1, Some(2)), (1, None)]);
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Pins that a unit that kills its worker on every read reaches the
/// dead-letter topic: at `attempt_cap: 2`, two children are each killed
/// with SIGKILL while they hold the unit, and worker B, which joins after,
/// moves the unit to the dead-letter topic without reading it and commits
/// its offset.
#[test]
#[ignore = "requires Docker"]
fn a_unit_that_kills_its_worker_at_each_read_reaches_the_dead_letter_topic() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("killed-twice");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let unit = stage(&data, "k.ndjson", &recs("k", 3));
    produce_raw(&brokers, WORK, &[(Some(unit.id.as_bytes()), &unit.body)]);

    for read in 1..=2 {
        let marker = dir.path().join(format!("held-{read}"));
        let child = ChildTest::spawn("worker_a_holds_a_unit_until_it_is_killed", |child| {
            child
                .arg("--ignored")
                .env(CHILD_BROKERS, &brokers)
                .env(CHILD_GROUP, &group)
                .env(CHILD_DATA, &data)
                .env(CHILD_MARKER, &marker)
                .env(CHILD_CAP, "2")
        });
        wait_until(HANG, &format!("child {read} holds the unit"), || {
            marker.try_exists().expect("stat the marker")
        });
        child.kill();
    }

    let b = launch_with(
        ON_BROKER,
        &data,
        &section_with(&brokers, &group, "  attempt_cap: 2\n"),
        |_| {},
    );
    wait_for_value(
        HANG,
        "B dead-letters the unit and commits its offset",
        || {
            Ok::<_, String>((
                high_watermark_once(&brokers, DEAD, 0)?,
                committed_once(&brokers, &group, WORK)?,
            ))
        },
        |read| *read == Ok((1, Some(1))),
    )
    .expect("the wait ends on a read");
    assert!(b.recording.deliveries().is_empty(), "B read the unit");
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Create each topic of `topics`, one partition each, with its
/// configuration entries.
fn create_configured(brokers: &str, topics: &[(String, Vec<(&str, &str)>)]) {
    let new: Vec<NewTopic<'_>> = topics
        .iter()
        .map(|(name, entries)| {
            entries.iter().fold(
                NewTopic::new(name, 1, TopicReplication::Fixed(1)),
                |topic, (k, v)| topic.set(k, v),
            )
        })
        .collect();
    support::create_visible(brokers, &new);
}

/// The retry, dead-letter and attempt topics' names for the work topic
/// `work`.
fn retry_of(work: &str) -> String {
    format!("{work}-retry")
}

fn dead_of(work: &str) -> String {
    format!("{work}-dead")
}

fn attempts_of(work: &str) -> String {
    format!("{work}-attempts")
}

/// The attempt topic of `work`, compacted.
fn compacted_attempts(work: &str) -> (String, Vec<(&'static str, &'static str)>) {
    (attempts_of(work), vec![("cleanup.policy", "compact")])
}

/// Connect a feed on the work topic `work` and its retry, dead-letter and
/// attempt topics, on a runtime like the pipeline's.
fn connect_on(brokers: &str, work: &str) -> Result<KafkaFeed, ConnectError> {
    let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: {work}\n  \
         retry_topic: {retry}\n  dead_letter_topic: {dead}\n  attempt_topic: {attempts}\n  \
         statistics_interval: 0s\n",
        group = spate_test::unique_name("checked"),
        retry = retry_of(work),
        dead = dead_of(work),
        attempts = attempts_of(work),
    ))
    .unwrap();
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    KafkaFeed::connect(
        spate_kafka::KafkaFeedConfig::from_section(&section).unwrap(),
        spate_kafka::KafkaStoreConfig::new(brokers),
        io.handle(),
    )
}

fn refusal(connected: Result<KafkaFeed, ConnectError>) -> String {
    match connected {
        Err(e) if e.kind() == ConnectErrorKind::Refused => spate_core::error::chain(&e),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins that connecting refuses a missing work, retry or dead-letter topic
/// by its role, on a broker that creates a topic on first use, and leaves
/// the topic missing.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_missing_retry_or_dead_letter_topic() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    for (work, role, missing) in [
        ("no-retry", "retry", retry_of("no-retry")),
        ("no-dead", "dead-letter", dead_of("no-dead")),
        ("no-work", "work", "no-work".to_owned()),
    ] {
        let mut present: Vec<(String, Vec<(&str, &str)>)> =
            [work.to_owned(), retry_of(work), dead_of(work)]
                .into_iter()
                .filter(|t| *t != missing)
                .map(|t| (t, vec![]))
                .collect();
        present.push(compacted_attempts(work));
        create_configured(&brokers, &present);
        let message = refusal(connect_on(&brokers, work));
        assert!(
            message.contains(&format!("the {role} topic `{missing}` does not exist")),
            "{message}"
        );
        assert!(
            !exists(&brokers, &missing),
            "connecting created `{missing}`"
        );
    }
}

/// Pins that connecting refuses a work, retry or dead-letter topic whose
/// `cleanup.policy` includes `compact`, by its role, and that topics at
/// `delete` pass, with each topic's policy in the line logged at connect.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_compacted_work_retry_or_dead_letter_topic() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    for (work, role, policy) in [
        ("compacted-work", "work", "compact"),
        ("compacted-retry", "retry", "compact,delete"),
        ("compacted-dead", "dead-letter", "compact"),
    ] {
        let compacted = match role {
            "work" => work.to_owned(),
            "retry" => retry_of(work),
            _ => dead_of(work),
        };
        let mut topics: Vec<(String, Vec<(&str, &str)>)> =
            [work.to_owned(), retry_of(work), dead_of(work)]
                .into_iter()
                .map(|t| {
                    let mut entries = vec![];
                    if t == compacted {
                        entries.push(("cleanup.policy", policy));
                    }
                    (t, entries)
                })
                .collect();
        topics.push(compacted_attempts(work));
        create_configured(&brokers, &topics);
        let message = refusal(connect_on(&brokers, work));
        assert!(
            message.contains(&format!("the {role} topic `{compacted}` is compacted")),
            "{message}"
        );
    }

    let work = "deleting";
    create_configured(
        &brokers,
        &[
            (
                work.to_owned(),
                vec![("message.timestamp.type", "LogAppendTime")],
            ),
            (retry_of(work), vec![]),
            (dead_of(work), vec![("cleanup.policy", "delete")]),
            compacted_attempts(work),
        ],
    );
    let mut connected = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        connected = Some(connect_on(&brokers, work));
    });
    connected.unwrap().unwrap();
    let line = lines
        .iter()
        .find(|l| l.contains("the Kafka feed started"))
        .unwrap_or_else(|| panic!("no connect line: {lines:#?}"));
    for field in [
        " cleanup_policy=delete",
        " retry_cleanup_policy=delete",
        " dead_letter_cleanup_policy=delete",
        " attempt_cleanup_policy=compact",
        " timestamp_type=LogAppendTime",
        " attempt_partitions=1",
    ] {
        assert!(line.contains(field), "{field}: {line}");
    }
}

/// Pins that connecting refuses a work topic created with the broker's
/// default `message.timestamp.type`, naming the topic, and that a work topic
/// stamped on append connects, with its timestamp type in the line logged at
/// connect.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_notification_topic_without_log_append_time() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    let topics_for = |work: &str, entries: Vec<(&'static str, &'static str)>| {
        vec![
            (work.to_owned(), entries),
            (retry_of(work), vec![]),
            (dead_of(work), vec![]),
            compacted_attempts(work),
        ]
    };

    let work = "stamped-by-producer";
    create_configured(&brokers, &topics_for(work, vec![]));
    let message = refusal(connect_on(&brokers, work));
    assert!(
        message.contains(&format!(
            "the work topic `{work}` keeps each message's own timestamp"
        )),
        "{message}"
    );
    assert!(
        message.contains("message.timestamp.type=LogAppendTime"),
        "{message}"
    );

    let work = "stamped-on-append";
    create_configured(
        &brokers,
        &topics_for(work, vec![("message.timestamp.type", "LogAppendTime")]),
    );
    let mut connected = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        connected = Some(connect_on(&brokers, work));
    });
    connected.unwrap().unwrap();
    let line = lines
        .iter()
        .find(|l| l.contains("the Kafka feed started"))
        .unwrap_or_else(|| panic!("no connect line: {lines:#?}"));
    assert!(line.contains(" timestamp_type=LogAppendTime"), "{line}");
}

/// Pins that connecting refuses a missing attempt topic by its role, and
/// an attempt topic whose `cleanup.policy` is anything but `compact`,
/// naming the value: `delete`, the broker's default, and `compact,delete`.
#[test]
#[ignore = "requires Docker"]
fn startup_refuses_a_missing_or_uncompacted_attempt_topic() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    for (work, policy, needle) in [
        ("no-attempts", None, "does not exist".to_owned()),
        (
            "default-attempts",
            Some(None),
            "`cleanup.policy` is `delete`".to_owned(),
        ),
        (
            "mixed-attempts",
            Some(Some("compact,delete")),
            "`cleanup.policy` is `compact,delete`".to_owned(),
        ),
    ] {
        let mut topics: Vec<(String, Vec<(&str, &str)>)> = vec![
            (work.to_owned(), vec![]),
            (retry_of(work), vec![]),
            (dead_of(work), vec![]),
        ];
        match policy {
            None => {}
            Some(None) => topics.push((attempts_of(work), vec![])),
            Some(Some(policy)) => {
                topics.push((attempts_of(work), vec![("cleanup.policy", policy)]));
            }
        }
        create_configured(&brokers, &topics);
        let message = refusal(connect_on(&brokers, work));
        assert!(
            message.contains(&format!("the attempt topic `{}`", attempts_of(work))),
            "{message}"
        );
        assert!(message.contains(&needle), "{message}");
        assert!(
            !exists(&brokers, &attempts_of(work)) || policy.is_some(),
            "connecting created the attempt topic"
        );
    }
}

/// Pins the read-your-write the gate relies on: once an `acks=all` write's
/// report confirms it, a watermark read puts the high watermark past its
/// offset, on each of 200 writes.
#[test]
#[ignore = "requires Docker"]
fn a_confirmed_write_is_below_the_next_high_watermark() {
    use rdkafka::producer::{FutureProducer, FutureRecord};
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    // The shared producer only queues; this one awaits each write's report.
    let producer: FutureProducer = support::raw_config()
        .set("bootstrap.servers", &brokers)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .build()
        .expect("producer");
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for i in 0..200 {
        let key = format!("units/0/{i}");
        let delivered = io
            .block_on(
                producer.send(
                    FutureRecord::to(ATTEMPT)
                        .partition(i % ATTEMPT_PARTITIONS)
                        .key(&key)
                        .payload(r#"{"v":1,"attempts":1}"#),
                    Duration::from_secs(30),
                ),
            )
            .map_err(|(e, _)| e)
            .expect("confirmed");
        let (_, hwm) = wait_for_value(
            HANG,
            "a watermark read of the attempt topic",
            || {
                rdkafka::producer::Producer::client(&producer).fetch_watermarks(
                    ATTEMPT,
                    delivered.partition,
                    Duration::from_secs(10),
                )
            },
            Result::is_ok,
        )
        .expect("the wait ends on a read");
        assert!(
            hwm > delivered.offset,
            "write {i}: offset {} confirmed, high watermark {hwm}",
            delivered.offset
        );
    }
}

/// Create the work topic `work` with `entries` and its retry, dead-letter
/// and compacted attempt topics, one partition each.
fn create_topics_of(brokers: &str, work: &str, entries: &[(&str, &str)]) {
    let retry = format!("{work}-retry");
    let dead = format!("{work}-dead");
    let attempts = format!("{work}-attempts");
    let topics = [
        entries.iter().fold(
            NewTopic::new(work, 1, TopicReplication::Fixed(1)),
            |topic, (k, v)| topic.set(k, v),
        ),
        NewTopic::new(&retry, 1, TopicReplication::Fixed(1)),
        NewTopic::new(&dead, 1, TopicReplication::Fixed(1)),
        NewTopic::new(&attempts, 1, TopicReplication::Fixed(1)).set("cleanup.policy", "compact"),
    ];
    support::create_visible(brokers, &topics);
}

/// Pins that `KafkaFeedPublisher::connect` runs the configuration checks
/// under the connect bound: it refuses a compacted work topic by its role,
/// and connects and publishes on topics a worker accepts.
#[test]
#[ignore = "requires Docker"]
fn the_publisher_runs_the_configuration_checks_at_connect() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let connect = |work: &str| {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
            "kafka:\n  group_id: {group}\n  topic: {work}\n  \
             retry_topic: {work}-retry\n  dead_letter_topic: {work}-dead\n  \
             attempt_topic: {work}-attempts\n  statistics_interval: 0s\n",
            group = spate_test::unique_name("publisher"),
        ))
        .unwrap();
        KafkaFeedPublisher::connect(
            spate_kafka::KafkaFeedConfig::from_section(&section).unwrap(),
            spate_kafka::KafkaStoreConfig::new(&brokers),
            io.handle(),
        )
    };

    create_topics_of(&brokers, "pub-compacted", &[("cleanup.policy", "compact")]);
    match connect("pub-compacted") {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains("the work topic `pub-compacted` is compacted"),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }

    create_topics_of(
        &brokers,
        "pub-good",
        &[("message.timestamp.type", "LogAppendTime")],
    );
    let publisher = connect("pub-good").expect("connect");
    spate_test_s3_feed::publish(
        &publisher,
        spate_core::feed::Unit::new("u", b"body".to_vec()),
    );
}

/// Pins that a message with no key, as a broker stores and returns it, is
/// read as a unit named by its position and committed once acknowledged.
#[test]
#[ignore = "requires Docker"]
fn a_keyless_message_is_read_as_a_unit() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("keyless");
    produce_raw(&brokers, WORK, &[(None, &b"keyless"[..])]);

    let worker = direct_with(ON_BROKER, &section(&brokers, &group));
    let delivery = worker.take("the keyless message");
    assert_eq!(delivery.unit, Unit::new("units/0/0", b"keyless".to_vec()));
    worker.feed.acknowledge(delivery.receipt).unwrap();
    wait_for_value(
        HANG,
        "its offset is committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    assert_eq!(
        high_watermark(&brokers, DEAD),
        0,
        "nothing was dead-lettered"
    );
}

/// Pins that a dead-letter record ends a bounded job `Stalled` even once
/// retention, here `DeleteRecords`, has removed it: the dead-letter read
/// counts the topic's end offset, which the deletion leaves in place.
#[test]
#[ignore = "requires Docker"]
fn a_dead_letter_topic_entry_ends_the_job_stalled() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("dead-bounded");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on(&section), &data, &section);
    produce_raw(
        &brokers,
        WORK,
        &[(Some(&[0xff, 0xfe][..]), &b"not utf-8"[..])],
    );

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &data, &section, &clock);
    wait_for_value(
        HANG,
        "the message is dead-lettered and committed",
        || {
            Ok::<_, String>((
                high_watermark_once(&brokers, DEAD, 0)?,
                committed_once(&brokers, &group, WORK)?,
            ))
        },
        |read| *read == Ok((1, Some(1))),
    )
    .expect("the wait ends on a read");
    delete_records_below(&brokers, DEAD, 0, 1);
    assert_stalled(&run_to_exit(&worker, &clock));
}

/// Pins that the committed offsets a worker reads through its consumer
/// outside the group cover every member's partitions: two workers share a
/// two-partition work topic, and each ends `Completed` only once both
/// partitions are committed.
#[test]
#[ignore = "requires Docker"]
#[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
fn a_bounded_job_ends_once_every_workers_partitions_are_committed() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_two_partition_work(&brokers);
    let group = spate_test::unique_name("two-workers");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on(&section), &data, &section);
    // A listed unit's id hashes the object's temporary path, so four listed
    // units can all land on one partition. These ids are fixed, and their
    // keys reach both partitions under librdkafka's partitioners.
    let (publisher, _io) = publisher_on(&section);
    let publisher = publisher.expect("connect");
    let mut rows = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let r = recs(name, 2);
        spate_test_s3_feed::publish(&publisher, stage(&data, &format!("{name}.ndjson"), &r));
        rows.extend(r);
    }
    assert!(
        (0..2).all(|p| support::log_end(&brokers, WORK, p) > 0),
        "the units span both partitions"
    );

    let clock_a = IoTestClock::frozen();
    let clock_b = IoTestClock::frozen();
    let a = launch_bounded(ON_BROKER, &data, &section, &clock_a);
    let b = launch_bounded(ON_BROKER, &data, &section, &clock_b);
    wait_until(HANG, "every row is written once between them", || {
        let mut both = written(&a.script);
        both.extend(written(&b.script));
        sorted(both) == sorted(rows.clone())
    });
    let ra = std::thread::spawn({
        let clock = std::sync::Arc::clone(&clock_a);
        move || run_to_exit(&a, &clock).state
    });
    let rb = run_to_exit(&b, &clock_b).state;
    assert_eq!(rb, ExitState::Completed);
    assert_eq!(ra.join().unwrap(), ExitState::Completed);
}

/// Pins that a unit a worker holds keeps a bounded job open once retention,
/// here `DeleteRecords`, removes its record: an idle peer counts the lag from
/// the group's commit below the log start, stays in the group, and the
/// holder reads the unit to its end.
#[test]
#[ignore = "requires Docker"]
fn a_unit_whose_record_is_deleted_while_held_is_read_to_its_end() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let held = HeldUnit::start(&brokers, "deleted-held", 50);
    delete_records_below(&brokers, WORK, 0, 1);

    hold_open(&held.a, &held.a_clock);
    held.b.script.release_writes();
    wait_until(HANG, "B writes every row", || {
        written(&held.b.script).len() == held.rows.len()
    });
    assert_eq!(
        run_to_exit(&held.b, &held.b_clock).state,
        ExitState::Completed
    );
    assert_eq!(
        run_to_exit(&held.a, &held.a_clock).state,
        ExitState::Completed
    );
    assert_eq!(written(&held.b.script), sorted(held.rows.clone()));
    assert_eq!(committed(&brokers, &held.group, WORK), Some(1));
    assert_eq!(held.b.recording.deliveries(), [1]);
}

/// Pins that a bounded job ends once its group's commit stands below a log
/// start with no record above it: the owner commits past the deleted offsets
/// it could not read.
#[test]
#[ignore = "requires Docker"]
fn a_gap_at_a_partitions_end_does_not_hold_a_job_open() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let held = HeldUnit::start(&brokers, "deleted-gap", 5);
    delete_records_below(&brokers, WORK, 0, 1);
    // A's exit rebalances the group, B's held receipt is gone, and B's next
    // assignment starts at the commit below the log start.
    assert_eq!(held.a.stop(), ExitState::Completed);
    group_stable(&brokers, &held.group, 1);
    held.b.script.release_writes();

    assert_eq!(
        run_to_exit(&held.b, &held.b_clock).state,
        ExitState::Completed
    );
    assert_eq!(committed(&brokers, &held.group, WORK), Some(1));
}

/// Create the topics with a two-partition work topic.
fn create_two_partition_work(brokers: &str) {
    let topics = [
        NewTopic::new(WORK, 2, TopicReplication::Fixed(1))
            .set("message.timestamp.type", "LogAppendTime"),
        NewTopic::new(support::feed::RETRY, 1, TopicReplication::Fixed(1)),
        NewTopic::new(DEAD, 1, TopicReplication::Fixed(1)),
        NewTopic::new(ATTEMPT, ATTEMPT_PARTITIONS, TopicReplication::Fixed(1))
            .set("cleanup.policy", "compact"),
    ];
    support::create_visible(brokers, &topics);
}

/// Pins the Kafka feed's half of a graceful stop against a real broker:
/// with the stop clock frozen at the reserve, the worker hands back the
/// unit it has not finished, the sink drains the finished one, the close
/// commits up to the handed-back unit, and the worker leaves the group
/// while the test still holds its feed. The session timeout is 30 s, so the
/// group listing no member within 15 s shows a leave, not an expiry. The
/// next worker reads the handed-back unit as its second delivery.
#[test]
#[ignore = "requires Docker"]
fn a_stopping_worker_commits_finished_units_before_leaving_the_group() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("stopping");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let finished = stage(&data, "f.ndjson", &recs("f", 1));
    let (unfinished, rows) = two_range_unit(&data, "u");
    let section = feed_yaml(&brokers, &group, "", "").replace(
        "session.timeout.ms: \"6000\"",
        "session.timeout.ms: \"30000\"",
    );
    let clock = TestClock::frozen();
    let a = launch_stopping(ON_BROKER, &data, TWO_RANGES, &section, &clock, |sink| {
        sink.enqueue_global(WriteOutcome::ok().held())
    });
    publish(&a.feed, finished);
    wait_until(HANG, "the finished unit's write is held", || {
        a.script.held_writes() == 1
    });
    publish(&a.feed, unfinished);
    wait_until(HANG, "the unfinished unit is received", || {
        a.recording.receipts().len() == 2
    });
    a.shutdown.trigger();
    wait_until(HANG, "the stop begins", || {
        a.recording.stop_receiving_calls() == 1
    });
    clock.advance(DRAIN_TIMEOUT - STOP_RESERVE);
    let receipt = a.recording.receipts()[1];
    wait_until(HANG, "the unfinished unit is handed back", || {
        a.recording.handed_back() == [receipt]
    });
    a.script.release_writes();
    let report = a.run.wait_exit(HANG).expect("A exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(committed(&brokers, &group, WORK), Some(1));
    assert_eq!(a.recording.closes().len(), 1);
    support::group_listing(&brokers, &group, "A leaves the group", |groups| {
        groups.iter().all(|g| g.members == 0)
    });

    let source = format!(
        "  s3:\n    url: \"file://{}/\"\n{TWO_RANGES}",
        data.display()
    );
    let b = launch_source(ON_BROKER, &source, &section, |_| {});
    wait_until(HANG, "B receives the unit", || {
        !b.recording.receipts().is_empty()
    });
    assert_eq!(b.recording.deliveries().as_slice(), [2]);
    wait_until(HANG, "B writes every row of the unit", || {
        written(&b.script) == sorted(rows.clone())
    });
    let finished_rows = [written(&a.script), written(&b.script)]
        .concat()
        .into_iter()
        .filter(|row| row.contains("\"f-0\""))
        .count();
    assert_eq!(
        finished_rows, 1,
        "the finished unit's row was written again"
    );
    assert_eq!(b.stop(), ExitState::Completed);
}

/// Half the settling window a job ends on.
const HALF_WINDOW: Duration = DEFAULT_SETTLING_WINDOW.checked_div(2).expect("non-zero");

/// Run `body` on a broker that takes transactions, with the feed's topics made.
fn on_transactional_broker(body: impl FnOnce(&str)) {
    let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
        .expect("start kafka container");
    create_topics(kafka.bootstrap());
    body(kafka.bootstrap());
}

/// A bounded job on `brokers`, its lister run.
fn listed(brokers: &str, tag: &str, extra: &str) -> BoundedJob {
    BoundedJob::listed(brokers, tag, extra, publisher_on)
}

/// Pins that a revocation commits before it unassigns. Worker A acknowledges
/// every unit it takes and runs no periodic commit, because its clock is
/// frozen. Worker B joins, and once the group is stable with both it has
/// committed past every unit A acknowledged.
#[test]
#[ignore = "requires Docker"]
fn a_revocation_commits_before_it_unassigns() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("revoke-order");
    let section = feed_yaml(&brokers, &group, "", "");
    let a = direct_on(&FeedClock::frozen(), &section);
    let units = 5;
    for i in 0..units {
        publish(&a.feed, Unit::new(format!("u{i}"), b"body".to_vec()));
    }
    for _ in 0..units {
        let taken = a.take("a unit");
        a.feed.acknowledge(taken.receipt).unwrap();
    }
    let attempts = read_attempts(&brokers, ATTEMPT_PARTITIONS, 2 * units);
    let finished = attempts
        .iter()
        .filter(|(.., count)| count.is_none())
        .count();
    assert_eq!(finished, units);
    // An acknowledged unit is finished once its tombstone's delivery report is
    // served. This publish is confirmed by a later report, so A has finished
    // the units above once it returns.
    publish(&a.feed, Unit::new("held", b"body".to_vec()));
    assert_eq!(committed(&brokers, &group, WORK), None);

    let _b = direct_on(&FeedClock::frozen(), &section);
    group_stable(&brokers, &group, 2);
    assert_eq!(
        committed(&brokers, &group, WORK),
        Some(i64::try_from(units).unwrap()),
        "the revocation did not commit what A finished"
    );
}

/// Stage a unit under `tag` without publishing it, for a transaction to hold.
fn staged(job: &BoundedJob, tag: &str) -> (Unit, Vec<String>) {
    let rows = recs(tag, 2);
    (stage(&job.data, &format!("{tag}.ndjson"), &rows), rows)
}

/// Pins that a worker assigned a work partition whose group commit is above
/// its end reads every unit from the log start and ends the job `Completed`.
/// The broker keeps that commit and answers the fetch above the end as out of
/// range, which is how a bounded job held by such a commit ends.
#[test]
#[ignore = "requires Docker"]
fn a_member_reads_a_partition_whose_commit_is_above_its_end() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let job = listed(&brokers, "above-end", "");
    let (a, b) = (recs("a", 2), recs("b", 2));
    job.publish("a.ndjson", &a);
    job.publish("b.ndjson", &b);
    support::commit_at(&brokers, &job.group, WORK, 5);
    assert_eq!(job.committed(WORK), Some(5));

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "every unit is read and committed",
        || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted([a.clone(), b.clone()].concat()) && *at == Some(2)
            })
        },
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// A feed's commit carries the leader epoch of the record before it, so a
/// member that starts at the commit can check it against the leader.
#[test]
#[ignore = "requires Docker"]
fn a_feed_commit_carries_the_epoch_of_the_record_before_it() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let job = listed(&brokers, "commit-epoch", "");
    let (a, b) = (recs("a", 2), recs("b", 2));
    job.publish("a.ndjson", &a);
    job.publish("b.ndjson", &b);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "every unit is read and committed",
        || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted([a.clone(), b.clone()].concat()) && *at == Some(2)
            })
        },
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
    let epoch = support::record_epoch(&brokers, WORK, 1);
    assert!(epoch >= 0, "the broker sends an epoch with each record");
    assert_eq!(
        support::committed_epoch(&brokers, &job.group, WORK),
        (Offset::Offset(2), epoch)
    );
}

/// A worker assigned a work partition whose commit carries an epoch the
/// leader answers below the commit, as after an unclean election truncated
/// the log, reads the units below the commit and ends the job `Completed`.
/// Regression for #2104.
#[test]
#[ignore = "requires Docker"]
fn a_member_reads_the_units_below_a_commit_the_leader_answers_lower() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let job = listed(&brokers, "truncated", "");
    let (a, b, c) = (recs("a", 2), recs("b", 2), recs("c", 2));
    job.publish("a.ndjson", &a);
    job.publish("b.ndjson", &b);
    job.publish("c.ndjson", &c);
    // An epoch the leader never had: the leader answers it with an offset
    // below the commit.
    support::commit_with_epoch(&brokers, &job.group, WORK, 2, 7);
    assert_eq!(
        support::committed_epoch(&brokers, &job.group, WORK),
        (Offset::Offset(2), 7)
    );

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "every unit is read and committed",
        || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted([a.clone(), b.clone(), c.clone()].concat())
                    && *at == Some(3)
            })
        },
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// A worker assigned a work partition whose commit is above its end and
/// carries the records' own epoch reads every unit from the log start and
/// ends the job `Completed`. A seek to that commit would move the worker to
/// the epoch's end and read only later writes.
#[test]
#[ignore = "requires Docker"]
fn a_member_reads_a_partition_whose_epoch_carrying_commit_is_above_its_end() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let job = listed(&brokers, "above-end-epoch", "");
    let (a, b) = (recs("a", 2), recs("b", 2));
    job.publish("a.ndjson", &a);
    job.publish("b.ndjson", &b);
    let epoch = support::record_epoch(&brokers, WORK, 0);
    support::commit_with_epoch(&brokers, &job.group, WORK, 5, epoch);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "every unit is read and committed",
        || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted([a.clone(), b.clone()].concat()) && *at == Some(2)
            })
        },
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Wait until `worker` has written `rows` and `group` has committed to the end
/// of `topic`'s log, then until no open transaction holds that end back.
fn wait_for_end(brokers: &str, group: &str, worker: &Worker, rows: &[String], topic: &str) {
    wait_for_value(
        HANG,
        "the rows and the commit at the log's end",
        || {
            Ok::<_, String>((
                written(&worker.script),
                committed_once(brokers, group, topic)?,
                log_end_once(brokers, topic, 0)?,
            ))
        },
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at, end)| {
                *rows_written == sorted(rows.to_vec()) && *at == Some(*end)
            })
        },
    )
    .expect("the wait ends on a read");
    wait_for_value(
        HANG,
        "the stable offset reaches the log's end",
        || {
            Ok::<_, String>((
                high_watermark_once(brokers, topic, 0)?,
                log_end_once(brokers, topic, 0)?,
            ))
        },
        |read| read.as_ref().is_ok_and(|(stable, end)| stable == end),
    )
    .expect("the wait ends on a read");
}

/// Publish a unit whose object has gone, so the feed's read fails and it moves
/// the unit to `topic`. Returns the worker once that write is on `topic` and
/// the work offset is committed, with the object back and the unit's rows.
fn moved_to(
    job: &BoundedJob,
    clock: &std::sync::Arc<IoTestClock>,
    topic: &str,
) -> (Worker, Vec<String>) {
    let rows = recs("moved", 2);
    let object = job.data.join("moved.ndjson");
    let away = job.dir.path().join("moved.away");
    job.publish("moved.ndjson", &rows);
    std::fs::rename(&object, &away).unwrap();
    let before = log_end(&job.brokers, topic, 0);
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, clock);
    wait_for_value(
        HANG,
        "the unit is moved and its offset committed",
        || {
            Ok::<_, String>((
                log_end_once(&job.brokers, topic, 0)?,
                job.committed_once(WORK)?,
            ))
        },
        |read| {
            read.as_ref()
                .is_ok_and(|&(end, at)| end > before && at == Some(1))
        },
    )
    .expect("the wait ends on a read");
    std::fs::rename(&away, &object).unwrap();
    (worker, rows)
}

/// Pins that a unit behind an open transaction holds a bounded job open: the
/// group stops at the transaction's first offset and the depth counts the
/// units, and once the transaction commits the job reads both and ends.
/// Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_unit_behind_an_open_transaction_holds_a_bounded_job_open() {
    on_transactional_broker(a_unit_behind_an_open_transaction_on);
}

fn a_unit_behind_an_open_transaction_on(brokers: &str) {
    let job = listed(brokers, "open-tx", "");
    let (held, mut rows) = staged(&job, "held");
    let open = open_transaction_with(brokers, WORK, "held", &[held]);
    let later = recs("later", 2);
    job.publish("later.ndjson", &later);
    rows.extend(later);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    hold_open(&worker, &clock);
    assert!(written(&worker.script).is_empty());
    assert_eq!(job.committed(WORK), None);
    let depth = read_depth(&*worker.feed, DepthOf::Feed).unwrap();
    let ends = log_end(brokers, WORK, 0) + log_end(brokers, RETRY, 0);
    assert_eq!(depth.visible, u64::try_from(ends).unwrap());

    open.commit_transaction(TRANSACTION_TIMEOUT)
        .expect("commit");
    wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
    let report = run_to_exit(&worker, &clock);
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.exit_code(), 0);
}

/// Pins that a unit the feed moved to the retry topic behind an open
/// transaction holds a bounded job open, and is read once the transaction
/// aborts. Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_retry_write_behind_an_open_transaction_holds_a_bounded_job_open() {
    on_transactional_broker(a_retry_write_behind_an_open_transaction_on);
}

fn a_retry_write_behind_an_open_transaction_on(brokers: &str) {
    let job = listed(brokers, "open-retry", "");
    let open = produce_transaction(brokers, RETRY, 1, "held", Transaction::Open);
    let clock = IoTestClock::frozen();
    let (worker, rows) = moved_to(&job, &clock, RETRY);
    hold_open(&worker, &clock);
    assert_eq!(job.committed(RETRY), None);

    open.abort_transaction(TRANSACTION_TIMEOUT).expect("abort");
    wait_for_end(&job.brokers, &job.group, &worker, &rows, RETRY);
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a unit the feed dead-lettered behind an open transaction stalls a
/// bounded job. Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_dead_letter_write_behind_an_open_transaction_stalls_a_bounded_job() {
    on_transactional_broker(a_dead_letter_write_behind_an_open_transaction_on);
}

fn a_dead_letter_write_behind_an_open_transaction_on(brokers: &str) {
    let job = listed(brokers, "open-dead", "  attempt_cap: 1\n");
    let _open = produce_transaction(brokers, DEAD, 1, "held", Transaction::Open);
    let clock = IoTestClock::frozen();
    let (worker, _) = moved_to(&job, &clock, DEAD);
    let depth = read_depth(&*worker.feed, DepthOf::DeadLetters).unwrap();
    assert_eq!(
        depth.visible,
        u64::try_from(log_end(brokers, DEAD, 0)).unwrap()
    );
    assert_stalled(&run_to_exit(&worker, &clock));
}

/// Pins the limit the feed's page states: the dead-letter read counts offsets,
/// so an open transaction alone on that topic stalls a bounded job.
#[test]
#[ignore = "requires Docker"]
fn an_open_transaction_alone_on_the_dead_letter_topic_stalls_a_bounded_job() {
    on_transactional_broker(|brokers| {
        let job = listed(brokers, "alone-dead", "");
        let _open = produce_transaction(brokers, DEAD, 1, "held", Transaction::Open);
        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
        assert_stalled(&run_to_exit(&worker, &clock));
    });
}

/// Pins the same limit once the transaction has aborted: the topic holds no
/// record a reader would see, and its offsets still stall the job.
#[test]
#[ignore = "requires Docker"]
fn an_aborted_transaction_alone_on_the_dead_letter_topic_stalls_a_bounded_job() {
    on_transactional_broker(|brokers| {
        let job = listed(brokers, "aborted-dead", "");
        let _ended = produce_transaction(brokers, DEAD, 1, "gone", Transaction::Abort);
        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
        assert_stalled(&run_to_exit(&worker, &clock));
    });
}

/// Pins that the group commits past an aborted transaction at the end of the
/// work topic, on a real broker's aborted range, and that a later worker on the
/// group starts past it. Regression for #1728.
#[test]
#[ignore = "requires Docker"]
fn an_aborted_transaction_at_the_end_of_the_work_topic_ends_a_bounded_job() {
    on_transactional_broker(an_aborted_transaction_at_the_end_on);
}

fn an_aborted_transaction_at_the_end_on(brokers: &str) {
    let job = listed(brokers, "aborted-end", "");
    let rows = recs("kept", 2);
    job.publish("kept.ndjson", &rows);
    let _ended = produce_transaction(brokers, WORK, 1, "gone", Transaction::Abort);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);

    // A later unit holds the job open until the group forms, and shows where
    // the group started.
    let later_rows = recs("later", 2);
    job.publish("later.ndjson", &later_rows);
    let clock = IoTestClock::frozen();
    let later = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_end(&job.brokers, &job.group, &later, &later_rows, WORK);
    assert_eq!(run_to_exit(&later, &clock).state, ExitState::Completed);
    assert_eq!(written(&later.script), sorted(later_rows));
}

/// Pins that a later record passes an aborted range through its delivery.
#[test]
#[ignore = "requires Docker"]
fn an_aborted_transaction_on_the_work_topic_ends_a_bounded_job() {
    on_transactional_broker(|brokers| {
        let job = listed(brokers, "aborted-first", "");
        let _ended = produce_transaction(brokers, WORK, 1, "gone", Transaction::Abort);
        let rows = recs("kept", 2);
        job.publish("kept.ndjson", &rows);

        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
        wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
        assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
    });
}

/// Pins that a running continuous job writes each plain and committed unit once
/// and no aborted unit, and commits past an aborted transaction at the end of
/// the work topic.
#[test]
#[ignore = "requires Docker"]
fn a_continuous_job_reads_past_transactions_on_the_work_topic() {
    on_transactional_broker(a_continuous_job_reads_past_transactions_on);
}

fn a_continuous_job_reads_past_transactions_on(brokers: &str) {
    let group = spate_test::unique_name("continuous-tx");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let worker = launch_with(ON_BROKER, &data, &section(brokers, &group), |_| {});
    let unit = |tag: &str| {
        let rows = recs(tag, 2);
        (stage(&data, &format!("{tag}.ndjson"), &rows), rows)
    };
    let plain = |tag: &str| {
        let (unit, rows) = unit(tag);
        produce_raw(brokers, WORK, &[(Some(unit.id.as_bytes()), &unit.body)]);
        rows
    };
    let abort = |tag: &str| {
        // The object exists, so a worker that read the unit would write its rows.
        let (unit, _) = unit(tag);
        open_transaction_with(brokers, WORK, tag, &[unit])
            .abort_transaction(TRANSACTION_TIMEOUT)
            .expect("abort");
    };

    let mut rows = plain("first");
    wait_for_end(brokers, &group, &worker, &rows, WORK);

    let (held, held_rows) = unit("committed");
    open_transaction_with(brokers, WORK, "committed", &[held])
        .commit_transaction(TRANSACTION_TIMEOUT)
        .expect("commit");
    rows.extend(held_rows);
    wait_for_end(brokers, &group, &worker, &rows, WORK);

    abort("aborted-between");
    rows.extend(plain("second"));
    wait_for_end(brokers, &group, &worker, &rows, WORK);

    abort("aborted-last");
    wait_for_end(brokers, &group, &worker, &rows, WORK);
    assert_eq!(worker.stop(), ExitState::Completed);
    assert_eq!(written(&worker.script), sorted(rows));
    assert_eq!(high_watermark(brokers, RETRY), 0, "no unit was retried");
    assert_eq!(
        high_watermark(brokers, DEAD),
        0,
        "no unit was dead-lettered"
    );
}

/// Pins that a transaction committed inside the settling window is read, each
/// row once. Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_transaction_committed_during_the_window_is_read() {
    on_transactional_broker(a_transaction_committed_during_the_window_on);
}

fn a_transaction_committed_during_the_window_on(brokers: &str) {
    let job = listed(brokers, "window-commit", "");
    let (held, rows) = staged(&job, "held");
    let open = open_transaction_with(brokers, WORK, "held", &[held]);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    hold_for(&worker, &clock, HALF_WINDOW);
    let depth = read_depth(&*worker.feed, DepthOf::Feed).unwrap();
    assert!(depth.visible > 0, "the depth counts the open transaction");
    open.commit_transaction(TRANSACTION_TIMEOUT)
        .expect("commit");
    wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a transaction aborted inside the settling window on a topic no
/// unit was read from ends the job, with the group's commit at the log's end.
/// Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_transaction_aborted_during_the_window_ends_completed() {
    on_transactional_broker(a_transaction_aborted_during_the_window_on);
}

fn a_transaction_aborted_during_the_window_on(brokers: &str) {
    let job = listed(brokers, "window-abort", "");
    let open = produce_transaction(brokers, RETRY, 1, "held", Transaction::Open);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    hold_for(&worker, &clock, HALF_WINDOW);
    let depth = read_depth(&*worker.feed, DepthOf::Feed).unwrap();
    assert!(depth.visible > 0, "the depth counts the open transaction");
    open.abort_transaction(TRANSACTION_TIMEOUT).expect("abort");
    wait_for_end(&job.brokers, &job.group, &worker, &[], RETRY);
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a transaction opened inside a settling window restarts it: the job
/// holds until the transaction resolves and reads its unit. Regression for
/// #1763.
#[test]
#[ignore = "requires Docker"]
fn a_transaction_opened_during_a_window_restarts_it() {
    on_transactional_broker(a_transaction_opened_during_a_window_on);
}

fn a_transaction_opened_during_a_window_on(brokers: &str) {
    let job = listed(brokers, "window-open", "");
    let mut rows = recs("first", 2);
    job.publish("first.ndjson", &rows);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
    hold_for(&worker, &clock, HALF_WINDOW);
    let (read, end) = (rows.clone(), job.committed(WORK));
    let (held, more) = staged(&job, "held");
    rows.extend(more);
    let open = open_transaction_with(brokers, WORK, "held", &[held]);
    hold_open(&worker, &clock);
    assert_eq!(
        written(&worker.script),
        sorted(read),
        "read past the transaction"
    );
    assert_eq!(job.committed(WORK), end, "committed past the transaction");
    open.commit_transaction(TRANSACTION_TIMEOUT)
        .expect("commit");
    wait_for_end(&job.brokers, &job.group, &worker, &rows, WORK);
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a stop during a hold exits as a requested shutdown and leaves the
/// units for a later worker on the group, which reads them once the transaction
/// resolves. Regression for #1763.
#[test]
#[ignore = "requires Docker"]
fn a_stop_during_a_hold_leaves_the_units_for_the_next_worker() {
    on_transactional_broker(a_stop_during_a_hold_on);
}

fn a_stop_during_a_hold_on(brokers: &str) {
    let job = listed(brokers, "stop-hold", "");
    let (held, rows) = staged(&job, "held");
    let open = open_transaction_with(brokers, WORK, "held", &[held]);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    hold_open(&worker, &clock);
    assert_eq!(worker.stop(), ExitState::Completed);
    assert_eq!(job.committed(WORK), None);

    open.commit_transaction(TRANSACTION_TIMEOUT)
        .expect("commit");
    let clock = IoTestClock::frozen();
    let next = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
    wait_for_end(&job.brokers, &job.group, &next, &rows, WORK);
    assert_eq!(run_to_exit(&next, &clock).state, ExitState::Completed);
}

/// An aborted transaction at the end of each attempt partition leaves the
/// gate caught up on a real broker: the unit is admitted and read, and the
/// job completes. Regression for #1765. The aborted payload is a valid
/// attempt record, because the follower reads aborted records and one that
/// is not an attempt record stops the feed.
#[test]
#[ignore = "requires Docker"]
fn an_aborted_transaction_at_the_end_of_the_attempt_topic_ends_a_bounded_job() {
    on_transactional_broker(|brokers| {
        let job = listed(brokers, "attempt-aborted", "");
        for partition in 0..ATTEMPT_PARTITIONS {
            let producer =
                support::transactional_producer(brokers, ATTEMPT, &format!("aborted-{partition}"));
            producer.begin_transaction().expect("begin");
            let record = rdkafka::producer::BaseRecord::to(ATTEMPT)
                .partition(partition)
                .payload(&br#"{"v":1,"attempts":1}"#[..])
                .key(&b"gone"[..]);
            spate_test_support::send(&producer, record, SystemClock.now() + HANG).expect("enqueue");
            producer.flush(TRANSACTION_TIMEOUT).expect("flush");
            producer
                .abort_transaction(TRANSACTION_TIMEOUT)
                .expect("abort");
            support::settled_end(brokers, ATTEMPT, partition);
        }
        let rows = recs("kept", 2);
        job.publish("kept.ndjson", &rows);

        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
        wait_until(HANG, "the unit is admitted and read", || {
            written(&worker.script) == sorted(rows.clone())
        });
        assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
    });
}

/// The key of the attempt record another writer's transaction holds.
const FOREIGN: &[u8] = b"foreign/0/0";

/// A reader of the attempt topic at `read_uncommitted`, from the start of each
/// partition, that keeps the count of each record not keyed [`FOREIGN`],
/// `None` for a tombstone.
struct FeedAttempts {
    consumer: BaseConsumer,
    counts: Vec<Option<u32>>,
    /// The last failed poll, cleared by the next record.
    failed: Option<String>,
}

impl FeedAttempts {
    fn new(brokers: &str) -> FeedAttempts {
        let consumer = support::from_start(
            brokers,
            ATTEMPT,
            ATTEMPT_PARTITIONS,
            &[("isolation.level", "read_uncommitted")],
        );
        FeedAttempts {
            consumer,
            counts: Vec::new(),
            failed: None,
        }
    }

    /// Take in every record the consumer has ready, up to a failed poll.
    fn poll(&mut self) {
        use rdkafka::message::Message as _;
        while let Some(polled) = self.consumer.poll(Duration::from_millis(100)) {
            let message = match polled {
                Ok(message) => message,
                Err(e) => {
                    self.failed = Some(e.to_string());
                    break;
                }
            };
            self.failed = None;
            if message.key() == Some(FOREIGN) {
                continue;
            }
            self.counts.push(message.payload().map(|value| {
                let record: serde_json::Value = serde_json::from_slice(value).unwrap();
                u32::try_from(record["attempts"].as_u64().unwrap()).unwrap()
            }));
        }
    }

    /// Read until each partition's position reaches its log end.
    fn drain(&mut self, brokers: &str) {
        let ends: Vec<i64> = (0..ATTEMPT_PARTITIONS)
            .map(|partition| log_end(brokers, ATTEMPT, partition))
            .collect();
        wait_for_value(
            HANG,
            "the attempt topic read to its end",
            || {
                self.poll();
                let position = self.consumer.position().unwrap();
                let done = (0..ATTEMPT_PARTITIONS).all(|partition| {
                    matches!(
                        position.find_partition(ATTEMPT, partition).map(|e| e.offset()),
                        Some(rdkafka::Offset::Offset(at)) if at >= ends[usize::try_from(partition).unwrap()]
                    )
                });
                (done, self.failed.clone())
            },
            |(done, _)| *done,
        );
    }

    /// The records read that carry a count.
    fn written(&self) -> usize {
        self.counts.iter().flatten().count()
    }
}

/// An open transaction on each attempt partition leaves the gate counting a
/// unit's reads: a unit whose read fails every time reaches the dead-letter
/// topic at `attempt_cap`, after that many reads. Regression for #1765.
#[test]
#[ignore = "requires Docker"]
fn an_open_transaction_on_the_attempt_topic_keeps_the_attempt_cap() {
    on_transactional_broker(|brokers| {
        const CAP: u32 = 2;
        let job = listed(brokers, "attempt-open", &format!("  attempt_cap: {CAP}\n"));
        let open: Vec<_> = (0..ATTEMPT_PARTITIONS)
            .map(|partition| {
                let producer =
                    support::transactional_producer(brokers, ATTEMPT, &format!("open-{partition}"));
                producer.begin_transaction().expect("begin");
                let record = rdkafka::producer::BaseRecord::to(ATTEMPT)
                    .partition(partition)
                    .key(FOREIGN)
                    .payload(&br#"{"v":1,"attempts":1}"#[..]);
                spate_test_support::send(&producer, record, SystemClock.now() + HANG)
                    .expect("enqueue");
                producer.flush(TRANSACTION_TIMEOUT).expect("flush");
                producer
            })
            .collect();

        let rows = recs("failing", 2);
        let object = job.data.join("failing.ndjson");
        job.publish("failing.ndjson", &rows);
        std::fs::rename(&object, job.dir.path().join("failing.away")).unwrap();
        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_BROKER, &job.data, &job.section, &clock);
        // Twice the cap, plus one, attempt writes, or the dead-letter write.
        let enough = usize::try_from(2 * CAP + 1).unwrap();
        let mut attempts = FeedAttempts::new(brokers);
        wait_for_value(
            HANG,
            "the dead-letter write or more reads than the cap",
            || {
                attempts.poll();
                Ok::<_, String>((log_end_once(brokers, DEAD, 0)?, attempts.written()))
            },
            |read| {
                read.as_ref()
                    .is_ok_and(|&(dead, written)| dead > 0 || written >= enough)
            },
        )
        .expect("the wait ends on a read");
        worker.stop();
        attempts.drain(brokers);
        let dead = log_end(brokers, DEAD, 0);
        let highest = attempts.counts.iter().flatten().max().copied();
        for producer in open {
            producer
                .abort_transaction(TRANSACTION_TIMEOUT)
                .expect("abort");
        }
        assert!(
            dead > 0,
            "the unit was read {} times at a cap of {CAP} and never dead-lettered; \
             the highest count written is {highest:?}",
            attempts.written()
        );
        assert_eq!(attempts.written(), usize::try_from(CAP).unwrap());
        assert_eq!(highest, Some(CAP));
    });
}

/// A dead-letter topic deleted while a bounded job runs fails the job at its
/// next read of the topic, naming it. Regression for #1756.
#[test]
#[ignore = "requires Docker"]
fn a_deleted_dead_letter_topic_fails_the_bounded_job() {
    on_transactional_broker(|brokers| a_deleted_topic_fails_the_job_on(brokers, DEAD));
}

/// A deleted retry topic fails the job as a deleted dead-letter topic does.
#[test]
#[ignore = "requires Docker"]
fn a_deleted_retry_topic_fails_the_bounded_job() {
    on_transactional_broker(|brokers| a_deleted_topic_fails_the_job_on(brokers, RETRY));
}

/// A deleted work topic fails the job as a deleted dead-letter topic does.
#[test]
#[ignore = "requires Docker"]
fn a_deleted_work_topic_fails_the_bounded_job() {
    on_transactional_broker(|brokers| a_deleted_topic_fails_the_job_on(brokers, WORK));
}

/// An admin client on `brokers`, and a runtime to wait on its requests.
fn admin_on(brokers: &str) -> (AdminClient<DefaultClientContext>, tokio::runtime::Runtime) {
    let admin = support::raw_config()
        .set("bootstrap.servers", brokers)
        .build()
        .expect("admin client");
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    (admin, io)
}

/// A bounded job on `brokers` with its one unit read and committed, and its
/// worker.
fn job_with_its_unit_read(
    brokers: &str,
    tag: &str,
    clock: &std::sync::Arc<IoTestClock>,
) -> (BoundedJob, Worker) {
    let job = listed(brokers, tag, "");
    let rows = recs("kept", 2);
    job.publish("kept.ndjson", &rows);
    let worker = launch_bounded(ON_BROKER, &job.data, &job.section, clock);
    wait_for_value(
        HANG,
        "the unit is read and committed",
        || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted(rows.clone()) && *at == Some(1)
            })
        },
    )
    .expect("the wait ends on a read");
    (job, worker)
}

fn a_deleted_topic_fails_the_job_on(brokers: &str, topic: &str) {
    let clock = IoTestClock::frozen();
    let (_job, worker) = job_with_its_unit_read(brokers, "topic-deleted", &clock);
    let (admin, io) = admin_on(brokers);
    for deleted in io
        .block_on(admin.delete_topics(&[topic], &AdminOptions::new()))
        .expect("delete the topic")
    {
        deleted.expect("the topic is deleted");
    }

    let report = run_to_exit(&worker, &clock);
    let ExitState::Failed(failure) = &report.state else {
        panic!("expected a failed run, got {:?}", report.state);
    };
    // The work topic's name is inside the other two, so the quoted name.
    let named = format!("reading the partitions of `{topic}`");
    assert!(failure.reason.contains(&named), "{}", failure.reason);
}

/// Partitions added to the work, retry and dead-letter topics while a bounded
/// job runs leave the job to complete. Redpanda answers an offset read of a
/// partition just added with `UnknownTopicOrPartition`, which the job reads
/// again. Regression for #1756.
#[test]
#[ignore = "requires Docker"]
fn partitions_added_during_a_bounded_job_let_it_complete() {
    on_transactional_broker(|brokers| {
        let clock = IoTestClock::frozen();
        let (_job, worker) = job_with_its_unit_read(brokers, "grown", &clock);
        let (admin, io) = admin_on(brokers);
        let more = [WORK, RETRY, DEAD].map(|t| rdkafka::admin::NewPartitions::new(t, 6));
        for added in io
            .block_on(admin.create_partitions(&more, &AdminOptions::new()))
            .expect("add partitions")
        {
            added.expect("partitions are added");
        }
        assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
    });
}

/// Pins that a pipeline reads a unit whose message carries a header name
/// that is not UTF-8: its rows are written, its offset is committed, and
/// the run goes on to a clean stop.
#[test]
#[ignore = "requires Docker"]
fn a_unit_with_a_header_name_that_is_not_utf8_is_read() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    create_topics(&brokers);
    let group = spate_test::unique_name("header-name");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("h", 3);
    let unit = stage(&data, "h.ndjson", &rows);
    produce_with_headers(
        &brokers,
        WORK,
        &[(
            Some(unit.id.as_bytes()),
            Some(&unit.body),
            vec![(&[0xff, 0xfe], Some(b"v"))],
        )],
    );

    let worker = launch_with(
        ON_BROKER,
        &data,
        &feed_yaml(&brokers, &group, "", ""),
        |_| {},
    );
    wait_until(
        HANG,
        "the unit's rows are written and its offset committed",
        || {
            let exit = worker.run.wait_exit(Duration::ZERO);
            assert!(
                exit.is_none(),
                "the run exited on the message: {:?}",
                exit.map(|run| run.map(|report| report.state))
            );
            written(&worker.script) == sorted(rows.clone())
                && committed_once(&brokers, &group, WORK) == Ok(Some(1))
        },
    );
    assert_eq!(worker.stop(), ExitState::Completed);
}
