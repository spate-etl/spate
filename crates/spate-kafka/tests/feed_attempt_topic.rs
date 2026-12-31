//! What the Kafka feed reads from its attempt topic on a real broker, for what
//! the MockCluster does not model: a compacted topic the broker cleans, and
//! another writer's open transaction.
//!
//! The gate writes a fence to an attempt partition the follower stays behind
//! on, and the fence lets the follower catch up. Most tests here run the feed
//! on a frozen clock. The gate then writes no fence, and a unit arrives only
//! when the follower and the gate need none.
//!
//! Every test needs Docker and is `#[ignore]`d. Run them with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_attempt_topic
//! ```

mod support;

use support::Raw as _;

use rdkafka::admin::{NewTopic, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use rdkafka::message::Message as _;
use rdkafka::producer::Producer as _;
use rdkafka::{Offset, TopicPartitionList};
use spate_core::feed::Unit;
use spate_kafka::KafkaFeedConfig;
use spate_kafka::feed_seams::gate_admits_without_a_follower;
use spate_test::{HANG, unique_name, wait_until};
use spate_test_support::{Broker, KafkaBroker, SingleBroker, assert_returns};
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::mpsc;
use std::time::Duration;
use support::feed::{
    ATTEMPT, Direct, FeedClock, ON_BROKER, direct_on, direct_with, feed_yaml,
    open_transaction_with, produce_with_headers, publish, read_attempts, section, store_of,
};
use support::topics::feed_topics;
use support::{
    TRANSACTION_TIMEOUT, create_visible, delete_records_below, from_start, log_end_once,
    produce_payload, raw_config,
};

/// An attempt record's value, for one attempt.
const ONE: &[u8] = br#"{"v":1,"attempts":1}"#;

fn start_broker() -> (SingleBroker, String) {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    (kafka, brokers)
}

/// Create the feed's topics with `attempt` as the attempt topic.
fn create_topics_with(brokers: &str, attempt: NewTopic<'_>) {
    let mut topics = feed_topics();
    topics.retain(|topic| topic.name != ATTEMPT);
    topics.push(attempt);
    create_visible(brokers, &topics);
}

/// The attempt topic with one partition, compacted, with segments that roll
/// and clean within a test's time. `dirty_ratio` and `retention_ms` are its
/// `min.cleanable.dirty.ratio` and `delete.retention.ms`.
fn compacted<'a>(dirty_ratio: &'a str, retention_ms: &'a str) -> NewTopic<'a> {
    NewTopic::new(ATTEMPT, 1, TopicReplication::Fixed(1))
        .set("cleanup.policy", "compact")
        .set("segment.ms", "100")
        .set("min.cleanable.dirty.ratio", dirty_ratio)
        .set("delete.retention.ms", retention_ms)
}

/// Write each `(key, value)` to partition 0 of the attempt topic, a `None`
/// value as a tombstone.
fn write(brokers: &str, records: &[(&str, Option<&[u8]>)]) {
    let messages: Vec<_> = records
        .iter()
        .map(|(key, value)| (Some(key.as_bytes()), *value, Vec::new()))
        .collect();
    produce_with_headers(brokers, ATTEMPT, &messages);
}

/// The offset of the first record a fresh read of the attempt topic finds.
fn first_offset(brokers: &str) -> Option<i64> {
    let consumer = from_start(brokers, ATTEMPT, 1, &[]);
    (0..50).find_map(|_| match consumer.poll(Duration::from_millis(100)) {
        Some(Ok(m)) => Some(m.offset()),
        Some(Err(_)) | None => None,
    })
}

fn reader(brokers: &str) -> BaseConsumer {
    raw_config()
        .set("bootstrap.servers", brokers)
        .build()
        .unwrap()
}

/// A feed on a frozen clock, in a group of its own named from `tag`.
fn frozen_feed(brokers: &str, tag: &str) -> Direct {
    direct_on(
        &FeedClock::frozen(),
        &feed_yaml(brokers, &unique_name(tag), "", ""),
    )
}

/// Pins that the gate admits the units of an attempt partition that holds no
/// records, with no fence: one partition never written, whose watermarks are
/// both 0, and one whose records were all deleted, whose watermarks are both
/// 3.
#[test]
#[ignore = "requires Docker"]
fn a_gate_pass_admits_on_an_empty_or_emptied_attempt_partition() {
    let (_kafka, brokers) = start_broker();
    create_topics_with(
        &brokers,
        NewTopic::new(ATTEMPT, 2, TopicReplication::Fixed(1)),
    );
    for _ in 0..3 {
        produce_payload(&brokers, ATTEMPT, 1, ONE);
    }
    delete_records_below(&brokers, ATTEMPT, 1, 3);
    let reader = reader(&brokers);
    wait_until(HANG, "the partitions read as empty", || {
        [(0, (0, 0)), (1, (3, 3))].into_iter().all(|(p, marks)| {
            reader
                .fetch_watermarks(ATTEMPT, p, Duration::from_secs(5))
                .is_ok_and(|read| read == marks)
        })
    });
    let feed = frozen_feed(&brokers, "emptied");
    // A unit's work offset decides its attempt partition. The first eight
    // offsets reach both.
    let units = 8;
    for i in 0..units {
        publish(&feed.feed, Unit::new(format!("u{i}"), b"body".to_vec()));
    }
    for _ in 0..units {
        feed.take("a unit admitted with no fence");
    }
    let reached: BTreeSet<i32> = read_attempts(&brokers, 2, units)
        .into_iter()
        .map(|(partition, ..)| partition)
        .collect();
    assert_eq!(reached, BTreeSet::from([0, 1]));
}

/// Pins that a follower catches up on a compacted attempt partition whose
/// earlier records, tombstones included, the cleaner removed: the last record,
/// in the active segment, stays readable.
#[test]
#[ignore = "requires Docker"]
fn a_follower_catches_up_on_a_compacted_live_tail() {
    let (_kafka, brokers) = start_broker();
    create_topics_with(&brokers, compacted("0.01", "0"));
    write(
        &brokers,
        &[("a", Some(ONE)), ("a", None), ("b", Some(ONE)), ("b", None)],
    );
    // Elapsed time is the property: a write after `segment.ms` rolls the
    // segment, which leaves the records above for the cleaner.
    wait_until(HANG, "the cleaner removes the first record", || {
        write(&brokers, &[("c", Some(ONE))]);
        first_offset(&brokers).is_some_and(|o| o > 0)
    });
    let feed = frozen_feed(&brokers, "live-tail");
    publish(&feed.feed, Unit::new("u0", b"body".to_vec()));
    assert_eq!(feed.take("the unit").deliveries, 1);
}

/// Pins that a follower catches up on a compacted attempt partition whose last
/// records are tombstones, after the topic sat idle for longer than
/// `segment.ms`.
#[test]
#[ignore = "requires Docker"]
fn a_follower_catches_up_when_the_tail_is_a_tombstone() {
    let (_kafka, brokers) = start_broker();
    create_topics_with(&brokers, compacted("0.01", "0"));
    write(
        &brokers,
        &[("a", Some(ONE)), ("b", Some(ONE)), ("a", None), ("b", None)],
    );
    // Elapsed time is the property: the topic sits idle past `segment.ms` with
    // no append.
    std::thread::sleep(Duration::from_secs(6));
    let feed = frozen_feed(&brokers, "tombstone-tail");
    publish(&feed.feed, Unit::new("u0", b"body".to_vec()));
    assert_eq!(feed.take("the unit").deliveries, 1);
}

/// Pins that a feed delivers a unit on an attempt partition whose last record
/// the broker removed while keeping its high watermark. A follower started
/// afterwards is fetched nothing, and reaches the watermark only once the
/// gate's fence lands past it, so this feed runs on the system clock. Only
/// Redpanda removes that record. Regression for #1771.
#[test]
#[ignore = "requires Docker"]
fn a_gate_admits_past_a_tail_the_broker_removed() {
    // Apache Kafka keeps a partition's last record, so there is nothing to pin
    // on its lane.
    if KafkaBroker::selected().broker() != Broker::Redpanda {
        return;
    }
    let (_kafka, brokers) = start_broker();
    // Redpanda sets the timer that lets a tombstone go from the retention, and
    // with 0 the timer's length is random. A log it has cleaned once is
    // cleaned again only at a dirty ratio of 0.
    create_topics_with(&brokers, compacted("0", "240"));
    write(&brokers, &[("units/0/0", Some(ONE)), ("units/0/0", None)]);
    let reader = reader(&brokers);
    // Elapsed time is the property: the cleaner removes the record on its own
    // timer, `log_compaction_interval_ms`.
    wait_until(
        HANG,
        "the broker removes the partition's last record",
        || {
            let timeout = Duration::from_secs(5);
            let Ok((start, end)) = reader.fetch_watermarks(ATTEMPT, 0, timeout) else {
                return false;
            };
            let mut earliest = TopicPartitionList::new();
            earliest
                .add_partition_offset(ATTEMPT, 0, Offset::Offset(0))
                .unwrap();
            let first = reader
                .offsets_for_times(earliest, timeout)
                .ok()
                .and_then(|tpl| tpl.find_partition(ATTEMPT, 0).map(|e| e.offset()));
            start < end && first == Some(Offset::End)
        },
    );
    let feed = direct_with(
        ON_BROKER,
        &feed_yaml(&brokers, &unique_name("removed-tail"), "", ""),
    );
    publish(&feed.feed, Unit::new("u0", b"body".to_vec()));
    assert_eq!(feed.take("the unit").deliveries, 1);
}

/// Pins that the gate reads an attempt partition's end past another writer's
/// open transaction. The transaction holds offset 0 and the feed's own record
/// sits at offset 1, so the last stable offset is 0 and the log end is at
/// least 2. With no follower running the ledger has read neither, and a gate
/// pass puts the unit back. A gate that read the last stable offset would find
/// the partition empty and admit it. Regression for #1765.
#[test]
#[ignore = "requires Docker"]
fn a_gate_pass_waits_for_a_write_behind_an_open_transaction() {
    let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
        .expect("start kafka container");
    let brokers = kafka.bootstrap();
    create_topics_with(
        brokers,
        NewTopic::new(ATTEMPT, 1, TopicReplication::Fixed(1)),
    );
    let foreign = [Unit::new("foreign/0/0", ONE.to_vec())];
    let open = open_transaction_with(brokers, ATTEMPT, "foreign", &foreign);
    write(brokers, &[("units/0/0", Some(ONE))]);
    wait_until(HANG, "the log end is above the open transaction", || {
        log_end_once(brokers, ATTEMPT, 0).is_ok_and(|end| end >= 2)
    });
    let section = section(&feed_yaml(brokers, &unique_name("open"), "", ""));
    let (tx, rx) = mpsc::channel();
    assert_returns((), HANG, "the gate's pass", move || {
        let mut admitted = None;
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            admitted = Some(gate_admits_without_a_follower(
                KafkaFeedConfig::from_section(&section).unwrap(),
                store_of(&section).unwrap(),
                NonZeroU32::MIN,
                Duration::from_secs(5),
            ));
        });
        let _ = tx.send((admitted, lines));
    });
    let (admitted, lines) = rx.recv().expect("sent");
    assert!(!admitted.unwrap().unwrap(), "the gate admitted the unit");
    // A read that failed also puts the unit back, under another reason.
    assert!(
        lines
            .iter()
            .any(|l| l.contains("the attempt follower did not catch up within 5s")),
        "{lines:#?}"
    );
    open.abort_transaction(TRANSACTION_TIMEOUT).unwrap();
}
