//! The Kafka feed against rdkafka's in-process MockCluster: the S3 source
//! reads units through a `feed: { kafka: … }` section, and the group's
//! committed offsets and the retry, dead-letter and attempt topics show
//! when a unit is counted, finished, retried or dead-lettered.
//!
//! The mock answers a group's rebalance after `session.timeout.ms - 1000`,
//! so the members run at a 6 s session timeout.

mod support;

use spate_core::metrics::MetricRole;
use support::Raw as _;
use support::meter::runtime_meter;

use rdkafka::mocking::MockCoordinator;
use rdkafka::types::RDKafkaRespErr;
use spate_core::clock::tokio::TestClock as IoTestClock;
use spate_core::clock::{Stopwatch, SystemClock, TestClock};
use spate_core::error::{ConnectError, ConnectErrorKind};
use spate_core::feed::{DepthOf, Feed, FeedError, FeedErrorKind, FeedMetricsCtx, Receipt, Unit};
use spate_core::pipeline::ExitState;
use spate_core::task::spawn_thread;
use spate_test::{HANG, WriteOutcome, wait_for_value, wait_until};
use spate_test_s3_feed::{data_dir, recs, sorted, stage, written};
use std::collections::BTreeSet;
use std::sync::mpsc;
use std::time::Duration;
use support::feed::{
    ATTEMPT, ATTEMPT_PARTITIONS, BoundedJob, DEAD, FeedClock, ON_MOCK, RETRY, RawHeader, WORK,
    assert_stalled, bounded_section, committed, committed_once, direct, direct_on, exists,
    feed_yaml, high_watermark, high_watermark_once, hold_open, launch, launch_bounded,
    launch_customized, launch_on, launch_stopping, list_once, produce_copy, produce_raw,
    produce_with_headers, publish, publisher_on_mock, read_attempts, read_depth, read_topic,
    run_to_exit,
};
use support::{
    Marker, MockKafka, RawBatch, corrupt_batch, produce_batch, produce_payload, try_produce_batch,
    write_marker,
};

/// A cluster of `brokers` with the work, retry and dead-letter topics, one
/// partition each, and the attempt topic with two.
fn cluster(brokers: i32) -> MockKafka {
    let cluster = MockKafka::with_brokers(brokers);
    for topic in [WORK, RETRY, DEAD] {
        cluster.create_topic(topic, 1, 1).expect("create topic");
    }
    cluster
        .create_topic(ATTEMPT, ATTEMPT_PARTITIONS, 1)
        .expect("create topic");
    cluster
}

/// Place every partition of the attempt topic on `broker`.
fn attempts_on(cluster: &MockKafka, broker: i32) {
    for partition in 0..ATTEMPT_PARTITIONS {
        cluster
            .partition_leader(ATTEMPT, partition, Some(broker))
            .unwrap();
    }
}

/// Pins INV-1 on Kafka: while the unit's last write is held across a
/// periodic commit on the feed's clock, the group never commits past the
/// unit's offset; once the write succeeds the offset is committed with every
/// row written.
#[test]
fn a_unit_is_deleted_only_after_its_last_record_is_acknowledged() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("deleted");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("d", 3);
    let unit = stage(&data, "d.ndjson", &rows);

    let clock = FeedClock::frozen();
    let worker = launch_on(
        &clock,
        &data,
        &feed_yaml(&brokers, &group, "", ""),
        |sink| {
            sink.enqueue_global(WriteOutcome::ok());
            sink.enqueue_global(WriteOutcome::ok());
            sink.enqueue_global(WriteOutcome::ok().held());
        },
    );
    publish(&worker.feed, unit);
    wait_until(HANG, "the last write is held", || {
        worker.script.held_writes() == 1
    });

    clock.commit_window();
    let at = committed(&brokers, &group, WORK);
    assert!(
        at.is_none_or(|at| at <= 0),
        "the group committed {at:?} while the unit's last write was held"
    );
    worker.script.release_writes();
    clock
        .advance_until(
            "the unit's offset is committed",
            || committed_once(&brokers, &group, WORK),
            |read| *read == Ok(Some(1)),
        )
        .expect("the wait ends on a read");
    assert_eq!(written(&worker.script), sorted(rows));
    assert_eq!(worker.recording.deliveries().as_slice(), [1]);
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that a failed unit's offset completes only once the write to the
/// retry topic is confirmed: with the retry topic's leader down, the work
/// partition's committed offset holds at the unit across a periodic commit
/// on the feed's clock, and passes it once the leader is back.
#[test]
fn the_offset_completes_only_after_the_retry_write_is_confirmed() {
    let cluster = cluster(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("confirmed");
    cluster.partition_leader(WORK, 0, Some(1)).unwrap();
    cluster.partition_leader(DEAD, 0, Some(1)).unwrap();
    cluster.partition_leader(RETRY, 0, Some(2)).unwrap();
    attempts_on(&cluster, 1);
    cluster
        .coordinator(MockCoordinator::Group(group.clone()), 1)
        .unwrap();
    cluster.broker_down(2).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);

    let clock = FeedClock::frozen();
    let worker = launch_on(
        &clock,
        &data,
        &feed_yaml(&brokers, &group, "  attempt_cap: 2\n", ""),
        |_| {},
    );
    // A body that is no split descriptor: the reader fails the unit at once.
    publish(
        &worker.feed,
        Unit::new("unreadable", b"not a descriptor".to_vec()),
    );
    wait_until(HANG, "the reader takes the unit", || {
        !worker.recording.deliveries().is_empty()
    });

    clock.commit_window();
    let at = committed(&brokers, &group, WORK);
    assert!(
        at.is_none_or(|at| at <= 0),
        "the group committed {at:?} before the retry write was confirmed"
    );
    cluster.broker_up(2).unwrap();
    clock
        .advance_until(
            "the unit's offset is committed",
            || committed_once(&brokers, &group, WORK),
            |read| *read == Ok(Some(1)),
        )
        .expect("the wait ends on a read");
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins the cap on the recorded count: a unit failed on each delivery is
/// read with counts 1, 2 and 3, written to the retry topic with the count
/// header at 1 and 2 and its publish identity in `spate.origin`, and on its
/// third failure, at `attempt_cap: 3`, written to the dead-letter topic.
/// Its attempt record holds 1, 2 and 3, then a tombstone, all on the
/// partition its identity hashes to. Every offset is committed.
#[test]
fn a_unit_that_reports_failure_reaches_the_dead_letter_topic_at_the_cap() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("capped");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);

    let worker = launch(
        &data,
        &feed_yaml(&brokers, &group, "  attempt_cap: 3\n", ""),
        |_| {},
    );
    publish(
        &worker.feed,
        Unit::new("poison", b"not a descriptor".to_vec()),
    );

    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].key.as_deref(), Some(&b"poison"[..]));
    assert_eq!(dead[0].payload.as_deref(), Some(&b"not a descriptor"[..]));
    assert_eq!(dead[0].header("spate.deliveries"), Some("3"));
    assert_eq!(dead[0].header("spate.origin"), Some("units/0/0"));

    let retried = read_topic(&brokers, RETRY, 2);
    let counts: Vec<_> = retried
        .iter()
        .map(|m| (m.header("spate.deliveries"), m.header("spate.origin")))
        .collect();
    assert_eq!(
        counts,
        [
            (Some("1"), Some("units/0/0")),
            (Some("2"), Some("units/0/0"))
        ]
    );
    assert_eq!(worker.recording.deliveries().as_slice(), [1, 2, 3]);

    wait_for_value(
        HANG,
        "every offset is committed",
        || {
            Ok::<_, String>((
                committed_once(&brokers, &group, WORK)?,
                committed_once(&brokers, &group, RETRY)?,
            ))
        },
        |read| *read == Ok((Some(1), Some(2))),
    )
    .expect("the wait ends on a read");
    // `units/0/0` hashes to partition 1 of 2.
    let id = "units/0/0".to_owned();
    assert_eq!(
        read_attempts(&brokers, ATTEMPT_PARTITIONS, 4),
        [
            (1, id.clone(), Some(1)),
            (1, id.clone(), Some(2)),
            (1, id.clone(), Some(3)),
            (1, id, None),
        ]
    );
    assert_eq!(high_watermark(&brokers, DEAD), 1, "dead-lettered once");
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that a worker counts from the attempt record a worker before it
/// wrote: worker A takes the unit and stops gracefully without settling
/// it, and worker B, in the same group, reads it with 2.
#[test]
fn a_restarted_worker_counts_from_the_latest_attempt_record() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("restarted");
    let yaml = feed_yaml(&brokers, &group, "", "");
    let a = direct(&yaml);
    publish(&a.feed, Unit::new("u", b"body".to_vec()));
    assert_eq!(a.take("A reads the unit").deliveries, 1);
    drop(a);

    let b = direct(&yaml);
    assert_eq!(b.take("B reads the unit").deliveries, 2);
}

/// Pins that an acknowledged unit's attempt record is tombstoned: the
/// unit read again, by a group that never read it, counts from zero.
#[test]
fn a_completed_unit_read_again_counts_from_zero() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("completed");
    let a = direct(&feed_yaml(&brokers, &group, "", ""));
    publish(&a.feed, Unit::new("u", b"body".to_vec()));
    let delivery = a.take("A reads the unit");
    assert_eq!(delivery.deliveries, 1);
    a.feed.acknowledge(delivery.receipt).unwrap();
    wait_for_value(
        HANG,
        "the unit's offset is committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");

    let again = direct(&feed_yaml(
        &brokers,
        &spate_test::unique_name("again"),
        "",
        "",
    ));
    assert_eq!(again.take("the unit is read again").deliveries, 1);
}

/// Pins that a unit whose recorded attempts have reached the cap goes to
/// the dead-letter topic without being read. The record is seeded by a
/// librdkafka producer set to `partitioner=murmur2`, so librdkafka places
/// it. While the dead-letter topic's leader is down, the reader gets
/// nothing and the unit's offset stays uncommitted across a periodic commit
/// on the feed's clock; once the leader is back, the offset is committed and the
/// record is tombstoned on the partition the seed landed on. The window
/// opens once a unit behind it on the partition is read, which the gate
/// admits after the capped unit, so it covers commits after the move is
/// sent.
#[test]
fn a_unit_at_the_cap_goes_to_the_dead_letter_topic_unread() {
    let cluster = cluster(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("unread");
    for topic in [WORK, RETRY] {
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
    }
    attempts_on(&cluster, 1);
    cluster.partition_leader(DEAD, 0, Some(2)).unwrap();
    cluster
        .coordinator(MockCoordinator::Group(group.clone()), 1)
        .unwrap();
    produce_raw(
        &brokers,
        WORK,
        &[
            (Some(&b"capped"[..]), &b"body"[..]),
            (Some(&b"behind"[..]), &b"body"[..]),
        ],
    );
    let seeder: rdkafka::producer::BaseProducer = support::raw_config()
        .set("bootstrap.servers", &brokers)
        .set("partitioner", "murmur2")
        .build()
        .unwrap();
    seeder
        .send(
            rdkafka::producer::BaseRecord::to(ATTEMPT)
                .key("units/0/0")
                .payload(r#"{"v":1,"attempts":3}"#),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    rdkafka::producer::Producer::flush(&seeder, Duration::from_secs(10)).unwrap();
    let seeded = read_attempts(&brokers, ATTEMPT_PARTITIONS, 1);
    cluster.broker_down(2).unwrap();

    let clock = FeedClock::frozen();
    let worker = direct_on(
        &clock,
        &feed_yaml(&brokers, &group, "  attempt_cap: 3\n", ""),
    );
    let behind = worker.take("the unit behind the capped one");
    assert_eq!(behind.unit.id, "behind");
    assert_eq!(behind.deliveries, 1);
    clock.commit_window();
    assert!(
        worker.feed.receive(8).map_or_else(
            |e| {
                assert_eq!(e.kind(), FeedErrorKind::Retryable, "{e}");
                true
            },
            |got| got.is_empty()
        ),
        "the unit was read"
    );
    let at = committed(&brokers, &group, WORK);
    assert!(
        at.is_none_or(|at| at <= 0),
        "the group committed {at:?} before the dead-letter write was confirmed"
    );
    cluster.broker_up(2).unwrap();
    clock
        .advance_until(
            "the unit's offset is committed",
            || committed_once(&brokers, &group, WORK),
            |read| *read == Ok(Some(1)),
        )
        .expect("the wait ends on a read");
    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead[0].key.as_deref(), Some(&b"capped"[..]));
    assert_eq!(dead[0].header("spate.origin"), Some("units/0/0"));
    let partition = seeded[0].0;
    let capped: Vec<_> = read_attempts(&brokers, ATTEMPT_PARTITIONS, 3)
        .into_iter()
        .filter(|(_, id, _)| id == "units/0/0")
        .collect();
    assert_eq!(
        capped,
        [
            (partition, "units/0/0".to_owned(), Some(3)),
            (partition, "units/0/0".to_owned(), None),
        ]
    );
    assert!(
        worker.feed.receive(8).map_or_else(
            |e| {
                assert_eq!(e.kind(), FeedErrorKind::Retryable, "{e}");
                true
            },
            |got| got.is_empty()
        ),
        "the unit was read"
    );
}

/// Pins that each publish starts its own count, whatever the unit's id:
/// the same unit published twice is delivered twice with 1. The second
/// publish follows the first copy's read, so the first copy's attempt
/// record is on the attempt topic, unsettled, when the second is counted.
#[test]
fn a_unit_published_twice_counts_each_publish_from_one() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let worker = direct(&feed_yaml(
        &brokers,
        &spate_test::unique_name("twice"),
        "",
        "",
    ));
    publish(&worker.feed, Unit::new("same", b"first".to_vec()));
    let first = worker.take("the first copy");
    publish(&worker.feed, Unit::new("same", b"second".to_vec()));
    let second = worker.take("the second copy");
    assert_eq!(first.unit.body, b"first");
    assert_eq!(
        (first.deliveries, second.deliveries),
        (1, 1),
        "the second publish counted the first's read"
    );
}

/// Pins that a unit published again after its earlier publish was
/// dead-lettered is read: at `attempt_cap: 1` the first publish fails to
/// the dead-letter topic, and the second is read with 1.
#[test]
fn a_dead_lettered_unit_published_again_is_read() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("again-after-dead");
    let worker = direct(&feed_yaml(&brokers, &group, "  attempt_cap: 1\n", ""));
    publish(&worker.feed, Unit::new("u", b"first".to_vec()));
    let first = worker.take("the first publish");
    worker.feed.fail(first.receipt, "test").unwrap();
    wait_for_value(
        HANG,
        "the first publish is dead-lettered",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    publish(&worker.feed, Unit::new("u", b"second".to_vec()));
    let second = worker.take("the second publish");
    assert_eq!(second.unit.body, b"second");
    assert_eq!(second.deliveries, 1);
}

/// Pins that a dead-letter copy written back to the work topic as read,
/// `spate.origin` and `spate.deliveries` included, counts under its own
/// position: at `attempt_cap: 1` the unit fails to the dead-letter topic, and
/// two copies of it are each read with 1 while the first is still held.
#[test]
fn a_dead_letter_copy_written_back_to_the_work_topic_is_read() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("copied-back");
    let worker = direct(&feed_yaml(&brokers, &group, "  attempt_cap: 1\n", ""));
    publish(&worker.feed, Unit::new("u", b"body".to_vec()));
    let first = worker.take("the first publish");
    worker.feed.fail(first.receipt, "test").unwrap();
    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead[0].header("spate.origin"), Some("units/0/0"));

    produce_copy(&brokers, WORK, &dead[0]);
    let copy = worker.take("the first copy");
    produce_copy(&brokers, WORK, &dead[0]);
    let again = worker.take("the second copy");
    for copy in [&copy, &again] {
        assert_eq!(copy.unit.id, "u");
        assert_eq!(copy.unit.body, b"body");
        assert_eq!(copy.deliveries, 1);
    }
    assert_eq!(
        high_watermark(&brokers, DEAD),
        1,
        "no copy was dead-lettered"
    );
}

/// Pins that a message whose key is not UTF-8 goes to the dead-letter topic
/// as read, with no retry, and that its offset is committed once that write
/// is confirmed. No reader takes it.
#[test]
fn a_message_with_no_unit_goes_to_the_dead_letter_topic_at_once() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("no-unit");
    produce_raw(&brokers, WORK, &[(Some(&[0xff, 0xfe]), b"not utf-8")]);
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead[0].key.as_deref(), Some(&[0xff, 0xfe][..]));
    assert_eq!(dead[0].payload.as_deref(), Some(&b"not utf-8"[..]));
    wait_for_value(
        HANG,
        "its offset is committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    assert_eq!(high_watermark(&brokers, RETRY), 0, "nothing was retried");
    assert!(worker.feed.receive(8).unwrap().is_empty());
}

/// A header name no UTF-8 decoder accepts.
const NOT_UTF8: &[u8] = &[0xff, 0xfe];

/// The keys of the first `n` attempt counts written, in offset order within
/// each partition.
fn counted_under(brokers: &str, n: usize) -> Vec<String> {
    let mut keys: Vec<_> = read_attempts(brokers, ATTEMPT_PARTITIONS, n)
        .into_iter()
        .filter_map(|(_, key, count)| count.map(|_| key))
        .collect();
    keys.sort();
    keys
}

/// Pins that a message with no unit reaches the dead-letter topic with its
/// headers as sent: a name that is not UTF-8, a name with a NUL inside it, a
/// null value and an empty one, in order.
#[test]
fn a_message_with_no_unit_keeps_its_headers_as_sent() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("no-unit-headers");
    let sent: Vec<RawHeader<'_>> = vec![
        (NOT_UTF8, Some(b"v")),
        (b"n", None),
        (b"e", Some(b"")),
        (b"a\0b", Some(b"w")),
    ];
    produce_with_headers(
        &brokers,
        WORK,
        &[(Some(NOT_UTF8), Some(b"not utf-8"), sent)],
    );
    let _worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead[0].key.as_deref(), Some(NOT_UTF8));
    assert_eq!(dead[0].payload.as_deref(), Some(&b"not utf-8"[..]));
    assert_eq!(
        dead[0].headers,
        [
            (NOT_UTF8.to_vec(), Some(b"v".to_vec())),
            (b"n".to_vec(), None),
            (b"e".to_vec(), Some(Vec::new())),
            (b"a".to_vec(), Some(b"w".to_vec())),
        ]
    );
    assert_eq!(dead[0].names_past_a_nul, 1, "`a\\0b` is kept whole");
    wait_for_value(
        HANG,
        "its offset is committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
}

/// Pins that a retry-topic message is read as its unit past a header whose
/// name is not UTF-8, and counts under the `spate.origin` that follows it.
#[test]
fn a_retried_unit_is_read_past_a_header_name_that_is_not_utf8() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("retry-header-name");
    produce_with_headers(
        &brokers,
        RETRY,
        &[(
            Some(b"day-1"),
            Some(b"body"),
            vec![
                (NOT_UTF8, Some(b"v")),
                (b"spate.origin", Some(b"units/0/0")),
            ],
        )],
    );
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let delivery = worker.take("the retried unit");
    assert_eq!(delivery.unit, Unit::new("day-1", b"body".to_vec()));
    assert_eq!(counted_under(&brokers, 1), ["units/0/0"]);
}

/// Pins which header gives a retry-topic message its identity: the last one
/// named `spate.origin`, byte for byte. A null value, no such header, and a
/// longer name that starts with it each leave the message under its own
/// position.
#[test]
fn a_retried_unit_counts_under_its_last_origin_header() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("retry-origin");
    let message = |headers: Vec<RawHeader<'static>>| (None::<&[u8]>, Some(&b"body"[..]), headers);
    produce_with_headers(
        &brokers,
        RETRY,
        &[
            message(vec![
                (b"spate.origin", Some(b"units/0/7")),
                (b"spate.origin", Some(b"units/0/8")),
            ]),
            message(vec![
                (b"spate.origin", Some(b"units/0/9")),
                (b"spate.origin", None),
            ]),
            message(vec![(b"x", Some(b"y"))]),
            message(vec![(b"spate.origin\0x", Some(b"units/0/5"))]),
        ],
    );
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    for what in ["the first", "the second", "the third", "the fourth"] {
        let delivery = worker.take(what);
        worker.feed.acknowledge(delivery.receipt).unwrap();
    }
    assert_eq!(
        counted_under(&brokers, 4),
        [
            "units-retry/0/1",
            "units-retry/0/2",
            "units-retry/0/3",
            "units/0/8"
        ]
    );
}

/// Pins that a message whose header block librdkafka cannot parse is read
/// as its unit, with no origin: the record declares one header more than
/// librdkafka accepts.
#[test]
fn a_header_block_that_does_not_parse_reads_as_no_headers() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("header-block");
    let batch = RawBatch {
        key: Some(b"u"),
        value: b"body",
        header_count: Some(100_001),
        ..RawBatch::default()
    };
    assert_eq!(produce_batch(&brokers, RETRY, 0, &batch.encode()), 0);
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let delivery = worker.take("the unit");
    assert_eq!(delivery.unit, Unit::new("u", b"body".to_vec()));
    assert_eq!(counted_under(&brokers, 1), ["units-retry/0/0"]);
}

/// Pins that a feed the runtime attaches counts its confirmed attempt, retry
/// and dead-letter writes, and publishes its consumer's and producer's
/// librdkafka statistics apart under `client`. Per-broker series register on
/// the clients' threads, which a test-local recorder cannot see, so the
/// statistics half asserts fixed families only.
#[test]
fn the_feed_counts_its_writes_and_publishes_its_clients_statistics() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("feed-metrics");
    let yaml = feed_yaml(&brokers, &group, "  attempt_cap: 2\n", "");
    assert!(yaml.contains("statistics_interval: 0s"));
    let worker = direct(&yaml.replace("statistics_interval: 0s", "statistics_interval: 100ms"));
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let prom = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        worker
            .feed
            .attach_metrics(FeedMetricsCtx::new(Some(runtime_meter(
                MetricRole::Feed,
                group.clone(),
                "feed",
            ))));
    });

    publish(&worker.feed, Unit::new("poison", b"body".to_vec()));
    for what in ["the first delivery", "the second delivery"] {
        let delivery = worker.take(what);
        worker.feed.fail(delivery.receipt, "unreadable").unwrap();
    }

    let value = |rendered: &str, name: &str, labels: &[(&str, &str)]| {
        spate_test::metric_value(rendered, &format!("spate_kafka_feed_{name}"), labels)
    };
    wait_until(HANG, "the writes and statistics render", || {
        let r = prom.render();
        value(&r, "attempt_write_duration_seconds_count", &[]) == Some(2.0)
            && value(&r, "retry_writes_total", &[]) == Some(1.0)
            && value(&r, "dead_letter_writes_total", &[("reason", "attempt_cap")]) == Some(1.0)
            && value(&r, "group_assignment_size", &[("client", "consumer")]) == Some(2.0)
            && value(&r, "produce_queue_messages", &[("client", "producer")]).is_some()
    });
    let rendered = prom.render();
    assert_eq!(
        value(
            &rendered,
            "dead_letter_writes_total",
            &[("reason", "no_unit")]
        ),
        Some(0.0)
    );
    assert_eq!(
        value(&rendered, "group_assignment_size", &[("component", "feed")]),
        Some(2.0),
        "only the consumer reports a group"
    );
}

/// Pins that a message with no key is a unit named by its position, read,
/// counted and committed like a keyed one, and that a message with an empty
/// key keeps the empty key as its id.
#[test]
fn a_message_without_a_key_takes_its_position_as_its_id() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("keyless");
    produce_raw(
        &brokers,
        WORK,
        &[(Some(&b""[..]), &b"empty"[..]), (None, &b"keyless"[..])],
    );
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let empty = worker.take("the empty-keyed message");
    let keyless = worker.take("the keyless message");
    assert_eq!(
        [&*empty.unit.id, &*keyless.unit.id],
        ["", "units/0/1"],
        "the ids"
    );
    assert_eq!(empty.unit.body, b"empty");
    assert_eq!(keyless.unit.body, b"keyless");
    assert_eq!((empty.deliveries, keyless.deliveries), (1, 1));
    worker.feed.acknowledge(empty.receipt).unwrap();
    worker.feed.acknowledge(keyless.receipt).unwrap();
    wait_for_value(
        HANG,
        "both offsets are committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(2)),
    )
    .expect("the wait ends on a read");
    assert_eq!(
        high_watermark(&brokers, DEAD),
        0,
        "nothing was dead-lettered"
    );
    assert_eq!(high_watermark(&brokers, RETRY), 0, "nothing was retried");
    let counted: Vec<_> = read_attempts(&brokers, ATTEMPT_PARTITIONS, 4)
        .into_iter()
        .filter(|(_, id, _)| id == "units/0/1")
        .map(|(_, _, count)| count)
        .collect();
    assert_eq!(counted, [Some(1), None]);
}

/// Pins that a keyless unit keeps the id its position gave it through its
/// retries: each retry and dead-letter copy is keyed by that id and names it
/// as its origin, and the unit's attempts count under it to the cap.
#[test]
fn a_keyless_unit_keeps_its_position_through_retries() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("keyless-retries");
    produce_raw(
        &brokers,
        WORK,
        &[(Some(&b"before"[..]), &b"x"[..]), (None, &b"keyless"[..])],
    );
    let worker = direct(&feed_yaml(&brokers, &group, "  attempt_cap: 2\n", ""));

    let before = worker.take("the keyed message");
    assert_eq!(before.unit.id, "before");
    worker.feed.acknowledge(before.receipt).unwrap();
    let first = worker.take("the keyless message");
    assert_eq!((&*first.unit.id, first.deliveries), ("units/0/1", 1));
    worker.feed.fail(first.receipt, "test").unwrap();
    let retry = read_topic(&brokers, RETRY, 1);
    assert_eq!(retry[0].key.as_deref(), Some(&b"units/0/1"[..]));
    assert_eq!(retry[0].header("spate.origin"), Some("units/0/1"));
    assert_eq!(retry[0].header("spate.deliveries"), Some("1"));
    let second = worker.take("the retry copy");
    assert_eq!((&*second.unit.id, second.deliveries), ("units/0/1", 2));
    worker.feed.fail(second.receipt, "test").unwrap();
    let dead = read_topic(&brokers, DEAD, 1);
    assert_eq!(dead[0].key.as_deref(), Some(&b"units/0/1"[..]));
    assert_eq!(dead[0].header("spate.origin"), Some("units/0/1"));
    assert_eq!(dead[0].header("spate.deliveries"), Some("2"));
    wait_for_value(
        HANG,
        "both topics' offsets are committed",
        || {
            Ok::<_, String>((
                committed_once(&brokers, &group, WORK)?,
                committed_once(&brokers, &group, RETRY)?,
            ))
        },
        |read| *read == Ok((Some(2), Some(1))),
    )
    .expect("the wait ends on a read");
    let counted: Vec<_> = read_attempts(&brokers, ATTEMPT_PARTITIONS, 5)
        .into_iter()
        .filter(|(_, id, _)| id == "units/0/1")
        .map(|(_, _, count)| count)
        .collect();
    assert_eq!(counted, [Some(1), Some(2), None]);
}

/// Pins that a retry write still queued when librdkafka marks its topic
/// missing stops the feed: librdkafka fails it with the metadata
/// response's `UnknownTopicOrPartition`, and the next `receive` and every
/// later call return Fatal, naming the write. The retry topic goes missing
/// after the feed connects, as a topic deleted while the feed runs does. A
/// propagation window shorter than the delivery timeout keeps the write
/// queued until then.
#[test]
fn a_failed_write_to_a_missing_retry_topic_makes_the_feed_fatal() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("missing-retry");
    let worker = direct(&feed_yaml(
        &brokers,
        &group,
        "",
        // librdkafka waits this long before it calls a topic missing.
        "      topic.metadata.propagation.max.ms: \"1000\"\n",
    ));
    cluster
        .topic_error(
            RETRY,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
        )
        .unwrap();
    publish(&worker.feed, Unit::new("u", b"body".to_vec()));
    let delivery = worker.take("the unit");
    worker.feed.fail(delivery.receipt, "test").unwrap();

    let mut error = None;
    wait_until(HANG, "the feed stops", || {
        error = worker.feed.receive(1).err();
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(
        error
            .reason()
            .contains(&format!("writing a unit to `{RETRY}`")),
        "{error}"
    );
    assert_eq!(
        worker.feed.acknowledge(Receipt(1)).unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
    let mut refused = worker.feed.publish(Unit::new("v", Vec::new()));
    assert_eq!(
        refused.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
}

/// Pins that a committed-offset lookup the coordinator keeps answering
/// with "load in progress" does not hold the feed's consumer thread out of
/// `poll` past `max.poll.interval.ms`: over 20 s of a rebalance, neither
/// member reports a poll-interval error and neither stops.
#[test]
fn a_stalled_offset_fetch_does_not_exceed_the_max_poll_interval() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("max-poll");
    let body = "      max.poll.interval.ms: \"6000\"\n";
    let a = direct(&feed_yaml(&brokers, &group, "", body));
    publish(&a.feed, Unit::new("u1", b"x".to_vec()));
    let _ = a.take("the first delivery");
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 200],
    );
    // A second member forces a rebalance, so A looks up its offsets again.
    let b = direct(&feed_yaml(&brokers, &group, "", body));
    let start = Stopwatch::start(&SystemClock);
    let mut errors = Vec::new();
    // Elapsed time is the property: the members must outlast several
    // poll intervals.
    wait_until(HANG, "20 s pass", || {
        for (who, feed) in [("a", &a.feed), ("b", &b.feed)] {
            if let Err(e) = feed.receive(1) {
                errors.push(format!("{who} +{:?}: {e}", start.elapsed(&SystemClock)));
                assert_ne!(e.kind(), FeedErrorKind::Fatal, "{errors:#?}");
            }
        }
        start.elapsed(&SystemClock) >= Duration::from_secs(20)
    });
    assert!(
        !errors
            .iter()
            .any(|e| e.to_lowercase().contains("poll interval")),
        "a member exceeded max.poll.interval.ms: {errors:#?}"
    );
}

/// A group leader that assigns the feed a partition of another topic stops
/// the feed before any of that topic's messages is delivered, and the feed
/// still leaves the group on drop with the assignment unanswered. The test
/// leads the group, so the feed's consumer receives the bytes a hostile member
/// would send. Regression for #2029.
#[test]
fn an_assignment_on_another_topic_stops_the_feed() {
    const OTHER: &str = "other";
    let cluster = cluster(1);
    cluster.create_topic(OTHER, 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    produce_raw(&brokers, OTHER, &[(Some(&b"foreign"[..]), &b"body"[..])]);
    let group = spate_test::unique_name("another-topic");
    let leader = cluster.lead_group_with(&group, WORK, |_, _| vec![(OTHER.to_owned(), vec![0])]);
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));

    let mut error = None;
    wait_until(HANG, "the feed stops on the assignment", || {
        match worker.feed.receive(1) {
            Ok(units) => assert!(units.is_empty(), "delivered from `{OTHER}`: {units:?}"),
            Err(e) => error = Some(e),
        }
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(
        error.reason().contains(&format!(
            "the group offered a partition of a topic other than `{WORK}` or `{RETRY}`"
        )),
        "{error}"
    );
    let (dropped, on_drop) = mpsc::channel();
    let dropping = spawn_thread("drop-feed", move || {
        drop(worker);
        let _ = dropped.send(());
    })
    .unwrap();
    on_drop.recv_timeout(HANG).expect("the feed drops");
    dropping.join().unwrap();
    drop(leader);
}

/// Pins that the feed stops when its consumer, and when its attempt
/// follower, reads a partition from a broker that does not lead it for
/// longer than `misplaced_partition_timeout`. The mock sends their fetches to
/// a follower though neither client names a rack.
#[test]
fn a_partition_read_off_its_leader_stops_the_feed() {
    for (topic, client) in [
        (WORK, "the feed's consumer"),
        (ATTEMPT, "the attempt follower"),
    ] {
        let cluster = MockKafka::with_brokers(2);
        for name in [WORK, RETRY, DEAD] {
            cluster.create_topic(name, 1, 2).expect("create topic");
        }
        cluster
            .create_topic(ATTEMPT, ATTEMPT_PARTITIONS, 2)
            .expect("create topic");
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
        cluster.partition_follower(topic, 0, 2).unwrap();
        let group = spate_test::unique_name("off-leader");
        let yaml = feed_yaml(&cluster.bootstrap_servers(), &group, "", "").replace(
            "statistics_interval: 0s",
            "statistics_interval: 100ms\n    misplaced_partition_timeout: 300ms",
        );
        let worker = direct(&yaml);
        let mut error = None;
        wait_until(HANG, "the feed stops on the partition", || {
            error = worker.feed.receive(1).err();
            error
                .as_ref()
                .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
        });
        let reason = error.unwrap().reason().to_owned();
        let expected = format!(
            "{client}: partition 0 of {topic:?} has been fetched from broker 2, which does not \
             lead it (broker 1 does), for "
        );
        assert!(reason.starts_with(&expected), "{reason}");
    }
}

/// A message at offset `i64::MAX`, the top of the offset range, stops the
/// feed before it is delivered: no position exists to commit past it. The
/// unit read in the same fetch before it is not handed out either.
#[test]
fn a_message_at_the_top_of_the_offset_range_stops_the_feed() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let first = brokers.split(',').next().unwrap().to_owned();
    let before = RawBatch {
        crc: support::BatchCrc::Computed,
        key: Some(b"before"),
        value: b"body",
        ..RawBatch::default()
    }
    .encode();
    assert_eq!(produce_batch(&first, WORK, 0, &before), 0);
    let top = RawBatch {
        crc: support::BatchCrc::Computed,
        record_offset_delta: i64::MAX - 1,
        key: Some(b"top"),
        value: b"body",
        ..RawBatch::default()
    }
    .encode();
    assert_eq!(produce_batch(&first, WORK, 0, &top), 0);
    let group = spate_test::unique_name("top-offset");
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));
    let mut error = None;
    wait_until(HANG, "the feed stops on the message", || {
        match worker.feed.receive(1) {
            Ok(units) => assert!(units.is_empty(), "delivered: {units:?}"),
            Err(e) => error = Some(e),
        }
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(
        error.reason().contains("the top of the offset range"),
        "{error}"
    );
}

/// Pins that a record batch librdkafka reports as corrupt stops the feed,
/// with the reason naming the bad message.
#[test]
fn a_corrupt_batch_stops_the_feed() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let first = brokers.split(',').next().unwrap().to_owned();
    assert_eq!(
        produce_batch(&first, WORK, 0, &corrupt_batch(b"lost", b"body")),
        0
    );
    produce_raw(&brokers, WORK, &[(Some(&b"after"[..]), &b"body"[..])]);
    let group = spate_test::unique_name("corrupt");
    let worker = direct(&feed_yaml(
        &brokers,
        &group,
        "",
        "      check.crcs: \"true\"\n",
    ));
    let mut error = None;
    wait_until(HANG, "the feed stops on the corrupt batch", || {
        error = worker.feed.receive(1).err();
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(
        spate_core::error::find_source::<rdkafka::error::KafkaError>(&error).is_some(),
        "{error:?}"
    );
    assert!(
        spate_core::error::chain(&error).contains("Bad message"),
        "{error}"
    );
}

/// Pins that a batch whose codec id this build does not know stops the feed,
/// with the reason naming the codec and the cause.
#[test]
fn an_unknown_codec_stops_the_feed_and_names_it() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let first = brokers.split(',').next().unwrap().to_owned();
    let mut batch = corrupt_batch(b"k", b"body");
    // The attributes field: codec id 5, which no librdkafka build knows.
    batch[21..23].copy_from_slice(&5i16.to_be_bytes());
    assert_eq!(produce_batch(&first, WORK, 0, &batch), 0);
    let group = spate_test::unique_name("codec");
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));
    let mut error = None;
    wait_until(HANG, "the feed stops on the unknown codec", || {
        error = worker.feed.receive(1).err();
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(error.reason().contains("codec 0x5"), "{error}");
    assert!(error.reason().contains("cannot read"), "{error}");
}

/// Pins that a gzip batch whose bytes do not decompress stops the feed:
/// librdkafka refetches it and fails the same way on every fetch.
/// Regression for #1770.
#[test]
fn a_batch_that_does_not_decompress_stops_the_feed() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let first = brokers.split(',').next().unwrap().to_owned();
    let gzip = RawBatch {
        attributes: 1,
        key: Some(b"lost"),
        value: b"body",
        ..RawBatch::default()
    };
    assert_eq!(produce_batch(&first, WORK, 0, &gzip.encode()), 0);
    let group = spate_test::unique_name("gzip");
    let worker = direct(&feed_yaml(&brokers, &group, "", ""));
    let mut error = None;
    wait_until(HANG, "the feed stops on the batch", || {
        error = worker.feed.receive(1).err();
        error
            .as_ref()
            .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
    });
    let error = error.unwrap();
    assert!(error.reason().contains("ompress"), "{error}");
}

/// Pins that connecting refuses a missing retry topic and leaves it
/// missing. A metadata read of a missing topic by a client that may create
/// topics creates it with the broker's defaults, so a check that read it
/// that way would pass and keep the topic.
#[test]
fn the_startup_check_does_not_create_a_missing_topic() {
    let cluster = MockKafka::new();
    cluster.create_topic(WORK, 1, 1).unwrap();
    cluster.create_topic(DEAD, 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let feed = support::feed::section(&feed_yaml(
        &brokers,
        &spate_test::unique_name("uncreated"),
        "",
        "",
    ));
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    match ON_MOCK(&feed, io.handle()) {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains(&format!("the retry topic `{RETRY}` does not exist")),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(
        !exists(&brokers, RETRY),
        "connecting created the retry topic"
    );
    assert!(exists(&brokers, WORK), "the probe sees an existing topic");
}

/// One startup attempt on `yaml`, the result's error.
fn connect_error(yaml: &str) -> ConnectError {
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    match ON_MOCK(&support::feed::section(yaml), io.handle()) {
        Err(e) => e,
        Ok(feed) => panic!("expected an error, got {feed:?}"),
    }
}

/// Pins that an `rdkafka:` value librdkafka does not accept refuses
/// connecting, before any read of the topics.
#[test]
fn a_property_librdkafka_rejects_is_refused() {
    let cluster = cluster(1);
    let yaml = feed_yaml(
        &cluster.bootstrap_servers(),
        &spate_test::unique_name("rejected"),
        "",
        "      socket.timeout.ms: \"soon\"\n",
    );
    match connect_error(&yaml) {
        e if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains("creating the admin client")
                    && message.contains("socket.timeout.ms"),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins that a topic the metadata response reports unauthorized refuses
/// connecting, naming the read, and is not taken for a missing topic.
#[test]
fn an_unauthorized_topic_is_refused() {
    let cluster = cluster(1);
    cluster
        .topic_error(
            RETRY,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
    let yaml = feed_yaml(
        &cluster.bootstrap_servers(),
        &spate_test::unique_name("unauthorized"),
        "",
        "",
    );
    match connect_error(&yaml) {
        e if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains(&format!(
                    "reading the metadata of the retry topic `{RETRY}`"
                )),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins the publisher end to end: a publish is confirmed and writes the
/// unit to the work topic, key the unit's id, value its body and no header,
/// and writes nothing to the retry or dead-letter topics.
#[test]
fn a_publisher_writes_the_unit_to_the_work_topic() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let (publisher, _io) = publisher_on_mock(&feed_yaml(
        &brokers,
        &spate_test::unique_name("publisher"),
        "",
        "",
    ));
    let publisher = publisher.unwrap();
    let unit = Unit::new("u", b"body".to_vec());
    spate_test_s3_feed::publish(&publisher, unit.clone());
    let read = read_topic(&brokers, WORK, 1);
    assert_eq!(read[0].key.as_deref(), Some(unit.id.as_bytes()));
    assert_eq!(read[0].payload.as_deref(), Some(&unit.body[..]));
    assert!(read[0].headers.is_empty(), "{:?}", read[0].headers);
    assert_eq!(high_watermark(&brokers, RETRY), 0);
    assert_eq!(high_watermark(&brokers, DEAD), 0);
}

/// Pins that a publish-only handle on the workers' group charges no unit an
/// attempt: a worker on that group reads each published unit on its first
/// delivery, and the attempt topic holds one count and one tombstone per
/// unit, the worker's.
#[test]
fn a_publish_only_handle_charges_no_attempt() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("publish-only");
    let yaml = feed_yaml(&brokers, &group, "", "");
    let (publisher, _io) = publisher_on_mock(&yaml);
    let publisher = publisher.unwrap();
    for i in 0..3 {
        spate_test_s3_feed::publish(&publisher, Unit::new(format!("u{i}"), b"body".to_vec()));
    }
    let worker = direct(&yaml);
    for _ in 0..3 {
        let delivery = worker.take("a published unit");
        assert_eq!(delivery.deliveries, 1, "{}", delivery.unit.id);
        worker.feed.acknowledge(delivery.receipt).unwrap();
    }
    wait_for_value(
        HANG,
        "every unit is committed",
        || committed_once(&brokers, &group, WORK),
        |read| *read == Ok(Some(3)),
    )
    .expect("the wait ends on a read");
    wait_for_value(
        HANG,
        "a count and a tombstone per unit",
        || {
            (0..ATTEMPT_PARTITIONS)
                .map(|partition| high_watermark_once(&brokers, ATTEMPT, partition))
                .sum::<Result<i64, String>>()
        },
        |read| *read == Ok(6),
    )
    .expect("the wait ends on a read");
    drop(publisher);
}

/// Pins that the publisher runs the workers' startup check and refuses a
/// missing retry topic, naming it.
#[test]
fn a_publisher_refuses_a_missing_retry_topic() {
    let cluster = MockKafka::new();
    cluster.create_topic(WORK, 1, 1).unwrap();
    cluster.create_topic(DEAD, 1, 1).unwrap();
    let (publisher, _io) = publisher_on_mock(&feed_yaml(
        &cluster.bootstrap_servers(),
        &spate_test::unique_name("publisher-missing"),
        "",
        "",
    ));
    match publisher {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains(&format!("the retry topic `{RETRY}` does not exist")),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins that the publisher refuses a work topic the cluster reports
/// unauthorized, naming the read.
#[test]
fn a_publisher_refuses_an_unauthorized_work_topic() {
    let cluster = cluster(1);
    cluster
        .topic_error(
            WORK,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
    let (publisher, _io) = publisher_on_mock(&feed_yaml(
        &cluster.bootstrap_servers(),
        &spate_test::unique_name("publisher-unauthorized"),
        "",
        "",
    ));
    match publisher {
        Err(e) if e.kind() == ConnectErrorKind::Refused => {
            let message = e.reason().to_owned();
            assert!(
                message.contains(&format!("reading the metadata of the work topic `{WORK}`")),
                "{message}"
            )
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Pins that the publish in flight when the cluster refuses the
/// publisher's idempotent producer id fails with the refusal's cause.
#[test]
fn the_publish_in_flight_at_a_fatal_producer_error_names_its_cause() {
    let cluster = cluster(1);
    cluster.request_errors(
        rdkafka::types::RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED],
    );
    let (publisher, io) = publisher_on_mock(&feed_yaml(
        &cluster.bootstrap_servers(),
        &spate_test::unique_name("publisher-in-flight-fatal"),
        "",
        "",
    ));
    let publisher = publisher.unwrap();
    let err = io
        .block_on(publisher.publish(Unit::new("a", b"body".to_vec())))
        .unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert!(
        err.reason().contains("Cluster authorization failed"),
        "{}",
        err.reason()
    );
}

/// Pins that a bounded job on Kafka ends `Completed` once its unit is read
/// and committed and the group's lag stays zero over the window, read
/// through a consumer that never joins the group.
#[test]
fn a_bounded_job_on_kafka_ends_completed() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("bounded");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let rows = recs("b", 2);
    let _unit = stage(&data, "b.ndjson", &rows);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on_mock(&section), &data, &section);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &data, &section, &clock);
    wait_for_value(
        HANG,
        "the unit is read and committed",
        || {
            Ok::<_, String>((
                written(&worker.script),
                committed_once(&brokers, &group, WORK)?,
            ))
        },
        |read| {
            read.as_ref().is_ok_and(|(rows_written, at)| {
                *rows_written == sorted(rows.clone()) && *at == Some(1)
            })
        },
    )
    .expect("the wait ends on a read");
    let report = run_to_exit(&worker, &clock);
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.exit_code(), 0);
}

/// Pins that a bounded job whose lister published nothing ends
/// `Completed`: partitions with no commit read from their log start.
#[test]
fn a_bounded_job_that_published_nothing_ends_completed() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("empty");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on_mock(&section), &data, &section);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &data, &section, &clock);
    let report = run_to_exit(&worker, &clock);
    assert_eq!(report.state, ExitState::Completed);
}

/// A group commit above the work partition's end, as an unclean leader
/// election leaves one, holds a bounded job open while no member reads the
/// partition. Once the worker joins, it starts at the log start because the
/// commit, which the mock answers with the partition's current epoch, is above
/// the end. It reads every unit and the job ends `Completed`. Regression for
/// #1759.
#[test]
fn a_commit_above_the_end_holds_a_bounded_job_until_a_member_reads() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "above-end");
    let (a, b) = (recs("a", 2), recs("b", 2));
    job.publish("a.ndjson", &a);
    job.publish("b.ndjson", &b);
    support::commit_at(&brokers, &job.group, WORK, 5);
    cluster.refuse_joins();

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    hold_open(&worker, &clock);
    assert!(written(&worker.script).is_empty(), "the worker joined");
    cluster.clear_request_errors(rdkafka::types::RDKafkaApiKey::JoinGroup);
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

/// Pins that a message with no unit, which goes to the dead-letter topic at
/// once, ends a bounded job `Stalled`, naming the dead-letter topic.
#[test]
fn a_message_with_no_unit_ends_a_bounded_job_stalled() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("no-unit-bounded");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on_mock(&section), &data, &section);
    produce_raw(
        &brokers,
        WORK,
        &[(Some(&[0xff, 0xfe][..]), &b"not utf-8"[..])],
    );

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &data, &section, &clock);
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
    assert_stalled(&run_to_exit(&worker, &clock));
}

/// A bounded job on the mock, its lister run.
fn listed(brokers: &str, tag: &str) -> BoundedJob {
    BoundedJob::listed(brokers, tag, "", publisher_on_mock)
}

/// Pins that the gate admits the units of an attempt partition that holds no
/// records: one partition never written, whose watermarks are both 0, and one
/// whose records were all deleted, whose watermarks are both 3. The feed's
/// clock is frozen, so the gate writes no fence that could admit them.
#[test]
fn a_gate_pass_admits_on_an_empty_or_emptied_attempt_partition() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    for _ in 0..3 {
        produce_payload(&brokers, ATTEMPT, 1, br#"{"v":1,"attempts":1}"#);
    }
    cluster.delete_records_below(ATTEMPT, 1, 3);
    let group = spate_test::unique_name("emptied");
    let feed = direct_on(&FeedClock::frozen(), &feed_yaml(&brokers, &group, "", ""));
    // A unit's work offset decides its attempt partition. The first eight
    // offsets reach both.
    let units = 8;
    for i in 0..units {
        publish(&feed.feed, Unit::new(format!("u{i}"), b"body".to_vec()));
    }
    for _ in 0..units {
        feed.take("a unit admitted with no fence");
    }
    let reached: BTreeSet<i32> = read_attempts(&brokers, ATTEMPT_PARTITIONS, units)
        .into_iter()
        .map(|(partition, ..)| partition)
        .collect();
    assert_eq!(reached, BTreeSet::from([0, 1]));
}

/// A transaction marker at the end of each attempt partition leaves the gate
/// caught up: the unit behind it is admitted and read, and the job completes.
/// A marker takes an offset and is never delivered, so the follower passes it
/// by position. Regression for #1765.
#[test]
fn a_marker_on_the_attempt_topic_leaves_the_gate_caught_up() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("attempt-marker");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let section = bounded_section(&brokers, &group, &dir);
    list_once(publisher_on_mock(&section), &data, &section);
    for partition in 0..ATTEMPT_PARTITIONS {
        write_marker(&brokers, ATTEMPT, partition, Marker::Commit);
    }
    let rows = recs("a", 2);
    let unit = stage(&data, "a.ndjson", &rows);
    produce_raw(&brokers, WORK, &[(Some(unit.id.as_bytes()), &unit.body)]);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &data, &section, &clock);
    wait_until(HANG, "the unit is admitted and read", || {
        written(&worker.script) == sorted(rows.clone())
    });
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a bounded job ends `Completed` once its unit is read and the
/// group has committed past the marker behind it, for either marker.
/// Regression for #1728.
#[test]
fn a_marker_on_the_work_topic_ends_a_bounded_job() {
    for marker in [Marker::Commit, Marker::Abort] {
        let cluster = cluster(1);
        let brokers = cluster.bootstrap_servers();
        let job = listed(&brokers, "marker");
        let rows = recs("b", 2);
        job.publish("b.ndjson", &rows);
        write_marker(&brokers, WORK, 0, marker);

        let clock = IoTestClock::frozen();
        let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
        wait_for_value(
            HANG,
            "the unit and marker are committed",
            || Ok::<_, String>((written(&worker.script), job.committed_once(WORK)?)),
            |read| {
                read.as_ref().is_ok_and(|(rows_written, at)| {
                    *rows_written == sorted(rows.clone()) && *at == Some(2)
                })
            },
        )
        .expect("the wait ends on a read");
        let report = run_to_exit(&worker, &clock);
        assert_eq!(report.state, ExitState::Completed, "{marker:?}");
        assert_eq!(report.exit_code(), 0, "{marker:?}");
    }
}

/// Pins that a partition with no delivery commits past a marker, so a marker
/// alone on the retry topic ends a bounded job. Regression for #1728.
#[test]
fn a_marker_on_the_retry_topic_ends_a_bounded_job() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "retry-marker");
    write_marker(&brokers, RETRY, 0, Marker::Commit);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "the retry topic's marker is committed",
        || job.committed_once(RETRY),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// [`cluster`] with a work topic of two partitions.
fn two_partition_cluster() -> MockKafka {
    let cluster = MockKafka::new();
    cluster.create_topic(WORK, 2, 1).expect("create topic");
    for topic in [RETRY, DEAD] {
        cluster.create_topic(topic, 1, 1).expect("create topic");
    }
    cluster
        .create_topic(ATTEMPT, ATTEMPT_PARTITIONS, 1)
        .expect("create topic");
    cluster
}

/// Pins that each partition commits past its own marker: a unit and a marker
/// on one and a marker alone on the other. Regression for #1728.
#[test]
fn a_partition_holding_only_a_marker_ends_a_bounded_job() {
    let cluster = two_partition_cluster();
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "partition-marker");
    job.publish("b.ndjson", &recs("b", 2));
    write_marker(&brokers, WORK, 0, Marker::Commit);
    write_marker(&brokers, WORK, 1, Marker::Commit);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "both partitions are committed",
        || support::committed_by_once(&brokers, &job.group, WORK, 2),
        |read| *read == Ok(vec![rdkafka::Offset::Offset(2), rdkafka::Offset::Offset(1)]),
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a position is read per partition: a marker on one partition
/// moves that partition's commit while a held unit holds the other's.
/// Regression for #1728.
#[test]
fn each_partition_passes_its_own_marker() {
    let cluster = two_partition_cluster();
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "own-marker");
    job.publish("b.ndjson", &recs("b", 1));
    write_marker(&brokers, WORK, 1, Marker::Commit);

    let worker = launch(&job.data, &job.section, |sink| {
        sink.enqueue_global(WriteOutcome::ok().held());
    });
    wait_until(HANG, "the unit's write is held", || {
        worker.script.held_writes() == 1
    });
    wait_for_value(
        HANG,
        "the marker alone is committed",
        || support::committed_by_once(&brokers, &job.group, WORK, 2),
        |read| {
            read.as_ref()
                .is_ok_and(|offsets| offsets[1] == rdkafka::Offset::Offset(1))
        },
    )
    .expect("the wait ends on a read");
    assert!(
        matches!(
            support::committed_by(&brokers, &job.group, WORK, 2)[0],
            rdkafka::Offset::Invalid | rdkafka::Offset::Offset(0)
        ),
        "the held unit's partition moved"
    );
    worker.script.release_writes();
    assert_eq!(worker.stop(), ExitState::Completed);
}

/// Pins that a marker written after the last commit still moves the group's
/// commit, on a later pass. Regression for #1728.
#[test]
fn a_marker_written_after_the_last_commit_ends_the_job() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "late-marker");
    job.publish("b.ndjson", &recs("b", 2));

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "the unit is committed",
        || job.committed_once(WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    write_marker(&brokers, WORK, 0, Marker::Commit);
    wait_for_value(
        HANG,
        "the marker is committed",
        || job.committed_once(WORK),
        |read| *read == Ok(Some(2)),
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a broker outage before a marker bars nothing: once the broker is
/// back the commit passes the marker and the job ends.
#[test]
fn a_broker_outage_before_a_marker_still_ends_a_bounded_job() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "outage-marker");
    job.publish("b.ndjson", &recs("b", 2));

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "the unit is committed",
        || job.committed_once(WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    cluster.broker_down(1).unwrap();
    cluster.broker_up(1).unwrap();
    let marker = support::control_batch(Marker::Commit);
    wait_until(HANG, "the broker takes the marker", || {
        try_produce_batch(&brokers, WORK, 0, &marker).is_ok_and(|code| code == 0)
    });
    // Read back: a write whose reply was lost is sent again, and takes an offset.
    wait_for_value(
        HANG,
        "the marker is committed",
        || {
            Ok::<_, String>((
                job.committed_once(WORK)?,
                high_watermark_once(&brokers, WORK, 0)?,
            ))
        },
        |read| read.as_ref().is_ok_and(|&(at, end)| at == Some(end)),
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins that a commit refused on a partition with no delivery is sent again
/// on a later pass. Regression for #1728.
#[test]
fn a_failed_commit_past_a_marker_lands_on_a_later_pass() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "refused-marker");
    write_marker(&brokers, WORK, 0, Marker::Commit);
    // A code librdkafka does not retry on its own.
    cluster.request_errors(
        rdkafka::types::RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_METADATA_TOO_LARGE],
    );

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    wait_for_value(
        HANG,
        "the marker is committed",
        || job.committed_once(WORK),
        |read| *read == Ok(Some(1)),
    )
    .expect("the wait ends on a read");
    assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
}

/// Pins the limit the feed's page states: the dead-letter read counts end
/// offsets, so a marker alone on that topic stalls a bounded job.
#[test]
fn a_marker_on_the_dead_letter_topic_stalls_a_bounded_job() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "dead-marker");
    write_marker(&brokers, DEAD, 0, Marker::Commit);

    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
    assert_stalled(&run_to_exit(&worker, &clock));
}

/// Pins that a marker behind a corrupt batch stays unpassed: the feed latches
/// on the batch and commits nothing past it.
#[test]
fn a_marker_behind_a_corrupt_batch_commits_nothing_past_it() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let job = listed(&brokers, "corrupt-marker");
    job.publish("b.ndjson", &recs("b", 1));
    assert_eq!(
        produce_batch(&brokers, WORK, 0, &corrupt_batch(b"lost", b"body")),
        0
    );
    write_marker(&brokers, WORK, 0, Marker::Commit);

    let section = feed_yaml(
        &brokers,
        &job.group,
        &format!(
            "  location: \"file://{}/\"\n",
            job.dir.path().join("jobs").display()
        ),
        "      check.crcs: \"true\"\n",
    );
    let clock = IoTestClock::frozen();
    let worker = launch_bounded(ON_MOCK, &job.data, &section, &clock);
    let report = run_to_exit(&worker, &clock);
    assert!(
        matches!(report.state, ExitState::Failed(_)),
        "{:?}",
        report.state
    );
    assert!(
        job.committed(WORK).is_none_or(|at| at <= 1),
        "the group committed past the corrupt batch"
    );
}

/// Pins that a broker refusing to describe the dead-letter topic, which it
/// answers as the topic's own error in an answered metadata request, fails
/// the dead-letter read Fatal, so a bounded job fails where it would read
/// the topic again every 15 s.
#[test]
fn a_dead_letter_topic_authorization_failure_is_fatal() {
    let cluster = MockKafka::new();
    for topic in [WORK, RETRY, DEAD] {
        cluster.create_topic(topic, 1, 1).expect("create topic");
    }
    cluster
        .create_topic(ATTEMPT, ATTEMPT_PARTITIONS, 1)
        .expect("create topic");
    let group = spate_test::unique_name("dead-letter-denied");
    let d = direct(&feed_yaml(&cluster.bootstrap_servers(), &group, "", ""));
    assert!(
        read_depth(&d.feed, DepthOf::DeadLetters)
            .unwrap()
            .is_empty()
    );
    cluster
        .topic_error(
            DEAD,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .unwrap();
    let e = read_depth(&d.feed, DepthOf::DeadLetters).unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
    assert!(e.reason().contains(DEAD), "{e}");
}

/// A depth read in these tests reads again past a transient answer, as a
/// reader does, and returns the depth or the fatal error after it.
/// Regression for #1824.
#[test]
fn a_depth_read_passes_over_a_transient_answer() {
    let (feed, script) = spate_test::scripted_feed();
    let transient = || Err(FeedError::new(FeedErrorKind::Retryable, "not coordinator"));
    script.answer_depth(DepthOf::Feed, transient());
    script.answer_depth(DepthOf::DeadLetters, transient());
    script.answer_depth(
        DepthOf::DeadLetters,
        Err(FeedError::new(FeedErrorKind::Fatal, "denied")),
    );
    assert!(read_depth(&feed, DepthOf::Feed).unwrap().is_empty());
    let e = read_depth(&feed, DepthOf::DeadLetters).unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
    assert_eq!(script.read_depth_calls(DepthOf::Feed), 2);
    assert_eq!(script.read_depth_calls(DepthOf::DeadLetters), 2);
}

/// Pins that startup refuses a `checkpoint.drain_timeout` within the stop's
/// reserve on the Kafka feed, naming the key and the feed.
#[test]
fn startup_refuses_a_drain_timeout_within_the_stop_reserve() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("reserve");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let source = format!("  s3:\n    url: \"file://{}/\"\n", data.display());
    let worker = launch_customized(
        ON_MOCK,
        &source,
        &feed_yaml(&brokers, &group, "", ""),
        |_| {},
        |source| source,
        "{ interval: 100ms, drain_timeout: 5s }",
        None,
    );
    let e = worker
        .run
        .wait_exit(HANG)
        .expect("the run exits")
        .unwrap_err();
    let message = e.to_string();
    assert!(
        message.contains("checkpoint.drain_timeout") && message.contains("`kafka`"),
        "{message}"
    );
}

/// Pins that a stopping worker holding no unit stops receiving and closes
/// its feed without reading on: the run completes with the stop clock never
/// moved toward the reserve.
#[test]
fn a_worker_holding_nothing_stops_without_reading_on() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("idle-stop");
    let dir = tempfile::tempdir().unwrap();
    let data = data_dir(&dir);
    let clock = TestClock::frozen();
    let worker = launch_stopping(
        ON_MOCK,
        &data,
        "",
        &feed_yaml(&brokers, &group, "", ""),
        &clock,
        |_| {},
    );
    worker.shutdown.trigger();
    let report = worker.run.wait_exit(HANG).expect("the run exits").unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(worker.recording.stop_receiving_calls(), 1);
    assert_eq!(worker.recording.closes().len(), 1);
}

/// A feed whose group's JoinGroup is answered `FENCED_INSTANCE_ID` stops
/// with the fatal error, and its drop returns although librdkafka's group
/// runs on and the consumer's close never does. The feed refuses
/// `group.instance.id`, so its member is dynamic. The feed logs that the
/// close goes on in the background. Regression for #1697.
#[test]
fn a_feed_fenced_on_join_still_drops() {
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = cluster(1);
        cluster.request_errors(
            RDKafkaApiKey::JoinGroup,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID],
        );
        let brokers = cluster.bootstrap_servers();
        let group = spate_test::unique_name("fenced");
        let worker = direct(&feed_yaml(&brokers, &group, "", ""));
        let mut error = None;
        wait_until(HANG, "the feed stops on the fenced join", || {
            error = worker.feed.receive(1).err();
            error
                .as_ref()
                .is_some_and(|e| e.kind() == FeedErrorKind::Fatal)
        });
        let error = error.unwrap();
        assert!(
            spate_core::error::chain(&error).contains("FencedInstanceId"),
            "{error}"
        );
        let (dropped, on_drop) = mpsc::channel();
        let dropping = spawn_thread("drop-feed", move || {
            drop(worker);
            let _ = dropped.send(());
        })
        .unwrap();
        if on_drop.recv_timeout(HANG).is_err() {
            // Joining or dropping either would wait on the same close.
            std::mem::forget(dropping);
            std::mem::forget(cluster);
            panic!("the feed's drop has not returned");
        }
        dropping.join().unwrap();
    });
    assert!(
        lines
            .iter()
            .any(|line| line.contains("the feed's consumer has not closed")),
        "{lines:#?}"
    );
}

/// A feed whose stop commit is answered `FENCED_INSTANCE_ID` drops although
/// librdkafka raises the fatal error after the consumer loop has ended, so
/// the feed never latches it. The feed's clock is frozen, so the stop commit
/// is the group's first OffsetCommit. Regression for #1697.
#[test]
fn a_feed_fenced_on_its_stop_commit_still_drops() {
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        let cluster = cluster(1);
        let brokers = cluster.bootstrap_servers();
        let group = spate_test::unique_name("fenced-commit");
        let clock = FeedClock::frozen();
        let worker = direct_on(&clock, &feed_yaml(&brokers, &group, "", ""));
        publish(&worker.feed, Unit::new("u1", b"x".to_vec()));
        let delivery = worker.take("the unit");
        worker.feed.acknowledge(delivery.receipt).unwrap();
        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID; 4],
        );
        let (dropped, on_drop) = mpsc::channel();
        let dropping = spawn_thread("drop-feed", move || {
            drop(worker);
            let _ = dropped.send(());
        })
        .unwrap();
        if on_drop.recv_timeout(HANG).is_err() {
            // Joining or dropping either would wait on the same close.
            std::mem::forget(dropping);
            std::mem::forget(cluster);
            panic!("the feed's drop has not returned");
        }
        dropping.join().unwrap();
    });
    assert!(
        lines
            .iter()
            .any(|line| line.contains("the feed's consumer has not closed")),
        "{lines:#?}"
    );
}

/// Pins that a topic read counts a refused Fetch as nothing read yet, and
/// returns the record the next Fetch brings.
#[test]
fn a_read_the_broker_refuses_once_is_read_again() {
    let (_cluster, brokers) = support::refused_fetch(WORK);
    let read = read_topic(&brokers, WORK, 1);
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].payload.as_deref(), Some(&b"one"[..]));
}

/// Pins that a committed-offset read inside a wait makes one call: a refused
/// OffsetFetch comes back as its error, and the next call reads the commit.
#[test]
fn a_committed_read_inside_a_wait_returns_the_refusal() {
    let cluster = MockKafka::new();
    let brokers = cluster.bootstrap_servers();
    cluster.create_topic(WORK, 1, 1).expect("create topic");
    let group = spate_test::unique_name("once");
    support::commit_at(&brokers, &group, WORK, 3);
    cluster.request_errors(
        rdkafka::types::RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let refused = support::feed::committed_once(&brokers, &group, WORK);
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.starts_with(&format!("a committed-offset read of {WORK}"))),
        "{refused:?}"
    );
    assert_eq!(
        support::feed::committed_once(&brokers, &group, WORK),
        Ok(Some(3))
    );
}

/// A work partition the feed seeks to its commit is paused before its fetch
/// starts, so no fetch completes before the seek and is made again.
/// Regression for the feed's form of #2427.
#[test]
fn a_sought_partition_is_paused_before_its_fetch_starts() {
    let cluster = cluster(1);
    let brokers = cluster.bootstrap_servers();
    let mut job = listed(&brokers, "paused-before-start");
    let mut past_commit = Vec::new();
    for i in 0..4 {
        let rows = recs(&format!("o{i}"), 1);
        job.publish(&format!("o{i}.ndjson"), &rows);
        if i >= 2 {
            past_commit.extend(rows);
        }
    }
    // An epoch on the commit makes the feed seek to it.
    support::commit_with_epoch(&brokers, &job.group, WORK, 2, 0);
    job.section.push_str("      debug: topic\n");
    let clock = IoTestClock::frozen();
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        let worker = launch_bounded(ON_MOCK, &job.data, &job.section, &clock);
        wait_until(HANG, "every unit past the commit is read", || {
            written(&worker.script) == sorted(past_commit.clone())
        });
        assert_eq!(run_to_exit(&worker, &clock).state, ExitState::Completed);
    });
    let versions = |op: &str| -> Vec<u32> {
        let needle = format!("{op} {WORK} [0]");
        lines
            .iter()
            .filter(|l| l.contains("librdkafka") && l.contains(&needle))
            .filter_map(|l| {
                let start = l.rfind("(v")? + 2;
                let len = l[start..].find(')')?;
                l[start..start + len].parse().ok()
            })
            .collect()
    };
    let start = *versions("Start consuming")
        .first()
        .expect("no fetch start logged");
    let pause = *versions("Pause").first().expect("no pause logged");
    assert!(
        pause < start,
        "fetch start v{start} was issued before the first pause v{pause}"
    );
}
