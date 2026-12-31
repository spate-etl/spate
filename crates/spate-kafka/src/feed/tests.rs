//! Unit tests of the feed, one file for each concern. This file holds the
//! helpers that more than one of them uses. `mod docker` holds the tests
//! that need a real broker.

#![expect(
    clippy::disallowed_methods,
    reason = "a test thread ends with the call it runs, or serves a stub until the test process exits"
)]

use super::FeedRole;
use super::attempt::{self, Entry, PublishId, decode, partition_of};
use super::config::Trusted;
use super::consumer::{Read, commit_moved, commit_revoked, read, retire_offsets, take_due};
use super::events::Cause;
use super::gate::admission;
use super::inflight::{Tp, offsets};
use super::producer::FeedProducerHooks;
use super::write::{
    self, Attempt, DELIVERIES_HEADER, Destination, Failure, Finish, Move, OutHeaders, Outgoing,
    SHOWN_ID_CHARS, Tombstone, Write, WriteClass, classify_write, route,
};
use super::{Core, Gating, KafkaFeed, KafkaFeedPublisher, Ready};
use crate::testutil::meter::runtime_meter;
use crate::testutil::raw::raw_config;
use crate::testutil::{assert_returns, codes_where, returns_within};
use rdkafka::Offset;
use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};
use rdkafka::message::{Header, Headers as _, OwnedHeaders};
use rdkafka::statistics::Statistics;
use spate_core::backoff::{Backoff, DEFAULT_JITTER};
use spate_core::clock::SyncClock;
use spate_core::clock::TestClock;
use spate_core::config::FeedSection;
use spate_core::error::ConnectErrorKind;
use spate_core::feed::{
    Feed, FeedErrorKind, FeedMetricsCtx, Receipt, Unit, confirmation, wake_channel,
};
use spate_core::metrics::{Meter, MetricRole};
use spate_test::{HANG, metric_value, unique_name};
use std::cell::RefCell;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

mod cluster;
mod commits;
mod gate;
mod latch;
mod metrics;
mod publisher;
mod receive;
mod stop;
mod writes;

/// The attempt topic's partition count in these tests.
const TWO: NonZeroU32 = NonZeroU32::new(2).expect("non-zero");

/// The feed's producer for `core`, built from `config`.
fn feed_producer(config: &Trusted, core: &Arc<Core>) -> write::Producer {
    config
        .base(false)
        .create::<write::Producer, _>(
            &config.client(FeedRole::Producer),
            FeedProducerHooks::new(Arc::clone(core)),
        )
        .unwrap()
}

pub(super) fn core(cap: u32) -> Core {
    core_on(cap, TestClock::frozen())
}

/// [`core`] with the feed's timed reads on `clock`.
fn core_on(cap: u32, clock: Arc<TestClock>) -> Core {
    let section: FeedSection = serde_yaml::from_str(&format!(
        "attempt_cap: {cap}\nkafka:\n  group_id: workers\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: units-attempts\n"
    ))
    .unwrap();
    Core::new(
        &Trusted::from_section(&section, "localhost:9092").unwrap(),
        TWO,
        SyncClock::new(clock),
    )
}

pub(super) fn tp(partition: i32) -> Tp {
    Tp::new(&Arc::from("units"), partition)
}

/// The publish identity of the work message at `offset` of partition 0.
fn identity(core: &Core, offset: i64) -> PublishId {
    PublishId::of_message("units", 0, offset, None, &core.topics)
}

fn attempt_partition(core: &Core, identity: &PublishId) -> i32 {
    partition_of(identity.as_bytes(), core.attempt_partitions)
}

/// Deliver `offset` of `tp(0)` and return it as the gate takes it, with
/// `admitting` raised as the gate's take raises it.
pub(super) fn gated(core: &Core, offset: i64) -> Gating {
    let mut st = core.lock();
    let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
    st.admitting += 1;
    Gating {
        receipt,
        unit: Unit::new(format!("u{offset}"), b"body".to_vec()),
        identity: identity(core, offset),
    }
}

/// Record `count` attempts for `identity` in `core`'s ledger, as the
/// follower would on reading them.
fn recorded(core: &Core, identity: &PublishId, count: u32) {
    let partition = attempt_partition(core, identity);
    attempt::lock(&core.ledger).apply(partition, 0, identity.as_bytes(), Entry::Count(count));
}

/// The headers the feed built for `message`.
fn built(message: &Outgoing) -> &[(String, Option<Vec<u8>>)] {
    match &message.headers {
        OutHeaders::Built(headers) => headers,
        other @ OutHeaders::Received(_) => panic!("{other:?}"),
    }
}

fn failure(code: C) -> Failure {
    Failure::of(&KafkaError::MessageProduction(code))
}

/// A unit of `tp(0)` at `offset`, buffered for the reader with `receipt`.
fn ready(core: &Core, receipt: Receipt, offset: i64) -> Ready {
    let identity = identity(core, offset);
    Ready {
        receipt,
        unit: Unit::new("u", Vec::new()),
        deliveries: 1,
        attempt_partition: attempt_partition(core, &identity),
        identity,
    }
}

/// The section of a feed whose clients reach no broker.
fn unreachable_config(extra: &str) -> Trusted {
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: workers\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: units-attempts\n  statistics_interval: 0s\n{extra}"
    ))
    .unwrap();
    Trusted::from_section(&section, "127.0.0.1:1").unwrap()
}

/// A feed with no threads, whose producer reaches no broker.
fn idle_feed() -> KafkaFeed {
    let config = unreachable_config("");
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    KafkaFeed {
        core,
        producer,
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    }
}

/// A publisher whose producer reaches no broker, over `config`.
fn idle_publisher_over(config: &Trusted) -> KafkaFeedPublisher {
    let core = Arc::new(Core::new(config, TWO, SyncClock::system()));
    let producer = feed_producer(config, &core);
    KafkaFeedPublisher::from_parts(core, producer)
}

fn idle_publisher() -> KafkaFeedPublisher {
    idle_publisher_over(&unreachable_config(""))
}

/// Buffer one unit of partition 0 for `feed`'s reader.
fn buffer_one(feed: &KafkaFeed) {
    let mut st = feed.core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
    let ready = ready(&feed.core, receipt, 0);
    st.ready.push_back(ready);
}

/// The attempt write that admits `entry`, as the gate builds it.
fn attempt_write(core: &Core, entry: Gating) -> Write {
    let partition = attempt_partition(core, &entry.identity);
    Write::Attempt(Attempt::new(
        &core.topics.attempt,
        entry.identity,
        partition,
        1,
        entry.receipt,
        entry.unit,
        &**core.clock(),
    ))
}

/// Stops the feed's core when dropped. Declared after a thread handle, it
/// drops first, so the handle's join returns when the test panics.
pub(super) struct StopOnDrop(pub(super) Arc<Core>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        super::stop(&self.0);
    }
}

/// The `Meter` the runtime hands a Kafka feed, under a pipeline of its own.
fn feed_meter() -> Meter {
    runtime_meter(MetricRole::Feed, unique_name("feed-metrics"), "feed")
}

fn feed_metrics_ctx(detail: bool) -> FeedMetricsCtx {
    FeedMetricsCtx::new(Some(feed_meter())).with_partition_detail(detail)
}

fn feed_metric(rendered: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    metric_value(rendered, &format!("spate_kafka_feed_{name}"), labels)
}

/// A consumer snapshot carrying the work and retry topics' partition 0,
/// both stopped, as a consumer with one forwarded queue reports them:
/// each partition with the whole queue's `queued` entries.
#[expect(
    clippy::disallowed_types,
    reason = "rdkafka's `Statistics` fields are std maps"
)]
fn consumer_snapshot(queued: i64) -> Statistics {
    use rdkafka::statistics::{ConsumerGroup, Partition, Topic};
    use std::collections::HashMap;

    let topic = |name: &str| {
        (
            name.to_owned(),
            Topic {
                topic: name.to_owned(),
                partitions: HashMap::from([(
                    0,
                    Partition {
                        partition: 0,
                        fetchq_cnt: queued,
                        fetch_state: "stopped".to_owned(),
                        consumer_lag_stored: -1,
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
        )
    };
    Statistics {
        topics: HashMap::from([topic("units"), topic("units-retry")]),
        cgrp: Some(ConsumerGroup {
            state: "up".to_owned(),
            join_state: "steady".to_owned(),
            assignment_size: 2,
            ..Default::default()
        }),
        ..Default::default()
    }
}

mod docker {
    //! The feed against a real broker, for what the MockCluster cannot
    //! show: a rebalance held open, which the mock refuses every commit
    //! during, and a compacted attempt topic, which the mock never cleans.

    use super::super::attempt::{self, Follower};
    use super::super::config::Trusted;
    use super::super::gate::{Gate, REQUEST_OUT_OF_REACH};
    use super::super::producer::FeedProducerHooks;
    use super::super::refetch::Refetch;
    use super::super::{Core, Gating};
    use super::cluster::{
        acknowledge_first, admission, committed, drive, owns, parts_for, section,
    };
    use super::feed_producer;
    use super::tp;
    use crate::feed::FeedRole;
    use crate::feed::KafkaFeed;
    use crate::testutil::raw::{Raw as _, raw_config};
    use crate::testutil::topics::{ATTEMPT, WORK, feed_topics};
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::message::Message;
    use rdkafka::producer::{BaseRecord, Producer};
    use rdkafka::{Offset, TopicPartitionList};
    use spate_core::clock::{Clock as _, SyncClock, SystemClock};
    use spate_core::feed::Unit;
    use spate_test::{HANG, wait_until};
    use spate_test_support::{
        Broker, KafkaBroker, SingleBroker, create_topics, producer, send, transactional_producer,
    };
    use std::num::NonZeroU32;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    /// Units on the work topic, fewer than the buffer holds.
    const UNITS: usize = 5;

    /// Pins that a revocation commits before it unassigns. Worker A buffers
    /// and acknowledges every unit and runs no periodic commit; worker B
    /// joins, and once A has served the revocation the group has committed
    /// past every unit A acknowledged.
    #[test]
    #[ignore = "requires Docker"]
    fn a_revocation_commits_before_it_unassigns() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        create_topics(&brokers, &feed_topics(), HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for i in 0..UNITS {
            let id = format!("u{i}");
            let record = BaseRecord::to(WORK).key(id.as_bytes()).payload(b"body");
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let group = spate_test::unique_name("revoke-order");

        let (config, core, feed_producer, mut a) = parts_for(&brokers, &group);
        let admission = admission(&config, &core, &feed_producer, Duration::from_millis(10));
        drive(&mut a, "A buffers every unit", |d| {
            d.core.lock().ready.len() == UNITS
        });
        for _ in 0..UNITS {
            acknowledge_first(&a);
        }
        let _b = KafkaFeed::connect(
            crate::KafkaFeedConfig::from_section(&section(&group)).unwrap(),
            crate::KafkaStoreConfig::new(&brokers),
            io.handle(),
        )
        .unwrap();
        a.call_bound = HANG * 2;
        let (tx, rx) = mpsc::channel();
        let served = crate::testutil::returns_within(HANG, move || {
            drive(&mut a, "A serves the revocation", |d| owns(d) == 0);
            let _ = tx.send(a);
        });
        assert!(served, "A did not serve the revocation");
        let a = rx.recv().expect("sent");
        assert!(a.consumer.held.is_none(), "the revocation's commit is held");
        assert_eq!(
            committed(&brokers, &group),
            Some(i64::try_from(UNITS).unwrap()),
            "the revocation did not commit what A finished"
        );
        admission.stop();
    }

    /// Create the one-partition topic `name`, compacted, with segments that
    /// roll and clean within a test's time. `dirty_ratio` and `retention_ms`
    /// are its `min.cleanable.dirty.ratio` and `delete.retention.ms`.
    fn create_compacted(brokers: &str, name: &str, dirty_ratio: &str, retention_ms: &str) {
        let topic = NewTopic::new(name, 1, TopicReplication::Fixed(1))
            .set("cleanup.policy", "compact")
            .set("segment.ms", "100")
            .set("min.cleanable.dirty.ratio", dirty_ratio)
            .set("delete.retention.ms", retention_ms);
        create_topics(brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
    }

    /// Write each `(key, value)` to partition 0 of `topic`, a `None` value
    /// as a tombstone, and wait for the writes' reports.
    fn write(brokers: &str, topic: &str, records: &[(&str, Option<&[u8]>)]) {
        let producer = producer(brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for (key, value) in records {
            let mut record = BaseRecord::<str, [u8]>::to(topic).partition(0).key(*key);
            if let Some(value) = value {
                record = record.payload(*value);
            }
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
    }

    /// Run one gate pass over a unit on each attempt partition of `core`,
    /// with a bound of 10 s, and assert that it admitted every unit.
    fn gate_admits(config: &Trusted, core: &Arc<Core>) {
        let producer = config
            .base(false)
            .create::<super::write::Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(core)),
            )
            .unwrap();
        {
            let mut st = core.lock();
            st.tracker.assign([super::tp(0)]);
            let mut wanted: Vec<i32> = (0..).take(core.attempt_partitions.get() as usize).collect();
            for offset in 0.. {
                let identity = super::identity(core, offset);
                let partition = super::attempt_partition(core, &identity);
                if let Some(at) = wanted.iter().position(|&p| p == partition) {
                    wanted.remove(at);
                    let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
                    st.gating.push_back(Gating {
                        receipt,
                        unit: Unit::new(format!("u{offset}"), Vec::new()),
                        identity,
                    });
                }
                if wanted.is_empty() {
                    break;
                }
            }
        }
        Arc::new(
            Gate::new(
                Arc::clone(core),
                producer,
                attempt::test_lister(config),
                Duration::from_secs(10),
            )
            .with_request_bound(REQUEST_OUT_OF_REACH),
        )
        .run_pass();
        let st = core.lock();
        assert!(
            st.signal.latched().is_none(),
            "{:?}",
            st.signal.latched().map(|f| f.reason())
        );
        assert!(st.gating.is_empty(), "the gate held back a unit");
    }

    /// Start a follower of `topic` in a feed's group, wait up to 10 s for
    /// its ledger to reach the partition's high watermark, and check that a
    /// gate pass over the partition admits its unit.
    fn follower_catches_up(brokers: &str, topic: &str) {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
            "kafka:\n  group_id: {}\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: {topic}\n  statistics_interval: 0s\n",
            spate_test::unique_name("tail")
        ))
        .unwrap();
        let config = Trusted::from_section(&section, brokers).unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let thread = Follower::new(&config, Arc::clone(&core))
            .unwrap()
            .spawn()
            .unwrap();
        let _stop = super::StopOnDrop(Arc::clone(&core));
        let reader: BaseConsumer = raw_config()
            .set("bootstrap.servers", brokers)
            .build()
            .unwrap();
        wait_until(HANG, "the follower reaches the high watermark", || {
            reader
                .fetch_watermarks(topic, 0, Duration::from_secs(5))
                .is_ok_and(|(lwm, hwm)| attempt::lock(&core.ledger).caught_up(0, lwm, hwm))
        });
        gate_admits(&config, &core);
        crate::feed::stop(&core);
        thread.join().unwrap();
    }

    /// Pins that a gate pass admits the units of an attempt partition that
    /// holds no records, with no follower running: one partition never
    /// written, whose watermarks are both 0, and one whose records were all
    /// deleted, whose watermarks are both 3.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_pass_admits_on_an_empty_or_emptied_attempt_partition() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let topic = NewTopic::new(ATTEMPT, 2, TopicReplication::Fixed(1));
        create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for _ in 0..3 {
            let payload = attempt::encode(1);
            let record = BaseRecord::to(ATTEMPT)
                .partition(1)
                .key("x")
                .payload(&payload);
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let admin: AdminClient<DefaultClientContext> = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        let mut upto = TopicPartitionList::new();
        upto.add_partition_offset(ATTEMPT, 1, Offset::Offset(3))
            .unwrap();
        for deleted in io
            .block_on(admin.delete_records(&upto, &AdminOptions::new()))
            .unwrap()
            .elements()
        {
            deleted.error().unwrap();
        }
        wait_until(HANG, "the partitions read as empty", || {
            [(0, (0, 0)), (1, (3, 3))].into_iter().all(|(p, marks)| {
                producer
                    .client()
                    .fetch_watermarks(ATTEMPT, p, Duration::from_secs(5))
                    .is_ok_and(|read| read == marks)
            })
        });
        let config = Trusted::from_section(&section("emptied"), &brokers).unwrap();
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(2).unwrap(),
            SyncClock::system(),
        ));
        gate_admits(&config, &core);
    }

    /// Pins that a refetch job finishes as skipped the parked units below
    /// the log start a ListOffsets request reads, counts them, and lets the
    /// commit pass them: on work partition 0 with records left after them,
    /// whose parked unit the job returns, and on partition 1 with none left.
    #[test]
    #[ignore = "requires Docker"]
    fn a_refetch_job_skips_parked_units_deleted_below_the_log_start() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let topic = NewTopic::new(WORK, 2, TopicReplication::Fixed(1));
        create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for partition in 0..2 {
            for i in 0..8 {
                let key = format!("u{i}");
                let record = BaseRecord::to(WORK)
                    .partition(partition)
                    .key(&key)
                    .payload("body");
                send(&producer, record, deadline).unwrap();
            }
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let admin: AdminClient<DefaultClientContext> = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        let mut upto = TopicPartitionList::new();
        upto.add_partition_offset(WORK, 0, Offset::Offset(5))
            .unwrap();
        upto.add_partition_offset(WORK, 1, Offset::Offset(8))
            .unwrap();
        for deleted in io
            .block_on(admin.delete_records(&upto, &AdminOptions::new()))
            .unwrap()
            .elements()
        {
            deleted.error().unwrap();
        }
        let config = Trusted::from_section(&section("refetch-deleted"), &brokers).unwrap();
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(2).unwrap(),
            SyncClock::system(),
        ));
        {
            let mut st = core.lock();
            st.tracker.assign([tp(0), tp(1)]);
            for (partition, offsets) in [(0, &[2, 3, 6][..]), (1, &[2, 3][..])] {
                for &offset in offsets {
                    let receipt = st.tracker.deliver(&tp(partition), offset).unwrap();
                    st.parked.park(tp(partition), offset, receipt, 0);
                }
            }
            st.parked.mark_due(&std::collections::BTreeSet::from([0]));
        }
        let mut refetch = Refetch::new(&config, Arc::clone(&core)).unwrap();
        let rendered = spate_test::render_metrics(|| {
            core.attach_metrics(super::feed_metrics_ctx(false));
            wait_until(HANG, "every parked unit is settled", || {
                if let Some(job) = refetch.next_job() {
                    refetch.run_job(job);
                }
                core.lock().parked.is_empty()
            });
        });
        let st = core.lock();
        assert_eq!(
            st.gating
                .iter()
                .map(|g| g.unit.id.as_str())
                .collect::<Vec<_>>(),
            ["u6"]
        );
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(6));
        assert_eq!(st.tracker.commit_point(&tp(1)), Some(4));
        assert_eq!(
            super::feed_metric(&rendered, "offsets_skipped_total", &[("topic", WORK)]),
            Some(4.0)
        );
    }

    /// Pins that the gate reads an attempt partition's end past another
    /// writer's open transaction. The transaction holds offset 0 and the
    /// feed's own record sits at offset 1, so the last stable offset is 0
    /// and the log end is at least 2. With no follower running the ledger has read
    /// neither, and a gate pass puts the unit back. A gate that read the
    /// last stable offset would find the partition empty and admit it.
    /// Regression for #1765.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_pass_waits_for_a_write_behind_an_open_transaction() {
        let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
            .expect("start kafka container");
        let brokers = kafka.bootstrap();
        let topic = NewTopic::new(ATTEMPT, 1, TopicReplication::Fixed(1));
        create_topics(brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let open = transactional_producer(
            brokers,
            &spate_test::unique_name("foreign"),
            Duration::from_secs(30),
        )
        .unwrap();
        open.begin_transaction().unwrap();
        let payload = attempt::encode(1);
        let record = BaseRecord::to(ATTEMPT)
            .partition(0)
            .key("foreign/0/0")
            .payload(&payload);
        send(&open, record, SystemClock.now() + HANG).unwrap();
        open.flush(Duration::from_secs(30)).unwrap();
        write(
            brokers,
            ATTEMPT,
            &[("units/0/0", Some(&attempt::encode(1)[..]))],
        );
        let config = Trusted::from_section(&section("open"), brokers).unwrap();
        let lister = attempt::test_lister(&config);
        wait_until(HANG, "the log end is above the open transaction", || {
            lister
                .client()
                .fetch_watermarks("units-attempts", 0, Duration::from_secs(5))
                .is_ok_and(|(lwm, hwm)| lwm == 0 && hwm >= 2)
        });
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let producer = feed_producer(&config, &core);
        // Each client has read the partition once, so neither connects
        // inside the pass.
        wait_until(HANG, "the producer reads the partition", || {
            producer
                .client()
                .fetch_watermarks("units-attempts", 0, Duration::from_secs(5))
                .is_ok()
        });
        {
            let mut st = core.lock();
            st.tracker.assign([super::tp(0)]);
            let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new("u0", Vec::new()),
                identity: super::identity(&core, 0),
            });
        }
        Arc::new(
            Gate::new(Arc::clone(&core), producer, lister, Duration::from_secs(1))
                .with_step(Duration::from_millis(1)),
        )
        .run_pass();
        assert_eq!(core.lock().gating.len(), 1, "the gate admitted the unit");
        open.abort_transaction(Duration::from_secs(30)).unwrap();
    }

    /// The offset of the first record a fresh read of `topic` finds.
    fn first_offset(brokers: &str, topic: &str) -> Option<i64> {
        let group = spate_test::unique_name("first");
        let consumer =
            spate_test_support::from_start(brokers, topic, &[0], &[("group.id", &group)]).unwrap();
        (0..50).find_map(|_| match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => Some(m.offset()),
            Some(Err(_)) | None => None,
        })
    }

    fn start_broker() -> SingleBroker {
        SingleBroker::start(KafkaBroker::selected()).expect("start kafka container")
    }

    /// Pins that a follower catches up on a compacted attempt partition
    /// whose earlier records, tombstones included, the cleaner removed: the
    /// last record, in the active segment, stays readable.
    #[test]
    #[ignore = "requires Docker"]
    fn a_follower_catches_up_on_a_compacted_live_tail() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        create_compacted(&brokers, "live-tail", "0.01", "0");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            "live-tail",
            &[("a", Some(one)), ("a", None), ("b", Some(one)), ("b", None)],
        );
        // Elapsed time is the property: a write after `segment.ms` rolls the
        // segment, which leaves the records above for the cleaner.
        std::thread::sleep(Duration::from_millis(200));
        write(&brokers, "live-tail", &[("c", Some(one))]);
        wait_until(HANG, "the cleaner removes the first record", || {
            first_offset(&brokers, "live-tail").is_some_and(|o| o > 0)
        });
        follower_catches_up(&brokers, "live-tail");
    }

    /// Pins that a gate pass admits a unit on an attempt partition whose
    /// last record the broker removed while keeping its high watermark. A
    /// follower started afterwards is fetched nothing, and reaches the
    /// watermark only once the gate's fence lands past it. Only Redpanda
    /// removes that record. Regression for #1771.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_admits_past_a_tail_the_broker_removed() {
        let broker = KafkaBroker::selected();
        // Apache Kafka keeps a partition's last record, so there is nothing
        // to pin on its lane.
        if broker.broker() != Broker::Redpanda {
            return;
        }
        let kafka = SingleBroker::start(broker).expect("start kafka container");
        let brokers = kafka.bootstrap().to_owned();
        let topic = "removed-tail";
        // Redpanda sets the timer that lets a tombstone go from the retention,
        // and with 0 the timer's length is random. A log it has cleaned once
        // is cleaned again only at a dirty ratio of 0.
        create_compacted(&brokers, topic, "0", "240");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            topic,
            &[("units/0/0", Some(one)), ("units/0/0", None)],
        );
        let reader: BaseConsumer = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        // Elapsed time is the property: the cleaner removes the record on its
        // own timer, `log_compaction_interval_ms`.
        wait_until(
            HANG,
            "the broker removes the partition's last record",
            || {
                let timeout = Duration::from_secs(5);
                let Ok((start, end)) = reader.fetch_watermarks(topic, 0, timeout) else {
                    return false;
                };
                let mut from_start = TopicPartitionList::new();
                from_start
                    .add_partition_offset(topic, 0, Offset::Offset(0))
                    .unwrap();
                let first = reader
                    .offsets_for_times(from_start, timeout)
                    .ok()
                    .and_then(|tpl| tpl.find_partition(topic, 0).map(|e| e.offset()));
                start < end && first == Some(Offset::End)
            },
        );
        let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
            "kafka:\n  group_id: {}\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: {topic}\n  statistics_interval: 0s\n",
            spate_test::unique_name("removed-tail")
        ))
        .unwrap();
        let config = Trusted::from_section(&section, &brokers).unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let thread = Follower::new(&config, Arc::clone(&core))
            .unwrap()
            .spawn()
            .unwrap();
        let _stop = super::StopOnDrop(Arc::clone(&core));
        gate_admits(&config, &core);
        crate::feed::stop(&core);
        thread.join().unwrap();
    }

    /// Pins that a follower catches up on a compacted attempt partition
    /// whose last records are tombstones, after the topic sat idle for
    /// longer than `segment.ms`.
    #[test]
    #[ignore = "requires Docker"]
    fn a_follower_catches_up_when_the_tail_is_a_tombstone() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        create_compacted(&brokers, "tombstone-tail", "0.01", "0");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            "tombstone-tail",
            &[("a", Some(one)), ("b", Some(one)), ("a", None), ("b", None)],
        );
        // Elapsed time is the property: the topic sits idle past
        // `segment.ms` with no append.
        std::thread::sleep(Duration::from_secs(6));
        follower_catches_up(&brokers, "tombstone-tail");
    }
}
