//! The feed against rdkafka's in-process MockCluster, where a test reads
//! the feed's buffer and ownership directly.

mod leaders;

use super::super::attempt::{self, Follower};
use super::super::config::Trusted;
use super::super::consumer::{self, COMMIT_INTERVAL, Driver, POLL_BATCH, Wait, tpl_of};
use super::super::gate::{Gate, PassThread, REQUEST_OUT_OF_REACH};
use super::super::inflight::Tp;
use super::super::refetch::{JOB_UNITS, Refetch};
use super::super::startup::{CONNECT_BOUND, Scope};
use super::super::write::Producer;
use super::super::{Core, Gating, KafkaFeed, READY_CAPACITY};
use super::{TWO, assert_returns, feed_producer, returns_within};
use crate::client::read_position;
use crate::client::testing::mark_errors;
use crate::context::Intent;
use crate::testutil::mock::MockKafka;
use crate::testutil::raw::{Raw as _, raw_config};
use crate::testutil::wire::{self, Marker};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use rdkafka::{Offset, TopicPartitionList};
use spate_core::clock::{Clock as _, SyncClock, SystemClock, TestClock};
use spate_core::config::FeedSection;
use spate_core::feed::{Feed, FeedErrorKind, Unit};
use spate_core::task::{ThreadHandle, spawn_thread};
use spate_test::{HANG, wait_until};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

/// The gate's step in the tests that run it beside the consumer.
const STEP: Duration = Duration::from_millis(10);

const ATTEMPTS: &str = "units-attempts";

/// Units produced to each of the work topic's two partitions, more than
/// the buffer holds.
const PER_PARTITION: usize = 2 * READY_CAPACITY;

pub(super) fn section(group: &str) -> FeedSection {
    section_with(group, "")
}

/// [`section`] with `rdkafka` appended to its passthrough.
fn section_with(group: &str, rdkafka: &str) -> FeedSection {
    section_in(Duration::from_secs(6), group, rdkafka)
}

/// A group session that outlasts every wait of a test. A client whose
/// requests go unanswered for its `session.timeout.ms` gives its
/// membership up, and the commit it waits on then fails.
const LONG_SESSION: Duration = Duration::from_secs(120);

/// [`section_with`] on a group session of `session`.
fn section_in(session: Duration, group: &str, rdkafka: &str) -> FeedSection {
    serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n  rdkafka:\n    \
         session.timeout.ms: \"{}\"\n    heartbeat.interval.ms: \"2000\"\n{rdkafka}",
        session.as_millis()
    ))
    .unwrap()
}

fn connect(brokers: &str, group: &str, io: &tokio::runtime::Runtime) -> KafkaFeed {
    // The MockCluster answers no request for a topic's configuration.
    KafkaFeed::connect_with(
        crate::KafkaFeedConfig::from_section(&section(group)).unwrap(),
        crate::KafkaStoreConfig::new(brokers),
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        io.handle(),
        Scope::Existence,
        CONNECT_BOUND,
        SyncClock::system(),
    )
    .unwrap()
}

/// The work-topic partitions `feed` owns.
fn owned(feed: &KafkaFeed) -> usize {
    feed.core
        .lock()
        .tracker
        .owned()
        .filter(|tp| &*tp.topic == "units")
        .count()
}

fn buffered(feed: &KafkaFeed) -> usize {
    feed.core.lock().ready.len()
}

/// Pins that a partition paused on a full buffer is fetched again after
/// a rebalance hands it back. Worker A fills its buffer and pauses both
/// partitions; worker B joins, and A must read the partition it is then
/// given; B leaves, and A reads every unit of both partitions.
#[test]
fn a_paused_partition_resumes_after_it_is_reassigned() {
    let cluster = MockKafka::new();
    cluster.create_topic("units", 2, 1).unwrap();
    cluster.create_topic("units-retry", 1, 1).unwrap();
    cluster.create_topic("units-dead", 1, 1).unwrap();
    cluster.create_topic(ATTEMPTS, 2, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    let mut ids = BTreeSet::new();
    for p in 0..2 {
        for i in 0..PER_PARTITION {
            let id = format!("p{p}-{i}");
            producer
                .send(
                    BaseRecord::to("units")
                        .partition(p)
                        .key(id.as_bytes())
                        .payload(b"body"),
                )
                .map_err(|(e, _)| e)
                .unwrap();
            ids.insert(id);
        }
    }
    producer.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("paused");
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let a = connect(&brokers, &group, &io);
    wait_until(HANG, "A owns both partitions with a full buffer", || {
        owned(&a) == 2 && buffered(&a) >= READY_CAPACITY
    });
    let b = connect(&brokers, &group, &io);
    wait_until(HANG, "the members split the partitions", || {
        owned(&a) == 1 && owned(&b) == 1
    });
    wait_until(HANG, "A reads the partition it was given", || {
        buffered(&a) > 0
    });
    drop(b);
    wait_until(HANG, "A owns both partitions again", || owned(&a) == 2);

    let mut read = BTreeSet::new();
    wait_until(HANG, "A reads every unit", || {
        for delivery in a.receive(64).unwrap_or_default() {
            read.insert(delivery.unit.id);
            a.acknowledge(delivery.receipt).unwrap();
        }
        read == ids
    });
}

/// The first work offset whose unit's attempt record goes to attempt
/// `partition`.
fn offset_on(core: &Core, partition: i32) -> i64 {
    (0..)
        .find(|&o| super::attempt_partition(core, &super::identity(core, o)) == partition)
        .unwrap()
}

/// Put a delivery from work partition 0 at the gate for each of
/// `offsets`, its unit named `u` and the offset. The tracker must own
/// that partition.
fn gate_units(core: &Core, offsets: &[i64]) {
    let mut st = core.lock();
    for &offset in offsets {
        let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new(format!("u{offset}"), Vec::new()),
            identity: super::identity(core, offset),
        });
    }
}

/// A cluster with one partition each of the work, retry and
/// dead-letter topics, two of the attempt topic, and `n` messages keyed
/// `u0`, `u1`, … on the work topic.
fn cluster_with(n: usize) -> MockKafka {
    let keys: Vec<Vec<u8>> = (0..n).map(|i| format!("u{i}").into_bytes()).collect();
    cluster_holding(keys.iter().map(|k| Some(&k[..])))
}

/// A cluster with one partition each of the work, retry and dead-letter
/// topics and `attempts` of the attempt topic, all empty.
fn cluster_of(attempts: i32) -> MockKafka {
    let cluster = MockKafka::new();
    for topic in ["units", "units-retry", "units-dead"] {
        cluster.create_topic(topic, 1, 1).unwrap();
    }
    cluster.create_topic(ATTEMPTS, attempts, 1).unwrap();
    cluster
}

/// The topics of [`cluster_with`], with one message on the work topic
/// for each of `keys`, in order, `None` producing a message with no key.
fn cluster_holding<'k>(keys: impl IntoIterator<Item = Option<&'k [u8]>>) -> MockKafka {
    let cluster = cluster_of(2);
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .unwrap();
    for key in keys {
        let record = BaseRecord::<[u8], [u8]>::to("units").payload(b"body");
        let record = match key {
            Some(key) => record.key(key),
            None => record,
        };
        producer.send(record).map_err(|(e, _)| e).unwrap();
    }
    producer.flush(Duration::from_secs(30)).unwrap();
    cluster
}

/// The feed's parts for `group` on a two-partition attempt topic, with
/// the consumer subscribed and no thread started.
pub(super) fn parts_for(brokers: &str, group: &str) -> (Trusted, Arc<Core>, Producer, Driver) {
    parts_on(brokers, group, SyncClock::system())
}

/// [`parts_for`] with the feed's timed reads on `clock`, and a
/// [`LONG_SESSION`].
fn parts_on(
    brokers: &str,
    group: &str,
    clock: SyncClock,
) -> (Trusted, Arc<Core>, Producer, Driver) {
    let config = Trusted::from_section(&section_in(LONG_SESSION, group, ""), brokers).unwrap();
    let (core, producer, d) = super::super::parts(&config, TWO, clock).unwrap();
    (config, core, producer, d)
}

/// Run one pass of `gate`, on `core`, with its warnings going to
/// `capture`, and call `act` once `at` holds or the pass has ended.
fn pass_during(
    core: &Core,
    gate: &Arc<Gate>,
    capture: &spate_test::LogCapture,
    at: impl Fn() -> bool,
    act: impl FnOnce(),
) {
    let pass = capture.during(tracing::Level::WARN, || gate.start_pass());
    let _stop = StopOnPanic(core);
    wait_until(HANG, "the pass reaches the point to act at", || {
        at() || pass.returned_within(Duration::ZERO)
    });
    act();
    join_pass(core, pass);
}

/// Stops the feed when dropped during a panic, so a pass that a failed
/// wait left running ends unless a read holds it.
struct StopOnPanic<'a>(&'a Core);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            super::super::stop(self.0);
        }
    }
}

/// Join a pass on `core`, failing the test when it has not returned
/// within `HANG`.
fn join_pass(core: &Core, pass: PassThread) {
    let _stop = StopOnPanic(core);
    pass.join("the pass returns");
}

/// Holds a value the test drops itself, and leaves it undropped when
/// dropped during a panic: its threads may sit in a watermark read that
/// a failed wait gave up on, and its drop would join them.
struct ForgetOnPanic<T>(Option<T>);

impl<T> ForgetOnPanic<T> {
    fn new(value: T) -> Self {
        ForgetOnPanic(Some(value))
    }

    fn into_inner(mut self) -> T {
        self.0.take().expect("a value not yet taken")
    }
}

impl<T> std::ops::Deref for ForgetOnPanic<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("a value not yet taken")
    }
}

impl<T> Drop for ForgetOnPanic<T> {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(value) = self.0.take()
        {
            std::mem::forget(value);
        }
    }
}

/// Pins that [`ForgetOnPanic`] leaves its value undropped while a panic
/// unwinds: the value is a thread blocked until the test lets it go, so
/// a drop that joined it would hold the unwind.
#[test]
fn a_value_held_against_a_panic_is_not_dropped_while_unwinding() {
    let (release, held) = mpsc::channel::<()>();
    let thread = spawn_thread("spate-kafka-held", move || {
        let _ = held.recv();
    })
    .unwrap();
    let unwound = returns_within(HANG, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = ForgetOnPanic::new(thread);
            panic!("a failed wait");
        }));
    });
    drop(release);
    assert!(unwound, "the unwind joined the held thread");
}

/// Pins that [`ForgetOnPanic`] drops its value when no panic unwinds.
#[test]
fn a_value_held_against_a_panic_is_dropped_otherwise() {
    let shared = Arc::new(());
    drop(ForgetOnPanic::new(Arc::clone(&shared)));
    assert_eq!(Arc::strong_count(&shared), 1, "the value was not dropped");
}

/// The feed's follower and gate, each on its own thread as `connect`
/// starts them. Stopped and joined within [`HANG`] by
/// [`Admission::stop`], or on drop. A drop while a panic unwinds stops
/// them and waits for none.
pub(super) struct Admission {
    core: Arc<Core>,
    threads: Vec<(&'static str, ThreadHandle<()>)>,
}

/// Start the follower and the gate, the gate at `step`, beside a
/// consumer the test drives.
pub(super) fn admission(
    config: &Trusted,
    core: &Arc<Core>,
    producer: &Producer,
    step: Duration,
) -> Admission {
    let follower = Follower::new(config, Arc::clone(core))
        .unwrap()
        .spawn()
        .unwrap();
    let gate = Gate::new(
        Arc::clone(core),
        producer.clone(),
        attempt::test_lister(config),
        config.delivery_timeout,
    )
    .with_step(step)
    .spawn()
    .unwrap();
    Admission {
        core: Arc::clone(core),
        threads: vec![("follower", follower), ("gate", gate)],
    }
}

impl Admission {
    /// Stop the feed as dropping it does, and join both threads.
    pub(super) fn stop(mut self) {
        self.join();
    }

    /// Join each thread within `HANG`, failing the test naming one that
    /// has not ended. A thread still in a watermark read is left
    /// running.
    fn join(&mut self) {
        super::super::stop(&self.core);
        let deadline = SystemClock.now() + HANG;
        let (mut running, mut ended) = (Vec::new(), Vec::new());
        // Every thread is waited on before any outcome panics, so a panic
        // leaves no handle behind for an unbounded join.
        for (name, thread) in self.threads.drain(..) {
            match thread.join_by(deadline, &SystemClock) {
                Some(outcome) => ended.push(outcome),
                None => running.push(name),
            }
        }
        assert!(running.is_empty(), "the {running:?} threads did not end");
        for outcome in ended {
            outcome.expect("the thread ends");
        }
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Unwinding from a failed wait: a thread held in a read
            // would hold the test to nextest's kill, so none is waited for.
            super::super::stop(&self.core);
            for (_, thread) in self.threads.drain(..) {
                drop(thread.join_by(SystemClock.now(), &SystemClock));
            }
        } else if !self.threads.is_empty() {
            self.join();
        }
    }
}

/// Poll and serve rebalances until `done` holds.
pub(super) fn drive(d: &mut Driver, what: &str, mut done: impl FnMut(&Driver) -> bool) {
    wait_until(HANG, what, || {
        d.poll();
        d.serve_intents();
        done(d)
    });
}

/// Poll, serve rebalances and apply backpressure until the thread has
/// paused a partition.
fn drive_until_paused(d: &mut Driver, what: &str) {
    wait_until(HANG, what, || {
        d.poll();
        d.serve_intents();
        d.backpressure();
        !d.paused.is_empty()
    });
}

pub(super) fn owns(d: &Driver) -> usize {
    d.core.lock().tracker.owned().count()
}

/// Acknowledge the oldest buffered unit.
pub(super) fn acknowledge_first(d: &Driver) {
    let mut st = d.core.lock();
    let ready = st.ready.pop_front().expect("a buffered unit");
    assert!(st.tracker.acknowledge(ready.receipt));
}

/// The offset `group` has committed for the work topic's partition.
pub(super) fn committed(brokers: &str, group: &str) -> Option<i64> {
    let offsets =
        spate_test_support::committed_offsets(&in_group(brokers, group), "units", 1, HANG)
            .unwrap_or_else(|e| panic!("{e}"));
    first_committed(&offsets)
}

/// [`committed`] as one client call, for a caller whose own wait reads
/// again.
pub(super) fn committed_once(brokers: &str, group: &str) -> Result<Option<i64>, String> {
    spate_test_support::committed_offsets_once(&in_group(brokers, group), "units", 1)
        .map(|offsets| first_committed(&offsets))
}

/// Read the attempt topic's metadata through `client`, again while the
/// broker refuses, so a new client has met a broker.
fn meet_a_broker<C: rdkafka::client::ClientContext>(client: &rdkafka::client::Client<C>) {
    spate_test::wait_for_value(
        HANG,
        "a metadata read of the attempt topic",
        || {
            client
                .fetch_metadata(Some(ATTEMPTS), Duration::from_secs(10))
                .map(drop)
        },
        Result::is_ok,
    )
    .expect("the wait ends on a read");
}

/// A reader of `brokers` in `group` that joins nothing.
fn in_group(brokers: &str, group: &str) -> BaseConsumer {
    spate_test_support::consumer(brokers, &[("group.id", group)]).unwrap_or_else(|e| panic!("{e}"))
}

/// Partition 0's committed offset in `offsets`, if any.
fn first_committed(offsets: &[Offset]) -> Option<i64> {
    match offsets[0] {
        Offset::Offset(offset) => Some(offset),
        _ => None,
    }
}

/// Pins that a committed-offset read the broker refuses is read again.
/// Regression for #2140.
#[test]
fn a_committed_read_refused_once_is_read_again() {
    let cluster = MockKafka::new();
    cluster.create_topic("units", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-read");
    let member = spate_test_support::consumer(&brokers, &[("group.id", group.as_str())]).unwrap();
    let mut at = TopicPartitionList::new();
    at.add_partition_offset("units", 0, Offset::Offset(3))
        .unwrap();
    member.commit(&at, CommitMode::Sync).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    assert_eq!(committed(&brokers, &group), Some(3));
}

/// Pins that dropping the feed's consumer thread returns with an assignment
/// on its queue, and that the callback defers nothing during the close.
#[test]
fn dropping_a_driver_with_a_queued_assignment_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-queued-assign");
    let config =
        Trusted::from_section(&section_with(&group, "    debug: cgrp\n"), &brokers).unwrap();
    let (_, _producer, d) = super::super::parts(&config, TWO, SyncClock::system()).unwrap();
    crate::testutil::stop_at(&d.consumer, crate::testutil::ASSIGN_STOP);
    let context = Arc::clone(d.consumer.context());
    assert_returns(cluster, HANG, "dropping the consumer thread", move || {
        drop(d)
    });
    let intents = context.intents.lock().unwrap();
    assert!(intents.is_empty(), "the close deferred: {intents:?}");
}

/// Pins that dropping the driver returns with a lost assignment's
/// revocation queued and the intent lock poisoned, as after a panic on
/// the feed thread. Regression for #1684.
#[test]
fn a_poisoned_drop_with_a_lost_revocation_queued_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("poisoned-lost-revoke");
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    queue_a_lost_revocation(&cluster, &mut d);
    let context = Arc::clone(d.consumer.context());
    let _ = std::thread::spawn(move || {
        let _held = context.intents.lock().unwrap();
        panic!("poisoning the intent lock");
    })
    .join();
    assert_returns(cluster, HANG, "dropping the driver", move || drop(d));
}

/// Pins that dropping the driver answers a lost assignment's revocation
/// it deferred. The consumer's close waits on that answer and has no
/// other source of it.
#[test]
fn dropping_a_driver_with_a_lost_revocation_queued_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-lost-revoke");
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    queue_a_lost_revocation(&cluster, &mut d);
    assert!(d.consumer.assignment_lost(), "the assignment is not lost");
    assert_returns(cluster, HANG, "dropping the driver", move || drop(d));
}

/// Leave `d` owning its partitions with a lost assignment's revocation
/// deferred on its queue and unserved.
fn queue_a_lost_revocation(cluster: &MockKafka, d: &mut Driver) {
    drive(d, "the driver owns its partitions", |d| owns(d) == 2);
    cluster.request_errors(
        RDKafkaApiKey::Heartbeat,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID],
    );
    wait_until(HANG, "a revocation queued", || {
        d.poll();
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .iter()
            .any(|i| matches!(i, Intent::Revoke(_)))
    });
}

/// Pins that a panic on the feed's thread while it holds partitions
/// stops the feed with a Fatal error naming the consumer thread, that
/// dropping the feed then returns, the unwind closing the consumer as a
/// normal stop does, and that the panic is logged once beside the stop.
#[test]
fn a_panic_on_the_feed_thread_stops_the_feed_and_its_drop_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("panic");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let context = Arc::clone(d.consumer.context());
    let mut reason = None;
    let mut dropped = false;
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        let thread = spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap();
        // A poisoned intent lock makes the thread's next look at it panic.
        let _ = std::thread::spawn(move || {
            let _held = context.intents.lock().unwrap();
            panic!("poisoning the intent lock");
        })
        .join();
        let feed = KafkaFeed {
            core,
            producer,
            thread: Some(thread),
            gate: None,
            follower: None,
            refetch: None,
            depth: None,
        };
        wait_until(HANG, "the feed stops", || match feed.receive(1) {
            Err(e) if e.kind() == FeedErrorKind::Fatal => {
                reason = Some(e.reason().to_owned());
                true
            }
            _ => false,
        });
        dropped = returns_within(HANG, move || drop(feed));
    });
    if !dropped {
        // Its clients are still connected; dropping it would wait on them.
        std::mem::forget(cluster);
    }
    assert!(dropped, "dropping the feed did not return");
    assert_eq!(
        reason.as_deref(),
        Some("the Kafka feed's consumer thread panicked")
    );
    assert_eq!(
        lines,
        [
            "ERROR spate_kafka::feed: the Kafka feed stopped \
             error=feed error (Fatal): the Kafka feed's consumer thread panicked",
            "ERROR spate_core::task: background thread panicked \
             thread=\"spate-kafka-feed\" panic=\"intent lock: PoisonError { .. }\"",
        ]
    );
}

/// Pins that stopping the feed waits for a tombstone in flight and
/// commits the offset it finishes. The broker's round trip is slowed so
/// the tombstone is confirmed hundreds of milliseconds after it is sent;
/// a stop that commits at once commits the unit's own offset.
#[test]
fn stopping_commits_what_finished() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer: producer.clone(),
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    };
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    admission.stop();
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    feed.acknowledge(delivery.receipt).unwrap();
    ends_answered(&cluster, d);
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that the consumer thread sends a write queued to be sent again
/// once it is due on the feed's clock.
#[test]
fn a_queued_write_is_sent_once_due_on_the_feed_clock() {
    use super::super::write::{Outgoing, Write};
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("resend-due");
    let clock = TestClock::frozen();
    // Ahead of real time, so a due time compared with the system clock
    // is never reached.
    clock.advance(Duration::from_secs(3600));
    let (_, core, producer, d) = parts_on(&brokers, &group, SyncClock::new(clock.clone()));
    let (confirmer, _confirmation) = spate_core::feed::confirmation();
    let unit = Unit::new("u", b"x".to_vec());
    let message = Outgoing::unit(Arc::clone(&core.topics.work), &unit, 0, None);
    let due = core.clock().now();
    core.lock()
        .resends
        .push((due, Write::Publish { message, confirmer }));
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: Some(spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap()),
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    };
    wait_until(HANG, "the queued write is sent", || {
        core.lock().resends.is_empty()
    });
    drop(feed);
}

/// Pins that the periodic commit falls due once the commit interval has
/// passed on the feed's clock since the last commit, and not before.
#[test]
fn the_periodic_commit_falls_due_on_the_feed_clock() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("commit-cadence");
    let clock = TestClock::frozen();
    // Ahead of real time, so a commit stamped on the system clock reads
    // as long past.
    clock.advance(Duration::from_secs(3600));
    let (config, core, producer, mut d) = parts_on(&brokers, &group, SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    assert!(!d.commit_if_due(), "due on a clock that has not moved");
    clock.advance(COMMIT_INTERVAL - Duration::from_nanos(1));
    assert!(!d.commit_if_due(), "due before the interval");
    assert_eq!(committed(&brokers, &group), None);
    clock.advance(Duration::from_nanos(1));
    let (cluster, mut d, due) =
        on_driver_answered(cluster, d, "the periodic commit", Driver::commit_if_due);
    assert!(due, "not due at the interval");
    assert_eq!(waits(&d), [Wait::Sent(HOUR)]);
    assert_eq!(committed(&brokers, &group), Some(1));
    assert!(!d.commit_if_due(), "due again with no time passed");
    // Stopped any earlier, the feed holds its periodic commit without
    // waiting for the group's answer.
    admission.stop();
    drop((d, cluster));
}

/// Pins that a revocation commits the offsets its partitions finished,
/// with no periodic commit run. The revocation is queued as the
/// consumer context records one: the mock refuses every commit while a
/// second member's join is in progress.
#[test]
fn a_revocation_commits_what_finished() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("revoke-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    d.call_bound = HOUR;
    acknowledge_first(&d);
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(owns(&d), 0);
    assert_eq!(committed(&brokers, &group), Some(1));
    admission.stop();
    drop((d, cluster));
}

/// Pins that a fatal rebalance error stops the feed with the error's code
/// as the source.
#[test]
fn a_fatal_rebalance_error_stops_the_feed() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lost-fatal");
    let (_config, core, _producer, mut d) = parts_for(&brokers, &group);
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Error(
            rdkafka::error::RDKafkaErrorCode::GroupAuthorizationFailed,
        ));
    d.serve_intents();
    let latched = core
        .lock()
        .signal
        .latched()
        .cloned()
        .expect("the feed stopped");
    assert_eq!(latched.kind(), FeedErrorKind::Fatal, "{latched}");
    assert_eq!(latched.reason(), "rebalance error");
    assert_eq!(
        spate_core::error::find_source::<rdkafka::error::RDKafkaErrorCode>(&latched),
        Some(&rdkafka::error::RDKafkaErrorCode::GroupAuthorizationFailed)
    );
}

/// Pins that a rebalance error resumes the partitions the thread paused:
/// once the partitions are assigned again, they are fetched.
#[test]
fn a_rebalance_error_resumes_what_was_paused() {
    let cluster = cluster_with(2 * READY_CAPACITY);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lost-paused");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive_until_paused(&mut d, "the buffer fills and the thread pauses");
    let assigned = d.consumer.assignment().unwrap();
    // The error arm of the rebalance callback, as librdkafka calls it.
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Assign(assigned));
    d.serve_intents();
    {
        let st = d.core.lock();
        assert!(st.ready.is_empty(), "the buffer was dropped");
        assert!(st.gating.is_empty(), "the gate's queue was dropped");
    }
    // Attempt writes still in flight count against the buffer until they
    // settle, so the new assignment can start paused, as the consumer
    // thread's own loop resumes it.
    wait_until(HANG, "the reassigned partitions are fetched", || {
        d.poll();
        d.serve_intents();
        d.backpressure();
        !d.core.lock().ready.is_empty()
    });
    admission.stop();
}

/// An assignment naming a partition of a topic other than the work and
/// retry topics stops the feed ahead of the assign, which would fetch that
/// topic. Regression for #2029.
#[test]
fn an_assignment_on_another_topic_is_fatal() {
    let cluster = cluster_with(0);
    cluster.create_topic("other", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let list = |entries: &[(&str, i32)]| {
        let mut tpl = TopicPartitionList::new();
        for (topic, partition) in entries {
            tpl.add_partition(topic, *partition);
        }
        tpl
    };
    // librdkafka crashes or hangs assigning a name past its 512-byte limit.
    let long = "t".repeat(600);
    let not_utf8 = TopicPartitionList::new();
    // SAFETY: `not_utf8` owns a valid list, and librdkafka copies the name.
    unsafe {
        rdkafka::bindings::rd_kafka_topic_partition_list_add(not_utf8.ptr(), c"\xff".as_ptr(), 0);
    }
    for offered in [
        list(&[("other", 0)]),
        list(&[("units", 0), ("other", 0)]),
        list(&[(&long, 0)]),
        not_utf8,
    ] {
        let group = spate_test::unique_name("another-topic");
        let (_, core, _producer, mut d) = parts_for(&brokers, &group);
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(Intent::Assign(offered));
        d.serve_intents();
        let assigned = d.consumer.assignment().unwrap();
        let Some(error) = core.lock().signal.latched().cloned() else {
            panic!("the assignment was accepted: {assigned:?}");
        };
        assert_eq!(error.kind(), FeedErrorKind::Fatal);
        assert!(
            error.reason().contains(
                "the group offered a partition of a topic other than `units` or \
                 `units-retry`"
            ),
            "{}",
            error.reason()
        );
        assert_eq!(assigned.count(), 0, "{assigned:?}");
        assert_eq!(owns(&d), 0);
    }
}

/// Pins that a thread started on a latched feed ends without committing
/// an offset finished before the latch.
#[test]
fn a_latched_feed_commits_nothing_more() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    let thread = std::thread::spawn(move || consumer::run(d));
    let (at, _) = spate_test::wait_for_value(
        HANG,
        "the thread ends or commits",
        || (committed_once(&brokers, &group), thread.is_finished()),
        |(at, finished)| matches!(at, Ok(Some(_))) || *finished,
    );
    assert!(
        !matches!(at, Ok(Some(_))),
        "the latched feed committed: {at:?}"
    );
    thread.join().unwrap();
    assert_eq!(committed(&brokers, &group), None);
    admission.stop();
}

/// Pins that a periodic commit made after a latch commits nothing.
#[test]
fn a_periodic_commit_after_a_latch_commits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched-periodic");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    d.commit_finished("periodic");
    assert_eq!(
        committed(&brokers, &group),
        None,
        "the latched feed committed"
    );
    admission.stop();
}

/// Pins that a revocation served after a latch commits nothing.
#[test]
fn a_latched_feed_commits_nothing_on_revocation() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched-revoke");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    d.serve_intents();
    assert_eq!(owns(&d), 0);
    assert_eq!(committed(&brokers, &group), None);
    admission.stop();
}

/// Pins that an offset read again while its earlier copy is still
/// buffered replaces that copy: the buffer holds the new delivery alone,
/// and acknowledging it finishes the offset.
#[test]
fn a_redelivered_offset_replaces_its_buffered_copy() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("redelivered");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let first = d.core.lock().ready[0].receipt;
    d.consumer
        .seek("units", 0, Offset::Offset(0), Duration::from_secs(10))
        .unwrap();
    drive(&mut d, "the unit is read again", |d| {
        d.core.lock().ready.iter().any(|r| r.receipt != first)
    });
    {
        let mut st = d.core.lock();
        assert_eq!(st.ready.len(), 1, "the earlier copy is still buffered");
        let again = st.ready.pop_front().unwrap();
        assert!(st.tracker.acknowledge(again.receipt));
        assert_eq!(
            super::offsets(st.tracker.take_commits()),
            vec![(super::tp(0), 1)],
            "the offset did not finish with its new copy"
        );
    }
    admission.stop();
}

/// Pins that a commit the broker refuses is made again: the refused
/// points go to the next commit, which lands them.
#[test]
fn a_commit_the_broker_refuses_is_made_again() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    d.call_bound = HOUR;
    acknowledge_first(&d);
    // A code librdkafka does not retry on its own.
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_METADATA_TOO_LARGE],
    );
    let (cluster, d, _) = on_driver_answered(cluster, d, "the refused commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(
        committed(&brokers, &group),
        None,
        "the refused commit landed"
    );
    let (cluster, d, _) = on_driver_answered(cluster, d, "the commit made again", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(1));
    admission.stop();
    drop((d, cluster));
}

/// Pins that a message read for a partition the tracker gave up is
/// dropped, and reaches neither the gate nor the buffer.
#[test]
fn a_message_for_a_partition_given_up_is_dropped() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("given-up");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    d.core.lock().tracker.unassign_all();
    wait_until(HANG, "the message is read", || {
        d.poll();
        d.consumer
            .position()
            .unwrap()
            .elements()
            .iter()
            .any(|e| e.topic() == "units" && e.offset() == Offset::Offset(1))
    });
    let st = d.core.lock();
    assert!(st.ready.is_empty());
    assert!(st.gating.is_empty());
}

/// Pins that a revocation drops the deliveries waiting at the gate, with
/// no gate running to take them.
#[test]
fn a_revocation_drops_the_units_waiting_at_the_gate() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("revoke-gating");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the unit waits at the gate", |d| {
        !d.core.lock().gating.is_empty()
    });
    d.call_bound = HOUR;
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert!(d.core.lock().gating.is_empty());
    assert_eq!(committed(&brokers, &group), Some(0), "the unit is open");
    drop((d, cluster));
}

/// Pins that units waiting at the gate count against the buffer: with
/// no gate to take them, a full gate queue pauses the partitions.
#[test]
fn a_full_gate_queue_pauses_the_partitions() {
    let cluster = cluster_with(2 * READY_CAPACITY);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gating-full");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    assert!(d.core.lock().gating.len() >= READY_CAPACITY);
}

/// Pins that keyless units waiting at the gate count against the buffer
/// as keyed ones do: with no gate to take them, a full gate queue of
/// keyless units pauses the partitions.
#[test]
fn a_full_gate_queue_of_keyless_units_pauses_the_partitions() {
    let cluster = cluster_holding(std::iter::repeat_n(None, 2 * READY_CAPACITY));
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gating-full-keyless");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    assert!(d.core.lock().gating.len() >= READY_CAPACITY);
}

/// Pins that a message with no key goes to the gate as a unit and logs
/// no dead-letter warning, while one whose key is not UTF-8 still does.
#[test]
fn a_keyless_message_logs_no_dead_letter_warning() {
    let cluster = cluster_holding([Some(&[0xff, 0xfe][..]), None]);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("keyless-warning");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        drive(&mut d, "the keyless unit reaches the gate", |d| {
            !d.core.lock().gating.is_empty()
        });
    });
    let ids: Vec<String> = d
        .core
        .lock()
        .gating
        .iter()
        .map(|g| g.unit.id.clone())
        .collect();
    assert_eq!(ids, ["units/0/1"]);
    let warned = lines.iter().filter(|l| l.contains("names no unit")).count();
    assert_eq!(warned, 1, "{lines:?}");
}

/// Pins that units whose attempt write is in flight count against the
/// buffer: with every produce answered `NOT_ENOUGH_REPLICAS`, which
/// librdkafka retries itself, the gate takes every unit and their
/// attempt writes stay unconfirmed, and the partitions stay paused. One
/// poll adds at most a batch, so the count stops short of the buffer
/// plus a batch.
#[test]
fn a_stalled_attempt_write_pauses_the_partitions() {
    let cluster = cluster_with(READY_CAPACITY * 3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stalled-attempt");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 100],
    );
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    wait_until(
        HANG,
        "the gate takes every unit read and the thread pauses",
        || {
            d.poll();
            d.serve_intents();
            d.backpressure();
            let st = d.core.lock();
            st.gating.is_empty() && st.admitting >= READY_CAPACITY && !d.paused.is_empty()
        },
    );
    d.backpressure();
    assert!(!d.paused.is_empty(), "the partitions resumed");
    let admitting = d.core.lock().admitting;
    assert!(admitting < READY_CAPACITY + POLL_BATCH, "{admitting}");
    admission.stop();
}

/// Pins that a unit reaches an idle gate at once: with a step of an
/// hour, the gate waits for a delivery only on the consumer's wake, and
/// the feed's drop wakes it to stop.
#[test]
fn a_unit_reaches_an_idle_gate_without_waiting_for_its_step() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("idle-gate");
    let (config, core, producer, d) = parts_for(&brokers, &group);
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let gate = Gate::new(
        Arc::clone(&core),
        producer.clone(),
        attempt::test_lister(&config),
        config.delivery_timeout,
    )
    .with_step(Duration::from_secs(3600))
    .spawn()
    .unwrap();
    let feed = ForgetOnPanic::new(KafkaFeed {
        core,
        producer,
        thread: Some(spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap()),
        gate: Some(gate),
        follower: Some(follower),
        refetch: None,
        depth: None,
    });
    wait_until(HANG, "the consumer owns its partitions", || {
        owned(&feed) == 1
    });
    let units: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    units
        .send(BaseRecord::to("units").key("late").payload(b"body"))
        .map_err(|(e, _)| e)
        .unwrap();
    units.flush(Duration::from_secs(30)).unwrap();
    wait_until(HANG, "the unit is buffered", || buffered(&feed) == 1);
    assert_returns(cluster, HANG, "dropping the feed", move || {
        drop(feed.into_inner());
    });
}

/// Pins that a gate pass whose follower does not catch up ends once the
/// delivery timeout has passed on the feed's clock, and not before, with
/// its unit back at the gate and its share of `admitting` given back:
/// with no follower, the gate waits on a record it never sees, in steps
/// of 10 ms.
#[test]
fn a_pass_the_follower_does_not_catch_up_on_ends_at_the_delivery_timeout() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-timeout");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(partition)
                    .key("other")
                    .payload(&super::super::attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
    }
    // A new producer's first watermark read can fail before it has met a
    // broker, which would end the pass before the timeout.
    meet_a_broker(producer.client());
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            bound,
        )
        .with_step(STEP),
    );
    let pass = gate.start_pass();
    let waits = || attempt::lock(&core.ledger).gate_waits;
    // A wait counted after an advance follows a bound check that read
    // the advanced clock only once the next wait is counted too.
    wait_until(HANG, "the gate waits twice", || waits() >= 2);
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass ended on a frozen clock"
    );
    let sample = {
        let ledger = attempt::lock(&core.ledger);
        clock.advance(bound - Duration::from_nanos(1));
        ledger.gate_waits
    };
    wait_until(HANG, "the gate checks the advanced clock", || {
        waits() >= sample + 2
    });
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass ended before its bound"
    );
    clock.advance(Duration::from_nanos(1));
    let ended = pass.returned_within(HANG);
    if !ended {
        std::mem::forget(cluster);
    }
    assert!(ended, "the pass did not end at the delivery timeout");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1);
    assert_eq!(st.admitting, 0);
    assert!(st.signal.latched().is_none());
}

/// Pins that a gate pass whose watermark read the broker refuses for
/// authorization stops the feed, naming the read.
#[test]
fn a_refused_watermark_read_in_a_pass_stops_the_feed() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-watermark");
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
    );
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
    }
    // A new producer's first watermark read can fail before it has met a
    // broker, which is retryable and would end the pass without a latch.
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let latched = core
        .lock()
        .signal
        .latched()
        .cloned()
        .expect("the feed stopped");
    assert!(
        latched
            .reason()
            .contains("reading the watermarks of `units-attempts`"),
        "{latched}"
    );
    assert!(
        spate_core::error::find_source::<rdkafka::error::KafkaError>(&latched).is_some(),
        "{latched:?}"
    );
}

/// Pins that a pass whose watermark read the broker refuses admits
/// nothing, including the units of a partition it read before the
/// refusal, whose records the ledger holds: both units stay at the gate
/// and the feed stops.
#[test]
fn a_refused_watermark_read_admits_nothing_from_its_pass() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-pass");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    records
        .send(
            BaseRecord::to(ATTEMPTS)
                .partition(0)
                .key("other")
                .payload(&super::super::attempt::encode(1)),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    attempt::lock(&core.ledger).apply(0, 0, b"other", attempt::Entry::Count(1));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[on(0), on(1)]);
    meet_a_broker(producer.client());
    // Partition 0 holds a record the ledger has read, so its read takes
    // its two requests and it is caught up; partition 1's is refused.
    let mut errors = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; 2];
    errors.extend([RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50]);
    cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let st = core.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(reason.contains("partition 1"), "{reason}");
    assert_eq!(st.gating.len(), 2, "a unit was admitted");
    assert_eq!(st.admitting, 0);
}

/// Pins that an attempt partition with no leader holds back only its own
/// units: the unit whose attempt partition answers is admitted, and the
/// unit on the leaderless partition waits at the gate. The attempt topic
/// is empty, so the pass needs no follower; the mock broker crashes when
/// a follower fetches a partition with no leader.
#[test]
fn a_leaderless_attempt_partition_holds_back_only_its_own_units() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("leaderless");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    let (on0, on1) = (on(0), on(1));
    meet_a_broker(producer.client());
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    wait_until(HANG, "partition 1 reports no leader", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 1, Duration::from_millis(500))
            .is_err()
    });
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[on0, on1]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(500))
        // A read that times out puts its unit back, and the next pass reads
        // again: nothing parks with two units at the gate.
        .with_request_bound(Duration::from_millis(500)),
    );
    // The read of partition 0 waits out its bound on this reply.
    cluster.hold_next_reply(1, RDKafkaApiKey::ListOffsets, 2 * HANG);
    // Each wait runs a pass, as the gate thread would.
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    let st = core.lock();
    assert_eq!(st.ready[0].unit.id, format!("u{on0}"));
    let waiting: Vec<_> = st.gating.iter().map(|g| g.unit.id.clone()).collect();
    assert_eq!(waiting, [format!("u{on1}")]);
    assert_eq!(st.admitting, 0);
    assert!(st.signal.latched().is_none());
}

/// A feed over work partition 0, holding [`Outage::UNITS`] units keyed
/// `u0`, `u1`, …, whose attempt partition 1 leads on broker 2, down since
/// before the feed connected. Everything else leads on broker 1.
///
/// [`Outage::with`] builds others, attempt partition `k` leading on
/// broker `k + 1`.
struct Outage {
    feed: KafkaFeed,
    cluster: MockKafka,
    brokers: String,
    group: String,
    /// The ids of the units whose attempt records go to each attempt
    /// partition.
    on: Vec<BTreeSet<String>>,
    _io: tokio::runtime::Runtime,
}

impl Outage {
    const UNITS: usize = 4 * READY_CAPACITY;

    fn new(name: &str) -> Outage {
        Outage::with(name, 2, |cluster| cluster.broker_down(2).unwrap(), |_| {})
    }

    /// The outage's cluster and units over `partitions` attempt
    /// partitions, with `before` run on the cluster in place of downing
    /// broker 2, and `config` on the feed's config.
    fn with(
        name: &str,
        partitions: i32,
        before: impl FnOnce(&MockKafka),
        config: impl FnOnce(&mut crate::KafkaFeedConfig),
    ) -> Outage {
        let cluster = MockKafka::with_brokers(partitions);
        for topic in ["units", "units-retry", "units-dead"] {
            cluster.create_topic(topic, 1, 1).unwrap();
            cluster.partition_leader(topic, 0, Some(1)).unwrap();
        }
        cluster.create_topic(ATTEMPTS, partitions, 1).unwrap();
        for partition in 0..partitions {
            cluster
                .partition_leader(ATTEMPTS, partition, Some(partition + 1))
                .unwrap();
        }
        let brokers = cluster.bootstrap_servers();
        let group = spate_test::unique_name(name);
        cluster
            .coordinator(rdkafka::mocking::MockCoordinator::Group(group.clone()), 1)
            .unwrap();
        let producer: BaseProducer = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        for i in 0..Self::UNITS {
            let key = format!("u{i}");
            producer
                .send(
                    BaseRecord::to("units")
                        .partition(0)
                        .key(key.as_bytes())
                        .payload(b"body"),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        before(&cluster);
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut feed_config = crate::KafkaFeedConfig::from_section(&section(&group)).unwrap();
        config(&mut feed_config);
        let feed = KafkaFeed::connect_with(
            feed_config,
            crate::KafkaStoreConfig::new(&brokers),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            Scope::Existence,
            CONNECT_BOUND,
            SyncClock::system(),
        )
        .unwrap();
        let mut on = vec![BTreeSet::new(); usize::try_from(partitions).unwrap()];
        for offset in 0..i64::try_from(Self::UNITS).unwrap() {
            let partition =
                super::attempt_partition(&feed.core, &super::identity(&feed.core, offset));
            on[usize::try_from(partition).unwrap()].insert(format!("u{offset}"));
        }
        Outage {
            feed,
            cluster,
            brokers,
            group,
            on,
            _io: io,
        }
    }

    /// Receive and acknowledge until every unit of `want` was read, each
    /// delivery's count recorded under its unit's id in `read`. Prints,
    /// on a hang, the units of `want` read, out of how many, and what the
    /// feed holds for the reader.
    fn read_until(
        &self,
        what: &str,
        want: &BTreeSet<String>,
        read: &mut BTreeMap<String, Vec<u32>>,
    ) {
        spate_test::wait_for_value(
            HANG,
            what,
            || {
                for delivery in self.feed.receive(64).unwrap_or_default() {
                    read.entry(delivery.unit.id)
                        .or_default()
                        .push(delivery.deliveries);
                    self.feed.acknowledge(delivery.receipt).unwrap();
                }
                (
                    want.iter().filter(|id| read.contains_key(*id)).count(),
                    want.len(),
                    self.feed.core.lock().held_for_reader(),
                )
            },
            |&(n, of, _)| n == of,
        );
    }
}

/// Units whose attempt partition answers keep reaching the reader while
/// another attempt partition cannot be read, past the buffer's 128.
/// Repro for #1258.
#[test]
fn an_unreadable_attempt_partition_leaves_the_others_reading() {
    let outage = Outage::new("unreadable-attempt");
    outage.read_until(
        "every unit on attempt partition 0 reaches the reader",
        &outage.on[0],
        &mut BTreeMap::new(),
    );
}

/// Pins that units parked for two attempt partitions return as each
/// partition does: those of the partition that returns first reach the
/// reader while the other is still down, and none is lost or counted
/// twice.
#[test]
fn parked_units_return_as_each_attempt_partition_does() {
    let outage = Outage::with(
        "parked-two-partitions",
        3,
        |cluster| {
            cluster.broker_down(2).unwrap();
            cluster.broker_down(3).unwrap();
        },
        |_| {},
    );
    let mut read = BTreeMap::new();
    outage.read_until("the units on attempt partition 0", &outage.on[0], &mut read);
    outage.cluster.broker_up(2).unwrap();
    outage.read_until("the units on attempt partition 1", &outage.on[1], &mut read);
    let early: Vec<&String> = outage.on[2]
        .iter()
        .filter(|id| read.contains_key(*id))
        .collect();
    assert!(
        early.is_empty(),
        "read with their partition down: {early:?}"
    );
    outage.cluster.broker_up(3).unwrap();
    let all: BTreeSet<String> = outage.on.iter().flatten().cloned().collect();
    outage.read_until("every unit", &all, &mut read);
    let again: Vec<_> = read.iter().filter(|(_, counts)| **counts != [1]).collect();
    assert!(again.is_empty(), "read again or counted twice: {again:?}");
}

/// Pins that attempt writes in flight when their partition's broker goes
/// down stop counting against the reader's buffer once they fail and are
/// queued to send again, so units on the other attempt partition keep
/// reaching the reader. Broker 2 holds its Produce replies until more
/// than half the buffer of writes to attempt partition 1 are in flight,
/// then goes down.
#[test]
fn attempt_writes_stuck_in_an_outage_leave_the_others_reading() {
    let outage = Outage::with(
        "stuck-attempt-writes",
        2,
        |cluster| {
            // The idempotent producer keeps up to five requests in flight
            // to a broker.
            for _ in 0..5 {
                cluster.hold_next_reply(2, RDKafkaApiKey::Produce, HANG);
            }
        },
        |config| config.delivery_timeout = Duration::from_secs(3),
    );
    let mut read = BTreeMap::new();
    wait_until(
        HANG,
        "more than half the buffer of writes are in flight",
        || {
            for delivery in outage.feed.receive(64).unwrap_or_default() {
                read.insert(delivery.unit.id, vec![delivery.deliveries]);
                outage.feed.acknowledge(delivery.receipt).unwrap();
            }
            // Writes to attempt partition 0 confirm at once, so past the
            // first buffer's worth of reads almost every write in flight is
            // to partition 1. The margin covers the rest.
            let in_flight = usize::try_from(outage.feed.producer.in_flight_count()).unwrap();
            let past_first = outage.on[0]
                .iter()
                .filter(|id| read.contains_key(*id))
                .count()
                > READY_CAPACITY * 3 / 4;
            past_first && in_flight > READY_CAPACITY / 2 + 8
        },
    );
    outage.cluster.broker_down(2).unwrap();
    outage.read_until(
        "every unit on attempt partition 0",
        &outage.on[0],
        &mut read,
    );
}

/// Pins that every unit parked while its attempt partition could not be
/// read reaches the reader once that partition returns, exactly once and
/// counted as its first delivery, that no refetch job took more than half
/// the buffer or started with the buffer full, and that the group's
/// commit then passes the last unit.
#[test]
fn parked_units_reach_the_reader_once_their_attempt_partition_returns() {
    let outage = Outage::new("parked-returns");
    let mut read = BTreeMap::new();
    outage.read_until("the units on attempt partition 0", &outage.on[0], &mut read);
    assert!(
        !outage.feed.core.lock().parked.is_empty(),
        "nothing was parked"
    );
    outage.cluster.broker_up(2).unwrap();
    let all: BTreeSet<String> = outage.on.iter().flatten().cloned().collect();
    outage.read_until("every unit", &all, &mut read);
    let again: Vec<_> = read.iter().filter(|(_, counts)| **counts != [1]).collect();
    assert!(again.is_empty(), "read again or counted twice: {again:?}");
    let st = outage.feed.core.lock();
    assert!(st.parked.is_empty());
    assert!(!st.refetch_jobs.is_empty(), "no refetch job ran");
    for &(units, held) in &st.refetch_jobs {
        assert!(units <= JOB_UNITS, "{:?}", st.refetch_jobs);
        assert!(held < READY_CAPACITY, "{:?}", st.refetch_jobs);
    }
    drop(st);
    let last = i64::try_from(Outage::UNITS).unwrap();
    wait_until(HANG, "the group commits past the last unit", || {
        committed(&outage.brokers, &outage.group) == Some(last)
    });
}

/// The first `n` work offsets whose units' attempt records go to attempt
/// `partition`.
fn offsets_on(core: &Core, partition: i32, n: usize) -> Vec<i64> {
    (0..)
        .filter(|&o| super::attempt_partition(core, &super::identity(core, o)) == partition)
        .take(n)
        .collect()
}

/// A gate over `core` whose attempt partition 1 has no leader, so every
/// read of it fails, with its pass bound at `bound`.
fn gate_over(
    cluster: &MockKafka,
    config: &Trusted,
    core: &Arc<Core>,
    bound: Duration,
) -> Arc<Gate> {
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    Arc::new(
        Gate::new(
            Arc::clone(core),
            feed_producer(config, core),
            attempt::test_lister(config),
            bound,
        )
        .with_step(Duration::from_millis(100)),
    )
}

/// The config, and a core on `clock` owning work partition 0, for a
/// gate or refetch test on `cluster`.
fn gate_parts(cluster: &MockKafka, name: &str, clock: SyncClock) -> (Trusted, Core) {
    let group = spate_test::unique_name(name);
    let config = Trusted::from_section(&section(&group), &cluster.bootstrap_servers()).unwrap();
    let core = Core::new(&config, TWO, clock);
    core.lock().tracker.assign([super::tp(0)]);
    (config, core)
}

/// Pins that the gate parks the units of an attempt partition it cannot
/// read only once they fill the reader's buffer, that a parked unit keeps
/// its offset unfinished, and that parking is logged with the partition
/// and the count.
#[test]
fn the_gate_parks_unread_units_only_once_the_buffer_is_full() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-when-full", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, READY_CAPACITY);
    gate_units(&core, &offsets[..READY_CAPACITY - 1]);
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (READY_CAPACITY - 1, 0));
    }
    gate_units(&core, &offsets[READY_CAPACITY - 1..]);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || gate.run_pass());
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (0, READY_CAPACITY));
        assert_eq!(st.held_for_reader(), 0);
        assert_eq!(st.tracker.commit_point(&super::tp(0)), Some(offsets[0]));
    }
    let parked: Vec<&String> = lines.iter().filter(|l| l.contains("parked them")).collect();
    assert_eq!(parked.len(), 1, "{lines:?}");
    for field in ["partition=1", &format!("units={READY_CAPACITY}")] {
        assert!(parked[0].contains(field), "{field} in {}", parked[0]);
    }
}

/// Pins that the buffer stays full from the moment it reaches its size
/// until it is down to half, as the consumer stays paused: units of an
/// unreadable attempt partition that hold it above half park, though
/// they are fewer than the buffer's size.
#[test]
fn the_gate_parks_while_the_buffer_has_not_drained_to_half() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-until-half", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let above_half = READY_CAPACITY / 2 + 1;
    {
        let mut st = core.lock();
        st.admitting = READY_CAPACITY;
        assert!(st.buffer_full());
        st.admitting = above_half;
        assert!(st.buffer_full(), "the buffer emptied before half");
        st.admitting = 0;
    }
    gate_units(&core, &offsets_on(&core, 1, above_half));
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!((st.gating.len(), st.parked.len()), (0, above_half));
    }
    let mut st = core.lock();
    st.admitting = READY_CAPACITY / 2;
    assert!(!st.buffer_full());
    st.admitting = READY_CAPACITY - 1;
    assert!(!st.buffer_full(), "the buffer filled before its size");
}

/// Pins that a pass over more attempt partitions than a message names
/// lists them up to the cap and puts back the units of every one: the
/// failed reads share one reason, and so do the partitions a pass at its
/// bound did not read.
#[test]
fn a_pass_names_unread_partitions_up_to_the_cap() {
    const PARTITIONS: std::num::NonZeroU32 = std::num::NonZeroU32::new(65).unwrap();
    for (bound, starts) in [
        (Duration::from_secs(3600), "reading the watermarks of"),
        (
            Duration::ZERO,
            "the pass reached its bound of 0ns before reading",
        ),
    ] {
        let cluster = cluster_of(65);
        let group = spate_test::unique_name("capped-unread");
        let config = Trusted::from_section(&section(&group), &cluster.bootstrap_servers()).unwrap();
        let core = Arc::new(Core::new(&config, PARTITIONS, SyncClock::system()));
        core.lock().tracker.assign([super::tp(0)]);
        for partition in 0..65 {
            cluster.partition_leader(ATTEMPTS, partition, None).unwrap();
        }
        let gate = gate_over(&cluster, &config, &core, bound);
        let mut offsets: Vec<i64> = (0..65).map(|p| offset_on(&core, p)).collect();
        offsets.sort_unstable();
        gate_units(&core, &offsets);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || gate.run_pass());
        let back: Vec<&String> = lines.iter().filter(|l| l.contains("tried again")).collect();
        assert_eq!(back.len(), 1, "{lines:#?}");
        assert!(back[0].contains("units=65"), "{}", back[0]);
        assert_eq!(back[0].matches(starts).count(), 1, "{}", back[0]);
        assert!(
            back[0].contains("`units-attempts` partitions 0, 1, 2, "),
            "{}",
            back[0]
        );
        assert!(back[0].contains(", 63 and 1 more"), "{}", back[0]);
        assert_eq!(core.lock().gating.len(), 65, "after a bound of {bound:?}");
    }
}

/// Pins that units the pass reached its bound before reading stay at the
/// gate with a full buffer: only a failed read parks.
#[test]
fn units_a_pass_did_not_reach_are_not_parked() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "late-not-parked", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::ZERO);
    gate_units(&core, &offsets_on(&core, 1, READY_CAPACITY));
    gate.run_pass();
    let st = core.lock();
    assert_eq!((st.gating.len(), st.parked.len()), (READY_CAPACITY, 0));
}

/// Pins that the gate parks no more than its capacity: past it, the
/// units of an unreadable attempt partition count against the buffer
/// again, so the consumer pauses as it did before parking (CWE-770).
#[test]
fn the_gate_parks_no_more_than_its_capacity() {
    const CAPACITY: usize = 100;
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "park-capacity", SyncClock::system());
    let core = Arc::new(core.with_parked_capacity(CAPACITY));
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, CAPACITY + READY_CAPACITY);
    gate_units(&core, &offsets[..READY_CAPACITY]);
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!(st.parked.len(), CAPACITY);
        assert_eq!(st.gating.len(), READY_CAPACITY - CAPACITY);
    }
    gate_units(&core, &offsets[READY_CAPACITY..]);
    gate.run_pass();
    let st = core.lock();
    assert_eq!(st.parked.len(), CAPACITY);
    assert_eq!(st.held_for_reader(), READY_CAPACITY);
}

/// Pins that a pass with parked units admits the units it can read, and
/// then reads the parked units' attempt partition: a failed read leaves
/// them waiting, and a read once the leader returns makes them due, with
/// no unit at the gate.
#[test]
fn a_pass_admits_what_it_reads_then_probes_the_parked_partition() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "probe", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    gate_units(&core, &offsets_on(&core, 1, READY_CAPACITY));
    gate.run_pass();
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    gate_units(&core, &[offset_on(&core, 0)]);
    let reads = core.gate_reads.load(Ordering::SeqCst);
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    assert!(
        core.gate_reads.load(Ordering::SeqCst) > reads + 1,
        "partition 1 was probed"
    );
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    wait_until(HANG, "the parked units are due", || {
        gate.run_pass();
        core.lock().parked.waiting().is_empty()
    });
    let st = core.lock();
    assert_eq!(st.parked.len(), READY_CAPACITY);
    assert!(st.parked.job(core.clock().now(), usize::MAX).is_some());
}

/// The step [`refetching`] gives the refetch thread.
const REFETCH_STEP: Duration = Duration::from_millis(100);

/// The refetch thread of `core`, not started, with each of `offsets` of
/// work partition 0 parked and due under a receipt of its own.
fn refetching(config: &Trusted, core: &Arc<Core>, offsets: &[i64]) -> Refetch {
    let mut st = core.lock();
    for &offset in offsets {
        let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
        let partition = super::attempt_partition(core, &super::identity(core, offset));
        st.parked.park(super::tp(0), offset, receipt, partition);
    }
    st.parked.mark_due(&BTreeSet::from([0, 1]));
    drop(st);
    Refetch::new(config, Arc::clone(core))
        .unwrap()
        .with_step(REFETCH_STEP)
}

/// Pins that a job reads its partition from its lowest due offset and
/// returns each due unit to the gate under the receipt it parked with,
/// and logs the count.
#[test]
fn a_refetch_job_returns_its_units_to_the_gate() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 5]);
    let receipts: Vec<_> = core
        .lock()
        .parked
        .job(core.clock().now(), usize::MAX)
        .unwrap()
        .due
        .into_values()
        .collect();
    let job = refetch.next_job().expect("a job");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || refetch.run_job(job));
    let st = core.lock();
    assert!(st.parked.is_empty());
    let returned: Vec<_> = st
        .gating
        .iter()
        .map(|g| (g.receipt, g.unit.id.clone(), g.identity.clone()))
        .collect();
    assert_eq!(
        returned,
        vec![
            (receipts[0], "u2".to_owned(), super::identity(&core, 2)),
            (receipts[1], "u5".to_owned(), super::identity(&core, 5)),
        ]
    );
    assert_eq!(st.refetch_jobs, vec![(2, 0)]);
    let read: Vec<&String> = lines.iter().filter(|l| l.contains("read back")).collect();
    assert_eq!(read.len(), 1, "{lines:?}");
    assert!(read[0].contains("units=2"), "{}", read[0]);
}

/// Pins that no job starts while the reader's buffer is full, and that
/// a job takes at most half the buffer of the lowest due units.
#[test]
fn a_refetch_job_waits_for_room_and_takes_half_the_buffer() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-size", SyncClock::system());
    let core = Arc::new(core);
    let offsets: Vec<i64> = (0..i64::try_from(READY_CAPACITY).unwrap()).collect();
    let mut refetch = refetching(&config, &core, &offsets);
    core.lock().admitting = READY_CAPACITY;
    assert!(
        refetch.next_job().is_none(),
        "a job started with the buffer full"
    );
    core.lock().admitting = READY_CAPACITY / 2 + 1;
    assert!(refetch.next_job().is_none(), "a job started above half");
    core.lock().admitting = READY_CAPACITY / 2;
    let job = refetch.next_job().expect("a job");
    assert_eq!(job.due.len(), JOB_UNITS);
    assert_eq!(
        job.due.keys().copied().collect::<Vec<_>>(),
        offsets[..JOB_UNITS]
    );
}

/// Pins that a job finishes as skipped the due units below the log start
/// the depth thread read, counts and logs them once, lets the commit pass
/// them, and returns the rest.
#[test]
fn a_refetch_job_skips_units_below_the_recorded_log_start() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-skip", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 3, 6]);
    core.lock().log_starts.insert(super::tp(0), 4);
    let job = refetch.next_job().expect("a job");
    let mut lines = Vec::new();
    let rendered = spate_test::render_metrics(|| {
        core.attach_metrics(super::metrics::attached(false));
        lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    });
    let st = core.lock();
    assert!(st.parked.is_empty());
    assert_eq!(
        st.gating
            .iter()
            .map(|g| g.unit.id.as_str())
            .collect::<Vec<_>>(),
        ["u6"]
    );
    assert_eq!(st.tracker.commit_point(&super::tp(0)), Some(6));
    let skipped: Vec<&String> = lines.iter().filter(|l| l.contains("deleted")).collect();
    assert_eq!(skipped.len(), 1, "{lines:?}");
    for field in ["partition=0", "units=2", "first=2", "last=3", "log_start=4"] {
        assert!(skipped[0].contains(field), "{field} in {}", skipped[0]);
    }
    assert_eq!(
        super::metrics::value(&rendered, "offsets_skipped_total", &[("topic", "units")]),
        Some(2.0)
    );
}

/// Pins that a log-start read the broker refuses finishes nothing: with
/// no log start recorded either, the job reads its units back. The
/// refusal comes slower than the thread's step, and the read waits for
/// it.
#[test]
fn a_refused_log_start_read_skips_nothing() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-refused", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION; 64],
    );
    cluster.broker_round_trip_time(1, 3 * REFETCH_STEP).unwrap();
    let job = refetch.next_job().expect("a job");
    let lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
    assert!(
        lines.iter().any(|l| {
            l.contains("failed while reading the log start of `units` partition 0")
                && l.contains("Not leader for partition")
        }),
        "the read was refused: {lines:?}"
    );
    assert!(!lines.iter().any(|l| l.contains("deleted")), "{lines:?}");
    let st = core.lock();
    assert_eq!(
        st.gating
            .iter()
            .map(|g| g.unit.id.as_str())
            .collect::<Vec<_>>(),
        ["u2"]
    );
}

/// Pins that the parked units of an attempt partition that keeps
/// receiving units fall due once it can be read: each pass reads it for
/// its own units, so the probe passes it over.
#[test]
fn parked_units_fall_due_while_their_attempt_partition_has_new_units() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "due-busy", SyncClock::system());
    let core = Arc::new(core);
    let gate = gate_over(&cluster, &config, &core, Duration::from_secs(3600));
    let offsets = offsets_on(&core, 1, READY_CAPACITY + 2000);
    gate_units(&core, &offsets[..READY_CAPACITY]);
    gate.run_pass();
    assert_eq!(core.lock().parked.waiting(), BTreeSet::from([1]));
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    let mut next = offsets[READY_CAPACITY..].iter();
    wait_until(HANG, "the parked units fall due", || {
        gate_units(&core, &[*next.next().expect("offsets left")]);
        gate.run_pass();
        core.lock().parked.waiting().is_empty()
    });
}

/// Pins that the refetch thread serves its client between jobs, so the
/// errors librdkafka queues on it are logged with no job to run.
#[test]
fn the_refetch_thread_serves_its_client_between_jobs() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-serve", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[]);
    cluster.broker_down(1).unwrap();
    let capture = spate_test::LogCapture::new();
    capture.during(tracing::Level::WARN, || {
        wait_until(HANG, "the client's error is logged", || {
            assert!(refetch.next_job().is_none());
            capture.lines().iter().any(|l| l.contains("librdkafka"))
        });
    });
}

/// Pins that a job whose partition is revoked returns nothing to the
/// gate: the revocation drops the parked units, and the revocation's
/// commit stays at the first of them (CWE-401, INV-1).
#[test]
fn a_refetch_job_for_a_revoked_partition_returns_nothing() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-revoked", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2, 5]);
    let job = refetch.next_job().expect("a job");
    let points = {
        let mut st = core.lock();
        let points = st.tracker.revoke(&[super::tp(0)]);
        st.drop_unowned();
        assert!(st.parked.is_empty(), "the revocation kept parked units");
        points
    };
    assert!(points.iter().all(|(_, p)| p.offset <= 2), "{points:?}");
    refetch.run_job(job);
    let st = core.lock();
    assert!(st.parked.is_empty());
    assert!(st.gating.is_empty());
}

/// Pins that a job that cannot read to its last unit stops at the
/// delivery timeout, leaves the unit parked and due, holds the
/// partition's next job back one commit interval, and warns once until a
/// job of that partition reads to its end.
#[test]
fn a_refetch_job_stops_at_the_delivery_timeout() {
    let cluster = cluster_with(10);
    let clock = FenceClock::frozen();
    let (config, core) = gate_parts(&cluster, "refetch-timeout", SyncClock::new(clock.clone()));
    let core = Arc::new(core);
    // A log-start read with no answer ends at the step, inside the wait
    // below. Its result decides nothing here.
    let mut refetch = refetching(&config, &core, &[100]).with_request_bound(REFETCH_STEP);
    let capture = spate_test::LogCapture::new();
    for _ in 0..2 {
        let job = core
            .lock()
            .parked
            .job(core.clock().now(), JOB_UNITS)
            .expect("a job");
        // The job reads its start, then the time before each poll. The clock
        // moves after the second read, so one poll runs before the timeout.
        clock.advance_after_reads(2, config.delivery_timeout);
        std::thread::scope(|scope| {
            let run = scope.spawn(|| {
                capture.during(tracing::Level::WARN, || refetch.run_job(job));
            });
            wait_until(HANG, "the job ends", || run.is_finished());
        });
        let now = core.clock().now();
        let st = core.lock();
        assert_eq!(st.parked.len(), 1);
        let held = now + COMMIT_INTERVAL - Duration::from_nanos(1);
        assert!(
            st.parked.job(held, JOB_UNITS).is_none(),
            "the next job is not held back"
        );
        assert!(st.parked.job(now + COMMIT_INTERVAL, JOB_UNITS).is_some());
        drop(st);
        clock.advance(COMMIT_INTERVAL);
    }
    let lines = capture.lines();
    let warned = lines
        .iter()
        .filter(|l| l.contains("did not finish"))
        .count();
    assert_eq!(warned, 1, "{lines:?}");
}

/// Pins that the refetch thread hears a stop, and a latch, during a job
/// whose bound is far off, and ends, and that the commit stays at the
/// parked unit (INV-1). The job's log-start read gets no answer and ends
/// at its bound.
#[test]
fn the_refetch_thread_ends_on_a_stop_during_a_job() {
    let mut cluster = cluster_with(10);
    for latch in [false, true] {
        let (config, core) = gate_parts(&cluster, "refetch-stop", SyncClock::system());
        let core = Arc::new(core);
        // The stop lands while the log-start read waits, so the read's
        // bound has to end before the join's wait does.
        cluster.hold_next_reply(1, RDKafkaApiKey::ListOffsets, 2 * HANG);
        let thread = refetching(&config, &core, &[100])
            .with_request_bound(REFETCH_STEP)
            .with_delivery_timeout(Duration::from_secs(3600))
            .spawn()
            .unwrap();
        wait_until(HANG, "a job starts", || {
            !core.lock().refetch_jobs.is_empty()
        });
        if latch {
            core.latch("a test latched the feed");
        } else {
            super::super::stop(&core);
        }
        cluster = assert_returns(
            cluster,
            HANG,
            &format!("the refetch thread (latch: {latch})"),
            move || thread.join().unwrap(),
        );
        let st = core.lock();
        assert_eq!(st.parked.len(), 1);
        assert_eq!(st.tracker.commit_point(&super::tp(0)), Some(100));
    }
}

/// Pins that a latched feed takes no refetch job, though units are due
/// and the buffer has room.
#[test]
fn a_latched_feed_takes_no_refetch_job() {
    let cluster = cluster_with(0);
    let (config, core) = gate_parts(&cluster, "refetch-latched", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    core.latch("a test latched the feed");
    assert!(refetch.next_job().is_none());
    assert!(core.lock().refetch_jobs.is_empty());
}

/// Pins that a job returns no unit whose receipt is no longer held,
/// though it is still parked: its partition was given up and the parked
/// set not yet cleaned.
#[test]
fn a_refetch_job_returns_no_unit_whose_receipt_was_released() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-released", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    let job = refetch.next_job().expect("a job");
    core.lock().tracker.revoke(&[super::tp(0)]);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || refetch.run_job(job));
    let st = core.lock();
    assert!(
        st.gating.is_empty(),
        "a unit came back under a released receipt"
    );
    assert!(st.parked.is_empty());
    assert!(!lines.iter().any(|l| l.contains("read back")), "{lines:?}");
}

/// Pins that a unit below the log start whose receipt is no longer held
/// is neither counted nor logged as skipped: its partition was given up,
/// and its next owner reads it.
#[test]
fn a_released_unit_below_the_log_start_is_not_counted_as_skipped() {
    let cluster = cluster_with(10);
    let (config, core) = gate_parts(&cluster, "refetch-released-skip", SyncClock::system());
    let core = Arc::new(core);
    let mut refetch = refetching(&config, &core, &[2]);
    core.lock().log_starts.insert(super::tp(0), 4);
    let job = refetch.next_job().expect("a job");
    core.lock().tracker.revoke(&[super::tp(0)]);
    let mut lines = Vec::new();
    let rendered = spate_test::render_metrics(|| {
        core.attach_metrics(super::metrics::attached(false));
        lines = spate_test::capture_logs(tracing::Level::WARN, || refetch.run_job(job));
    });
    assert!(!lines.iter().any(|l| l.contains("deleted")), "{lines:?}");
    assert_eq!(
        super::metrics::value(&rendered, "offsets_skipped_total", &[("topic", "units")])
            .unwrap_or(0.0),
        0.0
    );
    assert!(core.lock().parked.is_empty());
}

/// Pins that the gate reads an attempt partition again once its leader
/// returns. librdkafka answers a partition its metadata cache holds with
/// no leader from that cache, so the lister reads the partition as
/// unknown until the gate asks the broker for the topic's metadata again.
/// Regression for #2448.
#[test]
fn a_gate_admits_once_its_leaderless_attempt_partition_has_a_leader() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("leader-returns");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset_on(&core, 1)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(100))
        // A read that times out puts its unit back, and the next pass reads
        // again: nothing parks with one unit at the gate.
        .with_request_bound(Duration::from_millis(100)),
    );
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!(st.gating.len(), 1, "the unit left the gate");
        assert!(st.ready.is_empty());
    }
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    wait_until(HANG, "the unit is buffered once the leader returns", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
}

/// Pins that a pass which reads every watermark it needs begins no
/// metadata request: the gate asks for the attempt topic's metadata only
/// after a failed read. The count starts after a first pass on attempt
/// partition 0, whose read on a new lister can fail before the lister has
/// met a broker. The pass counted reads partition 1, which is empty, so it
/// needs no follower.
#[test]
fn a_pass_that_reads_every_watermark_begins_no_refresh() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-no-metadata");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset_on(&core, 0)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(100)),
    );
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    let refreshed = core.gate_refreshes.load(Ordering::SeqCst);
    gate_units(&core, &[offset_on(&core, 1)]);
    wait_until(HANG, "the unit on partition 1 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 2
    });
    assert_eq!(core.gate_refreshes.load(Ordering::SeqCst), refreshed);
}

/// Pins that the metadata request after a failed read is bounded by the
/// gate's step, and that the wait after it takes only what is left of
/// the step: with the broker holding its reply far past `HANG`, a pass
/// whose read fails still returns, and its refresh used the whole step.
#[test]
fn a_refresh_that_gets_no_answer_ends_within_the_step() {
    const STEP: Duration = Duration::from_millis(200);
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refresh-bound");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset_on(&core, 1)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP)
        // The read of the leaderless partition fails either way.
        .with_request_bound(STEP),
    );
    // The first pass caches the leaderless partition, so the second
    // pass's read fails from the cache and sends only the refresh.
    gate.run_pass();
    assert_eq!(core.lock().gating.len(), 1, "the unit left the gate");
    // librdkafka re-queries a leaderless partition of a topic the lister
    // knows on its own, so that query can take a hold before the refresh.
    for _ in 0..3 {
        cluster.hold_next_reply(1, RDKafkaApiKey::Metadata, 2 * HANG);
    }
    assert!(
        gate.start_pass().returned_within(HANG),
        "a refresh with no answer held the pass past its step"
    );
    // librdkafka ends the refresh at its timeout, the step, so at most
    // the clocks' rounding is left of it.
    let left = core.lock().step_left.expect("the pass waited");
    assert!(left < STEP / 2, "the wait after the refresh took {left:?}");
}

/// Pins that a pass which reads every watermark it needs admits its
/// units and returns without waiting a step: with a step of an hour, a
/// pass over one unit on a partition with a leader returns, and the unit
/// is buffered for the reader once the broker acks its attempt record
/// after the pass has returned.
#[test]
fn a_pass_that_reads_every_watermark_returns_without_waiting() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-no-rest");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let offset = offset_on(&core, 0);
    wait_until(HANG, "partition 0 reports its watermarks", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 0, Duration::from_millis(500))
            .is_ok()
    });
    // The ack lands after the pass returns, so the unit is buffered only
    // while the test's producer outlives the gate's.
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_secs(3600)),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "a pass that read every watermark waited a step"
    );
    wait_until(HANG, "the unit is buffered", || {
        core.lock().ready.len() == 1
    });
}

/// Pins that a watermark read whose low-watermark request was refused
/// does not count its partition as caught up: librdkafka reports such a
/// read as two equal watermarks, as it does an empty partition. With
/// `NOT_LEADER_FOR_PARTITION` on the first ListOffsets request and a
/// record no follower has read, the unit stays at the gate.
#[test]
fn a_refused_low_watermark_request_keeps_the_unit_at_the_gate() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lwm");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(partition)
                    .key("other")
                    .payload(&super::super::attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
    }
    meet_a_broker(producer.client());
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            bound,
        )
        .with_step(STEP),
    );
    let capture = spate_test::LogCapture::new();
    // librdkafka serves the refusal as the read's error when its reply
    // is served alone; only a pass that waits for the follower took the
    // equal watermarks the test is about.
    wait_until(HANG, "a pass waits for the follower", || {
        cluster.request_errors(
            RDKafkaApiKey::ListOffsets,
            &[
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
            ],
        );
        let waited = attempt::lock(&core.ledger).gate_waits;
        pass_during(
            &core,
            &gate,
            &capture,
            || attempt::lock(&core.ledger).gate_waits > waited,
            || clock.advance(bound),
        );
        assert_eq!(core.lock().gating.len(), 1, "admitted with an empty ledger");
        capture
            .lines()
            .iter()
            .any(|l| l.contains("did not catch up"))
    });
}

/// Pins that the requests reading equal watermarks again report their
/// own refusal: on an empty attempt partition whose watermark read
/// succeeds, a refused low-watermark request stops the feed, naming the
/// read, and the unit stays at the gate.
#[test]
fn a_refused_request_reading_equal_watermarks_again_stops_the_feed() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-reread");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
    }
    meet_a_broker(producer.client());
    let mut errors = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; 2];
    errors.extend([RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50]);
    cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let st = core.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(
        reason.contains("reading the watermarks of `units-attempts`"),
        "{reason}"
    );
    assert_eq!(st.gating.len(), 1, "the unit was admitted");
}

/// Pins that a pass which reaches its bound while reading watermarks
/// keeps what it read: with a bound of an hour on the feed's clock, passed
/// while the broker that leads attempt partition 1 holds its reply, the
/// unit on partition 0, read first, is admitted, the units on partitions
/// 1 and 2 wait at the gate, and the warning names both as not read and
/// partition 1 as the slowest read. Partition 2 holds a record, so its
/// watermarks differ and only the check before its first request keeps
/// it unread.
#[test]
fn a_pass_that_reaches_its_bound_while_reading_admits_what_it_read() {
    let cluster = MockKafka::with_brokers(2);
    for topic in ["units", "units-retry", "units-dead"] {
        cluster.create_topic(topic, 1, 1).unwrap();
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
    }
    cluster.create_topic(ATTEMPTS, 3, 1).unwrap();
    for (partition, leader) in [(0, 1), (1, 2), (2, 1)] {
        cluster
            .partition_leader(ATTEMPTS, partition, Some(leader))
            .unwrap();
    }
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    records
        .send(
            BaseRecord::to(ATTEMPTS)
                .partition(2)
                .key("other")
                .payload(&super::super::attempt::encode(1)),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    records.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("gate-bound-reads");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n"
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(
        &config,
        std::num::NonZeroU32::new(3).unwrap(),
        SyncClock::new(clock.clone()),
    ));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    let offsets = [on(0), on(1), on(2)];
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let mut sorted = offsets;
        sorted.sort_unstable();
        for offset in sorted {
            let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new(format!("u{offset}"), Vec::new()),
                identity: super::identity(&core, offset),
            });
        }
    }
    wait_until(HANG, "partitions 0 and 2 report their watermarks", || {
        [0, 2].into_iter().all(|partition| {
            producer
                .client()
                .fetch_watermarks(ATTEMPTS, partition, Duration::from_millis(500))
                .is_ok()
        })
    });
    cluster.broker_round_trip_time(2, 2 * HANG).unwrap();
    let capture = spate_test::LogCapture::new();
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            bound,
        )
        .with_step(Duration::from_secs(1)),
    );
    // Three requests read empty partition 0; the fourth is partition 1's,
    // which its broker holds until the bound has passed.
    pass_during(
        &core,
        &gate,
        &capture,
        || core.gate_reads.load(Ordering::SeqCst) == 4,
        || {
            clock.advance(bound);
            // The mock works out a reply's delay as it writes it, so this
            // lets the held reply go.
            cluster.broker_round_trip_time(2, Duration::ZERO).unwrap();
        },
    );
    let waiting: Vec<String> = core
        .lock()
        .gating
        .iter()
        .map(|g| g.unit.id.clone())
        .collect();
    let mut expected = vec![format!("u{}", offsets[1]), format!("u{}", offsets[2])];
    expected.sort_unstable();
    let mut got = waiting.clone();
    got.sort_unstable();
    assert_eq!(got, expected, "the units at the gate");
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        core.lock().ready.len() == 1
    });
    assert_eq!(core.lock().ready[0].unit.id, format!("u{}", offsets[0]));
    let warning = capture.lines().join("\n");
    assert!(
        warning.contains("`units-attempts` partitions 1, 2;")
            && warning.contains("slowest read, of partition 1, took 3600s"),
        "{warning}"
    );
    assert!(!warning.contains("did not catch up"), "{warning}");
}

/// Pins that equal watermarks are read again only before the pass's
/// bound: with a bound of an hour on the feed's clock, passed while the
/// broker holds the watermark read of empty attempt partition 0, the read
/// returns past the bound, the unit waits at the gate, and the warning
/// names partition 0 as not read.
#[test]
fn equal_watermarks_read_past_the_bound_are_not_read_again() {
    let cluster = MockKafka::with_brokers(2);
    for topic in ["units", "units-retry", "units-dead"] {
        cluster.create_topic(topic, 1, 1).unwrap();
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
    }
    cluster.create_topic(ATTEMPTS, 1, 1).unwrap();
    cluster.partition_leader(ATTEMPTS, 0, Some(2)).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-bound-reread");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n"
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(
        &config,
        std::num::NonZeroU32::MIN,
        SyncClock::new(clock.clone()),
    ));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
    }
    wait_until(HANG, "partition 0 reports its watermarks", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 0, Duration::from_millis(500))
            .is_ok()
    });
    cluster.broker_round_trip_time(2, 2 * HANG).unwrap();
    let capture = spate_test::LogCapture::new();
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            bound,
        )
        .with_step(Duration::from_secs(1)),
    );
    pass_during(
        &core,
        &gate,
        &capture,
        || core.gate_reads.load(Ordering::SeqCst) == 1,
        || {
            clock.advance(bound);
            cluster.broker_round_trip_time(2, Duration::ZERO).unwrap();
        },
    );
    assert_eq!(core.gate_reads.load(Ordering::SeqCst), 1, "read again");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1, "the unit was admitted");
    assert!(st.signal.latched().is_none());
    let warning = capture.lines().join("\n");
    assert!(
        warning.contains("`units-attempts` partition 0;"),
        "{warning}"
    );
}

/// Pins that a pass which put deliveries back for a failed watermark read
/// waits before the next pass, and that a stop ends the wait: with a
/// step of an hour, the pass is still running once its unit is back at
/// the gate, and returns once the feed stops.
#[test]
fn a_pass_after_a_failed_watermark_read_waits_a_step() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-rest");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let offset = offset_on(&core, 1);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    wait_until(HANG, "partition 1 reports no leader", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 1, Duration::from_millis(500))
            .is_err()
    });
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_secs(3600)),
    );
    let pass = gate.start_pass();
    // The unit was at the gate before the pass began, so the pass's
    // first step wait is the one after putting it back.
    let mut returned = false;
    wait_until(HANG, "the pass waits after putting the unit back", || {
        returned = pass.returned_within(Duration::ZERO);
        let st = core.lock();
        returned || (st.gating.len() == 1 && st.admitting == 0 && st.step_waits >= 1)
    });
    assert!(!returned, "the pass returned without waiting");
    super::super::stop(&core);
    assert!(pass.returned_within(HANG), "the stop did not end the wait");
}

/// Pins that the follower wakes a gate waiting for it to catch up: the
/// gate, at a step of an hour, takes a unit while no follower runs and
/// waits in its catch-up; the follower then starts, reads the record
/// already on each attempt partition, and the unit reaches the reader.
#[test]
fn a_follower_that_catches_up_wakes_the_gate() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("follower-wakes");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(partition)
                    .key("other")
                    .payload(&super::super::attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let gate = ForgetOnPanic::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(3600))
        .spawn()
        .unwrap(),
    );
    let _stop = super::StopOnDrop(Arc::clone(&core));
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
        core.gate_wake.notify_all();
    }
    wait_until(HANG, "the gate takes the unit", || {
        core.lock().admitting == 1
    });
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let feed = ForgetOnPanic::new(KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: None,
        gate: Some(gate.into_inner()),
        follower: Some(follower),
        refetch: None,
        depth: None,
    });
    wait_until(HANG, "the unit is buffered", || buffered(&feed) == 1);
    assert_eq!(core.lock().ready[0].deliveries, 1);
    assert_returns(cluster, HANG, "dropping the feed", move || {
        drop(feed.into_inner());
    });
}

/// Pins that dropping a feed returns while its gate waits for the
/// follower to catch up: with no follower and a record on each attempt
/// partition, the gate waits in its catch-up with a step of an hour.
/// The drop begins once the gate is parked on the ledger's condvar, so
/// a missing notify of it fails here. The stop flag stored outside the
/// state lock shows here only as a race; `stop` is reviewed by reading.
#[test]
fn a_dropped_feed_wakes_a_gate_waiting_for_the_follower() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-follower");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(partition)
                    .key("other")
                    .payload(&super::super::attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let gate = ForgetOnPanic::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(3600))
        .spawn()
        .unwrap(),
    );
    let _stop = super::StopOnDrop(Arc::clone(&core));
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: super::identity(&core, 0),
        });
        core.gate_wake.notify_all();
    }
    // Counted under the ledger's lock that the wait releases, so the
    // gate is parked on the ledger's condvar once this reads 1.
    wait_until(HANG, "the gate waits on the ledger", || {
        attempt::lock(&core.ledger).gate_waits == 1
    });
    let feed = KafkaFeed {
        core,
        producer,
        thread: None,
        gate: Some(gate.into_inner()),
        follower: None,
        refetch: None,
        depth: None,
    };
    assert_returns(cluster, HANG, "dropping the feed", move || drop(feed));
}

/// Pins that dropping a feed returns once its follower thread has
/// ended: the follower's share of the ledger is gone when the drop
/// returns, although its poll can take up to `POLL_TIMEOUT` to end.
#[test]
fn dropping_a_feed_joins_its_follower_thread() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-follower");
    let (config, core, producer, d) = parts_for(&brokers, &group);
    drop(d);
    // A clone held here keeps the producer's shutdown out of the drop,
    // which would otherwise give an unjoined follower time to end.
    let _producer = producer.clone();
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: None,
        gate: None,
        follower: Some(follower),
        refetch: None,
        depth: None,
    };
    assert_returns(cluster, HANG, "dropping the feed", move || drop(feed));
    assert_eq!(
        Arc::strong_count(&core.ledger),
        1,
        "the follower thread outlived the drop"
    );
}

/// Pins that acknowledging returns when librdkafka refuses the
/// tombstone at enqueue for a full queue: the refusal settles inline,
/// which takes the state lock, so the send runs with it released.
#[test]
fn acknowledging_with_a_full_producer_queue_returns() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("full-queue");
    let config = Trusted::from_section(
        &section_with(&group, "    queue.buffering.max.messages: \"1\"\n"),
        &brokers,
    )
    .unwrap();
    let (core, producer, mut d) = super::super::parts(&config, TWO, SyncClock::system()).unwrap();
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let feed = Arc::new(KafkaFeed {
        core,
        producer,
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    cluster.broker_down(1).unwrap();
    let _queued = feed.publish(Unit::new("fills-the-queue", Vec::new()));
    let acknowledging = Arc::clone(&feed);
    // A held state lock is held for good; stopping would wait on it.
    let (admission, _d, cluster) =
        assert_returns((admission, d, cluster), HANG, "acknowledging", move || {
            let _ = acknowledging.acknowledge(delivery.receipt);
        });
    assert_eq!(
        feed.core.lock().resends.len(),
        1,
        "the tombstone is retried"
    );
    cluster.broker_up(1).unwrap();
    admission.stop();
}

/// Pins that an assignment taken while the feed already holds a full
/// buffer, counting the units at the gate, those with their attempt
/// write in flight and those buffered, is paused at once, and that one
/// unit fewer is not.
#[test]
fn a_partition_assigned_while_the_feed_holds_a_full_buffer_is_paused() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    for held in [READY_CAPACITY - 1, READY_CAPACITY] {
        let group = spate_test::unique_name("assigned-full");
        let (_, core, _, mut d) = parts_for(&brokers, &group);
        drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
        {
            let mut st = core.lock();
            for offset in 0..i64::try_from(held - 2).unwrap() {
                let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u", Vec::new()),
                    identity: super::identity(&core, offset),
                });
            }
            st.admitting = 1;
            let receipt = st.tracker.deliver(&super::tp(0), 1000).unwrap();
            let ready = super::ready(&core, receipt, 1000);
            st.ready.push_back(ready);
        }
        let assigned = d.consumer.assignment().unwrap();
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(Intent::Assign(assigned));
        d.serve_intents();
        assert_eq!(
            !d.paused.is_empty(),
            held >= READY_CAPACITY,
            "{held} units held"
        );
    }
}

/// A feed over `core` and `producer`, with `thread` as its consumer
/// thread and no other thread.
fn feed_over(core: &Arc<Core>, producer: &Producer, thread: Option<ThreadHandle<()>>) -> KafkaFeed {
    KafkaFeed {
        core: Arc::clone(core),
        producer: producer.clone(),
        thread,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    }
}

/// The partitions `core`'s tracker owns.
fn owned_tps(core: &Core) -> BTreeSet<Tp> {
    core.lock().tracker.owned().cloned().collect()
}

/// Pins that once the feed stops receiving, the consumer pauses every
/// partition it owns and keeps them paused with its buffer empty, and
/// that the stop logs one line counting what it held for the reader,
/// however often it is called.
#[test]
fn a_stopping_feed_keeps_its_partitions_paused_once_its_buffer_drains() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-paused");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        feed.stop_receiving();
        feed.stop_receiving();
    });
    let stops: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("the Kafka feed stopped receiving"))
        .collect();
    assert_eq!(stops.len(), 1, "{lines:#?}");
    assert!(stops[0].contains("buffered=0"), "{lines:#?}");
    d.poll();
    d.serve_intents();
    d.backpressure();
    let owned = owned_tps(&core);
    assert_eq!(owned.len(), 2);
    assert_eq!(d.paused, owned);
}

/// Pins that a partition assigned while the feed stops receiving is
/// paused at once, after a revocation and after a rebalance error alike,
/// though both resume what the thread had paused.
#[test]
fn a_partition_assigned_while_the_feed_stops_is_paused() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-assigned");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    feed.stop_receiving();
    let assigned = d.consumer.assignment().unwrap();
    let intents = |d: &Driver, intent: Intent| {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    };
    intents(&d, Intent::Revoke(assigned.clone()));
    d.serve_intents();
    assert!(d.paused.is_empty(), "the revocation resumed nothing");
    intents(&d, Intent::Assign(assigned.clone()));
    d.serve_intents();
    assert_eq!(d.paused, owned_tps(&core), "after a revocation");
    // The error arm of the rebalance callback, as librdkafka calls it.
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.serve_intents();
    assert!(d.paused.is_empty(), "the rebalance error resumed nothing");
    intents(&d, Intent::Assign(assigned));
    d.serve_intents();
    let owned = owned_tps(&core);
    assert_eq!(owned.len(), 2);
    assert_eq!(d.paused, owned, "after a rebalance error");
}

/// How a scripted seek answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Seeks {
    /// The call fails, so every partition waits for the next seek.
    Refuse,
    /// Every partition is accepted.
    Accept,
    /// Every partition fails for good and reads from its commit.
    Fail,
    /// The partitions of this topic are refused, and the rest accepted.
    RefuseOnly(&'static str),
}

/// A seek answering as `mode` says, counting its calls.
fn scripted(
    mode: &Arc<std::sync::Mutex<Seeks>>,
    calls: &Arc<AtomicUsize>,
) -> crate::epoch::SeekWith {
    let (mode, calls) = (Arc::clone(mode), Arc::clone(calls));
    Box::new(move |list, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        match *mode.lock().unwrap() {
            Seeks::Refuse => Err(rdkafka::error::KafkaError::Seek("refused".to_owned())),
            Seeks::Accept => Ok(list),
            Seeks::Fail => Ok(answered(list, |_| {
                Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION)
            })),
            Seeks::RefuseOnly(topic) => Ok(answered(list, |t| {
                (t == topic).then_some(RDKafkaRespErr::RD_KAFKA_RESP_ERR__STATE)
            })),
        }
    })
}

/// `list` with each element whose topic `error` maps to an error marked
/// with it.
fn answered(
    mut list: TopicPartitionList,
    error: impl Fn(&str) -> Option<RDKafkaRespErr>,
) -> TopicPartitionList {
    mark_errors(&mut list, |topic, _| error(topic));
    list
}

/// The retry topic's partition.
fn retry() -> Tp {
    Tp::new(&Arc::from("units-retry"), 0)
}

/// A cluster with five units on the work topic, the group's commit at 2
/// with the leader's epoch, and one message on the retry topic, which
/// has no commit and starts after a ListOffsets round trip, so the work
/// partition is fetched first unless it is paused.
fn committed_within_the_log(group: &str) -> MockKafka {
    let cluster = cluster_with(5);
    let brokers = cluster.bootstrap_servers();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    producer
        .send(BaseRecord::<[u8], [u8]>::to("units-retry").payload(b"body"))
        .unwrap();
    producer.flush(Duration::from_secs(30)).unwrap();
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(2))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    cluster
}

/// Whether `tp` has delivered anything under its assignment.
fn delivered(d: &Driver, tp: &Tp) -> bool {
    d.core.lock().tracker.commit_point(tp).is_some()
}

fn push_intent(d: &Driver, intent: Intent) {
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(intent);
}

/// The warnings about the committed-offset lookup that `d` logs while it
/// takes an assignment of `partitions`.
fn lookup_warnings(d: &mut Driver, partitions: &[(&str, i32)]) -> Vec<String> {
    let mut tpl = TopicPartitionList::new();
    for (topic, partition) in partitions {
        tpl.add_partition(topic, *partition);
    }
    push_intent(d, Intent::Assign(tpl));
    let mut lines = spate_test::capture_logs(tracing::Level::WARN, || d.serve_intents());
    lines.retain(|l| l.contains("committed offset lookup"));
    lines
}

/// A partition whose committed offset comes back with an error is named in
/// a warning, and the rest of the assignment still starts from its commit.
/// Regression for #3091.
#[test]
fn a_partition_whose_lookup_fails_is_logged() {
    let group = spate_test::unique_name("partition-lookup-error");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let sought = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seeks = Arc::clone(&sought);
    d.seek_with = Some(Box::new(move |list, _| {
        let starts = list.elements();
        let starts = starts.iter().map(|e| (e.partition(), e.offset()));
        seeks.lock().unwrap().extend(starts);
        Ok(list)
    }));
    // The topic has one partition, so the broker answers 99 with an error.
    let lines = lookup_warnings(&mut d, &[("units", 0), ("units", 99)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["lookup failed", "error=", "`units` partition 99"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
    assert_eq!(*sought.lock().unwrap(), [(0, Offset::Offset(2))]);
}

/// A committed-offset lookup the broker refuses whole is one warning
/// naming every partition of the assignment.
#[test]
fn a_lookup_refused_whole_names_every_partition() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("whole-lookup-error");
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let lines = lookup_warnings(&mut d, &[("units", 0), ("units-retry", 0)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in [
        "lookup failed",
        "error=",
        "`units` partition 0; `units-retry` partition 0",
    ] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// With no time left for the committed-offset lookup, none is made, and a
/// warning names the partitions. Regression for #3091.
#[test]
fn a_lookup_with_no_time_left_is_logged() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("no-lookup-time");
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    d.call_bound = Duration::ZERO;
    let lines = lookup_warnings(&mut d, &[("units", 0)]);
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["no time left", "`units` partition 0"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// A partition whose seek to its commit is refused stays paused while the
/// rest of the assignment is read, and a later accepted seek resumes it
/// from its commit.
#[test]
fn a_refused_seek_holds_its_partition_until_one_is_accepted() {
    let group = spate_test::unique_name("refused-seek");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the retry partition delivers", |d| {
        delivered(d, &retry())
    });
    assert!(d.validating.contains(&work()));
    assert!(
        !delivered(&d, &work()),
        "a partition waiting for its seek was read"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    d.validate();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        d.validating.contains(&work()),
        "a refused retry keeps it waiting"
    );

    *mode.lock().unwrap() = Seeks::Accept;
    d.validate();
    assert!(d.validating.is_empty());
    drive(&mut d, "the work partition delivers", |d| {
        delivered(d, &work())
    });
    assert_eq!(d.core.lock().tracker.first_read_below_start(&work()), None);
    assert_eq!(position(&d), Offset::Offset(5));
}

/// A seek refused for one partition holds that partition alone: a
/// partition with the same number on another topic is accepted, at the
/// assignment and on a retry.
#[test]
fn a_seek_refused_for_one_partition_holds_that_partition_alone() {
    for at_assignment in [true, false] {
        let group = spate_test::unique_name("one-refused");
        let cluster = committed_within_the_log(&group);
        let start: BaseConsumer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", &group)
            .build()
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("units-retry", 0, Offset::Offset(1))
            .unwrap();
        start.commit(&tpl, CommitMode::Sync).unwrap();
        let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
        let first = if at_assignment {
            Seeks::RefuseOnly("units")
        } else {
            Seeks::Refuse
        };
        let mode = Arc::new(std::sync::Mutex::new(first));
        let calls = Arc::new(AtomicUsize::new(0));
        d.seek_with = Some(scripted(&mode, &calls));
        let seen = Arc::clone(&calls);
        drive(&mut d, "the assignment's seek", move |_| {
            seen.load(Ordering::SeqCst) == 1
        });
        if !at_assignment {
            assert!(d.validating.contains(&retry()));
            *mode.lock().unwrap() = Seeks::RefuseOnly("units");
            d.validate();
        }
        assert!(
            d.validating.contains(&work()),
            "at assignment: {at_assignment}"
        );
        assert!(
            !d.validating.contains(&retry()),
            "at assignment: {at_assignment}"
        );
    }
}

/// A partition revoked, or lost to a rebalance error, while its seek is
/// refused is resumed: a pause outlives the assignment, and the next
/// assignment may not seek it.
#[test]
fn a_partition_given_up_while_its_seek_is_refused_is_resumed() {
    for lose in [false, true] {
        let group = spate_test::unique_name("given-up-seek");
        let cluster = committed_within_the_log(&group);
        let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
        let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
        let calls = Arc::new(AtomicUsize::new(0));
        d.seek_with = Some(scripted(&mode, &calls));
        drive(&mut d, "the work partition waits for its seek", |d| {
            d.validating.contains(&work())
        });
        let assigned = d.consumer.assignment().unwrap();
        if lose {
            d.consumer.context().rebalance(
                &d.consumer,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
                &mut TopicPartitionList::new(),
            );
        } else {
            push_intent(&d, Intent::Revoke(assigned.clone()));
        }
        d.serve_intents();
        assert!(d.validating.is_empty(), "lose {lose}");
        // The next assignment's seek fails for good, so nothing pauses
        // the partition again.
        *mode.lock().unwrap() = Seeks::Fail;
        push_intent(&d, Intent::Assign(assigned));
        d.serve_intents();
        assert!(d.validating.is_empty(), "lose {lose}");
        drive(&mut d, "the work partition delivers", |d| {
            delivered(d, &work())
        });
    }
}

/// A first delivery below the committed offset the assignment started at
/// is logged once, naming the partition and both offsets: here the
/// commit is above the log's end, and the partition is read from its log
/// start.
#[test]
fn a_first_delivery_below_the_commit_is_logged() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("first-below");
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(10))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        drive(&mut d, "the work partition delivers", |d| {
            delivered(d, &work())
        });
    });
    assert!(
        d.validating.is_empty(),
        "a commit above the end is not sought"
    );
    let logged: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("first record is below its committed offset"))
        .collect();
    assert_eq!(logged.len(), 1, "{lines:#?}");
    assert!(logged[0].contains(r#"topic="units""#), "{}", logged[0]);
    assert!(logged[0].contains("partition=0"), "{}", logged[0]);
    assert!(logged[0].contains("committed=10"), "{}", logged[0]);
    assert!(logged[0].contains("first=0"), "{}", logged[0]);
}

/// A partition whose seek is accepted while the feed is stopping stays
/// paused, as every partition the stop pauses.
#[test]
fn a_seek_accepted_while_stopping_leaves_the_partition_paused() {
    let group = spate_test::unique_name("accepted-stopping");
    let cluster = committed_within_the_log(&group);
    let (_, core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    core.lock().stopping = true;
    *mode.lock().unwrap() = Seeks::Accept;
    d.validate();
    assert!(d.validating.is_empty());
    assert!(d.paused.contains(&work()));
}

/// [`parts_for`] with librdkafka's `topic` debug lines on. They reach the
/// thread that polls, here the test's.
fn parts_logging_topics(brokers: &str, group: &str) -> (Arc<Core>, Producer, Driver) {
    let config =
        Trusted::from_section(&section_with(group, "    debug: topic\n"), brokers).unwrap();
    super::super::parts(&config, TWO, SyncClock::system()).unwrap()
}

/// The op versions librdkafka logged for `op` on `partition`, such as
/// `Pause units [0] (v2)`, in log order.
fn op_versions(lines: &[String], op: &str, partition: &str) -> Vec<u32> {
    let needle = format!("{op} {partition}");
    lines
        .iter()
        .filter(|l| l.contains("librdkafka") && l.contains(&needle))
        .filter_map(|l| {
            let start = l.rfind("(v")? + 2;
            let len = l[start..].find(')')?;
            l[start..start + len].parse().ok()
        })
        .collect()
}

/// Whether `partition`'s first pause is ordered before its fetch start.
fn paused_before_fetch_start(lines: &[String], partition: &str) -> bool {
    let start = op_versions(lines, "Start consuming", partition);
    let pause = op_versions(lines, "Pause", partition);
    matches!((pause.first(), start.first()), (Some(p), Some(s)) if p < s)
}

/// A feed that is stopping when it accepts an assignment pauses every
/// partition before its fetch starts, and keeps a partition paused after
/// its seek is accepted. Regression for the feed's form of #2427.
#[test]
fn a_held_assignment_pauses_every_partition_before_its_fetch_starts() {
    let group = spate_test::unique_name("held-assignment");
    let cluster = committed_within_the_log(&group);
    let (core, _producer, mut d) = parts_logging_topics(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    core.lock().stopping = true;
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        drive(&mut d, "the work partition is sought", |_| {
            calls.load(Ordering::SeqCst) == 1
        });
        assert!(d.validating.is_empty());
        assert!(d.paused.contains(&work()) && d.paused.contains(&retry()));
        // Held paused, the work partition is fetched no earlier than the
        // retry partition: one broker serves both, one fetch at a time.
        d.consumer.resume(&tpl_of(&[retry()])).unwrap();
        drive(
            &mut d,
            "the retry partition delivers and the queue drains",
            |d| delivered(d, &retry()) && crate::client::queued_events(&d.consumer) == 0,
        );
        assert!(!delivered(&d, &work()));
    });
    for partition in ["units [0]", "units-retry [0]"] {
        assert!(
            paused_before_fetch_start(&lines, partition),
            "{partition}: starts {:?}, pauses {:?}",
            op_versions(&lines, "Start consuming", partition),
            op_versions(&lines, "Pause", partition)
        );
    }
}

/// A feed that is not held pauses only the partition it seeks before the
/// partition's fetch starts. A pause of the retry partition, which waits
/// on its listed start, would cost it a retry.
#[test]
fn an_assignment_pauses_only_the_partitions_it_seeks() {
    let group = spate_test::unique_name("unheld-assignment");
    let cluster = committed_within_the_log(&group);
    let (_core, _producer, mut d) = parts_logging_topics(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        drive(&mut d, "both partitions deliver", |d| {
            delivered(d, &work()) && delivered(d, &retry())
        });
    });
    assert!(
        paused_before_fetch_start(&lines, "units [0]"),
        "starts {:?}, pauses {:?}",
        op_versions(&lines, "Start consuming", "units [0]"),
        op_versions(&lines, "Pause", "units [0]")
    );
    assert_eq!(
        op_versions(&lines, "Pause", "units-retry [0]"),
        Vec::<u32>::new()
    );
}

/// Backpressure that resumes the partitions it paused
/// leaves a partition waiting for its seek paused, so it reads nothing
/// from its commit unchecked.
#[test]
fn backpressure_leaves_a_partition_waiting_for_its_seek_paused() {
    let group = spate_test::unique_name("refused-backpressure");
    let cluster = committed_within_the_log(&group);
    let (_, _core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    drive(&mut d, "the retry partition delivers", |d| {
        delivered(d, &retry())
    });
    assert!(d.validating.contains(&work()));
    // Backpressure had paused the work partition as well, and the ready
    // queue has drained, so it resumes what it paused.
    d.paused.insert(work());
    d.backpressure();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .unwrap();
    producer
        .send(BaseRecord::<[u8], [u8]>::to("units-retry").payload(b"body"))
        .unwrap();
    producer.flush(Duration::from_secs(30)).unwrap();
    drive(&mut d, "the retry partition reads its second unit", |d| {
        read_position(&d.consumer, &mut tpl_of(&[retry()])).0 == Offset::Offset(2)
            || delivered(d, &work())
    });
    assert!(
        !delivered(&d, &work()),
        "a partition waiting for its seek was read"
    );
    assert!(d.validating.contains(&work()));
}

/// A partition whose seek keeps being refused is reported once, when the
/// refusals reach the threshold.
#[test]
fn a_seek_refused_again_and_again_is_reported_once() {
    let group = spate_test::unique_name("refused-report");
    let cluster = committed_within_the_log(&group);
    let clock = TestClock::frozen();
    let (_, _core, _producer, mut d) = parts_on(
        &cluster.bootstrap_servers(),
        &group,
        SyncClock::new(Arc::clone(&clock) as spate_core::clock::SharedClock),
    );
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Refuse));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    d.validating = crate::epoch::Validating::new(Duration::from_secs(3));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    let mut reports = Vec::new();
    for _ in 0..5 {
        clock.advance(Duration::from_secs(1));
        let lines = spate_test::capture_logs(tracing::Level::WARN, || d.validate());
        reports.push(
            lines
                .iter()
                .filter(|l| l.contains("keeps refusing the seek"))
                .cloned()
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    let counts: Vec<usize> = reports.iter().map(Vec::len).collect();
    assert_eq!(counts, [0, 0, 1, 0, 0], "{reports:#?}");
    let reported = &reports[2];
    assert!(reported[0].contains("partition=0"), "{}", reported[0]);
}

/// The end read and the seek of an assignment share the committed read's
/// bound: once the end read has spent it, no seek is sent and the
/// partition waits for the next one.
#[test]
fn the_seek_gets_what_the_end_read_left() {
    let group = spate_test::unique_name("seek-bound");
    let cluster = committed_within_the_log(&group);
    let clock = TestClock::frozen();
    let (_, _core, _producer, mut d) = parts_on(
        &cluster.bootstrap_servers(),
        &group,
        SyncClock::new(Arc::clone(&clock) as spate_core::clock::SharedClock),
    );
    let mode = Arc::new(std::sync::Mutex::new(Seeks::Accept));
    let calls = Arc::new(AtomicUsize::new(0));
    d.seek_with = Some(scripted(&mode, &calls));
    let bound = d.call_bound;
    d.on_call = Some(Box::new(move |wait| {
        if matches!(wait, Wait::Ends(_)) {
            clock.advance(bound);
        }
    }));
    drive(&mut d, "the work partition waits for its seek", |d| {
        d.validating.contains(&work())
    });
    assert_eq!(calls.load(Ordering::SeqCst), 0, "a seek with no time left");
    let calls_made: Vec<Wait> = waits(&d)
        .into_iter()
        .filter(|w| matches!(w, Wait::Ends(_) | Wait::Seek(_)))
        .collect();
    assert_eq!(calls_made, [Wait::Ends(bound)]);
}

/// Pins when the feed releases its per-partition statistics: a
/// revocation keeps every series, the next assignment zeroes the
/// partitions it dropped and keeps the rest, and a rebalance error zeroes
/// every one.
#[test]
fn per_partition_statistics_are_released_by_the_next_assignment() {
    use crate::testutil::meter::runtime_meter;
    use spate_core::feed::FeedMetricsCtx;
    use spate_core::metrics::MetricRole;
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stats-release");
    let mut config = Trusted::from_section(&section(&group), &brokers).unwrap();
    config.statistics_interval = Duration::from_secs(5);
    let (core, _producer, mut d) = super::super::parts(&config, TWO, SyncClock::system()).unwrap();
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let assigned = d.consumer.assignment().unwrap();
    let mut work_only = TopicPartitionList::new();
    work_only.add_partition("units", 0);
    let intents = |d: &Driver, intent: Intent| {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    };
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let prom = recorder.handle();
    let stopped = |topic: &str| {
        spate_test::metric_value(
            &prom.render(),
            "spate_kafka_feed_partition_not_fetching",
            &[("topic", topic), ("partition", "0")],
        )
    };
    metrics::with_local_recorder(&recorder, || {
        let meter = runtime_meter(MetricRole::Feed, group.clone(), "feed");
        core.attach_metrics(FeedMetricsCtx::new(Some(meter)).with_partition_detail(true));
        let owned: Vec<Tp> = owned_tps(&core).into_iter().collect();
        core.publish_consumer_stats(&super::metrics::consumer_snapshot(6), &owned);
    });
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(1.0))
    );

    intents(&d, Intent::Revoke(assigned));
    d.serve_intents();
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(1.0)),
        "a revocation releases nothing"
    );
    intents(&d, Intent::Assign(work_only));
    d.serve_intents();
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(0.0)),
        "the assignment releases what it dropped"
    );
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.serve_intents();
    assert_eq!(
        stopped("units"),
        Some(0.0),
        "a rebalance error releases all"
    );
}

/// Pins that the consumer loop's drain names the partitions the feed
/// holds, so each renders its own per-partition series.
#[test]
fn the_consumer_drain_publishes_the_partitions_it_holds() {
    use crate::testutil::meter::runtime_meter;
    use spate_core::feed::FeedMetricsCtx;
    use spate_core::metrics::MetricRole;
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stats-drain");
    let mut config = Trusted::from_section(&section(&group), &brokers).unwrap();
    // Long enough that librdkafka's own snapshot never replaces the one
    // the test places.
    config.statistics_interval = Duration::from_secs(3600);
    let (core, _producer, mut d) = super::super::parts(&config, TWO, SyncClock::system()).unwrap();
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let prom = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let meter = runtime_meter(MetricRole::Feed, group.clone(), "feed");
        core.attach_metrics(FeedMetricsCtx::new(Some(meter)).with_partition_detail(true));
        *d.consumer.context().stats.lock().unwrap() =
            Some(Box::new(super::metrics::consumer_snapshot(6)));
        d.publish_stats();
    });
    let rendered = prom.render();
    for topic in ["units", "units-retry"] {
        assert_eq!(
            spate_test::metric_value(
                &rendered,
                "spate_kafka_feed_partition_not_fetching",
                &[("topic", topic), ("partition", "0")],
            ),
            Some(1.0),
            "{topic}"
        );
    }
}

/// Wait until `n` units are buffered, receive them all in the order of
/// their ids, which is their offsets' order, and stop the follower and
/// the gate. The gate buffers units in the order their attempt writes
/// are confirmed, which spreads them over two partitions.
fn received(
    d: &mut Driver,
    feed: &KafkaFeed,
    admission: Admission,
    n: usize,
) -> Vec<spate_core::feed::Delivery> {
    drive(d, "the units are buffered", |d| {
        d.core.lock().ready.len() == n
    });
    admission.stop();
    let mut deliveries = feed.receive(n).unwrap();
    assert_eq!(deliveries.len(), n);
    deliveries.sort_by(|a, b| a.unit.id.cmp(&b.unit.id));
    deliveries
}

/// Pins the close's order: it waits for the tombstone in flight,
/// commits the offset that tombstone finishes, and leaves the group
/// before it settles. The broker's round trip is slowed so the
/// tombstone is confirmed hundreds of milliseconds after it is sent; a
/// close that commits at once commits the unit's own offset. The mock
/// refuses a commit from a member that has left, so the commit landing
/// shows it came first.
#[test]
fn a_close_commits_what_finished_then_leaves() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
    assert!(returns_within(HANG, move || drop(feed)));
}

/// Pins that a handed-back unit holds its partition's commit point: the
/// close commits below it though a later unit finished.
#[test]
fn a_handed_back_unit_holds_its_partitions_commit_point() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-handed-back");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 3);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    feed.hand_back(deliveries[1].receipt).unwrap();
    feed.acknowledge(deliveries[2].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Write a commit marker to the end of the work topic's partition.
fn write_marker(brokers: &str) {
    wire::write_marker(brokers, "units", 0, Marker::Commit);
}

/// The work topic's partition.
fn work() -> Tp {
    Tp::new(&Arc::from("units"), 0)
}

/// The consumer's position on the work topic's partition.
fn position(d: &Driver) -> Offset {
    read_position(&d.consumer, &mut tpl_of(&[work()])).0
}

/// Drive `d` until its position on the work topic's partition reads
/// `offset`.
fn served_to(d: &mut Driver, offset: i64) {
    drive(d, "the position reaches the offset", |d| {
        position(d) == Offset::Offset(offset)
    });
}

/// Pins that a close commits past a marker the thread served.
/// Regression for #1728.
#[test]
fn a_close_commits_past_a_marker_it_served() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("close-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    served_to(&mut d, 2);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(2));
}

/// Pins that a stop with no close commits past a marker the thread
/// served. Regression for #1728.
#[test]
fn a_drop_commits_past_a_marker_it_served() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("drop-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    served_to(&mut d, 2);
    drop(feed);
    ends_answered(&cluster, d);
    assert_eq!(committed(&brokers, &group), Some(2));
}

/// Pins that a handed-back unit holds a marker behind it: the close
/// commits below the unit though the position is past both.
#[test]
fn a_handed_back_unit_holds_a_marker_behind_it() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("handed-back-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 3);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    feed.hand_back(deliveries[1].receipt).unwrap();
    feed.acknowledge(deliveries[2].receipt).unwrap();
    served_to(&mut d, 4);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that a latched feed reads no position into a commit: librdkafka
/// may have skipped an offset, and a position could pass the unit there.
#[test]
fn a_latched_feed_retires_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("latched-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    served_to(&mut d, 2);
    d.core.latch("a test latch");
    d.commit_finished("periodic");
    assert_eq!(committed(&brokers, &group), None);
    assert_eq!(core.lock().tracker.commit_point(&work()), Some(1));
    admission.stop();
}

/// Pins that a position does not cross a rebalance: with the first unit
/// unfinished and the position past a marker, a revocation and a new
/// assignment leave a position that commits nothing, and the units come
/// again from the commit.
#[test]
fn a_position_from_before_a_rebalance_commits_nothing() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("rebalance-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    served_to(&mut d, 3);
    d.call_bound = HOUR;
    let assigned = d.consumer.assignment().unwrap();
    for intent in [Intent::Revoke(assigned.clone()), Intent::Assign(assigned)] {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    }
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the rebalance", Driver::serve_intents);
    assert_eq!(position(&d), Offset::Invalid, "before the first poll");
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "a position from before the rebalance reached a commit"
    );
    drive(&mut d, "the units come again", |d| {
        d.core.lock().gating.len() == 2
    });
    drop((d, cluster));
}

/// Where [`finish_every_unit`] stood on its last read.
#[derive(Debug)]
struct Finishing {
    finished: usize,
    position: Offset,
    #[expect(dead_code, reason = "read through `Debug` when the wait gives up")]
    parked: usize,
}

/// Acknowledge every unit `feed` hands out while `d` polls, serves
/// rebalances and applies backpressure, until `units` have finished and
/// the position on the work topic's partition reads `end`. A wait that
/// gives up reports how many finished, the position and the units parked.
fn finish_every_unit(d: &mut Driver, feed: &KafkaFeed, units: usize, end: i64) {
    let mut finished = 0;
    spate_test::wait_for_value(
        HANG,
        "every unit finishes and the marker is served",
        || {
            for delivery in feed.receive(READY_CAPACITY).unwrap() {
                feed.acknowledge(delivery.receipt).unwrap();
                finished += 1;
            }
            d.poll();
            d.serve_intents();
            d.backpressure();
            Finishing {
                finished,
                position: position(d),
                parked: d.core.lock().parked.len(),
            }
        },
        |at| at.finished == units && at.position == Offset::Offset(end),
    );
}

/// Pins that a marker behind a partition paused by a full buffer passes
/// once the partition resumes and its units finish.
#[test]
fn a_marker_behind_a_paused_partition_passes_once_it_resumes() {
    let units = 2 * READY_CAPACITY;
    let cluster = cluster_with(units);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("paused-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive_until_paused(&mut d, "the thread pauses");
    let end = i64::try_from(units).unwrap() + 1;
    finish_every_unit(&mut d, &feed, units, end);
    admission.stop();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(end));
}

/// Pins that a gate on the tests' step waits for a watermark reply slower
/// than that step. With the buffer full, a read that failed at the step
/// would park its units, and no refetch thread runs here to bring them
/// back.
#[test]
fn a_watermark_reply_slower_than_the_step_parks_nothing() {
    let units = 2 * READY_CAPACITY;
    let cluster = cluster_with(units);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("slow-watermark");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    // Every reply from here on takes longer than the gate's step.
    cluster
        .broker_round_trip_time(1, Duration::from_millis(50))
        .unwrap();
    let admission = admission(&config, &core, &producer, STEP);
    finish_every_unit(&mut d, &feed, units, i64::try_from(units).unwrap() + 1);
    admission.stop();
}

/// Pins that a fetch error does not move the position past the offsets it
/// failed on: the commit holds until the unit is delivered, and passes the
/// marker behind it once the unit finishes.
#[test]
fn a_fetch_error_before_a_marker_passes_it_only_after_the_unit() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    // A code the fetch reply's named arms do not take.
    cluster.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_MSG],
    );
    let group = spate_test::unique_name("fetch-error-marker");
    // The empty retry partition starts through a ListOffsets round trip.
    // With a committed start the work partition is in the first Fetch,
    // which takes the error; on the retry partition alone the error is
    // lost to its first end-of-partition.
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(0))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    // The reader takes the retryable error, as `receive` would, and
    // passes over it.
    drive(
        &mut d,
        "the fetch error reaches the poll",
        |d| matches!(d.core.lock().signal.check(), Err(e) if e.kind() == FeedErrorKind::Retryable),
    );
    d.call_bound = HOUR;
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(0));
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    // Stopped any earlier, the feed holds its periodic commit without
    // waiting for the group's answer.
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "the commit passed a unit not finished"
    );
    admission.stop();
    feed.acknowledge(delivery.receipt).unwrap();
    served_to(&mut d, 2);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(2));
    drop(cluster);
}

/// Pins that a message naming no unit holds a marker behind it until its
/// dead-letter write is confirmed: the position passes both, and the
/// commit stays at the message.
#[test]
fn a_message_with_no_unit_holds_a_marker_behind_it() {
    let cluster = cluster_holding([Some(&[0xff, 0xfe][..])]);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    // Retriable, so the dead-letter write stays in flight.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 1000],
    );
    let group = spate_test::unique_name("no-unit-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    served_to(&mut d, 2);
    d.call_bound = HOUR;
    let (cluster, d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "the commit passed a write not confirmed"
    );
    drop((d, cluster));
}

/// Finish every unit waiting at the gate.
fn finish_gated(d: &Driver) {
    let mut st = d.core.lock();
    while let Some(entry) = st.gating.pop_front() {
        assert!(st.tracker.acknowledge(entry.receipt));
    }
}

/// Pins that a fetch reset holds a marker behind the units it reads
/// again: no commit passes a unit read again until it finishes, and the
/// commit then reaches the end.
#[test]
fn a_fetch_reset_holds_markers_behind_the_units_read_again() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("reset-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the units are read", |d| {
        d.core.lock().gating.len() == 2
    });
    d.call_bound = HOUR;
    finish_gated(&d);
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(2));

    // A first Fetch at the partition's end reports the end in place of an
    // error, so the second error lands on the Fetch after it.
    cluster.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_OUT_OF_RANGE; 2],
    );
    write_marker(&brokers);
    drive(&mut d, "the units come again", |d| {
        d.core.lock().gating.len() == 2
    });
    served_to(&mut d, 3);
    let (cluster, d, _) = on_driver_answered(cluster, d, "the commit read again", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(
        committed(&brokers, &group),
        Some(0),
        "the commit passed a unit read again"
    );

    finish_gated(&d);
    let (cluster, d, _) = on_driver_answered(cluster, d, "the last commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(3));
    drop((d, cluster));
}

/// Pins that closing a latched feed settles at once with the latched
/// error, and that the consumer thread then commits nothing.
#[test]
fn closing_a_latched_feed_settles_with_its_error_and_commits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-latched");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    admission.stop();
    acknowledge_first(&d);
    core.latch("a test latch");
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "a test latch");
    consumer::run(d);
    assert_eq!(committed(&brokers, &group), None);
}

/// Pins that a close reaching a consumer thread that holds nothing
/// settles `Ok` once the thread has ended, the stop waking its loop.
#[test]
fn an_idle_close_settles_ok_and_leaves() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-idle");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let thread = spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap();
    let mut feed = feed_over(&core, &producer, Some(thread));
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    wait_until(HANG, "the close settles", || {
        closing.try_outcome().is_some()
    });
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    let thread = feed.thread.take().expect("the consumer thread");
    assert!(
        returns_within(HANG, move || drop(thread)),
        "the consumer thread did not end"
    );
}

/// Pins that a close given no time rejects as Retryable when a
/// tombstone is still in flight, and commits nothing past its unit.
#[test]
fn a_close_with_no_time_left_commits_only_what_was_confirmed() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-no-time");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    // The client retries this refusal, so the tombstone stays in flight.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 1000],
    );
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(Duration::ZERO).expect("a close");
    let context = Arc::downgrade(d.consumer.context());
    ends(&cluster, d);
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable);
    assert!(
        err.reason().contains("writes still in flight"),
        "{}",
        err.reason()
    );
    // The consumer closes behind its last commit's answer, off the thread
    // that ended, so no commit lands after this.
    wait_until(HANG, "the consumer has closed", || {
        context.strong_count() == 0
    });
    assert_ne!(committed(&brokers, &group), Some(1));
}

/// Pins that a close whose last commit the broker refuses rejects as
/// Retryable naming the commit, and that the warning names the close.
#[test]
fn a_close_whose_commit_fails_rejects() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-commit-fails");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    // A code librdkafka does not retry on its own.
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_METADATA_TOO_LARGE],
    );
    let mut closing = feed.close(HOUR).expect("a close");
    let lines = ends_answered(&cluster, d);
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable);
    assert!(
        err.reason().contains("last commit failed"),
        "{}",
        err.reason()
    );
    assert!(
        lines
            .iter()
            .any(|l| l.contains("committing the feed's offsets failed")
                && l.contains("commit=\"on close\"")),
        "{lines:#?}"
    );
    assert_eq!(committed(&brokers, &group), None);
}

/// Pins that a gate pass under way when the feed stops receiving admits
/// none of what it took: the unit goes back to the gate with no attempt
/// record. The broker holds the pass's watermark read until the stop has
/// landed.
#[test]
fn a_pass_under_way_at_the_stop_admits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-mid-pass");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the unit waits at the gate", |d| {
        d.core.lock().gating.len() == 1
    });
    cluster.broker_round_trip_time(1, 2 * HANG).unwrap();
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer.clone(),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(5)),
    );
    let pass = gate.start_pass();
    wait_until(HANG, "the pass takes the unit and begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) > 0
    });
    feed.stop_receiving();
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    pass.join("the pass returns");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1, "the unit left the gate");
    assert_eq!(st.admitting, 0);
    assert!(st.ready.is_empty(), "the unit was admitted");
}

/// Pins that a close sends the tombstone a confirmed dead-letter write
/// queued, so the last commit passes the dead-lettered unit and the
/// next owner does not move a second copy.
#[test]
fn a_close_commits_past_a_unit_dead_lettered_before_it() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-dead-letter");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "attempt_cap: 1\nkafka:\n  group_id: {group}\n  \
         topic: units\n  retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n  rdkafka:\n    \
         session.timeout.ms: \"{}\"\n    heartbeat.interval.ms: \"2000\"\n",
        LONG_SESSION.as_millis()
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let (core, producer, mut d) = super::super::parts(&config, TWO, SyncClock::system()).unwrap();
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        d.core.lock().ready.len() == 1
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    // At the cap: the unit goes to the dead-letter topic, and its
    // tombstone is queued once that write is confirmed. Stopping the
    // gate and the follower first would set the stop flag, which
    // queues no tombstone.
    feed.fail(delivery.receipt, "a test failure").unwrap();
    wait_until(HANG, "the dead-letter write is confirmed", || {
        !core.lock().resends.is_empty()
    });
    admission.stop();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that a latch landing after the consumer thread has taken the
/// close rejects the close with the latched error.
#[test]
fn a_latch_during_the_close_rejects_it_with_the_latched_error() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-latch");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    // The broker holds the tombstone's answer until the feed has latched,
    // so the latch lands while the close waits for that write.
    cluster.broker_round_trip_time(1, 2 * HANG).unwrap();
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    let waits = Arc::clone(&d.waits);
    let latching = std::thread::spawn({
        let cluster = cluster.clone();
        move || {
            wait_until(HANG, "the close waits for the write in flight", || {
                let waits = waits.lock().unwrap();
                waits.iter().any(|w| matches!(w, Wait::Flush(_)))
            });
            core.latch("a test latch");
            cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
        }
    });
    ends(&cluster, d);
    latching.join().expect("the feed latched");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert_eq!(err.reason(), "a test latch");
}

/// Pins that a close settles only once the consumer is gone: the
/// confirmation's waker runs after the consumer's context is released.
#[test]
fn a_close_settles_after_the_consumer_has_left() {
    use std::future::Future as _;
    use std::sync::{Mutex, Weak};
    use std::task::{Context, Wake, Waker};

    struct Probe {
        context: Weak<crate::context::SourceContext>,
        at_settle: Mutex<Option<usize>>,
    }
    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            *self.at_settle.lock().unwrap() = Some(self.context.strong_count());
        }
    }

    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-after-leave");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let probe = Arc::new(Probe {
        context: Arc::downgrade(d.consumer.context()),
        at_settle: Mutex::new(None),
    });
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    let waker = Waker::from(Arc::clone(&probe));
    assert!(
        std::pin::Pin::new(&mut closing)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    consumer::run(d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(
        *probe.at_settle.lock().unwrap(),
        Some(0),
        "the close settled while the consumer was still held"
    );
}

use super::super::KafkaFeedPublisher;

/// A publisher on `brokers` with `rdkafka` appended to its passthrough,
/// checking only that the topics exist.
fn connect_publisher(
    brokers: &str,
    rdkafka: &str,
    io: &tokio::runtime::Runtime,
) -> KafkaFeedPublisher {
    KafkaFeedPublisher::connect_with(
        crate::KafkaFeedConfig::from_section(&section_with("publisher", rdkafka)).unwrap(),
        crate::KafkaStoreConfig::new(brokers),
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        io.handle(),
        Scope::Existence,
        CONNECT_BOUND,
    )
    .unwrap()
}

fn io() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// The outcome of `confirmation`, waiting for it under the deadline.
fn settled(
    mut confirmation: spate_core::feed::Confirmation,
) -> Result<(), spate_core::feed::FeedError> {
    let mut got = None;
    wait_until(HANG, "the publish settles", || {
        got = confirmation.try_outcome();
        got.is_some()
    });
    got.unwrap()
}

/// Pins that a publish too large for the producer is refused, and that
/// the publisher goes on publishing.
#[test]
fn a_publish_too_large_for_the_producer_is_refused() {
    let cluster = cluster_with(0);
    let io = io();
    let publisher = connect_publisher(
        &cluster.bootstrap_servers(),
        "    message.max.bytes: \"1000\"\n",
        &io,
    );
    let err = settled(publisher.publish(Unit::new("big", vec![b'x'; 2000]))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Refused, "{}", err.reason());
    settled(publisher.publish(Unit::new("small", b"body".to_vec()))).unwrap();
}

/// Pins that a publish the cluster refuses as unauthorized stops the
/// publisher, and a later publish fails Fatal without reaching the work
/// topic.
#[test]
fn a_fatal_publish_latches_the_publisher() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let io = io();
    let publisher = connect_publisher(&brokers, "", &io);
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    let err = settled(publisher.publish(Unit::new("a", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    let err = settled(publisher.publish(Unit::new("b", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    let reader = spate_test_support::consumer(&brokers, &[]).unwrap();
    assert_eq!(
        spate_test_support::high_watermark(&reader, "units", 0, HANG),
        Ok(0)
    );
}

/// Pins that dropping a publisher with a publish in flight settles that
/// publish as retryable, within the deadline.
#[test]
fn dropping_a_publisher_with_a_publish_in_flight_settles_it() {
    let cluster = cluster_with(0);
    let io = io();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 100],
    );
    let mut confirmation = publisher.publish(Unit::new("a", b"body".to_vec()));
    assert!(
        confirmation.try_outcome().is_none(),
        "settled before the drop"
    );
    assert!(
        returns_within(HANG, move || drop(publisher)),
        "the drop did not return"
    );
    let err = confirmation.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{}", err.reason());
}

/// Pins that a publisher whose idempotent producer id the cluster
/// refuses stops with the cause, and a later publish names it.
#[test]
fn a_publisher_without_write_is_fatal_with_its_cause() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED],
    );
    let io = io();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    wait_until(HANG, "the publisher latches", || publisher.core().latched());
    let err = settled(publisher.publish(Unit::new("b", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert!(
        err.reason().contains("Cluster authorization failed"),
        "{}",
        err.reason()
    );
}

/// The error a publish gets once `publisher` latched on its producer's
/// fatal error.
fn latched_reason(publisher: &KafkaFeedPublisher) -> spate_core::feed::FeedError {
    wait_until(HANG, "the publisher latches", || publisher.core().latched());
    let err = settled(publisher.publish(Unit::new("later", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    err
}

/// Pins that a retried batch the cluster answers with
/// `UNKNOWN_PRODUCER_ID`, which librdkafka makes fatal for an idempotent
/// producer, stops the publisher with the cause.
#[test]
fn a_fatal_unknown_producer_id_latches_the_publisher_with_its_cause() {
    let cluster = cluster_with(0);
    let io = io();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    settled(publisher.publish(Unit::new("warm", b"body".to_vec()))).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_PRODUCER_ID,
        ],
    );
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    let err = latched_reason(&publisher);
    assert!(
        err.reason().contains("the feed's producer stopped"),
        "{}",
        err.reason()
    );
}

/// Pins that a producer id request answered `INVALID_PRODUCER_EPOCH`,
/// which librdkafka raises as a fatal error under `Fenced`, stops the
/// publisher with the cause.
#[test]
fn a_fenced_producer_id_latches_the_publisher_with_its_cause() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH],
    );
    let io = io();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    let err = latched_reason(&publisher);
    assert!(
        err.reason().contains("the feed's producer stopped"),
        "{}",
        err.reason()
    );
}

/// A feed fenced on its join leaves nothing holding its core once the
/// drop returns, while its consumer's close goes on in the background:
/// the driver drops its producer clone ahead of the consumer, so the
/// feed's producer ends with the feed. Regression for #1697.
#[test]
fn a_fenced_feed_releases_its_core_on_drop() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::JoinGroup,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID],
    );
    let io = io();
    let feed = connect(&cluster.bootstrap_servers(), "fenced-core", &io);
    wait_until(HANG, "the feed latches", || feed.core.latched());
    let core = Arc::downgrade(&feed.core);
    drop(feed);
    wait_until(HANG, "nothing holds the core", || core.strong_count() == 0);
}

/// Pins the publisher's start line: its own message, the work topic and
/// the two values its checks read of it, and no group.
#[test]
fn a_publisher_logs_its_own_start_line() {
    let cluster = cluster_with(0);
    let io = io();
    let mut publisher = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        publisher = Some(connect_publisher(&cluster.bootstrap_servers(), "", &io));
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("the Kafka feed's publisher started")
                && l.contains("topic=units")
                && l.contains("cleanup_policy=unreported")
                && l.contains("timestamp_type=unreported")),
        "{lines:#?}"
    );
    assert!(
        !lines
            .iter()
            .any(|l| l.contains("the Kafka feed started") || l.contains("group_id")),
        "{lines:#?}"
    );
}

/// A feed's consumer thread past a marker on the work topic, so its next
/// commit moves, with `socket.timeout.ms` 1000 and a group-call bound of 2 s.
fn past_a_marker(
    group: &str,
    clock: SyncClock,
) -> (MockKafka, String, Arc<Core>, Producer, Driver) {
    served_a_marker(group, clock, |group| {
        section_with(
            group,
            "    socket.timeout.ms: \"1000\"\n    max.poll.interval.ms: \"8000\"\n",
        )
    })
}

/// A feed's consumer thread past a marker on the work topic, its feed
/// configured by the section `section` gives for the group.
fn served_a_marker(
    group: &str,
    clock: SyncClock,
    section: impl FnOnce(&str) -> FeedSection,
) -> (MockKafka, String, Arc<Core>, Producer, Driver) {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name(group);
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let (core, producer, mut d) = super::super::parts(&config, TWO, clock).unwrap();
    drive(&mut d, "the marker is served", |d| {
        position(d) == Offset::Offset(1)
    });
    (cluster, group, core, producer, d)
}

/// Answer every request after 4 s, past `socket.timeout.ms`, so a commit
/// is never answered.
fn slow(cluster: &MockKafka) {
    cluster
        .broker_round_trip_time(-1, Duration::from_secs(4))
        .unwrap();
}

/// Run `f` on `d` on a thread of its own, and hand `d` back with what `f`
/// returned. Fails naming `what` when `f` does not return.
fn on_driver<T: Send + 'static>(
    cluster: MockKafka,
    d: Driver,
    what: &str,
    f: impl FnOnce(&mut Driver) -> T + Send + 'static,
) -> (MockKafka, Driver, T) {
    let (tx, rx) = mpsc::channel();
    let cluster = assert_returns(cluster, HANG, what, move || {
        let mut d = d;
        let out = f(&mut d);
        let _ = tx.send((d, out));
    });
    let (d, out) = rx.recv().expect("handed back");
    (cluster, d, out)
}

fn waits(d: &Driver) -> Vec<Wait> {
    d.waits.lock().unwrap().clone()
}

/// Run `f` on `d` as [`on_driver`] does, and assert that the group
/// answered each commit `f` sent: each wait had more than `HANG` to run,
/// none was cut short, and none is held.
fn on_driver_answered<T: Send + 'static>(
    cluster: MockKafka,
    d: Driver,
    what: &str,
    f: impl FnOnce(&mut Driver) -> T + Send + 'static,
) -> (MockKafka, Driver, T) {
    let before = waits(&d).len();
    let (cluster, d, out) = on_driver(cluster, d, what, f);
    let waits = waits(&d);
    assert!(
        waits[before..]
            .iter()
            .all(|w| matches!(w, Wait::Sent(b) if *b > HANG)),
        "{what}: {waits:?}"
    );
    assert!(d.consumer.held.is_none(), "{what}: a commit is held");
    (cluster, d, out)
}

/// Pins that a commit the group does not answer returns, counts as failed,
/// and is held. Regression for #1772.
#[test]
fn an_unanswered_commit_returns_and_is_held() {
    let (cluster, _, _, _, d) = past_a_marker("unanswered", SyncClock::system());
    slow(&cluster);
    let (cluster, d, committed) = on_driver(cluster, d, "a commit to a slow coordinator", |d| {
        d.commit_finished("periodic")
    });
    assert!(!committed, "an unanswered commit counted as made");
    assert!(
        d.consumer.held.is_some(),
        "the unanswered commit was let go"
    );
    drop((d, cluster));
}

/// Pins that a held commit holds back the next: a periodic commit checks it
/// without waiting and sends nothing while it is unanswered.
#[test]
fn a_held_commit_holds_back_the_next() {
    let (cluster, _, _, _, d) = past_a_marker("held-holds", SyncClock::system());
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    let (cluster, d, committed) = on_driver(cluster, d, "the second commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(!committed);
    let waits = waits(&d);
    assert!(
        matches!(waits[..], [Wait::Sent(_), Wait::Held(Duration::ZERO)]),
        "{waits:?}"
    );
    drop((d, cluster));
}

/// Pins that a held commit answered once the coordinator recovers lets the
/// next commit through, so holding never stops commits for good.
#[test]
fn a_held_commit_answered_lets_the_next_through() {
    let (cluster, group, _, _, d) = past_a_marker("held-answered", SyncClock::system());
    let brokers = cluster.bootstrap_servers();
    slow(&cluster);
    let (cluster, mut d, _) = on_driver(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    cluster.broker_round_trip_time(-1, Duration::ZERO).unwrap();
    wait_until(HANG, "a commit after the held one", || {
        d.commit_finished("periodic");
        d.consumer.held.is_none()
            && waits(&d)
                .iter()
                .filter(|w| matches!(w, Wait::Sent(_)))
                .count()
                >= 2
    });
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster));
}

/// Run the consumer thread's end, `d` on a thread of its own, and return
/// the warnings it logged. Fails when it does not return.
fn ends(cluster: &MockKafka, d: Driver) -> Vec<String> {
    let (tx, rx) = mpsc::channel();
    // Its clients are still connected, and dropping it would wait on them.
    assert_returns(cluster.clone(), HANG, "the consumer thread", move || {
        let warned = spate_test::capture_logs(tracing::Level::WARN, move || consumer::run(d));
        let _ = tx.send(warned);
    });
    rx.recv().expect("sent")
}

/// Run the consumer thread's end as [`ends`] does, and assert that the
/// group answered its last commit: only an answer or the close ends the
/// commit's wait, it had more than `HANG` to run, and nothing is held.
/// Close the feed with [`HOUR`].
fn ends_answered(cluster: &MockKafka, mut d: Driver) -> Vec<String> {
    d.call_bound = HOUR;
    d.stop_settle = HOUR;
    let waits = Arc::clone(&d.waits);
    let before = waits.lock().unwrap().len();
    let warned = ends(cluster, d);
    let waits = waits.lock().unwrap();
    let commits: Vec<_> = waits[before..]
        .iter()
        .filter(|w| !matches!(w, Wait::Flush(_)))
        .collect();
    assert!(
        matches!(commits[..], [Wait::Sent(b)] if *b > HANG),
        "{waits:?}"
    );
    warned
}

/// Pins that a close whose last commit the group does not answer settles as
/// retryable, and that the consumer thread and the feed's drop return.
/// Regression for #1772.
#[test]
fn a_close_with_an_unanswered_commit_settles_and_drops() {
    let (cluster, _, core, producer, d) = past_a_marker("close-unanswered", SyncClock::system());
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    slow(&cluster);
    let warned = ends(&cluster, d);
    assert!(
        warned
            .iter()
            .any(|l| l.contains("its consumer leaves the group in the background")),
        "{warned:#?}"
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("an unanswered commit is a failed one");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    assert!(
        returns_within(HANG, move || drop(feed)),
        "the feed's drop did not return"
    );
}

/// Pins that the last commit waits only for what is left of the close: with
/// the close's time spent before the commit, the commit gets no wait.
#[test]
fn the_last_commit_waits_only_for_what_is_left_of_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("close-budget", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(11));
    slow(&cluster);
    ends(&cluster, d);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Flush(Duration::ZERO),
            Wait::Sent(Duration::ZERO),
            Wait::Leave(Duration::ZERO)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that the last commit, and the drop's wait for a consumer close
/// held by it, each take at most one group-call bound, 2 s here, however
/// long the close is given.
#[test]
fn the_last_commit_waits_at_most_the_bound() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) = past_a_marker("close-cap", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    slow(&cluster);
    ends(&cluster, d);
    let bound = Duration::from_secs(2);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Flush(Duration::from_secs(5)),
            Wait::Sent(bound),
            Wait::Leave(bound)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that a close behind a held commit waits for it until the close's
/// deadline, where a periodic commit only checks it.
#[test]
fn a_close_waits_for_the_held_commit() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("close-held", SyncClock::new(clock.clone()));
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    ends(&cluster, d);
    let bound = Duration::from_secs(2);
    assert_eq!(
        *waits.lock().unwrap(),
        [
            Wait::Sent(bound),
            Wait::Flush(Duration::from_secs(5)),
            Wait::Held(bound),
            Wait::Leave(bound)
        ]
    );
    let err = closing
        .try_outcome()
        .expect("settled")
        .expect_err("unanswered");
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{err}");
    drop(feed);
}

/// Pins that a revocation returns while a commit is held, and sends no
/// commit of its own behind it. Regression for #1772.
#[test]
fn a_revocation_behind_a_held_commit_returns_and_sends_nothing() {
    let (cluster, _, _, _, d) = past_a_marker("revoke-held", SyncClock::system());
    slow(&cluster);
    let (cluster, d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    revoke_work(&d);
    let (cluster, d, ()) = on_driver(cluster, d, "the revocation", Driver::serve_intents);
    assert!(
        !d.core.lock().tracker.owned().any(|tp| *tp == work()),
        "the revocation did not give the partition up"
    );
    let waits = waits(&d);
    assert!(
        matches!(waits[..], [Wait::Sent(_), Wait::Held(b)] if b > Duration::ZERO),
        "{waits:?}"
    );
    drop((d, cluster));
}

/// A group-call bound no test outlasts, so only an answer, the stop or the
/// clock ends a commit's wait.
const HOUR: Duration = Duration::from_secs(3600);

/// Answer every request after 300 ms, past the first slice of a commit's
/// wait.
fn answering_late(cluster: &MockKafka) {
    cluster
        .broker_round_trip_time(-1, Duration::from_millis(300))
        .unwrap();
}

/// Queue a revocation of the work topic's partition for `d` to serve.
fn revoke_work(d: &Driver) {
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(tpl_of(&[work()])));
}

/// Raise the work topic's partition to the consumer's position, as a
/// periodic commit does, so a revocation has a point to commit.
fn retire(d: &Driver) {
    consumer::retire_offsets(&d.core, |_| (position(d), -1));
}

/// Run `f` on `d` on a thread of its own. [`finish`] takes `d` back with
/// what `f` returned.
fn start<T: Send + 'static>(
    d: Driver,
    f: impl FnOnce(&mut Driver) -> T + Send + 'static,
) -> mpsc::Receiver<(Driver, T)> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut d = d;
        let out = f(&mut d);
        let _ = tx.send((d, out));
    });
    rx
}

/// Take back what [`start`] ran, failing naming `what` when it has not
/// returned.
fn finish<T>(
    cluster: &MockKafka,
    started: &mpsc::Receiver<(Driver, T)>,
    what: &str,
) -> (Driver, T) {
    if let Ok(back) = started.recv_timeout(HANG) {
        return back;
    }
    // Its clients are still connected, and dropping them would wait on them.
    std::mem::forget(cluster.clone());
    panic!("{what} did not return");
}

/// Wait until `waits` holds `wait`.
fn recorded(waits: &std::sync::Mutex<Vec<Wait>>, wait: Wait) {
    wait_until(HANG, &format!("{wait:?} is recorded"), || {
        waits.lock().unwrap().contains(&wait)
    });
}

/// Pins that a close's flush waits until half of `within` past the close's
/// start, so time the close spent before the consumer thread took it comes
/// off the flush. Regression for #2042.
#[test]
fn the_flush_waits_until_half_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("flush-since", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(4));
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(Duration::from_secs(1)))
    );
    drop(feed);
}

/// Pins that a close whose half-way point is past the clock's range gets
/// no flush, where the producer's flush would panic adding the wait to
/// the clock.
#[test]
fn the_flush_of_a_close_past_the_clock_does_not_wait() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("flush-edge", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(Duration::MAX).expect("a close");
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(Duration::ZERO))
    );
    drop(feed);
}

/// Pins that a feed stopped without a close flushes for `STOP_SETTLE`.
#[test]
fn a_stop_without_a_close_flushes_for_the_settle() {
    let clock = TestClock::frozen();
    let (cluster, _, core, _, d) = past_a_marker("flush-stop", SyncClock::new(clock));
    let waits = Arc::clone(&d.waits);
    super::super::stop(&core);
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(consumer::STOP_SETTLE))
    );
}

/// Pins that a periodic commit's wait under way ends when the feed closes:
/// the commit counts as failed and is held for the last commit, with no
/// warning. Regression for #2042.
#[test]
fn a_periodic_commit_wait_ends_when_the_feed_closes() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("periodic-close", SyncClock::new(clock));
    d.call_bound = HOUR;
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    slow(&cluster);
    let started = start(d, |d| {
        let mut committed = None;
        let warned = spate_test::capture_logs(tracing::Level::WARN, || {
            committed = Some(d.commit_finished("periodic"));
        });
        (committed.expect("the commit ran"), warned)
    });
    recorded(&waits, Wait::Sent(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    let (d, (committed, warned)) = finish(&cluster, &started, "the periodic commit");
    assert!(!committed, "a commit the close cut short counted as made");
    assert!(d.consumer.held.is_some(), "the cut commit was let go");
    assert_eq!(*waits.lock().unwrap(), [Wait::Sent(HOUR), Wait::Stopped]);
    let unanswered: Vec<&String> = warned
        .iter()
        .filter(|l| l.contains("has not answered"))
        .collect();
    assert!(unanswered.is_empty(), "{unanswered:#?}");
    drop((d, cluster, feed));
}

/// Pins that a revocation's commit wait under way ends at the close's
/// deadline, here before its own bound. Regression for #2042.
#[test]
fn a_revocation_commit_waits_no_later_than_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("revoke-close", SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    slow(&cluster);
    let started = start(d, Driver::serve_intents);
    recorded(&waits, Wait::Sent(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(10));
    let (d, ()) = finish(&cluster, &started, "the revocation");
    let waits = waits.lock().unwrap().clone();
    assert!(
        matches!(waits[..], [Wait::Sent(HOUR), Wait::Capped(_)]),
        "{waits:?}"
    );
    assert!(
        d.consumer.held.is_some(),
        "the unanswered commit was let go"
    );
    drop((d, cluster, feed));
}

/// Pins that a revocation's wait for a held commit ends at the close's
/// deadline, here before its own bound. Regression for #2042.
#[test]
fn a_revocation_held_wait_waits_no_later_than_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("revoke-held-close", SyncClock::new(clock.clone()));
    slow(&cluster);
    let (cluster, mut d, _) = on_driver(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    d.call_bound = HOUR;
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let started = start(d, Driver::serve_intents);
    recorded(&waits, Wait::Held(HOUR));
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(10));
    let (d, ()) = finish(&cluster, &started, "the revocation");
    let waits = waits.lock().unwrap().clone();
    assert!(
        matches!(
            waits[..],
            [Wait::Sent(_), Wait::Held(HOUR), Wait::Capped(_)]
        ),
        "{waits:?}"
    );
    drop((d, cluster, feed));
}

/// Pins that a revocation during a close still commits when the group
/// answers before the close's deadline, past the wait's first slice.
#[test]
fn a_revocation_during_a_close_commits_when_answered_in_time() {
    let clock = TestClock::frozen();
    let (cluster, group, core, producer, mut d) =
        past_a_marker("revoke-close-answered", SyncClock::new(clock));
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(HOUR).expect("a close");
    answering_late(&cluster);
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster, feed));
}

/// Pins that a close ending no earlier than a revocation's own bound leaves
/// the revocation's wait alone.
#[test]
fn a_close_no_earlier_than_the_revocation_bound_leaves_its_wait_alone() {
    let clock = TestClock::frozen();
    let (cluster, group, core, producer, mut d) =
        past_a_marker("revoke-close-tie", SyncClock::new(clock));
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    retire(&d);
    revoke_work(&d);
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(HOUR).expect("a close");
    answering_late(&cluster);
    let (cluster, d, ()) = on_driver(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(*waits.lock().unwrap(), [Wait::Sent(HOUR)]);
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster, feed));
}

/// Pins that a feed that latches with no close hands its consumer's close
/// off for the whole close wait.
#[test]
fn a_latched_stop_hands_off_for_the_close_wait() {
    let clock = TestClock::frozen();
    let (cluster, _, core, _, d) = past_a_marker("latch-stop", SyncClock::new(clock));
    let waits = Arc::clone(&d.waits);
    core.latch("a test latch");
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().last(),
        Some(&Wait::Handoff(crate::client::CLOSE_WAIT))
    );
}

/// Pins that a commit's wait goes on past its first slice: an answer that
/// comes after it counts.
#[test]
fn a_commit_answered_after_the_first_slice_is_made() {
    let clock = TestClock::frozen();
    // The default `socket.timeout.ms`, and a session that outlasts the
    // wait, so that only the group's answer ends it.
    let (cluster, group, _, _, mut d) =
        served_a_marker("answered-late", SyncClock::new(clock), |group| {
            section_in(LONG_SESSION, group, "")
        });
    let brokers = cluster.bootstrap_servers();
    d.call_bound = HOUR;
    answering_late(&cluster);
    let (cluster, d, committed_now) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(committed_now, "an answered commit counted as failed");
    assert_eq!(committed(&brokers, &group), Some(1));
    drop((d, cluster));
}

/// Pins that a feed that latches during its close hands its consumer's
/// close off with no more than what is left of the close.
#[test]
fn a_latched_close_hands_off_within_what_is_left() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, mut d) =
        past_a_marker("latch-handoff", SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(HOUR).expect("a close");
    slow(&cluster);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        consumer::run(d);
        let _ = tx.send(());
    });
    recorded(&waits, Wait::Sent(HOUR));
    core.latch("a test latch");
    clock.advance(HOUR);
    if rx.recv_timeout(HANG).is_err() {
        std::mem::forget(cluster.clone());
        panic!("the consumer thread did not end");
    }
    let waits = waits.lock().unwrap().clone();
    assert!(waits.contains(&Wait::Handoff(Duration::ZERO)), "{waits:?}");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    drop((feed, cluster));
}

/// The bound on a pass in the fence tests, which only the test's last
/// advance reaches.
const PASS_BOUND: Duration = Duration::from_secs(3600);

/// A gate on a frozen clock over a two-partition attempt topic and no
/// follower: two records on each partition of `stalled`, and a unit at
/// the gate on each.
struct Fencing {
    cluster: MockKafka,
    core: Arc<Core>,
    clock: Arc<FenceClock>,
    gate: Arc<Gate>,
}

/// A frozen clock that moves when the test advances it, or once just
/// after a read the test names.
struct FenceClock {
    clock: Arc<TestClock>,
    /// The reads left before the clock moves, and how far it moves.
    jump: std::sync::Mutex<Option<(usize, Duration)>>,
}

impl FenceClock {
    fn frozen() -> Arc<FenceClock> {
        Arc::new(FenceClock {
            clock: TestClock::frozen(),
            jump: std::sync::Mutex::new(None),
        })
    }

    fn advance(&self, by: Duration) {
        self.clock.advance(by);
    }

    /// Move the clock forward by `by` once its next read has returned.
    fn advance_after_next_read(&self, by: Duration) {
        self.advance_after_reads(1, by);
    }

    /// Move the clock forward by `by` once `reads` more reads have
    /// returned.
    fn advance_after_reads(&self, reads: usize, by: Duration) {
        assert!(reads > 0, "the clock moves after a read");
        *self.jump.lock().unwrap() = Some((reads, by));
    }
}

impl spate_core::clock::Clock for FenceClock {
    fn now(&self) -> std::time::Instant {
        let mut jump = self.jump.lock().unwrap();
        let now = self.clock.now();
        if let Some((reads, by)) = jump.take() {
            if reads == 1 {
                self.clock.advance(by);
            } else {
                *jump = Some((reads - 1, by));
            }
        }
        now
    }
}

fn fencing(stalled: &[i32]) -> Fencing {
    fencing_with(stalled, REQUEST_OUT_OF_REACH, STEP)
}

/// [`fencing`] with `request` as the bound on each watermark request and
/// `step` as the gate's step.
fn fencing_with(stalled: &[i32], request: Duration, step: Duration) -> Fencing {
    fencing_over(TWO, stalled, request, step)
}

/// [`fencing_with`] over an attempt topic of `attempts` partitions.
fn fencing_over(
    attempts: std::num::NonZeroU32,
    stalled: &[i32],
    request: Duration,
    step: Duration,
) -> Fencing {
    let cluster = cluster_of(attempts.get().try_into().unwrap());
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for &partition in stalled {
        for _ in 0..2 {
            records
                .send(
                    BaseRecord::to(ATTEMPTS)
                        .partition(partition)
                        .key("other")
                        .payload(&attempt::encode(1)),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("fence");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = FenceClock::frozen();
    let core = Arc::new(Core::new(&config, attempts, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([super::tp(0)]);
        for &partition in stalled {
            let offset = (0..)
                .find(|&o| super::attempt_partition(&core, &super::identity(&core, o)) == partition)
                .unwrap();
            let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new(format!("u{offset}"), Vec::new()),
                identity: super::identity(&core, offset),
            });
        }
    }
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            PASS_BOUND,
        )
        .with_step(step)
        .with_request_bound(request),
    );
    Fencing {
        cluster,
        core,
        clock,
        gate,
    }
}

impl Fencing {
    /// Wait until the pass has begun `n` more waits on the ledger, and
    /// every fence it sent before them has settled.
    fn waits(&self, n: usize) {
        let begun = attempt::lock(&self.core.ledger).gate_waits;
        wait_until(HANG, "the pass waits again", || {
            attempt::lock(&self.core.ledger).gate_waits >= begun + n
        });
        self.settle();
    }

    /// Wait until every fence the gate has sent has settled.
    fn settle(&self) {
        wait_until(HANG, "the fences settle", || {
            self.core.fences.load(Ordering::Acquire) == 0
        });
    }

    /// Advance the feed's clock by `by`, and wait until the pass has
    /// checked the clock since.
    fn advance(&self, by: Duration) {
        self.clock.advance(by);
        self.waits(2);
    }

    /// The offsets of the fences on attempt `partition`.
    fn fences(&self, partition: i32) -> Vec<i64> {
        use rdkafka::Message as _;
        use rdkafka::error::KafkaError;
        let group = spate_test::unique_name("fences");
        let consumer = spate_test_support::from_start(
            &self.cluster.bootstrap_servers(),
            ATTEMPTS,
            &[partition],
            &[("group.id", &group), ("enable.partition.eof", "true")],
        )
        .unwrap();
        let mut fences = Vec::new();
        wait_until(HANG, "the end of the attempt partition", || match consumer
            .poll(Duration::from_millis(100))
        {
            Some(Ok(m)) if m.key() == Some(attempt::FENCE_KEY.as_bytes()) => {
                assert!(m.payload().is_none(), "a fence with a value");
                fences.push(m.offset());
                false
            }
            Some(Err(KafkaError::PartitionEOF(_))) => true,
            Some(Ok(_) | Err(_)) | None => false,
        });
        fences
    }

    /// Take in the record keyed `key` at `offset` of `partition`, as the
    /// follower would.
    fn read(&self, partition: i32, offset: i64, key: &[u8]) {
        attempt::lock(&self.core.ledger).apply(partition, offset, key, attempt::Entry::Removed);
        self.core.ledger.1.notify_all();
    }

    /// Write `n` more records to attempt `partition`, raising its high
    /// watermark by `n`.
    fn produce(&self, partition: i32, n: usize) {
        let records: BaseProducer = raw_config()
            .set("bootstrap.servers", self.cluster.bootstrap_servers())
            .build()
            .unwrap();
        for _ in 0..n {
            records
                .send(
                    BaseRecord::to(ATTEMPTS)
                        .partition(partition)
                        .key("other")
                        .payload(&attempt::encode(1)),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
        records.flush(Duration::from_secs(30)).unwrap();
    }

    /// The work offset of the `nth` unit, from zero, whose attempt
    /// record goes to attempt `partition`. The rig's own unit on a
    /// stalled partition is the 0th.
    fn offset(&self, partition: i32, nth: usize) -> i64 {
        (0..)
            .filter(|&o| {
                super::attempt_partition(&self.core, &super::identity(&self.core, o)) == partition
            })
            .nth(nth)
            .unwrap()
    }

    /// Run a pass that waits for nothing on the frozen clock, and wait
    /// for the fences it sent to settle.
    fn pass_now(&self) {
        self.pass_warning();
    }

    /// [`pass_now`](Self::pass_now), returning the warnings the pass
    /// logged.
    fn pass_warning(&self) -> String {
        let capture = spate_test::LogCapture::new();
        {
            let _stop = StopOnPanic(&self.core);
            let pass = capture.during(tracing::Level::WARN, || self.gate.start_pass());
            join_pass(&self.core, pass);
        }
        self.settle();
        capture.lines().join("\n")
    }

    /// Run a pass that reaches its bound waiting for the follower, so
    /// each partition it is behind on starts to lag.
    fn start_lag(&self) {
        let _stop = StopOnPanic(&self.core);
        let pass = self.gate.start_pass();
        self.waits(1);
        self.clock.advance(PASS_BOUND);
        join_pass(&self.core, pass);
    }

    /// The work offsets of the units back at the gate, in order.
    fn at_gate(&self) -> Vec<i64> {
        let st = self.core.lock();
        let mut offsets: Vec<i64> = st
            .gating
            .iter()
            .map(|g| g.unit.id[1..].parse().unwrap())
            .collect();
        offsets.sort_unstable();
        offsets
    }

    /// Wait until `n` units have been admitted and confirmed.
    fn admitted(&self, n: usize) {
        wait_until(HANG, "the units are admitted", || {
            self.core.lock().ready.len() == n
        });
    }
}

/// Pins that a pass writes a fence to an attempt partition whose
/// follower has stood below the high watermark for a step, and none
/// before the step: the fence lands at the watermark, and once the
/// follower reads it the unit is admitted. Regression for #1771.
#[test]
fn a_gate_fences_an_attempt_partition_its_follower_stopped_below() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "a fence before the step");
        rig.advance(STEP);
        assert_eq!(rig.fences(0), vec![2]);
        rig.read(0, 2, attempt::FENCE_KEY.as_bytes());
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "the unit is admitted", || {
        rig.core.lock().ready.len() == 1
    });
}

/// Pins that a pass fences every stalled partition at the same step,
/// while it still waits on the first, and each one once.
#[test]
fn a_gate_pass_fences_each_stalled_partition_once() {
    let rig = fencing(&[0, 1]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        for _ in 0..3 {
            rig.advance(STEP);
        }
        assert_eq!((rig.fences(0), rig.fences(1)), (vec![2], vec![2]));
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(
        rig.core.lock().gating.len(),
        2,
        "admitted with the ledger behind"
    );
}

/// Pins that a pass fences no partition the follower has read to the
/// high watermark or is still reading: one caught up before the pass,
/// and one whose read moves half a step before the pass has waited a
/// step.
#[test]
fn a_partition_the_follower_reads_gets_no_fence() {
    let rig = fencing(&[0, 1]);
    rig.read(1, 0, b"other");
    rig.read(1, 1, b"other");
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.advance(STEP / 2);
        rig.read(0, 0, b"other");
        rig.waits(1);
        rig.advance(STEP / 2);
        assert_eq!((rig.fences(0), rig.fences(1)), (vec![], vec![]));
        rig.read(0, 1, b"other");
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "both units are admitted", || {
        rig.core.lock().ready.len() == 2
    });
}

/// Pins that a pass reaching its bound while the follower lags on one
/// attempt partition admits the unit of the partition it caught up on
/// and puts back only the lagging partition's unit, whichever partition
/// comes first and whether the other caught up before or during the
/// pass. The warning names only the lagging partition, the pass writes
/// it no fence, and the gate rests a step without asking for the
/// attempt topic's metadata.
#[test]
fn a_pass_admits_the_partitions_caught_up_when_one_lags() {
    for (lagging, mid_pass) in [(0, false), (1, false), (0, true)] {
        let rig = fencing(&[0, 1]);
        let caught = 1 - lagging;
        let read_caught = || {
            rig.read(caught, 0, b"other");
            rig.read(caught, 1, b"other");
        };
        if !mid_pass {
            read_caught();
        }
        let capture = spate_test::LogCapture::new();
        let rested = rig.core.lock().step_waits;
        {
            // Ends the pass if an assertion fails, unless a read holds it.
            let _stop = StopOnPanic(&rig.core);
            let pass = capture.during(tracing::Level::WARN, || rig.gate.start_pass());
            rig.waits(1);
            if mid_pass {
                read_caught();
            }
            rig.clock.advance(PASS_BOUND);
            join_pass(&rig.core, pass);
        }
        let case = format!("lagging on {lagging}, caught up mid-pass: {mid_pass}");
        let back: Vec<i32> = rig
            .core
            .lock()
            .gating
            .iter()
            .map(|e| super::attempt_partition(&rig.core, &e.identity))
            .collect();
        assert_eq!(back, vec![lagging], "put back, {case}");
        wait_until(HANG, "the caught-up unit is admitted", || {
            rig.core.lock().ready.len() == 1
        });
        let warning = capture.lines().join("\n");
        assert!(
            warning.contains("did not catch up")
                && warning.contains(&format!("partition {lagging} (read to none);"))
                && warning.contains("units=1"),
            "{case}: {warning}"
        );
        assert!(rig.core.lock().step_waits > rested, "no rest, {case}");
        assert_eq!(
            rig.core.gate_refreshes.load(Ordering::SeqCst),
            0,
            "a refresh, {case}"
        );
        assert_eq!(rig.fences(lagging), Vec::<i64>::new(), "a fence, {case}");
    }
}

/// Pins that a pass whose follower is behind on more attempt partitions
/// than a message names lists them up to the cap, and puts back the unit
/// of every one.
#[test]
fn a_pass_names_lagging_partitions_up_to_the_cap() {
    let stalled: Vec<i32> = (0..65).collect();
    let rig = fencing_over(
        std::num::NonZeroU32::new(65).unwrap(),
        &stalled,
        REQUEST_OUT_OF_REACH,
        STEP,
    );
    let capture = spate_test::LogCapture::new();
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = capture.during(tracing::Level::WARN, || rig.gate.start_pass());
        rig.waits(1);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    let lines = capture.lines();
    let back: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("did not catch up"))
        .collect();
    assert_eq!(back.len(), 1, "{lines:#?}");
    assert!(back[0].contains("units=65"), "{}", back[0]);
    assert!(
        back[0].contains(", 63 (read to none) and 1 more;"),
        "{}",
        back[0]
    );
    assert_eq!(rig.at_gate().len(), 65);
    assert_eq!(rig.gate.lagging(), stalled);
}

/// Pins that a pass woken as the clock passes its bound writes no fence
/// to a partition it still waits for, and puts that partition's unit
/// back: the pass's first read of the clock on waking is before the
/// bound, and every later read is past it. The step outlasts the test, so
/// only the test's notifies end the pass's waits.
///
/// Regression for #2626.
#[test]
fn a_pass_woken_at_its_bound_writes_no_fence() {
    let rig = fencing_with(&[0], REQUEST_OUT_OF_REACH, PASS_BOUND);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        let rested = rig.core.lock().step_waits;
        rig.clock.advance_after_next_read(PASS_BOUND);
        rig.core.ledger.1.notify_all();
        wait_until(HANG, "the pass rests", || {
            rig.core.lock().step_waits > rested
        });
        rig.core.gate_wake.notify_all();
        join_pass(&rig.core, pass);
    }
    rig.settle();
    assert_eq!(rig.fences(0), Vec::<i64>::new());
    assert_eq!(rig.gate.lagging(), vec![0]);
}

/// Pins that once a pass has found the follower behind on attempt
/// partition 0, a later pass neither reads that partition nor waits for
/// it: a new unit on partition 1 is admitted with the clock frozen, the
/// unit on 0 goes back, and the gate rests.
#[test]
fn a_pass_after_a_lag_admits_the_other_partitions_without_waiting() {
    let rig = fencing(&[0]);
    rig.start_lag();
    assert_eq!(rig.gate.lagging(), vec![0]);
    let other = rig.offset(1, 0);
    gate_units(&rig.core, &[other]);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    let rested = rig.core.lock().step_waits;
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    // Partition 1 is empty, so its read is three requests: both
    // watermarks, then each again on its own.
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 3);
    assert!(rig.core.lock().step_waits > rested, "no rest");
}

/// Pins that a lagging partition's units wait for the mark the pass that
/// found the lag read, whatever is written after it, and that a unit
/// delivered after that read waits for a later one. Once the follower
/// reaches the kept mark the covered unit is admitted, and the newer unit
/// waits on the partition's new high watermark without the pass waiting.
#[test]
fn a_lagging_partitions_units_wait_for_the_mark_their_pass_read() {
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.produce(0, 2);
    let (first, newer) = (rig.offset(0, 0), rig.offset(0, 1));
    gate_units(&rig.core, &[newer]);
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![first, newer],
        "admitted behind the mark"
    );
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![newer]);
    assert_eq!(rig.gate.lagging(), vec![0]);
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![newer], "admitted behind the new mark");
    rig.read(0, 2, b"other");
    rig.read(0, 3, b"other");
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    rig.admitted(2);
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 0);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a lag's mark covers every delivery before it was read,
/// including one that was not at the gate during that pass, as a parked
/// unit is not.
#[test]
fn a_unit_delivered_before_the_lag_pass_is_covered() {
    let rig = fencing(&[0]);
    let early = rig.offset(0, 1);
    let held = {
        let mut st = rig.core.lock();
        let receipt = st.tracker.deliver(&super::tp(0), early).unwrap();
        Gating {
            receipt,
            unit: Unit::new(format!("u{early}"), Vec::new()),
            identity: super::identity(&rig.core, early),
        }
    };
    rig.start_lag();
    rig.produce(0, 2);
    rig.core.lock().gating.push_back(held);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(2);
}

/// Pins that a lag's mark covers only the deliveries before its pass
/// read the partition: a unit delivered while that pass waits for the
/// follower is held once the follower reaches the kept mark.
#[test]
fn a_unit_delivered_during_the_lag_pass_waits_for_a_newer_mark() {
    let rig = fencing(&[0]);
    let during = rig.offset(0, 1);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        gate_units(&rig.core, &[during]);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.gate.lagging(), vec![0]);
    rig.produce(0, 2);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![during],
        "admitted behind a mark read before it"
    );
    rig.admitted(1);
}

/// Pins that a lag moved to a newer mark covers only the deliveries
/// before that mark's read: a unit delivered while the read is in flight
/// waits for the mark after it. The held reply only widens the window in
/// which the unit arrives; a unit that arrives after the reply is above
/// the mark either way.
#[test]
fn a_unit_delivered_during_a_move_waits_for_the_mark_after() {
    use rdkafka::types::RDKafkaApiKey;
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.produce(0, 2);
    let (first, newer, during) = (rig.offset(0, 0), rig.offset(0, 1), rig.offset(0, 2));
    gate_units(&rig.core, &[newer]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.cluster.track_requests();
    rig.cluster
        .hold_next_reply(1, RDKafkaApiKey::ListOffsets, Duration::from_secs(1));
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        wait_until(HANG, "the move's read is in flight", || {
            rig.cluster.received(RDKafkaApiKey::ListOffsets) >= 1
        });
        gate_units(&rig.core, &[during]);
        join_pass(&rig.core, pass);
        rig.settle();
    }
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![newer, during], "{first} only");
    rig.produce(0, 2);
    rig.read(0, 2, b"other");
    rig.read(0, 3, b"other");
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![during],
        "admitted behind a mark read before it"
    );
    rig.admitted(2);
}

/// Pins that the read of a lagging partition every `delivery_timeout`
/// keeps the mark when the high watermark is the same or higher: the
/// unit is admitted once the follower reaches the kept mark.
#[test]
fn a_lag_keeps_its_mark_when_the_watermark_rises() {
    for raised in [0, 2] {
        let rig = fencing(&[0]);
        rig.start_lag();
        rig.produce(0, raised);
        // The follower moves, so the pass writes no fence that would
        // raise the watermark.
        rig.read(0, 0, b"other");
        rig.clock.advance(PASS_BOUND);
        let reads = rig.core.gate_reads.load(Ordering::SeqCst);
        rig.pass_now();
        assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 1);
        assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)], "raised by {raised}");
        rig.read(0, 1, b"other");
        rig.pass_now();
        rig.admitted(1);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "raised by {raised}");
    }
}

/// Pins how a lag fences across passes that each wait for nothing: once
/// a step after the lag begins without the follower moving, counted
/// again from a move, then not until the read every `delivery_timeout`,
/// which allows one more.
#[test]
fn a_lag_fences_a_partition_stalled_across_passes() {
    let rig = fencing(&[0]);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        rig.advance(STEP);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.fences(0), vec![2], "the pass that found the lag");
    rig.pass_now();
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    rig.read(0, 0, b"other");
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    assert_eq!(
        rig.fences(0),
        vec![2],
        "a fence less than a step after a move"
    );
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3]);
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3], "a second fence within the lag");
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    assert_eq!(
        rig.fences(0),
        vec![2, 3, 4],
        "the read every delivery_timeout"
    );
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3, 4]);
}

/// Pins that a lag moved onto a new mark is fenced again: once the
/// follower reaches the old mark and stops below the new one, a fence
/// lands a step later, as it would in a pass that read the partition
/// fresh.
#[test]
fn a_chained_mark_fences_a_stalled_follower() {
    let rig = fencing(&[0]);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        rig.advance(STEP);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    rig.pass_now();
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3]);
    gate_units(&rig.core, &[rig.offset(0, 1)]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
    rig.clock.advance(STEP);
    rig.pass_now();
    // The admitted unit's attempt record is confirmed at offset 4, so
    // the fence lands after it.
    assert_eq!(rig.fences(0), vec![2, 3, 5]);
}

/// Pins that passes over a lagging partition warn only once per
/// `delivery_timeout`, naming the partition and how far the follower
/// has read it, and not once the follower has reached the kept mark.
#[test]
fn a_lag_warns_again_once_per_delivery_timeout() {
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.read(0, 0, b"other");
    assert_eq!(rig.pass_warning(), "", "a warning within delivery_timeout");
    rig.clock.advance(PASS_BOUND);
    let warning = rig.pass_warning();
    assert!(
        warning.contains("still behind on `units-attempts` partition 0")
            && warning.contains("read_to=Some(1)")
            && warning.lines().count() == 1,
        "{warning}"
    );
    assert_eq!(rig.pass_warning(), "", "a warning right after the last");
    rig.read(0, 1, b"other");
    rig.clock.advance(PASS_BOUND);
    assert_eq!(rig.pass_warning(), "", "a warning once caught up");
    rig.admitted(1);
}

/// Pins that a lagging partition whose high watermark falls below its
/// kept mark is read fresh: its unit is admitted once the follower
/// reaches the new watermark.
#[test]
fn a_lag_whose_high_watermark_falls_is_dropped() {
    let rig = fencing(&[0]);
    rig.gate.keep_mark(0, 0, 10);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that the read every `delivery_timeout` takes the larger low
/// watermark: a kept mark that the low watermark has reached admits the
/// unit with nothing read.
#[test]
fn a_lag_takes_the_low_watermark_its_timed_read_finds() {
    let rig = fencing(&[0]);
    rig.gate.keep_mark(0, -1, 0);
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    rig.admitted(1);
}

/// Pins that a lag whose partition has no unit at the gate ends: a pass
/// past `delivery_timeout` over another partition reads only that one.
#[test]
fn a_lag_with_no_unit_at_the_gate_ends() {
    let rig = fencing(&[0]);
    rig.start_lag();
    {
        let mut st = rig.core.lock();
        st.tracker.assign([super::tp(0)]);
        st.drop_unowned();
    }
    gate_units(&rig.core, &[rig.offset(1, 0)]);
    rig.clock.advance(PASS_BOUND);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    rig.admitted(1);
    // Partition 1 is empty, so its read is three requests.
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 3);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a failed read every `delivery_timeout` ends the lag the way
/// a failed fresh read ends a pass: the unit goes back with the read's
/// warning, and the partition is no longer lagging.
#[test]
fn a_failed_re_read_ends_the_lag() {
    let rig = fencing_with(&[0], Duration::from_secs(1), STEP);
    rig.start_lag();
    rig.cluster.partition_leader(ATTEMPTS, 0, None).unwrap();
    rig.clock.advance(PASS_BOUND);
    let warning = rig.pass_warning();
    assert!(
        warning.contains("reading the watermarks of `units-attempts` partition 0"),
        "{warning}"
    );
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a lag whose covered units are gone reads its partition
/// again for the units delivered since, without waiting for the
/// follower to reach the old mark.
#[test]
fn a_lag_whose_covered_units_are_revoked_reads_again() {
    let rig = fencing(&[0]);
    rig.start_lag();
    {
        let mut st = rig.core.lock();
        st.tracker.assign([super::tp(0)]);
        st.drop_unowned();
    }
    let newer = rig.offset(0, 1);
    gate_units(&rig.core, &[newer]);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 1);
    assert_eq!(rig.at_gate(), vec![newer]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
}

/// Pins that a pass which both fails a watermark read and reaches its
/// bound waiting for the follower puts back both units and asks for the
/// attempt topic's metadata in its rest. Attempt partition 1 has no
/// leader, and partition 0 holds two records no follower reads.
#[test]
fn a_pass_that_fails_a_read_and_reaches_its_bound_refreshes() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for _ in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(0)
                    .key("other")
                    .payload(&attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    let group = spate_test::unique_name("fail-and-lag");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    core.lock().tracker.assign([super::tp(0)]);
    gate_units(&core, &[offset_on(&core, 0), offset_on(&core, 1)]);
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            PASS_BOUND,
        )
        .with_step(STEP)
        .with_request_bound(Duration::from_secs(5)),
    );
    // A pass whose read of partition 0 also fails waits for nothing, so
    // passes run until one fails partition 1's read and waits on
    // partition 0 to its bound.
    wait_until(
        HANG,
        "a pass that fails a read and reaches its bound",
        || {
            let capture = spate_test::LogCapture::new();
            let rested = core.lock().step_waits;
            let refreshed = core.gate_refreshes.load(Ordering::SeqCst);
            {
                let pass = capture.during(tracing::Level::WARN, || gate.start_pass());
                let begun = attempt::lock(&core.ledger).gate_waits;
                wait_until(HANG, "the pass waits or ends", || {
                    attempt::lock(&core.ledger).gate_waits > begun
                        || pass.returned_within(Duration::ZERO)
                });
                cluster.track_requests();
                clock.advance(PASS_BOUND);
                join_pass(&core, pass);
            }
            let warning = capture.lines().join("\n");
            assert_eq!(core.lock().gating.len(), 2, "{warning}");
            assert!(core.lock().ready.is_empty(), "{warning}");
            if !(warning.contains("did not catch up") && warning.contains("reading the watermarks"))
            {
                return false;
            }
            assert!(core.lock().step_waits > rested, "no rest: {warning}");
            assert!(
                cluster.received(RDKafkaApiKey::Metadata) >= 1,
                "no refresh: {warning}"
            );
            assert!(
                core.gate_refreshes.load(Ordering::SeqCst) > refreshed,
                "no refresh begun: {warning}"
            );
            true
        },
    );
}

/// Pins that a pass waiting for the follower hears the feed latch, and
/// ends with its unit back at the gate long before its bound.
#[test]
fn a_latched_feed_ends_a_pass_waiting_for_the_follower() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = super::StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        drop(rig.core.latch("a test latch"));
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.core.lock().gating.len(), 1);
}

/// Pins that a pass fences a partition its follower stops on after
/// moving within the pass, a step after the move, and the unit is
/// admitted once the follower reads to the watermark.
#[test]
fn a_follower_that_stops_after_moving_gets_a_fence() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = super::StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.advance(STEP / 2);
        rig.read(0, 0, b"other");
        rig.waits(1);
        rig.advance(STEP / 2);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "a fence before a step");
        rig.advance(STEP / 2);
        assert_eq!(rig.fences(0), vec![2]);
        rig.read(0, 1, b"other");
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "the unit is admitted", || {
        rig.core.lock().ready.len() == 1
    });
}

/// Pins that a stopping feed writes no fence: a pass still waiting when
/// the feed stops receiving fences nothing at its step.
#[test]
fn a_stopping_feed_writes_no_fence() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = super::StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.core.lock().stopping = true;
        rig.advance(STEP);
        assert_eq!(rig.fences(0), Vec::<i64>::new());
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
}

/// Pins that a close waits for no gate fence: with a fence alone in
/// flight the writes count as settled, and with another write beside it
/// they do not. Attempt partition 0 has no leader, so neither is sent.
#[test]
fn a_close_does_not_wait_for_a_fence() {
    use super::super::write::{self, Outgoing, Write};
    let cluster = cluster_with(0);
    cluster.partition_leader(ATTEMPTS, 0, None).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-fence");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    core.fences.fetch_add(1, Ordering::AcqRel);
    write::send(
        &core,
        &producer,
        Box::new(Write::fence(&core.topics.attempt, 0)),
    );
    assert!(consumer::flush_writes(&core, &producer, STEP));
    let (confirmer, _confirmation) = spate_core::feed::confirmation();
    let message = Outgoing {
        topic: Arc::clone(&core.topics.attempt),
        partition: Some(0),
        key: Some(b"units/0/0".to_vec()),
        payload: None,
        headers: write::OutHeaders::Built(Vec::new()),
    };
    write::send(
        &core,
        &producer,
        Box::new(Write::Publish { message, confirmer }),
    );
    assert!(!consumer::flush_writes(&core, &producer, STEP));
}
