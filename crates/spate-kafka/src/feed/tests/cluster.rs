//! The feed against rdkafka's in-process MockCluster, where a test reads
//! the feed's buffer and ownership directly.

use super::{TWO, assert_returns, attempt_partition, feed_producer, identity, returns_within, tp};
use crate::client::read_position;
use crate::client::testing::mark_errors;
use crate::context::Intent;
use crate::feed::KafkaFeedPublisher;
use crate::feed::attempt::{self, Follower};
use crate::feed::config::Trusted;
use crate::feed::consumer::{self, COMMIT_INTERVAL, Driver, POLL_BATCH, Wait, tpl_of};
use crate::feed::gate::{Gate, PassThread, REQUEST_OUT_OF_REACH};
use crate::feed::inflight::Tp;
use crate::feed::refetch::{JOB_UNITS, Refetch};
use crate::feed::startup::{CONNECT_BOUND, Scope};
use crate::feed::write::Producer;
use crate::feed::{Core, Gating, KafkaFeed, READY_CAPACITY};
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

mod assignment;
mod close;
mod commits;
mod drops;
mod fences;
mod gate;
mod held_commits;
mod leaders;
mod metrics;
mod parking;
mod publisher;
mod refetch;
mod seeks;
mod writes;

/// The gate's step in the tests that run it beside the consumer.
const STEP: Duration = Duration::from_millis(10);

const ATTEMPTS: &str = "units-attempts";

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

/// The first work offset whose unit's attempt record goes to attempt
/// `partition`.
fn offset_on(core: &Core, partition: i32) -> i64 {
    (0..)
        .find(|&o| attempt_partition(core, &identity(core, o)) == partition)
        .unwrap()
}

/// Put a delivery from work partition 0 at the gate for each of
/// `offsets`, its unit named `u` and the offset. The tracker must own
/// that partition.
fn gate_units(core: &Core, offsets: &[i64]) {
    let mut st = core.lock();
    for &offset in offsets {
        let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new(format!("u{offset}"), Vec::new()),
            identity: identity(core, offset),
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
    let (core, producer, d) = crate::feed::parts(&config, TWO, clock).unwrap();
    (config, core, producer, d)
}

/// Stops the feed when dropped during a panic, so a pass that a failed
/// wait left running ends unless a read holds it.
struct StopOnPanic<'a>(&'a Core);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            crate::feed::stop(self.0);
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
        crate::feed::stop(&self.core);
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
            crate::feed::stop(&self.core);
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

/// The first `n` work offsets whose units' attempt records go to attempt
/// `partition`.
fn offsets_on(core: &Core, partition: i32, n: usize) -> Vec<i64> {
    (0..)
        .filter(|&o| attempt_partition(core, &identity(core, o)) == partition)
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
    core.lock().tracker.assign([tp(0)]);
    (config, core)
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
    let (core, producer, mut d) = crate::feed::parts(&config, TWO, clock).unwrap();
    drive(&mut d, "the marker is served", |d| {
        position(d) == Offset::Offset(1)
    });
    (cluster, group, core, producer, d)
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

/// A group-call bound no test outlasts, so only an answer, the stop or the
/// clock ends a commit's wait.
const HOUR: Duration = Duration::from_secs(3600);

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
