use super::*;
use crate::testutil::meter::runtime_meter;
use crate::testutil::mock::MockKafka;
use crate::testutil::raw::{Raw as _, raw_config};
use rdkafka::error::RDKafkaErrorCode;
use spate_core::checkpoint::Checkpointer;
use spate_core::clock::{Clock as _, TestClock};
use spate_core::metrics::MetricRole;
use spate_core::source::SourceLane;
use spate_test::{HANG, wait_until};
use std::sync::Mutex;

mod assignment_deadline;
mod commits;
mod config;
mod drops;
mod errors;
mod headers;
mod lag;
mod misplaced;
mod pauses;
mod polling;
mod rebalance;
mod seeks;
mod starts;

/// Put `source` on a frozen clock, and return the clock.
fn freeze(source: &mut KafkaSource) -> Arc<TestClock> {
    let clock = TestClock::frozen();
    source.clock = SyncClock::new(Arc::clone(&clock) as _);
    clock
}

fn test_config() -> KafkaSourceConfig {
    let mut cfg = KafkaSourceConfig::new("orders", "test");
    cfg.statistics_interval = Duration::ZERO;
    // These tests accept offers against a refused broker, which under
    // the default `latest` would retry its committed offset lookup.
    cfg.rdkafka
        .insert("auto.offset.reset".to_string(), "earliest".to_string());
    cfg
}

fn test_store() -> KafkaStoreConfig {
    KafkaStoreConfig::new("localhost:9092")
}

/// Reproduces the assignment bookkeeping of a partial revocation on
/// consumer `k`: lanes for the revoked partitions move from `assignment`
/// into `revoking`.
fn revoke_lanes(source: &mut KafkaSource, k: usize, revoked: &[i32]) {
    let member = &mut source.members[k];
    let lanes: Vec<LaneId> = member
        .assignment
        .iter()
        .filter(|(_, p)| revoked.contains(p))
        .map(|(l, _)| *l)
        .collect();
    for lane in &lanes {
        if let Some(p) = member.assignment.remove(lane) {
            member.revoking.insert(*lane, p);
        }
    }
}

/// An opened source against a broker that refuses connections, with `lanes`
/// pre-seeded into the assignment map.
fn opened_source(lanes: &[(u32, i32)]) -> KafkaSource {
    opened_source_with(test_config(), lanes)
}

/// [`opened_source`] with a configuration of the test's own. The lanes
/// go to consumer 0.
fn opened_source_with(cfg: KafkaSourceConfig, lanes: &[(u32, i32)]) -> KafkaSource {
    opened_consumers(cfg, &[lanes])
}

/// A source of `consumers` from `open`, against a broker that refuses
/// connections, on a frozen clock, with no assignment yet.
fn opened_unassigned(cfg: KafkaSourceConfig, consumers: usize) -> (KafkaSource, Arc<TestClock>) {
    let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    opened_unassigned_over(cfg, store, consumers)
}

/// [`opened_unassigned`] over `store`, whose brokers refuse connections.
fn opened_unassigned_over(
    mut cfg: KafkaSourceConfig,
    store: KafkaStoreConfig,
    consumers: usize,
) -> (KafkaSource, Arc<TestClock>) {
    cfg.consumers = consumers;
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let clock = freeze(&mut source);
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    (source, clock)
}

/// An opened source with one consumer per entry of `lanes`, each with
/// its entry's lanes pre-seeded and its assignment accepted.
fn opened_consumers(cfg: KafkaSourceConfig, lanes: &[&[(u32, i32)]]) -> KafkaSource {
    let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    opened_consumers_over(cfg, store, lanes)
}

/// [`opened_consumers`] over `store`, whose brokers refuse connections.
fn opened_consumers_over(
    cfg: KafkaSourceConfig,
    store: KafkaStoreConfig,
    lanes: &[&[(u32, i32)]],
) -> KafkaSource {
    let (mut source, _) = opened_unassigned_over(cfg, store, lanes.len());
    // A source that has had an assignment: past the startup window, so
    // `assignment_timeout` governs what follows.
    source.saw_first_assignment = true;
    source.assignment_wait = None;
    for (member, lanes) in source.members.iter_mut().zip(lanes) {
        member.saw_first_assignment = true;
        member.phase = Phase::Assigned;
        for &(lane, part) in *lanes {
            member.assignment.insert(LaneId(lane), part);
            source.next_lane = source.next_lane.max(lane + 1);
        }
    }
    source
}

/// Call `poll_events` once and assert that it yielded nothing: `Idle`,
/// or the retryable `consumer poll` error of the refused broker.
fn poll_quiet(source: &mut KafkaSource) {
    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::Idle) => {}
        Err(e) if e.class() == ErrorClass::Retryable && e.reason().starts_with("consumer poll") => {
        }
        other => panic!("expected nothing to happen, got {other:?}"),
    }
}

fn lane_ids(lanes: &[LaneId]) -> Vec<u32> {
    let mut ids: Vec<u32> = lanes.iter().map(|l| l.0).collect();
    ids.sort_unstable();
    ids
}

fn sorted(mut partitions: Vec<i32>) -> Vec<i32> {
    partitions.sort_unstable();
    partitions
}

fn tpl_of(partitions: &[i32]) -> TopicPartitionList {
    let mut tpl = TopicPartitionList::new();
    for p in partitions {
        tpl.add_partition("orders", *p);
    }
    tpl
}

/// [`test_config`] under `latest`.
fn latest_config() -> KafkaSourceConfig {
    let mut cfg = test_config();
    cfg.rdkafka
        .insert("auto.offset.reset".to_string(), "latest".to_string());
    cfg
}

/// An opened source on a mock cluster holding `records` on partition 0,
/// with its first assignment accepted, and the cluster that serves it.
fn assigned_on_mock(records: usize) -> (MockKafka, KafkaSource, Vec<KafkaLane>) {
    let cluster = mock_holding(records);
    let (source, lanes) = assigned_on(&cluster, "earliest");
    (cluster, source, lanes)
}

/// A mock cluster whose topic `t` holds `records` on its one partition.
fn mock_holding(records: usize) -> MockKafka {
    let cluster = MockKafka::new();
    cluster.create_topic("t", 1, 1).expect("create topic");
    use crate::testutil::raw::{Raw as _, raw_config};
    let producer: rdkafka::producer::BaseProducer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .build()
        .expect("producer");
    for i in 0..records {
        let payload = i.to_string();
        producer
            .send(
                rdkafka::producer::BaseRecord::<(), _>::to("t")
                    .partition(0)
                    .payload(payload.as_bytes()),
            )
            .expect("enqueue");
    }
    rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
    cluster
}

/// A source of group `positions` on `cluster`'s topic `t` under the
/// `reset` policy, opened, with its first assignment accepted.
fn assigned_on(cluster: &MockKafka, reset: &str) -> (KafkaSource, Vec<KafkaLane>) {
    assigned_with(cluster, reset, &[])
}

/// [`assigned_on`] with `extra` librdkafka properties.
fn assigned_with(
    cluster: &MockKafka,
    reset: &str,
    extra: &[(&str, &str)],
) -> (KafkaSource, Vec<KafkaLane>) {
    assigned_seeking(cluster, reset, extra, None)
}

/// [`assigned_with`], with each seek answered by `seek`.
fn assigned_seeking(
    cluster: &MockKafka,
    reset: &str,
    extra: &[(&str, &str)],
    seek: Option<crate::epoch::SeekWith>,
) -> (KafkaSource, Vec<KafkaLane>) {
    assigned_from(cluster, mock_config(reset, extra), seek)
}

/// The config [`assigned_with`] opens.
fn mock_config(reset: &str, extra: &[(&str, &str)]) -> KafkaSourceConfig {
    let mut cfg = KafkaSourceConfig::new("t", "positions");
    cfg.startup_timeout = Duration::from_secs(30);
    cfg.rdkafka = std::collections::BTreeMap::from([
        ("auto.offset.reset".to_string(), reset.to_string()),
        ("session.timeout.ms".to_string(), "6000".to_string()),
    ]);
    for (key, value) in extra {
        cfg.rdkafka.insert((*key).to_string(), (*value).to_string());
    }
    cfg
}

/// A source opened from `cfg` on `cluster`, with its first assignment
/// accepted and each seek answered by `seek`.
fn assigned_from(
    cluster: &MockKafka,
    cfg: KafkaSourceConfig,
    seek: Option<crate::epoch::SeekWith>,
) -> (KafkaSource, Vec<KafkaLane>) {
    let cp = spate_core::checkpoint::Checkpointer::new();
    let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    source.seek_with = seek;
    source
        .open(SourceCtx::new(cp.handle()))
        .expect("open the source");
    let lanes = live_lanes(&mut source);
    (source, lanes)
}

/// Writes one record to `partition` of `topic`.
fn produce_to(brokers: impl Into<String>, topic: &str, partition: i32) {
    use crate::testutil::raw::{Raw as _, raw_config};
    let producer: rdkafka::producer::BaseProducer = raw_config()
        .set("bootstrap.servers", brokers)
        .build()
        .expect("producer");
    producer
        .send(
            rdkafka::producer::BaseRecord::<(), _>::to(topic)
                .partition(partition)
                .payload("x"),
        )
        .expect("enqueue");
    rdkafka::producer::Producer::flush(&producer, HANG).expect("flush");
}

/// Partition 0 of `topic`, from its start.
fn from_the_start(topic: &str) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(topic, 0, Offset::Beginning)
        .expect("list entry");
    list
}

/// The consumers of a test that reads the broker calls of one accept or one
/// commit flush.
const CONSUMERS: usize = 16;

type Calls = Arc<Mutex<Vec<BrokerCall>>>;

/// A mock cluster with one `orders` partition per consumer, on which no
/// group forms, for a test that needs none: the start commit's test sets
/// its generation by hand, and a flush's consumers hold no assignment, so
/// each answers `NoOffset` before any request.
fn mock_without_a_group() -> MockKafka {
    let cluster = MockKafka::new();
    let partitions = i32::try_from(CONSUMERS).expect("partitions");
    cluster
        .create_topic("orders", partitions, 1)
        .expect("create topic");
    cluster.refuse_joins();
    cluster
}

/// An opened source of `consumers` under `policy` on a frozen clock, whose
/// hook records each broker call and then advances the clock by `cost`.
fn recording(
    cluster: &MockKafka,
    policy: &str,
    consumers: usize,
    cost: impl Fn(&BrokerCall) -> Duration + Send + Sync + 'static,
) -> (KafkaSource, Arc<TestClock>, Calls) {
    recording_with(cluster, policy, consumers, &[], cost)
}

/// [`recording`], with `extra` in the `rdkafka` passthrough.
fn recording_with(
    cluster: &MockKafka,
    policy: &str,
    consumers: usize,
    extra: &[(&str, &str)],
    cost: impl Fn(&BrokerCall) -> Duration + Send + Sync + 'static,
) -> (KafkaSource, Arc<TestClock>, Calls) {
    let mut cfg = test_config();
    for (key, value) in extra {
        cfg.rdkafka.insert((*key).to_owned(), (*value).to_owned());
    }
    cfg.group_id = spate_test::unique_name("bounds");
    cfg.consumers = consumers;
    cfg.rdkafka
        .insert("auto.offset.reset".to_string(), policy.to_string());
    let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let clock = freeze(&mut source);
    let calls: Calls = Arc::default();
    let (moved, seen) = (Arc::clone(&clock), Arc::clone(&calls));
    source.on_broker_call = Some(Box::new(move |call| {
        seen.lock().expect("calls").push(call);
        moved.advance(cost(&call));
    }));
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    (source, clock, calls)
}

fn calls(recorded: &Calls) -> Vec<BrokerCall> {
    recorded.lock().expect("calls").clone()
}

/// The member starts rebalancing. Its `delegating revoke` line and the
/// rebalance event follow.
const REBALANCE_STOP: &str = r#"fac="REBALANCE""#;

type Member = Arc<BaseConsumer<SourceContext>>;

fn two_partition_mock() -> MockKafka {
    let cluster = MockKafka::new();
    cluster.create_topic("orders", 2, 1).expect("create topic");
    cluster
}

/// A source of `consumers` logging librdkafka's group protocol.
fn group_log_config(group: &str, consumers: usize) -> KafkaSourceConfig {
    let mut cfg = test_config();
    cfg.group_id = group.into();
    cfg.consumers = consumers;
    cfg.rdkafka = std::collections::BTreeMap::from([
        ("debug".to_string(), "cgrp".to_string()),
        ("session.timeout.ms".to_string(), "6000".to_string()),
    ]);
    cfg
}

/// A source opened from `cfg` on `cluster`, and its consumers, which
/// outlive a drop of the source so a test can read them before they
/// close.
fn open_with_members(cluster: &MockKafka, cfg: KafkaSourceConfig) -> (KafkaSource, Vec<Member>) {
    let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let members = source
        .members
        .iter()
        .map(|m| Arc::clone(&m.consumer))
        .collect();
    (source, members)
}

/// `poll_events` until an assignment is live, and return its lanes.
fn live_lanes(source: &mut KafkaSource) -> Vec<KafkaLane> {
    let mut lanes = Vec::new();
    wait_until(HANG, "a live assignment", || {
        match source.poll_events(Duration::from_millis(50)) {
            Ok(SourceEvent::LanesAssigned(new)) => {
                lanes = new;
                true
            }
            _ => false,
        }
    });
    lanes
}

/// A member of `group` that takes a partition from the source. Its
/// join needs no poll.
fn joiner(cluster: &MockKafka, group: &str) -> BaseConsumer {
    let c: BaseConsumer = raw_config()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", group)
        .build()
        .expect("joiner");
    c.subscribe(&["orders"]).expect("subscribe");
    c
}

/// Serve `consumer` until its queue reads empty, so a failed assert
/// unwinds into a close with nothing queued.
fn empty_queue(consumer: &BaseConsumer<SourceContext>) {
    wait_until(HANG, "an empty queue", || {
        let _ = consumer.poll(Duration::ZERO);
        crate::client::queued_events(consumer) == 0
    });
}

fn assert_no_intents(members: &[Member]) {
    for consumer in members {
        let intents = consumer.context().intents.lock().expect("intent lock");
        assert!(intents.is_empty(), "{intents:?}");
    }
}

/// Run `close`, and fail if it does not return.
fn assert_closes(cluster: MockKafka, close: impl FnOnce() + Send + 'static) {
    crate::testutil::assert_returns(cluster, HANG, "a consumer's close", close);
}

/// A consumer of `group` on `brokers`, outside the source, that answers
/// its own rebalances.
fn raw_group_member(brokers: &str, group: &str) -> rdkafka::consumer::BaseConsumer {
    use crate::testutil::raw::{Raw as _, raw_config};
    raw_config()
        .set("bootstrap.servers", brokers)
        .set("group.id", group)
        .set("session.timeout.ms", "6000")
        .build()
        .expect("raw consumer")
}

/// A source of `consumers` consumers on `brokers` sharing four partitions,
/// with an offset stored for every partition.
fn settled_with_stored_offsets(brokers: &str, group: &str, consumers: usize) -> KafkaSource {
    let mut cfg = test_config();
    cfg.group_id = group.into();
    cfg.consumers = consumers;
    cfg.commit_interval = Duration::from_hours(1);
    cfg.rdkafka = std::collections::BTreeMap::from([
        ("session.timeout.ms".to_string(), "6000".to_string()),
        ("heartbeat.interval.ms".to_string(), "500".to_string()),
        ("auto.offset.reset".to_string(), "earliest".to_string()),
    ]);
    let mut source =
        KafkaSource::new(cfg, KafkaStoreConfig::new(brokers)).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    spate_test::wait_until(HANG, "every partition held", || {
        if let Ok(SourceEvent::LanesRevoked { lanes, barrier }) =
            source.poll_events(Duration::from_millis(50))
        {
            for _ in &lanes {
                barrier.arrive();
            }
        }
        let held: usize = source.members.iter().map(|m| m.assignment.len()).sum();
        held == 4 && source.members.iter().all(|m| !m.assignment.is_empty())
    });
    let watermarks: Vec<(PartitionId, i64)> = (0..4).map(|p| (PartitionId(p), 1)).collect();
    source.commit(&watermarks).expect("store");
    source
}

/// A source polled until a consumer holds an offer, that consumer's index,
/// and a raw consumer of the same group polled until the group has handed it
/// every partition, so the group has left the held member.
///
/// The raw consumer joins only once every consumer of the source holds an
/// offer. librdkafka rejoins no consumer waiting for `assign`, so none of
/// them joins a generation with the raw consumer and keeps partitions from
/// it.
fn held_while_the_group_moves_on(
    brokers: &str,
    group: &str,
) -> (KafkaSource, usize, rdkafka::consumer::BaseConsumer) {
    let mut cfg = test_config();
    cfg.group_id = group.into();
    cfg.consumers = 2;
    cfg.rdkafka =
        std::collections::BTreeMap::from([("session.timeout.ms".to_string(), "6000".to_string())]);
    let mut source =
        KafkaSource::new(cfg, KafkaStoreConfig::new(brokers)).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let mut held = None;
    spate_test::wait_until(HANG, "an assignment held", || {
        let _ = source.poll_events(Duration::from_millis(50));
        held = source
            .members
            .iter()
            .position(|m| matches!(m.phase, Phase::Held(_)));
        held.is_some()
    });
    // Polling a consumer itself runs the callback, which queues the offer
    // without the accept that another `poll_events` could make.
    spate_test::wait_until(HANG, "every consumer holds an offer", || {
        source.members.iter().all(|m| {
            if matches!(m.phase, Phase::Held(_)) {
                return true;
            }
            let _ = m.consumer.poll(Duration::from_millis(50));
            m.consumer
                .context()
                .intents
                .lock()
                .expect("intent lock")
                .iter()
                .any(|i| matches!(i, Intent::Assign(_)))
        })
    });
    let raw = raw_group_member(brokers, group);
    raw.subscribe(&["orders"]).expect("subscribe");
    spate_test::wait_until(HANG, "the raw consumer holds all", || {
        let _ = raw.poll(Duration::from_millis(100));
        raw.assignment().is_ok_and(|a| a.count() == 4)
    });
    (source, held.expect("held"), raw)
}

/// Queue a rebalance intent for `poll_events` on consumer 0, as the
/// callback does.
fn push_intent(source: &KafkaSource, intent: Intent) {
    push_intent_to(source, 0, intent);
}

/// Queue a rebalance intent on consumer `k`.
fn push_intent_to(source: &KafkaSource, k: usize, intent: Intent) {
    source.members[k]
        .consumer
        .context()
        .intents
        .lock()
        .expect("intent lock")
        .push_back(intent);
}

fn push_error(source: &KafkaSource, code: RDKafkaErrorCode) {
    push_intent(source, Intent::Error(code));
}
