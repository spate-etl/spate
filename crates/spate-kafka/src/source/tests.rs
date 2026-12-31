use super::*;
use crate::testutil::meter::runtime_meter;
use crate::testutil::mock::MockKafka;
use rdkafka::error::RDKafkaErrorCode;
use spate_core::checkpoint::Checkpointer;
use spate_core::clock::TestClock;
use spate_core::metrics::MetricRole;
use spate_test::HANG;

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

/// `new()` runs the TLS guard: without the `tls` feature it refuses a
/// store's security passthrough, and with it the source opens and creates
/// its consumer.
#[test]
fn new_enforces_the_tls_guard() {
    use spate_core::checkpoint::Checkpointer;
    let mut store = test_store();
    store
        .rdkafka
        .insert("security.protocol".into(), "ssl".into());
    let built = KafkaSource::new(test_config(), store);
    if cfg!(feature = "tls") {
        let mut source = built.expect("tls build: new accepts the security config");
        let cp = Checkpointer::new();
        source
            .open(SourceCtx::new(cp.handle()))
            .expect("tls build: open succeeds");
    } else {
        let msg = built
            .expect_err("non-tls build: new refuses the security config")
            .to_string();
        assert!(msg.contains("kafka-tls"), "actionable: {msg}");
        assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
    }
}

/// A store's `tls.root_ca` the source cannot read, missing or holding no
/// certificate, fails `open` at the key with core's reason, as a fatal
/// error, before any consumer is built.
#[cfg(feature = "tls")]
#[test]
fn open_refuses_an_unreadable_root_ca_at_the_key() {
    use spate_core::checkpoint::Checkpointer;
    let dir = tempfile::tempdir().unwrap();
    let not_pem = dir.path().join("not.pem");
    std::fs::write(&not_pem, "not a certificate").unwrap();
    for root_ca in [dir.path().join("missing.pem"), not_pem] {
        let mut store = test_store();
        store
            .rdkafka
            .insert("security.protocol".into(), "ssl".into());
        store.tls.root_ca = Some(root_ca.clone());
        let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
        let cp = Checkpointer::new();
        let err = source
            .open(SourceCtx::new(cp.handle()))
            .expect_err("the bundle cannot be built");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let msg = err.to_string();
        assert!(err.reason().starts_with("kafka.tls.root_ca: "), "{msg}");
        let name = root_ca.file_name().unwrap().to_str().unwrap();
        assert!(msg.contains(name), "{msg}");
    }
}

/// A rejected passthrough value is absent from the consumer-creation
/// error.
#[test]
fn open_omits_a_rejected_passthrough_value() {
    use spate_core::checkpoint::Checkpointer;
    let mut config = test_config();
    config
        .rdkafka
        .insert("partition.assignment.strategy".into(), "hunter2".into());
    let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
    let cp = Checkpointer::new();
    let err = source
        .open(SourceCtx::new(cp.handle()))
        .expect_err("librdkafka rejects the strategy");
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    let msg = err.to_string();
    assert!(msg.contains("create consumer"), "{msg}");
    assert!(!msg.contains("hunter2"), "{msg}");
}

/// `new()` refuses a sub-millisecond `statistics_interval`. Regression
/// for #1528.
#[test]
fn new_refuses_a_sub_millisecond_statistics_interval() {
    let mut config = test_config();
    config.statistics_interval = Duration::from_micros(500);
    let err = KafkaSource::new(config, test_store())
        .expect_err("new accepted a 500us statistics_interval")
        .to_string();
    assert!(err.contains("source.kafka.statistics_interval"), "{err}");
}

/// `new()` refuses a sub-millisecond `commit_interval` with an error that
/// names the key and no passthrough value. Regression for #1661.
#[test]
fn new_refuses_a_sub_millisecond_commit_interval() {
    let mut config = test_config();
    config.commit_interval = Duration::from_micros(500);
    config.rdkafka.insert("client.id".into(), "hunter2".into());
    let err = KafkaSource::new(config, test_store())
        .expect_err("new accepted a 500us commit_interval")
        .to_string();
    assert!(err.contains("source.kafka.commit_interval"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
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

/// After a revocation the offsets of the partitions being revoked must
/// still be committable, since they are drained and committed while the
/// member still owns them, while truly unowned partitions stay filtered
/// out.
#[test]
fn committable_partitions_include_revoking_until_released() {
    let mut source = opened_source(&[(0, 0), (1, 1), (2, 2), (3, 3)]);

    revoke_lanes(&mut source, 0, &[2, 3]);

    let mut owned = source.committable_partitions(0);
    owned.sort_unstable();
    assert_eq!(
        owned,
        vec![0, 1, 2, 3],
        "revoked partitions stay committable until unassign releases them"
    );

    // Releasing the revocation (what `unassign` completion does) removes
    // them: a late commit for a released partition is refused.
    source.members[0].revoking.clear();
    let mut owned = source.committable_partitions(0);
    owned.sort_unstable();
    assert_eq!(owned, vec![0, 1]);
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

/// Where the runtime's pause of `partition` on consumer 0 stands.
fn client_pause(source: &KafkaSource, partition: i32) -> Option<EnginePause> {
    source.members[0].engine_paused.get(&partition).copied()
}

/// A second pause of a lane keeps the instant its first set, and the
/// pause reaches the client once that instant comes.
#[test]
fn a_repeated_pause_keeps_its_first_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause of a lane whose pause has reached the client leaves it there,
/// so the next resume reaches the client too.
#[test]
fn a_pause_after_one_that_landed_stays_landed() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause lands on the first poll after it falls due, however late that
/// poll comes.
#[test]
fn a_pause_lands_on_a_poll_after_its_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT * 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A pause that lands leaves one due later waiting for its own instant.
#[test]
fn a_landing_leaves_a_later_pause_due() {
    let mut source = opened_source(&[(0, 0), (1, 1)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.pause(&[LaneId(1)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Due { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
}

/// After a landing, the earliest of the pauses still due decides the
/// next pass, so each lands at its own instant.
#[test]
fn the_earliest_remaining_pause_decides_the_next_landing() {
    let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(1)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(2)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
}

/// The log line for a landing names partitions up to the cap, and the
/// pause still lands on every one.
#[test]
fn a_landing_logs_partitions_up_to_the_cap() {
    let lanes: Vec<(u32, i32)> = (0..65).zip(0..65).collect();
    let ids: Vec<LaneId> = lanes.iter().map(|&(lane, _)| LaneId(lane)).collect();
    let mut source = opened_source(&lanes);
    let clock = freeze(&mut source);
    source.pause(&ids).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || poll_quiet(&mut source));
    let landed: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("paused partitions at the client"))
        .collect();
    assert_eq!(landed.len(), 1, "{lines:#?}");
    assert!(landed[0].contains("partitions=0, 1, "), "{}", landed[0]);
    assert!(landed[0].contains(", 63 and 1 more"), "{}", landed[0]);
    for (_, partition) in lanes {
        assert_eq!(
            client_pause(&source, partition),
            Some(EnginePause::Landed),
            "partition {partition}"
        );
    }
}

/// A pause for a partition the consumer no longer holds is dropped when
/// it falls due.
#[test]
fn a_landing_drops_a_pause_for_a_partition_no_longer_held() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    source.members[0].assignment.clear();
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    assert!(source.members[0].engine_paused.is_empty());
}

/// The runtime's resume ends a pause whether or not it reached the
/// client, and nothing lands afterwards. A pause that had not landed is
/// kept as lifted.
#[test]
fn resume_ends_a_pause_whether_or_not_it_landed() {
    let mut source = opened_source(&[(0, 0), (1, 1)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    source.pause(&[LaneId(1)]).expect("pause");
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Due { .. })
    ));
    source.resume(&[LaneId(0), LaneId(1)]).expect("resume");
    assert_eq!(client_pause(&source, 0), None);
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Lifted { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), None);
    assert!(matches!(
        client_pause(&source, 1),
        Some(EnginePause::Lifted { .. })
    ));
}

/// A pause after one the runtime lifted, with no poll of the partition
/// between them, keeps the first pause's instant.
#[test]
fn a_pause_with_no_poll_since_the_last_keeps_its_instant() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    // Polled before the first pause, and not between the two.
    let shared = Arc::new(Shared::new(None, -1));
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.members[0].watermarks.insert(0, shared);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A poll the pipeline thread makes after it resumes, before the source
/// hears of the resume, starts the wait again: the poll count is taken
/// when the pause begins.
#[test]
fn a_poll_before_the_source_hears_of_the_resume_starts_the_wait_again() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    // The pipeline thread resumes on its own and polls the lane, then
    // pauses again before the controller's next pass.
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.resume(&[LaneId(0)]).expect("resume");
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert!(matches!(
        client_pause(&source, 0),
        Some(EnginePause::Due { .. })
    ));
}

/// A pause that takes back an instant already past lands on the next
/// poll, even after a poll that found nothing due.
#[test]
fn a_reclaimed_instant_lands_on_the_next_poll() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
    poll_quiet(&mut source);
    source.pause(&[LaneId(0)]).expect("pause");
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// After a poll restarts the wait, a later pause with no poll since keeps
/// the restarted instant.
#[test]
fn a_restarted_wait_is_kept_across_a_later_unpolled_pause() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    source.resume(&[LaneId(0)]).expect("resume");
    shared.polls.fetch_add(1, Ordering::Relaxed);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// A poll of the partition between two pauses starts the wait again.
#[test]
fn a_poll_between_pauses_starts_the_wait_again() {
    let mut source = opened_source(&[(0, 0)]);
    let clock = freeze(&mut source);
    let shared = Arc::new(Shared::new(None, -1));
    source.members[0].watermarks.insert(0, Arc::clone(&shared));
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 2);
    source.resume(&[LaneId(0)]).expect("resume");
    shared.polls.fetch_add(1, Ordering::Relaxed);
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    source.pause(&[LaneId(0)]).expect("pause");
    clock.advance(CLIENT_PAUSE_WAIT / 4);
    poll_quiet(&mut source);
    assert!(matches!(
        client_pause(&source, 0),
        Some(EnginePause::Due { .. })
    ));
    clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
    poll_quiet(&mut source);
    assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
}

/// [`test_config`] under `latest`.
fn latest_config() -> KafkaSourceConfig {
    let mut cfg = test_config();
    cfg.rdkafka
        .insert("auto.offset.reset".to_string(), "latest".to_string());
    cfg
}

/// With no time left, `latest` holds the offer, since leaving the start to
/// librdkafka would start the partition at its end. `earliest` leaves it.
#[test]
fn no_budget_leaves_the_offer_held() {
    let (mut source, _clock) = opened_unassigned(latest_config(), 1);
    let offers = [(0, tpl_of(&[0]))];
    let now = source.clock.now();
    assert!(matches!(
        source.read_latest_starts(&offers, now),
        Ok(Err(_))
    ));
    let (mut source, _clock) = opened_unassigned(test_config(), 1);
    let now = source.clock.now();
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        let list = source.start_positions(0, &offers[0].1, now).list;
        assert_eq!(
            list.elements()[0].offset(),
            offers[0].1.elements()[0].offset()
        );
    });
    assert_eq!(lines.len(), 1, "{lines:#?}");
    for part in ["consumer=0", "no time left", "`orders` partition 0"] {
        assert!(lines[0].contains(part), "{part}: {lines:#?}");
    }
}

/// An offer of a partition of another topic stops the run under every
/// `auto.offset.reset` and ahead of the assign, which would fetch that
/// topic. Regression for #1779.
#[test]
fn an_offer_on_another_topic_is_fatal() {
    // librdkafka crashes assigning a name past its 512-byte limit.
    let long = "t".repeat(600);
    // `test_config` sets `earliest`.
    let mut on_error = test_config();
    on_error
        .rdkafka
        .insert("auto.offset.reset".to_string(), "error".to_string());
    for (config, topic) in [
        (test_config(), "other"),
        (on_error, "other"),
        (latest_config(), "other"),
        (test_config(), long.as_str()),
    ] {
        let (mut source, _clock) = opened_unassigned(config, 1);
        let mut other = TopicPartitionList::new();
        other.add_partition(topic, 0);
        source.members[0].phase = Phase::Held(other);
        let Err(e) = source.accept_held(false) else {
            panic!("the offer was accepted");
        };
        assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
        assert!(
            e.to_string()
                .contains("a partition of a topic other than `orders`"),
            "{e}"
        );
        let assigned = source.members[0].consumer.assignment().expect("assignment");
        assert_eq!(
            assigned.count(),
            0,
            "the consumer was assigned {assigned:?}"
        );
    }
}

/// An offer on another topic is named as that, where its partition number
/// is also in a peer's offer on the configured topic.
#[test]
fn an_offer_on_another_topic_is_named_beside_a_peer_s_same_partition() {
    let (mut source, _clock) = opened_unassigned(test_config(), 2);
    let mut ours = TopicPartitionList::new();
    ours.add_partition("orders", 0);
    let mut other = TopicPartitionList::new();
    other.add_partition("other", 0);
    source.members[0].phase = Phase::Held(ours);
    source.members[1].phase = Phase::Held(other);
    let Err(e) = source.accept_held(false) else {
        panic!("the offers were accepted");
    };
    assert!(
        e.to_string()
            .contains("a partition of a topic other than `orders`"),
        "{e}"
    );
}

/// An empty offer is answered with no lookup, so a consumer with no
/// partitions never holds an accept under `latest`, whatever the broker
/// answers. The broker here refuses connections.
#[test]
fn an_empty_offer_needs_no_lookup_under_latest() {
    let (mut source, _clock) = opened_unassigned(latest_config(), 1);
    source.members[0].phase = Phase::Held(TopicPartitionList::new());
    assert!(matches!(source.accept_held(false), Ok(SourceEvent::Idle)));
    assert!(source.start_retry_at.is_none());
    assert!(matches!(source.members[0].phase, Phase::Assigned));
}

/// A negative offset in a listing's reply is no start, for the partition
/// to be retried with no error from building the next list.
#[test]
fn a_negative_listing_is_no_start() {
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition("orders", 0);
    // SAFETY: the list owns one element. A reply writes the offset straight
    // into it, past the check `set_offset` makes.
    unsafe { (*(*tpl.ptr()).elems).offset = -3 };
    assert!(listed_start(&tpl.elements()[0]).is_err());
}

/// Only a concrete offset that is not negative is a start.
#[test]
fn the_listing_is_read_as_a_start() {
    let elem = |offset: Offset| {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("orders", 0, offset)
            .expect("offset");
        listed_start(&tpl.elements()[0]).ok()
    };
    assert_eq!(elem(Offset::Offset(0)), Some(0));
    assert_eq!(elem(Offset::Offset(5)), Some(5));
    assert_eq!(elem(Offset::End), None);
    assert_eq!(elem(Offset::Invalid), None);
    assert_eq!(start_from(0).ok(), Some(0));
    assert_eq!(start_from(-3).ok(), None);
}

mod consumers {
    use super::*;
    use spate_core::source::SourceLane;
    use spate_test::HANG;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    /// `new` refuses a consumer count of zero.
    #[test]
    fn new_refuses_zero_consumers() {
        let mut config = test_config();
        config.consumers = 0;
        let err = KafkaSource::new(config, test_store())
            .expect_err("new accepted zero consumers")
            .to_string();
        assert!(err.contains("source.kafka.consumers"), "{err}");
    }

    /// A poll reports its first fatal error, else its first error.
    #[test]
    fn a_poll_reports_its_first_fatal_error_else_its_first() {
        let err = SourceError::from_class;
        let reported = |errors: Vec<SourceError>| {
            let mut kept = None;
            for e in errors {
                keep_reported(&mut kept, e);
            }
            kept.expect("a poll keeps an error").reason().to_owned()
        };
        let (r, f) = (ErrorClass::Retryable, ErrorClass::Fatal);
        assert_eq!(reported(vec![err(r, "r0"), err(r, "r1")]), "r0");
        assert_eq!(reported(vec![err(r, "r0"), err(f, "f1")]), "f1");
        assert_eq!(reported(vec![err(f, "f0"), err(r, "r1")]), "f0");
        assert_eq!(reported(vec![err(f, "f0"), err(f, "f1")]), "f0");
    }

    /// One `poll_events` call polls every consumer once and spends the
    /// caller's timeout once, on the last of them, starting where the
    /// caller says.
    #[test]
    fn poll_order_spends_one_timeout() {
        let t = Duration::from_millis(50);
        assert_eq!(poll_order(0, 1, t).collect::<Vec<_>>(), [(0, t)]);
        assert_eq!(
            poll_order(2, 4, t).collect::<Vec<_>>(),
            [
                (2, Duration::ZERO),
                (3, Duration::ZERO),
                (0, Duration::ZERO),
                (1, t)
            ]
        );
    }

    /// The poll order rotates its start from one call to the next.
    #[test]
    fn the_first_consumer_polled_rotates() {
        let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
        let mut starts = Vec::new();
        for _ in 0..4 {
            starts.push(source.poll_start);
            let _ = source.poll_events(Duration::ZERO);
        }
        assert_eq!(starts, [0, 1, 2, 0]);
    }

    /// Each consumer may store offsets for its own partitions only,
    /// including those it is revoking but has not released.
    #[test]
    fn committable_partitions_are_per_consumer() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0), (1, 1)], &[(2, 2), (3, 3)]]);
        assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
        assert_eq!(sorted(source.committable_partitions(1)), [2, 3]);

        revoke_lanes(&mut source, 1, &[3]);
        assert_eq!(sorted(source.committable_partitions(1)), [2, 3]);
        source.members[1].revoking.clear();
        assert_eq!(sorted(source.committable_partitions(1)), [2]);
        assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
    }

    /// A rebalance error on one consumer revokes that consumer's lanes
    /// only, then reports the error. The other consumer keeps its lanes
    /// and may still commit.
    #[test]
    fn a_rebalance_error_on_one_consumer_revokes_its_scope() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        push_intent_to(
            &source,
            1,
            Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
        );

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                assert_eq!(lane_ids(&lanes), [1]);
            }
            other => panic!("expected the erroring consumer's lanes revoked, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(0), [0]);
        assert!(source.committable_partitions(1).is_empty());
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert!(e.reason().contains("rebalance error"), "{e}");
            }
            other => panic!("expected the error, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(0), [0]);
    }

    /// Eager rebalancing revokes every consumer, so the first revocation
    /// drains every consumer's lanes at once, and each consumer may still
    /// commit until its own revocation arrives and releases it. A
    /// revocation arriving after the drain releases its consumer with no
    /// second drain.
    #[test]
    fn a_revoke_on_one_consumer_revokes_every_consumers_lanes() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, barrier }) => {
                assert_eq!(lane_ids(&lanes), [0, 1]);
                assert_eq!(barrier.remaining(), 2);
            }
            other => panic!("expected every lane revoked, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(0), [0]);
        assert_eq!(source.committable_partitions(1), [1]);

        // The runtime has drained: consumer 0 is released, consumer 1
        // still owns its partition until its own revocation arrives.
        poll_quiet(&mut source);
        assert!(source.members[0].revoking.is_empty());
        assert!(source.committable_partitions(0).is_empty());
        assert_eq!(source.committable_partitions(1), [1]);

        push_intent_to(&source, 1, Intent::Revoke(tpl_of(&[1])));
        poll_quiet(&mut source);
        assert!(source.members[1].revoking.is_empty(), "no second drain");
        assert!(source.committable_partitions(1).is_empty());
    }

    /// Each consumer's assignment is held until every consumer of the
    /// rebalance has one, then accepted together. Past `ASSIGN_HOLD` the
    /// held ones are accepted without the consumers still joining.
    #[test]
    fn assignments_are_held_until_every_consumer_has_one() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        for member in &mut source.members {
            member.phase = Phase::Joining;
        }
        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
        assert!(matches!(source.members[1].phase, Phase::Joining));

        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(
            source
                .members
                .iter()
                .all(|m| matches!(m.phase, Phase::Assigned))
        );

        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        let clock = freeze(&mut source);
        for member in &mut source.members {
            member.phase = Phase::Joining;
        }
        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
        clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
        poll_quiet(&mut source);
        assert!(
            matches!(source.members[0].phase, Phase::Held(_)),
            "inside the hold"
        );
        clock.advance(Duration::from_millis(1));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Assigned));
        assert!(matches!(source.members[1].phase, Phase::Joining));
    }

    /// An assignment that arrives while another consumer has live lanes
    /// drains them, then accepts every consumer's partitions together as
    /// one new lane set with fresh lane ids.
    /// A new assignment of a partition drops the runtime's pause of it
    /// that had not reached the client, so the new lane is fetched.
    #[test]
    fn a_new_assignment_drops_a_pause_not_yet_landed() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::LanesRevoked { .. })
        ));
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::LanesAssigned(_))
        ));
        clock.advance(CLIENT_PAUSE_WAIT);
        poll_quiet(&mut source);
        assert!(source.members[0].engine_paused.is_empty());
    }

    #[test]
    fn an_assignment_while_lanes_are_live_starts_a_new_epoch() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
            other => panic!("expected the live lanes drained, got {other:?}"),
        }
        assert_eq!(
            source.committable_partitions(0),
            [0],
            "still owned while draining"
        );
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                let assigned: Vec<(u32, u32)> =
                    lanes.iter().map(|l| (l.id().0, l.partition().0)).collect();
                assert_eq!(assigned, [(1, 0)]);
            }
            other => panic!("expected one new lane set, got {other:?}"),
        }
        assert!(
            source
                .members
                .iter()
                .all(|m| matches!(m.phase, Phase::Assigned))
        );
    }

    /// Two consumers offered one partition in one generation is a broken
    /// assignment.
    #[test]
    fn a_partition_in_two_held_assignments_is_fatal() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Held(tpl_of(&[3]));
        source.members[1].phase = Phase::Held(tpl_of(&[1, 3]));
        source.members[0].generation = Some(7);
        source.members[1].generation = Some(7);
        match source.settle_held() {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal);
                assert!(
                    e.reason().contains("partition 3")
                        && e.reason().contains("consumers 0 and 1")
                        && e.reason().contains("generation 7"),
                    "{e}"
                );
            }
            other => panic!("expected a fatal error, got {other:?}"),
        }
    }

    /// Offers of `partitions` per consumer, each held at `generation`.
    fn hold_offers(
        source: &mut KafkaSource,
        offers: &[(usize, &[i32], i32)],
    ) -> Vec<(usize, TopicPartitionList)> {
        offers
            .iter()
            .map(|&(k, partitions, generation)| {
                source.members[k].generation = Some(generation);
                (k, tpl_of(partitions))
            })
            .collect()
    }

    /// An offer is stale below the newest generation among the offers, or
    /// with no generation at all, whatever its consumer's index.
    #[test]
    fn stale_offers_compare_generations() {
        assert_eq!(stale_offers(&[(0, 5), (1, 6)]), [0]);
        assert_eq!(stale_offers(&[(0, 6), (1, 5)]), [1]);
        assert_eq!(stale_offers(&[(0, 7), (1, 7)]), [] as [usize; 0]);
        assert_eq!(stale_offers(&[(0, 0), (1, 0)]), [] as [usize; 0]);
        assert_eq!(stale_offers(&[(0, -1), (1, -1)]), [0, 1]);
        assert_eq!(stale_offers(&[(0, -1), (1, 3)]), [0]);
    }

    /// Of two offers carrying a partition, the one below the newer
    /// generation is the one discarded, on either consumer, with one warn
    /// naming the consumer and both generations. Regression for #1685.
    #[test]
    fn a_stale_offer_is_recognised_on_either_consumer() {
        for (stale, fresh) in [(0, 1), (1, 0)] {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            let offers = hold_offers(&mut source, &[(0, &[0], 0), (1, &[0], 0)]);
            source.members[stale].generation = Some(5);
            source.members[fresh].generation = Some(6);
            assert_eq!(first_repeat(&offers), Some((0, 0, 1)));

            let mut kept = None;
            let warned = spate_test::capture_logs(tracing::Level::WARN, || {
                kept = Some(source.discard_stale_offers(offers).expect("discard"));
            });
            let kept: Vec<usize> = kept.expect("ran").into_iter().map(|(k, _)| k).collect();
            assert_eq!(kept, [fresh]);
            assert!(matches!(source.members[stale].phase, Phase::Joining));
            assert!(source.committable_partitions(stale).is_empty());
            assert_eq!(
                source.members[stale]
                    .consumer
                    .assignment()
                    .expect("assignment")
                    .count(),
                0,
                "the answer assigns nothing"
            );
            let discards: Vec<&String> = warned
                .iter()
                .filter(|l| l.contains("discarded an assignment"))
                .collect();
            assert_eq!(discards.len(), 1, "{warned:#?}");
            for field in [
                format!("consumer={stale}"),
                "partitions=1".to_owned(),
                "generation=5".to_owned(),
                "newest=6".to_owned(),
            ] {
                assert!(discards[0].contains(&field), "{field}: {warned:#?}");
            }
        }
    }

    /// A stale offer goes whole: the partitions no newer offer carries
    /// belong to no consumer of this source until the group offers them.
    #[test]
    fn a_stale_offer_covering_more_partitions_loses_none() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        let offers = hold_offers(&mut source, &[(0, &[0, 1, 2, 3], 5), (1, &[0, 1], 6)]);
        let kept = source.discard_stale_offers(offers).expect("discard");
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].0, 1);
        assert!(matches!(source.members[0].phase, Phase::Joining));
        for p in [2, 3] {
            assert_eq!(source.owner(PartitionId(p)), None, "partition {p}");
        }
    }

    /// A stale offer whose empty `assign` fails ends the run, since that
    /// consumer stays in librdkafka's wait for an answer.
    #[test]
    fn a_failed_answer_to_a_stale_offer_is_fatal() {
        use crate::client::testing::raw;
        // `Drop` reads a consumer queue, which the client below does not have.
        let mut source = std::mem::ManuallyDrop::new(opened_consumers(test_config(), &[&[], &[]]));
        let offers = hold_offers(&mut source, &[(0, &[0], 5), (1, &[0], 6)]);
        // A client with no group refuses `assign`.
        source.members[0].consumer = Arc::new(raw(
            &[("bootstrap.servers", "127.0.0.1:1")],
            SourceHooks::default(),
        ));
        match source.discard_stale_offers(offers) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("assign empty"), "{e}");
            }
            other => panic!("expected a fatal error, got {other:?}"),
        }
    }

    /// A new offer carrying a partition another consumer is revoking is
    /// not fatal: the older consumer's partitions are not offered again,
    /// and the newer offer takes them. Regression for #1685.
    #[test]
    fn an_offer_overlapping_a_revoking_set_is_not_fatal() {
        let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
        source.members[0].generation = Some(6);
        source.members[1].generation = Some(5);
        push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0, 1])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
            other => panic!("expected the live lane drained, got {other:?}"),
        }
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                let mut partitions: Vec<u32> = lanes.iter().map(|l| l.partition().0).collect();
                partitions.sort_unstable();
                assert_eq!(partitions, [0, 1]);
            }
            other => panic!("expected the newer offer's lanes, got {other:?}"),
        }
        assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
        assert!(source.committable_partitions(1).is_empty());
        assert!(matches!(source.members[1].phase, Phase::Joining));
    }

    /// An offer overlapping two newer ones is the one discarded, and those
    /// two stay.
    #[test]
    fn an_offer_overlapping_two_others_is_the_one_discarded() {
        let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
        let offers = hold_offers(&mut source, &[(0, &[0, 1], 5), (1, &[0], 6), (2, &[1], 6)]);
        let kept: Vec<usize> = source
            .discard_stale_offers(offers)
            .expect("discard")
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(kept, [1, 2]);

        let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
        let clock = freeze(&mut source);
        source.members[0].phase = Phase::Held(tpl_of(&[0, 1]));
        source.members[1].phase = Phase::Held(tpl_of(&[0]));
        source.members[2].phase = Phase::Joining;
        source.members[0].generation = Some(5);
        source.members[1].generation = Some(6);
        source.hold_since = Some(source.clock.now());
        assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
        clock.advance(ASSIGN_HOLD);
        match source.settle_held() {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                assert_eq!(lanes.len(), 1);
                assert_eq!(lanes[0].partition(), PartitionId(0));
            }
            other => panic!("expected the newer offer's lane, got {other:?}"),
        }
        assert!(matches!(source.members[0].phase, Phase::Joining));
    }

    /// A third consumer's offer of an accepted partition replaces the
    /// accepted consumers of the older generation.
    #[test]
    fn a_third_consumers_offer_replaces_a_stale_accepted_one() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)], &[]]);
        source.members[0].generation = Some(5);
        source.members[1].generation = Some(5);
        source.members[2].generation = Some(6);
        push_intent_to(&source, 2, Intent::Assign(tpl_of(&[0])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0, 1]),
            other => panic!("expected the live lanes drained, got {other:?}"),
        }
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                assert_eq!(lanes.len(), 1);
                assert_eq!(lanes[0].partition(), PartitionId(0));
            }
            other => panic!("expected one lane, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(2), [0]);
        assert!(source.committable_partitions(0).is_empty());
    }

    /// An offer held across a peer's revocation does not collide with the
    /// peer's next offer.
    #[test]
    fn a_held_offer_outlasting_its_peers_revocation_does_not_collide() {
        let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
        source.members[0].phase = Phase::Held(tpl_of(&[0, 1]));
        source.members[0].generation = Some(5);
        source.members[1].generation = Some(6);
        freeze(&mut source);
        push_intent_to(&source, 1, Intent::Revoke(tpl_of(&[1])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
            other => panic!("expected the live lane drained, got {other:?}"),
        }
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));

        push_intent_to(&source, 1, Intent::Assign(tpl_of(&[1])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                assert_eq!(lanes.len(), 1);
                assert_eq!(lanes[0].partition(), PartitionId(1));
            }
            other => panic!("expected the peer's lane, got {other:?}"),
        }
        assert!(matches!(source.members[0].phase, Phase::Joining));
        assert_eq!(source.committable_partitions(1), [1]);
    }

    /// Discarding every offer accepts nothing, so the wait still counts from
    /// `open` and `assignment_timeout` ends a run that repeats such offers.
    #[test]
    fn a_discarded_offer_keeps_the_wait_for_an_assignment() {
        let (mut source, clock) = opened_unassigned(test_config(), 2);
        for member in &mut source.members {
            member.member_id = Some(true);
        }
        for _ in 0..2 {
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            source.members[1].phase = Phase::Held(tpl_of(&[0]));
            assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
        }
        assert!(!source.saw_first_assignment);
        assert!(source.members.iter().all(|m| !m.saw_first_assignment));
        assert!(source.assignment_wait.is_some());

        clock.advance(source.config.assignment_timeout);
        poll_quiet(&mut source);
        clock.advance(Duration::from_millis(1));
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("no partition assignment for"), "{e}");
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// Discarding every offer ends the hold, so the next offer's hold runs
    /// from its own arrival.
    #[test]
    fn a_discarded_offer_restarts_the_hold() {
        let (mut source, clock) = opened_unassigned(test_config(), 2);
        source.members[0].phase = Phase::Held(tpl_of(&[0]));
        source.members[1].phase = Phase::Held(tpl_of(&[0]));
        source.hold_since = Some(source.clock.now());
        clock.advance(ASSIGN_HOLD);
        assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
        assert_eq!(source.hold_since, None);

        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
        clock.advance(Duration::from_millis(1));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Assigned));
    }

    /// A stale offer overlapping nothing is accepted beside the newer one.
    #[test]
    fn a_stale_offer_overlapping_nothing_is_accepted() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Held(tpl_of(&[0]));
        source.members[1].phase = Phase::Held(tpl_of(&[1]));
        source.members[0].generation = Some(5);
        source.members[1].generation = Some(6);
        match source.settle_held() {
            Ok(SourceEvent::LanesAssigned(lanes)) => assert_eq!(lanes.len(), 2),
            other => panic!("expected both offers' lanes, got {other:?}"),
        }
        assert!(matches!(source.members[0].phase, Phase::Assigned));
    }

    /// Accepting offers ends the hold, also when an offer was discarded
    /// beside them, so the next rebalance's hold runs from its own offer.
    #[test]
    fn an_accepted_offer_ends_the_hold() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Held(tpl_of(&[0]));
        source.members[1].phase = Phase::Held(tpl_of(&[0]));
        source.members[0].generation = Some(5);
        source.members[1].generation = Some(6);
        source.hold_since = Some(source.clock.now());
        assert!(matches!(
            source.settle_held(),
            Ok(SourceEvent::LanesAssigned(_))
        ));
        assert_eq!(source.hold_since, None);
    }

    /// A drained revocation is complete once released, so a peer's later
    /// revocation does not release this consumer again.
    #[test]
    fn a_release_clears_the_arrived_revocation() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { .. }) => {}
            other => panic!("expected the live lanes drained, got {other:?}"),
        }
        poll_quiet(&mut source);
        assert!(!source.members[0].revoke_arrived);
    }

    /// A reassign that discards every offer leaves a source with no lanes
    /// inside the window `assignment_timeout` governs.
    #[test]
    fn a_reassign_discarding_every_offer_opens_the_window() {
        let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
        let clock = freeze(&mut source);
        source.members[0].generation = Some(-1);
        source.members[1].generation = Some(-1);
        push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0, 1])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
            other => panic!("expected the live lane drained, got {other:?}"),
        }
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::Idle)
        ));
        assert!(source.holds_no_lanes());

        clock.advance(source.config.assignment_timeout + Duration::from_millis(1));
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("no partition assignment"), "{e}");
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// A consumer that has not joined a group reads no generation.
    #[test]
    fn a_member_not_in_a_group_reads_no_generation() {
        let source = opened_consumers(test_config(), &[&[]]);
        assert_eq!(source.members[0].group_generation(), -1);
    }

    /// A consumer's second offer replaces its first, so it holds one list.
    #[test]
    fn a_second_offer_to_one_consumer_replaces_its_first() {
        let mut source = opened_consumers(test_config(), &[&[]]);
        source
            .on_intent(0, Intent::Assign(tpl_of(&[0])))
            .expect("first offer");
        source
            .on_intent(0, Intent::Assign(tpl_of(&[1])))
            .expect("second offer");
        match &source.members[0].phase {
            Phase::Held(tpl) => {
                let partitions: Vec<i32> = tpl.elements().iter().map(|e| e.partition()).collect();
                assert_eq!(partitions, [1]);
            }
            _ => panic!("expected the second offer held"),
        }
    }

    /// A rebalance error on a consumer drops the offer it held.
    #[test]
    fn a_rebalance_error_discards_a_held_offer() {
        let mut source = opened_consumers(test_config(), &[&[]]);
        source.members[0].phase = Phase::Held(tpl_of(&[0]));
        let _ = source.on_intent(0, Intent::Error(RDKafkaErrorCode::RebalanceInProgress));
        assert!(matches!(source.members[0].phase, Phase::Joining));
    }

    /// A rebalance error is classified by its own consumer's start: an
    /// unknown topic is metadata catching up for a consumer never
    /// assigned, and a deleted topic for one that was.
    #[test]
    fn startup_errors_classify_per_consumer() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[1].saw_first_assignment = false;
        let class = |source: &KafkaSource, k| {
            source
                .rebalance_error(k, RDKafkaErrorCode::UnknownTopicOrPartition)
                .class()
        };
        assert_eq!(class(&source, 0), ErrorClass::Fatal);
        assert_eq!(class(&source, 1), ErrorClass::Retryable);
    }

    /// A watermark goes to the consumer holding its partition live, else
    /// to the one still revoking it, and to none when no consumer owns it.
    #[test]
    fn a_watermark_goes_to_the_owning_consumer() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1), (2, 2)]]);
        revoke_lanes(&mut source, 1, &[2]);
        // Consumer 0 is still revoking partition 1, which consumer 1 holds
        // live: the live holder takes it.
        source.members[0].revoking.insert(LaneId(9), 1);
        assert_eq!(source.owner(PartitionId(0)), Some((0, 0)));
        assert_eq!(source.owner(PartitionId(1)), Some((1, 1)));
        assert_eq!(source.owner(PartitionId(2)), Some((1, 2)));
        assert_eq!(source.owner(PartitionId(3)), None);
        assert_eq!(source.owner(PartitionId(u32::MAX)), None);
    }

    /// A commit whose every watermark is for a partition no consumer owns
    /// stores nothing, succeeds, and says how many it refused.
    #[test]
    fn a_commit_of_only_unowned_partitions_is_refused_with_a_warning() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            source
                .commit(&[(PartitionId(5), 10), (PartitionId(6), 3)])
                .expect("a refusal is not an error");
        });
        assert!(
            lines
                .iter()
                .any(|l| l.contains("refusing to store") && l.contains("refused=2")),
            "{lines:#?}"
        );
    }

    /// A second `open` is a fatal error.
    #[test]
    fn open_twice_is_fatal() {
        let mut source = opened_source(&[]);
        let cp = Checkpointer::new();
        let err = source
            .open(SourceCtx::new(cp.handle()))
            .expect_err("a second open fails");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert_eq!(err.reason(), "open() called twice");
    }

    /// A source used before `open` reports a fatal error from each call
    /// that needs its consumers.
    #[test]
    fn a_source_used_before_open_is_fatal() {
        let mut source =
            KafkaSource::new(test_config(), test_store()).expect("the config validates");
        let polled = source.poll_events(Duration::ZERO).map(|_| ());
        let committed = source.commit(&[(PartitionId(0), 1)]);
        let flushed = source.flush_commits();
        for result in [polled, committed, flushed] {
            let err = result.expect_err("a source used before open fails");
            assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
            assert!(err.reason().contains("before open()"), "{err}");
        }
    }

    /// Accepting the held assignments leaves alone a consumer whose
    /// revocation has not arrived: it keeps its partitions until it is
    /// released.
    #[test]
    fn accepting_held_assignments_leaves_an_unreleased_consumer_alone() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        revoke_lanes(&mut source, 0, &[0]);
        source.members[1].phase = Phase::Held(TopicPartitionList::new());
        match source.accept_held(false) {
            Ok(SourceEvent::Idle) => {}
            other => panic!("expected no lanes, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(0), [0]);
        assert!(matches!(source.members[1].phase, Phase::Assigned));
    }

    /// Accepting held assignments while a consumer is still joining names
    /// it, and accepting with every consumer held names none.
    #[test]
    fn accepting_without_every_consumer_names_the_ones_joining() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Held(TopicPartitionList::new());
        source.members[1].phase = Phase::Joining;
        let partial = spate_test::capture_logs(tracing::Level::WARN, || {
            source.accept_held(false).expect("accept");
        });
        assert!(
            partial
                .iter()
                .any(|l| l.contains("these consumers have none yet")),
            "{partial:#?}"
        );

        for member in &mut source.members {
            member.phase = Phase::Held(TopicPartitionList::new());
        }
        let whole = spate_test::capture_logs(tracing::Level::WARN, || {
            source.accept_held(false).expect("accept");
        });
        assert!(
            !whole
                .iter()
                .any(|l| l.contains("these consumers have none yet")),
            "{whole:#?}"
        );
    }

    /// More than one intent queued on a consumer is logged as a pileup;
    /// a single one is not.
    #[test]
    fn piled_up_intents_are_logged() {
        let source = opened_consumers(test_config(), &[&[], &[]]);
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        let single = spate_test::capture_logs(tracing::Level::WARN, || {
            assert!(source.next_intent().is_some());
        });
        assert!(
            !single.iter().any(|l| l.contains("piled up")),
            "{single:#?}"
        );

        push_intent_to(&source, 1, Intent::Revoke(TopicPartitionList::new()));
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        let piled = spate_test::capture_logs(tracing::Level::WARN, || {
            assert!(source.next_intent().is_some());
        });
        assert!(piled.iter().any(|l| l.contains("piled up")), "{piled:#?}");
    }

    /// A revocation sets every consumer back to joining except one whose
    /// assignment is held. librdkafka queues a held member no revocation,
    /// and its offer still waits for `assign`.
    #[test]
    fn a_revocation_leaves_a_held_assignment_held() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        source.members[1].phase = Phase::Held(TopicPartitionList::new());
        match source.on_intent(0, Intent::Revoke(tpl_of(&[0]))) {
            Ok(SourceEvent::LanesRevoked { .. }) => {}
            other => panic!("expected a revocation, got {other:?}"),
        }
        assert!(matches!(source.members[0].phase, Phase::Joining));
        assert!(matches!(source.members[1].phase, Phase::Held(_)));
    }

    /// `open` refuses a consumer count it cannot allocate with an error
    /// naming the key, after `attach_metrics` with statistics on.
    #[test]
    fn open_refuses_a_count_it_cannot_allocate() {
        let mut config = test_config();
        config.consumers = usize::MAX;
        config.statistics_interval = Duration::from_secs(1);
        let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
        // `attach_metrics` resolves one statistics set per consumer, and
        // leaves a count it cannot allocate for `open` to refuse.
        source.attach_metrics(SourceMetricsCtx::new(Some(runtime_meter(
            MetricRole::Source,
            "orders",
            "source",
        ))));
        let cp = Checkpointer::new();
        match source.open(SourceCtx::new(cp.handle())) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal);
                assert!(e.reason().contains("source.kafka.consumers"), "{e}");
            }
            other => panic!("expected a fatal error naming the key, got {other:?}"),
        }
    }

    /// `topic.client.id` is no librdkafka property, so `open` refuses it
    /// at every consumer count.
    #[test]
    fn topic_client_id_is_refused_at_every_count() {
        for consumers in [1, 2] {
            let mut config = test_config();
            config.consumers = consumers;
            config
                .rdkafka
                .insert("topic.client.id".into(), "app".into());
            let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
            let cp = Checkpointer::new();
            match source.open(SourceCtx::new(cp.handle())) {
                Err(e) => {
                    assert!(e.reason().contains("topic.client.id"), "{e}");
                }
                other => panic!("consumers: {consumers} opened: {other:?}"),
            }
        }
    }

    /// After a rebalance error on one consumer, the drain's commit carries
    /// that consumer's drained watermarks beside another consumer's live
    /// ones. The refused watermarks replay, and the refusal is warned.
    #[test]
    fn a_refusal_beside_owned_watermarks_is_warned() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        push_intent_to(
            &source,
            1,
            Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
        );
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                assert_eq!(lane_ids(&lanes), [1]);
            }
            other => panic!("expected the erroring consumer's lanes revoked, got {other:?}"),
        }
        let quiet = spate_test::capture_logs(tracing::Level::WARN, || {
            let _ = source.commit(&[(PartitionId(0), 9)]);
        });
        assert!(
            !quiet.iter().any(|l| l.contains("refusing to store")),
            "nothing was refused: {quiet:#?}"
        );
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let _ = source.commit(&[(PartitionId(0), 10), (PartitionId(1), 7)]);
        });
        assert!(
            lines
                .iter()
                .any(|l| l.contains("refusing to store") && l.contains("refused=1")),
            "partition 1's refusal was not warned: {lines:#?}"
        );
    }

    /// A consumer reads a member id once the group has assigned it, and none
    /// while its broker refuses connections.
    #[test]
    fn a_group_member_reads_its_member_id() {
        let (_cluster, source, _lanes) = assigned_on_mock(0);
        assert!(source.members[0].has_member_id());
        let (source, _clock) = opened_unassigned(test_config(), 1);
        assert!(!source.members[0].has_member_id());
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
        let lanes = super::queued_rebalance::live_lanes(&mut source);
        (source, lanes)
    }

    /// The first offset `lane` delivers, polling `source` meanwhile.
    fn first_offset(source: &mut KafkaSource, lane: &mut KafkaLane) -> i64 {
        let mut first = None;
        spate_test::wait_until(HANG, "the lane delivers", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            if let Some(mut batch) = lane.poll(1, Duration::from_millis(100)).expect("lane poll") {
                first =
                    spate_core::source::PayloadBatch::next_payload(&mut batch).map(|p| p.offset);
                return true;
            }
            false
        });
        first.expect("a batch with a record")
    }

    /// A mock cluster whose topic `t` holds one record, carrying `headers`
    /// when given.
    fn mock_with_headers(headers: Option<rdkafka::message::OwnedHeaders>) -> MockKafka {
        let cluster = MockKafka::new();
        cluster.create_topic("t", 1, 1).expect("create topic");
        use crate::testutil::raw::{Raw as _, raw_config};
        let producer: rdkafka::producer::BaseProducer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .build()
            .expect("producer");
        let mut record = rdkafka::producer::BaseRecord::<(), _>::to("t")
            .partition(0)
            .payload(&b"v"[..]);
        if let Some(headers) = headers {
            record = record.headers(headers);
        }
        producer.send(record).expect("enqueue");
        rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
        cluster
    }

    /// `pairs` as a produced message's headers, in order.
    fn owned_headers(pairs: &[(&str, Option<&[u8]>)]) -> rdkafka::message::OwnedHeaders {
        pairs.iter().fold(
            rdkafka::message::OwnedHeaders::new(),
            |headers, &(key, value)| headers.insert(rdkafka::message::Header { key, value }),
        )
    }

    /// A source on `cluster`'s topic `t` with `headers` set, opened and
    /// assigned.
    fn reporting(cluster: &MockKafka, headers: bool) -> (KafkaSource, Vec<KafkaLane>) {
        let mut cfg = mock_config("earliest", &[]);
        cfg.headers = headers;
        assigned_from(cluster, cfg, None)
    }

    /// Poll `lane` until a batch carries a record, and return what `read`
    /// takes from that batch.
    fn with_first_batch<T>(
        source: &mut KafkaSource,
        lane: &mut KafkaLane,
        mut read: impl FnMut(&mut crate::lane::KafkaBatch<'_>) -> T,
    ) -> T {
        let mut got = None;
        spate_test::wait_until(HANG, "a batch with a record", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            if let Some(mut batch) = lane
                .poll(64, Duration::from_millis(100))
                .expect("lane poll")
                && batch.messages() > 0
            {
                got = Some(read(&mut batch));
                return true;
            }
            false
        });
        got.expect("a batch with a record")
    }

    /// Each header `attributes` reports, as owned bytes.
    fn headers_of(
        attributes: &spate_core::record::Attributes<'_>,
    ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        attributes
            .headers()
            .map(|h| (h.name.to_vec(), h.value.map(<[u8]>::to_vec)))
            .collect()
    }

    /// The headers the payload tests produce: a repeated name, a null value
    /// and an empty one.
    const PRODUCED: [(&str, Option<&[u8]>); 4] = [
        ("a", Some(b"1")),
        ("b", None),
        ("a", Some(b"2")),
        ("c", Some(b"")),
    ];

    /// With headers on, a payload reports its message's headers in the
    /// order produced, repeats included, a null value apart from an empty
    /// one, and its topic.
    #[test]
    fn headers_and_topic_reach_the_payload() {
        let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
        let (mut source, mut lanes) = reporting(&cluster, true);
        let (headers, last_a, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
            (
                headers_of(&payload.attributes),
                payload
                    .attributes
                    .last("a")
                    .and_then(|h| h.value)
                    .map(<[u8]>::to_vec),
                payload.attributes.topic().map(str::to_owned),
            )
        });
        assert_eq!(
            headers,
            [
                (b"a".to_vec(), Some(b"1".to_vec())),
                (b"b".to_vec(), None),
                (b"a".to_vec(), Some(b"2".to_vec())),
                (b"c".to_vec(), Some(Vec::new())),
            ]
        );
        assert_eq!(last_a, Some(b"2".to_vec()));
        assert_eq!(topic.as_deref(), Some("t"));
    }

    /// With the default config a payload reports its topic and no headers,
    /// and copying its attributes reads no message's header block.
    #[test]
    fn headers_are_off_by_default() {
        let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
        let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
        let (copy, reads) = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
            let copy = spate_core::record::OwnedAttributes::from(payload.attributes);
            (copy, batch.header_reads())
        });
        assert_eq!(
            copy,
            spate_core::record::OwnedAttributes::new().with_topic("t")
        );
        assert_eq!(reads, 0);
    }

    /// A message with no headers reports none, and its topic.
    #[test]
    fn a_message_with_no_headers_reports_its_topic() {
        let cluster = mock_with_headers(None);
        let (mut source, mut lanes) = reporting(&cluster, true);
        let (headers, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
            (
                headers_of(&payload.attributes),
                payload.attributes.topic().map(str::to_owned),
            )
        });
        assert_eq!(headers, []);
        assert_eq!(topic.as_deref(), Some("t"));
    }

    /// A message whose header list librdkafka cannot give is asked once,
    /// however often its headers are read.
    #[test]
    fn a_missing_header_block_is_asked_for_once() {
        let cluster = mock_with_headers(None);
        let (mut source, mut lanes) = reporting(&cluster, true);
        let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let held = batch.held(0);
            assert_eq!(held.header_count(), 0);
            assert_eq!(held.header(0), None);
            assert_eq!(held.header_count(), 0);
            batch.header_reads()
        });
        assert_eq!(reads, 1);
    }

    /// An index at or past the header count reads nothing, including one
    /// that librdkafka's cast to `int` would wrap onto a header.
    #[test]
    fn a_header_index_past_the_count_is_none() {
        let two: [(&str, Option<&[u8]>); 2] = [("a", Some(b"1")), ("b", Some(b"2"))];
        let cluster = mock_with_headers(Some(owned_headers(&two)));
        let (mut source, mut lanes) = reporting(&cluster, true);
        with_first_batch(&mut source, &mut lanes[0], |batch| {
            let held = batch.held(0);
            assert_eq!(held.header(1).map(|h| h.name), Some(&b"b"[..]));
            assert_eq!(held.header(2), None);
            #[cfg(target_pointer_width = "64")]
            assert_eq!(held.header((1 << 32) + 1), None);
            assert_eq!(held.header(usize::MAX), None);
        });
    }

    /// One payload's headers read from several threads at once all agree.
    #[test]
    fn headers_read_from_several_threads_agree() {
        let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
        let (mut source, mut lanes) = reporting(&cluster, true);
        let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
            let attributes = payload.attributes;
            std::thread::scope(|scope| {
                let readers: Vec<_> = (0..4)
                    .map(|_| scope.spawn(move || headers_of(&attributes)))
                    .collect();
                readers
                    .into_iter()
                    .map(|reader| reader.join().expect("reader"))
                    .collect::<Vec<_>>()
            })
        });
        assert!(
            reads
                .iter()
                .all(|read| read.len() == PRODUCED.len() && *read == reads[0])
        );
    }

    /// A lane dropped while it holds messages whose headers were read
    /// closes cleanly, and so does its source.
    #[test]
    fn a_lane_dropped_with_parsed_headers_closes_cleanly() {
        let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
        let (mut source, mut lanes) = reporting(&cluster, true);
        let read = with_first_batch(&mut source, &mut lanes[0], |batch| {
            let payload = spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
            headers_of(&payload.attributes).len()
        });
        assert_eq!(read, PRODUCED.len());
        drop(lanes);
        drop(source);
    }

    /// A source with partition 0's seek refused until the returned flag is
    /// cleared.
    fn refusing_seeks(
        cluster: &MockKafka,
    ) -> (
        KafkaSource,
        Vec<KafkaLane>,
        Arc<AtomicBool>,
        Arc<AtomicUsize>,
    ) {
        let refuse = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let (r, c) = (Arc::clone(&refuse), Arc::clone(&calls));
        let seek: crate::epoch::SeekWith = Box::new(move |list, _| {
            c.fetch_add(1, Ordering::SeqCst);
            if r.load(Ordering::SeqCst) {
                Err(KafkaError::Seek("refused".to_owned()))
            } else {
                Ok(list)
            }
        });
        let (source, lanes) = assigned_seeking(cluster, "earliest", &[], Some(seek));
        (source, lanes, refuse, calls)
    }

    /// A partition whose seek to its commit is refused is not resumed by
    /// the accept or by the runtime's resume, and the first accepted seek
    /// in `poll_events` resumes it unless its runtime pause has reached
    /// the client.
    #[test]
    fn a_refused_seek_holds_its_lane_until_one_is_accepted() {
        let cluster = mock_holding(5);
        commit_positions(&cluster, 2);
        let (mut source, mut lanes, refuse, calls) = refusing_seeks(&cluster);
        let clock = super::freeze(&mut source);
        assert!(source.members[0].validating.contains(&0));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let lane = lanes[0].id();
        source.resume(&[lane]).expect("resume");
        assert!(source.members[0].validating.contains(&0));
        source.poll_events(Duration::ZERO).expect("poll_events");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "the seek is retried");
        assert!(
            source.members[0].validating.contains(&0),
            "a refused retry keeps it waiting"
        );

        // The runtime pauses the lane long enough to reach the client; an
        // accepted seek leaves it paused.
        source.pause(&[lane]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT);
        source.poll_events(Duration::ZERO).expect("poll_events");
        assert_eq!(
            source.members[0].engine_paused.get(&0),
            Some(&EnginePause::Landed)
        );
        refuse.store(false, Ordering::SeqCst);
        source.poll_events(Duration::ZERO).expect("poll_events");
        assert!(source.members[0].validating.is_empty());
        assert_eq!(
            source.members[0].engine_paused.get(&0),
            Some(&EnginePause::Landed)
        );
        assert!(source.members[0].resumable([0]).is_empty());

        source.resume(&[lane]).expect("resume");
        assert!(source.members[0].engine_paused.is_empty());
        assert_eq!(first_offset(&mut source, &mut lanes[0]), 2);
    }

    /// An accepted seek resumes a partition whose runtime pause has not
    /// reached the client, and the pause stays due.
    #[test]
    fn an_accepted_seek_resumes_a_partition_whose_pause_has_not_landed() {
        let cluster = mock_holding(5);
        commit_positions(&cluster, 2);
        let (mut source, mut lanes, refuse, _calls) = refusing_seeks(&cluster);
        super::freeze(&mut source);
        let lane = lanes[0].id();
        source.pause(&[lane]).expect("pause");
        refuse.store(false, Ordering::SeqCst);
        source.poll_events(Duration::ZERO).expect("poll_events");
        assert!(source.members[0].validating.is_empty());
        assert!(matches!(
            source.members[0].engine_paused.get(&0),
            Some(EnginePause::Due { .. })
        ));
        assert_eq!(source.members[0].resumable([0]), vec![0]);
        assert_eq!(first_offset(&mut source, &mut lanes[0]), 2);
    }

    /// A partition whose seek keeps being refused is reported once, when
    /// the refusals have lasted the committed read's bound.
    #[test]
    fn a_seek_refused_for_the_bound_is_reported_once() {
        let cluster = mock_holding(5);
        commit_positions(&cluster, 2);
        let seek: crate::epoch::SeekWith =
            Box::new(|_, _| Err(KafkaError::Seek("refused".to_owned())));
        let (mut source, _lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
        assert!(source.members[0].validating.contains(&0));
        assert_eq!(source.lookup_timeout, Duration::from_secs(10));
        // The refusals began on the real clock just before the freeze.
        let clock = super::freeze(&mut source);
        let mut counts = Vec::new();
        for _ in 0..5 {
            clock.advance(Duration::from_secs(3));
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                source.poll_events(Duration::ZERO).expect("poll_events");
            });
            counts.push(
                lines
                    .iter()
                    .filter(|l| {
                        l.contains("keeps refusing the seek")
                            && l.contains("partition=0")
                            && l.contains("consumer=0")
                    })
                    .count(),
            );
        }
        assert_eq!(counts, [0, 0, 0, 1, 0]);
        assert!(source.members[0].validating.contains(&0));
    }

    /// The runtime's resume of a lane whose seek was
    /// refused leaves its partition paused, so the lane reads nothing
    /// from its commit unchecked while another partition reads.
    #[test]
    fn a_runtime_resume_leaves_a_refused_partition_paused() {
        use crate::client::testing::mark_errors;
        use crate::testutil::raw::{Raw as _, raw_config};
        use spate_core::source::SourceLane as _;
        let cluster = MockKafka::new();
        cluster.create_topic("t", 2, 1).expect("create topic");
        let producer: rdkafka::producer::BaseProducer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .build()
            .expect("producer");
        let send = |partition: i32| {
            producer
                .send(
                    rdkafka::producer::BaseRecord::<(), _>::to("t")
                        .partition(partition)
                        .payload("x"),
                )
                .expect("enqueue");
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
        };
        for _ in 0..5 {
            send(0);
        }
        commit_positions(&cluster, 2);
        // Partition 0's seek is refused; partition 1 has no commit and
        // is not sought.
        let seek: crate::epoch::SeekWith = Box::new(move |mut list, _| {
            mark_errors(&mut list, |_, p| {
                (p == 0).then_some(rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR__STATE)
            });
            Ok(list)
        });
        let (mut source, mut lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
        assert!(source.members[0].validating.contains(&0));
        let at = |p: u32| {
            lanes
                .iter()
                .position(|l| l.partition() == PartitionId(p))
                .expect("lane")
        };
        let (i0, i1) = (at(0), at(1));
        let lane0 = lanes[i0].id();
        source.resume(&[lane0]).expect("resume");
        // Two rounds on partition 1: the fetch after the first carries
        // partition 0 too when it was resumed.
        let mut read0 = false;
        for round in 0..2 {
            send(1);
            spate_test::wait_until(HANG, "partition 1 delivers", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                lanes[i1]
                    .poll(1, Duration::from_millis(100))
                    .expect("lane 1 poll")
                    .is_some()
            });
            if lanes[i0]
                .poll(1, Duration::ZERO)
                .expect("lane 0 poll")
                .is_some()
            {
                read0 = true;
            }
            assert!(
                !read0,
                "round {round}: a partition waiting for its seek was read"
            );
        }
    }

    /// A batch's last epoch reaches the cache the commit reads, so the
    /// watermark past it carries the epoch of the record before it.
    #[test]
    fn a_batch_notes_the_epoch_its_watermark_commits() {
        let (_cluster, mut source, mut lanes) = assigned_on_mock(3);
        assert_eq!(first_offset(&mut source, &mut lanes[0]), 0);
        let shared = Arc::clone(&source.members[0].watermarks[&0]);
        let epoch = shared.epochs.lock().expect("epochs").at(0);
        assert!(epoch >= 0, "the mock sends an epoch with each record");
        assert_eq!(shared.epoch_before(1), epoch);
        assert_eq!(shared.epoch_before(i64::MIN + 1), -1);
    }

    /// A first batch below the committed offset the assignment started at
    /// is logged, naming the partition and both offsets, and recorded for
    /// the lag. A second batch below it logs nothing more.
    #[test]
    fn a_first_batch_below_the_commit_is_logged() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 100);
        let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 0);
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
        });
        let logged: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("first record is below its committed offset"))
            .collect();
        assert_eq!(logged.len(), 1, "{lines:#?}");
        assert!(logged[0].contains(r#"topic="t""#), "{}", logged[0]);
        assert!(logged[0].contains("partition=0"), "{}", logged[0]);
        assert!(logged[0].contains("committed=100"), "{}", logged[0]);
        assert!(logged[0].contains("first=0"), "{}", logged[0]);
        assert!(
            source.members[0].watermarks[&0]
                .read_below
                .load(Ordering::Relaxed),
            "the lane records that it read below its commit"
        );
    }

    /// A first batch at the committed offset logs and records nothing.
    #[test]
    fn a_first_batch_at_the_commit_is_not_logged() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 1);
        let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
        });
        assert!(
            !lines
                .iter()
                .any(|l| l.contains("first record is below its committed offset")),
            "{lines:#?}"
        );
        assert!(
            !source.members[0].watermarks[&0]
                .read_below
                .load(Ordering::Relaxed),
            "a lane that starts at its commit did not read below it"
        );
    }

    /// A lane that started at its commit and is later moved below it, as
    /// librdkafka does when it detects a truncation, records that it read
    /// below its commit.
    #[test]
    fn a_later_batch_below_the_commit_is_recorded() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 1);
        let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
        assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
        source.members[0]
            .consumer
            .seek("t", 0, rdkafka::Offset::Offset(0), HANG)
            .expect("seek below the commit");
        spate_test::wait_until(HANG, "a batch from offset 0", || {
            first_offset(&mut source, &mut lanes[0]) == 0
        });
        assert!(
            source.members[0].watermarks[&0]
                .read_below
                .load(Ordering::Relaxed),
            "the lane records a batch below its commit after the first"
        );
    }

    /// Under `auto.offset.reset: error`, a commit past the log end fails the
    /// lane with a fatal error naming the partition. The mock answers the
    /// commit with the partition's current epoch, so the source seeks to it,
    /// and the leader's answer for that epoch, or a fetch out of range,
    /// makes librdkafka report the reset and stop fetching the partition.
    /// Regression for #1268.
    #[test]
    fn a_reset_under_the_error_policy_is_fatal() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 100);

        let (mut source, mut lanes) = assigned_on(&cluster, "error");
        let mut failed = None;
        spate_test::wait_until(HANG, "the lane's error", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            match lanes[0].poll(1, Duration::from_millis(100)) {
                Err(e) => failed = Some(e),
                Ok(batch) => assert!(batch.is_none(), "no record lies past the end"),
            }
            failed.is_some()
        });
        let e = failed.expect("wait_until returned");
        assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
        assert!(e.reason().contains("partition 0"), "{e}");
    }

    /// Under `auto.offset.reset: error`, a reset librdkafka queues before
    /// the accept builds its lanes fails the lane, naming the partition,
    /// and never `poll_events`. The seek holds the accept until the leader's
    /// answer is queued. Regression for #2567.
    #[test]
    fn a_reset_answered_before_the_lanes_fails_the_lane() {
        type Slot = Arc<std::sync::Mutex<Option<Arc<BaseConsumer<SourceContext>>>>>;
        let cluster = mock_holding(3);
        commit_positions(&cluster, 100);

        let slot: Slot = Arc::default();
        let held = Arc::clone(&slot);
        let seek: crate::epoch::SeekWith = Box::new(move |list, budget| {
            let consumer = held.lock().expect("slot").clone().expect("opened");
            // The length follows the fetch queue's forward, so it counts the
            // answer wherever librdkafka files it. Read before the seek sends
            // its request, it holds neither the seek's barrier nor the answer.
            let queued =
                || crate::client::queued_on_partition(&consumer, "t", 0).expect("partition");
            let before = queued();
            let sought = consumer.seek_partitions(list, budget);
            spate_test::wait_until(HANG, "the leader's answer", || queued() >= before + 2);
            sought
        });
        let cp = spate_core::checkpoint::Checkpointer::new();
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let mut source =
            KafkaSource::new(mock_config("error", &[]), store).expect("the config validates");
        source.seek_with = Some(seek);
        source
            .open(SourceCtx::new(cp.handle()))
            .expect("open the source");
        *slot.lock().expect("slot") = Some(Arc::clone(&source.members[0].consumer));
        let mut lanes = super::queued_rebalance::live_lanes(&mut source);

        let mut failed = None;
        spate_test::wait_until(HANG, "the lane's error", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            match lanes[0].poll(1, Duration::from_millis(100)) {
                Err(e) => failed = Some(e),
                Ok(batch) => assert!(batch.is_none(), "no record lies past the end"),
            }
            failed.is_some()
        });
        let e = failed.expect("wait_until returned");
        assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
        assert!(e.reason().contains("partition 0"), "{e}");
    }

    /// Commit `offset` on partition 0 of `cluster`'s topic `t` for group
    /// `positions`.
    fn commit_positions(cluster: &MockKafka, offset: i64) {
        use crate::testutil::raw::{Raw as _, raw_config};
        use rdkafka::consumer::Consumer as _;
        let committer: rdkafka::consumer::BaseConsumer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "positions")
            .build()
            .expect("committer");
        let mut list = TopicPartitionList::new();
        list.add_partition_offset("t", 0, Offset::Offset(offset))
            .expect("offset");
        committer
            .commit(&list, rdkafka::consumer::CommitMode::Sync)
            .expect("commit");
    }

    /// Write 6 MiB to partition 0 of `cluster`'s topic `t`, past the 5 MiB the
    /// mock keeps of a partition before it drops its oldest message sets, and
    /// return the log's start and end.
    fn write_past_retention(cluster: &MockKafka) -> (i64, i64) {
        use crate::testutil::raw::{Raw as _, raw_config};
        use rdkafka::consumer::Consumer as _;
        let producer: rdkafka::producer::BaseProducer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("linger.ms", "0")
            .build()
            .expect("producer");
        let pad = vec![b'x'; 256 * 1024];
        for _ in 0..24 {
            producer
                .send(
                    rdkafka::producer::BaseRecord::<(), _>::to("t")
                        .partition(0)
                        .payload(&pad),
                )
                .expect("enqueue");
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
        }
        let probe: rdkafka::consumer::BaseConsumer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .build()
            .expect("probe");
        spate_test::wait_for_value(
            spate_test::HANG,
            "a watermark read of t/0",
            || probe.fetch_watermarks("t", 0, Duration::from_secs(10)),
            Result::is_ok,
        )
        .expect("the wait ends on a read")
    }

    /// Serve `source` and poll `lane`, writing one record to partition 0 on
    /// each turn, until the lane hands out an offset past `after`. Returns that
    /// offset and every offset the lane handed out. The writes let a lane that
    /// jumped to the end read something, so it fails on its offset and not on
    /// the hang bound.
    fn first_read_past(
        cluster: &MockKafka,
        source: &mut KafkaSource,
        lane: &mut KafkaLane,
        after: i64,
    ) -> (i64, Vec<i64>) {
        use crate::testutil::raw::{Raw as _, raw_config};
        let producer: rdkafka::producer::BaseProducer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .build()
            .expect("producer");
        let (mut first, mut seen) = (None, Vec::new());
        spate_test::wait_until(HANG, "a record past the start", || {
            producer
                .send(
                    rdkafka::producer::BaseRecord::<(), _>::to("t")
                        .partition(0)
                        .payload("later"),
                )
                .expect("enqueue");
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            if let Some(mut batch) = lane
                .poll(64, Duration::from_millis(100))
                .expect("lane poll")
            {
                for raw in spate_test::drain_batch(&mut batch, 64) {
                    seen.push(raw.offset);
                    if raw.offset > after && first.is_none() {
                        first = Some(raw.offset);
                    }
                }
            }
            first.is_some()
        });
        (first.expect("wait_until returned"), seen)
    }

    /// Under `latest`, a commit below the log start resumes at the log start,
    /// so the records the log still holds are read. Regression for #1713.
    #[test]
    fn a_commit_below_the_log_start_resumes_at_the_log_start() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 1);
        let (low, high) = write_past_retention(&cluster);
        assert!(low > 1, "the log start {low} has not passed the commit");

        let (mut source, mut lanes) = assigned_on(&cluster, "latest");
        let (first, _) = first_read_past(&cluster, &mut source, &mut lanes[0], -1);
        assert_eq!(
            first, low,
            "log {low}..{high}: the lane did not resume at the log start"
        );
    }

    /// Under `latest`, a running lane whose fetch position falls below the log
    /// start while it lags resumes at the log start. Regression for #1713.
    #[test]
    fn a_lagging_lane_resumes_at_the_log_start() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 0);
        // The fetcher stops while one message waits in the partition's queue.
        let (mut source, mut lanes) =
            assigned_with(&cluster, "latest", &[("queued.min.messages", "1")]);
        // Offset 0 alone, so 1 and 2 stay queued and the fetch position stays
        // at 3 while the log start moves.
        let mut seen = Vec::new();
        spate_test::wait_until(HANG, "offset 0", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            if let Some(mut batch) = lanes[0]
                .poll(1, Duration::from_millis(100))
                .expect("lane poll")
            {
                for raw in spate_test::drain_batch(&mut batch, 1) {
                    seen.push(raw.offset);
                }
            }
            !seen.is_empty()
        });
        assert_eq!(seen, [0]);
        let (low, high) = write_past_retention(&cluster);
        assert!(
            low > 3,
            "the log start {low} has not passed the fetch position"
        );

        let (first, seen) = first_read_past(&cluster, &mut source, &mut lanes[0], 2);
        assert_eq!(
            first, low,
            "log {low}..{high}, read {seen:?}: the lagging lane did not resume at the log start"
        );
    }

    /// Under `latest`, a commit past the log end resumes at the log start.
    #[test]
    fn a_commit_past_the_log_end_resumes_at_the_log_start() {
        let cluster = mock_holding(3);
        commit_positions(&cluster, 100);
        let (mut source, mut lanes) = assigned_on(&cluster, "latest");
        let (first, _) = first_read_past(&cluster, &mut source, &mut lanes[0], -1);
        assert_eq!(first, 0, "the lane did not resume at the log start");
    }

    /// Serve `source` and poll `lane` until the lane issues a batch.
    fn read_the_record(source: &mut KafkaSource, lane: &mut KafkaLane) {
        spate_test::wait_until(HANG, "the record", || {
            source
                .poll_events(Duration::from_millis(10))
                .expect("poll_events");
            lane.poll(1, Duration::from_millis(100))
                .expect("lane poll")
                .is_some()
        });
    }

    /// The offset a lane would read for partition 0 of member 0.
    fn position_of(source: &KafkaSource) -> Offset {
        let mut list = TopicPartitionList::with_capacity(1);
        list.add_partition("t", 0);
        crate::client::read_position(&source.members[0].consumer, &mut list).0
    }

    /// A fresh assignment's position reads `Invalid` until an op is served,
    /// so an empty return ahead of any read retires nothing.
    #[test]
    fn the_position_reads_invalid_before_any_op() {
        let (_cluster, source, _lanes) = assigned_on_mock(1);
        assert_eq!(position_of(&source), Offset::Invalid);
    }

    /// A reassigned partition drops the refused seek left from its
    /// assignment before: a refused one waits to seek the new commit, and
    /// after an accepted one nothing holds the partition paused.
    #[test]
    fn a_reassign_drops_the_refused_seek_before_it() {
        let cluster = mock_holding(5);
        commit_positions(&cluster, 2);
        let refuse = Arc::new(AtomicBool::new(true));
        let r = Arc::clone(&refuse);
        let seek: crate::epoch::SeekWith = Box::new(move |list, _| {
            if r.load(Ordering::SeqCst) {
                Err(KafkaError::Seek("refused".to_owned()))
            } else {
                Ok(list)
            }
        });
        let (mut source, lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
        assert!(source.members[0].validating.contains(&0));
        drop(lanes);
        let reassign = |source: &mut KafkaSource| {
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition("t", 0);
            let mut prepared = Prepared::assigning(tpl.clone());
            prepared
                .seek
                .add_partition_offset("t", 0, Offset::Offset(3))
                .expect("list entry");
            set_epoch(&mut prepared.seek, "t", 0, 0);
            let until = source.clock.now() + Duration::from_secs(10);
            source
                .accept_assignment(0, &tpl, &prepared, until)
                .expect("accept")
        };

        // Refused again: the retry seeks the new commit.
        drop(reassign(&mut source));
        let list = source.members[0]
            .validating
            .seek_list(|p| ("t".to_owned(), *p));
        let seeks: Vec<(i32, Offset)> = list
            .elements()
            .iter()
            .map(|e| (e.partition(), e.offset()))
            .collect();
        assert_eq!(seeks, [(0, Offset::Offset(3))]);

        // Accepted: nothing waits, so the accept resumes the partition.
        refuse.store(false, Ordering::SeqCst);
        drop(reassign(&mut source));
        assert!(source.members[0].validating.is_empty());
        assert_eq!(source.members[0].resumable([0]), [0]);
    }

    /// Accepting an assignment leaves no position from the one before it on
    /// the client, so a new lane cannot retire offsets through a stale
    /// position. The lane dropped while holding messages closes cleanly.
    #[test]
    fn a_reassign_leaves_no_earlier_position() {
        let (_cluster, mut source, mut lanes) = assigned_on_mock(1);
        read_the_record(&mut source, &mut lanes[0]);
        assert_eq!(position_of(&source), Offset::Offset(1));
        drop(lanes);

        let tpl = {
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition("t", 0);
            tpl
        };
        let now = source.clock.now();
        let lanes = source
            .accept_assignment(0, &tpl, &Prepared::assigning(tpl.clone()), now)
            .expect("accept");
        assert_eq!(position_of(&source), Offset::Invalid);
        drop(lanes);
    }

    /// A partition the member no longer holds gives up its watermark, and one
    /// it holds keeps it.
    #[test]
    fn a_partition_no_longer_held_gives_up_its_watermark() {
        let (_cluster, mut source, _lanes) = assigned_on_mock(0);
        source.members[0]
            .watermarks
            .insert(7, Arc::new(Shared::new(None, -1)));

        source.prune_partition_series();

        let held: Vec<i32> = source.members[0].watermarks.keys().copied().collect();
        assert_eq!(held, [0]);
    }

    /// Produce one record to partition 0 of `topic` on `cluster`.
    fn produce_one(cluster: &MockKafka, topic: &str) {
        produce_to(cluster.bootstrap_servers(), topic, 0);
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

    /// A record on the main queue ends the source, and the commits that
    /// follow store nothing for its partition, even for a later record that
    /// a lane read. A partition whose queue was never split delivers on the
    /// main queue. Regression for #3087.
    #[test]
    fn a_main_queue_record_ends_the_source() {
        use spate_core::checkpoint::AckSet;
        use spate_core::source::{PayloadBatch as _, SourceLane as _};
        let (cluster, mut source, _lanes) = assigned_on_mock(0);
        cluster.create_topic("unsplit", 1, 1).expect("create topic");
        produce_one(&cluster, "unsplit");
        source.config.topic = "unsplit".to_owned();
        let consumer = Arc::clone(&source.members[0].consumer);
        consumer.assign(&from_the_start("unsplit")).expect("assign");

        let mut failed = None;
        spate_test::wait_until(HANG, "the fatal error", || {
            failed = source.poll_events(Duration::from_millis(100)).err();
            failed.is_some()
        });
        let e = failed.expect("wait_until returned");
        assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
        assert!(e.reason().contains("offset 0 of partition 0"), "{e}");

        let queue = consumer
            .split_partition_queue("unsplit", 0)
            .expect("partition queue");
        produce_one(&cluster, "unsplit");
        let mut cp = Checkpointer::new();
        cp.begin_epoch(&[PartitionId(0)], 1);
        let mut position = TopicPartitionList::new();
        position.add_partition("unsplit", 0);
        let mut lane = KafkaLane::new(
            LaneId(0),
            PartitionId(0),
            queue,
            Arc::clone(&consumer),
            cp.handle(),
            position,
            Arc::new(Shared::new(None, -1)),
            Report::new(false, "unsplit"),
        );
        let mut read = None;
        spate_test::wait_until(HANG, "the later record", || {
            // Ahead of the record, the lane can return a batch with no
            // payload that retires offset 0. It is acknowledged too.
            if let Some(mut batch) = lane.poll(1, Duration::from_millis(100)).expect("poll") {
                read = batch.next_payload().map(|p| p.offset);
                batch.ack().accept_for_test();
                let mut acks = AckSet::new();
                acks.push(batch.ack().clone());
                acks.deliver();
            }
            read.is_some()
        });
        assert_eq!(read, Some(1));
        cp.drain();
        let watermarks = cp.take_watermarks();
        assert_eq!(watermarks, [(PartitionId(0), 2)]);

        source.commit(&watermarks).expect("commit");
        source.flush_commits().expect("flush");
        let committed = consumer
            .committed_offsets(from_the_start("unsplit"), HANG)
            .expect("committed offsets");
        assert_eq!(committed.elements()[0].offset(), Offset::Invalid);
    }

    /// The call that takes a record off one consumer's main queue still
    /// polls the consumers after it.
    #[test]
    fn a_main_queue_record_leaves_the_next_consumer_served() {
        let cluster = MockKafka::new();
        cluster.create_topic("orders", 1, 1).expect("create topic");
        cluster.refuse_joins();
        produce_one(&cluster, "orders");
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let (mut source, _clock) = opened_unassigned_over(test_config(), store, 2);
        source.members[0]
            .consumer
            .assign(&from_the_start("orders"))
            .expect("assign");

        spate_test::wait_until(HANG, "the fatal error", || {
            source.poll_start = 0;
            source.injected_poll_error = Some((1, transport_failure()));
            source
                .poll_events(Duration::from_millis(10))
                .is_err_and(|e| e.class() == ErrorClass::Fatal)
        });
        assert!(
            source.injected_poll_error.is_none(),
            "consumer 1 was not polled"
        );
    }

    /// Leaves the group, so the test delivers the assignments itself, and
    /// discards what each client reported while it was subscribed.
    fn leave_the_group(source: &KafkaSource) {
        for member in &source.members {
            member.consumer.unsubscribe();
            while member.consumer.poll(Duration::ZERO).is_some() {}
        }
    }

    /// Assigns partition 0 to consumer 0 and `partition` to consumer 1,
    /// whose offer is accepted first and then drained and assigned again.
    /// Returns consumer 1's lane.
    fn reassigned(source: &mut KafkaSource, clock: &TestClock, partition: i32) -> KafkaLane {
        use spate_core::source::SourceLane as _;
        push_intent_to(source, 1, Intent::Assign(tpl_of(&[partition])));
        let _ = source.poll_events(Duration::ZERO);
        clock.advance(ASSIGN_HOLD);
        let first = source.poll_events(Duration::ZERO);
        let Ok(SourceEvent::LanesAssigned(first)) = first else {
            panic!("expected the held assignment, got {first:?}");
        };
        push_intent_to(source, 0, Intent::Assign(tpl_of(&[0])));
        let revoked = source.poll_events(Duration::ZERO);
        assert!(
            matches!(revoked, Ok(SourceEvent::LanesRevoked { .. })),
            "{revoked:?}"
        );
        drop(first);
        let second = source.poll_events(Duration::ZERO);
        let Ok(SourceEvent::LanesAssigned(lanes)) = second else {
            panic!("expected the reassignment, got {second:?}");
        };
        lanes
            .into_iter()
            .find(|l| l.partition() == PartitionId(partition as u32))
            .expect("consumer 1's lane")
    }

    /// [`first_offset`], where a client with no metadata for the partition
    /// reports retryable errors first.
    fn first_offset_past_errors(source: &mut KafkaSource, lane: &mut KafkaLane) -> i64 {
        use spate_core::source::{PayloadBatch as _, SourceLane as _};
        let mut read = None;
        spate_test::wait_until(HANG, "the lane's first record", || {
            if let Err(e) = source.poll_events(Duration::from_millis(20)) {
                assert_ne!(e.class(), ErrorClass::Fatal, "{e}");
            }
            if let Ok(Some(mut batch)) = lane.poll(1, Duration::from_millis(20)) {
                read = batch.next_payload().map(|p| p.offset);
            }
            read.is_some()
        });
        read.expect("wait_until returned")
    }

    /// A partition assigned twice before the client has its metadata is
    /// read through its lane. The mock answers the topic's metadata with an
    /// error until the second assignment, so the client knows no partition
    /// of it before then.
    #[test]
    fn a_reassigned_partition_without_metadata_reaches_its_lane() {
        use rdkafka::types::RDKafkaRespErr;
        let cluster = MockKafka::new();
        cluster.refuse_joins();
        cluster.create_topic("orders", 2, 1).expect("create topic");
        cluster
            .topic_error(
                "orders",
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE,
            )
            .expect("topic error");
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let (mut source, clock) = opened_unassigned_over(test_config(), store, 2);
        leave_the_group(&source);
        let mut lane = reassigned(&mut source, &clock, 1);
        cluster
            .topic_error("orders", RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR)
            .expect("clear the topic error");
        produce_to(cluster.bootstrap_servers(), "orders", 1);
        assert_eq!(first_offset_past_errors(&mut source, &mut lane), 0);
    }

    /// A partition added to a topic the client already knows, and assigned
    /// twice before the client has metadata for it, is read through its
    /// lane. The mock cannot add a partition to a topic.
    #[test]
    #[ignore = "requires Docker"]
    fn real_broker_an_added_partition_reaches_its_lane_after_a_reassign() {
        use crate::testutil::raw::{Raw as _, raw_config};
        use rdkafka::admin::{
            AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication,
        };
        use rdkafka::client::DefaultClientContext;
        use spate_test_support::{KafkaBroker, SingleBroker, create_topics};
        let kafka = SingleBroker::start(KafkaBroker::selected()).expect("broker");
        let brokers = kafka.bootstrap().to_owned();
        let topic = NewTopic::new("orders", 1, TopicReplication::Fixed(1));
        create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let (mut source, clock) =
            opened_unassigned_over(test_config(), KafkaStoreConfig::new(&brokers), 2);
        leave_the_group(&source);
        for member in &source.members {
            member
                .consumer
                .client()
                .fetch_metadata(Some("orders"), HANG)
                .expect("metadata");
            spate_test::wait_until(HANG, "the group coordinator", || {
                member
                    .consumer
                    .committed_offsets(from_the_start("orders"), Duration::from_secs(5))
                    .is_ok()
            });
        }
        let admin: AdminClient<DefaultClientContext> = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .expect("admin");
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let added = io
            .block_on(
                admin.create_partitions(&[NewPartitions::new("orders", 2)], &AdminOptions::new()),
            )
            .expect("add a partition");
        assert!(added.iter().all(Result::is_ok), "{added:?}");

        let mut lane = reassigned(&mut source, &clock, 1);
        produce_to(&brokers, "orders", 1);
        assert_eq!(first_offset_past_errors(&mut source, &mut lane), 0);
    }

    /// A disowned partition leaves both sets that `commit` reads, and the
    /// other partitions stay.
    #[test]
    fn a_disowned_partition_is_not_committable() {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        source.members[0].revoking.insert(LaneId(2), 0);
        source.members[0].revoking.insert(LaneId(3), 2);
        source.members[0].disown(0);
        assert_eq!(sorted(source.committable_partitions(0)), [1, 2]);
    }

    /// A store that librdkafka refuses for one partition of the list,
    /// while it accepts the others, fails the commit as retryable and
    /// names the partition.
    #[test]
    fn a_refused_element_fails_the_commit() {
        let mut cfg = test_config();
        // Bounds the close, which tries to commit the stored offset.
        cfg.rdkafka
            .insert("session.timeout.ms".into(), "6000".into());
        let mut source = opened_consumers(cfg, &[&[(0, 0), (1, 1)]]);
        // librdkafka holds partition 0 only; the source believes it owns both.
        source.members[0]
            .consumer
            .assign(&tpl_of(&[0]))
            .expect("local assign");
        match source.commit(&[(PartitionId(0), 5), (PartitionId(1), 5)]) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Retryable);
                assert!(e.reason().contains("partition 1"), "{e}");
            }
            other => panic!("expected the refused element to fail the commit, got {other:?}"),
        }
    }

    /// A consumer poll's `UnknownTopicOrPartition` is retryable before the
    /// consumer's first assignment and fatal after it.
    #[test]
    fn unknown_topic_is_fatal_only_after_the_first_assignment() {
        for (started, class) in [(false, ErrorClass::Retryable), (true, ErrorClass::Fatal)] {
            let mut source = opened_consumers(test_config(), &[&[]]);
            source.members[0].saw_first_assignment = started;
            source.injected_poll_error = Some((
                0,
                rdkafka::error::KafkaError::MessageConsumption(
                    RDKafkaErrorCode::UnknownTopicOrPartition,
                ),
            ));
            let err = source
                .poll_events(Duration::ZERO)
                .expect_err("the poll error");
            assert_eq!(err.class(), class, "started {started}: {err}");
            assert!(err.reason().starts_with("consumer poll"), "{err}");
        }
    }

    /// A store that librdkafka refuses for every partition of the list
    /// fails the commit as retryable.
    #[test]
    fn a_store_refused_for_every_partition_fails_the_commit() {
        // librdkafka holds no partition; the source believes it owns 0.
        let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
        let err = source
            .commit(&[(PartitionId(0), 5)])
            .expect_err("a store of an unassigned partition fails");
        assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
        assert!(
            spate_core::error::chain(&err).contains("store offsets: "),
            "{err}"
        );
    }

    /// A rebalance error on one consumer while another keeps its lanes
    /// opens no assignment deadline, since the source still holds
    /// partitions.
    #[test]
    fn an_error_beside_live_lanes_opens_no_deadline() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        push_intent_to(
            &source,
            1,
            Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
        );
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::LanesRevoked { .. })
        ));
        assert!(
            source.assignment_wait.is_none(),
            "consumer 0 still holds partition 0"
        );
    }

    /// A transport failure as a consumer poll returns it.
    fn transport_failure() -> rdkafka::error::KafkaError {
        rdkafka::error::KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure)
    }

    /// A call whose consumer poll returns a retryable error still acts on
    /// another consumer's queued assignment, and reports the poll error
    /// when holding that assignment yields no event. Regression for #1673.
    #[test]
    fn a_poll_error_does_not_leave_the_intent_queued() {
        let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
        for member in &mut source.members {
            member.phase = Phase::Joining;
        }
        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        source.injected_poll_error = Some((1, transport_failure()));

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                assert!(e.reason().starts_with("consumer poll"), "{e}");
            }
            other => panic!("expected the poll error, got {other:?}"),
        }
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
    }

    /// A revocation acted on in a call whose consumer poll returns a
    /// retryable error is returned in place of that error, so the runtime
    /// drains the lanes before they are released. Regression for #1673.
    #[test]
    fn a_revocation_beside_a_poll_error_is_surfaced() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));
        source.injected_poll_error = Some((1, transport_failure()));

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                assert_eq!(lane_ids(&lanes), [0]);
            }
            other => panic!("expected lane 0 revoked, got {other:?}"),
        }
        assert!(
            source.injected_poll_error.is_none() && source.last_consumer_error.is_some(),
            "the call polled the injected error"
        );
    }

    /// The drain that settling held assignments starts is returned in
    /// place of a retryable poll error in the same call.
    #[test]
    fn an_epoch_drain_beside_a_poll_error_is_surfaced() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        source.injected_poll_error = Some((0, transport_failure()));

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                assert_eq!(lane_ids(&lanes), [0]);
            }
            other => panic!("expected the live lanes drained, got {other:?}"),
        }
        assert!(
            source.injected_poll_error.is_none(),
            "the call polled the error"
        );
    }

    /// An error from settling the held assignments is reported in place
    /// of a retryable poll error in the same call.
    #[test]
    fn a_settle_error_beside_a_poll_error_is_reported() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Held(tpl_of(&[3]));
        source.members[1].phase = Phase::Held(tpl_of(&[1, 3]));
        source.members[0].generation = Some(7);
        source.members[1].generation = Some(7);
        source.injected_poll_error = Some((1, transport_failure()));

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("partition 3"), "{e}");
            }
            other => panic!("expected the settle error, got {other:?}"),
        }
    }

    /// A fatal consumer poll error is reported by the call that polled
    /// it, before that call acts on a queued assignment.
    #[test]
    fn a_fatal_poll_error_beside_a_queued_intent_is_reported() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        source.members[0].phase = Phase::Joining;
        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        source.injected_poll_error = Some((
            1,
            rdkafka::error::KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::FencedInstanceId),
        ));

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            }
            other => panic!("expected the fatal poll error, got {other:?}"),
        }
        assert!(
            matches!(source.members[0].phase, Phase::Joining),
            "the assignment was acted on"
        );
    }

    /// A rebalance error acted on in a call whose consumer poll returns a
    /// retryable error is reported in place of that error.
    #[test]
    fn a_rebalance_error_beside_a_poll_error_is_reported() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        push_intent_to(
            &source,
            0,
            Intent::Error(RDKafkaErrorCode::GroupAuthorizationFailed),
        );
        source.injected_poll_error = Some((1, transport_failure()));

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("rebalance error"), "{e}");
            }
            other => panic!("expected the rebalance error, got {other:?}"),
        }
    }

    /// The hold runs from the first held assignment of a rebalance, and a
    /// later consumer's assignment does not extend it.
    #[test]
    fn a_later_assignment_does_not_extend_the_hold() {
        let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
        let clock = freeze(&mut source);
        for member in &mut source.members {
            member.phase = Phase::Joining;
        }
        push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));

        clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
        push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Held(_)));
        assert!(matches!(source.members[1].phase, Phase::Held(_)));

        // The clock is at the end of the first hold. A hold measured from
        // consumer 1's assignment would still be running.
        clock.advance(Duration::from_millis(1));
        poll_quiet(&mut source);
        assert!(matches!(source.members[0].phase, Phase::Assigned));
        assert!(matches!(source.members[1].phase, Phase::Assigned));
        assert!(matches!(source.members[2].phase, Phase::Joining));
    }

    /// The source's `Debug` names its consumer count and live lanes.
    #[test]
    fn debug_names_the_consumers_and_lanes() {
        let source = opened_consumers(test_config(), &[&[(0, 0), (1, 1)], &[(2, 2)]]);
        let shown = format!("{source:?}");
        assert!(shown.contains("consumers: 2"), "{shown}");
        assert!(shown.contains("lanes: 3"), "{shown}");
    }

    /// Each consumer publishes lag only for its own partitions: the other
    /// consumer's snapshot carries the partition too, with the stale
    /// figure it last saw, and must not overwrite the owner's.
    #[test]
    fn lag_comes_from_the_owning_consumer_only() {
        for owner in [0, 1] {
            let component = spate_test::unique_name("source");
            let rendered = spate_test::render_metrics(|| {
                let lanes: [&[(u32, i32)]; 2] = if owner == 0 {
                    [&[(0, 0)], &[]]
                } else {
                    [&[], &[(0, 0)]]
                };
                let mut source = opened_consumers(test_config(), &lanes);
                source.metrics = Some(Arc::new(SourceMetrics::new(
                    &spate_core::metrics::ComponentLabels::new(
                        "orders",
                        component.clone(),
                        "kafka",
                    ),
                )));
                for (k, member) in source.members.iter().enumerate() {
                    let lag = if k == owner { 5 } else { 100 };
                    let mut snapshot = parked(&[0]);
                    for p in snapshot
                        .topics
                        .get_mut("orders")
                        .unwrap()
                        .partitions
                        .values_mut()
                    {
                        p.consumer_lag = lag;
                    }
                    *member.consumer.context().stats.lock().unwrap() = Some(Box::new(snapshot));
                }
                source.publish_stats().expect("no partition is misplaced");
            });
            let series = format!(
                r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 5"#
            );
            assert!(rendered.contains(&series), "owner {owner}:\n{rendered}");
        }
    }

    /// A partition back on a consumer that committed it during an earlier
    /// assignment: librdkafka still measures from that old commit, while
    /// the group has since committed the partition to its end.
    /// Regression for #1774.
    #[test]
    fn lag_on_a_returned_partition_is_measured_from_its_assignment_commit() {
        let component = spate_test::unique_name("source");
        let rendered = spate_test::render_metrics(|| {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
            source.metrics = Some(Arc::new(SourceMetrics::new(
                &spate_core::metrics::ComponentLabels::new("orders", component.clone(), "kafka"),
            )));
            source.members[0]
                .watermarks
                .insert(0, Arc::new(Shared::new(Some(10_000), -1)));
            let mut snapshot = parked(&[0]);
            for p in snapshot
                .topics
                .get_mut("orders")
                .unwrap()
                .partitions
                .values_mut()
            {
                p.committed_offset = 5_000;
                p.hi_offset = 10_000;
                p.ls_offset = 10_000;
                p.consumer_lag = 5_000;
            }
            *source.members[0].consumer.context().stats.lock().unwrap() = Some(Box::new(snapshot));
            source.publish_stats().expect("no partition is misplaced");
        });
        let series = format!(
            r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 0"#
        );
        assert!(rendered.contains(&series), "{rendered}");
    }

    /// A partition that moved from one consumer to another is released
    /// from the first consumer's series and kept in the second's.
    #[test]
    fn the_prune_releases_a_partition_that_moved_between_consumers() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            for (k, member) in source.members.iter_mut().enumerate() {
                let meter = runtime_meter(MetricRole::Source, "moved", "source");
                member.stats = Some(
                    crate::metrics::KafkaConsumerStatsMetrics::for_source_consumer(
                        meter,
                        true,
                        Some(k),
                    ),
                );
            }
            let owned = source.members[0].live_partition_ids();
            source.members[0]
                .stats
                .as_mut()
                .unwrap()
                .update(&parked(&[0]), "orders", &owned);

            // Partition 0 moves to consumer 1.
            source.members[0].assignment.clear();
            source.members[1].assignment.insert(LaneId(5), 0);
            let owned = source.members[1].live_partition_ids();
            source.members[1]
                .stats
                .as_mut()
                .unwrap()
                .update(&parked(&[0]), "orders", &owned);
            source.prune_partition_series();
        });
        let rendered = handle.render();
        let std = r#"pipeline="moved",component="source",component_type="kafka""#;
        for (client, value) in [("consumer-0", 0), ("consumer-1", 1)] {
            let series = format!(
                r#"spate_kafka_source_partition_not_fetching{{{std},client="{client}",partition="0"}} {value}"#
            );
            assert!(rendered.contains(&series), "{series}:\n{rendered}");
        }
    }
}

/// Dropping the source while its consumer's assignment is held returns.
/// Consumer close completes a held assignment on its own. Every
/// committed-offset lookup fails, so under `latest` the offer stays held
/// for a retry.
#[test]
fn dropping_with_a_held_assignment_returns() {
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockKafka::new();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN; 1000],
    );
    let mut cfg = test_config();
    cfg.group_id = "drop-held".into();
    cfg.rdkafka = std::collections::BTreeMap::from([
        ("auto.offset.reset".to_string(), "latest".to_string()),
        ("session.timeout.ms".to_string(), "6000".to_string()),
    ]);
    let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    spate_test::wait_until(HANG, "an assignment held", || {
        let _ = source.poll_events(Duration::from_millis(50));
        source
            .members
            .iter()
            .any(|m| matches!(m.phase, Phase::Held(_)))
    });
    crate::testutil::assert_returns(
        cluster,
        HANG,
        "dropping the source with an assignment held",
        move || drop(source),
    );
}

/// The broker calls one accept or one commit flush makes at sixteen
/// consumers, read on a frozen clock that the hook moves by what each call
/// costs.
mod accept_bounds {
    use super::*;
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use std::sync::Mutex;

    const CONSUMERS: usize = 16;

    type Calls = Arc<Mutex<Vec<BrokerCall>>>;

    /// A mock cluster with one `orders` partition per consumer, on which no
    /// group forms. No test here needs a group: the start commit's test sets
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

    /// The end read and the seek of an accept get what the lookup left of
    /// its one bound: a seek with time left gets that time, and none is
    /// sent once the bound is spent, which leaves the partition waiting.
    #[test]
    fn the_end_read_and_the_seek_get_what_the_lookup_left() {
        let secs = Duration::from_secs;
        for (listing_cost, seek) in [(secs(0), Some(secs(6))), (secs(6), None)] {
            let cluster = mock_without_a_group();
            produce_orders(&cluster, 5);
            let (mut source, _clock, recorded) =
                recording(&cluster, "earliest", 1, move |call| match call {
                    BrokerCall::Lookup { .. } => secs(4),
                    BrokerCall::Listing { .. } => listing_cost,
                    _ => Duration::ZERO,
                });
            source.seek_with = Some(Box::new(|list, _| Ok(list)));
            commit_orders(&cluster, &source.config.group_id, 2);
            let until = source.clock.now() + source.lookup_timeout;
            let offers = [(0, tpl_of(&[0]))];
            let starts = source
                .prepare_starts(&offers, until)
                .expect("no fatal")
                .expect("a start");
            assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
            source
                .accept_assignment(0, &offers[0].1, &starts[0], until)
                .expect("accept");
            let mut want = vec![
                BrokerCall::Lookup {
                    k: 0,
                    budget: secs(10),
                },
                BrokerCall::Listing {
                    k: 0,
                    budget: secs(6),
                },
            ];
            want.extend(seek.map(|budget| BrokerCall::Seek { k: 0, budget }));
            assert_eq!(calls(&recorded), want);
            assert_eq!(source.members[0].validating.contains(&0), seek.is_none());
        }
    }

    /// Under `error`, a commit with an epoch is sought with no end read,
    /// since the end cannot change its start.
    #[test]
    fn the_error_policy_seeks_with_no_end_read() {
        let cluster = mock_without_a_group();
        produce_orders(&cluster, 5);
        let (mut source, _clock, recorded) = recording(&cluster, "error", 1, |_| Duration::ZERO);
        commit_orders(&cluster, &source.config.group_id, 2);
        let until = source.clock.now() + source.lookup_timeout;
        let starts = source
            .prepare_starts(&[(0, tpl_of(&[0]))], until)
            .expect("no fatal")
            .expect("a start");
        assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
        assert_eq!(
            calls(&recorded),
            [BrokerCall::Lookup {
                k: 0,
                budget: source.lookup_timeout,
            }]
        );
    }

    /// Under `latest`, a partition whose commit carries an epoch is sought
    /// to its commit when its end cannot be read, by a failed listing or
    /// with no time left, and the offers are not retried: only an
    /// uncommitted partition needs its end.
    #[test]
    fn a_committed_partition_is_sought_when_its_end_cannot_be_read() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let secs = Duration::from_secs;
        for (lookup_cost, refused) in [(secs(10), false), (secs(0), true)] {
            let cluster = mock_without_a_group();
            produce_orders(&cluster, 5);
            let (mut source, _clock, recorded) =
                recording(&cluster, "latest", 1, move |call| match call {
                    BrokerCall::Lookup { .. } => lookup_cost,
                    _ => Duration::ZERO,
                });
            commit_orders(&cluster, &source.config.group_id, 2);
            if refused {
                cluster.request_errors(
                    RDKafkaApiKey::ListOffsets,
                    &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
                );
            }
            let until = source.clock.now() + source.lookup_timeout;
            let mut starts = Vec::new();
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                starts = source
                    .prepare_starts(&[(0, tpl_of(&[0]))], until)
                    .expect("no fatal")
                    .expect("a start, with no retry");
            });
            assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
            let unread: Vec<&String> = lines
                .iter()
                .filter(|l| l.contains("reading end offsets failed"))
                .collect();
            assert_eq!(unread.len(), 1, "{lines:#?}");
            assert!(unread[0].contains("consumer=0"), "{}", unread[0]);
            let listed = calls(&recorded)
                .iter()
                .any(|c| matches!(c, BrokerCall::Listing { .. }));
            assert_eq!(listed, refused, "a lookup that took {lookup_cost:?}");
        }
    }

    /// Produce `n` records to partition 0 of `cluster`'s topic `orders`.
    fn produce_orders(cluster: &MockKafka, n: usize) {
        use crate::testutil::raw::{Raw as _, raw_config};
        let producer: rdkafka::producer::BaseProducer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .build()
            .expect("producer");
        for _ in 0..n {
            producer
                .send(
                    rdkafka::producer::BaseRecord::<(), _>::to("orders")
                        .partition(0)
                        .payload(&b"r"[..]),
                )
                .expect("enqueue");
        }
        rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
    }

    /// Commit `offset` on partition 0 of `cluster`'s topic `orders` for
    /// `group`.
    fn commit_orders(cluster: &MockKafka, group: &str, offset: i64) {
        use crate::testutil::raw::{Raw as _, raw_config};
        let committer: BaseConsumer = raw_config()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", group)
            .build()
            .expect("committer");
        let mut list = TopicPartitionList::new();
        list.add_partition_offset("orders", 0, Offset::Offset(offset))
            .expect("offset");
        committer
            .commit(&list, rdkafka::consumer::CommitMode::Sync)
            .expect("commit");
    }

    /// One offer per consumer, of the partition with its index.
    fn offers() -> Vec<(usize, TopicPartitionList)> {
        (0..CONSUMERS)
            .map(|k| (k, tpl_of(&[i32::try_from(k).expect("partition")])))
            .collect()
    }

    fn calls(recorded: &Calls) -> Vec<BrokerCall> {
        recorded.lock().expect("calls").clone()
    }

    /// The lookups of one accept under `earliest` share one
    /// `crate::client::COMMITTED_LOOKUP_MAX`: once it is spent, the consumers left make
    /// none, so a slow coordinator holds the controller thread for one bound
    /// whatever the consumer count.
    #[test]
    fn the_lookups_of_one_accept_share_one_bound() {
        let cluster = mock_without_a_group();
        let (mut source, _clock, recorded) =
            recording(&cluster, "earliest", CONSUMERS, |_| Duration::from_secs(4));
        let starts = source
            .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
            .expect("no fatal")
            .expect("earliest leaves a start it cannot read to librdkafka");
        assert_eq!(starts.len(), CONSUMERS);
        let secs = Duration::from_secs;
        assert_eq!(
            calls(&recorded),
            [
                BrokerCall::Lookup {
                    k: 0,
                    budget: secs(10)
                },
                BrokerCall::Lookup {
                    k: 1,
                    budget: secs(6)
                },
                BrokerCall::Lookup {
                    k: 2,
                    budget: secs(2)
                },
            ]
        );
    }

    /// The accept's bound is a quarter of `max.poll.interval.ms` when that is
    /// under the 10 s cap, so the lookups end before librdkafka evicts the
    /// member for not polling. Regression for #1529.
    #[test]
    fn the_lookup_bound_follows_a_short_poll_interval() {
        let cluster = mock_without_a_group();
        let short = [
            ("max.poll.interval.ms", "8000"),
            ("session.timeout.ms", "6000"),
        ];
        let (mut source, _clock, recorded) =
            recording_with(&cluster, "earliest", CONSUMERS, &short, |_| {
                Duration::from_millis(500)
            });
        source
            .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
            .expect("no fatal")
            .expect("earliest leaves a start it cannot read to librdkafka");
        let millis = Duration::from_millis;
        assert_eq!(
            calls(&recorded),
            [
                BrokerCall::Lookup {
                    k: 0,
                    budget: millis(2000)
                },
                BrokerCall::Lookup {
                    k: 1,
                    budget: millis(1500)
                },
                BrokerCall::Lookup {
                    k: 2,
                    budget: millis(1000)
                },
                BrokerCall::Lookup {
                    k: 3,
                    budget: millis(500)
                },
            ]
        );
    }

    /// Under `latest` the listing gets what the lookup left of the accept's one
    /// bound, and none runs once the lookup has spent it all. One consumer
    /// reads every offered partition, so one is enough.
    #[test]
    fn the_listing_gets_what_the_lookup_left() {
        let secs = Duration::from_secs;
        for (spent, listing) in [(7, Some(3)), (10, None)] {
            let cluster = mock_without_a_group();
            let (mut source, _clock, recorded) =
                recording(&cluster, "latest", 1, move |call| match call {
                    BrokerCall::Lookup { .. } => secs(spent),
                    _ => Duration::ZERO,
                });
            let every = (0..CONSUMERS)
                .map(|p| i32::try_from(p).expect("partition"))
                .collect::<Vec<_>>();
            let read = source
                .prepare_starts(
                    &[(0, tpl_of(&every))],
                    source.clock.now() + source.lookup_timeout,
                )
                .expect("no fatal");
            let mut want = vec![BrokerCall::Lookup {
                k: 0,
                budget: secs(10),
            }];
            want.extend(listing.map(|left| BrokerCall::Listing {
                k: 0,
                budget: secs(left),
            }));
            assert_eq!(calls(&recorded), want, "a lookup that took {spent} s");
            if listing.is_none() {
                assert_eq!(
                    read.err().as_ref().map(SourceError::reason),
                    Some("no time left to list end offsets"),
                    "the offers are retried"
                );
            }
        }
    }

    /// The start commits of one accept are all sent before the first wait, and
    /// the waits share one `COMMIT_TIMEOUT` of their own, from after the
    /// lookups: an accept waits for the slowest answer and not their sum.
    #[test]
    fn the_start_commits_of_one_accept_wait_together_on_their_own_bound() {
        // Sixteen of these leave every wait a budget, so none goes unanswered
        // and holds the consumers' close.
        const WAIT: Duration = Duration::from_millis(500);
        let cluster = mock_without_a_group();
        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN; CONSUMERS],
        );
        let (mut source, clock, recorded) =
            recording(&cluster, "latest", CONSUMERS, |call| match call {
                BrokerCall::CommitWait { .. } => WAIT,
                _ => Duration::ZERO,
            });
        for member in &mut source.members {
            member.generation = Some(0);
        }
        let starts = (0..CONSUMERS)
            .map(|k| {
                let partition = i32::try_from(k).expect("partition");
                let mut to_commit = TopicPartitionList::new();
                to_commit
                    .add_partition_offset("orders", partition, Offset::Offset(0))
                    .expect("offset");
                Prepared {
                    list: tpl_of(&[partition]),
                    to_commit,
                    seek: TopicPartitionList::new(),
                }
            })
            .collect();
        // The lookups have spent their whole bound.
        clock.advance(crate::client::COMMITTED_LOOKUP_MAX);
        source
            .commit_starts(offers(), starts)
            .expect("an unknown error is retried");
        let sent = (0..CONSUMERS).map(|k| BrokerCall::CommitSent { k });
        let waits = (0..CONSUMERS).map(|k| BrokerCall::CommitWait {
            k,
            budget: COMMIT_TIMEOUT - WAIT * u32::try_from(k).expect("index"),
        });
        assert_eq!(calls(&recorded), sent.chain(waits).collect::<Vec<_>>());
    }

    /// A flush sends every consumer's commit before the first wait, and the
    /// waits share one `COMMIT_TIMEOUT` from after the sends, so it takes as
    /// long as the slowest answer. A consumer with nothing stored answers
    /// `NoOffset`, and the flush still succeeds.
    #[test]
    fn a_flush_sends_every_commit_before_the_first_wait() {
        const SEND: Duration = Duration::from_millis(100);
        const WAIT: Duration = Duration::from_millis(500);
        let cluster = mock_without_a_group();
        let (mut source, _clock, recorded) =
            recording(&cluster, "latest", CONSUMERS, |call| match call {
                BrokerCall::CommitSent { .. } => SEND,
                BrokerCall::CommitWait { .. } => WAIT,
                _ => Duration::ZERO,
            });
        source
            .flush_commits()
            .expect("nothing stored is not a failure");
        let sent = (0..CONSUMERS).map(|k| BrokerCall::CommitSent { k });
        let waits = (0..CONSUMERS).map(|k| BrokerCall::CommitWait {
            k,
            budget: COMMIT_TIMEOUT - WAIT * u32::try_from(k).expect("index"),
        });
        assert_eq!(calls(&recorded), sent.chain(waits).collect::<Vec<_>>());
    }
}

/// Dropping the source with a rebalance on a consumer's queue, as after
/// the controller's last `poll_events`. The tests stop on librdkafka's
/// group lines, and each asserts what the drop did, since a drop that
/// hangs depends on a race these lines do not reproduce.
mod queued_rebalance {
    use super::*;
    use crate::testutil::mock::MockKafka;
    use crate::testutil::raw::{Raw as _, raw_config};
    use crate::testutil::{ASSIGN_STOP, returns_within, stop_at};
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use spate_core::clock::{Clock as _, SystemClock};
    use spate_test::{HANG, capture_logs, wait_until};
    use std::sync::mpsc;
    use tracing::Level;

    const REVOKE_STOP: &str = "delegating revoke";
    const LOST_STOP: &str = r#"fac="LOST""#;
    /// The member starts rebalancing. Its `delegating revoke` line and the
    /// rebalance event follow.
    const REBALANCE_STOP: &str = r#"fac="REBALANCE""#;
    /// An `unassign` ran, and a serve after it reached this line.
    const UNASSIGNED: &str = r#"fac="CLEARASSIGN""#;
    /// librdkafka received an `assign` or `unassign` call, and a serve
    /// after it reached this line.
    const UNASSIGN_OP: &str = "received op ASSIGN";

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
    fn open_with_members(
        cluster: &MockKafka,
        cfg: KafkaSourceConfig,
    ) -> (KafkaSource, Vec<Member>) {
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
    pub(super) fn live_lanes(source: &mut KafkaSource) -> Vec<KafkaLane> {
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

    /// A member with no generation commits nothing and loses its offer, since
    /// the broker takes a generation of -1 as a simple consumer's and it could
    /// replace a peer's offset. A member with one sends the commit, whose
    /// scripted failure holds the offer.
    #[test]
    fn a_member_with_no_generation_is_discarded_with_no_commit() {
        let cluster = two_partition_mock();
        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN],
        );
        let mut cfg = group_log_config("no-generation", 1);
        cfg.rdkafka
            .insert("auto.offset.reset".to_string(), "latest".to_string());
        let (mut source, _members) = open_with_members(&cluster, cfg);
        let mut to_commit = TopicPartitionList::new();
        to_commit
            .add_partition_offset("orders", 0, Offset::Offset(0))
            .expect("offset");
        let starts = |to_commit: &TopicPartitionList| {
            vec![Prepared {
                list: tpl_of(&[0]),
                to_commit: to_commit.clone(),
                seek: TopicPartitionList::new(),
            }]
        };
        source.members[0].generation = Some(-1);
        let (kept, _, retry) = source
            .commit_starts(vec![(0, tpl_of(&[0]))], starts(&to_commit))
            .expect("no fatal");
        assert!(kept.is_empty() && retry.is_none());
        source.members[0].generation = Some(0);
        let (kept, _, retry) = source
            .commit_starts(vec![(0, tpl_of(&[0]))], starts(&to_commit))
            .expect("no fatal");
        assert_eq!(kept.len(), 1);
        assert!(retry.is_some());
    }

    /// A reassign whose lookup fails keeps the offer of the consumer that
    /// held one and the partitions of the consumer that was only drained,
    /// and once the pace comes due every consumer's lanes arrive as one set.
    #[test]
    fn a_reassign_whose_lookup_fails_is_retried_as_one_lane_set() {
        let cluster = two_partition_mock();
        cluster.hold_first_rebalance();
        let mut cfg = group_log_config("retried-reassign", 2);
        cfg.rdkafka
            .insert("auto.offset.reset".to_string(), "latest".to_string());
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let clock = freeze(&mut source);
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        // The first accept can go to one consumer alone, so wait for the group
        // to give each consumer a lane.
        let mut lanes = Vec::new();
        wait_until(HANG, "a lane on each consumer", || {
            if let Ok(SourceEvent::LanesAssigned(new)) =
                source.poll_events(Duration::from_millis(50))
            {
                lanes = new;
            }
            source.members.iter().all(|m| !m.assignment.is_empty())
        });
        let held = 0;
        let partition = source.members[held]
            .assignment
            .values()
            .copied()
            .next()
            .expect("a partition");
        // An offer for one consumer while lanes are live: the source drains
        // every lane, and the other consumer's come back from its revoking set.
        push_intent_to(&source, held, Intent::Assign(tpl_of(&[partition])));
        wait_until(HANG, "the drain", || {
            matches!(
                source.poll_events(Duration::from_millis(10)),
                Ok(SourceEvent::LanesRevoked { .. })
            )
        });
        drop(lanes);
        cluster.request_errors(
            RDKafkaApiKey::OffsetFetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN],
        );
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::Idle)
        ));
        assert!(source.start_retry_at.is_some(), "the lookup failed");
        assert!(matches!(source.members[held].phase, Phase::Held(_)));
        assert!(matches!(source.members[1 - held].phase, Phase::Assigned));
        clock.advance(START_RETRY_PACE);
        let mut assigned = None;
        wait_until(HANG, "the next lane set", || {
            match source.poll_events(Duration::from_millis(10)) {
                Ok(SourceEvent::LanesAssigned(new)) => {
                    assigned = Some(new.len());
                    drop(new);
                    true
                }
                _ => false,
            }
        });
        assert_eq!(assigned, Some(2), "every consumer's lanes arrive together");
    }

    /// A reassign that runs while each client holds a revocation the source
    /// has not seen leaves it unanswered. The source then surfaces it, and
    /// the group gives the source lanes again. `unassign` in the reassign
    /// would answer it.
    #[test]
    fn a_reassign_leaves_an_unseen_revocation_unanswered() {
        let cluster = two_partition_mock();
        cluster.hold_first_rebalance();
        let group = "unseen-revocation";
        let (mut source, members) = open_with_members(&cluster, group_log_config(group, 2));
        let mut lanes = Vec::new();
        wait_until(HANG, "a lane on each consumer", || {
            if let Ok(SourceEvent::LanesAssigned(new)) =
                source.poll_events(Duration::from_millis(50))
            {
                lanes = new;
            }
            source.members.iter().all(|m| !m.assignment.is_empty())
        });
        let mine = *source.members[0].assignment.values().next().expect("one");
        push_intent_to(&source, 0, Intent::Assign(tpl_of(&[mine])));
        wait_until(HANG, "the drain", || {
            matches!(
                source.poll_events(Duration::from_millis(10)),
                Ok(SourceEvent::LanesRevoked { .. })
            )
        });
        drop(lanes);
        assert_eq!(source.after_drain, Some(AfterDrain::Reassign));
        let joiner = joiner(&cluster, group);
        stop_at(&members[0], REBALANCE_STOP);
        stop_at(&members[1], REBALANCE_STOP);
        assert_no_intents(&members);
        let mut lanes = Vec::new();
        let lines = capture_logs(Level::DEBUG, || {
            let event = source.poll_events(Duration::ZERO);
            let Ok(SourceEvent::LanesAssigned(new)) = event else {
                panic!("expected the reassignment, got {event:?}");
            };
            lanes = new;
            for m in &members {
                assert_eq!(m.assignment().expect("assignment").count(), 1);
            }
            // Serve each client up to its revocation, which the source
            // has still not acted on.
            wait_until(HANG, "both revocations queued", || {
                members.iter().all(|m| {
                    let _ = m.poll(Duration::from_millis(5));
                    !m.context().intents.lock().expect("lock").is_empty()
                })
            });
        });
        assert!(
            !lines
                .iter()
                .any(|l| l.contains("wait-unassign-to-complete")),
            "the client answered the revocation: {lines:#?}"
        );
        // The capture holds the group's own lines, so the check above read them.
        assert!(
            lines.iter().any(|l| l.contains("new assignment of 0")),
            "{lines:#?}"
        );
        assert_eq!(lanes.len(), 2);
        let mut lanes = Some(lanes);
        let (mut revoked, mut again) = (false, false);
        wait_until(HANG, "the revocation, then lanes again", || {
            match source.poll_events(Duration::from_millis(20)) {
                Ok(SourceEvent::LanesRevoked { lanes: ids, .. }) => {
                    if !revoked {
                        assert_eq!(ids.len(), 2);
                    }
                    drop(lanes.take());
                    revoked = true;
                }
                Ok(SourceEvent::LanesAssigned(new)) => {
                    assert!(revoked, "lanes before the revocation");
                    lanes = Some(new);
                    again = true;
                }
                Err(e) => assert_ne!(e.class(), ErrorClass::Fatal, "{e}"),
                _ => {}
            }
            again
        });
        drop(lanes);
        drop(source);
        assert_closes(cluster, move || {
            drop(members);
            drop(joiner);
        });
    }

    /// A retry outside a reassign leaves no reassign behind, so the next
    /// attempt still waits for a consumer that has not joined.
    #[test]
    fn a_retried_accept_arms_no_reassign() {
        let (mut source, _clock) = opened_unassigned(latest_config(), 1);
        let offers = vec![(0, tpl_of(&[0]))];
        let _ = source.retry_starts(offers, &[0], false, &SourceError::retryable("a reason"));
        assert_eq!(source.after_drain, None);
    }

    /// A start position that could not be settled after the first
    /// assignment is the last consumer error, which the deadline error
    /// after a lost assignment carries as its source.
    #[test]
    fn a_start_retry_after_the_first_assignment_is_the_last_consumer_error() {
        let (mut source, _clock) = opened_unassigned(latest_config(), 1);
        source.saw_first_assignment = true;
        let offers = vec![(0, tpl_of(&[0]))];
        let reason = SourceError::retryable("committing a start offset");
        let _ = source.retry_starts(offers, &[0], false, &reason);
        let last = source.last_consumer_error.as_ref().map(|(_, e)| e.reason());
        assert_eq!(last, Some("committing a start offset"));
    }

    /// A committed-offset lookup that fails for one partition holds the offer
    /// under `latest`, since leaving it to librdkafka would start the
    /// partition at its end. `earliest` leaves it to librdkafka, with one
    /// warning naming the consumer and every partition with that error.
    #[test]
    fn a_partition_whose_lookup_fails_holds_the_offer_under_latest() {
        let cluster = two_partition_mock();
        let open_on = |policy: &str| {
            let mut cfg = group_log_config(&format!("element-{policy}"), 1);
            cfg.rdkafka
                .insert("auto.offset.reset".to_string(), policy.to_string());
            open_with_members(&cluster, cfg).0
        };
        let until = || SystemClock.now() + crate::client::COMMITTED_LOOKUP_MAX;
        let mut latest = open_on("latest");
        assert!(matches!(
            latest.read_latest_starts(&[(0, tpl_of(&[99]))], until()),
            Ok(Err(_))
        ));
        let mut earliest = open_on("earliest");
        let lines = capture_logs(Level::WARN, || {
            let list = earliest
                .start_positions(0, &tpl_of(&[98, 99]), until())
                .list;
            for elem in list.elements() {
                assert_eq!(elem.offset(), Offset::Stored);
            }
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        for part in [
            "consumer=0",
            "committed offset lookup failed",
            "`orders` partitions 98, 99",
        ] {
            assert!(lines[0].contains(part), "{part}: {lines:#?}");
        }
    }

    /// A reassign waiting on its pace stays pending while the source keeps
    /// polling, and runs once the pace comes due.
    #[test]
    fn a_pending_reassign_waits_for_its_pace() {
        let (mut source, clock) = opened_unassigned(latest_config(), 1);
        source.after_drain = Some(AfterDrain::Reassign);
        source.start_retry_at = Some(source.clock.now() + START_RETRY_PACE);
        assert!(matches!(
            source.poll_events(Duration::ZERO),
            Ok(SourceEvent::Idle)
        ));
        assert_eq!(source.after_drain, Some(AfterDrain::Reassign));
        clock.advance(START_RETRY_PACE);
        let _ = source.poll_events(Duration::ZERO);
        assert_eq!(source.after_drain, None);
    }

    /// A rebalance error on a partition with only its start commit restarts
    /// from that commit. Regression for #1704.
    #[test]
    fn a_rebalance_error_on_a_never_committed_partition_loses_no_record() {
        let cluster = two_partition_mock();
        let mut cfg = group_log_config("error-start", 1);
        cfg.rdkafka
            .insert("auto.offset.reset".to_string(), "latest".to_string());
        let (mut source, members) = open_with_members(&cluster, cfg);
        let lanes = live_lanes(&mut source);
        drop(lanes);
        push_intent_to(
            &source,
            0,
            Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
        );
        wait_until(HANG, "the error's revocation", || {
            matches!(
                source.poll_events(Duration::from_millis(50)),
                Ok(SourceEvent::LanesRevoked { .. })
            )
        });
        let committed = spate_test_support::committed_offsets(&*members[0], "orders", 2, HANG)
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(
            committed.iter().all(|o| matches!(o, Offset::Offset(0))),
            "the next start reads from the start commit: {committed:?}"
        );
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

    /// Run `drop_source` under a capture on a thread of its own, so a drop
    /// that never returns fails under [`HANG`], and return `cluster` and
    /// the lines. The capture is scoped to the thread that runs the drop.
    fn lines_of_drop<C>(
        cluster: C,
        level: Level,
        drop_source: impl FnOnce() + Send + 'static,
    ) -> (C, Vec<String>) {
        let (lines, captured) = mpsc::channel();
        let cluster =
            crate::testutil::assert_returns(cluster, HANG, "dropping the source", move || {
                let _ = lines.send(capture_logs(level, drop_source));
            });
        (cluster, captured.recv().expect("the captured lines"))
    }

    /// The drop serves each consumer's queued assignment with no `assign`
    /// and ahead of its `unassign`, whether or not a leave is pending. A
    /// static member has none. Two consumers check that the drop serves
    /// every consumer and names each one. Regression for #1683.
    #[test]
    fn dropping_with_a_queued_assignment_returns() {
        for (group, consumers, static_id) in [
            ("drop-queued-assign", 2, None),
            ("drop-queued-assign-static", 1, Some("worker-a")),
        ] {
            let cluster = two_partition_mock();
            if consumers > 1 {
                cluster.hold_first_rebalance();
            }
            let mut cfg = group_log_config(group, consumers);
            if let Some(id) = static_id {
                cfg.rdkafka.insert("group.instance.id".into(), id.into());
            }
            let (source, members) = open_with_members(&cluster, cfg);
            for consumer in &members {
                stop_at(consumer, ASSIGN_STOP);
            }
            let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || drop(source));
            members.iter().for_each(|c| empty_queue(c));

            for k in 0..consumers {
                let named = format!("consumer={k}");
                assert!(
                    lines.iter().any(|l| l.contains("delegating assign")
                        && (consumers == 1 || l.contains(&named))),
                    "{group}: consumer {k}'s assignment was not served: {lines:#?}"
                );
            }
            assert!(
                !lines.iter().any(|l| l.contains(UNASSIGNED)),
                "{group}: the serve reached an unassign: {lines:#?}"
            );
            for consumer in &members {
                assert_eq!(consumer.assignment().expect("assignment").count(), 0);
            }
            assert_no_intents(&members);
            assert_closes(cluster, move || drop(members));
        }
    }

    /// One pass reaches a rebalance behind the log lines ahead of it,
    /// which one poll does not.
    #[test]
    fn serving_a_consumer_reaches_a_rebalance_behind_its_log_lines() {
        let cluster = two_partition_mock();
        let (source, members) =
            open_with_members(&cluster, group_log_config("drop-queued-serve", 1));
        stop_at(&members[0], ASSIGN_STOP);
        crate::client::serve_passes(&members[0], 1, || {});
        assert_front_is_assign(&members[0]);
        drop(source);
        empty_queue(&members[0]);
        assert_closes(cluster, move || drop(members));
    }

    /// A drop's serve reaches a rebalance behind a line that queued after
    /// the serve read the queue's length. The `assignment` round trip
    /// queues librdkafka's `received op GET_ASSIGNMENT` line, which sorts
    /// ahead of the rebalance and takes a poll of the first pass.
    #[test]
    fn serving_a_consumer_reaches_a_rebalance_behind_a_line_queued_during_the_serve() {
        let cluster = two_partition_mock();
        let (source, members) =
            open_with_members(&cluster, group_log_config("drop-queued-line", 1));
        stop_at(&members[0], ASSIGN_STOP);
        let mut first = true;
        crate::client::serve_passes(&members[0], crate::client::DROP_SERVE_PASSES, || {
            if std::mem::take(&mut first) {
                members[0].assignment().expect("assignment");
            }
        });
        assert_front_is_assign(&members[0]);
        drop(source);
        empty_queue(&members[0]);
        assert_closes(cluster, move || drop(members));
    }

    /// A serve whose queue never reads empty stops after its last pass.
    #[test]
    fn a_serve_stops_after_its_last_pass() {
        let cluster = two_partition_mock();
        let (source, members) =
            open_with_members(&cluster, group_log_config("drop-queued-passes", 1));
        stop_at(&members[0], ASSIGN_STOP);
        let passes = crate::client::DROP_SERVE_PASSES;
        let mut reads = 0;
        crate::client::serve_passes(&members[0], passes, || {
            reads += 1;
            if reads <= passes + 2 {
                members[0].assignment().expect("assignment");
            }
        });
        assert_eq!(reads, passes);
        drop(source);
        empty_queue(&members[0]);
        assert_closes(cluster, move || drop(members));
    }

    fn assert_front_is_assign(consumer: &Member) {
        let intents = consumer.context().intents.lock().expect("intent lock");
        assert!(
            matches!(intents.front(), Some(Intent::Assign(_))),
            "{intents:?}"
        );
    }

    /// The serve keeps going past an error event, which the error hook
    /// logs.
    #[test]
    fn dropping_with_an_error_event_queued_returns() {
        let mut cfg = test_config();
        cfg.rdkafka
            .insert("reconnect.backoff.ms".into(), "60000".into());
        cfg.rdkafka
            .insert("reconnect.backoff.max.ms".into(), "60000".into());
        let source = opened_consumers(cfg, &[&[]]);
        let consumer = Arc::clone(&source.members[0].consumer);
        // A refused connection queues a log line, then two error events.
        wait_until(HANG, "error events queued", || {
            crate::client::queued_events(&consumer) >= 3
        });
        let ((), lines) = lines_of_drop((), Level::WARN, move || drop(source));
        let errors = lines
            .iter()
            .filter(|l| l.contains("librdkafka") && l.contains("error="))
            .count();
        assert_eq!(errors, 2, "the serve stopped at an error event: {lines:#?}");
        assert!(
            returns_within(HANG, move || drop(consumer)),
            "a consumer's close did not return"
        );
    }

    /// The drop's serve completes a queued revocation, and close then
    /// returns.
    #[test]
    fn dropping_with_a_queued_revocation_returns() {
        let cluster = two_partition_mock();
        let group = "drop-queued-revoke";
        let (mut source, members) = open_with_members(&cluster, group_log_config(group, 1));
        let lanes = live_lanes(&mut source);
        let joiner = joiner(&cluster, group);
        stop_at(&members[0], REBALANCE_STOP);
        let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || {
            drop(lanes);
            drop(source);
        });
        empty_queue(&members[0]);
        assert!(
            lines.iter().any(|l| l.contains(REVOKE_STOP)),
            "the revocation was not served: {lines:#?}"
        );
        assert_no_intents(&members);
        assert_closes(cluster, move || {
            drop(members);
            drop(joiner);
        });
    }

    /// The drop serves a queued revocation of a lost assignment ahead of
    /// the `unassign` that would otherwise answer it and leave its event
    /// stale. An assignment can queue behind a revocation only once the
    /// revocation is answered, so this also holds that order. Regression
    /// for #1683.
    #[test]
    fn dropping_with_a_queued_lost_revocation_returns() {
        let cluster = two_partition_mock();
        let (mut source, members) =
            open_with_members(&cluster, group_log_config("drop-queued-lost", 1));
        let lanes = live_lanes(&mut source);
        cluster.request_errors(
            RDKafkaApiKey::Heartbeat,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID],
        );
        stop_at(&members[0], LOST_STOP);
        let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || {
            drop(lanes);
            drop(source);
        });
        empty_queue(&members[0]);
        assert!(
            lines.iter().any(|l| l.contains(REVOKE_STOP)),
            "the revocation was not served: {lines:#?}"
        );
        // The revocation's callback calls `unassign` once. An `unassign`
        // ahead of the serve would answer the revocation and leave its event
        // stale, and the callback would then make a second call.
        let calls = lines.iter().filter(|l| l.contains(UNASSIGN_OP)).count();
        assert_eq!(calls, 1, "{lines:#?}");
        assert_closes(cluster, move || drop(members));
    }

    /// Pins that a lane outliving the source keeps its consumer open, and
    /// that the last lane's drop closes it with the revocation completed.
    #[test]
    fn dropping_the_source_before_its_lanes_with_a_queued_revocation_completes() {
        let cluster = two_partition_mock();
        let group = "drop-queued-lanes";
        let (mut source, mut members) = open_with_members(&cluster, group_log_config(group, 1));
        let lanes = live_lanes(&mut source);
        let joiner = joiner(&cluster, group);
        let consumer = members.pop().expect("one consumer");
        stop_at(&consumer, REVOKE_STOP);
        drop(consumer);
        assert_closes(cluster, move || {
            drop(source);
            drop(lanes);
            drop(joiner);
        });
    }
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

/// A consumer whose flush fails does not hold back its peer's commit, in
/// either order, and the call still reports the failure.
#[test]
fn a_lost_member_does_not_hold_back_its_peers_commit() {
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockKafka::new();
    cluster.hold_first_rebalance();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "lost-first", 2);

    cluster.request_errors(
        RDKafkaApiKey::Heartbeat,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
    );
    spate_test::wait_until(HANG, "a member marked lost", || {
        source.members.iter().any(|m| m.consumer.assignment_lost())
    });
    let lost = source
        .members
        .iter()
        .position(|m| m.consumer.assignment_lost())
        .expect("lost");
    // The lost member flushes first, so an early return skips its peer.
    source.members.swap(0, lost);
    let owned: Vec<i32> = source.members[1].assignment.values().copied().collect();

    match source.flush_commits() {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
            assert!(
                spate_core::error::chain(&e).contains("AssignmentLost"),
                "{e}"
            );
        }
        other => panic!("expected the lost member's failure, got {other:?}"),
    }
    let reader = spate_test_support::consumer(&brokers, &[("group.id", "lost-first")])
        .unwrap_or_else(|e| panic!("{e}"));
    let read_back = spate_test_support::committed_offsets(&reader, "orders", 4, HANG)
        .unwrap_or_else(|e| panic!("{e}"));
    for p in owned {
        assert_eq!(
            read_back[usize::try_from(p).expect("partition")],
            Offset::Offset(1),
            "peer's partition {p}: {read_back:?}"
        );
    }
}

/// Two consumers failing for different reasons: the call reports the
/// first consumer's.
#[test]
fn a_flush_reports_the_first_failure() {
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockKafka::new();
    cluster.hold_first_rebalance();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "first-failure", 2);

    cluster.request_errors(
        RDKafkaApiKey::Heartbeat,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
    );
    spate_test::wait_until(HANG, "a member marked lost", || {
        source.members.iter().any(|m| m.consumer.assignment_lost())
    });
    let lost = source
        .members
        .iter()
        .position(|m| m.consumer.assignment_lost())
        .expect("lost");
    source.members.swap(0, lost);
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
    );
    match source.flush_commits() {
        Err(e) => {
            assert!(
                spate_core::error::chain(&e).contains("AssignmentLost"),
                "{e}"
            );
        }
        other => panic!("expected the lost member's failure, got {other:?}"),
    }
}

/// With one consumer the failed commit logs no line of its own, since the
/// controller's line on the returned error says the same.
#[test]
fn a_failed_commit_on_one_consumer_logs_no_line_of_its_own() {
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockKafka::new();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "refused-one", 1);

    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
    );
    let mut flushed = None;
    let warned = spate_test::capture_logs(tracing::Level::WARN, || {
        flushed = Some(source.flush_commits());
    });
    let err = flushed
        .expect("flush ran")
        .expect_err("the broker refuses the commit");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert!(
        spate_core::error::chain(&err).contains("sync commit: "),
        "{err}"
    );
    assert!(
        !warned.iter().any(|l| l.contains("sync commit failed")),
        "{warned:#?}"
    );
}

/// A flush whose commit the coordinator never answers fails once its bound
/// ends, so the offsets it carried replay, and the source still drops.
#[test]
fn a_flush_to_a_silent_coordinator_fails_and_the_source_drops() {
    use crate::testutil::mock::MockKafka;
    use std::sync::mpsc;
    let cluster = MockKafka::new();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "silent-flush", 1);
    cluster
        .broker_round_trip_time(1, Duration::from_hours(1))
        .expect("hold every reply");
    let (tx, rx) = mpsc::channel();
    crate::testutil::assert_returns(cluster, HANG, "a flush and drop", move || {
        let flushed = source.flush_commits();
        let warned = spate_test::capture_logs(tracing::Level::WARN, || drop(source));
        tx.send((flushed, warned)).expect("send");
    });
    let (flushed, warned) = rx.recv().expect("flushed");
    assert!(
        warned
            .iter()
            .any(|l| l.contains("they close in the background")),
        "{warned:#?}"
    );
    let err = flushed.expect_err("an unanswered commit is a failed one");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert!(
        spate_core::error::chain(&err).contains("sync commit: "),
        "{err}"
    );
    assert!(
        spate_core::error::chain(&err).contains("OperationTimedOut"),
        "{err}"
    );
}

/// A source whose offsets are all committed drops while its coordinator is
/// silent: close waits on the coordinator, and the drop does not wait it out.
#[test]
fn a_source_with_nothing_to_commit_drops_while_its_coordinator_is_silent() {
    use crate::testutil::mock::MockKafka;
    let cluster = MockKafka::new();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "silent-close", 1);
    source.flush_commits().expect("the stored offsets commit");
    cluster
        .broker_round_trip_time(1, Duration::from_hours(1))
        .expect("hold every reply");
    crate::testutil::assert_returns(cluster, HANG, "a drop", move || drop(source));
}

/// Each consumer whose commit the broker refuses logs its own line. Two
/// consumers own partitions, so each line has to name its own.
#[test]
fn a_failed_commit_names_each_consumer() {
    use crate::testutil::mock::MockKafka;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    let cluster = MockKafka::new();
    cluster.hold_first_rebalance();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let brokers = cluster.bootstrap_servers();
    let mut source = settled_with_stored_offsets(&brokers, "refused-commits", 2);

    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION; 2],
    );
    let mut flushed = None;
    let warned = spate_test::capture_logs(tracing::Level::WARN, || {
        flushed = Some(source.flush_commits());
    });
    let err = flushed
        .expect("flush ran")
        .expect_err("the broker refuses the commit");
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert!(
        spate_core::error::chain(&err).contains("sync commit: "),
        "{err}"
    );
    for k in 0..2 {
        let field = format!("consumer={k}");
        assert!(
            warned.iter().any(|l| l.contains("sync commit failed")
                && l.contains(&field)
                && l.contains("error=")),
            "{field}: {warned:#?}"
        );
    }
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

/// Dropping a source whose held consumer the group has removed returns. The
/// other consumer joins after the first has formed the group alone.
#[test]
fn dropping_with_a_stale_held_offer_returns() {
    use crate::testutil::mock::MockKafka;
    let cluster = MockKafka::new();
    cluster.hold_back_the_second_join();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let (source, _, raw) =
        held_while_the_group_moves_on(&cluster.bootstrap_servers(), "drop-stale");
    crate::testutil::assert_returns(
        (cluster, raw),
        HANG,
        "dropping the source with a stale offer held",
        move || drop(source),
    );
}

/// A held consumer the group has removed reads a generation older than
/// the group's, or none, and its client does not report the assignment
/// lost. The consumers start under the hold on the group's first
/// rebalance.
///
/// The member reads none when a heartbeat reaches the group after a newer
/// election and before the session timeout removes it.
#[test]
fn a_member_the_group_left_reads_an_older_generation() {
    use crate::testutil::mock::MockKafka;
    let cluster = MockKafka::new();
    cluster.hold_first_rebalance();
    cluster.create_topic("orders", 4, 1).expect("create topic");
    let (source, held, raw) =
        held_while_the_group_moves_on(&cluster.bootstrap_servers(), "stale-generation");

    let member = &source.members[held];
    let generation = member.group_generation();
    let group = crate::client::group_generation(&raw);
    assert!(
        generation < group,
        "held member {generation}, group {group}"
    );
    assert!(!member.consumer.assignment_lost());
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

mod rebalance_error {
    use super::*;

    /// A rebalance error with live lanes surfaces their revocation
    /// first, so the runtime drains them, and reports the classified
    /// error on the next call. Ownership bookkeeping is cleared: the
    /// callback already released the partitions, so nothing may remain
    /// committable.
    #[test]
    fn live_lanes_are_revoked_then_the_error_reports() {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { mut lanes, barrier }) => {
                lanes.sort();
                assert_eq!(lanes, vec![LaneId(0), LaneId(1)]);
                assert_eq!(barrier.remaining(), 2);
                barrier.arrive();
                barrier.arrive();
            }
            other => panic!("expected LanesRevoked, got {other:?}"),
        }
        assert!(source.members[0].assignment.is_empty(), "ownership cleared");
        assert!(source.committable_partitions(0).is_empty());

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Retryable, "transient code: {e}");
                assert!(e.reason().contains("rebalance error"), "{e}");
            }
            other => panic!("expected the classified error, got {other:?}"),
        }
    }

    /// With nothing assigned the classified error reports immediately,
    /// and a permanent code (an authorization failure) is fatal rather
    /// than retried forever behind a green probe.
    #[test]
    fn an_authorization_error_is_fatal() {
        let mut source = opened_source(&[]);
        push_error(&source, RDKafkaErrorCode::GroupAuthorizationFailed);

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("rebalance error"), "{e}");
            }
            other => panic!("expected a fatal error, got {other:?}"),
        }
    }
}

mod fatal_consumer_error {
    use super::*;
    use rdkafka::bindings::rd_kafka_resp_err_t as RespErr;
    use spate_test::HANG;
    use std::ffi::CStr;

    /// A static member librdkafka fences fails the source, and the error
    /// carries librdkafka's text and the member's `group.instance.id`,
    /// set in the source's map or the store's. Regression for #727.
    #[test]
    fn a_fenced_static_member_is_fatal() {
        for in_store in [false, true] {
            let mut cfg = test_config();
            let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
            if in_store {
                store
                    .rdkafka
                    .insert("group.instance.id".into(), "worker-a".into());
            } else {
                cfg.rdkafka
                    .insert("group.instance.id".into(), "worker-a".into());
            }
            assert_fenced(opened_consumers_over(cfg, store, &[&[]]));
        }
    }

    /// Fence `source`'s only consumer, and assert the fatal error names
    /// the member as `worker-a`.
    fn assert_fenced(mut source: KafkaSource) {
        raise_fatal(
            &source,
            0,
            RespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID,
            c"fenced by test",
        );

        let mut seen = None;
        spate_test::wait_until(HANG, "the fatal error", || {
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) if spate_core::error::chain(&e).contains("Static consumer fenced") => {
                    seen = Some((e.class(), spate_core::error::chain(&e)));
                    true
                }
                _ => false,
            }
        });
        let (class, reason) = seen.expect("wait_until returned");
        assert_eq!(class, ErrorClass::Fatal, "{reason}");
        assert!(
            reason.contains("test_fatal_error: fenced by test"),
            "{reason}"
        );
        assert!(
            reason.contains(r#"group.instance.id "worker-a""#),
            "{reason}"
        );
    }

    /// Raise `code` as consumer `k`'s fatal error, with `reason` as its
    /// text.
    fn raise_fatal(source: &KafkaSource, k: usize, code: RespErr, reason: &CStr) {
        crate::testutil::raise_fatal(source.members[k].consumer.client(), code, reason);
    }

    /// Call `poll_events` until `done` holds for the lines logged at
    /// WARN and above so far, and return them.
    ///
    /// Which events one call meets depends on librdkafka's queue order,
    /// so a test asserts on what every call together logged.
    fn lines_until(
        source: &mut KafkaSource,
        what: &str,
        done: impl Fn(&[String]) -> bool,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        spate_test::wait_until(HANG, what, || {
            lines.extend(spate_test::capture_logs(tracing::Level::WARN, || {
                let _ = source.poll_events(Duration::from_millis(50));
            }));
            done(&lines)
        });
        lines
    }

    /// Whether a line names consumer `k` and contains `text`.
    fn names(line: &str, k: usize, text: &str) -> bool {
        line.contains(&format!("consumer={k}")) && line.contains(text)
    }

    /// A fatal error one consumer returns is reported even when an
    /// earlier consumer in the same poll returned a retryable one.
    #[test]
    fn a_fatal_error_behind_a_retryable_one_is_reported() {
        let mut cfg = test_config();
        cfg.rdkafka
            .insert("reconnect.backoff.ms".into(), "60000".into());
        cfg.rdkafka
            .insert("reconnect.backoff.max.ms".into(), "60000".into());
        // Leaked: closing a consumer after a fatal error waits on a
        // broker this test never brings up.
        let mut source = std::mem::ManuallyDrop::new(opened_consumers(cfg, &[&[], &[]]));

        // Serve consumer 1's refused connection and AllBrokersDown first,
        // so the fatal error is the next event on its queue.
        let c1 = Arc::clone(&source.members[1].consumer);
        let mut c1_errors = Vec::new();
        spate_test::wait_until(HANG, "consumer 1's errors", || {
            if let Some(Err(e)) = c1.poll(Duration::from_millis(50)) {
                c1_errors.push(e.to_string());
            }
            c1_errors.iter().any(|e| e.contains("AllBrokersDown"))
        });
        // Leave exactly consumer 0's two retryable errors queued, so it
        // returns one in the call that also polls consumer 1.
        spate_test::wait_until(HANG, "consumer 0's errors", || {
            crate::client::queued_events(&source.members[0].consumer) >= 2
        });
        let c0 = Arc::clone(&source.members[0].consumer);
        while crate::client::queued_events(&source.members[0].consumer) > 2 {
            assert!(
                c0.poll(Duration::ZERO).is_none(),
                "only non-error events precede"
            );
        }
        raise_fatal(
            &source,
            1,
            RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
            c"raised by test",
        );

        source.poll_start = 0;
        let mut returned = Vec::new();
        let mut fatal = None;
        for _ in 0..20 {
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) if e.class() == ErrorClass::Fatal => {
                    fatal = Some(e.reason().to_owned());
                    break;
                }
                Err(e) => returned.push(e.to_string()),
                Ok(_) => {}
            }
        }
        assert!(
            fatal.is_some(),
            "consumer 1's fatal error was never reported; poll_events returned: {returned:#?}"
        );
    }

    /// Above one consumer, each poll error's line names the consumer that
    /// returned it, `AllBrokersDown` included, whichever error a call
    /// reports. Regression for #1663.
    #[test]
    fn each_consumer_poll_error_names_its_consumer() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        let lines = lines_until(&mut source, "both consumers' errors", |lines| {
            (0..2).all(|k| {
                ["BrokerTransportFailure", "AllBrokersDown"]
                    .iter()
                    .all(|text| lines.iter().any(|l| names(l, k, text)))
            })
        });
        let errors: Vec<&String> = lines.iter().filter(|l| l.contains("error=")).collect();
        assert!(
            errors
                .iter()
                .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
            "{errors:#?}"
        );
    }

    /// A fatal error on each consumer is logged under its own index.
    #[test]
    fn each_consumer_fatal_error_names_its_consumer() {
        // Leaked, as in `a_fatal_error_behind_a_retryable_one_is_reported`.
        let mut source = std::mem::ManuallyDrop::new(opened_consumers(test_config(), &[&[], &[]]));
        raise_fatal(
            &source,
            0,
            RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
            c"raised on 0",
        );
        raise_fatal(
            &source,
            1,
            RespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
            c"raised on 1",
        );

        let texts = ["raised on 0", "raised on 1"];
        let lines = lines_until(&mut source, "both fatal errors", |lines| {
            texts
                .iter()
                .enumerate()
                .all(|(k, text)| lines.iter().any(|l| names(l, k, text)))
        });
        for (k, text) in texts.iter().enumerate() {
            for line in lines.iter().filter(|l| l.contains(text)) {
                assert!(names(line, k, text), "{line}");
            }
        }
    }

    /// One consumer's librdkafka lines carry no `consumer` field.
    #[test]
    fn one_consumer_error_lines_are_unchanged() {
        let mut source = opened_consumers(test_config(), &[&[]]);
        let lines = lines_until(&mut source, "a poll error", |lines| {
            lines.iter().any(|l| l.contains("BrokerTransportFailure"))
        });
        let librdkafka: Vec<&String> = lines.iter().filter(|l| l.contains("librdkafka")).collect();
        assert!(
            librdkafka.iter().all(|l| !l.contains("consumer=")),
            "{librdkafka:#?}"
        );
    }

    /// Above one consumer, every librdkafka line a consumer forwards
    /// through `poll_events` names that consumer. Regression for #1658.
    #[test]
    fn forwarded_lines_name_their_consumer() {
        let mut source = opened_consumers(test_config(), &[&[], &[]]);
        let lines = lines_until(&mut source, "a forwarded line per consumer", |lines| {
            (0..2).all(|k| lines.iter().any(|l| names(l, k, "fac=")))
        });
        let forwarded: Vec<&String> = lines.iter().filter(|l| l.contains("fac=")).collect();
        assert!(
            forwarded
                .iter()
                .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
            "{forwarded:#?}"
        );
    }
}
#[cfg(feature = "tls")]
mod tls_rejection {
    use super::*;
    use spate_test::HANG;

    /// The first consumer error, other than `AllBrokersDown`, from a
    /// source whose only broker answers the TLS handshake with `alert`.
    fn first_handshake_error(alert: u8) -> (ErrorClass, String) {
        let mut cfg = test_config();
        let mut store = KafkaStoreConfig::new(spate_test::tls_alert_server(b"", alert).to_string());
        store
            .rdkafka
            .insert("security.protocol".into(), "ssl".into());
        // Out of real time's reach: the startup deadline's error carries
        // the last consumer error, so only the handshake error may end it.
        cfg.startup_timeout = Duration::from_hours(1);
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        let mut seen = None;
        spate_test::wait_until(HANG, "a handshake error", || {
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) if !e.reason().contains("AllBrokersDown") => {
                    seen = Some((e.class(), e.reason().to_owned()));
                    true
                }
                _ => false,
            }
        });
        seen.expect("wait_until returned")
    }

    /// A listed alert from the broker fails the source, and the error
    /// carries librdkafka's text; `decode_error` (50) and
    /// `internal_error` (80) stay `Retryable`.
    #[test]
    fn a_rejecting_tls_alert_is_fatal() {
        for (alert, expected) in [
            (40, ErrorClass::Fatal),
            (48, ErrorClass::Fatal),
            (70, ErrorClass::Fatal),
            (116, ErrorClass::Fatal),
            (50, ErrorClass::Retryable),
            (80, ErrorClass::Retryable),
        ] {
            let (class, reason) = first_handshake_error(alert);
            assert!(
                reason.contains(&format!("SSL alert number {alert} ")),
                "alert {alert}: {reason}"
            );
            assert_eq!(class, expected, "alert {alert}: {reason}");
        }
    }
}

/// A source loaded from YAML over a `sasl_plaintext` store logs one
/// warning naming the store's `sasl.password` key across loading and
/// `open`.
#[cfg(feature = "tls")]
#[test]
fn a_yaml_sasl_plaintext_source_logs_one_cleartext_warning() {
    let yaml = format!(
        "pipeline: {{ name: demo }}\n\
         stores:\n  cluster:\n    kafka:\n      brokers: \"{}\"\n      rdkafka:\n        \
         security.protocol: sasl_plaintext\n        sasl.mechanism: PLAIN\n        \
         sasl.username: u\n        sasl.password: hunter2\n\
         source:\n  store: cluster\n  kafka: {{ topic: orders, group_id: g }}\n\
         sink: {{ memory: {{}} }}\n",
        crate::testutil::refused_broker()
    );
    let cp = Checkpointer::new();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let cfg = spate_core::config::PipelineConfig::from_str(&yaml).expect("loads");
        let mut source = KafkaSource::from_component_config(&cfg.source).expect("loads");
        source.open(SourceCtx::new(cp.handle())).expect("open");
    });
    crate::testutil::assert_one_cleartext_warning(&lines, "stores.cluster.kafka");
}

/// A source built in code over a `sasl_plaintext` store logs the same
/// warning from `open`, at the store's position.
#[cfg(feature = "tls")]
#[test]
fn a_sasl_plaintext_source_built_in_code_logs_one_cleartext_warning() {
    let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "hunter2"),
    ] {
        store.rdkafka.insert(key.into(), value.into());
    }
    let cp = Checkpointer::new();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
        source.open(SourceCtx::new(cp.handle())).expect("open");
    });
    crate::testutil::assert_one_cleartext_warning(&lines, "kafka");
}

/// The source polls through SASL handshakes its broker drops, each a
/// retryable error, and the startup deadline then names the handshake as
/// the last consumer error. Regression for #1269.
#[cfg(feature = "tls")]
#[test]
fn a_dropped_sasl_handshake_is_retried_until_the_startup_bound() {
    use spate_test::HANG;
    let mut cfg = test_config();
    let mut store =
        KafkaStoreConfig::new(crate::testutil::drops_during_sasl_handshake().to_string());
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "p"),
    ] {
        store.rdkafka.insert(key.into(), value.into());
    }
    cfg.startup_timeout = Duration::from_secs(30);
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let clock = freeze(&mut source);
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let mut dropped = 0;
    spate_test::wait_until(HANG, "three dropped handshakes", || {
        if let Err(e) = source.poll_events(Duration::from_millis(50)) {
            assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
            if e.reason().contains("mechanism handshake failed: Local: ") {
                dropped += 1;
            }
        }
        dropped >= 3
    });
    clock.advance(Duration::from_secs(31));
    let mut deadline = None;
    spate_test::wait_until(HANG, "the startup deadline", || {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) if e.class() == ErrorClass::Fatal => deadline = Some(e),
            _ => {}
        }
        deadline.is_some()
    });
    let deadline = deadline.expect("set by the wait");
    assert!(
        deadline
            .reason()
            .starts_with("no partition assignment within"),
        "{deadline}"
    );
    assert!(
        spate_core::error::chain(&deadline).contains("mechanism handshake failed: Local: "),
        "{deadline}"
    );
}

mod assignment_deadline {
    use super::*;
    use spate_test::HANG;

    /// Past the deadline the member reports a fatal error, naming the
    /// group, the last rebalance event, how long it has held nothing and
    /// the last consumer error.
    #[test]
    fn an_expired_deadline_is_fatal_and_names_the_group() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::from_secs(300);

        let error = assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            Duration::from_secs(301),
            Some("a rebalance error"),
            Some((
                Duration::from_secs(12),
                &SourceError::retryable("consumer poll: SSL"),
            )),
        )
        .expect("the deadline has passed");

        assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
        assert!(
            error.reason().contains("no partition assignment for 301s"),
            "{error}"
        );
        assert!(
            error.reason().contains("after a rebalance error"),
            "names the last rebalance event: {error}"
        );
        assert!(
            error.reason().contains(r#"group "test""#),
            "names the group: {error}"
        );
        assert!(
            error.reason().ends_with("; last consumer error 12s ago"),
            "names the last consumer error's age: {error}"
        );
        assert_eq!(
            std::error::Error::source(&error)
                .and_then(|e| e.downcast_ref::<SourceError>())
                .map(SourceError::reason),
            Some("consumer poll: SSL"),
            "carries the last consumer error"
        );
    }

    /// A member inside the deadline keeps running, and the deadline
    /// itself is exclusive: waiting exactly `assignment_timeout` is
    /// still inside it.
    #[test]
    fn a_member_inside_the_deadline_keeps_running() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::from_secs(300);

        assert!(
            assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                Duration::from_secs(299),
                Some("a revocation"),
                None
            )
            .is_none()
        );
        assert!(
            assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                Duration::from_secs(300),
                Some("a revocation"),
                None
            )
            .is_none(),
            "the deadline is exclusive"
        );
    }

    /// A zero timeout disables the deadline in either window, however
    /// long the member has held nothing.
    #[test]
    fn a_zero_timeout_disables_the_deadline() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::ZERO;
        cfg.startup_timeout = Duration::ZERO;
        let a_day = Duration::from_secs(86_400);

        assert!(
            assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                a_day,
                Some("a revocation"),
                None
            )
            .is_none()
        );
        assert!(
            assignment_deadline_error(&cfg, &test_store().brokers, a_day, None, None).is_none(),
            "a member still waiting for its first assignment"
        );
    }

    /// Before the first assignment `startup_timeout` is the deadline,
    /// and the much longer `assignment_timeout` does not govern that
    /// window. Its error names the topic, the brokers and the last
    /// consumer error with its age.
    #[test]
    fn the_startup_window_has_its_own_deadline_and_message() {
        let mut cfg = test_config();
        cfg.startup_timeout = Duration::from_secs(30);
        cfg.assignment_timeout = Duration::from_secs(300);

        assert!(
            assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                Duration::from_secs(30),
                None,
                None
            )
            .is_none(),
            "the deadline is exclusive"
        );
        let error = assignment_deadline_error(
            &cfg,
            &test_store().brokers,
            Duration::from_secs(31),
            None,
            Some((
                Duration::from_secs(2),
                &SourceError::retryable("consumer poll: SSL"),
            )),
        )
        .expect("the startup deadline has passed");

        assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
        assert!(
            error
                .reason()
                .contains("no partition assignment within 31s"),
            "{error}"
        );
        assert!(
            error.reason().contains(r#"topic "orders""#),
            "names the topic: {error}"
        );
        assert!(
            error.reason().contains(r#"brokers "localhost:9092""#),
            "names the brokers: {error}"
        );
        assert_eq!(
            spate_core::error::chain(&error),
            format!(
                "source error (Fatal): {}; last consumer error 2s ago: source error \
                 (Retryable): consumer poll: SSL",
                error.reason().split("; last").next().unwrap()
            ),
            "names the last consumer error: {error}"
        );
    }

    /// `open` opens the startup window, and a loss before the first
    /// assignment leaves it alone: the member is still starting up, so
    /// `startup_timeout` keeps governing and the wait keeps running from
    /// `open` rather than from the event.
    #[test]
    fn a_loss_before_the_first_assignment_stays_in_the_startup_window() {
        let mut source =
            KafkaSource::new(test_config(), test_store()).expect("the config validates");
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");

        let opened_at = source
            .assignment_wait
            .as_ref()
            .expect("open arms the startup wait")
            .since;

        source.note_assignment_loss("a revocation".to_owned());

        let wait = source.assignment_wait.as_ref().expect("still waiting");
        assert!(wait.cause.is_none(), "the startup window still governs");
        assert_eq!(wait.since, opened_at, "the wait still runs from open");
    }

    /// `poll_events` reports the deadline error ahead of the consumer
    /// poll, so the transport errors of brokers it cannot reach do not
    /// hide it.
    #[test]
    fn poll_events_reports_an_expired_deadline() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::from_millis(1);
        let mut source = opened_source_with(cfg, &[]);
        let clock = freeze(&mut source);
        source.note_assignment_loss("a revocation".to_owned());
        clock.advance(Duration::from_millis(2));

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("no partition assignment for"), "{e}");
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// The WARN lines saying `assignment_timeout` governs a taken join.
    fn extensions(lines: &[String]) -> Vec<&String> {
        lines
            .iter()
            .filter(|l| l.contains("the group has taken this source's join"))
            .collect()
    }

    /// A source of `consumers` waiting on joins the group has taken, under a
    /// 30 s `startup_timeout` and a 300 s `assignment_timeout`.
    fn joining(consumers: usize) -> (KafkaSource, Arc<TestClock>) {
        let mut cfg = test_config();
        cfg.startup_timeout = Duration::from_secs(30);
        cfg.assignment_timeout = Duration::from_secs(300);
        let (mut source, clock) = opened_unassigned(cfg, consumers);
        for member in &mut source.members {
            member.member_id = Some(true);
        }
        (source, clock)
    }

    /// Poll once and assert the fatal error of the `startup_timeout` window.
    fn assert_startup_error(source: &mut KafkaSource) {
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(
                    e.reason().starts_with("no partition assignment within"),
                    "{e}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// A source whose joins the group has taken outlives `startup_timeout`,
    /// says so once, and fails at `assignment_timeout` counted from `open`.
    /// Regression for #3053.
    #[test]
    fn a_taken_join_waits_until_assignment_timeout() {
        let (mut source, clock) = joining(2);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            clock.advance(Duration::from_secs(30) + Duration::from_nanos(1));
            poll_quiet(&mut source);
            clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
            poll_quiet(&mut source);
        });
        let extensions = extensions(&lines);
        assert_eq!(extensions.len(), 1, "{lines:?}");
        assert!(extensions[0].contains("test"), "{lines:?}");
        assert!(extensions[0].contains("orders"), "{lines:?}");

        clock.advance(Duration::from_nanos(1));
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(
                    e.reason().starts_with(
                        "no partition assignment for 300.000000001s after joining the group \
                         (group \"test\", topic \"orders\")"
                    ),
                    "{e}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// The startup window governs a taken join up to and including
    /// `startup_timeout`.
    #[test]
    fn a_taken_join_is_not_extended_before_startup_timeout() {
        let (mut source, clock) = joining(1);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            clock.advance(Duration::from_secs(30));
            poll_quiet(&mut source);
        });
        assert!(extensions(&lines).is_empty(), "{lines:?}");
        let wait = source.assignment_wait.as_ref().expect("still waiting");
        assert_eq!(wait.cause, None);
    }

    /// An offer that is already queued when `startup_timeout` passes is
    /// accepted.
    #[test]
    fn an_offer_queued_at_startup_timeout_is_accepted() {
        let (mut source, clock) = joining(1);
        push_intent(&source, Intent::Assign(tpl_of(&[0])));
        clock.advance(Duration::from_secs(31));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => {
                assert_eq!(lanes.len(), 1);
            }
            other => panic!("expected the offer's lane, got {other:?}"),
        }
        assert_eq!(source.committable_partitions(0), [0]);
        assert!(source.assignment_wait.is_none());
    }

    /// A source with the `group.instance.id` `instance` and no member id,
    /// waiting on its join under a 30 s `startup_timeout` and a 300 s
    /// `assignment_timeout`. The group coordinator gives `answer`.
    fn joining_static(instance: &str, answer: Option<JoinAnswer>) -> (KafkaSource, Arc<TestClock>) {
        let mut cfg = test_config();
        cfg.startup_timeout = Duration::from_secs(30);
        cfg.assignment_timeout = Duration::from_secs(300);
        cfg.rdkafka
            .insert("group.instance.id".to_owned(), instance.to_owned());
        let (mut source, clock) = opened_unassigned(cfg, 1);
        source.members[0].member_id = Some(false);
        source.members[0].join_answer = Some(answer);
        (source, clock)
    }

    /// How many requests the source sent about its join.
    fn queries(source: &KafkaSource) -> usize {
        source.members[0].join_queries.len()
    }

    /// A static member outlives `startup_timeout` once the group says it
    /// holds the join, and then fails at `assignment_timeout`. Regression for
    /// #3060.
    #[test]
    fn a_held_static_join_waits_until_assignment_timeout() {
        let (mut source, clock) = joining_static("a", Some(JoinAnswer::Held));
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            clock.advance(Duration::from_secs(25));
            poll_quiet(&mut source);
            poll_quiet(&mut source);
            clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
            poll_quiet(&mut source);
            clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
            poll_quiet(&mut source);
        });
        assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
        assert_eq!(queries(&source), 1, "nothing is asked after `Held`");

        clock.advance(Duration::from_nanos(1));
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains("after joining the group"), "{e}");
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// A static member fails at `startup_timeout` under any other answer, or
    /// none.
    #[test]
    fn a_static_join_the_group_does_not_hold_fails_at_startup_timeout() {
        for answer in [
            None,
            Some(JoinAnswer::NotHeld),
            Some(JoinAnswer::Failed(RDKafkaErrorCode::OperationTimedOut)),
        ] {
            let (mut source, clock) = joining_static("a", answer);
            clock.advance(Duration::from_secs(25));
            poll_quiet(&mut source);
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 1, "{answer:?}");
            clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
            assert_startup_error(&mut source);
        }
    }

    /// The source asks again one second after an answer that is not `Held`,
    /// and a later `Held` still counts.
    #[test]
    fn a_static_join_is_asked_about_once_a_second() {
        let (mut source, clock) = joining_static("a", Some(JoinAnswer::NotHeld));
        clock.advance(Duration::from_secs(25));
        poll_quiet(&mut source);
        poll_quiet(&mut source);
        source.members[0].join_answer = Some(Some(JoinAnswer::Held));
        clock.advance(Duration::from_secs(1) - Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 1);
        clock.advance(Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 2);
        poll_quiet(&mut source);
        clock.advance(Duration::from_secs(5));
        poll_quiet(&mut source);
    }

    /// One request is out at a time.
    #[test]
    fn a_static_join_waits_for_an_answer_before_it_asks_again() {
        let (mut source, clock) = joining_static("a", None);
        clock.advance(Duration::from_secs(25));
        for _ in 0..4 {
            poll_quiet(&mut source);
            clock.advance(Duration::from_secs(1));
        }
        assert_eq!(queries(&source), 1);
    }

    /// The source asks from 5 s before `startup_timeout`, and each request
    /// fails by then.
    #[test]
    fn a_static_join_is_asked_about_near_startup_timeout() {
        let (mut source, clock) = joining_static("a", None);
        clock.advance(Duration::from_secs(25) - Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(queries(&source), 0);
        clock.advance(Duration::from_nanos(1));
        poll_quiet(&mut source);
        assert_eq!(source.members[0].join_queries, [Duration::from_secs(5)]);
    }

    /// Under a `startup_timeout` shorter than 10 s the source asks in its last
    /// half, and the request's limit is at least 1 ms.
    #[test]
    fn a_short_startup_timeout_is_asked_about_in_its_last_half() {
        for (timeout, limit) in [
            (Duration::from_secs(4), Duration::from_secs(2)),
            (Duration::from_millis(1), Duration::from_millis(1)),
        ] {
            let (mut source, clock) = joining_static("a", None);
            source.config.startup_timeout = timeout;
            clock.advance(timeout / 2 - Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 0, "{timeout:?}");
            clock.advance(Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(source.members[0].join_queries, [limit], "{timeout:?}");
        }
    }

    /// Nothing is asked about a join the group is known to have taken, with
    /// `startup_timeout` off, or for a member with no instance id.
    #[test]
    fn only_a_waiting_static_member_is_asked_about() {
        let (mut taken, taken_clock) = joining_static("a", None);
        taken.members[0].member_id = Some(true);
        let (mut off, off_clock) = joining_static("a", None);
        off.config.startup_timeout = Duration::ZERO;
        let (empty, empty_clock) = joining_static("", None);
        let (mut dynamic, dynamic_clock) = joining(1);
        dynamic.members[0].member_id = Some(false);
        for (name, mut source, clock) in [
            ("taken", taken, taken_clock),
            ("off", off, off_clock),
            ("empty", empty, empty_clock),
            ("dynamic", dynamic, dynamic_clock),
        ] {
            clock.advance(Duration::from_secs(30));
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 0, "{name}");
        }
    }

    /// An accepted assignment drops the request still out, which holds a
    /// reference to the consumer.
    #[test]
    fn an_accepted_assignment_drops_the_request_about_the_join() {
        let (mut source, clock) = joining_static("a", None);
        clock.advance(Duration::from_secs(25));
        poll_quiet(&mut source);
        assert_eq!(Arc::strong_count(&source.members[0].consumer), 2);
        push_intent(&source, Intent::Assign(tpl_of(&[0])));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => drop(lanes),
            other => panic!("expected the offer's lane, got {other:?}"),
        }
        assert_eq!(Arc::strong_count(&source.members[0].consumer), 1);
    }

    /// With `assignment_timeout` off, a taken join is waited for without a
    /// deadline.
    #[test]
    fn a_taken_join_has_no_deadline_when_assignment_timeout_is_off() {
        let (mut source, clock) = joining(1);
        source.config.assignment_timeout = Duration::ZERO;
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            clock.advance(Duration::from_hours(24));
            poll_quiet(&mut source);
            poll_quiet(&mut source);
        });
        assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
    }

    /// With `startup_timeout` off, `assignment_timeout` does not end the
    /// wait for a first assignment.
    #[test]
    fn a_taken_join_has_no_deadline_when_startup_timeout_is_off() {
        let (mut source, clock) = joining(1);
        source.config.startup_timeout = Duration::ZERO;
        clock.advance(Duration::from_hours(24));
        poll_quiet(&mut source);
    }

    /// One consumer the group has not taken keeps the source under
    /// `startup_timeout`.
    #[test]
    fn a_consumer_without_a_member_id_keeps_the_startup_deadline() {
        let (mut source, clock) = joining(2);
        source.members[1].member_id = Some(false);
        clock.advance(Duration::from_secs(31));
        assert_startup_error(&mut source);
    }

    /// A coordinator move clears the client's member id until it rejoins. A
    /// `startup_timeout` that passes meanwhile does not end the run.
    #[test]
    fn a_taken_join_is_remembered_when_the_member_id_is_cleared() {
        let (mut source, clock) = joining(2);
        poll_quiet(&mut source);
        source.members[0].member_id = Some(false);
        clock.advance(Duration::from_secs(31));
        poll_quiet(&mut source);
    }

    /// An offer held for the other consumer's when `startup_timeout` passes
    /// is accepted with it.
    #[test]
    fn an_offer_held_for_a_peer_at_startup_timeout_is_accepted() {
        let (mut source, clock) = joining(2);
        clock.advance(Duration::from_secs(29));
        push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0])));
        poll_quiet(&mut source);
        push_intent_to(&source, 1, Intent::Assign(tpl_of(&[1])));
        clock.advance(Duration::from_secs(2));
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesAssigned(lanes)) => assert_eq!(lanes.len(), 2),
            other => panic!("expected both lanes, got {other:?}"),
        }
    }

    /// A start position that keeps failing leaves the source under
    /// `startup_timeout`.
    #[test]
    fn a_failing_start_keeps_the_startup_deadline() {
        let (mut source, clock) = joining(1);
        source.members[0].phase = Phase::Held(tpl_of(&[0]));
        source.start_retry_at = Some(source.clock.now() + START_RETRY_PACE);
        clock.advance(Duration::from_secs(31));
        assert_startup_error(&mut source);
    }

    /// An `assignment_timeout` that has passed as well extends nothing, so
    /// the run ends with the startup error and no line says it waits.
    #[test]
    fn a_shorter_assignment_timeout_does_not_extend_a_taken_join() {
        let (mut source, clock) = joining(1);
        source.config.assignment_timeout = Duration::from_secs(20);
        clock.advance(Duration::from_secs(31));
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            assert_startup_error(&mut source);
        });
        assert!(extensions(&lines).is_empty(), "{lines:?}");
    }

    /// A source that names a missing topic never joins, so it fails at
    /// `startup_timeout`.
    #[test]
    fn a_missing_topic_keeps_the_startup_deadline() {
        let cluster = MockKafka::new();
        let mut cfg = test_config();
        cfg.startup_timeout = Duration::from_secs(30);
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let (mut source, clock) = opened_unassigned_over(cfg, store, 1);
        spate_test::wait_until(HANG, "the missing topic's error", || {
            let _ = source.poll_events(Duration::from_millis(50));
            source.last_consumer_error.is_some()
        });
        clock.advance(Duration::from_secs(31));
        assert_startup_error(&mut source);
    }

    /// Drive `poll_events` until the consumer has reported a broker
    /// transport failure and its latest error is `AllBrokersDown`.
    fn poll_until_brokers_down(source: &mut KafkaSource) {
        let (mut transport, mut down) = (false, false);
        spate_test::wait_until(HANG, "a transport failure, then AllBrokersDown", || {
            if let Err(e) = source.poll_events(Duration::from_millis(50)) {
                let e = spate_core::error::chain(&e);
                transport |= e.contains("BrokerTransportFailure");
                down = e.contains("AllBrokersDown");
            }
            transport && down
        });
    }

    /// The deadline error names the last consumer error with librdkafka's
    /// text, and `AllBrokersDown` is never that error.
    fn assert_names_the_transport_failure(source: &mut KafkaSource, window: &str) {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(e.reason().contains(window), "{e}");
                assert!(e.reason().contains("last consumer error"), "{e}");
                let shown = spate_core::error::chain(&e);
                assert!(shown.contains("BrokerTransportFailure"), "{shown}");
                assert!(shown.contains("Connection refused"), "{shown}");
                assert!(!shown.contains("AllBrokersDown"), "{shown}");
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// Pins that a consumer error carries the client's error and that
    /// neither it nor the lines logged while polling show a configured
    /// password.
    #[cfg(feature = "tls")]
    #[test]
    fn a_consumer_error_carries_no_configured_password() {
        let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        for (key, value) in [
            ("security.protocol", "sasl_plaintext"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.username", "spate"),
            ("sasl.password", "hunter2"),
        ] {
            store.rdkafka.insert(key.to_owned(), value.into());
        }
        let mut failed = None;
        let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
            let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
            freeze(&mut source);
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");
            spate_test::wait_until(HANG, "a consumer error", || {
                failed = source.poll_events(Duration::from_millis(50)).err();
                failed.is_some()
            });
        });
        let failed = failed.expect("set by the wait");
        assert!(
            spate_core::error::find_source::<rdkafka::error::KafkaError>(&failed).is_some(),
            "{failed:?}"
        );
        for shown in [spate_core::error::chain(&failed), format!("{failed:?}")] {
            assert!(!shown.contains("hunter2"), "{shown}");
        }
        assert!(!lines.is_empty());
        for line in &lines {
            assert!(!line.contains("hunter2"), "{line}");
        }
    }

    /// The deadline error gives the last consumer error's age as time
    /// before the error is reported, which holds for an error recorded
    /// after the deadline passed.
    #[test]
    fn an_error_after_the_deadline_is_reported_by_its_age() {
        let (mut source, clock) = opened_unassigned(test_config(), 1);
        clock.advance(Duration::from_secs(10));
        spate_test::wait_until(HANG, "a consumer error", || {
            let _ = source.poll_events(Duration::from_millis(50));
            source.last_consumer_error.is_some()
        });

        // The deadline passed 1ns after `open`, before the error arrived.
        source.config.startup_timeout = Duration::from_nanos(1);
        clock.advance(Duration::from_secs(2));
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(!e.reason().contains("before the deadline"), "{e}");
                let shown = spate_core::error::chain(&e);
                assert!(
                    shown.contains("; last consumer error 2s ago: ")
                        && shown.contains("consumer poll: "),
                    "{shown}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// A member that never joins because its brokers refuse the
    /// connection fails at `startup_timeout` with the refusal in the
    /// error. Regression for #711.
    #[test]
    fn the_startup_deadline_names_the_last_consumer_error() {
        let (mut source, clock) = opened_unassigned(test_config(), 1);

        poll_until_brokers_down(&mut source);
        source.config.startup_timeout = Duration::from_nanos(1);
        clock.advance(Duration::from_secs(1));
        assert_names_the_transport_failure(&mut source, "no partition assignment within");
    }

    /// A member that lost its partitions and cannot reach a broker fails
    /// at `assignment_timeout` with the refusal in the error.
    /// Regression for #711.
    #[test]
    fn the_assignment_deadline_names_the_last_consumer_error() {
        let mut source = opened_source(&[]);
        let clock = freeze(&mut source);
        source.note_assignment_loss("a revocation".to_owned());

        poll_until_brokers_down(&mut source);
        source.config.assignment_timeout = Duration::from_nanos(1);
        clock.advance(Duration::from_secs(1));
        assert_names_the_transport_failure(&mut source, "no partition assignment for");
    }

    /// Whether `outcome` is the assignment deadline's error.
    fn is_deadline_error(outcome: &Result<SourceEvent<KafkaLane>, SourceError>) -> bool {
        matches!(outcome, Err(e) if e.reason().starts_with("no partition assignment"))
    }

    /// The startup window runs on the source's clock from `open` and
    /// ends once that clock is past `startup_timeout`.
    #[test]
    fn the_startup_window_ends_at_startup_timeout() {
        let mut cfg = test_config();
        cfg.startup_timeout = Duration::from_secs(30);
        let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let clock = freeze(&mut source);
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");

        clock.advance(Duration::from_secs(30));
        let outcome = source.poll_events(Duration::from_millis(50));
        assert!(!is_deadline_error(&outcome), "{outcome:?}");
        clock.advance(Duration::from_nanos(1));
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(
                    e.reason()
                        .starts_with("no partition assignment within 30.000000001s"),
                    "{e}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// The assignment window runs on the source's clock from the loss of
    /// the last partition and ends once that clock is past
    /// `assignment_timeout`.
    #[test]
    fn the_assignment_window_runs_from_the_loss() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::from_secs(300);
        let mut source = opened_source_with(cfg, &[]);
        let clock = freeze(&mut source);
        clock.advance(Duration::from_secs(3600));
        source.note_assignment_loss("a revocation".to_owned());

        clock.advance(Duration::from_secs(300));
        let outcome = source.poll_events(Duration::from_millis(50));
        assert!(!is_deadline_error(&outcome), "{outcome:?}");
        clock.advance(Duration::from_nanos(1));
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                assert!(
                    e.reason().starts_with(
                        "no partition assignment for 300.000000001s after a revocation"
                    ),
                    "{e}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// The deadline error gives the last consumer error's age on the
    /// source's clock.
    #[test]
    fn the_deadline_error_gives_the_last_errors_age() {
        let (mut source, clock) = opened_unassigned(test_config(), 1);
        spate_test::wait_until(HANG, "a consumer error", || {
            let _ = source.poll_events(Duration::from_millis(50));
            source.last_consumer_error.is_some()
        });

        source.config.startup_timeout = Duration::from_secs(10);
        clock.advance(Duration::from_secs(12));
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                let shown = spate_core::error::chain(&e);
                assert!(
                    shown.contains("; last consumer error 12s ago: ")
                        && shown.contains("consumer poll: "),
                    "{shown}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// The revocation that releases a member's last partitions arms the
    /// deadline, once `unassign` completes it on the following call.
    /// This is the path every eager rebalance takes.
    #[test]
    fn a_revocation_arms_the_deadline() {
        let mut source = opened_source(&[(0, 0)]);
        push_intent(&source, Intent::Revoke(source.tpl_for([0])));

        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::LanesRevoked { lanes, barrier }) => {
                assert_eq!(lanes, vec![LaneId(0)]);
                barrier.arrive(); // the driver drained
            }
            other => panic!("expected LanesRevoked, got {other:?}"),
        }

        poll_quiet(&mut source);
        let wait = source
            .assignment_wait
            .as_ref()
            .expect("the release arms it");
        assert_eq!(wait.cause.as_deref(), Some("a revocation"));
    }

    /// A rebalance error that gives up every partition is the last
    /// consumer error, so the deadline error carries its code as the
    /// source.
    #[test]
    fn a_rebalance_error_is_the_deadline_errors_source() {
        let mut cfg = test_config();
        cfg.assignment_timeout = Duration::from_secs(300);
        let mut source = opened_source_with(cfg, &[]);
        let clock = freeze(&mut source);
        push_error(&source, RDKafkaErrorCode::RebalanceInProgress);
        let first = source.poll_events(Duration::ZERO);
        assert!(first.is_err(), "{first:?}");
        clock.advance(Duration::from_secs(301));
        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                let shown = spate_core::error::chain(&e);
                assert_eq!(e.class(), ErrorClass::Fatal, "{shown}");
                assert!(
                    shown.contains("; last consumer error 301s ago: "),
                    "{shown}"
                );
                assert_eq!(
                    spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                    Some(&RDKafkaErrorCode::RebalanceInProgress),
                    "{shown}"
                );
            }
            other => panic!("expected the deadline error, got {other:?}"),
        }
    }

    /// An assignment clears the deadline and the recorded consumer error
    /// even when it is empty. A group with more members than partitions
    /// hands some member nothing, and that member keeps running: it is in
    /// the group, and the next rebalance can give it partitions.
    #[test]
    fn an_accepted_empty_assignment_clears_the_deadline() {
        let mut source = opened_source(&[]);
        push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

        match source.poll_events(Duration::ZERO) {
            Err(e) => {
                assert!(e.reason().contains("rebalance error"), "{e}");
                assert_eq!(
                    spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                    Some(&RDKafkaErrorCode::RebalanceInProgress)
                );
            }
            other => panic!("expected the classified error, got {other:?}"),
        }
        let cause = source
            .assignment_wait
            .as_ref()
            .and_then(|wait| wait.cause.clone())
            .expect("the error arms the deadline");
        assert!(
            cause == "a rebalance error",
            "the error arms the deadline and names itself: {cause}"
        );

        source.last_consumer_error = Some((
            Stopwatch::start(&*source.clock),
            SourceError::retryable("consumer poll: SSL"),
        ));
        push_intent(&source, Intent::Assign(TopicPartitionList::new()));
        poll_quiet(&mut source);
        assert!(source.assignment_wait.is_none());
        assert!(source.last_consumer_error.is_none());
    }
}

/// The retained set that prunes per-partition metric series must exclude
/// revoked partitions, so the prune can zero the lag they left behind.
#[test]
fn retained_partition_ids_drop_revoked_partitions() {
    let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);

    revoke_lanes(&mut source, 0, &[2]);

    let mut kept: Vec<u32> = source
        .retained_partition_ids()
        .iter()
        .map(|p| p.0)
        .collect();
    kept.sort_unstable();
    assert_eq!(kept, vec![0, 1], "revoked partition 2 is not retained");
}

/// The prune reaches the connector's per-partition series as well as the
/// lag family. `publish_stats` follows the live assignment, which an
/// eager revoke empties for every window until the new assignment lands,
/// so this is the only place `partition_not_fetching` is released.
#[test]
fn the_prune_releases_the_connector_partition_series() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        let meter = runtime_meter(MetricRole::Source, "prune", "source");
        source.members[0].stats = Some(crate::metrics::KafkaConsumerStatsMetrics::new(meter, true));
        let stats = parked(&[0, 1]);
        let owned = source.retained_partition_ids();
        source.members[0]
            .stats
            .as_mut()
            .expect("stats metrics")
            .update(&stats, "orders", &owned);

        revoke_lanes(&mut source, 0, &[1]);
        source.prune_partition_series();
    });
    let rendered = handle.render();
    let std = r#"pipeline="prune",component="source",component_type="kafka""#;
    assert!(
        rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{std},partition="1"}} 0"#
        )),
        "the lost partition was not released:\n{rendered}"
    );
    assert!(
        rendered.contains(&format!(
            r#"spate_kafka_source_partition_not_fetching{{{std},partition="0"}} 1"#
        )),
        "the retained partition lost its value:\n{rendered}"
    );
}

/// A snapshot for `orders` in which each partition is stopped.
fn parked(partitions: &[i32]) -> Statistics {
    Statistics {
        topics: std::collections::HashMap::from([(
            "orders".to_owned(),
            rdkafka::statistics::Topic {
                topic: "orders".to_owned(),
                partitions: partitions
                    .iter()
                    .map(|&pid| {
                        (
                            pid,
                            rdkafka::statistics::Partition {
                                partition: pid,
                                fetch_state: "stopped".to_owned(),
                                ..Default::default()
                            },
                        )
                    })
                    .collect(),
                ..Default::default()
            },
        )]),
        ..Default::default()
    }
}

mod lag {
    use super::*;
    use rdkafka::statistics::{Partition, Topic};
    use spate_core::metrics::{ComponentLabels, names};
    use std::collections::HashMap;

    /// Run `f` over a `SourceMetrics` whose component name is unique to the
    /// call, and return the exposition with the standard label string its
    /// series carry.
    fn render(f: impl FnOnce(&SourceMetrics)) -> (String, String) {
        let component = spate_test::unique_name("source");
        let std = format!(r#"pipeline="orders",component="{component}",component_type="kafka""#);
        let rendered = spate_test::render_metrics(|| {
            let m = SourceMetrics::new(&ComponentLabels::new("orders", component, "kafka"));
            f(&m);
        });
        (rendered, std)
    }

    /// `(partition, consumer_lag)` pairs into a snapshot for `orders`.
    fn stats(parts: &[(i32, i64)]) -> Statistics {
        Statistics {
            topics: HashMap::from([(
                "orders".to_owned(),
                Topic {
                    topic: "orders".to_owned(),
                    partitions: parts
                        .iter()
                        .map(|&(pid, consumer_lag)| {
                            (
                                pid,
                                Partition {
                                    partition: pid,
                                    consumer_lag,
                                    ..Default::default()
                                },
                            )
                        })
                        .collect(),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    /// The regression this pins: a maximally backlogged consumer must publish
    /// its backlog, per partition, at full magnitude.
    #[test]
    fn a_large_backlog_publishes_per_partition_lag() {
        let (rendered, std) = render(|m| {
            publish_lag(
                &stats(&[(0, 150_000_000), (1, 90_000_000)]),
                "orders",
                &[PartitionId(0), PartitionId(1)],
                m,
            );
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="0"}} 150000000"#
            )),
            "backlogged partition must report its lag:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="1"}} 90000000"#
            )),
            "every owned partition gets its own series:\n{rendered}"
        );
    }

    /// There is no aggregate series: readers aggregate in the query layer.
    /// An unlabeled series sharing this family name would make
    /// `sum(spate_source_lag_records)` double-count.
    #[test]
    fn no_unlabelled_aggregate_series_is_published() {
        let (rendered, _std) = render(|m| {
            publish_lag(
                &stats(&[(0, 17), (1, 4)]),
                "orders",
                &[PartitionId(0), PartitionId(1)],
                m,
            );
        });
        let series = spate_test::metric_series(&rendered, names::SOURCE_LAG_RECORDS, &[]);
        assert!(
            series.iter().all(|s| s.label("partition").is_some()),
            "every lag series must carry a partition label:\n{rendered}"
        );
    }

    /// `consumer_lag = -1` means "not measured yet", covering the period
    /// before the first commit and before the partition leader has
    /// answered. Publishing it
    /// as `0` would read as "caught up" on exactly the consumer that is
    /// most behind.
    #[test]
    fn unknown_lag_registers_no_series() {
        let (rendered, _std) = render(|m| {
            publish_lag(
                &stats(&[(0, -1), (1, -1)]),
                "orders",
                &[PartitionId(0), PartitionId(1)],
                m,
            );
        });
        assert!(
            !rendered.contains("spate_source_lag_records"),
            "an all-unknown snapshot must publish nothing:\n{rendered}"
        );
    }

    /// A mixed snapshot publishes the partitions that have a number and
    /// stays silent about the rest, rather than dragging the unknown ones
    /// to zero.
    #[test]
    fn mixed_snapshot_publishes_only_known_partitions() {
        let (rendered, std) = render(|m| {
            publish_lag(
                &stats(&[(0, 4_200), (1, -1)]),
                "orders",
                &[PartitionId(0), PartitionId(1)],
                m,
            );
        });
        assert!(rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="0"}} 4200"#
        )));
        assert!(
            !rendered.contains(r#"partition="1""#),
            "unknown partition must be absent:\n{rendered}"
        );
    }

    /// Once measured, a partition holds its last value through snapshots
    /// where librdkafka temporarily reports the lag as unknown (a leader
    /// change, say). Dropping to `0` would look like a drain that never
    /// happened.
    #[test]
    fn a_known_partition_holds_its_value_when_lag_goes_unknown() {
        let (rendered, std) = render(|m| {
            publish_lag(&stats(&[(0, 5_000)]), "orders", &[PartitionId(0)], m);
            publish_lag(&stats(&[(0, -1)]), "orders", &[PartitionId(0)], m);
        });
        assert!(
            rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="0"}} 5000"#
            )),
            "last known value is held:\n{rendered}"
        );
    }

    /// A snapshot for a different topic must not publish anything: the
    /// source owns exactly one topic.
    #[test]
    fn a_snapshot_without_our_topic_publishes_nothing() {
        let (rendered, _std) = render(|m| {
            publish_lag(&stats(&[(0, 900)]), "other-topic", &[PartitionId(0)], m);
        });
        assert!(
            !rendered.contains("spate_source_lag_records"),
            "wrong topic must publish nothing:\n{rendered}"
        );
    }

    /// A partition that moved to another member must contribute nothing
    /// to this member's total, or every reader that sums across
    /// partitions double-counts it.
    ///
    /// The exporter has no deletion and no idle timeout is configured, so
    /// "contribute nothing" cannot mean "disappear"; the series renders
    /// for the life of the process whatever we do with the handle. It
    /// means `0`, which is the truth for a partition this member no
    /// longer owns. Both halves are asserted: the value is zeroed at the
    /// prune, and the ownership filter keeps later snapshots from
    /// reviving it.
    #[test]
    fn revoked_partitions_zero_out_and_stop_updating() {
        let (rendered, std) = render(|m| {
            // Both owned.
            publish_lag(
                &stats(&[(0, 11), (1, 22)]),
                "orders",
                &[PartitionId(0), PartitionId(1)],
                m,
            );
            // Partition 1 is revoked: it leaves the owned set and the
            // prune zeroes it. librdkafka keeps reporting it in the
            // snapshot for a while, so the filter has to hold too.
            m.retain_partitions(&[PartitionId(0)]);
            publish_lag(&stats(&[(0, 33), (1, 44)]), "orders", &[PartitionId(0)], m);
        });
        assert!(rendered.contains(&format!(
            r#"spate_source_lag_records{{{std},partition="0"}} 33"#
        )));
        assert!(
            rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="1"}} 0"#
            )),
            "revoked partition must be zeroed, not left at its last lag:\n{rendered}"
        );
        assert!(
            !rendered.contains(r#"partition="1"} 44"#),
            "revoked partition must not resume updating:\n{rendered}"
        );
    }
}

mod start_offsets {
    use super::*;
    use rdkafka::error::KafkaError;
    use rdkafka::statistics::{Partition, Topic};
    use std::collections::HashMap;

    fn failed() -> KafkaResult<()> {
        Err(KafkaError::OffsetFetch(
            RDKafkaErrorCode::GroupAuthorizationFailed,
        ))
    }

    /// A partition whose lookup failed is left to librdkafka, whatever
    /// the reset policy, so it cannot start past its committed offset.
    #[test]
    fn a_failed_lookup_keeps_the_stored_offset() {
        for committed in [Offset::Invalid, Offset::Offset(3)] {
            assert_eq!(
                start_offset(failed(), committed, Offset::End),
                Some(Offset::Stored)
            );
        }
    }

    #[test]
    fn an_uncommitted_partition_takes_the_reset_policy() {
        assert_eq!(
            start_offset(Ok(()), Offset::Invalid, Offset::Beginning),
            Some(Offset::Beginning)
        );
    }

    #[test]
    fn an_uncommitted_partition_under_latest_starts_at_its_end() {
        assert_eq!(
            start_offset(Ok(()), Offset::Invalid, Offset::End),
            Some(Offset::End)
        );
    }

    #[test]
    fn a_committed_offset_is_kept() {
        assert_eq!(start_offset(Ok(()), Offset::Offset(3), Offset::End), None);
    }

    /// librdkafka's figure for a committed position it does not know.
    const UNKNOWN: i64 = -1001;

    /// One partition of `orders` with the given statistics offsets.
    fn snapshot(
        consumer_lag: i64,
        committed_offset: i64,
        hi_offset: i64,
        ls_offset: i64,
    ) -> Statistics {
        let partition = Partition {
            partition: 0,
            consumer_lag,
            committed_offset,
            hi_offset,
            ls_offset,
            ..Default::default()
        };
        Statistics {
            topics: HashMap::from([(
                "orders".to_owned(),
                Topic {
                    topic: "orders".to_owned(),
                    partitions: HashMap::from([(0, partition)]),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    /// Partition 0's lane, started at commit `at`, and whether a batch of
    /// it started below that commit.
    fn lane(at: Option<i64>, read_below: bool) -> FastMap<i32, Arc<Shared>> {
        let shared = Shared::new(at, -1);
        shared.read_below.store(read_below, Ordering::Relaxed);
        FastMap::from_iter([(0, Arc::new(shared))])
    }

    fn filled(
        mut stats: Statistics,
        lanes: &FastMap<i32, Arc<Shared>>,
        reads_committed: bool,
    ) -> i64 {
        fill_lag(&mut stats, "orders", lanes, reads_committed);
        stats.topics["orders"].partitions[&0].consumer_lag
    }

    #[test]
    fn unknown_lag_is_measured_from_the_assignment_commit() {
        let at = |c| lane(Some(c), false);
        assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), true), 5);
        assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), false), 7);
        assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(0), true), 10);
        assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(10), true), 0);
    }

    #[test]
    fn a_later_librdkafka_commit_keeps_its_figure() {
        assert_eq!(
            filled(snapshot(2, 8, 10, 10), &lane(Some(3), false), true),
            2
        );
    }

    /// librdkafka's committed position from this consumer's earlier
    /// assignment of the partition is measured past. Regression for #1774.
    #[test]
    fn an_earlier_librdkafka_commit_is_measured_past() {
        assert_eq!(
            filled(snapshot(7, 3, 10, 10), &lane(Some(6), false), true),
            4
        );
    }

    /// An end below the assignment commit, such as an end librdkafka kept
    /// from an earlier assignment, leaves the lag unknown.
    #[test]
    fn an_assignment_commit_above_the_end_leaves_the_lag_unknown() {
        assert_eq!(
            filled(snapshot(5, 0, 5, 5), &lane(Some(10), false), true),
            -1
        );
    }

    #[test]
    fn a_librdkafka_commit_above_the_end_leaves_the_lag_unknown() {
        assert_eq!(
            filled(snapshot(-1, 12, 10, 10), &lane(Some(3), false), true),
            -1
        );
    }

    /// Once the lane read below its assignment commit, from the log start,
    /// a reset or a truncation, librdkafka's figure stands.
    #[test]
    fn a_lane_that_read_below_its_commit_keeps_librdkafka_figure() {
        assert_eq!(
            filled(snapshot(4, 6, 10, 10), &lane(Some(8), true), true),
            4
        );
        assert_eq!(
            filled(snapshot(-1, UNKNOWN, 10, 10), &lane(Some(8), true), true),
            -1
        );
    }

    /// Pins that a negative committed offset leaves the lag unknown, and
    /// that the end minus it does not overflow. Regression for #1690.
    #[test]
    fn a_negative_committed_offset_leaves_the_lag_unknown() {
        assert_eq!(
            filled(
                snapshot(-1, UNKNOWN, i64::MAX, i64::MAX),
                &lane(Some(-500), false),
                false
            ),
            -1
        );
    }

    /// No lane, no assignment commit, or no end offset yet, leaves the
    /// lag unknown.
    #[test]
    fn nothing_to_measure_from_stays_unknown() {
        let unknown = || snapshot(-1, UNKNOWN, 10, 10);
        assert_eq!(filled(unknown(), &FastMap::default(), true), -1);
        assert_eq!(filled(unknown(), &lane(None, false), true), -1);
        assert_eq!(
            filled(snapshot(-1, UNKNOWN, -1, -1), &lane(Some(3), false), true),
            -1
        );
    }
}

mod misplaced {
    use super::*;
    use crate::misplaced::testing::{secs, snapshot};

    /// Places `parts` in consumer `k`'s statistics slot, as librdkafka's
    /// callback does.
    fn deliver(source: &KafkaSource, k: usize, ts: i64, parts: &[(i32, i32, i32)]) {
        *source.members[k].consumer.context().stats.lock().unwrap() =
            Some(Box::new(snapshot("orders", ts, parts)));
    }

    /// The poll that reads the snapshot past the limit ends the source.
    fn assert_fails(source: &mut KafkaSource, consumer: usize, partition: i32) {
        let err = source.poll_events(Duration::ZERO).unwrap_err();
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let reason = err.reason();
        for part in [
            format!("consumer {consumer}: partition {partition} of \"orders\""),
            "from broker 1, which does not lead it (broker 2 does)".to_owned(),
            "across 3 statistics snapshots".to_owned(),
        ] {
            assert!(reason.contains(&part), "{part:?} not in {reason}");
        }
    }

    #[test]
    fn poll_events_fails_on_a_partition_left_off_its_leader() {
        let mut source = opened_source(&[(0, 0)]);
        deliver(&source, 0, 0, &[(0, 1, 2)]);
        poll_quiet(&mut source);
        deliver(&source, 0, secs(30), &[(0, 1, 2)]);
        poll_quiet(&mut source);
        deliver(&source, 0, secs(61), &[(0, 1, 2)]);
        assert_fails(&mut source, 0, 0);
    }

    #[test]
    fn zero_turns_the_check_off() {
        let mut cfg = test_config();
        cfg.misplaced_partition_timeout = Duration::ZERO;
        let mut source = opened_source_with(cfg, &[(0, 0)]);
        for i in 0..10 {
            deliver(&source, 0, secs(60 * i), &[(0, 1, 2)]);
            poll_quiet(&mut source);
        }
    }

    /// Each consumer follows its own partitions: consumer 0's snapshots,
    /// which show consumer 1's partition on its leader, do not restart
    /// consumer 1's run.
    #[test]
    fn each_consumer_follows_its_own_partitions() {
        let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
        for ts in [0, secs(30)] {
            deliver(&source, 0, ts, &[(0, 2, 2), (1, 2, 2)]);
            deliver(&source, 1, ts, &[(0, 2, 2), (1, 1, 2)]);
            poll_quiet(&mut source);
        }
        deliver(&source, 0, secs(61), &[(0, 2, 2), (1, 2, 2)]);
        deliver(&source, 1, secs(61), &[(0, 2, 2), (1, 1, 2)]);
        assert_fails(&mut source, 1, 1);
    }

    /// A named rack lets a broker point fetches at a follower, so the
    /// check is off; an empty one names no rack.
    #[test]
    fn a_client_rack_turns_the_check_off() {
        for (rack, fails) in [("az1", false), ("", true)] {
            let mut cfg = test_config();
            cfg.rdkafka
                .insert("client.rack".to_owned(), rack.to_owned());
            let mut source = opened_source_with(cfg, &[(0, 0)]);
            for ts in [0, secs(30)] {
                deliver(&source, 0, ts, &[(0, 1, 2)]);
                poll_quiet(&mut source);
            }
            deliver(&source, 0, secs(61), &[(0, 1, 2)]);
            if fails {
                assert_fails(&mut source, 0, 0);
            } else {
                poll_quiet(&mut source);
            }
        }
    }
}
