use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};

/// The first offset `lane` delivers, polling `source` meanwhile.
fn first_offset(source: &mut KafkaSource, lane: &mut KafkaLane) -> i64 {
    let mut first = None;
    spate_test::wait_until(HANG, "the lane delivers", || {
        source
            .poll_events(Duration::from_millis(10))
            .expect("poll_events");
        if let Some(mut batch) = lane.poll(1, Duration::from_millis(100)).expect("lane poll") {
            first = spate_core::source::PayloadBatch::next_payload(&mut batch).map(|p| p.offset);
            return true;
        }
        false
    });
    first.expect("a batch with a record")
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
    let seek: crate::epoch::SeekWith = Box::new(|_, _| Err(KafkaError::Seek("refused".to_owned())));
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
        let queued = || crate::client::queued_on_partition(&consumer, "t", 0).expect("partition");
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
    let mut lanes = live_lanes(&mut source);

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
