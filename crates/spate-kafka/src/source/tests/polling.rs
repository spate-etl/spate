use super::*;
use crate::testutil::{ASSIGN_STOP, stop_at};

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

/// Produce one record to partition 0 of `topic` on `cluster`.
fn produce_one(cluster: &MockKafka, topic: &str) {
    produce_to(cluster.bootstrap_servers(), topic, 0);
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

/// One pass reaches a rebalance behind the log lines ahead of it,
/// which one poll does not.
#[test]
fn serving_a_consumer_reaches_a_rebalance_behind_its_log_lines() {
    let cluster = two_partition_mock();
    let (source, members) = open_with_members(&cluster, group_log_config("drop-queued-serve", 1));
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
    let (source, members) = open_with_members(&cluster, group_log_config("drop-queued-line", 1));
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
    let (source, members) = open_with_members(&cluster, group_log_config("drop-queued-passes", 1));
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
