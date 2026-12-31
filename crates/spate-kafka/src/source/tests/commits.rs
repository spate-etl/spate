use super::*;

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
