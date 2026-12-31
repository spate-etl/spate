use super::*;
use crate::testutil::stop_at;
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use spate_core::clock::SystemClock;
use spate_test::capture_logs;
use tracing::Level;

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

/// A consumer reads a member id once the group has assigned it, and none
/// while its broker refuses connections.
#[test]
fn a_group_member_reads_its_member_id() {
    let (_cluster, source, _lanes) = assigned_on_mock(0);
    assert!(source.members[0].has_member_id());
    let (source, _clock) = opened_unassigned(test_config(), 1);
    assert!(!source.members[0].has_member_id());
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

/// The first offset `lane` delivers. The client reports retryable errors
/// until it has the partition's metadata.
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
    use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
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
        .block_on(admin.create_partitions(&[NewPartitions::new("orders", 2)], &AdminOptions::new()))
        .expect("add a partition");
    assert!(added.iter().all(Result::is_ok), "{added:?}");

    let mut lane = reassigned(&mut source, &clock, 1);
    produce_to(&brokers, "orders", 1);
    assert_eq!(first_offset_past_errors(&mut source, &mut lane), 0);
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
        if let Ok(SourceEvent::LanesAssigned(new)) = source.poll_events(Duration::from_millis(50)) {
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
        if let Ok(SourceEvent::LanesAssigned(new)) = source.poll_events(Duration::from_millis(50)) {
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
