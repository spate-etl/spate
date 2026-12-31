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
