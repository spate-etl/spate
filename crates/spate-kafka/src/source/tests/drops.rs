//! Dropping the source with work outstanding.
//!
//! A test that puts a rebalance on a consumer's queue drops the source as
//! after the controller's last `poll_events`. It stops on librdkafka's group
//! lines and asserts what the drop did, since a drop that hangs depends on a
//! race these lines do not reproduce.

use super::*;
use crate::testutil::{ASSIGN_STOP, returns_within, stop_at};
use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
use spate_test::capture_logs;
use std::sync::mpsc;
use tracing::Level;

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

const REVOKE_STOP: &str = "delegating revoke";

const LOST_STOP: &str = r#"fac="LOST""#;

/// An `unassign` ran, and a serve after it reached this line.
const UNASSIGNED: &str = r#"fac="CLEARASSIGN""#;

/// librdkafka received an `assign` or `unassign` call, and a serve
/// after it reached this line.
const UNASSIGN_OP: &str = "received op ASSIGN";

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
                lines
                    .iter()
                    .any(|l| l.contains("delegating assign")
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
