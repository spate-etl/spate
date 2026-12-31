use super::*;
use crate::feed::consumer::close_flush;
use crate::feed::gate::Gate;

/// Pins that the feed answers `hands_back` with `true`, so a stopping
/// worker reads to the stop reserve and startup checks its drain timeout.
#[test]
fn a_kafka_feed_hands_back() {
    assert!(idle_feed().hands_back());
}

/// Pins the close's flush share: half of what the close is given, so the
/// commit and the leave keep the other half.
#[test]
fn the_close_flush_keeps_half_of_its_time_for_the_commit() {
    for (within, flush) in [(0, 0), (500, 250), (1000, 500), (10_000, 5000)] {
        assert_eq!(
            close_flush(Duration::from_millis(within)),
            Duration::from_millis(flush)
        );
    }
}

/// Pins that a gate pass begun after the feed stops receiving takes no
/// delivery: the unit stays at the gate, the pass begins no watermark read,
/// and no attempt record is written for it.
#[test]
fn a_unit_at_the_gate_when_the_stop_begins_gets_no_attempt_record() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u0", b"body".to_vec()),
            identity: identity(&feed.core, 0),
        });
    }
    feed.stop_receiving();
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&feed.core),
            feed.producer.clone(),
            attempt::test_lister(&unreachable_config("")),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(10)),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "the pass did not return"
    );
    let st = feed.core.lock();
    assert_eq!(st.gating.len(), 1, "the unit left the gate");
    assert_eq!(st.admitting, 0);
    assert_eq!(feed.core.gate_reads.load(Ordering::SeqCst), 0);
}

/// Pins that stopping a latched feed logs no stop line.
#[test]
fn stopping_a_latched_feed_logs_nothing() {
    let feed = idle_feed();
    feed.core.latch("a test latch");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || feed.stop_receiving());
    assert!(
        !lines.iter().any(|l| l.contains("stopped receiving")),
        "{lines:#?}"
    );
}

/// Pins that the stop line counts every unit the feed holds for the
/// reader: buffered, at the gate and with its attempt write in flight.
#[test]
fn the_stop_line_counts_every_unit_held_for_the_reader() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let buffered = st.tracker.deliver(&tp(0), 1).unwrap();
        let unit = ready(&feed.core, buffered, 1);
        st.ready.push_back(unit);
        let at_gate = st.tracker.deliver(&tp(0), 2).unwrap();
        st.gating.push_back(Gating {
            receipt: at_gate,
            unit: Unit::new("u2", Vec::new()),
            identity: identity(&feed.core, 2),
        });
    }
    // The gate has taken offset 3 and its attempt write is in flight.
    let _admitting = gated(&feed.core, 3);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || feed.stop_receiving());
    let stop = lines
        .iter()
        .find(|l| l.contains("the Kafka feed stopped receiving"))
        .unwrap_or_else(|| panic!("no stop line: {lines:#?}"));
    assert!(stop.contains("buffered=3"), "{stop}");
}

/// Pins that a latch rejects a close the consumer thread has not taken:
/// with no consumer thread, only the latch can settle it.
#[test]
fn a_latch_settles_a_close_the_consumer_thread_has_not_taken() {
    let feed = idle_feed();
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    assert!(closing.try_outcome().is_none(), "settled before the latch");
    feed.core.latch("a test latch");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "a test latch");
}

/// Pins that `close` returns at once while no broker answers: it only
/// stores the close and stops the feed's threads.
#[test]
fn a_close_returns_while_the_broker_is_down() {
    let feed = idle_feed();
    assert!(
        returns_within(HANG, move || {
            drop(feed.close(Duration::from_secs(1)));
        }),
        "the close did not return"
    );
}
