use super::*;

/// Pins INV-1 in `commit`: with end-of-input decided at `T`, a
/// watermark below `T` acknowledges nothing, in `commit` or in the sweep
/// after it, and a watermark at `T` acknowledges the unit once.
#[test]
fn commit_acknowledges_only_at_the_terminal_watermark() {
    let (mut reader, script, _rt) = reader();
    let (p, receipt, tracker) = hold_one(&mut reader, &script);
    tracker.set_terminal(5);

    reader.commit(&[(p, 4)]).unwrap();
    assert_eq!(
        script.acknowledged(),
        vec![],
        "acknowledged by commit at W < T"
    );
    reader.settle().unwrap();
    assert_eq!(
        script.acknowledged(),
        vec![],
        "acknowledged by the sweep at W < T"
    );

    reader.commit(&[(p, 5)]).unwrap();
    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins INV-1 in the sweep: a watermark that reached the reader before
/// end-of-input acknowledges the unit only when it equals the terminal
/// watermark the lane then decides.
#[test]
fn the_sweep_acknowledges_only_at_the_terminal_watermark() {
    let (mut reader, script, _rt) = reader();
    let (below, _, below_tracker) = hold_one(&mut reader, &script);
    let (at, at_receipt, at_tracker) = hold_one(&mut reader, &script);
    reader.commit(&[(below, 4), (at, 5)]).unwrap();
    below_tracker.set_terminal(5);
    at_tracker.set_terminal(5);

    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![at_receipt]);
}

/// Pins that renewing from a revocation's wait renews every held unit
/// and acknowledges none, though one has reached its terminal watermark,
/// and that the next sweep acknowledges it. Regression for #1278.
#[test]
fn renewing_during_a_drain_renews_every_held_unit_and_settles_nothing() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let (_, open, _) = hold_one(&mut reader, &script);
    let (at, at_receipt, at_tracker) = hold_one(&mut reader, &script);
    reader.commit(&[(at, 5)]).unwrap();
    at_tracker.set_terminal(5);

    reader.renew_held();
    assert_eq!(script.renewed(), vec![open, at_receipt]);
    assert_eq!(script.acknowledged(), vec![], "acknowledged by the hook");

    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![at_receipt]);
}

/// Pins that a unit answered `Gone` while renewing from a revocation's
/// wait leaves through a revocation on the next poll. Regression for
/// #1278.
#[test]
fn a_unit_gone_during_a_drain_is_revoked_at_the_next_poll() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let (p, receipt, _) = hold_one(&mut reader, &script);
    script.redeliver(receipt);

    reader.renew_held();
    assert!(script.gone().contains(&receipt));
    assert_eq!(lanes_revoked(poll(&mut reader)), vec![LaneId(p.0)]);
}

/// A retryable answer to a renewal from a revocation's wait is retried
/// at the next renewal and fails nothing.
#[test]
fn a_retryable_renew_error_during_a_drain_fails_nothing() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let (_, receipt, _) = hold_one(&mut reader, &script);
    script.refuse_next_renew(FeedErrorKind::Retryable);

    reader.renew_held();
    reader.renew_held();
    assert_eq!(script.renewed(), vec![receipt]);
    poll(&mut reader);
}

/// Pins that a fatal answer to a renewal from a revocation's wait fails
/// the next poll before it settles anything, and that a later renewal
/// does not clear it. Regression for #1278.
#[test]
fn a_renew_error_during_a_drain_fails_the_next_poll() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let (at, _, at_tracker) = hold_one(&mut reader, &script);
    reader.commit(&[(at, 5)]).unwrap();
    at_tracker.set_terminal(5);
    script.refuse_next_renew(FeedErrorKind::Fatal);

    reader.renew_held();
    reader.renew_held();
    let Err(e) = reader.poll_events(Duration::ZERO) else {
        panic!("a fatal renewal did not fail the poll");
    };
    assert!(e.reason().contains("renewing a held unit"), "{e}");
    assert_eq!(script.acknowledged(), vec![], "settled before failing");
}

/// Pins that a fatal answer to a renewal from a revocation's wait fails a
/// stop that follows it, before the stop acknowledges anything.
#[test]
fn a_renew_error_during_a_drain_fails_the_stop() {
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (at, _, at_tracker) = hold_one(&mut reader, &script);
    reader.commit(&[(at, 5)]).unwrap();
    at_tracker.set_terminal(5);
    script.refuse_next_renew(FeedErrorKind::Fatal);

    reader.renew_held();
    let Err(e) = reader.stop_reading() else {
        panic!("a fatal renewal did not fail the stop");
    };
    assert!(e.reason().contains("renewing a held unit"), "{e}");
    assert_eq!(script.acknowledged(), vec![], "settled before failing");
}

/// Pins that a fatal answer to a renewal from a revocation's wait fails a
/// stop on a feed that does not hand back.
#[test]
fn a_renew_error_during_a_drain_fails_a_stop_that_hands_nothing_back() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    hold_one(&mut reader, &script);
    script.refuse_next_renew(FeedErrorKind::Fatal);

    reader.renew_held();
    let Err(e) = reader.stop_reading() else {
        panic!("a fatal renewal did not fail the stop");
    };
    assert!(e.reason().contains("renewing a held unit"), "{e}");
}

/// Pins that a held unit answered `Gone` on renewal logs one warning
/// naming its receipt.
#[test]
fn a_unit_answered_gone_is_logged_once() {
    let (mut reader, script, _rt) = reader();
    start(&mut reader);
    let (_, receipt, _) = hold_one(&mut reader, &script);
    script.redeliver(receipt);

    let logs = spate_test::capture_logs(tracing::Level::WARN, || {
        reader.renew_held();
        poll(&mut reader);
        poll(&mut reader);
    });
    let named: Vec<_> = logs
        .iter()
        .filter(|l| l.contains(&receipt.to_string()))
        .collect();
    assert_eq!(named.len(), 1, "{logs:?}");
}

/// Pins that a unit with nothing to read is held with no part: it takes
/// one of `units_held` until the sweep acknowledges it, and a
/// `Retryable` answer is tried again.
#[test]
fn a_unit_with_nothing_to_read_is_acknowledged_by_the_sweep() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Retryable);
    let (mut reader, _rt) = reader_over(feed.clone(), Some(1), None);
    let test_event = br#"{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"bucket"}"#;
    let a = script.deliver(Unit::new("test-event", test_event.to_vec()));
    start(&mut reader);
    assert_idle(poll(&mut reader));
    script.deliver(descriptor_unit(0));
    assert_idle(poll(&mut reader));
    assert!(script.acknowledged().is_empty());
    assert_eq!(
        script.delivered().len(),
        1,
        "received while a unit with nothing to read waits on its acknowledge"
    );
    *feed.acknowledge.lock().unwrap() = None;
    let lanes = lanes_added(poll(&mut reader));
    assert_eq!(script.acknowledged(), vec![a], "acknowledged by the sweep");
    assert_eq!(lanes.len(), 1);
}
