use super::*;

/// Pins the cap on units held when no section value or thread count is
/// given: the reader holds at most 96 units, leaves the rest queued, and
/// receives only into the room a settled unit frees.
#[test]
fn the_reader_holds_at_most_96_units() {
    let (mut reader, script, _rt) = reader();
    let receipts: Vec<Receipt> = (0..98)
        .map(|i| script.deliver(descriptor_unit(i)))
        .collect();
    start(&mut reader);
    let lanes = lanes_added(poll(&mut reader));
    assert_eq!(lanes.len(), 96, "lanes opened on the first receive");
    assert_eq!(script.held().len(), 96, "units held");

    script.dead_letter(receipts[0]);
    let revoked = lanes_revoked(poll(&mut reader));
    assert_eq!(revoked.len(), 1, "expected one lane revoked");
    let refill = lanes_added(poll(&mut reader));
    assert_eq!(refill.len(), 1, "lanes opened into the freed room");
    assert_eq!(script.held().len(), 96, "units held after the refill");
    assert_eq!(script.delivered().len(), 97, "one unit stays queued");
}

/// Pins the room rule: each range in progress takes one of
/// `units_held`, a held unit's ranges open before anything is received,
/// oldest unit first, and a unit whose lanes have all retired keeps a
/// slot until its acknowledge settles.
#[test]
fn a_unit_read_in_ranges_holds_one_slot_per_range_in_progress() {
    // One range in progress per slot; the fourth range opens into the
    // slot a retired range frees, ahead of a unit not yet received.
    let (mut reader, script, _rt) = reader_holding(3);
    script.deliver(ranged_unit("a", 4));
    start(&mut reader);
    let first = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(first.len(), 3);
    script.deliver(descriptor_unit(1));
    assert_idle(poll(&mut reader));
    assert_eq!(script.delivered().len(), 1, "received with no room left");
    finish(&mut reader, first[0], 5);
    assert_eq!(lanes_retired(poll(&mut reader)), vec![LaneId(first[0].0)]);
    let fourth = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(fourth.len(), 1, "the fourth range opens alone");
    assert_eq!(delivery_of(&reader, fourth[0]), 0);
    assert_eq!(
        script.delivered().len(),
        1,
        "received before the held ranges opened"
    );

    // Two units received together: the older one's ranges open first,
    // and the newer one opens only after the last of them.
    let (mut reader, script, _rt) = reader_holding(3);
    script.deliver(ranged_unit("a", 4));
    script.deliver(descriptor_unit(1));
    start(&mut reader);
    let first = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(first.len(), 3, "A's ranges opened into every slot");
    assert_eq!(script.delivered().len(), 2, "both units received");
    assert!(first.iter().all(|&p| delivery_of(&reader, p) == 0));
    finish(&mut reader, first[0], 5);
    lanes_retired(poll(&mut reader));
    let fourth = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(fourth.len(), 1);
    assert_eq!(
        delivery_of(&reader, fourth[0]),
        0,
        "B opened before A's last range"
    );
    finish(&mut reader, first[1], 5);
    lanes_retired(poll(&mut reader));
    let next = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(next.len(), 1);
    assert_eq!(
        delivery_of(&reader, next[0]),
        1,
        "B opens after A's last range"
    );

    // A unit whose lane retired while its acknowledge is answered
    // `Retryable` keeps its slot.
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Retryable);
    let (mut reader, _rt) = reader_over(feed.clone(), Some(1), None);
    let a = script.deliver(descriptor_unit(0));
    start(&mut reader);
    let lane = partitions(&lanes_added(poll(&mut reader)));
    finish(&mut reader, lane[0], 5);
    assert_eq!(lanes_retired(poll(&mut reader)), vec![LaneId(lane[0].0)]);
    script.deliver(descriptor_unit(1));
    assert_idle(poll(&mut reader));
    assert_eq!(
        script.delivered().len(),
        1,
        "received while a unit waits on its acknowledge"
    );
    *feed.acknowledge.lock().unwrap() = None;
    let b = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(script.acknowledged(), vec![a], "acknowledged by the sweep");
    assert_eq!(b.len(), 1);
    assert_eq!(delivery_of(&reader, b[0]), 1);
}

/// Pins that a reader with no room left asks the feed for nothing,
/// and receives again into the room a finished unit frees.
#[test]
fn a_full_reader_asks_the_feed_for_no_units() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(Arc::clone(&feed) as Arc<dyn Feed>, Some(1), None);
    script.deliver(descriptor_unit(0));
    script.deliver(descriptor_unit(1));
    start(&mut reader);
    let lane = partitions(&lanes_added(poll(&mut reader)))[0];
    for _ in 0..3 {
        poll(&mut reader);
    }
    assert_eq!(
        *feed.receives.lock().unwrap(),
        vec![1],
        "a receive with no room"
    );
    finish(&mut reader, lane, 3);
    lanes_retired(poll(&mut reader));
    assert_eq!(lanes_added(poll(&mut reader)).len(), 1);
    assert_eq!(*feed.receives.lock().unwrap(), vec![1, 1]);
}
