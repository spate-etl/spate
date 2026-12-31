use super::*;

/// Pins that a whole unit over an object that qualifies for ranges opens
/// one lane per range up to `units_held`, and that every range shares
/// the cursor's one copy of the object's entry.
#[test]
fn a_whole_unit_over_a_qualifying_object_opens_one_lane_per_range() {
    let (mut reader, script, _rt) = reader_holding(3);
    script.deliver(ranged_unit("a", 5));
    start(&mut reader);
    let lanes = lanes_added(poll(&mut reader));
    assert_eq!(lanes.len(), 3, "lanes opened for a unit of five ranges");
    let held = &reader.deliveries[&0];
    assert_eq!(held.lanes.len(), 3);
    let cursor = held.pending.front().expect("two ranges stay pending");
    assert_eq!(
        Arc::strong_count(&cursor.object),
        4,
        "the cursor and three fetchers share one entry"
    );
}

/// Pins that a whole unit over a compressed object opens one lane for
/// the whole object, whether the codec comes from the key or from the
/// configured compression.
#[test]
fn a_whole_unit_over_a_compressed_object_opens_one_lane() {
    for (key, compression) in [
        ("a.ndjson.gz", ObjectCompression::Auto),
        ("a.ndjson", ObjectCompression::Gzip),
    ] {
        let (mut reader, script, _rt) = reader_holding(3);
        reader.parts.packing.compression = compression;
        let object = DescriptorObject {
            key: format!("data/{key}"),
            size: 5 * TARGET,
            etag: Some("\"etag\"".into()),
            last_modified_ms: 1,
        };
        script.deliver(Unit::new(
            "a",
            SplitDescriptor::new(vec![object]).encode().unwrap(),
        ));
        start(&mut reader);
        let lanes = lanes_added(poll(&mut reader));
        assert_eq!(lanes.len(), 1, "{key} under {compression:?}");
        assert!(
            reader.deliveries[&0].pending.is_empty(),
            "{key} under {compression:?} left a part pending"
        );
    }
}

/// Pins that a unit with more ranges than `units_held` finishes: each
/// range retires once its terminal watermark is committed, or at once
/// when it emitted nothing, and the unit is acknowledged once, after
/// the last.
#[test]
fn a_unit_with_more_ranges_than_units_held_finishes() {
    let (mut reader, script, _rt) = reader_holding(1);
    let receipt = script.deliver(ranged_unit("a", 3));
    start(&mut reader);
    for i in 0..3 {
        let lane = partitions(&lanes_added(poll(&mut reader)));
        assert_eq!(lane.len(), 1, "range {i}");
        reader.lanes[&lane[0]].tracker.set_terminal(7);
        reader.commit(&[(lane[0], 6)]).unwrap();
        assert!(
            matches!(poll(&mut reader), SourceEvent::CommitReady { .. }),
            "range {i} left below its terminal watermark"
        );
        assert_eq!(script.acknowledged(), vec![], "acknowledged at range {i}");
        reader.commit(&[(lane[0], 7)]).unwrap();
        if i < 2 {
            assert_eq!(lanes_retired(poll(&mut reader)), vec![LaneId(lane[0].0)]);
            assert_eq!(script.acknowledged(), vec![], "acknowledged at range {i}");
        }
    }
    assert_eq!(script.acknowledged(), vec![receipt]);

    // Ranges that emit nothing retire in the sweep, with no commit.
    let (mut reader, script, _rt) = reader_holding(1);
    let receipt = script.deliver(ranged_unit("a", 2));
    start(&mut reader);
    for i in 0..2 {
        let lane = partitions(&lanes_added(poll(&mut reader)));
        assert_eq!(lane.len(), 1, "range {i}");
        reader.lanes[&lane[0]].tracker.set_terminal(0);
        assert_eq!(lanes_retired(poll(&mut reader)), vec![LaneId(lane[0].0)]);
    }
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins INV-1 across ranges: a unit is acknowledged only after every
/// range has opened and reached its terminal watermark, on the commit
/// path and in the sweep.
#[test]
fn a_unit_read_in_ranges_is_acknowledged_only_after_every_range() {
    let (mut reader, script, _rt) = reader_holding(2);
    let receipt = script.deliver(ranged_unit("a", 2));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 2);
    for &p in &lanes {
        reader.lanes[&p].tracker.set_terminal(5);
    }
    reader.commit(&[(lanes[0], 5), (lanes[1], 4)]).unwrap();
    assert_eq!(script.acknowledged(), vec![], "acknowledged by commit");
    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![], "acknowledged by the sweep");
    reader.commit(&[(lanes[1], 5)]).unwrap();
    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![receipt]);

    // Every open range done is not enough while a range is pending.
    let (mut reader, script, _rt) = reader_holding(2);
    let receipt = script.deliver(ranged_unit("a", 3));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 2);
    finish(&mut reader, lanes[0], 5);
    finish(&mut reader, lanes[1], 5);
    assert_eq!(script.acknowledged(), vec![], "acknowledged by commit");
    assert_eq!(lanes_retired(poll(&mut reader)).len(), 2);
    assert_eq!(script.acknowledged(), vec![], "acknowledged by the sweep");
    let third = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(script.acknowledged(), vec![], "acknowledged on open");
    finish(&mut reader, third[0], 5);
    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins that a poisoned range fails its whole unit, stops the unit's
/// other ranges through a drain barrier and opens none of its pending
/// ones, and that `remaining_objects` counts one per lane opened and
/// takes each lane's count back when it leaves.
#[test]
fn a_poisoned_range_fails_its_unit_and_stops_the_other_ranges() {
    let run = |poison: bool| {
        let pipeline = unique_name("reader");
        let rendered = render_local(|| {
            let metrics = source_metrics(pipeline.clone(), "src");
            let (feed, script) = scripted_feed();
            let (mut reader, _rt) = reader_over(Arc::new(feed), Some(2), Some(metrics));
            let receipt = script.deliver(ranged_unit("a", 4));
            start(&mut reader);
            let lanes = partitions(&lanes_added(poll(&mut reader)));
            assert_eq!(lanes.len(), 2);
            if poison {
                reader
                    .poison_tx
                    .send(PoisonReport {
                        partition: PartitionId(lanes[0].0),
                        kind: PoisonKind::NotFound,
                        reason: "gone".into(),
                        overwrite: None,
                    })
                    .unwrap();
                let revoked = lanes_revoked(poll(&mut reader));
                assert_eq!(revoked.len(), 2, "every range of the unit stops");
                assert_eq!(script.failed().len(), 1);
                assert_eq!(script.failed()[0].0, receipt);
                assert!(
                    script.gone().is_empty(),
                    "the unit was renewed after its fail settled"
                );
                assert_idle(poll(&mut reader));
            }
        });
        remaining_objects(&rendered, &pipeline)
    };
    assert_eq!(run(false), 2.0, "one count per lane opened");
    assert_eq!(run(true), 0.0, "each lane takes its count back");
}

/// Pins that a unit answered `Gone` lets go of every range it opened
/// and opens none of its pending ones.
#[test]
fn a_unit_read_in_ranges_answered_gone_lets_go_of_every_range() {
    let (mut reader, script, _rt) = reader_holding(2);
    let receipt = script.deliver(ranged_unit("a", 4));
    start(&mut reader);
    assert_eq!(lanes_added(poll(&mut reader)).len(), 2);
    script.dead_letter(receipt);
    assert_eq!(lanes_revoked(poll(&mut reader)).len(), 2);
    assert_idle(poll(&mut reader));
    assert!(reader.deliveries.is_empty() && reader.lanes.is_empty());
}

/// Pins that a unit whose fail is answered `Retryable` opens none of its
/// pending ranges, even when a slot is free.
#[test]
fn a_failing_unit_opens_no_pending_range_while_its_fail_is_retried() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, _rt) = reader_over(feed.clone(), Some(2), None);
    script.deliver(descriptor_unit(0));
    script.deliver(ranged_unit("a", 3));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 2, "the whole unit and one range open");
    let (whole, range) = (lanes[0], lanes[1]);
    assert_eq!(delivery_of(&reader, range), 1);
    *feed.fail.lock().unwrap() = Some(FeedErrorKind::Retryable);
    reader
        .poison_tx
        .send(PoisonReport {
            partition: PartitionId(range.0),
            kind: PoisonKind::NotFound,
            reason: "gone".into(),
            overwrite: None,
        })
        .unwrap();
    finish(&mut reader, whole, 5);
    assert_eq!(lanes_retired(poll(&mut reader)), vec![LaneId(whole.0)]);
    assert_idle(poll(&mut reader));
    assert_eq!(reader.lanes.len(), 1, "a range of the failing unit opened");
}
