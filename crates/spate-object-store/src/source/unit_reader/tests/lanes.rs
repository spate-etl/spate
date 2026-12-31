use super::*;

/// Pins that a lane the reader opens signals the park the reader waits
/// on.
#[test]
fn every_lane_wakes_the_readers_park() {
    let (mut reader, script, _rt) = reader();
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    let mut lanes = lanes_added(poll(&mut reader));
    assert_eq!(lanes.len(), 1);
    // Drain the signal the delivery left in the slot.
    while reader.park.park(Duration::ZERO) {}

    lanes[0].wake_control();
    assert!(
        reader.park.park(Duration::ZERO),
        "the lane's signal did not reach the reader's park"
    );
}

/// Pins that dropping a lane ends its fetcher while the fetcher backs off
/// between failed reads, so it issues no further GET.
#[test]
fn a_lane_dropped_during_backoff_ends_its_fetcher() {
    use std::sync::atomic::{AtomicU32, Ordering};
    static GETS: AtomicU32 = AtomicU32::new(0);
    fn failing_get(
        _: &object_store::path::Path,
    ) -> Option<object_store::Result<object_store::GetResult>> {
        GETS.fetch_add(1, Ordering::SeqCst);
        Some(Err(object_store::Error::Generic {
            store: "test",
            source: "injected get failure".into(),
        }))
    }
    let gets = || GETS.load(Ordering::SeqCst);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let (mut reader, script, _idle_rt) = reader();
    reader.parts.store = Arc::new(testutil::HookStore {
        get: Some(failing_get),
        ..testutil::HookStore::default()
    });
    reader.parts.handle = rt.handle().clone();
    reader.parts.retry_base = Duration::from_secs(1);
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    let lanes = lanes_added(poll(&mut reader));
    assert_eq!(lanes.len(), 1);

    rt.block_on(async {
        spate_test::yield_until(spate_test::HANG, "the fetcher's first GET", || gets() > 0).await;
        assert_eq!(gets(), 1);
        drop(lanes);
        // Past every backoff a fetcher could take before its last
        // attempt.
        tokio::time::sleep(Duration::from_secs(30)).await;
    });
    assert_eq!(gets(), 1, "the fetcher retried after its lane dropped");
}

/// Pins that a lane's end of input is reported through `CommitReady`
/// once, and that a later poll with nothing else to report parks.
#[test]
fn a_lane_at_its_end_of_input_is_reported_once() {
    let (mut reader, script, _rt) = reader_holding(1);
    script.deliver(ranged_unit("a", 2));
    start(&mut reader);
    let lane = partitions(&lanes_added(poll(&mut reader)));
    reader.lanes[&lane[0]].tracker.set_terminal(7);
    reader.commit(&[(lane[0], 6)]).unwrap();
    match poll(&mut reader) {
        SourceEvent::CommitReady { partitions } => assert_eq!(partitions, lane),
        other => panic!("expected CommitReady, got {other:?}"),
    }
    assert_idle(poll(&mut reader));
}

/// Pins that `set_paused` flips the pause flag of the lanes named and of
/// no other.
#[test]
fn set_paused_flips_only_the_lanes_named() {
    let (mut reader, script, _rt) = reader();
    script.deliver(ranged_unit("a", 2));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    let paused = |reader: &UnitReader| -> Vec<bool> {
        lanes
            .iter()
            .map(|p| reader.lanes[p].pause.load(Ordering::Relaxed))
            .collect()
    };
    reader.set_paused(&[LaneId(lanes[1].0)], true);
    assert_eq!(paused(&reader), [false, true]);
    reader.set_paused(&[LaneId(lanes[1].0)], false);
    assert_eq!(paused(&reader), [false, false]);
}

/// Pins that a descriptor of two objects opens one lane over both, in
/// order, and is acknowledged once when that lane's terminal watermark
/// is committed.
#[test]
fn a_two_member_unit_is_read_in_one_lane() {
    let (mut reader, script, _rt) = reader();
    let receipt = script.deliver(multi_member_unit(2));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 1);
    assert!(script.failed().is_empty(), "{:?}", script.failed());
    reader.lanes[&lanes[0]].tracker.set_terminal(5);
    reader.commit(&[(lanes[0], 5)]).unwrap();
    reader.settle().unwrap();
    assert_eq!(script.acknowledged(), vec![receipt]);
}
