use super::*;
use crate::source::location;

/// Poll until the reader reports `Drained`, at most `polls` times, and
/// whether it did.
fn drains_within(reader: &mut UnitReader, polls: usize) -> bool {
    (0..polls).any(|_| matches!(poll(reader), SourceEvent::Drained))
}

/// Pins that a reader holding a lane never drains, though the feed reads
/// empty, and drains once the lane has retired and its unit is
/// acknowledged.
#[test]
fn a_reader_holding_a_lane_does_not_drain_on_an_empty_feed() {
    let (feed, script) = scripted_feed();
    let (mut reader, rt) = reader_over(Arc::new(feed), None, None);
    end_solo(&mut reader, &rt);
    start(&mut reader);
    let (p, receipt, _tracker) = hold_one(&mut reader, &script);
    for _ in 0..8 {
        script.answer_depth(
            spate_core::feed::DepthOf::Feed,
            Ok(spate_core::feed::Depth::new("empty", false)),
        );
    }
    assert!(!drains_within(&mut reader, 8), "drained holding a lane");
    finish(&mut reader, p, 3);
    assert!(drains_within(&mut reader, 8));
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins that a reader whose acknowledge the feed answered `Retryable`
/// still holds the unit and does not drain, and drains once the
/// acknowledge goes through.
#[test]
fn a_retryable_acknowledge_keeps_the_reader_from_draining() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, rt) = reader_over(Arc::clone(&feed) as Arc<dyn Feed>, None, None);
    end_solo(&mut reader, &rt);
    start(&mut reader);
    let (p, receipt, _tracker) = hold_one(&mut reader, &script);
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Retryable);
    finish(&mut reader, p, 3);
    assert!(
        !drains_within(&mut reader, 8),
        "drained before the acknowledge"
    );
    *feed.acknowledge.lock().unwrap() = None;
    assert!(drains_within(&mut reader, 8));
    assert_eq!(script.acknowledged(), vec![receipt]);
}

/// Pins that a reader holding a fail the feed answered `Retryable`, for
/// a unit it could not read, does not drain until the fail goes
/// through.
#[test]
fn an_unsent_fail_keeps_the_reader_from_draining() {
    let (inner, script) = scripted_feed();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (mut reader, rt) = reader_over(Arc::clone(&feed) as Arc<dyn Feed>, None, None);
    end_solo(&mut reader, &rt);
    start(&mut reader);
    *feed.fail.lock().unwrap() = Some(FeedErrorKind::Retryable);
    let receipt = script.deliver(Unit::new("unreadable", b"not a unit".to_vec()));
    assert!(!drains_within(&mut reader, 8), "drained holding a fail");
    *feed.fail.lock().unwrap() = None;
    assert!(drains_within(&mut reader, 8));
    assert_eq!(script.failed().len(), 1);
    assert_eq!(script.failed()[0].0, receipt);
}

/// Give `reader` the end check of a job with a 60 s window over an end
/// marker that names one run, its reads on a runtime of their own, and
/// poll until the window has opened with one read of the feed.
fn end_windowed(
    reader: &mut UnitReader,
    script: &FeedScript,
) -> (Arc<TestClock>, tokio::runtime::Runtime) {
    use object_store::ObjectStoreExt as _;
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let location = location::Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    io.block_on(store.put(
        &location.end(),
        b"run=0123456789abcdef0123456789abcdef\n".to_vec().into(),
    ))
    .unwrap();
    let clock = TestClock::frozen();
    let mut end = JobEnd::new(
        job_end::Finish::Marker {
            store,
            location,
            window: Duration::from_secs(60),
        },
        Arc::clone(&clock) as SharedClock,
        io.handle().clone(),
        spate_core::source::StopSignal::default(),
    );
    end.set_waker(reader.waker.clone());
    reader.end = Some(end);
    start(reader);
    spate_test::wait_until(spate_test::HANG, "the window opens", || {
        poll(reader);
        script.read_depth_calls(spate_core::feed::DepthOf::Feed) == 1
    });
    (clock, io)
}

/// Pins that a poll finding the reader holding only a retired lane
/// restarts the window: 15 s on, the reader reads the end marker again,
/// where an unbroken window would read the feed.
#[test]
fn a_retired_lane_restarts_the_end_window() {
    let (feed, script) = scripted_feed();
    let (mut reader, _rt) = reader_over(Arc::new(feed), None, None);
    let (clock, _io) = end_windowed(&mut reader, &script);
    let (p, _receipt, _tracker) = hold_one(&mut reader, &script);
    finish(&mut reader, p, 3);
    assert!(reader.deliveries.is_empty() && reader.lanes.is_empty());
    assert_eq!(lanes_retired(poll(&mut reader)).len(), 1);
    clock.advance(Duration::from_secs(15));
    poll(&mut reader);
    assert_eq!(
        script.read_depth_calls(spate_core::feed::DepthOf::Feed),
        1,
        "the window went on over the retired lane"
    );
}

/// Pins that a poll finding the reader holding only a revoked lane, for
/// a unit it failed back to the feed, restarts the window.
#[test]
fn a_revoked_lane_restarts_the_end_window() {
    let (feed, script) = scripted_feed();
    let (mut reader, _rt) = reader_over(Arc::new(feed), None, None);
    let (clock, _io) = end_windowed(&mut reader, &script);
    let (p, _receipt, _tracker) = hold_one(&mut reader, &script);
    let d = delivery_of(&reader, p);
    reader.deliveries.get_mut(&d).unwrap().failing = Some("unreadable".into());
    assert_eq!(lanes_revoked(poll(&mut reader)).len(), 1);
    assert!(reader.deliveries.is_empty() && reader.lanes.is_empty());
    clock.advance(Duration::from_secs(15));
    poll(&mut reader);
    assert_eq!(
        script.read_depth_calls(spate_core::feed::DepthOf::Feed),
        1,
        "the window went on over the revoked lane"
    );
}

/// Holds every GET of a [`gated_get`] store until a test opens it.
static GATE: (Mutex<bool>, std::sync::Condvar) = (Mutex::new(false), std::sync::Condvar::new());

fn gated_get(
    _: &object_store::path::Path,
) -> Option<object_store::Result<object_store::GetResult>> {
    let (open, opened) = &GATE;
    let mut open = open.lock().unwrap();
    while !*open {
        open = opened.wait(open).unwrap();
    }
    None
}

/// Pins that a reader built with an end check hands it the reader's
/// waker: a marker read that finishes while the reader is parked ends
/// the park.
#[test]
fn a_finished_marker_read_ends_the_readers_park() {
    use object_store::ObjectStoreExt as _;
    *GATE.0.lock().unwrap() = false;
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let store = testutil::HookStore {
        get: Some(gated_get),
        ..Default::default()
    };
    let location = location::Location::parse("s3://ops/jobs/a/", "s3://data/events/").unwrap();
    io.block_on(store.inner.put(
        &location.end(),
        b"run=0123456789abcdef0123456789abcdef\n".to_vec().into(),
    ))
    .unwrap();
    let end = JobEnd::new(
        job_end::Finish::Marker {
            store: Arc::new(store),
            location,
            window: Duration::from_secs(60),
        },
        TestClock::frozen(),
        io.handle().clone(),
        spate_core::source::StopSignal::default(),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let parts = LaneParts {
        store: Arc::new(object_store::memory::InMemory::new()),
        handle: rt.handle().clone(),
        clock: Arc::new(SystemClock),
        issuer: Checkpointer::new().handle(),
        make_framer: Arc::new(testutil::ndjson_framer),
        packing: Packing {
            target_bytes: TARGET,
            compression: ObjectCompression::Auto,
            delimiter: Some(b'\n'),
        },
        chunk_bytes: 1 << 16,
        range_bytes: 1 << 16,
        retry_base: Duration::from_millis(1),
        metrics: None,
        re_enqueue_cap: DEFAULT_RE_ENQUEUE_CAP,
    };
    let (feed, _script) = scripted_feed();
    let mut reader = UnitReader::new(Arc::new(feed), parts, scope(), None, Some(end));
    start(&mut reader);
    // Starts the marker read, held at the gate, and takes any signal
    // already sent.
    poll(&mut reader);
    {
        let (open, opened) = &GATE;
        *open.lock().unwrap() = true;
        opened.notify_all();
    }
    assert!(
        reader.park.park(spate_test::HANG),
        "the marker read did not wake the reader"
    );
}
