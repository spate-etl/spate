use super::*;

/// Pins that the fetcher starts the next member's GET while its lane has
/// not read the previous member.
#[tokio::test(start_paused = true)]
async fn the_next_members_get_starts_before_the_lane_reads() {
    let store = Arc::new(FlakyStore::new(
        seeded(&[("a.ndjson", b"a\n"), ("b.ndjson", b"b\n")]).await,
    ));
    let slice = listed(&(Arc::clone(&store) as Arc<dyn ObjectStore>)).await;
    assert!(slice.iter().all(|e| e.etag.is_some()), "the ranged path");
    let (tx, _rx) = mpsc::channel(lane_ctx::LANE_HANDOFF_CHUNKS);
    let params = FetcherParams {
        split: "s3-test".into(),
        store: Arc::clone(&store) as Arc<dyn ObjectStore>,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 64,
        range_bytes: 64,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    };
    let task = tokio::spawn(run_fetcher(params));
    park().await;
    assert_eq!(
        store.get_calls.load(Ordering::Relaxed),
        2,
        "the second member's GET started with nothing read"
    );
    task.abort();
}

/// Pins that a lane blocked on its hand-off holds the window it is
/// handing on and the next one, each drained in full, and starts no
/// third. Regression for #877.
#[tokio::test(start_paused = true)]
async fn a_blocked_lane_holds_two_windows_and_fetches_no_further() {
    let flaky = Arc::new(FlakyStore::new(seeded(&[("p/a", &[b'x'; 48][..])]).await));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, _rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 16, tx)));
    park().await;
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Bounded(0, 16), RangeKind::Bounded(16, 32)],
        "the second window is read while the first is handed on"
    );
    // The drain marker fires only when a body is read to its end, so a
    // read-ahead that held its body open fails here.
    assert_eq!(flaky.bodies_drained(), 2);
    task.abort();
}

/// Pins that the next member's first window is read, under that
/// member's own ETag, while the lane has not taken the last window of
/// the member before it, and that the lane receives the same messages as
/// a lane that never blocks. Regression for #877.
#[tokio::test(start_paused = true)]
async fn the_next_members_get_starts_while_the_last_window_is_queued() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", &[b'a'; 16][..]), ("p/b", &[b'b'; 12][..])]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    assert_ne!(slice[0].etag, slice[1].etag);
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(
        Arc::clone(&store),
        slice.clone(),
        2,
        16,
        tx,
    )));
    park().await;
    assert_eq!(
        flaky.requests(),
        vec![
            ("p/a".to_string(), slice[0].etag.clone()),
            ("p/b".to_string(), slice[1].etag.clone()),
        ]
    );
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let unblocked = collect_fetch(store, slice, 0, 2, 16).await;
    assert_eq!(debugged(&msgs), debugged(&unblocked));
}

/// Pins that the read-ahead skips an empty member, which is read without
/// a request, and reads the next member that has bytes. Its
/// `ObjectStart`/`ObjectEnd` pair still reaches the lane in place.
#[tokio::test(start_paused = true)]
async fn a_zero_byte_member_is_skipped_by_the_read_ahead() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[
            ("p/a", &[b'a'; 16][..]),
            ("p/b", b""),
            ("p/c", &[b'c'; 12][..]),
        ])
        .await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(
        Arc::clone(&store),
        slice.clone(),
        2,
        16,
        tx,
    )));
    park().await;
    let keys: Vec<String> = flaky.requests().into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, ["p/a", "p/c"]);
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let unblocked = collect_fetch(store, slice, 0, 2, 16).await;
    assert_eq!(debugged(&msgs), debugged(&unblocked));
    assert_eq!(
        assembled(&msgs),
        vec![
            ("p/a".to_string(), vec![b'a'; 16]),
            ("p/b".to_string(), Vec::new()),
            ("p/c".to_string(), vec![b'c'; 12]),
        ]
    );
}

/// Pins that a fetcher paused mid-object finishes the one window it is
/// reading ahead while it waits, and starts no other.
#[tokio::test(start_paused = true)]
async fn a_paused_lane_finishes_its_read_ahead_and_fetches_no_further() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 48][..])]).await);
    flaky.hold_on = 2;
    let flaky = Arc::new(flaky);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let params = fetcher(store, slice, 2, 16, tx);
    let pause = Arc::clone(&params.pause);
    let task = tokio::spawn(run_fetcher(params));
    park().await;
    assert!(matches!(
        rx.recv().await,
        Some(ChunkMsg::ObjectStart { .. })
    ));
    assert!(matches!(rx.recv().await, Some(ChunkMsg::Chunk(_))));
    pause.store(true, Ordering::Relaxed);
    park().await;
    assert_eq!(flaky.bodies_drained(), 1, "the read-ahead is still held");
    flaky.release.add_permits(1);
    park().await;
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Bounded(0, 16), RangeKind::Bounded(16, 32)]
    );
    assert_eq!(
        flaky.bodies_drained(),
        2,
        "the read-ahead finished while the fetcher waited out the pause"
    );
    task.abort();
}

/// Pins the read-ahead's memory bound for windows of at least
/// `LANE_HANDOFF_CHUNKS` chunks: the window queued chunks retain, the
/// window being handed on and the window read ahead, and no fourth.
#[tokio::test(start_paused = true)]
async fn a_lane_holds_at_most_three_windows() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 80][..])]).await);
    flaky.count_live = true;
    let flaky = Arc::new(flaky);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 16, tx)));
    loop {
        park().await;
        // Dropped at once, as a lane drops each chunk once it is framed.
        if rx.recv().await.is_none() {
            break;
        }
    }
    task.await.unwrap();
    assert_eq!(flaky.recorded_ranges().len(), 5);
    assert_eq!(flaky.live.load(Ordering::Relaxed), 0);
    assert_eq!(flaky.max_live.load(Ordering::Relaxed), 3);
}

/// Pins that a failed read ahead within an object reaches the lane only
/// after every chunk of the window before it.
#[tokio::test(start_paused = true)]
async fn a_failed_read_ahead_reaches_the_lane_after_the_earlier_window() {
    for (origin, overwritten) in [(notified(None), true), (Origin::Lister, false)] {
        let (inner, entry) = thirty_bytes().await;
        let store =
            Arc::new(HeadStore::new(inner, 2).head_answers(vec![Ok(meta(Some("\"moved\""), 30))]));
        let (tx, mut rx) = mpsc::channel(DEPTH);
        let mut params = fetcher(store, vec![entry], 2, 10, tx);
        params.origin = origin;
        let task = tokio::spawn(run_fetcher(params));
        park().await;
        let mut msgs = drain(&mut rx).await;
        task.await.unwrap();
        let failure = match msgs.pop() {
            Some(ChunkMsg::LaneFailed(failure)) => failure,
            other => panic!("the read did not fail: {other:?}"),
        };
        match failure {
            SplitFailure::Overwritten(_) => assert!(overwritten),
            SplitFailure::Poison(PoisonKind::EtagDrift, _) => assert!(!overwritten),
            other => panic!("unexpected failure: {other}"),
        }
        assert!(matches!(msgs[0], ChunkMsg::ObjectStart { .. }));
        assert_eq!(msgs.len(), 6, "ObjectStart and five chunks");
        assert_eq!(assembled(&msgs)[0].1, b"0123456789");
    }
}

/// Pins that a next member whose read ahead fails is reported after its
/// own `ObjectStart`, where a read started at that point would report it.
#[tokio::test(start_paused = true)]
async fn a_failed_member_read_ahead_follows_that_members_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", &[b'a'; 16][..])]).await);
    let mut slice = listed(&store).await;
    slice.push(entry("p/gone", 12, Some("\"gone\"")));
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 16, tx)));
    park().await;
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let tail: Vec<String> = debugged(&msgs[msgs.len() - 3..])
        .into_iter()
        .map(|m| m.split([' ', '(']).next().unwrap().to_owned())
        .collect();
    assert_eq!(tail, ["ObjectEnd", "ObjectStart", "LaneFailed"]);
    assert!(matches!(
        msgs.last(),
        Some(ChunkMsg::LaneFailed(SplitFailure::Poison(
            PoisonKind::NotFound,
            _
        )))
    ));
}

/// Pins that a lane dropped while a window is read ahead ends the
/// fetcher and cancels that read.
#[tokio::test(start_paused = true)]
async fn dropping_the_lane_mid_read_ahead_ends_the_fetcher() {
    for paused in [false, true] {
        let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 48][..])]).await);
        flaky.hold_on = 2;
        let flaky = Arc::new(flaky);
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let slice = listed(&store).await;
        let (tx, mut rx) = mpsc::channel(DEPTH);
        let params = fetcher(store, slice, 2, 16, tx);
        params.pause.store(paused, Ordering::Relaxed);
        let pause = Arc::clone(&params.pause);
        let task = tokio::spawn(run_fetcher(params));
        park().await;
        if paused {
            assert_eq!(
                flaky.held.load(Ordering::Relaxed),
                0,
                "paused before any GET"
            );
            pause.store(false, Ordering::Relaxed);
            park().await;
            // One slot frees, so the fetcher's next send waits out the
            // pause instead of the full hand-off.
            pause.store(true, Ordering::Relaxed);
            assert!(rx.recv().await.is_some());
            park().await;
        }
        assert_eq!(flaky.held.load(Ordering::Relaxed), 1);
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the fetcher ends when its lane is dropped")
            .unwrap();
        assert_eq!(flaky.held_dropped.load(Ordering::Relaxed), 1);
    }
}

/// Pins that a pause reached while the fetcher waits on its read ahead,
/// with nothing left to send, stops it from opening the window after.
#[tokio::test(start_paused = true)]
async fn a_pause_during_the_read_ahead_wait_opens_no_further_get() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", &[b'x'; 48][..])]).await);
    flaky.hold_on = 2;
    let flaky = Arc::new(flaky);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, _rx) = mpsc::channel(DEPTH);
    // One chunk per window fits the hand-off, so the fetcher waits on the
    // held second GET with nothing left to send.
    let params = fetcher(store, slice, 16, 16, tx);
    let pause = Arc::clone(&params.pause);
    let task = tokio::spawn(run_fetcher(params));
    park().await;
    assert_eq!(flaky.held.load(Ordering::Relaxed), 1);
    pause.store(true, Ordering::Relaxed);
    flaky.release.add_permits(1);
    park().await;
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Bounded(0, 16), RangeKind::Bounded(16, 32)],
        "a paused lane opened a GET"
    );
    task.abort();
}

/// Pins that the next member's read ahead keeps draining while the
/// fetcher waits to hand on the member boundary: the `ObjectEnd` of the
/// member before it, or its own `ObjectStart`.
#[tokio::test(start_paused = true)]
async fn a_read_ahead_drains_while_the_member_boundary_waits() {
    // Member a is an `ObjectStart` and eight chunks, so a hand-off of
    // nine waits on its `ObjectEnd` and one of ten on b's `ObjectStart`.
    for depth in [9, 10] {
        let mut flaky =
            FlakyStore::new(seeded(&[("p/a", &[b'a'; 16][..]), ("p/b", &[b'b'; 12][..])]).await);
        flaky.hold_on = 2;
        let flaky = Arc::new(flaky);
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let slice = listed(&store).await;
        let (tx, mut rx) = mpsc::channel(depth);
        let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 16, tx)));
        park().await;
        assert_eq!(flaky.held.load(Ordering::Relaxed), 1, "depth {depth}");
        flaky.release.add_permits(1);
        park().await;
        assert_eq!(flaky.bodies_drained(), 2, "depth {depth}");
        let msgs = drain(&mut rx).await;
        task.await.unwrap();
        assert_eq!(assembled(&msgs)[1].1, vec![b'b'; 12]);
    }
}

/// Pins that a member the store reports no ETag for is never read
/// ahead: its un-ranged body must not open before its turn.
#[tokio::test(start_paused = true)]
async fn a_member_without_an_etag_is_not_read_ahead() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", &[b'a'; 16][..]), ("p/b", &[b'b'; 12][..])]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let mut slice = listed(&store).await;
    slice[1].etag = None;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 16, tx)));
    park().await;
    assert_eq!(flaky.recorded_ranges(), vec![RangeKind::Bounded(0, 16)]);
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Bounded(0, 16), RangeKind::Full]
    );
    assert_eq!(assembled(&msgs)[1].1, vec![b'b'; 12]);
}

/// The messages a lane receives for whole members with these bodies,
/// read in `range_bytes` windows and `chunk_bytes` chunks.
fn expected_messages(
    slice: &[ObjectEntry],
    bodies: &[Vec<u8>],
    chunk_bytes: usize,
    range_bytes: usize,
) -> Vec<String> {
    let mut msgs = Vec::new();
    for (ordinal, (entry, body)) in slice.iter().zip(bodies).enumerate() {
        msgs.push(ChunkMsg::ObjectStart {
            ordinal: ordinal as u32,
            key: entry.key.as_str().into(),
            last_modified_ms: entry.last_modified_ms,
        });
        for window in body.chunks(range_bytes) {
            for chunk in window.chunks(chunk_bytes) {
                msgs.push(ChunkMsg::Chunk(Bytes::copy_from_slice(chunk)));
            }
        }
        msgs.push(ChunkMsg::ObjectEnd);
    }
    debugged(&msgs)
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

    /// Pins that the messages a lane receives and the GETs a unit makes
    /// depend on neither the hand-off depth nor how fast the lane reads.
    #[test]
    fn a_unit_streams_its_members_in_order_under_any_windows(
        sizes in proptest::collection::vec(0usize..48, 1..7),
        range_bytes in 1usize..20,
        chunk_bytes in 1usize..8,
        depth in 1usize..6,
        park_every in 1usize..4,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let bodies: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(i, n)| (0..*n).map(|b| b'a' + ((b + i) % 26) as u8).collect())
            .collect();
        let (msgs, slice, ranges) = rt.block_on(async {
            let keys: Vec<String> = (0..bodies.len()).map(|i| format!("p/{i}")).collect();
            let objects: Vec<(&str, &[u8])> = keys
                .iter()
                .zip(&bodies)
                .map(|(k, b)| (k.as_str(), b.as_slice()))
                .collect();
            let flaky = Arc::new(FlakyStore::new(seeded(&objects).await));
            let store: Arc<dyn ObjectStore> = flaky.clone();
            let slice = listed(&store).await;
            let (tx, mut rx) = mpsc::channel(depth);
            let task = tokio::spawn(run_fetcher(fetcher(
                store,
                slice.clone(),
                chunk_bytes,
                range_bytes,
                tx,
            )));
            let mut msgs = Vec::new();
            while let Some(m) = rx.recv().await {
                msgs.push(m);
                if msgs.len() % park_every == 0 {
                    park().await;
                }
            }
            task.await.unwrap();
            (msgs, slice, flaky.recorded_ranges())
        });
        proptest::prop_assert_eq!(
            debugged(&msgs),
            expected_messages(&slice, &bodies, chunk_bytes, range_bytes)
        );
        let want: Vec<RangeKind> = bodies
            .iter()
            .flat_map(|body| {
                let size = body.len() as u64;
                (0..size)
                    .step_by(range_bytes)
                    .map(move |w| RangeKind::Bounded(w, (w + range_bytes as u64).min(size)))
            })
            .collect();
        proptest::prop_assert_eq!(ranges, want);
    }
}
