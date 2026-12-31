use super::*;

#[tokio::test]
async fn streams_objects_in_order_with_bounded_chunks() {
    let store: Arc<dyn ObjectStore> =
        Arc::new(seeded(&[("p/a", b"aaaaaaaaaa"), ("p/b", b"bb")]).await);
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 0, 4, 64).await;
    for m in &msgs {
        if let ChunkMsg::Chunk(b) = m {
            assert!(b.len() <= 4, "chunk over the bound: {}", b.len());
        }
    }
    assert_eq!(
        assembled(&msgs),
        vec![
            ("p/a".to_string(), b"aaaaaaaaaa".to_vec()),
            ("p/b".to_string(), b"bb".to_vec())
        ]
    );
}

#[tokio::test]
async fn start_ordinal_skips_committed_objects() {
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", b"first"), ("p/b", b"second")]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 1, 64, 64).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/b".to_string(), b"second".to_vec())]
    );
    let keys: Vec<String> = flaky.requests().into_iter().map(|(k, _)| k).collect();
    assert_eq!(keys, ["p/b"], "a skipped member is never read");
}

#[tokio::test(start_paused = true)]
async fn pause_halts_fetching_and_resume_continues() {
    let flaky = Arc::new(FlakyStore::new(seeded(&[("p/a", b"abcdefgh")]).await));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(1); // tiny: sends interleave with pauses
    let pause = Arc::new(AtomicBool::new(true));
    let params = FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 2,
        range_bytes: 64,
        tx,
        pause: Arc::clone(&pause),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    };
    tokio::spawn(run_fetcher(params));
    // Paused before the first send: nothing arrives. On paused time the
    // sleep returns only once the fetcher is parked.
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        rx.try_recv().is_err(),
        "paused fetcher must not deliver messages"
    );
    assert_eq!(flaky.get_calls.load(Ordering::Relaxed), 0, "nor read ahead");
    pause.store(false, Ordering::Relaxed);
    let mut msgs = Vec::new();
    while let Some(m) = rx.recv().await {
        msgs.push(m);
    }
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), b"abcdefgh".to_vec())]
    );
}

#[tokio::test]
async fn dropping_the_lane_ends_the_fetcher() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", &[b'x'; 4096][..])]).await);
    let slice = listed(&store).await;
    let (tx, rx) = mpsc::channel(1);
    let params = FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 8,
        range_bytes: 4096,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    };
    let task = tokio::spawn(run_fetcher(params));
    drop(rx);
    tokio::time::timeout(spate_test::HANG, task)
        .await
        .expect("fetcher must end promptly when the lane is dropped")
        .unwrap();
}

#[tokio::test]
async fn pinned_reads_walk_the_object_in_bounded_contiguous_windows() {
    // 20-byte object, 8-byte windows → 0..8, 8..16, 16..20.
    let flaky = Arc::new(FlakyStore::new(
        seeded(&[("p/a", b"0123456789abcdefghij")]).await,
    ));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    assert!(
        slice[0].etag.is_some(),
        "InMemory reports an ETag → pinned path"
    );
    let msgs = collect_fetch(Arc::clone(&store), slice, 0, 4, 8).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), b"0123456789abcdefghij".to_vec())]
    );
    assert_eq!(
        flaky.recorded_ranges(),
        vec![
            RangeKind::Bounded(0, 8),
            RangeKind::Bounded(8, 16),
            RangeKind::Bounded(16, 20),
        ],
        "windows must be bounded, contiguous, and cover the object exactly"
    );
}

#[tokio::test]
async fn an_object_without_an_etag_uses_the_streaming_fallback() {
    let flaky = Arc::new(FlakyStore::new(seeded(&[("p/a", b"hello world")]).await));
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let mut slice = listed(&store).await;
    slice[0].etag = None; // store reports no ETag → one continuous stream
    let msgs = collect_fetch(Arc::clone(&store), slice, 0, 4, 4).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), b"hello world".to_vec())]
    );
    assert_eq!(
        flaky.recorded_ranges(),
        vec![RangeKind::Full],
        "the fallback issues a single un-ranged GET, never a bounded window"
    );
}

/// A fetcher parked in the pause wait gives up when its lane drops the
/// receiver, without ever being unpaused.
#[tokio::test(start_paused = true)]
async fn a_paused_fetcher_exits_when_its_lane_drops_the_receiver() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", b"aaaa")]).await);
    let slice = listed(&store).await;
    let (tx, rx) = mpsc::channel(8);
    let params = FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 64,
        range_bytes: 64,
        tx,
        pause: Arc::new(AtomicBool::new(true)),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    };
    let task = tokio::spawn(run_fetcher(params));
    // On paused time the sleep returns only once the fetcher is parked.
    tokio::time::sleep(Duration::from_millis(80)).await;
    drop(rx);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("a paused fetcher exits once the receiver is gone")
        .unwrap();
}
