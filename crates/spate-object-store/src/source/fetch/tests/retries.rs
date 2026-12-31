use super::*;
use spate_core::clock::tokio::Stopwatch;

#[tokio::test]
async fn transient_get_failures_are_retried() {
    let flaky = FlakyStore::new(seeded(&[("p/a", b"payload")]).await);
    flaky.fail_gets.store(2, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), b"payload".to_vec())]
    );
}

#[tokio::test]
async fn mid_stream_cut_resumes_with_a_ranged_get_without_gap_or_dup() {
    let body = b"0123456789abcdefghij";
    let flaky = FlakyStore {
        cut_after: 7,
        ..FlakyStore::new(seeded(&[("p/a", body)]).await)
    };
    flaky.cut_streams.store(1, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    // range_bytes 8 → the 20-byte object spans three windows; the cut lands
    // inside the first, which is re-read whole (nothing was forwarded yet).
    let msgs = collect_fetch(store, slice, 0, 4, 8).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), body.to_vec())],
        "a window that fails mid-read is retried cleanly, without gap or dup"
    );
}

/// Pins that each window of an object retries on a budget of its own:
/// failures of one window never count against the next.
#[tokio::test(start_paused = true)]
async fn each_window_gets_its_own_retry_budget() {
    // Window 2 (8..16) fails one attempt short of the budget, then one
    // attempt past it.
    for (window_two_failures, completes) in [(MAX_ATTEMPTS - 1, true), (MAX_ATTEMPTS, false)] {
        let mut flaky = FlakyStore::new(seeded(&[("p/a", b"0123456789abcdef")]).await);
        flaky.fail_gets = AtomicU32::new(MAX_ATTEMPTS - 1);
        flaky.fail_past = 8;
        flaky.fail_past_gets = AtomicU32::new(window_two_failures);
        let flaky = Arc::new(flaky);
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let slice = listed(&store).await;
        let (tx, mut rx) = mpsc::channel(DEPTH);
        let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 8, tx)));
        let msgs = drain(&mut rx).await;
        task.await.unwrap();
        if completes {
            assert_eq!(
                assembled(&msgs),
                vec![("p/a".to_string(), b"0123456789abcdef".to_vec())]
            );
            assert_eq!(flaky.get_calls.load(Ordering::Relaxed), 2 * MAX_ATTEMPTS);
            // Each window waits from the base.
            for window in [RangeKind::Bounded(0, 8), RangeKind::Bounded(8, 16)] {
                assert_steps(&flaky.get_gaps_of(window), &[1, 2, 4, 8, 16, 32, 64]);
            }
        } else {
            assert!(matches!(
                msgs.last(),
                Some(ChunkMsg::LaneFailed(SplitFailure::Poison(
                    PoisonKind::RetriesExhausted,
                    _
                )))
            ));
            assert_eq!(assembled(&msgs[..msgs.len() - 1])[0].1, b"01234567");
            assert_eq!(flaky.get_calls.load(Ordering::Relaxed), 2 * MAX_ATTEMPTS);
        }
    }
}

/// Pins the read schedule at the production base: a failing read waits
/// 200 ms, doubling to the 5 s cap, each wait shortened by at most its
/// jitter, and its eighth failure poisons the unit with no further wait.
#[tokio::test(start_paused = true)]
async fn a_failing_read_backs_off_from_200ms_to_5s_then_poisons() {
    for (failures, completes) in [(MAX_ATTEMPTS - 1, true), (MAX_ATTEMPTS, false)] {
        let flaky = Arc::new(FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await));
        flaky.fail_gets.store(failures, Ordering::Relaxed);
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let slice = listed(&store).await;
        let (tx, mut rx) = mpsc::channel(DEPTH);
        let started = Stopwatch::start(&SystemClock);
        let task = tokio::spawn(run_fetcher(FetcherParams {
            retry_base: RETRY_BASE,
            ..fetcher(store, slice, 64, 64, tx)
        }));
        let msgs = drain(&mut rx).await;
        task.await.unwrap();
        let gaps = flaky.get_gaps();
        assert_steps(&gaps, &[200, 400, 800, 1600, 3200, 5000, 5000]);
        assert_eq!(
            started.elapsed(&SystemClock),
            gaps.iter().sum::<Duration>(),
            "{failures} failures"
        );
        if completes {
            assert_eq!(
                assembled(&msgs),
                vec![("p/a".to_string(), b"0123456789".to_vec())]
            );
        } else {
            assert!(matches!(
                msgs.last(),
                Some(ChunkMsg::LaneFailed(SplitFailure::Poison(
                    PoisonKind::RetriesExhausted,
                    _
                )))
            ));
            assert_eq!(flaky.get_calls.load(Ordering::Relaxed), MAX_ATTEMPTS);
        }
    }
}

/// Pins that a streaming read's schedule runs on across its failures,
/// whether the GET fails or its body breaks before the first byte.
#[tokio::test(start_paused = true)]
async fn a_streaming_read_backs_off_from_the_base_across_its_failures() {
    let flaky = Arc::new(FlakyStore {
        cut_after: 0,
        ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
    });
    flaky.fail_gets.store(2, Ordering::Relaxed);
    flaky.cut_streams.store(1, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let mut slice = listed(&store).await;
    slice[0].etag = None;
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    assert_eq!(
        assembled(&msgs),
        vec![("p/a".to_string(), b"0123456789".to_vec())]
    );
    assert_eq!(flaky.recorded_ranges(), [RangeKind::Full; 4]);
    assert_steps(&flaky.get_gaps(), &[1, 2, 4]);
}

/// Pins that an empty chunk does not restart a streaming read's budget:
/// a body that yields an empty chunk and then breaks, on more GETs than
/// the budget allows, poisons the unit at the budget.
#[tokio::test(start_paused = true)]
async fn an_empty_chunk_does_not_restart_the_streaming_reads_budget() {
    let flaky = Arc::new(FlakyStore {
        cut_after: 0,
        empty_before_cut: true,
        ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
    });
    flaky.cut_streams.store(MAX_ATTEMPTS, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let mut slice = listed(&store).await;
    slice[0].etag = None;
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    assert!(matches!(
        last_failure(msgs),
        SplitFailure::Poison(PoisonKind::RetriesExhausted, _)
    ));
    assert_eq!(flaky.get_calls.load(Ordering::Relaxed), MAX_ATTEMPTS);
    assert_steps(&flaky.get_gaps(), &[1, 2, 4, 8, 16, 32, 64]);
}

/// The waits of a read that fails seven times at the production base.
async fn seven_read_waits() -> Vec<Duration> {
    let flaky = Arc::new(FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await));
    flaky.fail_gets.store(MAX_ATTEMPTS - 1, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = flaky.clone();
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(FetcherParams {
        retry_base: RETRY_BASE,
        ..fetcher(store, slice, 64, 64, tx)
    }));
    drain(&mut rx).await;
    task.await.unwrap();
    flaky.get_gaps()
}

/// Two reads failing at the same instants retry apart. With no jitter, or
/// one seed for every read, their waits match.
#[tokio::test(start_paused = true)]
async fn two_reads_retry_apart() {
    let (first, second) = tokio::join!(seven_read_waits(), seven_read_waits());
    assert_steps(&first, &[200, 400, 800, 1600, 3200, 5000, 5000]);
    assert_ne!(first, second, "two reads drew alike");
}

/// Pins that `get_retries_total` counts each GET retried, on a ranged
/// read's window and at both retry sites of a streaming read.
#[tokio::test(start_paused = true)]
async fn each_retried_get_is_counted() {
    for etag in [true, false] {
        let flaky = Arc::new(FlakyStore {
            cut_after: 0,
            ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
        });
        flaky.fail_gets.store(2, Ordering::Relaxed);
        flaky.cut_streams.store(1, Ordering::Relaxed);
        let store: Arc<dyn ObjectStore> = flaky.clone();
        let mut slice = listed(&store).await;
        if !etag {
            slice[0].etag = None;
        }
        let retried = Arc::new(AtomicU64::new(0));
        let (tx, mut rx) = mpsc::channel(DEPTH);
        let task = tokio::spawn(run_fetcher(FetcherParams {
            counters: Some(FetchCounters::from_handles(
                spate_core::metrics::Counter::from_arc(Arc::clone(&retried)),
                spate_core::metrics::Counter::noop(),
            )),
            ..fetcher(store, slice, 64, 64, tx)
        }));
        let msgs = drain(&mut rx).await;
        task.await.unwrap();
        assert_eq!(
            assembled(&msgs),
            vec![("p/a".to_string(), b"0123456789".to_vec())],
            "etag {etag}"
        );
        let gets = flaky.get_calls.load(Ordering::Relaxed);
        assert_eq!(
            retried.load(Ordering::Relaxed),
            u64::from(gets - 1),
            "etag {etag}"
        );
    }
}
