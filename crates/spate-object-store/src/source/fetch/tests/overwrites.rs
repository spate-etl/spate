use super::*;

#[tokio::test]
async fn stale_etag_pin_poisons_the_split() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", b"new content")]).await);
    let mut slice = listed(&store).await;
    slice[0].etag = Some("\"stale\"".into());
    let (tx, mut rx) = mpsc::channel(8);
    let params = FetcherParams {
        split: "s3-test".into(),
        store,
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
    tokio::spawn(run_fetcher(params));
    let mut saw_poison = false;
    while let Some(m) = rx.recv().await {
        if let ChunkMsg::LaneFailed(failure) = m {
            assert!(
                matches!(failure, SplitFailure::Poison(PoisonKind::EtagDrift, _)),
                "an overwrite under the pin is split poison: {failure}"
            );
            saw_poison = true;
        }
    }
    assert!(saw_poison, "a failed precondition must poison the split");
}

/// Pins that a failed precondition mid-read of a notification unit with
/// no version HEADs the key once and ends the lane's stream with the
/// overwrite at the content the HEAD reports, after the windows already
/// read.
#[tokio::test]
async fn a_412_on_a_notification_read_heads_the_key_and_reports_the_overwrite() {
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(HeadStore::new(inner, 2).head_answers(vec![Ok(meta(Some("new"), 99))]));
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    let chunks: Vec<&[u8]> = msgs
        .iter()
        .filter_map(|m| match m {
            ChunkMsg::Chunk(b) => Some(b.as_ref()),
            _ => None,
        })
        .collect();
    assert_eq!(chunks, [b"0123456789".as_slice()]);
    assert_eq!(store.head_calls(), 1);
    let SplitFailure::Overwritten(overwrite) = last_failure(msgs) else {
        panic!("not an overwrite");
    };
    assert_eq!(
        *overwrite,
        Overwrite {
            key: "k".to_owned(),
            etag: Some("\"new\"".to_owned()),
            size: 99,
            last_modified_ms: 1_760_000_000_000,
        }
    );
}

/// Pins that the epoch, which `object_store` gives for a missing
/// `Last-Modified`, reads as no event time, and any other time as itself.
#[test]
fn the_epoch_reads_as_no_event_time() {
    assert_eq!(event_time_ms(0), NO_EVENT_TIME_MS);
    assert_eq!(event_time_ms(1), 1);
    assert_eq!(event_time_ms(1_760_000_000_000), 1_760_000_000_000);
}

/// Pins that a HEAD answering at the epoch, as one with no
/// `Last-Modified` does, reports the overwrite with no event time.
#[tokio::test]
async fn an_overwrite_whose_head_has_no_time_carries_no_event_time() {
    let (inner, entry) = thirty_bytes().await;
    let answer = ObjectMeta {
        last_modified: chrono::DateTime::UNIX_EPOCH,
        ..meta(Some("new"), 99)
    };
    let store = Arc::new(HeadStore::new(inner, 2).head_answers(vec![Ok(answer)]));
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    let SplitFailure::Overwritten(overwrite) = last_failure(msgs) else {
        panic!("not an overwrite");
    };
    assert_eq!(overwrite.last_modified_ms, NO_EVENT_TIME_MS);
}

/// Pins that a failed precondition on a lister's unit or on a read that
/// names a version poisons the unit as `EtagDrift` without a HEAD.
#[tokio::test]
async fn a_412_on_a_lister_or_versioned_read_poisons_without_a_head() {
    for origin in [Origin::Lister, notified(Some("v1"))] {
        let (inner, entry) = thirty_bytes().await;
        let store = Arc::new(HeadStore::new(inner, 1));
        let msgs = fetch_from(Arc::clone(&store), entry, origin.clone(), None).await;
        assert_eq!(store.head_calls(), 0, "{origin:?}");
        assert!(
            matches!(
                last_failure(msgs),
                SplitFailure::Poison(PoisonKind::EtagDrift, _)
            ),
            "{origin:?}"
        );
    }
}

/// Pins that a HEAD reporting the ETag the read was pinned to poisons
/// the split as `EtagDrift`, since a unit at that ETag fails the same
/// way.
#[tokio::test]
async fn a_head_reporting_the_pinned_etag_poisons_the_read() {
    let (inner, entry) = thirty_bytes().await;
    let pinned = entry.etag.clone().unwrap();
    let store = Arc::new(
        HeadStore::new(inner, 1).head_answers(vec![Ok(meta(Some(pinned.trim_matches('"')), 30))]),
    );
    let entry = ObjectEntry {
        etag: Some(unit::quoted(pinned.clone())),
        ..entry
    };
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    assert_eq!(store.head_calls(), 1);
    assert!(matches!(
        last_failure(msgs),
        SplitFailure::Poison(PoisonKind::EtagDrift, _)
    ));
}

/// Pins that a HEAD answering no ETag reports an overwrite that reads
/// unpinned.
#[tokio::test]
async fn a_head_reporting_no_etag_reports_an_unpinned_overwrite() {
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(HeadStore::new(inner, 1).head_answers(vec![Ok(meta(None, 7))]));
    let msgs = fetch_from(store, entry, notified(None), None).await;
    let SplitFailure::Overwritten(overwrite) = last_failure(msgs) else {
        panic!("not an overwrite");
    };
    assert_eq!((overwrite.etag, overwrite.size), (None, 7));
}

/// Pins that a HEAD after a 412 is classified as a read is: 404 poisons
/// the split as `NotFound`, and 403 fails the pipeline, each reason
/// naming the HEAD and the byte the read stopped at.
#[tokio::test]
async fn a_head_after_a_412_classifies_404_and_403_as_a_read_does() {
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(HeadStore::new(inner.clone(), 2).head_answers(vec![Err(
        object_store::Error::NotFound {
            path: "k".into(),
            source: "gone".into(),
        },
    )]));
    let msgs = fetch_from(store, entry.clone(), notified(None), None).await;
    let SplitFailure::Poison(PoisonKind::NotFound, reason) = last_failure(msgs) else {
        panic!("a 404 on the HEAD must poison as not_found");
    };
    assert!(reason.contains("at byte 10"), "{reason}");
    assert!(reason.contains("the HEAD after"), "{reason}");
    let store = Arc::new(HeadStore::new(inner, 2).head_answers(vec![Err(
        object_store::Error::PermissionDenied {
            path: "k".into(),
            source: "denied".into(),
        },
    )]));
    let msgs = fetch_from(store, entry, notified(None), None).await;
    let SplitFailure::Fatal(e) = last_failure(msgs) else {
        panic!("a 403 on the HEAD must be fatal");
    };
    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
    assert!(e.to_string().contains("the HEAD after"), "{e}");
}

/// A HEAD after a 412 that fails with a 64 KiB error, 404 or 403, keeps
/// the HEAD's suffix behind the store's text cut to the bound.
#[tokio::test]
async fn a_failed_head_with_a_large_error_keeps_its_suffix() {
    let big = || "x".repeat(64 * 1024);
    let suffix = "(the HEAD after the store refused the pinned read)";
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(HeadStore::new(inner.clone(), 2).head_answers(vec![Err(
        object_store::Error::NotFound {
            path: "k".into(),
            source: big().into(),
        },
    )]));
    let msgs = fetch_from(store, entry.clone(), notified(None), None).await;
    let SplitFailure::Poison(PoisonKind::NotFound, reason) = last_failure(msgs) else {
        panic!("a 404 on the HEAD must poison as not_found");
    };
    assert!(reason.ends_with(suffix), "{reason}");
    assert_cut(&reason);
    let store = Arc::new(HeadStore::new(inner, 2).head_answers(vec![Err(
        object_store::Error::PermissionDenied {
            path: "k".into(),
            source: big().into(),
        },
    )]));
    let msgs = fetch_from(store, entry, notified(None), None).await;
    let SplitFailure::Fatal(e) = last_failure(msgs) else {
        panic!("a 403 on the HEAD must be fatal");
    };
    assert!(e.reason().ends_with(suffix), "{e}");
    assert_cut(&spate_core::error::chain(&e));
}

/// Pins that a ranged GET a notification unit's read is refused with 416,
/// as RustFS answers past the end of a smaller new object, HEADs the key
/// and reports the overwrite, without retrying the GET.
#[tokio::test]
async fn a_416_on_a_notification_read_heads_the_key_and_reports_the_overwrite() {
    let (inner, entry) = thirty_bytes().await;
    let store = Arc::new(
        HeadStore::new(inner, 2)
            .refusing_the_range()
            .await
            .head_answers(vec![Ok(meta(Some("new"), 5))]),
    );
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    let SplitFailure::Overwritten(overwrite) = last_failure(msgs) else {
        panic!("a 416 on a notification read must report an overwrite");
    };
    assert_eq!(overwrite.size, 5);
    assert_eq!(store.head_calls(), 1);
    assert_eq!(store.requests().len(), 3, "two GETs and the HEAD, no retry");
}

/// Pins that a transient HEAD failure after a 412 is retried and counted
/// in `get_retries`, and that a HEAD failing past the attempt budget
/// poisons the unit as `RetriesExhausted`.
#[tokio::test(start_paused = true)]
async fn a_retryable_head_after_a_412_is_retried() {
    let transient = || object_store::Error::Generic {
        store: "head",
        source: "503".into(),
    };
    let (inner, entry) = thirty_bytes().await;
    let retried = Arc::new(AtomicU64::new(0));
    let store = Arc::new(
        HeadStore::new(inner.clone(), 1)
            .head_answers(vec![Err(transient()), Ok(meta(Some("new"), 30))]),
    );
    let msgs = fetch_from(
        Arc::clone(&store),
        entry.clone(),
        notified(None),
        Some(spate_core::metrics::Counter::from_arc(Arc::clone(&retried))),
    )
    .await;
    assert!(matches!(last_failure(msgs), SplitFailure::Overwritten(_)));
    assert_eq!(store.head_calls(), 2);
    assert_eq!(retried.load(Ordering::Relaxed), 1);

    let failing = (0..MAX_ATTEMPTS).map(|_| Err(transient())).collect();
    let store = Arc::new(HeadStore::new(inner, 1).head_answers(failing));
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    assert!(matches!(
        last_failure(msgs),
        SplitFailure::Poison(PoisonKind::RetriesExhausted, _)
    ));
    assert_eq!(store.head_calls(), MAX_ATTEMPTS as usize);
}

/// Pins that the HEAD after a refused read retries on a budget and
/// schedule of its own: the read's retries before the 412 neither
/// shorten the HEAD's budget nor lengthen its waits.
#[tokio::test(start_paused = true)]
async fn a_head_after_a_retried_read_gets_a_budget_and_schedule_of_its_own() {
    let transient = || object_store::Error::Generic {
        store: "head",
        source: "503".into(),
    };
    let (inner, entry) = thirty_bytes().await;
    let mut heads: Vec<_> = (1..MAX_ATTEMPTS).map(|_| Err(transient())).collect();
    heads.push(Ok(meta(Some("new"), 30)));
    let store = Arc::new(
        HeadStore {
            transient_gets: MAX_ATTEMPTS - 2,
            ..HeadStore::new(inner, MAX_ATTEMPTS - 1)
        }
        .head_answers(heads),
    );
    let msgs = fetch_from(Arc::clone(&store), entry, notified(None), None).await;
    assert!(matches!(last_failure(msgs), SplitFailure::Overwritten(_)));
    assert_eq!(store.head_calls(), MAX_ATTEMPTS as usize);
    assert_steps(
        &gaps(&store.head_instants.lock().unwrap()),
        &[1, 2, 4, 8, 16, 32, 64],
    );
}
