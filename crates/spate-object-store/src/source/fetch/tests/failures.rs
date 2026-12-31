use super::*;
use crate::source::error;

#[tokio::test]
async fn missing_object_poisons_the_split() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", b"x")]).await);
    // A slice naming a key that does not exist (deleted after planning);
    // an ETag from the stale listing routes it through the ranged path.
    let slice = vec![entry("p/ghost", 1, Some("\"e\""))];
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
            let SplitFailure::Poison(kind, reason) = failure else {
                panic!("a missing object is split poison, not pipeline-fatal: {failure}");
            };
            assert_eq!(kind, PoisonKind::NotFound);
            assert!(reason.contains("p/ghost"), "{reason}");
            saw_poison = true;
        }
    }
    assert!(saw_poison);
}

/// Pins that a window failing past its budget names its own start in
/// the poison reason.
#[tokio::test(start_paused = true)]
async fn a_window_past_its_budget_names_its_start() {
    let mut flaky = FlakyStore::new(seeded(&[("p/a", b"0123456789abcdef")]).await);
    flaky.fail_past = 8;
    flaky.fail_past_gets = AtomicU32::new(MAX_ATTEMPTS);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let (tx, mut rx) = mpsc::channel(DEPTH);
    let task = tokio::spawn(run_fetcher(fetcher(store, slice, 2, 8, tx)));
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::RetriesExhausted, reason))) =
        msgs.last()
    else {
        panic!("the second window must poison: {:?}", debugged(&msgs));
    };
    assert!(reason.contains("at byte 8 after"), "{reason}");
}

/// Run a fetcher over one no-ETag object whose stream is cut after
/// `cut_after` bytes, returning the terminal `LaneFailed` failure.
async fn no_etag_mid_stream_failure(cut_fatal: bool) -> SplitFailure {
    no_etag_mid_stream_failure_with(cut_fatal, None).await
}

/// [`no_etag_mid_stream_failure`] with the cut's error text replaced.
async fn no_etag_mid_stream_failure_with(
    cut_fatal: bool,
    error_text: Option<String>,
) -> SplitFailure {
    let flaky = FlakyStore {
        cut_after: 4,
        cut_fatal,
        error_text,
        ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
    };
    flaky.cut_streams.store(1, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let mut slice = listed(&store).await;
    slice[0].etag = None; // no pin → streaming fallback, no mid-object resume
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    match msgs.into_iter().last() {
        Some(ChunkMsg::LaneFailed(failure)) => failure,
        other => panic!("a mid-stream break without an ETag must fail the lane: {other:?}"),
    }
}

#[tokio::test]
async fn mid_stream_permission_loss_without_etag_is_pipeline_fatal() {
    // Credentials/permission failures hold for every object on every
    // instance: no peer fares better, so poisoning (hand-back + retry
    // elsewhere) would serialize the same failure across the fleet.
    let failure = no_etag_mid_stream_failure(true).await;
    let SplitFailure::Fatal(e) = failure else {
        panic!("PermissionDenied mid-stream must be pipeline-fatal, got: {failure}");
    };
    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
    assert_eq!(
        e.reason(),
        "split s3-test: reading \"p/a\" failed mid-object at byte 4"
    );
    assert!(
        spate_core::error::find_source::<error::StoreError>(&e).is_some(),
        "{e}"
    );
}

#[tokio::test]
async fn mid_stream_generic_failure_without_etag_poisons_the_split() {
    // A transport break after bytes were delivered cannot be resumed
    // without an ETag pin (a re-read could splice two versions):
    // object-level poison, never pipeline-fatal.
    let failure = no_etag_mid_stream_failure(false).await;
    let SplitFailure::Poison(kind, reason) = failure else {
        panic!("a generic mid-stream break is split poison, got: {failure}");
    };
    assert_eq!(kind, PoisonKind::Undecodable);
    assert!(reason.contains("no ETag"), "{reason}");
}

/// A read the store refuses with a TLS alert fails the lane as
/// pipeline-fatal, and the error names the alert.
#[tokio::test]
async fn a_tls_rejection_on_a_read_is_fatal_and_named() {
    let addr =
        spate_test::tls_alert_server(b"", u8::from(rustls::AlertDescription::HandshakeFailure));
    let store: Arc<dyn ObjectStore> = Arc::new(test_servers::tls_store_at(
        &format!("https://{addr}"),
        &test_servers::TestCa::new("any"),
    ));
    let slice = vec![ObjectEntry {
        key: "p/a".to_owned(),
        size: 10,
        etag: Some("\"e\"".to_owned()),
        last_modified_ms: 0,
    }];
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    let Some(ChunkMsg::LaneFailed(SplitFailure::Fatal(e))) = msgs.into_iter().last() else {
        panic!("expected a pipeline-fatal lane failure");
    };
    assert!(
        spate_core::error::chain(&e).contains("HandshakeFailure"),
        "{e}"
    );
}

/// A store error body of 64 KiB, as an `AccessDenied` or `NoSuchKey` XML
/// document quotes it.
fn large_body(code: &str) -> String {
    format!(
        "<Error><Code>{code}</Code><Message>{}</Message></Error>",
        "x".repeat(64 * 1024)
    )
}

/// One entry under `key` with an ETag, read from a local server answering
/// every request with `status` and `body`; returns the lane's failure.
async fn read_answered(status: &'static str, body: String, key: &str) -> SplitFailure {
    let url = test_servers::reply_server(status, body);
    let store: Arc<dyn ObjectStore> = Arc::new(test_servers::store_at(&url));
    let slice = vec![entry(key, 10, Some("\"e\""))];
    match collect_fetch(store, slice, 0, 64, 64)
        .await
        .into_iter()
        .last()
    {
        Some(ChunkMsg::LaneFailed(failure)) => failure,
        other => panic!("a refused read must fail the lane: {other:?}"),
    }
}

/// A read refused 403 with a 64 KiB body is pipeline-fatal, and its
/// reason carries the status and the store's text cut to the bound.
/// Regression for #1305.
#[tokio::test]
async fn a_refused_read_with_a_large_body_is_fatal_and_cut() {
    let failure = read_answered("403 Forbidden", large_body("AccessDenied"), "p/a").await;
    let SplitFailure::Fatal(e) = failure else {
        panic!("a 403 read must be fatal, got: {failure}");
    };
    let reason = spate_core::error::chain(&e);
    assert!(reason.contains("p/a"), "{reason}");
    assert!(reason.contains("403 Forbidden"), "{reason}");
    assert!(reason.contains("AccessDenied"), "{reason}");
    assert!(reason.ends_with('…'), "{reason}");
    assert_cut(&reason);
}

/// A read answered 404 with a 64 KiB body poisons the unit as
/// `NotFound`, with the store's text cut to the bound.
#[tokio::test]
async fn a_missing_object_with_a_large_body_poisons_and_cut() {
    let failure = read_answered("404 Not Found", large_body("NoSuchKey"), "p/a").await;
    let SplitFailure::Poison(PoisonKind::NotFound, reason) = failure else {
        panic!("a 404 read must poison as not_found, got: {failure}");
    };
    assert!(reason.contains("p/a"), "{reason}");
    assert!(reason.contains("NoSuchKey"), "{reason}");
    assert!(reason.ends_with('…'), "{reason}");
    assert_cut(&reason);
}

/// A multibyte error body is cut on a character: 512 characters of the
/// store's body and the `…`.
#[tokio::test]
async fn a_multibyte_error_body_is_cut_on_a_character() {
    let body = format!(
        "<Error><Message>{}</Message></Error>",
        "é".repeat(64 * 1024)
    );
    let failure = read_answered("403 Forbidden", body, "p/a").await;
    let SplitFailure::Fatal(e) = failure else {
        panic!("a 403 read must be fatal, got: {failure}");
    };
    let reason = spate_core::error::chain(&e);
    let text = reason
        .split_once("403 Forbidden: ")
        .map(|(_, text)| text)
        .expect("the store's body follows the status");
    assert_eq!(
        text.chars().count(),
        spate_core::error::REPLY_TEXT_MAX_CHARS + 1,
        "{text}"
    );
    assert!(text.ends_with("é…"), "{text}");
}

/// A refused read of a key longer than the bound names the key, the kind
/// of failure and the status, with the store's body cut to the bound.
#[tokio::test]
async fn a_long_key_refusal_keeps_the_status() {
    let key = format!("p/{}", "k".repeat(1000));
    let failure = read_answered("403 Forbidden", large_body("AccessDenied"), &key).await;
    let SplitFailure::Fatal(e) = failure else {
        panic!("a 403 read must be fatal, got: {failure}");
    };
    let reason = spate_core::error::chain(&e);
    assert!(reason.contains(&format!("\"{key}\"")), "{reason}");
    assert!(
        reason.contains("lacked the necessary privileges"),
        "{reason}"
    );
    assert!(reason.contains("403 Forbidden: <Error>"), "{reason}");
    assert!(reason.ends_with('…'), "{reason}");
    assert!(
        reason.len() < 2048 + 2 * key.len(),
        "{} bytes",
        reason.len()
    );
}

/// Pins that a TLS rejection on a read of a long key is still named.
#[tokio::test]
async fn a_tls_rejection_on_a_long_key_is_still_named() {
    let addr =
        spate_test::tls_alert_server(b"", u8::from(rustls::AlertDescription::HandshakeFailure));
    let store: Arc<dyn ObjectStore> = Arc::new(test_servers::tls_store_at(
        &format!("https://{addr}"),
        &test_servers::TestCa::new("any"),
    ));
    let slice = vec![entry(&format!("p/{}", "k".repeat(1000)), 10, Some("\"e\""))];
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    let Some(ChunkMsg::LaneFailed(SplitFailure::Fatal(e))) = msgs.into_iter().last() else {
        panic!("expected a pipeline-fatal lane failure");
    };
    assert!(
        spate_core::error::chain(&e).contains("HandshakeFailure"),
        "{e}"
    );
}

/// A read failing past its attempt budget poisons the unit with the
/// last error's text cut to the bound.
#[tokio::test(start_paused = true)]
async fn a_read_failing_past_the_budget_with_a_large_error_is_cut() {
    let flaky = FlakyStore {
        error_text: Some(format!("{} the cause", "x".repeat(64 * 1024))),
        ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
    };
    flaky.fail_gets.store(MAX_ATTEMPTS, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::RetriesExhausted, reason))) =
        msgs.into_iter().last()
    else {
        panic!("a read failing past its budget must poison as retries_exhausted");
    };
    assert!(reason.contains("attempts"), "{reason}");
    assert!(reason.contains("xxxx"), "{reason}");
    assert!(reason.ends_with("x the cause"), "{reason}");
    assert_cut(&reason);
}

/// A read of a key that encodes past the bound, failing 503 past its
/// attempt budget, names the status and the store's code.
#[tokio::test]
async fn a_read_of_a_long_key_past_the_budget_keeps_the_status() {
    let url = test_servers::reply_server("503 Service Unavailable", large_body("SlowDown"));
    let key = format!("p/{}", "数".repeat(60));
    let refusal = test_servers::store_at(&url)
        .get_opts(&key.as_str().into(), GetOptions::default())
        .await
        .unwrap_err();
    // The request above runs on a socket, where paused time would jump to
    // the client's timeout.
    tokio::time::pause();
    let flaky = FlakyStore {
        refusal: Some(Arc::new(refusal)),
        ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
    };
    flaky.fail_gets.store(MAX_ATTEMPTS, Ordering::Relaxed);
    let store: Arc<dyn ObjectStore> = Arc::new(flaky);
    let slice = listed(&store).await;
    let msgs = collect_fetch(store, slice, 0, 64, 64).await;
    let Some(ChunkMsg::LaneFailed(SplitFailure::Poison(PoisonKind::RetriesExhausted, reason))) =
        msgs.into_iter().last()
    else {
        panic!("a read failing past its budget must poison as retries_exhausted");
    };
    assert!(reason.contains("503 Service Unavailable"), "{reason}");
    assert!(reason.contains("SlowDown"), "{reason}");
    assert!(reason.ends_with('…'), "{reason}");
    assert_cut(&reason);
}

/// A mid-object failure without an ETag, fatal or poison, carries the
/// store's text cut to the bound.
#[tokio::test]
async fn a_mid_object_failure_with_a_large_error_is_cut() {
    let text = Some(format!("{} the cause", "x".repeat(64 * 1024)));
    let SplitFailure::Fatal(e) = no_etag_mid_stream_failure_with(true, text.clone()).await else {
        panic!("PermissionDenied mid-stream must be pipeline-fatal");
    };
    let reason = spate_core::error::chain(&e);
    assert!(
        reason.contains("p/a") && reason.contains("mid-object"),
        "{reason}"
    );
    assert!(reason.ends_with("x the cause"), "{reason}");
    assert_cut(&reason);
    let SplitFailure::Poison(PoisonKind::Undecodable, reason) =
        no_etag_mid_stream_failure_with(false, text).await
    else {
        panic!("a generic mid-stream break is split poison");
    };
    assert!(
        reason.contains("p/a") && reason.contains("mid-object"),
        "{reason}"
    );
    assert!(reason.ends_with("x the cause"), "{reason}");
    assert_cut(&reason);
}

/// Each transient read failure's log line carries the store's text cut
/// to the bound.
#[test]
fn a_retried_read_logs_its_store_error_cut() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        rt.block_on(async {
            let flaky = FlakyStore {
                error_text: Some("x".repeat(64 * 1024)),
                ..FlakyStore::new(seeded(&[("p/a", b"0123456789")]).await)
            };
            flaky.fail_gets.store(2, Ordering::Relaxed);
            let store: Arc<dyn ObjectStore> = Arc::new(flaky);
            let slice = listed(&store).await;
            let msgs = collect_fetch(store, slice, 0, 64, 64).await;
            assert_eq!(
                assembled(&msgs),
                vec![("p/a".to_string(), b"0123456789".to_vec())]
            );
        });
    });
    let retried: Vec<_> = lines
        .iter()
        .filter(|l| l.contains("transient object read failure"))
        .collect();
    assert_eq!(retried.len(), 2, "{lines:?}");
    for (line, attempt) in retried.iter().zip(1..) {
        assert!(
            line.contains(&format!("attempt={attempt} delivered=")),
            "{line}"
        );
    }
    for line in retried {
        assert!(line.contains("xxxx…"), "{line}");
        assert!(line.len() < 2048, "{} bytes", line.len());
    }
}

/// Pins the text each split failure displays: a poison and an overwrite
/// name the object, and a fatal failure shows its error.
#[test]
fn a_split_failure_displays_its_cause() {
    let poison = SplitFailure::Poison(PoisonKind::NotFound, "\"k\" is gone".into());
    assert_eq!(poison.to_string(), "split poisoned: \"k\" is gone");
    let overwrite = SplitFailure::Overwritten(Box::new(Overwrite {
        key: "data/k".into(),
        etag: None,
        size: 1,
        last_modified_ms: 0,
    }));
    assert_eq!(overwrite.to_string(), "\"data/k\" was overwritten");
    let fatal = SplitFailure::Fatal(SourceError::fatal("denied"));
    assert_eq!(fatal.to_string(), "source error (Fatal): denied");
}

/// Pins that a ranged read handed no ETag fails the lane as fatal. Direct,
/// as the reason itself calls the arm an internal wiring bug and no unit
/// reaches it.
#[tokio::test]
async fn a_ranged_read_with_no_etag_is_fatal() {
    let store: Arc<dyn ObjectStore> = Arc::new(seeded(&[("p/a", b"0123456789")]).await);
    let (tx, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_fetcher(FetcherParams {
        range: Some(SplitRange::new(0, 4, b'\n')),
        ..fetcher(store, vec![entry("p/a", 10, None)], 64, 10, tx)
    }));
    let msgs = drain(&mut rx).await;
    task.await.unwrap();
    let SplitFailure::Fatal(e) = last_failure(msgs) else {
        panic!("a ranged read with no ETag must be fatal");
    };
    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
    assert_eq!(
        e.reason(),
        "split s3-test: ranged read of \"p/a\" has no ETag pin — internal wiring bug"
    );
}
