use super::*;

/// Pins that the feed producer's context logs each error callback once, a
/// repeat of the previous one included.
#[test]
fn a_producer_error_event_is_logged_once() {
    use crate::client::Hooks;
    const DOWN: &str = "1/1 brokers are down";
    let context = FeedProducerHooks::new(Arc::new(core(10)));
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        for _ in 0..2 {
            context.error(KafkaError::Global(C::AllBrokersDown), DOWN, None);
        }
    });
    let logged = lines.iter().filter(|line| line.contains(DOWN)).count();
    assert_eq!(logged, 2, "two events, one line each: {lines:#?}");
    assert!(
        lines.iter().all(|line| !line.contains("consumer=")),
        "a producer's lines name no consumer: {lines:#?}"
    );
}

/// The feed producer stops the feed on a fatal error, and on a rejection
/// whose deciding text lies past the quote bound, and quotes the text cut.
#[test]
fn a_producer_stop_quotes_the_text_cut_to_the_bound() {
    use crate::client::Hooks;
    use spate_core::error::REPLY_TEXT_MAX_CHARS;
    let latched = |code, text: &str| {
        let core = Arc::new(core(10));
        FeedProducerHooks::new(Arc::clone(&core)).error(KafkaError::Global(code), text, None);
        core.lock().signal.latched().map(|e| e.reason().to_owned())
    };
    let kept = "é".repeat(REPLY_TEXT_MAX_CHARS);
    assert_eq!(
        latched(C::Fatal, &format!("{kept}tail")).as_deref(),
        Some(format!("the feed's producer stopped: {kept}…").as_str())
    );
    let (text, quoted) = crate::testutil::late_tls_rejection();
    assert_eq!(
        latched(C::SSL, &text).as_deref(),
        Some(format!("the client's credential or TLS handshake was rejected: {quoted}").as_str())
    );
}

/// A latched feed answers a depth read with the latched error itself, since
/// the depth thread may be the thread that ended. Regression for #1760.
#[test]
fn a_latched_feed_answers_a_depth_read_with_its_error() {
    use spate_core::feed::DepthOf;
    let feed = idle_feed();
    feed.core.latch("the depth thread ended");
    let mut reading = feed.read_depth(DepthOf::DeadLetters).expect("a reading");
    let e = reading.try_outcome().expect("settled").unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal);
    assert!(e.reason().contains("the depth thread ended"), "{e}");
}

/// Hand the producer context of `publisher` one error callback, as
/// rdkafka's poll does.
fn report_error(publisher: &KafkaFeedPublisher, code: C, text: &str) {
    use rdkafka::client::ClientContext as _;
    use rdkafka::producer::Producer as _;
    publisher
        .producer()
        .context()
        .error(KafkaError::Global(code), text);
}

/// Pins that a rejected credential or TLS handshake the producer reports
/// after connect stops the feed, and a later publish fails Fatal with the
/// rejection's text.
#[test]
fn a_rejection_the_feed_producer_reports_latches_the_feed() {
    for (code, text) in [
        (
            C::Authentication,
            "SASL authentication error: Authentication failed: Invalid username or password",
        ),
        (
            C::SaslAuthenticationFailed,
            "Broker: SASL Authentication failed: Invalid username or password",
        ),
        (
            C::SSL,
            "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: ssl/tls alert handshake \
             failure: SSL alert number 40 (after 0ms in state SSL_HANDSHAKE)",
        ),
    ] {
        let publisher = idle_publisher();
        report_error(&publisher, code, text);
        assert!(publisher.core().latched(), "{code:?}");
        let err = publisher
            .publish(Unit::new("u", b"body".to_vec()))
            .try_outcome()
            .expect("settled")
            .unwrap_err();
        assert_eq!(err.kind(), FeedErrorKind::Fatal);
        assert!(err.reason().ends_with(text), "{}", err.reason());
    }
}

/// Pins that a SASL mechanism handshake that failed on a local error, such
/// as a dropped connection, does not stop the feed.
#[test]
fn a_local_sasl_handshake_failure_does_not_latch_the_feed() {
    let publisher = idle_publisher();
    report_error(
        &publisher,
        C::Authentication,
        "SASL mechanism handshake failed: Local: Broker transport failure",
    );
    assert!(!publisher.core().latched());
}

/// Pins that a fatal producer error stops the feed with its cause, so a
/// later publish fails Fatal naming it, for librdkafka's fatal code and for
/// the cause's code rdkafka reports it under. Any other code stops the feed
/// only when it reports a rejection.
#[test]
fn a_fatal_producer_error_latches_the_feed_with_its_cause() {
    use crate::error::{ends_idempotent_producer, rejection};
    let text = "Failed to acquire idempotence PID from broker 127.0.0.1:9092/1: Broker: \
                Cluster authorization failed";
    for code in codes_where(ends_idempotent_producer) {
        let publisher = idle_publisher();
        report_error(&publisher, code, text);
        let err = publisher
            .publish(Unit::new("u", b"body".to_vec()))
            .try_outcome()
            .expect("settled")
            .unwrap_err();
        assert_eq!(err.kind(), FeedErrorKind::Fatal, "{code:?}");
        assert!(
            err.reason().contains("Cluster authorization failed"),
            "{}",
            err.reason()
        );
        assert!(
            spate_core::error::find_source::<KafkaError>(&err).is_some(),
            "{code:?}: {err:?}"
        );
    }
    let publisher = RefCell::new(idle_publisher());
    let latching = codes_where(|code| {
        report_error(&publisher.borrow(), code, text);
        let latched = publisher.borrow().core().latched();
        if latched {
            publisher.replace(idle_publisher());
        }
        latched
    });
    assert_eq!(
        latching,
        codes_where(|code| ends_idempotent_producer(code) || rejection(code, text))
    );
}

/// Pins that a publish whose enqueue librdkafka refuses inline as fatal
/// settles Fatal and latches the core it was published through, so the
/// publish path holds no state lock across the send.
#[test]
fn an_inline_fatal_enqueue_settles_without_deadlock() {
    use rdkafka::producer::Producer as _;
    use rdkafka::types::RDKafkaRespErr;
    let config = unreachable_config("");
    let owner = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = Arc::new(
        config
            .base(false)
            .create::<write::Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(&owner)),
            )
            .unwrap(),
    );
    crate::testutil::raise_fatal(
        producer.client(),
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED,
        c"by test",
    );
    // A core no callback has latched yet, as between librdkafka raising the
    // fatal error and the poll thread reporting it.
    let fresh = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let (core, sender) = (Arc::clone(&fresh), Arc::clone(&producer));
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut confirmation =
            crate::feed::publish_unit(&core, &sender, &Unit::new("u", b"body".to_vec()));
        let _ = tx.send(confirmation.try_outcome());
    });
    let outcome = rx
        .recv_timeout(HANG)
        .expect("publish_unit did not return: the state lock is held across the send");
    let err = outcome.expect("settled inline").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert!(fresh.latched());
}

/// Pins that the feed logs its stop once, at the first latch, and that a
/// later latch keeps the first error.
#[test]
fn a_feed_logs_its_stop_once() {
    let core = core(10);
    let mut errors = Vec::new();
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        errors.push(core.latch("first"));
        errors.push(core.latch("second"));
    });
    let logged = lines
        .iter()
        .filter(|line| line.contains("the Kafka feed stopped"))
        .count();
    assert_eq!(logged, 1, "one stop, one line: {lines:#?}");
    assert_eq!(errors[1], errors[0]);
}

/// Pins that a broker certificate the client fails to verify after connect
/// stops a publish-only handle with the rejection's text.
#[test]
fn a_certificate_the_client_rejects_latches_the_publisher() {
    let publisher = idle_publisher();
    report_error(
        &publisher,
        C::SSL,
        "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A000086:SSL routines::\
         certificate verify failed: broker certificate could not be verified, verify that \
         ssl.ca.location is correctly configured or root CA certificates are installed \
         (after 9ms in state SSL_HANDSHAKE)",
    );
    let err = publisher
        .publish(Unit::new("u", b"body".to_vec()))
        .try_outcome()
        .expect("settled")
        .unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert!(
        err.reason()
            .starts_with("the client's credential or TLS handshake was rejected: "),
        "{}",
        err.reason()
    );
}
