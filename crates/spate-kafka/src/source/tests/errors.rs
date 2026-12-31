use super::*;
use rdkafka::bindings::rd_kafka_resp_err_t as RespErr;
use std::ffi::CStr;

/// A rebalance error is classified by its own consumer's start: an
/// unknown topic is metadata catching up for a consumer never
/// assigned, and a deleted topic for one that was.
#[test]
fn startup_errors_classify_per_consumer() {
    let mut source = opened_consumers(test_config(), &[&[], &[]]);
    source.members[1].saw_first_assignment = false;
    let class = |source: &KafkaSource, k| {
        source
            .rebalance_error(k, RDKafkaErrorCode::UnknownTopicOrPartition)
            .class()
    };
    assert_eq!(class(&source, 0), ErrorClass::Fatal);
    assert_eq!(class(&source, 1), ErrorClass::Retryable);
}

/// A consumer poll's `UnknownTopicOrPartition` is retryable before the
/// consumer's first assignment and fatal after it.
#[test]
fn unknown_topic_is_fatal_only_after_the_first_assignment() {
    for (started, class) in [(false, ErrorClass::Retryable), (true, ErrorClass::Fatal)] {
        let mut source = opened_consumers(test_config(), &[&[]]);
        source.members[0].saw_first_assignment = started;
        source.injected_poll_error = Some((
            0,
            rdkafka::error::KafkaError::MessageConsumption(
                RDKafkaErrorCode::UnknownTopicOrPartition,
            ),
        ));
        let err = source
            .poll_events(Duration::ZERO)
            .expect_err("the poll error");
        assert_eq!(err.class(), class, "started {started}: {err}");
        assert!(err.reason().starts_with("consumer poll"), "{err}");
    }
}

/// A rebalance error with live lanes surfaces their revocation
/// first, so the runtime drains them, and reports the classified
/// error on the next call. Ownership bookkeeping is cleared: the
/// callback already released the partitions, so nothing may remain
/// committable.
#[test]
fn live_lanes_are_revoked_then_the_error_reports() {
    let mut source = opened_source(&[(0, 0), (1, 1)]);
    push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

    match source.poll_events(Duration::ZERO) {
        Ok(SourceEvent::LanesRevoked { mut lanes, barrier }) => {
            lanes.sort();
            assert_eq!(lanes, vec![LaneId(0), LaneId(1)]);
            assert_eq!(barrier.remaining(), 2);
            barrier.arrive();
            barrier.arrive();
        }
        other => panic!("expected LanesRevoked, got {other:?}"),
    }
    assert!(source.members[0].assignment.is_empty(), "ownership cleared");
    assert!(source.committable_partitions(0).is_empty());

    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Retryable, "transient code: {e}");
            assert!(e.reason().contains("rebalance error"), "{e}");
        }
        other => panic!("expected the classified error, got {other:?}"),
    }
}

/// With nothing assigned the classified error reports immediately,
/// and a permanent code (an authorization failure) is fatal rather
/// than retried forever behind a green probe.
#[test]
fn an_authorization_error_is_fatal() {
    let mut source = opened_source(&[]);
    push_error(&source, RDKafkaErrorCode::GroupAuthorizationFailed);

    match source.poll_events(Duration::ZERO) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("rebalance error"), "{e}");
        }
        other => panic!("expected a fatal error, got {other:?}"),
    }
}

/// A static member librdkafka fences fails the source, and the error
/// carries librdkafka's text and the member's `group.instance.id`,
/// set in the source's map or the store's. Regression for #727.
#[test]
fn a_fenced_static_member_is_fatal() {
    for in_store in [false, true] {
        let mut cfg = test_config();
        let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        if in_store {
            store
                .rdkafka
                .insert("group.instance.id".into(), "worker-a".into());
        } else {
            cfg.rdkafka
                .insert("group.instance.id".into(), "worker-a".into());
        }
        assert_fenced(opened_consumers_over(cfg, store, &[&[]]));
    }
}

/// Fence `source`'s only consumer, and assert the fatal error names
/// the member as `worker-a`.
fn assert_fenced(mut source: KafkaSource) {
    raise_fatal(
        &source,
        0,
        RespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID,
        c"fenced by test",
    );

    let mut seen = None;
    spate_test::wait_until(HANG, "the fatal error", || {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) if spate_core::error::chain(&e).contains("Static consumer fenced") => {
                seen = Some((e.class(), spate_core::error::chain(&e)));
                true
            }
            _ => false,
        }
    });
    let (class, reason) = seen.expect("wait_until returned");
    assert_eq!(class, ErrorClass::Fatal, "{reason}");
    assert!(
        reason.contains("test_fatal_error: fenced by test"),
        "{reason}"
    );
    assert!(
        reason.contains(r#"group.instance.id "worker-a""#),
        "{reason}"
    );
}

/// Raise `code` as consumer `k`'s fatal error, with `reason` as its
/// text.
fn raise_fatal(source: &KafkaSource, k: usize, code: RespErr, reason: &CStr) {
    crate::testutil::raise_fatal(source.members[k].consumer.client(), code, reason);
}

/// Call `poll_events` until `done` holds for the lines logged at
/// WARN and above so far, and return them.
///
/// Which events one call meets depends on librdkafka's queue order,
/// so a test asserts on what every call together logged.
fn lines_until(
    source: &mut KafkaSource,
    what: &str,
    done: impl Fn(&[String]) -> bool,
) -> Vec<String> {
    let mut lines = Vec::new();
    spate_test::wait_until(HANG, what, || {
        lines.extend(spate_test::capture_logs(tracing::Level::WARN, || {
            let _ = source.poll_events(Duration::from_millis(50));
        }));
        done(&lines)
    });
    lines
}

/// Whether a line names consumer `k` and contains `text`.
fn names(line: &str, k: usize, text: &str) -> bool {
    line.contains(&format!("consumer={k}")) && line.contains(text)
}

/// A fatal error one consumer returns is reported even when an
/// earlier consumer in the same poll returned a retryable one.
#[test]
fn a_fatal_error_behind_a_retryable_one_is_reported() {
    let mut cfg = test_config();
    cfg.rdkafka
        .insert("reconnect.backoff.ms".into(), "60000".into());
    cfg.rdkafka
        .insert("reconnect.backoff.max.ms".into(), "60000".into());
    // Leaked: closing a consumer after a fatal error waits on a
    // broker this test never brings up.
    let mut source = std::mem::ManuallyDrop::new(opened_consumers(cfg, &[&[], &[]]));

    // Serve consumer 1's refused connection and AllBrokersDown first,
    // so the fatal error is the next event on its queue.
    let c1 = Arc::clone(&source.members[1].consumer);
    let mut c1_errors = Vec::new();
    spate_test::wait_until(HANG, "consumer 1's errors", || {
        if let Some(Err(e)) = c1.poll(Duration::from_millis(50)) {
            c1_errors.push(e.to_string());
        }
        c1_errors.iter().any(|e| e.contains("AllBrokersDown"))
    });
    // Leave exactly consumer 0's two retryable errors queued, so it
    // returns one in the call that also polls consumer 1.
    spate_test::wait_until(HANG, "consumer 0's errors", || {
        crate::client::queued_events(&source.members[0].consumer) >= 2
    });
    let c0 = Arc::clone(&source.members[0].consumer);
    while crate::client::queued_events(&source.members[0].consumer) > 2 {
        assert!(
            c0.poll(Duration::ZERO).is_none(),
            "only non-error events precede"
        );
    }
    raise_fatal(
        &source,
        1,
        RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
        c"raised by test",
    );

    source.poll_start = 0;
    let mut returned = Vec::new();
    let mut fatal = None;
    for _ in 0..20 {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) if e.class() == ErrorClass::Fatal => {
                fatal = Some(e.reason().to_owned());
                break;
            }
            Err(e) => returned.push(e.to_string()),
            Ok(_) => {}
        }
    }
    assert!(
        fatal.is_some(),
        "consumer 1's fatal error was never reported; poll_events returned: {returned:#?}"
    );
}

/// Above one consumer, each poll error's line names the consumer that
/// returned it, `AllBrokersDown` included, whichever error a call
/// reports. Regression for #1663.
#[test]
fn each_consumer_poll_error_names_its_consumer() {
    let mut source = opened_consumers(test_config(), &[&[], &[]]);
    let lines = lines_until(&mut source, "both consumers' errors", |lines| {
        (0..2).all(|k| {
            ["BrokerTransportFailure", "AllBrokersDown"]
                .iter()
                .all(|text| lines.iter().any(|l| names(l, k, text)))
        })
    });
    let errors: Vec<&String> = lines.iter().filter(|l| l.contains("error=")).collect();
    assert!(
        errors
            .iter()
            .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
        "{errors:#?}"
    );
}

/// A fatal error on each consumer is logged under its own index.
#[test]
fn each_consumer_fatal_error_names_its_consumer() {
    // Leaked, as in `a_fatal_error_behind_a_retryable_one_is_reported`.
    let mut source = std::mem::ManuallyDrop::new(opened_consumers(test_config(), &[&[], &[]]));
    raise_fatal(
        &source,
        0,
        RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
        c"raised on 0",
    );
    raise_fatal(
        &source,
        1,
        RespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        c"raised on 1",
    );

    let texts = ["raised on 0", "raised on 1"];
    let lines = lines_until(&mut source, "both fatal errors", |lines| {
        texts
            .iter()
            .enumerate()
            .all(|(k, text)| lines.iter().any(|l| names(l, k, text)))
    });
    for (k, text) in texts.iter().enumerate() {
        for line in lines.iter().filter(|l| l.contains(text)) {
            assert!(names(line, k, text), "{line}");
        }
    }
}

/// One consumer's librdkafka lines carry no `consumer` field.
#[test]
fn one_consumer_error_lines_are_unchanged() {
    let mut source = opened_consumers(test_config(), &[&[]]);
    let lines = lines_until(&mut source, "a poll error", |lines| {
        lines.iter().any(|l| l.contains("BrokerTransportFailure"))
    });
    let librdkafka: Vec<&String> = lines.iter().filter(|l| l.contains("librdkafka")).collect();
    assert!(
        librdkafka.iter().all(|l| !l.contains("consumer=")),
        "{librdkafka:#?}"
    );
}

/// Above one consumer, every librdkafka line a consumer forwards
/// through `poll_events` names that consumer. Regression for #1658.
#[test]
fn forwarded_lines_name_their_consumer() {
    let mut source = opened_consumers(test_config(), &[&[], &[]]);
    let lines = lines_until(&mut source, "a forwarded line per consumer", |lines| {
        (0..2).all(|k| lines.iter().any(|l| names(l, k, "fac=")))
    });
    let forwarded: Vec<&String> = lines.iter().filter(|l| l.contains("fac=")).collect();
    assert!(
        forwarded
            .iter()
            .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
        "{forwarded:#?}"
    );
}

/// The first consumer error, other than `AllBrokersDown`, from a
/// source whose only broker answers the TLS handshake with `alert`.
#[cfg(feature = "tls")]
fn first_handshake_error(alert: u8) -> (ErrorClass, String) {
    let mut cfg = test_config();
    let mut store = KafkaStoreConfig::new(spate_test::tls_alert_server(b"", alert).to_string());
    store
        .rdkafka
        .insert("security.protocol".into(), "ssl".into());
    // Out of real time's reach: the startup deadline's error carries
    // the last consumer error, so only the handshake error may end it.
    cfg.startup_timeout = Duration::from_hours(1);
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let mut seen = None;
    spate_test::wait_until(HANG, "a handshake error", || {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) if !e.reason().contains("AllBrokersDown") => {
                seen = Some((e.class(), e.reason().to_owned()));
                true
            }
            _ => false,
        }
    });
    seen.expect("wait_until returned")
}

/// A listed alert from the broker fails the source, and the error
/// carries librdkafka's text; `decode_error` (50) and
/// `internal_error` (80) stay `Retryable`.
#[cfg(feature = "tls")]
#[test]
fn a_rejecting_tls_alert_is_fatal() {
    for (alert, expected) in [
        (40, ErrorClass::Fatal),
        (48, ErrorClass::Fatal),
        (70, ErrorClass::Fatal),
        (116, ErrorClass::Fatal),
        (50, ErrorClass::Retryable),
        (80, ErrorClass::Retryable),
    ] {
        let (class, reason) = first_handshake_error(alert);
        assert!(
            reason.contains(&format!("SSL alert number {alert} ")),
            "alert {alert}: {reason}"
        );
        assert_eq!(class, expected, "alert {alert}: {reason}");
    }
}

/// A source loaded from YAML over a `sasl_plaintext` store logs one
/// warning naming the store's `sasl.password` key across loading and
/// `open`.
#[cfg(feature = "tls")]
#[test]
fn a_yaml_sasl_plaintext_source_logs_one_cleartext_warning() {
    let yaml = format!(
        "pipeline: {{ name: demo }}\n\
         stores:\n  cluster:\n    kafka:\n      brokers: \"{}\"\n      rdkafka:\n        \
         security.protocol: sasl_plaintext\n        sasl.mechanism: PLAIN\n        \
         sasl.username: u\n        sasl.password: hunter2\n\
         source:\n  store: cluster\n  kafka: {{ topic: orders, group_id: g }}\n\
         sink: {{ memory: {{}} }}\n",
        crate::testutil::refused_broker()
    );
    let cp = Checkpointer::new();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let cfg = spate_core::config::PipelineConfig::from_str(&yaml).expect("loads");
        let mut source = KafkaSource::from_component_config(&cfg.source).expect("loads");
        source.open(SourceCtx::new(cp.handle())).expect("open");
    });
    crate::testutil::assert_one_cleartext_warning(&lines, "stores.cluster.kafka");
}

/// A source built in code over a `sasl_plaintext` store logs the same
/// warning from `open`, at the store's position.
#[cfg(feature = "tls")]
#[test]
fn a_sasl_plaintext_source_built_in_code_logs_one_cleartext_warning() {
    let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "hunter2"),
    ] {
        store.rdkafka.insert(key.into(), value.into());
    }
    let cp = Checkpointer::new();
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
        source.open(SourceCtx::new(cp.handle())).expect("open");
    });
    crate::testutil::assert_one_cleartext_warning(&lines, "kafka");
}

/// The source polls through SASL handshakes its broker drops, each a
/// retryable error, and the startup deadline then names the handshake as
/// the last consumer error. Regression for #1269.
#[cfg(feature = "tls")]
#[test]
fn a_dropped_sasl_handshake_is_retried_until_the_startup_bound() {
    use spate_test::HANG;
    let mut cfg = test_config();
    let mut store =
        KafkaStoreConfig::new(crate::testutil::drops_during_sasl_handshake().to_string());
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "p"),
    ] {
        store.rdkafka.insert(key.into(), value.into());
    }
    cfg.startup_timeout = Duration::from_secs(30);
    let mut source = KafkaSource::new(cfg, store).expect("the config validates");
    let clock = freeze(&mut source);
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let mut dropped = 0;
    spate_test::wait_until(HANG, "three dropped handshakes", || {
        if let Err(e) = source.poll_events(Duration::from_millis(50)) {
            assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
            if e.reason().contains("mechanism handshake failed: Local: ") {
                dropped += 1;
            }
        }
        dropped >= 3
    });
    clock.advance(Duration::from_secs(31));
    let mut deadline = None;
    spate_test::wait_until(HANG, "the startup deadline", || {
        match source.poll_events(Duration::from_millis(50)) {
            Err(e) if e.class() == ErrorClass::Fatal => deadline = Some(e),
            _ => {}
        }
        deadline.is_some()
    });
    let deadline = deadline.expect("set by the wait");
    assert!(
        deadline
            .reason()
            .starts_with("no partition assignment within"),
        "{deadline}"
    );
    assert!(
        spate_core::error::chain(&deadline).contains("mechanism handshake failed: Local: "),
        "{deadline}"
    );
}
