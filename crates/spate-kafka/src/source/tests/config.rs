use super::*;

/// `new()` runs the TLS guard: without the `tls` feature it refuses a
/// store's security passthrough, and with it the source opens and creates
/// its consumer.
#[test]
fn new_enforces_the_tls_guard() {
    use spate_core::checkpoint::Checkpointer;
    let mut store = test_store();
    store
        .rdkafka
        .insert("security.protocol".into(), "ssl".into());
    let built = KafkaSource::new(test_config(), store);
    if cfg!(feature = "tls") {
        let mut source = built.expect("tls build: new accepts the security config");
        let cp = Checkpointer::new();
        source
            .open(SourceCtx::new(cp.handle()))
            .expect("tls build: open succeeds");
    } else {
        let msg = built
            .expect_err("non-tls build: new refuses the security config")
            .to_string();
        assert!(msg.contains("kafka-tls"), "actionable: {msg}");
        assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
    }
}

/// A store's `tls.root_ca` the source cannot read, missing or holding no
/// certificate, fails `open` at the key with core's reason, as a fatal
/// error, before any consumer is built.
#[cfg(feature = "tls")]
#[test]
fn open_refuses_an_unreadable_root_ca_at_the_key() {
    use spate_core::checkpoint::Checkpointer;
    let dir = tempfile::tempdir().unwrap();
    let not_pem = dir.path().join("not.pem");
    std::fs::write(&not_pem, "not a certificate").unwrap();
    for root_ca in [dir.path().join("missing.pem"), not_pem] {
        let mut store = test_store();
        store
            .rdkafka
            .insert("security.protocol".into(), "ssl".into());
        store.tls.root_ca = Some(root_ca.clone());
        let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
        let cp = Checkpointer::new();
        let err = source
            .open(SourceCtx::new(cp.handle()))
            .expect_err("the bundle cannot be built");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let msg = err.to_string();
        assert!(err.reason().starts_with("kafka.tls.root_ca: "), "{msg}");
        let name = root_ca.file_name().unwrap().to_str().unwrap();
        assert!(msg.contains(name), "{msg}");
    }
}

/// A rejected passthrough value is absent from the consumer-creation
/// error.
#[test]
fn open_omits_a_rejected_passthrough_value() {
    use spate_core::checkpoint::Checkpointer;
    let mut config = test_config();
    config
        .rdkafka
        .insert("partition.assignment.strategy".into(), "hunter2".into());
    let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
    let cp = Checkpointer::new();
    let err = source
        .open(SourceCtx::new(cp.handle()))
        .expect_err("librdkafka rejects the strategy");
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    let msg = err.to_string();
    assert!(msg.contains("create consumer"), "{msg}");
    assert!(!msg.contains("hunter2"), "{msg}");
}

/// `new()` refuses a sub-millisecond `statistics_interval`. Regression
/// for #1528.
#[test]
fn new_refuses_a_sub_millisecond_statistics_interval() {
    let mut config = test_config();
    config.statistics_interval = Duration::from_micros(500);
    let err = KafkaSource::new(config, test_store())
        .expect_err("new accepted a 500us statistics_interval")
        .to_string();
    assert!(err.contains("source.kafka.statistics_interval"), "{err}");
}

/// `new()` refuses a sub-millisecond `commit_interval` with an error that
/// names the key and no passthrough value. Regression for #1661.
#[test]
fn new_refuses_a_sub_millisecond_commit_interval() {
    let mut config = test_config();
    config.commit_interval = Duration::from_micros(500);
    config.rdkafka.insert("client.id".into(), "hunter2".into());
    let err = KafkaSource::new(config, test_store())
        .expect_err("new accepted a 500us commit_interval")
        .to_string();
    assert!(err.contains("source.kafka.commit_interval"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
}

/// `new` refuses a consumer count of zero.
#[test]
fn new_refuses_zero_consumers() {
    let mut config = test_config();
    config.consumers = 0;
    let err = KafkaSource::new(config, test_store())
        .expect_err("new accepted zero consumers")
        .to_string();
    assert!(err.contains("source.kafka.consumers"), "{err}");
}

/// A second `open` is a fatal error.
#[test]
fn open_twice_is_fatal() {
    let mut source = opened_source(&[]);
    let cp = Checkpointer::new();
    let err = source
        .open(SourceCtx::new(cp.handle()))
        .expect_err("a second open fails");
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "open() called twice");
}

/// A source used before `open` reports a fatal error from each call
/// that needs its consumers.
#[test]
fn a_source_used_before_open_is_fatal() {
    let mut source = KafkaSource::new(test_config(), test_store()).expect("the config validates");
    let polled = source.poll_events(Duration::ZERO).map(|_| ());
    let committed = source.commit(&[(PartitionId(0), 1)]);
    let flushed = source.flush_commits();
    for result in [polled, committed, flushed] {
        let err = result.expect_err("a source used before open fails");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        assert!(err.reason().contains("before open()"), "{err}");
    }
}

/// `open` refuses a consumer count it cannot allocate with an error
/// naming the key, after `attach_metrics` with statistics on.
#[test]
fn open_refuses_a_count_it_cannot_allocate() {
    let mut config = test_config();
    config.consumers = usize::MAX;
    config.statistics_interval = Duration::from_secs(1);
    let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
    // `attach_metrics` resolves one statistics set per consumer, and
    // leaves a count it cannot allocate for `open` to refuse.
    source.attach_metrics(SourceMetricsCtx::new(Some(runtime_meter(
        MetricRole::Source,
        "orders",
        "source",
    ))));
    let cp = Checkpointer::new();
    match source.open(SourceCtx::new(cp.handle())) {
        Err(e) => {
            assert_eq!(e.class(), ErrorClass::Fatal);
            assert!(e.reason().contains("source.kafka.consumers"), "{e}");
        }
        other => panic!("expected a fatal error naming the key, got {other:?}"),
    }
}

/// `topic.client.id` is no librdkafka property, so `open` refuses it
/// at every consumer count.
#[test]
fn topic_client_id_is_refused_at_every_count() {
    for consumers in [1, 2] {
        let mut config = test_config();
        config.consumers = consumers;
        config
            .rdkafka
            .insert("topic.client.id".into(), "app".into());
        let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
        let cp = Checkpointer::new();
        match source.open(SourceCtx::new(cp.handle())) {
            Err(e) => {
                assert!(e.reason().contains("topic.client.id"), "{e}");
            }
            other => panic!("consumers: {consumers} opened: {other:?}"),
        }
    }
}

/// The source's `Debug` names its consumer count and live lanes.
#[test]
fn debug_names_the_consumers_and_lanes() {
    let source = opened_consumers(test_config(), &[&[(0, 0), (1, 1)], &[(2, 2)]]);
    let shown = format!("{source:?}");
    assert!(shown.contains("consumers: 2"), "{shown}");
    assert!(shown.contains("lanes: 3"), "{shown}");
}
