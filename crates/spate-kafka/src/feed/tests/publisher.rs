use super::*;
use crate::feed::startup::Scope;

/// Pins that the publish-only handle reports no depth, since it reads
/// nothing, so a bounded job refuses it at startup.
#[test]
fn a_publish_only_handle_reports_no_depth() {
    use spate_core::feed::DepthOf;
    let publisher = idle_publisher();
    assert!(publisher.read_depth(DepthOf::Feed).is_none());
    assert!(publisher.read_depth(DepthOf::DeadLetters).is_none());
}

/// Pins the publisher's receive side: it names the `kafka` backend, does
/// not hand back, refuses a read as Fatal naming the worker's constructor,
/// names no delivery for a receipt, and keeps no waker.
#[test]
fn a_publisher_answers_the_receive_side() {
    let publisher = idle_publisher();
    assert_eq!(publisher.component_type(), "kafka");
    assert!(!publisher.hands_back());
    let err = publisher.receive(8).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert!(
        err.reason().contains("KafkaFeed::connect"),
        "{}",
        err.reason()
    );
    for outcome in [
        publisher.renew(Receipt(1)),
        publisher.acknowledge(Receipt(1)),
        publisher.fail(Receipt(1), "why"),
    ] {
        assert_eq!(outcome.unwrap_err().kind(), FeedErrorKind::Gone);
    }
    let (waker, park) = wake_channel();
    publisher.set_waker(waker);
    assert!(!park.park(Duration::ZERO), "woken");
    publisher.core().latch("x");
    assert!(!park.park(Duration::ZERO), "a latch woke the waker");
}

/// Pins that a publisher whose feed latched refuses every later publish
/// at once with the latched error.
#[test]
fn a_latched_publisher_refuses_every_later_publish() {
    let publisher = idle_publisher();
    publisher.core().latch("x");
    let mut confirmation = publisher.publish(Unit::new("u", b"body".to_vec()));
    let err = confirmation.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "x");
}

/// Pins that a publisher's `Debug` prints no passthrough value.
#[cfg(feature = "tls")]
#[test]
fn a_publishers_debug_prints_no_rdkafka_value() {
    let mut config = crate::KafkaFeedConfig::new(
        "workers",
        "units",
        "units-retry",
        "units-dead",
        "units-attempts",
    );
    config.statistics_interval = Duration::ZERO;
    let mut store = crate::KafkaStoreConfig::new("127.0.0.1:1");
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "hunter2"),
    ] {
        store.rdkafka.insert(key.to_owned(), value.into());
    }
    let config = Trusted::new(
        config,
        store,
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        &FeedRole::ALL,
    )
    .unwrap();
    let publisher = idle_publisher_over(&config);
    let shown = format!("{publisher:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.contains("units"), "{shown}");
}

/// A store `tls.root_ca` the feed cannot read, missing or holding no
/// certificate, refuses the worker and the publisher as a config error at the
/// key, with core's reason, before either builds a client.
#[cfg(feature = "tls")]
#[test]
fn an_unreadable_root_ca_refuses_the_worker_and_the_publisher() {
    let dir = tempfile::tempdir().unwrap();
    let not_pem = dir.path().join("not.pem");
    std::fs::write(&not_pem, "not a certificate").unwrap();
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let config = crate::KafkaFeedConfig::new(
        "workers",
        "units",
        "units-retry",
        "units-dead",
        "units-attempts",
    );
    for root_ca in [dir.path().join("missing.pem"), not_pem] {
        let mut store = crate::KafkaStoreConfig::new("127.0.0.1:1");
        store
            .rdkafka
            .insert("security.protocol".to_owned(), "ssl".into());
        store.tls.root_ca = Some(root_ca.clone());
        let name = root_ca.file_name().unwrap().to_str().unwrap();
        for err in [
            KafkaFeed::connect(config.clone(), store.clone(), io.handle()).unwrap_err(),
            KafkaFeedPublisher::connect(config.clone(), store, io.handle()).unwrap_err(),
        ] {
            assert_eq!(err.kind(), ConnectErrorKind::Config, "{err}");
            let msg = err.to_string();
            assert!(msg.contains("kafka.tls.root_ca: "), "{msg}");
            assert!(msg.contains(name), "{msg}");
        }
    }
}

/// Pins that the worker and the publisher check the config they are given
/// before they build a client: a retry topic equal to the work topic is
/// refused as a config error, where a connect that skipped the check would
/// reach no broker and end at the bound as unavailable.
#[test]
fn the_worker_and_the_publisher_refuse_a_config_validate_refuses() {
    let config =
        crate::KafkaFeedConfig::new("workers", "units", "units", "units-dead", "units-attempts");
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let bound = Duration::from_secs(1);
    for err in [
        KafkaFeed::connect_with(
            config.clone(),
            crate::KafkaStoreConfig::new("127.0.0.1:1"),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            Scope::All,
            bound,
            SyncClock::system(),
        )
        .unwrap_err(),
        KafkaFeedPublisher::connect_with(
            config,
            crate::KafkaStoreConfig::new("127.0.0.1:1"),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            Scope::All,
            bound,
        )
        .unwrap_err(),
    ] {
        assert_eq!(err.kind(), ConnectErrorKind::Config, "{err}");
        assert_eq!(
            err.to_string(),
            "feed.kafka.retry_topic: must differ from `topic`"
        );
    }
}
