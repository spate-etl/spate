use super::*;
use spate_test_support::one_worker_runtime;

/// A publisher on `brokers` with `rdkafka` appended to its passthrough,
/// checking only that the topics exist.
fn connect_publisher(
    brokers: &str,
    rdkafka: &str,
    io: &tokio::runtime::Runtime,
) -> KafkaFeedPublisher {
    KafkaFeedPublisher::connect_with(
        crate::KafkaFeedConfig::from_section(&section_with("publisher", rdkafka)).unwrap(),
        crate::KafkaStoreConfig::new(brokers),
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        io.handle(),
        Scope::Existence,
        CONNECT_BOUND,
    )
    .unwrap()
}

/// The outcome of `confirmation`, waiting for it under the deadline.
fn settled(
    mut confirmation: spate_core::feed::Confirmation,
) -> Result<(), spate_core::feed::FeedError> {
    let mut got = None;
    wait_until(HANG, "the publish settles", || {
        got = confirmation.try_outcome();
        got.is_some()
    });
    got.unwrap()
}

/// Pins that a publish too large for the producer is refused, and that
/// the publisher goes on publishing.
#[test]
fn a_publish_too_large_for_the_producer_is_refused() {
    let cluster = cluster_with(0);
    let io = one_worker_runtime();
    let publisher = connect_publisher(
        &cluster.bootstrap_servers(),
        "    message.max.bytes: \"1000\"\n",
        &io,
    );
    let err = settled(publisher.publish(Unit::new("big", vec![b'x'; 2000]))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Refused, "{}", err.reason());
    settled(publisher.publish(Unit::new("small", b"body".to_vec()))).unwrap();
}

/// Pins that a publish the cluster refuses as unauthorized stops the
/// publisher, and a later publish fails Fatal without reaching the work
/// topic.
#[test]
fn a_fatal_publish_latches_the_publisher() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let io = one_worker_runtime();
    let publisher = connect_publisher(&brokers, "", &io);
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
    );
    let err = settled(publisher.publish(Unit::new("a", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    let err = settled(publisher.publish(Unit::new("b", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    let reader = spate_test_support::consumer(&brokers, &[]).unwrap();
    assert_eq!(
        spate_test_support::high_watermark(&reader, "units", 0, HANG),
        Ok(0)
    );
}

/// Pins that dropping a publisher with a publish in flight settles that
/// publish as retryable, within the deadline.
#[test]
fn dropping_a_publisher_with_a_publish_in_flight_settles_it() {
    let cluster = cluster_with(0);
    let io = one_worker_runtime();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 100],
    );
    let mut confirmation = publisher.publish(Unit::new("a", b"body".to_vec()));
    assert!(
        confirmation.try_outcome().is_none(),
        "settled before the drop"
    );
    assert!(
        returns_within(HANG, move || drop(publisher)),
        "the drop did not return"
    );
    let err = confirmation.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable, "{}", err.reason());
}

/// Pins that a publisher whose idempotent producer id the cluster
/// refuses stops with the cause, and a later publish names it.
#[test]
fn a_publisher_without_write_is_fatal_with_its_cause() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED],
    );
    let io = one_worker_runtime();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    wait_until(HANG, "the publisher latches", || publisher.core().latched());
    let err = settled(publisher.publish(Unit::new("b", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert!(
        err.reason().contains("Cluster authorization failed"),
        "{}",
        err.reason()
    );
}

/// The error a publish gets once `publisher` latched on its producer's
/// fatal error.
fn latched_reason(publisher: &KafkaFeedPublisher) -> spate_core::feed::FeedError {
    wait_until(HANG, "the publisher latches", || publisher.core().latched());
    let err = settled(publisher.publish(Unit::new("later", b"body".to_vec()))).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    err
}

/// Pins that a retried batch the cluster answers with
/// `UNKNOWN_PRODUCER_ID`, which librdkafka makes fatal for an idempotent
/// producer, stops the publisher with the cause.
#[test]
fn a_fatal_unknown_producer_id_latches_the_publisher_with_its_cause() {
    let cluster = cluster_with(0);
    let io = one_worker_runtime();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    settled(publisher.publish(Unit::new("warm", b"body".to_vec()))).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_PRODUCER_ID,
        ],
    );
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    let err = latched_reason(&publisher);
    assert!(
        err.reason().contains("the feed's producer stopped"),
        "{}",
        err.reason()
    );
}

/// Pins that a producer id request answered `INVALID_PRODUCER_EPOCH`,
/// which librdkafka raises as a fatal error under `Fenced`, stops the
/// publisher with the cause.
#[test]
fn a_fenced_producer_id_latches_the_publisher_with_its_cause() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH],
    );
    let io = one_worker_runtime();
    let publisher = connect_publisher(&cluster.bootstrap_servers(), "", &io);
    let first = settled(publisher.publish(Unit::new("a", b"body".to_vec())));
    assert!(first.is_err(), "{first:?}");
    let err = latched_reason(&publisher);
    assert!(
        err.reason().contains("the feed's producer stopped"),
        "{}",
        err.reason()
    );
}

/// A feed fenced on its join leaves nothing holding its core once the
/// drop returns, while its consumer's close goes on in the background:
/// the driver drops its producer clone ahead of the consumer, so the
/// feed's producer ends with the feed. Regression for #1697.
#[test]
fn a_fenced_feed_releases_its_core_on_drop() {
    let cluster = cluster_with(0);
    cluster.request_errors(
        RDKafkaApiKey::JoinGroup,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID],
    );
    let io = one_worker_runtime();
    let feed = connect(&cluster.bootstrap_servers(), "fenced-core", &io);
    wait_until(HANG, "the feed latches", || feed.core.latched());
    let core = Arc::downgrade(&feed.core);
    drop(feed);
    wait_until(HANG, "nothing holds the core", || core.strong_count() == 0);
}

/// Pins the publisher's start line: its own message, the work topic and
/// the two values its checks read of it, and no group.
#[test]
fn a_publisher_logs_its_own_start_line() {
    let cluster = cluster_with(0);
    let io = one_worker_runtime();
    let mut publisher = None;
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        publisher = Some(connect_publisher(&cluster.bootstrap_servers(), "", &io));
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("the Kafka feed's publisher started")
                && l.contains("topic=units")
                && l.contains("cleanup_policy=unreported")
                && l.contains("timestamp_type=unreported")),
        "{lines:#?}"
    );
    assert!(
        !lines
            .iter()
            .any(|l| l.contains("the Kafka feed started") || l.contains("group_id")),
        "{lines:#?}"
    );
}
