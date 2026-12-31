use super::super::consumer_snapshot;
use super::*;

/// Pins when the feed releases its per-partition statistics: a
/// revocation keeps every series, the next assignment zeroes the
/// partitions it dropped and keeps the rest, and a rebalance error zeroes
/// every one.
#[test]
fn per_partition_statistics_are_released_by_the_next_assignment() {
    use crate::testutil::meter::runtime_meter;
    use spate_core::feed::FeedMetricsCtx;
    use spate_core::metrics::MetricRole;
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stats-release");
    let mut config = Trusted::from_section(&section(&group), &brokers).unwrap();
    config.statistics_interval = Duration::from_secs(5);
    let (core, _producer, mut d) = crate::feed::parts(&config, TWO, SyncClock::system()).unwrap();
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let assigned = d.consumer.assignment().unwrap();
    let mut work_only = TopicPartitionList::new();
    work_only.add_partition("units", 0);
    let intents = |d: &Driver, intent: Intent| {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    };
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let prom = recorder.handle();
    let stopped = |topic: &str| {
        spate_test::metric_value(
            &prom.render(),
            "spate_kafka_feed_partition_not_fetching",
            &[("topic", topic), ("partition", "0")],
        )
    };
    ::metrics::with_local_recorder(&recorder, || {
        let meter = runtime_meter(MetricRole::Feed, group.clone(), "feed");
        core.attach_metrics(FeedMetricsCtx::new(Some(meter)).with_partition_detail(true));
        let owned: Vec<Tp> = owned_tps(&core).into_iter().collect();
        core.publish_consumer_stats(&consumer_snapshot(6), &owned);
    });
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(1.0))
    );

    intents(&d, Intent::Revoke(assigned));
    d.serve_intents();
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(1.0)),
        "a revocation releases nothing"
    );
    intents(&d, Intent::Assign(work_only));
    d.serve_intents();
    assert_eq!(
        (stopped("units"), stopped("units-retry")),
        (Some(1.0), Some(0.0)),
        "the assignment releases what it dropped"
    );
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.serve_intents();
    assert_eq!(
        stopped("units"),
        Some(0.0),
        "a rebalance error releases all"
    );
}

/// Pins that the consumer loop's drain names the partitions the feed
/// holds, so each renders its own per-partition series.
#[test]
fn the_consumer_drain_publishes_the_partitions_it_holds() {
    use crate::testutil::meter::runtime_meter;
    use spate_core::feed::FeedMetricsCtx;
    use spate_core::metrics::MetricRole;
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stats-drain");
    let mut config = Trusted::from_section(&section(&group), &brokers).unwrap();
    // Long enough that librdkafka's own snapshot never replaces the one
    // the test places.
    config.statistics_interval = Duration::from_secs(3600);
    let (core, _producer, mut d) = crate::feed::parts(&config, TWO, SyncClock::system()).unwrap();
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let prom = recorder.handle();
    ::metrics::with_local_recorder(&recorder, || {
        let meter = runtime_meter(MetricRole::Feed, group.clone(), "feed");
        core.attach_metrics(FeedMetricsCtx::new(Some(meter)).with_partition_detail(true));
        *d.consumer.context().stats.lock().unwrap() = Some(Box::new(consumer_snapshot(6)));
        d.publish_stats();
    });
    let rendered = prom.render();
    for topic in ["units", "units-retry"] {
        assert_eq!(
            spate_test::metric_value(
                &rendered,
                "spate_kafka_feed_partition_not_fetching",
                &[("topic", topic), ("partition", "0")],
            ),
            Some(1.0),
            "{topic}"
        );
    }
}
