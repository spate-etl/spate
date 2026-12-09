//! Kafka sink logs emitted from the producer poll thread.

#[path = "support/mock.rs"]
mod mock;
#[path = "support/raw.rs"]
mod raw;
#[path = "support/sink.rs"]
mod sink;

use mock::MockKafka;
use sink::sealed;
use spate_core::deser::BytesPassthrough;
use spate_core::sink::ShardWriter;
use spate_kafka::{KafkaSink, KafkaSinkConfig, KafkaStoreConfig};
use spate_test::LogCapture;
use std::time::Duration;

/// Producer debug lines reach the tracing subscriber after startup.
/// Regression for #651.
#[tokio::test]
async fn producer_debug_logs_reach_tracing() {
    let capture = LogCapture::install_global(tracing::Level::DEBUG);

    let cluster = MockKafka::new();
    cluster
        .create_topic("log-level-sink", 1, 1)
        .expect("create topic");
    let mut cfg = KafkaSinkConfig::new("log-level-sink");
    cfg.statistics_interval = Duration::ZERO;
    cfg.rdkafka.insert("debug".into(), "msg".into());
    let sink = KafkaSink::new(cfg, KafkaStoreConfig::new(cluster.bootstrap_servers()))
        .expect("sink build");

    let batch = sealed(&mut sink.encoder(BytesPassthrough), [b"payload".as_slice()]);
    sink.writer
        .write_batch(&sink.endpoints[0][0], &batch)
        .await
        .expect("write_batch");

    let lines = capture.lines();
    assert!(
        lines.iter().any(|line| {
            line.contains("librdkafka")
                && line.contains("fac=\"PRODUCE\"")
                && line.contains("Produce MessageSet")
        }),
        "no produce debug line: {lines:#?}"
    );
}
