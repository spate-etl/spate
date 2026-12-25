//! Kafka→Kafka end-to-end against a real broker (Docker via
//! testcontainers): source topic → operator chain → **split** → two sink
//! topics, the producer-sink target use case. Run explicitly:
//!
//! ```sh
//! cargo test -p spate-kafka --test sink_kafka_broker -- --ignored
//! ```

mod support;

use rdkafka::message::Message;
use rdkafka::producer::{BaseRecord, Producer};
use spate_core::clock::{Clock as _, SystemClock};
use spate_core::config::PipelineConfig;
use spate_core::deser::{BytesPassthrough, Owned};
use spate_core::error::ErrorPolicy;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::sink::KeyHashRouter;
use spate_kafka::{KafkaSink, KafkaSinkConfig, KafkaSource, KafkaSourceConfig, KafkaStoreConfig};
use spate_test::{HANG, PipelineRun};
use spate_test_support::{KafkaBroker, SingleBroker};
use std::collections::BTreeMap;
use std::time::Duration;
use support::consume;

const IN_TOPIC: &str = "orders";
const A_TOPIC: &str = "orders-a";
const B_TOPIC: &str = "orders-b";
const GROUP: &str = "kafka-to-kafka";
const TOTAL: usize = 100;

const PIPELINE_CONFIG: &str = r#"
pipeline: { name: kafka-to-kafka, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
source: { kafka: {} }
sinks:
  a: { batch: { linger: 100ms }, kafka: {} }
  b: { batch: { linger: 100ms }, kafka: {} }
"#;

fn sink_config(topic: &str) -> KafkaSinkConfig {
    let yaml = format!("topic: {topic}\nstatistics_interval: 0s\n");
    serde_yaml::from_str(&yaml).expect("sink config")
}

/// Produce `payloads` to `topic`, creating it as a side effect (the test
/// image auto-creates topics) so the pipeline's sinks and probes never see
/// a not-yet-created topic.
fn produce(brokers: &str, topic: &str, payloads: &[Vec<u8>]) {
    let producer = spate_test_support::producer(brokers).expect("producer");
    let deadline = SystemClock.now() + HANG;
    for payload in payloads {
        let record = BaseRecord::<[u8], [u8]>::to(topic)
            .payload(payload)
            .partition(0);
        spate_test_support::send(&producer, record, deadline).expect("enqueue");
    }
    producer.flush(Duration::from_secs(30)).expect("flush");
}

/// The first `expect` payloads on `topic`, leaving out the warmup marker.
fn consume_payloads(brokers: &str, topic: &str, expect: usize) -> Vec<Vec<u8>> {
    let group = format!("verify-{topic}");
    consume(brokers, topic, &group, expect, |message| {
        let payload = message.payload().unwrap_or_default();
        (payload != b"warmup").then(|| payload.to_vec())
    })
}

#[test]
#[ignore = "requires Docker"]
fn kafka_to_kafka_split_round_trip() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();

    // Input: alternating `a-<i>` / `b-<i>` payloads. Warmup singles create
    // the output topics up front.
    let inputs: Vec<Vec<u8>> = (0..TOTAL)
        .map(|i| {
            let side = if i % 2 == 0 { "a" } else { "b" };
            format!("{side}-{i}").into_bytes()
        })
        .collect();
    produce(&brokers, IN_TOPIC, &inputs);
    produce(&brokers, A_TOPIC, &[b"warmup".to_vec()]);
    produce(&brokers, B_TOPIC, &[b"warmup".to_vec()]);

    let mut cfg = KafkaSourceConfig::new(IN_TOPIC, GROUP);
    cfg.commit_interval = Duration::from_millis(200);
    cfg.startup_timeout = Duration::from_secs(60);
    cfg.statistics_interval = Duration::ZERO;
    cfg.rdkafka = BTreeMap::from([("auto.offset.reset".to_string(), "earliest".to_string())]);
    let source =
        KafkaSource::new(cfg, KafkaStoreConfig::new(&brokers)).expect("the config validates");
    let sink_a =
        KafkaSink::new(sink_config(A_TOPIC), KafkaStoreConfig::new(&brokers)).expect("sink a");
    let sink_b =
        KafkaSink::new(sink_config(B_TOPIC), KafkaStoreConfig::new(&brokers)).expect("sink b");
    let enc_a = sink_a.encoder(BytesPassthrough);
    let enc_b = sink_b.encoder(BytesPassthrough);

    let runtime = Pipeline::from_config(PipelineConfig::from_str(PIPELINE_CONFIG).expect("config"))
        .expect("builder")
        .add_sink("a", sink_a)
        .expect("add sink a")
        .add_sink("b", sink_b)
        .expect("add sink b")
        .chains(move |ctx| {
            let mut split = chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "main")
                .split(ErrorPolicy::Skip);
            let a = split.add::<Owned<Vec<u8>>, _, _>(enc_a.clone(), KeyHashRouter, ctx.sink("a"));
            let b = split.add::<Owned<Vec<u8>>, _, _>(enc_b.clone(), KeyHashRouter, ctx.sink("b"));
            split
                .route(move |payload: Vec<u8>, out| match payload.first() {
                    Some(b'a') => out.emit(a, payload),
                    Some(b'b') => out.emit(b, payload),
                    _ => {}
                })
                .build()
        })
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)
        .expect("into_runtime");
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    // Every input lands on its side, in partition order.
    let got_a = consume_payloads(&brokers, A_TOPIC, TOTAL / 2);
    let got_b = consume_payloads(&brokers, B_TOPIC, TOTAL / 2);
    let want_a: Vec<Vec<u8>> = inputs.iter().filter(|p| p[0] == b'a').cloned().collect();
    let want_b: Vec<Vec<u8>> = inputs.iter().filter(|p| p[0] == b'b').cloned().collect();
    assert_eq!(got_a, want_a, "topic a receives exactly the a-records");
    assert_eq!(got_b, want_b, "topic b receives exactly the b-records");

    // The source group commits the full input once both destinations have
    // durably written (worst-status ack merge across the split).
    let probe = support::probe(&brokers, GROUP);
    spate_test::wait_for_value(
        HANG,
        "source group committed all",
        || support::committed_once(&probe, IN_TOPIC, 1),
        |read| *read == Ok(vec![rdkafka::Offset::Offset(TOTAL as i64)]),
    )
    .expect("the wait ends on a read");

    shutdown.trigger();
    let report = run
        .wait_exit(HANG)
        .expect("pipeline exits within the drain deadline")
        .expect("run");
    assert_eq!(report.exit_code(), 0, "clean drain: {report:?}");
}
