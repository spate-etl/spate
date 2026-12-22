//! A source, a sink and raw clients run against a broker that speaks TLS.

use crate::{drain_lane, sealed};
use rdkafka::ClientConfig;
use rdkafka::client::ClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, ConsumerContext};
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseProducer, Producer as _};
use spate_core::checkpoint::Checkpointer;
use spate_core::deser::BytesPassthrough;
use spate_core::sink::ShardWriter;
use spate_core::source::{Source, SourceCtx, SourceEvent};
use spate_core::tls::TlsSection;
use spate_kafka::{KafkaSink, KafkaSinkConfig, KafkaSource, KafkaSourceConfig, KafkaStoreConfig};
use spate_test::HANG;
use spate_test_support::{Raw as _, raw_config};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The records [`connector_clients`] writes and reads back.
const RECORDS: usize = 10;

/// What `tls_system_client` prints once every check has passed.
pub const SYSTEM_CLIENT_DONE: &str = "every system CA check passed";

/// Runs [`connector_clients`] with the connector's CA default, after creating
/// the topic with a raw client naming `ca_location`.
pub fn system_ca_clients(brokers: &str, ca_location: &str) {
    const TOPIC: &str = "tls-system-ca";
    create_topic(raw(brokers).set("ssl.ca.location", ca_location), TOPIC);
    let tls = BTreeMap::from([("security.protocol".to_string(), "ssl".to_string())]);
    connector_clients(brokers, TOPIC, &tls, &TlsSection::default());
}

/// Runs a sink, its readiness probe and a source over TLS on `topic`, each
/// through a store on `brokers` with `rdkafka` and `tls`.
pub fn connector_clients(
    brokers: &str,
    topic: &str,
    rdkafka: &BTreeMap<String, String>,
    tls: &TlsSection,
) {
    let mut sink_cfg = KafkaSinkConfig::new(topic);
    sink_cfg.statistics_interval = Duration::ZERO;
    let sink = KafkaSink::new(sink_cfg, store(brokers, rdkafka, tls)).expect("sink build");
    let batch = sealed(
        &mut sink.encoder(BytesPassthrough),
        (0..RECORDS).map(|i| format!("tls-{i}")),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(sink.writer.write_batch(&sink.endpoints[0][0], &batch))
        .expect("write_batch over TLS");
    rt.block_on(sink.probe_fn()(spate_core::sink::ProbeRound::unreported()))
        .expect("readiness probe over TLS");

    let mut source = tls_source(brokers, topic, rdkafka, tls);
    let cp = Checkpointer::new();
    source.open(SourceCtx::new(cp.handle())).expect("open");
    let mut lanes = None;
    spate_test::wait_until(HANG, "partition assignment", || {
        if let SourceEvent::LanesAssigned(assigned) = source
            .poll_events(Duration::from_millis(200))
            .expect("poll_events")
        {
            lanes = Some(assigned);
        }
        lanes.is_some()
    });
    let mut lanes = lanes.expect("assigned");
    let rows = drain_lane(&mut source, &mut lanes[0], RECORDS, HANG);
    assert_eq!(rows.len(), RECORDS);
}

/// A source of `topic` from its start, in a group named for the topic, through
/// a store on `brokers` with `rdkafka` and `tls`.
pub fn tls_source(
    brokers: &str,
    topic: &str,
    rdkafka: &BTreeMap<String, String>,
    tls: &TlsSection,
) -> KafkaSource {
    let mut source_cfg = KafkaSourceConfig::new(topic, topic);
    source_cfg.startup_timeout = Duration::from_secs(60);
    source_cfg
        .rdkafka
        .insert("auto.offset.reset".to_string(), "earliest".to_string());
    KafkaSource::new(source_cfg, store(brokers, rdkafka, tls)).expect("the config validates")
}

/// A store on `brokers` with `rdkafka` and `tls`.
fn store(brokers: &str, rdkafka: &BTreeMap<String, String>, tls: &TlsSection) -> KafkaStoreConfig {
    let mut store = KafkaStoreConfig::new(brokers);
    store.rdkafka = rdkafka
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().into()))
        .collect();
    store.tls = tls.clone();
    store
}

/// Create `topic`. The sink never creates a topic, so a producer's metadata
/// read on `cc` does it, under librdkafka's auto-create default.
pub fn create_topic(cc: &ClientConfig, topic: &str) {
    let producer: BaseProducer = cc.build().expect("raw producer");
    spate_test::wait_until(HANG, "the topic exists", || {
        producer
            .client()
            .fetch_metadata(Some(topic), Duration::from_secs(10))
            .is_ok_and(|m| m.topics().iter().all(|t| t.error().is_none()))
    });
}

/// A raw TLS client configuration for `brokers`, with no CA setting.
pub fn raw(brokers: &str) -> ClientConfig {
    let mut cc = raw_config();
    cc.set("bootstrap.servers", brokers)
        .set("security.protocol", "ssl")
        .set("group.id", "tls-raw");
    cc
}

/// Whether a consumer on `cc` verifies the broker's certificate, read from
/// librdkafka's security debug log.
pub fn verifies(cc: &ClientConfig) -> bool {
    let lines = Lines::default();
    let consumer: BaseConsumer<Lines> = cc
        .clone()
        .set("debug", "security")
        .set_log_level(RDKafkaLogLevel::Debug)
        .build_with(lines.clone())
        .expect("raw consumer");
    let mut verified = None;
    spate_test::wait_until(HANG, "a certificate verification outcome", || {
        let _ = consumer.poll(Duration::from_millis(100));
        let lines = lines.0.lock().expect("lines");
        let seen = |text| lines.iter().any(|l| l.contains(text));
        verified = if seen("Broker SSL certificate verified") {
            Some(true)
        } else if seen("certificate verify failed") {
            Some(false)
        } else {
            None
        };
        verified.is_some()
    });
    verified.expect("outcome")
}

/// A client's log and error lines.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<String>>>);

impl ClientContext for Lines {
    fn log(&self, _: RDKafkaLogLevel, facility: &str, message: &str) {
        self.0
            .lock()
            .expect("lines")
            .push(format!("{facility}: {message}"));
    }

    fn error(&self, error: KafkaError, reason: &str) {
        self.0
            .lock()
            .expect("lines")
            .push(format!("{error}: {reason}"));
    }
}

impl ConsumerContext for Lines {}
