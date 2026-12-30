//! Kafka sink configuration: typed fields, a validated raw librdkafka
//! passthrough, and the assembled [`KafkaSink`] bundle.
//!
//! ```yaml
//! stores:
//!   cluster:
//!     kafka:
//!       brokers: ${KAFKA_BROKERS:-localhost:9092}
//! sink:
//!   store: cluster
//!   kafka:
//!     topic: orders-enriched
//!     delivery_timeout: 30s
//!     max_message_bytes: 1MB
//!     compression: lz4
//!     rdkafka:
//!       linger.ms: "20"
//! ```
//!
//! The sink builds exactly **one** producer per instance, because librdkafka
//! already routes and batches per broker internally. The framework's `shards`
//! are worker-side parallelism over clones of that producer, one replica per
//! shard, so replica rotation is a no-op while the circuit breaker still
//! provides quarantine, backpressure, and the `spate_sink_shard_healthy`
//! signal.
//!
//! `acks=all` and `enable.idempotence=true`
//! are forced (and denied in the passthrough), because the framework
//! treats a confirmed delivery report as a durable write and commits
//! source offsets past it. Weaker settings would silently turn
//! at-least-once into at-most-once.

use crate::KafkaStoreConfig;
use crate::client::{
    Base, COMPONENT_TYPE, Keys, Passthrough, Role, canonical, check_message_timeout,
    check_topic_name,
};
use crate::sink::context::{LeaderCheck, SinkContext, SinkHooks, StuckSlot};
use crate::sink::encoder::{KafkaEncoder, KafkaFormatEncoder, MessageEncoder};
use crate::sink::writer::{DELIVERY_GRACE, KafkaEndpoint, KafkaWriter};
use bytesize::ByteSize;
use rdkafka::producer::ThreadedProducer;
use serde::Deserialize;
use spate_core::clock::SyncClock;
use spate_core::clock::tokio::{SharedClock as IoSharedClock, SystemClock as IoSystemClock};
use spate_core::config::{ComponentConfig, ConfigError, SectionPath, redact};
use spate_core::deser::RecFamily;
use spate_core::error::SinkError;
use spate_core::sink::{
    PayloadEncoder, SinkBundle, SinkCheckFn, SinkParts, SinkPoolConfig, SinkProbeFn,
    shared_endpoint_probe,
};
use spate_core::tls::TlsSection;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The sink's producer, or its probe, and the properties both own beyond the
/// base in [`crate::client`]. Setting one through the passthrough is rejected
/// at load time with the reason given here; overriding it would break the
/// durable-ack contract, the delivery-report countdown, or a typed field's
/// ownership.
pub(crate) struct Producer<'a> {
    pub(crate) config: &'a KafkaSinkConfig,
    /// The readiness probe's producer, which reports no statistics: only the
    /// main producer's context translates them.
    pub(crate) probe: bool,
}

impl Role for Producer<'_> {
    fn name(&self) -> &'static str {
        if self.probe { "probe" } else { "producer" }
    }

    fn statistics(&self) -> bool {
        !self.probe
    }

    fn declare(&self, keys: &mut Keys<'_>) {
        let cfg = self.config;
        if let Some(compression) = cfg.compression {
            keys.set("compression.codec", compression.codec());
        }
        // The durable-ack contract (see the module docs).
        keys.own(
            "enable.idempotence",
            "true",
            "forced on: librdkafka's internal retries must not reorder or \
             duplicate within a session, and disabling it silently weakens the \
             delivery guarantees this sink documents",
        );
        keys.own(
            "acks",
            "all",
            "forced to `all`: the framework commits source offsets once a \
             delivery report confirms, so a report under weaker acks would \
             turn at-least-once into at-most-once",
        );
        keys.own_if(
            true,
            "message.timeout.ms",
            || cfg.delivery_timeout.as_millis().to_string(),
            "owned by the typed `delivery_timeout` field, which also bounds how \
             long a batch write awaits its delivery reports",
        );
        keys.own_if(
            true,
            "message.max.bytes",
            || cfg.max_message_bytes.as_u64().to_string(),
            "owned by the typed `max_message_bytes` field, which keeps the \
             client-side limit aligned with the sink's encode-time guard",
        );
        keys.forbid(
            "transactional.id",
            "transactions/exactly-once are not supported; the sink's ack model \
             is per-batch delivery confirmation, not a two-phase commit",
        );
        keys.forbid(
            "delivery.report.only.error",
            "the sink counts every delivery report to acknowledge a batch; \
             suppressing success reports would hang every write",
        );
        keys.forbid(
            "enable.gapless.guarantee",
            "raises librdkafka fatal errors on any gap, conflicting with the \
             framework's retry-and-replay model",
        );
    }
}

/// librdkafka's default `reconnect.backoff.max.ms`.
const DEFAULT_RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(10);

/// How long librdkafka suppresses an error identical to the last one.
const REPEATED_ERROR_INTERVAL: Duration = Duration::from_secs(30);

fn default_shards() -> usize {
    1
}

fn default_delivery_timeout() -> Duration {
    Duration::from_secs(30)
}

/// The message size limit of a sink that sets none.
pub(crate) fn default_max_message_bytes() -> ByteSize {
    // librdkafka's own default for `message.max.bytes`, 1,000,000 bytes.
    ByteSize::mb(1)
}

fn default_statistics_interval() -> Duration {
    Duration::from_secs(5)
}

/// Producer compression codec, applied as librdkafka's
/// `compression.codec`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KafkaCompression {
    /// No compression.
    None,
    /// Gzip (zlib).
    Gzip,
    /// Snappy.
    Snappy,
    /// LZ4.
    Lz4,
    /// Zstandard.
    Zstd,
}

impl KafkaCompression {
    fn codec(self) -> &'static str {
        match self {
            KafkaCompression::None => "none",
            KafkaCompression::Gzip => "gzip",
            KafkaCompression::Snappy => "snappy",
            KafkaCompression::Lz4 => "lz4",
            KafkaCompression::Zstd => "zstd",
        }
    }
}

/// Configuration of a Kafka sink, deserialized from the pipeline's opaque
/// `sink: { kafka: ... }` section.
///
/// Construct with [`KafkaSinkConfig::new`] and set the optional fields. The
/// struct is `#[non_exhaustive]` so new knobs can be added without breaking
/// callers.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaSinkConfig {
    /// The topic to write to.
    pub topic: String,
    /// The number of sink workers, at least 1. Keep it at 1, because all workers
    /// share one producer, and more workers make the sink slower.
    #[serde(default = "default_shards")]
    pub shards: usize,
    /// How long the sink waits for the brokers to confirm a message. The batch
    /// then fails, and the sink writes it again. The value must be at least `1ms`
    /// and longer than `linger.ms`.
    #[serde(with = "humantime_serde", default = "default_delivery_timeout")]
    pub delivery_timeout: Duration,
    /// The largest message to write, with its key and headers. The sink does not
    /// write a larger record. See
    /// [Large records](https://spate.kainth.dev/docs/user/connectors/sinks/kafka#large-records).
    #[serde(default = "default_max_message_bytes")]
    pub max_message_bytes: ByteSize,
    /// How long the client can write to a partition through a broker that is not
    /// its leader before the pipeline fails. `0s` turns off the check.
    #[serde(
        with = "humantime_serde",
        default = "crate::config::default_misplaced_partition_timeout"
    )]
    pub misplaced_partition_timeout: Duration,
    /// The time between metric updates, from `1ms` to `24h`. `0s` turns off the
    /// `spate_kafka_sink_*` metrics and the `misplaced_partition_timeout` check.
    #[serde(with = "humantime_serde", default = "default_statistics_interval")]
    pub statistics_interval: Duration,
    /// The compression of the messages.
    #[serde(default)]
    pub compression: Option<KafkaCompression>,
    /// Client properties for this sink. See
    /// [Client properties](https://spate.kainth.dev/docs/user/connectors/sinks/kafka#client-properties).
    #[serde(default)]
    pub rdkafka: BTreeMap<String, String>,
    /// The store's `rdkafka` with this one merged over it, which `resolve`
    /// sets. `None` before.
    #[serde(skip)]
    passthrough: Option<Passthrough>,
}

// Hand-written: the `rdkafka` map carries credentials. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for KafkaSinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let KafkaSinkConfig {
            topic,
            shards,
            delivery_timeout,
            max_message_bytes,
            misplaced_partition_timeout,
            statistics_interval,
            compression,
            rdkafka,
            // The store's map and `rdkafka` again, which `Debug` shows above
            // and on the store.
            passthrough: _,
        } = self;
        f.debug_struct("KafkaSinkConfig")
            .field("topic", topic)
            .field("shards", shards)
            .field("delivery_timeout", delivery_timeout)
            .field("max_message_bytes", max_message_bytes)
            .field("misplaced_partition_timeout", misplaced_partition_timeout)
            .field("statistics_interval", statistics_interval)
            .field("compression", compression)
            .field("rdkafka", &redact::map(rdkafka.keys()))
            .finish()
    }
}

impl KafkaSinkConfig {
    /// A config for `topic`. Every other field starts at its YAML default.
    /// The brokers come from the [`KafkaStoreConfig`] the sink is built with.
    #[must_use]
    pub fn new(topic: impl Into<String>) -> KafkaSinkConfig {
        KafkaSinkConfig {
            topic: topic.into(),
            shards: default_shards(),
            delivery_timeout: default_delivery_timeout(),
            max_message_bytes: default_max_message_bytes(),
            misplaced_partition_timeout: crate::config::default_misplaced_partition_timeout(),
            statistics_interval: default_statistics_interval(),
            compression: None,
            rdkafka: BTreeMap::new(),
            passthrough: None,
        }
    }

    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `kafka`, when it does not deserialize into this type, or when
    /// [`validate`](Self::validate) refuses it. Every error
    /// starts at the section's [`path`](ComponentConfig::path), such as
    /// `sinks.eu.kafka` for a `sinks:` entry named `eu`, or `kafka` for a
    /// section built with [`ComponentConfig::new`] and never placed in a
    /// pipeline config.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: KafkaSinkConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        cfg.validate_at(&section.path())?;
        Ok(cfg)
    }

    /// Cross-field validation, including the passthrough denylist. The rules
    /// that read the store's `rdkafka` too run when the sink is built with
    /// its store.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first setting it refuses, starting
    /// at `sink.kafka`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_at(&SectionPath::sink(COMPONENT_TYPE))
    }

    /// [`validate`](Self::validate), with each error starting at `at`.
    fn validate_at(&self, at: &SectionPath) -> Result<(), ConfigError> {
        if self.topic.trim().is_empty() {
            return Err(at.invalid("topic", "must not be empty"));
        }
        if let Err(why) = check_topic_name(&self.topic) {
            return Err(at.invalid("topic", why));
        }
        if self.shards == 0 {
            return Err(at.invalid("shards", "must be at least 1"));
        }
        if let Err(why) = check_message_timeout(self.delivery_timeout) {
            return Err(at.invalid("delivery_timeout", why));
        }
        // librdkafka's accepted range for `message.max.bytes`.
        let mmb = self.max_message_bytes.as_u64();
        if !(1_000..=1_000_000_000).contains(&mmb) {
            return Err(at.invalid(
                "max_message_bytes",
                format!(
                    "must be in [1000, 1000000000] (librdkafka's `message.max.bytes` \
                     range), got {mmb}"
                ),
            ));
        }
        let own = crate::client::passthrough(&self.rdkafka);
        if let Err(why) = self
            .base_over(Cow::Borrowed(&own), false)
            .check_statistics_interval()
        {
            return Err(at.invalid("statistics_interval", why));
        }
        crate::security::refuse_connection_keys(&self.rdkafka, at)?;
        crate::security::check_tls_feature(&own, &TlsSection::default(), at)?;
        self.check_passthrough(&own, at, false)
    }

    /// The rules that read one passthrough map: `map`, at `map_at`, which is
    /// the section's path for this config's own map or the store's position
    /// for the store's. `root_ca` is whether the store sets `tls.root_ca`.
    /// Run over both maps once they are known not to share a property, the
    /// rules hold for the two maps read as one.
    fn check_passthrough(
        &self,
        map: &Passthrough,
        map_at: &SectionPath,
        root_ca: bool,
    ) -> Result<(), ConfigError> {
        let roles = [
            &Producer {
                config: self,
                probe: false,
            } as &dyn Role,
            &Producer {
                config: self,
                probe: true,
            },
        ];
        if let Err(refusal) = self.base_over(Cow::Borrowed(map), root_ca).denied(&roles) {
            return Err(map_at.error(refusal.to_string()));
        }
        if self.compression.is_some() {
            for key in map.keys() {
                if canonical(key) == "compression.codec" {
                    return Err(map_at.invalid(
                        &format!("rdkafka.\"{key}\""),
                        "conflicts with the typed `compression` field; set one, not both",
                    ));
                }
            }
        }
        Ok(())
    }

    /// This config with the passthrough its producers read, `store`'s
    /// `rdkafka` with this config's merged over it, once the rules that read
    /// both maps pass. `store_at` is the store's position and `at` the
    /// section's.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first rule that refuses the store's
    /// `rdkafka` beside this config, or a property both maps set.
    fn resolve(
        mut self,
        store: &KafkaStoreConfig,
        store_at: &SectionPath,
        at: &SectionPath,
    ) -> Result<KafkaSinkConfig, ConfigError> {
        self.check_passthrough(&store.rdkafka, store_at, store.tls.root_ca.is_some())?;
        self.passthrough = Some(crate::client::merge_passthrough(
            &store.rdkafka,
            store_at,
            &self.rdkafka,
            at,
        )?);
        Ok(self)
    }

    /// How long a rejection by a broker makes a timed-out delivery fatal:
    /// `delivery_timeout`, the write's grace, 30s, and the passthrough's
    /// `reconnect.backoff.max.ms` (librdkafka's 10s when unset or not a
    /// number).
    ///
    /// librdkafka repeats an identical error once 30s have passed since the
    /// last, on the next failed attempt, and retries a broker within
    /// `reconnect.backoff.max.ms`.
    pub(crate) fn rejection_window(&self) -> Duration {
        let reconnect_backoff_max = self
            .property("reconnect.backoff.max.ms")
            .and_then(|ms| ms.trim().parse().ok())
            .map_or(DEFAULT_RECONNECT_BACKOFF_MAX, Duration::from_millis);
        self.delivery_timeout + DELIVERY_GRACE + REPEATED_ERROR_INTERVAL + reconnect_backoff_max
    }

    /// The value of property `key`: from the merged passthrough once
    /// resolved, and from `rdkafka` before.
    fn property(&self, key: &str) -> Option<&str> {
        crate::client::find_property(self.passthrough.as_ref(), &self.rdkafka, |k| k == key)
            .map(|(_, value)| value)
    }

    /// What the sink's producers share with every Kafka client, over
    /// `store`. Its passthrough holds both maps once the config is resolved,
    /// and `rdkafka` alone before.
    pub(crate) fn base<'a>(&'a self, store: &'a KafkaStoreConfig, openssl_env: bool) -> Base<'a> {
        let rdkafka = crate::client::passthrough_or(self.passthrough.as_ref(), &self.rdkafka);
        Base {
            brokers: &store.brokers,
            openssl_env,
            ..self.base_over(rdkafka, store.tls.root_ca.is_some())
        }
    }

    /// The base over one passthrough map, with no brokers, for the checks.
    fn base_over<'a>(&'a self, rdkafka: Cow<'a, Passthrough>, root_ca: bool) -> Base<'a> {
        Base {
            section: "sink.kafka",
            brokers: "",
            rdkafka,
            statistics_interval: self.statistics_interval,
            openssl_env: false,
            root_ca,
            ca_pem: None,
        }
    }

    /// The main producer's librdkafka configuration.
    #[cfg(test)]
    pub(crate) fn client_config(&self, store: &KafkaStoreConfig) -> rdkafka::ClientConfig {
        self.base(store, false).config(&Producer {
            config: self,
            probe: false,
        })
    }

    /// The probe producer's librdkafka configuration.
    #[cfg(test)]
    fn probe_client_config(&self, store: &KafkaStoreConfig) -> rdkafka::ClientConfig {
        self.base(store, false).config(&Producer {
            config: self,
            probe: true,
        })
    }
}

/// Everything the framework needs to run this sink. Build with
/// [`from_component_config`](Self::from_component_config) or
/// [`new`](Self::new); terminate a chain with the encoder from
/// [`encoder`](Self::encoder) or [`encoder_with`](Self::encoder_with), each of
/// which bakes the configured message-size guard in.
#[derive(Debug)]
pub struct KafkaSink {
    /// The `ShardWriter` implementation.
    pub writer: KafkaWriter,
    /// Per-shard endpoints, one replica each, cloned from the single
    /// shared producer.
    pub endpoints: Vec<Vec<KafkaEndpoint>>,
    /// A probe-only producer (no statistics), independent of the write
    /// path. Every shard writes through the one producer, so one probe
    /// answers for them all.
    probe_endpoint: KafkaEndpoint,
    /// The verdict of the main producer's check for a partition stuck off its
    /// leader. `None` while the check is off.
    stuck: Option<StuckSlot>,
    /// The configured encode-time size guard.
    max_message_bytes: usize,
}

impl KafkaSink {
    /// A keyless encoder whose message payloads `payload` writes, in any
    /// format, with this sink's `max_message_bytes` guard baked in.
    /// [`BytesPassthrough`](spate_core::deser::BytesPassthrough) passes
    /// owned byte records through, and `spate_json::JsonFormat::encoder`
    /// writes each record as JSON. For a key, pass a [`KafkaFormatEncoder`]
    /// with a key function to [`encoder_with`](Self::encoder_with).
    #[must_use]
    pub fn encoder<F, P>(&self, payload: P) -> KafkaEncoder<F, KafkaFormatEncoder<F, P>>
    where
        F: RecFamily,
        P: PayloadEncoder<F> + Clone + 'static,
    {
        self.encoder_with(KafkaFormatEncoder::new(payload))
    }

    /// Wrap any [`MessageEncoder`] with this sink's `max_message_bytes` guard:
    /// a keyed [`KafkaFormatEncoder`], or a custom encoder that sets headers or
    /// tombstones.
    #[must_use]
    pub fn encoder_with<F: RecFamily, M: MessageEncoder<F>>(&self, inner: M) -> KafkaEncoder<F, M> {
        KafkaEncoder::new(inner).with_max_message_bytes(self.max_message_bytes)
    }

    /// A readiness probe over the sink's probe-only producer (topic
    /// metadata fetch, so unknown topics fail fast). A round fetches once
    /// and answers for each shard it asks. This is the probe
    /// [`SinkBundle::into_parts`] attaches.
    pub fn probe_fn(&self) -> SinkProbeFn {
        shared_endpoint_probe(
            self.writer.clone(),
            self.probe_endpoint.clone(),
            self.probe_endpoint.label().to_owned(),
            self.endpoints.len(),
        )
    }
}

/// Each endpoint's label, `[shard][replica]`: what names it in metrics and in
/// a failed probe.
fn labels(endpoints: &[Vec<KafkaEndpoint>]) -> Vec<Vec<String>> {
    endpoints
        .iter()
        .map(|shard| shard.iter().map(|e| e.label().to_string()).collect())
        .collect()
}

/// The sink check over `stuck`, which fails the run while it holds a reason.
/// It keeps the slot and no producer, so it does not delay the producer's
/// teardown.
fn check_fn(stuck: StuckSlot) -> SinkCheckFn {
    Box::new(move || {
        let reason = stuck.lock().expect("stuck slot lock").clone();
        Box::pin(async move { reason.map_or(Ok(()), |reason| Err(SinkError::fatal(reason))) })
    })
}

impl SinkBundle for KafkaSink {
    type Writer = KafkaWriter;

    fn into_parts(self) -> SinkParts<KafkaWriter> {
        let probe = self.probe_fn();
        let replica_labels = labels(&self.endpoints);
        let parts = SinkParts::new(
            COMPONENT_TYPE,
            self.writer,
            self.endpoints,
            SinkPoolConfig::default(),
        )
        .with_replica_labels(replica_labels)
        .with_probe(probe);
        match self.stuck {
            Some(stuck) => parts.with_check(check_fn(stuck)),
            None => parts,
        }
    }
}

impl KafkaSink {
    /// Build a sink from a config made in code.
    ///
    /// Creates the producer eagerly: librdkafka validates property values and
    /// idempotence compatibility (`max.in.flight` ≤ 5, `retries` > 0) at
    /// creation, so a passthrough that conflicts with the forced durability
    /// settings fails at startup here rather than on the first batch.
    ///
    /// With the store's `tls.root_ca` set, it first reads the system trust
    /// store and the file, on the calling thread.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_kafka::{KafkaSink, KafkaSinkConfig, KafkaStoreConfig};
    ///
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let sink = KafkaSink::new(
    ///     KafkaSinkConfig::new("orders"),
    ///     KafkaStoreConfig::new("localhost:9092"),
    /// )?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`], starting at `sink.kafka`, when `cfg` breaks a
    /// configuration rule, and at `kafka` when `store` does. Also when a rule
    /// refuses the store's `rdkafka` beside `cfg`, such as a property the
    /// producers own, when both maps set one property, when `tls.root_ca`
    /// cannot be read or holds no certificate, or when librdkafka refuses to
    /// create the producer or the probe producer.
    pub fn new(cfg: KafkaSinkConfig, store: KafkaStoreConfig) -> Result<KafkaSink, ConfigError> {
        store.validate()?;
        construct(
            cfg,
            &SectionPath::sink(COMPONENT_TYPE),
            store,
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            SyncClock::system(),
            Arc::new(IoSystemClock),
        )
    }

    /// Build a sink from the opaque `sink: { kafka: ... }` component section
    /// and the `kafka` store it names with `store:`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::config::ComponentConfig;
    /// use spate_kafka::KafkaSink;
    ///
    /// # fn run(section: &ComponentConfig) -> Result<(), Box<dyn std::error::Error>> {
    /// let sink = KafkaSink::from_component_config(section)?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`KafkaSinkConfig::from_component_config`] and
    /// [`KafkaStoreConfig::from_component_config`], and otherwise as
    /// [`new`](Self::new). [`ConfigError::Component`] at the section's
    /// `store` key when it names no store, or names one that is not a
    /// `kafka` store or has not been attached, as
    /// [`ComponentConfig::store_of`] gives them. Every error starts at the
    /// section's [`path`](ComponentConfig::path) or the store's.
    pub fn from_component_config(section: &ComponentConfig) -> Result<KafkaSink, ConfigError> {
        let cfg = KafkaSinkConfig::from_component_config(section)?;
        let store = section.store_of(COMPONENT_TYPE)?;
        construct(
            cfg,
            &section.path(),
            KafkaStoreConfig::from_component_config(store)?,
            &store.path(),
            SyncClock::system(),
            Arc::new(IoSystemClock),
        )
    }

    /// [`new`](Self::new) with the clocks the sink reads: `clock` stamps and
    /// ages a broker's rejection, and `io_clock` runs the writer's send and
    /// report deadlines. A constructor, because the producer takes `clock`
    /// when it is created.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn new_on_clocks(
        cfg: KafkaSinkConfig,
        store: KafkaStoreConfig,
        clock: spate_core::clock::SharedClock,
        io_clock: IoSharedClock,
    ) -> Result<KafkaSink, ConfigError> {
        store.validate()?;
        construct(
            cfg,
            &SectionPath::sink(COMPONENT_TYPE),
            store,
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            SyncClock::new(clock),
            io_clock,
        )
    }
}

/// The sink over `cfg`, at `at`, and `store`, already validated, at
/// `store_at`.
fn construct(
    cfg: KafkaSinkConfig,
    at: &SectionPath,
    store: KafkaStoreConfig,
    store_at: &SectionPath,
    clock: SyncClock,
    io_clock: IoSharedClock,
) -> Result<KafkaSink, ConfigError> {
    cfg.validate_at(at)?;
    let cfg = cfg.resolve(&store, store_at, at)?;
    crate::security::warn_sasl_plaintext(&store.rdkafka, store_at);
    crate::misplaced::warn_when_off(
        "the sink",
        &cfg.topic,
        cfg.statistics_interval,
        cfg.misplaced_partition_timeout,
    );

    // The statistics slot connects the writer (whose `attach_metrics`
    // fills it) to the main producer's context (whose `stats` callback
    // publishes through it).
    let stats_slot = Arc::new(Mutex::new(None));
    let checked = !cfg.statistics_interval.is_zero() && !cfg.misplaced_partition_timeout.is_zero();
    let stuck = checked.then(StuckSlot::default);
    let leaders = stuck
        .clone()
        .map(|stuck| LeaderCheck::new(cfg.topic.clone(), cfg.misplaced_partition_timeout, stuck));
    let ca_pem = crate::security::ca_bundle(&store.tls)
        .map_err(|why| store_at.invalid("tls.root_ca", why))?;
    let base = cfg
        .base(&store, crate::security::openssl_env_overrides())
        .trusting(ca_pem.as_deref());
    let producer: ThreadedProducer<SinkContext> = base
        .create(
            &Producer {
                config: &cfg,
                probe: false,
            },
            SinkHooks::new(Arc::clone(&stats_slot), leaders, clock.clone()),
        )
        .map_err(|reason| at.error(format!("producer creation failed: {reason}")))?;
    let label = format!("{}/{}", store.brokers, cfg.topic);
    let endpoint = KafkaEndpoint::new(producer, label.clone());
    let endpoints: Vec<Vec<KafkaEndpoint>> =
        (0..cfg.shards).map(|_| vec![endpoint.clone()]).collect();

    let probe_producer: ThreadedProducer<SinkContext> = base
        .create(
            &Producer {
                config: &cfg,
                probe: true,
            },
            SinkHooks::detached(clock),
        )
        .map_err(|reason| at.error(format!("probe producer creation failed: {reason}")))?;
    let probe_endpoint = KafkaEndpoint::new(probe_producer, label);

    let rejection_window = cfg.rejection_window();

    Ok(KafkaSink {
        writer: KafkaWriter::new(
            rejection_window,
            cfg.topic,
            cfg.delivery_timeout,
            stats_slot,
            !cfg.statistics_interval.is_zero(),
            io_clock,
        ),
        endpoints,
        probe_endpoint,
        stuck,
        max_message_bytes: cfg.max_message_bytes.as_u64() as usize,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::raw::Raw as _;

    fn section(body: &str) -> ComponentConfig {
        spate_test::component_config("kafka", body)
    }

    fn minimal() -> String {
        "  topic: orders\n".to_string()
    }

    fn store() -> KafkaStoreConfig {
        KafkaStoreConfig::new("localhost:9092")
    }

    /// [`store`] with the passthrough `rdkafka`, lines indented four spaces.
    fn store_with(rdkafka: &str) -> KafkaStoreConfig {
        serde_yaml::from_str(&format!("brokers: localhost:9092\nrdkafka:\n{rdkafka}"))
            .expect("store")
    }

    /// `cfg` resolved over `store`, as a built sink holds it.
    fn resolved(cfg: KafkaSinkConfig, store: &KafkaStoreConfig) -> KafkaSinkConfig {
        cfg.resolve(
            store,
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            &SectionPath::sink(COMPONENT_TYPE),
        )
        .expect("resolves")
    }

    fn parse(body: &str) -> Result<KafkaSinkConfig, ConfigError> {
        let cfg: KafkaSinkConfig = section(body).deserialize_into()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// The text of a refusal, which must be a [`ConfigError::Component`].
    fn refusal(result: Result<(), ConfigError>) -> String {
        match result {
            Err(err @ ConfigError::Component { .. }) => err.to_string(),
            other => panic!("expected a Component refusal, got {other:?}"),
        }
    }

    /// The `eu` entry of a `sinks:` map holding `body` under `kafka:`, over
    /// a `cluster` store for `localhost:9092`.
    fn sinks_entry(body: &str) -> spate_core::config::PipelineConfig {
        sinks_entry_over("brokers: localhost:9092\n", body)
    }

    /// [`sinks_entry`] over a `cluster` store holding `store` under `kafka:`.
    fn sinks_entry_over(store: &str, body: &str) -> spate_core::config::PipelineConfig {
        let indent = |text: &str, by: &str| -> String {
            text.lines().map(|l| format!("{by}{l}\n")).collect()
        };
        spate_core::config::PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n\
             stores:\n  cluster:\n    kafka:\n{}\
             sinks:\n  eu:\n    store: cluster\n    kafka:\n{}",
            indent(store, "      "),
            indent(body, "    "),
        ))
        .expect("loads")
    }

    /// A store `tls.root_ca` the sink cannot read, missing or holding no
    /// certificate, is refused at the store's key with core's reason, before
    /// any producer is built.
    #[cfg(feature = "tls")]
    #[test]
    fn an_unreadable_root_ca_in_the_store_names_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let not_pem = dir.path().join("not.pem");
        std::fs::write(&not_pem, "not a certificate").unwrap();
        for root_ca in [dir.path().join("missing.pem"), not_pem] {
            let cfg = sinks_entry_over(
                &format!(
                    "brokers: localhost:9092\nrdkafka:\n  security.protocol: ssl\n\
                     tls:\n  root_ca: {}\n",
                    root_ca.display()
                ),
                &minimal(),
            );
            let section = cfg.sink_config("eu").expect("declared");
            let msg = refusal(KafkaSink::from_component_config(section).map(drop));
            assert!(
                msg.starts_with("stores.cluster.kafka.tls.root_ca: "),
                "{msg}"
            );
            let name = root_ca.file_name().unwrap().to_str().unwrap();
            assert!(msg.contains(name), "{msg}");
        }
    }

    /// An owned passthrough key in a `sinks:` entry is refused at the entry.
    #[test]
    fn an_owned_key_in_a_sinks_entry_names_the_entry() {
        let cfg = sinks_entry(&format!("{}  rdkafka:\n    acks: \"1\"\n", minimal()));
        let section = cfg.sink_config("eu").expect("declared");
        let msg = refusal(KafkaSink::from_component_config(section).map(drop));
        assert!(
            msg.starts_with("sinks.eu.kafka: rdkafka.\"acks\" cannot be overridden: "),
            "{msg}"
        );
    }

    /// A producer librdkafka refuses to create, for a `sinks:` entry, is
    /// reported at the entry.
    #[test]
    fn a_producer_refused_for_a_sinks_entry_names_the_entry() {
        let cfg = sinks_entry(&format!(
            "{}  rdkafka:\n    max.in.flight: \"10\"\n",
            minimal()
        ));
        let section = cfg.sink_config("eu").expect("declared");
        let msg = refusal(KafkaSink::from_component_config(section).map(drop));
        assert!(
            msg.starts_with("sinks.eu.kafka: producer creation failed: "),
            "{msg}"
        );
    }

    /// A section built in code and never placed reports at its tag alone,
    /// as its decode errors do.
    #[test]
    fn an_unplaced_section_reports_at_its_tag() {
        let msg = refusal(KafkaSink::from_component_config(&section("  topic: \"\"\n")).map(drop));
        assert_eq!(msg, "kafka.topic: must not be empty");
    }

    /// The config's own constructor validates, and reports at the section's
    /// path, placed or not.
    #[test]
    fn sink_config_from_component_config_refuses_at_the_section_path() {
        let body = format!("{}  shards: 0\n", minimal());
        let msg = refusal(KafkaSinkConfig::from_component_config(&section(&body)).map(drop));
        assert_eq!(msg, "kafka.shards: must be at least 1");

        let cfg = sinks_entry(&body);
        let section = cfg.sink_config("eu").expect("declared");
        let msg = refusal(KafkaSinkConfig::from_component_config(section).map(drop));
        assert_eq!(msg, "sinks.eu.kafka.shards: must be at least 1");
    }

    /// A config built in code has no section, so `KafkaSink::new` reports at the
    /// single sink's path.
    #[test]
    fn new_reports_at_the_single_sink_path() {
        let cfg = KafkaSinkConfig::new("");
        let msg = refusal(KafkaSink::new(cfg, store()).map(drop));
        assert_eq!(msg, "sink.kafka.topic: must not be empty");
    }

    /// `Debug` shows every `rdkafka` key and none of the values.
    #[test]
    fn debug_never_prints_rdkafka_values() {
        let body = format!("{}  rdkafka:\n    sasl.password: hunter2\n", minimal());
        let cfg: KafkaSinkConfig = section(&body).deserialize_into().unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(
            printed.contains("\"sasl.password\": <redacted>"),
            "{printed}"
        );
    }

    /// The rejection window is `delivery_timeout` + 5s + 30s +
    /// `reconnect.backoff.max.ms`, with librdkafka's 10s default when the
    /// property is unset or not a number.
    #[test]
    fn rejection_window_follows_the_reconnect_backoff() {
        let window = |backoff: Option<&str>| {
            let mut cfg = KafkaSinkConfig::new("orders");
            if let Some(ms) = backoff {
                cfg.rdkafka
                    .insert("reconnect.backoff.max.ms".into(), ms.into());
            }
            cfg.rejection_window()
        };
        assert_eq!(window(None), Duration::from_secs(75));
        assert_eq!(window(Some("2000")), Duration::from_secs(67));
        assert_eq!(window(Some("2s")), Duration::from_secs(75));

        let mut short = KafkaSinkConfig::new("orders");
        short.delivery_timeout = Duration::from_secs(1);
        assert_eq!(short.rejection_window(), Duration::from_secs(46));
    }

    /// A name the brokers refuse is refused at build, and the length limit
    /// itself passes. A name past librdkafka's 512 bytes, on which the probe
    /// would panic for ever, is one of them. Regression for #1225.
    #[test]
    fn a_topic_name_brokers_refuse_is_refused() {
        let with_topic = |topic: &str| parse(&format!("  topic: {topic}\n"));
        with_topic(&"u".repeat(249)).expect("the limit passes");
        for (topic, reason) in [
            ("u".repeat(250), "is longer than 249 characters"),
            ("u".repeat(513), "is longer than 249 characters"),
            ("orders/enriched".to_string(), "holds '/'"),
        ] {
            let err = with_topic(&topic).expect_err(&topic).to_string();
            assert!(
                err.starts_with(&format!("sink.kafka.topic: {reason}")),
                "{err}"
            );
        }
    }

    #[test]
    fn minimal_config_gets_documented_defaults() {
        let cfg = parse(&minimal()).unwrap();
        assert_eq!(cfg.shards, 1);
        assert_eq!(cfg.delivery_timeout, Duration::from_secs(30));
        assert_eq!(cfg.max_message_bytes.as_u64(), 1_000_000);
        assert_eq!(cfg.statistics_interval, Duration::from_secs(5));
        assert_eq!(cfg.misplaced_partition_timeout, Duration::from_mins(1));
        assert_eq!(cfg.compression, None);
        assert!(cfg.rdkafka.is_empty());
    }

    #[test]
    fn misplaced_partition_timeout_is_a_duration() {
        for (value, expected) in [("90s", Duration::from_secs(90)), ("0s", Duration::ZERO)] {
            let body = format!("{}  misplaced_partition_timeout: {value}\n", minimal());
            let cfg = parse(&body).unwrap();
            assert_eq!(cfg.misplaced_partition_timeout, expected);
            let printed = format!("{cfg:?}");
            assert!(
                printed.contains(&format!("misplaced_partition_timeout: {expected:?}")),
                "{printed}"
            );
        }
    }

    /// `new` and the YAML defaults are two spellings of one config, so a
    /// knob added to the struct has to reach both.
    #[test]
    fn new_matches_the_yaml_defaults() {
        assert_eq!(KafkaSinkConfig::new("orders"), parse(&minimal()).unwrap());
    }

    /// Pins that every owned property and every alias is refused by name,
    /// bare and with the `topic.` prefix librdkafka strips.
    #[test]
    fn every_owned_property_and_alias_is_refused() {
        // Written out: a loop over the roles' declarations would follow an entry removed
        // from it.
        for key in [
            "bootstrap.servers",
            "metadata.broker.list",
            "statistics.interval.ms",
            "delivery.timeout.ms",
            "message.timeout.ms",
            "message.max.bytes",
            "acks",
            "request.required.acks",
            "enable.idempotence",
            "transactional.id",
            "delivery.report.only.error",
            "enable.gapless.guarantee",
            "allow.auto.create.topics",
        ] {
            for extra in ["", "  statistics_interval: 0s\n", "  compression: gzip\n"] {
                for written in [key.to_owned(), format!("topic.{key}")] {
                    let body =
                        format!("{}{extra}  rdkafka:\n    \"{written}\": \"x\"\n", minimal());
                    let msg = parse(&body).unwrap_err().to_string();
                    assert!(
                        msg.contains(&format!(
                            "sink.kafka: rdkafka.\"{written}\" cannot be overridden"
                        )),
                        "{msg}"
                    );
                }
            }
        }
    }

    /// A programmatic config is validated by `KafkaSink::new`, so a passthrough key
    /// the sink owns is refused there too.
    #[test]
    fn new_refuses_an_owned_key_in_a_programmatic_config() {
        let mut cfg = KafkaSinkConfig::new("orders");
        cfg.rdkafka
            .insert("allow.auto.create.topics".to_owned(), "true".to_owned());
        let msg = refusal(KafkaSink::new(cfg, store()).map(drop));
        assert!(msg.contains("allow.auto.create.topics"), "{msg}");
    }

    /// `KafkaSink::new` refuses a programmatic `delivery_timeout` under 1 ms before
    /// creating a producer. Regression for #1208.
    #[test]
    fn new_refuses_a_sub_millisecond_delivery_timeout_in_a_programmatic_config() {
        let mut cfg = KafkaSinkConfig::new("orders");
        cfg.delivery_timeout = Duration::from_micros(999);
        let msg = refusal(KafkaSink::new(cfg, store()).map(drop));
        assert!(msg.contains("delivery_timeout"), "{msg}");
    }

    /// A `delivery_timeout` under 1 ms, which librdkafka would receive as 0
    /// and read as no timeout, is refused, and 1 ms reaches it as 1.
    /// Regression for #1208.
    #[test]
    fn sub_millisecond_delivery_timeout_rejected() {
        for timeout in ["500us", "999us"] {
            let err = parse(&format!("{}  delivery_timeout: {timeout}\n", minimal()))
                .unwrap_err()
                .to_string();
            assert!(
                err.starts_with("sink.kafka.delivery_timeout: must be"),
                "{timeout}: {err}"
            );
            assert!(err.contains("1ms"), "{timeout}: {err}");
        }
        for timeout in ["1ms", "1000us"] {
            let cfg = parse(&format!("{}  delivery_timeout: {timeout}\n", minimal()))
                .unwrap_or_else(|err| panic!("{timeout}: {err}"));
            assert_eq!(
                cfg.client_config(&store()).get("message.timeout.ms"),
                Some("1"),
                "{timeout}"
            );
        }
    }

    /// Without the typed `compression` field, the passthrough may set the
    /// codec under either name.
    #[test]
    fn a_passthrough_codec_loads_without_the_typed_field() {
        for key in ["compression.type", "compression.codec"] {
            let body = format!("{}  rdkafka:\n    {key}: gzip\n", minimal());
            let cfg = parse(&body).expect("loads");
            assert_eq!(cfg.client_config(&store()).get(key), Some("gzip"));
        }
    }

    /// A refused key's value never reaches the error.
    #[test]
    fn rejection_never_prints_the_value() {
        let body = format!("{}  rdkafka:\n    acks: secret-marker\n", minimal());
        let msg = parse(&body).unwrap_err().to_string();
        assert!(msg.contains("\"acks\""), "{msg}");
        assert!(!msg.contains("secret-marker"), "{msg}");
    }

    /// Pins that `topic.acks` is refused with the reason `acks` gives, since
    /// librdkafka writes it to the same setting as the forced `acks=all`.
    /// Regression for #1207.
    #[test]
    fn topic_prefixed_acks_is_refused_as_acks() {
        let body = format!("{}  rdkafka:\n    topic.acks: \"1\"\n", minimal());
        let msg = parse(&body).unwrap_err().to_string();
        assert!(msg.contains("\"topic.acks\""), "{msg}");
        assert!(msg.contains("forced to `all`"), "{msg}");
    }

    /// Regression: `message.timeout.ms` and `delivery.timeout.ms` are one
    /// underlying librdkafka setting; leaving either un-denied would let a
    /// passthrough race the typed `delivery_timeout` at client creation
    /// and silently unbound (or shrink) the write deadline.
    #[test]
    fn delivery_timeout_aliases_are_both_denied() {
        for key in ["delivery.timeout.ms", "message.timeout.ms"] {
            let body = format!("{}  rdkafka:\n    \"{key}\": \"1\"\n", minimal());
            let msg = parse(&body).unwrap_err().to_string();
            assert!(
                msg.contains("delivery_timeout"),
                "explains ownership: {msg}"
            );
        }
    }

    /// Regression: `acks` is the alias of `request.required.acks`; both
    /// must be denied or the forced `acks=all` could be overridden to `0`,
    /// making "delivered" mean "left the client", which is silent data loss.
    #[test]
    fn acks_aliases_are_both_denied() {
        for key in ["acks", "request.required.acks"] {
            let body = format!("{}  rdkafka:\n    \"{key}\": \"0\"\n", minimal());
            let msg = parse(&body).unwrap_err().to_string();
            assert!(msg.contains(key), "error names the key: {msg}");
        }
    }

    #[test]
    fn forced_properties_win_over_passthrough() {
        let body = format!(
            "{}  rdkafka:\n    linger.ms: \"20\"\n    batch.num.messages: \"5000\"\n",
            minimal()
        );
        let cfg = parse(&body).unwrap();
        let cc = cfg.client_config(&store());
        assert_eq!(cc.get("linger.ms"), Some("20"), "passthrough applies");
        assert_eq!(cc.get("batch.num.messages"), Some("5000"));
        assert_eq!(cc.get("bootstrap.servers"), Some("localhost:9092"));
        assert_eq!(cc.get("enable.idempotence"), Some("true"));
        assert_eq!(cc.get("acks"), Some("all"));
        assert_eq!(cc.get("message.timeout.ms"), Some("30000"));
        assert_eq!(cc.get("message.max.bytes"), Some("1000000"));
        assert_eq!(cc.get("statistics.interval.ms"), Some("5000"));
        assert_eq!(cc.get("allow.auto.create.topics"), Some("false"));
        assert_eq!(
            cfg.probe_client_config(&store())
                .get("allow.auto.create.topics"),
            Some("false")
        );
    }

    /// Sink counterpart to the source's TLS/SASL capability probe: a store's
    /// security passthrough is accepted (and the producer creates, which
    /// validates the build's SSL/SASL capability without connecting) only
    /// with the `tls` feature; otherwise it is rejected with an actionable
    /// message. The sink's own `rdkafka` refuses it in every build.
    #[test]
    fn tls_config_matches_build_capability() {
        // `first` is the connection property that sorts first in the map.
        for (sec, first) in [
            ("    security.protocol: ssl\n", "security.protocol"),
            (
                "    security.protocol: sasl_ssl\n    sasl.mechanism: PLAIN\n    \
                 sasl.username: svc\n    sasl.password: secret\n",
                "sasl.mechanism",
            ),
            (
                "    security.protocol: sasl_ssl\n    sasl.mechanism: SCRAM-SHA-256\n    \
                 sasl.username: svc\n    sasl.password: secret\n",
                "sasl.mechanism",
            ),
            (
                "    security.protocol: sasl_ssl\n    sasl.mechanism: SCRAM-SHA-512\n    \
                 sasl.username: svc\n    sasl.password: secret\n",
                "sasl.mechanism",
            ),
        ] {
            let msg = parse(&format!("{}  rdkafka:\n{sec}", minimal()))
                .unwrap_err()
                .to_string();
            assert_eq!(
                msg,
                format!(
                    "sink.kafka.rdkafka.\"{first}\": is a connection property, which a Kafka \
                     component reads only from its store's `rdkafka`"
                )
            );

            let store = store_with(sec);
            let checked = store.validate();
            if cfg!(feature = "tls") {
                checked.expect("tls build accepts a security config");
                let cc = resolved(parse(&minimal()).unwrap(), &store).client_config(&store);
                assert!(
                    cc.get("security.protocol").is_some(),
                    "security passthrough survives into the client (not denylisted)"
                );
                let producer: rdkafka::producer::BaseProducer = cc
                    .build()
                    .expect("SSL/SASL compiled in: producer creation succeeds");
                drop(producer);
            } else {
                let msg = checked
                    .expect_err("non-tls build rejects a security config")
                    .to_string();
                assert!(msg.contains("kafka-tls"), "actionable: {msg}");
                assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
            }
        }
    }

    /// `KafkaSink::new` runs the TLS guard on a store made with
    /// `KafkaStoreConfig::new`: without the `tls` feature it rejects a
    /// security passthrough, and with it the producer is created.
    #[test]
    fn new_enforces_tls_guard_on_programmatic_sink() {
        let mut store = store();
        store
            .rdkafka
            .insert("security.protocol".into(), "ssl".into());
        let result = KafkaSink::new(KafkaSinkConfig::new("orders"), store);
        if cfg!(feature = "tls") {
            result.expect("tls build: build succeeds");
        } else {
            let msg = result
                .expect_err("non-tls build: build rejects the security config")
                .to_string();
            assert!(msg.contains("kafka-tls"), "actionable: {msg}");
            assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
        }
    }

    /// Sink counterpart to the source's test: producer creation fails for
    /// GSSAPI, an omitted mechanism, and the OAUTHBEARER OIDC method.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_build_rejects_gssapi_and_oidc() {
        for (sasl, expected) in [
            ("    sasl.mechanism: GSSAPI\n", "GSSAPI"),
            ("", "GSSAPI"),
            (
                "    sasl.mechanism: OAUTHBEARER\n    sasl.oauthbearer.method: oidc\n    \
                 sasl.oauthbearer.client.id: svc\n    sasl.oauthbearer.client.secret: secret\n    \
                 sasl.oauthbearer.token.endpoint.url: https://idp.invalid/token\n",
                "not supported in this build",
            ),
        ] {
            let store = store_with(&format!("    security.protocol: sasl_ssl\n{sasl}"));
            store
                .validate()
                .expect("config load does not check the mechanism");
            let Err(err) = resolved(parse(&minimal()).unwrap(), &store)
                .client_config(&store)
                .build::<rdkafka::producer::BaseProducer>()
            else {
                panic!("producer creation succeeded with {sasl:?}");
            };
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    /// Both producers of a vendored-OpenSSL `tls` build get `probe` when the
    /// passthrough names no CA and no OpenSSL env override is set, and keep a
    /// CA the store names.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_build_ca_default_yields_to_env_and_named_ca() {
        let cfg = parse(&minimal()).unwrap();
        for with_statistics in [true, false] {
            let ca = |env| {
                cfg.base(&store(), env)
                    .config(&Producer {
                        config: &cfg,
                        probe: !with_statistics,
                    })
                    .get("ssl.ca.location")
                    .map(str::to_owned)
            };
            assert_eq!(
                ca(false).as_deref(),
                cfg!(spate_openssl_vendored).then_some("probe")
            );
            assert_eq!(ca(true), None);
        }

        let store = store_with("    ssl.ca.location: /etc/kafka/ca.pem\n");
        store.validate().unwrap();
        assert_eq!(
            resolved(parse(&minimal()).unwrap(), &store)
                .client_config(&store)
                .get("ssl.ca.location"),
            Some("/etc/kafka/ca.pem")
        );
    }

    /// A store's credential reaches the main and probe producers as written,
    /// and the merge leaves the sink's own `rdkafka` as configured.
    #[test]
    fn a_store_credential_reaches_the_producers_and_stays_out_of_the_sink_map() {
        let store = store_with("    sasl.password: hunter2\n");
        let body = format!("{}  rdkafka:\n    linger.ms: \"5\"\n", minimal());
        let cfg = resolved(parse(&body).unwrap(), &store);
        for cc in [cfg.client_config(&store), cfg.probe_client_config(&store)] {
            assert_eq!(cc.get("sasl.password"), Some("hunter2"));
            assert_eq!(cc.get("linger.ms"), Some("5"));
        }
        assert_eq!(
            cfg.rdkafka,
            BTreeMap::from([("linger.ms".to_owned(), "5".to_owned())])
        );
    }

    #[test]
    fn statistics_can_be_disabled_and_probe_config_never_emits() {
        let body = format!("{}  statistics_interval: 0s\n", minimal());
        let cfg = parse(&body).unwrap();
        assert_eq!(
            cfg.client_config(&store()).get("statistics.interval.ms"),
            None
        );
        let enabled = parse(&minimal()).unwrap();
        assert_eq!(
            enabled
                .probe_client_config(&store())
                .get("statistics.interval.ms"),
            None,
            "probe producers never emit statistics"
        );
    }

    #[test]
    fn compression_field_maps_and_conflicts_with_passthrough() {
        let body = format!("{}  compression: lz4\n", minimal());
        let cfg = parse(&body).unwrap();
        assert_eq!(
            cfg.client_config(&store()).get("compression.codec"),
            Some("lz4")
        );

        for key in [
            "compression.codec",
            "compression.type",
            "topic.compression.codec",
            "topic.compression.type",
        ] {
            let body = format!(
                "{}  compression: lz4\n  rdkafka:\n    \"{key}\": \"gzip\"\n",
                minimal()
            );
            let msg = parse(&body).unwrap_err().to_string();
            assert!(
                msg.starts_with(&format!("sink.kafka.rdkafka.\"{key}\": conflicts")),
                "conflict is explained: {msg}"
            );
        }

        // Without the typed field, the passthrough key is allowed.
        let body = format!("{}  rdkafka:\n    compression.codec: \"gzip\"\n", minimal());
        assert!(parse(&body).is_ok());
    }

    /// Pins the whole refusal of an owned property written as another
    /// spelling: the section, the reason, and the owned key it sets.
    #[test]
    fn a_refused_alias_names_the_owned_key() {
        let body = format!("{}  rdkafka:\n    topic.acks: \"1\"\n", minimal());
        assert_eq!(
            parse(&body).unwrap_err().to_string(),
            "sink.kafka: rdkafka.\"topic.acks\" cannot be overridden: \
             forced to `all`: the framework commits source offsets once a delivery report \
             confirms, so a report under weaker acks would turn at-least-once into \
             at-most-once (`topic.acks` sets the same librdkafka property as `acks`)"
        );
    }

    /// Pins that a refused key is found when it is not the first passthrough
    /// key. `linger.ms` sorts before `topic.acks` in the `BTreeMap`.
    #[test]
    fn owned_key_after_a_permitted_key_is_refused() {
        let body = format!(
            "{}  rdkafka:\n    linger.ms: \"5\"\n    topic.acks: \"1\"\n",
            minimal()
        );
        let msg = parse(&body).unwrap_err().to_string();
        assert!(msg.contains("\"topic.acks\" cannot be overridden"), "{msg}");
    }

    /// Pins that a compression key conflicting with the typed field is found
    /// when it is not the first passthrough key. `linger.ms` sorts before
    /// `topic.compression.type` in the `BTreeMap`.
    #[test]
    fn compression_key_after_a_permitted_key_conflicts() {
        let body = format!(
            "{}  compression: lz4\n  rdkafka:\n    linger.ms: \"5\"\n    topic.compression.type: \"gzip\"\n",
            minimal()
        );
        let msg = parse(&body).unwrap_err().to_string();
        assert!(
            msg.starts_with("sink.kafka.rdkafka.\"topic.compression.type\": conflicts"),
            "{msg}"
        );
    }

    /// Pins that a refused key is found when it is not the last passthrough
    /// key. `acks` and `compression.type` sort before `linger.ms` in the
    /// `BTreeMap`.
    #[test]
    fn owned_key_before_a_permitted_key_is_refused() {
        let body = format!(
            "{}  rdkafka:\n    acks: \"1\"\n    linger.ms: \"5\"\n",
            minimal()
        );
        let msg = parse(&body).unwrap_err().to_string();
        assert!(
            msg.starts_with("sink.kafka: rdkafka.\"acks\" cannot be overridden"),
            "{msg}"
        );

        let body = format!(
            "{}  compression: lz4\n  rdkafka:\n    compression.type: \"gzip\"\n    linger.ms: \"5\"\n",
            minimal()
        );
        let msg = parse(&body).unwrap_err().to_string();
        assert!(
            msg.starts_with("sink.kafka.rdkafka.\"compression.type\": conflicts"),
            "{msg}"
        );
    }

    /// Pins that the owned-key check matches whole names: librdkafka's
    /// `receive.message.max.bytes` ends in the owned `message.max.bytes` and
    /// is not owned.
    #[test]
    fn a_property_ending_in_an_owned_name_is_accepted() {
        let body = format!(
            "{}  rdkafka:\n    receive.message.max.bytes: \"100000000\"\n",
            minimal()
        );
        assert!(parse(&body).is_ok());
    }

    /// Pins that a `topic.`-prefixed compression key is accepted when the
    /// typed `compression` field is unset.
    #[test]
    fn topic_prefixed_compression_without_the_typed_field_is_accepted() {
        for key in ["topic.compression.codec", "topic.compression.type"] {
            let body = format!("{}  rdkafka:\n    \"{key}\": \"gzip\"\n", minimal());
            assert!(parse(&body).is_ok(), "{key}");
        }
    }

    /// Every `compression` codec builds a producer.
    #[test]
    fn every_compression_codec_builds_a_producer() {
        for codec in ["none", "gzip", "snappy", "lz4", "zstd"] {
            let cfg = parse(&format!("{}  compression: {codec}\n", minimal())).unwrap();
            let producer: rdkafka::producer::BaseProducer = cfg
                .client_config(&store())
                .build()
                .unwrap_or_else(|e| panic!("{codec}: {e}"));
            drop(producer);
        }
    }

    #[test]
    fn zero_shards_rejected() {
        let body = format!("{}  shards: 0\n", minimal());
        assert!(parse(&body).unwrap_err().to_string().contains("shards"));
    }

    #[test]
    fn out_of_range_knobs_are_rejected() {
        for (body, needle) in [
            (
                format!("{}  delivery_timeout: 0s\n", minimal()),
                "delivery_timeout",
            ),
            (
                format!("{}  delivery_timeout: 2147483647ms 1ns\n", minimal()),
                "delivery_timeout",
            ),
            (
                format!("{}  max_message_bytes: 10\n", minimal()),
                "max_message_bytes",
            ),
            (
                format!("{}  max_message_bytes: 2GB\n", minimal()),
                "max_message_bytes",
            ),
        ] {
            let msg = parse(&body).unwrap_err().to_string();
            assert!(msg.contains(needle), "`{needle}` in: {msg}");
        }
    }

    /// The framework's pool blocks sit beside `kafka:` in the sink section,
    /// so the body refuses each one by name.
    #[test]
    fn a_pool_block_in_the_body_is_refused() {
        for key in ["batch", "inflight", "retry", "breaker"] {
            let body = format!("{}  {key}: {{}}\n", minimal());
            let msg = refusal(parse(&body).map(drop));
            assert!(msg.contains(&format!("unknown field `{key}`")), "{msg}");
        }
    }

    #[test]
    fn each_shard_gets_one_endpoint() {
        let body = format!("{}  shards: 3\n", minimal());
        let sink = KafkaSink::new(parse(&body).unwrap(), store()).unwrap();
        assert_eq!(sink.endpoints.len(), 3, "one worker per shard");
        assert!(
            sink.endpoints.iter().all(|shard| shard.len() == 1),
            "single-replica shards"
        );
    }

    #[test]
    fn bundle_exposes_kafka_component_type_and_labels() {
        let sink = KafkaSink::new(parse(&minimal()).unwrap(), store()).unwrap();
        let parts = sink.into_parts();
        assert_eq!(parts.component_type, "kafka");
        assert_eq!(
            parts.replica_labels,
            vec![vec!["localhost:9092/orders".to_string()]]
        );
        assert!(parts.probe.is_some(), "readiness probe attached");
        assert_eq!(parts.pool, SinkPoolConfig::default(), "the base pool");
    }

    /// The forced durability settings and an incompatible passthrough must
    /// fail at build time (librdkafka rejects the combination at producer
    /// creation), not on the first batch.
    #[test]
    fn idempotence_incompatible_passthrough_fails_at_build() {
        let body = format!("{}  rdkafka:\n    max.in.flight: \"10\"\n", minimal());
        let err = KafkaSink::new(parse(&body).unwrap(), store()).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("producer creation failed"),
            "surfaced at startup: {msg}"
        );
    }

    /// A value librdkafka rejects is absent from the startup error, which
    /// still names the property.
    #[test]
    fn rejected_passthrough_value_is_not_printed() {
        let body = format!("{}  rdkafka:\n    compression.type: hunter2\n", minimal());
        let err = KafkaSink::new(parse(&body).unwrap(), store())
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2"), "{err}");
        assert!(err.contains("compression.type"), "{err}");
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let body = format!("{}  topics: [a, b]\n", minimal());
        assert!(
            section(&body)
                .deserialize_into::<KafkaSinkConfig>()
                .is_err()
        );
    }

    #[test]
    fn empty_required_fields_error_clearly() {
        assert!(parse("  topic: \"\"\n").is_err());
        assert!(KafkaSink::new(KafkaSinkConfig::new("t"), KafkaStoreConfig::new("")).is_err());
    }

    /// Pins that a non-zero `statistics_interval` under 1ms or above 24h is
    /// refused at load, since librdkafka would read it as off or reject it,
    /// that the refusal names the key and no passthrough value, and that
    /// `0s`, `1ms` and `24h` load with the value written in milliseconds.
    /// Regression for #1528.
    #[test]
    fn a_statistics_interval_outside_1ms_to_24h_is_refused() {
        for interval in [
            "1ns",
            "500us",
            "999us",
            "999999ns",
            "24h 1ms",
            "4294967296ms",
        ] {
            let body = format!(
                "{}  statistics_interval: {interval}\n  rdkafka:\n    client.id: hunter2\n",
                minimal()
            );
            let msg = parse(&body).expect_err(interval).to_string();
            assert!(
                msg.starts_with("sink.kafka.statistics_interval: must be"),
                "{interval}: {msg}"
            );
            assert!(!msg.contains("hunter2"), "{interval}: {msg}");
        }
        let body = format!(
            "{}  statistics_interval: 500us\n  rdkafka:\n    \"statistics.interval.ms\": \"x\"\n",
            minimal()
        );
        let msg = parse(&body).unwrap_err().to_string();
        assert!(
            msg.starts_with("sink.kafka.statistics_interval: must be"),
            "{msg}"
        );
        for (interval, written) in [
            ("0s", None),
            ("1ms", Some("1")),
            ("1ms 500us", Some("1")),
            ("24h", Some("86400000")),
        ] {
            let cfg = parse(&format!("{}  statistics_interval: {interval}\n", minimal()))
                .unwrap_or_else(|err| panic!("{interval}: {err}"));
            assert_eq!(
                cfg.client_config(&store()).get("statistics.interval.ms"),
                written,
                "{interval}"
            );
        }
    }

    /// Pins that `KafkaSink::new` refuses a programmatic config with a sub-millisecond
    /// `statistics_interval` before it creates a producer.
    /// Regression for #1528.
    #[test]
    fn new_refuses_a_sub_millisecond_statistics_interval() {
        let mut cfg = KafkaSinkConfig::new("orders-out");
        cfg.statistics_interval = Duration::from_micros(500);
        let msg = refusal(KafkaSink::new(cfg, store()).map(drop));
        assert!(
            msg.starts_with("sink.kafka.statistics_interval: must be"),
            "{msg}"
        );
    }
}

#[cfg(test)]
mod store_tests {
    use super::*;
    use crate::misplaced::testing::{secs, snapshot};
    use spate_core::config::PipelineConfig;

    /// The `eu` sink of a config whose `cluster` store holds `store` and
    /// whose sink holds `sink`, both as flow mappings.
    fn load(store: &str, sink: &str) -> Result<KafkaSink, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n\
             stores: {{ cluster: {{ kafka: {store} }} }}\n\
             sinks: {{ eu: {{ store: cluster, kafka: {sink} }} }}\n"
        );
        let cfg = PipelineConfig::from_str(&yaml)?;
        KafkaSink::from_component_config(cfg.sink_config("eu")?)
    }

    fn refusal<T>(result: Result<T, ConfigError>) -> String {
        match result {
            Ok(_) => panic!("must be refused"),
            Err(e) => e.to_string(),
        }
    }

    /// The sink's config resolved over a store built from `store`.
    fn resolved(store: KafkaStoreConfig, sink: KafkaSinkConfig) -> KafkaSinkConfig {
        sink.resolve(
            &store,
            &SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            &SectionPath::sink(COMPONENT_TYPE),
        )
        .expect("resolves")
    }

    /// Each connection property in the sink's own `rdkafka` is refused at
    /// its key, in every build.
    #[test]
    fn each_connection_property_in_the_sink_map_is_refused() {
        for key in [
            "security.protocol",
            "ssl.certificate.location",
            "sasl.mechanism",
            "enable.ssl.certificate.verification",
            "enable.sasl.oauthbearer.unsecure.jwt",
            "https.ca.pem",
            "enable_sasl_queue",
            "topic.sasl.username",
        ] {
            let mut cfg = KafkaSinkConfig::new("t");
            cfg.rdkafka.insert(key.into(), "x".into());
            assert_eq!(
                refusal(cfg.validate()),
                format!(
                    "sink.kafka.rdkafka.\"{key}\": is a connection property, which a Kafka \
                     component \
                     reads only from its store's `rdkafka`"
                ),
                "{key}"
            );
        }
    }

    /// A property set in the store's map and the sink's is refused at the
    /// sink's key, naming the store's.
    #[test]
    fn a_property_in_both_maps_is_refused() {
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { queue.buffering.max.ms: \"5\" } }",
                "{ topic: t, rdkafka: { linger.ms: \"5\" } }"
            )),
            "sinks.eu.kafka.rdkafka.\"linger.ms\": sets the same property as \
             `stores.cluster.kafka.rdkafka.\"queue.buffering.max.ms\"`; set it in one place"
        );
    }

    /// A property the producers own is refused in the store's map when a
    /// sink reads it, and a consumer's owned property loads there.
    #[test]
    fn the_sink_refuses_its_own_properties_in_the_store_and_no_others() {
        let err = refusal(load(
            "{ brokers: b:9092, rdkafka: { acks: \"1\" } }",
            "{ topic: t }",
        ));
        assert!(
            err.starts_with(
                "stores.cluster.kafka: rdkafka.\"acks\" cannot be overridden: forced to `all`"
            ),
            "{err}"
        );
        load(
            "{ brokers: b:9092, rdkafka: { group.id: other } }",
            "{ topic: t }",
        )
        .expect("a consumer property in the store loads under a sink");
    }

    /// The typed `compression` refuses a `compression.codec` in the store.
    #[test]
    fn compression_refuses_a_codec_in_the_store() {
        assert_eq!(
            refusal(load(
                "{ brokers: b:9092, rdkafka: { compression.codec: zstd } }",
                "{ topic: t, compression: lz4 }"
            )),
            "stores.cluster.kafka.rdkafka.\"compression.codec\": conflicts with the typed \
             `compression` field; set one, not both"
        );
    }

    /// The store's `reconnect.backoff.max.ms` sets the rejection window.
    #[test]
    fn the_store_sets_the_rejection_window() {
        let mut store = KafkaStoreConfig::new("b:9092");
        store
            .rdkafka
            .insert("reconnect.backoff.max.ms".into(), "1000".into());
        let cfg = resolved(store, KafkaSinkConfig::new("t"));
        assert_eq!(
            cfg.rejection_window(),
            cfg.delivery_timeout
                + DELIVERY_GRACE
                + REPEATED_ERROR_INTERVAL
                + Duration::from_secs(1)
        );
    }

    /// `brokers` in the sink's body is serde's unknown field, read before
    /// the store.
    #[test]
    fn brokers_in_the_sink_body_is_an_unknown_field() {
        let err = refusal(load("{ brokers: b:9092 }", "{ brokers: b:9092, topic: t }"));
        assert!(
            err.starts_with("sinks.eu.kafka.brokers: unknown field `brokers`"),
            "{err}"
        );
    }

    /// A sink section that names no store is refused at its `store` key.
    #[test]
    fn a_sink_reads_only_a_named_store() {
        let yaml = "pipeline: { name: demo }\nsource: { memory: {} }\n\
                    sinks: { eu: { kafka: { topic: t } } }\n";
        let cfg = PipelineConfig::from_str(yaml).expect("loads");
        let err = refusal(KafkaSink::from_component_config(
            cfg.sink_config("eu").unwrap(),
        ));
        assert!(err.starts_with("sinks.eu.store: names no store"), "{err}");
    }

    /// The sink config's loader refuses a section that names another
    /// component.
    #[test]
    fn the_sink_config_refuses_a_section_for_another_component() {
        let other = spate_test::component_config("csv", "  topic: t\n");
        assert_eq!(
            refusal(KafkaSinkConfig::from_component_config(&other)),
            "csv: names `csv`, but the component reading it takes `kafka`; name it `kafka:`"
        );
    }

    /// `encoder` carries the sink's configured `max_message_bytes`, which is
    /// below the default, into the encoder it hands out.
    #[test]
    fn the_sink_encoder_guards_at_the_configured_limit() {
        use spate_core::deser::BytesPassthrough;
        use spate_core::error::ErrorClass;
        use spate_core::sink::ChunkEncoder;

        let sink = load(
            "{ brokers: b:9092 }",
            "{ topic: t, max_message_bytes: 1000 }",
        )
        .expect("loads");
        let mut enc = sink.encoder(BytesPassthrough);
        let mut buf = bytes::BytesMut::new();
        enc.encode(&spate_test::record(vec![0_u8; 1000]), &mut buf)
            .expect("a record at the limit is framed");
        let err = enc
            .encode(&spate_test::record(vec![0_u8; 1001]), &mut buf)
            .unwrap_err();
        assert_eq!(err.class(), ErrorClass::RecordLevel, "{err}");
    }

    /// A JSON encoder from its format takes the record family from the chain
    /// the sink's encoder terminates, with no type named at the call.
    #[test]
    fn the_sink_writes_json_from_the_format_encoder() {
        use crate::sink::frame::FrameParser;
        use spate_core::deser::Owned;
        use spate_core::sink::ChunkEncoder;

        #[derive(serde::Serialize)]
        struct Order {
            id: String,
        }

        /// Stands in for a chain whose records are `Order`s.
        fn terminate<E: ChunkEncoder<Owned<Order>>>(mut enc: E) -> Vec<u8> {
            let mut buf = bytes::BytesMut::new();
            enc.encode(&spate_test::record(Order { id: "o-1".into() }), &mut buf)
                .expect("the record is framed");
            let message = FrameParser::new(&buf).next().unwrap().unwrap();
            message.payload.unwrap().to_vec()
        }

        let sink = load("{ brokers: b:9092 }", "{ topic: t }").expect("loads");
        let json = spate_json::JsonFormat::default();
        let payload = terminate(sink.encoder(json.encoder().unwrap()));
        assert_eq!(payload, br#"{"id":"o-1"}"#);
    }

    /// Pins that a sink with statistics off and a timeout set says once that
    /// the check is off, and one with neither says nothing.
    #[test]
    fn statistics_off_under_a_set_timeout_is_logged() {
        for (timeout, expected) in [("60s", 1), ("0s", 0)] {
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                load(
                    "{ brokers: b:9092 }",
                    &format!(
                        "{{ topic: t, statistics_interval: 0s, \
                         misplaced_partition_timeout: {timeout} }}"
                    ),
                )
                .expect("loads");
            });
            let said = lines
                .iter()
                .filter(|l| {
                    l.contains("misplaced_partition_timeout is off, and the sink does not report")
                })
                .count();
            assert_eq!(said, expected, "{timeout}: {lines:?}");
        }
    }

    /// A sink over a broker that refuses connections, whose real statistics
    /// come an hour apart, so a test's own snapshots are the ones it reads.
    fn unreachable_sink(keys: &str) -> KafkaSink {
        load(
            &format!("{{ brokers: \"{}\" }}", crate::testutil::refused_broker()),
            &format!("{{ topic: orders, statistics_interval: 1h, delivery_timeout: 1s{keys} }}"),
        )
        .expect("loads")
    }

    /// Hands `endpoint`'s producer three snapshots that show partition 0 written
    /// through broker 1 and led by broker 2, for 31 s.
    fn stick(endpoint: &KafkaEndpoint) {
        use crate::client::Hooks as _;
        use rdkafka::producer::Producer as _;
        for at in [0, 15, 31] {
            endpoint
                .producer()
                .context()
                .stats(snapshot("orders", secs(at), &[(0, 1, 2)]));
        }
    }

    /// Pins that the check answers `Ok` until a partition is stuck, then
    /// Fatal with the reason.
    #[tokio::test]
    async fn the_check_refuses_the_sink_for_a_stuck_partition() {
        use spate_core::error::ErrorClass;

        let sink = unreachable_sink(", misplaced_partition_timeout: 30s");
        let endpoint = sink.endpoints[0][0].clone();
        let check = sink.into_parts().check.expect("a check");
        check().await.expect("nothing is stuck");
        stick(&endpoint);
        let refused = check().await.unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Fatal);
        assert!(
            refused.to_string().contains("which does not lead it"),
            "{refused}"
        );
    }

    /// Pins that a zero in either key leaves the sink with no check.
    #[test]
    fn a_zero_in_either_key_attaches_no_check() {
        for (statistics, timeout, attached) in [
            ("5s", "60s", true),
            ("0s", "60s", false),
            ("5s", "0s", false),
            ("0s", "0s", false),
        ] {
            let sink = load(
                "{ brokers: b:9092 }",
                &format!(
                    "{{ topic: t, statistics_interval: {statistics}, \
                     misplaced_partition_timeout: {timeout} }}"
                ),
            )
            .expect("loads");
            assert_eq!(
                sink.into_parts().check.is_some(),
                attached,
                "{statistics} {timeout}"
            );
        }
    }

    /// Pins that the check holds no producer: with the check kept, the
    /// producer and its hooks go with the sink's other parts.
    #[test]
    fn the_check_does_not_keep_the_producer() {
        let sink = unreachable_sink("");
        let stuck = Arc::downgrade(sink.stuck.as_ref().expect("the check is on"));
        let parts = sink.into_parts();
        assert_eq!(stuck.strong_count(), 2, "the hooks and the check");
        let SinkParts {
            writer,
            shard_endpoints,
            probe,
            check,
            ..
        } = parts;
        drop((writer, shard_endpoints, probe));
        assert_eq!(stuck.strong_count(), 1, "the check alone");
        drop(check);
        assert_eq!(stuck.strong_count(), 0);
    }

    /// A partition stuck for longer than the configured timeout, and shorter
    /// than the default, fails the run with the reason and commits nothing.
    #[test]
    fn a_stuck_partition_fails_the_run() {
        use spate_core::deser::BytesPassthrough;
        use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
        use spate_core::record::PartitionId;
        use spate_core::source::LaneId;

        let sink = unreachable_sink(", misplaced_partition_timeout: 30s");
        stick(&sink.endpoints[0][0]);
        let name = spate_test::unique_name("kafka-sink-stuck");
        let config = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}\n\
             admin: {{ listen: none }}\nmetrics: {{ exporter: none }}\n\
             source: {{ scripted: {{}} }}\nsink: {{ kafka: {{}} }}\n\
             checkpoint: {{ interval: 100ms, drain_timeout: 10s }}\n"
        ))
        .expect("config");
        let (source, script) = spate_test::scripted_source();
        let encoder = sink.encoder(BytesPassthrough);
        let runtime = spate_test::passthrough_runtime(
            Pipeline::from_config(config).expect("builder"),
            source,
            sink,
            encoder,
            RuntimeOptions::default(),
        );
        let run = spate_test::PipelineRun::spawn(move || runtime.run());
        let partition = PartitionId(0);
        script.assign_lanes(&[(LaneId(0), partition)]);
        script.push(partition, None, b"unwritten");

        let report = run
            .wait_exit(spate_test::HANG)
            .expect("the check ends the run")
            .expect("the run starts");
        let ExitState::Failed(reason) = &report.state else {
            panic!("the run must fail: {report:?}");
        };
        assert!(
            reason.to_string().contains(
                "partition 0 of \"orders\" has been written through broker 1, which does not \
                 lead it (broker 2 does), for 31s"
            ),
            "{reason}"
        );
        assert_eq!(script.last_committed(partition), None);
        assert_eq!(report.final_watermarks, []);
    }

    /// A partition stuck on a seeded S3 run fails the run, and the unit that
    /// the sink did not write stays unsettled in its feed.
    #[test]
    fn a_stuck_partition_on_a_seeded_run_leaves_the_unit_unsettled() {
        use spate_core::deser::BytesPassthrough;
        use spate_core::feed::memory::MemoryFeed;
        use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
        use spate_json::JsonFormat;
        use spate_object_store::s3::S3Source;
        use spate_test_s3_feed as s3;

        let sink = unreachable_sink(", misplaced_partition_timeout: 30s");
        stick(&sink.endpoints[0][0]);
        let dir = tempfile::tempdir().expect("dir");
        let data = s3::data_dir(&dir);
        let unit = s3::stage(&data, "a.ndjson", &s3::recs("a", 5));
        let feed = MemoryFeed::new();
        s3::publish(&feed, unit.clone());
        let mut config = PipelineConfig::from_str(&s3::pipeline_yaml(
            &s3::file_source(&data, ""),
            "feed: { memory: {} }\n",
            "{ interval: 100ms, drain_timeout: 10s }",
        ))
        .expect("config");
        config.pipeline.name = spate_test::unique_name("kafka-sink-stuck-seeded");
        let pipeline = Pipeline::from_config(config)
            .expect("builder")
            .with_seeded_feed(Arc::new(feed.clone()));
        let source = S3Source::from_component_config(
            &pipeline.config().source,
            &pipeline.io_handle(),
            || JsonFormat::default().framer_factory(1 << 20)(),
        )
        .expect("source");
        let encoder = sink.encoder(BytesPassthrough);
        let runtime = spate_test::passthrough_runtime(
            pipeline,
            source,
            sink,
            encoder,
            RuntimeOptions::default(),
        );
        let report = spate_test::PipelineRun::spawn(move || runtime.run())
            .wait_exit(spate_test::HANG)
            .expect("the check ends the run")
            .expect("the run starts");
        let ExitState::Failed(reason) = &report.state else {
            panic!("the run must fail: {report:?}");
        };
        assert!(reason.to_string().contains("does not lead it"), "{reason}");
        assert_eq!(feed.unsettled(), [unit]);
        assert_eq!(feed.dead_letters(), []);
        assert_eq!(feed.counts().acknowledged, 0);
    }
}
