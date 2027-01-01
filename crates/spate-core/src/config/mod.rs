//! Reads the configuration of a pipeline from YAML.
//!
//! The sections of the framework are typed, and each component reads its own
//! section. A value can come from an environment variable, as
//! `${VAR:-default}`, or from a file, as `${file:/path}`.
//!
//! The framework owns the typed sections (`admin`, `backpressure`,
//! `checkpoint`, `metrics`, `pipeline`) and validates them strictly
//! (`deny_unknown_fields` at every level). The `source` and `deserializer`
//! sections each hold one key selecting a component type; their bodies
//! are opaque [`ComponentConfig`]s handed to the component's factory, which
//! deserializes its own typed config. A sink section is a [`SinkSection`]:
//! one such key, with the framework's sink keys beside it. Its `encoder`
//! key holds the options of the format the sink writes, which the program's
//! code claims for that sink. The optional
//! `feed` section is a [`FeedSection`] naming the work feed a feed-reading
//! source reads. The optional `lookups` section maps a name to a component
//! section for each lookup table, which the program's code claims by name.
//! The optional `stores` section maps a name to a store: a component section
//! holding a system's connection settings. The `source`, `deserializer`,
//! sink and `feed` sections, and a sink's `encoder:` block, name one with
//! `store:` beside their kind key.
//! The optional `custom` section maps a name to a body the framework never
//! reads: settings for the program's own operators and other code that is not
//! a connector, which that code decodes by name into a type of its own.
//!
//! ```yaml
//! pipeline: { name: orders, threads: 4, io_threads: 2 }
//! checkpoint: { interval: 5s, max_pending_batches: 1024 }
//! backpressure: { max_inflight_bytes: 256MiB }
//! stores:
//!   cluster:
//!     kafka:                                 # KafkaStoreConfig
//!       brokers: ${KAFKA_BROKERS:-localhost:9092}
//!   warehouse:
//!     clickhouse:                            # ClickHouseStoreConfig
//!       shards:
//!         - { replicas: ["http://ch-0-0:8123", "http://ch-0-1:8123"] }
//!   registry:
//!     schema_registry:                       # SchemaRegistryStoreConfig
//!       url: ${SCHEMA_REGISTRY_URL:?schema registry required}
//! source:
//!   store: cluster
//!   kafka:                                   # KafkaSourceConfig
//!     topic: orders
//!     group_id: orders-etl                   # required (no default)
//! deserializer:
//!   store: registry
//!   avro: {}                                 # AvroFormatConfig (confluent mode)
//! sink:
//!   store: warehouse
//!   clickhouse:                              # ClickHouseSinkConfig
//!     table: orders_local
//! admin: { listen: 0.0.0.0:9090 }           # /metrics, /healthz, /readyz
//! metrics: { exporter: prometheus }
//! custom:
//!   redact:                                  # the program's own type
//!     fields: [email, phone]
//!     salt: ${REDACT_SALT:?redaction salt required}
//! ```
//!
//! Interpolation runs on the raw text before parsing. See
//! `interpolate_with` for the exact semantics of `${VAR}`,
//! `${VAR:-default}`, `${VAR:?message}`, `${file:/path}`, and `$$`.
//!
//! Every framework section here is `#[non_exhaustive]`. Build a config with
//! [`PipelineConfig::new`] or [`PipelineConfig::new_multi_sink`], a
//! [`PipelineSection`] with [`PipelineSection::new`], and the optional
//! sections with `default()`, then assign the fields you are setting; a key
//! added later arrives as a new default and existing code keeps compiling.
//!
//! # Example
//!
//! ```
//! use spate_core::config::PipelineConfig;
//!
//! let cfg = PipelineConfig::from_str(r#"
//! pipeline: { name: demo }
//! source: { memory: {} }
//! sink: { memory: {} }
//! "#).unwrap();
//!
//! assert_eq!(cfg.pipeline.name, "demo");
//! assert_eq!(cfg.pipeline.io_threads, 2);                    // default
//! assert_eq!(cfg.checkpoint.max_pending_batches, 1024);      // default
//! assert_eq!(cfg.source.component_type(), "memory");
//! ```

pub(crate) mod chunk;
mod component;
mod duration;
mod error;
mod feed;
mod interpolate;
mod policy;
pub mod redact;
mod reserved;
mod secret;
mod sink;
mod url_rule;

pub use component::{ComponentConfig, SectionPath};
pub use duration::{DurationBounds, DurationBoundsError, check_duration};
pub use error::ConfigError;
pub use feed::FeedSection;
pub use policy::ErrorPolicyWire;
pub use reserved::{Denylist, ReservedKeyError};
pub use secret::Secret;
pub use sink::SinkSection;
pub use url_rule::{UrlRule, UrlRuleError};

/// Re-export of `yaml_serde`'s `Value`, the opaque body a [`ComponentConfig`]
/// carries.
///
/// INV-6 exemption: `yaml_serde` is a 0.x crate, and a component body is a
/// YAML document. This type and the source of [`ConfigError::Parse`] come from
/// it, so a breaking `yaml_serde` release is a breaking release of this crate.
pub use serde_yaml::Value as YamlValue;

use crate::feed::memory;
use bytesize::ByteSize;
use component::decode_at;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Write a `ByteSize` as its byte count. Its own `Serialize` rounds to one
/// decimal place, and the sink overlay round-trips each pool block through
/// its serde form.
pub(crate) fn ser_byte_size_exact<S: serde::Serializer>(
    size: &ByteSize,
    s: S,
) -> Result<S::Ok, S::Error> {
    s.serialize_u64(size.as_u64())
}

/// The ceiling on a duration the runtime adds to a clock reading. A day is far
/// above any working value, and keeps the sum inside `Instant`'s range.
const ONE_DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// `checkpoint.interval`. The commit loop adds it to a clock reading.
const COMMIT_INTERVAL: DurationBounds =
    DurationBounds::at_least(Duration::from_millis(100)).at_most(ONE_DAY);

/// `checkpoint.drain_timeout`. The controller adds it to a clock reading.
const DRAIN_TIMEOUT: DurationBounds =
    DurationBounds::at_least(Duration::from_nanos(1)).at_most(ONE_DAY);

/// `checkpoint.drain_timeout` with a feed that hands back. Its source stops
/// reading [`STOP_RESERVE`](crate::feed::STOP_RESERVE) before the drain
/// deadline, so a timeout no longer than that leaves it no time to read.
pub(crate) const HANDING_BACK_DRAIN_TIMEOUT: DurationBounds =
    DurationBounds::above(crate::feed::STOP_RESERVE).at_most(ONE_DAY);

/// Root of a pipeline's configuration file.
///
/// One process runs one pipeline; one file configures one process.
///
/// Construct with [`PipelineConfig::new`], or
/// [`PipelineConfig::new_multi_sink`] for a `sinks:` map, and set the optional
/// fields. The struct is `#[non_exhaustive]` so new sections can be added
/// without breaking callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PipelineConfig {
    /// Identity and thread budget.
    pub pipeline: PipelineSection,
    /// The admin server carrying `/metrics`, `/healthz` and `/readyz`.
    #[serde(default)]
    pub admin: AdminSection,
    /// In-flight budget and pause/resume hysteresis.
    #[serde(default)]
    pub backpressure: BackpressureSection,
    /// Watermark commit policy.
    #[serde(default)]
    pub checkpoint: CheckpointSection,
    /// Exporter selection and observability knobs.
    #[serde(default)]
    pub metrics: MetricsSection,
    /// The source component (opaque body). It may name a store with
    /// `store:` beside its kind key.
    #[serde(deserialize_with = "component::deserialize_source")]
    pub source: ComponentConfig,
    /// Optional deserializer component (opaque body). Sources that emit
    /// ready-made records need none. It may name a store with `store:`
    /// beside its format key.
    #[serde(default, deserialize_with = "component::deserialize_deserializer")]
    pub deserializer: Option<ComponentConfig>,
    /// Single sink, sugar for the common one-sink case, addressed as
    /// `"default"`. Mutually exclusive with `sinks`. Resolve its backend via
    /// [`sink_config`](Self::sink_config).
    #[serde(default)]
    pub sink: Option<SinkSection>,
    /// Named sinks for a multi-sink split: a `name -> section` map, each a
    /// [`SinkSection`] like `sink:`. Mutually exclusive with `sink`. Resolve a
    /// backend via [`sink_config`](Self::sink_config).
    #[serde(default)]
    pub sinks: Option<BTreeMap<String, SinkSection>>,
    /// The work feed a feed-reading source reads, and the keys every feed
    /// backend shares. `None` hands the source no feed.
    #[serde(default)]
    pub feed: Option<FeedSection>,
    /// Named lookup tables: a `name -> section` map, each section selecting
    /// a table kind with one key. Code takes an entry with
    /// [`Pipeline::claim_lookup`](crate::pipeline::Pipeline::claim_lookup),
    /// and reading it from this field does not claim it. Starting a pipeline
    /// with an entry nothing claimed fails. Add one in code with
    /// [`with_lookup`](Self::with_lookup).
    #[serde(default)]
    pub lookups: Option<BTreeMap<String, ComponentConfig>>,
    /// Named stores: a `name -> section` map, each section selecting a
    /// store kind with one key and holding that system's connection
    /// settings. The `source`, `deserializer`, sink and `feed` sections, and
    /// a sink's `encoder:` block, name one with `store:` beside their kind
    /// key, and a connector reads it
    /// through [`ComponentConfig::store_of`]. Code reaches a store from
    /// elsewhere with
    /// [`Pipeline::claim_store`](crate::pipeline::Pipeline::claim_store).
    /// Starting a pipeline with a store that no section names and no code
    /// claimed fails. Add one in code with [`with_store`](Self::with_store).
    #[serde(default)]
    pub stores: Option<BTreeMap<String, ComponentConfig>>,
    /// The program's own settings: a `name -> body` map the framework never
    /// reads. Not public, so a body is read only through
    /// [`Pipeline::claim_custom`](crate::pipeline::Pipeline::claim_custom),
    /// which records the claim. Add one in code with
    /// [`with_custom`](Self::with_custom).
    #[serde(default)]
    pub(crate) custom: Option<BTreeMap<String, CustomBody>>,
    /// The sink names [`with_encoder`](Self::with_encoder) was given that the
    /// config does not declare, which [`validate`](Self::validate) refuses.
    #[serde(skip)]
    pub(crate) unplaced_encoders: Vec<String>,
}

/// Identity and thread budget (`pipeline:`).
///
/// Construct with [`PipelineSection::new`] and set the optional fields. The
/// struct is `#[non_exhaustive]` so new knobs can be added without breaking
/// callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct PipelineSection {
    /// The name of the pipeline. It is the `pipeline` label of every metric. It
    /// cannot be blank.
    pub name: String,
    /// How many pipeline threads run. The minimum is 1. If it is not set, the
    /// number comes from the CPUs that the process can use. Set it in a
    /// container that has no CPU limit. See [Threads](https://spate.kainth.dev/docs/user/deployment/tuning#threads-pipelinethreads-vs-pipelineio_threads).
    #[serde(default)]
    pub threads: Option<usize>,
    /// How many threads the I/O runtime has. The minimum is 1. The sinks write
    /// on these threads, and the admin server runs on them. Increase it if
    /// these threads use all their CPU time. If `threads` is not set, more I/O
    /// threads can leave fewer pipeline threads.
    #[serde(default = "default_io_threads")]
    pub io_threads: usize,
    /// `compact` keeps each pipeline thread on one core. Use it only if the
    /// process has cores of its own. See
    /// [Pinning](https://spate.kainth.dev/docs/user/deployment/tuning#pinning-pipelinepinning).
    #[serde(default)]
    pub pinning: PinningMode,
}

impl PipelineSection {
    /// A section named `name`. Every other field starts at its YAML default.
    ///
    /// ```
    /// use spate_core::config::PipelineSection;
    ///
    /// let mut pipeline = PipelineSection::new("orders");
    /// pipeline.io_threads = 4;
    ///
    /// assert_eq!(pipeline.name, "orders");
    /// assert_eq!(pipeline.threads, None);
    /// ```
    #[must_use]
    pub fn new(name: impl Into<String>) -> PipelineSection {
        PipelineSection {
            name: name.into(),
            threads: None,
            io_threads: default_io_threads(),
            pinning: PinningMode::default(),
        }
    }
}

/// How pipeline threads are pinned to cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum PinningMode {
    /// `none`: no pinning (default). Correct choice unless the pod has
    /// exclusive cores (Kubernetes static CPU manager + Guaranteed QoS).
    #[default]
    None,
    /// Pin thread *i* to core *i*.
    Compact,
}

/// Watermark commit policy (`checkpoint:`).
///
/// Construct with [`CheckpointSection::default`] and set the fields. The
/// struct is `#[non_exhaustive]` so new knobs can be added without breaking
/// callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct CheckpointSection {
    /// How often the pipeline commits its progress to the source. After a
    /// crash, the source sends the records since the last commit again, so a
    /// shorter interval means fewer of them. The pipeline also sends partial
    /// chunks to the sinks at this interval. From `100ms` to `1day`.
    #[serde(with = "humantime_serde")]
    pub interval: Duration,
    /// How many batches of one partition can wait for an acknowledgment. The
    /// minimum is 1. At the limit, the pipeline takes no more records from that
    /// partition. A lower limit means that fewer records come again after a
    /// failure. See [The checkpoint
    /// ceiling](https://spate.kainth.dev/docs/user/concepts/backpressure#the-checkpoint-ceiling).
    pub max_pending_batches: usize,
    /// How long a stop or a rebalance waits for the sinks to complete their
    /// writes. Set it below the `terminationGracePeriodSeconds` of the pod. It
    /// must be more than `0s`, or more than `5s` with some feeds, and at most
    /// `1day`. See [Graceful
    /// shutdown](https://spate.kainth.dev/docs/user/guides/graceful-shutdown).
    #[serde(with = "humantime_serde")]
    pub drain_timeout: Duration,
    /// How long a partition can wait behind a failed batch before the pipeline
    /// fails. After a restart, the source sends the records again. A [seeded S3
    /// run](https://spate.kainth.dev/docs/user/connectors/sources/s3#seeded-runs)
    /// does not fail, and can end without these records. Decrease it to restart
    /// sooner after such a failure. It must be more than `0s`. See
    /// [Checkpointing](https://spate.kainth.dev/docs/user/deployment/tuning#checkpointing-checkpoint).
    #[serde(with = "humantime_serde")]
    pub stalled_fail_after: Duration,
}

impl Default for CheckpointSection {
    fn default() -> Self {
        CheckpointSection {
            interval: Duration::from_secs(5),
            max_pending_batches: 1024,
            drain_timeout: Duration::from_secs(25),
            stalled_fail_after: Duration::from_secs(120),
        }
    }
}

/// In-flight budget and hysteresis (`backpressure:`).
///
/// Construct with [`BackpressureSection::default`] and set the fields. The
/// struct is `#[non_exhaustive]` so new knobs can be added without breaking
/// callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct BackpressureSection {
    /// How much data the pipeline can hold before the sinks write it. Increase
    /// it if the sinks have larger batches or more writes at the same time. It
    /// must be more than 0. See [Sizing the
    /// budget](https://spate.kainth.dev/docs/user/concepts/backpressure#sizing-the-budget).
    pub max_inflight_bytes: ByteSize,
    /// The sources pause when this fraction of `max_inflight_bytes` is in use.
    /// With a lower value, they pause sooner. It cannot be more than 1.
    pub high_ratio: f64,
    /// The sources can continue when the data in use decreases to this fraction
    /// of `max_inflight_bytes`. With a lower value, each pause is longer. It
    /// must be more than 0 and less than `high_ratio`.
    pub low_ratio: f64,
    /// The minimum time that a source stays paused because of
    /// `max_inflight_bytes` or a full queue. A pause that a full queue causes
    /// can end sooner. Increase this time if the sources pause and continue too
    /// frequently. It is also how long a partition can stay at
    /// `checkpoint.max_pending_batches` before its source pauses. See
    /// [Backpressure](https://spate.kainth.dev/docs/user/concepts/backpressure).
    #[serde(with = "humantime_serde")]
    pub min_pause: Duration,
}

impl Default for BackpressureSection {
    fn default() -> Self {
        BackpressureSection {
            max_inflight_bytes: ByteSize::mib(256),
            high_ratio: 0.8,
            low_ratio: 0.5,
            min_pause: Duration::from_millis(500),
        }
    }
}

/// The HTTP server carrying `/metrics`, `/healthz` and `/readyz` (`admin:`).
///
/// One server serves all three. The probes answer regardless of
/// [`MetricsSection::exporter`]. `/metrics` is served only where this
/// pipeline's own handle renders an exposition. `exporter: none` leaves it a
/// 404, and so does a recorder another library installed first, which this
/// pipeline records into but cannot render.
///
/// Construct with [`AdminSection::default`] and set the fields. The struct is
/// `#[non_exhaustive]` so new knobs can be added without breaking callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct AdminSection {
    /// The address of the server for `/metrics`, `/healthz` and `/readyz`. With
    /// `none`, there is no server. With port `0`, the system selects a free
    /// port, and the log shows it. The server has no authentication. See
    /// [Docker](https://spate.kainth.dev/docs/user/deployment/docker#probes-and-the-admin-server).
    #[serde(deserialize_with = "listen_or_none")]
    pub listen: Option<SocketAddr>,
}

impl Default for AdminSection {
    fn default() -> Self {
        AdminSection {
            listen: Some(SocketAddr::from(([0, 0, 0, 0], 9090))),
        }
    }
}

/// Deserialize a bind address or the literal `none`.
///
/// Takes the value through a visitor rather than through `String` so that a
/// YAML null (`~`, `null`, or a bare `listen:`) reports the two accepted
/// spellings instead of a type mismatch against an intermediate this key does
/// not otherwise have.
fn listen_or_none<'de, D>(de: D) -> Result<Option<SocketAddr>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;

    const EXPECTING: &str = r#"a socket address or "none""#;

    impl serde::de::Visitor<'_> for Visitor {
        type Value = Option<SocketAddr>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(EXPECTING)
        }

        fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Self::Value, E> {
            if text == "none" {
                return Ok(None);
            }
            text.parse()
                .map(Some)
                .map_err(|_| E::invalid_value(serde::de::Unexpected::Str(text), &EXPECTING))
        }
    }

    de.deserialize_any(Visitor)
}

/// Exporter selection and observability knobs (`metrics:`).
///
/// Construct with [`MetricsSection::default`] and set the fields. The struct
/// is `#[non_exhaustive]` so new knobs can be added without breaking callers.
#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct MetricsSection {
    /// `prometheus` serves the metrics at `/metrics` on the admin server. With
    /// `none`, the pipeline installs no exporter, and `/metrics` answers 404.
    /// See
    /// [Monitoring](https://spate.kainth.dev/docs/user/deployment/monitoring#the-exporter-and-the-admin-server).
    pub exporter: MetricsExporter,
    /// Adds the series that have a `partition` label. Set it to `true` to see
    /// each partition separately. The number of series increases with the
    /// number of partitions. `spate_source_lag_records` always has the label.
    pub per_partition_detail: bool,
    /// Where `spate_e2e_latency_seconds` starts. `ingest` is the time when the
    /// record comes to the end of the operator chain. `event` is the event time
    /// of the record. Use `event` to include the time before the pipeline read
    /// the record. It is correct only if the clock of the producer is correct.
    pub e2e_basis: E2eBasis,
}

impl Default for MetricsSection {
    fn default() -> Self {
        MetricsSection {
            exporter: MetricsExporter::Prometheus,
            per_partition_detail: false,
            e2e_basis: E2eBasis::Ingest,
        }
    }
}

/// Metrics exporter selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MetricsExporter {
    /// Prometheus scrape endpoint on the admin server (default).
    #[default]
    Prometheus,
    /// Installs no recorder, so handles record into one the process already
    /// has, or nowhere.
    None,
}

/// Which timestamp anchors end-to-end latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum E2eBasis {
    /// Framework ingest time, immune to producer clock skew (default).
    #[default]
    Ingest,
    /// Record event time (e.g. Kafka message timestamp). Measures true
    /// pipeline lag but is sensitive to upstream clocks. A batch in
    /// which no record has an event time is aged from ingest instead.
    Event,
}

fn default_io_threads() -> usize {
    2
}

/// Tag a component with the section it sits in, so its error paths read the
/// same whether the config was parsed or built in code.
fn labelled(
    mut component: ComponentConfig,
    section: impl Into<Cow<'static, str>>,
) -> ComponentConfig {
    component.set_section(section);
    component
}

/// The `sinks:` section's key.
const SINKS: &str = "sinks";

/// The `lookups:` section's key.
pub(crate) const LOOKUPS: &str = "lookups";

/// The `stores:` section's key.
pub(crate) const STORES: &str = "stores";

/// The `custom:` section's key.
pub(crate) const CUSTOM: &str = "custom";

/// One `custom:` entry's body, which only the program's own code reads.
#[derive(PartialEq, Deserialize)]
#[serde(transparent)]
pub(crate) struct CustomBody(YamlValue);

// Hand-written: the body can hold interpolated credentials.
impl fmt::Debug for CustomBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        redact::yaml(&self.0).fmt(f)
    }
}

/// Every section of `$cfg` that may name a store, through `$iter`,
/// `$components` and `$backend` (`iter`/`components`/`backend` for shared
/// borrows, `iter_mut`/`components_mut`/`backend_mut` for mutable ones). One
/// list, so a section added later reaches the name check, the attach and the
/// claims alike.
macro_rules! store_sections {
    ($cfg:expr, $iter:ident, $values:ident, $components:ident, $backend:ident, $($borrow:tt)+) => {
        std::iter::once($($borrow)+ $cfg.source)
            .chain($cfg.deserializer.$iter())
            .chain($cfg.sink.$iter().flat_map(SinkSection::$components))
            .chain(
                $cfg.sinks
                    .$iter()
                    .flat_map(|sinks| sinks.$values())
                    .flat_map(SinkSection::$components),
            )
            .chain($cfg.feed.$iter().map(FeedSection::$backend))
    };
}

/// The position of the entry `name` in the map section `section`, which the
/// entry's error paths start from.
pub(crate) fn section_entry(section: &str, name: &str) -> String {
    format!("{section}.{name}")
}

impl PipelineConfig {
    /// A config for one source and one sink, the `sink:` form. Every optional
    /// section starts at its YAML default, and the sink is addressed as
    /// `"default"` by [`sink_config`](Self::sink_config).
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    /// use std::time::Duration;
    ///
    /// let mut pipeline = PipelineSection::new("orders");
    /// pipeline.io_threads = 4;
    ///
    /// let mut cfg = PipelineConfig::new(
    ///     pipeline,
    ///     ComponentConfig::new("memory", YamlValue::Mapping(Default::default())),
    ///     ComponentConfig::new("memory", YamlValue::Mapping(Default::default())),
    /// );
    /// cfg.checkpoint.interval = Duration::from_secs(10);
    /// cfg.validate()?;
    ///
    /// assert_eq!(cfg.sink_config("default")?.component_type(), "memory");
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn new(
        pipeline: PipelineSection,
        source: ComponentConfig,
        sink: ComponentConfig,
    ) -> PipelineConfig {
        let sink = SinkSection::new(labelled(sink, "sink"));
        Self::assemble(pipeline, source, Some(sink), None)
    }

    /// A config for one source and a map of named sinks, the `sinks:` form.
    /// Every optional section starts at its YAML default, and each name
    /// addresses its sink through [`sink_config`](Self::sink_config).
    ///
    /// The map is not checked here. [`validate`](Self::validate) rejects an
    /// empty map, an empty name, and the reserved name `"sink"`, and so does
    /// building or running a pipeline from the config.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    /// use std::collections::BTreeMap;
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let sinks = BTreeMap::from([
    ///     ("eu".to_owned(), ComponentConfig::new("memory", body())),
    ///     ("us".to_owned(), ComponentConfig::new("memory", body())),
    /// ]);
    ///
    /// let cfg = PipelineConfig::new_multi_sink(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     sinks,
    /// );
    /// cfg.validate()?;
    ///
    /// assert_eq!(cfg.sink_names(), ["eu", "us"]);
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn new_multi_sink(
        pipeline: PipelineSection,
        source: ComponentConfig,
        sinks: BTreeMap<String, ComponentConfig>,
    ) -> PipelineConfig {
        let sinks = sinks
            .into_iter()
            .map(|(name, sink)| {
                let section = section_entry(SINKS, &name);
                (name, SinkSection::new(labelled(sink, section)))
            })
            .collect();
        Self::assemble(pipeline, source, None, Some(sinks))
    }

    /// The same config with a deserializer component, tagged with its
    /// section the way the constructors tag the source and the sink.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_deserializer(ComponentConfig::new("json", body()));
    ///
    /// assert_eq!(
    ///     cfg.deserializer.as_ref().map(ComponentConfig::component_type),
    ///     Some("json")
    /// );
    /// ```
    #[must_use]
    pub fn with_deserializer(mut self, deserializer: ComponentConfig) -> PipelineConfig {
        self.deserializer = Some(labelled(deserializer, "deserializer"));
        self
    }

    /// The same config with the lookup table `name` declared, tagged with its
    /// section as the loader tags a `lookups:` entry. A second call with the
    /// same name replaces the entry.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_lookup("geo", ComponentConfig::new("ip", body()));
    ///
    /// let geo = &cfg.lookups.as_ref().expect("declared")["geo"];
    /// assert_eq!(geo.path().invalid("url", "is required").to_string(),
    ///     "lookups.geo.ip.url: is required");
    /// ```
    #[must_use]
    pub fn with_lookup(mut self, name: &str, table: ComponentConfig) -> PipelineConfig {
        let table = labelled(table, section_entry(LOOKUPS, name));
        self.lookups
            .get_or_insert_default()
            .insert(name.to_owned(), table);
        self
    }

    /// The same config with the store `name` declared, tagged with its
    /// section as the loader tags a `stores:` entry. A second call with the
    /// same name replaces the entry. Each section naming `name` with
    /// [`ComponentConfig::with_store_name`] gets the store attached.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("kafka", body()).with_store_name("events"),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_store("events", ComponentConfig::new("kafka", body()));
    ///
    /// let events = cfg.source.store_of("kafka")?;
    /// assert_eq!(events.path().invalid("brokers", "is required").to_string(),
    ///     "stores.events.kafka.brokers: is required");
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn with_store(mut self, name: &str, store: ComponentConfig) -> PipelineConfig {
        let store = labelled(store, section_entry(STORES, name));
        self.stores
            .get_or_insert_default()
            .insert(name.to_owned(), store);
        self.attach_stores();
        self
    }

    /// The same config with the `encoder:` block of the sink `sink` set,
    /// tagged with its section as the loader tags one: `sink.encoder` for
    /// the single sink, addressed as `"default"`, and `sinks.<name>.encoder`
    /// for a `sinks:` entry. It replaces a block the file set, and a second
    /// call for the same sink replaces the block. Code reads it back with
    /// [`Pipeline::claim_encoder`](crate::pipeline::Pipeline::claim_encoder).
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, PipelineConfig, PipelineSection, YamlValue};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let cfg = PipelineConfig::new_multi_sink(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     [("out".to_owned(), ComponentConfig::new("memory", body()))].into(),
    /// )
    /// .with_encoder("out", ComponentConfig::new("lines", body()));
    ///
    /// assert!(cfg.validate().is_ok());
    /// ```
    ///
    /// A name the config does not declare as a sink is kept aside, and
    /// [`validate`](Self::validate) and
    /// [`Pipeline::from_config`](crate::pipeline::Pipeline::from_config)
    /// refuse the config.
    #[must_use]
    pub fn with_encoder(mut self, sink: &str, encoder: ComponentConfig) -> PipelineConfig {
        let label = format!("{}.encoder", self.sink_address(sink));
        let section = match (&mut self.sink, &mut self.sinks) {
            (_, Some(sinks)) => sinks.get_mut(sink),
            (Some(single), None) if sink == "default" => Some(single),
            _ => None,
        };
        match section {
            Some(section) => section.set_encoder(labelled(encoder, label)),
            None => self.unplaced_encoders.push(sink.to_owned()),
        }
        self
    }

    /// The same config with the `custom:` entry `name` set to `value`, read
    /// as the loader reads one. A second call with the same name replaces the
    /// entry. Code decodes it with
    /// [`Pipeline::claim_custom`](crate::pipeline::Pipeline::claim_custom).
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, MetricsExporter, PipelineConfig, PipelineSection, YamlValue};
    /// use spate_core::pipeline::Pipeline;
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let mut cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_custom("retries", YamlValue::from(3));
    /// cfg.admin.listen = None;
    /// cfg.metrics.exporter = MetricsExporter::None;
    /// let pipeline = Pipeline::from_config(cfg)?;
    ///
    /// assert_eq!(pipeline.claim_custom::<u32>("retries")?, 3);
    /// # Ok::<(), spate_core::pipeline::BuildError>(())
    /// ```
    #[must_use]
    pub fn with_custom(mut self, name: &str, value: YamlValue) -> PipelineConfig {
        self.custom
            .get_or_insert_default()
            .insert(name.to_owned(), CustomBody(value));
        self
    }

    /// Attach to each section that names a store the declared store of that
    /// name, and clear the attachment of a section whose store is not
    /// declared, which [`validate`](Self::validate) refuses.
    pub(crate) fn attach_stores(&mut self) {
        let shared: BTreeMap<&str, Arc<ComponentConfig>> = self
            .stores
            .iter()
            .flatten()
            .map(|(name, store)| (name.as_str(), Arc::new(store.clone())))
            .collect();
        for section in
            store_sections!(self, iter_mut, values_mut, components_mut, backend_mut, &mut)
        {
            let store = section
                .store_name()
                .and_then(|name| shared.get(name))
                .map(Arc::clone);
            section.attach_store(store);
        }
    }

    /// The names the `source`, `deserializer`, sink and `feed` sections, and
    /// each sink's `encoder:` block, give with `store:`, one per section that
    /// names one.
    pub(crate) fn named_stores(&self) -> impl Iterator<Item = &str> {
        store_sections!(self, iter, values, components, backend, &)
            .filter_map(ComponentConfig::store_name)
    }

    /// The one place the field list lives, so a section added later reaches
    /// both constructors. Callers pass exactly one of `sink`/`sinks`.
    fn assemble(
        pipeline: PipelineSection,
        source: ComponentConfig,
        sink: Option<SinkSection>,
        sinks: Option<BTreeMap<String, SinkSection>>,
    ) -> PipelineConfig {
        PipelineConfig {
            pipeline,
            admin: AdminSection::default(),
            backpressure: BackpressureSection::default(),
            checkpoint: CheckpointSection::default(),
            metrics: MetricsSection::default(),
            source: labelled(source, "source"),
            deserializer: None,
            sink,
            sinks,
            feed: None,
            lookups: None,
            stores: None,
            custom: None,
            unplaced_encoders: Vec::new(),
        }
    }

    /// Load from YAML text: interpolate `${VAR}` forms against the process
    /// environment and `${file:/path}` forms from the filesystem, parse, and
    /// validate.
    ///
    /// # Errors
    ///
    /// - [`ConfigError::Interpolation`] for a `${VAR}` or `${file:…}` form
    ///   that is malformed or unclosed, or substitutes a value with a line
    ///   break. Also for a `${VAR}` form that names an unset variable, a
    ///   `${VAR:?message}` whose variable is unset or empty, and a
    ///   `${file:…}` form whose path is not absolute, whose file cannot be
    ///   read as UTF-8, or whose value is empty. A file value loses one
    ///   trailing newline before the line-break check.
    /// - [`ConfigError::Parse`] for YAML that does not match the schema,
    ///   including a component section that names no component or several.
    /// - Any error [`validate`](Self::validate) returns.
    // An inherent `from_str` (rather than `std::str::FromStr`) keeps the
    // call site `PipelineConfig::from_str(text)?` working without a trait
    // import, matching `from_path` beside it.
    #[expect(
        clippy::should_implement_trait,
        reason = "paired with from_path; no trait import required at call sites"
    )]
    pub fn from_str(text: &str) -> Result<Self, ConfigError> {
        let interpolated = interpolate::interpolate(text)?;
        Self::parse_interpolated(&interpolated)
    }

    /// Load from a YAML file (read, interpolate, parse, validate).
    ///
    /// # Errors
    ///
    /// [`ConfigError::Io`] when the file cannot be read or is not UTF-8, and
    /// otherwise as [`from_str`](Self::from_str).
    pub fn from_path(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_owned(),
            source,
        })?;
        Self::from_str(&text)
    }

    fn parse_interpolated(text: &str) -> Result<Self, ConfigError> {
        let de = serde_yaml::Deserializer::from_str(text);
        let mut cfg: PipelineConfig = serde_path_to_error::deserialize(de).map_err(|e| {
            let path = e.path().to_string();
            let source = e.into_inner();
            let source = match redact::error_message(&source.to_string()) {
                Cow::Borrowed(_) => source,
                Cow::Owned(message) => serde::de::Error::custom(message),
            };
            ConfigError::Parse { path, source }
        })?;
        cfg.source.set_section("source");
        if let Some(sink) = cfg.sink.as_mut() {
            sink.set_section("sink");
        }
        if let Some(sinks) = cfg.sinks.as_mut() {
            for (name, sink) in sinks.iter_mut() {
                sink.set_section(section_entry(SINKS, name));
            }
        }
        if let Some(deser) = cfg.deserializer.as_mut() {
            deser.set_section("deserializer");
        }
        for (name, table) in cfg.lookups.iter_mut().flatten() {
            table.set_section(section_entry(LOOKUPS, name));
        }
        for (name, store) in cfg.stores.iter_mut().flatten() {
            store.set_section(section_entry(STORES, name));
        }
        cfg.attach_stores();
        cfg.validate()?;
        Ok(cfg)
    }

    /// Cross-field validation, run automatically by the loaders. Public so
    /// programmatically built configs (tests, `spate-test`) get the same
    /// checks. `Pipeline::from_config` refuses a config built in code on
    /// every rule here except two: a `checkpoint.interval` under 100ms, and a
    /// `feed.location`, a `feed.store` or an in-range `feed.settling_window`
    /// on a `memory` feed, which the runtime leaves to the feed it was given.
    /// A `feed.settling_window` out of its range gets the range text there.
    ///
    /// # Errors
    ///
    /// Returns the first refusal:
    ///
    /// - [`ConfigError::Validation`] for an empty `pipeline.name`, a pipeline,
    ///   checkpoint or backpressure value out of its range, both or neither
    ///   of `sink:` and `sinks:`, an empty `sinks:` map, an empty or reserved
    ///   sink name, an empty lookup, store or `custom:` entry name, a `feed.settling_window`
    ///   out of its range, a `feed.location` or `feed.settling_window` on a
    ///   `memory` feed, and an encoder set with
    ///   [`with_encoder`](Self::with_encoder) for a sink the config does not
    ///   declare.
    /// - [`ConfigError::Component`] for a `chunk:` key inside a component or
    ///   encoder body, for a malformed `chunk`, `queue`, `batch`, `inflight`,
    ///   `retry` or `breaker` block on any declared sink, for a `store:`
    ///   naming no declared store, for a store named on a lookup or a store,
    ///   and for a `feed.store` on a
    ///   `memory` feed.
    pub fn validate(&self) -> Result<(), ConfigError> {
        // The commit loop fires once `interval` has passed since the last
        // commit, so an interval below a poll cycle commits on nearly every
        // loop.
        // A floor keeps sub-100ms intervals from hammering the source's
        // offset store for no durability gain. The sink write is the
        // durability boundary, not the checkpoint.
        const COMMIT_INTERVAL_FLOOR: DurationBounds =
            DurationBounds::at_least(Duration::from_millis(100));
        if let Err(e) = check_duration(self.checkpoint.interval, COMMIT_INTERVAL_FLOOR) {
            return Err(ConfigError::Validation(format!(
                "checkpoint.interval: {e}: the commit loop fires every interval, so \
                 sub-100ms intervals hammer the source's offset store without \
                 improving durability"
            )));
        }
        if let Some(feed) = &self.feed
            && feed.backend().component_type() == memory::COMPONENT_TYPE
        {
            memory::refuse_section_keys(feed)?;
        }
        self.validate_at_start()
    }

    /// Every rule of [`validate`](Self::validate) but two, for a config built
    /// in code. Test fixtures commit every 20ms, so the `checkpoint.interval`
    /// floor is left out. The runtime asks the feed it was given about a
    /// `memory` section's keys through `Feed::check_section`.
    pub(crate) fn validate_at_start(&self) -> Result<(), ConfigError> {
        let fail = |msg: String| Err(ConfigError::Validation(msg));

        if self.pipeline.name.trim().is_empty() {
            return fail("pipeline.name: must not be empty".into());
        }
        if self.pipeline.io_threads == 0 {
            return fail("pipeline.io_threads: must be at least 1".into());
        }
        if self.pipeline.threads == Some(0) {
            return fail("pipeline.threads: must be at least 1 when set".into());
        }
        // Raised to a day, an interval under the floor passes here.
        if let Err(e) = check_duration(self.checkpoint.interval.max(ONE_DAY), COMMIT_INTERVAL) {
            return fail(format!("checkpoint.interval: {e}"));
        }
        if self.checkpoint.max_pending_batches == 0 {
            return fail("checkpoint.max_pending_batches: must be at least 1".into());
        }
        if let Err(e) = check_duration(self.checkpoint.drain_timeout, DRAIN_TIMEOUT) {
            return fail(format!("checkpoint.drain_timeout: {e}"));
        }
        if self.checkpoint.stalled_fail_after.is_zero() {
            return fail("checkpoint.stalled_fail_after: must be greater than zero".into());
        }
        let backpressure = &self.backpressure;
        crate::backpressure::check_budget(
            backpressure.max_inflight_bytes.as_u64(),
            backpressure.high_ratio,
            backpressure.low_ratio,
        )
        .map_err(ConfigError::Validation)?;
        match (&self.sink, &self.sinks) {
            (Some(_), Some(_)) => {
                return fail("set exactly one of `sink:` or `sinks:`, not both".into());
            }
            (None, None) => {
                return fail("a `sink:` or `sinks:` section is required".into());
            }
            (None, Some(map)) if map.is_empty() => {
                return fail("sinks: must not be empty".into());
            }
            _ => {}
        }
        if let Some(sinks) = &self.sinks {
            for name in sinks.keys() {
                if name.is_empty() {
                    return fail("sinks: a sink name must not be empty".into());
                }
                // "default" maps to the historical component="sink" metric
                // label, so a sink literally named "sink" would merge its
                // series with the default's.
                if name == "sink" {
                    return fail(
                        "the sink name \"sink\" is reserved (it is the default \
                         sink's metric label); rename the `sinks:` entry"
                            .into(),
                    );
                }
            }
        }
        if self.lookup_names().any(str::is_empty) {
            return fail("lookups: a lookup name must not be empty".into());
        }
        if self.store_names().any(str::is_empty) {
            return fail("stores: a store name must not be empty".into());
        }
        if self.custom_names().any(str::is_empty) {
            return fail("custom: an entry name must not be empty".into());
        }
        if let Some(name) = self.unplaced_encoders.first() {
            return fail(format!(
                "with_encoder: no sink named {name:?} (configured: {:?})",
                self.sink_names()
            ));
        }
        self.reject_bad_store_names()?;
        self.reject_body_chunk()?;
        self.reject_bad_settling_window()?;
        // Resolve every declared sink's framework blocks now, so a malformed
        // block is rejected at load, including for a `sinks:` entry this
        // binary never installs (nothing later would resolve it).
        for (name, section) in self.sink_sections() {
            section.check(&self.sink_address(name))?;
        }
        Ok(())
    }

    /// Reject a `store:` naming no declared store, and one on a section that
    /// takes none: a lookup or a store. Only code can set the second, since
    /// the file refuses `store:` beside those sections' kind keys.
    fn reject_bad_store_names(&self) -> Result<(), ConfigError> {
        for section in store_sections!(self, iter, values, components, backend, &) {
            if let Some(name) = section.store_name()
                && let Err(message) = named_entry(self.stores.as_ref(), "store", name)
            {
                return Err(section.store_error(message));
            }
        }
        let others = self
            .lookups
            .iter()
            .flat_map(BTreeMap::values)
            .chain(self.stores.iter().flat_map(BTreeMap::values));
        for section in others {
            if section.store_name().is_some() {
                return Err(section.store_error("this section takes no `store`"));
            }
        }
        Ok(())
    }

    /// Reject a `chunk:` key inside any component body. The name is
    /// reserved, so no component reads it from its body; a sink that decodes
    /// no body would otherwise ignore it.
    fn reject_body_chunk(&self) -> Result<(), ConfigError> {
        let sinks = self
            .sink_sections()
            .flat_map(|(_, section)| section.components());
        let components = std::iter::once(&self.source)
            .chain(self.deserializer.as_ref())
            .chain(self.feed.as_ref().map(FeedSection::backend))
            .chain(self.lookups.iter().flat_map(BTreeMap::values))
            .chain(self.stores.iter().flat_map(BTreeMap::values))
            .chain(sinks);
        for component in components {
            if component.has_body_key("chunk") {
                return Err(component.path().invalid(
                    "chunk",
                    "is reserved, and no component reads it from its body",
                ));
            }
        }
        Ok(())
    }

    /// Every declared sink section with its name, `"default"` for `sink:`.
    fn sink_sections(&self) -> impl Iterator<Item = (&str, &SinkSection)> {
        let single = self.sink.iter().map(|s| ("default", s));
        let named = self.sinks.iter().flatten().map(|(n, s)| (n.as_str(), s));
        single.chain(named)
    }

    /// Reject a `feed.settling_window` outside 20 s to 24 h: shorter than the
    /// longest gap between the end check's reads, or long enough to overflow
    /// a deadline. It passes an in-range window on the in-process feed, which
    /// refuses any window itself.
    fn reject_bad_settling_window(&self) -> Result<(), ConfigError> {
        const SETTLING_WINDOW: DurationBounds =
            DurationBounds::at_least(crate::feed::END_CHECK_INTERVAL).at_most(ONE_DAY);
        let Some(feed) = &self.feed else {
            return Ok(());
        };
        let Some(window) = feed.settling_window else {
            return Ok(());
        };
        check_duration(window, SETTLING_WINDOW)
            .map_err(|e| ConfigError::Validation(format!("feed.settling_window: {e}")))
    }

    /// The backend component for the sink named `name`. The single-sink
    /// `sink:` form is addressed as `"default"`. A connector factory calls
    /// this once per sink to build it.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Validation`] if no sink is configured under `name`.
    pub fn sink_config(&self, name: &str) -> Result<&ComponentConfig, ConfigError> {
        self.sink_section(name).map(SinkSection::backend)
    }

    /// The `deserializer:` section, for a pipeline that needs one to build
    /// its format.
    ///
    /// ```
    /// use spate_core::config::PipelineConfig;
    ///
    /// let cfg = PipelineConfig::from_str(
    ///     "pipeline: { name: demo }\n\
    ///      source: { memory: {} }\n\
    ///      deserializer: { json: {} }\n\
    ///      sink: { memory: {} }\n",
    /// )?;
    /// assert_eq!(cfg.deserializer_config()?.component_type(), "json");
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Validation`] if the config has no `deserializer:`
    /// section.
    pub fn deserializer_config(&self) -> Result<&ComponentConfig, ConfigError> {
        self.deserializer
            .as_ref()
            .ok_or_else(|| ConfigError::Validation("no deserializer configured".into()))
    }

    /// The section for the sink named `name`, framework keys included.
    pub(crate) fn sink_section(&self, name: &str) -> Result<&SinkSection, ConfigError> {
        if let Some(sinks) = &self.sinks {
            sinks.get(name).ok_or_else(|| {
                let known: Vec<&str> = sinks.keys().map(String::as_str).collect();
                ConfigError::Validation(format!("no sink named {name:?} (configured: {known:?})"))
            })
        } else if name == "default" {
            self.sink
                .as_ref()
                .ok_or_else(|| ConfigError::Validation("no sink configured".into()))
        } else {
            Err(ConfigError::Validation(format!(
                "no sink named {name:?}: this pipeline configures a single `sink:` \
                 (address it as \"default\")"
            )))
        }
    }

    /// Where the sink named `name` sits in the config, for an error about it:
    /// `sink` for the single `sink:` form, `sinks.<name>` otherwise. A sink
    /// installed in code under a name the config does not declare reads as a
    /// `sinks:` entry.
    pub(crate) fn sink_address(&self, name: &str) -> Cow<'static, str> {
        if self.sinks.is_none() && name == "default" {
            Cow::Borrowed("sink")
        } else {
            Cow::Owned(section_entry(SINKS, name))
        }
    }

    /// The `lookups:` entry `name`.
    pub(crate) fn lookup_section(&self, name: &str) -> Result<&ComponentConfig, ConfigError> {
        named_entry(self.lookups.as_ref(), "lookup", name).map_err(ConfigError::Validation)
    }

    /// The declared lookup names, sorted.
    pub(crate) fn lookup_names(&self) -> impl Iterator<Item = &str> {
        entry_names(self.lookups.as_ref())
    }

    /// The `stores:` entry `name`.
    pub(crate) fn store_section(&self, name: &str) -> Result<&ComponentConfig, ConfigError> {
        named_entry(self.stores.as_ref(), "store", name).map_err(ConfigError::Validation)
    }

    /// The declared store names, sorted.
    pub(crate) fn store_names(&self) -> impl Iterator<Item = &str> {
        entry_names(self.stores.as_ref())
    }

    /// The `custom:` entry `name` decoded as `T`, with errors under
    /// `custom.<name>`.
    pub(crate) fn custom_entry<T: DeserializeOwned>(&self, name: &str) -> Result<T, ConfigError> {
        let body = named_entry(self.custom.as_ref(), "custom entry", name)
            .map_err(ConfigError::Validation)?;
        decode_at(&body.0, SectionPath::at(section_entry(CUSTOM, name)), None)
    }

    /// The declared `custom:` entry names, sorted.
    pub(crate) fn custom_names(&self) -> impl Iterator<Item = &str> {
        entry_names(self.custom.as_ref())
    }

    /// The configured sink names, sorted. A single-sink config reports
    /// `["default"]`.
    #[must_use]
    pub fn sink_names(&self) -> Vec<String> {
        match &self.sinks {
            Some(sinks) => sinks.keys().cloned().collect(),
            None => vec!["default".to_string()],
        }
    }
}

/// The entry `name` of a name-keyed section (`lookups:`, `stores:`,
/// `custom:`), or the refusal that names it and lists the declared names.
fn named_entry<'a, V>(
    entries: Option<&'a BTreeMap<String, V>>,
    what: &str,
    name: &str,
) -> Result<&'a V, String> {
    entries
        .and_then(|entries| entries.get(name))
        .ok_or_else(|| {
            let known: Vec<&str> = entry_names(entries).collect();
            format!("no {what} named {name:?} (configured: {known:?})")
        })
}

/// The names of a name-keyed section, sorted.
fn entry_names<V>(entries: Option<&BTreeMap<String, V>>) -> impl Iterator<Item = &str> {
    entries
        .into_iter()
        .flat_map(BTreeMap::keys)
        .map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
pipeline: { name: demo }
source: { memory: {} }
sink: { memory: {} }
"#;

    /// `Debug` on the whole pipeline config prints no connector value.
    #[test]
    fn pipeline_config_debug_never_prints_component_values() {
        let cfg = PipelineConfig::from_str(
            "pipeline: { name: demo }\n\
             source: { kafka: { rdkafka: { sasl.password: hunter2 } } }\n\
             stores: { sr: { schema_registry: { url: https://sr, password: hunter2 } } }\n\
             deserializer: { store: sr, avro: {} }\n\
             sink: { clickhouse: { password: hunter2 } }\n\
             lookups: { geo: { ip: { token: hunter2 } } }\n",
        )
        .unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("sasl.password"), "{printed}");
    }

    #[test]
    fn minimal_config_applies_documented_defaults() {
        let cfg = PipelineConfig::from_str(MINIMAL).unwrap();
        assert_eq!(cfg.pipeline.name, "demo");
        assert_eq!(cfg.pipeline.threads, None);
        assert_eq!(cfg.pipeline.io_threads, 2);
        assert_eq!(cfg.pipeline.pinning, PinningMode::None);
        assert_eq!(cfg.checkpoint.interval, Duration::from_secs(5));
        assert_eq!(cfg.checkpoint.max_pending_batches, 1024);
        assert_eq!(cfg.checkpoint.drain_timeout, Duration::from_secs(25));
        assert_eq!(cfg.checkpoint.stalled_fail_after, Duration::from_secs(120));
        assert_eq!(cfg.backpressure.max_inflight_bytes, ByteSize::mib(256));
        assert_eq!(cfg.backpressure.high_ratio, 0.8);
        assert_eq!(cfg.backpressure.low_ratio, 0.5);
        assert_eq!(cfg.backpressure.min_pause, Duration::from_millis(500));
        assert_eq!(cfg.metrics.exporter, MetricsExporter::Prometheus);
        assert!(!cfg.metrics.per_partition_detail);
        assert_eq!(cfg.metrics.e2e_basis, E2eBasis::Ingest);
        assert_eq!(
            cfg.admin.listen,
            Some(SocketAddr::from(([0, 0, 0, 0], 9090)))
        );
        assert!(cfg.deserializer.is_none());
    }

    /// `new` and the YAML defaults are two spellings of one config, so a
    /// section added to the struct has to reach both.
    #[test]
    fn new_matches_the_yaml_defaults() {
        let body = || YamlValue::Mapping(Default::default());
        assert_eq!(
            PipelineConfig::new(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", body()),
                ComponentConfig::new("memory", body()),
            ),
            PipelineConfig::from_str(MINIMAL).unwrap()
        );
    }

    /// `new_multi_sink` and the YAML defaults are two spellings of one config,
    /// so a section added to the struct has to reach both.
    #[test]
    fn new_multi_sink_matches_the_yaml_defaults() {
        let body = || YamlValue::Mapping(Default::default());
        let sinks = BTreeMap::from([
            ("eu".to_owned(), ComponentConfig::new("memory", body())),
            ("us".to_owned(), ComponentConfig::new("memory", body())),
        ]);
        let yaml = "
pipeline: { name: demo }
source: { memory: {} }
sinks:
  eu: { memory: {} }
  us: { memory: {} }
";
        assert_eq!(
            PipelineConfig::new_multi_sink(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", body()),
                sinks,
            ),
            PipelineConfig::from_str(yaml).unwrap()
        );
    }

    /// A deserializer added through `with_deserializer` carries the section
    /// tag the loader gives one, so the two spellings report the same error
    /// paths.
    #[test]
    fn with_deserializer_matches_the_yaml_form() {
        let body = || YamlValue::Mapping(Default::default());
        let yaml = "
pipeline: { name: demo }
source: { memory: {} }
deserializer: { json: {} }
sink: { memory: {} }
";
        assert_eq!(
            PipelineConfig::new(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", body()),
                ComponentConfig::new("memory", body()),
            )
            .with_deserializer(ComponentConfig::new("json", body())),
            PipelineConfig::from_str(yaml).unwrap()
        );
    }

    /// A constructed config passes the validation the loaders run, so `new`
    /// cannot produce one `from_str` would have rejected.
    #[test]
    fn a_constructed_config_validates() {
        let body = || YamlValue::Mapping(Default::default());
        PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            ComponentConfig::new("memory", body()),
        )
        .validate()
        .expect("the single-sink form validates");

        PipelineConfig::new_multi_sink(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            BTreeMap::from([("eu".to_owned(), ComponentConfig::new("memory", body()))]),
        )
        .validate()
        .expect("the multi-sink form validates");
    }

    #[test]
    fn admin_listen_takes_an_address_or_none() {
        let with = |admin: &str| {
            PipelineConfig::from_str(&format!(
                "pipeline: {{ name: demo }}\n{admin}\nsource: {{ memory: {{}} }}\n\
                 sink: {{ memory: {{}} }}\n"
            ))
        };

        let bound = with("admin: { listen: 127.0.0.1:7777 }").expect("an address parses");
        assert_eq!(
            bound.admin.listen,
            Some(SocketAddr::from(([127, 0, 0, 1], 7777)))
        );

        let off = with("admin: { listen: none }").expect("`none` parses");
        assert_eq!(off.admin.listen, None, "`none` asks for no server");

        // The error names the key and both accepted forms; without the path
        // a reader cannot tell which of several addresses in a file is wrong.
        let err = with("admin: { listen: 9090 }").expect_err("a bare port is not an address");
        let msg = err.to_string();
        assert!(msg.contains("admin.listen"), "{msg}");
        assert!(msg.contains(r#"a socket address or "none""#), "{msg}");

        // A YAML null is not a spelling of `none`. It has to say so in the
        // same terms as every other rejected value, or the one reader who
        // reaches for `~` gets a type error naming a type they never wrote.
        for null in [
            "admin: { listen: ~ }",
            "admin: { listen: null }",
            "admin:\n  listen:",
        ] {
            let msg = with(null)
                .expect_err("a null is not an address")
                .to_string();
            assert!(
                msg.contains(r#"a socket address or "none""#),
                "{null}: {msg}"
            );
        }
    }

    fn with_pinning(pinning: &str) -> Result<PipelineConfig, ConfigError> {
        PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo, pinning: {pinning} }}\n\
             source: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n"
        ))
    }

    /// The off value is `none`, as for every other key that turns a feature
    /// off, so `off` fails to load and the error lists the spelling to use.
    #[test]
    fn pinning_off_is_refused_naming_none() {
        let msg = with_pinning("off")
            .expect_err("`off` is not a pinning mode")
            .to_string();
        assert!(msg.contains("pipeline.pinning"), "{msg}");
        assert!(msg.contains("`none`"), "{msg}");
    }

    #[test]
    fn pinning_takes_none_or_compact() {
        for (value, expected) in [
            ("none", PinningMode::None),
            ("compact", PinningMode::Compact),
        ] {
            let cfg = with_pinning(value).unwrap_or_else(|e| panic!("`{value}`: {e}"));
            assert_eq!(cfg.pipeline.pinning, expected, "for `{value}`");
        }
    }

    /// The bind address is `admin.listen`, and `metrics` carries no address
    /// of its own. A file placing one there fails to load rather than parsing
    /// into a pipeline whose server is somewhere else.
    #[test]
    fn the_metrics_section_takes_no_bind_address() {
        let err = PipelineConfig::from_str(
            "pipeline: { name: demo }\nmetrics: { listen: 0.0.0.0:9090 }\n\
             source: { memory: {} }\nsink: { memory: {} }\n",
        )
        .expect_err("metrics carries no bind address");
        let msg = err.to_string();
        assert!(msg.contains("listen"), "{msg}");
    }

    fn load(sinks: &str) -> Result<PipelineConfig, String> {
        let yaml = format!("pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n{sinks}");
        PipelineConfig::from_str(&yaml).map_err(|e| e.to_string())
    }

    /// The six framework keys sit beside one backend key, and the backend's
    /// body reaches the connector without them.
    #[test]
    fn framework_keys_sit_beside_one_backend() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Body {
            table: String,
        }
        let cfg = load(
            "sink:\n  queue: { max_bytes: 8MiB }\n  chunk: { target_bytes: 512KiB }\n  \
             batch: { max_rows: 10 }\n  inflight: { max_per_shard: 4 }\n  \
             retry: { max_attempts: 3 }\n  breaker: { failure_threshold: 9 }\n  \
             fake: { table: events }\n",
        )
        .unwrap();
        let section = cfg.sink_section("default").unwrap();
        assert_eq!(
            section.declared(),
            ["queue", "chunk", "batch", "inflight", "retry", "breaker"]
        );
        let body: Body = cfg
            .sink_config("default")
            .unwrap()
            .deserialize_into()
            .unwrap();
        assert_eq!(body.table, "events");
        assert_eq!(
            cfg.sink_config("default").unwrap().path(),
            SectionPath::sink("fake")
        );
    }

    /// An `encoder:` block beside the component is one component section,
    /// labelled under its sink, and a body error names its key. A bare
    /// `encoder:` declares none.
    #[test]
    fn an_encoder_block_sits_beside_the_component() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Body {
            #[allow(dead_code)]
            delimiter: Option<String>,
        }
        let cfg = load("sink: { memory: {}, encoder: { lines: { delimiter: \";\" } } }\n").unwrap();
        let section = cfg.sink_section("default").unwrap();
        let encoder = section.encoder().expect("an encoder block");
        assert_eq!(encoder.component_type(), "lines");
        assert_eq!(encoder.path(), SectionPath::at("sink.encoder.lines"));
        assert_eq!(section.declared(), ["encoder"]);

        let cfg =
            load("sinks:\n  out: { memory: {}, encoder: { lines: { delimter: x } } }\n").unwrap();
        let encoder = cfg.sink_section("out").unwrap().encoder().expect("block");
        assert_eq!(encoder.path(), SectionPath::at("sinks.out.encoder.lines"));
        let err = encoder.deserialize_into::<Body>().unwrap_err().to_string();
        assert!(
            err.starts_with("sinks.out.encoder.lines.delimter: "),
            "{err}"
        );

        let cfg = load("sink: { memory: {}, encoder: }\n").unwrap();
        assert!(cfg.sink_section("default").unwrap().encoder().is_none());
    }

    /// An encoder block holds exactly one format, takes no `chunk:` in its
    /// body, and a scalar in its place fails without echoing the value.
    #[test]
    fn a_malformed_encoder_block_is_refused_at_load() {
        let err =
            load("sinks:\n  out: { memory: {}, encoder: { lines: {}, json: {} } }\n").unwrap_err();
        assert_eq!(
            err,
            "invalid configuration at `sinks.out`: sinks: encoder: the block must name exactly \
             one format beside `store`; found `lines`, `json` at line 4 column 3"
        );

        let err =
            load("sinks:\n  out: { memory: {}, encoder: { lines: { chunk: {} } } }\n").unwrap_err();
        assert_eq!(
            err,
            "sinks.out.encoder.lines.chunk: is reserved, and no component reads it from its body"
        );

        let err = load("sink: { memory: {}, encoder: hunter2 }\n").unwrap_err();
        assert!(err.contains("encoder: "), "{err}");
        assert!(!err.contains("hunter2"), "{err}");
    }

    /// `with_encoder` labels the block as the loader does, for the single
    /// sink and a `sinks:` entry, a block naming a store in code matches the
    /// file form, and a sink the config does not declare fails `validate`
    /// with the declared names.
    #[test]
    fn with_encoder_matches_the_yaml_form() {
        let body = || YamlValue::Mapping(Default::default());
        let single = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            ComponentConfig::new("memory", body()),
        )
        .with_encoder("default", ComponentConfig::new("lines", body()));
        let encoder = single.sink_section("default").unwrap().encoder().unwrap();
        assert_eq!(encoder.path(), SectionPath::at("sink.encoder.lines"));
        single.validate().expect("valid");

        let multi = |sink: &str| {
            PipelineConfig::new_multi_sink(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", body()),
                [("out".to_owned(), ComponentConfig::new("memory", body()))].into(),
            )
            .with_encoder(sink, ComponentConfig::new("lines", body()))
        };
        let cfg = multi("out");
        let encoder = cfg.sink_section("out").unwrap().encoder().unwrap();
        assert_eq!(encoder.path(), SectionPath::at("sinks.out.encoder.lines"));
        cfg.validate().expect("valid");

        let err = multi("nope").validate().unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: with_encoder: no sink named \"nope\" (configured: [\"out\"])"
        );

        let coded = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            ComponentConfig::new("memory", body()),
        )
        .with_encoder(
            "default",
            ComponentConfig::new("lines", body()).with_store_name("sr"),
        )
        .with_store("sr", ComponentConfig::new("schema_registry", body()));
        coded.validate().expect("valid");
        let filed = PipelineConfig::from_str(
            "pipeline: { name: demo }\n\
             stores: { sr: { schema_registry: {} } }\n\
             source: { memory: {} }\n\
             sink: { memory: {}, encoder: { store: sr, lines: {} } }\n",
        )
        .expect("loads");
        let encoder = |cfg: &PipelineConfig| {
            cfg.sink_section("default")
                .unwrap()
                .encoder()
                .unwrap()
                .clone()
        };
        assert_eq!(encoder(&coded), encoder(&filed));
        assert!(encoder(&coded).store().is_some(), "the store is attached");

        let err = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            ComponentConfig::new("memory", body()),
        )
        .with_encoder("out", ComponentConfig::new("lines", body()))
        .validate()
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: with_encoder: no sink named \"out\" (configured: [\"default\"])"
        );
    }

    /// A misspelled framework key reads as a second backend, so it is refused
    /// by name and never ignored.
    #[test]
    fn a_misspelled_framework_key_is_refused_as_a_second_backend() {
        let err = load("sinks:\n  eu: { fake: {}, batc: { max_rows: 1 } }\n").unwrap_err();
        assert!(err.contains("`sinks.eu`"), "{err}");
        assert!(
            err.contains(
                "a sink section must name exactly one backend beside `queue`, `chunk`, \
                 `batch`, `inflight`, `retry`, `breaker`, `store` and `encoder`; found `fake`, \
                 `batc`"
            ),
            "{err}"
        );
        let err = load("sink: { queue: { max_bytes: 1MiB } }\n").unwrap_err();
        assert!(err.contains("a sink section names no backend"), "{err}");
    }

    #[test]
    fn sink_chunk_block_parses_and_resolves() {
        let cfg =
            load("sink:\n  chunk: { target_bytes: 512KiB, encode_policy: fail }\n  memory: {}\n")
                .unwrap();
        let chunk = cfg
            .sink_section("default")
            .unwrap()
            .chunk("sink")
            .unwrap()
            .expect("chunk present");
        assert_eq!(chunk.target_bytes, 512 * 1024);
        assert_eq!(chunk.encode_policy, crate::error::ErrorPolicy::Fail);
    }

    /// A bare `chunk:` reads as the defaults, the same as `chunk: {}`.
    #[test]
    fn bare_chunk_key_resolves_to_the_defaults() {
        let cfg = load("sink:\n  chunk:\n  memory: {}\n").unwrap();
        let chunk = cfg
            .sink_section("default")
            .unwrap()
            .chunk("sink")
            .unwrap()
            .expect("chunk present");
        assert_eq!(chunk.target_bytes, 64 * 1024);
        assert_eq!(chunk.encode_policy, crate::error::ErrorPolicy::Skip);
    }

    /// A `chunk:` inside any component body is refused at load with the
    /// same text.
    #[test]
    fn chunk_inside_a_body_is_rejected() {
        let chunk = "chunk: { target_bytes: 64KiB }";
        for (sections, want) in [
            (
                format!("source: {{ memory: {{ {chunk} }} }}\nsink: {{ memory: {{}} }}\n"),
                "source.memory.chunk: is reserved, and no component reads it from its body",
            ),
            (
                format!(
                    "source: {{ memory: {{}} }}\ndeserializer: {{ json: {{ {chunk} }} }}\n\
                     sink: {{ memory: {{}} }}\n"
                ),
                "deserializer.json.chunk: is reserved, and no component reads it from its body",
            ),
            (
                format!(
                    "source: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
                     feed: {{ memory: {{ {chunk} }} }}\n"
                ),
                "feed.memory.chunk: is reserved, and no component reads it from its body",
            ),
            (
                format!("source: {{ memory: {{}} }}\nsinks:\n  eu: {{ capture: {{ {chunk} }} }}\n"),
                "sinks.eu.capture.chunk: is reserved, and no component reads it from its body",
            ),
            (
                format!(
                    "source: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
                     lookups: {{ geo: {{ ip: {{ {chunk} }} }} }}\n"
                ),
                "lookups.geo.ip.chunk: is reserved, and no component reads it from its body",
            ),
            (
                format!(
                    "source: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
                     stores: {{ main: {{ s3: {{ {chunk} }} }} }}\n"
                ),
                "stores.main.s3.chunk: is reserved, and no component reads it from its body",
            ),
        ] {
            let yaml = format!("pipeline: {{ name: demo }}\n{sections}");
            let err = PipelineConfig::from_str(&yaml).unwrap_err().to_string();
            assert_eq!(err, want);
        }
    }

    /// `validate` refuses a malformed framework block on a sink no code
    /// installs, and leaves a pool block's rules to install, where the
    /// connector's base is known.
    #[test]
    fn validate_checks_the_blocks_of_every_declared_sink() {
        for (block, want) in [
            (
                "queue: { max_bytes: 0 }",
                "sinks.cold.queue.max_bytes: must be greater than zero",
            ),
            (
                "queue: { bytes: 1MiB }",
                "sinks.cold.queue.bytes: unknown field `bytes`",
            ),
            (
                "batch: { max_rows: lots }",
                "sinks.cold.batch.max_rows: invalid type",
            ),
            (
                "inflight: { per_shard: 2 }",
                "sinks.cold.inflight.per_shard: unknown field",
            ),
            ("retry: { initial: soon }", "sinks.cold.retry.initial: "),
            ("breaker: 7", "sinks.cold.breaker: invalid type"),
        ] {
            let err = load(&format!(
                "sinks:\n  hot: {{ memory: {{}} }}\n  cold: {{ memory: {{}}, {block} }}\n"
            ))
            .unwrap_err();
            assert!(err.starts_with(want), "{block}: {err}");
        }
        // Below core's default `initial`, but a connector's base may set a
        // lower one, so only install can tell.
        load("sinks:\n  cold: { memory: {}, retry: { max: 50ms } }\n").expect("loads");
    }

    /// A `coordination:` section in any spelling fails at load, and the
    /// message does not echo a secret the section carried.
    #[test]
    fn a_coordination_key_fails_to_load() {
        let base = "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n";
        for section in [
            "coordination: ~\n",
            "coordination: {}\n",
            "coordination: { store: { nats: { servers: [\"nats://u:hunter2@n:4222\"], job: j } } }\n",
            "feed: { memory: {} }\ncoordination: { store: { memory: {} } }\n",
        ] {
            let err = PipelineConfig::from_str(&format!("{base}{section}"))
                .unwrap_err()
                .to_string();
            assert!(err.contains("unknown field"), "{section}: {err}");
            assert!(err.contains("coordination"), "{section}: {err}");
            assert!(!err.contains("hunter2"), "{section}: {err}");
        }
    }

    /// Pins that the loader parses a `feed:` section, with its error paths
    /// rooted at `feed`.
    #[test]
    fn feed_section_is_parsed() {
        let base = "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n";
        assert!(PipelineConfig::from_str(base).unwrap().feed.is_none());

        let cfg = PipelineConfig::from_str(&format!("{base}feed:\n  memory: {{}}\n")).unwrap();
        assert_eq!(
            cfg.feed.expect("section").backend().component_type(),
            "memory"
        );

        let err = PipelineConfig::from_str(&format!("{base}feed: {{ units_held: 2 }}\n"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("`feed`"), "{err}");
    }

    #[test]
    fn zero_target_bytes_in_yaml_is_rejected_at_load() {
        // `validate` resolves every declared sink chunk, so the loader itself
        // rejects it. "Rejected at load" in the reference docs is literal.
        let err = load("sink:\n  chunk: { target_bytes: 0B }\n  memory: {}\n").unwrap_err();
        assert_eq!(err, "sink.chunk.target_bytes: must be greater than zero");
    }

    #[test]
    fn malformed_chunk_on_a_sinks_entry_is_rejected_at_load_naming_the_entry() {
        // An entry must fail at load even if no binary ever installs it.
        let err = load(
            "sinks:\n  hot: { memory: {} }\n  cold:\n    chunk: { encode_policy: retry }\n    \
             memory: {}\n",
        )
        .unwrap_err();
        assert!(err.starts_with("sinks.cold.chunk.encode_policy: "), "{err}");
        let err =
            load("sinks:\n  cold:\n    chunk: { target_bytes: 0B }\n    memory: {}\n").unwrap_err();
        assert_eq!(
            err,
            "sinks.cold.chunk.target_bytes: must be greater than zero"
        );
    }

    #[test]
    fn full_design_doc_example_parses() {
        // The connector bodies below mirror the module-doc example and use the
        // real connector field names. spate-core has no dependency on the
        // connector crates, so this test only parses the framework layer.
        let yaml = r#"
pipeline: { name: orders, threads: 4, io_threads: 2 }
checkpoint: { interval: 5s, max_pending_batches: 1024 }
backpressure: { max_inflight_bytes: 256MiB }
source:
  kafka:
    brokers: ${KAFKA_BROKERS:-localhost:9092}
    topic: orders
    group_id: orders-etl
    rdkafka: { fetch.message.max.bytes: "1048576" }
stores:
  registry:
    schema_registry:
      url: "${SCHEMA_REGISTRY_URL:-http://sr:8081}"
deserializer:
  store: registry
  avro:
    mode: confluent
sink:
  batch: { max_rows: 500000, max_bytes: 128MiB, linger: 1s }
  inflight: { max_per_shard: 2 }
  retry: { initial: 100ms, max: 10s, multiplier: 2.0 }
  clickhouse:
    table: orders_local
    shards:
      - { replicas: ["http://ch-0-0:8123", "http://ch-0-1:8123"] }
      - { replicas: ["http://ch-1-0:8123", "http://ch-1-1:8123"] }
admin: { listen: 0.0.0.0:9090 }
metrics: { exporter: prometheus }
"#;
        let cfg = PipelineConfig::from_str(yaml).unwrap();
        assert_eq!(cfg.pipeline.threads, Some(4));
        assert_eq!(cfg.source.component_type(), "kafka");
        assert_eq!(cfg.deserializer.as_ref().unwrap().component_type(), "avro");
        assert_eq!(
            cfg.sink_config("default").unwrap().component_type(),
            "clickhouse"
        );

        // Interpolated default landed inside the opaque body, and the kafka
        // body carries the required group_id.
        #[derive(Debug, serde::Deserialize)]
        struct KafkaProbe {
            brokers: String,
            group_id: String,
            #[serde(flatten)]
            _rest: serde_yaml::Value,
        }
        let kafka: KafkaProbe = cfg.source.deserialize_into().unwrap();
        assert_eq!(kafka.brokers, "localhost:9092");
        assert_eq!(kafka.group_id, "orders-etl");

        // The deserializer's store body carries the interpolated URL, and
        // the clickhouse body carries its nested `shards` topology.
        #[derive(Debug, serde::Deserialize)]
        struct RegistryProbe {
            url: String,
        }
        let registry: RegistryProbe = cfg
            .deserializer
            .as_ref()
            .unwrap()
            .store_of("schema_registry")
            .unwrap()
            .deserialize_into()
            .unwrap();
        assert_eq!(registry.url, "http://sr:8081");

        #[derive(Debug, serde::Deserialize)]
        struct ChProbe {
            shards: Vec<ShardProbe>,
        }
        #[derive(Debug, serde::Deserialize)]
        struct ShardProbe {
            replicas: Vec<String>,
        }
        let ch: ChProbe = cfg
            .sink_config("default")
            .unwrap()
            .deserialize_into()
            .unwrap();
        assert_eq!(
            ch.shards[0].replicas,
            ["http://ch-0-0:8123", "http://ch-0-1:8123"]
        );
    }

    #[test]
    fn single_sink_resolves_as_default() {
        let cfg = PipelineConfig::from_str(MINIMAL).unwrap();
        assert_eq!(cfg.sink_names(), vec!["default".to_string()]);
        assert_eq!(
            cfg.sink_config("default").unwrap().component_type(),
            "memory"
        );
        assert!(cfg.sink_config("other").is_err());
    }

    /// `deserializer_config` hands back the section the config holds.
    #[test]
    fn deserializer_config_returns_the_declared_section() {
        let cfg = PipelineConfig::from_str(
            "pipeline: { name: demo }\n\
             source: { memory: {} }\n\
             deserializer: { json: {} }\n\
             sink: { memory: {} }\n",
        )
        .unwrap();
        let section = cfg.deserializer_config().unwrap();
        assert!(std::ptr::eq(section, cfg.deserializer.as_ref().unwrap()));
        assert_eq!(section.path(), SectionPath::deserializer("json"));
    }

    /// With no `deserializer:` section it refuses as `sink_config` does for a
    /// missing sink.
    #[test]
    fn deserializer_config_refuses_a_missing_section() {
        let cfg = PipelineConfig::from_str(MINIMAL).unwrap();
        let err = cfg.deserializer_config().unwrap_err();
        assert!(matches!(err, ConfigError::Validation(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid configuration: no deserializer configured"
        );
    }

    #[test]
    fn sinks_map_parses_and_resolves_by_name() {
        let yaml = r#"
pipeline: { name: demo }
source: { memory: {} }
sinks:
  type_a: { memory: {} }
  type_b: { memory: {} }
"#;
        let cfg = PipelineConfig::from_str(yaml).unwrap();
        assert_eq!(
            cfg.sink_names(),
            vec!["type_a".to_string(), "type_b".to_string()]
        );
        assert_eq!(
            cfg.sink_config("type_a").unwrap().component_type(),
            "memory"
        );
        assert_eq!(
            cfg.sink_config("type_b").unwrap().component_type(),
            "memory"
        );
        // The single-sink alias is not present in a `sinks:` config.
        assert!(cfg.sink_config("default").is_err());
    }

    #[test]
    fn sink_and_sinks_are_mutually_exclusive() {
        let both = r#"
pipeline: { name: demo }
source: { memory: {} }
sink: { memory: {} }
sinks:
  a: { memory: {} }
"#;
        assert!(matches!(
            PipelineConfig::from_str(both),
            Err(ConfigError::Validation(_))
        ));

        let neither = r#"
pipeline: { name: demo }
source: { memory: {} }
"#;
        assert!(matches!(
            PipelineConfig::from_str(neither),
            Err(ConfigError::Validation(_))
        ));

        let empty = r#"
pipeline: { name: demo }
source: { memory: {} }
sinks: {}
"#;
        assert!(matches!(
            PipelineConfig::from_str(empty),
            Err(ConfigError::Validation(_))
        ));
    }

    #[test]
    fn reserved_sink_names_are_rejected() {
        // "sink" is the default sink's metric label; a `sinks:` entry under
        // that name would merge its series with a default sink's.
        let reserved = r#"
pipeline: { name: demo }
source: { memory: {} }
sinks:
  sink: { memory: {} }
"#;
        assert!(matches!(
            PipelineConfig::from_str(reserved),
            Err(ConfigError::Validation(msg)) if msg.contains("reserved")
        ));

        let empty_name = r#"
pipeline: { name: demo }
source: { memory: {} }
sinks:
  "": { memory: {} }
"#;
        assert!(matches!(
            PipelineConfig::from_str(empty_name),
            Err(ConfigError::Validation(msg)) if msg == "sinks: a sink name must not be empty"
        ));
    }

    #[test]
    fn unknown_fields_are_rejected_at_every_typed_level() {
        for (yaml, field) in [
            (
                "pipeline: { name: x, bogus: 1 }\nsource: { m: {} }\nsink: { m: {} }",
                "bogus",
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { intervall: 5s }\nsource: { m: {} }\nsink: { m: {} }",
                "intervall",
            ),
            (
                "pipeline: { name: x }\nmetrics: { port: 9 }\nsource: { m: {} }\nsink: { m: {} }",
                "port",
            ),
            (
                "pipeline: { name: x }\nsource: { m: {} }\nsink: { m: {} }\nsinks: {}",
                "sinks",
            ),
        ] {
            let err = PipelineConfig::from_str(yaml).unwrap_err().to_string();
            assert!(err.contains(field), "expected `{field}` in error: {err}");
        }
    }

    #[test]
    fn parse_errors_carry_the_yaml_path() {
        let yaml = "pipeline: { name: x, io_threads: many }\nsource: { m: {} }\nsink: { m: {} }";
        let err = PipelineConfig::from_str(yaml).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("pipeline.io_threads"), "{text}");
    }

    /// A parse error keeps its path and position and does not quote the
    /// value, including an explicit tag inside a connector body.
    /// Regression for #764.
    #[test]
    fn parse_errors_omit_the_value() {
        for (yaml, path, expected) in [
            (
                "pipeline: { name: x }\ncheckpoint: { interval: hunter2 }\nsource: { m: {} }\nsink: { m: {} }",
                "checkpoint.interval",
                "expected a duration at line 2 column",
            ),
            (
                "pipeline: { name: x }\nsource: { m: {} }\nsink: { m: { password: !!int hunter2 } }",
                "sink.m.password",
                "expected an integer at line 3 column",
            ),
        ] {
            let err = PipelineConfig::from_str(yaml).unwrap_err();
            for shown in [err.to_string(), format!("{err:?}")] {
                assert!(!shown.contains("hunter2"), "{shown}");
                assert!(shown.contains(path), "{shown}");
                assert!(shown.contains(expected), "{shown}");
            }
        }
    }

    /// Pins each `validate` rule's whole message, each led by its key.
    #[test]
    fn validation_rules() {
        const TAIL: &str = "source: { m: {} }\nsink: { m: {} }";
        let floor = "checkpoint.interval: must be at least 100ms; found {}: the commit loop \
                     fires every interval, so sub-100ms intervals hammer the source's offset \
                     store without improving durability";
        let cases = [
            (
                "pipeline: { name: '  ' }",
                "pipeline.name: must not be empty".to_owned(),
            ),
            (
                "pipeline: { name: x, io_threads: 0 }",
                "pipeline.io_threads: must be at least 1".to_owned(),
            ),
            (
                "pipeline: { name: x, threads: 0 }",
                "pipeline.threads: must be at least 1 when set".to_owned(),
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { interval: 0s }",
                floor.replace("{}", "0s"),
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { interval: 50ms }",
                floor.replace("{}", "50ms"),
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { max_pending_batches: 0 }",
                "checkpoint.max_pending_batches: must be at least 1".to_owned(),
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { drain_timeout: 0s }",
                "checkpoint.drain_timeout: must be from 1ns to 1day; found 0s".to_owned(),
            ),
            (
                "pipeline: { name: x }\ncheckpoint: { stalled_fail_after: 0s }",
                "checkpoint.stalled_fail_after: must be greater than zero".to_owned(),
            ),
            (
                "pipeline: { name: x }\nbackpressure: { max_inflight_bytes: 0 }",
                "backpressure.max_inflight_bytes: must be greater than zero".to_owned(),
            ),
            (
                "pipeline: { name: x }\nbackpressure: { low_ratio: 0.9, high_ratio: 0.8 }",
                "backpressure ratios must satisfy 0 < `low_ratio` < `high_ratio` <= 1 \
                 (got low_ratio=0.9, high_ratio=0.8)"
                    .to_owned(),
            ),
            (
                "pipeline: { name: x }\nbackpressure: { low_ratio: 0.5, high_ratio: 0.5 }",
                "backpressure ratios must satisfy 0 < `low_ratio` < `high_ratio` <= 1 \
                 (got low_ratio=0.5, high_ratio=0.5)"
                    .to_owned(),
            ),
            (
                "pipeline: { name: x }\nbackpressure: { high_ratio: 1.5 }",
                "backpressure ratios must satisfy 0 < `low_ratio` < `high_ratio` <= 1 \
                 (got low_ratio=0.5, high_ratio=1.5)"
                    .to_owned(),
            ),
        ];
        for (head, want) in cases {
            let err = PipelineConfig::from_str(&format!("{head}\n{TAIL}"))
                .unwrap_err()
                .to_string();
            assert_eq!(err, format!("invalid configuration: {want}"), "{head}");
        }
        let no_sinks = "pipeline: { name: x }\nsource: { m: {} }\nsinks: {}";
        assert_eq!(
            PipelineConfig::from_str(no_sinks).unwrap_err().to_string(),
            "invalid configuration: sinks: must not be empty"
        );
    }

    /// Pins that `checkpoint.interval` and `checkpoint.drain_timeout` load at
    /// one day and are refused a nanosecond past it, naming the key.
    /// Regression for #1669.
    #[test]
    fn checkpoint_durations_are_refused_past_a_day() {
        let yaml = |key: &str, value: &str| {
            format!(
                "pipeline: {{ name: x }}\ncheckpoint: {{ {key}: {value} }}\n\
                 source: {{ m: {{}} }}\nsink: {{ m: {{}} }}"
            )
        };
        for key in ["interval", "drain_timeout"] {
            PipelineConfig::from_str(&yaml(key, "1day")).expect("a day loads");
            let err = PipelineConfig::from_str(&yaml(key, "1day 1ns"))
                .unwrap_err()
                .to_string();
            let from = if key == "interval" { "100ms" } else { "1ns" };
            assert!(
                err.ends_with(&format!(
                    "checkpoint.{key}: must be from {from} to 1day; found 1day 1ns"
                )),
                "{err}"
            );
        }
    }

    /// Pins the commit interval's floor at 100ms, inclusive and on the whole
    /// duration, and the refusal's whole text.
    #[test]
    fn checkpoint_interval_loads_at_its_floor_and_is_refused_a_nanosecond_under() {
        let yaml = |interval: &str| {
            format!(
                "pipeline: {{ name: x }}\ncheckpoint: {{ interval: {interval} }}\n\
                 source: {{ m: {{}} }}\nsink: {{ m: {{}} }}"
            )
        };
        let cfg = PipelineConfig::from_str(&yaml("100ms")).expect("the floor loads");
        assert_eq!(cfg.checkpoint.interval, Duration::from_millis(100));
        let err = PipelineConfig::from_str(&yaml("99ms 999us 999ns"))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid configuration: checkpoint.interval: must be at least 100ms; \
             found 99ms 999us 999ns: the commit loop fires every interval, so \
             sub-100ms intervals hammer the source's offset store without \
             improving durability"
        );
    }

    #[test]
    fn missing_required_sections_error_clearly() {
        let err = PipelineConfig::from_str("pipeline: { name: x }\nsink: { m: {} }")
            .unwrap_err()
            .to_string();
        assert!(err.contains("source"), "{err}");
        let err = PipelineConfig::from_str("source: { m: {} }\nsink: { m: {} }")
            .unwrap_err()
            .to_string();
        assert!(err.contains("pipeline"), "{err}");
    }

    #[test]
    fn interpolation_failures_surface_with_position() {
        let err = PipelineConfig::from_str("pipeline:\n  name: ${UNSET_VAR_FOR_TEST}\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("UNSET_VAR_FOR_TEST"), "{err}");
        assert!(err.contains("line 2"), "{err}");
    }

    /// A value read from a file stays out of a parse error, as one from the
    /// environment does.
    #[test]
    fn a_file_value_is_omitted_from_a_parse_error() {
        let (_file, form) = interpolate::secret_file(b"hunter2\n");
        let yaml = format!(
            "pipeline: {{ name: x }}\ncheckpoint: {{ interval: \"{form}\" }}\nsource: {{ m: {{}} }}\nsink: {{ m: {{}} }}"
        );
        let err = PipelineConfig::from_str(&yaml).unwrap_err();
        assert!(matches!(err, ConfigError::Parse { .. }), "{err}");
        for shown in [err.to_string(), format!("{err:?}")] {
            assert!(!shown.contains("hunter2"), "{shown}");
            assert!(shown.contains("checkpoint.interval"), "{shown}");
        }
    }

    #[test]
    fn from_str_reads_a_file_form_into_a_field() {
        let (_file, form) = interpolate::secret_file(b"from-a-file\n");
        let cfg = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: \"{form}\" }}\nsource: {{ m: {{}} }}\nsink: {{ m: {{}} }}\n"
        ))
        .unwrap();
        assert_eq!(cfg.pipeline.name, "from-a-file");
    }

    #[test]
    fn from_path_reads_interpolates_and_reports_io_errors() {
        use std::io::Write as _;
        let mut file = tempfile::NamedTempFile::new().unwrap();
        write!(
            file,
            "pipeline: {{ name: ${{FILE_TEST_NAME:-from-file}} }}\nsource: {{ m: {{}} }}\nsink: {{ m: {{}} }}\n"
        )
        .unwrap();
        let cfg = PipelineConfig::from_path(file.path()).unwrap();
        assert_eq!(cfg.pipeline.name, "from-file");

        let err = PipelineConfig::from_path(Path::new("/nonexistent/spate.yaml")).unwrap_err();
        assert!(matches!(err, ConfigError::Io { .. }));
        assert!(err.to_string().contains("/nonexistent/spate.yaml"));
    }

    #[test]
    fn equal_inputs_parse_to_equal_configs() {
        let a = PipelineConfig::from_str(MINIMAL).unwrap();
        let b = PipelineConfig::from_str(MINIMAL).unwrap();
        assert_eq!(a, b);
        let c = PipelineConfig::from_str(
            "pipeline: { name: other }\nsource: { m: {} }\nsink: { m: {} }",
        )
        .unwrap();
        assert_ne!(a, c);
    }

    /// A `sinks:` entry's errors start at `sinks.<name>`, whether the config
    /// was loaded or built in code.
    #[test]
    fn a_sinks_entry_path_names_the_entry() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct Body {
            topic: String,
        }
        let loaded = PipelineConfig::from_str(
            "pipeline: { name: demo }\nsource: { memory: {} }\nsinks:\n  eu: { fake: { topik: x } }\n",
        )
        .expect("loads");
        let built = PipelineConfig::new_multi_sink(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", YamlValue::Mapping(Default::default())),
            BTreeMap::from([(
                "eu".to_owned(),
                ComponentConfig::new("fake", serde_yaml::from_str("topik: x").expect("yaml")),
            )]),
        );
        for cfg in [loaded, built] {
            let sink = cfg.sink_config("eu").expect("declared");
            assert_eq!(
                sink.path()
                    .invalid("topic", "must not be empty")
                    .to_string(),
                "sinks.eu.fake.topic: must not be empty"
            );
            let err = sink.deserialize_into::<Body>().expect_err("unknown key");
            assert!(
                matches!(&err, ConfigError::Component { context, .. } if context == "sinks.eu.fake.topik"),
                "{err:?}"
            );
        }
    }
    /// A `lookups:` entry loaded from YAML and one added with `with_lookup`
    /// both report errors from `lookups.<name>.<kind>`.
    #[test]
    fn a_lookups_entry_path_names_the_entry() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct Body {
            url: String,
        }
        let loaded = PipelineConfig::from_str(&format!(
            "{MINIMAL}lookups:\n  geo: {{ ip: {{ urll: s3://b/geo/ }} }}\n"
        ))
        .expect("loads");
        let built = PipelineConfig::from_str(MINIMAL)
            .expect("loads")
            .with_lookup(
                "geo",
                ComponentConfig::new(
                    "ip",
                    serde_yaml::from_str("urll: s3://b/geo/").expect("yaml"),
                ),
            );
        for cfg in [loaded, built] {
            let geo = cfg.lookup_section("geo").expect("declared");
            assert_eq!(geo.component_type(), "ip");
            assert_eq!(
                geo.path().invalid("url", "is required").to_string(),
                "lookups.geo.ip.url: is required"
            );
            let err = geo.deserialize_into::<Body>().expect_err("unknown key");
            assert!(
                matches!(&err, ConfigError::Component { context, .. } if context == "lookups.geo.ip.urll"),
                "{err:?}"
            );
        }
    }

    /// No `lookups:` key and a bare `lookups:` both read as no section, and
    /// `lookups: {}` as an empty one.
    #[test]
    fn an_absent_bare_or_empty_lookups_section_loads() {
        for (section, want) in [("", None), ("lookups:\n", None), ("lookups: {}\n", Some(0))] {
            let cfg = PipelineConfig::from_str(&format!("{MINIMAL}{section}")).expect(section);
            assert_eq!(cfg.lookups.as_ref().map(BTreeMap::len), want, "{section:?}");
            assert_eq!(cfg.lookup_names().count(), 0, "{section:?}");
        }
    }

    /// An undeclared lookup is refused with the names that are declared.
    #[test]
    fn an_undeclared_lookup_lists_the_declared_names() {
        let cfg = PipelineConfig::from_str(&format!(
            "{MINIMAL}lookups:\n  geo: {{ ip: {{}} }}\n  asn: {{ ip: {{}} }}\n"
        ))
        .expect("loads");
        let err = cfg
            .lookup_section("goe")
            .expect_err("undeclared")
            .to_string();
        assert_eq!(
            err,
            "invalid configuration: no lookup named \"goe\" (configured: [\"asn\", \"geo\"])"
        );
    }

    /// Two stores, for the store tests.
    const STORES_YAML: &str = "stores:\n  events: { kafka: { brokers: k1 } }\n  \
                               warehouse: { clickhouse: { username: etl } }\n";

    /// `store:` beside the kind key on `source`, `deserializer`, `sink`, a
    /// `sinks:` entry, `feed` and a sink's `encoder:` block names a `stores:`
    /// entry, which each section carries, and sections naming one store share
    /// it. A section naming none has none.
    #[test]
    fn a_store_beside_the_kind_key_resolves_on_each_section() {
        let single = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\n{STORES_YAML}\
             source: {{ store: events, kafka: {{ topic: t }} }}\n\
             deserializer: {{ store: events, json: {{}} }}\n\
             sink: {{ store: warehouse, clickhouse: {{ table: t }}, \
                      encoder: {{ store: events, json: {{}} }} }}\n\
             feed: {{ store: events, kafka: {{}} }}\n"
        ))
        .expect("loads");
        let multi = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\n{STORES_YAML}\
             source: {{ memory: {{}} }}\n\
             sinks:\n  eu: {{ store: warehouse, clickhouse: {{}} }}\n  \
             us: {{ memory: {{}}, encoder: {{ store: warehouse, json: {{}} }} }}\n"
        ))
        .expect("loads");
        let encoder = |cfg: &PipelineConfig, sink: &str| {
            cfg.sink_section(sink)
                .expect("sink")
                .encoder()
                .expect("encoder")
                .clone()
        };
        let single_encoder = encoder(&single, "default");
        let us_encoder = encoder(&multi, "us");
        let feed = single.feed.as_ref().expect("feed").backend();
        let sink = single.sink_config("default").expect("sink");
        let deserializer = single.deserializer.as_ref().expect("deserializer");
        assert_eq!(deserializer.component_type(), "json");
        for (section, kind) in [
            (&single.source, "kafka"),
            (deserializer, "kafka"),
            (feed, "kafka"),
            (sink, "clickhouse"),
            (multi.sink_config("eu").expect("eu"), "clickhouse"),
            (&single_encoder, "kafka"),
            (&us_encoder, "clickhouse"),
        ] {
            let store = section.store().expect("a store is attached");
            assert_eq!(store.component_type(), kind);
            assert!(std::ptr::eq(store, section.store_of(kind).expect("kind")));
        }
        assert_eq!(
            single.source.store().expect("store").path(),
            SectionPath::at("stores.events.kafka")
        );
        assert_eq!(
            single.source.store(),
            feed.store(),
            "one store, two sections"
        );
        assert_eq!(multi.source.store(), None);
        assert_eq!(multi.sink_config("us").expect("us").store(), None);
        assert_eq!(
            single_encoder.store(),
            single.source.store(),
            "one store, the encoder and the source"
        );
        assert_eq!(
            single.named_stores().collect::<Vec<_>>(),
            ["events", "events", "warehouse", "events", "events"]
        );
        assert_eq!(
            multi.named_stores().collect::<Vec<_>>(),
            ["warehouse", "warehouse"]
        );
    }

    /// A null `store:` names no store, a non-string one fails to parse, and
    /// an empty one names no declared store.
    #[test]
    fn a_null_number_or_empty_store_name() {
        let load = |store: &str| {
            let yaml = format!("{MINIMAL}{STORES_YAML}").replace(
                "source: { memory: {} }",
                &format!("source: {{ store: {store}, memory: {{}} }}"),
            );
            PipelineConfig::from_str(&yaml)
        };
        let cfg = load("null").expect("a null store loads");
        assert_eq!(cfg.source.store_name(), None);

        let err = load("7").expect_err("a number is not a name");
        assert!(
            matches!(&err, ConfigError::Parse { path, .. } if path == "source"),
            "{err:?}"
        );
        assert!(err.to_string().contains("store: "), "{err}");

        let err = load("\"\"").expect_err("an empty name names no store");
        assert_eq!(
            err.to_string(),
            "source.store: no store named \"\" (configured: [\"events\", \"warehouse\"])"
        );
    }

    /// `store` beside a kind key is a store name, so a section whose one key
    /// is a kind named `store` names no backend, or no format on
    /// `deserializer:`, on every section that takes a store. The source and
    /// the deserializer refuse two kinds, and the source a store given as a
    /// map.
    #[test]
    fn a_kind_named_store_alone_names_no_backend() {
        let load = |sections: &str| {
            PipelineConfig::from_str(&format!("pipeline: {{ name: demo }}\n{sections}"))
                .map_err(|e| e.to_string())
        };
        for (sections, role) in [
            ("source: { store: {} }\nsink: { memory: {} }\n", "`source:`"),
            (
                "source: { memory: {} }\nsink: { store: {} }\n",
                "a sink section",
            ),
            (
                "source: { memory: {} }\nsink: { encoder: {} }\n",
                "a sink section",
            ),
            (
                "source: { memory: {} }\nsink: { memory: {} }\nfeed: { store: {} }\n",
                "`feed:`",
            ),
        ] {
            let err = load(sections).unwrap_err();
            assert!(err.contains(&format!("{role} names no backend")), "{err}");
        }

        let deserializer = |section: &str| {
            load(&format!(
                "source: {{ memory: {{}} }}\ndeserializer: {section}\nsink: {{ memory: {{}} }}\n"
            ))
            .unwrap_err()
        };
        let err = deserializer("{ store: {} }");
        assert!(err.contains("`deserializer:` names no format"), "{err}");
        let err = deserializer("{ json: {}, csv: {} }");
        assert!(
            err.contains(
                "`deserializer:` must name exactly one format beside `store`; found `json`, `csv`"
            ),
            "{err}"
        );

        let encoder = |block: &str| {
            load(&format!(
                "source: {{ memory: {{}} }}\nsink: {{ memory: {{}}, encoder: {block} }}\n"
            ))
            .unwrap_err()
        };
        assert_eq!(
            encoder("{ store: {} }"),
            "invalid configuration at `sink`: encoder: the block names no format; add one, e.g. \
             `json: {}`"
        );
        assert_eq!(
            encoder("{ json: {}, csv: {} }"),
            "invalid configuration at `sink`: encoder: the block must name exactly one format \
             beside `store`; found `json`, `csv`"
        );
        assert_eq!(
            encoder("{ store: [x], json: {} }"),
            "invalid configuration at `sink`: encoder: store: invalid type: sequence, expected a \
             string"
        );
        assert_eq!(
            encoder("{ 1: {} }"),
            "invalid configuration at `sink`: encoder: component type tag must be a string, e.g. \
             `kafka:`"
        );

        let err = load("source: { kafka: {}, memory: {} }\nsink: { memory: {} }\n").unwrap_err();
        assert!(
            err.contains(
                "`source:` must name exactly one backend beside `store`; found `kafka`, `memory`"
            ),
            "{err}"
        );
        let err = load("source: { store: { kafka: {} }, memory: {} }\nsink: { memory: {} }\n")
            .unwrap_err();
        assert!(
            err.contains("store: invalid type: map, expected a string"),
            "{err}"
        );
    }

    /// A null `deserializer:` and a missing one both name no deserializer.
    #[test]
    fn a_null_or_missing_deserializer_names_none() {
        let missing = PipelineConfig::from_str(MINIMAL).expect("loads");
        assert!(missing.deserializer.is_none());
        let null = PipelineConfig::from_str(&format!("{MINIMAL}deserializer: ~\n")).expect("loads");
        assert!(null.deserializer.is_none());
    }

    /// A `store:` naming no declared store fails at that section's `store`
    /// key, listing the declared stores, on every section that takes one.
    #[test]
    fn an_undeclared_store_fails_at_the_section_store_key() {
        for (sections, at) in [
            (
                "source: { store: event, memory: {} }\nsink: { memory: {} }\n",
                "source",
            ),
            (
                "source: { memory: {} }\nsink: { store: event, memory: {} }\n",
                "sink",
            ),
            (
                "source: { memory: {} }\nsinks: { eu: { store: event, memory: {} } }\n",
                "sinks.eu",
            ),
            (
                "source: { memory: {} }\nsink: { memory: {} }\nfeed: { store: event, queue: {} }\n",
                "feed",
            ),
            (
                "source: { memory: {} }\ndeserializer: { store: event, json: {} }\n\
                 sink: { memory: {} }\n",
                "deserializer",
            ),
            (
                "source: { memory: {} }\nsink: { memory: {}, encoder: { store: event, json: {} } }\n",
                "sink.encoder",
            ),
            (
                "source: { memory: {} }\n\
                 sinks: { eu: { memory: {}, encoder: { store: event, json: {} } } }\n",
                "sinks.eu.encoder",
            ),
        ] {
            let err = PipelineConfig::from_str(&format!(
                "pipeline: {{ name: demo }}\n{STORES_YAML}{sections}"
            ))
            .expect_err(at);
            assert!(
                matches!(&err, ConfigError::Component { context, .. } if *context == format!("{at}.store")),
                "{at}: {err:?}"
            );
            assert_eq!(
                err.to_string(),
                format!(
                    "{at}.store: no store named \"event\" (configured: [\"events\", \"warehouse\"])"
                )
            );
        }
    }

    /// An empty store name is refused at load.
    #[test]
    fn an_empty_store_name_is_refused() {
        let err =
            PipelineConfig::from_str(&format!("{MINIMAL}stores: {{ \"\": {{ kafka: {{}} }} }}\n"))
                .expect_err("an empty name");
        assert_eq!(
            err.to_string(),
            "invalid configuration: stores: a store name must not be empty"
        );
    }

    /// A `custom:` entry as the program's own code would type it.
    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Routing {
        default_sink: String,
        tenants: BTreeMap<String, String>,
    }

    fn with_routing(body: &str) -> PipelineConfig {
        PipelineConfig::from_str(&format!("{MINIMAL}custom: {{ routing: {body} }}\n"))
            .expect("a config with a custom section")
    }

    /// A `custom:` entry loads, and decodes into the program's own type.
    #[test]
    fn a_custom_entry_loads_and_decodes() {
        let cfg = with_routing("{ default_sink: eu, tenants: { acme: us } }");
        let routing: Routing = cfg.custom_entry("routing").expect("decodes");
        assert_eq!(
            routing,
            Routing {
                default_sink: "eu".into(),
                tenants: [("acme".into(), "us".into())].into(),
            }
        );
    }

    /// A key the program's type refuses is named under the entry's path.
    #[test]
    fn a_misspelt_custom_key_is_named_under_its_entry() {
        let cfg = with_routing("{ default_sink: eu, tennants: {} }");
        let err = cfg
            .custom_entry::<Routing>("routing")
            .expect_err("misspelt");
        assert_eq!(
            err.to_string(),
            "custom.routing.tennants: unknown field `tennants`, expected `default_sink` or `tenants`"
        );
    }

    /// A value a custom entry fails to decode is left out of the error.
    #[test]
    fn a_custom_decode_error_omits_the_value() {
        let cfg = PipelineConfig::from_str(&format!("{MINIMAL}custom: {{ retries: hunter2 }}\n"))
            .unwrap();
        let err = cfg.custom_entry::<u32>("retries").expect_err("a string");
        assert_eq!(
            err.to_string(),
            "custom.retries: invalid type: string, expected u32"
        );
    }

    /// `Debug` on a config shows a custom entry's keys and none of its values.
    #[test]
    fn custom_debug_shows_keys_and_hides_values() {
        let cfg = PipelineConfig::from_str(&format!(
            "{MINIMAL}custom: {{ redact: {{ salt: hunter2 }} }}\n"
        ))
        .unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("\"salt\""), "{printed}");
    }

    /// An empty custom entry name is refused at load.
    #[test]
    fn an_empty_custom_name_is_refused() {
        let err = PipelineConfig::from_str(&format!("{MINIMAL}custom: {{ \"\": 1 }}\n"))
            .expect_err("an empty name");
        assert_eq!(
            err.to_string(),
            "invalid configuration: custom: an entry name must not be empty"
        );
    }

    /// A custom entry set in code reads the same as the file that declares
    /// it, and a second call under one name replaces it.
    #[test]
    fn with_custom_matches_the_yaml_form() {
        let body = || YamlValue::Mapping(Default::default());
        let built = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()),
            ComponentConfig::new("memory", body()),
        )
        .with_custom("retries", YamlValue::from(1))
        .with_custom("retries", YamlValue::from(3));
        let loaded =
            PipelineConfig::from_str(&format!("{MINIMAL}custom: {{ retries: 3 }}\n")).unwrap();
        assert_eq!(built, loaded);
        assert_eq!(built.custom_entry::<u32>("retries").unwrap(), 3);
        assert_eq!(
            built
                .custom_entry::<bool>("retries")
                .unwrap_err()
                .to_string(),
            loaded
                .custom_entry::<bool>("retries")
                .unwrap_err()
                .to_string(),
        );
    }

    /// A `chunk:` key inside a store's body is refused at its path.
    #[test]
    fn a_chunk_inside_a_store_body_is_refused() {
        let err = PipelineConfig::from_str(&format!(
            "{MINIMAL}stores: {{ events: {{ kafka: {{ chunk: {{ target_bytes: 1KiB }} }} }} }}\n"
        ))
        .expect_err("chunk in a store");
        assert!(
            matches!(&err, ConfigError::Component { context, .. } if context == "stores.events.kafka.chunk"),
            "{err:?}"
        );
    }

    /// A config naming a store in code reads the same as the file that names
    /// it, store attached.
    #[test]
    fn with_store_matches_the_yaml_form() {
        let body = || YamlValue::Mapping(Default::default());
        let yaml = "
pipeline: { name: demo }
stores: { events: { kafka: {} } }
source: { store: events, memory: {} }
sink: { memory: {} }
";
        let built = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()).with_store_name("events"),
            ComponentConfig::new("memory", body()),
        )
        .with_store("events", ComponentConfig::new("kafka", body()));
        let loaded = PipelineConfig::from_str(yaml).unwrap();
        assert!(built.source.store().is_some());
        assert_eq!(built, loaded);
    }

    /// A second `with_store` under one name replaces the store each section
    /// naming it sees.
    #[test]
    fn a_replaced_store_reaches_every_section() {
        let body = || YamlValue::Mapping(Default::default());
        let cfg = PipelineConfig::new(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", body()).with_store_name("events"),
            ComponentConfig::new("memory", body()).with_store_name("events"),
        )
        .with_store("events", ComponentConfig::new("kafka", body()))
        .with_store("events", ComponentConfig::new("redpanda", body()));
        let sink = cfg.sink_config("default").expect("sink");
        for section in [&cfg.source, sink] {
            assert_eq!(
                section.store().map(ComponentConfig::component_type),
                Some("redpanda")
            );
        }
    }

    /// A section whose store name stops matching a declared store loses the
    /// store attached for the old name.
    #[test]
    fn a_stale_store_is_detached() {
        let mut cfg = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\n{STORES_YAML}\
             source: {{ store: events, memory: {{}} }}\nsink: {{ memory: {{}} }}\n"
        ))
        .expect("loads");
        assert!(cfg.source.store().is_some());
        cfg.source = cfg.source.clone().with_store_name("gone");
        cfg.attach_stores();
        assert_eq!(cfg.source.store(), None);
    }

    /// A store named in code on a section that takes none is refused at
    /// that section's `store` key. The file cannot name one there.
    #[test]
    fn a_store_on_a_section_that_takes_none_is_refused() {
        let body = || YamlValue::Mapping(Default::default());
        let base = || {
            PipelineConfig::new(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", body()),
                ComponentConfig::new("memory", body()),
            )
            .with_store("events", ComponentConfig::new("kafka", body()))
        };
        let named = || ComponentConfig::new("json", body()).with_store_name("events");
        for (cfg, at) in [
            (base().with_lookup("geo", named()), "lookups.geo.store"),
            (base().with_store("other", named()), "stores.other.store"),
        ] {
            let err = cfg.validate().expect_err(at);
            assert_eq!(
                err.to_string(),
                format!("{at}: this section takes no `store`")
            );
        }

        for yaml in [
            format!("{MINIMAL}lookups: {{ geo: {{ store: events, ip: {{}} }} }}\n"),
            format!("{MINIMAL}stores: {{ events: {{ store: other, kafka: {{}} }} }}\n"),
        ] {
            let err = PipelineConfig::from_str(&yaml).expect_err(&yaml);
            assert!(err.to_string().contains("found 2 keys"), "{yaml}: {err}");
        }
    }

    /// `Debug` on a config with stores, and on a section with a store
    /// attached, prints no store value.
    #[test]
    fn debug_never_prints_a_store_value() {
        let cfg = PipelineConfig::from_str(
            "pipeline: { name: demo }\n\
             stores: { events: { kafka: { rdkafka: { sasl.password: hunter2 } } } }\n\
             source: { store: events, kafka: {} }\n\
             sink: { memory: {}, encoder: { store: events, json: {} } }\n",
        )
        .unwrap();
        let encoder = cfg
            .sink_section("default")
            .unwrap()
            .encoder()
            .expect("declared");
        assert!(encoder.store().is_some(), "the store is attached");
        for printed in [
            format!("{cfg:?}"),
            format!("{:?}", cfg.source),
            format!("{encoder:?}"),
        ] {
            assert!(!printed.contains("hunter2"), "{printed}");
            assert!(printed.contains("sasl.password"), "{printed}");
        }
    }
}
