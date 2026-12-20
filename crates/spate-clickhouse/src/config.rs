//! Opaque-section configuration and the sink factory.
//!
//! The `sink: { clickhouse: { ... } }` YAML section deserializes into
//! [`ClickHouseSinkConfig`], and the `clickhouse` store it names into
//! [`ClickHouseStoreConfig`];
//! [`ClickHouseSinkBuilder::from_component_config`] validates both and
//! produces a [`ClickHouseSinkBuilder`] holding per-shard replica endpoints.
//! [`ClickHouseSinkBuilder::connect`] supplies
//! the row type and produces the runnable [`ClickHouseSink`], including its
//! writer.

use crate::codec::{BlockCodec, BlockMethod};
use crate::distributed;
use crate::encoder::ClickHouseFormatEncoder;
use crate::http::{Classed, StartupBound};
use crate::native::NativeSchema;
use crate::placement::Placement;
use crate::router::ClickHouseDistributedRouter;
use crate::schema::{self, RowSchema, SchemaError};
use crate::store::ClickHouseStoreConfig;
use crate::writer::{ClickHouseEndpoint, ClickHouseWriter};
use bytes::Bytes;
use rustls::ClientConfig;
use serde::{Deserialize, Deserializer, de};
use spate_core::config::{ComponentConfig, ConfigError, Secret, SectionPath, UrlRule, redact};
use spate_core::deser::RecFamily;
use spate_core::error::ConnectError;
use spate_core::sink::{
    FrameCodecFactory, REPLICAS_AT_ONCE, SinkBundle, SinkParts, SinkPoolConfig, SinkProbeFn,
    endpoint_probe,
};
use spate_core::task::try_at_once;
use spate_core::tls::{SystemRoots, TrustError};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

/// The sink's component type key, under `sink:` or a `sinks:` entry.
pub(crate) const COMPONENT_TYPE: &str = "clickhouse";

/// The component a startup error names, as in "the ClickHouse sink cannot
/// start".
const COMPONENT: &str = "ClickHouse sink";

/// The `clickhouse` sink section. The cluster and login come from the
/// `clickhouse` store the section names (see [`ClickHouseStoreConfig`]).
///
/// ```yaml
/// stores:
///   warehouse:
///     clickhouse:
///       shards:
///         - replicas: ["https://ch-0-0:8443", "https://ch-0-1:8443"]
///       username: default
///       password: ${CLICKHOUSE_PASSWORD}
/// sink:
///   store: warehouse
///   clickhouse:
///     table: orders_local            # or db.orders_local
///     send_timeout: 30s              # 0s turns a timeout off
///     end_timeout: 180s
///     startup_timeout: 30s
///     compression: lz4               # none | lz4 | zstd | zstd:<1-22>
///     settings: { insert_quorum: "auto" }   # extra per-insert settings
/// ```
///
/// Construct with [`ClickHouseSinkConfig::new`] and set the optional
/// fields. The struct is `#[non_exhaustive]` so new knobs can be added
/// without breaking callers.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClickHouseSinkConfig {
    /// Target table, optionally `database.table`-qualified.
    pub table: String,
    /// Default database for unqualified tables.
    #[serde(default)]
    pub database: Option<String>,
    /// Extra per-insert ClickHouse settings (beyond the deduplication
    /// settings this sink always sets). `user` and `password` are refused
    /// in any case: the store's `username` and `password` are the login.
    #[serde(default)]
    pub settings: BTreeMap<String, Secret>,
    /// How long one frame of an insert may take to reach the socket. `0s`
    /// turns the timeout off.
    #[serde(with = "humantime_serde", default = "default_send_timeout")]
    pub send_timeout: Duration,
    /// How long the server may take to finish an insert, materialized views
    /// included. `0s` turns the timeout off, and a write is then bounded only
    /// by the pipeline's `checkpoint.drain_timeout` at shutdown.
    #[serde(with = "humantime_serde", default = "default_end_timeout")]
    pub end_timeout: Duration,
    /// How long each request the sink sends a replica while it is built may
    /// take: the schema read, the settings check and the `distributed`
    /// queries. The `distributed` queries the sink sends again while it runs
    /// take it too, and each also ends at its share of the re-read's 30
    /// seconds, whichever comes first. `0s` turns the timeout off, and leaves
    /// the re-read's shares.
    #[serde(with = "humantime_serde", default = "default_startup_timeout")]
    pub startup_timeout: Duration,
    /// Transport compression of insert bodies. `lz4` by
    /// default (see [`ClickHouseCompression`]).
    #[serde(default)]
    pub compression: ClickHouseCompression,
    /// Insert wire format (see [`ClickHouseFormat`]). `rowbinary` by default;
    /// `native` selects the columnar block format.
    #[serde(default)]
    pub format: ClickHouseFormat,
    /// The `Distributed` table whose placement
    /// [`ClickHouseSink::router`] follows (see
    /// [`ClickHouseDistributedSection`]). Absent by default: no queries are
    /// sent for it, and the sink has no router of its own.
    #[serde(default)]
    pub distributed: Option<ClickHouseDistributedSection>,
}

/// The `INSERT` wire format.
///
/// ```yaml
/// sink:
///   clickhouse:
///     format: native   # rowbinary | native
/// ```
///
/// `rowbinary` (default) streams rows; `native` transposes each chunk into a
/// columnar block. Both are self-describing on the wire: `rowbinary` sends
/// `FORMAT RowBinaryWithNamesAndTypes` with a header naming each column and
/// its type, and a Native block carries the same per column, so the server
/// checks the schema on every insert rather than mapping bytes by position.
/// [`ClickHouseSink::encoder`] hands out the encoder that writes the
/// configured format.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ClickHouseFormat {
    /// Row-wise RowBinary (default).
    // Spelled as one word, as ClickHouse names the format.
    #[serde(rename = "rowbinary")]
    #[default]
    RowBinary,
    /// Columnar Native (self-describing blocks).
    Native,
}

impl ClickHouseFormat {
    /// The `FORMAT` keyword for the `INSERT` statement.
    fn keyword(self) -> &'static str {
        match self {
            ClickHouseFormat::RowBinary => "RowBinaryWithNamesAndTypes",
            ClickHouseFormat::Native => "Native",
        }
    }
}

/// Transport compression of insert bodies.
///
/// This is wire-level compression, unrelated to on-disk column `CODEC`s
/// declared in table DDL, which stay the caller's responsibility.
/// Deserialized from a scalar string:
///
/// ```yaml
/// compression: lz4         # none | lz4 | zstd | zstd:<1-22>
/// ```
///
/// `lz4` is fast and low-CPU (the default); `zstd`
/// trades CPU for a better ratio and accepts an explicit level (`zstd` alone
/// uses level 3). `none` disables compression.
///
/// Insert bodies are compressed on the pipeline threads: the sink's frame
/// codec ([`ClickHouseSink::frame_codec`]) turns each chunk into one
/// compressed block when the chunk seals, reusing one zstd context per
/// pipeline thread, and the writer sends the blocks with `decompress=1`. A
/// retry resends the stored blocks. Responses to the sink's own queries
/// arrive uncompressed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClickHouseCompression {
    /// No transport compression.
    None,
    /// LZ4 (default): fast, low CPU, moderate ratio.
    #[default]
    Lz4,
    /// ZSTD at the given level (`1..=22`): higher ratio, more CPU.
    Zstd(i32),
}

/// Default ZSTD level, matching the `clickhouse`/`zstd` crate default.
const ZSTD_DEFAULT_LEVEL: i32 = 3;

/// The ZSTD levels the sink accepts, from YAML and from a config built in code.
const ZSTD_LEVELS: std::ops::RangeInclusive<i32> = 1..=22;

impl FromStr for ClickHouseCompression {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(ClickHouseCompression::None),
            "lz4" => Ok(ClickHouseCompression::Lz4),
            "zstd" => Ok(ClickHouseCompression::Zstd(ZSTD_DEFAULT_LEVEL)),
            other => {
                let (lo, hi) = (ZSTD_LEVELS.start(), ZSTD_LEVELS.end());
                let raw = other.strip_prefix("zstd:").ok_or_else(|| {
                    format!("unknown compression: expected none, lz4, zstd, or zstd:<{lo}-{hi}>")
                })?;
                let level: i32 = raw.parse().map_err(|_| {
                    format!("invalid zstd level: expected an integer in [{lo}, {hi}]")
                })?;
                if !ZSTD_LEVELS.contains(&level) {
                    return Err(format!("zstd level must be in [{lo}, {hi}]"));
                }
                Ok(ClickHouseCompression::Zstd(level))
            }
        }
    }
}

impl<'de> Deserialize<'de> for ClickHouseCompression {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        // A scalar with an embedded level (`zstd:9`), so parse from the string
        // rather than deriving a tagged enum; serde attaches the field path.
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(de::Error::custom)
    }
}

impl ClickHouseSinkConfig {
    /// A config for `table`. Every other field starts at its YAML default.
    #[must_use]
    pub fn new(table: impl Into<String>) -> ClickHouseSinkConfig {
        ClickHouseSinkConfig {
            table: table.into(),
            database: None,
            settings: BTreeMap::new(),
            send_timeout: default_send_timeout(),
            end_timeout: default_end_timeout(),
            startup_timeout: default_startup_timeout(),
            compression: ClickHouseCompression::default(),
            format: ClickHouseFormat::default(),
            distributed: None,
        }
    }

    /// Deserialize and validate from the pipeline's opaque component section.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `clickhouse`, when it does not deserialize into this type, or when
    /// [`validate`](Self::validate) refuses it. Every error starts at the
    /// section's [`path`](ComponentConfig::path), such as
    /// `sinks.eu.clickhouse` for a `sinks:` entry named `eu`, or `clickhouse`
    /// for a section built with [`ComponentConfig::new`] and never placed in a
    /// pipeline config.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: ClickHouseSinkConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        cfg.validate_at(&section.path())?;
        Ok(cfg)
    }

    /// Checks the configuration rules: identifiers, the compression level,
    /// reserved settings and the login parameters in `settings`, and
    /// `distributed`. The store's rules are
    /// [`ClickHouseStoreConfig::validate`]'s. It builds no client.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first setting it refuses, starting
    /// at `sink.clickhouse`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_at(&SectionPath::sink(COMPONENT_TYPE))
    }

    /// [`validate`](Self::validate), with each error starting at `at`.
    fn validate_at(&self, at: &SectionPath) -> Result<(), ConfigError> {
        let table_parts: Vec<&str> = self.table.split('.').collect();
        if self.table.is_empty()
            || table_parts.len() > 2
            || !table_parts.iter().all(|p| is_identifier(p))
        {
            return Err(at.invalid(
                "table",
                format!(
                    "`{}` is not a valid (optionally database-qualified) identifier",
                    self.table
                ),
            ));
        }
        if let Some(db) = &self.database
            && !is_identifier(db)
        {
            return Err(at.invalid("database", format!("`{db}` is not a valid identifier")));
        }

        // Compression: the string parser bounds the level, and a config built
        // in code can hold `Zstd(level)` directly. The same bound here makes a
        // config built in code accept the levels YAML accepts.
        if let ClickHouseCompression::Zstd(level) = self.compression
            && !ZSTD_LEVELS.contains(&level)
        {
            return Err(at.invalid(
                "compression",
                format!(
                    "zstd level must be in [{}, {}] (got {level})",
                    ZSTD_LEVELS.start(),
                    ZSTD_LEVELS.end()
                ),
            ));
        }

        for denied in [crate::writer::RESERVED, crate::writer::LOGIN] {
            if let Err(e) = denied.check("settings", self.settings.keys()) {
                return Err(at.error(e.to_string()));
            }
        }

        if let Some(block) = &self.distributed {
            let parts: Vec<&str> = block.table.split('.').collect();
            if block.table.is_empty() || parts.len() > 2 || !parts.iter().all(|p| is_identifier(p))
            {
                return Err(at.invalid(
                    "distributed.table",
                    format!(
                        "`{}` is not a valid (optionally database-qualified) identifier",
                        block.table
                    ),
                ));
            }
            if let Some(url) = &block.endpoint {
                ENDPOINT
                    .check(url)
                    .map_err(|e| at.invalid("distributed.endpoint", e.to_string()))?;
            }
        }
        Ok(())
    }
}

/// One shard's replica endpoints, in a [`ClickHouseStoreConfig`].
///
/// Construct with [`ClickHouseShardSection::new`] and set the optional fields. The
/// struct is `#[non_exhaustive]` so new knobs can be added without breaking
/// callers.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClickHouseShardSection {
    /// HTTP(S) URLs of this shard's replicas. A URL with credentials or a
    /// query is rejected; the login goes in the store's `username` and
    /// `password`, and the database and settings in the sink's `database` and
    /// `settings`.
    pub replicas: Vec<String>,
}

// Hand-written: replica URLs can carry credentials. The destructure lists every
// field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for ClickHouseShardSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ClickHouseShardSection { replicas } = self;
        f.debug_struct("ClickHouseShardSection")
            .field(
                "replicas",
                &replicas.iter().map(|r| redact::url(r)).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl ClickHouseShardSection {
    /// A shard served by `replicas`.
    #[must_use]
    pub fn new(replicas: Vec<String>) -> ClickHouseShardSection {
        ClickHouseShardSection { replicas }
    }
}

/// The `distributed:` block: the `Distributed` table whose placement the
/// sink's router follows.
///
/// ```yaml
/// sink:
///   clickhouse:
///     table: order_lines_local
///     distributed:
///       table: analytics.order_lines_dist  # db-qualified, or bare like `table`
///       # endpoint: "http://ch-front:8123"  # default: shard 0, replica 0
/// ```
///
/// [`ClickHouseSinkBuilder::connect`] reads the table's sharding expression,
/// its cluster and that cluster's shard weights from the server, after the
/// schema and settings checks, and refuses a placement the router cannot
/// reproduce. It then asks each replica of the store which shard of the
/// cluster it is, and refuses a store whose order a replica contradicts.
/// [`ClickHouseSink::router`] then places each record as the table would.
///
/// Construct with [`ClickHouseDistributedSection::new`] and set the optional
/// fields. The struct is `#[non_exhaustive]` so new knobs can be added
/// without breaking callers.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClickHouseDistributedSection {
    /// The `Distributed` table, optionally `db.table`-qualified (an
    /// unqualified name resolves like the sink `table`). It must read the
    /// sink's `table` on each shard.
    pub table: String,
    /// Endpoint to query for the table, its cluster and its columns. Each
    /// replica of the store is still asked which shard it is. The
    /// `Distributed` table may live on a front node outside the store's
    /// `shards:` list; defaults to the first replica of the store's shard 0.
    /// It uses the store's login and trust roots. Rejected like a replica URL
    /// when it carries credentials or a query.
    #[serde(default)]
    pub endpoint: Option<String>,
}

// Hand-written: the endpoint URL can carry credentials. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for ClickHouseDistributedSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ClickHouseDistributedSection { table, endpoint } = self;
        f.debug_struct("ClickHouseDistributedSection")
            .field("table", table)
            .field("endpoint", &endpoint.as_deref().map(redact::url))
            .finish()
    }
}

impl ClickHouseDistributedSection {
    /// A block naming `table`. The endpoint starts at its YAML default.
    #[must_use]
    pub fn new(table: impl Into<String>) -> ClickHouseDistributedSection {
        ClickHouseDistributedSection {
            table: table.into(),
            endpoint: None,
        }
    }
}

fn default_send_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_end_timeout() -> Duration {
    Duration::from_secs(180)
}

fn default_startup_timeout() -> Duration {
    Duration::from_secs(30)
}

/// A configured timeout as the client reads it, where `None` is off.
fn off_at_zero(timeout: Duration) -> Option<Duration> {
    (!timeout.is_zero()).then_some(timeout)
}

/// A validated sink configuration with no row type yet.
///
/// The sink is built in two steps because the configuration alone cannot
/// finish it. Its `INSERT` names the row type's columns, and its writer
/// describes each row with the types read from every replica, so
/// [`connect`](Self::connect) takes the row type and reads the table's schema
/// before it produces the runnable [`ClickHouseSink`].
#[derive(Debug)]
#[must_use = "await connect::<F>() to get a runnable ClickHouseSink"]
pub struct ClickHouseSinkBuilder {
    cfg: ClickHouseSinkConfig,
    endpoints: Vec<Vec<ClickHouseEndpoint>>,
    probe_endpoints: Arc<Vec<Vec<ClickHouseEndpoint>>>,
    distributed: Option<distributed::Distributed>,
    startup: StartupBound,
    /// The sink section's place in the config, for the router's errors.
    at: SectionPath,
}

impl ClickHouseSinkBuilder {
    /// A builder from a config and a store made in code.
    ///
    /// Reads the system trust store and the store's `tls.root_ca` when any
    /// replica or `distributed.endpoint` is `https://`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_clickhouse::{
    ///     ClickHouseShardSection, ClickHouseSinkBuilder, ClickHouseSinkConfig, ClickHouseStoreConfig,
    /// };
    ///
    /// # fn run() -> Result<(), Box<dyn std::error::Error>> {
    /// let store = ClickHouseStoreConfig::new(vec![ClickHouseShardSection::new(vec![
    ///     "http://ch-0-0:8123".into(),
    /// ])]);
    /// let builder = ClickHouseSinkBuilder::new(ClickHouseSinkConfig::new("orders_local"), store)?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`], starting at `clickhouse` when `store`
    /// breaks a configuration rule or its `tls.root_ca` cannot be loaded, and
    /// at `sink.clickhouse` when `cfg` breaks one. Also when a URL is
    /// `https://` and neither the system trust store nor `tls.root_ca` holds
    /// a usable certificate.
    pub fn new(
        cfg: ClickHouseSinkConfig,
        store: ClickHouseStoreConfig,
    ) -> Result<ClickHouseSinkBuilder, ConfigError> {
        store.validate()?;
        build_with(
            cfg,
            &SectionPath::sink(COMPONENT_TYPE),
            &store,
            &SectionPath::unplaced(COMPONENT_TYPE),
            SystemRoots::load,
        )
    }

    /// A builder from the opaque `sink: { clickhouse: ... }` component section
    /// and the `clickhouse` store it names with `store:`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_clickhouse::ClickHouseSinkBuilder;
    /// use spate_core::config::ComponentConfig;
    ///
    /// # fn run(section: &ComponentConfig) -> Result<(), Box<dyn std::error::Error>> {
    /// let builder = ClickHouseSinkBuilder::from_component_config(section)?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`ClickHouseSinkConfig::from_component_config`] and
    /// [`ClickHouseStoreConfig::from_component_config`], and otherwise as
    /// [`new`](Self::new). [`ConfigError::Component`] at the section's
    /// `store` key when it names no store, or names one that is not a
    /// `clickhouse` store or has not been attached, as
    /// [`ComponentConfig::store_of`] gives them. Every error starts at the
    /// section's [`path`](ComponentConfig::path) or the store's.
    pub fn from_component_config(
        section: &ComponentConfig,
    ) -> Result<ClickHouseSinkBuilder, ConfigError> {
        let cfg = ClickHouseSinkConfig::from_component_config(section)?;
        let store = section.store_of(COMPONENT_TYPE)?;
        build_with(
            cfg,
            &section.path(),
            &ClickHouseStoreConfig::from_component_config(store)?,
            &store.path(),
            SystemRoots::load,
        )
    }

    /// This builder with its startup bound, and its `distributed` block's
    /// check, on `clock`, so a test moves the time both read.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn with_clock(mut self, clock: spate_core::clock::SyncClock) -> Self {
        if let Some(check) = &mut self.distributed {
            check.startup.clock = clock.clone();
        }
        self.startup.clock = clock;
        self
    }

    /// Supplies the row type and fetches the table's schema, producing the
    /// runnable sink.
    ///
    /// The `INSERT` column list comes from
    /// [`ClickHouseRowFamily::COLUMNS`](crate::ClickHouseRowFamily::COLUMNS).
    /// `system.columns` is read from every replica of every shard and checked
    /// against that list, failing with a readable diff for a missing or
    /// non-insertable column, replica drift, or a missing table. The fetched
    /// types describe the rows on the wire in both formats, so there is no
    /// sink without them. Every replica is then sent `deduplicate_insert` and
    /// the `settings` on a `SELECT 1`, and a setting one refuses fails the
    /// build with [`SchemaError::Settings`] and the server's message. That
    /// covers a constraint pinning `deduplicate_insert` and a server before
    /// 26.2, which does not know it. Last, with a `distributed` block, the
    /// named table's engine, any macros in its cluster name, the cluster's
    /// shards and the table's columns are read for
    /// [`ClickHouseSink::router`], and then every replica's own list of that
    /// cluster, which says which shard it is; with none, no query is sent for
    /// it. Once the block is read and the store's order checked, one info
    /// line names what was read and which store shards a replica confirmed.
    ///
    /// The schema read, the settings check and the replicas' listings each
    /// ask up to [`REPLICAS_AT_ONCE`](spate_core::sink::REPLICAS_AT_ONCE)
    /// replicas at a time, as tasks, and the first request that fails ends
    /// `connect`. With several replicas failing, the error is the first
    /// failure to arrive. The first replica's schema is read before the
    /// others, which are compared with it.
    ///
    /// Run it on the builder's I/O runtime before the chain exists, via
    /// `pipeline.block_on`, where its tasks run. `F` is not inferable from
    /// context, so name it: `builder.connect::<Owned<OrderRow>>()`.
    ///
    /// # Errors
    ///
    /// A [`ConnectError`] whose [`source`](std::error::Error::source) is the
    /// check's [`SchemaError`] or
    /// [`DistributedError`](crate::DistributedError), and whose reason is
    /// that error's text:
    ///
    /// - [`Refused`](spate_core::error::ConnectErrorKind::Refused) for a
    ///   mismatch: `F::COLUMNS` cannot produce an `INSERT` or its header
    ///   cannot be compressed ([`SchemaError::Columns`]); the table is
    ///   missing, the replicas disagree, a declared column does not fit it,
    ///   or, under `format: native`, a declared column has a type the Native
    ///   format does not support ([`SchemaError::Mismatch`]); or, with a
    ///   `distributed` block, a placement the router does not reproduce or
    ///   the store's shard count does not match, a replica that is another
    ///   shard of the cluster than its place in `shards`, a macro the server
    ///   does not define, or a `Distributed` table the account cannot read
    ///   ([`DistributedError::Mismatch`](crate::DistributedError::Mismatch)).
    /// - `Refused` for a request that fails the same way on every attempt: a
    ///   rejected TLS certificate, a server exception whose code the sink
    ///   classes as fatal at insert too, such as an unknown setting name or a
    ///   denied grant, or a reply that does not decode.
    /// - [`Unavailable`](spate_core::error::ConnectErrorKind::Unavailable)
    ///   for any other failed request: a connection that fails or times out,
    ///   a server answer with any other code or none, such as a proxy's 503
    ///   or a value an enum setting does not accept, and a replica that gives
    ///   no answer within `startup_timeout`.
    ///
    /// A failed request is a [`SchemaError::Fetch`] for the schema read,
    /// [`SchemaError::Settings`] for the settings check, and a
    /// `DistributedError::Fetch` for a `distributed` query.
    ///
    /// # Panics
    ///
    /// When polled outside a tokio runtime, since each replica's request
    /// runs as a task.
    pub async fn connect<F: crate::ClickHouseRowFamily>(
        self,
    ) -> Result<ClickHouseSink, ConnectError> {
        validate_columns(F::COLUMNS)
            .map_err(|why| refused(SchemaError::Columns(format!("sink.clickhouse: {why}"))))?;

        let check = schema::SchemaCheck {
            wire: match self.cfg.format {
                ClickHouseFormat::RowBinary => schema::Wire::RowBinary,
                ClickHouseFormat::Native => schema::Wire::Native,
            },
            database: self.cfg.database.clone(),
            table: self.cfg.table.clone(),
            columns: F::COLUMNS,
        };
        let schema = schema::validate(&check, &self.endpoints, &self.startup)
            .await
            .map_err(failed)?;
        let encoding = match self.cfg.format {
            ClickHouseFormat::RowBinary => Encoding::RowBinary(Arc::clone(&schema)),
            ClickHouseFormat::Native => Encoding::Native(
                NativeSchema::from_row_schema(&schema)
                    .expect("schema validation refuses a column Native cannot lay out"),
            ),
        };

        let insert_sql = insert_statement(&self.cfg.table, F::COLUMNS, self.cfg.format);
        let frame_codec = BlockCodec::factory(self.cfg.compression);
        // A Native block names its own columns and types; a RowBinary body
        // carries them once, ahead of the rows, in the same blocks as the rows.
        let header = match (self.cfg.format, &frame_codec) {
            (ClickHouseFormat::Native, _) => None,
            (ClickHouseFormat::RowBinary, None) => Some(schema.header()),
            (ClickHouseFormat::RowBinary, Some(codec)) => {
                let block = codec
                    .make()
                    .encode_frame(&schema.header())
                    .map(Bytes::copy_from_slice)
                    .map_err(|e| refused(SchemaError::Columns(format!("sink.clickhouse: {e}"))))?;
                Some(block)
            }
        };
        let writer = ClickHouseWriter::new(
            insert_sql,
            header,
            BlockMethod::of(self.cfg.compression),
            self.cfg.settings.clone(),
            off_at_zero(self.cfg.send_timeout),
            off_at_zero(self.cfg.end_timeout),
        );
        try_at_once(
            "spate-clickhouse-settings",
            REPLICAS_AT_ONCE,
            self.endpoints.iter().flatten(),
            |endpoint| {
                let request = writer.check_settings(endpoint);
                let (url, startup) = (endpoint.display_url().to_string(), self.startup.clone());
                async move {
                    startup
                        .request(request)
                        .await
                        .map_err(|e| e.map(|source| SchemaError::Settings { url, source }))
                }
            },
        )
        .await
        .map_err(failed)?;
        let (placement, recheck) = match self.distributed {
            Some(block) => {
                let read = block
                    .resolve(&schema, &self.endpoints)
                    .await
                    .map_err(failed)?;
                let placement = Arc::new(read.placement);
                let recheck = distributed::Recheck::new(
                    block,
                    Arc::clone(&placement),
                    read.key_types,
                    read.order.drifted,
                    Arc::clone(&schema),
                    Arc::clone(&self.probe_endpoints),
                );
                (Some(placement), Some(Arc::new(recheck)))
            }
            None => (None, None),
        };
        tracing::info!(
            table = %self.cfg.table,
            columns = ?F::COLUMNS,
            "clickhouse insert columns",
        );

        Ok(ClickHouseSink {
            writer,
            replica_labels: replica_labels(&self.endpoints),
            endpoints: self.endpoints,
            frame_codec,
            encoding,
            probe_endpoints: self.probe_endpoints,
            placement,
            recheck,
            at: self.at,
        })
    }
}

/// The startup error for `failure`, with the check's own error as its
/// `source()` and its text as the reason. That text names the check and the
/// replica; the client's error behind it is the check error's own source.
fn failed<E: std::error::Error + Send + Sync + 'static>(failure: Classed<E>) -> ConnectError {
    let reason = failure.error.to_string();
    ConnectError::from_class(COMPONENT, failure.class, reason).with_source(failure.error)
}

/// The startup error for a check that fails the same way on every attempt.
fn refused(error: SchemaError) -> ConnectError {
    failed(Classed::from(error))
}

/// Everything the framework needs to run this sink.
#[derive(Debug)]
pub struct ClickHouseSink {
    /// The `ShardWriter` implementation.
    pub writer: ClickHouseWriter,
    /// Per-shard replica endpoints, `shards[i][j]` = shard `i`, replica `j`.
    pub endpoints: Vec<Vec<ClickHouseEndpoint>>,
    /// Each replica's redacted URL, which names it in metrics and in a failed
    /// probe. The probe clients reach the same URLs as `endpoints`.
    replica_labels: Vec<Vec<String>>,
    /// Codes each chunk at seal under `lz4` or `zstd`; `None` under
    /// `compression: none`.
    frame_codec: Option<FrameCodecFactory>,
    /// The configured wire format, with the live table's columns fetched at
    /// `connect`.
    encoding: Encoding,
    /// An independent client set for readiness probing: sharing the insert
    /// clients would report the write path healthy because probing keeps
    /// its connections warm.
    probe_endpoints: Arc<Vec<Vec<ClickHouseEndpoint>>>,
    /// The `distributed` block's placement, as `connect` read it.
    placement: Option<Arc<Placement>>,
    /// The check that reads the `distributed` block again.
    recheck: Option<Arc<distributed::Recheck>>,
    /// The sink section's place in the config, for the router's errors.
    at: SectionPath,
}

/// What the sink's encoders are built from, fixed at `connect`.
#[derive(Debug)]
enum Encoding {
    RowBinary(Arc<RowSchema>),
    Native(Arc<NativeSchema>),
}

impl ClickHouseSink {
    /// The configured insert wire format.
    #[must_use]
    pub fn format(&self) -> ClickHouseFormat {
        match self.encoding {
            Encoding::RowBinary(_) => ClickHouseFormat::RowBinary,
            Encoding::Native(_) => ClickHouseFormat::Native,
        }
    }

    /// The encoder for this sink's chain. It writes the configured `format`
    /// and checks each pipeline thread's first record against the table's
    /// columns as [`connect`](ClickHouseSinkBuilder::connect) fetched them.
    ///
    /// Take each sink's encoder from that sink: a chain whose encoder came
    /// from a sink with another `format` sends bodies its writer cannot
    /// insert.
    ///
    /// `F` is not inferable where the encoder is passed to the chain, so
    /// name it: `sink.encoder::<Owned<OrderRow>>()`.
    #[must_use]
    pub fn encoder<F>(&self) -> ClickHouseFormatEncoder<F>
    where
        F: RecFamily,
        for<'b> F::Rec<'b>: serde::Serialize,
    {
        match &self.encoding {
            Encoding::RowBinary(schema) => ClickHouseFormatEncoder::row_binary(Arc::clone(schema)),
            Encoding::Native(schema) => ClickHouseFormatEncoder::native(Arc::clone(schema)),
        }
    }

    /// The frame codec that turns each sealed chunk into one compressed
    /// block, or `None` under `compression: none`.
    ///
    /// Under `lz4` or `zstd` the writer sends only blocks this codec made, and
    /// fails `Fatal` on any other frame. [`SinkBundle::into_parts`] attaches
    /// it as `SinkParts::frame_codec`, and the pipeline builder hands it to
    /// every chain. A caller of [`ClickHouseWriter`]'s `write_batch` outside a pipeline codes
    /// each frame with it first. Take it before `into_parts` consumes the
    /// sink.
    #[must_use]
    pub fn frame_codec(&self) -> Option<FrameCodecFactory> {
        self.frame_codec.clone()
    }

    /// A readiness probe over every replica of every shard, using the
    /// sink's independent probe client set (never the insert clients).
    /// This is the probe [`SinkBundle::into_parts`] attaches.
    pub fn probe_fn(&self) -> SinkProbeFn {
        endpoint_probe(
            self.writer.clone(),
            Arc::clone(&self.probe_endpoints),
            self.replica_labels.clone(),
        )
    }

    /// A [`ClickHouseDistributedRouter`] that places each record as the
    /// `Distributed` table in the `distributed` block does: by its sharding
    /// expression, the types of the columns it names, and its cluster's shard
    /// weights, all as [`connect`](ClickHouseSinkBuilder::connect) read them.
    ///
    /// `F` is not inferable where the router is passed to the chain, so name
    /// it: `sink.router::<Owned<OrderLineRow>>()`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at the section's `distributed` key when the
    /// block is not set, and when a column the sharding expression names is
    /// not among `F::COLUMNS`.
    pub fn router<F>(&self) -> Result<ClickHouseDistributedRouter<F>, ConfigError>
    where
        F: crate::ClickHouseRowFamily,
        for<'b> F::Rec<'b>: serde::Serialize,
    {
        let Some(placement) = &self.placement else {
            return Err(self.at.invalid(
                "distributed",
                "is not set; the router places rows as the Distributed table it names does. \
                 Without one, route with another RecordRouter such as KeyHashRouter",
            ));
        };
        ClickHouseDistributedRouter::new(Arc::clone(placement), F::COLUMNS).map_err(|column| {
            self.at.invalid(
                "distributed",
                format!(
                    "sharding column `{column}` of {} is not among the row's columns {:?}",
                    placement.table,
                    F::COLUMNS
                ),
            )
        })
    }
}

// ANCHOR: bundle
impl SinkBundle for ClickHouseSink {
    type Writer = ClickHouseWriter;

    fn into_parts(self) -> SinkParts<ClickHouseWriter> {
        let probe = self.probe_fn();
        let parts = SinkParts::new(
            COMPONENT_TYPE,
            self.writer,
            self.endpoints,
            SinkPoolConfig::default(),
        )
        .with_replica_labels(self.replica_labels)
        .with_probe(probe);
        let parts = match self.recheck {
            Some(recheck) => parts.with_check(recheck.check_fn()),
            None => parts,
        };
        match self.frame_codec {
            Some(codec) => parts.with_frame_codec(codec),
            None => parts,
        }
    }
}
// ANCHOR_END: bundle

/// The builder for `cfg`, whose errors start at `at`, over `store`, already
/// checked, whose errors start at `store_at`.
fn build_with(
    cfg: ClickHouseSinkConfig,
    at: &SectionPath,
    store: &ClickHouseStoreConfig,
    store_at: &SectionPath,
    system_roots: impl FnOnce() -> SystemRoots,
) -> Result<ClickHouseSinkBuilder, ConfigError> {
    cfg.validate_at(at)?;
    let schemes = Schemes::of(store, &cfg);
    let roots =
        crate::http::root_store(&store.tls, schemes.https, system_roots).map_err(|why| {
            match why {
                // The store refuses `tls.root_ca` when no replica is https://,
                // so the system trust store is the only fix left.
                TrustError::NoRoots { .. } if !schemes.https_replica => at.invalid(
                    "distributed.endpoint",
                    "is https://, and no replica is, so only the system trust store \
                     can verify it, and it holds no usable certificate; install a CA \
                     bundle or point SSL_CERT_FILE at one",
                ),
                why => store_at.invalid("tls.root_ca", why.to_string()),
            }
        })?;
    warn_cleartext_credentials(store, &schemes, store_at);
    let tls = crate::http::client_config(roots);
    let database = cfg.database.as_deref();

    // Two independent client sets: inserts and readiness probes must not
    // share connection pools (see `ClickHouseSink::probe_endpoints`).
    let endpoints = make_endpoints(store, database, &tls);
    let probe_endpoints = Arc::new(make_endpoints(store, database, &tls));

    let startup = StartupBound::new(off_at_zero(cfg.startup_timeout));
    let distributed = cfg.distributed.as_ref().map(|section| {
        let url = section
            .endpoint
            .clone()
            .unwrap_or_else(|| store.shards[0].replicas[0].clone());
        let endpoint = ClickHouseEndpoint::new(client_for(&url, store, database, &tls), url);
        distributed::Distributed {
            at: format!("{at}.distributed"),
            endpoint,
            startup: startup.clone(),
            database: cfg.database.clone(),
            table: section.table.clone(),
            sink_table: cfg.table.clone(),
            shards: store.shards.len(),
        }
    });

    Ok(ClickHouseSinkBuilder {
        cfg,
        endpoints,
        probe_endpoints,
        distributed,
        startup,
        at: at.clone(),
    })
}

/// One configured client for `url`, logged in with `store`'s login and
/// reading `database`. Private: the `clickhouse` crate's 0.x `Client` type
/// must never surface in this crate's public API.
fn client_for(
    url: &str,
    store: &ClickHouseStoreConfig,
    database: Option<&str>,
    tls: &ClientConfig,
) -> clickhouse::Client {
    let mut client = crate::http::client(tls).with_url(url);
    if let Some(db) = database {
        client = client.with_database(db);
    }
    if let Some(username) = &store.username {
        client = client.with_user(username);
    }
    if let Some(password) = &store.password {
        client = client.with_password(password.expose());
    }
    // The sink's frame codec compresses insert bodies itself. Explicit because
    // the client's default codec follows its features, and another crate in
    // the build can turn them on.
    client.with_compression(clickhouse::Compression::None)
}

/// Each replica's redacted URL, `[shard][replica]`.
fn replica_labels(endpoints: &[Vec<ClickHouseEndpoint>]) -> Vec<Vec<String>> {
    endpoints
        .iter()
        .map(|shard| shard.iter().map(|e| e.display_url().to_string()).collect())
        .collect()
}

/// One connected client per replica of `store`, `[shard][replica]`.
fn make_endpoints(
    store: &ClickHouseStoreConfig,
    database: Option<&str>,
    tls: &ClientConfig,
) -> Vec<Vec<ClickHouseEndpoint>> {
    store
        .shards
        .iter()
        .map(|shard| {
            shard
                .replicas
                .iter()
                .map(|url| {
                    ClickHouseEndpoint::new(client_for(url, store, database, tls), url.clone())
                })
                .collect()
        })
        .collect()
}

/// The rule each replica and `distributed.endpoint` URL meets. The
/// `clickhouse` client parses its URL with the same parser, and replaces the
/// query on every request.
pub(crate) const ENDPOINT: UrlRule<'static> =
    UrlRule::new("set them in the store's `username` and `password`")
        .schemes(&["http", "https"])
        .refuse_query(
            "the client replaces it on every request; set the login in the store's `username` \
             and `password`, and the database and server settings in the sink's `database` and \
             `settings`",
        );

/// The schemes of the replica and `distributed.endpoint` URLs, in any
/// case. A `distributed` block with no endpoint queries the first replica,
/// which the replica walk already covers.
#[derive(Default)]
struct Schemes {
    /// Any replica or `distributed.endpoint` is `https://`.
    https: bool,
    /// Any replica is `https://`.
    https_replica: bool,
    /// Any replica is `http://`.
    http_replica: bool,
    /// `distributed.endpoint` is `http://`.
    http_check: bool,
}

impl Schemes {
    fn of(store: &ClickHouseStoreConfig, cfg: &ClickHouseSinkConfig) -> Self {
        let mut schemes = Schemes::default();
        let replicas = store.shards.iter().flat_map(|shard| &shard.replicas);
        let check = cfg.distributed.as_ref().and_then(|c| c.endpoint.as_ref());
        let urls = replicas
            .map(|url| (url, true))
            .chain(check.map(|url| (url, false)));
        for (url, is_replica) in urls {
            let Ok(url) = ENDPOINT.check(url) else {
                continue;
            };
            match url.scheme() {
                "https" => {
                    schemes.https = true;
                    schemes.https_replica |= is_replica;
                }
                "http" if is_replica => schemes.http_replica = true,
                "http" => schemes.http_check = true,
                _ => {}
            }
        }
        schemes
    }
}

/// Logs one warning, at the store's `password`, when the password crosses an
/// `http://` connection: it goes to every replica and to
/// `distributed.endpoint` in a header.
fn warn_cleartext_credentials(store: &ClickHouseStoreConfig, schemes: &Schemes, at: &SectionPath) {
    let set = store
        .password
        .as_ref()
        .is_some_and(|v| !v.expose().is_empty());
    if set && (schemes.http_replica || schemes.http_check) {
        at.warn_cleartext_credential("password", "a replica or distributed.endpoint uses http://");
    }
}

/// Strict identifier: `[A-Za-z_][A-Za-z0-9_]*`. Validated before being
/// backtick-quoted into SQL, so no escaping is ever needed.
fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A column name: one or more `is_identifier` segments joined by `.`.
/// ClickHouse names a flattened `Nested` column `outer.inner`, and the
/// whole name is backtick-quoted as a single identifier, so no escaping
/// is needed.
fn is_column_name(s: &str) -> bool {
    s.split('.').all(is_identifier)
}

/// The runtime backstop for [`ClickHouseSinkBuilder::connect`]:
/// `#[derive(ClickHouseRow)]` rejects a duplicate, empty, or malformed
/// column list at compile time, but a hand-written `ClickHouseRowFamily`
/// impl (for a borrowed record family, which the blanket impl over
/// [`Owned`](spate_core::deser::Owned) does not cover) bypasses the derive
/// entirely. The error is the reason alone.
fn validate_columns(columns: &[&str]) -> Result<(), String> {
    if columns.is_empty() {
        return Err("ClickHouseRow::COLUMNS must list at least one column".into());
    }
    let mut seen =
        spate_core::hash::FastSet::with_capacity_and_hasher(columns.len(), Default::default());
    for &col in columns {
        if !is_column_name(col) {
            return Err(format!(
                "column `{col}` is not a valid identifier (or dotted `outer.inner` name)"
            ));
        }
        // Duplicate columns emit e.g. `INSERT INTO t (`id`, `id`)`, which
        // ClickHouse rejects with DUPLICATE_COLUMN, a code the writer
        // classifies retryable, so it would loop forever. Reject at load.
        if !seen.insert(col) {
            return Err(format!("column `{col}` is listed more than once"));
        }
    }
    Ok(())
}

fn insert_statement(table: &str, columns: &[&str], format: ClickHouseFormat) -> String {
    let table = table
        .split('.')
        .map(|p| format!("`{p}`"))
        .collect::<Vec<_>>()
        .join(".");
    let cols = columns
        .iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT INTO {table} ({cols}) FORMAT {}", format.keyword())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClickHouseRow;
    use crate::distributed::DistributedError;
    use crate::test_startup;
    use clickhouse::test::{Mock, handlers};
    use serde::Serialize;
    use spate_core::clock::{SyncClock, TestClock};
    use spate_core::config::ComponentConfig;
    use spate_core::deser::Owned;
    use spate_core::error::{ConnectErrorKind, ErrorClass, find_source};
    use std::sync::mpsc;

    /// The `clickhouse` store most sections name: one `http://` replica.
    const STORE: &str = "shards: [{replicas: [\"http://a:8123\"]}]\n";

    /// `body` as the `sink: { clickhouse: ... }` section of a loaded
    /// pipeline config, naming a `ch` store holding [`STORE`], so its errors
    /// start at `sink.clickhouse`.
    fn component(body: &str) -> ComponentConfig {
        placed(STORE, body)
    }

    /// `body` as the `sink:` section, naming a `ch` store holding `store`.
    fn placed(store: &str, body: &str) -> ComponentConfig {
        loaded(store, "sink:\n  store: ch\n  clickhouse:\n", "    ", body)
            .sink_config("default")
            .expect("declared")
            .clone()
    }

    /// `body` as the `sinks: { eu: { clickhouse: ... } }` entry of a loaded
    /// pipeline config, naming a `ch` store holding [`STORE`].
    fn sinks_entry(body: &str) -> ComponentConfig {
        sinks_entry_over(STORE, body)
    }

    /// [`sinks_entry`] over a `ch` store holding `store`.
    fn sinks_entry_over(store: &str, body: &str) -> ComponentConfig {
        loaded(
            store,
            "sinks:\n  eu:\n    store: ch\n    clickhouse:\n",
            "      ",
            body,
        )
        .sink_config("eu")
        .expect("declared")
        .clone()
    }

    fn loaded(
        store: &str,
        header: &str,
        indent: &str,
        body: &str,
    ) -> spate_core::config::PipelineConfig {
        let indent_by = |text: &str, by: &str| -> String {
            text.lines().map(|l| format!("{by}{l}\n")).collect()
        };
        spate_core::config::PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n\
             stores:\n  ch:\n    clickhouse:\n{}{header}{}",
            indent_by(store, "      "),
            indent_by(body, indent),
        ))
        .expect("loads")
    }

    /// A store built in code over one shard of `urls`.
    fn store(urls: &[&str]) -> ClickHouseStoreConfig {
        shards(&[urls])
    }

    /// A store built in code with one shard per entry of `urls`.
    fn shards(urls: &[&[&str]]) -> ClickHouseStoreConfig {
        ClickHouseStoreConfig::new(
            urls.iter()
                .map(|replicas| {
                    ClickHouseShardSection::new(replicas.iter().map(|&u| u.into()).collect())
                })
                .collect(),
        )
    }

    /// [`ClickHouseSinkBuilder::new`] with `system_roots` standing in for the
    /// host's trust store.
    fn build(
        cfg: ClickHouseSinkConfig,
        store: &ClickHouseStoreConfig,
        system_roots: impl FnOnce() -> SystemRoots,
    ) -> Result<ClickHouseSinkBuilder, ConfigError> {
        store.validate()?;
        build_with(
            cfg,
            &SectionPath::sink(COMPONENT_TYPE),
            store,
            &SectionPath::unplaced(COMPONENT_TYPE),
            system_roots,
        )
    }

    /// The text of a refusal, which must be a [`ConfigError::Component`].
    fn refusal<T: std::fmt::Debug>(result: Result<T, ConfigError>) -> String {
        let err = result.expect_err("must be refused");
        assert!(matches!(err, ConfigError::Component { .. }), "{err:?}");
        err.to_string()
    }

    #[derive(Serialize, ClickHouseRow)]
    struct IdOnly {
        id: u64,
    }

    #[derive(Serialize, ClickHouseRow)]
    struct IdName {
        id: u64,
        name: String,
    }

    #[derive(Serialize, ClickHouseRow)]
    struct NestedTags {
        id: u64,
        #[serde(rename = "tags.key")]
        tags_key: Vec<String>,
        #[serde(rename = "tags.value")]
        tags_value: Vec<String>,
    }

    const MINIMAL: &str = "table: orders\n";

    /// A replica's label, which names it in metrics and in a failed probe,
    /// is its URL with userinfo and query redacted.
    #[test]
    fn replica_labels_are_redacted() {
        let url = "http://svc:hunter2@h:8123/?password=hunter2";
        let endpoint =
            ClickHouseEndpoint::new(clickhouse::Client::default().with_url(url), url.to_owned());
        assert_eq!(
            replica_labels(&[vec![endpoint]]),
            vec![vec!["http://<redacted>@h:8123/?<redacted>".to_owned()]]
        );
    }

    /// Replica and `distributed.endpoint` URLs print without userinfo
    /// or query, in `Debug` and in the scheme error.
    #[test]
    fn replica_url_credentials_never_reach_debug_or_config_errors() {
        let cfg: ClickHouseSinkConfig = component(
            "table: orders\n\
             distributed: {table: d, endpoint: 'http://svc:hunter2@a:8123'}\n",
        )
        .deserialize_into()
        .unwrap();
        let printed = format!("{cfg:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(
            printed.contains(r#"endpoint: Some("http://<redacted>@a:8123")"#),
            "{printed}"
        );

        // A shard built in code is printed before it is validated.
        let shard = ClickHouseShardSection::new(vec!["http://a:8123/?password=hunter2".into()]);
        let printed = format!("{shard:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(printed.contains("http://a:8123/?<redacted>"), "{printed}");

        let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
            "shards: [{replicas: ['svc:hunter2@a:8123']}]\n",
            MINIMAL,
        )));
        assert_eq!(
            err,
            "stores.ch.clickhouse.shards[0].replicas[0]: has no `//` after its scheme"
        );
    }

    /// A replica or `distributed.endpoint` URL with userinfo fails at load
    /// with an error that names the store's `username` and `password` and
    /// omits the secret. Regression for #765.
    #[test]
    fn url_credentials_are_rejected_at_load() {
        let check = "distributed: {table: d, endpoint: \
                     'http://svc:hunter2@b'}\n";
        let replica = |urls: &str| (format!("shards: [{{replicas: [{urls}]}}]\n"), String::new());
        let cases = [
            (
                replica("'http://svc:hunter2@a:8123'"),
                "stores.ch.clickhouse.shards[0].replicas[0]",
            ),
            (
                replica("'HTTP://svc:hunter2@a:8123'"),
                "stores.ch.clickhouse.shards[0].replicas[0]",
            ),
            (
                replica("'http://a', 'https://svc@b'"),
                "stores.ch.clickhouse.shards[0].replicas[1]",
            ),
            (
                replica("'http:///svc:hunter2@a:8123'"),
                "stores.ch.clickhouse.shards[0].replicas[0]",
            ),
            (
                replica("'http://:hunter2@a:8123'"),
                "stores.ch.clickhouse.shards[0].replicas[0]",
            ),
            (
                (STORE.to_owned(), check.to_owned()),
                "sink.clickhouse.distributed.endpoint",
            ),
        ];
        for ((store, extra), key) in cases {
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
                &store,
                &format!("table: orders\n{extra}"),
            )));
            assert_eq!(
                err,
                format!(
                    "{key}: carries userinfo; set them in the store's `username` and `password`"
                )
            );
        }

        let builder = ClickHouseSinkBuilder::from_component_config(&placed(
            "shards: [{replicas: ['http://a:8123/x@y']}]\n",
            MINIMAL,
        ))
        .expect("an `@` after the host is not userinfo");
        assert_eq!(builder.endpoints[0][0].url(), "http://a:8123/x@y");
    }

    /// The client replaces a URL's query on every request, so a replica or
    /// `distributed.endpoint` URL with one fails at load, from YAML and
    /// from a store built in code, without echoing it.
    #[test]
    fn url_queries_are_rejected_at_load() {
        const REFUSAL: &str = "carries a query; the client replaces it on every request; set the \
                               login in the store's `username` and `password`, and the database \
                               and server settings in the sink's `database` and `settings`";
        for url in [
            "http://a:8123/?password=hunter2",
            "http://a:8123/?user=spate",
            "http://a:8123/?database=analytics",
            "http://a:8123/?",
        ] {
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
                &format!("shards: [{{replicas: ['{url}']}}]\n"),
                MINIMAL,
            )));
            assert_eq!(
                err,
                format!("stores.ch.clickhouse.shards[0].replicas[0]: {REFUSAL}"),
                "{url}"
            );

            let check = format!(
                "table: orders\ndistributed: {{table: d, \
                 endpoint: '{url}'}}\n"
            );
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
                STORE, &check,
            )));
            assert_eq!(
                err,
                format!("sink.clickhouse.distributed.endpoint: {REFUSAL}"),
                "{url}"
            );

            let store = crate::ClickHouseStoreConfig::new(vec![ClickHouseShardSection::new(vec![
                url.to_owned(),
            ])]);
            let err = store.validate().unwrap_err().to_string();
            assert_eq!(
                err,
                format!("clickhouse.shards[0].replicas[0]: {REFUSAL}"),
                "{url}"
            );
        }
    }

    /// `Debug` on the builder hides every `settings` value and keeps the
    /// setting names, and never prints the store's password. Regression for
    /// #754.
    #[test]
    fn debug_never_prints_password_or_settings_values() {
        let builder = ClickHouseSinkBuilder::from_component_config(&placed(
            &format!("{STORE}username: svc\npassword: hunter2\n"),
            &format!(
                "{MINIMAL}settings: {{ format_avro_schema_registry_url: 'http://svc:hunter2@r' }}\n"
            ),
        ))
        .unwrap();
        let printed = format!("{builder:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(
            printed.contains("\"format_avro_schema_registry_url\": <redacted>"),
            "{printed}"
        );
        let writer = ClickHouseWriter::new(
            "INSERT".into(),
            None,
            None,
            BTreeMap::from([("password".into(), "hunter2".into())]),
            None,
            None,
        );
        assert!(!format!("{writer:?}").contains("hunter2"), "{writer:?}");
    }

    #[test]
    fn minimal_config_builds_with_framework_defaults() {
        let builder = ClickHouseSinkBuilder::from_component_config(&component(MINIMAL)).unwrap();
        assert_eq!(
            insert_statement("orders", IdName::COLUMNS, ClickHouseFormat::RowBinary),
            "INSERT INTO `orders` (`id`, `name`) FORMAT RowBinaryWithNamesAndTypes"
        );
        assert_eq!(builder.endpoints.len(), 1);
        assert_eq!(builder.endpoints[0].len(), 1);
    }

    #[test]
    fn qualified_table_and_knobs_map_through() {
        let sink = ClickHouseSinkBuilder::from_component_config(&placed(
            r#"
shards:
  - replicas: ["http://a:8123", "http://b:8123"]
  - replicas: ["http://c:8123"]
"#,
            r#"
table: analytics.orders
send_timeout: 5s
end_timeout: 60s
settings: { insert_quorum: "auto" }
"#,
        ))
        .unwrap();
        assert_eq!(
            insert_statement(
                "analytics.orders",
                IdOnly::COLUMNS,
                ClickHouseFormat::RowBinary
            ),
            "INSERT INTO `analytics`.`orders` (`id`) FORMAT RowBinaryWithNamesAndTypes"
        );
        assert_eq!(sink.endpoints.len(), 2);
        assert_eq!(sink.endpoints[0].len(), 2);
    }

    /// The sink sets `decompress` on every compressed insert, so a configured
    /// value for it fails validation.
    #[test]
    fn decompress_is_a_reserved_setting() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("{MINIMAL}settings: {{decompress: \"0\"}}\n"),
        )));
        assert_eq!(
            err,
            "sink.clickhouse: settings.\"decompress\" cannot be \
             overridden: set to `1` on every compressed insert: the sink sends blocks it \
             compressed itself, and the server decodes them only with it on"
        );
    }

    /// The server reads the last `database` in an insert's URL, and the
    /// client writes the typed one before the settings, so a `database` key in
    /// `settings` fails validation.
    #[test]
    fn database_is_a_reserved_setting() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("{MINIMAL}database: analytics\nsettings: {{database: \"default\"}}\n"),
        )));
        assert_eq!(
            err,
            "sink.clickhouse: settings.\"database\" cannot be overridden: owned by the typed \
             `database` field: the startup checks read the table in that database, and inserts \
             go to the table they checked"
        );
    }

    /// `deduplicate_insert` decides deduplication from ClickHouse 26.2, so a
    /// configured `disable` fails validation.
    #[test]
    fn deduplicate_insert_is_a_reserved_setting() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("{MINIMAL}settings: {{deduplicate_insert: disable}}\n"),
        )));
        assert_eq!(
            err,
            "sink.clickhouse: settings.\"deduplicate_insert\" cannot be overridden: forced to \
             `enable`, so the server deduplicates a retried batch by its token whatever the \
             server or profile default"
        );
    }

    #[test]
    fn every_setting_an_insert_carries_is_refused_in_settings() {
        for (name, _) in crate::writer::owned_settings("token", true) {
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
                &format!("{MINIMAL}settings: {{{name}: \"0\"}}\n"),
            )));
            let refused = format!("sink.clickhouse: settings.\"{name}\" cannot be overridden: ");
            assert!(err.starts_with(&refused), "{name}: {err}");
        }
    }

    #[test]
    fn validation_rejects_bad_configs() {
        let cases = [
            ("shards: []", MINIMAL, "shard"),
            ("shards: [{replicas: []}]", MINIMAL, "replicas"),
            ("shards: [{replicas: [\"tcp://x\"]}]", MINIMAL, "http"),
            (STORE, "table: \"or`ders\"", "identifier"),
            (STORE, "table: a.b.c", "identifier"),
            (
                STORE,
                "table: orders\nsettings: {insert_deduplication_token: \"x\"}",
                "settings.\"insert_deduplication_token\" cannot be overridden",
            ),
        ];
        for (store, body, needle) in cases {
            let err =
                ClickHouseSinkBuilder::from_component_config(&placed(store, body)).unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains(needle),
                "expected `{needle}` for {store} {body}: {msg}"
            );
        }
    }

    /// `user` and `password` in `settings` are refused in any case, each
    /// naming the store field that owns the login.
    #[test]
    fn a_login_in_settings_is_refused_in_any_case() {
        for (key, why) in [
            ("user", "owned by the store's `username` field"),
            ("password", "owned by the store's `password` field"),
            (
                "USER",
                "owned by the store's `username` field (`USER` sets the same login parameter \
                 as `user`)",
            ),
            (
                "Password",
                "owned by the store's `password` field (`Password` sets the same login \
                 parameter as `password`)",
            ),
        ] {
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
                &format!("{MINIMAL}settings: {{ {key}: hunter2 }}\n"),
            )));
            assert_eq!(
                err,
                format!("sink.clickhouse: settings.\"{key}\" cannot be overridden: {why}")
            );
        }
    }

    /// `role` and `quota_key` choose among the store login's roles and
    /// quotas, so `settings` takes them.
    #[test]
    fn role_and_quota_key_are_taken_in_settings() {
        if let Err(e) = ClickHouseSinkBuilder::from_component_config(&component(&format!(
            "{MINIMAL}settings: {{ role: writer, quota_key: k }}\n"
        ))) {
            panic!("role and quota_key must load: {e}");
        }
    }

    /// A section naming a store of another kind, or no store, is refused at
    /// its `store` key.
    #[test]
    fn a_section_needs_a_clickhouse_store() {
        let config = |stores: &str, sink: &str| {
            spate_core::config::PipelineConfig::from_str(&format!(
                "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n{stores}{sink}"
            ))
            .expect("loads")
        };
        let kafka = config(
            "stores: { events: { kafka: { brokers: \"k:9092\" } } }\n",
            "sink: { store: events, clickhouse: { table: t } }\n",
        );
        assert_eq!(
            refusal(ClickHouseSinkBuilder::from_component_config(
                kafka.sink_config("default").unwrap()
            )),
            "sink.store: store \"events\" is a `kafka` store; this section needs a \
             `clickhouse` store"
        );
        let none = config("", "sink: { clickhouse: { table: t } }\n");
        assert_eq!(
            refusal(ClickHouseSinkBuilder::from_component_config(
                none.sink_config("default").unwrap()
            )),
            "sink.store: names no store; add `store:` naming a `clickhouse` store"
        );
    }

    /// A section written for the sink before stores, with its cluster in the
    /// body and no `store:`, fails at the first moved key, before the
    /// missing store.
    #[test]
    fn a_section_with_its_cluster_in_the_body_fails_at_the_moved_key() {
        let cfg = spate_core::config::PipelineConfig::from_str(
            "pipeline: { name: demo }\nsource: { memory: {} }\n\
             sink: { clickhouse: { table: t, shards: [{ replicas: [\"http://a\"] }] } }\n",
        )
        .expect("loads");
        let err = refusal(ClickHouseSinkBuilder::from_component_config(
            cfg.sink_config("default").unwrap(),
        ));
        assert!(
            err.starts_with("sink.clickhouse.shards: unknown field `shards`"),
            "{err}"
        );
    }

    /// A store built in code is checked before the sink is built, at
    /// `clickhouse`.
    #[test]
    fn new_refuses_a_store_that_breaks_a_rule() {
        assert_eq!(
            refusal(ClickHouseSinkBuilder::new(
                ClickHouseSinkConfig::new("t"),
                ClickHouseStoreConfig::new(Vec::new()),
            )),
            "clickhouse.shards: must not be empty"
        );
    }

    #[test]
    fn a_flattened_nested_column_is_accepted_and_quoted_as_one_identifier() {
        validate_columns(NestedTags::COLUMNS).expect("dotted column names are valid");
        assert_eq!(
            insert_statement("events", NestedTags::COLUMNS, ClickHouseFormat::RowBinary),
            "INSERT INTO `events` (`id`, `tags.key`, `tags.value`) \
             FORMAT RowBinaryWithNamesAndTypes"
        );
    }

    /// A builder for table `t` on one replica at `url`, with a 7 s startup
    /// bound on `clock` and `extra` appended to its section.
    fn bounded_builder(url: &str, clock: &SyncClock, extra: &str) -> ClickHouseSinkBuilder {
        let section = placed(
            &format!("shards: [{{replicas: [\"{url}\"]}}]"),
            &format!("table: t\nstartup_timeout: 7s\n{extra}"),
        );
        ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .with_clock(clock.clone())
    }

    const STARTUP: Duration = Duration::from_secs(7);
    const NO_ANSWER: &str = "no answer within 7s, the `startup_timeout` bound";

    fn id_column() -> Vec<crate::schema::ColumnRow> {
        crate::testing::system_columns(&[("id", "UInt64", "")])
    }

    /// A replica that accepts the schema read and never answers it fails the
    /// build once `startup_timeout` has passed, unavailable, with an error
    /// naming the replica and the bound. Regression for #1953.
    #[test]
    fn a_replica_that_never_answers_fails_the_build_at_the_startup_bound() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let mock = Mock::new();
        let (url, held) = test_startup::silent_after(&io, &mock, 0);
        let build = bounded_builder(&url, &given, "").connect::<spate_core::deser::Owned<IdOnly>>();
        let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
        let Some(SchemaError::Fetch {
            url: named, source, ..
        }) = find_source(&err)
        else {
            panic!("expected the schema read to fail: {err}");
        };
        assert_eq!(
            (named.as_str(), source.to_string().as_str()),
            (url.as_str(), NO_ANSWER)
        );
    }

    /// A replica that answers the schema read and never answers the settings
    /// check fails the build at the startup bound, unavailable.
    #[test]
    fn a_settings_check_with_no_answer_fails_the_build_at_the_startup_bound() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let mock = Mock::new();
        mock.add(handlers::provide(id_column()));
        let (url, held) = test_startup::silent_after(&io, &mock, 1);
        let build = bounded_builder(&url, &given, "").connect::<spate_core::deser::Owned<IdOnly>>();
        let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
        let Some(SchemaError::Settings { url: named, source }) = find_source(&err) else {
            panic!("expected the settings check to fail: {err}");
        };
        assert_eq!(
            (named.as_str(), source.to_string().as_str()),
            (url.as_str(), NO_ANSWER)
        );
    }

    /// One `system.tables` row of a `Distributed` table, as a mock answers it.
    #[derive(Serialize, clickhouse::Row)]
    struct EngineRow {
        engine: String,
        engine_full: String,
    }

    /// Each `distributed` query that gets no answer fails `connect` at the
    /// startup bound, unavailable, naming the query.
    #[test]
    fn a_distributed_query_with_no_answer_fails_at_the_startup_bound() {
        const BLOCK: &str = "distributed: { table: t_dist }";
        // The last is the cluster as the store's replica lists it.
        let queries = [
            "table engine",
            "a cluster macro",
            "cluster topology",
            "table columns",
            "cluster topology",
        ];
        for (answered, query) in queries.into_iter().enumerate() {
            let io = test_startup::runtime();
            let (clock, given) = test_startup::frozen();
            let _in = io.enter();
            let mock = Mock::new();
            mock.add(handlers::provide(id_column()));
            mock.add(handlers::provide::<u8>([1u8]));
            if answered >= 1 {
                mock.add(handlers::provide([EngineRow {
                    engine: "Distributed".into(),
                    engine_full: "Distributed('{cluster}', '', 't', xxHash64(id))".into(),
                }]));
            }
            if answered >= 2 {
                mock.add(handlers::provide(["prod".to_string()]));
            }
            if answered >= 3 {
                mock.add(handlers::provide(crate::testing::system_clusters(
                    &[1],
                    None,
                )));
            }
            if answered >= 4 {
                mock.add(handlers::provide(id_column()));
            }
            let (url, held) = test_startup::silent_after(&io, &mock, 2 + answered);
            let build =
                bounded_builder(&url, &given, BLOCK).connect::<spate_core::deser::Owned<IdOnly>>();
            let err = test_startup::past_the_bound(&io, &clock, STARTUP, &held, build).unwrap_err();
            assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
            let Some(DistributedError::Fetch {
                at,
                what,
                url: named,
                source,
            }) = find_source(&err)
            else {
                panic!("expected the {query} query to fail: {err}");
            };
            assert_eq!(
                (
                    at.as_str(),
                    *what,
                    named.as_str(),
                    source.to_string().as_str()
                ),
                (
                    "sink.clickhouse.distributed",
                    query,
                    url.as_str(),
                    NO_ANSWER
                )
            );
        }
    }

    /// A build on a runtime with no timer returns the replica's error: a
    /// refused connection, unavailable.
    #[test]
    fn a_build_on_a_runtime_without_a_timer_returns_the_replicas_error() {
        let refusing = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = refusing.local_addr().unwrap();
        drop(refusing);
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .unwrap();
        let section = placed(
            &format!("shards: [{{replicas: [\"http://{addr}\"]}}]"),
            "table: t",
        );
        let err = io
            .block_on(
                ClickHouseSinkBuilder::from_component_config(&section)
                    .unwrap()
                    .connect::<spate_core::deser::Owned<IdOnly>>(),
            )
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
        assert!(
            matches!(find_source(&err), Some(SchemaError::Fetch { .. })),
            "{err}"
        );
    }

    /// A builder for table `t` over one shard per URL of `urls`, with
    /// `extra` appended to its section, on `clock`.
    fn store_builder(urls: &[&str], extra: &str, clock: &SyncClock) -> ClickHouseSinkBuilder {
        let shards: Vec<String> = urls
            .iter()
            .map(|url| format!("{{replicas: [\"{url}\"]}}"))
            .collect();
        let section = placed(
            &format!("shards: [{}]", shards.join(", ")),
            &format!("table: t\n{extra}"),
        );
        ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .with_clock(clock.clone())
    }

    /// The stages of `connect` that ask every replica, in order.
    const STAGES: [&str; 3] = ["schema read", "settings check", "listing"];

    /// Requests the endpoint, store shard 0's replica, answers by the end of
    /// each of [`STAGES`]: its own request of each stage so far, and before
    /// the listings the block's engine, cluster and columns.
    const ENDPOINT_ANSWERS: [usize; 3] = [1, 2, 6];

    /// Queues `mock`'s answers to the first `stages` of [`STAGES`], as store
    /// shard `shard`'s replica answers them in a three-shard store whose
    /// `t_dist` is placed over weights 9, 10 and 11. Shard 0's replica also
    /// answers the block before the listings.
    fn answer_stages(mock: &Mock, shard: usize, stages: usize) {
        if stages > 0 {
            mock.add(handlers::provide(id_column()));
        }
        if stages > 1 {
            mock.add(handlers::provide::<u8>([1u8]));
        }
        if stages > 2 {
            if shard == 0 {
                answer_listing(mock, &[9, 10, 11]);
                mock.add(handlers::provide(id_column()));
            }
            mock.add(handlers::provide(crate::testing::system_clusters(
                &[9, 10, 11],
                Some(shard),
            )));
        }
    }

    /// The URL a failed request of `stage` names under `err`.
    fn failed_url(err: &ConnectError, stage: usize) -> Option<&str> {
        match stage {
            0 => match find_source(err) {
                Some(SchemaError::Fetch { url, .. }) => Some(url),
                _ => None,
            },
            1 => match find_source(err) {
                Some(SchemaError::Settings { url, .. }) => Some(url),
                _ => None,
            },
            _ => match find_source(err) {
                Some(DistributedError::Fetch { url, .. }) => Some(url),
                _ => None,
            },
        }
        .map(String::as_str)
    }

    /// Each stage of `connect` asks the replicas at once, and its first
    /// failed request ends it while another replica's request of that stage
    /// is still out. That request's connection is closed.
    #[test]
    fn the_first_failure_ends_each_connect_stage() {
        for (stage, name) in STAGES.into_iter().enumerate() {
            let io = test_startup::runtime();
            let (_clock, given) = test_startup::frozen();
            let _in = io.enter();
            let mocks = [Mock::new(), Mock::new(), Mock::new()];
            answer_stages(&mocks[0], 0, stage + 1);
            answer_stages(&mocks[1], 1, stage);
            answer_stages(&mocks[2], 2, stage);
            mocks[2].add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
            let answering = test_startup::relay(&io, &mocks[0], usize::MAX);
            // The second replica holds its request of `stage`, and the
            // third's waits until the others are in.
            let silent = test_startup::relay(&io, &mocks[1], stage);
            let failing = test_startup::gated(&io, &mocks[2], stage);
            let build = store_builder(
                &[&answering.url, &silent.url, &failing.url],
                "distributed: { table: t_dist }",
                &given,
            )
            .connect::<Owned<IdOnly>>();
            let done = test_startup::spawned(&io, build);
            test_startup::wait_for(&answering.answered, ENDPOINT_ANSWERS[stage], name);
            test_startup::wait_for(&silent.held, 1, name);
            test_startup::wait_for(&failing.arrived, 1, name);
            failing.release();
            let err = done
                .recv_timeout(spate_test::HANG)
                .expect("connect ends at the failure")
                .unwrap_err();
            assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{name}: {err}");
            assert_eq!(
                failed_url(&err, stage),
                Some(failing.url.as_str()),
                "{name}: {err}"
            );
            test_startup::wait_for(&silent.closed, 1, name);
        }
    }

    /// A replica that refuses a setting fails startup with the server's code
    /// and that replica's URL, beside a replica that accepted it.
    #[test]
    fn a_replica_refusing_a_setting_fails_startup() {
        let io = test_startup::runtime();
        let (_clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (accepts, refuses) = (Mock::new(), Mock::new());
        answer_stages(&accepts, 1, 2);
        refuses.add(handlers::provide(id_column()));
        // 115 = UNKNOWN_SETTING.
        refuses.add(handlers::exception(115));
        let accepting = test_startup::relay(&io, &accepts, usize::MAX);
        let refusing = test_startup::gated(&io, &refuses, 1);
        let build = store_builder(
            &[&accepting.url, &refusing.url],
            "settings: { insert_qourum: \"2\" }",
            &given,
        )
        .connect::<Owned<IdOnly>>();
        let done = test_startup::spawned(&io, build);
        test_startup::wait_for(&accepting.answered, 2, "the first replica accepts");
        test_startup::wait_for(&refusing.arrived, 1, "the second is asked");
        refusing.release();
        let err = done
            .recv_timeout(spate_test::HANG)
            .expect("connect ends at the refusal")
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
        let Some(SchemaError::Settings { url, source }) = find_source(&err) else {
            panic!("expected the settings check to fail: {err}");
        };
        assert_eq!(url, &refusing.url);
        let reason = spate_core::error::chain(source.as_ref());
        assert!(reason.contains("115"), "{reason}");
    }

    /// `connect` refuses with a failed listing's error even beside a replica
    /// that answered first that it is another shard.
    #[test]
    fn connect_refuses_with_the_failure_beside_a_moved_replica() {
        let io = test_startup::runtime();
        let (_clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (moved, failed) = (Mock::new(), Mock::new());
        answer_stages(&moved, 1, 2);
        answer_listing(&moved, &[9, 10]);
        moved.add(handlers::provide(id_column()));
        moved.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
        answer_stages(&failed, 1, 2);
        failed.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        let answering = test_startup::relay(&io, &moved, usize::MAX);
        let failing = test_startup::gated(&io, &failed, 2);
        let build = store_builder(
            &[&answering.url, &failing.url],
            "distributed: { table: t_dist }",
            &given,
        )
        .connect::<Owned<IdOnly>>();
        let done = test_startup::spawned(&io, build);
        test_startup::wait_for(&answering.answered, 6, "the first replica answers");
        test_startup::wait_for(&failing.arrived, 1, "the second is asked");
        failing.release();
        let err = done
            .recv_timeout(spate_test::HANG)
            .expect("connect ends at the failure")
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Unavailable, "{err}");
        assert_eq!(failed_url(&err, 2), Some(failing.url.as_str()), "{err}");
    }

    /// The replicas' schemas are compared in store order once each has
    /// answered, so the refusal names the first replica in store order that
    /// differs, though another answered first.
    #[test]
    fn the_schema_refusal_names_the_first_replica_in_store_order() {
        let io = test_startup::runtime();
        let (_clock, given) = test_startup::frozen();
        let _in = io.enter();
        let mocks = [Mock::new(), Mock::new(), Mock::new()];
        mocks[0].add(handlers::provide(id_column()));
        mocks[1].add(handlers::provide(crate::testing::system_columns(&[
            ("id", "UInt64", ""),
            ("name", "String", ""),
        ])));
        mocks[2].add(handlers::provide(crate::testing::system_columns(&[(
            "id", "UInt32", "",
        )])));
        let later = test_startup::gated(&io, &mocks[1], 0);
        let sooner = test_startup::relay(&io, &mocks[2], usize::MAX);
        let build = store_builder(&[mocks[0].url(), &later.url, &sooner.url], "", &given)
            .connect::<Owned<IdOnly>>();
        let done = test_startup::spawned(&io, build);
        test_startup::wait_for(&sooner.answered, 1, "the third replica answers");
        test_startup::wait_for(&later.arrived, 1, "the second is asked");
        later.release();
        let err = done
            .recv_timeout(spate_test::HANG)
            .expect("connect ends at the refusal")
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
        assert!(
            err.to_string().ends_with(&format!(
                "replicas disagree on the schema of `t`:\n  {}: id UInt64\n  {}: id UInt64, \
                 name String",
                mocks[0].url(),
                later.url
            )),
            "{err}"
        );
    }

    /// A first replica that lists no columns refuses the store before any
    /// other replica is asked: the second mock fails a request with no
    /// queued answer.
    #[tokio::test]
    async fn a_table_missing_on_the_first_replica_is_refused_before_the_others_are_asked() {
        let (first, second) = (Mock::new(), Mock::new());
        first.add(handlers::provide(Vec::<crate::schema::ColumnRow>::new()));
        let err = store_builder(&[first.url(), second.url()], "", &SyncClock::system())
            .connect::<Owned<IdOnly>>()
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
        assert!(
            err.to_string().ends_with(&format!(
                "table `t` not found (or not visible to this user) on replica {}",
                first.url()
            )),
            "{err}"
        );
    }

    /// The writer's `Debug` for a sink connected to a mock replica, with
    /// `extra` appended to its section.
    async fn connected_writer(extra: &str) -> String {
        let mock = Mock::new();
        mock.add(handlers::provide(id_column()));
        mock.add(handlers::provide::<u8>([1u8]));
        let section = placed(
            &format!("shards: [{{replicas: [\"{}\"]}}]", mock.url()),
            &format!("table: t\n{extra}"),
        );
        let sink = ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .connect::<spate_core::deser::Owned<IdOnly>>()
            .await
            .expect("the mock answers the schema read and the settings check");
        format!("{:?}", sink.writer)
    }

    /// A sink connected to two replicas, each on its mock, that answer each
    /// `distributed` query for `t_dist`, a two-shard `Distributed` table over
    /// `t` sharded by `expr`, with weights 9 and 10.
    async fn distributed_sink<F: crate::ClickHouseRowFamily>(expr: &str) -> ClickHouseSink {
        let mocks = [Mock::new(), Mock::new()];
        for mock in &mocks {
            mock.add(handlers::provide(id_column()));
            mock.add(handlers::provide::<u8>([1u8]));
        }
        let mock = &mocks[0];
        mock.add(handlers::provide([EngineRow {
            engine: "Distributed".into(),
            engine_full: format!("Distributed('prod', '', 't', {expr})"),
        }]));
        mock.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            None,
        )));
        mock.add(handlers::provide(crate::testing::system_columns(&[
            ("id", "UInt64", ""),
            ("name", "String", ""),
        ])));
        for (shard, mock) in mocks.iter().enumerate() {
            mock.add(handlers::provide(crate::testing::system_clusters(
                &[9, 10],
                Some(shard),
            )));
        }
        let section = placed(
            &format!(
                "shards: [{{replicas: [\"{}\"]}}, {{replicas: [\"{}\"]}}]",
                mocks[0].url(),
                mocks[1].url()
            ),
            "table: t\ndistributed: { table: t_dist }",
        );
        ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .connect::<F>()
            .await
            .expect("the mock answers every query")
    }

    /// The check of a sink with one shard per URL of `urls`, each answering
    /// on the mock of `mocks` at its place, connected by `t_dist` over `t`
    /// with weights from 9, its `distributed` block on `clock`. The first is
    /// the endpoint. Each replica is asked at once with the others, so each
    /// has a mock of its own.
    async fn short_check(
        mocks: &[&Mock],
        clock: &SyncClock,
        urls: &[&str],
    ) -> spate_core::sink::SinkCheckFn {
        use spate_core::sink::SinkBundle;
        for mock in mocks {
            mock.add(handlers::provide(id_column()));
        }
        for mock in mocks {
            mock.add(handlers::provide::<u8>([1u8]));
        }
        let weights: Vec<u32> = (9..).take(urls.len()).collect();
        answer_round(mocks, &weights);
        let shards: Vec<String> = urls
            .iter()
            .map(|url| format!("{{replicas: [\"{url}\"]}}"))
            .collect();
        let section = placed(
            &format!("shards: [{}]", shards.join(", ")),
            "table: t\ndistributed: { table: t_dist }",
        );
        ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .with_clock(clock.clone())
            .connect::<Owned<IdOnly>>()
            .await
            .expect("the mock answers every query")
            .into_parts()
            .check
            .expect("a distributed block attaches a check")
    }

    /// Queues one read of `t_dist` that finds the cluster at `weights`, one
    /// shard per replica of `mocks`, with each replica marking its own shard.
    fn answer_round(mocks: &[&Mock], weights: &[u32]) {
        answer_listing(mocks[0], weights);
        mocks[0].add(handlers::provide(id_column()));
        for (shard, mock) in mocks.iter().enumerate() {
            mock.add(handlers::provide(crate::testing::system_clusters(
                weights,
                Some(shard),
            )));
        }
    }

    /// Queues a re-read that finds one shard left while the second replica
    /// still lists both.
    fn answer_one_left(mocks: [&Mock; 2]) {
        answer_listing(mocks[0], &[9]);
        mocks[0].add(handlers::provide(crate::testing::system_clusters(
            &[9],
            Some(0),
        )));
        mocks[1].add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
    }

    /// Queues a re-read in which the endpoint, the first replica, fails, so
    /// the second is asked for its own listing and finds itself in its place.
    fn endpoint_fails(mocks: [&Mock; 2]) {
        mocks[0].add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        mocks[1].add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
    }

    /// The listing of a restarting node that answers before it registers
    /// again: no rows for the cluster.
    fn answer_none(mock: &Mock) {
        mock.add(handlers::provide(
            Vec::<distributed::ClusterReplicaRow>::new(),
        ));
    }

    /// Queues the table engine and the cluster at `weights`, as the endpoint
    /// answers the start of a re-read.
    fn answer_listing(mock: &Mock, weights: &[u32]) {
        mock.add(handlers::provide([EngineRow {
            engine: "Distributed".into(),
            engine_full: "Distributed('prod', '', 't', xxHash64(id))".into(),
        }]));
        mock.add(handlers::provide(crate::testing::system_clusters(
            weights, None,
        )));
    }

    /// The class of what `check` returns, and its reason.
    async fn round(check: &spate_core::sink::SinkCheckFn) -> Result<(), (ErrorClass, String)> {
        check()
            .await
            .map_err(|e| (e.class(), spate_core::error::chain(&e)))
    }

    /// Fewer shards that a replica does not confirm hold readiness up to
    /// the bound, and fail the run once it has passed.
    #[tokio::test]
    async fn fewer_shards_fail_the_check_once_past_the_bound() {
        let mocks = [Mock::new(), Mock::new()];
        let both = [&mocks[0], &mocks[1]];
        let (clock, given) = test_startup::frozen();
        let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
        answer_one_left(both);
        let (class, _) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable);
        clock.advance(Duration::from_secs(300));
        answer_one_left(both);
        let (class, _) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "at the bound");
        clock.advance(Duration::from_millis(1));
        // Past the bound no replica is asked.
        answer_listing(&mocks[0], &[9]);
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Fatal, "{reason}");
        assert!(
            reason.contains("cluster `prod` lists 1 of the store's 2 shard(s)"),
            "{reason}"
        );
        assert!(reason.contains("for 300s"), "{reason}");
    }

    /// A round that passes restarts the bound.
    #[tokio::test]
    async fn a_passing_round_restarts_the_bound() {
        let mocks = [Mock::new(), Mock::new()];
        let both = [&mocks[0], &mocks[1]];
        let (clock, given) = test_startup::frozen();
        let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
        answer_one_left(both);
        let (class, _) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable);
        clock.advance(Duration::from_secs(240));
        answer_round(&both, &[9, 10]);
        round(&check).await.expect("the shard is back");
        answer_one_left(both);
        round(&check).await.unwrap_err();
        clock.advance(Duration::from_secs(240));
        answer_one_left(both);
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
    }

    /// In a rolling restart each node is held to its own bound. A round
    /// between two restarts reads the full count, while the next node no
    /// longer answers, and restarts the bound.
    #[tokio::test]
    async fn a_rolling_restart_holds_each_node_to_its_own_bound() {
        let mocks = [Mock::new(), Mock::new(), Mock::new()];
        let [first, second, third] = [&mocks[0], &mocks[1], &mocks[2]];
        let (clock, given) = test_startup::frozen();
        let urls = [first.url(), second.url(), third.url()];
        let check = short_check(&[first, second, third], &given, &urls).await;
        let unavailable = || handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE);
        // The third node restarts, and lists no rows until it registers.
        answer_listing(first, &[9, 10]);
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(0),
        )));
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
        answer_none(third);
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        // It is back, and the second node has stopped answering but is
        // still registered.
        clock.advance(Duration::from_secs(180));
        answer_listing(first, &[9, 10, 11]);
        first.add(handlers::provide(id_column()));
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10, 11],
            Some(0),
        )));
        second.add(unavailable());
        // A re-read asks past the replica that fails.
        third.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10, 11],
            Some(2),
        )));
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        // The second node has been missing for 121s.
        clock.advance(Duration::from_secs(121));
        answer_listing(first, &[9, 11]);
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9, 11],
            Some(0),
        )));
        answer_none(second);
        third.add(handlers::provide(crate::testing::system_clusters(
            &[9, 11],
            Some(1),
        )));
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
    }

    /// The bound starts before the replicas are asked, so a round that a
    /// silent replica keeps from ending still counts toward it.
    #[test]
    fn the_bound_starts_before_a_silent_replica_is_asked() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let answering = test_startup::relay(&io, &first, usize::MAX);
        // The second replica answers `connect`, then holds every request.
        let silent = test_startup::relay(&io, &second, CONNECT_REQUESTS);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&answering.url, &silent.url],
            &given,
        ));
        test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
        answer_listing(&front, &[9]);
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9],
            Some(0),
        )));
        test_startup::abandon_once_ready(&io, &[&silent.held, &answering.answered], check());
        clock.advance(Duration::from_secs(301));
        answer_listing(&front, &[9]);
        let (class, reason) = io.block_on(round(&check)).unwrap_err();
        assert_eq!(class, ErrorClass::Fatal, "{reason}");
    }

    /// A round that cannot tell before it reads the shard count, here a
    /// failed endpoint request, keeps the bound running.
    #[tokio::test]
    async fn a_round_that_reads_no_count_keeps_the_bound() {
        let mocks = [Mock::new(), Mock::new()];
        let both = [&mocks[0], &mocks[1]];
        let (clock, given) = test_startup::frozen();
        let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
        answer_one_left(both);
        round(&check).await.unwrap_err();
        clock.advance(Duration::from_secs(240));
        endpoint_fails(both);
        round(&check).await.unwrap_err();
        clock.advance(Duration::from_secs(61));
        answer_listing(&mocks[0], &[9]);
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Fatal, "{reason}");
    }

    /// Only fewer shards start the bound: a failed endpoint request holds
    /// readiness however long it lasts.
    #[tokio::test]
    async fn only_fewer_shards_start_the_bound() {
        let mocks = [Mock::new(), Mock::new()];
        let both = [&mocks[0], &mocks[1]];
        let (clock, given) = test_startup::frozen();
        let check = short_check(&both, &given, &[mocks[0].url(), mocks[1].url()]).await;
        endpoint_fails(both);
        let (class, _) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable);
        clock.advance(Duration::from_secs(600));
        answer_one_left(both);
        let (class, reason) = round(&check).await.unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
    }

    /// Requests a store replica answers at `connect`: its schema read, its
    /// settings check and its listing of the cluster.
    const CONNECT_REQUESTS: usize = 3;

    /// The check of a sink with one shard per URL of `urls`, each answering
    /// `connect` on its mock of `mocks`, with weights from 9. Its
    /// `distributed` block's endpoint is `front_url`, answering on `front`,
    /// and its time is on `clock`.
    async fn check_beside(
        front: &Mock,
        front_url: &str,
        mocks: &[&Mock],
        urls: &[&str],
        clock: &SyncClock,
    ) -> spate_core::sink::SinkCheckFn {
        let shards: Vec<Vec<(&Mock, &str)>> = mocks
            .iter()
            .zip(urls)
            .map(|(&mock, &url)| vec![(mock, url)])
            .collect();
        check_over(front, front_url, &shards, clock).await
    }

    /// [`check_beside`] over `shards`, each replica's mock and URL.
    async fn check_over(
        front: &Mock,
        front_url: &str,
        shards: &[Vec<(&Mock, &str)>],
        clock: &SyncClock,
    ) -> spate_core::sink::SinkCheckFn {
        use spate_core::sink::SinkBundle;
        for &(mock, _) in shards.iter().flatten() {
            mock.add(handlers::provide(id_column()));
        }
        for &(mock, _) in shards.iter().flatten() {
            mock.add(handlers::provide::<u8>([1u8]));
        }
        let weights: Vec<u32> = (9..).take(shards.len()).collect();
        answer_listing(front, &weights);
        front.add(handlers::provide(id_column()));
        for (shard, replicas) in shards.iter().enumerate() {
            for &(mock, _) in replicas {
                mock.add(handlers::provide(crate::testing::system_clusters(
                    &weights,
                    Some(shard),
                )));
            }
        }
        let shards: Vec<String> = shards
            .iter()
            .map(|replicas| {
                let urls: Vec<String> = replicas
                    .iter()
                    .map(|(_, url)| format!("\"{url}\""))
                    .collect();
                format!("{{replicas: [{}]}}", urls.join(", "))
            })
            .collect();
        let section = placed(
            &format!("shards: [{}]", shards.join(", ")),
            &format!("table: t\ndistributed: {{ table: t_dist, endpoint: \"{front_url}\" }}"),
        );
        ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .with_clock(clock.clone())
            .connect::<Owned<IdOnly>>()
            .await
            .expect("the mock answers every query")
            .into_parts()
            .check
            .expect("a distributed block attaches a check")
    }

    /// One round of `check` on `io`, with `clock` moved by `by` once each
    /// of `ready` has yielded.
    fn round_past(
        io: &tokio::runtime::Runtime,
        clock: &TestClock,
        by: Duration,
        ready: &[&mpsc::Receiver<()>],
        check: &spate_core::sink::SinkCheckFn,
    ) -> Result<(), (ErrorClass, String)> {
        test_startup::past_once_ready(io, clock, by, ready, check())
            .map_err(|e| (e.class(), spate_core::error::chain(&e)))
    }

    /// One round of `check` on `io`, with `clock` moved by `by` once `wait`
    /// returns, and the lines it logged at INFO and above. The round's
    /// future carries the capture's subscriber onto the runtime's worker.
    fn round_logged(
        io: &tokio::runtime::Runtime,
        clock: &TestClock,
        by: Duration,
        wait: impl FnOnce(),
        check: &spate_core::sink::SinkCheckFn,
    ) -> (Result<(), (ErrorClass, String)>, Vec<String>) {
        use tracing::instrument::WithSubscriber;
        let mut outcome = None;
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let done = test_startup::spawned(io, check().with_current_subscriber());
            wait();
            clock.advance(by);
            let ended = done
                .recv_timeout(spate_test::HANG)
                .expect("the round ends once the clock has moved");
            outcome = Some(ended.map_err(|e| (e.class(), spate_core::error::chain(&e))));
        });
        (outcome.expect("the round ran"), lines)
    }

    /// The end of the replicas' share of a re-read's round.
    const REPLICAS_BY: Duration = Duration::from_secs(20);

    /// A re-read asks every replica at once, so one that does not answer
    /// keeps no other from being asked within the round: a replica after it
    /// that names another shard fails the run, and the silent one's request
    /// ends at the replicas' share. Its connection is closed once the round
    /// ends.
    #[test]
    fn a_silent_replica_holds_no_other_from_the_round() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
        let answering = test_startup::relay(&io, &second, usize::MAX);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&silent.url, &answering.url],
            &given,
        ));
        test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
        answer_listing(&front, &[9, 10]);
        front.add(handlers::provide(id_column()));
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(0),
        )));
        let ready = [&silent.held, &answering.answered];
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Fatal, "{reason}");
        assert!(
            reason.contains(&format!(
                "store shard 1 (replica {}) answers that it is shard_num 1",
                answering.url
            )),
            "{reason}"
        );
        test_startup::wait_for(
            &silent.closed,
            1,
            "the silent request's connection is closed",
        );
        // With the second replica in its place, the silent one's request is
        // the reason, ended at the replicas' share.
        answer_listing(&front, &[9, 10]);
        front.add(handlers::provide(id_column()));
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains(&format!("from {}", silent.url))
                && reason.contains(
                    "no answer within 20s of the re-read's start, this request's share of the \
                     30s round"
                ),
            "{reason}"
        );
    }

    /// While the endpoint does not answer, the replicas are asked at once
    /// too, so one that does not answer keeps no other from being read.
    #[test]
    fn a_silent_replica_holds_no_other_without_the_endpoint() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
        let answering = test_startup::relay(&io, &second, usize::MAX);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&silent.url, &answering.url],
            &given,
        ));
        test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
        front.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(0),
        )));
        let ready = [&silent.held, &answering.answered];
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains(&format!(
                "{} did not answer, and store shard 1 (replica {}) answers that it is shard_num 1",
                front.url(),
                answering.url
            )),
            "{reason}"
        );
    }

    /// While the endpoint does not answer, the first replica in store order
    /// that names another shard is the reason, whichever answers first.
    #[test]
    fn the_first_moved_replica_in_store_order_is_named_without_the_endpoint() {
        let io = test_startup::runtime();
        let (_clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let later = test_startup::gated(&io, &first, CONNECT_REQUESTS);
        let sooner = test_startup::relay(&io, &second, usize::MAX);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&later.url, &sooner.url],
            &given,
        ));
        test_startup::wait_for(&sooner.answered, CONNECT_REQUESTS, "connect is answered");
        front.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        // Each answers that it is the other's shard.
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(1),
        )));
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(0),
        )));
        let done = test_startup::spawned(&io, check());
        test_startup::wait_for(&sooner.answered, 1, "the second replica answers");
        test_startup::wait_for(&later.arrived, 1, "the first replica is asked");
        later.release();
        let reason = done
            .recv_timeout(spate_test::HANG)
            .expect("the round ends")
            .map_err(|e| spate_core::error::chain(&e))
            .unwrap_err();
        assert!(
            reason.contains(&format!(
                "{} did not answer, and store shard 0 (replica {}) answers that it is shard_num 2",
                front.url(),
                later.url
            )),
            "{reason}"
        );
    }

    /// An endpoint that does not answer is given the first third of the
    /// round, and the replicas are then asked for their own listings. With
    /// each in its place the round passes, and warns with the endpoint's
    /// error.
    #[test]
    fn a_silent_endpoint_ends_at_its_share() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        // The endpoint answers its engine, cluster and columns at `connect`.
        let endpoint = test_startup::relay(&io, &front, 3);
        let check = io.block_on(check_beside(
            &front,
            &endpoint.url,
            &[&first, &second],
            &[first.url(), second.url()],
            &given,
        ));
        for (shard, mock) in [&first, &second].into_iter().enumerate() {
            mock.add(handlers::provide(crate::testing::system_clusters(
                &[9, 10],
                Some(shard),
            )));
        }
        let (outcome, lines) = round_logged(
            &io,
            &clock,
            Duration::from_secs(10),
            || test_startup::wait_for(&endpoint.held, 1, "the endpoint holds its request"),
            &check,
        );
        assert_eq!(outcome, Ok(()));
        let [line] = &lines[..] else {
            panic!("one warning: {lines:#?}");
        };
        assert!(
            line.contains(&format!(
                "{} did not answer the placement re-read",
                endpoint.url
            )) && line.contains(
                "no answer within 10s of the re-read's start, this request's share of the \
                     30s round"
            ),
            "{line}"
        );
    }

    /// While the cluster lists fewer shards, a replica that does not answer
    /// is given the replicas' share of the round.
    #[test]
    fn a_silent_replica_ends_at_its_share_while_shards_are_missing() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
        let answering = test_startup::relay(&io, &second, usize::MAX);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&silent.url, &answering.url],
            &given,
        ));
        test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
        answer_listing(&front, &[9]);
        second.add(handlers::provide(crate::testing::system_clusters(
            &[9],
            Some(0),
        )));
        let ready = [&silent.held, &answering.answered];
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains("no answer within 20s of the re-read's start")
                && reason.contains("cluster `prod` lists 1 of the store's 2 shard(s)"),
            "{reason}"
        );
    }

    /// While the cluster lists fewer shards, the replicas are asked at once,
    /// so one that does not answer keeps no other from being asked. The first
    /// failure ends the round with its client error, and the silent
    /// request's connection is closed.
    #[test]
    fn a_silent_replica_holds_no_other_while_shards_are_missing() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let silent = test_startup::relay(&io, &first, CONNECT_REQUESTS);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&silent.url, second.url()],
            &given,
        ));
        answer_listing(&front, &[9]);
        second.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
        let (class, reason) =
            round_past(&io, &clock, Duration::ZERO, &[&silent.held], &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert_eq!(
            reason,
            format!(
                "sink error (Retryable): sink.clickhouse.distributed: could not fetch cluster \
                 topology from {}; cluster `prod` lists 1 of the store's 2 shard(s): bad \
                 response: Service Unavailable",
                second.url()
            )
        );
        test_startup::wait_for(
            &silent.closed,
            1,
            "the silent request's connection is closed",
        );
    }

    /// While the cluster lists fewer shards, a replica's failure is the
    /// reason though another replica's count that does not match came
    /// first.
    #[test]
    fn a_short_round_reports_a_failure_over_a_count_seen_first() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let (front, first, second) = (Mock::new(), Mock::new(), Mock::new());
        let answering = test_startup::relay(&io, &first, usize::MAX);
        let silent = test_startup::relay(&io, &second, CONNECT_REQUESTS);
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &[&first, &second],
            &[&answering.url, &silent.url],
            &given,
        ));
        test_startup::wait_for(&answering.answered, CONNECT_REQUESTS, "connect is answered");
        answer_listing(&front, &[9]);
        first.add(handlers::provide(crate::testing::system_clusters(
            &[9, 10],
            Some(0),
        )));
        let ready = [&answering.answered, &silent.held];
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains(&format!(
                "could not fetch cluster topology from {}; cluster `prod` lists 1 of the \
                 store's 2 shard(s): no answer within 20s of the re-read's start",
                silent.url
            )),
            "{reason}"
        );
    }

    /// With every slot of the round held by a replica that does not answer,
    /// the replica queued behind them is asked past its share and ends at
    /// once, so the round ends once the share has passed and cannot tell.
    #[test]
    fn a_round_with_every_slot_silent_ends_within_the_round() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let replicas = spate_core::sink::REPLICAS_AT_ONCE.get() + 1;
        let front = Mock::new();
        let mocks: Vec<Mock> = (0..replicas).map(|_| Mock::new()).collect();
        let silent: Vec<test_startup::Relay> = mocks
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &mocks.iter().collect::<Vec<_>>(),
            &silent.iter().map(|s| s.url.as_str()).collect::<Vec<_>>(),
            &given,
        ));
        let weights: Vec<u32> = (9..).take(replicas).collect();
        answer_listing(&front, &weights);
        front.add(handlers::provide(id_column()));
        // The first replicas in store order fill the slots.
        let ready: Vec<&mpsc::Receiver<()>> =
            silent[..replicas - 1].iter().map(|s| &s.held).collect();
        let (class, reason) = round_past(&io, &clock, REPLICAS_BY, &ready, &check).unwrap_err();
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains(&format!("from {}", silent[0].url))
                && reason.contains("no answer within 20s of the re-read's start"),
            "{reason}"
        );
    }

    /// A zone that holds replica 0 of every shard silent costs the re-read
    /// one round. The first round asks replica 0 of each shard first, so the
    /// silent replicas take every slot and the round cannot tell. The next
    /// asks the replicas not yet asked first and passes, and so does the one
    /// after. Each round warns only for a silent replica it asked that was
    /// not failing already.
    #[test]
    fn a_silent_zone_costs_the_re_read_one_round() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let shards = spate_core::sink::REPLICAS_AT_ONCE.get() + 1;
        let front = Mock::new();
        let quiet: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let answering: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let silent: Vec<test_startup::Relay> = quiet
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
            .map(|shard| {
                vec![
                    (&quiet[shard], silent[shard].url.as_str()),
                    (&answering[shard], answering[shard].url()),
                ]
            })
            .collect();
        let check = io.block_on(check_over(&front, front.url(), &store, &given));
        let weights: Vec<u32> = (9..).take(shards).collect();
        let mut held = 0;
        let mut round = |replicas_answer: bool| {
            answer_listing(&front, &weights);
            front.add(handlers::provide(id_column()));
            if replicas_answer {
                for (shard, mock) in answering.iter().enumerate() {
                    mock.add(handlers::provide(crate::testing::system_clusters(
                        &weights,
                        Some(shard),
                    )));
                }
            }
            let slots = held + spate_core::sink::REPLICAS_AT_ONCE.get();
            let wait = || {
                spate_test::wait_until(
                    spate_test::HANG,
                    "every slot holds a silent replica",
                    || {
                        held += silent
                            .iter()
                            .map(|s| s.held.try_iter().count())
                            .sum::<usize>();
                        held >= slots
                    },
                );
            };
            round_logged(&io, &clock, REPLICAS_BY, wait, &check)
        };
        let warned = |lines: &[String], shards: std::ops::Range<usize>| {
            let failed = lines
                .iter()
                .filter(|line| line.contains("replica failed the placement re-read"))
                .count();
            assert_eq!(failed, shards.len(), "{lines:#?}");
            for shard in shards {
                let named = format!("replica={} ", silent[shard].url);
                assert!(
                    lines.iter().any(|line| line.contains(&named)
                        && line.contains("replica failed the placement re-read")),
                    "shard {shard}: {lines:#?}"
                );
            }
        };

        let (outcome, lines) = round(false);
        let (class, reason) = outcome.expect_err("no shard has a replica that answers");
        assert_eq!(class, ErrorClass::Retryable, "{reason}");
        assert!(
            reason.contains(&format!(
                "store shard 0 has no replica that answers; could not fetch cluster topology \
                 from {}",
                silent[0].url
            )),
            "{reason}"
        );
        warned(&lines, 0..shards - 1);
        // The 33rd silent replica and every answering one were not reached.
        assert!(warned_unreached(&lines, shards + 1), "{lines:#?}");

        let (outcome, lines) = round(true);
        assert_eq!(outcome, Ok(()));
        warned(&lines, shards - 1..shards);
        assert!(
            !lines.iter().any(|line| line.contains("did not reach")),
            "{lines:#?}"
        );

        let (outcome, lines) = round(true);
        assert_eq!(outcome, Ok(()));
        warned(&lines, 0..0);
        assert!(lines.is_empty(), "{lines:#?}");
    }

    /// A round's outcome, with the error's class and chain.
    type Outcome = Result<(), (ErrorClass, String)>;

    /// A store of [`REPLICAS_AT_ONCE`] shards of two replicas, so one half
    /// fills the slots. Replica 0 of each shard answers once released, and
    /// replica 1 holds its request until the share ends it, or with
    /// `refuses` answers 503 at once.
    struct Halves {
        clock: Arc<TestClock>,
        front: Mock,
        first: Vec<Mock>,
        second: Vec<Mock>,
        gates: Vec<test_startup::Gated>,
        held: Vec<test_startup::Relay>,
        refuses: bool,
        weights: Vec<u32>,
        check: spate_core::sink::SinkCheckFn,
        io: tokio::runtime::Runtime,
    }

    impl Halves {
        fn new(refuses: bool) -> Halves {
            let io = test_startup::runtime();
            let (clock, given) = test_startup::frozen();
            let entered = io.enter();
            let shards = REPLICAS_AT_ONCE.get();
            let front = Mock::new();
            let first: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
            let mut second: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
            for mock in &mut second {
                mock.non_exhaustive();
            }
            let gates: Vec<test_startup::Gated> = first
                .iter()
                .map(|mock| test_startup::gated(&io, mock, CONNECT_REQUESTS))
                .collect();
            let held: Vec<test_startup::Relay> = second
                .iter()
                .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
                .collect();
            let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
                .map(|shard| {
                    let second_url = if refuses {
                        second[shard].url()
                    } else {
                        held[shard].url.as_str()
                    };
                    vec![
                        (&first[shard], gates[shard].url.as_str()),
                        (&second[shard], second_url),
                    ]
                })
                .collect();
            let check = io.block_on(check_over(&front, front.url(), &store, &given));
            drop(entered);
            Halves {
                clock,
                front,
                first,
                second,
                gates,
                held,
                refuses,
                weights: (9..).take(shards).collect(),
                check,
                io,
            }
        }

        /// Queue the endpoint's answers, or its 503 with `endpoint_fails`.
        fn endpoint(&self, endpoint_fails: bool) {
            if endpoint_fails {
                self.front
                    .add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
            } else {
                answer_listing(&self.front, &self.weights);
                self.front.add(handlers::provide(id_column()));
            }
        }

        /// Wait until each of `signals` has yielded once.
        fn each(signals: &[&mpsc::Receiver<()>], what: &str) {
            let mut seen = vec![false; signals.len()];
            spate_test::wait_until(spate_test::HANG, what, || {
                for (seen, signal) in seen.iter_mut().zip(signals) {
                    *seen |= signal.try_recv().is_ok();
                }
                seen.iter().all(|&seen| seen)
            });
        }

        /// A round in which replica 0 of each shard is asked first and
        /// answers `into` it, so replica 1 starts then, with the lines the
        /// round logged.
        fn first_at(&self, into: Duration, endpoint_fails: bool) -> (Outcome, Vec<String>) {
            let mut outcome = None;
            let lines = spate_test::capture_logs(tracing::Level::INFO, || {
                outcome = Some(self.first_at_unlogged(into, endpoint_fails));
            });
            (outcome.expect("the round ran"), lines)
        }

        fn first_at_unlogged(&self, into: Duration, endpoint_fails: bool) -> Outcome {
            use tracing::instrument::WithSubscriber;
            self.endpoint(endpoint_fails);
            for (shard, mock) in self.first.iter().enumerate() {
                mock.add(handlers::provide(crate::testing::system_clusters(
                    &self.weights,
                    Some(shard),
                )));
            }
            if self.refuses {
                for mock in &self.second {
                    mock.add(handlers::failure(hyper::StatusCode::SERVICE_UNAVAILABLE));
                }
            }
            let done = test_startup::spawned(&self.io, (self.check)().with_current_subscriber());
            let arrived: Vec<_> = self.gates.iter().map(|gate| &gate.arrived).collect();
            Self::each(&arrived, "replica 0 of each shard is asked");
            self.clock.advance(into);
            for gate in &self.gates {
                gate.release();
            }
            if !self.refuses {
                // Replica 1 starts only as a slot frees, so once each has
                // arrived every answer of replica 0 is in.
                let held: Vec<_> = self.held.iter().map(|relay| &relay.held).collect();
                Self::each(&held, "replica 1 of each shard is asked");
                self.clock.advance(REPLICAS_BY.saturating_sub(into));
            }
            done.recv_timeout(spate_test::HANG)
                .expect("the round ends")
                .map_err(|e| (e.class(), spate_core::error::chain(&e)))
        }
    }

    /// Whether `lines` hold the warning that a re-read left `count` replicas
    /// unreached.
    fn warned_unreached(lines: &[String], count: usize) -> bool {
        lines
            .iter()
            .any(|line| line.contains(&format!("did not reach {count} replicas")))
    }

    /// Whether `lines` hold the warning that shard `shard`'s replica at `url`
    /// failed the re-read.
    fn warned_failed(lines: &[String], shard: usize, url: &str) -> bool {
        lines.iter().any(|line| {
            line.contains(&format!(
                "store shard {shard} replica failed the placement re-read"
            )) && line.contains(url)
        })
    }

    /// A store that cannot be asked in full within the replicas' share reads
    /// ready while every shard has a replica that answers. The replicas the
    /// share left unreached hold nothing, and the first such re-read warns.
    #[test]
    fn a_store_past_the_share_reads_ready_and_warns() {
        let halves = Halves::new(false);
        let (outcome, lines) = halves.first_at(Duration::from_secs(19), false);
        assert_eq!(outcome, Ok(()));
        assert!(
            warned_unreached(&lines, REPLICAS_AT_ONCE.get()),
            "{lines:#?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains("failed the placement re-read")),
            "a replica cut off late did not fail: {lines:#?}"
        );
    }

    /// While the endpoint fails transiently, a store past the share reads
    /// ready the same way.
    #[test]
    fn a_store_past_the_share_without_the_endpoint_reads_ready() {
        let halves = Halves::new(false);
        let (outcome, lines) = halves.first_at(Duration::from_secs(19), true);
        assert_eq!(outcome, Ok(()));
        assert!(
            warned_unreached(&lines, REPLICAS_AT_ONCE.get()),
            "{lines:#?}"
        );
    }

    /// A request the share ends once it has had half the share shows its
    /// replica does not answer, so that replica fails and warns, and the
    /// re-read reached every replica.
    #[test]
    fn a_replica_silent_for_half_the_share_fails() {
        let halves = Halves::new(false);
        let (outcome, lines) = halves.first_at(Duration::from_secs(10), false);
        assert_eq!(outcome, Ok(()));
        assert!(warned_failed(&lines, 0, &halves.held[0].url), "{lines:#?}");
        assert!(
            !warned_unreached(&lines, REPLICAS_AT_ONCE.get()),
            "{lines:#?}"
        );
    }

    /// A replica asked late in the share that fails before the share ends
    /// failed, and warns.
    #[test]
    fn a_replica_that_fails_late_in_the_share_fails() {
        let halves = Halves::new(true);
        let (outcome, lines) = halves.first_at(Duration::from_secs(19), false);
        assert_eq!(outcome, Ok(()));
        assert!(
            warned_failed(&lines, 0, halves.second[0].url()),
            "{lines:#?}"
        );
    }

    /// A replica a re-read did not reach holds nothing in the re-reads that
    /// follow, which warn nothing more while the streak lasts. A silent one
    /// fails in the first re-read that gives it half the share.
    #[test]
    fn a_replica_not_reached_warns_once_and_fails_once_asked_early() {
        let halves = Halves::new(false);
        let (outcome, lines) = halves.first_at(Duration::from_secs(11), false);
        assert_eq!(outcome, Ok(()));
        assert!(
            warned_unreached(&lines, REPLICAS_AT_ONCE.get()),
            "{lines:#?}"
        );
        let (outcome, lines) = halves.first_at(Duration::from_secs(11), false);
        assert_eq!(outcome, Ok(()));
        assert!(lines.is_empty(), "{lines:#?}");
        let (outcome, lines) = halves.first_at(Duration::ZERO, false);
        assert_eq!(outcome, Ok(()));
        assert!(warned_failed(&lines, 0, &halves.held[0].url), "{lines:#?}");
        assert!(
            !lines.iter().any(|line| line.contains("did not reach")),
            "{lines:#?}"
        );
    }

    /// The replicas a re-read did not reach are asked right after one
    /// answering replica of each shard, ahead of the shards' other answering
    /// replicas, so in a store too large to ask in full each is heard in
    /// turn.
    #[test]
    fn the_replicas_not_reached_go_before_other_answering_ones() {
        use tracing::instrument::WithSubscriber;
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let shards = REPLICAS_AT_ONCE.get();
        let front = Mock::new();
        let mut mocks: Vec<Vec<Mock>> = (0..3)
            .map(|_| (0..shards).map(|_| Mock::new()).collect())
            .collect();
        // The last round leaves replica 1's listings unread.
        for mock in &mut mocks[1] {
            mock.non_exhaustive();
        }
        // Replicas 0 and 1 answer when released, and replica 2 holds each
        // request until the share ends it.
        let gates: Vec<Vec<test_startup::Gated>> = mocks[..2]
            .iter()
            .map(|column| {
                column
                    .iter()
                    .map(|mock| test_startup::gated(&io, mock, CONNECT_REQUESTS))
                    .collect()
            })
            .collect();
        let held: Vec<test_startup::Relay> = mocks[2]
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
            .map(|shard| {
                vec![
                    (&mocks[0][shard], gates[0][shard].url.as_str()),
                    (&mocks[1][shard], gates[1][shard].url.as_str()),
                    (&mocks[2][shard], held[shard].url.as_str()),
                ]
            })
            .collect();
        let check = io.block_on(check_over(&front, front.url(), &store, &given));
        let weights: Vec<u32> = (9..).take(shards).collect();
        let round = |front: &Mock| {
            answer_listing(front, &weights);
            front.add(handlers::provide(id_column()));
            for column in &mocks[..2] {
                for (shard, mock) in column.iter().enumerate() {
                    mock.add(handlers::provide(crate::testing::system_clusters(
                        &weights,
                        Some(shard),
                    )));
                }
            }
            test_startup::spawned(&io, check().with_current_subscriber())
        };
        let ended = |done: mpsc::Receiver<Result<(), spate_core::error::SinkError>>| {
            let ended = done.recv_timeout(spate_test::HANG).expect("the round ends");
            assert_eq!(ended.map_err(|e| e.class()), Ok(()));
        };
        let logged = |body: &dyn Fn()| spate_test::capture_logs(tracing::Level::INFO, body);
        let arrive = |replica: usize, what: &str| {
            let arrived: Vec<_> = gates[replica].iter().map(|gate| &gate.arrived).collect();
            Halves::each(&arrived, what);
        };
        let release = |replica: usize| gates[replica].iter().for_each(test_startup::Gated::release);
        let holding: Vec<_> = held.iter().map(|relay| &relay.held).collect();
        // Replicas 0 and 1 answer, and replica 2 starts 11 seconds in and is
        // cut off late, so the re-read did not reach it.
        let lines = logged(&|| {
            let done = round(&front);
            arrive(0, "replica 0 is asked");
            release(0);
            arrive(1, "replica 1 is asked");
            clock.advance(Duration::from_secs(11));
            release(1);
            Halves::each(&holding, "replica 2 is asked");
            clock.advance(REPLICAS_BY - Duration::from_secs(11));
            ended(done);
        });
        assert!(warned_unreached(&lines, shards), "{lines:#?}");
        // Replica 0 covers each shard, then replica 2 goes ahead of replica
        // 1. Replica 2 holds every slot for the share and fails, and replica
        // 1 is left unreached, with no second warning in the streak.
        let lines = logged(&|| {
            let done = round(&front);
            arrive(0, "replica 0 is asked first");
            release(0);
            Halves::each(&holding, "replica 2 is asked next");
            for gate in &gates[1] {
                assert!(
                    gate.arrived.try_recv().is_err(),
                    "replica 1 waits for a slot"
                );
            }
            clock.advance(REPLICAS_BY);
            ended(done);
        });
        assert!(
            !lines.iter().any(|line| line.contains("did not reach")),
            "{lines:#?}"
        );
        // Replica 1 is heard next, ahead of failing replica 2, and the round
        // reaches every replica that does not fail, so the streak ends.
        let lines = logged(&|| {
            let done = round(&front);
            arrive(0, "replica 0 is asked first");
            release(0);
            arrive(1, "replica 1 is asked next");
            release(1);
            Halves::each(&holding, "failing replica 2 is asked last");
            clock.advance(REPLICAS_BY);
            ended(done);
        });
        assert!(lines.is_empty(), "{lines:#?}");
        // A later re-read that leaves replica 1 unreached warns again.
        let lines = logged(&|| {
            let done = round(&front);
            arrive(0, "replica 0 is asked first");
            clock.advance(Duration::from_secs(11));
            release(0);
            arrive(1, "replica 1 is asked late");
            clock.advance(REPLICAS_BY - Duration::from_secs(11));
            ended(done);
        });
        assert!(warned_unreached(&lines, shards), "{lines:#?}");
    }

    /// A replica that answered and then fails no longer covers its shard,
    /// so the next re-read asks the shard's other replicas ahead of it.
    #[test]
    fn a_replica_that_stops_answering_no_longer_covers_its_shard() {
        use tracing::instrument::WithSubscriber;
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let shards = REPLICAS_AT_ONCE.get();
        let front = Mock::new();
        let first: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let second: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        // Replica 0 answers when released, and goes silent once it is not.
        let gates: Vec<test_startup::Gated> = first
            .iter()
            .map(|mock| test_startup::gated(&io, mock, CONNECT_REQUESTS))
            .collect();
        // Replica 1 holds its first re-read request and answers the rest.
        let relays: Vec<test_startup::Relay> = second
            .iter()
            .map(|mock| test_startup::relay_by(&io, mock, |seen| seen != CONNECT_REQUESTS))
            .collect();
        let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
            .map(|shard| {
                vec![
                    (&first[shard], gates[shard].url.as_str()),
                    (&second[shard], relays[shard].url.as_str()),
                ]
            })
            .collect();
        let check = io.block_on(check_over(&front, front.url(), &store, &given));
        for relay in &relays {
            test_startup::wait_for(&relay.answered, CONNECT_REQUESTS, "connect is answered");
        }
        let weights: Vec<u32> = (9..).take(shards).collect();
        let listings = |column: &[Mock]| {
            for (shard, mock) in column.iter().enumerate() {
                mock.add(handlers::provide(crate::testing::system_clusters(
                    &weights,
                    Some(shard),
                )));
            }
        };
        let round = || {
            answer_listing(&front, &weights);
            front.add(handlers::provide(id_column()));
            test_startup::spawned(&io, check().with_current_subscriber())
        };
        let ended = |done: mpsc::Receiver<Result<(), spate_core::error::SinkError>>| {
            done.recv_timeout(spate_test::HANG)
                .expect("the round ends")
                .map_err(|e| e.class())
        };
        let arrived: Vec<_> = gates.iter().map(|gate| &gate.arrived).collect();
        // Replica 0 answers 11 seconds in, and replica 1 is cut off late.
        listings(&first);
        let done = round();
        Halves::each(&arrived, "replica 0 is asked");
        clock.advance(Duration::from_secs(11));
        gates.iter().for_each(test_startup::Gated::release);
        let holding: Vec<_> = relays.iter().map(|relay| &relay.held).collect();
        Halves::each(&holding, "replica 1 is asked late");
        clock.advance(REPLICAS_BY - Duration::from_secs(11));
        assert_eq!(ended(done), Ok(()));
        // Replica 0 covers its shard and goes silent, so the share ends it
        // and replica 1 is never asked.
        let done = round();
        Halves::each(&arrived, "replica 0 is asked first");
        clock.advance(REPLICAS_BY);
        assert_eq!(ended(done), Err(ErrorClass::Retryable));
        // Failing replica 0 no longer covers its shard, so replica 1 goes
        // first and answers.
        listings(&second);
        let done = round();
        let answered: Vec<_> = relays.iter().map(|relay| &relay.answered).collect();
        Halves::each(&answered, "replica 1 answers ahead of failing replica 0");
        clock.advance(REPLICAS_BY);
        assert_eq!(ended(done), Ok(()));
    }

    /// A zone that takes the same replica of every shard of a store wider
    /// than the slots costs one re-read. The silent replicas a re-read does
    /// not reach hold nothing, and the next re-read asks them after each
    /// shard's answering replica.
    #[test]
    fn a_wide_silent_zone_costs_one_re_read() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let slots = REPLICAS_AT_ONCE.get();
        let shards = 3 * slots;
        let mut front = Mock::new();
        front.non_exhaustive();
        let quiet: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let mut answering: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        for mock in &mut answering {
            mock.non_exhaustive();
        }
        let silent: Vec<test_startup::Relay> = quiet
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
            .map(|shard| {
                vec![
                    (&quiet[shard], silent[shard].url.as_str()),
                    (&answering[shard], answering[shard].url()),
                ]
            })
            .collect();
        let check = io.block_on(check_over(&front, front.url(), &store, &given));
        let weights: Vec<u32> = (9..).take(shards).collect();
        let mut held = 0;
        let outcomes: Vec<Outcome> = (0..4)
            .map(|_| {
                answer_listing(&front, &weights);
                front.add(handlers::provide(id_column()));
                for (shard, mock) in answering.iter().enumerate() {
                    mock.add(handlers::provide(crate::testing::system_clusters(
                        &weights,
                        Some(shard),
                    )));
                }
                let until = held + slots;
                let wait = || {
                    spate_test::wait_until(
                        spate_test::HANG,
                        "every slot holds a silent replica",
                        || {
                            held += silent
                                .iter()
                                .map(|relay| relay.held.try_iter().count())
                                .sum::<usize>();
                            held >= until
                        },
                    );
                };
                round_logged(&io, &clock, REPLICAS_BY, wait, &check).0
            })
            .collect();
        let ready: Vec<bool> = outcomes.iter().map(Result::is_ok).collect();
        assert_eq!(ready, [false, true, true, true], "{outcomes:#?}");
    }

    /// While the endpoint is silent, the replicas have what is left of their
    /// share once its 10 seconds end. A silent replica asked then has all of
    /// that, so it fails and holds nothing, and each round passes while each
    /// shard has a replica that answers.
    #[test]
    fn a_silent_endpoint_beside_a_silent_replica_reads_ready() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let shards = 2;
        let front = Mock::new();
        let endpoint = test_startup::relay(&io, &front, CONNECT_REQUESTS);
        let quiet: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let answering: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let silent: Vec<test_startup::Relay> = quiet
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let live: Vec<test_startup::Relay> = answering
            .iter()
            .map(|mock| test_startup::relay(&io, mock, usize::MAX))
            .collect();
        let store: Vec<Vec<(&Mock, &str)>> = (0..shards)
            .map(|shard| {
                vec![
                    (&quiet[shard], silent[shard].url.as_str()),
                    (&answering[shard], live[shard].url.as_str()),
                ]
            })
            .collect();
        let check = io.block_on(check_over(&front, &endpoint.url, &store, &given));
        for relay in &live {
            test_startup::wait_for(&relay.answered, CONNECT_REQUESTS, "connect is answered");
        }
        let weights: Vec<u32> = (9..).take(shards).collect();
        // The endpoint's bound ends a moment past its 10 seconds, as its
        // timing thread does.
        let endpoint_ends = Duration::from_secs(10) + Duration::from_millis(1);
        for round in 0..3 {
            for (shard, mock) in answering.iter().enumerate() {
                mock.add(handlers::provide(crate::testing::system_clusters(
                    &weights,
                    Some(shard),
                )));
            }
            let done = test_startup::spawned(&io, check());
            test_startup::wait_for(&endpoint.held, 1, "the endpoint holds its request");
            clock.advance(endpoint_ends);
            for (quiet, live) in silent.iter().zip(&live) {
                test_startup::wait_for(&quiet.held, 1, "the silent replica holds");
                test_startup::wait_for(&live.answered, 1, "the live replica answers");
            }
            clock.advance(REPLICAS_BY.saturating_sub(endpoint_ends));
            let outcome = done
                .recv_timeout(spate_test::HANG)
                .expect("the round ends")
                .map_err(|e| (e.class(), spate_core::error::chain(&e)));
            assert_eq!(outcome, Ok(()), "round {round}");
        }
    }

    /// Replicas that keep failing, more than the slots, are asked in turn:
    /// each round starts after the last failed replica the round before
    /// started on, so one further on is asked again once it answers.
    #[test]
    fn failed_replicas_past_the_slots_are_asked_in_turn() {
        let io = test_startup::runtime();
        let (clock, given) = test_startup::frozen();
        let _in = io.enter();
        let slots = REPLICAS_AT_ONCE.get();
        let shards = slots + 8;
        let front = Mock::new();
        let quiet: Vec<Mock> = (0..shards).map(|_| Mock::new()).collect();
        let silent: Vec<test_startup::Relay> = quiet
            .iter()
            .map(|mock| test_startup::relay(&io, mock, CONNECT_REQUESTS))
            .collect();
        let urls: Vec<&str> = silent.iter().map(|s| s.url.as_str()).collect();
        let check = io.block_on(check_beside(
            &front,
            front.url(),
            &quiet.iter().collect::<Vec<_>>(),
            &urls,
            &given,
        ));
        let weights: Vec<u32> = (9..).take(shards).collect();
        let round = || {
            answer_listing(&front, &weights);
            front.add(handlers::provide(id_column()));
            let mut asked = Vec::new();
            let wait = || {
                spate_test::wait_until(spate_test::HANG, "every slot holds a replica", || {
                    for (shard, relay) in silent.iter().enumerate() {
                        asked.extend(relay.held.try_iter().map(|()| shard));
                    }
                    asked.len() >= slots
                });
            };
            let (outcome, _) = round_logged(&io, &clock, REPLICAS_BY, wait, &check);
            outcome.expect_err("no shard has a replica that answers");
            asked.sort_unstable();
            asked
        };
        assert_eq!(round(), (0..slots).collect::<Vec<_>>());
        // The 8 not yet asked go first, then the failed from the first.
        let second: Vec<usize> = (0..slots - 8).chain(slots..shards).collect();
        assert_eq!(round(), second);
        // The failed start after the last one the round before started on.
        let third: Vec<usize> = (0..16).chain(slots - 8..shards).collect();
        assert_eq!(round(), third);
    }

    /// The router places by the table's expression and the cluster's
    /// weights as `connect` read them.
    #[tokio::test]
    async fn the_router_follows_the_placement_connect_read() {
        let sink = distributed_sink::<Owned<IdOnly>>("intHash64(id)").await;
        let router = sink.router::<Owned<IdOnly>>().expect("id is a row column");
        assert_eq!(router.shard_count(), 2);
        // Weights 9 and 10: remainder 8 is shard 0 and 9 is shard 1.
        assert_eq!((router.shard_for_hash(8), router.shard_for_hash(9)), (0, 1));
        let value = crate::testing::shard_hash(&router, &IdOnly { id: 42 });
        assert_eq!(value, Some(crate::hash::int_hash64(42)));
    }

    /// `router` names a key column the row does not have.
    #[tokio::test]
    async fn the_router_refuses_a_row_without_the_key_column() {
        let sink = distributed_sink::<Owned<IdOnly>>("cityHash64(name)").await;
        let err = sink.router::<Owned<IdOnly>>().unwrap_err().to_string();
        assert_eq!(
            err,
            "sink.clickhouse.distributed: sharding column `name` of `t_dist` is not among the \
             row's columns [\"id\"]"
        );
    }

    /// `router` without a `distributed` block is an error that names the
    /// block.
    #[tokio::test]
    async fn the_router_needs_a_distributed_block() {
        let mock = Mock::new();
        mock.add(handlers::provide(id_column()));
        mock.add(handlers::provide::<u8>([1u8]));
        let section = placed(
            &format!("shards: [{{replicas: [\"{}\"]}}]", mock.url()),
            "table: t\n",
        );
        let sink = ClickHouseSinkBuilder::from_component_config(&section)
            .unwrap()
            .connect::<Owned<IdOnly>>()
            .await
            .unwrap();
        let err = sink.router::<Owned<IdOnly>>().unwrap_err().to_string();
        assert!(
            err.starts_with("sink.clickhouse.distributed: is not set;"),
            "{err}"
        );
    }

    /// Pins the timeout defaults, 30 s, 180 s and 30 s, on the YAML path and
    /// from `new`, and that each reaches the client as a bound.
    #[tokio::test]
    async fn the_timeouts_default_to_30s_180s_and_30s() {
        let loaded = ClickHouseSinkBuilder::from_component_config(&component(MINIMAL)).unwrap();
        let built = ClickHouseSinkConfig::new("t");
        for cfg in [&loaded.cfg, &built] {
            assert_eq!(
                (cfg.send_timeout, cfg.end_timeout, cfg.startup_timeout),
                (
                    Duration::from_secs(30),
                    Duration::from_secs(180),
                    Duration::from_secs(30)
                )
            );
        }
        assert_eq!(loaded.startup.limit, Some(Duration::from_secs(30)));
        let writer = connected_writer("").await;
        assert!(
            writer.contains("send_timeout: Some(30s), end_timeout: Some(180s)"),
            "{writer}"
        );
    }

    /// `0s` turns each timeout off: the client reads `None` as no timeout,
    /// and a zero duration as a deadline already past.
    #[tokio::test]
    async fn a_zero_timeout_turns_it_off() {
        let off = "send_timeout: 0s\nend_timeout: 0s\nstartup_timeout: 0s\n";
        let builder =
            ClickHouseSinkBuilder::from_component_config(&component(&format!("table: t\n{off}")))
                .unwrap();
        assert_eq!(builder.startup.limit, None);
        let writer = connected_writer(off).await;
        assert!(
            writer.contains("send_timeout: None, end_timeout: None"),
            "{writer}"
        );
    }

    /// The `timeouts:` block, the `user` key, and the keys that moved to the
    /// store are refused as unknown fields, so a section written for an
    /// earlier version fails at load.
    #[test]
    fn the_earlier_timeouts_block_user_key_and_store_keys_are_refused() {
        for (key, line) in [
            ("timeouts", "timeouts: { send: 5s }"),
            ("user", "user: svc"),
            ("shards", "shards: [{ replicas: [\"http://a\"] }]"),
            ("username", "username: svc"),
            ("password", "password: hunter2"),
            ("tls", "tls: { root_ca: /ca.pem }"),
        ] {
            let err = ClickHouseSinkConfig::from_component_config(&component(&format!(
                "{MINIMAL}{line}\n"
            )))
            .unwrap_err()
            .to_string();
            assert!(
                err.starts_with(&format!("sink.clickhouse.{key}: unknown field `{key}`")),
                "{err}"
            );
        }
    }

    /// `ClickHouseRowFamily` can be hand-written for a borrowed record
    /// family, bypassing the derive's compile-time checks entirely, so
    /// `connect` re-runs them at runtime, before it reaches the server.
    #[tokio::test]
    async fn connect_rejects_a_hand_written_familys_bad_columns() {
        use spate_core::deser::RecFamily;

        struct BadColumns;
        impl RecFamily for BadColumns {
            type Rec<'buf> = Vec<u8>;
        }
        impl crate::ClickHouseRowFamily for BadColumns {
            const COLUMNS: &'static [&'static str] = &["id", "id"];
        }

        // The replica is unroutable, so reaching it would surface as `Fetch`.
        let err = ClickHouseSinkBuilder::from_component_config(&placed(
            "shards: [{replicas: [\"http://127.0.0.1:1\"]}]",
            "table: t",
        ))
        .unwrap()
        .connect::<BadColumns>()
        .await
        .unwrap_err();
        assert_eq!(err.kind(), ConnectErrorKind::Refused, "{err}");
        let Some(SchemaError::Columns(msg)) = find_source(&err) else {
            panic!("the column check runs before the fetch: {err}");
        };
        assert_eq!(msg, "sink.clickhouse: column `id` is listed more than once");
        assert_eq!(err.reason(), msg);
    }

    /// The framework's pool blocks sit beside `clickhouse:` in the sink
    /// section, so the body refuses each one by name.
    #[test]
    fn a_pool_block_in_the_body_is_refused() {
        for key in ["batch", "inflight", "retry", "breaker"] {
            let yaml = format!("{MINIMAL}{key}: {{}}\n");
            let msg = refusal(ClickHouseSinkBuilder::from_component_config(&component(
                &yaml,
            )));
            assert!(msg.contains(&format!("unknown field `{key}`")), "{msg}");
        }
    }

    /// A configuration written against the three-mode `validate_schema` key
    /// fails to load naming the key, rather than starting with the setting
    /// quietly ignored.
    #[test]
    fn a_stale_validate_schema_key_fails_to_parse() {
        let base = "table: t\n";
        for stale in ["off", "names", "full"] {
            let err = serde_yaml::from_str::<ClickHouseSinkConfig>(&format!(
                "{base}validate_schema: {stale}\n"
            ))
            .expect_err("the key is gone");
            assert!(
                err.to_string().contains("validate_schema"),
                "the error must name the key: {err}"
            );
        }
    }

    /// The two header settings are managed per insert, so a configuration
    /// cannot turn off the check the wire format exists for.
    #[test]
    fn the_header_settings_cannot_be_overridden() {
        let base = "table: t\n";
        for key in [
            "input_format_with_names_use_header",
            "input_format_with_types_use_header",
        ] {
            let err = ClickHouseSinkBuilder::from_component_config(&component(&format!(
                "{base}settings: {{ {key}: \"0\" }}"
            )))
            .expect_err("a managed setting");
            assert!(err.to_string().contains(key), "{err}");
        }
    }

    #[test]
    fn unknown_fields_are_rejected_with_a_path() {
        let err = ClickHouseSinkBuilder::from_component_config(&placed(
            "shards: [{replicas: [\"https://a\"]}]\ntls: {root_caa: ca.pem}",
            MINIMAL,
        ))
        .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("stores.ch.clickhouse.tls.root_caa: unknown field `root_caa`"),
            "{err}"
        );
    }

    /// A YAML still holding the removed `columns` key fails to load, naming
    /// the key, rather than silently ignoring it or shadowing the derived
    /// column list.
    #[test]
    fn a_stale_columns_key_is_rejected_with_a_path() {
        let err = ClickHouseSinkBuilder::from_component_config(&component(
            "table: orders\ncolumns: [id]",
        ))
        .unwrap_err();
        assert!(err.to_string().contains("columns"), "{err}");
    }

    #[test]
    fn compression_parses_and_defaults_to_lz4() {
        let base = "table: t\n";
        for (yaml, expected) in [
            ("", ClickHouseCompression::Lz4),
            ("compression: none\n", ClickHouseCompression::None),
            ("compression: lz4\n", ClickHouseCompression::Lz4),
            (
                "compression: zstd\n",
                ClickHouseCompression::Zstd(ZSTD_DEFAULT_LEVEL),
            ),
            ("compression: \"zstd:9\"\n", ClickHouseCompression::Zstd(9)),
            ("compression: \"zstd:1\"\n", ClickHouseCompression::Zstd(1)),
            (
                "compression: \"zstd:22\"\n",
                ClickHouseCompression::Zstd(22),
            ),
        ] {
            let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!("{base}{yaml}")).unwrap();
            assert_eq!(cfg.compression, expected, "for `{yaml}`");
        }
    }

    #[test]
    fn compression_rejects_invalid_strings_with_a_path() {
        let base = "table: t\n";
        for (value, input, needle) in [
            ("gzip", "gzip", "unknown compression"),
            // The off value is `none`, as for every other key that turns a
            // feature off, and the message names it.
            ("off", "off", "expected none, lz4"),
            ("\"zstd:0\"", "zstd:0", "[1, 22]"),
            ("\"zstd:23\"", "zstd:23", "[1, 22]"),
            ("\"zstd:99\"", "99", "[1, 22]"),
            ("\"zstd:hunter2\"", "hunter2", "invalid zstd level"),
        ] {
            let err = serde_yaml::from_str::<ClickHouseSinkConfig>(&format!(
                "{base}compression: {value}\n"
            ))
            .unwrap_err()
            .to_string();
            assert!(
                err.contains(needle),
                "expected `{needle}` for `{value}`: {err}"
            );
            assert!(
                !err.contains(input),
                "`{input}` echoed for `{value}`: {err}"
            );
        }
    }

    #[test]
    fn format_parses_and_defaults_to_rowbinary() {
        let base = "table: t\n";
        for (yaml, expected) in [
            ("", ClickHouseFormat::RowBinary),
            ("format: rowbinary\n", ClickHouseFormat::RowBinary),
            ("format: native\n", ClickHouseFormat::Native),
        ] {
            let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!("{base}{yaml}")).unwrap();
            assert_eq!(cfg.format, expected, "for `{yaml}`");
        }
    }

    /// Each format names itself in the `INSERT`, and only RowBinary carries
    /// its schema separately: a Native block already names its own columns.
    #[test]
    fn each_format_names_itself_in_the_insert_statement() {
        assert_eq!(
            insert_statement("t", IdName::COLUMNS, ClickHouseFormat::Native),
            "INSERT INTO `t` (`id`, `name`) FORMAT Native"
        );
        assert_eq!(
            insert_statement("t", IdName::COLUMNS, ClickHouseFormat::RowBinary),
            "INSERT INTO `t` (`id`, `name`) FORMAT RowBinaryWithNamesAndTypes"
        );
    }

    #[test]
    fn validation_rejects_out_of_range_programmatic_zstd_level() {
        let mut cfg = ClickHouseSinkConfig::new("t");
        cfg.compression = ClickHouseCompression::Zstd(99);
        let err = ClickHouseSinkBuilder::new(cfg, store(&["http://a"])).unwrap_err();
        assert!(err.to_string().contains("[1, 22]"), "{err}");
    }

    /// A config built in code accepts the zstd levels the YAML parser
    /// accepts, and no others.
    #[test]
    fn new_accepts_zstd_levels_one_through_twenty_two_only() {
        let zstd = |level| {
            let mut cfg = ClickHouseSinkConfig::new("t");
            cfg.compression = ClickHouseCompression::Zstd(level);
            cfg
        };
        for level in [1, 22] {
            if let Err(e) = ClickHouseSinkBuilder::new(zstd(level), store(&["http://a"])) {
                panic!("zstd level {level} must build: {e}");
            }
        }
        for level in [0, 23] {
            let msg = refusal(ClickHouseSinkBuilder::new(
                zstd(level),
                store(&["http://a"]),
            ));
            assert_eq!(
                msg,
                format!("sink.clickhouse.compression: zstd level must be in [1, 22] (got {level})")
            );
        }
    }

    /// `new` and the YAML defaults are two spellings of one config, so a
    /// knob added to the struct has to reach both.
    #[test]
    fn new_matches_the_yaml_defaults() {
        let from_yaml: ClickHouseSinkConfig = serde_yaml::from_str(MINIMAL).unwrap();
        assert_eq!(ClickHouseSinkConfig::new("orders"), from_yaml);
    }

    /// The nested section has the same two spellings, and `new` must
    /// produce one `ClickHouseSinkBuilder::new` accepts rather than one it
    /// rejects.
    #[test]
    fn distributed_new_matches_the_yaml_defaults_and_builds() {
        let from_yaml: ClickHouseDistributedSection =
            serde_yaml::from_str("table: db.t_dist\n").unwrap();
        assert_eq!(ClickHouseDistributedSection::new("db.t_dist"), from_yaml);

        let mut cfg = ClickHouseSinkConfig::new("t");
        cfg.distributed = Some(ClickHouseDistributedSection::new("db.t_dist"));
        let _ = ClickHouseSinkBuilder::new(cfg, store(&["http://a:8123"]))
            .expect("a config built entirely from `new` passes validation");
    }

    /// A `distributed_check` key is refused as an unknown field.
    #[test]
    fn the_distributed_check_key_is_an_unknown_field() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            "table: t\ndistributed_check: { cluster: c, table: d, sharding_key: id }\n",
        )));
        assert!(
            err.starts_with("sink.clickhouse.distributed_check: unknown field `distributed_check`"),
            "{err}"
        );
    }

    /// An `https://` replica signed by the CA that `SSL_CERT_FILE` names is
    /// trusted through `ClickHouseSinkBuilder::new`. Regression for #619.
    #[tokio::test(flavor = "multi_thread")]
    async fn new_trusts_a_ca_from_the_system_trust_store() {
        const NAME: &str = "config::tests::new_trusts_a_ca_from_the_system_trust_store";
        const URL: &str = "SPATE_TEST_CLICKHOUSE_TLS_URL";
        if let Ok(url) = std::env::var(URL) {
            let builder =
                ClickHouseSinkBuilder::new(ClickHouseSinkConfig::new("t"), store(&[&url])).unwrap();
            builder.endpoints[0][0]
                .client()
                .query("SELECT 1")
                .execute()
                .await
                .expect("the CA in SSL_CERT_FILE is trusted");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let ca = crate::test_tls::TestCa::new("system");
        let url = crate::test_tls::serve(&ca, None).await;
        let ca_file = ca.write(dir.path());
        tokio::task::block_in_place(|| {
            spate_test_support::run_in_child(NAME, |child| {
                child
                    .env_remove("SSL_CERT_DIR")
                    .env("SSL_CERT_FILE", ca_file)
                    .env(URL, url)
            });
        });
    }

    /// The trust store is read when a replica or the `distributed`
    /// endpoint is `https://`, and only then.
    #[test]
    fn the_trust_store_is_read_only_for_https() {
        let http = store(&["http://a"]);
        let _ = build(ClickHouseSinkConfig::new("t"), &http, || {
            panic!("the trust store was read")
        })
        .unwrap();

        let front = with_check_endpoint(ClickHouseSinkConfig::new("t"), "https://front:8443");
        let system = crate::test_tls::TestCa::new("system");
        for (cfg, store) in [
            (front, http),
            (ClickHouseSinkConfig::new("t"), store(&["https://a"])),
        ] {
            let mut read = false;
            let _ = build(cfg, &store, || {
                read = true;
                SystemRoots::from_certs(vec![system.der()])
            })
            .unwrap();
            assert!(read);
        }
    }

    /// An `https://` sink whose system trust store holds no usable root, and
    /// with no `tls.root_ca` in its store, fails at the store's key with the
    /// fixes named.
    #[test]
    fn an_https_sink_with_no_trust_root_fails_at_root_ca() {
        let err = refusal(build(
            ClickHouseSinkConfig::new("t"),
            &store(&["https://a"]),
            || SystemRoots::from_certs(Vec::new()),
        ));
        assert_eq!(
            err,
            "clickhouse.tls.root_ca: the system trust store has no certificates; install \
             a CA bundle, point SSL_CERT_FILE at one, or set this key to the issuing CA"
        );
    }

    /// With only the `distributed.endpoint` on `https://`, the store
    /// refuses `tls.root_ca`, so an empty system trust store fails at the
    /// endpoint and names the system store's fixes alone.
    #[test]
    fn an_https_check_endpoint_with_no_trust_root_fails_at_the_endpoint() {
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
            "table: t\n\
             distributed: {table: d, \
             endpoint: \"https://front\"}\n",
        )
        .unwrap();
        let err = refusal(build(cfg, &store(&["http://a"]), || {
            SystemRoots::from_certs(Vec::new())
        }));
        assert_eq!(
            err,
            "sink.clickhouse.distributed.endpoint: is https://, and no replica is, so \
             only the system trust store can verify it, and it holds no usable certificate; \
             install a CA bundle or point SSL_CERT_FILE at one"
        );
    }

    const CLEARTEXT: &str = "the credential is sent without TLS";

    /// The cleartext-credential lines building `cfg` over `store` logs, and
    /// every line it logs. The trust store is a stub, so no host store adds a
    /// line.
    fn cleartext_lines(
        cfg: ClickHouseSinkConfig,
        store: &ClickHouseStoreConfig,
    ) -> (Vec<String>, Vec<String>) {
        let system = crate::test_tls::TestCa::new("system");
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let _ = build(cfg, store, || SystemRoots::from_certs(vec![system.der()])).unwrap();
        });
        let cleartext = lines
            .iter()
            .filter(|l| l.contains(CLEARTEXT))
            .cloned()
            .collect();
        (cleartext, lines)
    }

    fn with_check_endpoint(mut cfg: ClickHouseSinkConfig, url: &str) -> ClickHouseSinkConfig {
        let mut block = ClickHouseDistributedSection::new("db.t_dist");
        block.endpoint = Some(url.into());
        cfg.distributed = Some(block);
        cfg
    }

    /// The store's `password` sent over an `http://` replica or
    /// `distributed` endpoint logs one warning at the store's key
    /// however many URLs it crosses. All-`https` URLs, an empty password and
    /// no password log none.
    #[test]
    fn a_password_over_http_logs_one_warning() {
        const LINE: &str = "clickhouse.password: a replica or distributed.endpoint \
                            uses http://; the credential is sent without TLS";
        let sink = || ClickHouseSinkConfig::new("t");
        let https = || store(&["https://a"]);
        let four_http = || shards(&[&["http://a", "http://b"], &["http://c", "HTTP://d"]]);
        for (case, cfg, store, secret, warns) in [
            (
                "one http replica",
                sink(),
                store(&["http://a"]),
                Some("hunter2"),
                true,
            ),
            (
                "four http replicas",
                sink(),
                four_http(),
                Some("hunter2"),
                true,
            ),
            (
                "http check endpoint",
                with_check_endpoint(sink(), "http://front"),
                https(),
                Some("hunter2"),
                true,
            ),
            (
                "all https",
                with_check_endpoint(sink(), "https://front"),
                https(),
                Some("hunter2"),
                false,
            ),
            ("empty", sink(), four_http(), Some(""), false),
            ("absent", sink(), four_http(), None, false),
        ] {
            let mut store = store;
            store.password = secret.map(Into::into);
            let (cleartext, lines) = cleartext_lines(cfg, &store);
            assert_eq!(cleartext.len(), usize::from(warns), "{case}: {lines:?}");
            for line in &cleartext {
                assert!(
                    line.contains("WARN") && line.contains(&format!(" {LINE}")),
                    "{case}: {line}"
                );
            }
            assert!(
                !lines.iter().any(|l| l.contains("hunter2")),
                "{case}: {lines:?}"
            );
        }
    }

    /// A store read from a `stores:` entry names its own path in the
    /// warning, whichever sink reads it.
    #[test]
    fn a_store_entry_names_its_path_in_the_warning() {
        let section = sinks_entry_over(&format!("{STORE}password: hunter2\n"), "table: t\n");
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let _ = ClickHouseSinkBuilder::from_component_config(&section).unwrap();
        });
        let cleartext: Vec<_> = lines.iter().filter(|l| l.contains(CLEARTEXT)).collect();
        assert_eq!(cleartext.len(), 1, "{lines:?}");
        assert!(
            cleartext[0].contains("stores.ch.clickhouse.password: "),
            "{cleartext:?}"
        );
    }

    /// A config the builder refuses logs no warning, even when its password
    /// would cross `http://`: the warning follows the store's own checks.
    #[test]
    fn a_refused_config_logs_no_cleartext_warning() {
        let system = crate::test_tls::TestCa::new("system");
        // Refused by the store's `validate`, then by the trust-store load.
        for replicas in [&["http://a"][..], &["http://a", "https://b"]] {
            let mut store = store(replicas);
            store.password = Some("hunter2".into());
            store.tls.root_ca = Some("/nonexistent-spate-1647/ca.pem".into());
            let lines = spate_test::capture_logs(tracing::Level::INFO, || {
                let err = refusal(build(ClickHouseSinkConfig::new("t"), &store, || {
                    SystemRoots::from_certs(vec![system.der()])
                }));
                assert!(err.contains("tls.root_ca"), "{err}");
            });
            assert!(
                !lines.iter().any(|l| l.contains(CLEARTEXT)),
                "{replicas:?}: {lines:?}"
            );
        }
    }

    /// The store's `tls.root_ca` needs an `https://` replica, whatever the
    /// sink's `distributed.endpoint` is: the store's rule reads only
    /// the store.
    #[test]
    fn a_store_root_ca_with_only_an_https_check_endpoint_is_refused() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
            "shards: [{replicas: [\"http://a\"]}]\ntls: {root_ca: /etc/ca.pem}\n",
            "table: t\ndistributed: {table: d, \
             endpoint: \"https://front\"}\n",
        )));
        assert_eq!(
            err,
            "stores.ch.clickhouse.tls.root_ca: is set, but no replica is https://"
        );
    }

    /// With no `endpoint`, the block's queries go to the store's first
    /// replica of shard 0, and its messages start at the section's path.
    #[test]
    fn distributed_defaults_its_endpoint_to_the_first_replica() {
        let builder = ClickHouseSinkBuilder::from_component_config(&sinks_entry_over(
            "shards:\n\
             \x20 - replicas: [\"http://a:8123\", \"http://b:8123\"]\n\
             \x20 - replicas: [\"http://c:8123\", \"http://d:8123\"]\n",
            "table: db.t\ndistributed: { table: t_dist }",
        ))
        .unwrap();
        let block = builder.distributed.as_ref().expect("block captured");
        assert_eq!(block.at, "sinks.eu.clickhouse.distributed");
        assert_eq!(block.table, "t_dist");
        assert_eq!(block.sink_table, "db.t");
        assert_eq!(block.shards, 2);
        assert_eq!(block.endpoint.url(), "http://a:8123");
    }

    /// The write and probe endpoints are the store's replicas, in its
    /// `[shard][replica]` order.
    #[test]
    fn the_endpoints_are_the_store_replicas_in_order() {
        let sink = build(
            ClickHouseSinkConfig::new("t"),
            &shards(&[&["http://a:8123", "http://b:8123"], &["http://c:8123"]]),
            || SystemRoots::from_certs(Vec::new()),
        )
        .unwrap();
        let urls = |set: &[Vec<ClickHouseEndpoint>]| -> Vec<Vec<String>> {
            set.iter()
                .map(|shard| shard.iter().map(|e| e.url().to_owned()).collect())
                .collect()
        };
        let want = vec![
            vec!["http://a:8123".to_owned(), "http://b:8123".to_owned()],
            vec!["http://c:8123".to_owned()],
        ];
        assert_eq!(urls(&sink.endpoints), want);
        assert_eq!(urls(&sink.probe_endpoints), want);
    }

    /// A sink query sends no `Accept-Encoding` whatever `compression` names,
    /// so the server answers it uncompressed.
    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "a test task ends when the test's runtime drops"
    )]
    async fn a_sink_query_asks_for_an_uncompressed_response() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = tcp.read(&mut buf).await.unwrap();
                assert_ne!(n, 0, "the request ended inside its head");
                head.extend_from_slice(&buf[..n]);
            }
            tcp.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8(head).unwrap().to_ascii_lowercase()
        });
        let mut cfg = ClickHouseSinkConfig::new("t");
        cfg.compression = ClickHouseCompression::Zstd(3);
        let builder = ClickHouseSinkBuilder::new(cfg, store(&[&url])).unwrap();
        builder.endpoints[0][0]
            .client()
            .query("SELECT 1")
            .execute()
            .await
            .unwrap();
        let head = server.await.unwrap();
        assert!(head.starts_with("post "), "{head}");
        assert!(!head.contains("accept-encoding"), "{head}");
    }

    /// A sink built from a `sinks:` entry reports at the entry, as its decode
    /// errors do.
    #[test]
    fn an_error_in_a_sinks_entry_names_the_entry() {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&sinks_entry(
            "table: a.b.c\n",
        )));
        assert_eq!(
            err,
            "sinks.eu.clickhouse.table: `a.b.c` is not a valid (optionally database-qualified) \
             identifier"
        );

        let err = refusal(ClickHouseSinkBuilder::from_component_config(&sinks_entry(
            &format!("{MINIMAL}settings: {{insert_deduplicate: \"0\"}}\n"),
        )));
        assert!(
            err.starts_with(
                "sinks.eu.clickhouse: settings.\"insert_deduplicate\" cannot be overridden: "
            ),
            "{err}"
        );
    }

    /// An unusable `tls.root_ca` is refused at that key of the store it came
    /// from. The store's own check does not load the file, so only the
    /// builder reaches this refusal.
    #[test]
    fn an_unusable_root_ca_names_the_store() {
        let section = sinks_entry_over(
            "shards: [{replicas: [\"https://a\"]}]\ntls: {root_ca: /nonexistent/ca.pem}\n",
            "table: t\n",
        );
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&section));
        assert!(
            err.starts_with("stores.ch.clickhouse.tls.root_ca: `/nonexistent/ca.pem`: "),
            "{err}"
        );
    }

    const BAD_TABLE: &str = "table: a.b.c\n";
    const BAD_TABLE_WHY: &str =
        "table: `a.b.c` is not a valid (optionally database-qualified) identifier";

    /// A section built with `ComponentConfig::new` and never placed reports
    /// at its tag alone.
    #[test]
    fn an_unplaced_section_reports_at_its_tag() {
        let section = spate_test::component_config(COMPONENT_TYPE, BAD_TABLE);
        assert_eq!(
            refusal(ClickHouseSinkBuilder::from_component_config(&section)),
            format!("clickhouse.{BAD_TABLE_WHY}")
        );
    }

    /// The config constructor refuses at the section's place in the pipeline,
    /// as the builder does.
    #[test]
    fn config_from_component_config_refuses_at_the_section_path() {
        let unplaced = spate_test::component_config(COMPONENT_TYPE, BAD_TABLE);
        assert_eq!(
            refusal(ClickHouseSinkConfig::from_component_config(&unplaced)),
            format!("clickhouse.{BAD_TABLE_WHY}")
        );
        assert_eq!(
            refusal(ClickHouseSinkConfig::from_component_config(&sinks_entry(
                BAD_TABLE
            ))),
            format!("sinks.eu.clickhouse.{BAD_TABLE_WHY}")
        );
    }

    /// The config and the builder refuse a section that names another
    /// component, at the section's path.
    #[test]
    fn a_section_for_another_component_is_refused() {
        let other = spate_test::component_config("kafka", MINIMAL);
        let want = "kafka: names `kafka`, but the component reading it takes `clickhouse`; \
                    name it `clickhouse:`";
        assert_eq!(
            refusal(ClickHouseSinkConfig::from_component_config(&other)),
            want
        );
        assert_eq!(
            refusal(ClickHouseSinkBuilder::from_component_config(&other)),
            want
        );
    }

    /// `validate` checks the configuration rules at `sink.clickhouse`, and
    /// the store's leaves the CA file to the builder.
    #[test]
    fn validate_refuses_without_building() {
        assert_eq!(
            refusal(ClickHouseSinkConfig::new("a.b.c").validate()),
            format!("sink.clickhouse.{BAD_TABLE_WHY}")
        );

        let mut missing_ca = store(&["https://a"]);
        missing_ca.tls.root_ca = Some("/nonexistent/ca.pem".into());
        missing_ca
            .validate()
            .expect("the CA file is the builder's to load");
        assert!(
            refusal(ClickHouseSinkBuilder::new(
                ClickHouseSinkConfig::new("t"),
                missing_ca
            ))
            .starts_with("clickhouse.tls.root_ca: `/nonexistent/ca.pem`: "),
        );
    }

    /// Each rule names the key it refuses, with a shard element by its index
    /// in the form decode errors use.
    #[test]
    fn each_rule_names_the_key_it_refuses() {
        let block = |rest: &str| format!("distributed: {{{rest}}}\n");
        let cases = [
            (
                "database: \"bad-db\"\n".to_owned(),
                "database: `bad-db` is not a valid identifier",
            ),
            (
                block("table: \"a.b.c\""),
                "distributed.table: `a.b.c` is not a valid (optionally database-qualified) identifier",
            ),
            (
                block("table: \"d; DROP\""),
                "distributed.table: `d; DROP` is not a valid (optionally database-qualified) identifier",
            ),
            (
                block("table: d, endpoint: \"ftp://e\""),
                "distributed.endpoint: must be a URL with scheme http or https; found ftp",
            ),
        ];
        for (body, want) in cases {
            let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
                &format!("table: t\n{body}"),
            )));
            assert_eq!(err, format!("sink.clickhouse.{want}"), "{body}");
        }
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            "table: \"a.b.c\"\n",
        )));
        assert_eq!(
            err,
            "sink.clickhouse.table: `a.b.c` is not a valid (optionally database-qualified) identifier"
        );
    }
}
