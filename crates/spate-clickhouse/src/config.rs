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
    /// The table to write to, as `table` or `database.table`. On a cluster,
    /// name the local table, not the `Distributed` table.
    pub table: String,
    /// The database of a `table` that names none.
    #[serde(default)]
    pub database: Option<String>,
    /// The format of the insert. See
    /// [Native format](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#native-format).
    #[serde(default)]
    pub format: ClickHouseFormat,
    /// The compression of the insert on the network. `zstd` is level 3. To set
    /// another level, write `zstd:N`, where `N` is from 1 to 22. This key has no
    /// effect on the storage of the table.
    #[serde(default)]
    pub compression: ClickHouseCompression,
    /// How long the sink waits to send one part of an insert. `0s` turns it
    /// off.
    #[serde(with = "humantime_serde", default = "default_send_timeout")]
    pub send_timeout: Duration,
    /// How long the sink waits for the server to complete an insert, with its
    /// materialized views. If a view is slow, increase this value. `0s` turns
    /// it off, and an insert with no answer then waits until the pipeline
    /// stops.
    #[serde(with = "humantime_serde", default = "default_end_timeout")]
    pub end_timeout: Duration,
    /// How long each request to a replica can take at startup. If a replica
    /// does not answer in time, the pipeline does not start. `0s` turns it off.
    #[serde(with = "humantime_serde", default = "default_startup_timeout")]
    pub startup_timeout: Duration,
    /// ClickHouse settings for each insert. See
    /// [Server settings](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse#server-settings).
    #[serde(default)]
    pub settings: BTreeMap<String, Secret>,
    /// Places each row on the shard that a `Distributed` table expects. See
    /// [Distributed parity](https://spate.kainth.dev/docs/user/connectors/sinks/clickhouse/distributed-parity).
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
            format: ClickHouseFormat::default(),
            compression: ClickHouseCompression::default(),
            send_timeout: default_send_timeout(),
            end_timeout: default_end_timeout(),
            startup_timeout: default_startup_timeout(),
            settings: BTreeMap::new(),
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
    /// HTTP(S) URLs of this shard's replicas. A URL with credentials, a
    /// query or a fragment is rejected; the login goes in the store's `username` and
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
    /// The `Distributed` table, as `table` or `database.table`.
    pub table: String,
    /// The URL of the server that has the `Distributed` table. The default is
    /// the first replica of the first shard. If the table is on a different
    /// server, such as a separate query node, set this key.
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
            // With no bound here, only the pipeline's `checkpoint.drain_timeout`
            // ends an insert that gets no answer.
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
    /// and checks each pipeline thread's rows against the table's columns as
    /// [`connect`](ClickHouseSinkBuilder::connect) fetched them, from the first
    /// record until every column has shown its type.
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
mod tests;
