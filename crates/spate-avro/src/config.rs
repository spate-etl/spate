//! Configuration and construction.
//!
//! The `deserializer: { avro: { ... } }` section of the pipeline YAML is
//! handed here as an opaque
//! [`ComponentConfig`](spate_core::config::ComponentConfig). In mode
//! `confluent` the section names a `schema_registry` store, read by
//! [`SchemaRegistryStoreConfig`]:
//!
//! ```yaml
//! stores:
//!   registry:
//!     schema_registry:
//!       url: ${SCHEMA_REGISTRY_URL}
//!       username: ${SR_USER}         # optional basic auth
//!       password: ${SR_PASSWORD}
//!       tls:
//!         root_ca: /etc/spate/registry-ca.pem  # optional: a private CA
//! deserializer:
//!   store: registry                  # required for confluent
//!   avro:
//!     mode: confluent                # confluent | raw | single_object
//!     prewarm_subjects: [orders-value]
//!     negative_cache_ttl: 30s
//!     reader_schema:                 # optional: pin the resolved shape
//!       path: /etc/spate/orders.avsc   # (or `inline: '{"type": ...}'`)
//!     # schema: { inline | path }    # required for raw / single_object
//! ```

use crate::cache::CompiledSchema;
use crate::datum::AvroDatumDeserializer;
use crate::de::ReaderSide;
use crate::deser::{AvroSerdeDeserializer, AvroValueDeserializer, DecoderCore, SchemaSourceMode};
use crate::registry::{Endpoint, Rejection, http_client, spawn_fetcher};
use crate::store::{STORE_KIND, SchemaRegistryStoreConfig};
use apache_avro::Schema;
use apache_avro::rabin::Rabin;
use serde::Deserialize;
use spate_core::clock::SyncClock;
use spate_core::config::{
    ComponentConfig, ConfigError, DurationBounds, SectionPath, check_duration,
};
use std::sync::Arc;
use std::time::Duration;

/// The format's component type, and the key its section sits under.
pub(crate) const COMPONENT_TYPE: &str = "avro";

/// Payload framing mode.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AvroMode {
    /// Confluent wire format with a schema registry.
    #[default]
    Confluent,
    /// Bare datums with a fixed schema.
    Raw,
    /// Avro single-object encoding with a fixed schema.
    SingleObject,
}

/// A schema provided inline or from a file. Set exactly one field.
#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct AvroSchemaSection {
    /// The schema JSON itself.
    pub inline: Option<String>,
    /// Path to a `.avsc` file (Kubernetes: a mounted ConfigMap).
    pub path: Option<std::path::PathBuf>,
}

impl AvroSchemaSection {
    /// An inline schema.
    #[must_use]
    pub fn inline(schema: impl Into<String>) -> Self {
        AvroSchemaSection {
            inline: Some(schema.into()),
            path: None,
        }
    }

    /// A schema loaded from a file.
    #[must_use]
    pub fn path(path: impl Into<std::path::PathBuf>) -> Self {
        AvroSchemaSection {
            inline: None,
            path: Some(path.into()),
        }
    }

    /// Refuses a source with both `inline` and `path` set, or neither, at
    /// `field` under `at`.
    fn check_shape(&self, at: &SectionPath, field: &str) -> Result<(), ConfigError> {
        if self.inline.is_some() == self.path.is_some() {
            return Err(at.invalid(field, "needs exactly one of `inline` or `path`"));
        }
        Ok(())
    }

    /// Load the schema's original JSON source (`CompiledSchema::compile`
    /// needs the source text, not a re-rendered canonical form). The caller
    /// has run [`check_shape`](Self::check_shape), so one field is set.
    fn load_text(&self, at: &SectionPath, field: &str) -> Result<String, ConfigError> {
        match &self.path {
            Some(path) => std::fs::read_to_string(path)
                .map_err(|e| at.invalid(field, format!("{}: {e}", path.display()))),
            None => Ok(self.inline.clone().unwrap_or_default()),
        }
    }

    /// Load and parse the schema with `apache-avro` (used for the optional
    /// `reader_schema`).
    fn load(&self, at: &SectionPath, field: &str) -> Result<Schema, ConfigError> {
        let text = self.load_text(at, field)?;
        Schema::parse_str(&text).map_err(|e| at.invalid(field, format!("failed to parse: {e}")))
    }
}

/// The `deserializer: { avro: ... }` section.
///
/// Build one in code with the constructor for its mode,
/// [`confluent`](Self::confluent), [`raw`](Self::raw) or
/// [`single_object`](Self::single_object), then set the optional fields.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
#[non_exhaustive]
pub struct AvroFormatConfig {
    /// Payload framing mode. Mode `confluent` reads writer schemas from a
    /// [`SchemaRegistryStoreConfig`].
    pub mode: AvroMode,
    /// Subjects whose latest schemas are fetched at startup. The schema cache
    /// holds at most 1,024 compiled schemas and an estimated 64 MiB of them,
    /// so a list above either bound keeps the subjects listed last. An evicted
    /// schema is fetched again by id on its next record.
    pub prewarm_subjects: Vec<String>,
    /// The longest a failed schema id stays negatively cached before a
    /// refetch is allowed. The cache holds at most 1,024 failed ids and drops
    /// the oldest for a new one, so a dropped id is refetched on its next
    /// record. Must be at least `100ms`;
    /// [`validate`](Self::validate) refuses a shorter value in every mode.
    #[serde(with = "humantime_serde")]
    pub negative_cache_ttl: Duration,
    /// Optional reader schema pinning the resolved record shape
    /// (`confluent` and `raw` modes). One whose unions nest in one another
    /// limits how deep a datum may nest: see
    /// [`AvroValueDeserializer`](crate::AvroValueDeserializer).
    pub reader_schema: Option<AvroSchemaSection>,
    /// The writer schema (required in `raw` and `single_object` modes).
    pub schema: Option<AvroSchemaSection>,
}

/// The shortest `negative_cache_ttl` a build accepts.
const MIN_NEGATIVE_CACHE_TTL: Duration = Duration::from_millis(100);

impl Default for AvroFormatConfig {
    fn default() -> Self {
        AvroFormatConfig {
            mode: AvroMode::Confluent,
            prewarm_subjects: Vec::new(),
            negative_cache_ttl: Duration::from_secs(30),
            reader_schema: None,
            schema: None,
        }
    }
}

/// A valid section and the store it was built with, before anything is
/// loaded.
enum Resolved<'a> {
    /// `confluent`, with the registry's store, its path and checked URL.
    Confluent(&'a SchemaRegistryStoreConfig, SectionPath, reqwest::Url),
    /// `raw` or `single_object`, with the writer schema's source.
    Fixed(&'a AvroSchemaSection),
}

/// What a valid section resolves to before anything is loaded.
enum Checked<'a> {
    /// `confluent`, which reads writer schemas from a registry.
    Confluent,
    /// `raw` or `single_object`, named `mode`, with the writer schema's
    /// source.
    Fixed {
        mode: &'static str,
        schema: &'a AvroSchemaSection,
    },
}

impl AvroFormatConfig {
    /// A `confluent` section, which reads writer schemas from the
    /// [`SchemaRegistryStoreConfig`] the format is built with.
    #[must_use]
    pub fn confluent() -> Self {
        // The default mode is `confluent`.
        AvroFormatConfig::default()
    }

    /// A `raw` section decoding bare datums with `schema`.
    #[must_use]
    pub fn raw(schema: AvroSchemaSection) -> Self {
        AvroFormatConfig {
            mode: AvroMode::Raw,
            schema: Some(schema),
            ..AvroFormatConfig::default()
        }
    }

    /// A `single_object` section decoding single-object encoded datums with
    /// `schema`.
    #[must_use]
    pub fn single_object(schema: AvroSchemaSection) -> Self {
        AvroFormatConfig {
            mode: AvroMode::SingleObject,
            schema: Some(schema),
            ..AvroFormatConfig::default()
        }
    }

    /// Deserialize and validate an `avro` section of the pipeline config.
    /// Errors name the keys under the section's
    /// [`path`](ComponentConfig::path), such as `deserializer.avro.schema`.
    /// The store a `confluent` section names is read by
    /// [`AvroFormat::from_component_config`].
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the section names a component other
    /// than `avro`, when its body does not deserialize into this type, when
    /// a rule of [`validate`](Self::validate) refuses it, or at the section's
    /// `store` key when a `raw` or `single_object` section names a store,
    /// since those modes read no remote system.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: AvroFormatConfig = section.deserialize_kind(COMPONENT_TYPE)?;
        if let Checked::Fixed { .. } = cfg.checked(&section.path())? {
            section.refuse_store()?;
        }
        Ok(cfg)
    }

    /// Checks every rule that reads no file, parses no schema and makes no
    /// network call. [`AvroFormat::new`] runs it before loading
    /// and parsing schemas and building the registry client.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] for the first rule the config breaks, naming
    /// the key under `avro`, as a config that no section holds has no
    /// position, such as `avro.schema`: a `negative_cache_ttl` under `100ms`;
    /// a section the mode does not use or a missing one it needs; and a
    /// `schema` or `reader_schema` with both `inline` and `path`, or neither.
    /// The registry's rules are [`SchemaRegistryStoreConfig::validate`].
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.checked(&SectionPath::unplaced(COMPONENT_TYPE))
            .map(|_| ())
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    fn checked(&self, at: &SectionPath) -> Result<Checked<'_>, ConfigError> {
        // A negative entry has to outlive the replay of the record it blocks, or
        // each replay refetches the id and the record never reaches its policy.
        const NEGATIVE_CACHE_TTL: DurationBounds = DurationBounds::at_least(MIN_NEGATIVE_CACHE_TTL);
        check_duration(self.negative_cache_ttl, NEGATIVE_CACHE_TTL).map_err(|e| {
            at.invalid(
                "negative_cache_ttl",
                format!(
                    "{e}: a shorter entry can expire before the blocked record is replayed, \
                     and each replay then fetches the schema id again"
                ),
            )
        })?;
        let checked = match self.mode {
            AvroMode::Confluent => {
                if self.schema.is_some() {
                    return Err(at.invalid(
                        "schema",
                        "is only used in modes `raw` and `single_object`; in mode `confluent` \
                         writer schemas come from the registry (use `reader_schema` to pin the \
                         resolved shape)",
                    ));
                }
                Checked::Confluent
            }
            AvroMode::Raw | AvroMode::SingleObject => {
                let mode = if self.mode == AvroMode::Raw {
                    "raw"
                } else {
                    "single_object"
                };
                let Some(schema) = self.schema.as_ref() else {
                    return Err(at.invalid(
                        "schema",
                        format!("is required in mode `{mode}` (`inline` or `path`)"),
                    ));
                };
                if !self.prewarm_subjects.is_empty() {
                    return Err(at.invalid("prewarm_subjects", "requires mode `confluent`"));
                }
                if self.mode == AvroMode::SingleObject && self.reader_schema.is_some() {
                    return Err(at.invalid(
                        "reader_schema",
                        "is not supported in mode `single_object`, which decodes with the \
                         configured `schema` directly",
                    ));
                }
                Checked::Fixed { mode, schema }
            }
        };
        for (field, source) in [
            ("schema", &self.schema),
            ("reader_schema", &self.reader_schema),
        ] {
            if let Some(source) = source {
                source.check_shape(at, field)?;
            }
        }
        Ok(checked)
    }
}

/// The Avro format, built from its config section. It hands out the
/// value, serde and datum deserializers, which share its schema cache and
/// registry client.
///
/// # Examples
///
/// ```
/// use spate_avro::{AvroFormat, AvroFormatConfig, AvroSchemaSection};
///
/// #[derive(serde::Deserialize)]
/// struct Order {
///     id: i64,
/// }
///
/// const SCHEMA: &str =
///     r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;
///
/// let runtime = tokio::runtime::Builder::new_current_thread()
///     .enable_all()
///     .build()?;
/// let config = AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA));
/// let avro = AvroFormat::new(config, None, runtime.handle())?;
/// let orders = avro.serde_deserializer::<Order>();
/// let fast_orders = avro.serde_datum_deserializer::<Order>()?;
/// # let _ = (orders, fast_orders);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug)]
pub struct AvroFormat {
    core: DecoderCore,
    /// Where the section sits, for a refusal when a deserializer is handed
    /// out.
    at: SectionPath,
}

impl AvroFormat {
    /// Build from a config and, in mode `confluent`, the registry's store.
    /// Pass `None` for `registry` in modes `raw` and `single_object`.
    ///
    /// `io` hosts the registry fetcher task and the startup pre-warm
    /// (Confluent mode); pass the pipeline's I/O runtime handle. In
    /// `confluent` mode this reads the store's `tls.root_ca`, and on Linux and
    /// other non-Apple Unix the system trust store. It can fail after
    /// [`AvroFormatConfig::validate`] and
    /// [`SchemaRegistryStoreConfig::validate`] pass, because it reads and
    /// parses the schemas and builds an HTTP client.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the key under `avro`, for every
    /// refusal of [`AvroFormatConfig::validate`], a `registry` of `None` in
    /// mode `confluent` or of `Some` in another mode, at `avro.store`, and a
    /// `schema` or `reader_schema` that cannot be read or parsed or whose
    /// named types do not resolve. Naming the key under `schema_registry`,
    /// for every refusal of [`SchemaRegistryStoreConfig::validate`] and a
    /// registry client that cannot be built, which on Linux and other
    /// non-Apple Unix includes an `https://` registry when neither the system
    /// trust store nor `tls.root_ca` holds a usable certificate.
    pub fn new(
        config: AvroFormatConfig,
        registry: Option<SchemaRegistryStoreConfig>,
        io: &tokio::runtime::Handle,
    ) -> Result<AvroFormat, ConfigError> {
        let store_at = SectionPath::unplaced(STORE_KIND);
        Self::construct(
            &config,
            registry.as_ref().map(|r| (r, &store_at)),
            &SectionPath::unplaced(COMPONENT_TYPE),
            io,
            SyncClock::system(),
        )
    }

    /// Build from an `avro` section of the pipeline config, reading in mode
    /// `confluent` the `schema_registry` store the section names. Errors name
    /// the keys under the section's [`path`](ComponentConfig::path), and
    /// under the store's, such as `stores.registry.schema_registry.url`.
    ///
    /// # Errors
    ///
    /// As [`AvroFormatConfig::from_component_config`],
    /// [`SchemaRegistryStoreConfig::from_component_config`] and
    /// [`new`](Self::new), and at the section's `store` key when a
    /// `confluent` section names no store or a store of another kind, or
    /// when a `raw` or `single_object` section names one.
    pub fn from_component_config(
        section: &ComponentConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<AvroFormat, ConfigError> {
        let config = AvroFormatConfig::from_component_config(section)?;
        let registry = match config.mode {
            AvroMode::Confluent => {
                let store = section.store_of(STORE_KIND)?;
                let registry = SchemaRegistryStoreConfig::from_component_config(store)?;
                Some((registry, store.path()))
            }
            AvroMode::Raw | AvroMode::SingleObject => None,
        };
        Self::construct(
            &config,
            registry.as_ref().map(|(r, at)| (r, at)),
            &section.path(),
            io,
            SyncClock::system(),
        )
    }

    /// Test seam: time the negative cache, the fetch backoff and the
    /// unknown-id warning's rate limit on `clock`.
    ///
    /// A constructor, because the fetcher it spawns holds `clock`.
    ///
    /// Behind the off-by-default `testing` feature, outside the semver
    /// surface.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn new_on_clock(
        config: AvroFormatConfig,
        registry: Option<SchemaRegistryStoreConfig>,
        io: &tokio::runtime::Handle,
        clock: spate_core::clock::SharedClock,
    ) -> Result<AvroFormat, ConfigError> {
        let store_at = SectionPath::unplaced(STORE_KIND);
        Self::construct(
            &config,
            registry.as_ref().map(|r| (r, &store_at)),
            &SectionPath::unplaced(COMPONENT_TYPE),
            io,
            SyncClock::new(clock),
        )
    }

    /// Builds the format from `config` under `at` and, in mode `confluent`,
    /// the registry's store under its own path.
    fn construct(
        config: &AvroFormatConfig,
        registry: Option<(&SchemaRegistryStoreConfig, &SectionPath)>,
        at: &SectionPath,
        io: &tokio::runtime::Handle,
        clock: SyncClock,
    ) -> Result<AvroFormat, ConfigError> {
        let checked = match (config.checked(at)?, registry) {
            (Checked::Confluent, Some((store, store_at))) => {
                Resolved::Confluent(store, store_at.clone(), store.check(store_at)?)
            }
            (Checked::Confluent, None) => {
                return Err(at.invalid("store", "is required in mode `confluent`"));
            }
            (Checked::Fixed { mode, .. }, Some(_)) => {
                return Err(at.invalid("store", format!("is not used in mode `{mode}`")));
            }
            (Checked::Fixed { schema, .. }, None) => Resolved::Fixed(schema),
        };
        let reader_side = config
            .reader_schema
            .as_ref()
            .map(|s| {
                let schema = Arc::new(s.load(at, "reader_schema")?);
                ReaderSide::compile(schema)
                    .map(Arc::new)
                    .map_err(|e| at.invalid("reader_schema", e))
            })
            .transpose()?;
        let mode = match checked {
            Resolved::Confluent(store, store_at, url) => {
                let basic_auth = store
                    .username
                    .as_ref()
                    .map(|u| (u.clone(), store.password.clone()));
                if url.scheme() == "http"
                    && store
                        .password
                        .as_ref()
                        .is_some_and(|p| !p.expose().is_empty())
                {
                    store_at.warn_cleartext_credential("password", "url uses http://");
                }
                let rejection = Rejection::default();
                let http = http_client(store.tls.root_ca.as_deref(), url.scheme(), &store_at)?;
                let endpoint = Arc::new(Endpoint::new(url, basic_auth));
                let handle = spawn_fetcher(
                    http.clone(),
                    Arc::clone(&endpoint),
                    Arc::clone(&rejection),
                    config.negative_cache_ttl,
                    clock,
                    io,
                );
                if !config.prewarm_subjects.is_empty() {
                    let subjects = config.prewarm_subjects.clone();
                    let cache = Arc::clone(&handle.cache);
                    let prewarm = async move {
                        crate::registry::prewarm(&http, &endpoint, &subjects, &cache, &rejection)
                            .await;
                    };
                    // Detached: the pre-warm ends once it has walked the subject list.
                    spate_core::task::spawn_on("avro-registry-prewarm", prewarm, io).detach();
                }
                SchemaSourceMode::Confluent {
                    registry: handle,
                    memo: crate::cache::SchemaCache::empty_snapshot(),
                }
            }
            Resolved::Fixed(schema) => {
                let schema = Self::fixed_schema(schema, at)?;
                if config.mode == AvroMode::SingleObject {
                    // The single-object header fingerprint is computed from
                    // the parsed schema, which `fixed_schema` has confirmed.
                    let apache = schema.schema.as_ref().map_err(|reason| {
                        at.invalid(
                            "schema",
                            format!(
                                "mode `single_object` computes the header fingerprint with the \
                                 apache parser, which rejected the schema: {reason}"
                            ),
                        )
                    })?;
                    let fp = apache.fingerprint::<Rabin>();
                    let bytes: [u8; 8] =
                        fp.bytes.as_slice().try_into().map_err(|_| {
                            at.invalid("schema", "unexpected Rabin fingerprint width")
                        })?;
                    SchemaSourceMode::SingleObject {
                        schema,
                        fingerprint: u64::from_le_bytes(bytes),
                    }
                } else {
                    SchemaSourceMode::Raw { schema }
                }
            }
        };
        Ok(AvroFormat {
            core: DecoderCore::new(mode, reader_side),
            at: at.clone(),
        })
    }

    /// Compile the writer schema of a fixed-schema mode. A schema that cannot
    /// compile is refused here: built anyway, every record would surface as
    /// `SchemaUnavailable`, which under the default Skip policy drops and
    /// acks 100% of the input while watermarks advance.
    fn fixed_schema(
        source: &AvroSchemaSection,
        at: &SectionPath,
    ) -> Result<Arc<CompiledSchema>, ConfigError> {
        let json = source.load_text(at, "schema")?;
        // Compiled with apache-avro's parse panic caught.
        let compiled = CompiledSchema::compile(0, &json);
        if let Some(reason) = compiled.unusable_reason() {
            return Err(at.invalid("schema", reason));
        }
        Ok(Arc::new(compiled))
    }

    /// The dynamically-typed deserializer (emits [`crate::AvroValue`]).
    /// It refuses a datum past the limits on [`AvroValueDeserializer`].
    #[must_use]
    pub fn value_deserializer(&self) -> AvroValueDeserializer {
        AvroValueDeserializer::new(self.core.clone())
    }

    /// The serde-typed deserializer (emits `T`). It refuses a datum past the
    /// limits on [`AvroValueDeserializer`].
    #[must_use]
    pub fn serde_deserializer<T>(&self) -> AvroSerdeDeserializer<T>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        AvroSerdeDeserializer::new(self.core.clone())
    }

    /// The fixed schema's datum-path failure, if any. The single-pass spec
    /// can reject a schema the other paths accept (`duration`,
    /// `big-decimal`).
    fn fixed_datum_error(&self) -> Option<String> {
        match &self.core.mode {
            SchemaSourceMode::Raw { schema } | SchemaSourceMode::SingleObject { schema, .. } => {
                schema.datum.as_ref().err().cloned()
            }
            SchemaSourceMode::Confluent { .. } => None,
        }
    }

    /// The single-pass datum deserializer for any record family, owned or
    /// borrowed (see [`AvroDatumDeserializer`]'s zero-copy notes). For a
    /// plain owned `T`, [`Self::serde_datum_deserializer`] reads better.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] under the format's path for a configured
    /// `reader_schema`, because
    /// this path decodes in the writer schema's shape only (use
    /// `#[serde(default)]`/`#[serde(alias)]` on the record type for additive
    /// evolution, or [`Self::serde_deserializer`] for Avro's full resolution rules),
    /// and for a fixed schema the datum path cannot decode
    /// (`duration`/`big-decimal` logical types). Deferring either would
    /// surface every record as `SchemaUnavailable` and drop the whole stream
    /// under the default Skip policy.
    pub fn datum_deserializer<F>(&self) -> Result<AvroDatumDeserializer<F>, ConfigError>
    where
        F: spate_core::deser::RecFamily,
        for<'buf> F::Rec<'buf>: serde::Deserialize<'buf>,
    {
        if self.core.reader_schema.is_some() {
            return Err(self.at.invalid(
                "reader_schema",
                "is not applied by the datum deserializer (records decode in the writer \
                 schema's shape; use `#[serde(default)]`/`#[serde(alias)]` on the record type, \
                 or `serde_deserializer` for Avro schema resolution)",
            ));
        }
        if let Some(reason) = self.fixed_datum_error() {
            return Err(self.at.invalid("schema", reason));
        }
        Ok(AvroDatumDeserializer::new(self.core.clone()))
    }

    /// The single-pass datum deserializer emitting an owned `T`, the
    /// convenience form of [`Self::datum_deserializer`] for the common case.
    ///
    /// # Errors
    ///
    /// As [`Self::datum_deserializer`].
    pub fn serde_datum_deserializer<T>(
        &self,
    ) -> Result<AvroDatumDeserializer<spate_core::deser::Owned<T>>, ConfigError>
    where
        T: serde::de::DeserializeOwned + Send + 'static,
    {
        self.datum_deserializer::<spate_core::deser::Owned<T>>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::{ComponentConfig, PipelineConfig};

    const SCHEMA: &str = r#"{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}"#;

    fn component(yaml: &str) -> ComponentConfig {
        spate_test::component_config("avro", yaml)
    }

    /// The section as serde reads it, before `validate`.
    fn parsed(yaml: &str) -> AvroFormatConfig {
        component(yaml).deserialize_into().unwrap()
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn build(
        config: &AvroFormatConfig,
        rt: &tokio::runtime::Runtime,
    ) -> Result<AvroFormat, ConfigError> {
        AvroFormat::new(config.clone(), None, rt.handle())
    }

    fn build_with(
        config: &AvroFormatConfig,
        store: &SchemaRegistryStoreConfig,
        rt: &tokio::runtime::Runtime,
    ) -> Result<AvroFormat, ConfigError> {
        AvroFormat::new(config.clone(), Some(store.clone()), rt.handle())
    }

    fn build_yaml(yaml: &str, rt: &tokio::runtime::Runtime) -> Result<AvroFormat, ConfigError> {
        AvroFormat::from_component_config(&component(yaml), rt.handle())
    }

    /// The `deserializer:` section of a loaded pipeline whose `avro` body is
    /// `avro`, naming the store `sr` whose body is `store` when one is given.
    fn placed(avro: &str, store: Option<&str>) -> ComponentConfig {
        let avro = avro.replace('\n', "\n    ");
        let yaml = match store {
            Some(store) => format!(
                "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
                 stores:\n  sr:\n    {store}\ndeserializer:\n  store: sr\n  avro:\n    {avro}\n"
            ),
            None => format!(
                "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
                 deserializer:\n  avro:\n    {avro}\n"
            ),
        };
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        cfg.deserializer.expect("declared")
    }

    /// A format built from `avro` under a pipeline whose `schema_registry`
    /// store `sr` has the body `registry`.
    fn build_placed(
        avro: &str,
        registry: &str,
        rt: &tokio::runtime::Runtime,
    ) -> Result<AvroFormat, ConfigError> {
        let section = placed(avro, Some(&format!("schema_registry: {registry}")));
        AvroFormat::from_component_config(&section, rt.handle())
    }

    fn store(url: &str) -> SchemaRegistryStoreConfig {
        SchemaRegistryStoreConfig::new(url)
    }

    fn refusal(result: Result<AvroFormat, ConfigError>) -> String {
        result.map(|_| ()).unwrap_err().to_string()
    }

    fn assert_credential_error(error: &ConfigError) {
        for printed in [error.to_string(), format!("{error:?}")] {
            for field in ["schema_registry.url", "`username`", "`password`"] {
                assert!(printed.contains(field), "{printed}");
            }
            for secret in ["urluser", "urlsecret", "configuredsecret", "https://"] {
                assert!(!printed.contains(secret), "{printed}");
            }
        }
    }

    /// Parsed URL credentials fail `validate` and the build with a redacted
    /// error. Regression for #876.
    #[test]
    fn registry_url_credentials_are_rejected_from_a_config() {
        let rt = runtime();
        for url in [
            "https://urluser:urlsecret@sr",
            "https://urluser@sr",
            "https://:urlsecret@sr",
            "https://url%75ser:url%73ecret@sr",
            "https:///urluser:urlsecret@sr",
            "https://urluser:@sr",
        ] {
            if url == "https://urluser:@sr" {
                let parsed = reqwest::Url::parse(url).unwrap();
                assert_eq!(parsed.username(), "urluser");
                assert_eq!(parsed.password(), None);
            }
            if url == "https://:urlsecret@sr" {
                let parsed = reqwest::Url::parse(url).unwrap();
                assert_eq!(parsed.username(), "");
                assert_eq!(parsed.password(), Some("urlsecret"));
            }
            for configured in [false, true] {
                let mut registry = store(url);
                if configured {
                    registry.username = Some("svc".into());
                    registry.password = Some("configuredsecret".into());
                }
                assert_credential_error(&registry.validate().unwrap_err());
                let config = AvroFormatConfig::confluent();
                assert_credential_error(
                    &build_with(&config, &registry, &rt).map(|_| ()).unwrap_err(),
                );
            }
        }
    }

    /// A store read from a pipeline file rejects both URL-only and
    /// dual-source credentials. Regression for #876.
    #[test]
    fn registry_url_credentials_are_rejected_from_component() {
        let rt = runtime();
        for fields in ["", ", username: svc, password: configuredsecret"] {
            let registry = format!("{{url: 'https://urluser:urlsecret@sr'{fields}}}");
            assert_credential_error(&build_placed("{}", &registry, &rt).map(|_| ()).unwrap_err());
        }
    }

    /// Credential rejection precedes reader-schema loading with prewarm enabled.
    /// Regression for #876.
    #[test]
    fn registry_url_credentials_reject_before_reader_schema() {
        let rt = runtime();
        let avro = "reader_schema: {inline: invalid-schema}\nprewarm_subjects: [orders-value]";
        let registry = "{url: 'https://urluser:urlsecret@sr'}";
        assert_credential_error(&build_placed(avro, registry, &rt).map(|_| ()).unwrap_err());
    }

    /// Credential rejection precedes TLS/client construction with prewarm enabled.
    /// Regression for #876.
    #[test]
    fn registry_url_credentials_reject_before_tls_client() {
        let rt = runtime();
        let registry = "{url: 'https://urluser:urlsecret@sr', \
                        tls: {root_ca: /nonexistent-spate-876/ca.pem}}";
        let avro = "prewarm_subjects: [orders-value]";
        assert_credential_error(&build_placed(avro, registry, &rt).map(|_| ()).unwrap_err());
    }

    /// A password without a username, an empty one included, fails ahead of
    /// reader-schema loading and TLS client construction, with an error that
    /// names both fields and never the password. Regression for #1034.
    #[test]
    fn a_registry_password_without_a_username_is_rejected() {
        let rt = runtime();
        let password_only = |password: &str| {
            let mut registry = store("http://127.0.0.1:1");
            registry.password = Some(password.into());
            registry
        };
        let config = AvroFormatConfig::confluent();
        let registry = "{url: 'https://sr', password: s3cret, \
                        tls: {root_ca: /nonexistent-spate-1034/ca.pem}}";
        let avro = "reader_schema: {inline: invalid-schema}\nprewarm_subjects: [orders-value]";
        for (error, at) in [
            (
                build_with(&config, &password_only("s3cret"), &rt)
                    .map(|_| ())
                    .unwrap_err(),
                "schema_registry",
            ),
            (
                build_with(&config, &password_only(""), &rt)
                    .map(|_| ())
                    .unwrap_err(),
                "schema_registry",
            ),
            (
                build_placed(avro, registry, &rt).map(|_| ()).unwrap_err(),
                "stores.sr.schema_registry",
            ),
        ] {
            assert_eq!(
                error.to_string(),
                format!("{at}.password: is set, but `username` is not")
            );
            assert!(!format!("{error:?}").contains("s3cret"), "{error:?}");
        }
    }

    /// A fixed-schema section that names a store is refused at its `store`
    /// key before the store is read, through both readers, so a store whose
    /// URL carries a password is not echoed.
    #[test]
    fn a_fixed_schema_mode_refuses_a_store() {
        let rt = runtime();
        for (mode, registry) in [
            ("raw", "{url: http://sr, password: s3cret}"),
            ("single_object", "{url: 'http://u:s3cret@sr'}"),
        ] {
            let avro = format!("mode: {mode}\nschema: {{inline: '{SCHEMA}'}}");
            let section = placed(&avro, Some(&format!("schema_registry: {registry}")));
            let expected = "deserializer.store: this component reaches no remote system and \
                            takes no store; remove `store:`";
            let err = AvroFormatConfig::from_component_config(&section).unwrap_err();
            assert_eq!(err.to_string(), expected, "{mode}");
            let err = refusal(AvroFormat::from_component_config(&section, rt.handle()));
            assert_eq!(err, expected, "{mode}");
        }
    }

    /// A format built in code is refused at `avro.store` when its mode and
    /// the store passed disagree.
    #[test]
    fn new_refuses_a_store_its_mode_does_not_take() {
        let rt = runtime();
        assert_eq!(
            refusal(build(&AvroFormatConfig::confluent(), &rt)),
            "avro.store: is required in mode `confluent`"
        );
        let registry = store("http://u:s3cret@sr");
        for (mode, config) in [
            (
                "raw",
                AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA)),
            ),
            (
                "single_object",
                AvroFormatConfig::single_object(AvroSchemaSection::inline(SCHEMA)),
            ),
        ] {
            assert_eq!(
                refusal(build_with(&config, &registry, &rt)),
                format!("avro.store: is not used in mode `{mode}`")
            );
        }
    }

    /// A `confluent` section that names no store, or a store of another
    /// kind, is refused at its `store` key.
    #[test]
    fn a_confluent_section_needs_a_schema_registry_store() {
        let rt = runtime();
        let none = placed("{}", None);
        assert_eq!(
            refusal(AvroFormat::from_component_config(&none, rt.handle())),
            "deserializer.store: names no store; add `store:` naming a `schema_registry` store"
        );
        let kafka = placed("{}", Some("kafka: { brokers: \"k:9092\" }"));
        assert_eq!(
            refusal(AvroFormat::from_component_config(&kafka, rt.handle())),
            "deserializer.store: store \"sr\" is a `kafka` store; this section needs a \
             `schema_registry` store"
        );
    }

    /// The registry's settings are store keys, so a `registry` key in the
    /// section is an unknown field.
    #[test]
    fn a_registry_key_in_the_section_is_an_unknown_field() {
        let err = component("registry: {url: 'http://sr'}")
            .deserialize_kind::<AvroFormatConfig>("avro")
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("avro.registry: unknown field `registry`"),
            "{err}"
        );
    }

    /// Credential-free parsed URLs accept configured auth and `@` in path/query data.
    #[test]
    fn credential_free_registry_urls_are_accepted() {
        let rt = runtime();
        for url in [
            "https://sr",
            "https://sr/path@data?value=@data",
            "https://sr/path%40data?value=%40data",
            "https://:@sr",
        ] {
            if url == "https://:@sr" {
                let parsed = reqwest::Url::parse(url).unwrap();
                assert_eq!(parsed.username(), "");
                assert_eq!(parsed.password(), None);
            }
            for configured in [false, true] {
                let mut registry = store(url);
                if configured {
                    registry.username = Some("svc".into());
                    registry.password = Some("configuredsecret".into());
                }
                build_with(&AvroFormatConfig::confluent(), &registry, &rt).unwrap();
            }
        }
    }

    const CLEARTEXT: &str = "the credential is sent without TLS";

    /// The cleartext-credential lines `build` logs, and every line it logs.
    fn cleartext_lines(build: impl FnOnce()) -> (Vec<String>, Vec<String>) {
        let lines = spate_test::capture_logs(tracing::Level::INFO, build);
        let cleartext = lines
            .iter()
            .filter(|line| line.contains(CLEARTEXT))
            .cloned()
            .collect();
        (cleartext, lines)
    }

    fn registry_store(url: &str, password: Option<&str>) -> SchemaRegistryStoreConfig {
        let mut registry = store(url);
        registry.username = Some("svc".into());
        registry.password = password.map(Into::into);
        registry
    }

    /// A registry password sent to an `http://` registry logs one warning that
    /// names the store's key and never the password. An `https://` registry,
    /// an empty password and no password log none.
    #[test]
    fn a_registry_password_over_http_logs_one_warning() {
        let rt = runtime();
        for (case, url, secret, warns) in [
            ("http", "http://127.0.0.1:1", Some("hunter2"), true),
            (
                "upper-case scheme",
                "HTTP://127.0.0.1:1",
                Some("hunter2"),
                true,
            ),
            ("https", "https://127.0.0.1:1", Some("hunter2"), false),
            ("empty", "http://127.0.0.1:1", Some(""), false),
            ("absent", "http://127.0.0.1:1", None, false),
        ] {
            let registry = registry_store(url, secret);
            let (cleartext, lines) = cleartext_lines(|| {
                build_with(&AvroFormatConfig::confluent(), &registry, &rt).unwrap();
            });
            let expected: &[&str] = if warns {
                &["schema_registry.password: url uses http://; \
                   the credential is sent without TLS"]
            } else {
                &[]
            };
            assert_eq!(cleartext.len(), expected.len(), "{case}: {lines:?}");
            for (line, want) in cleartext.iter().zip(expected) {
                assert!(line.contains("WARN") && line.contains(want), "{line}");
            }
            assert!(!lines.iter().any(|l| l.contains("hunter2")), "{lines:?}");
        }
    }

    /// A store the format refuses logs no warning, even when its password
    /// would cross `http://`: the warning follows the store's own checks.
    #[test]
    fn a_refused_registry_logs_no_cleartext_warning() {
        let rt = runtime();
        let mut registry = registry_store("http://127.0.0.1:1", Some("hunter2"));
        registry.tls.root_ca = Some(std::path::PathBuf::from("/nonexistent-spate-1647/ca.pem"));
        let (cleartext, lines) = cleartext_lines(|| {
            let err = refusal(build_with(&AvroFormatConfig::confluent(), &registry, &rt));
            assert!(err.contains("schema_registry.tls.root_ca"), "{err}");
        });
        assert!(cleartext.is_empty(), "{lines:?}");
    }

    #[test]
    fn full_confluent_section_parses() {
        let section = placed(
            r#"mode: confluent
prewarm_subjects: [orders-value, users-value]
negative_cache_ttl: 45s
reader_schema:
  inline: '{"type":"record","name":"E","fields":[{"name":"id","type":"long"}]}'"#,
            Some("schema_registry: {url: 'http://sr:8081', username: svc, password: secret}"),
        );
        let config = AvroFormatConfig::from_component_config(&section).unwrap();
        assert_eq!(config.mode, AvroMode::Confluent);
        assert_eq!(config.prewarm_subjects.len(), 2);
        assert_eq!(config.negative_cache_ttl, Duration::from_secs(45));
        let rt = runtime();
        AvroFormat::from_component_config(&section, rt.handle()).unwrap();
    }

    #[test]
    fn datum_deserializer_refuses_a_reader_schema() {
        let rt = runtime();
        let yaml = format!(
            "mode: raw\nschema: {{inline: '{SCHEMA}'}}\nreader_schema: {{inline: '{SCHEMA}'}}"
        );
        let builder = build_yaml(&yaml, &rt).unwrap();
        // The Value/serde paths accept a reader schema; the datum path
        // gates it at build time, not per record.
        let _ = builder.value_deserializer();
        let err = builder
            .serde_datum_deserializer::<TestRec>()
            .map(|_| ())
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "avro.reader_schema: is not applied by the datum deserializer \
             (records decode in the writer schema's shape; use \
             `#[serde(default)]`/`#[serde(alias)]` on the record type, or `serde_deserializer` for \
             Avro schema resolution)"
        );
    }

    #[test]
    fn datum_deserializer_refuses_a_duration_schema_the_other_paths_accept() {
        let rt = runtime();
        let duration = r#"{"type":"record","name":"R","fields":[{"name":"d",
            "type":{"type":"fixed","name":"F","size":12,"logicalType":"duration"}}]}"#
            .replace('\n', " ");
        let builder =
            build_yaml(&format!("mode: raw\nschema: {{inline: '{duration}'}}"), &rt).unwrap();
        let _ = builder.value_deserializer();
        let err = builder
            .serde_datum_deserializer::<TestRec>()
            .map(|_| ())
            .unwrap_err();
        let err = err.to_string();
        assert!(
            err.starts_with("avro.schema: schema 0 is not usable on the datum path: "),
            "{err}"
        );
        assert!(err.contains("does not support"), "{err}");
    }

    #[test]
    fn serde_datum_deserializer_happy_path() {
        let rt = runtime();
        let builder = build(
            &AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA)),
            &rt,
        )
        .unwrap();
        builder.serde_datum_deserializer::<TestRec>().unwrap();
        builder
            .datum_deserializer::<spate_core::deser::Owned<TestRec>>()
            .unwrap();
    }

    #[derive(Debug, serde::Deserialize)]
    #[expect(dead_code, reason = "datum-gate shape only")]
    struct TestRec {
        id: i64,
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let section = component("mode: raw\nschema: {inline: '\"long\"'}\nturbo: true\n");
        let err = AvroFormatConfig::from_component_config(&section).unwrap_err();
        assert_eq!(
            err.to_string(),
            "avro.turbo: unknown field `turbo`, expected one of `mode`, `prewarm_subjects`, \
             `negative_cache_ttl`, `reader_schema`, `schema`"
        );
    }

    /// Each rule `validate` holds, with its whole refusal, on a config built
    /// in code and checked with no runtime.
    #[test]
    fn validate_refuses_each_rule_without_a_runtime() {
        let schema = || AvroSchemaSection::inline(SCHEMA);
        let both = AvroSchemaSection {
            inline: Some(SCHEMA.into()),
            path: Some("/etc/e.avsc".into()),
        };
        let fixed = |mode: AvroMode| AvroFormatConfig {
            mode,
            ..AvroFormatConfig::raw(schema())
        };
        let cases: Vec<(&str, AvroFormatConfig, &str)> = vec![
            (
                "ttl floor",
                AvroFormatConfig {
                    negative_cache_ttl: Duration::from_millis(99),
                    ..AvroFormatConfig::raw(schema())
                },
                "avro.negative_cache_ttl: must be at least 100ms; found 99ms: a \
                 shorter entry can expire before the blocked record is replayed, and each \
                 replay then fetches the schema id again",
            ),
            (
                "confluent with schema",
                AvroFormatConfig {
                    schema: Some(schema()),
                    ..AvroFormatConfig::confluent()
                },
                "avro.schema: is only used in modes `raw` and `single_object`; in \
                 mode `confluent` writer schemas come from the registry (use `reader_schema` to \
                 pin the resolved shape)",
            ),
            (
                "raw without schema",
                AvroFormatConfig {
                    schema: None,
                    ..fixed(AvroMode::Raw)
                },
                "avro.schema: is required in mode `raw` (`inline` or `path`)",
            ),
            (
                "single_object without schema",
                AvroFormatConfig {
                    schema: None,
                    ..fixed(AvroMode::SingleObject)
                },
                "avro.schema: is required in mode `single_object` (`inline` or `path`)",
            ),
            (
                "raw with prewarm",
                AvroFormatConfig {
                    prewarm_subjects: vec!["x".into()],
                    ..fixed(AvroMode::Raw)
                },
                "avro.prewarm_subjects: requires mode `confluent`",
            ),
            (
                "single_object with prewarm",
                AvroFormatConfig {
                    prewarm_subjects: vec!["x".into()],
                    ..fixed(AvroMode::SingleObject)
                },
                "avro.prewarm_subjects: requires mode `confluent`",
            ),
            (
                "single_object with reader_schema",
                AvroFormatConfig {
                    reader_schema: Some(schema()),
                    ..fixed(AvroMode::SingleObject)
                },
                "avro.reader_schema: is not supported in mode `single_object`, \
                 which decodes with the configured `schema` directly",
            ),
            (
                "schema with both",
                AvroFormatConfig::raw(both.clone()),
                "avro.schema: needs exactly one of `inline` or `path`",
            ),
            (
                "schema with neither",
                AvroFormatConfig::raw(AvroSchemaSection::default()),
                "avro.schema: needs exactly one of `inline` or `path`",
            ),
            (
                "reader_schema with both",
                AvroFormatConfig {
                    reader_schema: Some(both),
                    ..fixed(AvroMode::Raw)
                },
                "avro.reader_schema: needs exactly one of `inline` or `path`",
            ),
            (
                "reader_schema with neither",
                AvroFormatConfig {
                    reader_schema: Some(AvroSchemaSection::default()),
                    ..fixed(AvroMode::Raw)
                },
                "avro.reader_schema: needs exactly one of `inline` or `path`",
            ),
        ];
        for (case, config, expected) in cases {
            let err = config.validate().expect_err(case);
            assert_eq!(err.to_string(), expected, "{case}");
        }
    }

    /// A `schema` or `reader_schema` loaded from YAML with both `inline` and
    /// `path`, or neither, is refused by name.
    #[test]
    fn a_yaml_schema_source_needs_exactly_one_of_inline_or_path() {
        for (yaml, expected) in [
            (
                "mode: raw\nschema: {}",
                "avro.schema: needs exactly one of `inline` or `path`",
            ),
            (
                "mode: raw\nschema: {inline: x, path: /etc/e.avsc}",
                "avro.schema: needs exactly one of `inline` or `path`",
            ),
            (
                "mode: raw\nschema: {inline: x}\nreader_schema: {}",
                "avro.reader_schema: needs exactly one of `inline` or `path`",
            ),
            (
                "mode: raw\nschema: {inline: x}\nreader_schema: {inline: x, path: /etc/e.avsc}",
                "avro.reader_schema: needs exactly one of `inline` or `path`",
            ),
        ] {
            let err = AvroFormatConfig::from_component_config(&component(yaml)).unwrap_err();
            assert_eq!(err.to_string(), expected, "{yaml}");
        }
    }

    /// The config's own constructor validates: the format validating again
    /// would hide a constructor that skipped it.
    #[test]
    fn config_from_component_config_validates() {
        let err = AvroFormatConfig::from_component_config(&component("mode: raw")).unwrap_err();
        assert_eq!(
            err.to_string(),
            "avro.schema: is required in mode `raw` (`inline` or `path`)"
        );
    }

    /// A config built in code is refused by `new` exactly as `validate`
    /// refuses it.
    #[test]
    fn new_applies_validate() {
        let rt = runtime();
        let config = AvroFormatConfig::raw(AvroSchemaSection::default());
        assert_eq!(
            refusal(build(&config, &rt)),
            config.validate().unwrap_err().to_string()
        );
    }

    /// Each mode's constructor sets its mode and required field, equals the
    /// same section loaded from YAML, and validates and builds.
    #[test]
    fn mode_constructors_set_their_required_field() {
        let rt = runtime();
        let raw = AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA));
        assert_eq!(raw.mode, AvroMode::Raw);
        assert_eq!(
            raw.schema.as_ref().and_then(|s| s.inline.as_deref()),
            Some(SCHEMA)
        );
        let single = AvroFormatConfig::single_object(AvroSchemaSection::inline(SCHEMA));
        assert_eq!(single.mode, AvroMode::SingleObject);
        assert_eq!(
            single.schema.as_ref().and_then(|s| s.inline.as_deref()),
            Some(SCHEMA)
        );
        let confluent = AvroFormatConfig::confluent();
        assert_eq!(confluent.mode, AvroMode::Confluent);
        assert_eq!(
            parsed(&format!("mode: raw\nschema: {{inline: '{SCHEMA}'}}")),
            raw
        );
        assert_eq!(
            parsed(&format!(
                "mode: single_object\nschema: {{inline: '{SCHEMA}'}}"
            )),
            single
        );
        assert_eq!(parsed("mode: confluent"), confluent);
        for config in [&raw, &single, &confluent] {
            config.validate().unwrap();
        }
        build(&raw, &rt).unwrap();
        build(&single, &rt).unwrap();
        build_with(&confluent, &store("http://127.0.0.1:1"), &rt).unwrap();
    }

    /// The mode checks run before the reader schema is read.
    #[test]
    fn mode_checks_precede_the_reader_schema_load() {
        let rt = runtime();
        let config = AvroFormatConfig {
            mode: AvroMode::Raw,
            reader_schema: Some(AvroSchemaSection::path(
                "/nonexistent-spate-1600/reader.avsc",
            )),
            ..AvroFormatConfig::default()
        };
        assert_eq!(
            refusal(build(&config, &rt)),
            "avro.schema: is required in mode `raw` (`inline` or `path`)"
        );
    }

    /// `prewarm_subjects` and the single-object `reader_schema` refusals run
    /// before the writer schema is read.
    #[test]
    fn fixed_mode_rules_precede_the_schema_load() {
        let rt = runtime();
        let missing = || AvroSchemaSection::path("/nonexistent-spate-1600/writer.avsc");
        let prewarm = AvroFormatConfig {
            prewarm_subjects: vec!["orders-value".into()],
            ..AvroFormatConfig::raw(missing())
        };
        assert_eq!(
            refusal(build(&prewarm, &rt)),
            "avro.prewarm_subjects: requires mode `confluent`"
        );
        let reader = AvroFormatConfig {
            reader_schema: Some(AvroSchemaSection::inline(SCHEMA)),
            ..AvroFormatConfig::single_object(missing())
        };
        assert_eq!(
            refusal(build(&reader, &rt)),
            "avro.reader_schema: is not supported in mode `single_object`, which \
             decodes with the configured `schema` directly"
        );
    }

    fn ttl_refusal(found: &str) -> String {
        format!(
            "avro.negative_cache_ttl: must be at least 100ms; found {found}: \
             a shorter entry can expire before the blocked record is replayed, and each \
             replay then fetches the schema id again"
        )
    }

    /// Pins the negative cache TTL's floor at 100ms, inclusive and on the
    /// whole duration, in every mode, and the refusal's whole text.
    /// Regression for #1555.
    #[test]
    fn negative_cache_ttl_loads_at_its_floor_and_is_refused_a_nanosecond_under() {
        let rt = runtime();
        let modes = [
            "mode: confluent".to_owned(),
            format!("mode: raw\nschema: {{inline: '{SCHEMA}'}}"),
            format!("mode: single_object\nschema: {{inline: '{SCHEMA}'}}"),
        ];
        for mode in &modes {
            let build = |ttl: &str| {
                let avro = format!("{mode}\nnegative_cache_ttl: {ttl}");
                if mode == "mode: confluent" {
                    build_placed(&avro, "{url: 'http://sr'}", &rt)
                } else {
                    build_yaml(&avro, &rt)
                }
            };
            build("100ms").unwrap_or_else(|err| panic!("{mode}: the floor builds: {err}"));
            // The section is placed under `deserializer:` in mode `confluent`.
            let prefix = if mode == "mode: confluent" {
                "deserializer."
            } else {
                ""
            };
            for (ttl, found) in [("0s", "0s"), ("99ms 999us 999ns", "99ms 999us 999ns")] {
                let expected = format!("{prefix}{}", ttl_refusal(found));
                assert_eq!(refusal(build(ttl)), expected, "{mode}");
            }
        }
        let raw = |ttl: Duration| AvroFormatConfig {
            negative_cache_ttl: ttl,
            ..AvroFormatConfig::raw(AvroSchemaSection::inline(SCHEMA))
        };
        assert_eq!(
            refusal(build(
                &raw(Duration::from_millis(100) - Duration::from_nanos(1)),
                &rt
            )),
            ttl_refusal("99ms 999us 999ns")
        );
        build(&raw(Duration::MAX), &rt).expect("no ceiling");
    }

    /// Pins that the TTL floor is checked ahead of the mode arms' own
    /// refusals, where the registry tasks are spawned.
    #[test]
    fn negative_cache_ttl_is_refused_before_the_mode_checks() {
        let rt = runtime();
        let yaml = format!("schema: {{inline: '{SCHEMA}'}}\nnegative_cache_ttl: 0s");
        assert_eq!(refusal(build_yaml(&yaml, &rt)), ttl_refusal("0s"));
    }

    /// Pins that ten of the engine's default blocked-batch replays fit inside
    /// the TTL floor, so a held record reads its 404 verdict before the
    /// verdict expires and reaches its policy.
    #[test]
    fn the_default_blocked_batch_replay_fits_inside_the_ttl_floor() {
        let replay = spate_core::pipeline::RuntimeOptions::default().blocked_retry;
        assert!(
            replay.saturating_mul(10) <= MIN_NEGATIVE_CACHE_TTL,
            "a {replay:?} replay against a {MIN_NEGATIVE_CACHE_TTL:?} floor"
        );
    }

    /// Pins that the section's own rules are checked before its store's, so
    /// a section and store wrong in both ways name the section first.
    #[test]
    fn the_section_is_checked_before_its_store() {
        let rt = runtime();
        let config = AvroFormatConfig {
            negative_cache_ttl: Duration::ZERO,
            ..AvroFormatConfig::confluent()
        };
        assert_eq!(
            refusal(build_with(
                &config,
                &store("http://urluser:urlsecret@sr"),
                &rt
            )),
            ttl_refusal("0s")
        );
    }

    /// A fixed schema that does not compile fails the build in both fixed
    /// modes, since built anyway every record would be dropped under the
    /// default Skip policy. A schema read from a file builds.
    #[test]
    fn an_unusable_fixed_schema_fails_the_build() {
        let rt = runtime();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("e.avsc");
        std::fs::write(&path, SCHEMA).unwrap();
        build(&AvroFormatConfig::raw(AvroSchemaSection::path(&path)), &rt).unwrap();

        for config in [
            AvroFormatConfig::raw(AvroSchemaSection::inline("not json")),
            AvroFormatConfig::single_object(AvroSchemaSection::inline("not json")),
        ] {
            assert_eq!(
                refusal(build(&config, &rt)),
                "avro.schema: schema 0 is not usable: Failed to parse schema from JSON"
            );
        }
    }

    /// A fixed schema that parses but whose named types do not resolve fails
    /// the build in both fixed modes, whichever deserializer is built from it.
    #[test]
    fn a_fixed_schema_whose_names_do_not_resolve_fails_the_build() {
        let rt = runtime();
        let schema = || AvroSchemaSection::inline(crate::cache::DUPLICATE_NAME_SCHEMA);
        for config in [
            AvroFormatConfig::raw(schema()),
            AvroFormatConfig::single_object(schema()),
        ] {
            assert_eq!(
                refusal(build(&config, &rt)),
                "avro.schema: schema 0 is not usable: schema references cannot be \
                 resolved: Two named schema defined for same fullname: F."
            );
        }
    }
}
