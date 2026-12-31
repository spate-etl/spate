//! Opaque per-component configuration passthrough.

use super::ConfigError;
use super::redact;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

/// An opaque component section: `{ <component_type>: { ...connector config... } }`.
///
/// The framework records which component type the section selects (`kafka`,
/// `clickhouse`, `memory`, ...) and passes the body through untouched. A
/// component decodes its own section into its typed config with
/// [`deserialize_kind`](Self::deserialize_kind) and its component type,
/// which refuses a section that names another component. `chunk` is reserved: the framework refuses it inside any body,
/// so a connector must not declare a `chunk` field of its own.
///
/// The nested-block shape (exactly one key) lets every typed struct in the
/// tree keep `deny_unknown_fields`. A flattened shape would disable that
/// check.
///
/// The `source`, `deserializer`, sink and `feed` sections, and a sink's
/// `encoder:` block, may name a store beside the kind key, `store: <name>`,
/// which picks an entry of the config's `stores:` section. The connector
/// reads that store's body with [`store_of`](Self::store_of) and builds its
/// client from it.
#[derive(Clone, PartialEq)]
pub struct ComponentConfig {
    component_type: String,
    raw: serde_yaml::Value,
    /// Where this section sits in the pipeline config (`source`, `sink`,
    /// `sinks.<name>`, `deserializer`, `feed`, `lookups.<name>`,
    /// `stores.<name>`). Set after parsing, used to prefix error paths.
    section: Option<Cow<'static, str>>,
    /// The `store:` key beside the kind key: the name of a `stores:` entry.
    store_name: Option<String>,
    /// The named store's section, attached once the config resolves the
    /// name. Shared, so sections naming one store hold one body.
    store: Option<Arc<ComponentConfig>>,
}

/// The dotted path of a component section from the config root, such as
/// `source.kafka` or `sinks.eu.clickhouse`, for building a config error that
/// names where the section sits.
///
/// [`ComponentConfig::path`] gives the path of a loaded section, which names
/// the entry under `sinks:`. The constructors give the path for a config built
/// in code, which has no section.
///
/// # Examples
///
/// ```
/// use spate_core::config::SectionPath;
///
/// let err = SectionPath::source("kafka").invalid("group_id", "must not be empty");
/// assert_eq!(err.to_string(), "source.kafka.group_id: must not be empty");
///
/// let err = SectionPath::sink("kafka").invalid("topic", "must not be empty");
/// assert_eq!(err.to_string(), "sink.kafka.topic: must not be empty");
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionPath(String);

impl SectionPath {
    /// The path of the `source:` section selecting `tag`.
    #[must_use]
    pub fn source(tag: &str) -> SectionPath {
        SectionPath(format!("source.{tag}"))
    }

    /// The path of the single `sink:` section selecting `tag`.
    #[must_use]
    pub fn sink(tag: &str) -> SectionPath {
        SectionPath(format!("sink.{tag}"))
    }

    /// The path of the backend `tag` in the `feed:` section.
    #[must_use]
    pub fn feed(tag: &str) -> SectionPath {
        SectionPath(format!("feed.{tag}"))
    }

    /// The path of the `deserializer:` section selecting `tag`.
    ///
    /// ```
    /// use spate_core::config::SectionPath;
    ///
    /// let err = SectionPath::deserializer("avro").invalid("mode", "is not a mode");
    /// assert_eq!(err.to_string(), "deserializer.avro.mode: is not a mode");
    /// ```
    #[must_use]
    pub fn deserializer(tag: &str) -> SectionPath {
        SectionPath(format!("deserializer.{tag}"))
    }

    /// The path of a `kind` section that no config holds, such as a store
    /// built in code: the kind alone, as [`ComponentConfig::path`] gives a
    /// section that was never placed.
    ///
    /// ```
    /// use spate_core::config::SectionPath;
    ///
    /// let err = SectionPath::unplaced("kafka").invalid("brokers", "must not be empty");
    /// assert_eq!(err.to_string(), "kafka.brokers: must not be empty");
    /// ```
    #[must_use]
    pub fn unplaced(kind: &str) -> SectionPath {
        SectionPath(kind.to_owned())
    }

    /// The path `path` from the config root, such as `sinks.eu`.
    pub(crate) fn at(path: impl Into<String>) -> SectionPath {
        SectionPath(path.into())
    }

    /// A [`ConfigError::Component`] for a rule `field` breaks, with context
    /// `<path>.<field>`. `field` is the key's path inside the section, such as
    /// `topic` or `chunk.target_bytes`.
    #[must_use]
    pub fn invalid(&self, field: &str, message: impl Into<String>) -> ConfigError {
        ConfigError::Component {
            context: format!("{}.{field}", self.0),
            message: message.into(),
        }
    }

    /// A [`ConfigError::Component`] at `<path>.<field>` for a key that only
    /// reading uses, set where an encoder is built.
    ///
    /// Return it from a format's `encoder()` for each key only its
    /// deserializers read, when that key differs from its default. Accept a
    /// key at its default, since a defaulted field cannot be told from one
    /// left out.
    /// The text holds for any section the encoder was built from, so it
    /// names no other section.
    ///
    /// ```
    /// use spate_core::config::SectionPath;
    ///
    /// let err = SectionPath::unplaced("csv").read_only("header");
    /// assert_eq!(
    ///     err.to_string(),
    ///     "csv.header: only reading uses this key; leave it at its default to build an encoder",
    /// );
    /// ```
    #[must_use]
    pub fn read_only(&self, field: &str) -> ConfigError {
        self.invalid(
            field,
            "only reading uses this key; leave it at its default to build an encoder",
        )
    }

    /// A [`ConfigError::Component`] about the whole section, with context
    /// `<path>`. It serves an error no single field owns, and an error whose
    /// text already starts at its field, such as a
    /// [`ReservedKeyError`](super::ReservedKeyError).
    ///
    /// ```
    /// use spate_core::config::{Denylist, SectionPath};
    ///
    /// let owned = Denylist::new(&[("acks", "forced to all")]);
    /// let refusal = owned.check("rdkafka", ["acks"]).expect_err("owned key");
    /// let err = SectionPath::sink("kafka").error(refusal.to_string());
    /// assert_eq!(
    ///     err.to_string(),
    ///     "sink.kafka: rdkafka.\"acks\" cannot be overridden: forced to all"
    /// );
    /// ```
    #[must_use]
    pub fn error(&self, message: impl Into<String>) -> ConfigError {
        ConfigError::Component {
            context: self.0.clone(),
            message: message.into(),
        }
    }

    /// Logs a warning that the credential at `field` is sent without TLS.
    ///
    /// `reason` names the setting that leaves the connection unencrypted. The
    /// line reads `<path>.<field>: <reason>; the credential is sent without
    /// TLS`. Call it once, after the section's own checks pass and before the
    /// client is created.
    ///
    /// Both arguments are `'static`, so a value read from the config, such as
    /// a password or a URL, cannot reach the line.
    ///
    /// ```
    /// use spate_core::config::SectionPath;
    ///
    /// // Logs `sink.example.password: endpoint uses http://; the credential is
    /// // sent without TLS`.
    /// SectionPath::sink("example").warn_cleartext_credential("password", "endpoint uses http://");
    /// ```
    ///
    /// A string read at runtime does not compile:
    ///
    /// ```compile_fail
    /// use spate_core::config::SectionPath;
    ///
    /// let password = String::from("hunter2");
    /// SectionPath::sink("example").warn_cleartext_credential(&password, "endpoint uses http://");
    /// ```
    pub fn warn_cleartext_credential(&self, field: &'static str, reason: &'static str) {
        tracing::warn!(
            "{}.{field}: {reason}; the credential is sent without TLS",
            self.0
        );
    }
}

/// The path as [`invalid`](SectionPath::invalid) and
/// [`error`](SectionPath::error) write it, for a connector that hands a
/// position on as text.
///
/// ```
/// use spate_core::config::SectionPath;
///
/// let at = SectionPath::sink("example");
/// assert_eq!(format!("{at}.tls.root_ca"), "sink.example.tls.root_ca");
/// ```
impl fmt::Display for SectionPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// Hand-written: `raw` holds interpolated credentials. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl fmt::Debug for ComponentConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ComponentConfig {
            component_type,
            raw,
            section,
            store_name,
            store,
        } = self;
        f.debug_struct("ComponentConfig")
            .field("component_type", component_type)
            .field("raw", &redact::yaml(raw))
            .field("section", section)
            .field("store_name", store_name)
            .field("store", store)
            .finish()
    }
}

impl ComponentConfig {
    /// Which component implementation this section selects.
    #[must_use]
    pub fn component_type(&self) -> &str {
        &self.component_type
    }

    /// Deserialize the opaque body into `T`, whatever component the section
    /// names. A component reading its own section uses
    /// [`deserialize_kind`](Self::deserialize_kind), which checks the name
    /// first.
    ///
    /// Errors carry the full dotted path from the pipeline config root,
    /// e.g. `source.kafka: missing field \`topic\``, and name the
    /// expected type without the value.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when the body does not deserialize into `T`.
    pub fn deserialize_into<T: DeserializeOwned>(&self) -> Result<T, ConfigError> {
        decode_at(&self.raw, self.path(), None)
    }

    /// Deserialize the body of a section that must name the component
    /// `kind`. A component reads its own section through this, so a section
    /// written for another component, such as `encoder: { json: {} }` handed
    /// to a CSV format, fails before its body is read.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, YamlValue};
    ///
    /// let section = ComponentConfig::new("json", YamlValue::Mapping(Default::default()));
    ///
    /// let body: YamlValue = section.deserialize_kind("json")?;
    /// assert!(body.as_mapping().is_some());
    /// let err = section.deserialize_kind::<YamlValue>("csv").unwrap_err();
    /// assert_eq!(
    ///     err.to_string(),
    ///     "json: names `json`, but the component reading it takes `csv`; name it `csv:`"
    /// );
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at this section's [`path`](Self::path)
    /// when the section names a component other than `kind`, and as
    /// [`deserialize_into`](Self::deserialize_into) when the body does not
    /// deserialize into `T`.
    pub fn deserialize_kind<T: DeserializeOwned>(&self, kind: &str) -> Result<T, ConfigError> {
        if self.component_type != kind {
            return Err(self.path().error(format!(
                "names `{}`, but the component reading it takes `{kind}`; name it `{kind}:`",
                self.component_type
            )));
        }
        self.deserialize_into()
    }

    /// Whether the body is a mapping holding `key`. A non-mapping body (a
    /// `memory:` null, a scalar) holds no key.
    pub(crate) fn has_body_key(&self, key: &str) -> bool {
        self.raw.as_mapping().is_some_and(|m| m.contains_key(key))
    }

    /// This section's path from the config root, such as `source.kafka` or
    /// `sinks.eu.clickhouse`. A section built with [`new`](Self::new) and
    /// never placed in a [`PipelineConfig`](super::PipelineConfig) has no
    /// position, and its path is the component type alone.
    #[must_use]
    pub fn path(&self) -> SectionPath {
        match &self.section {
            Some(section) => SectionPath(format!("{section}.{}", self.component_type)),
            None => SectionPath::unplaced(&self.component_type),
        }
    }

    pub(super) fn set_section(&mut self, section: impl Into<Cow<'static, str>>) {
        self.section = Some(section.into());
    }

    /// The store this section names with `store:`, when the config holds a
    /// store of that name. `None` when the section names no store.
    ///
    /// The store is attached by [`PipelineConfig::from_str`] and
    /// [`from_path`](super::PipelineConfig::from_path), by
    /// [`PipelineConfig::with_store`], and by
    /// [`Pipeline::from_config`](crate::pipeline::Pipeline::from_config). A
    /// section assigned to a config field after those calls gets its store
    /// from `Pipeline::from_config`.
    ///
    /// [`PipelineConfig::from_str`]: super::PipelineConfig::from_str
    /// [`PipelineConfig::with_store`]: super::PipelineConfig::with_store
    #[must_use]
    pub fn store(&self) -> Option<&ComponentConfig> {
        self.store.as_deref()
    }

    /// The store this section names, which must be a `kind` store. A
    /// connector that reaches a remote system calls this to read its
    /// connection settings.
    ///
    /// ```
    /// use spate_core::config::PipelineConfig;
    ///
    /// let cfg = PipelineConfig::from_str(r#"
    /// pipeline: { name: demo }
    /// stores:
    ///   events: { kafka: { brokers: "k1:9092" } }
    /// source: { store: events, kafka: { topic: orders } }
    /// sink: { memory: {} }
    /// "#)?;
    ///
    /// assert_eq!(cfg.source.store_of("kafka")?.component_type(), "kafka");
    /// let err = cfg.source.store_of("clickhouse").unwrap_err();
    /// assert_eq!(
    ///     err.to_string(),
    ///     "source.store: store \"events\" is a `kafka` store; this section needs a `clickhouse` store"
    /// );
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at `<section>.store` when the section names
    /// no store, names one the config has not attached yet, or names a store
    /// of another kind.
    pub fn store_of(&self, kind: &str) -> Result<&ComponentConfig, ConfigError> {
        let Some(name) = &self.store_name else {
            return Err(self.store_error(format!(
                "names no store; add `store:` naming a `{kind}` store"
            )));
        };
        let Some(store) = &self.store else {
            return Err(self.store_error(format!(
                "store {name:?} is not attached; load the config from a file, add the store \
                 with PipelineConfig::with_store, or build the pipeline with \
                 Pipeline::from_config"
            )));
        };
        if store.component_type != kind {
            return Err(self.store_error(format!(
                "store {name:?} is a `{}` store; this section needs a `{kind}` store",
                store.component_type
            )));
        }
        Ok(store)
    }

    /// The store this section names, which must be a `kind` store, or `None`
    /// when it names none. A role whose system needs no connection for some
    /// inputs, such as a local path, calls this, so a store the section names
    /// is used or refused, never dropped.
    ///
    /// ```
    /// use spate_core::config::PipelineConfig;
    ///
    /// let cfg = PipelineConfig::from_str(r#"
    /// pipeline: { name: demo }
    /// source: { kafka: { topic: orders } }
    /// sink: { memory: {} }
    /// "#)?;
    ///
    /// assert!(cfg.source.store_if_named("kafka")?.is_none());
    /// let unattached = cfg.source.clone().with_store_name("events");
    /// assert_eq!(
    ///     unattached.store_if_named("kafka").unwrap_err().to_string(),
    ///     "source.store: store \"events\" is not attached; load the config from a file, \
    ///      add the store with PipelineConfig::with_store, or build the pipeline with \
    ///      Pipeline::from_config"
    /// );
    /// # Ok::<(), spate_core::config::ConfigError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// As [`store_of`](Self::store_of), when the section names a store.
    pub fn store_if_named(&self, kind: &str) -> Result<Option<&ComponentConfig>, ConfigError> {
        match self.store_name {
            Some(_) => self.store_of(kind).map(Some),
            None => Ok(None),
        }
    }

    /// Refuse a `store:` on this section. A component that reaches no remote
    /// system, such as a generator or an in-process feed, calls this so a
    /// store named beside it fails before the pipeline starts.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] at `<section>.store` when the section names
    /// a store.
    pub fn refuse_store(&self) -> Result<(), ConfigError> {
        match self.store_name {
            Some(_) => Err(self.store_error(
                "this component reaches no remote system and takes no store; remove `store:`",
            )),
            None => Ok(()),
        }
    }

    /// The same section naming the store `name`, as `store: <name>` beside
    /// the kind key does in a file. The store is a `stores:` entry, added in
    /// code with [`PipelineConfig::with_store`](super::PipelineConfig::with_store).
    #[must_use]
    pub fn with_store_name(mut self, name: impl Into<String>) -> ComponentConfig {
        self.store_name = Some(name.into());
        self
    }

    /// The name this section's `store:` key gives, if any.
    pub(crate) fn store_name(&self) -> Option<&str> {
        self.store_name.as_deref()
    }

    pub(super) fn attach_store(&mut self, store: Option<Arc<ComponentConfig>>) {
        self.store = store;
    }

    /// A [`ConfigError::Component`] about this section's `store` key, at
    /// `<section>.store`, or `<component type>.store` for a section that was
    /// never placed in a config.
    pub(super) fn store_error(&self, message: impl Into<String>) -> ConfigError {
        let position = self.section.as_deref().unwrap_or(&self.component_type);
        SectionPath::at(position).invalid("store", message)
    }

    /// Set the store name from the value of a section's `store` key. A null
    /// value names no store.
    pub(super) fn named_by<E: serde::de::Error>(
        mut self,
        store: Option<serde_yaml::Value>,
    ) -> Result<ComponentConfig, E> {
        self.store_name = store
            .map(|v| Option::<String>::deserialize(v).map_err(|e| E::custom(format!("store: {e}"))))
            .transpose()?
            .flatten();
        Ok(self)
    }

    /// Build a component config programmatically (primarily for tests and
    /// `spate-test` pipelines that skip YAML).
    ///
    /// `raw` is the opaque connector body as a [`YamlValue`](super::YamlValue)
    /// (a `spate-core` re-export of `yaml_serde`'s `Value`), passed through
    /// untouched as on the YAML path.
    pub fn new(component_type: impl Into<String>, raw: super::YamlValue) -> Self {
        ComponentConfig {
            component_type: component_type.into(),
            raw,
            section: None,
            store_name: None,
            store: None,
        }
    }
}

/// `value` decoded as `T`. An error is a [`ConfigError::Component`] at `at`,
/// then the optional sub-block `suffix` (e.g. `chunk`), then the key inside it
/// that failed.
pub(super) fn decode_at<T: DeserializeOwned>(
    value: &serde_yaml::Value,
    at: SectionPath,
    suffix: Option<&str>,
) -> Result<T, ConfigError> {
    serde_path_to_error::deserialize(value.clone()).map_err(|e| component_error(at, suffix, e))
}

fn component_error(
    at: SectionPath,
    suffix: Option<&str>,
    e: serde_path_to_error::Error<serde_yaml::Error>,
) -> ConfigError {
    let SectionPath(mut context) = at;
    if let Some(suffix) = suffix {
        context.push('.');
        context.push_str(suffix);
    }
    let inner_path = e.path().to_string();
    if inner_path != "." && !inner_path.is_empty() {
        context.push('.');
        context.push_str(&inner_path);
    }
    ConfigError::Component {
        context,
        message: redact::error_message(&e.into_inner().to_string()).into_owned(),
    }
}

impl<'de> Deserialize<'de> for ComponentConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as _;
        let mapping = serde_yaml::Mapping::deserialize(deserializer)?;
        if mapping.len() != 1 {
            return Err(D::Error::custom(format!(
                "a component section must be a single-key mapping selecting the \
                 component type, e.g. `kafka: {{ ... }}` — found {} keys",
                mapping.len()
            )));
        }
        let (key, value) = mapping.into_iter().next().expect("len checked above");
        let component_type = key.as_str().ok_or_else(|| {
            D::Error::custom("component type tag must be a string, e.g. `kafka:`")
        })?;
        Ok(ComponentConfig {
            component_type: component_type.to_owned(),
            raw: value,
            section: None,
            store_name: None,
            store: None,
        })
    }
}

/// Deserialize the `source:` section: one kind key, and `store` beside it.
pub(super) fn deserialize_source<'de, D>(deserializer: D) -> Result<ComponentConfig, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let keys = serde_yaml::Mapping::deserialize(deserializer)?;
    let ([store], backend) =
        split_backend::<D::Error, 1>(keys, "`source:`", "backend", ["store"], "`memory: {}`")?;
    backend.named_by(store)
}

/// Deserialize the `deserializer:` section: one format key, and `store`
/// beside it. A null section names no deserializer.
pub(super) fn deserialize_deserializer<'de, D>(
    deserializer: D,
) -> Result<Option<ComponentConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let keys = Option::<serde_yaml::Mapping>::deserialize(deserializer)?;
    format_section(keys, "`deserializer:`")
}

/// A format section, `deserializer:` or a sink's `encoder:`, from its keys:
/// one format key, and `store` beside it. A null section names no format.
/// `role` names the section in an error.
pub(super) fn format_section<E: serde::de::Error>(
    keys: Option<serde_yaml::Mapping>,
    role: &str,
) -> Result<Option<ComponentConfig>, E> {
    let Some(keys) = keys else {
        return Ok(None);
    };
    let ([store], format) = split_backend::<E, 1>(keys, role, "format", ["store"], "`json: {}`")?;
    format.named_by(store).map(Some)
}

/// Split a role section (`feed:`, a sink section) into the values of its
/// `common` keys, in order, and its one backend, as [`one_backend`] reads it.
pub(super) fn split_backend<E: serde::de::Error, const N: usize>(
    mut keys: serde_yaml::Mapping,
    role: &str,
    noun: &str,
    common: [&str; N],
    example: &str,
) -> Result<([Option<serde_yaml::Value>; N], ComponentConfig), E> {
    let values = common.map(|key| keys.remove(key));
    let backend = one_backend(keys, role, noun, &common, example)?;
    Ok((values, backend))
}

/// Split a role section into its common keys, decoded as a `T`, and its one
/// backend, as [`one_backend`] reads it. The fields of `T` are the common
/// keys, and an error names them in the order `T` declares them. `T` derives
/// `Deserialize`, with no flattened field and no alias.
pub(super) fn split_common<T: DeserializeOwned, E: serde::de::Error>(
    mut keys: serde_yaml::Mapping,
    role: &str,
    noun: &str,
    example: &str,
) -> Result<(T, ComponentConfig), E> {
    let names = field_names::<T>();
    // Declaration order, so the order in the file does not choose which of
    // two wrong values is reported.
    let common = names
        .iter()
        .filter_map(|name| keys.remove_entry(*name))
        .collect();
    let backend = one_backend(keys, role, noun, names, example)?;
    let common = serde_path_to_error::deserialize(serde_yaml::Value::Mapping(common))
        .map_err(|e| E::custom(format!("{}: {}", e.path(), e.inner())))?;
    Ok((common, backend))
}

/// The YAML names of the fields of `T`, a struct that derives `Deserialize`.
fn field_names<T: DeserializeOwned>() -> &'static [&'static str] {
    use serde::de::value;

    /// Keeps the names the derive passes to `deserialize_struct`, then fails.
    struct Names<'a>(&'a mut &'static [&'static str]);

    impl<'de> serde::Deserializer<'de> for Names<'_> {
        type Error = value::Error;

        fn deserialize_struct<V: serde::de::Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = fields;
            self.deserialize_any(visitor)
        }

        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom("only the field names are read"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }

    let mut names: &'static [&'static str] = &[];
    let _ = T::deserialize(Names(&mut names));
    names
}

/// The one backend among `keys`, the keys left after the `common` ones. Each
/// names a backend, so a misspelled common key shows up as a second backend.
/// `role` names the section in an error, `noun` what its kind key selects,
/// such as `backend` or `format`, and `example` shows a kind key.
fn one_backend<E: serde::de::Error>(
    keys: serde_yaml::Mapping,
    role: &str,
    noun: &str,
    common: &[&str],
    example: &str,
) -> Result<ComponentConfig, E> {
    if keys.len() != 1 {
        let found: Vec<String> = keys
            .keys()
            .map(|k| match k.as_str() {
                Some(name) => format!("`{name}`"),
                None => "a non-string key".to_owned(),
            })
            .collect();
        return Err(E::custom(if found.is_empty() {
            format!("{role} names no {noun}; add one, e.g. {example}")
        } else {
            format!(
                "{role} must name exactly one {noun} beside {}; found {}",
                key_list(common),
                found.join(", ")
            )
        }));
    }
    ComponentConfig::deserialize(serde_yaml::Value::Mapping(keys)).map_err(E::custom)
}

/// `` `a`, `b` and `c` ``.
fn key_list(keys: &[&str]) -> String {
    let quoted: Vec<String> = keys.iter().map(|k| format!("`{k}`")).collect();
    match quoted.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
        _ => quoted.concat(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FakeKafkaConfig {
        brokers: String,
        topic: String,
        #[serde(default)]
        batch: Batch,
    }

    #[derive(Debug, PartialEq, Deserialize, Default)]
    #[serde(deny_unknown_fields)]
    struct Batch {
        max_rows: Option<u64>,
    }

    fn parse(yaml: &str) -> Result<ComponentConfig, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    #[test]
    fn parses_single_key_section_and_deserializes_body() {
        let cc = parse("kafka:\n  brokers: k1:9092\n  topic: orders\n").unwrap();
        assert_eq!(cc.component_type(), "kafka");
        let typed: FakeKafkaConfig = cc.deserialize_into().unwrap();
        assert_eq!(typed.brokers, "k1:9092");
        assert_eq!(typed.topic, "orders");
    }

    #[test]
    fn rejects_zero_and_multiple_keys() {
        let err = parse("{}").unwrap_err().to_string();
        assert!(err.contains("single-key mapping"), "{err}");
        assert!(err.contains("0 keys"), "{err}");

        let err = parse("kafka: {}\nmemory: {}\n").unwrap_err().to_string();
        assert!(err.contains("2 keys"), "{err}");
    }

    #[test]
    fn rejects_non_string_tag() {
        let err = parse("7: {}").unwrap_err().to_string();
        assert!(err.contains("type tag must be a string"), "{err}");
    }

    /// `Debug` shows the section's keys and shape and none of its values.
    #[test]
    fn debug_never_prints_component_values() {
        let cc = parse(
            "clickhouse:\n  password: hunter2\n  shards: [{replicas: [http://u:hunter2@ch]}]\n",
        )
        .unwrap();
        let printed = format!("{cc:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        for visible in ["clickhouse", "password", "replicas"] {
            assert!(printed.contains(visible), "{visible}: {printed}");
        }
    }

    /// Each role's path renders `<role>.<tag>.<field>: <message>` as a
    /// `Component` error.
    #[test]
    fn a_section_path_names_role_tag_and_field() {
        for (path, want) in [
            (SectionPath::source("kafka"), "source.kafka.brokers"),
            (SectionPath::sink("kafka"), "sink.kafka.brokers"),
            (SectionPath::feed("kafka"), "feed.kafka.brokers"),
            (
                SectionPath::deserializer("kafka"),
                "deserializer.kafka.brokers",
            ),
        ] {
            let err = path.invalid("brokers", "must not be empty");
            assert!(
                matches!(&err, ConfigError::Component { context, message }
                    if context == want && message == "must not be empty"),
                "{err:?}"
            );
            assert_eq!(err.to_string(), format!("{want}: must not be empty"));
        }
    }

    /// A read-only refusal is a `Component` error at the key, with the same
    /// sentence wherever the section came from.
    #[test]
    fn a_read_only_key_is_refused_at_its_path() {
        const SENTENCE: &str =
            "only reading uses this key; leave it at its default to build an encoder";
        for (path, want) in [
            (
                SectionPath::at("sinks.out.encoder.csv"),
                "sinks.out.encoder.csv.header",
            ),
            (SectionPath::deserializer("csv"), "deserializer.csv.header"),
            (SectionPath::unplaced("csv"), "csv.header"),
        ] {
            let err = path.read_only("header");
            assert!(
                matches!(&err, ConfigError::Component { context, message }
                    if context == want && message == SENTENCE),
                "{err:?}"
            );
        }
    }

    /// The cleartext warning is one WARN line that names the credential's
    /// key and the reason.
    #[test]
    fn a_cleartext_credential_logs_one_warning_naming_the_key() {
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            SectionPath::sink("example")
                .warn_cleartext_credential("password", "endpoint uses http://");
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("WARN"), "{lines:?}");
        assert!(
            lines[0].contains(
                "sink.example.password: endpoint uses http://; the credential is sent without TLS"
            ),
            "{lines:?}"
        );
    }

    /// An error about a whole section is anchored at the section's path,
    /// with no field after it.
    #[test]
    fn a_whole_section_error_names_the_section() {
        let err = SectionPath::sink("fake").error("producer creation failed");
        assert!(
            matches!(&err, ConfigError::Component { context, message }
                if context == "sink.fake" && message == "producer creation failed"),
            "{err:?}"
        );
        assert_eq!(err.to_string(), "sink.fake: producer creation failed");
    }

    /// A section placed in a config starts at its position; one built in
    /// code and never placed is its component type alone.
    #[test]
    fn a_component_path_starts_at_its_section() {
        let mut cc = parse("kafka:\n  brokers: k1:9092\n").unwrap();
        assert_eq!(cc.path(), SectionPath("kafka".into()));
        cc.set_section("source");
        assert_eq!(cc.path(), SectionPath::source("kafka"));
    }

    /// A body that fails as a whole, such as a scalar where a mapping is
    /// expected, is anchored at the section with nothing appended.
    #[test]
    fn a_whole_body_error_is_anchored_at_the_section() {
        let mut cc = parse("kafka: 7\n").unwrap();
        cc.set_section("source");
        let err = cc.deserialize_into::<FakeKafkaConfig>().unwrap_err();
        assert!(
            matches!(&err, ConfigError::Component { context, .. } if context == "source.kafka"),
            "{err:?}"
        );
    }

    #[test]
    fn error_paths_include_section_tag_and_field() {
        let mut cc = parse("kafka:\n  brokers: k1:9092\n").unwrap();
        cc.set_section("source");
        let err = cc.deserialize_into::<FakeKafkaConfig>().unwrap_err();
        let text = err.to_string();
        assert!(text.starts_with("source.kafka"), "{text}");
        assert!(text.contains("topic"), "{text}");
    }

    /// A type error names the field and the expected type and does not quote
    /// the value. Regression for #764.
    #[test]
    fn type_errors_omit_the_value() {
        #[derive(Debug, Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Mechanism {
            Plain,
            Scram,
        }

        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct Credentials {
            password: Option<String>,
            port: Option<u16>,
            mechanism: Option<Mechanism>,
            #[serde(default, with = "humantime_serde")]
            timeout: Option<std::time::Duration>,
        }

        for (body, secret, path, expected) in [
            (
                "password: 918273645",
                "918273645",
                "password",
                "expected a string",
            ),
            ("password: true", "true", "password", "expected a string"),
            ("password: 1.5e3", "1500", "password", "expected a string"),
            ("port: hunter2", "hunter2", "port", "expected u16"),
            ("port: 918273645", "918273645", "port", "expected u16"),
            (
                "mechanism: hunter2",
                "hunter2",
                "mechanism",
                "expected `plain` or `scram`",
            ),
            (
                "mechanism: !hunter2 ~",
                "hunter2",
                "mechanism",
                "expected `plain` or `scram`",
            ),
            (
                "timeout: hunter2",
                "hunter2",
                "timeout",
                "expected a duration",
            ),
        ] {
            let mut cc = parse(&format!("clickhouse:\n  {body}\n")).unwrap();
            cc.set_section("sink");
            let err = cc.deserialize_into::<Credentials>().unwrap_err();
            for shown in [err.to_string(), format!("{err:?}")] {
                assert!(!shown.contains(secret), "{body}: {shown}");
                assert!(
                    shown.contains(&format!("sink.clickhouse.{path}")),
                    "{body}: {shown}"
                );
                assert!(shown.contains(expected), "{body}: {shown}");
            }
        }
    }

    #[test]
    fn nested_error_paths_point_at_the_field() {
        let mut cc =
            parse("kafka:\n  brokers: b\n  topic: t\n  batch:\n    max_rows: lots\n").unwrap();
        cc.set_section("source");
        let err = cc.deserialize_into::<FakeKafkaConfig>().unwrap_err();
        let text = err.to_string();
        assert!(text.contains("source.kafka.batch.max_rows"), "{text}");
    }

    #[test]
    fn unknown_field_in_component_body_is_rejected_with_path() {
        let cc = parse("kafka:\n  brokers: b\n  topic: t\n  bogus: 1\n").unwrap();
        let err = cc.deserialize_into::<FakeKafkaConfig>().unwrap_err();
        assert!(err.to_string().contains("bogus"), "{err}");
    }

    #[test]
    fn empty_body_deserializes_into_defaultable_types() {
        #[derive(Debug, Deserialize, Default)]
        struct Empty {}
        let cc = parse("memory:\n").unwrap();
        assert_eq!(cc.component_type(), "memory");
        // `memory:` with no body is a null value; struct with no required
        // fields must accept it.
        let _typed: Option<Empty> = cc.deserialize_into().unwrap();
    }

    /// The body reaches the connector as written, a `chunk` key included;
    /// the pipeline config refuses that key, not the section.
    #[test]
    fn the_body_is_passed_through_untouched() {
        let body: super::super::YamlValue =
            serde_yaml::from_str("brokers: b\ntopic: t\nchunk: { target_bytes: 32KiB }\n").unwrap();
        let cc = ComponentConfig::new("kafka", body);
        assert!(cc.has_body_key("chunk"));
        let err = cc.deserialize_into::<FakeKafkaConfig>().unwrap_err();
        assert!(err.to_string().contains("chunk"), "{err}");
        assert!(!parse("memory:\n").unwrap().has_body_key("chunk"));
    }

    /// The key list in a split error reads as prose for one, two and more keys.
    #[test]
    fn field_names_reads_the_yaml_names_in_declaration_order() {
        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct Keys {
            zone: Option<String>,
            #[serde(rename = "type")]
            kind: u32,
            #[serde(default, with = "humantime_serde")]
            after: Option<std::time::Duration>,
        }
        assert_eq!(field_names::<Keys>(), ["zone", "type", "after"]);
    }

    #[test]
    fn a_key_list_joins_the_last_with_and() {
        assert_eq!(key_list(&["a"]), "`a`");
        assert_eq!(key_list(&["a", "b"]), "`a` and `b`");
        assert_eq!(key_list(&["a", "b", "c"]), "`a`, `b` and `c`");
    }

    /// A section at `section` naming the store `events`, with `store`
    /// attached when given.
    fn naming_events(section: Option<&'static str>, store: Option<&str>) -> ComponentConfig {
        let mut cc = parse("clickhouse: {}\n").unwrap().with_store_name("events");
        if let Some(section) = section {
            cc.set_section(section);
        }
        cc.attach_store(store.map(|yaml| Arc::new(parse(yaml).unwrap())));
        cc
    }

    /// `store_of` returns a store of the asked kind, and refuses at
    /// `<section>.store` a store of another kind, one not attached, and no
    /// store at all. A section never placed is anchored at its kind.
    #[test]
    fn store_of_checks_the_store_kind() {
        let sink = naming_events(Some("sink"), Some("clickhouse: { username: etl }\n"));
        assert_eq!(
            sink.store_of("clickhouse").unwrap().component_type(),
            "clickhouse"
        );

        let kafka = naming_events(Some("sink"), Some("kafka: {}\n"));
        let unattached = naming_events(Some("sinks.eu"), None);
        let unplaced = naming_events(None, Some("kafka: {}\n"));
        let mut unnamed = parse("clickhouse: {}\n").unwrap();
        unnamed.set_section("sink");
        for (cc, context, message) in [
            (
                &kafka,
                "sink.store",
                "store \"events\" is a `kafka` store; this section needs a `clickhouse` store",
            ),
            (
                &unattached,
                "sinks.eu.store",
                "store \"events\" is not attached; load the config from a file, add the store \
                 with PipelineConfig::with_store, or build the pipeline with \
                 Pipeline::from_config",
            ),
            (
                &unplaced,
                "clickhouse.store",
                "store \"events\" is a `kafka` store; this section needs a `clickhouse` store",
            ),
            (
                &unnamed,
                "sink.store",
                "names no store; add `store:` naming a `clickhouse` store",
            ),
        ] {
            let err = cc.store_of("clickhouse").unwrap_err();
            assert!(
                matches!(&err, ConfigError::Component { context: c, message: m }
                    if c == context && m == message),
                "{err:?}"
            );
        }
    }

    /// `refuse_store` refuses a named store, attached or not, at
    /// `<section>.store`, and passes a section naming none.
    #[test]
    fn refuse_store_refuses_any_named_store() {
        for cc in [
            naming_events(Some("feed"), Some("kafka: {}\n")),
            naming_events(Some("feed"), None),
        ] {
            let err = cc.refuse_store().unwrap_err();
            assert_eq!(
                err.to_string(),
                "feed.store: this component reaches no remote system and takes no store; \
                 remove `store:`"
            );
        }
        parse("memory: {}\n")
            .unwrap()
            .refuse_store()
            .expect("no store named");
    }

    /// `store_if_named` gives `None` for a section naming no store, the store
    /// of the asked kind, and refuses at `<section>.store` a store of another
    /// kind and one not attached.
    #[test]
    fn store_if_named_reads_a_store_only_when_one_is_named() {
        let mut unnamed = parse("clickhouse: {}\n").unwrap();
        unnamed.set_section("source");
        assert!(unnamed.store_if_named("clickhouse").unwrap().is_none());

        let named = naming_events(Some("source"), Some("clickhouse: { username: etl }\n"));
        let store = named.store_if_named("clickhouse").unwrap().expect("named");
        assert_eq!(store.component_type(), "clickhouse");

        for (cc, message) in [
            (
                naming_events(Some("source"), Some("kafka: {}\n")),
                "source.store: store \"events\" is a `kafka` store; this section needs a \
                 `clickhouse` store",
            ),
            (
                naming_events(Some("source"), None),
                "source.store: store \"events\" is not attached; load the config from a file, \
                 add the store with PipelineConfig::with_store, or build the pipeline with \
                 Pipeline::from_config",
            ),
        ] {
            assert_eq!(
                cc.store_if_named("clickhouse").unwrap_err().to_string(),
                message
            );
        }
    }

    /// A path prints as the context `invalid` gives a field under it, for a
    /// placed section and for one never placed.
    #[test]
    fn a_section_path_prints_as_its_errors_name_it() {
        let mut placed = parse("s3: {}\n").unwrap();
        placed.set_section("stores.exports");
        let unplaced = parse("s3: {}\n").unwrap();
        for (cc, want) in [(placed, "stores.exports.s3"), (unplaced, "s3")] {
            let at = cc.path();
            assert_eq!(at.to_string(), want);
            let ConfigError::Component { context, .. } = at.invalid("tls", "x") else {
                panic!("invalid builds a component error");
            };
            assert_eq!(context, format!("{at}.tls"));
        }
    }
}
