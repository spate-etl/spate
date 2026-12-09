//! The `kafka` store: the connection a Kafka source, sink or feed reads, from
//! a `stores:` entry that its section names with `store:`.

use crate::client::{COMPONENT_TYPE, store_denied};
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, SectionPath, YamlValue, redact};
use spate_core::tls::TlsSection;
use std::collections::BTreeMap;

/// A `kafka` store's settings: the brokers every client of the store connects
/// to, the librdkafka properties they share, and their trust roots.
///
/// TLS and SASL properties (`security.protocol`, `ssl.*`, `sasl.*`,
/// `enable.ssl.*`, `enable.sasl.*`, `https.ca.*`) go in this `rdkafka` map,
/// and a component's own `rdkafka` refuses them. A property set here and in a
/// component's `rdkafka` is refused.
///
/// Read one from a `stores:` entry with
/// [`from_component_config`](Self::from_component_config), or build one in
/// code with [`new`](Self::new) and set its fields.
///
/// ```
/// use spate_kafka::KafkaStoreConfig;
///
/// let mut store = KafkaStoreConfig::new("localhost:9092");
/// store.rdkafka.insert("security.protocol".into(), "plaintext".into());
/// store.validate()?;
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct KafkaStoreConfig {
    /// Comma-separated bootstrap servers.
    pub brokers: String,
    /// Raw librdkafka properties every client of the store sets, applied
    /// before the reading component's own `rdkafka`. A property the framework
    /// owns is refused: `bootstrap.servers`, `allow.auto.create.topics` and
    /// `statistics.interval.ms` always, and any property the reading
    /// component's clients own, such as a source's `group.id`. A property
    /// scoped to one client role, such as a producer property read by a
    /// source's consumer, is ignored by the other role, and librdkafka logs a
    /// warning naming it once per client.
    #[serde(default)]
    pub rdkafka: BTreeMap<String, String>,
    /// The roots the store's clients verify brokers against. Certificates in
    /// `root_ca` are trusted in addition to the system trust store, which
    /// `SSL_CERT_FILE` and `SSL_CERT_DIR` replace when set. `root_ca` needs
    /// the `tls` feature and `rdkafka."security.protocol"` set to `ssl` or
    /// `sasl_ssl`. While it is set, `rdkafka` may not name `ssl.ca.location`,
    /// `ssl.ca.pem`, `ssl.ca.certificate.stores` or
    /// `enable.ssl.certificate.verification`.
    #[serde(default)]
    pub tls: TlsSection,
}

// Hand-written: the `rdkafka` map carries credentials. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for KafkaStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let KafkaStoreConfig {
            brokers,
            rdkafka,
            tls,
        } = self;
        f.debug_struct("KafkaStoreConfig")
            .field("brokers", brokers)
            .field("rdkafka", &redact::map(rdkafka.keys()))
            .field("tls", tls)
            .finish()
    }
}

impl KafkaStoreConfig {
    /// A store for `brokers`, with no properties and no trust roots of its
    /// own.
    #[must_use]
    pub fn new(brokers: impl Into<String>) -> KafkaStoreConfig {
        KafkaStoreConfig {
            brokers: brokers.into(),
            rdkafka: BTreeMap::new(),
            tls: TlsSection::default(),
        }
    }

    /// Read and validate the `stores:` entry `store`, such as the store a
    /// section names, which [`ComponentConfig::store_of`] returns. Errors name
    /// the entry's keys, such as `stores.orders.kafka.brokers`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when `store` is not a `kafka` store, when
    /// its body does not deserialize into this type, or when a rule of
    /// [`validate`](Self::validate) refuses it.
    pub fn from_component_config(store: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: KafkaStoreConfig = store.deserialize_kind(COMPONENT_TYPE)?;
        cfg.check(&store.path())?;
        Ok(cfg)
    }

    /// Validate a store built in code. Errors name the keys under `kafka`, as
    /// a store that no config holds has no name, such as `kafka.brokers`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the refused key, for:
    ///
    /// - an empty `brokers`;
    /// - `bootstrap.servers`, `allow.auto.create.topics` or
    ///   `statistics.interval.ms` in `rdkafka`, under any spelling;
    /// - a CA property in `rdkafka` while `tls.root_ca` is set;
    /// - `tls.root_ca` without `security.protocol` set to `ssl` or `sasl_ssl`;
    /// - a TLS or SASL request in a build without the `tls` feature.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&unplaced())
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<(), ConfigError> {
        if self.brokers.trim().is_empty() {
            return Err(at.invalid("brokers", "must not be empty"));
        }
        store_denied(&self.rdkafka, self.tls.root_ca.is_some())
            .map_err(|refusal| at.error(refusal.to_string()))?;
        crate::security::check_tls_feature(&self.rdkafka, &self.tls, at)
    }
}

/// The position of a `kafka` store that no config holds: the kind alone, as
/// core places a section that was never placed in a config.
pub(crate) fn unplaced() -> SectionPath {
    ComponentConfig::new(COMPONENT_TYPE, YamlValue::Null).path()
}
