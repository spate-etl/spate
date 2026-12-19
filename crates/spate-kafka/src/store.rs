//! The `kafka` store: the connection a Kafka source, sink or feed reads, from
//! a `stores:` entry that its section names with `store:`.

use crate::client::{COMPONENT_TYPE, store_denied};
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, Secret, SectionPath};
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
#[derive(Clone, Debug, Deserialize, PartialEq)]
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
    pub rdkafka: BTreeMap<String, Secret>,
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
    /// - a `brokers` entry with userinfo, such as `user:secret@host:9092`;
    /// - `bootstrap.servers`, `allow.auto.create.topics` or
    ///   `statistics.interval.ms` in `rdkafka`, under any spelling;
    /// - a CA property in `rdkafka` while `tls.root_ca` is set;
    /// - `tls.root_ca` without `security.protocol` set to `ssl` or `sasl_ssl`;
    /// - a TLS or SASL request in a build without the `tls` feature.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&SectionPath::unplaced(COMPONENT_TYPE))
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<(), ConfigError> {
        if self.brokers.trim().is_empty() {
            return Err(at.invalid("brokers", "must not be empty"));
        }
        // A host name holds no `@`, and librdkafka reads no userinfo, so an
        // entry with one carries a login that would print wherever the
        // brokers do: in each sink metric's replica label and probe error.
        if self.brokers.contains('@') {
            return Err(at.invalid(
                "brokers",
                "carries userinfo; set the login in `rdkafka` as `sasl.username` and \
                 `sasl.password`",
            ));
        }
        store_denied(&self.rdkafka, self.tls.root_ca.is_some())
            .map_err(|refusal| at.error(refusal.to_string()))?;
        crate::security::check_tls_feature(&self.rdkafka, &self.tls, at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::PipelineConfig;

    /// The `kafka` store named `cluster` in a config holding `body` under it.
    fn placed(body: &str) -> Result<KafkaStoreConfig, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             stores:\n  cluster:\n{body}"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let stores = cfg.stores.expect("declared");
        KafkaStoreConfig::from_component_config(&stores["cluster"])
    }

    fn refusal<T: std::fmt::Debug>(result: Result<T, ConfigError>) -> String {
        result.expect_err("must be refused").to_string()
    }

    /// Pins that a store of another kind is refused with core's kind text at
    /// the store's path.
    #[test]
    fn a_store_of_another_kind_is_refused() {
        assert_eq!(
            refusal(placed("    s3: {}\n")),
            "stores.cluster.s3: names `s3`, but the component reading it takes `kafka`; \
             name it `kafka:`"
        );
    }

    /// An empty `brokers` is refused at the store's path, and at `kafka` for
    /// a store built in code.
    #[test]
    fn an_empty_brokers_is_refused_at_both_positions() {
        assert_eq!(
            refusal(placed("    kafka: { brokers: \" \" }\n")),
            "stores.cluster.kafka.brokers: must not be empty"
        );
        assert_eq!(
            refusal(KafkaStoreConfig::new("").validate()),
            "kafka.brokers: must not be empty"
        );
    }

    /// A `brokers` entry with userinfo is refused at load, in a store read
    /// from config or built in code, and the refusal does not echo it. A
    /// plain list still loads.
    #[test]
    fn a_brokers_entry_with_userinfo_is_refused() {
        const REFUSAL: &str = "brokers: carries userinfo; set the login in `rdkafka` as \
                               `sasl.username` and `sasl.password`";
        let err = placed("    kafka: { brokers: \"a:9092,svc:hunter2@b:9092\" }\n")
            .expect_err("userinfo is refused");
        assert_eq!(err.to_string(), format!("stores.cluster.kafka.{REFUSAL}"));
        assert!(!format!("{err:?}").contains("hunter2"), "{err:?}");
        let err = KafkaStoreConfig::new("SASL_SSL://svc:hunter2@b:9092")
            .validate()
            .expect_err("userinfo is refused");
        assert_eq!(err.to_string(), format!("kafka.{REFUSAL}"));
        placed("    kafka: { brokers: \"a:9092,b:9092\" }\n").expect("a plain list loads");
    }

    /// Each property every client owns is refused in the store's map, with
    /// the reason naming the field that owns it.
    #[test]
    fn each_property_every_client_owns_is_refused() {
        for (key, why) in [
            (
                "bootstrap.servers",
                "owned by the store's typed `brokers` field",
            ),
            (
                "metadata.broker.list",
                "owned by the store's typed `brokers` field (`metadata.broker.list` sets the \
                 same librdkafka property as `bootstrap.servers`)",
            ),
            (
                "allow.auto.create.topics",
                "forced off: a write to, or a metadata read of, a missing topic must fail, and \
                 never create the topic with the broker's defaults",
            ),
            (
                "statistics.interval.ms",
                "owned by the component's typed `statistics_interval` field",
            ),
        ] {
            let mut store = KafkaStoreConfig::new("localhost:9092");
            store.rdkafka.insert(key.into(), "x".into());
            assert_eq!(
                refusal(store.validate()),
                format!("kafka: rdkafka.\"{key}\" cannot be overridden: {why}"),
                "{key}"
            );
        }
    }

    /// Each CA property is refused in the store's map while `tls.root_ca` is
    /// set.
    #[cfg(feature = "tls")]
    #[test]
    fn root_ca_refuses_each_ca_property_in_the_store() {
        for key in [
            "ssl.ca.location",
            "ssl.ca.pem",
            "ssl.ca.certificate.stores",
            "enable.ssl.certificate.verification",
        ] {
            let body = format!(
                "    kafka:\n      brokers: b:9092\n      tls: {{ root_ca: /etc/ca.pem }}\n      \
                 rdkafka:\n        security.protocol: ssl\n        \"{key}\": x\n"
            );
            assert_eq!(
                refusal(placed(&body)),
                format!(
                    "stores.cluster.kafka: rdkafka.\"{key}\" cannot be overridden: conflicts with \
                     the typed `tls.root_ca` field; set one, not both"
                ),
                "{key}"
            );
        }
    }

    /// `tls.root_ca` needs a protocol under which librdkafka verifies the
    /// broker, read from the store's own map.
    #[cfg(feature = "tls")]
    #[test]
    fn root_ca_needs_a_verifying_protocol_in_the_store() {
        assert_eq!(
            refusal(placed(
                "    kafka: { brokers: b:9092, tls: { root_ca: /etc/ca.pem } }\n"
            )),
            "stores.cluster.kafka.tls.root_ca: needs `rdkafka.\"security.protocol\"` set to \
             ssl or sasl_ssl, the protocols under which librdkafka verifies the broker"
        );
        placed(
            "    kafka:\n      brokers: b:9092\n      tls: { root_ca: /etc/ca.pem }\n      \
             rdkafka: { security.protocol: sasl_ssl }\n",
        )
        .expect("loads");
    }

    /// A build without the `tls` feature refuses a TLS request in the
    /// store's map at load.
    #[cfg(not(feature = "tls"))]
    #[test]
    fn a_build_without_tls_refuses_a_security_request_in_the_store() {
        let err = refusal(placed(
            "    kafka: { brokers: b:9092, rdkafka: { security.protocol: sasl_ssl } }\n",
        ));
        assert!(
            err.starts_with("stores.cluster.kafka.rdkafka: requests TLS/SASL"),
            "{err}"
        );
    }

    /// `Debug` shows every `rdkafka` key and none of the values.
    #[test]
    fn debug_never_prints_rdkafka_values() {
        let mut store = KafkaStoreConfig::new("localhost:9092");
        store
            .rdkafka
            .insert("sasl.password".into(), "hunter2".into());
        let printed = format!("{store:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        assert!(
            printed.contains("\"sasl.password\": <redacted>"),
            "{printed}"
        );
    }

    /// A body key the store does not read is refused by serde.
    #[test]
    fn an_unknown_key_is_refused() {
        let err = refusal(placed("    kafka: { brokers: b:9092, topic: t }\n"));
        assert!(
            err.starts_with("stores.cluster.kafka.topic: unknown field `topic`"),
            "{err}"
        );
    }
}
