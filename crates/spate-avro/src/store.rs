//! The `schema_registry` store: the Confluent-compatible schema registry an
//! Avro section in mode `confluent` reads its writer schemas from, from a
//! `stores:` entry that its `deserializer:` section names with `store:`.

use crate::registry::registry_url;
use reqwest::Url;
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, Secret, SectionPath, redact};
use spate_core::tls::TlsSection;

/// The store's kind, and the key its body sits under.
pub(crate) const STORE_KIND: &str = "schema_registry";

/// A `schema_registry` store's settings: the registry's URL, the login it
/// sends, and its trust roots.
///
/// ```yaml
/// stores:
///   registry:
///     schema_registry:
///       url: ${SCHEMA_REGISTRY_URL}
///       username: ${SR_USER}
///       password: ${SR_PASSWORD}
/// deserializer:
///   store: registry
///   avro:
///     mode: confluent
/// ```
///
/// Read one from a `stores:` entry with
/// [`from_component_config`](Self::from_component_config), or build one in
/// code with [`new`](Self::new) and set its fields.
///
/// ```
/// use spate_avro::SchemaRegistryStoreConfig;
///
/// let mut store = SchemaRegistryStoreConfig::new("https://registry:8081");
/// store.username = Some("reader".into());
/// store.password = Some("hunter2".into());
/// store.validate()?;
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SchemaRegistryStoreConfig {
    /// Base URL of the Confluent-compatible schema registry, without
    /// credentials, a query or a fragment. [`validate`](Self::validate)
    /// refuses a URL that carries any of them.
    pub url: String,
    /// Basic-auth username (optional).
    #[serde(default)]
    pub username: Option<String>,
    /// Basic-auth password (optional; use `${VAR}` interpolation). Requires
    /// `username`.
    #[serde(default)]
    pub password: Option<Secret>,
    /// Trust settings: `tls.root_ca`, which requires an `https://` URL.
    #[serde(default)]
    pub tls: TlsSection,
}

// Hand-written: the URL's userinfo is a credential. The destructure lists
// every field so a new one cannot reach `Debug` unredacted.
impl std::fmt::Debug for SchemaRegistryStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let SchemaRegistryStoreConfig {
            url,
            username,
            password,
            tls,
        } = self;
        f.debug_struct("SchemaRegistryStoreConfig")
            .field("url", &redact::url(url))
            .field("username", username)
            .field("password", password)
            .field("tls", tls)
            .finish()
    }
}

impl SchemaRegistryStoreConfig {
    /// A registry at `url`, without basic auth or trust roots of its own.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        SchemaRegistryStoreConfig {
            url: url.into(),
            username: None,
            password: None,
            tls: TlsSection::default(),
        }
    }

    /// Read and validate the `stores:` entry `store`, such as the store a
    /// section names, which [`ComponentConfig::store_of`] returns. Errors name
    /// the entry's keys, such as `stores.registry.schema_registry.url`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when `store` is not a `schema_registry`
    /// store, when its body does not deserialize into this type, or when a
    /// rule of [`validate`](Self::validate) refuses it.
    pub fn from_component_config(store: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: SchemaRegistryStoreConfig = store.deserialize_kind(STORE_KIND)?;
        cfg.check(&store.path())?;
        Ok(cfg)
    }

    /// Validate a store built in code. Errors name the keys under
    /// `schema_registry`, as a store that no config holds has no name, such
    /// as `schema_registry.url`. It reads no file, so a `tls.root_ca` file
    /// that cannot be loaded is refused when the format is built.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the refused key, for:
    ///
    /// - a `url` that is not `http://` or `https://`, or that carries
    ///   credentials, a query or a fragment;
    /// - a `password` without a `username`;
    /// - `tls.root_ca` set while `url` is not `https://`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&SectionPath::unplaced(STORE_KIND)).map(|_| ())
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    /// Returns the checked URL.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<Url, ConfigError> {
        let url = registry_url(&self.url, at)?;
        if self.password.is_some() && self.username.is_none() {
            return Err(at.invalid("password", "is set, but `username` is not"));
        }
        if self.tls.root_ca.is_some() && url.scheme() != "https" {
            return Err(at.invalid("tls.root_ca", "is set, but `url` is not https://"));
        }
        Ok(url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::PipelineConfig;

    /// The store named `sr` in a config holding `body` under it.
    fn placed(body: &str) -> Result<SchemaRegistryStoreConfig, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             stores:\n  sr:\n{body}"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let stores = cfg.stores.expect("declared");
        SchemaRegistryStoreConfig::from_component_config(&stores["sr"])
    }

    fn refusal<T: std::fmt::Debug>(result: Result<T, ConfigError>) -> String {
        let err = result.expect_err("must be refused");
        assert!(matches!(err, ConfigError::Component { .. }), "{err:?}");
        err.to_string()
    }

    /// Pins that a store of another kind is refused with core's kind text at
    /// the store's path.
    #[test]
    fn a_store_of_another_kind_is_refused() {
        assert_eq!(
            refusal(placed("    kafka: { brokers: \"k:9092\" }\n")),
            "stores.sr.kafka: names `kafka`, but the component reading it takes \
             `schema_registry`; name it `schema_registry:`"
        );
    }

    /// Each rule is refused at the store's path, and at `schema_registry` for
    /// a store built in code.
    #[test]
    fn each_rule_is_refused_at_both_positions() {
        for (body, key, message) in [
            (
                "url: \"ftp://sr\"",
                "url",
                "must be a URL with scheme http or https; found ftp",
            ),
            (
                "url: \"https://u:hunter2@sr\"",
                "url",
                "carries userinfo; set them in the store's `username` and `password`",
            ),
            (
                "url: \"https://sr/?password=hunter2\"",
                "url",
                "carries a query; the registry client does not send it; set the login in the \
                 store's `username` and `password`",
            ),
            (
                "url: \"https://sr/#x\"",
                "url",
                "carries a fragment; write a `#` in the path as `%23`",
            ),
            (
                "url: \"https://sr\", password: hunter2",
                "password",
                "is set, but `username` is not",
            ),
            (
                "url: \"http://sr\", tls: { root_ca: /ca.pem }",
                "tls.root_ca",
                "is set, but `url` is not https://",
            ),
        ] {
            let yaml = format!("    schema_registry: {{ {body} }}\n");
            assert_eq!(
                refusal(placed(&yaml)),
                format!("stores.sr.schema_registry.{key}: {message}"),
                "{body}"
            );
            let store: SchemaRegistryStoreConfig =
                spate_test::component_config(STORE_KIND, &format!("{{ {body} }}"))
                    .deserialize_into()
                    .unwrap();
            assert_eq!(
                refusal(store.validate()),
                format!("schema_registry.{key}: {message}"),
                "{body}"
            );
        }
    }

    /// A valid store passes, in code and from a `stores:` entry.
    #[test]
    fn a_valid_store_passes() {
        let mut store = SchemaRegistryStoreConfig::new("https://sr:8081");
        store.username = Some("reader".into());
        store.password = Some("hunter2".into());
        store.tls.root_ca = Some("/ca.pem".into());
        store.validate().expect("valid");
        let read = placed(
            "    schema_registry:\n      url: \"https://sr:8081\"\n      username: reader\n      \
             password: hunter2\n      tls: { root_ca: /ca.pem }\n",
        )
        .expect("valid");
        assert_eq!(read, store);
    }

    /// A key of the Avro section is not a store key.
    #[test]
    fn a_format_key_is_an_unknown_field() {
        let err = refusal(placed(
            "    schema_registry: { url: \"https://sr\", prewarm_subjects: [orders] }\n",
        ));
        assert_eq!(
            err,
            "stores.sr.schema_registry.prewarm_subjects: unknown field `prewarm_subjects`, \
             expected one of `url`, `username`, `password`, `tls`"
        );
    }

    /// A value of the wrong type is refused without echoing it, so a
    /// credential mistyped into a mapping key does not reach the error.
    #[test]
    fn a_decode_error_does_not_echo_the_value() {
        let err = refusal(placed(
            "    schema_registry: { url: \"https://sr\", tls: hunter2 }\n",
        ));
        assert_eq!(
            err,
            "stores.sr.schema_registry.tls: invalid type: string, expected struct TlsSection"
        );
    }

    /// `Debug` prints neither the password nor the URL's userinfo, and keeps
    /// the host, the username and the trust roots. Regression for #754.
    #[test]
    fn debug_omits_the_credentials() {
        let mut store = SchemaRegistryStoreConfig::new("https://svc:hunter2@sr:8081");
        store.username = Some("svc".into());
        store.password = Some("hunter2".into());
        store.tls.root_ca = Some("/etc/ca.pem".into());
        let shown = format!("{store:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
        for visible in ["sr:8081", "\"svc\"", "Some(<redacted>)", "/etc/ca.pem"] {
            assert!(shown.contains(visible), "{visible}: {shown}");
        }
    }
}
