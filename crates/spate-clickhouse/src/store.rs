//! The `clickhouse` store: the cluster and login a ClickHouse sink reads,
//! from a `stores:` entry that its section names with `store:`.

use crate::config::{COMPONENT_TYPE, ClickHouseShardSection, ENDPOINT};
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, SectionPath, redact};
use spate_core::tls::TlsSection;

/// A `clickhouse` store's settings: the shards and replicas every client of
/// the store connects to, the login it sends, and its trust roots.
///
/// ```yaml
/// stores:
///   warehouse:
///     clickhouse:
///       shards:
///         - replicas: ["https://ch-0-0:8443", "https://ch-0-1:8443"]
///         - replicas: ["https://ch-1-0:8443", "https://ch-1-1:8443"]
///       username: default
///       password: ${CLICKHOUSE_PASSWORD}
/// sink:
///   store: warehouse
///   clickhouse:
///     table: orders_local
/// ```
///
/// Read one from a `stores:` entry with
/// [`from_component_config`](Self::from_component_config), or build one in
/// code with [`new`](Self::new) and set its fields.
///
/// ```
/// use spate_clickhouse::{ClickHouseShardSection, ClickHouseStoreConfig};
///
/// let mut store = ClickHouseStoreConfig::new(vec![ClickHouseShardSection::new(vec![
///     "http://ch-0-0:8123".into(),
/// ])]);
/// store.username = Some("writer".into());
/// store.validate()?;
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ClickHouseStoreConfig {
    /// Shard topology: one entry per shard, each with its replica URLs.
    /// A sink writes directly to shard-local tables and rotates the replicas
    /// of a shard per batch.
    pub shards: Vec<ClickHouseShardSection>,
    /// The user every request logs in as (interpolate secrets upstream via
    /// `${VAR}`).
    #[serde(default)]
    pub username: Option<String>,
    /// The password for `username` (interpolate secrets upstream via
    /// `${VAR}`).
    #[serde(default)]
    pub password: Option<String>,
    /// Trust settings: `tls.root_ca`, which requires at least one `https://`
    /// replica. The URL scheme decides whether a connection uses TLS.
    #[serde(default)]
    pub tls: TlsSection,
}

// Hand-written: `password` is a credential, and a replica URL can carry one.
// The destructure lists every field so a new one cannot reach `Debug`
// unredacted.
impl std::fmt::Debug for ClickHouseStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ClickHouseStoreConfig {
            shards,
            username,
            password,
            tls,
        } = self;
        f.debug_struct("ClickHouseStoreConfig")
            .field("shards", shards)
            .field("username", username)
            .field("password", &redact::option(password))
            .field("tls", tls)
            .finish()
    }
}

impl ClickHouseStoreConfig {
    /// A store for `shards`, with no login and no trust roots of its own.
    #[must_use]
    pub fn new(shards: Vec<ClickHouseShardSection>) -> ClickHouseStoreConfig {
        ClickHouseStoreConfig {
            shards,
            username: None,
            password: None,
            tls: TlsSection::default(),
        }
    }

    /// Read and validate the `stores:` entry `store`, such as the store a
    /// section names, which [`ComponentConfig::store_of`] returns. Errors name
    /// the entry's keys, such as `stores.warehouse.clickhouse.shards`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when `store` is not a `clickhouse` store,
    /// when its body does not deserialize into this type, or when a rule of
    /// [`validate`](Self::validate) refuses it.
    pub fn from_component_config(store: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: ClickHouseStoreConfig = store.deserialize_kind(COMPONENT_TYPE)?;
        cfg.check(&store.path())?;
        Ok(cfg)
    }

    /// Validate a store built in code. Errors name the keys under
    /// `clickhouse`, as a store that no config holds has no name, such as
    /// `clickhouse.shards`. It reads no file, so a `tls.root_ca` file that
    /// cannot be loaded is refused when a sink is built.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the refused key, for:
    ///
    /// - an empty `shards`, or a shard with no replicas;
    /// - a replica URL that is not `http://` or `https://`, or that carries
    ///   credentials;
    /// - a shard `weight` of 0;
    /// - `tls.root_ca` set while no replica is `https://`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&SectionPath::unplaced(COMPONENT_TYPE))
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<(), ConfigError> {
        if self.shards.is_empty() {
            return Err(at.invalid("shards", "must not be empty"));
        }
        let mut https = false;
        for (i, shard) in self.shards.iter().enumerate() {
            if shard.replicas.is_empty() {
                return Err(at.invalid(&format!("shards[{i}].replicas"), "must not be empty"));
            }
            for (j, url) in shard.replicas.iter().enumerate() {
                let url = ENDPOINT.check(url).map_err(|e| {
                    at.invalid(&format!("shards[{i}].replicas[{j}]"), e.to_string())
                })?;
                https |= url.scheme() == "https";
            }
            // Weights are ClickHouse interval widths: a zero-weight shard
            // receives nothing under Distributed parity and breaks the
            // prefix-sum selection.
            if shard.weight == 0 {
                return Err(at.invalid(&format!("shards[{i}].weight"), "must be at least 1"));
            }
        }
        if self.tls.root_ca.is_some() && !https {
            return Err(at.invalid("tls.root_ca", "is set, but no replica is https://"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::PipelineConfig;

    /// The store named `warehouse` in a config holding `body` under it.
    fn placed(body: &str) -> Result<ClickHouseStoreConfig, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             stores:\n  warehouse:\n{body}"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let stores = cfg.stores.expect("declared");
        ClickHouseStoreConfig::from_component_config(&stores["warehouse"])
    }

    fn refusal<T: std::fmt::Debug>(result: Result<T, ConfigError>) -> String {
        let err = result.expect_err("must be refused");
        assert!(matches!(err, ConfigError::Component { .. }), "{err:?}");
        err.to_string()
    }

    fn shards(urls: &[&str]) -> Vec<ClickHouseShardSection> {
        vec![ClickHouseShardSection::new(
            urls.iter().map(|&u| u.into()).collect(),
        )]
    }

    /// Pins that a store of another kind is refused with core's kind text at
    /// the store's path.
    #[test]
    fn a_store_of_another_kind_is_refused() {
        assert_eq!(
            refusal(placed("    kafka: { brokers: \"k:9092\" }\n")),
            "stores.warehouse.kafka: names `kafka`, but the component reading it takes \
             `clickhouse`; name it `clickhouse:`"
        );
    }

    /// Each shard rule is refused at the store's path, and at `clickhouse`
    /// for a store built in code.
    #[test]
    fn each_shard_rule_is_refused_at_both_positions() {
        for (body, want) in [
            ("shards: []", "shards: must not be empty"),
            (
                "shards: [{replicas: [\"http://a\"]}, {replicas: []}]",
                "shards[1].replicas: must not be empty",
            ),
            (
                "shards: [{replicas: [\"http://a\"]}, {replicas: [\"http://b\"], weight: 0}]",
                "shards[1].weight: must be at least 1",
            ),
            (
                "shards: [{replicas: [\"http://a\", \"http://svc:hunter2@b\"]}]",
                "shards[0].replicas[1]: carries userinfo; set them in the store's `username` \
                 and `password`",
            ),
            (
                "shards: [{replicas: [\"ftp://a\"]}]",
                "shards[0].replicas[0]: must be a URL with scheme http or https; found ftp",
            ),
            (
                "shards: [{replicas: [\"http://u:hunter2@exa mple:8123\"]}]",
                "shards[0].replicas[0]: is not a URL: invalid international domain name",
            ),
        ] {
            assert_eq!(
                refusal(placed(&format!("    clickhouse: {{ {body} }}\n"))),
                format!("stores.warehouse.clickhouse.{want}"),
                "{body}"
            );
            let store: ClickHouseStoreConfig = serde_yaml::from_str(body).unwrap();
            assert_eq!(
                refusal(store.validate()),
                format!("clickhouse.{want}"),
                "{body}"
            );
        }
    }

    /// `tls.root_ca` needs an `https://` replica, read in any case, as the
    /// client reads the scheme.
    #[test]
    fn root_ca_needs_an_https_replica() {
        assert_eq!(
            refusal(placed(
                "    clickhouse: { shards: [{replicas: [\"http://a\"]}], tls: { root_ca: /ca.pem } }\n"
            )),
            "stores.warehouse.clickhouse.tls.root_ca: is set, but no replica is https://"
        );
        for replicas in [&["http://a", "https://b"][..], &["HTTPS://a"]] {
            let mut store = ClickHouseStoreConfig::new(shards(replicas));
            store.tls.root_ca = Some("/ca.pem".into());
            store
                .validate()
                .unwrap_or_else(|e| panic!("{replicas:?}: {e}"));
        }
    }

    /// A key the store does not take, such as the sink's `database`, is
    /// refused as an unknown field at the store's path.
    #[test]
    fn a_sink_key_in_the_store_is_an_unknown_field() {
        let err = refusal(placed(
            "    clickhouse: { shards: [{replicas: [\"http://a\"]}], database: analytics }\n",
        ));
        assert!(
            err.starts_with(
                "stores.warehouse.clickhouse.database: unknown field `database`, expected one of"
            ),
            "{err}"
        );
    }

    /// `Debug` prints the user and hides the password and replica userinfo.
    #[test]
    fn debug_never_prints_the_password() {
        let mut store = ClickHouseStoreConfig::new(shards(&["http://svc:hunter2@a:8123"]));
        store.username = Some("svc".into());
        store.password = Some("hunter2".into());
        let printed = format!("{store:?}");
        assert!(!printed.contains("hunter2"), "{printed}");
        for visible in [
            "Some(\"svc\")",
            "Some(<redacted>)",
            "http://<redacted>@a:8123",
        ] {
            assert!(printed.contains(visible), "{visible}: {printed}");
        }
    }

    /// `new` and the YAML defaults are two spellings of one store.
    #[test]
    fn new_matches_the_yaml_defaults() {
        let from_yaml: ClickHouseStoreConfig =
            serde_yaml::from_str("shards: [{replicas: [\"http://a\"]}]").unwrap();
        assert_eq!(ClickHouseStoreConfig::new(shards(&["http://a"])), from_yaml);
    }
}
