//! The `sqs` store: the connection an SQS feed reads, from a `stores:` entry
//! that its section names with `store:`.

use crate::config::{COMPONENT_TYPE, CREDENTIALS, URL};
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, SectionPath, UrlRule, redact};
use spate_core::tls::{TlsSection, is_https};
use std::fmt;

/// The rule a store's `endpoint` meets. The SDK sends no query from it and
/// logs the query it drops on every request.
const ENDPOINT: UrlRule<'static> = URL.refuse_query(CREDENTIALS);

/// An `sqs` store's settings: the region and endpoint every client of the
/// store calls, and their trust roots. Credentials come from the AWS SDK's
/// default provider chain.
///
/// Read one from a `stores:` entry with
/// [`from_component_config`](Self::from_component_config), or build one in
/// code with [`new`](Self::new) and set its fields.
///
/// ```
/// use spate_sqs::SqsStoreConfig;
///
/// let mut store = SqsStoreConfig::new();
/// store.region = Some("eu-west-1".to_owned());
/// store.validate()?;
/// # Ok::<(), spate_core::config::ConfigError>(())
/// ```
#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SqsStoreConfig {
    /// The AWS region. Unset: the queue URL's host, then the AWS region
    /// chain.
    #[serde(default)]
    pub region: Option<String>,
    /// An endpoint in place of the region's, such as a local emulator.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Trust settings: `tls.root_ca`, which requires an `https://` endpoint.
    #[serde(default)]
    pub tls: TlsSection,
}

// A hand-written `Debug`, so the endpoint prints through `redact::url`. The
// destructure lists every field so a new one cannot reach `Debug` unplaced.
impl fmt::Debug for SqsStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SqsStoreConfig {
            region,
            endpoint,
            tls,
        } = self;
        f.debug_struct("SqsStoreConfig")
            .field("region", region)
            .field("endpoint", &endpoint.as_deref().map(redact::url))
            .field("tls", tls)
            .finish()
    }
}

impl SqsStoreConfig {
    /// A store with no region, no endpoint and no trust roots of its own, as
    /// `sqs: {}` reads.
    #[must_use]
    pub fn new() -> SqsStoreConfig {
        SqsStoreConfig::default()
    }

    /// Read and validate the `stores:` entry `store`, such as the store a
    /// section names, which [`ComponentConfig::store_of`] returns. Errors name
    /// the entry's keys, such as `stores.work-queue.sqs.endpoint`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] when `store` is not an `sqs` store, when its
    /// body does not deserialize into this type, or when a rule of
    /// [`validate`](Self::validate) refuses it.
    pub fn from_component_config(store: &ComponentConfig) -> Result<Self, ConfigError> {
        let cfg: SqsStoreConfig = store.deserialize_kind(COMPONENT_TYPE)?;
        cfg.check(&store.path())?;
        Ok(cfg)
    }

    /// Validate a store built in code. Errors name the keys under `sqs`, as a
    /// store that no config holds has no name, such as `sqs.endpoint`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Component`] naming the refused key, for an `endpoint`
    /// that is not an `http` or `https` URL or carries userinfo or a query,
    /// and for a `tls.root_ca` with an `endpoint` that is not `https://`.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.check(&SectionPath::unplaced(COMPONENT_TYPE))
    }

    /// The rules of [`validate`](Self::validate), with errors under `at`.
    pub(crate) fn check(&self, at: &SectionPath) -> Result<(), ConfigError> {
        if let Some(endpoint) = &self.endpoint {
            ENDPOINT
                .check(endpoint)
                .map_err(|e| at.invalid("endpoint", e.to_string()))?;
        }
        if self.tls.root_ca.is_some() && !self.uses_https() {
            return Err(at.invalid("tls.root_ca", "is set, but `endpoint` is not https://"));
        }
        Ok(())
    }

    /// Whether `tls.root_ca` can apply: the region's endpoint is `https://`,
    /// and an `endpoint` in its place sets its own scheme.
    pub(crate) fn uses_https(&self) -> bool {
        self.endpoint.as_deref().is_none_or(is_https)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::PipelineConfig;

    /// The `sqs` store named `q` in a config holding `body` under it.
    fn placed(body: &str) -> Result<SqsStoreConfig, ConfigError> {
        let yaml = format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             stores:\n  q:\n{body}"
        );
        let cfg = PipelineConfig::from_str(&yaml).expect("loads");
        let stores = cfg.stores.expect("declared");
        SqsStoreConfig::from_component_config(&stores["q"])
    }

    /// The refusal's context and its full text.
    fn refusal<T: fmt::Debug>(result: Result<T, ConfigError>) -> (String, String) {
        match result {
            Err(e @ ConfigError::Component { .. }) => {
                let ConfigError::Component { context, .. } = &e else {
                    unreachable!()
                };
                (context.clone(), e.to_string())
            }
            other => panic!("expected a component error, got {other:?}"),
        }
    }

    /// Pins that a store of another kind is refused with core's kind text at
    /// the store's path.
    #[test]
    fn a_store_of_another_kind_is_refused() {
        assert_eq!(
            refusal(placed("    s3: {}\n")).1,
            "stores.q.s3: names `s3`, but the component reading it takes `sqs`; name it `sqs:`"
        );
    }

    /// Pins every key read, and that a store built in code with `new` equals
    /// `sqs: {}`.
    #[test]
    fn the_body_is_read_with_its_defaults() {
        let empty = placed("    sqs: {}\n").unwrap();
        assert_eq!(empty, SqsStoreConfig::new());
        assert_eq!(empty.region, None);
        assert_eq!(empty.endpoint, None);
        assert_eq!(empty.tls.root_ca, None);

        let store = placed(
            "    sqs: { region: us-east-1, endpoint: \"https://sqs.internal:9324\", \
             tls: { root_ca: /etc/ca.pem } }\n",
        )
        .unwrap();
        assert_eq!(store.region.as_deref(), Some("us-east-1"));
        assert_eq!(store.endpoint.as_deref(), Some("https://sqs.internal:9324"));
        assert_eq!(
            store.tls.root_ca.as_deref(),
            Some(std::path::Path::new("/etc/ca.pem"))
        );
    }

    /// Pins each refusal in the store's body by its full text, at the store's
    /// key and, for the same store built in code, at `sqs.<key>`.
    #[test]
    fn each_rule_names_the_key_it_refuses() {
        let cases = [
            (
                "endpoint: \"not a url\"",
                "endpoint",
                "is not a URL: relative URL without a base",
            ),
            (
                "endpoint: \"ftp://localhost:9324\"",
                "endpoint",
                "must be a URL with scheme http or https; found ftp",
            ),
            (
                "endpoint: \"https://u:hunter2@localhost:9324\"",
                "endpoint",
                "carries userinfo; credentials come from the AWS SDK's default provider chain",
            ),
            (
                "endpoint: \"http://localhost:9324/?token=hunter2\"",
                "endpoint",
                "carries a query; credentials come from the AWS SDK's default provider chain",
            ),
            (
                "endpoint: \"http://127.0.0.1:9324\", tls: { root_ca: /etc/ca.pem }",
                "tls.root_ca",
                "is set, but `endpoint` is not https://",
            ),
        ];
        for (body, key, text) in cases {
            let result = placed(&format!("    sqs: {{ {body} }}\n"));
            assert_eq!(
                refusal(result),
                (
                    format!("stores.q.sqs.{key}"),
                    format!("stores.q.sqs.{key}: {text}")
                ),
                "{body}"
            );
            let built: SqsStoreConfig =
                serde_yaml::from_str(&format!("{{ {body} }}")).expect("decodes");
            assert_eq!(
                refusal(built.validate()),
                (format!("sqs.{key}"), format!("sqs.{key}: {text}")),
                "{body}"
            );
        }
    }

    /// `tls.root_ca` loads with the region's endpoint and with an `https://`
    /// one, which are the endpoints the feed calls over TLS.
    #[test]
    fn root_ca_loads_with_an_https_endpoint() {
        for (endpoint, https) in [
            ("", true),
            ("endpoint: \"https://sqs.internal:9324\"", true),
            ("endpoint: \"http://127.0.0.1:9324\"", false),
        ] {
            let plain = placed(&format!("    sqs: {{ {endpoint} }}\n")).unwrap();
            assert_eq!(plain.uses_https(), https, "{endpoint}");
            let with_ca = placed(&format!(
                "    sqs: {{ {endpoint}{}tls: {{ root_ca: /etc/ca.pem }} }}\n",
                if endpoint.is_empty() { "" } else { ", " }
            ));
            assert_eq!(with_ca.is_ok(), https, "{endpoint}");
        }
    }

    /// Pins that `Debug` prints the endpoint of a store that has not been
    /// validated without its query.
    #[test]
    fn debug_redacts_the_endpoint() {
        let mut store = SqsStoreConfig::new();
        store.endpoint = Some("http://127.0.0.1:9324/?token=hunter2".to_owned());
        let debug = format!("{store:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(
            debug.contains("http://127.0.0.1:9324/?<redacted>"),
            "{debug}"
        );
    }

    /// A key the feed reads, set in the store, is refused by serde.
    #[test]
    fn an_unknown_key_is_refused() {
        let (context, text) = refusal(placed("    sqs: { queue_url: \"https://x/1/q\" }\n"));
        assert_eq!(context, "stores.q.sqs.queue_url");
        assert!(text.contains("unknown field `queue_url`"), "{text}");
    }
}
