//! The `sqs` store: the connection an SQS feed reads, from a `stores:` entry
//! that its section names with `store:`.

use crate::arn::Arn;
use crate::config::{COMPONENT_TYPE, ENDPOINT};
use serde::Deserialize;
use spate_core::config::{ComponentConfig, ConfigError, Secret, SectionPath, redact};
use spate_core::tls::{TlsSection, is_https};
use std::fmt;

/// An `sqs` store's settings: the region and endpoint every client of the
/// store calls, the AWS identity it calls as, and the trust roots. With no
/// identity key set, credentials come from the AWS SDK's default provider
/// chain.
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
    /// The AWS region. If it is not set, the feed takes the region from the
    /// queue URL, then from `AWS_REGION`, the AWS profile and the instance
    /// metadata.
    #[serde(default)]
    pub region: Option<String>,
    /// The URL to call in place of the region's endpoint, such as a VPC
    /// endpoint. It cannot contain a user name, a password, a query or a
    /// fragment. If it is not set, the feed uses `AWS_ENDPOINT_URL_SQS`,
    /// `AWS_ENDPOINT_URL` or the `endpoint_url` of the AWS profile.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// The AWS profile to take credentials from. The feed then tries no other
    /// source of credentials.
    #[serde(default)]
    pub profile: Option<String>,
    /// The IAM role to assume, as `arn:<partition>:iam::<account>:role/<name>`.
    #[serde(default)]
    pub role_arn: Option<String>,
    /// The external ID that the role's trust policy requires. Needs `role_arn`.
    /// Spate treats it as a secret.
    #[serde(default)]
    pub external_id: Option<Secret>,
    /// The session name that CloudTrail records for the role. Needs `role_arn`.
    #[serde(default)]
    pub role_session_name: Option<String>,
    /// A PEM file of CA certificates to trust with the system certificates.
    /// Refused with an `http://` endpoint, unless `role_arn` is set.
    #[serde(default)]
    pub tls: TlsSection,
}

// A hand-written `Debug`, so the endpoint prints through `redact::url`, and
// `external_id` through `Secret`'s redacted `Debug`. The
// destructure lists every field so a new one cannot reach `Debug` unplaced.
impl fmt::Debug for SqsStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SqsStoreConfig {
            region,
            endpoint,
            profile,
            role_arn,
            external_id,
            role_session_name,
            tls,
        } = self;
        f.debug_struct("SqsStoreConfig")
            .field("region", region)
            .field("endpoint", &endpoint.as_deref().map(redact::url))
            .field("profile", profile)
            .field("role_arn", role_arn)
            .field("external_id", external_id)
            .field("role_session_name", role_session_name)
            .field("tls", tls)
            .finish()
    }
}

impl SqsStoreConfig {
    /// A store with no region, no endpoint, no identity and no trust roots of
    /// its own, as `sqs: {}` reads.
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
    /// [`ConfigError::Component`] naming the refused key, for:
    ///
    /// - an `endpoint` that is not an `http` or `https` URL or carries
    ///   userinfo, a query or a fragment;
    /// - an empty `profile`;
    /// - a `role_arn` that is not an IAM role ARN;
    /// - an `external_id` or `role_session_name` without `role_arn`;
    /// - a `role_session_name` or `external_id` whose length or characters STS
    ///   refuses;
    /// - a `tls.root_ca` when no call goes over TLS: the `endpoint` is not
    ///   `https://` and no `role_arn` is set.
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
        if self.profile.as_deref() == Some("") {
            return Err(at.invalid("profile", "is empty"));
        }
        if self
            .role_arn
            .as_deref()
            .is_some_and(|arn| !is_role_arn(arn))
        {
            return Err(at.invalid(
                "role_arn",
                "is not an IAM role ARN (arn:<partition>:iam::<account>:role/<name>)",
            ));
        }
        if self.role_arn.is_none() {
            for (key, set) in [
                ("external_id", self.external_id.is_some()),
                ("role_session_name", self.role_session_name.is_some()),
            ] {
                if set {
                    return Err(at.invalid(key, "is set, but `role_arn` is not"));
                }
            }
        }
        // STS refuses these with a 400, which a credentials load retries.
        for (key, value, max, others) in [
            (
                "role_session_name",
                self.role_session_name.as_deref(),
                64,
                "_+=,.@-",
            ),
            (
                "external_id",
                self.external_id.as_ref().map(Secret::expose),
                1224,
                "_+=,.@:/-",
            ),
        ] {
            if value.is_some_and(|value| !sts_takes(value, max, others)) {
                return Err(at.invalid(
                    key,
                    format!("must be 2 to {max} letters, digits or characters of {others}"),
                ));
            }
        }
        if self.tls.root_ca.is_some() && !self.uses_https() {
            return Err(at.invalid(
                "tls.root_ca",
                "is set, but `endpoint` is not https:// and no `role_arn` is set",
            ));
        }
        Ok(())
    }

    /// Whether the feed makes a call over TLS, so `tls.root_ca` can apply:
    /// the region's endpoint is `https://`, an `endpoint` in its place sets
    /// its own scheme, and assuming `role_arn` calls STS, whose endpoint is
    /// `https://` unless the environment or a profile names another.
    pub(crate) fn uses_https(&self) -> bool {
        self.role_arn.is_some() || self.endpoint.as_deref().is_none_or(is_https)
    }
}

/// Whether `arn` names an IAM role: service `iam`, no region, an account,
/// and a `role/` resource with a name.
fn is_role_arn(arn: &str) -> bool {
    Arn::parse(arn).is_some_and(|arn| {
        arn.service == "iam"
            && arn.region.is_empty()
            && !arn.account.is_empty()
            && arn
                .resource
                .strip_prefix("role/")
                .is_some_and(|name| !name.is_empty())
    })
}

/// Whether STS takes `value`: 2 to `max` ASCII letters, digits or
/// characters of `others`.
fn sts_takes(value: &str, max: usize, others: &str) -> bool {
    (2..=max).contains(&value.len())
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || others.contains(c))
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
        assert_eq!(empty.profile, None);
        assert_eq!(empty.role_arn, None);
        assert_eq!(empty.external_id, None);
        assert_eq!(empty.role_session_name, None);
        assert_eq!(empty.tls.root_ca, None);

        let store = placed(
            "    sqs: { region: us-east-1, endpoint: \"https://sqs.internal:9324\", \
             profile: queue-reader, role_arn: \"arn:aws:iam::111122223333:role/reader\", \
             external_id: spate-prod, role_session_name: \"spate.feed@prod_1+=,-\", \
             tls: { root_ca: /etc/ca.pem } }\n",
        )
        .unwrap();
        assert_eq!(store.profile.as_deref(), Some("queue-reader"));
        assert_eq!(
            store.role_arn.as_deref(),
            Some("arn:aws:iam::111122223333:role/reader")
        );
        assert_eq!(
            store.external_id.as_ref().map(Secret::expose),
            Some("spate-prod")
        );
        assert_eq!(
            store.role_session_name.as_deref(),
            Some("spate.feed@prod_1+=,-")
        );
        assert_eq!(store.region.as_deref(), Some("us-east-1"));
        assert_eq!(store.endpoint.as_deref(), Some("https://sqs.internal:9324"));
        assert_eq!(
            store.tls.root_ca.as_deref(),
            Some(std::path::Path::new("/etc/ca.pem"))
        );
    }

    const NOT_A_ROLE: &str = "is not an IAM role ARN (arn:<partition>:iam::<account>:role/<name>)";
    const SESSION_NAME: &str = "must be 2 to 64 letters, digits or characters of _+=,.@-";
    const EXTERNAL_ID: &str = "must be 2 to 1224 letters, digits or characters of _+=,.@:/-";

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
                "carries userinfo; credentials come from the store's identity keys or the AWS SDK's \
                 default provider chain",
            ),
            (
                "endpoint: \"http://localhost:9324/?token=hunter2\"",
                "endpoint",
                "carries a query; credentials come from the store's identity keys or the AWS SDK's \
                 default provider chain",
            ),
            (
                "endpoint: \"http://localhost:9324/#x\"",
                "endpoint",
                "carries a fragment; write a `#` in the path as `%23`",
            ),
            (
                "endpoint: \"http://127.0.0.1:9324\", tls: { root_ca: /etc/ca.pem }",
                "tls.root_ca",
                "is set, but `endpoint` is not https:// and no `role_arn` is set",
            ),
            ("profile: \"\"", "profile", "is empty"),
            ("role_arn: not-an-arn", "role_arn", NOT_A_ROLE),
            (
                "role_arn: \"arn:aws:sqs:eu-west-2:111122223333:jobs\"",
                "role_arn",
                NOT_A_ROLE,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:user/reader\"",
                "role_arn",
                NOT_A_ROLE,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/\"",
                "role_arn",
                NOT_A_ROLE,
            ),
            (
                "role_arn: \"arn:aws:iam:eu-west-2:111122223333:role/reader\"",
                "role_arn",
                NOT_A_ROLE,
            ),
            (
                "role_arn: \"arn:aws:iam:::role/reader\"",
                "role_arn",
                NOT_A_ROLE,
            ),
            (
                "external_id: spate-prod",
                "external_id",
                "is set, but `role_arn` is not",
            ),
            (
                "role_session_name: spate-feed",
                "role_session_name",
                "is set, but `role_arn` is not",
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", role_session_name: \"\"",
                "role_session_name",
                SESSION_NAME,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", \
                 role_session_name: \"spate feed\"",
                "role_session_name",
                SESSION_NAME,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", role_session_name: a",
                "role_session_name",
                SESSION_NAME,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", \
                 role_session_name: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "role_session_name",
                SESSION_NAME,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", external_id: x",
                "external_id",
                EXTERNAL_ID,
            ),
            (
                "role_arn: \"arn:aws:iam::111122223333:role/reader\", \
                 external_id: \"spate prod\"",
                "external_id",
                EXTERNAL_ID,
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

    /// Pins that `role_session_name` and `external_id` load at the lengths
    /// STS takes at each end.
    #[test]
    fn sts_values_load_at_their_bounds() {
        for (session, external) in [
            ("ab", "ab".to_owned()),
            (&*"a".repeat(64), "a".repeat(1224)),
        ] {
            let mut store = SqsStoreConfig::new();
            store.role_arn = Some("arn:aws:iam::111122223333:role/reader".to_owned());
            store.role_session_name = Some(session.to_owned());
            store.external_id = Some(external.into());
            store.validate().expect("STS takes both");
        }
    }

    /// `tls.root_ca` loads with the region's endpoint, with an `https://`
    /// one, and with any endpoint beside a `role_arn`, whose STS call goes
    /// over TLS.
    #[test]
    fn root_ca_loads_with_an_https_endpoint() {
        for (endpoint, https) in [
            ("", true),
            ("endpoint: \"https://sqs.internal:9324\"", true),
            ("endpoint: \"http://127.0.0.1:9324\"", false),
            (
                "endpoint: \"http://127.0.0.1:9324\", \
                 role_arn: \"arn:aws:iam::111122223333:role/reader\"",
                true,
            ),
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
    /// validated without its query, and no `external_id`.
    #[test]
    fn debug_redacts_the_endpoint() {
        let mut store = SqsStoreConfig::new();
        store.endpoint = Some("http://127.0.0.1:9324/?token=hunter2".to_owned());
        store.external_id = Some(Secret::from("spate-external-hunter3"));
        let debug = format!("{store:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(!debug.contains("hunter3"), "{debug}");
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
