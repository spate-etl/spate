//! The S3 client: its settings in ADR-0088's order, the options it reads, and
//! the bucket it reads.

use crate::build::{BuiltStore, StoreSpec, store_roots};
use crate::connector::{StoreConnector, TrustHint, UnaddressableKeys};
use object_store::ClientConfigKey;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey};
use spate_core::tls::{SystemRoots, is_https};
use std::collections::BTreeMap;

/// The S3 store `spec` names, at the listing prefix `prefix`.
///
/// Credentials and region are seeded from the standard AWS environment via
/// [`AmazonS3Builder::from_env`], the same mechanism the AWS SDK uses, so EKS
/// Pod Identity, IRSA (web identity), ECS task roles, IMDS, and
/// `AWS_REGION`/`AWS_DEFAULT_REGION` all resolve without configuration. The
/// explicit options are overlaid on top and win over the environment; the
/// bucket comes from the URL.
///
/// This must not pass `std::env::vars()` through `parse_url_opts`:
/// `AmazonS3ConfigKey` parses *unprefixed* keys (`region`, `token`,
/// `endpoint`, ...), so an unrelated environment variable could hijack the
/// client. `from_env` guards on the `AWS_` prefix; we rely on that.
pub(crate) fn build(
    spec: &StoreSpec<'_>,
    prefix: object_store::path::Path,
    system: impl FnOnce() -> SystemRoots,
) -> Result<BuiltStore, String> {
    if let Some(key) = spec.options.keys().find(|k| option_key(k).is_none()) {
        return Err(format!("`{key}` is not an object_store S3 option"));
    }
    let builder = layered(spec.options, spec.user_agent).with_url(spec.url.as_str());
    let unaddressable = UnaddressableKeys::default();
    // `object_store` sends no `start-after` to an S3 directory bucket. It
    // lists the whole prefix and skips the keys at or before the offset,
    // and a directory bucket does not list in key order.
    let resumable = !flag_set(&builder, AmazonS3ConfigKey::S3Express);
    let no_system = flag_set(
        &builder,
        AmazonS3ConfigKey::Client(ClientConfigKey::NoSystemCertificates),
    );
    let roots = store_roots(system, spec.root_ca, needs_root(&builder), no_system)
        .map_err(|e| format!("{}: {e}", spec.root_ca_at))?;
    let hint = trust_hint(spec.options, spec.root_ca_hint, no_system);
    let store = builder
        .with_http_connector(
            StoreConnector::new(unaddressable.clone())
                .trusting(roots)
                .hinting(hint),
        )
        .build()
        .map_err(|e| e.to_string())?;
    Ok(BuiltStore {
        bucket: bucket(&store),
        store: Box::new(store),
        prefix,
        unaddressable: Some(unaddressable),
        resumable,
    })
}

/// The options that name the store's endpoint, in the order the client reads
/// them: `aws_endpoint_url_s3` in place of `endpoint`.
pub const ENDPOINT_KEYS: [AmazonS3ConfigKey; 2] =
    [AmazonS3ConfigKey::S3Endpoint, AmazonS3ConfigKey::Endpoint];

/// The S3 client option an options key names, under any spelling and case
/// `object_store` accepts.
#[must_use]
pub fn option_key(key: &str) -> Option<AmazonS3ConfigKey> {
    key.to_ascii_lowercase().parse().ok()
}

/// The endpoint `options` set, read in [`ENDPOINT_KEYS`] order.
#[must_use]
pub fn endpoint(options: &BTreeMap<String, String>) -> Option<&str> {
    ENDPOINT_KEYS
        .iter()
        .find_map(|wanted| {
            options
                .iter()
                .find(|(key, _)| option_key(key).as_ref() == Some(wanted))
        })
        .map(|(_, value)| value.as_str())
}

/// Whether `builder`'s store is called over `https://`: the S3-specific
/// endpoint wins over the generic one, and with neither the client calls AWS.
fn calls_https(builder: &AmazonS3Builder) -> bool {
    ENDPOINT_KEYS
        .iter()
        .find_map(|key| builder.get_config_value(key))
        .is_none_or(|endpoint| is_https(&endpoint))
}

/// Where the client `options` build trusts a CA from. It reads the system
/// trust store unless `no_system`, and takes `root_ca_hint` unless the
/// options set an endpoint that is not `https://`, where the connector's
/// config refuses that key.
fn trust_hint(
    options: &BTreeMap<String, String>,
    root_ca_hint: &'static str,
    no_system: bool,
) -> TrustHint {
    TrustHint {
        root_ca_key: endpoint(options)
            .is_none_or(is_https)
            .then_some(root_ca_hint),
        system_roots: !no_system,
    }
}

/// Whether `builder`'s client verifies its store against the system roots
/// alone: the store is called over `https://`, its options leave certificate
/// checks on, and no proxy CA adds a root.
fn needs_root(builder: &AmazonS3Builder) -> bool {
    let set = |key| {
        builder
            .get_config_value(&AmazonS3ConfigKey::Client(key))
            .is_some()
    };
    calls_https(builder)
        && !flag_set(
            builder,
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
        )
        && !(set(ClientConfigKey::ProxyUrl) && set(ClientConfigKey::ProxyCaCertificate))
}

/// Whether `builder` holds `key` set to true, in any of the spellings
/// `object_store` reads as true.
#[must_use]
pub fn flag_set(builder: &AmazonS3Builder, key: AmazonS3ConfigKey) -> bool {
    builder.get_config_value(&key).is_some_and(|v| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes" | "y"
        )
    })
}

/// The bucket `store` reads, from its `Display` of `AmazonS3(<bucket>)`, so
/// that `object_store` stays the only parser of the source URL. The builder
/// refuses a missing bucket and builds an empty one from an `https://` URL
/// with no bucket in it; an empty bucket is `None`.
#[must_use]
pub fn bucket(store: &AmazonS3) -> Option<String> {
    store
        .to_string()
        .strip_prefix("AmazonS3(")
        .and_then(|rest| rest.strip_suffix(')'))
        .filter(|bucket| !bucket.is_empty())
        .map(str::to_owned)
}

/// The S3 builder's settings in ADR-0088's order: the `AWS_` environment,
/// then `harden_client_defaults` with `user_agent`, then the passthrough
/// `options`. Every S3 store that sends requests starts here.
#[must_use]
pub fn layered(options: &BTreeMap<String, String>, user_agent: &str) -> AmazonS3Builder {
    #[expect(
        clippy::disallowed_methods,
        reason = "the one place an S3 store's settings start"
    )]
    let env = AmazonS3Builder::from_env();
    apply_options(harden_client_defaults(env, user_agent), options)
}

/// Conservative HTTP-client defaults for the S3 backend, applied over the
/// environment and under the operator's passthrough. Each replaces the same
/// key read from the environment (`AWS_CONNECT_TIMEOUT`, `AWS_READ_TIMEOUT`,
/// `AWS_POOL_IDLE_TIMEOUT`, `AWS_USER_AGENT`), and an option replaces it.
/// Client options these leave unset, such as `allow_http` or a proxy, keep
/// their environment value.
///
/// `pool_idle_timeout` matters most: object_store leaves it unset, so a lane
/// can pull a connection the server (or an intermediary) has already
/// half-closed and fail its next request with an incomplete-message body
/// error, which is the churn a back-pressured backfill provokes. Recycling
/// idle connections after 30s avoids that. `read_timeout` bounds an
/// otherwise-unbounded stalled body read; `connect_timeout` pins
/// object_store's own 5s default explicitly. The overall request `timeout`
/// keeps object_store's 30s default. `user_agent` names the connector and its
/// version, so a store's access logs tell Spate's requests apart.
fn harden_client_defaults(builder: AmazonS3Builder, user_agent: &str) -> AmazonS3Builder {
    builder
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::UserAgent),
            user_agent,
        )
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::ConnectTimeout),
            "5s",
        )
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::ReadTimeout),
            "30s",
        )
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::PoolIdleTimeout),
            "30s",
        )
}

/// Overlay the raw passthrough options onto an S3 builder. A later key wins,
/// so these override any environment value seeded by
/// [`AmazonS3Builder::from_env`]. [`build`] refuses a key that is not an S3
/// option before it gets here, so none is skipped there.
fn apply_options(
    mut builder: AmazonS3Builder,
    options: &BTreeMap<String, String>,
) -> AmazonS3Builder {
    for (k, v) in options {
        if let Some(key) = option_key(k) {
            builder = builder.with_config(key, v.clone());
        }
    }
    builder
}

#[cfg(test)]
mod tests;
