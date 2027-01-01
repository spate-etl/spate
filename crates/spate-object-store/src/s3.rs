//! The S3 client and its settings, and the source that reads objects from S3.
//!
//! The source needs the `source` feature of `spate-object-store`, which the
//! `s3` feature of `spate` turns on. The source reads through a work feed.
//!
//! [`S3StoreConfig`] is an `s3` store's settings: the client's `object_store`
//! options and its trust roots, read from a `stores:` entry or built in code.
//!
//! # The client
//!
//! The S3 client layers its settings in ADR-0088's order: the `AWS_`
//! environment, then the client defaults with the connector's `User-Agent`,
//! then the `s3` store's `object_store` options. It reads the bucket from the
//! URL.
// The source's items exist only with `source`, so its documentation is
// included only then.
#![cfg_attr(
    feature = "source",
    doc = r##"
# The source

The source's config, lanes, batches and work units are the types every
object-storage source shares, at the crate root:
[`ObjectSourceConfig`](crate::ObjectSourceConfig),
[`ObjectLane`](crate::ObjectLane) and
[`SplitDescriptor`](crate::SplitDescriptor) among them.

Point the source at a bucket/prefix and a pipeline `feed:` section, and it
streams every object's records through the pipeline: a **bounded** job
self-terminates (the pipeline exits
[`Completed`](spate_core::pipeline::ExitState)) once the prefix is
exhausted. Delivery is at-least-once: a unit that its worker did not finish
is read again from its start, so duplicates are possible and loss is not.
A pipeline with no `feed:` section fails to start.

The source reads work units from the feed the section names, each unit
naming one object, one byte range of one object, or several objects read
whole in turn on one lane, and storage
notifications, one part per non-empty created object. On a durable feed it
lists nothing itself: a bounded job's units come from a separate lister run,
[`S3Source::list_once`], once per job, and a continuous job's from storage
notifications or code. On the in-process feed the run lists its own prefix
into the feed. A whole object that qualifies for byte ranges is
read in ranges. The section's `units_held` bounds its read parallelism,
one lane per unit part in progress. When the section names a
`location`, the job is bounded: the source waits for the job fingerprint
its lister writes there, refuses to start when it differs from its own,
and ends once the lister's end marker holds over a settling window in
which the feed reads empty. A solo run on the in-process feed the runtime
built ends once its listing is read. A run on an in-process feed code
passed with `Pipeline::with_seeded_feed` lists nothing and ends once every unit
is acknowledged or dead-lettered, and its dead letters do not fail it. Any
other job on a feed ends at a shutdown.

Each record reports the key of the object it was read from, and the bucket
the source's URL names, through its attributes.

# Shape

- **Work is a stream of units.** Each unit has a deterministic identity
  ([`split_id_for`], [`split_id_for_range`]) and a self-contained
  [`SplitDescriptor`](crate::SplitDescriptor) carrying each member's key, size and ETag, and its
  range.
  Workers read units straight from their descriptors: **workers never
  list**.
- **One lane per unit in progress.** A received unit materializes one
  data lane (one framework partition, one monotonic offset stream); a
  record's `i64` offset packs (member ordinal within the unit, record
  index within the object, or within the range for a unit over a byte
  range). `feed.units_held` bounds the lanes and therefore read
  parallelism.
- **Progress lives in the feed.** The source acknowledges each finished
  unit to the feed once the sink has acknowledged every record in it, and a
  redelivered unit is read again from its start. The source names no
  concrete backend and has no feed feature.
- **Bad objects fail their unit, not the pipeline.** An object read as
  `404` after it was listed or announced, a listed key that is not a valid
  object path, and an object overwritten under its ETag pin, corrupt, or
  unreadable past the retry budget each fail their unit back to the feed
  (surfaced in `spate_s3_source_objects_failed_total{reason}`), which
  dead-letters it at its cap. A bounded job with a dead-lettered unit ends
  **failed**, never silently incomplete. A read the store rejects with
  `401` or `403`, a credential service answering `401` or `403`, and a
  client-configuration error are immediately fatal.
  AWS S3 answers a read of a deleted object with `403` to a role without
  `s3:ListBucket`. A notification unit's object overwritten under its pin
  is re-enqueued at its current ETag instead.
- **Records are framed, not decoded, here.** The source is
  format-agnostic: it streams object bytes (after gzip/zstd decompression)
  through a [`RecordFramer`](spate_core::framing::RecordFramer) *you supply*
  for the objects' format to
  [`S3Source::new`](S3Source::new), such as the factory `spate-json`'s
  `JsonFormat::framer_factory` returns for JSON Lines, emitting one raw
  payload per framed record. Deserialization then stays in the operator chain
  (`spate-json` etc.), as with the Kafka source.

# Unit identity and drift

A unit's id digests its sorted member keys **and ETags** (plus a version
constant, and a byte-range unit's range), and every GET is pinned
`If-Match` to the descriptor's ETag. The consequences:

- Listing an unchanged prefix again reproduces identical ids.
- An **overwritten** object shows up as a new unit (new id) on the next
  listing; under an in-flight unit it trips the `If-Match` pin and fails
  the unit. Either way it can never silently splice into earlier progress.
- A **deleted** object fails only the units that still need it.

Prefer an append-only prefix for the lifetime of a backfill: the lister
takes the listing once, so late-arriving keys are not part of the job.

No `object_store` type appears in a documented signature (the same
dependency policy that keeps rdkafka out of `spate-kafka`'s). The client
builder names them in hidden items alone, and the one
seam on the source that would name one, `S3Source::with_store`, is gated
behind the off-by-default `testing` feature so tests can inject wrapped or
fault-injecting stores without that type reaching a real consumer."##
)]

#[cfg(feature = "source")]
pub use crate::source::{S3Source, split_id_for, split_id_for_range};

mod config;

#[cfg(all(feature = "source", feature = "testing"))]
#[doc(hidden)]
pub use crate::source::{bench_seams, fuzz_seams};
pub use config::S3StoreConfig;

use crate::build::{BuiltStore, StoreSpec, store_roots};
use crate::connector::{StoreConnector, TrustHint, UnaddressableKeys};
use futures_util::FutureExt as _;
use object_store::ClientConfigKey;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey};
use object_store::path::Path;
use object_store::signer::{Method, Signer as _};
use spate_core::config::{Secret, UrlRule};
use spate_core::tls::{SystemRoots, is_https};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

/// The kind of the store an S3 client reads, the key its `stores:` entry
/// sits under.
pub(crate) const STORE_KIND: &str = "s3";

/// What a refused URL tells the user: the store does not read the part it
/// refuses, and where credentials go.
const CREDENTIALS: &str = "the store does not read it; set credentials under the `s3` store's \
                           `object_store` or the environment";

/// The schemes the client sends a request over.
const HTTP: &[&str] = &["http", "https"];

/// The rule a store endpoint meets. The client reads neither userinfo nor a
/// query, a signed query is a credential, and `object_store` quotes each
/// request URI whole in its errors.
const STORE_URL: UrlRule<'static> = UrlRule::new(CREDENTIALS)
    .refuse_query(CREDENTIALS)
    .schemes(HTTP);

/// The rule a source URL and a job location meet: [`STORE_URL`] with any
/// scheme, and a query refusal that also covers a `?` meant as part of the
/// prefix.
#[cfg(feature = "source")]
pub(crate) const PREFIX_URL: UrlRule<'static> = UrlRule::new(CREDENTIALS).refuse_query(
    "write a `?` in the prefix as `%3F`; set credentials under the `s3` store's `object_store` \
     or the environment",
);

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
    prefix: Path,
    system: impl FnOnce() -> SystemRoots,
) -> Result<BuiltStore, String> {
    if let Some(key) = spec.options.keys().find(|k| option_key(k).is_none()) {
        return Err(format!("`{key}` is not an object_store S3 option"));
    }
    let builder = layered(spec.options, spec.user_agent).with_url(spec.url.as_str());
    check_values(&builder, spec.options, spec.store_at, environment)?;
    let endpoint = called_endpoint(&builder, spec.url)?;
    check_transport(
        &builder,
        endpoint.as_ref(),
        spec.options,
        spec.store_at,
        environment,
    )?;
    let unaddressable = UnaddressableKeys::default();
    // `object_store` sends no `start-after` to an S3 directory bucket. It
    // lists the whole prefix and skips the keys at or before the offset,
    // and a directory bucket does not list in key order.
    let resumable = !flag_set(&builder, AmazonS3ConfigKey::S3Express);
    let no_system = flag_set(
        &builder,
        AmazonS3ConfigKey::Client(ClientConfigKey::NoSystemCertificates),
    );
    let roots = store_roots(
        system,
        spec.root_ca,
        needs_root(&builder, endpoint.as_ref()),
        no_system,
    )
    .map_err(|e| format!("{}: {e}", spec.root_ca_at()))?;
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
        pages: Some(Arc::new(store.clone())),
        store: Box::new(store),
        prefix,
        unaddressable: Some(unaddressable),
        resumable,
    })
}

/// The options that name the store's endpoint, in the order the client reads
/// them: `aws_endpoint_url_s3` in place of `endpoint`.
pub(crate) const ENDPOINT_KEYS: [AmazonS3ConfigKey; 2] =
    [AmazonS3ConfigKey::S3Endpoint, AmazonS3ConfigKey::Endpoint];

/// The URL options the client reads besides the endpoint, each with the rule
/// its value meets. A full URI's query is sent as written, so it is kept.
///
/// `proxy_url` is left out, because its userinfo is the proxy's credentials.
/// So is `container_credentials_relative_uri`, a path the client joins onto
/// the ECS host and not a URL.
const CREDENTIAL_URLS: [(AmazonS3ConfigKey, UrlRule<'static>); 3] = [
    (AmazonS3ConfigKey::MetadataEndpoint, STORE_URL),
    (AmazonS3ConfigKey::StsEndpoint, STORE_URL),
    (
        AmazonS3ConfigKey::ContainerCredentialsFullUri,
        UrlRule::new(CREDENTIALS).schemes(HTTP),
    ),
];

/// Every option that holds a URL the client reads, with the rule its value
/// meets: the endpoints, then the credential URLs.
fn url_rules() -> impl Iterator<Item = (AmazonS3ConfigKey, UrlRule<'static>)> {
    ENDPOINT_KEYS
        .into_iter()
        .map(|key| (key, STORE_URL))
        .chain(CREDENTIAL_URLS)
}

/// The rule the value of the option `key` meets, or `None` when the option
/// holds no URL the store checks.
#[must_use]
pub(crate) fn url_rule(key: &AmazonS3ConfigKey) -> Option<UrlRule<'static>> {
    url_rules()
        .find(|(checked, _)| checked == key)
        .map(|(_, rule)| rule)
}

/// The option that holds what `key` sets: `default_region` fills the region
/// when no `region` does, so both are the region.
fn held_as(key: AmazonS3ConfigKey) -> AmazonS3ConfigKey {
    match key {
        AmazonS3ConfigKey::DefaultRegion => AmazonS3ConfigKey::Region,
        key => key,
    }
}

/// Checks the value of the option `key`. A URL option meets its
/// [`url_rule`], and neither a URL option nor the region holds whitespace or
/// a control character. A request URI can hold neither, and the region is
/// part of the AWS host the client builds.
pub(crate) fn check_value(key: &AmazonS3ConfigKey, value: &str) -> Result<(), String> {
    let rule = url_rule(key);
    if let Some(rule) = rule {
        rule.check(value).map_err(|e| e.to_string())?;
    }
    if (rule.is_some() || held_as(*key) == AmazonS3ConfigKey::Region)
        && value.contains(|c: char| c.is_whitespace() || c.is_control())
    {
        return Err("holds whitespace or a control character".to_owned());
    }
    Ok(())
}

/// The process environment's variables whose names and values are text, as
/// [`AmazonS3Builder::from_env`] reads them.
fn environment() -> Vec<(String, String)> {
    std::env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect()
}

/// Checks the region and each URL option `builder` holds by [`check_value`],
/// whether or not the client reads it on this run, so a value from the
/// environment meets the rule an option meets at load. The refusal is
/// [`refused`]'s.
fn check_values(
    builder: &AmazonS3Builder,
    options: &BTreeMap<String, Secret>,
    store_at: &str,
    vars: impl FnOnce() -> Vec<(String, String)>,
) -> Result<(), String> {
    let mut checked = url_rules()
        .map(|(key, _)| key)
        .chain([AmazonS3ConfigKey::Region]);
    let Some((key, value, refusal)) = checked.find_map(|key| {
        let value = builder.get_config_value(&key)?;
        let refusal = check_value(&key, &value).err()?;
        Some((key, value, refusal))
    }) else {
        return Ok(());
    };
    Err(refused(&(key, value), &refusal, options, store_at, vars))
}

/// Checks that the client may send its requests over the scheme `endpoint`
/// and the STS endpoint name. It calls an `http://` store endpoint only with
/// `allow_http`, and STS over `https://` alone, whatever `allow_http` says.
/// It fails any other request before sending it, with an error that names
/// neither the scheme nor the option. The refusal is [`refused`]'s.
fn check_transport(
    builder: &AmazonS3Builder,
    endpoint: Option<&Held>,
    options: &BTreeMap<String, Secret>,
    store_at: &str,
    vars: impl FnOnce() -> Vec<(String, String)>,
) -> Result<(), String> {
    let allow_http = AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp);
    if let Some(held) = endpoint.filter(|(_, url)| !is_https(url))
        && !flag_set(builder, allow_http)
    {
        let refusal = "starts with http://, and neither `allow_http` under `object_store` nor \
                       AWS_ALLOW_HTTP sets the client to allow it";
        return Err(refused(held, refusal, options, store_at, vars));
    }
    let sts = AmazonS3ConfigKey::StsEndpoint;
    if let Some(url) = builder.get_config_value(&sts)
        && !is_https(&url)
        && calls_sts(builder)
    {
        let refusal = "starts with http://, and the client calls STS for a web identity role \
                       over https:// alone";
        return Err(refused(&(sts, url), refusal, options, store_at, vars));
    }
    Ok(())
}

/// Whether `builder`'s client gets its credentials from STS: it signs its
/// requests, holds no static key, and holds the token file and the role of a
/// web identity.
fn calls_sts(builder: &AmazonS3Builder) -> bool {
    let set = |key| builder.get_config_value(&key).is_some();
    set(AmazonS3ConfigKey::WebIdentityTokenFile)
        && set(AmazonS3ConfigKey::RoleArn)
        && !set(AmazonS3ConfigKey::AccessKeyId)
        && !set(AmazonS3ConfigKey::SecretAccessKey)
        && !flag_set(builder, AmazonS3ConfigKey::SkipSignature)
}

/// An option a builder holds, with its value.
type Held = (AmazonS3ConfigKey, String);

/// The text that refuses the value a builder holds, `refusal` saying why. It
/// names the option under `store_at` when `options` sets the value, and
/// otherwise starts with `store_at` and names each variable in `vars` that set
/// it.
fn refused(
    (key, value): &Held,
    refusal: &str,
    options: &BTreeMap<String, Secret>,
    store_at: &str,
    vars: impl FnOnce() -> Vec<(String, String)>,
) -> String {
    // Of two settings for one option, only the one the builder took is named.
    let set_by =
        |name: &str, held: &str| held == value && option_key(name).map(held_as) == Some(*key);
    if let Some((spelling, _)) = options.iter().find(|(k, v)| set_by(k, v.expose())) {
        return format!("{store_at}.object_store.\"{spelling}\": {refusal}");
    }
    let named = {
        // `from_env` reads the `AWS_` names alone.
        let mut names: Vec<String> = vars()
            .into_iter()
            .filter(|(name, held)| name.starts_with("AWS_") && set_by(name, held))
            .map(|(name, _)| name)
            .collect();
        names.sort_unstable();
        match names.as_slice() {
            [] => format!("the `{}` value from the environment", key.as_ref()),
            [name] => format!("the value {name} sets"),
            _ => format!("the value {} set", names.join(" and ")),
        }
    };
    format!("{store_at}: {named} {refusal}")
}

/// The S3 client option an options key names, under any spelling and case
/// `object_store` accepts.
#[must_use]
pub(crate) fn option_key(key: &str) -> Option<AmazonS3ConfigKey> {
    key.to_ascii_lowercase().parse().ok()
}

/// The endpoint `options` set, read in [`ENDPOINT_KEYS`] order.
#[must_use]
pub(crate) fn endpoint(options: &BTreeMap<String, Secret>) -> Option<&str> {
    ENDPOINT_KEYS
        .iter()
        .find_map(|wanted| {
            options
                .iter()
                .find(|(key, _)| option_key(key).as_ref() == Some(wanted))
        })
        .map(|(_, value)| value.expose())
}

/// The endpoint option `builder`'s client calls when it reads `url`, or `None`
/// when it calls an `https://` host of its own choosing: AWS's, or one `url`
/// names. The S3-specific endpoint wins over `url`, and `url` over the generic
/// one.
///
/// # Errors
///
/// [`reads_endpoint`]'s.
fn called_endpoint(builder: &AmazonS3Builder, url: &Url) -> Result<Option<Held>, String> {
    let Some(held) = ENDPOINT_KEYS
        .into_iter()
        .find_map(|key| Some((key, builder.get_config_value(&key)?)))
    else {
        return Ok(None);
    };
    let called = held.0 == AmazonS3ConfigKey::S3Endpoint || reads_endpoint(url)?;
    Ok(called.then_some(held))
}

/// Whether a client that reads `url` calls the `endpoint` option. An
/// `https://` URL on some hosts replaces it, and an `s3://` one names a bucket
/// alone.
///
/// The client answers, so that `object_store` stays the only parser of the
/// source URL: one built from `url` and a placeholder endpoint signs a request,
/// which sends nothing, and the signed URL holds the host it would call.
///
/// # Errors
///
/// The text of `object_store`'s error, when `url` builds no client.
fn reads_endpoint(url: &Url) -> Result<bool, String> {
    const PLACEHOLDER: &str = "endpoint.invalid";
    if url.scheme() != "https" {
        return Ok(true);
    }
    let signed = offline(url)
        .with_endpoint(format!("https://{PLACEHOLDER}"))
        // With no keys the client would ask a credential service for them.
        .with_access_key_id("")
        .with_secret_access_key("")
        .build()
        .map_err(|e| e.to_string())?
        .signed_url(Method::GET, &Path::default(), Duration::from_secs(1))
        .now_or_never()
        .ok_or("signing a URL with static keys did not finish at once")?
        .map_err(|e| e.to_string())?;
    Ok(signed.host_str() == Some(PLACEHOLDER))
}

/// The builder of a client for `url` alone, with nothing read from the
/// environment. The client it builds is asked about `url` and sends no request,
/// so it reads no trust store.
pub(crate) fn offline(url: &Url) -> AmazonS3Builder {
    #[expect(
        clippy::disallowed_methods,
        reason = "asks the client about a URL and sends no request"
    )]
    AmazonS3Builder::new().with_url(url.as_str()).with_config(
        AmazonS3ConfigKey::Client(ClientConfigKey::NoSystemCertificates),
        "true",
    )
}

/// Where the client `options` build trusts a CA from. It reads the system
/// trust store unless `no_system`, and takes `root_ca_hint` unless the
/// options set an endpoint that is not `https://`, where the connector's
/// config refuses that key.
fn trust_hint(
    options: &BTreeMap<String, Secret>,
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
/// alone: the store is called over `https://`, as it is unless `endpoint`, the
/// [`called_endpoint`], says otherwise, its options leave certificate checks
/// on, and no proxy CA adds a root.
fn needs_root(builder: &AmazonS3Builder, endpoint: Option<&Held>) -> bool {
    let set = |key| {
        builder
            .get_config_value(&AmazonS3ConfigKey::Client(key))
            .is_some()
    };
    endpoint.is_none_or(|(_, url)| is_https(url))
        && !flag_set(
            builder,
            AmazonS3ConfigKey::Client(ClientConfigKey::AllowInvalidCertificates),
        )
        && !(set(ClientConfigKey::ProxyUrl) && set(ClientConfigKey::ProxyCaCertificate))
}

/// Whether `builder` holds `key` set to true, in any of the spellings
/// `object_store` reads as true.
#[must_use]
pub(crate) fn flag_set(builder: &AmazonS3Builder, key: AmazonS3ConfigKey) -> bool {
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
pub(crate) fn bucket(store: &AmazonS3) -> Option<String> {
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
pub(crate) fn layered(options: &BTreeMap<String, Secret>, user_agent: &str) -> AmazonS3Builder {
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
    options: &BTreeMap<String, Secret>,
) -> AmazonS3Builder {
    for (k, v) in options {
        if let Some(key) = option_key(k) {
            builder = builder.with_config(key, v.expose());
        }
    }
    builder
}

#[cfg(test)]
mod tests;
