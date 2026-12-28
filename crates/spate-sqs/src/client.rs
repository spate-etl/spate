//! The SDK client the feed talks through: its trust store, proxy, region,
//! credentials, timeouts and retries.

use crate::config::SqsFeedConfig;
use crate::config::{COMPONENT, ENDPOINT};
use crate::credentials::{LOAD_BOUND, SharedLoad, assume_role, profile_credentials};
use crate::queue::SdkQueue;
use crate::store::SqsStoreConfig;
use aws_config::environment::region::EnvironmentVariableRegionProvider;
use aws_config::imds::region::ImdsRegionProvider;
use aws_config::meta::region::{ProvideRegion, RegionProviderChain};
use aws_config::profile::region::ProfileFileRegionProvider;
use aws_config::provider_config::ProviderConfig;
use aws_runtime::static_stability::StaticStabilityCache;
use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::retry::{ReconnectMode, RetryConfig};
use aws_sdk_sqs::config::timeout::TimeoutConfig;
use aws_sdk_sqs::config::{BehaviorVersion, Region, SharedCredentialsProvider, SharedHttpClient};
use aws_smithy_http_client::ConnectorBuilder;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::rustls_provider::CryptoMode;
use aws_smithy_http_client::tls::{Provider, TlsContext, TrustStore};
use aws_types::service_config::ServiceConfigKey;
use spate_core::config::SectionPath;
use spate_core::error::ConnectError;
use spate_core::tls::{SystemRoots, TrustError, TrustRoots, is_https};
use std::path::PathBuf;
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The read and operation timeouts of every call but `ReceiveMessage`.
pub(crate) const READ_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

/// `ReceiveMessage` waits up to 20 s for a message before its reply starts.
const RECEIVE_READ_TIMEOUT: Duration = Duration::from_secs(25);
pub(crate) const RECEIVE_OPERATION_TIMEOUT: Duration = Duration::from_secs(60);

/// The attempts of every call but a publish, which makes one.
///
/// In `aws-smithy-runtime` 1.17.1, the wait before a retry is random, up to a
/// step that doubles from 1 s after throttling and from 50 ms after any other
/// error. An `x-amz-retry-after` header sets the wait, held between that
/// random wait and 5 s more. The retries of all SQS clients in the process
/// share one quota for each region. When the quota is spent, the SDK returns
/// the error without a retry, and the feed calls again itself.
const MAX_ATTEMPTS: u32 = 3;

/// How long the SDK's identity cache waits for one credentials load. Past
/// it the cache can sign with expired credentials, so [`SharedLoad`]'s own
/// bound has to end the load first.
const CACHE_LOAD_TIMEOUT: Duration = LOAD_BOUND.saturating_add(Duration::from_secs(5));

/// The SDK behavior version of the client and of each credentials provider
/// it loads through.
pub(crate) fn behavior_version() -> BehaviorVersion {
    BehaviorVersion::v2026_12_14()
}

/// The client over `config`'s queue through `store`, whose errors name its
/// keys under `at`. `credentials` replaces the store's profile or the AWS
/// provider chain as the base a `role_arn` is assumed from. `step`
/// names the step under way, for a caller's timeout message.
pub(crate) async fn sdk_queue(
    config: &SqsFeedConfig,
    store: &SqsStoreConfig,
    at: &SectionPath,
    credentials: Option<SharedCredentialsProvider>,
    step: &std::sync::Mutex<&'static str>,
) -> Result<SdkQueue, ConnectError> {
    sdk_queue_with(config, store, at, credentials, step, SystemRoots::load).await
}

/// [`sdk_queue`], trusting what `system` yields as the system trust store.
async fn sdk_queue_with(
    config: &SqsFeedConfig,
    store: &SqsStoreConfig,
    at: &SectionPath,
    credentials: Option<SharedCredentialsProvider>,
    step: &std::sync::Mutex<&'static str>,
    system: impl FnOnce() -> SystemRoots + Send + 'static,
) -> Result<SdkQueue, ConnectError> {
    let set = |s| {
        *step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = s
    };
    set("loading the trust roots");
    let roots = trust_roots(system, store.tls.root_ca.clone(), at).await?;
    let http = http_client(&roots)?;
    set("resolving the AWS region");
    let region = match store.region.clone() {
        Some(region) => Some(region),
        None => config.region_from_url().await,
    };
    let region = match region {
        Some(region) => Region::new(region),
        None => chain_region(&http, store.profile.as_deref(), at).await?,
    };
    // A retry after a 5xx reconnects, so it can reach another host; this
    // behavior version would otherwise keep the connection.
    let retry = RetryConfig::standard()
        .with_max_attempts(MAX_ATTEMPTS)
        .with_reconnect_mode(ReconnectMode::ReconnectOnTransientError);
    let timeout = timeouts(READ_TIMEOUT, OPERATION_TIMEOUT);
    let base = credentials.or_else(|| {
        let conf = ProviderConfig::default()
            .with_http_client(http.clone())
            .with_region(Some(region.clone()))
            .with_timeout_config(timeout.clone())
            .with_retry_config(retry.clone())
            .with_behavior_version(Some(behavior_version()));
        store
            .profile
            .as_deref()
            .map(|profile| profile_credentials(profile, &conf))
    });
    let mut loader = aws_config::defaults(behavior_version())
        .identity_cache(
            StaticStabilityCache::builder()
                .load_timeout(CACHE_LOAD_TIMEOUT)
                .build(),
        )
        .http_client(http)
        .region(region)
        .timeout_config(timeout)
        .retry_config(retry);
    if let Some(profile) = &store.profile {
        loader = loader.profile_name(profile);
    }
    if let Some(base) = base {
        loader = loader.credentials_provider(base);
    }
    set("loading the AWS configuration");
    let sdk = loader.load().await;
    let provider = match &store.role_arn {
        Some(role_arn) => Some(assume_role(store, role_arn, &sdk).await),
        None => sdk.credentials_provider(),
    };
    let mut builder = aws_sdk_sqs::config::Builder::from(&sdk);
    builder.set_credentials_provider(
        provider.map(|p| SharedCredentialsProvider::new(SharedLoad::new(p))),
    );
    if let Some(endpoint) = &store.endpoint {
        builder = builder.endpoint_url(endpoint);
    }
    check_endpoints(store, &sdk, roots, at, |name| std::env::var(name).ok())?;
    Ok(SdkQueue {
        client: Client::from_conf(builder.build()),
        queue_url: config.queue_url.clone(),
        receive_timeouts: aws_sdk_sqs::config::Builder::default()
            .timeout_config(timeouts(RECEIVE_READ_TIMEOUT, RECEIVE_OPERATION_TIMEOUT)),
        root_ca_key: store.uses_https().then_some("tls.root_ca"),
    })
}

/// The client's timeouts with `read` and `operation`.
pub(crate) fn timeouts(read: Duration, operation: Duration) -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(read)
        .operation_timeout(operation)
        .build()
}

/// The region the environment, the shared config file's `profile` (unset:
/// the default profile) or instance metadata names, looked up over `http`,
/// or the error at `at` that lists where to set one.
///
/// The SDK's default region chain builds its own HTTP client, which reads the
/// system trust store on the calling thread.
async fn chain_region(
    http: &SharedHttpClient,
    profile: Option<&str>,
    at: &SectionPath,
) -> Result<Region, ConnectError> {
    let conf = ProviderConfig::default().with_http_client(http.clone());
    let mut from_profile = ProfileFileRegionProvider::builder().configure(&conf);
    if let Some(profile) = profile {
        from_profile = from_profile.profile_name(profile);
    }
    let chain = RegionProviderChain::first_try(EnvironmentVariableRegionProvider::new())
        .or_else(from_profile.build())
        .or_else(ImdsRegionProvider::builder().configure(&conf).build());
    first_region(&chain, at).await
}

/// The region `chain` names, or the error at `at` that lists where to set
/// one.
async fn first_region(
    chain: &impl ProvideRegion,
    at: &SectionPath,
) -> Result<Region, ConnectError> {
    chain.region().await.ok_or_else(|| {
        ConnectError::from(at.invalid(
            "region",
            "no AWS region: set `region`, set AWS_REGION in the environment, or set `region` in \
             the shared config file's profile",
        ))
    })
}

/// The usable certificates `system` yields and every certificate in
/// `root_ca`, whose errors name `tls.root_ca` under `at`. Reading them
/// blocks, so it runs off the async workers.
async fn trust_roots(
    system: impl FnOnce() -> SystemRoots + Send + 'static,
    root_ca: Option<PathBuf>,
    at: &SectionPath,
) -> Result<TrustRoots, ConnectError> {
    #[expect(
        clippy::disallowed_methods,
        reason = "awaited here; the trust-store read ends on its own, and a blocking task cannot be aborted"
    )]
    let loaded =
        tokio::task::spawn_blocking(move || TrustRoots::load(system(), root_ca.as_deref()))
            .await
            .map_err(|e| {
                ConnectError::unavailable(COMPONENT, "loading the trust roots").with_source(e)
            })?;
    loaded.map_err(|e| root_ca_error(at, &e))
}

/// `Ok` when `roots` holds a certificate or the feed does not call SQS over
/// TLS, and otherwise the error at `at` that names the fixes.
fn require_roots(roots: TrustRoots, https: bool, at: &SectionPath) -> Result<(), ConnectError> {
    if https {
        roots.require_any().map_err(|e| root_ca_error(at, &e))?;
    }
    Ok(())
}

fn root_ca_error(at: &SectionPath, e: &TrustError) -> ConnectError {
    at.invalid("tls.root_ca", e.to_string()).into()
}

/// Checks the endpoints the client calls, and that `roots` holds a
/// certificate when one of them is called over TLS. `var` reads an
/// environment variable.
///
/// With `role_arn` set, STS is called at the endpoint `sdk` names for it, or
/// at AWS's over TLS. An `http://` STS endpoint logs the cleartext warning at
/// the store's `role_arn`, once every check has passed.
///
/// # Errors
///
/// A config error at the store `at` when an endpoint `sdk` names fails
/// [`ENDPOINT`], or at its `tls.root_ca` when a call over TLS has no root.
fn check_endpoints(
    store: &SqsStoreConfig,
    sdk: &aws_config::SdkConfig,
    roots: TrustRoots,
    at: &SectionPath,
    var: impl Fn(&str) -> Option<String>,
) -> Result<(), ConnectError> {
    let sqs = endpoint_called(store, sdk, at, &var)?;
    let sts = match &store.role_arn {
        Some(_) => Some(sdk_endpoint(sdk, "STS", store, at, &var)?),
        None => None,
    };
    let https = sqs.as_deref().is_none_or(is_https)
        || sts
            .as_ref()
            .is_some_and(|sts| sts.as_ref().is_none_or(|(endpoint, _)| is_https(endpoint)));
    require_roots(roots, https, at)?;
    if let Some(Some((endpoint, source))) = &sts
        && !is_https(endpoint)
    {
        at.warn_cleartext_credential("role_arn", source.sts_cleartext());
    }
    Ok(())
}

/// The endpoint the client calls in place of the region's: the store's
/// `endpoint`, then the one `sdk` names for SQS.
///
/// # Errors
///
/// A config error at the store `at` when the endpoint `sdk` names fails
/// [`ENDPOINT`], the rule the store's own `endpoint` met at load.
fn endpoint_called(
    store: &SqsStoreConfig,
    sdk: &aws_config::SdkConfig,
    at: &SectionPath,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<String>, ConnectError> {
    if let Some(endpoint) = &store.endpoint {
        return Ok(Some(endpoint.clone()));
    }
    Ok(sdk_endpoint(sdk, "SQS", store, at, var)?.map(|(endpoint, _)| endpoint))
}

/// The endpoint `sdk` names for `service`, with where it came from, once it
/// meets [`ENDPOINT`].
///
/// # Errors
///
/// A config error at the store `at` that names the endpoint's source and
/// quotes no part of it but a refused scheme.
fn sdk_endpoint(
    sdk: &aws_config::SdkConfig,
    service: &str,
    store: &SqsStoreConfig,
    at: &SectionPath,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Option<(String, EndpointSource)>, ConnectError> {
    let Some(endpoint) = configured_endpoint(sdk, service) else {
        return Ok(None);
    };
    let source = endpoint_source(service, &endpoint, var);
    ENDPOINT.check(&endpoint).map_err(|e| {
        let sets = source.sets(service, store.profile.as_deref());
        at.error(format!("the {service} endpoint {sets} {e}"))
    })?;
    Ok(Some((endpoint, source)))
}

/// Where an endpoint the SDK configuration names came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EndpointSource {
    /// `AWS_ENDPOINT_URL_<SERVICE>`.
    ServiceVar,
    /// `AWS_ENDPOINT_URL`.
    SharedVar,
    /// The shared config or credentials file: the profile's `services`
    /// section or its `endpoint_url`. The SDK does not say which.
    Files,
}

impl EndpointSource {
    /// Who sets the endpoint, for an error: the variable, or the shared
    /// config files and the store's `profile` when it names one.
    fn sets(self, service: &str, profile: Option<&str>) -> String {
        match (self, profile) {
            (Self::ServiceVar, _) => format!("AWS_ENDPOINT_URL_{service} sets"),
            (Self::SharedVar, _) => "AWS_ENDPOINT_URL sets".to_owned(),
            (Self::Files, None) => "the shared config files set".to_owned(),
            (Self::Files, Some(profile)) => {
                format!("the shared config files set for profile `{profile}`")
            }
        }
    }

    /// The reason the cleartext warning gives for an `http://` STS endpoint
    /// from here.
    fn sts_cleartext(self) -> &'static str {
        match self {
            Self::ServiceVar => "the STS endpoint AWS_ENDPOINT_URL_STS sets uses http://",
            Self::SharedVar => "the STS endpoint AWS_ENDPOINT_URL sets uses http://",
            Self::Files => "the STS endpoint the shared config files set uses http://",
        }
    }
}

/// Where `value`, the endpoint the SDK read for `service`, came from. `var`
/// reads an environment variable.
///
/// The SDK reads `AWS_ENDPOINT_URL_<SERVICE>`, then `AWS_ENDPOINT_URL`, then
/// the shared config files, and keeps no record of which one answered. Both
/// variables come before the files, so the first that holds `value` is the
/// source, and with neither the files are.
fn endpoint_source(
    service: &str,
    value: &str,
    var: impl Fn(&str) -> Option<String>,
) -> EndpointSource {
    if var(&format!("AWS_ENDPOINT_URL_{service}")).as_deref() == Some(value) {
        EndpointSource::ServiceVar
    } else if var("AWS_ENDPOINT_URL").as_deref() == Some(value) {
        EndpointSource::SharedVar
    } else {
        EndpointSource::Files
    }
}

/// The endpoint `sdk` names for the service `service_id`, read as that
/// service's client config reads it: `AWS_ENDPOINT_URL_<SERVICE>`, then
/// `AWS_ENDPOINT_URL`, then the shared config file's service and shared
/// `endpoint_url`.
fn configured_endpoint(sdk: &aws_config::SdkConfig, service_id: &str) -> Option<String> {
    let key = ServiceConfigKey::builder()
        .service_id(service_id)
        .env("AWS_ENDPOINT_URL")
        .profile("endpoint_url")
        .build()
        .expect("every field is set");
    sdk.service_config()
        .and_then(|conf| conf.load_config(key))
        .or_else(|| sdk.endpoint_url().map(str::to_owned))
}

/// An HTTPS client that verifies servers against `roots`, and goes through
/// the proxies the standard environment variables name.
///
/// `roots` may be empty: a call over TLS then fails at the handshake. The SDK
/// panics on a certificate it cannot parse, and [`TrustRoots`] holds only
/// those rustls accepts.
pub(crate) fn http_client(roots: &TrustRoots) -> Result<SharedHttpClient, ConnectError> {
    let tls = TlsContext::builder()
        .with_trust_store(TrustStore::empty().with_pem_certificate(roots.to_pem()))
        .build()
        .map_err(|e| {
            ConnectError::refused(COMPONENT, "building the SQS TLS context").with_source(e)
        })?;
    // The connector the SDK's default client builds, with this trust store.
    Ok(
        aws_smithy_http_client::Builder::new().build_with_connector_fn(
            move |settings, components| {
                let mut connector = ConnectorBuilder::default()
                    .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
                    .tls_context(tls.clone())
                    .proxy_config(ProxyConfig::from_env());
                connector.set_connector_settings(settings.cloned());
                if let Some(components) = components {
                    connector.set_sleep_impl(components.sleep_impl());
                }
                connector.build()
            },
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_types::service_config::LoadServiceConfig;
    use spate_core::config::ConfigError;
    use spate_core::tls::CertificateDer;
    use spate_test_support::{TestCa, pem};

    /// The position of the `sqs` store named `q`, as a placed store's errors
    /// name it.
    fn store_at() -> SectionPath {
        let cfg = spate_core::config::PipelineConfig::from_str(
            "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n\
             stores: { q: { sqs: {} } }\n",
        )
        .expect("loads");
        cfg.stores.expect("declared")["q"].path()
    }

    /// The config error loading `system` and `root_ca` for an `https://`
    /// feed fails with, as its context and message.
    async fn refusal(
        system: Vec<CertificateDer<'static>>,
        root_ca: Option<PathBuf>,
    ) -> (String, String) {
        let at = store_at();
        let loaded = trust_roots(move || SystemRoots::from_certs(system), root_ca, &at).await;
        match loaded.and_then(|roots| require_roots(roots, true, &at)) {
            Err(e) => match e.config_error() {
                Some(ConfigError::Component { context, message }) => {
                    (context.clone(), message.clone())
                }
                _ => panic!("expected a config error, got {e}"),
            },
            Ok(()) => panic!("expected a config error, got roots"),
        }
    }

    /// An `https://` feed with no usable system root and no `root_ca` fails
    /// at the store's `tls.root_ca`, with the fixes named.
    #[tokio::test]
    async fn an_https_feed_with_no_trust_root_fails_at_root_ca() {
        let unparsable = CertificateDer::from(vec![0u8; 8]);
        for (system, problem) in [
            (Vec::new(), "the system trust store has no certificates"),
            (
                vec![unparsable],
                "none of the 1 certificates in the system trust store parsed",
            ),
        ] {
            assert_eq!(
                refusal(system, None).await,
                (
                    "stores.q.sqs.tls.root_ca".to_owned(),
                    format!(
                        "{problem}; install a CA bundle, point SSL_CERT_FILE at one, or set \
                         this key to the issuing CA"
                    )
                )
            );
        }
    }

    /// A feed whose endpoint is not `https://` needs no root, so it builds
    /// its client on an image with no CA bundle.
    #[tokio::test]
    async fn a_feed_off_tls_needs_no_root() {
        let at = store_at();
        let roots = trust_roots(|| SystemRoots::from_certs(Vec::new()), None, &at)
            .await
            .unwrap();
        http_client(&roots).expect("an empty trust store builds");
        require_roots(roots, false, &at).expect("no TLS endpoint, no root needed");
    }

    /// The client trusts the usable system certificates, then `root_ca`'s,
    /// and leaves out a system certificate rustls refuses, on which the SDK
    /// would panic.
    #[tokio::test]
    async fn the_client_takes_only_usable_certificates() {
        let (system, extra) = (TestCa::new("system").der(), TestCa::new("extra"));
        let dir = tempfile::tempdir().unwrap();
        let unparsable = CertificateDer::from(vec![0u8; 8]);
        let store = vec![unparsable, system.clone()];
        let roots = trust_roots(
            move || SystemRoots::from_certs(store),
            Some(extra.write(dir.path())),
            &store_at(),
        )
        .await
        .unwrap();
        assert_eq!(
            roots.to_pem(),
            pem("CERTIFICATE", &system) + &pem("CERTIFICATE", &extra.der())
        );
        http_client(&roots).expect("only usable certificates reach the SDK");
    }

    /// `root_ca` alone satisfies an `https://` feed on an empty system store.
    #[tokio::test]
    async fn root_ca_satisfies_an_https_feed_on_an_empty_store() {
        let ca = TestCa::new("private");
        let dir = tempfile::tempdir().unwrap();
        let roots = trust_roots(
            || SystemRoots::from_certs(Vec::new()),
            Some(ca.write(dir.path())),
            &store_at(),
        )
        .await
        .unwrap();
        assert_eq!(roots.to_pem(), pem("CERTIFICATE", &ca.der()));
        require_roots(roots, true, &store_at()).expect("root_ca is a root");
    }

    /// A `root_ca` that is missing, holds no certificate or holds a malformed
    /// one fails at the store's `tls.root_ca` with its path, and does not reach the SDK,
    /// which panics on a certificate it cannot parse.
    #[tokio::test]
    async fn an_unusable_root_ca_fails_at_its_key() {
        let system = TestCa::new("system");
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "").unwrap();
        let malformed = dir.path().join("malformed.pem");
        std::fs::write(&malformed, pem("CERTIFICATE", &[0u8; 8])).unwrap();
        for path in [dir.path().join("missing.pem"), empty, malformed] {
            let (context, message) = refusal(vec![system.der()], Some(path.clone())).await;
            assert_eq!(context, "stores.q.sqs.tls.root_ca");
            assert!(
                message.starts_with(&format!("`{}`: ", path.display())),
                "{message}"
            );
        }
    }

    /// The check for a usable root reads the endpoint the feed calls: an
    /// `http://` `endpoint` connects on an empty store, and the region's
    /// endpoint, which is `https://`, fails at the store's `tls.root_ca`.
    #[tokio::test]
    async fn the_root_check_follows_the_endpoint_called() {
        let connect = |endpoint: Option<&str>| {
            let config =
                SqsFeedConfig::new("https://sqs.eu-west-2.amazonaws.com/000000000000/jobs");
            let mut store = SqsStoreConfig::new();
            store.region = Some("eu-west-2".to_owned());
            store.endpoint = endpoint.map(str::to_owned);
            async move {
                let step = std::sync::Mutex::new("starting");
                let credentials =
                    aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
                sdk_queue_with(
                    &config,
                    &store,
                    &store_at(),
                    Some(SharedCredentialsProvider::new(credentials)),
                    &step,
                    || SystemRoots::from_certs(Vec::new()),
                )
                .await
                .map(|queue| queue.root_ca_key)
            }
        };
        assert_eq!(connect(Some("http://127.0.0.1:1")).await.unwrap(), None);
        let err = connect(None).await.expect_err("expected a config error");
        let Some(ConfigError::Component { context, .. }) = err.config_error() else {
            panic!("expected a config error, got {err}");
        };
        assert_eq!(context, "stores.q.sqs.tls.root_ca");
    }

    /// Service config that answers only the endpoint key of the service
    /// `.0`, with `.1`.
    #[derive(Debug)]
    struct ServiceEndpoint(&'static str, Option<&'static str>);

    impl LoadServiceConfig for ServiceEndpoint {
        fn load_config(&self, key: ServiceConfigKey<'_>) -> Option<String> {
            let asked = (key.service_id(), key.env(), key.profile())
                == (self.0, "AWS_ENDPOINT_URL", "endpoint_url");
            self.1.filter(|_| asked).map(str::to_owned)
        }
    }

    /// No environment variable is set.
    fn unset(_: &str) -> Option<String> {
        None
    }

    /// Pins the order the endpoint is read in: the store's `endpoint`, then the SDK
    /// configuration's SQS one, then its shared one.
    #[test]
    fn the_endpoint_called_is_read_in_order() {
        let called = |own: Option<&str>, sqs, shared: Option<&str>| {
            let mut store = SqsStoreConfig::new();
            store.endpoint = own.map(str::to_owned);
            let mut builder =
                aws_config::SdkConfig::builder().service_config(ServiceEndpoint("SQS", sqs));
            builder.set_endpoint_url(shared.map(str::to_owned));
            endpoint_called(&store, &builder.build(), &store_at(), unset)
                .expect("every endpoint is a URL")
        };
        assert_eq!(called(None, None, None), None);
        assert_eq!(
            called(None, None, Some("http://shared")).as_deref(),
            Some("http://shared")
        );
        assert_eq!(
            called(None, Some("http://sqs"), Some("https://shared")).as_deref(),
            Some("http://sqs")
        );
        assert_eq!(
            called(
                Some("https://own"),
                Some("http://sqs"),
                Some("http://shared")
            )
            .as_deref(),
            Some("https://own")
        );
    }

    /// The refusal of an endpoint the SDK configuration sets, as its context
    /// and its full text.
    fn sdk_endpoint_refusal(sqs: Option<&'static str>, shared: Option<&str>) -> (String, String) {
        let mut builder =
            aws_config::SdkConfig::builder().service_config(ServiceEndpoint("SQS", sqs));
        builder.set_endpoint_url(shared.map(str::to_owned));
        let err = endpoint_called(&SqsStoreConfig::new(), &builder.build(), &store_at(), unset)
            .expect_err("expected the endpoint refused");
        let Some(ConfigError::Component { context, message }) = err.config_error() else {
            panic!("expected a config error, got {err}");
        };
        (context.clone(), message.clone())
    }

    /// An endpoint the environment or the shared config file sets meets the
    /// rule the store's `endpoint` meets, at the store and without its value.
    /// The store's own `endpoint` replaces it, so a bad one is not checked.
    #[test]
    fn an_endpoint_the_sdk_config_sets_meets_the_endpoint_rule() {
        const SET_BY: &str = "the SQS endpoint the shared config files set";
        assert_eq!(
            sdk_endpoint_refusal(Some("http://elasticmq:9324/?token=hunter2"), None),
            (
                "stores.q.sqs".to_owned(),
                format!(
                    "{SET_BY} carries a query; credentials come from the store's identity keys or the \
                     AWS SDK's default provider chain"
                )
            )
        );
        assert_eq!(
            sdk_endpoint_refusal(None, Some("http://u:hunter2@elasticmq:9324")),
            (
                "stores.q.sqs".to_owned(),
                format!(
                    "{SET_BY} carries userinfo; credentials come from the store's identity keys or the \
                     AWS SDK's default provider chain"
                )
            )
        );
        assert_eq!(
            sdk_endpoint_refusal(Some("http://elasticmq:9324/#hunter2"), None),
            (
                "stores.q.sqs".to_owned(),
                format!("{SET_BY} carries a fragment; write a `#` in the path as `%23`")
            )
        );
        assert_eq!(
            sdk_endpoint_refusal(Some(""), None),
            (
                "stores.q.sqs".to_owned(),
                format!("{SET_BY} is not a URL: relative URL without a base")
            )
        );
        let mut store = SqsStoreConfig::new();
        store.endpoint = Some("http://own:9324".to_owned());
        let sdk = aws_config::SdkConfig::builder()
            .service_config(ServiceEndpoint(
                "SQS",
                Some("http://elasticmq:9324/?token=hunter2"),
            ))
            .build();
        assert_eq!(
            endpoint_called(&store, &sdk, &store_at(), unset)
                .expect("the store's endpoint replaces the SDK's")
                .as_deref(),
            Some("http://own:9324")
        );
    }

    /// The value `vars` holds for the variable `name`.
    fn lookup(vars: &[(&str, &str)], name: &str) -> Option<String> {
        vars.iter()
            .find(|(held, _)| *held == name)
            .map(|(_, value)| (*value).to_owned())
    }

    /// Pins how an endpoint's source is named: the first variable in the
    /// SDK's order that holds its value, and the shared config files when
    /// neither does.
    #[test]
    fn an_endpoint_is_named_by_the_variable_that_holds_it() {
        let source =
            |vars: &[(&str, &str)]| endpoint_source("STS", "http://sts", |name| lookup(vars, name));
        assert_eq!(
            source(&[("AWS_ENDPOINT_URL_STS", "http://sts")]),
            EndpointSource::ServiceVar
        );
        assert_eq!(
            source(&[
                ("AWS_ENDPOINT_URL_STS", "http://sts"),
                ("AWS_ENDPOINT_URL", "http://sts")
            ]),
            EndpointSource::ServiceVar
        );
        assert_eq!(
            source(&[
                ("AWS_ENDPOINT_URL_STS", "http://other"),
                ("AWS_ENDPOINT_URL", "http://sts")
            ]),
            EndpointSource::SharedVar
        );
        assert_eq!(
            source(&[
                ("AWS_ENDPOINT_URL_STS", "http://other"),
                ("AWS_ENDPOINT_URL", "http://elsewhere")
            ]),
            EndpointSource::Files
        );
        assert_eq!(
            source(&[("AWS_ENDPOINT_URL_SQS", "http://sts")]),
            EndpointSource::Files
        );
    }

    const ROLE: &str = "arn:aws:iam::111122223333:role/reader";

    const HINT: &str = "credentials come from the store's identity keys or the AWS SDK's \
                        default provider chain";

    /// A store over `endpoint` that assumes [`ROLE`].
    fn role_store(endpoint: &str) -> SqsStoreConfig {
        let mut store = SqsStoreConfig::new();
        store.endpoint = Some(endpoint.to_owned());
        store.role_arn = Some(ROLE.to_owned());
        store
    }

    /// The endpoint check of `store` when the SDK configuration names `sts`
    /// for STS, the environment holds `vars` and the system trust store
    /// `system`: the refusal as its context and message, and the lines
    /// logged at WARN.
    fn sts_check(
        store: &SqsStoreConfig,
        sts: Option<&'static str>,
        vars: &[(&str, &str)],
        system: Vec<CertificateDer<'static>>,
    ) -> (Result<(), (String, String)>, Vec<String>) {
        let sdk = aws_config::SdkConfig::builder()
            .service_config(ServiceEndpoint("STS", sts))
            .build();
        let roots = TrustRoots::load(SystemRoots::from_certs(system), None).unwrap();
        let mut result = Ok(());
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            result = check_endpoints(store, &sdk, roots, &store_at(), |name| lookup(vars, name))
                .map_err(|e| match e.config_error() {
                    Some(ConfigError::Component { context, message }) => {
                        (context.clone(), message.clone())
                    }
                    _ => panic!("expected a config error, got {e}"),
                });
        });
        (result, lines)
    }

    /// With `role_arn` set, the STS endpoint the SDK configuration names
    /// meets the endpoint rule at the store. The refusal names its source
    /// and the store's profile, and quotes none of it but a refused scheme.
    /// Without `role_arn`, it is not read.
    #[test]
    fn the_sts_endpoint_of_a_role_meets_the_endpoint_rule() {
        let refused = |store: &SqsStoreConfig, sts, vars: &[(&str, &str)]| {
            let (result, lines) = sts_check(store, Some(sts), vars, Vec::new());
            assert!(lines.is_empty(), "{lines:?}");
            let (context, message) = result.expect_err("expected the STS endpoint refused");
            assert_eq!(context, "stores.q.sqs");
            message
        };
        let store = role_store("http://elasticmq:9324");
        let files = "the STS endpoint the shared config files set";
        assert_eq!(
            refused(&store, "http://sts:1/?token=hunter2", &[]),
            format!("{files} carries a query; {HINT}")
        );
        assert_eq!(
            refused(&store, "http://u:hunter2@sts:1", &[]),
            format!("{files} carries userinfo; {HINT}")
        );
        assert_eq!(
            refused(&store, "http://sts:1/#hunter2", &[]),
            format!("{files} carries a fragment; write a `#` in the path as `%23`")
        );
        assert_eq!(
            refused(&store, "", &[]),
            format!("{files} is not a URL: relative URL without a base")
        );
        assert_eq!(
            refused(&store, "ftp://sts/hunter2", &[]),
            format!("{files} must be a URL with scheme http or https; found ftp")
        );
        assert_eq!(
            refused(
                &store,
                "http://sts:1/?token=hunter2",
                &[("AWS_ENDPOINT_URL", "http://sts:1/?token=hunter2")]
            ),
            format!("the STS endpoint AWS_ENDPOINT_URL sets carries a query; {HINT}")
        );
        let mut profiled = role_store("http://elasticmq:9324");
        profiled.profile = Some("ops".to_owned());
        assert_eq!(
            refused(&profiled, "http://sts:1/?token=hunter2", &[]),
            format!(
                "the STS endpoint the shared config files set for profile `ops` carries a query; \
                 {HINT}"
            )
        );
        let mut roleless = role_store("http://elasticmq:9324");
        roleless.role_arn = None;
        let (result, lines) = sts_check(
            &roleless,
            Some("http://sts:1/?token=hunter2"),
            &[],
            Vec::new(),
        );
        assert_eq!(result, Ok(()));
        assert!(lines.is_empty(), "{lines:?}");
    }

    /// With `role_arn` set, an `http://` STS endpoint logs one cleartext
    /// warning at the store's `role_arn` naming its source, and only once
    /// the root check has passed. An `https://` one, or none, logs nothing.
    #[test]
    fn an_http_sts_endpoint_logs_the_cleartext_warning() {
        let warned = |store: &SqsStoreConfig, vars: &[(&str, &str)], reason: &str| {
            let (result, lines) = sts_check(store, Some("http://sts:1/"), vars, Vec::new());
            assert_eq!(result, Ok(()));
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(lines[0].contains("WARN"), "{lines:?}");
            assert!(
                lines[0].contains(&format!(
                    "stores.q.sqs.role_arn: {reason}; the credential is sent without TLS"
                )),
                "{lines:?}"
            );
        };
        let store = role_store("http://elasticmq:9324");
        warned(
            &store,
            &[],
            "the STS endpoint the shared config files set uses http://",
        );
        warned(
            &store,
            &[("AWS_ENDPOINT_URL", "http://sts:1/")],
            "the STS endpoint AWS_ENDPOINT_URL sets uses http://",
        );
        let system = vec![TestCa::new("system").der()];
        for sts in [Some("https://sts"), None] {
            let (result, lines) = sts_check(&store, sts, &[], system.clone());
            assert_eq!(result, Ok(()));
            assert!(lines.is_empty(), "{lines:?}");
        }
        // With no STS endpoint configured, STS is AWS's over TLS, so a role
        // needs a root even beside an `http://` SQS endpoint.
        let (result, lines) = sts_check(&store, None, &[], Vec::new());
        let (context, _) = result.expect_err("expected no root");
        assert_eq!(context, "stores.q.sqs.tls.root_ca");
        assert!(lines.is_empty(), "{lines:?}");
        // SQS over TLS with no root: the check fails, and no warning is
        // logged for a connect that does not happen.
        let (result, lines) = sts_check(
            &role_store("https://elasticmq:9324"),
            Some("http://sts:1/"),
            &[],
            Vec::new(),
        );
        let (context, _) = result.expect_err("expected no root");
        assert_eq!(context, "stores.q.sqs.tls.root_ca");
        assert!(lines.is_empty(), "{lines:?}");
    }

    /// Connecting reads the endpoint from the real environment and refuses
    /// one carrying a query. Runs in a child process, which sets the
    /// environment, with empty shared config files so no profile applies.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connecting_refuses_an_endpoint_the_environment_sets() {
        const NAME: &str = "client::tests::connecting_refuses_an_endpoint_the_environment_sets";
        const ENDPOINT_ENV: &str = "http://127.0.0.1:1/?token=hunter2";
        if std::env::var("AWS_ENDPOINT_URL_SQS").as_deref() != Ok(ENDPOINT_ENV) {
            let empty = tempfile::NamedTempFile::new().unwrap();
            tokio::task::block_in_place(|| {
                spate_test_support::run_in_child(NAME, |child| {
                    child
                        .env_remove("AWS_ENDPOINT_URL")
                        .env_remove("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS")
                        .env_remove("AWS_PROFILE")
                        .env("AWS_ENDPOINT_URL_SQS", ENDPOINT_ENV)
                        .env("AWS_CONFIG_FILE", empty.path())
                        .env("AWS_SHARED_CREDENTIALS_FILE", empty.path())
                });
            });
            return;
        }
        let config = SqsFeedConfig::new("https://sqs.eu-west-2.amazonaws.com/000000000000/jobs");
        let mut store = SqsStoreConfig::new();
        store.region = Some("eu-west-2".to_owned());
        let step = std::sync::Mutex::new("starting");
        let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
        let Err(err) = sdk_queue_with(
            &config,
            &store,
            &store_at(),
            Some(SharedCredentialsProvider::new(credentials)),
            &step,
            || SystemRoots::from_certs(Vec::new()),
        )
        .await
        else {
            panic!("expected the endpoint refused");
        };
        let Some(ConfigError::Component { context, message }) = err.config_error() else {
            panic!("expected a config error, got {err}");
        };
        assert_eq!(context, "stores.q.sqs");
        assert_eq!(
            message,
            "the SQS endpoint AWS_ENDPOINT_URL_SQS sets carries a query; credentials come from \
             the store's identity keys or the AWS SDK's default provider chain"
        );
    }

    /// Pins the missing-region error: its context, the position it is given,
    /// and a message naming the three places an operator sets a region.
    #[tokio::test]
    async fn a_missing_region_names_each_way_to_give_one() {
        let err = first_region(&None::<Region>, &store_at())
            .await
            .expect_err("expected a config error");
        let Some(ConfigError::Component { context, message }) = err.config_error() else {
            panic!("expected a config error, got {err}");
        };
        assert_eq!(context, "stores.q.sqs.region");
        assert_eq!(
            message,
            "no AWS region: set `region`, set AWS_REGION in the environment, or set `region` in \
             the shared config file's profile"
        );
        let region = first_region(&Some(Region::new("eu-west-2")), &store_at())
            .await
            .unwrap();
        assert_eq!(region.as_ref(), "eu-west-2");
    }

    /// Pins that a client whose store, queue URL and region chain name no
    /// region fails at the store's `region`. It runs in a child process with
    /// no region in its environment, no shared config or credentials file,
    /// and instance metadata off, so the chain finds nothing and makes no
    /// call.
    #[test]
    fn a_missing_region_names_the_stores_key() {
        const NAME: &str = "client::tests::a_missing_region_names_the_stores_key";
        const CHILD: &str = "SPATE_SQS_TEST_NO_REGION";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let missing = dir.path().join("missing");
            spate_test_support::run_in_child(NAME, |child| {
                child
                    .env(CHILD, "1")
                    .env_remove("AWS_REGION")
                    .env_remove("AWS_DEFAULT_REGION")
                    .env_remove("AWS_PROFILE")
                    .env("AWS_CONFIG_FILE", &missing)
                    .env("AWS_SHARED_CREDENTIALS_FILE", &missing)
                    .env("AWS_EC2_METADATA_DISABLED", "true")
            });
            return;
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = SqsFeedConfig::new("http://127.0.0.1:1/000000000000/jobs");
        let mut store = SqsStoreConfig::new();
        store.endpoint = Some("http://127.0.0.1:1".to_owned());
        let step = std::sync::Mutex::new("starting");
        let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
        let err = rt
            .block_on(sdk_queue_with(
                &config,
                &store,
                &store_at(),
                Some(SharedCredentialsProvider::new(credentials)),
                &step,
                || SystemRoots::from_certs(Vec::new()),
            ))
            .expect_err("expected a config error");
        let Some(ConfigError::Component { context, .. }) = err.config_error() else {
            panic!("expected a config error, got {err}");
        };
        assert_eq!(context, "stores.q.sqs.region");
    }

    /// Writes `body` as a shared config file in `dir`.
    fn config_file(dir: &std::path::Path, body: &str) -> PathBuf {
        let path = dir.join("config");
        std::fs::write(&path, body).unwrap();
        path
    }

    /// Builds the client for `store` over the queue `queue_url`, trusting no
    /// system root, and reads the queue's attributes once. The error is the
    /// whole chain's text.
    fn read_attributes(queue_url: &str, store: &SqsStoreConfig) -> Result<(), String> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let config = SqsFeedConfig::new(queue_url);
            let step = std::sync::Mutex::new("starting");
            let queue = sdk_queue_with(&config, store, &store_at(), None, &step, || {
                SystemRoots::from_certs(Vec::new())
            })
            .await
            .map_err(|e| spate_core::error::chain(&e))?;
            queue
                .client
                .get_queue_attributes()
                .queue_url(queue_url)
                .send()
                .await
                .map(drop)
                .map_err(|e| spate_core::error::chain(&e))
        })
    }

    /// The requests `seen` holds.
    fn taken(seen: &crate::test_stub::Seen) -> Vec<crate::test_stub::Received> {
        seen.lock().unwrap().clone()
    }

    const PROFILES: &str = "[profile named]\naws_access_key_id = AKIDPROFILE\n\
                            aws_secret_access_key = profilesecret\n\
                            [profile keyless]\nregion = eu-west-2\n";

    /// Pins that `profile` is the only credentials source: a request is
    /// signed with the profile's key over the environment's, and a profile
    /// that is missing or holds no keys fails the call naming it, with no
    /// other source tried.
    #[test]
    fn a_named_profile_is_the_only_credentials_source() {
        const NAME: &str = "client::tests::a_named_profile_is_the_only_credentials_source";
        const CHILD: &str = "SPATE_SQS_TEST_PROFILE_ONLY";
        if let Some(addr) = std::env::var_os(CHILD) {
            let addr = addr.into_string().unwrap();
            let mut store = SqsStoreConfig::new();
            store.region = Some("eu-west-2".to_owned());
            store.endpoint = Some(format!("http://{addr}"));
            let url = format!("http://{addr}/000000000000/jobs");
            store.profile = Some("named".to_owned());
            read_attributes(&url, &store).expect("the profile's keys sign the call");
            for (profile, names) in [
                ("missing", "profile `missing` was not defined"),
                ("keyless", "the AWS profile `keyless` holds no credentials"),
            ] {
                store.profile = Some(profile.to_owned());
                let err = read_attributes(&url, &store).expect_err(profile);
                assert!(err.contains(names), "{profile}: {err}");
            }
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let config = config_file(dir.path(), PROFILES);
        let (addr, seen) = crate::test_stub::aws_server(false);
        spate_test_support::run_in_child(NAME, |child| {
            crate::test_stub::aws_child(child, &config).env(CHILD, addr.to_string())
        });
        let seen = taken(&seen);
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(
            seen[0].credential().starts_with("AKIDPROFILE/"),
            "{}",
            seen[0].head
        );
    }

    /// Pins that the profile's `region` and `endpoint_url` apply when the
    /// store and the environment name neither: the call reaches the
    /// profile's endpoint, signed for its region.
    #[test]
    fn a_profile_names_the_region_and_endpoint() {
        const NAME: &str = "client::tests::a_profile_names_the_region_and_endpoint";
        const CHILD: &str = "SPATE_SQS_TEST_PROFILE_SETTINGS";
        if std::env::var_os(CHILD).is_some() {
            let mut store = SqsStoreConfig::new();
            store.profile = Some("named".to_owned());
            read_attributes("http://queue.test/000000000000/jobs", &store)
                .expect("the profile's endpoint answers");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (addr, seen) = crate::test_stub::aws_server(false);
        let config = config_file(
            dir.path(),
            &format!(
                "{PROFILES}[profile named]\nregion = ap-southeast-2\nendpoint_url = http://{addr}\n"
            ),
        );
        spate_test_support::run_in_child(NAME, |child| {
            crate::test_stub::aws_child(child, &config).env(CHILD, "1")
        });
        let seen = taken(&seen);
        assert_eq!(seen.len(), 1, "{seen:?}");
        let credential = seen[0].credential();
        assert!(credential.starts_with("AKIDPROFILE/"), "{credential}");
        assert!(
            credential.ends_with("/ap-southeast-2/sqs/aws4_request"),
            "{credential}"
        );
    }

    /// Pins that `role_arn` is assumed through STS with `external_id` and
    /// `role_session_name`, from the environment's keys or, with `profile`,
    /// the profile's alone, and that the queue is called as the role.
    #[test]
    fn a_role_is_assumed_with_its_parameters() {
        const NAME: &str = "client::tests::a_role_is_assumed_with_its_parameters";
        const CHILD: &str = "SPATE_SQS_TEST_ROLE";
        if let Some(addr) = std::env::var_os(CHILD) {
            let addr = addr.into_string().unwrap();
            let mut store = SqsStoreConfig::new();
            store.region = Some("eu-west-2".to_owned());
            store.endpoint = Some(format!("http://{addr}"));
            store.role_arn = Some("arn:aws:iam::111122223333:role/reader".to_owned());
            store.external_id = Some("spate-prod".into());
            store.role_session_name = Some("spate-feed".to_owned());
            let url = format!("http://{addr}/000000000000/jobs");
            read_attributes(&url, &store).expect("the role signs the call");
            store.external_id = None;
            store.role_session_name = None;
            store.profile = Some("named".to_owned());
            read_attributes(&url, &store).expect("the role signs the call");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let config = config_file(dir.path(), PROFILES);
        let (addr, seen) = crate::test_stub::aws_server(false);
        spate_test_support::run_in_child(NAME, |child| {
            crate::test_stub::aws_child(child, &config)
                .env("AWS_ENDPOINT_URL", format!("http://{addr}"))
                .env(CHILD, addr.to_string())
        });
        let seen = taken(&seen);
        let [env_sts, env_sqs, profile_sts, profile_sqs] = seen.as_slice() else {
            panic!("expected two STS and two SQS requests, got {seen:?}");
        };
        for (sts, base) in [(env_sts, "AKIDENV/"), (profile_sts, "AKIDPROFILE/")] {
            assert!(sts.is_assume_role(), "{sts:?}");
            let credential = sts.credential();
            assert!(credential.starts_with(base), "{credential}");
            assert!(
                credential.ends_with("/eu-west-2/sts/aws4_request"),
                "{credential}"
            );
            assert!(
                sts.body
                    .contains("RoleArn=arn%3Aaws%3Aiam%3A%3A111122223333%3Arole%2Freader"),
                "{}",
                sts.body
            );
        }
        assert!(
            env_sts.body.contains("ExternalId=spate-prod"),
            "{}",
            env_sts.body
        );
        assert!(
            env_sts.body.contains("RoleSessionName=spate-feed"),
            "{}",
            env_sts.body
        );
        assert!(
            !profile_sts.body.contains("ExternalId"),
            "{}",
            profile_sts.body
        );
        assert!(
            profile_sts
                .body
                .contains("RoleSessionName=assume-role-provider-"),
            "{}",
            profile_sts.body
        );
        for sqs in [env_sqs, profile_sqs] {
            assert!(!sqs.is_assume_role(), "{sqs:?}");
            assert!(
                sqs.credential()
                    .starts_with(&format!("{}/", crate::test_stub::ROLE_KEY)),
                "{}",
                sqs.head
            );
            assert!(
                sqs.head.contains(crate::test_stub::ROLE_TOKEN),
                "{}",
                sqs.head
            );
        }
    }

    /// Pins that STS is called through the feed's HTTP client and trust
    /// roots: with `tls.root_ca` beside an `http://` endpoint and no system
    /// root, the role is assumed from an STS endpoint that CA signed.
    #[test]
    fn sts_trusts_the_stores_root_ca() {
        const NAME: &str = "client::tests::sts_trusts_the_stores_root_ca";
        const CHILD: &str = "SPATE_SQS_TEST_STS_ROOT_CA";
        const CA: &str = "SPATE_SQS_TEST_STS_ROOT_CA_FILE";
        if let Some(addr) = std::env::var_os(CHILD) {
            let addr = addr.into_string().unwrap();
            let mut store = SqsStoreConfig::new();
            store.region = Some("eu-west-2".to_owned());
            store.endpoint = Some(format!("http://{addr}"));
            store.role_arn = Some("arn:aws:iam::111122223333:role/reader".to_owned());
            store.tls.root_ca = Some(std::env::var_os(CA).unwrap().into());
            store.validate().expect("tls.root_ca applies to STS");
            let url = format!("http://{addr}/000000000000/jobs");
            read_attributes(&url, &store).expect("STS answers over the store's roots");
            // STS is called over TLS, so no trust root fails before a call.
            store.tls.root_ca = None;
            let err = read_attributes(&url, &store).expect_err("no trust root");
            assert!(err.starts_with("stores.q.sqs.tls.root_ca: "), "{err}");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let config = config_file(dir.path(), PROFILES);
        let ca = TestCa::new("spate test sts");
        let root_ca = ca.write(dir.path());
        let (sts, sts_seen) = crate::test_stub::aws_server_tls(ca.server_config(None));
        let (sqs, sqs_seen) = crate::test_stub::aws_server(false);
        spate_test_support::run_in_child(NAME, |child| {
            crate::test_stub::aws_child(child, &config)
                .env("AWS_ENDPOINT_URL_STS", format!("https://{sts}"))
                .env(CA, &root_ca)
                .env(CHILD, sqs.to_string())
        });
        assert!(
            taken(&sts_seen)
                .iter()
                .all(crate::test_stub::Received::is_assume_role)
        );
        assert_eq!(taken(&sts_seen).len(), 1);
        assert_eq!(taken(&sqs_seen).len(), 1);
    }

    /// The SQS endpoint the store's `profile` sets in the shared config
    /// file, as its `endpoint_url` or in its `services` section, meets the
    /// endpoint rule, and the refusal names the files and the profile.
    #[test]
    fn a_profiles_endpoint_meets_the_endpoint_rule() {
        const NAME: &str = "client::tests::a_profiles_endpoint_meets_the_endpoint_rule";
        const CHILD: &str = "SPATE_SQS_TEST_PROFILE_ENDPOINT";
        if std::env::var_os(CHILD).is_some() {
            let mut store = SqsStoreConfig::new();
            store.region = Some("eu-west-2".to_owned());
            store.profile = Some("ops".to_owned());
            let err = read_attributes("http://queue.test/000000000000/jobs", &store)
                .expect_err("expected the profile's endpoint refused");
            assert_eq!(
                err,
                format!(
                    "stores.q.sqs: the SQS endpoint the shared config files set for profile \
                     `ops` carries a query; {HINT}"
                )
            );
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        for body in [
            "[profile ops]\nendpoint_url = http://127.0.0.1:1/?token=hunter2\n",
            "[profile ops]\nservices = local\n[services local]\nsqs =\n  \
             endpoint_url = http://127.0.0.1:1/?token=hunter2\n",
        ] {
            let config = config_file(dir.path(), body);
            spate_test_support::run_in_child(NAME, |child| {
                crate::test_stub::aws_child(child, &config).env(CHILD, "1")
            });
        }
    }

    /// With `role_arn` set, connecting reads the STS endpoint from the real
    /// environment. One carrying a query is refused naming
    /// AWS_ENDPOINT_URL_STS. An `http://` one connects and logs the
    /// cleartext warning naming it, once the root check passes. With
    /// AWS_IGNORE_CONFIGURED_ENDPOINT_URLS set, none is read.
    #[test]
    fn connecting_checks_the_sts_endpoint_a_role_uses() {
        const NAME: &str = "client::tests::connecting_checks_the_sts_endpoint_a_role_uses";
        const CHILD: &str = "SPATE_SQS_TEST_STS_ENDPOINT";
        const QUERY: &str = "http://127.0.0.1:1/?token=hunter2";
        if let Some(case) = std::env::var_os(CHILD) {
            let connect = |endpoint: &str, system: Vec<CertificateDer<'static>>| {
                let mut store = role_store(endpoint);
                store.region = Some("eu-west-2".to_owned());
                let config = SqsFeedConfig::new("http://127.0.0.1:1/000000000000/jobs");
                let mut result = Ok(());
                let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    let step = std::sync::Mutex::new("starting");
                    result = rt
                        .block_on(sdk_queue_with(
                            &config,
                            &store,
                            &store_at(),
                            None,
                            &step,
                            move || SystemRoots::from_certs(system),
                        ))
                        .map(drop)
                        .map_err(|e| spate_core::error::chain(&e));
                });
                // The SDK logs its own warnings, such as a missing shared
                // credentials file.
                let lines: Vec<_> = lines
                    .into_iter()
                    .filter(|line| line.contains("stores.q.sqs"))
                    .collect();
                (result, lines)
            };
            match case.to_str().unwrap() {
                "refuse" => {
                    let (result, lines) = connect("http://127.0.0.1:1", Vec::new());
                    assert_eq!(
                        result,
                        Err(format!(
                            "stores.q.sqs: the STS endpoint AWS_ENDPOINT_URL_STS sets carries a \
                             query; {HINT}"
                        ))
                    );
                    assert!(lines.is_empty(), "{lines:?}");
                }
                "warn" => {
                    let (result, lines) = connect("http://127.0.0.1:1", Vec::new());
                    assert_eq!(result, Ok(()));
                    assert_eq!(lines.len(), 1, "{lines:?}");
                    assert!(lines[0].contains("WARN"), "{lines:?}");
                    assert!(
                        lines[0].contains(
                            "stores.q.sqs.role_arn: the STS endpoint AWS_ENDPOINT_URL_STS sets \
                             uses http://; the credential is sent without TLS"
                        ),
                        "{lines:?}"
                    );
                    let (result, lines) = connect("https://127.0.0.1:1", Vec::new());
                    let err = result.expect_err("expected no root");
                    assert!(err.starts_with("stores.q.sqs.tls.root_ca: "), "{err}");
                    assert!(lines.is_empty(), "{lines:?}");
                }
                "ignore" => {
                    let system = vec![TestCa::new("system").der()];
                    let (result, lines) = connect("http://127.0.0.1:1", system);
                    assert_eq!(result, Ok(()));
                    assert!(lines.is_empty(), "{lines:?}");
                }
                other => panic!("unknown case {other}"),
            }
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let config = config_file(dir.path(), "");
        let cases: [(&str, &[(&str, &str)]); 3] = [
            ("refuse", &[("AWS_ENDPOINT_URL_STS", QUERY)]),
            ("warn", &[("AWS_ENDPOINT_URL_STS", "http://127.0.0.1:1")]),
            (
                "ignore",
                &[
                    ("AWS_ENDPOINT_URL_STS", QUERY),
                    ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true"),
                ],
            ),
        ];
        for (case, vars) in cases {
            spate_test_support::run_in_child(NAME, |child| {
                let child = crate::test_stub::aws_child(child, &config).env(CHILD, case);
                for (name, value) in vars {
                    child.env(name, value);
                }
                child
            });
        }
    }
}
