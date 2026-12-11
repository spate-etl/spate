use super::*;
use crate::build::build;
use crate::testutil::{
    AGENT, ROOT_CA_HINT, build_at, empty_system, map, spec, stock_prefix, unread,
};
use spate_core::tls::PLATFORM_VERIFIER;
use spate_test_support::TestCa;
use url::Url;

/// A builder with nothing seeded, for checks on the settings alone.
fn bare() -> AmazonS3Builder {
    #[expect(
        clippy::disallowed_methods,
        reason = "a builder whose settings a test reads, never built"
    )]
    AmazonS3Builder::new()
}

/// An S3 store called over `http://` builds on an empty system trust
/// store. Without the platform verifier, one called over `https://`
/// fails at the spec's `root_ca_at`.
#[test]
fn an_empty_trust_store_fails_only_an_https_store() {
    let url = Url::parse("s3://b/data/").unwrap();
    let http = map(&[
        ("endpoint", "http://127.0.0.1:9000"),
        ("allow_http", "true"),
    ]);
    assert!(build(&spec(&url, &http), empty_system).is_ok());
    let none = BTreeMap::new();
    let https = build(&spec(&url, &none), empty_system);
    if PLATFORM_VERIFIER {
        assert!(https.is_ok());
    } else {
        let err = https.expect_err("no root to verify AWS against");
        assert!(
            err.starts_with("at.root_ca: the system trust store has no certificates"),
            "{err}"
        );
    }
}

/// A store needs a system root only when it verifies an `https://` server
/// against them: not with certificate checks off, and not when a proxy CA
/// adds a root.
#[test]
fn a_store_needs_a_root_only_when_it_verifies_against_the_system() {
    let needs = |pairs: &[(&str, &str)]| needs_root(&apply_options(bare(), &map(pairs)));
    assert!(needs(&[]));
    assert!(!needs(&[("endpoint", "http://127.0.0.1:9000")]));
    assert!(!needs(&[("allow_invalid_certificates", "true")]));
    assert!(needs(&[("allow_invalid_certificates", "false")]));
    let proxy = ("proxy_url", "https://127.0.0.1:3128");
    let proxy_ca = ("proxy_ca_certificate", "-----BEGIN CERTIFICATE-----");
    assert!(!needs(&[proxy, proxy_ca]));
    assert!(needs(&[proxy]));
    assert!(needs(&[proxy_ca]));
}

/// A store that turns certificate checks off, or trusts a proxy CA, opens
/// on an empty system trust store, as one with `disable_system_certificates`
/// does without reading the store.
#[test]
fn a_store_that_needs_no_system_root_opens_on_an_empty_trust_store() {
    let url = Url::parse("s3://b/data/").unwrap();
    let pem = spate_test_support::pem("CERTIFICATE", &TestCa::new("proxy").der());
    for options in [
        map(&[("allow_invalid_certificates", "true")]),
        map(&[
            ("proxy_url", "https://127.0.0.1:3128"),
            ("proxy_ca_certificate", pem.as_str()),
        ]),
    ] {
        let built = build(&spec(&url, &options), empty_system);
        assert!(built.is_ok(), "{options:?}: {:?}", built.err());
    }
    let options = map(&[("disable_system_certificates", "true")]);
    assert!(build(&spec(&url, &options), unread).is_ok());
}

/// The endpoint comes from the endpoint keys alone, `aws_endpoint_url_s3`
/// first, and options that set neither name none.
#[test]
fn the_endpoint_comes_from_the_endpoint_keys_alone() {
    let read = |pairs: &[(&str, &str)]| endpoint(&map(pairs)).map(str::to_owned);
    assert_eq!(
        read(&[
            ("aws_endpoint_url_s3", "https://a"),
            ("region", "eu-west-2")
        ]),
        Some("https://a".to_owned())
    );
    assert_eq!(
        read(&[
            ("endpoint", "https://b"),
            ("AWS_ENDPOINT_URL_S3", "https://a")
        ]),
        Some("https://a".to_owned())
    );
    assert_eq!(read(&[("region", "eu-west-2")]), None);
}

/// Pins which endpoint decides the scheme: `aws_endpoint_url_s3` over
/// `endpoint`, and AWS's `https://` with neither.
#[test]
fn the_store_is_called_over_the_scheme_its_endpoint_names() {
    let https = |pairs: &[(&str, &str)]| calls_https(&apply_options(bare(), &map(pairs)));
    assert!(https(&[]));
    assert!(https(&[("endpoint", "https://s3.example")]));
    assert!(!https(&[("endpoint", "http://s3.example")]));
    assert!(https(&[("endpoint", "HTTPS://s3.example")]));
    assert!(!https(&[
        ("aws_endpoint_url_s3", "http://s3.example"),
        ("endpoint", "https://s3.example"),
    ]));
    assert!(https(&[
        ("aws_endpoint_url_s3", "https://s3.example"),
        ("endpoint", "http://s3.example"),
    ]));
}

/// The hint names the spec's key unless the options set an endpoint that
/// is not `https://`, as the connector's config refuses the key there, and
/// the system trust store unless `disable_system_certificates` drops it.
#[test]
fn the_hint_names_where_the_config_lets_a_ca_in() {
    let key = |pairs: &[(&str, &str)]| trust_hint(&map(pairs), ROOT_CA_HINT, false).root_ca_key;
    assert_eq!(key(&[]), Some(ROOT_CA_HINT));
    assert_eq!(
        key(&[("endpoint", "HTTPS://127.0.0.1:9000")]),
        Some(ROOT_CA_HINT)
    );
    assert_eq!(key(&[("endpoint", "http://127.0.0.1:9000")]), None);
    assert!(trust_hint(&map(&[]), ROOT_CA_HINT, false).system_roots);
    assert!(!trust_hint(&map(&[]), ROOT_CA_HINT, true).system_roots);
}

#[test]
fn apply_options_overrides_env_seeded_values() {
    // A builder already seeded from the environment (as `from_env` would).
    let seeded = bare()
        .with_config(AmazonS3ConfigKey::Region, "env-region")
        .with_config(AmazonS3ConfigKey::Endpoint, "http://env-endpoint");
    let b = apply_options(seeded, &map(&[("aws_region", "opt-region")]));
    assert_eq!(
        b.get_config_value(&AmazonS3ConfigKey::Region).as_deref(),
        Some("opt-region"),
        "an explicit passthrough option overrides the environment"
    );
    assert_eq!(
        b.get_config_value(&AmazonS3ConfigKey::Endpoint).as_deref(),
        Some("http://env-endpoint"),
        "a key we did not set leaves the seeded value intact"
    );
}

#[test]
fn apply_options_sets_pod_identity_keys() {
    const URI: &str = "http://169.254.170.23/v1/credentials";
    const TOKEN: &str =
        "/var/run/secrets/pods.eks.amazonaws.com/serviceaccount/eks-pod-identity-token";
    let b = apply_options(
        bare(),
        &map(&[
            ("aws_container_credentials_full_uri", URI),
            ("aws_container_authorization_token_file", TOKEN),
        ]),
    );
    assert_eq!(
        b.get_config_value(&AmazonS3ConfigKey::ContainerCredentialsFullUri)
            .as_deref(),
        Some(URI)
    );
    assert_eq!(
        b.get_config_value(&AmazonS3ConfigKey::ContainerAuthorizationTokenFile)
            .as_deref(),
        Some(TOKEN)
    );
}

/// Every key the build accepts reaches the builder, in any case.
#[test]
fn apply_options_applies_upper_case_keys() {
    let b = apply_options(
        bare(),
        &map(&[("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")]),
    );
    assert_eq!(
        b.get_config_value(&AmazonS3ConfigKey::Endpoint).as_deref(),
        Some("http://127.0.0.1:9000")
    );
}

/// The S3 listing prefix must be byte-identical to what `parse_url_opts`
/// produces; planned descriptors and their offsets depend on it.
#[test]
fn build_s3_prefix_matches_parse_url_opts() {
    let url = Url::parse("s3://bucket/exports/2026/").unwrap();
    let got = build_at(&url, &BTreeMap::new()).unwrap().prefix;
    let want = stock_prefix(&url);
    assert_eq!(got, want);
}

/// Pins that the bucket is the one the built S3 store reads, for each URL
/// form `object_store` accepts, and that a URL with an empty bucket scopes
/// none. A change to `AmazonS3`'s `Display` fails here first.
#[test]
fn the_bucket_is_the_built_stores_for_every_s3_url_form() {
    for url in [
        "s3://my-bucket/data/",
        "s3a://my-bucket/data/",
        "https://s3.eu-west-2.amazonaws.com/my-bucket/data/",
        "https://my-bucket.s3.eu-west-2.amazonaws.com/data/",
    ] {
        let built = build_at(&Url::parse(url).unwrap(), &BTreeMap::new()).unwrap();
        assert_eq!(built.bucket.as_deref(), Some("my-bucket"), "{url}");
        assert_eq!(built.prefix.as_ref(), "data", "{url}");
    }
    for url in [
        "https://s3.eu-west-2.amazonaws.com/",
        "https://s3.eu-west-2.amazonaws.com//data/",
        "https://.s3.eu-west-2.amazonaws.com/data/",
    ] {
        let built = build_at(&Url::parse(url).unwrap(), &BTreeMap::new()).unwrap();
        assert_eq!(built.bucket, None, "{url} names no bucket");
    }
    let dir = tempfile::tempdir().unwrap();
    let file = Url::from_directory_path(dir.path()).unwrap();
    assert_eq!(build_at(&file, &BTreeMap::new()).unwrap().bucket, None);
}

/// Pins which built stores a lister resumes over: the S3 client of a
/// general-purpose bucket, and neither one with `aws_s3_express` set nor
/// a `file://` store. Building sends nothing.
#[test]
fn only_an_s3_client_without_s3_express_resumes() {
    let built = build_at(&Url::parse("s3://b/data/").unwrap(), &BTreeMap::new()).unwrap();
    assert!(built.resumable);
    let express = map(&[("aws_s3_express", "true")]);
    let built = build_at(
        &Url::parse("s3://b--usw2-az1--x-s3/data/").unwrap(),
        &express,
    )
    .unwrap();
    assert!(!built.resumable);
    let dir = tempfile::tempdir().unwrap();
    let file = Url::from_directory_path(dir.path()).unwrap();
    assert!(!build_at(&file, &BTreeMap::new()).unwrap().resumable);
}

#[test]
fn hardened_client_defaults_are_set_and_overridable() {
    let idle = AmazonS3ConfigKey::Client(ClientConfigKey::PoolIdleTimeout);
    let b = harden_client_defaults(bare(), AGENT);
    assert_eq!(
        b.get_config_value(&idle).as_deref(),
        Some("30s"),
        "pool-idle recycling is on by default, so half-closed connections are \
         not reused"
    );
    // The operator's passthrough still wins over the hardened value.
    let overridden = apply_options(
        harden_client_defaults(bare(), AGENT),
        &map(&[("pool_idle_timeout", "5s")]),
    );
    assert_eq!(
        overridden.get_config_value(&idle).as_deref(),
        Some("5s"),
        "an option overrides the hardened default"
    );
}

/// An option the S3 client does not know fails the build, where applying
/// the rest would drop it unseen.
#[test]
fn an_option_the_s3_client_does_not_know_fails_the_build() {
    let url = Url::parse("s3://b/data/").unwrap();
    let err = build_at(
        &url,
        &map(&[("region", "eu-west-2"), ("acess_key_id", "x")]),
    )
    .expect_err("the key is refused");
    assert_eq!(err, "`acess_key_id` is not an object_store S3 option");
}

/// Pins that each request sends the spec's `User-Agent`, and that the
/// `user_agent` option replaces it.
#[tokio::test]
async fn the_client_sends_the_callers_user_agent() {
    for (set, want) in [(None, AGENT), (Some("ops/1"), "ops/1")] {
        let (endpoint, heads) = spate_test_support::recording_reply_server(
            "403 Forbidden",
            spate_test_support::ACCESS_DENIED,
        );
        // Both endpoint keys, so an `AWS_ENDPOINT_URL_S3` the test
        // process inherits cannot send the request elsewhere.
        let mut options = map(&[
            ("endpoint", &endpoint),
            ("aws_endpoint_url_s3", &endpoint),
            ("allow_http", "true"),
            ("region", "us-east-1"),
            ("access_key_id", "AKIDTEST"),
            ("secret_access_key", "secret"),
        ]);
        options.extend(set.map(|agent| ("user_agent".to_owned(), agent.into())));
        let built = build_at(&Url::parse("s3://b/p/").unwrap(), &options).unwrap();
        let _ = built.store.list_with_delimiter(None).await;
        let agents: std::collections::BTreeSet<String> =
            heads.header("user-agent").into_iter().collect();
        assert_eq!(agents, [want.to_owned()].into(), "{set:?}");
    }
}

/// Pins that a credential option reaches each request as written: the
/// access key id in the signature's scope and the session token in its
/// header. The secret key enters only the signature, which the stub does
/// not check.
#[tokio::test]
async fn a_credential_option_reaches_the_request_as_written() {
    let (endpoint, heads) = spate_test_support::recording_reply_server(
        "403 Forbidden",
        spate_test_support::ACCESS_DENIED,
    );
    // Both endpoint keys, so an `AWS_ENDPOINT_URL_S3` the test process
    // inherits cannot send the request elsewhere.
    let options = map(&[
        ("endpoint", &endpoint),
        ("aws_endpoint_url_s3", &endpoint),
        ("allow_http", "true"),
        ("region", "us-east-1"),
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "secret"),
        ("token", "hunter2-token"),
    ]);
    let built = build_at(&Url::parse("s3://b/p/").unwrap(), &options).unwrap();
    let _ = built.store.list_with_delimiter(None).await;
    let tokens = heads.header("x-amz-security-token");
    assert!(!tokens.is_empty(), "the listing sent no request");
    assert!(tokens.iter().all(|t| t == "hunter2-token"), "{tokens:?}");
    let signatures = heads.header("authorization");
    assert_eq!(signatures.len(), tokens.len(), "{signatures:?}");
    assert!(
        signatures
            .iter()
            .all(|s| s.contains("Credential=AKIDTEST/")),
        "{signatures:?}"
    );
}

/// Pins ADR-0088's order: the environment, then the client defaults,
/// then the options. Runs in a child process, which sets the environment.
#[test]
fn the_defaults_replace_the_environment_and_options_replace_them() {
    const NAME: &str = "s3::tests::the_defaults_replace_the_environment_and_options_replace_them";
    const ENV: [(&str, &str); 5] = [
        ("AWS_REGION", "env-region"),
        ("AWS_CONNECT_TIMEOUT", "99s"),
        ("AWS_READ_TIMEOUT", "99s"),
        ("AWS_POOL_IDLE_TIMEOUT", "99s"),
        ("AWS_USER_AGENT", "env/1"),
    ];
    if std::env::var("AWS_USER_AGENT").as_deref() != Ok("env/1") {
        spate_test_support::run_in_child(NAME, |child| child.envs(ENV));
        return;
    }
    let read = |b: &AmazonS3Builder| {
        [
            AmazonS3ConfigKey::Region,
            AmazonS3ConfigKey::Client(ClientConfigKey::ConnectTimeout),
            AmazonS3ConfigKey::Client(ClientConfigKey::ReadTimeout),
            AmazonS3ConfigKey::Client(ClientConfigKey::PoolIdleTimeout),
            AmazonS3ConfigKey::Client(ClientConfigKey::UserAgent),
        ]
        .map(|key| b.get_config_value(&key).unwrap_or_default())
    };
    assert_eq!(
        read(&layered(&BTreeMap::new(), AGENT)),
        ["env-region", "5s", "30s", "30s", AGENT].map(str::to_owned)
    );
    let options = map(&[
        ("connect_timeout", "1s"),
        ("read_timeout", "2s"),
        ("pool_idle_timeout", "3s"),
        ("user_agent", "ops/1"),
    ]);
    assert_eq!(
        read(&layered(&options, AGENT)),
        ["env-region", "1s", "2s", "3s", "ops/1"].map(str::to_owned)
    );
}

/// The error a first listing through a store at `endpoint` fails with, built
/// to trust `root_ca`. The server closes each connection after the handshake,
/// so a trusted one fails the listing too.
async fn first_listing_error(endpoint: &str, root_ca: &std::path::Path) -> object_store::Error {
    use futures_util::StreamExt as _;
    use object_store::ObjectStore as _;
    // Both endpoint keys, so an `AWS_ENDPOINT_URL_S3` the test process
    // inherits cannot send the request elsewhere.
    let options = map(&[
        ("endpoint", endpoint),
        ("aws_endpoint_url_s3", endpoint),
        ("region", "us-east-1"),
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "secret"),
    ]);
    let url = Url::parse("s3://b/data/").unwrap();
    let spec = StoreSpec {
        root_ca: Some(root_ca),
        ..spec(&url, &options)
    };
    let built = build(&spec, empty_system).expect("build the store");
    built
        .store
        .list(None)
        .next()
        .await
        .expect("an entry or an error")
        .expect_err("the server closes after the handshake")
}

/// A built S3 client trusts the spec's `root_ca`, and marks a request its
/// roots reject with the spec's hint key.
#[tokio::test]
async fn a_built_client_trusts_its_root_ca_and_carries_the_specs_hint() {
    let (server, other) = (TestCa::new("server"), TestCa::new("other"));
    let endpoint = spate_test_support::closing_https_server(&server, None).await;
    let dir = tempfile::tempdir().unwrap();
    let trusted = first_listing_error(&endpoint, &server.write(dir.path())).await;
    // The errors carry the store's credentials, so no message prints them.
    assert!(
        spate_core::tls_rejection!(rustls, &trusted).is_none(),
        "a client trusting the server's CA was rejected"
    );
    let other_dir = tempfile::tempdir().unwrap();
    let rejected = first_listing_error(&endpoint, &other.write(other_dir.path())).await;
    assert!(
        spate_core::tls_rejection!(rustls, &rejected).is_some(),
        "a client trusting another CA was not rejected"
    );
    assert_eq!(
        spate_core::error::find_source::<crate::connector::Hinted>(&rejected).map(|h| h.hint),
        Some(TrustHint {
            root_ca_key: Some(ROOT_CA_HINT),
            system_roots: true,
        })
    );
}
