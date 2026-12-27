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
/// fails at the spec's `root_ca` under `store_at`.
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
            err.starts_with("at.tls.root_ca: the system trust store has no certificates"),
            "{err}"
        );
    }
}

/// A store needs a system root only when it verifies an `https://` server
/// against them: not with certificate checks off, and not when a proxy CA
/// adds a root.
#[test]
fn a_store_needs_a_root_only_when_it_verifies_against_the_system() {
    let needs_at = |url: &str, pairs: &[(&str, &str)]| {
        let builder = apply_options(bare(), &map(pairs));
        let endpoint = called_endpoint(&builder, &Url::parse(url).unwrap()).unwrap();
        needs_root(&builder, endpoint.as_ref())
    };
    let needs = |pairs: &[(&str, &str)]| needs_at("s3://b/data/", pairs);
    assert!(needs(&[]));
    assert!(!needs(&[("endpoint", "http://127.0.0.1:9000")]));
    assert!(!needs(&[("allow_invalid_certificates", "true")]));
    assert!(needs(&[("allow_invalid_certificates", "false")]));
    let proxy = ("proxy_url", "https://127.0.0.1:3128");
    let proxy_ca = ("proxy_ca_certificate", "-----BEGIN CERTIFICATE-----");
    assert!(!needs(&[proxy, proxy_ca]));
    assert!(needs(&[proxy]));
    assert!(needs(&[proxy_ca]));
    assert!(needs_at(
        "https://acct.r2.cloudflarestorage.com/b/data/",
        &[("endpoint", "http://127.0.0.1:9000")]
    ));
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

/// Pins which endpoint the client calls, for each URL form the source reads:
/// `aws_endpoint_url_s3` over the URL's own host, and that host over
/// `endpoint`. A bucket or a region named like a host form is no host.
#[test]
fn the_client_calls_the_s3_endpoint_then_the_urls_own_then_the_generic_one() {
    const GENERIC: &str = "http://generic.example";
    const S3: &str = "http://s3.example";
    let called = |url: &str, pairs: &[(&str, &str)]| {
        called_endpoint(
            &apply_options(bare(), &map(pairs)),
            &Url::parse(url).unwrap(),
        )
        .unwrap()
        .map(|(_, endpoint)| endpoint)
    };
    for (url, reads_generic) in [
        ("s3://b/data/", true),
        ("s3a://b/data/", true),
        ("s3://acct.r2.cloudflarestorage.com/data/", true),
        ("https://s3.eu-west-2.amazonaws.com/b/data/", true),
        ("https://b.s3.amazonaws.com/data/", true),
        ("https://b.s3.eu-west-2.amazonaws.com/data/", true),
        ("https://dualstack.s3.eu-west-2.amazonaws.com/data/", true),
        ("https://s3.dualstack.amazonaws.com/b/data/", true),
        (
            "https://s3.dualstack.eu-west-2.amazonaws.com/b/data/",
            false,
        ),
        (
            "https://b.s3.dualstack.eu-west-2.amazonaws.com/data/",
            false,
        ),
        ("https://acct.r2.cloudflarestorage.com/b/data/", false),
        ("https://acct.eu.r2.cloudflarestorage.com/b/data/", false),
    ] {
        assert_eq!(called(url, &[]), None, "{url}");
        assert_eq!(
            called(url, &[("endpoint", GENERIC)]).as_deref(),
            reads_generic.then_some(GENERIC),
            "{url}"
        );
        for pairs in [
            &[("aws_endpoint_url_s3", S3)][..],
            &[("endpoint", GENERIC), ("aws_endpoint_url_s3", S3)],
        ] {
            assert_eq!(called(url, pairs).as_deref(), Some(S3), "{url}");
        }
    }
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
/// a `file://` store. Both S3 clients list page by page. Building sends
/// nothing.
#[test]
fn only_an_s3_client_without_s3_express_resumes() {
    let built = build_at(&Url::parse("s3://b/data/").unwrap(), &BTreeMap::new()).unwrap();
    assert!(built.resumable);
    assert!(built.pages.is_some());
    let express = map(&[("aws_s3_express", "true")]);
    let built = build_at(
        &Url::parse("s3://b--usw2-az1--x-s3/data/").unwrap(),
        &express,
    )
    .unwrap();
    assert!(!built.resumable);
    assert!(built.pages.is_some());
    let dir = tempfile::tempdir().unwrap();
    let file = Url::from_directory_path(dir.path()).unwrap();
    let built = build_at(&file, &BTreeMap::new()).unwrap();
    assert!(!built.resumable);
    assert!(built.pages.is_none());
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
    const ENV: [(&str, &str); 6] = [
        ("AWS_REGION", "env-region"),
        ("AWS_CONNECT_TIMEOUT", "99s"),
        ("AWS_READ_TIMEOUT", "99s"),
        ("AWS_POOL_IDLE_TIMEOUT", "99s"),
        ("AWS_USER_AGENT", "env/1"),
        ("AWS_USE_DUALSTACK_ENDPOINT", "true"),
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
            AmazonS3ConfigKey::UseDualstackEndpoint,
        ]
        .map(|key| b.get_config_value(&key).unwrap_or_default())
    };
    assert_eq!(
        read(&layered(&BTreeMap::new(), AGENT)),
        ["env-region", "5s", "30s", "30s", AGENT, "true"].map(str::to_owned)
    );
    let options = map(&[
        ("connect_timeout", "1s"),
        ("read_timeout", "2s"),
        ("pool_idle_timeout", "3s"),
        ("user_agent", "ops/1"),
        ("use_dualstack_endpoint", "false"),
    ]);
    assert_eq!(
        read(&layered(&options, AGENT)),
        ["env-region", "1s", "2s", "3s", "ops/1", "false"].map(str::to_owned)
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

/// The hint every endpoint, metadata and STS refusal ends with.
const STORE_HINT: &str = "the store does not read it; set credentials under the `s3` store's \
                          `object_store` or the environment";

/// A value a builder holds, under its option.
type HeldText = (AmazonS3ConfigKey, &'static str);

/// An option or a variable, with its value.
type Pair = (&'static str, &'static str);

/// The values a builder holds, the options, the variables, and the refusal.
type Case = (
    &'static [HeldText],
    &'static [Pair],
    &'static [Pair],
    String,
);

/// The connect check over a builder holding `held`, with `options` and the
/// environment `vars`.
fn connect_check(held: &[HeldText], options: &[Pair], vars: &[Pair]) -> Result<(), String> {
    let builder = held
        .iter()
        .fold(bare(), |b, (key, value)| b.with_config(*key, *value));
    let vars: Vec<(String, String)> = map(vars).into_iter().collect();
    check_values(&builder, &map(options), "at", || vars)
}

/// The region and each URL value the builder holds meet their option's rule. A refusal from
/// the environment names the variables that set the value: an `AWS_` name
/// for that option holding the value the builder took, and no other. With no
/// such variable it names the option, and with an option setting that value, the
/// option's spelling. No refusal quotes the value, except a refused scheme.
#[test]
fn the_connect_check_names_what_set_a_refused_url() {
    const QUERY: &str = "http://h/?t=urlsecret";
    let cases: [Case; 12] = [
        (
            &[(AmazonS3ConfigKey::Endpoint, "ftp://h/urlsecret")],
            &[],
            &[("AWS_ENDPOINT_URL", "ftp://h/urlsecret")],
            "at: the value AWS_ENDPOINT_URL sets must be a URL with scheme http or https; found \
             ftp"
            .to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::Region, "us-east-1\n")],
            &[],
            &[("AWS_REGION", "us-east-1\n")],
            "at: the value AWS_REGION sets holds whitespace or a control character".to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::DefaultRegion, "us-east-1\n")],
            &[],
            &[("AWS_DEFAULT_REGION", "us-east-1\n")],
            "at: the value AWS_DEFAULT_REGION sets holds whitespace or a control character"
                .to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::DefaultRegion, "us-east-1\n")],
            &[("default_region", "us-east-1\n")],
            &[],
            "at.object_store.\"default_region\": holds whitespace or a control character"
                .to_owned(),
        ),
        (
            &[
                (AmazonS3ConfigKey::Region, "us-east-1\n"),
                (AmazonS3ConfigKey::DefaultRegion, "eu-west-2"),
            ],
            &[("default_region", "eu-west-2")],
            &[("AWS_REGION", "us-east-1\n")],
            "at: the value AWS_REGION sets holds whitespace or a control character".to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::Endpoint, QUERY)],
            &[],
            &[
                ("AWS_ENDPOINT_URL", QUERY),
                ("AWS_ENDPOINT", "http://other"),
                ("ENDPOINT", QUERY),
            ],
            format!("at: the value AWS_ENDPOINT_URL sets carries a query; {STORE_HINT}"),
        ),
        (
            &[(AmazonS3ConfigKey::Endpoint, QUERY)],
            &[],
            &[("AWS_ENDPOINT_URL", QUERY), ("AWS_ENDPOINT", QUERY)],
            format!(
                "at: the value AWS_ENDPOINT and AWS_ENDPOINT_URL set carries a query; {STORE_HINT}"
            ),
        ),
        (
            &[(
                AmazonS3ConfigKey::MetadataEndpoint,
                "http://u:urlsecret@127.0.0.1",
            )],
            &[],
            &[("AWS_METADATA_ENDPOINT", "http://u:urlsecret@127.0.0.1")],
            format!("at: the value AWS_METADATA_ENDPOINT sets carries userinfo; {STORE_HINT}"),
        ),
        (
            &[(AmazonS3ConfigKey::Endpoint, "http://h/#urlsecret")],
            &[],
            &[("AWS_ENDPOINT_URL", "http://h/#urlsecret")],
            "at: the value AWS_ENDPOINT_URL sets carries a fragment; write a `#` in the path as \
             `%23`"
                .to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::StsEndpoint, "")],
            &[],
            &[("AWS_ENDPOINT_URL_STS", "")],
            "at: the value AWS_ENDPOINT_URL_STS sets is not a URL: relative URL without a base"
                .to_owned(),
        ),
        (
            &[(AmazonS3ConfigKey::Endpoint, QUERY)],
            &[],
            &[("AWS_ENDPOINT_URL", "http://changed")],
            format!(
                "at: the `aws_endpoint` value from the environment carries a query; {STORE_HINT}"
            ),
        ),
        (
            &[(AmazonS3ConfigKey::Endpoint, QUERY)],
            &[("ENDPOINT", QUERY)],
            &[("AWS_ENDPOINT_URL", QUERY)],
            format!("at.object_store.\"ENDPOINT\": carries a query; {STORE_HINT}"),
        ),
    ];
    for (held, options, vars, want) in cases {
        let err = connect_check(held, options, vars).expect_err("refused");
        assert_eq!(err, want, "{held:?}");
        assert!(!err.contains("urlsecret"));
    }
}

/// The connect check passes what the load check passes: an endpoint with no
/// userinfo, query or fragment, a full URI's query, a proxy's userinfo and a
/// relative URI.
#[test]
fn the_connect_check_passes_the_values_load_passes() {
    connect_check(
        &[
            (AmazonS3ConfigKey::Endpoint, "http://127.0.0.1:9000"),
            (AmazonS3ConfigKey::S3Endpoint, "https://s3.example"),
            (
                AmazonS3ConfigKey::MetadataEndpoint,
                "http://169.254.169.254",
            ),
            (AmazonS3ConfigKey::StsEndpoint, "https://sts.amazonaws.com"),
            (
                AmazonS3ConfigKey::ContainerCredentialsFullUri,
                "http://127.0.0.1/creds?id=1",
            ),
            (AmazonS3ConfigKey::ContainerCredentialsRelativeUri, "v2?t=x"),
            (
                AmazonS3ConfigKey::Client(ClientConfigKey::ProxyUrl),
                "http://user:pass@127.0.0.1:3128",
            ),
        ],
        &[],
        &[],
    )
    .expect("every value passes");
}

/// Set in a child [`in_child_with`] starts.
const IN_CHILD: &str = "SPATE_TEST_AWS_ENV";

/// Runs the test `name` in a child whose environment holds `vars` and no
/// other `AWS_` variable, and returns whether this is that child.
fn in_child_with(name: &str, vars: &[(&str, &str)]) -> bool {
    if std::env::var_os(IN_CHILD).is_some() {
        return true;
    }
    spate_test_support::run_in_child(name, |child| {
        std::env::vars_os()
            .map(|(name, _)| name)
            .filter(|name| name.to_string_lossy().starts_with("AWS_"))
            .fold(child, |c, name| c.env_remove(name))
            .envs(vars.iter().copied())
            .env(IN_CHILD, "1")
    });
    false
}

/// Building a store refuses an endpoint from the real environment and names
/// its variable. Runs in a child process, which sets the environment.
#[test]
fn building_refuses_an_endpoint_the_environment_sets() {
    const NAME: &str = "s3::tests::building_refuses_an_endpoint_the_environment_sets";
    if !in_child_with(
        NAME,
        &[("AWS_ENDPOINT_URL", "http://127.0.0.1:1/?t=urlsecret")],
    ) {
        return;
    }
    let err = build_at(&Url::parse("s3://b/data/").unwrap(), &BTreeMap::new())
        .expect_err("the endpoint is refused");
    assert_eq!(
        err,
        format!("at: the value AWS_ENDPOINT_URL sets carries a query; {STORE_HINT}")
    );
}

/// Building a store refuses a metadata endpoint from the real environment,
/// which this store's static keys would never read.
#[test]
fn building_refuses_a_metadata_endpoint_the_environment_sets() {
    const NAME: &str = "s3::tests::building_refuses_a_metadata_endpoint_the_environment_sets";
    if !in_child_with(
        NAME,
        &[("AWS_METADATA_ENDPOINT", "http://u:urlsecret@127.0.0.1")],
    ) {
        return;
    }
    let options = map(&[
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "secret"),
    ]);
    let err = build_at(&Url::parse("s3://b/data/").unwrap(), &options)
        .expect_err("the metadata endpoint is refused");
    assert_eq!(
        err,
        format!("at: the value AWS_METADATA_ENDPOINT sets carries userinfo; {STORE_HINT}")
    );
}

/// Building from options no load checked refuses a URL option all the same,
/// naming it as the options spell it.
#[test]
fn building_refuses_a_url_option_no_load_checked() {
    let options = map(&[("metadata_endpoint", "http://u:urlsecret@127.0.0.1")]);
    let err = build_at(&Url::parse("s3://b/data/").unwrap(), &options)
        .expect_err("the option is refused");
    assert_eq!(
        err,
        format!("at.object_store.\"metadata_endpoint\": carries userinfo; {STORE_HINT}")
    );
}

/// The end of the refusal of an `http://` store endpoint.
const NOT_ALLOWED: &str = "starts with http://, and neither `allow_http` under `object_store` nor \
                           AWS_ALLOW_HTTP sets the client to allow it";

/// The end of the refusal of an `http://` STS endpoint.
const STS_REFUSED: &str = "starts with http://, and the client calls STS for a web identity role \
                           over https:// alone";

/// Building over `url` with `options`.
fn built(url: &str, options: &[(&str, &str)]) -> Result<BuiltStore, String> {
    build_at(&Url::parse(url).unwrap(), &map(options))
}

/// An `http://` endpoint the options set fails the build unless `allow_http`
/// is true, naming the option as spelled. The refusal comes before a
/// `root_ca` that cannot be read and before the client's own parse of
/// `allow_http`. Runs in a child process, which holds no `AWS_` variable.
#[test]
fn an_http_endpoint_without_allow_http_fails_the_build() {
    const NAME: &str = "s3::tests::an_http_endpoint_without_allow_http_fails_the_build";
    if !in_child_with(NAME, &[]) {
        return;
    }
    const HTTP: &str = "http://urlsecret.example:9000";
    for (key, options) in [
        ("endpoint", &[("endpoint", HTTP)][..]),
        ("AWS_ENDPOINT_URL", &[("AWS_ENDPOINT_URL", HTTP)]),
        ("aws_endpoint_url_s3", &[("aws_endpoint_url_s3", HTTP)]),
        ("endpoint", &[("endpoint", "HTTP://urlsecret.example")]),
        ("endpoint", &[("endpoint", HTTP), ("allow_http", "false")]),
        ("endpoint", &[("endpoint", HTTP), ("allow_http", "maybe")]),
    ] {
        let err = built("s3://b/data/", options).expect_err("the client could send nothing");
        assert_eq!(err, format!("at.object_store.\"{key}\": {NOT_ALLOWED}"));
    }
    let url = Url::parse("s3://b/data/").unwrap();
    let options = map(&[("endpoint", HTTP)]);
    let spec = StoreSpec {
        root_ca: Some(std::path::Path::new("/nonexistent/ca.pem")),
        ..spec(&url, &options)
    };
    let err = build(&spec, empty_system).expect_err("the client could send nothing");
    assert_eq!(err, format!("at.object_store.\"endpoint\": {NOT_ALLOWED}"));
}

/// An `http://` endpoint the environment sets fails the build too, naming its
/// variable, and builds beside a URL whose own host the client calls in its
/// place.
#[test]
fn an_http_endpoint_from_the_environment_fails_only_a_store_that_calls_it() {
    const NAME: &str =
        "s3::tests::an_http_endpoint_from_the_environment_fails_only_a_store_that_calls_it";
    if !in_child_with(NAME, &[("AWS_ENDPOINT_URL", "http://127.0.0.1:1")]) {
        return;
    }
    let err = built("s3://b/data/", &[]).expect_err("the client could send nothing");
    assert_eq!(
        err,
        format!("at: the value AWS_ENDPOINT_URL sets {NOT_ALLOWED}")
    );
    for url in [
        "https://acct.r2.cloudflarestorage.com/b/data/",
        "https://s3.dualstack.eu-west-2.amazonaws.com/b/data/",
    ] {
        assert!(built(url, &[]).is_ok(), "{url}");
    }
}

/// Whether a listing through a store at a stub's `http://` endpoint, built
/// with `extra` options, reaches the stub.
async fn reaches_an_http_endpoint(extra: &[(&str, &str)]) -> bool {
    let (endpoint, heads) = spate_test_support::recording_reply_server(
        "403 Forbidden",
        spate_test_support::ACCESS_DENIED,
    );
    let mut options = vec![
        ("endpoint", endpoint.as_str()),
        ("region", "us-east-1"),
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "secret"),
    ];
    options.extend(extra);
    let store = built("s3://b/data/", &options).expect("build the store");
    let _ = store.store.list_with_delimiter(None).await;
    !heads.header("user-agent").is_empty()
}

/// A store builds and calls its `http://` endpoint under each spelling of
/// true the client reads.
#[tokio::test]
async fn every_true_allow_http_calls_an_http_endpoint() {
    const NAME: &str = "s3::tests::every_true_allow_http_calls_an_http_endpoint";
    if !in_child_with(NAME, &[]) {
        return;
    }
    for allow in ["1", "true", "on", "yes", "y", "TRUE"] {
        assert!(
            reaches_an_http_endpoint(&[("allow_http", allow)]).await,
            "{allow}"
        );
    }
}

/// `AWS_ALLOW_HTTP` alone lets the client call an `http://` endpoint the
/// options set, so no load check can refuse one.
#[tokio::test]
async fn allow_http_from_the_environment_calls_an_http_endpoint() {
    const NAME: &str = "s3::tests::allow_http_from_the_environment_calls_an_http_endpoint";
    if !in_child_with(NAME, &[("AWS_ALLOW_HTTP", "true")]) {
        return;
    }
    assert!(reaches_an_http_endpoint(&[]).await);
}

/// An `http://` STS endpoint fails the build of a store that signs with a web
/// identity role's credentials, whatever `allow_http` says, and of no other.
#[test]
fn an_http_sts_endpoint_fails_only_a_web_identity_store() {
    const NAME: &str = "s3::tests::an_http_sts_endpoint_fails_only_a_web_identity_store";
    if !in_child_with(NAME, &[]) {
        return;
    }
    const STS: Pair = ("endpoint_url_sts", "http://urlsecret.example");
    const TOKEN: Pair = ("web_identity_token_file", "/token");
    const ROLE: Pair = ("role_arn", "arn:aws:iam::123456789012:role/r");
    for options in [
        &[STS, TOKEN, ROLE][..],
        &[STS, TOKEN, ROLE, ("allow_http", "true")],
        &[STS, TOKEN, ROLE, ("skip_signature", "false")],
    ] {
        let err = built("s3://b/data/", options).expect_err("the client could get no credential");
        assert_eq!(
            err,
            format!("at.object_store.\"endpoint_url_sts\": {STS_REFUSED}")
        );
    }
    for options in [
        &[STS][..],
        &[STS, TOKEN],
        &[STS, ROLE],
        &[STS, TOKEN, ROLE, ("skip_signature", "true")],
        &[
            STS,
            TOKEN,
            ROLE,
            ("access_key_id", "AKIDTEST"),
            ("secret_access_key", "secret"),
        ],
        &[("endpoint_url_sts", "https://sts.example"), TOKEN, ROLE],
        &[TOKEN, ROLE],
    ] {
        let built = built("s3://b/data/", options);
        assert!(built.is_ok(), "{options:?}: {:?}", built.err());
    }
    // Half a key pair fails in the client, which then calls no STS.
    for half in [
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "secret"),
    ] {
        let err = built("s3://b/data/", &[STS, TOKEN, ROLE, half]).expect_err("half a key pair");
        assert!(!err.contains(STS_REFUSED), "{err}");
    }
}

/// An `http://` STS endpoint fails the build when the environment alone holds
/// it and the web identity role.
#[test]
fn an_http_sts_endpoint_from_the_environment_fails_the_build() {
    const NAME: &str = "s3::tests::an_http_sts_endpoint_from_the_environment_fails_the_build";
    if !in_child_with(
        NAME,
        &[
            ("AWS_ENDPOINT_URL_STS", "http://127.0.0.1:1"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/token"),
            ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/r"),
        ],
    ) {
        return;
    }
    let err = built("s3://b/data/", &[]).expect_err("the client could get no credential");
    assert_eq!(
        err,
        format!("at: the value AWS_ENDPOINT_URL_STS sets {STS_REFUSED}")
    );
}
