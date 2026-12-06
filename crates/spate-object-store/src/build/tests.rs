use super::*;
use crate::connector::{Hinted, StoreConnector, TrustHint};
use crate::testutil::{ROOT_CA_HINT, build_at, empty_system, map, spec, stock_prefix, unread};
use object_store::ClientConfigKey;
use object_store::aws::AmazonS3ConfigKey;
use spate_core::tls::PLATFORM_VERIFIER;
use spate_test_support::TestCa;

/// An `https` client with no usable system root and no `root_ca` fails
/// where it verifies against the loaded roots, and an `http` one keeps the
/// empty set. The platform verifier reads the OS store itself.
#[test]
fn an_https_client_with_no_trust_root_fails() {
    let https = store_roots(empty_system, None, true, false);
    let http = store_roots(empty_system, None, false, false).expect("an http client needs no root");
    if PLATFORM_VERIFIER {
        let https = https.expect("the platform verifier reads the OS store");
        assert_eq!((https.certs.len(), https.only), (0, false));
        assert_eq!((http.certs.len(), http.only), (0, false));
        return;
    }
    assert_eq!(
        https.expect_err("no root"),
        "the system trust store has no certificates; install a CA bundle, point \
         SSL_CERT_FILE at one, or set this key to the issuing CA"
    );
    assert_eq!((http.certs.len(), http.only), (0, true));
}

/// With `disable_system_certificates` the client reads no system root and
/// trusts `root_ca`'s alone. It builds with none even when it needs a
/// root, so each `https` call fails at the handshake instead.
#[test]
fn disable_system_certificates_trusts_root_ca_alone() {
    let dir = tempfile::tempdir().unwrap();
    let root_ca = TestCa::new("private").write(dir.path());
    for (root_ca, count) in [(Some(root_ca.as_path()), 1), (None, 0)] {
        let roots = store_roots(unread, root_ca, true, true).unwrap();
        // Either way the client takes `tls_certs_only`: `only` sets the
        // flag the operator's options already hold.
        assert_eq!((roots.certs.len(), roots.only), (count, !PLATFORM_VERIFIER));
    }
}

/// A `root_ca` that cannot be used fails with its path.
#[test]
fn an_unusable_root_ca_fails() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.pem");
    let err =
        store_roots(empty_system, Some(&missing), true, false).expect_err("the file is missing");
    assert!(
        err.starts_with(&format!("`{}`: ", missing.display())),
        "{err}"
    );
}

/// Whether a listing through a store at `url`, with `roots` and
/// `disable_system_certificates` set to `no_system`, fails on a TLS
/// rejection. The server closes each connection after the handshake, so a
/// trusted one fails the listing too.
async fn rejected(url: &str, roots: StoreRoots, no_system: bool) -> bool {
    let e = list_error(url, roots, no_system, None).await;
    spate_core::tls_rejection!(rustls, &e).is_some()
}

/// The error a listing fails with through a store at `url`, with
/// `roots`, `disable_system_certificates` set to `no_system`, and
/// its client's failures carrying `hint`.
async fn list_error(
    url: &str,
    roots: StoreRoots,
    no_system: bool,
    hint: Option<TrustHint>,
) -> object_store::Error {
    use futures_util::StreamExt as _;
    let mut connector = StoreConnector::new(UnaddressableKeys::default()).trusting(roots);
    if let Some(hint) = hint {
        connector = connector.hinting(hint);
    }
    let store = spate_test_support::stub_store_builder(url)
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::NoSystemCertificates),
            no_system.to_string(),
        )
        .with_access_key_id("AKIDTEST")
        .with_secret_access_key("secret")
        .with_http_connector(connector)
        .build()
        .expect("build the S3 store");
    store
        .list(None)
        .next()
        .await
        .expect("an entry or an error")
        .expect_err("the server closes after the handshake")
}

/// A client's failed request carries its hint, and the failure's own text
/// stays whole. A client with no hint carries none.
#[tokio::test]
async fn a_failure_carries_the_client_hint_and_keeps_its_text() {
    let (server, other) = (TestCa::new("server"), TestCa::new("other"));
    let url = spate_test_support::closing_https_server(&server, None).await;
    let roots = || StoreRoots {
        certs: certificates(&[other.der()]).unwrap(),
        only: true,
    };
    let hint = TrustHint {
        root_ca_key: Some(ROOT_CA_HINT),
        system_roots: false,
    };
    let named = list_error(&url, roots(), true, Some(hint)).await;
    let plain = list_error(&url, roots(), true, None).await;
    // The request's own failure text, which the hint leaves whole.
    let request = |e: &object_store::Error| {
        let text = e.to_string();
        let (_, rest) = text.split_once("HTTP error: ").expect("an HTTP error");
        rest.split(": ").next().unwrap_or_default().to_owned()
    };
    assert!(!request(&plain).is_empty(), "{plain}");
    assert_eq!(request(&named), request(&plain));
    assert_eq!(
        spate_core::error::find_source::<Hinted>(&named).map(|h| h.hint),
        Some(hint)
    );
    assert!(spate_core::error::find_source::<Hinted>(&plain).is_none());
}

/// The client verifies a server against the roots it is given:
/// `root_ca`'s, added to the platform verifier's or alone, and the
/// system's unless `disable_system_certificates` drops them.
#[tokio::test]
async fn the_client_verifies_against_the_roots_it_is_given() {
    let (server, other) = (TestCa::new("server"), TestCa::new("other"));
    let url = spate_test_support::closing_https_server(&server, None).await;
    let dir = tempfile::tempdir().unwrap();
    let server_pem = server.write(dir.path());
    let system = || SystemRoots::from_certs(vec![server.der()]);
    for (case, ca, rejects) in [
        ("the server's CA", &server, false),
        ("another CA", &other, true),
    ] {
        for roots in [
            ClientRoots::Add(vec![ca.der()]),
            ClientRoots::Only(vec![ca.der()]),
        ] {
            let roots = to_store_roots(roots).unwrap();
            assert_eq!(rejected(&url, roots, false).await, rejects, "{case}");
        }
    }
    if !PLATFORM_VERIFIER {
        let roots = store_roots(system, None, true, false).unwrap();
        assert!(!rejected(&url, roots, false).await);
    }
    let roots = store_roots(system, None, true, true).unwrap();
    assert!(rejected(&url, roots, true).await);
    let roots = store_roots(system, Some(&server_pem), true, true).unwrap();
    assert!(!rejected(&url, roots, true).await);
}

#[test]
fn build_delegates_a_file_store() {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let got = build_at(&url, &BTreeMap::new()).unwrap().prefix;
    let want = stock_prefix(&url);
    assert_eq!(got, want, "file:// delegates to parse_url_opts unchanged");
}

/// A scheme other than S3 or `file://` fails the build, which would
/// otherwise make a client with none of the S3 store's settings.
#[test]
fn a_scheme_other_than_s3_or_file_fails_the_build() {
    for url in [
        "memory:///",
        "gs://b/data/",
        "az://c/data/",
        "http://h/data/",
    ] {
        let err = build_at(&Url::parse(url).unwrap(), &BTreeMap::new())
            .err()
            .unwrap_or_else(|| panic!("{url} is refused"));
        assert!(
            err.ends_with("is not an s3:// or file:// store"),
            "{url}: {err}"
        );
    }
}

/// A `root_ca` on a `file://` store fails the build, where the store would
/// drop it unseen.
#[test]
fn a_root_ca_on_a_store_that_is_not_s3_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let url = Url::from_directory_path(dir.path()).unwrap();
    let root_ca = TestCa::new("private").write(dir.path());
    let none = BTreeMap::new();
    let spec = StoreSpec {
        root_ca: Some(&root_ca),
        ..spec(&url, &none)
    };
    let err = build(&spec, unread).expect_err("the key is refused");
    assert_eq!(err, "at.root_ca: is set, but the store is not S3");
}

/// A spec's `Debug` shows neither an option's value nor the URL's userinfo
/// or fragment.
#[test]
fn a_spec_debug_shows_no_secret() {
    let url = Url::parse("s3://user:hunter2@b/data/#hunter2").unwrap();
    let options = map(&[("secret_access_key", "hunter2")]);
    let shown = format!("{:?}", spec(&url, &options));
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.contains("secret_access_key"), "{shown}");
}

/// A built store's `Debug` shows no credential, the password in a
/// `proxy_url` included.
#[test]
fn a_built_store_debug_shows_no_secret() {
    let url = Url::parse("s3://b/data/").unwrap();
    let options = map(&[
        ("proxy_url", "http://user:hunter2@127.0.0.1:3128"),
        ("access_key_id", "AKIDTEST"),
        ("secret_access_key", "hunter3"),
        ("token", "hunter4"),
    ]);
    let shown = format!("{:?}", build_at(&url, &options).unwrap());
    for secret in ["hunter2", "hunter3", "hunter4"] {
        assert!(
            !shown.contains(secret),
            "a credential is in the Debug output"
        );
    }
    assert!(
        shown.contains("BuiltStore { store: AmazonS3(b)"),
        "{}",
        shown.len()
    );
}
