use super::*;

/// An `https://` replica signed by the CA that `SSL_CERT_FILE` names is
/// trusted through `ClickHouseSinkBuilder::new`. Regression for #619.
#[tokio::test(flavor = "multi_thread")]
async fn new_trusts_a_ca_from_the_system_trust_store() {
    const NAME: &str = "config::tests::tls::new_trusts_a_ca_from_the_system_trust_store";
    const URL: &str = "SPATE_TEST_CLICKHOUSE_TLS_URL";
    if let Ok(url) = std::env::var(URL) {
        let builder =
            ClickHouseSinkBuilder::new(ClickHouseSinkConfig::new("t"), store(&[&url])).unwrap();
        builder.endpoints[0][0]
            .client()
            .query("SELECT 1")
            .execute()
            .await
            .expect("the CA in SSL_CERT_FILE is trusted");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let ca = crate::test_tls::TestCa::new("system");
    let url = crate::test_tls::serve(&ca, None).await;
    let ca_file = ca.write(dir.path());
    tokio::task::block_in_place(|| {
        spate_test_support::run_in_child(NAME, |child| {
            child
                .env_remove("SSL_CERT_DIR")
                .env("SSL_CERT_FILE", ca_file)
                .env(URL, url)
        });
    });
}

/// The trust store is read when a replica or the `distributed`
/// endpoint is `https://`, and only then.
#[test]
fn the_trust_store_is_read_only_for_https() {
    let http = store(&["http://a"]);
    let _ = build(ClickHouseSinkConfig::new("t"), &http, || {
        panic!("the trust store was read")
    })
    .unwrap();

    let front = with_check_endpoint(ClickHouseSinkConfig::new("t"), "https://front:8443");
    let system = crate::test_tls::TestCa::new("system");
    for (cfg, store) in [
        (front, http),
        (ClickHouseSinkConfig::new("t"), store(&["https://a"])),
    ] {
        let mut read = false;
        let _ = build(cfg, &store, || {
            read = true;
            SystemRoots::from_certs(vec![system.der()])
        })
        .unwrap();
        assert!(read);
    }
}

/// An `https://` sink whose system trust store holds no usable root, and
/// with no `tls.root_ca` in its store, fails at the store's key with the
/// fixes named.
#[test]
fn an_https_sink_with_no_trust_root_fails_at_root_ca() {
    let err = refusal(build(
        ClickHouseSinkConfig::new("t"),
        &store(&["https://a"]),
        || SystemRoots::from_certs(Vec::new()),
    ));
    assert_eq!(
        err,
        "clickhouse.tls.root_ca: the system trust store has no certificates; install \
         a CA bundle, point SSL_CERT_FILE at one, or set this key to the issuing CA"
    );
}

/// With only the `distributed.endpoint` on `https://`, the store
/// refuses `tls.root_ca`, so an empty system trust store fails at the
/// endpoint and names the system store's fixes alone.
#[test]
fn an_https_check_endpoint_with_no_trust_root_fails_at_the_endpoint() {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(
        "table: t\n\
         distributed: {table: d, \
         endpoint: \"https://front\"}\n",
    )
    .unwrap();
    let err = refusal(build(cfg, &store(&["http://a"]), || {
        SystemRoots::from_certs(Vec::new())
    }));
    assert_eq!(
        err,
        "sink.clickhouse.distributed.endpoint: is https://, and no replica is, so \
         only the system trust store can verify it, and it holds no usable certificate; \
         install a CA bundle or point SSL_CERT_FILE at one"
    );
}

/// The store's `tls.root_ca` needs an `https://` replica, whatever the
/// sink's `distributed.endpoint` is: the store's rule reads only
/// the store.
#[test]
fn a_store_root_ca_with_only_an_https_check_endpoint_is_refused() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
        "shards: [{replicas: [\"http://a\"]}]\ntls: {root_ca: /etc/ca.pem}\n",
        "table: t\ndistributed: {table: d, \
         endpoint: \"https://front\"}\n",
    )));
    assert_eq!(
        err,
        "stores.ch.clickhouse.tls.root_ca: is set, but no replica is https://"
    );
}

/// An unusable `tls.root_ca` is refused at that key of the store it came
/// from. The store's own check does not load the file, so only the
/// builder reaches this refusal.
#[test]
fn an_unusable_root_ca_names_the_store() {
    let section = sinks_entry_over(
        "shards: [{replicas: [\"https://a\"]}]\ntls: {root_ca: /nonexistent/ca.pem}\n",
        "table: t\n",
    );
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&section));
    assert!(
        err.starts_with("stores.ch.clickhouse.tls.root_ca: `/nonexistent/ca.pem`: "),
        "{err}"
    );
}
