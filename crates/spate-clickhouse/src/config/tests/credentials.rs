use super::*;

/// A replica's label, which names it in metrics and in a failed probe,
/// is its URL with userinfo and query redacted.
#[test]
fn replica_labels_are_redacted() {
    let url = "http://svc:hunter2@h:8123/?password=hunter2";
    let endpoint =
        ClickHouseEndpoint::new(clickhouse::Client::default().with_url(url), url.to_owned());
    assert_eq!(
        replica_labels(&[vec![endpoint]]),
        vec![vec!["http://<redacted>@h:8123/?<redacted>".to_owned()]]
    );
}

/// Replica and `distributed.endpoint` URLs print without userinfo
/// or query, in `Debug` and in the scheme error.
#[test]
fn replica_url_credentials_never_reach_debug_or_config_errors() {
    let cfg: ClickHouseSinkConfig = component(
        "table: orders\n\
         distributed: {table: d, endpoint: 'http://svc:hunter2@a:8123'}\n",
    )
    .deserialize_into()
    .unwrap();
    let printed = format!("{cfg:?}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(
        printed.contains(r#"endpoint: Some("http://<redacted>@a:8123")"#),
        "{printed}"
    );

    // A shard built in code is printed before it is validated.
    let shard = ClickHouseShardSection::new(vec!["http://a:8123/?password=hunter2".into()]);
    let printed = format!("{shard:?}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(printed.contains("http://a:8123/?<redacted>"), "{printed}");

    let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
        "shards: [{replicas: ['svc:hunter2@a:8123']}]\n",
        MINIMAL,
    )));
    assert_eq!(
        err,
        "stores.ch.clickhouse.shards[0].replicas[0]: has no `//` after its scheme"
    );
}

/// A replica or `distributed.endpoint` URL with userinfo fails at load
/// with an error that names the store's `username` and `password` and
/// omits the secret. Regression for #765.
#[test]
fn url_credentials_are_rejected_at_load() {
    let check = "distributed: {table: d, endpoint: \
                 'http://svc:hunter2@b'}\n";
    let replica = |urls: &str| (format!("shards: [{{replicas: [{urls}]}}]\n"), String::new());
    let cases = [
        (
            replica("'http://svc:hunter2@a:8123'"),
            "stores.ch.clickhouse.shards[0].replicas[0]",
        ),
        (
            replica("'HTTP://svc:hunter2@a:8123'"),
            "stores.ch.clickhouse.shards[0].replicas[0]",
        ),
        (
            replica("'http://a', 'https://svc@b'"),
            "stores.ch.clickhouse.shards[0].replicas[1]",
        ),
        (
            replica("'http:///svc:hunter2@a:8123'"),
            "stores.ch.clickhouse.shards[0].replicas[0]",
        ),
        (
            replica("'http://:hunter2@a:8123'"),
            "stores.ch.clickhouse.shards[0].replicas[0]",
        ),
        (
            (STORE.to_owned(), check.to_owned()),
            "sink.clickhouse.distributed.endpoint",
        ),
    ];
    for ((store, extra), key) in cases {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
            &store,
            &format!("table: orders\n{extra}"),
        )));
        assert_eq!(
            err,
            format!("{key}: carries userinfo; set them in the store's `username` and `password`")
        );
    }

    let builder = ClickHouseSinkBuilder::from_component_config(&placed(
        "shards: [{replicas: ['http://a:8123/x@y']}]\n",
        MINIMAL,
    ))
    .expect("an `@` after the host is not userinfo");
    assert_eq!(builder.endpoints[0][0].url(), "http://a:8123/x@y");
}

/// The client replaces a URL's query on every request, so a replica or
/// `distributed.endpoint` URL with one fails at load, from YAML and
/// from a store built in code, without echoing it.
#[test]
fn url_queries_are_rejected_at_load() {
    const REFUSAL: &str = "carries a query; the client replaces it on every request; set the \
                           login in the store's `username` and `password`, and the database \
                           and server settings in the sink's `database` and `settings`";
    for url in [
        "http://a:8123/?password=hunter2",
        "http://a:8123/?user=spate",
        "http://a:8123/?database=analytics",
        "http://a:8123/?",
    ] {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
            &format!("shards: [{{replicas: ['{url}']}}]\n"),
            MINIMAL,
        )));
        assert_eq!(
            err,
            format!("stores.ch.clickhouse.shards[0].replicas[0]: {REFUSAL}"),
            "{url}"
        );

        let check = format!(
            "table: orders\ndistributed: {{table: d, \
             endpoint: '{url}'}}\n"
        );
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&placed(
            STORE, &check,
        )));
        assert_eq!(
            err,
            format!("sink.clickhouse.distributed.endpoint: {REFUSAL}"),
            "{url}"
        );

        let store = crate::ClickHouseStoreConfig::new(vec![ClickHouseShardSection::new(vec![
            url.to_owned(),
        ])]);
        let err = store.validate().unwrap_err().to_string();
        assert_eq!(
            err,
            format!("clickhouse.shards[0].replicas[0]: {REFUSAL}"),
            "{url}"
        );
    }
}

/// `Debug` on the builder hides every `settings` value and keeps the
/// setting names, and never prints the store's password. Regression for
/// #754.
#[test]
fn debug_never_prints_password_or_settings_values() {
    let builder = ClickHouseSinkBuilder::from_component_config(&placed(
        &format!("{STORE}username: svc\npassword: hunter2\n"),
        &format!(
            "{MINIMAL}settings: {{ format_avro_schema_registry_url: 'http://svc:hunter2@r' }}\n"
        ),
    ))
    .unwrap();
    let printed = format!("{builder:?}");
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(
        printed.contains("\"format_avro_schema_registry_url\": <redacted>"),
        "{printed}"
    );
    let writer = ClickHouseWriter::new(
        "INSERT".into(),
        None,
        None,
        BTreeMap::from([("password".into(), "hunter2".into())]),
        None,
        None,
    );
    assert!(!format!("{writer:?}").contains("hunter2"), "{writer:?}");
}

const CLEARTEXT: &str = "the credential is sent without TLS";

/// The cleartext-credential lines building `cfg` over `store` logs, and
/// every line it logs. The trust store is a stub, so no host store adds a
/// line.
fn cleartext_lines(
    cfg: ClickHouseSinkConfig,
    store: &ClickHouseStoreConfig,
) -> (Vec<String>, Vec<String>) {
    let system = crate::test_tls::TestCa::new("system");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let _ = build(cfg, store, || SystemRoots::from_certs(vec![system.der()])).unwrap();
    });
    let cleartext = lines
        .iter()
        .filter(|l| l.contains(CLEARTEXT))
        .cloned()
        .collect();
    (cleartext, lines)
}

/// The store's `password` sent over an `http://` replica or
/// `distributed` endpoint logs one warning at the store's key
/// however many URLs it crosses. All-`https` URLs, an empty password and
/// no password log none.
#[test]
fn a_password_over_http_logs_one_warning() {
    const LINE: &str = "clickhouse.password: a replica or distributed.endpoint \
                        uses http://; the credential is sent without TLS";
    let sink = || ClickHouseSinkConfig::new("t");
    let https = || store(&["https://a"]);
    let four_http = || shards(&[&["http://a", "http://b"], &["http://c", "HTTP://d"]]);
    for (case, cfg, store, secret, warns) in [
        (
            "one http replica",
            sink(),
            store(&["http://a"]),
            Some("hunter2"),
            true,
        ),
        (
            "four http replicas",
            sink(),
            four_http(),
            Some("hunter2"),
            true,
        ),
        (
            "http check endpoint",
            with_check_endpoint(sink(), "http://front"),
            https(),
            Some("hunter2"),
            true,
        ),
        (
            "all https",
            with_check_endpoint(sink(), "https://front"),
            https(),
            Some("hunter2"),
            false,
        ),
        ("empty", sink(), four_http(), Some(""), false),
        ("absent", sink(), four_http(), None, false),
    ] {
        let mut store = store;
        store.password = secret.map(Into::into);
        let (cleartext, lines) = cleartext_lines(cfg, &store);
        assert_eq!(cleartext.len(), usize::from(warns), "{case}: {lines:?}");
        for line in &cleartext {
            assert!(
                line.contains("WARN") && line.contains(&format!(" {LINE}")),
                "{case}: {line}"
            );
        }
        assert!(
            !lines.iter().any(|l| l.contains("hunter2")),
            "{case}: {lines:?}"
        );
    }
}

/// A store read from a `stores:` entry names its own path in the
/// warning, whichever sink reads it.
#[test]
fn a_store_entry_names_its_path_in_the_warning() {
    let section = sinks_entry_over(&format!("{STORE}password: hunter2\n"), "table: t\n");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        let _ = ClickHouseSinkBuilder::from_component_config(&section).unwrap();
    });
    let cleartext: Vec<_> = lines.iter().filter(|l| l.contains(CLEARTEXT)).collect();
    assert_eq!(cleartext.len(), 1, "{lines:?}");
    assert!(
        cleartext[0].contains("stores.ch.clickhouse.password: "),
        "{cleartext:?}"
    );
}

/// A config the builder refuses logs no warning, even when its password
/// would cross `http://`: the warning follows the store's own checks.
#[test]
fn a_refused_config_logs_no_cleartext_warning() {
    let system = crate::test_tls::TestCa::new("system");
    // Refused by the store's `validate`, then by the trust-store load.
    for replicas in [&["http://a"][..], &["http://a", "https://b"]] {
        let mut store = store(replicas);
        store.password = Some("hunter2".into());
        store.tls.root_ca = Some("/nonexistent-spate-1647/ca.pem".into());
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let err = refusal(build(ClickHouseSinkConfig::new("t"), &store, || {
                SystemRoots::from_certs(vec![system.der()])
            }));
            assert!(err.contains("tls.root_ca"), "{err}");
        });
        assert!(
            !lines.iter().any(|l| l.contains(CLEARTEXT)),
            "{replicas:?}: {lines:?}"
        );
    }
}
