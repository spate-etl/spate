use super::*;

/// `body` as the `sinks: { eu: { clickhouse: ... } }` entry of a loaded
/// pipeline config, naming a `ch` store holding [`STORE`].
fn sinks_entry(body: &str) -> ComponentConfig {
    sinks_entry_over(STORE, body)
}

#[test]
fn minimal_config_builds_with_framework_defaults() {
    let builder = ClickHouseSinkBuilder::from_component_config(&component(MINIMAL)).unwrap();
    assert_eq!(
        insert_statement("orders", IdName::COLUMNS, ClickHouseFormat::RowBinary),
        "INSERT INTO `orders` (`id`, `name`) FORMAT RowBinaryWithNamesAndTypes"
    );
    assert_eq!(builder.endpoints.len(), 1);
    assert_eq!(builder.endpoints[0].len(), 1);
}

#[test]
fn qualified_table_and_knobs_map_through() {
    let sink = ClickHouseSinkBuilder::from_component_config(&placed(
        r#"
shards:
  - replicas: ["http://a:8123", "http://b:8123"]
  - replicas: ["http://c:8123"]
"#,
        r#"
table: analytics.orders
send_timeout: 5s
end_timeout: 60s
settings: { insert_quorum: "auto" }
"#,
    ))
    .unwrap();
    assert_eq!(
        insert_statement(
            "analytics.orders",
            IdOnly::COLUMNS,
            ClickHouseFormat::RowBinary
        ),
        "INSERT INTO `analytics`.`orders` (`id`) FORMAT RowBinaryWithNamesAndTypes"
    );
    assert_eq!(sink.endpoints.len(), 2);
    assert_eq!(sink.endpoints[0].len(), 2);
}

/// The sink sets `decompress` on every compressed insert, so a configured
/// value for it fails validation.
#[test]
fn decompress_is_a_reserved_setting() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
        &format!("{MINIMAL}settings: {{decompress: \"0\"}}\n"),
    )));
    assert_eq!(
        err,
        "sink.clickhouse: settings.\"decompress\" cannot be \
         overridden: set to `1` on every compressed insert: the sink sends blocks it \
         compressed itself, and the server decodes them only with it on"
    );
}

/// The server reads the last `database` in an insert's URL, and the
/// client writes the typed one before the settings, so a `database` key in
/// `settings` fails validation.
#[test]
fn database_is_a_reserved_setting() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
        &format!("{MINIMAL}database: analytics\nsettings: {{database: \"default\"}}\n"),
    )));
    assert_eq!(
        err,
        "sink.clickhouse: settings.\"database\" cannot be overridden: owned by the typed \
         `database` field: the startup checks read the table in that database, and inserts \
         go to the table they checked"
    );
}

/// `deduplicate_insert` decides deduplication from ClickHouse 26.2, so a
/// configured `disable` fails validation.
#[test]
fn deduplicate_insert_is_a_reserved_setting() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
        &format!("{MINIMAL}settings: {{deduplicate_insert: disable}}\n"),
    )));
    assert_eq!(
        err,
        "sink.clickhouse: settings.\"deduplicate_insert\" cannot be overridden: forced to \
         `enable`, so the server deduplicates a retried batch by its token whatever the \
         server or profile default"
    );
}

#[test]
fn every_setting_an_insert_carries_is_refused_in_settings() {
    for (name, _) in crate::writer::owned_settings("token", true) {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("{MINIMAL}settings: {{{name}: \"0\"}}\n"),
        )));
        let refused = format!("sink.clickhouse: settings.\"{name}\" cannot be overridden: ");
        assert!(err.starts_with(&refused), "{name}: {err}");
    }
}

#[test]
fn validation_rejects_bad_configs() {
    let cases = [
        ("shards: []", MINIMAL, "shard"),
        ("shards: [{replicas: []}]", MINIMAL, "replicas"),
        ("shards: [{replicas: [\"tcp://x\"]}]", MINIMAL, "http"),
        (STORE, "table: \"or`ders\"", "identifier"),
        (STORE, "table: a.b.c", "identifier"),
        (
            STORE,
            "table: orders\nsettings: {insert_deduplication_token: \"x\"}",
            "settings.\"insert_deduplication_token\" cannot be overridden",
        ),
    ];
    for (store, body, needle) in cases {
        let err = ClickHouseSinkBuilder::from_component_config(&placed(store, body)).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains(needle),
            "expected `{needle}` for {store} {body}: {msg}"
        );
    }
}

/// `user` and `password` in `settings` are refused in any case, each
/// naming the store field that owns the login.
#[test]
fn a_login_in_settings_is_refused_in_any_case() {
    for (key, why) in [
        ("user", "owned by the store's `username` field"),
        ("password", "owned by the store's `password` field"),
        (
            "USER",
            "owned by the store's `username` field (`USER` sets the same login parameter \
             as `user`)",
        ),
        (
            "Password",
            "owned by the store's `password` field (`Password` sets the same login \
             parameter as `password`)",
        ),
    ] {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("{MINIMAL}settings: {{ {key}: hunter2 }}\n"),
        )));
        assert_eq!(
            err,
            format!("sink.clickhouse: settings.\"{key}\" cannot be overridden: {why}")
        );
    }
}

/// `role` and `quota_key` choose among the store login's roles and
/// quotas, so `settings` takes them.
#[test]
fn role_and_quota_key_are_taken_in_settings() {
    if let Err(e) = ClickHouseSinkBuilder::from_component_config(&component(&format!(
        "{MINIMAL}settings: {{ role: writer, quota_key: k }}\n"
    ))) {
        panic!("role and quota_key must load: {e}");
    }
}

/// A section naming a store of another kind, or no store, is refused at
/// its `store` key.
#[test]
fn a_section_needs_a_clickhouse_store() {
    let config = |stores: &str, sink: &str| {
        spate_core::config::PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n{stores}{sink}"
        ))
        .expect("loads")
    };
    let kafka = config(
        "stores: { events: { kafka: { brokers: \"k:9092\" } } }\n",
        "sink: { store: events, clickhouse: { table: t } }\n",
    );
    assert_eq!(
        refusal(ClickHouseSinkBuilder::from_component_config(
            kafka.sink_config("default").unwrap()
        )),
        "sink.store: store \"events\" is a `kafka` store; this section needs a \
         `clickhouse` store"
    );
    let none = config("", "sink: { clickhouse: { table: t } }\n");
    assert_eq!(
        refusal(ClickHouseSinkBuilder::from_component_config(
            none.sink_config("default").unwrap()
        )),
        "sink.store: names no store; add `store:` naming a `clickhouse` store"
    );
}

/// A section written for the sink before stores, with its cluster in the
/// body and no `store:`, fails at the first moved key, before the
/// missing store.
#[test]
fn a_section_with_its_cluster_in_the_body_fails_at_the_moved_key() {
    let cfg = spate_core::config::PipelineConfig::from_str(
        "pipeline: { name: demo }\nsource: { memory: {} }\n\
         sink: { clickhouse: { table: t, shards: [{ replicas: [\"http://a\"] }] } }\n",
    )
    .expect("loads");
    let err = refusal(ClickHouseSinkBuilder::from_component_config(
        cfg.sink_config("default").unwrap(),
    ));
    assert!(
        err.starts_with("sink.clickhouse.shards: unknown field `shards`"),
        "{err}"
    );
}

/// A store built in code is checked before the sink is built, at
/// `clickhouse`.
#[test]
fn new_refuses_a_store_that_breaks_a_rule() {
    assert_eq!(
        refusal(ClickHouseSinkBuilder::new(
            ClickHouseSinkConfig::new("t"),
            ClickHouseStoreConfig::new(Vec::new()),
        )),
        "clickhouse.shards: must not be empty"
    );
}

/// The writer's `Debug` for a sink connected to a mock replica, with
/// `extra` appended to its section.
async fn connected_writer(extra: &str) -> String {
    let mock = Mock::new();
    mock.add(handlers::provide(id_column()));
    mock.add(handlers::provide::<u8>([1u8]));
    let section = placed(
        &format!("shards: [{{replicas: [\"{}\"]}}]", mock.url()),
        &format!("table: t\n{extra}"),
    );
    let sink = ClickHouseSinkBuilder::from_component_config(&section)
        .unwrap()
        .connect::<spate_core::deser::Owned<IdOnly>>()
        .await
        .expect("the mock answers the schema read and the settings check");
    format!("{:?}", sink.writer)
}

/// Pins the timeout defaults, 30 s, 180 s and 30 s, on the YAML path and
/// from `new`, and that each reaches the client as a bound.
#[tokio::test]
async fn the_timeouts_default_to_30s_180s_and_30s() {
    let loaded = ClickHouseSinkBuilder::from_component_config(&component(MINIMAL)).unwrap();
    let built = ClickHouseSinkConfig::new("t");
    for cfg in [&loaded.cfg, &built] {
        assert_eq!(
            (cfg.send_timeout, cfg.end_timeout, cfg.startup_timeout),
            (
                Duration::from_secs(30),
                Duration::from_secs(180),
                Duration::from_secs(30)
            )
        );
    }
    assert_eq!(loaded.startup.limit, Some(Duration::from_secs(30)));
    let writer = connected_writer("").await;
    assert!(
        writer.contains("send_timeout: Some(30s), end_timeout: Some(180s)"),
        "{writer}"
    );
}

/// `0s` turns each timeout off: the client reads `None` as no timeout,
/// and a zero duration as a deadline already past.
#[tokio::test]
async fn a_zero_timeout_turns_it_off() {
    let off = "send_timeout: 0s\nend_timeout: 0s\nstartup_timeout: 0s\n";
    let builder =
        ClickHouseSinkBuilder::from_component_config(&component(&format!("table: t\n{off}")))
            .unwrap();
    assert_eq!(builder.startup.limit, None);
    let writer = connected_writer(off).await;
    assert!(
        writer.contains("send_timeout: None, end_timeout: None"),
        "{writer}"
    );
}

/// The `timeouts:` block, the `user` key, and the keys that moved to the
/// store are refused as unknown fields, so a section written for an
/// earlier version fails at load.
#[test]
fn the_earlier_timeouts_block_user_key_and_store_keys_are_refused() {
    for (key, line) in [
        ("timeouts", "timeouts: { send: 5s }"),
        ("user", "user: svc"),
        ("shards", "shards: [{ replicas: [\"http://a\"] }]"),
        ("username", "username: svc"),
        ("password", "password: hunter2"),
        ("tls", "tls: { root_ca: /ca.pem }"),
    ] {
        let err =
            ClickHouseSinkConfig::from_component_config(&component(&format!("{MINIMAL}{line}\n")))
                .unwrap_err()
                .to_string();
        assert!(
            err.starts_with(&format!("sink.clickhouse.{key}: unknown field `{key}`")),
            "{err}"
        );
    }
}

/// The framework's pool blocks sit beside `clickhouse:` in the sink
/// section, so the body refuses each one by name.
#[test]
fn a_pool_block_in_the_body_is_refused() {
    for key in ["batch", "inflight", "retry", "breaker"] {
        let yaml = format!("{MINIMAL}{key}: {{}}\n");
        let msg = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &yaml,
        )));
        assert!(msg.contains(&format!("unknown field `{key}`")), "{msg}");
    }
}

/// A configuration written against the three-mode `validate_schema` key
/// fails to load naming the key, rather than starting with the setting
/// quietly ignored.
#[test]
fn a_stale_validate_schema_key_fails_to_parse() {
    let base = "table: t\n";
    for stale in ["off", "names", "full"] {
        let err = serde_yaml::from_str::<ClickHouseSinkConfig>(&format!(
            "{base}validate_schema: {stale}\n"
        ))
        .expect_err("the key is gone");
        assert!(
            err.to_string().contains("validate_schema"),
            "the error must name the key: {err}"
        );
    }
}

/// The two header settings are managed per insert, so a configuration
/// cannot turn off the check the wire format exists for.
#[test]
fn the_header_settings_cannot_be_overridden() {
    let base = "table: t\n";
    for key in [
        "input_format_with_names_use_header",
        "input_format_with_types_use_header",
    ] {
        let err = ClickHouseSinkBuilder::from_component_config(&component(&format!(
            "{base}settings: {{ {key}: \"0\" }}"
        )))
        .expect_err("a managed setting");
        assert!(err.to_string().contains(key), "{err}");
    }
}

#[test]
fn unknown_fields_are_rejected_with_a_path() {
    let err = ClickHouseSinkBuilder::from_component_config(&placed(
        "shards: [{replicas: [\"https://a\"]}]\ntls: {root_caa: ca.pem}",
        MINIMAL,
    ))
    .unwrap_err();
    assert!(
        err.to_string()
            .starts_with("stores.ch.clickhouse.tls.root_caa: unknown field `root_caa`"),
        "{err}"
    );
}

/// A YAML still holding the removed `columns` key fails to load, naming
/// the key, rather than silently ignoring it or shadowing the derived
/// column list.
#[test]
fn a_stale_columns_key_is_rejected_with_a_path() {
    let err =
        ClickHouseSinkBuilder::from_component_config(&component("table: orders\ncolumns: [id]"))
            .unwrap_err();
    assert!(err.to_string().contains("columns"), "{err}");
}

#[test]
fn compression_parses_and_defaults_to_lz4() {
    let base = "table: t\n";
    for (yaml, expected) in [
        ("", ClickHouseCompression::Lz4),
        ("compression: none\n", ClickHouseCompression::None),
        ("compression: lz4\n", ClickHouseCompression::Lz4),
        (
            "compression: zstd\n",
            ClickHouseCompression::Zstd(ZSTD_DEFAULT_LEVEL),
        ),
        ("compression: \"zstd:9\"\n", ClickHouseCompression::Zstd(9)),
        ("compression: \"zstd:1\"\n", ClickHouseCompression::Zstd(1)),
        (
            "compression: \"zstd:22\"\n",
            ClickHouseCompression::Zstd(22),
        ),
    ] {
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!("{base}{yaml}")).unwrap();
        assert_eq!(cfg.compression, expected, "for `{yaml}`");
    }
}

#[test]
fn compression_rejects_invalid_strings_with_a_path() {
    let base = "table: t\n";
    for (value, input, needle) in [
        ("gzip", "gzip", "unknown compression"),
        // The off value is `none`, as for every other key that turns a
        // feature off, and the message names it.
        ("off", "off", "expected none, lz4"),
        ("\"zstd:0\"", "zstd:0", "[1, 22]"),
        ("\"zstd:23\"", "zstd:23", "[1, 22]"),
        ("\"zstd:99\"", "99", "[1, 22]"),
        ("\"zstd:hunter2\"", "hunter2", "invalid zstd level"),
    ] {
        let err =
            serde_yaml::from_str::<ClickHouseSinkConfig>(&format!("{base}compression: {value}\n"))
                .unwrap_err()
                .to_string();
        assert!(
            err.contains(needle),
            "expected `{needle}` for `{value}`: {err}"
        );
        assert!(
            !err.contains(input),
            "`{input}` echoed for `{value}`: {err}"
        );
    }
}

#[test]
fn format_parses_and_defaults_to_rowbinary() {
    let base = "table: t\n";
    for (yaml, expected) in [
        ("", ClickHouseFormat::RowBinary),
        ("format: rowbinary\n", ClickHouseFormat::RowBinary),
        ("format: native\n", ClickHouseFormat::Native),
    ] {
        let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!("{base}{yaml}")).unwrap();
        assert_eq!(cfg.format, expected, "for `{yaml}`");
    }
}

#[test]
fn validation_rejects_out_of_range_programmatic_zstd_level() {
    let mut cfg = ClickHouseSinkConfig::new("t");
    cfg.compression = ClickHouseCompression::Zstd(99);
    let err = ClickHouseSinkBuilder::new(cfg, store(&["http://a"])).unwrap_err();
    assert!(err.to_string().contains("[1, 22]"), "{err}");
}

/// A config built in code accepts the zstd levels the YAML parser
/// accepts, and no others.
#[test]
fn new_accepts_zstd_levels_one_through_twenty_two_only() {
    let zstd = |level| {
        let mut cfg = ClickHouseSinkConfig::new("t");
        cfg.compression = ClickHouseCompression::Zstd(level);
        cfg
    };
    for level in [1, 22] {
        if let Err(e) = ClickHouseSinkBuilder::new(zstd(level), store(&["http://a"])) {
            panic!("zstd level {level} must build: {e}");
        }
    }
    for level in [0, 23] {
        let msg = refusal(ClickHouseSinkBuilder::new(
            zstd(level),
            store(&["http://a"]),
        ));
        assert_eq!(
            msg,
            format!("sink.clickhouse.compression: zstd level must be in [1, 22] (got {level})")
        );
    }
}

/// `new` and the YAML defaults are two spellings of one config, so a
/// knob added to the struct has to reach both.
#[test]
fn new_matches_the_yaml_defaults() {
    let from_yaml: ClickHouseSinkConfig = serde_yaml::from_str(MINIMAL).unwrap();
    assert_eq!(ClickHouseSinkConfig::new("orders"), from_yaml);
}

/// The nested section has the same two spellings, and `new` must
/// produce one `ClickHouseSinkBuilder::new` accepts rather than one it
/// rejects.
#[test]
fn distributed_new_matches_the_yaml_defaults_and_builds() {
    let from_yaml: ClickHouseDistributedSection =
        serde_yaml::from_str("table: db.t_dist\n").unwrap();
    assert_eq!(ClickHouseDistributedSection::new("db.t_dist"), from_yaml);

    let mut cfg = ClickHouseSinkConfig::new("t");
    cfg.distributed = Some(ClickHouseDistributedSection::new("db.t_dist"));
    let _ = ClickHouseSinkBuilder::new(cfg, store(&["http://a:8123"]))
        .expect("a config built entirely from `new` passes validation");
}

/// A `distributed_check` key is refused as an unknown field.
#[test]
fn the_distributed_check_key_is_an_unknown_field() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
        "table: t\ndistributed_check: { cluster: c, table: d, sharding_key: id }\n",
    )));
    assert!(
        err.starts_with("sink.clickhouse.distributed_check: unknown field `distributed_check`"),
        "{err}"
    );
}

/// With no `endpoint`, the block's queries go to the store's first
/// replica of shard 0, and its messages start at the section's path.
#[test]
fn distributed_defaults_its_endpoint_to_the_first_replica() {
    let builder = ClickHouseSinkBuilder::from_component_config(&sinks_entry_over(
        "shards:\n\
         \x20 - replicas: [\"http://a:8123\", \"http://b:8123\"]\n\
         \x20 - replicas: [\"http://c:8123\", \"http://d:8123\"]\n",
        "table: db.t\ndistributed: { table: t_dist }",
    ))
    .unwrap();
    let block = builder.distributed.as_ref().expect("block captured");
    assert_eq!(block.at, "sinks.eu.clickhouse.distributed");
    assert_eq!(block.table, "t_dist");
    assert_eq!(block.sink_table, "db.t");
    assert_eq!(block.shards, 2);
    assert_eq!(block.endpoint.url(), "http://a:8123");
}

/// The write and probe endpoints are the store's replicas, in its
/// `[shard][replica]` order.
#[test]
fn the_endpoints_are_the_store_replicas_in_order() {
    let sink = build(
        ClickHouseSinkConfig::new("t"),
        &shards(&[&["http://a:8123", "http://b:8123"], &["http://c:8123"]]),
        || SystemRoots::from_certs(Vec::new()),
    )
    .unwrap();
    let urls = |set: &[Vec<ClickHouseEndpoint>]| -> Vec<Vec<String>> {
        set.iter()
            .map(|shard| shard.iter().map(|e| e.url().to_owned()).collect())
            .collect()
    };
    let want = vec![
        vec!["http://a:8123".to_owned(), "http://b:8123".to_owned()],
        vec!["http://c:8123".to_owned()],
    ];
    assert_eq!(urls(&sink.endpoints), want);
    assert_eq!(urls(&sink.probe_endpoints), want);
}

/// A sink built from a `sinks:` entry reports at the entry, as its decode
/// errors do.
#[test]
fn an_error_in_a_sinks_entry_names_the_entry() {
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&sinks_entry(
        "table: a.b.c\n",
    )));
    assert_eq!(
        err,
        "sinks.eu.clickhouse.table: `a.b.c` is not a valid (optionally database-qualified) \
         identifier"
    );

    let err = refusal(ClickHouseSinkBuilder::from_component_config(&sinks_entry(
        &format!("{MINIMAL}settings: {{insert_deduplicate: \"0\"}}\n"),
    )));
    assert!(
        err.starts_with(
            "sinks.eu.clickhouse: settings.\"insert_deduplicate\" cannot be overridden: "
        ),
        "{err}"
    );
}

const BAD_TABLE: &str = "table: a.b.c\n";
const BAD_TABLE_WHY: &str =
    "table: `a.b.c` is not a valid (optionally database-qualified) identifier";

/// A section built with `ComponentConfig::new` and never placed reports
/// at its tag alone.
#[test]
fn an_unplaced_section_reports_at_its_tag() {
    let section = spate_test::component_config(COMPONENT_TYPE, BAD_TABLE);
    assert_eq!(
        refusal(ClickHouseSinkBuilder::from_component_config(&section)),
        format!("clickhouse.{BAD_TABLE_WHY}")
    );
}

/// The config constructor refuses at the section's place in the pipeline,
/// as the builder does.
#[test]
fn config_from_component_config_refuses_at_the_section_path() {
    let unplaced = spate_test::component_config(COMPONENT_TYPE, BAD_TABLE);
    assert_eq!(
        refusal(ClickHouseSinkConfig::from_component_config(&unplaced)),
        format!("clickhouse.{BAD_TABLE_WHY}")
    );
    assert_eq!(
        refusal(ClickHouseSinkConfig::from_component_config(&sinks_entry(
            BAD_TABLE
        ))),
        format!("sinks.eu.clickhouse.{BAD_TABLE_WHY}")
    );
}

/// The config and the builder refuse a section that names another
/// component, at the section's path.
#[test]
fn a_section_for_another_component_is_refused() {
    let other = spate_test::component_config("kafka", MINIMAL);
    let want = "kafka: names `kafka`, but the component reading it takes `clickhouse`; \
                name it `clickhouse:`";
    assert_eq!(
        refusal(ClickHouseSinkConfig::from_component_config(&other)),
        want
    );
    assert_eq!(
        refusal(ClickHouseSinkBuilder::from_component_config(&other)),
        want
    );
}

/// `validate` checks the configuration rules at `sink.clickhouse`, and
/// the store's leaves the CA file to the builder.
#[test]
fn validate_refuses_without_building() {
    assert_eq!(
        refusal(ClickHouseSinkConfig::new("a.b.c").validate()),
        format!("sink.clickhouse.{BAD_TABLE_WHY}")
    );

    let mut missing_ca = store(&["https://a"]);
    missing_ca.tls.root_ca = Some("/nonexistent/ca.pem".into());
    missing_ca
        .validate()
        .expect("the CA file is the builder's to load");
    assert!(
        refusal(ClickHouseSinkBuilder::new(
            ClickHouseSinkConfig::new("t"),
            missing_ca
        ))
        .starts_with("clickhouse.tls.root_ca: `/nonexistent/ca.pem`: "),
    );
}

/// Each rule names the key it refuses, with a shard element by its index
/// in the form decode errors use.
#[test]
fn each_rule_names_the_key_it_refuses() {
    let block = |rest: &str| format!("distributed: {{{rest}}}\n");
    let cases = [
        (
            "database: \"bad-db\"\n".to_owned(),
            "database: `bad-db` is not a valid identifier",
        ),
        (
            block("table: \"a.b.c\""),
            "distributed.table: `a.b.c` is not a valid (optionally database-qualified) identifier",
        ),
        (
            block("table: \"d; DROP\""),
            "distributed.table: `d; DROP` is not a valid (optionally database-qualified) identifier",
        ),
        (
            block("table: d, endpoint: \"ftp://e\""),
            "distributed.endpoint: must be a URL with scheme http or https; found ftp",
        ),
        (
            block("table: d, endpoint: \"http://e/#x\""),
            "distributed.endpoint: carries a fragment; write a `#` in the path as `%23`",
        ),
    ];
    for (body, want) in cases {
        let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
            &format!("table: t\n{body}"),
        )));
        assert_eq!(err, format!("sink.clickhouse.{want}"), "{body}");
    }
    let err = refusal(ClickHouseSinkBuilder::from_component_config(&component(
        "table: \"a.b.c\"\n",
    )));
    assert_eq!(
        err,
        "sink.clickhouse.table: `a.b.c` is not a valid (optionally database-qualified) identifier"
    );
}
