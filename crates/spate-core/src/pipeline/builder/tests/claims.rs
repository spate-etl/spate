use super::*;
use crate::config::FeedSection;

/// A pipeline over `test_config` that declares each of `names` as an `ip`
/// lookup.
fn with_lookups(names: &[&str]) -> Pipeline {
    let cfg = names.iter().fold(test_config(1), |cfg, name| {
        cfg.with_lookup(name, ComponentConfig::new("ip", serde_yaml::Value::Null))
    });
    Pipeline::from_config(cfg).expect("builder")
}

/// A claim hands out the declared entry, and an undeclared name is
/// refused with the declared names, claimed nothing, every time.
#[test]
fn claim_lookup_hands_out_the_declared_entry() {
    let pipeline = with_lookups(&["geo"]);
    let geo = pipeline.claim_lookup("geo").expect("declared");
    assert_eq!(
        geo.path().invalid("url", "is required").to_string(),
        "lookups.geo.ip.url: is required"
    );
    for _ in 0..2 {
        let err = pipeline.claim_lookup("goe").expect_err("undeclared");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid configuration: no lookup named \"goe\" (configured: [\"geo\"])"
        );
    }
}

/// A second claim of one name is refused, so the table is built once.
#[test]
fn a_second_claim_of_a_lookup_is_refused() {
    let pipeline = with_lookups(&["geo"]);
    pipeline.claim_lookup("geo").expect("first claim");
    assert!(matches!(
        pipeline.claim_lookup("geo"),
        Err(BuildError::DuplicateLookup(name)) if name == "geo"
    ));
}

/// `into_runtime` refuses the first declared lookup in name order that
/// nothing claimed, and starts once every one is claimed.
#[test]
fn into_runtime_refuses_an_unclaimed_lookup() {
    fn into_runtime(claimed: &[&str]) -> Result<(), BuildError> {
        let pipeline = with_lookups(&["geo", "asn"]);
        for name in claimed {
            pipeline.claim_lookup(name).expect("declared");
        }
        let (source, _shared, _script) = FakeSource::new();
        pipeline
            .sink(null_sink(1))
            .expect("sink")
            .chains(|_| unreachable!("into_runtime builds no chain"))
            .into_runtime(source)
            .map(drop)
    }
    for (claimed, want) in [(&[][..], "asn"), (&["asn"][..], "geo")] {
        let err = into_runtime(claimed).expect_err("an unclaimed lookup");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert!(
            err.to_string()
                .starts_with(&format!("lookups.{want}: declared, but")),
            "{claimed:?}: {err}"
        );
    }
    into_runtime(&["asn", "geo"]).expect("every lookup claimed");
}

fn with_custom(entries: &[(&str, serde_yaml::Value)]) -> Pipeline {
    let cfg = entries.iter().fold(test_config(1), |cfg, (name, value)| {
        cfg.with_custom(name, value.clone())
    });
    Pipeline::from_config(cfg).expect("builder")
}

/// A claim decodes the declared entry, any number of times, and an
/// undeclared name is refused with the declared names.
#[test]
fn claim_custom_decodes_the_declared_entry() {
    let pipeline = with_custom(&[("retries", serde_yaml::Value::from(3))]);
    for _ in 0..2 {
        assert_eq!(
            pipeline.claim_custom::<u32>("retries").expect("declared"),
            3
        );
    }
    let err = pipeline
        .claim_custom::<u32>("retires")
        .expect_err("undeclared");
    assert!(matches!(err, BuildError::Config(_)), "{err:?}");
    assert_eq!(
        err.to_string(),
        "invalid configuration: no custom entry named \"retires\" (configured: [\"retries\"])"
    );
}

/// `into_runtime` refuses the first declared custom entry in name order
/// that nothing claimed, and starts once every one is claimed. A claim
/// whose decode fails claims nothing.
#[test]
fn into_runtime_refuses_an_unclaimed_custom_entry() {
    fn into_runtime(claimed: &[&str]) -> Result<(), BuildError> {
        let pipeline = with_custom(&[
            ("retries", serde_yaml::Value::from(3)),
            ("mode", serde_yaml::Value::from("strict")),
        ]);
        pipeline
            .claim_custom::<u32>("mode")
            .expect_err("a string is no number");
        for name in claimed {
            pipeline
                .claim_custom::<serde_yaml::Value>(name)
                .expect("declared");
        }
        let (source, _shared, _script) = FakeSource::new();
        pipeline
            .sink(null_sink(1))
            .expect("sink")
            .chains(|_| unreachable!("into_runtime builds no chain"))
            .into_runtime(source)
            .map(drop)
    }
    for (claimed, want) in [(&[][..], "mode"), (&["mode"][..], "retries")] {
        let err = into_runtime(claimed).expect_err("an unclaimed entry");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert!(
            err.to_string()
                .starts_with(&format!("custom.{want}: declared, but")),
            "{claimed:?}: {err}"
        );
    }
    into_runtime(&["mode", "retries"]).expect("every entry claimed");
}

/// A claim hands out a declared sink's encoder block, `None` for a sink
/// that declares none, and refuses an undeclared sink with the declared
/// names. A block can be claimed again.
#[test]
fn claim_encoder_hands_out_the_block_of_a_declared_sink() {
    let pipeline = Pipeline::from_config(test_config(1)).expect("builder");
    assert_eq!(pipeline.claim_encoder("default").expect("declared"), None);

    let cfg = test_config(1).with_encoder("default", ComponentConfig::new("lines", Null));
    let pipeline = Pipeline::from_config(cfg).expect("builder");
    for _ in 0..2 {
        let encoder = pipeline.claim_encoder("default").expect("declared");
        assert_eq!(
            encoder
                .expect("a block")
                .path()
                .invalid("x", "y")
                .to_string(),
            "sink.encoder.lines.x: y"
        );
    }
    let err = pipeline.claim_encoder("eu").expect_err("undeclared");
    assert!(matches!(err, BuildError::Config(_)), "{err:?}");
    assert!(err.to_string().contains("no sink named \"eu\""), "{err}");
}

/// A claimed encoder block carries the store it names, for the format
/// to read with `store_of`.
#[test]
fn a_claimed_encoder_block_carries_its_store() {
    let cfg = test_config(1)
        .with_encoder(
            "default",
            ComponentConfig::new("lines", Null).with_store_name("sr"),
        )
        .with_store("sr", ComponentConfig::new("schema_registry", Null));
    let pipeline = Pipeline::from_config(cfg).expect("builder");
    let encoder = pipeline
        .claim_encoder("default")
        .expect("declared")
        .expect("a block");
    let store = encoder.store_of("schema_registry").expect("attached");
    assert_eq!(
        store.path().invalid("url", "is required").to_string(),
        "stores.sr.schema_registry.url: is required"
    );
}

/// `into_runtime` refuses the first installed sink, in install order,
/// whose encoder block nothing claimed, so one sink's claim does not
/// cover another's. It starts once each block is claimed.
#[test]
fn into_runtime_refuses_an_unclaimed_encoder_on_an_installed_sink() {
    fn into_runtime(cfg: PipelineConfig, claimed: &[&str]) -> Result<(), BuildError> {
        let names = cfg.sink_names();
        let mut pipeline = Pipeline::from_config(cfg).expect("builder");
        for name in claimed {
            pipeline.claim_encoder(name).expect("declared");
        }
        for name in ["hot", "cold"]
            .iter()
            .filter(|n| names.iter().any(|m| m == *n))
        {
            pipeline = pipeline.add_sink(*name, null_sink(1)).expect("installed");
        }
        if names == ["default"] {
            pipeline = pipeline.sink(null_sink(1)).expect("installed");
        }
        let (source, shared, _script) = FakeSource::new();
        let chain_shared = Arc::new(ChainShared::default());
        pipeline
            .chains(move |_| fake_chain(&chain_shared, &shared))
            .with_options(test_options())
            .into_runtime(source)
            .map(drop)
    }
    let two = || {
        let mut cfg = test_config(1);
        cfg.sink = None;
        cfg.sinks = Some(std::collections::BTreeMap::from([
            ("hot".to_owned(), fake_section("{}")),
            ("cold".to_owned(), fake_section("{}")),
        ]));
        cfg.with_encoder("hot", ComponentConfig::new("lines", Null))
            .with_encoder("cold", ComponentConfig::new("lines", Null))
    };
    for (claimed, want) in [
        (&[][..], "hot"),
        (&["hot"][..], "cold"),
        (&["cold"][..], "hot"),
    ] {
        let err = into_runtime(two(), claimed).expect_err("an unclaimed encoder");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        let text = err.to_string();
        assert!(
            text.starts_with(&format!(
                "sinks.{want}.encoder: declared, but nothing claimed it"
            )),
            "{claimed:?}: {text}"
        );
        assert!(
            text.contains("reads no `encoder:`") && text.contains("Pipeline::claim_encoder"),
            "{text}"
        );
    }
    into_runtime(two(), &["hot", "cold"]).expect("every block claimed");

    let single = || test_config(1).with_encoder("default", ComponentConfig::new("lines", Null));
    let err = into_runtime(single(), &[]).expect_err("an unclaimed encoder");
    assert!(
        err.to_string().starts_with("sink.encoder: declared, but"),
        "{err}"
    );
    into_runtime(single(), &["default"]).expect("claimed");
}

/// A section assigned to the config after `with_store` gets its store
/// from `Pipeline::from_config`.
#[test]
fn from_config_attaches_a_store_to_a_section_assigned_late() {
    let mut cfg = test_config(1).with_store("jobs", ComponentConfig::new("queue", Null));
    cfg.feed = Some(FeedSection::new(
        ComponentConfig::new("queue", Null).with_store_name("jobs"),
    ));
    let feed = cfg.feed.as_ref().expect("feed").backend();
    assert_eq!(feed.store(), None, "not attached before the build");
    let pipeline = Pipeline::from_config(cfg).expect("builder");
    let feed = pipeline.config().feed.as_ref().expect("feed").backend();
    assert_eq!(
        feed.store_of("queue")
            .expect("attached")
            .path()
            .invalid("x", "y")
            .to_string(),
        "stores.jobs.queue.x: y"
    );
}

/// A pipeline over `test_config` that declares each of `names` as a
/// `kafka` store.
fn with_stores(names: &[&str]) -> PipelineConfig {
    names.iter().fold(test_config(1), |cfg, name| {
        cfg.with_store(name, ComponentConfig::new("kafka", Null))
    })
}

/// A store claim hands out the declared store every time, and an
/// undeclared name is refused with the declared names.
#[test]
fn claim_store_hands_out_the_declared_store() {
    let pipeline = Pipeline::from_config(with_stores(&["events"])).expect("builder");
    for _ in 0..2 {
        let events = pipeline.claim_store("events").expect("declared");
        assert_eq!(events.component_type(), "kafka");
    }
    let err = pipeline.claim_store("event").expect_err("undeclared");
    assert!(matches!(err, BuildError::Config(_)), "{err:?}");
    assert_eq!(
        err.to_string(),
        "invalid configuration: no store named \"event\" (configured: [\"events\"])"
    );
}

/// `into_runtime` refuses the first store in name order that no section
/// named and no code claimed. A store named from any one section, or
/// claimed, is used. An unclaimed lookup is reported first.
#[test]
fn into_runtime_refuses_an_unused_store() {
    fn into_runtime(cfg: PipelineConfig, claimed: &[&str]) -> Result<(), BuildError> {
        let pipeline = Pipeline::from_config(cfg).expect("builder");
        for name in claimed {
            pipeline.claim_store(name).expect("declared");
        }
        let (source, _shared, _script) = FakeSource::new();
        pipeline
            .sink(null_sink(1))
            .expect("sink")
            .chains(|_| unreachable!("into_runtime builds no chain"))
            .into_runtime(source)
            .map(drop)
    }
    let unused = |cfg: PipelineConfig, claimed: &[&str]| {
        into_runtime(cfg, claimed)
            .expect_err("an unused store")
            .to_string()
    };
    assert!(
        unused(with_stores(&["geo", "asn"]), &[])
            .starts_with("stores.asn: declared, but nothing used it"),
    );
    assert!(unused(with_stores(&["geo", "asn"]), &["asn"]).starts_with("stores.geo: "));
    into_runtime(with_stores(&["geo", "asn"]), &["asn", "geo"]).expect("both claimed");

    let named = |section: &str| {
        let mut cfg = with_stores(&["events"]);
        let backend = || ComponentConfig::new("fake", Null).with_store_name("events");
        match section {
            "source" => cfg.source = backend(),
            "deserializer" => cfg.deserializer = Some(backend()),
            "sink" => cfg.sink = Some(SinkSection::new(backend())),
            "feed" => cfg.feed = Some(FeedSection::new(backend())),
            "encoder" => cfg = cfg.with_encoder("default", backend()),
            _ => unreachable!(),
        }
        cfg
    };
    for section in ["source", "deserializer", "sink", "feed", "encoder"] {
        let result = into_runtime(named(section), &[]);
        assert!(
            !matches!(&result, Err(e) if e.to_string().starts_with("stores.")),
            "{section}: {result:?}"
        );
    }

    let lookup_first =
        with_stores(&["events"]).with_lookup("geo", ComponentConfig::new("ip", Null));
    assert!(unused(lookup_first, &[]).starts_with("lookups.geo: "));
}

/// A claim counts in its own section only.
#[test]
fn a_claim_is_keyed_by_its_section() {
    let claims = Claims::default();
    assert!(claims.mark("a", "x"));
    assert!(!claims.mark("a", "x"));
    assert_eq!(claims.first_unclaimed("a", ["x"]), None);
    assert_eq!(claims.first_unclaimed("b", ["x"]), Some("x"));
}
