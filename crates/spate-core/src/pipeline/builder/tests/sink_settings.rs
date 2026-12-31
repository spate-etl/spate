use super::*;
use bytesize::ByteSize;

/// A sink section assigned to the config in code carries no label, and
/// its `chunk:` errors still name the sink, from `validate`, from
/// `SinkOptions::resolve` and at build.
#[test]
fn a_chunk_mistake_names_a_sink_assigned_in_code() {
    use crate::config::{PipelineConfig, PipelineSection, YamlValue};
    let memory = || ComponentConfig::new("memory", YamlValue::Mapping(Default::default()));
    let zero = || fake_section("chunk: { target_bytes: 0 }");
    let base = || {
        let mut config = PipelineConfig::new(PipelineSection::new("demo"), memory(), memory());
        // The default `0.0.0.0:9090` would be bound at build.
        config.admin.listen = None;
        config
    };
    let mut multi = base();
    multi.sink = None;
    multi.sinks = Some(std::collections::BTreeMap::from([(
        "eu".to_owned(),
        zero(),
    )]));
    let mut single = base();
    single.sink = Some(zero());
    for (config, name, want) in [
        (multi, "eu", "sinks.eu.chunk.target_bytes"),
        (single, "default", "sink.chunk.target_bytes"),
    ] {
        let want = format!("{want}: must be greater than zero");
        assert_eq!(config.validate().expect_err("refused").to_string(), want);
        let resolved = SinkOptions::default()
            .resolve(&config, name, SinkPoolConfig::default())
            .map(drop)
            .expect_err("refused by resolve");
        assert_eq!(resolved.to_string(), want);
        let built = Pipeline::from_config(config)
            .map(drop)
            .expect_err("refused at build");
        assert_eq!(built.to_string(), want);
    }
}

/// A `chunk:` mistake on a `sinks:` entry reads the same whether config
/// load, `SinkOptions::resolve` or the builder catches it, and on the
/// `sink:` form names the section.
#[test]
fn a_chunk_mistake_reads_the_same_at_load_and_at_build() {
    use crate::config::{PipelineConfig, PipelineSection, YamlValue};
    use std::collections::BTreeMap;
    let load = |sinks: &str| {
        let yaml = format!("pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n{sinks}");
        PipelineConfig::from_str(&yaml)
            .expect_err("refused at load")
            .to_string()
    };
    let in_code = |body: &str| {
        let cfg = PipelineConfig::new_multi_sink(
            PipelineSection::new("demo"),
            ComponentConfig::new("memory", YamlValue::Mapping(Default::default())),
            BTreeMap::from([(
                "eu".to_owned(),
                ComponentConfig::new("fake", YamlValue::Null),
            )]),
        );
        let mut cfg = cfg;
        cfg.admin.listen = None;
        cfg.sinks = Some(BTreeMap::from([("eu".to_owned(), fake_section(body))]));
        let resolved = SinkOptions::default()
            .resolve(&cfg, "eu", SinkPoolConfig::default())
            .map(drop)
            .expect_err("refused by resolve")
            .to_string();
        let built = Pipeline::from_config(cfg)
            .map(drop)
            .expect_err("refused at build")
            .to_string();
        (resolved, built)
    };
    for (body, want) in [
        (
            "chunk: { target_bytes: 0 }",
            "sinks.eu.chunk.target_bytes: must be greater than zero",
        ),
        (
            "chunk: { bogus: 1 }",
            "sinks.eu.chunk.bogus: unknown field `bogus`, expected `target_bytes` or \
             `encode_policy`",
        ),
    ] {
        assert_eq!(
            load(&format!("sinks:\n  eu: {{ fake: {{}}, {body} }}\n")),
            want
        );
        let (resolved, built) = in_code(body);
        assert_eq!(resolved, want);
        assert_eq!(built, want);
    }
    assert_eq!(
        load("sink: { fake: {}, chunk: { target_bytes: 0 } }\n"),
        "sink.chunk.target_bytes: must be greater than zero"
    );
}

#[test]
fn yaml_and_programmatic_chunk_on_one_sink_collide() {
    // Decl-once: setting the YAML `chunk:` block AND `SinkOptions::with_chunk`
    // on the same sink is a config error, not a silent override.
    let mut config = test_config(1);
    config.sink = Some(fake_section("chunk: { target_bytes: 128KiB }"));
    let err = Pipeline::from_config(config)
        .expect("builder")
        .sink_with(
            null_sink(1),
            SinkOptions::default().with_chunk(ChunkConfig::default()),
        )
        .err();
    assert!(
        matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if m.contains("exactly one place")),
        "{err:?}"
    );
}

#[test]
fn programmatic_zero_target_bytes_is_rejected_at_install() {
    let err = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink_with(
            null_sink(1),
            SinkOptions::default().with_chunk(ChunkConfig {
                target_bytes: 0,
                encode_policy: crate::error::ErrorPolicy::Skip,
            }),
        )
        .err();
    assert!(
        matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if m.contains("chunk.target_bytes")),
        "{err:?}"
    );
}

/// Pins that a pool built in code is held to `SinkPoolConfig::validate`
/// when the builder installs it, naming the sink and the key.
#[test]
fn programmatic_invalid_pool_is_rejected_at_install() {
    let pool = |mutate: fn(&mut SinkPoolConfig)| {
        let mut pool = SinkPoolConfig::default();
        mutate(&mut pool);
        pool
    };
    let cases = [
        (
            pool(|c| c.batch.max_rows = 0),
            "batch.max_rows: must be at least 1",
        ),
        (
            pool(|c| c.inflight.max_per_shard = 0),
            "inflight.max_per_shard: must be at least 1",
        ),
        (
            pool(|c| c.batch.max_bytes = ByteSize::b(0)),
            "batch.max_bytes: must be greater than zero",
        ),
        (
            pool(|c| c.retry.initial = Duration::ZERO),
            "retry.initial: must be greater than zero",
        ),
        (
            pool(|c| c.retry.max = Duration::ZERO),
            "retry.max: must be greater than zero",
        ),
        (
            pool(|c| c.breaker.open_for = Duration::ZERO),
            "breaker.open_for: must be from 1ns to 1year; found 0s",
        ),
        (
            pool(|c| c.breaker.failure_threshold = 0),
            "breaker.failure_threshold: must be at least 1",
        ),
    ];
    for (pool, key) in cases {
        let sink = SinkParts::new("null", NullWriter, vec![vec![()]], pool);
        let err = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(sink)
            .err();
        let want = format!("sink: {key}");
        assert!(
            matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if *m == want),
            "{err:?}"
        );
    }
    // A named sink installed beside the `sink:` form reads as a `sinks:`
    // entry.
    let sink = SinkParts::new(
        "null",
        NullWriter,
        vec![vec![()]],
        pool(|c| c.batch.max_rows = 0),
    );
    let err = Pipeline::from_config(test_config(1))
        .expect("builder")
        .add_sink_with("eu", sink, SinkOptions::default())
        .err();
    assert!(
        matches!(
            &err,
            Some(BuildError::Config(ConfigError::Validation(m)))
                if m == "sinks.eu: batch.max_rows: must be at least 1"
        ),
        "{err:?}"
    );
}

/// Pins that an invalid pool fails before the builder claims any metric
/// series. A live pipeline already owns the sink's series, and the
/// rejected install still reports the pool error.
#[test]
fn an_invalid_pool_is_rejected_before_its_series_are_claimed() {
    let named = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name = "pool-check-order".into();
        cfg
    };
    let _live = Pipeline::from_config(named())
        .expect("builder")
        .sink(null_sink(1))
        .expect("the live pipeline claims the sink series");
    let mut pool = SinkPoolConfig::default();
    pool.batch.max_rows = 0;
    let sink = SinkParts::new("null", NullWriter, vec![vec![()]], pool);
    let err = Pipeline::from_config(named())
        .expect("builder")
        .sink(sink)
        .err();
    assert!(
        matches!(
            &err,
            Some(BuildError::Config(ConfigError::Validation(m)))
                if m == "sink: batch.max_rows: must be at least 1"
        ),
        "{err:?}"
    );
}

#[test]
fn each_split_branch_resolves_its_own_chunk() {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..1, 1..2]),
        }]));

    let mut config = test_config(1);
    config.sink = None;
    let mut sinks = std::collections::BTreeMap::new();
    sinks.insert(
        "a".to_string(),
        fake_section("chunk: { target_bytes: 128KiB }"),
    );
    sinks.insert(
        "b".to_string(),
        fake_section("chunk: { target_bytes: 512KiB }"),
    );
    config.sinks = Some(sinks);

    let captured: Arc<Mutex<Vec<(usize, usize)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = Arc::clone(&captured);
    let chain_shared = Arc::new(ChainShared::default());
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    let runtime = Pipeline::from_config(config)
        .expect("builder")
        .add_sink("a", null_sink(1))
        .expect("sink a")
        .add_sink("b", null_sink(1))
        .expect("sink b")
        .chains(move |ctx| {
            cap.lock().unwrap().push((
                ctx.sink("a").chunk.target_bytes,
                ctx.sink("b").chunk.target_bytes,
            ));
            fake_chain(&cs, &log)
        })
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");

    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "chain factory ran", || {
        !captured.lock().unwrap().is_empty()
    });
    shutdown.trigger();
    let _ = join.join().unwrap();

    assert_eq!(
        captured.lock().unwrap()[0],
        (128 * 1024, 512 * 1024),
        "each branch resolves its own per-sink chunk"
    );
}

/// Drive a capture of `ctx.chunk()` through a full assembly, shared by
/// the YAML-block and `with_chunk` propagation tests below.
fn captured_default_chunk(
    build: impl FnOnce(Pipeline) -> Result<Pipeline, BuildError>,
    config: PipelineConfig,
) -> usize {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..1, 1..2]),
        }]));
    let captured: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = Arc::clone(&captured);
    let chain_shared = Arc::new(ChainShared::default());
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    let runtime = build(Pipeline::from_config(config).expect("builder"))
        .expect("sink install")
        .chains(move |ctx| {
            cap.lock().unwrap().push(ctx.chunk().target_bytes);
            fake_chain(&cs, &log)
        })
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");

    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "chain factory ran", || {
        !captured.lock().unwrap().is_empty()
    });
    shutdown.trigger();
    let _ = join.join().unwrap();
    let captured = captured.lock().unwrap();
    captured[0]
}

#[test]
fn default_sink_yaml_chunk_reaches_ctx_chunk() {
    // The headline single-sink path: `sink.chunk` must arrive at
    // the chain factory via `ctx.chunk()`, not silently stay the default.
    let mut config = test_config(1);
    config.sink = Some(fake_section("chunk: { target_bytes: 128KiB }"));
    let bytes = captured_default_chunk(|p| p.sink(null_sink(1)), config);
    assert_eq!(bytes, 128 * 1024, "YAML chunk block reaches ctx.chunk()");
}

#[test]
fn with_chunk_reaches_ctx_chunk() {
    let bytes = captured_default_chunk(
        |p| {
            p.sink_with(
                null_sink(1),
                SinkOptions::default().with_chunk(ChunkConfig {
                    target_bytes: 96 * 1024,
                    encode_policy: crate::error::ErrorPolicy::Skip,
                }),
            )
        },
        test_config(1),
    );
    assert_eq!(bytes, 96 * 1024, "with_chunk reaches ctx.chunk()");
}

/// The slot count of the queues installed for the sink `name`.
fn installed_capacity(p: &Pipeline, name: &str) -> usize {
    let (_, assembly) = p.sinks.iter().find(|(n, _)| n == name).expect("installed");
    assembly.queues.capacity()
}

/// The message of a config error from installing `options` on the default
/// sink of `config`.
fn install_error(config: PipelineConfig, options: SinkOptions) -> String {
    match Pipeline::from_config(config)
        .expect("builder")
        .sink_with(null_sink(1), options)
    {
        Err(BuildError::Config(e)) => e.to_string(),
        Err(other) => panic!("not a config error: {other:?}"),
        Ok(_) => panic!("installed"),
    }
}

/// The YAML `queue:` block reaches the installed queues, sized from the
/// sink's own chunk: 2 MiB of 128 KiB chunks is 16 slots, which neither
/// the default (8) nor the default chunk (32) gives.
#[test]
fn the_yaml_queue_sizes_the_installed_queues_from_the_sink_chunk() {
    let mut config = test_config(1);
    config.sink = Some(fake_section(
        "queue: { max_bytes: 2MiB }\nchunk: { target_bytes: 128KiB }",
    ));
    let p = Pipeline::from_config(config)
        .expect("builder")
        .sink(null_sink(2))
        .expect("installed");
    assert_eq!(installed_capacity(&p, "default"), 16);
}

/// Pins that a sink with no `queue:` keeps 8 slots whatever its chunk size.
#[test]
fn an_unset_queue_keeps_eight_slots() {
    let mut config = test_config(1);
    config.sink = Some(fake_section("chunk: { target_bytes: 1MiB }"));
    let p = Pipeline::from_config(config)
        .expect("builder")
        .sink(null_sink(1))
        .expect("installed");
    assert_eq!(installed_capacity(&p, "default"), 8);
}

/// A queue set in code meets the same bounds as one in YAML.
#[test]
fn a_queue_set_in_code_is_bounded_at_install() {
    let too_many = (tokio::sync::Semaphore::MAX_PERMITS as u64) + 1;
    for (bytes, want) in [
        (0, "sink.queue.max_bytes: must be greater than zero"),
        (too_many, "sink.queue.max_bytes: makes "),
    ] {
        let options = SinkOptions::default()
            .with_chunk(chunk_of(1))
            .with_queue(QueueSection::new(bytes));
        let err = install_error(test_config(1), options);
        assert!(err.starts_with(want), "{bytes}: {err}");
    }
}

/// A zero chunk set in code is refused before the queue divides by it.
#[test]
fn a_zero_chunk_with_a_queue_is_refused_not_a_panic() {
    let options = SinkOptions::default()
        .with_chunk(chunk_of(0))
        .with_queue(QueueSection::new(1024 * 1024));
    assert_eq!(
        install_error(test_config(1), options),
        "invalid configuration: sink: chunk.target_bytes: must be greater than zero"
    );
}

/// Each framework key is taken from one place: YAML and `SinkOptions`
/// together on one sink are refused, naming the sink and the key.
#[test]
fn each_key_set_in_yaml_and_in_code_collides() {
    let cases: [(&str, SinkOptions); 5] = [
        (
            "queue: { max_bytes: 1MiB }",
            SinkOptions::default().with_queue(QueueSection::new(1024 * 1024)),
        ),
        (
            "batch: {}",
            SinkOptions::default().with_batch(BatchSection::default()),
        ),
        (
            "inflight: {}",
            SinkOptions::default().with_inflight(InflightSection::default()),
        ),
        (
            "retry: {}",
            SinkOptions::default().with_retry(RetrySection::default()),
        ),
        (
            "breaker: {}",
            SinkOptions::default().with_breaker(BreakerSection::default()),
        ),
    ];
    for (block, options) in cases {
        let key = block.split(':').next().expect("key");
        let mut config = test_config(1);
        config.sink = Some(fake_section(block));
        assert_eq!(
            install_error(config, options),
            format!(
                "invalid configuration: sink: set `{key}` in exactly one place, the YAML `{key}:` block or \
                 `SinkOptions::with_{key}`, not both"
            )
        );
    }
}

/// A pool resolved for the default sink of a config whose section holds
/// `blocks`, over `base`.
fn resolve_pool(
    blocks: &str,
    options: &SinkOptions,
    base: SinkPoolConfig,
) -> Result<SinkPoolConfig, String> {
    let mut config = test_config(1);
    config.sink = Some(fake_section(blocks));
    options
        .resolve(&config, "default", base)
        .map(|r| r.pool)
        .map_err(|e| e.to_string())
}

/// A YAML pool block overlays the connector's base field by field, and a
/// block set in code replaces it whole.
#[test]
fn a_yaml_pool_block_overlays_the_base_and_code_replaces_it() {
    let mut base = SinkPoolConfig::default();
    base.batch.max_bytes = ByteSize::b(1_000_001);
    base.retry.max_attempts = 5;
    base.breaker.failure_threshold = 9;
    base.inflight.max_per_shard = 6;
    let none = SinkOptions::default();

    let pool = resolve_pool(
        "batch: { max_rows: 7 }\nretry: { initial: 1ms }\nbreaker: { open_for: 2s }",
        &none,
        base,
    )
    .expect("resolves");
    assert_eq!(
        (pool.batch.max_rows, pool.batch.max_bytes),
        (7, ByteSize::b(1_000_001))
    );
    assert_eq!(
        (pool.retry.initial, pool.retry.max_attempts),
        (Duration::from_millis(1), 5)
    );
    assert_eq!(
        (pool.breaker.open_for, pool.breaker.failure_threshold),
        (Duration::from_secs(2), 9)
    );
    assert_eq!(pool.inflight.max_per_shard, 6);

    let code = SinkOptions::default().with_batch(BatchSection::default());
    let pool = resolve_pool("{}", &code, base).expect("resolves");
    assert_eq!(pool.batch, BatchSection::default());
}

/// An overlay block is decoded with its path, and the merged pool is held
/// to `SinkPoolConfig::validate`.
#[test]
fn a_bad_yaml_pool_block_is_refused_at_install() {
    let none = SinkOptions::default();
    let base = SinkPoolConfig::default();
    let err = resolve_pool("batch: { max_rowz: 1 }", &none, base).unwrap_err();
    assert!(
        err.starts_with("sink.batch.max_rowz: unknown field"),
        "{err}"
    );
    let err = resolve_pool("inflight: { max_per_shard: 0 }", &none, base).unwrap_err();
    assert!(
        err.starts_with("invalid configuration: sink: inflight.max_per_shard"),
        "{err}"
    );
    let err = resolve_pool("retry: { max: 50ms }", &none, base).unwrap_err();
    assert!(
        err.starts_with("invalid configuration: sink: retry.initial"),
        "{err}"
    );
}

/// A framework block on a sink section that nothing installs is warned
/// about, one block at a time.
#[test]
fn each_block_on_a_sink_nothing_installs_is_warned_about() {
    for block in [
        "queue: { max_bytes: 1MiB }",
        "chunk: {}",
        "batch: {}",
        "inflight: {}",
        "retry: {}",
        "breaker: {}",
        "store: events",
        "encoder: { lines: {} }",
    ] {
        let key = block.split(':').next().expect("key");
        let mut config = test_config(1);
        config.sink = None;
        config.sinks = Some(std::collections::BTreeMap::from([
            ("hot".to_owned(), fake_section("{}")),
            ("cold".to_owned(), fake_section(block)),
        ]));
        if key == "store" {
            config = config.with_store("events", ComponentConfig::new("kafka", Null));
        }
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let (source, shared, _script) = FakeSource::new();
            let chain_shared = Arc::new(ChainShared::default());
            let runtime = Pipeline::from_config(config)
                .expect("builder")
                .add_sink("hot", null_sink(1))
                .expect("installed")
                .chains(move |_| fake_chain(&chain_shared, &shared))
                .with_options(test_options())
                .into_runtime(source)
                .expect("into_runtime");
            drop(runtime);
        });
        let warned: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("no sink was installed"))
            .collect();
        assert_eq!(warned.len(), 1, "{key}: {lines:?}");
        assert!(warned[0].contains(&format!("`{key}`")), "{key}: {lines:?}");
        assert!(warned[0].contains("cold"), "{key}: {lines:?}");
    }
}

/// The YAML `queue:` and `chunk:` blocks reach the installed sink as
/// `SinkOptions::resolve` reads them.
#[test]
fn resolve_gives_what_add_sink_with_installs() {
    let mut config = test_config(1);
    config.sink = Some(fake_section(
        "queue: { max_bytes: 3MiB }\nchunk: { target_bytes: 256KiB }",
    ));
    let resolved = SinkOptions::default()
        .resolve(&config, "default", SinkPoolConfig::default())
        .expect("resolves");
    assert_eq!(resolved.queue_capacity, 12);
    let p = Pipeline::from_config(config)
        .expect("builder")
        .sink(null_sink(1))
        .expect("installed");
    assert_eq!(installed_capacity(&p, "default"), resolved.queue_capacity);
    let (_, assembly) = &p.sinks[0];
    assert_eq!(assembly.chunk.target_bytes, resolved.chunk.target_bytes);
}

#[test]
fn a_body_chunk_is_rejected_by_from_config() {
    // A sink that decodes no body would ignore a `chunk:` in it, so
    // `from_config` refuses one in any body of a config built in code.
    let chunk = || serde_yaml::from_str("chunk: { target_bytes: 64KiB }").expect("yaml");
    let mut on_source = test_config(1);
    on_source.source = ComponentConfig::new("fake", chunk());
    let mut on_sink = test_config(1);
    on_sink.sink = Some(SinkSection::new(ComponentConfig::new("capture", chunk())));
    for (config, want) in [
        (
            on_source,
            "fake.chunk: is reserved, and no component reads it from its body",
        ),
        (
            on_sink,
            "capture.chunk: is reserved, and no component reads it from its body",
        ),
    ] {
        let Err(err) = Pipeline::from_config(config) else {
            panic!("built")
        };
        assert_eq!(err.to_string(), want);
    }
}
