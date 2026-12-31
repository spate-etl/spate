use super::*;
use crate::pipeline::fakes::{DEPTH, refusable_config, refused_at_load};

/// Claims the gauge `depth` in `attach_metrics`, as a connector would.
struct ClaimingWriter {
    claimed: Option<crate::metrics::ClaimedGauge>,
}

impl crate::sink::ShardWriter for ClaimingWriter {
    type Endpoint = ();
    fn attach_metrics(&mut self, cx: SinkMetricsCtx) {
        let meter = cx.meter.as_ref().expect("a claiming sink gets a Meter");
        self.claimed = Some(meter.claim_gauge_or_shadow(&DEPTH, ()));
    }
    async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }
}

fn claiming_sink() -> SinkParts<ClaimingWriter> {
    SinkParts::new(
        "claiming",
        ClaimingWriter { claimed: None },
        vec![vec![()]],
        SinkPoolConfig::default(),
    )
}

/// A gauge a sink writer claims in `attach_metrics` on a series another
/// live owner holds fails the build, as a framework handle set's collision
/// does. The hook cannot return the error itself.
#[test]
fn a_sink_gauge_claimed_on_a_live_series_fails_the_build() {
    let name = test_config(1).pipeline.name;
    let cfg = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name.clone_from(&name);
        cfg
    };
    let held = crate::metrics::Meter::for_component(
        "claiming",
        crate::metrics::MetricRole::Sink,
        name.clone(),
        "sink",
    )
    .expect("a Meter")
    .try_claim_gauge(&DEPTH, ())
    .expect("free series");
    let collision = Pipeline::from_config(cfg())
        .expect("builder")
        .sink(claiming_sink())
        .expect_err("the writer's claim collides with the held gauge");
    let BuildError::Metrics(crate::metrics::MetricsError::DuplicateSeries(key)) = &collision else {
        panic!("expected a duplicate series, got {collision:?}");
    };
    assert!(key.starts_with("spate_claiming_sink_depth_|"), "{key}");

    drop(held);
    Pipeline::from_config(cfg())
        .expect("builder")
        .sink(claiming_sink())
        .expect("the writer claims the freed series");
}

/// An address another socket holds fails the build, naming the address,
/// before any assembly work runs.
#[test]
fn a_taken_admin_address_fails_the_build() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = taken.local_addr().expect("local addr");
    let mut cfg = test_config(1);
    cfg.admin.listen = Some(addr);
    let err = Pipeline::from_config(cfg).expect_err("the address is taken");
    let BuildError::AdminBind { addr: named, .. } = &err else {
        panic!("expected BuildError::AdminBind, got {err:?}");
    };
    assert_eq!(*named, addr);
    assert!(
        err.to_string()
            .starts_with(&format!("admin.listen: cannot bind {addr}: ")),
        "{err}"
    );
}

/// Pins that `from_config` takes a `checkpoint.interval` or
/// `checkpoint.drain_timeout` of a day, and one under its load-time
/// floor.
#[test]
fn a_checkpoint_duration_at_a_day_or_under_its_floor_builds() {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    type Set = fn(&mut PipelineConfig, Duration);
    let keys: [(&str, Set); 2] = [
        ("checkpoint.interval", |cfg, d| cfg.checkpoint.interval = d),
        ("checkpoint.drain_timeout", |cfg, d| {
            cfg.checkpoint.drain_timeout = d;
        }),
    ];
    for (key, set) in keys {
        for within in [DAY, Duration::from_nanos(1)] {
            let mut cfg = test_config(1);
            set(&mut cfg, within);
            if let Err(e) = Pipeline::from_config(cfg) {
                panic!("{key} {within:?}: {e}");
            }
        }
    }
}

/// Pins that `from_config` refuses each value `validate` refuses, with the
/// same text, before it binds the admin server. The address is taken, so
/// a refusal after the bind would read as the bind failing. Regression
/// for #1522, #1830 and #2486.
#[test]
fn a_value_refused_at_load_is_refused_at_build() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = taken.local_addr().expect("local addr");
    let cases = refused_at_load();
    assert!(!cases.is_empty(), "an empty list passes vacuously");
    for (case, set) in cases {
        let mut cfg = refusable_config();
        cfg.admin.listen = Some(addr);
        set(&mut cfg);
        let want = cfg.validate().expect_err(case).to_string();
        let err = Pipeline::from_config(cfg).map(drop).expect_err(case);
        assert!(matches!(err, BuildError::Config(_)), "{case}: {err:?}");
        assert_eq!(err.to_string(), want, "{case}");
    }
}

/// `admin.listen: none` builds with no server and no address.
#[test]
fn no_admin_address_builds_no_server() {
    let mut cfg = test_config(1);
    cfg.admin.listen = None;
    let pipeline = Pipeline::from_config(cfg).expect("builder");
    assert_eq!(pipeline.admin_addr(), None);
}

/// A pipeline dropped without running closes its admin server.
#[test]
fn a_dropped_pipeline_closes_its_admin_server() {
    let pipeline = Pipeline::from_config(test_config(1)).expect("builder");
    let addr = pipeline.admin_addr().expect("test_config listens");
    std::net::TcpStream::connect(addr).expect("the server takes connections");
    drop(pipeline);
    wait_until(HANG, "the admin port to refuse", || {
        std::net::TcpStream::connect(addr).is_err()
    });
}

#[test]
fn missing_sink_then_missing_chains_error() {
    let (source, _shared, _script) = FakeSource::new();
    let p = Pipeline::from_config(test_config(1)).expect("builder");
    assert!(matches!(
        p.into_runtime(source).err(),
        Some(BuildError::MissingSink)
    ));

    let (source, _shared, _script) = FakeSource::new();
    let p = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(null_sink(1))
        .expect("sink");
    assert!(matches!(
        p.into_runtime(source).err(),
        Some(BuildError::MissingChains)
    ));
}

#[test]
fn duplicate_sink_name_errors() {
    // A second bare `.sink()` collides on the reserved "default" name.
    let p = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(null_sink(1))
        .expect("first sink");
    assert!(matches!(
        p.sink(null_sink(1)).err(),
        Some(BuildError::DuplicateSinkName(name)) if name == "default"
    ));

    // The same explicit name twice also collides.
    let p = Pipeline::from_config(test_config(1))
        .expect("builder")
        .add_sink("a", null_sink(1))
        .expect("first");
    assert!(matches!(
        p.add_sink("a", null_sink(1)).err(),
        Some(BuildError::DuplicateSinkName(name)) if name == "a"
    ));
}

#[test]
fn distinct_named_sinks_install() {
    Pipeline::from_config(test_config(1))
        .expect("builder")
        .add_sink("a", null_sink(1))
        .expect("first")
        .add_sink("b", null_sink(2))
        .expect("second install with a distinct name");
}

/// Two *live* pipelines with the same pipeline and sink name would resolve
/// the same `spate_sink_*` and `spate_queue_*` gauge series. The second's
/// `add_sink` must refuse; those gauges cannot be shared, and letting both
/// through leaves each overwriting the other's readings.
///
/// A pipeline rebuilt *sequentially* (the supported way to replace one in
/// a process) is fine. The first's claim frees when it is dropped, so the
/// rebuild re-owns the series. Only overlap collides.
#[test]
fn two_live_pipelines_on_one_name_collide_but_sequential_reuse_is_fine() {
    let named = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name = "shared-name".into();
        cfg
    };

    // First pipeline, held alive across the second's build.
    let first = Pipeline::from_config(named())
        .expect("builder")
        .sink(null_sink(2))
        .expect("first pipeline claims the sink series");

    let collision = Pipeline::from_config(named())
        .expect("builder")
        .sink(null_sink(2))
        .expect_err("a second live pipeline on the same name must fail on the series claim");
    let BuildError::Metrics(inner @ crate::metrics::MetricsError::DuplicateSeries(series)) =
        &collision
    else {
        panic!("expected a duplicate series, got {collision:?}");
    };
    assert!(series.contains("spate_"), "{series}");
    assert_eq!(collision.to_string(), inner.to_string());

    // Drop the first, freeing its claims, and rebuild: the series is
    // available again.
    drop(first);
    Pipeline::from_config(named())
        .expect("builder")
        .sink(null_sink(2))
        .expect("sequential rebuild re-owns the freed series");
}

#[test]
fn reserved_and_empty_sink_names_error() {
    // "sink" is the default sink's metric label; installing a sink under
    // that name would silently merge the two series.
    let p = Pipeline::from_config(test_config(1)).expect("builder");
    assert!(matches!(
        p.add_sink("sink", null_sink(1)).err(),
        Some(BuildError::Sink(msg)) if msg.contains("reserved")
    ));

    let p = Pipeline::from_config(test_config(1)).expect("builder");
    assert!(matches!(
        p.add_sink("", null_sink(1)).err(),
        Some(BuildError::Sink(msg)) if msg == "sink name must not be empty"
    ));
}

#[test]
fn bad_topologies_error_instead_of_panicking() {
    let p = Pipeline::from_config(test_config(1)).expect("builder");
    let empty = SinkParts::new("null", NullWriter, Vec::new(), SinkPoolConfig::default());
    assert!(matches!(p.sink(empty).err(), Some(BuildError::Sink(_))));

    let p = Pipeline::from_config(test_config(1)).expect("builder");
    let ragged = SinkParts::new(
        "null",
        NullWriter,
        vec![vec![()], vec![]],
        SinkPoolConfig::default(),
    );
    assert!(matches!(p.sink(ragged).err(), Some(BuildError::Sink(_))));

    let p = Pipeline::from_config(test_config(1)).expect("builder");
    let bad_labels = SinkParts::new(
        "null",
        NullWriter,
        vec![vec![()]],
        SinkPoolConfig::default(),
    )
    .with_replica_labels(vec![vec!["a".into(), "b".into()]]);
    assert!(matches!(
        p.sink(bad_labels).err(),
        Some(BuildError::Sink(msg))
            if msg == "replica_labels shape [2] does not match the endpoint topology [1]"
    ));
}

#[tokio::test]
async fn from_config_inside_async_context_errors() {
    assert!(matches!(
        Pipeline::from_config(test_config(1)).err(),
        Some(BuildError::AsyncContext)
    ));
}

/// A [`FrameCodec`](crate::sink::FrameCodec) that writes a fixed prefix
/// before the chunk.
struct PrefixCodec {
    prefix: &'static [u8],
    out: Vec<u8>,
}

impl crate::sink::FrameCodec for PrefixCodec {
    fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
        self.out.clear();
        self.out.extend_from_slice(self.prefix);
        self.out.extend_from_slice(chunk);
        Ok(&self.out)
    }
}

fn prefix_codec(prefix: &'static [u8]) -> crate::sink::FrameCodecFactory {
    crate::sink::FrameCodecFactory::new(move || {
        Box::new(PrefixCodec {
            prefix,
            out: Vec::new(),
        })
    })
}

/// The codec a sink's parts carry reaches that sink's queues in every
/// chain, and no other sink's.
#[test]
fn each_sinks_frame_codec_reaches_every_chain() {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..1, 1..2]),
        }]));

    let config = test_config(2);
    type Coded = Option<Vec<u8>>;
    let captured: Arc<Mutex<Vec<(Coded, Coded)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap = Arc::clone(&captured);
    let chain_shared = Arc::new(ChainShared::default());
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    let code = |ctx: &ChainCtx, sink: &str| -> Coded {
        let mut codec = ctx.sink(sink).queues.new_frame_codec()?;
        Some(codec.encode_frame(b"probe").expect("prefix codec").to_vec())
    };
    let runtime = Pipeline::from_config(config)
        .expect("builder")
        .add_sink("a", null_sink(1).with_frame_codec(prefix_codec(b"A:")))
        .expect("sink a")
        .add_sink("b", null_sink(1).with_frame_codec(prefix_codec(b"B:")))
        .expect("sink b")
        .chains(move |ctx| {
            cap.lock().unwrap().push((code(&ctx, "a"), code(&ctx, "b")));
            fake_chain(&cs, &log)
        })
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");

    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "every chain factory ran", || {
        captured.lock().unwrap().len() == 2
    });
    shutdown.trigger();
    let _ = join.join().unwrap();

    let captured = captured.lock().unwrap();
    for (thread, coded) in captured.iter().enumerate() {
        assert_eq!(
            coded,
            &(Some(b"A:probe".to_vec()), Some(b"B:probe".to_vec())),
            "chain {thread} codes each sink with that sink's codec"
        );
    }
}

/// A sink target over `shards` queues with a chunk of `target_bytes`.
fn target(
    name: &str,
    shards: usize,
    target_bytes: usize,
    budget: &Arc<InflightBudget>,
) -> SplitTarget {
    let (queues, _receivers) = shard_queues(shards, 1);
    SplitTarget::new(name.to_string(), queues, Arc::clone(budget))
        .with_chunk(chunk_of(target_bytes))
}

/// `new` takes the single-sink handles from the first target, and
/// `with_sink` adds a target `sink` resolves without replacing them.
#[test]
fn chain_ctx_new_resolves_first_and_named_sinks() {
    let budget = Arc::new(InflightBudget::new());
    let other_budget = Arc::new(InflightBudget::new());
    let ctx = ChainCtx::new(3, "p", target("a", 1, 100, &budget)).with_sink(target(
        "b",
        2,
        200,
        &other_budget,
    ));

    assert_eq!(ctx.thread, 3);
    assert_eq!(ctx.pipeline, "p");
    assert_eq!(ctx.queues.num_shards(), 1);
    assert_eq!(ctx.chunk().target_bytes, 100);
    assert!(Arc::ptr_eq(&ctx.budget, &budget));
    let a = ctx.sink("a");
    assert_eq!((a.queues.num_shards(), a.chunk.target_bytes), (1, 100));
    let b = ctx.sink("b");
    assert_eq!((b.queues.num_shards(), b.chunk.target_bytes), (2, 200));
    assert!(Arc::ptr_eq(&b.budget, &other_budget));
}

#[test]
#[should_panic(expected = "a sink named \"a\" was already added")]
fn chain_ctx_with_sink_refuses_a_duplicate_name() {
    let budget = Arc::new(InflightBudget::new());
    let _ =
        ChainCtx::new(0, "p", target("a", 1, 100, &budget)).with_sink(target("a", 2, 200, &budget));
}
