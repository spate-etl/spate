use super::*;
use crate::clock::tokio::TestClock as IoTestClock;
use crate::feed::memory::MemoryFeed;
use crate::pipeline::ExitState;
use std::sync::atomic::Ordering;

/// The chain factory sees every thread index exactly once, with the
/// pipeline name from the config, and the assembled pipeline runs to a
/// clean `Completed` through the real `SinkPool`. This guards `ChainCtx`
/// coverage and end-to-end assembly, not drop ordering. Drain containment
/// (`sink/worker.rs`) turns a leaked `ShardQueues` clone into a bounded
/// abandon rather than an unbounded hang, so completion here does not
/// imply clean drop ordering. The drop-ordering and at-least-once contract
/// is covered where it can still fail observably: the whole-assembly test
/// in `spate-test`'s `tests/bundle.rs`, which routes real data through
/// `ctx.queues` and asserts the watermark only advances past the last
/// record after a durable write.
#[test]
fn chain_ctx_covers_every_thread_and_run_completes() {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..10, 10..20]),
        }]));
    let chain_shared = Arc::new(ChainShared::default());
    let seen_threads: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    let seen = Arc::clone(&seen_threads);
    let config = test_config(2);
    let pipeline_name = config.pipeline.name.clone();
    let runtime = Pipeline::from_config(config)
        .expect("builder")
        .sink(null_sink(1))
        .expect("sink")
        .chains(move |ctx| {
            assert_eq!(ctx.pipeline, pipeline_name);
            seen.lock().unwrap().push(ctx.thread);
            fake_chain(&cs, &log)
        })
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");

    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "payloads consumed", || {
        chain_shared.consumed.load(Ordering::Relaxed) == 20
    });
    shutdown.trigger();
    let report = join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let mut threads = seen_threads.lock().unwrap().clone();
    threads.sort_unstable();
    assert_eq!(threads, vec![0, 1], "one ChainCtx per pipeline thread");
}

/// Pins that `Pipeline::with_feed` and `Pipeline::with_seeded_feed` reach the
/// source as `Given` and `Seeded`.
#[test]
fn each_feed_setter_hands_the_source_its_origin() {
    type Setter = fn(Pipeline, Arc<dyn Feed>) -> Pipeline;
    let setters: [(Setter, FeedOrigin); 2] = [
        (Pipeline::with_feed, FeedOrigin::Given),
        (Pipeline::with_seeded_feed, FeedOrigin::Seeded),
    ];
    for (set, origin) in setters {
        let (source, shared, script) = FakeSource::new();
        shared.lock().unwrap().accept_feed = true;
        script.lock().unwrap().push_back(Script::Drained);
        let chain_shared = Arc::new(ChainShared::default());
        let log = Arc::clone(&shared);
        let mut config = test_config(1);
        config.feed = Some(serde_yaml::from_str("memory: {}").expect("section"));
        let pipeline = Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(1))
            .expect("sink")
            .chains(move |_ctx| fake_chain(&chain_shared, &log))
            .with_options(test_options());
        let report = set(pipeline, Arc::new(MemoryFeed::new()))
            .run(source)
            .expect("run");
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(shared.lock().unwrap().feed_origin, Some(origin));
    }
}

/// `with_sink_clock` gives an installed sink's pool its clock: a drain of a
/// day abandons a held write once that clock passes the day.
#[test]
fn a_sink_drains_on_the_clock_the_builder_is_given() {
    struct HeldWriter;
    impl crate::sink::ShardWriter for HeldWriter {
        type Endpoint = ();
        async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
            std::future::pending().await
        }
    }
    use crate::clock::tokio::Clock as _;
    let day = Duration::from_secs(24 * 60 * 60);
    let clock = IoTestClock::frozen();
    let mut pipeline = Pipeline::from_config(test_config(1))
        .expect("builder")
        .with_sink_clock(Arc::clone(&clock) as _)
        .sink(SinkParts::new(
            "held",
            HeldWriter,
            vec![vec![()]],
            SinkPoolConfig::default(),
        ))
        .expect("sink");
    let (_, SinkAssembly { queues, drain, .. }) = pipeline.sinks.remove(0);
    queues.try_send(0, test_chunk()).expect("room for a chunk");
    drop(queues);
    let t0 = clock.now();
    let drained = pipeline.io.spawn(drain(day));
    wait_until(HANG, "the worker arms its deadline", || {
        clock.has_slept_until(t0 + day)
    });
    clock.advance(day);
    wait_until(HANG, "the drain returns", || drained.is_finished());
    let report = pipeline.block_on(drained).expect("the drain ends");
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
}

/// A sink drain that panics is named, and the other sinks' counts still
/// reach the report.
#[test]
fn a_panicked_sink_drain_is_named() {
    let mut report = DrainReport::default();
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        let drains: Vec<(String, SinkDrainFn)> = vec![
            (
                "a".into(),
                Box::new(|_| {
                    Box::pin(async {
                        DrainReport {
                            flushed: 2,
                            abandoned: 1,
                        }
                    })
                }),
            ),
            (
                "b".into(),
                Box::new(|_| Box::pin(async { panic!("scripted drain panic") })),
            ),
        ];
        report = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(combine_drains(drains)(Duration::ZERO));
    });
    assert_eq!(
        report,
        DrainReport {
            flushed: 2,
            abandoned: 1
        }
    );
    let line = lines
        .iter()
        .find(|l| l.contains("a sink drain task panicked"))
        .unwrap_or_else(|| panic!("no line for the panicked drain: {lines:#?}"));
    assert!(line.contains(" sink=b "), "{line}");
}

/// Regression: the runtime must hand the source the framework's
/// source-stage handles, through `attach_metrics` before `open`.
///
/// `SourceMetrics::set_partition_lag` has exactly one possible caller, the
/// source, because only the client can see the log end. When those handles
/// are reachable only through a connector-side builder that nothing calls,
/// `spate_source_lag_records` renders a permanent `0` on every Kafka
/// pipeline. A maximally backlogged consumer reports no lag, and any alert
/// or autoscaler keyed on it reads as caught up. Nothing fails; the series
/// is always zero. This asserts the seam is connected. The Kafka crate's
/// `a_backlogged_consumer_publishes_its_lag` covers the value arriving,
/// which this test does not.
#[test]
fn source_receives_the_stage_metrics_before_open() {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..2, 2..4]),
        }]));
    let chain_shared = Arc::new(ChainShared::default());
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    let runtime = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(null_sink(1))
        .expect("sink")
        .chains(move |_| fake_chain(&cs, &log))
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");

    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "source opened", || shared.lock().unwrap().opened);
    shutdown.trigger();
    join.join().unwrap().unwrap();

    let log = shared.lock().unwrap();
    assert_eq!(
        log.metrics_attached
            .iter()
            .map(|m| m.stage_metrics)
            .collect::<Vec<_>>(),
        [true],
        "the runtime must share SourceMetrics with the source once, \
         or consumer lag can never be published"
    );
    assert_eq!(log.hooks, ["attach_metrics", "open"]);
}

/// The whole-builder happy path through `run()` (not `into_runtime`),
/// exercised over the real SinkPool. Completes and commits.
#[test]
fn run_completes_via_builder_terminal() {
    let (source, shared, script) = FakeSource::new();
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..5))),
        }]));
    let chain_shared = Arc::new(ChainShared::default());
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);

    let pipeline = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(null_sink(2))
        .expect("sink")
        .chains(move |_ctx| fake_chain(&cs, &log))
        .with_options(test_options());

    // The run goes on its own thread, so a wait that fails here fails the
    // test instead of leaving the run without a shutdown.
    let runtime = pipeline.into_runtime(source).expect("into_runtime");
    let shutdown = runtime.shutdown_handle();
    let run = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "payloads consumed", || {
        chain_shared.consumed.load(Ordering::Relaxed) == 5
    });
    shutdown.trigger();
    wait_until(HANG, "run to return", || run.is_finished());
    let report = run.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 5)]);
}

/// A pipeline that runs publishes a failing replica while it is idle, and
/// counts the flush of its stop.
#[test]
fn a_run_publishes_a_failing_replica_and_its_final_flush() {
    use crate::metrics::names::{CHECKPOINT_COMMIT_FLUSHES_TOTAL, SINK_REPLICA_PROBE_FAILING};

    let (source, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let mut config = test_config(1);
    config.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline = config.pipeline.name.clone();
    let handle = crate::metrics::install(&metrics_settings(&config)).expect("the exporter");
    let sink = null_sink(1);
    let label = sink.effective_replica_labels()[0][0].clone();
    let reported = label.clone();
    let sink = sink.with_probe(Box::new(move |round| {
        round.failed(0, &reported, &SinkError::retryable("refused"));
        Box::pin(async { Ok(()) })
    }));
    let runtime = Pipeline::from_config(config)
        .expect("builder")
        .sink(sink)
        .expect("sink")
        .chains(move |_ctx| fake_chain(&chain_shared, &shared))
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");
    let shutdown = runtime.shutdown_handle();
    let run = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "the replica reads failing", || {
        let failing = [("pipeline", pipeline.as_str()), ("replica", label.as_str())];
        spate_test::metric_value(&handle.render(), SINK_REPLICA_PROBE_FAILING, &failing)
            == Some(1.0)
    });
    shutdown.trigger();
    wait_until(HANG, "run to return", || run.is_finished());
    run.join().unwrap().unwrap();
    assert_eq!(
        spate_test::metric_value(
            &handle.render(),
            CHECKPOINT_COMMIT_FLUSHES_TOTAL,
            &[("pipeline", pipeline.as_str()), ("outcome", "ok")],
        ),
        Some(1.0)
    );
}

/// A check attached with `SinkParts::with_check` reaches the runtime
/// through the builder, and its `Fatal` answer fails the run.
#[test]
fn a_check_attached_to_the_parts_fails_the_run() {
    let (source, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let log = Arc::clone(&shared);
    let check: crate::sink::SinkCheckFn =
        Box::new(|| Box::pin(async { Err(SinkError::fatal("the remote changed")) }));
    let runtime = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(null_sink(1).with_check(check))
        .expect("sink")
        .chains(move |_ctx| fake_chain(&chain_shared, &log))
        .with_options(test_options())
        .into_runtime(source)
        .expect("into_runtime");
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "the check fails the run", || join.is_finished());
    let report = join.join().unwrap().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(crate::error::FatalError::new(
            "sink",
            "sink `default`: sink error (Fatal): the remote changed"
        ))
    );
}
