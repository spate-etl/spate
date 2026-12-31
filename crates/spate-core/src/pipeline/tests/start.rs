use super::*;
use crate::config::SectionPath;
use crate::framing::FramingContract;
use crate::ops::PushOutcome;
use crate::ops::sealed::Sealed;
use crate::pipeline::runtime::default_thread_count;

/// The I/O runtime the builder hands over is the one `run()` uses (tasks
/// land on its worker threads), and `run()` shuts it down on exit.
#[test]
fn the_given_io_runtime_is_used_and_shut_down_by_run() {
    let cfg = test_config(1);
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");

    // A parked task holding a drop guard: only a runtime shutdown drops it.
    struct SetOnDrop(Arc<AtomicBool>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let runtime_shut_down = Arc::new(AtomicBool::new(false));
    let guard = SetOnDrop(Arc::clone(&runtime_shut_down));
    io.spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });

    // A sink drain that records which runtime executes spawned work.
    let (queues, receivers) = shard_queues(1, 8);
    let drain_worker: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&drain_worker);
    let drain: super::SinkDrainFn = Box::new(move |_budget| {
        Box::pin(async move {
            let _receivers = receivers;
            let name = tokio::spawn(async { std::thread::current().name().map(String::from) })
                .await
                .expect("probe task");
            *seen.lock().unwrap() = name;
            DrainReport::default()
        })
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness::default(),
        checks: Vec::new(),
        failures: SinkFailures::new(),
    };

    let (source, _shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let log = Arc::new(Mutex::new(SourceLog::default()));
    let cs = Arc::clone(&chain_shared);
    let runtime = PipelineRuntime::new(
        cfg,
        source,
        move |_thread| {
            Box::new(FakeChain {
                shared: Arc::clone(&cs),
                log: Arc::clone(&log),
                mode: ChainMode::Ok,
                batches_seen: 0,
            }) as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
        io,
        assembled,
    )
    .with_options(test_options());
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    shutdown.trigger();
    let report = join.join().unwrap().unwrap();

    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        drain_worker.lock().unwrap().as_deref(),
        Some("spate-io"),
        "drain-spawned work must run on the given runtime"
    );
    assert!(
        runtime_shut_down.load(Ordering::Relaxed),
        "run() must shut the given runtime down on exit"
    );
}

/// A startup step that fails after the driver threads spawn (here, the
/// controller thread's) stops every driver, which flushes its chain, and
/// returns the error, never leaking the running driver threads.
#[test]
fn startup_error_after_driver_spawn_stops_drivers_and_returns_err() {
    let h = start_with(
        test_config(2),
        test_options(),
        |runtime| runtime.refusing_spawn(Spawn::Controller),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    joined(&h);
    let flushes = flush_calls(&h);
    let result = h.join.join().unwrap();
    assert!(
        matches!(result, Err(StartError::Io(_))),
        "expected StartError::Io, got {result:?}"
    );
    assert_eq!(flushes, 2, "each pipeline thread must take its shutdown");
}

/// A run whose `max_records` is zero is refused before its source opens.
/// Regression for #1717.
#[test]
fn zero_max_records_is_refused_at_start() {
    let options = RuntimeOptions {
        max_records: 0,
        ..test_options()
    };
    let h = start_with_options(test_config(1), options, ok_chain);
    let err = config_error_before_open(h);
    assert_eq!(
        err,
        "invalid configuration: `RuntimeOptions::max_records` must be at least 1"
    );
}

/// A chain that records each framing contract it is asked to accept,
/// refuses `refuse`, and flags its own drop.
struct FramingChain {
    refuse: Option<FramingContract>,
    asked: Arc<Mutex<Vec<FramingContract>>>,
    dropped: Arc<AtomicBool>,
}

impl Sealed for FramingChain {}

impl RunnableChain for FramingChain {
    fn push_batch<'buf>(
        &mut self,
        _batch: &mut dyn crate::source::PayloadBatch<'buf>,
        _from: usize,
    ) -> PushOutcome {
        PushOutcome::Done
    }

    fn flush(&mut self) -> PushOutcome {
        PushOutcome::Done
    }

    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        self.asked.lock().unwrap().push(source);
        if self.refuse == Some(source) {
            return Err(SectionPath::deserializer("probe").error("frames each payload"));
        }
        Ok(())
    }
}

impl Drop for FramingChain {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Relaxed);
    }
}

/// A chain whose deserializer refuses the source's framing stops the run
/// before the source opens and before any driver holds a chain.
#[test]
fn a_chain_that_refuses_the_source_framing_stops_the_start() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let dropped: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::default()).collect();
    let (a, d) = (Arc::clone(&asked), dropped.clone());
    let h = start_chains(
        test_config(3),
        test_options(),
        |_| {},
        |runtime, _| runtime,
        move |thread, _, _| {
            Box::new(FramingChain {
                refuse: (thread == 1).then_some(FramingContract::PerRecord),
                asked: Arc::clone(&a),
                dropped: Arc::clone(&d[thread]),
            })
        },
    );
    let err = config_error_before_open(h);
    assert_eq!(err, "deserializer.probe: frames each payload");
    assert_eq!(
        *asked.lock().unwrap(),
        [FramingContract::PerRecord, FramingContract::PerRecord],
        "threads 0 and 1 are asked, and the refusal stops before thread 2"
    );
    assert!(
        dropped[0].load(Ordering::Relaxed),
        "the chain built before the refusal is dropped, never handed to a driver"
    );
}

/// The contract a chain is asked about is the one the source reports.
#[test]
fn each_chain_is_asked_about_the_source_contract() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let a = Arc::clone(&asked);
    let h = start_chains(
        test_config(1),
        test_options(),
        |log| log.framing = Some(FramingContract::WholePayload),
        |runtime, _| runtime,
        move |_, _, _| {
            Box::new(FramingChain {
                refuse: Some(FramingContract::PerRecord),
                asked: Arc::clone(&a),
                dropped: Arc::default(),
            })
        },
    );
    h.shutdown.trigger();
    let report = h
        .join
        .join()
        .unwrap()
        .expect("a whole-payload source starts");
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(*asked.lock().unwrap(), [FramingContract::WholePayload]);
}

/// A chain `run` builds binds its metric handles to the recorder `run`
/// installs, when nothing installed one before.
#[test]
fn a_chain_built_by_run_records_through_the_recorder_run_installs() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let settings = metrics_settings(&cfg);
    let pipeline_name = cfg.pipeline.name.clone();
    let chain_name = pipeline_name.clone();
    let h = start_chains(
        cfg,
        test_options(),
        |_| {},
        |runtime, _| runtime,
        move |_, _, _| {
            let (queues, _receivers) = shard_queues(1, 8);
            crate::ops::chain_owned(crate::deser::BytesPassthrough, chain_name.clone(), "main")
                .sink(
                    VecEncoder,
                    crate::sink::KeyHashRouter,
                    crate::ops::ChunkConfig::default(),
                    queues,
                    Arc::new(crate::backpressure::InflightBudget::new()),
                )
                .build()
        },
    );
    h.shutdown.trigger();
    h.join.join().unwrap().expect("run");
    let rendered = super::runtime::install_or_reuse(&settings)
        .expect("the recorder run installed")
        .render();
    assert!(
        !spate_test::metric_series(
            &rendered,
            names::DESER_RECORDS_TOTAL,
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "main.deserializer")
            ],
        )
        .is_empty(),
        "rendered:\n{rendered}"
    );
}

/// `admin.listen: none` runs and drains with no admin server. With no
/// listener there is no stop channel to signal, and the run has to reach its
/// drain and its controller join anyway.
#[test]
fn no_admin_listener_still_drains_and_completes() {
    let mut cfg = test_config(1);
    cfg.admin.listen = None;
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// With `pipeline.threads` unset, the pipeline keeps one core per two I/O
/// workers, rounded up, plus one for the controller, and always runs at least
/// one thread.
#[test]
fn the_default_thread_count_reserves_half_a_core_per_io_worker() {
    for (cores, io_threads, threads) in [
        (1, 2, 1),
        (2, 2, 1),
        (4, 1, 2),
        (4, 2, 2),
        (8, 8, 3),
        (32, 2, 30),
        (32, 8, 27),
    ] {
        assert_eq!(
            default_thread_count(cores, io_threads),
            threads,
            "{cores} cores, io_threads: {io_threads}"
        );
    }
}

/// With `pipeline.threads` unset, the runtime starts as many drivers as
/// `default_thread_count` derives from `available_parallelism` and the
/// configured `io_threads`.
#[test]
fn an_unset_thread_count_starts_the_derived_number_of_drivers() {
    // From 4 cores up, `io_threads: 2` tells a reserve of one core per worker
    // apart. `io_threads: 4` tells apart a reserve that ignores the configured
    // count, since 1 and 2 workers both reserve one core.
    for io_threads in [2, 4] {
        let mut cfg = test_config(1);
        cfg.pipeline.threads = None;
        cfg.pipeline.io_threads = io_threads;
        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let h = start_with_config(cfg, move |shared, log| {
            counter.fetch_add(1, Ordering::Relaxed);
            FakeChain {
                shared,
                log,
                mode: ChainMode::Ok,
                batches_seen: 0,
            }
        });
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);

        let cores = std::thread::available_parallelism().map_or(2, usize::from);
        assert_eq!(
            built.load(Ordering::Relaxed),
            default_thread_count(cores, io_threads),
            "{cores} cores, io_threads: {io_threads}"
        );
    }
}

/// Pins that the source is opened with the thread count the runtime
/// resolved, whether `pipeline.threads` sets it or the host derives it.
#[test]
fn the_source_is_opened_with_the_pipeline_thread_count() {
    // 3 differs from the `io_threads` of 2 set below, so a count taken
    // from the wrong setting fails.
    let cores = std::thread::available_parallelism().map_or(2, usize::from);
    for (threads, expected) in [(Some(3), 3), (None, default_thread_count(cores, 2))] {
        let mut cfg = test_config(1);
        cfg.pipeline.threads = threads;
        cfg.pipeline.io_threads = 2;
        let h = start_with_config(cfg, |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(
            h.shared.lock().unwrap().threads,
            std::num::NonZeroUsize::new(expected),
            "pipeline.threads: {threads:?}"
        );
    }
}

/// A pipeline thread logs to the subscriber that is the default on the thread
/// that calls `run`: the driver's line for a stop flush still blocked at its
/// deadline reaches the run's capture.
#[test]
fn a_pipeline_thread_logs_to_the_subscriber_run_was_called_under() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_on_clock_with(
        stop_config(Duration::from_millis(100)),
        no_idle_flush(),
        &clock,
        |runtime| runtime,
        blocked_flush_chain,
    );
    let flushed = flush_calls(&h);
    h.shutdown.trigger();
    // The stop's flush retries from here, after the drivers' deadline was set.
    wait_until(HANG, "the stop's flush to block", || {
        flush_calls(&h) > flushed
    });
    clock.advance(Duration::from_millis(100));
    let line = h
        .logs
        .wait_for_line(HANG, "drain deadline exceeded with the chain still blocked");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    wait_until(HANG, "run to return", || h.join.is_finished());
}

/// A startup error after the drivers spawn stops them with a flush deadline
/// on the stop clock, so a blocked flush ends once that clock reaches the
/// drain grace.
#[test]
fn a_startup_error_ends_a_blocked_flush_at_the_grace_on_the_stop_clock() {
    let clock = crate::clock::TestClock::frozen();
    let drain = Duration::from_secs(600);
    let stop_clock = Arc::clone(&clock);
    let h = start_prepared(
        stop_config(drain),
        no_idle_flush(),
        |_| {},
        move |runtime, _| {
            runtime
                .with_stop_clock(stop_clock)
                .refusing_spawn(Spawn::Controller)
        },
        blocked_flush_chain,
    );
    wait_until(HANG, "the stop's flush retrying", || flush_calls(&h) >= 3);
    assert!(!h.join.is_finished(), "the flush ended before the grace");
    clock.advance(drain);
    joined(&h);
    let result = h.join.join().unwrap();
    assert!(
        matches!(result, Err(super::runtime::StartError::Io(_))),
        "{result:?}"
    );
}

/// The controller thread logs to the subscriber that is the default on the
/// thread that calls `run`: its line for a failed final flush reaches the
/// run's capture.
#[test]
fn the_controller_logs_to_the_subscriber_run_was_called_under() {
    let h = start(ok_chain);
    h.shared.lock().unwrap().fail_flushes = true;
    h.shutdown.trigger();
    let line = h
        .logs
        .wait_for_line(HANG, "final commit flush failed; offsets will replay");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    joined(&h);
}

/// `StartError` and `BuildError` hand the wrapped error through whole: its
/// text with no prefix of their own, and its `source()`.
#[test]
fn start_and_build_errors_wrap_a_config_error_transparently() {
    let config = || ConfigError::Io {
        path: "pipeline.yaml".into(),
        source: std::io::Error::other("disk gone"),
    };
    let want = config().to_string();
    for err in [
        &StartError::from(config()) as &(dyn std::error::Error + 'static),
        &BuildError::from(config()),
    ] {
        assert_eq!(err.to_string(), want);
        let source = err.source().expect("the I/O error survives the wrap");
        assert!(
            source.downcast_ref::<std::io::Error>().is_some(),
            "{source:?}"
        );
    }
}

/// Both I/O variants read `io: ` and the I/O error.
#[test]
fn start_and_build_io_errors_share_one_prefix() {
    let io = || std::io::Error::other("no threads left");
    assert_eq!(StartError::from(io()).to_string(), "io: no threads left");
    assert_eq!(BuildError::from(io()).to_string(), "io: no threads left");
}

/// A run handed the builder's health state arms it: liveness, which answers
/// healthy while the pipeline is built, turns once a pipeline thread stops
/// beating on the run's clock.
#[test]
fn a_run_arms_the_health_state_the_builder_started() {
    let cfg = test_config(1);
    let clock = crate::clock::TestClock::frozen();
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let health = Arc::clone(&assembled.health);
    let (reached_tx, reached) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let run_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        move |log| {
            log.held_polls.insert(LaneId(0), (reached_tx, release_rx));
        },
        move |runtime, _| {
            runtime
                .with_clock(run_clock as _)
                .with_assembly(io, assembled)
        },
        ok_chain,
    );
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: Vec::new(),
        }]));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    let held_healthy = health.healthy();
    clock.advance(
        crate::admin::HealthThresholds::default().heartbeat_stale + Duration::from_millis(1),
    );
    let stale_healthy = health.healthy();
    drop(release);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().expect("the run starts");

    assert!(held_healthy, "a thread that just beat is live");
    assert!(!stale_healthy, "a thread held past the threshold is not");
    assert_eq!(report.state, ExitState::Completed);
}
