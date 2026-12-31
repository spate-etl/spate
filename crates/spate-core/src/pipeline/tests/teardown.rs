use super::held_run::{
    HeldRun, HookedFeed, HookedSource, RunClock, TEST_DRAIN, blocking_hook, gave_up_line, run_held,
    run_held_with, signal_io_stop,
};
use super::*;

/// The I/O runtime a [`spawning_hook`] spawns on, set by the test.
type IoSlot = Arc<Mutex<Option<tokio::runtime::Handle>>>;

/// A drop hook that spawns work on the runtime in the slot, waits for it, and
/// reports whether it ran.
fn spawning_hook() -> (Box<dyn FnOnce() + Send>, IoSlot, mpsc::Receiver<bool>) {
    let (ran_tx, ran) = mpsc::channel();
    let slot = IoSlot::default();
    let io_for_drop = Arc::clone(&slot);
    let hook = Box::new(move || {
        let io = io_for_drop.lock().unwrap().take().expect("the handle");
        let (done_tx, done) = mpsc::channel();
        io.spawn(async move {
            let _ = done_tx.send(());
        });
        let _ = ran_tx.send(done.recv_timeout(HANG).is_ok());
    });
    (hook, slot, ran)
}

/// A source whose `Drop` never returns holds `run` until the drain deadline
/// and its 3 s grace, then `run` returns and logs the source it left.
#[test]
fn run_gives_up_on_a_source_drop_at_the_drain_deadline_and_its_grace() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let cfg = test_config(1);
    assert_eq!(cfg.checkpoint.drain_timeout, TEST_DRAIN);
    let run = run_held(cfg, source, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(TEST_DRAIN + Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.contains("WARN") && line.contains("hooked"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A final commit that ends after the drain deadline gives the teardown its
/// 3 s grace from the moment the teardown starts.
#[test]
fn the_grace_counts_from_a_final_commit_that_ends_after_the_drain_deadline() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let (flush_hook, flushing, release_flush) = blocking_hook();
    source.on_flush = Some(flush_hook);
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    flushing.recv_timeout(HANG).expect("the final flush runs");
    let late = Duration::from_secs(10);
    run.clock.advance(late);
    drop(release_flush);
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
    let _ = run.report();
}

/// A feed whose `Drop` never returns holds `run` only until the same bound,
/// and the line `run` logs names the feed.
#[test]
fn run_gives_up_on_a_feed_drop_at_the_same_bound() {
    let (source, _shared, _script) = FakeSource::new();
    let source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let run = run_held(cfg, source, Some(HookedFeed::shared(hook)));
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the feed drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.contains("memory"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A feed whose `Drop` outlasts `run` keeps its series claimed, so a second run
/// under the same name is refused until the drop returns.
#[test]
fn an_abandoned_feed_drop_keeps_its_series_claimed() {
    let name = test_config(1).pipeline.name;
    let feed_config = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name.clone_from(&name);
        cfg.feed = feed_section("memory: {}");
        cfg
    };
    let (source, _shared, _script) = FakeSource::new();
    let (hook, entered, release) = blocking_hook();
    let run = run_held(
        feed_config(),
        HookedSource::new(source),
        Some(HookedFeed::shared(hook)),
    );
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the feed drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());

    let (source, _shared, _script) = FakeSource::new();
    let second = run_held(
        feed_config(),
        HookedSource::new(source),
        Some(HookedFeed::shared(Box::new(|| {}))),
    );
    // A run that starts would wait for this trigger; a refused one has returned.
    second.shutdown.trigger();
    wait_until(HANG, "the second run to return", || {
        second.join.is_finished()
    });
    let started = second.join.join().unwrap();
    drop(release);
    run.wait_for_the_teardown();
    let err = match started {
        Err(err) => err,
        Ok(report) => panic!("expected a refused start, got {:?}", report.state),
    };
    let StartError::Metrics(inner @ crate::metrics::MetricsError::DuplicateSeries(_)) = &err else {
        panic!("expected a duplicate series, got {err:?}");
    };
    assert_eq!(err.to_string(), inner.to_string());
}

/// A source `Drop` that outlasts `run` still has the I/O runtime: work it
/// spawns once released runs.
#[test]
fn an_abandoned_source_drop_keeps_the_io_runtime() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (block, entered, release) = blocking_hook();
    let (spawn_work, io_slot, ran) = spawning_hook();
    source.on_drop = Some(Box::new(move || {
        block();
        spawn_work();
    }));
    let run = run_held(test_config(1), source, None);
    *io_slot.lock().unwrap() = Some(run.io.clone());
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    assert!(
        ran.recv_timeout(HANG).expect("the drop finishes"),
        "work the abandoned source's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
}

/// After a controller panic, a source `Drop` that never returns holds `run`
/// for 3 s from the teardown's start, then the run fails.
#[test]
fn a_controller_panic_gives_a_blocked_source_drop_the_grace() {
    let (source, _shared, script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    script.lock().unwrap().push_back(Script::PanicPoll);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
    let ExitState::Failed(failure) = run.report().state else {
        panic!("a controller panic fails the run");
    };
    assert_eq!(failure.component, "controller");
}

/// The teardown waits for the controller, then drops the feed, then stops the
/// I/O runtime, so work the source's or the feed's `Drop` spawns there
/// completes. Regression for #854.
#[test]
fn the_teardown_stops_the_io_runtime_last() {
    /// Whether work spawned on `io` now runs. A stopped runtime drops the
    /// task, and with it the sender.
    fn runs(io: &tokio::runtime::Handle) -> bool {
        let (done_tx, done) = mpsc::channel();
        io.spawn(async move {
            let _ = done_tx.send(());
        });
        done.recv_timeout(HANG).is_ok()
    }

    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let step = |name: &'static str| {
        let (steps, io) = (Arc::clone(&steps), io.handle().clone());
        move || steps.lock().unwrap().push((name, runs(&io)))
    };
    let feed = HookedFeed::new(step("feed"));
    super::runtime::tear_down(step("controller"), Some(Arc::new(feed)), io);
    assert_eq!(
        *steps.lock().unwrap(),
        [("controller", true), ("feed", true)],
        "each step, and whether the I/O runtime still ran"
    );
}

/// The feed drops while the I/O runtime still runs, so work its `Drop`
/// spawns there completes.
#[test]
fn the_feed_drops_before_the_io_runtime_stops() {
    let (source, _shared, _script) = FakeSource::new();
    let source = HookedSource::new(source);
    let (hook, io_slot, ran) = spawning_hook();
    let feed = HookedFeed::shared(hook);
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let run = run_held(cfg, source, Some(feed));
    *io_slot.lock().unwrap() = Some(run.io.clone());
    run.shutdown.trigger();
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// The I/O tasks stop before the teardown, so a teardown left running does
/// not keep the sink probe going.
#[test]
fn the_io_tasks_stop_before_a_teardown_that_outlasts_run() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    assert!(
        !run.join.is_finished(),
        "the sink probe stopped only when run returned"
    );
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
}

/// Wait for a drop to block, and check that the thread `join` returns 3 s later
/// on `clock` and no sooner.
fn returns_at_the_close_grace<T>(
    join: &std::thread::JoinHandle<T>,
    clock: &RunClock,
    entered: &mpsc::Receiver<()>,
) {
    entered.recv_timeout(HANG).expect("the drop starts");
    clock.advance(Duration::from_secs(3) - Duration::from_millis(1));
    clock.wait_for_reads();
    assert!(!join.is_finished(), "gave up before the grace ended");
    clock.advance(Duration::from_millis(1));
    wait_until(HANG, "the call to return", || join.is_finished());
}

/// Check that the refused start `run` gives up on a blocked drop at its grace.
/// Returns the error and the line that names what `run` left closing.
fn refused_past_its_grace(
    run: HeldRun,
    entered: &mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
) -> (StartError, String) {
    returns_at_the_close_grace(&run.join, &run.clock, entered);
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.trim_start().starts_with("WARN"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let Err(err) = run.join.join().unwrap() else {
        panic!("expected a refused start");
    };
    (err, line)
}

/// A start refused with a source `Drop` that never returns holds `run` for the
/// 3 s grace, then `run` returns the refusal and logs the source.
#[test]
fn a_refused_start_gives_up_on_a_source_drop_at_its_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let feed = HookedFeed::shared(Box::new(|| {}));
    let run = run_held(test_config(1), source, Some(feed));
    let (err, line) = refused_past_its_grace(run, &entered, release);
    assert!(matches!(err, StartError::Config(_)), "{err:?}");
    assert!(err.to_string().contains("no `feed:` section"), "{err}");
    assert!(line.contains("source=hooked"), "{line}");
}

/// A start refused with a feed `Drop` that never returns holds `run` for the
/// same grace, and the line names the feed.
#[test]
fn a_refused_start_gives_up_on_a_feed_drop_at_its_grace() {
    let (hook, entered, release) = blocking_hook();
    let source = HookedSource::new(FakeSource::new().0);
    let run = run_held(test_config(1), source, Some(HookedFeed::shared(hook)));
    let (err, line) = refused_past_its_grace(run, &entered, release);
    assert!(matches!(err, StartError::Config(_)), "{err:?}");
    assert!(line.contains("memory"), "{line}");
}

/// A source that refuses the feed `run` built from the section still has that
/// feed closed under the grace, which the line shows by naming it.
#[test]
fn a_feed_the_source_refuses_closes_under_the_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    source.refuse_feed = true;
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (err, line) = refused_past_its_grace(run_held(cfg, source, None), &entered, release);
    assert!(err.to_string().contains("refuses the feed"), "{err}");
    assert!(line.contains("memory"), "{line}");
}

/// A pipeline thread or controller thread the system refuses ends the start
/// under the same grace when the source's `Drop` never returns.
#[test]
fn a_refused_spawn_gives_up_on_a_source_drop_at_its_grace() {
    for spawn in [Spawn::Pipeline(1), Spawn::Controller] {
        let mut source = HookedSource::new(FakeSource::new().0);
        let (hook, entered, release) = blocking_hook();
        source.on_drop = Some(hook);
        let mut cfg = test_config(2);
        cfg.feed = feed_section("memory: {}");
        let run = run_held_with(cfg, source, None, |runtime| runtime.refusing_spawn(spawn));
        let (err, line) = refused_past_its_grace(run, &entered, release);
        assert!(matches!(err, StartError::Io(_)), "{spawn:?}: {err:?}");
        assert!(line.contains("hooked"), "{spawn:?}: {line}");
        assert!(line.contains("memory"), "{spawn:?}: {line}");
    }
}

/// A refused start drops the feed while the I/O runtime still runs, and logs
/// nothing about a close that ends in time.
#[test]
fn a_refused_start_drops_the_feed_before_the_io_runtime_stops() {
    let source = HookedSource::new(FakeSource::new().0);
    let (hook, io_slot, ran) = spawning_hook();
    let feed = HookedFeed::shared(hook);
    let run = run_held_with(test_config(1), source, Some(feed), move |runtime| {
        *io_slot.lock().unwrap() = Some(runtime.io_handle());
        let mut options = test_options();
        options.max_records = 0;
        runtime.with_options(options)
    });
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
    wait_until(HANG, "run to return", || run.join.is_finished());
    assert_eq!(run.gave_up_line(), None);
    let err = run.join.join().unwrap().expect_err("a refused start");
    assert!(err.to_string().contains("max_records"), "{err}");
}

/// An `into_runtime` call on a thread of its own, timed on a frozen clock.
struct HeldBuild {
    join: std::thread::JoinHandle<Result<(), super::BuildError>>,
    clock: Arc<RunClock>,
    /// Fires when the I/O runtime shuts down, the close's last step.
    io_stopped: mpsc::Receiver<()>,
    logs: LogCapture,
}

impl HeldBuild {
    fn start(pipeline: super::Pipeline, source: HookedSource) -> Self {
        let io_stopped = signal_io_stop(&pipeline.io_handle());
        let clock = RunClock::frozen();
        let logs = LogCapture::new();
        let (build_clock, build_logs) = (Arc::clone(&clock), logs.clone());
        let join = std::thread::spawn(move || {
            build_logs.during(tracing::Level::INFO, || {
                pipeline.into_runtime_on(source, &*build_clock).map(drop)
            })
        });
        *clock.reader.lock().unwrap() = Some(join.thread().id());
        HeldBuild {
            join,
            clock,
            io_stopped,
            logs,
        }
    }

    /// The error of a build whose close has ended.
    fn error(self) -> super::BuildError {
        self.io_stopped
            .recv_timeout(HANG)
            .expect("the close shuts the I/O runtime down");
        wait_until(HANG, "into_runtime to return", || self.join.is_finished());
        self.join.join().unwrap().expect_err("a build error")
    }

    /// Check that the build gives up on a blocked drop at its grace. Returns
    /// the error and the line that names what it left closing.
    fn error_past_its_grace(
        self,
        entered: &mpsc::Receiver<()>,
        release: mpsc::Sender<()>,
    ) -> (super::BuildError, String) {
        returns_at_the_close_grace(&self.join, &self.clock, entered);
        let line = gave_up_line(&self.logs).expect("the build logs the close it left");
        assert!(line.trim_start().starts_with("WARN"), "{line}");
        drop(release);
        (self.error(), line)
    }
}

/// A pipeline over `cfg` with a sink and a chain factory installed.
fn complete_pipeline(cfg: PipelineConfig) -> super::Pipeline {
    super::Pipeline::from_config(cfg)
        .expect("builder")
        .sink(null_sink(1))
        .expect("sink")
        .chains(|_| unreachable!("nothing runs the pipeline"))
}

/// A build error with a source `Drop` that never returns holds `into_runtime`
/// for the 3 s grace, then returns and logs the source. Regression for #3062.
#[test]
fn a_build_error_gives_up_on_a_source_drop_at_its_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let pipeline = super::Pipeline::from_config(test_config(1)).expect("builder");
    let (err, line) = HeldBuild::start(pipeline, source).error_past_its_grace(&entered, release);
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    assert!(line.contains("source=hooked"), "{line}");
}

/// A feed `Drop` that never returns holds a build error for the same grace, and
/// the line names the feed. The error comes from an entry check, past the ones
/// for a missing step. Regression for #3062.
#[test]
fn a_build_error_gives_up_on_a_feed_drop_at_its_grace() {
    let (hook, entered, release) = blocking_hook();
    let store = crate::config::ComponentConfig::new("kafka", serde_yaml::Value::Null);
    let pipeline = complete_pipeline(test_config(1).with_store("events", store))
        .with_feed(HookedFeed::shared(hook));
    let source = HookedSource::new(FakeSource::new().0);
    let (err, line) = HeldBuild::start(pipeline, source).error_past_its_grace(&entered, release);
    assert!(err.to_string().starts_with("stores.events: "), "{err}");
    assert!(line.contains("memory"), "{line}");
}

/// A build error drops the feed while the I/O runtime still runs, and logs
/// nothing about a close that ends in time.
#[test]
fn a_build_error_drops_the_feed_before_the_io_runtime_stops() {
    let (hook, io_slot, ran) = spawning_hook();
    let pipeline = super::Pipeline::from_config(test_config(1))
        .expect("builder")
        .with_feed(HookedFeed::shared(hook));
    *io_slot.lock().unwrap() = Some(pipeline.io_handle());
    let build = HeldBuild::start(pipeline, HookedSource::new(FakeSource::new().0));
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    let logs = build.logs.clone();
    let err = build.error();
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    assert_eq!(gave_up_line(&logs), None);
}

/// A pipeline or a runtime dropped without a run drops its feed while the I/O
/// runtime still runs.
#[test]
fn an_unrun_pipeline_drops_the_feed_before_the_io_runtime_stops() {
    for assembled in [false, true] {
        let (hook, io_slot, ran) = spawning_hook();
        let pipeline = complete_pipeline(test_config(1)).with_feed(HookedFeed::shared(hook));
        *io_slot.lock().unwrap() = Some(pipeline.io_handle());
        if assembled {
            let source = HookedSource::new(FakeSource::new().0);
            drop(pipeline.into_runtime(source).expect("into_runtime"));
        } else {
            drop(pipeline);
        }
        assert!(
            ran.recv_timeout(HANG).expect("the feed drops"),
            "assembled={assembled}: work the feed's Drop spawned did not run"
        );
    }
}

/// A source that panics in its `Drop` does not replace the build error, and the
/// panic is logged.
#[test]
fn a_panic_in_a_source_drop_still_returns_the_build_error() {
    let mut source = HookedSource::new(FakeSource::new().0);
    source.on_drop = Some(Box::new(|| panic!("the drop broke")));
    let pipeline = super::Pipeline::from_config(test_config(1)).expect("builder");
    let build = HeldBuild::start(pipeline, source);
    let logs = build.logs.clone();
    let err = build.error();
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    let line = logs.wait_for_line(HANG, "background thread panicked");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    assert!(line.contains("the drop broke"), "{line}");
}
