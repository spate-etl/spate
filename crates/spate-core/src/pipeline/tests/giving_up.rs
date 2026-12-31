use super::held_run::{
    HookedSource, RunClock, Slot, TEST_DRAIN, blocking_hook, holding, run_held, run_held_with,
};
use super::*;

/// A run that holds pipeline threads past their deadline.
struct StuckRun {
    h: Harness,
    /// The pipeline clock, frozen at the start, and the stop clock that reads
    /// it.
    clock: Arc<RunClock>,
    /// Each sender releases one held poll when it fires or drops.
    release: Vec<mpsc::Sender<()>>,
    /// Chain flushes before the run was told to stop.
    flushes_before: usize,
}

/// Start a run of `threads` pipeline threads on a frozen clock with
/// `drain_timeout`, where a lane on each of the first `held` threads blocks in
/// its first poll as a lane that ignores its timeout does, and wait until each
/// is held. The threads past `held` have no lane.
fn start_stuck(
    threads: usize,
    held: u32,
    drain_timeout: Duration,
    mode_factory: fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain,
) -> StuckRun {
    let mut cfg = stop_config(drain_timeout);
    cfg.pipeline.threads = Some(threads);
    start_stuck_with(cfg, held, mode_factory)
}

/// [`start_stuck`] on `cfg`, with its pipeline threads and drain timeout.
fn start_stuck_with(
    cfg: PipelineConfig,
    held: u32,
    mode_factory: fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain,
) -> StuckRun {
    let clock = Arc::new(RunClock {
        clock: crate::clock::TestClock::frozen(),
        reader: Mutex::new(None),
        reads: AtomicUsize::new(0),
    });
    let (reached_tx, reached) = mpsc::channel();
    let mut release = Vec::new();
    let mut polls = Vec::new();
    for lane in 0..held {
        let (go, go_rx) = mpsc::channel();
        release.push(go);
        polls.push((LaneId(lane), (reached_tx.clone(), go_rx)));
    }
    let run_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        move |log| {
            log.log_lane_drops = true;
            log.held_polls.extend(polls);
        },
        move |runtime, _| {
            runtime
                .with_clock(Arc::clone(&run_clock.clock) as _)
                .with_stop_clock(run_clock)
        },
        mode_factory,
    );
    *clock.reader.lock().unwrap() = Some(h.join.thread().id());
    // Lanes go to the least-loaded thread, the lowest index first.
    h.script.lock().unwrap().push_back(Script::Assign(
        (0..held)
            .map(|lane| LaneSpec {
                id: LaneId(lane),
                partition: PartitionId(lane),
                batches: Vec::new(),
            })
            .collect(),
    ));
    for _ in 0..held {
        reached
            .recv_timeout(HANG)
            .expect("each lane's poll is held");
    }
    let flushes_before = h.chain.flushes.load(Ordering::Relaxed);
    StuckRun {
        h,
        clock,
        release,
        flushes_before,
    }
}

impl StuckRun {
    /// Wait for a thread with no lane to flush on its `Shutdown`. On a frozen
    /// clock no other flush runs, and the drivers' deadline was read before
    /// the `Shutdown` was sent, while the clock was still at the start.
    fn wait_for_shutdown(&self) {
        wait_until(
            HANG,
            "a thread with no lane to flush on its Shutdown",
            || self.h.chain.flushes.load(Ordering::Relaxed) > self.flushes_before,
        );
    }

    /// Release every held poll and wait for each held thread to drop its lane
    /// on its way out, so none outlives the test, then return the run's
    /// result.
    fn release_polls_and_join(self) -> Result<ExitReport, super::runtime::StartError> {
        let held = self.release.len();
        drop(self.release);
        wait_until(HANG, "each held thread to drop its lane", || {
            let log = self.h.shared.lock().unwrap();
            log.log.iter().filter(|e| *e == "lane-dropped").count() == held
        });
        self.h.join.join().unwrap()
    }

    /// The lines that say `run` gave up on a pipeline thread.
    fn abandon_lines(&self) -> Vec<String> {
        self.h
            .logs
            .lines()
            .into_iter()
            .filter(|line| line.contains("had not stopped"))
            .collect()
    }
}

/// Pipeline threads that never take their `Shutdown`, here held in a lane poll
/// that ignores its timeout, do not hold `run`. It gives up on both 500 ms
/// past their deadline, logs each with its heartbeat age, drains the sink with
/// no budget left, and fails the run on the first. Regression for #2399.
#[test]
fn a_thread_that_never_stops_does_not_hold_run() {
    let mut cfg = stop_config(Duration::from_millis(100));
    cfg.pipeline.threads = Some(3);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = start_stuck_with(cfg, 2, ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(600));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    let budgets = run.h.sink_budgets.lock().unwrap().clone();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!(
            "a thread that never stopped fails the run: {:?}",
            report.state
        );
    };
    assert_eq!(
        (failure.component.as_str(), failure.reason.as_str()),
        (
            "driver-0",
            "pipeline thread did not stop within 500ms after its deadline"
        )
    );
    assert_eq!(abandoned.len(), 2, "{abandoned:?}");
    for (thread, line) in abandoned.iter().enumerate() {
        assert!(line.trim_start().starts_with("ERROR"), "{line}");
        assert!(
            line.contains(&format!("thread={thread} heartbeat_age=600ms")),
            "{line}"
        );
    }
    assert_eq!(budgets, vec![Duration::ZERO]);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
}

/// A pipeline thread that ends before the grace past its deadline runs out is
/// joined, and the run completes.
#[test]
fn a_thread_that_stops_within_the_grace_is_joined() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(599));
    // Past the drivers' deadline, so the controller stops waiting for the
    // thread and hands over to `run`, which starts its join.
    let _ = run
        .h
        .logs
        .wait_for_line(HANG, "drivers did not finish draining");
    run.clock.wait_for_reads();
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
    assert_eq!(abandoned, Vec::<String>::new());
}

/// After a controller panic, `run` gives up on a pipeline thread that never
/// takes its `Shutdown` 500 ms past the deadline it stopped the threads by,
/// and the run fails on the controller.
#[test]
fn a_controller_panic_does_not_wait_on_a_thread_that_never_stops() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.script.lock().unwrap().push_back(Script::PanicPoll);
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(600));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!("a controller panic fails the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "controller");
    assert_eq!(abandoned.len(), 1, "{abandoned:?}");
    assert!(
        abandoned[0].contains("thread=0 heartbeat_age=600ms"),
        "{abandoned:?}"
    );
}

/// After a controller panic, a pipeline thread that ends before the grace past
/// the deadline it was stopped by runs out is joined, and nothing is logged as
/// abandoned.
#[test]
fn a_controller_panic_joins_a_thread_that_stops_within_the_grace() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.script.lock().unwrap().push_back(Script::PanicPoll);
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(599));
    // Between the panic and the join, `run` reads the stop clock only to set
    // the threads' deadline, so two more reads mean it is in the join.
    run.clock.wait_for_reads();
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!("a controller panic fails the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "controller");
    assert_eq!(abandoned, Vec::<String>::new());
}

/// Pins that the wait for the pipeline threads to drain runs on the stop
/// clock: a thread held in its poll does not hold `run` once that clock passes
/// an hour's drain timeout.
#[test]
fn the_wait_for_the_pipeline_threads_ends_on_the_stop_clock() {
    let hour = Duration::from_secs(3600);
    let run = start_stuck(2, 1, hour, ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(hour + Duration::from_millis(500));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    run.release_polls_and_join().expect("the run starts");
    assert_eq!(abandoned.len(), 1, "{abandoned:?}");
}

/// How long past the drain deadline `run` waits for a held controller.
const HELD_GRACE: Duration = Duration::from_secs(20);

/// The state gauge of the pipeline `name` for `state`.
fn state_gauge(metrics: &crate::metrics::MetricsHandle, name: &str, state: &str) -> Option<f64> {
    spate_test::metric_value(
        &metrics.render(),
        "spate_pipeline_state",
        &[("pipeline", name), ("state", state)],
    )
}

/// A final `flush_commits` that never returns holds `run` until 20 s past the
/// drain deadline. The report then fails on the source, carries an error for
/// the final commit, and lists the position an earlier tick committed.
#[test]
fn a_final_flush_that_never_returns_does_not_hold_run() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let cfg = test_config(1);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = run_held(cfg, source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[0..5, 5..10])]));
    wait_until(HANG, "a tick to commit", || {
        shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    assert_eq!(run.gave_up_line(), None);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let reason = "the source's final commit did not return within 20s after the drain deadline";
    assert_eq!(failure(&report), ("source", reason));
    assert_eq!(
        report.final_commit_error.as_ref().map(SourceError::reason),
        Some(reason)
    );
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
    assert_eq!(report.unacknowledged_batches, Some(0));
}

/// A final `commit` that never returns holds `run` for the same grace, and the
/// position it sent is not listed. Once released it still commits, and the
/// teardown ends.
#[test]
fn a_final_commit_that_never_returns_can_still_land() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_commit);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let run = run_held(cfg, source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[0..5, 5..10])]));
    wait_until(HANG, "the lane to deliver its batches", || {
        shared.lock().unwrap().lane_polls.len() > 2
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final commit runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    assert!(shared.lock().unwrap().committed.is_empty());
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(
        shared.lock().unwrap().committed.get(&PartitionId(0)),
        Some(&10)
    );
    let report = run.report();
    assert!(report.final_commit_error.is_some());
    assert_eq!(report.final_watermarks, vec![]);
}

/// A `poll_events` that never returns after a stop holds `run` until 20 s past
/// the stop's drain deadline. `run` then stops the pipeline threads and drains
/// the sink with no budget, and the report has no positions. The state gauge
/// still reads failed after the call returns and the controller drains.
#[test]
fn a_poll_that_never_returns_does_not_hold_a_stop() {
    let (source, shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    let cfg = test_config(2);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = run_held(cfg, source, None);
    entered.recv_timeout(HANG).expect("the source is polled");
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    assert_eq!(*run.budgets.lock().unwrap(), vec![Duration::ZERO]);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(shared.lock().unwrap().flush_commits_calls, 1);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
    assert_eq!(state_gauge(&metrics, &name, "draining"), Some(0.0));
    let report = run.report();
    assert_eq!(
        failure(&report),
        (
            "source",
            "a source call did not return within 20s after the drain deadline"
        )
    );
    assert!(report.final_commit_error.is_none());
    assert_eq!(report.final_watermarks, vec![]);
    assert_eq!(report.unacknowledged_batches, None);
}

/// An `open` that never returns after a stop ends at the same bound.
#[test]
fn an_open_that_never_returns_does_not_hold_a_stop() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_open);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source opens");
    run.shutdown.trigger();
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(failure(&run.report()).0, "source");
}

/// A run that fails with no stop asked for bounds the calls of its drain too:
/// the hand-back, before any thread drains, and the final flush. The run keeps
/// the failure that began the drain.
#[test]
fn a_failed_run_gives_up_on_a_source_call_in_its_drain() {
    let stop_reading: Slot = |s| &mut s.on_stop_reading;
    let flush: Slot = |s| &mut s.on_flush;
    for (slot, step) in [(stop_reading, "before the drain"), (flush, "final commit")] {
        let (source, _shared, script) = FakeSource::new();
        let (source, entered, release) = holding(source, slot);
        let run = run_held(test_config(1), source, None);
        script
            .lock()
            .unwrap()
            .push_back(Script::PollError(SourceError::fatal(
                "the broker went away",
            )));
        entered.recv_timeout(HANG).expect("the drain reaches it");
        let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
        assert!(line.contains(step), "{line}");
        drop(release);
        run.wait_for_the_teardown();
        let report = run.report();
        let (component, got) = failure(&report);
        assert_eq!(component, "source", "{step}");
        assert!(got.contains("the broker went away"), "{step}: {got}");
    }
}

/// The report of a run that gives up on its final flush carries what the drain
/// found first: a sink that refused during it, and a failed hand-back.
#[test]
fn a_held_final_flush_keeps_what_the_drain_reported() {
    let (source, shared, _script) = FakeSource::new();
    let (mut source, entered, release) = holding(source, |s| &mut s.on_flush);
    let (hook, handing_back, go_on) = blocking_hook();
    source.on_stop_reading = Some(hook);
    shared.lock().unwrap().hand_back_error = Some(SourceError::retryable("no answer"));
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    handing_back.recv_timeout(HANG).expect("the hand-back runs");
    run.failures.refuse("default", "the table is gone");
    drop(go_on);
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    assert!(failure(&report).1.contains("the table is gone"));
    assert_eq!(
        report.hand_back_error.as_ref().map(SourceError::reason),
        Some("no answer")
    );
}

/// A sink refusal the held controller has not read is still what the run fails
/// on.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_sink_refusal() {
    let (source, _shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("a poll is held");
    run.failures.refuse("default", "the table is gone");
    run.shutdown.trigger();
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "sink");
    assert!(reason.contains("the table is gone"), "{reason}");
}

/// A pipeline thread's failure the held controller has not read is still what
/// the run fails on, and is logged.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_thread_failure() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_commit);
    let run = run_held(test_config(1), source, None);
    script.lock().unwrap().push_back(Script::Assign(vec![lane(
        0,
        0,
        std::slice::from_ref(&(0..5)),
    )]));
    entered.recv_timeout(HANG).expect("a tick's commit is held");
    shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::fatal("the disk is gone"));
    wait_until(HANG, "the lane's poll to fail", || {
        shared.lock().unwrap().lane_poll_errors.is_empty()
    });
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    let logged = run.logs.wait_for_line(HANG, "the run failed");
    assert!(logged.contains("thread=0"), "{logged}");
    assert!(logged.contains("the disk is gone"), "{logged}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "driver-0");
    assert!(reason.contains("the disk is gone"), "{reason}");
}

/// A revocation's commit that fails fatally is what the run fails on, and is
/// logged, when the flush after it never returns. Once released, the
/// controller drains to the stop's deadline, which has passed, so the teardown
/// ends without the clock moving. Regression for #3073.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_failed_commit() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let run = run_held(no_tick_config(1), source, None);
    deliver_then_refuse_the_commit(&shared, &script);
    script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    entered.recv_timeout(HANG).expect("the revocation flushes");
    let logged = run.logs.wait_for_line(HANG, "the run failed");
    assert!(logged.contains("the credentials were rejected"), "{logged}");
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "source");
    assert!(reason.contains("the credentials were rejected"), "{reason}");
}

/// A final commit that fails fatally is what the run fails on when the final
/// flush after it never returns.
#[test]
fn a_run_that_gives_up_on_its_final_flush_keeps_a_failed_final_commit() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let run = run_held(no_tick_config(1), source, None);
    deliver_then_refuse_the_commit(&shared, &script);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (_, reason) = failure(&report);
    assert!(reason.contains("the credentials were rejected"), "{reason}");
    let error = report.final_commit_error.as_ref().map(SourceError::reason);
    assert!(
        error.is_some_and(|e| e.contains("did not return")),
        "{error:?}"
    );
}

/// A pipeline thread's failure ends the controller's pass before it serves a
/// pause another thread asked for, so a `pause` that never returns does not
/// hold the run. Regression for #3073.
#[test]
fn a_thread_failure_ends_the_run_before_a_pending_pause() {
    let (source, shared, script) = FakeSource::new();
    let (source, committing, release_commit) = holding(source, |s| &mut s.on_commit);
    let on_pause = Arc::clone(&source.on_pause);
    let (hook, pausing, release_pause) = blocking_hook();
    let mut cfg = test_config(2);
    cfg.checkpoint.max_pending_batches = 1;
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(1), (reached_tx, poll_held));
    let run = run_held(cfg, source, None);
    let one = std::slice::from_ref(&(0..5));
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, one), lane(1, 1, one)]));
    reached.recv_timeout(HANG).expect("lane 1's poll is held");
    committing
        .recv_timeout(HANG)
        .expect("a tick's commit is held");
    // Set only now, because a slow controller can serve a pause of lane 0
    // before its first commit.
    *on_pause.lock().unwrap() = Some(hook);
    shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::fatal("the disk is gone"));
    run.logs.wait_for_line(HANG, "the disk is gone");
    // Nothing is harvested while the commit is held, so lane 1 stays at the
    // ceiling and its thread asks for a pause.
    drop(release_poll);
    run.logs
        .wait_for_line(HANG, "pausing its lanes at the source partition=1");
    let passes = || {
        let log = shared.lock().unwrap();
        log.finished_calls.get(&LaneId(1)).copied()
    };
    // The line comes before the request, and the next pass after it.
    let before = passes();
    wait_until(HANG, "lane 1's next pass", || passes() > before);
    drop(release_commit);
    run.wait_for_the_teardown();
    assert!(pausing.try_recv().is_err(), "the source was paused");
    drop(release_pause);
    let report = run.report();
    let (_, reason) = failure(&report);
    assert!(reason.contains("the disk is gone"), "{reason}");
}

/// A thread that fails as `run` stops it is no cause: a run that gave up on
/// its source names the source, and one with a panicked controller names the
/// controller.
#[test]
fn a_thread_that_fails_as_run_stops_it_is_not_the_cause() {
    for held in [true, false] {
        let (source, shared, script) = FakeSource::new();
        let (source, entered, release) = holding(source, |s| &mut s.on_commit);
        shared.lock().unwrap().panicking_drops.insert(LaneId(0));
        let run = run_held(test_config(1), source, None);
        let one = std::slice::from_ref(&(0..5));
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![lane(0, 0, one)]));
        entered.recv_timeout(HANG).expect("a tick's commit is held");
        let want = if held {
            run.shutdown.trigger();
            run.gives_up_after(TEST_DRAIN + HELD_GRACE);
            drop(release);
            "source"
        } else {
            script.lock().unwrap().push_back(Script::PanicPoll);
            drop(release);
            "controller"
        };
        run.wait_for_the_teardown();
        let late = run
            .logs
            .wait_for_line(HANG, "another failure after the run failed");
        assert!(late.contains("component=driver-0"), "{late}");
        assert_eq!(failure(&run.report()).0, want);
    }
}

/// A source that drained its input while a pipeline thread did not stop fails
/// on the thread. The batch it left unacknowledged is still counted.
#[test]
fn a_drained_run_names_the_thread_that_did_not_stop() {
    let (source, shared, script) = FakeSource::new();
    {
        let mut log = shared.lock().unwrap();
        log.log_lane_drops = true;
        log.lost_acks.insert(LaneId(0), LostAck::Error);
    }
    let run = run_held(test_config(2), HookedSource::new(source), None);
    script.lock().unwrap().push_back(Script::Assign(vec![lane(
        0,
        0,
        std::slice::from_ref(&(0..5)),
    )]));
    wait_until(HANG, "the lane to lose its batch", || {
        shared.lock().unwrap().lost_acks.is_empty()
    });
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(0), (reached_tx, poll_held));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    {
        let mut script = script.lock().unwrap();
        // Its own event, so the lane goes to the thread that has none.
        script.push_back(Script::Add(vec![lane(1, 1, &[])]));
        script.push_back(Script::Drained);
    }
    // The free thread drops its lane on its `Shutdown`, which the controller
    // sends after it has read the threads' deadline.
    wait_until(HANG, "the free thread to drop its lane", || {
        let log = shared.lock().unwrap();
        log.log.iter().any(|e| *e == "lane-dropped")
    });
    run.clock.advance(TEST_DRAIN + Duration::from_millis(500));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release_poll);
    run.wait_for_the_teardown();
    let report = run.report();
    assert_eq!(failure(&report).0, "driver-0");
    assert_eq!(report.unacknowledged_batches, Some(1));
}

/// A run that gives up on its final flush after a pipeline thread did not stop
/// fails on the thread, which failed first.
#[test]
fn a_held_final_flush_keeps_the_failure_of_a_stuck_thread() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    {
        let mut log = shared.lock().unwrap();
        log.log_lane_drops = true;
        log.held_polls.insert(LaneId(0), (reached_tx, poll_held));
    }
    let run = run_held(test_config(2), source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[])]));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    // Its own event, so the lane goes to the thread that has none.
    script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![lane(1, 1, &[])]));
    wait_until(HANG, "the second lane is polled", || {
        let log = shared.lock().unwrap();
        log.lane_polls.iter().any(|(lane, _)| *lane == LaneId(1))
    });
    run.shutdown.trigger();
    // The free thread drops its lane on its `Shutdown`, which the controller
    // sends after it has read the threads' deadline.
    wait_until(HANG, "the free thread to drop its lane", || {
        let log = shared.lock().unwrap();
        log.log.iter().any(|e| *e == "lane-dropped")
    });
    run.clock.advance(TEST_DRAIN + Duration::from_millis(500));
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(HELD_GRACE);
    drop((release, release_poll));
    run.wait_for_the_teardown();
    assert_eq!(failure(&run.report()).0, "driver-0");
}

/// A sink drain that ends past the drain deadline gives the final commit the
/// whole grace from the drain's end.
#[test]
fn the_grace_of_the_final_commit_counts_from_a_late_sink_drain() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let run = run_held(test_config(1), source, None);
    *run.drain_takes.lock().unwrap() = TEST_DRAIN + Duration::from_secs(30);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
}

/// A run that gives up on its source closes the feed once, with 1 s, and
/// returns when that second has passed without the close settling.
#[test]
fn giving_up_on_the_source_closes_the_feed() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let feed = Arc::new(HandingBackFeed::new("memory").holding_its_close());
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    cfg.checkpoint.drain_timeout = Duration::from_secs(60);
    let run = run_held(cfg, source, Some(Arc::clone(&feed) as _));
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.wait_for_the_reports();
    run.clock.advance(Duration::from_secs(60) + HELD_GRACE);
    wait_until(HANG, "the feed to close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    assert!(!run.join.is_finished(), "run waits for the close");
    // The close's bound can be read either side of one advance, so the clock
    // moves until it is past.
    wait_until(HANG, "run to return", || {
        run.clock.advance(Duration::from_secs(1));
        run.join.is_finished()
    });
    assert_eq!(*feed.closes.lock().unwrap(), vec![Duration::from_secs(1)]);
    drop(release);
    run.wait_for_the_teardown();
}

/// When the system refuses the thread for the teardown, `run` still returns
/// with the controller held.
#[test]
fn a_refused_teardown_thread_does_not_hold_run() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let run = run_held_with(test_config(1), source, None, |runtime| {
        runtime.refusing_spawn(Spawn::Teardown)
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
}
