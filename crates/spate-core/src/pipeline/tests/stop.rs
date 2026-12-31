use super::held_run::{RunClock, TEST_DRAIN, holding, run_held};
use super::*;
use crate::pipeline::controller::{wait_barrier, wait_drivers};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};

/// A batch that can never unblock must not hold shutdown hostage until the
/// barrier deadline. The driver's retry loop observes the shutdown flag,
/// abandons the batch (failing its acknowledgment so the data replays),
/// and exits promptly. The stop clock is frozen, so a run that waits for the
/// drain deadline never returns.
#[test]
fn shutdown_during_permanently_blocked_batch_exits_promptly_and_fails_the_batch() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_stop_clock(crate::clock::TestClock::frozen()),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::BlockForever,
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    // A block pauses the lane, so the driver is inside its retry loop.
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.shutdown.trigger();
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    // The abandoned batch's offsets never became committable. Nothing was
    // consumed, so no watermark advanced and no commit happened.
    assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 0);
    let log = h.shared.lock().unwrap();
    assert!(
        log.committed.is_empty(),
        "a blocked, abandoned batch must not commit: {:?}",
        log.committed
    );
}

/// Pins that a stop reads on while the source answers `reading_on_stop`
/// until the reserve before the deadline, in the draining state, and calls
/// `stop_reading` at the reserve, before the drivers drop their lanes.
#[test]
fn a_stop_reads_on_until_the_reserve_then_hands_back() {
    let drain_timeout = Duration::from_secs(600);
    let mut cfg = stop_config(drain_timeout);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(cfg, true, &clock, |_| None, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });

    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE - Duration::from_millis(1));
    let asked = h.shared.lock().unwrap().reading_on_stop_calls;
    wait_until(HANG, "three more passes", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 3
    });
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_pipeline_state",
            &[("pipeline", pipeline_name.as_str()), ("state", "draining")],
        ),
        Some(1.0),
        "{rendered}"
    );

    clock.advance(Duration::from_millis(1));
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let log = h.shared.lock().unwrap();
    assert_eq!(log.stop_reading_calls, 1);
    let at = |entry: &str| log.log.iter().position(|e| e == entry);
    assert!(
        at("stop_reading") < at("lane-dropped") && at("lane-dropped").is_some(),
        "{:?}",
        log.log
    );
    // With no feed that hands back, the sink drains to the deadline itself.
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE]
    );
}

/// Pins that a source with nothing left to read ends the read phase on the
/// first pass, so the stop drains without waiting for the reserve.
#[test]
fn a_stop_with_nothing_left_to_read_drains_at_once() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        ok_chain,
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    h.shutdown.trigger();
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let log = h.shared.lock().unwrap();
    assert_eq!((log.reading_on_stop_calls, log.stop_reading_calls), (1, 1));
}

/// Pins that a batch blocked when the stop begins keeps retrying through the
/// read phase and is delivered, where the drain would abandon it for replay.
#[test]
fn a_batch_blocked_during_the_read_phase_is_not_abandoned() {
    let open = Arc::new(AtomicBool::new(false));
    let unblock = Arc::clone(&open);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        true,
        &clock,
        |_| None,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::BlockUntil(Arc::clone(&unblock)),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.shutdown.trigger();
    let asked = h.shared.lock().unwrap().reading_on_stop_calls;
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 3
    });
    open.store(true, Ordering::Relaxed);
    wait_until(HANG, "the batch is taken", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.shared.lock().unwrap().read_on_stop = false;
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// Pins that a failed run reads nothing more and hands back at once.
#[test]
fn a_failure_drain_hands_back_without_reading_on() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        true,
        &clock,
        |_| None,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FatalAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    let log = h.shared.lock().unwrap();
    assert_eq!((log.reading_on_stop_calls, log.stop_reading_calls), (0, 1));
}

/// Pins that a source whose run ends drained hands nothing back, and that a
/// drain no stop began runs to `drain_timeout` from its own start: the sink
/// to a second before it, the feed's close to the end.
#[test]
fn a_drained_run_does_not_stop_reading() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        true,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(*feed.closes.lock().unwrap(), vec![drain_timeout]);
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![drain_timeout - Duration::from_secs(1)]
    );
}

/// Pins that the runtime closes a feed it was given once, after the final
/// commit's flush.
#[test]
fn the_runtime_closes_its_feed_after_the_final_commit() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |log| {
            let feed = Arc::new(HandingBackFeed::new("sqs").logging_into(Arc::clone(log)));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(feed.closes.lock().unwrap().len(), 1);
    let log = h.shared.lock().unwrap();
    let close = log.log.iter().position(|e| e == "close");
    let last_flush = log.log.iter().rposition(|e| e == "flush_commits");
    assert!(last_flush.is_some() && close > last_flush, "{:?}", log.log);
    assert_eq!(
        log.log.last().map(String::as_str),
        Some("close"),
        "{:?}",
        log.log
    );
}

/// Pins that the close's bound is what is left of the stop's deadline, read
/// on the stop clock: the whole reserve when the read phase ran to it.
#[test]
fn the_close_gets_the_rest_of_the_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        true,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(
        *feed.closes.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE]
    );
    // The sink drain ends a second early, which leaves that second to the
    // close when the sink drains slower than this one.
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE - Duration::from_secs(1)]
    );
}

/// Pins that a close that never settles ends the run at the deadline, with
/// a warning, and leaves the exit state alone.
#[test]
fn a_close_that_never_settles_ends_at_the_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let h = start_stopping(
        cfg,
        true,
        &clock,
        |_| Some(Arc::new(HandingBackFeed::new("sqs").holding_its_close())),
        ok_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout + Duration::from_secs(1));
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        warnings
            .iter()
            .any(|line| line.contains("did not close in the time it had")),
        "{warnings:#?}"
    );
}

/// Pins that the wait for the close runs on the stop clock: a millisecond
/// short of an hour it still waits, and at the hour the run ends with a
/// warning.
#[test]
fn the_wait_for_the_close_ends_on_the_stop_clock() {
    let drain_timeout = Duration::from_secs(3600);
    let short = Duration::from_millis(1);
    for settles in [true, false] {
        let clock = Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        });
        let mut cfg = stop_config(drain_timeout);
        cfg.feed = feed_section("sqs: {}");
        let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
        let (stop_clock, given) = (Arc::clone(&clock), Arc::clone(&feed));
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| runtime.with_stop_clock(stop_clock).with_feed(given),
            ok_chain,
        );
        h.shutdown.trigger();
        wait_until(HANG, "the close begins", || {
            !feed.closes.lock().unwrap().is_empty()
        });
        // The first read after the close begins sets the deadline.
        clock.wait_for_reads();
        clock.advance(drain_timeout - short);
        clock.wait_for_reads();
        if settles {
            feed.settle_held_closes();
        } else {
            clock.advance(short);
        }
        joined(&h);
        assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
        let gave_up = warn_lines(h.logs.lines())
            .iter()
            .any(|line| line.contains("did not close in the time it had"));
        assert_eq!(gave_up, !settles, "settled a millisecond short: {settles}");
    }
}

/// A wait on a drain barrier runs its step between slices and ends when its
/// clock reads the deadline. The shutdown's wait logs an error only when a
/// pipeline thread has not arrived by then.
#[test]
fn a_wait_on_a_drain_barrier_ends_at_its_deadline() {
    let clock = crate::clock::TestClock::frozen();
    let deadline = clock.now() + Duration::from_secs(3600);
    let barrier = DrainBarrier::new(1);
    let mut steps = 0;
    let arrived = wait_barrier(&barrier, deadline, &*clock, || {
        steps += 1;
        clock.advance(Duration::from_secs(1800));
    });
    assert_eq!((arrived, steps), (false, 2));

    let logged = || {
        let logs = LogCapture::new();
        logs.during(tracing::Level::ERROR, || {
            wait_drivers(&barrier, deadline, &*clock);
        });
        logs.lines()
            .iter()
            .filter(|line| line.contains("drivers did not finish draining"))
            .count()
    };
    assert_eq!(logged(), 1, "a thread is missing");
    barrier.arrive();
    assert_eq!(logged(), 0, "every thread arrived");
}

/// Pins that the wait for the sink's drain runs on the stop clock, and ends
/// 2 s after the later of the pipeline threads' deadline and the wait's start.
/// `late` starts the wait 10 s past that deadline, behind a thread held in its
/// poll.
#[test]
fn the_wait_for_the_sink_drain_ends_on_the_stop_clock() {
    let hour = Duration::from_secs(3600);
    let short = Duration::from_millis(1);
    for late in [false, true] {
        // No `reader`: the controller's thread makes the reads.
        let clock = Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        });
        let (started_tx, started) = mpsc::channel();
        let (drain_go, drain_held) = oneshot::channel();
        let (reached_tx, reached) = mpsc::channel();
        let (poll_go, poll_held) = mpsc::channel();
        let mut cfg = stop_config(hour);
        cfg.pipeline.threads = Some(2);
        let stop_clock = Arc::clone(&clock);
        let h = start_prepared(
            cfg,
            no_idle_flush(),
            |log| {
                log.held_drain = Some((started_tx, drain_held));
                if late {
                    log.held_polls.insert(LaneId(0), (reached_tx, poll_held));
                }
            },
            move |runtime, _| runtime.with_stop_clock(stop_clock),
            ok_chain,
        );
        if late {
            assign_one_lane(&h, &[]);
            reached.recv_timeout(HANG).expect("the lane's poll is held");
        }
        let flushes = flush_calls(&h);
        h.shutdown.trigger();
        let mut left = hour + Duration::from_secs(2);
        if late {
            // The other thread flushes on its `Shutdown`, so the deadline was
            // read before the clock moves past it.
            wait_until(HANG, "a flush on the Shutdown", || {
                flush_calls(&h) > flushes
            });
            clock.advance(hour + Duration::from_secs(10));
            left = Duration::from_secs(2);
        }
        started.recv_timeout(HANG).expect("the sink drains");
        // The final commit's flush is what the controller runs once it stops
        // waiting.
        let gave_up = || h.shared.lock().unwrap().flush_commits_calls > 0;
        // The controller reads the clock no more once it gives up.
        let still_waits = || {
            let seen = clock.reads.load(Ordering::SeqCst);
            wait_until(HANG, "the controller to read the stop clock", || {
                gave_up() || clock.reads.load(Ordering::SeqCst) > seen + 1
            });
            !gave_up()
        };
        assert!(still_waits(), "gave up at once, late: {late}");
        clock.advance(left - short);
        assert!(still_waits(), "gave up a millisecond short, late: {late}");
        clock.advance(short);
        wait_until(HANG, "the wait for the drain to end", gave_up);
        drop((drain_go, poll_go));
        joined(&h);
        h.join.join().unwrap().expect("the run starts");
    }
}

/// Pins that a source keeping `Source::reading_on_stop`'s default reads
/// nothing on after the stop, so it drains without waiting for the reserve.
#[test]
fn a_source_that_does_not_read_on_drains_at_once() {
    struct Plain(FakeSource);
    impl Source for Plain {
        type Lane = FakeLane;

        fn component_type(&self) -> &str {
            "source"
        }
        fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
            self.0.open(ctx)
        }
        fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
            self.0.poll_events(timeout)
        }
        fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
            self.0.commit(watermarks)
        }
    }
    let (inner, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        stop_config(Duration::from_secs(600)),
        Plain(inner),
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options())
    .with_stop_clock(crate::clock::TestClock::frozen());
    runtime.shutdown_handle().trigger();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "run() to return", || join.is_finished());
    assert_eq!(join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that a source whose `open` failed is not asked to hand back or to
/// flush its commits. Regression for #1674.
#[test]
fn a_source_that_failed_to_open_is_not_asked_to_stop_reading() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_prepared(
        stop_config(Duration::from_secs(600)),
        test_options(),
        |log| log.fail_open = true,
        move |runtime, _| runtime.with_stop_clock(clock),
        ok_chain,
    );
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a source that failed to open must fail the run: {report:?}");
    };
    assert_eq!(
        failure.reason,
        "source open failed: source error (Fatal): scripted open failure: scripted cause"
    );
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    assert_eq!(h.shared.lock().unwrap().flush_commits_calls, 0);
}

/// Pins that a stop which arrives while a revocation waits on a driver held
/// by a blocked batch reaches that driver when the source reads nothing on,
/// so the run drains without waiting out the revocation's budget.
#[test]
fn a_stop_during_a_blocked_revocation_drains_at_once() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        blocked_chain,
    );
    revoke_a_blocked_lane(&h);
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 0);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that while a revocation waits on a driver held by a blocked batch,
/// the controller lets the source renew what it holds on more than one pass.
/// Regression for #1278.
#[test]
fn a_revocation_waiting_on_its_drain_lets_the_source_renew() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        blocked_chain,
    );
    revoke_a_blocked_lane(&h);
    wait_until(HANG, "the source renews during the wait", || {
        h.shared.lock().unwrap().renew_held_calls >= 2
    });
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that a revocation waiting on its drain during a stop's read phase
/// lets the source renew on each pass, the passes counted by the
/// `reading_on_stop` the same wait asks on each one.
#[test]
fn a_revocation_during_the_read_phase_renews_on_each_pass() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(drain_timeout),
        true,
        &clock,
        |_| None,
        blocked_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    revoke_a_blocked_lane(&h);
    let (asked, renewed) = {
        let log = h.shared.lock().unwrap();
        (log.reading_on_stop_calls, log.renew_held_calls)
    };
    wait_until(HANG, "five passes of the wait", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 5
    });
    let (passes, renews) = {
        let log = h.shared.lock().unwrap();
        (
            log.reading_on_stop_calls - asked,
            log.renew_held_calls - renewed,
        )
    };
    // One `reading_on_stop` may precede the wait's first pass.
    assert!(
        renews + 1 >= passes,
        "{renews} renewals over {passes} passes"
    );
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_revoked_while_blocked(&h.shared);
}

/// The lane's batch blocked and its revocation reached the controller.
fn assert_revoked_while_blocked(shared: &SharedLog) {
    let log = shared.lock().unwrap();
    assert!(!log.pauses.is_empty(), "the batch never blocked");
    let revoked = log.log.iter().position(|e| e == "revoke-delivered");
    let stopped = log.log.iter().position(|e| e == "stop_reading");
    assert!(revoked.is_some() && revoked < stopped, "{:?}", log.log);
}

/// Pins that a stop request names whether it is set and when it was first
/// asked for.
#[test]
fn a_stop_request_reports_its_trigger() {
    let clock = crate::clock::TestClock::frozen();
    let runtime = assembled_runtime(
        test_config(1),
        FakeSource::new().0,
        |_thread| unreachable!("the runtime does not run"),
        test_sink().0,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_stop_clock(Arc::clone(&clock) as _);
    let handle = runtime.shutdown_handle();
    assert!(
        format!("{handle:?}").contains("set: false, at: None"),
        "{handle:?}"
    );
    handle.trigger();
    clock.advance(Duration::from_secs(1));
    handle.trigger();
    let printed = format!("{handle:?}");
    assert!(printed.contains("set: true, at: Some("), "{printed}");
}

/// Pins that a revocation during the stop's reading, waiting on a blocked
/// batch, ends at the reserve, so the hand-back and the drain still run.
#[test]
fn a_revocation_during_the_read_phase_ends_at_the_reserve() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(drain_timeout),
        true,
        &clock,
        |_| None,
        blocked_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    revoke_a_blocked_lane(&h);
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 1);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that the drain deadline counts from the trigger: a stop asked for
/// before the source finished opening leaves the close what is left after
/// the open.
#[test]
fn the_drain_deadline_counts_from_the_trigger() {
    let drain_timeout = Duration::from_secs(600);
    let opening = Duration::from_secs(10);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let in_open = Arc::clone(&clock);
    let stop_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| {
            log.accept_feed = true;
            log.advance_in_open = Some((in_open, opening));
        },
        move |runtime, _| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            let runtime = runtime.with_stop_clock(stop_clock).with_feed(feed);
            runtime.shutdown_handle().trigger();
            runtime
        },
        ok_chain,
    );
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(*feed.closes.lock().unwrap(), vec![drain_timeout - opening]);
}

/// Pins that a close the feed rejects ends the run completed, with a
/// warning that carries the feed's reason.
#[test]
fn a_rejected_close_warns_with_its_reason() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    let feed = kept.lock().unwrap().clone().unwrap();
    h.shutdown.trigger();
    wait_until(HANG, "the close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    feed.reject_held_closes(&crate::feed::FeedError::new(
        crate::feed::FeedErrorKind::Retryable,
        "2 units not handed back",
    ));
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        warnings.iter().any(|line| {
            line.contains("did not close cleanly")
                && line.contains("error=")
                && line.contains("2 units not handed back")
        }),
        "{warnings:#?}"
    );
}

/// Pins that a close settled after the feed records it ends the run
/// completed, with no warning.
#[test]
fn a_close_settled_after_it_is_recorded_ends_the_run_completed() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    let feed = kept.lock().unwrap().clone().unwrap();
    h.shutdown.trigger();
    wait_until(HANG, "the close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    feed.settle_held_closes();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        !warnings.iter().any(|line| line.contains("did not close")),
        "{warnings:#?}"
    );
}

/// Pins that a feed that does not hand back leaves the sink drain the whole
/// deadline.
#[test]
fn a_feed_that_does_not_hand_back_leaves_the_sink_the_whole_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("memory: {}");
    let h = start_stopping(cfg, false, &clock, |_| None, ok_chain);
    h.script.lock().unwrap().push_back(Script::Drained);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(*h.sink_budgets.lock().unwrap(), vec![drain_timeout]);
}

/// Pins that an assignment during the stop's reading leaves the pipeline in
/// the draining state.
#[test]
fn an_assignment_during_the_read_phase_keeps_the_pipeline_draining() {
    let drain_timeout = Duration::from_secs(600);
    let mut cfg = stop_config(drain_timeout);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(cfg, true, &clock, |_| None, ok_chain);
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let state = |name: &str| {
        spate_test::metric_value(
            &handle.render(),
            "spate_pipeline_state",
            &[("pipeline", pipeline_name.as_str()), ("state", name)],
        )
    };
    assert_eq!(state("draining"), Some(1.0));
    assert_eq!(state("running"), Some(0.0));
    clock.advance(drain_timeout);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that SIGTERM begins the graceful stop, so the run drains and
/// returns.
#[cfg(unix)]
#[test]
fn a_sigterm_stops_the_run() {
    // A listener of the test's own replaces the default action first, so a
    // SIGTERM sent before the runtime listens does not end the test process.
    let signals = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _listener = signals.block_on(async { signal(SignalKind::terminate()).unwrap() });
    let mut options = test_options();
    options.handle_signals = true;
    let h = start_with(test_config(1), options, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let pid = std::process::id().to_string();
    // The runtime's listener may not be installed yet, so the signal is
    // sent until the run ends.
    wait_until(HANG, "SIGTERM to stop the run", || {
        if h.join.is_finished() {
            return true;
        }
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(sent.success());
        std::thread::sleep(Duration::from_millis(50));
        false
    });
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// A stop's blocked flush ends at the lanes' deadline on the stop clock, so
/// the run returns once that clock reaches it.
#[test]
fn a_blocked_flush_ends_at_the_lanes_deadline_on_the_stop_clock() {
    let clock = crate::clock::TestClock::frozen();
    let drain = Duration::from_secs(600);
    let mut cfg = stop_config(drain);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let stop_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        no_idle_flush(),
        |_| {},
        move |runtime, _| runtime.with_stop_clock(stop_clock),
        blocked_flush_chain,
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let flushed = flush_calls(&h);
    h.shutdown.trigger();
    wait_until(HANG, "the drain's flush retrying", || {
        flush_calls(&h) >= flushed + 3
    });
    clock.advance(drain);
    joined(&h);
}

/// A source that drains in the poll a stop arrived in keeps the whole
/// `drain_timeout`, even when the stop's own deadline has passed.
#[test]
fn a_source_that_drains_as_a_stop_arrives_keeps_its_drain_timeout() {
    let (source, _shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    script.lock().unwrap().push_back(Script::Drained);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("a poll is held");
    run.shutdown.trigger();
    run.clock.advance(TEST_DRAIN);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(*run.budgets.lock().unwrap(), vec![TEST_DRAIN]);
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A sink refused while the source opens fails the run, and the source that
/// did open is still asked to hand back and to flush.
#[test]
fn a_sink_refused_during_open_still_ends_the_source_in_order() {
    let (source, shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_open);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source opens");
    run.failures.refuse("default", "the table is gone");
    drop(release);
    run.wait_for_the_teardown();
    {
        let log = shared.lock().unwrap();
        assert_eq!((log.stop_reading_calls, log.flush_commits_calls), (1, 1));
    }
    assert_eq!(failure(&run.report()).0, "sink");
}
