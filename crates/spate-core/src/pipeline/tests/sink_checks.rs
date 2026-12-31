use super::*;
// `super::metrics` is the test module of that name.
use ::metrics;

/// A sink check that refuses its sink fails the run with its reason on the
/// controller's next pass, with no commit tick to wait for.
#[test]
fn a_refused_sink_fails_the_run_without_a_commit_tick() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.sink_failures.refuse("default", "the remote changed");
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
}

/// A check that refuses its sink during a commit tick fails the run before
/// the source hears of a stall, so a batch the refusal abandoned is never
/// handed to the source to act on, as a seeded source would fail its unit
/// back.
#[test]
fn a_sink_refused_during_a_tick_names_no_stall_to_the_source() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(2),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    passes(&h, 3);
    // The tick's commit of the first batch runs this after the top of the
    // pass has read the register.
    let failures = h.sink_failures.clone();
    h.shared.lock().unwrap().in_commit = Some(Box::new(move || {
        failures.refuse("default", "the remote changed");
    }));
    clock.advance(Duration::from_secs(60));
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
    let log = h.shared.lock().unwrap();
    assert_eq!(
        log.committed.get(&PartitionId(0)),
        Some(&10),
        "the tick committed"
    );
    assert!(log.stalled.is_empty(), "named a stall: {:?}", log.stalled);
}

/// A sink with a check and no probe still has its check run, and a `Fatal`
/// answer fails the run naming the sink.
#[test]
fn a_check_without_a_probe_runs_and_fails_the_run() {
    let (source, shared, _script) = FakeSource::new();
    let (mut sink, _drained) = test_sink();
    let check: super::SinkCheckFn =
        Box::new(|| Box::pin(async { Err(SinkError::fatal("the remote changed")) }));
    sink.checks = vec![SinkCheck {
        sink: "default".into(),
        check,
        metrics: check_gauge("default").0,
    }];
    let chain_shared = Arc::new(ChainShared::default());
    let runtime = assembled_runtime(
        test_config(1),
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&shared)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "the check fails the run", || join.is_finished());
    let report = join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("the check must fail the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "sink");
    assert_eq!(
        failure.reason,
        "sink `default`: sink error (Fatal): the remote changed"
    );
}

/// A check that refuses its sink while the sink drains, after the
/// controller's loop has ended, still fails a run that was stopping cleanly.
#[test]
fn a_sink_refused_during_the_drain_fails_the_run() {
    let (source, shared, _script) = FakeSource::new();
    let failures = SinkFailures::new();
    let (queues, receivers) = shard_queues(1, 8);
    let refusing = failures.clone();
    let drain: super::SinkDrainFn = Box::new(move |_budget| {
        Box::pin(async move {
            let _receivers = receivers;
            refusing.refuse("default", "the remote changed");
            DrainReport::default()
        })
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness::default(),
        checks: Vec::new(),
        failures,
    };
    let chain_shared = Arc::new(ChainShared::default());
    let runtime = assembled_runtime(
        test_config(1),
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&shared)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    runtime.shutdown_handle().trigger();
    let report = runtime.run().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
}

/// A check run each round by [`super::runtime::probe_sinks`], answering
/// from `answers` in turn and `Ok` once they run out, and counting its calls,
/// with a reader of its gauge.
fn scripted_check(
    sink: &str,
    answers: Vec<Option<ErrorClass>>,
    calls: &Arc<AtomicUsize>,
) -> (SinkCheck, impl Fn() -> f64 + use<>) {
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    let calls = Arc::clone(calls);
    let check: super::SinkCheckFn = Box::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        let answer = answers.lock().unwrap().pop_front().flatten();
        Box::pin(async move {
            match answer {
                Some(class) => Err(SinkError::from_class(class, "scripted check")),
                None => Ok(()),
            }
        })
    });
    let (metrics, failing) = check_gauge(sink);
    (
        SinkCheck {
            sink: sink.into(),
            check,
            metrics,
        },
        failing,
    )
}

/// Health with every condition met but the ones a test registers, as the
/// runtime leaves it for a pipeline with no probe.
fn ready_health() -> Arc<crate::admin::HealthState> {
    let health = crate::admin::HealthState::new(0, crate::admin::HealthThresholds::default());
    health.set_assignment_received(true);
    health.set_sinks_connected(true);
    health
}

/// A `Fatal` check refuses its sink and fails the run once, reads not ready
/// from then on, and is not run again: a later `Ok` cannot make the sink
/// ready or writable. The gauge keeps the round before's answer, here `0`.
#[test]
fn a_fatal_check_refuses_its_sink_for_the_rest_of_the_run() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check("a", vec![None, Some(ErrorClass::Fatal)], &calls);
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    assert!(health.unready().is_empty(), "{:?}", health.unready());
    paused(async {
        let task = watch(Vec::new(), runs, &health);
        tokio::time::sleep(Duration::from_secs(120)).await;
        drop(task);
    });
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "a refused sink's check is not run again"
    );
    assert_eq!(
        failures.run_failure().get(),
        Some(FatalError::new(
            "sink",
            "sink `a`: sink error (Fatal): scripted check"
        ))
    );
    assert!(failures.refusal("a").get().is_some());
    assert_eq!(health.unready(), ["sink `a` refused by its check"]);
    assert_eq!(failing(), 0.0, "a refusal does not set the gauge");
}

/// A `Fatal` answer after a round that could not tell leaves the gauge at
/// `1`: the gauge reports the last round that could not tell, and the
/// condition carries the refusal.
#[test]
fn a_fatal_check_after_a_failing_round_leaves_its_gauge() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check(
        "a",
        vec![Some(ErrorClass::Retryable), Some(ErrorClass::Fatal)],
        &calls,
    );
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    paused(async {
        let task = watch(Vec::new(), runs, &health);
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(task);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(health.unready(), ["sink `a` refused by its check"]);
    assert_eq!(failing(), 1.0);
}

/// A check that cannot tell, `Retryable` or `RecordLevel`, leaves readiness
/// alone, refuses nothing and sets its gauge until a round passes. Rounds run
/// every 5 s while it fails. It warns on the first failing round only, and
/// says when it passes again.
#[test]
fn a_check_that_cannot_tell_leaves_readiness_and_sets_its_gauge() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check(
        "a",
        vec![Some(ErrorClass::Retryable), Some(ErrorClass::RecordLevel)],
        &calls,
    );
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    assert!(
        health.unready().is_empty(),
        "ready before a round: {:?}",
        health.unready()
    );
    assert_eq!(failing(), 0.0, "not failing before a round");
    let logs = LogCapture::new();
    let count = |needle: &str| {
        logs.lines()
            .iter()
            .filter(|line| line.contains(needle))
            .count()
    };
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(Vec::new(), runs, &health);
            // Rounds at 0 s and 5 s fail; the round at 10 s passes.
            for round in 1..=2 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert_eq!(calls.load(Ordering::SeqCst), round);
                assert!(
                    health.unready().is_empty(),
                    "round {round}: {:?}",
                    health.unready()
                );
                assert_eq!(failing(), 1.0, "round {round}");
                assert_eq!(failures.run_failure().get(), None, "round {round}");
                assert!(failures.refusal("a").get().is_none(), "round {round}");
                assert_eq!(count("could not tell"), 1, "round {round}");
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            assert_eq!(failing(), 0.0);
            assert_eq!(count("passes again"), 1);
            // Passing, the next round waits 30 s.
            tokio::time::sleep(Duration::from_secs(28)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            drop(task);
        })
    });
}

/// A check that stops answering is cut off after 30 s and counts as unable
/// to tell, setting its gauge, so the probe and the other checks keep running
/// and readiness stays as the probe leaves it.
#[test]
fn a_check_that_never_answers_sets_its_gauge_and_not_the_probe() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let probes = Arc::new(AtomicUsize::new(0));
    let probe: super::SinkProbeFn = {
        let probes = Arc::clone(&probes);
        Box::new(move |_| {
            probes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let hanging: super::SinkCheckFn = {
        let calls = Arc::clone(&calls);
        Box::new(move || {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if !first {
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        })
    };
    let (metrics, failing) = check_gauge("a");
    let runs = vec![super::runtime::SinkCheckRun::new(
        SinkCheck {
            sink: "a".into(),
            check: hanging,
            metrics,
        },
        &health,
        &failures,
    )];
    paused(async {
        let task = watch(vec![("b".into(), probe)], runs, &health);
        // Rounds start at 0 s and 30 s; the second check is cut off at 60 s,
        // and rounds then start at 65 s and 100 s.
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        // The second check is still waited on just before its cut-off, and
        // counts as unable to tell just after it.
        tokio::time::sleep(Duration::from_secs(28)).await;
        assert_eq!(probes.load(Ordering::SeqCst), 2);
        assert_eq!(failing(), 0.0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(failing(), 1.0);
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(probes.load(Ordering::SeqCst), 4);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
    assert_eq!(
        failures.run_failure().get(),
        None,
        "a check that never answers refuses nothing"
    );
}

/// A sink's probe that never answers is cut off after 30 s and fails the
/// probe, naming the sink, so the checks after it still run every round.
#[test]
fn a_probe_that_never_answers_fails_and_the_checks_still_run() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let silent: super::SinkProbeFn = Box::new(|_| Box::pin(std::future::pending()));
    let calls = Arc::new(AtomicUsize::new(0));
    let runs = vec![super::runtime::SinkCheckRun::new(
        scripted_check("a", Vec::new(), &calls).0,
        &health,
        &failures,
    )];
    let logs = LogCapture::new();
    let count = || {
        logs.lines()
            .iter()
            .filter(|line| line.contains("sink `b` probe did not answer within 30s"))
            .count()
    };
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), silent)], runs, &health);
            // Probes end at 30 s and 65 s, each followed by the check.
            tokio::time::sleep(Duration::from_secs(29)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(health.unready(), ["awaiting sink connection"]);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(health.unready(), ["awaiting sink connection"]);
            assert_eq!(count(), 1);
            tokio::time::sleep(Duration::from_secs(35)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(count(), 2);
            drop(task);
        })
    });
}

/// Replicas `usize` of one shard: each from `silent_from` on never answers,
/// `failing` fails at once, and the rest answer at once.
#[derive(Clone)]
struct ReplicaWriter {
    silent_from: usize,
    failing: Option<usize>,
    asked: Arc<AtomicUsize>,
}

impl ReplicaWriter {
    fn new(silent_from: usize, failing: Option<usize>) -> Self {
        ReplicaWriter {
            silent_from,
            failing,
            asked: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// An `endpoint_probe` of one shard of `replicas`, labelled `b-0-<n>`.
    fn probe(&self, replicas: usize) -> super::SinkProbeFn {
        let endpoints = Arc::new(vec![(0..replicas).collect::<Vec<usize>>()]);
        let labels = crate::sink::default_replica_labels("b", &endpoints);
        crate::sink::endpoint_probe(self.clone(), endpoints, labels)
    }
}

impl crate::sink::ShardWriter for ReplicaWriter {
    type Endpoint = usize;
    async fn write_batch(&self, _: &usize, _: &crate::sink::SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }
    async fn probe(&self, replica: &usize) -> Result<(), SinkError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if self.failing == Some(*replica) {
            return Err(SinkError::retryable("refused"));
        }
        if *replica >= self.silent_from {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

/// Watch `probes`, each a sink of one idle shard with no pool behind it, and
/// run `checks` with them.
fn watch(
    probes: Vec<(String, super::SinkProbeFn)>,
    checks: Vec<super::runtime::SinkCheckRun>,
    health: &Arc<crate::admin::HealthState>,
) -> Watched {
    let wake = crate::sink::ReadinessWake::default();
    let sinks = probes
        .into_iter()
        .map(|(sink, probe)| crate::sink::SinkReadiness {
            probe: Some(measured(&sink, 1, probe)),
            sink,
            shards: vec![crate::sink::ShardReadiness::detached(1, true, &wake)],
        })
        .collect();
    watch_readiness(crate::sink::Readiness { sinks, wake }, checks, health)
}

/// One sink of `shards` idle shards with no pool behind them, probed by
/// `probe`.
fn probed(sink: &str, probe: super::SinkProbeFn, shards: usize) -> crate::sink::Readiness {
    let wake = crate::sink::ReadinessWake::default();
    crate::sink::Readiness {
        sinks: vec![crate::sink::SinkReadiness {
            sink: sink.into(),
            probe: Some(measured(sink, shards, probe)),
            shards: (0..shards)
                .map(|_| crate::sink::ShardReadiness::detached(1, true, &wake))
                .collect(),
        }],
        wake,
    }
}

/// The lines in `logs` that contain every one of `needles`.
fn count_lines(logs: &LogCapture, needles: &[&str]) -> usize {
    logs.lines()
        .iter()
        .filter(|line| needles.iter().all(|needle| line.contains(needle)))
        .count()
}

const REPLICA_FAILED: &str = "sink replica failed its readiness probe";

/// A replica that never answers holds no readiness while another replica of
/// its shard answers. The warning names the sink, the shard and the replica
/// once it reaches `REPLICA_PROBE_TIMEOUT`, and is not repeated while the
/// replica stays silent.
#[test]
fn the_probe_warning_names_a_silent_replica() {
    let health = unprobed_health();
    let probe = ReplicaWriter::new(1, None).probe(2);
    let logs = LogCapture::new();
    let named = || {
        count_lines(
            &logs,
            &[REPLICA_FAILED, "sink=b", "shard=0", "replica=b-0-1"],
        )
    };
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            tokio::time::sleep(crate::sink::REPLICA_PROBE_TIMEOUT - Duration::from_millis(2)).await;
            assert_eq!(named(), 0);
            tokio::time::sleep(Duration::from_millis(2)).await;
            assert_eq!(named(), 1, "{:?}", logs.lines());
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            // The next round, 30 s after this one, finds it silent again.
            tokio::time::sleep(Duration::from_secs(45)).await;
            assert_eq!(named(), 1, "{:?}", logs.lines());
            assert_eq!(count_lines(&logs, &["sink probe failed"]), 0);
            drop(task);
        })
    });
}

/// A round that covered every shard keeps the sink ready when its bound cuts
/// it off with replicas still unanswered, and says so once.
#[test]
fn a_covered_round_cut_off_at_its_bound_stays_ready() {
    let health = unprobed_health();
    let probe = ReplicaWriter::new(1, None).probe(201);
    let logs = LogCapture::new();
    let cut_off = || count_lines(&logs, &["before every replica answered", "sink=b"]);
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            tokio::time::sleep(crate::sink::CHECK_TIMEOUT).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            assert_eq!(cut_off(), 1, "{:?}", logs.lines());
            // The next round starts 30 s later and is cut off again.
            tokio::time::sleep(Duration::from_secs(61)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            assert_eq!(cut_off(), 1, "{:?}", logs.lines());
            drop(task);
        })
    });
}

/// A round that ends `Err` uncovers each shard it left undecided, and a shard
/// it covered stays covered.
#[test]
fn an_error_uncovers_only_the_shards_a_round_left_undecided() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        tokio::time::sleep(Duration::from_millis(5)).await;
        Err(SinkError::retryable("lost"))
    });
    let readiness = probed("b", probe, 2);
    let shards = readiness.sinks[0].shards.clone();
    paused(async {
        let task = watch_readiness(readiness, Vec::new(), &health);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(shards[0].ready());
        assert!(!shards[1].ready(), "undecided");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(shards[0].ready(), "covered before the error");
        assert!(!shards[1].ready());
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// The sinks' rounds run at once, and the sinks read ready once every one
/// has covered, before any round ends.
#[test]
fn the_sinks_are_ready_once_every_sink_is_covered() {
    let health = unprobed_health();
    let covered_after = |millis: u64| {
        probe_by_round(move |_, round| async move {
            tokio::time::sleep(Duration::from_millis(millis)).await;
            round.covered(0);
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        })
    };
    let probes = vec![
        ("a".to_owned(), covered_after(1)),
        ("b".to_owned(), covered_after(5)),
    ];
    paused(async {
        let task = watch(probes, Vec::new(), &health);
        tokio::time::sleep(Duration::from_millis(4)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
}

/// A sink that loses a shard mid-round reads not ready at once, before its
/// round ends.
#[test]
fn a_lost_shard_clears_readiness_at_once() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        if n == 1 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
        round.uncovered(0);
        tokio::time::sleep(Duration::from_secs(10)).await;
        Err(SinkError::retryable("shard 0 has no replica that answers"))
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        // The second round starts at 30 s.
        tokio::time::sleep(Duration::from_secs(30) + Duration::from_millis(2)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// A round that ends ready keeps the 30 s recheck while one replica fails.
#[test]
fn a_ready_round_with_a_failing_replica_rechecks_in_30_seconds() {
    let health = unprobed_health();
    let replicas = ReplicaWriter::new(usize::MAX, Some(1));
    let probe = replicas.probe(2);
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        assert_eq!(replicas.asked.load(Ordering::SeqCst), 2, "one round");
        tokio::time::sleep(Duration::from_secs(25)).await;
        assert_eq!(replicas.asked.load(Ordering::SeqCst), 4, "two rounds");
        drop(task);
    });
}

/// A replica warns when it starts failing, not each round it fails, and says
/// when it answers again.
#[test]
fn a_failing_replica_logs_on_change() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        if n < 3 {
            round.failed(0, "b-0-1", &SinkError::retryable("refused"));
        } else {
            round.answered(0, "b-0-1");
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // Rounds at 0, 30 and 60 s.
            tokio::time::sleep(Duration::from_secs(61)).await;
            drop(task);
        })
    });
    assert_eq!(
        count_lines(&logs, &[REPLICA_FAILED, "replica=b-0-1", "refused"]),
        1
    );
    assert_eq!(
        count_lines(
            &logs,
            &["answers its readiness probe again", "replica=b-0-1"]
        ),
        1
    );
}

/// A replica a round does not reach keeps the state it had, so it warns
/// once while it fails across rounds that skip it, and says when it answers
/// again.
#[test]
fn a_replica_a_round_does_not_reach_keeps_its_state() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        match n {
            1 | 3 => round.failed(0, "b-0-1", &SinkError::retryable("refused")),
            4 => round.answered(0, "b-0-1"),
            _ => {}
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // Rounds at 0, 30, 60 and 90 s.
            tokio::time::sleep(Duration::from_secs(91)).await;
            drop(task);
        })
    });
    assert_eq!(count_lines(&logs, &[REPLICA_FAILED, "replica=b-0-1"]), 1);
    assert_eq!(
        count_lines(
            &logs,
            &["answers its readiness probe again", "replica=b-0-1"]
        ),
        1
    );
}

/// The probe gauge reads 1 for the replica that fails and 0 for its peer,
/// keeps that through a round that does not reach the replica, and reads 0
/// once it answers. A label the sink does not have moves nothing.
#[test]
fn the_probe_gauge_follows_each_replicas_answer() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        round.answered(0, "b-0-0");
        round.failed(0, "stranger", &SinkError::retryable("refused"));
        match n {
            1 => round.failed(0, "b-0-1", &SinkError::retryable("refused")),
            3 => round.answered(0, "b-0-1"),
            _ => {}
        }
        Ok(())
    });
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        assert_eq!(failing("b-0-1"), 0.0, "before the first round");
        // Rounds at 0, 30 and 60 s.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!((failing("b-0-0"), failing("b-0-1")), (0.0, 1.0));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(failing("b-0-1"), 1.0, "not reached this round");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(failing("b-0-1"), 0.0, "answered");
        drop(task);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// Replicas that answer for every shard, one per shard in the same zone,
/// stop answering at once, more of them than a round gets past. The sink
/// reads not ready for at most one round, and each silent replica warns once.
#[test]
fn a_zone_of_answering_replicas_going_silent_costs_one_round() {
    const SHARDS: usize = 1000;
    #[derive(Clone)]
    struct ZoneWriter {
        down: Arc<AtomicBool>,
    }
    impl crate::sink::ShardWriter for ZoneWriter {
        type Endpoint = (usize, usize);
        async fn write_batch(
            &self,
            _: &(usize, usize),
            _: &crate::sink::SealedBatch,
        ) -> Result<(), SinkError> {
            Ok(())
        }
        async fn probe(&self, at: &(usize, usize)) -> Result<(), SinkError> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if at.1 == 0 && self.down.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    let health = unprobed_health();
    let down = Arc::new(AtomicBool::new(false));
    let endpoints: Arc<Vec<Vec<(usize, usize)>>> = Arc::new(
        (0..SHARDS)
            .map(|shard| (0..3).map(|replica| (shard, replica)).collect())
            .collect(),
    );
    let labels = crate::sink::default_replica_labels("b", &endpoints);
    let writer = ZoneWriter {
        down: Arc::clone(&down),
    };
    let probe = crate::sink::endpoint_probe(writer, endpoints, labels);
    let logs = LogCapture::new();
    let mut not_ready_secs = 0;
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch_readiness(probed("b", probe, SHARDS), Vec::new(), &health);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            down.store(true, Ordering::SeqCst);
            for _ in 0..600 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if !health.unready().is_empty() {
                    not_ready_secs += 1;
                }
            }
            drop(task);
        })
    });
    // One round cut off with no shard covered, then the 5 s recheck.
    assert!(not_ready_secs <= 5, "{not_ready_secs} s not ready");
    let warned: Vec<String> = logs
        .lines()
        .iter()
        .filter(|line| line.contains(REPLICA_FAILED))
        .filter_map(|line| line.split_whitespace().find(|f| f.starts_with("replica=")))
        .map(str::to_owned)
        .collect();
    let distinct: std::collections::BTreeSet<&String> = warned.iter().collect();
    assert!(
        warned.len() > 3 * crate::sink::REPLICAS_AT_ONCE.get(),
        "{}",
        warned.len()
    );
    assert_eq!(warned.len(), distinct.len(), "a replica warned twice");
}

/// A round that is cut off after one that heard every replica warns, once.
#[test]
fn a_cut_off_after_a_full_round_warns() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        round.covered(0);
        if n > 1 {
            std::future::pending::<()>().await;
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // The second round starts at 30 s and is cut off at 60 s.
            tokio::time::sleep(Duration::from_secs(61)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            drop(task);
        })
    });
    assert_eq!(count_lines(&logs, &["before every replica answered"]), 1);
}

/// A round starts undecided, so a sink that was not ready reads ready again
/// once a later round covers.
#[test]
fn a_round_after_a_failed_one_starts_undecided() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, _| async move {
        if n == 1 {
            Err(SinkError::retryable("down"))
        } else {
            Ok(())
        }
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        // The second round starts 5 s after a failed one.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
}

/// A round that lost a shard stays uncovered when it later reports covered
/// and ends `Ok`.
#[test]
fn an_uncovered_round_stays_uncovered() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.uncovered(0);
        round.covered(0);
        Ok(())
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// A probe that panics after its round covered leaves the sinks not
/// connected, so `/readyz` does not keep the covered answer.
#[test]
fn a_probe_that_panics_after_covering_is_not_ready() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        tokio::time::sleep(Duration::from_millis(5)).await;
        panic!("scripted panic");
    });
    let joined = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut probing = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.ready(), "covered at once");
            let joined = tokio::time::timeout(Duration::from_secs(120), &mut probing.probe)
                .await
                .expect("the probe loop ends within the deadline");
            // The readiness task runs on the wake the panic leaves.
            tokio::time::sleep(Duration::from_millis(1)).await;
            joined
        });
    assert!(joined.unwrap_err().is_panic());
    assert!(!health.ready(), "readiness kept the covered answer");
}

/// Each check runs every round, whatever the probe answered and whether
/// another sink's check panicked.
#[test]
fn every_check_runs_past_a_failed_probe_and_a_panicking_check() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let probe: super::SinkProbeFn =
        Box::new(|_| Box::pin(async { Err(SinkError::retryable("replica down")) }));
    let panicking: super::SinkCheckFn = Box::new(|| Box::pin(async { panic!("scripted panic") }));
    let calls = Arc::new(AtomicUsize::new(0));
    let (metrics, failing) = check_gauge("a");
    let runs = vec![
        super::runtime::SinkCheckRun::new(
            SinkCheck {
                sink: "a".into(),
                check: panicking,
                metrics,
            },
            &health,
            &failures,
        ),
        super::runtime::SinkCheckRun::new(
            scripted_check("b", Vec::new(), &calls).0,
            &health,
            &failures,
        ),
    ];
    paused(async {
        let task = watch(vec![("p".into(), probe)], runs, &health);
        // A failing probe holds the 5 s cadence: rounds at 0, 5 and 10 s.
        tokio::time::sleep(Duration::from_secs(11)).await;
        assert!(
            !task.probe.is_finished(),
            "the probe task outlives a panicking check"
        );
        drop(task);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(health.unready(), ["awaiting sink connection"]);
    assert_eq!(failing(), 1.0, "a panic could not tell");
    assert_eq!(failures.run_failure().get(), None, "a panic is no answer");
}

/// Pins that a sink probe panicking after a successful probe turns readiness
/// off, so `/readyz` does not keep the last answer once nothing updates it.
#[test]
fn a_panicking_probe_does_not_leave_readiness_stale() {
    let health = crate::admin::HealthState::new(0, crate::admin::HealthThresholds::default());
    health.set_assignment_received(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let probe: super::SinkProbeFn = {
        let calls = Arc::clone(&calls);
        Box::new(move |_| {
            assert_eq!(calls.fetch_add(1, Ordering::SeqCst), 0, "the probe panics");
            Box::pin(async { Ok(()) })
        })
    };
    let joined = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut probing = watch(vec![("p".into(), probe)], Vec::new(), &health);
            // Time is paused, so the 30 s recheck passes at once.
            let joined = tokio::time::timeout(Duration::from_secs(120), &mut probing.probe)
                .await
                .expect("the probe loop ends within the deadline");
            // The readiness task runs on the wake the panic leaves.
            tokio::time::sleep(Duration::from_millis(1)).await;
            joined
        });
    assert!(joined.unwrap_err().is_panic());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(!health.ready(), "readiness kept the last probe's answer");
}
