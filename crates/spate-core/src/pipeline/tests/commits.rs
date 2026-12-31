use super::*;

/// The controller broadcasts `FlushNow` on every commit tick, so a partial
/// terminal buffer can never hold acknowledgments (and with them the
/// partition watermark) longer than the checkpoint interval just because
/// polls keep returning data. The idle flush is pushed out of reach (an hour
/// against a 20ms commit interval), so every flush observed here can only
/// have come from the tick broadcast.
#[test]
fn commit_tick_flushes_chains_without_an_idle_lull() {
    let options = RuntimeOptions {
        idle_flush: Duration::from_secs(3600),
        ..test_options()
    };
    let h = start_with_options(test_config(1), options, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "batches consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) >= 20
    });
    let flushes_before = h.chain.flushes.load(Ordering::Relaxed);
    wait_until(HANG, "commit-tick flushes", || {
        h.chain.flushes.load(Ordering::Relaxed) >= flushes_before + 3
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

#[test]
fn happy_path_consumes_and_commits() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    wait_until(HANG, "watermark committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&30)
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 30)]);
    assert!(h.drained.load(Ordering::Relaxed), "sink drain must run");
    let log = h.shared.lock().unwrap();
    assert!(log.opened);
    assert!(log.flush_commits_calls >= 1, "shutdown must flush commits");
}

/// A tick commit that fails because the stop began during it leaves its
/// positions pending, and the final commit, run with the stop signal clear,
/// stores them.
#[test]
fn a_tick_commit_cut_by_the_stop_goes_out_in_the_final_commit() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    let shutdown = h.shutdown.clone();
    h.shared.lock().unwrap().in_commit = Some(Box::new(move || shutdown.trigger()));
    // One batch, so the first position committed is the last one.
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    let report = h.join.join().unwrap().unwrap();

    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
    let log = h.shared.lock().unwrap();
    assert_eq!(log.stopped_commits, vec![vec![(PartitionId(0), 10)]]);
    assert_eq!(
        log.log.iter().filter(|entry| *entry == "commit").count(),
        1,
        "{:?}",
        log.log
    );
    assert_eq!(log.committed.get(&PartitionId(0)), Some(&10));
}

/// The driver tells a lane each of its batches is finished, once per batch
/// and never after a poll that returned none.
#[test]
fn a_lane_is_told_when_each_batch_is_finished() {
    let h = ok_harness();
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_committed(&h, 0, 20);
    wait_until(HANG, "empty polls follow", || polls_of(&h, 0) >= 5);
    assert_eq!(h.shared.lock().unwrap().releases, [LaneId(0), LaneId(0)]);
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// A stored commit records an `ok` outcome and no `error` outcome.
#[test]
fn a_stored_commit_counts_an_ok_outcome() {
    let mut cfg = test_config(1);
    cfg.pipeline.name = "ok-commit-outcome".into();
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    wait_until(HANG, "all ten positions committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();

    let rendered = handle.render();
    assert!(
        commits_counter(&rendered, &pipeline_name, "ok").is_some_and(|n| n >= 1.0),
        "{rendered}"
    );
    assert!(
        commits_counter(&rendered, &pipeline_name, "error").is_none_or(|n| n == 0.0),
        "{rendered}"
    );
}

/// A commit-ready hint commits the named partitions ahead of the tick and
/// leaves the others to it.
#[test]
fn a_commit_ready_hint_commits_only_the_chased_partitions() {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    {
        let mut script = h.script.lock().unwrap();
        script.push_back(Script::CommitReady(vec![PartitionId(9)]));
        script.push_back(Script::CommitReady(vec![PartitionId(0)]));
    }
    wait_until(HANG, "the chased partition committed", || {
        h.shared
            .lock()
            .unwrap()
            .committed
            .contains_key(&PartitionId(0))
    });
    {
        let log = h.shared.lock().unwrap();
        assert!(
            !log.committed.contains_key(&PartitionId(1)),
            "{:?}",
            log.log
        );
        assert_eq!(
            log.log.iter().filter(|e| *e == "commit").count(),
            1,
            "{:?}",
            log.log
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A hinted partition whose ack resolves after its tightened window is
/// committed without waiting for the periodic tick, and the commit carries
/// only the hinted partition.
#[test]
fn a_hinted_partition_acked_after_its_window_commits_before_the_tick() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_chase_window(Duration::ZERO),
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held_c),
                release: Arc::clone(&release_c),
            },
            batches_seen: 0,
        },
    );
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "the hint delivered", || {
        h.shared.lock().unwrap().hinted_at.is_some()
    });
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "the hinted partition committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    {
        let log = h.shared.lock().unwrap();
        assert!(
            !log.committed.contains_key(&PartitionId(1)),
            "{:?}",
            log.committed
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A hinted partition inside its window is polled at the tightened cadence
/// while its acks are outstanding.
#[test]
fn a_hinted_partition_in_its_window_is_polled_at_the_tightened_cadence() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with_config(cfg, move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcks {
            held: Arc::clone(&held_c),
            release: Arc::clone(&release_c),
        },
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "a poll after the hint", || {
        let log = h.shared.lock().unwrap();
        log.hinted_at
            .is_some_and(|at| log.poll_timeouts.len() > at + 1)
    });
    {
        let log = h.shared.lock().unwrap();
        let at = log.hinted_at.unwrap();
        assert_eq!(
            log.poll_timeouts[at + 1],
            super::controller::FAST_COMMIT_POLL,
            "{:?}",
            &log.poll_timeouts[at..]
        );
    }
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "the hinted partition committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A post-window commit that fails retryably is not sent again on every pass:
/// with nothing new harvested, the next attempt waits for the periodic tick.
#[test]
fn a_failed_post_window_commit_is_not_retried_every_pass() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_chase_window(Duration::ZERO),
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held_c),
                release: Arc::clone(&release_c),
            },
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.shared.lock().unwrap().fail_commits = true;
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "the hint delivered", || {
        h.shared.lock().unwrap().hinted_at.is_some()
    });
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    let failed = |h: &Harness| {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .filter(|e| *e == "commit-failed")
            .count()
    };
    wait_until(HANG, "the first commit attempt", || failed(&h) >= 1);
    let polls = h.shared.lock().unwrap().poll_timeouts.len();
    wait_until(HANG, "forty more passes", || {
        h.shared.lock().unwrap().poll_timeouts.len() >= polls + 40
    });
    let attempts = failed(&h);
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
    assert_eq!(attempts, 1, "commit attempts over forty passes");
}

/// An ack of a post-window partition that resolves while the controller waits
/// on the source is committed on that same pass.
#[test]
fn a_post_window_ack_resolved_during_the_poll_commits_on_that_pass() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_chase_window(Duration::ZERO),
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held_c),
                release: Arc::clone(&release_c),
            },
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    release.store(true, Ordering::Relaxed);
    {
        let mut script = h.script.lock().unwrap();
        script.push_back(Script::CommitReady(vec![PartitionId(0)]));
        script.push_back(Script::ReleaseHeld(Arc::clone(&held)));
    }
    wait_until(HANG, "the hinted partition committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    {
        let log = h.shared.lock().unwrap();
        let released_at = log.released_at.unwrap();
        assert_eq!(
            log.commit_polls.first().copied(),
            Some(released_at + 1),
            "acks resolved in poll {released_at}; commits after polls {:?}",
            log.commit_polls
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A hinted partition whose lane retires inside its window stands down, so
/// the controller returns to the event poll timeout.
#[test]
fn a_retired_hinted_partition_leaves_the_tightened_cadence() {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "partition 0 committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(0)]));
    wait_until(HANG, "retirement delivered", || {
        logged(&h, "retire-delivered")
    });
    let after = h.shared.lock().unwrap().poll_timeouts.len();
    wait_until(HANG, "two polls after the retirement", || {
        h.shared.lock().unwrap().poll_timeouts.len() > after + 2
    });
    {
        let log = h.shared.lock().unwrap();
        assert!(
            !log.poll_timeouts[after..].contains(&super::controller::FAST_COMMIT_POLL),
            "{:?}",
            &log.poll_timeouts[after..]
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// An assignment that hands a hinted partition back inside its window ends
/// that partition's chase as well.
#[test]
fn a_new_assignment_inside_the_window_ends_the_chase() {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the first epoch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "partition 0 committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(10..20))),
        },
        LaneSpec {
            id: LaneId(2),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));
    wait_until(HANG, "the second epoch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(1)]));
    wait_until(HANG, "partition 1 committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(1)) == Some(&10)
    });
    {
        let log = h.shared.lock().unwrap();
        assert_eq!(
            log.committed.get(&PartitionId(0)),
            Some(&10),
            "{:?}",
            log.committed
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A hinted partition past its window leaves the tightened poll cadence while
/// its acks are still outstanding.
#[test]
fn a_chase_past_its_window_returns_to_the_event_poll_timeout() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_chase_window(Duration::ZERO),
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held_c),
                release: Arc::clone(&release_c),
            },
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "two polls after the hint", || {
        let log = h.shared.lock().unwrap();
        log.hinted_at
            .is_some_and(|at| log.poll_timeouts.len() > at + 2)
    });
    {
        let log = h.shared.lock().unwrap();
        let at = log.hinted_at.unwrap();
        assert!(
            !log.poll_timeouts[at + 1..].contains(&super::controller::FAST_COMMIT_POLL),
            "{:?}",
            &log.poll_timeouts[at..]
        );
    }
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "the hinted partition committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// An assignment that hands a hinted partition back in a new epoch ends that
/// partition's chase, so the new epoch's progress waits for its own hint or
/// the periodic tick.
#[test]
fn a_new_assignment_ends_the_chase_of_a_reused_partition() {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_chase_window(Duration::ZERO),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the first epoch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_until(HANG, "partition 0 committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(10..20))),
        },
        LaneSpec {
            id: LaneId(2),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));
    wait_until(HANG, "the second epoch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(1)]));
    wait_until(HANG, "partition 1 committed", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(1)) == Some(&10)
    });
    {
        let log = h.shared.lock().unwrap();
        assert_eq!(
            log.committed.get(&PartitionId(0)),
            Some(&10),
            "{:?}",
            log.committed
        );
    }
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// The commit tick fires once `checkpoint.interval` has passed on the
/// pipeline's clock, and not a millisecond before.
#[test]
fn the_commit_tick_fires_at_the_interval_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(600);
    let h = start_on_clock_with(cfg, no_idle_flush(), &clock, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let flushed = flush_calls(&h);

    clock.advance(Duration::from_secs(600) - Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(flush_calls(&h), flushed, "the tick fired early");
    assert!(h.shared.lock().unwrap().committed.is_empty());

    clock.advance(Duration::from_millis(1));
    wait_until(HANG, "the tick commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    wait_until(HANG, "the tick's FlushNow", || flush_calls(&h) > flushed);
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// Starts a runtime on `clock` that holds every ack for the whole run, so a
/// chase window closes with its acks outstanding.
fn start_holding_acks(
    cfg: PipelineConfig,
    clock: &Arc<crate::clock::TestClock>,
    customize: impl FnOnce(PipelineRuntime<FakeSource>) -> PipelineRuntime<FakeSource>,
) -> Harness {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    start_on_clock_with(
        cfg,
        no_idle_flush(),
        clock,
        customize,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held),
                release: Arc::clone(&release),
            },
            batches_seen: 0,
        },
    )
}

/// The timeout of the controller's latest poll.
fn last_poll(h: &Harness) -> Duration {
    *h.shared.lock().unwrap().poll_timeouts.last().unwrap()
}

/// Asserts that a hinted partition is polled at the tightened cadence until
/// `window` has passed on the pipeline's clock, and at the ordinary cadence
/// after.
fn assert_chase_closes_after(
    window: Duration,
    cfg: PipelineConfig,
    customize: impl FnOnce(PipelineRuntime<FakeSource>) -> PipelineRuntime<FakeSource>,
) {
    let clock = crate::clock::TestClock::frozen();
    let h = start_holding_acks(cfg, &clock, customize);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    hint(&h, PartitionId(0));

    clock.advance(window - Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(last_poll(&h), super::controller::FAST_COMMIT_POLL);

    clock.advance(Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(last_poll(&h), test_options().event_poll_timeout);

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A hinted partition is chased at the tightened cadence until its window
/// ends on the pipeline's clock, and at the ordinary cadence after.
#[test]
fn a_chase_window_closes_at_its_end_on_the_injected_clock() {
    let window = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    assert_chase_closes_after(window, cfg, |runtime| runtime.with_chase_window(window));
}

/// Pins the one commit interval `SourceEvent::CommitReady` promises a source.
#[test]
fn a_chase_window_lasts_one_commit_interval_by_default() {
    let interval = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = interval;
    assert_chase_closes_after(interval, cfg, |runtime| runtime);
}

/// Hinting a partition already being chased leaves the end of its window where
/// it was.
#[test]
fn a_repeated_hint_does_not_extend_a_chase() {
    let clock = crate::clock::TestClock::frozen();
    let window = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_holding_acks(cfg, &clock, |runtime| runtime.with_chase_window(window));
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    hint(&h, PartitionId(0));
    clock.advance(window - Duration::from_millis(1));
    hint(&h, PartitionId(0));

    clock.advance(Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(last_poll(&h), test_options().event_poll_timeout);

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A partition hinted during another's chase gets a whole window of its own.
#[test]
fn a_later_hint_gets_a_window_of_its_own() {
    let clock = crate::clock::TestClock::frozen();
    let window = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_holding_acks(cfg, &clock, |runtime| runtime.with_chase_window(window));
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));
    wait_until(HANG, "the batches consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    hint(&h, PartitionId(0));
    clock.advance(window - Duration::from_millis(1));
    hint(&h, PartitionId(1));

    clock.advance(window - Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(last_poll(&h), super::controller::FAST_COMMIT_POLL);

    clock.advance(Duration::from_millis(1));
    passes(&h, 3);
    assert_eq!(last_poll(&h), test_options().event_poll_timeout);

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A commit that failed past a partition's window is retried by the periodic
/// tick, and not before it.
#[test]
fn a_failed_post_window_commit_is_retried_on_the_tick() {
    let clock = crate::clock::TestClock::frozen();
    let interval = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = interval;
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        &clock,
        |runtime| runtime.with_chase_window(Duration::ZERO),
        ok_chain,
    );
    h.shared.lock().unwrap().fail_commits = true;
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    hint(&h, PartitionId(0));
    wait_until(HANG, "a failed commit", || logged(&h, "commit-failed"));

    h.shared.lock().unwrap().fail_commits = false;
    passes(&h, 3);
    assert!(h.shared.lock().unwrap().committed.is_empty());

    clock.advance(interval);
    wait_until(HANG, "the tick retries", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// Past its window, a partition whose commit failed is not committed again
/// while another partition is chased inside its window, and the tick retries it.
/// Regression for #1595.
#[test]
fn a_failed_post_window_commit_waits_while_another_partition_is_chased() {
    let clock = crate::clock::TestClock::frozen();
    let window = Duration::from_secs(600);
    let interval = Duration::from_secs(3600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = interval;
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        &clock,
        |runtime| runtime.with_chase_window(window),
        ok_chain,
    );
    h.shared.lock().unwrap().fail_commits = true;
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(&[]),
        },
    ]));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    hint(&h, PartitionId(0));
    clock.advance(window);
    wait_until(HANG, "a failed commit", || logged(&h, "commit-failed"));
    passes(&h, 3);
    let failed = |h: &Harness| {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .filter(|e| *e == "commit-failed")
            .count()
    };
    let before = failed(&h);

    hint(&h, PartitionId(1));
    passes(&h, 40);
    assert_eq!(
        failed(&h) - before,
        0,
        "commit attempts over forty passes with no advance"
    );

    h.shared.lock().unwrap().fail_commits = false;
    clock.advance(interval - window);
    wait_until(HANG, "the tick retries", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// Past its window, a partition whose commit failed is committed ahead of the
/// tick when its position advances while another partition is chased inside its
/// window.
#[test]
fn a_post_window_advance_commits_while_another_partition_is_chased() {
    let clock = crate::clock::TestClock::frozen();
    let window = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        &clock,
        |runtime| runtime.with_chase_window(window),
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held_c),
                release: Arc::clone(&release),
            },
            batches_seen: 0,
        },
    );
    h.shared.lock().unwrap().fail_commits = true;
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..10, 10..20]),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(&[]),
        },
    ]));
    wait_until(HANG, "the batches held", || held.lock().unwrap().len() == 2);
    hint(&h, PartitionId(0));
    clock.advance(window);
    passes(&h, 3);
    hint(&h, PartitionId(1));

    held.lock().unwrap().remove(0);
    wait_until(HANG, "a failed commit", || logged(&h, "commit-failed"));

    h.shared.lock().unwrap().fail_commits = false;
    held.lock().unwrap().clear();
    wait_until(HANG, "the advance commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&20)
    });

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// After the pass handling a revocation, a position the revoked partition failed
/// to commit waits for the tick while another partition's chase commits.
#[test]
fn a_revoked_partitions_failed_commit_waits_while_another_is_chased() {
    let clock = crate::clock::TestClock::frozen();
    let window = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        &clock,
        |runtime| runtime.with_chase_window(window),
        ok_chain,
    );
    h.shared.lock().unwrap().fail_commits = true;
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..5))),
        },
    ]));
    wait_until(HANG, "the batches consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 15
    });
    hint(&h, PartitionId(0));
    clock.advance(window);
    passes(&h, 3);
    hint(&h, PartitionId(1));
    wait_until(HANG, "a failed commit", || logged(&h, "commit-failed"));

    let flushed = h.shared.lock().unwrap().flush_commits_calls;
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revocation", || {
        h.shared.lock().unwrap().flush_commits_calls > flushed
    });
    // The pass handling the revocation finishes before the next poll, and it is
    // the last that may send the revoked position.
    passes(&h, 2);
    h.shared.lock().unwrap().fail_commits = false;

    wait_until(HANG, "the chase commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(1)) == Some(&5)
    });
    assert!(
        !h.shared
            .lock()
            .unwrap()
            .committed
            .contains_key(&PartitionId(0)),
        "a revoked partition's failed position was sent again"
    );

    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}
