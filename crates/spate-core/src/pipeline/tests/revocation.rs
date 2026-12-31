use super::*;

/// Revocation stops the lane's consumption and commits every consumed offset
/// from the revocation drain. Regression for #664.
#[test]
fn revocation_drains_flushes_and_commits_in_order() {
    let mut config = test_config(1);
    // No commit tick fires during the test, so only the revocation drain can
    // commit.
    config.checkpoint.interval = Duration::from_secs(3600);
    let h = start_prepared(
        config,
        test_options(),
        |log| log.log_lane_drops = true,
        |runtime, _| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "first batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) >= 10
    });
    assert!(
        h.shared.lock().unwrap().committed.is_empty(),
        "nothing may commit before the revocation drain"
    );
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "revocation processed", || {
        let log = h.shared.lock().unwrap();
        log.log.iter().any(|e| e == "revoke-delivered") && log.flush_commits_calls >= 1
    });
    let consumed_at_revoke = h.chain.consumed.load(Ordering::Relaxed);
    wait_until(HANG, "the revoked lane dropped", || {
        let log = h.shared.lock().unwrap();
        let revoke_at = log.log.iter().position(|e| e == "revoke-delivered");
        revoke_at.is_some_and(|at| log.log[at..].iter().any(|e| e == "lane-dropped"))
    });
    assert_eq!(
        h.chain.consumed.load(Ordering::Relaxed),
        consumed_at_revoke,
        "no consumption after lanes were revoked"
    );
    {
        let log = h.shared.lock().unwrap();
        let revoke_at = log
            .log
            .iter()
            .position(|e| e == "revoke-delivered")
            .unwrap();
        let flush_after = log.log[revoke_at..].iter().position(|e| e == "flush");
        let commit_after = log.log[revoke_at..].iter().position(|e| e == "commit");
        assert!(
            flush_after.is_some(),
            "chain must flush during revocation drain"
        );
        assert!(
            commit_after.is_some(),
            "revocation must commit acknowledged offsets"
        );
        // This chain acks on consume, so flush-before-commit ordering is
        // pinned by `revocation_flushes_parked_acks_before_committing`.
        assert_eq!(
            log.committed.get(&PartitionId(0)),
            Some(&(consumed_at_revoke as i64))
        );
    }
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// Revocation must flush the chain *before* committing. The drain turns
/// parked acknowledgments into committable watermarks. The chain here
/// parks every batch's ack until it is flushed, as a real terminal's partial
/// chunk buffer does, and both periodic flush paths are out of reach (an
/// hour's commit interval and idle flush), so the only thing that
/// can resolve the acks before the revocation commit is the `StopLanes`
/// drain itself. Deleting `flush_until` from the `StopLanes` arm fails this
/// test; `revocation_drains_flushes_and_commits_in_order` cannot see that.
#[test]
fn revocation_flushes_parked_acks_before_committing() {
    let mut config = test_config(1);
    config.checkpoint.interval = Duration::from_secs(3600);
    let options = RuntimeOptions {
        idle_flush: Duration::from_secs(3600),
        ..test_options()
    };
    let held = Arc::new(Mutex::new(Vec::new()));
    let h = start_with_options(config, options, move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcksUntilFlush {
            held: Arc::clone(&held),
        },
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "batches consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) >= 20
    });
    assert!(
        h.shared.lock().unwrap().committed.is_empty(),
        "acks are parked and no commit tick is due; nothing may commit \
         before the revocation drain"
    );
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    // StopLanes → flush_until resolves the parked acks; the commit that
    // follows inside `revoke_lanes` must then cover everything consumed.
    wait_until(HANG, "revocation committed the drained acks", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&20)
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A failed flush during a revocation counts as a flush error and leaves the
/// commit count and the exit report alone.
#[test]
fn a_failed_revocation_flush_counts_one_flush_error() {
    let name = "revocation-flush";
    let (h, handle) = start_measured(name);
    two_committed_partitions(&h);
    let flushes = {
        let mut shared = h.shared.lock().unwrap();
        shared.fail_flushes = true;
        shared.flush_commits_calls
    };
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "the revocation's flush", || {
        h.shared.lock().unwrap().flush_commits_calls > flushes
    });
    h.shared.lock().unwrap().fail_flushes = false;
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert!(report.final_commit_error.is_none(), "{report:?}");

    let rendered = handle.render();
    assert_eq!(flushes, 0, "nothing flushes before a revocation");
    assert_eq!(flushes_counter(&rendered, name, "error"), Some(1.0));
    assert_eq!(flushes_counter(&rendered, name, "ok"), Some(1.0));
    assert_eq!(commits_counter(&rendered, name, "error"), Some(0.0));
}

/// `spate_source_rebalances_total` counts one `assign` per `LanesAssigned`,
/// an empty one included, and one `revoke` per `LanesRevoked`, whatever
/// their lane counts. Added and retired lanes, and the runtime's own drain
/// of an assignment over live lanes, count nothing.
#[test]
fn rebalances_count_assigned_and_revoked_events() {
    let mut cfg = test_config(1);
    cfg.pipeline.name = spate_test::unique_name("rebalances");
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
    let pipeline = [("pipeline", pipeline_name.as_str())];

    {
        let mut script = h.script.lock().unwrap();
        script.push_back(Script::Assign(Vec::new()));
        script.push_back(Script::Assign(vec![
            lane(0, 0, std::slice::from_ref(&(0..10))),
            lane(1, 1, std::slice::from_ref(&(0..10))),
        ]));
        script.push_back(Script::Add(vec![lane(2, 2, std::slice::from_ref(&(0..5)))]));
    }
    wait_until(HANG, "the added partition commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(2)) == Some(&5)
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(2)]));
    {
        let mut script = h.script.lock().unwrap();
        script.push_back(Script::Revoke(vec![LaneId(0), LaneId(1)]));
        script.push_back(Script::Assign(
            (0..4).map(|p| lane(3 + p, p, &[])).collect(),
        ));
        // Over the four live lanes, which the runtime drains itself.
        script.push_back(Script::Assign(vec![lane(7, 0, &[])]));
    }
    // The gauge reads 1 only after the last assignment, and the controller
    // counts each event before it sets the gauge.
    wait_until(HANG, "the last assignment is live", || {
        spate_test::metric_value(&handle.render(), names::SOURCE_ACTIVE_LANES, &pipeline)
            == Some(1.0)
    });
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();

    let rendered = handle.render();
    let count = |event: &str| {
        spate_test::metric_value(
            &rendered,
            names::SOURCE_REBALANCES_TOTAL,
            &[("pipeline", pipeline_name.as_str()), ("event", event)],
        )
    };
    assert_eq!(
        (count("assign"), count("revoke")),
        (Some(4.0), Some(1.0)),
        "{rendered}"
    );
}

/// A revocation whose flush stays blocked is waited on until its drain
/// deadline on the stop clock, then completes with the run still running,
/// and the driver abandons the flush there so the run can stop.
#[test]
fn a_blocked_revocation_flush_ends_at_its_deadline_on_the_stop_clock() {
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
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revocation flush running", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "revoke-delivered")
            && flush_calls(&h) >= 3
    });

    clock.advance(drain - Duration::from_millis(1));
    let flushed = flush_calls(&h);
    wait_until(HANG, "the flush still retrying", || {
        flush_calls(&h) >= flushed + 3
    });
    assert!(!committed_after_revoke(&h), "the revocation ended early");

    clock.advance(Duration::from_millis(1));
    wait_until(HANG, "the revocation completes", || {
        committed_after_revoke(&h)
    });
    assert!(
        !h.join.is_finished(),
        "a lapsed revocation must not end the run"
    );
    h.shutdown.trigger();
    // The stop's flush blocks too, until its own deadline on the same clock.
    wait_until(HANG, "run() to return", || {
        clock.advance(drain);
        h.join.is_finished()
    });
}

/// A revocation whose driver never arrives counts one timeout.
#[test]
fn a_revocation_past_its_deadline_counts_a_timeout() {
    let name = "revocation-timeout";
    let clock = crate::clock::TestClock::frozen();
    let (h, handle) = start_revoking(name, &clock, blocked_chain);
    revoke_a_blocked_lane(&h);
    wait_for_revocation_wait(&h);
    clock.advance(REVOKE_DRAIN);
    wait_until(HANG, "the revocation's flush", || {
        h.shared.lock().unwrap().flush_commits_calls > 0
    });
    assert_eq!(timeouts_at_exit(h, &handle, name), Some(1.0));
}

/// A revocation whose driver arrives when the clock is already at the deadline
/// counts one timeout, as one that gave up its flush there does.
#[test]
fn a_revocation_that_arrives_at_its_deadline_counts_a_timeout() {
    let name = "revocation-at-deadline";
    let clock = crate::clock::TestClock::frozen();
    let advanced = Arc::new(AtomicBool::new(false));
    let hook_clock = Arc::clone(&clock);
    let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        // The revocation's flush alone.
        if !advanced.swap(true, Ordering::Relaxed) {
            hook_clock.advance(REVOKE_DRAIN);
        }
    });
    let (h, handle) = start_revoking(name, &clock, move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::OnFlush(Arc::clone(&hook)),
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    revoke_and_wait(&h, vec![LaneId(0)]);
    assert_eq!(timeouts_at_exit(h, &handle, name), Some(1.0));
}

/// A revocation that starts during a stop's reading has the stop reserve as
/// its deadline, and counts a timeout there.
#[test]
fn a_revocation_that_ends_at_the_stop_reserve_counts_a_timeout() {
    let name = "revocation-at-reserve";
    let clock = crate::clock::TestClock::frozen();
    let (h, handle) = start_revoking(name, &clock, blocked_chain);
    h.shared.lock().unwrap().read_on_stop = true;
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    revoke_a_blocked_lane(&h);
    wait_for_revocation_wait(&h);
    clock.advance(REVOKE_DRAIN - crate::feed::STOP_RESERVE);
    assert_eq!(timeouts_at_exit(h, &handle, name), Some(1.0));
}

/// A revocation that drains before its deadline counts no timeout.
#[test]
fn a_revocation_that_drains_in_time_counts_no_timeout() {
    let name = "revocation-in-time";
    let clock = crate::clock::TestClock::frozen();
    let (h, handle) = start_revoking(name, &clock, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    revoke_and_wait(&h, vec![LaneId(0)]);
    assert_eq!(timeouts_at_exit(h, &handle, name), Some(0.0));
}

/// An assignment that replaces live lanes drains them first, and counts a
/// timeout when that drain reaches its deadline.
#[test]
fn an_assignment_over_a_blocked_lane_counts_a_timeout() {
    let name = "assignment-timeout";
    let clock = crate::clock::TestClock::frozen();
    let (h, handle) = start_revoking(name, &clock, blocked_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(1, 1, &[])]));
    wait_for_revocation_wait(&h);
    clock.advance(REVOKE_DRAIN);
    wait_until(HANG, "the drain's flush", || {
        h.shared.lock().unwrap().flush_commits_calls > 0
    });
    assert_eq!(timeouts_at_exit(h, &handle, name), Some(1.0));
}
