use super::*;

/// A partition whose only lane retires leaves `final_watermarks`, so the
/// report lists only what the source still holds.
#[test]
fn a_retired_partition_leaves_the_final_watermarks() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    two_committed_partitions(&h);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(1)]));
    wait_until(HANG, "retirement delivered", || {
        logged(&h, "retire-delivered")
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// A partition whose only lane is revoked leaves `final_watermarks`.
#[test]
fn a_revoked_partition_leaves_the_final_watermarks() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    two_committed_partitions(&h);
    let flushes = h.shared.lock().unwrap().flush_commits_calls;
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "revocation processed", || {
        logged(&h, "revoke-delivered") && h.shared.lock().unwrap().flush_commits_calls > flushes
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// Lane 0 on partition 0 with one committed batch, and lane 1 on the same
/// partition with no input, so it holds the partition and issues nothing.
fn two_lanes_on_one_committed_partition(h: &Harness) {
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(0),
            batches: Vec::new(),
        },
    ]));
    wait_until(HANG, "partition 0 commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
}

/// Retiring one of a partition's lanes keeps its `final_watermarks` entry
/// while another lane still holds it.
#[test]
fn a_partition_keeps_its_final_watermark_while_a_lane_of_it_remains() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    two_lanes_on_one_committed_partition(&h);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(1)]));
    wait_until(HANG, "retirement delivered", || {
        logged(&h, "retire-delivered")
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// Revoking one of a partition's lanes keeps its `final_watermarks` entry
/// while another lane still holds it.
#[test]
fn a_partition_keeps_its_final_watermark_after_a_revocation() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    two_lanes_on_one_committed_partition(&h);
    let flushes = h.shared.lock().unwrap().flush_commits_calls;
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "revocation processed", || {
        logged(&h, "revoke-delivered") && h.shared.lock().unwrap().flush_commits_calls > flushes
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// A commit that fails during a revocation and succeeds on a later tick
/// reaches the source, and its partition stays out of `final_watermarks`.
#[test]
fn a_commit_retried_after_revocation_is_not_listed() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    // Set before any lane runs, so partition 1's position is still pending
    // when its lane is revoked.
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
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 15
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "the revocation's commit fails", || {
        let log = h.shared.lock().unwrap();
        log.log
            .iter()
            .position(|e| e == "revoke-delivered")
            .is_some_and(|at| log.log[at..].iter().any(|e| e == "commit-failed"))
    });
    h.shared.lock().unwrap().fail_commits = false;
    wait_until(HANG, "the retry commits partition 1", || {
        h.shared
            .lock()
            .unwrap()
            .committed
            .contains_key(&PartitionId(1))
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// A partition an eager rebalance revokes and hands straight back keeps its
/// `final_watermarks` entry though nothing commits on it afterwards.
#[test]
fn a_partition_assigned_back_keeps_its_final_watermark() {
    let h = ok_harness();
    two_committed_partitions(&h);
    revoke_and_wait(&h, vec![LaneId(0), LaneId(1)]);
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(2, 0, &[]),
        lane(3, 2, std::slice::from_ref(&(0..3))),
    ]));
    wait_committed(&h, 2, 3);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        report.final_watermarks,
        vec![(PartitionId(0), 10), (PartitionId(2), 3)],
        "partition 0 is held again; partition 1 went elsewhere"
    );
}

/// A lane gain drops the entries of partitions revoked earlier in the
/// epoch, so a later assignment that hands one back lists it only once it
/// commits again.
#[test]
fn a_lane_gain_drops_revoked_partitions_from_the_final_watermarks() {
    let h = ok_harness();
    two_committed_partitions(&h);
    revoke_and_wait(&h, vec![LaneId(1)]);
    h.script.lock().unwrap().push_back(Script::Add(vec![lane(
        2,
        2,
        std::slice::from_ref(&(0..3)),
    )]));
    wait_committed(&h, 2, 3);
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(3, 1, &[]),
        lane(4, 3, std::slice::from_ref(&(0..2))),
    ]));
    wait_committed(&h, 3, 2);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(3), 2)]);
}

/// A commit retried after its partition's revocation is listed once an
/// assignment hands the partition back.
#[test]
fn a_commit_retried_after_revocation_is_listed_once_assigned_back() {
    let h = ok_harness();
    h.shared.lock().unwrap().fail_commits = true;
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(0, 0, std::slice::from_ref(&(0..10))),
        lane(1, 1, std::slice::from_ref(&(0..5))),
    ]));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 15
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "the revocation's commit fails", || {
        let log = h.shared.lock().unwrap();
        log.log
            .iter()
            .position(|e| e == "revoke-delivered")
            .is_some_and(|at| log.log[at..].iter().any(|e| e == "commit-failed"))
    });
    h.shared.lock().unwrap().fail_commits = false;
    wait_committed(&h, 1, 5);
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(2, 1, &[]),
        lane(3, 2, std::slice::from_ref(&(0..3))),
    ]));
    wait_committed(&h, 2, 3);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        report.final_watermarks,
        vec![(PartitionId(1), 5), (PartitionId(2), 3)]
    );
}

#[test]
fn shutdown_flushes_chain_before_exit() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..5)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 5
    });
    let flushes_before = h.chain.flushes.load(Ordering::Relaxed);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert!(
        h.chain.flushes.load(Ordering::Relaxed) > flushes_before,
        "shutdown must flush the chain"
    );
    assert!(h.drained.load(Ordering::Relaxed));
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 5)]);
}

/// A bounded source reporting `Drained` completes the pipeline on its own,
/// with no external shutdown trigger, through the ordinary drain
/// choreography: chain flush, sink drain, final synchronous commit.
#[test]
fn drained_source_completes_pipeline_without_external_trigger() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    // Model the bounded-source contract: Drained only after every lane's
    // data has been polled and pushed.
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 30)]);
    assert!(h.drained.load(Ordering::Relaxed), "sink drain must run");
    let log = h.shared.lock().unwrap();
    assert!(
        log.flush_commits_calls >= 1,
        "drained completion must flush commits synchronously"
    );
}

/// An empty bounded source (nothing to assign, e.g. an empty backfill
/// listing) still completes cleanly via `Drained`.
#[test]
fn drained_before_any_data_completes_with_empty_watermarks() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert!(report.final_watermarks.is_empty());
    assert!(h.drained.load(Ordering::Relaxed), "sink drain must run");
}

/// `Completed` after `Drained` must mean every batch was acknowledged and
/// committed. If acknowledgments never resolve (a wedged sink abandoning
/// batches at the drain deadline), the backstop converts the exit into a
/// failure instead of reporting a silently incomplete backfill as done.
#[test]
fn drained_with_unacknowledged_batches_fails_instead_of_completing() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let h = start(move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcks {
            held: Arc::clone(&held_c),
            release: Arc::clone(&release_c),
        },
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    // Acks for both batches are held (never delivered, never failed) for the
    // life of the test, so the final commit cycle still sees them pending.
    h.sink_failures.record("orders", "write timed out".into());
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("drained exit with pending acks must fail, not complete");
    };
    assert_eq!(failure.component, "source");
    assert!(
        failure.reason.contains("unacknowledged")
            && failure
                .reason
                .ends_with("rerun to complete; sink `orders` abandoned a batch: write timed out"),
        "{}",
        failure.reason
    );
    assert!(report.final_watermarks.is_empty(), "nothing was committed");
    drop(held);
}

/// `Completed` after `Drained` must also mean the final watermark commit
/// persisted. When the checkpoint store is down for the whole run (every
/// commit and the final flush fail retryably), all batches acknowledge
/// fine, but nothing was durably committed, and there is no next tick to
/// retry into. The backstop must fail the run instead of reporting a
/// completion whose checkpoint holds stale offsets.
#[test]
fn drained_with_failing_commit_fails_instead_of_completing() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fail_commits = true;
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("drained exit with an unpersisted commit must fail, not complete");
    };
    assert_eq!(failure.component, "source");
    assert!(
        failure.reason.contains("did not persist"),
        "{}",
        failure.reason
    );
    assert!(
        report.final_watermarks.is_empty(),
        "nothing was durably committed"
    );
}

/// A drained source with a failed final flush fails the run, although its last
/// commit succeeded.
#[test]
fn drained_with_only_a_failing_flush_fails_instead_of_completing() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fail_flushes = true;
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("drained exit with a failed flush must fail, not complete");
    };
    assert_eq!(failure.component, "source");
    assert!(
        failure
            .reason
            .contains("(0 partition(s) uncommitted, final flush failed)"),
        "{}",
        failure.reason
    );
}

/// The last commit of a stop goes through `Source::commit`, once, after the
/// drain.
#[test]
fn the_final_commit_runs_after_the_drain_through_commit() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fail_commits = true;
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    wait_until(HANG, "a tick commit", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "commit-failed")
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();

    let log = h.shared.lock().unwrap().log.clone();
    let drained = log
        .iter()
        .position(|e| e == "drained-delivered")
        .expect("the drain was delivered");
    let finals = log[drained..]
        .iter()
        .filter(|e| *e == "commit-failed")
        .count();
    assert_eq!(finals, 1, "one final commit after the drain: {log:?}");
    assert!(report.final_watermarks.is_empty(), "nothing was committed");
    let ExitState::Failed(failure) = report.state else {
        panic!("a drained exit with nothing committed must fail");
    };
    assert!(
        failure.reason.contains("did not persist"),
        "{}",
        failure.reason
    );
}

/// A failed final commit records one error outcome, the same as a failed
/// tick commit, and leaves every position to the drained-exit backstop.
#[test]
fn a_failed_final_commit_counts_one_error_outcome() {
    let mut cfg = test_config(1);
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
            batches: batches(&[0..10, 10..20]),
        },
    ]));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 40
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();

    let log = h.shared.lock().unwrap();
    assert!(report.final_watermarks.is_empty());
    let ExitState::Failed(failure) = report.state else {
        panic!("a drained exit with nothing committed must fail");
    };
    assert!(
        failure.reason.contains("(2 partition(s) uncommitted"),
        "{}",
        failure.reason
    );

    let rendered = handle.render();
    let failed = log.log.iter().filter(|e| *e == "commit-failed").count();
    assert_eq!(
        commits_counter(&rendered, &pipeline_name, "error"),
        Some(failed as f64),
        "{rendered}"
    );
    assert!(
        commits_counter(&rendered, &pipeline_name, "ok").is_none_or(|n| n == 0.0),
        "{rendered}"
    );
}

/// A stop with a failed final flush still completes, and the failure is in
/// the exit report and the flush count.
#[test]
fn a_stop_with_a_failed_final_flush_reports_the_error() {
    let name = "final-flush";
    let (h, handle) = start_measured(name);
    h.shared.lock().unwrap().fail_flushes = true;
    two_committed_partitions(&h);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.exit_code(), 0);
    let error = report.final_commit_error.expect("the flush failed");
    assert!(
        error.to_string().contains("scripted flush failure"),
        "{error}"
    );

    let rendered = handle.render();
    assert_eq!(flushes_counter(&rendered, name, "error"), Some(1.0));
    assert_eq!(flushes_counter(&rendered, name, "ok"), Some(0.0));
}

/// When the last commit and its flush both fail, the exit report holds the
/// commit's error.
#[test]
fn the_exit_report_keeps_the_first_final_commit_error() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fail_commits = true;
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "a tick commit", || logged(&h, "commit-failed"));
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let error = report.final_commit_error.expect("the commit failed");
    assert!(
        error.to_string().contains("scripted commit failure"),
        "{error}"
    );
}

/// A last commit that fails fatally is in the exit report too.
#[test]
fn a_fatal_final_commit_is_in_the_exit_report() {
    let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fatal_commits = true;
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the run ends", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    let error = report.final_commit_error.expect("the commit failed");
    assert_eq!(error.class(), crate::error::ErrorClass::Fatal);
}

/// A stop fails the run when its last commit fails fatally, and the exit
/// report holds the error.
#[test]
fn a_stop_with_a_fatal_final_commit_fails_the_run() {
    let mut cfg = unhurried_config();
    // No tick commits before the stop.
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fatal_commits = true;
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    assert!(!h.join.is_finished(), "still running before the stop");
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    assert_eq!(report.exit_code(), 1);
    let error = report.final_commit_error.expect("the commit failed");
    assert_eq!(error.class(), crate::error::ErrorClass::Fatal);
}

/// A tick commit that fails, retryably or fatally, is not a final commit
/// error when the last commit succeeds.
#[test]
fn a_failed_tick_commit_is_not_a_final_commit_error() {
    for (error, fails) in [
        (SourceError::retryable("scripted tick failure"), false),
        (SourceError::fatal("scripted tick failure"), true),
    ] {
        let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.shared.lock().unwrap().commit_errors.push_back(error);
        assign_one_lane(&h, std::slice::from_ref(&(0..10)));
        wait_until(HANG, "a commit after the failed one", || {
            h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
        });
        h.shutdown.trigger();
        let report = h.join.join().unwrap().unwrap();
        assert!(h.shared.lock().unwrap().commit_errors.is_empty());
        assert_eq!(
            matches!(report.state, ExitState::Failed(_)),
            fails,
            "{report:?}"
        );
        assert!(report.final_commit_error.is_none(), "{report:?}");
    }
}

/// The error it holds leaves `ExitReport` `UnwindSafe` and `RefUnwindSafe`.
#[test]
fn an_exit_report_is_unwind_safe() {
    fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
    unwind_safe::<ExitReport>();
}

/// The report's log line carries the final commit's error and the hand-back's,
/// each with its cause, for a run that completed and one that failed. A clean
/// run's line has neither field. Each line counts the unacknowledged batches.
#[test]
fn the_exit_log_names_each_error_a_stop_left() {
    let line = |state: ExitState, commit: Option<SourceError>, hand_back: Option<SourceError>| {
        let report = ExitReport {
            state,
            sink_drain: None,
            final_watermarks: Vec::new(),
            final_commit_error: commit,
            unacknowledged_batches: Some(7),
            hand_back_error: hand_back,
        };
        let logs = LogCapture::new();
        logs.during(tracing::Level::INFO, || report.log());
        logs.lines().join("\n")
    };
    let failed = || ExitState::Failed(FatalError::new("sink", "boom"));
    let error = |doing: &str| Some(SourceError::retryable(doing).with_source(ScriptedCause));
    for state in [ExitState::Completed, failed()] {
        let line = line(state, error("sync commit"), error("handing back"));
        for part in [
            "final_commit_error=",
            "sync commit: scripted cause",
            "hand_back_error=",
            "handing back: scripted cause",
            "unacknowledged_batches=7",
        ] {
            assert!(line.contains(part), "no {part} in {line}");
        }
    }
    for state in [ExitState::Completed, failed()] {
        let line = line(state, None, None);
        assert!(!line.contains("final_commit_error"), "{line}");
        assert!(!line.contains("hand_back_error"), "{line}");
        assert!(line.contains("unacknowledged_batches=7"), "{line}");
    }
}

/// The report's log line lists the watermarks of at most 64 partitions and
/// counts the rest, for a run that completed and one that failed. The fields
/// after the list stay.
#[test]
fn the_exit_log_lists_at_most_64_watermarks() {
    let entries = |n: u32| {
        (0..n)
            .map(|p| format!("{p}: {}", p + 100))
            .collect::<Vec<_>>()
            .join(", ")
    };
    for (partitions, list) in [
        (0, "[]".to_owned()),
        (1, "[0: 100]".to_owned()),
        (2, "[0: 100, 1: 101]".to_owned()),
        (64, format!("[{}]", entries(64))),
        (65, format!("[{} and 1 more]", entries(64))),
    ] {
        for state in [
            ExitState::Completed,
            ExitState::Failed(FatalError::new("sink", "boom")),
        ] {
            let report = ExitReport {
                state,
                sink_drain: None,
                final_watermarks: (0..partitions)
                    .map(|p| (PartitionId(p), i64::from(p) + 100))
                    .collect(),
                final_commit_error: None,
                unacknowledged_batches: Some(7),
                hand_back_error: None,
            };
            let logs = LogCapture::new();
            logs.during(tracing::Level::INFO, || report.log());
            let line = logs.lines().join("\n");
            let fields = format!("watermarks={list} unacknowledged_batches=7");
            assert!(line.contains(&fields), "no {fields} in {line}");
        }
    }
}

/// A fatal commit error in the final pass fails the run with the commit's own
/// reason.
#[test]
fn a_fatal_final_commit_fails_the_run_with_its_reason() {
    let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared.lock().unwrap().fail_commits = true;
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    wait_until(HANG, "a tick commit", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "commit-failed")
    });
    h.shared.lock().unwrap().fatal_commits = true;
    h.script.lock().unwrap().push_back(Script::Drained);
    wait_until(HANG, "the run ends", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a fatal final commit must fail the run");
    };
    assert_eq!(
        failure.reason,
        "commit failed fatally: source error (Fatal): scripted fatal commit failure: scripted cause"
    );
}

/// A failed run's report converts to the `FatalError` that stopped it.
#[test]
fn a_failed_report_converts_to_its_fatal_error() {
    let report = ExitReport {
        state: ExitState::Failed(FatalError::new("sink", "boom")),
        sink_drain: None,
        final_watermarks: Vec::new(),
        final_commit_error: None,
        unacknowledged_batches: None,
        hand_back_error: None,
    };
    let err = report.ok().expect_err("a failed run is an error");
    assert_eq!(err.to_string(), "fatal error in sink: boom");
}

/// Trigger a stop and return its report, which must be a clean exit.
fn stop_cleanly(h: Harness) -> ExitReport {
    h.shutdown.trigger();
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.exit_code(), 0);
    report
}

/// A batch the stop abandons while the chain blocks it is unacknowledged.
#[test]
fn a_stop_counts_a_blocked_batch_as_unacknowledged() {
    let h = start(blocked_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    assert_eq!(stop_cleanly(h).unacknowledged_batches, Some(1));
}

/// The count covers every partition the source held.
#[test]
fn unacknowledged_batches_sum_over_partitions() {
    let held = Arc::new(Mutex::new(Vec::new()));
    // Dropping the last handle would acknowledge the batches before the count.
    let _keep = Arc::clone(&held);
    let h = start(move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcks {
            held: Arc::clone(&held),
            release: Arc::new(AtomicBool::new(false)),
        },
        batches_seen: 0,
    });
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(0, 0, &[0..10, 10..20]),
        lane(1, 1, std::slice::from_ref(&(0..5))),
    ]));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 25
    });
    assert_eq!(stop_cleanly(h).unacknowledged_batches, Some(3));
}

/// A batch the sink took behind a failed one counts too, since the position
/// never passes the failed one and both replay.
#[test]
fn a_batch_behind_a_failed_one_is_unacknowledged() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::FailAckAtBatch(1),
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    assert_eq!(stop_cleanly(h).unacknowledged_batches, Some(2));
}

/// A batch that only the stop's own flush acknowledges is not counted.
#[test]
fn a_batch_the_stop_flushes_is_acknowledged() {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let held = Arc::new(Mutex::new(Vec::new()));
    let h = start_with_options(cfg, no_idle_flush(), move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcksUntilFlush {
            held: Arc::clone(&held),
        },
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    passes(&h, 2);
    assert_eq!(stop_cleanly(h).unacknowledged_batches, Some(0));
}

/// Records a pipeline thread still holds when it gives up its flush at the
/// drain deadline are unacknowledged. The chain ends in the real terminal
/// stage, over a shard queue that stays full.
#[test]
fn a_flush_abandoned_at_the_deadline_leaves_its_batch_unacknowledged() {
    let drain = Duration::from_secs(600);
    let mut cfg = stop_config(drain);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let clock = crate::clock::TestClock::frozen();
    let stop_clock = Arc::clone(&clock);
    let (queues, _receivers) = shard_queues(1, 1);
    queues.try_send(0, crate::sink::test_chunk()).unwrap();
    let h = start_chains(
        cfg,
        no_idle_flush(),
        |_| {},
        move |runtime, _| runtime.with_stop_clock(stop_clock),
        move |_, _, _| {
            crate::ops::chain_owned(crate::deser::BytesPassthrough, "test", "main")
                .sink(
                    VecEncoder,
                    crate::sink::KeyHashRouter,
                    crate::ops::ChunkConfig::default(),
                    queues.clone(),
                    Arc::new(crate::backpressure::InflightBudget::new()),
                )
                .build()
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    // The poll after the batch's shows that the chain took the batch.
    wait_until(HANG, "the batch taken", || {
        h.shared.lock().unwrap().lane_polls.len() >= 2
    });
    h.shutdown.trigger();
    clock.advance(drain);
    joined(&h);
    let gave_up = h
        .logs
        .lines()
        .iter()
        .any(|line| line.contains("drain deadline exceeded with the chain still blocked"));
    let report = h.join.join().unwrap().unwrap();
    assert!(gave_up, "the thread did not give up its flush");
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.unacknowledged_batches, Some(1));
}

/// A stop whose hand-back fails still completes, and the report holds the
/// error. A run that drained its input hands nothing back, so it has none.
#[test]
fn a_failed_hand_back_is_in_the_exit_report() {
    let refuse = |h: &Harness| {
        h.shared.lock().unwrap().hand_back_error =
            Some(SourceError::fatal("scripted hand-back failure"));
    };
    let h = ok_harness();
    refuse(&h);
    let error = stop_cleanly(h)
        .hand_back_error
        .expect("the hand-back failed");
    assert_eq!(error.reason(), "scripted hand-back failure");

    let h = ok_harness();
    refuse(&h);
    h.script.lock().unwrap().push_back(Script::Drained);
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert!(report.hand_back_error.is_none(), "{report:?}");
}
