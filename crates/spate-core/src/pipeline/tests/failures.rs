use super::held_run::{HookedSource, run_held};
use super::*;

#[test]
fn fatal_chain_fails_pipeline_and_stalls_watermark() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::FatalAtBatch(2),
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("pipeline must fail");
    };
    assert_eq!(failure.component, "fake-chain");
    let log = h.shared.lock().unwrap();
    // Batch 1 delivered → committable to 10. The failed batch 2 stalls the
    // watermark. 20 and 30 must never be committed.
    let committed = log.committed.get(&PartitionId(0)).copied();
    assert!(
        committed == Some(10) || committed.is_none(),
        "watermark must not pass the failed batch (got {committed:?})"
    );
    assert!(
        h.drained.load(Ordering::Relaxed),
        "failure path drains sink"
    );
}

#[test]
fn panicking_chain_fails_pipeline() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::PanicAtBatch(2),
        batches_seen: 0,
    });
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("pipeline must fail");
    };
    assert_eq!(
        failure.reason,
        "operator chain panicked: scripted panic in operator chain"
    );
    let log = h.shared.lock().unwrap();
    let committed = log.committed.get(&PartitionId(0)).copied();
    assert!(committed == Some(10) || committed.is_none());
}

/// An added lane on a partition that is still live fails the run from the
/// checkpointer before the lane reaches a thread.
#[test]
fn an_added_live_partition_fails_the_run() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..5)));
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![LaneSpec {
            id: LaneId(1),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(5..10))),
        }]));
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("re-adding a live partition must fail the run");
    };
    assert_eq!(failure.component, "checkpoint");
    assert!(
        failure.reason.contains("already tracked"),
        "{}",
        failure.reason
    );
}

/// A fatal commit error fails the run.
#[test]
fn a_fatal_commit_fails_the_run() {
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
    let ExitState::Failed(failure) = report.state else {
        panic!("a fatal commit must fail the run");
    };
    assert_eq!(
        failure.reason,
        "commit failed fatally: source error (Fatal): scripted fatal commit failure: scripted cause"
    );
}

/// A retryable or record-level commit error is retried on a later tick:
/// the position reaches the source and the run completes.
#[test]
fn a_non_fatal_commit_error_is_retried() {
    for error in [
        SourceError::retryable("scripted commit failure"),
        SourceError::record_level("scripted commit failure"),
    ] {
        let class = error.class();
        let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.shared.lock().unwrap().commit_errors.push_back(error);
        assign_one_lane(&h, std::slice::from_ref(&(0..10)));
        wait_until(HANG, "the retried commit lands", || {
            h.join.is_finished()
                || h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
        });
        assert!(h.shared.lock().unwrap().commit_errors.is_empty());
        h.script.lock().unwrap().push_back(Script::Drained);
        wait_until(HANG, "the run ends", || h.join.is_finished());
        let report = h.join.join().unwrap().unwrap();
        assert!(
            matches!(report.state, ExitState::Completed),
            "{class:?}: {:?}",
            report.state
        );
    }
}

/// A fatal lane poll error fails the run from the driver that saw it.
#[test]
fn a_fatal_lane_poll_error_fails_the_run() {
    let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::fatal("scripted poll failure").with_source(ScriptedCause));
    assign_one_lane(&h, &[0..5, 5..10]);
    wait_until(HANG, "the run ends", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a fatal lane poll error must fail the run");
    };
    assert_eq!(failure.component, "driver-0");
    assert_eq!(
        failure.reason,
        "source poll failed: source error (Fatal): scripted poll failure: scripted cause"
    );
}

/// A retryable lane poll error's warning carries the error's source.
#[test]
fn a_retryable_lane_poll_warning_carries_the_source() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::retryable("scripted poll failure").with_source(ScriptedCause));
    assign_one_lane(&h, std::slice::from_ref(&(0..5)));
    let line = h.logs.wait_for_line(HANG, "retryable source poll error");
    assert!(
        line.contains("source error (Retryable): scripted poll failure: scripted cause"),
        "{line}"
    );
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A retryable or record-level lane poll error leaves the lane polling, and
/// the run completes with every payload consumed.
#[test]
fn a_non_fatal_lane_poll_error_does_not_fail_the_run() {
    for error in [
        SourceError::retryable("scripted poll failure"),
        SourceError::record_level("scripted poll failure"),
    ] {
        let class = error.class();
        let h = start(|shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.shared.lock().unwrap().lane_poll_errors.push_back(error);
        assign_one_lane(&h, &[0..5, 5..10]);
        wait_until(HANG, "all payloads consumed", || {
            h.chain.consumed.load(Ordering::Relaxed) == 10
        });
        assert!(h.shared.lock().unwrap().lane_poll_errors.is_empty());
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert!(
            matches!(report.state, ExitState::Completed),
            "{class:?}: {:?}",
            report.state
        );
    }
}

/// A fatal `poll_events` error fails the run from the source.
#[test]
fn a_fatal_poll_events_error_fails_the_run() {
    let h = start_with_config(unhurried_config(), |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    h.script.lock().unwrap().push_back(Script::PollError(
        SourceError::fatal("scripted control failure").with_source(ScriptedCause),
    ));
    wait_until(HANG, "the run ends", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a fatal poll_events error must fail the run");
    };
    assert_eq!(failure.component, "source");
    assert_eq!(
        failure.reason,
        "poll_events failed: source error (Fatal): scripted control failure: scripted cause"
    );
}

/// A retryable or record-level `poll_events` error keeps the run going: a
/// lane assigned after it delivers, and the run completes.
#[test]
fn a_non_fatal_poll_events_error_keeps_the_run_going() {
    for error in [
        SourceError::retryable("scripted control failure"),
        SourceError::record_level("scripted control failure"),
    ] {
        let class = error.class();
        let h = start(|shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.script.lock().unwrap().push_back(Script::PollError(error));
        assign_one_lane(&h, &[0..5, 5..10]);
        wait_until(HANG, "all payloads consumed", || {
            h.chain.consumed.load(Ordering::Relaxed) == 10
        });
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert!(
            matches!(report.state, ExitState::Completed),
            "{class:?}: {:?}",
            report.state
        );
    }
}

/// If the controller thread panics (here, a source whose `poll_events`
/// panics), it never runs the drain choreography, never tells the drivers to
/// stop, and never sets the shutdown flag. `run()` must detect the dead
/// controller, stop the drivers itself, and return `Failed` rather than
/// wedging on an untimed driver join.
#[test]
fn controller_panic_stops_drivers_and_fails_instead_of_hanging() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::BlockForever,
        batches_seen: 0,
    });
    {
        let mut script = h.script.lock().unwrap();
        // Assign a lane so the driver wedges on the never-unblocking batch,
        // then panic the next poll_events.
        script.push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(std::slice::from_ref(&(0..10))),
        }]));
        script.push_back(Script::PanicPoll);
    }
    // Bounded wait: without the fix, main's untimed driver join hangs here.
    wait_until(
        HANG,
        "run() to return after the controller thread panicked",
        || h.join.is_finished(),
    );
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a controller panic must fail the run");
    };
    assert_eq!(failure.component, "controller");
    assert_eq!(report.unacknowledged_batches, None);
}

/// A source that panics after its commit failed fatally leaves the commit as
/// the run's failure.
#[test]
fn a_controller_panic_keeps_an_earlier_failure() {
    let (source, shared, script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    source.on_flush = Some(Box::new(|| panic!("scripted flush panic")));
    let run = run_held(no_tick_config(1), source, None);
    deliver_then_refuse_the_commit(&shared, &script);
    script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "source");
    assert!(reason.contains("the credentials were rejected"), "{reason}");
}

/// A lane batch past the poll's `max_records` fails the run in a debug build
/// and commits nothing.
#[cfg(debug_assertions)]
#[test]
fn a_batch_past_its_poll_size_fails_the_pipeline() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    // The first batch runs one payload past the poll's 512.
    assign_one_lane(&h, &[0..513, 513..520]);
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("pipeline must fail");
    };
    assert!(
        failure
            .reason
            .contains("the batch yields more than the 512 payloads its poll asked for"),
        "{}",
        failure.reason
    );
    let log = h.shared.lock().unwrap();
    assert_eq!(log.committed.get(&PartitionId(0)).copied(), None);
}

/// The `spate_source_errors_total` values of one pipeline that are not zero,
/// as `(op, error_type, count)`.
fn source_errors(rendered: &str, pipeline_name: &str) -> Vec<(&'static str, &'static str, f64)> {
    let mut found = Vec::new();
    for op in ["poll", "poll_events"] {
        for class in ["retryable", "record_level", "fatal"] {
            let count = spate_test::metric_value(
                rendered,
                names::SOURCE_ERRORS_TOTAL,
                &[
                    ("pipeline", pipeline_name),
                    ("op", op),
                    ("error_type", class),
                ],
            )
            .unwrap_or_else(|| panic!("no {op}/{class} series in:\n{rendered}"));
            if count != 0.0 {
                found.push((op, class, count));
            }
        }
    }
    found
}

/// Each error `poll_events` returns counts once under its class, and none
/// counts as a lane poll error.
#[test]
fn poll_events_errors_count_by_class() {
    let name = "poll-events-errors";
    let (h, handle) = start_measured(name);
    h.script.lock().unwrap().extend([
        Script::PollError(SourceError::retryable("scripted control failure")),
        Script::PollError(SourceError::retryable("scripted control failure")),
        Script::PollError(SourceError::record_level("scripted control failure")),
        Script::PollError(SourceError::fatal("scripted control failure")),
    ]);
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    assert_eq!(
        source_errors(&handle.render(), name),
        vec![
            ("poll_events", "retryable", 2.0),
            ("poll_events", "record_level", 1.0),
            ("poll_events", "fatal", 1.0),
        ]
    );
}

/// Each error a lane's `poll` returns counts once under its class, and none
/// counts as a control-plane error.
#[test]
fn lane_poll_errors_count_by_class() {
    let name = "lane-poll-errors";
    let (h, handle) = start_measured(name);
    h.shared.lock().unwrap().lane_poll_errors.extend([
        SourceError::retryable("scripted poll failure"),
        SourceError::retryable("scripted poll failure"),
        SourceError::record_level("scripted poll failure"),
        SourceError::fatal("scripted poll failure"),
    ]);
    assign_one_lane(&h, std::slice::from_ref(&(0..5)));
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    assert_eq!(
        source_errors(&handle.render(), name),
        vec![
            ("poll", "retryable", 2.0),
            ("poll", "record_level", 1.0),
            ("poll", "fatal", 1.0),
        ]
    );
}
