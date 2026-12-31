use super::*;

/// A watermark permanently stalled behind a failed batch (as a fatal sink
/// write produces) fails the pipeline as `checkpoint` once it has been stalled
/// longer than `stalled_fail_after` on the pipeline's clock, and not at the
/// limit itself. The tracker stamps the stall and the controller ages it on
/// the clock the runtime hands both.
#[test]
fn a_stall_fails_only_past_its_limit_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    // An hour ahead of real time, so a stall stamped on any other clock
    // reads an hour old.
    clock.advance(Duration::from_secs(3600));
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    cfg.checkpoint.stalled_fail_after = Duration::from_secs(600);
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    // The first batch's ack fails, stalling the partition; later batches
    // deliver but their watermark can never pass the failure.
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    passes(&h, 3);

    tick(&h, &clock, Duration::from_secs(600));
    assert!(!h.join.is_finished(), "a stall at its limit must not fail");

    clock.advance(Duration::from_secs(60));
    wait_until(HANG, "the run fails", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a permanent stall must fail the pipeline");
    };
    assert_eq!(failure.component, "checkpoint");
    assert!(failure.reason.contains("stalled"), "{}", failure.reason);
}

/// The source hears of a partition stalled behind a failed batch on each
/// commit tick, and of no other partition: the lane whose batch delivered
/// commits to its end and is never named.
#[test]
fn each_tick_names_the_stalled_partition_to_the_source() {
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
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    h.script.lock().unwrap().push_back(Script::Assign(
        [0, 1]
            .map(|n| LaneSpec {
                id: LaneId(n),
                partition: PartitionId(n),
                batches: batches(&[0..5, 5..10]),
            })
            .into(),
    ));
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    passes(&h, 3);

    tick(&h, &clock, Duration::from_secs(60));
    tick(&h, &clock, Duration::from_secs(60));

    let (stalled, delivered) = {
        let log = h.shared.lock().unwrap();
        // One thread takes both lanes, so either one's batch can be first.
        let delivered: Vec<PartitionId> = log.committed.keys().copied().collect();
        (log.stalled.clone(), delivered)
    };
    assert_eq!(delivered.len(), 1, "one lane's batch delivers");
    let failed = PartitionId(1 - delivered[0].0);
    assert_eq!(stalled, [vec![failed], vec![failed]]);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
}

/// A run whose batches all deliver never calls `Source::stalled`.
#[test]
fn a_run_with_no_failed_batch_names_no_stall() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, ok_chain);
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    passes(&h, 3);

    tick(&h, &clock, Duration::from_secs(60));
    tick(&h, &clock, Duration::from_secs(60));

    {
        let log = h.shared.lock().unwrap();
        assert_eq!(log.committed.get(&PartitionId(0)), Some(&20));
        assert_eq!(log.stalled, Vec::<Vec<PartitionId>>::new());
    }
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
}

/// Pins that revoking a stalled partition's lanes ends its stall: the source
/// hears of it no more, and `stalled_fail_after` passing does not fail the
/// run. A source that is told of a stall relies on this to give the
/// partition's input back.
#[test]
fn revoking_a_stalled_partition_ends_its_stall() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    cfg.checkpoint.stalled_fail_after = Duration::from_secs(120);
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..5, 5..10]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    passes(&h, 3);
    tick(&h, &clock, Duration::from_secs(60));
    assert_eq!(h.shared.lock().unwrap().stalled, [vec![PartitionId(0)]]);

    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revoke", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "revoke-delivered")
    });
    passes(&h, 3);
    tick(&h, &clock, Duration::from_secs(180));

    assert!(
        !h.join.is_finished(),
        "a revoked stall must not fail the run"
    );
    assert_eq!(h.shared.lock().unwrap().stalled, [vec![PartitionId(0)]]);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
}

/// A harness on a frozen clock with a 5s commit interval, a 3s stall limit,
/// and one lane of two batches whose first batch's ack fails.
fn short_stall_limit(clock: &Arc<crate::clock::TestClock>) -> Harness {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(5);
    cfg.checkpoint.stalled_fail_after = Duration::from_secs(3);
    let h = start_on_clock(
        cfg,
        clock,
        |runtime| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..5, 5..10]);
    h
}

/// With `stalled_fail_after` below the commit interval, the tick that first
/// names a stall does not fail the run, so a source that revokes the
/// partition on the next poll ends the stall.
#[test]
fn a_short_stall_limit_leaves_the_source_a_poll_to_revoke() {
    let clock = crate::clock::TestClock::frozen();
    let h = short_stall_limit(&clock);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    passes(&h, 3);

    tick(&h, &clock, Duration::from_secs(5));
    assert!(
        !h.join.is_finished(),
        "the first notice must not fail the run"
    );
    assert_eq!(h.shared.lock().unwrap().stalled, [vec![PartitionId(0)]]);

    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revoke", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "revoke-delivered")
    });
    passes(&h, 3);
    tick(&h, &clock, Duration::from_secs(5));
    assert!(
        !h.join.is_finished(),
        "a revoked stall must not fail the run"
    );
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
}

/// With `stalled_fail_after` below the commit interval, a stall the source
/// keeps fails the run on the tick after the one that first named it.
#[test]
fn a_short_stall_limit_fails_a_kept_stall_on_the_next_tick() {
    let clock = crate::clock::TestClock::frozen();
    let h = short_stall_limit(&clock);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    passes(&h, 3);

    tick(&h, &clock, Duration::from_secs(5));
    assert!(
        !h.join.is_finished(),
        "the first notice must not fail the run"
    );

    clock.advance(Duration::from_secs(5));
    wait_until(HANG, "the run fails", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a kept stall must fail the run");
    };
    assert_eq!(failure.component, "checkpoint");
    assert_eq!(
        h.shared.lock().unwrap().stalled,
        [vec![PartitionId(0)], vec![PartitionId(0)]]
    );
}

/// Start a run on a frozen clock with a minute between commit ticks, whose one
/// lane loses the acknowledgment of its one batch.
fn start_losing_an_ack(lost: LostAck) -> (Harness, Arc<crate::clock::TestClock>) {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(REVOKE_DRAIN);
    cfg.checkpoint.interval = Duration::from_secs(60);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, ok_chain);
    h.shared.lock().unwrap().lost_acks.insert(LaneId(0), lost);
    assign_one_lane(&h, std::slice::from_ref(&(0..1)));
    (h, clock)
}

/// A lane that loses the acknowledgment it issued commits nothing past the
/// batch the pipeline never got. Regression for #3045.
#[test]
fn a_batch_whose_ack_the_lane_lost_is_not_committed() {
    for lost in [
        LostAck::Panic,
        LostAck::PanicOnceStored,
        LostAck::Error,
        LostAck::NoBatch,
    ] {
        let (h, _clock) = start_losing_an_ack(lost);
        let panics = matches!(lost, LostAck::Panic | LostAck::PanicOnceStored);
        if !panics {
            wait_until(HANG, "the poll after the lost one", || polls_of(&h, 0) >= 2);
            h.shutdown.trigger();
        }
        joined(&h);
        assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 0, "{lost:?}");
        let report = h.join.join().unwrap().expect("the run starts");
        assert_eq!(report.final_watermarks, [], "{lost:?}");
        assert_eq!(
            matches!(report.state, ExitState::Failed(_)),
            panics,
            "{lost:?}: {:?}",
            report.state
        );
    }
}

/// A partition whose lane lost an acknowledgment and polls on is stalled, so
/// the source hears of it on the next commit tick.
#[test]
fn a_lost_ack_stalls_its_partition() {
    for lost in [LostAck::Error, LostAck::NoBatch] {
        let (h, clock) = start_losing_an_ack(lost);
        wait_until(HANG, "the poll after the lost one", || polls_of(&h, 0) >= 2);
        passes(&h, 3);
        tick(&h, &clock, Duration::from_secs(60));
        let stalled = h.shared.lock().unwrap().stalled.clone();
        assert_eq!(stalled, [vec![PartitionId(0)]], "{lost:?}");
        h.shutdown.trigger();
        joined(&h);
    }
}
