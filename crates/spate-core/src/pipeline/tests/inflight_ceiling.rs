use super::*;

/// `max_pending_batches` is a hard per-partition bound, enforced at the
/// driver's poll boundary (the regression #196 pins). With every ack
/// withheld, exactly `limit` batches enter the chain and no more, however
/// long the pipeline runs. The bound holds across commit ticks rather than
/// being re-measured by them.
#[test]
fn pending_batch_ceiling_is_a_hard_bound() {
    let committed =
        the_ceiling_holds_three_of(batches(&[0..10, 10..20, 20..30, 30..40, 40..50, 50..60]));
    assert_eq!(committed, 60);
}

/// A batch with no payloads counts against `max_pending_batches` as any other
/// does, so a lane returning them cannot outrun a stalled head.
#[test]
fn a_batch_with_no_payload_counts_against_the_ceiling() {
    let committed =
        the_ceiling_holds_three_of((1..=6).map(|i| no_payload_batch(i * 10 - 1)).collect());
    assert_eq!(committed, 60);
}

/// A batch with no payloads retires through the pending gate and moves the
/// watermark past the offset it covers, and only the one real record is
/// counted. Under a ceiling of one the lane stays gated unless these batches
/// retire, so the watermark reaching 20 shows the gate reopening behind them.
#[test]
fn a_batch_with_no_payload_retires_through_the_gate() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.checkpoint.max_pending_batches = 1;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);

    let h = start_with_config(cfg, ok_chain);
    assign_one_lane_scripted(
        &h,
        vec![
            vec![(0, vec![0u8; 8])],
            no_payload_batch(9),
            no_payload_batch(19),
        ],
    );
    wait_committed(&h, 0, 20);
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 1);

    let counted = family_series(
        &handle.render(),
        names::SOURCE_RECORDS_TOTAL,
        &pipeline_name,
    );
    assert!(
        counted.len() == 1 && counted[0].value == 1.0,
        "records counted: {counted:?}"
    );
}

/// The poll after a batch with no payloads keeps the zero timeout, since the lane
/// may have more to return.
#[test]
fn a_batch_with_no_payload_keeps_the_next_poll_at_zero_timeout() {
    let h = start_with_config(test_config(1), ok_chain);
    assign_one_lane_scripted(&h, vec![no_payload_batch(9), no_payload_batch(19)]);
    wait_until(HANG, "the empty poll", || polls_of(&h, 0) >= 3);
    let timeouts: Vec<Duration> = h.shared.lock().unwrap().lane_polls[..3]
        .iter()
        .map(|(_, timeout)| *timeout)
        .collect();
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
    assert_eq!(timeouts, vec![Duration::ZERO; 3]);
}

/// Batches with no payloads behind a failed head count against the ceiling once
/// they have resolved, with nothing holding their acks, so the lane stops at the
/// ceiling and the watermark never passes the head.
#[test]
fn no_payload_batches_stop_at_the_ceiling_behind_a_failed_head() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.max_pending_batches = 3;
    let interval = cfg.checkpoint.interval;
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
    let mut scripted = vec![vec![(0, vec![0u8; 8])]];
    scripted.extend((1..=5).map(|i| no_payload_batch(i * 10 - 1)));
    assign_one_lane_scripted(&h, scripted);
    wait_until(HANG, "the ceiling fills", || polls_of(&h, 0) >= 3);
    for _ in 0..10 {
        tick(&h, &clock, interval);
    }
    assert_eq!(polls_of(&h, 0), 3, "the lane outran the failed head");
    assert!(h.shared.lock().unwrap().committed.is_empty());
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// Runs `scripted`, six batches with a last offset of 59, under a ceiling of
/// three with every ack withheld, releases them, and returns the watermark
/// committed.
fn the_ceiling_holds_three_of(scripted: Vec<Vec<(i64, Vec<u8>)>>) -> i64 {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.max_pending_batches = 3;
    let interval = cfg.checkpoint.interval;
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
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
    // Six batches whose acks are all withheld. The gate closes after the
    // third and the remaining three never leave the lane.
    assign_one_lane_scripted(&h, scripted);
    wait_until(HANG, "the ceiling fills", || {
        held.lock().unwrap().len() == 3
    });
    // Ten commit ticks later the count has not moved. The bound holds
    // instead of overshooting on the next tick's slack.
    for _ in 0..10 {
        tick(&h, &clock, interval);
    }
    assert_eq!(
        held.lock().unwrap().len(),
        3,
        "pending exceeded max_pending_batches"
    );
    // Those ticks outlast `min_pause`, so the source was asked once to pause
    // the lane. The fake's pause stops nothing: the driver's skip is what
    // held the count.
    wait_until(HANG, "the ceiling pause", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    assert_eq!(h.shared.lock().unwrap().pauses, [vec![LaneId(0)]]);
    assert!(h.shared.lock().unwrap().resumes.is_empty());
    // Releasing the acks retires the held batches; the gate reopens and
    // the remainder flows to completion.
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    // Commits ride the tick, so each check moves the clock one interval.
    wait_until(HANG, "everything commits", || {
        clock.advance(interval);
        h.shared
            .lock()
            .unwrap()
            .committed
            .get(&PartitionId(0))
            .is_some_and(|&w| w >= 60)
    });
    // The gate can close again while the remainder waits on a harvest, so
    // the count of pauses from here on is not fixed. The first is lifted.
    wait_until(HANG, "the pause is lifted", || {
        !h.shared.lock().unwrap().resumes.is_empty()
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let shared = h.shared.lock().unwrap();
    assert!(shared.resumes.iter().all(|lanes| lanes == &[LaneId(0)]));
    shared.committed[&PartitionId(0)]
}

/// A permanently failed batch stalls its partition's watermark, so the
/// gate pins that partition at the ceiling. The replay a restart faces is
/// bounded by `max_pending_batches`, not by fetch rate x
/// `stalled_fail_after`.
#[test]
fn a_stalled_partition_plateaus_at_the_ceiling() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.max_pending_batches = 3;
    let interval = cfg.checkpoint.interval;
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30, 30..40, 40..50, 50..60]);
    // The failed head blocks advancement forever; the gate lets exactly
    // the ceiling through and the other three batches stay in the lane.
    wait_until(HANG, "the ceiling fills", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    for _ in 0..10 {
        tick(&h, &clock, interval);
    }
    assert_eq!(
        h.chain.consumed.load(Ordering::Relaxed),
        30,
        "a stalled partition must plateau at the ceiling"
    );
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// The ceiling is per partition. A lane added while a sibling partition
/// sits at its ceiling runs immediately, gated only by its own count, as
/// `checkpoint.max_pending_batches` documents. Once the gated partition has
/// stayed there for `min_pause`, its lane alone is paused at the source.
#[test]
fn a_partition_at_the_ceiling_gates_only_its_own_lanes() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.max_pending_batches = 3;
    let interval = cfg.checkpoint.interval;
    let h = start_on_clock(
        cfg,
        &clock,
        |runtime| runtime,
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
    assign_one_lane(&h, &[0..10, 10..20, 20..30, 30..40, 40..50, 50..60]);
    wait_until(HANG, "partition 0 reaches its ceiling", || {
        held.lock().unwrap().len() == 3
    });

    // A fresh lane on a fresh partition joins while partition 0 is gated.
    // Its batch flows immediately; the newcomer's gate counts only its own
    // partition's pending.
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(100..110))),
        }]));
    wait_until(
        HANG,
        "the added partition's batch is delivered beside the gated sibling",
        || held.lock().unwrap().len() == 4,
    );
    // The clock has not moved, so partition 0 has spent no time at the
    // ceiling yet.
    assert!(h.shared.lock().unwrap().pauses.is_empty());

    for _ in 0..3 {
        tick(&h, &clock, interval);
    }
    wait_until(HANG, "the ceiling pause", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    assert_eq!(
        h.shared.lock().unwrap().pauses,
        [vec![LaneId(0)]],
        "only the gated partition's lane is paused"
    );

    // Releasing drains both partitions to completion.
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "both partitions commit", || {
        clock.advance(interval);
        let shared = h.shared.lock().unwrap();
        shared
            .committed
            .get(&PartitionId(0))
            .is_some_and(|&w| w >= 60)
            && shared
                .committed
                .get(&PartitionId(1))
                .is_some_and(|&w| w >= 110)
    });
    wait_until(HANG, "the pause is lifted", || {
        !h.shared.lock().unwrap().resumes.is_empty()
    });
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let shared = h.shared.lock().unwrap();
    assert!(shared.pauses.iter().all(|lanes| lanes == &[LaneId(0)]));
    assert!(shared.resumes.iter().all(|lanes| lanes == &[LaneId(0)]));
}
