use super::*;

#[test]
fn blocked_chain_pauses_then_resumes() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::BlockOnce(AtomicBool::new(false)),
        batches_seen: 0,
    });
    // The fake chain blocks with no queue behind it. A shard counted as waiting
    // for a permit makes that block sink pressure, which pauses at once.
    h.budget.gate_shard();
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "all payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    wait_until(HANG, "pause and resume observed", || {
        let log = h.shared.lock().unwrap();
        !log.pauses.is_empty() && !log.resumes.is_empty()
    });
    {
        let log = h.shared.lock().unwrap();
        assert_eq!(log.pauses[0], vec![LaneId(0)]);
        assert_eq!(log.resumes[0], vec![LaneId(0)]);
    }
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The minimum pause runs on the pipeline's clock.
#[test]
fn a_blocked_push_pauses_on_the_pipeline_clock() {
    const MIN_PAUSE: Duration = Duration::from_secs(3600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.backpressure.min_pause = MIN_PAUSE;
    let given = Arc::clone(&clock) as _;
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_clock(given),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::BlockForever,
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked push pauses", || {
        clock.advance(MIN_PAUSE);
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.shutdown.trigger();
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A pause raised while the second lane's batch is blocked names both lanes.
/// The lanes share a partition, so the controller hands them over in order and
/// the first is held before the second can be polled.
#[test]
fn a_mid_batch_pause_names_every_lane_of_the_thread() {
    let h = start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::BlockOnce(AtomicBool::new(false)),
        batches_seen: 0,
    });
    // Sink pressure, as in `blocked_chain_pauses_then_resumes`.
    h.budget.gate_shard();
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        lane(0, 0, &[]),
        lane(1, 0, std::slice::from_ref(&(0..10))),
    ]));
    wait_until(HANG, "the blocked batch pauses", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    let mut paused = h.shared.lock().unwrap().pauses[0].clone();
    paused.sort_unstable();
    assert_eq!(paused, [LaneId(0), LaneId(1)]);
    h.shutdown.trigger();
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A pipeline whose one lane was paused at a ceiling of one, and whose source
/// refuses every resume, with both batches committed. The controller makes
/// the refused resume again on each commit tick.
fn a_lane_with_a_resume_owed(clock: &Arc<crate::clock::TestClock>) -> (Harness, Duration) {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);
    let mut cfg = test_config(1);
    cfg.checkpoint.max_pending_batches = 1;
    let interval = cfg.checkpoint.interval;
    let h = start_prepared(
        cfg,
        test_options(),
        |log| {
            log.resume_errors
                .extend((0..10_000).map(|_| SourceError::retryable("scripted resume refusal")));
        },
        |runtime, _| {
            runtime
                .with_clock(Arc::clone(clock) as _)
                .with_stop_clock(Arc::clone(clock) as _)
        },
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
    assign_one_lane(&h, &[0..10, 10..20]);
    wait_until(HANG, "the ceiling pause", || {
        clock.advance(interval);
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    let resumes = || h.shared.lock().unwrap().resumes.len();
    wait_until(HANG, "the resume is retried", || {
        clock.advance(interval);
        resumes() >= 2
    });
    (h, interval)
}

/// A revoked lane's owed resume is dropped with the lane: the source gets no
/// call for a lane it has taken back.
#[test]
fn a_revoked_lane_gets_no_further_resume() {
    let clock = crate::clock::TestClock::frozen();
    let (h, interval) = a_lane_with_a_resume_owed(&clock);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revoke", || logged(&h, "revoke-delivered"));
    passes(&h, 3);
    let before = h.shared.lock().unwrap().resumes.len();
    assert!(before >= 2, "the fixture left a resume owed and retried");
    for _ in 0..3 {
        tick(&h, &clock, interval);
    }
    assert_eq!(h.shared.lock().unwrap().resumes.len(), before);
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// A retired lane's owed resume is dropped with the lane.
#[test]
fn a_retired_lane_gets_no_further_resume() {
    let clock = crate::clock::TestClock::frozen();
    let (h, interval) = a_lane_with_a_resume_owed(&clock);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(0)]));
    wait_until(HANG, "the retirement", || logged(&h, "retire-delivered"));
    passes(&h, 3);
    let before = h.shared.lock().unwrap().resumes.len();
    assert!(before >= 2, "the fixture left a resume owed and retried");
    for _ in 0..3 {
        tick(&h, &clock, interval);
    }
    assert_eq!(h.shared.lock().unwrap().resumes.len(), before);
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}
