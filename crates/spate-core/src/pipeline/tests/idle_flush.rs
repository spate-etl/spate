use super::*;

/// Wait for the poll after `lane`'s one batch, which the driver makes only
/// once it has read the clock for that batch's lull.
fn through_batch(h: &Harness, lane: u32) {
    wait_until(HANG, "the poll after the batch", || polls_of(h, lane) >= 2);
}

/// The idle flush fires once a lull reaches `idle_flush` on the pipeline's
/// clock, and once per lull.
#[test]
fn idle_flush_fires_once_at_its_lull_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    let lull = Duration::from_secs(600);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let options = RuntimeOptions {
        idle_flush: lull,
        ..test_options()
    };
    let h = start_on_clock_with(cfg, options, &clock, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    through_batch(&h, 0);
    let lane_polls = |n: usize| {
        let target = polls_of(&h, 0) + n;
        wait_until(HANG, "lane polls", || polls_of(&h, 0) >= target);
    };

    clock.advance(lull - Duration::from_millis(1));
    lane_polls(3);
    assert_eq!(flush_calls(&h), 0, "the idle flush fired early");

    clock.advance(Duration::from_millis(1));
    wait_until(HANG, "the idle flush", || flush_calls(&h) == 1);

    clock.advance(lull);
    lane_polls(3);
    assert_eq!(flush_calls(&h), 1, "one idle flush per lull");
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// Start one pipeline thread on the pipeline clock `clock`, with an idle
/// flush after `lull`, no commit tick within the test's advances, and the
/// lanes in `finishing` reporting finished once they run dry.
fn start_idle_on_clock(
    clock: &Arc<crate::clock::TestClock>,
    lull: Duration,
    finishing: &[u32],
) -> Harness {
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let options = RuntimeOptions {
        idle_flush: lull,
        ..test_options()
    };
    let finishing: Vec<LaneId> = finishing.iter().map(|&id| LaneId(id)).collect();
    let clock = Arc::clone(clock);
    start_prepared(
        cfg,
        options,
        move |log| log.finishing.extend(finishing),
        move |runtime, _| runtime.with_clock(clock),
        ok_chain,
    )
}

/// Whether a thread flushes when the lull from a record on lane 0 reaches
/// `idle_flush`, with `sibling` reaching the thread from a new lane a millisecond
/// before that.
fn the_lull_ends_on_time_beside(sibling: Vec<(i64, Vec<u8>)>) -> bool {
    let clock = crate::clock::TestClock::frozen();
    let lull = Duration::from_secs(600);
    let h = start_idle_on_clock(&clock, lull, &[]);
    assign(&h, &[(0, 1)]);
    through_batch(&h, 0);
    let before = flush_calls(&h);
    clock.advance(lull - Duration::from_millis(1));
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: vec![sibling],
        }]));
    through_batch(&h, 1);
    clock.advance(Duration::from_millis(1));
    let seen = polls_of(&h, 1);
    wait_until(HANG, "the next pass", || polls_of(&h, 1) >= seen + 2);
    let flushed = flush_calls(&h) > before;
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
    flushed
}

/// A batch with no payloads gives the chain nothing to hold, so it leaves the lull
/// running, and what an earlier batch parked still flushes on time.
#[test]
fn a_batch_with_no_payload_leaves_the_lull_running() {
    assert!(the_lull_ends_on_time_beside(no_payload_batch(9)));
}

/// A record restarts the lull, so the flush waits for a lull after it.
#[test]
fn a_record_restarts_the_lull() {
    assert!(!the_lull_ends_on_time_beside(vec![(0, vec![0u8; 8])]));
}

/// A thread whose every lane is finished flushes once its lull reaches
/// `idle_flush` on the pipeline's clock.
#[test]
fn a_finished_thread_flushes_at_its_lull_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    let lull = Duration::from_secs(600);
    let h = start_idle_on_clock(&clock, lull, &[0]);
    assign(&h, &[(0, 1)]);
    wait_until(HANG, "the lane finishes", || polls_of(&h, 0) == 2);
    let flushed = flush_calls(&h);
    clock.advance(lull);
    wait_until(HANG, "the idle flush", || flush_calls(&h) > flushed);
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}

/// A thread left with no lanes flushes once its lull reaches `idle_flush` on
/// the pipeline's clock.
#[test]
fn a_thread_with_no_lanes_flushes_at_its_lull_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    let lull = Duration::from_secs(600);
    let h = start_idle_on_clock(&clock, lull, &[]);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    // The commit after the revocation follows the drain's own flush.
    wait_until(HANG, "the revocation commits", || {
        committed_after_revoke(&h)
    });
    let flushed = flush_calls(&h);
    clock.advance(lull);
    wait_until(HANG, "the idle flush", || flush_calls(&h) > flushed);
    h.shutdown.trigger();
    h.join.join().unwrap().unwrap();
}
