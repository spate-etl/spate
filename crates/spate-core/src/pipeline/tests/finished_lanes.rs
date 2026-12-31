use super::*;

/// Options whose lane-poll and idle-flush waits outlast any test, so a
/// parked thread turns only on the control messages a test sends.
fn parked_options() -> RuntimeOptions {
    RuntimeOptions {
        poll_timeout: Duration::from_secs(3600),
        idle_flush: Duration::from_secs(3600),
        ..test_options()
    }
}

/// One pipeline thread whose `finishing` lanes report `finished` from the
/// empty poll after their last batch, with no commit tick or drain deadline
/// inside the test.
fn start_finishing(
    options: RuntimeOptions,
    max_pending_batches: Option<usize>,
    finishing: &[u32],
    mode: impl Fn() -> ChainMode + Send + 'static,
) -> Harness {
    let mut cfg = unhurried_config();
    cfg.checkpoint.interval = Duration::from_secs(3600);
    if let Some(limit) = max_pending_batches {
        cfg.checkpoint.max_pending_batches = limit;
    }
    let finishing: Vec<LaneId> = finishing.iter().map(|&id| LaneId(id)).collect();
    start_prepared(
        cfg,
        options,
        move |log| log.finishing.extend(finishing),
        |runtime, _| runtime,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: mode(),
            batches_seen: 0,
        },
    )
}

fn finished_calls(h: &Harness) -> usize {
    h.shared.lock().unwrap().finished_calls.values().sum()
}

/// Wake the parked thread `times` times with a `CommitReady` for partition
/// 0, each answered by the `FlushNow` it sends, and return the flushes the
/// wakes added.
fn wake(h: &Harness, times: usize) -> usize {
    let before = flush_calls(h);
    for i in 1..=times {
        h.script
            .lock()
            .unwrap()
            .push_back(Script::CommitReady(vec![PartitionId(0)]));
        wait_until(HANG, "the thread serves the wake", || {
            flush_calls(h) >= before + i
        });
    }
    flush_calls(h) - before
}

fn shut_down(h: Harness) {
    h.shutdown.trigger();
    wait_until(HANG, "the driver exits", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// Pins that a thread whose lanes have all finished stops polling them and
/// parks on its control channel, serving each `FlushNow` from the park.
/// Regression for #1478.
#[test]
fn a_thread_whose_lanes_are_all_finished_parks() {
    let h = start_finishing(parked_options(), None, &[0, 1], || ChainMode::Ok);
    assign(&h, &[(0, 1), (1, 1)]);
    wait_until(HANG, "both lanes finish", || {
        polls_of(&h, 0) == 2 && polls_of(&h, 1) == 2
    });
    let calls = finished_calls(&h);
    let wakes = wake(&h, 5);
    let asked = finished_calls(&h) - calls;
    assert!(wakes >= 5, "{wakes} wakes");
    // Each wake turns the loop at least once and parks again within a pass.
    assert!(
        (wakes..=2 * wakes + 2).contains(&asked),
        "{asked} reads over {wakes} wakes"
    );
    assert_eq!((polls_of(&h, 0), polls_of(&h, 1)), (2, 2));
    shut_down(h);
}

/// Pins that a finished lane is not polled again while a sibling on its
/// thread still produces, and that the sibling is never handed a blocking
/// timeout while it has data.
#[test]
fn a_finished_lane_is_skipped_while_its_sibling_flows() {
    let h = start_finishing(parked_options(), None, &[0], || ChainMode::Ok);
    assign(&h, &[(0, 1), (1, 50)]);
    wait_until(HANG, "every batch is consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 510
    });
    assert_eq!(polls_of(&h, 0), 2);
    let log = h.shared.lock().unwrap();
    let flowing_polls: Vec<Duration> = log
        .lane_polls
        .iter()
        .filter(|(l, _)| *l == LaneId(1))
        .map(|(_, t)| *t)
        .take(50)
        .collect();
    drop(log);
    assert!(
        flowing_polls.iter().all(Duration::is_zero),
        "{flowing_polls:?}"
    );
    shut_down(h);
}

/// Pins that a finished lane does not stop an empty sibling's pass from
/// reaching the blocking poll timeout.
#[test]
fn a_finished_lane_beside_an_empty_one_lets_the_pass_block() {
    let h = start_finishing(test_options(), None, &[0], || ChainMode::Ok);
    assign(&h, &[(0, 0), (1, 0)]);
    wait_until(HANG, "the empty lane is polled 20 times", || {
        polls_of(&h, 1) >= 20
    });
    assert_eq!(polls_of(&h, 0), 1);
    let log = h.shared.lock().unwrap();
    let timeouts: Vec<Duration> = log
        .lane_polls
        .iter()
        .filter(|(l, _)| *l == LaneId(1))
        .skip(1)
        .map(|(_, t)| *t)
        .collect();
    drop(log);
    assert!(
        timeouts.iter().all(|t| *t == test_options().poll_timeout),
        "{timeouts:?}"
    );
    shut_down(h);
}

/// Pins that a thread whose lanes are each gated or finished parks, and that
/// the gated lane flows again once its acknowledgments retire.
#[test]
fn a_finished_lane_beside_a_gated_one_parks() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let (held_c, release_c) = (Arc::clone(&held), Arc::clone(&release));
    let h = start_finishing(parked_options(), Some(3), &[1], move || {
        ChainMode::HoldAcks {
            held: Arc::clone(&held_c),
            release: Arc::clone(&release_c),
        }
    });
    assign(&h, &[(0, 6), (1, 0)]);
    wait_until(HANG, "the gate closes and the empty lane finishes", || {
        held.lock().unwrap().len() == 3 && polls_of(&h, 1) == 1
    });
    let calls = finished_calls(&h);
    let wakes = wake(&h, 5);
    let asked = finished_calls(&h) - calls;
    assert!(wakes >= 5, "{wakes} wakes");
    // Each wake turns the loop at least once and parks again within a pass.
    assert!(
        (wakes..=2 * wakes + 2).contains(&asked),
        "{asked} reads over {wakes} wakes"
    );
    assert_eq!(polls_of(&h, 1), 1);
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wake(&h, 1);
    wait_until(HANG, "the gated lane drains", || {
        h.chain.consumed.load(Ordering::Relaxed) == 60
    });
    shut_down(h);
}

/// Pins that a thread parked on its finished lanes still flushes its chain
/// once its lull outlasts the idle flush, so the tail's acknowledgments
/// resolve.
#[test]
fn a_finished_thread_still_flushes_its_tail_when_idle() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let held_c = Arc::clone(&held);
    let h = start_finishing(test_options(), None, &[0], move || {
        ChainMode::HoldAcksUntilFlush {
            held: Arc::clone(&held_c),
        }
    });
    assign(&h, &[(0, 1)]);
    wait_until(HANG, "the tail is flushed", || {
        polls_of(&h, 0) == 2 && held.lock().unwrap().is_empty() && flush_calls(&h) >= 1
    });
    assert_eq!(polls_of(&h, 0), 2);
    shut_down(h);
}

/// Pins that a thread parked on a finished lane takes a lane handed to it.
#[test]
fn a_finished_thread_takes_a_new_lane() {
    let h = start_finishing(parked_options(), None, &[0], || ChainMode::Ok);
    assign(&h, &[(0, 1)]);
    wait_until(HANG, "the lane finishes", || polls_of(&h, 0) >= 2);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: tens(1),
        }]));
    wait_until(HANG, "the new lane is read", || {
        h.chain.consumed.load(Ordering::Relaxed) == 20
    });
    shut_down(h);
}

/// Pins that a thread parked on a finished lane stops it on a revocation and
/// arrives at the revocation's barrier.
#[test]
fn a_finished_thread_stops_a_revoked_lane() {
    let h = start_finishing(parked_options(), None, &[0], || ChainMode::Ok);
    assign(&h, &[(0, 1)]);
    wait_until(HANG, "the lane finishes", || polls_of(&h, 0) >= 2);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revocation commits", || {
        logged(&h, "revoke-delivered")
            && h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    shut_down(h);
}

/// Pins that a thread parked on a finished lane drops it when it retires.
#[test]
fn a_finished_thread_drops_a_retired_lane() {
    let h = start_finishing(parked_options(), None, &[0], || ChainMode::Ok);
    h.shared.lock().unwrap().log_lane_drops = true;
    assign(&h, &[(0, 1)]);
    wait_until(HANG, "the lane finishes", || polls_of(&h, 0) >= 2);
    wake(&h, 1);
    wait_until(HANG, "partition 0 commits", || {
        h.shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(0)]));
    wait_until(HANG, "the lane is dropped", || logged(&h, "lane-dropped"));
    shut_down(h);
}

/// Wait for a `poll_events` call after this one. The messages of every event
/// delivered before this call are then on the threads' control channels.
#[track_caller]
fn wait_for_a_later_event_poll(h: &Harness, what: &str) {
    let calls = h.shared.lock().unwrap().poll_timeouts.len();
    wait_until(HANG, what, || {
        h.shared.lock().unwrap().poll_timeouts.len() > calls
    });
}

/// Pins that a lane-set change between skipped lanes does not carry the skip
/// streak into the smaller rotation and park the thread while a sibling lane
/// still holds batches.
#[test]
fn a_retire_between_skips_does_not_park_a_flowing_thread() {
    let h = start_finishing(parked_options(), None, &[0, 1, 2], || ChainMode::Ok);
    let (reached_tx, reached_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    h.shared.lock().unwrap().finished_hook = Some(FinishedHook {
        polled: LaneId(3),
        after: LaneId(0),
        lane: LaneId(1),
        reached: reached_tx,
        go: go_rx,
    });
    // The thread is held inside its first poll until every other lane is on
    // its control channel, so it takes them in one pass and holds the lanes in
    // the order 0, 1, 2, 3.
    let (polling_tx, polling_rx) = mpsc::channel();
    let (poll_tx, poll_rx) = mpsc::channel();
    h.shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(0), (polling_tx, poll_rx));
    assign(&h, &[(0, 1)]);
    polling_rx.recv_timeout(HANG).unwrap();
    for (id, count) in [(1, 1), (2, 1), (3, 200)] {
        h.script
            .lock()
            .unwrap()
            .push_back(Script::Add(vec![LaneSpec {
                id: LaneId(id),
                partition: PartitionId(id),
                batches: tens(count),
            }]));
    }
    wait_until(HANG, "every lane is delivered", || {
        h.script.lock().unwrap().is_empty()
    });
    wait_for_a_later_event_poll(&h, "the last lane is sent to the thread");
    poll_tx.send(()).unwrap();
    // The driver is inside lane 1's read straight after skipping finished
    // lane 0, so the streak counts lane 0. Finished lane 2 comes before
    // lane 3, so a streak carried over the retire parks the thread at lane 2.
    reached_rx.recv_timeout(HANG).unwrap();
    assert!(h.chain.consumed.load(Ordering::Relaxed) < 2030);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Retire(vec![LaneId(0)]));
    wait_until(HANG, "the retire is delivered", || {
        logged(&h, "retire-delivered")
    });
    wait_for_a_later_event_poll(&h, "the retire is sent to the thread");
    go_tx.send(()).unwrap();
    wait_until(HANG, "lane 3 is read to its end", || {
        h.chain.consumed.load(Ordering::Relaxed) == 2030
    });
    shut_down(h);
}

/// Pins that a thread parked on its finished lanes reads a lane added after
/// a wake, so the pass after each park starts its skip count afresh.
#[test]
fn a_lane_added_after_a_wake_is_read() {
    let h = start_finishing(parked_options(), None, &[0, 1], || ChainMode::Ok);
    assign(&h, &[(0, 1), (1, 1)]);
    wait_until(HANG, "both lanes finish", || {
        polls_of(&h, 0) == 2 && polls_of(&h, 1) == 2
    });
    wake(&h, 1);
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![LaneSpec {
            id: LaneId(2),
            partition: PartitionId(2),
            batches: tens(1),
        }]));
    wait_until(HANG, "the new lane is read", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    shut_down(h);
}
