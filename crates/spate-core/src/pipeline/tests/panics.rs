use super::*;
use crate::pipeline::driver::DriverExit;
use crate::pipeline::runtime::join_drivers;

/// A pipeline thread that panics in its `Shutdown` flush fails a run whose
/// drain otherwise completed, and still arrives at the drain's barrier. The
/// stop clock is frozen, so a run that waits for its deadline never returns.
#[test]
fn a_driver_panic_outside_the_batch_guard_fails_the_run() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_millis(100));
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, panicking_flush_chain);
    h.shutdown.trigger();
    assert_eq!(
        failure_of(h),
        (
            "driver-0".to_owned(),
            "operator chain panicked: the chain panicked in a flush".to_owned()
        )
    );
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_pipeline_state",
            &[("pipeline", pipeline_name.as_str()), ("state", "failed")],
        ),
        Some(1.0),
        "{rendered}"
    );
}

fn panicking_flush_chain(shared: Arc<ChainShared>, log: Arc<Mutex<SourceLog>>) -> FakeChain {
    FakeChain {
        shared,
        log,
        mode: ChainMode::PanicOnFlush,
        batches_seen: 0,
    }
}

/// Start a run over `mode_factory` on a frozen clock with no commit tick, and
/// return once its one thread has polled each of `lanes`. A run that waits for
/// a deadline never ends.
fn start_for_a_panic(
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
    lanes: Vec<LaneSpec>,
) -> (Harness, Arc<crate::clock::TestClock>) {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(REVOKE_DRAIN);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, mode_factory);
    let ids: Vec<u32> = lanes.iter().map(|l| l.id.0).collect();
    h.script.lock().unwrap().push_back(Script::Assign(lanes));
    for id in ids {
        wait_until(HANG, "the lane is polled", || polls_of(&h, id) >= 1);
    }
    (h, clock)
}

/// Hold the next poll of lane 0, and return the sender that lets it go.
fn hold_next_poll(h: &Harness) -> mpsc::Sender<()> {
    let (reached_tx, reached) = mpsc::channel();
    let (go_tx, go) = mpsc::channel();
    h.shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(0), (reached_tx, go));
    reached.recv_timeout(HANG).expect("the poll is held");
    go_tx
}

const LANE_POLL_PANIC: &str = "pipeline thread panicked: scripted panic in a lane's poll";

/// A panic in a flush the thread makes between batches ends the run, for the
/// flush of a commit hint, of a revocation and of a lull.
#[test]
fn a_panic_in_a_flush_between_batches_ends_the_run() {
    for flush in ["commit", "revocation", "lull"] {
        let (h, clock) = start_for_a_panic(
            panicking_flush_chain,
            vec![lane(0, 0, &[]), lane(1, 1, &[])],
        );
        let script = |event| h.script.lock().unwrap().push_back(event);
        match flush {
            "commit" => script(Script::CommitReady(vec![PartitionId(0)])),
            "revocation" => script(Script::Revoke(vec![LaneId(1)])),
            _ => clock.advance(test_options().idle_flush),
        }
        assert_eq!(
            failure_of(h),
            (
                "driver-0".to_owned(),
                "operator chain panicked: the chain panicked in a flush".to_owned()
            ),
            "{flush}"
        );
    }
}

/// A thread whose flush panicked polls nothing more, although its lane has
/// another batch.
#[test]
fn a_thread_reads_nothing_after_its_flush_panics() {
    let mut two = lane(0, 0, &[]);
    two.batches = vec![vec![(0, b"one".to_vec())], vec![(1, b"two".to_vec())]];
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(REVOKE_DRAIN);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let (reached_tx, reached) = mpsc::channel();
    let (go, go_rx) = mpsc::channel();
    let run_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        no_idle_flush(),
        move |log| {
            log.held_polls.insert(LaneId(0), (reached_tx, go_rx));
        },
        move |runtime, _| runtime.with_stop_clock(run_clock),
        panicking_flush_chain,
    );
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![two]));
    reached.recv_timeout(HANG).expect("the first poll is held");
    // The flush request is on the thread's channel before the poll returns the
    // first batch, so it is served before a second poll.
    hint(&h, PartitionId(0));
    go.send(()).unwrap();
    joined(&h);
    assert_eq!(polls_of(&h, 0), 1);
}

/// Panics as it finishes its first chunk, and writes no bytes for the rows it
/// had taken, as a columnar encoder that lost them does.
#[derive(Clone, Default)]
struct LosesRowsInAPanic {
    panicked: Arc<AtomicBool>,
}

impl ChunkEncoder<Owned<Vec<u8>>> for LosesRowsInAPanic {
    fn encode(
        &mut self,
        _: &crate::record::Record<Vec<u8>>,
        _: &mut bytes::BytesMut,
    ) -> Result<(), SinkError> {
        Ok(())
    }

    fn finish_chunk(&mut self, _: &mut bytes::BytesMut) -> Result<(), SinkError> {
        assert!(
            self.panicked.swap(true, Ordering::Relaxed),
            "scripted encoder panic"
        );
        Ok(())
    }
}

/// The stop's flush does not reach a chain that panicked, so a chunk whose
/// rows the encoder lost is never sent.
#[test]
fn a_chain_that_panicked_sends_nothing_more() {
    let encoder = LosesRowsInAPanic::default();
    let (h, mut chunks, _clock) =
        HoldsWait::default().start_encoding(encoder.clone(), no_idle_flush());
    let mut one = lane(0, 0, &[]);
    one.batches = vec![vec![(0, b"row".to_vec())]];
    let script = |event| h.script.lock().unwrap().push_back(event);
    script(Script::Assign(vec![one]));
    // The second poll follows the push of the first poll's batch.
    wait_until(HANG, "the batch is read", || polls_of(&h, 0) >= 2);
    script(Script::CommitReady(vec![PartitionId(0)]));
    joined(&h);
    assert!(encoder.panicked.load(Ordering::Relaxed));
    let sent = std::iter::from_fn(|| chunks.try_recv().ok()).map(|c| (c.rows, c.frame.len()));
    assert_eq!(sent.collect::<Vec<_>>(), []);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.final_watermarks, []);
}

/// A panic in a lane's poll ends the run, and the failure names the thread.
#[test]
fn a_panic_in_a_lane_poll_ends_the_run() {
    let (h, _clock) = start_for_a_panic(ok_chain, vec![lane(0, 0, &[]), lane(1, 1, &[])]);
    h.shared.lock().unwrap().panicking_polls.insert(LaneId(0));
    assert_eq!(
        failure_of(h),
        ("driver-0".to_owned(), LANE_POLL_PANIC.to_owned())
    );
}

/// A revocation of the lane whose poll panicked is answered, although the lane
/// is gone.
#[test]
fn a_revocation_of_a_lane_whose_poll_panicked_is_answered() {
    let (h, _clock) = start_for_a_panic(ok_chain, vec![lane(0, 0, &[]), lane(1, 1, &[])]);
    let go = hold_next_poll(&h);
    h.shared.lock().unwrap().panicking_polls.insert(LaneId(0));
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_for_revocation_wait(&h);
    go.send(()).unwrap();
    assert_eq!(failure_of(h).1, LANE_POLL_PANIC);
}

/// A revocation is answered for a lane that the thread is assigned and has not
/// taken in when it panics.
#[test]
fn a_revocation_of_a_lane_assigned_before_a_panic_is_answered() {
    let (h, _clock) = start_for_a_panic(ok_chain, vec![lane(0, 0, &[])]);
    let go = hold_next_poll(&h);
    h.shared.lock().unwrap().panicking_polls.insert(LaneId(0));
    let script = |event| h.script.lock().unwrap().push_back(event);
    script(Script::Add(vec![lane(2, 2, &[])]));
    script(Script::Revoke(vec![LaneId(2)]));
    wait_for_revocation_wait(&h);
    go.send(()).unwrap();
    assert_eq!(failure_of(h).1, LANE_POLL_PANIC);
}

/// A lane that panics as a revocation or a stop drops it fails the run, and
/// the thread still arrives at the barrier.
#[test]
fn a_panic_in_a_lane_drop_ends_the_run() {
    for stop in [false, true] {
        let (h, _clock) = start_for_a_panic(ok_chain, vec![lane(0, 0, &[]), lane(1, 1, &[])]);
        h.shared.lock().unwrap().panicking_drops.insert(LaneId(1));
        if stop {
            h.shutdown.trigger();
        } else {
            h.script
                .lock()
                .unwrap()
                .push_back(Script::Revoke(vec![LaneId(1)]));
        }
        assert_eq!(failure_of(h).1, LANE_DROP_PANIC, "stop: {stop}");
    }
}

/// Joining a pipeline thread that ended in a panic returns a failure that
/// names the thread.
#[test]
fn joining_a_thread_that_panicked_returns_its_failure() {
    let clock = crate::clock::TestClock::frozen();
    let handles = vec![
        crate::task::spawn_thread("ends", || DriverExit::Completed).unwrap(),
        crate::task::spawn_thread("panics", || -> DriverExit { panic!("scripted") }).unwrap(),
    ];
    let health = crate::admin::HealthState::new(2, crate::admin::HealthThresholds::default());
    let by = clock.now() + Duration::from_secs(1);
    let failure = join_drivers(handles, by, &*clock, &health).expect("a failure");
    assert_eq!(
        (failure.component.as_str(), failure.reason.as_str()),
        ("driver-1", "pipeline thread panicked as it stopped")
    );
}
