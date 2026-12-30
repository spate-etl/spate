//! Runtime integration tests over scripted fakes: a controllable Source
//! with real `AckIssuer` plumbing, a counting chain, and a mock sink
//! bundle. The Checkpointer, DrainBarrier, and WatermarkController in the
//! loop are the real implementations.

#![expect(
    clippy::disallowed_methods,
    reason = "each test joins its pipeline thread, and its io tasks end when the io runtime drops"
)]

use super::fakes::*;
use super::*;
use crate::clock::tokio::{Stopwatch as IoStopwatch, SystemClock as IoSystemClock};
use crate::clock::{Clock as _, Stopwatch, SystemClock};
use crate::config::{ConfigError, PipelineConfig, SectionPath};
use crate::deser::Owned;
use crate::error::{ErrorClass, SinkError, SourceError};
use crate::feed::memory::MemoryFeed;
use crate::framing::FramingContract;
use crate::metrics::names;
use crate::ops::tests::{VecEncoder, drain_rows};
use crate::ops::{PushOutcome, RunnableChain, sealed::Sealed};
use crate::pipeline::controller::{wait_barrier, wait_drivers};
use crate::pipeline::driver::DriverExit;
use crate::pipeline::runtime::{
    PipelineRuntime, Spawn, default_thread_count, join_drivers, metrics_settings,
};
use crate::record::PartitionId;
use crate::sink::{ChunkEncoder, EncodedChunk, shard_queues};
use crate::source::{LaneId, Source, SourceCtx, SourceEvent};
use spate_test::{HANG, LogCapture, MetricSample, capture_logs, wait_until};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc::Receiver as IoReceiver;
use tokio::sync::oneshot;

fn test_sink() -> (SinkRuntime, Arc<AtomicBool>) {
    test_sink_recording(Arc::default(), None)
}

/// [`test_sink`], recording the budget each drain is given into `budgets`, and
/// holding the drain as [`SourceLog::held_drain`] says when `held` is set.
fn test_sink_recording(
    budgets: Arc<Mutex<Vec<Duration>>>,
    held: Option<(mpsc::Sender<()>, oneshot::Receiver<()>)>,
) -> (SinkRuntime, Arc<AtomicBool>) {
    let (queues, receivers) = shard_queues(1, 8);
    let drained = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&drained);
    let drain: super::SinkDrainFn = Box::new(move |budget| {
        budgets.lock().unwrap().push(budget);
        Box::pin(async move {
            let _receivers = receivers;
            if let Some((started, go)) = held {
                let _ = started.send(());
                let _ = go.await;
            }
            flag.store(true, Ordering::Relaxed);
            DrainReport::default()
        })
    });
    (
        SinkRuntime {
            queues: vec![queues],
            drain,
            readiness: crate::sink::Readiness::default(),
            checks: Vec::new(),
            failures: SinkFailures::new(),
        },
        drained,
    )
}

struct Harness {
    /// The pipeline's in-flight budget, cloned before the runtime takes it.
    /// A test charges it directly, with no sink involved.
    budget: Arc<crate::backpressure::InflightBudget>,
    shared: Arc<Mutex<SourceLog>>,
    script: Arc<Mutex<VecDeque<Script>>>,
    chain: Arc<ChainShared>,
    drained: Arc<AtomicBool>,
    /// The register the runtime reads; a test records into it in place of a
    /// sink worker.
    sink_failures: SinkFailures,
    shutdown: super::runtime::ShutdownHandle,
    /// Every line at INFO and above that `run` logged on its own thread and
    /// on the pipeline threads it spawned.
    logs: LogCapture,
    /// The budget each sink drain was given.
    sink_budgets: Arc<Mutex<Vec<Duration>>>,
    join: std::thread::JoinHandle<Result<ExitReport, super::runtime::StartError>>,
}

fn start(
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_with_config(test_config(1), mode_factory)
}

fn start_with_config(
    config: PipelineConfig,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_with_options(config, test_options(), mode_factory)
}

fn start_with_options(
    config: PipelineConfig,
    options: RuntimeOptions,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_with(config, options, |runtime| runtime, mode_factory)
}

/// [`start_with_options`], with `customize` applied to the assembled runtime
/// before it runs.
fn start_with(
    config: PipelineConfig,
    options: RuntimeOptions,
    customize: impl FnOnce(PipelineRuntime<FakeSource>) -> PipelineRuntime<FakeSource>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_prepared(
        config,
        options,
        |_| {},
        |runtime, _| customize(runtime),
        mode_factory,
    )
}

/// [`start_with`], with `prepare` run on the source's log before `run`
/// starts, for settings `run` reads at startup.
fn start_prepared(
    config: PipelineConfig,
    options: RuntimeOptions,
    prepare: impl FnOnce(&mut SourceLog),
    customize: impl FnOnce(PipelineRuntime<FakeSource>, &SharedLog) -> PipelineRuntime<FakeSource>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_chains(
        config,
        options,
        prepare,
        customize,
        move |_thread, cs, log| Box::new(mode_factory(cs, log)),
    )
}

/// [`start_prepared`] with a chain factory that sees the thread index and
/// returns any chain.
fn start_chains(
    config: PipelineConfig,
    options: RuntimeOptions,
    prepare: impl FnOnce(&mut SourceLog),
    customize: impl FnOnce(PipelineRuntime<FakeSource>, &SharedLog) -> PipelineRuntime<FakeSource>,
    chain_factory: impl Fn(usize, Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> Box<dyn RunnableChain>
    + Send
    + 'static,
) -> Harness {
    let (source, shared, script) = FakeSource::new();
    prepare(&mut shared.lock().unwrap());
    let chain_shared = Arc::new(ChainShared::default());
    let sink_budgets = Arc::new(Mutex::new(Vec::new()));
    let (sink, drained) = test_sink_recording(
        Arc::clone(&sink_budgets),
        shared.lock().unwrap().held_drain.take(),
    );
    let sink_failures = sink.failures.clone();
    let budget = Arc::new(crate::backpressure::InflightBudget::new());
    let budget_for_test = Arc::clone(&budget);
    let cs = Arc::clone(&chain_shared);
    let log = Arc::clone(&shared);
    // Captured from the assembly on, so the admin server's bind line is read
    // as a test reads it from a `from_config` caller.
    let logs = LogCapture::new();
    let (_metrics, io, assembled) = logs
        .during(tracing::Level::INFO, || super::builder::assemble(&config))
        .expect("the test config assembles");
    let runtime = PipelineRuntime::new(
        config,
        source,
        move |thread| chain_factory(thread, Arc::clone(&cs), Arc::clone(&log)),
        sink,
        budget,
        io,
        assembled,
    )
    .with_options(options);
    let runtime = customize(runtime, &shared);
    let shutdown = runtime.shutdown_handle();
    let run_logs = logs.clone();
    let join = std::thread::spawn(move || run_logs.during(tracing::Level::INFO, || runtime.run()));
    Harness {
        budget: budget_for_test,
        shared,
        script,
        chain: chain_shared,
        drained,
        sink_failures,
        shutdown,
        logs,
        sink_budgets,
        join,
    }
}

/// A runtime over the parts [`assemble`](super::builder::assemble) starts
/// for `config`, as [`Pipeline::into_runtime`](super::Pipeline::into_runtime)
/// builds one.
fn assembled_runtime<S: crate::source::Source + 'static>(
    config: PipelineConfig,
    source: S,
    chains: impl FnMut(usize) -> Box<dyn RunnableChain> + Send + 'static,
    sink: SinkRuntime,
    budget: Arc<crate::backpressure::InflightBudget>,
) -> PipelineRuntime<S> {
    let (_metrics, io, assembled) =
        super::builder::assemble(&config).expect("the test config assembles");
    PipelineRuntime::new(config, source, chains, sink, budget, io, assembled)
}

fn assign_one_lane(h: &Harness, ranges: &[std::ops::Range<i64>]) {
    assign_one_lane_scripted(h, batches(ranges));
}

/// [`assign_one_lane`] with its batches written out.
fn assign_one_lane_scripted(h: &Harness, scripted: Vec<Vec<(i64, Vec<u8>)>>) {
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: scripted,
        }]));
}

/// [`start_prepared`] with `clock` as both the pipeline clock and the stop
/// clock, and `customize` applied after.
fn start_on_clock(
    config: PipelineConfig,
    clock: &Arc<crate::clock::TestClock>,
    customize: impl FnOnce(PipelineRuntime<FakeSource>) -> PipelineRuntime<FakeSource>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    start_on_clock_with(config, test_options(), clock, customize, mode_factory)
}

/// [`start_on_clock`] with `options`.
fn start_on_clock_with(
    config: PipelineConfig,
    options: RuntimeOptions,
    clock: &Arc<crate::clock::TestClock>,
    customize: impl FnOnce(PipelineRuntime<FakeSource>) -> PipelineRuntime<FakeSource>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    let clock = Arc::clone(clock);
    start_prepared(
        config,
        options,
        |_| {},
        move |runtime, _| {
            customize(
                runtime
                    .with_clock(Arc::clone(&clock) as _)
                    .with_stop_clock(clock),
            )
        },
        mode_factory,
    )
}

/// The controller's passes so far, one `poll_events` call each.
fn controller_passes(h: &Harness) -> usize {
    h.shared.lock().unwrap().poll_timeouts.len()
}

/// Wait for `n` more controller passes.
fn passes(h: &Harness, n: usize) {
    let target = controller_passes(h) + n;
    wait_until(HANG, "controller passes", || controller_passes(h) >= target);
}

/// Advance `clock` by `by` and wait for the commit tick it fires: the tick's
/// `FlushNow` reaching the chain, and the controller finishing that pass.
fn tick(h: &Harness, clock: &crate::clock::TestClock, by: Duration) {
    let flushed = flush_calls(h);
    let target = controller_passes(h) + 2;
    clock.advance(by);
    wait_until(HANG, "the commit tick", || {
        flush_calls(h) > flushed && controller_passes(h) >= target
    });
}

// ---------------------------------------------------------------- tests --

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

/// A batch that can never unblock must not hold shutdown hostage until the
/// barrier deadline. The driver's retry loop observes the shutdown flag,
/// abandons the batch (failing its acknowledgment so the data replays),
/// and exits promptly. The stop clock is frozen, so a run that waits for the
/// drain deadline never returns.
#[test]
fn shutdown_during_permanently_blocked_batch_exits_promptly_and_fails_the_batch() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_stop_clock(crate::clock::TestClock::frozen()),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::BlockForever,
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    // A block pauses the lane, so the driver is inside its retry loop.
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.shutdown.trigger();
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    // The abandoned batch's offsets never became committable. Nothing was
    // consumed, so no watermark advanced and no commit happened.
    assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 0);
    let log = h.shared.lock().unwrap();
    assert!(
        log.committed.is_empty(),
        "a blocked, abandoned batch must not commit: {:?}",
        log.committed
    );
}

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

/// Lane 0 on partition 0 and lane 1 on partition 1, one batch each, both
/// committed. Returns once the source has both commits.
fn two_committed_partitions(h: &Harness) {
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
    wait_until(HANG, "both partitions commit", || {
        let shared = h.shared.lock().unwrap();
        shared.committed.get(&PartitionId(0)) == Some(&10)
            && shared.committed.get(&PartitionId(1)) == Some(&5)
    });
}

fn logged(h: &Harness, entry: &str) -> bool {
    h.shared.lock().unwrap().log.iter().any(|e| e == entry)
}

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

fn ok_harness() -> Harness {
    start(|shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    })
}

fn revoke_and_wait(h: &Harness, lanes: Vec<LaneId>) {
    let flushes = h.shared.lock().unwrap().flush_commits_calls;
    h.script.lock().unwrap().push_back(Script::Revoke(lanes));
    wait_until(HANG, "revocation processed", || {
        logged(h, "revoke-delivered") && h.shared.lock().unwrap().flush_commits_calls > flushes
    });
}

fn lane(id: u32, partition: u32, ranges: &[std::ops::Range<i64>]) -> LaneSpec {
    LaneSpec {
        id: LaneId(id),
        partition: PartitionId(partition),
        batches: batches(ranges),
    }
}

fn wait_committed(h: &Harness, partition: u32, at: i64) {
    wait_until(HANG, "the partition commits", || {
        h.shared
            .lock()
            .unwrap()
            .committed
            .get(&PartitionId(partition))
            == Some(&at)
    });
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

/// Start a one-thread run named `name` on the Prometheus exporter, with a
/// chain that acknowledges what it takes.
fn start_measured(name: &str) -> (Harness, crate::metrics::MetricsHandle) {
    let mut cfg = unhurried_config();
    cfg.pipeline.name = name.into();
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: false,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    (h, handle)
}

/// The `spate_checkpoint_commit_flushes_total` value for one pipeline and
/// outcome.
fn flushes_counter(rendered: &str, pipeline_name: &str, outcome: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::CHECKPOINT_COMMIT_FLUSHES_TOTAL,
        &[("pipeline", pipeline_name), ("outcome", outcome)],
    )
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

/// The `spate_checkpoint_commits_total` value for one pipeline and outcome.
fn commits_counter(rendered: &str, pipeline_name: &str, outcome: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::CHECKPOINT_COMMITS_TOTAL,
        &[("pipeline", pipeline_name), ("outcome", outcome)],
    )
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

/// The I/O runtime the builder hands over is the one `run()` uses (tasks
/// land on its worker threads), and `run()` shuts it down on exit.
#[test]
fn the_given_io_runtime_is_used_and_shut_down_by_run() {
    let cfg = test_config(1);
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");

    // A parked task holding a drop guard: only a runtime shutdown drops it.
    struct SetOnDrop(Arc<AtomicBool>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let runtime_shut_down = Arc::new(AtomicBool::new(false));
    let guard = SetOnDrop(Arc::clone(&runtime_shut_down));
    io.spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });

    // A sink drain that records which runtime executes spawned work.
    let (queues, receivers) = shard_queues(1, 8);
    let drain_worker: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&drain_worker);
    let drain: super::SinkDrainFn = Box::new(move |_budget| {
        Box::pin(async move {
            let _receivers = receivers;
            let name = tokio::spawn(async { std::thread::current().name().map(String::from) })
                .await
                .expect("probe task");
            *seen.lock().unwrap() = name;
            DrainReport::default()
        })
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness::default(),
        checks: Vec::new(),
        failures: SinkFailures::new(),
    };

    let (source, _shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let log = Arc::new(Mutex::new(SourceLog::default()));
    let cs = Arc::clone(&chain_shared);
    let runtime = PipelineRuntime::new(
        cfg,
        source,
        move |_thread| {
            Box::new(FakeChain {
                shared: Arc::clone(&cs),
                log: Arc::clone(&log),
                mode: ChainMode::Ok,
                batches_seen: 0,
            }) as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
        io,
        assembled,
    )
    .with_options(test_options());
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    shutdown.trigger();
    let report = join.join().unwrap().unwrap();

    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        drain_worker.lock().unwrap().as_deref(),
        Some("spate-io"),
        "drain-spawned work must run on the given runtime"
    );
    assert!(
        runtime_shut_down.load(Ordering::Relaxed),
        "run() must shut the given runtime down on exit"
    );
}

/// A startup step that fails after the driver threads spawn (here, the
/// controller thread's) stops every driver, which flushes its chain, and
/// returns the error, never leaking the running driver threads.
#[test]
fn startup_error_after_driver_spawn_stops_drivers_and_returns_err() {
    let h = start_with(
        test_config(2),
        test_options(),
        |runtime| runtime.refusing_spawn(Spawn::Controller),
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    joined(&h);
    let flushes = flush_calls(&h);
    let result = h.join.join().unwrap();
    assert!(
        matches!(result, Err(StartError::Io(_))),
        "expected StartError::Io, got {result:?}"
    );
    assert_eq!(flushes, 2, "each pipeline thread must take its shutdown");
}

/// The text of the `StartError::Config` a run returns before its source
/// opens. Waits for the run under a deadline, so a run that opens the source
/// and keeps going fails the test there.
fn config_error_before_open(h: Harness) -> String {
    wait_until(HANG, "run() to return", || h.join.is_finished());
    let result = h.join.join().unwrap();
    let Err(err @ StartError::Config(_)) = result else {
        panic!("expected StartError::Config, got {result:?}");
    };
    assert!(!h.shared.lock().unwrap().opened, "the source must not open");
    err.to_string()
}

fn ok_chain(shared: Arc<ChainShared>, log: Arc<Mutex<SourceLog>>) -> FakeChain {
    FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    }
}

fn feed_section(yaml: &str) -> Option<crate::config::FeedSection> {
    Some(serde_yaml::from_str(yaml).expect("section"))
}

/// A run whose `max_records` is zero is refused before its source opens.
/// Regression for #1717.
#[test]
fn zero_max_records_is_refused_at_start() {
    let options = RuntimeOptions {
        max_records: 0,
        ..test_options()
    };
    let h = start_with_options(test_config(1), options, ok_chain);
    let err = config_error_before_open(h);
    assert_eq!(
        err,
        "invalid configuration: `RuntimeOptions::max_records` must be at least 1"
    );
}

/// A chain that records each framing contract it is asked to accept,
/// refuses `refuse`, and flags its own drop.
struct FramingChain {
    refuse: Option<FramingContract>,
    asked: Arc<Mutex<Vec<FramingContract>>>,
    dropped: Arc<AtomicBool>,
}

impl Sealed for FramingChain {}

impl RunnableChain for FramingChain {
    fn push_batch<'buf>(
        &mut self,
        _batch: &mut dyn crate::source::PayloadBatch<'buf>,
        _from: usize,
    ) -> PushOutcome {
        PushOutcome::Done
    }

    fn flush(&mut self) -> PushOutcome {
        PushOutcome::Done
    }

    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        self.asked.lock().unwrap().push(source);
        if self.refuse == Some(source) {
            return Err(SectionPath::deserializer("probe").error("frames each payload"));
        }
        Ok(())
    }
}

impl Drop for FramingChain {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Relaxed);
    }
}

/// A chain whose deserializer refuses the source's framing stops the run
/// before the source opens and before any driver holds a chain.
#[test]
fn a_chain_that_refuses_the_source_framing_stops_the_start() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let dropped: Vec<Arc<AtomicBool>> = (0..3).map(|_| Arc::default()).collect();
    let (a, d) = (Arc::clone(&asked), dropped.clone());
    let h = start_chains(
        test_config(3),
        test_options(),
        |_| {},
        |runtime, _| runtime,
        move |thread, _, _| {
            Box::new(FramingChain {
                refuse: (thread == 1).then_some(FramingContract::PerRecord),
                asked: Arc::clone(&a),
                dropped: Arc::clone(&d[thread]),
            })
        },
    );
    let err = config_error_before_open(h);
    assert_eq!(err, "deserializer.probe: frames each payload");
    assert_eq!(
        *asked.lock().unwrap(),
        [FramingContract::PerRecord, FramingContract::PerRecord],
        "threads 0 and 1 are asked, and the refusal stops before thread 2"
    );
    assert!(
        dropped[0].load(Ordering::Relaxed),
        "the chain built before the refusal is dropped, never handed to a driver"
    );
}

/// The contract a chain is asked about is the one the source reports.
#[test]
fn each_chain_is_asked_about_the_source_contract() {
    let asked = Arc::new(Mutex::new(Vec::new()));
    let a = Arc::clone(&asked);
    let h = start_chains(
        test_config(1),
        test_options(),
        |log| log.framing = Some(FramingContract::WholePayload),
        |runtime, _| runtime,
        move |_, _, _| {
            Box::new(FramingChain {
                refuse: Some(FramingContract::PerRecord),
                asked: Arc::clone(&a),
                dropped: Arc::default(),
            })
        },
    );
    h.shutdown.trigger();
    let report = h
        .join
        .join()
        .unwrap()
        .expect("a whole-payload source starts");
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(*asked.lock().unwrap(), [FramingContract::WholePayload]);
}

/// A chain `run` builds binds its metric handles to the recorder `run`
/// installs, when nothing installed one before.
#[test]
fn a_chain_built_by_run_records_through_the_recorder_run_installs() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let settings = metrics_settings(&cfg);
    let pipeline_name = cfg.pipeline.name.clone();
    let chain_name = pipeline_name.clone();
    let h = start_chains(
        cfg,
        test_options(),
        |_| {},
        |runtime, _| runtime,
        move |_, _, _| {
            let (queues, _receivers) = shard_queues(1, 8);
            crate::ops::chain_owned(crate::deser::BytesPassthrough, chain_name.clone(), "main")
                .sink(
                    VecEncoder,
                    crate::sink::KeyHashRouter,
                    crate::ops::ChunkConfig::default(),
                    queues,
                    Arc::new(crate::backpressure::InflightBudget::new()),
                )
                .build()
        },
    );
    h.shutdown.trigger();
    h.join.join().unwrap().expect("run");
    let rendered = super::runtime::install_or_reuse(&settings)
        .expect("the recorder run installed")
        .render();
    assert!(
        !spate_test::metric_series(
            &rendered,
            names::DESER_RECORDS_TOTAL,
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "main.deserializer")
            ],
        )
        .is_empty(),
        "rendered:\n{rendered}"
    );
}

/// Pins that the runtime hands a `feed:` section to the source, whose default
/// `configure_feed` refuses it before the source opens.
#[test]
fn a_source_without_a_feed_rejects_the_feed_section() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("reads no feed"), "{err}");
}

/// Pins that `run` refuses a `location` on the in-process feed it builds,
/// before the source is offered the section.
#[test]
fn a_memory_feed_with_a_location_is_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(
        err.contains("`feed.location`") && err.contains("`memory`"),
        "{err}"
    );
    assert!(
        !err.contains("s3://ops"),
        "the location must not print: {err}"
    );
}

/// Pins the defaults `spate-core` owns for the `feed:` section: no key set
/// leaves the source's own default in force, a bounded job settles for five
/// minutes, the in-process feed dead-letters a unit on its tenth failed
/// delivery, and a stop reserves five seconds of the 25 s drain. The SQS,
/// Kafka and S3 defaults are pinned in their crates.
#[test]
fn the_feed_section_defaults() {
    use crate::feed::Feed;

    for yaml in ["memory: {}", "sqs: {}"] {
        let section = feed_section(yaml).expect("section");
        assert_eq!(section.units_held, None, "{yaml}");
        assert_eq!(section.attempt_cap, None, "{yaml}");
        assert_eq!(section.location, None, "{yaml}");
        assert_eq!(section.settling_window, None, "{yaml}");
        assert_eq!(
            section.settling_window_or_default(),
            Duration::from_secs(300),
            "{yaml}"
        );
    }

    let section = feed_section("memory: {}").expect("section");
    let feed = MemoryFeed::from_section(&section).expect("feed");
    drop(feed.publish(crate::feed::Unit::new("poison", b"poison".to_vec())));
    // The cap is written out: a loop bound read from the constant would
    // follow a changed cap.
    for attempt in 1..=10 {
        let delivery = feed.receive(usize::MAX).unwrap().remove(0);
        assert_eq!(delivery.deliveries, attempt);
        feed.fail(delivery.receipt, "unreadable").unwrap();
        let counts = feed.counts();
        let dead = u64::from(attempt == 10);
        assert_eq!(counts.dead_lettered, dead, "after attempt {attempt}");
        assert_eq!(counts.visible, 1 - dead, "after attempt {attempt}");
    }

    let cfg = PipelineConfig::from_str(
        "pipeline: { name: demo }\nsource: { memory: {} }\nsink: { memory: {} }\n",
    )
    .expect("config");
    assert_eq!(cfg.checkpoint.drain_timeout, Duration::from_secs(25));
    assert_eq!(crate::feed::STOP_RESERVE, Duration::from_secs(5));
}

/// Pins that `run` refuses a `location` on an in-process feed passed in
/// through `Pipeline::with_feed` or `Pipeline::with_seeded_feed`, which skip building
/// the feed from the section, before the source is handed the feed. The
/// source refuses any feed it is handed, so a check made after that fails on
/// the text.
#[test]
fn a_memory_feed_passed_in_with_a_location_is_refused() {
    for seeded in [false, true] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
        let h = start_with(
            cfg,
            test_options(),
            move |runtime| {
                let feed = Arc::new(MemoryFeed::new());
                if seeded {
                    runtime.with_seeded_feed(feed)
                } else {
                    runtime.with_feed(feed)
                }
            },
            ok_chain,
        );
        let shared = Arc::clone(&h.shared);
        let err = config_error_before_open(h);
        assert!(
            err.contains("`feed.location`") && err.contains("`memory`"),
            "seeded {seeded}: {err}"
        );
        assert_eq!(
            shared.lock().unwrap().feed_origin,
            None,
            "seeded {seeded}: the source must not be handed the feed"
        );
    }
}

/// Pins that `run` refuses a `settling_window` on an in-process feed passed
/// in through `Pipeline::with_feed`, which skips building the feed from the
/// section.
#[test]
fn a_memory_feed_passed_in_with_a_settling_window_is_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}\nsettling_window: 1m");
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(
        err.contains("`feed.settling_window`") && err.contains("`memory`"),
        "{err}"
    );
}

/// Pins that `Source::configure_feed`'s default refuses the section, naming
/// the source, so a source that reads no feed fails at startup.
#[test]
fn the_default_configure_feed_refuses_the_section() {
    struct NoFeed(FakeSource);
    impl Source for NoFeed {
        type Lane = FakeLane;

        fn component_type(&self) -> &str {
            "source"
        }
        fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
            self.0.open(ctx)
        }
        fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
            self.0.poll_events(timeout)
        }
        fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
            self.0.commit(watermarks)
        }
    }
    let (inner, _shared, _script) = FakeSource::new();
    let mut source = NoFeed(inner);
    let section = feed_section("memory: {}").unwrap();
    let err = source
        .configure_feed(
            &section,
            Arc::new(MemoryFeed::new()),
            crate::feed::FeedOrigin::Section,
        )
        .unwrap_err()
        .to_string();
    assert!(err.contains("reads no feed"), "{err}");
}

/// Pins the origin `run` hands `configure_feed`: `Section` for the in-process
/// feed it builds from the section, `Given` for a feed passed to
/// `with_feed`, and `Seeded` for one passed to `with_seeded_feed`.
#[test]
fn the_source_learns_where_its_feed_came_from() {
    use crate::feed::FeedOrigin;
    for origin in [FeedOrigin::Section, FeedOrigin::Given, FeedOrigin::Seeded] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}");
        let (source, shared, script) = FakeSource::new();
        shared.lock().unwrap().accept_feed = true;
        script.lock().unwrap().push_back(Script::Drained);
        let chain_shared = Arc::new(ChainShared::default());
        let (sink, _drained) = test_sink();
        let log = Arc::clone(&shared);
        let mut runtime = assembled_runtime(
            cfg,
            source,
            move |_thread| {
                Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                    as Box<dyn RunnableChain>
            },
            sink,
            Arc::new(crate::backpressure::InflightBudget::new()),
        )
        .with_options(test_options());
        let feed = Arc::new(MemoryFeed::new());
        runtime = match origin {
            FeedOrigin::Given => runtime.with_feed(feed),
            FeedOrigin::Seeded => runtime.with_seeded_feed(feed),
            _ => runtime,
        };
        let report = runtime.run().expect("the source accepts the section");
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(shared.lock().unwrap().feed_origin, Some(origin));
    }
}

/// Pins that the source reads through a feed the runtime counts, under the
/// `feed` component and the backend's key, and times on the injected clock.
#[test]
fn the_runtime_counts_the_calls_its_source_makes_through_the_feed() {
    use crate::feed::{Feed, Unit};
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.feed = feed_section("memory: {}");
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);

    // One unit dead-lettered and one waiting, through calls the runtime does
    // not see.
    let backend = Arc::new(MemoryFeed::new_with_attempt_cap(std::num::NonZeroU32::MIN));
    drop(backend.publish(Unit::new("poison", Vec::new())));
    let poison = backend.receive(1).unwrap().remove(0);
    backend.fail(poison.receipt, "unreadable").unwrap();
    drop(backend.publish(Unit::new("work", Vec::new())));

    let given = Arc::clone(&backend);
    let clock = crate::clock::TestClock::frozen();
    let injected = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(given).with_clock(injected),
        ok_chain,
    );
    wait_until(HANG, "the source's feed", || {
        h.shared.lock().unwrap().feed.is_some()
    });
    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a feed wrapped before the recorder existed would render
    // nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let feed = h
        .shared
        .lock()
        .unwrap()
        .feed
        .clone()
        .expect("the source's feed");
    let work = feed.receive(8).unwrap().remove(0);
    feed.acknowledge(work.receipt).unwrap();
    let mut published = feed.publish(Unit::new("more", Vec::new()));
    clock.advance(Duration::from_secs(3));
    published.try_outcome().expect("settled").unwrap();

    let labels = [
        ("pipeline", pipeline_name.as_str()),
        ("component", "feed"),
        ("component_type", "memory"),
    ];
    let reads = |name: &str| spate_test::metric_value(&handle.render(), name, &labels);
    wait_until(HANG, "the dead-letter depth", || {
        reads("spate_feed_dead_letter_units") == Some(1.0)
    });
    assert_eq!(reads("spate_feed_units_received_total"), Some(1.0));
    assert_eq!(reads("spate_feed_units_acknowledged_total"), Some(1.0));
    assert_eq!(reads("spate_feed_held_units"), Some(0.0));
    assert_eq!(reads("spate_feed_publish_duration_seconds_sum"), Some(3.0));

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The in-process feed, counting the dead-letter reads made on it and failing
/// each one when `fails` is set.
struct DeadLetterReadsFeed {
    inner: MemoryFeed,
    reads: Arc<AtomicUsize>,
    fails: bool,
}

impl crate::feed::Feed for DeadLetterReadsFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }
    fn set_waker(&self, waker: crate::feed::FeedWaker) {
        self.inner.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<crate::feed::Delivery>, crate::feed::FeedError> {
        self.inner.receive(max)
    }
    fn renew(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.renew(receipt)
    }
    fn acknowledge(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.acknowledge(receipt)
    }
    fn fail(
        &self,
        receipt: crate::feed::Receipt,
        reason: &str,
    ) -> Result<(), crate::feed::FeedError> {
        self.inner.fail(receipt, reason)
    }
    fn publish(&self, unit: crate::feed::Unit) -> crate::feed::Confirmation {
        self.inner.publish(unit)
    }
    fn read_depth(&self, of: crate::feed::DepthOf) -> Option<crate::feed::DepthReading> {
        if of == crate::feed::DepthOf::DeadLetters {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if self.fails {
                let (reporter, reading) = crate::feed::depth_reading();
                reporter.report(Err(crate::feed::FeedError::new(
                    crate::feed::FeedErrorKind::Retryable,
                    "throttled",
                )));
                return Some(reading);
            }
        }
        self.inner.read_depth(of)
    }
}

/// Pins that the runtime reads the feed's dead-letter depth once at startup
/// by default, and makes no such read when `dead_letter_read_interval` is
/// `None`.
#[test]
fn the_runtime_reads_dead_letters_only_on_its_interval() {
    for (interval, expected) in [(None, 0), (test_options().dead_letter_read_interval, 1)] {
        let mut cfg = test_config(1);
        cfg.feed = feed_section("memory: {}");
        let reads = Arc::new(AtomicUsize::new(0));
        let feed = DeadLetterReadsFeed {
            inner: MemoryFeed::new(),
            reads: Arc::clone(&reads),
            fails: false,
        };
        let options = RuntimeOptions {
            dead_letter_read_interval: interval,
            ..test_options()
        };
        let h = start_prepared(
            cfg,
            options,
            |log| log.accept_feed = true,
            move |runtime, _| runtime.with_feed(Arc::new(feed)),
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(reads.load(Ordering::Relaxed), expected, "{interval:?}");
    }
}

/// Pins that the runtime times its dead-letter reads on the injected clock:
/// one at startup, and the next once that clock has moved an interval.
#[test]
fn the_runtime_reads_dead_letters_on_its_clock() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let reads = Arc::new(AtomicUsize::new(0));
    let feed = DeadLetterReadsFeed {
        inner: MemoryFeed::new(),
        reads: Arc::clone(&reads),
        fails: false,
    };
    let clock = crate::clock::TestClock::frozen();
    let injected = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(Arc::new(feed)).with_clock(injected),
        ok_chain,
    );
    wait_until(HANG, "the startup read", || {
        reads.load(Ordering::Relaxed) == 1
    });
    clock.advance(test_options().dead_letter_read_interval.unwrap());
    wait_until(HANG, "the second read", || {
        reads.load(Ordering::Relaxed) == 2
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that a dead-letter read that fails is logged as a warning naming the
/// feed.
#[test]
fn a_failed_dead_letter_read_warns() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let feed = DeadLetterReadsFeed {
        inner: MemoryFeed::new(),
        reads: Arc::default(),
        fails: true,
    };
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, _| runtime.with_feed(Arc::new(feed)),
        ok_chain,
    );
    let warned = || {
        warn_lines(h.logs.lines())
            .iter()
            .any(|line| line.contains("dead-letter destination") && line.contains("feed=\"memory"))
    };
    wait_until(HANG, "the warning", warned);
    h.script.lock().unwrap().push_back(Script::Drained);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// The in-process feed under `key`, passing the metrics context it is handed to
/// `attach`.
// Redundant for the compiler. cargo-mutants skips an item under exactly
// `cfg(test)`, and these tests never call most of the forwarding methods.
#[cfg(test)]
fn keyed_feed(
    key: &'static str,
    attach: impl Fn(crate::feed::FeedMetricsCtx) + Send + Sync + 'static,
) -> Arc<dyn crate::feed::Feed> {
    use crate::feed::{
        Confirmation, Delivery, Feed, FeedError, FeedMetricsCtx, FeedWaker, Receipt, Unit,
    };

    struct KeyedFeed<A> {
        inner: MemoryFeed,
        key: &'static str,
        attach: A,
    }

    impl<A: Fn(FeedMetricsCtx) + Send + Sync> Feed for KeyedFeed<A> {
        fn component_type(&self) -> &str {
            self.key
        }
        fn set_waker(&self, waker: FeedWaker) {
            self.inner.set_waker(waker);
        }
        fn attach_metrics(&self, cx: FeedMetricsCtx) {
            (self.attach)(cx);
        }
        fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
            self.inner.receive(max)
        }
        fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
            self.inner.renew(receipt)
        }
        fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
            self.inner.acknowledge(receipt)
        }
        fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
            self.inner.fail(receipt, reason)
        }
        fn publish(&self, unit: Unit) -> Confirmation {
            self.inner.publish(unit)
        }
    }

    Arc::new(KeyedFeed {
        inner: MemoryFeed::new(),
        key,
        attach,
    })
}

/// Pins that the runtime hands a feed backend one `Meter` scoped
/// `spate_<backend>_feed_*`, carrying the feed's labels, once the recorder is
/// installed and before the source is handed the feed.
#[test]
fn a_feed_backend_receives_a_meter_scoped_to_the_feed_role() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.feed = feed_section("probe: {}");
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);

    let source_had_feed = Arc::new(Mutex::new(None));
    let noted = Arc::clone(&source_had_feed);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        move |runtime, source| {
            let source = Arc::clone(source);
            runtime.with_feed(keyed_feed("probe", move |cx| {
                *noted.lock().unwrap() = Some(source.lock().unwrap().feed.is_some());
                cx.meter
                    .expect("`probe` can scope a family")
                    .counter("attached_total", &[])
                    .increment(1);
            }))
        },
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        *source_had_feed.lock().unwrap(),
        Some(false),
        "the backend's `Meter` arrives before the source is handed the feed"
    );

    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a `Meter` handed over before the recorder existed would
    // render nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_probe_feed_attached_total",
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "feed"),
                ("component_type", "probe"),
            ],
        ),
        Some(1.0),
        "{rendered}"
    );
}

/// Pins that the runtime hands a feed backend its pipeline's
/// `metrics.per_partition_detail`, once per pipeline that runs it.
#[test]
fn a_feed_backend_receives_the_pipelines_per_partition_detail() {
    for detail in [false, true] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = detail;
        cfg.feed = feed_section("probe: {}");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&seen);
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| {
                runtime.with_feed(keyed_feed("probe", move |cx| {
                    noted.lock().unwrap().push(cx.per_partition_detail);
                }))
            },
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{detail}");
        assert_eq!(*seen.lock().unwrap(), [detail], "{detail}");
    }
}

/// Pins that a backend whose key cannot scope a family receives no `Meter` and
/// the job still runs: a reserved root and `custom` silently, a malformed key
/// or one led by a reserved root with a warning naming it. The per-partition
/// setting arrives all the same.
#[test]
fn a_feed_backend_whose_key_cannot_scope_a_family_receives_no_meter() {
    for (key, warns) in [
        ("feed", false),
        ("custom", false),
        ("not-a-segment", true),
        ("queue_reader", true),
    ] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = true;
        cfg.feed = feed_section(&format!("{key}: {{}}"));
        let attached = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&attached);
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| {
                runtime.with_feed(keyed_feed(key, move |cx| {
                    noted
                        .lock()
                        .unwrap()
                        .push((cx.meter.is_some(), cx.per_partition_detail));
                }))
            },
            ok_chain,
        );
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{key}");
        assert_eq!(*attached.lock().unwrap(), [(false, true)], "{key}");
        let warned = warn_lines(h.logs.lines()).iter().any(|line| {
            line.contains("role=\"feed\"") && line.contains(&format!("component_type=\"{key}\""))
        });
        assert_eq!(warned, warns, "{key}");
    }
}

/// Pins that the runtime hands the source its metrics before it hands it the
/// feed, and before `open`.
#[test]
fn a_source_receives_its_metrics_before_the_feed_and_open() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.accept_feed = true,
        |runtime, _| runtime,
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(
        h.shared.lock().unwrap().hooks,
        ["attach_metrics", "configure_feed", "open"]
    );
}

/// Pins that the runtime hands a source its pipeline's
/// `metrics.per_partition_detail` and the stage handles, once.
#[test]
fn a_source_receives_the_pipelines_per_partition_detail() {
    for detail in [false, true] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = detail;
        let h = start_prepared(cfg, test_options(), |_| {}, |runtime, _| runtime, ok_chain);
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{detail}");
        assert_eq!(
            h.shared.lock().unwrap().metrics_attached,
            [MetricsAttached {
                meter: false,
                stage_metrics: true,
                per_partition_detail: detail,
            }],
            "{detail}"
        );
    }
}

/// Pins that a source whose `component_type` can scope a family receives a
/// `Meter` scoped to the source role, and that a handle it resolves in
/// `attach_metrics` reaches the runtime's exposition.
#[test]
fn a_source_receives_a_meter_scoped_to_the_source_role() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.component_type = Some("probe"),
        |runtime, _| runtime,
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a handle resolved before the recorder existed would
    // render nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_probe_source_attached_total",
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "source"),
                ("component_type", "probe"),
            ],
        ),
        Some(1.0),
        "{rendered}"
    );
}

/// Pins that `run` passes a `location` beside a backend other than the
/// in-process feed on to the feed checks that follow.
#[test]
fn a_location_beside_a_durable_backend_is_not_refused() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}\nlocation: s3://ops/jobs/backfill-1/");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("pass it to `Pipeline::with_feed`"), "{err}");
}

/// Pins that a section naming a backend other than `memory`, with no feed
/// passed in, fails startup with the instruction to build it in code.
#[test]
fn a_backend_built_in_code_without_a_feed_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(err.contains("pass it to `Pipeline::with_feed`"), "{err}");
}

/// Pins that a feed passed in with no `feed:` section fails startup.
#[test]
fn a_feed_given_without_a_feed_section_fails_startup() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(err.contains("no `feed:` section"), "{err}");
    assert!(err.contains("`Pipeline::with_feed`"), "{err}");
}

/// Pins that a seeded feed passed in with no `feed:` section fails startup,
/// naming the setter it was passed to.
#[test]
fn a_seeded_feed_without_a_feed_section_names_its_setter() {
    let h = start_with(
        test_config(1),
        test_options(),
        |runtime| runtime.with_seeded_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(
        err.contains("no `feed:` section") && err.contains("`Pipeline::with_seeded_feed`"),
        "{err}"
    );
}

/// Pins that a feed passed in whose component type differs from the section's
/// key fails startup, naming both.
#[test]
fn a_feed_whose_component_type_differs_from_the_section_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("sqs: {}");
    let h = start_with(
        cfg,
        test_options(),
        |runtime| runtime.with_feed(Arc::new(MemoryFeed::new())),
        ok_chain,
    );
    let err = config_error_before_open(h);
    assert!(err.contains("`memory`") && err.contains("`sqs`"), "{err}");
}

/// Pins that the runtime builds the in-process feed from the section, so a
/// key in the `memory` body fails startup naming its path.
#[test]
fn a_key_in_the_memory_body_fails_startup() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: { depth: 4 }");
    let h = start_with_config(cfg, ok_chain);
    let err = config_error_before_open(h);
    assert!(
        err.contains("feed.memory") && err.contains("depth"),
        "{err}"
    );
}

/// Pins that the runtime offers the `feed:` section before any pipeline
/// thread is built, so a refused section starts no driver.
#[test]
fn a_refused_feed_section_builds_no_pipeline_thread() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let built = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&built);
    let h = start_with_config(cfg, move |shared, log| {
        counter.fetch_add(1, Ordering::SeqCst);
        ok_chain(shared, log)
    });
    let err = config_error_before_open(h);
    assert!(err.contains("reads no feed"), "{err}");
    assert_eq!(
        built.load(Ordering::SeqCst),
        0,
        "no chain may be built before the section is accepted"
    );
}

/// Pins that a `feed: { memory: {} }` section the source refuses fails
/// startup with the error alone and logs no WARN.
#[test]
fn a_refused_feed_section_fails_startup_without_a_warning() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let mut result = None;
    let warnings = warn_lines(capture_logs(tracing::Level::WARN, || {
        result = Some(runtime.run());
    }));
    let result = result.expect("run returned");
    let Err(err @ StartError::Config(_)) = result else {
        panic!("expected StartError::Config, got {result:?}");
    };
    assert!(err.to_string().contains("reads no feed"), "{err}");
    assert!(!shared.lock().unwrap().opened, "the source must not open");
    assert!(warnings.is_empty(), "{warnings:#?}");
}

/// Pins that a `memory` section with a `location` and a `settling_window`,
/// built in code, is left to the feed passed in: one that is not a
/// [`MemoryFeed`] and refuses neither key builds and completes the run.
#[test]
fn a_passed_feed_decides_the_keys_beside_memory() {
    let section = || {
        let mut section = feed_section("memory: {}\nlocation: s3://ops/jobs/backfill-1/");
        if let Some(section) = section.as_mut() {
            section.settling_window = Some(Duration::from_secs(30));
        }
        section
    };
    let mut cfg = test_config(1);
    cfg.admin.listen = None;
    cfg.feed = section();
    drop(
        crate::pipeline::Pipeline::from_config(cfg).expect("the build leaves the keys to the feed"),
    );

    let mut cfg = test_config(1);
    cfg.feed = section();
    let (source, shared, script) = FakeSource::new();
    shared.lock().unwrap().accept_feed = true;
    script.lock().unwrap().push_back(Script::Drained);
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let report = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options())
    .with_feed(HookedFeed::shared(|| {}))
    .run()
    .expect("the feed accepts the section");
    assert_eq!(report.state, ExitState::Completed);
}

/// Pins that a `feed: { memory: {} }` section the source accepts starts and
/// completes the run with no WARN from the runtime.
#[test]
fn an_accepted_in_process_feed_section_starts_without_a_warning() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, shared, script) = FakeSource::new();
    shared.lock().unwrap().accept_feed = true;
    script.lock().unwrap().push_back(Script::Drained);
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let mut result = None;
    let warnings = warn_lines(capture_logs(tracing::Level::WARN, || {
        result = Some(runtime.run());
    }));
    let report = result
        .expect("run returned")
        .expect("the source accepts the section");
    assert_eq!(report.state, ExitState::Completed);
    assert!(shared.lock().unwrap().opened, "the source opens");
    assert!(warnings.is_empty(), "{warnings:#?}");
}

/// `admin.listen: none` runs and drains with no admin server. With no
/// listener there is no stop channel to signal, and the run has to reach its
/// drain and its controller join anyway.
#[test]
fn no_admin_listener_still_drains_and_completes() {
    let mut cfg = test_config(1);
    cfg.admin.listen = None;
    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The controller's `SourceMetrics`, not one of the per-thread instances,
/// must own the source series.
///
/// A pipeline builds one handle set per driver thread plus the controller's,
/// all on identical labels, because every thread counts the records it polled.
/// Only the controller's can publish the gauges. It holds the assignment, and
/// its clone reaches the source, which is the only thing that can measure lag.
/// If a driver's instance claimed the series first, the controller's would be
/// a shadow and `spate_source_lag_records` would go silent again, as it did
/// for fourteen days.
///
/// `FakeSource` publishes `FAKE_SOURCE_LAG` for partition 0 in `attach_metrics`, through
/// whatever handle set it was given. A per-partition gauge registers on its
/// first published value, so a shadowed controller leaves the series *absent*.
/// Flip `SourceMetrics::shadow` to `try_new` in `runtime.rs` and this test
/// fails on a missing series, not on a wrong number.
#[test]
fn the_controller_owns_the_source_series_not_the_per_thread_shadows() {
    let mut cfg = test_config(4); // four drivers → four shadows, one owner
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    // Installed before the pipeline builds. Handles bind to the recorder
    // present at construction. Idempotent, so the runtime's own install
    // reuses this one and renders through this handle.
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
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    let needle = format!(
        r#"spate_source_lag_records{{pipeline="{pipeline_name}",component="source",component_type="source",partition="0"}} {FAKE_SOURCE_LAG}"#
    );
    assert!(
        rendered.contains(&needle),
        "the source's lag must reach the exposition — the handle set the \
         source was given owns the series:\n{rendered}"
    );
}

/// The in-flight budget's usage reaches the exposition as exactly one series.
///
/// Regression for #332.
///
/// This asserts the number of series as well as the value. The budget is one
/// counter per pipeline, so publishing it from each driver would give one
/// series per thread, all carrying the same number, and `sum()` over the
/// family would report the thread count times the usage.
#[test]
fn the_inflight_budget_reaches_the_exposition_as_one_series() {
    let mut cfg = test_config(4); // four drivers, so a per-driver regression shows up in the count
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    // Installed before the pipeline builds. Handles bind to the recorder
    // present at construction, and `install` is idempotent, so the runtime
    // reuses this one and renders through this handle.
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

    // The controller samples the budget once per loop pass.
    const CHARGED: usize = 7 << 20;
    h.budget.add(CHARGED);

    // Under `cargo test` other tests' pipelines record into this process-wide recorder.
    let series = |rendered: &str| {
        family_series(rendered, names::BACKPRESSURE_INFLIGHT_BYTES, &pipeline_name)
    };
    #[expect(clippy::cast_precision_loss, reason = "7 MiB is exact in an f64")]
    let charged = CHARGED as f64;

    wait_until(HANG, "the budget gauge is published", || {
        series(&handle.render()).iter().any(|s| s.value == charged)
    });

    let rendered = handle.render();
    let published = series(&rendered);
    assert_eq!(
        published,
        vec![MetricSample {
            labels: owned_labels(&[
                ("pipeline", &pipeline_name),
                ("component", "runtime"),
                ("component_type", "pipeline"),
            ]),
            value: charged,
        }],
        "the budget publishes exactly one series, under the runtime's labels:\n{rendered}"
    );

    // A drain is visible too, so the series tracks the budget.
    h.budget.sub(CHARGED);
    wait_until(HANG, "the budget gauge drains", || {
        series(&handle.render()).iter().any(|s| s.value == 0.0)
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The value of one pipeline's `spate_pipeline_io_busy_ratio` line, if the
/// exposition carries it.
fn io_busy_ratio(rendered: &str, pipeline_name: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::PIPELINE_IO_BUSY_RATIO,
        &[
            ("pipeline", pipeline_name),
            ("component", "runtime"),
            ("component_type", "pipeline"),
        ],
    )
}

fn install_prometheus(cfg: &PipelineConfig) -> crate::metrics::MetricsHandle {
    // Installed before the pipeline builds. Handles bind to the recorder
    // present at construction, and `install` is idempotent, so the runtime
    // reuses this one and renders through this handle.
    crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter")
}

/// The I/O busy gauge is in the exposition, at 0, before its first sample.
/// Sampling once an hour keeps that sample out of the test.
#[test]
fn the_io_busy_ratio_is_published_from_start() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime.with_io_busy_sampling(Duration::from_secs(3600), Duration::from_secs(3600))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    wait_until(HANG, "the busy gauge is published", || {
        io_busy_ratio(&handle.render(), &pipeline_name) == Some(0.0)
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A caller-owned I/O runtime kept busy by a task of its own reads as busy
/// in the exposition, sampled by the running pipeline.
#[test]
fn a_busy_io_runtime_reaches_the_exposition() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);

    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let stop = Arc::new(AtomicBool::new(false));
    let spin = Arc::clone(&stop);
    io.spawn(async move {
        // CPU work inside a poll is what tokio counts as busy.
        while !spin.load(Ordering::Relaxed) {
            let polled = Stopwatch::start(&SystemClock);
            while polled.elapsed(&SystemClock) < Duration::from_millis(10) {
                std::hint::spin_loop();
            }
            tokio::task::yield_now().await;
        }
    });

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime
                .with_assembly(io, assembled)
                .with_io_busy_sampling(Duration::from_millis(50), Duration::from_secs(1))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    wait_until(HANG, "a busy sample is published", || {
        io_busy_ratio(&handle.render(), &pipeline_name).is_some_and(|r| r > 0.5)
    });

    stop.store(true, Ordering::Relaxed);
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A running pipeline hands the sampler its I/O runtime's worker count: with
/// both of two workers held, the saturation warning names two workers.
#[test]
fn a_saturated_two_worker_io_runtime_warns_with_both_workers() {
    let mut cfg = test_config(1);
    cfg.pipeline.io_threads = 2;

    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let stop = Arc::new(AtomicBool::new(false));
    for _ in 0..2 {
        let spin = Arc::clone(&stop);
        io.spawn(async move {
            // CPU work inside a poll is what tokio counts as busy.
            while !spin.load(Ordering::Relaxed) {
                let polled = Stopwatch::start(&SystemClock);
                while polled.elapsed(&SystemClock) < Duration::from_millis(10) {
                    std::hint::spin_loop();
                }
                tokio::task::yield_now().await;
            }
        });
    }

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime
                .with_assembly(io, assembled)
                .with_io_busy_sampling(Duration::from_millis(50), Duration::from_secs(1))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    let warned = std::cell::RefCell::new(Vec::new());
    wait_until(HANG, "the saturation warning", || {
        *warned.borrow_mut() = warn_lines(h.logs.lines());
        !warned.borrow().is_empty()
    });
    let warned = warned.into_inner();
    assert!(warned[0].contains("io_workers=2 "), "{warned:?}");

    stop.store(true, Ordering::Relaxed);
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The WARN lines among `lines`. The formatter pads the level to five
/// characters.
fn warn_lines(lines: Vec<String>) -> Vec<String> {
    lines
        .into_iter()
        .filter(|line| line.trim_start().starts_with("WARN"))
        .collect()
}

/// Feeds `sample_io_busy` a sample every 5 s for ten minutes from a
/// three-worker runtime busy `share` of the time, under a captured subscriber,
/// and returns every warning it logged.
fn io_busy_warnings(pipeline: &'static str, share: f64) -> Vec<String> {
    use crate::metrics::{ComponentLabels, IoBusySampler, IoRuntimeMetrics};
    use crate::pipeline::runtime::sample_io_busy;

    const WORKERS: usize = 3;
    let labels = ComponentLabels::new(pipeline, "runtime", "pipeline");
    let gauge = IoRuntimeMetrics::try_new(&labels).expect("free series");
    let t0 = SystemClock.now();
    let mut sampler = IoBusySampler::new(
        Duration::from_secs(5),
        IoBusySampler::WINDOW,
        t0,
        Duration::ZERO,
    );
    warn_lines(capture_logs(tracing::Level::WARN, || {
        for secs in (5..=600).step_by(5) {
            let busy = Duration::from_secs_f64(share * (WORKERS as u64 * secs) as f64);
            sample_io_busy(
                &mut sampler,
                &gauge,
                t0 + Duration::from_secs(secs),
                busy,
                WORKERS,
                pipeline,
            );
        }
    }))
}

/// Ten minutes of a saturated three-worker I/O runtime log one warning,
/// carrying the pipeline and the worker count. Half busy on three workers
/// logs nothing.
#[test]
fn a_saturated_io_runtime_logs_one_warning() {
    let logged = io_busy_warnings("io-busy-warning", 0.95);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(
        logged[0].contains("pipeline=\"io-busy-warning\"") && logged[0].contains("io_workers=3 "),
        "{logged:?}"
    );

    let half = io_busy_warnings("io-busy-half", 0.5);
    assert!(half.is_empty(), "half busy warned: {half:?}");
}

/// One pipeline's `spate_checkpoint_pending_batches` series, sorted. The
/// pipeline label keeps the assertion independent of any other pipeline a
/// sibling test registered in this process.
fn pending_series(rendered: &str, pipeline_name: &str) -> Vec<MetricSample> {
    family_series(rendered, names::CHECKPOINT_PENDING_BATCHES, pipeline_name)
}

/// One pipeline's series of the family `name`, sorted by their labels.
fn family_series(rendered: &str, name: &str, pipeline_name: &str) -> Vec<MetricSample> {
    let mut out = spate_test::metric_series(rendered, name, &[("pipeline", pipeline_name)]);
    out.sort_by(|a, b| a.labels.cmp(&b.labels));
    out
}

/// Label pairs as a [`MetricSample`] carries them.
fn owned_labels(labels: &[(&str, &str)]) -> Vec<(String, String)> {
    labels
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

/// The `spate_checkpoint_pending_batches` sample of a pipeline's checkpointer,
/// for one partition or, with `None`, the aggregate.
fn pending_sample(pipeline_name: &str, partition: Option<&str>, value: f64) -> MetricSample {
    let mut labels = vec![
        ("pipeline", pipeline_name),
        ("component", "checkpoint"),
        ("component_type", "checkpoint"),
    ];
    labels.extend(partition.map(|p| ("partition", p)));
    MetricSample {
        labels: owned_labels(&labels),
        value,
    }
}

/// The checkpoint labels a pipeline of this name publishes under.
fn checkpoint_labels(pipeline_name: &str) -> String {
    format!(r#"pipeline="{pipeline_name}",component="checkpoint",component_type="checkpoint""#)
}

/// `metrics.per_partition_detail: true` publishes the checkpointer's
/// per-partition pending counts.
///
/// Regression for #334. `CheckpointMetrics::set_partition_pending` and
/// `retain_partitions` had no caller outside the metrics module's own tests,
/// so the flag bought a family that never gained a `partition`-labeled
/// series.
///
/// A labeled gauge registers on its first published value, so a missing call
/// leaves the series *absent* rather than `0`. Presence is what this asserts;
/// both lines render `0` because the run completed with every batch
/// acknowledged.
#[test]
fn per_partition_pending_reaches_the_exposition_when_detail_is_on() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.metrics.per_partition_detail = true;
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

    // Published on the commit tick, so it is there while the run is live and
    // not only on the final commit at shutdown.
    wait_until(HANG, "the per-partition series is published", || {
        pending_series(&handle.render(), &pipeline_name)
            .iter()
            .any(|s| s.labels.iter().any(|(k, v)| k == "partition" && v == "0"))
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    assert_eq!(
        pending_series(&rendered, &pipeline_name),
        vec![
            pending_sample(&pipeline_name, None, 0.0),
            pending_sample(&pipeline_name, Some("0"), 0.0),
        ],
        "the aggregate and the one assigned partition:\n{rendered}"
    );
}

/// Each partition's series carries that partition's own count, and a
/// partition that leaves the assignment is released.
///
/// These are the two assertions presence cannot make. A publisher writing a
/// constant satisfies presence, and so does a `commit_cycle` that never calls
/// `retain_partitions`. Both are caught here: the counts differ across the two
/// partitions, and partition 1 leaves while its batch is still unacknowledged,
/// so without the release its series freezes at `1` for the life of the
/// process rather than reading `0`.
#[test]
fn per_partition_pending_counts_each_partition_and_zeroes_a_revoked_one() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);

    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.metrics.per_partition_detail = true;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcks {
            held: Arc::clone(&held_c),
            release: Arc::clone(&release_c),
        },
        batches_seen: 0,
    });

    // Three withheld batches on partition 0 against one on partition 1, so
    // the two series must differ and the aggregate must follow the larger.
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..10, 10..20, 20..30]),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));

    let labels = checkpoint_labels(&pipeline_name);
    let name = names::CHECKPOINT_PENDING_BATCHES;
    let p0 = format!(r#"{name}{{{labels},partition="0"}} 3"#);
    let p1 = format!(r#"{name}{{{labels},partition="1"}} 1"#);
    let aggregate = format!("{name}{{{labels}}} 3");
    wait_until(HANG, "each partition publishes its own count", || {
        let rendered = handle.render();
        rendered.contains(&p0) && rendered.contains(&p1) && rendered.contains(&aggregate)
    });

    // Partition 1 leaves with its batch still held, so the checkpointer drops
    // a tracker whose count is non-zero.
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    let p1_released = format!(r#"{name}{{{labels},partition="1"}} 0"#);
    wait_until(
        HANG,
        "the revoked partition is released and the remaining one is not",
        || {
            let rendered = handle.render();
            rendered.contains(&p1_released) && rendered.contains(&p0)
        },
    );

    // Releasing retires partition 0's batches so the drain can complete.
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "partition 0 commits", || {
        h.shared
            .lock()
            .unwrap()
            .committed
            .get(&PartitionId(0))
            .is_some_and(|&w| w >= 30)
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// With `per_partition_detail` off the family is the aggregate alone.
///
/// Asserting the whole list rather than the absence of a `partition=` line
/// also catches a second publisher of the aggregate.
#[test]
fn per_partition_pending_is_absent_when_detail_is_off() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    assert!(!cfg.metrics.per_partition_detail, "the default is off");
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
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    assert_eq!(
        pending_series(&rendered, &pipeline_name),
        vec![pending_sample(&pipeline_name, None, 0.0)],
        "the aggregate alone:\n{rendered}"
    );
}

/// With `pipeline.threads` unset, the pipeline keeps one core per two I/O
/// workers, rounded up, plus one for the controller, and always runs at least
/// one thread.
#[test]
fn the_default_thread_count_reserves_half_a_core_per_io_worker() {
    for (cores, io_threads, threads) in [
        (1, 2, 1),
        (2, 2, 1),
        (4, 1, 2),
        (4, 2, 2),
        (8, 8, 3),
        (32, 2, 30),
        (32, 8, 27),
    ] {
        assert_eq!(
            default_thread_count(cores, io_threads),
            threads,
            "{cores} cores, io_threads: {io_threads}"
        );
    }
}

/// With `pipeline.threads` unset, the runtime starts as many drivers as
/// `default_thread_count` derives from `available_parallelism` and the
/// configured `io_threads`.
#[test]
fn an_unset_thread_count_starts_the_derived_number_of_drivers() {
    // From 4 cores up, `io_threads: 2` tells a reserve of one core per worker
    // apart. `io_threads: 4` tells apart a reserve that ignores the configured
    // count, since 1 and 2 workers both reserve one core.
    for io_threads in [2, 4] {
        let mut cfg = test_config(1);
        cfg.pipeline.threads = None;
        cfg.pipeline.io_threads = io_threads;
        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let h = start_with_config(cfg, move |shared, log| {
            counter.fetch_add(1, Ordering::Relaxed);
            FakeChain {
                shared,
                log,
                mode: ChainMode::Ok,
                batches_seen: 0,
            }
        });
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);

        let cores = std::thread::available_parallelism().map_or(2, usize::from);
        assert_eq!(
            built.load(Ordering::Relaxed),
            default_thread_count(cores, io_threads),
            "{cores} cores, io_threads: {io_threads}"
        );
    }
}

/// Pins that the source is opened with the thread count the runtime
/// resolved, whether `pipeline.threads` sets it or the host derives it.
#[test]
fn the_source_is_opened_with_the_pipeline_thread_count() {
    // 3 differs from the `io_threads` of 2 set below, so a count taken
    // from the wrong setting fails.
    let cores = std::thread::available_parallelism().map_or(2, usize::from);
    for (threads, expected) in [(Some(3), 3), (None, default_thread_count(cores, 2))] {
        let mut cfg = test_config(1);
        cfg.pipeline.threads = threads;
        cfg.pipeline.io_threads = 2;
        let h = start_with_config(cfg, |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        });
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(
            h.shared.lock().unwrap().threads,
            std::num::NonZeroUsize::new(expected),
            "pipeline.threads: {threads:?}"
        );
    }
}

// ------------------------------------------------------ graceful stop --

/// A config whose stop has `drain_timeout` to run in.
fn stop_config(drain_timeout: Duration) -> PipelineConfig {
    let mut cfg = test_config(1);
    cfg.checkpoint.drain_timeout = drain_timeout;
    cfg
}

/// Start a run whose source answers `reading_on_stop` with `read_on_stop`
/// and logs its lanes' drops, on the stop clock `clock`.
fn start_stopping(
    cfg: PipelineConfig,
    read_on_stop: bool,
    clock: &Arc<crate::clock::TestClock>,
    feed: impl FnOnce(&SharedLog) -> Option<Arc<dyn crate::feed::Feed>>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> Harness {
    let clock = Arc::clone(clock);
    start_prepared(
        cfg,
        test_options(),
        |log| {
            log.read_on_stop = read_on_stop;
            log.log_lane_drops = true;
            log.accept_feed = true;
        },
        move |runtime, log| {
            let runtime = runtime.with_stop_clock(clock);
            match feed(log) {
                Some(feed) => runtime.with_feed(feed),
                None => runtime,
            }
        },
        mode_factory,
    )
}

fn joined(h: &Harness) {
    wait_until(HANG, "run() to return", || h.join.is_finished());
}

/// A run that holds pipeline threads past their deadline.
struct StuckRun {
    h: Harness,
    /// The pipeline clock, frozen at the start, and the stop clock that reads
    /// it.
    clock: Arc<RunClock>,
    /// Each sender releases one held poll when it fires or drops.
    release: Vec<mpsc::Sender<()>>,
    /// Chain flushes before the run was told to stop.
    flushes_before: usize,
}

/// Start a run of `threads` pipeline threads on a frozen clock with
/// `drain_timeout`, where a lane on each of the first `held` threads blocks in
/// its first poll as a lane that ignores its timeout does, and wait until each
/// is held. The threads past `held` have no lane.
fn start_stuck(
    threads: usize,
    held: u32,
    drain_timeout: Duration,
    mode_factory: fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain,
) -> StuckRun {
    let mut cfg = stop_config(drain_timeout);
    cfg.pipeline.threads = Some(threads);
    start_stuck_with(cfg, held, mode_factory)
}

/// [`start_stuck`] on `cfg`, with its pipeline threads and drain timeout.
fn start_stuck_with(
    cfg: PipelineConfig,
    held: u32,
    mode_factory: fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain,
) -> StuckRun {
    let clock = Arc::new(RunClock {
        clock: crate::clock::TestClock::frozen(),
        reader: Mutex::new(None),
        reads: AtomicUsize::new(0),
    });
    let (reached_tx, reached) = mpsc::channel();
    let mut release = Vec::new();
    let mut polls = Vec::new();
    for lane in 0..held {
        let (go, go_rx) = mpsc::channel();
        release.push(go);
        polls.push((LaneId(lane), (reached_tx.clone(), go_rx)));
    }
    let run_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        move |log| {
            log.log_lane_drops = true;
            log.held_polls.extend(polls);
        },
        move |runtime, _| {
            runtime
                .with_clock(Arc::clone(&run_clock.clock) as _)
                .with_stop_clock(run_clock)
        },
        mode_factory,
    );
    *clock.reader.lock().unwrap() = Some(h.join.thread().id());
    // Lanes go to the least-loaded thread, the lowest index first.
    h.script.lock().unwrap().push_back(Script::Assign(
        (0..held)
            .map(|lane| LaneSpec {
                id: LaneId(lane),
                partition: PartitionId(lane),
                batches: Vec::new(),
            })
            .collect(),
    ));
    for _ in 0..held {
        reached
            .recv_timeout(HANG)
            .expect("each lane's poll is held");
    }
    let flushes_before = h.chain.flushes.load(Ordering::Relaxed);
    StuckRun {
        h,
        clock,
        release,
        flushes_before,
    }
}

// Redundant for the compiler. cargo-mutants skips an item under exactly
// `cfg(test)`, and a mutant here only empties or hangs the waits of the tests
// that call it.
#[cfg(test)]
impl StuckRun {
    /// Wait for a thread with no lane to flush on its `Shutdown`. On a frozen
    /// clock no other flush runs, and the drivers' deadline was read before
    /// the `Shutdown` was sent, while the clock was still at the start.
    fn wait_for_shutdown(&self) {
        wait_until(
            HANG,
            "a thread with no lane to flush on its Shutdown",
            || self.h.chain.flushes.load(Ordering::Relaxed) > self.flushes_before,
        );
    }

    /// Release every held poll and wait for each held thread to drop its lane
    /// on its way out, so none outlives the test, then return the run's
    /// result.
    fn release_polls_and_join(self) -> Result<ExitReport, super::runtime::StartError> {
        let held = self.release.len();
        drop(self.release);
        wait_until(HANG, "each held thread to drop its lane", || {
            let log = self.h.shared.lock().unwrap();
            log.log.iter().filter(|e| *e == "lane-dropped").count() == held
        });
        self.h.join.join().unwrap()
    }

    /// The lines that say `run` gave up on a pipeline thread.
    fn abandon_lines(&self) -> Vec<String> {
        self.h
            .logs
            .lines()
            .into_iter()
            .filter(|line| line.contains("had not stopped"))
            .collect()
    }
}

/// Pipeline threads that never take their `Shutdown`, here held in a lane poll
/// that ignores its timeout, do not hold `run`. It gives up on both 500 ms
/// past their deadline, logs each with its heartbeat age, drains the sink with
/// no budget left, and fails the run on the first. Regression for #2399.
#[test]
fn a_thread_that_never_stops_does_not_hold_run() {
    let mut cfg = stop_config(Duration::from_millis(100));
    cfg.pipeline.threads = Some(3);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = start_stuck_with(cfg, 2, ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(600));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    let budgets = run.h.sink_budgets.lock().unwrap().clone();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!(
            "a thread that never stopped fails the run: {:?}",
            report.state
        );
    };
    assert_eq!(
        (failure.component.as_str(), failure.reason.as_str()),
        (
            "driver-0",
            "pipeline thread did not stop within 500ms after its deadline"
        )
    );
    assert_eq!(abandoned.len(), 2, "{abandoned:?}");
    for (thread, line) in abandoned.iter().enumerate() {
        assert!(line.trim_start().starts_with("ERROR"), "{line}");
        assert!(
            line.contains(&format!("thread={thread} heartbeat_age=600ms")),
            "{line}"
        );
    }
    assert_eq!(budgets, vec![Duration::ZERO]);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
}

/// A pipeline thread that ends before the grace past its deadline runs out is
/// joined, and the run completes.
#[test]
fn a_thread_that_stops_within_the_grace_is_joined() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(599));
    // Past the drivers' deadline, so the controller stops waiting for the
    // thread and hands over to `run`, which starts its join.
    let _ = run
        .h
        .logs
        .wait_for_line(HANG, "drivers did not finish draining");
    run.clock.wait_for_reads();
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
    assert_eq!(abandoned, Vec::<String>::new());
}

/// After a controller panic, `run` gives up on a pipeline thread that never
/// takes its `Shutdown` 500 ms past the deadline it stopped the threads by,
/// and the run fails on the controller.
#[test]
fn a_controller_panic_does_not_wait_on_a_thread_that_never_stops() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.script.lock().unwrap().push_back(Script::PanicPoll);
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(600));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!("a controller panic fails the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "controller");
    assert_eq!(abandoned.len(), 1, "{abandoned:?}");
    assert!(
        abandoned[0].contains("thread=0 heartbeat_age=600ms"),
        "{abandoned:?}"
    );
}

/// After a controller panic, a pipeline thread that ends before the grace past
/// the deadline it was stopped by runs out is joined, and nothing is logged as
/// abandoned.
#[test]
fn a_controller_panic_joins_a_thread_that_stops_within_the_grace() {
    let run = start_stuck(2, 1, Duration::from_millis(100), ok_chain);
    run.h.script.lock().unwrap().push_back(Script::PanicPoll);
    run.wait_for_shutdown();
    run.clock.advance(Duration::from_millis(599));
    // Between the panic and the join, `run` reads the stop clock only to set
    // the threads' deadline, so two more reads mean it is in the join.
    run.clock.wait_for_reads();
    let abandoned = run.abandon_lines();
    let report = run.release_polls_and_join().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!("a controller panic fails the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "controller");
    assert_eq!(abandoned, Vec::<String>::new());
}

/// A pipeline thread logs to the subscriber that is the default on the thread
/// that calls `run`: the driver's line for a stop flush still blocked at its
/// deadline reaches the run's capture.
#[test]
fn a_pipeline_thread_logs_to_the_subscriber_run_was_called_under() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_on_clock_with(
        stop_config(Duration::from_millis(100)),
        no_idle_flush(),
        &clock,
        |runtime| runtime,
        blocked_flush_chain,
    );
    let flushed = flush_calls(&h);
    h.shutdown.trigger();
    // The stop's flush retries from here, after the drivers' deadline was set.
    wait_until(HANG, "the stop's flush to block", || {
        flush_calls(&h) > flushed
    });
    clock.advance(Duration::from_millis(100));
    let line = h
        .logs
        .wait_for_line(HANG, "drain deadline exceeded with the chain still blocked");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    wait_until(HANG, "run to return", || h.join.is_finished());
}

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

/// Pins that startup refuses a drain timeout no longer than the stop reserve
/// for a feed that hands back, under any backend key, before the source
/// opens, and accepts it for one that does not.
#[test]
fn a_feed_refuses_a_drain_timeout_within_the_read_reserve() {
    for backend in ["sqs", "kafka"] {
        let mut cfg = stop_config(crate::feed::STOP_RESERVE);
        cfg.feed = feed_section(&format!("{backend}: {{}}"));
        let h = start_with(
            cfg,
            test_options(),
            |runtime| runtime.with_feed(Arc::new(HandingBackFeed::new(backend))),
            ok_chain,
        );
        assert_eq!(
            config_error_before_open(h),
            format!(
                "invalid configuration: checkpoint.drain_timeout: must be more than 5s \
                 and at most 1day; found 5s: the `{backend}` feed stops reading 5s before the \
                 drain deadline to hand its units back"
            )
        );
    }

    let clock = crate::clock::TestClock::frozen();
    let completes = |cfg: PipelineConfig, feed: Option<Arc<dyn crate::feed::Feed>>| {
        let h = start_stopping(cfg, false, &clock, |_| feed, ok_chain);
        h.script.lock().unwrap().push_back(Script::Drained);
        joined(&h);
        let report = h.join.join().unwrap().expect("the run starts");
        assert_eq!(report.state, ExitState::Completed);
    };
    let mut cfg = stop_config(crate::feed::STOP_RESERVE + Duration::from_millis(1));
    cfg.feed = feed_section("sqs: {}");
    completes(cfg, Some(Arc::new(HandingBackFeed::new("sqs"))));
    for drain_timeout in [crate::feed::STOP_RESERVE, Duration::from_secs(3)] {
        let mut cfg = stop_config(drain_timeout);
        cfg.feed = feed_section("memory: {}");
        completes(cfg, None);
    }
    let mut cfg = stop_config(crate::feed::STOP_RESERVE);
    cfg.feed = feed_section("memory: {}");
    completes(cfg, Some(Arc::new(MemoryFeed::new())));
}

/// Pins that a stop reads on while the source answers `reading_on_stop`
/// until the reserve before the deadline, in the draining state, and calls
/// `stop_reading` at the reserve, before the drivers drop their lanes.
#[test]
fn a_stop_reads_on_until_the_reserve_then_hands_back() {
    let drain_timeout = Duration::from_secs(600);
    let mut cfg = stop_config(drain_timeout);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(cfg, true, &clock, |_| None, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });

    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE - Duration::from_millis(1));
    let asked = h.shared.lock().unwrap().reading_on_stop_calls;
    wait_until(HANG, "three more passes", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 3
    });
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_pipeline_state",
            &[("pipeline", pipeline_name.as_str()), ("state", "draining")],
        ),
        Some(1.0),
        "{rendered}"
    );

    clock.advance(Duration::from_millis(1));
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let log = h.shared.lock().unwrap();
    assert_eq!(log.stop_reading_calls, 1);
    let at = |entry: &str| log.log.iter().position(|e| e == entry);
    assert!(
        at("stop_reading") < at("lane-dropped") && at("lane-dropped").is_some(),
        "{:?}",
        log.log
    );
    // With no feed that hands back, the sink drains to the deadline itself.
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE]
    );
}

/// Pins that a source with nothing left to read ends the read phase on the
/// first pass, so the stop drains without waiting for the reserve.
#[test]
fn a_stop_with_nothing_left_to_read_drains_at_once() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        ok_chain,
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    h.shutdown.trigger();
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    let log = h.shared.lock().unwrap();
    assert_eq!((log.reading_on_stop_calls, log.stop_reading_calls), (1, 1));
}

/// Pins that a batch blocked when the stop begins keeps retrying through the
/// read phase and is delivered, where the drain would abandon it for replay.
#[test]
fn a_batch_blocked_during_the_read_phase_is_not_abandoned() {
    let open = Arc::new(AtomicBool::new(false));
    let unblock = Arc::clone(&open);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        true,
        &clock,
        |_| None,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::BlockUntil(Arc::clone(&unblock)),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.shutdown.trigger();
    let asked = h.shared.lock().unwrap().reading_on_stop_calls;
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 3
    });
    open.store(true, Ordering::Relaxed);
    wait_until(HANG, "the batch is taken", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.shared.lock().unwrap().read_on_stop = false;
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

/// Pins that a failed run reads nothing more and hands back at once.
#[test]
fn a_failure_drain_hands_back_without_reading_on() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        true,
        &clock,
        |_| None,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FatalAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
    let log = h.shared.lock().unwrap();
    assert_eq!((log.reading_on_stop_calls, log.stop_reading_calls), (0, 1));
}

/// Pins that a source whose run ends drained hands nothing back, and that a
/// drain no stop began runs to `drain_timeout` from its own start: the sink
/// to a second before it, the feed's close to the end.
#[test]
fn a_drained_run_does_not_stop_reading() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        true,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(*feed.closes.lock().unwrap(), vec![drain_timeout]);
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![drain_timeout - Duration::from_secs(1)]
    );
}

/// Pins that the runtime closes a feed it was given once, after the final
/// commit's flush.
#[test]
fn the_runtime_closes_its_feed_after_the_final_commit() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |log| {
            let feed = Arc::new(HandingBackFeed::new("sqs").logging_into(Arc::clone(log)));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(feed.closes.lock().unwrap().len(), 1);
    let log = h.shared.lock().unwrap();
    let close = log.log.iter().position(|e| e == "close");
    let last_flush = log.log.iter().rposition(|e| e == "flush_commits");
    assert!(last_flush.is_some() && close > last_flush, "{:?}", log.log);
    assert_eq!(
        log.log.last().map(String::as_str),
        Some("close"),
        "{:?}",
        log.log
    );
}

/// Pins that the close's bound is what is left of the stop's deadline, read
/// on the stop clock: the whole reserve when the read phase ran to it.
#[test]
fn the_close_gets_the_rest_of_the_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        true,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(
        *feed.closes.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE]
    );
    // The sink drain ends a second early, which leaves that second to the
    // close when the sink drains slower than this one.
    assert_eq!(
        *h.sink_budgets.lock().unwrap(),
        vec![crate::feed::STOP_RESERVE - Duration::from_secs(1)]
    );
}

/// Pins that a close that never settles ends the run at the deadline, with
/// a warning, and leaves the exit state alone.
#[test]
fn a_close_that_never_settles_ends_at_the_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let h = start_stopping(
        cfg,
        true,
        &clock,
        |_| Some(Arc::new(HandingBackFeed::new("sqs").holding_its_close())),
        ok_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    clock.advance(drain_timeout + Duration::from_secs(1));
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        warnings
            .iter()
            .any(|line| line.contains("did not close in the time it had")),
        "{warnings:#?}"
    );
}

/// Pins that the wait for the close runs on the stop clock: a millisecond
/// short of an hour it still waits, and at the hour the run ends with a
/// warning.
#[test]
fn the_wait_for_the_close_ends_on_the_stop_clock() {
    let drain_timeout = Duration::from_secs(3600);
    let short = Duration::from_millis(1);
    for settles in [true, false] {
        let clock = Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        });
        let mut cfg = stop_config(drain_timeout);
        cfg.feed = feed_section("sqs: {}");
        let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
        let (stop_clock, given) = (Arc::clone(&clock), Arc::clone(&feed));
        let h = start_prepared(
            cfg,
            test_options(),
            |log| log.accept_feed = true,
            move |runtime, _| runtime.with_stop_clock(stop_clock).with_feed(given),
            ok_chain,
        );
        h.shutdown.trigger();
        wait_until(HANG, "the close begins", || {
            !feed.closes.lock().unwrap().is_empty()
        });
        // The first read after the close begins sets the deadline.
        clock.wait_for_reads();
        clock.advance(drain_timeout - short);
        clock.wait_for_reads();
        if settles {
            feed.settle_held_closes();
        } else {
            clock.advance(short);
        }
        joined(&h);
        assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
        let gave_up = warn_lines(h.logs.lines())
            .iter()
            .any(|line| line.contains("did not close in the time it had"));
        assert_eq!(gave_up, !settles, "settled a millisecond short: {settles}");
    }
}

/// Pins that the wait for the pipeline threads to drain runs on the stop
/// clock: a thread held in its poll does not hold `run` once that clock passes
/// an hour's drain timeout.
#[test]
fn the_wait_for_the_pipeline_threads_ends_on_the_stop_clock() {
    let hour = Duration::from_secs(3600);
    let run = start_stuck(2, 1, hour, ok_chain);
    run.h.shutdown.trigger();
    run.wait_for_shutdown();
    run.clock.advance(hour + Duration::from_millis(500));
    wait_until(HANG, "run to return", || run.h.join.is_finished());
    let abandoned = run.abandon_lines();
    run.release_polls_and_join().expect("the run starts");
    assert_eq!(abandoned.len(), 1, "{abandoned:?}");
}

/// A wait on a drain barrier runs its step between slices and ends when its
/// clock reads the deadline. The shutdown's wait logs an error only when a
/// pipeline thread has not arrived by then.
#[test]
fn a_wait_on_a_drain_barrier_ends_at_its_deadline() {
    let clock = crate::clock::TestClock::frozen();
    let deadline = clock.now() + Duration::from_secs(3600);
    let barrier = DrainBarrier::new(1);
    let mut steps = 0;
    let arrived = wait_barrier(&barrier, deadline, &*clock, || {
        steps += 1;
        clock.advance(Duration::from_secs(1800));
    });
    assert_eq!((arrived, steps), (false, 2));

    let logged = || {
        let logs = LogCapture::new();
        logs.during(tracing::Level::ERROR, || {
            wait_drivers(&barrier, deadline, &*clock);
        });
        logs.lines()
            .iter()
            .filter(|line| line.contains("drivers did not finish draining"))
            .count()
    };
    assert_eq!(logged(), 1, "a thread is missing");
    barrier.arrive();
    assert_eq!(logged(), 0, "every thread arrived");
}

/// Pins that the wait for the sink's drain runs on the stop clock, and ends
/// 2 s after the later of the pipeline threads' deadline and the wait's start.
/// `late` starts the wait 10 s past that deadline, behind a thread held in its
/// poll.
#[test]
fn the_wait_for_the_sink_drain_ends_on_the_stop_clock() {
    let hour = Duration::from_secs(3600);
    let short = Duration::from_millis(1);
    for late in [false, true] {
        // No `reader`: the controller's thread makes the reads.
        let clock = Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        });
        let (started_tx, started) = mpsc::channel();
        let (drain_go, drain_held) = oneshot::channel();
        let (reached_tx, reached) = mpsc::channel();
        let (poll_go, poll_held) = mpsc::channel();
        let mut cfg = stop_config(hour);
        cfg.pipeline.threads = Some(2);
        let stop_clock = Arc::clone(&clock);
        let h = start_prepared(
            cfg,
            no_idle_flush(),
            |log| {
                log.held_drain = Some((started_tx, drain_held));
                if late {
                    log.held_polls.insert(LaneId(0), (reached_tx, poll_held));
                }
            },
            move |runtime, _| runtime.with_stop_clock(stop_clock),
            ok_chain,
        );
        if late {
            assign_one_lane(&h, &[]);
            reached.recv_timeout(HANG).expect("the lane's poll is held");
        }
        let flushes = flush_calls(&h);
        h.shutdown.trigger();
        let mut left = hour + Duration::from_secs(2);
        if late {
            // The other thread flushes on its `Shutdown`, so the deadline was
            // read before the clock moves past it.
            wait_until(HANG, "a flush on the Shutdown", || {
                flush_calls(&h) > flushes
            });
            clock.advance(hour + Duration::from_secs(10));
            left = Duration::from_secs(2);
        }
        started.recv_timeout(HANG).expect("the sink drains");
        // The final commit's flush is what the controller runs once it stops
        // waiting.
        let gave_up = || h.shared.lock().unwrap().flush_commits_calls > 0;
        // The controller reads the clock no more once it gives up.
        let still_waits = || {
            let seen = clock.reads.load(Ordering::SeqCst);
            wait_until(HANG, "the controller to read the stop clock", || {
                gave_up() || clock.reads.load(Ordering::SeqCst) > seen + 1
            });
            !gave_up()
        };
        assert!(still_waits(), "gave up at once, late: {late}");
        clock.advance(left - short);
        assert!(still_waits(), "gave up a millisecond short, late: {late}");
        clock.advance(short);
        wait_until(HANG, "the wait for the drain to end", gave_up);
        drop((drain_go, poll_go));
        joined(&h);
        h.join.join().unwrap().expect("the run starts");
    }
}

/// Pins that a source keeping `Source::reading_on_stop`'s default reads
/// nothing on after the stop, so it drains without waiting for the reserve.
#[test]
fn a_source_that_does_not_read_on_drains_at_once() {
    struct Plain(FakeSource);
    impl Source for Plain {
        type Lane = FakeLane;

        fn component_type(&self) -> &str {
            "source"
        }
        fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
            self.0.open(ctx)
        }
        fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
            self.0.poll_events(timeout)
        }
        fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
            self.0.commit(watermarks)
        }
    }
    let (inner, shared, _script) = FakeSource::new();
    let chain_shared = Arc::new(ChainShared::default());
    let (sink, _drained) = test_sink();
    let log = Arc::clone(&shared);
    let runtime = assembled_runtime(
        stop_config(Duration::from_secs(600)),
        Plain(inner),
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options())
    .with_stop_clock(crate::clock::TestClock::frozen());
    runtime.shutdown_handle().trigger();
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "run() to return", || join.is_finished());
    assert_eq!(join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that a source whose `open` failed is not asked to hand back or to
/// flush its commits. Regression for #1674.
#[test]
fn a_source_that_failed_to_open_is_not_asked_to_stop_reading() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_prepared(
        stop_config(Duration::from_secs(600)),
        test_options(),
        |log| log.fail_open = true,
        move |runtime, _| runtime.with_stop_clock(clock),
        ok_chain,
    );
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("a source that failed to open must fail the run: {report:?}");
    };
    assert_eq!(
        failure.reason,
        "source open failed: source error (Fatal): scripted open failure: scripted cause"
    );
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 0);
    assert_eq!(h.shared.lock().unwrap().flush_commits_calls, 0);
}

/// A lane whose batch blocks, assigned and revoked, with the revocation
/// waiting on the blocked driver when this returns.
fn revoke_a_blocked_lane(h: &Harness) {
    assign_one_lane(h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the blocked batch pauses the lane", || {
        !h.shared.lock().unwrap().pauses.is_empty()
    });
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the revocation is delivered", || {
        h.shared
            .lock()
            .unwrap()
            .log
            .iter()
            .any(|e| e == "revoke-delivered")
    });
}

fn blocked_chain(shared: Arc<ChainShared>, log: Arc<Mutex<SourceLog>>) -> FakeChain {
    FakeChain {
        shared,
        log,
        mode: ChainMode::BlockForever,
        batches_seen: 0,
    }
}

/// Pins that a stop which arrives while a revocation waits on a driver held
/// by a blocked batch reaches that driver when the source reads nothing on,
/// so the run drains without waiting out the revocation's budget.
#[test]
fn a_stop_during_a_blocked_revocation_drains_at_once() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        blocked_chain,
    );
    revoke_a_blocked_lane(&h);
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.chain.consumed.load(Ordering::Relaxed), 0);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that while a revocation waits on a driver held by a blocked batch,
/// the controller lets the source renew what it holds on more than one pass.
/// Regression for #1278.
#[test]
fn a_revocation_waiting_on_its_drain_lets_the_source_renew() {
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(Duration::from_secs(600)),
        false,
        &clock,
        |_| None,
        blocked_chain,
    );
    revoke_a_blocked_lane(&h);
    wait_until(HANG, "the source renews during the wait", || {
        h.shared.lock().unwrap().renew_held_calls >= 2
    });
    h.shutdown.trigger();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that a revocation waiting on its drain during a stop's read phase
/// lets the source renew on each pass, the passes counted by the
/// `reading_on_stop` the same wait asks on each one.
#[test]
fn a_revocation_during_the_read_phase_renews_on_each_pass() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(drain_timeout),
        true,
        &clock,
        |_| None,
        blocked_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    revoke_a_blocked_lane(&h);
    let (asked, renewed) = {
        let log = h.shared.lock().unwrap();
        (log.reading_on_stop_calls, log.renew_held_calls)
    };
    wait_until(HANG, "five passes of the wait", || {
        h.shared.lock().unwrap().reading_on_stop_calls >= asked + 5
    });
    let (passes, renews) = {
        let log = h.shared.lock().unwrap();
        (
            log.reading_on_stop_calls - asked,
            log.renew_held_calls - renewed,
        )
    };
    // One `reading_on_stop` may precede the wait's first pass.
    assert!(
        renews + 1 >= passes,
        "{renews} renewals over {passes} passes"
    );
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_revoked_while_blocked(&h.shared);
}

/// The lane's batch blocked and its revocation reached the controller.
fn assert_revoked_while_blocked(shared: &SharedLog) {
    let log = shared.lock().unwrap();
    assert!(!log.pauses.is_empty(), "the batch never blocked");
    let revoked = log.log.iter().position(|e| e == "revoke-delivered");
    let stopped = log.log.iter().position(|e| e == "stop_reading");
    assert!(revoked.is_some() && revoked < stopped, "{:?}", log.log);
}

/// Pins that a stop request names whether it is set and when it was first
/// asked for.
#[test]
fn a_stop_request_reports_its_trigger() {
    let clock = crate::clock::TestClock::frozen();
    let runtime = assembled_runtime(
        test_config(1),
        FakeSource::new().0,
        |_thread| unreachable!("the runtime does not run"),
        test_sink().0,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_stop_clock(Arc::clone(&clock) as _);
    let handle = runtime.shutdown_handle();
    assert!(
        format!("{handle:?}").contains("set: false, at: None"),
        "{handle:?}"
    );
    handle.trigger();
    clock.advance(Duration::from_secs(1));
    handle.trigger();
    let printed = format!("{handle:?}");
    assert!(printed.contains("set: true, at: Some("), "{printed}");
}

/// Pins that a revocation during the stop's reading, waiting on a blocked
/// batch, ends at the reserve, so the hand-back and the drain still run.
#[test]
fn a_revocation_during_the_read_phase_ends_at_the_reserve() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(
        stop_config(drain_timeout),
        true,
        &clock,
        |_| None,
        blocked_chain,
    );
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    revoke_a_blocked_lane(&h);
    clock.advance(drain_timeout - crate::feed::STOP_RESERVE);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(h.shared.lock().unwrap().stop_reading_calls, 1);
    assert_revoked_while_blocked(&h.shared);
}

/// Pins that the drain deadline counts from the trigger: a stop asked for
/// before the source finished opening leaves the close what is left after
/// the open.
#[test]
fn the_drain_deadline_counts_from_the_trigger() {
    let drain_timeout = Duration::from_secs(600);
    let opening = Duration::from_secs(10);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let in_open = Arc::clone(&clock);
    let stop_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| {
            log.accept_feed = true;
            log.advance_in_open = Some((in_open, opening));
        },
        move |runtime, _| {
            let feed = Arc::new(HandingBackFeed::new("sqs"));
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            let runtime = runtime.with_stop_clock(stop_clock).with_feed(feed);
            runtime.shutdown_handle().trigger();
            runtime
        },
        ok_chain,
    );
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let feed = kept.lock().unwrap().take().unwrap();
    assert_eq!(*feed.closes.lock().unwrap(), vec![drain_timeout - opening]);
}

/// Pins that a close the feed rejects ends the run completed, with a
/// warning that carries the feed's reason.
#[test]
fn a_rejected_close_warns_with_its_reason() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    let feed = kept.lock().unwrap().clone().unwrap();
    h.shutdown.trigger();
    wait_until(HANG, "the close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    feed.reject_held_closes(&crate::feed::FeedError::new(
        crate::feed::FeedErrorKind::Retryable,
        "2 units not handed back",
    ));
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        warnings.iter().any(|line| {
            line.contains("did not close cleanly")
                && line.contains("error=")
                && line.contains("2 units not handed back")
        }),
        "{warnings:#?}"
    );
}

/// Pins that a close settled after the feed records it ends the run
/// completed, with no warning.
#[test]
fn a_close_settled_after_it_is_recorded_ends_the_run_completed() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(Duration::from_secs(600));
    cfg.feed = feed_section("sqs: {}");
    let kept = Arc::new(Mutex::new(None::<Arc<HandingBackFeed>>));
    let keep = Arc::clone(&kept);
    let h = start_stopping(
        cfg,
        false,
        &clock,
        move |_| {
            let feed = Arc::new(HandingBackFeed::new("sqs").holding_its_close());
            *keep.lock().unwrap() = Some(Arc::clone(&feed));
            Some(feed)
        },
        ok_chain,
    );
    let feed = kept.lock().unwrap().clone().unwrap();
    h.shutdown.trigger();
    wait_until(HANG, "the close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    feed.settle_held_closes();
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    let warnings = warn_lines(h.logs.lines());
    assert!(
        !warnings.iter().any(|line| line.contains("did not close")),
        "{warnings:#?}"
    );
}

/// Pins that a feed that does not hand back leaves the sink drain the whole
/// deadline.
#[test]
fn a_feed_that_does_not_hand_back_leaves_the_sink_the_whole_deadline() {
    let drain_timeout = Duration::from_secs(600);
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = stop_config(drain_timeout);
    cfg.feed = feed_section("memory: {}");
    let h = start_stopping(cfg, false, &clock, |_| None, ok_chain);
    h.script.lock().unwrap().push_back(Script::Drained);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
    assert_eq!(*h.sink_budgets.lock().unwrap(), vec![drain_timeout]);
}

/// Pins that an assignment during the stop's reading leaves the pipeline in
/// the draining state.
#[test]
fn an_assignment_during_the_read_phase_keeps_the_pipeline_draining() {
    let drain_timeout = Duration::from_secs(600);
    let mut cfg = stop_config(drain_timeout);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let clock = crate::clock::TestClock::frozen();
    let h = start_stopping(cfg, true, &clock, |_| None, ok_chain);
    h.shutdown.trigger();
    wait_until(HANG, "the read phase", || {
        h.shared.lock().unwrap().reading_on_stop_calls > 0
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let state = |name: &str| {
        spate_test::metric_value(
            &handle.render(),
            "spate_pipeline_state",
            &[("pipeline", pipeline_name.as_str()), ("state", name)],
        )
    };
    assert_eq!(state("draining"), Some(1.0));
    assert_eq!(state("running"), Some(0.0));
    clock.advance(drain_timeout);
    joined(&h);
    assert_eq!(h.join.join().unwrap().unwrap().state, ExitState::Completed);
}

/// Pins that SIGTERM begins the graceful stop, so the run drains and
/// returns.
#[cfg(unix)]
#[test]
fn a_sigterm_stops_the_run() {
    // A listener of the test's own replaces the default action first, so a
    // SIGTERM sent before the runtime listens does not end the test process.
    let signals = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _listener = signals.block_on(async { signal(SignalKind::terminate()).unwrap() });
    let mut options = test_options();
    options.handle_signals = true;
    let h = start_with(test_config(1), options, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    let pid = std::process::id().to_string();
    // The runtime's listener may not be installed yet, so the signal is
    // sent until the run ends.
    wait_until(HANG, "SIGTERM to stop the run", || {
        if h.join.is_finished() {
            return true;
        }
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(sent.success());
        std::thread::sleep(Duration::from_millis(50));
        false
    });
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
}

// ------------------------------------------------------- finished lanes --

/// Options whose lane-poll and idle-flush waits outlast any test, so a
/// parked thread turns only on the control messages a test sends.
fn parked_options() -> RuntimeOptions {
    RuntimeOptions {
        poll_timeout: Duration::from_secs(3600),
        idle_flush: Duration::from_secs(3600),
        ..test_options()
    }
}

/// [`test_config`] with the drain deadline an hour away. A run whose teardown
/// hangs gives up at that deadline and still returns, so a wait for the run to
/// end must not reach it.
fn unhurried_config() -> PipelineConfig {
    let mut cfg = test_config(1);
    cfg.checkpoint.drain_timeout = Duration::from_secs(3600);
    cfg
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

/// `count` batches of ten records each, from offset 0.
fn tens(count: i64) -> Vec<Vec<(i64, Vec<u8>)>> {
    let ranges: Vec<std::ops::Range<i64>> = (0..count).map(|i| i * 10..i * 10 + 10).collect();
    batches(&ranges)
}

/// Assign one lane per `(id, batches)` pair, each on partition `id`, with
/// `batches` batches of ten records.
fn assign(h: &Harness, lanes: &[(u32, i64)]) {
    let specs = lanes
        .iter()
        .map(|&(id, count)| LaneSpec {
            id: LaneId(id),
            partition: PartitionId(id),
            batches: tens(count),
        })
        .collect();
    h.script.lock().unwrap().push_back(Script::Assign(specs));
}

fn polls_of(h: &Harness, id: u32) -> usize {
    let log = h.shared.lock().unwrap();
    log.lane_polls
        .iter()
        .filter(|(l, _)| *l == LaneId(id))
        .count()
}

/// Wait for the poll after `lane`'s one batch, which the driver makes only
/// once it has read the clock for that batch's lull.
fn through_batch(h: &Harness, lane: u32) {
    wait_until(HANG, "the poll after the batch", || polls_of(h, lane) >= 2);
}

fn finished_calls(h: &Harness) -> usize {
    h.shared.lock().unwrap().finished_calls.values().sum()
}

fn flush_calls(h: &Harness) -> usize {
    h.chain.flushes.load(Ordering::Relaxed)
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

// ------------------------------------------------------- injected clock --

fn blocked_flush_chain(shared: Arc<ChainShared>, log: Arc<Mutex<SourceLog>>) -> FakeChain {
    FakeChain {
        shared,
        log,
        mode: ChainMode::FlushBlocked,
        batches_seen: 0,
    }
}

/// Options whose idle flush never fires within a test's advances.
fn no_idle_flush() -> RuntimeOptions {
    RuntimeOptions {
        idle_flush: Duration::from_secs(3600),
        ..test_options()
    }
}

/// Whether the log holds a `commit` after the revocation was delivered.
fn committed_after_revoke(h: &Harness) -> bool {
    let log = h.shared.lock().unwrap();
    log.log
        .iter()
        .position(|e| e == "revoke-delivered")
        .is_some_and(|at| log.log[at..].iter().any(|e| e == "commit"))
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

/// Hints `partition` and waits for the next pass, so a test may move the clock.
// The fake logs the hint as it hands it over, before the controller reads the
// clock for the window's end. Advancing earlier would move that end.
//
// `cfg(test)` is redundant for the compiler. cargo-mutants skips an item under
// exactly `cfg(test)`, and a mutant here only reopens that race.
#[cfg(test)]
fn hint(h: &Harness, partition: PartitionId) {
    let before = h.shared.lock().unwrap().hinted_at;
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![partition]));
    wait_until(HANG, "a poll after the hint", || {
        let log = h.shared.lock().unwrap();
        log.hinted_at != before
            && log
                .hinted_at
                .is_some_and(|at| log.poll_timeouts.len() > at + 1)
    });
}

/// The timeout of the controller's latest poll.
fn last_poll(h: &Harness) -> Duration {
    *h.shared.lock().unwrap().poll_timeouts.last().unwrap()
}

/// Asserts that a hinted partition is polled at the tightened cadence until
/// `window` has passed on the pipeline's clock, and at the ordinary cadence
/// after.
// Redundant for the compiler. cargo-mutants skips an item under exactly
// `cfg(test)`, and a mutant here only empties the tests that call it.
#[cfg(test)]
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

/// The acks [`start_with_pending_head`] withholds, and the switch that stops
/// it withholding more.
struct HeldAcks {
    held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>>,
    release: Arc<AtomicBool>,
}

impl HeldAcks {
    /// Resolve every held batch Delivered and withhold no more.
    fn release_acks(&self) {
        self.release.store(true, Ordering::Relaxed);
        self.held.lock().unwrap().clear();
    }
}

/// Starts a pipeline on `clock` whose chain withholds every ack, assigns one
/// lane of three batches covering offsets 0..30, and waits until all three
/// are held pending.
fn start_with_pending_head(
    cfg: PipelineConfig,
    clock: &Arc<crate::clock::TestClock>,
) -> (Harness, HeldAcks) {
    let acks = HeldAcks {
        held: Arc::new(Mutex::new(Vec::new())),
        release: Arc::new(AtomicBool::new(false)),
    };
    let held = Arc::clone(&acks.held);
    let release = Arc::clone(&acks.release);
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        clock,
        |runtime| runtime,
        move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::HoldAcks {
                held: Arc::clone(&held),
                release: Arc::clone(&release),
            },
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "every ack held", || {
        acks.held.lock().unwrap().len() == 3
    });
    passes(&h, 3);
    (h, acks)
}

/// A batch that stays pending ages the watermark gauge for as long as it
/// holds the watermark, and the gauge falls back to zero once the watermark
/// moves past it and nothing else is pending.
#[test]
fn a_pending_head_ages_the_watermark_gauge_until_the_watermark_moves() {
    let clock = crate::clock::TestClock::frozen();
    let interval = Duration::from_secs(60);
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.checkpoint.interval = interval;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let (h, acks) = start_with_pending_head(cfg, &clock);
    let age = || {
        family_series(
            &handle.render(),
            names::CHECKPOINT_WATERMARK_AGE_SECONDS,
            &pipeline_name,
        )
    };

    for _ in 0..6 {
        tick(&h, &clock, interval);
    }
    let held = age();
    assert!(
        held.len() == 1 && held[0].value >= 360.0,
        "a head pending for six intervals: {held:?}"
    );

    acks.release_acks();
    // Commits ride the tick, so each check moves the clock one interval.
    wait_until(HANG, "everything commits", || {
        clock.advance(interval);
        h.shared
            .lock()
            .unwrap()
            .committed
            .get(&PartitionId(0))
            .is_some_and(|&w| w >= 30)
    });
    tick(&h, &clock, interval);
    let moved = age();
    assert!(
        moved.len() == 1 && moved[0].value == 0.0,
        "nothing pending after the watermark moved: {moved:?}"
    );
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// A rebalance while batches stay pending, as during a sink outage, keeps the
/// watermark gauge aging from the revoked partition's head: the new
/// assignment registers nothing while the old batches hold the sink. The
/// gauge falls to zero once the held batches resolve.
#[test]
fn a_rebalance_keeps_the_watermark_gauge_aging_until_the_held_batches_resolve() {
    let clock = crate::clock::TestClock::frozen();
    let interval = Duration::from_secs(60);
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.checkpoint.interval = interval;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);
    let (h, acks) = start_with_pending_head(cfg, &clock);
    let age = || {
        family_series(
            &handle.render(),
            names::CHECKPOINT_WATERMARK_AGE_SECONDS,
            &pipeline_name,
        )
    };

    tick(&h, &clock, interval);
    {
        let mut script = h.script.lock().unwrap();
        script.push_back(Script::Revoke(vec![LaneId(0)]));
        script.push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: Vec::new(),
        }]));
    }
    wait_until(HANG, "the rebalance handled", || {
        h.script.lock().unwrap().is_empty()
    });
    passes(&h, 3);
    for _ in 0..5 {
        tick(&h, &clock, interval);
    }
    let held = age();
    assert!(
        held.len() == 1 && held[0].value >= 360.0,
        "a head pending for six intervals across a rebalance: {held:?}"
    );

    acks.release_acks();
    tick(&h, &clock, interval);
    let resolved = age();
    assert!(
        resolved.len() == 1 && resolved[0].value == 0.0,
        "nothing pending once the held batches resolved: {resolved:?}"
    );
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// Pins that a batch held pending past both `watermark_stuck` and
/// `stalled_fail_after` neither turns `/healthz` nor fails the run, and is
/// never named to the source as a stall. Only a failed head does either; a
/// healthy pipeline can hold a pending head that long under a long sink
/// `batch.linger`.
#[test]
fn a_pending_head_neither_turns_liveness_nor_counts_as_a_stall() {
    let clock = crate::clock::TestClock::frozen();
    let interval = Duration::from_secs(60);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = interval;
    cfg.checkpoint.stalled_fail_after = Duration::from_secs(120);
    let (h, acks) = start_with_pending_head(cfg, &clock);
    let addr = spate_test_support::admin_addr(&h.logs.lines()).expect("admin server bound");

    // The default `watermark_stuck` is 300 s.
    for _ in 0..6 {
        tick(&h, &clock, interval);
    }
    // A lane poll after the advance beats the driver's heart on the moved
    // clock, so only the watermark decides the answer.
    let polled = polls_of(&h, 0);
    wait_until(HANG, "a lane poll", || polls_of(&h, 0) > polled);
    let status = http_status(addr, "/healthz");
    let finished = h.join.is_finished();
    let stalled = h.shared.lock().unwrap().stalled.clone();
    acks.release_acks();
    h.shutdown.trigger();
    let report = h.join.join().unwrap().unwrap();

    assert_eq!(status, 200, "a pending head is not a stuck watermark");
    assert!(!finished, "a pending head must not fail the run");
    assert_eq!(stalled, Vec::<Vec<PartitionId>>::new());
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );
}

/// A watermark stuck past `watermark_stuck` on the pipeline's clock turns
/// `/healthz` to 503 while data is pending, and not at the threshold itself.
#[test]
fn a_stuck_watermark_turns_liveness_on_the_injected_clock() {
    let clock = crate::clock::TestClock::frozen();
    let interval = Duration::from_secs(60);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = interval;
    cfg.checkpoint.stalled_fail_after = Duration::from_secs(3600);
    let h = start_on_clock_with(
        cfg,
        no_idle_flush(),
        &clock,
        |runtime| runtime,
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::FailAckAtBatch(1),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    passes(&h, 3);
    let addr = spate_test_support::admin_addr(&h.logs.lines()).expect("admin server bound");
    let healthz = || {
        // A lane poll after the advance beats the driver's heart on the
        // moved clock, so only the watermark decides the answer.
        let polled = polls_of(&h, 0);
        wait_until(HANG, "a lane poll", || polls_of(&h, 0) > polled);
        http_status(addr, "/healthz")
    };

    // The default `watermark_stuck` is 300 s.
    for _ in 0..5 {
        tick(&h, &clock, interval);
    }
    assert_eq!(healthz(), 200, "a watermark at the threshold is not stuck");
    tick(&h, &clock, interval);
    assert_eq!(healthz(), 503);
    h.shutdown.trigger();
    let _ = h.join.join().unwrap();
}

/// The status code of a `GET path` to the admin server at `addr`.
fn http_status(addr: std::net::SocketAddr, path: &str) -> u16 {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr).expect("connect to admin");
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .expect("send request");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read response");
    response
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or_else(|| panic!("no status line in {response:?}"))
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

/// A stop's blocked flush ends at the lanes' deadline on the stop clock, so
/// the run returns once that clock reaches it.
#[test]
fn a_blocked_flush_ends_at_the_lanes_deadline_on_the_stop_clock() {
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
    let flushed = flush_calls(&h);
    h.shutdown.trigger();
    wait_until(HANG, "the drain's flush retrying", || {
        flush_calls(&h) >= flushed + 3
    });
    clock.advance(drain);
    joined(&h);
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

/// A startup error after the drivers spawn stops them with a flush deadline
/// on the stop clock, so a blocked flush ends once that clock reaches the
/// drain grace.
#[test]
fn a_startup_error_ends_a_blocked_flush_at_the_grace_on_the_stop_clock() {
    let clock = crate::clock::TestClock::frozen();
    let drain = Duration::from_secs(600);
    let stop_clock = Arc::clone(&clock);
    let h = start_prepared(
        stop_config(drain),
        no_idle_flush(),
        |_| {},
        move |runtime, _| {
            runtime
                .with_stop_clock(stop_clock)
                .refusing_spawn(Spawn::Controller)
        },
        blocked_flush_chain,
    );
    wait_until(HANG, "the stop's flush retrying", || flush_calls(&h) >= 3);
    assert!(!h.join.is_finished(), "the flush ended before the grace");
    clock.advance(drain);
    joined(&h);
    let result = h.join.join().unwrap();
    assert!(
        matches!(result, Err(super::runtime::StartError::Io(_))),
        "{result:?}"
    );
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

/// A sink check that refuses its sink fails the run with its reason on the
/// controller's next pass, with no commit tick to wait for.
#[test]
fn a_refused_sink_fails_the_run_without_a_commit_tick() {
    let clock = crate::clock::TestClock::frozen();
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(60);
    let h = start_on_clock(cfg, &clock, |runtime| runtime, ok_chain);
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "the batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.sink_failures.refuse("default", "the remote changed");
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
}

/// A check that refuses its sink during a commit tick fails the run before
/// the source hears of a stall, so a batch the refusal abandoned is never
/// handed to the source to act on, as a seeded source would fail its unit
/// back.
#[test]
fn a_sink_refused_during_a_tick_names_no_stall_to_the_source() {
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
            mode: ChainMode::FailAckAtBatch(2),
            batches_seen: 0,
        },
    );
    assign_one_lane(&h, &[0..10, 10..20, 20..30]);
    wait_until(HANG, "every batch consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 30
    });
    passes(&h, 3);
    // The tick's commit of the first batch runs this after the top of the
    // pass has read the register.
    let failures = h.sink_failures.clone();
    h.shared.lock().unwrap().in_commit = Some(Box::new(move || {
        failures.refuse("default", "the remote changed");
    }));
    clock.advance(Duration::from_secs(60));
    wait_until(HANG, "run to return", || h.join.is_finished());
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
    let log = h.shared.lock().unwrap();
    assert_eq!(
        log.committed.get(&PartitionId(0)),
        Some(&10),
        "the tick committed"
    );
    assert!(log.stalled.is_empty(), "named a stall: {:?}", log.stalled);
}

/// A sink with a check and no probe still has its check run, and a `Fatal`
/// answer fails the run naming the sink.
#[test]
fn a_check_without_a_probe_runs_and_fails_the_run() {
    let (source, shared, _script) = FakeSource::new();
    let (mut sink, _drained) = test_sink();
    let check: super::SinkCheckFn =
        Box::new(|| Box::pin(async { Err(SinkError::fatal("the remote changed")) }));
    sink.checks = vec![SinkCheck {
        sink: "default".into(),
        check,
        metrics: check_gauge("default").0,
    }];
    let chain_shared = Arc::new(ChainShared::default());
    let runtime = assembled_runtime(
        test_config(1),
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&shared)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    let join = std::thread::spawn(move || runtime.run());
    wait_until(HANG, "the check fails the run", || join.is_finished());
    let report = join.join().unwrap().unwrap();
    let ExitState::Failed(failure) = report.state else {
        panic!("the check must fail the run: {:?}", report.state);
    };
    assert_eq!(failure.component, "sink");
    assert_eq!(
        failure.reason,
        "sink `default`: sink error (Fatal): the remote changed"
    );
}

/// A check that refuses its sink while the sink drains, after the
/// controller's loop has ended, still fails a run that was stopping cleanly.
#[test]
fn a_sink_refused_during_the_drain_fails_the_run() {
    let (source, shared, _script) = FakeSource::new();
    let failures = SinkFailures::new();
    let (queues, receivers) = shard_queues(1, 8);
    let refusing = failures.clone();
    let drain: super::SinkDrainFn = Box::new(move |_budget| {
        Box::pin(async move {
            let _receivers = receivers;
            refusing.refuse("default", "the remote changed");
            DrainReport::default()
        })
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness::default(),
        checks: Vec::new(),
        failures,
    };
    let chain_shared = Arc::new(ChainShared::default());
    let runtime = assembled_runtime(
        test_config(1),
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&shared)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
    )
    .with_options(test_options());
    runtime.shutdown_handle().trigger();
    let report = runtime.run().unwrap();
    assert_eq!(
        report.state,
        ExitState::Failed(FatalError::new(
            "sink",
            "sink `default`: the remote changed"
        ))
    );
}

/// A check run each round by [`super::runtime::probe_sinks`], answering
/// from `answers` in turn and `Ok` once they run out, and counting its calls,
/// with a reader of its gauge.
fn scripted_check(
    sink: &str,
    answers: Vec<Option<ErrorClass>>,
    calls: &Arc<AtomicUsize>,
) -> (SinkCheck, impl Fn() -> f64 + use<>) {
    let answers = Arc::new(Mutex::new(VecDeque::from(answers)));
    let calls = Arc::clone(calls);
    let check: super::SinkCheckFn = Box::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
        let answer = answers.lock().unwrap().pop_front().flatten();
        Box::pin(async move {
            match answer {
                Some(class) => Err(SinkError::from_class(class, "scripted check")),
                None => Ok(()),
            }
        })
    });
    let (metrics, failing) = check_gauge(sink);
    (
        SinkCheck {
            sink: sink.into(),
            check,
            metrics,
        },
        failing,
    )
}

/// A check's `spate_sink_check_failing` handle on a recorder of its own, and
/// a reader of its value. Each call takes labels of its own, as the series has
/// one owner per process.
fn check_gauge(sink: &str) -> (crate::metrics::SinkCheckMetrics, impl Fn() -> f64 + use<>) {
    use crate::metrics::names;

    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let labels = crate::metrics::ComponentLabels::new(
        format!("check-{}", NEXT.fetch_add(1, Ordering::Relaxed)),
        sink.to_owned(),
        "test",
    );
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let metrics = metrics::with_local_recorder(&recorder, || {
        crate::metrics::SinkCheckMetrics::try_new(&labels).expect("labels of its own")
    });
    let read = move || {
        spate_test::metric_value(&handle.render(), names::SINK_CHECK_FAILING, &[])
            .expect("the gauge is registered")
    };
    (metrics, read)
}

/// Run `body` on a paused current-thread runtime, so each `sleep` in it
/// moves the probe loop's 5 s and 30 s rounds at once.
fn paused(body: impl std::future::Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(body);
}

/// Health with every condition met but the ones a test registers, as the
/// runtime leaves it for a pipeline with no probe.
fn ready_health() -> Arc<crate::admin::HealthState> {
    let health = crate::admin::HealthState::new(0, crate::admin::HealthThresholds::default());
    health.set_assignment_received(true);
    health.set_sinks_connected(true);
    health
}

/// A `Fatal` check refuses its sink and fails the run once, reads not ready
/// from then on, and is not run again: a later `Ok` cannot make the sink
/// ready or writable. The gauge keeps the round before's answer, here `0`.
#[test]
fn a_fatal_check_refuses_its_sink_for_the_rest_of_the_run() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check("a", vec![None, Some(ErrorClass::Fatal)], &calls);
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    assert!(health.unready().is_empty(), "{:?}", health.unready());
    paused(async {
        let task = watch(Vec::new(), runs, &health);
        tokio::time::sleep(Duration::from_secs(120)).await;
        drop(task);
    });
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "a refused sink's check is not run again"
    );
    assert_eq!(
        failures.run_failure().get(),
        Some(FatalError::new(
            "sink",
            "sink `a`: sink error (Fatal): scripted check"
        ))
    );
    assert!(failures.refusal("a").get().is_some());
    assert_eq!(health.unready(), ["sink `a` refused by its check"]);
    assert_eq!(failing(), 0.0, "a refusal does not set the gauge");
}

/// A `Fatal` answer after a round that could not tell leaves the gauge at
/// `1`: the gauge reports the last round that could not tell, and the
/// condition carries the refusal.
#[test]
fn a_fatal_check_after_a_failing_round_leaves_its_gauge() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check(
        "a",
        vec![Some(ErrorClass::Retryable), Some(ErrorClass::Fatal)],
        &calls,
    );
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    paused(async {
        let task = watch(Vec::new(), runs, &health);
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(task);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(health.unready(), ["sink `a` refused by its check"]);
    assert_eq!(failing(), 1.0);
}

/// A check that cannot tell, `Retryable` or `RecordLevel`, leaves readiness
/// alone, refuses nothing and sets its gauge until a round passes. Rounds run
/// every 5 s while it fails. It warns on the first failing round only, and
/// says when it passes again.
#[test]
fn a_check_that_cannot_tell_leaves_readiness_and_sets_its_gauge() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let (check, failing) = scripted_check(
        "a",
        vec![Some(ErrorClass::Retryable), Some(ErrorClass::RecordLevel)],
        &calls,
    );
    let runs = vec![super::runtime::SinkCheckRun::new(check, &health, &failures)];
    assert!(
        health.unready().is_empty(),
        "ready before a round: {:?}",
        health.unready()
    );
    assert_eq!(failing(), 0.0, "not failing before a round");
    let logs = LogCapture::new();
    let count = |needle: &str| {
        logs.lines()
            .iter()
            .filter(|line| line.contains(needle))
            .count()
    };
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(Vec::new(), runs, &health);
            // Rounds at 0 s and 5 s fail; the round at 10 s passes.
            for round in 1..=2 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                assert_eq!(calls.load(Ordering::SeqCst), round);
                assert!(
                    health.unready().is_empty(),
                    "round {round}: {:?}",
                    health.unready()
                );
                assert_eq!(failing(), 1.0, "round {round}");
                assert_eq!(failures.run_failure().get(), None, "round {round}");
                assert!(failures.refusal("a").get().is_none(), "round {round}");
                assert_eq!(count("could not tell"), 1, "round {round}");
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            assert_eq!(failing(), 0.0);
            assert_eq!(count("passes again"), 1);
            // Passing, the next round waits 30 s.
            tokio::time::sleep(Duration::from_secs(28)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            drop(task);
        })
    });
}

/// A check that stops answering is cut off after 30 s and counts as unable
/// to tell, setting its gauge, so the probe and the other checks keep running
/// and readiness stays as the probe leaves it.
#[test]
fn a_check_that_never_answers_sets_its_gauge_and_not_the_probe() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let probes = Arc::new(AtomicUsize::new(0));
    let probe: super::SinkProbeFn = {
        let probes = Arc::clone(&probes);
        Box::new(move |_| {
            probes.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let hanging: super::SinkCheckFn = {
        let calls = Arc::clone(&calls);
        Box::new(move || {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                if !first {
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        })
    };
    let (metrics, failing) = check_gauge("a");
    let runs = vec![super::runtime::SinkCheckRun::new(
        SinkCheck {
            sink: "a".into(),
            check: hanging,
            metrics,
        },
        &health,
        &failures,
    )];
    paused(async {
        let task = watch(vec![("b".into(), probe)], runs, &health);
        // Rounds start at 0 s and 30 s; the second check is cut off at 60 s,
        // and rounds then start at 65 s and 100 s.
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        // The second check is still waited on just before its cut-off, and
        // counts as unable to tell just after it.
        tokio::time::sleep(Duration::from_secs(28)).await;
        assert_eq!(probes.load(Ordering::SeqCst), 2);
        assert_eq!(failing(), 0.0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(failing(), 1.0);
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(probes.load(Ordering::SeqCst), 4);
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
    assert_eq!(
        failures.run_failure().get(),
        None,
        "a check that never answers refuses nothing"
    );
}

/// A sink's probe that never answers is cut off after 30 s and fails the
/// probe, naming the sink, so the checks after it still run every round.
#[test]
fn a_probe_that_never_answers_fails_and_the_checks_still_run() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let silent: super::SinkProbeFn = Box::new(|_| Box::pin(std::future::pending()));
    let calls = Arc::new(AtomicUsize::new(0));
    let runs = vec![super::runtime::SinkCheckRun::new(
        scripted_check("a", Vec::new(), &calls).0,
        &health,
        &failures,
    )];
    let logs = LogCapture::new();
    let count = || {
        logs.lines()
            .iter()
            .filter(|line| line.contains("sink `b` probe did not answer within 30s"))
            .count()
    };
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), silent)], runs, &health);
            // Probes end at 30 s and 65 s, each followed by the check.
            tokio::time::sleep(Duration::from_secs(29)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(health.unready(), ["awaiting sink connection"]);
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(health.unready(), ["awaiting sink connection"]);
            assert_eq!(count(), 1);
            tokio::time::sleep(Duration::from_secs(35)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(count(), 2);
            drop(task);
        })
    });
}

/// Replicas `usize` of one shard: each from `silent_from` on never answers,
/// `failing` fails at once, and the rest answer at once.
#[derive(Clone)]
struct ReplicaWriter {
    silent_from: usize,
    failing: Option<usize>,
    asked: Arc<AtomicUsize>,
}

impl ReplicaWriter {
    fn new(silent_from: usize, failing: Option<usize>) -> Self {
        ReplicaWriter {
            silent_from,
            failing,
            asked: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// An `endpoint_probe` of one shard of `replicas`, labelled `b-0-<n>`.
    fn probe(&self, replicas: usize) -> super::SinkProbeFn {
        let endpoints = Arc::new(vec![(0..replicas).collect::<Vec<usize>>()]);
        let labels = crate::sink::default_replica_labels("b", &endpoints);
        crate::sink::endpoint_probe(self.clone(), endpoints, labels)
    }
}

impl crate::sink::ShardWriter for ReplicaWriter {
    type Endpoint = usize;
    async fn write_batch(&self, _: &usize, _: &crate::sink::SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }
    async fn probe(&self, replica: &usize) -> Result<(), SinkError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if self.failing == Some(*replica) {
            return Err(SinkError::retryable("refused"));
        }
        if *replica >= self.silent_from {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

/// Health with every condition met but the sinks' connection, which no
/// probe has answered yet.
fn unprobed_health() -> Arc<crate::admin::HealthState> {
    let health = crate::admin::HealthState::new(0, crate::admin::HealthThresholds::default());
    health.set_assignment_received(true);
    health
}

/// The sinks' probe task and readiness task, as the runtime spawns them.
/// Dropping it aborts both.
struct Watched {
    probe: crate::task::TaskHandle<()>,
    _readiness: crate::task::TaskHandle<()>,
}

/// `probe` with its gauges, for a sink of `shards` shards of two replicas
/// labelled `{sink}-{shard}-{replica}`.
fn measured(
    sink: &str,
    shards: usize,
    probe: super::SinkProbeFn,
) -> (super::SinkProbeFn, crate::metrics::SinkProbeMetrics) {
    let labels = crate::metrics::ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name(sink),
        "fake",
    );
    let replicas = crate::sink::default_replica_labels(sink, &vec![vec![(); 2]; shards]);
    let metrics =
        crate::metrics::SinkProbeMetrics::try_new(&labels, &replicas).expect("labels of its own");
    (probe, metrics)
}

/// A recorder for one test, and a reader of its probe gauge by replica label.
fn probe_gauge() -> (
    metrics_exporter_prometheus::PrometheusRecorder,
    impl Fn(&str) -> f64,
) {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let failing = move |replica: &str| {
        spate_test::metric_value(
            &handle.render(),
            names::SINK_REPLICA_PROBE_FAILING,
            &[("replica", replica)],
        )
        .expect("registered with the probe")
    };
    (recorder, failing)
}

/// Watch `probes`, each a sink of one idle shard with no pool behind it, and
/// run `checks` with them.
fn watch(
    probes: Vec<(String, super::SinkProbeFn)>,
    checks: Vec<super::runtime::SinkCheckRun>,
    health: &Arc<crate::admin::HealthState>,
) -> Watched {
    let wake = crate::sink::ReadinessWake::default();
    let sinks = probes
        .into_iter()
        .map(|(sink, probe)| crate::sink::SinkReadiness {
            probe: Some(measured(&sink, 1, probe)),
            sink,
            shards: vec![crate::sink::ShardReadiness::detached(1, true, &wake)],
        })
        .collect();
    watch_readiness(crate::sink::Readiness { sinks, wake }, checks, health)
}

/// One sink of `shards` idle shards with no pool behind them, probed by
/// `probe`.
fn probed(sink: &str, probe: super::SinkProbeFn, shards: usize) -> crate::sink::Readiness {
    let wake = crate::sink::ReadinessWake::default();
    crate::sink::Readiness {
        sinks: vec![crate::sink::SinkReadiness {
            sink: sink.into(),
            probe: Some(measured(sink, shards, probe)),
            shards: (0..shards)
                .map(|_| crate::sink::ShardReadiness::detached(1, true, &wake))
                .collect(),
        }],
        wake,
    }
}

/// Spawn the runtime's probe task and readiness task over `readiness`.
fn watch_readiness(
    readiness: crate::sink::Readiness,
    checks: Vec<super::runtime::SinkCheckRun>,
    health: &Arc<crate::admin::HealthState>,
) -> Watched {
    let (probe, readiness) = super::runtime::watch_sinks(
        readiness,
        checks,
        Arc::clone(health),
        &tokio::runtime::Handle::current(),
    )
    .into_parts();
    Watched {
        probe,
        _readiness: readiness,
    }
}

/// A probe that runs `round` with its round's number, from 1.
fn probe_by_round<F, Fut>(round: F) -> super::SinkProbeFn
where
    F: Fn(usize, crate::sink::ProbeRound) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), SinkError>> + Send + 'static,
{
    let rounds = AtomicUsize::new(0);
    Box::new(move |probe_round| {
        let n = rounds.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(round(n, probe_round))
    })
}

/// The lines in `logs` that contain every one of `needles`.
fn count_lines(logs: &LogCapture, needles: &[&str]) -> usize {
    logs.lines()
        .iter()
        .filter(|line| needles.iter().all(|needle| line.contains(needle)))
        .count()
}

const REPLICA_FAILED: &str = "sink replica failed its readiness probe";

/// A replica that never answers holds no readiness while another replica of
/// its shard answers. The warning names the sink, the shard and the replica
/// once it reaches `REPLICA_PROBE_TIMEOUT`, and is not repeated while the
/// replica stays silent.
#[test]
fn the_probe_warning_names_a_silent_replica() {
    let health = unprobed_health();
    let probe = ReplicaWriter::new(1, None).probe(2);
    let logs = LogCapture::new();
    let named = || {
        count_lines(
            &logs,
            &[REPLICA_FAILED, "sink=b", "shard=0", "replica=b-0-1"],
        )
    };
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            tokio::time::sleep(crate::sink::REPLICA_PROBE_TIMEOUT - Duration::from_millis(2)).await;
            assert_eq!(named(), 0);
            tokio::time::sleep(Duration::from_millis(2)).await;
            assert_eq!(named(), 1, "{:?}", logs.lines());
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            // The next round, 30 s after this one, finds it silent again.
            tokio::time::sleep(Duration::from_secs(45)).await;
            assert_eq!(named(), 1, "{:?}", logs.lines());
            assert_eq!(count_lines(&logs, &["sink probe failed"]), 0);
            drop(task);
        })
    });
}

/// A round that covered every shard keeps the sink ready when its bound cuts
/// it off with replicas still unanswered, and says so once.
#[test]
fn a_covered_round_cut_off_at_its_bound_stays_ready() {
    let health = unprobed_health();
    let probe = ReplicaWriter::new(1, None).probe(201);
    let logs = LogCapture::new();
    let cut_off = || count_lines(&logs, &["before every replica answered", "sink=b"]);
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            tokio::time::sleep(crate::sink::CHECK_TIMEOUT).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            assert_eq!(cut_off(), 1, "{:?}", logs.lines());
            // The next round starts 30 s later and is cut off again.
            tokio::time::sleep(Duration::from_secs(61)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            assert_eq!(cut_off(), 1, "{:?}", logs.lines());
            drop(task);
        })
    });
}

/// A round that ends `Err` uncovers each shard it left undecided, and a shard
/// it covered stays covered.
#[test]
fn an_error_uncovers_only_the_shards_a_round_left_undecided() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        tokio::time::sleep(Duration::from_millis(5)).await;
        Err(SinkError::retryable("lost"))
    });
    let readiness = probed("b", probe, 2);
    let shards = readiness.sinks[0].shards.clone();
    paused(async {
        let task = watch_readiness(readiness, Vec::new(), &health);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(shards[0].ready());
        assert!(!shards[1].ready(), "undecided");
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(shards[0].ready(), "covered before the error");
        assert!(!shards[1].ready());
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// The sinks' rounds run at once, and the sinks read ready once every one
/// has covered, before any round ends.
#[test]
fn the_sinks_are_ready_once_every_sink_is_covered() {
    let health = unprobed_health();
    let covered_after = |millis: u64| {
        probe_by_round(move |_, round| async move {
            tokio::time::sleep(Duration::from_millis(millis)).await;
            round.covered(0);
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        })
    };
    let probes = vec![
        ("a".to_owned(), covered_after(1)),
        ("b".to_owned(), covered_after(5)),
    ];
    paused(async {
        let task = watch(probes, Vec::new(), &health);
        tokio::time::sleep(Duration::from_millis(4)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
}

/// A sink that loses a shard mid-round reads not ready at once, before its
/// round ends.
#[test]
fn a_lost_shard_clears_readiness_at_once() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        if n == 1 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
        round.uncovered(0);
        tokio::time::sleep(Duration::from_secs(10)).await;
        Err(SinkError::retryable("shard 0 has no replica that answers"))
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        // The second round starts at 30 s.
        tokio::time::sleep(Duration::from_secs(30) + Duration::from_millis(2)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// A round that ends ready keeps the 30 s recheck while one replica fails.
#[test]
fn a_ready_round_with_a_failing_replica_rechecks_in_30_seconds() {
    let health = unprobed_health();
    let replicas = ReplicaWriter::new(usize::MAX, Some(1));
    let probe = replicas.probe(2);
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        assert_eq!(replicas.asked.load(Ordering::SeqCst), 2, "one round");
        tokio::time::sleep(Duration::from_secs(25)).await;
        assert_eq!(replicas.asked.load(Ordering::SeqCst), 4, "two rounds");
        drop(task);
    });
}

/// A replica warns when it starts failing, not each round it fails, and says
/// when it answers again.
#[test]
fn a_failing_replica_logs_on_change() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        if n < 3 {
            round.failed(0, "b-0-1", &SinkError::retryable("refused"));
        } else {
            round.answered(0, "b-0-1");
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // Rounds at 0, 30 and 60 s.
            tokio::time::sleep(Duration::from_secs(61)).await;
            drop(task);
        })
    });
    assert_eq!(
        count_lines(&logs, &[REPLICA_FAILED, "replica=b-0-1", "refused"]),
        1
    );
    assert_eq!(
        count_lines(
            &logs,
            &["answers its readiness probe again", "replica=b-0-1"]
        ),
        1
    );
}

/// A replica a round does not reach keeps the state it had, so it warns
/// once while it fails across rounds that skip it, and says when it answers
/// again.
#[test]
fn a_replica_a_round_does_not_reach_keeps_its_state() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        match n {
            1 | 3 => round.failed(0, "b-0-1", &SinkError::retryable("refused")),
            4 => round.answered(0, "b-0-1"),
            _ => {}
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::INFO, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // Rounds at 0, 30, 60 and 90 s.
            tokio::time::sleep(Duration::from_secs(91)).await;
            drop(task);
        })
    });
    assert_eq!(count_lines(&logs, &[REPLICA_FAILED, "replica=b-0-1"]), 1);
    assert_eq!(
        count_lines(
            &logs,
            &["answers its readiness probe again", "replica=b-0-1"]
        ),
        1
    );
}

/// The probe gauge reads 1 for the replica that fails and 0 for its peer,
/// keeps that through a round that does not reach the replica, and reads 0
/// once it answers. A label the sink does not have moves nothing.
#[test]
fn the_probe_gauge_follows_each_replicas_answer() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        round.answered(0, "b-0-0");
        round.failed(0, "stranger", &SinkError::retryable("refused"));
        match n {
            1 => round.failed(0, "b-0-1", &SinkError::retryable("refused")),
            3 => round.answered(0, "b-0-1"),
            _ => {}
        }
        Ok(())
    });
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        assert_eq!(failing("b-0-1"), 0.0, "before the first round");
        // Rounds at 0, 30 and 60 s.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!((failing("b-0-0"), failing("b-0-1")), (0.0, 1.0));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(failing("b-0-1"), 1.0, "not reached this round");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(failing("b-0-1"), 0.0, "answered");
        drop(task);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// Replicas that answer for every shard, one per shard in the same zone,
/// stop answering at once, more of them than a round gets past. The sink
/// reads not ready for at most one round, and each silent replica warns once.
#[test]
fn a_zone_of_answering_replicas_going_silent_costs_one_round() {
    const SHARDS: usize = 1000;
    #[derive(Clone)]
    struct ZoneWriter {
        down: Arc<AtomicBool>,
    }
    impl crate::sink::ShardWriter for ZoneWriter {
        type Endpoint = (usize, usize);
        async fn write_batch(
            &self,
            _: &(usize, usize),
            _: &crate::sink::SealedBatch,
        ) -> Result<(), SinkError> {
            Ok(())
        }
        async fn probe(&self, at: &(usize, usize)) -> Result<(), SinkError> {
            tokio::time::sleep(Duration::from_millis(1)).await;
            if at.1 == 0 && self.down.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }
    let health = unprobed_health();
    let down = Arc::new(AtomicBool::new(false));
    let endpoints: Arc<Vec<Vec<(usize, usize)>>> = Arc::new(
        (0..SHARDS)
            .map(|shard| (0..3).map(|replica| (shard, replica)).collect())
            .collect(),
    );
    let labels = crate::sink::default_replica_labels("b", &endpoints);
    let writer = ZoneWriter {
        down: Arc::clone(&down),
    };
    let probe = crate::sink::endpoint_probe(writer, endpoints, labels);
    let logs = LogCapture::new();
    let mut not_ready_secs = 0;
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch_readiness(probed("b", probe, SHARDS), Vec::new(), &health);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            down.store(true, Ordering::SeqCst);
            for _ in 0..600 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if !health.unready().is_empty() {
                    not_ready_secs += 1;
                }
            }
            drop(task);
        })
    });
    // One round cut off with no shard covered, then the 5 s recheck.
    assert!(not_ready_secs <= 5, "{not_ready_secs} s not ready");
    let warned: Vec<String> = logs
        .lines()
        .iter()
        .filter(|line| line.contains(REPLICA_FAILED))
        .filter_map(|line| line.split_whitespace().find(|f| f.starts_with("replica=")))
        .map(str::to_owned)
        .collect();
    let distinct: std::collections::BTreeSet<&String> = warned.iter().collect();
    assert!(
        warned.len() > 3 * crate::sink::REPLICAS_AT_ONCE.get(),
        "{}",
        warned.len()
    );
    assert_eq!(warned.len(), distinct.len(), "a replica warned twice");
}

/// A round that is cut off after one that heard every replica warns, once.
#[test]
fn a_cut_off_after_a_full_round_warns() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, round| async move {
        round.covered(0);
        if n > 1 {
            std::future::pending::<()>().await;
        }
        Ok(())
    });
    let logs = LogCapture::new();
    logs.during(tracing::Level::WARN, || {
        paused(async {
            let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
            // The second round starts at 30 s and is cut off at 60 s.
            tokio::time::sleep(Duration::from_secs(61)).await;
            assert!(health.unready().is_empty(), "{:?}", health.unready());
            drop(task);
        })
    });
    assert_eq!(count_lines(&logs, &["before every replica answered"]), 1);
}

/// A round starts undecided, so a sink that was not ready reads ready again
/// once a later round covers.
#[test]
fn a_round_after_a_failed_one_starts_undecided() {
    let health = unprobed_health();
    let probe = probe_by_round(|n, _| async move {
        if n == 1 {
            Err(SinkError::retryable("down"))
        } else {
            Ok(())
        }
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        // The second round starts 5 s after a failed one.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(health.unready().is_empty(), "{:?}", health.unready());
        drop(task);
    });
}

/// A round that lost a shard stays uncovered when it later reports covered
/// and ends `Ok`.
#[test]
fn an_uncovered_round_stays_uncovered() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.uncovered(0);
        round.covered(0);
        Ok(())
    });
    paused(async {
        let task = watch(vec![("b".into(), probe)], Vec::new(), &health);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        drop(task);
    });
}

/// A probe that panics after its round covered leaves the sinks not
/// connected, so `/readyz` does not keep the covered answer.
#[test]
fn a_probe_that_panics_after_covering_is_not_ready() {
    let health = unprobed_health();
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        tokio::time::sleep(Duration::from_millis(5)).await;
        panic!("scripted panic");
    });
    let joined = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut probing = watch(vec![("b".into(), probe)], Vec::new(), &health);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.ready(), "covered at once");
            let joined = tokio::time::timeout(Duration::from_secs(120), &mut probing.probe)
                .await
                .expect("the probe loop ends within the deadline");
            // The readiness task runs on the wake the panic leaves.
            tokio::time::sleep(Duration::from_millis(1)).await;
            joined
        });
    assert!(joined.unwrap_err().is_panic());
    assert!(!health.ready(), "readiness kept the covered answer");
}

/// Each check runs every round, whatever the probe answered and whether
/// another sink's check panicked.
#[test]
fn every_check_runs_past_a_failed_probe_and_a_panicking_check() {
    let health = ready_health();
    let failures = SinkFailures::new();
    let probe: super::SinkProbeFn =
        Box::new(|_| Box::pin(async { Err(SinkError::retryable("replica down")) }));
    let panicking: super::SinkCheckFn = Box::new(|| Box::pin(async { panic!("scripted panic") }));
    let calls = Arc::new(AtomicUsize::new(0));
    let (metrics, failing) = check_gauge("a");
    let runs = vec![
        super::runtime::SinkCheckRun::new(
            SinkCheck {
                sink: "a".into(),
                check: panicking,
                metrics,
            },
            &health,
            &failures,
        ),
        super::runtime::SinkCheckRun::new(
            scripted_check("b", Vec::new(), &calls).0,
            &health,
            &failures,
        ),
    ];
    paused(async {
        let task = watch(vec![("p".into(), probe)], runs, &health);
        // A failing probe holds the 5 s cadence: rounds at 0, 5 and 10 s.
        tokio::time::sleep(Duration::from_secs(11)).await;
        assert!(
            !task.probe.is_finished(),
            "the probe task outlives a panicking check"
        );
        drop(task);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(health.unready(), ["awaiting sink connection"]);
    assert_eq!(failing(), 1.0, "a panic could not tell");
    assert_eq!(failures.run_failure().get(), None, "a panic is no answer");
}

/// Pins that a sink probe panicking after a successful probe turns readiness
/// off, so `/readyz` does not keep the last answer once nothing updates it.
#[test]
fn a_panicking_probe_does_not_leave_readiness_stale() {
    let health = crate::admin::HealthState::new(0, crate::admin::HealthThresholds::default());
    health.set_assignment_received(true);
    let calls = Arc::new(AtomicUsize::new(0));
    let probe: super::SinkProbeFn = {
        let calls = Arc::clone(&calls);
        Box::new(move |_| {
            assert_eq!(calls.fetch_add(1, Ordering::SeqCst), 0, "the probe panics");
            Box::pin(async { Ok(()) })
        })
    };
    let joined = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let mut probing = watch(vec![("p".into(), probe)], Vec::new(), &health);
            // Time is paused, so the 30 s recheck passes at once.
            let joined = tokio::time::timeout(Duration::from_secs(120), &mut probing.probe)
                .await
                .expect("the probe loop ends within the deadline");
            // The readiness task runs on the wake the panic leaves.
            tokio::time::sleep(Duration::from_millis(1)).await;
            joined
        });
    assert!(joined.unwrap_err().is_panic());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(!health.ready(), "readiness kept the last probe's answer");
}

/// `FakeChain` holds a batch's ack before the batch's first payload can move
/// `consumed`. Regression for #1754.
#[test]
fn the_fake_holds_the_ack_before_consumed_can_move() {
    struct Watching {
        held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>>,
        ack: crate::checkpoint::AckRef,
        left: usize,
        held_at_first_payload: Option<usize>,
    }
    impl<'a> crate::source::PayloadBatch<'a> for Watching {
        fn next_payload(&mut self) -> Option<crate::record::RawPayload<'a>> {
            if self.left == 0 {
                return None;
            }
            self.left -= 1;
            self.held_at_first_payload
                .get_or_insert_with(|| self.held.lock().unwrap().len());
            Some(crate::record::RawPayload::new(b"x", PartitionId(0), 0, 0))
        }
        fn ack(&self) -> &crate::checkpoint::AckRef {
            &self.ack
        }
    }
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::default();
    for mode in [
        ChainMode::HoldAcks {
            held: Arc::clone(&held),
            release: Arc::new(AtomicBool::new(false)),
        },
        ChainMode::HoldAcksUntilFlush {
            held: Arc::clone(&held),
        },
    ] {
        held.lock().unwrap().clear();
        let mut chain = FakeChain {
            shared: Arc::default(),
            log: Arc::default(),
            mode,
            batches_seen: 0,
        };
        let (ack, _rx) = crate::checkpoint::AckRef::test_pair();
        let mut batch = Watching {
            held: Arc::clone(&held),
            ack,
            left: 2,
            held_at_first_payload: None,
        };
        chain.push_batch(&mut batch, 0);
        assert_eq!(batch.held_at_first_payload, Some(1));
    }
}

/// Sends on its channel when dropped.
struct SendOnDrop(mpsc::Sender<()>);

impl Drop for SendOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Runs once, on the thread that reaches it.
type Hook = Box<dyn FnOnce() + Send>;

/// A source that hands its calls to a [`FakeSource`], runs each hook before
/// its first call of that name, or when it drops, and keeps no handle to a
/// feed, so the runtime's handle is the feed's last.
struct HookedSource {
    inner: FakeSource,
    on_drop: Option<Hook>,
    on_open: Option<Hook>,
    on_poll: Option<Hook>,
    on_stop_reading: Option<Hook>,
    on_commit: Option<Hook>,
    on_flush: Option<Hook>,
    /// Shared, so a test can set it while the source runs.
    on_pause: Arc<Mutex<Option<Hook>>>,
    /// Claim the gauge `depth` in `attach_metrics`, as a connector would.
    claim_gauge: bool,
    claimed: Option<crate::metrics::ClaimedGauge>,
    /// Refuse the feed in `configure_feed`.
    refuse_feed: bool,
}

impl HookedSource {
    fn new(inner: FakeSource) -> Self {
        HookedSource {
            inner,
            on_drop: None,
            on_open: None,
            on_poll: None,
            on_stop_reading: None,
            on_commit: None,
            on_flush: None,
            on_pause: Arc::default(),
            claim_gauge: false,
            claimed: None,
            refuse_feed: false,
        }
    }
}

/// Run the hook in `slot`, once.
fn run_hook(slot: &mut Option<Hook>) {
    if let Some(hook) = slot.take() {
        hook();
    }
}

impl Source for HookedSource {
    type Lane = FakeLane;
    fn component_type(&self) -> &str {
        "hooked"
    }
    fn attach_metrics(&mut self, cx: crate::source::SourceMetricsCtx) {
        if self.claim_gauge {
            let meter = cx.meter.as_ref().expect("a hooked source gets a Meter");
            self.claimed = Some(meter.claim_gauge_or_shadow("depth", &[]));
        }
    }
    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        run_hook(&mut self.on_open);
        self.inner.open(ctx)
    }
    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<FakeLane>, SourceError> {
        run_hook(&mut self.on_poll);
        self.inner.poll_events(timeout)
    }
    fn stop_reading(&mut self) -> Result<(), SourceError> {
        run_hook(&mut self.on_stop_reading);
        self.inner.stop_reading()
    }
    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        run_hook(&mut self.on_commit);
        self.inner.commit(watermarks)
    }
    fn flush_commits(&mut self) -> Result<(), SourceError> {
        run_hook(&mut self.on_flush);
        self.inner.flush_commits()
    }
    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut hook = self.on_pause.lock().unwrap().take();
        run_hook(&mut hook);
        self.inner.pause(lanes)
    }
    fn configure_feed(
        &mut self,
        _section: &crate::config::FeedSection,
        _feed: Arc<dyn crate::feed::Feed>,
        _origin: crate::feed::FeedOrigin,
    ) -> Result<(), crate::config::ConfigError> {
        if self.refuse_feed {
            return Err(ConfigError::Validation(
                "the source refuses the feed".into(),
            ));
        }
        Ok(())
    }
}

impl Drop for HookedSource {
    fn drop(&mut self) {
        run_hook(&mut self.on_drop);
    }
}

/// A [`MemoryFeed`] that runs `on_drop` when it drops.
struct HookedFeed {
    inner: MemoryFeed,
    on_drop: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Claim the gauge `depth` in `attach_metrics`, as a backend would.
    claim_gauge: bool,
    claimed: Mutex<Option<crate::metrics::ClaimedGauge>>,
}

impl HookedFeed {
    fn new(on_drop: impl FnOnce() + Send + 'static) -> Self {
        HookedFeed {
            inner: MemoryFeed::new(),
            on_drop: Mutex::new(Some(Box::new(on_drop))),
            claim_gauge: false,
            claimed: Mutex::new(None),
        }
    }

    fn shared(on_drop: impl FnOnce() + Send + 'static) -> Arc<dyn crate::feed::Feed> {
        Arc::new(HookedFeed::new(on_drop))
    }

    fn claiming() -> Arc<dyn crate::feed::Feed> {
        Arc::new(HookedFeed {
            inner: MemoryFeed::new(),
            on_drop: Mutex::new(None),
            claim_gauge: true,
            claimed: Mutex::new(None),
        })
    }
}

impl crate::feed::Feed for HookedFeed {
    fn component_type(&self) -> &str {
        self.inner.component_type()
    }
    fn attach_metrics(&self, cx: crate::feed::FeedMetricsCtx) {
        if self.claim_gauge {
            let meter = cx.meter.as_ref().expect("a hooked feed gets a Meter");
            *self.claimed.lock().expect("claimed lock") =
                Some(meter.claim_gauge_or_shadow("depth", &[]));
        }
    }
    fn set_waker(&self, waker: crate::feed::FeedWaker) {
        self.inner.set_waker(waker);
    }
    fn receive(&self, max: usize) -> Result<Vec<crate::feed::Delivery>, crate::feed::FeedError> {
        self.inner.receive(max)
    }
    fn renew(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.renew(receipt)
    }
    fn acknowledge(&self, receipt: crate::feed::Receipt) -> Result<(), crate::feed::FeedError> {
        self.inner.acknowledge(receipt)
    }
    fn fail(
        &self,
        receipt: crate::feed::Receipt,
        reason: &str,
    ) -> Result<(), crate::feed::FeedError> {
        self.inner.fail(receipt, reason)
    }
    fn publish(&self, unit: crate::feed::Unit) -> crate::feed::Confirmation {
        self.inner.publish(unit)
    }
}

impl Drop for HookedFeed {
    fn drop(&mut self) {
        if let Some(hook) = self.on_drop.lock().unwrap().take() {
            hook();
        }
    }
}

/// A frozen stop clock that counts the reads made on `run`'s thread, or on
/// any thread when no `reader` is set, so a test knows the time it set has
/// been read.
struct RunClock {
    clock: Arc<crate::clock::TestClock>,
    reader: Mutex<Option<std::thread::ThreadId>>,
    reads: AtomicUsize,
}

impl RunClock {
    fn frozen() -> Arc<Self> {
        Arc::new(RunClock {
            clock: crate::clock::TestClock::frozen(),
            reader: Mutex::new(None),
            reads: AtomicUsize::new(0),
        })
    }

    fn advance(&self, by: Duration) {
        self.clock.advance(by);
    }

    /// Wait until `run`'s thread has read the clock twice more, so it has
    /// gone round its wait at least once since the call.
    fn wait_for_reads(&self) {
        let seen = self.reads.load(Ordering::SeqCst);
        wait_until(HANG, "run reads the stop clock", || {
            self.reads.load(Ordering::SeqCst) > seen + 1
        });
    }
}

impl crate::clock::Clock for RunClock {
    fn now(&self) -> Instant {
        let reader = *self.reader.lock().unwrap();
        if reader.is_none_or(|id| id == std::thread::current().id()) {
            self.reads.fetch_add(1, Ordering::SeqCst);
        }
        self.clock.now()
    }
}

/// A run on a frozen stop clock and a caller-owned I/O runtime, whose
/// shutdown the test sees.
struct HeldRun {
    join: std::thread::JoinHandle<Result<ExitReport, super::runtime::StartError>>,
    shutdown: super::runtime::ShutdownHandle,
    clock: Arc<RunClock>,
    io: tokio::runtime::Handle,
    /// Fires when the I/O runtime shuts down, the teardown's last step.
    io_stopped: mpsc::Receiver<()>,
    /// Fires when `run` stops the sink probe.
    probe_stopped: mpsc::Receiver<()>,
    /// The budget of each sink drain.
    budgets: Arc<Mutex<Vec<Duration>>>,
    /// How far the next sink drain moves the stop clock.
    drain_takes: Arc<Mutex<Duration>>,
    /// The sink failures the controller reads.
    failures: SinkFailures,
    logs: LogCapture,
}

impl HeldRun {
    /// Wait until the I/O runtime has shut down, so nothing the run started
    /// outlives the test.
    fn wait_for_the_teardown(&self) {
        self.io_stopped
            .recv_timeout(HANG)
            .expect("the teardown shuts the I/O runtime down");
    }

    fn report(self) -> ExitReport {
        wait_until(HANG, "run to return", || self.join.is_finished());
        self.join.join().unwrap().unwrap()
    }

    /// The line `run` logged when it gave up on the teardown, if any.
    fn gave_up_line(&self) -> Option<String> {
        gave_up_line(&self.logs)
    }
}

// Redundant for the compiler. cargo-mutants skips an item under exactly
// `cfg(test)`, and a mutant here only reopens the race the wait closes.
#[cfg(test)]
impl HeldRun {
    /// Wait until `run` has read the instant its teardown's grace counts from.
    /// It stops the sink probe just before that read, so two reads after the
    /// probe stops include it.
    fn wait_for_the_teardown_start(&self) {
        self.probe_stopped
            .recv_timeout(HANG)
            .expect("run stops the sink probe before its teardown");
        self.clock.wait_for_reads();
    }
}

/// Fires when the I/O runtime behind `io` shuts down.
fn signal_io_stop(io: &tokio::runtime::Handle) -> mpsc::Receiver<()> {
    let (stopped_tx, io_stopped) = mpsc::channel();
    let guard = SendOnDrop(stopped_tx);
    io.spawn(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    io_stopped
}

/// The line logged when the wait for a teardown gave up, if any.
fn gave_up_line(logs: &LogCapture) -> Option<String> {
    logs.lines()
        .into_iter()
        .find(|line| line.contains("had not closed by the end of its grace"))
}

/// Start `source` under `cfg`, with `feed` when given, and a sink probe that
/// never answers and reports when it stops.
fn run_held(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
) -> HeldRun {
    run_held_with(cfg, source, feed, |runtime| runtime)
}

/// [`run_held`], with `customize` applied to the runtime before it runs.
fn run_held_with(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
    customize: impl FnOnce(PipelineRuntime<HookedSource>) -> PipelineRuntime<HookedSource>,
) -> HeldRun {
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let handle = io.handle().clone();
    let io_stopped = signal_io_stop(&handle);
    let (queues, receivers) = shard_queues(1, 8);
    let clock = RunClock::frozen();
    let failures = SinkFailures::new();
    let budgets: Arc<Mutex<Vec<Duration>>> = Arc::default();
    let drain_takes: Arc<Mutex<Duration>> = Arc::default();
    let drain: super::SinkDrainFn = {
        let (budgets, takes, clock) = (
            Arc::clone(&budgets),
            Arc::clone(&drain_takes),
            Arc::clone(&clock),
        );
        Box::new(move |budget| {
            budgets.lock().unwrap().push(budget);
            clock.advance(*takes.lock().unwrap());
            Box::pin(async move {
                let _receivers = receivers;
                DrainReport::default()
            })
        })
    };
    let (probe_stopped_tx, probe_stopped) = mpsc::channel();
    let probe_guard = SendOnDrop(probe_stopped_tx);
    // The task owns the closure, so the guard drops with the task even when
    // the abort comes before its first poll.
    let probe: crate::sink::SinkProbeFn = Box::new(move |_| {
        let _guard = &probe_guard;
        Box::pin(std::future::pending())
    });
    let sink = SinkRuntime {
        queues: vec![queues],
        drain,
        readiness: crate::sink::Readiness {
            sinks: vec![crate::sink::SinkReadiness {
                sink: "s".into(),
                probe: Some(measured("s", 1, probe)),
                shards: Vec::new(),
            }],
            wake: crate::sink::ReadinessWake::default(),
        },
        checks: Vec::new(),
        failures: failures.clone(),
    };
    let chain_shared = Arc::new(ChainShared::default());
    let log = Arc::new(Mutex::new(SourceLog::default()));
    let mut runtime = PipelineRuntime::new(
        cfg,
        source,
        move |_thread| {
            Box::new(ok_chain(Arc::clone(&chain_shared), Arc::clone(&log)))
                as Box<dyn RunnableChain>
        },
        sink,
        Arc::new(crate::backpressure::InflightBudget::new()),
        io,
        assembled,
    )
    .with_options(test_options())
    .with_stop_clock(Arc::clone(&clock) as _);
    if let Some(feed) = feed {
        runtime = runtime.with_feed(feed);
    }
    let runtime = customize(runtime);
    let shutdown = runtime.shutdown_handle();
    let logs = LogCapture::new();
    let run_logs = logs.clone();
    let join = std::thread::spawn(move || run_logs.during(tracing::Level::INFO, || runtime.run()));
    *clock.reader.lock().unwrap() = Some(join.thread().id());
    HeldRun {
        join,
        shutdown,
        clock,
        io: handle,
        io_stopped,
        probe_stopped,
        budgets,
        drain_takes,
        failures,
        logs,
    }
}

/// A drop hook that reports its start, then blocks until released.
fn blocking_hook() -> (
    Box<dyn FnOnce() + Send>,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
) {
    let (entered_tx, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let hook = Box::new(move || {
        let _ = entered_tx.send(());
        let _ = released.recv();
    });
    (hook, entered, release)
}

/// The I/O runtime a [`spawning_hook`] spawns on, set by the test.
type IoSlot = Arc<Mutex<Option<tokio::runtime::Handle>>>;

/// A drop hook that spawns work on the runtime in the slot, waits for it, and
/// reports whether it ran.
fn spawning_hook() -> (Box<dyn FnOnce() + Send>, IoSlot, mpsc::Receiver<bool>) {
    let (ran_tx, ran) = mpsc::channel();
    let slot = IoSlot::default();
    let io_for_drop = Arc::clone(&slot);
    let hook = Box::new(move || {
        let io = io_for_drop.lock().unwrap().take().expect("the handle");
        let (done_tx, done) = mpsc::channel();
        io.spawn(async move {
            let _ = done_tx.send(());
        });
        let _ = ran_tx.send(done.recv_timeout(HANG).is_ok());
    });
    (hook, slot, ran)
}

/// The drain deadline in `test_config`, from a stop on a frozen clock.
const TEST_DRAIN: Duration = Duration::from_secs(3);

/// A source whose `Drop` never returns holds `run` until the drain deadline
/// and its 3 s grace, then `run` returns and logs the source it left.
#[test]
fn run_gives_up_on_a_source_drop_at_the_drain_deadline_and_its_grace() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let cfg = test_config(1);
    assert_eq!(cfg.checkpoint.drain_timeout, TEST_DRAIN);
    let run = run_held(cfg, source, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(TEST_DRAIN + Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.contains("WARN") && line.contains("hooked"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A final commit that ends after the drain deadline gives the teardown its
/// 3 s grace from the moment the teardown starts.
#[test]
fn the_grace_counts_from_a_final_commit_that_ends_after_the_drain_deadline() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let (flush_hook, flushing, release_flush) = blocking_hook();
    source.on_flush = Some(flush_hook);
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    flushing.recv_timeout(HANG).expect("the final flush runs");
    let late = Duration::from_secs(10);
    run.clock.advance(late);
    drop(release_flush);
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
    let _ = run.report();
}

/// A feed whose `Drop` never returns holds `run` only until the same bound,
/// and the line `run` logs names the feed.
#[test]
fn run_gives_up_on_a_feed_drop_at_the_same_bound() {
    let (source, _shared, _script) = FakeSource::new();
    let source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let run = run_held(cfg, source, Some(HookedFeed::shared(hook)));
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the feed drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.contains("memory"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A feed whose `Drop` outlasts `run` keeps its series claimed, so a second run
/// under the same name is refused until the drop returns.
#[test]
fn an_abandoned_feed_drop_keeps_its_series_claimed() {
    let name = test_config(1).pipeline.name;
    let feed_config = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name.clone_from(&name);
        cfg.feed = feed_section("memory: {}");
        cfg
    };
    let (source, _shared, _script) = FakeSource::new();
    let (hook, entered, release) = blocking_hook();
    let run = run_held(
        feed_config(),
        HookedSource::new(source),
        Some(HookedFeed::shared(hook)),
    );
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the feed drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());

    let (source, _shared, _script) = FakeSource::new();
    let second = run_held(
        feed_config(),
        HookedSource::new(source),
        Some(HookedFeed::shared(Box::new(|| {}))),
    );
    // A run that starts would wait for this trigger; a refused one has returned.
    second.shutdown.trigger();
    wait_until(HANG, "the second run to return", || {
        second.join.is_finished()
    });
    let started = second.join.join().unwrap();
    drop(release);
    run.wait_for_the_teardown();
    let err = match started {
        Err(err) => err,
        Ok(report) => panic!("expected a refused start, got {:?}", report.state),
    };
    let StartError::Metrics(inner @ crate::metrics::MetricsError::DuplicateSeries(_)) = &err else {
        panic!("expected a duplicate series, got {err:?}");
    };
    assert_eq!(err.to_string(), inner.to_string());
}

/// A source `Drop` that outlasts `run` still has the I/O runtime: work it
/// spawns once released runs.
#[test]
fn an_abandoned_source_drop_keeps_the_io_runtime() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (block, entered, release) = blocking_hook();
    let (spawn_work, io_slot, ran) = spawning_hook();
    source.on_drop = Some(Box::new(move || {
        block();
        spawn_work();
    }));
    let run = run_held(test_config(1), source, None);
    *io_slot.lock().unwrap() = Some(run.io.clone());
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    assert!(
        ran.recv_timeout(HANG).expect("the drop finishes"),
        "work the abandoned source's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
}

/// After a controller panic, a source `Drop` that never returns holds `run`
/// for 3 s from the teardown's start, then the run fails.
#[test]
fn a_controller_panic_gives_a_blocked_source_drop_the_grace() {
    let (source, _shared, script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    script.lock().unwrap().push_back(Script::PanicPoll);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock
        .advance(Duration::from_secs(3) - Duration::from_millis(1));
    run.clock.wait_for_reads();
    assert!(
        !run.join.is_finished(),
        "run gave up before its grace ended"
    );
    run.clock.advance(Duration::from_millis(1));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
    let ExitState::Failed(failure) = run.report().state else {
        panic!("a controller panic fails the run");
    };
    assert_eq!(failure.component, "controller");
}

/// The teardown waits for the controller, then drops the feed, then stops the
/// I/O runtime, so work the source's or the feed's `Drop` spawns there
/// completes. Regression for #854.
#[test]
fn the_teardown_stops_the_io_runtime_last() {
    /// Whether work spawned on `io` now runs. A stopped runtime drops the
    /// task, and with it the sender.
    fn runs(io: &tokio::runtime::Handle) -> bool {
        let (done_tx, done) = mpsc::channel();
        io.spawn(async move {
            let _ = done_tx.send(());
        });
        done.recv_timeout(HANG).is_ok()
    }

    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let steps = Arc::new(Mutex::new(Vec::new()));
    let step = |name: &'static str| {
        let (steps, io) = (Arc::clone(&steps), io.handle().clone());
        move || steps.lock().unwrap().push((name, runs(&io)))
    };
    let feed = HookedFeed::new(step("feed"));
    super::runtime::tear_down(step("controller"), Some(Arc::new(feed)), io);
    assert_eq!(
        *steps.lock().unwrap(),
        [("controller", true), ("feed", true)],
        "each step, and whether the I/O runtime still ran"
    );
}

/// The feed drops while the I/O runtime still runs, so work its `Drop`
/// spawns there completes.
#[test]
fn the_feed_drops_before_the_io_runtime_stops() {
    let (source, _shared, _script) = FakeSource::new();
    let source = HookedSource::new(source);
    let (hook, io_slot, ran) = spawning_hook();
    let feed = HookedFeed::shared(hook);
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let run = run_held(cfg, source, Some(feed));
    *io_slot.lock().unwrap() = Some(run.io.clone());
    run.shutdown.trigger();
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
    assert_eq!(run.report().state, ExitState::Completed);
}

/// The I/O tasks stop before the teardown, so a teardown left running does
/// not keep the sink probe going.
#[test]
fn the_io_tasks_stop_before_a_teardown_that_outlasts_run() {
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    assert!(
        !run.join.is_finished(),
        "the sink probe stopped only when run returned"
    );
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release);
    run.wait_for_the_teardown();
}

/// Wait for a drop to block, and check that the thread `join` returns 3 s later
/// on `clock` and no sooner.
fn returns_at_the_close_grace<T>(
    join: &std::thread::JoinHandle<T>,
    clock: &RunClock,
    entered: &mpsc::Receiver<()>,
) {
    entered.recv_timeout(HANG).expect("the drop starts");
    clock.advance(Duration::from_secs(3) - Duration::from_millis(1));
    clock.wait_for_reads();
    assert!(!join.is_finished(), "gave up before the grace ended");
    clock.advance(Duration::from_millis(1));
    wait_until(HANG, "the call to return", || join.is_finished());
}

/// Check that the refused start `run` gives up on a blocked drop at its grace.
/// Returns the error and the line that names what `run` left closing.
fn refused_past_its_grace(
    run: HeldRun,
    entered: &mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
) -> (StartError, String) {
    returns_at_the_close_grace(&run.join, &run.clock, entered);
    let line = run.gave_up_line().expect("run logs the close it left");
    assert!(line.trim_start().starts_with("WARN"), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let Err(err) = run.join.join().unwrap() else {
        panic!("expected a refused start");
    };
    (err, line)
}

/// A start refused with a source `Drop` that never returns holds `run` for the
/// 3 s grace, then `run` returns the refusal and logs the source.
#[test]
fn a_refused_start_gives_up_on_a_source_drop_at_its_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let feed = HookedFeed::shared(Box::new(|| {}));
    let run = run_held(test_config(1), source, Some(feed));
    let (err, line) = refused_past_its_grace(run, &entered, release);
    assert!(matches!(err, StartError::Config(_)), "{err:?}");
    assert!(err.to_string().contains("no `feed:` section"), "{err}");
    assert!(line.contains("source=hooked"), "{line}");
}

/// A start refused with a feed `Drop` that never returns holds `run` for the
/// same grace, and the line names the feed.
#[test]
fn a_refused_start_gives_up_on_a_feed_drop_at_its_grace() {
    let (hook, entered, release) = blocking_hook();
    let source = HookedSource::new(FakeSource::new().0);
    let run = run_held(test_config(1), source, Some(HookedFeed::shared(hook)));
    let (err, line) = refused_past_its_grace(run, &entered, release);
    assert!(matches!(err, StartError::Config(_)), "{err:?}");
    assert!(line.contains("memory"), "{line}");
}

/// A source that refuses the feed `run` built from the section still has that
/// feed closed under the grace, which the line shows by naming it.
#[test]
fn a_feed_the_source_refuses_closes_under_the_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    source.refuse_feed = true;
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (err, line) = refused_past_its_grace(run_held(cfg, source, None), &entered, release);
    assert!(err.to_string().contains("refuses the feed"), "{err}");
    assert!(line.contains("memory"), "{line}");
}

/// A pipeline thread or controller thread the system refuses ends the start
/// under the same grace when the source's `Drop` never returns.
#[test]
fn a_refused_spawn_gives_up_on_a_source_drop_at_its_grace() {
    for spawn in [Spawn::Pipeline(1), Spawn::Controller] {
        let mut source = HookedSource::new(FakeSource::new().0);
        let (hook, entered, release) = blocking_hook();
        source.on_drop = Some(hook);
        let mut cfg = test_config(2);
        cfg.feed = feed_section("memory: {}");
        let run = run_held_with(cfg, source, None, |runtime| runtime.refusing_spawn(spawn));
        let (err, line) = refused_past_its_grace(run, &entered, release);
        assert!(matches!(err, StartError::Io(_)), "{spawn:?}: {err:?}");
        assert!(line.contains("hooked"), "{spawn:?}: {line}");
        assert!(line.contains("memory"), "{spawn:?}: {line}");
    }
}

/// A refused start drops the feed while the I/O runtime still runs, and logs
/// nothing about a close that ends in time.
#[test]
fn a_refused_start_drops_the_feed_before_the_io_runtime_stops() {
    let source = HookedSource::new(FakeSource::new().0);
    let (hook, io_slot, ran) = spawning_hook();
    let feed = HookedFeed::shared(hook);
    let run = run_held_with(test_config(1), source, Some(feed), move |runtime| {
        *io_slot.lock().unwrap() = Some(runtime.io_handle());
        let mut options = test_options();
        options.max_records = 0;
        runtime.with_options(options)
    });
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    run.wait_for_the_teardown();
    wait_until(HANG, "run to return", || run.join.is_finished());
    assert_eq!(run.gave_up_line(), None);
    let err = run.join.join().unwrap().expect_err("a refused start");
    assert!(err.to_string().contains("max_records"), "{err}");
}

/// An `into_runtime` call on a thread of its own, timed on a frozen clock.
struct HeldBuild {
    join: std::thread::JoinHandle<Result<(), super::BuildError>>,
    clock: Arc<RunClock>,
    /// Fires when the I/O runtime shuts down, the close's last step.
    io_stopped: mpsc::Receiver<()>,
    logs: LogCapture,
}

impl HeldBuild {
    fn start(pipeline: super::Pipeline, source: HookedSource) -> Self {
        let io_stopped = signal_io_stop(&pipeline.io_handle());
        let clock = RunClock::frozen();
        let logs = LogCapture::new();
        let (build_clock, build_logs) = (Arc::clone(&clock), logs.clone());
        let join = std::thread::spawn(move || {
            build_logs.during(tracing::Level::INFO, || {
                pipeline.into_runtime_on(source, &*build_clock).map(drop)
            })
        });
        *clock.reader.lock().unwrap() = Some(join.thread().id());
        HeldBuild {
            join,
            clock,
            io_stopped,
            logs,
        }
    }

    /// The error of a build whose close has ended.
    fn error(self) -> super::BuildError {
        self.io_stopped
            .recv_timeout(HANG)
            .expect("the close shuts the I/O runtime down");
        wait_until(HANG, "into_runtime to return", || self.join.is_finished());
        self.join.join().unwrap().expect_err("a build error")
    }

    /// Check that the build gives up on a blocked drop at its grace. Returns
    /// the error and the line that names what it left closing.
    fn error_past_its_grace(
        self,
        entered: &mpsc::Receiver<()>,
        release: mpsc::Sender<()>,
    ) -> (super::BuildError, String) {
        returns_at_the_close_grace(&self.join, &self.clock, entered);
        let line = gave_up_line(&self.logs).expect("the build logs the close it left");
        assert!(line.trim_start().starts_with("WARN"), "{line}");
        drop(release);
        (self.error(), line)
    }
}

/// A pipeline over `cfg` with a sink and a chain factory installed.
fn complete_pipeline(cfg: PipelineConfig) -> super::Pipeline {
    super::Pipeline::from_config(cfg)
        .expect("builder")
        .sink(null_sink(1))
        .expect("sink")
        .chains(|_| unreachable!("nothing runs the pipeline"))
}

/// A build error with a source `Drop` that never returns holds `into_runtime`
/// for the 3 s grace, then returns and logs the source. Regression for #3062.
#[test]
fn a_build_error_gives_up_on_a_source_drop_at_its_grace() {
    let mut source = HookedSource::new(FakeSource::new().0);
    let (hook, entered, release) = blocking_hook();
    source.on_drop = Some(hook);
    let pipeline = super::Pipeline::from_config(test_config(1)).expect("builder");
    let (err, line) = HeldBuild::start(pipeline, source).error_past_its_grace(&entered, release);
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    assert!(line.contains("source=hooked"), "{line}");
}

/// A feed `Drop` that never returns holds a build error for the same grace, and
/// the line names the feed. The error comes from an entry check, past the ones
/// for a missing step. Regression for #3062.
#[test]
fn a_build_error_gives_up_on_a_feed_drop_at_its_grace() {
    let (hook, entered, release) = blocking_hook();
    let store = crate::config::ComponentConfig::new("kafka", serde_yaml::Value::Null);
    let pipeline = complete_pipeline(test_config(1).with_store("events", store))
        .with_feed(HookedFeed::shared(hook));
    let source = HookedSource::new(FakeSource::new().0);
    let (err, line) = HeldBuild::start(pipeline, source).error_past_its_grace(&entered, release);
    assert!(err.to_string().starts_with("stores.events: "), "{err}");
    assert!(line.contains("memory"), "{line}");
}

/// A build error drops the feed while the I/O runtime still runs, and logs
/// nothing about a close that ends in time.
#[test]
fn a_build_error_drops_the_feed_before_the_io_runtime_stops() {
    let (hook, io_slot, ran) = spawning_hook();
    let pipeline = super::Pipeline::from_config(test_config(1))
        .expect("builder")
        .with_feed(HookedFeed::shared(hook));
    *io_slot.lock().unwrap() = Some(pipeline.io_handle());
    let build = HeldBuild::start(pipeline, HookedSource::new(FakeSource::new().0));
    assert!(
        ran.recv_timeout(HANG).expect("the feed drops"),
        "work the feed's Drop spawned did not run"
    );
    let logs = build.logs.clone();
    let err = build.error();
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    assert_eq!(gave_up_line(&logs), None);
}

/// A pipeline or a runtime dropped without a run drops its feed while the I/O
/// runtime still runs.
#[test]
fn an_unrun_pipeline_drops_the_feed_before_the_io_runtime_stops() {
    for assembled in [false, true] {
        let (hook, io_slot, ran) = spawning_hook();
        let pipeline = complete_pipeline(test_config(1)).with_feed(HookedFeed::shared(hook));
        *io_slot.lock().unwrap() = Some(pipeline.io_handle());
        if assembled {
            let source = HookedSource::new(FakeSource::new().0);
            drop(pipeline.into_runtime(source).expect("into_runtime"));
        } else {
            drop(pipeline);
        }
        assert!(
            ran.recv_timeout(HANG).expect("the feed drops"),
            "assembled={assembled}: work the feed's Drop spawned did not run"
        );
    }
}

/// A source that panics in its `Drop` does not replace the build error, and the
/// panic is logged.
#[test]
fn a_panic_in_a_source_drop_still_returns_the_build_error() {
    let mut source = HookedSource::new(FakeSource::new().0);
    source.on_drop = Some(Box::new(|| panic!("the drop broke")));
    let pipeline = super::Pipeline::from_config(test_config(1)).expect("builder");
    let build = HeldBuild::start(pipeline, source);
    let logs = build.logs.clone();
    let err = build.error();
    assert!(matches!(err, super::BuildError::MissingSink), "{err:?}");
    let line = logs.wait_for_line(HANG, "background thread panicked");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    assert!(line.contains("the drop broke"), "{line}");
}

/// The controller thread logs to the subscriber that is the default on the
/// thread that calls `run`: its line for a failed final flush reaches the
/// run's capture.
#[test]
fn the_controller_logs_to_the_subscriber_run_was_called_under() {
    let h = start(ok_chain);
    h.shared.lock().unwrap().fail_flushes = true;
    h.shutdown.trigger();
    let line = h
        .logs
        .wait_for_line(HANG, "final commit flush failed; offsets will replay");
    assert!(line.trim_start().starts_with("ERROR"), "{line}");
    joined(&h);
}

/// How long past the drain deadline `run` waits for a held controller.
const HELD_GRACE: Duration = Duration::from_secs(20);

/// The state gauge of the pipeline `name` for `state`.
fn state_gauge(metrics: &crate::metrics::MetricsHandle, name: &str, state: &str) -> Option<f64> {
    spate_test::metric_value(
        &metrics.render(),
        "spate_pipeline_state",
        &[("pipeline", name), ("state", state)],
    )
}

/// Picks one hook of a [`HookedSource`].
type Slot = fn(&mut HookedSource) -> &mut Option<Hook>;

/// A [`HookedSource`] that blocks in the hook `hold` picks, with the ends that
/// see it held and release it.
fn holding(source: FakeSource, hold: Slot) -> (HookedSource, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let mut source = HookedSource::new(source);
    let (hook, entered, release) = blocking_hook();
    *hold(&mut source) = Some(hook);
    (source, entered, release)
}

// Redundant for the compiler. cargo-mutants skips an item under exactly
// `cfg(test)`, and a mutant here only reopens the race the wait closes.
#[cfg(test)]
impl HeldRun {
    /// Wait until `run` has handled every report the held controller sent. It
    /// reads the clock at most twice for those, then once on each tick.
    fn wait_for_the_reports(&self) {
        self.clock.wait_for_reads();
        self.clock.wait_for_reads();
    }

    /// Check that `run` returns once the stop clock has moved on by `after`,
    /// and no sooner, and return the line that says it gave up.
    fn gives_up_after(&self, after: Duration) -> String {
        self.wait_for_the_reports();
        self.clock.advance(after - Duration::from_millis(1));
        self.clock.wait_for_reads();
        assert!(!self.join.is_finished(), "run gave up too early");
        self.clock.advance(Duration::from_millis(1));
        wait_until(HANG, "run to return", || self.join.is_finished());
        let line = self
            .logs
            .lines()
            .into_iter()
            .find(|line| line.contains("the source had not returned from a call"))
            .expect("run logs the controller it left");
        assert!(line.trim_start().starts_with("ERROR"), "{line}");
        assert!(line.contains("source=hooked"), "{line}");
        line
    }
}

/// The component and reason of a failed run.
fn failure(report: &ExitReport) -> (&str, &str) {
    let ExitState::Failed(failure) = &report.state else {
        panic!("expected a failed run: {:?}", report.state);
    };
    (&failure.component, &failure.reason)
}

/// A final `flush_commits` that never returns holds `run` until 20 s past the
/// drain deadline. The report then fails on the source, carries an error for
/// the final commit, and lists the position an earlier tick committed.
#[test]
fn a_final_flush_that_never_returns_does_not_hold_run() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let cfg = test_config(1);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = run_held(cfg, source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[0..5, 5..10])]));
    wait_until(HANG, "a tick to commit", || {
        shared.lock().unwrap().committed.get(&PartitionId(0)) == Some(&10)
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    assert_eq!(run.gave_up_line(), None);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let reason = "the source's final commit did not return within 20s after the drain deadline";
    assert_eq!(failure(&report), ("source", reason));
    assert_eq!(
        report.final_commit_error.as_ref().map(SourceError::reason),
        Some(reason)
    );
    assert_eq!(report.final_watermarks, vec![(PartitionId(0), 10)]);
    assert_eq!(report.unacknowledged_batches, Some(0));
}

/// A final `commit` that never returns holds `run` for the same grace, and the
/// position it sent is not listed. Once released it still commits, and the
/// teardown ends.
#[test]
fn a_final_commit_that_never_returns_can_still_land() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_commit);
    let mut cfg = test_config(1);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    let run = run_held(cfg, source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[0..5, 5..10])]));
    wait_until(HANG, "the lane to deliver its batches", || {
        shared.lock().unwrap().lane_polls.len() > 2
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final commit runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    assert!(shared.lock().unwrap().committed.is_empty());
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(
        shared.lock().unwrap().committed.get(&PartitionId(0)),
        Some(&10)
    );
    let report = run.report();
    assert!(report.final_commit_error.is_some());
    assert_eq!(report.final_watermarks, vec![]);
}

/// A `poll_events` that never returns after a stop holds `run` until 20 s past
/// the stop's drain deadline. `run` then stops the pipeline threads and drains
/// the sink with no budget, and the report has no positions. The state gauge
/// still reads failed after the call returns and the controller drains.
#[test]
fn a_poll_that_never_returns_does_not_hold_a_stop() {
    let (source, shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    let cfg = test_config(2);
    let name = cfg.pipeline.name.clone();
    let metrics = install_prometheus(&cfg);
    let run = run_held(cfg, source, None);
    entered.recv_timeout(HANG).expect("the source is polled");
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    assert_eq!(*run.budgets.lock().unwrap(), vec![Duration::ZERO]);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(shared.lock().unwrap().flush_commits_calls, 1);
    assert_eq!(state_gauge(&metrics, &name, "failed"), Some(1.0));
    assert_eq!(state_gauge(&metrics, &name, "draining"), Some(0.0));
    let report = run.report();
    assert_eq!(
        failure(&report),
        (
            "source",
            "a source call did not return within 20s after the drain deadline"
        )
    );
    assert!(report.final_commit_error.is_none());
    assert_eq!(report.final_watermarks, vec![]);
    assert_eq!(report.unacknowledged_batches, None);
}

/// An `open` that never returns after a stop ends at the same bound.
#[test]
fn an_open_that_never_returns_does_not_hold_a_stop() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_open);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source opens");
    run.shutdown.trigger();
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(failure(&run.report()).0, "source");
}

/// A run that fails with no stop asked for bounds the calls of its drain too:
/// the hand-back, before any thread drains, and the final flush. The run keeps
/// the failure that began the drain.
#[test]
fn a_failed_run_gives_up_on_a_source_call_in_its_drain() {
    let stop_reading: Slot = |s| &mut s.on_stop_reading;
    let flush: Slot = |s| &mut s.on_flush;
    for (slot, step) in [(stop_reading, "before the drain"), (flush, "final commit")] {
        let (source, _shared, script) = FakeSource::new();
        let (source, entered, release) = holding(source, slot);
        let run = run_held(test_config(1), source, None);
        script
            .lock()
            .unwrap()
            .push_back(Script::PollError(SourceError::fatal(
                "the broker went away",
            )));
        entered.recv_timeout(HANG).expect("the drain reaches it");
        let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
        assert!(line.contains(step), "{line}");
        drop(release);
        run.wait_for_the_teardown();
        let report = run.report();
        let (component, got) = failure(&report);
        assert_eq!(component, "source", "{step}");
        assert!(got.contains("the broker went away"), "{step}: {got}");
    }
}

/// The report of a run that gives up on its final flush carries what the drain
/// found first: a sink that refused during it, and a failed hand-back.
#[test]
fn a_held_final_flush_keeps_what_the_drain_reported() {
    let (source, shared, _script) = FakeSource::new();
    let (mut source, entered, release) = holding(source, |s| &mut s.on_flush);
    let (hook, handing_back, go_on) = blocking_hook();
    source.on_stop_reading = Some(hook);
    shared.lock().unwrap().hand_back_error = Some(SourceError::retryable("no answer"));
    let run = run_held(test_config(1), source, None);
    run.shutdown.trigger();
    handing_back.recv_timeout(HANG).expect("the hand-back runs");
    run.failures.refuse("default", "the table is gone");
    drop(go_on);
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    assert!(failure(&report).1.contains("the table is gone"));
    assert_eq!(
        report.hand_back_error.as_ref().map(SourceError::reason),
        Some("no answer")
    );
}

/// A sink refusal the held controller has not read is still what the run fails
/// on.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_sink_refusal() {
    let (source, _shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("a poll is held");
    run.failures.refuse("default", "the table is gone");
    run.shutdown.trigger();
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "sink");
    assert!(reason.contains("the table is gone"), "{reason}");
}

/// A pipeline thread's failure the held controller has not read is still what
/// the run fails on, and is logged.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_thread_failure() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_commit);
    let run = run_held(test_config(1), source, None);
    script.lock().unwrap().push_back(Script::Assign(vec![lane(
        0,
        0,
        std::slice::from_ref(&(0..5)),
    )]));
    entered.recv_timeout(HANG).expect("a tick's commit is held");
    shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::fatal("the disk is gone"));
    wait_until(HANG, "the lane's poll to fail", || {
        shared.lock().unwrap().lane_poll_errors.is_empty()
    });
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    let logged = run.logs.wait_for_line(HANG, "the run failed");
    assert!(logged.contains("thread=0"), "{logged}");
    assert!(logged.contains("the disk is gone"), "{logged}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "driver-0");
    assert!(reason.contains("the disk is gone"), "{reason}");
}

/// Script `run`'s one lane, wait until it has delivered both batches, and
/// have the next commit fail fatally.
fn deliver_then_refuse_the_commit(shared: &SharedLog, script: &SharedScript) {
    shared
        .lock()
        .unwrap()
        .commit_errors
        .push_back(SourceError::fatal("the credentials were rejected"));
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[0..5, 5..10])]));
    wait_until(HANG, "the lane to deliver its batches", || {
        shared.lock().unwrap().lane_polls.len() > 2
    });
}

/// A config with no commit tick inside a test.
fn no_tick_config(threads: usize) -> PipelineConfig {
    let mut cfg = test_config(threads);
    cfg.checkpoint.interval = Duration::from_secs(3600);
    cfg
}

/// A revocation's commit that fails fatally is what the run fails on, and is
/// logged, when the flush after it never returns. Once released, the
/// controller drains to the stop's deadline, which has passed, so the teardown
/// ends without the clock moving. Regression for #3073.
#[test]
fn a_run_that_gives_up_before_the_drain_keeps_a_failed_commit() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let run = run_held(no_tick_config(1), source, None);
    deliver_then_refuse_the_commit(&shared, &script);
    script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    entered.recv_timeout(HANG).expect("the revocation flushes");
    let logged = run.logs.wait_for_line(HANG, "the run failed");
    assert!(logged.contains("the credentials were rejected"), "{logged}");
    run.shutdown.trigger();
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"before the drain\""), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (component, reason) = failure(&report);
    assert_eq!(component, "source");
    assert!(reason.contains("the credentials were rejected"), "{reason}");
}

/// A final commit that fails fatally is what the run fails on when the final
/// flush after it never returns.
#[test]
fn a_run_that_gives_up_on_its_final_flush_keeps_a_failed_final_commit() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let run = run_held(no_tick_config(1), source, None);
    deliver_then_refuse_the_commit(&shared, &script);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    let line = run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    assert!(line.contains("step=\"final commit\""), "{line}");
    drop(release);
    run.wait_for_the_teardown();
    let report = run.report();
    let (_, reason) = failure(&report);
    assert!(reason.contains("the credentials were rejected"), "{reason}");
    let error = report.final_commit_error.as_ref().map(SourceError::reason);
    assert!(
        error.is_some_and(|e| e.contains("did not return")),
        "{error:?}"
    );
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

/// A pipeline thread's failure ends the controller's pass before it serves a
/// pause another thread asked for, so a `pause` that never returns does not
/// hold the run. Regression for #3073.
#[test]
fn a_thread_failure_ends_the_run_before_a_pending_pause() {
    let (source, shared, script) = FakeSource::new();
    let (source, committing, release_commit) = holding(source, |s| &mut s.on_commit);
    let on_pause = Arc::clone(&source.on_pause);
    let (hook, pausing, release_pause) = blocking_hook();
    let mut cfg = test_config(2);
    cfg.checkpoint.max_pending_batches = 1;
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(1), (reached_tx, poll_held));
    let run = run_held(cfg, source, None);
    let one = std::slice::from_ref(&(0..5));
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, one), lane(1, 1, one)]));
    reached.recv_timeout(HANG).expect("lane 1's poll is held");
    committing
        .recv_timeout(HANG)
        .expect("a tick's commit is held");
    // Set only now, because a slow controller can serve a pause of lane 0
    // before its first commit.
    *on_pause.lock().unwrap() = Some(hook);
    shared
        .lock()
        .unwrap()
        .lane_poll_errors
        .push_back(SourceError::fatal("the disk is gone"));
    run.logs.wait_for_line(HANG, "the disk is gone");
    // Nothing is harvested while the commit is held, so lane 1 stays at the
    // ceiling and its thread asks for a pause.
    drop(release_poll);
    run.logs
        .wait_for_line(HANG, "pausing its lanes at the source partition=1");
    let passes = || {
        let log = shared.lock().unwrap();
        log.finished_calls.get(&LaneId(1)).copied()
    };
    // The line comes before the request, and the next pass after it.
    let before = passes();
    wait_until(HANG, "lane 1's next pass", || passes() > before);
    drop(release_commit);
    run.wait_for_the_teardown();
    assert!(pausing.try_recv().is_err(), "the source was paused");
    drop(release_pause);
    let report = run.report();
    let (_, reason) = failure(&report);
    assert!(reason.contains("the disk is gone"), "{reason}");
}

/// A thread that fails as `run` stops it is no cause: a run that gave up on
/// its source names the source, and one with a panicked controller names the
/// controller.
#[test]
fn a_thread_that_fails_as_run_stops_it_is_not_the_cause() {
    for held in [true, false] {
        let (source, shared, script) = FakeSource::new();
        let (source, entered, release) = holding(source, |s| &mut s.on_commit);
        shared.lock().unwrap().panicking_drops.insert(LaneId(0));
        let run = run_held(test_config(1), source, None);
        let one = std::slice::from_ref(&(0..5));
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![lane(0, 0, one)]));
        entered.recv_timeout(HANG).expect("a tick's commit is held");
        let want = if held {
            run.shutdown.trigger();
            run.gives_up_after(TEST_DRAIN + HELD_GRACE);
            drop(release);
            "source"
        } else {
            script.lock().unwrap().push_back(Script::PanicPoll);
            drop(release);
            "controller"
        };
        run.wait_for_the_teardown();
        let late = run
            .logs
            .wait_for_line(HANG, "another failure after the run failed");
        assert!(late.contains("component=driver-0"), "{late}");
        assert_eq!(failure(&run.report()).0, want);
    }
}

/// A source that drained its input while a pipeline thread did not stop fails
/// on the thread. The batch it left unacknowledged is still counted.
#[test]
fn a_drained_run_names_the_thread_that_did_not_stop() {
    let (source, shared, script) = FakeSource::new();
    {
        let mut log = shared.lock().unwrap();
        log.log_lane_drops = true;
        log.lost_acks.insert(LaneId(0), LostAck::Error);
    }
    let run = run_held(test_config(2), HookedSource::new(source), None);
    script.lock().unwrap().push_back(Script::Assign(vec![lane(
        0,
        0,
        std::slice::from_ref(&(0..5)),
    )]));
    wait_until(HANG, "the lane to lose its batch", || {
        shared.lock().unwrap().lost_acks.is_empty()
    });
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    shared
        .lock()
        .unwrap()
        .held_polls
        .insert(LaneId(0), (reached_tx, poll_held));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    {
        let mut script = script.lock().unwrap();
        // Its own event, so the lane goes to the thread that has none.
        script.push_back(Script::Add(vec![lane(1, 1, &[])]));
        script.push_back(Script::Drained);
    }
    // The free thread drops its lane on its `Shutdown`, which the controller
    // sends after it has read the threads' deadline.
    wait_until(HANG, "the free thread to drop its lane", || {
        let log = shared.lock().unwrap();
        log.log.iter().any(|e| *e == "lane-dropped")
    });
    run.clock.advance(TEST_DRAIN + Duration::from_millis(500));
    wait_until(HANG, "run to return", || run.join.is_finished());
    drop(release_poll);
    run.wait_for_the_teardown();
    let report = run.report();
    assert_eq!(failure(&report).0, "driver-0");
    assert_eq!(report.unacknowledged_batches, Some(1));
}

/// A source that drains in the poll a stop arrived in keeps the whole
/// `drain_timeout`, even when the stop's own deadline has passed.
#[test]
fn a_source_that_drains_as_a_stop_arrives_keeps_its_drain_timeout() {
    let (source, _shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_poll);
    script.lock().unwrap().push_back(Script::Drained);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("a poll is held");
    run.shutdown.trigger();
    run.clock.advance(TEST_DRAIN);
    drop(release);
    run.wait_for_the_teardown();
    assert_eq!(*run.budgets.lock().unwrap(), vec![TEST_DRAIN]);
    assert_eq!(run.report().state, ExitState::Completed);
}

/// A sink refused while the source opens fails the run, and the source that
/// did open is still asked to hand back and to flush.
#[test]
fn a_sink_refused_during_open_still_ends_the_source_in_order() {
    let (source, shared, _script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_open);
    let run = run_held(test_config(1), source, None);
    entered.recv_timeout(HANG).expect("the source opens");
    run.failures.refuse("default", "the table is gone");
    drop(release);
    run.wait_for_the_teardown();
    {
        let log = shared.lock().unwrap();
        assert_eq!((log.stop_reading_calls, log.flush_commits_calls), (1, 1));
    }
    assert_eq!(failure(&run.report()).0, "sink");
}

/// A run that gives up on its final flush after a pipeline thread did not stop
/// fails on the thread, which failed first.
#[test]
fn a_held_final_flush_keeps_the_failure_of_a_stuck_thread() {
    let (source, shared, script) = FakeSource::new();
    let (source, entered, release) = holding(source, |s| &mut s.on_flush);
    let (reached_tx, reached) = mpsc::channel();
    let (release_poll, poll_held) = mpsc::channel();
    {
        let mut log = shared.lock().unwrap();
        log.log_lane_drops = true;
        log.held_polls.insert(LaneId(0), (reached_tx, poll_held));
    }
    let run = run_held(test_config(2), source, None);
    script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![lane(0, 0, &[])]));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    // Its own event, so the lane goes to the thread that has none.
    script
        .lock()
        .unwrap()
        .push_back(Script::Add(vec![lane(1, 1, &[])]));
    wait_until(HANG, "the second lane is polled", || {
        let log = shared.lock().unwrap();
        log.lane_polls.iter().any(|(lane, _)| *lane == LaneId(1))
    });
    run.shutdown.trigger();
    // The free thread drops its lane on its `Shutdown`, which the controller
    // sends after it has read the threads' deadline.
    wait_until(HANG, "the free thread to drop its lane", || {
        let log = shared.lock().unwrap();
        log.log.iter().any(|e| *e == "lane-dropped")
    });
    run.clock.advance(TEST_DRAIN + Duration::from_millis(500));
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(HELD_GRACE);
    drop((release, release_poll));
    run.wait_for_the_teardown();
    assert_eq!(failure(&run.report()).0, "driver-0");
}

/// A sink drain that ends past the drain deadline gives the final commit the
/// whole grace from the drain's end.
#[test]
fn the_grace_of_the_final_commit_counts_from_a_late_sink_drain() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let run = run_held(test_config(1), source, None);
    *run.drain_takes.lock().unwrap() = TEST_DRAIN + Duration::from_secs(30);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(HELD_GRACE);
    drop(release);
    run.wait_for_the_teardown();
}

/// A run that gives up on its source closes the feed once, with 1 s, and
/// returns when that second has passed without the close settling.
#[test]
fn giving_up_on_the_source_closes_the_feed() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let feed = Arc::new(HandingBackFeed::new("memory").holding_its_close());
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    cfg.checkpoint.drain_timeout = Duration::from_secs(60);
    let run = run_held(cfg, source, Some(Arc::clone(&feed) as _));
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.wait_for_the_reports();
    run.clock.advance(Duration::from_secs(60) + HELD_GRACE);
    wait_until(HANG, "the feed to close", || {
        !feed.closes.lock().unwrap().is_empty()
    });
    assert!(!run.join.is_finished(), "run waits for the close");
    // The close's bound can be read either side of one advance, so the clock
    // moves until it is past.
    wait_until(HANG, "run to return", || {
        run.clock.advance(Duration::from_secs(1));
        run.join.is_finished()
    });
    assert_eq!(*feed.closes.lock().unwrap(), vec![Duration::from_secs(1)]);
    drop(release);
    run.wait_for_the_teardown();
}

/// When the system refuses the thread for the teardown, `run` still returns
/// with the controller held.
#[test]
fn a_refused_teardown_thread_does_not_hold_run() {
    let (source, entered, release) = holding(FakeSource::new().0, |s| &mut s.on_flush);
    let run = run_held_with(test_config(1), source, None, |runtime| {
        runtime.refusing_spawn(Spawn::Teardown)
    });
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the final flush runs");
    run.gives_up_after(TEST_DRAIN + HELD_GRACE);
    drop(release);
}

/// `StartError` and `BuildError` hand the wrapped error through whole: its
/// text with no prefix of their own, and its `source()`.
#[test]
fn start_and_build_errors_wrap_a_config_error_transparently() {
    let config = || ConfigError::Io {
        path: "pipeline.yaml".into(),
        source: std::io::Error::other("disk gone"),
    };
    let want = config().to_string();
    for err in [
        &StartError::from(config()) as &(dyn std::error::Error + 'static),
        &BuildError::from(config()),
    ] {
        assert_eq!(err.to_string(), want);
        let source = err.source().expect("the I/O error survives the wrap");
        assert!(
            source.downcast_ref::<std::io::Error>().is_some(),
            "{source:?}"
        );
    }
}

/// Both I/O variants read `io: ` and the I/O error.
#[test]
fn start_and_build_io_errors_share_one_prefix() {
    let io = || std::io::Error::other("no threads left");
    assert_eq!(StartError::from(io()).to_string(), "io: no threads left");
    assert_eq!(BuildError::from(io()).to_string(), "io: no threads left");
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

/// A run handed the builder's health state arms it: liveness, which answers
/// healthy while the pipeline is built, turns once a pipeline thread stops
/// beating on the run's clock.
#[test]
fn a_run_arms_the_health_state_the_builder_started() {
    let cfg = test_config(1);
    let clock = crate::clock::TestClock::frozen();
    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let health = Arc::clone(&assembled.health);
    let (reached_tx, reached) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let run_clock = Arc::clone(&clock);
    let h = start_prepared(
        cfg,
        test_options(),
        move |log| {
            log.held_polls.insert(LaneId(0), (reached_tx, release_rx));
        },
        move |runtime, _| {
            runtime
                .with_clock(run_clock as _)
                .with_assembly(io, assembled)
        },
        ok_chain,
    );
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Assign(vec![LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: Vec::new(),
        }]));
    reached.recv_timeout(HANG).expect("the lane's poll is held");
    let held_healthy = health.healthy();
    clock.advance(
        crate::admin::HealthThresholds::default().heartbeat_stale + Duration::from_millis(1),
    );
    let stale_healthy = health.healthy();
    drop(release);
    h.shutdown.trigger();
    let report = h.join.join().unwrap().expect("the run starts");

    assert!(held_healthy, "a thread that just beat is live");
    assert!(!stale_healthy, "a thread held past the threshold is not");
    assert_eq!(report.state, ExitState::Completed);
}

/// Starts `source` and `feed` under `cfg` while the test holds the claim on
/// the `depth` gauge the hook will claim, and returns what `run` returned.
fn run_beside_a_held_gauge(
    cfg: PipelineConfig,
    source: HookedSource,
    feed: Option<Arc<dyn crate::feed::Feed>>,
) -> Result<ExitReport, StartError> {
    let run = run_held(cfg, source, feed);
    // A run that starts would wait for this trigger; a refused one has returned.
    run.shutdown.trigger();
    wait_until(HANG, "run to return", || run.join.is_finished());
    run.join.join().unwrap()
}

/// The series a refused start names, or a panic when the start was not
/// refused on a duplicate series.
fn refused_series(started: Result<ExitReport, StartError>) -> String {
    let err = match started {
        Err(err) => err,
        Ok(report) => panic!("expected a refused start, got {:?}", report.state),
    };
    let StartError::Metrics(crate::metrics::MetricsError::DuplicateSeries(key)) = err else {
        panic!("expected a duplicate series, got {err:?}");
    };
    key
}

/// A gauge a source claims in `attach_metrics` on a series another live owner
/// holds refuses the start, as a framework handle set's collision does. The
/// hook cannot return the error itself.
#[test]
fn a_source_gauge_claimed_on_a_live_series_refuses_the_start() {
    let cfg = test_config(1);
    let _held = crate::metrics::Meter::for_component(
        "hooked",
        crate::metrics::MetricRole::Source,
        cfg.pipeline.name.clone(),
        "source",
    )
    .expect("a Meter")
    .try_claim_gauge("depth", &[])
    .expect("free series");
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    source.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg, source, None);
    let series = refused_series(started);
    assert!(
        series.starts_with("spate_hooked_source_depth_|"),
        "{series}"
    );
}

#[test]
fn a_feed_gauge_claimed_on_a_live_series_refuses_the_start() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let _held = crate::metrics::Meter::for_component(
        "memory",
        crate::metrics::MetricRole::Feed,
        cfg.pipeline.name.clone(),
        "feed",
    )
    .expect("a Meter")
    .try_claim_gauge("depth", &[])
    .expect("free series");
    let (source, _shared, _script) = FakeSource::new();
    let started =
        run_beside_a_held_gauge(cfg, HookedSource::new(source), Some(HookedFeed::claiming()));
    let series = refused_series(started);
    assert!(series.starts_with("spate_memory_feed_depth_|"), "{series}");
}

/// The control: the same hooks on free series start and run.
#[test]
fn source_and_feed_gauges_claimed_on_free_series_start() {
    let mut cfg = test_config(1);
    cfg.feed = feed_section("memory: {}");
    let (source, _shared, _script) = FakeSource::new();
    let mut source = HookedSource::new(source);
    source.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg, source, Some(HookedFeed::claiming()));
    assert_eq!(
        started.expect("free series start").state,
        ExitState::Completed
    );
}

/// A close left running keeps the gauge its source claimed, so a same-name
/// pipeline built while it runs is refused, as the framework's own series are.
#[test]
fn a_rebuild_beside_a_close_left_running_is_refused_on_a_claimed_gauge() {
    let name = test_config(1).pipeline.name;
    let cfg = || {
        let mut cfg = test_config(1);
        cfg.pipeline.name.clone_from(&name);
        cfg
    };
    let (source, _shared, _script) = FakeSource::new();
    let mut first = HookedSource::new(source);
    first.claim_gauge = true;
    let (hook, entered, release) = blocking_hook();
    first.on_drop = Some(hook);
    let run = run_held(cfg(), first, None);
    run.shutdown.trigger();
    entered.recv_timeout(HANG).expect("the source drops");
    run.wait_for_the_teardown_start();
    run.clock.advance(TEST_DRAIN + Duration::from_secs(3));
    wait_until(HANG, "run to return", || run.join.is_finished());
    assert!(
        run.gave_up_line().is_some(),
        "the first run left its close running"
    );

    let (source, _shared, _script) = FakeSource::new();
    let mut second = HookedSource::new(source);
    second.claim_gauge = true;
    let started = run_beside_a_held_gauge(cfg(), second, None);
    drop(release);
    run.wait_for_the_teardown();
    let series = refused_series(started);
    assert!(
        series.starts_with("spate_hooked_source_depth_|"),
        "{series}"
    );
}

/// What a [`RigWriter`] write or probe does, once set. Until then it
/// answers.
#[derive(Clone, Copy)]
#[repr(u8)]
enum Answer {
    Fails = 1,
    Silent = 2,
}

/// A writer for one replica per shard, its endpoint the shard's index. Each
/// write and each probe answers as set when it starts.
#[derive(Clone, Default)]
struct RigWriter {
    writes: Arc<AtomicU8>,
    probes: Arc<AtomicU8>,
    /// The shard of each probe, in order.
    asked: Arc<Mutex<Vec<usize>>>,
}

impl RigWriter {
    fn writes(&self, answer: Answer) {
        self.writes.store(answer as u8, Ordering::SeqCst);
    }

    fn probes(&self, answer: Answer) {
        self.probes.store(answer as u8, Ordering::SeqCst);
    }

    /// How many probes asked `shard`.
    fn asked(&self, shard: usize) -> usize {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|&&s| s == shard)
            .count()
    }

    /// An `endpoint_probe` of `shards` shards over this writer.
    fn probe(&self, shards: usize) -> super::SinkProbeFn {
        let endpoints = Arc::new((0..shards).map(|shard| vec![shard]).collect::<Vec<_>>());
        let labels = crate::sink::default_replica_labels("rig", &endpoints);
        crate::sink::endpoint_probe(self.clone(), endpoints, labels)
    }
}

async fn answer(set: &AtomicU8) -> Result<(), SinkError> {
    match set.load(Ordering::SeqCst) {
        0 => Ok(()),
        1 => Err(SinkError::retryable("down")),
        _ => std::future::pending().await,
    }
}

impl crate::sink::ShardWriter for RigWriter {
    type Endpoint = usize;
    async fn write_batch(&self, _: &usize, _: &crate::sink::SealedBatch) -> Result<(), SinkError> {
        answer(&self.writes).await
    }
    async fn probe(&self, shard: &usize) -> Result<(), SinkError> {
        self.asked.lock().unwrap().push(*shard);
        answer(&self.probes).await
    }
}

/// A sink pool over a [`RigWriter`], watched as the runtime watches it.
struct Rig {
    writer: RigWriter,
    queues: crate::sink::ShardQueues,
    shards: Vec<crate::sink::ShardReadiness>,
    pool: Option<crate::sink::SinkPool>,
    watched: Watched,
}

impl Rig {
    /// Send one chunk to `shard`, which seals a batch of its own.
    fn send(&self, shard: usize) {
        self.queues
            .try_send(shard, crate::sink::test_chunk())
            .expect("the queue has room");
    }
}

/// A pool config that seals a batch per chunk and retries at once. A replica
/// opens after `threshold` failures, for `open_for`.
fn rig_config(
    threshold: u32,
    open_for: Duration,
    max_attempts: u32,
) -> crate::sink::SinkPoolConfig {
    let mut cfg = crate::sink::SinkPoolConfig::default();
    cfg.batch.max_rows = 1;
    cfg.batch.linger = Duration::from_secs(3600);
    cfg.retry.initial = Duration::from_millis(100);
    cfg.retry.max = Duration::from_secs(1);
    cfg.retry.jitter = 0.0;
    cfg.retry.max_attempts = max_attempts;
    cfg.breaker.failure_threshold = threshold;
    cfg.breaker.open_for = open_for;
    cfg
}

/// Spawn a pool of `shards` shards over `writer` on the current runtime, and
/// watch it with the probe `probe` builds and `checks`.
fn rig(
    writer: &RigWriter,
    shards: usize,
    cfg: crate::sink::SinkPoolConfig,
    probe: Option<super::SinkProbeFn>,
    checks: Vec<super::runtime::SinkCheckRun>,
    health: &Arc<crate::admin::HealthState>,
) -> Rig {
    let (queues, receivers) = shard_queues(shards, 64);
    let labels = crate::metrics::ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("rig"),
        "fake",
    );
    let metrics = (0..shards)
        .map(|shard| {
            crate::metrics::SinkShardMetrics::new(
                &labels,
                u32::try_from(shard).unwrap(),
                &["r0".to_owned()],
                crate::metrics::E2eBasis::Ingest,
            )
        })
        .collect();
    let wake = crate::sink::ReadinessWake::default();
    let pool = crate::sink::SinkPool::spawn(
        Arc::new(writer.clone()),
        (0..shards).map(|shard| vec![shard]).collect(),
        receivers,
        cfg,
        Arc::new(crate::backpressure::InflightBudget::new()),
        metrics,
        "test",
        "rig",
        vec![vec!["r0".to_owned()]; shards],
        SinkFailures::new(),
        crate::sink::ShardWatch {
            probed: probe.is_some(),
            wake: wake.clone(),
        },
        &tokio::runtime::Handle::current(),
        Arc::new(IoSystemClock),
    );
    let shard_readiness = pool.readiness();
    let readiness = crate::sink::Readiness {
        sinks: vec![crate::sink::SinkReadiness {
            sink: "rig".into(),
            probe: probe.map(|probe| measured("rig", shards, probe)),
            shards: shard_readiness.clone(),
        }],
        wake,
    };
    Rig {
        writer: writer.clone(),
        queues,
        shards: shard_readiness,
        pool: Some(pool),
        watched: watch_readiness(readiness, checks, health),
    }
}

/// Sleep `secs` seconds in steps of one, asserting `ready` after each.
async fn holds_for(secs: u64, ready: impl Fn() -> bool, what: &str) {
    for second in 0..secs {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(ready(), "{what}, {second} s in");
    }
}

/// A shard whose every breaker is open reads not ready while its probe
/// answers, however long `open_for` keeps it quarantined, and no round asks it.
#[test]
fn a_writing_shard_with_every_breaker_open_is_not_ready_while_its_probe_answers() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at once");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "every breaker is open");
        holds_for(200, || !health.ready(), "quarantined").await;
        assert_eq!(writer.asked(0), 1, "asked only before the write");
        drop(rig.watched);
    });
}

/// The probe gauge of a sink's only shard clears at the first round after a
/// write, and reads 1 again once the shard is idle and its probe still fails.
#[test]
fn the_probe_gauge_clears_while_its_only_shard_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(failing("rig-0-0"), 1.0, "failed its first probe");
        rig.send(0);
        // Rounds run every 5 s while the shard reads not ready.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(failing("rig-0-0"), 0.0, "the shard writes");
        // The round after that comes 30 s later, with the shard idle.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(failing("rig-0-0"), 1.0, "idle, and still failing");
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A round clears the gauges of the shard that writes and keeps those of the
/// shard it asks.
#[test]
fn the_probe_gauge_clears_only_for_the_shard_that_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (1.0, 1.0));
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (0.0, 1.0));
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A probe that reports a replica of a shard the round does not ask leaves
/// its gauge at 0.
#[test]
fn a_report_for_a_shard_the_round_skips_moves_no_gauge() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, round| async move {
        for replica in ["rig-0-0", "rig-0-1"] {
            round.failed(0, replica, &SinkError::retryable("refused"));
        }
        round.failed(1, "rig-1-0", &SinkError::retryable("refused"));
        Err(SinkError::retryable("refused"))
    });
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (1.0, 1.0));
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (0.0, 1.0));
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A shard that writes reads ready while its probe fails, and no round asks
/// it.
#[test]
fn a_writing_shard_is_ready_while_its_probe_fails() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!health.ready(), "uncovered");
        for _ in 0..20 {
            rig.send(0);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.ready(), "{:?}", health.unready());
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(rig.writer.asked(0), 1, "asked only before the first write");
        drop(rig.watched);
    });
}

/// A sink whose probe and writes fail from the start stays not ready while
/// its breakers stay closed: a failed write never vouches for a shard.
#[test]
fn a_sink_down_at_start_stays_not_ready_through_failed_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1_000, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        rig.send(0);
        holds_for(60, || !health.ready(), "failing").await;
        assert!(!rig.shards[0].asked(rig.shards[0].now()), "writing");
        drop(rig.watched);
    });
}

/// A write that succeeds while a round is under way outranks the round's
/// verdict, which carries the round's start.
#[test]
fn a_success_during_a_round_outranks_its_verdict() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Silent);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "a success vouches");
        // The replica fails at its 10 s bound, uncovering the shard as of 0 s.
        tokio::time::sleep(Duration::from_secs(9)).await;
        assert_eq!(writer.asked(0), 1);
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A shard's breakers opening reach `/readyz` while a check takes its whole
/// bound.
#[test]
fn a_shard_health_edge_reaches_readyz_during_a_check() {
    let health = unprobed_health();
    let failures = SinkFailures::new();
    let (metrics, _failing) = check_gauge("rig");
    let silent: super::SinkCheckFn = Box::new(|| Box::pin(std::future::pending()));
    let checks = vec![super::runtime::SinkCheckRun::new(
        SinkCheck {
            sink: "rig".into(),
            check: silent,
            metrics,
        },
        &health,
        &failures,
    )];
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            Some(writer.probe(1)),
            checks,
            &health,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(health.ready(), "covered");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the check still runs");
        drop(rig.watched);
    });
}

/// A round asks an idle shard and leaves a writing one alone.
#[test]
fn an_idle_shard_is_probed_and_a_writing_shard_is_not() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            rig.send(1);
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(writer.asked(0), 4, "rounds at 0, 30, 60 and 90 s");
        assert_eq!(writer.asked(1), 1, "asked only before the first write");
        assert!(health.ready());
        drop(rig.watched);
    });
}

/// A round with no idle shard does not call the probe.
#[test]
fn a_round_with_no_idle_shard_does_not_call_the_probe() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let probe = {
        let calls = Arc::clone(&calls);
        probe_by_round(move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
    };
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            rig.send(0);
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "only the round at 0 s");
        drop(rig.watched);
    });
}

/// A sink with no probe reads not ready while a writing shard has every
/// breaker open.
#[test]
fn a_sink_with_no_probe_is_not_ready_while_a_writing_shard_is_quarantined() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            None,
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "no write yet");
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        holds_for(200, || !health.ready(), "quarantined").await;
        drop(rig.watched);
    });
}

/// A shard of a sink with no probe reads ready again once it has written
/// nothing for 30 s, whatever its breakers were left at.
#[test]
fn an_idle_shard_of_a_sink_with_no_probe_reads_ready_again() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(600), 1),
            None,
            Vec::new(),
            &health,
        );
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "its breaker opened");
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(!health.ready(), "written 29 s ago");
        // Not ready keeps the 5 s pace, so a round asks it by 35 s.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A pipeline whose sink has no probe reads connected from the start.
#[test]
fn a_pipeline_with_no_probe_starts_connected() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            None,
            Vec::new(),
            &health,
        );
        tokio::task::yield_now().await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// The sinks read not ready until their first round covers them.
#[test]
fn the_sinks_wait_for_the_first_round_at_start() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, _| async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A pool whose writes never return drains by its deadline while the
/// readiness task and the probe run.
#[test]
fn a_sink_whose_writes_hang_shuts_down_by_its_deadline_with_readiness_running() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Silent);
    paused(async {
        let mut rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        rig.send(0);
        rig.send(1);
        tokio::time::sleep(Duration::from_secs(45)).await;
        let pool = rig.pool.take().expect("the pool");
        drop(rig.queues);
        let started = IoStopwatch::start(&IoSystemClock);
        let report = tokio::time::timeout(HANG, pool.drain(Duration::from_secs(5)))
            .await
            .expect("the drain ends");
        assert_eq!(report.abandoned, 2);
        // The deadline, and under the pool's 1 s backstop past it.
        assert!(
            started.elapsed(&IoSystemClock) < Duration::from_secs(6),
            "{:?}",
            started.elapsed(&IoSystemClock)
        );
        assert!(!rig.watched.probe.is_finished());
        drop(rig.watched);
    });
}

/// A shard whose writes stop returning, with its breakers closed, is asked
/// once its last write is 30 s old, and reads not ready when its replica
/// does not answer.
#[test]
fn a_shard_whose_writes_hang_reads_not_ready_once_its_replicas_stop_answering() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        writer.writes(Answer::Silent);
        writer.probes(Answer::Silent);
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(health.ready(), "written 20 s ago");
        // Rounds at 30 s (written under 30 s ago) and 60 s, whose replica
        // fails at its 10 s bound.
        tokio::time::sleep(Duration::from_secs(51)).await;
        assert!(!health.ready(), "the round at 60 s asked it");
        drop(rig.watched);
    });
}

/// A probe's verdict for a shard its round does not ask is dropped, so a
/// probe that covers every shard cannot make a quarantined, holding shard
/// ready.
#[test]
fn a_verdict_for_an_unasked_shard_is_dropped() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        round.covered(1);
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        holds_for(120, || !rig.shards[0].ready(), "quarantined").await;
        assert!(rig.shards[1].ready(), "idle and covered");
        assert!(!health.ready());
        drop(rig.watched);
    });
}

/// A decision for a shard past the sink's last is ignored.
#[test]
fn a_shard_out_of_range_is_ignored() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, round| async move {
        round.uncovered(1);
        round.uncovered(usize::MAX);
        round.covered(0);
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!rig.watched.probe.is_finished());
        drop(rig.watched);
    });
}

/// A round follows the 5 s pace while a shard reads not ready by its
/// breakers, though every replica it asks answers.
#[test]
fn a_shard_not_ready_by_its_breakers_keeps_the_5_second_pace() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        // The round at 0 s covered both shards, so the next is at 30 s.
        tokio::time::sleep(Duration::from_secs(31)).await;
        let before = writer.asked(1);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(writer.asked(1) - before, 6, "a round every 5 s");
        assert_eq!(writer.asked(0), 1);
        drop(rig.watched);
    });
}

/// A shard that went idle on open breakers and was covered by a round reads
/// not ready as soon as its next batch waits on those breakers.
#[test]
fn a_batch_parked_on_open_breakers_after_an_idle_cover_reads_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(300), 1),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at start");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the breaker opened");
        assert!(!rig.shards[0].holding().load(Ordering::SeqCst), "abandoned");
        tokio::time::sleep(Duration::from_secs(70)).await;
        assert!(health.ready(), "idle, and a round covered it");
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(rig.shards[0].holding().load(Ordering::SeqCst), "parked");
        holds_for(200, || !health.ready(), "parked on open breakers").await;
        drop(rig.watched);
    });
}

/// A shard that went idle on open breakers and was covered by a round reads
/// not ready while its next batch's half-open trial write hangs.
#[test]
fn a_hanging_half_open_write_after_an_idle_cover_reads_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(40), 1),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at start");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the breaker opened");
        tokio::time::sleep(Duration::from_secs(70)).await;
        assert!(health.ready(), "idle, and a round covered it");
        writer.writes(Answer::Silent);
        writer.probes(Answer::Silent);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(rig.shards[0].holding().load(Ordering::SeqCst), "writing");
        holds_for(300, || !health.ready(), "a half-open write that hangs").await;
        drop(rig.watched);
    });
}

/// In a sink with no probe, a round that asks an idle shard gives no verdict
/// to a quarantined shard that holds a batch.
#[test]
fn an_idle_shard_does_not_vouch_for_a_held_quarantined_one() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            None,
            Vec::new(),
            &health,
        );
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "shard 0's breaker opened");
        // Every round asks shard 1, which never writes. Shard 0 holds its
        // batch behind an open breaker, so no round asks it.
        holds_for(120, || !health.ready(), "shard 0 is still quarantined").await;
        drop(rig.watched);
    });
}

/// Once the probe task stops on a panic, a later readiness edge leaves the
/// sinks not ready.
#[test]
fn a_breaker_edge_after_a_probe_panic_leaves_the_sinks_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|n, _| async move {
        assert_eq!(n, 1, "the probe panics");
        Err(SinkError::retryable("down"))
    });
    paused(async {
        let mut rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        let joined = tokio::time::timeout(Duration::from_secs(60), &mut rig.watched.probe)
            .await
            .expect("the probe task ends at its second round");
        assert!(joined.unwrap_err().is_panic());
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(rig.shards[0].ready(), "the write vouches for the shard");
        assert!(!health.ready(), "the probe stopped");
        drop(rig.watched);
    });
}

// ---------------------------------------------- failures of a running source --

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

/// The `spate_source_revocation_timeouts_total` value of one pipeline.
fn revocation_timeouts(rendered: &str, pipeline_name: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::SOURCE_REVOCATION_TIMEOUTS_TOTAL,
        &[("pipeline", pipeline_name)],
    )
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

/// The drain deadline of [`start_revoking`], out of reach of a frozen clock.
const REVOKE_DRAIN: Duration = Duration::from_secs(600);

/// Start a run named `name` on the Prometheus exporter, with its stop clock
/// on `clock` and every periodic flush an hour away.
fn start_revoking(
    name: &str,
    clock: &Arc<crate::clock::TestClock>,
    mode_factory: impl Fn(Arc<ChainShared>, Arc<Mutex<SourceLog>>) -> FakeChain + Send + 'static,
) -> (Harness, crate::metrics::MetricsHandle) {
    let mut cfg = stop_config(REVOKE_DRAIN);
    cfg.pipeline.name = name.into();
    cfg.checkpoint.interval = Duration::from_secs(3600);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let handle = install_prometheus(&cfg);
    let clock = Arc::clone(clock);
    let h = start_with(
        cfg,
        no_idle_flush(),
        |runtime| runtime.with_stop_clock(clock),
        mode_factory,
    );
    (h, handle)
}

/// Wait until the controller is waiting on a revocation's drain, so that its
/// deadline is set.
fn wait_for_revocation_wait(h: &Harness) {
    wait_until(HANG, "the wait on the drain", || {
        h.shared.lock().unwrap().renew_held_calls > 0
    });
}

/// Stop the run and return the revocation timeouts it counted.
fn timeouts_at_exit(h: Harness, handle: &crate::metrics::MetricsHandle, name: &str) -> Option<f64> {
    h.shutdown.trigger();
    joined(&h);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    revocation_timeouts(&handle.render(), name)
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

// ------------------------------------- a revocation during a not-ready hold --

/// A run whose one thread holds a batch as not ready, on a frozen stop clock.
struct HeldRevocation {
    name: &'static str,
    h: Harness,
    handle: crate::metrics::MetricsHandle,
    clock: Arc<crate::clock::TestClock>,
    answers: Arc<AtomicUsize>,
    end: Arc<Mutex<Option<HoldEnd>>>,
}

impl HeldRevocation {
    /// Lane 0 on partition 0, whose batch the thread holds.
    fn held_lane() -> LaneSpec {
        lane(0, 0, std::slice::from_ref(&(0..10)))
    }

    /// Assign the held lane and then `others`. Returns once the thread holds
    /// the batch.
    fn start(name: &'static str, others: Vec<LaneSpec>) -> HeldRevocation {
        let mut lanes = vec![Self::held_lane()];
        lanes.extend(others);
        Self::assign(name, lanes)
    }

    /// Assign `lanes`, the held lane among them, in that order. Returns once
    /// the thread holds the batch.
    fn assign(name: &'static str, lanes: Vec<LaneSpec>) -> HeldRevocation {
        let answers = Arc::new(AtomicUsize::new(0));
        let end = Arc::new(Mutex::new(None));
        let mode = (Arc::clone(&answers), Arc::clone(&end));
        let clock = crate::clock::TestClock::frozen();
        let (h, handle) = start_revoking(name, &clock, move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::NotReady {
                answers: Arc::clone(&mode.0),
                end: Arc::clone(&mode.1),
            },
            batches_seen: 0,
        });
        h.script.lock().unwrap().push_back(Script::Assign(lanes));
        let held = HeldRevocation {
            name,
            h,
            handle,
            clock,
            answers,
            end,
        };
        held.wait_for_answers(1);
        held
    }

    /// Wait for `n` more not-ready answers.
    fn wait_for_answers(&self, n: usize) {
        let target = self.answers.load(Ordering::Relaxed) + n;
        wait_until(HANG, "not-ready answers", || {
            self.answers.load(Ordering::Relaxed) >= target
        });
    }

    fn script(&self, event: Script) {
        self.h.script.lock().unwrap().push_back(event);
    }

    /// Revoke `lane`, and return once the thread has read the revocation and
    /// still holds its batch.
    fn revoke_through_the_hold(&self, lane: u32) {
        self.script(Script::Revoke(vec![LaneId(lane)]));
        wait_for_revocation_wait(&self.h);
        // The thread reads its messages after each answer, so the second
        // answer from here follows a read that found the revocation.
        self.wait_for_answers(2);
    }

    fn log_lane_drops(&self) {
        self.h.shared.lock().unwrap().log_lane_drops = true;
    }

    /// How many lanes were dropped since [`log_lane_drops`](Self::log_lane_drops).
    fn lanes_dropped(&self) -> usize {
        let log = self.h.shared.lock().unwrap();
        log.log.iter().filter(|e| *e == "lane-dropped").count()
    }

    fn end_hold(&self, end: HoldEnd) {
        *self.end.lock().unwrap() = Some(end);
    }

    fn wait_for_the_revocation(&self) {
        wait_until(HANG, "the revocation's flush", || {
            self.h.shared.lock().unwrap().flush_commits_calls > 0
        });
    }

    fn committed(&self) -> Option<i64> {
        let log = self.h.shared.lock().unwrap();
        log.committed.get(&PartitionId(0)).copied()
    }

    fn abandoned_lines(&self) -> usize {
        warn_lines(self.h.logs.lines())
            .iter()
            .filter(|line| line.contains("revocation during a blocked batch; abandoning it"))
            .count()
    }

    /// Stop the run and return the revocation timeouts it counted.
    fn timeouts(self) -> Option<f64> {
        timeouts_at_exit(self.h, &self.handle, self.name)
    }
}

/// A revocation that takes the lane of a batch held as not ready ends the
/// hold, and commits nothing for the batch.
#[test]
fn a_revocation_ends_the_hold_of_a_lane_it_takes() {
    let run = HeldRevocation::start("revoked-hold", vec![]);
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A revocation that takes the held batch's partition ends the hold while the
/// thread keeps a lane on another partition.
#[test]
fn a_revocation_ends_the_hold_when_another_partition_stays() {
    let run = HeldRevocation::start("revoked-beside-kept", vec![lane(1, 1, &[])]);
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A lane retired during the hold no longer keeps the partition, so a
/// revocation of the held lane ends the hold.
#[test]
fn a_lane_retired_during_a_hold_does_not_keep_it() {
    let run = HeldRevocation::start("retired-in-hold", vec![lane(1, 0, &[])]);
    run.script(Script::Retire(vec![LaneId(1)]));
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A lane revoked earlier in the hold no longer keeps the partition, so a
/// revocation of the held lane ends the hold.
#[test]
fn a_lane_revoked_earlier_in_a_hold_does_not_keep_it() {
    let run = HeldRevocation::start("revoked-in-hold", vec![lane(1, 0, &[])]);
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    assert_eq!(run.abandoned_lines(), 0);
    run.script(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the held batch to be given up", || {
        run.abandoned_lines() == 1
    });
    assert_eq!(run.committed(), None);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// The held lane is revoked while another lane keeps its partition, and that
/// drain times out. A revocation of the other lane then ends the hold.
#[test]
fn a_revocation_of_the_partitions_last_lane_ends_the_hold() {
    let run = HeldRevocation::start("last-lane", vec![lane(1, 0, &[])]);
    run.revoke_through_the_hold(0);
    run.clock.advance(REVOKE_DRAIN);
    wait_until(HANG, "the first revocation's timeout", || {
        revocation_timeouts(&run.handle.render(), run.name) == Some(1.0)
    });
    assert_eq!(run.abandoned_lines(), 0);
    run.script(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "the held batch to be given up", || {
        run.abandoned_lines() == 1
    });
    assert_eq!(run.committed(), None);
    assert_eq!(run.timeouts(), Some(1.0));
}

/// A revocation of another lane is answered during a not-ready hold. The
/// revoked lane is dropped, and the thread keeps the batch. Regression for
/// #3023.
#[test]
fn a_revocation_of_another_lane_keeps_the_hold() {
    let run = HeldRevocation::start("kept-hold", vec![lane(1, 1, &[])]);
    run.log_lane_drops();
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    assert_eq!(run.lanes_dropped(), 1);
    run.wait_for_answers(2);
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 0);

    run.end_hold(HoldEnd::Take);
    wait_until(HANG, "the held batch is taken", || {
        run.h.chain.consumed.load(Ordering::Relaxed) >= 10
    });
    run.h.shutdown.trigger();
    joined(&run.h);
    let report = run.h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 10)]);
    let timeouts = revocation_timeouts(&run.handle.render(), run.name);
    assert_eq!(timeouts, Some(0.0));
}

/// A finished lane that retires during a not-ready hold is dropped during it.
#[test]
fn a_lane_that_retires_during_a_hold_is_dropped() {
    let run = HeldRevocation::start("hold-retire", vec![lane(1, 1, &[])]);
    run.log_lane_drops();
    run.script(Script::Retire(vec![LaneId(1)]));
    wait_until(HANG, "the retired lane is dropped", || {
        run.lanes_dropped() == 1
    });
    run.end_hold(HoldEnd::Take);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A revocation that takes the held lane and leaves another lane on its
/// partition keeps the hold, because failing the batch would stall a partition
/// that stays assigned. The other lane is polled after the held one, then
/// before it.
#[test]
fn a_revocation_that_leaves_a_lane_on_the_partition_keeps_the_hold() {
    let held = HeldRevocation::held_lane;
    for (name, lanes) in [
        ("kept-lane-after", vec![held(), lane(1, 0, &[])]),
        ("kept-lane-before", vec![lane(1, 0, &[]), held()]),
    ] {
        let run = HeldRevocation::assign(name, lanes);
        run.revoke_through_the_hold(0);
        run.end_hold(HoldEnd::Take);
        run.wait_for_the_revocation();
        assert_eq!(run.committed(), Some(10), "{name}");
        assert_eq!(run.abandoned_lines(), 0, "{name}");
        assert_eq!(run.timeouts(), Some(0.0), "{name}");
    }
}

/// Messages that arrive during a not-ready hold are served in the order they
/// were sent: a lane added and then revoked is stopped once, during the hold.
#[test]
fn messages_read_during_a_hold_are_served_in_order() {
    let run = HeldRevocation::start("hold-order", vec![]);
    run.script(Script::Add(vec![lane(1, 1, &[])]));
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    run.end_hold(HoldEnd::Take);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A thread that fails while it holds a batch answers the revocation it could
/// not serve during the hold, which leaves a lane on the batch's partition,
/// and the stop after it. The stop clock is frozen, so a run that waits for a
/// deadline never returns.
#[test]
fn a_hold_that_ends_fatally_answers_the_messages_it_read() {
    for (name, end) in [
        ("fatal-hold", HoldEnd::Fatal),
        ("panicked-hold", HoldEnd::Panic),
    ] {
        let run = HeldRevocation::start(name, vec![lane(1, 0, &[])]);
        run.revoke_through_the_hold(0);
        run.end_hold(end);
        joined(&run.h);
        let report = run.h.join.join().unwrap().unwrap();
        assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
        let timeouts = revocation_timeouts(&run.handle.render(), name);
        assert_eq!(timeouts, Some(0.0), "{name}");
    }
}

/// Passes payloads through, and answers not ready to each `wait` until
/// `release` is set.
#[derive(Clone, Default)]
struct HoldsWait {
    answers: Arc<AtomicUsize>,
    release: Arc<AtomicBool>,
}

impl HoldsWait {
    /// Start a run of a real chain over this deserializer and `encoder`, with
    /// one shard and no commit tick, on a frozen stop clock.
    fn start_encoding<E>(
        &self,
        encoder: E,
        options: RuntimeOptions,
    ) -> (
        Harness,
        IoReceiver<EncodedChunk>,
        Arc<crate::clock::TestClock>,
    )
    where
        E: ChunkEncoder<Owned<Vec<u8>>> + Clone + Send + 'static,
    {
        let clock = crate::clock::TestClock::frozen();
        let mut cfg = stop_config(REVOKE_DRAIN);
        cfg.checkpoint.interval = Duration::from_secs(3600);
        let (queues, mut receivers) = shard_queues(1, 64);
        let deser = self.clone();
        let stop_clock = Arc::clone(&clock);
        let h = start_chains(
            cfg,
            options,
            |_| {},
            move |runtime, _| runtime.with_stop_clock(stop_clock),
            move |_, _, _| {
                crate::ops::chain_owned(deser.clone(), "test", "main")
                    .sink(
                        encoder.clone(),
                        crate::sink::KeyHashRouter,
                        crate::ops::ChunkConfig::default(),
                        queues.clone(),
                        Arc::new(crate::backpressure::InflightBudget::new()),
                    )
                    .build()
            },
        );
        (h, receivers.remove(0), clock)
    }

    /// [`start_encoding`](Self::start_encoding) over [`VecEncoder`].
    fn start(&self) -> (Harness, IoReceiver<EncodedChunk>) {
        let (h, chunks, _) = self.start_encoding(VecEncoder, test_options());
        (h, chunks)
    }

    fn wait_for_the_hold(&self) {
        wait_until(HANG, "the batch is held", || {
            self.answers.load(Ordering::Relaxed) > 0
        });
    }
}

impl crate::deser::Deserializer<crate::deser::Owned<Vec<u8>>> for HoldsWait {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &crate::record::RawPayload<'buf>,
        ack: &crate::checkpoint::AckRef,
        out: &mut dyn crate::deser::EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), crate::error::DeserError> {
        if raw.bytes == b"wait" && !self.release.load(Ordering::Relaxed) {
            self.answers.fetch_add(1, Ordering::Relaxed);
            return Err(crate::error::DeserError::not_ready("scripted"));
        }
        crate::deser::BytesPassthrough.deserialize(raw, ack, out)
    }
}

/// After a revocation abandons a batch partway, the thread's next batch
/// delivers its own records alone. The batch is held at its second payload, so
/// a cursor left behind also shows.
#[test]
fn a_thread_reads_on_after_a_revocation_abandons_its_batch() {
    let deser = HoldsWait::default();
    let (h, mut chunks) = deser.start();
    let batch = |first: &[u8], second: &[u8]| vec![vec![(0, first.to_vec()), (1, second.to_vec())]];
    assign_one_lane_scripted(&h, batch(b"one", b"wait"));
    deser.wait_for_the_hold();
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    assign_one_lane_scripted(&h, batch(b"three", b"four"));

    let mut rows = Vec::new();
    wait_until(HANG, "the second batch's records", || {
        rows.extend(drain_rows(&mut chunks));
        rows.iter().any(|row| row == b"four")
    });
    h.shutdown.trigger();
    joined(&h);
    rows.extend(drain_rows(&mut chunks));
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(rows, [b"one".to_vec(), b"three".to_vec(), b"four".to_vec()]);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 2)]);
}

/// A revocation of another lane flushes the chain partway through a held
/// batch. The records before the held payload reach the sink during the hold,
/// and each record of the batch reaches it once.
#[test]
fn a_flush_partway_through_a_held_batch_keeps_it_whole() {
    let deser = HoldsWait::default();
    let (h, mut chunks) = deser.start();
    let batch = [b"one".as_slice(), b"wait", b"three"];
    let mut held = lane(0, 0, &[]);
    held.batches = vec![(0..).zip(batch.map(<[u8]>::to_vec)).collect()];
    let script = |event| h.script.lock().unwrap().push_back(event);
    script(Script::Assign(vec![held, lane(1, 1, &[])]));
    deser.wait_for_the_hold();
    script(Script::Revoke(vec![LaneId(1)]));

    let mut rows = Vec::new();
    wait_until(HANG, "the record read before the hold", || {
        rows.extend(drain_rows(&mut chunks));
        !rows.is_empty()
    });
    assert_eq!(rows, [b"one"]);
    deser.release.store(true, Ordering::Relaxed);
    wait_until(HANG, "the rest of the batch", || {
        rows.extend(drain_rows(&mut chunks));
        rows.len() >= batch.len()
    });
    h.shutdown.trigger();
    joined(&h);
    rows.extend(drain_rows(&mut chunks));
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(rows, batch);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 3)]);
}

/// Encodes as [`VecEncoder`] does, and panics when it finishes a chunk once
/// the flag is set.
#[derive(Clone, Default)]
struct PanicsOnFinish(Arc<AtomicBool>);

impl ChunkEncoder<Owned<Vec<u8>>> for PanicsOnFinish {
    fn encode(
        &mut self,
        rec: &crate::record::Record<Vec<u8>>,
        buf: &mut bytes::BytesMut,
    ) -> Result<(), SinkError> {
        ChunkEncoder::encode(&mut VecEncoder, rec, buf)
    }

    fn finish_chunk(&mut self, _: &mut bytes::BytesMut) -> Result<(), SinkError> {
        assert!(!self.0.load(Ordering::Relaxed), "scripted encoder panic");
        Ok(())
    }
}

/// A panic in a flush that a message asks for during a hold fails the held
/// batch, whose records were never read. The open chunk holds a record of
/// another partition alone, so nothing else fails the batch. The stop clock is
/// frozen, so a revocation nothing answers never ends.
#[test]
fn a_panic_in_a_flush_during_a_hold_commits_nothing() {
    for (name, event) in [
        ("commit", Script::CommitReady(vec![PartitionId(0)])),
        ("revocation", Script::Revoke(vec![LaneId(0)])),
    ] {
        let deser = HoldsWait::default();
        let encoder = PanicsOnFinish::default();
        let (h, mut chunks, _clock) = deser.start_encoding(encoder.clone(), no_idle_flush());
        let script = |event| h.script.lock().unwrap().push_back(event);
        let mut earlier = lane(0, 0, &[]);
        earlier.batches = vec![vec![(0, b"earlier".to_vec())]];
        let mut held = lane(1, 1, &[]);
        held.batches = vec![vec![(0, b"wait".to_vec()), (1, b"two".to_vec())]];
        script(Script::Assign(vec![earlier]));
        // The second poll follows the push of the first poll's batch.
        wait_until(HANG, "the earlier batch is read", || polls_of(&h, 0) >= 2);
        script(Script::Add(vec![held]));
        deser.wait_for_the_hold();
        encoder.0.store(true, Ordering::Relaxed);
        script(event);

        joined(&h);
        let report = h.join.join().unwrap().unwrap();
        let ExitState::Failed(error) = &report.state else {
            panic!("{name}: {report:?}");
        };
        assert_eq!(
            error.reason, "operator chain panicked: scripted encoder panic",
            "{name}"
        );
        assert_eq!(drain_rows(&mut chunks), Vec::<Vec<u8>>::new(), "{name}");
        assert_eq!(report.final_watermarks, [], "{name}");
    }
}

// ---------------------------------------- panics on a pipeline thread --

fn panicking_flush_chain(shared: Arc<ChainShared>, log: Arc<Mutex<SourceLog>>) -> FakeChain {
    FakeChain {
        shared,
        log,
        mode: ChainMode::PanicOnFlush,
        batches_seen: 0,
    }
}

/// Wait for the run to end by itself, and return the component and reason it
/// failed with.
fn failure_of(h: Harness) -> (String, String) {
    joined(&h);
    let report = h.join.join().unwrap().expect("the run starts");
    let ExitState::Failed(failure) = report.state else {
        panic!("a pipeline thread's panic fails the run: {report:?}");
    };
    (failure.component, failure.reason)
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
const LANE_DROP_PANIC: &str = "pipeline thread panicked: scripted panic in a lane's drop";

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
    h.script
        .lock()
        .unwrap()
        .push_back(Script::CommitReady(vec![PartitionId(0)]));
    wait_for_a_later_event_poll(&h, "the hint is delivered");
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

/// A lane that panics as it drops while the thread holds another lane's batch
/// fails that batch, whose records no sink has.
#[test]
fn a_panic_in_a_lane_drop_during_a_hold_commits_nothing() {
    let run = HeldRevocation::start("drop-panic-in-hold", vec![lane(1, 1, &[])]);
    run.h
        .shared
        .lock()
        .unwrap()
        .panicking_drops
        .insert(LaneId(1));
    run.script(Script::Revoke(vec![LaneId(1)]));
    let log = Arc::clone(&run.h.shared);
    assert_eq!(failure_of(run.h).1, LANE_DROP_PANIC);
    assert_eq!(log.lock().unwrap().committed.len(), 0);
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

// -------------------------------------------------- what a stop leaves --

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
