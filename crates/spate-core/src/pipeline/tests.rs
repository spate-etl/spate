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
use crate::clock::Clock as _;
use crate::config::{ConfigError, PipelineConfig};
use crate::deser::Owned;
use crate::error::{ErrorClass, SinkError, SourceError};
use crate::feed::memory::MemoryFeed;
use crate::metrics::names;
use crate::ops::RunnableChain;
use crate::ops::tests::VecEncoder;
use crate::pipeline::runtime::{PipelineRuntime, Spawn, metrics_settings};
use crate::record::PartitionId;
use crate::sink::{ChunkEncoder, EncodedChunk, shard_queues};
use crate::source::{LaneId, Source, SourceCtx, SourceEvent};
use spate_test::{HANG, LogCapture, MetricSample, capture_logs, wait_until};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::sync::mpsc::Receiver as IoReceiver;
use tokio::sync::oneshot;

mod backpressure;
mod commits;
mod failures;
mod feed_section;
mod final_commit;
mod finished_lanes;
mod gauge_claims;
mod giving_up;
mod held_run;
mod holds;
mod idle_flush;
mod inflight_ceiling;
mod metrics;
mod panics;
mod revocation;
mod shard_readiness;
mod sink_checks;
mod stalls;
mod start;
mod stop;
mod teardown;
mod watermark_age;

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

/// The `spate_checkpoint_commits_total` value for one pipeline and outcome.
fn commits_counter(rendered: &str, pipeline_name: &str, outcome: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::CHECKPOINT_COMMITS_TOTAL,
        &[("pipeline", pipeline_name), ("outcome", outcome)],
    )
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

/// The WARN lines among `lines`. The formatter pads the level to five
/// characters.
fn warn_lines(lines: Vec<String>) -> Vec<String> {
    lines
        .into_iter()
        .filter(|line| line.trim_start().starts_with("WARN"))
        .collect()
}

/// One pipeline's series of the family `name`, sorted by their labels.
fn family_series(rendered: &str, name: &str, pipeline_name: &str) -> Vec<MetricSample> {
    let mut out = spate_test::metric_series(rendered, name, &[("pipeline", pipeline_name)]);
    out.sort_by(|a, b| a.labels.cmp(&b.labels));
    out
}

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

/// [`test_config`] with the drain deadline an hour away. A run whose teardown
/// hangs gives up at that deadline and still returns, so a wait for the run to
/// end must not reach it.
fn unhurried_config() -> PipelineConfig {
    let mut cfg = test_config(1);
    cfg.checkpoint.drain_timeout = Duration::from_secs(3600);
    cfg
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

fn flush_calls(h: &Harness) -> usize {
    h.chain.flushes.load(Ordering::Relaxed)
}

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

/// Hints `partition` and waits for the next pass. The controller has then sent
/// the hint's flush requests, and a test may move the clock.
// The fake logs the hint as it hands it over, before the controller reads the
// clock for the window's end. Advancing earlier would move that end.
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
    let metrics = ::metrics::with_local_recorder(&recorder, || {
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

/// The component and reason of a failed run.
fn failure(report: &ExitReport) -> (&str, &str) {
    let ExitState::Failed(failure) = &report.state else {
        panic!("expected a failed run: {:?}", report.state);
    };
    (&failure.component, &failure.reason)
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

/// The `spate_source_revocation_timeouts_total` value of one pipeline.
fn revocation_timeouts(rendered: &str, pipeline_name: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::SOURCE_REVOCATION_TIMEOUTS_TOTAL,
        &[("pipeline", pipeline_name)],
    )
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

const LANE_DROP_PANIC: &str = "pipeline thread panicked: scripted panic in a lane's drop";
