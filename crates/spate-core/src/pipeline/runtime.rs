//! Process assembly: threads, runtimes, observability, and the run loop.

use super::controller::{
    CLOSE_SHARE, ControllerContext, ControllerReport, ControllerSignal, StopTimes, run_controller,
    take_driver_fatals,
};
use super::driver::{DriverContext, DriverExit, DriverParams, backpressure_params, run_driver};
use super::state_gauge::StateGauge;
use super::{DriverEvent, ExitReport, ExitState, SinkCheck, SinkRuntime, ThreadControl};
use crate::admin::{AdminServer, HealthState, HealthThresholds, ReadinessInput};
use crate::backpressure::{InflightBudget, WatermarkController};
use crate::checkpoint::Checkpointer;
use crate::clock::{Clock, SharedClock, SyncClock, SystemClock, deadline_after};
use crate::config::{
    ConfigError, HANDING_BACK_DRAIN_TIMEOUT, MetricsExporter, PinningMode, PipelineConfig,
    check_duration,
};
use crate::error::FatalError;
use crate::error::{ErrorClass, SinkError, SourceError};
use crate::feed::memory::{self, MemoryFeed};
use crate::feed::{
    DEAD_LETTER_READ_INTERVAL, DeadLetterSampler, Feed, FeedMetricsCtx, FeedOrigin, MeteredFeed,
    STOP_RESERVE,
};
use crate::metrics::{
    self, BackpressureMetrics, CheckpointMetrics, ComponentLabels, E2eBasis, Exporter, FeedMetrics,
    InflightBudgetMetrics, IoBusySampler, IoRuntimeMetrics, Meter, MetricRole, MetricsError,
    MetricsHandle, MetricsSettings, PipelineMetrics, PipelineState, SinkCheckMetrics,
    SourceMetrics,
};
use crate::ops::RunnableChain;
use crate::sink::{
    CHECK_TIMEOUT, IDLE_AFTER, ProbeRound, Readiness, ReadinessWake, RoundLog, ShardReadiness,
    SinkCheckFn, SinkFailures, SinkProbeFn, SinkReadiness, SinkRefusal,
};
use crate::source::{DrainBarrier, Source, SourceMetricsCtx};
use crate::task::{self, BoundError, ThreadBound};
use crate::telemetry::cpu;
use humantime_serde::re::humantime::format_duration;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;

/// Knobs that are not part of the user-facing YAML (loop granularities,
/// test hooks). The defaults suit production; tests shrink the timings.
#[derive(Clone, Debug)]
pub struct RuntimeOptions {
    /// Install SIGTERM/SIGINT handlers that trigger a graceful drain.
    /// Disable in tests and drive [`ShutdownHandle`] instead.
    pub handle_signals: bool,
    /// Max payloads per lane poll. [`PipelineRuntime::run`] refuses zero.
    pub max_records: usize,
    /// Lane poll timeout (also the paused/idle loop sleep).
    pub poll_timeout: Duration,
    /// Flush the chain after this long without new data.
    pub idle_flush: Duration,
    /// The longest wait between retries of a push or flush a full shard queue
    /// refused, which start at 200 µs, or at this when it is shorter, and
    /// double up to it. Also the wait before replaying a not-ready payload.
    pub blocked_retry: Duration,
    /// Controller `poll_events` timeout.
    pub event_poll_timeout: Duration,
    /// Version string published on `spate_pipeline_info`.
    pub version: String,
    /// How often to read the depth of the feed's dead-letter destination for
    /// `spate_feed_dead_letter_units`, starting at startup. A zero interval
    /// reads whenever no read is pending. `None` makes no such read, so every
    /// depth read the feed answers is its source's.
    pub dead_letter_read_interval: Option<Duration>,
}

impl Default for RuntimeOptions {
    fn default() -> Self {
        RuntimeOptions {
            handle_signals: true,
            max_records: 512,
            poll_timeout: Duration::from_millis(10),
            idle_flush: Duration::from_millis(100),
            blocked_retry: Duration::from_millis(2),
            event_poll_timeout: Duration::from_millis(50),
            version: env!("CARGO_PKG_VERSION").to_string(),
            dead_letter_read_interval: Some(DEAD_LETTER_READ_INTERVAL),
        }
    }
}

/// How often the main thread samples `spate_pipeline_io_busy_ratio`; the
/// upkeep cadence.
const IO_BUSY_INTERVAL: Duration = Duration::from_secs(5);

/// How long `run`, or a build that fails, waits for the source and the feed to
/// close and the io runtime to stop. The wait counts from the drain deadline,
/// or from the teardown's start when that is later, as after a final commit
/// past the deadline. A controller panic, a refused start and a build error
/// leave no deadline, so the wait then counts from the teardown's start. At the
/// defaults the drain deadline leaves 5 s before an orchestrator's kill; the
/// pool's backstop takes 1 s of it, and this leaves 1 s of the rest to the final
/// commit. A pipeline thread given up on at [`DRIVER_JOIN_GRACE`] takes 500 ms
/// of that second.
const CLOSE_GRACE: Duration = Duration::from_secs(3);

/// How long past their own deadline `run` waits for the pipeline threads to
/// end before it returns without the ones still running. The pool's backstop
/// then fires 1.5 s past that deadline, inside the controller's 2 s wait for
/// the sink drain.
const DRIVER_JOIN_GRACE: Duration = Duration::from_millis(500);

/// How long past the drain deadline `run` waits for a controller held in a
/// source call. No shorter than the longest single call a shipped source
/// makes: the Kafka source's `poll_events` can spend 10 s on a lookup and then
/// 10 s on commits.
const CONTROLLER_GRACE: Duration = Duration::from_secs(20);

/// Triggers a graceful drain from anywhere (tests, custom signal wiring).
#[derive(Clone, Debug)]
pub struct ShutdownHandle(Arc<StopRequest>);

impl ShutdownHandle {
    /// Begin the graceful stop: a source that reads on what it holds
    /// finishes first, then the drain runs. The drain deadline counts from
    /// the first call. Idempotent.
    pub fn trigger(&self) {
        self.0.trigger();
    }
}

/// A graceful stop's request: the flag the controller and `StopSignal` read,
/// and the instant of the first trigger, read on the stop clock.
pub(crate) struct StopRequest {
    flag: Arc<AtomicBool>,
    at: std::sync::Mutex<Option<Instant>>,
    clock: std::sync::Mutex<SharedClock>,
}

impl StopRequest {
    fn new(clock: SharedClock) -> StopRequest {
        StopRequest {
            flag: Arc::new(AtomicBool::new(false)),
            at: std::sync::Mutex::new(None),
            clock: std::sync::Mutex::new(clock),
        }
    }

    fn trigger(&self) {
        {
            let mut at = self.at.lock().expect("stop request lock");
            if at.is_none() {
                *at = Some(self.clock.lock().expect("stop request lock").now());
            }
        }
        // Stored after the instant, so a reader that sees the flag finds it.
        self.flag.store(true, Ordering::Release);
    }

    /// Whether a stop was asked for.
    pub(crate) fn is_set(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    /// When the stop was first asked for, if it was.
    pub(crate) fn triggered_at(&self) -> Option<Instant> {
        *self.at.lock().expect("stop request lock")
    }

    pub(crate) fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.flag)
    }
}

impl std::fmt::Debug for StopRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StopRequest")
            .field("set", &self.is_set())
            .field("at", &self.triggered_at())
            .finish_non_exhaustive()
    }
}

/// The pipeline could not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// Invalid effective configuration.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// Another live owner, a handle set or a claimed gauge, already holds a
    /// metric series this pipeline would publish, including a gauge the
    /// source or feed claims in its `attach_metrics` hook.
    #[error(transparent)]
    Metrics(#[from] MetricsError),
    /// A pipeline thread or the controller thread could not start.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// One pipeline process: source, per-thread chains, and a sink, built by
/// [`Pipeline::into_runtime`](super::Pipeline::into_runtime).
pub struct PipelineRuntime<S: Source> {
    config: PipelineConfig,
    source: S,
    chains: Box<dyn FnMut(usize) -> Box<dyn RunnableChain> + Send>,
    sink: SinkRuntime,
    budget: Arc<InflightBudget>,
    // Set by a stop request; the controller reads on to the reserve.
    stop: Arc<StopRequest>,
    // Set when the drain begins; the drivers read it.
    shutdown: Arc<AtomicBool>,
    stop_clock: SharedClock,
    // Drives the commit tick, the fast-commit window, the stall check, the
    // idle flush, the minimum pause and the health probe.
    clock: SharedClock,
    // How long a `CommitReady` partition keeps the tightened cadence; `None`
    // is one `checkpoint.interval`.
    chase_window: Option<Duration>,
    options: RuntimeOptions,
    // Declared before `io`, because its `Drop` may still need the runtime.
    feed: Option<(Arc<dyn Feed>, FeedOrigin)>,
    io: tokio::runtime::Runtime,
    io_busy_interval: Duration,
    io_busy_window: Duration,
    // What the builder started before `run`.
    assembled: Assembled,
    // The thread whose spawn is refused, to test the stop that follows.
    #[cfg(test)]
    refused_spawn: Option<Spawn>,
}

/// A thread `run` starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Spawn {
    /// The pipeline thread with this index.
    Pipeline(usize),
    Controller,
    /// The thread that runs the teardown after `run` gave up on the controller.
    Teardown,
}

/// What [`PipelineRuntime::prepare`] resolves for the rest of `run`.
struct Prepared {
    feed: Option<Arc<MeteredFeed>>,
    chains: Vec<Box<dyn RunnableChain>>,
    source_ct: String,
    pipeline_metrics: PipelineMetrics,
    checkpoint_metrics: CheckpointMetrics,
    budget_metrics: InflightBudgetMetrics,
    io_busy_metrics: IoRuntimeMetrics,
    source_metrics: Arc<SourceMetrics>,
}

impl<S: Source> std::fmt::Debug for PipelineRuntime<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineRuntime")
            .field("pipeline", &self.config.pipeline.name)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl<S: Source + 'static> PipelineRuntime<S> {
    /// Assemble a runtime. `chains` builds one erased chain per pipeline
    /// thread (thread index in). `io` and `assembled` are what
    /// [`assemble`](super::builder::assemble) started: `run` adopts the
    /// multi-thread I/O runtime, arms the health state and binds nothing.
    pub(crate) fn new(
        config: PipelineConfig,
        source: S,
        chains: impl FnMut(usize) -> Box<dyn RunnableChain> + Send + 'static,
        sink: SinkRuntime,
        budget: Arc<InflightBudget>,
        io: tokio::runtime::Runtime,
        assembled: Assembled,
    ) -> Self {
        PipelineRuntime {
            config,
            source,
            chains: Box::new(chains),
            sink,
            budget,
            stop: Arc::new(StopRequest::new(Arc::new(SystemClock))),
            shutdown: Arc::new(AtomicBool::new(false)),
            stop_clock: Arc::new(SystemClock),
            clock: Arc::new(SystemClock),
            chase_window: None,
            options: RuntimeOptions::default(),
            io,
            feed: None,
            io_busy_interval: IO_BUSY_INTERVAL,
            io_busy_window: IoBusySampler::WINDOW,
            assembled,
            #[cfg(test)]
            refused_spawn: None,
        }
    }

    /// Replace the I/O runtime and the assembled parts, for a test that
    /// spawns its own work on the runtime or holds the health state.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_assembly(
        mut self,
        io: tokio::runtime::Runtime,
        assembled: Assembled,
    ) -> Self {
        self.io = io;
        self.assembled = assembled;
        self
    }

    /// The I/O runtime's handle, for a test's hook to spawn on.
    #[cfg(test)]
    pub(crate) fn io_handle(&self) -> tokio::runtime::Handle {
        self.io.handle().clone()
    }

    /// Refuse the spawn of `thread`, so a test reaches the stop of the
    /// drivers already running.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn refusing_spawn(mut self, thread: Spawn) -> Self {
        self.refused_spawn = Some(thread);
        self
    }

    /// Sample the I/O runtime's busy ratio every `interval`, averaged over
    /// the trailing `window`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_io_busy_sampling(mut self, interval: Duration, window: Duration) -> Self {
        self.io_busy_interval = interval;
        self.io_busy_window = window;
        self
    }

    /// Override runtime options (returns `self` for chaining).
    #[must_use]
    pub(crate) fn with_options(mut self, options: RuntimeOptions) -> Self {
        self.options = options;
        self
    }

    /// Hand the source a feed built in code, for the config's `feed:`
    /// section to name; see [`Pipeline::with_feed`](super::Pipeline::with_feed) for
    /// the rules `run` checks.
    #[must_use]
    pub(crate) fn with_feed(mut self, feed: Arc<dyn Feed>) -> Self {
        self.feed = Some((feed, FeedOrigin::Given));
        self
    }

    /// Hand the source a feed code filled before the run, for the config's
    /// `feed:` section to name; see
    /// [`Pipeline::with_seeded_feed`](super::Pipeline::with_seeded_feed) for what the
    /// source may then assume.
    #[must_use]
    pub(crate) fn with_seeded_feed(mut self, feed: Arc<dyn Feed>) -> Self {
        self.feed = Some((feed, FeedOrigin::Seeded));
        self
    }

    /// A handle that triggers a graceful drain.
    #[must_use]
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(Arc::clone(&self.stop))
    }

    /// Read a graceful stop's reserve and deadlines, the waits for the
    /// pipeline threads, the sink's drain and the feed's close, the revocation
    /// drain deadline, the startup-error grace and the sink's drain budget on
    /// `clock`, so a test moves them by hand.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_stop_clock(mut self, clock: SharedClock) -> Self {
        *self.stop.clock.lock().expect("stop request lock") = Arc::clone(&clock);
        self.stop_clock = clock;
        self
    }

    /// Read the commit tick, the fast-commit window, the stall check, the
    /// idle flush, the minimum pause, the health probe, the feed's call
    /// timings and its dead-letter reads on `clock`, so a test moves them by
    /// hand. Every drain deadline is computed on the stop clock set by
    /// `with_stop_clock`, and the sink pool counts its share down on its own
    /// tokio clock.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_clock(mut self, clock: SharedClock) -> Self {
        self.clock = clock;
        self
    }

    /// Close each `CommitReady` partition's tightened window after `window`,
    /// so a test reaches the end of a window without a clock.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_chase_window(mut self, window: Duration) -> Self {
        self.chase_window = Some(window);
        self
    }

    /// Effective pipeline thread count: the config override, else
    /// [`default_thread_count`] over `available_parallelism`.
    /// `available_parallelism` respects cgroup CPU quotas, so Kubernetes
    /// limits size this correctly. Pods without limits see the node's cores;
    /// set `pipeline.threads` explicitly there.
    fn thread_count(&self) -> usize {
        self.config.pipeline.threads.unwrap_or_else(|| {
            let cores = std::thread::available_parallelism().map_or(2, usize::from);
            default_thread_count(cores, self.config.pipeline.io_threads)
        })
    }

    /// Check the configuration, claim the metrics, hand the source its feed and
    /// build one chain for each of `threads` pipeline threads.
    ///
    /// On an error `self` still holds the source and the feed, so neither
    /// drops here, where nothing bounds the drop.
    fn prepare(&mut self, threads: usize) -> Result<Prepared, StartError> {
        if self.options.max_records == 0 {
            return Err(ConfigError::Validation(
                "`RuntimeOptions::max_records` must be at least 1".into(),
            )
            .into());
        }
        if let (Some(section), Some((feed, origin))) = (&self.config.feed, &self.feed) {
            let named = section.backend().component_type();
            if feed.component_type() != named {
                return Err(ConfigError::Validation(format!(
                    "the feed passed to `{}` is `{}`, but `feed:` names `{named}`",
                    passed_to(*origin),
                    feed.component_type()
                ))
                .into());
            }
        }
        let mut resolved_feed = None;
        match (&self.config.feed, self.feed.clone()) {
            (Some(section), given) => {
                let (feed, origin) = match given {
                    Some(given) => given,
                    None if section.backend().component_type() == memory::COMPONENT_TYPE => {
                        let feed: Arc<dyn Feed> = Arc::new(MemoryFeed::from_section(section)?);
                        self.feed = Some((Arc::clone(&feed), FeedOrigin::Section));
                        (feed, FeedOrigin::Section)
                    }
                    None => {
                        return Err(ConfigError::Validation(format!(
                            "the `{}` feed backend is built in code: build it from the `feed:` \
                             section and pass it to `Pipeline::with_feed`",
                            section.backend().component_type()
                        ))
                        .into());
                    }
                };
                feed.check_section(section)?;
                if feed.hands_back() {
                    check_duration(
                        self.config.checkpoint.drain_timeout,
                        HANDING_BACK_DRAIN_TIMEOUT,
                    )
                    .map_err(|e| {
                        ConfigError::Validation(format!(
                            "checkpoint.drain_timeout: {e}: the `{}` feed stops reading {} \
                             before the drain deadline to hand its units back",
                            feed.component_type(),
                            format_duration(STOP_RESERVE)
                        ))
                    })?;
                }
                resolved_feed = Some((section, feed, origin));
            }
            (None, Some((_, origin))) => {
                return Err(ConfigError::Validation(format!(
                    "a feed was given with `{}`, but the file has no `feed:` section naming it",
                    passed_to(origin)
                ))
                .into());
            }
            (None, None) => {}
        }
        let pipeline_name = self.config.pipeline.name.clone();

        // The source's declared component_type feeds both its stage-metric
        // labels and the namespace of the custom-metrics Meter it receives in
        // `attach_metrics`.
        let source_ct = self.source.component_type().to_string();

        let runtime_labels = ComponentLabels::new(pipeline_name.clone(), "runtime", "pipeline");
        // Fallible: a second live pipeline of this name in one process would
        // publish state and lifecycle gauges over this one's (see "Series
        // ownership" in `docs/user/07-reference/metrics.md`). Refuse to start instead.
        let pipeline_metrics = PipelineMetrics::try_new(&runtime_labels, &self.options.version)?;
        pipeline_metrics.set_state(PipelineState::Starting);
        pipeline_metrics.set_threads(threads);

        // The controller's handle sets, resolved here rather than at the
        // controller's own construction below. Both claim series, and a
        // duplicate must fail before any driver thread exists. Past that
        // point a bare `?` would leak the threads instead of stopping them.
        let checkpoint_metrics = CheckpointMetrics::try_new(
            &ComponentLabels::new(pipeline_name.clone(), "checkpoint", "checkpoint"),
            self.config.metrics.per_partition_detail,
        )?;
        // The owner of the budget gauge. One series per pipeline; the
        // drivers' `BackpressureMetrics` carry the pause series per thread.
        let budget_metrics = InflightBudgetMetrics::try_new(&runtime_labels)?;
        // The owner of the I/O busy gauge, which this thread samples while it
        // waits on the controller below.
        let io_busy_metrics = IoRuntimeMetrics::try_new(&runtime_labels)?;
        // The owner of the source series. It publishes active lanes, and its
        // clone goes to the source, which is the only thing that can measure
        // lag. The per-thread instances are shadows of this one.
        let controller_source_metrics = Arc::new(SourceMetrics::try_new(&ComponentLabels::new(
            pipeline_name.clone(),
            "source",
            source_ct.clone(),
        ))?);
        // The source resolves its handles in `attach_metrics`, against the
        // recorder the build installed. The call precedes `configure_feed` and
        // `open`. A gauge it claims on a live series refuses the start.
        crate::metrics::refusing_shadows(|| {
            self.source.attach_metrics(
                SourceMetricsCtx::new(Meter::for_component(
                    &source_ct,
                    MetricRole::Source,
                    pipeline_name.clone(),
                    "source",
                ))
                .with_stage_metrics(Arc::clone(&controller_source_metrics))
                .with_partition_detail(self.config.metrics.per_partition_detail),
            );
        })?;

        // The feed's handles, and those its backend resolves from its `Meter`,
        // bind to the recorder the build installed.
        let kept_feed = match resolved_feed {
            Some((section, feed, origin)) => {
                let metrics = FeedMetrics::try_new(&ComponentLabels::new(
                    pipeline_name.clone(),
                    "feed",
                    feed.component_type().to_owned(),
                ))?;
                let feed = Arc::new(MeteredFeed::new(feed, metrics, Arc::clone(&self.clock)));
                crate::metrics::refusing_shadows(|| {
                    feed.attach_metrics(
                        FeedMetricsCtx::new(Meter::for_component(
                            feed.component_type(),
                            MetricRole::Feed,
                            pipeline_name.clone(),
                            "feed",
                        ))
                        .with_partition_detail(self.config.metrics.per_partition_detail),
                    );
                })?;
                self.source
                    .configure_feed(section, Arc::clone(&feed) as Arc<dyn Feed>, origin)?;
                Some(feed)
            }
            None => None,
        };

        // Each chain meets the source's framing before `run` starts any task
        // or driver of its own.
        let source_framing = self.source.framing_contract();
        let mut chains = Vec::with_capacity(threads);
        for i in 0..threads {
            let chain = (self.chains)(i);
            chain.check_source_framing(source_framing)?;
            chains.push(chain);
        }

        self.feed = None;
        Ok(Prepared {
            feed: kept_feed,
            chains,
            source_ct,
            pipeline_metrics,
            checkpoint_metrics,
            budget_metrics,
            io_busy_metrics,
            source_metrics: controller_source_metrics,
        })
    }

    /// Run the pipeline to completion (blocking). Returns when the
    /// pipeline drained after a shutdown trigger/signal or failed. Once the
    /// drain has ended, the source and the feed close and the I/O runtime
    /// shuts down, waiting at most 2s for its tasks.
    ///
    /// `run` waits for that teardown for 3s from the drain deadline, or from
    /// the teardown's start when that is later, as after a final commit past
    /// the deadline or a controller panic. A teardown still running then is
    /// logged at `WARN` and left to finish on a thread of its own, holding the
    /// source, the feed and the I/O runtime, and `run` returns.
    ///
    /// `run` waits for each pipeline thread until 500ms past the deadline it
    /// gave them to stop. A thread still running then is logged at `ERROR` and
    /// left running, holding its lanes, its chain and the pipeline's
    /// shard-queue metrics, and a run that had completed returns
    /// [`ExitState::Failed`]. Building another pipeline with the same name in
    /// the process fails until that thread ends. The pipeline threads and the
    /// controller thread log to the `tracing` subscriber that is the default on
    /// the thread that calls `run`.
    ///
    /// `run` waits for a source call that does not return until 20s past the
    /// drain deadline, or past the last step the controller reported when that
    /// is later. It then logs the source at `ERROR`, closes the feed, waiting
    /// at most 1s for it, and returns [`ExitState::Failed`]. The controller
    /// thread runs on, holding the source, the feed and the I/O runtime, and a
    /// final commit it is in can still land. A run that is not draining and was
    /// not asked to stop waits with no limit.
    ///
    /// When the start is refused, `run` closes the source and the feed and shuts
    /// the I/O runtime down before it returns the error. It waits for that at
    /// most 3s. A close still running then is logged at `WARN` and left to
    /// finish in the background.
    ///
    /// Each of these closes needs a thread of its own. If the system refuses
    /// it, `run` logs that at `WARN` and closes them itself, with no limit.
    /// After `run` gave up on a source call it does not wait for that call: the
    /// feed has had its close, and neither it nor the I/O runtime drops.
    ///
    /// The first call in a process logs the SIMD features the build compiles
    /// in and the ones the CPU reports, at `INFO` under `cpu features`.
    ///
    /// # Errors
    ///
    /// [`StartError::Config`] before the source opens for a zero
    /// [`RuntimeOptions::max_records`], a feed that does not match the
    /// config's `feed:` section, a configuration the source or the feed
    /// refuses, or a chain whose deserializer refuses the source's
    /// [`framing_contract`](crate::source::Source::framing_contract).
    /// A value [`Pipeline::from_config`](super::Pipeline::from_config)
    /// refuses never reaches `run`. Each other
    /// [`StartError`] variant for the startup step it names.
    pub fn run(mut self) -> Result<ExitReport, StartError> {
        cpu::log_once();
        let threads = self.thread_count();
        let Prepared {
            feed: kept_feed,
            chains,
            source_ct,
            pipeline_metrics,
            checkpoint_metrics,
            budget_metrics,
            io_busy_metrics,
            source_metrics: controller_source_metrics,
        } = match self.prepare(threads) {
            Ok(prepared) => prepared,
            Err(e) => {
                let feed = self.feed.map(|(feed, _)| feed);
                drop((self.assembled, self.chains, self.sink));
                close_unstarted(self.source, feed, self.io, &*self.stop_clock);
                return Err(e);
            }
        };
        let pipeline_name = self.config.pipeline.name.clone();
        #[cfg(test)]
        let refused_spawn = self.refused_spawn;
        #[cfg(not(test))]
        let refused_spawn: Option<Spawn> = None;
        let state_gauge = Arc::new(StateGauge::new(pipeline_metrics));

        self.assembled.health.arm(
            threads,
            HealthThresholds::default(),
            Arc::clone(&self.clock),
        );
        let health = Arc::clone(&self.assembled.health);

        // I/O runtime: sink workers (spawned by the builder's SinkPool onto
        // this runtime via its own handle), admin server, upkeep, signals,
        // the feed's tasks. It shuts down after the source and the feed drop,
        // on the teardown thread.
        let io = self.io;

        // The controller thread starts *after* the driver threads (below) so
        // a failure to start it can stop the already-running drivers instead
        // of leaking them.

        // The io tasks' handles live until the teardown and drop just before it
        // starts, since dropping one aborts its task.
        let signal_task = self.options.handle_signals.then(|| {
            let stop = Arc::clone(&self.stop);
            task::spawn_on(
                "shutdown-signal",
                async move {
                    wait_for_signal().await;
                    tracing::info!("shutdown signal received; draining");
                    stop.trigger();
                },
                io.handle(),
            )
        });

        // Sink readiness: each shard reads its breakers while it writes and
        // its probe while idle, driving the sinks-connected half of `/readyz`.
        // The checks run with the probe and refuse a sink that answers
        // `Fatal`. A pipeline with no probe starts connected.
        let readiness = std::mem::take(&mut self.sink.readiness);
        let checks: Vec<SinkCheckRun> = std::mem::take(&mut self.sink.checks)
            .into_iter()
            .map(|check| SinkCheckRun::new(check, &health, &self.sink.failures))
            .collect();
        if readiness.sinks.iter().all(|sink| sink.probe.is_none()) {
            health.set_sinks_connected(true);
        }
        let probe_task = (!readiness.sinks.is_empty() || !checks.is_empty())
            .then(|| watch_sinks(readiness, checks, Arc::clone(&health), io.handle()));

        // Wiring.
        let (events_tx, events_rx) = crossbeam_channel::unbounded::<DriverEvent>();
        let (to_main_tx, to_main_rx) = crossbeam_channel::unbounded::<ControllerSignal>();
        let (sink_drained_tx, sink_drained_rx) = crossbeam_channel::unbounded::<()>();
        let mut checkpointer = Checkpointer::new();
        checkpointer.set_clock(Arc::clone(&self.clock));

        let bp_params = backpressure_params(&self.config.backpressure);

        // Compact pinning: thread i on core i, low cores first, leaving the
        // remaining cores for the I/O runtime and librdkafka's threads.
        // Note for Kubernetes: exclusive cores require the kubelet static
        // CPU manager with Guaranteed QoS and integer CPU requests;
        // otherwise pinning only sets affinity within the shared cpuset.
        let core_ids: Vec<Option<core_affinity::CoreId>> =
            if self.config.pipeline.pinning == PinningMode::Compact {
                let mut ids = core_affinity::get_core_ids().unwrap_or_default();
                ids.sort_by_key(|c| c.id);
                if ids.len() < threads {
                    tracing::warn!(
                        cores = ids.len(),
                        threads,
                        "fewer cores than pipeline threads; surplus threads run unpinned"
                    );
                }
                (0..threads).map(|i| ids.get(i).copied()).collect()
            } else {
                vec![None; threads]
            };

        // Short grace for cleanup-time driver stops (startup errors, a
        // controller panic): the same budget the drain barrier uses.
        let drain_timeout = self.config.checkpoint.drain_timeout;

        let mut control_txs = Vec::with_capacity(threads);
        let mut driver_handles = Vec::with_capacity(threads);
        for (i, chain) in chains.into_iter().enumerate() {
            let (control_tx, control_rx) = crossbeam_channel::unbounded::<ThreadControl<S::Lane>>();
            control_txs.push(control_tx);
            let ctx = DriverContext {
                params: DriverParams::new(
                    i,
                    &self.options,
                    &self.config.backpressure,
                    &self.config.checkpoint,
                ),
                control: control_rx,
                events: events_tx.clone(),
                chain,
                bp: WatermarkController::new_with_clock(
                    bp_params,
                    SyncClock::new(Arc::clone(&self.clock)),
                ),
                budget: Arc::clone(&self.budget),
                queues: self.sink.queues.clone(),
                health: Arc::clone(&health),
                // Each driver's backpressure series is its own (`driver-{i}`),
                // so every thread owns what it publishes.
                bp_metrics: BackpressureMetrics::new(&ComponentLabels::new(
                    pipeline_name.clone(),
                    format!("driver-{i}"),
                    "driver",
                )),
                // A shadow. Every thread counts the records and polls it
                // performed (those sum), but the source *gauges* (lag and
                // active lanes) belong to the controller's instance below,
                // which is the only one that sees the assignment and the
                // only one the source itself is handed. A claiming
                // constructor here would take the series hostage from it.
                source_metrics: SourceMetrics::shadow(&ComponentLabels::new(
                    pipeline_name.clone(),
                    "source",
                    source_ct.clone(),
                )),
                shutdown: Arc::clone(&self.shutdown),
                clock: Arc::clone(&self.clock) as _,
                stop_clock: Arc::clone(&self.stop_clock),
            };
            let core = core_ids.get(i).copied().flatten();
            let spawned = if refused_spawn == Some(Spawn::Pipeline(i)) {
                Err(std::io::Error::other("spawn refused"))
            } else {
                task::spawn_named_thread(format!("spate-pipeline-{i}"), move || {
                    if let Some(core) = core
                        && !core_affinity::set_for_current(core)
                    {
                        tracing::warn!(core = core.id, "failed to pin pipeline thread");
                    }
                    run_driver(ctx)
                })
            };
            match spawned {
                Ok(handle) => driver_handles.push(handle),
                Err(e) => {
                    // Stop the drivers already spawned before bailing out.
                    stop_drivers(
                        &self.shutdown,
                        &control_txs,
                        driver_handles,
                        drain_timeout,
                        &*self.stop_clock,
                        &health,
                    );
                    drop((signal_task, probe_task, self.assembled));
                    drop((self.chains, self.sink));
                    close_unstarted(self.source, kept_feed, io, &*self.stop_clock);
                    return Err(StartError::Io(e));
                }
            }
        }

        // Factories capture ShardQueues clones (their terminals need them),
        // and the sink only drains once every queue clone is gone. Holding
        // the factory through the drain would deadlock shutdown.
        drop(self.chains);

        // A cloned set of driver control senders kept by main, so it can stop
        // the drivers itself if a later startup step fails or the controller
        // thread dies (the originals are moved into the controller below).
        let control_txs_for_stop = control_txs.clone();

        let Assembled {
            admin,
            upkeep: upkeep_task,
            ..
        } = self.assembled;

        // Read when `run` gives up on the controller, the only other reader.
        let unread_events = events_rx.clone();
        let controller_ctx = ControllerContext {
            source: self.source,
            checkpointer,
            control_txs,
            events_rx,
            to_main: to_main_tx,
            sink_drained_rx,
            stop: Arc::clone(&self.stop),
            shutdown: Arc::clone(&self.shutdown),
            stop_clock: Arc::clone(&self.stop_clock),
            clock: Arc::clone(&self.clock) as _,
            close_share: if kept_feed.as_ref().is_some_and(|f| f.hands_back()) {
                CLOSE_SHARE
            } else {
                Duration::ZERO
            },
            health: Arc::clone(&health),
            commit_interval: self.config.checkpoint.interval,
            chase_window: self.chase_window.unwrap_or(self.config.checkpoint.interval),
            drain_timeout: self.config.checkpoint.drain_timeout,
            event_poll_timeout: self.options.event_poll_timeout,
            stalled_fail_after: self.config.checkpoint.stalled_fail_after,
            sink_failures: self.sink.failures.clone(),
            checkpoint_metrics,
            budget: Arc::clone(&self.budget),
            budget_metrics,
            source_metrics: controller_source_metrics,
            state_gauge: Arc::clone(&state_gauge),
        };
        let spawned = if refused_spawn == Some(Spawn::Controller) {
            Err((std::io::Error::other("spawn refused"), controller_ctx))
        } else {
            task::spawn_thread_with("spate-controller", controller_ctx, run_controller)
        };
        // The teardown joins this after the driver threads. `run` waits for its
        // reports until `CONTROLLER_GRACE` past the drain deadline.
        let controller_handle = match spawned {
            Ok(handle) => handle,
            Err((e, ctx)) => {
                stop_drivers(
                    &self.shutdown,
                    &control_txs_for_stop,
                    driver_handles,
                    drain_timeout,
                    &*self.stop_clock,
                    &health,
                );
                drop((signal_task, probe_task, admin, upkeep_task, self.sink));
                close_unstarted(ctx.source, kept_feed, io, &*self.stop_clock);
                return Err(StartError::Io(e));
            }
        };

        // Main: wait for the controller's choreography.
        let mut sink_drain = None;
        let mut driver_failure: Option<FatalError> = None;
        let sink_runtime = self.sink;
        let mut drain_fn = Some(sink_runtime.drain);
        drop(sink_runtime.queues);
        let sink_failures = sink_runtime.failures;

        // Sampled here, off the I/O runtime, so the reading is neither
        // delayed by a saturated worker nor counted as its busy time. The
        // drain's `block_on` pauses it.
        let io_runtime_metrics = io.handle().metrics();
        let mut io_busy = IoBusySampler::new(
            self.io_busy_interval,
            self.io_busy_window,
            // Real time, since the busy time it is divided into is real.
            SystemClock.now(),
            metrics::io_busy_reading(&io_runtime_metrics).0,
        );
        let mut dead_letters = self
            .options
            .dead_letter_read_interval
            .map(|interval| DeadLetterSampler::new(interval, self.clock.now()));

        let mut progress = DrainProgress::default();
        let mut gave_up = false;
        let (
            mut state,
            final_watermarks,
            final_commit_error,
            unacknowledged_batches,
            hand_back_error,
            close_by,
        ) = loop {
            let (busy, workers) = metrics::io_busy_reading(&io_runtime_metrics);
            sample_io_busy(
                &mut io_busy,
                &io_busy_metrics,
                SystemClock.now(),
                busy,
                workers,
                &pipeline_name,
            );
            if let (Some(feed), Some(sampler)) = (&kept_feed, &mut dead_letters) {
                sampler.sample(feed, self.clock.now());
            }
            match to_main_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(ControllerSignal::Draining { deadline, failure }) => {
                    progress.failure = failure;
                    progress.heard(deadline, self.stop_clock.now());
                }
                Ok(ControllerSignal::LanesDrained { sink_deadline }) => {
                    // A thread still running holds its shard queues open; the
                    // sink drain below then has no budget left and abandons
                    // what the workers hold, as at any drain deadline.
                    let failure = join_drivers(
                        std::mem::take(&mut driver_handles),
                        driver_join_deadline(sink_deadline),
                        &*self.stop_clock,
                        &health,
                    );
                    driver_failure = driver_failure.or(failure);
                    if let Some(drain) = drain_fn.take() {
                        let budget = sink_deadline.saturating_duration_since(self.stop_clock.now());
                        sink_drain = Some(io.block_on(drain(budget)));
                    }
                    let _ = sink_drained_tx.send(());
                    // Read after the sink drain, which can end past its
                    // deadline while the controller waits for it.
                    progress.lanes_drained = true;
                    progress.heard(sink_deadline, self.stop_clock.now());
                }
                Ok(ControllerSignal::Committing(report)) => {
                    progress.heard(report.close_by, self.stop_clock.now());
                    progress.before_commit = Some(report);
                }
                Ok(ControllerSignal::Finished(report)) => {
                    break (
                        report.state,
                        report.final_watermarks,
                        report.final_commit_error,
                        Some(report.unacknowledged_batches),
                        report.hand_back_error,
                        Some(report.close_by),
                    );
                }
                Err(crossbeam_channel::RecvTimeoutError::Timeout)
                    if !controller_handle.is_finished() =>
                {
                    let stop_by = self
                        .stop
                        .triggered_at()
                        .map(|at| StopTimes::new(at, drain_timeout).deadline);
                    // Neither a stop nor a drain bounds a healthy run, and it
                    // reads no clock here.
                    let Some(by) = progress.give_up_at(stop_by) else {
                        continue;
                    };
                    if self.stop_clock.now() < by {
                        continue;
                    }
                    gave_up = true;
                    tracing::error!(
                        source = %source_ct,
                        step = progress.step(),
                        grace = ?CONTROLLER_GRACE,
                        "the source had not returned from a call by the end of the grace after \
                         the drain deadline; run returns while the controller thread runs on, \
                         holding the source, the feed and the io runtime"
                    );
                    if !progress.lanes_drained {
                        stop_drivers(
                            &self.shutdown,
                            &control_txs_for_stop,
                            std::mem::take(&mut driver_handles),
                            Duration::ZERO,
                            &*self.stop_clock,
                            &health,
                        );
                        if let Some(drain) = drain_fn.take() {
                            sink_drain = Some(io.block_on(drain(Duration::ZERO)));
                        }
                    }
                    let Some(report) = progress.before_commit else {
                        // The held controller has not read the last two. The
                        // threads' are taken in any case, so each is logged.
                        let failure = progress
                            .failure
                            .or(take_driver_fatals(&unread_events))
                            .or_else(|| sink_failures.fatal());
                        let held = held_by_source("a source call");
                        break (
                            ExitState::Failed(failure.unwrap_or(held)),
                            Vec::new(),
                            None,
                            None,
                            None,
                            None,
                        );
                    };
                    let held = held_by_source("the source's final commit");
                    break (
                        match report.state {
                            // The threads were joined before the commit began.
                            ExitState::Completed => {
                                ExitState::Failed(driver_failure.take().unwrap_or(held.clone()))
                            }
                            failed @ ExitState::Failed(_) => failed,
                        },
                        report.final_watermarks,
                        Some(SourceError::from_class(ErrorClass::Retryable, held.reason)),
                        Some(report.unacknowledged_batches),
                        report.hand_back_error,
                        Some(report.close_by),
                    );
                }
                Err(_) => {
                    // The controller thread ended without a Finished report
                    // (a timeout with a finished handle, or the signal
                    // channel disconnected), so it panicked. It never told
                    // the drivers to stop and never set the shutdown flag, so
                    // an untimed join here would wedge forever. Stop them
                    // ourselves, drain the sink, and fail the run.
                    stop_drivers(
                        &self.shutdown,
                        &control_txs_for_stop,
                        std::mem::take(&mut driver_handles),
                        drain_timeout,
                        &*self.stop_clock,
                        &health,
                    );
                    if let Some(drain) = drain_fn.take() {
                        sink_drain = Some(io.block_on(drain(drain_timeout)));
                    }
                    break (
                        ExitState::Failed(FatalError {
                            component: "controller".into(),
                            reason: "controller thread panicked".into(),
                        }),
                        Vec::new(),
                        None,
                        None,
                        None,
                        None,
                    );
                }
            }
        };
        // Every arm above takes the handles, so this joins none. It keeps a
        // handle that is left from joining with no bound when it drops.
        let failure = join_drivers(
            driver_handles,
            driver_join_deadline(self.stop_clock.now()),
            &*self.stop_clock,
            &health,
        );
        driver_failure = driver_failure.or(failure);
        // A driver that panicked as it stopped, or that did not stop, is a bug
        // worth failing the run over, even if the drain otherwise completed.
        if let (ExitState::Completed, Some(report)) = (&state, driver_failure) {
            state = ExitState::Failed(report);
        }
        if let ExitState::Failed(_) = state {
            state_gauge.set(PipelineState::Failed);
        }

        // After the final commit, or after `run` gave up on the controller,
        // which then keeps the feed from dropping. This handle keeps the feed
        // alive for its close, whether or not the source has dropped its own.
        let close_within = if gave_up {
            Some(CLOSE_SHARE)
        } else {
            close_by.map(|by| by.saturating_duration_since(self.stop_clock.now()))
        };
        if let (Some(feed), Some(within)) = (&kept_feed, close_within) {
            close_feed(
                &io,
                feed.as_ref(),
                within,
                SyncClock::new(Arc::clone(&self.stop_clock)),
            );
        }
        if let Some(admin) = &admin {
            let _ = admin.stop.send(true);
        }
        // Each drop aborts its task and returns at once, so the tasks stop even
        // when the teardown below outlives `run`.
        drop((signal_task, probe_task, admin, upkeep_task));
        let now = self.stop_clock.now();
        let give_up_at = deadline_after(close_by.map_or(now, |by| by.max(now)), CLOSE_GRACE);
        let feed_backend = kept_feed
            .as_ref()
            .map(|feed| feed.component_type().to_owned());
        let teardown = move || {
            tear_down(
                || {
                    let _ = controller_handle.join();
                },
                kept_feed,
                io,
            );
        };
        if gave_up {
            let spawned = if refused_spawn == Some(Spawn::Teardown) {
                Err((std::io::Error::other("spawn refused"), teardown))
            } else {
                task::spawn_thread_with("spate-close", teardown, |teardown| teardown())
            };
            match spawned {
                Ok(thread) => thread.detach(),
                Err((e, teardown)) => {
                    tracing::warn!(
                        error = %e,
                        "could not start the teardown thread; the feed and the io runtime never drop"
                    );
                    // Running or dropping it here waits for the held controller.
                    std::mem::forget(teardown);
                }
            }
        } else if !tear_down_by(teardown, give_up_at, &*self.stop_clock) {
            warn_close_left_running(&source_ct, feed_backend.as_deref());
        }

        Ok(ExitReport {
            state,
            sink_drain,
            final_watermarks,
            final_commit_error,
            unacknowledged_batches,
            hand_back_error,
        })
    }
}

/// The pipeline thread count for `cores` when `pipeline.threads` is unset:
/// `cores` minus one core for every two I/O workers (rounded up) and one for
/// the controller, at least 1.
///
/// Row encoding runs on the pipeline threads, and so does compression when the
/// sink supplies a [`FrameCodec`](crate::sink::FrameCodec). The I/O workers
/// carry the socket writes and shard bookkeeping. While `cores` is at least
/// `ceil(io_threads / 2) + 2`, the runnable threads exceed the cores by
/// `floor(io_threads / 2)` when every thread is busy, and the I/O workers
/// share cores with pipeline threads. While `cores` is at least
/// `ceil(io_threads / 2) + 2`, compact pinning leaves the
/// `ceil(io_threads / 2) + 1` highest cores unpinned for the I/O runtime, the
/// controller and the source's own threads.
pub(super) fn default_thread_count(cores: usize, io_threads: usize) -> usize {
    cores.saturating_sub(io_threads.div_ceil(2) + 1).max(1)
}

/// Publish an I/O busy sample when one is due, and warn on the sample that
/// completes a saturated window.
///
/// `busy_total` is the I/O runtime's cumulative busy time over its
/// `io_workers` async workers.
pub(super) fn sample_io_busy(
    sampler: &mut IoBusySampler,
    gauge: &IoRuntimeMetrics,
    now: Instant,
    busy_total: Duration,
    io_workers: usize,
    pipeline: &str,
) {
    let Some(sample) = sampler.observe(now, busy_total, io_workers) else {
        return;
    };
    gauge.set_busy_ratio(sample.ratio);
    if sample.sustained {
        tracing::warn!(
            pipeline,
            io_workers,
            ratio = sample.ratio,
            "the I/O runtime's workers have been saturated for five minutes; if the \
             sink queues are filling, raise `pipeline.io_threads`"
        );
    }
}

/// What `run` has heard from the controller about the drain.
#[derive(Default)]
struct DrainProgress {
    /// The later of the last report's deadline and the instant it was handled.
    from: Option<Instant>,
    /// What failed the run before the drain began.
    failure: Option<FatalError>,
    /// Whether `run` has joined the pipeline threads and drained the sink.
    lanes_drained: bool,
    /// The run as it stood when the final commit started.
    before_commit: Option<ControllerReport>,
}

impl DrainProgress {
    /// Record a report that carries `deadline` and was handled at `now`.
    fn heard(&mut self, deadline: Instant, now: Instant) {
        self.from = Some(deadline.max(now));
    }

    /// When `run` gives up on the controller: [`CONTROLLER_GRACE`] after the
    /// last report counts from, or after `stop_by`, a stop's drain deadline,
    /// when there is no report yet. `None` when nothing asked the run to end.
    fn give_up_at(&self, stop_by: Option<Instant>) -> Option<Instant> {
        self.from
            .or(stop_by)
            .map(|from| deadline_after(from, CONTROLLER_GRACE))
    }

    /// Where the controller is held, for the log.
    fn step(&self) -> &'static str {
        if self.before_commit.is_some() {
            "final commit"
        } else {
            "before the drain"
        }
    }
}

/// The failure of a run that gave up on `call`.
fn held_by_source(call: &str) -> FatalError {
    FatalError {
        component: "source".into(),
        reason: format!(
            "{call} did not return within {CONTROLLER_GRACE:?} after the drain deadline"
        ),
    }
}

/// The setter a feed of `origin` was passed to, for startup errors.
fn passed_to(origin: FeedOrigin) -> &'static str {
    match origin {
        FeedOrigin::Seeded => "Pipeline::with_seeded_feed",
        FeedOrigin::Section | FeedOrigin::Given => "Pipeline::with_feed",
    }
}

/// Drop the source through `end_source`, then drop `feed`, then stop `io`.
///
/// `end_source` returns once the source has dropped. It joins the controller
/// that owns the source, or drops a source that no controller took. The
/// source's `Drop` and the feed's may still need `io` (the S3 source aborts its
/// lister there).
pub(super) fn tear_down<F: Feed + ?Sized>(
    end_source: impl FnOnce(),
    feed: Option<Arc<F>>,
    io: tokio::runtime::Runtime,
) {
    end_source();
    drop(feed);
    io.shutdown_timeout(Duration::from_secs(2));
}

/// Run `teardown` on a thread of its own and wait for it until `clock` reads
/// `by`. Returns whether it ended in time; one that did not runs on with no
/// owner. A teardown the system refuses a thread for runs here instead.
fn tear_down_by<F: FnOnce() + Send + 'static>(teardown: F, by: Instant, clock: &dyn Clock) -> bool {
    match task::spawn_thread_with("spate-close", teardown, |teardown| teardown()) {
        Ok(thread) => thread.join_by(by, clock).is_some(),
        Err((e, teardown)) => {
            tracing::warn!(error = %e, "could not start the teardown thread; tearing down here");
            teardown();
            true
        }
    }
}

/// Drop `source`, then `feed`, then stop `io`, for a pipeline that never
/// started, and wait for it at most [`CLOSE_GRACE`] on `clock`.
pub(super) fn close_unstarted<S: Source + 'static, F: Feed + ?Sized + 'static>(
    source: S,
    feed: Option<Arc<F>>,
    io: tokio::runtime::Runtime,
    clock: &dyn Clock,
) {
    let source_ct = source.component_type().to_owned();
    let backend = feed.as_ref().map(|feed| feed.component_type().to_owned());
    let by = deadline_after(clock.now(), CLOSE_GRACE);
    let teardown = move || tear_down(move || drop(source), feed, io);
    if !tear_down_by(teardown, by, clock) {
        warn_close_left_running(&source_ct, backend.as_deref());
    }
}

/// Log that the caller gets its result while the source or the feed still
/// closes.
fn warn_close_left_running(source: &str, feed: Option<&str>) {
    tracing::warn!(
        source = %source,
        feed,
        grace = ?CLOSE_GRACE,
        "the source or the feed had not closed by the end of its grace; \
         they close in the background with the io runtime, and a group either \
         belonged to may wait out its session timeout"
    );
}

/// Close `feed` and wait for it at most `within` on `clock`. A close that
/// fails or does not settle in time leaves the units the feed held to its
/// redelivery.
fn close_feed(io: &tokio::runtime::Runtime, feed: &dyn Feed, within: Duration, clock: SyncClock) {
    let Some(confirmation) = feed.close(within) else {
        return;
    };
    let bound = ThreadBound::new("spate-feed-close-bound", within).with_clock(clock);
    match io.block_on(bound.run(confirmation)) {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(
            feed = feed.component_type(),
            error = %crate::error::chain(&e),
            "the feed did not close cleanly; the units it still held return through redelivery"
        ),
        Err(BoundError::Elapsed) => tracing::warn!(
            feed = feed.component_type(),
            ?within,
            "the feed did not close in the time it had; the units it still held return through \
             redelivery"
        ),
        Err(e) => tracing::warn!(
            feed = feed.component_type(),
            error = %crate::error::chain(&e),
            "could not wait for the feed to close; the units it still held return through redelivery"
        ),
    }
}

/// Set the shutdown flag, tell every driver thread to stop within a bounded
/// drain barrier, and join them. Shared by every path on which the
/// controller does not stop them: a startup error, a controller panic and a
/// controller held in a source call. Each then leaves no pipeline thread running
/// unless it ignores its `Shutdown` (`run` is a library API).
///
/// A driver observes the shutdown flag (abandoning any blocked batch) and the
/// `Shutdown` control message (flushing within `grace`), then exits and drops
/// its chain, closing the shard queues so the sink can drain afterwards. One
/// still running [`DRIVER_JOIN_GRACE`] past that deadline is logged and left
/// running. Every caller fails the run, so the report is not returned.
fn stop_drivers<L>(
    shutdown: &AtomicBool,
    control_txs: &[crossbeam_channel::Sender<ThreadControl<L>>],
    driver_handles: Vec<task::ThreadHandle<DriverExit>>,
    grace: Duration,
    stop_clock: &dyn Clock,
    health: &HealthState,
) {
    shutdown.store(true, Ordering::Relaxed);
    let deadline = stop_clock.now() + grace;
    let barrier = DrainBarrier::new(control_txs.len());
    for tx in control_txs {
        let _ = tx.send(ThreadControl::Shutdown {
            barrier: barrier.clone(),
            deadline,
        });
    }
    let _ = join_drivers(
        driver_handles,
        driver_join_deadline(deadline),
        stop_clock,
        health,
    );
}

/// When `run` stops waiting for pipeline threads whose own deadline is
/// `deadline`.
fn driver_join_deadline(deadline: Instant) -> Instant {
    deadline_after(deadline, DRIVER_JOIN_GRACE)
}

/// Join each pipeline thread in `handles`, indexed by its position, until
/// `clock` reads `by`, and return the first failure. A thread that ended in
/// a panic is one. So is a thread still running at `by`, which is logged with
/// how long ago it last beat and left running: a recent beat means it loops
/// without taking its `Shutdown`, an old one that it is held in a call.
pub(super) fn join_drivers(
    handles: Vec<task::ThreadHandle<DriverExit>>,
    by: Instant,
    clock: &dyn Clock,
    health: &HealthState,
) -> Option<FatalError> {
    let mut failure = None;
    for (thread, handle) in handles.into_iter().enumerate() {
        let reason = match handle.join_by(by, clock) {
            Some(Ok(_)) => continue,
            Some(Err(_)) => "pipeline thread panicked as it stopped".to_owned(),
            None => {
                tracing::error!(
                    thread,
                    heartbeat_age = health.heartbeat_age(thread).map(tracing::field::debug),
                    grace = ?DRIVER_JOIN_GRACE,
                    "pipeline thread had not stopped within the grace after its deadline; \
                     run returns while it runs on, holding its lanes and shard queues"
                );
                format!(
                    "pipeline thread did not stop within {DRIVER_JOIN_GRACE:?} after its deadline"
                )
            }
        };
        failure.get_or_insert(FatalError {
            component: format!("driver-{thread}"),
            reason,
        });
    }
    failure
}

/// Install the exporter, degrading gracefully when a foreign recorder
/// already owns the process. The pipeline keeps running against the
/// existing recorder with a detached (empty-rendering) handle for the
/// admin server. Shared by the runtime and the pipeline builder.
pub(crate) fn install_or_reuse(settings: &MetricsSettings) -> Result<MetricsHandle, MetricsError> {
    match metrics::install(settings) {
        Ok(h) => Ok(h),
        Err(MetricsError::AlreadyInstalled) => {
            tracing::warn!(
                "a metrics recorder is already installed; continuing \
                 with the existing one and a detached render handle"
            );
            metrics::install(&MetricsSettings {
                exporter: Exporter::None,
                ..settings.clone()
            })
        }
        Err(e) => Err(e),
    }
}

/// How often the metrics upkeep drains histograms and refreshes the process
/// metrics.
const UPKEEP_INTERVAL: Duration = Duration::from_secs(5);

/// An admin server serving on the I/O runtime.
pub(crate) struct RunningAdmin {
    pub(crate) addr: SocketAddr,
    stop: watch::Sender<bool>,
    // Held for its drop, which aborts the server.
    _task: task::TaskHandle<()>,
}

/// What the builder starts before `run`: the health state the probes read,
/// the admin server and the metrics upkeep. Dropping it stops both tasks.
pub(crate) struct Assembled {
    pub(crate) health: Arc<HealthState>,
    pub(crate) admin: Option<RunningAdmin>,
    pub(crate) upkeep: task::TaskHandle<()>,
}

/// Bind `listen` and serve the probes on `io`, with `/metrics` when `metrics`
/// renders an exposition. `None` for no address.
pub(crate) fn start_admin(
    io: &tokio::runtime::Runtime,
    listen: Option<SocketAddr>,
    metrics: &MetricsHandle,
    health: &Arc<HealthState>,
) -> Result<Option<RunningAdmin>, (SocketAddr, std::io::Error)> {
    let Some(addr) = listen else {
        if metrics.exports() {
            tracing::warn!(
                "an exporter is installed but `admin.listen` is `none`, so \
                 nothing serves /metrics; render the exposition through \
                 Pipeline::metrics(), or set `metrics.exporter: none`"
            );
        }
        return Ok(None);
    };
    let render = metrics.exports().then(|| metrics.render_fn());
    let server = io
        .block_on(AdminServer::bind(addr, render, Arc::clone(health)))
        .map_err(|source| (addr, source))?;
    let (stop, stop_rx) = watch::channel(false);
    tracing::info!(addr = %server.local_addr(), "admin server listening");
    Ok(Some(RunningAdmin {
        addr: server.local_addr(),
        stop,
        _task: task::spawn_on("admin-server", server.run(stop_rx), io.handle()),
    }))
}

/// Start the metrics upkeep on `io`.
pub(crate) fn start_upkeep(
    io: &tokio::runtime::Runtime,
    metrics: &MetricsHandle,
) -> task::TaskHandle<()> {
    let _guard = io.enter();
    metrics.spawn_upkeep(UPKEEP_INTERVAL)
}

/// The [`MetricsSettings`] a pipeline configuration maps to.
#[must_use]
pub(crate) fn metrics_settings(config: &PipelineConfig) -> MetricsSettings {
    MetricsSettings {
        exporter: match config.metrics.exporter {
            MetricsExporter::Prometheus => Exporter::Prometheus,
            MetricsExporter::None => Exporter::None,
        },
        per_partition_detail: config.metrics.per_partition_detail,
        e2e_basis: match config.metrics.e2e_basis {
            crate::config::E2eBasis::Ingest => E2eBasis::Ingest,
            crate::config::E2eBasis::Event => E2eBasis::Event,
        },
    }
}

/// One sink's check as the probe task runs it.
pub(crate) struct SinkCheckRun {
    sink: String,
    check: SinkCheckFn,
    /// The `/readyz` condition this check keeps: ready until it refuses the
    /// sink.
    refused: ReadinessInput,
    metrics: SinkCheckMetrics,
    failures: SinkFailures,
    /// The sink's refusal, set by a `Fatal` answer.
    refusal: SinkRefusal,
    /// The last round failed without a `Fatal` answer.
    failing: bool,
}

impl SinkCheckRun {
    /// `check`, with its `/readyz` condition registered on `health`, ready
    /// until the check refuses the sink.
    pub(crate) fn new(check: SinkCheck, health: &HealthState, failures: &SinkFailures) -> Self {
        let refused =
            health.readiness_input(&format!("sink `{}` refused by its check", check.sink));
        refused.set(true);
        SinkCheckRun {
            refused,
            metrics: check.metrics,
            refusal: failures.refusal(&check.sink),
            failures: failures.clone(),
            sink: check.sink,
            check: check.check,
            failing: false,
        }
    }

    /// Run the check once, unless it has refused the sink. True when it
    /// failed without a `Fatal` answer, so a sooner round may see it pass.
    async fn round(&mut self) -> bool {
        if self.refusal.get().is_some() {
            return false;
        }
        // Its own task, so a panic fails this check alone and not the probe
        // task every sink's readiness rides on.
        // Dropping the handle on a timeout aborts the check.
        let checking = task::spawn("sink-check", (self.check)());
        let outcome = match tokio::time::timeout(CHECK_TIMEOUT, checking).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => Err(SinkError::retryable(format!(
                "the check did not finish: {e}"
            ))),
            Err(_) => Err(SinkError::retryable(format!(
                "the check did not answer within {}s",
                CHECK_TIMEOUT.as_secs()
            ))),
        };
        match outcome {
            Ok(()) => {
                if self.failing {
                    tracing::info!(sink = %self.sink, "sink check passes again");
                }
                self.failing = false;
                self.metrics.set_failing(false);
                false
            }
            Err(e) if e.class() == ErrorClass::Fatal => {
                let reason = crate::error::chain(&e);
                tracing::error!(
                    sink = %self.sink,
                    reason = %reason,
                    "sink check found that the sink needs a restart; the sink starts no further \
                     write and the run fails"
                );
                // The gauge keeps the last round's answer: the condition, this
                // ERROR and the run's failure carry the refusal.
                self.refused.set(false);
                self.failures.refuse(&self.sink, &reason);
                false
            }
            Err(e) => {
                if !self.failing {
                    tracing::warn!(
                        sink = %self.sink,
                        error = %crate::error::chain(&e),
                        "sink check could not tell whether the sink needs a restart"
                    );
                }
                self.failing = true;
                self.metrics.set_failing(true);
                true
            }
        }
    }
}

/// The tasks that keep the sinks-connected half of `/readyz` current.
/// Dropping it aborts both.
pub(crate) struct SinkWatch {
    // Each held for its drop, which aborts the task.
    _probe: task::TaskHandle<()>,
    _readiness: task::TaskHandle<()>,
}

#[cfg(test)]
impl SinkWatch {
    /// The probe task and the readiness task.
    pub(crate) fn into_parts(self) -> (task::TaskHandle<()>, task::TaskHandle<()>) {
        (self._probe, self._readiness)
    }
}

/// Spawn onto `io` the readiness task, which sets the sinks-connected half of
/// `/readyz` from every shard's readiness as it changes, and the probe task,
/// which runs [`probe_sinks`].
pub(crate) fn watch_sinks(
    readiness: Readiness,
    checks: Vec<SinkCheckRun>,
    health: Arc<HealthState>,
    io: &tokio::runtime::Handle,
) -> SinkWatch {
    let stopped = Arc::new(AtomicBool::new(false));
    let shards: Vec<ShardReadiness> = readiness
        .sinks
        .iter()
        .flat_map(|sink| sink.shards.iter().cloned())
        .collect();
    SinkWatch {
        _readiness: task::spawn_on(
            "sink-readiness",
            keep_sinks_ready(shards, readiness.wake.clone(), Arc::clone(&stopped), health),
            io,
        ),
        _probe: task::spawn_on(
            "sink-probe",
            probe_sinks(readiness.sinks, checks, readiness.wake, stopped),
            io,
        ),
    }
}

/// Set the sinks connected while every shard reads ready, each time one
/// changes. Once `stopped` is set they read not connected for the rest of the
/// run. Runs until aborted.
async fn keep_sinks_ready(
    shards: Vec<ShardReadiness>,
    wake: ReadinessWake,
    stopped: Arc<AtomicBool>,
    health: Arc<HealthState>,
) {
    loop {
        let connected = !stopped.load(Ordering::SeqCst) && shards.iter().all(ShardReadiness::ready);
        health.set_sinks_connected(connected);
        wake.changed().await;
    }
}

/// Probe and check the sinks at once and then periodically, and refuse a
/// sink whose check answers `Fatal`. Each round asks a shard once its last
/// write outcome is [`IDLE_AFTER`] old, unless it holds a sealed batch and no
/// replica is `Closed`, and records each verdict in the shard's readiness. A
/// sink with no probe covers each shard the round asks.
///
/// Runs until aborted. Each check runs whatever the probes and the other
/// checks answered. Each sink's probe round and each check end at
/// [`CHECK_TIMEOUT`]: one that never answers would otherwise stop every later
/// round. The next round starts [`IDLE_AFTER`] later while every shard reads
/// ready and no check fails, and 5 seconds later otherwise.
///
/// A panic in a probe sets `stopped` and wakes the readiness task, so the
/// sinks read not connected once nothing updates an idle shard.
pub(crate) async fn probe_sinks(
    sinks: Vec<SinkReadiness>,
    mut checks: Vec<SinkCheckRun>,
    wake: ReadinessWake,
    stopped: Arc<AtomicBool>,
) {
    struct StoppedOnPanic {
        stopped: Arc<AtomicBool>,
        wake: ReadinessWake,
    }
    impl Drop for StoppedOnPanic {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.stopped.store(true, Ordering::SeqCst);
                self.wake.wake();
            }
        }
    }
    let _guard = StoppedOnPanic { stopped, wake };
    let mut probes = SinkProbes::new(sinks);
    loop {
        probes.round().await;
        let mut failing = false;
        for check in &mut checks {
            failing |= check.round().await;
        }
        let recheck = if probes.ready() && !failing {
            IDLE_AFTER
        } else {
            Duration::from_secs(5)
        };
        tokio::time::sleep(recheck).await;
    }
}

/// Every sink's readiness probe, run a round at a time.
struct SinkProbes {
    runs: Vec<SinkProbeRun>,
}

/// One sink's probe as the probe task runs it.
struct SinkProbeRun {
    sink: String,
    probe: Option<SinkProbeFn>,
    shards: Vec<ShardReadiness>,
    log: Arc<RoundLog>,
    /// The last round covered every shard it asked but reached its bound
    /// before every replica answered.
    cut_off: bool,
}

/// How one sink's round ended.
enum RoundEnd {
    Answered(Result<(), SinkError>),
    /// Cut off at [`CHECK_TIMEOUT`], with whether the round had covered every
    /// shard it asked by then.
    TimedOut {
        covered: bool,
    },
}

impl SinkProbes {
    fn new(sinks: Vec<SinkReadiness>) -> Self {
        let runs = sinks
            .into_iter()
            .map(|sink| {
                let (probe, metrics) = sink.probe.unzip();
                SinkProbeRun {
                    log: Arc::new(RoundLog::new(
                        sink.sink.clone(),
                        sink.shards.clone(),
                        metrics,
                    )),
                    sink: sink.sink,
                    probe,
                    shards: sink.shards,
                    cut_off: false,
                }
            })
            .collect();
        SinkProbes { runs }
    }

    /// Whether every shard of every sink reads ready.
    fn ready(&self) -> bool {
        self.runs
            .iter()
            .flat_map(|run| &run.shards)
            .all(ShardReadiness::ready)
    }

    /// Run one round of every sink's probe at once, over the shards each
    /// round asks.
    async fn round(&mut self) {
        let mut rounds = Vec::new();
        for (at, run) in self.runs.iter().enumerate() {
            let Some(start) = run.shards.first().map(ShardReadiness::now) else {
                continue;
            };
            let asks: Vec<bool> = run.shards.iter().map(|shard| shard.asked(start)).collect();
            // Before the exit below, so the gauges clear when every shard
            // writes.
            run.log.begin(start, asks.clone());
            if !asks.contains(&true) {
                continue;
            }
            let Some(probe) = &run.probe else {
                for (shard, asked) in run.shards.iter().zip(&asks) {
                    if *asked {
                        shard.record_verdict(start, true);
                    }
                }
                continue;
            };
            let answer = probe(ProbeRound::reporting(Arc::clone(&run.log)));
            let log = Arc::clone(&run.log);
            rounds.push(async move {
                let end = match tokio::time::timeout(CHECK_TIMEOUT, answer).await {
                    Ok(answer) => RoundEnd::Answered(answer),
                    Err(_) => RoundEnd::TimedOut {
                        covered: log.decided() == Some(true),
                    },
                };
                // A shard the probe left undecided is decided by how it ended.
                // One cut off undecided reads not ready.
                log.settle(matches!(end, RoundEnd::Answered(Ok(()))));
                (at, end)
            });
        }
        let Some(sinks) = std::num::NonZeroUsize::new(rounds.len()) else {
            return;
        };
        let ends = match task::try_at_once("sink-probe", sinks, rounds, |round| async move {
            Ok::<_, std::convert::Infallible>(round.await)
        })
        .await
        {
            Ok(ends) => ends,
            Err(never) => match never {},
        };
        for (at, end) in ends {
            self.runs[at].ended(end);
        }
    }
}

impl SinkProbeRun {
    /// Log how the round ended, and close it.
    fn ended(&mut self, end: RoundEnd) {
        let sink = &self.sink;
        let cut_off = matches!(end, RoundEnd::TimedOut { covered: true });
        match end {
            RoundEnd::Answered(Ok(())) => {}
            RoundEnd::Answered(Err(e)) => {
                let e = e.map_reason(|reason| format!("sink `{sink}` probe: {reason}"));
                tracing::warn!(error = %crate::error::chain(&e), "sink probe failed");
            }
            RoundEnd::TimedOut { covered: true } => {
                if !self.cut_off {
                    tracing::warn!(
                        sink = %sink,
                        "sink probe round reached its {}s bound before every replica answered",
                        CHECK_TIMEOUT.as_secs()
                    );
                }
            }
            RoundEnd::TimedOut { covered: false } => {
                let e = SinkError::retryable(format!(
                    "sink `{sink}` probe did not answer within {}s",
                    CHECK_TIMEOUT.as_secs()
                ));
                tracing::warn!(error = %crate::error::chain(&e), "sink probe failed");
            }
        }
        self.cut_off = cut_off;
        self.log.end();
    }
}

async fn wait_for_signal() {
    #[cfg(unix)]
    {
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
                return;
            }
        };
        tokio::select! {
            _ = term.recv() => {}
            r = tokio::signal::ctrl_c() => {
                if let Err(e) = r {
                    tracing::error!(error = %e, "ctrl_c handler failed");
                    std::future::pending::<()>().await;
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %e, "ctrl_c handler failed");
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::SystemClock;
    use crate::pipeline::builder::assemble;
    use crate::pipeline::fakes::{FakeSource, test_config};

    /// `run` waits for the pipeline threads until 500 ms past their deadline.
    #[test]
    fn the_driver_joins_end_500_ms_past_the_drivers_deadline() {
        let deadline = SystemClock.now();
        assert_eq!(
            driver_join_deadline(deadline),
            deadline + Duration::from_millis(500)
        );
    }

    /// A runtime samples the I/O busy ratio every 5 s over the sampler's
    /// 5-minute window unless a test overrides both.
    #[test]
    fn the_io_busy_sampling_defaults_to_five_seconds_over_five_minutes() {
        let (source, _log, _script) = FakeSource::new();
        let (queues, _receivers) = crate::sink::shard_queues(1, 1);
        let sink = SinkRuntime {
            queues: vec![queues],
            drain: Box::new(|_budget| Box::pin(async { crate::sink::DrainReport::default() })),
            readiness: crate::sink::Readiness::default(),
            checks: Vec::new(),
            failures: crate::sink::SinkFailures::new(),
        };
        let config = test_config(1);
        let (_metrics, io, assembled) = assemble(&config).expect("assemble");
        let runtime = PipelineRuntime::new(
            config,
            source,
            |_thread| unreachable!("the runtime is never run"),
            sink,
            Arc::new(InflightBudget::new()),
            io,
            assembled,
        );

        assert_eq!(runtime.io_busy_interval, Duration::from_secs(5));
        assert_eq!(runtime.io_busy_window, IoBusySampler::WINDOW);
        assert_eq!(IoBusySampler::WINDOW, Duration::from_secs(300));
    }

    /// `run` gives up on the controller only once a stop or a drain has begun,
    /// and counts from the last report over the stop's deadline.
    #[test]
    fn a_run_nothing_asked_to_end_is_not_bounded() {
        let start = SystemClock.now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut progress = DrainProgress::default();
        assert_eq!(progress.give_up_at(None), None);
        assert_eq!(progress.give_up_at(Some(at(3))), Some(at(23)));
        progress.heard(at(5), at(1));
        assert_eq!(progress.give_up_at(None), Some(at(25)));
        progress.heard(at(5), at(40));
        assert_eq!(progress.give_up_at(Some(at(3))), Some(at(60)));
    }
}
