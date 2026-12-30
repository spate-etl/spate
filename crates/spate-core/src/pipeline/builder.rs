//! The pipeline builder: the only public assembly path.
//!
//! [`Pipeline::from_config`] owns startup initialization (telemetry, the
//! metrics exporter, the shared I/O runtime and the admin server). Every metric handle built
//! afterwards (framework or custom) binds to the process's recorder, which
//! always exists under `exporter: prometheus`, and connectors get an I/O
//! handle before any thread spawns. The admin server answers from
//! `from_config` on, before `run`.
//!
//! The shape of an assembly (illustrative; connector construction is
//! elided, and the `spate` crate's examples carry complete, compiling
//! binaries):
//!
//! ```ignore
//! let pipeline = Pipeline::from_path(Path::new("pipeline.yaml"))?;
//! let source = MySource::from_component_config(&pipeline.config().source)?;
//! let sink = my_connector::from_component_config(pipeline.config().sink_config("default")?)?;
//! let report = pipeline
//!     .sink(sink)?
//!     .chains(move |ctx| {
//!         chain_owned::<Row, _>(deserializer.clone(), &ctx.pipeline, "main")
//!             .sink(encoder.clone(), KeyHashRouter, ctx.chunk(),
//!                   ctx.queues, ctx.budget)
//!             .build()
//!     })
//!     .run(source)?;
//! report.log();
//! std::process::exit(report.exit_code());
//! ```
//!
//! # Shutdown and drop ordering
//!
//! The sink only drains once every [`ShardQueues`] clone is gone. The
//! builder discharges this structurally by never exposing the queues
//! outside the chain factory. Each factory call receives a fresh clone in
//! its [`ChainCtx`], which the chain's terminal stage consumes and drops
//! with the driver threads, and the wrapper factory itself is dropped by
//! the runtime before the drain. Do not smuggle `ctx.queues` into
//! long-lived state outside the returned chain; a clone that outlives the
//! drivers turns a graceful drain into a deadline-bounded abandon.

use super::runtime::{
    Assembled, PipelineRuntime, RuntimeOptions, StartError, close_unstarted, install_or_reuse,
    metrics_settings, start_admin, start_upkeep,
};
use super::{SinkCheck, SinkRuntime};
use crate::admin::{HealthState, ReadinessInput};
use crate::backpressure::InflightBudget;
use crate::clock::tokio::{SharedClock as IoSharedClock, SystemClock as IoSystemClock};
use crate::clock::{Clock, SystemClock};
use crate::config::{
    CUSTOM, ComponentConfig, ConfigError, LOOKUPS, PipelineConfig, STORES, SectionPath,
    SinkSection, section_entry,
};
use crate::feed::{Feed, FeedOrigin};
use crate::hash::FastMap;
use crate::metrics::{
    ComponentLabels, Meter, MetricRole, MetricsError, MetricsHandle, SharedString,
    SinkCheckMetrics, SinkProbeMetrics, SinkShardMetrics,
};
use crate::ops::{ChunkConfig, RunnableChain, SplitTarget};
use crate::pipeline::ExitReport;
use crate::sink::{
    BatchSection, BreakerSection, DrainReport, InflightSection, QueueSection, Readiness,
    ReadinessWake, RetrySection, ShardQueues, ShardReadiness, ShardWatch, ShardWriter, SinkBundle,
    SinkCheckFn, SinkDrainFn, SinkFailures, SinkMetricsCtx, SinkPool, SinkPoolConfig, SinkProbeFn,
    SinkReadiness, shard_queues,
};
use crate::source::Source;
use crate::telemetry::{self, LogFormat};
use serde::de::DeserializeOwned;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Error assembling a pipeline (cold path, before anything runs).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BuildError {
    /// The configuration failed to load or validate.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// The metrics exporter failed to install, or another live owner, a
    /// handle set or a claimed gauge, already holds a metric series this
    /// pipeline or sink would publish, including a gauge the sink claims in
    /// its `attach_metrics` hook.
    #[error(transparent)]
    Metrics(#[from] MetricsError),
    /// The I/O runtime failed to build.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// The admin server could not take its address. Set `admin.listen` to a
    /// free address, or to `none` for a pipeline that needs no server.
    #[error("admin.listen: cannot bind {addr}: {source}")]
    AdminBind {
        /// The address `admin.listen` asked for.
        addr: SocketAddr,
        /// Why the kernel refused it.
        source: std::io::Error,
    },
    /// The sink bundle's topology or labels are unusable.
    #[error("sink: {0}")]
    Sink(String),
    /// [`Pipeline::add_sink`] was called twice with the same name (a second
    /// bare [`Pipeline::sink`] collides on the reserved `"default"` name).
    #[error("a sink named {0:?} is already installed")]
    DuplicateSinkName(String),
    /// [`Pipeline::claim_lookup`] was called twice with the same name. Keep
    /// the handle built from the first claim and clone it.
    #[error("the lookup {0:?} is already claimed")]
    DuplicateLookup(String),
    /// [`Pipeline::into_runtime`]/[`Pipeline::run`] without a sink.
    #[error("no sink installed (call Pipeline::sink or Pipeline::add_sink first)")]
    MissingSink,
    /// [`Pipeline::into_runtime`]/[`Pipeline::run`] without a chain factory.
    #[error("no chain factory installed (call Pipeline::chains first)")]
    MissingChains,
    /// The builder was constructed inside an async runtime. It owns a
    /// blocking tokio runtime (dropping or `block_on`-ing one inside async
    /// context panics), so build pipelines from a plain thread, usually
    /// `main`.
    #[error(
        "Pipeline::from_config must be called outside any async runtime \
         (it owns a blocking tokio runtime)"
    )]
    AsyncContext,
}

/// Error from [`Pipeline::run`]: assembly or startup failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PipelineError {
    /// The pipeline could not be assembled.
    #[error(transparent)]
    Build(#[from] BuildError),
    /// The assembled pipeline failed to start.
    #[error(transparent)]
    Start(#[from] StartError),
}

/// Per-thread wiring handed to the chain factory, carrying everything the
/// terminal [`.sink(...)`](crate::ops::ChainBuilder) stage needs, so assemblies
/// stop threading queues, budget, and the pipeline name by hand.
///
/// Passed by value, once per pipeline thread; move the fields into the
/// chain being built. Not `Clone` (see the module docs on drop ordering).
#[derive(Debug)]
#[non_exhaustive]
pub struct ChainCtx {
    /// Zero-based pipeline thread index.
    pub thread: usize,
    /// This thread's clone of the shard-queue senders for the **first**
    /// installed sink, the back-compat handle for single-sink pipelines
    /// (`.sink(...)`). Multi-sink pipelines resolve each branch's queues by
    /// name via [`sink`](Self::sink) instead.
    pub queues: ShardQueues,
    /// The shared in-flight byte budget.
    pub budget: Arc<InflightBudget>,
    /// The pipeline name, the `pipeline` argument of
    /// [`chain`](crate::ops::chain) and [`chain_owned`](crate::ops::chain_owned).
    pub pipeline: String,
    /// The **first** installed sink's resolved terminal-stage chunking, the
    /// back-compat handle for single-sink pipelines, mirroring [`queues`](Self::queues).
    /// Pass it to the chain's [`.sink(...)`](crate::ops::ChainBuilder::sink)
    /// terminal via [`chunk`](Self::chunk); split pipelines resolve each
    /// branch's chunk by name through [`sink`](Self::sink) instead.
    chunk: ChunkConfig,
    /// This thread's handles for every installed sink, keyed by the name
    /// passed to [`Pipeline::add_sink`]. Resolved through
    /// [`sink`](Self::sink). The clones die with the driver.
    named: Vec<SplitTarget>,
}

impl ChainCtx {
    /// The wiring for pipeline thread `thread` of `pipeline`, with `sink` as
    /// its first sink. `queues`, `budget` and [`chunk`](Self::chunk) come from
    /// `sink`; add each further sink of a split pipeline with
    /// [`with_sink`](Self::with_sink).
    #[must_use]
    pub(crate) fn new(thread: usize, pipeline: impl Into<String>, sink: SplitTarget) -> Self {
        ChainCtx {
            thread,
            queues: sink.queues.clone(),
            budget: Arc::clone(&sink.budget),
            pipeline: pipeline.into(),
            chunk: sink.chunk,
            named: vec![sink],
        }
    }

    /// Add a sink that [`sink`](Self::sink) resolves by the target's name.
    /// The target keeps the in-flight budget it was built with.
    ///
    /// # Panics
    ///
    /// Panics if a sink of the same name was already added, as
    /// [`Pipeline::add_sink`] refuses one. The chain factory runs once per
    /// thread, on the cold path, before any data flows.
    #[must_use]
    pub(crate) fn with_sink(mut self, sink: SplitTarget) -> Self {
        assert!(
            !self.named.iter().any(|t| t.name == sink.name),
            "ChainCtx::with_sink: a sink named {:?} was already added",
            sink.name
        );
        self.named.push(sink);
        self
    }

    /// The named sink's handles (name, shard queues, shared in-flight budget)
    /// for a split-terminal branch. Pass the result straight to
    /// [`SplitBuilder::add`](crate::ops::SplitBuilder::add). The single-sink
    /// `.sink()` sugar installs its sink under the name `"default"`.
    ///
    /// # Panics
    ///
    /// Panics if no sink was installed under `name`. The chain factory runs
    /// once per thread, on the cold path, before any data flows.
    #[must_use]
    pub fn sink(&self, name: &str) -> SplitTarget {
        self.named
            .iter()
            .find(|t| t.name == name)
            .cloned()
            .unwrap_or_else(|| {
                let known: Vec<&str> = self.named.iter().map(|t| t.name.as_str()).collect();
                panic!("ChainCtx::sink: no sink named {name:?} (installed sinks: {known:?})")
            })
    }

    /// The **first** installed sink's resolved terminal-stage chunking, the
    /// single-sink counterpart to [`queues`](Self::queues), fed straight to the
    /// chain's [`.sink(...)`](crate::ops::ChainBuilder::sink) terminal:
    ///
    /// ```
    /// # use spate_core::deser::{BytesPassthrough, Owned};
    /// # use spate_core::error::SinkError;
    /// # use spate_core::ops::chain;
    /// # use spate_core::pipeline::ChainCtx;
    /// # use spate_core::record::Record;
    /// # use spate_core::sink::{KeyHashRouter, ChunkEncoder};
    /// # #[derive(Clone)]
    /// # struct RowBytes;
    /// # impl ChunkEncoder<Owned<Vec<u8>>> for RowBytes {
    /// #     fn encode<'buf>(
    /// #         &mut self,
    /// #         rec: &Record<Vec<u8>>,
    /// #         buf: &mut bytes::BytesMut,
    /// #     ) -> Result<(), SinkError> {
    /// #         buf.extend_from_slice(&rec.payload);
    /// #         Ok(())
    /// #     }
    /// # }
    /// # fn wire(ctx: ChainCtx) {
    /// # let encoder = RowBytes;
    /// let orders = chain(BytesPassthrough, &ctx.pipeline, "orders")
    ///     .sink(encoder, KeyHashRouter, ctx.chunk(), ctx.queues, ctx.budget)
    ///     .build();
    /// # let _ = orders;
    /// # }
    /// ```
    ///
    /// It resolves the per-sink YAML `chunk:` block (or `SinkOptions::with_chunk`,
    /// or the 64 KiB default) at assembly time. Split pipelines take each
    /// branch's chunk from [`sink`](Self::sink) instead.
    #[must_use]
    pub fn chunk(&self) -> ChunkConfig {
        self.chunk
    }

    /// A [`Meter`] for a pipeline author's own metrics, pre-labeled with the
    /// pipeline name plus the `component` / `component_type` you name and
    /// scoped to the `spate_custom_` namespace. Resolve handles from it **once
    /// here** (the factory runs once per thread, before data flows) and move
    /// them into the operator closures that touch them:
    ///
    /// ```no_run
    /// # use spate_core::pipeline::ChainCtx;
    /// # fn wire(ctx: ChainCtx) {
    /// // Pass the LOCAL name — this registers `spate_custom_enrich_hits_total`.
    /// let hits = ctx.meter("enrich", "map").counter("enrich_hits_total", &[]);
    /// // ... move `hits` into a `.inspect(move |r| { hits.increment(1); })`
    /// # let _ = hits;
    /// # }
    /// ```
    ///
    /// The resulting series carry `pipeline`/`component`/`component_type` like
    /// every framework series and live under the `spate_` umbrella, so they join
    /// cleanly in a query. You pass local names; the `Meter` adds the
    /// `spate_custom_` prefix. [The metrics reference] carries the umbrella and
    /// the label set in full.
    ///
    /// [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics
    #[must_use]
    pub fn meter(
        &self,
        component: impl Into<SharedString>,
        component_type: impl Into<SharedString>,
    ) -> Meter {
        Meter::new(self.pipeline.clone(), component, component_type)
    }
}

/// Each shard queue's slot count when neither the YAML `queue:` block nor
/// [`SinkOptions::with_queue`] sets one.
const DEFAULT_QUEUE_CAPACITY: usize = 8;

/// The framework's sink keys, set in code. Each one is the code form of the
/// YAML block of the same name beside the sink's backend key, and a sink
/// takes each key from one place: setting it here **and** in that sink's
/// YAML section is a [`ConfigError`] at install. `None` (the default) defers
/// to the YAML block, or to the default when that is absent too.
///
/// Construct with `default()` and the `with_*` methods (the struct is
/// `#[non_exhaustive]`).
///
/// ```
/// use spate_core::pipeline::SinkOptions;
/// use spate_core::sink::{BatchSection, QueueSection};
///
/// let mut batch = BatchSection::default();
/// batch.max_rows = 1_000_000;
/// let options = SinkOptions::default()
///     .with_queue(QueueSection::new(8 * 1024 * 1024))
///     .with_batch(batch);
/// assert_eq!(options.batch.map(|b| b.max_rows), Some(1_000_000));
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct SinkOptions {
    /// Each shard queue's size, which sets its slot count from the resolved
    /// chunk size. Without it from here or YAML, each queue holds 8 chunks.
    pub queue: Option<QueueSection>,
    /// This sink's terminal-stage chunking. Without it from here or YAML,
    /// [`ChunkConfig::default`]. The resolved value reaches the chain
    /// terminal via [`ChainCtx::chunk`] / [`ChainCtx::sink`].
    pub chunk: Option<ChunkConfig>,
    /// Batch sealing thresholds, replacing the connector's base whole.
    pub batch: Option<BatchSection>,
    /// In-flight write limits, replacing the connector's base whole.
    pub inflight: Option<InflightSection>,
    /// Write retry policy, replacing the connector's base whole.
    pub retry: Option<RetrySection>,
    /// Replica circuit breaker, replacing the connector's base whole.
    pub breaker: Option<BreakerSection>,
}

impl SinkOptions {
    /// Set this sink's queue size (see [`queue`](Self::queue)).
    #[must_use]
    pub fn with_queue(mut self, queue: QueueSection) -> Self {
        self.queue = Some(queue);
        self
    }

    /// Set this sink's chunking (see [`chunk`](Self::chunk)).
    #[must_use]
    pub fn with_chunk(mut self, chunk: ChunkConfig) -> Self {
        self.chunk = Some(chunk);
        self
    }

    /// Set this sink's batch thresholds (see [`batch`](Self::batch)).
    #[must_use]
    pub fn with_batch(mut self, batch: BatchSection) -> Self {
        self.batch = Some(batch);
        self
    }

    /// Set this sink's in-flight limits (see [`inflight`](Self::inflight)).
    #[must_use]
    pub fn with_inflight(mut self, inflight: InflightSection) -> Self {
        self.inflight = Some(inflight);
        self
    }

    /// Set this sink's retry policy (see [`retry`](Self::retry)).
    #[must_use]
    pub fn with_retry(mut self, retry: RetrySection) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Set this sink's circuit breaker (see [`breaker`](Self::breaker)).
    #[must_use]
    pub fn with_breaker(mut self, breaker: BreakerSection) -> Self {
        self.breaker = Some(breaker);
        self
    }

    /// The values [`Pipeline::add_sink_with`] installs for the sink `name`,
    /// from its YAML section in `config`, these options and the connector's
    /// pool `base` ([`SinkParts::pool`](crate::sink::SinkParts::pool)).
    ///
    /// A YAML pool block overlays `base` field by field; a pool block set
    /// here replaces it whole. The result passes
    /// [`SinkPoolConfig::validate`]. A framework block declared on a sink
    /// that nothing installs is warned about by
    /// [`Pipeline::into_runtime`], which knows every installed name.
    ///
    /// # Errors
    ///
    /// [`ConfigError`] naming the sink when a key is set both here and in
    /// YAML, a block does not decode, `chunk.target_bytes` is zero,
    /// `queue.max_bytes` is zero, does not fit `usize` on this platform or
    /// makes more chunks than a queue holds, or the pool fails
    /// [`SinkPoolConfig::validate`].
    pub(crate) fn resolve(
        &self,
        config: &PipelineConfig,
        name: &str,
        base: SinkPoolConfig,
    ) -> Result<ResolvedSink, ConfigError> {
        let address = config.sink_address(name);
        // No YAML section under this name: the sink is configured in code
        // (capture sinks in tests, named sinks beside a placeholder `sink:`).
        let section = config.sink_section(name).ok();
        let at = &*address;

        let chunk = one_place(
            from_yaml(section, |s| s.chunk(at))?,
            self.chunk,
            "chunk",
            at,
        )?
        .unwrap_or_default();
        // The YAML path already checked `> 0`; `with_chunk` skips that. It
        // also comes before the queue's slot count divides by it.
        if chunk.target_bytes == 0 {
            return Err(ConfigError::Validation(format!(
                "{address}: chunk.target_bytes: must be greater than zero"
            )));
        }
        let queue = one_place(
            from_yaml(section, |s| s.queue(at))?,
            self.queue,
            "queue",
            at,
        )?;
        let queue_capacity = match queue {
            Some(queue) => queue.capacity(chunk.target_bytes, &SectionPath::at(at))?,
            None => DEFAULT_QUEUE_CAPACITY,
        };
        let batch = from_yaml(section, |s| s.batch(at, &base.batch))?;
        let inflight = from_yaml(section, |s| s.inflight(at, &base.inflight))?;
        let retry = from_yaml(section, |s| s.retry(at, &base.retry))?;
        let breaker = from_yaml(section, |s| s.breaker(at, &base.breaker))?;
        let pool = SinkPoolConfig::new(
            one_place(batch, self.batch, "batch", at)?.unwrap_or(base.batch),
            one_place(inflight, self.inflight, "inflight", at)?.unwrap_or(base.inflight),
            one_place(retry, self.retry, "retry", at)?.unwrap_or(base.retry),
            one_place(breaker, self.breaker, "breaker", at)?.unwrap_or(base.breaker),
        );
        pool.validate()
            .map_err(|e| ConfigError::Validation(format!("{address}: {e}")))?;
        Ok(ResolvedSink {
            chunk,
            queue_capacity,
            pool,
        })
    }
}

/// A YAML block's value, when the sink has a YAML section.
fn from_yaml<T>(
    section: Option<&SinkSection>,
    block: impl FnOnce(&SinkSection) -> Result<Option<T>, ConfigError>,
) -> Result<Option<T>, ConfigError> {
    section.map(block).transpose().map(Option::flatten)
}

/// The one of `yaml` and `code` that is set, refusing both for the sink at
/// `address`.
fn one_place<T>(
    yaml: Option<T>,
    code: Option<T>,
    key: &str,
    address: &str,
) -> Result<Option<T>, ConfigError> {
    match (yaml, code) {
        (Some(_), Some(_)) => Err(ConfigError::Validation(format!(
            "{address}: set `{key}` in exactly one place, the YAML `{key}:` block or \
             `SinkOptions::with_{key}`, not both"
        ))),
        (yaml, code) => Ok(yaml.or(code)),
    }
}

/// What [`SinkOptions::resolve`] gives for one sink: the values
/// [`Pipeline::add_sink_with`] installs.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ResolvedSink {
    /// The chain terminal's chunking.
    pub chunk: ChunkConfig,
    /// Each shard queue's slot count, for [`shard_queues`].
    pub queue_capacity: usize,
    /// The worker pool's configuration, for [`SinkPool::spawn`].
    pub pool: SinkPoolConfig,
}

struct SinkAssembly {
    queues: ShardQueues,
    drain: SinkDrainFn,
    /// The sink's probe, with its gauges claimed at build.
    probe: Option<(SinkProbeFn, SinkProbeMetrics)>,
    /// Each shard's readiness, read from its pool's breakers.
    shards: Vec<ShardReadiness>,
    /// The sink's check, with its gauge claimed at build.
    check: Option<(SinkCheckFn, SinkCheckMetrics)>,
    /// This sink's resolved terminal-stage chunking, threaded into every
    /// per-thread [`ChainCtx`] (the default sink's becomes [`ChainCtx::chunk`];
    /// named sinks reach it through [`ChainCtx::sink`]).
    chunk: ChunkConfig,
}

type ChainFactoryFn = Box<dyn FnMut(ChainCtx) -> Box<dyn RunnableChain> + Send>;

/// The claims key of a sink's `encoder:` block, beside `LOOKUPS`, `STORES`
/// and `CUSTOM`.
const ENCODER: &str = "encoder";

/// The entries of the config's map sections that code has claimed, keyed by
/// section and entry name, so `into_runtime` can refuse one nothing claimed.
#[derive(Debug, Default)]
struct Claims(Mutex<BTreeSet<(&'static str, String)>>);

impl Claims {
    /// Record a claim on `section.name`. False when it was already claimed.
    fn mark(&self, section: &'static str, name: &str) -> bool {
        let mut claimed = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        claimed.insert((section, name.to_owned()))
    }

    /// The first of `declared` with no claim in `section`.
    fn first_unclaimed<'a>(
        &self,
        section: &'static str,
        declared: impl IntoIterator<Item = &'a str>,
    ) -> Option<&'a str> {
        let claimed = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        declared
            .into_iter()
            .find(|name| !claimed.contains(&(section, (*name).to_owned())))
    }
}

/// The pipeline builder. See the [module docs](crate::pipeline) for the full
/// picture.
///
/// Non-generic, nameable, and storable; the source type enters only at the
/// terminal [`into_runtime`](Self::into_runtime)/[`run`](Self::run) call.
pub struct Pipeline {
    config: PipelineConfig,
    metrics: MetricsHandle,
    // Declared before `io`, so its tasks abort before the runtime drops.
    assembled: Assembled,
    // Declared before `io`, because its `Drop` may still need the runtime.
    feed: Option<(Arc<dyn Feed>, FeedOrigin)>,
    io: tokio::runtime::Runtime,
    budget: Arc<InflightBudget>,
    sink_failures: SinkFailures,
    /// Wakes the runtime's readiness task when any sink shard's readiness
    /// changes.
    readiness_wake: ReadinessWake,
    sinks: Vec<(String, SinkAssembly)>,
    chains: Option<ChainFactoryFn>,
    options: RuntimeOptions,
    claims: Claims,
    /// The clock each sink's pool runs its deadlines on.
    sink_clock: IoSharedClock,
}

/// What [`Pipeline::resolve`] composes for the runtime.
struct Resolved<F> {
    chains: F,
    sink: SinkRuntime,
}

impl std::fmt::Debug for Pipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sink_names: Vec<&str> = self.sinks.iter().map(|(n, _)| n.as_str()).collect();
        f.debug_struct("Pipeline")
            .field("pipeline", &self.config.pipeline.name)
            .field("sinks", &sink_names)
            .field("chains", &self.chains.is_some())
            .finish_non_exhaustive()
    }
}

impl Pipeline {
    /// Load configuration from a YAML file and initialize the process; see
    /// [`from_config`](Self::from_config).
    ///
    /// # Errors
    ///
    /// [`BuildError::Config`] holding any error
    /// [`PipelineConfig::from_path`] returns, and otherwise as
    /// [`from_config`](Self::from_config).
    pub fn from_path(path: &Path) -> Result<Self, BuildError> {
        Self::from_config(PipelineConfig::from_path(path)?)
    }

    /// Initialize the process from an already-loaded configuration:
    ///
    /// 1. **Telemetry** — [`telemetry::init`]`(Json, "info")`. Idempotent:
    ///    to customize the format or filter, call [`telemetry::init`]
    ///    yourself *first* (the binaries-init convention). It cuts a text
    ///    value longer than 8,192 characters.
    /// 2. **Metrics exporter** — installed from the config's `metrics`
    ///    section before you can construct any handle, so every handle
    ///    built while holding the `Pipeline` binds to the process's
    ///    recorder, which always exists under `exporter: prometheus`.
    ///    When a foreign recorder already owns the process, the pipeline
    ///    continues against it with a warning.
    /// 3. **The I/O runtime** — `pipeline.io_threads` workers, thread name
    ///    `spate-io`. Connectors that need a handle before `run` (schema
    ///    fetchers, async pre-flight validation) use
    ///    [`io_handle`](Self::io_handle)/[`block_on`](Self::block_on).
    /// 4. **The admin server** — bound to `admin.listen` and serving on the
    ///    I/O runtime, with the metrics upkeep, so the probes and `/metrics`
    ///    answer while the rest of assembly runs. `/healthz` answers 200
    ///    until the pipeline threads start, and `/readyz` 503 until the
    ///    source has its assignment, the sinks connect, and every
    ///    [`readiness_input`](Self::readiness_input) is marked ready. A sink
    ///    check affects it only once it refuses its sink. The address is logged at `INFO` under
    ///    `admin server listening` and returned by
    ///    [`admin_addr`](Self::admin_addr). A pipeline built and
    ///    never run, such as a one-off listing job, holds the address until
    ///    it drops; set `admin.listen` to `none` there.
    ///
    /// # Errors
    ///
    /// - [`BuildError::AsyncContext`] when called from inside an async
    ///   runtime. Build pipelines from a plain thread, usually `main`.
    /// - [`BuildError::Config`] for a value [`PipelineConfig::validate`]
    ///   refuses, with the same text, except a `checkpoint.interval` under
    ///   100ms and a `feed.location`, a `feed.store` or an in-range
    ///   `feed.settling_window` on a `memory` feed, which `run` leaves to the
    ///   feed it is given. A `feed.settling_window` out of its range gets the
    ///   range text. Nothing is bound or installed first.
    /// - [`BuildError::Metrics`] when the exporter fails to install.
    /// - [`BuildError::Io`] when the I/O runtime fails to build.
    /// - [`BuildError::AdminBind`] when the admin server cannot take
    ///   `admin.listen`, such as an address already in use.
    pub fn from_config(mut config: PipelineConfig) -> Result<Self, BuildError> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(BuildError::AsyncContext);
        }
        config.validate_at_start().map_err(BuildError::Config)?;
        config.attach_stores();
        let claims = Claims::default();
        for name in config.named_stores() {
            claims.mark(STORES, name);
        }
        telemetry::init(LogFormat::Json, "info");
        let (metrics, io, assembled) = assemble(&config)?;
        Ok(Pipeline {
            config,
            metrics,
            assembled,
            io,
            budget: Arc::new(InflightBudget::new()),
            sink_failures: SinkFailures::new(),
            readiness_wake: ReadinessWake::default(),
            sinks: Vec::new(),
            chains: None,
            options: RuntimeOptions::default(),
            feed: None,
            claims,
            sink_clock: Arc::new(IoSystemClock),
        })
    }

    /// Run every deadline in the pool of each sink installed after this call
    /// on `clock`, so a test keeps a drain out of real time.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_sink_clock(mut self, clock: IoSharedClock) -> Self {
        self.sink_clock = clock;
        self
    }

    /// The loaded configuration. Connector sections (`config().source`,
    /// `.deserializer`, `.sink`) still belong to the caller's connector
    /// factories. Each section that names a store has it attached, readable
    /// through [`ComponentConfig::store_of`]. The `custom:` section is read
    /// through [`claim_custom`](Self::claim_custom).
    #[must_use]
    pub fn config(&self) -> &PipelineConfig {
        &self.config
    }

    /// The installed exporter's handle (rendering, upkeep).
    #[must_use]
    pub fn metrics(&self) -> &MetricsHandle {
        &self.metrics
    }

    /// The shared in-flight byte budget.
    #[must_use]
    pub fn budget(&self) -> &Arc<InflightBudget> {
        &self.budget
    }

    /// A handle to the I/O runtime, for connector edge work that must
    /// start before the chain exists (schema-registry fetchers, ...).
    /// Valid until the I/O runtime shuts down, which `run` does after the
    /// source's and the feed's `Drop`, even when they outlast `run`.
    #[must_use]
    pub fn io_handle(&self) -> tokio::runtime::Handle {
        self.io.handle().clone()
    }

    /// Run a future on the I/O runtime, blocking this thread. Use it for
    /// async pre-flight steps such as schema validation.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.io.block_on(future)
    }

    /// The address the admin server bound, or `None` under
    /// `admin.listen: none`. With a port of `0` it carries the port the
    /// kernel picked.
    #[must_use]
    pub fn admin_addr(&self) -> Option<SocketAddr> {
        self.assembled.admin.as_ref().map(|admin| admin.addr)
    }

    /// Register a condition `/readyz` waits on. Until the returned input is
    /// [marked ready](ReadinessInput::mark_ready), `/readyz` answers 503 and
    /// names it in the body, one name per line. Use it for work done before
    /// the pipeline runs, such as loading a table, so a probe reports what
    /// the pod is waiting for. `name` reads as that line, for example
    /// `loading lookup table geo`, with each control character shown as a
    /// space. Names are not checked: an empty name shows as an empty line,
    /// and two inputs with one name show as two lines.
    ///
    /// `/healthz` answers 200 until the pipeline threads start, whatever this
    /// work takes.
    #[must_use]
    pub fn readiness_input(&self, name: &str) -> ReadinessInput {
        self.assembled.health.readiness_input(name)
    }

    /// The `lookups:` entry `name`, claimed for the caller. The crate that
    /// builds the table calls this once per table and hands the table to
    /// the chain factory. [`into_runtime`](Self::into_runtime) fails on an
    /// entry nothing claimed, so a table the config declares is never
    /// silently left unloaded.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, MetricsExporter, PipelineConfig, PipelineSection, YamlValue};
    /// use spate_core::pipeline::{BuildError, Pipeline};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let mut cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_lookup("geo", ComponentConfig::new("ip", body()));
    /// cfg.admin.listen = None;
    /// cfg.metrics.exporter = MetricsExporter::None;
    /// let pipeline = Pipeline::from_config(cfg)?;
    ///
    /// assert_eq!(pipeline.claim_lookup("geo")?.component_type(), "ip");
    /// assert!(matches!(
    ///     pipeline.claim_lookup("geo"),
    ///     Err(BuildError::DuplicateLookup(name)) if name == "geo"
    /// ));
    /// # Ok::<(), BuildError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// - [`BuildError::Config`] when the config declares no lookup `name`.
    /// - [`BuildError::DuplicateLookup`] when `name` was already claimed.
    pub fn claim_lookup(&self, name: &str) -> Result<&ComponentConfig, BuildError> {
        let table = self.config.lookup_section(name)?;
        if !self.claims.mark(LOOKUPS, name) {
            return Err(BuildError::DuplicateLookup(name.to_owned()));
        }
        Ok(table)
    }

    /// The `stores:` entry `name`, for code that reaches a store from a
    /// place `spate-core` does not read, such as a lookup table's source.
    /// Several claims of one store are allowed, and a section naming the
    /// store with `store:` needs no claim. [`into_runtime`](Self::into_runtime)
    /// fails on a store that no section named and no code claimed.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, MetricsExporter, PipelineConfig, PipelineSection, YamlValue};
    /// use spate_core::pipeline::{BuildError, Pipeline};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let mut cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_store("dictionaries", ComponentConfig::new("clickhouse", body()));
    /// cfg.admin.listen = None;
    /// cfg.metrics.exporter = MetricsExporter::None;
    /// let pipeline = Pipeline::from_config(cfg)?;
    ///
    /// assert_eq!(pipeline.claim_store("dictionaries")?.component_type(), "clickhouse");
    /// assert_eq!(pipeline.claim_store("dictionaries")?.component_type(), "clickhouse");
    /// # Ok::<(), BuildError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`BuildError::Config`] when the config declares no store `name`.
    pub fn claim_store(&self, name: &str) -> Result<&ComponentConfig, BuildError> {
        let store = self.config.store_section(name)?;
        self.claims.mark(STORES, name);
        Ok(store)
    }

    /// The `encoder:` block of the sink `sink`, claimed for the caller, or
    /// `None` when the sink declares none. The code that chooses the format
    /// the sink writes reads the format's options here. The single `sink:`
    /// is addressed as `"default"`. Several claims of one block are allowed.
    /// [`into_runtime`](Self::into_runtime) fails on an installed sink whose
    /// block nothing claimed.
    ///
    /// ```
    /// use spate_core::config::{ComponentConfig, MetricsExporter, PipelineConfig, PipelineSection, YamlValue};
    /// use spate_core::pipeline::{BuildError, Pipeline};
    ///
    /// let body = || YamlValue::Mapping(Default::default());
    /// let mut cfg = PipelineConfig::new(
    ///     PipelineSection::new("orders"),
    ///     ComponentConfig::new("memory", body()),
    ///     ComponentConfig::new("memory", body()),
    /// )
    /// .with_encoder("default", ComponentConfig::new("lines", body()));
    /// cfg.admin.listen = None;
    /// cfg.metrics.exporter = MetricsExporter::None;
    /// let pipeline = Pipeline::from_config(cfg)?;
    ///
    /// let encoder = pipeline.claim_encoder("default")?.expect("declared");
    /// assert_eq!(encoder.path().invalid("width", "is required").to_string(),
    ///     "sink.encoder.lines.width: is required");
    /// assert!(pipeline.claim_encoder("eu").is_err());
    /// # Ok::<(), BuildError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`BuildError::Config`] when the config declares no sink `sink`.
    pub fn claim_encoder(&self, sink: &str) -> Result<Option<&ComponentConfig>, BuildError> {
        let encoder = self.config.sink_section(sink)?.encoder();
        if encoder.is_some() {
            self.claims.mark(ENCODER, sink);
        }
        Ok(encoder)
    }

    /// The `custom:` entry `name`, decoded into the program's own type `T`
    /// and claimed for the caller. The section holds settings for the
    /// program's operators and other code that is not a connector, and the
    /// framework reads none of it. Call this in `main`, before installing a
    /// sink, and hand the value to the chain factory's closure. Several claims
    /// of one entry are allowed. [`into_runtime`](Self::into_runtime) fails on
    /// an entry nothing claimed.
    ///
    /// Errors name the key under `custom.<name>`. A misspelt key is refused
    /// only when `T` sets `#[serde(deny_unknown_fields)]`. An error from
    /// serde's own checks omits the value it rejected; a message that `T`'s
    /// own `Deserialize` builds with `Error::custom` is shown as written.
    ///
    /// ```
    /// use serde::Deserialize;
    /// use spate_core::config::{MetricsExporter, PipelineConfig};
    /// use spate_core::pipeline::Pipeline;
    ///
    /// #[derive(Deserialize)]
    /// #[serde(deny_unknown_fields)]
    /// struct Redact {
    ///     fields: Vec<String>,
    /// }
    ///
    /// let mut cfg = PipelineConfig::from_str(r#"
    /// pipeline: { name: orders }
    /// source: { memory: {} }
    /// sink: { memory: {} }
    /// custom:
    ///   redact: { fields: [email, phone] }
    ///   typo: { feilds: [email] }
    /// "#)?;
    /// cfg.admin.listen = None;
    /// cfg.metrics.exporter = MetricsExporter::None;
    /// let pipeline = Pipeline::from_config(cfg)?;
    ///
    /// let redact: Redact = pipeline.claim_custom("redact")?;
    /// assert_eq!(redact.fields, ["email", "phone"]);
    /// let err = pipeline.claim_custom::<Redact>("typo").err().expect("misspelt");
    /// assert!(err.to_string().starts_with("custom.typo.feilds: unknown field `feilds`"));
    /// assert!(pipeline.claim_custom::<Redact>("redcat").is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`BuildError::Config`] when the config declares no `custom:` entry
    /// `name`, or its body does not decode into `T`.
    pub fn claim_custom<T: DeserializeOwned>(&self, name: &str) -> Result<T, BuildError> {
        let value = self.config.custom_entry(name)?;
        self.claims.mark(CUSTOM, name);
        Ok(value)
    }

    /// Install the single sink under the reserved name `"default"` with
    /// default [`SinkOptions`], the ergonomic path for single-sink
    /// pipelines. Sugar for [`add_sink`](Self::add_sink)`("default", bundle)`.
    ///
    /// # Errors
    ///
    /// As [`add_sink_with`](Self::add_sink_with). A second call fails with
    /// [`BuildError::DuplicateSinkName`].
    pub fn sink<B: SinkBundle>(self, bundle: B) -> Result<Self, BuildError> {
        self.add_sink_with("default", bundle, SinkOptions::default())
    }

    /// [`sink`](Self::sink) with explicit [`SinkOptions`]. Sugar for
    /// [`add_sink_with`](Self::add_sink_with)`("default", bundle, options)`.
    ///
    /// # Errors
    ///
    /// As [`add_sink_with`](Self::add_sink_with).
    pub fn sink_with<B: SinkBundle>(
        self,
        bundle: B,
        options: SinkOptions,
    ) -> Result<Self, BuildError> {
        self.add_sink_with("default", bundle, options)
    }

    /// Install a named sink with default [`SinkOptions`]; see
    /// [`add_sink_with`](Self::add_sink_with). Call once per destination
    /// table/stream; the chain's [`split`](crate::ops::ChainBuilder) terminal
    /// resolves each branch's queues by this name via
    /// [`ChainCtx::sink`](ChainCtx::sink).
    ///
    /// # Errors
    ///
    /// As [`add_sink_with`](Self::add_sink_with).
    pub fn add_sink<B: SinkBundle>(
        self,
        name: impl Into<String>,
        bundle: B,
    ) -> Result<Self, BuildError> {
        self.add_sink_with(name, bundle, SinkOptions::default())
    }

    /// Install a named sink. This builds the per-shard chunk queues, registers
    /// the per-shard metrics (E2E basis from the config; the sink `name`
    /// becomes the `component` label, so each sink's `spate_sink_*` series is
    /// distinct), spawns one worker per shard on the I/O runtime, and wires
    /// the drain and readiness probe. The named sinks share the one pipeline
    /// [`InflightBudget`] and one backpressure controller (a stall on any sink
    /// pauses the shared source).
    ///
    /// # Errors
    ///
    /// [`BuildError::DuplicateSinkName`] when `name` is already installed;
    /// [`BuildError::Sink`] for an empty or reserved name (`"sink"` is the
    /// default sink's metric label), an empty or ragged topology, or label
    /// shapes that do not match it;
    /// [`BuildError::Config`] naming the sink when a key is set both in
    /// `options` and in its YAML section, a block does not decode,
    /// `chunk.target_bytes` or `queue.max_bytes` is zero, the queue does not
    /// fit `usize` on this platform or makes more chunks than a queue holds,
    /// or the pool fails [`SinkPoolConfig::validate`];
    /// [`BuildError::Metrics`] holding
    /// [`MetricsError::DuplicateSeries`] when its metric series are already
    /// claimed.
    pub fn add_sink_with<B: SinkBundle>(
        mut self,
        name: impl Into<String>,
        bundle: B,
        options: SinkOptions,
    ) -> Result<Self, BuildError> {
        let sink_name = name.into();
        if self.sinks.iter().any(|(n, _)| n == &sink_name) {
            return Err(BuildError::DuplicateSinkName(sink_name));
        }
        if sink_name.is_empty() {
            return Err(BuildError::Sink("sink name must not be empty".into()));
        }
        // "default" maps to the historical component="sink" metric label, so
        // a sink literally named "sink" would silently merge its spate_sink_*
        // series with the default's. Reject it up front.
        if sink_name == "sink" {
            return Err(BuildError::Sink(
                "the sink name \"sink\" is reserved (it is the default sink's \
                 metric label); pick another name"
                    .into(),
            ));
        }
        let parts = bundle.into_parts();
        // Before any I/O worker spawns or metric series is claimed, so a
        // config error leaks neither.
        let ResolvedSink {
            chunk,
            queue_capacity,
            pool: pool_config,
        } = options.resolve(&self.config, &sink_name, parts.pool)?;
        let num_shards = parts.shard_endpoints.len();
        if num_shards == 0 {
            return Err(BuildError::Sink("sink topology has no shards".into()));
        }
        if let Some(shard) = parts.shard_endpoints.iter().position(Vec::is_empty) {
            return Err(BuildError::Sink(format!("shard {shard} has no replicas")));
        }
        let replica_labels = parts.effective_replica_labels();
        if let Some(mismatch) = crate::sink::label_shape_mismatch(
            "replica_labels",
            &replica_labels,
            &parts.shard_endpoints,
        ) {
            return Err(BuildError::Sink(mismatch));
        }

        let pipeline_name = self.config.pipeline.name.clone();
        // The single-sink default keeps the historical `component="sink"`
        // label; named sinks use their name so their series never collide.
        let component = if sink_name == "default" {
            "sink".to_string()
        } else {
            sink_name.clone()
        };
        let (mut queues, receivers) = shard_queues(num_shards, queue_capacity);
        // The sink's custom-metrics scope (`spate_<component_type>_sink_*`),
        // handed to the writer before it is shared across shard workers.
        let sink_meter = Meter::for_component(
            &parts.component_type,
            MetricRole::Sink,
            pipeline_name.clone(),
            component.clone(),
        );
        let sink_labels = ComponentLabels::new(
            pipeline_name.clone(),
            component,
            parts.component_type.clone(),
        );
        // Pre-register the queue-edge handles before `queues` is cloned into
        // any terminal, so every producer shares the same `spate_queue_*` series.
        queues.attach_metrics(&sink_labels)?;
        // Before any clone, like the metrics: every chain's terminal makes its
        // own codec instance from these queues.
        if let Some(codec) = parts.frame_codec {
            queues = queues.with_frame_codec(codec);
        }
        let e2e_basis = metrics_settings(&self.config).e2e_basis;
        // A shard's gauges are edge-triggered, so two live handle sets on one
        // series leave a stale reading standing rather than a double count. On
        // the assembly path that is a wiring mistake we can still refuse,
        // before any data flows.
        let shard_metrics: Vec<SinkShardMetrics> = replica_labels
            .iter()
            .enumerate()
            .map(|(shard, replicas)| {
                SinkShardMetrics::try_new(
                    &sink_labels,
                    u32::try_from(shard).unwrap_or(u32::MAX),
                    replicas,
                    e2e_basis,
                )
                .map(|m| m.with_queue(queues.metrics(), shard))
            })
            .collect::<Result<_, MetricsError>>()?;
        let check = parts
            .check
            .map(|check| SinkCheckMetrics::try_new(&sink_labels).map(|m| (check, m)))
            .transpose()?;
        let probe = parts
            .probe
            .map(|probe| {
                SinkProbeMetrics::try_new(&sink_labels, &replica_labels).map(|m| (probe, m))
            })
            .transpose()?;
        let mut writer = parts.writer;
        crate::metrics::refusing_shadows(|| {
            writer.attach_metrics(SinkMetricsCtx::new(sink_meter))
        })?;
        let pool = SinkPool::spawn(
            Arc::new(writer),
            parts.shard_endpoints,
            receivers,
            pool_config,
            Arc::clone(&self.budget),
            shard_metrics,
            &pipeline_name,
            &sink_name,
            replica_labels,
            self.sink_failures.clone(),
            ShardWatch {
                probed: probe.is_some(),
                wake: self.readiness_wake.clone(),
            },
            self.io.handle(),
            Arc::clone(&self.sink_clock),
        );
        let shards = pool.readiness();
        self.sinks.push((
            sink_name,
            SinkAssembly {
                queues,
                drain: Box::new(move |deadline| {
                    Box::pin(async move { pool.drain(deadline).await })
                }),
                probe,
                shards,
                check,
                chunk,
            },
        ));
        Ok(self)
    }

    /// Install the chain factory, called once per pipeline thread with
    /// that thread's [`ChainCtx`]. Composition inside the closure is fully
    /// monomorphized ([`chain_owned`](crate::ops::chain_owned) and
    /// friends); the returned `Box<dyn RunnableChain>` is the single
    /// per-batch erasure boundary.
    ///
    /// Required: [`into_runtime`](Self::into_runtime) fails without it. The
    /// factory reads the sinks installed after
    /// [`from_config`](Self::from_config), so it comes in a step of its own.
    #[must_use]
    pub fn chains<F>(mut self, factory: F) -> Self
    where
        F: FnMut(ChainCtx) -> Box<dyn RunnableChain> + Send + 'static,
    {
        self.chains = Some(Box::new(factory));
        self
    }

    /// Override the runtime options (signal handling, loop timings).
    #[must_use]
    pub fn with_options(mut self, options: RuntimeOptions) -> Self {
        self.options = options;
        self
    }

    /// Hand the source a feed built in code, for the config's `feed:`
    /// section to name. `run` passes it to [`Source::configure_feed`] with
    /// the section, wrapped so the source's calls on it are recorded under
    /// `spate_feed_*`.
    ///
    /// The feed's [`component_type`](Feed::component_type) must equal the key
    /// the section names, and the config must have a `feed:` section; `run`
    /// fails at startup otherwise. `run` also hands the section to
    /// [`Feed::check_section`] before the source opens, and fails with the
    /// feed's refusal of a key it cannot honor. The section's backend keys, and
    /// `attempt_cap` as the feed's delivery cap, apply only when a feed is
    /// built from the section, so a feed passed here keeps the settings it
    /// was built with.
    /// The source still reads `units_held`, `location`, `settling_window`
    /// and, as the cap of a source that re-enqueues units, `attempt_cap`
    /// from the section. Without this call, `run`
    /// builds the in-process feed itself for `feed: { memory: {} }` and
    /// refuses any other backend. To publish to
    /// the in-process feed, keep a handle to a `MemoryFeed` and pass it here.
    /// Calls on a handle kept this way are not recorded. A feed the code
    /// fills before the run and never publishes into again goes to
    /// [`with_seeded_feed`](Self::with_seeded_feed) instead.
    #[must_use]
    pub fn with_feed(mut self, feed: Arc<dyn Feed>) -> Self {
        self.feed = Some((feed, FeedOrigin::Given));
        self
    }

    /// Hand the source a feed that holds the run's whole input: code
    /// publishes every unit before `run`, and nothing after. The source
    /// learns this as [`FeedOrigin::Seeded`], and may then list nothing into
    /// the feed and end the run once its units have settled. The rules
    /// `run` checks are those of [`with_feed`](Self::with_feed).
    ///
    /// A run that ends with [`ExitState::Completed`](super::ExitState) may
    /// have stopped before every unit settled. Keep a handle to the feed
    /// and read which units did not: on a `MemoryFeed`,
    /// [`unsettled`](crate::feed::memory::MemoryFeed::unsettled) and
    /// [`dead_letters`](crate::feed::memory::MemoryFeed::dead_letters).
    #[must_use]
    pub fn with_seeded_feed(mut self, feed: Arc<dyn Feed>) -> Self {
        self.feed = Some((feed, FeedOrigin::Seeded));
        self
    }

    /// Finish assembly into a [`PipelineRuntime`], for callers that need
    /// [`shutdown_handle`](PipelineRuntime::shutdown_handle) before a
    /// spawned `run` (tests, embedded pipelines). The I/O runtime moves
    /// into it, and `run` shuts it down once the source and the feed have
    /// closed, which can be after `run` returns.
    ///
    /// On an error, `into_runtime` closes the source and the feed and shuts
    /// the I/O runtime down before it returns the error. It waits for that at
    /// most 3s. A close still running then is logged at `WARN` and left to
    /// finish in the background. A panic in either `Drop` is logged at
    /// `ERROR`, and the error is still returned. A feed the caller keeps a
    /// handle to closes when the last handle drops.
    ///
    /// The close needs a thread of its own. If the system refuses it,
    /// `into_runtime` logs that at `WARN` and closes both itself, with no
    /// limit.
    ///
    /// # Errors
    ///
    /// - [`BuildError::MissingSink`] / [`BuildError::MissingChains`] when a
    ///   step was skipped.
    /// - [`BuildError::Config`] for a `lookups:` entry no
    ///   [`claim_lookup`](Self::claim_lookup) call claimed, naming the first
    ///   in name order.
    /// - [`BuildError::Config`] for a `stores:` entry that no section names
    ///   with `store:` and no [`claim_store`](Self::claim_store) call
    ///   claimed, naming the first in name order.
    /// - [`BuildError::Config`] for an installed sink whose `encoder:` block
    ///   no [`claim_encoder`](Self::claim_encoder) call claimed, naming the
    ///   first in install order. A sink the config declares and nothing
    ///   installed is named in a warning instead.
    /// - [`BuildError::Config`] for a `custom:` entry no
    ///   [`claim_custom`](Self::claim_custom) call claimed, naming the first
    ///   in name order.
    pub fn into_runtime<S: Source + 'static>(
        self,
        source: S,
    ) -> Result<PipelineRuntime<S>, BuildError> {
        // Bounds the close of a source and a feed that a build error leaves.
        self.into_runtime_on(source, &SystemClock)
    }

    /// [`into_runtime`](Self::into_runtime), timing the close after an error
    /// on `clock`.
    pub(super) fn into_runtime_on<S: Source + 'static>(
        mut self,
        source: S,
        clock: &dyn Clock,
    ) -> Result<PipelineRuntime<S>, BuildError> {
        let Resolved { chains, sink } = match self.resolve() {
            Ok(resolved) => resolved,
            Err(e) => {
                let feed = self.feed.map(|(feed, _)| feed);
                drop((self.assembled, self.chains, self.sinks));
                close_unstarted(source, feed, self.io, clock);
                return Err(e);
            }
        };
        let runtime = PipelineRuntime::new(
            self.config,
            source,
            chains,
            sink,
            self.budget,
            self.io,
            self.assembled,
        )
        .with_options(self.options);
        Ok(match self.feed {
            Some((feed, FeedOrigin::Seeded)) => runtime.with_seeded_feed(feed),
            Some((feed, _)) => runtime.with_feed(feed),
            None => runtime,
        })
    }

    /// Check that every step ran and every declared entry is used, and compose
    /// the installed sinks and the chain factory for the runtime.
    ///
    /// On an error `self` still holds the feed, so it does not drop here,
    /// where nothing bounds the drop.
    fn resolve(
        &mut self,
    ) -> Result<Resolved<impl FnMut(usize) -> Box<dyn RunnableChain> + Send + use<>>, BuildError>
    {
        if self.sinks.is_empty() {
            return Err(BuildError::MissingSink);
        }
        let mut factory = self.chains.take().ok_or(BuildError::MissingChains)?;
        if let Some(name) = self
            .claims
            .first_unclaimed(LOOKUPS, self.config.lookup_names())
        {
            return Err(SectionPath::at(section_entry(LOOKUPS, name))
                .error(
                    "declared, but nothing claimed it; build the table with code that \
                     calls Pipeline::claim_lookup, or remove the entry",
                )
                .into());
        }
        if let Some(name) = self
            .claims
            .first_unclaimed(STORES, self.config.store_names())
        {
            return Err(SectionPath::at(section_entry(STORES, name))
                .error(
                    "declared, but nothing used it; name it from a section with `store:`, \
                     claim it with Pipeline::claim_store, or remove the entry",
                )
                .into());
        }
        if let Some(name) = self
            .claims
            .first_unclaimed(CUSTOM, self.config.custom_names())
        {
            return Err(SectionPath::at(section_entry(CUSTOM, name))
                .error(
                    "declared, but nothing claimed it; read it with code that calls \
                     Pipeline::claim_custom, or remove the entry",
                )
                .into());
        }
        let with_encoder = self
            .sinks
            .iter()
            .map(|(name, _)| name.as_str())
            .filter(|name| {
                self.config
                    .sink_section(name)
                    .is_ok_and(|section| section.encoder().is_some())
            });
        if let Some(name) = self.claims.first_unclaimed(ENCODER, with_encoder) {
            return Err(
                SectionPath::at(format!("{}.encoder", self.config.sink_address(name)))
                    .error(
                        "declared, but nothing claimed it; a sink that writes a format of its own \
                     reads no `encoder:`, so remove the block, and a sink that writes a format \
                     crate's payload reads it through Pipeline::claim_encoder in the code that \
                     builds its encoder",
                    )
                    .into(),
            );
        }

        // Decompose the installed sinks into: the per-thread named queue set
        // (cloned into each ChainCtx), the introspection queues (the
        // backpressure resume gate spans every sink), and the drain/probe
        // hooks (composed into one of each for the runtime).
        let mut intro_queues = Vec::with_capacity(self.sinks.len());
        let mut drains = Vec::with_capacity(self.sinks.len());
        let mut readiness = Readiness {
            sinks: Vec::new(),
            wake: self.readiness_wake.clone(),
        };
        let mut checks = Vec::new();
        let mut named = Vec::with_capacity(self.sinks.len());
        for (sink_name, assembly) in std::mem::take(&mut self.sinks) {
            intro_queues.push(assembly.queues.clone());
            if let Some((check, metrics)) = assembly.check {
                checks.push(SinkCheck {
                    sink: sink_name.clone(),
                    check,
                    metrics,
                });
            }
            readiness.sinks.push(SinkReadiness {
                sink: sink_name.clone(),
                probe: assembly.probe,
                shards: assembly.shards,
            });
            named.push(
                SplitTarget::new(sink_name.clone(), assembly.queues, Arc::clone(&self.budget))
                    .with_chunk(assembly.chunk),
            );
            drains.push((sink_name, assembly.drain));
        }
        // A declared sink section whose name nothing installed can carry
        // framework blocks that no install-time resolution will ever read, the
        // one mismatch invisible to `add_sink_with`. (A *malformed* block is
        // already refused, at load or by `from_config`.)
        for config_name in self.config.sink_names() {
            if named.iter().any(|t| t.name == config_name) {
                continue;
            }
            let declared = self
                .config
                .sink_section(&config_name)
                .map(SinkSection::declared)
                .unwrap_or_default();
            if !declared.is_empty() {
                tracing::warn!(
                    sink = %config_name,
                    "config declares `{}` for this sink, but no sink was installed under \
                     that name, so nothing reads them (name mismatch between the config \
                     and add_sink)",
                    declared.join("`, `")
                );
            }
        }
        let mut named = named.into_iter();
        let first = named.next().ok_or(BuildError::MissingSink)?;
        let rest: Vec<SplitTarget> = named.collect();
        let name = self.config.pipeline.name.clone();
        // This wrapper is the factory the runtime drops before the sink
        // drain; the queue clones it captures die there.
        let chains = move |thread: usize| {
            let ctx = rest.iter().cloned().fold(
                ChainCtx::new(thread, name.clone(), first.clone()),
                ChainCtx::with_sink,
            );
            factory(ctx)
        };
        let sink = SinkRuntime {
            queues: intro_queues,
            drain: combine_drains(drains),
            readiness,
            checks,
            failures: self.sink_failures.clone(),
        };
        Ok(Resolved { chains, sink })
    }

    /// [`into_runtime`](Self::into_runtime) + [`PipelineRuntime::run`]:
    /// run the pipeline to completion, blocking until a shutdown signal
    /// drains it or a fatal error stops it. An error from either step closes
    /// the source and the feed as that step describes.
    ///
    /// # Errors
    ///
    /// [`PipelineError::Build`] as [`into_runtime`](Self::into_runtime), and
    /// [`PipelineError::Start`] as [`PipelineRuntime::run`]. A failure after
    /// the pipeline starts, a fatal error included, returns `Ok` with a
    /// failed [`ExitReport`]; [`ExitReport::ok`] turns it into an error.
    pub fn run<S: Source + 'static>(self, source: S) -> Result<ExitReport, PipelineError> {
        Ok(self.into_runtime(source)?.run()?)
    }
}

/// Install the metrics exporter, build the I/O runtime, and start the health
/// state, the admin server and the metrics upkeep on it, for a config
/// [`PipelineConfig::validate_at_start`] accepted.
pub(super) fn assemble(
    config: &PipelineConfig,
) -> Result<(MetricsHandle, tokio::runtime::Runtime, Assembled), BuildError> {
    let metrics = install_or_reuse(&metrics_settings(config))?;
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.pipeline.io_threads)
        .thread_name("spate-io")
        .enable_all()
        .build()?;
    let health = HealthState::assembling();
    let admin = start_admin(&io, config.admin.listen, &metrics, &health)
        .map_err(|(addr, source)| BuildError::AdminBind { addr, source })?;
    let upkeep = start_upkeep(&io, &metrics);
    Ok((
        metrics,
        io,
        Assembled {
            health,
            admin,
            upkeep,
        },
    ))
}

/// Compose per-sink drain hooks into one. Every sink drains concurrently under
/// the shared deadline and their reports are summed, so a multi-sink drain
/// respects one wall-clock budget instead of N sequential ones.
fn combine_drains(drains: Vec<(String, SinkDrainFn)>) -> SinkDrainFn {
    Box::new(move |deadline| {
        Box::pin(async move {
            let mut set = tokio::task::JoinSet::new();
            // A panicked drain's `JoinError` carries only its task id.
            let mut sinks: FastMap<tokio::task::Id, String> = FastMap::default();
            for (sink, drain) in drains {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "the set drops with the drain future, which aborts every sink's drain still running"
                )]
                let handle = set.spawn(drain(deadline));
                sinks.insert(handle.id(), sink);
            }
            let mut total = DrainReport::default();
            while let Some(res) = set.join_next().await {
                match res {
                    Ok(report) => {
                        total.flushed += report.flushed;
                        total.abandoned += report.abandoned;
                    }
                    // The panicked sink's counts are unknowable; its parked
                    // acks still fail on drop, so at-least-once holds. The
                    // report is incomplete and says so.
                    Err(e) => tracing::error!(
                        sink = sinks.get(&e.id()).map(tracing::field::display),
                        error = %e,
                        "a sink drain task panicked; its counts are missing \
                         from the drain report"
                    ),
                }
            }
            total
        })
    })
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test thread ends with the call it runs, or serves a stub until the test process exits"
)]
#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::clock::tokio::TestClock as IoTestClock;
    use crate::config::{ComponentConfig, FeedSection};
    use crate::error::SinkError;
    use crate::feed::memory::MemoryFeed;
    use crate::pipeline::ExitState;
    use crate::pipeline::fakes::{
        ChainMode, ChainShared, FakeChain, FakeSource, LaneSpec, Script, SourceLog, batches,
        null_sink, refusable_config, refused_at_load, test_config, test_options,
    };
    use crate::record::PartitionId;
    use crate::sink::{NullWriter, SealedBatch, SinkParts, SinkPoolConfig, test_chunk};
    use crate::source::LaneId;
    use bytesize::ByteSize;
    use serde_yaml::Value::Null;
    use spate_test::{HANG, wait_until};
    use std::sync::atomic::Ordering;
    use std::sync::{Mutex, mpsc};
    use std::time::Duration;

    /// Records each [`SinkMetricsCtx::meter`] the builder hands it.
    struct ProbeWriter {
        seen: Arc<Mutex<Vec<Option<crate::metrics::Meter>>>>,
    }
    impl crate::sink::ShardWriter for ProbeWriter {
        type Endpoint = ();
        fn attach_metrics(&mut self, cx: SinkMetricsCtx) {
            self.seen.lock().expect("probe lock").push(cx.meter);
        }
        async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
            Ok(())
        }
    }

    /// Claims the gauge `depth` in `attach_metrics`, as a connector would.
    struct ClaimingWriter {
        claimed: Option<crate::metrics::ClaimedGauge>,
    }
    impl crate::sink::ShardWriter for ClaimingWriter {
        type Endpoint = ();
        fn attach_metrics(&mut self, cx: SinkMetricsCtx) {
            let meter = cx.meter.as_ref().expect("a claiming sink gets a Meter");
            self.claimed = Some(meter.claim_gauge_or_shadow("depth", &[]));
        }
        async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
            Ok(())
        }
    }

    fn claiming_sink() -> SinkParts<ClaimingWriter> {
        SinkParts::new(
            "claiming",
            ClaimingWriter { claimed: None },
            vec![vec![()]],
            SinkPoolConfig::default(),
        )
    }

    /// A gauge a sink writer claims in `attach_metrics` on a series another
    /// live owner holds fails the build, as a framework handle set's collision
    /// does. The hook cannot return the error itself.
    #[test]
    fn a_sink_gauge_claimed_on_a_live_series_fails_the_build() {
        let name = test_config(1).pipeline.name;
        let cfg = || {
            let mut cfg = test_config(1);
            cfg.pipeline.name.clone_from(&name);
            cfg
        };
        let held = crate::metrics::Meter::for_component(
            "claiming",
            crate::metrics::MetricRole::Sink,
            name.clone(),
            "sink",
        )
        .expect("a Meter")
        .try_claim_gauge("depth", &[])
        .expect("free series");
        let collision = Pipeline::from_config(cfg())
            .expect("builder")
            .sink(claiming_sink())
            .expect_err("the writer's claim collides with the held gauge");
        let BuildError::Metrics(crate::metrics::MetricsError::DuplicateSeries(key)) = &collision
        else {
            panic!("expected a duplicate series, got {collision:?}");
        };
        assert!(key.starts_with("spate_claiming_sink_depth_|"), "{key}");

        drop(held);
        Pipeline::from_config(cfg())
            .expect("builder")
            .sink(claiming_sink())
            .expect("the writer claims the freed series");
    }

    fn fake_chain(
        shared: &Arc<ChainShared>,
        log: &Arc<Mutex<SourceLog>>,
    ) -> Box<dyn RunnableChain> {
        Box::new(FakeChain {
            shared: Arc::clone(shared),
            log: Arc::clone(log),
            mode: ChainMode::Ok,
            batches_seen: 0,
        })
    }

    /// An address another socket holds fails the build, naming the address,
    /// before any assembly work runs.
    #[test]
    fn a_taken_admin_address_fails_the_build() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = taken.local_addr().expect("local addr");
        let mut cfg = test_config(1);
        cfg.admin.listen = Some(addr);
        let err = Pipeline::from_config(cfg).expect_err("the address is taken");
        let BuildError::AdminBind { addr: named, .. } = &err else {
            panic!("expected BuildError::AdminBind, got {err:?}");
        };
        assert_eq!(*named, addr);
        assert!(
            err.to_string()
                .starts_with(&format!("admin.listen: cannot bind {addr}: ")),
            "{err}"
        );
    }

    /// Pins that `from_config` takes a `checkpoint.interval` or
    /// `checkpoint.drain_timeout` of a day, and one under its load-time
    /// floor.
    #[test]
    fn a_checkpoint_duration_at_a_day_or_under_its_floor_builds() {
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        type Set = fn(&mut PipelineConfig, Duration);
        let keys: [(&str, Set); 2] = [
            ("checkpoint.interval", |cfg, d| cfg.checkpoint.interval = d),
            ("checkpoint.drain_timeout", |cfg, d| {
                cfg.checkpoint.drain_timeout = d;
            }),
        ];
        for (key, set) in keys {
            for within in [DAY, Duration::from_nanos(1)] {
                let mut cfg = test_config(1);
                set(&mut cfg, within);
                if let Err(e) = Pipeline::from_config(cfg) {
                    panic!("{key} {within:?}: {e}");
                }
            }
        }
    }

    /// Pins that `from_config` refuses each value `validate` refuses, with the
    /// same text, before it binds the admin server. The address is taken, so
    /// a refusal after the bind would read as the bind failing. Regression
    /// for #1522, #1830 and #2486.
    #[test]
    fn a_value_refused_at_load_is_refused_at_build() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = taken.local_addr().expect("local addr");
        let cases = refused_at_load();
        assert!(!cases.is_empty(), "an empty list passes vacuously");
        for (case, set) in cases {
            let mut cfg = refusable_config();
            cfg.admin.listen = Some(addr);
            set(&mut cfg);
            let want = cfg.validate().expect_err(case).to_string();
            let err = Pipeline::from_config(cfg).map(drop).expect_err(case);
            assert!(matches!(err, BuildError::Config(_)), "{case}: {err:?}");
            assert_eq!(err.to_string(), want, "{case}");
        }
    }

    /// `admin.listen: none` builds with no server and no address.
    #[test]
    fn no_admin_address_builds_no_server() {
        let mut cfg = test_config(1);
        cfg.admin.listen = None;
        let pipeline = Pipeline::from_config(cfg).expect("builder");
        assert_eq!(pipeline.admin_addr(), None);
    }

    /// A pipeline dropped without running closes its admin server.
    #[test]
    fn a_dropped_pipeline_closes_its_admin_server() {
        let pipeline = Pipeline::from_config(test_config(1)).expect("builder");
        let addr = pipeline.admin_addr().expect("test_config listens");
        std::net::TcpStream::connect(addr).expect("the server takes connections");
        drop(pipeline);
        wait_until(HANG, "the admin port to refuse", || {
            std::net::TcpStream::connect(addr).is_err()
        });
    }

    #[test]
    fn missing_sink_then_missing_chains_error() {
        let (source, _shared, _script) = FakeSource::new();
        let p = Pipeline::from_config(test_config(1)).expect("builder");
        assert!(matches!(
            p.into_runtime(source).err(),
            Some(BuildError::MissingSink)
        ));

        let (source, _shared, _script) = FakeSource::new();
        let p = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(null_sink(1))
            .expect("sink");
        assert!(matches!(
            p.into_runtime(source).err(),
            Some(BuildError::MissingChains)
        ));
    }

    /// A pipeline over `test_config` that declares each of `names` as an `ip`
    /// lookup.
    fn with_lookups(names: &[&str]) -> Pipeline {
        let cfg = names.iter().fold(test_config(1), |cfg, name| {
            cfg.with_lookup(name, ComponentConfig::new("ip", serde_yaml::Value::Null))
        });
        Pipeline::from_config(cfg).expect("builder")
    }

    /// A claim hands out the declared entry, and an undeclared name is
    /// refused with the declared names, claimed nothing, every time.
    #[test]
    fn claim_lookup_hands_out_the_declared_entry() {
        let pipeline = with_lookups(&["geo"]);
        let geo = pipeline.claim_lookup("geo").expect("declared");
        assert_eq!(
            geo.path().invalid("url", "is required").to_string(),
            "lookups.geo.ip.url: is required"
        );
        for _ in 0..2 {
            let err = pipeline.claim_lookup("goe").expect_err("undeclared");
            assert!(matches!(err, BuildError::Config(_)), "{err:?}");
            assert_eq!(
                err.to_string(),
                "invalid configuration: no lookup named \"goe\" (configured: [\"geo\"])"
            );
        }
    }

    /// A second claim of one name is refused, so the table is built once.
    #[test]
    fn a_second_claim_of_a_lookup_is_refused() {
        let pipeline = with_lookups(&["geo"]);
        pipeline.claim_lookup("geo").expect("first claim");
        assert!(matches!(
            pipeline.claim_lookup("geo"),
            Err(BuildError::DuplicateLookup(name)) if name == "geo"
        ));
    }

    /// `into_runtime` refuses the first declared lookup in name order that
    /// nothing claimed, and starts once every one is claimed.
    #[test]
    fn into_runtime_refuses_an_unclaimed_lookup() {
        fn into_runtime(claimed: &[&str]) -> Result<(), BuildError> {
            let pipeline = with_lookups(&["geo", "asn"]);
            for name in claimed {
                pipeline.claim_lookup(name).expect("declared");
            }
            let (source, _shared, _script) = FakeSource::new();
            pipeline
                .sink(null_sink(1))
                .expect("sink")
                .chains(|_| unreachable!("into_runtime builds no chain"))
                .into_runtime(source)
                .map(drop)
        }
        for (claimed, want) in [(&[][..], "asn"), (&["asn"][..], "geo")] {
            let err = into_runtime(claimed).expect_err("an unclaimed lookup");
            assert!(matches!(err, BuildError::Config(_)), "{err:?}");
            assert!(
                err.to_string()
                    .starts_with(&format!("lookups.{want}: declared, but")),
                "{claimed:?}: {err}"
            );
        }
        into_runtime(&["asn", "geo"]).expect("every lookup claimed");
    }

    fn with_custom(entries: &[(&str, serde_yaml::Value)]) -> Pipeline {
        let cfg = entries.iter().fold(test_config(1), |cfg, (name, value)| {
            cfg.with_custom(name, value.clone())
        });
        Pipeline::from_config(cfg).expect("builder")
    }

    /// A claim decodes the declared entry, any number of times, and an
    /// undeclared name is refused with the declared names.
    #[test]
    fn claim_custom_decodes_the_declared_entry() {
        let pipeline = with_custom(&[("retries", serde_yaml::Value::from(3))]);
        for _ in 0..2 {
            assert_eq!(
                pipeline.claim_custom::<u32>("retries").expect("declared"),
                3
            );
        }
        let err = pipeline
            .claim_custom::<u32>("retires")
            .expect_err("undeclared");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid configuration: no custom entry named \"retires\" (configured: [\"retries\"])"
        );
    }

    /// `into_runtime` refuses the first declared custom entry in name order
    /// that nothing claimed, and starts once every one is claimed. A claim
    /// whose decode fails claims nothing.
    #[test]
    fn into_runtime_refuses_an_unclaimed_custom_entry() {
        fn into_runtime(claimed: &[&str]) -> Result<(), BuildError> {
            let pipeline = with_custom(&[
                ("retries", serde_yaml::Value::from(3)),
                ("mode", serde_yaml::Value::from("strict")),
            ]);
            pipeline
                .claim_custom::<u32>("mode")
                .expect_err("a string is no number");
            for name in claimed {
                pipeline
                    .claim_custom::<serde_yaml::Value>(name)
                    .expect("declared");
            }
            let (source, _shared, _script) = FakeSource::new();
            pipeline
                .sink(null_sink(1))
                .expect("sink")
                .chains(|_| unreachable!("into_runtime builds no chain"))
                .into_runtime(source)
                .map(drop)
        }
        for (claimed, want) in [(&[][..], "mode"), (&["mode"][..], "retries")] {
            let err = into_runtime(claimed).expect_err("an unclaimed entry");
            assert!(matches!(err, BuildError::Config(_)), "{err:?}");
            assert!(
                err.to_string()
                    .starts_with(&format!("custom.{want}: declared, but")),
                "{claimed:?}: {err}"
            );
        }
        into_runtime(&["mode", "retries"]).expect("every entry claimed");
    }

    /// A claim hands out a declared sink's encoder block, `None` for a sink
    /// that declares none, and refuses an undeclared sink with the declared
    /// names. A block can be claimed again.
    #[test]
    fn claim_encoder_hands_out_the_block_of_a_declared_sink() {
        let pipeline = Pipeline::from_config(test_config(1)).expect("builder");
        assert_eq!(pipeline.claim_encoder("default").expect("declared"), None);

        let cfg = test_config(1).with_encoder("default", ComponentConfig::new("lines", Null));
        let pipeline = Pipeline::from_config(cfg).expect("builder");
        for _ in 0..2 {
            let encoder = pipeline.claim_encoder("default").expect("declared");
            assert_eq!(
                encoder
                    .expect("a block")
                    .path()
                    .invalid("x", "y")
                    .to_string(),
                "sink.encoder.lines.x: y"
            );
        }
        let err = pipeline.claim_encoder("eu").expect_err("undeclared");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert!(err.to_string().contains("no sink named \"eu\""), "{err}");
    }

    /// A claimed encoder block carries the store it names, for the format
    /// to read with `store_of`.
    #[test]
    fn a_claimed_encoder_block_carries_its_store() {
        let cfg = test_config(1)
            .with_encoder(
                "default",
                ComponentConfig::new("lines", Null).with_store_name("sr"),
            )
            .with_store("sr", ComponentConfig::new("schema_registry", Null));
        let pipeline = Pipeline::from_config(cfg).expect("builder");
        let encoder = pipeline
            .claim_encoder("default")
            .expect("declared")
            .expect("a block");
        let store = encoder.store_of("schema_registry").expect("attached");
        assert_eq!(
            store.path().invalid("url", "is required").to_string(),
            "stores.sr.schema_registry.url: is required"
        );
    }

    /// `into_runtime` refuses the first installed sink, in install order,
    /// whose encoder block nothing claimed, so one sink's claim does not
    /// cover another's. It starts once each block is claimed.
    #[test]
    fn into_runtime_refuses_an_unclaimed_encoder_on_an_installed_sink() {
        fn into_runtime(cfg: PipelineConfig, claimed: &[&str]) -> Result<(), BuildError> {
            let names = cfg.sink_names();
            let mut pipeline = Pipeline::from_config(cfg).expect("builder");
            for name in claimed {
                pipeline.claim_encoder(name).expect("declared");
            }
            for name in ["hot", "cold"]
                .iter()
                .filter(|n| names.iter().any(|m| m == *n))
            {
                pipeline = pipeline.add_sink(*name, null_sink(1)).expect("installed");
            }
            if names == ["default"] {
                pipeline = pipeline.sink(null_sink(1)).expect("installed");
            }
            let (source, shared, _script) = FakeSource::new();
            let chain_shared = Arc::new(ChainShared::default());
            pipeline
                .chains(move |_| fake_chain(&chain_shared, &shared))
                .with_options(test_options())
                .into_runtime(source)
                .map(drop)
        }
        let two = || {
            let mut cfg = test_config(1);
            cfg.sink = None;
            cfg.sinks = Some(std::collections::BTreeMap::from([
                ("hot".to_owned(), fake_section("{}")),
                ("cold".to_owned(), fake_section("{}")),
            ]));
            cfg.with_encoder("hot", ComponentConfig::new("lines", Null))
                .with_encoder("cold", ComponentConfig::new("lines", Null))
        };
        for (claimed, want) in [
            (&[][..], "hot"),
            (&["hot"][..], "cold"),
            (&["cold"][..], "hot"),
        ] {
            let err = into_runtime(two(), claimed).expect_err("an unclaimed encoder");
            assert!(matches!(err, BuildError::Config(_)), "{err:?}");
            let text = err.to_string();
            assert!(
                text.starts_with(&format!(
                    "sinks.{want}.encoder: declared, but nothing claimed it"
                )),
                "{claimed:?}: {text}"
            );
            assert!(
                text.contains("reads no `encoder:`") && text.contains("Pipeline::claim_encoder"),
                "{text}"
            );
        }
        into_runtime(two(), &["hot", "cold"]).expect("every block claimed");

        let single = || test_config(1).with_encoder("default", ComponentConfig::new("lines", Null));
        let err = into_runtime(single(), &[]).expect_err("an unclaimed encoder");
        assert!(
            err.to_string().starts_with("sink.encoder: declared, but"),
            "{err}"
        );
        into_runtime(single(), &["default"]).expect("claimed");
    }

    /// A section assigned to the config after `with_store` gets its store
    /// from `Pipeline::from_config`.
    #[test]
    fn from_config_attaches_a_store_to_a_section_assigned_late() {
        let mut cfg = test_config(1).with_store("jobs", ComponentConfig::new("queue", Null));
        cfg.feed = Some(FeedSection::new(
            ComponentConfig::new("queue", Null).with_store_name("jobs"),
        ));
        let feed = cfg.feed.as_ref().expect("feed").backend();
        assert_eq!(feed.store(), None, "not attached before the build");
        let pipeline = Pipeline::from_config(cfg).expect("builder");
        let feed = pipeline.config().feed.as_ref().expect("feed").backend();
        assert_eq!(
            feed.store_of("queue")
                .expect("attached")
                .path()
                .invalid("x", "y")
                .to_string(),
            "stores.jobs.queue.x: y"
        );
    }

    /// A pipeline over `test_config` that declares each of `names` as a
    /// `kafka` store.
    fn with_stores(names: &[&str]) -> PipelineConfig {
        names.iter().fold(test_config(1), |cfg, name| {
            cfg.with_store(name, ComponentConfig::new("kafka", Null))
        })
    }

    /// A store claim hands out the declared store every time, and an
    /// undeclared name is refused with the declared names.
    #[test]
    fn claim_store_hands_out_the_declared_store() {
        let pipeline = Pipeline::from_config(with_stores(&["events"])).expect("builder");
        for _ in 0..2 {
            let events = pipeline.claim_store("events").expect("declared");
            assert_eq!(events.component_type(), "kafka");
        }
        let err = pipeline.claim_store("event").expect_err("undeclared");
        assert!(matches!(err, BuildError::Config(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "invalid configuration: no store named \"event\" (configured: [\"events\"])"
        );
    }

    /// `into_runtime` refuses the first store in name order that no section
    /// named and no code claimed. A store named from any one section, or
    /// claimed, is used. An unclaimed lookup is reported first.
    #[test]
    fn into_runtime_refuses_an_unused_store() {
        fn into_runtime(cfg: PipelineConfig, claimed: &[&str]) -> Result<(), BuildError> {
            let pipeline = Pipeline::from_config(cfg).expect("builder");
            for name in claimed {
                pipeline.claim_store(name).expect("declared");
            }
            let (source, _shared, _script) = FakeSource::new();
            pipeline
                .sink(null_sink(1))
                .expect("sink")
                .chains(|_| unreachable!("into_runtime builds no chain"))
                .into_runtime(source)
                .map(drop)
        }
        let unused = |cfg: PipelineConfig, claimed: &[&str]| {
            into_runtime(cfg, claimed)
                .expect_err("an unused store")
                .to_string()
        };
        assert!(
            unused(with_stores(&["geo", "asn"]), &[])
                .starts_with("stores.asn: declared, but nothing used it"),
        );
        assert!(unused(with_stores(&["geo", "asn"]), &["asn"]).starts_with("stores.geo: "));
        into_runtime(with_stores(&["geo", "asn"]), &["asn", "geo"]).expect("both claimed");

        let named = |section: &str| {
            let mut cfg = with_stores(&["events"]);
            let backend = || ComponentConfig::new("fake", Null).with_store_name("events");
            match section {
                "source" => cfg.source = backend(),
                "deserializer" => cfg.deserializer = Some(backend()),
                "sink" => cfg.sink = Some(SinkSection::new(backend())),
                "feed" => cfg.feed = Some(FeedSection::new(backend())),
                "encoder" => cfg = cfg.with_encoder("default", backend()),
                _ => unreachable!(),
            }
            cfg
        };
        for section in ["source", "deserializer", "sink", "feed", "encoder"] {
            let result = into_runtime(named(section), &[]);
            assert!(
                !matches!(&result, Err(e) if e.to_string().starts_with("stores.")),
                "{section}: {result:?}"
            );
        }

        let lookup_first =
            with_stores(&["events"]).with_lookup("geo", ComponentConfig::new("ip", Null));
        assert!(unused(lookup_first, &[]).starts_with("lookups.geo: "));
    }

    /// A claim counts in its own section only.
    #[test]
    fn a_claim_is_keyed_by_its_section() {
        let claims = Claims::default();
        assert!(claims.mark("a", "x"));
        assert!(!claims.mark("a", "x"));
        assert_eq!(claims.first_unclaimed("a", ["x"]), None);
        assert_eq!(claims.first_unclaimed("b", ["x"]), Some("x"));
    }

    /// The builder hands a sink writer one context whose `Meter` is scoped to
    /// the sink role and the declared `component_type`, and no `Meter` when
    /// the sink declares the author bucket `"custom"`.
    #[test]
    fn a_sink_writer_receives_one_context_scoped_to_the_sink_role() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let cfg = test_config(1);
        let name = cfg.pipeline.name.clone();
        let parts = SinkParts::new(
            "probe",
            ProbeWriter {
                seen: Arc::clone(&seen),
            },
            vec![vec![()]],
            SinkPoolConfig::default(),
        );
        let _pipeline = Pipeline::from_config(cfg)
            .expect("builder")
            .sink(parts)
            .expect("sink");
        let meter = {
            let mut seen = seen.lock().expect("probe lock");
            assert_eq!(seen.len(), 1, "attach_metrics runs once per writer");
            seen.pop()
                .flatten()
                .expect("a declared component_type scopes a Meter")
        };
        let rendered = crate::metrics::render_local(|| {
            meter.counter("probe_total", &[]).increment(1);
        });
        assert_eq!(
            spate_test::metric_value(
                &rendered,
                "spate_probe_sink_probe_total",
                &[
                    ("pipeline", name.as_str()),
                    ("component", "sink"),
                    ("component_type", "probe"),
                ],
            ),
            Some(1.0),
            "{rendered}"
        );

        let seen = Arc::new(Mutex::new(Vec::new()));
        let parts = SinkParts::new(
            "custom",
            ProbeWriter {
                seen: Arc::clone(&seen),
            },
            vec![vec![()]],
            SinkPoolConfig::default(),
        );
        let _pipeline = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(parts)
            .expect("sink");
        let seen = seen.lock().expect("probe lock");
        assert_eq!(seen.len(), 1, "attach_metrics runs once per writer");
        assert!(seen[0].is_none(), "the `custom` type gets no Meter");
    }

    #[test]
    fn duplicate_sink_name_errors() {
        // A second bare `.sink()` collides on the reserved "default" name.
        let p = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(null_sink(1))
            .expect("first sink");
        assert!(matches!(
            p.sink(null_sink(1)).err(),
            Some(BuildError::DuplicateSinkName(name)) if name == "default"
        ));

        // The same explicit name twice also collides.
        let p = Pipeline::from_config(test_config(1))
            .expect("builder")
            .add_sink("a", null_sink(1))
            .expect("first");
        assert!(matches!(
            p.add_sink("a", null_sink(1)).err(),
            Some(BuildError::DuplicateSinkName(name)) if name == "a"
        ));
    }

    #[test]
    fn distinct_named_sinks_install() {
        Pipeline::from_config(test_config(1))
            .expect("builder")
            .add_sink("a", null_sink(1))
            .expect("first")
            .add_sink("b", null_sink(2))
            .expect("second install with a distinct name");
    }

    /// Two *live* pipelines with the same pipeline and sink name would resolve
    /// the same `spate_sink_*` and `spate_queue_*` gauge series. The second's
    /// `add_sink` must refuse; those gauges cannot be shared, and letting both
    /// through leaves each overwriting the other's readings.
    ///
    /// A pipeline rebuilt *sequentially* (the supported way to replace one in
    /// a process) is fine. The first's claim frees when it is dropped, so the
    /// rebuild re-owns the series. Only overlap collides.
    #[test]
    fn two_live_pipelines_on_one_name_collide_but_sequential_reuse_is_fine() {
        let named = || {
            let mut cfg = test_config(1);
            cfg.pipeline.name = "shared-name".into();
            cfg
        };

        // First pipeline, held alive across the second's build.
        let first = Pipeline::from_config(named())
            .expect("builder")
            .sink(null_sink(2))
            .expect("first pipeline claims the sink series");

        let collision = Pipeline::from_config(named())
            .expect("builder")
            .sink(null_sink(2))
            .expect_err("a second live pipeline on the same name must fail on the series claim");
        let BuildError::Metrics(inner @ crate::metrics::MetricsError::DuplicateSeries(series)) =
            &collision
        else {
            panic!("expected a duplicate series, got {collision:?}");
        };
        assert!(series.contains("spate_"), "{series}");
        assert_eq!(collision.to_string(), inner.to_string());

        // Drop the first, freeing its claims, and rebuild: the series is
        // available again.
        drop(first);
        Pipeline::from_config(named())
            .expect("builder")
            .sink(null_sink(2))
            .expect("sequential rebuild re-owns the freed series");
    }

    #[test]
    fn reserved_and_empty_sink_names_error() {
        // "sink" is the default sink's metric label; installing a sink under
        // that name would silently merge the two series.
        let p = Pipeline::from_config(test_config(1)).expect("builder");
        assert!(matches!(
            p.add_sink("sink", null_sink(1)).err(),
            Some(BuildError::Sink(msg)) if msg.contains("reserved")
        ));

        let p = Pipeline::from_config(test_config(1)).expect("builder");
        assert!(matches!(
            p.add_sink("", null_sink(1)).err(),
            Some(BuildError::Sink(msg)) if msg == "sink name must not be empty"
        ));
    }

    #[test]
    fn bad_topologies_error_instead_of_panicking() {
        let p = Pipeline::from_config(test_config(1)).expect("builder");
        let empty = SinkParts::new("null", NullWriter, Vec::new(), SinkPoolConfig::default());
        assert!(matches!(p.sink(empty).err(), Some(BuildError::Sink(_))));

        let p = Pipeline::from_config(test_config(1)).expect("builder");
        let ragged = SinkParts::new(
            "null",
            NullWriter,
            vec![vec![()], vec![]],
            SinkPoolConfig::default(),
        );
        assert!(matches!(p.sink(ragged).err(), Some(BuildError::Sink(_))));

        let p = Pipeline::from_config(test_config(1)).expect("builder");
        let bad_labels = SinkParts::new(
            "null",
            NullWriter,
            vec![vec![()]],
            SinkPoolConfig::default(),
        )
        .with_replica_labels(vec![vec!["a".into(), "b".into()]]);
        assert!(matches!(
            p.sink(bad_labels).err(),
            Some(BuildError::Sink(msg))
                if msg == "replica_labels shape [2] does not match the endpoint topology [1]"
        ));
    }

    #[tokio::test]
    async fn from_config_inside_async_context_errors() {
        assert!(matches!(
            Pipeline::from_config(test_config(1)).err(),
            Some(BuildError::AsyncContext)
        ));
    }

    /// The chain factory sees every thread index exactly once, with the
    /// pipeline name from the config, and the assembled pipeline runs to a
    /// clean `Completed` through the real `SinkPool`. This guards `ChainCtx`
    /// coverage and end-to-end assembly, not drop ordering. Drain containment
    /// (`sink/worker.rs`) turns a leaked `ShardQueues` clone into a bounded
    /// abandon rather than an unbounded hang, so completion here does not
    /// imply clean drop ordering. The drop-ordering and at-least-once contract
    /// is covered where it can still fail observably: the whole-assembly test
    /// in `spate-test`'s `tests/bundle.rs`, which routes real data through
    /// `ctx.queues` and asserts the watermark only advances past the last
    /// record after a durable write.
    #[test]
    fn chain_ctx_covers_every_thread_and_run_completes() {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(&[0..10, 10..20]),
            }]));
        let chain_shared = Arc::new(ChainShared::default());
        let seen_threads: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));

        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);
        let seen = Arc::clone(&seen_threads);
        let config = test_config(2);
        let pipeline_name = config.pipeline.name.clone();
        let runtime = Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(1))
            .expect("sink")
            .chains(move |ctx| {
                assert_eq!(ctx.pipeline, pipeline_name);
                seen.lock().unwrap().push(ctx.thread);
                fake_chain(&cs, &log)
            })
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");

        let shutdown = runtime.shutdown_handle();
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "payloads consumed", || {
            chain_shared.consumed.load(Ordering::Relaxed) == 20
        });
        shutdown.trigger();
        let report = join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);

        let mut threads = seen_threads.lock().unwrap().clone();
        threads.sort_unstable();
        assert_eq!(threads, vec![0, 1], "one ChainCtx per pipeline thread");
    }

    /// Pins that `Pipeline::with_feed` and `Pipeline::with_seeded_feed` reach the
    /// source as `Given` and `Seeded`.
    #[test]
    fn each_feed_setter_hands_the_source_its_origin() {
        type Setter = fn(Pipeline, Arc<dyn Feed>) -> Pipeline;
        let setters: [(Setter, FeedOrigin); 2] = [
            (Pipeline::with_feed, FeedOrigin::Given),
            (Pipeline::with_seeded_feed, FeedOrigin::Seeded),
        ];
        for (set, origin) in setters {
            let (source, shared, script) = FakeSource::new();
            shared.lock().unwrap().accept_feed = true;
            script.lock().unwrap().push_back(Script::Drained);
            let chain_shared = Arc::new(ChainShared::default());
            let log = Arc::clone(&shared);
            let mut config = test_config(1);
            config.feed = Some(serde_yaml::from_str("memory: {}").expect("section"));
            let pipeline = Pipeline::from_config(config)
                .expect("builder")
                .sink(null_sink(1))
                .expect("sink")
                .chains(move |_ctx| fake_chain(&chain_shared, &log))
                .with_options(test_options());
            let report = set(pipeline, Arc::new(MemoryFeed::new()))
                .run(source)
                .expect("run");
            assert_eq!(report.state, ExitState::Completed);
            assert_eq!(shared.lock().unwrap().feed_origin, Some(origin));
        }
    }

    /// A sink section for the `fake` backend with the framework `blocks`
    /// beside it, as a YAML file would give it.
    fn fake_section(blocks: &str) -> SinkSection {
        let mut keys: serde_yaml::Mapping = serde_yaml::from_str(blocks).expect("blocks yaml");
        keys.insert("fake".into(), serde_yaml::Value::Null);
        serde_yaml::from_value(serde_yaml::Value::Mapping(keys)).expect("a sink section")
    }

    /// A sink section assigned to the config in code carries no label, and
    /// its `chunk:` errors still name the sink, from `validate`, from
    /// `SinkOptions::resolve` and at build.
    #[test]
    fn a_chunk_mistake_names_a_sink_assigned_in_code() {
        use crate::config::{PipelineConfig, PipelineSection, YamlValue};
        let memory = || ComponentConfig::new("memory", YamlValue::Mapping(Default::default()));
        let zero = || fake_section("chunk: { target_bytes: 0 }");
        let base = || {
            let mut config = PipelineConfig::new(PipelineSection::new("demo"), memory(), memory());
            // The default `0.0.0.0:9090` would be bound at build.
            config.admin.listen = None;
            config
        };
        let mut multi = base();
        multi.sink = None;
        multi.sinks = Some(std::collections::BTreeMap::from([(
            "eu".to_owned(),
            zero(),
        )]));
        let mut single = base();
        single.sink = Some(zero());
        for (config, name, want) in [
            (multi, "eu", "sinks.eu.chunk.target_bytes"),
            (single, "default", "sink.chunk.target_bytes"),
        ] {
            let want = format!("{want}: must be greater than zero");
            assert_eq!(config.validate().expect_err("refused").to_string(), want);
            let resolved = SinkOptions::default()
                .resolve(&config, name, SinkPoolConfig::default())
                .map(drop)
                .expect_err("refused by resolve");
            assert_eq!(resolved.to_string(), want);
            let built = Pipeline::from_config(config)
                .map(drop)
                .expect_err("refused at build");
            assert_eq!(built.to_string(), want);
        }
    }

    /// A `chunk:` mistake on a `sinks:` entry reads the same whether config
    /// load, `SinkOptions::resolve` or the builder catches it, and on the
    /// `sink:` form names the section.
    #[test]
    fn a_chunk_mistake_reads_the_same_at_load_and_at_build() {
        use crate::config::{PipelineConfig, PipelineSection, YamlValue};
        use std::collections::BTreeMap;
        let load = |sinks: &str| {
            let yaml = format!("pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\n{sinks}");
            PipelineConfig::from_str(&yaml)
                .expect_err("refused at load")
                .to_string()
        };
        let in_code = |body: &str| {
            let cfg = PipelineConfig::new_multi_sink(
                PipelineSection::new("demo"),
                ComponentConfig::new("memory", YamlValue::Mapping(Default::default())),
                BTreeMap::from([(
                    "eu".to_owned(),
                    ComponentConfig::new("fake", YamlValue::Null),
                )]),
            );
            let mut cfg = cfg;
            cfg.admin.listen = None;
            cfg.sinks = Some(BTreeMap::from([("eu".to_owned(), fake_section(body))]));
            let resolved = SinkOptions::default()
                .resolve(&cfg, "eu", SinkPoolConfig::default())
                .map(drop)
                .expect_err("refused by resolve")
                .to_string();
            let built = Pipeline::from_config(cfg)
                .map(drop)
                .expect_err("refused at build")
                .to_string();
            (resolved, built)
        };
        for (body, want) in [
            (
                "chunk: { target_bytes: 0 }",
                "sinks.eu.chunk.target_bytes: must be greater than zero",
            ),
            (
                "chunk: { bogus: 1 }",
                "sinks.eu.chunk.bogus: unknown field `bogus`, expected `target_bytes` or \
                 `encode_policy`",
            ),
        ] {
            assert_eq!(
                load(&format!("sinks:\n  eu: {{ fake: {{}}, {body} }}\n")),
                want
            );
            let (resolved, built) = in_code(body);
            assert_eq!(resolved, want);
            assert_eq!(built, want);
        }
        assert_eq!(
            load("sink: { fake: {}, chunk: { target_bytes: 0 } }\n"),
            "sink.chunk.target_bytes: must be greater than zero"
        );
    }

    #[test]
    fn yaml_and_programmatic_chunk_on_one_sink_collide() {
        // Decl-once: setting the YAML `chunk:` block AND `SinkOptions::with_chunk`
        // on the same sink is a config error, not a silent override.
        let mut config = test_config(1);
        config.sink = Some(fake_section("chunk: { target_bytes: 128KiB }"));
        let err = Pipeline::from_config(config)
            .expect("builder")
            .sink_with(
                null_sink(1),
                SinkOptions::default().with_chunk(ChunkConfig::default()),
            )
            .err();
        assert!(
            matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if m.contains("exactly one place")),
            "{err:?}"
        );
    }

    #[test]
    fn programmatic_zero_target_bytes_is_rejected_at_install() {
        let err = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink_with(
                null_sink(1),
                SinkOptions::default().with_chunk(ChunkConfig {
                    target_bytes: 0,
                    encode_policy: crate::error::ErrorPolicy::Skip,
                }),
            )
            .err();
        assert!(
            matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if m.contains("chunk.target_bytes")),
            "{err:?}"
        );
    }

    /// Pins that a pool built in code is held to `SinkPoolConfig::validate`
    /// when the builder installs it, naming the sink and the key.
    #[test]
    fn programmatic_invalid_pool_is_rejected_at_install() {
        let pool = |mutate: fn(&mut SinkPoolConfig)| {
            let mut pool = SinkPoolConfig::default();
            mutate(&mut pool);
            pool
        };
        let cases = [
            (
                pool(|c| c.batch.max_rows = 0),
                "batch.max_rows: must be at least 1",
            ),
            (
                pool(|c| c.inflight.max_per_shard = 0),
                "inflight.max_per_shard: must be at least 1",
            ),
            (
                pool(|c| c.batch.max_bytes = ByteSize::b(0)),
                "batch.max_bytes: must be greater than zero",
            ),
            (
                pool(|c| c.retry.initial = Duration::ZERO),
                "retry.initial: must be greater than zero",
            ),
            (
                pool(|c| c.retry.max = Duration::ZERO),
                "retry.max: must be greater than zero",
            ),
            (
                pool(|c| c.breaker.open_for = Duration::ZERO),
                "breaker.open_for: must be from 1ns to 1year; found 0s",
            ),
            (
                pool(|c| c.breaker.failure_threshold = 0),
                "breaker.failure_threshold: must be at least 1",
            ),
        ];
        for (pool, key) in cases {
            let sink = SinkParts::new("null", NullWriter, vec![vec![()]], pool);
            let err = Pipeline::from_config(test_config(1))
                .expect("builder")
                .sink(sink)
                .err();
            let want = format!("sink: {key}");
            assert!(
                matches!(&err, Some(BuildError::Config(ConfigError::Validation(m))) if *m == want),
                "{err:?}"
            );
        }
        // A named sink installed beside the `sink:` form reads as a `sinks:`
        // entry.
        let sink = SinkParts::new(
            "null",
            NullWriter,
            vec![vec![()]],
            pool(|c| c.batch.max_rows = 0),
        );
        let err = Pipeline::from_config(test_config(1))
            .expect("builder")
            .add_sink_with("eu", sink, SinkOptions::default())
            .err();
        assert!(
            matches!(
                &err,
                Some(BuildError::Config(ConfigError::Validation(m)))
                    if m == "sinks.eu: batch.max_rows: must be at least 1"
            ),
            "{err:?}"
        );
    }

    /// Pins that an invalid pool fails before the builder claims any metric
    /// series. A live pipeline already owns the sink's series, and the
    /// rejected install still reports the pool error.
    #[test]
    fn an_invalid_pool_is_rejected_before_its_series_are_claimed() {
        let named = || {
            let mut cfg = test_config(1);
            cfg.pipeline.name = "pool-check-order".into();
            cfg
        };
        let _live = Pipeline::from_config(named())
            .expect("builder")
            .sink(null_sink(1))
            .expect("the live pipeline claims the sink series");
        let mut pool = SinkPoolConfig::default();
        pool.batch.max_rows = 0;
        let sink = SinkParts::new("null", NullWriter, vec![vec![()]], pool);
        let err = Pipeline::from_config(named())
            .expect("builder")
            .sink(sink)
            .err();
        assert!(
            matches!(
                &err,
                Some(BuildError::Config(ConfigError::Validation(m)))
                    if m == "sink: batch.max_rows: must be at least 1"
            ),
            "{err:?}"
        );
    }

    #[test]
    fn each_split_branch_resolves_its_own_chunk() {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(&[0..1, 1..2]),
            }]));

        let mut config = test_config(1);
        config.sink = None;
        let mut sinks = std::collections::BTreeMap::new();
        sinks.insert(
            "a".to_string(),
            fake_section("chunk: { target_bytes: 128KiB }"),
        );
        sinks.insert(
            "b".to_string(),
            fake_section("chunk: { target_bytes: 512KiB }"),
        );
        config.sinks = Some(sinks);

        let captured: Arc<Mutex<Vec<(usize, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = Arc::clone(&captured);
        let chain_shared = Arc::new(ChainShared::default());
        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);
        let runtime = Pipeline::from_config(config)
            .expect("builder")
            .add_sink("a", null_sink(1))
            .expect("sink a")
            .add_sink("b", null_sink(1))
            .expect("sink b")
            .chains(move |ctx| {
                cap.lock().unwrap().push((
                    ctx.sink("a").chunk.target_bytes,
                    ctx.sink("b").chunk.target_bytes,
                ));
                fake_chain(&cs, &log)
            })
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");

        let shutdown = runtime.shutdown_handle();
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "chain factory ran", || {
            !captured.lock().unwrap().is_empty()
        });
        shutdown.trigger();
        let _ = join.join().unwrap();

        assert_eq!(
            captured.lock().unwrap()[0],
            (128 * 1024, 512 * 1024),
            "each branch resolves its own per-sink chunk"
        );
    }

    /// A [`FrameCodec`](crate::sink::FrameCodec) that writes a fixed prefix
    /// before the chunk.
    struct PrefixCodec {
        prefix: &'static [u8],
        out: Vec<u8>,
    }

    impl crate::sink::FrameCodec for PrefixCodec {
        fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
            self.out.clear();
            self.out.extend_from_slice(self.prefix);
            self.out.extend_from_slice(chunk);
            Ok(&self.out)
        }
    }

    fn prefix_codec(prefix: &'static [u8]) -> crate::sink::FrameCodecFactory {
        crate::sink::FrameCodecFactory::new(move || {
            Box::new(PrefixCodec {
                prefix,
                out: Vec::new(),
            })
        })
    }

    /// The codec a sink's parts carry reaches that sink's queues in every
    /// chain, and no other sink's.
    #[test]
    fn each_sinks_frame_codec_reaches_every_chain() {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(&[0..1, 1..2]),
            }]));

        let config = test_config(2);
        type Coded = Option<Vec<u8>>;
        let captured: Arc<Mutex<Vec<(Coded, Coded)>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = Arc::clone(&captured);
        let chain_shared = Arc::new(ChainShared::default());
        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);
        let code = |ctx: &ChainCtx, sink: &str| -> Coded {
            let mut codec = ctx.sink(sink).queues.new_frame_codec()?;
            Some(codec.encode_frame(b"probe").expect("prefix codec").to_vec())
        };
        let runtime = Pipeline::from_config(config)
            .expect("builder")
            .add_sink("a", null_sink(1).with_frame_codec(prefix_codec(b"A:")))
            .expect("sink a")
            .add_sink("b", null_sink(1).with_frame_codec(prefix_codec(b"B:")))
            .expect("sink b")
            .chains(move |ctx| {
                cap.lock().unwrap().push((code(&ctx, "a"), code(&ctx, "b")));
                fake_chain(&cs, &log)
            })
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");

        let shutdown = runtime.shutdown_handle();
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "every chain factory ran", || {
            captured.lock().unwrap().len() == 2
        });
        shutdown.trigger();
        let _ = join.join().unwrap();

        let captured = captured.lock().unwrap();
        for (thread, coded) in captured.iter().enumerate() {
            assert_eq!(
                coded,
                &(Some(b"A:probe".to_vec()), Some(b"B:probe".to_vec())),
                "chain {thread} codes each sink with that sink's codec"
            );
        }
    }

    /// Drive a capture of `ctx.chunk()` through a full assembly, shared by
    /// the YAML-block and `with_chunk` propagation tests below.
    fn captured_default_chunk(
        build: impl FnOnce(Pipeline) -> Result<Pipeline, BuildError>,
        config: PipelineConfig,
    ) -> usize {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(&[0..1, 1..2]),
            }]));
        let captured: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = Arc::clone(&captured);
        let chain_shared = Arc::new(ChainShared::default());
        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);
        let runtime = build(Pipeline::from_config(config).expect("builder"))
            .expect("sink install")
            .chains(move |ctx| {
                cap.lock().unwrap().push(ctx.chunk().target_bytes);
                fake_chain(&cs, &log)
            })
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");

        let shutdown = runtime.shutdown_handle();
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "chain factory ran", || {
            !captured.lock().unwrap().is_empty()
        });
        shutdown.trigger();
        let _ = join.join().unwrap();
        let captured = captured.lock().unwrap();
        captured[0]
    }

    #[test]
    fn default_sink_yaml_chunk_reaches_ctx_chunk() {
        // The headline single-sink path: `sink.chunk` must arrive at
        // the chain factory via `ctx.chunk()`, not silently stay the default.
        let mut config = test_config(1);
        config.sink = Some(fake_section("chunk: { target_bytes: 128KiB }"));
        let bytes = captured_default_chunk(|p| p.sink(null_sink(1)), config);
        assert_eq!(bytes, 128 * 1024, "YAML chunk block reaches ctx.chunk()");
    }

    #[test]
    fn with_chunk_reaches_ctx_chunk() {
        let bytes = captured_default_chunk(
            |p| {
                p.sink_with(
                    null_sink(1),
                    SinkOptions::default().with_chunk(ChunkConfig {
                        target_bytes: 96 * 1024,
                        encode_policy: crate::error::ErrorPolicy::Skip,
                    }),
                )
            },
            test_config(1),
        );
        assert_eq!(bytes, 96 * 1024, "with_chunk reaches ctx.chunk()");
    }

    /// The slot count of the queues installed for the sink `name`.
    fn installed_capacity(p: &Pipeline, name: &str) -> usize {
        let (_, assembly) = p.sinks.iter().find(|(n, _)| n == name).expect("installed");
        assembly.queues.capacity()
    }

    /// The message of a config error from installing `options` on the default
    /// sink of `config`.
    fn install_error(config: PipelineConfig, options: SinkOptions) -> String {
        match Pipeline::from_config(config)
            .expect("builder")
            .sink_with(null_sink(1), options)
        {
            Err(BuildError::Config(e)) => e.to_string(),
            Err(other) => panic!("not a config error: {other:?}"),
            Ok(_) => panic!("installed"),
        }
    }

    fn chunk_of(target_bytes: usize) -> ChunkConfig {
        ChunkConfig {
            target_bytes,
            encode_policy: crate::error::ErrorPolicy::Skip,
        }
    }

    /// A sink target over `shards` queues with a chunk of `target_bytes`.
    fn target(
        name: &str,
        shards: usize,
        target_bytes: usize,
        budget: &Arc<InflightBudget>,
    ) -> SplitTarget {
        let (queues, _receivers) = shard_queues(shards, 1);
        SplitTarget::new(name.to_string(), queues, Arc::clone(budget))
            .with_chunk(chunk_of(target_bytes))
    }

    /// `new` takes the single-sink handles from the first target, and
    /// `with_sink` adds a target `sink` resolves without replacing them.
    #[test]
    fn chain_ctx_new_resolves_first_and_named_sinks() {
        let budget = Arc::new(InflightBudget::new());
        let other_budget = Arc::new(InflightBudget::new());
        let ctx = ChainCtx::new(3, "p", target("a", 1, 100, &budget)).with_sink(target(
            "b",
            2,
            200,
            &other_budget,
        ));

        assert_eq!(ctx.thread, 3);
        assert_eq!(ctx.pipeline, "p");
        assert_eq!(ctx.queues.num_shards(), 1);
        assert_eq!(ctx.chunk().target_bytes, 100);
        assert!(Arc::ptr_eq(&ctx.budget, &budget));
        let a = ctx.sink("a");
        assert_eq!((a.queues.num_shards(), a.chunk.target_bytes), (1, 100));
        let b = ctx.sink("b");
        assert_eq!((b.queues.num_shards(), b.chunk.target_bytes), (2, 200));
        assert!(Arc::ptr_eq(&b.budget, &other_budget));
    }

    #[test]
    #[should_panic(expected = "a sink named \"a\" was already added")]
    fn chain_ctx_with_sink_refuses_a_duplicate_name() {
        let budget = Arc::new(InflightBudget::new());
        let _ = ChainCtx::new(0, "p", target("a", 1, 100, &budget))
            .with_sink(target("a", 2, 200, &budget));
    }

    /// The YAML `queue:` block reaches the installed queues, sized from the
    /// sink's own chunk: 2 MiB of 128 KiB chunks is 16 slots, which neither
    /// the default (8) nor the default chunk (32) gives.
    #[test]
    fn the_yaml_queue_sizes_the_installed_queues_from_the_sink_chunk() {
        let mut config = test_config(1);
        config.sink = Some(fake_section(
            "queue: { max_bytes: 2MiB }\nchunk: { target_bytes: 128KiB }",
        ));
        let p = Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(2))
            .expect("installed");
        assert_eq!(installed_capacity(&p, "default"), 16);
    }

    /// Pins that a sink with no `queue:` keeps 8 slots whatever its chunk size.
    #[test]
    fn an_unset_queue_keeps_eight_slots() {
        let mut config = test_config(1);
        config.sink = Some(fake_section("chunk: { target_bytes: 1MiB }"));
        let p = Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(1))
            .expect("installed");
        assert_eq!(installed_capacity(&p, "default"), 8);
    }

    /// A queue set in code meets the same bounds as one in YAML.
    #[test]
    fn a_queue_set_in_code_is_bounded_at_install() {
        let too_many = (tokio::sync::Semaphore::MAX_PERMITS as u64) + 1;
        for (bytes, want) in [
            (0, "sink.queue.max_bytes: must be greater than zero"),
            (too_many, "sink.queue.max_bytes: makes "),
        ] {
            let options = SinkOptions::default()
                .with_chunk(chunk_of(1))
                .with_queue(QueueSection::new(bytes));
            let err = install_error(test_config(1), options);
            assert!(err.starts_with(want), "{bytes}: {err}");
        }
    }

    /// A zero chunk set in code is refused before the queue divides by it.
    #[test]
    fn a_zero_chunk_with_a_queue_is_refused_not_a_panic() {
        let options = SinkOptions::default()
            .with_chunk(chunk_of(0))
            .with_queue(QueueSection::new(1024 * 1024));
        assert_eq!(
            install_error(test_config(1), options),
            "invalid configuration: sink: chunk.target_bytes: must be greater than zero"
        );
    }

    /// Each framework key is taken from one place: YAML and `SinkOptions`
    /// together on one sink are refused, naming the sink and the key.
    #[test]
    fn each_key_set_in_yaml_and_in_code_collides() {
        let cases: [(&str, SinkOptions); 5] = [
            (
                "queue: { max_bytes: 1MiB }",
                SinkOptions::default().with_queue(QueueSection::new(1024 * 1024)),
            ),
            (
                "batch: {}",
                SinkOptions::default().with_batch(BatchSection::default()),
            ),
            (
                "inflight: {}",
                SinkOptions::default().with_inflight(InflightSection::default()),
            ),
            (
                "retry: {}",
                SinkOptions::default().with_retry(RetrySection::default()),
            ),
            (
                "breaker: {}",
                SinkOptions::default().with_breaker(BreakerSection::default()),
            ),
        ];
        for (block, options) in cases {
            let key = block.split(':').next().expect("key");
            let mut config = test_config(1);
            config.sink = Some(fake_section(block));
            assert_eq!(
                install_error(config, options),
                format!(
                    "invalid configuration: sink: set `{key}` in exactly one place, the YAML `{key}:` block or \
                     `SinkOptions::with_{key}`, not both"
                )
            );
        }
    }

    /// A pool resolved for the default sink of a config whose section holds
    /// `blocks`, over `base`.
    fn resolve_pool(
        blocks: &str,
        options: &SinkOptions,
        base: SinkPoolConfig,
    ) -> Result<SinkPoolConfig, String> {
        let mut config = test_config(1);
        config.sink = Some(fake_section(blocks));
        options
            .resolve(&config, "default", base)
            .map(|r| r.pool)
            .map_err(|e| e.to_string())
    }

    /// A YAML pool block overlays the connector's base field by field, and a
    /// block set in code replaces it whole.
    #[test]
    fn a_yaml_pool_block_overlays_the_base_and_code_replaces_it() {
        let mut base = SinkPoolConfig::default();
        base.batch.max_bytes = ByteSize::b(1_000_001);
        base.retry.max_attempts = 5;
        base.breaker.failure_threshold = 9;
        base.inflight.max_per_shard = 6;
        let none = SinkOptions::default();

        let pool = resolve_pool(
            "batch: { max_rows: 7 }\nretry: { initial: 1ms }\nbreaker: { open_for: 2s }",
            &none,
            base,
        )
        .expect("resolves");
        assert_eq!(
            (pool.batch.max_rows, pool.batch.max_bytes),
            (7, ByteSize::b(1_000_001))
        );
        assert_eq!(
            (pool.retry.initial, pool.retry.max_attempts),
            (Duration::from_millis(1), 5)
        );
        assert_eq!(
            (pool.breaker.open_for, pool.breaker.failure_threshold),
            (Duration::from_secs(2), 9)
        );
        assert_eq!(pool.inflight.max_per_shard, 6);

        let code = SinkOptions::default().with_batch(BatchSection::default());
        let pool = resolve_pool("{}", &code, base).expect("resolves");
        assert_eq!(pool.batch, BatchSection::default());
    }

    /// An overlay block is decoded with its path, and the merged pool is held
    /// to `SinkPoolConfig::validate`.
    #[test]
    fn a_bad_yaml_pool_block_is_refused_at_install() {
        let none = SinkOptions::default();
        let base = SinkPoolConfig::default();
        let err = resolve_pool("batch: { max_rowz: 1 }", &none, base).unwrap_err();
        assert!(
            err.starts_with("sink.batch.max_rowz: unknown field"),
            "{err}"
        );
        let err = resolve_pool("inflight: { max_per_shard: 0 }", &none, base).unwrap_err();
        assert!(
            err.starts_with("invalid configuration: sink: inflight.max_per_shard"),
            "{err}"
        );
        let err = resolve_pool("retry: { max: 50ms }", &none, base).unwrap_err();
        assert!(
            err.starts_with("invalid configuration: sink: retry.initial"),
            "{err}"
        );
    }

    /// `with_sink_clock` gives an installed sink's pool its clock: a drain of a
    /// day abandons a held write once that clock passes the day.
    #[test]
    fn a_sink_drains_on_the_clock_the_builder_is_given() {
        struct HeldWriter;
        impl crate::sink::ShardWriter for HeldWriter {
            type Endpoint = ();
            async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
                std::future::pending().await
            }
        }
        use crate::clock::tokio::Clock as _;
        let day = Duration::from_secs(24 * 60 * 60);
        let clock = IoTestClock::frozen();
        let mut pipeline = Pipeline::from_config(test_config(1))
            .expect("builder")
            .with_sink_clock(Arc::clone(&clock) as _)
            .sink(SinkParts::new(
                "held",
                HeldWriter,
                vec![vec![()]],
                SinkPoolConfig::default(),
            ))
            .expect("sink");
        let (_, SinkAssembly { queues, drain, .. }) = pipeline.sinks.remove(0);
        queues.try_send(0, test_chunk()).expect("room for a chunk");
        drop(queues);
        let t0 = clock.now();
        let drained = pipeline.io.spawn(drain(day));
        wait_until(HANG, "the worker arms its deadline", || {
            clock.has_slept_until(t0 + day)
        });
        clock.advance(day);
        wait_until(HANG, "the drain returns", || drained.is_finished());
        let report = pipeline.block_on(drained).expect("the drain ends");
        assert_eq!(
            report,
            DrainReport {
                flushed: 0,
                abandoned: 1
            }
        );
    }

    /// A sink drain that panics is named, and the other sinks' counts still
    /// reach the report.
    #[test]
    fn a_panicked_sink_drain_is_named() {
        let mut report = DrainReport::default();
        let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
            let drains: Vec<(String, SinkDrainFn)> = vec![
                (
                    "a".into(),
                    Box::new(|_| {
                        Box::pin(async {
                            DrainReport {
                                flushed: 2,
                                abandoned: 1,
                            }
                        })
                    }),
                ),
                (
                    "b".into(),
                    Box::new(|_| Box::pin(async { panic!("scripted drain panic") })),
                ),
            ];
            report = tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("runtime")
                .block_on(combine_drains(drains)(Duration::ZERO));
        });
        assert_eq!(
            report,
            DrainReport {
                flushed: 2,
                abandoned: 1
            }
        );
        let line = lines
            .iter()
            .find(|l| l.contains("a sink drain task panicked"))
            .unwrap_or_else(|| panic!("no line for the panicked drain: {lines:#?}"));
        assert!(line.contains(" sink=b "), "{line}");
    }

    /// A framework block on a sink section that nothing installs is warned
    /// about, one block at a time.
    #[test]
    fn each_block_on_a_sink_nothing_installs_is_warned_about() {
        for block in [
            "queue: { max_bytes: 1MiB }",
            "chunk: {}",
            "batch: {}",
            "inflight: {}",
            "retry: {}",
            "breaker: {}",
            "store: events",
            "encoder: { lines: {} }",
        ] {
            let key = block.split(':').next().expect("key");
            let mut config = test_config(1);
            config.sink = None;
            config.sinks = Some(std::collections::BTreeMap::from([
                ("hot".to_owned(), fake_section("{}")),
                ("cold".to_owned(), fake_section(block)),
            ]));
            if key == "store" {
                config = config.with_store("events", ComponentConfig::new("kafka", Null));
            }
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                let (source, shared, _script) = FakeSource::new();
                let chain_shared = Arc::new(ChainShared::default());
                let runtime = Pipeline::from_config(config)
                    .expect("builder")
                    .add_sink("hot", null_sink(1))
                    .expect("installed")
                    .chains(move |_| fake_chain(&chain_shared, &shared))
                    .with_options(test_options())
                    .into_runtime(source)
                    .expect("into_runtime");
                drop(runtime);
            });
            let warned: Vec<&String> = lines
                .iter()
                .filter(|l| l.contains("no sink was installed"))
                .collect();
            assert_eq!(warned.len(), 1, "{key}: {lines:?}");
            assert!(warned[0].contains(&format!("`{key}`")), "{key}: {lines:?}");
            assert!(warned[0].contains("cold"), "{key}: {lines:?}");
        }
    }

    /// The YAML `queue:` and `chunk:` blocks reach the installed sink as
    /// `SinkOptions::resolve` reads them.
    #[test]
    fn resolve_gives_what_add_sink_with_installs() {
        let mut config = test_config(1);
        config.sink = Some(fake_section(
            "queue: { max_bytes: 3MiB }\nchunk: { target_bytes: 256KiB }",
        ));
        let resolved = SinkOptions::default()
            .resolve(&config, "default", SinkPoolConfig::default())
            .expect("resolves");
        assert_eq!(resolved.queue_capacity, 12);
        let p = Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(1))
            .expect("installed");
        assert_eq!(installed_capacity(&p, "default"), resolved.queue_capacity);
        let (_, assembly) = &p.sinks[0];
        assert_eq!(assembly.chunk.target_bytes, resolved.chunk.target_bytes);
    }

    #[test]
    fn a_body_chunk_is_rejected_by_from_config() {
        // A sink that decodes no body would ignore a `chunk:` in it, so
        // `from_config` refuses one in any body of a config built in code.
        let chunk = || serde_yaml::from_str("chunk: { target_bytes: 64KiB }").expect("yaml");
        let mut on_source = test_config(1);
        on_source.source = ComponentConfig::new("fake", chunk());
        let mut on_sink = test_config(1);
        on_sink.sink = Some(SinkSection::new(ComponentConfig::new("capture", chunk())));
        for (config, want) in [
            (
                on_source,
                "fake.chunk: is reserved, and no component reads it from its body",
            ),
            (
                on_sink,
                "capture.chunk: is reserved, and no component reads it from its body",
            ),
        ] {
            let Err(err) = Pipeline::from_config(config) else {
                panic!("built")
            };
            assert_eq!(err.to_string(), want);
        }
    }

    /// Regression: the runtime must hand the source the framework's
    /// source-stage handles, through `attach_metrics` before `open`.
    ///
    /// `SourceMetrics::set_partition_lag` has exactly one possible caller, the
    /// source, because only the client can see the log end. When those handles
    /// are reachable only through a connector-side builder that nothing calls,
    /// `spate_source_lag_records` renders a permanent `0` on every Kafka
    /// pipeline. A maximally backlogged consumer reports no lag, and any alert
    /// or autoscaler keyed on it reads as caught up. Nothing fails; the series
    /// is always zero. This asserts the seam is connected. The Kafka crate's
    /// `a_backlogged_consumer_publishes_its_lag` covers the value arriving,
    /// which this test does not.
    #[test]
    fn source_receives_the_stage_metrics_before_open() {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(&[0..2, 2..4]),
            }]));
        let chain_shared = Arc::new(ChainShared::default());
        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);
        let runtime = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(null_sink(1))
            .expect("sink")
            .chains(move |_| fake_chain(&cs, &log))
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");

        let shutdown = runtime.shutdown_handle();
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "source opened", || shared.lock().unwrap().opened);
        shutdown.trigger();
        join.join().unwrap().unwrap();

        let log = shared.lock().unwrap();
        assert_eq!(
            log.metrics_attached
                .iter()
                .map(|m| m.stage_metrics)
                .collect::<Vec<_>>(),
            [true],
            "the runtime must share SourceMetrics with the source once, \
             or consumer lag can never be published"
        );
        assert_eq!(log.hooks, ["attach_metrics", "open"]);
    }

    /// The whole-builder happy path through `run()` (not `into_runtime`),
    /// exercised over the real SinkPool. Completes and commits.
    #[test]
    fn run_completes_via_builder_terminal() {
        let (source, shared, script) = FakeSource::new();
        script
            .lock()
            .unwrap()
            .push_back(Script::Assign(vec![LaneSpec {
                id: LaneId(0),
                partition: PartitionId(0),
                batches: batches(std::slice::from_ref(&(0..5))),
            }]));
        let chain_shared = Arc::new(ChainShared::default());
        let cs = Arc::clone(&chain_shared);
        let log = Arc::clone(&shared);

        let pipeline = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(null_sink(2))
            .expect("sink")
            .chains(move |_ctx| fake_chain(&cs, &log))
            .with_options(test_options());

        // The run goes on its own thread, so a wait that fails here fails the
        // test instead of leaving the run without a shutdown.
        let runtime = pipeline.into_runtime(source).expect("into_runtime");
        let shutdown = runtime.shutdown_handle();
        let run = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "payloads consumed", || {
            chain_shared.consumed.load(Ordering::Relaxed) == 5
        });
        shutdown.trigger();
        wait_until(HANG, "run to return", || run.is_finished());
        let report = run.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed);
        assert_eq!(report.final_watermarks, vec![(PartitionId(0), 5)]);
    }

    /// A sink that attaches a check publishes `spate_sink_check_failing` at
    /// `0` from build, under the sink's labels. One without a check publishes
    /// none.
    #[test]
    fn only_a_checked_sink_publishes_its_check_gauge() {
        use crate::metrics::names::SINK_CHECK_FAILING;

        let rendered = |checked: bool| {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let config = test_config(1);
            let pipeline = config.pipeline.name.clone();
            metrics::with_local_recorder(&recorder, || {
                let mut sink = null_sink(1);
                if checked {
                    sink = sink.with_check(Box::new(|| Box::pin(async { Ok(()) })));
                }
                let _built = Pipeline::from_config(config)
                    .expect("builder")
                    .sink(sink)
                    .expect("sink");
                (handle.render(), pipeline)
            })
        };
        let (text, pipeline) = rendered(true);
        assert_eq!(
            spate_test::metric_value(
                &text,
                SINK_CHECK_FAILING,
                &[
                    ("pipeline", pipeline.as_str()),
                    ("component", "sink"),
                    ("component_type", "null"),
                ],
            ),
            Some(0.0),
            "{text}"
        );
        let (text, _) = rendered(false);
        assert_eq!(
            spate_test::metric_value(&text, SINK_CHECK_FAILING, &[]),
            None,
            "{text}"
        );
    }

    /// A sink with a probe publishes `spate_sink_replica_probe_failing` at `0`
    /// from build, under the labels `spate_sink_replica_healthy` carries. One
    /// without a probe publishes none.
    #[test]
    fn only_a_probed_sink_publishes_its_probe_gauges() {
        use crate::metrics::names::{SINK_REPLICA_HEALTHY, SINK_REPLICA_PROBE_FAILING};

        let rendered = |probed: bool| {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            metrics::with_local_recorder(&recorder, || {
                let mut sink = null_sink(2);
                if probed {
                    sink = sink.with_probe(Box::new(|_| Box::pin(async { Ok(()) })));
                }
                let _built = Pipeline::from_config(test_config(1))
                    .expect("builder")
                    .sink(sink)
                    .expect("sink");
                handle.render()
            })
        };
        let series = |text: &str, name: &str| -> Vec<String> {
            text.lines()
                .filter_map(|line| line.strip_prefix(name)?.strip_prefix('{'))
                .filter_map(|rest| rest.split_once('}').map(|(labels, _)| labels.to_owned()))
                .collect()
        };
        let text = rendered(true);
        let mut healthy = series(&text, SINK_REPLICA_HEALTHY);
        let mut failing = series(&text, SINK_REPLICA_PROBE_FAILING);
        healthy.sort();
        failing.sort();
        assert_eq!(healthy.len(), 2, "{text}");
        assert_eq!(failing, healthy, "{text}");
        assert_eq!(
            spate_test::metric_value(&text, SINK_REPLICA_PROBE_FAILING, &[("shard", "1")]),
            Some(0.0),
            "{text}"
        );
        let text = rendered(false);
        assert!(
            series(&text, SINK_REPLICA_PROBE_FAILING).is_empty(),
            "{text}"
        );
    }

    /// The builder hands each shard's worker its own queue's handles, so that
    /// shard's `spate_queue_depth` reads 0 once its worker drains the queue.
    #[test]
    fn the_builder_gives_each_shard_worker_its_own_queue_handles() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let depth = |shard| crate::sink::queue_depth(&handle.render(), shard);
        let config = test_config(1);
        assert_eq!(config.pipeline.io_threads, 1, "one thread to hold");
        let p = metrics::with_local_recorder(&recorder, || {
            Pipeline::from_config(config)
                .expect("builder")
                .sink(null_sink(2))
                .expect("sink")
        });
        let (_, sink) = &p.sinks[0];

        for shard in 0..2 {
            // Sender and worker both write the gauge. Holding the one I/O
            // thread keeps the worker's write after the sender's.
            let (held, holding) = mpsc::channel();
            let (release, released) = mpsc::channel::<()>();
            p.io.spawn(async move {
                held.send(()).expect("the test is waiting");
                let _ = released.recv();
            });
            holding.recv_timeout(HANG).expect("the I/O thread is held");

            sink.queues
                .try_send(shard, crate::sink::test_chunk())
                .expect("the queue has room");
            assert_eq!(depth(shard), 1, "the sender samples the queue");

            drop(release);
            wait_until(HANG, "the worker to sample the queue it drained", || {
                depth(shard) == 0
            });
        }
    }

    /// A pipeline that runs publishes a failing replica while it is idle, and
    /// counts the flush of its stop.
    #[test]
    fn a_run_publishes_a_failing_replica_and_its_final_flush() {
        use crate::metrics::names::{CHECKPOINT_COMMIT_FLUSHES_TOTAL, SINK_REPLICA_PROBE_FAILING};

        let (source, shared, _script) = FakeSource::new();
        let chain_shared = Arc::new(ChainShared::default());
        let mut config = test_config(1);
        config.metrics.exporter = crate::config::MetricsExporter::Prometheus;
        let pipeline = config.pipeline.name.clone();
        let handle = crate::metrics::install(&metrics_settings(&config)).expect("the exporter");
        let sink = null_sink(1);
        let label = sink.effective_replica_labels()[0][0].clone();
        let reported = label.clone();
        let sink = sink.with_probe(Box::new(move |round| {
            round.failed(0, &reported, &SinkError::retryable("refused"));
            Box::pin(async { Ok(()) })
        }));
        let runtime = Pipeline::from_config(config)
            .expect("builder")
            .sink(sink)
            .expect("sink")
            .chains(move |_ctx| fake_chain(&chain_shared, &shared))
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");
        let shutdown = runtime.shutdown_handle();
        let run = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "the replica reads failing", || {
            let failing = [("pipeline", pipeline.as_str()), ("replica", label.as_str())];
            spate_test::metric_value(&handle.render(), SINK_REPLICA_PROBE_FAILING, &failing)
                == Some(1.0)
        });
        shutdown.trigger();
        wait_until(HANG, "run to return", || run.is_finished());
        run.join().unwrap().unwrap();
        assert_eq!(
            spate_test::metric_value(
                &handle.render(),
                CHECKPOINT_COMMIT_FLUSHES_TOTAL,
                &[("pipeline", pipeline.as_str()), ("outcome", "ok")],
            ),
            Some(1.0)
        );
    }

    /// A check attached with `SinkParts::with_check` reaches the runtime
    /// through the builder, and its `Fatal` answer fails the run.
    #[test]
    fn a_check_attached_to_the_parts_fails_the_run() {
        let (source, shared, _script) = FakeSource::new();
        let chain_shared = Arc::new(ChainShared::default());
        let log = Arc::clone(&shared);
        let check: crate::sink::SinkCheckFn =
            Box::new(|| Box::pin(async { Err(SinkError::fatal("the remote changed")) }));
        let runtime = Pipeline::from_config(test_config(1))
            .expect("builder")
            .sink(null_sink(1).with_check(check))
            .expect("sink")
            .chains(move |_ctx| fake_chain(&chain_shared, &log))
            .with_options(test_options())
            .into_runtime(source)
            .expect("into_runtime");
        let join = std::thread::spawn(move || runtime.run());
        wait_until(HANG, "the check fails the run", || join.is_finished());
        let report = join.join().unwrap().unwrap();
        assert_eq!(
            report.state,
            ExitState::Failed(crate::error::FatalError::new(
                "sink",
                "sink `default`: sink error (Fatal): the remote changed"
            ))
        );
    }
}
