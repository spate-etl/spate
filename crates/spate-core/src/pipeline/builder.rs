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
    /// spate_core::metric! {
    ///     /// Records that the enricher matched.
    ///     ENRICH_HITS_TOTAL: CounterFamily<()> = "enrich_hits_total";
    /// }
    ///
    /// // The declaration holds the LOCAL name, so this registers
    /// // `spate_custom_enrich_hits_total`.
    /// let hits = ctx.meter("enrich", "map").counter(&ENRICH_HITS_TOTAL, ());
    /// // ... move `hits` into a `.inspect(move |r| { hits.increment(1); })`
    /// # let _ = hits;
    /// # }
    /// ```
    ///
    /// The resulting series carry `pipeline`/`component`/`component_type` like
    /// every framework series and live under the `spate_` umbrella, so they join
    /// cleanly in a query. You declare local names; the `Meter` adds the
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
#[cfg(test)]
mod tests;
