//! Metrics: exporter installation and pre-registered handle structs for
//! every pipeline stage.
//!
//! Spate instruments through the [`metrics`] facade; pipeline authors
//! register custom metrics with the same macros and they are exported
//! alongside the framework's. [`install`] wires the exporter selected by
//! configuration; the taxonomy contract lives in [the metrics reference]
//! and its names in [`names`].
//!
//! # Connector- and user-owned families
//!
//! Beyond the fixed handle structs, a [`Meter`] mints
//! `Counter`/`Gauge`/`Histogram` handles that inherit the three standard
//! labels (`pipeline`, `component`, `component_type`), so a connector's or
//! pipeline author's own series join cleanly against the framework's. The
//! handle types are re-exported here so a connector can store them without a
//! direct `metrics` dependency.
//!
//! # The global recorder
//!
//! The `metrics` facade has one global recorder per process. The first
//! [`install`] with [`Exporter::Prometheus`] sets it, and every later
//! Prometheus install returns the same handle. [`Exporter::None`] sets no
//! recorder, so its handles record into one installed before them, or
//! nowhere. [`MetricsError::AlreadyInstalled`] means a recorder set outside
//! [`install`] is already in place.
//!
//! # Series ownership
//!
//! Counters aggregate under a label collision; gauges do not. Every handle
//! struct that owns gauges claims its series at construction, and a second
//! struct resolving the same series becomes a **shadow**. A shadow still
//! counts, but publishes no gauge, so the owner's readings stand. The pipeline
//! builder and runtime take the fallible constructors (`try_new`) and refuse
//! to start on a collision; direct construction (`new`) logs and shadows.
//! A connector or pipeline author claims a single gauge the same way, through
//! [`Meter::try_claim_gauge`] or [`Meter::claim_gauge_or_shadow`], and holds
//! the claim in the returned [`ClaimedGauge`]. A collision inside the
//! `attach_metrics` hook of a pipeline's source, feed or sink also refuses the
//! build or the start.
//! [The metrics reference] carries the same contract under Series ownership,
//! alongside which series each stage publishes.
//!
//! # Hot-path discipline
//!
//! All handles are pre-registered at pipeline build time via the structs in
//! this module ([`SourceMetrics`], [`CheckpointMetrics`], ...). The record
//! loop only ever touches resolved `Counter`/`Gauge`/`Histogram` handles,
//! and methods take per-batch aggregates.
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics

mod backpressure;
mod checkpoint;
mod deser;
mod family;
// Follows `crate::feed` out of loom model builds.
#[cfg(not(loom))]
mod feed;
mod labels;
mod meter;
pub mod names;
mod operator;
mod ownership;
mod pipeline;
mod queue;
mod sink;
mod source;

pub use backpressure::BackpressureMetrics;
// The runtime resolves the only instance, under its own pipeline-scoped
// labels. A second handle on those labels takes the claim and the runtime then
// refuses to start, so this stays crate-internal.
pub(crate) use backpressure::InflightBudgetMetrics;
pub use checkpoint::CheckpointMetrics;
pub use deser::DeserMetrics;
// A handle set built outside the runtime would take the feed's claim and stop
// its pipeline starting, so this stays crate-internal.
pub use family::{CounterFamily, GaugeFamily, HistogramFamily, LabelSet, MetricLabel, Partition};
#[doc(hidden)]
pub use family::{Scopes, check_roles};
#[cfg(not(loom))]
pub(crate) use feed::FeedMetrics;
#[cfg(not(loom))]
pub use feed::FeedOp;
pub use labels::ComponentLabels;
// The sink worker labels each write attempt with it.
pub(crate) use labels::Outcome;
pub use meter::{ClaimedGauge, Meter};
// Role is derived by the runtime/builder from wiring position, never named by
// connectors. Crate-internal except under `testing`, where a connector's test
// names one for `Meter::runtime_scope`.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub use meter::MetricRole;
#[cfg(not(feature = "testing"))]
pub(crate) use meter::MetricRole;
pub use operator::OperatorMetrics;
pub(crate) use ownership::refusing_shadows;
pub use pipeline::{PipelineMetrics, PipelineState};
// The runtime owns the only instance and the sampler that feeds it.
pub(crate) use pipeline::{IoBusySampler, IoRuntimeMetrics, busy_reading as io_busy_reading};
pub use queue::QueueMetrics;
pub(crate) use sink::{FlushReason, SinkCheckMetrics, SinkProbeMetrics, SinkShardMetrics};
pub use source::SourceMetrics;
pub(crate) use source::SourceOp;

// The framework's instrumentation API *is* the `metrics` facade, so its
// handle types are part of this crate's public surface. A connector storing
// a [`Meter`]-minted handle in its own struct names them without taking a
// direct `metrics` dependency, keeping one facade version across the tree.
/// INV-6 exemption: `metrics` is a 0.x crate, and its handles are the API a
/// connector records through.
pub use metrics::{Counter, Gauge, Histogram, SharedString};

use crate::task::{self, TaskHandle};
use metrics_exporter_prometheus::{BuildError, Matcher, PrometheusBuilder, PrometheusHandle};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Second-scale buckets, 1 ms .. 60 s, roughly exponential.
pub const DURATION_SECONDS_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Buckets for `spate_sink_batch_rows` (powers of 4, 64 .. 1Mi rows).
pub const BATCH_ROWS_BUCKETS: &[f64] = &[
    64.0, 256.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0,
];

/// Buckets for `spate_sink_batch_bytes` (powers of 4, 4 KiB .. 256 MiB).
pub const BATCH_BYTES_BUCKETS: &[f64] = &[
    4096.0,
    16384.0,
    65536.0,
    262144.0,
    1048576.0,
    4194304.0,
    16777216.0,
    67108864.0,
    268435456.0,
];

/// Which exporter to install.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Exporter {
    /// Prometheus scrape endpoint, served by the admin server.
    #[default]
    Prometheus,
    /// Installs no recorder, so handles record into one the process already
    /// has, or nowhere.
    None,
}

/// Time basis for `spate_e2e_latency_seconds`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum E2eBasis {
    /// Framework ingest time, free of clock skew (default).
    #[default]
    Ingest,
    /// The record's event time (e.g. Kafka message timestamp). Sensitive to
    /// clock skew, but reflects true upstream delay. A batch in
    /// which no record has an event time is aged from ingest instead.
    Event,
}

/// Exporter settings, mapped from the `metrics` config section by the
/// pipeline runtime.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetricsSettings {
    /// Which exporter to install.
    pub exporter: Exporter,
    /// Enable cardinality-sensitive per-partition series.
    pub per_partition_detail: bool,
    /// Time basis for end-to-end latency.
    pub e2e_basis: E2eBasis,
}

/// Exporter installation failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MetricsError {
    /// A recorder set outside [`install`] is already the global recorder.
    #[error("a metrics recorder is already installed in this process")]
    AlreadyInstalled,
    /// The exporter rejected its configuration.
    #[error("failed to build the metrics exporter: {0}")]
    Build(String),
    /// Another live owner already holds this gauge series: two pipelines, two
    /// components sharing a name, or two `Meter` namespaces spelling one gauge
    /// name, in one process. Gauge series cannot be shared, so `Pipeline`
    /// assembly and `PipelineRuntime::run` stop on it, and
    /// [`Meter::try_claim_gauge`] returns it to its caller: two live owners
    /// would overwrite each other's readings. A pipeline rebuilt
    /// *sequentially* is fine: drop the old one first.
    #[error(
        "metric series {0} already has a live owner in this process; \
         gauge series cannot be shared (rename the component, the pipeline or \
         the gauge)"
    )]
    DuplicateSeries(String),
}

/// Handle to the installed exporter. Cheap to clone.
#[derive(Clone, Debug)]
pub struct MetricsHandle {
    inner: Inner,
    process: Option<Arc<metrics_process::Collector>>,
}

#[derive(Clone, Debug)]
enum Inner {
    Prometheus(PrometheusHandle),
    Noop,
}

impl MetricsHandle {
    /// Render the current exposition-format snapshot (empty for the no-op
    /// exporter).
    #[must_use]
    pub fn render(&self) -> String {
        match &self.inner {
            Inner::Prometheus(handle) => {
                if let Some(process) = &self.process {
                    process.collect();
                }
                handle.render()
            }
            Inner::Noop => String::new(),
        }
    }

    /// The render function seam handed to the admin server.
    #[must_use]
    pub fn render_fn(&self) -> Arc<dyn Fn() -> String + Send + Sync> {
        let this = self.clone();
        Arc::new(move || this.render())
    }

    /// Whether this handle renders an exposition. False for the no-op
    /// exporter and for the detached handle a foreign recorder leaves behind.
    ///
    /// The admin server serves `/metrics` only when it does, so a scrape of a
    /// pipeline exporting nothing is a 404 rather than an empty success.
    #[must_use]
    pub fn exports(&self) -> bool {
        matches!(self.inner, Inner::Prometheus(_))
    }

    /// One maintenance tick: drains histogram state and refreshes process
    /// metrics. Cheap; call on an interval.
    pub fn upkeep_tick(&self) {
        if let Inner::Prometheus(handle) = &self.inner {
            handle.run_upkeep();
        }
        if let Some(process) = &self.process {
            process.collect();
        }
    }

    /// Spawn the periodic upkeep task on the current tokio runtime, ticking
    /// every `period`.
    ///
    /// The task runs until the returned handle drops, which stops it.
    ///
    /// # Panics
    ///
    /// When called outside a tokio runtime.
    pub fn spawn_upkeep(&self, period: Duration) -> TaskHandle<()> {
        let this = self.clone();
        task::spawn("metrics-upkeep", async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                this.upkeep_tick();
            }
        })
    }
}

/// A Prometheus builder pre-configured with the bucket layout from
/// [the metrics reference].
///
/// No idle timeout is set, so a series renders for the life of the process
/// once it is registered. `idle_timeout` takes one duration and a metric kind
/// mask, and gauge write cadence here is not uniform. The source lag and
/// per-partition families are rewritten every statistics tick, while the sink
/// health and backoff gauges are written per write outcome and so follow
/// traffic. A timeout covering gauges therefore removes an idle pipeline's
/// shard health from the scrape output, which is the signal an operator reads
/// when a pipeline goes quiet. A series is released by writing 0 instead; see
/// `PartitionGauges::retain`.
///
/// [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics
fn configured_builder() -> Result<PrometheusBuilder, BuildError> {
    PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Suffix("_duration_seconds".into()),
            DURATION_SECONDS_BUCKETS,
        )?
        // Second-scale families whose names the suffix matcher misses.
        .set_buckets_for_metric(
            Matcher::Full(names::E2E_LATENCY_SECONDS.into()),
            DURATION_SECONDS_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full(names::SINK_BATCH_ROWS.into()),
            BATCH_ROWS_BUCKETS,
        )?
        .set_buckets_for_metric(
            Matcher::Full(names::SINK_BATCH_BYTES.into()),
            BATCH_BYTES_BUCKETS,
        )
}

/// Run `f` under a recorder local to the calling thread, and return its text
/// exposition with the histogram buckets [`install`] configures.
#[doc(hidden)]
#[must_use]
pub fn render_local(f: impl FnOnce()) -> String {
    let recorder = configured_builder()
        .expect("bucket config must be valid")
        .build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, f);
    handle.run_upkeep();
    handle.render()
}

/// The handle from this process's first Prometheus [`install`]; later
/// Prometheus calls return it.
static INSTALLED: std::sync::OnceLock<MetricsHandle> = std::sync::OnceLock::new();

/// The settings of the first Prometheus [`install`]; a later Prometheus call
/// with different settings warns that its own are ignored.
static INSTALLED_SETTINGS: std::sync::OnceLock<MetricsSettings> = std::sync::OnceLock::new();

/// Install the configured exporter as this process's global recorder and
/// return the handle the admin server renders from.
///
/// **Call this before constructing any metric handle structs**
/// ([`SourceMetrics`] and friends).
/// Handles bind to the recorder present at construction, and handles built
/// earlier record into the void. A later [`Exporter::Prometheus`] call
/// returns the handle from the first one, with a warning when the requested
/// settings differ. [`Exporter::None`] installs nothing and returns a no-op
/// handle. [`MetricsError::AlreadyInstalled`] means a recorder set outside
/// this function is already the global recorder.
///
/// For [`Exporter::Prometheus`] this also registers the `process_*`
/// collector (CPU, memory, fds). No HTTP listener is spawned here; the
/// admin server owns the socket.
///
/// # Errors
///
/// [`MetricsError::AlreadyInstalled`] as above, and
/// [`MetricsError::Build`] when the Prometheus exporter refuses its
/// configuration.
pub fn install(settings: &MetricsSettings) -> Result<MetricsHandle, MetricsError> {
    // The check-then-install below is not atomic on its own. Two threads
    // racing it both find the slot empty, both call `install_recorder`, and
    // the loser reports `AlreadyInstalled` against *our own* recorder, which
    // the very next call would have reused.
    static INSTALL: Mutex<()> = Mutex::new(());
    let _serialized = INSTALL.lock().unwrap_or_else(PoisonError::into_inner);
    // Exporter::None installs no global recorder, so it neither claims nor
    // consults the once-per-process slot. A later Prometheus install still
    // works.
    if settings.exporter == Exporter::None {
        return Ok(MetricsHandle {
            inner: Inner::Noop,
            process: None,
        });
    }
    if let Some(existing) = INSTALLED.get() {
        if INSTALLED_SETTINGS
            .get()
            .is_some_and(|first| first != settings)
        {
            tracing::warn!(
                requested = ?settings,
                active = ?INSTALLED_SETTINGS.get(),
                "metrics exporter already installed with different settings; \
                 the first install's exporter stays in effect"
            );
        }
        return Ok(existing.clone());
    }
    let builder = configured_builder().map_err(|e| MetricsError::Build(e.to_string()))?;
    let handle = builder.install_recorder().map_err(|e| match e {
        BuildError::FailedToSetGlobalRecorder(_) => MetricsError::AlreadyInstalled,
        other => MetricsError::Build(other.to_string()),
    })?;
    let process = metrics_process::Collector::default();
    process.describe();
    process.collect();
    let handle = MetricsHandle {
        inner: Inner::Prometheus(handle),
        process: Some(Arc::new(process)),
    };
    let _ = INSTALLED_SETTINGS.set(settings.clone());
    Ok(INSTALLED.get_or_init(|| handle).clone())
}

#[cfg(all(test, not(loom)))] // exporter internals (quanta) are loom-aware; not our model
#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorClass;
    use crate::record::{NO_EVENT_TIME_MS, PartitionId};

    /// Labels for one test's handle sets.
    ///
    /// Every test passes its own `component`. Gauge series have one live owner
    /// per process (see [`ownership`]), and under `cargo test` these tests run
    /// concurrently in one process, so a shared label set would leave all but
    /// the first test's handles shadowed and publishing nothing. Local
    /// recorders do not help; the claim registry is process-wide.
    fn labels(component: &str) -> ComponentLabels {
        ComponentLabels::new("orders", component.to_owned(), "kafka")
    }

    /// Pins that dropping the upkeep handle stops the upkeep task, which
    /// releases the handle clone it holds.
    #[test]
    fn dropping_the_upkeep_handle_stops_the_upkeep() {
        let process = Arc::new(metrics_process::Collector::default());
        let handle = MetricsHandle {
            inner: Inner::Noop,
            process: Some(Arc::clone(&process)),
        };
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let upkeep = handle.spawn_upkeep(Duration::from_secs(5));
                tokio::task::yield_now().await;
                assert_eq!(Arc::strong_count(&process), 3, "the task holds a clone");
                drop(upkeep);
                spate_test::yield_until(spate_test::HANG, "the task to drop its clone", || {
                    Arc::strong_count(&process) == 2
                })
                .await;
            });
    }

    /// On the event basis, end-to-end latency ages the oldest event time on
    /// the wall clock, and falls back to the ingest age without one.
    #[test]
    fn event_basis_e2e_latency_ages_the_oldest_event_on_the_wall_clock() {
        let an_hour_ago = i64::try_from(
            (crate::clock::wall_now() - Duration::from_secs(3600))
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let rendered = render_local(|| {
            let shard =
                SinkShardMetrics::new(&labels("e2e_event"), 0, &["r".into()], E2eBasis::Event);
            shard.e2e_observed(Duration::from_secs(500), an_hour_ago);
            shard.e2e_observed(Duration::from_secs(500), NO_EVENT_TIME_MS);
        });
        let sum = spate_test::metric_value(&rendered, "spate_e2e_latency_seconds_sum", &[])
            .unwrap_or_else(|| panic!("no e2e sum in:\n{rendered}"));
        assert!((4100.0..4101.0).contains(&sum), "{sum}");
    }

    /// On the event basis, an event time in the future records zero.
    #[test]
    fn event_basis_e2e_latency_is_zero_for_an_event_in_the_future() {
        let rendered = render_local(|| {
            let shard =
                SinkShardMetrics::new(&labels("e2e_future"), 0, &["r".into()], E2eBasis::Event);
            shard.e2e_observed(Duration::from_secs(500), i64::MAX - 1);
        });
        let sum = spate_test::metric_value(&rendered, "spate_e2e_latency_seconds_sum", &[])
            .unwrap_or_else(|| panic!("no e2e sum in:\n{rendered}"));
        assert_eq!(sum, 0.0);
    }

    #[test]
    fn handle_structs_register_and_render_the_taxonomy() {
        let rendered = render_local(|| {
            let src = SourceMetrics::new(&labels("orders_kafka"));
            src.batch(512, 131_072);
            src.poll_duration(Duration::from_millis(3));
            src.set_partition_lag(PartitionId(7), 40);
            src.rebalance_assigned();
            src.set_active_lanes(4);
            src.error(SourceOp::Poll, ErrorClass::RecordLevel);
            src.revocation_timeout();

            let deser = DeserMetrics::new(&labels("orders_kafka"));
            deser.batch(510, 2, Duration::from_millis(1));
            deser.dropped(2);

            let op = OperatorMetrics::new(&labels("orders_kafka"));
            op.batch(510, 380, Duration::from_micros(600));
            op.filtered(130);
            op.record_errors(1);
            op.fatal_error();

            let q = QueueMetrics::new(&labels("orders_kafka"), "chain->sink/0", 4096);
            q.set_depth(17);
            q.full_events(1);

            let bp = BackpressureMetrics::new(&labels("orders_kafka"));
            bp.pause_started();
            bp.pause_ended(Duration::from_millis(250));

            let budget =
                InflightBudgetMetrics::try_new(&labels("orders_kafka")).expect("free series");
            budget.set_inflight_bytes(1 << 20);

            let shard = SinkShardMetrics::new(
                &labels("orders_kafka"),
                3,
                &["ch-3-0".into(), "ch-3-1".into()],
                E2eBasis::Ingest,
            );
            shard.flushed(
                FlushReason::Rows,
                500_000,
                64 << 20,
                Duration::from_millis(90),
            );
            shard.retries(1);
            shard.errors(ErrorClass::Retryable, 1);
            shard.set_inflight(2);
            shard.set_replica_healthy(1, false);
            shard.breaker_opened(1);
            shard.replica_error(1);
            shard.set_shard_healthy(false);
            shard.abandoned(0);
            shard.drain_overrun();

            let cp = CheckpointMetrics::new(&labels("orders_kafka"), false);
            cp.set_pending_max(12);
            cp.commit(true, Duration::from_millis(4));
            cp.commit_flush(false);
            cp.set_watermark_age(Duration::from_secs(1));

            let pl = PipelineMetrics::new(&labels("orders_kafka"), "0.1.0");
            pl.set_state(PipelineState::Running);
            pl.set_threads(4);
        });

        // Spot-check one series per stage, with labels.
        for needle in [
            r#"spate_source_records_total{pipeline="orders",component="orders_kafka",component_type="kafka"} 512"#,
            r#"partition="7""#,
            r#"spate_source_errors_total{pipeline="orders",component="orders_kafka",component_type="kafka",op="poll",error_type="record_level"} 1"#,
            r#"spate_source_errors_total{pipeline="orders",component="orders_kafka",component_type="kafka",op="poll_events",error_type="retryable"} 0"#,
            r#"spate_source_revocation_timeouts_total{pipeline="orders",component="orders_kafka",component_type="kafka"} 1"#,
            r#"spate_deser_records_total{pipeline="orders",component="orders_kafka",component_type="kafka",outcome="ok"} 510"#,
            r#"spate_operator_records_dropped_total{pipeline="orders",component="orders_kafka",component_type="kafka",reason="filtered"} 130"#,
            r#"spate_operator_errors_total{pipeline="orders",component="orders_kafka",component_type="kafka",error_type="record_level"} 1"#,
            r#"spate_operator_errors_total{pipeline="orders",component="orders_kafka",component_type="kafka",error_type="fatal"} 1"#,
            r#"spate_queue_capacity{pipeline="orders",component="orders_kafka",component_type="kafka",queue="chain->sink/0"} 4096"#,
            r#"spate_backpressure_pause_events_total{pipeline="orders",component="orders_kafka",component_type="kafka"} 1"#,
            r#"spate_backpressure_inflight_bytes{pipeline="orders",component="orders_kafka",component_type="kafka"} 1048576"#,
            r#"spate_sink_flushes_total{pipeline="orders",component="orders_kafka",component_type="kafka",shard="3",reason="rows"} 1"#,
            r#"spate_sink_replica_healthy{pipeline="orders",component="orders_kafka",component_type="kafka",shard="3",replica="ch-3-1"} 0"#,
            r#"spate_sink_replica_errors_total{pipeline="orders",component="orders_kafka",component_type="kafka",shard="3",replica="ch-3-1"} 1"#,
            r#"spate_sink_shard_healthy{pipeline="orders",component="orders_kafka",component_type="kafka",shard="3"} 0"#,
            r#"spate_checkpoint_commits_total{pipeline="orders",component="orders_kafka",component_type="kafka",outcome="ok"} 1"#,
            r#"spate_checkpoint_commit_flushes_total{pipeline="orders",component="orders_kafka",component_type="kafka",outcome="error"} 1"#,
            r#"spate_pipeline_state{pipeline="orders",component="orders_kafka",component_type="kafka",state="running"} 1"#,
            r#"spate_pipeline_info{pipeline="orders",component="orders_kafka",component_type="kafka",version="0.1.0"} 1"#,
        ] {
            assert!(
                rendered.contains(needle),
                "rendered output missing `{needle}`:\n{rendered}"
            );
        }
    }

    /// A second handle set on a live shard's labels must not reset its gauges.
    ///
    /// Shard 0 has every replica quarantined and is asleep on a 600s backoff.
    /// A second `SinkShardMetrics` for the same component and shard appears (a
    /// pipeline rebuilt in-process, or a component name used twice) and its
    /// constructor publishes the defaults of a fresh shard, `healthy = 1` and
    /// `backoff = 0`. Both real writers are edge-triggered, so nothing puts
    /// the truth back; the exposition would report a healthy, idle shard for
    /// the length of the outage.
    ///
    /// Counters aggregate correctly across instances, so the shadow keeps
    /// counting; only the gauges are withheld.
    #[test]
    fn a_second_handle_set_cannot_reset_a_live_shards_gauges() {
        let recorder = configured_builder()
            .expect("bucket config must be valid")
            .build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let owner = SinkShardMetrics::new(
                &labels("clobbered_shard"),
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            );
            let healthy = || gauge_value(&handle.render(), names::SINK_SHARD_HEALTHY);
            let backoff = || gauge_value(&handle.render(), names::SINK_RETRY_BACKOFF_SECONDS);
            let written = || gauge_value(&handle.render(), names::SINK_RECORDS_TOTAL);

            // The outage: quarantined and sleeping on its ceiling.
            owner.set_shard_healthy(false);
            owner.set_replica_healthy(0, false);
            let _sleeping = owner.backing_off(1, Duration::from_secs(600));
            owner.flushed(FlushReason::Rows, 5, 50, Duration::from_millis(1));
            assert_eq!(healthy(), 0.0);
            assert_eq!(backoff(), 600.0);

            // The colliding handle set. Its constructor publishes `1` and `0`
            // for a shard it believes is fresh; both must be withheld.
            let shadow = SinkShardMetrics::new(
                &labels("clobbered_shard"),
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            );
            assert_eq!(healthy(), 0.0, "a second handle set reset shard health");
            assert_eq!(backoff(), 600.0, "a second handle set reset the backoff");

            // Its later writes stay off the series too; construction is not
            // the only way it would lie.
            shadow.set_shard_healthy(true);
            shadow.set_replica_healthy(0, true);
            let _shadow_sleep = shadow.backing_off(9, Duration::from_secs(1));
            assert_eq!(healthy(), 0.0, "the shadow published a gauge");
            assert_eq!(backoff(), 600.0, "the shadow published a gauge");

            // Counters still sum: the shadow's records are real work.
            shadow.flushed(FlushReason::Rows, 7, 70, Duration::from_millis(1));
            assert_eq!(
                written(),
                12.0,
                "counters must aggregate across handle sets, not be suppressed"
            );
        });
    }

    /// Ownership is process-wide and blind to which recorder a handle set
    /// resolves against. The `metrics` facade gives no way to key a claim by
    /// recorder, and the framework installs exactly one. Test helpers
    /// therefore carry per-test labels; recorder isolation does not buy test
    /// independence.
    #[test]
    fn ownership_is_process_wide_not_per_recorder() {
        let owner_recorder = configured_builder().expect("buckets").build_recorder();
        let owner_handle = owner_recorder.handle();
        let shadow_recorder = configured_builder().expect("buckets").build_recorder();
        let shadow_handle = shadow_recorder.handle();

        let shard =
            |name: &str| SinkShardMetrics::new(&labels(name), 0, &["r0".into()], E2eBasis::Ingest);
        let owner = metrics::with_local_recorder(&owner_recorder, || shard("cross_recorder"));
        let shadow = metrics::with_local_recorder(&shadow_recorder, || shard("cross_recorder"));

        owner.set_shard_healthy(false);
        shadow.set_shard_healthy(true);

        assert_eq!(
            gauge_value(&owner_handle.render(), names::SINK_SHARD_HEALTHY),
            0.0,
            "the owner's reading stands"
        );
        assert_eq!(
            gauge_value(&shadow_handle.render(), names::SINK_SHARD_HEALTHY),
            0.0,
            "the shadow registered its series but never published to it — the \
             `1` it asked for must not appear even in its own recorder"
        );
    }

    /// One gauge stands for a shard that writes up to `inflight.max_per_shard`
    /// batches at once, each backing off on its own schedule, so it publishes
    /// the longest live step. When the longest sleeper wakes, the gauge must
    /// fall back to the batch still asleep and not to `0`. An implementation
    /// where each write task sets and clears the gauge itself falls to `0`.
    #[test]
    fn retry_backoff_gauge_publishes_the_longest_live_step() {
        let recorder = configured_builder()
            .expect("bucket config must be valid")
            .build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let shard = SinkShardMetrics::new(
                &labels("backoff_longest_step"),
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            );
            let backoff = || gauge_value(&handle.render(), names::SINK_RETRY_BACKOFF_SECONDS);

            // Published from construction. A shard that has never retried is
            // not backing off.
            assert_eq!(backoff(), 0.0, "a fresh shard is not backing off");

            let short = shard.backing_off(1, Duration::from_secs(4));
            assert_eq!(backoff(), 4.0);
            let long = shard.backing_off(2, Duration::from_secs(30));
            assert_eq!(backoff(), 30.0, "the longer sleep wins");
            drop(long);
            assert_eq!(backoff(), 4.0, "batch 1 is still asleep");
            drop(short);
            assert_eq!(backoff(), 0.0, "nothing is backing off");
        });
    }

    /// The same property under concurrent publishers. `inflight.max_per_shard`
    /// defaults to 2 and the write tasks share one `SinkShardMetrics` across a
    /// multi-threaded I/O runtime.
    ///
    /// The regression is publishing the max *outside* the map lock. Two
    /// publishers' `set` calls then land in the opposite order from the
    /// snapshots they computed, and the loser strands the gauge at a value no
    /// batch is serving, until the next mutation. Under a patient retry policy
    /// that next mutation is `retry.max` away, and after the shard recovers it
    /// never comes. Both directions are checked; the stranded-high one never
    /// self-clears, leaving a sustained false reading on a healthy shard.
    ///
    /// Each round races the two mutations against each other and then asserts
    /// at a *quiescent* point, where every operation has returned and the live
    /// set is known exactly, so there is one correct reading and no tolerance
    /// to tune. The round and sleeper counts are sized against the unfixed
    /// code, which diverged within the first 50 rounds on every one of six
    /// calibration runs.
    #[test]
    fn retry_backoff_gauge_is_consistent_under_concurrent_publishers() {
        const SLEEPERS: usize = 7;
        const ROUNDS: usize = 1_000;

        let recorder = configured_builder()
            .expect("bucket config must be valid")
            .build_recorder();
        let handle = recorder.handle();
        let divergence = metrics::with_local_recorder(&recorder, || {
            // Handles bind to the recorder at construction, so the threads
            // below publish through this one without inheriting the
            // thread-local.
            let shard = SinkShardMetrics::new(
                &labels("backoff_concurrent"),
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            );
            let gate = std::sync::Barrier::new(SLEEPERS + 1);

            std::thread::scope(|scope| {
                for k in 1..=SLEEPERS {
                    let (shard, gate) = (&shard, &gate);
                    scope.spawn(move || {
                        let step = Duration::from_secs(k as u64);
                        let mut guard = Some(shard.backing_off(k as u64, step));
                        for _ in 0..ROUNDS {
                            gate.wait();
                            drop(guard.take()); // races the long sleep starting
                            gate.wait();
                            gate.wait();
                            guard = Some(shard.backing_off(k as u64, step)); // races it ending
                            gate.wait();
                            gate.wait();
                        }
                    });
                }

                // Divergences are recorded rather than asserted in place: a
                // panic here would leave the sleepers parked on the barrier and
                // `scope` would join them forever.
                let backoff = || gauge_value(&handle.render(), names::SINK_RETRY_BACKOFF_SECONDS);
                let mut first_bad = None;
                let mut record = |round, phase, want: f64, got: f64| {
                    if got != want && first_bad.is_none() {
                        first_bad = Some(format!(
                            "round {round}, {phase}: gauge read {got}, expected {want}"
                        ));
                    }
                };
                for round in 0..ROUNDS {
                    gate.wait();
                    let long = shard.backing_off(0, Duration::from_secs(1000));
                    gate.wait();
                    // Only batch 0 is asleep. A short sleeper ending must not
                    // strand the gauge below the sleep still running.
                    record(round, "a short sleeper ended", 1000.0, backoff());
                    gate.wait();
                    drop(long);
                    gate.wait();
                    // Batch 0 has woken. The gauge must fall back to the
                    // longest sleeper still asleep, not to 0 and not to 1000.
                    record(round, "the long sleeper ended", SLEEPERS as f64, backoff());
                    gate.wait();
                }
                first_bad
            })
        });
        assert_eq!(divergence, None, "gauge stranded off the live backoff set");
    }

    /// The value of the one series of `name` in a rendered exposition;
    /// panics when none renders.
    fn gauge_value(rendered: &str, name: &str) -> f64 {
        spate_test::metric_value(rendered, name, &[])
            .unwrap_or_else(|| panic!("`{name}` not rendered:\n{rendered}"))
    }

    crate::metric_label! {
        /// Where a schema came from.
        struct Registry: "registry";
    }
    crate::metric_label! {
        /// A label that claims separate by.
        struct Tier: "tier";
    }
    crate::metric_label! {
        /// A label that claims separate by.
        struct Zone: "zone";
    }
    crate::metric_label! {
        /// A label with another key than [`Zone`].
        struct Area: "region";
    }
    crate::metric_label! {
        /// A label that shadows a standard one.
        struct Shadow: "component";
    }

    crate::metric! {
        /// Schemas fetched.
        SCHEMA_FETCHES_TOTAL: CounterFamily<Registry> = "schema_fetches_total";
        /// Orders enriched.
        ORDERS_ENRICHED_TOTAL: CounterFamily<()> = "orders_enriched_total";
        /// Hits.
        HITS_TOTAL: CounterFamily<()> = "hits_total";
        /// Bytes.
        BYTES_TOTAL: CounterFamily<()> = "bytes_total";
        /// Entries in the cache.
        CACHE_ENTRIES: GaugeFamily<()> = "cache_entries";
        /// How deep it is.
        DEPTH: GaugeFamily<()> = "depth";
        /// How deep the other one is.
        SHADOWED_DEPTH: GaugeFamily<()> = "shadowed_depth";
        /// `DEPTH` under the namespace that [`claim_scope`] ends in.
        ROLE_DEPTH: GaugeFamily<()> = "role_depth";
        /// Time that one fetch took.
        FETCH_DURATION_SECONDS: HistogramFamily<()> = "fetch_duration_seconds";
    }

    /// Pins the series and the `HELP` line of each method that takes a
    /// declared metric. Each has a metric of its own, because the exporter
    /// keeps one description for a name.
    #[test]
    fn every_handle_of_a_declared_metric_describes_it() {
        let rendered = render_local(|| {
            let meter = Meter::new("orders", "described", "kafka").with_namespace("kafka");
            meter
                .counter(&SCHEMA_FETCHES_TOTAL, Registry::new("prod"))
                .increment(3);
            meter.gauge(&CACHE_ENTRIES, ()).set(17.0);
            meter.histogram(&FETCH_DURATION_SECONDS, ()).record(0.5);
            meter
                .try_claim_gauge(&DEPTH, ())
                .expect("free series")
                .set(4.0);
            meter.claim_gauge_or_shadow(&SHADOWED_DEPTH, ()).set(5.0);
        });
        let mut lines: Vec<&str> = rendered
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with("# TYPE") && !l.contains("_bucket{"))
            .collect();
        lines.sort_unstable();
        assert_eq!(
            lines,
            [
                "# HELP spate_kafka_cache_entries Entries in the cache.",
                "# HELP spate_kafka_depth How deep it is.",
                "# HELP spate_kafka_fetch_duration_seconds Time that one fetch took.",
                "# HELP spate_kafka_schema_fetches_total Schemas fetched.",
                "# HELP spate_kafka_shadowed_depth How deep the other one is.",
                r#"spate_kafka_cache_entries{pipeline="orders",component="described",component_type="kafka"} 17"#,
                r#"spate_kafka_depth{pipeline="orders",component="described",component_type="kafka"} 4"#,
                r#"spate_kafka_fetch_duration_seconds_count{pipeline="orders",component="described",component_type="kafka"} 1"#,
                r#"spate_kafka_fetch_duration_seconds_sum{pipeline="orders",component="described",component_type="kafka"} 0.5"#,
                r#"spate_kafka_schema_fetches_total{pipeline="orders",component="described",component_type="kafka",registry="prod"} 3"#,
                r#"spate_kafka_shadowed_depth{pipeline="orders",component="described",component_type="kafka"} 5"#,
            ]
        );
    }

    #[test]
    fn custom_meter_inherits_standard_labels_and_namespace() {
        let rendered = render_local(|| {
            // A connector owns the `kafka` namespace: local names are
            // auto-prefixed `spate_kafka_`.
            let meter = Meter::new("orders", "orders_kafka", "kafka").with_namespace("kafka");
            meter
                .counter(&SCHEMA_FETCHES_TOTAL, Registry::new("prod"))
                .increment(3);
            meter.gauge(&CACHE_ENTRIES, ()).set(17.0);
            meter.histogram(&FETCH_DURATION_SECONDS, ()).record(0.012);

            // A pipeline author's default scope lands under `spate_custom_`.
            Meter::new("orders", "enrich", "map")
                .counter(&ORDERS_ENRICHED_TOTAL, ())
                .increment(9);

            // The same scope also builds a framework stage handle.
            let deser = DeserMetrics::new(meter.labels());
            deser.batch(510, 0, Duration::from_millis(1));
        });

        for needle in [
            // Auto-prefixed name; standard labels first, then the extra label.
            r#"spate_kafka_schema_fetches_total{pipeline="orders",component="orders_kafka",component_type="kafka",registry="prod"} 3"#,
            r#"spate_kafka_cache_entries{pipeline="orders",component="orders_kafka",component_type="kafka"} 17"#,
            r#"spate_kafka_fetch_duration_seconds_bucket{pipeline="orders",component="orders_kafka",component_type="kafka""#,
            // The author's default scope uses the `spate_custom_` bucket.
            r#"spate_custom_orders_enriched_total{pipeline="orders",component="enrich",component_type="map"} 9"#,
            // The framework handle from the same Meter carries the same labels.
            r#"spate_deser_records_total{pipeline="orders",component="orders_kafka",component_type="kafka",outcome="ok"} 510"#,
        ] {
            assert!(
                rendered.contains(needle),
                "rendered output missing `{needle}`:\n{rendered}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "reserved framework root")]
    fn custom_meter_rejects_reserved_namespace() {
        let _ = Meter::new("p", "c", "t").with_namespace("sink");
    }

    /// `coordination` has no framework emitter and stays a reserved root.
    #[test]
    #[should_panic(expected = "reserved framework root")]
    fn coordination_stays_a_reserved_namespace() {
        let _ = Meter::new("p", "c", "t").with_namespace("coordination");
    }

    /// `feed` is the runtime's root for the calls a source makes through its
    /// feed, so no custom family may claim it.
    #[test]
    #[should_panic(expected = "reserved framework root")]
    fn feed_is_a_reserved_namespace() {
        let _ = Meter::new("p", "c", "t").with_namespace("feed");
    }

    #[test]
    #[should_panic(expected = "lowercase")]
    fn custom_meter_rejects_invalid_namespace() {
        let _ = Meter::new("p", "c", "t").with_namespace("Bad Name");
    }

    #[test]
    fn for_component_scopes_by_role_and_gates_ineligible_types() {
        // A reserved component_type yields no Meter rather than panicking.
        assert!(Meter::for_component("source", MetricRole::Source, "p", "c").is_none());
        assert!(Meter::for_component("sink", MetricRole::Sink, "p", "c").is_none());
        // The `custom` author bucket is off-limits to component scoping, so it
        // too gets no Meter.
        assert!(Meter::for_component("custom", MetricRole::Sink, "p", "c").is_none());
        // `deserializer` is neither a reserved root nor `custom`, so it scopes a
        // family.
        assert!(Meter::for_component("deserializer", MetricRole::Deser, "p", "c").is_some());
        // A role segment inside a component_type is no alias: the runtime
        // appends the role itself, and the label differs from any other
        // component's.
        assert!(Meter::for_component("kafka_feed", MetricRole::Source, "p", "c").is_some());
        // A malformed or empty component_type (a legal label, an illegal name
        // segment) yields None, with one warn whose `reason` names the fault.
        for (component_type, reason) in [
            ("clickhouse-v2", "it is not a lowercase"),
            ("", "it is empty"),
        ] {
            let mut meter = None;
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                meter = Meter::for_component(component_type, MetricRole::Sink, "p", "c");
            });
            assert!(meter.is_none(), "{component_type:?}: {meter:?}");
            assert!(
                lines.len() == 1 && lines[0].contains(&format!("reason=\"{reason}")),
                "{component_type:?}: {}",
                lines.join("\n")
            );
        }

        let rendered = render_local(|| {
            Meter::for_component("kafka", MetricRole::Source, "orders", "orders_in")
                .expect("valid namespace")
                .counter(&BYTES_TOTAL, ())
                .increment(10);
            Meter::for_component("clickhouse", MetricRole::Sink, "orders", "orders_out")
                .expect("valid namespace")
                .counter(&BYTES_TOTAL, ())
                .increment(20);
        });
        // Role in the name; component_type is both namespace and label.
        assert!(rendered.contains(
            r#"spate_kafka_source_bytes_total{pipeline="orders",component="orders_in",component_type="kafka"} 10"#
        ));
        assert!(rendered.contains(
            r#"spate_clickhouse_sink_bytes_total{pipeline="orders",component="orders_out",component_type="clickhouse"} 20"#
        ));
    }

    /// A test outside the crate gets the `Meter` the runtime would hand the
    /// component: its families carry the role segment, and a component type
    /// the runtime opts out of yields none.
    #[test]
    fn runtime_scope_is_the_runtime_scope() {
        let rendered = render_local(|| {
            Meter::runtime_scope("kafka", MetricRole::Feed, "orders", "feed")
                .expect("kafka scopes a family")
                .counter(&BYTES_TOTAL, ())
                .increment(3);
        });
        assert!(
            rendered.contains(
                r#"spate_kafka_feed_bytes_total{pipeline="orders",component="feed",component_type="kafka"} 3"#
            ),
            "{rendered}"
        );
        assert!(Meter::runtime_scope("source", MetricRole::Source, "p", "c").is_none());
    }

    const KAFKA: &str = "kafka";
    const TSV: &str = "tsv";

    crate::metric! {
        in KAFKA.feed, TSV.deser;

        /// A metric of two scopes.
        SCOPED_TOTAL: CounterFamily<()> = "scoped_total";
        /// A gauge of two scopes.
        SCOPED: GaugeFamily<()> = "scoped";
        /// A histogram of two scopes.
        SCOPED_DURATION_SECONDS: HistogramFamily<()> = "scoped_duration_seconds";
    }

    /// Registers each scoped metric through each method.
    fn scoped_handles(meter: &Meter) -> [Box<dyn Fn() + '_>; 5] {
        [
            Box::new(|| drop(meter.counter(&SCOPED_TOTAL, ()))),
            Box::new(|| drop(meter.gauge(&SCOPED, ()))),
            Box::new(|| drop(meter.histogram(&SCOPED_DURATION_SECONDS, ()))),
            Box::new(|| drop(meter.try_claim_gauge(&SCOPED, ()))),
            Box::new(|| drop(meter.claim_gauge_or_shadow(&SCOPED, ()))),
        ]
    }

    /// A connector's test finds a metric that it registers in a role, or under
    /// a component type, that the declaration does not list.
    #[test]
    fn runtime_scope_refuses_a_metric_declared_for_another_scope() {
        let scope = |component_type, role| {
            Meter::runtime_scope(component_type, role, "p", "scoped").expect("scopes a family")
        };
        for (component_type, role, own) in [
            (KAFKA, MetricRole::Source, r#"("kafka", "source")"#),
            (KAFKA, MetricRole::Deser, r#"("kafka", "deser")"#),
            (TSV, MetricRole::Feed, r#"("tsv", "feed")"#),
        ] {
            let meter = scope(component_type, role);
            let expected = format!(
                "is declared for the scopes [(\"kafka\", \"feed\"), (\"tsv\", \"deser\")], \
                 and this `Meter` has the scope {own}"
            );
            for register in &scoped_handles(&meter) {
                panics_with(register, &expected);
            }
            // A metric with no scope registers anywhere.
            let _ = meter.counter(&HITS_TOTAL, ());
        }
        for (component_type, role) in [(KAFKA, MetricRole::Feed), (TSV, MetricRole::Deser)] {
            for register in &scoped_handles(&scope(component_type, role)) {
                register();
            }
        }
    }

    crate::metric_label! {
        /// A label that two roles set.
        struct FeedLabel: "feed_label" in feed, deser;
    }
    crate::metric! {
        /// A counter that some roles label.
        ROLE_TOTAL: CounterFamily<Option<FeedLabel>> = "role_total";
        /// A gauge that some roles label.
        ROLE: GaugeFamily<Option<FeedLabel>> = "role";
        /// A histogram that some roles label.
        ROLE_SECONDS: HistogramFamily<Option<FeedLabel>> = "role_seconds";
        /// A gauge with the label at any position of a pair.
        ROLE_PAIR: GaugeFamily<(Option<FeedLabel>, Option<Tier>)> = "role_pair";
        /// A gauge with the label second in a pair.
        ROLE_SECOND: GaugeFamily<(Tier, FeedLabel)> = "role_second";
        /// A gauge with the label first in a triple.
        ROLE_FIRST_OF_3: GaugeFamily<(FeedLabel, (), ())> = "role_first_of_3";
        /// A gauge with the label second in a triple.
        ROLE_SECOND_OF_3: GaugeFamily<((), FeedLabel, ())> = "role_second_of_3";
        /// A gauge with the label third in a triple.
        ROLE_THIRD_OF_3: GaugeFamily<((), (), FeedLabel)> = "role_third_of_3";
    }

    /// Registers a family through each method with `label`, and then, when it
    /// is present, at each position of a pair and a triple.
    fn role_handles(meter: &Meter, label: Option<FeedLabel>) -> Vec<Box<dyn Fn() + '_>> {
        let l = label.clone();
        let of = move || l.clone();
        let (a, b, c, d, e, f) = (
            of.clone(),
            of.clone(),
            of.clone(),
            of.clone(),
            of.clone(),
            of,
        );
        let mut out: Vec<Box<dyn Fn() + '_>> = vec![
            Box::new(move || drop(meter.counter(&ROLE_TOTAL, a()))),
            Box::new(move || drop(meter.gauge(&ROLE, b()))),
            Box::new(move || drop(meter.histogram(&ROLE_SECONDS, c()))),
            Box::new(move || drop(meter.try_claim_gauge(&ROLE, d()))),
            Box::new(move || drop(meter.claim_gauge_or_shadow(&ROLE, e()))),
            Box::new(move || drop(meter.gauge(&ROLE_PAIR, (f(), None)))),
        ];
        if let Some(label) = label {
            let of = move || label.clone();
            let (a, b, c, d) = (of.clone(), of.clone(), of.clone(), of);
            out.push(Box::new(move || {
                drop(meter.gauge(&ROLE_SECOND, (Tier::new("t"), a())));
            }));
            out.push(Box::new(move || {
                drop(meter.gauge(&ROLE_FIRST_OF_3, (b(), (), ())))
            }));
            out.push(Box::new(move || {
                drop(meter.gauge(&ROLE_SECOND_OF_3, ((), c(), ())))
            }));
            out.push(Box::new(move || {
                drop(meter.gauge(&ROLE_THIRD_OF_3, ((), (), d())))
            }));
        }
        out
    }

    /// A connector's test finds a label that its role does not set. The label
    /// left out registers, and so does the label in each role that it lists.
    #[test]
    fn runtime_scope_refuses_a_label_of_another_role() {
        let scope = |role| Meter::runtime_scope(KAFKA, role, "p", "role").expect("scopes a family");
        let label = || Some(FeedLabel::new("x"));
        for (role, name) in [(MetricRole::Source, "source"), (MetricRole::Sink, "sink")] {
            let meter = scope(role);
            let expected =
                format!("has the label `feed_label`, which the role `{name}` does not set");
            for register in &role_handles(&meter, label()) {
                panics_with(register, &expected);
            }
            for register in &role_handles(&meter, None) {
                register();
            }
        }
        for role in [MetricRole::Feed, MetricRole::Deser] {
            for register in &role_handles(&scope(role), label()) {
                register();
            }
        }
    }

    /// A deserializer that wraps another can report a type of its own, and its
    /// pipeline has to start. So only `Meter::runtime_scope` holds a metric to
    /// its scopes, and a label to its roles.
    #[test]
    fn a_production_meter_registers_a_metric_of_any_scope() {
        for meter in [
            Meter::for_component("my_tsv", MetricRole::Deser, "p", "any").expect("scopes a family"),
            Meter::new("p", "any", "map"),
            Meter::new("p", "any", "map").with_namespace("connector"),
            Meter::runtime_scope("my_tsv", MetricRole::Deser, "p", "any")
                .expect("scopes a family")
                .with_namespace("connector"),
        ] {
            for register in &scoped_handles(&meter) {
                register();
            }
        }
        let source =
            Meter::for_component(KAFKA, MetricRole::Source, "p", "any").expect("scopes a family");
        for register in &role_handles(&source, Some(FeedLabel::new("x"))) {
            register();
        }
    }

    /// Pins the `# Panics` section of the methods for a label, in a namespace
    /// of each kind.
    #[test]
    fn every_handle_refuses_a_label_that_shadows_or_repeats_a_key() {
        crate::metric! {
            /// A counter with a shadowing label.
            SHADOW_TOTAL: CounterFamily<Shadow> = "shadow_total";
            /// A gauge with a shadowing label.
            SHADOW: GaugeFamily<Shadow> = "shadow";
            /// A histogram with a shadowing label.
            SHADOW_SECONDS: HistogramFamily<Shadow> = "shadow_seconds";
            /// A counter with a repeated key.
            REPEAT_TOTAL: CounterFamily<(Tier, Tier)> = "repeat_total";
            /// A gauge with a repeated key.
            REPEAT: GaugeFamily<(Tier, Tier)> = "repeat";
            /// A histogram with a repeated key.
            REPEAT_SECONDS: HistogramFamily<(Tier, Tier)> = "repeat_seconds";
        }
        let shadow = || Shadow::new("x");
        let repeat = || (Tier::new("a"), Tier::new("b"));
        for m in &[
            Meter::new("p", "c", "t"),
            Meter::new("p", "c", "t").with_namespace("connector"),
            Meter::for_component("connector", MetricRole::Feed, "p", "c").expect("scopes a family"),
        ] {
            let expected = "shadows a standard label";
            panics_with(&|| drop(m.counter(&SHADOW_TOTAL, shadow())), expected);
            panics_with(&|| drop(m.gauge(&SHADOW, shadow())), expected);
            panics_with(&|| drop(m.histogram(&SHADOW_SECONDS, shadow())), expected);
            panics_with(&|| drop(m.try_claim_gauge(&SHADOW, shadow())), expected);
            panics_with(
                &|| drop(m.claim_gauge_or_shadow(&SHADOW, shadow())),
                expected,
            );
            let expected = "is repeated";
            panics_with(&|| drop(m.counter(&REPEAT_TOTAL, repeat())), expected);
            panics_with(&|| drop(m.gauge(&REPEAT, repeat())), expected);
            panics_with(&|| drop(m.histogram(&REPEAT_SECONDS, repeat())), expected);
            panics_with(&|| drop(m.try_claim_gauge(&REPEAT, repeat())), expected);
            panics_with(
                &|| drop(m.claim_gauge_or_shadow(&REPEAT, repeat())),
                expected,
            );
        }
    }

    /// Only a whole segment is reserved, so a name that merely holds a role's
    /// letters registers.
    #[test]
    fn a_local_name_may_hold_the_letters_of_a_role() {
        crate::metric! {
            /// Leads with the letters of a role.
            FEEDBACK_TOTAL: CounterFamily<()> = "feedback_total";
            /// Holds the letters of a role.
            X_SOURCED_TOTAL: CounterFamily<()> = "x_sourced_total";
        }
        let _ = Meter::new("p", "c", "t").counter(&FEEDBACK_TOTAL, ());
        let _ = Meter::new("p", "c", "t").counter(&X_SOURCED_TOTAL, ());
    }

    /// Runs `register` and asserts that it panics with a message holding
    /// `expected`.
    fn panics_with(register: &dyn Fn(), expected: &str) {
        let Err(payload) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(register)) else {
            panic!("no panic; expected one holding `{expected}`");
        };
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .expect("a text message");
        assert!(message.contains(expected), "{message}");
    }

    /// A role segment anywhere in an author's namespace would let the
    /// namespace spell a family the runtime scopes by role
    /// (`spate_<component_type>_<role>_*`).
    #[test]
    fn an_author_namespace_may_not_hold_a_role_segment() {
        for segment in names::ROLE_SEGMENTS {
            let expected = format!("role segment `{segment}`");
            for namespace in [
                format!("kafka_{segment}"),
                format!("kafka_{segment}_lag"),
                format!("acme_http_{segment}"),
                format!("a_b_c_{segment}_d"),
            ] {
                panics_with(
                    &|| drop(Meter::new("p", "c", "t").with_namespace(&namespace)),
                    &expected,
                );
            }
        }
    }

    /// A namespace led by a reserved root would put an author's family inside
    /// the framework's `spate_<root>_*` taxonomy, where a counter sums into a
    /// framework series and a gauge overwrites one.
    #[test]
    fn a_namespace_led_by_a_reserved_root_is_refused() {
        let mut cases: Vec<(String, &str)> = names::RESERVED_ROOTS
            .iter()
            .map(|root| (format!("{root}_x"), *root))
            .collect();
        cases.push(("source_active".to_owned(), "source"));
        cases.push(("source_records".to_owned(), "source"));
        for (namespace, root) in &cases {
            panics_with(
                &|| drop(Meter::new("p", "c", "t").with_namespace(namespace)),
                &format!("begins with the reserved framework root `{root}`"),
            );
        }
    }

    /// Only whole segments are reserved, so a namespace that holds a role's or
    /// a root's letters registers.
    #[test]
    fn a_namespace_may_hold_the_letters_of_a_role_or_a_root() {
        for namespace in [
            "sinkhole",
            "kafka_feeder",
            "deserializer",
            "queued",
            "json_probe",
        ] {
            let _ = Meter::new("p", "c", "t")
                .with_namespace(namespace)
                .counter(&HITS_TOTAL, ());
        }
    }

    /// A `component_type` led by a reserved root gets no `Meter`, with a warn
    /// that names the root. A whole reserved root stays a silent opt-out.
    #[test]
    fn a_component_type_led_by_a_reserved_root_warns_and_opts_out() {
        let mut led = None;
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            led = Meter::for_component("source_x", MetricRole::Source, "p", "c");
        });
        assert!(led.is_none(), "{led:?}");
        assert_eq!(lines.len(), 1, "{}", lines.join("\n"));
        assert!(
            lines[0].contains("reserved framework root `source`")
                && lines[0].contains("component_type=\"source_x\"")
                && !lines[0].contains("lowercase"),
            "{}",
            lines[0]
        );

        let mut whole = None;
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            whole = Meter::for_component("source", MetricRole::Source, "p", "c");
        });
        assert!(whole.is_none(), "{whole:?}");
        assert!(lines.is_empty(), "{}", lines.join("\n"));
    }

    /// An author's `Meter` refuses a role segment anywhere in a local name,
    /// on every handle. The namespace an author names never holds one, so a
    /// role in the local name is the only way left to spell a role-scoped
    /// family (`acme` with `http_sink_x_total` against the `acme_http` sink's
    /// `x_total`). A `Meter` the runtime scoped already carries its role, so it
    /// refuses only a leading one.
    #[test]
    fn an_author_local_name_may_not_hold_a_role_segment() {
        let runtime = || {
            Meter::for_component("connector", MetricRole::Feed, "p", "c").expect("scopes a family")
        };
        let authors = [
            Meter::new("p", "c", "t"),
            Meter::new("p", "c", "t").with_namespace("connector"),
            runtime().with_namespace("connector"),
        ];
        for segment in names::ROLE_SEGMENTS {
            let expected = format!("the role segment `{segment}`");
            for name in [
                format!("x_{segment}"),
                format!("http_{segment}_x"),
                format!("a_b_c_{segment}_d"),
            ] {
                let counter =
                    CounterFamily::<()>::declare(format!("{name}_total").leak(), "D.", &[]);
                let name = name.leak();
                let gauge = GaugeFamily::<()>::declare(name, "D.", &[]);
                let histogram = HistogramFamily::<()>::declare(name, "D.", &[]);
                for meter in &authors {
                    panics_with(&|| drop(meter.counter(&counter, ())), &expected);
                    panics_with(&|| drop(meter.gauge(&gauge, ())), &expected);
                    panics_with(&|| drop(meter.histogram(&histogram, ())), &expected);
                    panics_with(&|| drop(meter.try_claim_gauge(&gauge, ())), &expected);
                    panics_with(&|| drop(meter.claim_gauge_or_shadow(&gauge, ())), &expected);
                }
                let _ = runtime().counter(&counter, ());
            }
        }
    }

    #[test]
    fn duration_histograms_use_configured_buckets() {
        let rendered = render_local(|| {
            let src = SourceMetrics::new(&labels("buckets"));
            src.poll_duration(Duration::from_millis(3));
        });
        assert!(
            rendered.contains(r#"le="0.005""#),
            "expected a 5ms bucket boundary:\n{rendered}"
        );
        assert!(
            rendered.contains("spate_source_poll_duration_seconds_bucket"),
            "expected histogram exposition:\n{rendered}"
        );
    }

    /// Consumer lag is the only golden signal with no aggregate series, so it
    /// must publish whatever `per_partition_detail` is set to. A cardinality
    /// knob that could delete it would silently restore the "backlogged
    /// consumer reports nothing" failure.
    #[test]
    fn source_lag_publishes_independently_of_partition_detail() {
        let rendered = render_local(|| {
            let src = SourceMetrics::new(&labels("lag_ungated"));
            src.set_partition_lag(PartitionId(1), 5);
        });
        assert!(
            rendered.contains(
                r#"spate_source_lag_records{pipeline="orders",component="lag_ungated",component_type="kafka",partition="1"} 5"#
            ),
            "lag must publish without any detail flag:\n{rendered}"
        );
    }

    /// Unmeasured lag must be absent, never `0`. A registered-but-unwritten
    /// gauge renders a zero indistinguishable from "caught up"; this family
    /// read 0 on every Kafka pipeline for 14 days.
    #[test]
    fn unmeasured_source_lag_registers_no_series() {
        let rendered = render_local(|| {
            let src = SourceMetrics::new(&labels("lag_unmeasured"));
            src.batch(10, 100);
        });
        assert!(
            !rendered.contains("spate_source_lag_records"),
            "lag must be absent until measured:\n{rendered}"
        );
    }

    #[test]
    fn per_partition_series_are_gated_and_retained() {
        // Distinct component labels: both instances share a family name, so
        // the gated one needs its own series to be provably absent. Its
        // *unlabeled* aggregate is registered eagerly either way; only the
        // `partition`-labeled series are gated.
        let gated_labels = ComponentLabels::new("orders", "gated_checkpoint", "checkpoint");
        let rendered = render_local(|| {
            let gated = CheckpointMetrics::new(&gated_labels, false);
            gated.set_partition_pending(PartitionId(1), 5);

            let detailed = CheckpointMetrics::new(&labels("detailed_checkpoint"), true);
            detailed.set_partition_pending(PartitionId(1), 5);
            detailed.set_partition_pending(PartitionId(2), 9);
            detailed.retain_partitions(&[PartitionId(2)]);
            // Only partition 2 survives; partition 1 is zeroed on the way out
            // (the exporter cannot delete a series, so the retention has to
            // leave a truthful value behind rather than a stale 5).
            detailed.set_partition_pending(PartitionId(2), 11);
        });
        let gated_series_leaked = spate_test::metric_series(
            &rendered,
            "spate_checkpoint_pending_batches",
            &[("component", "gated_checkpoint")],
        )
        .iter()
        .any(|sample| sample.labels.iter().any(|(key, _)| key == "partition"));
        assert!(
            !gated_series_leaked,
            "per-partition checkpoint detail must be gated off:\n{rendered}"
        );
        assert!(rendered.contains(
            r#"spate_checkpoint_pending_batches{pipeline="orders",component="detailed_checkpoint",component_type="kafka",partition="2"} 11"#
        ));
        // The retained half, asserted on the partition that was dropped. It
        // must read 0, not the 5 it last held; without the zeroing this line
        // still renders `5`.
        assert!(
            rendered.contains(
                r#"spate_checkpoint_pending_batches{pipeline="orders",component="detailed_checkpoint",component_type="kafka",partition="1"} 0"#
            ),
            "a retained-out partition must be zeroed, not left stale:\n{rendered}"
        );
    }

    #[test]
    fn state_gauge_flips_exactly_one_state() {
        let rendered = render_local(|| {
            let pl = PipelineMetrics::new(&labels("state_gauge"), "0.1.0");
            pl.set_state(PipelineState::Draining);
        });
        assert!(rendered.contains(r#"state="draining"} 1"#));
        for other in ["starting", "running", "failed"] {
            assert!(
                rendered.contains(&format!(r#"state="{other}"}} 0"#)),
                "state `{other}` should read 0:\n{rendered}"
            );
        }
    }

    /// Pins that every declared histogram renders with configured buckets,
    /// and that a second-scale family records into the second-scale grid.
    #[test]
    #[expect(
        clippy::disallowed_macros,
        reason = "renders every declared name without a stage"
    )]
    fn every_histogram_renders_buckets() {
        let rendered = render_local(|| {
            for name in names::HISTOGRAMS {
                metrics::histogram!(*name).record(0.5);
            }
        });
        for name in names::HISTOGRAMS {
            assert!(
                rendered.contains(&format!("{name}_bucket{{")),
                "`{name}` renders without buckets:\n{rendered}"
            );
        }
        let series = "spate_e2e_latency_seconds_bucket";
        assert!(
            rendered.contains(&format!(r#"{series}{{le="0.5"}} 1"#)),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!(r#"{series}{{le="0.25"}} 0"#)),
            "{rendered}"
        );
    }

    #[test]
    fn noop_exporter_renders_empty() {
        let handle = install(&MetricsSettings {
            exporter: Exporter::None,
            ..MetricsSettings::default()
        })
        .expect("noop install");
        assert_eq!(handle.render(), "");
        assert!(
            !handle.exports(),
            "the admin server keys /metrics off this: a no-op exporter has \
             no exposition to serve"
        );
        handle.upkeep_tick(); // must not panic
    }

    /// Pins install, register, render and upkeep through the process-global
    /// recorder, and that `Exporter::None` leaves handles recording into it.
    #[test]
    fn install_prometheus_end_to_end() {
        let handle = install(&MetricsSettings::default()).expect("first install succeeds");
        assert!(
            handle.exports(),
            "a Prometheus handle renders an exposition"
        );

        let pl = PipelineMetrics::new(&labels("install_e2e"), "0.1.0");
        pl.set_threads(4);

        let rendered = handle.render();
        assert!(rendered.contains("spate_pipeline_info"));
        assert!(rendered.contains("spate_pipeline_threads"));
        assert!(
            spate_test::metric_value(&rendered, "process_cpu_seconds_total", &[]).is_some(),
            "process collector wired under the standard name:\n{rendered}"
        );

        handle.upkeep_tick();
        let render_fn = handle.render_fn();
        assert!(render_fn().contains("spate_pipeline_threads"));

        // Install is idempotent. A second call returns the SAME exporter, so
        // handles registered between the two calls stay visible. User code
        // installs early, registers sink handles, and the runtime's own
        // install() reuses the exporter.
        let shard = SinkShardMetrics::new(
            &labels("install_e2e"),
            7,
            &["reuse-7-0".into()],
            E2eBasis::Ingest,
        );
        shard.flushed(FlushReason::Rows, 10, 1_000, Duration::from_millis(3));
        shard.e2e_observed(Duration::from_millis(25), NO_EVENT_TIME_MS);
        let second = install(&MetricsSettings::default()).expect("second install reuses");
        let rendered = second.render();
        assert!(
            rendered.contains("spate_sink_records_total"),
            "handles registered before the second install render through it:\n{rendered}"
        );
        assert!(rendered.contains("spate_e2e_latency_seconds"));

        // Exporter::None never claims the process slot.
        let noop = install(&MetricsSettings {
            exporter: Exporter::None,
            ..MetricsSettings::default()
        })
        .expect("noop install");
        assert!(noop.render().is_empty());
        let deser = DeserMetrics::new(&labels("install_e2e_none"));
        deser.dropped(3);
        let rendered = handle.render();
        assert!(
            rendered.contains(
                r#"spate_deser_records_dropped_total{pipeline="orders",component="install_e2e_none",component_type="kafka",reason="skip_policy"} 3"#
            ),
            "a handle built under Exporter::None records into the installed recorder:\n{rendered}"
        );
        assert!(
            install(&MetricsSettings::default())
                .expect("prometheus still reusable")
                .render()
                .contains("spate_pipeline_info")
        );
    }

    /// A `Meter` scope for one claimed-gauge test, under a two-segment
    /// namespace like the `<component_type>_<role>` scope the runtime mints.
    fn claim_scope(component: &str) -> Meter {
        Meter::new("orders", component.to_owned(), "kafka").with_namespace("conn_role")
    }

    #[test]
    fn a_second_live_claim_on_a_gauge_is_refused() {
        let recorder = configured_builder().expect("buckets").build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let meter = claim_scope("claim_refused");
            let owner = meter.try_claim_gauge(&DEPTH, ()).expect("free series");
            owner.set(5.0);
            assert_eq!(gauge_value(&handle.render(), "spate_conn_role_depth"), 5.0);
            assert!(matches!(
                meter.try_claim_gauge(&DEPTH, ()),
                Err(MetricsError::DuplicateSeries(_))
            ));
        });
    }

    /// A sink check's gauge reads `0` before any round, and a second handle
    /// on the same sink is refused while the first lives (INV-10).
    #[test]
    fn a_sink_check_gauge_starts_at_zero_and_has_one_owner() {
        let recorder = configured_builder().expect("buckets").build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let labels = labels("check_owner");
            let owner = SinkCheckMetrics::try_new(&labels).expect("free series");
            let failing = || gauge_value(&handle.render(), names::SINK_CHECK_FAILING);
            assert_eq!(failing(), 0.0, "a check that has not run has not failed");
            owner.set_failing(true);
            assert_eq!(failing(), 1.0);
            assert!(matches!(
                SinkCheckMetrics::try_new(&labels),
                Err(MetricsError::DuplicateSeries(_))
            ));
            owner.set_failing(false);
            assert_eq!(failing(), 0.0);
            drop(owner);
            SinkCheckMetrics::try_new(&labels).expect("the claim frees with its owner");
        });
    }

    /// Pins that a sink's check series and its shard series are separate
    /// claims, so a checked sink builds both.
    #[test]
    fn a_sink_check_claim_does_not_collide_with_its_shards() {
        let labels = labels("check_beside_shard");
        let _shard = SinkShardMetrics::try_new(&labels, 0, &["r0".into()], E2eBasis::Ingest)
            .expect("free series");
        SinkCheckMetrics::try_new(&labels).expect("a check claim beside a shard claim");
    }

    /// A sink's probe gauges read `0` before any round, move one replica at a
    /// time, and have one owner (INV-10). A shard or a label the sink does not
    /// have moves none.
    #[test]
    fn a_sink_probe_gauge_starts_at_zero_and_has_one_owner() {
        let recorder = configured_builder().expect("buckets").build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let labels = labels("probe_owner");
            let replicas = [vec!["a".to_owned(), "b".to_owned()], vec!["c".to_owned()]];
            let owner = SinkProbeMetrics::try_new(&labels, &replicas).expect("free series");
            let failing = || {
                ["a", "b", "c"].map(|replica| {
                    spate_test::metric_value(
                        &handle.render(),
                        names::SINK_REPLICA_PROBE_FAILING,
                        &[("replica", replica)],
                    )
                    .expect("registered at build")
                })
            };
            assert_eq!(failing(), [0.0; 3], "a replica not asked has not failed");
            owner.set_failing(0, "b", true);
            owner.set_failing(1, "c", true);
            assert_eq!(failing(), [0.0, 1.0, 1.0]);
            owner.set_failing(0, "c", true);
            owner.set_failing(2, "a", true);
            owner.clear(2);
            assert_eq!(failing(), [0.0, 1.0, 1.0]);
            owner.clear(0);
            assert_eq!(failing(), [0.0, 0.0, 1.0]);
            assert!(matches!(
                SinkProbeMetrics::try_new(&labels, &replicas),
                Err(MetricsError::DuplicateSeries(_))
            ));
            owner.set_failing(1, "c", false);
            assert_eq!(failing(), [0.0; 3]);
            drop(owner);
            SinkProbeMetrics::try_new(&labels, &replicas).expect("the claim frees with its owner");
        });
    }

    /// Pins that a sink's shard, check and probe series are separate claims,
    /// so a sink with all three builds.
    #[test]
    fn a_sink_probe_claim_does_not_collide_with_its_shards_or_check() {
        let labels = labels("probe_beside_shard");
        let replicas = vec!["r0".to_owned()];
        let _shard = SinkShardMetrics::try_new(&labels, 0, &replicas, E2eBasis::Ingest)
            .expect("free series");
        let _check = SinkCheckMetrics::try_new(&labels).expect("a check claim beside a shard");
        SinkProbeMetrics::try_new(&labels, &[replicas]).expect("a probe claim beside both");
    }

    /// Both gauges come through the infallible path, so the owner's claim is
    /// taken there too.
    #[test]
    fn a_shadow_gauge_cannot_overwrite_its_owner() {
        let recorder = configured_builder().expect("buckets").build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let meter = claim_scope("claim_shadowed");
            let owner = meter.claim_gauge_or_shadow(&DEPTH, ());
            owner.set(5.0);
            owner.increment(2.0);
            let shadow = meter.claim_gauge_or_shadow(&DEPTH, ());
            shadow.set(9.0);
            shadow.increment(1.0);
            assert_eq!(gauge_value(&handle.render(), "spate_conn_role_depth"), 7.0);
        });
    }

    /// A pipeline rebuilt sequentially in one process re-claims its gauges.
    #[test]
    fn dropping_a_claimed_gauge_frees_its_series() {
        let meter = claim_scope("claim_dropped");
        let owner = meter.try_claim_gauge(&DEPTH, ()).expect("free series");
        assert!(meter.try_claim_gauge(&DEPTH, ()).is_err());
        drop(owner);
        meter
            .try_claim_gauge(&DEPTH, ())
            .expect("the drop freed the series");
    }

    crate::metric! {
        /// A gauge with two labels.
        ZONED_DEPTH: GaugeFamily<(Tier, Zone)> = "zoned_depth";
        /// `ZONED_DEPTH` with its labels in the other order.
        ZONED_DEPTH_SWAPPED: GaugeFamily<(Zone, Tier)> = "zoned_depth";
        /// `ZONED_DEPTH` with another second key.
        ZONED_DEPTH_AREA: GaugeFamily<(Tier, Area)> = "zoned_depth";
        /// `ZONED_DEPTH` with one label.
        ZONED_DEPTH_TIER: GaugeFamily<Tier> = "zoned_depth";
        /// Another gauge with the labels of `ZONED_DEPTH`.
        ZONED_SIZE: GaugeFamily<(Tier, Zone)> = "zoned_size";
    }

    #[test]
    fn gauge_claims_separate_by_every_key_part() {
        let labels = |tier: &'static str, zone: &'static str| (Tier::new(tier), Zone::new(zone));
        let base = claim_scope("claim_parts");
        let _held = base
            .try_claim_gauge(&ZONED_DEPTH, labels("x", "a"))
            .expect("free series");
        let other_type = Meter::new("orders", "claim_parts", "json").with_namespace("conn_role");
        let other_pipeline =
            Meter::new("payments", "claim_parts", "kafka").with_namespace("conn_role");
        let other_component = claim_scope("claim_parts_other");
        let same = labels("x", "a");
        for (part, claim) in [
            (
                "pipeline",
                other_pipeline.try_claim_gauge(&ZONED_DEPTH, same.clone()),
            ),
            (
                "component",
                other_component.try_claim_gauge(&ZONED_DEPTH, same.clone()),
            ),
            (
                "component_type",
                other_type.try_claim_gauge(&ZONED_DEPTH, same.clone()),
            ),
            ("gauge name", base.try_claim_gauge(&ZONED_SIZE, same)),
            (
                "label key",
                base.try_claim_gauge(&ZONED_DEPTH_AREA, (Tier::new("x"), Area::new("a"))),
            ),
            (
                "first label value",
                base.try_claim_gauge(&ZONED_DEPTH, labels("y", "a")),
            ),
            (
                "second label value",
                base.try_claim_gauge(&ZONED_DEPTH, labels("x", "b")),
            ),
            (
                "number of labels",
                base.try_claim_gauge(&ZONED_DEPTH_TIER, Tier::new("x")),
            ),
        ] {
            assert!(
                claim.is_ok(),
                "a different {part} is a different series and must claim"
            );
        }
    }

    /// The facade treats labels in any order as one series.
    #[test]
    fn extra_label_order_does_not_split_a_claim() {
        let meter = claim_scope("claim_order");
        let _held = meter
            .try_claim_gauge(&ZONED_DEPTH, (Tier::new("x"), Zone::new("a")))
            .expect("free series");
        assert!(matches!(
            meter.try_claim_gauge(&ZONED_DEPTH_SWAPPED, (Zone::new("a"), Tier::new("x"))),
            Err(MetricsError::DuplicateSeries(_))
        ));
    }

    /// `conn_role` with `depth` and `conn` with `role_depth` are both
    /// `spate_conn_role_depth`.
    #[test]
    fn two_namespaces_spelling_one_series_share_a_claim() {
        let _held = claim_scope("claim_spelling")
            .try_claim_gauge(&DEPTH, ())
            .expect("free series");
        let other = Meter::new("orders", "claim_spelling", "kafka").with_namespace("conn");
        assert!(matches!(
            other.try_claim_gauge(&ROLE_DEPTH, ()),
            Err(MetricsError::DuplicateSeries(_))
        ));
    }

    /// Pins existing behaviour: a gauge key and a handle-set key on equal
    /// labels never meet.
    #[test]
    fn a_gauge_claim_does_not_collide_with_a_stage_claim() {
        let _stage = SourceMetrics::try_new(&labels("claim_vs_stage")).expect("free series");
        claim_scope("claim_vs_stage")
            .try_claim_gauge(&DEPTH, ())
            .expect("a gauge claim beside a stage claim");
    }

    #[test]
    fn a_shadowed_gauge_claim_logs_its_series() {
        let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
            let meter = claim_scope("claim_logged");
            let _owner = meter.claim_gauge_or_shadow(&DEPTH, ());
            let _shadow = meter.claim_gauge_or_shadow(&DEPTH, ());
        });
        let series = "series=spate_conn_role_depth_|orders|claim_logged|kafka|[]";
        let reported: Vec<&String> = lines.iter().filter(|l| l.contains(series)).collect();
        assert_eq!(reported.len(), 1, "{}", lines.join("\n"));
    }

    #[test]
    fn a_refusing_scope_reports_a_shadowed_gauge_claim() {
        let meter = claim_scope("claim_scope_refused");
        let _owner = meter.claim_gauge_or_shadow(&DEPTH, ());
        let refused = refusing_shadows(|| meter.claim_gauge_or_shadow(&DEPTH, ()));
        let Err(MetricsError::DuplicateSeries(key)) = refused else {
            panic!("expected a duplicate series, got {refused:?}");
        };
        assert_eq!(
            key,
            "spate_conn_role_depth_|orders|claim_scope_refused|kafka|[]"
        );
    }

    /// A shadow taken outside any scope, or inside an inner one, does not
    /// fail a scope that took none itself.
    #[test]
    fn a_refusing_scope_sees_only_its_own_shadows() {
        let meter = claim_scope("claim_scope_nested");
        let _owner = meter.claim_gauge_or_shadow(&DEPTH, ());
        let _outside = meter.claim_gauge_or_shadow(&DEPTH, ());
        let outer = refusing_shadows(|| {
            let inner = refusing_shadows(|| meter.claim_gauge_or_shadow(&DEPTH, ()));
            assert!(inner.is_err(), "the inner scope took the shadow");
        });
        assert!(outer.is_ok(), "{outer:?}");
    }

    /// An inner scope that took no shadow leaves the outer scope's earlier one.
    #[test]
    fn an_inner_refusing_scope_keeps_the_outer_scopes_shadow() {
        let meter = claim_scope("claim_scope_outer");
        let _owner = meter.claim_gauge_or_shadow(&DEPTH, ());
        let outer = refusing_shadows(|| {
            let _shadow = meter.claim_gauge_or_shadow(&DEPTH, ());
            refusing_shadows(|| ()).expect("the inner scope took no shadow");
        });
        assert!(
            matches!(outer, Err(MetricsError::DuplicateSeries(_))),
            "{outer:?}"
        );
    }
}
