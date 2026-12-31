//! Metric and label name constants, the single source of truth for the
//! taxonomy documented in [the metrics reference].
//!
//! Each framework metric is declared once, in `metric_families!`, with its
//! name, its labels and its description. The description is the rustdoc of the
//! name, the `HELP` text on `/metrics`, and the row in the metrics reference.
//! Nothing else may hard-code a metric name. Names follow [the naming rules].
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics
//! [the naming rules]: https://spate.kainth.dev/docs/user/extending/instrumenting-connectors#contracts

use super::deser::DeserDropReason;
use super::family::{Partition, Queue, Replica, Shard, Version, metric_families};
#[cfg(not(loom))]
use super::feed::FeedOp;
use super::labels::Outcome;
use super::operator::{OperatorDropReason, OperatorErrorType};
use super::pipeline::PipelineState;
use super::sink::FlushReason;
use super::source::{RebalanceEvent, SourceOp};
use crate::error::ErrorClass;
#[cfg(not(loom))]
use crate::feed::FeedErrorKind;

// Standard labels attached to every framework metric.

/// Pipeline name label.
pub const L_PIPELINE: &str = "pipeline";
/// Component instance id label (e.g. `orders_kafka`).
pub const L_COMPONENT: &str = "component";
/// Component implementation label (e.g. `kafka`, `clickhouse`, `map`).
pub const L_COMPONENT_TYPE: &str = "component_type";

// Metric-specific labels.

/// Source partition label (cardinality-gated by `per_partition_detail`).
pub const L_PARTITION: &str = "partition";
/// Sink shard label.
pub const L_SHARD: &str = "shard";
/// Sink replica label.
pub const L_REPLICA: &str = "replica";
/// Drop reason label (`filtered`, `skip_policy`).
pub const L_REASON: &str = "reason";
/// Outcome label (`ok`, `error`).
pub const L_OUTCOME: &str = "outcome";
/// Rebalance event label (`assign`, `revoke`).
pub const L_EVENT: &str = "event";
/// Error class label. [`SINK_ERRORS_TOTAL`] carries the class the connector
/// assigned (`retryable`, `record_level`, `fatal`); [`OPERATOR_ERRORS_TOTAL`]
/// carries what the stage did with the error (`record_level`, `fatal`);
/// [`SOURCE_ERRORS_TOTAL`] carries the class the source assigned
/// (`retryable`, `record_level`, `fatal`); [`FEED_ERRORS_TOTAL`] carries the
/// feed's error kind (`gone`, `refused`, `retryable`, `fatal`).
pub const L_ERROR_TYPE: &str = "error_type";
/// Queue edge label (`<upstream>-><downstream>`).
pub const L_QUEUE: &str = "queue";
/// Pipeline state label (`starting`, `running`, `draining`, `failed`).
pub const L_STATE: &str = "state";
/// Build version label on `spate_pipeline_info`.
pub const L_VERSION: &str = "version";
/// Call label. The feed families carry the feed's call (`receive`, `renew`,
/// `acknowledge`, `fail`, `hand_back`, `publish`); [`SOURCE_ERRORS_TOTAL`]
/// carries the source's (`poll`, `poll_events`).
pub const L_OP: &str = "op";

metric_families! {
    /// Every counter name (must end in `_total`).
    COUNTERS: CounterFamily {
        // Source.

        /// Records that the source returned, counted before deserialization.
        SOURCE_RECORDS_TOTAL() = "spate_source_records_total",
        /// Payload bytes that the source returned.
        SOURCE_BYTES_TOTAL() = "spate_source_bytes_total",
        /// Assignments and revocations that the source reported. Each one
        /// counts once, however many lanes it carries.
        SOURCE_REBALANCES_TOTAL(RebalanceEvent) = "spate_source_rebalances_total",
        /// Errors that the source returned, by the call that returned them and
        /// by class. A `fatal` error stops the pipeline, and the runtime polls
        /// again after any other.
        SOURCE_ERRORS_TOTAL(SourceOp, ErrorClass) = "spate_source_errors_total",
        /// Drains of live lanes that reached their deadline. Records that were
        /// not flushed by then replay on the next owner of the partition.
        SOURCE_REVOCATION_TIMEOUTS_TOTAL() = "spate_source_revocation_timeouts_total",

        // Deserializer.

        /// Records that the deserializer produced, as `ok`, and payloads that
        /// it failed to read, as `error`.
        DESER_RECORDS_TOTAL(Outcome) = "spate_deser_records_total",
        /// Payloads that the `Skip` error policy dropped.
        DESER_RECORDS_DROPPED_TOTAL(DeserDropReason) = "spate_deser_records_dropped_total",
        /// Times a payload waited for an upstream dependency, such as a schema
        /// fetch, and was tried again. A wait is neither an error nor
        /// backpressure.
        DESER_NOT_READY_REPLAYS_TOTAL() = "spate_deser_not_ready_replays_total",

        // Operators.

        /// Records that entered the operator.
        OPERATOR_RECORDS_IN_TOTAL() = "spate_operator_records_in_total",
        /// Records that the operator emitted downstream.
        OPERATOR_RECORDS_OUT_TOTAL() = "spate_operator_records_out_total",
        /// Records that the operator removed on purpose: a filter removed them,
        /// the `Skip` error policy dropped them, or they matched no split
        /// branch.
        OPERATOR_RECORDS_DROPPED_TOTAL(OperatorDropReason) = "spate_operator_records_dropped_total",
        /// Operator errors by their effect: `record_level` dropped the record,
        /// and `fatal` stopped the pipeline.
        OPERATOR_ERRORS_TOTAL(OperatorErrorType) = "spate_operator_errors_total",

        // Queues.

        /// Attempts to queue a chunk that found the queue full. A retry that
        /// finds it still full counts again.
        QUEUE_FULL_EVENTS_TOTAL(Queue) = "spate_queue_full_events_total",

        // Backpressure.

        /// Times that backpressure paused the source.
        BACKPRESSURE_PAUSE_EVENTS_TOTAL() = "spate_backpressure_pause_events_total",

        // Sink.

        /// Records that the sink durably wrote.
        SINK_RECORDS_TOTAL(Shard) = "spate_sink_records_total",
        /// Bytes that the sink durably wrote, counted before its frame codec.
        SINK_BYTES_TOTAL(Shard) = "spate_sink_bytes_total",
        /// Batches that the sink durably wrote, by the limit or event that
        /// sealed them.
        SINK_FLUSHES_TOTAL(Shard, FlushReason) = "spate_sink_flushes_total",
        /// Write attempts beyond the first attempt of a batch.
        SINK_RETRIES_TOTAL(Shard) = "spate_sink_retries_total",
        /// Write attempts that failed, by error class.
        SINK_ERRORS_TOTAL(Shard, ErrorClass) = "spate_sink_errors_total",
        /// Times that the circuit breaker of the replica opened.
        SINK_BREAKER_OPENS_TOTAL(Shard, Replica) = "spate_sink_breaker_opens_total",
        /// Write attempts to the replica that failed.
        SINK_REPLICA_ERRORS_TOTAL(Shard, Replica) = "spate_sink_replica_errors_total",
        /// Batches that the sink gave up on, during a run or at the drain
        /// deadline. Their records replay after a restart.
        SINK_ABANDONED_BATCHES_TOTAL(Shard) = "spate_sink_abandoned_batches_total",
        /// Shard workers that did not return by the drain deadline and were
        /// aborted. A value above 0 is a defect in Spate.
        SINK_DRAIN_OVERRUNS_TOTAL(Shard) = "spate_sink_drain_overruns_total",

        // Checkpointing.

        /// Commit calls to the source.
        CHECKPOINT_COMMITS_TOTAL(Outcome) = "spate_checkpoint_commits_total",
        /// Flushes of the commits that the source stored: one after each
        /// revocation and one at the end of a run. After an `error`, the
        /// records past the last committed position replay.
        CHECKPOINT_COMMIT_FLUSHES_TOTAL(Outcome) = "spate_checkpoint_commit_flushes_total",
        /// Times that a partition had its lanes paused because it stayed at
        /// `checkpoint.max_pending_batches`.
        CHECKPOINT_CEILING_PAUSES_TOTAL() = "spate_checkpoint_ceiling_pauses_total",

        // Feed.

        /// Deliveries that the source received from the feed. A redelivery
        /// counts again.
        FEED_UNITS_RECEIVED_TOTAL() = "spate_feed_units_received_total",
        /// Acknowledges that the feed accepted.
        FEED_UNITS_ACKNOWLEDGED_TOTAL() = "spate_feed_units_acknowledged_total",
        /// Fails that the feed accepted. The unit is delivered again or, at the
        /// delivery cap of the feed, moves to the dead-letter destination.
        FEED_UNITS_FAILED_TOTAL() = "spate_feed_units_failed_total",
        /// Hand-backs that the feed accepted.
        FEED_UNITS_HANDED_BACK_TOTAL() = "spate_feed_units_handed_back_total",
        /// Publishes that the feed confirmed it stored.
        FEED_UNITS_PUBLISHED_TOTAL() = "spate_feed_units_published_total",
        /// Renewals that the feed accepted.
        FEED_RENEWALS_TOTAL() = "spate_feed_renewals_total",
        /// Feed calls that returned an error, and publishes that settled with
        /// one.
        #[cfg(not(loom))]
        FEED_ERRORS_TOTAL(FeedOp, FeedErrorKind) = "spate_feed_errors_total",
    }

    /// Every gauge name.
    GAUGES: GaugeFamily {
        // Source.

        /// Records between the committed position of the partition and the end
        /// of what the source can read. A partition has no series until its lag
        /// is measured.
        SOURCE_LAG_RECORDS(Partition) = "spate_source_lag_records",
        /// Lanes that this instance is assigned.
        SOURCE_ACTIVE_LANES() = "spate_source_active_lanes",

        // Queues.

        /// Chunks in the queue at the last sample.
        QUEUE_DEPTH(Queue) = "spate_queue_depth",
        /// Chunks that the queue can hold.
        QUEUE_CAPACITY(Queue) = "spate_queue_capacity",

        // Backpressure.

        /// 1 while backpressure pauses the source, and 0 otherwise.
        BACKPRESSURE_PAUSED() = "spate_backpressure_paused",
        /// Seconds that backpressure paused the source, added as each pause
        /// ends. The value only rises, so query it as a counter.
        BACKPRESSURE_PAUSED_SECONDS_TOTAL() = "spate_backpressure_paused_seconds_total",
        /// Bytes of the in-flight budget of the pipeline that are in use.
        BACKPRESSURE_INFLIGHT_BYTES() = "spate_backpressure_inflight_bytes",

        // Sink.

        /// Sealed batches that are not settled: those being written, and those
        /// that wait for an `inflight.max_per_shard` slot.
        SINK_INFLIGHT_BATCHES(Shard) = "spate_sink_inflight_batches",
        /// Longest retry delay that a batch of the shard is waiting out, or 0
        /// when no write is backing off. The value is the whole delay and does
        /// not count down.
        SINK_RETRY_BACKOFF_SECONDS(Shard) = "spate_sink_retry_backoff_seconds",
        /// 1 while the circuit breaker of the replica is closed, and 0 while it
        /// is open or half-open.
        SINK_REPLICA_HEALTHY(Shard, Replica) = "spate_sink_replica_healthy",
        /// 1 while at least one replica of the shard has a closed circuit
        /// breaker. At 0, intake stalls and the shard applies backpressure to
        /// the source.
        SINK_SHARD_HEALTHY(Shard) = "spate_sink_shard_healthy",
        /// 1 while the replica fails the readiness probe of the sink. At 0, the
        /// replica answered its last probe, or no probe asks it.
        SINK_REPLICA_PROBE_FAILING(Shard, Replica) = "spate_sink_replica_probe_failing",
        /// 1 while the check of the sink cannot tell whether the sink needs a
        /// restart to write correctly, and 0 once a check passes.
        SINK_CHECK_FAILING() = "spate_sink_check_failing",

        // Checkpointing.

        /// Batches that are not acknowledged. The series without a `partition`
        /// label is the maximum across partitions.
        CHECKPOINT_PENDING_BATCHES(Option<Partition>) = "spate_checkpoint_pending_batches",
        /// Longest time that the watermark of a partition has waited on one
        /// batch, or 0 when nothing is pending. A value that keeps rising means
        /// that the pipeline is stuck.
        CHECKPOINT_WATERMARK_AGE_SECONDS() = "spate_checkpoint_watermark_age_seconds",

        // Feed.

        /// Deliveries that the source holds and has not settled.
        FEED_HELD_UNITS() = "spate_feed_held_units",
        /// Units in the dead-letter destination of the feed at the last
        /// reading. The series is absent until the first reading.
        FEED_DEAD_LETTER_UNITS() = "spate_feed_dead_letter_units",

        // Pipeline.

        /// Always 1. The `version` label carries the build version.
        PIPELINE_INFO(Version) = "spate_pipeline_info",
        /// 1 for the current state of the pipeline, and 0 for every other
        /// state.
        PIPELINE_STATE(PipelineState) = "spate_pipeline_state",
        /// Number of pipeline threads.
        PIPELINE_THREADS() = "spate_pipeline_threads",
        /// Mean fraction of time that the workers of the I/O runtime were busy
        /// over the last 5 minutes, from 0 to 1.
        PIPELINE_IO_BUSY_RATIO() = "spate_pipeline_io_busy_ratio",
    }

    /// Every histogram name (must carry a unit suffix).
    HISTOGRAMS: HistogramFamily {
        // Source.

        /// Time that one call to `poll` took.
        SOURCE_POLL_DURATION_SECONDS() = "spate_source_poll_duration_seconds",

        // Deserializer.

        /// Time that the whole chain took for one source batch, from
        /// deserialization to the handoff to the sink.
        DESER_BATCH_DURATION_SECONDS() = "spate_deser_batch_duration_seconds",

        // Operators.

        /// Time that the whole chain took for one source batch. Every operator
        /// of a chain reports the same time.
        OPERATOR_BATCH_DURATION_SECONDS() = "spate_operator_batch_duration_seconds",

        // Sink.

        /// Rows in each batch that the sink durably wrote.
        SINK_BATCH_ROWS() = "spate_sink_batch_rows",
        /// Bytes in each batch that the sink durably wrote, counted before its
        /// frame codec.
        SINK_BATCH_BYTES() = "spate_sink_batch_bytes",
        /// Time from the seal of a batch to its durable write, with every wait
        /// and retry. `spate_sink_write_duration_seconds` shows how fast the
        /// sink itself is.
        SINK_FLUSH_DURATION_SECONDS(Shard) = "spate_sink_flush_duration_seconds",
        /// Time that one write attempt took, whether it succeeded or failed.
        SINK_WRITE_DURATION_SECONDS(Shard, Outcome) = "spate_sink_write_duration_seconds",
        /// Time that a sealed batch waited for an `inflight.max_per_shard` slot
        /// before its first write attempt.
        SINK_PERMIT_WAIT_DURATION_SECONDS(Shard) = "spate_sink_permit_wait_duration_seconds",

        // Checkpointing.

        /// Time that one commit call to the source took.
        CHECKPOINT_COMMIT_DURATION_SECONDS() = "spate_checkpoint_commit_duration_seconds",

        // Feed.

        /// Time that one feed call took. A feed call never waits on I/O, so a
        /// slow one means that the backend blocks its caller.
        #[cfg(not(loom))]
        FEED_CALL_DURATION_SECONDS(FeedOp) = "spate_feed_call_duration_seconds",
        /// Time from a publish to the first check that found it settled, with
        /// either outcome.
        FEED_PUBLISH_DURATION_SECONDS() = "spate_feed_publish_duration_seconds",

        // End to end.

        /// Age of the oldest record in each batch at its durable write.
        /// `metrics.e2e_basis` sets whether the age counts from ingest or from
        /// the event time.
        E2E_LATENCY_SECONDS() = "spate_e2e_latency_seconds",
    }
}

// Namespace policy for connector- and user-owned families (see
// `docs/user/07-reference/metrics.md` and the `Meter` docs). Every framework metric lives under
// the `spate_` umbrella so an operator greps one root for the whole
// pipeline's telemetry. A custom family registered through `Meter` must join
// that umbrella and must not land under a reserved stage root.

/// The umbrella prefix on every framework metric, required of every
/// `Meter`-registered custom family too.
pub const PREFIX: &str = "spate_";

/// The `spate_<root>_` segments the framework's own stage taxonomy owns. A
/// `Meter` rejects any custom name whose first segment after `PREFIX` is one
/// of these. `coordination` has no framework emitter and stays reserved, so
/// that no custom family reuses a `spate_coordination_` name.
pub const RESERVED_ROOTS: &[&str] = &[
    "source",
    "deser",
    "operator",
    "queue",
    "backpressure",
    "sink",
    "checkpoint",
    "coordination",
    "feed",
    "e2e",
    "pipeline",
];

/// The default namespace for pipeline-author custom metrics (`Meter::new` /
/// `ChainCtx::meter`) → `spate_custom_*`. Well-formed and not a reserved
/// root, so a `Meter` may use it. The runtime's `Meter::for_component` will
/// *not* scope a built-in component here; a component must declare its own
/// `component_type`, keeping author `spate_custom_*` families and component
/// families in separate buckets.
pub const CUSTOM_NAMESPACE: &str = "custom";

/// The role segments the framework injects between a component's namespace and
/// its metric names (`spate_<ns>_source_*`, `_sink_*`, `_feed_*`, `_deser_*`)
/// to separate a connector's families by role. Reserved as the leading segment
/// of every `Meter` local name, and as any segment of the namespace and local
/// names of a `Meter` an author builds, so a hand-written name cannot alias a
/// role-scoped family.
pub const ROLE_SEGMENTS: &[&str] = super::MetricRole::SEGMENTS;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::FastSet;
    use std::collections::BTreeSet;

    #[test]
    fn names_follow_prometheus_conventions() {
        for name in COUNTERS {
            assert!(
                name.ends_with("_total"),
                "counter `{name}` must end in _total"
            );
        }
        for name in HISTOGRAMS {
            assert!(
                name.ends_with("_seconds") || name.ends_with("_rows") || name.ends_with("_bytes"),
                "histogram `{name}` must carry a unit suffix"
            );
        }
        for name in GAUGES {
            // One documented exception: the paused-time accumulator keeps
            // its counter-style name but is exported as a gauge because the
            // facade's counter type is integer-only.
            if *name == BACKPRESSURE_PAUSED_SECONDS_TOTAL {
                continue;
            }
            assert!(
                !name.ends_with("_total"),
                "gauge `{name}` must not end in _total"
            );
        }
    }

    #[test]
    fn names_are_prefixed_and_unique() {
        let all: Vec<&str> = COUNTERS
            .iter()
            .chain(GAUGES)
            .chain(HISTOGRAMS)
            .copied()
            .collect();
        let unique: FastSet<&str> = all.iter().copied().collect();
        assert_eq!(unique.len(), all.len(), "duplicate metric name");
        for name in &all {
            assert!(name.starts_with(PREFIX), "`{name}` must be spate_-prefixed");
        }
    }

    /// Every framework metric must fall under one of `RESERVED_ROOTS`, so the
    /// `Meter` reserved-root guard protects the whole taxonomy. If a new stage
    /// adds an `spate_<root>_*` family with a fresh root, add that root to
    /// `RESERVED_ROOTS`.
    #[test]
    fn every_framework_name_is_under_a_reserved_root() {
        for name in COUNTERS.iter().chain(GAUGES).chain(HISTOGRAMS) {
            let rest = name
                .strip_prefix(PREFIX)
                .unwrap_or_else(|| panic!("`{name}` must be spate_-prefixed"));
            let root = rest.split('_').next().unwrap_or("");
            assert!(
                RESERVED_ROOTS.contains(&root),
                "`{name}` has root `{root}` not in RESERVED_ROOTS — add it so \
                 the Meter collision guard covers this family"
            );
        }
    }

    /// Pins that every `"spate_…"` name literal above the test module is listed in `COUNTERS`, `GAUGES` or `HISTOGRAMS`.
    #[test]
    fn every_name_literal_in_this_file_is_listed() {
        let decls = include_str!("names.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("split yields a first part");
        let mut literals = BTreeSet::new();
        let mut rest = decls;
        while let Some(i) = rest.find("\"spate_") {
            let tail = &rest[i + 1..];
            let end = tail.find('"').expect("closed literal");
            if end > PREFIX.len() {
                literals.insert(&tail[..end]);
            }
            rest = &tail[end + 1..];
        }
        let listed: BTreeSet<&str> = COUNTERS
            .iter()
            .chain(GAUGES)
            .chain(HISTOGRAMS)
            .copied()
            .collect();
        assert!(
            !literals.is_empty(),
            "no name literals found; the scan is vacuous"
        );
        assert_eq!(
            literals, listed,
            "a name declared in names.rs is missing from its list"
        );
    }
}
