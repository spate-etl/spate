//! Reads records from an external system.
//!
//! [`Source`] is the control plane, and [`SourceLane`] is the data plane.
//!
//! A source is poll-based rather than a `futures::Stream`. The control plane
//! surfaces lane assignment and revocation as events and owns commits and
//! pause/resume; each lane is a pollable unit pinned to one pipeline thread
//! (for Kafka: a partition queue), yielding payloads that **borrow** the
//! source's buffers for the duration of one `push_batch` call (ADR-0003).
//! The obligations an implementor takes on are spelled out in
//! [the connector contracts][contracts].
//!
//! [contracts]: https://spate.kainth.dev/docs/user/extending/contracts

mod barrier;

pub use barrier::DrainBarrier;

use crate::checkpoint::AckIssuer;
use crate::checkpoint::AckRef;
use crate::config::{ConfigError, FeedSection};
use crate::error::SourceError;
use crate::feed::{Feed, FeedOrigin};
use crate::framing::FramingContract;
use crate::metrics::{Meter, SourceMetrics};
use crate::record::{PartitionId, RawPayload};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Identifier of one source lane within an assignment (dense,
/// source-assigned; stable until the lane is revoked).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LaneId(pub u32);

/// One poll's worth of borrowed payloads. Payloads are handed out one at a
/// time, and every payload shares the batch lifetime `'buf`.
/// The batch carries exactly one [`AckRef`], issued by the lane through its
/// [`AckIssuer`]; records derived from these payloads clone it.
///
/// A batch may carry no payloads. Its ack then covers offsets that hold no
/// record this consumer will ever read, and the watermark passes them only
/// once every batch issued before it on the partition has been delivered.
pub trait PayloadBatch<'buf> {
    /// The next payload, or `None` when the batch is exhausted.
    fn next_payload(&mut self) -> Option<RawPayload<'buf>>;

    /// The acknowledgment handle covering every payload in this batch. The
    /// chain that takes the batch accepts it.
    fn ack(&self) -> &AckRef;
}

/// Data-plane pollable unit of a source, owned by one pipeline thread.
///
/// Contract: payloads yielded by [`SourceLane::poll`] are valid only until
/// the returned batch is dropped, which happens before the next `poll` call
/// on the same lane. Records must be consumed or encoded within that
/// window (the operator chain guarantees this by construction).
pub trait SourceLane: Send {
    /// The borrowed batch type (a GAT so payloads can borrow lane buffers).
    type Batch<'a>: PayloadBatch<'a>
    where
        Self: 'a;

    /// This lane's identity within the current assignment.
    fn id(&self) -> LaneId;

    /// The source partition this lane reads. Used for checkpoint issuing
    /// and shard routing fallback.
    fn partition(&self) -> PartitionId;

    /// Poll up to `max_records` payloads, waiting at most `timeout`.
    /// In a debug build the pipeline fails when the batch yields more.
    /// `Ok(None)` means nothing arrived; the driver treats it as idle.
    /// A batch with no payloads counts against the pending ceiling like any
    /// other batch, and gives the idle flush no data. The driver polls again
    /// with no wait, so a lane returns one only for offsets past every batch it
    /// has issued: one over the same offsets spins, and one below them moves
    /// the committed position back.
    /// Implementations must not busy-spin when idle; block up to `timeout`.
    ///
    /// A lane issues the batch's [`AckRef`] last, after everything that can
    /// fail. If the lane drops an issued handle and returns no batch, the
    /// partition commits nothing from those offsets on until it is assigned
    /// again.
    ///
    /// A lane that reports [`finished`](Self::finished) may return its
    /// end-of-input `Ok(None)` without waiting out `timeout`, because the
    /// pipeline thread stops polling it.
    ///
    /// # Errors
    ///
    /// A [`Fatal`](crate::error::ErrorClass::Fatal)-class error stops the
    /// pipeline. The pipeline thread logs any other error, treats the call as
    /// an empty poll and polls again. Every error counts in
    /// `spate_source_errors_total`, under `op="poll"`.
    fn poll(
        &mut self,
        max_records: usize,
        timeout: Duration,
    ) -> Result<Option<Self::Batch<'_>>, SourceError>;

    /// Whether this lane has reached the end of its input and will not be
    /// polled again.
    ///
    /// It may turn `true` only after a `poll` on this lane returned the
    /// `Ok(None)` that decided its end-of-input, with no batch left to emit,
    /// the rule [`SourceEvent::Drained`] states. A lane that reports `true`
    /// while it still holds data has that data never read. Once `true`, it
    /// stays `true` for the life of the lane.
    ///
    /// The pipeline thread reads it before every poll and does not poll a
    /// lane that reports `true`; the lane still receives its stop, drop and
    /// shutdown. It is read on every turn, so it must be a cheap read that
    /// does no I/O and never blocks. The default `false` keeps the lane
    /// polled.
    fn finished(&self) -> bool {
        false
    }

    /// Give up what the last batch borrowed.
    ///
    /// The pipeline thread calls this once it has finished a batch
    /// [`poll`](Self::poll) returned, and the next poll may be a long way
    /// off: a lane is not polled while its partition is at
    /// `checkpoint.max_pending_batches` or while it is paused. A lane whose
    /// batches keep client memory alive, such as fetched messages, frees it
    /// here. Never waits. The default does nothing.
    fn release_batch(&mut self) {}
}

/// Control-plane event returned by [`Source::poll_events`].
#[derive(Debug)]
#[non_exhaustive]
pub enum SourceEvent<L> {
    /// New lanes were assigned; the runtime distributes them across
    /// pipeline threads. The source bumps its assignment epoch first.
    LanesAssigned(Vec<L>),
    /// Additional lanes join the *current* assignment epoch; existing
    /// lanes are untouched and their in-flight batches keep resolving.
    /// A feed reader emits this for each unit part it takes up, so a routine
    /// gain never drains flowing lanes (contrast
    /// [`SourceEvent::LanesAssigned`], whose eager-rebalance contract
    /// replaces the full lane set). Lane ids must be new (never reuse an
    /// id from this source's lifetime), and each lane's partition must be
    /// above every partition admitted to the epoch so far, revoked and
    /// retired ones included, so a revoked or retired partition returns only
    /// in a new epoch.
    LanesAdded(Vec<L>),
    /// Lanes are being revoked. The runtime trips the [`DrainBarrier`] for
    /// the owning threads, which stop the lanes, flush in-flight records,
    /// and arrive; the source completes the revocation (final synchronous
    /// commit included) only after [`DrainBarrier::wait`] returns.
    LanesRevoked {
        /// Which lanes to stop.
        lanes: Vec<LaneId>,
        /// Barrier the owning pipeline threads arrive at once drained.
        barrier: DrainBarrier,
    },
    /// Lanes whose work is finished are leaving the assignment: their
    /// input is fully delivered, acknowledged, *and committed* (e.g. a feed
    /// unit part whose last record was acknowledged and settled), so
    /// by contract nothing unflushed or uncommitted can exist behind
    /// them. The runtime removes them without a drain barrier, so there is
    /// no pipeline stall. Sources must use
    /// [`SourceEvent::LanesRevoked`] instead whenever any in-flight data
    /// or uncommitted acknowledgment may remain.
    LanesRetired {
        /// The finished lanes.
        lanes: Vec<LaneId>,
    },
    /// Nothing happened within the timeout.
    Idle,
    /// A hint that a commit outside the periodic tick is worthwhile *now*
    /// for the named partitions: their lanes have decided end-of-input,
    /// and the source cannot finalize their unit of work (e.g. settle a
    /// feed unit part, freeing its held-unit slot) until the acked
    /// watermark reaches it through `Source::commit`. The runtime responds
    /// by committing those partitions *only* (flowing partitions keep the
    /// periodic tick) at a tightened cadence for one commit interval, then
    /// on each control-plane poll that finds a partition's acked watermark
    /// advanced, while any of its lanes remains assigned. The periodic tick
    /// still commits them and retries a failed commit. A partition leaves
    /// when its lanes are retired or revoked, or a new assignment begins.
    /// This is a latency optimization; correctness does not depend on it,
    /// and sources that never emit it get the periodic cadence.
    CommitReady {
        /// Partitions whose final acks are worth chasing.
        partitions: Vec<PartitionId>,
    },
    /// The source has permanently exhausted its input: every lane has
    /// yielded its final batch and will only ever return `Ok(None)` again.
    /// Bounded sources (backfills) emit this to request a graceful drain;
    /// the runtime flushes chains, drains sinks, runs a final synchronous
    /// commit, and exits with [`ExitState::Completed`](crate::pipeline::ExitState).
    ///
    /// Contract: a source must not report `Drained` while any lane still
    /// holds unemitted data. A lane's exhaustion may only be decided by a
    /// `poll` that returned `Ok(None)` after its final batch was consumed
    /// (the poll→push→poll sequencing on the owning thread then guarantees
    /// the final batch was fully pushed downstream). Emitting `Drained` is
    /// idempotent: sources should keep returning it once drained.
    /// Unbounded sources never emit it.
    Drained,
}

/// The run's stop as a source's control plane sees it. It is set from the
/// moment the stop begins until the drain begins, before the final commit.
///
/// A clone reads the same state. The default is never set.
#[derive(Clone, Debug, Default)]
pub struct StopSignal(Option<Arc<StopState>>);

#[derive(Debug)]
struct StopState {
    flag: Arc<AtomicBool>,
    open: AtomicBool,
}

impl StopSignal {
    /// A signal that is set while `flag` is.
    #[must_use]
    pub fn new(flag: Arc<AtomicBool>) -> Self {
        StopSignal(Some(Arc::new(StopState {
            flag,
            open: AtomicBool::new(true),
        })))
    }

    /// Whether the stop has begun and the drain has not.
    #[must_use]
    pub fn is_set(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|s| s.open.load(Ordering::Acquire) && s.flag.load(Ordering::Relaxed))
    }

    /// Clear the signal for good, in every clone.
    pub(crate) fn close(&self) {
        if let Some(s) = &self.0 {
            s.open.store(false, Ordering::Release);
        }
    }
}

/// Everything a source receives at [`Source::open`].
#[derive(Debug)]
#[non_exhaustive]
pub struct SourceCtx {
    /// Issuer for batch acknowledgment handles. Sources clone it into
    /// every lane they construct; each lane issues one [`AckRef`] per poll
    /// batch (`issue(partition, last_offset)`).
    pub issuer: AckIssuer,
    /// The pipeline thread count the runtime resolved, the value
    /// `spate_pipeline_threads` reports, for a source that sizes its read
    /// parallelism from it. `None` only when the source is driven outside a
    /// pipeline (tests, or a direct `open` call).
    pub threads: Option<NonZeroUsize>,
    /// The run's stop. A feed-reading source reads it to stop receiving and to answer
    /// [`Source::reading_on_stop`].
    pub stop: StopSignal,
}

impl SourceCtx {
    /// Context wrapping the checkpointer's issuer.
    #[must_use]
    pub fn new(issuer: AckIssuer) -> Self {
        SourceCtx {
            issuer,
            threads: None,
            stop: StopSignal::default(),
        }
    }

    /// Attach the run's stop. Called by the runtime.
    #[must_use]
    pub fn with_stop(mut self, stop: StopSignal) -> Self {
        self.stop = stop;
        self
    }

    /// Attach the pipeline thread count. Called by the runtime.
    #[must_use]
    pub fn with_threads(mut self, threads: Option<NonZeroUsize>) -> Self {
        self.threads = threads;
        self
    }
}

/// What the runtime hands a source for its metrics, through
/// [`Source::attach_metrics`].
#[derive(Debug)]
#[non_exhaustive]
pub struct SourceMetricsCtx {
    /// Scoped `spate_<component_type>_source_*` for the source's own metric
    /// families (e.g. consumer lag, broker statistics), and pre-labeled with
    /// the standard `pipeline`/`component`/`component_type`. `None` when
    /// [`Source::component_type`] cannot scope a family: `"custom"` or a
    /// reserved root such as `"source"` opts out silently, and a value that
    /// begins with a reserved root or is malformed is logged and also yields
    /// `None`.
    pub meter: Option<Meter>,
    /// The framework's own source-stage handles (`spate_source_*`), shared with
    /// the controller. A source that can observe its own consumer lag
    /// publishes it here. [`SourceMetrics::set_partition_lag`] and
    /// [`SourceMetrics::retain_partitions`] have no other caller, because the
    /// framework cannot compute lag without the client's view of the log end,
    /// nor tell which partitions the client still owns. `None` only when the
    /// caller attached none, as a test may, in which case lag goes
    /// unpublished.
    ///
    /// Everything else on these handles (records, bytes, poll duration,
    /// rebalances, active lanes) is recorded by the runtime itself; a source
    /// must not touch those.
    pub stage_metrics: Option<Arc<SourceMetrics>>,
    /// Whether cardinality-sensitive per-partition series are enabled
    /// (`metrics.per_partition_detail`). Gates a connector's own per-partition
    /// families: when `false`, register and emit only aggregate
    /// (per-component or per-broker) series. It does **not** gate
    /// `spate_source_lag_records`; consumer lag has no aggregate series to fall
    /// back to, so it always publishes per partition.
    pub per_partition_detail: bool,
}

impl SourceMetricsCtx {
    /// Context carrying `meter`, with no stage handles and per-partition
    /// detail off. Sources outside this crate construct it here, as the
    /// struct is `#[non_exhaustive]`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::metrics::{Meter, render_local};
    /// use spate_core::source::SourceMetricsCtx;
    ///
    /// spate_core::metric! {
    ///     /// Polls of the client.
    ///     POLLS_TOTAL: CounterFamily<()> = "polls_total";
    /// }
    ///
    /// let meter = Meter::new("orders", "source", "probe").with_namespace("probe");
    /// let cx = SourceMetricsCtx::new(Some(meter)).with_partition_detail(true);
    /// assert!(cx.per_partition_detail);
    /// assert!(cx.stage_metrics.is_none());
    ///
    /// let meter = cx.meter.expect("a scoped Meter");
    /// let text = render_local(|| meter.counter(&POLLS_TOTAL, ()).increment(1));
    /// assert!(text.lines().any(|l| {
    ///     l == r#"spate_probe_polls_total{pipeline="orders",component="source",component_type="probe"} 1"#
    /// }));
    /// ```
    #[must_use]
    pub fn new(meter: Option<Meter>) -> Self {
        SourceMetricsCtx {
            meter,
            stage_metrics: None,
            per_partition_detail: false,
        }
    }

    /// Share the framework's source-stage handles so the source can publish
    /// the one series only it can measure, consumer lag. Called by the
    /// runtime with the same instance the controller records against.
    #[must_use]
    pub fn with_stage_metrics(mut self, metrics: Arc<SourceMetrics>) -> Self {
        self.stage_metrics = Some(metrics);
        self
    }

    /// Enable cardinality-sensitive per-partition series. Called by the
    /// runtime from `metrics.per_partition_detail`.
    #[must_use]
    pub fn with_partition_detail(mut self, enabled: bool) -> Self {
        self.per_partition_detail = enabled;
        self
    }
}

/// Control plane of a source. Driven by the runtime's controller from a
/// single thread; lanes run on pipeline threads.
pub trait Source: Send {
    /// The lane type this source produces.
    type Lane: SourceLane;

    /// The key this source registers under (e.g. `"kafka"`), as
    /// [`SinkParts::component_type`](crate::sink::SinkParts::component_type)
    /// is on the sink side. It is the `component_type` label on the source's
    /// stage series and the namespace of its custom-metrics
    /// [`Meter`](SourceMetricsCtx::meter): declaring `"kafka"` scopes the source's own
    /// families under `spate_kafka_source_*`.
    fn component_type(&self) -> &str;

    /// How the payloads this source emits are framed, so the framework can
    /// pair it with a deserializer without the two being coordinated by hand
    /// (see [`FramingContract`]). A source that splits its own bytes into one
    /// record per payload returns [`FramingContract::PerRecord`]; the default
    /// is [`FramingContract::WholePayload`], where the source emits whole
    /// payloads and the deserializer owns framing (Kafka, and any source that
    /// does not frame).
    fn framing_contract(&self) -> FramingContract {
        FramingContract::WholePayload
    }

    /// Receive the [`SourceMetricsCtx`]: the source's own [`Meter`], the
    /// framework's stage handles and the per-partition setting. The runtime
    /// calls this once, before [`configure_feed`](Self::configure_feed) and
    /// [`open`](Self::open); resolve handles here and keep them, never on the
    /// poll path. A source driven outside a pipeline receives it only if its
    /// caller makes the call. The default ignores it.
    ///
    /// A source that wraps another passes it on.
    fn attach_metrics(&mut self, _cx: SourceMetricsCtx) {}

    /// Accept the pipeline's `feed:` section and the feed it names. The
    /// runtime calls this once, before [`open`](Self::open) and before the
    /// pipeline threads start, and only when the section is present.
    ///
    /// A feed-reading source keeps `feed` to read its work units from, and
    /// reads the section's common keys, such as
    /// [`units_held`](FeedSection::units_held). The backend's own keys were
    /// already applied when `feed` was built. `origin` says whether the
    /// runtime built `feed`, code passed it in and may publish into it
    /// outside the pipeline, or code filled it before the run and publishes
    /// nothing more; see [`FeedOrigin`].
    /// The default rejects the section, so a source that reads no feed fails
    /// at startup when one is set.
    ///
    /// # Errors
    ///
    /// An error stops startup before the source opens: the run returns it as
    /// [`StartError::Config`](crate::pipeline::StartError::Config).
    fn configure_feed(
        &mut self,
        section: &FeedSection,
        feed: Arc<dyn Feed>,
        origin: FeedOrigin,
    ) -> Result<(), ConfigError> {
        let _ = (section, feed, origin);
        Err(ConfigError::Component {
            context: "feed".into(),
            message: format!(
                "the source (`{}`) reads no feed; remove the `feed:` section",
                self.component_type()
            ),
        })
    }

    /// Connect and prepare. Called once, after
    /// [`attach_metrics`](Self::attach_metrics) and
    /// [`configure_feed`](Self::configure_feed), before the runtime polls the
    /// source.
    ///
    /// # Errors
    ///
    /// Any error ends the run as failed before the runtime polls the source.
    /// The run returns `Ok` with that failed
    /// [`ExitReport`](crate::pipeline::ExitReport), and skips the final
    /// [`flush_commits`](Self::flush_commits).
    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError>;

    /// Service control-plane work (rebalance callbacks, statistics) and
    /// return the next event, waiting at most `timeout`. Must be called
    /// regularly regardless of backpressure state.
    ///
    /// # Errors
    ///
    /// A [`Fatal`](crate::error::ErrorClass::Fatal)-class error stops the
    /// pipeline. The controller logs any other error and calls again on its
    /// next pass. Every error counts in `spate_source_errors_total`, under
    /// `op="poll_events"`.
    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<Self::Lane>, SourceError>;

    /// Store per-partition committable positions (each is the offset one
    /// past the last offset an acknowledged batch covers, which may hold no
    /// record). Positions are durable per the source's own policy (e.g.
    /// interval auto-commit of stored offsets).
    ///
    /// The last commit of a stop is this call too. It runs on the controller
    /// thread, so a source that commits to a remote store bounds the call
    /// itself. A call still running 20s past the drain deadline fails the run,
    /// which returns without it.
    ///
    /// # Errors
    ///
    /// A [`Fatal`](crate::error::ErrorClass::Fatal)-class error stops the
    /// pipeline. The controller logs any other error and sends the positions
    /// again on the next commit tick. The last commit of a stop has no next
    /// tick: a run that drained its input then ends as failed, and after a
    /// shutdown signal the positions replay on the next start. Either way
    /// [`ExitReport::final_commit_error`](crate::pipeline::ExitReport::final_commit_error)
    /// holds the error.
    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError>;

    /// Synchronously flush stored positions (shutdown, revocation). Bound the
    /// call as [`commit`](Self::commit) does.
    ///
    /// # Errors
    ///
    /// The controller logs the error whatever its class and counts it in
    /// `spate_checkpoint_commit_flushes_total`. A failed flush at the end of a
    /// run that drained its input ends the run as failed; at any other point
    /// the positions replay. A failed flush at the end of a run is also in
    /// [`ExitReport::final_commit_error`](crate::pipeline::ExitReport::final_commit_error),
    /// unless the last commit failed before it.
    fn flush_commits(&mut self) -> Result<(), SourceError> {
        Ok(())
    }

    /// Stop fetching for `lanes`. The runtime calls this under backpressure,
    /// and for a partition that has stayed at
    /// `checkpoint.max_pending_batches` for `backpressure.min_pause`. A lane
    /// paused for both is resumed once neither holds. A call that fails is
    /// made again on a later commit tick. A source may stop fetching some
    /// time after the call, and documents how long. Optional capability:
    /// sources that cannot pause rely on bounded-queue pushback alone.
    ///
    /// # Errors
    ///
    /// The controller logs the error whatever its class and calls again on a
    /// later commit tick.
    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let _ = lanes;
        Ok(())
    }

    /// Resume fetching for `lanes`.
    ///
    /// # Errors
    ///
    /// As [`pause`](Self::pause): logged whatever its class, and called again
    /// on a later commit tick.
    fn resume(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let _ = lanes;
        Ok(())
    }

    /// Hear which `partitions` have a watermark stalled behind a failed
    /// batch, such as one the sink abandoned or one a lane issued an
    /// acknowledgment for and never returned.
    ///
    /// The controller calls this on each commit tick while any partition is
    /// stalled, naming every stalled partition each time. A stall lasts until
    /// the partition leaves the run, when its lanes are revoked or a new
    /// assignment replaces them. A source can let the partition go through
    /// [`SourceEvent::LanesRevoked`] and give its input back for another read.
    /// Otherwise `checkpoint.stalled_fail_after` fails the run, and its input
    /// replays after a restart. The run fails no earlier than the tick after
    /// the first call that names the partition, so the source has a
    /// [`poll_events`](Self::poll_events) call in which to revoke it. Never
    /// waits. The default does nothing.
    fn stalled(&mut self, _partitions: &[PartitionId]) {}

    /// Renew the feed units the source holds, and nothing else.
    ///
    /// The controller calls this on each pass of a revocation's wait for its
    /// drain. That wait lasts up to `checkpoint.drain_timeout` and makes no
    /// [`poll_events`](Self::poll_events) call, so a source that holds leased
    /// units renews them here. Once a stop is set, the wait also asks
    /// [`reading_on_stop`](Self::reading_on_stop) on each pass. Never waits. Settles, acknowledges and
    /// emits nothing: what the renewal finds is reported by the next
    /// [`poll_events`](Self::poll_events). The default does nothing.
    fn renew_held(&mut self) {}

    /// Whether the source is still reading units it holds after a graceful
    /// stop began. The controller asks on each pass between the stop and the
    /// drain, and begins the drain on the first `false` or at
    /// [`STOP_RESERVE`](crate::feed::STOP_RESERVE) before the deadline. Never
    /// waits. The default returns `false`, so the drain begins at once.
    fn reading_on_stop(&mut self) -> bool {
        false
    }

    /// End the stop's reading: hand back every unit not read to its end.
    /// Called once, after the last [`reading_on_stop`](Self::reading_on_stop)
    /// on a graceful stop, or at once when the run fails, and before the
    /// pipeline threads drain. Never waits. The default does nothing.
    ///
    /// # Errors
    ///
    /// The runtime logs an error, returns it in
    /// [`ExitReport::hand_back_error`](crate::pipeline::ExitReport::hand_back_error)
    /// and goes on with the drain; units it did not hand back return through
    /// redelivery.
    fn stop_reading(&mut self) -> Result<(), SourceError> {
        Ok(())
    }
}

/// A lane on every provided default; its batches are never built.
#[cfg(test)]
pub(crate) struct DefaultLane(pub(crate) LaneId);

/// The batch type `DefaultLane` names and never returns.
#[cfg(test)]
pub(crate) struct NoBatch;

#[cfg(test)]
impl<'a> PayloadBatch<'a> for NoBatch {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        None
    }
    fn ack(&self) -> &AckRef {
        unreachable!("`DefaultLane` never returns a batch")
    }
}

#[cfg(test)]
impl SourceLane for DefaultLane {
    type Batch<'a> = NoBatch;
    fn id(&self) -> LaneId {
        self.0
    }
    fn partition(&self) -> PartitionId {
        PartitionId(0)
    }
    fn poll(
        &mut self,
        _max_records: usize,
        _timeout: Duration,
    ) -> Result<Option<NoBatch>, SourceError> {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::{SourceCtx, SourceMetricsCtx, StopSignal};
    use crate::checkpoint::Checkpointer;
    use crate::metrics::{ComponentLabels, SourceMetrics};
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    /// A default signal never reads set.
    #[test]
    fn a_default_stop_signal_is_never_set() {
        let stop = StopSignal::default();
        assert!(!stop.is_set());
        stop.close();
        assert!(!stop.is_set());
    }

    /// A signal reads its flag until it is closed, and every clone agrees.
    #[test]
    fn a_stop_signal_follows_its_flag_until_closed() {
        let flag = Arc::new(AtomicBool::new(false));
        let stop = StopSignal::new(Arc::clone(&flag));
        let clone = stop.clone();
        assert!(!stop.is_set() && !clone.is_set());
        flag.store(true, Ordering::Relaxed);
        assert!(stop.is_set() && clone.is_set());
        stop.close();
        assert!(!stop.is_set() && !clone.is_set());
    }

    /// Pins that a metrics context carries no stage handles and no
    /// per-partition detail unless they are attached, and carries what is.
    #[test]
    fn source_metrics_ctx_defaults_off_and_round_trips() {
        let cx = SourceMetricsCtx::new(None);
        assert!(cx.meter.is_none());
        assert!(cx.stage_metrics.is_none());
        assert!(!cx.per_partition_detail);

        let stage = Arc::new(SourceMetrics::new(&ComponentLabels::new(
            spate_test::unique_name("test"),
            spate_test::unique_name("source"),
            "probe",
        )));
        let cx = SourceMetricsCtx::new(None)
            .with_stage_metrics(Arc::clone(&stage))
            .with_partition_detail(true);
        assert!(cx.per_partition_detail);
        assert!(cx.stage_metrics.is_some_and(|m| Arc::ptr_eq(&m, &stage)));
    }

    /// Pins that a context carries no thread count unless one is attached,
    /// and carries the one attached.
    #[test]
    fn source_ctx_threads_defaults_to_none_and_round_trips() {
        let cp = Checkpointer::new();
        assert_eq!(SourceCtx::new(cp.handle()).threads, None);
        let ctx = SourceCtx::new(cp.handle()).with_threads(NonZeroUsize::new(4));
        assert_eq!(ctx.threads, NonZeroUsize::new(4));
    }

    /// Pins that a lane which does not override `finished` reports that it
    /// has not finished, before and after a poll that returns nothing.
    #[test]
    fn a_lane_is_unfinished_unless_it_says_so() {
        use super::{DefaultLane, LaneId, SourceLane};
        let mut lane = DefaultLane(LaneId(0));
        assert!(!lane.finished());
        assert!(lane.poll(1, Duration::ZERO).unwrap().is_none());
        assert!(!lane.finished());
    }
}
