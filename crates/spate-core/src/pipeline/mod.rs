//! Builds a pipeline and runs it.
//!
//! The module assembles the process and starts the driver threads and the
//! source controller. Driver threads run unpinned unless `pipeline.pinning` is
//! [`compact`](crate::config::PinningMode::Compact).
//!
//! Thread anatomy:
//!
//! ```text
//! main (run())          controller (std thread)      driver 0..N (std threads)
//!   metrics/admin/io  ──  owns Source + Checkpointer ── own lanes + chain
//!   joins everything      poll_events / commit tick     poll → push_batch → route
//!                         pause/resume application      backpressure ticks
//! ```
//!
//! Communication: the controller sends `ThreadControl` messages to
//! drivers (lane assignment, drain barriers); drivers send `DriverEvent`
//! requests back (pause/resume). A failure on any thread goes in one
//! `RunFailure`. Only the controller touches the
//! [`Source`](crate::source::Source). All channels are unbounded
//! crossbeam channels; control traffic is rare and must never block a poll
//! loop.
//!
//! Shutdown (also the full-revocation path):
//! SIGTERM → controller keeps polling while the source reads on what it holds
//! (`Source::reading_on_stop`), up to the stop reserve → `Source::stop_reading`
//! hands back the rest → controller stops event polling and sends `Shutdown`
//! to every driver → each driver flushes its chain, drops its lanes, and arrives at
//! the barrier → main joins driver threads (dropping chains closes the
//! shard queues), giving up on one still running 500 ms past the drivers'
//! deadline → the sink drains under the remaining deadline → the
//! controller runs a final drain + commit + `flush_commits` → main closes the
//! pipeline's feed within what is left of the deadline → the process
//! reports an [`ExitReport`]. A sink that cannot flush by the deadline is
//! abandoned loudly. A controller held in a source call past the drain
//! deadline and a grace is left running; unacknowledged offsets are never committed, so the
//! data replays after restart (at-least-once).

mod builder;
mod controller;
pub(crate) mod driver;
mod run_failure;
mod runtime;
mod state_gauge;

pub(crate) use run_failure::RunFailure;

pub use builder::{BuildError, ChainCtx, Pipeline, PipelineError, SinkOptions};
pub use runtime::{PipelineRuntime, RuntimeOptions, ShutdownHandle, StartError};

use crate::error::{FatalError, SourceError};
use crate::record::PartitionId;
use crate::sink::{ShardQueues, SinkFailures};
use crate::source::{DrainBarrier, LaneId};
use std::time::Instant;

/// Control messages the controller sends to a driver thread.
pub(crate) enum ThreadControl<L> {
    /// Take ownership of a newly assigned lane, with the pending-ceiling
    /// gate for its partition (`None` only if the partition is unknown to
    /// the checkpointer, which is a controller bug; the lane then runs
    /// ungated rather than not at all).
    AddLane {
        lane: L,
        gate: Option<crate::checkpoint::PendingGate>,
    },
    /// Stop and drop the listed lanes (revocation): flush the chain, then
    /// arrive at `barrier` once per stopped lane before `deadline`.
    StopLanes {
        lanes: Vec<LaneId>,
        barrier: DrainBarrier,
        deadline: Instant,
    },
    /// Flush the chain's partial terminal state now, without waiting out
    /// the idle-flush lull
    /// ([`SourceEvent::CommitReady`](crate::source::SourceEvent::CommitReady)).
    ///
    /// A lane that reached end-of-input has no more data coming, so its tail
    /// would otherwise sit in the chain until `idle_flush` elapses,
    /// unacknowledged, blocking the completion of whatever unit of work it
    /// belongs to. Best-effort and unsynchronized; the controller does not
    /// wait, and a blocked chain retries on the ordinary lull check.
    FlushNow,
    /// Drop the listed lanes without flushing or synchronizing
    /// ([`SourceEvent::LanesRetired`](crate::source::SourceEvent::LanesRetired)):
    /// their input is fully delivered, acknowledged *and* committed, so
    /// nothing of theirs can sit unflushed in the chain. Pure bookkeeping,
    /// with no barrier, no deadline, no `flush_until`. Forcing a flush here
    /// would fragment sink batches and park the thread once per completed unit
    /// of work; sources with anything in flight must use
    /// [`ThreadControl::StopLanes`] instead.
    DropLanes { lanes: Vec<LaneId> },
    /// Stop everything (shutdown): flush the chain, drop all lanes, arrive
    /// once at `barrier`, and exit the thread.
    Shutdown {
        barrier: DrainBarrier,
        deadline: Instant,
    },
}

/// Why a driver thread wants a lane paused at the source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PauseCause {
    /// The thread's in-flight budget or a sink queue is over its limit.
    Backpressure,
    /// The lane's partition has stayed at `checkpoint.max_pending_batches`,
    /// under the assignment epoch its gate belongs to.
    Ceiling { epoch: u32 },
}

/// Requests a driver thread sends the controller. It records a failure in the
/// run's [`RunFailure`].
#[derive(Debug)]
pub(crate) enum DriverEvent {
    /// Pause these lanes at the source for `cause`.
    PauseLanes {
        lanes: Vec<LaneId>,
        cause: PauseCause,
    },
    /// `cause` no longer holds for these lanes. A lane resumes at the source
    /// once no cause holds for it.
    ResumeLanes {
        lanes: Vec<LaneId>,
        cause: PauseCause,
    },
}

/// What the sink reported when draining at shutdown, as
/// [`ExitReport::sink_drain`] carries it. This is the sink layer's
/// [`DrainReport`], re-exported here.
pub use crate::sink::DrainReport;

/// The sink half the runtime drives: the shared shard-queue handle plus a
/// drain hook invoked once at shutdown with the remaining drain budget.
///
/// Built by the builder or by tests; the runtime does not see worker
/// internals.
pub(crate) struct SinkRuntime {
    /// Sending side of the per-shard chunk queues, one entry per installed
    /// sink (the runtime only uses capacity introspection for the
    /// backpressure resume gate; the chain's terminal stage holds clones).
    /// A single-sink pipeline has one entry.
    pub queues: Vec<ShardQueues>,
    /// Drain the sinks: flush what's pending within the budget, fail the
    /// acknowledgments of anything abandoned, and report. For multi-sink
    /// pipelines this is the composed hook that drains every sink.
    pub drain: SinkDrainFn,
    /// Each sink's shards and probe. Each shard reads its breakers while it
    /// writes and its probe while idle, driving the sinks-connected half of
    /// `/readyz`.
    pub readiness: crate::sink::Readiness,
    /// Each sink's check, run with the probe.
    pub checks: Vec<SinkCheck>,
    /// The register every sink pool records an abandoned batch's reason in
    /// (the clone passed to each [`SinkPool::spawn`](crate::sink::SinkPool::spawn)).
    /// A pipeline failure behind an abandoned batch names what it holds.
    pub failures: SinkFailures,
}

impl std::fmt::Debug for SinkRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkRuntime")
            .field("queues", &self.queues)
            .finish_non_exhaustive()
    }
}

pub(crate) use crate::sink::SinkDrainFn;
pub use crate::sink::{SinkCheckFn, SinkProbeFn};

/// One sink's [`SinkCheckFn`], under the sink's name.
pub(crate) struct SinkCheck {
    /// The sink's name, as its refusal and its `/readyz` condition carry it.
    pub sink: String,
    pub check: SinkCheckFn,
    /// The sink's `spate_sink_check_failing` gauge.
    pub metrics: crate::metrics::SinkCheckMetrics,
}

/// Terminal state of a pipeline run.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExitState {
    /// Drained and committed cleanly: a requested shutdown (SIGTERM or
    /// programmatic), or a bounded source reporting
    /// [`SourceEvent::Drained`](crate::source::SourceEvent::Drained) after
    /// exhausting its input. For the drained case this additionally
    /// guarantees every batch was acknowledged and the final watermark
    /// commit persisted (anything less exits `Failed`). A requested shutdown
    /// also reads `Completed` when its final flush failed, or its final commit
    /// failed with an error that is not
    /// [`Fatal`](crate::error::ErrorClass::Fatal).
    /// [`ExitReport::final_commit_error`] then holds the error. A requested
    /// shutdown can also read `Completed` with batches left unacknowledged or
    /// units not handed back, which
    /// [`ExitReport::unacknowledged_batches`] and
    /// [`ExitReport::hand_back_error`] report.
    Completed,
    /// A fatal error stopped the pipeline; the process should exit
    /// non-zero. It carries the first failure of the run. Later ones are only
    /// logged, and those of the pipeline threads are rate-limited.
    Failed(FatalError),
}

/// Outcome of [`PipelineRuntime::run`].
#[derive(Debug)]
#[non_exhaustive]
pub struct ExitReport {
    /// How the run ended.
    pub state: ExitState,
    /// The sink's drain report (absent when the sink drain hook could not
    /// run, e.g. the I/O runtime was already gone).
    pub sink_drain: Option<DrainReport>,
    /// The last committed watermark of the partitions the source held at the
    /// final commit. A partition whose lanes were retired or revoked during
    /// the run is left out. One that the next assignment hands back keeps
    /// its entry when no lanes were added since its revocation; otherwise it
    /// is listed once it commits again. With
    /// [`final_commit_error`](Self::final_commit_error) set, a position listed
    /// here may not be durable, and its records may replay. When `run` gave up
    /// on the final commit, the list is as it stood before that commit, which
    /// can still land. Empty after a controller panic, and when `run` gave up on
    /// a source call before the drain.
    pub final_watermarks: Vec<(PartitionId, i64)>,
    /// Why the run's last [`Source::commit`](crate::source::Source::commit) or
    /// the [`Source::flush_commits`](crate::source::Source::flush_commits)
    /// after it failed: the first error when both did. Records after the last
    /// durable position replay on the next start. The run can
    /// still read [`ExitState::Completed`]. `None` when both succeeded or neither
    /// ran, as after a controller panic. An earlier commit that failed is not
    /// listed. When `run` gave up on one of the two calls, this says so.
    pub final_commit_error: Option<SourceError>,
    /// How many batches stayed past the last acknowledged position of the
    /// partitions assigned when the run ended, including those of a unit the
    /// source handed back. Their records are read again, on the next start or
    /// by another instance, and so are those of a batch the sink wrote behind
    /// one it did not. A stop that finds the sink behind can leave some.
    ///
    /// Batches of a partition revoked during the run are not counted.
    /// Acknowledged batches are not either, and they can replay when the final
    /// commit fails, when their unit is handed back, or when the feed's close
    /// cannot send their acknowledgment. `None` when the count is unknown: after
    /// a controller panic, and when `run` gave up on a source call before the
    /// drain.
    pub unacknowledged_batches: Option<usize>,
    /// Why [`Source::stop_reading`](crate::source::Source::stop_reading)
    /// failed. Units the source did not hand back come back from the feed. A
    /// hand-back that fails in the feed's close is only logged. The run can
    /// still read [`ExitState::Completed`]. `None` when the call succeeded or
    /// was not made, as on a run that drained its input, after a controller
    /// panic, and when `run` gave up on a source call before the drain.
    pub hand_back_error: Option<SourceError>,
}

// A caller can move or borrow a report across `catch_unwind`. The error's
// source is a `dyn Error`, which would take both traits away, and nothing can
// change a finished report halfway.
impl std::panic::UnwindSafe for ExitReport {}
impl std::panic::RefUnwindSafe for ExitReport {}

/// How many partitions the exit line lists with their final watermarks.
const MAX_SHOWN_WATERMARKS: usize = 64;

/// `watermarks` as the exit line lists them, each as `partition: position`: at
/// most [`MAX_SHOWN_WATERMARKS`], then a count of the rest.
fn shown_watermarks(watermarks: &[(PartitionId, i64)]) -> String {
    let shown = watermarks.iter().map(|(p, at)| format!("{}: {at}", p.0));
    format!(
        "[{}]",
        crate::error::capped_list(shown, MAX_SHOWN_WATERMARKS)
    )
}

impl ExitReport {
    /// Log the outcome (state, sink drain, final watermarks, unacknowledged
    /// batches, and the errors of a failed final commit or hand-back) at the
    /// level matching it (`info` for a clean exit, `error` for a failure).
    ///
    /// The line lists the final watermarks of at most 64 partitions and counts
    /// the rest. [`final_watermarks`](Self::final_watermarks) holds them all.
    pub fn log(&self) {
        let shown = |error: &Option<SourceError>| {
            error
                .as_ref()
                .map(|e| tracing::field::display(crate::error::chain(e)))
        };
        let final_commit_error = shown(&self.final_commit_error);
        let hand_back_error = shown(&self.hand_back_error);
        match &self.state {
            ExitState::Completed => tracing::info!(
                state = ?self.state,
                drain = ?self.sink_drain,
                watermarks = %shown_watermarks(&self.final_watermarks),
                final_commit_error,
                unacknowledged_batches = self.unacknowledged_batches,
                hand_back_error,
                "pipeline finished"
            ),
            ExitState::Failed(failure) => tracing::error!(
                component = %failure.component,
                reason = %failure.reason,
                drain = ?self.sink_drain,
                watermarks = %shown_watermarks(&self.final_watermarks),
                final_commit_error,
                unacknowledged_batches = self.unacknowledged_batches,
                hand_back_error,
                "pipeline failed"
            ),
        }
    }

    /// The process exit code this outcome maps to: `0` for a clean exit,
    /// `1` for a failure.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self.state {
            ExitState::Completed => 0,
            ExitState::Failed(_) => 1,
        }
    }

    /// The report as a `Result`, so a `main` can `?` a failed run: a clean
    /// exit passes the report through, a failure returns the
    /// [`FatalError`] as the error.
    ///
    /// # Errors
    ///
    /// The run's [`FatalError`] when it ended in [`ExitState::Failed`].
    pub fn ok(self) -> Result<ExitReport, FatalError> {
        match &self.state {
            ExitState::Completed => Ok(self),
            ExitState::Failed(failure) => Err(failure.clone()),
        }
    }
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
pub(crate) mod fakes;
#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests;
