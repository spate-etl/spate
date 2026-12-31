//! The pipeline-thread driver loop.
//!
//! One driver owns a set of source lanes, one erased operator chain, and a
//! backpressure controller. Everything here is synchronous; the loop never
//! blocks on a channel send (the backpressure invariant) and heartbeats the
//! liveness probe on every iteration, including while paused, while
//! retrying a blocked batch, and while draining.

use super::runtime::RuntimeOptions;
use super::{DriverEvent, PauseCause, RunFailure, ThreadControl};
use crate::admin::HealthState;
use crate::backoff::Backoff;
use crate::backpressure::{BackpressureParams, InflightBudget, Transition, WatermarkController};
use crate::checkpoint::{AckRef, AdvanceCounter, PendingGate};
use crate::clock::{Clock, SharedClock, Stopwatch, SyncClock, SystemClock};
use crate::config::{BackpressureSection, CheckpointSection};
use crate::error::{ErrorClass, FatalError};
use crate::hash::FastMap;
use crate::metrics::{BackpressureMetrics, SourceMetrics, SourceOp};
use crate::ops::{BlockReason, PushOutcome, RunnableChain};
use crate::record::{PartitionId, RawPayload};
use crate::sink::ShardQueues;
use crate::source::{DrainBarrier, LaneId, PayloadBatch, SourceLane};
use crate::telemetry::RateLimit;
use std::any::Any;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

static POLL_ERROR_WARN: RateLimit = RateLimit::hot_path();
static GATE_WARN: RateLimit = RateLimit::hot_path();
static CEILING_PAUSE_WARN: RateLimit = RateLimit::hot_path();

/// Tuning for one driver thread. Constructed by the runtime; exposed to
/// tests.
#[derive(Clone, Debug)]
pub(crate) struct DriverParams {
    /// This thread's index (labels, heartbeats).
    pub thread: usize,
    /// Max payloads per lane poll.
    pub max_records: usize,
    /// Lane poll timeout; also the paused-loop sleep.
    pub poll_timeout: Duration,
    /// Flush the chain after this long without new data (drives partial
    /// encoder chunks out of idle pipelines).
    pub idle_flush: Duration,
    /// The longest wait between retries of a push or flush a full shard queue
    /// refused, and the wait before replaying a not-ready payload.
    pub blocked_retry: Duration,
    /// Queue fill ratio below which resume is allowed (mirrors the
    /// backpressure low watermark).
    pub queue_low_ratio: f64,
    /// Hard per-partition ceiling on registered-but-unadvanced batches
    /// (`checkpoint.max_pending_batches`). A lane whose partition is at the
    /// ceiling is skipped, not polled, so pending cannot exceed it.
    pub max_pending_batches: usize,
    /// How long a partition stays at the ceiling before its lanes are paused
    /// at the source (`backpressure.min_pause`).
    pub ceiling_pause_after: Duration,
}

impl DriverParams {
    /// Tuning for driver thread `thread` from the runtime options and the
    /// pipeline's backpressure and checkpoint settings.
    pub(crate) fn new(
        thread: usize,
        options: &RuntimeOptions,
        backpressure: &BackpressureSection,
        checkpoint: &CheckpointSection,
    ) -> Self {
        DriverParams {
            thread,
            max_records: options.max_records,
            poll_timeout: options.poll_timeout,
            idle_flush: options.idle_flush,
            blocked_retry: options.blocked_retry,
            queue_low_ratio: backpressure.low_ratio,
            max_pending_batches: checkpoint.max_pending_batches,
            ceiling_pause_after: backpressure.min_pause,
        }
    }
}

/// The watermark controller's parameters from the pipeline's backpressure
/// settings. A budget past `usize` saturates.
pub(crate) fn backpressure_params(section: &BackpressureSection) -> BackpressureParams {
    BackpressureParams::from_budget(
        usize::try_from(section.max_inflight_bytes.as_u64()).unwrap_or(usize::MAX),
        section.high_ratio,
        section.low_ratio,
        section.min_pause,
    )
}

/// How the driver loop ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DriverExit {
    /// Shutdown barrier arrived at; thread done.
    Completed,
    /// A fatal error was reported; thread done.
    Failed,
}

/// Everything a driver thread owns for its lifetime.
pub(crate) struct DriverContext<L> {
    pub params: DriverParams,
    pub control: crossbeam_channel::Receiver<ThreadControl<L>>,
    pub events: crossbeam_channel::Sender<DriverEvent>,
    /// Where the thread records what fails the run.
    pub failure: RunFailure,
    pub chain: Box<dyn RunnableChain>,
    pub bp: WatermarkController<SyncClock>,
    pub budget: Arc<InflightBudget>,
    /// Introspection clones of every installed sink's shard queues; the
    /// backpressure resume gate requires *all* of them below the low ratio.
    pub queues: Vec<ShardQueues>,
    pub health: Arc<HealthState>,
    pub bp_metrics: BackpressureMetrics,
    pub source_metrics: SourceMetrics,
    /// The drain's flag, set once the drain begins: checked inside
    /// long-running inner loops (blocked-batch retries) so a wedged batch
    /// cannot defer shutdown to the barrier timeout. A revocation sets no
    /// flag: a thread that holds a batch as not ready serves it from
    /// `control`.
    pub shutdown: Arc<AtomicBool>,
    /// Drives the idle flush and, through `bp`, the minimum pause.
    pub clock: SharedClock,
    /// Reads the drain deadlines, which the stop path cuts on this clock.
    pub stop_clock: SharedClock,
}

/// The ends of a [`DriverContext::detached`] thread that its caller drives.
#[cfg(any(test, feature = "testing"))]
pub(crate) struct Detached<L> {
    pub control: crossbeam_channel::Sender<ThreadControl<L>>,
    pub events: crossbeam_channel::Receiver<DriverEvent>,
    pub failure: RunFailure,
    pub budget: Arc<InflightBudget>,
    pub health: Arc<HealthState>,
}

#[cfg(any(test, feature = "testing"))]
impl<L> DriverContext<L> {
    /// Driver thread 0 with no runtime around it, on `clock`, and the ends its
    /// caller drives.
    ///
    /// It runs `chain` over `queues` with the given settings. The thread owns
    /// a fresh in-flight budget and health state, its metrics carry `labels`,
    /// and its shutdown flag stays unset.
    pub(crate) fn detached(
        options: &RuntimeOptions,
        backpressure: &BackpressureSection,
        checkpoint: &CheckpointSection,
        chain: Box<dyn RunnableChain>,
        queues: Vec<ShardQueues>,
        labels: &crate::metrics::ComponentLabels,
        clock: Arc<crate::clock::TestClock>,
    ) -> (Self, Detached<L>) {
        let (control_tx, control) = crossbeam_channel::unbounded();
        let (events, events_rx) = crossbeam_channel::unbounded();
        let failure = RunFailure::default();
        let budget = Arc::new(InflightBudget::new());
        let health =
            HealthState::with_clock(1, crate::admin::HealthThresholds::default(), clock.clone());
        let ctx = DriverContext {
            params: DriverParams::new(0, options, backpressure, checkpoint),
            control,
            events,
            failure: failure.clone(),
            chain,
            bp: WatermarkController::new_with_clock(
                backpressure_params(backpressure),
                SyncClock::new(clock.clone()),
            ),
            budget: Arc::clone(&budget),
            queues,
            health: Arc::clone(&health),
            bp_metrics: BackpressureMetrics::new(labels),
            source_metrics: SourceMetrics::shadow(labels),
            shutdown: Arc::new(AtomicBool::new(false)),
            clock: clock.clone(),
            stop_clock: clock,
        };
        let detached = Detached {
            control: control_tx,
            events: events_rx,
            failure,
            budget,
            health,
        };
        (ctx, detached)
    }
}

/// Run one driver thread to completion.
///
/// A panic is reported to the controller as a fatal error. The thread then
/// answers its barriers until it is told to stop, so the run does not wait out
/// a deadline for it.
pub(crate) fn run_driver<L: SourceLane>(ctx: DriverContext<L>) -> DriverExit {
    let thread = ctx.params.thread;
    let control = ctx.control.clone();
    let failure = ctx.failure.clone();
    let health = Arc::clone(&ctx.health);
    let mut lanes: Lanes<L> = Lanes::new();
    // Control messages received outside the drain at the top of the loop: by a
    // park with nothing to poll, or by a hold that could not serve them. They
    // are older than any message still in the channel, so they are served
    // first.
    let mut parked: VecDeque<ThreadControl<L>> = VecDeque::new();
    let ran = std::panic::catch_unwind(AssertUnwindSafe(|| drive(ctx, &mut lanes, &mut parked)));
    let exit = match ran {
        Ok(exit) => exit,
        Err(panic) => {
            // Recorded before any arrival, because the controller reads the
            // register once a shutdown's barrier completes.
            failure.record_on_thread(
                thread,
                thread_panicked(thread, "pipeline thread", panic.as_ref()),
            );
            lanes.settle()
        }
    };
    exit.unwrap_or_else(|| park_until_shutdown(&control, parked, lanes, &health, thread))
}

/// The driver loop. Returns `None` when the thread stops on a fatal error it
/// has reported, with its `Shutdown` still to come.
fn drive<L: SourceLane>(
    ctx: DriverContext<L>,
    lanes: &mut Lanes<L>,
    parked: &mut VecDeque<ThreadControl<L>>,
) -> Option<DriverExit> {
    let DriverContext {
        params,
        control,
        events,
        failure,
        chain,
        mut bp,
        budget,
        queues,
        health,
        bp_metrics,
        source_metrics,
        shutdown,
        clock,
        stop_clock,
    } = ctx;

    let mut chain = GuardedChain::new(chain, params.thread);
    let mut last_data = clock.now();
    let mut flushed_since_data = false;
    let mut pause_started: Option<Stopwatch> = None;
    // Consecutive empty or failed lane polls since the last batch; a skipped
    // lane does not count.
    let mut empty_polls: usize = 0;

    loop {
        health.heartbeat(params.thread);

        // 1. Control messages (never block).
        while let Some(msg) = parked.pop_front().or_else(|| control.try_recv().ok()) {
            let shutdown = serve(
                msg,
                lanes,
                &mut chain,
                &mut flushed_since_data,
                &mut bp,
                &budget,
                &failure,
                &health,
                &params,
                &*stop_clock,
            );
            if let Some((barrier, deadline)) = shutdown {
                lanes.owe(barrier, 1, Some(DriverExit::Failed));
                flush_until(
                    &mut chain,
                    deadline,
                    &*stop_clock,
                    &mut bp,
                    &budget,
                    &failure,
                    &health,
                    params.thread,
                    params.blocked_retry,
                );
                lanes.queue.clear();
                let exit = if chain.is_dropped() {
                    DriverExit::Failed
                } else {
                    DriverExit::Completed
                };
                // Dropping the chain closes this thread's shard-queue
                // senders; the terminal stage fails the acks of any records
                // it still parks (its documented Drop contract).
                drop(chain);
                lanes.settle();
                return Some(exit);
            }
        }

        if chain.is_dropped() {
            return None;
        }

        // 2. Backpressure transitions. Pause/resume are *requests*; only
        // the controller thread touches the Source.
        let queues_low = || queues_below_low(&queues, params.queue_low_ratio);
        if let Some(t) = bp.tick(&budget, queues_low) {
            apply_transition(t, lanes.ids(), &events, &bp_metrics, &mut pause_started);
        }
        if bp.is_paused() {
            std::thread::sleep(params.poll_timeout);
            continue;
        }

        // 3. Poll one lane (round-robin), or idle.
        if lanes.queue.is_empty() {
            // Wait on the control channel, not the clock. Sleeping out the full
            // poll timeout delays every control message by up to that long,
            // including `Shutdown` and the `AddLane` handing over the next unit.
            park_on_control(&control, parked, params.poll_timeout);
            idle_flush(
                &mut chain,
                clock.now().saturating_duration_since(last_data),
                &mut flushed_since_data,
                params.idle_flush,
                &mut bp,
                &budget,
                &failure,
                params.thread,
            );
            continue;
        }
        let lane_count = lanes.queue.len();

        // Head-of-line guard: while any lane in the rotation is producing, poll
        // with a zero timeout so one empty lane (a fetcher cold start, a
        // starved partition queue) never parks the thread while sibling lanes
        // hold ready data. Only a full empty pass blocks for the real timeout.
        let lane_timeout = if empty_polls >= lane_count {
            params.poll_timeout
        } else {
            Duration::ZERO
        };

        // Pending-ceiling gate: skip a lane whose partition has the full ceiling
        // of batches registered and not yet advanced past. The check precedes
        // the poll and a poll issues one batch, so pending stays at or under the
        // ceiling. A pass in which every lane is gated or finished parks on the
        // control channel, where the controller's next harvest reopens the
        // gates. A finished lane is never polled again, so its gate is not read.
        let finished = lanes.queue[0].finished();
        let partition = lanes.queue[0].partition();
        let at_ceiling = match lanes.gates.get_mut(&partition) {
            Some(g) if !finished => {
                let pending = g.issued.saturating_sub(g.advanced.get());
                let at = pending >= params.max_pending_batches as u64;
                // Edge-triggered: one line when the gate closes, so a partition
                // riding the ceiling reads as a state change rather than a log
                // stream.
                if at && !g.gated {
                    g.gated = true;
                    crate::rate_limited_warn!(
                        GATE_WARN,
                        partition = partition.0,
                        pending,
                        limit = params.max_pending_batches,
                        "partition at the pending-batch ceiling; skipping its \
                         lanes until acknowledgments retire batches"
                    );
                } else if !at && g.gated {
                    g.gated = false;
                    tracing::debug!(partition = partition.0, "pending-batch ceiling reopened");
                }
                // A gate that is open and was open on the last pass has
                // nothing to time and nothing to lift.
                if (at || g.closed_at.is_some())
                    && let Some(transition) =
                        g.source_request(at, &*clock, params.ceiling_pause_after)
                {
                    request_for_partition(transition, g.epoch, partition, &lanes.queue, &events);
                }
                at
            }
            _ => false,
        };
        if finished || at_ceiling {
            lanes.queue.rotate_left(1);
            lanes.skipped_streak += 1;
            if lanes.skipped_streak >= lane_count {
                lanes.skipped_streak = 0;
                park_on_control(&control, parked, params.poll_timeout);
                idle_flush(
                    &mut chain,
                    clock.now().saturating_duration_since(last_data),
                    &mut flushed_since_data,
                    params.idle_flush,
                    &mut bp,
                    &budget,
                    &failure,
                    params.thread,
                );
            }
            continue;
        }
        lanes.skipped_streak = 0;
        let mut lane = lanes.take_next();

        // The poll result borrows the lane's buffers, so the fatal is latched
        // here and acted on once this block ends.
        let (fatal_reported, polled_batch) = {
            let poll_started = Stopwatch::start(&SystemClock);
            let polled = lane
                .poll(params.max_records, lane_timeout)
                .inspect_err(|e| source_metrics.error(SourceOp::Poll, e.class()));
            source_metrics.poll_duration(poll_started.elapsed(&SystemClock));

            let mut fatal_reported = false;
            let polled_batch = matches!(polled, Ok(Some(_)));
            match polled {
                Ok(Some(mut batch)) => {
                    empty_polls = 0;
                    if let Some(g) = lanes.gates.get_mut(&partition) {
                        let id = batch.ack().batch_id();
                        // A batch stamped with another epoch has its
                        // registration discarded; nothing retires it from the
                        // gate.
                        if id.epoch == g.epoch {
                            g.issued = g.issued.max(id.seq + 1);
                        }
                    }
                    let mut counting = CountingBatch::new(&mut batch, params.max_records);
                    let outcome = drive_batch(
                        &mut chain,
                        &mut counting,
                        &mut bp,
                        &budget,
                        &queues,
                        &params,
                        &events,
                        &failure,
                        lanes,
                        &health,
                        &bp_metrics,
                        &mut pause_started,
                        &shutdown,
                        &control,
                        parked,
                        &mut flushed_since_data,
                        &*stop_clock,
                    );
                    source_metrics.batch(counting.records, counting.bytes);
                    // A batch with no payloads gives the chain nothing to hold,
                    // so it leaves the lull running that flushes what an
                    // earlier batch parked.
                    if counting.records > 0 {
                        last_data = clock.now();
                        flushed_since_data = false;
                    }
                    if let Err(error) = outcome {
                        failure.record_on_thread(params.thread, error);
                        fatal_reported = true;
                    }
                }
                Ok(None) => {
                    empty_polls = empty_polls.saturating_add(1);
                    idle_flush(
                        &mut chain,
                        clock.now().saturating_duration_since(last_data),
                        &mut flushed_since_data,
                        params.idle_flush,
                        &mut bp,
                        &budget,
                        &failure,
                        params.thread,
                    );
                }
                Err(e) if e.class() == ErrorClass::Fatal => {
                    failure.record_on_thread(
                        params.thread,
                        FatalError {
                            component: format!("driver-{}", params.thread),
                            reason: format!("source poll failed: {}", crate::error::chain(&e)),
                        },
                    );
                    fatal_reported = true;
                }
                Err(e) => {
                    // Counts toward the empty pass: a lane looping on a
                    // retryable error degrades to the blocking cadence rather
                    // than spinning on zero-timeout polls.
                    empty_polls = empty_polls.saturating_add(1);
                    crate::rate_limited_warn!(
                        POLL_ERROR_WARN,
                        thread = params.thread,
                        error = %crate::error::chain(&e),
                        "retryable source poll error"
                    );
                }
            }
            (fatal_reported, polled_batch)
        };
        if polled_batch {
            // The batch is finished, and the lane's next poll may be a long
            // way off behind a gate or a pause.
            lane.release_batch();
        }
        lanes.put_back(lane);
        if fatal_reported {
            // Dropping the chain on return closes this thread's shard-queue
            // senders and fails any parked acks (the terminal's Drop
            // contract).
            return None;
        }
    }
}

/// Driver-side half of one partition's pending-ceiling gate.
struct GateState {
    /// Assignment epoch the gate belongs to; batches from other epochs are
    /// stale and uncounted.
    epoch: u32,
    /// Batches the controller has advanced past (shared counter).
    advanced: AdvanceCounter,
    /// Batches this thread has issued for the partition, derived from the
    /// contiguous ack sequence. The count is exact, since a partition has one
    /// issuing thread.
    issued: u64,
    /// Whether the partition is currently at the ceiling, so the WARN on
    /// closing (and the DEBUG on reopening) fire on the edge, not per poll.
    gated: bool,
    /// When the pass that found the partition at the ceiling ran, for as long
    /// as it has stayed there.
    closed_at: Option<Instant>,
    /// Whether the source was asked to pause the partition's lanes for this
    /// stay at the ceiling.
    paused: bool,
}

impl GateState {
    /// Record a pass that found the partition at the ceiling (`at`) or below
    /// it, and return what to ask of the source: a pause once the partition
    /// has stayed at the ceiling for `pause_after`, and a resume when a paused
    /// one leaves it. The clock is read only at the ceiling.
    #[cold]
    #[inline(never)]
    fn source_request(
        &mut self,
        at: bool,
        clock: &dyn Clock,
        pause_after: Duration,
    ) -> Option<Transition> {
        if !at {
            self.closed_at = None;
            return std::mem::take(&mut self.paused).then_some(Transition::Resume);
        }
        if self.paused {
            return None;
        }
        let now = clock.now();
        let since = *self.closed_at.get_or_insert(now);
        if now.saturating_duration_since(since) < pause_after {
            return None;
        }
        self.paused = true;
        Some(Transition::Pause)
    }
}

/// Ask the controller to pause or resume this thread's lanes on `partition`
/// at the source, for the ceiling gate of assignment `epoch`.
#[cold]
#[inline(never)]
fn request_for_partition<L: SourceLane>(
    transition: Transition,
    epoch: u32,
    partition: PartitionId,
    lanes: &VecDeque<Box<L>>,
    events: &crossbeam_channel::Sender<DriverEvent>,
) {
    let lanes: Vec<LaneId> = lanes
        .iter()
        .filter(|l| l.partition() == partition)
        .map(|l| l.id())
        .collect();
    let cause = PauseCause::Ceiling { epoch };
    let _ = events.send(match transition {
        Transition::Pause => {
            crate::rate_limited_warn!(
                CEILING_PAUSE_WARN,
                partition = partition.0,
                "partition held at the pending-batch ceiling; pausing its lanes at the source"
            );
            DriverEvent::PauseLanes { lanes, cause }
        }
        Transition::Resume => DriverEvent::ResumeLanes { lanes, cause },
    });
}

/// Park on the control channel for up to `poll_timeout`. A thread with nothing
/// pollable (no lanes, or every lane gated or finished) is waiting for a
/// control message, or, when gated, for the controller's next harvest. A
/// received message is stashed for the drain at the top of the loop.
fn park_on_control<L>(
    control: &crossbeam_channel::Receiver<ThreadControl<L>>,
    parked: &mut VecDeque<ThreadControl<L>>,
    poll_timeout: Duration,
) {
    match control.recv_timeout(poll_timeout) {
        Ok(msg) => parked.push_back(msg),
        Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
        Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
            // The controller is gone and no message can arrive; keep the
            // idle cadence rather than spinning hot.
            std::thread::sleep(poll_timeout);
        }
    }
}

/// The lanes a thread owns, and what it tracks for their partitions.
struct Lanes<L> {
    /// In poll order. The lane being polled is out of the queue, so the others
    /// can come and go while its batch borrows it. Boxed because every poll
    /// moves a lane out and back.
    queue: VecDeque<Box<L>>,
    /// The lane out for its poll.
    polled: Option<(LaneId, PartitionId)>,
    /// The pending-ceiling gate per owned partition: `issued` counts the
    /// batches this thread registered, `advanced` is the controller's
    /// retirement counter. A lane is skipped while the difference is at
    /// `checkpoint.max_pending_batches`.
    gates: FastMap<PartitionId, GateState>,
    /// Consecutive lanes skipped as gated or finished; a full skipped pass
    /// parks on the control channel.
    skipped_streak: usize,
    /// What the message being served still owes its barrier.
    owed: Option<Owed>,
}

/// Arrivals a thread makes at a barrier once it has dropped the lanes they
/// stand for.
struct Owed {
    barrier: DrainBarrier,
    arrivals: usize,
    /// How the thread ends if it panics before it arrives. `None` when it has
    /// still to take its `Shutdown`.
    exit: Option<DriverExit>,
}

impl<L: SourceLane> Lanes<L> {
    fn new() -> Self {
        Lanes {
            queue: VecDeque::new(),
            polled: None,
            gates: FastMap::default(),
            skipped_streak: 0,
            owed: None,
        }
    }

    /// Record arrivals before the work that can panic, so that
    /// [`settle`](Self::settle) can make them after one.
    fn owe(&mut self, barrier: DrainBarrier, arrivals: usize, exit: Option<DriverExit>) {
        self.owed = Some(Owed {
            barrier,
            arrivals,
            exit,
        });
    }

    /// Make the recorded arrivals, and return the exit recorded with them.
    fn settle(&mut self) -> Option<DriverExit> {
        let owed = self.owed.take()?;
        for _ in 0..owed.arrivals {
            owed.barrier.arrive();
        }
        owed.exit
    }

    /// Take the front lane out for its poll.
    ///
    /// # Panics
    ///
    /// When the queue is empty.
    fn take_next(&mut self) -> Box<L> {
        let lane = self.queue.pop_front().expect("the queue holds a lane");
        self.polled = Some((lane.id(), lane.partition()));
        lane
    }

    /// Return the lane [`take_next`](Self::take_next) took, behind the others.
    fn put_back(&mut self, lane: Box<L>) {
        self.polled = None;
        self.queue.push_back(lane);
    }

    /// Every lane's ID, the polled one included.
    fn ids(&self) -> Vec<LaneId> {
        self.polled
            .iter()
            .map(|&(id, _)| id)
            .chain(self.queue.iter().map(|l| l.id()))
            .collect()
    }

    fn add(&mut self, lane: L, gate: Option<PendingGate>) {
        if let Some(gate) = gate {
            match self.gates.get(&lane.partition()) {
                // A later epoch replaces the gate wholesale; the issued count
                // restarts with the sequence.
                Some(g) if g.epoch >= gate.epoch => {}
                _ => {
                    self.gates.insert(
                        lane.partition(),
                        GateState {
                            epoch: gate.epoch,
                            advanced: gate.advanced,
                            issued: 0,
                            gated: false,
                            closed_at: None,
                            paused: false,
                        },
                    );
                }
            }
        }
        self.queue.push_back(Box::new(lane));
    }

    /// Take out the queued lanes in `named`, and drop the gates of partitions
    /// left with no lane. The polled lane and its gate stay.
    fn remove(&mut self, named: &[LaneId]) -> VecDeque<Box<L>> {
        let (gone, kept) = std::mem::take(&mut self.queue)
            .into_iter()
            .partition(|l| named.contains(&l.id()));
        self.queue = kept;
        let (queue, polled) = (&self.queue, self.polled);
        self.gates.retain(|p, _| {
            polled.is_some_and(|(_, held)| held == *p) || queue.iter().any(|l| l.partition() == *p)
        });
        // A streak counted against the old rotation would park the smaller one
        // before it has seen every lane.
        self.skipped_streak = 0;
        gone
    }

    /// Whether `named` has the polled lane.
    fn names_polled(&self, named: &[LaneId]) -> bool {
        self.polled.is_some_and(|(id, _)| named.contains(&id))
    }

    /// Whether a stop in `queued` leaves this thread no lane on the polled
    /// lane's partition, once the messages before it are served.
    ///
    /// Failing a batch stalls its partition for as long as the partition stays
    /// assigned, so a revocation that leaves a lane on it does not count.
    fn loses_polled_partition(&self, queued: &VecDeque<ThreadControl<L>>) -> bool {
        let Some((polled, partition)) = self.polled else {
            return false;
        };
        let mut left: Vec<LaneId> = self
            .queue
            .iter()
            .filter(|l| l.partition() == partition)
            .map(|l| l.id())
            .chain(std::iter::once(polled))
            .collect();
        for msg in queued {
            match msg {
                ThreadControl::AddLane { lane, .. } if lane.partition() == partition => {
                    left.push(lane.id());
                }
                ThreadControl::DropLanes { lanes } => left.retain(|id| !lanes.contains(id)),
                ThreadControl::StopLanes { lanes, .. } => {
                    left.retain(|id| !lanes.contains(id));
                    if left.is_empty() {
                        return true;
                    }
                }
                _ => {}
            }
        }
        false
    }
}

/// Serve one control message. A `Shutdown` is handed back as its barrier and
/// deadline, because the caller owns the chain it drops.
#[expect(
    clippy::too_many_arguments,
    reason = "free function over disjoint driver-state borrows"
)]
#[must_use]
fn serve<L: SourceLane>(
    msg: ThreadControl<L>,
    lanes: &mut Lanes<L>,
    chain: &mut GuardedChain,
    flushed_since_data: &mut bool,
    bp: &mut WatermarkController<SyncClock>,
    budget: &InflightBudget,
    failure: &RunFailure,
    health: &HealthState,
    params: &DriverParams,
    stop_clock: &dyn Clock,
) -> Option<(DrainBarrier, Instant)> {
    match msg {
        ThreadControl::AddLane { lane, gate } => lanes.add(lane, gate),
        ThreadControl::StopLanes {
            lanes: stop,
            barrier,
            deadline,
        } => {
            let gone = lanes.remove(&stop);
            let stopped = gone.len();
            // One arrival per stopped lane; the source sized the barrier by
            // lane count.
            lanes.owe(barrier, stopped, None);
            drop(gone);
            if stopped > 0 {
                flush_until(
                    chain,
                    deadline,
                    stop_clock,
                    bp,
                    budget,
                    failure,
                    health,
                    params.thread,
                    params.blocked_retry,
                );
            }
            lanes.settle();
        }
        ThreadControl::FlushNow => {
            // Push the tail out now so the acks it holds can resolve instead
            // of waiting out a full `idle_flush` lull. Held acks pin partition
            // watermarks under sustained load.
            match chain.flush() {
                PushOutcome::Done => {
                    *flushed_since_data = true;
                    bp.on_push_done();
                }
                PushOutcome::Blocked { .. } => bp.on_queue_rejected(budget),
                PushOutcome::Fatal(error) => failure.record_on_thread(params.thread, error),
            }
        }
        ThreadControl::DropLanes { lanes: retired } => {
            // Committed-and-complete lanes are dropped without a flush; their
            // records are already sink-durable, and flushing here emits a
            // partial chunk once per completed unit.
            drop(lanes.remove(&retired));
        }
        ThreadControl::Shutdown { barrier, deadline } => return Some((barrier, deadline)),
    }
    None
}

/// A fatal thread must not vanish before the drain choreography. The
/// controller sizes its shutdown [`DrainBarrier`](crate::source::DrainBarrier)
/// by thread count, so a driver that returned early would force every
/// fatal-initiated shutdown to burn the full drain timeout waiting on an
/// arrival that can never come. Park here (chain already dropped, lanes
/// released on request) until `Shutdown` arrives, then join the barrier. The
/// messages in `parked` are served before the channel's.
///
/// A lane whose poll panicked is gone from the queue and still named in
/// `lanes`, so a revocation of it is answered for too.
fn park_until_shutdown<L: SourceLane>(
    control: &crossbeam_channel::Receiver<ThreadControl<L>>,
    mut parked: VecDeque<ThreadControl<L>>,
    mut lanes: Lanes<L>,
    health: &HealthState,
    thread: usize,
) -> DriverExit {
    loop {
        health.heartbeat(thread);
        let next = parked
            .pop_front()
            .map_or_else(|| control.recv_timeout(Duration::from_millis(50)), Ok);
        match next {
            // Nothing polls the lane. It is kept because a revocation that
            // names it waits for an arrival.
            Ok(ThreadControl::AddLane { lane, .. }) => lanes.queue.push_back(Box::new(lane)),
            Ok(ThreadControl::StopLanes {
                lanes: stop,
                barrier,
                ..
            }) => {
                let gone = lanes.remove(&stop);
                let mut stopped = gone.len();
                if lanes.names_polled(&stop) {
                    lanes.polled = None;
                    stopped += 1;
                }
                gone.into_iter().for_each(drop_guarded);
                for _ in 0..stopped {
                    barrier.arrive();
                }
            }
            Ok(ThreadControl::DropLanes { lanes: retired }) => {
                lanes.remove(&retired).into_iter().for_each(drop_guarded);
            }
            // Chain already dropped here; nothing to flush.
            Ok(ThreadControl::FlushNow) => {}
            Ok(ThreadControl::Shutdown { barrier, .. }) => {
                lanes.queue.into_iter().for_each(drop_guarded);
                barrier.arrive();
                return DriverExit::Failed;
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => return DriverExit::Failed,
        }
    }
}

/// Drop `lane` on a thread that has reported its failure. A panic in the drop
/// ends there, because the thread still has barriers to arrive at.
fn drop_guarded<T>(lane: T) {
    let _ = std::panic::catch_unwind(AssertUnwindSafe(|| drop(lane)));
}

/// Serve control messages while the polled lane's batch is held as not ready.
/// Returns whether a revocation takes the batch's partition, which ends the
/// hold.
///
/// A message that names the polled lane stays in `parked` for the top of the
/// loop, and so does a shutdown, which drops the chain. Every message behind
/// one of them stays too, because messages are served in the order they were
/// sent.
#[expect(
    clippy::too_many_arguments,
    reason = "free function over disjoint driver-state borrows"
)]
fn serve_during_hold<L: SourceLane>(
    control: &crossbeam_channel::Receiver<ThreadControl<L>>,
    parked: &mut VecDeque<ThreadControl<L>>,
    lanes: &mut Lanes<L>,
    chain: &mut GuardedChain,
    flushed_since_data: &mut bool,
    bp: &mut WatermarkController<SyncClock>,
    budget: &InflightBudget,
    failure: &RunFailure,
    health: &HealthState,
    params: &DriverParams,
    stop_clock: &dyn Clock,
) -> bool {
    parked.extend(control.try_iter());
    while let Some(msg) = parked.pop_front_if(|msg| match msg {
        ThreadControl::StopLanes { lanes: named, .. }
        | ThreadControl::DropLanes { lanes: named } => !lanes.names_polled(named),
        ThreadControl::Shutdown { .. } => false,
        ThreadControl::AddLane { .. } | ThreadControl::FlushNow => true,
    }) {
        let shutdown = serve(
            msg,
            lanes,
            chain,
            flushed_since_data,
            bp,
            budget,
            failure,
            health,
            params,
            stop_clock,
        );
        debug_assert!(shutdown.is_none(), "a shutdown stays parked");
    }
    lanes.loses_polled_partition(parked)
}

/// The error a thread stops with when `what` panics on it.
fn thread_panicked(thread: usize, what: &str, panic: &(dyn Any + Send)) -> FatalError {
    FatalError {
        component: format!("driver-{thread}"),
        reason: format!("{what} panicked: {}", crate::task::panic_text(panic)),
    }
}

/// A thread's operator chain, which the first call that panics drops.
///
/// A chain that panicked can hold rows its encoder has lost beside the
/// acknowledgments for them. A later flush would ship the one without the
/// other and commit past the lost rows. Dropping the chain fails those
/// acknowledgments.
struct GuardedChain {
    /// The error it was dropped for, once it is.
    chain: Result<Box<dyn RunnableChain>, FatalError>,
    thread: usize,
}

impl GuardedChain {
    fn new(chain: Box<dyn RunnableChain>, thread: usize) -> Self {
        GuardedChain {
            chain: Ok(chain),
            thread,
        }
    }

    fn is_dropped(&self) -> bool {
        self.chain.is_err()
    }

    /// Push a batch. A dropped chain answers the error it was dropped for, so
    /// the batch fails.
    fn push_batch(&mut self, batch: &mut dyn PayloadBatch<'_>, from: usize) -> PushOutcome {
        self.call(|chain| chain.push_batch(batch, from))
            .unwrap_or_else(PushOutcome::Fatal)
    }

    /// Flush the chain. A dropped chain has nothing to flush, and its error is
    /// already reported.
    fn flush(&mut self) -> PushOutcome {
        self.call(|chain| chain.flush())
            .unwrap_or(PushOutcome::Done)
    }

    fn abandon_batch(&mut self) {
        if let Ok(chain) = &mut self.chain {
            chain.abandon_batch();
        }
    }

    /// Run `f` on the chain, or return the error an earlier call dropped it
    /// for.
    fn call(
        &mut self,
        f: impl FnOnce(&mut dyn RunnableChain) -> PushOutcome,
    ) -> Result<PushOutcome, FatalError> {
        let chain = self.chain.as_deref_mut().map_err(|e| e.clone())?;
        Ok(
            match std::panic::catch_unwind(AssertUnwindSafe(|| f(chain))) {
                Ok(outcome) => outcome,
                Err(panic) => {
                    let error = thread_panicked(self.thread, "operator chain", panic.as_ref());
                    self.chain = Err(error.clone());
                    PushOutcome::Fatal(error)
                }
            },
        )
    }
}

/// The acknowledgment of the batch in hand, which fails when the thread
/// unwinds. A plain handle fails the batch only if it is the last to drop, and
/// queued chunks can hold others.
struct FailOnPanic(AckRef);

impl Drop for FailOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.fail();
        }
    }
}

/// Push one batch through the chain, retrying blocked pushes with the
/// resume cursor until the batch completes or is abandoned for replay.
///
/// A blocked batch is abandoned once `shutdown` is set. A batch held as not
/// ready is also abandoned once a revocation takes its partition, or once a
/// flush served during the hold panics. The thread serves its other control
/// messages during the hold. A batch blocked
/// on capacity does neither, because the drain's flush waits on the same full
/// queue.
///
/// The batch borrows the lane's buffers, so the retry loop must hold it.
/// While blocked, the loop records each rejection with the backpressure
/// controller and ticks it, heartbeats, and sleeps for [`retry_wait`]. A rejection
/// raises a pause request at once while a shard worker waits for a write
/// permit, and otherwise once rejections have lasted `min_pause`. The
/// never-block invariant is about channel sends; deferring this thread's
/// *next* poll is what backpressure does.
#[expect(
    clippy::too_many_arguments,
    reason = "free function over disjoint driver-state borrows"
)]
fn drive_batch<L: SourceLane>(
    chain: &mut GuardedChain,
    batch: &mut dyn PayloadBatch<'_>,
    bp: &mut WatermarkController<SyncClock>,
    budget: &InflightBudget,
    queues: &[ShardQueues],
    params: &DriverParams,
    events: &crossbeam_channel::Sender<DriverEvent>,
    failure: &RunFailure,
    lanes: &mut Lanes<L>,
    health: &HealthState,
    bp_metrics: &BackpressureMetrics,
    pause_started: &mut Option<Stopwatch>,
    shutdown: &AtomicBool,
    control: &crossbeam_channel::Receiver<ThreadControl<L>>,
    parked: &mut VecDeque<ThreadControl<L>>,
    flushed_since_data: &mut bool,
    stop_clock: &dyn Clock,
) -> Result<(), FatalError> {
    // Cloned before the first push. After a panic the batch may be in an
    // arbitrary state, but this handle can still fail it.
    let ack = FailOnPanic(batch.ack().clone());
    let mut from = 0usize;
    let mut capacity = None;
    loop {
        health.heartbeat(params.thread);
        match chain.push_batch(batch, from) {
            PushOutcome::Done => {
                bp.on_push_done();
                return Ok(());
            }
            PushOutcome::Blocked { resume_at, reason } => {
                debug_assert!(resume_at >= from, "resume cursor must not go backwards");
                from = resume_at;
                // Abandon a batch that cannot unblock rather than hold a
                // shutdown or a revocation to its deadline.
                let cause = if shutdown.load(Ordering::Relaxed) {
                    Some("shutdown")
                } else if reason == BlockReason::NotReady {
                    let revoked = serve_during_hold(
                        control,
                        parked,
                        lanes,
                        chain,
                        flushed_since_data,
                        bp,
                        budget,
                        failure,
                        health,
                        params,
                        stop_clock,
                    );
                    if chain.is_dropped() {
                        // The flush has reported its panic. Another push would
                        // report it again.
                        Some("a panic")
                    } else {
                        revoked.then_some("revocation")
                    }
                } else {
                    None
                };
                if let Some(cause) = cause {
                    tracing::warn!(
                        thread = params.thread,
                        "{cause} during a blocked batch; abandoning it for replay"
                    );
                    // The failed acknowledgment keeps the batch's positions
                    // uncommitted, so its records are read again.
                    ack.0.fail();
                    // Discard the chain's mid-batch cursor and not-ready stash;
                    // otherwise the drain's flush or the next batch trips the
                    // resume asserts or replays the stale payload.
                    chain.abandon_batch();
                    return Ok(());
                }
                // Only sink pressure engages the backpressure controller; a
                // not-ready wait is counted by the chain and retried.
                if reason == BlockReason::Capacity {
                    bp.on_queue_rejected(budget);
                    let queues_low = || queues_below_low(queues, params.queue_low_ratio);
                    if let Some(t) = bp.tick(budget, queues_low) {
                        apply_transition(t, lanes.ids(), events, bp_metrics, pause_started);
                    }
                }
                std::thread::sleep(retry_wait(reason, &mut capacity, params.blocked_retry));
            }
            PushOutcome::Fatal(error) => {
                ack.0.fail();
                return Err(error);
            }
        }
    }
}

/// Wraps a lane batch to count payloads and payload bytes as the chain
/// consumes them, feeding `spate_source_records_total` and
/// `spate_source_bytes_total`. Counting happens per payload (not per derived
/// record), and each payload is yielded exactly once even across
/// blocked-batch retries, so the totals are exact.
struct CountingBatch<'a, 'buf> {
    inner: &'a mut dyn PayloadBatch<'buf>,
    /// What the poll asked for, which a debug build holds the batch to.
    max_records: usize,
    records: u64,
    bytes: u64,
}

impl<'a, 'buf> CountingBatch<'a, 'buf> {
    fn new(inner: &'a mut dyn PayloadBatch<'buf>, max_records: usize) -> Self {
        CountingBatch {
            inner,
            max_records,
            records: 0,
            bytes: 0,
        }
    }
}

impl<'buf> PayloadBatch<'buf> for CountingBatch<'_, 'buf> {
    fn next_payload(&mut self) -> Option<RawPayload<'buf>> {
        let payload = self.inner.next_payload()?;
        // A batch that never ends would otherwise grow the chain's buffers
        // until memory runs out, so a test fails here instead.
        debug_assert!(
            self.records < self.max_records as u64,
            "the batch yields more than the {} payloads its poll asked for",
            self.max_records
        );
        self.records += 1;
        self.bytes +=
            payload.bytes.len() as u64 + payload.key.map(<[u8]>::len).unwrap_or_default() as u64;
        Some(payload)
    }

    fn ack(&self) -> &AckRef {
        self.inner.ack()
    }
}

/// The first wait before retrying a push or flush that a full shard queue
/// refused.
const CAPACITY_RETRY_FIRST: Duration = Duration::from_micros(200);

/// The wait before retrying a blocked push or flush.
///
/// A capacity block waits [`CAPACITY_RETRY_FIRST`], or `blocked_retry` when
/// that is shorter, doubling on each further block that shares `capacity` up to
/// `blocked_retry`. A shard worker drains
/// its queue in passes far shorter than `blocked_retry`, so the first retries
/// usually find room. A not-ready block waits `blocked_retry`.
fn retry_wait(
    reason: BlockReason,
    capacity: &mut Option<Backoff>,
    blocked_retry: Duration,
) -> Duration {
    match reason {
        BlockReason::Capacity => capacity
            .get_or_insert_with(|| Backoff::new(CAPACITY_RETRY_FIRST, blocked_retry))
            .next_delay(),
        BlockReason::NotReady => blocked_retry,
    }
}

/// Best-effort chain flush with a deadline (revocation and shutdown).
/// A flush still blocked at the deadline is abandoned. The terminal
/// stage's Drop contract fails any parked acknowledgments, so abandoned
/// data replays instead of being committed.
#[expect(
    clippy::too_many_arguments,
    reason = "free function over disjoint driver-state borrows"
)]
fn flush_until(
    chain: &mut GuardedChain,
    deadline: Instant,
    stop_clock: &dyn Clock,
    bp: &mut WatermarkController<SyncClock>,
    budget: &InflightBudget,
    failure: &RunFailure,
    health: &HealthState,
    thread: usize,
    blocked_retry: Duration,
) {
    let mut capacity = None;
    loop {
        health.heartbeat(thread);
        match chain.flush() {
            PushOutcome::Done => {
                bp.on_push_done();
                return;
            }
            PushOutcome::Blocked { .. } => {
                bp.on_queue_rejected(budget);
                if stop_clock.now() >= deadline {
                    tracing::error!(
                        thread,
                        "drain deadline exceeded with the chain still blocked; \
                         abandoning parked records for replay"
                    );
                    return;
                }
                let wait = retry_wait(BlockReason::Capacity, &mut capacity, blocked_retry);
                // A wait never carries the drain past its deadline.
                std::thread::sleep(wait.min(deadline.saturating_duration_since(stop_clock.now())));
            }
            PushOutcome::Fatal(error) => {
                failure.record_on_thread(thread, error);
                return;
            }
        }
    }
}

/// Flush partial terminal state once per data lull, once `quiet_for` since
/// the last data reaches `after`.
#[expect(
    clippy::too_many_arguments,
    reason = "free function over disjoint driver-state borrows"
)]
fn idle_flush(
    chain: &mut GuardedChain,
    quiet_for: Duration,
    flushed_since_data: &mut bool,
    after: Duration,
    bp: &mut WatermarkController<SyncClock>,
    budget: &InflightBudget,
    failure: &RunFailure,
    thread: usize,
) {
    if *flushed_since_data || quiet_for < after {
        return;
    }
    match chain.flush() {
        PushOutcome::Done => {
            *flushed_since_data = true;
            bp.on_push_done();
        }
        PushOutcome::Blocked { .. } => {
            // Full queues while idle: record the rejection for the main-loop
            // tick, and retry the flush on the next pass.
            bp.on_queue_rejected(budget);
        }
        PushOutcome::Fatal(error) => failure.record_on_thread(thread, error),
    }
}

/// Whether every shard queue of every installed sink is at or below `ratio`
/// of its capacity, the reading the backpressure controller takes before a
/// resume.
fn queues_below_low(queues: &[ShardQueues], ratio: f64) -> bool {
    queues.iter().all(|q| q.all_below(ratio))
}

fn apply_transition(
    t: Transition,
    owned: Vec<LaneId>,
    events: &crossbeam_channel::Sender<DriverEvent>,
    bp_metrics: &BackpressureMetrics,
    pause_started: &mut Option<Stopwatch>,
) {
    match t {
        Transition::Pause => {
            *pause_started = Some(Stopwatch::start(&SystemClock));
            bp_metrics.pause_started();
            let _ = events.send(DriverEvent::PauseLanes {
                lanes: owned,
                cause: PauseCause::Backpressure,
            });
        }
        Transition::Resume => {
            let paused_for = pause_started
                .take()
                .map(|s| s.elapsed(&SystemClock))
                .unwrap_or_default();
            bp_metrics.pause_ended(paused_for);
            let _ = events.send(DriverEvent::ResumeLanes {
                lanes: owned,
                cause: PauseCause::Backpressure,
            });
        }
    }
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::HealthThresholds;
    use crate::clock::TestClock;
    use crate::metrics::ComponentLabels;
    use crate::pipeline::fakes::{ChainMode, ChainShared, FakeChain, HoldEnd, SourceLog};
    use crate::sink::EncodedChunk;
    use crate::source::DefaultLane;
    use bytesize::ByteSize;
    use spate_test::{HANG, LogCapture, wait_until};
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::mpsc;

    /// A thread's lanes, each on the partition of its own number and with a
    /// gate for it.
    fn lanes(ids: &[u32]) -> Lanes<PartitionLane> {
        let mut lanes = Lanes::new();
        for &id in ids {
            let gate = PendingGate {
                epoch: 1,
                advanced: AdvanceCounter::new(),
            };
            lanes.add(PartitionLane(LaneId(id), PartitionId(id)), Some(gate));
        }
        lanes
    }

    /// The partitions `lanes` keeps a gate for, sorted.
    fn gated(lanes: &Lanes<PartitionLane>) -> Vec<PartitionId> {
        let mut partitions: Vec<PartitionId> = lanes.gates.keys().copied().collect();
        partitions.sort_unstable_by_key(|p| p.0);
        partitions
    }

    /// Each lane is lent in turn, and the IDs name it while it is out.
    #[test]
    fn a_lane_out_for_its_poll_is_still_listed() {
        let mut held = lanes(&[0, 1, 2]);
        for turn in [0, 1, 2, 0] {
            let lane = held.take_next();
            assert_eq!(lane.id(), LaneId(turn));
            let mut ids = held.ids();
            ids.sort_unstable();
            assert_eq!(ids, [LaneId(0), LaneId(1), LaneId(2)], "lane {turn} out");
            held.put_back(lane);
        }
    }

    /// Lanes removed while another is out for its poll take their gates with
    /// them. The polled lane is not removed, and its gate stays.
    #[test]
    fn removing_lanes_keeps_the_polled_lanes_gate() {
        let mut held = lanes(&[0, 1, 2]);
        let lane = held.take_next();
        assert_eq!(held.remove(&[LaneId(0), LaneId(1)]).len(), 1);
        assert_eq!(gated(&held), [PartitionId(0), PartitionId(2)]);
        held.put_back(lane);
        assert_eq!(held.remove(&[LaneId(0)]).len(), 1);
        assert_eq!(gated(&held), [PartitionId(2)]);
    }

    /// A lane added under the gate's own epoch or an earlier one keeps the
    /// partition's issued count. A later epoch starts it again.
    #[test]
    fn only_a_later_epoch_replaces_a_gate() {
        let partition = PartitionId(0);
        let mut held = Lanes::new();
        let mut add = |id, epoch| {
            let gate = PendingGate {
                epoch,
                advanced: AdvanceCounter::new(),
            };
            held.add(PartitionLane(LaneId(id), partition), Some(gate));
            let gate = held.gates.get_mut(&partition).unwrap();
            let before = (gate.epoch, gate.issued);
            gate.issued = 5;
            before
        };
        assert_eq!(add(0, 2), (2, 0));
        assert_eq!(add(1, 2), (2, 5));
        assert_eq!(add(2, 1), (2, 5));
        assert_eq!(add(3, 3), (3, 0));
    }

    /// A paused thread stays paused while a sink queue is above the low ratio,
    /// with the budget already drained, and resumes once the queue is down to
    /// it.
    #[test]
    fn full_shard_queues_hold_a_pause() {
        const BUDGET: u64 = 1_000;
        let clock = TestClock::frozen();
        let options = RuntimeOptions {
            poll_timeout: Duration::from_millis(1),
            ..RuntimeOptions::default()
        };
        // No minimum pause, so only the budget and the queues decide a resume.
        let backpressure = BackpressureSection {
            max_inflight_bytes: ByteSize::b(BUDGET),
            high_ratio: 0.8,
            low_ratio: 0.5,
            min_pause: Duration::ZERO,
        };
        // Four slots at a ratio of 0.5: three queued is above it, two is at it.
        let (queues, mut receivers) = crate::sink::shard_queues(1, 4);
        for _ in 0..3 {
            queues.try_send(0, crate::sink::test_chunk()).unwrap();
        }
        let shared = Arc::new(ChainShared::default());
        let chain = FakeChain {
            shared: Arc::clone(&shared),
            log: Arc::new(Mutex::new(SourceLog::default())),
            mode: ChainMode::Ok,
            batches_seen: 0,
        };
        let (ctx, driver) = DriverContext::<DefaultLane>::detached(
            &options,
            &backpressure,
            &CheckpointSection::default(),
            Box::new(chain),
            vec![queues],
            &ComponentLabels::new("full-queues-hold-a-pause", "driver-0", "driver"),
            clock.clone(),
        );
        let thread = crate::task::spawn_thread("full-queues", move || run_driver(ctx)).unwrap();

        // A failed assertion is caught so the thread still gets its
        // `Shutdown`; the handle joins it on drop.
        let checked = std::panic::catch_unwind(AssertUnwindSafe(|| {
            driver.budget.add(usize::try_from(BUDGET).unwrap());
            assert!(matches!(
                driver.events.recv_timeout(HANG),
                Ok(DriverEvent::PauseLanes { .. })
            ));
            driver.budget.sub(usize::try_from(BUDGET).unwrap());

            // The channel orders the release before the tick of the pass that
            // serves this flush.
            driver.control.send(ThreadControl::FlushNow).unwrap();
            wait_until(HANG, "the thread serves the flush", || {
                shared.flushes.load(Ordering::Relaxed) >= 1
            });
            // That pass heartbeat before it read the flush, so a heartbeat on the
            // moved clock comes from a later pass, after the tick.
            clock.advance(HealthThresholds::default().heartbeat_stale + Duration::from_millis(1));
            wait_until(HANG, "the thread starts another pass", || {
                driver.health.healthy()
            });
            assert!(
                driver.events.try_recv().is_err(),
                "resumed with three of four slots queued"
            );

            receivers[0].try_recv().unwrap();
            assert!(matches!(
                driver.events.recv_timeout(HANG),
                Ok(DriverEvent::ResumeLanes { .. })
            ));
        }));
        driver
            .control
            .send(ThreadControl::Shutdown {
                barrier: DrainBarrier::new(1),
                deadline: clock.now(),
            })
            .unwrap();
        let exit = thread.join().unwrap();
        if let Err(panic) = checked {
            std::panic::resume_unwind(panic);
        }
        assert_eq!(exit, DriverExit::Completed);
    }

    /// A batch that yields `left` payloads.
    struct Yields {
        left: usize,
        ack: crate::checkpoint::AckRef,
    }

    impl<'a> PayloadBatch<'a> for Yields {
        fn next_payload(&mut self) -> Option<crate::record::RawPayload<'a>> {
            self.left = self.left.checked_sub(1)?;
            Some(crate::record::RawPayload::new(b"x", PartitionId(0), 0, 0))
        }

        fn ack(&self) -> &crate::checkpoint::AckRef {
            &self.ack
        }
    }

    /// Counts the payloads of `batch` through a `CountingBatch` for a poll of
    /// `max_records`.
    fn count_through(batch: &mut Yields, max_records: usize) -> u64 {
        let mut counting = CountingBatch::new(batch, max_records);
        while counting.next_payload().is_some() {}
        counting.records
    }

    #[test]
    fn a_batch_at_its_poll_size_is_counted_whole() {
        let mut batch = Yields {
            left: 3,
            ack: crate::checkpoint::AckRef::test_pair().0,
        };
        assert_eq!(count_through(&mut batch, 3), 3);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "the batch yields more than the 3 payloads its poll asked for")]
    fn a_batch_past_its_poll_size_panics_in_a_debug_build() {
        let mut batch = Yields {
            left: 4,
            ack: crate::checkpoint::AckRef::test_pair().0,
        };
        count_through(&mut batch, 3);
    }

    /// A lane whose first `batches` polls each return one payload.
    struct BatchLane {
        batches: usize,
        ack: crate::checkpoint::AckRef,
    }

    struct OnePayload<'a> {
        ack: &'a crate::checkpoint::AckRef,
        taken: bool,
    }

    impl<'a> PayloadBatch<'a> for OnePayload<'a> {
        fn next_payload(&mut self) -> Option<crate::record::RawPayload<'a>> {
            if std::mem::replace(&mut self.taken, true) {
                return None;
            }
            Some(crate::record::RawPayload::new(b"x", PartitionId(0), 0, 0))
        }

        fn ack(&self) -> &crate::checkpoint::AckRef {
            self.ack
        }
    }

    impl SourceLane for BatchLane {
        type Batch<'a> = OnePayload<'a>;

        fn id(&self) -> LaneId {
            LaneId(0)
        }

        fn partition(&self) -> PartitionId {
            PartitionId(0)
        }

        fn poll(
            &mut self,
            _max_records: usize,
            _timeout: Duration,
        ) -> Result<Option<OnePayload<'_>>, crate::error::SourceError> {
            if self.batches == 0 {
                return Ok(None);
            }
            self.batches -= 1;
            Ok(Some(OnePayload {
                ack: &self.ack,
                taken: false,
            }))
        }
    }

    /// What a [`with_driver`] check drives and reads.
    struct Driving<'a> {
        driver: &'a Detached<BatchLane>,
        clock: &'a TestClock,
        shared: &'a ChainShared,
    }

    impl Driving<'_> {
        fn flush_calls(&self) -> usize {
            self.shared.flushes.load(Ordering::Relaxed)
        }

        fn wait_for_flushes(&self, n: usize) {
            wait_until(HANG, "the thread flushes", || self.flush_calls() >= n);
        }

        /// Return once a pass has started after this call. A heartbeat on the
        /// moved clock comes from such a pass.
        fn wait_for_a_later_pass(&self) {
            self.clock
                .advance(HealthThresholds::default().heartbeat_stale + Duration::from_millis(1));
            wait_until(HANG, "the thread starts another pass", || {
                self.driver.health.healthy()
            });
        }

        /// Move the clock past the idle-flush lull. The thread reads the start
        /// of its lull when it starts, so the clock moves only after a pass.
        fn start_the_lull(&self) {
            self.wait_for_a_later_pass();
            self.clock.advance(IDLE);
        }

        fn paused(&self) -> bool {
            match self.driver.events.try_recv() {
                Ok(DriverEvent::PauseLanes { .. }) => true,
                Ok(other) => panic!("unexpected event {other:?}"),
                Err(_) => false,
            }
        }
    }

    /// Run driver thread 0 over `mode`, with `lane` batches when set, until
    /// `check` returns, then shut it down.
    /// Run `check` against a driver thread. With `gated`, one shard is counted
    /// as waiting for a write permit before the thread starts, so its first
    /// push reads it; `check` takes it back with `ungate_shard`.
    fn with_driver(
        mode: ChainMode,
        min_pause: Duration,
        idle_flush: Duration,
        lane: Option<usize>,
        gated: bool,
        check: impl FnOnce(&Driving<'_>),
    ) {
        with_blocked_retry(
            Duration::from_millis(1),
            mode,
            min_pause,
            idle_flush,
            lane,
            gated,
            check,
        );
    }

    /// Driver thread 0 before it starts, and what a test drives it with.
    struct Setup<L> {
        ctx: DriverContext<L>,
        driver: Detached<L>,
        clock: Arc<TestClock>,
        shared: Arc<ChainShared>,
        _receivers: Vec<mpsc::Receiver<EncodedChunk>>,
    }

    impl<L> Setup<L> {
        fn new(
            blocked_retry: Duration,
            mode: ChainMode,
            min_pause: Duration,
            idle_flush: Duration,
        ) -> Self {
            let clock = TestClock::frozen();
            let options = RuntimeOptions {
                poll_timeout: Duration::from_millis(1),
                idle_flush,
                blocked_retry,
                ..RuntimeOptions::default()
            };
            let backpressure = BackpressureSection {
                min_pause,
                ..BackpressureSection::default()
            };
            let (queues, receivers) = crate::sink::shard_queues(1, 4);
            let shared = Arc::new(ChainShared::default());
            let chain = FakeChain {
                shared: Arc::clone(&shared),
                log: Arc::new(Mutex::new(SourceLog::default())),
                mode,
                batches_seen: 0,
            };
            let (ctx, driver) = DriverContext::detached(
                &options,
                &backpressure,
                &CheckpointSection::default(),
                Box::new(chain),
                vec![queues],
                &ComponentLabels::new(
                    spate_test::unique_name("test"),
                    spate_test::unique_name("driver"),
                    "driver",
                ),
                clock.clone(),
            );
            Setup {
                ctx,
                driver,
                clock,
                shared,
                _receivers: receivers,
            }
        }
    }

    /// [`with_driver`] with the thread's `blocked_retry`. A failed `check`
    /// is raised without waiting for the thread, which may be asleep for a
    /// long `blocked_retry`, and leaves the thread running.
    fn with_blocked_retry(
        blocked_retry: Duration,
        mode: ChainMode,
        min_pause: Duration,
        idle_flush: Duration,
        lane: Option<usize>,
        gated: bool,
        check: impl FnOnce(&Driving<'_>),
    ) {
        let Setup {
            ctx,
            driver,
            clock,
            shared,
            _receivers,
        } = Setup::<BatchLane>::new(blocked_retry, mode, min_pause, idle_flush);
        let (ack, _acks) = crate::checkpoint::AckRef::test_pair();
        if let Some(batches) = lane {
            driver
                .control
                .send(ThreadControl::AddLane {
                    lane: BatchLane { batches, ack },
                    gate: None,
                })
                .unwrap();
        }
        if gated {
            driver.budget.gate_shard();
        }
        let thread = crate::task::spawn_thread("driver-test", move || run_driver(ctx)).unwrap();
        let checked = std::panic::catch_unwind(AssertUnwindSafe(|| {
            check(&Driving {
                driver: &driver,
                clock: &clock,
                shared: &shared,
            });
        }));
        if let Err(panic) = checked {
            // Detach the thread: a dropped handle would join it.
            let _ = thread.join_by(clock.now(), &*clock);
            std::panic::resume_unwind(panic);
        }
        // The send fails when `check` has shut the thread down itself.
        let _ = driver.control.send(ThreadControl::Shutdown {
            barrier: DrainBarrier::new(1),
            deadline: clock.now(),
        });
        assert_eq!(thread.join().unwrap(), DriverExit::Completed);
    }

    /// A batch held as not ready, for a check that sends control messages.
    struct Hold<'a> {
        driving: &'a Driving<'a>,
        answers: &'a AtomicUsize,
        end: &'a Mutex<Option<HoldEnd>>,
    }

    impl Hold<'_> {
        fn send(&self, msg: ThreadControl<BatchLane>) {
            self.driving.driver.control.send(msg).unwrap();
        }

        /// Return once the thread has read every message sent before this
        /// call, and still holds its batch.
        fn wait_for_a_read(&self) {
            // The thread reads its messages after each answer, so the second
            // answer from here follows a read of all of them.
            let target = self.answers.load(Ordering::Relaxed) + 2;
            wait_until(HANG, "two more not-ready answers", || {
                self.answers.load(Ordering::Relaxed) >= target
            });
        }

        fn release(&self) {
            *self.end.lock().unwrap() = Some(HoldEnd::Take);
        }
    }

    /// Run `check` while a driver thread holds its one lane's batch as not
    /// ready. The thread flushes only when a message asks it to.
    fn with_hold(check: impl FnOnce(&Hold<'_>)) {
        let answers = Arc::new(AtomicUsize::new(0));
        let end = Arc::new(Mutex::new(None));
        let mode = ChainMode::NotReady {
            answers: Arc::clone(&answers),
            end: Arc::clone(&end),
        };
        with_driver(mode, AN_HOUR, AN_HOUR, Some(1), false, |driving| {
            let hold = Hold {
                driving,
                answers: &answers,
                end: &end,
            };
            hold.wait_for_a_read();
            check(&hold);
            hold.release();
        });
    }

    /// A flush asked for during a not-ready hold runs during the hold, so the
    /// records the thread read earlier do not wait for it to end.
    #[test]
    fn a_hold_serves_a_flush() {
        with_hold(|hold| {
            hold.send(ThreadControl::FlushNow);
            hold.driving.wait_for_flushes(1);
        });
    }

    /// A revocation of lanes the thread does not have flushes nothing.
    #[test]
    fn a_revocation_of_no_lane_here_does_not_flush() {
        with_hold(|hold| {
            hold.send(ThreadControl::StopLanes {
                lanes: vec![LaneId(7)],
                barrier: DrainBarrier::new(1),
                deadline: hold.driving.clock.now(),
            });
            hold.wait_for_a_read();
            assert_eq!(hold.driving.flush_calls(), 0);
        });
    }

    /// A shutdown read during a hold waits for the hold to end, and is then
    /// served. The thread's shutdown flag is unset, as it is when the thread
    /// reads the flag just before the controller sets it.
    #[test]
    fn a_shutdown_read_during_a_hold_is_served_after_it() {
        with_hold(|hold| {
            let barrier = DrainBarrier::new(1);
            hold.send(ThreadControl::Shutdown {
                barrier: barrier.clone(),
                deadline: hold.driving.clock.now(),
            });
            hold.wait_for_a_read();
            assert_eq!(barrier.remaining(), 1);
            hold.release();
            assert!(barrier.wait(HANG), "the thread never served its shutdown");
        });
    }

    /// A message that names the held lane waits for the hold to end, and the
    /// messages sent after it wait behind it.
    #[test]
    fn a_message_for_the_held_lane_keeps_its_place() {
        with_hold(|hold| {
            hold.send(ThreadControl::DropLanes {
                lanes: vec![LaneId(0)],
            });
            hold.send(ThreadControl::FlushNow);
            hold.wait_for_a_read();
            assert_eq!(hold.driving.flush_calls(), 0);
            hold.release();
            hold.driving.wait_for_flushes(1);
        });
    }

    const AN_HOUR: Duration = Duration::from_secs(3600);

    /// The lull after which a thread with no lanes flushes, on the test clock.
    const IDLE: Duration = Duration::from_millis(10);

    #[derive(Clone, Copy)]
    enum Site {
        DriveBatch,
        FlushNow,
        FlushUntil,
        IdleFlush,
    }

    /// Reject one push or flush at `site`, with `min_pause` an hour and a shard
    /// counted as waiting for a permit when `gated`, and report whether the
    /// thread asked for a pause.
    fn one_rejection_pauses(site: Site, gated: bool) -> bool {
        let (mode, idle_flush, lane) = match site {
            Site::DriveBatch => (
                ChainMode::BlockOnce(AtomicBool::new(false)),
                AN_HOUR,
                Some(1),
            ),
            Site::FlushNow => (
                ChainMode::BlockEveryOtherFlush(AtomicBool::new(false)),
                AN_HOUR,
                None,
            ),
            Site::FlushUntil => (
                ChainMode::BlockEveryOtherFlush(AtomicBool::new(false)),
                AN_HOUR,
                Some(0),
            ),
            Site::IdleFlush => (
                ChainMode::BlockEveryOtherFlush(AtomicBool::new(false)),
                IDLE,
                None,
            ),
        };
        let mut paused = false;
        with_driver(mode, AN_HOUR, idle_flush, lane, gated, |d| {
            match site {
                // The push ticks the controller before it retries, so a
                // consumed payload follows that tick.
                Site::DriveBatch => wait_until(HANG, "the batch is taken", || {
                    d.shared.consumed.load(Ordering::Relaxed) == 1
                }),
                // The flush is served before the tick of its pass.
                Site::FlushNow => {
                    d.driver.control.send(ThreadControl::FlushNow).unwrap();
                    d.wait_for_flushes(1);
                    d.wait_for_a_later_pass();
                }
                // A blocked flush, then a completed one, before the tick of
                // the pass that served the stop.
                Site::FlushUntil => {
                    d.driver
                        .control
                        .send(ThreadControl::StopLanes {
                            lanes: vec![LaneId(0)],
                            barrier: DrainBarrier::new(1),
                            deadline: d.clock.now() + AN_HOUR,
                        })
                        .unwrap();
                    d.wait_for_flushes(2);
                    d.wait_for_a_later_pass();
                }
                // The idle flush runs after the tick of its pass, so the tick
                // that reads it is in the pass after.
                Site::IdleFlush => {
                    d.start_the_lull();
                    d.wait_for_flushes(1);
                    d.wait_for_a_later_pass();
                    d.wait_for_a_later_pass();
                }
            }
            paused = d.paused();
            if gated {
                d.driver.budget.ungate_shard();
            }
        });
        paused
    }

    #[test]
    fn a_blocked_push_with_no_shard_gated_does_not_pause() {
        assert!(!one_rejection_pauses(Site::DriveBatch, false));
    }

    #[test]
    fn a_blocked_push_with_a_shard_gated_pauses() {
        assert!(one_rejection_pauses(Site::DriveBatch, true));
    }

    #[test]
    fn a_blocked_flush_now_with_no_shard_gated_does_not_pause() {
        assert!(!one_rejection_pauses(Site::FlushNow, false));
    }

    #[test]
    fn a_blocked_flush_now_with_a_shard_gated_pauses() {
        assert!(one_rejection_pauses(Site::FlushNow, true));
    }

    #[test]
    fn a_blocked_stop_flush_with_no_shard_gated_does_not_pause() {
        assert!(!one_rejection_pauses(Site::FlushUntil, false));
    }

    #[test]
    fn a_blocked_stop_flush_with_a_shard_gated_pauses() {
        assert!(one_rejection_pauses(Site::FlushUntil, true));
    }

    #[test]
    fn a_blocked_idle_flush_with_no_shard_gated_does_not_pause() {
        assert!(!one_rejection_pauses(Site::IdleFlush, false));
    }

    #[test]
    fn a_blocked_idle_flush_with_a_shard_gated_pauses() {
        assert!(one_rejection_pauses(Site::IdleFlush, true));
    }

    /// A push a full queue refused is retried long before `blocked_retry`,
    /// here an hour.
    #[test]
    fn a_capacity_block_retries_before_blocked_retry() {
        with_blocked_retry(
            AN_HOUR,
            ChainMode::BlockOnce(AtomicBool::new(false)),
            AN_HOUR,
            AN_HOUR,
            Some(1),
            false,
            |d| {
                wait_until(HANG, "the refused batch is retried", || {
                    d.shared.consumed.load(Ordering::Relaxed) == 1
                });
            },
        );
    }

    /// A drain flush that a full queue keeps refusing waits no longer than the
    /// time left before the drain's deadline, with `blocked_retry` an hour.
    #[test]
    fn a_blocked_drain_flush_never_waits_past_its_deadline() {
        with_blocked_retry(
            AN_HOUR,
            ChainMode::FlushBlocked,
            AN_HOUR,
            AN_HOUR,
            Some(0),
            false,
            |d| {
                d.driver
                    .control
                    .send(ThreadControl::StopLanes {
                        lanes: vec![LaneId(0)],
                        barrier: DrainBarrier::new(1),
                        deadline: d.clock.now() + Duration::from_millis(1),
                    })
                    .unwrap();
                // Waits doubling from 200 µs would take minutes to reach the
                // twentieth flush; waits clamped to the 1 ms left take 20 ms.
                d.wait_for_flushes(20);
                d.clock.advance(Duration::from_millis(1));
                d.wait_for_a_later_pass();
            },
        );
    }

    /// A drain flush that a full queue refused retries on the capacity
    /// schedule, long before an hour-long `blocked_retry` and deadline.
    #[test]
    fn a_blocked_drain_flush_retries_before_blocked_retry() {
        with_blocked_retry(
            AN_HOUR,
            ChainMode::FlushBlocked,
            AN_HOUR,
            AN_HOUR,
            Some(0),
            false,
            |d| {
                d.driver
                    .control
                    .send(ThreadControl::StopLanes {
                        lanes: vec![LaneId(0)],
                        barrier: DrainBarrier::new(1),
                        deadline: d.clock.now() + AN_HOUR,
                    })
                    .unwrap();
                d.wait_for_flushes(2);
                // Past the deadline, the drain gives up on its next retry.
                d.clock.advance(AN_HOUR);
                d.wait_for_a_later_pass();
            },
        );
    }

    /// A capacity block starts at `CAPACITY_RETRY_FIRST` and doubles to
    /// `blocked_retry`; a not-ready block waits `blocked_retry` and leaves the
    /// capacity schedule where it was.
    #[test]
    fn retry_wait_backs_off_a_capacity_block_to_blocked_retry() {
        let us = Duration::from_micros;
        let mut capacity = None;
        let mut waits = Vec::new();
        for reason in [
            BlockReason::Capacity,
            BlockReason::Capacity,
            BlockReason::NotReady,
            BlockReason::Capacity,
            BlockReason::Capacity,
            BlockReason::Capacity,
            BlockReason::Capacity,
        ] {
            waits.push(retry_wait(reason, &mut capacity, us(2_000)));
        }
        assert_eq!(
            waits,
            [
                us(200),
                us(400),
                us(2_000),
                us(800),
                us(1_600),
                us(2_000),
                us(2_000)
            ]
        );

        let mut capacity = None;
        let waits: Vec<_> = (0..4)
            .map(|_| retry_wait(BlockReason::Capacity, &mut capacity, us(1_000)))
            .collect();
        assert_eq!(waits, [us(200), us(400), us(800), us(1_000)]);
    }

    /// A pause a rejection raised while a shard waited for a permit ends once
    /// the shard gets one, with `min_pause` an hour.
    #[test]
    fn a_gated_pause_resumes_once_the_shard_gets_a_permit() {
        with_driver(
            ChainMode::BlockOnce(AtomicBool::new(false)),
            AN_HOUR,
            AN_HOUR,
            Some(1),
            true,
            |d| {
                wait_until(HANG, "the batch is taken", || {
                    d.shared.consumed.load(Ordering::Relaxed) == 1
                });
                assert!(d.paused());
                d.driver.budget.ungate_shard();
                wait_until(HANG, "the thread resumes", || {
                    match d.driver.events.try_recv() {
                        Ok(DriverEvent::ResumeLanes { .. }) => true,
                        Ok(other) => panic!("unexpected event {other:?}"),
                        Err(_) => false,
                    }
                });
            },
        );
    }

    const MIN_PAUSE: Duration = Duration::from_millis(5);

    /// Batches that are each rejected once and then taken, for longer than
    /// `min_pause`, never pause: each completed push ends the run.
    #[test]
    fn completed_pushes_between_rejections_do_not_pause() {
        with_driver(
            ChainMode::BlockEveryOtherPush(AtomicBool::new(false)),
            MIN_PAUSE,
            AN_HOUR,
            Some(usize::MAX),
            false,
            |d| {
                let consumed = || d.shared.consumed.load(Ordering::Relaxed);
                for _ in 0..4 {
                    d.clock.advance(MIN_PAUSE);
                    // The second batch from here is rejected on the moved
                    // clock, and taken after the tick that reads the rejection.
                    let taken = consumed();
                    wait_until(HANG, "a batch after the clock moves", || {
                        consumed() >= taken + 2
                    });
                }
                assert!(!d.paused());
            },
        );
    }

    /// A flush at `site` is rejected and then completes, and a `FlushNow` is
    /// rejected more than `min_pause` after the first rejection. The completed
    /// flush ended the first run, so the thread does not pause.
    fn a_completed_flush_ends_the_run(site: Site) {
        let idle_flush = if matches!(site, Site::IdleFlush) {
            IDLE
        } else {
            AN_HOUR
        };
        let lane = matches!(site, Site::FlushUntil).then_some(0);
        with_driver(
            ChainMode::BlockEveryOtherFlush(AtomicBool::new(false)),
            MIN_PAUSE,
            idle_flush,
            lane,
            false,
            |d| {
                match site {
                    Site::FlushNow => {
                        d.driver.control.send(ThreadControl::FlushNow).unwrap();
                        d.wait_for_flushes(1);
                        d.driver.control.send(ThreadControl::FlushNow).unwrap();
                    }
                    Site::FlushUntil => {
                        d.driver
                            .control
                            .send(ThreadControl::StopLanes {
                                lanes: vec![LaneId(0)],
                                barrier: DrainBarrier::new(1),
                                deadline: d.clock.now() + AN_HOUR,
                            })
                            .unwrap();
                    }
                    // The next pass's idle flush completes.
                    Site::IdleFlush => d.start_the_lull(),
                    Site::DriveBatch => unreachable!("pushes have their own test"),
                }
                d.wait_for_flushes(2);
                d.clock.advance(MIN_PAUSE * 2);
                d.driver.control.send(ThreadControl::FlushNow).unwrap();
                d.wait_for_flushes(3);
                d.wait_for_a_later_pass();
                assert!(!d.paused());
            },
        );
    }

    #[test]
    fn a_completed_flush_now_ends_the_run() {
        a_completed_flush_ends_the_run(Site::FlushNow);
    }

    #[test]
    fn a_completed_stop_flush_ends_the_run() {
        a_completed_flush_ends_the_run(Site::FlushUntil);
    }

    #[test]
    fn a_completed_idle_flush_ends_the_run() {
        a_completed_flush_ends_the_run(Site::IdleFlush);
    }

    /// A push that stays blocked with no shard gated pauses once its rejections
    /// span `min_pause`.
    #[test]
    fn a_push_that_stays_blocked_pauses() {
        let open = Arc::new(AtomicBool::new(false));
        with_driver(
            ChainMode::BlockUntil(Arc::clone(&open)),
            AN_HOUR,
            AN_HOUR,
            Some(1),
            false,
            |d| {
                // The first step can land before the first rejection.
                wait_until(HANG, "the thread pauses", || {
                    d.clock.advance(AN_HOUR);
                    d.paused()
                });
                // Let the batch through so the thread can serve the shutdown.
                open.store(true, Ordering::Relaxed);
            },
        );
    }

    /// The reading is true only when every queue of every sink is at or below
    /// the ratio, and true with no sink installed.
    #[test]
    fn queues_below_low_needs_every_sinks_queues_below_the_ratio() {
        let (first, _first_rx) = crate::sink::shard_queues(1, 2);
        let (second, _second_rx) = crate::sink::shard_queues(1, 2);
        let both = [first.clone(), second.clone()];
        assert!(queues_below_low(&[], 0.5), "no sink installed");
        assert!(queues_below_low(&both, 0.5), "both empty");
        second.try_send(0, crate::sink::test_chunk()).unwrap();
        assert!(queues_below_low(&both, 0.5), "the second is at the ratio");
        second.try_send(0, crate::sink::test_chunk()).unwrap();
        assert!(!queues_below_low(&both, 0.5), "the second is full");
    }

    /// Queued messages lose the polled partition when a stop among them leaves
    /// the thread no lane on it. Lane 0 on partition 0 is polled.
    #[test]
    fn queued_messages_are_replayed_in_order_to_find_a_lost_partition() {
        let add = |id, partition| ThreadControl::AddLane {
            lane: PartitionLane(LaneId(id), PartitionId(partition)),
            gate: None,
        };
        let stop = |ids: &[u32]| ThreadControl::StopLanes {
            lanes: ids.iter().map(|&id| LaneId(id)).collect(),
            barrier: DrainBarrier::new(1),
            deadline: TestClock::frozen().now(),
        };
        let retire = |id| ThreadControl::DropLanes {
            lanes: vec![LaneId(id)],
        };
        let cases = [
            ("a stop of the polled lane", vec![stop(&[0])], true),
            ("a stop of another partition", vec![stop(&[9])], false),
            (
                "a lane added before the stop",
                vec![add(1, 0), stop(&[0])],
                false,
            ),
            (
                "a lane added on another partition",
                vec![add(1, 1), stop(&[0])],
                true,
            ),
            (
                "an added lane stopped too",
                vec![add(1, 0), stop(&[0]), stop(&[1])],
                true,
            ),
            (
                "an added lane retired",
                vec![add(1, 0), retire(1), stop(&[0])],
                true,
            ),
            (
                "the partition assigned again after the stop",
                vec![stop(&[0]), add(1, 0)],
                true,
            ),
            ("no stop", vec![add(1, 0), ThreadControl::FlushNow], false),
        ];
        for (name, queued, lost) in cases {
            let mut held = lanes(&[0, 9]);
            let _polled = held.take_next();
            assert_eq!(
                held.loses_polled_partition(&VecDeque::from(queued)),
                lost,
                "{name}"
            );
        }
    }

    fn gate() -> GateState {
        GateState {
            epoch: 4,
            advanced: AdvanceCounter::new(),
            issued: 0,
            gated: false,
            closed_at: None,
            paused: false,
        }
    }

    /// A partition is paused once it has stayed at the ceiling for the whole
    /// wait, and not a millisecond sooner. The pause is requested once.
    #[test]
    fn a_gate_asks_for_a_pause_once_it_has_stayed_closed_for_the_wait() {
        const WAIT: Duration = Duration::from_millis(500);
        let clock = TestClock::frozen();
        let mut gate = gate();
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        clock.advance(WAIT - Duration::from_millis(1));
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        clock.advance(Duration::from_millis(1));
        assert_eq!(
            gate.source_request(true, &*clock, WAIT),
            Some(Transition::Pause)
        );
        clock.advance(WAIT);
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
    }

    /// With no wait configured the pass that finds the partition at the
    /// ceiling asks for the pause.
    #[test]
    fn a_gate_with_no_wait_asks_for_a_pause_on_the_closing_pass() {
        let clock = TestClock::frozen();
        assert_eq!(
            gate().source_request(true, &*clock, Duration::ZERO),
            Some(Transition::Pause)
        );
    }

    /// A paused gate asks for one resume when it reopens, and one that
    /// reopened before its pause asks for nothing.
    #[test]
    fn a_gate_asks_for_a_resume_only_after_its_pause() {
        let clock = TestClock::frozen();
        let mut gate = gate();
        assert_eq!(
            gate.source_request(true, &*clock, Duration::ZERO),
            Some(Transition::Pause)
        );
        assert_eq!(
            gate.source_request(false, &*clock, Duration::ZERO),
            Some(Transition::Resume)
        );
        assert_eq!(gate.source_request(false, &*clock, Duration::ZERO), None);

        const WAIT: Duration = Duration::from_millis(500);
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        assert_eq!(gate.source_request(false, &*clock, WAIT), None);
    }

    /// Each stay at the ceiling is timed from its own start: time spent at
    /// the ceiling before a reopening does not count toward the next pause.
    #[test]
    fn a_reopened_gate_times_its_next_closure_from_the_start() {
        const WAIT: Duration = Duration::from_millis(500);
        let clock = TestClock::frozen();
        let mut gate = gate();
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        clock.advance(WAIT - Duration::from_millis(1));
        assert_eq!(gate.source_request(false, &*clock, WAIT), None);
        clock.advance(Duration::from_millis(1));
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        clock.advance(WAIT - Duration::from_millis(1));
        assert_eq!(gate.source_request(true, &*clock, WAIT), None);
        clock.advance(Duration::from_millis(1));
        assert_eq!(
            gate.source_request(true, &*clock, WAIT),
            Some(Transition::Pause)
        );
    }

    struct PartitionLane(LaneId, PartitionId);

    impl SourceLane for PartitionLane {
        type Batch<'a> = crate::source::NoBatch;
        fn id(&self) -> LaneId {
            self.0
        }
        fn partition(&self) -> PartitionId {
            self.1
        }
        fn poll(
            &mut self,
            _max_records: usize,
            _timeout: Duration,
        ) -> Result<Option<crate::source::NoBatch>, crate::error::SourceError> {
            Ok(None)
        }
    }

    /// A ceiling request names the thread's lanes on that partition and no
    /// other lane, with the gate's epoch.
    #[test]
    fn a_ceiling_request_names_only_the_partitions_lanes() {
        let lanes = VecDeque::from([
            Box::new(PartitionLane(LaneId(0), PartitionId(7))),
            Box::new(PartitionLane(LaneId(1), PartitionId(8))),
            Box::new(PartitionLane(LaneId(2), PartitionId(7))),
        ]);
        let (tx, rx) = crossbeam_channel::unbounded();
        request_for_partition(Transition::Pause, 4, PartitionId(7), &lanes, &tx);
        request_for_partition(Transition::Resume, 4, PartitionId(7), &lanes, &tx);
        let cause = PauseCause::Ceiling { epoch: 4 };
        let named = vec![LaneId(0), LaneId(2)];
        assert!(matches!(
            rx.try_recv(),
            Ok(DriverEvent::PauseLanes { lanes, cause: c }) if lanes == named && c == cause
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(DriverEvent::ResumeLanes { lanes, cause: c }) if lanes == named && c == cause
        ));
        assert!(rx.try_recv().is_err());
    }

    /// Each setting reaches the driver field the runtime reads it from. Every
    /// value differs, so a field read from the wrong setting fails.
    #[test]
    fn driver_params_take_each_setting_from_its_own_field() {
        let options = RuntimeOptions {
            max_records: 11,
            poll_timeout: Duration::from_millis(3),
            idle_flush: Duration::from_millis(5),
            blocked_retry: Duration::from_millis(7),
            ..RuntimeOptions::default()
        };
        let backpressure = BackpressureSection {
            max_inflight_bytes: ByteSize::b(1_000),
            high_ratio: 0.9,
            low_ratio: 0.3,
            min_pause: Duration::from_millis(13),
        };
        let checkpoint = CheckpointSection {
            max_pending_batches: 17,
            ..CheckpointSection::default()
        };

        let params = DriverParams::new(2, &options, &backpressure, &checkpoint);
        assert_eq!(params.thread, 2);
        assert_eq!(params.max_records, 11);
        assert_eq!(params.poll_timeout, Duration::from_millis(3));
        assert_eq!(params.idle_flush, Duration::from_millis(5));
        assert_eq!(params.blocked_retry, Duration::from_millis(7));
        assert!((params.queue_low_ratio - 0.3).abs() < f64::EPSILON);
        assert_eq!(params.max_pending_batches, 17);
        assert_eq!(params.ceiling_pause_after, Duration::from_millis(13));

        assert_eq!(
            backpressure_params(&backpressure),
            BackpressureParams {
                high_bytes: 900,
                low_bytes: 300,
                min_pause: Duration::from_millis(13),
            }
        );
    }

    /// Where a [`PanickingLane`] panics.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PanicIn {
        Poll,
        Drop,
        Id,
    }

    /// Lane `id`, on the partition of the same number. It has one batch while
    /// it holds `ack`.
    struct PanickingLane {
        id: u32,
        panics: Option<PanicIn>,
        ack: Option<crate::checkpoint::AckRef>,
    }

    impl PanickingLane {
        fn new(id: u32, panics: Option<PanicIn>) -> Self {
            PanickingLane {
                id,
                panics,
                ack: None,
            }
        }
    }

    impl Drop for PanickingLane {
        fn drop(&mut self) {
            assert!(
                self.panics != Some(PanicIn::Drop) || std::thread::panicking(),
                "scripted panic in a lane's drop"
            );
        }
    }

    impl SourceLane for PanickingLane {
        type Batch<'a> = OnePayload<'a>;

        fn id(&self) -> LaneId {
            assert!(
                self.panics != Some(PanicIn::Id),
                "scripted panic in a lane's id"
            );
            LaneId(self.id)
        }

        fn partition(&self) -> PartitionId {
            PartitionId(self.id)
        }

        fn poll(
            &mut self,
            _max_records: usize,
            _timeout: Duration,
        ) -> Result<Option<OnePayload<'_>>, crate::error::SourceError> {
            assert!(
                self.panics != Some(PanicIn::Poll),
                "scripted panic in a lane's poll"
            );
            Ok(self
                .ack
                .as_ref()
                .map(|ack| OnePayload { ack, taken: false }))
        }
    }

    /// A driver thread over `lanes`, for a check of what it does once one of
    /// them panics.
    struct Panicking {
        driver: Detached<PanickingLane>,
        clock: Arc<TestClock>,
        thread: crate::task::ThreadHandle<DriverExit>,
        logs: LogCapture,
        _receivers: Vec<mpsc::Receiver<EncodedChunk>>,
    }

    impl Panicking {
        fn start(mode: ChainMode, min_pause: Duration, lanes: Vec<PanickingLane>) -> Panicking {
            let Setup {
                ctx,
                driver,
                clock,
                _receivers,
                ..
            } = Setup::new(Duration::from_millis(1), mode, min_pause, AN_HOUR);
            for lane in lanes {
                let add = ThreadControl::AddLane { lane, gate: None };
                driver.control.send(add).unwrap();
            }
            let logs = LogCapture::new();
            let thread = logs.during(tracing::Level::ERROR, || {
                crate::task::spawn_thread("driver-panic", move || run_driver(ctx)).unwrap()
            });
            Panicking {
                driver,
                clock,
                thread,
                logs,
                _receivers,
            }
        }

        fn send(&self, msg: ThreadControl<PanickingLane>) {
            self.driver.control.send(msg).unwrap();
        }

        /// Wait for the thread to record a failure, and return its reason.
        fn reported(&self) -> String {
            wait_until(HANG, "the thread to record its panic", || {
                self.driver.failure.is_set()
            });
            self.driver.failure.get().expect("a failure").reason
        }

        fn shut_down(&self) -> DrainBarrier {
            let barrier = DrainBarrier::new(1);
            self.send(ThreadControl::Shutdown {
                barrier: barrier.clone(),
                deadline: self.clock.now(),
            });
            barrier
        }
    }

    /// A thread that has failed answers its barriers although the lane a
    /// message makes it drop panics.
    #[test]
    fn a_failed_thread_outlives_a_panic_in_a_lane_drop() {
        for message in ["assignment", "revocation", "retirement", "shutdown"] {
            let lanes = vec![
                PanickingLane::new(0, Some(PanicIn::Poll)),
                PanickingLane::new(1, Some(PanicIn::Drop)),
            ];
            let run = Panicking::start(ChainMode::Ok, AN_HOUR, lanes);
            assert_eq!(
                run.reported(),
                "pipeline thread panicked: scripted panic in a lane's poll"
            );
            match message {
                "assignment" => run.send(ThreadControl::AddLane {
                    lane: PanickingLane::new(2, Some(PanicIn::Drop)),
                    gate: None,
                }),
                "revocation" => {
                    let barrier = DrainBarrier::new(1);
                    run.send(ThreadControl::StopLanes {
                        lanes: vec![LaneId(1)],
                        barrier: barrier.clone(),
                        deadline: run.clock.now(),
                    });
                    assert!(barrier.wait(HANG), "the revocation is not answered");
                }
                "retirement" => run.send(ThreadControl::DropLanes {
                    lanes: vec![LaneId(1)],
                }),
                _ => {}
            }
            assert!(run.shut_down().wait(HANG), "{message}: no arrival");
            assert_eq!(run.thread.join().unwrap(), DriverExit::Failed, "{message}");
        }
    }

    /// A thread that panics while it serves its `Shutdown` has reported the
    /// panic by the time it arrives, because the controller reads no event
    /// sent later.
    #[test]
    fn a_panic_in_a_shutdown_is_reported_before_the_arrival() {
        let Setup {
            ctx,
            driver,
            clock,
            _receivers,
            ..
        } = Setup::new(Duration::from_millis(1), ChainMode::Ok, AN_HOUR, AN_HOUR);
        let barrier = DrainBarrier::new(1);
        for msg in [
            ThreadControl::AddLane {
                lane: PanickingLane::new(0, Some(PanicIn::Drop)),
                gate: None,
            },
            ThreadControl::Shutdown {
                barrier: barrier.clone(),
                deadline: clock.now(),
            },
        ] {
            driver.control.send(msg).unwrap();
        }
        // The failure's line is written on the thread, so the arrivals still
        // owed then show which came first.
        let owed: Arc<Mutex<Vec<usize>>> = Arc::default();
        let (seen, watched) = (Arc::clone(&owed), barrier.clone());
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::ERROR)
            .with_writer(move || {
                seen.lock().unwrap().push(watched.remaining());
                std::io::sink()
            })
            .finish();
        let thread = tracing::subscriber::with_default(subscriber, || {
            crate::task::spawn_thread("driver-panic", move || run_driver(ctx)).unwrap()
        });
        assert!(barrier.wait(HANG), "no arrival");
        assert_eq!(thread.join().unwrap(), DriverExit::Failed);
        assert_eq!(*owed.lock().unwrap(), [1], "arrived before the report");
        assert!(driver.failure.is_set());
    }

    /// A chain that panics in a flush served during a hold is reported once.
    #[test]
    fn a_panic_in_a_flush_during_a_hold_is_reported_once() {
        let answers = Arc::new(AtomicUsize::new(0));
        let mode = ChainMode::NotReady {
            answers: Arc::clone(&answers),
            end: Arc::new(Mutex::new(Some(HoldEnd::PanicOnFlush))),
        };
        let (ack, _acks) = crate::checkpoint::AckRef::test_pair();
        let mut held = PanickingLane::new(0, None);
        held.ack = Some(ack);
        let run = Panicking::start(mode, AN_HOUR, vec![held]);
        wait_until(HANG, "the hold", || answers.load(Ordering::Relaxed) > 0);
        run.send(ThreadControl::FlushNow);
        assert_eq!(
            run.reported(),
            "operator chain panicked: the chain panicked in a flush"
        );
        assert!(run.shut_down().wait(HANG), "no arrival");
        assert_eq!(run.thread.join().unwrap(), DriverExit::Failed);
        let lines = run.logs.lines();
        let reports = lines.iter().filter(|l| l.contains("run failed")).count();
        assert_eq!(reports, 1, "{lines:?}");
    }

    /// A push on a chain that panicked fails with the panic's error, so its
    /// batch is not taken as pushed.
    #[test]
    fn a_push_on_a_chain_that_panicked_is_fatal() {
        let chain = FakeChain {
            shared: Arc::new(ChainShared::default()),
            log: Arc::new(Mutex::new(SourceLog::default())),
            mode: ChainMode::PanicOnFlush,
            batches_seen: 0,
        };
        let mut chain = GuardedChain::new(Box::new(chain), 0);
        assert!(matches!(chain.flush(), PushOutcome::Fatal(_)));
        let (ack, _acks) = crate::checkpoint::AckRef::test_pair();
        let mut batch = OnePayload {
            ack: &ack,
            taken: false,
        };
        let PushOutcome::Fatal(error) = chain.push_batch(&mut batch, 0) else {
            panic!("a dropped chain takes no batch");
        };
        assert_eq!(
            error.reason,
            "operator chain panicked: the chain panicked in a flush"
        );
    }

    /// A thread whose `Shutdown` flush panics ends as failed.
    #[test]
    fn a_panic_in_a_shutdown_flush_ends_the_thread_as_failed() {
        let run = Panicking::start(ChainMode::PanicOnFlush, AN_HOUR, vec![]);
        assert!(run.shut_down().wait(HANG), "no arrival");
        assert_eq!(run.thread.join().unwrap(), DriverExit::Failed);
    }

    /// A panic outside the chain while a batch is blocked on capacity fails
    /// that batch, even though another handle to it outlives the panic. The
    /// thread reads its lanes' IDs to ask for a pause.
    #[test]
    fn a_panic_beside_a_blocked_batch_fails_it() {
        let (ack, acks) = crate::checkpoint::AckRef::test_pair();
        let mut blocked = PanickingLane::new(0, None);
        blocked.ack = Some(ack.clone());
        let other = PanickingLane::new(1, Some(PanicIn::Id));
        let min_pause = Duration::from_secs(1);
        let run = Panicking::start(ChainMode::BlockForever, min_pause, vec![blocked, other]);
        wait_until(HANG, "the thread to report its panic", || {
            run.clock.advance(min_pause);
            run.driver.failure.is_set()
        });
        assert_eq!(
            run.reported(),
            "pipeline thread panicked: scripted panic in a lane's id"
        );
        drop(ack);
        let resolved = acks.recv_timeout(HANG).expect("the batch resolves");
        assert_eq!(resolved.status, crate::checkpoint::AckStatus::Failed);
        assert!(run.shut_down().wait(HANG), "no arrival");
    }
}
