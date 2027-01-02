//! [`KafkaFeed`]: the work feed over a work topic, a retry topic, a
//! dead-letter topic and a compacted attempt topic.
//!
//! The feed runs five threads. The consumer thread reads the work and
//! retry topics as a member of the feed's group and translates its
//! statistics. The follower thread reads
//! the attempt topic into memory. The gate thread records each delivered
//! unit's attempt before the unit reaches the reader. The refetch thread
//! reads back the units the gate parked. The depth thread
//! answers a bounded job's end check and the runtime's dead-letter reads,
//! asks the cluster again about a topic one broker did not know, and checks
//! that the group gave every partition an owner.
//! One producer writes publishes, attempt records and their tombstones, the
//! gate's fences, retries and dead letters. The [`Feed`] methods lock the
//! shared state, change it, and hand any write to the producer, so none of
//! them waits on I/O (INV-2).
//!
//! The group member, the follower, the refetch reader and the producer each
//! check their statistics snapshots for a partition librdkafka left on a
//! broker that does not lead it, and stop the feed on one, as the `leader`
//! module describes. The feed also stops when its group keeps leaving
//! partitions without an owner, as the `coverage` module describes.
//!
//! # Offsets
//!
//! A unit is a message: its key, or its position
//! `<topic>/<partition>/<offset>` when it has no key, is the unit's id, and
//! its value the unit's body. The feed's offset tracker holds every delivered
//! offset until it finishes, and each partition commits up to its first
//! unfinished offset, past any offsets that hold no record or that retention
//! deleted below its log start.
//! An acknowledged unit's offset finishes once the tombstone of its attempt
//! record is confirmed by its delivery report. A failed unit's offset
//! finishes once its write to the retry topic is confirmed, or, for a write
//! to the dead-letter topic, once the tombstone sent after that write is
//! confirmed. A write that fails transiently is sent again after a backoff,
//! and its offset stays unfinished meanwhile, so a stuck write holds back
//! only its own partition. The feed stops when writes keep failing because
//! the producer was left on a broker that does not lead the partition.
//!
//! # Counting
//!
//! A unit's attempts are recorded on the attempt topic under the publish
//! identity of its message, as the `attempt` module describes. Before a
//! unit is read, the gate waits until the follower has read the unit's
//! attempt partition up to its high watermark, then writes the recorded
//! count plus one. The unit reaches the reader with that count once the
//! write is confirmed, so every read counts, including one whose worker
//! dies. Two copies of one publish at the gate at the same time can read the
//! same count, so they count once between them. A unit whose recorded
//! attempts have reached the attempt cap goes to the dead-letter topic
//! without being read. A unit failed on a delivery at or past the cap goes
//! to the dead-letter topic, and below it to the retry topic.

mod attempt;
pub(crate) mod config;
mod consumer;
mod coverage;
mod depth;
mod events;
mod gate;
mod inflight;
mod leader;
mod park;
mod producer;
mod publisher;
mod refetch;
#[cfg(feature = "testing")]
pub mod seams;
mod startup;
#[cfg(test)]
mod tests;
mod write;

pub(crate) use config::{FeedRole, KafkaFeedConfig, Trusted};
pub use publisher::KafkaFeedPublisher;

use crate::KafkaStoreConfig;
use crate::client::COMPONENT_TYPE;
use crate::context::SourceHooks;
use crate::metrics::{KafkaConsumerStatsMetrics, StatsGrowth, StatsTranslator};
use crate::sink::metrics::KafkaProducerStatsMetrics;
use attempt::{Follower, Ledger, PublishId, SharedLedger};
use config::COMPONENT;
use consumer::Driver;
use coverage::Coverage;
use events::KafkaFeedMetrics;
use inflight::{Tp, Tracker};
use park::{PARKED_CAPACITY, Parked};
use producer::FeedProducerHooks;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::statistics::Statistics;
use spate_core::clock::SyncClock;
use spate_core::error::ConnectError;
use spate_core::feed::{
    Confirmation, Confirmer, Delivery, DepthOf, DepthReading, DepthReporter, Feed, FeedError,
    FeedErrorKind, FeedMetricsCtx, FeedWaker, ReaderSignal, Receipt, Unit, confirmation,
    depth_reading,
};
use spate_core::hash::FastMap;
use spate_core::task::{ThreadHandle, spawn_thread};
use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use write::{
    Destination, Failure, Finish, Move, Outgoing, Producer, Slot, Tombstone, Write, WriteClass,
};

/// Units the feed holds for the reader, those waiting at the gate and those
/// with their attempt write in flight included, before the consumer pauses
/// its partitions. It resumes them once the count is down to half. Parked
/// units are not counted, and an attempt write queued to send again counts
/// in `resending`, up to this bound, in place of `admitting`.
const READY_CAPACITY: usize = 128;

/// The topics the feed reads and writes.
#[derive(Debug)]
pub(crate) struct Topics {
    pub(crate) work: Arc<str>,
    pub(crate) retry: Arc<str>,
    pub(crate) dead_letter: Arc<str>,
    pub(crate) attempt: Arc<str>,
}

impl Topics {
    fn new(config: &KafkaFeedConfig) -> Topics {
        Topics {
            work: Arc::from(config.topic.as_str()),
            retry: Arc::from(config.retry_topic.as_str()),
            dead_letter: Arc::from(config.dead_letter_topic.as_str()),
            attempt: Arc::from(config.attempt_topic.as_str()),
        }
    }

    /// `name` as one of the feed's topics, sharing its allocation.
    pub(crate) fn of(&self, name: &str) -> Arc<str> {
        [&self.work, &self.retry, &self.dead_letter]
            .into_iter()
            .find(|t| &***t == name)
            .map_or_else(|| Arc::from(name), Arc::clone)
    }
}

/// A delivery waiting at the gate for its attempt to be recorded.
#[derive(Debug)]
pub(crate) struct Gating {
    pub(crate) receipt: Receipt,
    pub(crate) unit: Unit,
    pub(crate) identity: PublishId,
}

/// A delivery buffered for the reader, or handed to it and not yet
/// settled.
#[derive(Debug)]
pub(crate) struct Ready {
    pub(crate) receipt: Receipt,
    pub(crate) unit: Unit,
    /// The attempt recorded for this read.
    pub(crate) deliveries: u32,
    pub(crate) identity: PublishId,
    /// The attempt-topic partition of `identity`.
    pub(crate) attempt_partition: i32,
}

#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) tracker: Tracker,
    /// Deliveries the gate has not taken yet, oldest first.
    pub(crate) gating: VecDeque<Gating>,
    /// Deliveries the gate took whose attempt write has not settled, less
    /// those counted in `resending`.
    pub(crate) admitting: usize,
    /// Attempt writes queued to send again after a retryable failure, which
    /// count here in place of `admitting`, up to [`READY_CAPACITY`].
    pub(crate) resending: usize,
    /// Units held for an attempt partition the gate could not read, parked
    /// without their bodies once the reader's buffer filled.
    pub(crate) parked: Parked,
    /// Whether the reader's buffer is full, as [`State::buffer_full`] last
    /// found it.
    full: bool,
    /// Each refetch job the refetch thread took: its units, and the units
    /// held for the reader when it took it.
    #[cfg(test)]
    pub(crate) refetch_jobs: Vec<(usize, usize)>,
    /// Deliveries not yet handed to the reader, oldest first.
    pub(crate) ready: VecDeque<Ready>,
    /// Deliveries handed to the reader, by receipt.
    pub(crate) handed: FastMap<Receipt, Ready>,
    /// The reader's waker, the Fatal latch and a transient consumer failure
    /// the next `receive` returns.
    pub(crate) signal: ReaderSignal,
    /// Writes to send again, each with the instant it is due.
    pub(crate) resends: Vec<(Instant, Write)>,
    /// Set by `stop_receiving` or `close`: the consumer keeps every owned
    /// partition paused and the gate admits nothing.
    pub(crate) stopping: bool,
    /// The runtime's close, for the consumer thread to settle once it has
    /// left the group, or has handed its leave to a thread of its own.
    pub(crate) close: Option<Closing>,
    /// The log start of each partition of the work and retry topics, as the
    /// depth thread last read it, for the consumer thread to commit past.
    pub(crate) log_starts: FastMap<Tp, i64>,
    /// Whether the group gave every partition an owner, as the depth thread
    /// last found, and the repair it asks the consumer thread for.
    pub(crate) coverage: Coverage,
    /// When a reader was first told that the work, retry or attempt topic is
    /// unknown, until the depth thread has asked the cluster again.
    pub(crate) missing: Option<Instant>,
    /// How many step waits on `gate_wake` the gate has begun, counted under
    /// this lock just before each.
    #[cfg(test)]
    pub(crate) step_waits: usize,
    /// How long the gate's last step wait was set to run, written with
    /// [`step_waits`](Self::step_waits).
    #[cfg(test)]
    pub(crate) step_left: Option<Duration>,
}

/// Whether `error` is a broker's answer that it does not know a topic. A broker
/// that has not caught up gives it for a topic that exists, as it does for one
/// that was deleted.
pub(crate) fn unknown_topic(error: &KafkaError) -> bool {
    !matches!(error, KafkaError::MessageConsumptionFatal(_))
        && error.rdkafka_error_code() == Some(RDKafkaErrorCode::UnknownTopicOrPartition)
}

/// A close the consumer thread has not settled yet.
#[derive(Debug)]
pub(crate) struct Closing {
    pub(crate) confirmer: Confirmer,
    /// What the runtime gave the close.
    pub(crate) within: Duration,
    /// When the close began, on the feed's clock.
    pub(crate) since: Instant,
}

impl Closing {
    /// When `within` ends on the feed's clock, or `None` past the clock's
    /// range.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.since.checked_add(self.within)
    }
}

impl State {
    /// Forget the deliveries `receipts` name, at the gate, parked, buffered
    /// or handed out.
    pub(crate) fn forget(&mut self, receipts: &[Receipt]) {
        if receipts.is_empty() {
            return;
        }
        self.gating.retain(|g| !receipts.contains(&g.receipt));
        if !self.parked.is_empty() {
            self.parked.retain(|_, r| !receipts.contains(&r));
        }
        self.ready.retain(|r| !receipts.contains(&r.receipt));
        for receipt in receipts {
            self.handed.remove(receipt);
        }
    }

    /// Drop the deliveries at the gate, the parked ones and the buffered
    /// ones of partitions the tracker no longer owns, and their receipts with
    /// them.
    pub(crate) fn drop_unowned(&mut self) {
        let State {
            tracker,
            gating,
            parked,
            ready,
            ..
        } = self;
        // `held` also drops the stale receipt from the tracker, which no
        // reader will ever touch.
        gating.retain(|g| tracker.held(g.receipt).is_some());
        parked.retain(|_, r| tracker.held(r).is_some());
        ready.retain(|r| tracker.held(r.receipt).is_some());
    }

    /// Whether the reader's buffer is full: from the moment the units held
    /// for it reach [`READY_CAPACITY`] until they are down to half of it,
    /// the span over which the consumer keeps its partitions paused.
    pub(crate) fn buffer_full(&mut self) -> bool {
        let held = self.held_for_reader();
        if held >= READY_CAPACITY {
            self.full = true;
        } else if held <= READY_CAPACITY / 2 {
            self.full = false;
        }
        self.full
    }

    /// Give back the slot an attempt write held in `slot`'s count.
    pub(crate) fn release(&mut self, slot: Slot) {
        match slot {
            Slot::Buffer => self.admitting = self.admitting.saturating_sub(1),
            Slot::Resend => self.resending = self.resending.saturating_sub(1),
        }
    }

    /// The deliveries the feed holds for the reader, as counted against
    /// [`READY_CAPACITY`]: at the gate, with their attempt write in flight,
    /// and buffered. Parked units and attempt writes counted in `resending`
    /// are not counted.
    pub(crate) fn held_for_reader(&self) -> usize {
        self.ready.len() + self.gating.len() + self.admitting
    }
}

/// What the feed's consumer, gate and follower threads, its producer's
/// delivery reports and its [`Feed`] methods share.
///
/// Lock order: the state lock, then the ledger's. The state lock is never
/// taken while the ledger's is held. The producer's leader check is locked
/// with neither held, and released before either is taken. The metric slots
/// are leaves: none is
/// held while another lock is taken, and none is taken while the state lock
/// is held.
#[derive(Debug)]
pub(crate) struct Core {
    state: Mutex<State>,
    /// Paired with `state`: the gate waits on it for deliveries.
    gate_wake: Condvar,
    /// Paired with `state`: the refetch thread waits on it for due units.
    refetch_wake: Condvar,
    /// How many units the gate parks, [`PARKED_CAPACITY`] outside a test.
    parked_capacity: usize,
    /// Set when the feed is closed or dropped; the consumer, gate and
    /// follower threads exit on it.
    stop: AtomicBool,
    topics: Topics,
    attempt_cap: NonZeroU32,
    /// The attempt topic's partition count, read at connect.
    attempt_partitions: NonZeroU32,
    /// The attempt counts the follower reads and the gate answers from.
    ledger: SharedLedger,
    /// The gate's fences sent and not yet settled, which the close does not
    /// wait for.
    fences: AtomicUsize,
    /// The clock the feed's timed reads take: the commit cadence, resend due
    /// times, the gate's pass bound and the durations it logs.
    clock: SyncClock,
    /// Whether the feed's clients emit statistics, from a non-zero
    /// `statistics_interval`.
    statistics_enabled: bool,
    /// How long a partition the producer writes may be off its leader.
    /// `client.rack` does not turn this check off, because a producer writes
    /// only to a leader.
    write_limit: Duration,
    /// The write families, empty until `attach_metrics`. An `Arc` so a settle
    /// counts without holding the slot.
    metrics: Mutex<Option<Arc<KafkaFeedMetrics>>>,
    /// The consumer's statistics translator, drained on the consumer thread.
    consumer_stats: Mutex<ClientStats<KafkaConsumerStatsMetrics>>,
    /// The producer's statistics translator, updated in its `stats` hook on
    /// the poll thread, and on the consumer thread during the close flush.
    producer_stats: Mutex<ClientStats<KafkaProducerStatsMetrics>>,
    /// How many watermark calls the gate has begun, counted just before
    /// each `fetch_watermarks` and each `list_offset`.
    #[cfg(test)]
    gate_reads: AtomicUsize,
    /// How many metadata requests the gate has begun in its rests, counted
    /// just before each. The mock cluster counts every client's requests, so
    /// a test reads the gate's own here.
    #[cfg(test)]
    gate_refreshes: AtomicUsize,
}

impl Core {
    fn new(config: &KafkaFeedConfig, attempt_partitions: NonZeroU32, clock: SyncClock) -> Core {
        Core {
            state: Mutex::new(State::default()),
            gate_wake: Condvar::new(),
            refetch_wake: Condvar::new(),
            parked_capacity: PARKED_CAPACITY,
            stop: AtomicBool::new(false),
            topics: Topics::new(config),
            attempt_cap: config.attempt_cap,
            attempt_partitions,
            ledger: Arc::new((Mutex::new(Ledger::new(attempt_partitions)), Condvar::new())),
            fences: AtomicUsize::new(0),
            clock,
            statistics_enabled: !config.statistics_interval.is_zero(),
            write_limit: config.misplaced_partition_timeout,
            metrics: Mutex::new(None),
            consumer_stats: Mutex::default(),
            producer_stats: Mutex::default(),
            #[cfg(test)]
            gate_reads: AtomicUsize::new(0),
            #[cfg(test)]
            gate_refreshes: AtomicUsize::new(0),
        }
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The core with the gate parking at most `capacity` units.
    #[cfg(test)]
    pub(crate) fn with_parked_capacity(mut self, capacity: usize) -> Core {
        self.parked_capacity = capacity;
        self
    }

    /// Resolve the feed's metric handles from `cx`, replacing any earlier
    /// ones. Every handle is built before a slot is taken.
    pub(crate) fn attach_metrics(&self, cx: FeedMetricsCtx) {
        let events = cx
            .meter
            .as_ref()
            .map(|m| Arc::new(KafkaFeedMetrics::new(m, &self.topics)));
        let (consumer, producer) = match cx.meter.filter(|_| self.statistics_enabled) {
            Some(meter) => (
                Some(KafkaConsumerStatsMetrics::for_feed(
                    meter.clone(),
                    cx.per_partition_detail,
                )),
                Some(KafkaProducerStatsMetrics::for_feed(meter)),
            ),
            None => (None, None),
        };
        *slot(&self.metrics) = events;
        slot(&self.consumer_stats).replace(consumer);
        slot(&self.producer_stats).replace(producer);
    }

    /// The write families, cloned out so a settle holds no slot while it
    /// counts.
    fn event_metrics(&self) -> Option<Arc<KafkaFeedMetrics>> {
        slot(&self.metrics).clone()
    }

    /// Translate the producer's statistics snapshot, dropped while nothing is
    /// attached.
    pub(crate) fn publish_producer_stats(&self, stats: &Statistics) {
        if let Some(m) = slot(&self.producer_stats).translator.as_mut() {
            m.update(stats);
        }
    }

    /// Translate the consumer's statistics snapshot over the work and retry
    /// topics, with `owned` the partitions the tracker holds. Called on the
    /// consumer thread without the state lock.
    pub(crate) fn publish_consumer_stats(&self, stats: &Statistics, owned: &[Tp]) {
        if let Some(m) = slot(&self.consumer_stats).translator.as_mut() {
            let owned = topic_partitions(owned);
            m.update_topics(stats, &[&self.topics.work, &self.topics.retry], &owned);
        }
    }

    /// Zero the per-partition statistics of every partition outside `owned`,
    /// once a new assignment is known. Called without the state lock.
    pub(crate) fn release_consumer_partitions(&self, owned: &[Tp]) {
        if let Some(m) = slot(&self.consumer_stats).translator.as_mut() {
            m.retain_owned(&topic_partitions(owned));
        }
    }

    pub(crate) fn clock(&self) -> &SyncClock {
        &self.clock
    }

    pub(crate) fn topics(&self) -> &Topics {
        &self.topics
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }

    /// Whether the feed has latched a Fatal error.
    pub(crate) fn latched(&self) -> bool {
        self.lock().signal.latched().is_some()
    }

    /// Make the feed answer every later call with a Fatal error built from
    /// `reason`, as [`Core::latch_error`] does.
    pub(crate) fn latch(&self, reason: &str) -> FeedError {
        self.latch_error(FeedError::new(FeedErrorKind::Fatal, reason))
    }

    /// Make the feed answer every later call with `error`, drop the writes
    /// waiting to be sent again, reject a close the consumer thread has not
    /// taken, and wake the reader. The consumer thread then commits nothing
    /// more and ends. The first latch wins. Returns the latched error.
    pub(crate) fn latch_error(&self, error: FeedError) -> FeedError {
        self.latch_in(self.lock(), error)
    }

    /// [`latch_error`](Self::latch_error), unless the feed is stopping. A
    /// latch then would lose the last commit, and a stopping feed reads
    /// nothing more.
    pub(crate) fn latch_running(&self, error: FeedError) {
        let st = self.lock();
        // A feed dropped without a close sets only the stop flag. Both are
        // set under the state lock, so neither changes before the latch.
        if !st.stopping && !self.stopped() {
            self.latch_in(st, error);
        }
    }

    /// Take a reader's answer that the work, retry or attempt topic is
    /// unknown. `read` names the work and retry topics it can be about.
    ///
    /// If the feed has read one of those, or started at a commit, latch the
    /// feed. The topic can have been deleted, and one created in its place is
    /// then read from the old offset: the units below it are never read, and
    /// a commit passes them (INV-1). Otherwise every read starts at the first
    /// record, and [`suspect_missing`](Self::suspect_missing) leaves the
    /// depth thread to ask again. An attempt topic created again loses counts
    /// and no unit.
    pub(crate) fn unknown_topic(&self, failed: FeedError, read: &[&Arc<str>]) {
        if self.lock().tracker.past_the_start(read) {
            self.latch_error(failed);
        } else {
            self.suspect_missing(&failed);
        }
    }

    /// Note that a broker did not know the work, retry or attempt topic, as
    /// `failed` says, for the depth thread to ask the cluster about once
    /// [`TOPIC_WAIT`](startup::TOPIC_WAIT) has passed. Logs the first report
    /// until then, because librdkafka repeats a refused offset lookup about
    /// every 100 ms.
    fn suspect_missing(&self, failed: &FeedError) {
        let now = self.clock.now();
        {
            let mut st = self.lock();
            if st.missing.is_some() || st.signal.latched().is_some() {
                return;
            }
            st.missing = Some(now);
        }
        tracing::warn!(
            error = %spate_core::error::chain(failed),
            wait = ?startup::TOPIC_WAIT,
            "a broker does not know one of the feed's topics; the feed asks again after the wait \
             and stops if the topic is still unknown"
        );
    }

    fn latch_in(&self, mut st: MutexGuard<'_, State>, error: FeedError) -> FeedError {
        let (error, first, close) = {
            let (error, first) = st.signal.latch(error);
            st.resends.clear();
            let close = st.close.take();
            drop(st);
            (error, first, close)
        };
        if first {
            tracing::error!(error = %spate_core::error::chain(&error), "the Kafka feed stopped");
        }
        if let Some(close) = close {
            close.confirmer.reject(error.clone());
        }
        error
    }

    /// Settle `write` with the outcome its delivery report, or the refused
    /// enqueue, gave it.
    pub(crate) fn settle(&self, write: Write, outcome: Result<(), Failure>) {
        events::delivery_report(outcome.is_ok());
        if matches!(write, Write::Fence { .. }) {
            self.fences.fetch_sub(1, Ordering::AcqRel);
        }
        match outcome {
            Ok(()) => self.confirmed(write),
            Err(failure) => self.failed(write, failure),
        }
    }

    fn confirmed(&self, write: Write) {
        match write {
            Write::Publish { confirmer, .. } => confirmer.confirm(),
            Write::Move(moving) => {
                match &moving.finish {
                    // A report for a partition revoked since completes
                    // nothing: the unit is read again by its new owner.
                    Finish::Complete => {
                        self.lock().tracker.complete(&moving.position);
                    }
                    Finish::Tombstone(identity) => {
                        let tombstone = Tombstone::new(
                            &self.topics.attempt,
                            identity,
                            attempt::partition_of(identity.as_bytes(), self.attempt_partitions),
                            moving.position.clone(),
                        );
                        // Queued for the consumer thread to send: `Core`
                        // holds no producer, since the producer's context
                        // holds `Core`.
                        self.queue_resend(self.clock.now(), Write::Tombstone(tombstone));
                    }
                }
                events::moved(self.event_metrics().as_deref(), &moving, &*self.clock);
            }
            Write::Attempt(attempt) => {
                events::attempt_written(
                    self.event_metrics().as_deref(),
                    attempt.started.elapsed(&*self.clock),
                );
                let mut st = self.lock();
                st.release(attempt.slot);
                // `None` when the partition was given up or the copy was
                // replaced since; the read stays recorded.
                if st.tracker.held(attempt.receipt).is_some() {
                    st.ready.push_back(Ready {
                        receipt: attempt.receipt,
                        unit: attempt.unit,
                        deliveries: attempt.attempts,
                        identity: attempt.identity,
                        attempt_partition: attempt.attempt_partition,
                    });
                    st.signal.wake();
                }
            }
            Write::Tombstone(tombstone) => {
                self.lock().tracker.complete(&tombstone.position);
                events::tombstoned();
            }
            Write::Fence { .. } => {}
        }
    }

    /// Queues `write` for the consumer thread to send at `due`, unless the
    /// feed has stopped or latched. Returns whether it queued the write.
    ///
    /// An attempt write queued again moves its slot from `admitting` to
    /// `resending` while that count is below [`READY_CAPACITY`], so writes
    /// to an attempt partition that cannot be written do not hold the
    /// reader's buffer.
    fn queue_resend(&self, due: Instant, mut write: Write) -> bool {
        let mut st = self.lock();
        let queued = st.signal.latched().is_none() && !self.stopped();
        if queued {
            if let Write::Attempt(attempt) = &mut write
                && attempt.slot == Slot::Buffer
                && st.resending < READY_CAPACITY
            {
                attempt.slot = Slot::Resend;
                st.admitting = st.admitting.saturating_sub(1);
                st.resending += 1;
            }
            st.resends.push((due, write));
        }
        queued
    }

    fn failed(&self, mut write: Write, failure: Failure) {
        if let Write::Publish { confirmer, .. } = write {
            let publishing = |kind| {
                FeedError::new(kind, "publishing the unit").with_source(failure.error.clone())
            };
            let error = match write::classify_write(failure.code) {
                WriteClass::Refused => publishing(FeedErrorKind::Refused),
                WriteClass::Fatal => self.latch_error(publishing(FeedErrorKind::Fatal)),
                // A fatal producer error latches before librdkafka purges
                // the queue, so a publish purged by it reports the cause.
                WriteClass::Retryable => self
                    .lock()
                    .signal
                    .latched()
                    .cloned()
                    .unwrap_or_else(|| publishing(FeedErrorKind::Retryable)),
            };
            confirmer.reject(error);
            return;
        }
        let topic = Arc::clone(&write.message().topic);
        match write::classify_write(failure.code) {
            WriteClass::Refused | WriteClass::Fatal => {
                self.latch_error(
                    FeedError::new(
                        FeedErrorKind::Fatal,
                        format!("writing {} to `{topic}` failed", write.what()),
                    )
                    .with_source(failure.error),
                );
            }
            WriteClass::Retryable => {
                let Some(backoff) = write.backoff_mut() else {
                    // A fence: the gate writes another while the follower stays
                    // stalled below the watermark.
                    tracing::debug!(
                        %topic,
                        error = %failure.error,
                        "writing {} failed; it is not sent again",
                        write.what()
                    );
                    return;
                };
                let retry_in = backoff.next_delay();
                let what = write.what();
                let now = self.clock.now();
                // A deadline past the `Instant` range is due at once. The
                // overflow panic would end the thread that settled the write.
                let due = now.checked_add(retry_in).unwrap_or(now);
                // A resent attempt write keeps its slot until it settles or
                // `take_due` drops it.
                if !self.queue_resend(due, write) {
                    return;
                }
                tracing::warn!(
                    %topic,
                    error = %failure.error,
                    ?retry_in,
                    "writing {what} failed; queued to send again after the backoff",
                );
            }
        }
    }
}

/// Latches the feed when one of its threads unwinds, so the reader stops
/// instead of waiting on a feed that delivers nothing.
pub(crate) struct LatchOnPanic {
    pub(crate) core: Arc<Core>,
    /// The thread's name in the latch reason, as in "the consumer thread".
    pub(crate) thread: &'static str,
}

impl Drop for LatchOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.core
                .latch(&format!("the Kafka feed's {} thread panicked", self.thread));
        }
    }
}

/// The work feed over Kafka topics, built from a [`KafkaFeedConfig`] by
/// [`KafkaFeed::connect`].
///
/// Workers that share a `group_id` share the work: each partition of the
/// work and retry topics is read by one of them. A publish writes the unit
/// to the work topic. Before a unit is read, its attempt is recorded on the
/// attempt topic, and a unit whose recorded attempts have reached the
/// attempt cap goes to the dead-letter topic unread. An acknowledged unit's
/// attempt record is tombstoned before its offset is committed. A failed
/// unit is written to the retry topic, or to the dead-letter topic at the
/// attempt cap, before its offset is. A message with no key is a unit named
/// by its position, `<topic>/<partition>/<offset>`. A message whose key is
/// not UTF-8 names no unit and goes to the dead-letter topic at once.
///
/// The runtime's [`close`](Feed::close) waits for the feed's writes in
/// flight until half of what it is given has passed, commits each partition
/// up to its first unfinished unit, leaves the group and stops the feed's
/// threads. A feed dropped without a close does the same with a 1 s wait for
/// its writes. Units not yet finished are delivered again to the next owner of
/// their partition. A feed that stopped on a Fatal error commits nothing
/// more, so every unit since its last commit is delivered again.
///
/// A partition that one of the feed's clients keeps reading from or writing
/// through a broker that does not lead it stops the feed on a Fatal error,
/// once that lasts longer than
/// [`misplaced_partition_timeout`](KafkaFeedConfig::misplaced_partition_timeout).
///
/// When the group leaves a partition of the work or retry topic without an
/// owner, a feed leaves the group and joins it again, so that the group assigns
/// every partition again. Units in progress are then delivered again. If five
/// assignments in a row are repaired and the next one still leaves a partition
/// without an owner, the feed stops on a Fatal error.
///
/// [`read_depth`](Feed::read_depth) reports the group's lag on the work and
/// retry topics, or the sum of the dead-letter topic's end offsets, read at the
/// high watermark on a thread of the feed's own through a consumer that never
/// joins the group.
///
/// A process that only publishes, such as a lister run, builds a
/// [`KafkaFeedPublisher`], which joins no group and reports no depth.
pub struct KafkaFeed {
    core: Arc<Core>,
    producer: Producer,
    thread: Option<ThreadHandle<()>>,
    gate: Option<ThreadHandle<()>>,
    follower: Option<ThreadHandle<()>>,
    refetch: Option<ThreadHandle<()>>,
    depth: Option<DepthThread>,
}

/// The depth thread and the sender that hands it reads. The thread ends once
/// the sender drops, after at most one request of a read in flight.
struct DepthThread {
    requests: Mutex<mpsc::Sender<(DepthOf, DepthReporter)>>,
    thread: ThreadHandle<()>,
}

impl std::fmt::Debug for KafkaFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaFeed")
            .field("topics", &self.core.topics)
            .field("attempt_cap", &self.core.attempt_cap)
            .finish_non_exhaustive()
    }
}

impl KafkaFeed {
    /// Check `config` and `store`, build the feed they name, check its
    /// topics, and start its threads.
    ///
    /// Connecting reads the metadata and configuration of the work, retry,
    /// dead-letter and attempt topics, on the runtime `io`, before any of the
    /// feed's clients joins the group. A missing topic, a compacted work,
    /// retry or dead-letter topic, an attempt topic that is not compacted
    /// only, or a work topic not stamped with `LogAppendTime`, fails here. The
    /// checks take at most 30 seconds. The feed itself runs on threads of its
    /// own.
    ///
    /// Each broker learns of a new topic on its own. When a broker does not
    /// know a topic, or describes no configuration entry for it, connecting
    /// reads the topic again for up to 5 seconds before it fails. Those 5
    /// seconds cover all four topics together. A client without the
    /// `DescribeConfigs` operation on a topic waits as long, because the
    /// Kafka client reports both cases the same way.
    ///
    /// With the store's `tls.root_ca` set, connecting first reads the
    /// system trust store and the file, on the calling thread.
    ///
    /// # Errors
    ///
    /// [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config) for a config
    /// [`KafkaFeedConfig::validate`] refuses, a store
    /// [`KafkaStoreConfig::validate`] refuses (at `kafka`), a property of the
    /// store's `rdkafka` that a feed client owns, a property both `rdkafka`
    /// maps set, and a `tls.root_ca` that cannot be read or holds no
    /// certificate.
    /// [`ConnectErrorKind::Refused`](spate_core::error::ConnectErrorKind::Refused) when librdkafka refuses the client
    /// configuration, as for a property value it does not accept; when a
    /// broker rejects the client's credential or either side rejects the
    /// TLS handshake, naming the rejection, as soon as the client reports
    /// it, or within the 30-second bound once a read waiting on a request it
    /// sent finishes that wait; when the cluster refuses a read of a topic as
    /// unauthorized or for an invalid topic name, or describes no
    /// configuration entry for one;
    /// and for topics the feed cannot run on: a missing work, retry,
    /// dead-letter or attempt topic, a work, retry or dead-letter topic whose
    /// `cleanup.policy` includes `compact`, an attempt topic whose
    /// `cleanup.policy` is anything but `compact`, an attempt topic that
    /// reports no partitions, and a work topic whose `message.timestamp.type`
    /// is anything but `LogAppendTime`.
    /// [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) when a read of the topics fails
    /// otherwise or the checks take longer than 30 seconds, as they do when
    /// no broker accepts a connection, and when one of the feed's consumer,
    /// gate, follower and depth threads cannot be started. A failed gate,
    /// consumer or depth start stops and joins the threads already started
    /// before it returns.
    ///
    /// # Panics
    ///
    /// When called from inside an async context, as
    /// [`Handle::block_on`](tokio::runtime::Handle::block_on) does.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_kafka::{KafkaFeed, KafkaFeedConfig, KafkaStoreConfig};
    ///
    /// # fn run(io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let config = KafkaFeedConfig::new(
    ///     "workers",
    ///     "units",
    ///     "units-retry",
    ///     "units-dead",
    ///     "units-attempts",
    /// );
    /// let feed = KafkaFeed::connect(config, KafkaStoreConfig::new("kafka-1:9092"), io)?;
    /// # Ok(()) }
    /// ```
    pub fn connect(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeed, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            store,
            spate_core::config::SectionPath::unplaced(COMPONENT_TYPE),
            io,
            startup::Scope::All,
            startup::CONNECT_BOUND,
            SyncClock::system(),
        )
    }

    /// [`connect`](Self::connect) over the pipeline's `feed:` section and
    /// the `kafka` store it names with `store:` beside `kafka:`.
    ///
    /// # Errors
    ///
    /// As [`KafkaFeedConfig::from_section`] and
    /// [`KafkaStoreConfig::from_component_config`], with the store's errors
    /// at its position, such as `stores.cluster.kafka`, and otherwise as
    /// [`connect`](Self::connect). [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config)
    /// at `feed.store` when the section names no store, or names one that is
    /// not a `kafka` store or has not been attached, as
    /// [`ComponentConfig::store_of`](spate_core::config::ComponentConfig::store_of)
    /// gives them.
    ///
    /// # Panics
    ///
    /// As [`connect`](Self::connect).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::config::FeedSection;
    /// use spate_kafka::KafkaFeed;
    ///
    /// # fn run(section: &FeedSection, io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let feed = KafkaFeed::from_section(section, io)?;
    /// # Ok(()) }
    /// ```
    pub fn from_section(
        section: &spate_core::config::FeedSection,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeed, ConnectError> {
        let config = KafkaFeedConfig::from_section(section)?;
        let store = section.backend().store_of(COMPONENT_TYPE)?;
        Self::connect_with(
            config,
            KafkaStoreConfig::from_component_config(store)?,
            store.path(),
            io,
            startup::Scope::All,
            startup::CONNECT_BOUND,
            SyncClock::system(),
        )
    }

    /// [`connect`](Self::connect) with only the checks that the topics
    /// exist, for rdkafka's MockCluster, which answers no request for a
    /// topic's configuration.
    ///
    /// # Errors
    ///
    /// As [`connect`](Self::connect), less the configuration checks.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn connect_without_config_checks(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<KafkaFeed, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            store,
            spate_core::config::SectionPath::unplaced(COMPONENT_TYPE),
            io,
            startup::Scope::Existence,
            startup::CONNECT_BOUND,
            SyncClock::system(),
        )
    }

    /// [`connect_without_config_checks`](Self::connect_without_config_checks)
    /// with the feed's timed reads on `clock`: the connect bound, the wait for
    /// a new topic, the commit cadence, resend due times, the gate's pass
    /// bound and the durations it logs.
    ///
    /// librdkafka's timers stay on real time. A clock that does not move
    /// never ends the connect checks at the bound, and never refuses a topic
    /// that no broker knows. A constructor, because the connect checks read
    /// `clock`.
    ///
    /// # Errors
    ///
    /// As [`connect_without_config_checks`](Self::connect_without_config_checks).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn connect_without_config_checks_on_clock(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        io: &tokio::runtime::Handle,
        clock: spate_core::clock::SharedClock,
    ) -> Result<KafkaFeed, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            store,
            spate_core::config::SectionPath::unplaced(COMPONENT_TYPE),
            io,
            startup::Scope::Existence,
            startup::CONNECT_BOUND,
            SyncClock::new(clock),
        )
    }

    /// The feed over `config` and `store`, the store already validated at
    /// `store_at`.
    fn connect_with(
        config: KafkaFeedConfig,
        store: KafkaStoreConfig,
        store_at: spate_core::config::SectionPath,
        io: &tokio::runtime::Handle,
        scope: startup::Scope,
        bound: Duration,
        clock: SyncClock,
    ) -> Result<KafkaFeed, ConnectError> {
        config.validate()?;
        let config = Trusted::new(config, store, store_at, &config::FeedRole::ALL)?;
        crate::security::warn_sasl_plaintext(&config.store().rdkafka, config.store_at());
        let checked = check_topics(&config, io, scope, bound, clock.clone())?;
        let (core, producer, driver) = parts(&config, checked.attempt_partitions, clock)?;
        let lister = attempt::lister(&config)?;
        let follower = Follower::new(&config, Arc::clone(&core))?
            .spawn()
            .map_err(|e| {
                ConnectError::unavailable(COMPONENT, "starting the attempt follower's thread")
                    .with_source(e)
            })?;
        // Built before the gate and consumer start, so a failed start
        // returns through `Drop`, which stops and joins what has started.
        let mut feed = KafkaFeed {
            core,
            producer,
            thread: None,
            gate: None,
            follower: Some(follower),
            refetch: None,
            depth: None,
        };
        feed.refetch = Some(
            refetch::Refetch::new(&config, Arc::clone(&feed.core))?
                .spawn()
                .map_err(|e| {
                    ConnectError::unavailable(COMPONENT, "starting the feed's refetch thread")
                        .with_source(e)
                })?,
        );
        let gate = gate::Gate::new(
            Arc::clone(&feed.core),
            feed.producer.clone(),
            lister,
            config.delivery_timeout,
        );
        feed.gate = Some(gate.spawn().map_err(|e| {
            ConnectError::unavailable(COMPONENT, "starting the feed's gate thread").with_source(e)
        })?);
        feed.thread = Some(
            spawn_thread("spate-kafka-feed", move || consumer::run(driver)).map_err(|e| {
                ConnectError::unavailable(COMPONENT, "starting the feed's consumer thread")
                    .with_source(e)
            })?,
        );
        feed.depth = Some(start_depth(&config, &feed.core)?);
        log_started(&config, &checked);
        Ok(feed)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.core.lock()
    }
}

/// Start the depth thread.
fn start_depth(config: &Trusted, core: &Arc<Core>) -> Result<DepthThread, ConnectError> {
    let openssl_env = crate::security::openssl_env_overrides();
    // The feed's group, never subscribed: it reads the group's committed
    // offsets without joining the group.
    let consumer = config
        .base(openssl_env)
        .create(&config.client(FeedRole::Depth), SourceHooks::default())
        .map_err(|reason| {
            ConnectError::refused(COMPONENT, format!("creating the depth reader: {reason}"))
        })?;
    let (tx, rx) = mpsc::channel();
    let core = Arc::clone(core);
    let brokers = depth::Brokers::new(consumer, &config.group_id);
    let thread = spawn_thread("spate-kafka-feed-depth", move || {
        depth::run(&core, &brokers, &rx);
    })
    .map_err(|e| {
        ConnectError::unavailable(COMPONENT, "starting the feed's depth thread").with_source(e)
    })?;
    Ok(DepthThread {
        requests: Mutex::new(tx),
        thread,
    })
}

/// Log the INFO line a feed that connected writes: its config and what the
/// startup checks read, each value as [`startup::reported`] prints it.
fn log_started(config: &KafkaFeedConfig, checked: &startup::Checked) {
    use startup::reported;
    tracing::info!(
        group_id = %config.group_id,
        topic = %config.topic,
        retry_topic = %config.retry_topic,
        dead_letter_topic = %config.dead_letter_topic,
        attempt_topic = %config.attempt_topic,
        attempt_cap = config.attempt_cap,
        cleanup_policy = %reported(checked.cleanup_policy.as_deref()),
        retry_cleanup_policy = %reported(checked.retry_cleanup_policy.as_deref()),
        dead_letter_cleanup_policy = %reported(checked.dead_letter_cleanup_policy.as_deref()),
        attempt_cleanup_policy = %reported(checked.attempt_cleanup_policy.as_deref()),
        timestamp_type = %reported(checked.timestamp_type.as_deref()),
        attempt_partitions = checked.attempt_partitions,
        "the Kafka feed started"
    );
}

/// Run the startup checks over the topics `config` names, on the runtime
/// `io`, under `bound` on `clock`, with the rejection watch over the checking
/// clients, which are closed when it returns.
fn check_topics(
    config: &Trusted,
    io: &tokio::runtime::Handle,
    scope: startup::Scope,
    bound: Duration,
    clock: SyncClock,
) -> Result<startup::Checked, ConnectError> {
    let openssl_env = crate::security::openssl_env_overrides();
    let base = config.base(openssl_env);
    let admin = base
        .create(&config.client(FeedRole::Admin), ())
        .map_err(|reason| {
            ConnectError::refused(COMPONENT, format!("creating the admin client: {reason}"))
        })?;
    let reader = base
        .create(
            &config.client(FeedRole::Reader),
            crate::sink::SinkHooks::detached(clock.clone()),
        )
        .map_err(|reason| {
            ConnectError::refused(COMPONENT, format!("creating the metadata client: {reason}"))
        })?;
    startup::run_checks(
        startup::Brokers::new(admin, reader, bound),
        &Topics::new(config),
        io,
        scope,
        clock,
    )
}

/// The feed's shared state and its producer, built with the settings the
/// feed owns. `attempt_partitions` is the attempt topic's partition count.
fn producer_parts(
    config: &Trusted,
    attempt_partitions: NonZeroU32,
    clock: SyncClock,
) -> Result<(Arc<Core>, Producer), ConnectError> {
    crate::misplaced::warn_when_off(
        "the feed",
        &config.topic,
        config.statistics_interval,
        config.misplaced_partition_timeout,
    );
    let openssl_env = crate::security::openssl_env_overrides();
    let core = Arc::new(Core::new(config, attempt_partitions, clock));
    let producer = config
        .base(openssl_env)
        .create(
            &config.client(FeedRole::Producer),
            FeedProducerHooks::new(Arc::clone(&core)),
        )
        .map_err(|reason| {
            ConnectError::refused(COMPONENT, format!("creating the producer: {reason}"))
        })?;
    Ok((core, producer))
}

/// The feed's shared state, its producer, and its consumer thread's state
/// with the consumer subscribed, before the thread starts.
/// `attempt_partitions` is the attempt topic's partition count.
fn parts(
    config: &Trusted,
    attempt_partitions: NonZeroU32,
    clock: SyncClock,
) -> Result<(Arc<Core>, Producer, Driver), ConnectError> {
    let openssl_env = crate::security::openssl_env_overrides();
    let (core, producer) = producer_parts(config, attempt_partitions, clock)?;
    let base = config.base(openssl_env);
    let role = config.client(FeedRole::Consumer);
    let call_bound = crate::client::committed_lookup_timeout(&base.config(&role));
    let consumer: BaseConsumer<crate::context::SourceContext> = base
        .create(&role, SourceHooks::default())
        .map_err(|reason| {
            ConnectError::refused(COMPONENT, format!("creating the consumer: {reason}"))
        })?;
    consumer
        .subscribe(&[&config.topic, &config.retry_topic])
        .map_err(|e| ConnectError::refused(COMPONENT, "subscribing").with_source(e))?;
    let driver = Driver::new(
        Arc::clone(&core),
        consumer,
        producer.clone(),
        call_bound,
        config.fetch_limit(FeedRole::Consumer),
    );
    Ok((core, producer, driver))
}

impl Drop for KafkaFeed {
    fn drop(&mut self) {
        stop(&self.core);
        // The depth thread ends on its sender's drop, so its last request
        // runs out while the other threads are joined.
        let depth = self.depth.take().map(|depth| {
            drop(depth.requests);
            depth.thread
        });
        // Each drop joins its thread; a panic in one was logged as it ended.
        drop(self.gate.take());
        drop(self.follower.take());
        drop(self.refetch.take());
        drop(self.thread.take());
        drop(depth);
    }
}

/// Set the stop flag and wake every thread waiting on `core`.
///
/// The gate checks the flag under the state lock before it waits on
/// `gate_wake`, and under the ledger's lock before it waits on the ledger's
/// condvar. Storing under the state lock, and taking the ledger's lock
/// before the notifies, keeps either check from falling between the store
/// and its notify.
pub(crate) fn stop(core: &Core) {
    {
        let _st = core.lock();
        core.stop.store(true, Ordering::Release);
    }
    drop(attempt::lock(&core.ledger));
    core.gate_wake.notify_all();
    core.refetch_wake.notify_all();
    core.ledger.1.notify_all();
}

fn gone(receipt: Receipt) -> FeedError {
    FeedError::gone(receipt, "Kafka feed")
}

/// One client's statistics translator, which each attach replaces, and the
/// growth tracker that outlives it. The client lives on across attaches, so
/// its totals carry on from the snapshot the last translator saw.
#[derive(Debug)]
struct ClientStats<T> {
    translator: Option<T>,
    /// The tracker while no translator holds it.
    unattached: StatsGrowth,
}

impl<T> Default for ClientStats<T> {
    fn default() -> Self {
        ClientStats {
            translator: None,
            unattached: StatsGrowth::default(),
        }
    }
}

impl<T: StatsTranslator> ClientStats<T> {
    /// Put `next` in place of the current translator, and hand it the
    /// tracker.
    fn replace(&mut self, next: Option<T>) {
        let growth = match self.translator.take() {
            Some(mut current) => std::mem::take(current.growth_mut()),
            None => std::mem::take(&mut self.unattached),
        };
        match next {
            Some(mut t) => {
                *t.growth_mut() = growth;
                self.translator = Some(t);
            }
            None => self.unattached = growth,
        }
    }
}

/// Lock a metric slot, taking it over from a thread that panicked holding it.
fn slot<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `owned` as the translator names partitions.
fn topic_partitions(owned: &[Tp]) -> Vec<(&str, i32)> {
    owned.iter().map(|tp| (&*tp.topic, tp.partition)).collect()
}

impl Feed for KafkaFeed {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    /// Resolve the feed's metric handles from `cx`. A later call replaces
    /// them and the per-partition setting, and a context without a `Meter`
    /// stops the counting. Events before the first call are not counted.
    fn attach_metrics(&self, cx: FeedMetricsCtx) {
        self.core.attach_metrics(cx);
    }

    fn set_waker(&self, waker: FeedWaker) {
        let mut st = self.lock();
        let ready = !st.ready.is_empty();
        st.signal.set_waker(waker, ready);
    }

    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        let mut st = self.lock();
        st.signal.check()?;
        let mut out = Vec::new();
        while out.len() < max {
            let Some(ready) = st.ready.pop_front() else {
                break;
            };
            out.push(Delivery::new(
                ready.unit.clone(),
                ready.receipt,
                ready.deliveries,
            ));
            st.handed.insert(ready.receipt, ready);
        }
        if !out.is_empty() && !st.ready.is_empty() {
            st.signal.wake();
        }
        Ok(out)
    }

    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        let mut st = self.lock();
        if let Some(fatal) = st.signal.latched() {
            return Err(fatal.clone());
        }
        if st.handed.contains_key(&receipt) && st.tracker.held(receipt).is_some() {
            return Ok(());
        }
        st.handed.remove(&receipt);
        Err(gone(receipt))
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        let tombstone = {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                return Err(fatal.clone());
            }
            let Some(handed) = st.handed.remove(&receipt) else {
                return Err(gone(receipt));
            };
            let Some(position) = st.tracker.release(receipt) else {
                return Err(gone(receipt));
            };
            Tombstone::new(
                &self.core.topics.attempt,
                &handed.identity,
                handed.attempt_partition,
                position,
            )
        };
        // Sent with the lock released: a refused enqueue settles inline,
        // and settling takes the lock.
        write::send(
            &self.core,
            &self.producer,
            Box::new(Write::Tombstone(tombstone)),
        );
        Ok(())
    }

    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        let moving = {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                return Err(fatal.clone());
            }
            let Some(handed) = st.handed.remove(&receipt) else {
                return Err(gone(receipt));
            };
            let Some(position) = st.tracker.release(receipt) else {
                return Err(gone(receipt));
            };
            let to = write::route(handed.deliveries, self.core.attempt_cap);
            let (topic, finish) = match to {
                Destination::Retry => (Arc::clone(&self.core.topics.retry), Finish::Complete),
                Destination::DeadLetter(_) => (
                    Arc::clone(&self.core.topics.dead_letter),
                    Finish::Tombstone(handed.identity.clone()),
                ),
            };
            Move::new(
                Outgoing::unit(
                    topic,
                    &handed.unit,
                    handed.deliveries,
                    Some(&handed.identity),
                ),
                position,
                to,
                Some(handed.unit.id),
                handed.deliveries,
                finish,
                &**self.core.clock(),
            )
        };
        match moving.to {
            Destination::Retry => tracing::debug!(
                unit = moving.shown_unit(),
                deliveries = moving.deliveries,
                reason,
                "writing a failed unit to the retry topic"
            ),
            Destination::DeadLetter(_) => tracing::warn!(
                unit = moving.shown_unit(),
                deliveries = moving.deliveries,
                reason,
                "writing a unit to the dead-letter topic at its attempt cap"
            ),
        }
        write::send(&self.core, &self.producer, Box::new(Write::Move(moving)));
        Ok(())
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        publish_unit(&self.core, &self.producer, &unit)
    }

    fn read_depth(&self, of: DepthOf) -> Option<DepthReading> {
        let (reporter, reading) = depth_reading();
        // The depth thread may be the one that latched the feed, and then
        // nothing is left to answer.
        if let Some(fatal) = self.lock().signal.latched().cloned() {
            reporter.report(Err(fatal));
            return Some(reading);
        }
        if let Some(depth) = &self.depth {
            // A depth thread that has ended drops the reporter, and the
            // reading settles Retryable.
            let _ = depth
                .requests
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .send((of, reporter));
        }
        Some(reading)
    }

    /// `true`. A unit handed back stays held, and the next owner of its
    /// partition reads it once this worker leaves the group at the close.
    fn hands_back(&self) -> bool {
        true
    }

    /// Pause every partition the feed owns, and every partition a rebalance
    /// assigns it from here on, and admit no unit at the gate. The consumer
    /// keeps polling, so the worker stays in the group. A unit still at the
    /// gate gets no attempt record. Units buffered and not handed out stay
    /// unfinished, and the next owner of their partition reads them again.
    fn stop_receiving(&self) {
        let buffered = {
            let mut st = self.lock();
            if st.signal.latched().is_some() || st.stopping {
                return;
            }
            st.stopping = true;
            st.held_for_reader()
        };
        tracing::info!(
            buffered,
            "the Kafka feed stopped receiving; the next owner of each partition reads the units \
             it had not handed out"
        );
    }

    /// Wait for the writes in flight until half of `within` has passed since
    /// the close began, commit each partition up to its first unfinished
    /// unit, leave the group and stop the feed's threads, all on the consumer
    /// thread. A periodic commit waiting for the group's answer when the close
    /// arrives stops waiting, and the close's commit waits for that answer
    /// first.
    ///
    /// The confirmation settles once the consumer has left the group, or has
    /// handed its leave to a thread of its own. It is rejected with the
    /// latched error when the feed has stopped on a Fatal error, which
    /// commits nothing more, and as [`Retryable`](FeedErrorKind::Retryable)
    /// when writes other than the gate's fences were still in flight at the
    /// wait's end or the commit failed; the units those writes or that commit
    /// would have finished are delivered again. The commit waits for the
    /// group's answer until `within` ends, and at most a quarter of
    /// `max.poll.interval.ms` or 10 seconds, whichever is less. One left unanswered fails the close, and
    /// the consumer leaves the group on a thread of its own, since its close
    /// waits for that commit. With every commit answered, a leave that
    /// outlasts `within` still runs on the consumer thread, and dropping the
    /// feed waits for it.
    fn close(&self, within: Duration) -> Option<Confirmation> {
        let (confirmer, confirmation) = confirmation();
        {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                confirmer.reject(fatal.clone());
                return Some(confirmation);
            }
            st.stopping = true;
            st.close = Some(Closing {
                confirmer,
                within,
                since: self.core.clock().now(),
            });
        }
        // With the state lock released: `stop` takes it.
        stop(&self.core);
        Some(confirmation)
    }
}

/// Write `unit` to the work topic. The confirmation settles on the write's
/// delivery report, or at once with the latched error of a feed that
/// stopped. The state lock is released before the send, since a refused
/// enqueue settles inline and settling takes it.
fn publish_unit(core: &Core, producer: &Producer, unit: &Unit) -> Confirmation {
    let (confirmer, confirmation) = confirmation();
    if let Some(fatal) = core.lock().signal.latched() {
        confirmer.reject(fatal.clone());
        return confirmation;
    }
    let message = Outgoing::unit(Arc::clone(&core.topics.work), unit, 0, None);
    write::send(
        core,
        producer,
        Box::new(Write::Publish { message, confirmer }),
    );
    confirmation
}

#[cfg(test)]
mod store_tests {
    use super::*;
    use spate_core::config::PipelineConfig;

    /// A runtime for the connect calls. Each case here is refused before the
    /// feed sends a request.
    fn io() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    /// A config whose `cluster` store holds `store` and whose feed holds
    /// `body`, both as flow mappings.
    fn config(store: &str, body: &str) -> PipelineConfig {
        PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             stores: {{ cluster: {{ kafka: {store} }} }}\n\
             feed: {{ store: cluster, kafka: {body} }}\n"
        ))
        .expect("loads")
    }

    const BODY: &str = "group_id: g, topic: u, retry_topic: r, dead_letter_topic: d, \
                        attempt_topic: a";

    /// The text of the error the feed worker's `from_section` returns.
    fn worker_refusal(store: &str, extra: &str) -> String {
        let cfg = config(store, &format!("{{ {BODY}{extra} }}"));
        match KafkaFeed::from_section(cfg.feed.as_ref().expect("feed"), io().handle()) {
            Ok(_) => panic!("the feed must be refused"),
            Err(e) => e.to_string(),
        }
    }

    /// The text of the error the publisher's `from_section` returns.
    fn publisher_refusal(store: &str, extra: &str) -> String {
        let cfg = config(store, &format!("{{ {BODY}{extra} }}"));
        match KafkaFeedPublisher::from_section(cfg.feed.as_ref().expect("feed"), io().handle()) {
            Ok(_) => panic!("the publisher must be refused"),
            Err(e) => e.to_string(),
        }
    }

    /// Both entry points' errors for one store and body.
    fn refusals(store: &str, extra: &str) -> (String, String) {
        (
            worker_refusal(store, extra),
            publisher_refusal(store, extra),
        )
    }

    /// Each connection property in the feed's own `rdkafka` is refused at
    /// its key, in every build.
    #[test]
    fn each_connection_property_in_the_feed_map_is_refused() {
        for key in [
            "security.protocol",
            "ssl.key.pem",
            "sasl.oauthbearer.client.id",
            "enable.ssl.certificate.verification",
            "enable.sasl.oauthbearer.unsecure.jwt",
            "https.ca.location",
            "enable_sasl_queue",
            "topic.sasl.username",
        ] {
            let mut cfg = KafkaFeedConfig::new("g", "u", "r", "d", "a");
            cfg.rdkafka.insert(key.into(), "x".into());
            assert_eq!(
                cfg.validate().expect_err("refused").to_string(),
                format!(
                    "feed.kafka.rdkafka.\"{key}\": is a connection property, which a Kafka \
                     component reads only from its store's `rdkafka`"
                ),
                "{key}"
            );
        }
    }

    /// A property set in the store's map and the feed's is refused by both
    /// entry points at the feed's key.
    #[test]
    fn a_property_in_both_maps_is_refused_by_the_feed_and_the_publisher() {
        let want = "feed.kafka.rdkafka.\"retries\": sets the same property as \
                    `stores.cluster.kafka.rdkafka.\"message.send.max.retries\"`; set it in one place";
        let (worker, publisher) = refusals(
            "{ brokers: b:9092, rdkafka: { message.send.max.retries: \"3\" } }",
            ", rdkafka: { retries: \"3\" }",
        );
        assert!(worker.contains(want), "{worker}");
        assert!(publisher.contains(want), "{publisher}");
    }

    /// A property the feed's clients own is refused in the store's map by
    /// both entry points: `group.id` by the worker, which runs consumers,
    /// and `acks` by both, which run producers.
    #[test]
    fn a_property_the_feed_clients_own_is_refused_in_the_store() {
        let worker = worker_refusal("{ brokers: b:9092, rdkafka: { group.id: x } }", "");
        assert!(
            worker.contains("stores.cluster.kafka: rdkafka.\"group.id\" cannot be overridden"),
            "{worker}"
        );
        let (worker, publisher) = refusals("{ brokers: b:9092, rdkafka: { acks: \"1\" } }", "");
        for err in [worker, publisher] {
            assert!(
                err.contains("stores.cluster.kafka: rdkafka.\"acks\" cannot be overridden"),
                "{err}"
            );
        }
    }

    /// A feed section that names no store is refused at `feed.store` by
    /// both entry points.
    #[test]
    fn the_feed_and_the_publisher_read_only_a_named_store() {
        let cfg = PipelineConfig::from_str(&format!(
            "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
             feed: {{ kafka: {{ {BODY} }} }}\n"
        ))
        .expect("loads");
        let section = cfg.feed.as_ref().expect("feed");
        let io = io();
        let worker = KafkaFeed::from_section(section, io.handle())
            .expect_err("refused")
            .to_string();
        let publisher = KafkaFeedPublisher::from_section(section, io.handle())
            .expect_err("refused")
            .to_string();
        for err in [worker, publisher] {
            assert!(err.contains("feed.store: names no store"), "{err}");
        }
    }

    /// `brokers` in the feed's body is serde's unknown field.
    #[test]
    fn brokers_in_the_feed_body_is_an_unknown_field() {
        let (worker, publisher) = refusals("{ brokers: b:9092 }", ", brokers: b:9092");
        for err in [worker, publisher] {
            assert!(
                err.contains("feed.kafka.brokers: unknown field `brokers`"),
                "{err}"
            );
        }
    }

    /// A store built in code with an empty `brokers` is refused by both
    /// `connect` calls at `kafka.brokers`.
    #[test]
    fn connect_checks_a_store_built_in_code() {
        let io = io();
        let config = || KafkaFeedConfig::new("g", "u", "r", "d", "a");
        let worker = KafkaFeed::connect(config(), KafkaStoreConfig::new(""), io.handle())
            .expect_err("refused")
            .to_string();
        let publisher =
            KafkaFeedPublisher::connect(config(), KafkaStoreConfig::new(""), io.handle())
                .expect_err("refused")
                .to_string();
        for err in [worker, publisher] {
            assert!(err.contains("kafka.brokers: must not be empty"), "{err}");
        }
    }
}
