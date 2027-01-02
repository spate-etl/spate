//! The refetch thread: reads back the units the gate parked once their
//! attempt partition can be read again, and returns each to the gate under
//! the receipt it parked with.
//!
//! It runs one job at a time, each over one partition of the work or retry
//! topic and at most half the reader's buffer of its lowest due units, and
//! takes none while that buffer is full. Its own assign-only client reads
//! the partition from the job's lowest offset, so the group member's
//! position, commits and truncation handling are untouched (INV-2). A job
//! first reads the partition's log start, and finishes as skipped each due
//! unit below it or below the log start the depth thread last read: those
//! units' messages were deleted while they were parked.

use super::config::{FeedRole, Trusted};
use super::consumer::{COMMIT_INTERVAL, POLL_TIMEOUT, Read, read_message};
use super::events;
use super::gate::GATE_STEP;
use super::inflight::Tp;
use super::leader::LeaderCheck;
use super::park::Job;
use super::{Core, Gating, LatchOnPanic, READY_CAPACITY, State};
use crate::client::list_offset;
use crate::context::SourceContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult};
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::{Offset, TopicPartitionList};
use spate_core::error::{ConnectError, ErrorClass};
use spate_core::feed::{FeedError, FeedErrorKind, Receipt};
use spate_core::task::{ThreadHandle, spawn_thread};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

/// The most units one job returns to the gate: half the reader's buffer.
pub(crate) const JOB_UNITS: usize = READY_CAPACITY / 2;

/// How a job ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// It read past its highest due offset, or had nothing left to read.
    Read,
    /// It reached the delivery timeout first.
    TimedOut,
    /// The feed stopped or latched.
    Ended,
}

/// The refetch thread's state.
pub(crate) struct Refetch {
    core: Arc<Core>,
    pub(super) consumer: BaseConsumer<SourceContext>,
    /// The bound on a job's reads, the feed's delivery timeout.
    delivery_timeout: Duration,
    /// The bound on each wait for due units.
    step: Duration,
    /// The bound on each log-start request.
    request: Duration,
    /// Partitions whose last job ran out of time, warned for once until a
    /// job of theirs reads to its end.
    timed_out: BTreeSet<Tp>,
    /// Follows the partitions with due units for one left off its leader. A
    /// run spans jobs, since a job can end before the limit.
    leaders: LeaderCheck,
}

impl Refetch {
    /// The refetch thread of `core`, with a client of its own.
    ///
    /// # Errors
    ///
    /// [`ConnectErrorKind::Refused`](spate_core::error::ConnectErrorKind::Refused)
    /// when librdkafka refuses the client configuration.
    pub(crate) fn new(config: &Trusted, core: Arc<Core>) -> Result<Refetch, ConnectError> {
        let consumer = super::attempt::reader(config, FeedRole::Refetch, "the refetch reader")?;
        let leaders = LeaderCheck::refetch(&core, config.fetch_limit(FeedRole::Refetch));
        Ok(Refetch {
            core,
            consumer,
            delivery_timeout: config.delivery_timeout,
            step: GATE_STEP,
            request: GATE_STEP,
            timed_out: BTreeSet::new(),
            leaders,
        })
    }

    /// The thread with `step` as the bound on each wait. Each log-start
    /// request waits up to `step` or [`HANG`](spate_test::HANG), whichever is
    /// longer, so a slow broker reply under a fast step is not a failed read.
    #[cfg(test)]
    pub(crate) fn with_step(mut self, step: Duration) -> Refetch {
        self.step = step;
        self.request = step.max(spate_test::HANG);
        self
    }

    /// The thread with `bound` on each log-start request, for a test that
    /// waits on a job while a request may get no answer. Call it after
    /// [`with_step`](Self::with_step), which sets its own bound.
    #[cfg(test)]
    pub(crate) fn with_request_bound(mut self, bound: Duration) -> Refetch {
        self.request = bound;
        self
    }

    /// The thread with `bound` on each job's reads.
    #[cfg(test)]
    pub(crate) fn with_delivery_timeout(mut self, bound: Duration) -> Refetch {
        self.delivery_timeout = bound;
        self
    }

    /// Start the thread, which runs until the feed stops or latches.
    ///
    /// # Errors
    ///
    /// When the thread cannot be started.
    pub(crate) fn spawn(self) -> std::io::Result<ThreadHandle<()>> {
        spawn_thread("spate-kafka-feed-refetch", move || self.run())
    }

    fn run(mut self) {
        let _guard = LatchOnPanic {
            core: Arc::clone(&self.core),
            thread: "refetch",
        };
        while !self.core.stopped() && !self.core.latched() {
            if let Some(job) = self.next_job() {
                self.run_job(job);
            }
        }
    }

    /// The next job, or `None` after waiting up to one step for one. No job
    /// starts while the reader's buffer is full or the feed is stopping.
    pub(super) fn next_job(&mut self) -> Option<Job> {
        self.serve();
        self.check_leaders();
        let mut st = self.core.lock();
        // Checked under the state lock that the gate marks units due under
        // and `stop` stores the stop flag under, so neither wake is missed.
        if st.signal.latched().is_some() || self.core.stopped() {
            return None;
        }
        if !st.stopping && !st.buffer_full() {
            let now = self.core.clock().now();
            if let Some(job) = st.parked.job(now, JOB_UNITS) {
                #[cfg(test)]
                {
                    let held = st.held_for_reader();
                    st.refetch_jobs.push((job.due.len(), held));
                }
                return Some(job);
            }
        }
        drop(
            self.core
                .refetch_wake
                .wait_timeout(st, self.step)
                .unwrap_or_else(PoisonError::into_inner),
        );
        None
    }

    /// Serve the events queued on the client between jobs. It carries a
    /// `group.id`, so librdkafka queues its log lines and errors where only a
    /// poll drains them, and it has no assignment, so a poll returns no
    /// message.
    fn serve(&self) {
        for _ in 0..crate::client::queued_events(&self.consumer) {
            if let Some(Err(error)) = self.consumer.poll(Duration::ZERO) {
                super::attempt::poll_failed(
                    &self.core,
                    &self.consumer,
                    "the refetch reader's poll",
                    &error,
                    &self.topics_read(),
                );
            }
        }
    }

    /// Stop the feed on a partition left off its leader while it holds due
    /// units, read from the latest statistics snapshot, if one arrived since
    /// the last call.
    fn check_leaders(&mut self) {
        let Some(stats) = self.consumer.context().take_stats() else {
            return;
        };
        let core = &self.core;
        let held =
            |topic: &Arc<str>, partition| core.lock().parked.has_due(&Tp::new(topic, partition));
        if let Some(error) = self.leaders.stuck(&stats, held) {
            core.latch_running(error);
        }
    }

    /// Run `job`: finish as skipped its units below the partition's log
    /// start, then read the rest back and return each to the gate. Units it
    /// did not return stay parked and due, and the partition's next job
    /// waits one commit interval.
    pub(super) fn run_job(&mut self, job: Job) {
        let Job { tp, mut due } = job;
        let started = self.core.clock().now();
        self.skip_deleted(&tp, &mut due);
        let (end, returned) = if due.is_empty() {
            (End::Read, 0)
        } else {
            self.read_back(&tp, &mut due, started)
        };
        if returned > 0 {
            tracing::info!(
                topic = &*tp.topic,
                partition = tp.partition,
                units = returned,
                "read back parked units and returned them to the gate"
            );
        }
        let (Some(&first), Some(&last)) = (due.keys().next(), due.keys().next_back()) else {
            self.timed_out.remove(&tp);
            return;
        };
        let at = self.core.clock().now() + COMMIT_INTERVAL;
        self.core.lock().parked.pause(&tp, at);
        if end == End::TimedOut && self.timed_out.insert(tp.clone()) {
            tracing::warn!(
                topic = &*tp.topic,
                partition = tp.partition,
                first,
                last,
                timeout = ?self.delivery_timeout,
                "reading back parked units did not finish within the delivery timeout; \
                 the rest stay parked and are read again"
            );
        }
    }

    /// Finish as skipped each unit of `due` below the log start of `tp`,
    /// and take it out of `due`. The log start is the higher of a fresh
    /// ListOffsets answer and the one the depth thread last read; a refused
    /// or failed read counts as no answer.
    fn skip_deleted(&self, tp: &Tp, due: &mut BTreeMap<i64, Receipt>) {
        let listed = match self.list_start(tp) {
            Ok(offset) => Some(offset),
            Err(error) => {
                self.on_error(
                    &format!(
                        "reading the log start of `{}` partition {}",
                        tp.topic, tp.partition
                    ),
                    &error,
                );
                None
            }
        };
        let mut st = self.core.lock();
        let Some(log_start) = listed.max(st.log_starts.get(tp).copied()) else {
            return;
        };
        let below: Vec<(i64, Receipt)> = due.range(..log_start).map(|(&o, &r)| (o, r)).collect();
        let (Some(&(first, _)), Some(&(last, _))) = (below.first(), below.last()) else {
            return;
        };
        let mut units = 0u64;
        for (offset, receipt) in below {
            due.remove(&offset);
            // INV-1 exemption: the unit's offset is finished and the unit was
            // never read. Retention deleted its message while it was parked,
            // so no worker can read it. Counted in
            // `spate_kafka_feed_offsets_skipped_total`.
            if skip(&mut st, tp, offset, receipt) {
                units += 1;
            }
        }
        drop(st);
        if units > 0 {
            let metrics = self.core.event_metrics();
            events::parked_skipped(
                metrics.as_deref(),
                self.core.topics(),
                tp,
                units,
                (first, last),
                log_start,
            );
        }
    }

    fn list_start(&self, tp: &Tp) -> KafkaResult<i64> {
        list_offset(
            self.consumer.client(),
            &tp.topic,
            tp.partition,
            Offset::Beginning,
            self.request,
        )
    }

    /// Read `tp` from the lowest offset of `due` until a message at or past
    /// its highest, and return each unit of `due` read to the gate, taking
    /// it out of `due`. Returns how the read ended and how many units it
    /// returned.
    fn read_back(
        &mut self,
        tp: &Tp,
        due: &mut BTreeMap<i64, Receipt>,
        started: std::time::Instant,
    ) -> (End, usize) {
        let (Some(&first), Some(&last)) = (due.keys().next(), due.keys().next_back()) else {
            return (End::Read, 0);
        };
        let mut tpl = TopicPartitionList::new();
        let assigned = tpl
            .add_partition_offset(&tp.topic, tp.partition, Offset::Offset(first))
            .and_then(|()| self.consumer.assign(&tpl));
        if let Err(error) = assigned {
            self.on_error(
                &format!(
                    "assigning `{}` partition {} to read back parked units",
                    tp.topic, tp.partition
                ),
                &error,
            );
            return (End::Read, 0);
        }
        let mut returned = 0;
        let end = loop {
            self.check_leaders();
            if self.core.stopped() || self.core.latched() {
                break End::Ended;
            }
            if self.core.clock().now().saturating_duration_since(started) >= self.delivery_timeout {
                break End::TimedOut;
            }
            if !self.core.lock().parked.holds_any(tp, due) {
                // Revoked or read again by the group member since.
                due.clear();
                break End::Read;
            }
            match self.consumer.poll(POLL_TIMEOUT) {
                None => {}
                Some(Ok(message)) => {
                    let offset = message.offset();
                    if let Some(receipt) = due.remove(&offset)
                        && self.give_back(tp, receipt, &message)
                    {
                        returned += 1;
                    }
                    if offset >= last {
                        break End::Read;
                    }
                }
                Some(Err(error)) => super::attempt::poll_failed(
                    &self.core,
                    &self.consumer,
                    "the refetch reader's poll",
                    &error,
                    &self.topics_read(),
                ),
            }
        };
        if let Err(error) = self.consumer.unassign() {
            self.on_error(
                &format!("unassigning `{}` partition {}", tp.topic, tp.partition),
                &error,
            );
        }
        (end, returned)
    }

    /// Return the unit `message` holds to the gate under `receipt`, if it
    /// is still parked under it and the receipt is still held.
    fn give_back(&self, tp: &Tp, receipt: Receipt, message: &BorrowedMessage<'_>) -> bool {
        let Read::Unit { unit, identity } = read_message(message, self.core.topics()) else {
            return false;
        };
        let mut st = self.core.lock();
        if !st.parked.take(tp, message.offset(), receipt) || st.tracker.held(receipt).is_none() {
            return false;
        }
        st.gating.push_back(Gating {
            receipt,
            unit,
            identity,
        });
        self.core.gate_wake.notify_all();
        true
    }

    /// The topics this thread reads parked units back from.
    fn topics_read(&self) -> [&Arc<str>; 2] {
        let topics = self.core.topics();
        [&topics.work, &topics.retry]
    }

    /// Latch the feed on a Fatal `error`, and log any other, met while
    /// `doing`, as in "reading the log start of `units` partition 0". An
    /// unknown topic goes to [`Core::unknown_topic`], which latches while this
    /// worker owns the partition of a parked unit.
    fn on_error(&self, doing: &str, error: &KafkaError) {
        let failed = format!("the refetch reader failed while {doing}");
        if super::unknown_topic(error) {
            let failed =
                FeedError::new(FeedErrorKind::Retryable, failed).with_source(error.clone());
            self.core.unknown_topic(failed, &self.topics_read());
        } else if crate::error::classify_kafka_error(error, true) == ErrorClass::Fatal {
            self.core.latch_error(
                FeedError::new(FeedErrorKind::Fatal, failed).with_source(error.clone()),
            );
        } else {
            tracing::warn!(error = %spate_core::error::chain(error), "{failed}");
        }
    }
}

/// Finish the parked unit at `offset` of `tp` under `receipt` as skipped:
/// take it out of the parked set and finish its offset. Returns whether it
/// was still parked under a held receipt.
fn skip(st: &mut State, tp: &Tp, offset: i64, receipt: Receipt) -> bool {
    st.parked.take(tp, offset, receipt) && st.tracker.acknowledge(receipt)
}
