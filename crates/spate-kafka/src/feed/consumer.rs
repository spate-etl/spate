//! The feed's consumer thread, one of its four: it polls the group
//! member, hands each unit to the gate, answers rebalances, pauses when the
//! feed holds as many units as it buffers, commits, and sends again the
//! writes that failed.
//!
//! # Rebalances
//!
//! The consumer context defers each assignment and revocation to this
//! thread, as the source's does.
//!
//! - **Assignment.** The thread reads the committed offsets, assigns at a
//!   concrete start offset for every partition (earliest where none is
//!   committed), and takes the partitions into the tracker under a new
//!   generation. With concrete offsets the fetchers start before `assign`
//!   returns, out of the window where a later pause or resume can lose a
//!   fetcher's start
//!   ([librdkafka#5591](https://github.com/confluentinc/librdkafka/issues/5591)).
//!   When the committed-offset read fails or times out, the start offset
//!   is left for librdkafka to resolve, and that window stays open.
//!   Before `assign`, the thread pauses each partition it will seek to its
//!   commit, and every partition when the feed is held, so none fetches a
//!   batch that the seek or the pause then discards. It resumes a sought
//!   partition once its seek is accepted, unless the feed is held.
//! - **Revocation.** The thread takes the partitions out of the tracker,
//!   drops their buffered units, commits each partition up to its first
//!   unfinished offset, resumes any it paused, and unassigns.
//! - **Repair.** When the group left partitions without an owner, the thread
//!   leaves the group and joins again, as the `coverage` module describes. It
//!   commits on the revocation, as for any other.
//! - **Rebalance error.** The context has already unassigned. The thread
//!   gives up every partition with nothing committed, and the units read
//!   since the last commit are delivered again.
//!
//! # Commits
//!
//! Every commit is made from this thread, and no two are ever in flight: a
//! lower commit point, after the fetch position moved back, cannot be
//! overtaken by an earlier, higher one that librdkafka retried. The thread
//! waits for a commit's answer up to the group-call bound, a quarter of
//! `max.poll.interval.ms` and at most 10 s, since librdkafka waits for it with
//! no bound while the coordinator is silent or slower than
//! `socket.timeout.ms`. A commit left unanswered counts as failed and is held,
//! and no other is sent until the group answers it:
//!
//! - A periodic commit checks the held commit without waiting, so the thread
//!   goes on polling. Once the feed stops, its wait for its own answer ends,
//!   and the commit is held.
//! - A revocation waits for it, and then for its own commit, within one bound,
//!   and no later than the close's deadline while the feed closes. When it
//!   stays unanswered, the revocation commits nothing, and the next owner
//!   reads the revoked partitions from their last commit.
//! - The last commit waits for it, and then for its own, until the close's
//!   deadline, at most one bound away. When one stays unanswered, the
//!   consumer leaves the group on a thread of its own, since its close waits
//!   for every outstanding commit, and the feed's drop waits for that thread
//!   until the deadline at most.
//!
//! The tracker lock is never held across a commit or any other broker call.
//!
//! A transaction marker takes an offset and is never delivered, and under
//! `read_committed` the consumer skips an aborted transaction's records the
//! same way. librdkafka moves the position past them while this thread polls.
//! Before each commit but a revocation's, the thread reads every owned
//! partition's position, which makes no broker call, and raises the partition's
//! next offset to it. A record moves the position when it is popped, and this
//! thread records the delivery before it reads a position, so the offsets from
//! the last delivery up to the position hold no record. The commit point stays
//! capped at the first unfinished offset. The consumer stays at
//! `read_committed`, so a position cannot pass an open transaction.
//!
//! Once the feed stops receiving, the thread keeps every owned partition
//! paused, and pauses each partition an assignment gives it, while it goes
//! on polling and committing. When the feed closes, or drops without a
//! close, the thread waits for the writes in flight, commits each partition
//! up to its first unfinished offset, and then the consumer leaves the
//! group.
//!
//! Once the feed latches a Fatal error, the thread commits nothing more and
//! ends, and the consumer leaves the group. The next owner of each
//! partition reads it again from the last commit.

use super::attempt::{ORIGIN_HEADER_C, PublishId};
use super::depth::listed_partitions;
use super::events::{self, Cause};
use super::inflight::Point;
use super::inflight::{Position, Tp};
use super::leader::LeaderCheck;
use super::write::{
    self, Destination, Finish, Move, OutHeaders, Outgoing, Producer, Tombstone, Write,
};
use super::{Closing, Core, Gating, LatchOnPanic, State, Topics};
use crate::client::{
    CLOSE_WAIT, PendingCommit, check_assignment, close_in_background, create_partitions, epoch_of,
    last_header, member_id, message_epoch, read_committed, read_position, send_commit, set_epoch,
};
use crate::context::{Intent, SourceContext};
#[cfg(test)]
use crate::epoch::SeekWith;
use crate::epoch::{
    RETRY_SEEK_WAIT, Validating, ends_to_read, log_first_below, plan_starts, read_ends, seek_starts,
};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{BorrowedHeaders, BorrowedMessage, Message, OwnedHeaders};
use rdkafka::producer::Producer as _;
use rdkafka::{Offset, TopicPartitionList};
use spate_core::error::ErrorClass;
use spate_core::feed::{FeedError, FeedErrorKind, Unit};
use std::collections::BTreeSet;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// How often finished offsets are committed.
pub(crate) const COMMIT_INTERVAL: Duration = Duration::from_secs(1);

/// How librdkafka's text begins when a broker refuses the lookup of the offset
/// a partition starts at.
const START_LOOKUP: &str = "Failed to query logical offset";

/// The longest one poll waits for a message.
pub(crate) const POLL_TIMEOUT: Duration = Duration::from_millis(100);

/// Messages taken per pass before the thread serves rebalances, pauses and
/// commits.
pub(crate) const POLL_BATCH: usize = 64;

/// How long a feed dropped without a close waits for its writes in flight
/// before its last commit.
pub(crate) const STOP_SETTLE: Duration = Duration::from_secs(1);

/// The consumer thread's own state.
pub(crate) struct Driver {
    pub(crate) core: Arc<Core>,
    /// Declared before the consumer, so a consumer close that never returns
    /// does not hold this producer clone, and with it the feed's producer.
    producer: Producer,
    pub(crate) consumer: Member,
    /// The partitions this thread paused, and only those: a resume never
    /// touches a partition it did not pause.
    pub(crate) paused: BTreeSet<Tp>,
    /// The bound on each blocking group call.
    pub(crate) call_bound: Duration,
    /// How long a stop without a close waits for the writes in flight:
    /// [`STOP_SETTLE`], unless a test sets its own.
    pub(crate) stop_settle: Duration,
    /// The partitions whose seek to their commit librdkafka refused. Each is
    /// paused, apart from [`paused`](Self::paused), until a seek is accepted.
    pub(crate) validating: Validating<Tp>,
    /// Answers each seek in place of the consumer, for a test.
    #[cfg(test)]
    pub(crate) seek_with: Option<SeekWith>,
    /// Called before each call that reads end offsets or seeks, for a test.
    #[cfg(test)]
    pub(crate) on_call: Option<Box<dyn FnMut(Wait) + Send>>,
    /// Follows the owned partitions for one left off its leader.
    leaders: LeaderCheck,
    assigned_once: bool,
    last_commit: Instant,
    /// Each wait of the stop path and for a commit's answer, for a test to
    /// read.
    #[cfg(test)]
    pub(crate) waits: Arc<std::sync::Mutex<Vec<Wait>>>,
}

/// A wait on the consumer thread, and its budget.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wait {
    /// For the held commit.
    Held(Duration),
    /// For a commit just sent.
    Sent(Duration),
    /// A commit's wait the feed's stop ended.
    Stopped,
    /// A commit's wait the close cut to what is left of it.
    Capped(Duration),
    /// For the writes in flight before the last commit.
    Flush(Duration),
    /// For the consumer's close, as the drop hands a close held by an
    /// unanswered commit to a thread of its own.
    Leave(Duration),
    /// For the consumer's close, as a feed that latched hands it to a thread
    /// of its own.
    Handoff(Duration),
    /// For the end offsets of an assignment's partitions with an epoch.
    Ends(Duration),
    /// For a seek to the committed offsets.
    Seek(Duration),
    /// For a topic's metadata before the thread joins the group again.
    Topic(Duration),
    /// None: the thread leaves the group and joins again.
    Rejoin,
}

/// How a wait for the group's answer to a commit treats the feed's stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnStop {
    /// The wait ends, and the commit is held for the last commit to wait for.
    End,
    /// A close cuts the wait to the close's deadline.
    CapAtClose,
    /// The stop leaves the wait alone: the last commit runs after it.
    Ignore,
}

/// What a wait for the group's answer to a commit came to.
enum Answer {
    Came(KafkaResult<()>),
    None,
    Stopped,
}

/// A start list for `assign`, the partitions to seek to their commit, and
/// each partition with the committed offset and epoch its reads start at.
type Starts = (
    TopicPartitionList,
    TopicPartitionList,
    Vec<(Tp, Option<i64>, i32)>,
);

/// The feed's group member: its consumer, and the commit the group has not
/// answered.
pub(crate) struct Member {
    /// Taken only by the drop, to close off this thread.
    consumer: Option<Arc<BaseConsumer<SourceContext>>>,
    pub(crate) held: Option<PendingCommit<SourceContext>>,
    /// How long the drop waits for a close held by an unanswered commit.
    close_wait: Duration,
    #[cfg(test)]
    waits: Arc<std::sync::Mutex<Vec<Wait>>>,
}

impl Deref for Member {
    type Target = BaseConsumer<SourceContext>;

    fn deref(&self) -> &Self::Target {
        self.client()
    }
}

impl Member {
    fn client(&self) -> &Arc<BaseConsumer<SourceContext>> {
        self.consumer
            .as_ref()
            .expect("only the drop takes the consumer")
    }
}

impl Driver {
    pub(crate) fn new(
        core: Arc<Core>,
        consumer: BaseConsumer<SourceContext>,
        producer: Producer,
        call_bound: Duration,
        fetch_limit: Duration,
    ) -> Driver {
        let core_now = core.clock().now();
        let leaders = LeaderCheck::consumer(&core, fetch_limit);
        #[cfg(test)]
        let waits: Arc<std::sync::Mutex<Vec<Wait>>> = Arc::default();
        Driver {
            core,
            consumer: Member {
                consumer: Some(Arc::new(consumer)),
                held: None,
                close_wait: call_bound,
                #[cfg(test)]
                waits: Arc::clone(&waits),
            },
            producer,
            paused: BTreeSet::new(),
            call_bound,
            stop_settle: STOP_SETTLE,
            validating: Validating::new(call_bound),
            #[cfg(test)]
            seek_with: None,
            #[cfg(test)]
            on_call: None,
            leaders,
            assigned_once: false,
            last_commit: core_now,
            #[cfg(test)]
            waits,
        }
    }

    /// Commit the finished offsets once [`COMMIT_INTERVAL`] has passed on the
    /// feed's clock since the last periodic, stop or close commit. `true`
    /// when the interval had passed.
    pub(crate) fn commit_if_due(&mut self) -> bool {
        let since = self
            .core
            .clock()
            .now()
            .saturating_duration_since(self.last_commit);
        if since < COMMIT_INTERVAL {
            return false;
        }
        self.commit_finished("periodic");
        true
    }
}

/// Run the consumer thread until the feed is closed, dropped or latches,
/// then make its last commit, leave the group, and settle the close.
pub(crate) fn run(mut d: Driver) {
    let core = Arc::clone(&d.core);
    let _guard = LatchOnPanic {
        core: Arc::clone(&core),
        thread: "consumer",
    };
    while !d.core.stopped() && !d.core.latched() {
        d.resend_due();
        d.poll();
        d.serve_intents();
        d.repair();
        d.validate();
        d.publish_stats();
        d.backpressure();
        d.commit_if_due();
    }
    let close = core.lock().close.take();
    let flushed = if core.latched() {
        true
    } else {
        let wait = close.as_ref().map_or(d.stop_settle, |c| d.flush_wait(c));
        #[cfg(test)]
        d.waits.lock().expect("waits lock").push(Wait::Flush(wait));
        // A tombstone queued once its dead-letter write was confirmed goes
        // out with the flush, so the last commit can pass its unit.
        d.resend_due();
        // Confirmed tombstones finish their offsets before the last commit.
        // The flush polls the producer from this thread, beside the
        // producer's own poll thread, and each report or error event is
        // taken by one of the two.
        flush_writes(&core, &d.producer, wait)
    };
    let until = d.last_deadline(close.as_ref());
    let what = if close.is_some() {
        "on close"
    } else {
        "on stop"
    };
    let committed = d.commit_until(what, until, until, OnStop::Ignore);
    d.consumer.close_wait = until.saturating_duration_since(core.clock().now());
    // The consumer leaves the group as it drops, before the close settles,
    // so a confirmed close means this worker no longer holds its partitions.
    // After a fatal error librdkafka's group can run on and the drop wait
    // with no bound, so a close can then settle before the consumer leaves.
    // The client can hold a fatal error the feed has not latched, as one
    // raised on the last commit after the loop ended.
    if !core.latched() && (*d.consumer).client().fatal_error().is_none() {
        drop(d);
    } else {
        let topic = Arc::clone(&core.topics().work);
        let wait = if close.is_some() {
            CLOSE_WAIT.min(d.budget(until))
        } else {
            CLOSE_WAIT
        };
        #[cfg(test)]
        d.waits
            .lock()
            .expect("waits lock")
            .push(Wait::Handoff(wait));
        if !close_in_background(d, wait) {
            tracing::warn!(%topic, "the feed's consumer has not closed; it closes in the background");
        }
    }
    if let Some(close) = close {
        settle_close(&core, close, flushed, committed);
    }
}

/// Whether `producer`'s writes settle within `wait`. A gate fence still in
/// flight at the end is not counted, since it finishes no unit.
pub(crate) fn flush_writes(core: &Core, producer: &Producer, wait: Duration) -> bool {
    if producer.flush(wait).is_ok() {
        return true;
    }
    // Read before the fences: no fence is counted once the feed is stopping,
    // so one settled between the reads can only make this answer `false`.
    let queued = producer.in_flight_count();
    let fences = core.fences.load(Ordering::Acquire);
    usize::try_from(queued).is_ok_and(|queued| queued <= fences)
}

/// How long a close given `within` waits for the feed's writes in flight:
/// half of it, so the commit and the leave keep the other half.
pub(crate) fn close_flush(within: Duration) -> Duration {
    within / 2
}

/// Settle `close` once the consumer has left, or its leave runs on a thread of
/// its own behind an unanswered commit: rejected with the latched error if the
/// feed latched, `Retryable` if [`flush_writes`] found writes still in flight
/// or the last commit failed, and confirmed otherwise.
fn settle_close(core: &Core, close: Closing, flushed: bool, committed: bool) {
    if let Some(fatal) = core.lock().signal.latched().cloned() {
        close.confirmer.reject(fatal);
    } else if !flushed {
        close.confirmer.reject(FeedError::new(
            FeedErrorKind::Retryable,
            "the Kafka feed closed with writes still in flight; the units they would have \
             finished are delivered again",
        ));
    } else if !committed {
        close.confirmer.reject(FeedError::new(
            FeedErrorKind::Retryable,
            "the Kafka feed's last commit failed; the units it would have committed are \
             delivered again",
        ));
    } else {
        close.confirmer.confirm();
    }
}

impl Driver {
    /// Send the writes whose backoff has passed.
    fn resend_due(&mut self) {
        let now = self.core.clock().now();
        let due = take_due(&mut self.core.lock(), now);
        for w in due {
            write::send(&self.core, &self.producer, Box::new(w));
        }
    }

    /// Take up to a batch of messages, stopping early when a rebalance
    /// needs serving.
    pub(crate) fn poll(&mut self) {
        for i in 0..POLL_BATCH {
            let timeout = if i == 0 { POLL_TIMEOUT } else { Duration::ZERO };
            match self.consumer.poll(timeout) {
                None => break,
                Some(Ok(message)) => self.on_message(&message),
                Some(Err(error)) => {
                    self.on_error(&error);
                    break;
                }
            }
            if !self
                .consumer
                .context()
                .intents
                .lock()
                .expect("intent lock")
                .is_empty()
            {
                break;
            }
        }
    }

    fn on_message(&self, message: &BorrowedMessage<'_>) {
        let tp = Tp::new(&self.core.topics().of(message.topic()), message.partition());
        let offset = message.offset();
        if offset == i64::MAX {
            // The commit past a message is one above its offset, and none
            // exists above this one.
            self.core.latch(&format!(
                "`{}` partition {}: the broker returned a message at offset {}, the top of the \
                 offset range, which leaves no position to commit past it",
                message.topic(),
                message.partition(),
                i64::MAX
            ));
            return;
        }
        let read = read_message(message, self.core.topics());
        let dead_letter = {
            let mut st = self.core.lock();
            let replaced = st.tracker.replace_copies(&tp, offset);
            st.forget(&replaced);
            let Some(receipt) = st.tracker.deliver_at(&tp, offset, message_epoch(message)) else {
                // Read after its partition was given up; the next owner
                // reads it again.
                return;
            };
            if let Some((committed, first)) = st.tracker.first_read_below_start(&tp) {
                log_first_below(&tp.topic, tp.partition, committed, first);
            }
            match read {
                Read::Unit { unit, identity } => {
                    st.gating.push_back(Gating {
                        receipt,
                        unit,
                        identity,
                    });
                    // Under the state lock the gate checks `gating` under.
                    self.core.gate_wake.notify_one();
                    None
                }
                Read::NoUnit(outgoing) => {
                    let position = st
                        .tracker
                        .release(receipt)
                        .expect("a receipt minted under the lock is current");
                    Some(no_unit_move(&self.core, outgoing, position))
                }
            }
        };
        if let Some(moving) = dead_letter {
            tracing::warn!(
                topic = message.topic(),
                partition = message.partition(),
                offset,
                "a message names no unit; writing it to the dead-letter topic"
            );
            write::send(&self.core, &self.producer, Box::new(Write::Move(moving)));
        }
    }

    pub(crate) fn on_error(&self, error: &KafkaError) {
        let code = error.rdkafka_error_code();
        let text = code.and_then(|code| self.consumer.context().take_error(code));
        let unknown = super::unknown_topic(error);
        let (class, failed) = crate::error::poll_feed_error(
            "consumer poll",
            error,
            self.assigned_once && !unknown,
            text.as_deref(),
        );
        // Before the first assignment the client joins once it finds the
        // topics, so an unknown one is only a failed read.
        if self.assigned_once && unknown {
            let topics = self.core.topics();
            let refused_start = text.is_some_and(|t| t.starts_with(START_LOOKUP));
            // A partition that looks up its start reads the log from there.
            let read: &[_] = if refused_start {
                &[]
            } else {
                &[&topics.work, &topics.retry]
            };
            self.core.unknown_topic(failed, read);
        } else if class == ErrorClass::Fatal {
            self.core.latch_error(failed);
        } else {
            self.core.lock().signal.fail_soon(failed);
        }
    }

    /// Translate the consumer's latest statistics snapshot, if one arrived
    /// since the last turn, and stop the feed on an owned partition left off
    /// its leader. The owned set is copied under the state lock and read after
    /// it is released.
    pub(crate) fn publish_stats(&mut self) {
        let Some(stats) = self.consumer.context().take_stats() else {
            return;
        };
        let owned: Vec<Tp> = self.core.lock().tracker.owned().cloned().collect();
        self.core.publish_consumer_stats(&stats, &owned);
        let held = |topic: &Arc<str>, partition| {
            owned
                .iter()
                .any(|tp| tp.partition == partition && tp.topic == *topic)
        };
        if let Some(error) = self.leaders.stuck(&stats, held) {
            self.core.latch_running(error);
        }
    }

    /// Serve every rebalance the context recorded.
    pub(crate) fn serve_intents(&mut self) {
        loop {
            let intent = self
                .consumer
                .context()
                .intents
                .lock()
                .expect("intent lock")
                .pop_front();
            match intent {
                None => return,
                Some(Intent::Assign(tpl)) => self.assign(&tpl),
                Some(Intent::Revoke(tpl)) => self.revoke(&tpl),
                Some(Intent::Error(code)) => self.lose_all(code),
            }
        }
    }

    /// Leave the group and join it again when the depth thread asked for it
    /// under the current assignment, so that the group assigns again.
    ///
    /// The topics are read first. The join is made from this client's list of
    /// topics, and an old list can still miss the one the group missed. When a
    /// topic is not listed, nothing changes and the next check asks again.
    pub(crate) fn repair(&mut self) {
        {
            let mut st = self.core.lock();
            let generation = st.tracker.generation();
            if !st.coverage.take_repair(generation) {
                return;
            }
        }
        let core = Arc::clone(&self.core);
        let topics = core.topics();
        let until = self.deadline(self.call_bound);
        for topic in [&topics.work, &topics.retry] {
            // Each read blocks until its answer or the deadline (#2056).
            if self.ending() {
                return;
            }
            #[cfg(test)]
            self.called(Wait::Topic(self.budget(until)));
            if let Err(e) = listed_partitions(&self.consumer, topic, self.budget(until)) {
                tracing::debug!(
                    error = %spate_core::error::chain(&e),
                    "the Kafka feed does not join its group again yet"
                );
                return;
            }
        }
        if self.ending() {
            return;
        }
        #[cfg(test)]
        self.called(Wait::Rejoin);
        tracing::info!("the Kafka feed leaves its group and joins it again");
        self.consumer.unsubscribe();
        if let Err(e) = self.consumer.subscribe(&[&*topics.work, &*topics.retry]) {
            core.latch_running(
                FeedError::new(FeedErrorKind::Fatal, "joining the group again").with_source(e),
            );
        }
    }

    /// Whether the feed has stopped receiving, or is closed or dropped.
    fn ending(&self) -> bool {
        self.core.lock().stopping || self.core.stopped()
    }

    fn tps(&self, tpl: &TopicPartitionList) -> Vec<Tp> {
        tpl.elements()
            .iter()
            .map(|e| Tp::new(&self.core.topics().of(e.topic()), e.partition()))
            .collect()
    }

    fn assign(&mut self, tpl: &TopicPartitionList) {
        // Ahead of the lookup and the assign, which would fetch whatever topic
        // the group named, and of `tps`.
        let topics = self.core.topics();
        let names = [&*topics.work, &*topics.retry];
        if let Err(refused) = check_assignment(tpl, &names) {
            self.core.latch(&refused.reason(&names));
            return;
        }
        // The committed read, the end read and the seek share one bound, so
        // the thread is away from its stop for at most one group call.
        let until = self.deadline(self.call_bound);
        let (start, seek, started) = if tpl.count() == 0 {
            (tpl.clone(), TopicPartitionList::new(), Vec::new())
        } else {
            self.start_positions(tpl, until)
        };
        let held = {
            let mut st = self.core.lock();
            st.stopping || st.buffer_full()
        };
        // Paused before `assign`, a partition fetches nothing that a later
        // pause or seek discards. A held feed pauses every partition, as
        // `backpressure` would. Otherwise only the partitions to be sought
        // are paused: a pause and resume of a partition waiting on its listed
        // start costs it a retry.
        let early = if held { start.clone() } else { seek.clone() };
        let sought = if held { Vec::new() } else { self.tps(&seek) };
        self.pause_before_assign(&early, held);
        // Accepted even when empty: under deferred completion the
        // rebalance stays in progress until `assign` is called.
        if let Err(e) = self.consumer.assign(&start) {
            self.core.latch_error(
                FeedError::new(FeedErrorKind::Fatal, "accepting an assignment").with_source(e),
            );
            return;
        }
        self.assigned_once = true;
        let tps: Vec<Tp> = started.iter().map(|(tp, _, _)| tp.clone()).collect();
        let targets: Vec<(Tp, i64, i32)> = self
            .tps(&seek)
            .into_iter()
            .zip(seek.elements())
            .filter_map(|(tp, e)| match e.offset() {
                Offset::Offset(offset) => {
                    let epoch = epoch_of(&seek, e.topic(), e.partition());
                    Some((tp, offset, epoch))
                }
                _ => None,
            })
            .collect();
        let budget = self.budget(until);
        let refused = seek_starts(seek, budget, |list, budget| self.seek(list, budget));
        let unread: Vec<Tp> = self
            .tps(&start)
            .into_iter()
            .zip(start.elements())
            .filter(|(_, e)| matches!(e.offset(), Offset::Stored | Offset::Invalid))
            .map(|(tp, _)| tp)
            .collect();
        let now = self.core.clock().now();
        for (tp, offset, epoch) in targets {
            if named_in(&refused, &tp) {
                self.validating.refused(tp, offset, epoch, now);
            }
        }
        let member = member_id(&self.consumer);
        let owned = {
            let mut st = self.core.lock();
            st.tracker.assign_from(started);
            for tp in &unread {
                st.tracker.start_unread(tp);
            }
            st.coverage.assigned(self.core.clock().now(), member);
            st.tracker.owned().cloned().collect::<Vec<_>>()
        };
        // Released here, never on the revoke: an eager rebalance revokes
        // everything before handing most of it back.
        self.core.release_consumer_partitions(&owned);
        // A partition still waiting for its seek stays paused.
        let resume: Vec<Tp> = sought
            .into_iter()
            .filter(|tp| !self.validating.contains(tp))
            .collect();
        self.resume(&resume);
        tracing::info!(
            partitions = tps.len(),
            "the Kafka feed accepted an assignment"
        );
    }

    /// `tpl` with a concrete start offset for each partition: its committed
    /// offset, the earliest where none is committed, or the log start where
    /// the commit carries an epoch and is above the partition's end. A
    /// partition whose lookup failed keeps `Offset::Stored`, which librdkafka
    /// resolves.
    ///
    /// Returns the start list, the partitions to seek to their commit and
    /// epoch, and each partition with the committed offset and epoch its
    /// reads start at. Every read here ends by `until`.
    fn start_positions(&mut self, tpl: &TopicPartitionList, until: Instant) -> Starts {
        let unread = |tpl: &TopicPartitionList| {
            let started = self.tps(tpl).into_iter().map(|tp| (tp, None, -1)).collect();
            (tpl.clone(), TopicPartitionList::new(), started)
        };
        let budget = self.budget(until);
        let Some(mut committed) = read_committed(&self.consumer, tpl, budget) else {
            // INV-1 exemption: librdkafka starts from the commit unchecked.
            // It checks a start only on a seek with the commit's epoch, and
            // no lookup returned an epoch to seek with. If the log was
            // truncated below the commit, the units written since at the
            // reused offsets are never read. Nothing counts them.
            return unread(tpl);
        };
        for mut elem in committed.elements() {
            // INV-1 exemption: a partition with an error here starts as for a
            // lookup that fails whole, above.
            if let Some(start) =
                crate::source::start_offset(elem.error(), elem.offset(), Offset::Beginning)
            {
                let _ = elem.set_offset(start);
            }
        }
        let started = self
            .tps(&committed)
            .into_iter()
            .zip(committed.elements())
            .map(|(tp, e)| match e.offset() {
                Offset::Offset(offset) => {
                    let epoch = epoch_of(&committed, e.topic(), e.partition());
                    (tp, Some(offset), epoch)
                }
                _ => (tp, None, -1),
            })
            .collect();
        let ends = ends_to_read(&committed);
        let ends = if ends.count() == 0 {
            None
        } else {
            let budget = self.budget(until);
            #[cfg(test)]
            self.called(Wait::Ends(budget));
            read_ends(Consumer::client(&*self.consumer), ends, budget)
        };
        let seek = plan_starts(&mut committed, ends.as_ref(), true);
        (committed, seek, started)
    }

    /// Seek through the consumer, or through [`seek_with`](Self::seek_with)
    /// under a test.
    fn seek(
        &mut self,
        list: TopicPartitionList,
        budget: Duration,
    ) -> KafkaResult<TopicPartitionList> {
        #[cfg(test)]
        self.called(Wait::Seek(budget));
        #[cfg(test)]
        if let Some(seek) = &mut self.seek_with {
            return seek(list, budget);
        }
        self.consumer.seek_partitions(list, budget)
    }

    /// Record a call for a test, and hand it to [`on_call`](Self::on_call).
    #[cfg(test)]
    fn called(&mut self, wait: Wait) {
        self.waits.lock().expect("waits lock").push(wait);
        if let Some(on_call) = &mut self.on_call {
            on_call(wait);
        }
    }

    /// Pause `tpl` ahead of its `assign`, recording the partitions in
    /// [`paused`](Self::paused) when `held`.
    ///
    /// A partition whose seek is refused relies on this pause to read nothing
    /// until a seek is accepted. The pause skips no partition:
    /// [`create_partitions`] makes the client's object for each one, and
    /// librdkafka keeps that object, and the pause set on it, through the
    /// `assign`.
    fn pause_before_assign(&mut self, tpl: &TopicPartitionList, held: bool) {
        if tpl.count() == 0 {
            return;
        }
        create_partitions(&self.consumer, tpl);
        match self.consumer.pause(tpl) {
            Ok(()) if held => {
                let paused = self.tps(tpl);
                self.paused.extend(paused);
            }
            Ok(()) => {}
            Err(e) => tracing::warn!(
                error = %e,
                "pausing partitions before accepting their assignment failed; a fetch that \
                 completes before their seek or pause is made again"
            ),
        }
    }

    /// Seek each partition in [`validating`](Self::validating) again. One
    /// whose seek is accepted is resumed, unless the feed holds it paused.
    pub(crate) fn validate(&mut self) {
        if self.validating.is_empty() {
            return;
        }
        let name = |tp: &Tp| (tp.topic.to_string(), tp.partition);
        let list = self.validating.seek_list(name);
        let refused = seek_starts(list, RETRY_SEEK_WAIT, |list, budget| {
            self.seek(list, budget)
        });
        let now = self.core.clock().now();
        let accepted = self.validating.settle(&refused, name, now);
        if accepted.is_empty() {
            return;
        }
        let hold = {
            let mut st = self.core.lock();
            st.stopping || st.buffer_full()
        };
        if hold {
            self.paused.extend(accepted);
        } else {
            let resume: Vec<Tp> = accepted
                .into_iter()
                .filter(|tp| !self.paused.contains(tp))
                .collect();
            self.resume(&resume);
        }
    }

    fn revoke(&mut self, tpl: &TopicPartitionList) {
        let tps = self.tps(tpl);
        let until = self.deadline(self.call_bound);
        let core = Arc::clone(&self.core);
        core.lock().coverage.revoked();
        commit_revoked(&core, &tps, |points| {
            // A latched feed commits nothing, as in `commit_finished`.
            if core.latched() {
                return;
            }
            if self.answered(until, OnStop::CapAtClose) {
                self.commit(points, "on revocation", until, OnStop::CapAtClose);
            } else {
                tracing::warn!(
                    partitions = points.len(),
                    "a commit the group has not answered holds back the revocation's; the next \
                     owner reads the revoked partitions from their last commit"
                );
            }
        });
        let paused: Vec<Tp> = tps
            .iter()
            .filter(|tp| {
                let validating = self.validating.remove(tp);
                self.paused.remove(tp) || validating
            })
            .cloned()
            .collect();
        // An application pause outlives the assignment, so a partition
        // paused here would stay paused when it is assigned again.
        self.resume(&paused);
        if let Err(e) = self.consumer.unassign() {
            tracing::warn!(error = %e, "unassign after a revocation failed");
        }
    }

    /// A rebalance error: the context already unassigned, so nothing can be
    /// committed.
    fn lose_all(&mut self, code: RDKafkaErrorCode) {
        {
            let mut st = self.core.lock();
            st.tracker.unassign_all();
            st.coverage.revoked();
            st.drop_unowned();
        }
        self.core.release_consumer_partitions(&[]);
        let mut paused: BTreeSet<Tp> = std::mem::take(&mut self.paused);
        paused.extend(self.validating.take_all());
        self.resume(&paused.into_iter().collect::<Vec<_>>());
        match crate::error::classify_consumer_error(code, self.assigned_once) {
            ErrorClass::Fatal => {
                self.core.latch_error(
                    FeedError::new(FeedErrorKind::Fatal, "rebalance error").with_source(code),
                );
            }
            _ => tracing::warn!(
                %code,
                "a rebalance error gave up every partition; units read since the last \
                 commit are delivered again"
            ),
        }
    }

    /// Pause every owned partition while the feed holds as many units as
    /// it buffers, those at the gate and those with their attempt write in
    /// flight included, or once it stops receiving, and resume what this
    /// thread paused once that count is down to half, unless it is
    /// stopping.
    pub(crate) fn backpressure(&mut self) {
        let (full, stopping, owned): (bool, bool, Vec<Tp>) = {
            let mut st = self.core.lock();
            (
                st.buffer_full(),
                st.stopping,
                st.tracker.owned().cloned().collect(),
            )
        };
        if stopping || full {
            let more: Vec<Tp> = owned
                .into_iter()
                .filter(|tp| !self.paused.contains(tp))
                .collect();
            if !more.is_empty() {
                self.pause(more);
            }
        } else if !self.paused.is_empty() {
            // A partition still waiting for its seek stays paused.
            let paused: Vec<Tp> = std::mem::take(&mut self.paused)
                .into_iter()
                .filter(|tp| !self.validating.contains(tp))
                .collect();
            self.resume(&paused);
        }
    }

    fn pause(&mut self, tps: Vec<Tp>) {
        match self.consumer.pause(&tpl_of(&tps)) {
            Ok(()) => self.paused.extend(tps),
            Err(e) => tracing::warn!(error = %e, "pausing the feed's partitions failed"),
        }
    }

    fn resume(&self, tps: &[Tp]) {
        if tps.is_empty() {
            return;
        }
        if let Err(e) = self.consumer.resume(&tpl_of(tps)) {
            tracing::warn!(error = %e, "resuming the feed's partitions failed");
        }
    }

    /// Commit the commit points that moved, waiting up to the group-call
    /// bound for the answer, and no longer once the feed stops. A held commit
    /// is checked without waiting, and while it is unanswered nothing is
    /// sent. `false` when the feed has latched, a commit is held, or the
    /// commit failed, and `true` when it succeeded or nothing moved. `what` names the commit in a failure's log
    /// line.
    pub(crate) fn commit_finished(&mut self, what: &str) -> bool {
        let now = self.core.clock().now();
        let until = self.deadline(self.call_bound);
        self.commit_until(what, now, until, OnStop::End)
    }

    /// [`commit_finished`](Self::commit_finished), waiting for a held commit
    /// until `held_until` and for this commit's answer until `until`.
    fn commit_until(
        &mut self,
        what: &str,
        held_until: Instant,
        until: Instant,
        on_stop: OnStop,
    ) -> bool {
        // After a `BadMessage` latch, librdkafka may have skipped an offset,
        // and a commit point could pass the unit there.
        if self.core.latched() {
            return false;
        }
        self.last_commit = self.core.clock().now();
        if !self.answered(held_until, on_stop) {
            return false;
        }
        retire_offsets(&self.core, |tp| {
            read_position(&self.consumer, &mut tpl_of(std::slice::from_ref(tp)))
        });
        retire_below_log_start(&self.core);
        let core = Arc::clone(&self.core);
        commit_moved(&core, |points| self.commit(points, what, until, on_stop))
    }

    /// How long a close's flush waits: until half of `within` past the
    /// close's start. An instant past the clock's range gets no wait, as in
    /// [`deadline`](Self::deadline), since the producer's flush panics on a
    /// wait it cannot add to the clock.
    fn flush_wait(&self, close: &Closing) -> Duration {
        close
            .since
            .checked_add(close_flush(close.within))
            .map_or(Duration::ZERO, |end| self.budget(end))
    }

    /// When the last commit and the consumer's close stop waiting for the
    /// group: the close's own deadline, at most one group-call bound away.
    fn last_deadline(&self, close: Option<&Closing>) -> Instant {
        let cap = self.deadline(self.call_bound);
        close
            .and_then(Closing::deadline)
            .map_or(cap, |end| end.min(cap))
    }

    /// `wait` from now on the feed's clock.
    fn deadline(&self, wait: Duration) -> Instant {
        let now = self.core.clock().now();
        now.checked_add(wait).unwrap_or(now)
    }

    /// What is left until `until` on the feed's clock.
    fn budget(&self, until: Instant) -> Duration {
        until.saturating_duration_since(self.core.clock().now())
    }

    /// `true` once no commit is held. A held commit's answer is waited for
    /// until `until`, and taken when it comes.
    fn answered(&mut self, until: Instant, on_stop: OnStop) -> bool {
        let Some(held) = &self.consumer.held else {
            return true;
        };
        #[cfg(test)]
        self.waits
            .lock()
            .expect("waits lock")
            .push(Wait::Held(self.budget(until)));
        let Answer::Came(answer) = self.await_answer(held, until, on_stop) else {
            return false;
        };
        self.consumer.held = None;
        match answer {
            Ok(()) | Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => {
                tracing::info!("the group answered the feed's held commit");
            }
            Err(e) => tracing::warn!(
                error = %e,
                "the group refused the feed's held commit; a later commit sends its offsets again"
            ),
        }
        true
    }

    /// Wait for the group's answer to `pending` until `until`, a slice of
    /// [`POLL_TIMEOUT`] at a time, so the wait hears the feed's stop as
    /// `on_stop` says. Each slice ends the wait at `until` on the feed's clock,
    /// or once the slices have spent the budget it started with.
    fn await_answer(
        &self,
        pending: &PendingCommit<SourceContext>,
        until: Instant,
        on_stop: OnStop,
    ) -> Answer {
        let mut left = self.budget(until);
        #[cfg(test)]
        let mut capped = false;
        loop {
            match on_stop {
                OnStop::End if self.core.stopped() => {
                    #[cfg(test)]
                    self.waits.lock().expect("waits lock").push(Wait::Stopped);
                    return Answer::Stopped;
                }
                OnStop::CapAtClose => {
                    let end = self.core.lock().close.as_ref().and_then(Closing::deadline);
                    if let Some(end) = end
                        && self.budget(end) < left
                    {
                        left = self.budget(end);
                        #[cfg(test)]
                        if !std::mem::replace(&mut capped, true) {
                            self.waits
                                .lock()
                                .expect("waits lock")
                                .push(Wait::Capped(left));
                        }
                    }
                }
                OnStop::End | OnStop::Ignore => {}
            }
            left = left.min(self.budget(until));
            let slice = left.min(POLL_TIMEOUT);
            if let Some(answer) = pending.poll(slice) {
                return Answer::Came(answer);
            }
            left = left.saturating_sub(slice);
            if left.is_zero() {
                return Answer::None;
            }
        }
    }

    /// Commit `points` and wait until `until` for the group's answer. `false`
    /// when the commit failed, which is logged and never fatal, or went
    /// unanswered or was cut short by the stop, in which case it is held.
    fn commit(
        &mut self,
        points: &[(Tp, Point)],
        what: &str,
        until: Instant,
        on_stop: OnStop,
    ) -> bool {
        let mut tpl = TopicPartitionList::new();
        for (tp, point) in points {
            if let Err(e) =
                tpl.add_partition_offset(&tp.topic, tp.partition, Offset::Offset(point.offset))
            {
                tracing::warn!(error = %e, "building a commit failed");
                return false;
            }
            set_epoch(&mut tpl, &tp.topic, tp.partition, point.epoch);
        }
        let sent = match send_commit(self.consumer.client(), Some(&tpl)) {
            Ok(sent) => sent,
            Err(e) => {
                tracing::warn!(error = %e, commit = what, "committing the feed's offsets failed");
                return false;
            }
        };
        #[cfg(test)]
        self.waits
            .lock()
            .expect("waits lock")
            .push(Wait::Sent(self.budget(until)));
        match self.await_answer(&sent, until, on_stop) {
            Answer::Came(Ok(()) | Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset))) => {
                true
            }
            Answer::Came(Err(e)) => {
                tracing::warn!(error = %e, commit = what, "committing the feed's offsets failed");
                false
            }
            Answer::Stopped => {
                tracing::debug!(
                    commit = what,
                    "the feed is stopping; its last commit waits for the group's answer to this one"
                );
                self.consumer.held = Some(sent);
                false
            }
            Answer::None => {
                tracing::warn!(
                    commit = what,
                    partitions = points.len(),
                    "the group has not answered the feed's commit; no other is sent until it does"
                );
                self.consumer.held = Some(sent);
                false
            }
        }
    }
}

/// Leaves the group as the consumer drops, on a normal stop and on a panic
/// alike: without `closing` set, the consumer's close waits on a final
/// revocation that no poll of this thread will serve. With a commit held, the
/// close waits for it with no bound, so it runs off this thread.
impl Drop for Member {
    fn drop(&mut self) {
        let context = self.context();
        // The context completes the final revocation inline from here on.
        context.closing.store(true, Ordering::Release);
        // A revocation queued since the last poll is completed here, while the
        // group can still answer. Left for the consumer's close, it is served
        // after a member with no partitions has left the group, and with the
        // coordinator lost its `unassign` then never returns. Unsubscribed
        // first, the member leaves the group once that `unassign` is done,
        // where it would rejoin and hold the close's leave behind its join.
        self.unsubscribe();
        crate::client::serve_queued(self);
        // A panic under the lock leaves the queue's contents unknown, so a
        // poisoned lock reads as a deferred revocation. Under the feed's eager
        // assignment an unassign with nothing pending costs nothing, and a
        // lost assignment's revocation left unanswered holds the close.
        let deferred_revoke = context
            .intents
            .lock()
            .map(|q| q.iter().any(|i| matches!(i, Intent::Revoke(_))))
            .unwrap_or(true);
        if deferred_revoke && let Err(e) = self.unassign() {
            tracing::warn!(error = %e, "unassign while the feed stops failed");
        }
        let Some(held) = self.held.take() else {
            return;
        };
        let wait = self.close_wait;
        #[cfg(test)]
        self.waits
            .lock()
            .expect("waits lock")
            .push(Wait::Leave(wait));
        if !close_in_background((held, self.consumer.take()), wait) {
            tracing::warn!(
                "the group has not answered the feed's commit; its consumer leaves the group \
                 in the background"
            );
        }
    }
}

/// Take the writes due at `now` out of `st`'s resend queue. A move or a
/// tombstone whose partition was given up since is dropped: its offset was
/// not committed past, so the next owner reads the unit again and a resend
/// would only add a copy. An attempt write whose receipt is no longer held
/// is dropped for the same reason, and gives back its slot.
pub(crate) fn take_due(st: &mut State, now: Instant) -> Vec<Write> {
    if st.resends.is_empty() {
        return Vec::new();
    }
    let (due, later): (Vec<_>, Vec<_>) = std::mem::take(&mut st.resends)
        .into_iter()
        .partition(|(at, _)| *at <= now);
    st.resends = later;
    let mut taken = Vec::with_capacity(due.len());
    for (_, w) in due {
        let keep = match &w {
            Write::Move(Move { position, .. }) | Write::Tombstone(Tombstone { position, .. }) => {
                st.tracker.current(position)
            }
            Write::Attempt(attempt) => {
                let held = st.tracker.held(attempt.receipt).is_some();
                if !held {
                    st.release(attempt.slot);
                }
                held
            }
            Write::Publish { .. } | Write::Fence { .. } => true,
        };
        if keep {
            taken.push(w);
        }
    }
    taken
}

/// Take the revoked partitions out of the tracker and drop their buffered
/// units, then hand their commit points to `commit` with the lock released.
pub(crate) fn commit_revoked(core: &Core, tps: &[Tp], commit: impl FnOnce(&[(Tp, Point)])) {
    let points = {
        let mut st = core.lock();
        let points = st.tracker.revoke(tps);
        st.drop_unowned();
        points
    };
    if !points.is_empty() {
        commit(&points);
    }
}

/// Raise each owned partition's next offset to the position `read` gives for
/// it, with the position's leader epoch, read with the lock released, so a
/// commit can pass offsets no delivery names.
///
/// Only the consumer thread delivers or assigns, so nothing the thread has
/// popped is missing from the tracker while `read` runs.
pub(crate) fn retire_offsets(core: &Core, mut read: impl FnMut(&Tp) -> (Offset, i32)) {
    let owned: Vec<Tp> = core.lock().tracker.owned().cloned().collect();
    let positions: Vec<(Tp, (Offset, i32))> = owned
        .into_iter()
        .map(|tp| {
            let position = read(&tp);
            (tp, position)
        })
        .collect();
    let mut st = core.lock();
    for (tp, (position, epoch)) in positions {
        if let Some((from, to)) = st.tracker.retire_to(&tp, position, epoch) {
            tracing::debug!(
                topic = &*tp.topic,
                partition = tp.partition,
                from,
                to,
                "retiring offsets that hold no record"
            );
        }
    }
}

/// For each owned partition with a log start the depth thread read, report
/// the offsets below it that the partition's assignment could not read, and
/// raise its next offset to the log start so a commit can pass offsets no
/// record holds any more. Runs on this thread alone, as the position retire
/// does, and reports with the state lock released.
pub(crate) fn retire_below_log_start(core: &Core) {
    let mut skipped = Vec::new();
    {
        let mut st = core.lock();
        let State {
            tracker,
            log_starts,
            ..
        } = &mut *st;
        let owned: Vec<Tp> = tracker.owned().cloned().collect();
        for tp in owned {
            let Some(&log_start) = log_starts.get(&tp) else {
                continue;
            };
            if let Some(range) = tracker.skipped_below(&tp, log_start) {
                skipped.push((tp.clone(), range));
            }
            // INV-1 exemption: a unit that another worker held when retention
            // deleted its message is passed here once a rebalance moves the
            // partition. No worker can read the message again, and an offset
            // that never commits holds a bounded job open. Counted in
            // `spate_kafka_feed_offsets_skipped_total`. Outside a bounded
            // job this does not run: the next delivery passes the offset, and
            // nothing counts it.
            tracker.retire_below(&tp, log_start);
        }
    }
    let metrics = core.event_metrics();
    for (tp, (from, to)) in skipped {
        events::offsets_skipped(metrics.as_deref(), core.topics(), &tp, from, to);
    }
}

/// Hand the commit points that moved to `commit` with the lock released. A
/// commit that fails leaves them to be taken again. `false` when the commit
/// failed.
pub(crate) fn commit_moved(core: &Core, commit: impl FnOnce(&[(Tp, Point)]) -> bool) -> bool {
    let points = core.lock().tracker.take_commits();
    if points.is_empty() {
        return true;
    }
    let committed = commit(&points);
    if !committed {
        core.lock().tracker.untake(&points);
    }
    committed
}

/// Whether `partitions`, as `seek_starts` returns them, names `tp`.
fn named_in(partitions: &[(String, i32)], tp: &Tp) -> bool {
    partitions
        .iter()
        .any(|(topic, partition)| *tp.topic == **topic && tp.partition == *partition)
}

pub(super) fn tpl_of(tps: &[Tp]) -> TopicPartitionList {
    let mut tpl = TopicPartitionList::new();
    for tp in tps {
        tpl.add_partition(&tp.topic, tp.partition);
    }
    tpl
}

/// What one message read from the work or retry topic holds.
#[derive(Debug)]
pub(crate) enum Read {
    Unit {
        unit: Unit,
        /// The publish identity the unit's attempts count under.
        identity: PublishId,
    },
    /// The message as read, for the dead-letter topic.
    NoUnit(Outgoing),
}

pub(crate) fn read_message(message: &BorrowedMessage<'_>, topics: &Topics) -> Read {
    read(
        (message.topic(), message.partition(), message.offset()),
        message.key(),
        message.payload(),
        last_header(message, ORIGIN_HEADER_C).as_deref(),
        || message.headers().map(BorrowedHeaders::detach),
        topics,
    )
}

/// The unit a message names, given the message's topic, partition and
/// offset in `at`: its key as the id, or its position
/// `<topic>/<partition>/<offset>` when it has no key, its value as the body,
/// and the publish identity its attempts count under. Its count comes from
/// its attempt record, which the gate reads. `origin` is the value of its
/// last `spate.origin` header. A message whose key is not UTF-8 names no
/// unit, and `headers` copies its header list for the dead-letter topic.
pub(crate) fn read(
    at: (&str, i32, i64),
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    origin: Option<&[u8]>,
    headers: impl FnOnce() -> Option<OwnedHeaders>,
    topics: &Topics,
) -> Read {
    let (topic, partition, offset) = at;
    let id = match key.map(std::str::from_utf8) {
        Some(Ok(id)) => id.to_owned(),
        // The message's own position, on whichever topic it was read from. A
        // retry copy of the unit is keyed by this id, so the unit keeps it on
        // every later delivery.
        None => format!("{topic}/{partition}/{offset}"),
        Some(Err(_)) => {
            return Read::NoUnit(Outgoing {
                topic: Arc::from(topic),
                partition: None,
                key: key.map(<[u8]>::to_vec),
                payload: payload.map(<[u8]>::to_vec),
                headers: headers()
                    .map_or_else(|| OutHeaders::Built(Vec::new()), OutHeaders::Received),
            });
        }
    };
    Read::Unit {
        unit: Unit::new(id, payload.unwrap_or_default()),
        identity: PublishId::of_message(topic, partition, offset, origin, topics),
    }
}

/// The dead-letter write for a message that names no unit.
fn no_unit_move(core: &Core, mut message: Outgoing, position: Position) -> Move {
    message.topic = Arc::clone(&core.topics().dead_letter);
    Move::new(
        message,
        position,
        Destination::DeadLetter(Cause::NoUnit),
        None,
        1,
        Finish::Complete,
        &**core.clock(),
    )
}
