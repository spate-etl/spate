//! The control plane: one or more consumers whose partitions fan out to lanes.
//!
//! Each consumer is a group member with its own client, rebalance intents and
//! ownership, and every lane carries its own consumer's partition queue. The
//! choreography below runs per consumer, with two rules joining them into the
//! runtime's one lane set. Assignments are held until every consumer of the
//! rebalance has one, or for `ASSIGN_HOLD`, then accepted together as one
//! [`SourceEvent::LanesAssigned`]; one that arrives while lanes are live drains
//! them and accepts every consumer's partitions again as a fresh epoch. Once
//! two offers overlap, each offer below the newest generation is answered with
//! an empty `assign`, and its consumer rejoins. Eager assignment revokes every member
//! that has answered its last assignment, so the first revocation
//! on any consumer drains every consumer's lanes, and each consumer is released
//! with `unassign` once its own revocation has arrived. A consumer's retryable
//! poll error does not hold back the source's next rebalance intent. The call
//! still acts on it, and returns the error when neither the intent nor the
//! held assignments yield an event. A fatal poll error returns before any
//! intent is acted on.
//!
//! # Rebalance choreography (deferred completion)
//!
//! librdkafka runs rebalance callbacks inside `poll()` on the thread that
//! calls it, which here is the runtime controller calling
//! [`Source::poll_events`]. For assignment and revocation events the
//! callback ([`SourceHooks::rebalance`]) only records an intent and
//! returns without acknowledging, which leaves the rebalance legally in
//! progress until we call `assign`/`unassign`. Completion then happens on
//! the controller thread, interleaved with the runtime's own drain
//! choreography:
//!
//! **Assignment** (all inside one `poll_events` call):
//! 1. read the committed offsets and give each partition a concrete start
//!    offset, applying the reset policy (`auto.offset.reset`) where none is
//!    committed. Under `latest` one consumer reads every offer's partitions, and
//!    a partition with no commit has its end listed and committed before any
//!    consumer is assigned, so every later start resumes from it; a failure holds
//!    the assignment and retries it, or discards it when the group has moved past
//!    this consumer. Under `earliest`
//!    and `error`, the start offset is left for librdkafka to resolve for a
//!    partition whose committed offset could not be read (the lookup failed
//!    or timed out, or returned an error for that partition) and, under
//!    `error`, for one with no committed offset. Per partition this runs
//!    lookup, list, commit, `assign`, resume, lane. Consumers of a process have
//!    no order among them, and the broker's generation check orders them across
//!    generations;
//! 2. `split_partition_queue` per partition — before `assign`, because
//!    librdkafka files a partition's offset reset under `auto.offset.reset:
//!    error` on its fetch queue, and until the split that queue forwards to the
//!    main queue, where the error loses its partition. The split also creates
//!    the partition's client object, which `pause` needs. A consumer that
//!    still holds an assignment is given an empty one first, because `assign`
//!    replaces the object of a partition the client has no metadata for, such
//!    as one just added to the topic, and the new object is not split;
//! 3. `pause(tpl)` — before `assign`, so no partition fetches before its lane
//!    exists and no fetch is discarded and made again;
//! 4. `assign(tpl)` — accept the partitions. With concrete offsets the
//!    fetchers start before `assign` returns. The fetcher of a partition
//!    left for librdkafka does not start before `assign` returns, and a
//!    fetcher librdkafka starts later can lose its start to a concurrent
//!    `pause`/`resume`, which leaves the partition unfetched until the next
//!    rebalance
//!    ([librdkafka#5591](https://github.com/confluentinc/librdkafka/issues/5591));
//! 5. `pause(tpl)` again — it waits for the stop of an earlier assignment on
//!    this client, which resets the position a lane reads. Then the seek to
//!    each commit, and the lanes over the split queues;
//! 6. `resume(tpl)` — messages start flowing into the split queues, which
//!    buffer until pipeline threads take the lanes over;
//! 7. return [`SourceEvent::LanesAssigned`].
//!
//! **Revocation** (spans two `poll_events` calls, or one with nothing live,
//! where the consumer is released inline):
//! 1. surface [`SourceEvent::LanesRevoked`] with a [`DrainBarrier`] sized
//!    by lane count (the runtime's drivers arrive once per stopped lane);
//! 2. the runtime stops the lanes, waits for the barrier, drains the
//!    checkpointer, calls [`Source::commit`] + [`Source::flush_commits`].
//!    The sync commit runs before the rebalance is acknowledged, so the
//!    generation is valid for a member the group has kept. For a member it
//!    removed, the client refuses the commit and the drained work replays;
//! 3. the controller loops back into `poll_events`, which sees the pending
//!    completion and calls `unassign()`, letting the rebalance finish.
//!
//! **Rebalance error** (the arbitrary-error event; spans two calls, or one
//! with no live lanes): the
//! callback completes it inline with `unassign`, because the event has no
//! deferred form and an unacknowledged one wedges the member for the
//! process lifetime, so ownership is gone before `poll_events` consumes
//! the intent. `poll_events` then surfaces [`SourceEvent::LanesRevoked`]
//! for every live lane; the runtime drains them, but unlike a revocation
//! the final commit is refused (`commit` consults ownership, which is
//! empty) and the drained work replays. The next call reports the error,
//! classified like every other consumer error; librdkafka rejoins on its
//! own and a fresh assignment follows.
//!
//! **Lost revocation**: a member the client was told is out of its generation
//! gets the same revocation event, and the steps above run. With partitions
//! assigned, the flush fails with `AssignmentLost`, and with more than one
//! consumer that failure is logged per consumer. A discarded consumer holds
//! nothing, so its flush has nothing to refuse. `unassign` follows either way.
//!
//! **Stale held assignment**: no event reaches the source when the group
//! removes a member holding an offer, so the offer is held like any other. If
//! no offers overlap it is accepted, and the consumer's next heartbeat finds it
//! out of the group. If any overlap, [`KafkaSource::accept_held`] discards each
//! offer below the newest generation, and it discards an offer whose start
//! commit the group refuses. That consumer's lost revocation drains its peers'
//! lanes, and it rejoins after `unassign`, so a discard costs one more drain. A
//! partition still in two offers after that is fatal.
//!
//! Revoked lanes' queues go silent immediately (fetching stops), and a
//! partition split with `split_partition_queue` stays split. The split
//! sets `RD_KAFKA_Q_F_FWD_APP` on the partition's fetch queue, librdkafka
//! refuses to re-forward a queue carrying that flag, and nothing clears
//! it, so neither dropping the `PartitionQueue` nor a later unassign
//! restores main-queue forwarding while the client keeps that partition's
//! object. If a record does reach the main queue, [`Source::poll_events`] fails
//! with a fatal error.
//!
//! # A client that stops for good
//!
//! A partition leader move can deadlock librdkafka's own threads
//! ([librdkafka#5476](https://github.com/confluentinc/librdkafka/issues/5476)).
//! The client then reports no error. A pipeline thread blocks once one of its
//! lanes reads the partition's position from the client, so its heartbeat goes
//! stale and `/healthz` answers 503. A lane skips that read while its last read
//! of the partition returned an error. A deadlock in that state can leave
//! `/healthz` at 200.

use crate::KafkaStoreConfig;
use crate::client::{
    CLOSE_WAIT, JoinAnswer, JoinQuery, PendingCommit, ask_for_join, check_assignment,
    close_in_background, epoch_of, list_offsets, listed_offset, read_committed, send_commit,
    set_epoch, shown_partitions,
};
use crate::config::KafkaSourceConfig;
use crate::context::{Intent, SourceContext, SourceHooks};
#[cfg(test)]
use crate::epoch::SeekWith;
use crate::epoch::{
    RETRY_SEEK_WAIT, Start, Validating, ends_to_read, plan_start, plan_starts, read_ends,
    seek_starts,
};
use crate::error::{StartFailure, classify_start_error};
use crate::lane::{KafkaLane, Report, Shared};
use crate::metrics::KafkaConsumerStatsMetrics;
use crate::misplaced::LeaderWatch;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::statistics::Statistics;
use rdkafka::topic_partition_list::TopicPartitionListElem;
use rdkafka::{Offset, TopicPartitionList};
use spate_core::checkpoint::AckIssuer;
use spate_core::clock::Stopwatch;
use spate_core::clock::SyncClock;
use spate_core::config::{ComponentConfig, ConfigError, SectionPath};
use spate_core::error::{ErrorClass, SourceError};
use spate_core::hash::{FastMap, FastSet};
use spate_core::metrics::SourceMetrics;
use spate_core::record::PartitionId;
use spate_core::source::{DrainBarrier, LaneId, Source, SourceCtx, SourceEvent, SourceMetricsCtx};
use spate_core::telemetry::RateLimit;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long the source holds one consumer's assignment for the others of the
/// same rebalance. librdkafka's default `heartbeat.interval.ms`, the longest a
/// steady member goes before it learns of a rebalance.
const ASSIGN_HOLD: Duration = Duration::from_secs(3);

/// Bound on waiting for the commits sent together, by one accept's starts or
/// one flush. An unanswered
/// start leaves the offers held for the next attempt, and an unanswered flush
/// counts as failed.
const COMMIT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long an offer whose start could not be settled waits for its next
/// attempt. Without a pace every poll repeats a blocking broker round trip.
const START_RETRY_PACE: Duration = Duration::from_secs(1);

/// How long before `startup_timeout` the source starts to ask the group
/// coordinator about a static member's join. If that is more than half of
/// `startup_timeout`, the source starts at the half.
const JOIN_QUERY_LEAD: Duration = Duration::from_secs(5);

/// The least time between an answer about a static member's join and the next
/// request.
const JOIN_QUERY_PACE: Duration = Duration::from_secs(1);

/// How long after the runtime pauses a lane, with no poll of its partition
/// since, the partition is paused at the client. A client pause drops the
/// partition's prefetch, so a pause the runtime lifts sooner keeps it.
const CLIENT_PAUSE_WAIT: Duration = Duration::from_secs(2);

/// Where the runtime's pause of one partition stands at the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EnginePause {
    /// Not paused at the client yet; due at `at`. `polls` is the partition's
    /// poll count when the source recorded the pause. The pipeline thread
    /// stops polling the lane before it asks for the pause, so a higher count
    /// means it has resumed the lane and polled it.
    Due { at: Instant, polls: u64 },
    /// Resumed by the runtime before its pause reached the client. A pause
    /// while the partition's poll count is still `polls` keeps `at`.
    Lifted { at: Instant, polls: u64 },
    /// Paused at the client.
    Landed,
}

/// A broker call an accept or a commit flush is about to make, with the time it
/// may take, for a test that moves the source's clock between calls.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BrokerCall {
    /// A committed-offset lookup for consumer `k`.
    Lookup { k: usize, budget: Duration },
    /// A listing of end offsets on consumer `k`.
    Listing { k: usize, budget: Duration },
    /// Consumer `k` sends a commit.
    CommitSent { k: usize },
    /// The source waits for consumer `k`'s commit.
    CommitWait { k: usize, budget: Duration },
    /// Consumer `k` seeks partitions to their committed offsets.
    Seek { k: usize, budget: Duration },
}

/// Since when the source has been without an assignment, and what it waits
/// after. `startup_timeout` governs while `cause` is `None`, and
/// `assignment_timeout` once it is set. That is after a loss, or once a first
/// join the group has taken outlasts `startup_timeout`.
struct AssignmentWait {
    since: Instant,
    cause: Option<String>,
}

/// Where one consumer stands in the group's rebalance protocol.
enum Phase {
    /// Rejoining the group: an assignment is expected, or librdkafka has
    /// queued one the source has not taken.
    Joining,
    /// Offered this assignment, not yet accepted with `assign`. librdkafka
    /// keeps heartbeating and answers no later rebalance for this member until
    /// `assign` is called, so the group can elect a generation without it and
    /// remove it.
    Held(TopicPartitionList),
    /// Its assignment is accepted.
    Assigned,
}

/// One consumer of the source and the partitions it owns.
struct Member {
    consumer: Arc<BaseConsumer<SourceContext>>,
    /// The consumer's connector-owned `spate_kafka_source_*` translator.
    /// `None` when statistics are off or the runtime provides no Meter.
    stats: Option<KafkaConsumerStatsMetrics>,
    /// Live lanes of this consumer's partitions, by id. A partition given up
    /// by [`disown`](Self::disown) is absent while the runtime still holds its
    /// lane.
    assignment: FastMap<LaneId, i32>,
    /// Lanes surfaced as revoked whose partitions this consumer still owns:
    /// `unassign` has not released them, so the post-drain commit may still
    /// store their offsets. Cleared when the consumer releases or re-assigns
    /// them.
    revoking: FastMap<LaneId, i32>,
    /// This consumer's own revocation event has been consumed, so `unassign`
    /// completes it once the runtime has drained.
    revoke_arrived: bool,
    saw_first_assignment: bool,
    /// The group has taken a join of this consumer. The client's member id shows
    /// it, or for a static member the group coordinator's answer. It stays set
    /// when a coordinator move clears the client's member id.
    join_taken: bool,
    /// The request out to the group coordinator about a static member's join.
    /// The mutex makes it `Sync`, and `get_mut` reads it with no lock.
    join_query: Option<Mutex<JoinQuery<SourceContext>>>,
    /// The earliest time for the next such request.
    next_join_query: Option<Instant>,
    phase: Phase,
    /// Committed offset per held partition, read before its assignment, for
    /// the partition's [`Shared`].
    committed_at_assign: FastMap<i32, i64>,
    /// The latest watermark stored for each partition and the epochs its lane
    /// read, shared with its lane.
    watermarks: FastMap<i32, Arc<Shared>>,
    /// The partitions whose seek to their commit librdkafka refused. Each
    /// stays paused until a seek is accepted.
    validating: Validating<i32>,
    /// The partitions whose lanes the runtime paused, and whether each is
    /// paused at the client yet. Only the runtime's resume resumes a landed
    /// one.
    engine_paused: FastMap<i32, EnginePause>,
    /// Follows this consumer's partitions for one left off its leader.
    leaders: LeaderWatch,
    /// The generation [`Member::group_generation`] reads in place of the
    /// client's, since a unit test's consumer never joins a group.
    #[cfg(test)]
    generation: Option<i32>,
    /// What [`Member::has_member_id`] reads in place of the client's id. The
    /// librdkafka mock gives a member no id while its join waits.
    #[cfg(test)]
    member_id: Option<bool>,
    /// The time limit of each request about this consumer's join.
    #[cfg(test)]
    join_queries: Vec<Duration>,
    /// What [`Member::join_answer`] returns in place of the coordinator's answer.
    /// The librdkafka mock does not serve the request.
    #[cfg(test)]
    join_answer: Option<Option<JoinAnswer>>,
}

impl Member {
    /// `partitions` without those waiting for a seek or paused by the runtime
    /// at the client.
    fn resumable(&self, partitions: impl IntoIterator<Item = i32>) -> Vec<i32> {
        partitions
            .into_iter()
            .filter(|p| {
                !self.validating.contains(p)
                    && self.engine_paused.get(p) != Some(&EnginePause::Landed)
            })
            .collect()
    }

    /// Polls of partition `p`'s queue so far; zero before it has a lane.
    fn polls(&self, p: i32) -> u64 {
        self.watermarks
            .get(&p)
            .map_or(0, |shared| shared.polls.load(Ordering::Relaxed))
    }

    /// Partitions this consumer holds live lanes for.
    fn live_partition_ids(&self) -> Vec<PartitionId> {
        partition_ids(self.assignment.values())
    }

    /// Give up what this consumer owns and expect it to rejoin: a late commit
    /// for its partitions is refused again.
    fn rejoin(&mut self) {
        self.revoking.clear();
        self.revoke_arrived = false;
        self.phase = Phase::Joining;
    }

    /// Give up `partition`, so that `commit` refuses its watermarks from here
    /// on. The consumer stays assigned to it.
    fn disown(&mut self, partition: i32) {
        self.assignment.retain(|_, p| *p != partition);
        self.revoking.retain(|_, p| *p != partition);
    }

    /// The generation this consumer last joined with, or `-1` for none.
    fn group_generation(&self) -> i32 {
        #[cfg(test)]
        if let Some(generation) = self.generation {
            return generation;
        }
        crate::client::group_generation(&self.consumer)
    }

    /// Whether the group coordinator has given this consumer a member id. A
    /// dynamic member gets one before its join waits, and a static member only
    /// when its join completes.
    fn has_member_id(&self) -> bool {
        #[cfg(test)]
        if let Some(has) = self.member_id {
            return has;
        }
        crate::client::has_member_id(&self.consumer)
    }

    /// Asks the coordinator of `group` whether it holds the join of this static
    /// member, `instance`, or takes the answer to the request already out. Never
    /// waits. Each request fails after `limit`.
    fn query_join(
        &mut self,
        group: &str,
        instance: &str,
        limit: Duration,
        now: Instant,
        waited: Duration,
    ) {
        if self.join_query.is_some() {
            let Some(answer) = self.join_answer() else {
                return;
            };
            tracing::debug!(
                group,
                instance,
                ?answer,
                ?waited,
                "asked the group whether it holds this member's join"
            );
            self.join_query = None;
            self.join_taken = answer == JoinAnswer::Held;
            self.next_join_query = Some(now + JOIN_QUERY_PACE);
        } else if self.next_join_query.is_none_or(|at| now >= at) {
            #[cfg(test)]
            self.join_queries.push(limit);
            self.join_query = ask_for_join(&self.consumer, group, instance, limit).map(Mutex::new);
        }
    }

    /// The coordinator's answer to the request out, once it is here.
    fn join_answer(&mut self) -> Option<JoinAnswer> {
        #[cfg(test)]
        if let Some(answer) = self.join_answer {
            return answer;
        }
        let query = self.join_query.as_mut()?.get_mut();
        query
            .unwrap_or_else(PoisonError::into_inner)
            .poll(Duration::ZERO)
    }
}

/// One consumer's start positions, read and not yet assigned.
struct Prepared {
    /// The list to assign.
    list: TopicPartitionList,
    /// What to commit before assigning: each partition with no commit, at its
    /// listed end.
    to_commit: TopicPartitionList,
    /// The partitions to seek to their commit and epoch once assigned.
    seek: TopicPartitionList,
}

impl Prepared {
    /// Assign `list`, with nothing to commit or seek.
    fn assigning(list: TopicPartitionList) -> Prepared {
        Prepared {
            list,
            to_commit: TopicPartitionList::new(),
            seek: TopicPartitionList::new(),
        }
    }
}

/// What the next `poll_events` call completes, once the runtime has drained
/// and committed the lanes the previous call surfaced as revoked.
#[derive(Clone, Copy, Debug, PartialEq)]
enum AfterDrain {
    /// Release with `unassign` every consumer whose revocation arrived.
    Release,
    /// Accept every consumer's partitions again as one assignment, adding
    /// the one that arrived while lanes were live.
    Reassign,
}

/// Kafka source: one or more consumer-group members per process, their
/// partitions split into per-lane queues polled by pipeline threads.
/// Constructed from config and a store ([`KafkaSource::new`]) or a pipeline
/// component section ([`KafkaSource::from_component_config`]).
pub struct KafkaSource {
    /// The config, resolved over the store.
    config: KafkaSourceConfig,
    /// The store the source connects through: its brokers and trust roots.
    store: KafkaStoreConfig,
    /// The store's position, such as `stores.orders.kafka`, which its errors
    /// and warnings name.
    store_at: SectionPath,
    /// One per [`KafkaSourceConfig::consumers`], created at `open`.
    members: Vec<Member>,
    issuer: Option<AckIssuer>,
    /// The framework's source-stage handles, shared by the runtime through
    /// `attach_metrics`. Only consumer lag is published through them; the
    /// runtime records everything else. `None` when the source is driven
    /// outside a pipeline.
    metrics: Option<Arc<SourceMetrics>>,
    /// One statistics translator per consumer, resolved in `attach_metrics`
    /// and handed to the members at `open`. Empty without a `Meter` or with
    /// statistics off.
    consumer_stats: Vec<KafkaConsumerStatsMetrics>,
    next_lane: u32,
    /// Any consumer has accepted an assignment, empty or not.
    saw_first_assignment: bool,
    after_drain: Option<AfterDrain>,
    /// A rebalance error on a consumer whose lanes were surfaced as revoked;
    /// the classified error is reported on the next `poll_events` call, after
    /// the runtime finished draining them. The callback already released that
    /// consumer's ownership with `unassign`.
    pending_error: Option<(usize, rdkafka::error::RDKafkaErrorCode)>,
    /// When the first held assignment of the current rebalance arrived.
    hold_since: Option<Instant>,
    /// When an accept that could not settle a start may run again. `None`
    /// outside such a wait, and cleared when an accept gets past the starts.
    start_retry_at: Option<Instant>,
    /// The consumer polled first on the next call, rotated so each one takes
    /// its turn at the call's blocking wait.
    poll_start: usize,
    /// Set while the source holds no partitions: from `open` until the first
    /// assignment, and from every later loss of the last one. The deadline is
    /// measured from `since`; an accepted assignment, empty or not, clears it.
    assignment_wait: Option<AssignmentWait>,
    /// The latest consumer error, timed from its arrival, for the deadline
    /// error to name: a poll error other than `AllBrokersDown`, a start
    /// position that could not be settled, or a rebalance error that gave up
    /// every partition. Cleared with `assignment_wait` by an accepted
    /// assignment.
    last_consumer_error: Option<(Stopwatch, SourceError)>,
    /// Bound on the committed-offset reads made before one assignment, shared
    /// by every consumer it accepts. Set from the client configuration at
    /// `open`.
    lookup_timeout: Duration,
    /// The clock the assignment windows, the hold, the accept's lookup and
    /// commit bounds, the error's age and the wait before a client pause read.
    clock: SyncClock,
    /// The earliest instant a runtime pause is due at the client. `None` when
    /// none is due.
    client_pause_due: Option<Instant>,
    /// Limits the warning for a client pause that failed.
    client_pause_warn: RateLimit,
    /// Called before each broker call an accept makes.
    #[cfg(test)]
    on_broker_call: Option<Box<dyn FnMut(BrokerCall) + Send + Sync>>,
    /// Answers each seek in place of the consumer, for a test.
    #[cfg(test)]
    seek_with: Option<SeekWith>,
    /// An error the next poll of this consumer returns in place of
    /// `BaseConsumer::poll`, for a test that needs a poll error in one call.
    #[cfg(test)]
    injected_poll_error: Option<(usize, rdkafka::error::KafkaError)>,
}

impl std::fmt::Debug for KafkaSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSource")
            .field("topic", &self.config.topic)
            .field("group_id", &self.config.group_id)
            .field("consumers", &self.members.len())
            .field(
                "lanes",
                &self
                    .members
                    .iter()
                    .map(|m| m.assignment.len())
                    .sum::<usize>(),
            )
            .finish_non_exhaustive()
    }
}

/// `partitions` as `PartitionId`s, skipping any that is negative.
fn partition_ids<'a>(partitions: impl IntoIterator<Item = &'a i32>) -> Vec<PartitionId> {
    partitions
        .into_iter()
        .filter_map(|p| u32::try_from(*p).ok().map(PartitionId))
        .collect()
}

/// Record `error` as the one a poll reports when it takes precedence: the
/// first fatal error, else the first error. A polled error is gone from its
/// queue, so a fatal one replaces a retryable one an earlier consumer
/// returned.
fn keep_reported(reported: &mut Option<SourceError>, error: SourceError) {
    if reported.as_ref().is_none_or(|first| {
        error.class() == ErrorClass::Fatal && first.class() != ErrorClass::Fatal
    }) {
        *reported = Some(error);
    }
}

/// The first partition two of `offers` carry, with the consumers carrying it.
fn first_repeat(offers: &[(usize, TopicPartitionList)]) -> Option<(i32, usize, usize)> {
    let mut seen: FastMap<i32, usize> = FastMap::default();
    for (k, tpl) in offers {
        for elem in tpl.elements() {
            let partition = elem.partition();
            if let Some(first) = seen.insert(partition, *k) {
                return Some((partition, first, *k));
            }
        }
    }
    None
}

/// The newest generation among `(consumer, generation)` offers.
fn newest_generation(offers: &[(usize, i32)]) -> i32 {
    offers.iter().map(|(_, g)| *g).fold(i32::MIN, i32::max)
}

/// The consumers whose offer is stale, from each offer's `(consumer,
/// generation)`: a generation below the newest among them, or none at all. So
/// offers that all read no generation are all stale, offers of one valid
/// generation are not, and the outcome does not depend on a consumer's index.
fn stale_offers(offers: &[(usize, i32)]) -> Vec<usize> {
    let newest = newest_generation(offers);
    offers
        .iter()
        .filter(|(_, g)| *g < newest || *g < 0)
        .map(|(k, _)| *k)
        .collect()
}

/// The order one `poll_events` call polls `n` consumers in, starting at
/// `start`, with the wait each poll may spend: zero for every consumer but
/// the last, which takes `timeout`. A call therefore waits at most `timeout`
/// whatever the count, and serves every consumer's callbacks.
fn poll_order(
    start: usize,
    n: usize,
    timeout: Duration,
) -> impl Iterator<Item = (usize, Duration)> {
    (0..n).map(move |i| {
        let wait = if i + 1 == n { timeout } else { Duration::ZERO };
        ((start + i) % n, wait)
    })
}

impl KafkaSource {
    /// A source over `config`, connecting through `store`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_kafka::{KafkaSource, KafkaSourceConfig, KafkaStoreConfig};
    ///
    /// # fn main() -> Result<(), spate_core::config::ConfigError> {
    /// let source = KafkaSource::new(
    ///     KafkaSourceConfig::new("orders", "orders-etl"),
    ///     KafkaStoreConfig::new("localhost:9092"),
    /// )?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`KafkaSourceConfig::validate`] and [`KafkaStoreConfig::validate`],
    /// with the store's errors under `kafka`. [`ConfigError::Component`] when
    /// a rule refuses the store's `rdkafka` beside `config`, such as a
    /// property the consumers own, or when both maps set one property.
    pub fn new(config: KafkaSourceConfig, store: KafkaStoreConfig) -> Result<Self, ConfigError> {
        config.validate()?;
        store.validate()?;
        Self::assemble(
            config,
            store,
            SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        )
    }

    /// The source over `config` and `store`, each already validated alone,
    /// with the store at `store_at`.
    fn assemble(
        config: KafkaSourceConfig,
        store: KafkaStoreConfig,
        store_at: SectionPath,
    ) -> Result<Self, ConfigError> {
        let config = config.resolve(&store, &store_at)?;
        Ok(KafkaSource {
            config,
            store,
            store_at,
            members: Vec::new(),
            issuer: None,
            metrics: None,
            consumer_stats: Vec::new(),
            next_lane: 0,
            saw_first_assignment: false,
            after_drain: None,
            pending_error: None,
            hold_since: None,
            start_retry_at: None,
            poll_start: 0,
            assignment_wait: None,
            last_consumer_error: None,
            lookup_timeout: crate::client::COMMITTED_LOOKUP_MAX,
            clock: SyncClock::system(),
            client_pause_due: None,
            client_pause_warn: RateLimit::hot_path(),
            #[cfg(test)]
            on_broker_call: None,
            #[cfg(test)]
            seek_with: None,
            #[cfg(test)]
            injected_poll_error: None,
        })
    }

    /// Read the assignment windows, the accept's lookup and commit bounds and
    /// the wait before a client pause from `clock` in place of the system
    /// clock.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_clock(mut self, clock: spate_core::clock::SharedClock) -> KafkaSource {
        self.clock = SyncClock::new(clock);
        self
    }

    /// Create a source from the pipeline's opaque `source: { kafka: ... }`
    /// section and the `kafka` store it names with `store:`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::config::ComponentConfig;
    /// use spate_kafka::KafkaSource;
    ///
    /// # fn run(section: &ComponentConfig) -> Result<(), Box<dyn std::error::Error>> {
    /// let source = KafkaSource::from_component_config(section)?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`KafkaSourceConfig::from_component_config`] and
    /// [`KafkaStoreConfig::from_component_config`], and as [`new`](Self::new)
    /// for the rules that read both. [`ConfigError::Component`] at
    /// `source.store` when the section names no store, or names one that is
    /// not a `kafka` store or has not been attached, as
    /// [`ComponentConfig::store_of`] gives them.
    pub fn from_component_config(section: &ComponentConfig) -> Result<Self, ConfigError> {
        let config = KafkaSourceConfig::from_component_config(section)?;
        let store = section.store_of(crate::client::COMPONENT_TYPE)?;
        Self::assemble(
            config,
            KafkaStoreConfig::from_component_config(store)?,
            store.path(),
        )
    }

    fn opened(&self) -> Result<(), SourceError> {
        if self.members.is_empty() {
            return Err(SourceError::fatal("source used before open()"));
        }
        Ok(())
    }

    fn tpl_for(&self, partitions: impl IntoIterator<Item = i32>) -> TopicPartitionList {
        let mut tpl = TopicPartitionList::new();
        for p in partitions {
            tpl.add_partition(&self.config.topic, p);
        }
        tpl
    }

    /// Partitions still owned (the live assignment of every consumer), as
    /// `PartitionId`s. Partitions librdkafka reports outside this set belong
    /// to another member now, so their lag is neither published nor left
    /// standing.
    fn retained_partition_ids(&self) -> Vec<PartitionId> {
        partition_ids(self.members.iter().flat_map(|m| m.assignment.values()))
    }

    /// The consumer that owns `partition` and its Kafka partition number:
    /// the one holding it live, else the one still revoking it. `None` when
    /// no consumer of this source owns it.
    fn owner(&self, partition: PartitionId) -> Option<(usize, i32)> {
        let p = i32::try_from(partition.0).ok()?;
        self.members
            .iter()
            .position(|m| m.assignment.values().any(|q| *q == p))
            .or_else(|| {
                self.members
                    .iter()
                    .position(|m| m.revoking.values().any(|q| *q == p))
            })
            .map(|k| (k, p))
    }

    fn holds_no_lanes(&self) -> bool {
        self.members.iter().all(|m| m.assignment.is_empty())
    }

    /// Zero and drop the per-partition series for partitions the source
    /// lost in the rebalance that just completed: the lag family and every
    /// per-partition gauge the connectors' own statistics translations
    /// register, which all carry the same ownership meaning. The lag family
    /// keeps what any consumer owns; each translator keeps what its own
    /// consumer owns.
    ///
    /// Called once a new assignment is accepted, and on `Intent::Error`,
    /// where ownership is already released and no assignment is coming until
    /// the member rejoins. Never on `Intent::Revoke`: under eager rebalancing
    /// a revoke covers *every* partition, including the ones about to be
    /// handed straight back, so pruning there would zero the whole family on
    /// every rebalance and read as a phantom drain. It would also blank the
    /// partitions the runtime is still draining and committing. The error
    /// path has no such partitions, which is why pruning before its drain is
    /// sound.
    ///
    /// This is the only place either family is released, so both hold their
    /// values through a rebalance rather than following the empty
    /// assignment `publish_stats` reads while one is in flight.
    fn prune_partition_series(&mut self) {
        for member in &mut self.members {
            let owned: Vec<i32> = member.assignment.values().copied().collect();
            member.committed_at_assign.retain(|p, _| owned.contains(p));
            member.watermarks.retain(|p, _| owned.contains(p));
            if let Some(stats) = member.stats.as_mut() {
                stats.retain_partitions(&partition_ids(&owned));
            }
        }
        if let Some(m) = &self.metrics {
            m.retain_partitions(&self.retained_partition_ids());
        }
    }

    /// The error a rebalance-error event on consumer `k` surfaces as,
    /// classified through the same table as every other consumer error.
    fn rebalance_error(&self, k: usize, code: rdkafka::error::RDKafkaErrorCode) -> SourceError {
        let started = self.members.get(k).is_some_and(|m| m.saw_first_assignment);
        SourceError::from_class(
            crate::error::classify_consumer_error(code, started),
            "rebalance error",
        )
        .with_source(code)
    }

    /// Accept one consumer's assignment from its settled `start` offsets:
    /// clear a held one → split → pause → assign → pause → seek → lanes →
    /// resume. An empty `tpl` acknowledges an empty assignment, which the
    /// rebalance protocol still requires. A partition whose seek is refused
    /// stays paused until a later seek is accepted.
    fn accept_assignment(
        &mut self,
        k: usize,
        tpl: &TopicPartitionList,
        prepared: &Prepared,
        lookup_until: Instant,
    ) -> Result<Vec<KafkaLane>, SourceError> {
        let start = &prepared.list;
        let started_at_end = prepared.to_commit.count();
        let consumer = Arc::clone(&self.members[k].consumer);
        self.members[k].revoking.clear();
        self.members[k].phase = Phase::Assigned;
        self.members[k].saw_first_assignment = true;
        if tpl.count() == 0 {
            consumer.assign(tpl).map_err(fatal("assign empty"))?;
            return Ok(Vec::new());
        }
        let issuer = self
            .issuer
            .clone()
            .ok_or_else(|| SourceError::fatal("assignment before open()"))?;

        // A reassignment clears the old one before the split. `assign` drops
        // the client object of a partition the client has no metadata for, and
        // the object it makes in its place is unsplit. An empty list leaves a
        // revocation the client is waiting on unanswered, where `unassign`
        // answers it before the source has seen it.
        let held = consumer.assignment().map_err(fatal("read assignment"))?;
        if held.count() != 0 {
            consumer
                .assign(&TopicPartitionList::new())
                .map_err(fatal("clear assignment"))?;
        }
        // Split before `assign`: librdkafka files a partition's offset reset
        // on its fetch queue, which forwards to the main queue until the split,
        // and the main queue's error does not name the partition. Getting the
        // queue creates the partition's client object, so the pause reaches it.
        let mut queues = Vec::with_capacity(tpl.count());
        for elem in tpl.elements() {
            let partition = elem.partition();
            let queue = consumer
                .split_partition_queue(&self.config.topic, partition)
                .ok_or_else(|| {
                    SourceError::fatal(format!("no queue for assigned partition {partition}"))
                })?;
            queues.push(queue);
        }
        // Paused before `assign`, no partition fetches before its lane exists,
        // so none fetches a batch that a later pause discards.
        consumer.pause(tpl).map_err(fatal("pause before assign"))?;
        consumer.assign(start).map_err(fatal("assign"))?;
        // Waits for the stop of an earlier assignment on this client.
        consumer.pause(tpl).map_err(fatal("pause new assignment"))?;
        // A new assignment starts every partition unpaused by the runtime, and
        // with no refused seek left from an assignment before it.
        for elem in tpl.elements() {
            self.members[k].engine_paused.remove(&elem.partition());
            self.members[k].validating.remove(&elem.partition());
        }
        // The seek is sent while paused, and the resume delivers from the
        // position the leader confirms.
        let budget = lookup_until.saturating_duration_since(self.clock.now());
        let refused = seek_starts(prepared.seek.clone(), budget, |list, budget| {
            self.seek(k, list, budget)
        });
        let now = self.clock.now();
        for elem in prepared.seek.elements() {
            let partition = elem.partition();
            if refused.iter().any(|(_, p)| *p == partition)
                && let Offset::Offset(offset) = elem.offset()
            {
                let epoch = epoch_of(&prepared.seek, &self.config.topic, partition);
                self.members[k]
                    .validating
                    .refused(partition, offset, epoch, now);
            }
        }

        let mut lanes = Vec::new();
        for (elem, queue) in tpl.elements().into_iter().zip(queues) {
            let partition = elem.partition();
            let lane_id = LaneId(self.next_lane);
            self.next_lane += 1;
            self.members[k].assignment.insert(lane_id, partition);
            let mut position = TopicPartitionList::with_capacity(1);
            position.add_partition(&self.config.topic, partition);
            let committed = self.members[k].committed_at_assign.get(&partition).copied();
            let epoch = epoch_of(start, &self.config.topic, partition);
            let shared = Arc::new(Shared::new(committed, epoch));
            self.members[k]
                .watermarks
                .insert(partition, Arc::clone(&shared));
            lanes.push(KafkaLane::new(
                lane_id,
                PartitionId(u32::try_from(partition).unwrap_or(0)),
                queue,
                Arc::clone(&consumer),
                issuer.clone(),
                position,
                shared,
                Report::new(self.config.headers, &self.config.topic),
            ));
        }
        let resume = self.members[k].resumable(tpl.elements().iter().map(|e| e.partition()));
        consumer
            .resume(&self.tpl_for(resume))
            .map_err(fatal("resume new assignment"))?;
        tracing::info!(
            consumer = k,
            partitions = lanes.len(),
            started_at_end,
            topic = %self.config.topic,
            "accepted assignment"
        );
        Ok(lanes)
    }

    /// Accept every held assignment, and with `reassign` every assigned
    /// consumer's partitions again, as one epoch: one `LanesAssigned` with
    /// every consumer's lanes, or `Idle` when they hold none. When any two
    /// offers overlap, each offer below the newest generation is discarded
    /// first, overlapping or not, and a partition still in two offers is fatal.
    /// An offer that [`check_assignment`] refuses is fatal ahead of both.
    fn accept_held(&mut self, reassign: bool) -> Result<SourceEvent<KafkaLane>, SourceError> {
        let mut offers: Vec<(usize, TopicPartitionList)> = Vec::new();
        let mut held = Vec::new();
        for (k, member) in self.members.iter_mut().enumerate() {
            match std::mem::replace(&mut member.phase, Phase::Assigned) {
                Phase::Held(tpl) => {
                    held.push(k);
                    offers.push((k, tpl));
                }
                Phase::Assigned if reassign && !member.revoking.is_empty() => {
                    let mut tpl = TopicPartitionList::new();
                    for p in member.revoking.values() {
                        tpl.add_partition(&self.config.topic, *p);
                    }
                    offers.push((k, tpl));
                }
                phase => member.phase = phase,
            }
        }
        // Every list built from an offer names the configured topic, and
        // `assign` would fetch whatever topic the offer named. The check
        // below compares partition numbers whatever their topic.
        let topics = [self.config.topic.as_str()];
        for (_, tpl) in &offers {
            if let Err(refused) = check_assignment(tpl, &topics) {
                return Err(SourceError::fatal(refused.reason(&topics)));
            }
        }
        if first_repeat(&offers).is_some() {
            offers = self.discard_stale_offers(offers)?;
            if let Some((partition, a, b)) = first_repeat(&offers) {
                return Err(SourceError::fatal(format!(
                    "partition {partition} was assigned to consumers {a} and {b} of this \
                         source in generation {}",
                    self.members[a].group_generation()
                )));
            }
        }
        // Every start settles ahead of the first `assign`, so a start that
        // fails leaves no consumer accepted. The lookups, listings and seeks
        // share one deadline, since the controller thread polls no consumer
        // meanwhile.
        let lookup_until = self.clock.now() + self.lookup_timeout;
        let starts = match self.prepare_starts(&offers, lookup_until)? {
            Ok(starts) => starts,
            Err(reason) => return Ok(self.retry_starts(offers, &held, reassign, &reason)),
        };
        let offered = offers.len();
        let (offers, starts, retry) = self.commit_starts(offers, starts)?;
        if let Some(reason) = retry {
            return Ok(self.retry_starts(offers, &held, reassign, &reason));
        }
        if offers.is_empty() {
            // Nothing was accepted and no lane is left, so the assignment
            // window is open and its deadline ends a run that never accepts
            // one.
            self.hold_since = None;
            self.start_retry_at = None;
            self.note_assignment_loss("every held assignment was discarded".to_owned());
            return Ok(SourceEvent::Idle);
        }
        self.hold_since = None;
        self.start_retry_at = None;
        let mut lanes = Vec::new();
        for ((k, tpl), start) in offers.iter().zip(&starts) {
            lanes.extend(self.accept_assignment(*k, tpl, start, lookup_until)?);
        }
        // An empty peer accepted beside a discarded offer holds nothing the group
        // meant to give, so the deadline keeps running for the discarded partitions.
        if offers.len() < offered && lanes.is_empty() {
            self.note_assignment_loss("every offered partition was discarded".to_owned());
            return Ok(SourceEvent::Idle);
        }
        let joining: Vec<usize> = self
            .members
            .iter()
            .enumerate()
            .filter(|(_, m)| matches!(m.phase, Phase::Joining))
            .map(|(k, _)| k)
            .collect();
        if !joining.is_empty() {
            tracing::warn!(
                joining = ?joining,
                "accepting the assignments held; these consumers have none yet"
            );
        }
        self.saw_first_assignment = true;
        self.assignment_wait = None;
        for member in &mut self.members {
            member.join_query = None;
        }
        self.last_consumer_error = None;
        self.prune_partition_series();
        if lanes.is_empty() {
            return Ok(SourceEvent::Idle);
        }
        Ok(SourceEvent::LanesAssigned(lanes))
    }

    /// The start of each offer, read under one budget for every lookup and
    /// listing of the accept, since the controller thread polls no consumer
    /// meanwhile. Under `latest` a start that cannot be read returns the reason
    /// to retry; otherwise librdkafka resolves it.
    ///
    /// # Errors
    ///
    /// As [`KafkaSource::read_latest_starts`].
    fn prepare_starts(
        &mut self,
        offers: &[(usize, TopicPartitionList)],
        lookup_until: Instant,
    ) -> Result<Result<Vec<Prepared>, SourceError>, SourceError> {
        if self.config.uncommitted_start() == Some(Offset::End) {
            return self.read_latest_starts(offers, lookup_until);
        }
        let mut starts = Vec::with_capacity(offers.len());
        for (k, tpl) in offers {
            starts.push(if tpl.count() == 0 {
                Prepared::assigning(TopicPartitionList::new())
            } else {
                self.start_positions(*k, tpl, lookup_until)
            });
        }
        Ok(Ok(starts))
    }

    /// Report `call` to a test's hook before the source makes it.
    #[cfg(test)]
    fn before_call(hook: &mut Option<Box<dyn FnMut(BrokerCall) + Send + Sync>>, call: BrokerCall) {
        if let Some(hook) = hook.as_mut() {
            hook(call);
        }
    }

    /// Commit what each consumer has to commit, all in flight together under one
    /// bound, so an accept waits for the slowest answer and not their sum. Returns
    /// the offers and starts left, each stale offer discarded, with the reason to
    /// retry when any answer asks for it. A commit left unanswered may still land,
    /// and the next attempt's lookup then finds it.
    ///
    /// # Errors
    ///
    /// A failure [`classify_start_error`] classes as fatal.
    #[allow(clippy::type_complexity)]
    fn commit_starts(
        &mut self,
        offers: Vec<(usize, TopicPartitionList)>,
        starts: Vec<Prepared>,
    ) -> Result<
        (
            Vec<(usize, TopicPartitionList)>,
            Vec<Prepared>,
            Option<SourceError>,
        ),
        SourceError,
    > {
        let mut retry = None;
        let mut sent: Vec<Option<PendingCommit<SourceContext>>> = Vec::with_capacity(offers.len());
        let mut kept = Vec::with_capacity(offers.len());
        for ((k, tpl), start) in offers.into_iter().zip(starts) {
            let mut commit = None;
            if start.to_commit.count() > 0 {
                // Read here, after the listing: a heartbeat reply can move the
                // generation while it waits, and the broker takes a generation of
                // -1 as a simple consumer's, which could replace a peer's offset.
                if self.members[k].group_generation() < 0 {
                    self.discard_refused(k, &tpl)?;
                    continue;
                }
                #[cfg(test)]
                Self::before_call(&mut self.on_broker_call, BrokerCall::CommitSent { k });
                match send_commit(&self.members[k].consumer, Some(&start.to_commit)) {
                    Ok(pending) => commit = Some(pending),
                    // Nothing reached the group, so nothing here says it moved on.
                    Err(e) => {
                        start_failure("committing a start offset", &e)?;
                        retry = Some(retry_error("committing a start offset", &e));
                    }
                }
            }
            sent.push(commit);
            kept.push((k, tpl, start));
        }
        let until = self.clock.now() + COMMIT_TIMEOUT;
        let mut offers = Vec::with_capacity(kept.len());
        let mut starts = Vec::with_capacity(kept.len());
        for ((k, tpl, start), commit) in kept.into_iter().zip(sent) {
            let waited = commit.map(|commit| self.await_commit(k, &commit, until));
            if let Some(Err(e)) = waited {
                match start_failure("committing a start offset", &e)? {
                    StartFailure::Discard => {
                        self.discard_refused(k, &tpl)?;
                        continue;
                    }
                    _ => retry = Some(retry_error("committing a start offset", &e)),
                }
            }
            offers.push((k, tpl));
            starts.push(start);
        }
        Ok((offers, starts, retry))
    }

    /// Wait until `until` for the answer to consumer `k`'s `commit`.
    fn await_commit(
        &mut self,
        k: usize,
        commit: &PendingCommit<SourceContext>,
        until: Instant,
    ) -> KafkaResult<()> {
        let budget = until.saturating_duration_since(self.clock.now());
        #[cfg(test)]
        Self::before_call(
            &mut self.on_broker_call,
            BrokerCall::CommitWait { k, budget },
        );
        #[cfg(not(test))]
        let _ = k;
        commit.wait(budget)
    }

    /// Discard consumer `k`'s offer for a start the group has refused.
    fn discard_refused(&mut self, k: usize, tpl: &TopicPartitionList) -> Result<(), SourceError> {
        let generation = self.members[k].group_generation();
        self.discard_offer(k, tpl, generation, None)
    }

    /// Give back every offer of an accept whose start could not be settled, and
    /// pace the next attempt. Nothing was assigned, so the next attempt starts
    /// over from the lookup, which finds any start this one committed.
    fn retry_starts(
        &mut self,
        offers: Vec<(usize, TopicPartitionList)>,
        held: &[usize],
        reassign: bool,
        reason: &SourceError,
    ) -> SourceEvent<KafkaLane> {
        for (k, tpl) in offers {
            if held.contains(&k) {
                self.members[k].phase = Phase::Held(tpl);
            }
        }
        if reassign {
            self.after_drain = Some(AfterDrain::Reassign);
        }
        self.start_retry_at = Some(self.clock.now() + START_RETRY_PACE);
        tracing::warn!(
            error = %spate_core::error::chain(reason),
            topic = %self.config.topic,
            "could not settle a start position; holding the assignment to retry"
        );
        self.note_assignment_loss("a start position could not be settled".to_owned());
        // The deadline error names the cause as its last error.
        self.last_consumer_error = Some((Stopwatch::start(&*self.clock), reason.clone()));
        SourceEvent::Idle
    }

    /// Whether a paced retry of the starts has yet to come due.
    fn start_retry_pending(&self) -> bool {
        self.start_retry_at.is_some_and(|at| self.clock.now() < at)
    }

    /// The offers that remain once each stale one is answered and dropped, by
    /// [`stale_offers`] over every offer's generation.
    fn discard_stale_offers(
        &mut self,
        offers: Vec<(usize, TopicPartitionList)>,
    ) -> Result<Vec<(usize, TopicPartitionList)>, SourceError> {
        let generations: Vec<(usize, i32)> = offers
            .iter()
            .map(|(k, _)| (*k, self.members[*k].group_generation()))
            .collect();
        let newest = newest_generation(&generations);
        let stale = stale_offers(&generations);
        let mut kept = Vec::with_capacity(offers.len());
        for ((k, tpl), (_, generation)) in offers.into_iter().zip(generations) {
            if stale.contains(&k) {
                self.discard_offer(k, &tpl, generation, Some(newest))?;
            } else {
                kept.push((k, tpl));
            }
        }
        Ok(kept)
    }

    /// Answer consumer `k`'s stale offer with an empty `assign`, the call that
    /// moves it out of librdkafka's wait for an answer: `unassign` leaves it
    /// waiting, and then no later rebalance reaches it. Its next heartbeat
    /// finds it out of the group or in a rebalance, which queues a revocation
    /// and a rejoin. After
    /// a stall past `max.poll.interval.ms` it sends no heartbeat, and the
    /// client's session timeout brings the revocation.
    fn discard_offer(
        &mut self,
        k: usize,
        tpl: &TopicPartitionList,
        generation: i32,
        newest: Option<i32>,
    ) -> Result<(), SourceError> {
        let member = &mut self.members[k];
        member
            .consumer
            .assign(&TopicPartitionList::new())
            .map_err(fatal("assign empty"))?;
        member.rejoin();
        tracing::warn!(
            consumer = k,
            partitions = tpl.count(),
            generation,
            newest,
            "discarded an assignment the group has moved past; this consumer rejoins"
        );
        Ok(())
    }

    /// Under `latest`, every offer's start positions, in offer order. A partition
    /// with a commit starts from it. One with none takes its listed end, which
    /// [`Self::commit_starts`] commits ahead of any read, so every later start
    /// resumes from it and the reset policy never applies to it again.
    ///
    /// Committed offsets belong to the group, so one consumer reads every offer's
    /// partitions with one lookup and one listing, and the cost of an accept does
    /// not grow with the consumer count. `Err` gives the reason to hold the offers
    /// and retry, since librdkafka reads `latest` as `earliest` here and would
    /// start the partition at its beginning.
    ///
    /// # Errors
    ///
    /// A failure [`classify_start_error`] classes as fatal.
    fn read_latest_starts(
        &mut self,
        offers: &[(usize, TopicPartitionList)],
        lookup_until: Instant,
    ) -> Result<Result<Vec<Prepared>, SourceError>, SourceError> {
        for (k, _) in offers {
            self.members[*k].committed_at_assign.clear();
        }
        let mut wanted = TopicPartitionList::new();
        for (_, tpl) in offers {
            for elem in tpl.elements() {
                wanted.add_partition(&self.config.topic, elem.partition());
            }
        }
        let Some((reader, _)) = offers.iter().find(|(_, tpl)| tpl.count() > 0) else {
            return Ok(Ok(offers
                .iter()
                .map(|_| Prepared::assigning(TopicPartitionList::new()))
                .collect()));
        };
        let consumer = Arc::clone(&self.members[*reader].consumer);
        let budget = lookup_until.saturating_duration_since(self.clock.now());
        if budget.is_zero() {
            return Ok(Err(SourceError::retryable(
                "no time left for the committed offset lookup",
            )));
        }
        #[cfg(test)]
        Self::before_call(
            &mut self.on_broker_call,
            BrokerCall::Lookup { k: *reader, budget },
        );
        let committed = match consumer.committed_offsets(wanted, budget) {
            Ok(committed) => committed,
            Err(e) => return read_failure("reading committed offsets", &e),
        };
        let mut starts: FastMap<i32, (i64, i32)> = FastMap::default();
        let mut ends = TopicPartitionList::new();
        // Committed partitions whose start depends on their end, listed beside
        // the uncommitted ones.
        let mut with_epoch: FastSet<i32> = FastSet::default();
        for elem in committed.elements() {
            if let Err(e) = elem.error() {
                return read_failure("reading a committed offset", &e);
            }
            match elem.offset() {
                // INV-1 exemption: a partition with no commit starts at its
                // end, so the group never reads the records already there.
                // `latest` asks for this on a first start, and the broker
                // reports an added partition or an expired commit the same
                // way. Nothing counts the records.
                Offset::Invalid => ends
                    .add_partition_offset(&self.config.topic, elem.partition(), Offset::End)
                    .map_err(fatal("build offset list"))?,
                // rdkafka reads -3 to -999 as `Offset::Offset` too.
                Offset::Offset(offset) if offset >= 0 => {
                    let partition = elem.partition();
                    let epoch = epoch_of(&committed, &self.config.topic, partition);
                    starts.insert(partition, (offset, epoch));
                    if plan_start(elem.offset(), epoch, None, true) == Start::Validate {
                        with_epoch.insert(partition);
                        ends.add_partition_offset(&self.config.topic, partition, Offset::End)
                            .map_err(fatal("build offset list"))?;
                    }
                }
                // A commit that names no position: taking it as no commit would
                // commit the end over records nothing read.
                offset => {
                    return Ok(Err(SourceError::retryable(format!(
                        "reading a committed offset: partition {} holds {offset:?}, which names \
                         no position",
                        elem.partition()
                    ))));
                }
            }
        }
        // Each uncommitted partition's listed end with its epoch, and each
        // committed partition's end where its start depends on it.
        let mut listed: FastMap<i32, (i64, i32)> = FastMap::default();
        let mut committed_ends: FastMap<i32, i64> = FastMap::default();
        // Only an uncommitted partition makes a listing that fails a reason to
        // retry. Without one, a committed partition whose end is unknown is
        // sought to its commit.
        let uncommitted = ends.count() > with_epoch.len();
        if ends.count() > 0 {
            let budget = lookup_until.saturating_duration_since(self.clock.now());
            #[cfg(test)]
            if !budget.is_zero() {
                Self::before_call(
                    &mut self.on_broker_call,
                    BrokerCall::Listing { k: *reader, budget },
                );
            }
            if !uncommitted {
                // The span names the consumer in the helper's warning.
                ends = tracing::warn_span!("consumer", consumer = *reader)
                    .in_scope(|| read_ends(consumer.client(), ends, budget))
                    .unwrap_or_default();
            } else if budget.is_zero() {
                return Ok(Err(SourceError::retryable(
                    "no time left to list end offsets",
                )));
            } else if let Err(e) = list_offsets(consumer.client(), &mut ends, budget) {
                return read_failure("listing end offsets", &e);
            }
            for elem in ends.elements() {
                let partition = elem.partition();
                if with_epoch.contains(&partition) {
                    if let Ok(end) = listed_offset(&elem) {
                        committed_ends.insert(partition, end);
                    }
                    continue;
                }
                match listed_start(&elem) {
                    Ok(offset) => {
                        let epoch = epoch_of(&ends, &self.config.topic, partition);
                        listed.insert(partition, (offset, epoch));
                    }
                    Err(e) => return read_failure("listing an end offset", &e),
                }
            }
        }
        let mut prepared = Vec::with_capacity(offers.len());
        for (k, tpl) in offers {
            let mut start = Prepared::assigning(TopicPartitionList::new());
            for elem in tpl.elements() {
                let partition = elem.partition();
                let topic = &self.config.topic;
                let (offset, epoch, plan) = if let Some(&(offset, epoch)) = listed.get(&partition) {
                    start
                        .to_commit
                        .add_partition_offset(topic, partition, Offset::Offset(offset))
                        .map_err(fatal("build offset list"))?;
                    set_epoch(&mut start.to_commit, topic, partition, epoch);
                    (offset, epoch, Start::AsIs)
                } else if let Some(&(offset, epoch)) = starts.get(&partition) {
                    let end = committed_ends.get(&partition).copied();
                    (
                        offset,
                        epoch,
                        plan_start(Offset::Offset(offset), epoch, end, true),
                    )
                } else {
                    return Ok(Err(SourceError::retryable(format!(
                        "no start read for partition {partition}"
                    ))));
                };
                let at = match plan {
                    Start::Beginning => Offset::Beginning,
                    Start::Validate => {
                        start
                            .seek
                            .add_partition_offset(topic, partition, Offset::Offset(offset))
                            .map_err(fatal("build offset list"))?;
                        set_epoch(&mut start.seek, topic, partition, epoch);
                        Offset::Offset(offset)
                    }
                    Start::AsIs => Offset::Offset(offset),
                };
                start
                    .list
                    .add_partition_offset(topic, partition, at)
                    .map_err(fatal("build offset list"))?;
                set_epoch(&mut start.list, topic, partition, epoch);
                self.members[*k]
                    .committed_at_assign
                    .insert(partition, offset);
            }
            prepared.push(start);
        }
        Ok(Ok(prepared))
    }

    /// `tpl` with a concrete start offset for each partition, under `earliest` or
    /// `error`, so `assign` starts the fetchers before it returns. A partition
    /// whose committed offset could not be read, or whose reset policy is `error`,
    /// keeps `Offset::Stored` and is started by librdkafka after the call. A
    /// commit with an epoch is sought once assigned, or under `earliest` read
    /// from the log start when it is above the partition's end.
    fn start_positions(
        &mut self,
        k: usize,
        tpl: &TopicPartitionList,
        lookup_until: Instant,
    ) -> Prepared {
        self.members[k].committed_at_assign.clear();
        let budget = lookup_until.saturating_duration_since(self.clock.now());
        #[cfg(test)]
        if !budget.is_zero() {
            Self::before_call(&mut self.on_broker_call, BrokerCall::Lookup { k, budget });
        }
        let member = &mut self.members[k];
        let committed = tracing::warn_span!("consumer", consumer = k)
            .in_scope(|| read_committed(&member.consumer, tpl, budget));
        let Some(mut committed) = committed else {
            // INV-1 exemption: librdkafka starts from the commit unchecked.
            // It checks a start only on a seek with the commit's epoch, and
            // no lookup returned an epoch to seek with. If the log was
            // truncated below the commit, the records written since at the
            // reused offsets are never read. Nothing counts them.
            return Prepared::assigning(tpl.clone());
        };
        let uncommitted = self.config.uncommitted_start().unwrap_or(Offset::Stored);
        for mut elem in committed.elements() {
            // INV-1 exemption: a partition with an error here starts as for a
            // lookup that fails whole, above.
            match start_offset(elem.error(), elem.offset(), uncommitted) {
                Some(start) => {
                    let _ = elem.set_offset(start);
                }
                None => {
                    if let Offset::Offset(offset) = elem.offset() {
                        member.committed_at_assign.insert(elem.partition(), offset);
                    }
                }
            }
        }
        // Under `error` every commit with an epoch is sought, whatever the end,
        // and one above the end reaches librdkafka's reset, which fails the
        // source. So only `earliest` reads the ends.
        let from_log_start = uncommitted == Offset::Beginning;
        let ends = ends_to_read(&committed);
        let ends = if !from_log_start || ends.count() == 0 {
            None
        } else {
            let budget = lookup_until.saturating_duration_since(self.clock.now());
            #[cfg(test)]
            if !budget.is_zero() {
                Self::before_call(&mut self.on_broker_call, BrokerCall::Listing { k, budget });
            }
            tracing::warn_span!("consumer", consumer = k)
                .in_scope(|| read_ends(self.members[k].consumer.client(), ends, budget))
        };
        let seek = plan_starts(&mut committed, ends.as_ref(), from_log_start);
        Prepared {
            list: committed,
            to_commit: TopicPartitionList::new(),
            seek,
        }
    }

    /// Seek on consumer `k`, or through [`seek_with`](Self::seek_with) under
    /// a test.
    fn seek(
        &mut self,
        k: usize,
        list: TopicPartitionList,
        budget: Duration,
    ) -> KafkaResult<TopicPartitionList> {
        #[cfg(test)]
        {
            Self::before_call(&mut self.on_broker_call, BrokerCall::Seek { k, budget });
            if let Some(seek) = &mut self.seek_with {
                return seek(list, budget);
            }
        }
        self.members[k].consumer.seek_partitions(list, budget)
    }

    /// Seek each partition consumer `k` holds in `validating` again. One whose
    /// seek is accepted is resumed, unless the runtime paused its lane. A
    /// partition the consumer no longer holds is dropped.
    fn validate(&mut self, k: usize) {
        let member = &mut self.members[k];
        if member.validating.is_empty() {
            return;
        }
        let held: FastSet<i32> = member
            .assignment
            .values()
            .chain(member.revoking.values())
            .copied()
            .collect();
        member.validating.retain(|p| held.contains(p));
        if member.validating.is_empty() {
            return;
        }
        let topic = self.config.topic.clone();
        let name = |p: &i32| (topic.clone(), *p);
        let list = member.validating.seek_list(name);
        let refused = seek_starts(list, RETRY_SEEK_WAIT, |list, budget| {
            self.seek(k, list, budget)
        });
        let now = self.clock.now();
        let member = &mut self.members[k];
        let accepted = tracing::warn_span!("consumer", consumer = k)
            .in_scope(|| member.validating.settle(&refused, name, now));
        let resume = member.resumable(accepted);
        if resume.is_empty() {
            return;
        }
        let tpl = self.tpl_for(resume);
        if let Err(e) = self.members[k].consumer.resume(&tpl) {
            tracing::error!(consumer = k, error = %e, "resume after a seek failed");
        }
    }

    /// Record the loss of the source's last partitions, opening the window
    /// `assignment_timeout` governs, or naming the latest event when that
    /// window is already open. The instant is the first loss, so a run of
    /// rebalance events with no assignment between them does not extend the
    /// deadline.
    ///
    /// Before the first assignment the wait already runs from `open`, and a
    /// loss there leaves it and its deadline alone: a source that has never
    /// been assigned anything is starting up, whatever the group reports in the
    /// meantime.
    fn note_assignment_loss(&mut self, cause: String) {
        if !self.saw_first_assignment {
            return;
        }
        match &mut self.assignment_wait {
            Some(wait) => wait.cause = Some(cause),
            None => {
                self.assignment_wait = Some(AssignmentWait {
                    since: self.clock.now(),
                    cause: Some(cause),
                })
            }
        }
    }

    /// Once `startup_timeout` has passed, let `assignment_timeout` govern the
    /// wait if the group has taken every consumer's join. The group completes a
    /// join only when its rebalance ends, which waits for a dead member's session
    /// to time out and for a live member to give up its partitions.
    ///
    /// A static member has no member id until its join completes, so near
    /// `startup_timeout` the source asks the group coordinator about it.
    ///
    /// The startup deadline stays when a start position keeps failing, and when
    /// `assignment_timeout` has passed too.
    fn extend_a_taken_join(&mut self) {
        let Some(wait) = &mut self.assignment_wait else {
            return;
        };
        if wait.cause.is_some() {
            return;
        }
        for member in &mut self.members {
            member.join_taken = member.join_taken || member.has_member_id();
        }
        let now = self.clock.now();
        let waited = now.saturating_duration_since(wait.since);
        let timeout = self.config.startup_timeout;
        let lead = JOIN_QUERY_LEAD.min(timeout / 2);
        // The limit goes to librdkafka in whole milliseconds, so a shorter one
        // would be zero.
        let limit = lead.max(Duration::from_millis(1));
        if !timeout.is_zero()
            && waited >= timeout - lead
            && let Some((_, instance)) = self.config.property(|key| key == "group.instance.id")
            && !instance.is_empty()
        {
            for member in self.members.iter_mut().filter(|m| !m.join_taken) {
                member.query_join(&self.config.group_id, instance, limit, now, waited);
            }
        }
        if !deadline_passed(timeout, waited)
            || deadline_passed(self.config.assignment_timeout, waited)
            || self.start_retry_at.is_some()
            || !self.members.iter().all(|m| m.join_taken)
        {
            return;
        }
        wait.cause = Some("joining the group".to_owned());
        tracing::warn!(
            group = %self.config.group_id,
            topic = %self.config.topic,
            ?waited,
            assignment_timeout = ?self.config.assignment_timeout,
            "the group has taken this source's join and the source has accepted no \
             assignment yet; waiting under `assignment_timeout`, which counts from \
             the start"
        );
    }

    /// Release consumer `k` with `unassign` and expect it to rejoin.
    fn release(&mut self, k: usize) {
        let member = &mut self.members[k];
        if let Err(e) = member.consumer.unassign() {
            tracing::warn!(consumer = k, error = %e, "unassign after drained revocation");
        }
        member.rejoin();
    }

    /// Move every consumer's live lanes to its `revoking` set and return
    /// their ids. Each consumer still owns these partitions until it calls
    /// `unassign` or assigns them again, so the runtime's post-drain final
    /// commit may store their offsets.
    fn revoke_all_live(&mut self) -> Vec<LaneId> {
        let mut lanes = Vec::new();
        for member in &mut self.members {
            for (lane, p) in member.assignment.drain() {
                member.revoking.insert(lane, p);
                lanes.push(lane);
            }
        }
        lanes
    }

    /// Feed the latest librdkafka statistics into the framework lag metrics
    /// and each consumer's `spate_kafka_source_*` families, and fail on an
    /// owned partition left off its leader past `misplaced_partition_timeout`.
    fn publish_stats(&mut self) -> Result<(), SourceError> {
        let reads_committed = self.config.reads_committed();
        for (k, member) in self.members.iter_mut().enumerate() {
            let Some(mut stats) = member.consumer.context().take_stats() else {
                continue;
            };
            fill_lag(
                &mut stats,
                &self.config.topic,
                &member.watermarks,
                reads_committed,
            );
            // Each consumer's snapshot carries every partition of the topic;
            // only its own are its to publish.
            let owned = member.live_partition_ids();
            if let Some(metrics) = self.metrics.as_ref() {
                publish_lag(&stats, &self.config.topic, &owned, metrics);
            }
            if let Some(stats_metrics) = member.stats.as_mut() {
                stats_metrics.update(&stats, &self.config.topic, &owned);
            }
            let topic = &self.config.topic;
            let held = |p| crate::metrics::is_owned(&owned, p);
            if let Some(stuck) = member.leaders.check(&stats, topic, held) {
                return Err(SourceError::fatal(format!(
                    "consumer {k}: {}, so the partition is not being consumed, and a restart \
                     resumes it from its committed offset",
                    stuck.describe(topic, "fetched from")
                )));
            }
        }
        Ok(())
    }

    /// Poll every consumer once. A record that reaches a main queue is a fatal
    /// error. The first fatal error, else the first poll error, is returned
    /// after every consumer has been served, so a failing one does not starve
    /// the others of their rebalance callbacks and `max.poll.interval.ms`.
    fn poll_consumers(&mut self, timeout: Duration) -> Result<(), SourceError> {
        let n = self.members.len();
        let start = self.poll_start;
        self.poll_start = (start + 1) % n;
        let mut first_error = None;
        for (k, wait) in poll_order(start, n, timeout) {
            let consumer = Arc::clone(&self.members[k].consumer);
            #[cfg(test)]
            let polled = match self.take_injected_poll_error(k) {
                Some(e) => Some(Err(e)),
                None => consumer.poll(wait),
            };
            #[cfg(not(test))]
            let polled = consumer.poll(wait);
            match polled {
                None => {}
                Some(Ok(msg)) => {
                    // `accept_assignment` leaves no assigned partition unsplit, so
                    // no record should arrive here. No lane has this one, and taking it moved the
                    // position past it, where an idle lane could retire its
                    // offset. The runtime still commits on its way out, so
                    // `commit` has to refuse the partition.
                    //
                    // INV-1 exemption: an offset past this record that was stored
                    // before this poll is still committed, and a restart then
                    // skips the record. The client commits stored offsets on its
                    // own, and `disown` does not remove one. Only a queue split
                    // after its records were fetched gives that order. Nothing
                    // counts it.
                    let (partition, offset) = (msg.partition(), msg.offset());
                    self.members[k].disown(partition);
                    keep_reported(
                        &mut first_error,
                        SourceError::fatal(format!(
                            "consumer {k}: the client delivered offset {offset} of partition \
                             {partition} outside its lane, so the pipeline did not read it, and a \
                             restart resumes the partition from its committed offset"
                        )),
                    );
                }
                Some(Err(e)) => {
                    let error = self.poll_error(k, &consumer, &e);
                    keep_reported(&mut first_error, error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Classify consumer `k`'s poll error and record it for the deadline
    /// error. Permanent broker-side failures (authorization revoked, deleted
    /// topic, unsupported protocol, a rejected TLS handshake, a client
    /// librdkafka has failed) must fail fast rather than retry forever behind
    /// a green health probe.
    fn poll_error(
        &mut self,
        k: usize,
        consumer: &BaseConsumer<SourceContext>,
        e: &rdkafka::error::KafkaError,
    ) -> SourceError {
        let code = e.rdkafka_error_code();
        let text = code.and_then(|code| consumer.context().take_error(code));
        let mut error = crate::error::poll_error(
            "consumer poll",
            e,
            self.members[k].saw_first_assignment,
            text.as_deref(),
        );
        // librdkafka's fencing text does not name the instance.
        if let rdkafka::error::KafkaError::MessageConsumptionFatal(
            rdkafka::error::RDKafkaErrorCode::FencedInstanceId,
        ) = e
            && let Some((_, id)) = self.config.property(|key| key == "group.instance.id")
        {
            error = error.map_reason(|mut reason| {
                reason.push_str(&format!(" (group.instance.id {id:?})"));
                reason
            });
        }
        // `AllBrokersDown` can follow the failure that took the last broker
        // down, and would otherwise hide it from the deadline error.
        if code != Some(rdkafka::error::RDKafkaErrorCode::AllBrokersDown) {
            self.last_consumer_error = Some((Stopwatch::start(&*self.clock), error.clone()));
        }
        error
    }

    /// The next rebalance intent to act on and its consumer: a revocation or
    /// an error on any consumer before any assignment. Each consumer's own
    /// intents are taken in order, and order across consumers follows the
    /// index.
    fn next_intent(&self) -> Option<(usize, Intent)> {
        let mut assign = None;
        for (k, member) in self.members.iter().enumerate() {
            let ctx = member.consumer.context();
            let mut intents = ctx.intents.lock().expect("intent lock");
            // A pileup means rebalances arrived faster than they completed,
            // which is the precondition under which a stale intent *could* be
            // acted on after the group moved past it, though some shapes are
            // benign (an error with the fresh rejoin assignment already
            // queued behind it). It is surfaced loudly either way.
            if intents.len() > 1 {
                let queued: Vec<&'static str> = intents.iter().map(Intent::kind).collect();
                tracing::warn!(
                    consumer = k,
                    queued = ?queued,
                    "rebalance intents piled up; completing one per poll"
                );
            }
            match intents.front() {
                Some(Intent::Assign(_)) => {
                    if assign.is_none() {
                        assign = Some(k);
                    }
                }
                Some(_) => return intents.pop_front().map(|i| (k, i)),
                None => {}
            }
        }
        let k = assign?;
        let intent = self.members[k]
            .consumer
            .context()
            .intents
            .lock()
            .expect("intent lock")
            .pop_front()?;
        Some((k, intent))
    }

    /// Act on consumer `k`'s rebalance intent.
    fn on_intent(
        &mut self,
        k: usize,
        intent: Intent,
    ) -> Result<SourceEvent<KafkaLane>, SourceError> {
        match intent {
            Intent::Assign(tpl) => {
                // Eager assignment replaces whatever the consumer held.
                self.members[k].revoking.clear();
                self.members[k].revoke_arrived = false;
                self.members[k].phase = Phase::Held(tpl);
                if self.hold_since.is_none() {
                    self.hold_since = Some(self.clock.now());
                }
                Ok(SourceEvent::Idle)
            }
            Intent::Revoke(_) => {
                // Eager rebalancing revokes every member that has answered its
                // last assignment, so every such consumer of this source is
                // revoked in this rebalance. Draining them all on the first
                // revocation keeps a rebalance to one drain: draining each on
                // its own event
                // would leave the later consumers unrevoked, and the group
                // waiting for them, through every earlier drain.
                let lanes = self.revoke_all_live();
                for member in &mut self.members {
                    if !matches!(member.phase, Phase::Held(_)) {
                        member.phase = Phase::Joining;
                    }
                }
                if lanes.is_empty() {
                    // Nothing live: this consumer's partitions were drained
                    // with an earlier consumer's revocation, or it held none.
                    self.release(k);
                    self.note_assignment_loss("a revocation".to_owned());
                    return Ok(SourceEvent::Idle);
                }
                // The lag series are deliberately NOT pruned here. These
                // partitions are still being drained and committed, and an
                // eager rebalance revokes everything before handing most of
                // it back, so zeroing now would blank the whole family for a
                // rebalance that changed nothing. The prune happens once the
                // new assignment is accepted.
                self.members[k].revoke_arrived = true;
                self.after_drain = Some(AfterDrain::Release);
                let barrier = DrainBarrier::new(lanes.len());
                Ok(SourceEvent::LanesRevoked { lanes, barrier })
            }
            Intent::Error(code) => {
                // The callback already released consumer `k`'s ownership with
                // `unassign` (the contract for the arbitrary-error event), so
                // it holds nothing: each of its live lanes is dead and must be
                // drained by the runtime before the error is reported. Unlike
                // an ordinary revocation, ownership is already gone, so
                // `commit` refuses the drained watermarks and that work
                // replays; delivery stays at-least-once. The other consumers
                // keep their lanes.
                let member = &mut self.members[k];
                let lanes: Vec<LaneId> = member.assignment.keys().copied().collect();
                member.assignment.clear();
                member.rejoin();
                if self.holds_no_lanes() {
                    self.note_assignment_loss("a rebalance error".to_owned());
                    let error = self.rebalance_error(k, code);
                    self.last_consumer_error = Some((Stopwatch::start(&*self.clock), error));
                }
                self.prune_partition_series();
                if lanes.is_empty() {
                    return Err(self.rebalance_error(k, code));
                }
                self.pending_error = Some((k, code));
                let barrier = DrainBarrier::new(lanes.len());
                Ok(SourceEvent::LanesRevoked { lanes, barrier })
            }
        }
    }

    /// Accept the held assignments once every consumer of the rebalance has
    /// one, or once `ASSIGN_HOLD` has passed. One that arrives while lanes are
    /// live starts a new epoch instead: every live lane is revoked, and once
    /// drained every consumer's partitions are accepted again together, since
    /// the runtime admits a lane set only as a whole. [`Self::accept_held`]
    /// states what happens to offers that overlap.
    fn settle_held(&mut self) -> Result<SourceEvent<KafkaLane>, SourceError> {
        // Waiting on the pace. A reassign still armed here came due during this
        // call's poll, and runs at the top of the next: accepting these offers
        // alone would drop the other consumers'.
        if self.start_retry_pending() || self.after_drain.is_some() {
            return Ok(SourceEvent::Idle);
        }
        if !self
            .members
            .iter()
            .any(|m| matches!(m.phase, Phase::Held(_)))
        {
            return Ok(SourceEvent::Idle);
        }
        if !self.holds_no_lanes() {
            let lanes = self.revoke_all_live();
            tracing::warn!(
                lanes = lanes.len(),
                "an assignment arrived while other consumers held lanes; \
                 draining them to admit every consumer's partitions together"
            );
            self.after_drain = Some(AfterDrain::Reassign);
            let barrier = DrainBarrier::new(lanes.len());
            return Ok(SourceEvent::LanesRevoked { lanes, barrier });
        }
        let joining = self
            .members
            .iter()
            .any(|m| matches!(m.phase, Phase::Joining));
        let held_for = self.hold_since.map_or(Duration::ZERO, |since| {
            self.clock.now().saturating_duration_since(since)
        });
        if joining && held_for < ASSIGN_HOLD {
            return Ok(SourceEvent::Idle);
        }
        self.accept_held(false)
    }

    /// The injected error for consumer `k`'s poll, removed so it is returned
    /// once.
    #[cfg(test)]
    fn take_injected_poll_error(&mut self, k: usize) -> Option<rdkafka::error::KafkaError> {
        self.injected_poll_error
            .take_if(|(consumer, _)| *consumer == k)
            .map(|(_, e)| e)
    }

    /// Partitions consumer `k` may still store offsets for: its live
    /// assignment plus partitions being revoked but not yet released.
    #[cfg(test)]
    fn committable_partitions(&self, k: usize) -> Vec<i32> {
        let member = &self.members[k];
        member
            .assignment
            .values()
            .chain(member.revoking.values())
            .copied()
            .collect()
    }
}

/// The start offset to assign for one partition of a committed-offset
/// lookup, or `None` to keep the committed offset it returned. A partition
/// whose lookup failed gets `Offset::Stored`, never the reset policy.
pub(crate) fn start_offset(
    lookup: KafkaResult<()>,
    committed: Offset,
    uncommitted: Offset,
) -> Option<Offset> {
    match (lookup, committed) {
        (Ok(()), Offset::Offset(_)) => None,
        (Ok(()), Offset::Invalid) => Some(uncommitted),
        _ => Some(Offset::Stored),
    }
}

/// The start offset a listing names for one partition: only a concrete offset,
/// and never a negative one, which `assign` and a commit would read as logical.
///
/// # Errors
///
/// The element's failure, or `OffsetNotAvailable` for anything else.
fn listed_start(elem: &TopicPartitionListElem<'_>) -> KafkaResult<i64> {
    start_from(listed_offset(elem)?)
}

/// `offset` when it can start a partition. rdkafka reads a negative offset from
/// a reply as concrete, and refuses it in a list.
fn start_from(offset: i64) -> KafkaResult<i64> {
    if offset >= 0 {
        Ok(offset)
    } else {
        Err(KafkaError::MetadataFetch(
            RDKafkaErrorCode::OffsetNotAvailable,
        ))
    }
}

/// What a failure of `doing` means for the offer being settled.
///
/// # Errors
///
/// A code [`classify_start_error`] classes as fatal, naming `doing`.
fn start_failure(doing: &str, e: &KafkaError) -> Result<StartFailure, SourceError> {
    match e.rdkafka_error_code().map(classify_start_error) {
        Some(StartFailure::Fatal) => Err(SourceError::fatal(doing).with_source(e.clone())),
        Some(failure) => Ok(failure),
        None => Ok(StartFailure::Retry),
    }
}

/// A failed read of start positions: fatal, or the reason to retry. A read names
/// no member, so a code that would discard one offer retries them all.
fn read_failure<T>(doing: &str, e: &KafkaError) -> Result<Result<T, SourceError>, SourceError> {
    start_failure(doing, e)?;
    Ok(Err(retry_error(doing, e)))
}

/// The reason to retry a start after `doing` failed with `e`.
fn retry_error(doing: &str, e: &KafkaError) -> SourceError {
    SourceError::retryable(doing).with_source(e.clone())
}

/// Measure `consumer_lag` for each partition with a lane from the later of
/// librdkafka's committed offset and the one its assignment started at.
///
/// librdkafka resets its committed position only for a partition assigned at
/// its stored offset, and the source assigns concrete offsets. A partition
/// back on a consumer that committed it during an earlier assignment
/// therefore keeps that old commit until the consumer commits it again.
///
/// The assignment's commit stops counting once a batch of the lane starts
/// below it, and librdkafka's figure stands from then on. While it counts, a
/// commit above the end leaves the lag unknown.
fn fill_lag(
    stats: &mut Statistics,
    topic: &str,
    lanes: &FastMap<i32, Arc<Shared>>,
    reads_committed: bool,
) {
    let Some(topic) = stats.topics.get_mut(topic) else {
        return;
    };
    for (pid, p) in &mut topic.partitions {
        let end = if reads_committed {
            p.ls_offset
        } else {
            p.hi_offset
        };
        if let Some(lane) = lanes.get(pid)
            && let Some(at) = lane.committed
            && at >= 0
            && !lane.read_below.load(Ordering::Relaxed)
        {
            let basis = p.committed_offset.max(at);
            p.consumer_lag = if basis <= end { end - basis } else { -1 };
        }
    }
}

/// Translate one statistics snapshot into the framework's per-partition
/// consumer-lag series.
///
/// Free function rather than a method so it is reachable from a unit test:
/// `publish_stats` needs a live consumer, and this translation rendered a
/// permanent zero for as long as it went untested.
///
/// librdkafka reports `consumer_lag = -1` while the lag is unknown: before
/// the first commit, and for any partition whose leader has not answered yet
/// (`consumer_lag` is `(hi_offset or ls_offset) - committed_offset`; see the
/// librdkafka `STATISTICS.md`). Those partitions are skipped rather than
/// published as `0`, which would be indistinguishable from "caught up": a
/// maximally backlogged consumer would report no lag and every alert keyed on
/// it would stay green. A partition that has never reported a number is
/// therefore absent from the exposition, and one that reported before keeps
/// its last value.
///
/// `owned` restricts publication to the live assignment. The snapshot carries
/// every partition the client holds metadata for, so without this filter a
/// partition that moved to another member would keep being refreshed here and
/// a `sum` across the family would exceed *this member's* backlog. The filter
/// is one half of that; the other is
/// [`SourceMetrics::retain_partitions`](spate_core::metrics::SourceMetrics::retain_partitions),
/// which zeroes what the member lost. The exporter cannot delete a series,
/// so a partition left alone renders its last value forever.
// ANCHOR: lag
fn publish_lag(stats: &Statistics, topic: &str, owned: &[PartitionId], metrics: &SourceMetrics) {
    let Some(topic) = stats.topics.get(topic) else {
        return;
    };
    for (pid, p) in &topic.partitions {
        if p.consumer_lag >= 0
            && let Ok(part) = u32::try_from(*pid)
            && owned.contains(&PartitionId(part))
        {
            metrics.set_partition_lag(
                PartitionId(part),
                u64::try_from(p.consumer_lag).unwrap_or(0),
            );
        }
    }
}
// ANCHOR_END: lag

/// Whether `waited` is past `deadline`. A zero deadline is off and never passes.
fn deadline_passed(deadline: Duration, waited: Duration) -> bool {
    !deadline.is_zero() && waited > deadline
}

/// The fatal error for a member that has held no partitions for `waited`.
/// `None` while it is still inside the deadline, and whenever that deadline
/// is zero, which disables it.
///
/// `cause` selects the window. `None` is a member the group has not taken,
/// which `startup_timeout` bounds and whose error names the topic and the
/// brokers, the two things a pipeline that never joins usually has wrong.
/// `Some` is a member that lost its partitions, or one still waiting on a
/// first join the group has taken. `assignment_timeout` bounds both, and
/// the error names the group and `cause`.
///
/// `last_error` is the latest consumer error and its age when the error
/// is reported, which either message ends with.
///
/// Free function taking the elapsed time rather than a method reading the
/// clock, so a unit test pins the boundaries and the messages directly. The
/// same reason `publish_lag` is one.
fn assignment_deadline_error(
    config: &KafkaSourceConfig,
    brokers: &str,
    waited: Duration,
    cause: Option<&str>,
    last_error: Option<(Duration, &SourceError)>,
) -> Option<SourceError> {
    let deadline = match cause {
        None => config.startup_timeout,
        Some(_) => config.assignment_timeout,
    };
    if !deadline_passed(deadline, waited) {
        return None;
    }
    let mut reason = match cause {
        None => format!(
            "no partition assignment within {waited:?} \
             (topic {:?}, brokers {:?})",
            config.topic, brokers
        ),
        Some(cause) => format!(
            "no partition assignment for {waited:?} after {cause} \
             (group {:?}, topic {:?})",
            config.group_id, config.topic
        ),
    };
    Some(match last_error {
        Some((age, error)) => {
            reason.push_str(&format!("; last consumer error {age:?} ago"));
            SourceError::fatal(reason).with_source(error.clone())
        }
        None => SourceError::fatal(reason),
    })
}

fn fatal(what: &'static str) -> impl Fn(rdkafka::error::KafkaError) -> SourceError {
    move |e| SourceError::fatal(what).with_source(e)
}

impl Source for KafkaSource {
    type Lane = KafkaLane;

    fn component_type(&self) -> &str {
        crate::client::COMPONENT_TYPE
    }

    fn attach_metrics(&mut self, cx: SourceMetricsCtx) {
        self.metrics = cx.stage_metrics;
        // Registered only when statistics are enabled. With
        // `statistics_interval: 0s` librdkafka never emits a snapshot, so
        // registering the families would leave them frozen at their unset
        // default forever (e.g. `group_healthy 0`, a documented alert signal).
        let Some(meter) = cx
            .meter
            .filter(|_| !self.config.statistics_interval.is_zero())
        else {
            return;
        };
        let mut stats = Vec::new();
        // `open` refuses a consumer count it cannot allocate.
        if stats.try_reserve_exact(self.config.consumers).is_err() {
            return;
        }
        stats.extend((0..self.config.consumers).map(|k| {
            KafkaConsumerStatsMetrics::for_source_consumer(
                meter.clone(),
                cx.per_partition_detail,
                crate::config::Consumer::member(&self.config, k).1,
            )
        }));
        self.consumer_stats = stats;
    }

    fn open(&mut self, ctx: SourceCtx) -> Result<(), SourceError> {
        if !self.members.is_empty() {
            return Err(SourceError::fatal("open() called twice"));
        }
        crate::security::warn_sasl_plaintext(&self.store.rdkafka, &self.store_at);
        if self.config.statistics_interval.is_zero() {
            // Consumer lag is derived from the statistics snapshot and has no
            // other source, so disabling statistics removes a golden signal
            // outright. The series is then absent rather than frozen at a
            // `0` that reads as "caught up", but the absence must not be
            // silent.
            tracing::warn!(
                topic = %self.config.topic,
                "statistics disabled (statistics_interval: 0s): consumer lag \
                 and the spate_kafka_source_* families will not be published, \
                 and misplaced_partition_timeout is off"
            );
        }
        let mut members = Vec::new();
        members
            .try_reserve_exact(self.config.consumers)
            .map_err(|_| {
                let at = SectionPath::source(crate::client::COMPONENT_TYPE);
                let why = format!("{} consumers cannot be allocated", self.config.consumers);
                SourceError::fatal(at.invalid("consumers", why).to_string())
            })?;
        let ca_pem = crate::security::ca_bundle(&self.store.tls).map_err(|why| {
            SourceError::fatal(self.store_at.invalid("tls.root_ca", why).to_string())
        })?;
        let base = self
            .config
            .base(&self.store, crate::security::openssl_env_overrides())
            .trusting(ca_pem.as_deref());
        // Every consumer has the one `rdkafka` passthrough, so the first one's
        // bound is each one's.
        let first = crate::config::Consumer::member(&self.config, 0);
        let cc = base.config(&first);
        self.lookup_timeout = crate::client::committed_lookup_timeout(&cc);
        let misplaced_limit =
            crate::misplaced::fetch_limit(&cc, self.config.misplaced_partition_timeout);
        let mut consumer_stats = std::mem::take(&mut self.consumer_stats).into_iter();
        for k in 0..self.config.consumers {
            let role = crate::config::Consumer::member(&self.config, k);
            let stats = consumer_stats.next();
            let consumer: BaseConsumer<SourceContext> = base
                .create(&role, SourceHooks::default())
                .map_err(|reason| SourceError::fatal(format!("create consumer: {reason}")))?;
            consumer
                .subscribe(&[&self.config.topic])
                .map_err(fatal("subscribe"))?;
            members.push(Member {
                consumer: Arc::new(consumer),
                stats,
                assignment: FastMap::default(),
                revoking: FastMap::default(),
                revoke_arrived: false,
                saw_first_assignment: false,
                join_taken: false,
                join_query: None,
                next_join_query: None,
                phase: Phase::Joining,
                committed_at_assign: FastMap::default(),
                watermarks: FastMap::default(),
                validating: Validating::new(self.lookup_timeout),
                engine_paused: FastMap::default(),
                leaders: LeaderWatch::new(misplaced_limit),
                #[cfg(test)]
                generation: None,
                #[cfg(test)]
                member_id: None,
                #[cfg(test)]
                join_queries: Vec::new(),
                #[cfg(test)]
                join_answer: None,
            });
        }
        self.members = members;
        self.issuer = Some(ctx.issuer);
        // The startup window opens here, under `startup_timeout`.
        self.assignment_wait = Some(AssignmentWait {
            since: self.clock.now(),
            cause: None,
        });
        Ok(())
    }

    fn poll_events(&mut self, timeout: Duration) -> Result<SourceEvent<KafkaLane>, SourceError> {
        self.opened()?;
        self.extend_a_taken_join();
        // The assignment deadline first, so its error is reported in place of
        // anything the polls below return. With unreachable brokers each of
        // them reports a Retryable transport error, and a misconfigured
        // pipeline would retry forever instead of failing fast.
        if let Some(wait) = &self.assignment_wait
            && let Some(e) = assignment_deadline_error(
                &self.config,
                &self.store.brokers,
                self.clock.now().saturating_duration_since(wait.since),
                wait.cause.as_deref(),
                self.last_consumer_error
                    .as_ref()
                    .map(|(at, error)| (at.elapsed(&*self.clock), error)),
            )
        {
            return Err(e);
        }

        // Complete what the last surfaced revocation deferred: the runtime
        // has finished draining and committing by the time it calls
        // poll_events again.
        match self.after_drain.take() {
            Some(AfterDrain::Release) => {
                for k in 0..self.members.len() {
                    if self.members[k].revoke_arrived {
                        self.release(k);
                    }
                }
                if self.holds_no_lanes() {
                    self.note_assignment_loss("a revocation".to_owned());
                }
            }
            Some(AfterDrain::Reassign) if !self.start_retry_pending() => {
                return self.accept_held(true);
            }
            // That arm returns without polling, and the group needs the polls
            // while the retry waits.
            Some(AfterDrain::Reassign) => self.after_drain = Some(AfterDrain::Reassign),
            None => {}
        }

        // A rebalance error whose lanes were surfaced as revoked on the
        // previous call: the runtime has drained them, and ownership was
        // already released in the callback. Report the classified error;
        // librdkafka rejoins on its own and a fresh assignment follows.
        if let Some((k, code)) = self.pending_error.take() {
            return Err(self.rebalance_error(k, code));
        }

        // A fatal poll error returns before any intent is acted on. A
        // retryable one is already recorded and logged, so an intent's event
        // or error takes its place, and one consumer's transport errors do
        // not hold back another consumer's rebalance.
        let polled = match self.poll_consumers(timeout) {
            Err(e) if e.class() == ErrorClass::Fatal => return Err(e),
            polled => polled,
        };
        for k in 0..self.members.len() {
            self.validate(k);
        }
        self.land_client_pauses();
        self.publish_stats()?;

        // Rebalance intents recorded by the callbacks during the polls above
        // (or earlier ones). One per call: a revocation needs its runtime
        // choreography to complete before the next intent may be acted on.
        if let Some((k, intent)) = self.next_intent() {
            let event = self.on_intent(k, intent)?;
            if !matches!(event, SourceEvent::Idle) {
                return Ok(event);
            }
        }
        match self.settle_held()? {
            SourceEvent::Idle => polled.map(|()| SourceEvent::Idle),
            event => Ok(event),
        }
    }

    fn commit(&mut self, watermarks: &[(PartitionId, i64)]) -> Result<(), SourceError> {
        if watermarks.is_empty() {
            return Ok(());
        }
        self.opened()?;
        // Each watermark goes to the consumer that owns its partition: its
        // live assignment, or a partition being revoked but not yet released
        // by `unassign`. The revocation choreography drains and commits those
        // partitions while ownership is still valid. Dropping them here
        // would silently lose the offsets the drain produced, replaying that
        // work after the move. librdkafka refuses a store for a partition the
        // consumer does not hold without failing the call, so a watermark
        // sent to the wrong consumer would be lost the same way.
        let mut lists: Vec<TopicPartitionList> = (0..self.members.len())
            .map(|_| TopicPartitionList::new())
            .collect();
        let mut refused = 0;
        for (p, offset) in watermarks {
            match self.owner(*p) {
                Some((k, partition)) => {
                    lists[k]
                        .add_partition_offset(
                            &self.config.topic,
                            partition,
                            Offset::Offset(*offset),
                        )
                        .map_err(fatal("build offset list"))?;
                    if let Some(shared) = self.members[k].watermarks.get(&partition) {
                        shared.watermark.store(*offset, Ordering::Release);
                        let epoch = shared.epoch_before(*offset);
                        set_epoch(&mut lists[k], &self.config.topic, partition, epoch);
                    }
                }
                None => {
                    refused += 1;
                    tracing::debug!(
                        partition = p.0,
                        offset,
                        "skipping store for partition no longer owned"
                    );
                }
            }
        }
        if refused > 0 {
            // Normal in two situations, where the drained work replays: a drain
            // after a consumer's ownership was already released (a
            // rebalance-error revocation), and the exit after a record on the
            // main queue, which disowned its partition. The other watermarks
            // ride in the same call and are stored, so the call succeeds, and
            // without this line the refusal is invisible outside per-partition
            // DEBUG.
            tracing::warn!(
                refused,
                "refusing to store watermarks for partitions no longer owned; \
                 their work will replay"
            );
        }
        if refused == watermarks.len() {
            return Ok(());
        }
        for (member, tpl) in self.members.iter().zip(&lists) {
            if tpl.count() == 0 {
                continue;
            }
            member
                .consumer
                .store_offsets(tpl)
                .map_err(|e| SourceError::retryable("store offsets").with_source(e))?;
            if let Some(elem) = tpl.elements().into_iter().find(|e| e.error().is_err()) {
                let error = SourceError::retryable(format!(
                    "store offset for partition {}",
                    elem.partition()
                ));
                return Err(match elem.error() {
                    Err(e) => error.with_source(e),
                    Ok(()) => error,
                });
            }
        }
        Ok(())
    }

    fn flush_commits(&mut self) -> Result<(), SourceError> {
        self.opened()?;
        // Every commit is in flight before the first wait, and the waits share
        // one bound, so a flush takes as long as the slowest answer, up to
        // `COMMIT_TIMEOUT`. Every consumer commits, even after one
        // fails, so one consumer's failure does not hold back the others'
        // stored offsets.
        let mut sent = Vec::with_capacity(self.members.len());
        for (k, member) in self.members.iter().enumerate() {
            #[cfg(test)]
            Self::before_call(&mut self.on_broker_call, BrokerCall::CommitSent { k });
            #[cfg(not(test))]
            let _ = k;
            sent.push(send_commit(&member.consumer, None));
        }
        let until = self.clock.now() + COMMIT_TIMEOUT;
        let mut first_error = None;
        for (k, commit) in sent.into_iter().enumerate() {
            let waited = commit.and_then(|commit| self.await_commit(k, &commit, until));
            match waited {
                // Nothing stored since the last commit: not an error.
                Ok(())
                | Err(rdkafka::error::KafkaError::ConsumerCommit(
                    rdkafka::error::RDKafkaErrorCode::NoOffset,
                )) => {}
                Err(e) => {
                    // With one consumer the controller's line on the returned
                    // error says the same.
                    if self.members.len() > 1 {
                        tracing::warn!(
                            consumer = k,
                            error = %e,
                            "sync commit failed; this consumer's stored offsets may replay"
                        );
                    }
                    first_error.get_or_insert_with(|| {
                        SourceError::retryable("sync commit").with_source(e)
                    });
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Records the pause; `poll_events` pauses each partition at the client
    /// `CLIENT_PAUSE_WAIT` after it was paused, or after an earlier pause the
    /// runtime lifted with no poll of the partition since.
    fn pause(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let fresh = self.clock.now() + CLIENT_PAUSE_WAIT;
        let mut earliest: Option<Instant> = None;
        for member in &mut self.members {
            for l in lanes {
                let Some(&p) = member.assignment.get(l) else {
                    continue;
                };
                let now_polls = member.polls(p);
                let (at, polls) = match member.engine_paused.get(&p) {
                    Some(EnginePause::Due { .. } | EnginePause::Landed) => continue,
                    Some(&EnginePause::Lifted { at, polls }) if now_polls == polls => (at, polls),
                    Some(EnginePause::Lifted { .. }) | None => (fresh, now_polls),
                };
                member
                    .engine_paused
                    .insert(p, EnginePause::Due { at, polls });
                earliest = Some(earliest.map_or(at, |e| e.min(at)));
            }
        }
        if let Some(due) = earliest {
            self.client_pause_due = Some(self.client_pause_due.map_or(due, |d| d.min(due)));
        }
        Ok(())
    }

    fn resume(&mut self, lanes: &[LaneId]) -> Result<(), SourceError> {
        let mut resumable = Vec::with_capacity(lanes.len());
        for lane in lanes {
            for member in &mut self.members {
                if let Some(&p) = member.assignment.get(lane) {
                    // A pause that has not reached the client leaves nothing
                    // to resume there.
                    match member.engine_paused.get(&p) {
                        Some(&EnginePause::Due { at, polls }) => {
                            member
                                .engine_paused
                                .insert(p, EnginePause::Lifted { at, polls });
                            continue;
                        }
                        Some(EnginePause::Lifted { .. }) => continue,
                        Some(EnginePause::Landed) => {
                            member.engine_paused.remove(&p);
                        }
                        None => {}
                    }
                    // A partition waiting for its seek resumes once it is
                    // accepted.
                    if !member.validating.contains(&p) {
                        resumable.push(*lane);
                    }
                }
            }
        }
        self.for_owning_consumers(&resumable, "resume", |consumer, tpl| consumer.resume(tpl))
    }
}

impl KafkaSource {
    /// Pause at the client each partition whose runtime pause is due, one
    /// call per consumer, and drop the entries of partitions a consumer no
    /// longer holds live. A failed call leaves its partitions due for the next
    /// pass.
    fn land_client_pauses(&mut self) {
        let now = self.clock.now();
        if self.client_pause_due.is_none_or(|due| due > now) {
            return;
        }
        let mut next: Option<Instant> = None;
        for k in 0..self.members.len() {
            let member = &mut self.members[k];
            let live: FastSet<i32> = member.assignment.values().copied().collect();
            member.engine_paused.retain(|p, _| live.contains(p));
            let mut ready = Vec::new();
            for (&p, state) in &member.engine_paused {
                match *state {
                    EnginePause::Due { at, .. } if at <= now => ready.push(p),
                    EnginePause::Due { at, .. } => next = Some(next.map_or(at, |n| n.min(at))),
                    EnginePause::Lifted { .. } | EnginePause::Landed => {}
                }
            }
            if ready.is_empty() {
                continue;
            }
            ready.sort_unstable();
            let tpl = self.tpl_for(ready.iter().copied());
            let member = &mut self.members[k];
            match member.consumer.pause(&tpl) {
                Ok(()) => {
                    for p in &ready {
                        member.engine_paused.insert(*p, EnginePause::Landed);
                    }
                    tracing::debug!(
                        consumer = k,
                        partitions = %shown_partitions(&ready),
                        "paused partitions at the client"
                    );
                }
                Err(e) => {
                    next = Some(now);
                    spate_core::rate_limited_warn!(
                        self.client_pause_warn,
                        at: now,
                        consumer = k,
                        partitions = %shown_partitions(&ready),
                        error = %e,
                        "client pause failed; retrying on the next poll"
                    );
                }
            }
        }
        self.client_pause_due = next;
    }

    /// Apply `op` to each consumer with the partitions of `lanes` it holds
    /// live. librdkafka accepts a pause or resume for a partition the
    /// consumer does not hold and does nothing, so each partition must reach
    /// its own consumer.
    fn for_owning_consumers(
        &self,
        lanes: &[LaneId],
        what: &'static str,
        op: impl Fn(&BaseConsumer<SourceContext>, &TopicPartitionList) -> KafkaResult<()>,
    ) -> Result<(), SourceError> {
        for member in &self.members {
            let tpl = self.tpl_for(
                lanes
                    .iter()
                    .filter_map(|l| member.assignment.get(l).copied()),
            );
            if tpl.count() == 0 {
                continue;
            }
            op(&member.consumer, &tpl).map_err(|e| SourceError::retryable(what).with_source(e))?;
        }
        Ok(())
    }
}

/// Sets every consumer's context to complete revocations in the callback and
/// leave assignments to close, then serves the events queued on each consumer
/// and releases it with `unassign`.
///
/// Consumer close, inside `BaseConsumer::drop`, polls until the group
/// protocol completes and serves any rebalance still queued through the
/// callback. A deferred intent there would never be completed, so
/// `closing` is set first. Close also completes an assignment or a
/// revocation the source took and has not acknowledged, unless librdkafka
/// has marked that assignment lost. A lost revocation waits for the
/// application's `unassign`, and close would poll forever without it.
/// Under eager assignment `unassign` is valid in any group state, so
/// releasing a consumer with nothing pending costs nothing.
///
/// A queued assignment is served with no `assign`, and close completes it as
/// it does a held one. `unassign` answers a queued revocation without serving
/// its event, which would leave close to serve it as the group terminates,
/// where the callback can wait forever on a reply. Each consumer's queue is
/// served first, and a rebalance that queues after the serve stays close's to
/// serve.
impl Drop for KafkaSource {
    fn drop(&mut self) {
        for member in &self.members {
            member
                .consumer
                .context()
                .closing
                .store(true, Ordering::Release);
        }
        for (k, member) in self.members.iter().enumerate() {
            // After `unassign`, a queued revocation is a stale event for close.
            crate::client::serve_queued(&member.consumer);
            if let Err(e) = member.consumer.unassign() {
                tracing::warn!(consumer = k, error = %e, "unassign during source teardown failed");
            }
        }
        // Close can wait with no bound, on a silent group coordinator or after
        // a fatal error, so the pipeline still ends when its deadline says so.
        if !close_in_background(std::mem::take(&mut self.members), CLOSE_WAIT) {
            tracing::warn!(
                topic = %self.config.topic,
                "the consumers have not closed; they close in the background"
            );
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::disallowed_types,
    reason = "rdkafka's `Statistics` fields are std maps"
)]
mod tests {
    use super::*;
    use crate::testutil::meter::runtime_meter;
    use crate::testutil::mock::MockKafka;
    use rdkafka::error::RDKafkaErrorCode;
    use spate_core::checkpoint::Checkpointer;
    use spate_core::clock::TestClock;
    use spate_core::metrics::MetricRole;
    use spate_test::HANG;

    /// Put `source` on a frozen clock, and return the clock.
    fn freeze(source: &mut KafkaSource) -> Arc<TestClock> {
        let clock = TestClock::frozen();
        source.clock = SyncClock::new(Arc::clone(&clock) as _);
        clock
    }

    fn test_config() -> KafkaSourceConfig {
        let mut cfg = KafkaSourceConfig::new("orders", "test");
        cfg.statistics_interval = Duration::ZERO;
        // These tests accept offers against a refused broker, which under
        // the default `latest` would retry its committed offset lookup.
        cfg.rdkafka
            .insert("auto.offset.reset".to_string(), "earliest".to_string());
        cfg
    }

    fn test_store() -> KafkaStoreConfig {
        KafkaStoreConfig::new("localhost:9092")
    }

    /// `new()` runs the TLS guard: without the `tls` feature it refuses a
    /// store's security passthrough, and with it the source opens and creates
    /// its consumer.
    #[test]
    fn new_enforces_the_tls_guard() {
        use spate_core::checkpoint::Checkpointer;
        let mut store = test_store();
        store
            .rdkafka
            .insert("security.protocol".into(), "ssl".into());
        let built = KafkaSource::new(test_config(), store);
        if cfg!(feature = "tls") {
            let mut source = built.expect("tls build: new accepts the security config");
            let cp = Checkpointer::new();
            source
                .open(SourceCtx::new(cp.handle()))
                .expect("tls build: open succeeds");
        } else {
            let msg = built
                .expect_err("non-tls build: new refuses the security config")
                .to_string();
            assert!(msg.contains("kafka-tls"), "actionable: {msg}");
            assert!(msg.starts_with("kafka.rdkafka: "), "scoped: {msg}");
        }
    }

    /// A store's `tls.root_ca` the source cannot read, missing or holding no
    /// certificate, fails `open` at the key with core's reason, as a fatal
    /// error, before any consumer is built.
    #[cfg(feature = "tls")]
    #[test]
    fn open_refuses_an_unreadable_root_ca_at_the_key() {
        use spate_core::checkpoint::Checkpointer;
        let dir = tempfile::tempdir().unwrap();
        let not_pem = dir.path().join("not.pem");
        std::fs::write(&not_pem, "not a certificate").unwrap();
        for root_ca in [dir.path().join("missing.pem"), not_pem] {
            let mut store = test_store();
            store
                .rdkafka
                .insert("security.protocol".into(), "ssl".into());
            store.tls.root_ca = Some(root_ca.clone());
            let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
            let cp = Checkpointer::new();
            let err = source
                .open(SourceCtx::new(cp.handle()))
                .expect_err("the bundle cannot be built");
            assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
            let msg = err.to_string();
            assert!(err.reason().starts_with("kafka.tls.root_ca: "), "{msg}");
            let name = root_ca.file_name().unwrap().to_str().unwrap();
            assert!(msg.contains(name), "{msg}");
        }
    }

    /// A rejected passthrough value is absent from the consumer-creation
    /// error.
    #[test]
    fn open_omits_a_rejected_passthrough_value() {
        use spate_core::checkpoint::Checkpointer;
        let mut config = test_config();
        config
            .rdkafka
            .insert("partition.assignment.strategy".into(), "hunter2".into());
        let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
        let cp = Checkpointer::new();
        let err = source
            .open(SourceCtx::new(cp.handle()))
            .expect_err("librdkafka rejects the strategy");
        assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
        let msg = err.to_string();
        assert!(msg.contains("create consumer"), "{msg}");
        assert!(!msg.contains("hunter2"), "{msg}");
    }

    /// `new()` refuses a sub-millisecond `statistics_interval`. Regression
    /// for #1528.
    #[test]
    fn new_refuses_a_sub_millisecond_statistics_interval() {
        let mut config = test_config();
        config.statistics_interval = Duration::from_micros(500);
        let err = KafkaSource::new(config, test_store())
            .expect_err("new accepted a 500us statistics_interval")
            .to_string();
        assert!(err.contains("source.kafka.statistics_interval"), "{err}");
    }

    /// `new()` refuses a sub-millisecond `commit_interval` with an error that
    /// names the key and no passthrough value. Regression for #1661.
    #[test]
    fn new_refuses_a_sub_millisecond_commit_interval() {
        let mut config = test_config();
        config.commit_interval = Duration::from_micros(500);
        config.rdkafka.insert("client.id".into(), "hunter2".into());
        let err = KafkaSource::new(config, test_store())
            .expect_err("new accepted a 500us commit_interval")
            .to_string();
        assert!(err.contains("source.kafka.commit_interval"), "{err}");
        assert!(!err.contains("hunter2"), "{err}");
    }

    /// Reproduces the assignment bookkeeping of a partial revocation on
    /// consumer `k`: lanes for the revoked partitions move from `assignment`
    /// into `revoking`.
    fn revoke_lanes(source: &mut KafkaSource, k: usize, revoked: &[i32]) {
        let member = &mut source.members[k];
        let lanes: Vec<LaneId> = member
            .assignment
            .iter()
            .filter(|(_, p)| revoked.contains(p))
            .map(|(l, _)| *l)
            .collect();
        for lane in &lanes {
            if let Some(p) = member.assignment.remove(lane) {
                member.revoking.insert(*lane, p);
            }
        }
    }

    /// After a revocation the offsets of the partitions being revoked must
    /// still be committable, since they are drained and committed while the
    /// member still owns them, while truly unowned partitions stay filtered
    /// out.
    #[test]
    fn committable_partitions_include_revoking_until_released() {
        let mut source = opened_source(&[(0, 0), (1, 1), (2, 2), (3, 3)]);

        revoke_lanes(&mut source, 0, &[2, 3]);

        let mut owned = source.committable_partitions(0);
        owned.sort_unstable();
        assert_eq!(
            owned,
            vec![0, 1, 2, 3],
            "revoked partitions stay committable until unassign releases them"
        );

        // Releasing the revocation (what `unassign` completion does) removes
        // them: a late commit for a released partition is refused.
        source.members[0].revoking.clear();
        let mut owned = source.committable_partitions(0);
        owned.sort_unstable();
        assert_eq!(owned, vec![0, 1]);
    }

    /// An opened source against a broker that refuses connections, with `lanes`
    /// pre-seeded into the assignment map.
    fn opened_source(lanes: &[(u32, i32)]) -> KafkaSource {
        opened_source_with(test_config(), lanes)
    }

    /// [`opened_source`] with a configuration of the test's own. The lanes
    /// go to consumer 0.
    fn opened_source_with(cfg: KafkaSourceConfig, lanes: &[(u32, i32)]) -> KafkaSource {
        opened_consumers(cfg, &[lanes])
    }

    /// A source of `consumers` from `open`, against a broker that refuses
    /// connections, on a frozen clock, with no assignment yet.
    fn opened_unassigned(
        cfg: KafkaSourceConfig,
        consumers: usize,
    ) -> (KafkaSource, Arc<TestClock>) {
        let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        opened_unassigned_over(cfg, store, consumers)
    }

    /// [`opened_unassigned`] over `store`, whose brokers refuse connections.
    fn opened_unassigned_over(
        mut cfg: KafkaSourceConfig,
        store: KafkaStoreConfig,
        consumers: usize,
    ) -> (KafkaSource, Arc<TestClock>) {
        cfg.consumers = consumers;
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let clock = freeze(&mut source);
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        (source, clock)
    }

    /// An opened source with one consumer per entry of `lanes`, each with
    /// its entry's lanes pre-seeded and its assignment accepted.
    fn opened_consumers(cfg: KafkaSourceConfig, lanes: &[&[(u32, i32)]]) -> KafkaSource {
        let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        opened_consumers_over(cfg, store, lanes)
    }

    /// [`opened_consumers`] over `store`, whose brokers refuse connections.
    fn opened_consumers_over(
        cfg: KafkaSourceConfig,
        store: KafkaStoreConfig,
        lanes: &[&[(u32, i32)]],
    ) -> KafkaSource {
        let (mut source, _) = opened_unassigned_over(cfg, store, lanes.len());
        // A source that has had an assignment: past the startup window, so
        // `assignment_timeout` governs what follows.
        source.saw_first_assignment = true;
        source.assignment_wait = None;
        for (member, lanes) in source.members.iter_mut().zip(lanes) {
            member.saw_first_assignment = true;
            member.phase = Phase::Assigned;
            for &(lane, part) in *lanes {
                member.assignment.insert(LaneId(lane), part);
                source.next_lane = source.next_lane.max(lane + 1);
            }
        }
        source
    }

    /// Call `poll_events` once and assert that it yielded nothing: `Idle`,
    /// or the retryable `consumer poll` error of the refused broker.
    fn poll_quiet(source: &mut KafkaSource) {
        match source.poll_events(Duration::ZERO) {
            Ok(SourceEvent::Idle) => {}
            Err(e)
                if e.class() == ErrorClass::Retryable
                    && e.reason().starts_with("consumer poll") => {}
            other => panic!("expected nothing to happen, got {other:?}"),
        }
    }

    fn lane_ids(lanes: &[LaneId]) -> Vec<u32> {
        let mut ids: Vec<u32> = lanes.iter().map(|l| l.0).collect();
        ids.sort_unstable();
        ids
    }

    fn sorted(mut partitions: Vec<i32>) -> Vec<i32> {
        partitions.sort_unstable();
        partitions
    }

    fn tpl_of(partitions: &[i32]) -> TopicPartitionList {
        let mut tpl = TopicPartitionList::new();
        for p in partitions {
            tpl.add_partition("orders", *p);
        }
        tpl
    }

    /// Where the runtime's pause of `partition` on consumer 0 stands.
    fn client_pause(source: &KafkaSource, partition: i32) -> Option<EnginePause> {
        source.members[0].engine_paused.get(&partition).copied()
    }

    /// A second pause of a lane keeps the instant its first set, and the
    /// pause reaches the client once that instant comes.
    #[test]
    fn a_repeated_pause_keeps_its_first_instant() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// A pause of a lane whose pause has reached the client leaves it there,
    /// so the next resume reaches the client too.
    #[test]
    fn a_pause_after_one_that_landed_stays_landed() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT);
        poll_quiet(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// A pause lands on the first poll after it falls due, however late that
    /// poll comes.
    #[test]
    fn a_pause_lands_on_a_poll_after_its_instant() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT * 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// A pause that lands leaves one due later waiting for its own instant.
    #[test]
    fn a_landing_leaves_a_later_pause_due() {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.pause(&[LaneId(1)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
        assert!(matches!(
            client_pause(&source, 1),
            Some(EnginePause::Due { .. })
        ));
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
    }

    /// After a landing, the earliest of the pauses still due decides the
    /// next pass, so each lands at its own instant.
    #[test]
    fn the_earliest_remaining_pause_decides_the_next_landing() {
        let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        source.pause(&[LaneId(1)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        source.pause(&[LaneId(2)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 1), Some(EnginePause::Landed));
    }

    /// The log line for a landing names partitions up to the cap, and the
    /// pause still lands on every one.
    #[test]
    fn a_landing_logs_partitions_up_to_the_cap() {
        let lanes: Vec<(u32, i32)> = (0..65).zip(0..65).collect();
        let ids: Vec<LaneId> = lanes.iter().map(|&(lane, _)| LaneId(lane)).collect();
        let mut source = opened_source(&lanes);
        let clock = freeze(&mut source);
        source.pause(&ids).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT);
        let lines = spate_test::capture_logs(tracing::Level::DEBUG, || poll_quiet(&mut source));
        let landed: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("paused partitions at the client"))
            .collect();
        assert_eq!(landed.len(), 1, "{lines:#?}");
        assert!(landed[0].contains("partitions=0, 1, "), "{}", landed[0]);
        assert!(landed[0].contains(", 63 and 1 more"), "{}", landed[0]);
        for (_, partition) in lanes {
            assert_eq!(
                client_pause(&source, partition),
                Some(EnginePause::Landed),
                "partition {partition}"
            );
        }
    }

    /// A pause for a partition the consumer no longer holds is dropped when
    /// it falls due.
    #[test]
    fn a_landing_drops_a_pause_for_a_partition_no_longer_held() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        source.members[0].assignment.clear();
        clock.advance(CLIENT_PAUSE_WAIT);
        poll_quiet(&mut source);
        assert!(source.members[0].engine_paused.is_empty());
    }

    /// The runtime's resume ends a pause whether or not it reached the
    /// client, and nothing lands afterwards. A pause that had not landed is
    /// kept as lifted.
    #[test]
    fn resume_ends_a_pause_whether_or_not_it_landed() {
        let mut source = opened_source(&[(0, 0), (1, 1)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT);
        poll_quiet(&mut source);
        source.pause(&[LaneId(1)]).expect("pause");
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
        assert!(matches!(
            client_pause(&source, 1),
            Some(EnginePause::Due { .. })
        ));
        source.resume(&[LaneId(0), LaneId(1)]).expect("resume");
        assert_eq!(client_pause(&source, 0), None);
        assert!(matches!(
            client_pause(&source, 1),
            Some(EnginePause::Lifted { .. })
        ));
        clock.advance(CLIENT_PAUSE_WAIT);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), None);
        assert!(matches!(
            client_pause(&source, 1),
            Some(EnginePause::Lifted { .. })
        ));
    }

    /// A pause after one the runtime lifted, with no poll of the partition
    /// between them, keeps the first pause's instant.
    #[test]
    fn a_pause_with_no_poll_since_the_last_keeps_its_instant() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        // Polled before the first pause, and not between the two.
        let shared = Arc::new(Shared::new(None, -1));
        shared.polls.fetch_add(1, Ordering::Relaxed);
        source.members[0].watermarks.insert(0, shared);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.resume(&[LaneId(0)]).expect("resume");
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// A poll the pipeline thread makes after it resumes, before the source
    /// hears of the resume, starts the wait again: the poll count is taken
    /// when the pause begins.
    #[test]
    fn a_poll_before_the_source_hears_of_the_resume_starts_the_wait_again() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        let shared = Arc::new(Shared::new(None, -1));
        source.members[0].watermarks.insert(0, Arc::clone(&shared));
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        // The pipeline thread resumes on its own and polls the lane, then
        // pauses again before the controller's next pass.
        shared.polls.fetch_add(1, Ordering::Relaxed);
        source.resume(&[LaneId(0)]).expect("resume");
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert!(matches!(
            client_pause(&source, 0),
            Some(EnginePause::Due { .. })
        ));
    }

    /// A pause that takes back an instant already past lands on the next
    /// poll, even after a poll that found nothing due.
    #[test]
    fn a_reclaimed_instant_lands_on_the_next_poll() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.resume(&[LaneId(0)]).expect("resume");
        clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
        poll_quiet(&mut source);
        source.pause(&[LaneId(0)]).expect("pause");
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// After a poll restarts the wait, a later pause with no poll since keeps
    /// the restarted instant.
    #[test]
    fn a_restarted_wait_is_kept_across_a_later_unpolled_pause() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        let shared = Arc::new(Shared::new(None, -1));
        source.members[0].watermarks.insert(0, Arc::clone(&shared));
        source.pause(&[LaneId(0)]).expect("pause");
        source.resume(&[LaneId(0)]).expect("resume");
        shared.polls.fetch_add(1, Ordering::Relaxed);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.resume(&[LaneId(0)]).expect("resume");
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// A poll of the partition between two pauses starts the wait again.
    #[test]
    fn a_poll_between_pauses_starts_the_wait_again() {
        let mut source = opened_source(&[(0, 0)]);
        let clock = freeze(&mut source);
        let shared = Arc::new(Shared::new(None, -1));
        source.members[0].watermarks.insert(0, Arc::clone(&shared));
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 2);
        source.resume(&[LaneId(0)]).expect("resume");
        shared.polls.fetch_add(1, Ordering::Relaxed);
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        source.pause(&[LaneId(0)]).expect("pause");
        clock.advance(CLIENT_PAUSE_WAIT / 4);
        poll_quiet(&mut source);
        assert!(matches!(
            client_pause(&source, 0),
            Some(EnginePause::Due { .. })
        ));
        clock.advance(CLIENT_PAUSE_WAIT * 3 / 4);
        poll_quiet(&mut source);
        assert_eq!(client_pause(&source, 0), Some(EnginePause::Landed));
    }

    /// [`test_config`] under `latest`.
    fn latest_config() -> KafkaSourceConfig {
        let mut cfg = test_config();
        cfg.rdkafka
            .insert("auto.offset.reset".to_string(), "latest".to_string());
        cfg
    }

    /// With no time left, `latest` holds the offer, since leaving the start to
    /// librdkafka would start the partition at its end. `earliest` leaves it.
    #[test]
    fn no_budget_leaves_the_offer_held() {
        let (mut source, _clock) = opened_unassigned(latest_config(), 1);
        let offers = [(0, tpl_of(&[0]))];
        let now = source.clock.now();
        assert!(matches!(
            source.read_latest_starts(&offers, now),
            Ok(Err(_))
        ));
        let (mut source, _clock) = opened_unassigned(test_config(), 1);
        let now = source.clock.now();
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let list = source.start_positions(0, &offers[0].1, now).list;
            assert_eq!(
                list.elements()[0].offset(),
                offers[0].1.elements()[0].offset()
            );
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        for part in ["consumer=0", "no time left", "`orders` partition 0"] {
            assert!(lines[0].contains(part), "{part}: {lines:#?}");
        }
    }

    /// An offer of a partition of another topic stops the run under every
    /// `auto.offset.reset` and ahead of the assign, which would fetch that
    /// topic. Regression for #1779.
    #[test]
    fn an_offer_on_another_topic_is_fatal() {
        // librdkafka crashes assigning a name past its 512-byte limit.
        let long = "t".repeat(600);
        // `test_config` sets `earliest`.
        let mut on_error = test_config();
        on_error
            .rdkafka
            .insert("auto.offset.reset".to_string(), "error".to_string());
        for (config, topic) in [
            (test_config(), "other"),
            (on_error, "other"),
            (latest_config(), "other"),
            (test_config(), long.as_str()),
        ] {
            let (mut source, _clock) = opened_unassigned(config, 1);
            let mut other = TopicPartitionList::new();
            other.add_partition(topic, 0);
            source.members[0].phase = Phase::Held(other);
            let Err(e) = source.accept_held(false) else {
                panic!("the offer was accepted");
            };
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(
                e.to_string()
                    .contains("a partition of a topic other than `orders`"),
                "{e}"
            );
            let assigned = source.members[0].consumer.assignment().expect("assignment");
            assert_eq!(
                assigned.count(),
                0,
                "the consumer was assigned {assigned:?}"
            );
        }
    }

    /// An offer on another topic is named as that, where its partition number
    /// is also in a peer's offer on the configured topic.
    #[test]
    fn an_offer_on_another_topic_is_named_beside_a_peer_s_same_partition() {
        let (mut source, _clock) = opened_unassigned(test_config(), 2);
        let mut ours = TopicPartitionList::new();
        ours.add_partition("orders", 0);
        let mut other = TopicPartitionList::new();
        other.add_partition("other", 0);
        source.members[0].phase = Phase::Held(ours);
        source.members[1].phase = Phase::Held(other);
        let Err(e) = source.accept_held(false) else {
            panic!("the offers were accepted");
        };
        assert!(
            e.to_string()
                .contains("a partition of a topic other than `orders`"),
            "{e}"
        );
    }

    /// An empty offer is answered with no lookup, so a consumer with no
    /// partitions never holds an accept under `latest`, whatever the broker
    /// answers. The broker here refuses connections.
    #[test]
    fn an_empty_offer_needs_no_lookup_under_latest() {
        let (mut source, _clock) = opened_unassigned(latest_config(), 1);
        source.members[0].phase = Phase::Held(TopicPartitionList::new());
        assert!(matches!(source.accept_held(false), Ok(SourceEvent::Idle)));
        assert!(source.start_retry_at.is_none());
        assert!(matches!(source.members[0].phase, Phase::Assigned));
    }

    /// A negative offset in a listing's reply is no start, for the partition
    /// to be retried with no error from building the next list.
    #[test]
    fn a_negative_listing_is_no_start() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition("orders", 0);
        // SAFETY: the list owns one element. A reply writes the offset straight
        // into it, past the check `set_offset` makes.
        unsafe { (*(*tpl.ptr()).elems).offset = -3 };
        assert!(listed_start(&tpl.elements()[0]).is_err());
    }

    /// Only a concrete offset that is not negative is a start.
    #[test]
    fn the_listing_is_read_as_a_start() {
        let elem = |offset: Offset| {
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset("orders", 0, offset)
                .expect("offset");
            listed_start(&tpl.elements()[0]).ok()
        };
        assert_eq!(elem(Offset::Offset(0)), Some(0));
        assert_eq!(elem(Offset::Offset(5)), Some(5));
        assert_eq!(elem(Offset::End), None);
        assert_eq!(elem(Offset::Invalid), None);
        assert_eq!(start_from(0).ok(), Some(0));
        assert_eq!(start_from(-3).ok(), None);
    }

    mod consumers {
        use super::*;
        use spate_core::source::SourceLane;
        use spate_test::HANG;
        use std::sync::atomic::{AtomicBool, AtomicUsize};

        /// `new` refuses a consumer count of zero.
        #[test]
        fn new_refuses_zero_consumers() {
            let mut config = test_config();
            config.consumers = 0;
            let err = KafkaSource::new(config, test_store())
                .expect_err("new accepted zero consumers")
                .to_string();
            assert!(err.contains("source.kafka.consumers"), "{err}");
        }

        /// A poll reports its first fatal error, else its first error.
        #[test]
        fn a_poll_reports_its_first_fatal_error_else_its_first() {
            let err = SourceError::from_class;
            let reported = |errors: Vec<SourceError>| {
                let mut kept = None;
                for e in errors {
                    keep_reported(&mut kept, e);
                }
                kept.expect("a poll keeps an error").reason().to_owned()
            };
            let (r, f) = (ErrorClass::Retryable, ErrorClass::Fatal);
            assert_eq!(reported(vec![err(r, "r0"), err(r, "r1")]), "r0");
            assert_eq!(reported(vec![err(r, "r0"), err(f, "f1")]), "f1");
            assert_eq!(reported(vec![err(f, "f0"), err(r, "r1")]), "f0");
            assert_eq!(reported(vec![err(f, "f0"), err(f, "f1")]), "f0");
        }

        /// One `poll_events` call polls every consumer once and spends the
        /// caller's timeout once, on the last of them, starting where the
        /// caller says.
        #[test]
        fn poll_order_spends_one_timeout() {
            let t = Duration::from_millis(50);
            assert_eq!(poll_order(0, 1, t).collect::<Vec<_>>(), [(0, t)]);
            assert_eq!(
                poll_order(2, 4, t).collect::<Vec<_>>(),
                [
                    (2, Duration::ZERO),
                    (3, Duration::ZERO),
                    (0, Duration::ZERO),
                    (1, t)
                ]
            );
        }

        /// The poll order rotates its start from one call to the next.
        #[test]
        fn the_first_consumer_polled_rotates() {
            let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
            let mut starts = Vec::new();
            for _ in 0..4 {
                starts.push(source.poll_start);
                let _ = source.poll_events(Duration::ZERO);
            }
            assert_eq!(starts, [0, 1, 2, 0]);
        }

        /// Each consumer may store offsets for its own partitions only,
        /// including those it is revoking but has not released.
        #[test]
        fn committable_partitions_are_per_consumer() {
            let mut source =
                opened_consumers(test_config(), &[&[(0, 0), (1, 1)], &[(2, 2), (3, 3)]]);
            assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
            assert_eq!(sorted(source.committable_partitions(1)), [2, 3]);

            revoke_lanes(&mut source, 1, &[3]);
            assert_eq!(sorted(source.committable_partitions(1)), [2, 3]);
            source.members[1].revoking.clear();
            assert_eq!(sorted(source.committable_partitions(1)), [2]);
            assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
        }

        /// A rebalance error on one consumer revokes that consumer's lanes
        /// only, then reports the error. The other consumer keeps its lanes
        /// and may still commit.
        #[test]
        fn a_rebalance_error_on_one_consumer_revokes_its_scope() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            push_intent_to(
                &source,
                1,
                Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
            );

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                    assert_eq!(lane_ids(&lanes), [1]);
                }
                other => panic!("expected the erroring consumer's lanes revoked, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(0), [0]);
            assert!(source.committable_partitions(1).is_empty());
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert!(e.reason().contains("rebalance error"), "{e}");
                }
                other => panic!("expected the error, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(0), [0]);
        }

        /// Eager rebalancing revokes every consumer, so the first revocation
        /// drains every consumer's lanes at once, and each consumer may still
        /// commit until its own revocation arrives and releases it. A
        /// revocation arriving after the drain releases its consumer with no
        /// second drain.
        #[test]
        fn a_revoke_on_one_consumer_revokes_every_consumers_lanes() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, barrier }) => {
                    assert_eq!(lane_ids(&lanes), [0, 1]);
                    assert_eq!(barrier.remaining(), 2);
                }
                other => panic!("expected every lane revoked, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(0), [0]);
            assert_eq!(source.committable_partitions(1), [1]);

            // The runtime has drained: consumer 0 is released, consumer 1
            // still owns its partition until its own revocation arrives.
            poll_quiet(&mut source);
            assert!(source.members[0].revoking.is_empty());
            assert!(source.committable_partitions(0).is_empty());
            assert_eq!(source.committable_partitions(1), [1]);

            push_intent_to(&source, 1, Intent::Revoke(tpl_of(&[1])));
            poll_quiet(&mut source);
            assert!(source.members[1].revoking.is_empty(), "no second drain");
            assert!(source.committable_partitions(1).is_empty());
        }

        /// Each consumer's assignment is held until every consumer of the
        /// rebalance has one, then accepted together. Past `ASSIGN_HOLD` the
        /// held ones are accepted without the consumers still joining.
        #[test]
        fn assignments_are_held_until_every_consumer_has_one() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            for member in &mut source.members {
                member.phase = Phase::Joining;
            }
            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
            assert!(matches!(source.members[1].phase, Phase::Joining));

            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(
                source
                    .members
                    .iter()
                    .all(|m| matches!(m.phase, Phase::Assigned))
            );

            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            let clock = freeze(&mut source);
            for member in &mut source.members {
                member.phase = Phase::Joining;
            }
            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
            clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
            poll_quiet(&mut source);
            assert!(
                matches!(source.members[0].phase, Phase::Held(_)),
                "inside the hold"
            );
            clock.advance(Duration::from_millis(1));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Assigned));
            assert!(matches!(source.members[1].phase, Phase::Joining));
        }

        /// An assignment that arrives while another consumer has live lanes
        /// drains them, then accepts every consumer's partitions together as
        /// one new lane set with fresh lane ids.
        /// A new assignment of a partition drops the runtime's pause of it
        /// that had not reached the client, so the new lane is fetched.
        #[test]
        fn a_new_assignment_drops_a_pause_not_yet_landed() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            let clock = freeze(&mut source);
            source.pause(&[LaneId(0)]).expect("pause");
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::LanesRevoked { .. })
            ));
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::LanesAssigned(_))
            ));
            clock.advance(CLIENT_PAUSE_WAIT);
            poll_quiet(&mut source);
            assert!(source.members[0].engine_paused.is_empty());
        }

        #[test]
        fn an_assignment_while_lanes_are_live_starts_a_new_epoch() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
                other => panic!("expected the live lanes drained, got {other:?}"),
            }
            assert_eq!(
                source.committable_partitions(0),
                [0],
                "still owned while draining"
            );
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    let assigned: Vec<(u32, u32)> =
                        lanes.iter().map(|l| (l.id().0, l.partition().0)).collect();
                    assert_eq!(assigned, [(1, 0)]);
                }
                other => panic!("expected one new lane set, got {other:?}"),
            }
            assert!(
                source
                    .members
                    .iter()
                    .all(|m| matches!(m.phase, Phase::Assigned))
            );
        }

        /// Two consumers offered one partition in one generation is a broken
        /// assignment.
        #[test]
        fn a_partition_in_two_held_assignments_is_fatal() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Held(tpl_of(&[3]));
            source.members[1].phase = Phase::Held(tpl_of(&[1, 3]));
            source.members[0].generation = Some(7);
            source.members[1].generation = Some(7);
            match source.settle_held() {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal);
                    assert!(
                        e.reason().contains("partition 3")
                            && e.reason().contains("consumers 0 and 1")
                            && e.reason().contains("generation 7"),
                        "{e}"
                    );
                }
                other => panic!("expected a fatal error, got {other:?}"),
            }
        }

        /// Offers of `partitions` per consumer, each held at `generation`.
        fn hold_offers(
            source: &mut KafkaSource,
            offers: &[(usize, &[i32], i32)],
        ) -> Vec<(usize, TopicPartitionList)> {
            offers
                .iter()
                .map(|&(k, partitions, generation)| {
                    source.members[k].generation = Some(generation);
                    (k, tpl_of(partitions))
                })
                .collect()
        }

        /// An offer is stale below the newest generation among the offers, or
        /// with no generation at all, whatever its consumer's index.
        #[test]
        fn stale_offers_compare_generations() {
            assert_eq!(stale_offers(&[(0, 5), (1, 6)]), [0]);
            assert_eq!(stale_offers(&[(0, 6), (1, 5)]), [1]);
            assert_eq!(stale_offers(&[(0, 7), (1, 7)]), [] as [usize; 0]);
            assert_eq!(stale_offers(&[(0, 0), (1, 0)]), [] as [usize; 0]);
            assert_eq!(stale_offers(&[(0, -1), (1, -1)]), [0, 1]);
            assert_eq!(stale_offers(&[(0, -1), (1, 3)]), [0]);
        }

        /// Of two offers carrying a partition, the one below the newer
        /// generation is the one discarded, on either consumer, with one warn
        /// naming the consumer and both generations. Regression for #1685.
        #[test]
        fn a_stale_offer_is_recognised_on_either_consumer() {
            for (stale, fresh) in [(0, 1), (1, 0)] {
                let mut source = opened_consumers(test_config(), &[&[], &[]]);
                let offers = hold_offers(&mut source, &[(0, &[0], 0), (1, &[0], 0)]);
                source.members[stale].generation = Some(5);
                source.members[fresh].generation = Some(6);
                assert_eq!(first_repeat(&offers), Some((0, 0, 1)));

                let mut kept = None;
                let warned = spate_test::capture_logs(tracing::Level::WARN, || {
                    kept = Some(source.discard_stale_offers(offers).expect("discard"));
                });
                let kept: Vec<usize> = kept.expect("ran").into_iter().map(|(k, _)| k).collect();
                assert_eq!(kept, [fresh]);
                assert!(matches!(source.members[stale].phase, Phase::Joining));
                assert!(source.committable_partitions(stale).is_empty());
                assert_eq!(
                    source.members[stale]
                        .consumer
                        .assignment()
                        .expect("assignment")
                        .count(),
                    0,
                    "the answer assigns nothing"
                );
                let discards: Vec<&String> = warned
                    .iter()
                    .filter(|l| l.contains("discarded an assignment"))
                    .collect();
                assert_eq!(discards.len(), 1, "{warned:#?}");
                for field in [
                    format!("consumer={stale}"),
                    "partitions=1".to_owned(),
                    "generation=5".to_owned(),
                    "newest=6".to_owned(),
                ] {
                    assert!(discards[0].contains(&field), "{field}: {warned:#?}");
                }
            }
        }

        /// A stale offer goes whole: the partitions no newer offer carries
        /// belong to no consumer of this source until the group offers them.
        #[test]
        fn a_stale_offer_covering_more_partitions_loses_none() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            let offers = hold_offers(&mut source, &[(0, &[0, 1, 2, 3], 5), (1, &[0, 1], 6)]);
            let kept = source.discard_stale_offers(offers).expect("discard");
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].0, 1);
            assert!(matches!(source.members[0].phase, Phase::Joining));
            for p in [2, 3] {
                assert_eq!(source.owner(PartitionId(p)), None, "partition {p}");
            }
        }

        /// A stale offer whose empty `assign` fails ends the run, since that
        /// consumer stays in librdkafka's wait for an answer.
        #[test]
        fn a_failed_answer_to_a_stale_offer_is_fatal() {
            use crate::client::testing::raw;
            // `Drop` reads a consumer queue, which the client below does not have.
            let mut source =
                std::mem::ManuallyDrop::new(opened_consumers(test_config(), &[&[], &[]]));
            let offers = hold_offers(&mut source, &[(0, &[0], 5), (1, &[0], 6)]);
            // A client with no group refuses `assign`.
            source.members[0].consumer = Arc::new(raw(
                &[("bootstrap.servers", "127.0.0.1:1")],
                SourceHooks::default(),
            ));
            match source.discard_stale_offers(offers) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("assign empty"), "{e}");
                }
                other => panic!("expected a fatal error, got {other:?}"),
            }
        }

        /// A new offer carrying a partition another consumer is revoking is
        /// not fatal: the older consumer's partitions are not offered again,
        /// and the newer offer takes them. Regression for #1685.
        #[test]
        fn an_offer_overlapping_a_revoking_set_is_not_fatal() {
            let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
            source.members[0].generation = Some(6);
            source.members[1].generation = Some(5);
            push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0, 1])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
                other => panic!("expected the live lane drained, got {other:?}"),
            }
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    let mut partitions: Vec<u32> = lanes.iter().map(|l| l.partition().0).collect();
                    partitions.sort_unstable();
                    assert_eq!(partitions, [0, 1]);
                }
                other => panic!("expected the newer offer's lanes, got {other:?}"),
            }
            assert_eq!(sorted(source.committable_partitions(0)), [0, 1]);
            assert!(source.committable_partitions(1).is_empty());
            assert!(matches!(source.members[1].phase, Phase::Joining));
        }

        /// An offer overlapping two newer ones is the one discarded, and those
        /// two stay.
        #[test]
        fn an_offer_overlapping_two_others_is_the_one_discarded() {
            let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
            let offers = hold_offers(&mut source, &[(0, &[0, 1], 5), (1, &[0], 6), (2, &[1], 6)]);
            let kept: Vec<usize> = source
                .discard_stale_offers(offers)
                .expect("discard")
                .into_iter()
                .map(|(k, _)| k)
                .collect();
            assert_eq!(kept, [1, 2]);

            let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
            let clock = freeze(&mut source);
            source.members[0].phase = Phase::Held(tpl_of(&[0, 1]));
            source.members[1].phase = Phase::Held(tpl_of(&[0]));
            source.members[2].phase = Phase::Joining;
            source.members[0].generation = Some(5);
            source.members[1].generation = Some(6);
            source.hold_since = Some(source.clock.now());
            assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
            clock.advance(ASSIGN_HOLD);
            match source.settle_held() {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    assert_eq!(lanes.len(), 1);
                    assert_eq!(lanes[0].partition(), PartitionId(0));
                }
                other => panic!("expected the newer offer's lane, got {other:?}"),
            }
            assert!(matches!(source.members[0].phase, Phase::Joining));
        }

        /// A third consumer's offer of an accepted partition replaces the
        /// accepted consumers of the older generation.
        #[test]
        fn a_third_consumers_offer_replaces_a_stale_accepted_one() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)], &[]]);
            source.members[0].generation = Some(5);
            source.members[1].generation = Some(5);
            source.members[2].generation = Some(6);
            push_intent_to(&source, 2, Intent::Assign(tpl_of(&[0])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0, 1]),
                other => panic!("expected the live lanes drained, got {other:?}"),
            }
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    assert_eq!(lanes.len(), 1);
                    assert_eq!(lanes[0].partition(), PartitionId(0));
                }
                other => panic!("expected one lane, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(2), [0]);
            assert!(source.committable_partitions(0).is_empty());
        }

        /// An offer held across a peer's revocation does not collide with the
        /// peer's next offer.
        #[test]
        fn a_held_offer_outlasting_its_peers_revocation_does_not_collide() {
            let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
            source.members[0].phase = Phase::Held(tpl_of(&[0, 1]));
            source.members[0].generation = Some(5);
            source.members[1].generation = Some(6);
            freeze(&mut source);
            push_intent_to(&source, 1, Intent::Revoke(tpl_of(&[1])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
                other => panic!("expected the live lane drained, got {other:?}"),
            }
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));

            push_intent_to(&source, 1, Intent::Assign(tpl_of(&[1])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    assert_eq!(lanes.len(), 1);
                    assert_eq!(lanes[0].partition(), PartitionId(1));
                }
                other => panic!("expected the peer's lane, got {other:?}"),
            }
            assert!(matches!(source.members[0].phase, Phase::Joining));
            assert_eq!(source.committable_partitions(1), [1]);
        }

        /// Discarding every offer accepts nothing, so the wait still counts from
        /// `open` and `assignment_timeout` ends a run that repeats such offers.
        #[test]
        fn a_discarded_offer_keeps_the_wait_for_an_assignment() {
            let (mut source, clock) = opened_unassigned(test_config(), 2);
            for member in &mut source.members {
                member.member_id = Some(true);
            }
            for _ in 0..2 {
                source.members[0].phase = Phase::Held(tpl_of(&[0]));
                source.members[1].phase = Phase::Held(tpl_of(&[0]));
                assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
            }
            assert!(!source.saw_first_assignment);
            assert!(source.members.iter().all(|m| !m.saw_first_assignment));
            assert!(source.assignment_wait.is_some());

            clock.advance(source.config.assignment_timeout);
            poll_quiet(&mut source);
            clock.advance(Duration::from_millis(1));
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("no partition assignment for"), "{e}");
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// Discarding every offer ends the hold, so the next offer's hold runs
        /// from its own arrival.
        #[test]
        fn a_discarded_offer_restarts_the_hold() {
            let (mut source, clock) = opened_unassigned(test_config(), 2);
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            source.members[1].phase = Phase::Held(tpl_of(&[0]));
            source.hold_since = Some(source.clock.now());
            clock.advance(ASSIGN_HOLD);
            assert!(matches!(source.settle_held(), Ok(SourceEvent::Idle)));
            assert_eq!(source.hold_since, None);

            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
            clock.advance(Duration::from_millis(1));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Assigned));
        }

        /// A stale offer overlapping nothing is accepted beside the newer one.
        #[test]
        fn a_stale_offer_overlapping_nothing_is_accepted() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            source.members[1].phase = Phase::Held(tpl_of(&[1]));
            source.members[0].generation = Some(5);
            source.members[1].generation = Some(6);
            match source.settle_held() {
                Ok(SourceEvent::LanesAssigned(lanes)) => assert_eq!(lanes.len(), 2),
                other => panic!("expected both offers' lanes, got {other:?}"),
            }
            assert!(matches!(source.members[0].phase, Phase::Assigned));
        }

        /// Accepting offers ends the hold, also when an offer was discarded
        /// beside them, so the next rebalance's hold runs from its own offer.
        #[test]
        fn an_accepted_offer_ends_the_hold() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            source.members[1].phase = Phase::Held(tpl_of(&[0]));
            source.members[0].generation = Some(5);
            source.members[1].generation = Some(6);
            source.hold_since = Some(source.clock.now());
            assert!(matches!(
                source.settle_held(),
                Ok(SourceEvent::LanesAssigned(_))
            ));
            assert_eq!(source.hold_since, None);
        }

        /// A drained revocation is complete once released, so a peer's later
        /// revocation does not release this consumer again.
        #[test]
        fn a_release_clears_the_arrived_revocation() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { .. }) => {}
                other => panic!("expected the live lanes drained, got {other:?}"),
            }
            poll_quiet(&mut source);
            assert!(!source.members[0].revoke_arrived);
        }

        /// A reassign that discards every offer leaves a source with no lanes
        /// inside the window `assignment_timeout` governs.
        #[test]
        fn a_reassign_discarding_every_offer_opens_the_window() {
            let mut source = opened_consumers(test_config(), &[&[], &[(0, 1)]]);
            let clock = freeze(&mut source);
            source.members[0].generation = Some(-1);
            source.members[1].generation = Some(-1);
            push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0, 1])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => assert_eq!(lane_ids(&lanes), [0]),
                other => panic!("expected the live lane drained, got {other:?}"),
            }
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::Idle)
            ));
            assert!(source.holds_no_lanes());

            clock.advance(source.config.assignment_timeout + Duration::from_millis(1));
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("no partition assignment"), "{e}");
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// A consumer that has not joined a group reads no generation.
        #[test]
        fn a_member_not_in_a_group_reads_no_generation() {
            let source = opened_consumers(test_config(), &[&[]]);
            assert_eq!(source.members[0].group_generation(), -1);
        }

        /// A consumer's second offer replaces its first, so it holds one list.
        #[test]
        fn a_second_offer_to_one_consumer_replaces_its_first() {
            let mut source = opened_consumers(test_config(), &[&[]]);
            source
                .on_intent(0, Intent::Assign(tpl_of(&[0])))
                .expect("first offer");
            source
                .on_intent(0, Intent::Assign(tpl_of(&[1])))
                .expect("second offer");
            match &source.members[0].phase {
                Phase::Held(tpl) => {
                    let partitions: Vec<i32> =
                        tpl.elements().iter().map(|e| e.partition()).collect();
                    assert_eq!(partitions, [1]);
                }
                _ => panic!("expected the second offer held"),
            }
        }

        /// A rebalance error on a consumer drops the offer it held.
        #[test]
        fn a_rebalance_error_discards_a_held_offer() {
            let mut source = opened_consumers(test_config(), &[&[]]);
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            let _ = source.on_intent(0, Intent::Error(RDKafkaErrorCode::RebalanceInProgress));
            assert!(matches!(source.members[0].phase, Phase::Joining));
        }

        /// A rebalance error is classified by its own consumer's start: an
        /// unknown topic is metadata catching up for a consumer never
        /// assigned, and a deleted topic for one that was.
        #[test]
        fn startup_errors_classify_per_consumer() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[1].saw_first_assignment = false;
            let class = |source: &KafkaSource, k| {
                source
                    .rebalance_error(k, RDKafkaErrorCode::UnknownTopicOrPartition)
                    .class()
            };
            assert_eq!(class(&source, 0), ErrorClass::Fatal);
            assert_eq!(class(&source, 1), ErrorClass::Retryable);
        }

        /// A watermark goes to the consumer holding its partition live, else
        /// to the one still revoking it, and to none when no consumer owns it.
        #[test]
        fn a_watermark_goes_to_the_owning_consumer() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1), (2, 2)]]);
            revoke_lanes(&mut source, 1, &[2]);
            // Consumer 0 is still revoking partition 1, which consumer 1 holds
            // live: the live holder takes it.
            source.members[0].revoking.insert(LaneId(9), 1);
            assert_eq!(source.owner(PartitionId(0)), Some((0, 0)));
            assert_eq!(source.owner(PartitionId(1)), Some((1, 1)));
            assert_eq!(source.owner(PartitionId(2)), Some((1, 2)));
            assert_eq!(source.owner(PartitionId(3)), None);
            assert_eq!(source.owner(PartitionId(u32::MAX)), None);
        }

        /// A commit whose every watermark is for a partition no consumer owns
        /// stores nothing, succeeds, and says how many it refused.
        #[test]
        fn a_commit_of_only_unowned_partitions_is_refused_with_a_warning() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                source
                    .commit(&[(PartitionId(5), 10), (PartitionId(6), 3)])
                    .expect("a refusal is not an error");
            });
            assert!(
                lines
                    .iter()
                    .any(|l| l.contains("refusing to store") && l.contains("refused=2")),
                "{lines:#?}"
            );
        }

        /// A second `open` is a fatal error.
        #[test]
        fn open_twice_is_fatal() {
            let mut source = opened_source(&[]);
            let cp = Checkpointer::new();
            let err = source
                .open(SourceCtx::new(cp.handle()))
                .expect_err("a second open fails");
            assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
            assert_eq!(err.reason(), "open() called twice");
        }

        /// A source used before `open` reports a fatal error from each call
        /// that needs its consumers.
        #[test]
        fn a_source_used_before_open_is_fatal() {
            let mut source =
                KafkaSource::new(test_config(), test_store()).expect("the config validates");
            let polled = source.poll_events(Duration::ZERO).map(|_| ());
            let committed = source.commit(&[(PartitionId(0), 1)]);
            let flushed = source.flush_commits();
            for result in [polled, committed, flushed] {
                let err = result.expect_err("a source used before open fails");
                assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
                assert!(err.reason().contains("before open()"), "{err}");
            }
        }

        /// Accepting the held assignments leaves alone a consumer whose
        /// revocation has not arrived: it keeps its partitions until it is
        /// released.
        #[test]
        fn accepting_held_assignments_leaves_an_unreleased_consumer_alone() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            revoke_lanes(&mut source, 0, &[0]);
            source.members[1].phase = Phase::Held(TopicPartitionList::new());
            match source.accept_held(false) {
                Ok(SourceEvent::Idle) => {}
                other => panic!("expected no lanes, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(0), [0]);
            assert!(matches!(source.members[1].phase, Phase::Assigned));
        }

        /// Accepting held assignments while a consumer is still joining names
        /// it, and accepting with every consumer held names none.
        #[test]
        fn accepting_without_every_consumer_names_the_ones_joining() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Held(TopicPartitionList::new());
            source.members[1].phase = Phase::Joining;
            let partial = spate_test::capture_logs(tracing::Level::WARN, || {
                source.accept_held(false).expect("accept");
            });
            assert!(
                partial
                    .iter()
                    .any(|l| l.contains("these consumers have none yet")),
                "{partial:#?}"
            );

            for member in &mut source.members {
                member.phase = Phase::Held(TopicPartitionList::new());
            }
            let whole = spate_test::capture_logs(tracing::Level::WARN, || {
                source.accept_held(false).expect("accept");
            });
            assert!(
                !whole
                    .iter()
                    .any(|l| l.contains("these consumers have none yet")),
                "{whole:#?}"
            );
        }

        /// More than one intent queued on a consumer is logged as a pileup;
        /// a single one is not.
        #[test]
        fn piled_up_intents_are_logged() {
            let source = opened_consumers(test_config(), &[&[], &[]]);
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            let single = spate_test::capture_logs(tracing::Level::WARN, || {
                assert!(source.next_intent().is_some());
            });
            assert!(
                !single.iter().any(|l| l.contains("piled up")),
                "{single:#?}"
            );

            push_intent_to(&source, 1, Intent::Revoke(TopicPartitionList::new()));
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            let piled = spate_test::capture_logs(tracing::Level::WARN, || {
                assert!(source.next_intent().is_some());
            });
            assert!(piled.iter().any(|l| l.contains("piled up")), "{piled:#?}");
        }

        /// A revocation sets every consumer back to joining except one whose
        /// assignment is held. librdkafka queues a held member no revocation,
        /// and its offer still waits for `assign`.
        #[test]
        fn a_revocation_leaves_a_held_assignment_held() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            source.members[1].phase = Phase::Held(TopicPartitionList::new());
            match source.on_intent(0, Intent::Revoke(tpl_of(&[0]))) {
                Ok(SourceEvent::LanesRevoked { .. }) => {}
                other => panic!("expected a revocation, got {other:?}"),
            }
            assert!(matches!(source.members[0].phase, Phase::Joining));
            assert!(matches!(source.members[1].phase, Phase::Held(_)));
        }

        /// `open` refuses a consumer count it cannot allocate with an error
        /// naming the key, after `attach_metrics` with statistics on.
        #[test]
        fn open_refuses_a_count_it_cannot_allocate() {
            let mut config = test_config();
            config.consumers = usize::MAX;
            config.statistics_interval = Duration::from_secs(1);
            let mut source = KafkaSource::new(config, test_store()).expect("the config validates");
            // `attach_metrics` resolves one statistics set per consumer, and
            // leaves a count it cannot allocate for `open` to refuse.
            source.attach_metrics(SourceMetricsCtx::new(Some(runtime_meter(
                MetricRole::Source,
                "orders",
                "source",
            ))));
            let cp = Checkpointer::new();
            match source.open(SourceCtx::new(cp.handle())) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal);
                    assert!(e.reason().contains("source.kafka.consumers"), "{e}");
                }
                other => panic!("expected a fatal error naming the key, got {other:?}"),
            }
        }

        /// `topic.client.id` is no librdkafka property, so `open` refuses it
        /// at every consumer count.
        #[test]
        fn topic_client_id_is_refused_at_every_count() {
            for consumers in [1, 2] {
                let mut config = test_config();
                config.consumers = consumers;
                config
                    .rdkafka
                    .insert("topic.client.id".into(), "app".into());
                let mut source =
                    KafkaSource::new(config, test_store()).expect("the config validates");
                let cp = Checkpointer::new();
                match source.open(SourceCtx::new(cp.handle())) {
                    Err(e) => {
                        assert!(e.reason().contains("topic.client.id"), "{e}");
                    }
                    other => panic!("consumers: {consumers} opened: {other:?}"),
                }
            }
        }

        /// After a rebalance error on one consumer, the drain's commit carries
        /// that consumer's drained watermarks beside another consumer's live
        /// ones. The refused watermarks replay, and the refusal is warned.
        #[test]
        fn a_refusal_beside_owned_watermarks_is_warned() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            push_intent_to(
                &source,
                1,
                Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
            );
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                    assert_eq!(lane_ids(&lanes), [1]);
                }
                other => panic!("expected the erroring consumer's lanes revoked, got {other:?}"),
            }
            let quiet = spate_test::capture_logs(tracing::Level::WARN, || {
                let _ = source.commit(&[(PartitionId(0), 9)]);
            });
            assert!(
                !quiet.iter().any(|l| l.contains("refusing to store")),
                "nothing was refused: {quiet:#?}"
            );
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                let _ = source.commit(&[(PartitionId(0), 10), (PartitionId(1), 7)]);
            });
            assert!(
                lines
                    .iter()
                    .any(|l| l.contains("refusing to store") && l.contains("refused=1")),
                "partition 1's refusal was not warned: {lines:#?}"
            );
        }

        /// A consumer reads a member id once the group has assigned it, and none
        /// while its broker refuses connections.
        #[test]
        fn a_group_member_reads_its_member_id() {
            let (_cluster, source, _lanes) = assigned_on_mock(0);
            assert!(source.members[0].has_member_id());
            let (source, _clock) = opened_unassigned(test_config(), 1);
            assert!(!source.members[0].has_member_id());
        }

        /// An opened source on a mock cluster holding `records` on partition 0,
        /// with its first assignment accepted, and the cluster that serves it.
        fn assigned_on_mock(records: usize) -> (MockKafka, KafkaSource, Vec<KafkaLane>) {
            let cluster = mock_holding(records);
            let (source, lanes) = assigned_on(&cluster, "earliest");
            (cluster, source, lanes)
        }

        /// A mock cluster whose topic `t` holds `records` on its one partition.
        fn mock_holding(records: usize) -> MockKafka {
            let cluster = MockKafka::new();
            cluster.create_topic("t", 1, 1).expect("create topic");
            use crate::testutil::raw::{Raw as _, raw_config};
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("producer");
            for i in 0..records {
                let payload = i.to_string();
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), _>::to("t")
                            .partition(0)
                            .payload(payload.as_bytes()),
                    )
                    .expect("enqueue");
            }
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
            cluster
        }

        /// A source of group `positions` on `cluster`'s topic `t` under the
        /// `reset` policy, opened, with its first assignment accepted.
        fn assigned_on(cluster: &MockKafka, reset: &str) -> (KafkaSource, Vec<KafkaLane>) {
            assigned_with(cluster, reset, &[])
        }

        /// [`assigned_on`] with `extra` librdkafka properties.
        fn assigned_with(
            cluster: &MockKafka,
            reset: &str,
            extra: &[(&str, &str)],
        ) -> (KafkaSource, Vec<KafkaLane>) {
            assigned_seeking(cluster, reset, extra, None)
        }

        /// [`assigned_with`], with each seek answered by `seek`.
        fn assigned_seeking(
            cluster: &MockKafka,
            reset: &str,
            extra: &[(&str, &str)],
            seek: Option<crate::epoch::SeekWith>,
        ) -> (KafkaSource, Vec<KafkaLane>) {
            assigned_from(cluster, mock_config(reset, extra), seek)
        }

        /// The config [`assigned_with`] opens.
        fn mock_config(reset: &str, extra: &[(&str, &str)]) -> KafkaSourceConfig {
            let mut cfg = KafkaSourceConfig::new("t", "positions");
            cfg.startup_timeout = Duration::from_secs(30);
            cfg.rdkafka = std::collections::BTreeMap::from([
                ("auto.offset.reset".to_string(), reset.to_string()),
                ("session.timeout.ms".to_string(), "6000".to_string()),
            ]);
            for (key, value) in extra {
                cfg.rdkafka.insert((*key).to_string(), (*value).to_string());
            }
            cfg
        }

        /// A source opened from `cfg` on `cluster`, with its first assignment
        /// accepted and each seek answered by `seek`.
        fn assigned_from(
            cluster: &MockKafka,
            cfg: KafkaSourceConfig,
            seek: Option<crate::epoch::SeekWith>,
        ) -> (KafkaSource, Vec<KafkaLane>) {
            let cp = spate_core::checkpoint::Checkpointer::new();
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            source.seek_with = seek;
            source
                .open(SourceCtx::new(cp.handle()))
                .expect("open the source");
            let lanes = super::queued_rebalance::live_lanes(&mut source);
            (source, lanes)
        }

        /// The first offset `lane` delivers, polling `source` meanwhile.
        fn first_offset(source: &mut KafkaSource, lane: &mut KafkaLane) -> i64 {
            let mut first = None;
            spate_test::wait_until(HANG, "the lane delivers", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                if let Some(mut batch) =
                    lane.poll(1, Duration::from_millis(100)).expect("lane poll")
                {
                    first = spate_core::source::PayloadBatch::next_payload(&mut batch)
                        .map(|p| p.offset);
                    return true;
                }
                false
            });
            first.expect("a batch with a record")
        }

        /// A mock cluster whose topic `t` holds one record, carrying `headers`
        /// when given.
        fn mock_with_headers(headers: Option<rdkafka::message::OwnedHeaders>) -> MockKafka {
            let cluster = MockKafka::new();
            cluster.create_topic("t", 1, 1).expect("create topic");
            use crate::testutil::raw::{Raw as _, raw_config};
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("producer");
            let mut record = rdkafka::producer::BaseRecord::<(), _>::to("t")
                .partition(0)
                .payload(&b"v"[..]);
            if let Some(headers) = headers {
                record = record.headers(headers);
            }
            producer.send(record).expect("enqueue");
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
            cluster
        }

        /// `pairs` as a produced message's headers, in order.
        fn owned_headers(pairs: &[(&str, Option<&[u8]>)]) -> rdkafka::message::OwnedHeaders {
            pairs.iter().fold(
                rdkafka::message::OwnedHeaders::new(),
                |headers, &(key, value)| headers.insert(rdkafka::message::Header { key, value }),
            )
        }

        /// A source on `cluster`'s topic `t` with `headers` set, opened and
        /// assigned.
        fn reporting(cluster: &MockKafka, headers: bool) -> (KafkaSource, Vec<KafkaLane>) {
            let mut cfg = mock_config("earliest", &[]);
            cfg.headers = headers;
            assigned_from(cluster, cfg, None)
        }

        /// Poll `lane` until a batch carries a record, and return what `read`
        /// takes from that batch.
        fn with_first_batch<T>(
            source: &mut KafkaSource,
            lane: &mut KafkaLane,
            mut read: impl FnMut(&mut crate::lane::KafkaBatch<'_>) -> T,
        ) -> T {
            let mut got = None;
            spate_test::wait_until(HANG, "a batch with a record", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                if let Some(mut batch) = lane
                    .poll(64, Duration::from_millis(100))
                    .expect("lane poll")
                    && batch.messages() > 0
                {
                    got = Some(read(&mut batch));
                    return true;
                }
                false
            });
            got.expect("a batch with a record")
        }

        /// Each header `attributes` reports, as owned bytes.
        fn headers_of(
            attributes: &spate_core::record::Attributes<'_>,
        ) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
            attributes
                .headers()
                .map(|h| (h.name.to_vec(), h.value.map(<[u8]>::to_vec)))
                .collect()
        }

        /// The headers the payload tests produce: a repeated name, a null value
        /// and an empty one.
        const PRODUCED: [(&str, Option<&[u8]>); 4] = [
            ("a", Some(b"1")),
            ("b", None),
            ("a", Some(b"2")),
            ("c", Some(b"")),
        ];

        /// With headers on, a payload reports its message's headers in the
        /// order produced, repeats included, a null value apart from an empty
        /// one, and its topic.
        #[test]
        fn headers_and_topic_reach_the_payload() {
            let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
            let (mut source, mut lanes) = reporting(&cluster, true);
            let (headers, last_a, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let payload =
                    spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
                (
                    headers_of(&payload.attributes),
                    payload
                        .attributes
                        .last("a")
                        .and_then(|h| h.value)
                        .map(<[u8]>::to_vec),
                    payload.attributes.topic().map(str::to_owned),
                )
            });
            assert_eq!(
                headers,
                [
                    (b"a".to_vec(), Some(b"1".to_vec())),
                    (b"b".to_vec(), None),
                    (b"a".to_vec(), Some(b"2".to_vec())),
                    (b"c".to_vec(), Some(Vec::new())),
                ]
            );
            assert_eq!(last_a, Some(b"2".to_vec()));
            assert_eq!(topic.as_deref(), Some("t"));
        }

        /// With the default config a payload reports its topic and no headers,
        /// and copying its attributes reads no message's header block.
        #[test]
        fn headers_are_off_by_default() {
            let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
            let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
            let (copy, reads) = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let payload =
                    spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
                let copy = spate_core::record::OwnedAttributes::from(payload.attributes);
                (copy, batch.header_reads())
            });
            assert_eq!(
                copy,
                spate_core::record::OwnedAttributes::new().with_topic("t")
            );
            assert_eq!(reads, 0);
        }

        /// A message with no headers reports none, and its topic.
        #[test]
        fn a_message_with_no_headers_reports_its_topic() {
            let cluster = mock_with_headers(None);
            let (mut source, mut lanes) = reporting(&cluster, true);
            let (headers, topic) = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let payload =
                    spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
                (
                    headers_of(&payload.attributes),
                    payload.attributes.topic().map(str::to_owned),
                )
            });
            assert_eq!(headers, []);
            assert_eq!(topic.as_deref(), Some("t"));
        }

        /// A message whose header list librdkafka cannot give is asked once,
        /// however often its headers are read.
        #[test]
        fn a_missing_header_block_is_asked_for_once() {
            let cluster = mock_with_headers(None);
            let (mut source, mut lanes) = reporting(&cluster, true);
            let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let held = batch.held(0);
                assert_eq!(held.header_count(), 0);
                assert_eq!(held.header(0), None);
                assert_eq!(held.header_count(), 0);
                batch.header_reads()
            });
            assert_eq!(reads, 1);
        }

        /// An index at or past the header count reads nothing, including one
        /// that librdkafka's cast to `int` would wrap onto a header.
        #[test]
        fn a_header_index_past_the_count_is_none() {
            let two: [(&str, Option<&[u8]>); 2] = [("a", Some(b"1")), ("b", Some(b"2"))];
            let cluster = mock_with_headers(Some(owned_headers(&two)));
            let (mut source, mut lanes) = reporting(&cluster, true);
            with_first_batch(&mut source, &mut lanes[0], |batch| {
                let held = batch.held(0);
                assert_eq!(held.header(1).map(|h| h.name), Some(&b"b"[..]));
                assert_eq!(held.header(2), None);
                #[cfg(target_pointer_width = "64")]
                assert_eq!(held.header((1 << 32) + 1), None);
                assert_eq!(held.header(usize::MAX), None);
            });
        }

        /// One payload's headers read from several threads at once all agree.
        #[test]
        fn headers_read_from_several_threads_agree() {
            let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
            let (mut source, mut lanes) = reporting(&cluster, true);
            let reads = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let payload =
                    spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
                let attributes = payload.attributes;
                std::thread::scope(|scope| {
                    let readers: Vec<_> = (0..4)
                        .map(|_| scope.spawn(move || headers_of(&attributes)))
                        .collect();
                    readers
                        .into_iter()
                        .map(|reader| reader.join().expect("reader"))
                        .collect::<Vec<_>>()
                })
            });
            assert!(
                reads
                    .iter()
                    .all(|read| read.len() == PRODUCED.len() && *read == reads[0])
            );
        }

        /// A lane dropped while it holds messages whose headers were read
        /// closes cleanly, and so does its source.
        #[test]
        fn a_lane_dropped_with_parsed_headers_closes_cleanly() {
            let cluster = mock_with_headers(Some(owned_headers(&PRODUCED)));
            let (mut source, mut lanes) = reporting(&cluster, true);
            let read = with_first_batch(&mut source, &mut lanes[0], |batch| {
                let payload =
                    spate_core::source::PayloadBatch::next_payload(batch).expect("a payload");
                headers_of(&payload.attributes).len()
            });
            assert_eq!(read, PRODUCED.len());
            drop(lanes);
            drop(source);
        }

        /// A source with partition 0's seek refused until the returned flag is
        /// cleared.
        fn refusing_seeks(
            cluster: &MockKafka,
        ) -> (
            KafkaSource,
            Vec<KafkaLane>,
            Arc<AtomicBool>,
            Arc<AtomicUsize>,
        ) {
            let refuse = Arc::new(AtomicBool::new(true));
            let calls = Arc::new(AtomicUsize::new(0));
            let (r, c) = (Arc::clone(&refuse), Arc::clone(&calls));
            let seek: crate::epoch::SeekWith = Box::new(move |list, _| {
                c.fetch_add(1, Ordering::SeqCst);
                if r.load(Ordering::SeqCst) {
                    Err(KafkaError::Seek("refused".to_owned()))
                } else {
                    Ok(list)
                }
            });
            let (source, lanes) = assigned_seeking(cluster, "earliest", &[], Some(seek));
            (source, lanes, refuse, calls)
        }

        /// A partition whose seek to its commit is refused is not resumed by
        /// the accept or by the runtime's resume, and the first accepted seek
        /// in `poll_events` resumes it unless its runtime pause has reached
        /// the client.
        #[test]
        fn a_refused_seek_holds_its_lane_until_one_is_accepted() {
            let cluster = mock_holding(5);
            commit_positions(&cluster, 2);
            let (mut source, mut lanes, refuse, calls) = refusing_seeks(&cluster);
            let clock = super::freeze(&mut source);
            assert!(source.members[0].validating.contains(&0));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let lane = lanes[0].id();
            source.resume(&[lane]).expect("resume");
            assert!(source.members[0].validating.contains(&0));
            source.poll_events(Duration::ZERO).expect("poll_events");
            assert_eq!(calls.load(Ordering::SeqCst), 2, "the seek is retried");
            assert!(
                source.members[0].validating.contains(&0),
                "a refused retry keeps it waiting"
            );

            // The runtime pauses the lane long enough to reach the client; an
            // accepted seek leaves it paused.
            source.pause(&[lane]).expect("pause");
            clock.advance(CLIENT_PAUSE_WAIT);
            source.poll_events(Duration::ZERO).expect("poll_events");
            assert_eq!(
                source.members[0].engine_paused.get(&0),
                Some(&EnginePause::Landed)
            );
            refuse.store(false, Ordering::SeqCst);
            source.poll_events(Duration::ZERO).expect("poll_events");
            assert!(source.members[0].validating.is_empty());
            assert_eq!(
                source.members[0].engine_paused.get(&0),
                Some(&EnginePause::Landed)
            );
            assert!(source.members[0].resumable([0]).is_empty());

            source.resume(&[lane]).expect("resume");
            assert!(source.members[0].engine_paused.is_empty());
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 2);
        }

        /// An accepted seek resumes a partition whose runtime pause has not
        /// reached the client, and the pause stays due.
        #[test]
        fn an_accepted_seek_resumes_a_partition_whose_pause_has_not_landed() {
            let cluster = mock_holding(5);
            commit_positions(&cluster, 2);
            let (mut source, mut lanes, refuse, _calls) = refusing_seeks(&cluster);
            super::freeze(&mut source);
            let lane = lanes[0].id();
            source.pause(&[lane]).expect("pause");
            refuse.store(false, Ordering::SeqCst);
            source.poll_events(Duration::ZERO).expect("poll_events");
            assert!(source.members[0].validating.is_empty());
            assert!(matches!(
                source.members[0].engine_paused.get(&0),
                Some(EnginePause::Due { .. })
            ));
            assert_eq!(source.members[0].resumable([0]), vec![0]);
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 2);
        }

        /// A partition whose seek keeps being refused is reported once, when
        /// the refusals have lasted the committed read's bound.
        #[test]
        fn a_seek_refused_for_the_bound_is_reported_once() {
            let cluster = mock_holding(5);
            commit_positions(&cluster, 2);
            let seek: crate::epoch::SeekWith =
                Box::new(|_, _| Err(KafkaError::Seek("refused".to_owned())));
            let (mut source, _lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
            assert!(source.members[0].validating.contains(&0));
            assert_eq!(source.lookup_timeout, Duration::from_secs(10));
            // The refusals began on the real clock just before the freeze.
            let clock = super::freeze(&mut source);
            let mut counts = Vec::new();
            for _ in 0..5 {
                clock.advance(Duration::from_secs(3));
                let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                    source.poll_events(Duration::ZERO).expect("poll_events");
                });
                counts.push(
                    lines
                        .iter()
                        .filter(|l| {
                            l.contains("keeps refusing the seek")
                                && l.contains("partition=0")
                                && l.contains("consumer=0")
                        })
                        .count(),
                );
            }
            assert_eq!(counts, [0, 0, 0, 1, 0]);
            assert!(source.members[0].validating.contains(&0));
        }

        /// The runtime's resume of a lane whose seek was
        /// refused leaves its partition paused, so the lane reads nothing
        /// from its commit unchecked while another partition reads.
        #[test]
        fn a_runtime_resume_leaves_a_refused_partition_paused() {
            use crate::client::testing::mark_errors;
            use crate::testutil::raw::{Raw as _, raw_config};
            use spate_core::source::SourceLane as _;
            let cluster = MockKafka::new();
            cluster.create_topic("t", 2, 1).expect("create topic");
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("producer");
            let send = |partition: i32| {
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), _>::to("t")
                            .partition(partition)
                            .payload("x"),
                    )
                    .expect("enqueue");
                rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30))
                    .expect("flush");
            };
            for _ in 0..5 {
                send(0);
            }
            commit_positions(&cluster, 2);
            // Partition 0's seek is refused; partition 1 has no commit and
            // is not sought.
            let seek: crate::epoch::SeekWith = Box::new(move |mut list, _| {
                mark_errors(&mut list, |_, p| {
                    (p == 0).then_some(rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR__STATE)
                });
                Ok(list)
            });
            let (mut source, mut lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
            assert!(source.members[0].validating.contains(&0));
            let at = |p: u32| {
                lanes
                    .iter()
                    .position(|l| l.partition() == PartitionId(p))
                    .expect("lane")
            };
            let (i0, i1) = (at(0), at(1));
            let lane0 = lanes[i0].id();
            source.resume(&[lane0]).expect("resume");
            // Two rounds on partition 1: the fetch after the first carries
            // partition 0 too when it was resumed.
            let mut read0 = false;
            for round in 0..2 {
                send(1);
                spate_test::wait_until(HANG, "partition 1 delivers", || {
                    source
                        .poll_events(Duration::from_millis(10))
                        .expect("poll_events");
                    lanes[i1]
                        .poll(1, Duration::from_millis(100))
                        .expect("lane 1 poll")
                        .is_some()
                });
                if lanes[i0]
                    .poll(1, Duration::ZERO)
                    .expect("lane 0 poll")
                    .is_some()
                {
                    read0 = true;
                }
                assert!(
                    !read0,
                    "round {round}: a partition waiting for its seek was read"
                );
            }
        }

        /// A batch's last epoch reaches the cache the commit reads, so the
        /// watermark past it carries the epoch of the record before it.
        #[test]
        fn a_batch_notes_the_epoch_its_watermark_commits() {
            let (_cluster, mut source, mut lanes) = assigned_on_mock(3);
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 0);
            let shared = Arc::clone(&source.members[0].watermarks[&0]);
            let epoch = shared.epochs.lock().expect("epochs").at(0);
            assert!(epoch >= 0, "the mock sends an epoch with each record");
            assert_eq!(shared.epoch_before(1), epoch);
            assert_eq!(shared.epoch_before(i64::MIN + 1), -1);
        }

        /// A first batch below the committed offset the assignment started at
        /// is logged, naming the partition and both offsets, and recorded for
        /// the lag. A second batch below it logs nothing more.
        #[test]
        fn a_first_batch_below_the_commit_is_logged() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 100);
            let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
            let lines = spate_test::capture_logs(tracing::Level::INFO, || {
                assert_eq!(first_offset(&mut source, &mut lanes[0]), 0);
                assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
            });
            let logged: Vec<&String> = lines
                .iter()
                .filter(|l| l.contains("first record is below its committed offset"))
                .collect();
            assert_eq!(logged.len(), 1, "{lines:#?}");
            assert!(logged[0].contains(r#"topic="t""#), "{}", logged[0]);
            assert!(logged[0].contains("partition=0"), "{}", logged[0]);
            assert!(logged[0].contains("committed=100"), "{}", logged[0]);
            assert!(logged[0].contains("first=0"), "{}", logged[0]);
            assert!(
                source.members[0].watermarks[&0]
                    .read_below
                    .load(Ordering::Relaxed),
                "the lane records that it read below its commit"
            );
        }

        /// A first batch at the committed offset logs and records nothing.
        #[test]
        fn a_first_batch_at_the_commit_is_not_logged() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 1);
            let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
            let lines = spate_test::capture_logs(tracing::Level::INFO, || {
                assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
            });
            assert!(
                !lines
                    .iter()
                    .any(|l| l.contains("first record is below its committed offset")),
                "{lines:#?}"
            );
            assert!(
                !source.members[0].watermarks[&0]
                    .read_below
                    .load(Ordering::Relaxed),
                "a lane that starts at its commit did not read below it"
            );
        }

        /// A lane that started at its commit and is later moved below it, as
        /// librdkafka does when it detects a truncation, records that it read
        /// below its commit.
        #[test]
        fn a_later_batch_below_the_commit_is_recorded() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 1);
            let (mut source, mut lanes) = assigned_on(&cluster, "earliest");
            assert_eq!(first_offset(&mut source, &mut lanes[0]), 1);
            source.members[0]
                .consumer
                .seek("t", 0, rdkafka::Offset::Offset(0), HANG)
                .expect("seek below the commit");
            spate_test::wait_until(HANG, "a batch from offset 0", || {
                first_offset(&mut source, &mut lanes[0]) == 0
            });
            assert!(
                source.members[0].watermarks[&0]
                    .read_below
                    .load(Ordering::Relaxed),
                "the lane records a batch below its commit after the first"
            );
        }

        /// Under `auto.offset.reset: error`, a commit past the log end fails the
        /// lane with a fatal error naming the partition. The mock answers the
        /// commit with the partition's current epoch, so the source seeks to it,
        /// and the leader's answer for that epoch, or a fetch out of range,
        /// makes librdkafka report the reset and stop fetching the partition.
        /// Regression for #1268.
        #[test]
        fn a_reset_under_the_error_policy_is_fatal() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 100);

            let (mut source, mut lanes) = assigned_on(&cluster, "error");
            let mut failed = None;
            spate_test::wait_until(HANG, "the lane's error", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                match lanes[0].poll(1, Duration::from_millis(100)) {
                    Err(e) => failed = Some(e),
                    Ok(batch) => assert!(batch.is_none(), "no record lies past the end"),
                }
                failed.is_some()
            });
            let e = failed.expect("wait_until returned");
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("partition 0"), "{e}");
        }

        /// Under `auto.offset.reset: error`, a reset librdkafka queues before
        /// the accept builds its lanes fails the lane, naming the partition,
        /// and never `poll_events`. The seek holds the accept until the leader's
        /// answer is queued. Regression for #2567.
        #[test]
        fn a_reset_answered_before_the_lanes_fails_the_lane() {
            type Slot = Arc<std::sync::Mutex<Option<Arc<BaseConsumer<SourceContext>>>>>;
            let cluster = mock_holding(3);
            commit_positions(&cluster, 100);

            let slot: Slot = Arc::default();
            let held = Arc::clone(&slot);
            let seek: crate::epoch::SeekWith = Box::new(move |list, budget| {
                let consumer = held.lock().expect("slot").clone().expect("opened");
                // The length follows the fetch queue's forward, so it counts the
                // answer wherever librdkafka files it. Read before the seek sends
                // its request, it holds neither the seek's barrier nor the answer.
                let queued =
                    || crate::client::queued_on_partition(&consumer, "t", 0).expect("partition");
                let before = queued();
                let sought = consumer.seek_partitions(list, budget);
                spate_test::wait_until(HANG, "the leader's answer", || queued() >= before + 2);
                sought
            });
            let cp = spate_core::checkpoint::Checkpointer::new();
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let mut source =
                KafkaSource::new(mock_config("error", &[]), store).expect("the config validates");
            source.seek_with = Some(seek);
            source
                .open(SourceCtx::new(cp.handle()))
                .expect("open the source");
            *slot.lock().expect("slot") = Some(Arc::clone(&source.members[0].consumer));
            let mut lanes = super::queued_rebalance::live_lanes(&mut source);

            let mut failed = None;
            spate_test::wait_until(HANG, "the lane's error", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                match lanes[0].poll(1, Duration::from_millis(100)) {
                    Err(e) => failed = Some(e),
                    Ok(batch) => assert!(batch.is_none(), "no record lies past the end"),
                }
                failed.is_some()
            });
            let e = failed.expect("wait_until returned");
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("partition 0"), "{e}");
        }

        /// Commit `offset` on partition 0 of `cluster`'s topic `t` for group
        /// `positions`.
        fn commit_positions(cluster: &MockKafka, offset: i64) {
            use crate::testutil::raw::{Raw as _, raw_config};
            use rdkafka::consumer::Consumer as _;
            let committer: rdkafka::consumer::BaseConsumer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", "positions")
                .build()
                .expect("committer");
            let mut list = TopicPartitionList::new();
            list.add_partition_offset("t", 0, Offset::Offset(offset))
                .expect("offset");
            committer
                .commit(&list, rdkafka::consumer::CommitMode::Sync)
                .expect("commit");
        }

        /// Write 6 MiB to partition 0 of `cluster`'s topic `t`, past the 5 MiB the
        /// mock keeps of a partition before it drops its oldest message sets, and
        /// return the log's start and end.
        fn write_past_retention(cluster: &MockKafka) -> (i64, i64) {
            use crate::testutil::raw::{Raw as _, raw_config};
            use rdkafka::consumer::Consumer as _;
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("linger.ms", "0")
                .build()
                .expect("producer");
            let pad = vec![b'x'; 256 * 1024];
            for _ in 0..24 {
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), _>::to("t")
                            .partition(0)
                            .payload(&pad),
                    )
                    .expect("enqueue");
                rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30))
                    .expect("flush");
            }
            let probe: rdkafka::consumer::BaseConsumer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("probe");
            spate_test::wait_for_value(
                spate_test::HANG,
                "a watermark read of t/0",
                || probe.fetch_watermarks("t", 0, Duration::from_secs(10)),
                Result::is_ok,
            )
            .expect("the wait ends on a read")
        }

        /// Serve `source` and poll `lane`, writing one record to partition 0 on
        /// each turn, until the lane hands out an offset past `after`. Returns that
        /// offset and every offset the lane handed out. The writes let a lane that
        /// jumped to the end read something, so it fails on its offset and not on
        /// the hang bound.
        fn first_read_past(
            cluster: &MockKafka,
            source: &mut KafkaSource,
            lane: &mut KafkaLane,
            after: i64,
        ) -> (i64, Vec<i64>) {
            use crate::testutil::raw::{Raw as _, raw_config};
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("producer");
            let (mut first, mut seen) = (None, Vec::new());
            spate_test::wait_until(HANG, "a record past the start", || {
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), _>::to("t")
                            .partition(0)
                            .payload("later"),
                    )
                    .expect("enqueue");
                rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30))
                    .expect("flush");
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                if let Some(mut batch) = lane
                    .poll(64, Duration::from_millis(100))
                    .expect("lane poll")
                {
                    for raw in spate_test::drain_batch(&mut batch, 64) {
                        seen.push(raw.offset);
                        if raw.offset > after && first.is_none() {
                            first = Some(raw.offset);
                        }
                    }
                }
                first.is_some()
            });
            (first.expect("wait_until returned"), seen)
        }

        /// Under `latest`, a commit below the log start resumes at the log start,
        /// so the records the log still holds are read. Regression for #1713.
        #[test]
        fn a_commit_below_the_log_start_resumes_at_the_log_start() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 1);
            let (low, high) = write_past_retention(&cluster);
            assert!(low > 1, "the log start {low} has not passed the commit");

            let (mut source, mut lanes) = assigned_on(&cluster, "latest");
            let (first, _) = first_read_past(&cluster, &mut source, &mut lanes[0], -1);
            assert_eq!(
                first, low,
                "log {low}..{high}: the lane did not resume at the log start"
            );
        }

        /// Under `latest`, a running lane whose fetch position falls below the log
        /// start while it lags resumes at the log start. Regression for #1713.
        #[test]
        fn a_lagging_lane_resumes_at_the_log_start() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 0);
            // The fetcher stops while one message waits in the partition's queue.
            let (mut source, mut lanes) =
                assigned_with(&cluster, "latest", &[("queued.min.messages", "1")]);
            // Offset 0 alone, so 1 and 2 stay queued and the fetch position stays
            // at 3 while the log start moves.
            let mut seen = Vec::new();
            spate_test::wait_until(HANG, "offset 0", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                if let Some(mut batch) = lanes[0]
                    .poll(1, Duration::from_millis(100))
                    .expect("lane poll")
                {
                    for raw in spate_test::drain_batch(&mut batch, 1) {
                        seen.push(raw.offset);
                    }
                }
                !seen.is_empty()
            });
            assert_eq!(seen, [0]);
            let (low, high) = write_past_retention(&cluster);
            assert!(
                low > 3,
                "the log start {low} has not passed the fetch position"
            );

            let (first, seen) = first_read_past(&cluster, &mut source, &mut lanes[0], 2);
            assert_eq!(
                first, low,
                "log {low}..{high}, read {seen:?}: the lagging lane did not resume at the log start"
            );
        }

        /// Under `latest`, a commit past the log end resumes at the log start.
        #[test]
        fn a_commit_past_the_log_end_resumes_at_the_log_start() {
            let cluster = mock_holding(3);
            commit_positions(&cluster, 100);
            let (mut source, mut lanes) = assigned_on(&cluster, "latest");
            let (first, _) = first_read_past(&cluster, &mut source, &mut lanes[0], -1);
            assert_eq!(first, 0, "the lane did not resume at the log start");
        }

        /// Serve `source` and poll `lane` until the lane issues a batch.
        fn read_the_record(source: &mut KafkaSource, lane: &mut KafkaLane) {
            spate_test::wait_until(HANG, "the record", || {
                source
                    .poll_events(Duration::from_millis(10))
                    .expect("poll_events");
                lane.poll(1, Duration::from_millis(100))
                    .expect("lane poll")
                    .is_some()
            });
        }

        /// The offset a lane would read for partition 0 of member 0.
        fn position_of(source: &KafkaSource) -> Offset {
            let mut list = TopicPartitionList::with_capacity(1);
            list.add_partition("t", 0);
            crate::client::read_position(&source.members[0].consumer, &mut list).0
        }

        /// A fresh assignment's position reads `Invalid` until an op is served,
        /// so an empty return ahead of any read retires nothing.
        #[test]
        fn the_position_reads_invalid_before_any_op() {
            let (_cluster, source, _lanes) = assigned_on_mock(1);
            assert_eq!(position_of(&source), Offset::Invalid);
        }

        /// A reassigned partition drops the refused seek left from its
        /// assignment before: a refused one waits to seek the new commit, and
        /// after an accepted one nothing holds the partition paused.
        #[test]
        fn a_reassign_drops_the_refused_seek_before_it() {
            let cluster = mock_holding(5);
            commit_positions(&cluster, 2);
            let refuse = Arc::new(AtomicBool::new(true));
            let r = Arc::clone(&refuse);
            let seek: crate::epoch::SeekWith = Box::new(move |list, _| {
                if r.load(Ordering::SeqCst) {
                    Err(KafkaError::Seek("refused".to_owned()))
                } else {
                    Ok(list)
                }
            });
            let (mut source, lanes) = assigned_seeking(&cluster, "earliest", &[], Some(seek));
            assert!(source.members[0].validating.contains(&0));
            drop(lanes);
            let reassign = |source: &mut KafkaSource| {
                let mut tpl = TopicPartitionList::new();
                tpl.add_partition("t", 0);
                let mut prepared = Prepared::assigning(tpl.clone());
                prepared
                    .seek
                    .add_partition_offset("t", 0, Offset::Offset(3))
                    .expect("list entry");
                set_epoch(&mut prepared.seek, "t", 0, 0);
                let until = source.clock.now() + Duration::from_secs(10);
                source
                    .accept_assignment(0, &tpl, &prepared, until)
                    .expect("accept")
            };

            // Refused again: the retry seeks the new commit.
            drop(reassign(&mut source));
            let list = source.members[0]
                .validating
                .seek_list(|p| ("t".to_owned(), *p));
            let seeks: Vec<(i32, Offset)> = list
                .elements()
                .iter()
                .map(|e| (e.partition(), e.offset()))
                .collect();
            assert_eq!(seeks, [(0, Offset::Offset(3))]);

            // Accepted: nothing waits, so the accept resumes the partition.
            refuse.store(false, Ordering::SeqCst);
            drop(reassign(&mut source));
            assert!(source.members[0].validating.is_empty());
            assert_eq!(source.members[0].resumable([0]), [0]);
        }

        /// Accepting an assignment leaves no position from the one before it on
        /// the client, so a new lane cannot retire offsets through a stale
        /// position. The lane dropped while holding messages closes cleanly.
        #[test]
        fn a_reassign_leaves_no_earlier_position() {
            let (_cluster, mut source, mut lanes) = assigned_on_mock(1);
            read_the_record(&mut source, &mut lanes[0]);
            assert_eq!(position_of(&source), Offset::Offset(1));
            drop(lanes);

            let tpl = {
                let mut tpl = TopicPartitionList::new();
                tpl.add_partition("t", 0);
                tpl
            };
            let now = source.clock.now();
            let lanes = source
                .accept_assignment(0, &tpl, &Prepared::assigning(tpl.clone()), now)
                .expect("accept");
            assert_eq!(position_of(&source), Offset::Invalid);
            drop(lanes);
        }

        /// A partition the member no longer holds gives up its watermark, and one
        /// it holds keeps it.
        #[test]
        fn a_partition_no_longer_held_gives_up_its_watermark() {
            let (_cluster, mut source, _lanes) = assigned_on_mock(0);
            source.members[0]
                .watermarks
                .insert(7, Arc::new(Shared::new(None, -1)));

            source.prune_partition_series();

            let held: Vec<i32> = source.members[0].watermarks.keys().copied().collect();
            assert_eq!(held, [0]);
        }

        /// Produce one record to partition 0 of `topic` on `cluster`.
        fn produce_one(cluster: &MockKafka, topic: &str) {
            produce_to(cluster.bootstrap_servers(), topic, 0);
        }

        /// Writes one record to `partition` of `topic`.
        fn produce_to(brokers: impl Into<String>, topic: &str, partition: i32) {
            use crate::testutil::raw::{Raw as _, raw_config};
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", brokers)
                .build()
                .expect("producer");
            producer
                .send(
                    rdkafka::producer::BaseRecord::<(), _>::to(topic)
                        .partition(partition)
                        .payload("x"),
                )
                .expect("enqueue");
            rdkafka::producer::Producer::flush(&producer, HANG).expect("flush");
        }

        /// Partition 0 of `topic`, from its start.
        fn from_the_start(topic: &str) -> TopicPartitionList {
            let mut list = TopicPartitionList::new();
            list.add_partition_offset(topic, 0, Offset::Beginning)
                .expect("list entry");
            list
        }

        /// A record on the main queue ends the source, and the commits that
        /// follow store nothing for its partition, even for a later record that
        /// a lane read. A partition whose queue was never split delivers on the
        /// main queue. Regression for #3087.
        #[test]
        fn a_main_queue_record_ends_the_source() {
            use spate_core::checkpoint::AckSet;
            use spate_core::source::{PayloadBatch as _, SourceLane as _};
            let (cluster, mut source, _lanes) = assigned_on_mock(0);
            cluster.create_topic("unsplit", 1, 1).expect("create topic");
            produce_one(&cluster, "unsplit");
            source.config.topic = "unsplit".to_owned();
            let consumer = Arc::clone(&source.members[0].consumer);
            consumer.assign(&from_the_start("unsplit")).expect("assign");

            let mut failed = None;
            spate_test::wait_until(HANG, "the fatal error", || {
                failed = source.poll_events(Duration::from_millis(100)).err();
                failed.is_some()
            });
            let e = failed.expect("wait_until returned");
            assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
            assert!(e.reason().contains("offset 0 of partition 0"), "{e}");

            let queue = consumer
                .split_partition_queue("unsplit", 0)
                .expect("partition queue");
            produce_one(&cluster, "unsplit");
            let mut cp = Checkpointer::new();
            cp.begin_epoch(&[PartitionId(0)], 1);
            let mut position = TopicPartitionList::new();
            position.add_partition("unsplit", 0);
            let mut lane = KafkaLane::new(
                LaneId(0),
                PartitionId(0),
                queue,
                Arc::clone(&consumer),
                cp.handle(),
                position,
                Arc::new(Shared::new(None, -1)),
                Report::new(false, "unsplit"),
            );
            let mut read = None;
            spate_test::wait_until(HANG, "the later record", || {
                // Ahead of the record, the lane can return a batch with no
                // payload that retires offset 0. It is acknowledged too.
                if let Some(mut batch) = lane.poll(1, Duration::from_millis(100)).expect("poll") {
                    read = batch.next_payload().map(|p| p.offset);
                    batch.ack().accept_for_test();
                    let mut acks = AckSet::new();
                    acks.push(batch.ack().clone());
                    acks.deliver();
                }
                read.is_some()
            });
            assert_eq!(read, Some(1));
            cp.drain();
            let watermarks = cp.take_watermarks();
            assert_eq!(watermarks, [(PartitionId(0), 2)]);

            source.commit(&watermarks).expect("commit");
            source.flush_commits().expect("flush");
            let committed = consumer
                .committed_offsets(from_the_start("unsplit"), HANG)
                .expect("committed offsets");
            assert_eq!(committed.elements()[0].offset(), Offset::Invalid);
        }

        /// The call that takes a record off one consumer's main queue still
        /// polls the consumers after it.
        #[test]
        fn a_main_queue_record_leaves_the_next_consumer_served() {
            let cluster = MockKafka::new();
            cluster.create_topic("orders", 1, 1).expect("create topic");
            cluster.refuse_joins();
            produce_one(&cluster, "orders");
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let (mut source, _clock) = opened_unassigned_over(test_config(), store, 2);
            source.members[0]
                .consumer
                .assign(&from_the_start("orders"))
                .expect("assign");

            spate_test::wait_until(HANG, "the fatal error", || {
                source.poll_start = 0;
                source.injected_poll_error = Some((1, transport_failure()));
                source
                    .poll_events(Duration::from_millis(10))
                    .is_err_and(|e| e.class() == ErrorClass::Fatal)
            });
            assert!(
                source.injected_poll_error.is_none(),
                "consumer 1 was not polled"
            );
        }

        /// Leaves the group, so the test delivers the assignments itself, and
        /// discards what each client reported while it was subscribed.
        fn leave_the_group(source: &KafkaSource) {
            for member in &source.members {
                member.consumer.unsubscribe();
                while member.consumer.poll(Duration::ZERO).is_some() {}
            }
        }

        /// Assigns partition 0 to consumer 0 and `partition` to consumer 1,
        /// whose offer is accepted first and then drained and assigned again.
        /// Returns consumer 1's lane.
        fn reassigned(source: &mut KafkaSource, clock: &TestClock, partition: i32) -> KafkaLane {
            use spate_core::source::SourceLane as _;
            push_intent_to(source, 1, Intent::Assign(tpl_of(&[partition])));
            let _ = source.poll_events(Duration::ZERO);
            clock.advance(ASSIGN_HOLD);
            let first = source.poll_events(Duration::ZERO);
            let Ok(SourceEvent::LanesAssigned(first)) = first else {
                panic!("expected the held assignment, got {first:?}");
            };
            push_intent_to(source, 0, Intent::Assign(tpl_of(&[0])));
            let revoked = source.poll_events(Duration::ZERO);
            assert!(
                matches!(revoked, Ok(SourceEvent::LanesRevoked { .. })),
                "{revoked:?}"
            );
            drop(first);
            let second = source.poll_events(Duration::ZERO);
            let Ok(SourceEvent::LanesAssigned(lanes)) = second else {
                panic!("expected the reassignment, got {second:?}");
            };
            lanes
                .into_iter()
                .find(|l| l.partition() == PartitionId(partition as u32))
                .expect("consumer 1's lane")
        }

        /// [`first_offset`], where a client with no metadata for the partition
        /// reports retryable errors first.
        fn first_offset_past_errors(source: &mut KafkaSource, lane: &mut KafkaLane) -> i64 {
            use spate_core::source::{PayloadBatch as _, SourceLane as _};
            let mut read = None;
            spate_test::wait_until(HANG, "the lane's first record", || {
                if let Err(e) = source.poll_events(Duration::from_millis(20)) {
                    assert_ne!(e.class(), ErrorClass::Fatal, "{e}");
                }
                if let Ok(Some(mut batch)) = lane.poll(1, Duration::from_millis(20)) {
                    read = batch.next_payload().map(|p| p.offset);
                }
                read.is_some()
            });
            read.expect("wait_until returned")
        }

        /// A partition assigned twice before the client has its metadata is
        /// read through its lane. The mock answers the topic's metadata with an
        /// error until the second assignment, so the client knows no partition
        /// of it before then.
        #[test]
        fn a_reassigned_partition_without_metadata_reaches_its_lane() {
            use rdkafka::types::RDKafkaRespErr;
            let cluster = MockKafka::new();
            cluster.refuse_joins();
            cluster.create_topic("orders", 2, 1).expect("create topic");
            cluster
                .topic_error(
                    "orders",
                    RDKafkaRespErr::RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE,
                )
                .expect("topic error");
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let (mut source, clock) = opened_unassigned_over(test_config(), store, 2);
            leave_the_group(&source);
            let mut lane = reassigned(&mut source, &clock, 1);
            cluster
                .topic_error("orders", RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR)
                .expect("clear the topic error");
            produce_to(cluster.bootstrap_servers(), "orders", 1);
            assert_eq!(first_offset_past_errors(&mut source, &mut lane), 0);
        }

        /// A partition added to a topic the client already knows, and assigned
        /// twice before the client has metadata for it, is read through its
        /// lane. The mock cannot add a partition to a topic.
        #[test]
        #[ignore = "requires Docker"]
        fn real_broker_an_added_partition_reaches_its_lane_after_a_reassign() {
            use crate::testutil::raw::{Raw as _, raw_config};
            use rdkafka::admin::{
                AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication,
            };
            use rdkafka::client::DefaultClientContext;
            use spate_test_support::{KafkaBroker, SingleBroker, create_topics};
            let kafka = SingleBroker::start(KafkaBroker::selected()).expect("broker");
            let brokers = kafka.bootstrap().to_owned();
            let topic = NewTopic::new("orders", 1, TopicReplication::Fixed(1));
            create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
            let (mut source, clock) =
                opened_unassigned_over(test_config(), KafkaStoreConfig::new(&brokers), 2);
            leave_the_group(&source);
            for member in &source.members {
                member
                    .consumer
                    .client()
                    .fetch_metadata(Some("orders"), HANG)
                    .expect("metadata");
                spate_test::wait_until(HANG, "the group coordinator", || {
                    member
                        .consumer
                        .committed_offsets(from_the_start("orders"), Duration::from_secs(5))
                        .is_ok()
                });
            }
            let admin: AdminClient<DefaultClientContext> = raw_config()
                .set("bootstrap.servers", &brokers)
                .build()
                .expect("admin");
            let io = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let added = io
                .block_on(
                    admin.create_partitions(
                        &[NewPartitions::new("orders", 2)],
                        &AdminOptions::new(),
                    ),
                )
                .expect("add a partition");
            assert!(added.iter().all(Result::is_ok), "{added:?}");

            let mut lane = reassigned(&mut source, &clock, 1);
            produce_to(&brokers, "orders", 1);
            assert_eq!(first_offset_past_errors(&mut source, &mut lane), 0);
        }

        /// A disowned partition leaves both sets that `commit` reads, and the
        /// other partitions stay.
        #[test]
        fn a_disowned_partition_is_not_committable() {
            let mut source = opened_source(&[(0, 0), (1, 1)]);
            source.members[0].revoking.insert(LaneId(2), 0);
            source.members[0].revoking.insert(LaneId(3), 2);
            source.members[0].disown(0);
            assert_eq!(sorted(source.committable_partitions(0)), [1, 2]);
        }

        /// A store that librdkafka refuses for one partition of the list,
        /// while it accepts the others, fails the commit as retryable and
        /// names the partition.
        #[test]
        fn a_refused_element_fails_the_commit() {
            let mut cfg = test_config();
            // Bounds the close, which tries to commit the stored offset.
            cfg.rdkafka
                .insert("session.timeout.ms".into(), "6000".into());
            let mut source = opened_consumers(cfg, &[&[(0, 0), (1, 1)]]);
            // librdkafka holds partition 0 only; the source believes it owns both.
            source.members[0]
                .consumer
                .assign(&tpl_of(&[0]))
                .expect("local assign");
            match source.commit(&[(PartitionId(0), 5), (PartitionId(1), 5)]) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Retryable);
                    assert!(e.reason().contains("partition 1"), "{e}");
                }
                other => panic!("expected the refused element to fail the commit, got {other:?}"),
            }
        }

        /// A consumer poll's `UnknownTopicOrPartition` is retryable before the
        /// consumer's first assignment and fatal after it.
        #[test]
        fn unknown_topic_is_fatal_only_after_the_first_assignment() {
            for (started, class) in [(false, ErrorClass::Retryable), (true, ErrorClass::Fatal)] {
                let mut source = opened_consumers(test_config(), &[&[]]);
                source.members[0].saw_first_assignment = started;
                source.injected_poll_error = Some((
                    0,
                    rdkafka::error::KafkaError::MessageConsumption(
                        RDKafkaErrorCode::UnknownTopicOrPartition,
                    ),
                ));
                let err = source
                    .poll_events(Duration::ZERO)
                    .expect_err("the poll error");
                assert_eq!(err.class(), class, "started {started}: {err}");
                assert!(err.reason().starts_with("consumer poll"), "{err}");
            }
        }

        /// A store that librdkafka refuses for every partition of the list
        /// fails the commit as retryable.
        #[test]
        fn a_store_refused_for_every_partition_fails_the_commit() {
            // librdkafka holds no partition; the source believes it owns 0.
            let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
            let err = source
                .commit(&[(PartitionId(0), 5)])
                .expect_err("a store of an unassigned partition fails");
            assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
            assert!(
                spate_core::error::chain(&err).contains("store offsets: "),
                "{err}"
            );
        }

        /// A rebalance error on one consumer while another keeps its lanes
        /// opens no assignment deadline, since the source still holds
        /// partitions.
        #[test]
        fn an_error_beside_live_lanes_opens_no_deadline() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            push_intent_to(
                &source,
                1,
                Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
            );
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::LanesRevoked { .. })
            ));
            assert!(
                source.assignment_wait.is_none(),
                "consumer 0 still holds partition 0"
            );
        }

        /// A transport failure as a consumer poll returns it.
        fn transport_failure() -> rdkafka::error::KafkaError {
            rdkafka::error::KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure)
        }

        /// A call whose consumer poll returns a retryable error still acts on
        /// another consumer's queued assignment, and reports the poll error
        /// when holding that assignment yields no event. Regression for #1673.
        #[test]
        fn a_poll_error_does_not_leave_the_intent_queued() {
            let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
            for member in &mut source.members {
                member.phase = Phase::Joining;
            }
            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            source.injected_poll_error = Some((1, transport_failure()));

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                    assert!(e.reason().starts_with("consumer poll"), "{e}");
                }
                other => panic!("expected the poll error, got {other:?}"),
            }
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
        }

        /// A revocation acted on in a call whose consumer poll returns a
        /// retryable error is returned in place of that error, so the runtime
        /// drains the lanes before they are released. Regression for #1673.
        #[test]
        fn a_revocation_beside_a_poll_error_is_surfaced() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            push_intent_to(&source, 0, Intent::Revoke(tpl_of(&[0])));
            source.injected_poll_error = Some((1, transport_failure()));

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                    assert_eq!(lane_ids(&lanes), [0]);
                }
                other => panic!("expected lane 0 revoked, got {other:?}"),
            }
            assert!(
                source.injected_poll_error.is_none() && source.last_consumer_error.is_some(),
                "the call polled the injected error"
            );
        }

        /// The drain that settling held assignments starts is returned in
        /// place of a retryable poll error in the same call.
        #[test]
        fn an_epoch_drain_beside_a_poll_error_is_surfaced() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            source.injected_poll_error = Some((0, transport_failure()));

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, .. }) => {
                    assert_eq!(lane_ids(&lanes), [0]);
                }
                other => panic!("expected the live lanes drained, got {other:?}"),
            }
            assert!(
                source.injected_poll_error.is_none(),
                "the call polled the error"
            );
        }

        /// An error from settling the held assignments is reported in place
        /// of a retryable poll error in the same call.
        #[test]
        fn a_settle_error_beside_a_poll_error_is_reported() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Held(tpl_of(&[3]));
            source.members[1].phase = Phase::Held(tpl_of(&[1, 3]));
            source.members[0].generation = Some(7);
            source.members[1].generation = Some(7);
            source.injected_poll_error = Some((1, transport_failure()));

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("partition 3"), "{e}");
                }
                other => panic!("expected the settle error, got {other:?}"),
            }
        }

        /// A fatal consumer poll error is reported by the call that polled
        /// it, before that call acts on a queued assignment.
        #[test]
        fn a_fatal_poll_error_beside_a_queued_intent_is_reported() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            source.members[0].phase = Phase::Joining;
            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            source.injected_poll_error = Some((
                1,
                rdkafka::error::KafkaError::MessageConsumptionFatal(
                    RDKafkaErrorCode::FencedInstanceId,
                ),
            ));

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                }
                other => panic!("expected the fatal poll error, got {other:?}"),
            }
            assert!(
                matches!(source.members[0].phase, Phase::Joining),
                "the assignment was acted on"
            );
        }

        /// A rebalance error acted on in a call whose consumer poll returns a
        /// retryable error is reported in place of that error.
        #[test]
        fn a_rebalance_error_beside_a_poll_error_is_reported() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            push_intent_to(
                &source,
                0,
                Intent::Error(RDKafkaErrorCode::GroupAuthorizationFailed),
            );
            source.injected_poll_error = Some((1, transport_failure()));

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("rebalance error"), "{e}");
                }
                other => panic!("expected the rebalance error, got {other:?}"),
            }
        }

        /// The hold runs from the first held assignment of a rebalance, and a
        /// later consumer's assignment does not extend it.
        #[test]
        fn a_later_assignment_does_not_extend_the_hold() {
            let mut source = opened_consumers(test_config(), &[&[], &[], &[]]);
            let clock = freeze(&mut source);
            for member in &mut source.members {
                member.phase = Phase::Joining;
            }
            push_intent_to(&source, 0, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));

            clock.advance(ASSIGN_HOLD - Duration::from_millis(1));
            push_intent_to(&source, 1, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Held(_)));
            assert!(matches!(source.members[1].phase, Phase::Held(_)));

            // The clock is at the end of the first hold. A hold measured from
            // consumer 1's assignment would still be running.
            clock.advance(Duration::from_millis(1));
            poll_quiet(&mut source);
            assert!(matches!(source.members[0].phase, Phase::Assigned));
            assert!(matches!(source.members[1].phase, Phase::Assigned));
            assert!(matches!(source.members[2].phase, Phase::Joining));
        }

        /// The source's `Debug` names its consumer count and live lanes.
        #[test]
        fn debug_names_the_consumers_and_lanes() {
            let source = opened_consumers(test_config(), &[&[(0, 0), (1, 1)], &[(2, 2)]]);
            let shown = format!("{source:?}");
            assert!(shown.contains("consumers: 2"), "{shown}");
            assert!(shown.contains("lanes: 3"), "{shown}");
        }

        /// Each consumer publishes lag only for its own partitions: the other
        /// consumer's snapshot carries the partition too, with the stale
        /// figure it last saw, and must not overwrite the owner's.
        #[test]
        fn lag_comes_from_the_owning_consumer_only() {
            for owner in [0, 1] {
                let component = spate_test::unique_name("source");
                let rendered = spate_test::render_metrics(|| {
                    let lanes: [&[(u32, i32)]; 2] = if owner == 0 {
                        [&[(0, 0)], &[]]
                    } else {
                        [&[], &[(0, 0)]]
                    };
                    let mut source = opened_consumers(test_config(), &lanes);
                    source.metrics = Some(Arc::new(SourceMetrics::new(
                        &spate_core::metrics::ComponentLabels::new(
                            "orders",
                            component.clone(),
                            "kafka",
                        ),
                    )));
                    for (k, member) in source.members.iter().enumerate() {
                        let lag = if k == owner { 5 } else { 100 };
                        let mut snapshot = parked(&[0]);
                        for p in snapshot
                            .topics
                            .get_mut("orders")
                            .unwrap()
                            .partitions
                            .values_mut()
                        {
                            p.consumer_lag = lag;
                        }
                        *member.consumer.context().stats.lock().unwrap() = Some(Box::new(snapshot));
                    }
                    source.publish_stats().expect("no partition is misplaced");
                });
                let series = format!(
                    r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 5"#
                );
                assert!(rendered.contains(&series), "owner {owner}:\n{rendered}");
            }
        }

        /// A partition back on a consumer that committed it during an earlier
        /// assignment: librdkafka still measures from that old commit, while
        /// the group has since committed the partition to its end.
        /// Regression for #1774.
        #[test]
        fn lag_on_a_returned_partition_is_measured_from_its_assignment_commit() {
            let component = spate_test::unique_name("source");
            let rendered = spate_test::render_metrics(|| {
                let mut source = opened_consumers(test_config(), &[&[(0, 0)]]);
                source.metrics = Some(Arc::new(SourceMetrics::new(
                    &spate_core::metrics::ComponentLabels::new(
                        "orders",
                        component.clone(),
                        "kafka",
                    ),
                )));
                source.members[0]
                    .watermarks
                    .insert(0, Arc::new(Shared::new(Some(10_000), -1)));
                let mut snapshot = parked(&[0]);
                for p in snapshot
                    .topics
                    .get_mut("orders")
                    .unwrap()
                    .partitions
                    .values_mut()
                {
                    p.committed_offset = 5_000;
                    p.hi_offset = 10_000;
                    p.ls_offset = 10_000;
                    p.consumer_lag = 5_000;
                }
                *source.members[0].consumer.context().stats.lock().unwrap() =
                    Some(Box::new(snapshot));
                source.publish_stats().expect("no partition is misplaced");
            });
            let series = format!(
                r#"spate_source_lag_records{{pipeline="orders",component="{component}",component_type="kafka",partition="0"}} 0"#
            );
            assert!(rendered.contains(&series), "{rendered}");
        }

        /// A partition that moved from one consumer to another is released
        /// from the first consumer's series and kept in the second's.
        #[test]
        fn the_prune_releases_a_partition_that_moved_between_consumers() {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            metrics::with_local_recorder(&recorder, || {
                let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[]]);
                for (k, member) in source.members.iter_mut().enumerate() {
                    let meter = runtime_meter(MetricRole::Source, "moved", "source");
                    member.stats = Some(
                        crate::metrics::KafkaConsumerStatsMetrics::for_source_consumer(
                            meter,
                            true,
                            Some(k),
                        ),
                    );
                }
                let owned = source.members[0].live_partition_ids();
                source.members[0]
                    .stats
                    .as_mut()
                    .unwrap()
                    .update(&parked(&[0]), "orders", &owned);

                // Partition 0 moves to consumer 1.
                source.members[0].assignment.clear();
                source.members[1].assignment.insert(LaneId(5), 0);
                let owned = source.members[1].live_partition_ids();
                source.members[1]
                    .stats
                    .as_mut()
                    .unwrap()
                    .update(&parked(&[0]), "orders", &owned);
                source.prune_partition_series();
            });
            let rendered = handle.render();
            let std = r#"pipeline="moved",component="source",component_type="kafka""#;
            for (client, value) in [("consumer-0", 0), ("consumer-1", 1)] {
                let series = format!(
                    r#"spate_kafka_source_partition_not_fetching{{{std},client="{client}",partition="0"}} {value}"#
                );
                assert!(rendered.contains(&series), "{series}:\n{rendered}");
            }
        }
    }

    /// Dropping the source while its consumer's assignment is held returns.
    /// Consumer close completes a held assignment on its own. Every
    /// committed-offset lookup fails, so under `latest` the offer stays held
    /// for a retry.
    #[test]
    fn dropping_with_a_held_assignment_returns() {
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        cluster.request_errors(
            RDKafkaApiKey::OffsetFetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN; 1000],
        );
        let mut cfg = test_config();
        cfg.group_id = "drop-held".into();
        cfg.rdkafka = std::collections::BTreeMap::from([
            ("auto.offset.reset".to_string(), "latest".to_string()),
            ("session.timeout.ms".to_string(), "6000".to_string()),
        ]);
        let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        spate_test::wait_until(HANG, "an assignment held", || {
            let _ = source.poll_events(Duration::from_millis(50));
            source
                .members
                .iter()
                .any(|m| matches!(m.phase, Phase::Held(_)))
        });
        crate::testutil::assert_returns(
            cluster,
            HANG,
            "dropping the source with an assignment held",
            move || drop(source),
        );
    }

    /// The broker calls one accept or one commit flush makes at sixteen
    /// consumers, read on a frozen clock that the hook moves by what each call
    /// costs.
    mod accept_bounds {
        use super::*;
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        use std::sync::Mutex;

        const CONSUMERS: usize = 16;

        type Calls = Arc<Mutex<Vec<BrokerCall>>>;

        /// A mock cluster with one `orders` partition per consumer, on which no
        /// group forms. No test here needs a group: the start commit's test sets
        /// its generation by hand, and a flush's consumers hold no assignment, so
        /// each answers `NoOffset` before any request.
        fn mock() -> MockKafka {
            let cluster = MockKafka::new();
            let partitions = i32::try_from(CONSUMERS).expect("partitions");
            cluster
                .create_topic("orders", partitions, 1)
                .expect("create topic");
            cluster.refuse_joins();
            cluster
        }

        /// An opened source of `consumers` under `policy` on a frozen clock, whose
        /// hook records each broker call and then advances the clock by `cost`.
        fn recording(
            cluster: &MockKafka,
            policy: &str,
            consumers: usize,
            cost: impl Fn(&BrokerCall) -> Duration + Send + Sync + 'static,
        ) -> (KafkaSource, Arc<TestClock>, Calls) {
            recording_with(cluster, policy, consumers, &[], cost)
        }

        /// [`recording`], with `extra` in the `rdkafka` passthrough.
        fn recording_with(
            cluster: &MockKafka,
            policy: &str,
            consumers: usize,
            extra: &[(&str, &str)],
            cost: impl Fn(&BrokerCall) -> Duration + Send + Sync + 'static,
        ) -> (KafkaSource, Arc<TestClock>, Calls) {
            let mut cfg = test_config();
            for (key, value) in extra {
                cfg.rdkafka.insert((*key).to_owned(), (*value).to_owned());
            }
            cfg.group_id = spate_test::unique_name("bounds");
            cfg.consumers = consumers;
            cfg.rdkafka
                .insert("auto.offset.reset".to_string(), policy.to_string());
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            let clock = freeze(&mut source);
            let calls: Calls = Arc::default();
            let (moved, seen) = (Arc::clone(&clock), Arc::clone(&calls));
            source.on_broker_call = Some(Box::new(move |call| {
                seen.lock().expect("calls").push(call);
                moved.advance(cost(&call));
            }));
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");
            (source, clock, calls)
        }

        /// The end read and the seek of an accept get what the lookup left of
        /// its one bound: a seek with time left gets that time, and none is
        /// sent once the bound is spent, which leaves the partition waiting.
        #[test]
        fn the_end_read_and_the_seek_get_what_the_lookup_left() {
            let secs = Duration::from_secs;
            for (listing_cost, seek) in [(secs(0), Some(secs(6))), (secs(6), None)] {
                let cluster = mock();
                produce_orders(&cluster, 5);
                let (mut source, _clock, recorded) =
                    recording(&cluster, "earliest", 1, move |call| match call {
                        BrokerCall::Lookup { .. } => secs(4),
                        BrokerCall::Listing { .. } => listing_cost,
                        _ => Duration::ZERO,
                    });
                source.seek_with = Some(Box::new(|list, _| Ok(list)));
                commit_orders(&cluster, &source.config.group_id, 2);
                let until = source.clock.now() + source.lookup_timeout;
                let offers = [(0, tpl_of(&[0]))];
                let starts = source
                    .prepare_starts(&offers, until)
                    .expect("no fatal")
                    .expect("a start");
                assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
                source
                    .accept_assignment(0, &offers[0].1, &starts[0], until)
                    .expect("accept");
                let mut want = vec![
                    BrokerCall::Lookup {
                        k: 0,
                        budget: secs(10),
                    },
                    BrokerCall::Listing {
                        k: 0,
                        budget: secs(6),
                    },
                ];
                want.extend(seek.map(|budget| BrokerCall::Seek { k: 0, budget }));
                assert_eq!(calls(&recorded), want);
                assert_eq!(source.members[0].validating.contains(&0), seek.is_none());
            }
        }

        /// Under `error`, a commit with an epoch is sought with no end read,
        /// since the end cannot change its start.
        #[test]
        fn the_error_policy_seeks_with_no_end_read() {
            let cluster = mock();
            produce_orders(&cluster, 5);
            let (mut source, _clock, recorded) =
                recording(&cluster, "error", 1, |_| Duration::ZERO);
            commit_orders(&cluster, &source.config.group_id, 2);
            let until = source.clock.now() + source.lookup_timeout;
            let starts = source
                .prepare_starts(&[(0, tpl_of(&[0]))], until)
                .expect("no fatal")
                .expect("a start");
            assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
            assert_eq!(
                calls(&recorded),
                [BrokerCall::Lookup {
                    k: 0,
                    budget: source.lookup_timeout,
                }]
            );
        }

        /// Under `latest`, a partition whose commit carries an epoch is sought
        /// to its commit when its end cannot be read, by a failed listing or
        /// with no time left, and the offers are not retried: only an
        /// uncommitted partition needs its end.
        #[test]
        fn a_committed_partition_is_sought_when_its_end_cannot_be_read() {
            use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
            let secs = Duration::from_secs;
            for (lookup_cost, refused) in [(secs(10), false), (secs(0), true)] {
                let cluster = mock();
                produce_orders(&cluster, 5);
                let (mut source, _clock, recorded) =
                    recording(&cluster, "latest", 1, move |call| match call {
                        BrokerCall::Lookup { .. } => lookup_cost,
                        _ => Duration::ZERO,
                    });
                commit_orders(&cluster, &source.config.group_id, 2);
                if refused {
                    cluster.request_errors(
                        RDKafkaApiKey::ListOffsets,
                        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
                    );
                }
                let until = source.clock.now() + source.lookup_timeout;
                let mut starts = Vec::new();
                let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                    starts = source
                        .prepare_starts(&[(0, tpl_of(&[0]))], until)
                        .expect("no fatal")
                        .expect("a start, with no retry");
                });
                assert_eq!(starts[0].seek.count(), 1, "the commit is sought");
                let unread: Vec<&String> = lines
                    .iter()
                    .filter(|l| l.contains("reading end offsets failed"))
                    .collect();
                assert_eq!(unread.len(), 1, "{lines:#?}");
                assert!(unread[0].contains("consumer=0"), "{}", unread[0]);
                let listed = calls(&recorded)
                    .iter()
                    .any(|c| matches!(c, BrokerCall::Listing { .. }));
                assert_eq!(listed, refused, "a lookup that took {lookup_cost:?}");
            }
        }

        /// Produce `n` records to partition 0 of `cluster`'s topic `orders`.
        fn produce_orders(cluster: &MockKafka, n: usize) {
            use crate::testutil::raw::{Raw as _, raw_config};
            let producer: rdkafka::producer::BaseProducer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .build()
                .expect("producer");
            for _ in 0..n {
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), _>::to("orders")
                            .partition(0)
                            .payload(&b"r"[..]),
                    )
                    .expect("enqueue");
            }
            rdkafka::producer::Producer::flush(&producer, Duration::from_secs(30)).expect("flush");
        }

        /// Commit `offset` on partition 0 of `cluster`'s topic `orders` for
        /// `group`.
        fn commit_orders(cluster: &MockKafka, group: &str, offset: i64) {
            use crate::testutil::raw::{Raw as _, raw_config};
            let committer: BaseConsumer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", group)
                .build()
                .expect("committer");
            let mut list = TopicPartitionList::new();
            list.add_partition_offset("orders", 0, Offset::Offset(offset))
                .expect("offset");
            committer
                .commit(&list, rdkafka::consumer::CommitMode::Sync)
                .expect("commit");
        }

        /// One offer per consumer, of the partition with its index.
        fn offers() -> Vec<(usize, TopicPartitionList)> {
            (0..CONSUMERS)
                .map(|k| (k, tpl_of(&[i32::try_from(k).expect("partition")])))
                .collect()
        }

        fn calls(recorded: &Calls) -> Vec<BrokerCall> {
            recorded.lock().expect("calls").clone()
        }

        /// The lookups of one accept under `earliest` share one
        /// `crate::client::COMMITTED_LOOKUP_MAX`: once it is spent, the consumers left make
        /// none, so a slow coordinator holds the controller thread for one bound
        /// whatever the consumer count.
        #[test]
        fn the_lookups_of_one_accept_share_one_bound() {
            let cluster = mock();
            let (mut source, _clock, recorded) =
                recording(&cluster, "earliest", CONSUMERS, |_| Duration::from_secs(4));
            let starts = source
                .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
                .expect("no fatal")
                .expect("earliest leaves a start it cannot read to librdkafka");
            assert_eq!(starts.len(), CONSUMERS);
            let secs = Duration::from_secs;
            assert_eq!(
                calls(&recorded),
                [
                    BrokerCall::Lookup {
                        k: 0,
                        budget: secs(10)
                    },
                    BrokerCall::Lookup {
                        k: 1,
                        budget: secs(6)
                    },
                    BrokerCall::Lookup {
                        k: 2,
                        budget: secs(2)
                    },
                ]
            );
        }

        /// The accept's bound is a quarter of `max.poll.interval.ms` when that is
        /// under the 10 s cap, so the lookups end before librdkafka evicts the
        /// member for not polling. Regression for #1529.
        #[test]
        fn the_lookup_bound_follows_a_short_poll_interval() {
            let cluster = mock();
            let short = [
                ("max.poll.interval.ms", "8000"),
                ("session.timeout.ms", "6000"),
            ];
            let (mut source, _clock, recorded) =
                recording_with(&cluster, "earliest", CONSUMERS, &short, |_| {
                    Duration::from_millis(500)
                });
            source
                .prepare_starts(&offers(), source.clock.now() + source.lookup_timeout)
                .expect("no fatal")
                .expect("earliest leaves a start it cannot read to librdkafka");
            let millis = Duration::from_millis;
            assert_eq!(
                calls(&recorded),
                [
                    BrokerCall::Lookup {
                        k: 0,
                        budget: millis(2000)
                    },
                    BrokerCall::Lookup {
                        k: 1,
                        budget: millis(1500)
                    },
                    BrokerCall::Lookup {
                        k: 2,
                        budget: millis(1000)
                    },
                    BrokerCall::Lookup {
                        k: 3,
                        budget: millis(500)
                    },
                ]
            );
        }

        /// Under `latest` the listing gets what the lookup left of the accept's one
        /// bound, and none runs once the lookup has spent it all. One consumer
        /// reads every offered partition, so one is enough.
        #[test]
        fn the_listing_gets_what_the_lookup_left() {
            let secs = Duration::from_secs;
            for (spent, listing) in [(7, Some(3)), (10, None)] {
                let cluster = mock();
                let (mut source, _clock, recorded) =
                    recording(&cluster, "latest", 1, move |call| match call {
                        BrokerCall::Lookup { .. } => secs(spent),
                        _ => Duration::ZERO,
                    });
                let every = (0..CONSUMERS)
                    .map(|p| i32::try_from(p).expect("partition"))
                    .collect::<Vec<_>>();
                let read = source
                    .prepare_starts(
                        &[(0, tpl_of(&every))],
                        source.clock.now() + source.lookup_timeout,
                    )
                    .expect("no fatal");
                let mut want = vec![BrokerCall::Lookup {
                    k: 0,
                    budget: secs(10),
                }];
                want.extend(listing.map(|left| BrokerCall::Listing {
                    k: 0,
                    budget: secs(left),
                }));
                assert_eq!(calls(&recorded), want, "a lookup that took {spent} s");
                if listing.is_none() {
                    assert_eq!(
                        read.err().as_ref().map(SourceError::reason),
                        Some("no time left to list end offsets"),
                        "the offers are retried"
                    );
                }
            }
        }

        /// The start commits of one accept are all sent before the first wait, and
        /// the waits share one `COMMIT_TIMEOUT` of their own, from after the
        /// lookups: an accept waits for the slowest answer and not their sum.
        #[test]
        fn the_start_commits_of_one_accept_wait_together_on_their_own_bound() {
            // Sixteen of these leave every wait a budget, so none goes unanswered
            // and holds the consumers' close.
            const WAIT: Duration = Duration::from_millis(500);
            let cluster = mock();
            cluster.request_errors(
                RDKafkaApiKey::OffsetCommit,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN; CONSUMERS],
            );
            let (mut source, clock, recorded) =
                recording(&cluster, "latest", CONSUMERS, |call| match call {
                    BrokerCall::CommitWait { .. } => WAIT,
                    _ => Duration::ZERO,
                });
            for member in &mut source.members {
                member.generation = Some(0);
            }
            let starts = (0..CONSUMERS)
                .map(|k| {
                    let partition = i32::try_from(k).expect("partition");
                    let mut to_commit = TopicPartitionList::new();
                    to_commit
                        .add_partition_offset("orders", partition, Offset::Offset(0))
                        .expect("offset");
                    Prepared {
                        list: tpl_of(&[partition]),
                        to_commit,
                        seek: TopicPartitionList::new(),
                    }
                })
                .collect();
            // The lookups have spent their whole bound.
            clock.advance(crate::client::COMMITTED_LOOKUP_MAX);
            source
                .commit_starts(offers(), starts)
                .expect("an unknown error is retried");
            let sent = (0..CONSUMERS).map(|k| BrokerCall::CommitSent { k });
            let waits = (0..CONSUMERS).map(|k| BrokerCall::CommitWait {
                k,
                budget: COMMIT_TIMEOUT - WAIT * u32::try_from(k).expect("index"),
            });
            assert_eq!(calls(&recorded), sent.chain(waits).collect::<Vec<_>>());
        }

        /// A flush sends every consumer's commit before the first wait, and the
        /// waits share one `COMMIT_TIMEOUT` from after the sends, so it takes as
        /// long as the slowest answer. A consumer with nothing stored answers
        /// `NoOffset`, and the flush still succeeds.
        #[test]
        fn a_flush_sends_every_commit_before_the_first_wait() {
            const SEND: Duration = Duration::from_millis(100);
            const WAIT: Duration = Duration::from_millis(500);
            let cluster = mock();
            let (mut source, _clock, recorded) =
                recording(&cluster, "latest", CONSUMERS, |call| match call {
                    BrokerCall::CommitSent { .. } => SEND,
                    BrokerCall::CommitWait { .. } => WAIT,
                    _ => Duration::ZERO,
                });
            source
                .flush_commits()
                .expect("nothing stored is not a failure");
            let sent = (0..CONSUMERS).map(|k| BrokerCall::CommitSent { k });
            let waits = (0..CONSUMERS).map(|k| BrokerCall::CommitWait {
                k,
                budget: COMMIT_TIMEOUT - WAIT * u32::try_from(k).expect("index"),
            });
            assert_eq!(calls(&recorded), sent.chain(waits).collect::<Vec<_>>());
        }
    }

    /// Dropping the source with a rebalance on a consumer's queue, as after
    /// the controller's last `poll_events`. The tests stop on librdkafka's
    /// group lines, and each asserts what the drop did, since a drop that
    /// hangs depends on a race these lines do not reproduce.
    mod queued_rebalance {
        use super::*;
        use crate::testutil::mock::MockKafka;
        use crate::testutil::raw::{Raw as _, raw_config};
        use crate::testutil::{ASSIGN_STOP, returns_within, stop_at};
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        use spate_core::clock::{Clock as _, SystemClock};
        use spate_test::{HANG, capture_logs, wait_until};
        use std::sync::mpsc;
        use tracing::Level;

        const REVOKE_STOP: &str = "delegating revoke";
        const LOST_STOP: &str = r#"fac="LOST""#;
        /// The member starts rebalancing. Its `delegating revoke` line and the
        /// rebalance event follow.
        const REBALANCE_STOP: &str = r#"fac="REBALANCE""#;
        /// An `unassign` ran, and a serve after it reached this line.
        const UNASSIGNED: &str = r#"fac="CLEARASSIGN""#;
        /// librdkafka received an `assign` or `unassign` call, and a serve
        /// after it reached this line.
        const UNASSIGN_OP: &str = "received op ASSIGN";

        type Member = Arc<BaseConsumer<SourceContext>>;

        fn mock() -> MockKafka {
            let cluster = MockKafka::new();
            cluster.create_topic("orders", 2, 1).expect("create topic");
            cluster
        }

        /// A source of `consumers` logging librdkafka's group protocol.
        fn config(group: &str, consumers: usize) -> KafkaSourceConfig {
            let mut cfg = test_config();
            cfg.group_id = group.into();
            cfg.consumers = consumers;
            cfg.rdkafka = std::collections::BTreeMap::from([
                ("debug".to_string(), "cgrp".to_string()),
                ("session.timeout.ms".to_string(), "6000".to_string()),
            ]);
            cfg
        }

        /// A source opened from `cfg` on `cluster`, and its consumers, which
        /// outlive a drop of the source so a test can read them before they
        /// close.
        fn open(cluster: &MockKafka, cfg: KafkaSourceConfig) -> (KafkaSource, Vec<Member>) {
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");
            let members = source
                .members
                .iter()
                .map(|m| Arc::clone(&m.consumer))
                .collect();
            (source, members)
        }

        /// `poll_events` until an assignment is live, and return its lanes.
        pub(super) fn live_lanes(source: &mut KafkaSource) -> Vec<KafkaLane> {
            let mut lanes = Vec::new();
            wait_until(HANG, "a live assignment", || {
                match source.poll_events(Duration::from_millis(50)) {
                    Ok(SourceEvent::LanesAssigned(new)) => {
                        lanes = new;
                        true
                    }
                    _ => false,
                }
            });
            lanes
        }

        /// A member with no generation commits nothing and loses its offer, since
        /// the broker takes a generation of -1 as a simple consumer's and it could
        /// replace a peer's offset. A member with one sends the commit, whose
        /// scripted failure holds the offer.
        #[test]
        fn a_member_with_no_generation_is_discarded_with_no_commit() {
            let cluster = mock();
            cluster.request_errors(
                RDKafkaApiKey::OffsetCommit,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN],
            );
            let mut cfg = config("no-generation", 1);
            cfg.rdkafka
                .insert("auto.offset.reset".to_string(), "latest".to_string());
            let (mut source, _members) = open(&cluster, cfg);
            let mut to_commit = TopicPartitionList::new();
            to_commit
                .add_partition_offset("orders", 0, Offset::Offset(0))
                .expect("offset");
            let starts = |to_commit: &TopicPartitionList| {
                vec![Prepared {
                    list: tpl_of(&[0]),
                    to_commit: to_commit.clone(),
                    seek: TopicPartitionList::new(),
                }]
            };
            source.members[0].generation = Some(-1);
            let (kept, _, retry) = source
                .commit_starts(vec![(0, tpl_of(&[0]))], starts(&to_commit))
                .expect("no fatal");
            assert!(kept.is_empty() && retry.is_none());
            source.members[0].generation = Some(0);
            let (kept, _, retry) = source
                .commit_starts(vec![(0, tpl_of(&[0]))], starts(&to_commit))
                .expect("no fatal");
            assert_eq!(kept.len(), 1);
            assert!(retry.is_some());
        }

        /// A reassign whose lookup fails keeps the offer of the consumer that
        /// held one and the partitions of the consumer that was only drained,
        /// and once the pace comes due every consumer's lanes arrive as one set.
        #[test]
        fn a_reassign_whose_lookup_fails_is_retried_as_one_lane_set() {
            let cluster = mock();
            cluster.hold_first_rebalance();
            let mut cfg = config("retried-reassign", 2);
            cfg.rdkafka
                .insert("auto.offset.reset".to_string(), "latest".to_string());
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            let clock = freeze(&mut source);
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");
            // The first accept can go to one consumer alone, so wait for the group
            // to give each consumer a lane.
            let mut lanes = Vec::new();
            wait_until(HANG, "a lane on each consumer", || {
                if let Ok(SourceEvent::LanesAssigned(new)) =
                    source.poll_events(Duration::from_millis(50))
                {
                    lanes = new;
                }
                source.members.iter().all(|m| !m.assignment.is_empty())
            });
            let held = 0;
            let partition = source.members[held]
                .assignment
                .values()
                .copied()
                .next()
                .expect("a partition");
            // An offer for one consumer while lanes are live: the source drains
            // every lane, and the other consumer's come back from its revoking set.
            push_intent_to(&source, held, Intent::Assign(tpl_of(&[partition])));
            wait_until(HANG, "the drain", || {
                matches!(
                    source.poll_events(Duration::from_millis(10)),
                    Ok(SourceEvent::LanesRevoked { .. })
                )
            });
            drop(lanes);
            cluster.request_errors(
                RDKafkaApiKey::OffsetFetch,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN],
            );
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::Idle)
            ));
            assert!(source.start_retry_at.is_some(), "the lookup failed");
            assert!(matches!(source.members[held].phase, Phase::Held(_)));
            assert!(matches!(source.members[1 - held].phase, Phase::Assigned));
            clock.advance(START_RETRY_PACE);
            let mut assigned = None;
            wait_until(HANG, "the next lane set", || {
                match source.poll_events(Duration::from_millis(10)) {
                    Ok(SourceEvent::LanesAssigned(new)) => {
                        assigned = Some(new.len());
                        drop(new);
                        true
                    }
                    _ => false,
                }
            });
            assert_eq!(assigned, Some(2), "every consumer's lanes arrive together");
        }

        /// A reassign that runs while each client holds a revocation the source
        /// has not seen leaves it unanswered. The source then surfaces it, and
        /// the group gives the source lanes again. `unassign` in the reassign
        /// would answer it.
        #[test]
        fn a_reassign_leaves_an_unseen_revocation_unanswered() {
            let cluster = mock();
            cluster.hold_first_rebalance();
            let group = "unseen-revocation";
            let (mut source, members) = open(&cluster, config(group, 2));
            let mut lanes = Vec::new();
            wait_until(HANG, "a lane on each consumer", || {
                if let Ok(SourceEvent::LanesAssigned(new)) =
                    source.poll_events(Duration::from_millis(50))
                {
                    lanes = new;
                }
                source.members.iter().all(|m| !m.assignment.is_empty())
            });
            let mine = *source.members[0].assignment.values().next().expect("one");
            push_intent_to(&source, 0, Intent::Assign(tpl_of(&[mine])));
            wait_until(HANG, "the drain", || {
                matches!(
                    source.poll_events(Duration::from_millis(10)),
                    Ok(SourceEvent::LanesRevoked { .. })
                )
            });
            drop(lanes);
            assert_eq!(source.after_drain, Some(AfterDrain::Reassign));
            let joiner = joiner(&cluster, group);
            stop_at(&members[0], REBALANCE_STOP);
            stop_at(&members[1], REBALANCE_STOP);
            assert_no_intents(&members);
            let mut lanes = Vec::new();
            let lines = capture_logs(Level::DEBUG, || {
                let event = source.poll_events(Duration::ZERO);
                let Ok(SourceEvent::LanesAssigned(new)) = event else {
                    panic!("expected the reassignment, got {event:?}");
                };
                lanes = new;
                for m in &members {
                    assert_eq!(m.assignment().expect("assignment").count(), 1);
                }
                // Serve each client up to its revocation, which the source
                // has still not acted on.
                wait_until(HANG, "both revocations queued", || {
                    members.iter().all(|m| {
                        let _ = m.poll(Duration::from_millis(5));
                        !m.context().intents.lock().expect("lock").is_empty()
                    })
                });
            });
            assert!(
                !lines
                    .iter()
                    .any(|l| l.contains("wait-unassign-to-complete")),
                "the client answered the revocation: {lines:#?}"
            );
            // The capture holds the group's own lines, so the check above read them.
            assert!(
                lines.iter().any(|l| l.contains("new assignment of 0")),
                "{lines:#?}"
            );
            assert_eq!(lanes.len(), 2);
            let mut lanes = Some(lanes);
            let (mut revoked, mut again) = (false, false);
            wait_until(HANG, "the revocation, then lanes again", || {
                match source.poll_events(Duration::from_millis(20)) {
                    Ok(SourceEvent::LanesRevoked { lanes: ids, .. }) => {
                        if !revoked {
                            assert_eq!(ids.len(), 2);
                        }
                        drop(lanes.take());
                        revoked = true;
                    }
                    Ok(SourceEvent::LanesAssigned(new)) => {
                        assert!(revoked, "lanes before the revocation");
                        lanes = Some(new);
                        again = true;
                    }
                    Err(e) => assert_ne!(e.class(), ErrorClass::Fatal, "{e}"),
                    _ => {}
                }
                again
            });
            drop(lanes);
            drop(source);
            assert_closes(cluster, move || {
                drop(members);
                drop(joiner);
            });
        }

        /// A retry outside a reassign leaves no reassign behind, so the next
        /// attempt still waits for a consumer that has not joined.
        #[test]
        fn a_retried_accept_arms_no_reassign() {
            let (mut source, _clock) = opened_unassigned(latest_config(), 1);
            let offers = vec![(0, tpl_of(&[0]))];
            let _ = source.retry_starts(offers, &[0], false, &SourceError::retryable("a reason"));
            assert_eq!(source.after_drain, None);
        }

        /// A start position that could not be settled after the first
        /// assignment is the last consumer error, which the deadline error
        /// after a lost assignment carries as its source.
        #[test]
        fn a_start_retry_after_the_first_assignment_is_the_last_consumer_error() {
            let (mut source, _clock) = opened_unassigned(latest_config(), 1);
            source.saw_first_assignment = true;
            let offers = vec![(0, tpl_of(&[0]))];
            let reason = SourceError::retryable("committing a start offset");
            let _ = source.retry_starts(offers, &[0], false, &reason);
            let last = source.last_consumer_error.as_ref().map(|(_, e)| e.reason());
            assert_eq!(last, Some("committing a start offset"));
        }

        /// A committed-offset lookup that fails for one partition holds the offer
        /// under `latest`, since leaving it to librdkafka would start the
        /// partition at its end. `earliest` leaves it to librdkafka, with one
        /// warning naming the consumer and every partition with that error.
        #[test]
        fn a_partition_whose_lookup_fails_holds_the_offer_under_latest() {
            let cluster = mock();
            let open_on = |policy: &str| {
                let mut cfg = config(&format!("element-{policy}"), 1);
                cfg.rdkafka
                    .insert("auto.offset.reset".to_string(), policy.to_string());
                open(&cluster, cfg).0
            };
            let until = || SystemClock.now() + crate::client::COMMITTED_LOOKUP_MAX;
            let mut latest = open_on("latest");
            assert!(matches!(
                latest.read_latest_starts(&[(0, tpl_of(&[99]))], until()),
                Ok(Err(_))
            ));
            let mut earliest = open_on("earliest");
            let lines = capture_logs(Level::WARN, || {
                let list = earliest
                    .start_positions(0, &tpl_of(&[98, 99]), until())
                    .list;
                for elem in list.elements() {
                    assert_eq!(elem.offset(), Offset::Stored);
                }
            });
            assert_eq!(lines.len(), 1, "{lines:#?}");
            for part in [
                "consumer=0",
                "committed offset lookup failed",
                "`orders` partitions 98, 99",
            ] {
                assert!(lines[0].contains(part), "{part}: {lines:#?}");
            }
        }

        /// A reassign waiting on its pace stays pending while the source keeps
        /// polling, and runs once the pace comes due.
        #[test]
        fn a_pending_reassign_waits_for_its_pace() {
            let (mut source, clock) = opened_unassigned(latest_config(), 1);
            source.after_drain = Some(AfterDrain::Reassign);
            source.start_retry_at = Some(source.clock.now() + START_RETRY_PACE);
            assert!(matches!(
                source.poll_events(Duration::ZERO),
                Ok(SourceEvent::Idle)
            ));
            assert_eq!(source.after_drain, Some(AfterDrain::Reassign));
            clock.advance(START_RETRY_PACE);
            let _ = source.poll_events(Duration::ZERO);
            assert_eq!(source.after_drain, None);
        }

        /// A rebalance error on a partition with only its start commit restarts
        /// from that commit. Regression for #1704.
        #[test]
        fn a_rebalance_error_on_a_never_committed_partition_loses_no_record() {
            let cluster = mock();
            let mut cfg = config("error-start", 1);
            cfg.rdkafka
                .insert("auto.offset.reset".to_string(), "latest".to_string());
            let (mut source, members) = open(&cluster, cfg);
            let lanes = live_lanes(&mut source);
            drop(lanes);
            push_intent_to(
                &source,
                0,
                Intent::Error(RDKafkaErrorCode::RebalanceInProgress),
            );
            wait_until(HANG, "the error's revocation", || {
                matches!(
                    source.poll_events(Duration::from_millis(50)),
                    Ok(SourceEvent::LanesRevoked { .. })
                )
            });
            let committed = spate_test_support::committed_offsets(&*members[0], "orders", 2, HANG)
                .unwrap_or_else(|e| panic!("{e}"));
            assert!(
                committed.iter().all(|o| matches!(o, Offset::Offset(0))),
                "the next start reads from the start commit: {committed:?}"
            );
        }

        /// A member of `group` that takes a partition from the source. Its
        /// join needs no poll.
        fn joiner(cluster: &MockKafka, group: &str) -> BaseConsumer {
            let c: BaseConsumer = raw_config()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", group)
                .build()
                .expect("joiner");
            c.subscribe(&["orders"]).expect("subscribe");
            c
        }

        /// Serve `consumer` until its queue reads empty, so a failed assert
        /// unwinds into a close with nothing queued.
        fn empty_queue(consumer: &BaseConsumer<SourceContext>) {
            wait_until(HANG, "an empty queue", || {
                let _ = consumer.poll(Duration::ZERO);
                crate::client::queued_events(consumer) == 0
            });
        }

        fn assert_no_intents(members: &[Member]) {
            for consumer in members {
                let intents = consumer.context().intents.lock().expect("intent lock");
                assert!(intents.is_empty(), "{intents:?}");
            }
        }

        /// Run `close`, and fail if it does not return.
        fn assert_closes(cluster: MockKafka, close: impl FnOnce() + Send + 'static) {
            crate::testutil::assert_returns(cluster, HANG, "a consumer's close", close);
        }

        /// Run `drop_source` under a capture on a thread of its own, so a drop
        /// that never returns fails under [`HANG`], and return `cluster` and
        /// the lines. The capture is scoped to the thread that runs the drop.
        fn lines_of_drop<C>(
            cluster: C,
            level: Level,
            drop_source: impl FnOnce() + Send + 'static,
        ) -> (C, Vec<String>) {
            let (lines, captured) = mpsc::channel();
            let cluster =
                crate::testutil::assert_returns(cluster, HANG, "dropping the source", move || {
                    let _ = lines.send(capture_logs(level, drop_source));
                });
            (cluster, captured.recv().expect("the captured lines"))
        }

        /// The drop serves each consumer's queued assignment with no `assign`
        /// and ahead of its `unassign`, whether or not a leave is pending. A
        /// static member has none. Two consumers check that the drop serves
        /// every consumer and names each one. Regression for #1683.
        #[test]
        fn dropping_with_a_queued_assignment_returns() {
            for (group, consumers, static_id) in [
                ("drop-queued-assign", 2, None),
                ("drop-queued-assign-static", 1, Some("worker-a")),
            ] {
                let cluster = mock();
                if consumers > 1 {
                    cluster.hold_first_rebalance();
                }
                let mut cfg = config(group, consumers);
                if let Some(id) = static_id {
                    cfg.rdkafka.insert("group.instance.id".into(), id.into());
                }
                let (source, members) = open(&cluster, cfg);
                for consumer in &members {
                    stop_at(consumer, ASSIGN_STOP);
                }
                let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || drop(source));
                members.iter().for_each(|c| empty_queue(c));

                for k in 0..consumers {
                    let named = format!("consumer={k}");
                    assert!(
                        lines.iter().any(|l| l.contains("delegating assign")
                            && (consumers == 1 || l.contains(&named))),
                        "{group}: consumer {k}'s assignment was not served: {lines:#?}"
                    );
                }
                assert!(
                    !lines.iter().any(|l| l.contains(UNASSIGNED)),
                    "{group}: the serve reached an unassign: {lines:#?}"
                );
                for consumer in &members {
                    assert_eq!(consumer.assignment().expect("assignment").count(), 0);
                }
                assert_no_intents(&members);
                assert_closes(cluster, move || drop(members));
            }
        }

        /// One pass reaches a rebalance behind the log lines ahead of it,
        /// which one poll does not.
        #[test]
        fn serving_a_consumer_reaches_a_rebalance_behind_its_log_lines() {
            let cluster = mock();
            let (source, members) = open(&cluster, config("drop-queued-serve", 1));
            stop_at(&members[0], ASSIGN_STOP);
            crate::client::serve_passes(&members[0], 1, || {});
            assert_front_is_assign(&members[0]);
            drop(source);
            empty_queue(&members[0]);
            assert_closes(cluster, move || drop(members));
        }

        /// A drop's serve reaches a rebalance behind a line that queued after
        /// the serve read the queue's length. The `assignment` round trip
        /// queues librdkafka's `received op GET_ASSIGNMENT` line, which sorts
        /// ahead of the rebalance and takes a poll of the first pass.
        #[test]
        fn serving_a_consumer_reaches_a_rebalance_behind_a_line_queued_during_the_serve() {
            let cluster = mock();
            let (source, members) = open(&cluster, config("drop-queued-line", 1));
            stop_at(&members[0], ASSIGN_STOP);
            let mut first = true;
            crate::client::serve_passes(&members[0], crate::client::DROP_SERVE_PASSES, || {
                if std::mem::take(&mut first) {
                    members[0].assignment().expect("assignment");
                }
            });
            assert_front_is_assign(&members[0]);
            drop(source);
            empty_queue(&members[0]);
            assert_closes(cluster, move || drop(members));
        }

        /// A serve whose queue never reads empty stops after its last pass.
        #[test]
        fn a_serve_stops_after_its_last_pass() {
            let cluster = mock();
            let (source, members) = open(&cluster, config("drop-queued-passes", 1));
            stop_at(&members[0], ASSIGN_STOP);
            let passes = crate::client::DROP_SERVE_PASSES;
            let mut reads = 0;
            crate::client::serve_passes(&members[0], passes, || {
                reads += 1;
                if reads <= passes + 2 {
                    members[0].assignment().expect("assignment");
                }
            });
            assert_eq!(reads, passes);
            drop(source);
            empty_queue(&members[0]);
            assert_closes(cluster, move || drop(members));
        }

        fn assert_front_is_assign(consumer: &Member) {
            let intents = consumer.context().intents.lock().expect("intent lock");
            assert!(
                matches!(intents.front(), Some(Intent::Assign(_))),
                "{intents:?}"
            );
        }

        /// The serve keeps going past an error event, which the error hook
        /// logs.
        #[test]
        fn dropping_with_an_error_event_queued_returns() {
            let mut cfg = test_config();
            cfg.rdkafka
                .insert("reconnect.backoff.ms".into(), "60000".into());
            cfg.rdkafka
                .insert("reconnect.backoff.max.ms".into(), "60000".into());
            let source = opened_consumers(cfg, &[&[]]);
            let consumer = Arc::clone(&source.members[0].consumer);
            // A refused connection queues a log line, then two error events.
            wait_until(HANG, "error events queued", || {
                crate::client::queued_events(&consumer) >= 3
            });
            let ((), lines) = lines_of_drop((), Level::WARN, move || drop(source));
            let errors = lines
                .iter()
                .filter(|l| l.contains("librdkafka") && l.contains("error="))
                .count();
            assert_eq!(errors, 2, "the serve stopped at an error event: {lines:#?}");
            assert!(
                returns_within(HANG, move || drop(consumer)),
                "a consumer's close did not return"
            );
        }

        /// The drop's serve completes a queued revocation, and close then
        /// returns.
        #[test]
        fn dropping_with_a_queued_revocation_returns() {
            let cluster = mock();
            let group = "drop-queued-revoke";
            let (mut source, members) = open(&cluster, config(group, 1));
            let lanes = live_lanes(&mut source);
            let joiner = joiner(&cluster, group);
            stop_at(&members[0], REBALANCE_STOP);
            let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || {
                drop(lanes);
                drop(source);
            });
            empty_queue(&members[0]);
            assert!(
                lines.iter().any(|l| l.contains(REVOKE_STOP)),
                "the revocation was not served: {lines:#?}"
            );
            assert_no_intents(&members);
            assert_closes(cluster, move || {
                drop(members);
                drop(joiner);
            });
        }

        /// The drop serves a queued revocation of a lost assignment ahead of
        /// the `unassign` that would otherwise answer it and leave its event
        /// stale. An assignment can queue behind a revocation only once the
        /// revocation is answered, so this also holds that order. Regression
        /// for #1683.
        #[test]
        fn dropping_with_a_queued_lost_revocation_returns() {
            let cluster = mock();
            let (mut source, members) = open(&cluster, config("drop-queued-lost", 1));
            let lanes = live_lanes(&mut source);
            cluster.request_errors(
                RDKafkaApiKey::Heartbeat,
                &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID],
            );
            stop_at(&members[0], LOST_STOP);
            let (cluster, lines) = lines_of_drop(cluster, Level::DEBUG, move || {
                drop(lanes);
                drop(source);
            });
            empty_queue(&members[0]);
            assert!(
                lines.iter().any(|l| l.contains(REVOKE_STOP)),
                "the revocation was not served: {lines:#?}"
            );
            // The revocation's callback calls `unassign` once. An `unassign`
            // ahead of the serve would answer the revocation and leave its event
            // stale, and the callback would then make a second call.
            let calls = lines.iter().filter(|l| l.contains(UNASSIGN_OP)).count();
            assert_eq!(calls, 1, "{lines:#?}");
            assert_closes(cluster, move || drop(members));
        }

        /// Pins that a lane outliving the source keeps its consumer open, and
        /// that the last lane's drop closes it with the revocation completed.
        #[test]
        fn dropping_the_source_before_its_lanes_with_a_queued_revocation_completes() {
            let cluster = mock();
            let group = "drop-queued-lanes";
            let (mut source, mut members) = open(&cluster, config(group, 1));
            let lanes = live_lanes(&mut source);
            let joiner = joiner(&cluster, group);
            let consumer = members.pop().expect("one consumer");
            stop_at(&consumer, REVOKE_STOP);
            drop(consumer);
            assert_closes(cluster, move || {
                drop(source);
                drop(lanes);
                drop(joiner);
            });
        }
    }

    /// A consumer of `group` on `brokers`, outside the source, that answers
    /// its own rebalances.
    fn raw_group_member(brokers: &str, group: &str) -> rdkafka::consumer::BaseConsumer {
        use crate::testutil::raw::{Raw as _, raw_config};
        raw_config()
            .set("bootstrap.servers", brokers)
            .set("group.id", group)
            .set("session.timeout.ms", "6000")
            .build()
            .expect("raw consumer")
    }

    /// A source of `consumers` consumers on `brokers` sharing four partitions,
    /// with an offset stored for every partition.
    fn settled_with_stored_offsets(brokers: &str, group: &str, consumers: usize) -> KafkaSource {
        let mut cfg = test_config();
        cfg.group_id = group.into();
        cfg.consumers = consumers;
        cfg.commit_interval = Duration::from_hours(1);
        cfg.rdkafka = std::collections::BTreeMap::from([
            ("session.timeout.ms".to_string(), "6000".to_string()),
            ("heartbeat.interval.ms".to_string(), "500".to_string()),
            ("auto.offset.reset".to_string(), "earliest".to_string()),
        ]);
        let mut source =
            KafkaSource::new(cfg, KafkaStoreConfig::new(brokers)).expect("the config validates");
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        spate_test::wait_until(HANG, "every partition held", || {
            if let Ok(SourceEvent::LanesRevoked { lanes, barrier }) =
                source.poll_events(Duration::from_millis(50))
            {
                for _ in &lanes {
                    barrier.arrive();
                }
            }
            let held: usize = source.members.iter().map(|m| m.assignment.len()).sum();
            held == 4 && source.members.iter().all(|m| !m.assignment.is_empty())
        });
        let watermarks: Vec<(PartitionId, i64)> = (0..4).map(|p| (PartitionId(p), 1)).collect();
        source.commit(&watermarks).expect("store");
        source
    }

    /// A consumer whose flush fails does not hold back its peer's commit, in
    /// either order, and the call still reports the failure.
    #[test]
    fn a_lost_member_does_not_hold_back_its_peers_commit() {
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.hold_first_rebalance();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "lost-first", 2);

        cluster.request_errors(
            RDKafkaApiKey::Heartbeat,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
        );
        spate_test::wait_until(HANG, "a member marked lost", || {
            source.members.iter().any(|m| m.consumer.assignment_lost())
        });
        let lost = source
            .members
            .iter()
            .position(|m| m.consumer.assignment_lost())
            .expect("lost");
        // The lost member flushes first, so an early return skips its peer.
        source.members.swap(0, lost);
        let owned: Vec<i32> = source.members[1].assignment.values().copied().collect();

        match source.flush_commits() {
            Err(e) => {
                assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                assert!(
                    spate_core::error::chain(&e).contains("AssignmentLost"),
                    "{e}"
                );
            }
            other => panic!("expected the lost member's failure, got {other:?}"),
        }
        let reader = spate_test_support::consumer(&brokers, &[("group.id", "lost-first")])
            .unwrap_or_else(|e| panic!("{e}"));
        let read_back = spate_test_support::committed_offsets(&reader, "orders", 4, HANG)
            .unwrap_or_else(|e| panic!("{e}"));
        for p in owned {
            assert_eq!(
                read_back[usize::try_from(p).expect("partition")],
                Offset::Offset(1),
                "peer's partition {p}: {read_back:?}"
            );
        }
    }

    /// Two consumers failing for different reasons: the call reports the
    /// first consumer's.
    #[test]
    fn a_flush_reports_the_first_failure() {
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.hold_first_rebalance();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "first-failure", 2);

        cluster.request_errors(
            RDKafkaApiKey::Heartbeat,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
        );
        spate_test::wait_until(HANG, "a member marked lost", || {
            source.members.iter().any(|m| m.consumer.assignment_lost())
        });
        let lost = source
            .members
            .iter()
            .position(|m| m.consumer.assignment_lost())
            .expect("lost");
        source.members.swap(0, lost);
        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
        );
        match source.flush_commits() {
            Err(e) => {
                assert!(
                    spate_core::error::chain(&e).contains("AssignmentLost"),
                    "{e}"
                );
            }
            other => panic!("expected the lost member's failure, got {other:?}"),
        }
    }

    /// With one consumer the failed commit logs no line of its own, since the
    /// controller's line on the returned error says the same.
    #[test]
    fn a_failed_commit_on_one_consumer_logs_no_line_of_its_own() {
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "refused-one", 1);

        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION],
        );
        let mut flushed = None;
        let warned = spate_test::capture_logs(tracing::Level::WARN, || {
            flushed = Some(source.flush_commits());
        });
        let err = flushed
            .expect("flush ran")
            .expect_err("the broker refuses the commit");
        assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
        assert!(
            spate_core::error::chain(&err).contains("sync commit: "),
            "{err}"
        );
        assert!(
            !warned.iter().any(|l| l.contains("sync commit failed")),
            "{warned:#?}"
        );
    }

    /// A flush whose commit the coordinator never answers fails once its bound
    /// ends, so the offsets it carried replay, and the source still drops.
    #[test]
    fn a_flush_to_a_silent_coordinator_fails_and_the_source_drops() {
        use crate::testutil::mock::MockKafka;
        use std::sync::mpsc;
        let cluster = MockKafka::new();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "silent-flush", 1);
        cluster
            .broker_round_trip_time(1, Duration::from_hours(1))
            .expect("hold every reply");
        let (tx, rx) = mpsc::channel();
        crate::testutil::assert_returns(cluster, HANG, "a flush and drop", move || {
            let flushed = source.flush_commits();
            let warned = spate_test::capture_logs(tracing::Level::WARN, || drop(source));
            tx.send((flushed, warned)).expect("send");
        });
        let (flushed, warned) = rx.recv().expect("flushed");
        assert!(
            warned
                .iter()
                .any(|l| l.contains("they close in the background")),
            "{warned:#?}"
        );
        let err = flushed.expect_err("an unanswered commit is a failed one");
        assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
        assert!(
            spate_core::error::chain(&err).contains("sync commit: "),
            "{err}"
        );
        assert!(
            spate_core::error::chain(&err).contains("OperationTimedOut"),
            "{err}"
        );
    }

    /// A source whose offsets are all committed drops while its coordinator is
    /// silent: close waits on the coordinator, and the drop does not wait it out.
    #[test]
    fn a_source_with_nothing_to_commit_drops_while_its_coordinator_is_silent() {
        use crate::testutil::mock::MockKafka;
        let cluster = MockKafka::new();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "silent-close", 1);
        source.flush_commits().expect("the stored offsets commit");
        cluster
            .broker_round_trip_time(1, Duration::from_hours(1))
            .expect("hold every reply");
        crate::testutil::assert_returns(cluster, HANG, "a drop", move || drop(source));
    }

    /// Each consumer whose commit the broker refuses logs its own line. Two
    /// consumers own partitions, so each line has to name its own.
    #[test]
    fn a_failed_commit_names_each_consumer() {
        use crate::testutil::mock::MockKafka;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.hold_first_rebalance();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let mut source = settled_with_stored_offsets(&brokers, "refused-commits", 2);

        cluster.request_errors(
            RDKafkaApiKey::OffsetCommit,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_ILLEGAL_GENERATION; 2],
        );
        let mut flushed = None;
        let warned = spate_test::capture_logs(tracing::Level::WARN, || {
            flushed = Some(source.flush_commits());
        });
        let err = flushed
            .expect("flush ran")
            .expect_err("the broker refuses the commit");
        assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
        assert!(
            spate_core::error::chain(&err).contains("sync commit: "),
            "{err}"
        );
        for k in 0..2 {
            let field = format!("consumer={k}");
            assert!(
                warned.iter().any(|l| l.contains("sync commit failed")
                    && l.contains(&field)
                    && l.contains("error=")),
                "{field}: {warned:#?}"
            );
        }
    }

    /// A source polled until a consumer holds an offer, that consumer's index,
    /// and a raw consumer of the same group polled until the group has handed it
    /// every partition, so the group has left the held member.
    ///
    /// The raw consumer joins only once every consumer of the source holds an
    /// offer. librdkafka rejoins no consumer waiting for `assign`, so none of
    /// them joins a generation with the raw consumer and keeps partitions from
    /// it.
    fn held_while_the_group_moves_on(
        brokers: &str,
        group: &str,
    ) -> (KafkaSource, usize, rdkafka::consumer::BaseConsumer) {
        let mut cfg = test_config();
        cfg.group_id = group.into();
        cfg.consumers = 2;
        cfg.rdkafka = std::collections::BTreeMap::from([(
            "session.timeout.ms".to_string(),
            "6000".to_string(),
        )]);
        let mut source =
            KafkaSource::new(cfg, KafkaStoreConfig::new(brokers)).expect("the config validates");
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        let mut held = None;
        spate_test::wait_until(HANG, "an assignment held", || {
            let _ = source.poll_events(Duration::from_millis(50));
            held = source
                .members
                .iter()
                .position(|m| matches!(m.phase, Phase::Held(_)));
            held.is_some()
        });
        // Polling a consumer itself runs the callback, which queues the offer
        // without the accept that another `poll_events` could make.
        spate_test::wait_until(HANG, "every consumer holds an offer", || {
            source.members.iter().all(|m| {
                if matches!(m.phase, Phase::Held(_)) {
                    return true;
                }
                let _ = m.consumer.poll(Duration::from_millis(50));
                m.consumer
                    .context()
                    .intents
                    .lock()
                    .expect("intent lock")
                    .iter()
                    .any(|i| matches!(i, Intent::Assign(_)))
            })
        });
        let raw = raw_group_member(brokers, group);
        raw.subscribe(&["orders"]).expect("subscribe");
        spate_test::wait_until(HANG, "the raw consumer holds all", || {
            let _ = raw.poll(Duration::from_millis(100));
            raw.assignment().is_ok_and(|a| a.count() == 4)
        });
        (source, held.expect("held"), raw)
    }

    /// Dropping a source whose held consumer the group has removed returns. The
    /// other consumer joins after the first has formed the group alone.
    #[test]
    fn dropping_with_a_stale_held_offer_returns() {
        use crate::testutil::mock::MockKafka;
        let cluster = MockKafka::new();
        cluster.hold_back_the_second_join();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let (source, _, raw) =
            held_while_the_group_moves_on(&cluster.bootstrap_servers(), "drop-stale");
        crate::testutil::assert_returns(
            (cluster, raw),
            HANG,
            "dropping the source with a stale offer held",
            move || drop(source),
        );
    }

    /// A held consumer the group has removed reads a generation older than
    /// the group's, or none, and its client does not report the assignment
    /// lost. The consumers start under the hold on the group's first
    /// rebalance.
    ///
    /// The member reads none when a heartbeat reaches the group after a newer
    /// election and before the session timeout removes it.
    #[test]
    fn a_member_the_group_left_reads_an_older_generation() {
        use crate::testutil::mock::MockKafka;
        let cluster = MockKafka::new();
        cluster.hold_first_rebalance();
        cluster.create_topic("orders", 4, 1).expect("create topic");
        let (source, held, raw) =
            held_while_the_group_moves_on(&cluster.bootstrap_servers(), "stale-generation");

        let member = &source.members[held];
        let generation = member.group_generation();
        let group = crate::client::group_generation(&raw);
        assert!(
            generation < group,
            "held member {generation}, group {group}"
        );
        assert!(!member.consumer.assignment_lost());
    }

    /// Queue a rebalance intent for `poll_events` on consumer 0, as the
    /// callback does.
    fn push_intent(source: &KafkaSource, intent: Intent) {
        push_intent_to(source, 0, intent);
    }

    /// Queue a rebalance intent on consumer `k`.
    fn push_intent_to(source: &KafkaSource, k: usize, intent: Intent) {
        source.members[k]
            .consumer
            .context()
            .intents
            .lock()
            .expect("intent lock")
            .push_back(intent);
    }

    fn push_error(source: &KafkaSource, code: RDKafkaErrorCode) {
        push_intent(source, Intent::Error(code));
    }

    mod rebalance_error {
        use super::*;

        /// A rebalance error with live lanes surfaces their revocation
        /// first, so the runtime drains them, and reports the classified
        /// error on the next call. Ownership bookkeeping is cleared: the
        /// callback already released the partitions, so nothing may remain
        /// committable.
        #[test]
        fn live_lanes_are_revoked_then_the_error_reports() {
            let mut source = opened_source(&[(0, 0), (1, 1)]);
            push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { mut lanes, barrier }) => {
                    lanes.sort();
                    assert_eq!(lanes, vec![LaneId(0), LaneId(1)]);
                    assert_eq!(barrier.remaining(), 2);
                    barrier.arrive();
                    barrier.arrive();
                }
                other => panic!("expected LanesRevoked, got {other:?}"),
            }
            assert!(source.members[0].assignment.is_empty(), "ownership cleared");
            assert!(source.committable_partitions(0).is_empty());

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Retryable, "transient code: {e}");
                    assert!(e.reason().contains("rebalance error"), "{e}");
                }
                other => panic!("expected the classified error, got {other:?}"),
            }
        }

        /// With nothing assigned the classified error reports immediately,
        /// and a permanent code (an authorization failure) is fatal rather
        /// than retried forever behind a green probe.
        #[test]
        fn an_authorization_error_is_fatal() {
            let mut source = opened_source(&[]);
            push_error(&source, RDKafkaErrorCode::GroupAuthorizationFailed);

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("rebalance error"), "{e}");
                }
                other => panic!("expected a fatal error, got {other:?}"),
            }
        }
    }

    mod fatal_consumer_error {
        use super::*;
        use rdkafka::bindings::rd_kafka_resp_err_t as RespErr;
        use spate_test::HANG;
        use std::ffi::CStr;

        /// A static member librdkafka fences fails the source, and the error
        /// carries librdkafka's text and the member's `group.instance.id`,
        /// set in the source's map or the store's. Regression for #727.
        #[test]
        fn a_fenced_static_member_is_fatal() {
            for in_store in [false, true] {
                let mut cfg = test_config();
                let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
                if in_store {
                    store
                        .rdkafka
                        .insert("group.instance.id".into(), "worker-a".into());
                } else {
                    cfg.rdkafka
                        .insert("group.instance.id".into(), "worker-a".into());
                }
                assert_fenced(opened_consumers_over(cfg, store, &[&[]]));
            }
        }

        /// Fence `source`'s only consumer, and assert the fatal error names
        /// the member as `worker-a`.
        fn assert_fenced(mut source: KafkaSource) {
            raise_fatal(
                &source,
                0,
                RespErr::RD_KAFKA_RESP_ERR_FENCED_INSTANCE_ID,
                c"fenced by test",
            );

            let mut seen = None;
            spate_test::wait_until(HANG, "the fatal error", || {
                match source.poll_events(Duration::from_millis(50)) {
                    Err(e) if spate_core::error::chain(&e).contains("Static consumer fenced") => {
                        seen = Some((e.class(), spate_core::error::chain(&e)));
                        true
                    }
                    _ => false,
                }
            });
            let (class, reason) = seen.expect("wait_until returned");
            assert_eq!(class, ErrorClass::Fatal, "{reason}");
            assert!(
                reason.contains("test_fatal_error: fenced by test"),
                "{reason}"
            );
            assert!(
                reason.contains(r#"group.instance.id "worker-a""#),
                "{reason}"
            );
        }

        /// Raise `code` as consumer `k`'s fatal error, with `reason` as its
        /// text.
        fn raise_fatal(source: &KafkaSource, k: usize, code: RespErr, reason: &CStr) {
            crate::testutil::raise_fatal(source.members[k].consumer.client(), code, reason);
        }

        /// Call `poll_events` until `done` holds for the lines logged at
        /// WARN and above so far, and return them.
        ///
        /// Which events one call meets depends on librdkafka's queue order,
        /// so a test asserts on what every call together logged.
        fn lines_until(
            source: &mut KafkaSource,
            what: &str,
            done: impl Fn(&[String]) -> bool,
        ) -> Vec<String> {
            let mut lines = Vec::new();
            spate_test::wait_until(HANG, what, || {
                lines.extend(spate_test::capture_logs(tracing::Level::WARN, || {
                    let _ = source.poll_events(Duration::from_millis(50));
                }));
                done(&lines)
            });
            lines
        }

        /// Whether a line names consumer `k` and contains `text`.
        fn names(line: &str, k: usize, text: &str) -> bool {
            line.contains(&format!("consumer={k}")) && line.contains(text)
        }

        /// A fatal error one consumer returns is reported even when an
        /// earlier consumer in the same poll returned a retryable one.
        #[test]
        fn a_fatal_error_behind_a_retryable_one_is_reported() {
            let mut cfg = test_config();
            cfg.rdkafka
                .insert("reconnect.backoff.ms".into(), "60000".into());
            cfg.rdkafka
                .insert("reconnect.backoff.max.ms".into(), "60000".into());
            // Leaked: closing a consumer after a fatal error waits on a
            // broker this test never brings up.
            let mut source = std::mem::ManuallyDrop::new(opened_consumers(cfg, &[&[], &[]]));

            // Serve consumer 1's refused connection and AllBrokersDown first,
            // so the fatal error is the next event on its queue.
            let c1 = Arc::clone(&source.members[1].consumer);
            let mut c1_errors = Vec::new();
            spate_test::wait_until(HANG, "consumer 1's errors", || {
                if let Some(Err(e)) = c1.poll(Duration::from_millis(50)) {
                    c1_errors.push(e.to_string());
                }
                c1_errors.iter().any(|e| e.contains("AllBrokersDown"))
            });
            // Leave exactly consumer 0's two retryable errors queued, so it
            // returns one in the call that also polls consumer 1.
            spate_test::wait_until(HANG, "consumer 0's errors", || {
                crate::client::queued_events(&source.members[0].consumer) >= 2
            });
            let c0 = Arc::clone(&source.members[0].consumer);
            while crate::client::queued_events(&source.members[0].consumer) > 2 {
                assert!(
                    c0.poll(Duration::ZERO).is_none(),
                    "only non-error events precede"
                );
            }
            raise_fatal(
                &source,
                1,
                RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
                c"raised by test",
            );

            source.poll_start = 0;
            let mut returned = Vec::new();
            let mut fatal = None;
            for _ in 0..20 {
                match source.poll_events(Duration::from_millis(50)) {
                    Err(e) if e.class() == ErrorClass::Fatal => {
                        fatal = Some(e.reason().to_owned());
                        break;
                    }
                    Err(e) => returned.push(e.to_string()),
                    Ok(_) => {}
                }
            }
            assert!(
                fatal.is_some(),
                "consumer 1's fatal error was never reported; poll_events returned: {returned:#?}"
            );
        }

        /// Above one consumer, each poll error's line names the consumer that
        /// returned it, `AllBrokersDown` included, whichever error a call
        /// reports. Regression for #1663.
        #[test]
        fn each_consumer_poll_error_names_its_consumer() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            let lines = lines_until(&mut source, "both consumers' errors", |lines| {
                (0..2).all(|k| {
                    ["BrokerTransportFailure", "AllBrokersDown"]
                        .iter()
                        .all(|text| lines.iter().any(|l| names(l, k, text)))
                })
            });
            let errors: Vec<&String> = lines.iter().filter(|l| l.contains("error=")).collect();
            assert!(
                errors
                    .iter()
                    .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
                "{errors:#?}"
            );
        }

        /// A fatal error on each consumer is logged under its own index.
        #[test]
        fn each_consumer_fatal_error_names_its_consumer() {
            // Leaked, as in `a_fatal_error_behind_a_retryable_one_is_reported`.
            let mut source =
                std::mem::ManuallyDrop::new(opened_consumers(test_config(), &[&[], &[]]));
            raise_fatal(
                &source,
                0,
                RespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED,
                c"raised on 0",
            );
            raise_fatal(
                &source,
                1,
                RespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
                c"raised on 1",
            );

            let texts = ["raised on 0", "raised on 1"];
            let lines = lines_until(&mut source, "both fatal errors", |lines| {
                texts
                    .iter()
                    .enumerate()
                    .all(|(k, text)| lines.iter().any(|l| names(l, k, text)))
            });
            for (k, text) in texts.iter().enumerate() {
                for line in lines.iter().filter(|l| l.contains(text)) {
                    assert!(names(line, k, text), "{line}");
                }
            }
        }

        /// One consumer's librdkafka lines carry no `consumer` field.
        #[test]
        fn one_consumer_error_lines_are_unchanged() {
            let mut source = opened_consumers(test_config(), &[&[]]);
            let lines = lines_until(&mut source, "a poll error", |lines| {
                lines.iter().any(|l| l.contains("BrokerTransportFailure"))
            });
            let librdkafka: Vec<&String> =
                lines.iter().filter(|l| l.contains("librdkafka")).collect();
            assert!(
                librdkafka.iter().all(|l| !l.contains("consumer=")),
                "{librdkafka:#?}"
            );
        }

        /// Above one consumer, every librdkafka line a consumer forwards
        /// through `poll_events` names that consumer. Regression for #1658.
        #[test]
        fn forwarded_lines_name_their_consumer() {
            let mut source = opened_consumers(test_config(), &[&[], &[]]);
            let lines = lines_until(&mut source, "a forwarded line per consumer", |lines| {
                (0..2).all(|k| lines.iter().any(|l| names(l, k, "fac=")))
            });
            let forwarded: Vec<&String> = lines.iter().filter(|l| l.contains("fac=")).collect();
            assert!(
                forwarded
                    .iter()
                    .all(|l| l.contains("consumer=0") || l.contains("consumer=1")),
                "{forwarded:#?}"
            );
        }
    }
    #[cfg(feature = "tls")]
    mod tls_rejection {
        use super::*;
        use spate_test::HANG;

        /// The first consumer error, other than `AllBrokersDown`, from a
        /// source whose only broker answers the TLS handshake with `alert`.
        fn first_handshake_error(alert: u8) -> (ErrorClass, String) {
            let mut cfg = test_config();
            let mut store =
                KafkaStoreConfig::new(spate_test::tls_alert_server(b"", alert).to_string());
            store
                .rdkafka
                .insert("security.protocol".into(), "ssl".into());
            // Out of real time's reach: the startup deadline's error carries
            // the last consumer error, so only the handshake error may end it.
            cfg.startup_timeout = Duration::from_hours(1);
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");
            let mut seen = None;
            spate_test::wait_until(HANG, "a handshake error", || {
                match source.poll_events(Duration::from_millis(50)) {
                    Err(e) if !e.reason().contains("AllBrokersDown") => {
                        seen = Some((e.class(), e.reason().to_owned()));
                        true
                    }
                    _ => false,
                }
            });
            seen.expect("wait_until returned")
        }

        /// A listed alert from the broker fails the source, and the error
        /// carries librdkafka's text; `decode_error` (50) and
        /// `internal_error` (80) stay `Retryable`.
        #[test]
        fn a_rejecting_tls_alert_is_fatal() {
            for (alert, expected) in [
                (40, ErrorClass::Fatal),
                (48, ErrorClass::Fatal),
                (70, ErrorClass::Fatal),
                (116, ErrorClass::Fatal),
                (50, ErrorClass::Retryable),
                (80, ErrorClass::Retryable),
            ] {
                let (class, reason) = first_handshake_error(alert);
                assert!(
                    reason.contains(&format!("SSL alert number {alert} ")),
                    "alert {alert}: {reason}"
                );
                assert_eq!(class, expected, "alert {alert}: {reason}");
            }
        }
    }

    /// A source loaded from YAML over a `sasl_plaintext` store logs one
    /// warning naming the store's `sasl.password` key across loading and
    /// `open`.
    #[cfg(feature = "tls")]
    #[test]
    fn a_yaml_sasl_plaintext_source_logs_one_cleartext_warning() {
        let yaml = format!(
            "pipeline: {{ name: demo }}\n\
             stores:\n  cluster:\n    kafka:\n      brokers: \"{}\"\n      rdkafka:\n        \
             security.protocol: sasl_plaintext\n        sasl.mechanism: PLAIN\n        \
             sasl.username: u\n        sasl.password: hunter2\n\
             source:\n  store: cluster\n  kafka: {{ topic: orders, group_id: g }}\n\
             sink: {{ memory: {{}} }}\n",
            crate::testutil::refused_broker()
        );
        let cp = Checkpointer::new();
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let cfg = spate_core::config::PipelineConfig::from_str(&yaml).expect("loads");
            let mut source = KafkaSource::from_component_config(&cfg.source).expect("loads");
            source.open(SourceCtx::new(cp.handle())).expect("open");
        });
        crate::testutil::assert_one_cleartext_warning(&lines, "stores.cluster.kafka");
    }

    /// A source built in code over a `sasl_plaintext` store logs the same
    /// warning from `open`, at the store's position.
    #[cfg(feature = "tls")]
    #[test]
    fn a_sasl_plaintext_source_built_in_code_logs_one_cleartext_warning() {
        let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
        for (key, value) in [
            ("security.protocol", "sasl_plaintext"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.username", "u"),
            ("sasl.password", "hunter2"),
        ] {
            store.rdkafka.insert(key.into(), value.into());
        }
        let cp = Checkpointer::new();
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let mut source = KafkaSource::new(test_config(), store).expect("the config validates");
            source.open(SourceCtx::new(cp.handle())).expect("open");
        });
        crate::testutil::assert_one_cleartext_warning(&lines, "kafka");
    }

    /// The source polls through SASL handshakes its broker drops, each a
    /// retryable error, and the startup deadline then names the handshake as
    /// the last consumer error. Regression for #1269.
    #[cfg(feature = "tls")]
    #[test]
    fn a_dropped_sasl_handshake_is_retried_until_the_startup_bound() {
        use spate_test::HANG;
        let mut cfg = test_config();
        let mut store =
            KafkaStoreConfig::new(crate::testutil::drops_during_sasl_handshake().to_string());
        for (key, value) in [
            ("security.protocol", "sasl_plaintext"),
            ("sasl.mechanism", "PLAIN"),
            ("sasl.username", "u"),
            ("sasl.password", "p"),
        ] {
            store.rdkafka.insert(key.into(), value.into());
        }
        cfg.startup_timeout = Duration::from_secs(30);
        let mut source = KafkaSource::new(cfg, store).expect("the config validates");
        let clock = freeze(&mut source);
        let cp = Checkpointer::new();
        source.open(SourceCtx::new(cp.handle())).expect("open");
        let mut dropped = 0;
        spate_test::wait_until(HANG, "three dropped handshakes", || {
            if let Err(e) = source.poll_events(Duration::from_millis(50)) {
                assert_eq!(e.class(), ErrorClass::Retryable, "{e}");
                if e.reason().contains("mechanism handshake failed: Local: ") {
                    dropped += 1;
                }
            }
            dropped >= 3
        });
        clock.advance(Duration::from_secs(31));
        let mut deadline = None;
        spate_test::wait_until(HANG, "the startup deadline", || {
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) if e.class() == ErrorClass::Fatal => deadline = Some(e),
                _ => {}
            }
            deadline.is_some()
        });
        let deadline = deadline.expect("set by the wait");
        assert!(
            deadline
                .reason()
                .starts_with("no partition assignment within"),
            "{deadline}"
        );
        assert!(
            spate_core::error::chain(&deadline).contains("mechanism handshake failed: Local: "),
            "{deadline}"
        );
    }

    mod assignment_deadline {
        use super::*;
        use spate_test::HANG;

        /// Past the deadline the member reports a fatal error, naming the
        /// group, the last rebalance event, how long it has held nothing and
        /// the last consumer error.
        #[test]
        fn an_expired_deadline_is_fatal_and_names_the_group() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::from_secs(300);

            let error = assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                Duration::from_secs(301),
                Some("a rebalance error"),
                Some((
                    Duration::from_secs(12),
                    &SourceError::retryable("consumer poll: SSL"),
                )),
            )
            .expect("the deadline has passed");

            assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
            assert!(
                error.reason().contains("no partition assignment for 301s"),
                "{error}"
            );
            assert!(
                error.reason().contains("after a rebalance error"),
                "names the last rebalance event: {error}"
            );
            assert!(
                error.reason().contains(r#"group "test""#),
                "names the group: {error}"
            );
            assert!(
                error.reason().ends_with("; last consumer error 12s ago"),
                "names the last consumer error's age: {error}"
            );
            assert_eq!(
                std::error::Error::source(&error)
                    .and_then(|e| e.downcast_ref::<SourceError>())
                    .map(SourceError::reason),
                Some("consumer poll: SSL"),
                "carries the last consumer error"
            );
        }

        /// A member inside the deadline keeps running, and the deadline
        /// itself is exclusive: waiting exactly `assignment_timeout` is
        /// still inside it.
        #[test]
        fn a_member_inside_the_deadline_keeps_running() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::from_secs(300);

            assert!(
                assignment_deadline_error(
                    &cfg,
                    &test_store().brokers,
                    Duration::from_secs(299),
                    Some("a revocation"),
                    None
                )
                .is_none()
            );
            assert!(
                assignment_deadline_error(
                    &cfg,
                    &test_store().brokers,
                    Duration::from_secs(300),
                    Some("a revocation"),
                    None
                )
                .is_none(),
                "the deadline is exclusive"
            );
        }

        /// A zero timeout disables the deadline in either window, however
        /// long the member has held nothing.
        #[test]
        fn a_zero_timeout_disables_the_deadline() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::ZERO;
            cfg.startup_timeout = Duration::ZERO;
            let a_day = Duration::from_secs(86_400);

            assert!(
                assignment_deadline_error(
                    &cfg,
                    &test_store().brokers,
                    a_day,
                    Some("a revocation"),
                    None
                )
                .is_none()
            );
            assert!(
                assignment_deadline_error(&cfg, &test_store().brokers, a_day, None, None).is_none(),
                "a member still waiting for its first assignment"
            );
        }

        /// Before the first assignment `startup_timeout` is the deadline,
        /// and the much longer `assignment_timeout` does not govern that
        /// window. Its error names the topic, the brokers and the last
        /// consumer error with its age.
        #[test]
        fn the_startup_window_has_its_own_deadline_and_message() {
            let mut cfg = test_config();
            cfg.startup_timeout = Duration::from_secs(30);
            cfg.assignment_timeout = Duration::from_secs(300);

            assert!(
                assignment_deadline_error(
                    &cfg,
                    &test_store().brokers,
                    Duration::from_secs(30),
                    None,
                    None
                )
                .is_none(),
                "the deadline is exclusive"
            );
            let error = assignment_deadline_error(
                &cfg,
                &test_store().brokers,
                Duration::from_secs(31),
                None,
                Some((
                    Duration::from_secs(2),
                    &SourceError::retryable("consumer poll: SSL"),
                )),
            )
            .expect("the startup deadline has passed");

            assert_eq!(error.class(), ErrorClass::Fatal, "{error}");
            assert!(
                error
                    .reason()
                    .contains("no partition assignment within 31s"),
                "{error}"
            );
            assert!(
                error.reason().contains(r#"topic "orders""#),
                "names the topic: {error}"
            );
            assert!(
                error.reason().contains(r#"brokers "localhost:9092""#),
                "names the brokers: {error}"
            );
            assert_eq!(
                spate_core::error::chain(&error),
                format!(
                    "source error (Fatal): {}; last consumer error 2s ago: source error \
                     (Retryable): consumer poll: SSL",
                    error.reason().split("; last").next().unwrap()
                ),
                "names the last consumer error: {error}"
            );
        }

        /// `open` opens the startup window, and a loss before the first
        /// assignment leaves it alone: the member is still starting up, so
        /// `startup_timeout` keeps governing and the wait keeps running from
        /// `open` rather than from the event.
        #[test]
        fn a_loss_before_the_first_assignment_stays_in_the_startup_window() {
            let mut source =
                KafkaSource::new(test_config(), test_store()).expect("the config validates");
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");

            let opened_at = source
                .assignment_wait
                .as_ref()
                .expect("open arms the startup wait")
                .since;

            source.note_assignment_loss("a revocation".to_owned());

            let wait = source.assignment_wait.as_ref().expect("still waiting");
            assert!(wait.cause.is_none(), "the startup window still governs");
            assert_eq!(wait.since, opened_at, "the wait still runs from open");
        }

        /// `poll_events` reports the deadline error ahead of the consumer
        /// poll, so the transport errors of brokers it cannot reach do not
        /// hide it.
        #[test]
        fn poll_events_reports_an_expired_deadline() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::from_millis(1);
            let mut source = opened_source_with(cfg, &[]);
            let clock = freeze(&mut source);
            source.note_assignment_loss("a revocation".to_owned());
            clock.advance(Duration::from_millis(2));

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("no partition assignment for"), "{e}");
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// The WARN lines saying `assignment_timeout` governs a taken join.
        fn extensions(lines: &[String]) -> Vec<&String> {
            lines
                .iter()
                .filter(|l| l.contains("the group has taken this source's join"))
                .collect()
        }

        /// A source of `consumers` waiting on joins the group has taken, under a
        /// 30 s `startup_timeout` and a 300 s `assignment_timeout`.
        fn joining(consumers: usize) -> (KafkaSource, Arc<TestClock>) {
            let mut cfg = test_config();
            cfg.startup_timeout = Duration::from_secs(30);
            cfg.assignment_timeout = Duration::from_secs(300);
            let (mut source, clock) = opened_unassigned(cfg, consumers);
            for member in &mut source.members {
                member.member_id = Some(true);
            }
            (source, clock)
        }

        /// Poll once and assert the fatal error of the `startup_timeout` window.
        fn assert_startup_error(source: &mut KafkaSource) {
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(
                        e.reason().starts_with("no partition assignment within"),
                        "{e}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// A source whose joins the group has taken outlives `startup_timeout`,
        /// says so once, and fails at `assignment_timeout` counted from `open`.
        /// Regression for #3053.
        #[test]
        fn a_taken_join_waits_until_assignment_timeout() {
            let (mut source, clock) = joining(2);
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                clock.advance(Duration::from_secs(30) + Duration::from_nanos(1));
                poll_quiet(&mut source);
                clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
                poll_quiet(&mut source);
            });
            let extensions = extensions(&lines);
            assert_eq!(extensions.len(), 1, "{lines:?}");
            assert!(extensions[0].contains("test"), "{lines:?}");
            assert!(extensions[0].contains("orders"), "{lines:?}");

            clock.advance(Duration::from_nanos(1));
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(
                        e.reason().starts_with(
                            "no partition assignment for 300.000000001s after joining the group \
                             (group \"test\", topic \"orders\")"
                        ),
                        "{e}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// The startup window governs a taken join up to and including
        /// `startup_timeout`.
        #[test]
        fn a_taken_join_is_not_extended_before_startup_timeout() {
            let (mut source, clock) = joining(1);
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                clock.advance(Duration::from_secs(30));
                poll_quiet(&mut source);
            });
            assert!(extensions(&lines).is_empty(), "{lines:?}");
            let wait = source.assignment_wait.as_ref().expect("still waiting");
            assert_eq!(wait.cause, None);
        }

        /// An offer that is already queued when `startup_timeout` passes is
        /// accepted.
        #[test]
        fn an_offer_queued_at_startup_timeout_is_accepted() {
            let (mut source, clock) = joining(1);
            push_intent(&source, Intent::Assign(tpl_of(&[0])));
            clock.advance(Duration::from_secs(31));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => {
                    assert_eq!(lanes.len(), 1);
                }
                other => panic!("expected the offer's lane, got {other:?}"),
            }
            assert_eq!(source.committable_partitions(0), [0]);
            assert!(source.assignment_wait.is_none());
        }

        /// A source with the `group.instance.id` `instance` and no member id,
        /// waiting on its join under a 30 s `startup_timeout` and a 300 s
        /// `assignment_timeout`. The group coordinator gives `answer`.
        fn joining_static(
            instance: &str,
            answer: Option<JoinAnswer>,
        ) -> (KafkaSource, Arc<TestClock>) {
            let mut cfg = test_config();
            cfg.startup_timeout = Duration::from_secs(30);
            cfg.assignment_timeout = Duration::from_secs(300);
            cfg.rdkafka
                .insert("group.instance.id".to_owned(), instance.to_owned());
            let (mut source, clock) = opened_unassigned(cfg, 1);
            source.members[0].member_id = Some(false);
            source.members[0].join_answer = Some(answer);
            (source, clock)
        }

        /// How many requests the source sent about its join.
        fn queries(source: &KafkaSource) -> usize {
            source.members[0].join_queries.len()
        }

        /// A static member outlives `startup_timeout` once the group says it
        /// holds the join, and then fails at `assignment_timeout`. Regression for
        /// #3060.
        #[test]
        fn a_held_static_join_waits_until_assignment_timeout() {
            let (mut source, clock) = joining_static("a", Some(JoinAnswer::Held));
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                clock.advance(Duration::from_secs(25));
                poll_quiet(&mut source);
                poll_quiet(&mut source);
                clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
                poll_quiet(&mut source);
                clock.advance(Duration::from_secs(270) - Duration::from_nanos(1));
                poll_quiet(&mut source);
            });
            assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
            assert_eq!(queries(&source), 1, "nothing is asked after `Held`");

            clock.advance(Duration::from_nanos(1));
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains("after joining the group"), "{e}");
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// A static member fails at `startup_timeout` under any other answer, or
        /// none.
        #[test]
        fn a_static_join_the_group_does_not_hold_fails_at_startup_timeout() {
            for answer in [
                None,
                Some(JoinAnswer::NotHeld),
                Some(JoinAnswer::Failed(RDKafkaErrorCode::OperationTimedOut)),
            ] {
                let (mut source, clock) = joining_static("a", answer);
                clock.advance(Duration::from_secs(25));
                poll_quiet(&mut source);
                poll_quiet(&mut source);
                assert_eq!(queries(&source), 1, "{answer:?}");
                clock.advance(Duration::from_secs(5) + Duration::from_nanos(1));
                assert_startup_error(&mut source);
            }
        }

        /// The source asks again one second after an answer that is not `Held`,
        /// and a later `Held` still counts.
        #[test]
        fn a_static_join_is_asked_about_once_a_second() {
            let (mut source, clock) = joining_static("a", Some(JoinAnswer::NotHeld));
            clock.advance(Duration::from_secs(25));
            poll_quiet(&mut source);
            poll_quiet(&mut source);
            source.members[0].join_answer = Some(Some(JoinAnswer::Held));
            clock.advance(Duration::from_secs(1) - Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 1);
            clock.advance(Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 2);
            poll_quiet(&mut source);
            clock.advance(Duration::from_secs(5));
            poll_quiet(&mut source);
        }

        /// One request is out at a time.
        #[test]
        fn a_static_join_waits_for_an_answer_before_it_asks_again() {
            let (mut source, clock) = joining_static("a", None);
            clock.advance(Duration::from_secs(25));
            for _ in 0..4 {
                poll_quiet(&mut source);
                clock.advance(Duration::from_secs(1));
            }
            assert_eq!(queries(&source), 1);
        }

        /// The source asks from 5 s before `startup_timeout`, and each request
        /// fails by then.
        #[test]
        fn a_static_join_is_asked_about_near_startup_timeout() {
            let (mut source, clock) = joining_static("a", None);
            clock.advance(Duration::from_secs(25) - Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(queries(&source), 0);
            clock.advance(Duration::from_nanos(1));
            poll_quiet(&mut source);
            assert_eq!(source.members[0].join_queries, [Duration::from_secs(5)]);
        }

        /// Under a `startup_timeout` shorter than 10 s the source asks in its last
        /// half, and the request's limit is at least 1 ms.
        #[test]
        fn a_short_startup_timeout_is_asked_about_in_its_last_half() {
            for (timeout, limit) in [
                (Duration::from_secs(4), Duration::from_secs(2)),
                (Duration::from_millis(1), Duration::from_millis(1)),
            ] {
                let (mut source, clock) = joining_static("a", None);
                source.config.startup_timeout = timeout;
                clock.advance(timeout / 2 - Duration::from_nanos(1));
                poll_quiet(&mut source);
                assert_eq!(queries(&source), 0, "{timeout:?}");
                clock.advance(Duration::from_nanos(1));
                poll_quiet(&mut source);
                assert_eq!(source.members[0].join_queries, [limit], "{timeout:?}");
            }
        }

        /// Nothing is asked about a join the group is known to have taken, with
        /// `startup_timeout` off, or for a member with no instance id.
        #[test]
        fn only_a_waiting_static_member_is_asked_about() {
            let (mut taken, taken_clock) = joining_static("a", None);
            taken.members[0].member_id = Some(true);
            let (mut off, off_clock) = joining_static("a", None);
            off.config.startup_timeout = Duration::ZERO;
            let (empty, empty_clock) = joining_static("", None);
            let (mut dynamic, dynamic_clock) = joining(1);
            dynamic.members[0].member_id = Some(false);
            for (name, mut source, clock) in [
                ("taken", taken, taken_clock),
                ("off", off, off_clock),
                ("empty", empty, empty_clock),
                ("dynamic", dynamic, dynamic_clock),
            ] {
                clock.advance(Duration::from_secs(30));
                poll_quiet(&mut source);
                assert_eq!(queries(&source), 0, "{name}");
            }
        }

        /// An accepted assignment drops the request still out, which holds a
        /// reference to the consumer.
        #[test]
        fn an_accepted_assignment_drops_the_request_about_the_join() {
            let (mut source, clock) = joining_static("a", None);
            clock.advance(Duration::from_secs(25));
            poll_quiet(&mut source);
            assert_eq!(Arc::strong_count(&source.members[0].consumer), 2);
            push_intent(&source, Intent::Assign(tpl_of(&[0])));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => drop(lanes),
                other => panic!("expected the offer's lane, got {other:?}"),
            }
            assert_eq!(Arc::strong_count(&source.members[0].consumer), 1);
        }

        /// With `assignment_timeout` off, a taken join is waited for without a
        /// deadline.
        #[test]
        fn a_taken_join_has_no_deadline_when_assignment_timeout_is_off() {
            let (mut source, clock) = joining(1);
            source.config.assignment_timeout = Duration::ZERO;
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                clock.advance(Duration::from_hours(24));
                poll_quiet(&mut source);
                poll_quiet(&mut source);
            });
            assert_eq!(extensions(&lines).len(), 1, "{lines:?}");
        }

        /// With `startup_timeout` off, `assignment_timeout` does not end the
        /// wait for a first assignment.
        #[test]
        fn a_taken_join_has_no_deadline_when_startup_timeout_is_off() {
            let (mut source, clock) = joining(1);
            source.config.startup_timeout = Duration::ZERO;
            clock.advance(Duration::from_hours(24));
            poll_quiet(&mut source);
        }

        /// One consumer the group has not taken keeps the source under
        /// `startup_timeout`.
        #[test]
        fn a_consumer_without_a_member_id_keeps_the_startup_deadline() {
            let (mut source, clock) = joining(2);
            source.members[1].member_id = Some(false);
            clock.advance(Duration::from_secs(31));
            assert_startup_error(&mut source);
        }

        /// A coordinator move clears the client's member id until it rejoins. A
        /// `startup_timeout` that passes meanwhile does not end the run.
        #[test]
        fn a_taken_join_is_remembered_when_the_member_id_is_cleared() {
            let (mut source, clock) = joining(2);
            poll_quiet(&mut source);
            source.members[0].member_id = Some(false);
            clock.advance(Duration::from_secs(31));
            poll_quiet(&mut source);
        }

        /// An offer held for the other consumer's when `startup_timeout` passes
        /// is accepted with it.
        #[test]
        fn an_offer_held_for_a_peer_at_startup_timeout_is_accepted() {
            let (mut source, clock) = joining(2);
            clock.advance(Duration::from_secs(29));
            push_intent_to(&source, 0, Intent::Assign(tpl_of(&[0])));
            poll_quiet(&mut source);
            push_intent_to(&source, 1, Intent::Assign(tpl_of(&[1])));
            clock.advance(Duration::from_secs(2));
            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesAssigned(lanes)) => assert_eq!(lanes.len(), 2),
                other => panic!("expected both lanes, got {other:?}"),
            }
        }

        /// A start position that keeps failing leaves the source under
        /// `startup_timeout`.
        #[test]
        fn a_failing_start_keeps_the_startup_deadline() {
            let (mut source, clock) = joining(1);
            source.members[0].phase = Phase::Held(tpl_of(&[0]));
            source.start_retry_at = Some(source.clock.now() + START_RETRY_PACE);
            clock.advance(Duration::from_secs(31));
            assert_startup_error(&mut source);
        }

        /// An `assignment_timeout` that has passed as well extends nothing, so
        /// the run ends with the startup error and no line says it waits.
        #[test]
        fn a_shorter_assignment_timeout_does_not_extend_a_taken_join() {
            let (mut source, clock) = joining(1);
            source.config.assignment_timeout = Duration::from_secs(20);
            clock.advance(Duration::from_secs(31));
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                assert_startup_error(&mut source);
            });
            assert!(extensions(&lines).is_empty(), "{lines:?}");
        }

        /// A source that names a missing topic never joins, so it fails at
        /// `startup_timeout`.
        #[test]
        fn a_missing_topic_keeps_the_startup_deadline() {
            let cluster = MockKafka::new();
            let mut cfg = test_config();
            cfg.startup_timeout = Duration::from_secs(30);
            let store = KafkaStoreConfig::new(cluster.bootstrap_servers());
            let (mut source, clock) = opened_unassigned_over(cfg, store, 1);
            spate_test::wait_until(HANG, "the missing topic's error", || {
                let _ = source.poll_events(Duration::from_millis(50));
                source.last_consumer_error.is_some()
            });
            clock.advance(Duration::from_secs(31));
            assert_startup_error(&mut source);
        }

        /// Drive `poll_events` until the consumer has reported a broker
        /// transport failure and its latest error is `AllBrokersDown`.
        fn poll_until_brokers_down(source: &mut KafkaSource) {
            let (mut transport, mut down) = (false, false);
            spate_test::wait_until(HANG, "a transport failure, then AllBrokersDown", || {
                if let Err(e) = source.poll_events(Duration::from_millis(50)) {
                    let e = spate_core::error::chain(&e);
                    transport |= e.contains("BrokerTransportFailure");
                    down = e.contains("AllBrokersDown");
                }
                transport && down
            });
        }

        /// The deadline error names the last consumer error with librdkafka's
        /// text, and `AllBrokersDown` is never that error.
        fn assert_names_the_transport_failure(source: &mut KafkaSource, window: &str) {
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(e.reason().contains(window), "{e}");
                    assert!(e.reason().contains("last consumer error"), "{e}");
                    let shown = spate_core::error::chain(&e);
                    assert!(shown.contains("BrokerTransportFailure"), "{shown}");
                    assert!(shown.contains("Connection refused"), "{shown}");
                    assert!(!shown.contains("AllBrokersDown"), "{shown}");
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// Pins that a consumer error carries the client's error and that
        /// neither it nor the lines logged while polling show a configured
        /// password.
        #[cfg(feature = "tls")]
        #[test]
        fn a_consumer_error_carries_no_configured_password() {
            let mut store = KafkaStoreConfig::new(crate::testutil::refused_broker());
            for (key, value) in [
                ("security.protocol", "sasl_plaintext"),
                ("sasl.mechanism", "PLAIN"),
                ("sasl.username", "spate"),
                ("sasl.password", "hunter2"),
            ] {
                store.rdkafka.insert(key.to_owned(), value.into());
            }
            let mut failed = None;
            let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
                let mut source =
                    KafkaSource::new(test_config(), store).expect("the config validates");
                freeze(&mut source);
                let cp = Checkpointer::new();
                source.open(SourceCtx::new(cp.handle())).expect("open");
                spate_test::wait_until(HANG, "a consumer error", || {
                    failed = source.poll_events(Duration::from_millis(50)).err();
                    failed.is_some()
                });
            });
            let failed = failed.expect("set by the wait");
            assert!(
                spate_core::error::find_source::<rdkafka::error::KafkaError>(&failed).is_some(),
                "{failed:?}"
            );
            for shown in [spate_core::error::chain(&failed), format!("{failed:?}")] {
                assert!(!shown.contains("hunter2"), "{shown}");
            }
            assert!(!lines.is_empty());
            for line in &lines {
                assert!(!line.contains("hunter2"), "{line}");
            }
        }

        /// The deadline error gives the last consumer error's age as time
        /// before the error is reported, which holds for an error recorded
        /// after the deadline passed.
        #[test]
        fn an_error_after_the_deadline_is_reported_by_its_age() {
            let (mut source, clock) = opened_unassigned(test_config(), 1);
            clock.advance(Duration::from_secs(10));
            spate_test::wait_until(HANG, "a consumer error", || {
                let _ = source.poll_events(Duration::from_millis(50));
                source.last_consumer_error.is_some()
            });

            // The deadline passed 1ns after `open`, before the error arrived.
            source.config.startup_timeout = Duration::from_nanos(1);
            clock.advance(Duration::from_secs(2));
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(!e.reason().contains("before the deadline"), "{e}");
                    let shown = spate_core::error::chain(&e);
                    assert!(
                        shown.contains("; last consumer error 2s ago: ")
                            && shown.contains("consumer poll: "),
                        "{shown}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// A member that never joins because its brokers refuse the
        /// connection fails at `startup_timeout` with the refusal in the
        /// error. Regression for #711.
        #[test]
        fn the_startup_deadline_names_the_last_consumer_error() {
            let (mut source, clock) = opened_unassigned(test_config(), 1);

            poll_until_brokers_down(&mut source);
            source.config.startup_timeout = Duration::from_nanos(1);
            clock.advance(Duration::from_secs(1));
            assert_names_the_transport_failure(&mut source, "no partition assignment within");
        }

        /// A member that lost its partitions and cannot reach a broker fails
        /// at `assignment_timeout` with the refusal in the error.
        /// Regression for #711.
        #[test]
        fn the_assignment_deadline_names_the_last_consumer_error() {
            let mut source = opened_source(&[]);
            let clock = freeze(&mut source);
            source.note_assignment_loss("a revocation".to_owned());

            poll_until_brokers_down(&mut source);
            source.config.assignment_timeout = Duration::from_nanos(1);
            clock.advance(Duration::from_secs(1));
            assert_names_the_transport_failure(&mut source, "no partition assignment for");
        }

        /// Whether `outcome` is the assignment deadline's error.
        fn is_deadline_error(outcome: &Result<SourceEvent<KafkaLane>, SourceError>) -> bool {
            matches!(outcome, Err(e) if e.reason().starts_with("no partition assignment"))
        }

        /// The startup window runs on the source's clock from `open` and
        /// ends once that clock is past `startup_timeout`.
        #[test]
        fn the_startup_window_ends_at_startup_timeout() {
            let mut cfg = test_config();
            cfg.startup_timeout = Duration::from_secs(30);
            let store = KafkaStoreConfig::new(crate::testutil::refused_broker());
            let mut source = KafkaSource::new(cfg, store).expect("the config validates");
            let clock = freeze(&mut source);
            let cp = Checkpointer::new();
            source.open(SourceCtx::new(cp.handle())).expect("open");

            clock.advance(Duration::from_secs(30));
            let outcome = source.poll_events(Duration::from_millis(50));
            assert!(!is_deadline_error(&outcome), "{outcome:?}");
            clock.advance(Duration::from_nanos(1));
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(
                        e.reason()
                            .starts_with("no partition assignment within 30.000000001s"),
                        "{e}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// The assignment window runs on the source's clock from the loss of
        /// the last partition and ends once that clock is past
        /// `assignment_timeout`.
        #[test]
        fn the_assignment_window_runs_from_the_loss() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::from_secs(300);
            let mut source = opened_source_with(cfg, &[]);
            let clock = freeze(&mut source);
            clock.advance(Duration::from_secs(3600));
            source.note_assignment_loss("a revocation".to_owned());

            clock.advance(Duration::from_secs(300));
            let outcome = source.poll_events(Duration::from_millis(50));
            assert!(!is_deadline_error(&outcome), "{outcome:?}");
            clock.advance(Duration::from_nanos(1));
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    assert!(
                        e.reason().starts_with(
                            "no partition assignment for 300.000000001s after a revocation"
                        ),
                        "{e}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// The deadline error gives the last consumer error's age on the
        /// source's clock.
        #[test]
        fn the_deadline_error_gives_the_last_errors_age() {
            let (mut source, clock) = opened_unassigned(test_config(), 1);
            spate_test::wait_until(HANG, "a consumer error", || {
                let _ = source.poll_events(Duration::from_millis(50));
                source.last_consumer_error.is_some()
            });

            source.config.startup_timeout = Duration::from_secs(10);
            clock.advance(Duration::from_secs(12));
            match source.poll_events(Duration::from_millis(50)) {
                Err(e) => {
                    assert_eq!(e.class(), ErrorClass::Fatal, "{e}");
                    let shown = spate_core::error::chain(&e);
                    assert!(
                        shown.contains("; last consumer error 12s ago: ")
                            && shown.contains("consumer poll: "),
                        "{shown}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// The revocation that releases a member's last partitions arms the
        /// deadline, once `unassign` completes it on the following call.
        /// This is the path every eager rebalance takes.
        #[test]
        fn a_revocation_arms_the_deadline() {
            let mut source = opened_source(&[(0, 0)]);
            push_intent(&source, Intent::Revoke(source.tpl_for([0])));

            match source.poll_events(Duration::ZERO) {
                Ok(SourceEvent::LanesRevoked { lanes, barrier }) => {
                    assert_eq!(lanes, vec![LaneId(0)]);
                    barrier.arrive(); // the driver drained
                }
                other => panic!("expected LanesRevoked, got {other:?}"),
            }

            poll_quiet(&mut source);
            let wait = source
                .assignment_wait
                .as_ref()
                .expect("the release arms it");
            assert_eq!(wait.cause.as_deref(), Some("a revocation"));
        }

        /// A rebalance error that gives up every partition is the last
        /// consumer error, so the deadline error carries its code as the
        /// source.
        #[test]
        fn a_rebalance_error_is_the_deadline_errors_source() {
            let mut cfg = test_config();
            cfg.assignment_timeout = Duration::from_secs(300);
            let mut source = opened_source_with(cfg, &[]);
            let clock = freeze(&mut source);
            push_error(&source, RDKafkaErrorCode::RebalanceInProgress);
            let first = source.poll_events(Duration::ZERO);
            assert!(first.is_err(), "{first:?}");
            clock.advance(Duration::from_secs(301));
            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    let shown = spate_core::error::chain(&e);
                    assert_eq!(e.class(), ErrorClass::Fatal, "{shown}");
                    assert!(
                        shown.contains("; last consumer error 301s ago: "),
                        "{shown}"
                    );
                    assert_eq!(
                        spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                        Some(&RDKafkaErrorCode::RebalanceInProgress),
                        "{shown}"
                    );
                }
                other => panic!("expected the deadline error, got {other:?}"),
            }
        }

        /// An assignment clears the deadline and the recorded consumer error
        /// even when it is empty. A group with more members than partitions
        /// hands some member nothing, and that member keeps running: it is in
        /// the group, and the next rebalance can give it partitions.
        #[test]
        fn an_accepted_empty_assignment_clears_the_deadline() {
            let mut source = opened_source(&[]);
            push_error(&source, RDKafkaErrorCode::RebalanceInProgress);

            match source.poll_events(Duration::ZERO) {
                Err(e) => {
                    assert!(e.reason().contains("rebalance error"), "{e}");
                    assert_eq!(
                        spate_core::error::find_source::<RDKafkaErrorCode>(&e),
                        Some(&RDKafkaErrorCode::RebalanceInProgress)
                    );
                }
                other => panic!("expected the classified error, got {other:?}"),
            }
            let cause = source
                .assignment_wait
                .as_ref()
                .and_then(|wait| wait.cause.clone())
                .expect("the error arms the deadline");
            assert!(
                cause == "a rebalance error",
                "the error arms the deadline and names itself: {cause}"
            );

            source.last_consumer_error = Some((
                Stopwatch::start(&*source.clock),
                SourceError::retryable("consumer poll: SSL"),
            ));
            push_intent(&source, Intent::Assign(TopicPartitionList::new()));
            poll_quiet(&mut source);
            assert!(source.assignment_wait.is_none());
            assert!(source.last_consumer_error.is_none());
        }
    }

    /// The retained set that prunes per-partition metric series must exclude
    /// revoked partitions, so the prune can zero the lag they left behind.
    #[test]
    fn retained_partition_ids_drop_revoked_partitions() {
        let mut source = opened_source(&[(0, 0), (1, 1), (2, 2)]);

        revoke_lanes(&mut source, 0, &[2]);

        let mut kept: Vec<u32> = source
            .retained_partition_ids()
            .iter()
            .map(|p| p.0)
            .collect();
        kept.sort_unstable();
        assert_eq!(kept, vec![0, 1], "revoked partition 2 is not retained");
    }

    /// The prune reaches the connector's per-partition series as well as the
    /// lag family. `publish_stats` follows the live assignment, which an
    /// eager revoke empties for every window until the new assignment lands,
    /// so this is the only place `partition_not_fetching` is released.
    #[test]
    fn the_prune_releases_the_connector_partition_series() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let mut source = opened_source(&[(0, 0), (1, 1)]);
            let meter = runtime_meter(MetricRole::Source, "prune", "source");
            source.members[0].stats =
                Some(crate::metrics::KafkaConsumerStatsMetrics::new(meter, true));
            let stats = parked(&[0, 1]);
            let owned = source.retained_partition_ids();
            source.members[0]
                .stats
                .as_mut()
                .expect("stats metrics")
                .update(&stats, "orders", &owned);

            revoke_lanes(&mut source, 0, &[1]);
            source.prune_partition_series();
        });
        let rendered = handle.render();
        let std = r#"pipeline="prune",component="source",component_type="kafka""#;
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_not_fetching{{{std},partition="1"}} 0"#
            )),
            "the lost partition was not released:\n{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                r#"spate_kafka_source_partition_not_fetching{{{std},partition="0"}} 1"#
            )),
            "the retained partition lost its value:\n{rendered}"
        );
    }

    /// A snapshot for `orders` in which each partition is stopped.
    fn parked(partitions: &[i32]) -> Statistics {
        Statistics {
            topics: std::collections::HashMap::from([(
                "orders".to_owned(),
                rdkafka::statistics::Topic {
                    topic: "orders".to_owned(),
                    partitions: partitions
                        .iter()
                        .map(|&pid| {
                            (
                                pid,
                                rdkafka::statistics::Partition {
                                    partition: pid,
                                    fetch_state: "stopped".to_owned(),
                                    ..Default::default()
                                },
                            )
                        })
                        .collect(),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    mod lag {
        use super::*;
        use rdkafka::statistics::{Partition, Topic};
        use spate_core::metrics::{ComponentLabels, names};
        use std::collections::HashMap;

        /// Run `f` over a `SourceMetrics` whose component name is unique to the
        /// call, and return the exposition with the standard label string its
        /// series carry.
        fn render(f: impl FnOnce(&SourceMetrics)) -> (String, String) {
            let component = spate_test::unique_name("source");
            let std =
                format!(r#"pipeline="orders",component="{component}",component_type="kafka""#);
            let rendered = spate_test::render_metrics(|| {
                let m = SourceMetrics::new(&ComponentLabels::new("orders", component, "kafka"));
                f(&m);
            });
            (rendered, std)
        }

        /// `(partition, consumer_lag)` pairs into a snapshot for `orders`.
        fn stats(parts: &[(i32, i64)]) -> Statistics {
            Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    Topic {
                        topic: "orders".to_owned(),
                        partitions: parts
                            .iter()
                            .map(|&(pid, consumer_lag)| {
                                (
                                    pid,
                                    Partition {
                                        partition: pid,
                                        consumer_lag,
                                        ..Default::default()
                                    },
                                )
                            })
                            .collect(),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            }
        }

        /// The regression this pins: a maximally backlogged consumer must publish
        /// its backlog, per partition, at full magnitude.
        #[test]
        fn a_large_backlog_publishes_per_partition_lag() {
            let (rendered, std) = render(|m| {
                publish_lag(
                    &stats(&[(0, 150_000_000), (1, 90_000_000)]),
                    "orders",
                    &[PartitionId(0), PartitionId(1)],
                    m,
                );
            });
            assert!(
                rendered.contains(&format!(
                    r#"spate_source_lag_records{{{std},partition="0"}} 150000000"#
                )),
                "backlogged partition must report its lag:\n{rendered}"
            );
            assert!(
                rendered.contains(&format!(
                    r#"spate_source_lag_records{{{std},partition="1"}} 90000000"#
                )),
                "every owned partition gets its own series:\n{rendered}"
            );
        }

        /// There is no aggregate series: readers aggregate in the query layer.
        /// An unlabeled series sharing this family name would make
        /// `sum(spate_source_lag_records)` double-count.
        #[test]
        fn no_unlabelled_aggregate_series_is_published() {
            let (rendered, _std) = render(|m| {
                publish_lag(
                    &stats(&[(0, 17), (1, 4)]),
                    "orders",
                    &[PartitionId(0), PartitionId(1)],
                    m,
                );
            });
            let series = spate_test::metric_series(&rendered, names::SOURCE_LAG_RECORDS, &[]);
            assert!(
                series.iter().all(|s| s.label("partition").is_some()),
                "every lag series must carry a partition label:\n{rendered}"
            );
        }

        /// `consumer_lag = -1` means "not measured yet", covering the period
        /// before the first commit and before the partition leader has
        /// answered. Publishing it
        /// as `0` would read as "caught up" on exactly the consumer that is
        /// most behind.
        #[test]
        fn unknown_lag_registers_no_series() {
            let (rendered, _std) = render(|m| {
                publish_lag(
                    &stats(&[(0, -1), (1, -1)]),
                    "orders",
                    &[PartitionId(0), PartitionId(1)],
                    m,
                );
            });
            assert!(
                !rendered.contains("spate_source_lag_records"),
                "an all-unknown snapshot must publish nothing:\n{rendered}"
            );
        }

        /// A mixed snapshot publishes the partitions that have a number and
        /// stays silent about the rest, rather than dragging the unknown ones
        /// to zero.
        #[test]
        fn mixed_snapshot_publishes_only_known_partitions() {
            let (rendered, std) = render(|m| {
                publish_lag(
                    &stats(&[(0, 4_200), (1, -1)]),
                    "orders",
                    &[PartitionId(0), PartitionId(1)],
                    m,
                );
            });
            assert!(rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="0"}} 4200"#
            )));
            assert!(
                !rendered.contains(r#"partition="1""#),
                "unknown partition must be absent:\n{rendered}"
            );
        }

        /// Once measured, a partition holds its last value through snapshots
        /// where librdkafka temporarily reports the lag as unknown (a leader
        /// change, say). Dropping to `0` would look like a drain that never
        /// happened.
        #[test]
        fn a_known_partition_holds_its_value_when_lag_goes_unknown() {
            let (rendered, std) = render(|m| {
                publish_lag(&stats(&[(0, 5_000)]), "orders", &[PartitionId(0)], m);
                publish_lag(&stats(&[(0, -1)]), "orders", &[PartitionId(0)], m);
            });
            assert!(
                rendered.contains(&format!(
                    r#"spate_source_lag_records{{{std},partition="0"}} 5000"#
                )),
                "last known value is held:\n{rendered}"
            );
        }

        /// A snapshot for a different topic must not publish anything: the
        /// source owns exactly one topic.
        #[test]
        fn a_snapshot_without_our_topic_publishes_nothing() {
            let (rendered, _std) = render(|m| {
                publish_lag(&stats(&[(0, 900)]), "other-topic", &[PartitionId(0)], m);
            });
            assert!(
                !rendered.contains("spate_source_lag_records"),
                "wrong topic must publish nothing:\n{rendered}"
            );
        }

        /// A partition that moved to another member must contribute nothing
        /// to this member's total, or every reader that sums across
        /// partitions double-counts it.
        ///
        /// The exporter has no deletion and no idle timeout is configured, so
        /// "contribute nothing" cannot mean "disappear"; the series renders
        /// for the life of the process whatever we do with the handle. It
        /// means `0`, which is the truth for a partition this member no
        /// longer owns. Both halves are asserted: the value is zeroed at the
        /// prune, and the ownership filter keeps later snapshots from
        /// reviving it.
        #[test]
        fn revoked_partitions_zero_out_and_stop_updating() {
            let (rendered, std) = render(|m| {
                // Both owned.
                publish_lag(
                    &stats(&[(0, 11), (1, 22)]),
                    "orders",
                    &[PartitionId(0), PartitionId(1)],
                    m,
                );
                // Partition 1 is revoked: it leaves the owned set and the
                // prune zeroes it. librdkafka keeps reporting it in the
                // snapshot for a while, so the filter has to hold too.
                m.retain_partitions(&[PartitionId(0)]);
                publish_lag(&stats(&[(0, 33), (1, 44)]), "orders", &[PartitionId(0)], m);
            });
            assert!(rendered.contains(&format!(
                r#"spate_source_lag_records{{{std},partition="0"}} 33"#
            )));
            assert!(
                rendered.contains(&format!(
                    r#"spate_source_lag_records{{{std},partition="1"}} 0"#
                )),
                "revoked partition must be zeroed, not left at its last lag:\n{rendered}"
            );
            assert!(
                !rendered.contains(r#"partition="1"} 44"#),
                "revoked partition must not resume updating:\n{rendered}"
            );
        }
    }

    mod start_offsets {
        use super::*;
        use rdkafka::error::KafkaError;
        use rdkafka::statistics::{Partition, Topic};
        use std::collections::HashMap;

        fn failed() -> KafkaResult<()> {
            Err(KafkaError::OffsetFetch(
                RDKafkaErrorCode::GroupAuthorizationFailed,
            ))
        }

        /// A partition whose lookup failed is left to librdkafka, whatever
        /// the reset policy, so it cannot start past its committed offset.
        #[test]
        fn a_failed_lookup_keeps_the_stored_offset() {
            for committed in [Offset::Invalid, Offset::Offset(3)] {
                assert_eq!(
                    start_offset(failed(), committed, Offset::End),
                    Some(Offset::Stored)
                );
            }
        }

        #[test]
        fn an_uncommitted_partition_takes_the_reset_policy() {
            assert_eq!(
                start_offset(Ok(()), Offset::Invalid, Offset::Beginning),
                Some(Offset::Beginning)
            );
        }

        #[test]
        fn an_uncommitted_partition_under_latest_starts_at_its_end() {
            assert_eq!(
                start_offset(Ok(()), Offset::Invalid, Offset::End),
                Some(Offset::End)
            );
        }

        #[test]
        fn a_committed_offset_is_kept() {
            assert_eq!(start_offset(Ok(()), Offset::Offset(3), Offset::End), None);
        }

        /// librdkafka's figure for a committed position it does not know.
        const UNKNOWN: i64 = -1001;

        /// One partition of `orders` with the given statistics offsets.
        fn snapshot(
            consumer_lag: i64,
            committed_offset: i64,
            hi_offset: i64,
            ls_offset: i64,
        ) -> Statistics {
            let partition = Partition {
                partition: 0,
                consumer_lag,
                committed_offset,
                hi_offset,
                ls_offset,
                ..Default::default()
            };
            Statistics {
                topics: HashMap::from([(
                    "orders".to_owned(),
                    Topic {
                        topic: "orders".to_owned(),
                        partitions: HashMap::from([(0, partition)]),
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            }
        }

        /// Partition 0's lane, started at commit `at`, and whether a batch of
        /// it started below that commit.
        fn lane(at: Option<i64>, read_below: bool) -> FastMap<i32, Arc<Shared>> {
            let shared = Shared::new(at, -1);
            shared.read_below.store(read_below, Ordering::Relaxed);
            FastMap::from_iter([(0, Arc::new(shared))])
        }

        fn filled(
            mut stats: Statistics,
            lanes: &FastMap<i32, Arc<Shared>>,
            reads_committed: bool,
        ) -> i64 {
            fill_lag(&mut stats, "orders", lanes, reads_committed);
            stats.topics["orders"].partitions[&0].consumer_lag
        }

        #[test]
        fn unknown_lag_is_measured_from_the_assignment_commit() {
            let at = |c| lane(Some(c), false);
            assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), true), 5);
            assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 8), &at(3), false), 7);
            assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(0), true), 10);
            assert_eq!(filled(snapshot(-1, UNKNOWN, 10, 10), &at(10), true), 0);
        }

        #[test]
        fn a_later_librdkafka_commit_keeps_its_figure() {
            assert_eq!(
                filled(snapshot(2, 8, 10, 10), &lane(Some(3), false), true),
                2
            );
        }

        /// librdkafka's committed position from this consumer's earlier
        /// assignment of the partition is measured past. Regression for #1774.
        #[test]
        fn an_earlier_librdkafka_commit_is_measured_past() {
            assert_eq!(
                filled(snapshot(7, 3, 10, 10), &lane(Some(6), false), true),
                4
            );
        }

        /// An end below the assignment commit, such as an end librdkafka kept
        /// from an earlier assignment, leaves the lag unknown.
        #[test]
        fn an_assignment_commit_above_the_end_leaves_the_lag_unknown() {
            assert_eq!(
                filled(snapshot(5, 0, 5, 5), &lane(Some(10), false), true),
                -1
            );
        }

        #[test]
        fn a_librdkafka_commit_above_the_end_leaves_the_lag_unknown() {
            assert_eq!(
                filled(snapshot(-1, 12, 10, 10), &lane(Some(3), false), true),
                -1
            );
        }

        /// Once the lane read below its assignment commit, from the log start,
        /// a reset or a truncation, librdkafka's figure stands.
        #[test]
        fn a_lane_that_read_below_its_commit_keeps_librdkafka_figure() {
            assert_eq!(
                filled(snapshot(4, 6, 10, 10), &lane(Some(8), true), true),
                4
            );
            assert_eq!(
                filled(snapshot(-1, UNKNOWN, 10, 10), &lane(Some(8), true), true),
                -1
            );
        }

        /// Pins that a negative committed offset leaves the lag unknown, and
        /// that the end minus it does not overflow. Regression for #1690.
        #[test]
        fn a_negative_committed_offset_leaves_the_lag_unknown() {
            assert_eq!(
                filled(
                    snapshot(-1, UNKNOWN, i64::MAX, i64::MAX),
                    &lane(Some(-500), false),
                    false
                ),
                -1
            );
        }

        /// No lane, no assignment commit, or no end offset yet, leaves the
        /// lag unknown.
        #[test]
        fn nothing_to_measure_from_stays_unknown() {
            let unknown = || snapshot(-1, UNKNOWN, 10, 10);
            assert_eq!(filled(unknown(), &FastMap::default(), true), -1);
            assert_eq!(filled(unknown(), &lane(None, false), true), -1);
            assert_eq!(
                filled(snapshot(-1, UNKNOWN, -1, -1), &lane(Some(3), false), true),
                -1
            );
        }
    }

    mod misplaced {
        use super::*;
        use crate::misplaced::testing::{secs, snapshot};

        /// Places `parts` in consumer `k`'s statistics slot, as librdkafka's
        /// callback does.
        fn deliver(source: &KafkaSource, k: usize, ts: i64, parts: &[(i32, i32, i32)]) {
            *source.members[k].consumer.context().stats.lock().unwrap() =
                Some(Box::new(snapshot("orders", ts, parts)));
        }

        /// The poll that reads the snapshot past the limit ends the source.
        fn assert_fails(source: &mut KafkaSource, consumer: usize, partition: i32) {
            let err = source.poll_events(Duration::ZERO).unwrap_err();
            assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
            let reason = err.reason();
            for part in [
                format!("consumer {consumer}: partition {partition} of \"orders\""),
                "from broker 1, which does not lead it (broker 2 does)".to_owned(),
                "across 3 statistics snapshots".to_owned(),
            ] {
                assert!(reason.contains(&part), "{part:?} not in {reason}");
            }
        }

        #[test]
        fn poll_events_fails_on_a_partition_left_off_its_leader() {
            let mut source = opened_source(&[(0, 0)]);
            deliver(&source, 0, 0, &[(0, 1, 2)]);
            poll_quiet(&mut source);
            deliver(&source, 0, secs(30), &[(0, 1, 2)]);
            poll_quiet(&mut source);
            deliver(&source, 0, secs(61), &[(0, 1, 2)]);
            assert_fails(&mut source, 0, 0);
        }

        #[test]
        fn zero_turns_the_check_off() {
            let mut cfg = test_config();
            cfg.misplaced_partition_timeout = Duration::ZERO;
            let mut source = opened_source_with(cfg, &[(0, 0)]);
            for i in 0..10 {
                deliver(&source, 0, secs(60 * i), &[(0, 1, 2)]);
                poll_quiet(&mut source);
            }
        }

        /// Each consumer follows its own partitions: consumer 0's snapshots,
        /// which show consumer 1's partition on its leader, do not restart
        /// consumer 1's run.
        #[test]
        fn each_consumer_follows_its_own_partitions() {
            let mut source = opened_consumers(test_config(), &[&[(0, 0)], &[(1, 1)]]);
            for ts in [0, secs(30)] {
                deliver(&source, 0, ts, &[(0, 2, 2), (1, 2, 2)]);
                deliver(&source, 1, ts, &[(0, 2, 2), (1, 1, 2)]);
                poll_quiet(&mut source);
            }
            deliver(&source, 0, secs(61), &[(0, 2, 2), (1, 2, 2)]);
            deliver(&source, 1, secs(61), &[(0, 2, 2), (1, 1, 2)]);
            assert_fails(&mut source, 1, 1);
        }

        /// A named rack lets a broker point fetches at a follower, so the
        /// check is off; an empty one names no rack.
        #[test]
        fn a_client_rack_turns_the_check_off() {
            for (rack, fails) in [("az1", false), ("", true)] {
                let mut cfg = test_config();
                cfg.rdkafka
                    .insert("client.rack".to_owned(), rack.to_owned());
                let mut source = opened_source_with(cfg, &[(0, 0)]);
                for ts in [0, secs(30)] {
                    deliver(&source, 0, ts, &[(0, 1, 2)]);
                    poll_quiet(&mut source);
                }
                deliver(&source, 0, secs(61), &[(0, 1, 2)]);
                if fails {
                    assert_fails(&mut source, 0, 0);
                } else {
                    poll_quiet(&mut source);
                }
            }
        }
    }
}
