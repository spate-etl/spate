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
mod tests;
