//! The feed's depth reads: the lag of the feed's group on the work and retry
//! topics, for a bounded job's end check, and the sum of the dead-letter
//! topic's end offsets, for the end check and the runtime's dead-letter reads.
//! The same thread asks the group who owns each partition, as the `coverage`
//! module describes.
//!
//! The reads run on a thread of the feed's own, through a consumer that
//! carries the feed's `group.id` and never subscribes, so no read runs on
//! the group member's poll thread and none counts against its poll
//! interval (INV-2). [`Offsets`] is the seam the unit tests script.
//!
//! The thread also asks the cluster again about a topic one broker did not
//! know, and stops the feed when the topic is still unknown after
//! [`TOPIC_WAIT`].
//!
//! That consumer reads at `read_uncommitted`, so an end offset is the high
//! watermark and counts a confirmed write behind another writer's open
//! transaction. At `read_committed` it would read the last stable offset, and
//! an open transaction would hide every offset from its first record on. An
//! end offset counts offsets: a transaction marker, an aborted record and a
//! record behind an open transaction each read as one.

use super::inflight::Tp;
use super::startup::TOPIC_WAIT;
use super::{Core, LatchOnPanic, Topics, coverage, unknown_topic};
use crate::client::{Owners, list_offsets, read_group};
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::{Offset, TopicPartitionList};
use spate_core::clock::{Clock as _, SystemClock};
use spate_core::error::ErrorClass;
use spate_core::feed::{Depth, DepthOf, DepthReporter, FeedError, FeedErrorKind};
use std::cell::Cell;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// The bound on each metadata, offset and group request.
const REQUEST_BOUND: Duration = Duration::from_secs(5);

/// How many depth reads with the group behind and its commits unchanged pass
/// before [`Hold`] says why. About five minutes at one read per 15 s. The
/// figure has no measured basis.
const HOLD_READS: u32 = 20;

/// How long the depth thread waits for a request before it serves its
/// client's queued events.
const SERVE_EVERY: Duration = Duration::from_secs(1);

/// How long a serve takes the client's events.
const SERVE_WAIT: Duration = Duration::from_millis(50);

/// One partition of one of the feed's topics.
pub(crate) type Partition = (Arc<str>, i32);

/// The offset reads a depth read takes.
pub(crate) trait Offsets {
    /// The partitions of `topic`.
    fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError>;

    /// The group's committed offset on each of `partitions`, in their order,
    /// read in one request.
    fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError>;

    /// The log start offset of each of `partitions` for
    /// [`Offset::Beginning`], or the high watermark for [`Offset::End`], in
    /// their order, read in one request.
    fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError>;

    /// The partitions of `topics` the group's members own, or `None` while
    /// the group is not stable. An error is Fatal only when the group
    /// refuses the read.
    fn owners(&self, topics: &[&Arc<str>]) -> Result<Option<Owners>, FeedError>;

    /// Serve the client's queued statistics, log lines and errors for `wait`.
    /// Returns the first error among them that retrying cannot fix, such as
    /// a credential or TLS rejection.
    fn serve(&self, _wait: Duration) -> Option<FeedError> {
        None
    }
}

/// How long the group's commits have stood still with offsets above them, so
/// a held job says why: an open transaction, or a commit above a truncated
/// partition's end. It counts commits and leaves the lag out, because a live
/// writer behind an open transaction raises the end on every read.
#[derive(Debug, Default)]
pub(crate) struct Hold {
    committed: Vec<Offset>,
    reads: u32,
}

/// The partition a held job's line names: the first one behind whose commit
/// is above its end, or else the first one behind.
#[derive(Debug)]
struct Behind<'a> {
    topic: &'a str,
    partition: i32,
    end: i64,
    /// The group's commit where it is above the end, and otherwise the
    /// offset the lag counts from.
    committed: i64,
    above_end: bool,
}

impl Hold {
    /// Count one depth read of `committed`, with `behind` the partitions it
    /// found behind and `named` the one its line names. Logs once per stretch
    /// of [`HOLD_READS`] reads with the same commits.
    fn read(&mut self, committed: &[Offset], named: Option<Behind<'_>>, behind: usize) {
        let Some(named) = named else {
            self.reads = 0;
            return;
        };
        if self.committed == committed {
            self.reads += 1;
        } else {
            self.committed = committed.to_vec();
            self.reads = 1;
        }
        if self.reads != HOLD_READS {
            return;
        }
        if named.above_end {
            tracing::info!(
                topic = named.topic,
                partition = named.partition,
                end = named.end,
                committed = named.committed,
                others = behind - 1,
                "the feed's group has committed above this partition's end offset and its \
                 commits have not moved: the log was truncated below the commit, as by an \
                 unclean leader election, and the job waits for a member to read the \
                 partition; starting or stopping any worker in the group reassigns it"
            );
        } else {
            tracing::info!(
                topic = named.topic,
                partition = named.partition,
                end = named.end,
                committed = named.committed,
                others = behind - 1,
                "the feed's group is behind and its commits have not moved: offsets below \
                 the log start that no owner has committed past, an open transaction, a \
                 unit a peer holds or a unit at this worker's gate keeps the job open"
            );
        }
    }
}

/// The depth of the work and retry topics: each partition's high watermark less
/// the group's committed offset, as visible units. It counts offsets above the
/// commit, whether or not a record is there to read.
///
/// The committed offsets are read before any end offset. A unit failed
/// between the two reads has its retry write confirmed before its work
/// commit moves, so it shows on the retry topic's end offset either way.
/// A partition with no commit reads from its log start, so units retention
/// deleted before the group read any of them leave no trace (INV-1's
/// statement places them outside the property). A commit below the log start
/// counts from the commit until the partition's owner commits past the
/// deleted offsets, so a unit a worker still holds keeps the job open.
///
/// A partition whose commit is above its end reads from its log start.
/// Its log was truncated below the commit, which then shows nothing of what
/// was read. The partition stays behind until a member's read brings the
/// commit to the end or below, or its log holds nothing. Writes that carry
/// the end up to the commit make it count from the commit again, so the units
/// on the reused offsets below it go uncounted. A member still reads them when
/// the commit carries a leader epoch.
pub(crate) fn feed_depth(
    offsets: &dyn Offsets,
    topics: &Topics,
    hold: &mut Hold,
) -> Result<FeedRead, FeedError> {
    let mut partitions = Vec::new();
    for topic in [&topics.work, &topics.retry] {
        for p in offsets.partitions(topic)? {
            partitions.push((Arc::clone(topic), p));
        }
    }
    let committed = offsets.committed(&partitions)?;
    let starts = offsets.listed(&partitions, Offset::Beginning)?;
    let ends = offsets.listed(&partitions, Offset::End)?;
    let mut lag: u64 = 0;
    let mut named: Option<Behind<'_>> = None;
    let mut behind_count = 0;
    for (i, (topic, p)) in partitions.iter().enumerate() {
        let (start, end) = (starts[i], ends[i]);
        // `above_end` holds a commit above the end.
        let (read_from, above_end) = match committed[i] {
            Offset::Offset(c) if c > end => (start, Some(c)),
            Offset::Offset(c) => (c, None),
            Offset::Invalid => (start, None),
            other => {
                return Err(FeedError::new(
                    FeedErrorKind::Retryable,
                    format!("`{topic}` partition {p} reports its committed offset as {other:?}"),
                ));
            }
        };
        let behind = u64::try_from(end.saturating_sub(read_from)).unwrap_or(0);
        lag = lag.saturating_add(behind);
        if behind > 0 {
            behind_count += 1;
            if named
                .as_ref()
                .is_none_or(|n| above_end.is_some() && !n.above_end)
            {
                named = Some(Behind {
                    topic,
                    partition: *p,
                    end,
                    committed: above_end.unwrap_or(read_from),
                    above_end: above_end.is_some(),
                });
            }
        }
    }
    hold.read(&committed, named, behind_count);
    let mut depth = Depth::new(
        format!(
            "the group's lag on `{}` and `{}`",
            topics.work, topics.retry
        ),
        false,
    );
    depth.visible = lag;
    let log_starts = partitions.into_iter().zip(starts).collect();
    Ok(FeedRead { depth, log_starts })
}

/// A depth read of the work and retry topics, with the log start it read for
/// each of their partitions.
#[derive(Debug)]
pub(crate) struct FeedRead {
    pub(crate) depth: Depth,
    pub(crate) log_starts: Vec<(Partition, i64)>,
}

/// The depth of the dead-letter topic: the sum of its partitions' end
/// offsets. Each job writes a dead-letter topic of its own, so any record
/// ever written to it counts, whether or not retention has deleted it since,
/// and so does every other offset: a marker, an aborted record or a record
/// behind an open transaction.
pub(crate) fn dead_letter_depth(
    offsets: &dyn Offsets,
    topics: &Topics,
) -> Result<Depth, FeedError> {
    let partitions: Vec<Partition> = offsets
        .partitions(&topics.dead_letter)?
        .into_iter()
        .map(|p| (Arc::clone(&topics.dead_letter), p))
        .collect();
    let ends = offsets.listed(&partitions, Offset::End)?;
    let written = ends
        .iter()
        .map(|e| u64::try_from(*e).unwrap_or(0))
        .fold(0u64, u64::saturating_add);
    let mut depth = Depth::new(
        format!(
            "the dead-letter topic `{}`, counted by end offset",
            topics.dead_letter
        ),
        false,
    );
    depth.visible = written;
    Ok(depth)
}

/// [`Offsets`] as the depth thread reads them.
///
/// It refuses a request once the feed has stopped, so a read in flight ends
/// after the request it is on and the feed's drop waits for one request at
/// most.
///
/// It also gives an unknown topic [`TOPIC_WAIT`] to be listed. The work, retry
/// and attempt topics go to [`Core::unknown_topic`], except from the check
/// of the group, which tries again later. An unknown dead-letter topic only
/// fails the read, with a Fatal error once the wait has passed: a bounded job
/// ends on that error, and a continuous run warns and goes on.
struct ForFeed<'a> {
    offsets: &'a dyn Offsets,
    core: &'a Core,
    /// Whether an unknown work, retry or attempt topic is reported.
    reports: bool,
    /// When the dead-letter topic was first unknown, cleared once it is
    /// listed.
    dead_letter_missing: Cell<Option<Instant>>,
}

impl<'a> ForFeed<'a> {
    fn new(offsets: &'a dyn Offsets, core: &'a Core) -> Self {
        ForFeed {
            offsets,
            core,
            reports: true,
            dead_letter_missing: Cell::new(None),
        }
    }

    /// The same reads for the check of the group, which never stops the feed
    /// over a topic it cannot read.
    fn for_coverage(offsets: &'a dyn Offsets, core: &'a Core) -> Self {
        ForFeed {
            reports: false,
            ..Self::new(offsets, core)
        }
    }

    fn check(&self) -> Result<(), FeedError> {
        if self.core.stopped() {
            return Err(FeedError::new(
                FeedErrorKind::Retryable,
                "the feed stopped during the read",
            ));
        }
        Ok(())
    }
}

impl Offsets for ForFeed<'_> {
    fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
        self.check()?;
        let read = self.offsets.partitions(topic);
        let dead_letter = *topic == self.core.topics().dead_letter;
        match &read {
            Ok(_) if dead_letter => self.dead_letter_missing.set(None),
            Err(failed) if let Some(source) = unlisted(failed) => {
                if !dead_letter {
                    if self.reports {
                        self.core.unknown_topic(failed.clone(), &[topic]);
                    }
                    return read;
                }
                let now = self.core.clock().now();
                let since = self.dead_letter_missing.get().unwrap_or(now);
                self.dead_letter_missing.set(Some(since));
                if now.saturating_duration_since(since) >= TOPIC_WAIT {
                    return Err(FeedError::new(FeedErrorKind::Fatal, failed.reason())
                        .with_source(source.clone()));
                }
            }
            _ => {}
        }
        read
    }

    fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError> {
        self.check()?;
        self.offsets.committed(partitions)
    }

    fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError> {
        self.check()?;
        self.offsets.listed(partitions, at)
    }

    fn owners(&self, topics: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
        self.check()?;
        self.offsets.owners(topics)
    }

    fn serve(&self, wait: Duration) -> Option<FeedError> {
        self.offsets.serve(wait)
    }
}

/// The client's error behind a metadata read that `failed` because the cluster
/// does not list the topic.
fn unlisted(failed: &FeedError) -> Option<&KafkaError> {
    spate_core::error::find_source::<KafkaError>(failed).filter(|e| unknown_topic(e))
}

/// Ask the cluster again about a topic a broker did not know, once
/// [`TOPIC_WAIT`] has passed since the first report. Stops the feed when the
/// work, retry or attempt topic is still unknown, and clears the report when
/// all three are listed. A read that fails for another reason keeps the report
/// for the next call.
fn settle_missing(core: &Core, offsets: &dyn Offsets) {
    let Some(since) = core.lock().missing else {
        return;
    };
    if core.latched() || core.clock().now().saturating_duration_since(since) < TOPIC_WAIT {
        return;
    }
    let topics = core.topics();
    for topic in [&topics.work, &topics.retry, &topics.attempt] {
        if let Err(failed) = offsets.partitions(topic) {
            if unlisted(&failed).is_some() {
                core.latch_running(failed);
            }
            // Each further read could wait out its bound as well.
            return;
        }
    }
    core.lock().missing = None;
    tracing::info!("the cluster lists the feed's topics again; the feed goes on");
}

/// Answer each depth request from `requests` until the feed drops its
/// sender or stops. Between them, settle a topic reported unknown and check
/// that every partition has an owner.
pub(crate) fn run(
    core: &Arc<Core>,
    offsets: &dyn Offsets,
    requests: &Receiver<(DepthOf, DepthReporter)>,
) {
    let _guard = LatchOnPanic {
        core: Arc::clone(core),
        thread: "depth",
    };
    let mut hold = Hold::default();
    let group: &dyn Offsets = &ForFeed::for_coverage(offsets, core);
    let offsets: &dyn Offsets = &ForFeed::new(offsets, core);
    loop {
        let (of, reporter) = match requests.recv_timeout(SERVE_EVERY) {
            Ok(request) => request,
            Err(RecvTimeoutError::Timeout) => {
                if let Some(rejected) = offsets.serve(SERVE_WAIT) {
                    core.latch_error(rejected);
                }
                settle_missing(core, offsets);
                coverage::check(core, group);
                continue;
            }
            Err(RecvTimeoutError::Disconnected) => return,
        };
        if core.stopped() {
            return;
        }
        let mut log_starts = None;
        let read = match of {
            DepthOf::DeadLetters => dead_letter_depth(offsets, core.topics()),
            _ => feed_depth(offsets, core.topics(), &mut hold).map(|read| {
                log_starts = Some(read.log_starts);
                read.depth
            }),
        };
        // Requests that follow one another leave no idle serve, and a
        // rejection reaches this client's poll as the read's requests fail on
        // a timeout or a transport error.
        if let Some(rejected) = offsets.serve(SERVE_WAIT) {
            core.latch_error(rejected);
        }
        // A credential or TLS rejection latches the feed, and the depth read
        // then reports it, whatever the read itself returned.
        let read = {
            let mut st = core.lock();
            match st.signal.latched().cloned() {
                Some(fatal) => Err(fatal),
                None => {
                    // For the consumer thread, which alone raises a
                    // partition's next offset, to commit past.
                    if let Some(log_starts) = log_starts
                        && !core.stopped()
                    {
                        st.log_starts.extend(
                            log_starts
                                .into_iter()
                                .map(|((topic, p), start)| (Tp::new(&topic, p), start)),
                        );
                    }
                    read
                }
            }
        };
        reporter.report(read);
        // The source checks a reading only when it polls, so the answer
        // ends its park.
        core.lock().signal.wake();
        settle_missing(core, offsets);
        coverage::check(core, group);
    }
}

/// The class of a failed read, from the crate's table of consumer codes. An
/// unknown topic or partition is Retryable: a broker answers so for a partition
/// just added to its topic, and for a topic it has not learned of, and
/// [`ForFeed`] decides when a topic has been unknown for too long.
fn classify_read(e: &KafkaError) -> FeedErrorKind {
    match crate::error::classify_kafka_error(e, false) {
        ErrorClass::Fatal => FeedErrorKind::Fatal,
        _ => FeedErrorKind::Retryable,
    }
}

/// A failed read of partitions' offsets.
fn partitions_error(doing: &str, e: &KafkaError) -> FeedError {
    FeedError::new(classify_read(e), doing).with_source(e.clone())
}

/// A failed read of `topic`'s metadata.
fn topic_error(topic: &str, e: &KafkaError) -> FeedError {
    FeedError::new(
        classify_read(e),
        format!("reading the partitions of `{topic}`"),
    )
    .with_source(e.clone())
}

/// A failed read of the group's members.
fn group_error(e: &KafkaError) -> FeedError {
    // Only a refusal ends the feed. A broker that cannot describe groups
    // leaves the feed running without the check.
    let kind = match e.rdkafka_error_code() {
        Some(RDKafkaErrorCode::GroupAuthorizationFailed) => FeedErrorKind::Fatal,
        _ => FeedErrorKind::Retryable,
    };
    FeedError::new(kind, "reading which partitions the group's members own").with_source(e.clone())
}

/// [`Offsets`] through a consumer with the feed's `group.id` that never
/// subscribes.
pub(crate) struct Brokers {
    consumer: Arc<BaseConsumer<crate::context::SourceContext>>,
    group: String,
}

impl Brokers {
    /// Reads through `consumer`, in the group `group`.
    pub(crate) fn new(
        consumer: BaseConsumer<crate::context::SourceContext>,
        group: &str,
    ) -> Brokers {
        Brokers {
            consumer: Arc::new(consumer),
            group: group.to_owned(),
        }
    }

    fn list(&self, partitions: &[Partition], at: Offset) -> Result<TopicPartitionList, FeedError> {
        let mut tpl = TopicPartitionList::new();
        for (topic, p) in partitions {
            tpl.add_partition_offset(topic, *p, at)
                .map_err(|e| partitions_error("building an offset request", &e))?;
        }
        Ok(tpl)
    }
}

/// The distinct topics of `partitions`, quoted, for an error's text.
fn named(partitions: &[Partition]) -> String {
    let mut topics: Vec<&str> = Vec::new();
    for (topic, _) in partitions {
        if !topics.contains(&&**topic) {
            topics.push(topic);
        }
    }
    topics
        .iter()
        .map(|t| format!("`{t}`"))
        .collect::<Vec<_>>()
        .join(" and ")
}

/// Each element of `read` for `partitions`, in their order, or the first
/// element's error.
fn elements(
    read: &TopicPartitionList,
    partitions: &[Partition],
    doing: &str,
) -> Result<Vec<Offset>, FeedError> {
    partitions
        .iter()
        .map(|(topic, p)| {
            let element = read.find_partition(topic, *p).ok_or_else(|| {
                FeedError::new(
                    FeedErrorKind::Retryable,
                    format!("{doing}: no answer for `{topic}` partition {p}"),
                )
            })?;
            element.error().map_err(|e| {
                partitions_error(&format!("{doing} on `{topic}` partition {p}"), &e)
            })?;
            Ok(element.offset())
        })
        .collect()
}

/// The first Fatal error among those `poll` returns within `wait`, where
/// `poll` takes how long it may wait and returns `None` once nothing is left.
///
/// A consumer poll that waits takes every queued event until its time is up.
/// One that does not wait returns after a single log line, and an error
/// behind that line stays queued.
fn first_fatal(
    wait: Duration,
    mut poll: impl FnMut(Duration) -> Option<(ErrorClass, FeedError)>,
) -> Option<FeedError> {
    // On the system clock: `poll` waits inside librdkafka, on real time.
    let until = SystemClock.now() + wait;
    loop {
        let (class, error) = poll(until.saturating_duration_since(SystemClock.now()))?;
        if class == ErrorClass::Fatal {
            return Some(error);
        }
    }
}

/// The partitions of `topic`, read through `consumer` within `within`.
///
/// # Errors
///
/// The request's failure, or the topic's own when the broker that answered
/// does not list it with partitions.
pub(crate) fn listed_partitions<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    topic: &str,
    within: Duration,
) -> Result<Vec<i32>, FeedError> {
    let metadata = consumer
        .fetch_metadata(Some(topic), within)
        .map_err(|e| topic_error(topic, &e))?;
    let found: Vec<_> = metadata
        .topics()
        .iter()
        .filter(|t| t.name() == topic)
        .collect();
    // A refusal arrives as the topic's own error in an answered request.
    if let Some(err) = found.iter().find_map(|t| t.error()) {
        return Err(topic_error(
            topic,
            &KafkaError::MetadataFetch(RDKafkaErrorCode::from(err)),
        ));
    }
    let partitions: Vec<i32> = found
        .iter()
        .flat_map(|t| t.partitions().iter().map(|p| p.id()))
        .collect();
    if partitions.is_empty() {
        return Err(FeedError::new(
            FeedErrorKind::Retryable,
            format!("`{topic}` reports no partitions"),
        ));
    }
    Ok(partitions)
}

impl Offsets for Brokers {
    fn serve(&self, wait: Duration) -> Option<FeedError> {
        // The consumer carries a `group.id`, so librdkafka queues its
        // statistics, log lines and errors where only a poll drains them.
        first_fatal(wait, |left| {
            // This consumer has no assignment, so its poll returns no message.
            let error = self.consumer.poll(left)?.err()?;
            let code = error.rdkafka_error_code();
            let text = code.and_then(|code| self.consumer.context().take_error(code));
            // The error callback has logged the event already.
            Some(crate::error::poll_feed_error(
                "the depth reader's poll",
                &error,
                true,
                text.as_deref(),
            ))
        })
    }

    fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
        listed_partitions(&self.consumer, topic, REQUEST_BOUND)
    }

    fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError> {
        let tpl = self.list(partitions, Offset::Invalid)?;
        let read = self
            .consumer
            .committed_offsets(tpl, REQUEST_BOUND)
            .map_err(|e| {
                partitions_error(
                    &format!(
                        "reading the group's committed offsets on {}",
                        named(partitions)
                    ),
                    &e,
                )
            })?;
        elements(&read, partitions, "reading the group's committed offset")
    }

    fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError> {
        let mut read = self.list(partitions, at)?;
        let doing = match at {
            Offset::Beginning => "reading log start offsets",
            _ => "reading end offsets",
        };
        list_offsets(self.consumer.client(), &mut read, REQUEST_BOUND)
            .map_err(|e| partitions_error(&format!("{doing} of {}", named(partitions)), &e))?;
        elements(&read, partitions, doing)?
            .into_iter()
            .zip(partitions)
            .map(|(offset, (topic, p))| match offset {
                Offset::Offset(o) => Ok(o),
                other => Err(FeedError::new(
                    FeedErrorKind::Retryable,
                    format!("{doing}: `{topic}` partition {p} answered {other:?}"),
                )),
            })
            .collect()
    }

    fn owners(&self, topics: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
        let group =
            read_group(&self.consumer, &self.group, REQUEST_BOUND).map_err(|e| group_error(&e))?;
        Ok(group.owners(topics))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::SpateContext;
    use crate::client::testing::raw;
    use crate::context::SourceHooks;
    use crate::feed::KafkaFeed;
    use crate::feed::tests::{core, core_on};
    use crate::testutil::mock::MockKafka;
    use spate_core::clock::{Stopwatch, SystemClock, TestClock};
    use spate_core::hash::FastMap;
    use spate_test::HANG;
    use spate_test_support::one_worker_runtime;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    /// Offsets per partition, scripted, and every call in order.
    #[derive(Default)]
    struct Scripted {
        partitions: FastMap<String, Vec<i32>>,
        committed: FastMap<(String, i32), Offset>,
        starts: FastMap<(String, i32), i64>,
        ends: FastMap<(String, i32), i64>,
        fail_committed: Option<FeedError>,
        fail_listed: Option<FeedError>,
        /// The code each topic's metadata read fails with.
        fail_topics: Mutex<FastMap<String, RDKafkaErrorCode>>,
        calls: Mutex<Vec<String>>,
    }

    impl Scripted {
        fn topic(mut self, topic: &str, partitions: &[(i32, Offset, i64, i64)]) -> Scripted {
            self.partitions.insert(
                topic.to_owned(),
                partitions.iter().map(|(p, ..)| *p).collect(),
            );
            for (p, committed, start, end) in partitions {
                let key = (topic.to_owned(), *p);
                self.committed.insert(key.clone(), *committed);
                self.starts.insert(key.clone(), *start);
                self.ends.insert(key, *end);
            }
            self
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }

        /// One empty partition of each of `core`'s topics.
        fn listing(core: &Core) -> Scripted {
            let t = core.topics();
            [&t.work, &t.retry, &t.dead_letter, &t.attempt]
                .into_iter()
                .fold(Scripted::default(), |scripted, topic| {
                    scripted.topic(topic, &[(0, Offset::Invalid, 0, 0)])
                })
        }

        /// Fail each metadata read of `topic` with `code`, or answer it again
        /// on `None`.
        fn answer(&self, topic: &str, code: Option<RDKafkaErrorCode>) {
            let mut failing = self.fail_topics.lock().unwrap();
            match code {
                Some(code) => failing.insert(topic.to_owned(), code),
                None => failing.remove(topic),
            };
        }
    }

    impl Offsets for Scripted {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("partitions {topic}"));
            if let Some(code) = self.fail_topics.lock().unwrap().get(&**topic) {
                return Err(topic_error(topic, &KafkaError::MetadataFetch(*code)));
            }
            Ok(self.partitions.get(&**topic).cloned().unwrap_or_default())
        }

        fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            self.calls.lock().unwrap().push("committed".to_owned());
            if let Some(e) = &self.fail_committed {
                return Err(e.clone());
            }
            Ok(partitions
                .iter()
                .map(|(t, p)| self.committed[&(t.to_string(), *p)])
                .collect())
        }

        fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError> {
            self.calls.lock().unwrap().push(format!("listed {at:?}"));
            if let Some(e) = &self.fail_listed {
                return Err(e.clone());
            }
            let table = match at {
                Offset::Beginning => &self.starts,
                _ => &self.ends,
            };
            Ok(partitions
                .iter()
                .map(|(t, p)| table[&(t.to_string(), *p)])
                .collect())
        }
    }

    fn topics() -> Topics {
        Topics {
            work: Arc::from("work"),
            retry: Arc::from("retry"),
            dead_letter: Arc::from("dead"),
            attempt: Arc::from("attempts"),
        }
    }

    /// Counts the times `run` serves the client.
    #[derive(Default)]
    struct Serving(AtomicUsize);

    impl Offsets for Serving {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, _: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            Ok(Vec::new())
        }
        fn committed(&self, _: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            Ok(Vec::new())
        }
        fn listed(&self, _: &[Partition], _: Offset) -> Result<Vec<i64>, FeedError> {
            Ok(Vec::new())
        }
        fn serve(&self, _: Duration) -> Option<FeedError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
    }

    /// Pins that `run` serves its client while it waits for a request, so
    /// the client's queued statistics, log lines and errors do not pile up
    /// over a job.
    #[test]
    fn the_depth_thread_serves_its_client_between_requests() {
        let core = Arc::new(core(3));
        let serving = Serving::default();
        let (requests, received) = mpsc::channel::<(DepthOf, DepthReporter)>();
        std::thread::scope(|s| {
            let (core, serving) = (&core, &serving);
            s.spawn(move || run(core, serving, &received));
            spate_test::wait_until(HANG, "the client is served", || {
                serving.0.load(Ordering::SeqCst) > 0
            });
            drop(requests);
        });
    }

    /// Pins that `run` wakes the reader once it has answered a depth read,
    /// so the reader's park ends on the answer.
    #[test]
    fn an_answered_depth_read_wakes_the_reader() {
        let core = Arc::new(core(3));
        let (waker, park) = spate_core::feed::wake_channel();
        core.lock().signal.set_waker(waker, false);
        let offsets = Scripted::default().topic("units-dead", &[(0, Offset::Invalid, 0, 0)]);
        let (requests, received) = mpsc::channel();
        let (reporter, mut reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &offsets, &received);
        assert!(reading.try_outcome().unwrap().unwrap().is_empty());
        assert!(
            park.park(std::time::Duration::ZERO),
            "the answer did not wake the reader"
        );
    }

    /// Pins when a held job says why: on the twentieth read with the group
    /// behind and its commits unchanged, once, and again only after a commit
    /// moves. A rising end does not restart the count, and a read with the
    /// group caught up does, whether or not its commits moved.
    #[test]
    fn a_job_held_still_logs_once_per_twenty_reads() {
        let read = |committed: i64, start: i64, end: i64, hold: &mut Hold| {
            let offsets = Scripted::default()
                .topic("work", &[(0, Offset::Offset(committed), start, end)])
                .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
            feed_depth(&offsets, &topics(), hold).unwrap();
        };
        let held = |reads: &mut dyn FnMut()| {
            spate_test::capture_logs(tracing::Level::INFO, reads)
                .into_iter()
                .filter(|line| line.contains("keeps the job open"))
                .collect::<Vec<_>>()
        };
        let mut hold = Hold::default();
        let mut before = || {
            for reads in 1..=19 {
                read(3, 0, 3 + reads, &mut hold);
            }
        };
        assert_eq!(held(&mut before).len(), 0, "before the twentieth");
        let twentieth = held(&mut || read(3, 0, 30, &mut hold));
        assert_eq!(twentieth.len(), 1, "on the twentieth");
        for field in [
            "topic=\"work\"",
            "partition=0",
            "end=30",
            "committed=3",
            "others=0",
        ] {
            assert!(twentieth[0].contains(field), "{field} in {}", twentieth[0]);
        }
        assert_eq!(
            held(&mut || read(3, 0, 31, &mut hold)).len(),
            0,
            "only once"
        );
        let mut moved = || {
            for _ in 0..20 {
                read(4, 0, 31, &mut hold);
            }
        };
        assert_eq!(held(&mut moved).len(), 1, "after a moved commit");
        let mut caught_up = || {
            for _ in 0..40 {
                read(31, 0, 31, &mut hold);
            }
        };
        assert_eq!(held(&mut caught_up).len(), 0, "with the group caught up");

        // A read with nothing behind and the commit unmoved restarts the
        // count.
        let mut hold = Hold::default();
        let mut restarted = || {
            for _ in 0..10 {
                read(3, 0, 9, &mut hold);
            }
            read(3, 0, 3, &mut hold);
            for _ in 0..19 {
                read(3, 0, 9, &mut hold);
            }
        };
        assert_eq!(
            held(&mut restarted).len(),
            0,
            "restarted by a caught-up read"
        );

        // A log start at the end leaves a commit below it behind.
        let mut hold = Hold::default();
        let mut below_start = || {
            for _ in 0..20 {
                read(3, 9, 9, &mut hold);
            }
        };
        let lines = held(&mut below_start);
        assert_eq!(lines.len(), 1, "a commit below the log start holds");
        assert!(lines[0].contains("below the log start"), "{}", lines[0]);
    }

    /// Pins that the depth thread keeps its count across requests, so a held
    /// job's line reaches the log.
    #[test]
    fn the_depth_thread_counts_a_hold_across_requests() {
        let core = Arc::new(core(3));
        let offsets = Scripted::default()
            .topic("units", &[(0, Offset::Offset(3), 0, 9)])
            .topic("units-retry", &[(0, Offset::Invalid, 0, 0)]);
        let (requests, received) = mpsc::channel();
        let mut readings = Vec::new();
        for _ in 0..HOLD_READS {
            let (reporter, reading) = spate_core::feed::depth_reading();
            requests.send((DepthOf::Feed, reporter)).unwrap();
            readings.push(reading);
        }
        drop(requests);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            run(&core, &offsets, &received);
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("keeps the job open"), "{}", lines[0]);
    }

    /// Answers one request of `of` with `offsets` and returns the log starts
    /// the depth thread stored, in order.
    fn stored(core: &Arc<Core>, offsets: &dyn Offsets, of: DepthOf) -> Vec<(Tp, i64)> {
        let (requests, received) = mpsc::channel();
        let (reporter, _reading) = spate_core::feed::depth_reading();
        requests.send((of, reporter)).unwrap();
        drop(requests);
        run(core, offsets, &received);
        let mut stored: Vec<_> = core
            .lock()
            .log_starts
            .iter()
            .map(|(tp, start)| (tp.clone(), *start))
            .collect();
        stored.sort();
        stored
    }

    fn feed_offsets() -> Scripted {
        Scripted::default()
            .topic("units", &[(0, Offset::Offset(3), 2, 9)])
            .topic("units-retry", &[(0, Offset::Invalid, 1, 1)])
    }

    /// Pins that a read of the feed's lag stores each partition's log start
    /// for the consumer thread.
    #[test]
    fn a_feed_read_stores_its_log_starts() {
        let core = Arc::new(core(3));
        assert_eq!(
            stored(&core, &feed_offsets(), DepthOf::Feed),
            [
                (Tp::new(&Arc::from("units"), 0), 2),
                (Tp::new(&Arc::from("units-retry"), 0), 1),
            ]
        );
    }

    /// Pins that only an answered read of the feed's lag, on a feed still
    /// running, stores log starts.
    #[test]
    fn no_log_start_is_stored_from_another_read() {
        let dead = Scripted::default().topic("units-dead", &[(0, Offset::Invalid, 4, 4)]);
        let fresh = Arc::new(core(3));
        assert_eq!(
            stored(&fresh, &dead, DepthOf::DeadLetters),
            [],
            "dead letters"
        );

        let failed = Scripted {
            fail_listed: Some(FeedError::new(FeedErrorKind::Retryable, "listed")),
            ..feed_offsets()
        };
        let fresh = Arc::new(core(3));
        assert_eq!(stored(&fresh, &failed, DepthOf::Feed), [], "a failed read");

        let fresh = Arc::new(core(3));
        fresh.latch("rejected");
        assert_eq!(
            stored(&fresh, &feed_offsets(), DepthOf::Feed),
            [],
            "latched"
        );

        let fresh = Arc::new(core(3));
        let stopping = StopsOnList {
            offsets: feed_offsets(),
            core: &fresh,
        };
        assert_eq!(stored(&fresh, &stopping, DepthOf::Feed), [], "stopped");
    }

    /// Stops the feed while it lists offsets, so the stop lands mid-read.
    struct StopsOnList<'a> {
        offsets: Scripted,
        core: &'a Core,
    }

    impl Offsets for StopsOnList<'_> {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            self.offsets.partitions(topic)
        }
        fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            self.offsets.committed(partitions)
        }
        fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError> {
            super::super::stop(self.core);
            self.offsets.listed(partitions, at)
        }
    }

    /// Pins that a held job's line counts the other partitions behind.
    #[test]
    fn a_held_job_names_how_many_others_are_behind() {
        let offsets = Scripted::default()
            .topic(
                "work",
                &[(0, Offset::Offset(3), 0, 9), (1, Offset::Offset(1), 0, 2)],
            )
            .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let mut hold = Hold::default();
            for _ in 0..HOLD_READS {
                feed_depth(&offsets, &topics(), &mut hold).unwrap();
            }
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].contains("others=1"), "{}", lines[0]);
    }

    /// Pins which partition a held job's line names: the first one behind,
    /// past a caught-up partition, with its own end and commit.
    #[test]
    fn a_held_job_names_the_first_partition_behind() {
        let offsets = Scripted::default()
            .topic(
                "work",
                &[
                    (0, Offset::Offset(9), 0, 9),
                    (1, Offset::Offset(3), 0, 7),
                    (2, Offset::Offset(1), 0, 2),
                ],
            )
            .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let mut hold = Hold::default();
            for _ in 0..HOLD_READS {
                feed_depth(&offsets, &topics(), &mut hold).unwrap();
            }
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        for field in ["partition=1", "end=7", "committed=3", "others=1"] {
            assert!(lines[0].contains(field), "{field} in {}", lines[0]);
        }
    }

    /// Pins the read order: the partitions of the work and retry topics,
    /// then every committed offset in one request, before any log start or
    /// end offset. Reading ends first would let a unit move from the work
    /// topic to the retry topic between the two reads unseen.
    #[test]
    fn the_end_check_reads_committed_offsets_before_end_offsets() {
        let offsets = Scripted::default()
            .topic(
                "work",
                &[(0, Offset::Offset(3), 0, 3), (1, Offset::Offset(2), 0, 2)],
            )
            .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
        let depth = feed_depth(&offsets, &topics(), &mut Hold::default())
            .unwrap()
            .depth;
        assert!(depth.is_empty(), "{depth}");
        assert_eq!(
            offsets.calls(),
            vec![
                "partitions work",
                "partitions retry",
                "committed",
                "listed Beginning",
                "listed End"
            ]
        );
    }

    /// Pins the lag per partition, summed over the work and retry topics:
    /// lag on one partition only, on the retry topic only, and of exactly one.
    #[test]
    fn the_lag_is_summed_over_every_work_and_retry_partition() {
        let lag = |work1: i64, retry: i64| {
            let offsets = Scripted::default()
                .topic(
                    "work",
                    &[
                        (0, Offset::Offset(4), 0, 4),
                        (1, Offset::Offset(2), 0, 2 + work1),
                    ],
                )
                .topic("retry", &[(0, Offset::Offset(1), 0, 1 + retry)]);
            feed_depth(&offsets, &topics(), &mut Hold::default())
                .unwrap()
                .depth
                .visible
        };
        assert_eq!(lag(0, 0), 0);
        assert_eq!(lag(1, 0), 1);
        assert_eq!(lag(0, 1), 1);
        assert_eq!(lag(3, 2), 5);
    }

    /// Pins each committed-offset form: no commit reads from the log start,
    /// a commit at the end is drained, one short of it lags by one, a commit
    /// below the log start reads from the commit, and a stored or end marker
    /// fails the read.
    #[test]
    fn a_partition_drained_covers_every_offset_variant() {
        let read = |committed: Offset, start: i64, end: i64| {
            let offsets = Scripted::default()
                .topic("work", &[(0, committed, start, end)])
                .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
            feed_depth(&offsets, &topics(), &mut Hold::default())
        };
        assert_eq!(read(Offset::Invalid, 0, 0).unwrap().depth.visible, 0);
        assert_eq!(read(Offset::Invalid, 3, 5).unwrap().depth.visible, 2);
        assert_eq!(read(Offset::Offset(5), 0, 5).unwrap().depth.visible, 0);
        assert_eq!(read(Offset::Offset(4), 0, 5).unwrap().depth.visible, 1);
        assert_eq!(read(Offset::Offset(2), 4, 5).unwrap().depth.visible, 3);
        for other in [Offset::Stored, Offset::End, Offset::Beginning] {
            let e = read(other, 0, 5).unwrap_err();
            assert_eq!(e.kind(), FeedErrorKind::Retryable, "{other:?}");
        }
    }

    /// A partition whose commit is above its end, as after a truncation, reads
    /// from its log start, and reads as drained only once its log holds
    /// nothing. Regression for #1759.
    #[test]
    fn a_commit_above_the_end_offset_reads_from_the_log_start() {
        let read = |start: i64, end: i64| {
            let offsets = Scripted::default()
                .topic("work", &[(0, Offset::Offset(6), start, end)])
                .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
            feed_depth(&offsets, &topics(), &mut Hold::default())
                .unwrap()
                .depth
                .visible
        };
        assert_eq!(read(0, 5), 5);
        assert_eq!(read(2, 5), 3);
        assert_eq!(read(5, 5), 0, "an empty log");
    }

    /// A held job's line names the first partition whose commit is above its
    /// end, ahead of earlier partitions behind, with the group's commit and
    /// the truncation as the cause. Regression for #1759.
    #[test]
    fn a_held_job_names_a_commit_above_the_end() {
        let offsets = Scripted::default()
            .topic(
                "work",
                &[
                    (0, Offset::Offset(3), 0, 9),
                    (1, Offset::Offset(1), 0, 2),
                    (2, Offset::Offset(6), 0, 5),
                    (3, Offset::Offset(8), 0, 4),
                ],
            )
            .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            let mut hold = Hold::default();
            for _ in 0..HOLD_READS {
                feed_depth(&offsets, &topics(), &mut hold).unwrap();
            }
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        for field in [
            "partition=2",
            "end=5",
            "committed=6",
            "others=3",
            "truncated below the commit",
        ] {
            assert!(lines[0].contains(field), "{field} in {}", lines[0]);
        }
    }

    /// Pins that a partition with no commit whose records retention deleted
    /// reads as drained: its log start has reached its end.
    #[test]
    fn a_partition_with_no_commit_reads_as_its_log_start() {
        let offsets = Scripted::default()
            .topic("work", &[(0, Offset::Invalid, 7, 7)])
            .topic("retry", &[(0, Offset::Invalid, 0, 0)]);
        assert!(
            feed_depth(&offsets, &topics(), &mut Hold::default())
                .unwrap()
                .depth
                .is_empty()
        );
    }

    /// Pins that a failed committed or end read fails the depth read with
    /// its own class.
    #[test]
    fn an_element_error_fails_the_read() {
        let base = || {
            Scripted::default()
                .topic("work", &[(0, Offset::Offset(1), 0, 1)])
                .topic("retry", &[(0, Offset::Invalid, 0, 0)])
        };
        let mut offsets = base();
        offsets.fail_committed = Some(FeedError::new(FeedErrorKind::Fatal, "denied"));
        assert_eq!(
            feed_depth(&offsets, &topics(), &mut Hold::default())
                .unwrap_err()
                .kind(),
            FeedErrorKind::Fatal
        );
        let mut offsets = base();
        offsets.fail_listed = Some(FeedError::new(FeedErrorKind::Retryable, "timed out"));
        assert_eq!(
            feed_depth(&offsets, &topics(), &mut Hold::default())
                .unwrap_err()
                .kind(),
            FeedErrorKind::Retryable
        );
        assert_eq!(
            dead_letter_depth(&offsets, &topics()).unwrap_err().kind(),
            FeedErrorKind::Retryable
        );
    }

    /// Pins the dead-letter depth: the sum of the topic's end offsets, so any
    /// offset ever written there counts whatever its log start.
    #[test]
    fn a_dead_letter_end_offset_above_zero_reads_as_not_empty() {
        let read = |ends: &[(i32, i64, i64)]| {
            let partitions: Vec<_> = ends
                .iter()
                .map(|(p, start, end)| (*p, Offset::Invalid, *start, *end))
                .collect();
            dead_letter_depth(&Scripted::default().topic("dead", &partitions), &topics()).unwrap()
        };
        assert!(read(&[(0, 0, 0), (1, 0, 0)]).is_empty());
        assert_eq!(read(&[(0, 0, 0), (1, 0, 1)]).visible, 1);
        assert!(
            read(&[(0, 0, 1)]).what.contains("counted by end offset"),
            "the stalled error names what it counted"
        );
        assert_eq!(
            read(&[(0, 1, 1), (1, 2, 3)]).visible,
            4,
            "retention deleted them"
        );
    }

    /// Pins that an error the broker answers for one partition of a
    /// committed-offset read fails the read, naming the partition.
    #[test]
    fn a_partition_error_in_a_committed_read_fails_it() {
        let cluster = MockKafka::new();
        cluster.create_topic("work", 1, 1).expect("create topic");
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-partition-error"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let e = reads.committed(&[(Arc::from("work"), 9)]).unwrap_err();
        assert!(e.reason().contains("`work` partition 9"), "{e}");
        assert!(
            spate_core::error::find_source::<rdkafka::error::KafkaError>(&e).is_some(),
            "{e:?}"
        );
    }

    /// Pins that serving the depth client hands its queued events to the
    /// context: a statistics event, queued every 10 ms here, reaches it only
    /// through a serve.
    #[test]
    fn serving_the_depth_client_drains_its_events() {
        use rdkafka::consumer::Consumer as _;
        let cluster = MockKafka::new();
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-serve"),
                ("statistics.interval.ms", "10"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        spate_test::wait_until(HANG, "a statistics event reaches the context", || {
            reads.serve(SERVE_WAIT);
            reads.consumer.context().stats.lock().unwrap().is_some()
        });
    }

    /// A serve takes the client's events for the whole wait, where a poll
    /// with no wait returns after one log line and leaves an error queued
    /// behind it.
    #[test]
    fn a_serve_with_nothing_to_return_lasts_its_wait() {
        let cluster = MockKafka::new();
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-serve-wait"),
                ("statistics.interval.ms", "10"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let started = Stopwatch::start(&SystemClock);
        assert!(reads.serve(SERVE_WAIT).is_none());
        assert!(
            started.elapsed(&SystemClock) >= SERVE_WAIT,
            "{:?}",
            started.elapsed(&SystemClock)
        );
    }

    /// Pins the topics a whole-request failure names: each once, in the
    /// order the request lists them.
    #[test]
    fn a_request_names_each_of_its_topics_once() {
        let (work, retry): (Arc<str>, Arc<str>) = (Arc::from("units"), Arc::from("units-retry"));
        let partitions = [
            (Arc::clone(&work), 0),
            (Arc::clone(&retry), 0),
            (Arc::clone(&work), 1),
        ];
        assert_eq!(named(&partitions), "`units` and `units-retry`");
        assert_eq!(named(&partitions[..1]), "`units`");
    }

    /// Pins that a topic the cluster does not know fails the read, so a deleted
    /// topic never reads as drained, with an error [`unlisted`] recognizes.
    /// Regression for #1756.
    #[test]
    fn a_topic_the_cluster_does_not_know_fails_the_read() {
        use rdkafka::types::RDKafkaRespErr;
        let cluster = MockKafka::new();
        cluster.create_topic("dead", 1, 1).expect("create topic");
        cluster
            .topic_error(
                "dead",
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            )
            .unwrap();
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-unknown"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let e = reads.partitions(&Arc::from("dead")).unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Retryable, "{e}");
        assert!(e.reason().contains("`dead`"), "{e}");
        assert!(unlisted(&e).is_some(), "{e:?}");
    }

    /// A panic on the depth thread latches the feed, so the run fails where
    /// it would otherwise read a depth nothing answers. Regression for #1760.
    #[test]
    #[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
    fn a_panic_on_the_depth_thread_latches_the_feed() {
        struct Panics;
        impl Offsets for Panics {
            fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
                Ok(None)
            }

            fn partitions(&self, _: &Arc<str>) -> Result<Vec<i32>, FeedError> {
                panic!("scripted")
            }
            fn committed(&self, _: &[Partition]) -> Result<Vec<Offset>, FeedError> {
                unreachable!()
            }
            fn listed(&self, _: &[Partition], _: Offset) -> Result<Vec<i64>, FeedError> {
                unreachable!()
            }
        }
        let core = Arc::new(core(3));
        let (requests, received) = mpsc::channel();
        let (reporter, _reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        let thread = {
            let core = Arc::clone(&core);
            std::thread::spawn(move || run(&core, &Panics, &received))
        };
        assert!(thread.join().is_err(), "the read panics");
        let latched = core.lock().signal.latched().cloned().expect("latched");
        assert_eq!(latched.kind(), FeedErrorKind::Fatal);
        assert_eq!(latched.reason(), "the Kafka feed's depth thread panicked");
    }

    /// Pins that the depth thread reads nothing once the feed has stopped,
    /// and the reading it drops settles Retryable.
    #[test]
    fn a_stopped_feed_reads_no_depth() {
        let core = Arc::new(core(3));
        core.stop.store(true, Ordering::Release);
        let offsets = Scripted::default().topic("units-dead", &[(0, Offset::Invalid, 0, 0)]);
        let (requests, received) = mpsc::channel();
        let (reporter, mut reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &offsets, &received);
        assert!(offsets.calls().is_empty(), "{:?}", offsets.calls());
        let e = reading.try_outcome().unwrap().unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Retryable);
    }

    /// [`Scripted`] that stops the feed during request `at`.
    struct StopsAt {
        scripted: Scripted,
        core: Arc<Core>,
        at: usize,
        seen: AtomicUsize,
    }
    impl StopsAt {
        fn tick(&self) {
            if self.seen.fetch_add(1, Ordering::SeqCst) + 1 == self.at {
                self.core.stop.store(true, Ordering::Release);
            }
        }
    }
    impl Offsets for StopsAt {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            self.tick();
            self.scripted.partitions(topic)
        }
        fn committed(&self, partitions: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            self.tick();
            self.scripted.committed(partitions)
        }
        fn listed(&self, partitions: &[Partition], at: Offset) -> Result<Vec<i64>, FeedError> {
            self.tick();
            self.scripted.listed(partitions, at)
        }
    }

    /// Pins that a feed stopped during any request of a read, of the feed or
    /// of the dead letters, sends none of the requests after it. The read
    /// settles Retryable, and the feed's drop waits for one request at most.
    /// Regression for #1761.
    #[test]
    fn a_feed_stopped_at_any_request_of_a_read_sends_no_further_request() {
        for (of, requests_in_a_read) in [(DepthOf::Feed, 5), (DepthOf::DeadLetters, 2)] {
            for at in 1..requests_in_a_read {
                let core = Arc::new(core(3));
                let t = core.topics();
                let offsets = StopsAt {
                    scripted: Scripted::default()
                        .topic(&t.work, &[(0, Offset::Invalid, 0, 0)])
                        .topic(&t.retry, &[(0, Offset::Invalid, 0, 0)])
                        .topic(&t.dead_letter, &[(0, Offset::Invalid, 0, 0)]),
                    core: Arc::clone(&core),
                    at,
                    seen: AtomicUsize::new(0),
                };
                let (requests, received) = mpsc::channel();
                let (reporter, mut reading) = spate_core::feed::depth_reading();
                requests.send((of, reporter)).unwrap();
                drop(requests);
                run(&core, &offsets, &received);
                assert_eq!(
                    offsets.scripted.calls().len(),
                    at,
                    "{of:?} stopped at request {at}: {:?}",
                    offsets.scripted.calls()
                );
                let e = reading.try_outcome().unwrap().unwrap_err();
                assert_eq!(e.kind(), FeedErrorKind::Retryable);
                assert!(e.reason().contains("stopped during the read"), "{e}");
            }
        }
    }

    /// A feed connected on `cluster`, and the runtime its clients use.
    fn connected(cluster: &MockKafka) -> (KafkaFeed, tokio::runtime::Runtime) {
        for (topic, partitions) in [
            ("units", 1),
            ("units-retry", 1),
            ("units-dead", 1),
            ("units-attempts", 2),
        ] {
            cluster.create_topic(topic, partitions, 1).unwrap();
        }
        let section: spate_core::config::FeedSection = serde_yaml::from_str(
            "attempt_cap: 3\nkafka:\n  group_id: workers\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  attempt_topic: \
             units-attempts\n  statistics_interval: 0s\n",
        )
        .unwrap();
        let io = one_worker_runtime();
        let feed = KafkaFeed::connect_without_config_checks(
            crate::KafkaFeedConfig::from_section(&section).unwrap(),
            crate::KafkaStoreConfig::new(cluster.bootstrap_servers()),
            io.handle(),
        )
        .unwrap();
        (feed, io)
    }

    /// Pins that the depth thread has ended when a connected feed's drop
    /// returns: its share of the feed's core is gone. Regression for #1761.
    #[test]
    fn the_depth_thread_ends_before_the_feed_s_drop_returns() {
        let cluster = MockKafka::new();
        let (feed, _io) = connected(&cluster);
        let core = Arc::clone(&feed.core);
        drop(feed);
        assert_eq!(
            Arc::strong_count(&core),
            1,
            "the depth thread outlives the feed's drop"
        );
    }

    /// Pins that the feed's drop joins the depth thread while a request of
    /// its read is in flight: the coordinator holds the thread's OffsetFetch
    /// reply past the request's bound, and the thread's share of the core is
    /// gone when the drop returns. The read failing on its committed offsets
    /// shows the held request was the depth thread's.
    /// `a_feed_stopped_at_any_request_of_a_read_sends_no_further_request`
    /// pins that a stopped read sends nothing more. Regression for #1761.
    #[test]
    fn the_drop_waits_for_a_depth_request_in_flight() {
        use crate::testutil::assert_returns;
        use rdkafka::types::RDKafkaApiKey;
        use spate_core::feed::Feed as _;
        use spate_test::{HANG, wait_until};
        let cluster = MockKafka::new();
        cluster.track_requests();
        // With no group, the depth thread sends the only OffsetFetch.
        cluster.refuse_joins();
        let (feed, _io) = connected(&cluster);
        cluster.hold_next_reply(1, RDKafkaApiKey::OffsetFetch, 2 * REQUEST_BOUND);
        let mut reading = feed.read_depth(DepthOf::Feed).expect("a reading");
        wait_until(HANG, "the depth thread's OffsetFetch", || {
            cluster.received(RDKafkaApiKey::OffsetFetch) >= 1
        });
        let core = Arc::clone(&feed.core);
        let handle = cluster.native() as usize;
        assert_returns(handle, HANG, "the feed's drop", move || drop(feed));
        assert_eq!(
            Arc::strong_count(&core),
            1,
            "the depth thread outlives the feed's drop"
        );
        let e = reading
            .try_outcome()
            .expect("the read settled")
            .expect_err("the read failed on its held request");
        assert!(
            e.reason().contains("reading the group's committed offsets"),
            "{e}"
        );
    }

    /// A client whose every serve reports a rejection, and whose reads
    /// succeed.
    struct Rejected;

    impl Offsets for Rejected {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, _: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            Ok(Vec::new())
        }
        fn committed(&self, _: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            Ok(Vec::new())
        }
        fn listed(&self, _: &[Partition], _: Offset) -> Result<Vec<i64>, FeedError> {
            Ok(Vec::new())
        }
        fn serve(&self, _: Duration) -> Option<FeedError> {
            Some(FeedError::new(
                FeedErrorKind::Fatal,
                "the depth reader's poll: certificate verify failed",
            ))
        }
    }

    /// A rejection only the depth client meets fails the read that follows
    /// it, where the read's own requests succeeded, and latches the feed.
    /// Regression for #1757.
    #[test]
    fn a_rejection_the_depth_client_reports_fails_the_read_after_it() {
        let core = Arc::new(core(3));
        let (requests, received) = mpsc::channel();
        let (reporter, mut reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &Rejected, &received);
        let e = reading.try_outcome().unwrap().unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
        assert!(e.reason().contains("certificate verify failed"), "{e}");
        assert!(core.latched());
    }

    /// Records the wait of each serve.
    #[derive(Default)]
    struct Waits(Mutex<Vec<Duration>>);

    impl Offsets for Waits {
        fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            Ok(None)
        }

        fn partitions(&self, _: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            Ok(Vec::new())
        }
        fn committed(&self, _: &[Partition]) -> Result<Vec<Offset>, FeedError> {
            Ok(Vec::new())
        }
        fn listed(&self, _: &[Partition], _: Offset) -> Result<Vec<i64>, FeedError> {
            Ok(Vec::new())
        }
        fn serve(&self, wait: Duration) -> Option<FeedError> {
            self.0.lock().unwrap().push(wait);
            None
        }
    }

    /// The serve after a read waits, so it takes a rejection queued behind
    /// the client's log lines.
    #[test]
    fn the_serve_after_a_read_waits() {
        let core = Arc::new(core(3));
        let waits = Waits::default();
        let (requests, received) = mpsc::channel();
        let (reporter, _reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &waits, &received);
        assert_eq!(*waits.0.lock().unwrap(), [SERVE_WAIT]);
    }

    /// A serve goes on past an error retrying can fix and returns the
    /// rejection behind it.
    #[test]
    fn a_serve_returns_a_rejection_behind_a_retryable_error() {
        let mut queued = vec![
            (
                ErrorClass::Fatal,
                FeedError::new(FeedErrorKind::Fatal, "login refused"),
            ),
            (
                ErrorClass::Retryable,
                FeedError::new(FeedErrorKind::Fatal, "all brokers down"),
            ),
        ];
        let e = first_fatal(Duration::ZERO, |_| queued.pop()).expect("the rejection");
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
        assert_eq!(e.reason(), "login refused");
        assert!(queued.is_empty());
    }

    /// A rejection the depth client reports between requests latches the
    /// feed with no read asked for.
    #[test]
    fn a_rejection_the_idle_depth_client_reports_latches_the_feed() {
        let core = Arc::new(core(3));
        let (requests, received) = mpsc::channel::<(DepthOf, DepthReporter)>();
        std::thread::scope(|s| {
            let core = &core;
            s.spawn(move || run(core, &Rejected, &received));
            spate_test::wait_until(HANG, "the feed latches", || core.latched());
            drop(requests);
        });
        let latched = core.lock().signal.latched().cloned().expect("latched");
        assert!(
            latched.reason().contains("certificate verify failed"),
            "{latched}"
        );
    }

    /// The depth client's serve returns a broker's refused SASL login as
    /// Fatal, with the broker's text.
    #[cfg(feature = "tls")]
    #[test]
    fn serving_the_depth_client_returns_a_refused_login() {
        let brokers = crate::testutil::refuses_sasl_login().to_string();
        let consumer = raw(
            &[
                ("bootstrap.servers", &brokers),
                ("group.id", "depth-rejected"),
                ("security.protocol", "sasl_plaintext"),
                ("sasl.mechanism", "PLAIN"),
                ("sasl.username", "u"),
                ("sasl.password", "wrong"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let mut rejected = None;
        spate_test::wait_until(HANG, "the serve returns the rejection", || {
            rejected = reads.serve(SERVE_WAIT);
            rejected.is_some()
        });
        let e = rejected.expect("a rejection");
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
        assert!(e.reason().contains("Authentication failed"), "{e}");
        assert!(
            spate_core::error::find_source::<rdkafka::error::KafkaError>(&e).is_some(),
            "{e:?}"
        );
    }

    /// The depth client's serve returns a broker certificate the client
    /// cannot verify as Fatal, which takes the error callback's text.
    #[cfg(feature = "tls")]
    #[test]
    fn serving_the_depth_client_returns_a_rejected_certificate() {
        let server = spate_test_support::TestCa::new("depth-server-ca");
        let other = spate_test_support::TestCa::new("depth-other-ca");
        let dir = tempfile::tempdir().unwrap();
        let ca = other.write(dir.path()).display().to_string();
        let io = one_worker_runtime();
        let addr = io
            .block_on(spate_test_support::serve_tls(
                server.server_config(None),
                |_| async {},
            ))
            .to_string();
        let consumer = raw(
            &[
                ("bootstrap.servers", &addr),
                ("group.id", "depth-rejected-tls"),
                ("security.protocol", "ssl"),
                ("ssl.ca.location", &ca),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let mut rejected = None;
        spate_test::wait_until(HANG, "the serve returns the rejection", || {
            rejected = reads.serve(SERVE_WAIT);
            rejected.is_some()
        });
        let e = rejected.expect("a rejection");
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
        assert!(e.reason().contains("certificate verify failed"), "{e}");
    }

    /// Pins that a feed which has latched a Fatal error answers a depth read
    /// with that error, whatever the offsets read.
    #[test]
    fn a_latched_feed_answers_a_depth_read_with_its_error() {
        let core = Arc::new(core(3));
        core.latch("the broker rejected the credential");
        let offsets = Scripted::default().topic("units-dead", &[(0, Offset::Invalid, 0, 0)]);
        let (requests, received) = mpsc::channel();
        let (reporter, mut reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &offsets, &received);
        let e = reading.try_outcome().unwrap().unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal);
        assert!(e.reason().contains("rejected the credential"), "{e}");
    }

    /// Pins the reads through a consumer outside the group against the
    /// MockCluster: every partition of a two-partition topic, end offsets per
    /// partition, no commit reading as invalid, and a read of a partition the
    /// topic lacks failing, naming the kind of read.
    #[test]
    fn the_brokers_read_each_partition_of_a_topic() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};
        let cluster = MockKafka::new();
        cluster.create_topic("work", 2, 1).expect("create topic");
        let brokers = cluster.bootstrap_servers();
        let producer: BaseProducer<SpateContext<()>> = raw(&[("bootstrap.servers", &brokers)], ());
        for _ in 0..3 {
            producer
                .send(
                    BaseRecord::<[u8], [u8]>::to("work")
                        .partition(1)
                        .payload(b"x"),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let consumer = raw(
            &[("bootstrap.servers", &brokers), ("group.id", "depth-test")],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let work: Arc<str> = Arc::from("work");
        assert_eq!(reads.partitions(&work).unwrap(), vec![0, 1]);
        let both = [(Arc::clone(&work), 0), (Arc::clone(&work), 1)];
        assert_eq!(reads.listed(&both, Offset::End).unwrap(), vec![0, 3]);
        assert_eq!(reads.listed(&both, Offset::Beginning).unwrap(), vec![0, 0]);
        assert_eq!(
            reads.committed(&both).unwrap(),
            vec![Offset::Invalid, Offset::Invalid]
        );
        let missing = [(Arc::clone(&work), 9)];
        let e = reads.listed(&missing, Offset::Beginning).unwrap_err();
        assert!(e.reason().contains("reading log start offsets"), "{e}");
        let e = reads.listed(&missing, Offset::End).unwrap_err();
        assert!(e.reason().contains("reading end offsets"), "{e}");
    }

    /// Pins the error class of a failed offset request: an authorization
    /// failure is fatal, a timeout retryable.
    #[test]
    fn an_authorization_failure_is_fatal() {
        for code in [
            RDKafkaErrorCode::GroupAuthorizationFailed,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::ClusterAuthorizationFailed,
        ] {
            assert_eq!(
                classify_read(&KafkaError::MetadataFetch(code)),
                FeedErrorKind::Fatal,
                "{code:?}"
            );
        }
        assert_eq!(
            classify_read(&KafkaError::MetadataFetch(
                RDKafkaErrorCode::RequestTimedOut
            )),
            FeedErrorKind::Retryable
        );
    }

    /// Pins the class of an authorization failure a broker answers to the
    /// committed and end offset reads: both are Fatal.
    #[test]
    fn a_broker_refusing_an_offset_read_on_authorization_fails_it_as_fatal() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.create_topic("work", 1, 1).expect("create topic");
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-denied"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let one = [(Arc::from("work"), 0)];
        cluster.request_errors(
            RDKafkaApiKey::OffsetFetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
        );
        let e = reads.committed(&one).unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
        cluster.request_errors(
            RDKafkaApiKey::ListOffsets,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED],
        );
        let e = reads.listed(&one, Offset::End).unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{e}");
    }

    /// A read classes its failure by the crate's table of consumer codes: a
    /// code no retry clears is fatal. An unknown topic or partition is
    /// retried, because a broker answers so for a topic it has not learned of
    /// and for a partition just added. Regression for #1756 and #3219.
    #[test]
    fn a_read_classes_its_failure_by_the_consumer_table() {
        use FeedErrorKind::{Fatal, Retryable};
        for (code, kind) in [
            (RDKafkaErrorCode::UnknownTopicOrPartition, Retryable),
            (RDKafkaErrorCode::Authentication, Fatal),
            (RDKafkaErrorCode::SaslAuthenticationFailed, Fatal),
            (RDKafkaErrorCode::InvalidTopic, Fatal),
            (RDKafkaErrorCode::LeaderNotAvailable, Retryable),
        ] {
            let e = KafkaError::MetadataFetch(code);
            assert_eq!(classify_read(&e), kind, "{code:?}");
        }
        let no_code = KafkaError::Subscription("no code".into());
        assert_eq!(classify_read(&no_code), Retryable);
    }

    /// Pins that an offset read a broker answers `UnknownTopicOrPartition`
    /// is retried: Redpanda answers it for a partition just added to a topic.
    /// Regression for #1756.
    #[test]
    fn an_offset_read_answered_unknown_partition_is_retried() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let cluster = MockKafka::new();
        cluster.create_topic("work", 1, 1).expect("create topic");
        let consumer = raw(
            &[
                ("bootstrap.servers", &cluster.bootstrap_servers()),
                ("group.id", "depth-added"),
            ],
            SourceHooks::default(),
        );
        let reads = Brokers::new(consumer, "workers");
        let one = [(Arc::from("work"), 0)];
        cluster.request_errors(
            RDKafkaApiKey::ListOffsets,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART],
        );
        let e = reads.listed(&one, Offset::End).unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Retryable, "{e}");
    }

    /// Pins that only a refused group read is Fatal. A broker that cannot
    /// describe groups must not stop a feed that reads its units.
    #[test]
    fn only_a_refused_group_read_is_fatal() {
        let kind = |code| group_error(&KafkaError::GroupListFetch(code)).kind();
        assert_eq!(
            kind(RDKafkaErrorCode::GroupAuthorizationFailed),
            FeedErrorKind::Fatal
        );
        for code in [
            RDKafkaErrorCode::UnsupportedVersion,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::CoordinatorNotAvailable,
        ] {
            assert_eq!(kind(code), FeedErrorKind::Retryable, "{code:?}");
        }
    }

    const UNKNOWN: RDKafkaErrorCode = RDKafkaErrorCode::UnknownTopicOrPartition;

    /// A core on `clock` that was told a topic is unknown.
    fn suspecting(clock: &Arc<TestClock>) -> Core {
        let core = core_on(3, Arc::clone(clock));
        report(&core);
        assert!(core.lock().missing.is_some());
        core
    }

    /// Report the work topic unknown, as a reader does.
    fn report(core: &Core) {
        core.unknown_topic(
            topic_error("units", &KafkaError::MetadataFetch(UNKNOWN)),
            &[],
        );
    }

    const LISTINGS: [&str; 3] = [
        "partitions units",
        "partitions units-retry",
        "partitions units-attempts",
    ];

    /// Pins when the cluster is asked again: with nothing reported or a
    /// nanosecond before [`TOPIC_WAIT`] it is not, and at it the work, retry
    /// and attempt topics are each read. All three listed clears the report,
    /// and a later one waits [`TOPIC_WAIT`] of its own.
    #[test]
    fn an_unknown_topic_is_asked_about_again_after_the_wait() {
        let clock = TestClock::frozen();
        let core = core_on(3, Arc::clone(&clock));
        let offsets = Scripted::listing(&core);
        clock.advance(TOPIC_WAIT);
        settle_missing(&core, &offsets);
        assert!(offsets.calls().is_empty(), "nothing was reported");
        for round in 1..=2 {
            let before = offsets.calls().len();
            report(&core);
            clock.advance(TOPIC_WAIT - Duration::from_nanos(1));
            settle_missing(&core, &offsets);
            assert_eq!(offsets.calls().len(), before, "round {round}, too early");
            // A repeat does not put the check off.
            report(&core);
            clock.advance(Duration::from_nanos(1));
            settle_missing(&core, &offsets);
            assert_eq!(offsets.calls()[before..], LISTINGS, "round {round}");
            assert!(core.lock().missing.is_none(), "round {round}");
        }
        assert!(!core.latched());
    }

    /// Pins that each of the three topics stops the feed when it is still
    /// unknown after the wait, naming that topic, and that the cluster is not
    /// asked again after that.
    #[test]
    fn a_topic_still_unknown_after_the_wait_stops_the_feed() {
        for topic in ["units", "units-retry", "units-attempts"] {
            let clock = TestClock::frozen();
            let core = suspecting(&clock);
            let offsets = Scripted::listing(&core);
            offsets.answer(topic, Some(UNKNOWN));
            clock.advance(TOPIC_WAIT);
            settle_missing(&core, &offsets);
            let stopped = core.lock().signal.latched().cloned().expect(topic);
            assert_eq!(
                stopped.reason(),
                format!("reading the partitions of `{topic}`")
            );
            let asked = offsets.calls().len();
            settle_missing(&core, &offsets);
            assert_eq!(offsets.calls().len(), asked, "{topic}");
        }
    }

    /// Pins that a check whose read fails for another reason reads no further
    /// topic and decides nothing, and that the next one settles it.
    #[test]
    fn a_check_that_times_out_is_made_again() {
        let clock = TestClock::frozen();
        let core = suspecting(&clock);
        let offsets = Scripted::listing(&core);
        offsets.answer("units", Some(RDKafkaErrorCode::OperationTimedOut));
        clock.advance(TOPIC_WAIT);
        settle_missing(&core, &offsets);
        assert_eq!(offsets.calls(), LISTINGS[..1]);
        assert!(core.lock().missing.is_some() && !core.latched());

        offsets.answer("units", None);
        settle_missing(&core, &offsets);
        assert_eq!(offsets.calls()[1..], LISTINGS);
        assert!(core.lock().missing.is_none() && !core.latched());
    }

    /// Pins that a feed stopped during a check's first read sends no second
    /// one, so its drop waits for one request at most.
    #[test]
    fn a_feed_stopped_during_a_check_reads_no_further_topic() {
        let clock = TestClock::frozen();
        let core = Arc::new(suspecting(&clock));
        let offsets = StopsAt {
            scripted: Scripted::listing(&core),
            core: Arc::clone(&core),
            at: 1,
            seen: AtomicUsize::new(0),
        };
        clock.advance(TOPIC_WAIT);
        settle_missing(&core, &ForFeed::new(&offsets, &core));
        assert_eq!(offsets.scripted.calls(), LISTINGS[..1]);
        assert!(!core.latched());
    }

    /// Pins that a check does not stop a feed that is already stopping, which
    /// would lose its last commit.
    #[test]
    fn a_check_does_not_stop_a_stopping_feed() {
        let clock = TestClock::frozen();
        let core = suspecting(&clock);
        core.lock().stopping = true;
        let offsets = Scripted::listing(&core);
        offsets.answer("units", Some(UNKNOWN));
        clock.advance(TOPIC_WAIT);
        settle_missing(&core, &offsets);
        assert_eq!(offsets.calls(), LISTINGS[..1]);
        assert!(!core.latched());
    }

    /// Pins that `run` checks after a depth request too, so requests that
    /// follow one another do not put the check off.
    #[test]
    fn a_check_follows_a_depth_request() {
        let clock = TestClock::frozen();
        let core = Arc::new(suspecting(&clock));
        let offsets = Scripted::listing(&core);
        clock.advance(TOPIC_WAIT);
        let (requests, received) = mpsc::channel();
        let (reporter, mut reading) = spate_core::feed::depth_reading();
        requests.send((DepthOf::DeadLetters, reporter)).unwrap();
        drop(requests);
        run(&core, &offsets, &received);
        assert!(reading.try_outcome().unwrap().unwrap().is_empty());
        assert!(core.lock().missing.is_none());
        assert_eq!(offsets.calls()[2..], LISTINGS);
    }

    /// Pins that ten reports of an unknown topic log one warning that names
    /// the topic, and that finding it listed logs one line.
    #[test]
    fn a_reported_topic_is_logged_once_until_it_is_settled() {
        let clock = TestClock::frozen();
        let core = core_on(3, Arc::clone(&clock));
        let offsets = Scripted::listing(&core);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            for _ in 0..10 {
                report(&core);
            }
            clock.advance(TOPIC_WAIT);
            settle_missing(&core, &offsets);
        });
        assert_eq!(lines.len(), 2, "{lines:#?}");
        assert!(
            lines[0].contains("WARN") && lines[0].contains("`units`"),
            "{lines:#?}"
        );
        assert!(
            lines[1].contains("INFO") && lines[1].contains("lists the feed's topics"),
            "{lines:#?}"
        );
    }

    /// Pins that a depth read told the work or the retry topic is unknown
    /// fails Retryable and reports it. Regression for #3219.
    #[test]
    fn a_depth_read_reports_an_unknown_topic() {
        for topic in ["units", "units-retry"] {
            let core = core(3);
            let scripted = Scripted::listing(&core);
            scripted.answer(topic, Some(UNKNOWN));
            let offsets = ForFeed::new(&scripted, &core);
            let e = feed_depth(&offsets, core.topics(), &mut Hold::default()).unwrap_err();
            assert_eq!(e.kind(), FeedErrorKind::Retryable, "{topic}");
            assert!(core.lock().missing.is_some(), "{topic}");
            assert!(!core.latched(), "{topic}");
        }
    }

    /// Pins how an unknown dead-letter topic fails its depth read: Retryable
    /// until [`TOPIC_WAIT`] after the first such answer, then Fatal, and from
    /// the start again once the topic was listed. Neither a read that fails
    /// for another reason nor one of the feed's own topics restarts the wait. It is never reported, because
    /// a continuous run goes on without the topic. Regression for #1756 and
    /// #3219.
    #[test]
    fn an_unknown_dead_letter_topic_fails_its_read_for_good_after_the_wait() {
        use FeedErrorKind::{Fatal, Retryable};
        let clock = TestClock::frozen();
        let core = core_on(3, Arc::clone(&clock));
        let scripted = Scripted::listing(&core);
        let offsets = ForFeed::new(&scripted, &core);
        let read = |code| {
            scripted.answer("units-dead", code);
            dead_letter_depth(&offsets, core.topics())
        };
        let unknown = || read(Some(UNKNOWN)).unwrap_err();
        for round in 1..=2 {
            assert_eq!(unknown().kind(), Retryable, "round {round}");
            feed_depth(&offsets, core.topics(), &mut Hold::default()).unwrap();
            clock.advance(TOPIC_WAIT - Duration::from_nanos(1));
            assert_eq!(unknown().kind(), Retryable, "round {round}");
            let timed_out = read(Some(RDKafkaErrorCode::OperationTimedOut)).unwrap_err();
            assert_eq!(timed_out.kind(), Retryable, "round {round}");
            clock.advance(Duration::from_nanos(1));
            let gone = unknown();
            assert_eq!(gone.kind(), Fatal, "round {round}");
            assert_eq!(gone.reason(), "reading the partitions of `units-dead`");
            assert!(unlisted(&gone).is_some(), "{gone:?}");
            assert!(read(None).unwrap().is_empty());
        }
        assert!(core.lock().missing.is_none());
        assert!(!core.latched());
    }
}
