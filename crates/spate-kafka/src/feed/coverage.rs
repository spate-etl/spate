//! The feed's check that its group gave every partition of the work and
//! retry topics an owner, and the repair when it did not.
//!
//! Each broker learns of a new topic on its own. The group's leader can work
//! out an assignment from a broker that does not know one of the topics yet,
//! and the group then settles with partitions that no member owns. librdkafka
//! does not compare what the leader assigned from with what the cluster lists
//! later, so it never joins again on its own.
//!
//! The depth thread asks the group who owns each partition, [`FIRST_WAIT`]
//! after an assignment. The wait doubles after each check that does not find
//! an owner for every partition, up to [`LONGEST_WAIT`]. On a gap, one worker leaves the group and joins it
//! again, and the leave makes the group assign again. Joining again without
//! the leave would not: a group rebalances on a repeated join only when it
//! comes from the leader. The worker with the lowest member id acts, so the
//! group rebalances once. If that worker does not act, as one on an older
//! version does not, every worker acts at the next check.
//!
//! This can go once the client's leader joins again when the topics it
//! assigned from have changed.

use super::depth::{Offsets, Partition};
use super::{Core, Topics};
use spate_core::error::capped_list;
use spate_core::feed::{FeedError, FeedErrorKind};
use spate_core::hash::FastSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long after an assignment its check runs, when the last check found an
/// owner for every partition. A group that rebalances again right after an
/// assignment is steady by then.
const FIRST_WAIT: Duration = Duration::from_secs(5);

/// The longest wait before a check.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// How many assignments in a row may leave a gap before the feed stops on
/// the next. A repair assigns each worker once, also when every worker leaves,
/// so it uses one attempt of every unit in progress. Five stay under
/// [`DEFAULT_ATTEMPT_CAP`](spate_core::feed::DEFAULT_ATTEMPT_CAP).
const REPAIRS: u32 = 5;

/// How many partitions the error that stops the feed names.
const NAMED: usize = 10;

/// What the checks since the last full ownership found.
#[derive(Debug)]
pub(crate) struct Coverage {
    /// When the next check is due, or `None` while nothing is to be checked.
    check_at: Option<Instant>,
    wait: Duration,
    /// This worker's member id under the current assignment.
    member: Option<String>,
    /// How many assignments in a row had a gap.
    gaps: u32,
    /// The tracker generation the last of them was counted under.
    counted: Option<u64>,
    /// The tracker generation a repair was asked for.
    repair: Option<u64>,
}

impl Default for Coverage {
    fn default() -> Self {
        Coverage {
            check_at: None,
            wait: FIRST_WAIT,
            member: None,
            gaps: 0,
            counted: None,
            repair: None,
        }
    }
}

/// What a gap comes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Gap {
    /// The first check of this assignment to find it, and how many
    /// assignments in a row have had one.
    Counted(u32),
    /// An earlier check of this assignment found it too.
    Still,
    /// Every repair was made.
    Last,
}

impl Coverage {
    /// An assignment was accepted at `now`, with this worker as `member`.
    pub(crate) fn assigned(&mut self, now: Instant, member: Option<String>) {
        self.check_at = now.checked_add(self.wait);
        self.member = member;
    }

    /// The assignment was given up, so there is nothing to check.
    pub(crate) fn revoked(&mut self) {
        self.check_at = None;
    }

    /// Take the repair asked for. `true` when it was asked for under
    /// `generation`, the tracker's current one.
    pub(crate) fn take_repair(&mut self, generation: u64) -> bool {
        self.repair.take() == Some(generation)
    }

    /// Ask for a repair under `generation`, as a check that finds a gap does.
    #[cfg(test)]
    pub(crate) fn ask(&mut self, generation: u64) {
        self.repair = Some(generation);
    }

    /// This worker's member id, as the last assignment recorded it.
    #[cfg(test)]
    pub(crate) fn member(&self) -> Option<&str> {
        self.member.as_deref()
    }

    /// When the next check is due.
    #[cfg(test)]
    pub(crate) fn check_at(&self) -> Option<Instant> {
        self.check_at
    }

    fn due(&self, now: Instant) -> bool {
        self.check_at.is_some_and(|at| now >= at)
    }

    /// Check again after a wait twice as long.
    fn again(&mut self, now: Instant) {
        self.wait = (self.wait * 2).min(LONGEST_WAIT);
        self.check_at = now.checked_add(self.wait);
    }

    /// Every partition has an owner. Returns whether there was a gap before.
    fn full(&mut self) -> bool {
        let closed = self.gaps > 0;
        *self = Coverage::default();
        closed
    }

    /// The assignment of `generation` left a gap, in a group where `lowest`
    /// is the lowest member id.
    fn gap(&mut self, now: Instant, generation: u64, lowest: Option<&str>) -> Gap {
        let found = if self.counted == Some(generation) {
            self.repair = Some(generation);
            Gap::Still
        } else if self.gaps == REPAIRS {
            return Gap::Last;
        } else {
            self.gaps += 1;
            self.counted = Some(generation);
            if lowest.is_some() && self.member.as_deref() == lowest {
                self.repair = Some(generation);
            }
            Gap::Counted(self.gaps)
        };
        self.again(now);
        found
    }
}

/// What one check read.
enum Read {
    /// The partitions that have no owner, and the group's lowest member id.
    Unowned(Vec<Partition>, Option<String>),
    /// The cluster or the group gave no answer to go by.
    Unknown(Option<FeedError>),
    /// The group refused the read.
    Refused(FeedError),
}

/// The partitions of the work and retry topics that no member owns.
fn read(offsets: &dyn Offsets, topics: &Topics) -> Read {
    let mut listed: Vec<Partition> = Vec::new();
    for topic in [&topics.work, &topics.retry] {
        match offsets.partitions(topic) {
            Ok(partitions) => listed.extend(partitions.into_iter().map(|p| (Arc::clone(topic), p))),
            Err(e) => return Read::Unknown(Some(e)),
        }
    }
    match offsets.owners(&[&topics.work, &topics.retry]) {
        Ok(Some(owners)) => {
            let owned: FastSet<Partition> = owners.partitions.into_iter().collect();
            listed.retain(|p| !owned.contains(p));
            Read::Unowned(listed, owners.lowest)
        }
        Ok(None) => Read::Unknown(None),
        Err(e) if e.kind() == FeedErrorKind::Fatal => Read::Refused(e),
        Err(e) => Read::Unknown(Some(e)),
    }
}

/// Once a check is due, ask the group who owns each partition, and ask for a
/// repair or stop the feed when one has no owner. Called on the depth thread.
///
/// A check that gets no answer never stops the feed: a topic it cannot read
/// is for the group member to report.
pub(crate) fn check(core: &Core, offsets: &dyn Offsets) {
    let generation = {
        let st = core.lock();
        let idle = st.stopping || st.signal.latched().is_some();
        if idle || !st.coverage.due(core.clock().now()) {
            return;
        }
        st.tracker.generation()
    };
    let read = read(offsets, core.topics());
    let now = core.clock().now();
    let mut st = core.lock();
    if st.tracker.generation() != generation {
        // The next assignment sets a check of its own.
        return;
    }
    match read {
        Read::Unowned(unowned, _) if unowned.is_empty() => {
            let closed = st.coverage.full();
            drop(st);
            if closed {
                tracing::info!("every partition of the Kafka feed has an owner again");
            } else {
                tracing::debug!("every partition of the Kafka feed has an owner");
            }
        }
        Read::Unowned(unowned, lowest) => {
            let gap = st.coverage.gap(now, generation, lowest.as_deref());
            drop(st);
            let (topic, partition) = &unowned[0];
            match gap {
                Gap::Counted(gaps) => tracing::warn!(
                    unowned = unowned.len(),
                    %topic,
                    partition,
                    repair = gaps,
                    of = REPAIRS,
                    "the group left partitions of the Kafka feed without an owner; a worker \
                     leaves the group and joins again, so that the group assigns them"
                ),
                Gap::Still => tracing::debug!(
                    unowned = unowned.len(),
                    "the group has not assigned again; every worker leaves it and joins again"
                ),
                Gap::Last => core.latch_running(still_unowned(&unowned)),
            }
        }
        Read::Unknown(error) => {
            st.coverage.again(now);
            drop(st);
            tracing::debug!(
                error = error.map(|e| spate_core::error::chain(&e).to_string()),
                "the Kafka feed cannot tell yet whether every partition has an owner"
            );
        }
        Read::Refused(error) => {
            drop(st);
            core.latch_running(error);
        }
    }
}

/// The error that stops a feed whose group leaves `unowned` after every
/// repair.
fn still_unowned(unowned: &[Partition]) -> FeedError {
    let names = capped_list(
        unowned
            .iter()
            .map(|(topic, partition)| format!("`{topic}` partition {partition}")),
        NAMED,
    );
    FeedError::new(
        FeedErrorKind::Fatal,
        format!(
            "the group left partitions without an owner {REPAIRS} times in a row, and joining it \
             again did not help: {names}. No worker reads the units on them"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Owners;
    use crate::feed::tests::core_on;
    use crate::feed::{depth, inflight::Tp};
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    use spate_core::clock::TestClock;
    use std::sync::Mutex;
    use std::sync::mpsc;

    const WORK: &str = "units";
    const RETRY: &str = "units-retry";
    /// This worker's member id, and one below and one above it.
    const ME: &str = "m-5";
    const LOWER: &str = "m-1";
    const HIGHER: &str = "m-9";

    /// A cluster that lists one partition of each topic, and a group that
    /// answers `owners`.
    struct Group<'a> {
        unlisted: Option<(&'static str, FeedError)>,
        owners: Result<Option<Owners>, FeedError>,
        calls: Mutex<Vec<String>>,
        /// Called after each answer with the count so far.
        after: Box<dyn Fn(usize) + Sync + 'a>,
    }

    impl Group<'_> {
        fn of(owned: &[&str], lowest: &str) -> Self {
            Group::answering(Ok(Some(Owners {
                partitions: owned.iter().map(|t| (Arc::from(*t), 0)).collect(),
                lowest: Some(lowest.to_owned()),
            })))
        }

        fn answering(owners: Result<Option<Owners>, FeedError>) -> Self {
            Group {
                unlisted: None,
                owners,
                calls: Mutex::default(),
                after: Box::new(|_| {}),
            }
        }

        fn called(&self, call: String) {
            let count = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(call);
                calls.len()
            };
            (self.after)(count);
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl Offsets for Group<'_> {
        fn partitions(&self, topic: &Arc<str>) -> Result<Vec<i32>, FeedError> {
            self.called(topic.to_string());
            match &self.unlisted {
                Some((unlisted, e)) if *unlisted == &**topic => Err(e.clone()),
                _ => Ok(vec![0]),
            }
        }
        fn committed(&self, _: &[Partition]) -> Result<Vec<rdkafka::Offset>, FeedError> {
            unreachable!("a check reads no offset")
        }
        fn listed(&self, _: &[Partition], _: rdkafka::Offset) -> Result<Vec<i64>, FeedError> {
            unreachable!("a check reads no offset")
        }
        fn owners(&self, topics: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
            let names: Vec<&str> = topics.iter().map(|t| &***t).collect();
            self.called(format!("owners of {}", names.join(" and ")));
            self.owners.clone()
        }
    }

    fn error(kind: FeedErrorKind) -> FeedError {
        FeedError::new(kind, "scripted")
    }

    /// Accept an assignment of `owned` at the clock's now, as member [`ME`].
    fn assign(core: &Core, owned: &[&str]) {
        let mut st = core.lock();
        st.tracker
            .assign(owned.iter().map(|t| Tp::new(&Arc::from(*t), 0)));
        st.coverage
            .assigned(core.clock().now(), Some(ME.to_owned()));
    }

    /// A feed assigned `owned`, on its clock.
    fn assigned(owned: &[&str]) -> (Arc<Core>, Arc<TestClock>) {
        let clock = TestClock::frozen();
        let core = Arc::new(core_on(3, Arc::clone(&clock)));
        assign(&core, owned);
        (core, clock)
    }

    /// Whether a repair is asked for under the current assignment.
    fn repair_asked(core: &Core) -> bool {
        let mut st = core.lock();
        let generation = st.tracker.generation();
        st.coverage.take_repair(generation)
    }

    /// How long until the next check.
    fn left(core: &Core) -> Option<Duration> {
        let at = core.lock().coverage.check_at()?;
        Some(at.saturating_duration_since(core.clock().now()))
    }

    /// Advance to the next check and run it.
    fn next(core: &Core, clock: &TestClock, group: &Group<'_>) {
        clock.advance(left(core).expect("a check is due"));
        check(core, group);
    }

    /// Pins the first check's time to the nanosecond, and what it reads.
    #[test]
    fn a_check_runs_five_seconds_after_an_assignment() {
        let (core, clock) = assigned(&[WORK, RETRY]);
        let group = Group::of(&[WORK, RETRY], ME);
        clock.advance(Duration::from_secs(5) - Duration::from_nanos(1));
        check(&core, &group);
        assert_eq!(group.calls(), [""; 0]);
        clock.advance(Duration::from_nanos(1));
        check(&core, &group);
        let all = [WORK, RETRY, "owners of units and units-retry"];
        assert_eq!(group.calls(), all);
        // Every partition has an owner, so no check is due.
        clock.advance(LONGEST_WAIT);
        check(&core, &group);
        assert_eq!(group.calls(), all);
    }

    /// Pins that no check runs before an assignment or after a revocation.
    #[test]
    fn a_feed_with_no_assignment_checks_nothing() {
        let clock = TestClock::frozen();
        let core = core_on(3, Arc::clone(&clock));
        let group = Group::of(&[], ME);
        clock.advance(LONGEST_WAIT);
        check(&core, &group);
        assign(&core, &[WORK]);
        core.lock().coverage.revoked();
        clock.advance(LONGEST_WAIT);
        check(&core, &group);
        assert_eq!(group.calls(), [""; 0]);
    }

    /// Pins that a worker that owns nothing asks for no repair while another
    /// owns everything.
    #[test]
    fn a_surplus_worker_asks_for_no_repair() {
        let (core, clock) = assigned(&[]);
        next(&core, &clock, &Group::of(&[RETRY, WORK], ME));
        assert!(!repair_asked(&core));
        assert!(!core.latched());
    }

    /// Pins who repairs a gap on either topic: the lowest member id at the
    /// first check, and every worker at the next one.
    #[test]
    fn the_lowest_member_repairs_first_and_every_member_next() {
        for owned in [&[WORK][..], &[RETRY], &[]] {
            for (lowest, first) in [(ME, true), (LOWER, false)] {
                let (core, clock) = assigned(owned);
                let group = Group::of(owned, lowest);
                next(&core, &clock, &group);
                assert_eq!(repair_asked(&core), first, "{owned:?}, lowest {lowest}");
                next(&core, &clock, &group);
                assert!(repair_asked(&core), "{owned:?}, lowest {lowest}");
            }
        }
    }

    /// Pins that a worker whose member id is not known leaves the first
    /// repair to another.
    #[test]
    fn a_worker_with_no_member_id_does_not_repair_first() {
        let clock = TestClock::frozen();
        let core = core_on(3, Arc::clone(&clock));
        core.lock().coverage.assigned(core.clock().now(), None);
        let group = Group::answering(Ok(Some(Owners::default())));
        next(&core, &clock, &group);
        assert!(!repair_asked(&core));
    }

    /// Pins that an answer the check cannot go by counts as no gap, asks for
    /// no repair and never stops the feed, and that the first failure ends
    /// the check.
    #[test]
    fn a_read_that_fails_is_tried_again() {
        let fatal = || error(FeedErrorKind::Fatal);
        let retryable = || error(FeedErrorKind::Retryable);
        let unlisted = |topic, e| {
            let mut group = Group::of(&[], ME);
            group.unlisted = Some((topic, e));
            group
        };
        for (group, calls) in [
            (unlisted(WORK, fatal()), 1),
            (unlisted(WORK, retryable()), 1),
            (unlisted(RETRY, fatal()), 2),
            (Group::answering(Ok(None)), 3),
            (Group::answering(Err(retryable())), 3),
        ] {
            let (core, clock) = assigned(&[]);
            for wait in [5, 10, 20, 40, 60, 60, 60] {
                assert_eq!(left(&core), Some(Duration::from_secs(wait)));
                next(&core, &clock, &group);
                assert!(!repair_asked(&core));
            }
            assert!(!core.latched());
            assert_eq!(group.calls().len(), 7 * calls);
            assert_eq!(core.lock().coverage.gaps, 0);
        }
    }

    /// Pins that a refused group read stops the feed with its cause.
    #[test]
    fn a_refused_group_read_stops_the_feed() {
        let (core, clock) = assigned(&[WORK]);
        let refused = error(FeedErrorKind::Fatal);
        next(&core, &clock, &Group::answering(Err(refused)));
        let st = core.lock();
        assert_eq!(st.signal.latched().unwrap().reason(), "scripted");
    }

    /// Pins that a check whose assignment changed under it is dropped.
    #[test]
    fn a_check_an_assignment_overtakes_is_dropped() {
        for at in 1..=3 {
            let (core, clock) = assigned(&[WORK]);
            let mut group = Group::of(&[WORK], ME);
            let assigning = Arc::clone(&core);
            group.after = Box::new(move |count| {
                if count == at {
                    assign(&assigning, &[WORK]);
                }
            });
            next(&core, &clock, &group);
            assert!(!repair_asked(&core), "changed after read {at}");
            assert_eq!(core.lock().coverage.gaps, 0);
            assert_eq!(left(&core), Some(FIRST_WAIT));
        }
    }

    /// Pins that five assignments in a row with a gap each ask for a repair,
    /// at waits that double, and that the sixth stops the feed and names the
    /// partition.
    #[test]
    fn the_sixth_gap_in_a_row_stops_the_feed() {
        let (core, clock) = assigned(&[WORK]);
        let group = Group::of(&[WORK], ME);
        for wait in [5, 10, 20, 40, 60] {
            assert_eq!(left(&core), Some(Duration::from_secs(wait)));
            next(&core, &clock, &group);
            assert!(repair_asked(&core));
            assert!(!core.latched());
            assign(&core, &[WORK]);
        }
        assert_eq!(left(&core), Some(Duration::from_secs(60)));
        next(&core, &clock, &group);
        let st = core.lock();
        let stopped = st.signal.latched().expect("the feed stopped");
        assert_eq!(stopped.kind(), FeedErrorKind::Fatal);
        assert!(
            stopped.reason().contains("5 times in a row")
                && stopped.reason().contains("`units-retry` partition 0."),
            "{stopped}"
        );
    }

    /// Pins that a gap one assignment keeps is counted once, however often
    /// it is found.
    #[test]
    fn a_gap_is_counted_once_per_assignment() {
        let (core, clock) = assigned(&[WORK]);
        let group = Group::of(&[WORK], LOWER);
        for _ in 0..10 {
            next(&core, &clock, &group);
        }
        assert_eq!(core.lock().coverage.gaps, 1);
        assert!(!core.latched());
    }

    /// Pins that full ownership starts the waits and the count over.
    #[test]
    fn full_ownership_starts_the_count_over() {
        let (core, clock) = assigned(&[WORK]);
        let gap = Group::of(&[WORK], ME);
        for _ in 0..5 {
            next(&core, &clock, &gap);
            assign(&core, &[WORK, RETRY]);
        }
        next(&core, &clock, &Group::of(&[WORK, RETRY], ME));
        assert!(!repair_asked(&core));
        assign(&core, &[WORK]);
        assert_eq!(left(&core), Some(FIRST_WAIT));
        next(&core, &clock, &gap);
        assert!(!core.latched());
        assert!(repair_asked(&core));
    }

    /// Pins that a feed that stops receiving, before a check or during it,
    /// is not stopped by it.
    #[test]
    fn a_stopping_feed_is_not_stopped_by_a_check() {
        let refused = || Group::answering(Err(error(FeedErrorKind::Fatal)));
        let (core, clock) = assigned(&[WORK]);
        let mut group = refused();
        let stopping = Arc::clone(&core);
        group.after = Box::new(move |_| stopping.lock().stopping = true);
        next(&core, &clock, &group);
        assert_eq!(group.calls().len(), 3);
        assert!(!core.latched());
        let group = refused();
        check(&core, &group);
        assert_eq!(group.calls(), [""; 0]);
    }

    /// Pins the lines an operator reads: one WARN for a gap, with the
    /// partition, and one INFO once it closes.
    #[test]
    fn a_gap_and_its_end_are_logged_once() {
        let (core, clock) = assigned(&[WORK]);
        let gap = Group::of(&[WORK], HIGHER);
        let full = Group::of(&[WORK, RETRY], ME);
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            next(&core, &clock, &gap);
            next(&core, &clock, &gap);
            assign(&core, &[WORK, RETRY]);
            next(&core, &clock, &full);
        });
        let after = spate_test::capture_logs(tracing::Level::INFO, || {
            assign(&core, &[WORK, RETRY]);
            next(&core, &clock, &full);
        });
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(after.is_empty(), "{after:?}");
        for field in [
            "WARN",
            "unowned=1",
            "topic=units-retry",
            "partition=0",
            "repair=1",
            "of=5",
        ] {
            assert!(lines[0].contains(field), "{field} in {}", lines[0]);
        }
        assert!(
            lines[1].contains("INFO") && lines[1].contains("has an owner again"),
            "{}",
            lines[1]
        );
    }

    /// Pins that the depth thread runs a check on an idle turn, and after a
    /// request when no turn is idle.
    #[test]
    fn the_depth_thread_checks_when_idle_and_after_a_request() {
        let asked = |group: &Group<'_>| {
            let asks = group.calls();
            asks.iter().filter(|c| c.starts_with("owners")).count()
        };
        let (core, clock) = assigned(&[WORK, RETRY]);
        clock.advance(FIRST_WAIT);
        let group = Group::of(&[WORK, RETRY], ME);
        let (requests, received) = mpsc::channel();
        std::thread::scope(|s| {
            let (core, group) = (&core, &group);
            s.spawn(move || depth::run(core, group, &received));
            spate_test::wait_until(spate_test::HANG, "an idle check", || asked(group) == 1);
            drop(requests);
        });

        let (core, clock) = assigned(&[WORK, RETRY]);
        clock.advance(FIRST_WAIT);
        let mut group = Group::of(&[WORK, RETRY], ME);
        // The request's own read fails at once.
        group.unlisted = Some(("units-dead", error(FeedErrorKind::Retryable)));
        let (requests, received) = mpsc::channel();
        let (reporter, _reading) = spate_core::feed::depth_reading();
        requests
            .send((spate_core::feed::DepthOf::DeadLetters, reporter))
            .unwrap();
        drop(requests);
        depth::run(&core, &group, &received);
        assert_eq!(asked(&group), 1);
    }

    /// Pins that a check told a topic is unknown does not report it, which
    /// would stop the feed if the topic stayed unknown.
    #[test]
    fn a_check_does_not_report_an_unknown_topic() {
        for (topic, calls) in [(WORK, 1), (RETRY, 2)] {
            let (core, clock) = assigned(&[WORK, RETRY]);
            clock.advance(FIRST_WAIT);
            let mut group = Group::of(&[WORK, RETRY], ME);
            let unknown = KafkaError::MetadataFetch(RDKafkaErrorCode::UnknownTopicOrPartition);
            group.unlisted = Some((topic, error(FeedErrorKind::Retryable).with_source(unknown)));
            let (requests, received) = mpsc::channel();
            std::thread::scope(|s| {
                let (core, group) = (&core, &group);
                s.spawn(move || depth::run(core, group, &received));
                spate_test::wait_until(spate_test::HANG, "the check", || {
                    left(core) == Some(2 * FIRST_WAIT)
                });
                drop(requests);
            });
            assert_eq!(group.calls().len(), calls);
            assert!(core.lock().missing.is_none(), "{topic}");
        }
    }

    /// Pins that a check the feed's stop overtakes sends no further request.
    #[test]
    fn a_stopped_feed_sends_no_group_read() {
        for at in 1..=2 {
            let (core, clock) = assigned(&[WORK, RETRY]);
            clock.advance(FIRST_WAIT);
            let mut group = Group::of(&[WORK, RETRY], ME);
            let stopping = Arc::clone(&core);
            let (requests, received) = mpsc::channel();
            let requests = Mutex::new(Some(requests));
            group.after = Box::new(move |count| {
                if count == at {
                    crate::feed::stop(&stopping);
                    drop(requests.lock().unwrap().take());
                }
            });
            depth::run(&core, &group, &received);
            assert_eq!(group.calls().len(), at);
        }
    }
}
