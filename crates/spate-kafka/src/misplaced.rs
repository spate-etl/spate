//! The check for a partition librdkafka left on a broker that does not lead
//! it, read from the statistics snapshots of the source's, the feed's and the
//! sink's clients.
//!
//! librdkafka can leave a partition on a broker that no longer leads it,
//! where every fetch or write fails with `NOT_LEADER_OR_FOLLOWER` and nothing
//! moves it back (confluentinc/librdkafka#5629).

use rdkafka::ClientConfig;
use rdkafka::statistics::Statistics;
use spate_core::hash::FastMap;
use std::time::Duration;

/// Consecutive statistics snapshots that must show a partition off its leader
/// before `misplaced_partition_timeout` can end the run, so a long
/// `statistics_interval` cannot end it on two samples.
const MIN_MISPLACED_SNAPSHOTS: u32 = 3;

/// A run of statistics snapshots in which one partition was served by a
/// broker other than its leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Run {
    /// The `ts` of the run's first snapshot, in microseconds. librdkafka reads
    /// it from a monotonic clock on Linux and from the wall clock on macOS.
    since_ts: i64,
    snapshots: u32,
}

/// A partition that stayed off its leader past the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StuckPartition {
    partition: i32,
    broker: i32,
    leader: i32,
    elapsed: Duration,
    snapshots: u32,
}

impl StuckPartition {
    /// What happened to the partition of `topic`, for an error's reason.
    /// `served` is how the client uses the broker, as in "fetched from".
    pub(crate) fn describe(&self, topic: &str, served: &str) -> String {
        let StuckPartition {
            partition,
            broker,
            leader,
            elapsed,
            snapshots,
        } = self;
        format!(
            "partition {partition} of {topic:?} has been {served} broker {broker}, which does \
             not lead it (broker {leader} does), for {elapsed:?} across {snapshots} statistics \
             snapshots; the client does not move it back"
        )
    }
}

/// How a producer uses the broker of a partition, for
/// [`StuckPartition::describe`].
pub(crate) const WRITTEN: &str = "written through";

/// What a stuck partition does to a producer, and what a restart does.
pub(crate) const WRITES_TIME_OUT: &str =
    "writes to the partition time out, and a restart connects again";

/// Log that `role`, such as "the feed", does not check for a stuck partition
/// when `timeout` asks for the check and a zero `statistics_interval` turns it
/// off.
pub(crate) fn warn_when_off(
    role: &str,
    topic: &str,
    statistics_interval: Duration,
    timeout: Duration,
) {
    if statistics_interval.is_zero() && !timeout.is_zero() {
        tracing::warn!(
            topic = %topic,
            "statistics disabled (statistics_interval: 0s): misplaced_partition_timeout is off, \
             and {role} does not report a partition left on a broker that does not lead it"
        );
    }
}

/// The limit for a client that fetches with `cc`: `timeout`, or zero when
/// `client.rack` lets the brokers send its fetches to a follower.
pub(crate) fn fetch_limit(cc: &ClientConfig, timeout: Duration) -> Duration {
    if crate::client::fetches_from_followers(cc) {
        Duration::ZERO
    } else {
        timeout
    }
}

/// Follows the broker and leader of one topic's partitions across one
/// client's statistics snapshots.
///
/// Time is read from the snapshots' own `ts`, so a snapshot consumed late,
/// after a drain held back the polls, does not shorten a run.
#[derive(Debug)]
pub(crate) struct LeaderWatch {
    limit: Duration,
    /// The partitions off their leader in the last snapshot.
    runs: FastMap<i32, Run>,
}

impl LeaderWatch {
    /// A watch that reports a partition once it has been off its leader for
    /// longer than `limit` and for at least [`MIN_MISPLACED_SNAPSHOTS`]
    /// snapshots. A zero `limit` turns the check off.
    pub(crate) fn new(limit: Duration) -> LeaderWatch {
        LeaderWatch {
            limit,
            runs: FastMap::default(),
        }
    }

    /// Read `stats` for `topic`, and return a partition past the limit.
    /// `held` says which partitions are this client's to judge, and is asked
    /// only about one that is off its leader. A partition back on its leader,
    /// or no longer held, starts a new run the next time it is off.
    pub(crate) fn check(
        &mut self,
        stats: &Statistics,
        topic: &str,
        held: impl Fn(i32) -> bool,
    ) -> Option<StuckPartition> {
        let partitions = match stats.topics.get(topic) {
            Some(t) if !self.limit.is_zero() => &t.partitions,
            _ => {
                self.runs.clear();
                return None;
            }
        };
        let limit_us = i64::try_from(self.limit.as_micros()).unwrap_or(i64::MAX);
        let mut seen = Vec::new();
        let mut stuck = None;
        for (&pid, p) in partitions {
            // `broker` is -1 while no broker serves the partition, `leader`
            // is -1 while it has no known leader, and partition -1 holds
            // messages with no partition yet.
            if pid < 0 || p.broker < 0 || p.leader < 0 || p.broker == p.leader || !held(pid) {
                continue;
            }
            seen.push(pid);
            let run = self.runs.entry(pid).or_insert(Run {
                since_ts: stats.ts,
                snapshots: 0,
            });
            run.snapshots = run.snapshots.saturating_add(1);
            let elapsed_us = stats.ts.saturating_sub(run.since_ts);
            if stuck.is_none() && run.snapshots >= MIN_MISPLACED_SNAPSHOTS && elapsed_us > limit_us
            {
                stuck = Some(StuckPartition {
                    partition: pid,
                    broker: p.broker,
                    leader: p.leader,
                    elapsed: Duration::from_micros(elapsed_us.unsigned_abs()),
                    snapshots: run.snapshots,
                });
            }
        }
        self.runs.retain(|pid, _| seen.contains(pid));
        stuck
    }
}

/// Snapshots for the tests of the source's, the feed's and the sink's checks.
#[cfg(test)]
pub(crate) mod testing {
    use rdkafka::statistics::{Partition, Statistics, Topic};

    /// A snapshot for `topic` taken at `ts` microseconds, from
    /// `(partition, broker, leader)` triples.
    pub(crate) fn snapshot(topic: &str, ts: i64, parts: &[(i32, i32, i32)]) -> Statistics {
        Statistics {
            ts,
            topics: [(
                topic.to_owned(),
                Topic {
                    topic: topic.to_owned(),
                    partitions: parts
                        .iter()
                        .map(|&(partition, broker, leader)| {
                            (
                                partition,
                                Partition {
                                    partition,
                                    broker,
                                    leader,
                                    ..Default::default()
                                },
                            )
                        })
                        .collect(),
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        }
    }

    pub(crate) fn secs(s: i64) -> i64 {
        s * 1_000_000
    }
}

#[cfg(test)]
mod tests {
    use super::testing::secs;
    use super::*;

    const LIMIT: Duration = Duration::from_mins(1);

    fn snapshot(ts: i64, parts: &[(i32, i32, i32)]) -> Statistics {
        testing::snapshot("orders", ts, parts)
    }

    /// Runs `snapshots` through one watch that holds partition 0 and
    /// returns each snapshot's verdict.
    fn verdicts(limit: Duration, snapshots: &[Statistics]) -> Vec<Option<StuckPartition>> {
        let mut watch = LeaderWatch::new(limit);
        snapshots
            .iter()
            .map(|s| watch.check(s, "orders", |p| p == 0))
            .collect()
    }

    #[test]
    fn the_limit_is_exclusive_and_read_from_the_snapshot_clock() {
        let mut watch = LeaderWatch::new(LIMIT);
        for ts in [0, secs(30), secs(60)] {
            let s = snapshot(ts, &[(0, 1, 2)]);
            assert_eq!(watch.check(&s, "orders", |p| p == 0), None);
        }
        let s = snapshot(secs(60) + 1, &[(0, 1, 2)]);
        assert_eq!(
            watch.check(&s, "orders", |p| p == 0),
            Some(StuckPartition {
                partition: 0,
                broker: 1,
                leader: 2,
                elapsed: Duration::from_micros(60_000_001),
                snapshots: 4,
            })
        );
    }

    /// Two snapshots further apart than the limit are not enough.
    #[test]
    fn the_error_waits_for_three_snapshots() {
        let got = verdicts(
            LIMIT,
            &[
                snapshot(0, &[(0, 1, 2)]),
                snapshot(secs(120), &[(0, 1, 2)]),
                snapshot(secs(240), &[(0, 1, 2)]),
            ],
        );
        assert_eq!(got[..2], [None, None]);
        assert_eq!(got[2].map(|s| s.snapshots), Some(3));
    }

    #[test]
    fn a_snapshot_on_the_leader_restarts_the_run() {
        let mut watch = LeaderWatch::new(LIMIT);
        for (ts, broker) in [
            (0, 1),
            (secs(30), 1),
            (secs(45), 2),
            (secs(61), 1),
            (secs(90), 1),
        ] {
            let s = snapshot(ts, &[(0, broker, 2)]);
            assert_eq!(watch.check(&s, "orders", |p| p == 0), None);
        }
        assert_eq!(
            watch.runs.get(&0),
            Some(&Run {
                since_ts: secs(61),
                snapshots: 2,
            })
        );
    }

    /// `broker -1` with a known leader is what a partition shows between
    /// brokers while it migrates; either id unknown is never misplaced.
    #[test]
    fn an_unknown_broker_or_leader_is_not_misplaced() {
        for (broker, leader) in [(-1, 2), (1, -1)] {
            let got = verdicts(
                LIMIT,
                &(0..10)
                    .map(|i| snapshot(secs(30 * i), &[(0, broker, leader)]))
                    .collect::<Vec<_>>(),
            );
            assert!(got.iter().all(Option::is_none), "{broker} {leader}");
        }
    }

    /// Node id 0 is a broker, so a partition fetched from or led by it
    /// is judged like any other.
    #[test]
    fn node_zero_is_a_broker() {
        for (broker, leader) in [(0, 1), (1, 0)] {
            let got = verdicts(
                LIMIT,
                &(0..3)
                    .map(|i| snapshot(secs(31 * i), &[(0, broker, leader)]))
                    .collect::<Vec<_>>(),
            );
            assert!(got[2].is_some(), "{broker} {leader}");
        }
    }

    /// A producer holds messages with no partition yet under partition -1,
    /// and a watch that holds every partition does not judge it.
    #[test]
    fn a_negative_partition_id_is_skipped() {
        let mut watch = LeaderWatch::new(LIMIT);
        for i in 0..10 {
            let s = snapshot(secs(30 * i), &[(-1, 1, 2)]);
            let got = watch.check(&s, "orders", |_| true);
            assert_eq!(got, None);
        }
        assert!(watch.runs.is_empty());
    }

    /// The snapshot carries every partition of the topic; one this
    /// client does not hold is not its to judge, and its run ends.
    #[test]
    fn a_partition_not_held_is_not_tracked() {
        let mut watch = LeaderWatch::new(LIMIT);
        let s = snapshot(0, &[(0, 1, 2)]);
        let _ = watch.check(&s, "orders", |p| p == 0);
        assert_eq!(watch.runs.len(), 1);
        for i in 1..10 {
            let s = snapshot(secs(30 * i), &[(0, 1, 2)]);
            let got = watch.check(&s, "orders", |p| p == 1);
            assert_eq!(got, None);
            assert!(watch.runs.is_empty());
        }
    }

    #[test]
    fn a_snapshot_without_the_topic_clears_the_runs() {
        let mut watch = LeaderWatch::new(LIMIT);
        let s = snapshot(0, &[(0, 1, 2)]);
        let _ = watch.check(&s, "orders", |p| p == 0);
        assert_eq!(watch.runs.len(), 1);
        let _ = watch.check(&s, "payments", |p| p == 0);
        assert!(watch.runs.is_empty());
    }

    #[test]
    fn the_largest_limit_never_fails() {
        let got = verdicts(
            Duration::MAX,
            &[
                snapshot(i64::MIN, &[(0, 1, 2)]),
                snapshot(0, &[(0, 1, 2)]),
                snapshot(i64::MAX, &[(0, 1, 2)]),
                snapshot(i64::MAX, &[(0, 1, 2)]),
            ],
        );
        assert!(got.iter().all(Option::is_none));
    }
}
