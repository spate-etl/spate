//! The feed's check for a partition librdkafka left on a broker that does
//! not lead it: one [`LeaderCheck`] for each client that reads or writes a
//! topic's partitions.

use super::Core;
use crate::misplaced::LeaderWatch;
use rdkafka::statistics::Statistics;
use spate_core::feed::{FeedError, FeedErrorKind};
use std::sync::Arc;
use std::time::Duration;

/// What a client's error says of it.
#[derive(Debug, Clone, Copy)]
struct Named {
    client: &'static str,
    /// How the client uses the broker, as in "fetched from".
    served: &'static str,
    /// What stands still, and what a restart does.
    effect: &'static str,
}

/// Follows every partition one of the feed's clients uses across its
/// statistics snapshots.
#[derive(Debug)]
pub(crate) struct LeaderCheck {
    named: Named,
    topics: Vec<(Arc<str>, LeaderWatch)>,
}

impl LeaderCheck {
    /// The check for the feed's group member.
    pub(crate) fn consumer(core: &Core, limit: Duration) -> LeaderCheck {
        let topics = core.topics();
        LeaderCheck::over(
            [&topics.work, &topics.retry],
            limit,
            Named {
                client: "the feed's consumer",
                served: "fetched from",
                effect: "the partition is not being read, and a restart resumes it from its \
                     committed offset",
            },
        )
    }

    /// The check for the attempt follower.
    pub(crate) fn follower(core: &Core, limit: Duration) -> LeaderCheck {
        LeaderCheck::over(
            [&core.topics().attempt],
            limit,
            Named {
                client: "the attempt follower",
                served: "fetched from",
                effect: "units counted on the partition cannot be read, and a restart reads the \
                     attempt topic again",
            },
        )
    }

    /// The check for the refetch reader.
    pub(crate) fn refetch(core: &Core, limit: Duration) -> LeaderCheck {
        let topics = core.topics();
        LeaderCheck::over(
            [&topics.work, &topics.retry],
            limit,
            Named {
                client: "the refetch reader",
                served: "fetched from",
                effect: "the partition's parked units are not being read back, and a restart \
                     delivers them again",
            },
        )
    }

    /// The check for the feed's producer.
    pub(crate) fn producer(core: &Core, limit: Duration) -> LeaderCheck {
        let topics = core.topics();
        let all = [
            &topics.work,
            &topics.retry,
            &topics.dead_letter,
            &topics.attempt,
        ];
        LeaderCheck::over(
            all,
            limit,
            Named {
                client: "the feed's producer",
                served: "written through",
                effect: "writes to the partition time out, and a restart connects again",
            },
        )
    }

    fn over<const N: usize>(topics: [&Arc<str>; N], limit: Duration, named: Named) -> LeaderCheck {
        LeaderCheck {
            named,
            topics: topics
                .into_iter()
                .map(|topic| (Arc::clone(topic), LeaderWatch::new(limit)))
                .collect(),
        }
    }

    /// Read `stats`, and return the error for a partition past the limit.
    /// `held` says which partitions of a topic are the client's to judge.
    pub(crate) fn stuck(
        &mut self,
        stats: &Statistics,
        held: impl Fn(&Arc<str>, i32) -> bool,
    ) -> Option<FeedError> {
        let mut found = None;
        // Every topic reads every snapshot, so a run counts them all.
        for (topic, watch) in &mut self.topics {
            let stuck = watch.check(stats, topic, |partition| held(topic, partition));
            if found.is_none() {
                found = stuck.map(|stuck| (Arc::clone(topic), stuck));
            }
        }
        let (topic, stuck) = found?;
        let Named {
            client,
            served,
            effect,
        } = self.named;
        Some(FeedError::new(
            FeedErrorKind::Fatal,
            format!("{client}: {}, so {effect}", stuck.describe(&topic, served)),
        ))
    }
}
