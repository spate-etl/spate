//! The Kafka feed through a rolling restart of three brokers. Stopping each
//! node moves the partitions it leads, and the group's coordinator when that
//! node holds it. Only the primary broker lane runs this suite:
//! `ci/kafka/README.md` says why.
//!
//! Every test needs Docker and is `#[ignore]`d. Run them with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_leader_move
//! ```

mod support;

use spate_test::{HANG, wait_until};
use spate_test_support::{CLUSTER_NODES, KafkaCluster, PartitionState, docker_name};
use support::feed::{ATTEMPT, DEAD, RETRY, WORK, create_replicated_topics};
use support::feed_job::{FeedJob, Mode};

/// Pins that a continuous feed job reads on through a rolling restart. No
/// commit passes a unit with a row still to write, and every row is written.
#[test]
#[ignore = "requires Docker"]
fn a_continuous_job_survives_a_rolling_restart() {
    survives_a_rolling_restart(Mode::Continuous);
}

/// Pins the same for a bounded feed job, which then ends completed.
#[test]
#[ignore = "requires Docker"]
fn a_bounded_job_survives_a_rolling_restart() {
    survives_a_rolling_restart(Mode::Bounded);
}

fn survives_a_rolling_restart(mode: Mode) {
    let cluster =
        KafkaCluster::start(&docker_name("feed-leader-move")).unwrap_or_else(|e| panic!("{e}"));
    cluster
        .await_brokers(HANG)
        .unwrap_or_else(|e| panic!("{e}"));
    create_replicated_topics(cluster.bootstrap());
    let every_partition = |holds: &dyn Fn(&PartitionState) -> bool| {
        [WORK, RETRY, DEAD, ATTEMPT].iter().all(|topic| {
            cluster
                .partition_states(topic)
                .is_some_and(|states| states.iter().all(holds))
        })
    };
    let replicas = usize::try_from(CLUSTER_NODES).unwrap();

    let mut job = FeedJob::start(cluster.bootstrap(), mode);
    for node in 1..=CLUSTER_NODES {
        job.publish_holding(12);
        cluster.stop(node).unwrap_or_else(|e| panic!("{e}"));
        wait_until(HANG, "every partition to lead elsewhere", || {
            job.check();
            every_partition(&|p| p.leader > 0 && p.leader != node)
        });
        cluster.restart(node).unwrap_or_else(|e| panic!("{e}"));
        wait_until(HANG, "the replicas to catch up", || {
            job.check();
            every_partition(&|p| p.in_sync == replicas)
        });
        job.wait_checked();
        job.release();
        job.wait_drained();
    }
    job.finish();
}
