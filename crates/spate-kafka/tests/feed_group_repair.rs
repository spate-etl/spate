//! The Kafka feed's repair of a partition that its group left without an
//! owner, on a real cluster, since the mock describes no group. A binary of
//! its own: the test installs a process-global log subscriber, which the
//! feed's threads log through.
//!
//! The test needs Docker and is `#[ignore]`d. Run it with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_group_repair
//! ```

mod support;

use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions};
use rdkafka::client::DefaultClientContext;
use spate_core::clock::{Stopwatch, SystemClock, TestClock};
use spate_kafka::{KafkaFeed, KafkaFeedConfig};
use spate_test::{HANG, LogCapture, wait_until};
use spate_test_support::{Broker, KafkaCluster, docker_name, one_worker_runtime};
use std::sync::Arc;
use std::time::Duration;
use support::Raw as _;
use support::feed::{WORK, create_replicated_topics, feed_yaml, section, store_of};

/// Longer than every wait of the feed between two checks, so that an advance
/// by it makes the next check due.
const CHECK: Duration = Duration::from_secs(60);

/// The shortest time the feed leaves between two checks.
const SHORTEST_WAIT: Duration = Duration::from_secs(5);

/// Give the work topic a second partition, and wait until the cluster has a
/// leader for it.
fn add_a_partition(cluster: &KafkaCluster, io: &tokio::runtime::Runtime) {
    let admin: AdminClient<DefaultClientContext> = support::raw_config()
        .set("bootstrap.servers", cluster.bootstrap())
        .build()
        .expect("an admin client");
    let more = [NewPartitions::new(WORK, 2)];
    let added = io
        .block_on(admin.create_partitions(&more, &AdminOptions::new()))
        .expect("the request");
    assert!(added.iter().all(Result::is_ok), "{added:?}");
    wait_until(HANG, "a leader for both partitions", || {
        let states = cluster.partition_states(WORK);
        states.is_some_and(|all| all.len() == 2 && all.iter().all(|p| p.leader > 0))
    });
}

/// Move the coordinator of every group to `node`. Apache Kafka has no such
/// move a test can run, so there it stays where it is.
fn move_coordinators(cluster: &KafkaCluster, node: i32) {
    if Broker::selected().unwrap_or_else(|e| panic!("{e}")) != Broker::Redpanda {
        return;
    }
    const OFFSETS: &str = "__consumer_offsets";
    wait_until(HANG, "one node coordinates every group", || {
        let states = cluster.partition_states(OFFSETS).unwrap_or_default();
        let away: Vec<_> = states.iter().filter(|p| p.leader != node).collect();
        for partition in &away {
            // The broker refuses a move while another one runs, and the next
            // turn asks again.
            drop(cluster.transfer_leadership(OFFSETS, partition.id, node));
        }
        !states.is_empty() && away.is_empty()
    });
}

/// Pins that the worker with the lowest member id repairs a gap at the first
/// check that finds it. The id comes from the group's description and the
/// worker's own from its client, so the two have to be the same id. The work
/// topic gains a partition that no member owns before the clock reaches the
/// check.
///
/// On Redpanda it also pins that a check still reads the group after the
/// coordinator moved between two brokers that both stay up.
#[test]
#[ignore = "requires Docker"]
fn a_check_repairs_a_gap_and_follows_the_coordinator() {
    let capture = LogCapture::install_global(tracing::Level::DEBUG);
    let count = |text: &str| capture.lines().iter().filter(|l| l.contains(text)).count();
    let assigned = || count("the Kafka feed accepted an assignment");
    let cluster = KafkaCluster::start(&docker_name("repair")).unwrap_or_else(|e| panic!("{e}"));
    cluster
        .await_brokers(HANG)
        .unwrap_or_else(|e| panic!("{e}"));
    create_replicated_topics(cluster.bootstrap());
    let io = one_worker_runtime();

    let group = spate_test::unique_name("repair");
    let section = section(&feed_yaml(cluster.bootstrap(), &group, "", ""));
    let clock = TestClock::frozen();
    let _feed = KafkaFeed::connect_without_config_checks_on_clock(
        KafkaFeedConfig::from_section(&section).unwrap(),
        store_of(&section).unwrap(),
        io.handle(),
        Arc::<TestClock>::clone(&clock),
    )
    .expect("connect");
    wait_until(HANG, "the first assignment", || assigned() > 0);
    move_coordinators(&cluster, 1);
    add_a_partition(&cluster, &io);

    // The coordinator can be loading the group just after its move, and the
    // check then finds no answer and is due again.
    let next_check = |what: &str, done: &dyn Fn() -> bool| {
        let mut since = Stopwatch::start(&SystemClock);
        clock.advance(CHECK);
        wait_until(HANG, what, || {
            // Elapsed time is the property: the client forgets the coordinator
            // after `metadata.max.age.ms` without a read, so the checks stay
            // as far apart as a feed on the system clock keeps them.
            if since.elapsed(&SystemClock) >= SHORTEST_WAIT && !done() {
                clock.advance(CHECK);
                since = Stopwatch::start(&SystemClock);
            }
            done()
        });
    };
    next_check("the worker leaves its group and joins again", &|| {
        count("leaves its group and joins it again") > 0
    });
    wait_until(HANG, "an assignment with both partitions", || {
        count("accepted an assignment partitions=3") > 0
    });
    let settled = Stopwatch::start(&SystemClock);
    move_coordinators(&cluster, 2);
    // Elapsed time is the property: `metadata.max.age.ms` runs out between two
    // checks, and the next one looks the coordinator up again.
    wait_until(HANG, "the shortest wait between two checks", || {
        settled.elapsed(&SystemClock) >= SHORTEST_WAIT
    });
    next_check("the gap closes", &|| count("has an owner again") > 0);

    let lines = capture.lines();
    assert_eq!(count("without an owner"), 1, "{lines:#?}");
    assert_eq!(count("the group has not assigned again"), 0, "{lines:#?}");
}
