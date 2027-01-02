//! The Kafka feed's check that its group gave every partition an owner, on a
//! real broker, since the mock describes no group. A binary of its own: the
//! test installs a process-global log subscriber, which the feed's threads log
//! through.
//!
//! The test needs Docker and is `#[ignore]`d. Run it with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_group_coverage
//! ```

mod support;

use spate_kafka::KafkaFeed;
use spate_test::{HANG, LogCapture, wait_until};
use spate_test_support::{KafkaBroker, SingleBroker, one_worker_runtime};
use support::feed::{WORK, feed_yaml, section};

/// The line the feed logs on each assignment it accepts.
const ASSIGNED: &str = "the Kafka feed accepted an assignment";
/// The line a check logs when it finds an owner for every partition.
const OWNED: &str = "every partition of the Kafka feed has an owner";
/// The line a check logs when it finds a partition with none.
const UNOWNED: &str = "without an owner";

/// Wait until `workers` workers have each checked the last assignment the
/// group made, and found an owner for every partition.
fn all_checked(capture: &LogCapture, assignments: usize, workers: usize) {
    wait_until(HANG, "every worker checks the last assignment", || {
        let lines = capture.lines();
        let assigned = lines.iter().filter(|line| line.contains(ASSIGNED)).count();
        let last = lines.iter().rposition(|line| line.contains(ASSIGNED));
        let checked = lines.iter().skip(last.unwrap_or(0));
        assigned >= assignments && checked.filter(|line| line.contains(OWNED)).count() == workers
    });
    let lines = capture.lines();
    let unowned: Vec<_> = lines.iter().filter(|l| l.contains(UNOWNED)).collect();
    assert!(unowned.is_empty(), "{unowned:#?}");
}

/// Pins what the check reads from a real group. Two workers own one work
/// partition each, so a member missing from the read would leave a gap. A
/// third worker then owns nothing, and every worker still finds an owner for
/// every partition. No worker leaves the group to repair it.
#[test]
#[ignore = "requires Docker"]
fn every_worker_finds_an_owner_for_each_partition() {
    let capture = LogCapture::install_global(tracing::Level::DEBUG);
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    let io = one_worker_runtime();
    let mut topics = support::topics::feed_topics();
    for topic in topics.iter_mut().filter(|topic| topic.name == WORK) {
        topic.num_partitions = 2;
    }
    support::create_visible(&brokers, &topics);

    let group = spate_test::unique_name("coverage");
    let section = section(&feed_yaml(&brokers, &group, "", ""));
    let connect = || KafkaFeed::from_section(&section, io.handle()).expect("connect");
    let _two = [connect(), connect()];
    all_checked(&capture, 2, 2);
    let _third = connect();
    // Each of the three accepts an assignment once the third has joined.
    all_checked(&capture, 5, 3);
}
