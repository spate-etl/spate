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

use rdkafka::admin::{NewTopic, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer as _};
use spate_kafka::KafkaFeed;
use spate_test::{HANG, LogCapture, wait_until};
use spate_test_support::{KafkaBroker, SingleBroker, one_worker_runtime};
use std::time::Duration;
use support::Raw as _;
use support::feed::{create_topics, feed_yaml, section};

/// The line the feed logs on each assignment it accepts.
const ASSIGNED: &str = "the Kafka feed accepted an assignment";
/// The line a check logs when it finds an owner for every partition.
const OWNED: &str = "every partition of the Kafka feed has an owner";
/// The line a check logs when it finds a partition with none.
const UNOWNED: &str = "without an owner";

/// Pins what the check reads from a real group: with one partition of each
/// topic and two workers, one worker owns nothing, and both find an owner for
/// every partition. A third member, on a topic that is not the feed's, leaves
/// that as it is. No worker leaves the group to repair it.
#[test]
#[ignore = "requires Docker"]
fn two_workers_on_one_partition_find_an_owner_for_each() {
    let capture = LogCapture::install_global(tracing::Level::DEBUG);
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    let io = one_worker_runtime();
    create_topics(&brokers);
    let other = NewTopic::new("other", 1, TopicReplication::Fixed(1));
    support::create_visible(&brokers, &[other]);

    let group = spate_test::unique_name("coverage");
    let section = section(&feed_yaml(&brokers, &group, "", ""));
    let connect = || KafkaFeed::from_section(&section, io.handle()).expect("connect");
    let _workers = [connect(), connect()];
    let member: BaseConsumer = support::raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group)
        .set("partition.assignment.strategy", "range,roundrobin")
        .build()
        .expect("the third member");
    member.subscribe(&["other"]).expect("subscribe");

    wait_until(HANG, "both workers check the last assignment", || {
        drop(member.poll(Duration::from_millis(100)));
        let lines = capture.lines();
        let last = lines.iter().rposition(|line| line.contains(ASSIGNED));
        let checked = lines.iter().skip(last.unwrap_or(0));
        let joined = member.assignment().is_ok_and(|owned| owned.count() == 1);
        joined && checked.filter(|line| line.contains(OWNED)).count() == 2
    });
    let lines = capture.lines();
    let unowned: Vec<_> = lines.iter().filter(|l| l.contains(UNOWNED)).collect();
    assert!(unowned.is_empty(), "{unowned:#?}");
}
