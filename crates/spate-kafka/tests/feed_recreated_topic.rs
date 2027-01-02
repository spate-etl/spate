//! The Kafka feed when its work topic is deleted and created again, on a real
//! broker. A binary of its own: the test installs a process-global log
//! subscriber, which the feed's threads log through.
//!
//! The test needs Docker and is `#[ignore]`d. Run it with:
//!
//! ```sh
//! cargo nextest run --profile docker -p spate-kafka --all-features --locked \
//!   --run-ignored ignored-only --test feed_recreated_topic
//! ```

mod support;

use rdkafka::admin::{AdminClient, AdminOptions};
use rdkafka::client::DefaultClientContext;
use spate_core::feed::{Feed as _, FeedErrorKind};
use spate_test::{HANG, LogCapture, wait_for_value, wait_until};
use spate_test_support::{KafkaBroker, SingleBroker, one_worker_runtime};
use std::collections::BTreeSet;
use std::time::Duration;
use support::Raw as _;
use support::feed::{
    ON_BROKER, WORK, committed_once, create_topics, direct_with, feed_yaml, produce_raw,
};
use support::topics::feed_topics;

/// Write `n` units to the work topic, and return their ids.
fn publish(brokers: &str, tag: &str, n: usize) -> Vec<String> {
    let ids: Vec<String> = (0..n).map(|i| format!("{tag}-{i}")).collect();
    for id in &ids {
        produce_raw(brokers, WORK, &[(Some(id.as_bytes()), b"body")]);
    }
    ids
}

/// Pins that a feed told that the topic it reads is gone stops before it reads
/// a topic created in its place. That topic would be read from the old offset,
/// and the units below it lost. The next worker reads every unit of the new
/// topic.
#[test]
#[ignore = "requires Docker"]
fn a_work_topic_created_again_loses_no_unit() {
    let capture = LogCapture::install_global(tracing::Level::INFO);
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap();
    create_topics(brokers);
    let group = spate_test::unique_name("recreated");
    let yaml = feed_yaml(brokers, &group, "", "");
    let worker = direct_with(ON_BROKER, &yaml);
    for _ in publish(brokers, "old", 3) {
        let unit = worker.take("an old unit");
        worker.feed.acknowledge(unit.receipt).unwrap();
    }
    wait_for_value(
        HANG,
        "the old units are committed",
        || committed_once(brokers, &group, WORK),
        |read| *read == Ok(Some(3)),
    )
    .expect("the wait ends on a read");

    let admin: AdminClient<DefaultClientContext> = support::raw_config()
        .set("bootstrap.servers", brokers)
        .build()
        .expect("an admin client");
    let deleted = one_worker_runtime()
        .block_on(admin.delete_topics(&[WORK], &AdminOptions::new()))
        .expect("the request");
    assert!(deleted.iter().all(Result::is_ok), "{deleted:?}");
    wait_until(HANG, "the feed is told that the topic is gone", || {
        capture.lines().iter().any(|line| {
            line.contains("does not know one of the feed's topics")
                || line.contains("the Kafka feed stopped")
        })
    });
    let work: Vec<_> = feed_topics()
        .into_iter()
        .filter(|topic| topic.name == WORK)
        .collect();
    support::create_visible(brokers, &work);
    let new: BTreeSet<String> = publish(brokers, "new", 6).into_iter().collect();

    let mut read = BTreeSet::new();
    wait_until(HANG, "the feed stops or reads the last unit", || {
        worker.park.park(Duration::from_millis(50));
        match worker.feed.receive(8) {
            Ok(units) => read.extend(units.iter().map(|d| d.unit.id.to_string())),
            Err(e) => return e.kind() == FeedErrorKind::Fatal,
        }
        read.contains("new-5")
    });
    assert_eq!(read, BTreeSet::new(), "units read before the stop");
    drop(worker);

    let next = direct_with(ON_BROKER, &yaml);
    while read.len() < new.len() {
        let unit = next.take("a new unit");
        read.insert(unit.unit.id.to_string());
        next.feed.acknowledge(unit.receipt).unwrap();
    }
    assert_eq!(read, new);
}
