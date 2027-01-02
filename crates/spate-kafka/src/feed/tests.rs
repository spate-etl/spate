//! Unit tests of the feed, one file for each concern. This file holds the
//! helpers that more than one of them uses.

#![expect(
    clippy::disallowed_methods,
    reason = "a test thread ends with the call it runs, or serves a stub until the test process exits"
)]

use super::FeedRole;
use super::attempt::{self, Entry, PublishId, decode, partition_of};
use super::config::Trusted;
use super::consumer::{Read, commit_moved, commit_revoked, read, retire_offsets, take_due};
use super::events::Cause;
use super::gate::admission;
use super::inflight::{Tp, offsets};
use super::producer::FeedProducerHooks;
use super::write::{
    self, Attempt, DELIVERIES_HEADER, Destination, Failure, Finish, Move, OutHeaders, Outgoing,
    SHOWN_ID_CHARS, Tombstone, Write, WriteClass, classify_write, route,
};
use super::{Core, Gating, KafkaFeed, KafkaFeedPublisher, Ready};
use crate::testutil::meter::runtime_meter;
use crate::testutil::raw::raw_config;
use crate::testutil::{assert_returns, codes_where, returns_within};
use rdkafka::Offset;
use rdkafka::error::{KafkaError, RDKafkaErrorCode as C};
use rdkafka::message::{Header, Headers as _, OwnedHeaders};
use rdkafka::statistics::Statistics;
use spate_core::backoff::{Backoff, DEFAULT_JITTER};
use spate_core::clock::SyncClock;
use spate_core::clock::TestClock;
use spate_core::config::FeedSection;
use spate_core::error::ConnectErrorKind;
use spate_core::feed::{
    Feed, FeedErrorKind, FeedMetricsCtx, Receipt, Unit, confirmation, wake_channel,
};
use spate_core::metrics::{Meter, MetricRole};
use spate_test::{HANG, metric_value, unique_name};
use std::cell::RefCell;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

mod cluster;
mod commits;
mod gate;
mod latch;
mod metrics;
mod publisher;
mod receive;
mod stop;
mod writes;

/// The attempt topic's partition count in these tests.
const TWO: NonZeroU32 = NonZeroU32::new(2).expect("non-zero");

/// The feed's producer for `core`, built from `config`.
fn feed_producer(config: &Trusted, core: &Arc<Core>) -> write::Producer {
    config
        .base(false)
        .create::<write::Producer, _>(
            &config.client(FeedRole::Producer),
            FeedProducerHooks::new(Arc::clone(core)),
        )
        .unwrap()
}

pub(super) fn core(cap: u32) -> Core {
    core_on(cap, TestClock::frozen())
}

/// [`core`] with the feed's timed reads on `clock`.
pub(super) fn core_on(cap: u32, clock: Arc<TestClock>) -> Core {
    let section: FeedSection = serde_yaml::from_str(&format!(
        "attempt_cap: {cap}\nkafka:\n  group_id: workers\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: units-attempts\n"
    ))
    .unwrap();
    Core::new(
        &Trusted::from_section(&section, "localhost:9092").unwrap(),
        TWO,
        SyncClock::new(clock),
    )
}

pub(super) fn tp(partition: i32) -> Tp {
    Tp::new(&Arc::from("units"), partition)
}

/// The publish identity of the work message at `offset` of partition 0.
fn identity(core: &Core, offset: i64) -> PublishId {
    PublishId::of_message("units", 0, offset, None, &core.topics)
}

fn attempt_partition(core: &Core, identity: &PublishId) -> i32 {
    partition_of(identity.as_bytes(), core.attempt_partitions)
}

/// Deliver `offset` of `tp(0)` and return it as the gate takes it, with
/// `admitting` raised as the gate's take raises it.
pub(super) fn gated(core: &Core, offset: i64) -> Gating {
    let mut st = core.lock();
    let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
    st.admitting += 1;
    Gating {
        receipt,
        unit: Unit::new(format!("u{offset}"), b"body".to_vec()),
        identity: identity(core, offset),
    }
}

/// Record `count` attempts for `identity` in `core`'s ledger, as the
/// follower would on reading them.
fn recorded(core: &Core, identity: &PublishId, count: u32) {
    let partition = attempt_partition(core, identity);
    attempt::lock(&core.ledger).apply(partition, 0, identity.as_bytes(), Entry::Count(count));
}

/// The headers the feed built for `message`.
fn built(message: &Outgoing) -> &[(String, Option<Vec<u8>>)] {
    match &message.headers {
        OutHeaders::Built(headers) => headers,
        other @ OutHeaders::Received(_) => panic!("{other:?}"),
    }
}

fn failure(code: C) -> Failure {
    Failure::of(&KafkaError::MessageProduction(code))
}

/// A unit of `tp(0)` at `offset`, buffered for the reader with `receipt`.
fn ready(core: &Core, receipt: Receipt, offset: i64) -> Ready {
    let identity = identity(core, offset);
    Ready {
        receipt,
        unit: Unit::new("u", Vec::new()),
        deliveries: 1,
        attempt_partition: attempt_partition(core, &identity),
        identity,
    }
}

/// The section of a feed whose clients reach no broker.
fn unreachable_config(extra: &str) -> Trusted {
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: workers\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: units-attempts\n  statistics_interval: 0s\n{extra}"
    ))
    .unwrap();
    Trusted::from_section(&section, "127.0.0.1:1").unwrap()
}

/// A feed with no threads, whose producer reaches no broker.
fn idle_feed() -> KafkaFeed {
    let config = unreachable_config("");
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    KafkaFeed {
        core,
        producer,
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    }
}

/// A publisher whose producer reaches no broker, over `config`.
fn idle_publisher_over(config: &Trusted) -> KafkaFeedPublisher {
    let core = Arc::new(Core::new(config, TWO, SyncClock::system()));
    let producer = feed_producer(config, &core);
    KafkaFeedPublisher::from_parts(core, producer)
}

fn idle_publisher() -> KafkaFeedPublisher {
    idle_publisher_over(&unreachable_config(""))
}

/// Buffer one unit of partition 0 for `feed`'s reader.
fn buffer_one(feed: &KafkaFeed) {
    let mut st = feed.core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
    let ready = ready(&feed.core, receipt, 0);
    st.ready.push_back(ready);
}

/// The attempt write that admits `entry`, as the gate builds it.
fn attempt_write(core: &Core, entry: Gating) -> Write {
    let partition = attempt_partition(core, &entry.identity);
    Write::Attempt(Attempt::new(
        &core.topics.attempt,
        entry.identity,
        partition,
        1,
        entry.receipt,
        entry.unit,
        &**core.clock(),
    ))
}

/// Stops the feed's core when dropped. Declared after a thread handle, it
/// drops first, so the handle's join returns when the test panics.
struct StopOnDrop(Arc<Core>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        super::stop(&self.0);
    }
}

/// The `Meter` the runtime hands a Kafka feed, under a pipeline of its own.
fn feed_meter() -> Meter {
    runtime_meter(MetricRole::Feed, unique_name("feed-metrics"), "feed")
}

fn feed_metrics_ctx(detail: bool) -> FeedMetricsCtx {
    FeedMetricsCtx::new(Some(feed_meter())).with_partition_detail(detail)
}

fn feed_metric(rendered: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    metric_value(rendered, &format!("spate_kafka_feed_{name}"), labels)
}

/// A consumer snapshot carrying the work and retry topics' partition 0,
/// both stopped, as a consumer with one forwarded queue reports them:
/// each partition with the whole queue's `queued` entries.
#[expect(
    clippy::disallowed_types,
    reason = "rdkafka's `Statistics` fields are std maps"
)]
fn consumer_snapshot(queued: i64) -> Statistics {
    use rdkafka::statistics::{ConsumerGroup, Partition, Topic};
    use std::collections::HashMap;

    let topic = |name: &str| {
        (
            name.to_owned(),
            Topic {
                topic: name.to_owned(),
                partitions: HashMap::from([(
                    0,
                    Partition {
                        partition: 0,
                        fetchq_cnt: queued,
                        fetch_state: "stopped".to_owned(),
                        consumer_lag_stored: -1,
                        ..Default::default()
                    },
                )]),
                ..Default::default()
            },
        )
    };
    Statistics {
        topics: HashMap::from([topic("units"), topic("units-retry")]),
        cgrp: Some(ConsumerGroup {
            state: "up".to_owned(),
            join_state: "steady".to_owned(),
            assignment_size: 2,
            ..Default::default()
        }),
        ..Default::default()
    }
}
