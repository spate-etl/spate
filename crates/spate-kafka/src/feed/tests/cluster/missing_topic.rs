//! The feed told by a broker that it does not know one of its topics: a
//! topic that exists is read on, and one the cluster does not list stops the
//! feed.

use super::refetch::refetching;
use super::*;
use crate::feed::attempt::{encode, lock, partition_of};
use crate::feed::startup::TOPIC_WAIT;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};

const UNKNOWN: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART;
const DENIED: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED;

/// The reason `core` latched with, if it did.
fn stopped_by(core: &Core) -> Option<String> {
    core.lock().signal.latched().map(|e| e.reason().to_owned())
}

/// Assert that `lines` report the unknown topic once, with an error that does
/// not say the feed failed.
fn assert_asks_again(lines: &[String]) {
    let asks: Vec<_> = lines
        .iter()
        .filter(|line| line.contains("does not know one of the feed's topics"))
        .collect();
    assert_eq!(asks.len(), 1, "{lines:?}");
    assert!(asks[0].contains("feed error (Retryable)"), "{asks:?}");
}

/// Pins that a follower whose first offset lookup a broker refuses as an
/// unknown topic reads the attempt topic from its start, and reports the
/// answer. Regression for #3219.
#[test]
fn a_follower_refused_its_first_lookup_reads_from_the_start() {
    let cluster = cluster_of(2);
    let brokers = cluster.bootstrap_servers();
    let (config, core) = gate_parts(&cluster, "follower-unknown", SyncClock::system());
    let core = Arc::new(core);
    let writer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    // `units/0/0` hashes to partition 1 of 2, `units/0/2` to 0.
    let counts = [(&b"units/0/0"[..], 2), (&b"units/0/2"[..], 1)];
    for (identity, attempts) in counts {
        for attempt in 1..=attempts {
            writer
                .send(
                    BaseRecord::to(ATTEMPTS)
                        .partition(partition_of(identity, TWO))
                        .key(identity)
                        .payload(&encode(attempt)),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
    }
    writer.flush(Duration::from_secs(30)).unwrap();

    cluster.request_errors(RDKafkaApiKey::ListOffsets, &[UNKNOWN]);
    let mut follower = Follower::new(&config, Arc::clone(&core)).unwrap();
    let ledger = follower.ledger();
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        wait_until(HANG, "the follower has read every record", || {
            follower.step();
            counts
                .iter()
                .all(|&(identity, attempts)| lock(&ledger).count(identity) == attempts)
        });
    });
    assert_asks_again(&lines);
    assert!(core.lock().missing.is_some(), "the answer was not reported");
    assert_eq!(stopped_by(&core), None);
}

/// Pins the group member's answer to a refused offset lookup on a partition
/// with no commit: an unknown topic is reported and the partition is read from
/// its start, and an authorization failure stops the feed. Regression for
/// #3219.
#[test]
fn a_member_refused_its_first_lookup_reads_on_unless_denied() {
    for (answer, stops) in [(UNKNOWN, false), (DENIED, true)] {
        let cluster = cluster_with(1);
        let group = spate_test::unique_name("member-unknown");
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &[answer]);
        let (_config, core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            drive(&mut d, "the unit is read or the feed stops", |d| {
                d.core.latched() || !d.core.lock().gating.is_empty()
            });
        });
        if !stops {
            assert_asks_again(&lines);
        }
        let stopped = stopped_by(&core);
        assert_eq!(stopped.is_some(), stops, "{answer:?}: {stopped:?}");
        assert_eq!(core.lock().missing.is_some(), !stops, "{answer:?}");
    }
}

/// Pins that a log-start read refused as an unknown topic, or for
/// authorization, stops a refetch reader with a unit parked. The unit was read
/// from the topic, and a topic created in its place would have another unit at
/// that offset.
#[test]
fn a_refetch_refused_its_log_start_stops_the_feed() {
    for answer in [UNKNOWN, DENIED] {
        let cluster = cluster_with(10);
        let (config, core) = gate_parts(&cluster, "refetch-unknown", SyncClock::system());
        let core = Arc::new(core);
        let mut refetch = refetching(&config, &core, &[2]);
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &[answer]);
        let job = refetch.next_job().expect("a job");
        refetch.run_job(job);
        assert!(core.latched(), "{answer:?}");
        let st = core.lock();
        assert!(st.missing.is_none(), "{answer:?}");
        assert!(st.gating.is_empty(), "{answer:?}");
    }
}

/// Pins that a topic missing from the cluster stops a feed nothing asks for
/// its depth: the client reports it, and the depth thread's idle turn finds it
/// still unknown once [`TOPIC_WAIT`] has passed.
fn a_missing_topic_stops_an_idle_feed(topic: &str) {
    let cluster = cluster_of(2);
    let group = spate_test::unique_name("topic-gone");
    let section = section_with(
        &group,
        "    topic.metadata.propagation.max.ms: \"1000\"\n    \
         topic.metadata.refresh.interval.ms: \"100\"\n",
    );
    let clock = TestClock::frozen();
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let feed = KafkaFeed::connect_with(
        crate::KafkaFeedConfig::from_section(&section).unwrap(),
        crate::KafkaStoreConfig::new(cluster.bootstrap_servers()),
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        io.handle(),
        Scope::Existence,
        CONNECT_BOUND,
        SyncClock::new(Arc::clone(&clock) as _),
    )
    .unwrap();
    wait_until(HANG, "the feed owns its partitions", || {
        feed.core.lock().tracker.owned().count() == 2
    });
    cluster.topic_error(topic, UNKNOWN).unwrap();
    wait_until(HANG, "a reader reports the topic", || {
        feed.core.lock().missing.is_some()
    });
    assert_eq!(stopped_by(&feed.core), None);
    clock.advance(TOPIC_WAIT);
    wait_until(HANG, "the feed stops", || feed.core.latched());
    assert_eq!(
        stopped_by(&feed.core).unwrap(),
        format!("reading the partitions of `{topic}`")
    );
}

#[test]
fn a_missing_work_topic_stops_an_idle_feed() {
    a_missing_topic_stops_an_idle_feed("units");
}

#[test]
fn a_missing_retry_topic_stops_an_idle_feed() {
    a_missing_topic_stops_an_idle_feed("units-retry");
}

#[test]
fn a_missing_attempt_topic_stops_an_idle_feed() {
    a_missing_topic_stops_an_idle_feed(ATTEMPTS);
}

/// Pins that a member told that a topic it has read is unknown stops the feed
/// at once. A topic created in its place would be read from the old offset.
#[test]
fn a_topic_that_was_read_stops_the_feed_when_it_is_gone() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("member-read");
    let section = section_with(
        &group,
        "    topic.metadata.propagation.max.ms: \"1000\"\n    \
         topic.metadata.refresh.interval.ms: \"100\"\n",
    );
    let config = Trusted::from_section(&section, &cluster.bootstrap_servers()).unwrap();
    let (core, _producer, mut d) =
        crate::feed::parts(&config, TWO, SyncClock::new(TestClock::frozen())).unwrap();
    drive(&mut d, "the unit is read", |d| {
        !d.core.lock().gating.is_empty()
    });
    cluster.topic_error("units", UNKNOWN).unwrap();
    drive(&mut d, "the feed stops", |d| d.core.latched());
    assert!(core.lock().missing.is_none());
    assert!(stopped_by(&core).unwrap().contains("units"));
}

/// Pins that a partition refused its first lookup is not taken for a deleted
/// topic while another topic has been read.
#[test]
fn a_refused_first_lookup_reads_on_beside_a_topic_that_was_read() {
    let cluster = cluster_with(1);
    let group = spate_test::unique_name("member-beside");
    let (_config, core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    drive(&mut d, "the unit is read", |d| {
        !d.core.lock().gating.is_empty()
    });
    rdkafka::ClientContext::error(
        &**d.consumer.context(),
        KafkaError::Global(RDKafkaErrorCode::UnknownTopicOrPartition),
        "Failed to query logical offset BEGINNING: Broker: Unknown topic or partition",
    );
    d.on_error(&KafkaError::MessageConsumption(
        RDKafkaErrorCode::UnknownTopicOrPartition,
    ));
    assert_eq!(stopped_by(&core), None);
    assert!(core.lock().missing.is_some());
}

/// Pins that a member told its topics are unknown before its first assignment
/// reports nothing. The client joins the group once it finds the topics, so a
/// broker that is slow to list them does not stop the feed.
#[test]
fn an_unknown_topic_before_the_first_assignment_is_not_reported() {
    let cluster = cluster_with(1);
    for topic in ["units", "units-retry"] {
        cluster.topic_error(topic, UNKNOWN).unwrap();
    }
    let group = spate_test::unique_name("member-unassigned");
    let (_config, core, _producer, mut d) = parts_for(&cluster.bootstrap_servers(), &group);
    drive(&mut d, "the member is told", |d| {
        d.core.lock().signal.check().is_err()
    });
    let st = core.lock();
    assert!(st.missing.is_none());
    assert!(st.signal.latched().is_none());
}
