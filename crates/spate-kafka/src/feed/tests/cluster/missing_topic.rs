//! The feed told by a broker that it does not know one of its topics: a
//! topic that exists is read on, and one the cluster does not list stops the
//! feed.

use super::refetch::refetching;
use super::*;
use crate::feed::attempt::{encode, lock, partition_of};
use crate::feed::startup::TOPIC_WAIT;

const UNKNOWN: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART;
const DENIED: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED;

/// The reason `core` latched with, if it did.
fn stopped_by(core: &Core) -> Option<String> {
    core.lock().signal.latched().map(|e| e.reason().to_owned())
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
    wait_until(HANG, "the follower has read every record", || {
        follower.step();
        counts
            .iter()
            .all(|&(identity, attempts)| lock(&ledger).count(identity) == attempts)
    });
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
        drive(&mut d, "the unit is read or the feed stops", |d| {
            d.core.latched() || !d.core.lock().gating.is_empty()
        });
        let stopped = stopped_by(&core);
        assert_eq!(stopped.is_some(), stops, "{answer:?}: {stopped:?}");
        assert_eq!(core.lock().missing.is_some(), !stops, "{answer:?}");
    }
}

/// Pins the refetch reader's answer to a refused log-start read: an unknown
/// topic is reported and the units are read back, and an authorization failure
/// stops the feed.
#[test]
fn a_refetch_refused_its_log_start_reads_on_unless_denied() {
    for (answer, stops) in [(UNKNOWN, false), (DENIED, true)] {
        let cluster = cluster_with(10);
        let (config, core) = gate_parts(&cluster, "refetch-unknown", SyncClock::system());
        let core = Arc::new(core);
        let mut refetch = refetching(&config, &core, &[2]);
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &[answer]);
        let job = refetch.next_job().expect("a job");
        refetch.run_job(job);
        let stopped = stopped_by(&core);
        assert_eq!(stopped.is_some(), stops, "{answer:?}: {stopped:?}");
        let st = core.lock();
        assert_eq!(st.missing.is_some(), !stops, "{answer:?}");
        assert_eq!(st.gating.len(), usize::from(!stops), "{answer:?}");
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
