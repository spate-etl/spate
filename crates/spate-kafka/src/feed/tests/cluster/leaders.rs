//! Tests of the check for a partition librdkafka left on a broker that does
//! not lead it, on each of the feed's clients, over snapshots placed where
//! librdkafka's callback leaves them.

use super::super::{idle_feed, idle_publisher_over, tp, unreachable_config};
use super::*;
use crate::client::Hooks as _;
use crate::feed::attempt::{encode, lock, partition_of};
use crate::feed::config::Trusted;
use crate::misplaced::testing::{secs, snapshot};
use rdkafka::statistics::Statistics;

/// The snapshot times that take a partition past the default limit.
const PAST_LIMIT: [i64; 3] = [0, 30, 61];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Client {
    Consumer,
    Follower,
    Refetch,
    Producer,
}

const CLIENTS: [Client; 4] = [
    Client::Consumer,
    Client::Follower,
    Client::Refetch,
    Client::Producer,
];

impl Client {
    /// A topic this client judges.
    fn topic(self) -> &'static str {
        match self {
            Client::Follower => ATTEMPTS,
            _ => "units",
        }
    }
}

/// The feed's four checked clients on one core, reaching no broker and with
/// no thread started. The tracker owns partition 0 of the work and retry
/// topics, and a due unit is parked on each.
struct Rig {
    core: Arc<Core>,
    producer: Producer,
    d: Driver,
    follower: Follower,
    refetch: Refetch,
}

impl Rig {
    fn new(config: &Trusted) -> Rig {
        let rig = Rig::unparked(config);
        rig.park(&tp(0), 0);
        rig.park(&retry(0), 0);
        rig.core.lock().parked.mark_due(&BTreeSet::from([0]));
        rig
    }

    /// [`Rig::new`] with no unit parked.
    fn unparked(config: &Trusted) -> Rig {
        let (core, producer, d) =
            super::super::super::parts(config, TWO, SyncClock::system()).unwrap();
        let follower = Follower::new(config, Arc::clone(&core)).unwrap();
        let refetch = Refetch::new(config, Arc::clone(&core))
            .unwrap()
            .with_step(Duration::from_millis(1))
            .with_request_bound(Duration::from_millis(1));
        core.lock().tracker.assign([tp(0), retry(0)]);
        // A full buffer, so `next_job` serves the client and starts no job.
        core.lock().admitting = READY_CAPACITY;
        Rig {
            core,
            producer,
            d,
            follower,
            refetch,
        }
    }

    /// Park the unit at `offset` of `tp`, counted on attempt partition 0 and
    /// not due.
    fn park(&self, tp: &Tp, offset: i64) {
        let mut st = self.core.lock();
        let receipt = st.tracker.deliver(tp, offset).unwrap();
        st.parked.park(tp.clone(), offset, receipt, 0);
    }

    /// Hand `client` one snapshot, and run the turn that reads it.
    fn show(&mut self, client: Client, stats: Statistics) {
        match client {
            Client::Consumer => {
                self.d.consumer.context().stats(stats);
                self.d.publish_stats();
            }
            Client::Follower => {
                self.follower.consumer.context().stats(stats);
                self.follower.step();
            }
            Client::Refetch => {
                self.refetch.consumer.context().stats(stats);
                assert!(self.refetch.next_job().is_none());
            }
            Client::Producer => self.producer.context().stats(stats),
        }
    }

    /// Show `client` partition `partition` of `topic` off its leader until
    /// past the default limit, and return whether the feed latched.
    fn latches_on(&mut self, client: Client, topic: &str, partition: i32) -> bool {
        for at in PAST_LIMIT {
            assert!(!self.core.latched(), "{client:?} latched early");
            self.show(client, snapshot(topic, secs(at), &[(partition, 1, 2)]));
        }
        self.core.latched()
    }

    /// [`latches_on`](Self::latches_on) partition 0 of the client's topic.
    fn latches(&mut self, client: Client) -> bool {
        self.latches_on(client, client.topic(), 0)
    }

    fn reason(&self) -> String {
        let st = self.core.lock();
        let latched = st.signal.latched().expect("latched");
        assert_eq!(latched.kind(), FeedErrorKind::Fatal);
        latched.reason().to_owned()
    }
}

fn retry(partition: i32) -> Tp {
    Tp::new(&Arc::from("units-retry"), partition)
}

/// Pins that each client stops the feed on a partition left off its leader,
/// for every topic it reads or writes, and names the client, the partition,
/// both brokers and what a restart does.
#[test]
fn each_client_stops_the_feed_on_a_partition_off_its_leader() {
    let consumer = "the partition is not being read, and a restart resumes it from its \
                    committed offset";
    let follower = "units counted on the partition cannot be read, and a restart reads the \
                    attempt topic again";
    let refetch = "the partition's parked units are not being read back, and a restart \
                   delivers them again";
    let producer = "writes to the partition time out, and a restart connects again";
    let config = unreachable_config("");
    for (client, topic, name, served, effect) in [
        (
            Client::Consumer,
            "units",
            "the feed's consumer",
            "fetched from",
            consumer,
        ),
        (
            Client::Consumer,
            "units-retry",
            "the feed's consumer",
            "fetched from",
            consumer,
        ),
        (
            Client::Follower,
            ATTEMPTS,
            "the attempt follower",
            "fetched from",
            follower,
        ),
        (
            Client::Refetch,
            "units",
            "the refetch reader",
            "fetched from",
            refetch,
        ),
        (
            Client::Refetch,
            "units-retry",
            "the refetch reader",
            "fetched from",
            refetch,
        ),
        (
            Client::Producer,
            "units",
            "the feed's producer",
            "written through",
            producer,
        ),
        (
            Client::Producer,
            "units-retry",
            "the feed's producer",
            "written through",
            producer,
        ),
        (
            Client::Producer,
            "units-dead",
            "the feed's producer",
            "written through",
            producer,
        ),
        (
            Client::Producer,
            ATTEMPTS,
            "the feed's producer",
            "written through",
            producer,
        ),
    ] {
        let mut rig = Rig::new(&config);
        assert!(rig.latches_on(client, topic, 0), "{client:?} {topic}");
        assert_eq!(
            rig.reason(),
            format!(
                "{name}: partition 0 of {topic:?} has been {served} broker 1, which does not \
                 lead it (broker 2 does), for 61s across 3 statistics snapshots; the client \
                 does not move it back, so {effect}"
            )
        );
    }
}

/// Pins that a partition of the work topic and the same partition of the
/// retry topic are followed apart: two snapshots showing both off their
/// leader are not three.
#[test]
fn the_same_partition_of_two_topics_is_two_runs() {
    let mut rig = Rig::new(&unreachable_config(""));
    let both = |at| {
        let mut stats = snapshot("units", secs(at), &[(0, 1, 2)]);
        let retry = snapshot("units-retry", secs(at), &[(0, 1, 2)]);
        stats.topics.extend(retry.topics);
        stats
    };
    rig.show(Client::Consumer, both(0));
    rig.show(Client::Consumer, both(61));
    assert!(!rig.core.latched(), "{}", rig.reason());
    rig.show(Client::Consumer, both(62));
    assert!(rig.core.latched());
}

/// Pins that the consumer judges only the partitions it owns: a snapshot
/// carries every partition of the topic.
#[test]
fn a_partition_the_consumer_does_not_own_stops_nothing() {
    let mut rig = Rig::new(&unreachable_config(""));
    assert!(!rig.latches_on(Client::Consumer, "units", 1));
    rig.core.lock().tracker.assign([tp(0), tp(1)]);
    assert!(rig.latches_on(Client::Consumer, "units", 1));
}

/// Pins that the refetch reader judges only the partitions with a due unit:
/// it reads no other.
#[test]
fn a_partition_with_no_due_unit_does_not_stop_the_refetch_reader() {
    let mut rig = Rig::unparked(&unreachable_config(""));
    assert!(!rig.latches(Client::Refetch), "no unit is parked");
    rig.park(&tp(0), 0);
    assert!(!rig.latches(Client::Refetch), "the parked unit is not due");
    rig.core.lock().parked.mark_due(&BTreeSet::from([0]));
    assert!(rig.latches(Client::Refetch));
}

/// Pins that the refetch reader checks during a job too, and that a run
/// carries on from one job to the next: a job can end before the limit.
#[test]
fn the_refetch_reader_follows_a_partition_across_its_jobs() {
    let mut rig = Rig::new(&unreachable_config(""));
    rig.refetch = rig.refetch.with_delivery_timeout(Duration::ZERO);
    for at in PAST_LIMIT {
        assert!(!rig.core.latched(), "latched early");
        let now = rig.core.clock().now() + 2 * COMMIT_INTERVAL;
        let job = rig.core.lock().parked.job(now, JOB_UNITS).expect("a job");
        assert_eq!(job.tp, tp(0));
        let stats = snapshot("units", secs(at), &[(0, 1, 2)]);
        rig.refetch.consumer.context().stats(stats);
        rig.refetch.run_job(job);
    }
    assert!(rig.core.latched());
}

/// Pins that the follower checks on a turn that read a message: one with a
/// backlog reads a message on every turn.
#[test]
fn the_follower_checks_on_a_turn_that_reads_a_message() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("follower-turn");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let identity = super::super::identity(&core, 0);
    producer
        .send(
            BaseRecord::to(ATTEMPTS)
                .partition(partition_of(identity.as_bytes(), TWO))
                .key(identity.as_bytes())
                .payload(&encode(3)),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    producer.flush(HANG).unwrap();
    let mut follower = Follower::new(&config, Arc::clone(&core)).unwrap();
    wait_until(HANG, "the follower reads the record", || {
        follower
            .consumer
            .context()
            .stats(snapshot(ATTEMPTS, 0, &[(0, 1, 1)]));
        follower.step();
        lock(&core.ledger).count(identity.as_bytes()) == 3
    });
    assert!(follower.consumer.context().take_stats().is_none());
}

/// Pins that the consumer judges the partitions it owns by topic too: owning
/// partition 0 of the work topic says nothing of the retry topic's.
#[test]
fn owning_a_work_partition_does_not_judge_the_same_retry_partition() {
    let mut rig = Rig::unparked(&unreachable_config(""));
    let _ = rig.core.lock().tracker.revoke(&[retry(0)]);
    assert!(!rig.latches_on(Client::Consumer, "units-retry", 0));
    rig.core.lock().tracker.assign([retry(0)]);
    assert!(rig.latches_on(Client::Consumer, "units-retry", 0));
}

/// Pins that the refetch reader judges due units by topic too: one on
/// partition 0 of the work topic says nothing of the retry topic's.
#[test]
fn a_due_work_unit_does_not_judge_the_same_retry_partition() {
    let mut rig = Rig::unparked(&unreachable_config(""));
    rig.park(&tp(0), 0);
    rig.core.lock().parked.mark_due(&BTreeSet::from([0]));
    assert!(!rig.latches_on(Client::Refetch, "units-retry", 0));
    rig.park(&retry(0), 0);
    rig.core.lock().parked.mark_due(&BTreeSet::from([0]));
    assert!(rig.latches_on(Client::Refetch, "units-retry", 0));
}

/// Pins that a named rack turns the check off for the clients that read,
/// since a broker may point their fetches at a follower, and leaves it on
/// for the producer. An empty one names no rack.
#[test]
fn a_client_rack_turns_the_check_off_for_the_readers_alone() {
    for (rack, readers) in [("az1", false), ("", true)] {
        let config = unreachable_config(&format!("  rdkafka:\n    client.rack: \"{rack}\"\n"));
        for client in CLIENTS {
            let expected = readers || client == Client::Producer;
            assert_eq!(
                Rig::new(&config).latches(client),
                expected,
                "{client:?} with rack {rack:?}"
            );
        }
    }
}

/// Pins that a zero timeout turns the check off for every client.
#[test]
fn a_zero_timeout_turns_the_check_off() {
    for (timeout, latches) in [("0s", false), ("60s", true)] {
        let config = unreachable_config(&format!("  misplaced_partition_timeout: {timeout}\n"));
        for client in CLIENTS {
            assert_eq!(
                Rig::new(&config).latches(client),
                latches,
                "{client:?} at {timeout}"
            );
        }
    }
}

/// Pins that no client stops a feed that stopped receiving, whose close has
/// yet to come, or one whose threads were told to stop: the latch would lose
/// the last commit.
#[test]
fn a_stopping_feed_is_not_stopped_by_the_check() {
    let config = unreachable_config("");
    for client in CLIENTS {
        let mut rig = Rig::new(&config);
        // Kept past the first case, since dropping it sets the stop flag.
        let feed = feed_over(&rig.core, &rig.producer, None);
        feed.stop_receiving();
        assert!(!rig.core.stopped());
        assert!(!rig.latches(client), "{client:?} once receiving stopped");
        rig.core.lock().stopping = false;
        drop(feed);
        assert!(!rig.latches(client), "{client:?} once told to stop");
        rig.core.stop.store(false, Ordering::Release);
        assert!(rig.latches(client), "{client:?} once running");
    }
}

/// Pins that a unit finished before the feed stops is committed though its
/// clients report a partition off its leader meanwhile, on a close after
/// the feed stopped receiving and on a drop without one.
#[test]
fn a_partition_off_its_leader_does_not_lose_the_last_commit() {
    for close in [true, false] {
        let cluster = cluster_with(1);
        let brokers = cluster.bootstrap_servers();
        let group = spate_test::unique_name("off-leader-commit");
        let (config, core, producer, mut d) = parts_for(&brokers, &group);
        let feed = feed_over(&core, &producer, None);
        let admission = admission(&config, &core, &producer, STEP);
        let deliveries = received(&mut d, &feed, admission, 1);
        feed.acknowledge(deliveries[0].receipt).unwrap();
        // `received` stops the admission's threads through the stop flag.
        core.stop.store(false, Ordering::Release);
        if close {
            feed.stop_receiving();
        } else {
            super::super::super::stop(&core);
        }
        for at in PAST_LIMIT {
            let stats = || snapshot("units", secs(at), &[(0, 1, 2)]);
            d.consumer.context().stats(stats());
            d.publish_stats();
            producer.context().stats(stats());
        }
        let mut closing = close.then(|| feed.close(HOUR).expect("a close"));
        ends_answered(&cluster, d);
        if let Some(closing) = &mut closing {
            assert_eq!(closing.try_outcome(), Some(Ok(())));
        }
        assert_eq!(committed(&brokers, &group), Some(1), "close: {close}");
    }
}

/// Pins that once the producer's check stops a feed, or a publish-only
/// handle, a later publish fails Fatal with the reason.
#[test]
fn a_publish_after_the_producers_check_fails_with_its_reason() {
    let feed = idle_feed();
    let publisher = idle_publisher_over(&unreachable_config(""));
    let handles: [(&dyn Feed, &Producer); 2] =
        [(&feed, &feed.producer), (&publisher, publisher.producer())];
    for (handle, producer) in handles {
        for at in PAST_LIMIT {
            let stats = snapshot("units", secs(at), &[(0, 1, 2)]);
            producer.context().stats(stats);
        }
        let err = handle
            .publish(Unit::new("later", b"body".to_vec()))
            .try_outcome()
            .expect("settled")
            .unwrap_err();
        assert_eq!(err.kind(), FeedErrorKind::Fatal);
        assert_eq!(
            err.reason(),
            "the feed's producer: partition 0 of \"units\" has been written through broker 1, \
             which does not lead it (broker 2 does), for 61s across 3 statistics snapshots; the \
             client does not move it back, so writes to the partition time out, and a restart \
             connects again"
        );
    }
}

/// Pins that a feed with statistics off and a timeout set says once that
/// the check is off, and one with neither says nothing.
#[test]
fn statistics_off_under_a_set_timeout_is_logged() {
    for (timeout, expected) in [("60s", 1), ("0s", 0)] {
        let config = unreachable_config(&format!("  misplaced_partition_timeout: {timeout}\n"));
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            let _parts = super::super::super::parts(&config, TWO, SyncClock::system()).unwrap();
        });
        let said = lines
            .iter()
            .filter(|l| l.contains("misplaced_partition_timeout is off"))
            .count();
        assert_eq!(said, expected, "{timeout}: {lines:?}");
    }
}
