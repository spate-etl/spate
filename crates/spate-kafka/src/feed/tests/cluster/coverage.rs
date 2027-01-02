//! The repair of a group that left partitions without an owner.

use super::*;
use crate::client::Owners;
use crate::feed::depth::{Offsets, Partition};
use spate_core::feed::FeedError;

const TOPICS: [&str; 2] = ["units", "units-retry"];
const UNKNOWN: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART;
const KNOWN: RDKafkaRespErr = RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR;

/// Answers a check for a group of one worker from what that worker owns,
/// since the mock describes no group.
struct OneMember<'a>(&'a Core);

impl Offsets for OneMember<'_> {
    fn partitions(&self, _: &Arc<str>) -> Result<Vec<i32>, FeedError> {
        Ok(vec![0])
    }
    fn committed(&self, _: &[Partition]) -> Result<Vec<Offset>, FeedError> {
        unreachable!("a check reads no offset")
    }
    fn listed(&self, _: &[Partition], _: Offset) -> Result<Vec<i64>, FeedError> {
        unreachable!("a check reads no offset")
    }
    fn owners(&self, _: &[&Arc<str>]) -> Result<Option<Owners>, FeedError> {
        let st = self.0.lock();
        let owned = st.tracker.owned();
        Ok(Some(Owners {
            partitions: owned
                .map(|tp| (Arc::clone(&tp.topic), tp.partition))
                .collect(),
            lowest: st.coverage.member().map(str::to_owned),
        }))
    }
}

/// The feed's parts on `clock`. The mock waits for a member that left until
/// its session ends, so the session is the short one of [`section`].
fn short_parts(cluster: &MockKafka, clock: SyncClock) -> (Trusted, Arc<Core>, Producer, Driver) {
    let group = spate_test::unique_name("coverage");
    let config = Trusted::from_section(&section(&group), &cluster.bootstrap_servers()).unwrap();
    let (core, producer, d) = crate::feed::parts(&config, TWO, clock).unwrap();
    (config, core, producer, d)
}

/// Make each of `unknown` unknown to the cluster while the group's leader
/// assigns, list it again, and wait until the feed owns both partitions.
///
/// The join's reply is held while the topics are made unknown. On a runner
/// that stalls past the hold, the group assigns both at once.
fn owns_both_after(unknown: &[&str]) {
    let cluster = cluster_with(1);
    cluster.track_requests();
    cluster.hold_next_reply(1, RDKafkaApiKey::JoinGroup, Duration::from_secs(1));
    let clock = TestClock::frozen();
    let (_config, core, _producer, d) = short_parts(&cluster, SyncClock::new(clock.clone()));
    let (requests, asked) = mpsc::channel();
    let consumer = spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap();
    let checked = Arc::clone(&core);
    let depth = spawn_thread("spate-kafka-feed-depth", move || {
        depth::run(&checked, &OneMember(&checked), &asked);
    })
    .unwrap();
    // Dropped ahead of the handles, which join the threads.
    let requests = requests;
    let stop = StopOnPanic(&core);
    wait_until(HANG, "the join", || {
        cluster.received(RDKafkaApiKey::JoinGroup) >= 1
    });
    for topic in unknown {
        cluster.topic_error(topic, UNKNOWN).unwrap();
    }
    wait_until(HANG, "the first assignment", || {
        core.lock().coverage.check_at().is_some()
    });
    for topic in unknown {
        cluster.topic_error(topic, KNOWN).unwrap();
    }
    clock.advance(Duration::from_secs(5));
    wait_until(HANG, "both partitions owned", || {
        core.lock().tracker.owned().count() == TOPICS.len()
    });
    drop(stop);
    crate::feed::stop(&core);
    drop(requests);
    let deadline = SystemClock.now() + HANG;
    for thread in [consumer, depth] {
        let ended = thread.join_by(deadline, &SystemClock);
        ended.expect("the thread ends").expect("without a panic");
    }
}

/// Pins that a feed whose group leader knew neither topic ends up owning
/// both. Regression for #3231.
#[test]
fn a_feed_assigned_nothing_recovers() {
    owns_both_after(&TOPICS);
}

/// Pins that a feed whose group leader missed the work topic ends up owning
/// it. Regression for #3231.
#[test]
fn a_feed_not_assigned_its_work_topic_recovers() {
    owns_both_after(&["units"]);
}

/// Pins that a feed whose group leader missed the retry topic ends up owning
/// it. Regression for #3231.
#[test]
fn a_feed_not_assigned_its_retry_topic_recovers() {
    owns_both_after(&["units-retry"]);
}

/// A driver that owns both partitions, and its clock.
fn steady(cluster: &MockKafka) -> (Arc<Core>, Driver, Arc<TestClock>) {
    let clock = TestClock::frozen();
    let (_config, core, _producer, mut d) = short_parts(cluster, SyncClock::new(clock.clone()));
    drive(&mut d, "both partitions owned", |d| owns(d) == 2);
    d.waits.lock().unwrap().clear();
    (core, d, clock)
}

/// Ask for a repair under the current assignment, and return its generation.
fn ask(core: &Core) -> u64 {
    let mut st = core.lock();
    let generation = st.tracker.generation();
    st.coverage.ask(generation);
    generation
}

fn rejoined(d: &Driver) -> bool {
    d.waits.lock().unwrap().contains(&Wait::Rejoin)
}

/// Pins that a repair leaves the group, and that the next assignment hands
/// back both partitions.
#[test]
fn a_repair_leaves_the_group_and_joins_it_again() {
    let cluster = cluster_with(1);
    cluster.track_requests();
    let (core, mut d, _clock) = steady(&cluster);
    let generation = ask(&core);
    d.repair();
    drive(&mut d, "both partitions owned again", |d| {
        core.lock().tracker.generation() >= generation + 2 && owns(d) == 2
    });
    assert_eq!(cluster.received(RDKafkaApiKey::LeaveGroup), 1);
    // The repair was taken, so the next turn makes none.
    d.waits.lock().unwrap().clear();
    d.repair();
    assert_eq!(*d.waits.lock().unwrap(), []);
}

/// Pins that a repair leaves the group only once the cluster lists both
/// topics, whichever is missing.
#[test]
fn a_repair_waits_for_both_topics() {
    for topic in TOPICS {
        let cluster = cluster_with(1);
        let (core, mut d, _clock) = steady(&cluster);
        cluster.topic_error(topic, UNKNOWN).unwrap();
        ask(&core);
        d.repair();
        assert!(!rejoined(&d), "{topic}");
        assert!(!core.latched(), "{topic}");
    }
}

/// Pins that a repair asked for under an earlier assignment, or of a feed
/// that is stopping or stopped, reads nothing and leaves nothing.
#[test]
fn a_repair_out_of_date_is_not_made() {
    let cluster = cluster_with(1);
    let (core, mut d, _clock) = steady(&cluster);
    let generation = core.lock().tracker.generation();
    core.lock().coverage.ask(generation - 1);
    d.repair();
    core.lock().stopping = true;
    ask(&core);
    d.repair();
    core.lock().stopping = false;
    crate::feed::stop(&core);
    ask(&core);
    d.repair();
    assert_eq!(*d.waits.lock().unwrap(), []);
}

/// Pins that a feed that stops receiving during either topic read does not
/// leave the group, and sends no further read.
#[test]
fn a_stop_during_a_repair_ends_it() {
    let cluster = cluster_with(1);
    let (core, mut d, _clock) = steady(&cluster);
    for reads in 1..=2 {
        let stopping = Arc::clone(&core);
        let mut left = reads;
        d.on_call = Some(Box::new(move |_| {
            left -= 1;
            if left == 0 {
                stopping.lock().stopping = true;
            }
        }));
        ask(&core);
        d.repair();
        assert!(!rejoined(&d));
        assert_eq!(std::mem::take(&mut *d.waits.lock().unwrap()).len(), reads);
        core.lock().stopping = false;
    }
}

/// Pins that both topic reads share one bound: the second gets what the
/// first left.
#[test]
fn a_repair_s_reads_share_one_bound() {
    let cluster = cluster_with(1);
    let (core, mut d, clock) = steady(&cluster);
    let spent = Duration::from_secs(3);
    d.on_call = Some(Box::new(move |_| clock.advance(spent)));
    ask(&core);
    d.repair();
    assert_eq!(
        *d.waits.lock().unwrap(),
        [
            Wait::Topic(d.call_bound),
            Wait::Topic(d.call_bound - spent),
            Wait::Rejoin
        ]
    );
}

/// Pins what a repair costs: a unit in progress is delivered again, with one
/// more attempt.
#[test]
fn a_repair_uses_one_attempt_of_a_unit_in_progress() {
    let cluster = cluster_with(1);
    let (config, core, producer, mut d) = short_parts(&cluster, SyncClock::system());
    let admission = admission(&config, &core, &producer, STEP);
    let attempts = |core: &Core| core.lock().ready.front().map(|r| r.deliveries);
    drive(&mut d, "the unit is ready", |_| attempts(&core) == Some(1));
    ask(&core);
    d.repair();
    assert!(rejoined(&d));
    drive(&mut d, "the unit is ready again", |_| {
        attempts(&core) == Some(2)
    });
    admission.stop();
}

/// Pins that a revocation and a rebalance error each cancel the check, so that
/// none runs on an assignment the feed gave up.
#[test]
fn giving_up_the_assignment_cancels_the_check() {
    let mut tpl = TopicPartitionList::new();
    for topic in TOPICS {
        tpl.add_partition(topic, 0);
    }
    let lost = Intent::Error(rdkafka::error::RDKafkaErrorCode::UnknownMemberId);
    for intent in [Intent::Revoke(tpl), lost] {
        let cluster = cluster_with(1);
        let (core, mut d, _clock) = steady(&cluster);
        assert!(core.lock().coverage.check_at().is_some());
        let intents = &d.consumer.context().intents;
        intents.lock().unwrap().push_back(intent);
        d.serve_intents();
        assert_eq!(core.lock().coverage.check_at(), None);
    }
}
