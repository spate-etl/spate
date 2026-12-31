//! Unit tests of the backend's pure parts: the cap route, reading a
//! message, classifying a failed write, admitting a unit at the gate,
//! settling a write against the tracker, and the lock discipline around
//! commits.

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
use spate_core::feed::FeedMetricsCtx;
use spate_core::feed::{Feed, FeedErrorKind, Receipt, Unit, confirmation, wake_channel};
use spate_core::metrics::{Meter, MetricRole};
use spate_test::HANG;
use spate_test::{metric_value, unique_name};
use std::cell::RefCell;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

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
fn core_on(cap: u32, clock: Arc<TestClock>) -> Core {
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

fn cap(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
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

/// Pins the cap boundary on a delivery's count: a unit failed on delivery
/// `cap - 1` goes to the retry topic, one failed on delivery `cap`, or past
/// it as after the cap was lowered, to the dead-letter topic.
#[test]
fn a_unit_fails_to_the_dead_letter_topic_from_the_cap() {
    assert_eq!(route(4, cap(5)), Destination::Retry);
    for (deliveries, cap) in [(5, cap(5)), (9, cap(5)), (1, NonZeroU32::MIN)] {
        assert_eq!(
            route(deliveries, cap),
            Destination::DeadLetter(Cause::AttemptCap),
            "{deliveries} under {cap}"
        );
    }
}

/// The headers the feed built for `message`.
fn built(message: &Outgoing) -> &[(String, Option<Vec<u8>>)] {
    match &message.headers {
        OutHeaders::Built(headers) => headers,
        other @ OutHeaders::Received(_) => panic!("{other:?}"),
    }
}

/// Pins that a received list is sent whole on every send, since a failed
/// write is sent again from the same message.
#[test]
fn a_received_header_list_is_sent_whole_on_each_send() {
    let list = (0..2).fold(OwnedHeaders::new(), |list, _| {
        list.insert(Header {
            key: "h",
            value: Some(b"v"),
        })
    });
    let headers = OutHeaders::Received(list);
    assert_eq!(headers.for_send().count(), 2);
    assert_eq!(headers.for_send().count(), 2);
}

/// Pins what a message names: a UTF-8 key, the empty key included, is the
/// unit's id and the value its body, a message with no key takes its own
/// position as its id, and its attempts count under its publish identity: a
/// retry copy's `spate.origin`, a work message's own position. A non-UTF-8
/// key names no unit, and the message is kept as read for the dead-letter
/// topic.
#[test]
fn a_message_names_a_unit_by_its_key() {
    let topics = &core(10).topics;
    let unit_of = |read: Read| match read {
        Read::Unit { unit, identity } => (unit, identity.to_string()),
        other => panic!("{other:?}"),
    };
    let origin = Some(&b"units/3/4"[..]);
    let none = || None;
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            Some(b"day-1"),
            Some(b"body"),
            origin,
            none,
            topics,
        )),
        (Unit::new("day-1", b"body".to_vec()), "units/3/4".to_owned())
    );
    let (unit, identity) = unit_of(read(
        ("units", 1, 5),
        Some(b"empty"),
        None,
        None,
        none,
        topics,
    ));
    assert!(unit.body.is_empty());
    assert_eq!(identity, "units/1/5");
    assert_eq!(
        unit_of(read(
            ("units", 1, 6),
            Some(b""),
            Some(b"raw"),
            None,
            none,
            topics
        )),
        (Unit::new("", b"raw".to_vec()), "units/1/6".to_owned())
    );
    assert_eq!(
        unit_of(read(
            ("units", 2, 9),
            None,
            Some(b"raw"),
            origin,
            none,
            topics
        )),
        (
            Unit::new("units/2/9", b"raw".to_vec()),
            "units/2/9".to_owned()
        )
    );
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            None,
            Some(b"raw"),
            origin,
            none,
            topics
        )),
        (
            Unit::new("units-retry/0/7", b"raw".to_vec()),
            "units/3/4".to_owned()
        )
    );
    assert_eq!(
        unit_of(read(
            ("units-retry", 0, 7),
            None,
            Some(b"raw"),
            None,
            none,
            topics
        )),
        (
            Unit::new("units-retry/0/7", b"raw".to_vec()),
            "units-retry/0/7".to_owned()
        )
    );
    let (unit, identity) = unit_of(read(("units", 0, 3), None, None, None, none, topics));
    assert_eq!(unit, Unit::new("units/0/3", Vec::new()));
    assert_eq!(identity, "units/0/3");
    let key = Some(&[0xff, 0xfe][..]);
    let received = || {
        Some(OwnedHeaders::new().insert(Header {
            key: "h",
            value: None::<&[u8]>,
        }))
    };
    match read(
        ("units-retry", 0, 1),
        key,
        Some(b"raw"),
        origin,
        received,
        topics,
    ) {
        Read::NoUnit(out) => {
            assert_eq!(&*out.topic, "units-retry");
            assert_eq!(out.partition, None);
            assert_eq!(out.key.as_deref(), key);
            assert_eq!(out.payload.as_deref(), Some(&b"raw"[..]));
            let OutHeaders::Received(headers) = &out.headers else {
                panic!("{:?}", out.headers)
            };
            assert_eq!(headers.count(), 1);
            assert_eq!(
                headers.get(0),
                Header {
                    key: "h",
                    value: None
                }
            );
        }
        other => panic!("{other:?}"),
    }
    match read(("units", 0, 2), key, None, None, none, topics) {
        Read::NoUnit(out) => assert!(built(&out).is_empty()),
        other => panic!("{other:?}"),
    }
}

/// Pins the write classes: an over-size message alone is refused, every other
/// code the producer table calls fatal is fatal, and a topic librdkafka has
/// marked missing or no code is retried.
#[test]
fn a_failed_write_is_classified_by_the_sink_table() {
    use crate::error::classify_producer_error;
    use spate_core::error::ErrorClass;
    assert_eq!(
        codes_where(|code| classify_write(Some(code)) == WriteClass::Refused),
        [C::MessageSizeTooLarge]
    );
    assert_eq!(
        codes_where(|code| classify_write(Some(code)) != WriteClass::Retryable),
        codes_where(|code| classify_producer_error(Some(code)) == ErrorClass::Fatal)
    );
    for code in [Some(C::UnknownTopic), None] {
        assert_eq!(classify_write(code), WriteClass::Retryable, "{code:?}");
    }
}

/// Pins the bound on the committed-offset read: a quarter of
/// `max.poll.interval.ms`, at most 10 s, which librdkafka's 300 s default
/// reaches. The interval counts in each spelling librdkafka takes.
#[test]
fn the_committed_offset_read_is_bounded_by_the_poll_interval() {
    let mut cc = raw_config();
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_secs(10)
    );
    cc.set("max.poll.interval.ms", "6000");
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_millis(1500)
    );
    cc.set("max.poll.interval.ms", "600000");
    assert_eq!(
        crate::client::committed_lookup_timeout(&cc),
        Duration::from_secs(10)
    );
    for spelling in ["8000ms", "0x1F40", "8000.5"] {
        cc.set("max.poll.interval.ms", spelling);
        assert_eq!(
            crate::client::committed_lookup_timeout(&cc),
            Duration::from_secs(2),
            "{spelling}"
        );
    }
}

/// A move of `receipt`'s delivery to the retry topic.
fn moving(core: &Core, receipt: Receipt) -> Box<Write> {
    let position = core.lock().tracker.release(receipt).unwrap();
    let unit = Unit::new("u", b"b".to_vec());
    Box::new(Write::Move(Move::new(
        Outgoing::unit(Arc::clone(&core.topics.retry), &unit, 1, None),
        position,
        Destination::Retry,
        Some(unit.id),
        1,
        Finish::Complete,
        &**core.clock(),
    )))
}

fn failure(code: C) -> Failure {
    Failure::of(&KafkaError::MessageProduction(code))
}

/// Pins that a move finishes its offset only on a confirmed report: a
/// retryable failure queues it to be sent again with its offset open, and
/// the confirmed resend finishes it.
#[test]
fn a_move_finishes_its_offset_only_when_confirmed() {
    let core = core(10);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 7).unwrap()
    };
    let write = moving(&core, receipt);
    core.settle(*write, Err(failure(C::MessageTimedOut)));
    let resend = {
        let mut st = core.lock();
        assert_eq!(
            offsets(st.tracker.take_commits()),
            vec![(tp(0), 7)],
            "7 is open"
        );
        assert_eq!(st.resends.len(), 1, "queued to be sent again");
        Box::new(st.resends.pop().unwrap().1)
    };
    core.settle(*resend, Ok(()));
    assert_eq!(
        offsets(core.lock().tracker.take_commits()),
        vec![(tp(0), 8)]
    );
    assert!(core.lock().signal.latched().is_none());
}

/// Pins that a resend is taken once due, and that a move or a tombstone
/// whose partition was given up since is dropped, its offset left for the
/// next owner, whose attempt record a late tombstone would clear.
#[test]
fn a_resend_for_a_partition_given_up_is_dropped() {
    let core = core(10);
    let (kept, dropped, acknowledged) = {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1)]);
        (
            st.tracker.deliver(&tp(0), 1).unwrap(),
            st.tracker.deliver(&tp(1), 1).unwrap(),
            st.tracker.deliver(&tp(1), 2).unwrap(),
        )
    };
    for receipt in [kept, dropped] {
        let write = moving(&core, receipt);
        core.settle(*write, Err(failure(C::MessageTimedOut)));
    }
    let position = core.lock().tracker.release(acknowledged).unwrap();
    let tombstone = Tombstone::new(&core.topics.attempt, &identity(&core, 2), 0, position);
    core.settle(
        Write::Tombstone(tombstone),
        Err(failure(C::MessageTimedOut)),
    );
    let mut st = core.lock();
    st.tracker.revoke(&[tp(1)]);
    let now = core.clock().now();
    assert!(take_due(&mut st, now).is_empty(), "not due yet");
    let due = take_due(&mut st, now + Duration::from_secs(1));
    assert_eq!(due.len(), 1);
    match &due[0] {
        Write::Move(moving) => assert_eq!(moving.position.tp, tp(0)),
        other => panic!("{other:?}"),
    }
    assert!(st.resends.is_empty());
}

/// The first step of the resend schedule. A first wait is never longer.
const FIRST_STEP: Duration = Duration::from_millis(200);

/// The shortest wait the resend schedule draws for `step`, less a nanosecond
/// for the `f64` arithmetic the draw is made in.
fn earliest_wait(step: Duration) -> Duration {
    step.mul_f64(1.0 - DEFAULT_JITTER) - Duration::from_nanos(1)
}

/// Pins that a write failed transiently is due again once its backoff has
/// passed on the feed's clock, and not before.
#[test]
fn a_failed_write_is_due_after_its_backoff_on_the_feed_clock() {
    let core = core(10);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 1).unwrap()
    };
    let now = core.clock().now();
    let write = moving(&core, receipt);
    core.settle(*write, Err(failure(C::MessageTimedOut)));
    let mut st = core.lock();
    let early = now + earliest_wait(FIRST_STEP) - Duration::from_nanos(1);
    assert!(
        take_due(&mut st, early).is_empty(),
        "not due before its backoff"
    );
    assert_eq!(take_due(&mut st, now + FIRST_STEP).len(), 1);
}

/// Pins that an attempt write failed transiently is due again once the first
/// step of its backoff has passed on the feed's clock, and not before.
#[test]
fn a_failed_attempt_write_is_due_after_its_backoff_on_the_feed_clock() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 0);
    let write = admission(&core, entry).expect("admitted below the cap");
    assert!(matches!(write, Write::Attempt(_)), "{write:?}");
    let now = core.clock().now();
    core.settle(write, Err(failure(C::MessageTimedOut)));
    let mut st = core.lock();
    let early = now + earliest_wait(FIRST_STEP) - Duration::from_nanos(1);
    assert!(
        take_due(&mut st, early).is_empty(),
        "not due before its backoff"
    );
    assert_eq!(take_due(&mut st, now + FIRST_STEP).len(), 1);
}

/// Pins how a gate fence settles: confirmed, it changes nothing the feed
/// holds; failed transiently, it is logged and not queued to be sent again;
/// refused as Fatal, it stops the feed naming the fence. Each settle takes it
/// out of the count of fences in flight.
#[test]
fn a_fence_settles_without_finishing_anything() {
    let core = core(10);
    let fence = || Write::fence(&core.topics.attempt, 0);
    core.fences.store(3, Ordering::Release);
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 0);
    core.settle(fence(), Ok(()));
    {
        let mut st = core.lock();
        assert_eq!(st.admitting, 1);
        assert!(st.ready.is_empty());
        assert!(st.tracker.held(entry.receipt).is_some());
    }
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        core.settle(fence(), Err(failure(C::MessageTimedOut)));
    });
    assert!(core.lock().resends.is_empty(), "queued to be sent again");
    assert!(!core.latched());
    assert!(
        lines
            .iter()
            .any(|l| l.contains("writing a fence failed; it is not sent again")),
        "{lines:#?}"
    );
    core.settle(fence(), Err(failure(C::TopicAuthorizationFailed)));
    let reason = core
        .lock()
        .signal
        .latched()
        .cloned()
        .unwrap()
        .reason()
        .to_owned();
    assert!(
        reason.contains("writing a fence to `units-attempts` failed"),
        "{reason}"
    );
    assert_eq!(core.fences.load(Ordering::Acquire), 0);
}

/// Pins that a write failed transiently is not queued to be sent again once
/// the feed has stopped.
#[test]
fn a_write_failed_on_a_stopped_feed_is_not_sent_again() {
    let core = core(10);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 1).unwrap()
    };
    let write = moving(&core, receipt);
    core.stop.store(true, Ordering::Release);
    core.settle(*write, Err(failure(C::MessageTimedOut)));
    assert!(core.lock().resends.is_empty());
}

/// Pins that a confirmed move logs how long it took on the feed's clock,
/// from its first enqueue.
#[test]
fn a_confirmed_move_logs_its_time_on_the_feed_clock() {
    let clock = TestClock::frozen();
    let core = core_on(10, Arc::clone(&clock));
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 1).unwrap()
    };
    let write = moving(&core, receipt);
    clock.advance(Duration::from_secs(3));
    let logged =
        spate_test::capture_logs(tracing::Level::DEBUG, || core.settle(*write, Ok(()))).join("\n");
    assert!(
        logged.contains(
            "a failed unit was written to the retry topic unit=\"u\" deliveries=1 confirmed_in=3s"
        ),
        "{logged}"
    );
}

/// Pins that each line naming a unit prints an id at the bound whole and cuts
/// a longer one there, and that a unit dead-lettered unread keeps its whole id
/// as the key.
#[test]
fn a_line_naming_a_unit_cuts_a_long_id() {
    const LINES: [&str; 5] = [
        "writing a failed unit to the retry topic",
        "writing a unit to the dead-letter topic at its attempt cap",
        "a unit's recorded attempts reached the attempt cap",
        "a failed unit was written to the retry topic",
        "a message was written to the dead-letter topic",
    ];
    let kept = "é".repeat(SHOWN_ID_CHARS);
    for (id, shown) in [
        (kept.clone(), kept.clone()),
        (format!("{kept}x"), format!("{kept}…")),
    ] {
        let feed = idle_feed();
        let core = &feed.core;
        core.lock().tracker.assign([tp(0)]);
        let hand = |offset, deliveries| {
            let mut st = core.lock();
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            let mut unit = ready(core, receipt, offset);
            unit.unit.id.clone_from(&id);
            unit.deliveries = deliveries;
            st.handed.insert(receipt, unit);
            receipt
        };
        let retried = hand(0, 1);
        let capped = hand(1, core.attempt_cap.get());
        let mut unread = gated(core, 2);
        unread.unit.id.clone_from(&id);
        recorded(core, &unread.identity, core.attempt_cap.get());
        let retry = {
            let receipt = core.lock().tracker.deliver(&tp(0), 3).unwrap();
            let mut write = moving(core, receipt);
            let Write::Move(moving) = &mut *write else {
                panic!("{write:?}")
            };
            moving.unit = Some(id.clone());
            write
        };
        let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
            feed.fail(retried, "why").unwrap();
            feed.fail(capped, "why").unwrap();
            let dead = admission(core, unread).expect("moved at the cap");
            let Write::Move(moving) = &dead else {
                panic!("{dead:?}")
            };
            assert_eq!(moving.message.key.as_deref(), Some(id.as_bytes()));
            core.settle(dead, Ok(()));
            core.settle(*retry, Ok(()));
        });
        for text in LINES {
            let line = lines.iter().find(|l| l.contains(text));
            let line = line.unwrap_or_else(|| panic!("no line {text:?}"));
            assert!(
                line.contains(&format!("unit=\"{shown}\" ")),
                "{text}: a line of {} characters",
                line.chars().count()
            );
        }
    }
}

/// Pins that the line for a dead-lettered message that names no unit has an
/// empty id.
#[test]
fn a_line_for_a_message_with_no_unit_has_an_empty_id() {
    let core = core(10);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 1).unwrap()
    };
    let mut write = moving(&core, receipt);
    let Write::Move(moving) = &mut *write else {
        panic!("{write:?}")
    };
    moving.to = Destination::DeadLetter(Cause::NoUnit);
    moving.unit = None;
    let logged =
        spate_test::capture_logs(tracing::Level::INFO, || core.settle(*write, Ok(()))).join("\n");
    assert!(
        logged.contains("a message was written to the dead-letter topic unit=\"\" "),
        "{logged}"
    );
}

/// Pins that a confirmed attempt write logs how long it took on the feed's
/// clock, from its first enqueue.
#[test]
fn a_confirmed_attempt_logs_its_time_on_the_feed_clock() {
    let clock = TestClock::frozen();
    let core = core_on(10, Arc::clone(&clock));
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 0);
    let write = attempt_write(&core, entry);
    clock.advance(Duration::from_secs(3));
    let logged =
        spate_test::capture_logs(tracing::Level::TRACE, || core.settle(write, Ok(()))).join("\n");
    assert!(
        logged.contains("a unit's attempt was recorded confirmed_in=3s"),
        "{logged}"
    );
}

/// Pins that a fatal write report stops the feed, drops the writes queued
/// to be sent again, and leaves the offset open.
#[test]
fn a_fatal_write_report_stops_the_feed() {
    let core = core(10);
    let (first, second) = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        (
            st.tracker.deliver(&tp(0), 1).unwrap(),
            st.tracker.deliver(&tp(0), 2).unwrap(),
        )
    };
    let queued = moving(&core, first);
    core.settle(*queued, Err(failure(C::QueueFull)));
    let fatal = moving(&core, second);
    core.settle(*fatal, Err(failure(C::UnknownTopicOrPartition)));
    let mut st = core.lock();
    let latched = st.signal.latched().unwrap();
    assert_eq!(latched.kind(), FeedErrorKind::Fatal);
    assert_eq!(
        spate_core::error::find_source::<KafkaError>(latched),
        Some(&KafkaError::MessageProduction(C::UnknownTopicOrPartition))
    );
    assert!(st.resends.is_empty());
    assert_eq!(offsets(st.tracker.take_commits()), vec![(tp(0), 1)]);
}

/// Pins how a publish settles: confirmed, refused for an over-size message
/// with the feed still running, retryable, or fatal with the feed stopped.
#[test]
fn a_publish_settles_by_its_report() {
    let core = core(10);
    let settle = |outcome| {
        let (confirmer, mut confirmation) = confirmation();
        let message = Outgoing::unit(
            Arc::clone(&core.topics.work),
            &Unit::new("u", Vec::new()),
            0,
            None,
        );
        core.settle(Write::Publish { message, confirmer }, outcome);
        confirmation.try_outcome().unwrap()
    };
    assert!(settle(Ok(())).is_ok());
    let refused = settle(Err(failure(C::MessageSizeTooLarge))).unwrap_err();
    assert_eq!(refused.kind(), FeedErrorKind::Refused);
    assert_eq!(
        spate_core::error::find_source::<KafkaError>(&refused),
        Some(&KafkaError::MessageProduction(C::MessageSizeTooLarge))
    );
    assert!(core.lock().signal.latched().is_none());
    let retry = settle(Err(failure(C::MessageTimedOut))).unwrap_err();
    assert_eq!(retry.kind(), FeedErrorKind::Retryable);
    let fatal = settle(Err(failure(C::TopicAuthorizationFailed))).unwrap_err();
    assert_eq!(fatal.kind(), FeedErrorKind::Fatal);
    assert!(core.lock().signal.latched().is_some());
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

/// Pins that a revocation's commit runs with the state lock released, and
/// that the revoked partition's buffered units leave the buffer first.
#[test]
fn a_revocation_commits_with_the_lock_released() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1)]);
        for (partition, offset) in [(0, 4), (1, 9)] {
            let receipt = st.tracker.deliver(&tp(partition), offset).unwrap();
            let ready = ready(&core, receipt, offset);
            st.ready.push_back(ready);
        }
    }
    let mut committed = None;
    commit_revoked(&core, &[tp(0)], |points| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the commit"
        );
        committed = Some(offsets(points.to_vec()));
    });
    assert_eq!(committed, Some(vec![(tp(0), 4)]));
    let st = core.lock();
    assert_eq!(st.ready.len(), 1);
    assert_eq!(st.ready[0].receipt, Receipt(2));
}

/// Pins that a position is read with the state lock released, once for each
/// owned partition and for no revoked one, and that what it reads reaches the
/// tracker.
#[test]
fn a_position_is_read_with_the_lock_released() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0), tp(1), tp(2)]);
        st.tracker.revoke(&[tp(2)]);
    }
    let mut read = Vec::new();
    retire_offsets(&core, |tp| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the read"
        );
        read.push(tp.clone());
        (Offset::Offset(4), -1)
    });
    read.sort();
    assert_eq!(read, [tp(0), tp(1)]);
    let st = core.lock();
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(4));
    assert_eq!(st.tracker.commit_point(&tp(2)), None);
}

/// Pins that the periodic commit runs with the state lock released, and
/// that a failed commit leaves its points to be taken again.
#[test]
fn a_failed_periodic_commit_is_taken_again() {
    let core = core(10);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 3).unwrap();
        assert!(st.tracker.acknowledge(receipt));
    }
    commit_moved(&core, |points| {
        assert!(
            core.state.try_lock().is_ok(),
            "the lock is held across the commit"
        );
        assert_eq!(offsets(points.to_vec()), [(tp(0), 4)]);
        false
    });
    let mut again = None;
    commit_moved(&core, |points| {
        again = Some(offsets(points.to_vec()));
        true
    });
    assert_eq!(again, Some(vec![(tp(0), 4)]));
    commit_moved(&core, |points| panic!("nothing moved: {points:?}"));
}

/// Pins the headers a unit is written with: none on a publish, and on a
/// moved copy the count of the delivery moved and the unit's publish
/// identity.
#[test]
fn a_unit_is_written_with_its_count() {
    let unit = Unit::new("day-1", b"body".to_vec());
    let first = Outgoing::unit(Arc::from("units"), &unit, 0, None);
    assert_eq!(first.key.as_deref(), Some(&b"day-1"[..]));
    assert_eq!(first.payload.as_deref(), Some(&b"body"[..]));
    assert!(built(&first).is_empty());
    let origin = identity(&core(10), 7);
    let retried = Outgoing::unit(Arc::from("units-retry"), &unit, 3, Some(&origin));
    assert_eq!(
        built(&retried),
        [
            (DELIVERIES_HEADER.to_owned(), Some(b"3".to_vec())),
            ("spate.origin".to_owned(), Some(b"units/0/7".to_vec())),
        ]
    );
}

/// Pins that the feed producer's context logs each error callback once, a
/// repeat of the previous one included.
#[test]
fn a_producer_error_event_is_logged_once() {
    use crate::client::Hooks;
    const DOWN: &str = "1/1 brokers are down";
    let context = FeedProducerHooks::new(Arc::new(core(10)));
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        for _ in 0..2 {
            context.error(KafkaError::Global(C::AllBrokersDown), DOWN, None);
        }
    });
    let logged = lines.iter().filter(|line| line.contains(DOWN)).count();
    assert_eq!(logged, 2, "two events, one line each: {lines:#?}");
    assert!(
        lines.iter().all(|line| !line.contains("consumer=")),
        "a producer's lines name no consumer: {lines:#?}"
    );
}

/// The feed producer stops the feed on a fatal error, and on a rejection
/// whose deciding text lies past the quote bound, and quotes the text cut.
#[test]
fn a_producer_stop_quotes_the_text_cut_to_the_bound() {
    use crate::client::Hooks;
    use spate_core::error::REPLY_TEXT_MAX_CHARS;
    let latched = |code, text: &str| {
        let core = Arc::new(core(10));
        FeedProducerHooks::new(Arc::clone(&core)).error(KafkaError::Global(code), text, None);
        core.lock().signal.latched().map(|e| e.reason().to_owned())
    };
    let kept = "é".repeat(REPLY_TEXT_MAX_CHARS);
    assert_eq!(
        latched(C::Fatal, &format!("{kept}tail")).as_deref(),
        Some(format!("the feed's producer stopped: {kept}…").as_str())
    );
    let (text, quoted) = crate::testutil::late_tls_rejection();
    assert_eq!(
        latched(C::SSL, &text).as_deref(),
        Some(format!("the client's credential or TLS handshake was rejected: {quoted}").as_str())
    );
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

/// A latched feed answers a depth read with the latched error itself, since
/// the depth thread may be the thread that ended. Regression for #1760.
#[test]
fn a_latched_feed_answers_a_depth_read_with_its_error() {
    use spate_core::feed::DepthOf;
    let feed = idle_feed();
    feed.core.latch("the depth thread ended");
    let mut reading = feed.read_depth(DepthOf::DeadLetters).expect("a reading");
    let e = reading.try_outcome().expect("settled").unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal);
    assert!(e.reason().contains("the depth thread ended"), "{e}");
}

/// Pins that the publish-only handle reports no depth, since it reads
/// nothing, so a bounded job refuses it at startup.
#[test]
fn a_publish_only_handle_reports_no_depth() {
    use spate_core::feed::DepthOf;
    let publisher = idle_publisher();
    assert!(publisher.read_depth(DepthOf::Feed).is_none());
    assert!(publisher.read_depth(DepthOf::DeadLetters).is_none());
}

/// Pins the publisher's receive side: it names the `kafka` backend, does
/// not hand back, refuses a read as Fatal naming the worker's constructor,
/// names no delivery for a receipt, and keeps no waker.
#[test]
fn a_publisher_answers_the_receive_side() {
    let publisher = idle_publisher();
    assert_eq!(publisher.component_type(), "kafka");
    assert!(!publisher.hands_back());
    let err = publisher.receive(8).unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert!(
        err.reason().contains("KafkaFeed::connect"),
        "{}",
        err.reason()
    );
    for outcome in [
        publisher.renew(Receipt(1)),
        publisher.acknowledge(Receipt(1)),
        publisher.fail(Receipt(1), "why"),
    ] {
        assert_eq!(outcome.unwrap_err().kind(), FeedErrorKind::Gone);
    }
    let (waker, park) = wake_channel();
    publisher.set_waker(waker);
    assert!(!park.park(Duration::ZERO), "woken");
    publisher.core().latch("x");
    assert!(!park.park(Duration::ZERO), "a latch woke the waker");
}

/// Pins that a publisher whose feed latched refuses every later publish
/// at once with the latched error.
#[test]
fn a_latched_publisher_refuses_every_later_publish() {
    let publisher = idle_publisher();
    publisher.core().latch("x");
    let mut confirmation = publisher.publish(Unit::new("u", b"body".to_vec()));
    let err = confirmation.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "x");
}

/// Pins that a publisher's `Debug` prints no passthrough value.
#[cfg(feature = "tls")]
#[test]
fn a_publishers_debug_prints_no_rdkafka_value() {
    let mut config = crate::KafkaFeedConfig::new(
        "workers",
        "units",
        "units-retry",
        "units-dead",
        "units-attempts",
    );
    config.statistics_interval = Duration::ZERO;
    let mut store = crate::KafkaStoreConfig::new("127.0.0.1:1");
    for (key, value) in [
        ("security.protocol", "sasl_plaintext"),
        ("sasl.mechanism", "PLAIN"),
        ("sasl.username", "u"),
        ("sasl.password", "hunter2"),
    ] {
        store.rdkafka.insert(key.to_owned(), value.into());
    }
    let config = Trusted::new(
        config,
        store,
        spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
        &FeedRole::ALL,
    )
    .unwrap();
    let publisher = idle_publisher_over(&config);
    let shown = format!("{publisher:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
    assert!(shown.contains("units"), "{shown}");
}

/// Hand the producer context of `publisher` one error callback, as
/// rdkafka's poll does.
fn report_error(publisher: &KafkaFeedPublisher, code: C, text: &str) {
    use rdkafka::client::ClientContext as _;
    use rdkafka::producer::Producer as _;
    publisher
        .producer()
        .context()
        .error(KafkaError::Global(code), text);
}

/// Pins that a rejected credential or TLS handshake the producer reports
/// after connect stops the feed, and a later publish fails Fatal with the
/// rejection's text.
#[test]
fn a_rejection_the_feed_producer_reports_latches_the_feed() {
    for (code, text) in [
        (
            C::Authentication,
            "SASL authentication error: Authentication failed: Invalid username or password",
        ),
        (
            C::SaslAuthenticationFailed,
            "Broker: SASL Authentication failed: Invalid username or password",
        ),
        (
            C::SSL,
            "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: ssl/tls alert handshake \
             failure: SSL alert number 40 (after 0ms in state SSL_HANDSHAKE)",
        ),
    ] {
        let publisher = idle_publisher();
        report_error(&publisher, code, text);
        assert!(publisher.core().latched(), "{code:?}");
        let err = publisher
            .publish(Unit::new("u", b"body".to_vec()))
            .try_outcome()
            .expect("settled")
            .unwrap_err();
        assert_eq!(err.kind(), FeedErrorKind::Fatal);
        assert!(err.reason().ends_with(text), "{}", err.reason());
    }
}

/// Pins that a SASL mechanism handshake that failed on a local error, such
/// as a dropped connection, does not stop the feed.
#[test]
fn a_local_sasl_handshake_failure_does_not_latch_the_feed() {
    let publisher = idle_publisher();
    report_error(
        &publisher,
        C::Authentication,
        "SASL mechanism handshake failed: Local: Broker transport failure",
    );
    assert!(!publisher.core().latched());
}

/// Pins that a fatal producer error stops the feed with its cause, so a
/// later publish fails Fatal naming it, for librdkafka's fatal code and for
/// the cause's code rdkafka reports it under. Any other code stops the feed
/// only when it reports a rejection.
#[test]
fn a_fatal_producer_error_latches_the_feed_with_its_cause() {
    use crate::error::{ends_idempotent_producer, rejection};
    let text = "Failed to acquire idempotence PID from broker 127.0.0.1:9092/1: Broker: \
                Cluster authorization failed";
    for code in codes_where(ends_idempotent_producer) {
        let publisher = idle_publisher();
        report_error(&publisher, code, text);
        let err = publisher
            .publish(Unit::new("u", b"body".to_vec()))
            .try_outcome()
            .expect("settled")
            .unwrap_err();
        assert_eq!(err.kind(), FeedErrorKind::Fatal, "{code:?}");
        assert!(
            err.reason().contains("Cluster authorization failed"),
            "{}",
            err.reason()
        );
        assert!(
            spate_core::error::find_source::<KafkaError>(&err).is_some(),
            "{code:?}: {err:?}"
        );
    }
    let publisher = RefCell::new(idle_publisher());
    let latching = codes_where(|code| {
        report_error(&publisher.borrow(), code, text);
        let latched = publisher.borrow().core().latched();
        if latched {
            publisher.replace(idle_publisher());
        }
        latched
    });
    assert_eq!(
        latching,
        codes_where(|code| ends_idempotent_producer(code) || rejection(code, text))
    );
}

/// Pins that a publish whose enqueue librdkafka refuses inline as fatal
/// settles Fatal and latches the core it was published through, so the
/// publish path holds no state lock across the send.
#[test]
fn an_inline_fatal_enqueue_settles_without_deadlock() {
    use rdkafka::producer::Producer as _;
    use rdkafka::types::RDKafkaRespErr;
    let config = unreachable_config("");
    let owner = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = Arc::new(
        config
            .base(false)
            .create::<super::write::Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(&owner)),
            )
            .unwrap(),
    );
    crate::testutil::raise_fatal(
        producer.client(),
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED,
        c"by test",
    );
    // A core no callback has latched yet, as between librdkafka raising the
    // fatal error and the poll thread reporting it.
    let fresh = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let (core, sender) = (Arc::clone(&fresh), Arc::clone(&producer));
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut confirmation =
            super::publish_unit(&core, &sender, &Unit::new("u", b"body".to_vec()));
        let _ = tx.send(confirmation.try_outcome());
    });
    let outcome = rx
        .recv_timeout(HANG)
        .expect("publish_unit did not return: the state lock is held across the send");
    let err = outcome.expect("settled inline").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert!(fresh.latched());
}
/// A store `tls.root_ca` the feed cannot read, missing or holding no
/// certificate, refuses the worker and the publisher as a config error at the
/// key, with core's reason, before either builds a client.
#[cfg(feature = "tls")]
#[test]
fn an_unreadable_root_ca_refuses_the_worker_and_the_publisher() {
    let dir = tempfile::tempdir().unwrap();
    let not_pem = dir.path().join("not.pem");
    std::fs::write(&not_pem, "not a certificate").unwrap();
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let config = crate::KafkaFeedConfig::new(
        "workers",
        "units",
        "units-retry",
        "units-dead",
        "units-attempts",
    );
    for root_ca in [dir.path().join("missing.pem"), not_pem] {
        let mut store = crate::KafkaStoreConfig::new("127.0.0.1:1");
        store
            .rdkafka
            .insert("security.protocol".to_owned(), "ssl".into());
        store.tls.root_ca = Some(root_ca.clone());
        let name = root_ca.file_name().unwrap().to_str().unwrap();
        for err in [
            KafkaFeed::connect(config.clone(), store.clone(), io.handle()).unwrap_err(),
            KafkaFeedPublisher::connect(config.clone(), store, io.handle()).unwrap_err(),
        ] {
            assert_eq!(err.kind(), ConnectErrorKind::Config, "{err}");
            let msg = err.to_string();
            assert!(msg.contains("kafka.tls.root_ca: "), "{msg}");
            assert!(msg.contains(name), "{msg}");
        }
    }
}

/// Pins that the worker and the publisher check the config they are given
/// before they build a client: a retry topic equal to the work topic is
/// refused as a config error, where a connect that skipped the check would
/// reach no broker and end at the bound as unavailable.
#[test]
fn the_worker_and_the_publisher_refuse_a_config_validate_refuses() {
    let config =
        crate::KafkaFeedConfig::new("workers", "units", "units", "units-dead", "units-attempts");
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let bound = Duration::from_secs(1);
    for err in [
        KafkaFeed::connect_with(
            config.clone(),
            crate::KafkaStoreConfig::new("127.0.0.1:1"),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            super::startup::Scope::All,
            bound,
            SyncClock::system(),
        )
        .unwrap_err(),
        KafkaFeedPublisher::connect_with(
            config,
            crate::KafkaStoreConfig::new("127.0.0.1:1"),
            spate_core::config::SectionPath::unplaced(crate::client::COMPONENT_TYPE),
            io.handle(),
            super::startup::Scope::All,
            bound,
        )
        .unwrap_err(),
    ] {
        assert_eq!(err.kind(), ConnectErrorKind::Config, "{err}");
        assert_eq!(
            err.to_string(),
            "feed.kafka.retry_topic: must differ from `topic`"
        );
    }
}

/// Buffer one unit of partition 0 for `feed`'s reader.
fn buffer_one(feed: &KafkaFeed) {
    let mut st = feed.core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
    let ready = ready(&feed.core, receipt, 0);
    st.ready.push_back(ready);
}

/// Pins that a transient consumer error is returned by the next `receive`
/// alone, ahead of the units buffered, and that the call after it returns
/// those units.
#[test]
fn a_transient_consumer_error_is_returned_once() {
    let feed = idle_feed();
    buffer_one(&feed);
    feed.core
        .lock()
        .signal
        .fail_soon(spate_core::feed::FeedError::new(
            FeedErrorKind::Retryable,
            "broker down",
        ));
    let error = feed.receive(8).unwrap_err();
    assert_eq!(error.kind(), FeedErrorKind::Retryable);
    assert_eq!(feed.receive(8).unwrap().len(), 1);
}

/// Pins that a waker set while units are buffered is woken at once, and one
/// set with none buffered is not.
#[test]
fn a_waker_set_with_units_buffered_wakes_at_once() {
    let feed = idle_feed();
    let (idle, idle_park) = wake_channel();
    feed.set_waker(idle);
    assert!(
        !idle_park.park(Duration::ZERO),
        "woken with nothing buffered"
    );
    buffer_one(&feed);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(park.park(Duration::ZERO), "not woken");
}

/// Pins that the feed logs its stop once, at the first latch, and that a
/// later latch keeps the first error.
#[test]
fn a_feed_logs_its_stop_once() {
    let core = core(10);
    let mut errors = Vec::new();
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        errors.push(core.latch("first"));
        errors.push(core.latch("second"));
    });
    let logged = lines
        .iter()
        .filter(|line| line.contains("the Kafka feed stopped"))
        .count();
    assert_eq!(logged, 1, "one stop, one line: {lines:#?}");
    assert_eq!(errors[1], errors[0]);
}

/// Pins that a `receive` leaving units buffered wakes the reader again, and
/// one that empties the buffer does not.
#[test]
fn a_receive_leaving_units_buffered_wakes_the_reader_again() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        for offset in 0..2 {
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            let ready = ready(&feed.core, receipt, offset);
            st.ready.push_back(ready);
        }
    }
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(park.park(Duration::ZERO), "not woken at the waker's set");

    assert_eq!(feed.receive(1).unwrap().len(), 1);
    assert!(
        park.park(Duration::ZERO),
        "a unit left buffered woke nothing"
    );
    assert_eq!(feed.receive(1).unwrap().len(), 1);
    assert!(
        !park.park(Duration::ZERO),
        "an emptied buffer woke the reader"
    );
}

/// Pins that `renew` keeps a handed receipt, answers a receipt the feed no
/// longer holds as gone, and answers every receipt with the latched error
/// once the feed latches.
#[test]
fn renew_keeps_a_held_receipt_until_the_feed_latches() {
    let feed = idle_feed();
    buffer_one(&feed);
    let receipt = feed.receive(1).unwrap().pop().unwrap().receipt;
    assert_eq!(feed.renew(receipt), Ok(()));
    let unknown = feed.renew(Receipt(u64::MAX)).unwrap_err();
    assert_eq!(unknown.kind(), FeedErrorKind::Gone);

    let latched = feed.core.latch("probe");
    assert_eq!(feed.renew(receipt), Err(latched));
}

/// Pins the gate's two answers: a unit recorded below the cap is admitted
/// with an attempt write of the recorded count plus one, to its attempt
/// partition, its receipt still held; a unit recorded at the cap moves to
/// the dead-letter topic, unread, with the recorded count in its
/// `spate.deliveries` header, its receipt released, and its offset
/// finishes on a tombstone. Both offsets stay unfinished.
#[test]
fn a_unit_is_admitted_below_the_cap_and_dead_lettered_at_it() {
    let core = core(3);
    core.lock().tracker.assign([tp(0)]);
    let below = gated(&core, 0);
    let at = gated(&core, 1);
    recorded(&core, &below.identity, 2);
    recorded(&core, &at.identity, 3);
    let (below_receipt, at_receipt) = (below.receipt, at.receipt);
    let (below_id, at_id) = (below.identity.clone(), at.identity.clone());

    match admission(&core, below) {
        Some(Write::Attempt(attempt)) => {
            assert_eq!(attempt.attempts, 3);
            assert_eq!(&*attempt.message.topic, "units-attempts");
            assert_eq!(
                attempt.message.partition,
                Some(attempt_partition(&core, &below_id))
            );
            assert_eq!(attempt.message.key.as_deref(), Some(below_id.as_bytes()));
            assert_eq!(
                decode("units-attempts", 0, 0, attempt.message.payload.as_deref()),
                Ok(Entry::Count(3))
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(core.lock().tracker.held(below_receipt).is_some());
    assert_eq!(core.lock().admitting, 2, "the attempt write is in flight");

    match admission(&core, at) {
        Some(Write::Move(moving)) => {
            assert_eq!(moving.to, Destination::DeadLetter(Cause::AttemptCap));
            assert_eq!(moving.finish, Finish::Tombstone(at_id.clone()));
            assert_eq!(&*moving.message.topic, "units-dead");
            assert!(
                built(&moving.message)
                    .contains(&("spate.origin".to_owned(), Some(at_id.as_bytes().to_vec())))
            );
            assert!(
                built(&moving.message)
                    .contains(&(DELIVERIES_HEADER.to_owned(), Some(b"3".to_vec()))),
                "the copy carries the recorded count"
            );
        }
        other => panic!("{other:?}"),
    }
    let mut st = core.lock();
    assert!(st.tracker.held(at_receipt).is_none());
    assert_eq!(st.admitting, 1);
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(0));
}

/// Pins that acknowledging a unit leaves its offset unfinished until the
/// tombstone of its attempt record is confirmed.
#[test]
fn an_acknowledged_unit_finishes_only_once_its_tombstone_is_confirmed() {
    let feed = idle_feed();
    buffer_one(&feed);
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    let position = feed.core.lock().tracker.held(delivery.receipt).unwrap();
    feed.acknowledge(delivery.receipt).unwrap();
    assert_eq!(feed.core.lock().tracker.commit_point(&tp(0)), Some(0));

    let identity = identity(&feed.core, 0);
    let partition = attempt_partition(&feed.core, &identity);
    let tombstone = Tombstone::new(&feed.core.topics.attempt, &identity, partition, position);
    assert_eq!(tombstone.message.payload, None);
    assert_eq!(tombstone.message.partition, Some(partition));
    feed.core.settle(Write::Tombstone(tombstone), Ok(()));
    assert_eq!(feed.core.lock().tracker.commit_point(&tp(0)), Some(1));
}

/// Pins that acknowledging a receipt the feed does not hold, or one whose
/// partition was given up since it was handed out, answers Gone and sends
/// no tombstone.
#[test]
fn acknowledging_a_receipt_no_longer_held_is_gone() {
    let feed = idle_feed();
    assert_eq!(
        feed.acknowledge(Receipt(99)).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
    buffer_one(&feed);
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    feed.core.lock().tracker.revoke(&[tp(0)]);
    assert_eq!(
        feed.acknowledge(delivery.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

/// A move of the unit at `offset` of `tp(0)` to the dead-letter topic,
/// finished by a tombstone.
fn dead_lettering(core: &Core, offset: i64) -> Write {
    let position = {
        let mut st = core.lock();
        let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
        st.tracker.release(receipt).unwrap()
    };
    let unit = Unit::new("u", b"b".to_vec());
    let identity = identity(core, offset);
    Write::Move(Move::new(
        Outgoing::unit(
            Arc::clone(&core.topics.dead_letter),
            &unit,
            3,
            Some(&identity),
        ),
        position,
        Destination::DeadLetter(Cause::AttemptCap),
        Some(unit.id),
        3,
        Finish::Tombstone(identity),
        &**core.clock(),
    ))
}

/// Pins that a confirmed dead-letter write queues the tombstone of the
/// unit's attempt record for the consumer thread to send, and finishes
/// nothing itself; and that a dead-letter write confirmed on a stopped
/// feed queues nothing.
#[test]
fn a_dead_lettered_unit_finishes_only_once_its_tombstone_is_confirmed() {
    let core = core(3);
    core.lock().tracker.assign([tp(0)]);
    let write = dead_lettering(&core, 4);
    core.settle(write, Ok(()));
    let tombstone = {
        let mut st = core.lock();
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(4));
        assert_eq!(st.resends.len(), 1);
        let mut due = take_due(&mut st, core.clock().now());
        assert_eq!(due.len(), 1, "due at once on a clock that has not moved");
        due.pop().unwrap()
    };
    let identity = identity(&core, 4);
    match &tombstone {
        Write::Tombstone(t) => {
            assert_eq!(t.message.key.as_deref(), Some(identity.as_bytes()));
            assert_eq!(t.message.payload, None);
            assert_eq!(
                t.message.partition,
                Some(attempt_partition(&core, &identity))
            );
        }
        other => panic!("{other:?}"),
    }
    core.settle(tombstone, Ok(()));
    assert_eq!(core.lock().tracker.commit_point(&tp(0)), Some(5));

    let write = dead_lettering(&core, 5);
    core.stop.store(true, Ordering::Release);
    core.settle(write, Ok(()));
    let st = core.lock();
    assert!(st.resends.is_empty(), "a stopped feed queued a tombstone");
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(5));
}

/// Pins that a confirmed retry write finishes its offset at once and leaves
/// the attempt record in place: no tombstone is queued.
#[test]
fn a_retried_unit_keeps_its_attempt_record() {
    let core = core(3);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 2).unwrap()
    };
    let write = moving(&core, receipt);
    core.settle(*write, Ok(()));
    let st = core.lock();
    assert!(st.resends.is_empty());
    assert_eq!(st.tracker.commit_point(&tp(0)), Some(3));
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

/// Pins that an attempt confirmed after its partition was given up buffers
/// nothing for the reader, and gives back its share of `admitting`.
#[test]
fn an_attempt_confirmed_after_its_partition_was_given_up_is_dropped() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 0);
    let write = attempt_write(&core, entry);
    core.lock().tracker.revoke(&[tp(0)]);
    core.settle(write, Ok(()));
    let st = core.lock();
    assert!(st.ready.is_empty());
    assert_eq!(st.admitting, 0);
}

/// Pins that a delivery whose partition is given up while the gate holds
/// it is skipped, below the cap and at it, and gives back its share of
/// `admitting`.
#[test]
fn a_receipt_released_during_a_gate_pass_is_skipped() {
    let core = core(3);
    core.lock().tracker.assign([tp(0)]);
    let below = gated(&core, 0);
    let at = gated(&core, 1);
    recorded(&core, &at.identity, 3);
    core.lock().tracker.revoke(&[tp(0)]);
    assert!(admission(&core, below).is_none());
    assert!(admission(&core, at).is_none());
    assert_eq!(core.lock().admitting, 0);
}

/// Pins that an attempt write queued to be sent again is dropped once its
/// partition is given up, and gives back its share of `admitting`.
#[test]
fn a_resent_attempt_for_a_revoked_partition_is_dropped() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 0);
    let write = attempt_write(&core, entry);
    let mut st = core.lock();
    st.resends.push((core.clock().now(), write));
    st.tracker.revoke(&[tp(0)]);
    assert!(take_due(&mut st, core.clock().now() + Duration::from_secs(1)).is_empty());
    assert_eq!(st.admitting, 0);
}

/// Pins that an attempt write queued to send again moves its slot from
/// `admitting` to `resending`, so it no longer counts against the reader's
/// buffer, and that `resending` stops at the buffer's size: the write past
/// it keeps its slot in `admitting`.
#[test]
fn a_resent_attempt_write_moves_its_slot_up_to_the_resend_bound() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    for offset in 0..=i64::try_from(super::READY_CAPACITY).unwrap() {
        let write = admission(&core, gated(&core, offset)).expect("admitted below the cap");
        core.settle(write, Err(failure(C::MessageTimedOut)));
    }
    let st = core.lock();
    assert_eq!(st.resends.len(), super::READY_CAPACITY + 1);
    assert_eq!(st.resending, super::READY_CAPACITY);
    assert_eq!(st.admitting, 1);
    assert_eq!(st.held_for_reader(), 1);
}

/// Pins that a resent attempt write that fails again keeps the one
/// `resending` slot it holds and takes no second one out of `admitting`, as
/// each resend does through a broker outage.
#[test]
fn a_resent_attempt_write_that_fails_again_keeps_its_one_resend_slot() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    let writes: Vec<_> = (0..2)
        .map(|offset| admission(&core, gated(&core, offset)).expect("admitted below the cap"))
        .collect();
    let mut writes = writes.into_iter();
    core.settle(writes.next().unwrap(), Err(failure(C::MessageTimedOut)));
    let now = core.clock().now() + Duration::from_secs(1);
    let mut due = take_due(&mut core.lock(), now);
    assert_eq!(due.len(), 1);
    core.settle(due.remove(0), Err(failure(C::MessageTimedOut)));
    let st = core.lock();
    assert_eq!((st.resending, st.admitting), (1, 1));
    assert_eq!(st.held_for_reader(), 1);
}

/// Pins that a resent attempt write gives back its `resending` slot when it
/// is confirmed, and when `take_due` drops it for a partition given up.
#[test]
fn a_resent_attempt_write_gives_back_its_resend_slot() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    for offset in 0..2 {
        let write = admission(&core, gated(&core, offset)).expect("admitted below the cap");
        core.settle(write, Err(failure(C::MessageTimedOut)));
    }
    let now = core.clock().now() + Duration::from_secs(1);
    let mut due = take_due(&mut core.lock(), now);
    assert_eq!(due.len(), 2);
    assert_eq!(core.lock().resending, 2);
    core.settle(due.remove(0), Ok(()));
    {
        let mut st = core.lock();
        assert_eq!((st.resending, st.admitting, st.ready.len()), (1, 0, 1));
        st.resends.push((now, due.remove(0)));
        st.tracker.revoke(&[tp(0)]);
        assert!(take_due(&mut st, now).is_empty());
        assert_eq!((st.resending, st.admitting), (0, 0));
    }
}

/// Pins that a parked unit whose offset the group member delivers again is
/// no longer parked: the redelivery replaces its copy, and `forget` drops
/// the parked entry with the copy's receipt, as `on_message` calls them.
#[test]
fn a_parked_unit_delivered_again_is_no_longer_parked() {
    let core = core(10);
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 5).unwrap();
    st.parked.park(tp(0), 5, receipt, 1);
    let kept = st.tracker.deliver(&tp(0), 6).unwrap();
    st.parked.park(tp(0), 6, kept, 1);
    let replaced = st.tracker.replace_copies(&tp(0), 5);
    assert_eq!(replaced, vec![receipt]);
    st.forget(&replaced);
    assert_eq!(st.parked.len(), 1);
    st.parked.mark_due(&std::collections::BTreeSet::from([1]));
    assert!(!st.parked.take(&tp(0), 5, receipt));
    assert!(st.parked.take(&tp(0), 6, kept));
}

/// Pins that an attempt write that fails transiently is sent again while
/// its partition is owned, and that its confirmation hands the unit to the
/// reader with its offset still unfinished.
#[test]
fn a_failed_attempt_write_is_sent_again_and_delivers_the_unit() {
    let core = core(10);
    core.lock().tracker.assign([tp(0)]);
    let entry = gated(&core, 7);
    let write = admission(&core, entry).expect("admitted below the cap");
    core.settle(write, Err(failure(C::MessageTimedOut)));
    let now = core.clock().now();
    let mut due = take_due(&mut core.lock(), now + Duration::from_secs(1));
    assert_eq!(due.len(), 1);
    core.settle(due.pop().unwrap(), Ok(()));
    {
        let st = core.lock();
        assert_eq!(st.ready.len(), 1);
        assert_eq!(st.ready[0].deliveries, 1);
        assert_eq!(st.admitting, 0);
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(7));
    }

    // One that cannot be sent again stops the feed, naming the write.
    let entry = gated(&core, 8);
    let write = admission(&core, entry).expect("admitted below the cap");
    core.settle(write, Err(failure(C::TopicAuthorizationFailed)));
    let reason = core
        .lock()
        .signal
        .latched()
        .cloned()
        .expect("the feed stopped")
        .reason()
        .to_owned();
    assert!(
        reason.contains("writing an attempt record to `units-attempts`"),
        "{reason}"
    );
}

/// Pins that a confirmed attempt write wakes the reader.
#[test]
fn an_admitted_unit_wakes_the_reader() {
    let feed = idle_feed();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    feed.core.lock().tracker.assign([tp(0)]);
    let entry = gated(&feed.core, 0);
    let write = attempt_write(&feed.core, entry);
    feed.core.settle(write, Ok(()));
    assert!(park.park(Duration::ZERO), "not woken");
}

/// Pins that a tombstone write that fails transiently is queued to be sent
/// again, and that a fatal report for one stops the feed with its offset
/// open.
#[test]
fn a_fatal_tombstone_report_stops_the_feed() {
    let core = core(10);
    let position = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.tracker.release(receipt).unwrap()
    };
    let identity = identity(&core, 0);
    let tombstone =
        |position| Write::Tombstone(Tombstone::new(&core.topics.attempt, &identity, 0, position));
    core.settle(
        tombstone(position.clone()),
        Err(failure(C::MessageTimedOut)),
    );
    assert_eq!(core.lock().resends.len(), 1);
    assert!(core.lock().signal.latched().is_none());
    core.settle(
        tombstone(position),
        Err(failure(C::TopicAuthorizationFailed)),
    );
    let mut st = core.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(reason.contains("tombstone"), "{reason}");
    assert!(st.resends.is_empty());
    assert_eq!(offsets(st.tracker.take_commits()), vec![(tp(0), 0)]);
}

/// Pins that an attempt write and a tombstone write the broker refuses for
/// their content, as a message over the topic's size limit, each stop the
/// feed naming the write and queue nothing to send again.
#[test]
fn a_refused_attempt_or_tombstone_write_stops_the_feed() {
    let core_a = core(10);
    core_a.lock().tracker.assign([tp(0)]);
    let entry = gated(&core_a, 0);
    let write = admission(&core_a, entry).expect("admitted below the cap");
    core_a.settle(write, Err(failure(C::MessageSizeTooLarge)));
    let st = core_a.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(
        reason.contains("writing an attempt record to `units-attempts`"),
        "{reason}"
    );
    assert!(st.resends.is_empty());
    drop(st);

    let core_t = core(10);
    let position = {
        let mut st = core_t.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.tracker.release(receipt).unwrap()
    };
    let tombstone = Tombstone::new(&core_t.topics.attempt, &identity(&core_t, 0), 0, position);
    core_t.settle(
        Write::Tombstone(tombstone),
        Err(failure(C::MessageSizeTooLarge)),
    );
    let st = core_t.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(
        reason.contains("writing an attempt record's tombstone to `units-attempts`"),
        "{reason}"
    );
    assert!(st.resends.is_empty());
}

/// Fails a tombstone seven times on a fresh feed at one instant, and returns
/// how long after that instant each failure queues it to be sent again,
/// with the warn lines logged.
fn seven_resend_waits() -> (Vec<Duration>, Vec<String>) {
    let core = core(10);
    let position = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.tracker.release(receipt).unwrap()
    };
    let mut write = Write::Tombstone(Tombstone::new(
        &core.topics.attempt,
        &identity(&core, 0),
        0,
        position,
    ));
    let now = core.clock().now();
    let mut waits = Vec::new();
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        for _ in 0..7 {
            core.settle(write, Err(failure(C::MessageTimedOut)));
            let (due, queued) = core.lock().resends.pop().expect("queued to send again");
            waits.push(due - now);
            write = queued;
        }
    });
    (waits, lines)
}

/// Pins that a write failing again waits longer each time, holding at the
/// cap: a tombstone failed seven times is due within 200 ms, 400 ms, 800 ms,
/// 1.6 s, 3.2 s, then 5 s twice after each failure, each wait shortened by at
/// most its jitter, and its warn line logs each wait.
#[test]
fn a_write_failing_again_backs_off_further_each_time() {
    let (waits, lines) = seven_resend_waits();
    let schedule = [200, 400, 800, 1600, 3200, 5000, 5000].map(Duration::from_millis);
    assert!(
        waits
            .iter()
            .zip(schedule)
            .all(|(&wait, step)| earliest_wait(step) <= wait && wait <= step),
        "{waits:?} against {schedule:?}"
    );
    let logged: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("queued to send again after the backoff"))
        .collect();
    assert_eq!(logged.len(), schedule.len(), "{lines:#?}");
    for (line, wait) in logged.iter().zip(&waits) {
        assert!(line.contains(&format!("retry_in={wait:?}")), "{line}");
    }
}

/// Two writes failing at the same instants are sent again apart. With no
/// jitter, or one seed for every copy of the schedule, their waits match.
#[test]
fn two_failed_writes_are_sent_again_apart() {
    let (first, _) = seven_resend_waits();
    let (second, _) = seven_resend_waits();
    assert_ne!(first, second, "two writes drew alike");
}

/// Pins that a write failed transiently on a feed that drops it, stopped or
/// latched, logs no line saying it is sent again. Regression for #1706.
#[test]
fn a_dropped_resend_logs_no_send_again_line() {
    for latched in [false, true] {
        let core = core(10);
        let receipt = {
            let mut st = core.lock();
            st.tracker.assign([tp(0)]);
            st.tracker.deliver(&tp(0), 1).unwrap()
        };
        let write = moving(&core, receipt);
        if latched {
            core.latch("a fatal write");
        } else {
            core.stop.store(true, Ordering::Release);
        }
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            core.settle(*write, Err(failure(C::MessageTimedOut)));
        });
        assert!(core.lock().resends.is_empty(), "the feed drops it");
        let resent: Vec<&String> = lines
            .iter()
            .filter(|line| line.contains("queued to send again after the backoff"))
            .collect();
        assert!(resent.is_empty(), "{resent:#?}");
    }
}

/// Pins that a resend whose delay would pass the end of the `Instant` range
/// is queued due at once.
#[test]
fn a_resend_due_past_the_instant_range_is_due_at_once() {
    let core = core(10);
    let receipt = {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        st.tracker.deliver(&tp(0), 1).unwrap()
    };
    let now = core.clock().now();
    let mut write = moving(&core, receipt);
    *write.backoff_mut().expect("a move backs off") = Backoff::new(Duration::MAX, Duration::MAX);
    core.settle(*write, Err(failure(C::MessageTimedOut)));
    let mut st = core.lock();
    assert_eq!(st.resends.len(), 1);
    assert_eq!(st.resends[0].0, now);
    assert_eq!(take_due(&mut st, now).len(), 1);
}

/// Pins that a copy at the gate replaced by a redelivery leaves the buffer
/// count, which decides when the partitions pause.
#[test]
fn a_replaced_copy_at_the_gate_leaves_the_buffer_count() {
    let core = core(10);
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let first = st.tracker.deliver(&tp(0), 3).unwrap();
    st.gating.push_back(Gating {
        receipt: first,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 3),
    });
    let replaced = st.tracker.replace_copies(&tp(0), 3);
    st.forget(&replaced);
    let second = st.tracker.deliver(&tp(0), 3).unwrap();
    st.gating.push_back(Gating {
        receipt: second,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 3),
    });
    assert_eq!(st.held_for_reader(), 1);
}

/// Stops the feed's core when dropped. Declared after a thread handle, it
/// drops first, so the handle's join returns when the test panics.
pub(super) struct StopOnDrop(pub(super) Arc<Core>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        super::stop(&self.0);
    }
}

/// Pins that a gate pass whose every watermark read fails puts back each
/// delivery in its order, with `admitting` lowered and the feed still
/// running: a pass over four attempt partitions on an unreachable broker
/// admits nothing and returns.
#[test]
fn a_gate_pass_puts_back_the_deliveries_of_each_failed_watermark_read() {
    const STEP: Duration = Duration::from_millis(100);
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = Arc::new(Core::new(
        &config,
        NonZeroU32::new(4).unwrap(),
        SyncClock::system(),
    ));
    let producer = feed_producer(&config, &core);
    let mut seen = std::collections::BTreeSet::new();
    let mut offsets = Vec::new();
    for offset in 0.. {
        let id = identity(&core, offset);
        if seen.insert(attempt_partition(&core, &id)) {
            offsets.push(offset);
        }
        if seen.len() == 4 {
            break;
        }
    }
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        for &offset in &offsets {
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new("u", Vec::new()),
                identity: identity(&core, offset),
            });
        }
    }
    let gate = Arc::new(
        super::gate::Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(STEP)
        .with_request_bound(STEP),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "the pass did not return"
    );
    let st = core.lock();
    assert!(
        st.signal.latched().is_none(),
        "a timed-out read stopped the feed"
    );
    let back: Vec<String> = st.gating.iter().map(|g| g.identity.to_string()).collect();
    let expected: Vec<String> = offsets
        .iter()
        .map(|&o| identity(&core, o).to_string())
        .collect();
    assert_eq!(back, expected);
    assert_eq!(st.admitting, 0);
}

/// Pins that a feed whose gate waits on a watermark read of an unreachable
/// attempt partition drops within a few steps, each read bounded by the
/// gate's step, and that the drop returns once the gate thread has ended.
#[test]
fn a_gate_waiting_on_an_unreachable_attempt_partition_lets_the_feed_drop() {
    let mut feed = idle_feed();
    let gate = super::gate::Gate::new(
        Arc::clone(&feed.core),
        feed.producer.clone(),
        attempt::test_lister(&unreachable_config("")),
        Duration::from_secs(3600),
    );
    feed.gate = Some(gate.spawn().unwrap());
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&feed.core, 0),
        });
        feed.core.gate_wake.notify_all();
    }
    let core = Arc::clone(&feed.core);
    spate_test::wait_until(HANG, "the gate takes the unit", || {
        core.lock().admitting == 1
    });
    assert!(
        returns_within(HANG, move || drop(feed)),
        "dropping the feed did not return"
    );
    assert_eq!(
        Arc::strong_count(&core),
        1,
        "the gate thread outlived the drop"
    );
}

/// A core over `config` with one unit at the gate, from work partition 0.
fn one_unit_at_the_gate(config: &Trusted) -> Arc<Core> {
    let core = Arc::new(Core::new(config, TWO, SyncClock::system()));
    let mut st = core.lock();
    st.tracker.assign([tp(0)]);
    let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
    st.gating.push_back(Gating {
        receipt,
        unit: Unit::new("u", Vec::new()),
        identity: identity(&core, 0),
    });
    drop(st);
    core
}

/// Pins that a pass whose watermark read fails does not put back a
/// delivery whose partition was revoked while the pass ran.
#[test]
fn a_delivery_revoked_during_a_pass_is_not_put_back() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let producer = feed_producer(&config, &core);
    let gate = Arc::new(
        super::gate::Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(1))
        .with_request_bound(Duration::from_secs(1)),
    );
    let pass = gate.start_pass();
    spate_test::wait_until(HANG, "the pass takes the delivery", || {
        core.lock().admitting == 1
    });
    super::consumer::commit_revoked(&core, &[tp(0)], |_| {});
    assert!(
        core.lock().gating.is_empty(),
        "the revocation left the queue"
    );
    pass.join("the pass returns");
    let st = core.lock();
    assert!(
        st.gating.is_empty(),
        "a delivery revoked during the pass went back to the gate: {} entries, held_for_reader {}",
        st.gating.len(),
        st.held_for_reader()
    );
}

/// Pins that dropping a test's handle on a gate pass leaves the pass
/// running: on an unreachable broker a watermark read waits out its bound,
/// an hour in a test gate, and the drop returns while the pass is in it.
#[test]
fn a_pass_in_a_read_is_left_running_when_its_handle_drops() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let gate = Arc::new(
        super::gate::Gate::new(
            Arc::clone(&core),
            feed_producer(&config, &core),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_millis(10)),
    );
    let pass = gate.start_pass();
    spate_test::wait_until(HANG, "the pass begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) >= 1
    });
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass returned from its read"
    );
    assert!(
        returns_within(HANG, move || drop(pass)),
        "dropping the handle joined the pass"
    );
}

/// Pins that an admission dropped while a panic unwinds leaves its threads
/// running: its gate waits out an hour-long watermark read on an
/// unreachable broker, and the unwind returns while the gate is in it.
#[test]
fn an_admission_unwound_past_leaves_a_gate_in_a_read_running() {
    let config = unreachable_config("  delivery_timeout: 1h\n");
    let core = one_unit_at_the_gate(&config);
    let admission = cluster::admission(
        &config,
        &core,
        &feed_producer(&config, &core),
        Duration::from_millis(10),
    );
    core.gate_wake.notify_all();
    spate_test::wait_until(HANG, "the gate begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) >= 1
    });
    let unwound = returns_within(HANG, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _admission = admission;
            panic!("a failed wait");
        }));
    });
    assert!(unwound, "the unwind joined the gate thread");
}

/// Pins that a latched feed's gate thread ends without waiting for a stop.
#[test]
fn a_latched_feed_ends_its_gate_thread() {
    let config = unreachable_config("");
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    let handle = super::gate::Gate::new(
        Arc::clone(&core),
        producer,
        attempt::test_lister(&config),
        config.delivery_timeout,
    )
    .with_step(Duration::from_millis(10))
    .spawn()
    .unwrap();
    core.latch("probe");
    let ended = returns_within(HANG, move || handle.join().unwrap());
    super::stop(&core);
    assert!(ended, "the gate thread did not end");
}

/// Pins that a feed that stops or latches while a pass reads its
/// watermarks ends the pass before its next read: over four attempt
/// partitions on an unreachable broker, the pass begins the one read it
/// was in when the feed ended, and no other.
#[test]
fn a_feed_that_ends_during_a_pass_ends_it_before_the_next_read() {
    // The stop or latch has to land while the first read waits out its
    // step, so the step is long against the 5 ms poll.
    const STEP: Duration = Duration::from_secs(2);
    let config = unreachable_config("  delivery_timeout: 1h\n");
    for how in ["stopped", "latched"] {
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(4).unwrap(),
            SyncClock::system(),
        ));
        let producer = feed_producer(&config, &core);
        let mut seen = std::collections::BTreeSet::new();
        let mut offsets = Vec::new();
        for offset in 0.. {
            if seen.insert(attempt_partition(&core, &identity(&core, offset))) {
                offsets.push(offset);
            }
            if seen.len() == 4 {
                break;
            }
        }
        {
            let mut st = core.lock();
            st.tracker.assign([tp(0)]);
            for &offset in &offsets {
                let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u", Vec::new()),
                    identity: identity(&core, offset),
                });
            }
        }
        let gate = Arc::new(
            super::gate::Gate::new(
                Arc::clone(&core),
                producer,
                attempt::test_lister(&config),
                config.delivery_timeout,
            )
            .with_step(STEP)
            .with_request_bound(STEP),
        );
        let pass = gate.start_pass();
        spate_test::wait_until(HANG, "the pass begins a read", || {
            core.gate_reads.load(Ordering::SeqCst) >= 1
        });
        if how == "stopped" {
            super::stop(&core);
        } else {
            drop(core.latch("probe"));
        }
        assert!(
            pass.returned_within(HANG),
            "the pass of a {how} feed did not return"
        );
        assert_eq!(
            core.gate_reads.load(Ordering::SeqCst),
            1,
            "the pass of a {how} feed began a read after the feed ended"
        );
    }
}

/// Pins that the feed answers `hands_back` with `true`, so a stopping
/// worker reads to the stop reserve and startup checks its drain timeout.
#[test]
fn a_kafka_feed_hands_back() {
    assert!(idle_feed().hands_back());
}

/// Pins the close's flush share: half of what the close is given, so the
/// commit and the leave keep the other half.
#[test]
fn the_close_flush_keeps_half_of_its_time_for_the_commit() {
    for (within, flush) in [(0, 0), (500, 250), (1000, 500), (10_000, 5000)] {
        assert_eq!(
            super::consumer::close_flush(Duration::from_millis(within)),
            Duration::from_millis(flush)
        );
    }
}

/// Pins that a gate pass begun after the feed stops receiving takes no
/// delivery: the unit stays at the gate, the pass begins no watermark read,
/// and no attempt record is written for it.
#[test]
fn a_unit_at_the_gate_when_the_stop_begins_gets_no_attempt_record() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u0", b"body".to_vec()),
            identity: identity(&feed.core, 0),
        });
    }
    feed.stop_receiving();
    let gate = Arc::new(
        super::gate::Gate::new(
            Arc::clone(&feed.core),
            feed.producer.clone(),
            attempt::test_lister(&unreachable_config("")),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(10)),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "the pass did not return"
    );
    let st = feed.core.lock();
    assert_eq!(st.gating.len(), 1, "the unit left the gate");
    assert_eq!(st.admitting, 0);
    assert_eq!(feed.core.gate_reads.load(Ordering::SeqCst), 0);
}

/// Pins that stopping a latched feed logs no stop line.
#[test]
fn stopping_a_latched_feed_logs_nothing() {
    let feed = idle_feed();
    feed.core.latch("a test latch");
    let lines = spate_test::capture_logs(tracing::Level::INFO, || feed.stop_receiving());
    assert!(
        !lines.iter().any(|l| l.contains("stopped receiving")),
        "{lines:#?}"
    );
}

/// Pins that a gate pass with nothing it may take waits a step before it
/// returns, so the gate thread does not spin: on an idle feed, and on a
/// stopping feed with a delivery at the gate. The pass begins a step wait
/// and returns only once the feed stops.
#[test]
fn a_gate_pass_with_nothing_to_take_waits_a_step() {
    for stopping in [false, true] {
        let feed = idle_feed();
        if stopping {
            {
                let mut st = feed.core.lock();
                st.tracker.assign([tp(0)]);
                let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u0", b"body".to_vec()),
                    identity: identity(&feed.core, 0),
                });
            }
            feed.stop_receiving();
        }
        let gate = Arc::new(
            super::gate::Gate::new(
                Arc::clone(&feed.core),
                feed.producer.clone(),
                attempt::test_lister(&unreachable_config("")),
                Duration::from_secs(3600),
            )
            .with_step(Duration::from_secs(3600)),
        );
        let pass = gate.start_pass();
        let mut returned = false;
        spate_test::wait_until(HANG, "the pass begins a step wait or returns", || {
            returned = pass.returned_within(Duration::ZERO);
            returned || feed.core.lock().step_waits >= 1
        });
        assert!(
            !returned,
            "a pass with nothing to take returned at once (stopping: {stopping})"
        );
        super::stop(&feed.core);
        assert!(
            pass.returned_within(HANG),
            "the stop did not end the wait (stopping: {stopping})"
        );
    }
}

/// Pins that the stop line counts every unit the feed holds for the
/// reader: buffered, at the gate and with its attempt write in flight.
#[test]
fn the_stop_line_counts_every_unit_held_for_the_reader() {
    let feed = idle_feed();
    {
        let mut st = feed.core.lock();
        st.tracker.assign([tp(0)]);
        let buffered = st.tracker.deliver(&tp(0), 1).unwrap();
        let unit = ready(&feed.core, buffered, 1);
        st.ready.push_back(unit);
        let at_gate = st.tracker.deliver(&tp(0), 2).unwrap();
        st.gating.push_back(Gating {
            receipt: at_gate,
            unit: Unit::new("u2", Vec::new()),
            identity: identity(&feed.core, 2),
        });
    }
    // The gate has taken offset 3 and its attempt write is in flight.
    let _admitting = gated(&feed.core, 3);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || feed.stop_receiving());
    let stop = lines
        .iter()
        .find(|l| l.contains("the Kafka feed stopped receiving"))
        .unwrap_or_else(|| panic!("no stop line: {lines:#?}"));
    assert!(stop.contains("buffered=3"), "{stop}");
}

/// Pins that a latch rejects a close the consumer thread has not taken:
/// with no consumer thread, only the latch can settle it.
#[test]
fn a_latch_settles_a_close_the_consumer_thread_has_not_taken() {
    let feed = idle_feed();
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    assert!(closing.try_outcome().is_none(), "settled before the latch");
    feed.core.latch("a test latch");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "a test latch");
}

/// Pins that `close` returns at once while no broker answers: it only
/// stores the close and stops the feed's threads.
#[test]
fn a_close_returns_while_the_broker_is_down() {
    let feed = idle_feed();
    assert!(
        returns_within(HANG, move || {
            drop(feed.close(Duration::from_secs(1)));
        }),
        "the close did not return"
    );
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

mod cluster;

mod docker {
    //! The feed against a real broker, for what the MockCluster cannot
    //! show: a rebalance held open, which the mock refuses every commit
    //! during, and a compacted attempt topic, which the mock never cleans.

    use super::super::attempt::{self, Follower};
    use super::super::config::Trusted;
    use super::super::gate::{Gate, REQUEST_OUT_OF_REACH};
    use super::super::producer::FeedProducerHooks;
    use super::super::refetch::Refetch;
    use super::super::{Core, Gating};
    use super::cluster::{
        acknowledge_first, admission, committed, drive, owns, parts_for, section,
    };
    use super::feed_producer;
    use super::tp;
    use crate::feed::FeedRole;
    use crate::feed::KafkaFeed;
    use crate::testutil::raw::{Raw as _, raw_config};
    use crate::testutil::topics::{ATTEMPT, WORK, feed_topics};
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::message::Message;
    use rdkafka::producer::{BaseRecord, Producer};
    use rdkafka::{Offset, TopicPartitionList};
    use spate_core::clock::{Clock as _, SyncClock, SystemClock};
    use spate_core::feed::Unit;
    use spate_test::{HANG, wait_until};
    use spate_test_support::{
        Broker, KafkaBroker, SingleBroker, create_topics, producer, send, transactional_producer,
    };
    use std::num::NonZeroU32;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    /// Units on the work topic, fewer than the buffer holds.
    const UNITS: usize = 5;

    /// Pins that a revocation commits before it unassigns. Worker A buffers
    /// and acknowledges every unit and runs no periodic commit; worker B
    /// joins, and once A has served the revocation the group has committed
    /// past every unit A acknowledged.
    #[test]
    #[ignore = "requires Docker"]
    fn a_revocation_commits_before_it_unassigns() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        create_topics(&brokers, &feed_topics(), HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for i in 0..UNITS {
            let id = format!("u{i}");
            let record = BaseRecord::to(WORK).key(id.as_bytes()).payload(b"body");
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let group = spate_test::unique_name("revoke-order");

        let (config, core, feed_producer, mut a) = parts_for(&brokers, &group);
        let admission = admission(&config, &core, &feed_producer, Duration::from_millis(10));
        drive(&mut a, "A buffers every unit", |d| {
            d.core.lock().ready.len() == UNITS
        });
        for _ in 0..UNITS {
            acknowledge_first(&a);
        }
        let _b = KafkaFeed::connect(
            crate::KafkaFeedConfig::from_section(&section(&group)).unwrap(),
            crate::KafkaStoreConfig::new(&brokers),
            io.handle(),
        )
        .unwrap();
        a.call_bound = HANG * 2;
        let (tx, rx) = mpsc::channel();
        let served = crate::testutil::returns_within(HANG, move || {
            drive(&mut a, "A serves the revocation", |d| owns(d) == 0);
            let _ = tx.send(a);
        });
        assert!(served, "A did not serve the revocation");
        let a = rx.recv().expect("sent");
        assert!(a.consumer.held.is_none(), "the revocation's commit is held");
        assert_eq!(
            committed(&brokers, &group),
            Some(i64::try_from(UNITS).unwrap()),
            "the revocation did not commit what A finished"
        );
        admission.stop();
    }

    /// Create the one-partition topic `name`, compacted, with segments that
    /// roll and clean within a test's time. `dirty_ratio` and `retention_ms`
    /// are its `min.cleanable.dirty.ratio` and `delete.retention.ms`.
    fn create_compacted(brokers: &str, name: &str, dirty_ratio: &str, retention_ms: &str) {
        let topic = NewTopic::new(name, 1, TopicReplication::Fixed(1))
            .set("cleanup.policy", "compact")
            .set("segment.ms", "100")
            .set("min.cleanable.dirty.ratio", dirty_ratio)
            .set("delete.retention.ms", retention_ms);
        create_topics(brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
    }

    /// Write each `(key, value)` to partition 0 of `topic`, a `None` value
    /// as a tombstone, and wait for the writes' reports.
    fn write(brokers: &str, topic: &str, records: &[(&str, Option<&[u8]>)]) {
        let producer = producer(brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for (key, value) in records {
            let mut record = BaseRecord::<str, [u8]>::to(topic).partition(0).key(*key);
            if let Some(value) = value {
                record = record.payload(*value);
            }
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
    }

    /// Run one gate pass over a unit on each attempt partition of `core`,
    /// with a bound of 10 s, and assert that it admitted every unit.
    fn gate_admits(config: &Trusted, core: &Arc<Core>) {
        let producer = config
            .base(false)
            .create::<super::write::Producer, _>(
                &config.client(FeedRole::Producer),
                FeedProducerHooks::new(Arc::clone(core)),
            )
            .unwrap();
        {
            let mut st = core.lock();
            st.tracker.assign([super::tp(0)]);
            let mut wanted: Vec<i32> = (0..).take(core.attempt_partitions.get() as usize).collect();
            for offset in 0.. {
                let identity = super::identity(core, offset);
                let partition = super::attempt_partition(core, &identity);
                if let Some(at) = wanted.iter().position(|&p| p == partition) {
                    wanted.remove(at);
                    let receipt = st.tracker.deliver(&super::tp(0), offset).unwrap();
                    st.gating.push_back(Gating {
                        receipt,
                        unit: Unit::new(format!("u{offset}"), Vec::new()),
                        identity,
                    });
                }
                if wanted.is_empty() {
                    break;
                }
            }
        }
        Arc::new(
            Gate::new(
                Arc::clone(core),
                producer,
                attempt::test_lister(config),
                Duration::from_secs(10),
            )
            .with_request_bound(REQUEST_OUT_OF_REACH),
        )
        .run_pass();
        let st = core.lock();
        assert!(
            st.signal.latched().is_none(),
            "{:?}",
            st.signal.latched().map(|f| f.reason())
        );
        assert!(st.gating.is_empty(), "the gate held back a unit");
    }

    /// Start a follower of `topic` in a feed's group, wait up to 10 s for
    /// its ledger to reach the partition's high watermark, and check that a
    /// gate pass over the partition admits its unit.
    fn follower_catches_up(brokers: &str, topic: &str) {
        let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
            "kafka:\n  group_id: {}\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: {topic}\n  statistics_interval: 0s\n",
            spate_test::unique_name("tail")
        ))
        .unwrap();
        let config = Trusted::from_section(&section, brokers).unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let thread = Follower::new(&config, Arc::clone(&core))
            .unwrap()
            .spawn()
            .unwrap();
        let _stop = super::StopOnDrop(Arc::clone(&core));
        let reader: BaseConsumer = raw_config()
            .set("bootstrap.servers", brokers)
            .build()
            .unwrap();
        wait_until(HANG, "the follower reaches the high watermark", || {
            reader
                .fetch_watermarks(topic, 0, Duration::from_secs(5))
                .is_ok_and(|(lwm, hwm)| attempt::lock(&core.ledger).caught_up(0, lwm, hwm))
        });
        gate_admits(&config, &core);
        crate::feed::stop(&core);
        thread.join().unwrap();
    }

    /// Pins that a gate pass admits the units of an attempt partition that
    /// holds no records, with no follower running: one partition never
    /// written, whose watermarks are both 0, and one whose records were all
    /// deleted, whose watermarks are both 3.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_pass_admits_on_an_empty_or_emptied_attempt_partition() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let topic = NewTopic::new(ATTEMPT, 2, TopicReplication::Fixed(1));
        create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for _ in 0..3 {
            let payload = attempt::encode(1);
            let record = BaseRecord::to(ATTEMPT)
                .partition(1)
                .key("x")
                .payload(&payload);
            send(&producer, record, deadline).unwrap();
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let admin: AdminClient<DefaultClientContext> = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        let mut upto = TopicPartitionList::new();
        upto.add_partition_offset(ATTEMPT, 1, Offset::Offset(3))
            .unwrap();
        for deleted in io
            .block_on(admin.delete_records(&upto, &AdminOptions::new()))
            .unwrap()
            .elements()
        {
            deleted.error().unwrap();
        }
        wait_until(HANG, "the partitions read as empty", || {
            [(0, (0, 0)), (1, (3, 3))].into_iter().all(|(p, marks)| {
                producer
                    .client()
                    .fetch_watermarks(ATTEMPT, p, Duration::from_secs(5))
                    .is_ok_and(|read| read == marks)
            })
        });
        let config = Trusted::from_section(&section("emptied"), &brokers).unwrap();
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(2).unwrap(),
            SyncClock::system(),
        ));
        gate_admits(&config, &core);
    }

    /// Pins that a refetch job finishes as skipped the parked units below
    /// the log start a ListOffsets request reads, counts them, and lets the
    /// commit pass them: on work partition 0 with records left after them,
    /// whose parked unit the job returns, and on partition 1 with none left.
    #[test]
    #[ignore = "requires Docker"]
    fn a_refetch_job_skips_parked_units_deleted_below_the_log_start() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        let io = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let topic = NewTopic::new(WORK, 2, TopicReplication::Fixed(1));
        create_topics(&brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let producer = producer(&brokers).unwrap();
        let deadline = SystemClock.now() + HANG;
        for partition in 0..2 {
            for i in 0..8 {
                let key = format!("u{i}");
                let record = BaseRecord::to(WORK)
                    .partition(partition)
                    .key(&key)
                    .payload("body");
                send(&producer, record, deadline).unwrap();
            }
        }
        producer.flush(Duration::from_secs(30)).unwrap();
        let admin: AdminClient<DefaultClientContext> = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        let mut upto = TopicPartitionList::new();
        upto.add_partition_offset(WORK, 0, Offset::Offset(5))
            .unwrap();
        upto.add_partition_offset(WORK, 1, Offset::Offset(8))
            .unwrap();
        for deleted in io
            .block_on(admin.delete_records(&upto, &AdminOptions::new()))
            .unwrap()
            .elements()
        {
            deleted.error().unwrap();
        }
        let config = Trusted::from_section(&section("refetch-deleted"), &brokers).unwrap();
        let core = Arc::new(Core::new(
            &config,
            NonZeroU32::new(2).unwrap(),
            SyncClock::system(),
        ));
        {
            let mut st = core.lock();
            st.tracker.assign([tp(0), tp(1)]);
            for (partition, offsets) in [(0, &[2, 3, 6][..]), (1, &[2, 3][..])] {
                for &offset in offsets {
                    let receipt = st.tracker.deliver(&tp(partition), offset).unwrap();
                    st.parked.park(tp(partition), offset, receipt, 0);
                }
            }
            st.parked.mark_due(&std::collections::BTreeSet::from([0]));
        }
        let mut refetch = Refetch::new(&config, Arc::clone(&core)).unwrap();
        let rendered = spate_test::render_metrics(|| {
            core.attach_metrics(super::feed_metrics_ctx(false));
            wait_until(HANG, "every parked unit is settled", || {
                if let Some(job) = refetch.next_job() {
                    refetch.run_job(job);
                }
                core.lock().parked.is_empty()
            });
        });
        let st = core.lock();
        assert_eq!(
            st.gating
                .iter()
                .map(|g| g.unit.id.as_str())
                .collect::<Vec<_>>(),
            ["u6"]
        );
        assert_eq!(st.tracker.commit_point(&tp(0)), Some(6));
        assert_eq!(st.tracker.commit_point(&tp(1)), Some(4));
        assert_eq!(
            super::feed_metric(&rendered, "offsets_skipped_total", &[("topic", WORK)]),
            Some(4.0)
        );
    }

    /// Pins that the gate reads an attempt partition's end past another
    /// writer's open transaction. The transaction holds offset 0 and the
    /// feed's own record sits at offset 1, so the last stable offset is 0
    /// and the log end is at least 2. With no follower running the ledger has read
    /// neither, and a gate pass puts the unit back. A gate that read the
    /// last stable offset would find the partition empty and admit it.
    /// Regression for #1765.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_pass_waits_for_a_write_behind_an_open_transaction() {
        let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
            .expect("start kafka container");
        let brokers = kafka.bootstrap();
        let topic = NewTopic::new(ATTEMPT, 1, TopicReplication::Fixed(1));
        create_topics(brokers, &[topic], HANG).unwrap_or_else(|e| panic!("{e}"));
        let open = transactional_producer(
            brokers,
            &spate_test::unique_name("foreign"),
            Duration::from_secs(30),
        )
        .unwrap();
        open.begin_transaction().unwrap();
        let payload = attempt::encode(1);
        let record = BaseRecord::to(ATTEMPT)
            .partition(0)
            .key("foreign/0/0")
            .payload(&payload);
        send(&open, record, SystemClock.now() + HANG).unwrap();
        open.flush(Duration::from_secs(30)).unwrap();
        write(
            brokers,
            ATTEMPT,
            &[("units/0/0", Some(&attempt::encode(1)[..]))],
        );
        let config = Trusted::from_section(&section("open"), brokers).unwrap();
        let lister = attempt::test_lister(&config);
        wait_until(HANG, "the log end is above the open transaction", || {
            lister
                .client()
                .fetch_watermarks("units-attempts", 0, Duration::from_secs(5))
                .is_ok_and(|(lwm, hwm)| lwm == 0 && hwm >= 2)
        });
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let producer = feed_producer(&config, &core);
        // Each client has read the partition once, so neither connects
        // inside the pass.
        wait_until(HANG, "the producer reads the partition", || {
            producer
                .client()
                .fetch_watermarks("units-attempts", 0, Duration::from_secs(5))
                .is_ok()
        });
        {
            let mut st = core.lock();
            st.tracker.assign([super::tp(0)]);
            let receipt = st.tracker.deliver(&super::tp(0), 0).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new("u0", Vec::new()),
                identity: super::identity(&core, 0),
            });
        }
        Arc::new(
            Gate::new(Arc::clone(&core), producer, lister, Duration::from_secs(1))
                .with_step(Duration::from_millis(1)),
        )
        .run_pass();
        assert_eq!(core.lock().gating.len(), 1, "the gate admitted the unit");
        open.abort_transaction(Duration::from_secs(30)).unwrap();
    }

    /// The offset of the first record a fresh read of `topic` finds.
    fn first_offset(brokers: &str, topic: &str) -> Option<i64> {
        let group = spate_test::unique_name("first");
        let consumer =
            spate_test_support::from_start(brokers, topic, &[0], &[("group.id", &group)]).unwrap();
        (0..50).find_map(|_| match consumer.poll(Duration::from_millis(100)) {
            Some(Ok(m)) => Some(m.offset()),
            Some(Err(_)) | None => None,
        })
    }

    fn start_broker() -> SingleBroker {
        SingleBroker::start(KafkaBroker::selected()).expect("start kafka container")
    }

    /// Pins that a follower catches up on a compacted attempt partition
    /// whose earlier records, tombstones included, the cleaner removed: the
    /// last record, in the active segment, stays readable.
    #[test]
    #[ignore = "requires Docker"]
    fn a_follower_catches_up_on_a_compacted_live_tail() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        create_compacted(&brokers, "live-tail", "0.01", "0");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            "live-tail",
            &[("a", Some(one)), ("a", None), ("b", Some(one)), ("b", None)],
        );
        // Elapsed time is the property: a write after `segment.ms` rolls the
        // segment, which leaves the records above for the cleaner.
        std::thread::sleep(Duration::from_millis(200));
        write(&brokers, "live-tail", &[("c", Some(one))]);
        wait_until(HANG, "the cleaner removes the first record", || {
            first_offset(&brokers, "live-tail").is_some_and(|o| o > 0)
        });
        follower_catches_up(&brokers, "live-tail");
    }

    /// Pins that a gate pass admits a unit on an attempt partition whose
    /// last record the broker removed while keeping its high watermark. A
    /// follower started afterwards is fetched nothing, and reaches the
    /// watermark only once the gate's fence lands past it. Only Redpanda
    /// removes that record. Regression for #1771.
    #[test]
    #[ignore = "requires Docker"]
    fn a_gate_admits_past_a_tail_the_broker_removed() {
        let broker = KafkaBroker::selected();
        // Apache Kafka keeps a partition's last record, so there is nothing
        // to pin on its lane.
        if broker.broker() != Broker::Redpanda {
            return;
        }
        let kafka = SingleBroker::start(broker).expect("start kafka container");
        let brokers = kafka.bootstrap().to_owned();
        let topic = "removed-tail";
        // Redpanda sets the timer that lets a tombstone go from the retention,
        // and with 0 the timer's length is random. A log it has cleaned once
        // is cleaned again only at a dirty ratio of 0.
        create_compacted(&brokers, topic, "0", "240");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            topic,
            &[("units/0/0", Some(one)), ("units/0/0", None)],
        );
        let reader: BaseConsumer = raw_config()
            .set("bootstrap.servers", &brokers)
            .build()
            .unwrap();
        // Elapsed time is the property: the cleaner removes the record on its
        // own timer, `log_compaction_interval_ms`.
        wait_until(
            HANG,
            "the broker removes the partition's last record",
            || {
                let timeout = Duration::from_secs(5);
                let Ok((start, end)) = reader.fetch_watermarks(topic, 0, timeout) else {
                    return false;
                };
                let mut from_start = TopicPartitionList::new();
                from_start
                    .add_partition_offset(topic, 0, Offset::Offset(0))
                    .unwrap();
                let first = reader
                    .offsets_for_times(from_start, timeout)
                    .ok()
                    .and_then(|tpl| tpl.find_partition(topic, 0).map(|e| e.offset()));
                start < end && first == Some(Offset::End)
            },
        );
        let section: spate_core::config::FeedSection = serde_yaml::from_str(&format!(
            "kafka:\n  group_id: {}\n  topic: units\n  \
             retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
             attempt_topic: {topic}\n  statistics_interval: 0s\n",
            spate_test::unique_name("removed-tail")
        ))
        .unwrap();
        let config = Trusted::from_section(&section, &brokers).unwrap();
        let core = Arc::new(Core::new(&config, NonZeroU32::MIN, SyncClock::system()));
        let thread = Follower::new(&config, Arc::clone(&core))
            .unwrap()
            .spawn()
            .unwrap();
        let _stop = super::StopOnDrop(Arc::clone(&core));
        gate_admits(&config, &core);
        crate::feed::stop(&core);
        thread.join().unwrap();
    }

    /// Pins that a follower catches up on a compacted attempt partition
    /// whose last records are tombstones, after the topic sat idle for
    /// longer than `segment.ms`.
    #[test]
    #[ignore = "requires Docker"]
    fn a_follower_catches_up_when_the_tail_is_a_tombstone() {
        let kafka = start_broker();
        let brokers = kafka.bootstrap().to_owned();
        create_compacted(&brokers, "tombstone-tail", "0.01", "0");
        let one: &[u8] = br#"{"v":1,"attempts":1}"#;
        write(
            &brokers,
            "tombstone-tail",
            &[("a", Some(one)), ("b", Some(one)), ("a", None), ("b", None)],
        );
        // Elapsed time is the property: the topic sits idle past
        // `segment.ms` with no append.
        std::thread::sleep(Duration::from_secs(6));
        follower_catches_up(&brokers, "tombstone-tail");
    }
}

/// Pins that a broker certificate the client fails to verify after connect
/// stops a publish-only handle with the rejection's text.
#[test]
fn a_certificate_the_client_rejects_latches_the_publisher() {
    let publisher = idle_publisher();
    report_error(
        &publisher,
        C::SSL,
        "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A000086:SSL routines::\
         certificate verify failed: broker certificate could not be verified, verify that \
         ssl.ca.location is correctly configured or root CA certificates are installed \
         (after 9ms in state SSL_HANDSHAKE)",
    );
    let err = publisher
        .publish(Unit::new("u", b"body".to_vec()))
        .try_outcome()
        .expect("settled")
        .unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert!(
        err.reason()
            .starts_with("the client's credential or TLS handshake was rejected: "),
        "{}",
        err.reason()
    );
}

mod metrics;
