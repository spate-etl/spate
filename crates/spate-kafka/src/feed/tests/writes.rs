use super::*;

fn cap(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).unwrap()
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
    for offset in 0..=i64::try_from(crate::feed::READY_CAPACITY).unwrap() {
        let write = admission(&core, gated(&core, offset)).expect("admitted below the cap");
        core.settle(write, Err(failure(C::MessageTimedOut)));
    }
    let st = core.lock();
    assert_eq!(st.resends.len(), crate::feed::READY_CAPACITY + 1);
    assert_eq!(st.resending, crate::feed::READY_CAPACITY);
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
