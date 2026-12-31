use super::*;

/// A reader over a scripted feed that hands back, holding at most
/// `units_held`.
fn stopping_reader_holding(units_held: usize) -> (UnitReader, FeedScript, tokio::runtime::Runtime) {
    let (feed, script) = scripted_feed();
    script.hand_back_on_stop();
    let (reader, rt) = reader_over(Arc::new(feed), Some(units_held), None);
    (reader, script, rt)
}

/// A reader over a [`RefusingFeed`] that hands back.
fn stopping_refusing() -> (
    UnitReader,
    Arc<RefusingFeed>,
    FeedScript,
    tokio::runtime::Runtime,
) {
    let (inner, script) = scripted_feed();
    script.hand_back_on_stop();
    let feed = Arc::new(RefusingFeed::new(inner));
    let (reader, rt) = reader_over(Arc::clone(&feed) as Arc<dyn Feed>, None, None);
    (reader, feed, script, rt)
}

/// Pins that a stop logs one line naming the bounded job on a feed that
/// hands back and on one that does not, and that a run with no end check
/// logs none. Regression for #1773.
#[test]
fn a_stop_before_a_bounded_job_ends_says_so() {
    let unfinished = |logs: Vec<String>| {
        logs.iter()
            .filter(|l| l.contains("before this worker saw the bounded job end"))
            .count()
    };
    for (mut reader, _script, rt) in [reader(), stopping_reader()] {
        end_solo(&mut reader, &rt);
        let logs = spate_test::capture_logs(tracing::Level::INFO, || {
            reader.stop_reading().unwrap();
        });
        assert_eq!(unfinished(logs), 1);
    }
    for (mut reader, _script, _rt) in [reader(), stopping_reader()] {
        let logs = spate_test::capture_logs(tracing::Level::INFO, || {
            reader.stop_reading().unwrap();
        });
        assert_eq!(unfinished(logs), 0);
    }
}

/// Pins that a stop before a seeded run ends names the seeded run, which
/// is no bounded job.
#[test]
fn a_stop_before_a_seeded_run_ends_names_the_seeded_run() {
    let (mut reader, _script, rt) = reader();
    let mut end = JobEnd::new(
        job_end::Finish::Seeded,
        TestClock::frozen(),
        rt.handle().clone(),
        spate_core::source::StopSignal::default(),
    );
    end.set_waker(reader.waker.clone());
    reader.end = Some(end);
    let logs = spate_test::capture_logs(tracing::Level::INFO, || {
        reader.stop_reading().unwrap();
    });
    let stops: Vec<&str> = logs
        .iter()
        .filter_map(|l| l.find("the source stopped").map(|at| &l[at..]))
        .collect();
    assert_eq!(
        stops,
        vec!["the source stopped before this worker saw the seeded run end"]
    );
}

/// Pins that a job the end check ended stalled logs no stop line: the
/// worker saw that end.
#[test]
fn a_stalled_job_logs_no_stop_line() {
    let (mut reader, script, rt) = reader();
    end_solo(&mut reader, &rt);
    let receipt = script.deliver(descriptor_unit(0));
    script.dead_letter(receipt);
    let reason = (0..1000)
        .find_map(|_| reader.poll_events(Duration::from_millis(1)).err())
        .expect("the job ends stalled");
    assert!(reason.to_string().contains("stalled"), "{reason}");
    let logs = spate_test::capture_logs(tracing::Level::INFO, || {
        reader.stop_reading().unwrap();
    });
    assert!(
        !logs.iter().any(|l| l.contains("bounded job end")),
        "{logs:?}"
    );
}

/// Pins that `stop_reading` hands back each unit with a lane short of
/// end-of-input or a range not yet opened, keeps a unit whose every lane
/// has decided end-of-input for the commit that acknowledges it, and
/// logs the counts.
#[test]
fn stop_reading_hands_back_only_units_not_read_to_their_end() {
    let (mut reader, script, _rt) = stopping_reader_holding(4);
    let c = script.deliver(ranged_unit("c", 2));
    let d = script.deliver(ranged_unit("d", 4));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    assert_eq!(lanes.len(), 4, "two ranges of c, two of d");
    let (pa, a, ta) = hold_one(&mut reader, &script);
    let (_, b, _) = hold_one(&mut reader, &script);
    ta.set_terminal(5);
    reader.lanes[&lanes[0]].tracker.set_terminal(2);
    reader.lanes[&lanes[2]].tracker.set_terminal(2);
    reader.lanes[&lanes[3]].tracker.set_terminal(2);
    let logs = spate_test::capture_logs(tracing::Level::INFO, || {
        reader.stop_reading().unwrap();
    });
    assert_eq!(script.handed_back(), vec![c, d, b]);
    assert_eq!(script.held(), vec![a]);
    assert!(script.acknowledged().is_empty());
    reader.commit(&[(pa, 5)]).unwrap();
    assert_eq!(script.acknowledged(), vec![a]);
    assert_eq!(
        logs.iter()
            .filter(|l| l.contains("kept=1") && l.contains("handed_back=3"))
            .count(),
        1,
        "{logs:?}"
    );
}

/// Pins that `reading_on_stop` reads on while a held unit has a lane
/// short of end-of-input, an unconfirmed re-enqueue or an unsent fail,
/// and not once each held lane has decided, though unacknowledged.
#[test]
fn reading_on_stop_answers_whether_a_held_unit_is_unread() {
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    assert!(!reader.reading_on_stop(), "nothing held");
    let (_, _, tracker) = hold_one(&mut reader, &script);
    assert!(reader.reading_on_stop());
    tracker.set_terminal(3);
    assert!(
        !reader.reading_on_stop(),
        "its lane has decided end-of-input"
    );
    hold_one(&mut reader, &script);
    assert!(reader.reading_on_stop());

    let (mut reader, script, _rt) = stopping_reader();
    script.hold_publishes();
    let (_, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    finish(&mut reader, lanes[0], 3);
    assert!(reader.reading_on_stop(), "its re-enqueue is unconfirmed");
    script.release_publishes();
    poll(&mut reader);
    assert!(!reader.reading_on_stop());

    let (mut reader, feed, script, _rt) = stopping_refusing();
    *feed.fail.lock().unwrap() = Some(FeedErrorKind::Retryable);
    script.deliver(Unit::new("unreadable", b"not a unit".to_vec()));
    start(&mut reader);
    poll(&mut reader);
    assert!(reader.reading_on_stop(), "a fail waits for the feed");
    *feed.fail.lock().unwrap() = None;
    poll(&mut reader);
    assert!(!reader.reading_on_stop());
}

/// Pins that a reader over a feed that does not hand back neither reads
/// on nor hands back at the stop, whether or not `reading_on_stop` came
/// first.
#[test]
fn a_feed_that_does_not_hand_back_reads_nothing_on_at_the_stop() {
    for ask_first in [true, false] {
        let (mut reader, script, _rt) = reader();
        start(&mut reader);
        let (p, receipt, _) = hold_one(&mut reader, &script);
        if ask_first {
            assert!(!reader.reading_on_stop());
        }
        reader.stop_reading().unwrap();
        assert_eq!(script.stop_receiving_calls(), 0);
        assert!(script.handed_back().is_empty());
        assert_eq!(script.held(), vec![receipt]);
        assert!(reader.lanes.contains_key(&p), "the lane is still held");
    }
}

/// Pins that a stopping reader receives nothing, neither into the room
/// it has left nor through the end check of a solo run, and reports no
/// `Drained`.
#[test]
fn a_stopping_reader_receives_nothing() {
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    hold_one(&mut reader, &script);
    assert!(reader.reading_on_stop());
    script.deliver(descriptor_unit(0));
    for _ in 0..3 {
        poll(&mut reader);
    }
    assert_eq!(script.delivered().len(), 1, "received while stopping");

    // The feed's depth reads empty, so the end check would run its
    // closing receive.
    let (mut reader, script, rt) = stopping_reader();
    end_solo(&mut reader, &rt);
    start(&mut reader);
    assert!(!reader.reading_on_stop());
    script.deliver(descriptor_unit(0));
    for _ in 0..3 {
        script.answer_depth(
            spate_core::feed::DepthOf::Feed,
            Ok(spate_core::feed::Depth::new("empty", false)),
        );
        assert!(!matches!(poll(&mut reader), SourceEvent::Drained));
    }
    assert!(script.delivered().is_empty(), "the end check received");
}

/// Pins that a stop calls `stop_receiving` once, whether it begins at
/// `reading_on_stop` or at `stop_reading`, and whether or not anything
/// is held.
#[test]
fn stop_receiving_is_sent_once_per_stop() {
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    hold_one(&mut reader, &script);
    for _ in 0..3 {
        reader.reading_on_stop();
        poll(&mut reader);
    }
    reader.stop_reading().unwrap();
    assert_eq!(script.stop_receiving_calls(), 1);

    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (_, receipt, _) = hold_one(&mut reader, &script);
    reader.stop_reading().unwrap();
    assert_eq!(script.stop_receiving_calls(), 1);
    assert_eq!(script.handed_back(), vec![receipt]);

    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    assert!(!reader.reading_on_stop());
    assert_eq!(script.stop_receiving_calls(), 1);
}

/// Pins how `stop_reading` settles each answer to a hand-back: `Gone`
/// and `Retryable` let the unit go and the hand-back goes on, and any
/// other kind fails the call and leaves the units not yet handed back
/// held.
#[test]
fn a_hand_back_answer_settles_by_its_kind() {
    let (mut reader, _feed, script, _rt) = stopping_refusing();
    start(&mut reader);
    let (_, first, _) = hold_one(&mut reader, &script);
    let (_, second, _) = hold_one(&mut reader, &script);
    script.redeliver(first);
    reader.stop_reading().unwrap();
    assert!(script.gone().contains(&first));
    assert_eq!(script.handed_back(), vec![second]);
    assert!(reader.deliveries.is_empty());

    let (mut reader, feed, script, _rt) = stopping_refusing();
    start(&mut reader);
    let (_, first, _) = hold_one(&mut reader, &script);
    let (_, second, _) = hold_one(&mut reader, &script);
    *feed.hand_back.lock().unwrap() = Some((first, FeedErrorKind::Retryable));
    let logs = spate_test::capture_logs(tracing::Level::WARN, || {
        reader.stop_reading().unwrap();
    });
    assert_eq!(script.handed_back(), vec![second]);
    assert!(reader.deliveries.is_empty(), "both let go");
    assert!(
        logs.iter().any(|l| l.contains(&first.to_string())),
        "{logs:?}"
    );

    let (mut reader, feed, script, _rt) = stopping_refusing();
    start(&mut reader);
    let (_, first, _) = hold_one(&mut reader, &script);
    let (_, second, _) = hold_one(&mut reader, &script);
    *feed.hand_back.lock().unwrap() = Some((first, FeedErrorKind::Fatal));
    let Err(e) = reader.stop_reading() else {
        panic!("a fatal hand-back did not fail the call");
    };
    assert!(e.reason().contains("handing back"), "{e}");
    assert!(script.handed_back().is_empty());
    assert!(script.held().contains(&second), "left held for the close");
}

/// Pins how `stop_reading` settles each state a held unit can be in:
/// the sweep acknowledges what only it can, a failing unit is failed and
/// never handed back, an unconfirmed re-enqueue is handed back, and a
/// fatal answer in the sweep comes after the hand-back.
#[test]
fn stop_reading_settles_each_held_state() {
    // A lane that emitted nothing.
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (_, r, t) = hold_one(&mut reader, &script);
    t.set_terminal(0);
    reader.stop_reading().unwrap();
    assert_eq!(script.acknowledged(), vec![r], "terminal 0");
    assert!(script.handed_back().is_empty());

    // The last watermark arrived before end-of-input.
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (p, r, t) = hold_one(&mut reader, &script);
    reader.commit(&[(p, 5)]).unwrap();
    t.set_terminal(5);
    reader.stop_reading().unwrap();
    assert_eq!(
        script.acknowledged(),
        vec![r],
        "committed before its terminal"
    );

    // A unit with nothing to read whose acknowledge was refused once.
    let (mut reader, feed, script, _rt) = stopping_refusing();
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Retryable);
    let test_event = br#"{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"bucket"}"#;
    let r = script.deliver(Unit::new("test-event", test_event.to_vec()));
    start(&mut reader);
    poll(&mut reader);
    poll(&mut reader);
    assert!(script.acknowledged().is_empty());
    *feed.acknowledge.lock().unwrap() = None;
    reader.stop_reading().unwrap();
    assert_eq!(script.acknowledged(), vec![r], "nothing to read");
    assert!(script.handed_back().is_empty());

    // A poison report no poll has read.
    let (mut reader, script, _rt) = stopping_reader();
    let r = script.deliver(descriptor_unit(0));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    report_poison(&reader, lanes[0], PoisonKind::NotFound);
    reader.stop_reading().unwrap();
    assert_eq!(script.failed().len(), 1);
    assert_eq!(script.failed()[0].0, r);
    assert!(
        script.handed_back().is_empty(),
        "a failing unit was handed back"
    );

    // A failing unit whose fail the feed refuses for now.
    let (mut reader, feed, script, _rt) = stopping_refusing();
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    *feed.fail.lock().unwrap() = Some(FeedErrorKind::Retryable);
    report_poison(&reader, lanes[0], PoisonKind::NotFound);
    reader.stop_reading().unwrap();
    assert!(script.handed_back().is_empty());
    assert!(reader.lanes.is_empty(), "its lane is still held");
    assert!(reader.deliveries.is_empty(), "the unit is still held");

    // An undecodable unit whose fail waits.
    let (mut reader, feed, script, _rt) = stopping_refusing();
    *feed.fail.lock().unwrap() = Some(FeedErrorKind::Retryable);
    script.deliver(Unit::new("unreadable", b"not a unit".to_vec()));
    start(&mut reader);
    poll(&mut reader);
    *feed.fail.lock().unwrap() = None;
    reader.stop_reading().unwrap();
    assert_eq!(script.failed().len(), 1);
    assert!(script.handed_back().is_empty());
    assert!(reader.unsent_fails.is_empty());

    // A re-enqueue the feed has not confirmed.
    let (mut reader, script, _rt) = stopping_reader();
    script.hold_publishes();
    let (r, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    poll(&mut reader);
    finish(&mut reader, lanes[0], 3);
    reader.stop_reading().unwrap();
    assert_eq!(script.handed_back(), vec![r]);
    assert!(script.acknowledged().is_empty());

    // One id delivered twice, read to its end once.
    for lapsed in [false, true] {
        let (mut reader, script, _rt) = stopping_reader();
        start(&mut reader);
        let (_, first, t) = hold_one(&mut reader, &script);
        let (_, second, _) = hold_one(&mut reader, &script);
        t.set_terminal(3);
        if lapsed {
            script.redeliver(first);
        }
        reader.stop_reading().unwrap();
        assert_eq!(script.handed_back(), vec![second]);
        if lapsed {
            assert!(script.gone().contains(&first));
        } else {
            assert_eq!(script.held(), vec![first]);
        }
    }

    // A fatal acknowledge in the sweep, after the hand-back.
    let (mut reader, feed, script, _rt) = stopping_refusing();
    start(&mut reader);
    let (_, _, t) = hold_one(&mut reader, &script);
    let (_, unread, _) = hold_one(&mut reader, &script);
    t.set_terminal(0);
    *feed.acknowledge.lock().unwrap() = Some(FeedErrorKind::Fatal);
    assert!(reader.stop_reading().is_err());
    assert_eq!(script.handed_back(), vec![unread]);
}

/// Pins that `stop_reading` renews each kept unit once and no unit it
/// hands back.
#[test]
fn a_kept_unit_is_renewed_once_at_the_hand_back() {
    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (_, kept, t) = hold_one(&mut reader, &script);
    hold_one(&mut reader, &script);
    t.set_terminal(3);
    reader.stop_reading().unwrap();
    assert_eq!(script.renewed(), vec![kept]);
}

/// Pins that a stopping reader opens a held unit's pending ranges into
/// the room its finished ranges leave, receives nothing, and reads on
/// until the last range ends; and that `stop_reading` hands back a unit
/// with ranges still pending.
#[test]
fn a_unit_cut_into_more_ranges_than_units_held_opens_its_ranges_while_stopping() {
    let (mut reader, script, _rt) = stopping_reader_holding(1);
    let receipt = script.deliver(ranged_unit("a", 3));
    script.deliver(descriptor_unit(0));
    start(&mut reader);
    let mut lane = partitions(&lanes_added(poll(&mut reader)))[0];
    for range in 0..3 {
        assert!(reader.reading_on_stop(), "range {range}");
        finish(&mut reader, lane, 3);
        lanes_retired(poll(&mut reader));
        if range < 2 {
            lane = partitions(&lanes_added(poll(&mut reader)))[0];
        }
    }
    assert_eq!(script.acknowledged(), vec![receipt]);
    assert!(!reader.reading_on_stop());
    assert_eq!(script.delivered().len(), 1, "received while stopping");

    let pipeline = unique_name("reader");
    let rendered = render_local(|| {
        let metrics = source_metrics(pipeline.clone(), "src");
        let (feed, script) = scripted_feed();
        script.hand_back_on_stop();
        let (mut reader, _rt) = reader_over(Arc::new(feed), Some(1), Some(metrics));
        let receipt = script.deliver(ranged_unit("a", 3));
        start(&mut reader);
        lanes_added(poll(&mut reader));
        reader.stop_reading().unwrap();
        assert_eq!(script.handed_back(), vec![receipt]);
        assert_eq!(lanes_revoked(poll(&mut reader)).len(), 1);
        assert_idle(poll(&mut reader));
    });
    assert_eq!(remaining_objects(&rendered, &pipeline), 0.0);
}

/// Pins that `reading_on_stop` reads on for a unit whose lane reported an
/// overwrite and then decided end-of-input since the last poll, so the
/// stop waits for the re-enqueue to confirm.
#[test]
fn reading_on_stop_reads_an_overwrite_sent_before_the_terminal() {
    let (mut reader, script, _rt) = stopping_reader();
    script.hold_publishes();
    let (r, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    reader.lanes[&lanes[0]].tracker.set_terminal(3);
    assert!(reader.reading_on_stop(), "its re-enqueue is unconfirmed");
    assert_eq!(script.published().len(), 1);
    script.release_publishes();
    reader.commit(&[(lanes[0], 3)]).unwrap();
    poll(&mut reader);
    assert!(!reader.reading_on_stop());
    reader.stop_reading().unwrap();
    assert_eq!(script.acknowledged(), vec![r]);
    assert!(script.handed_back().is_empty());
}

/// Pins that a fatal answer to a re-enqueue that the stop reads first
/// fails `stop_reading`, after the unit is handed back.
#[test]
fn a_fatal_re_enqueue_read_at_the_stop_fails_stop_reading() {
    let (mut reader, script, _rt) = stopping_reader();
    script.refuse_next_publish(FeedErrorKind::Fatal);
    let (r, lanes) = open_notification(&mut reader, &script, &[("a.ndjson", 10)], 0);
    report_overwrite(&reader, lanes[0], "a.ndjson", 20);
    let outcome = reader.stop_reading();
    assert_eq!(script.published().len(), 1, "the re-enqueue was published");
    assert_eq!(script.handed_back(), vec![r]);
    let Err(e) = outcome else {
        panic!("a fatal re-enqueue at the stop did not fail the call: {outcome:?}");
    };
    assert!(e.reason().contains("re-enqueueing"), "{e}");
}

/// Pins that a unit whose hand-back the feed answers `Gone` is let go in
/// the hand-back and its lane revoked, though the feed still renews it.
#[test]
fn a_hand_back_answered_gone_lets_the_unit_go() {
    let (mut reader, feed, script, _rt) = stopping_refusing();
    start(&mut reader);
    let (p, first, _) = hold_one(&mut reader, &script);
    *feed.hand_back.lock().unwrap() = Some((first, FeedErrorKind::Gone));
    reader.stop_reading().unwrap();
    assert!(reader.deliveries.is_empty(), "the unit is still held");
    assert!(!reader.lanes.contains_key(&p), "its lane is still held");
    assert_eq!(lanes_revoked(poll(&mut reader)).len(), 1);
}

/// Pins that the stop's log counts as kept only the units held for the
/// final commit: no failing unit, and no unit its renewal at the stop
/// lets go.
#[test]
fn the_stop_counts_as_kept_only_units_held_for_the_final_commit() {
    let (mut reader, script, _rt) = stopping_reader_holding(2);
    script.deliver(descriptor_unit(0));
    script.deliver(descriptor_unit(1));
    start(&mut reader);
    let lanes = partitions(&lanes_added(poll(&mut reader)));
    reader.lanes[&lanes[0]].tracker.set_terminal(5);
    report_poison(&reader, lanes[1], PoisonKind::NotFound);
    let logs = spate_test::capture_logs(tracing::Level::INFO, || {
        reader.stop_reading().unwrap();
    });
    assert_eq!(script.failed().len(), 1);
    assert!(script.handed_back().is_empty());
    assert!(
        logs.iter()
            .any(|l| l.contains("kept=1") && l.contains("handed_back=0")),
        "a failing unit counted: {logs:?}"
    );

    let (mut reader, script, _rt) = stopping_reader();
    start(&mut reader);
    let (_, a, ta) = hold_one(&mut reader, &script);
    ta.set_terminal(5);
    script.redeliver(a);
    let logs = spate_test::capture_logs(tracing::Level::INFO, || {
        reader.stop_reading().unwrap();
    });
    assert!(script.gone().contains(&a), "the renewal was answered Gone");
    assert!(reader.deliveries.is_empty(), "the unit was let go");
    assert!(
        logs.iter()
            .any(|l| l.contains("kept=0") && l.contains("handed_back=0")),
        "a unit let go counted: {logs:?}"
    );
}
