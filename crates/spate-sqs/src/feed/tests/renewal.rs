use super::*;
use tokio::sync::oneshot;

/// Pins the clamp to the 12-hour hold, counted from each receive: as a pure
/// rule, and through renewal ticks for a unit received again 12 h − 70 s after
/// its first receive, at a 12 h visibility.
#[tokio::test(start_paused = true)]
async fn an_extension_is_clamped_to_the_time_left() {
    let now = SystemClock.now();
    let secs = Duration::from_secs;
    for (left, ext) in [
        (secs(61), Some(secs(60))),
        (secs(59), Some(secs(59))),
        (secs(1), Some(secs(1))),
        (Duration::from_millis(999), None),
        (Duration::ZERO, None),
    ] {
        assert_eq!(extension(MINUTE, now + left, now), ext, "left {left:?}");
    }
    assert_eq!(hold_end(now), now + HOLD - secs(30));

    let (feed, queue) = start(HOLD);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let first = receive_n(&feed, &park, 1).await.remove(0);
    feed.fail(first.receipt, "handed back").unwrap();
    until("the fail is sent", || queue.visibility().len() == 1).await;
    tokio::time::advance(HOLD - secs(70)).await;

    queue.ready(Message::new("u").redelivered(2).same_message_as("m0"));
    let second = receive_n(&feed, &park, 1).await.remove(0);
    assert_eq!(second.deliveries, 2);
    let received = SystemClock.now();
    assert_eq!(
        feed.deadline_of(second.receipt),
        Some(received + HOLD - secs(30)),
        "the first visibility is clamped to this receive's hold"
    );

    // A renewal period is 4 h at a 12 h visibility.
    let period = HOLD / 3;
    for (tick, left) in [(1, 8), (2, 4)] {
        feed.renew(second.receipt).unwrap();
        tokio::time::advance(period).await;
        until("the tick extends the unit", || {
            queue.visibility().len() == 1 + tick
        })
        .await;
        let sent: Vec<i32> = queue.visibility()[tick].iter().map(|e| e.seconds).collect();
        let left = left * 60 * 60 - 30;
        assert_eq!(
            sent,
            [left],
            "tick {tick}: the time left of this receive's hold"
        );
    }

    feed.renew(second.receipt).unwrap();
    tokio::time::advance(period).await;
    settle_tasks().await;
    assert_eq!(queue.visibility().len(), 3, "no extension past the hold");
    assert_eq!(
        feed.renew(second.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

/// Pins that an extension SQS refuses for one receipt, with either code in
/// either spelling, makes only that receipt `Gone`, and that the others are
/// extended from the time the call was sent.
#[tokio::test(start_paused = true)]
async fn a_renewal_entry_the_queue_refuses_makes_only_its_receipt_gone() {
    for (index, code) in [
        (1, "ReceiptHandleIsInvalid"),
        (2, "ReceiptHandleIsInvalid"),
        (1, "AWS.SimpleQueueService.MessageNotInflight"),
    ] {
        let (feed, queue) = start(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        for i in 0..3 {
            queue.ready(Message::new(&format!("u{i}")));
        }
        let receipts: Vec<Receipt> = receive_n(&feed, &park, 3)
            .await
            .iter()
            .map(|d| d.receipt)
            .collect();
        for r in &receipts {
            feed.renew(*r).unwrap();
        }
        queue.fail_next_visibility(vec![failure(index, code)]);
        tokio::time::advance(Duration::from_secs(20)).await;
        let ticked = SystemClock.now();
        until("the tick extends the units", || {
            queue.visibility().len() == 1
        })
        .await;
        settle_tasks().await;
        assert_eq!(queue.visibility()[0].len(), 3);
        for (i, r) in receipts.iter().enumerate() {
            if i == index {
                assert_eq!(
                    feed.renew(*r).unwrap_err().kind(),
                    FeedErrorKind::Gone,
                    "{code}"
                );
            } else {
                assert_eq!(
                    feed.deadline_of(*r),
                    Some(ticked + MINUTE),
                    "{code}: entry {i}"
                );
                feed.renew(*r).unwrap();
            }
        }
    }
}

/// Pins that a tick extends only receipts renewed since the last one, in
/// batches of ten.
#[tokio::test(start_paused = true)]
async fn only_marked_receipts_are_extended() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..25 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let deliveries = receive_n(&feed, &park, 25).await;
    for d in &deliveries {
        feed.renew(d.receipt).unwrap();
    }
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the marked units are extended", || {
        queue.visibility().len() == 3
    })
    .await;
    let sizes: Vec<usize> = queue.visibility().iter().map(Vec::len).collect();
    assert_eq!(sizes, [10, 10, 5]);

    tokio::time::advance(Duration::from_secs(20)).await;
    settle_tasks().await;
    assert_eq!(
        queue.visibility().len(),
        3,
        "an unmarked receipt was extended"
    );
}

/// Pins that an extension call the queue fails whole is sent again at the
/// next tick without a new renewal.
#[tokio::test(start_paused = true)]
async fn a_failed_extension_call_is_sent_again_at_the_next_tick() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let delivery = receive_n(&feed, &park, 1).await.remove(0);
    feed.renew(delivery.receipt).unwrap();
    queue.fail_next_visibility_call(CallError::retryable("InternalError"));
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the first extension is sent", || {
        queue.visibility().len() == 1
    })
    .await;
    tokio::time::advance(Duration::from_secs(20)).await;
    let ticked = SystemClock.now();
    until("the extension is sent again", || {
        queue.visibility().len() == 2
    })
    .await;
    settle_tasks().await;
    assert_eq!(feed.deadline_of(delivery.receipt), Some(ticked + MINUTE));
}

/// Pins that a unit handed out with one renewal period left is kept when a
/// tick falls between the hand-out and the reader's first renew.
#[tokio::test(start_paused = true)]
async fn a_unit_handed_out_before_a_tick_is_kept_by_its_first_renew() {
    let (feed, queue) = start(MINUTE); // ticks near 0, 20, 40, 60, 80
    let (waker, _park) = wake_channel();
    feed.set_waker(waker);
    settle_tasks().await;
    step(Duration::from_millis(19_500)).await;
    queue.ready(Message::new("u"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("buffered", || feed.buffered() == 1).await; // deadline near 79.5 s
    step(Duration::from_secs(40)).await; // t near 59.5 s, 20 s left
    let got = feed.receive(1).unwrap();
    assert_eq!(
        got.len(),
        1,
        "a unit one period from its deadline is handed out"
    );
    let d = &got[0];
    let deadline = feed.deadline_of(d.receipt).unwrap();
    step(Duration::from_millis(600)).await; // the tick near 60 s runs first
    let renewed_at = SystemClock.now();
    feed.renew(d.receipt).unwrap();
    step(Duration::from_secs(21)).await;
    let renew = feed.renew(d.receipt).map_err(|e| e.kind());
    assert_eq!(
        renew,
        Ok(()),
        "renewed {:?} before its deadline, never extended: {:?}",
        deadline - renewed_at,
        queue.visibility()
    );
}

/// Pins that a held unit the reader keeps renewing survives one extension
/// call SQS does not answer, at visibilities either side of the 45 s edge:
/// the call is given up after one renewal period and sent once more at once,
/// with half the time left, and the next tick, with three periods left, is
/// bounded by one period. Regression for #1446.
#[tokio::test(start_paused = true)]
async fn a_renewed_unit_survives_one_slow_extension_call() {
    let ms = Duration::from_millis;
    for (visibility, first, second) in [
        (3, ms(1_000), ms(500)),
        (30, ms(10_000), ms(5_000)),
        (45, ms(15_000), ms(7_500)),
        (60, ms(20_000), ms(10_000)),
    ] {
        let visibility = Duration::from_secs(visibility);
        let (feed, queue) = start(visibility);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let held = receive_n(&feed, &park, 1).await.remove(0);
        queue.delay_next_visibility_call(MINUTE);
        renew_through(
            &feed,
            &[held.receipt],
            2 * visibility,
            &format!("visibility {visibility:?}"),
        )
        .await;
        assert_eq!(
            queue.visibility_within()[..3],
            [Some(first), Some(second), Some(first)],
            "visibility {visibility:?}"
        );
    }
}

/// Pins the running bound of an extension call: one renewal period, or half
/// the time left to the batch's earliest deadline when that is shorter.
/// Regression for #1446.
#[tokio::test(start_paused = true)]
async fn a_running_extension_is_bounded_by_the_period_and_the_time_left() {
    let secs = Duration::from_secs;
    // The 12 h hold ends 12 h − 30 s after the receive, so 8 h − 30 s is left
    // at the first tick.
    for (visibility, within) in [
        (secs(3), secs(1)),
        (MINUTE, secs(20)),
        (HOLD, HOLD / 3 - secs(15)),
    ] {
        let (feed, queue) = start(visibility);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let held = receive_n(&feed, &park, 1).await.remove(0);
        feed.renew(held.receipt).unwrap();
        tokio::time::advance(visibility / 3).await;
        until("the tick extends the unit", || {
            queue.visibility().len() == 1
        })
        .await;
        assert_eq!(
            queue.visibility_within(),
            [Some(within)],
            "visibility {visibility:?}"
        );
    }

    let (feed, queue) = start(MINUTE);
    let started = SystemClock.now();
    let held = hand_out_one_period_from_its_deadline(&feed, &queue).await;
    let deadline = feed.deadline_of(held.receipt).unwrap();
    let calls = queue.visibility_within().len();
    step(Duration::from_millis(600)).await;
    let tick = started + MINUTE;
    assert_eq!(
        queue.visibility_within()[calls..],
        [Some((deadline - tick) / 2)],
        "the tick near 60 s, {:?} before the deadline",
        deadline - tick
    );
}

/// Pins that a unit handed out with one renewal period left survives one
/// extension call SQS does not answer at the tick that follows.
/// Regression for #1446.
#[tokio::test(start_paused = true)]
async fn a_unit_handed_out_one_period_from_its_deadline_survives_one_slow_extension_call() {
    let (feed, queue) = start(MINUTE);
    let held = hand_out_one_period_from_its_deadline(&feed, &queue).await;
    queue.delay_next_visibility_call(MINUTE);
    renew_through(&feed, &[held.receipt], 2 * MINUTE, "handed out").await;
}

/// Pins that a batch is sent at most twice in a tick, so a call SQS keeps
/// failing does not loop on ever shorter bounds until its unit lapses.
#[tokio::test(start_paused = true)]
async fn a_batch_is_sent_at_most_twice_in_a_tick() {
    let (feed, queue) = start(MINUTE);
    let held = hand_out_one_period_from_its_deadline(&feed, &queue).await;
    feed.renew(held.receipt).unwrap();
    let calls = queue.visibility_within().len();
    for _ in 0..5 {
        queue.delay_next_visibility_call(MINUTE);
    }
    step(Duration::from_secs(19)).await;
    assert_eq!(
        queue.visibility_within()[calls..].len(),
        2,
        "{:?}",
        queue.visibility_within()
    );
}

/// Pins that the units of a later chunk survive a slow call for an earlier
/// chunk in the same tick, and a slow call of their own.
/// Regression for #1446.
#[tokio::test(start_paused = true)]
async fn units_after_a_slow_chunk_survive_it() {
    let visibility = Duration::from_secs(30);
    let (feed, queue) = start(visibility);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..21 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 21).await;
    let receipts: Vec<Receipt> = got.iter().map(|d| d.receipt).collect();
    queue.delay_next_visibility_call(MINUTE);
    queue.delay_next_visibility_call(Duration::ZERO);
    queue.delay_next_visibility_call(MINUTE);
    renew_through(&feed, &receipts, 2 * visibility, "21 units").await;
}

/// Pins that a unit one renewal period from its deadline at a tick survives
/// one extension call SQS does not answer when another batch of the same
/// tick takes most of a period to answer, since a batch is sent once more as
/// soon as its own call is given up.
#[tokio::test(start_paused = true)]
async fn a_unit_survives_one_unanswered_call_beside_a_slow_batch() {
    let (feed, queue) = start(MINUTE); // ticks near 20, 40, 60, 80
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    settle_tasks().await;
    step(Duration::from_millis(19_500)).await;
    queue.ready(Message::new("u"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("buffered", || feed.buffered() == 1).await; // deadline near 79.5 s
    // SQS refuses the extension of `u` at the tick near 20 s, so its
    // deadline stays near 79.5 s.
    queue.fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
    step(Duration::from_secs(40)).await; // t near 59.5 s, 20 s left
    let mut held: Vec<Receipt> = feed.receive(1).unwrap().iter().map(|d| d.receipt).collect();
    assert_eq!(held.len(), 1);
    for i in 0..10 {
        queue.ready(Message::new(&format!("f{i}")));
    }
    held.extend(receive_n(&feed, &park, 10).await.iter().map(|d| d.receipt));
    // At the tick near 60 s, SQS does not answer the call for the batch
    // holding `u`, and answers the other batch's call after 19.9 s.
    queue.delay_next_visibility_call(MINUTE);
    queue.delay_next_visibility_call(Duration::from_millis(19_900));
    renew_through(&feed, &held, Duration::from_secs(40), "beside a slow batch").await;
}

/// Pins that every chunk of a tick survives extension calls that each take
/// most of a renewal period, since no chunk waits behind another.
#[tokio::test(start_paused = true)]
async fn every_chunk_survives_uniformly_slow_extension_calls() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..11 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 11).await;
    let receipts: Vec<Receipt> = got.iter().map(|d| d.receipt).collect();
    for _ in 0..64 {
        queue.delay_next_visibility_call(Duration::from_secs(15));
    }
    renew_through(&feed, &receipts, 3 * MINUTE, "11 units, 15 s calls").await;
}

/// Pins that a buffered unit survives one extension call SQS does not answer
/// and is still handed out, since the call sent once more keeps it one
/// renewal period from its deadline. Regression for #1446.
#[tokio::test(start_paused = true)]
async fn a_buffered_unit_survives_one_slow_extension_call() {
    let (feed, queue) = start(Duration::from_secs(30));
    let taken = one_taken_one_buffered(&feed, &queue).await;
    queue.delay_next_visibility_call(MINUTE);
    renew_through(&feed, &[taken.receipt], Duration::from_secs(25), "taken").await;
    let got = feed.receive(1).unwrap();
    assert_eq!(
        got.iter().map(|d| d.unit.id.as_str()).collect::<Vec<_>>(),
        ["u1"],
        "the buffered unit is handed out at 25 s: {:?}",
        queue.visibility_within()
    );
}

/// Pins that an extension answered just before its bound counts from when
/// it was sent, as SQS counts it.
#[tokio::test(start_paused = true)]
async fn an_extension_answered_just_before_its_bound_counts_from_when_it_was_sent() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let started = SystemClock.now();
    let held = receive_n(&feed, &park, 1).await.remove(0);
    queue.delay_next_visibility_call(Duration::from_millis(19_900));
    step(Duration::from_millis(39_900)).await;
    assert_eq!(queue.visibility().len(), 1, "one extension, answered");
    assert_eq!(
        feed.deadline_of(held.receipt),
        Some(started + Duration::from_secs(20) + MINUTE)
    );
}

/// Pins the drop rule at its boundary: a buffered unit exactly one renewal
/// period from its deadline is handed out, and one a millisecond closer is
/// dropped unread.
#[tokio::test(start_paused = true)]
async fn a_buffered_unit_under_one_period_from_its_deadline_is_dropped_unread() {
    let period = MINUTE / 3;
    for (left, handed_out) in [(period, true), (period - Duration::from_millis(1), false)] {
        let (feed, queue) = start(MINUTE);
        let (waker, _park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        assert!(feed.receive(1).unwrap().is_empty());
        until("the unit is buffered", || feed.buffered() == 1).await;
        let deadline = feed.lock().held.values().next().unwrap().deadline;
        tokio::time::advance(deadline - left - SystemClock.now()).await;
        let got = feed.receive(1).unwrap();
        assert_eq!(got.len() == 1, handed_out, "{left:?} from its deadline");
        assert_eq!(feed.buffered(), 0);
    }
}

/// Pins the first deadline to when the receive was sent, so a unit that
/// arrives at the end of a long poll is not held locally past SQS's lapse.
#[tokio::test(start_paused = true)]
async fn the_first_deadline_counts_from_when_the_receive_was_sent() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.answer_at_end_of_poll();
    queue.ready(Message::new("late"));
    // The poll ends on the first tick, which would extend the buffered unit.
    queue.fail_next_visibility_call(CallError::retryable("InternalError"));
    let sent = SystemClock.now();
    assert!(feed.receive(1).unwrap().is_empty());
    until("the poll is sent", || queue.receives().len() == 1).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the unit is buffered", || park.park(Duration::ZERO)).await;
    let got = feed.receive(1).unwrap();
    assert_eq!(feed.deadline_of(got[0].receipt), Some(sent + MINUTE));
}

/// Pins that an extension SQS refuses with any other code leaves the
/// receipt's deadline where it was, so the unit lapses at it.
#[tokio::test(start_paused = true)]
async fn a_renewal_entry_refused_with_another_code_keeps_its_deadline() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let delivery = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(delivery.receipt).unwrap();
    feed.renew(delivery.receipt).unwrap();
    queue.fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the tick sends the extension", || {
        queue.visibility().len() == 1
    })
    .await;
    settle_tasks().await;
    assert_eq!(feed.deadline_of(delivery.receipt), Some(deadline));
    feed.renew(delivery.receipt).unwrap();
    tokio::time::advance(MINUTE).await;
    assert_eq!(
        feed.renew(delivery.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

/// Pins that a receipt marked before its deadline, whose next tick runs only
/// after the deadline, is not extended and reads as Gone.
#[tokio::test(start_paused = true)]
async fn a_marked_receipt_past_its_deadline_is_not_extended() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    settle_tasks().await;
    feed.renew(d.receipt).unwrap();
    // One jump past the deadline: the next tick runs after it.
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert!(
        queue.visibility().is_empty(),
        "a lapsed receipt was extended: {:?}",
        queue.visibility()
    );
    assert_eq!(
        feed.renew(d.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

fn extended_handles(calls: &[Vec<VisibilityEntry>]) -> Vec<String> {
    calls.iter().flatten().map(|e| e.handle.clone()).collect()
}

/// Pins that a unit received for the reader but not yet handed out is
/// extended on every tick while the reader is active, so it outlives its
/// first visibility. Regression for #1276.
#[tokio::test(start_paused = true)]
async fn a_buffered_unit_is_extended_until_the_reader_takes_it() {
    let (feed, queue) = start(MINUTE);
    let taken = one_taken_one_buffered(&feed, &queue).await;
    for _ in 0..4 {
        feed.renew(taken.receipt).unwrap();
        step(Duration::from_secs(20)).await;
    }
    let extended = extended_handles(&queue.visibility());
    assert!(
        extended.iter().any(|h| h == "h1"),
        "the buffered unit was never extended: {extended:?}"
    );
    let got = feed.receive(1).unwrap();
    assert_eq!(
        got.len(),
        1,
        "the buffered unit lapsed before the reader took it"
    );
}

/// Pins that a buffered unit is not extended once the reader stops calling
/// the feed, so a stalled worker loses it one visibility period after its
/// last extension.
#[tokio::test(start_paused = true)]
async fn a_buffered_unit_is_not_extended_once_the_reader_stops_calling() {
    let (feed, queue) = start(MINUTE);
    one_taken_one_buffered(&feed, &queue).await;
    step(Duration::from_secs(20)).await;
    until("the tick after the last call runs", || {
        !queue.visibility().is_empty()
    })
    .await;
    let quiet_from = queue.visibility().len();
    step(Duration::from_secs(80)).await;
    let later = extended_handles(&queue.visibility()[quiet_from..]);
    assert!(
        !later.iter().any(|h| h == "h1"),
        "extended for a reader that stopped calling: {later:?}"
    );
    assert!(
        feed.receive(1).unwrap().is_empty(),
        "the buffered unit outlived its deadline"
    );
}

/// Pins that a buffered unit whose extension SQS refuses as no longer held
/// is not extended again and is dropped unread at the next receive.
#[tokio::test(start_paused = true)]
async fn a_buffered_unit_the_queue_refuses_to_extend_is_dropped_unread() {
    let (feed, queue) = start(MINUTE);
    let taken = one_taken_one_buffered(&feed, &queue).await;
    feed.renew(taken.receipt).unwrap();
    // Entries go out sorted by receipt, so the buffered unit is entry 1.
    queue.fail_next_visibility(vec![failure(1, "ReceiptHandleIsInvalid")]);
    step(Duration::from_secs(20)).await;
    until("the tick extends the units", || {
        queue.visibility().len() == 1
    })
    .await;
    feed.renew(taken.receipt).unwrap();
    step(Duration::from_secs(20)).await;
    let later = extended_handles(&queue.visibility()[1..]);
    assert!(
        !later.iter().any(|h| h == "h1"),
        "a refused unit was extended again: {later:?}"
    );
    assert_eq!(
        feed.receive(1).unwrap().len(),
        0,
        "a gone unit was handed out"
    );
    assert_eq!(feed.buffered(), 0);
}

/// Pins that a reader calling only `receive`, with no unit to renew, keeps
/// its buffered units extended.
#[tokio::test(start_paused = true)]
async fn a_reader_that_only_receives_keeps_its_buffered_units() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..4 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    assert!(feed.receive(4).unwrap().is_empty());
    until("the units are buffered", || feed.buffered() == 4).await;
    assert!(park.park(Duration::ZERO));
    for at in [0, 30, 60] {
        let got = feed.receive(1).unwrap();
        assert_eq!(got.len(), 1, "nothing handed out at {at} s");
        step(Duration::from_secs(30)).await;
    }
    assert_eq!(
        feed.receive(1).unwrap().len(),
        1,
        "the last buffered unit lapsed"
    );
}

/// Pins that a buffered unit whose extension call failed whole is extended
/// at the next tick, after the reader stopped calling the feed.
#[tokio::test(start_paused = true)]
async fn a_failed_extension_of_a_buffered_unit_is_sent_again_at_the_next_tick() {
    let (feed, queue) = start(MINUTE);
    let taken = one_taken_one_buffered(&feed, &queue).await;
    feed.renew(taken.receipt).unwrap();
    queue.fail_next_visibility_call(CallError::retryable("InternalError"));
    step(Duration::from_secs(20)).await;
    until("the first extension is sent", || {
        queue.visibility().len() == 1
    })
    .await;
    step(Duration::from_secs(20)).await;
    let retried = extended_handles(&queue.visibility()[1..]);
    assert!(
        retried.iter().any(|h| h == "h1"),
        "the failed extension was not sent again: {retried:?}"
    );
}

/// Pins that a `receive` answered with a transient receive failure counts as
/// the reader polling, so its buffered unit is still extended.
#[tokio::test(start_paused = true)]
async fn a_receive_answered_with_a_receive_failure_keeps_buffered_units() {
    let (feed, queue) = start(MINUTE); // ticks near 20, 40, 60, 80
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    assert!(park.park(Duration::ZERO));
    for _ in 0..2 {
        // The receive task's next poll fails, and the reader's next
        // `receive` answers with it, handing out nothing.
        queue.fail_next_receive_call(CallError::retryable("InternalError"));
        step(Duration::from_secs(25)).await;
        assert_eq!(
            feed.receive(1).unwrap_err().kind(),
            FeedErrorKind::Retryable
        );
    }
    step(Duration::from_secs(35)).await; // t near 85 s
    assert_eq!(
        feed.receive(1).unwrap().len(),
        1,
        "the buffered unit lapsed while the reader polled"
    );
}

/// Pins that a Fatal visibility extension is returned by every later call.
#[tokio::test(start_paused = true)]
async fn a_fatal_renewal_is_sticky() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let delivery = receive_n(&feed, &park, 1).await.remove(0);
    feed.renew(delivery.receipt).unwrap();
    queue.fail_next_visibility_call(CallError::fatal("InvalidAction"));
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the extension is sent", || queue.visibility().len() == 1).await;
    until("the failure wakes the reader", || park.park(Duration::ZERO)).await;
    for _ in 0..2 {
        assert_eq!(feed.receive(1).unwrap_err().kind(), FeedErrorKind::Fatal);
    }
}

/// A feed over a real [`SdkQueue`](crate::queue::SdkQueue) against the
/// answering stub, loading credentials through `credentials`, with the
/// reader holding the one unit the stub hands out. Tokio time is paused
/// once the client is built.
async fn holding_one_unit(
    visibility: Duration,
    credentials: &Arc<crate::test_stub::ScriptedCredentials>,
) -> (SqsFeed, Delivery, Arc<crate::test_stub::Answered>) {
    let (http, answered) = crate::test_stub::sqs_stub();
    let (queue, cfg) = crate::test_stub::queue_with(http, visibility, credentials.provider()).await;
    // Paused only now: building the client reads the trust store on a
    // blocking thread.
    tokio::time::pause();
    let feed = SqsFeed::start(
        Arc::new(queue) as Arc<dyn Queue>,
        Arc::new(ScriptedQueue::default()) as Arc<dyn startup::QueueAttributes>,
        DEAD_URL.to_owned(),
        &cfg,
        &tokio::runtime::Handle::current(),
    );
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    let held = receive_n(&feed, &park, 1).await.remove(0);
    (feed, held, answered)
}

/// Renews `held` every 100 ms for `d`, asserting every renew is accepted,
/// with the extensions SQS answered and the provider's loads in the message.
async fn renew_with_counts(
    feed: &SqsFeed,
    held: &Delivery,
    d: Duration,
    answered: &crate::test_stub::Answered,
    credentials: &crate::test_stub::ScriptedCredentials,
) {
    let start = SystemClock.now();
    for _ in 0..d.as_millis() / 100 {
        assert_eq!(
            feed.renew(held.receipt).map_err(|e| e.kind()),
            Ok(()),
            "the unit lapsed {:?} in: extensions answered {}, credential loads started {}, \
             finished {}",
            SystemClock.now() - start,
            answered.extended.load(Ordering::SeqCst),
            credentials.started(),
            credentials.finished(),
        );
        step(Duration::from_millis(100)).await;
    }
    assert!(
        answered.extended.load(Ordering::SeqCst) > 0,
        "no extension reached SQS"
    );
}

/// Pins that a renewed unit survives a credentials load slower than the
/// running extension bound while no receive runs. At a 3 s visibility the
/// tick at 1 s starts a 1.2 s load and gives up at 2 s; with 1 s left the
/// batch is sent once more with 0.5 s, and that call is handed the load at
/// 2.2 s. A 200 ms load is the control. Regression for #1455.
#[tokio::test]
async fn a_renewed_unit_outlives_a_credentials_load_slower_than_its_extension_bound() {
    for reload in [Duration::from_millis(200), Duration::from_millis(1_200)] {
        let credentials = crate::test_stub::ScriptedCredentials::slow_reloads(reload);
        let (feed, held, answered) = holding_one_unit(Duration::from_secs(3), &credentials).await;
        renew_with_counts(
            &feed,
            &held,
            Duration::from_secs(4),
            &answered,
            &credentials,
        )
        .await;
        drop(feed);
        tokio::time::resume();
    }
}

/// Pins that a unit held through a stop survives a credentials load slower
/// than [`STOP_EXTENSION_BOUND`]. At a one-minute visibility the tick near
/// 20 s starts a 1.2 s load and gives up after 1 s; the load finishes with
/// no call waiting, and the tick near 40 s is handed it. Regression for
/// #1455.
#[tokio::test]
async fn a_held_unit_outlives_a_credentials_load_slower_than_the_stop_bound() {
    let credentials =
        crate::test_stub::ScriptedCredentials::slow_reloads(Duration::from_millis(1_200));
    let (feed, held, answered) = holding_one_unit(MINUTE, &credentials).await;
    feed.stop_receiving();
    renew_with_counts(
        &feed,
        &held,
        Duration::from_secs(70),
        &answered,
        &credentials,
    )
    .await;
}

/// Pins that dropping the feed ends a credentials load under way.
#[tokio::test]
async fn dropping_the_feed_ends_a_credentials_load_in_flight() {
    let (ended, mut dropped) = oneshot::channel::<()>();
    let guard = std::sync::Mutex::new(Some(ended));
    struct OnDrop(Option<oneshot::Sender<()>>);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            if let Some(ended) = self.0.take() {
                let _ = ended.send(());
            }
        }
    }
    let credentials = crate::test_stub::ScriptedCredentials::new(move |n| {
        let on_drop = OnDrop(if n == 0 {
            None
        } else {
            guard.lock().unwrap().take()
        });
        Box::pin(async move {
            if n == 0 {
                return Ok(crate::test_stub::stale_keys());
            }
            let _on_drop = on_drop;
            std::future::pending::<()>().await;
            unreachable!()
        })
    });
    let (feed, _held, _) = holding_one_unit(Duration::from_secs(3), &credentials).await;
    spate_test::wait_until_async(
        Duration::from_secs(10),
        "a tick starts a reload",
        async || credentials.started() >= 2,
    )
    .await;
    assert_eq!(credentials.started(), 2, "a tick started a reload");
    assert!(dropped.try_recv().is_err(), "the load is under way");
    drop(feed);
    tokio::time::timeout(MINUTE, dropped)
        .await
        .expect("the load ended")
        .unwrap();
}

/// Pins the renewal tick to the feed's clock: it is first due one renewal
/// period after the feed starts on that clock, tokio time does not fire it,
/// and the next is armed a period later.
#[tokio::test(start_paused = true)]
async fn the_renewal_tick_runs_on_the_injected_clock() {
    let clock = IoTestClock::frozen();
    let base = clock.now();
    let period = MINUTE / 3;
    // Tokio time moves before the feed starts, so a tick armed from tokio
    // time is armed apart from the clock.
    tokio::time::advance(MINUTE).await;
    let (feed, queue) = start_on_clock(MINUTE, &clock);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    receive_n(&feed, &park, 1).await;
    tokio::time::advance(3 * period).await;
    settle_tasks().await;
    assert!(queue.visibility().is_empty(), "tokio time fired the tick");
    until("the tick is armed", || clock.has_slept_until(base + period)).await;
    clock.advance(period);
    until("the tick extends the unit", || {
        queue.visibility().len() == 1
    })
    .await;
    let sent: Vec<i32> = queue.visibility()[0].iter().map(|e| e.seconds).collect();
    assert_eq!(sent, [60]);
    until("the next tick is armed", || {
        clock.has_slept_until(base + 2 * period)
    })
    .await;
    settle_tasks().await;
    assert_eq!(queue.visibility().len(), 1, "one extension per tick");
}

/// Pins that hand-backs sent between two ticks do not postpone the next:
/// it runs one renewal period after the feed started on its clock.
#[tokio::test(start_paused = true)]
async fn hand_backs_do_not_postpone_the_tick() {
    let s = Duration::from_secs;
    let period = MINUTE / 3;
    let (feed, queue, clock) = start_clocked(MINUTE);
    let base = clock.now();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..3 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 3).await;
    tokio::time::advance(3 * period).await;
    settle_tasks().await;
    assert!(queue.visibility().is_empty(), "tokio time fired the tick");
    clock.advance(s(5));
    feed.hand_back(got[1].receipt).unwrap();
    until("the first hand-back is sent", || {
        handed_back(&queue.visibility()) == ["h1"]
    })
    .await;
    clock.advance(s(10));
    feed.hand_back(got[2].receipt).unwrap();
    until("the second hand-back is sent", || {
        handed_back(&queue.visibility()) == ["h1", "h2"]
    })
    .await;
    settle_tasks().await;
    assert!(extended(&queue.visibility()).is_empty());
    clock.advance(base + period - clock.now());
    until("the tick extends the kept unit", || {
        extended(&queue.visibility()) == ["h0"]
    })
    .await;
    assert!(clock.has_slept_until(base + 2 * period));
}

/// Pins the late-tick rule on the feed's clock: a tick a hand-back pass holds
/// up runs as soon as the pass ends, and the next is armed a renewal period
/// after it was seen when it ran over 5 ms late, and a period after it was
/// due otherwise.
#[tokio::test(start_paused = true)]
async fn a_tick_missed_during_a_long_pass_runs_at_once_then_a_period_later() {
    let period = MINUTE / 3;
    for late in [Duration::from_millis(6), Duration::from_millis(5)] {
        let (feed, queue, clock) = start_gated_clocked(MINUTE);
        let base = clock.now();
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.inner.ready(Message::new("kept"));
        queue.inner.ready(Message::new("other"));
        let got = receive_n(&feed, &park, 2).await;
        queue.hold_visibility();
        feed.hand_back(got[1].receipt).unwrap();
        until("the hand-back call is held", || {
            queue.visibility_at.lock().unwrap().len() == 1
        })
        .await;
        tokio::time::advance(2 * period).await;
        settle_tasks().await;
        assert_eq!(queue.visibility_at.lock().unwrap().len(), 1, "{late:?}");
        until("the tick is armed", || clock.has_slept_until(base + period)).await;
        // The held call answers `late` past the tick, and extensions after
        // it are not held.
        clock.advance(period + late);
        queue.release_visibility();
        until("the due tick runs", || {
            extended(&queue.inner.visibility()) == ["h0"]
        })
        .await;
        let (next, not) = if late > Duration::from_millis(5) {
            (base + period + late + period, base + 2 * period)
        } else {
            (base + 2 * period, base + period + late + period)
        };
        until("the next tick is armed", || clock.has_slept_until(next)).await;
        assert!(!clock.has_slept_until(not), "{late:?} late");
    }
}

/// Pins that a tick due as a hand-back is queued sends its extension batch
/// before the hand-back batch.
#[tokio::test(start_paused = true)]
async fn a_tick_due_with_a_hand_back_queued_extends_first() {
    let period = MINUTE / 3;
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("kept"));
    queue.ready(Message::new("other"));
    let got = receive_n(&feed, &park, 2).await;
    tokio::time::advance(3 * period).await;
    settle_tasks().await;
    assert!(queue.visibility().is_empty(), "tokio time fired the tick");
    until("the tick is armed", || {
        clock.has_slept_until(clock.now() + period)
    })
    .await;
    clock.advance(period);
    feed.hand_back(got[1].receipt).unwrap();
    until("both batches are sent", || queue.visibility().len() == 2).await;
    let calls = queue.visibility();
    assert_eq!(extended(&calls[..1]), ["h0"], "{calls:?}");
    assert_eq!(handed_back(&calls[1..]), ["h1"], "{calls:?}");
}

/// Pins that `receive` on a pipeline thread drops a buffered unit by the
/// feed's clock: exactly one renewal period from its deadline it is handed
/// out, and a millisecond closer it is dropped unread.
#[tokio::test(start_paused = true)]
async fn receive_on_a_pipeline_thread_drops_by_the_injected_clock() {
    let period = MINUTE / 3;
    for (left, handed_out) in [(period, true), (period - Duration::from_millis(1), false)] {
        let (feed, queue, clock) = start_clocked(MINUTE);
        let (waker, _park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        assert!(feed.receive(1).unwrap().is_empty());
        until("the unit is buffered", || feed.buffered() == 1).await;
        let deadline = feed.lock().held.values().next().unwrap().deadline;
        tokio::time::advance(MINUTE).await;
        settle_tasks().await;
        assert_eq!(feed.buffered(), 1, "{left:?}");
        clock.advance(deadline - left - clock.now());
        let got = off_runtime(|| feed.receive(1).unwrap());
        assert_eq!(got.len() == 1, handed_out, "{left:?} from its deadline");
        assert_eq!(feed.buffered(), 0);
    }
}

/// Pins a unit's first deadline and the end of its hold to the feed's clock
/// at the receive.
#[tokio::test(start_paused = true)]
async fn the_first_deadline_counts_from_the_injected_clock() {
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    tokio::time::advance(MINUTE).await;
    clock.advance(Duration::from_secs(5));
    let t = clock.now();
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    assert_eq!(feed.deadline_of(d.receipt), Some(t + MINUTE));
    let hold_end = feed.lock().held[&d.receipt.0].hold_end;
    assert_eq!(hold_end, t + HOLD - MARGIN);
}

/// Pins an extension call's bound, the deadline it sets and the rule that
/// sends a failed call once more to the feed's clock: the call is given half
/// the time left on the clock when that is under a period, a failed call
/// with a period left is sent once more and one with a period and a
/// millisecond left is not, and an answered extension counts from the clock.
#[tokio::test(start_paused = true)]
async fn an_extension_bound_and_its_once_more_read_the_injected_clock() {
    let period = MINUTE / 3;
    for (offset, once_more) in [(Duration::ZERO, true), (Duration::from_millis(1), false)] {
        let (feed, queue, clock) = start_clocked(MINUTE);
        let base = clock.now();
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        until("the tick is armed", || clock.has_slept_until(base + period)).await;
        clock.advance(offset);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        let deadline = feed.deadline_of(d.receipt).unwrap();
        // SQS refuses the first tick's extension, so the deadline stays.
        queue.fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
        tokio::time::advance(2 * MINUTE).await;
        settle_tasks().await;
        assert!(queue.visibility().is_empty(), "tokio time fired the tick");
        clock.advance(base + period - clock.now());
        until("the first tick", || queue.visibility().len() == 1).await;
        feed.renew(d.receipt).unwrap();
        queue.fail_next_visibility_call(CallError::retryable("throttled"));
        until("the second tick is armed", || {
            clock.has_slept_until(base + 2 * period)
        })
        .await;
        clock.advance(period);
        until("the second tick", || queue.visibility().len() >= 2).await;
        settle_tasks().await;
        let half = (deadline - (base + 2 * period)) / 2;
        let mut expected = vec![Some(period), Some(half)];
        if once_more {
            expected.push(Some(half));
        }
        assert_eq!(queue.visibility_within(), expected, "{offset:?}");
    }

    let (feed, queue, clock) = start_clocked(MINUTE);
    let base = clock.now();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    tokio::time::advance(2 * MINUTE).await;
    until("the tick is armed", || clock.has_slept_until(base + period)).await;
    clock.advance(period);
    until("the tick extends the unit", || {
        queue.visibility().len() == 1
    })
    .await;
    settle_tasks().await;
    assert_eq!(feed.deadline_of(d.receipt), Some(base + period + MINUTE));
}
