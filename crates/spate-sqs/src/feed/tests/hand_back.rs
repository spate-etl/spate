use super::*;

/// Pins that the feed reports it hands back, which turns on the reserve
/// check at startup and the read to the reserve at a stop.
#[tokio::test(start_paused = true)]
async fn an_sqs_feed_hands_back() {
    let (feed, _queue) = start(MINUTE);
    assert!(feed.hands_back());
}

/// Pins that a handed-back unit is set visible at once, with no tick, bounded
/// by one renewal period or its deadline, and that its receipt is gone
/// afterwards.
#[tokio::test(start_paused = true)]
async fn a_handed_back_unit_is_set_visible_at_once() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    feed.hand_back(d.receipt).unwrap();
    let at = SystemClock.now();
    settle_tasks().await;
    assert_eq!(SystemClock.now(), at, "no time moved");
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    assert_eq!(queue.visibility().len(), 1, "one call");
    assert_eq!(queue.visibility_within(), [Some(MINUTE / 3)]);
    assert_eq!(
        feed.renew(d.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
    assert_eq!(
        feed.acknowledge(d.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
    assert_eq!(
        feed.hand_back(d.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

/// Pins the hand-back's deadline rule at its boundary: at the deadline the
/// receipt is gone and nothing is sent, and a second before it the unit is
/// set visible.
#[tokio::test(start_paused = true)]
async fn a_hand_back_at_its_deadline_is_gone_and_unsent() {
    for (before, sent) in [(Duration::ZERO, false), (Duration::from_secs(1), true)] {
        let (feed, queue) = start(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        // The tick at 20 s extends the unit, as handed out; no later tick
        // does.
        tokio::time::advance(Duration::from_secs(21)).await;
        until("the tick extends the unit", || {
            queue.visibility().len() == 1
        })
        .await;
        settle_tasks().await;
        let deadline = feed.deadline_of(d.receipt).unwrap();
        tokio::time::advance(deadline - before - SystemClock.now()).await;
        settle_tasks().await;
        let answer = feed.hand_back(d.receipt);
        settle_tasks().await;
        if sent {
            answer.unwrap();
            assert_eq!(handed_back(&queue.visibility()), ["h0"]);
        } else {
            assert_eq!(answer.unwrap_err().kind(), FeedErrorKind::Gone);
            assert!(handed_back(&queue.visibility()).is_empty());
        }
    }
}

/// Pins that a hand-back of a receipt gone after a refused extension, of an
/// unknown receipt, and of a receipt still buffered is `Gone` and sends
/// nothing.
#[tokio::test(start_paused = true)]
async fn a_gone_unknown_or_buffered_receipt_handed_back_is_gone() {
    let (feed, queue) = start(MINUTE);
    let taken = one_taken_one_buffered(&feed, &queue).await;
    let buffered = Receipt(feed.lock().buffered[0]);
    queue.fail_next_visibility(vec![failure(0, "ReceiptHandleIsInvalid")]);
    step(Duration::from_secs(20)).await;
    until("the tick extends the units", || {
        queue.visibility().len() == 1
    })
    .await;
    for receipt in [taken.receipt, Receipt(999), buffered] {
        assert_eq!(
            feed.hand_back(receipt).unwrap_err().kind(),
            FeedErrorKind::Gone,
            "{receipt}"
        );
    }
    settle_tasks().await;
    assert!(handed_back(&queue.visibility()).is_empty());
}

/// Pins that a hand-back whose unit's deadline comes while it waits behind
/// an extension call is dropped unsent, and one still before its deadline is
/// sent.
#[tokio::test(start_paused = true)]
async fn a_hand_back_whose_deadline_passes_while_queued_is_dropped_unsent() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("b"));
    let b = receive_n(&feed, &park, 1).await.remove(0);
    // SQS refuses the tick's extension of `b`, so `b` lapses at 60 s, before
    // the held extension of `a` and `c` below gives up at 61 s.
    queue
        .inner
        .fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
    tokio::time::advance(Duration::from_secs(21)).await;
    until("the tick tries to extend `b`", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    tokio::time::advance(Duration::from_secs(5)).await;
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("c"));
    let got = receive_n(&feed, &park, 2).await;
    let c = got[1].receipt;
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("the tick's extension of `a` is held", || {
        queue.inner.visibility().len() == 2
    })
    .await;
    let b_deadline = feed.deadline_of(b.receipt).unwrap();
    let c_deadline = feed.deadline_of(c).unwrap();
    assert!(b_deadline < c_deadline);
    feed.hand_back(b.receipt).unwrap();
    feed.hand_back(c).unwrap();
    step(b_deadline - SystemClock.now() + Duration::from_secs(2)).await;
    assert_eq!(handed_back(&queue.inner.visibility()), ["h2"]);
}

/// Pins that hand-backs queued together go out in one batch, in the order
/// they were queued.
#[tokio::test(start_paused = true)]
async fn hand_backs_queued_together_go_out_in_one_batch() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    let a = receive_n(&feed, &park, 1).await.remove(0);
    tokio::time::advance(Duration::from_secs(10)).await;
    queue.ready(Message::new("b"));
    let b = receive_n(&feed, &park, 1).await.remove(0);
    feed.hand_back(b.receipt).unwrap();
    feed.hand_back(a.receipt).unwrap();
    settle_tasks().await;
    assert_eq!(queue.visibility().len(), 1, "one batch");
    assert_eq!(handed_back(&queue.visibility()), ["h1", "h0"]);
    assert_eq!(queue.visibility_within(), [Some(MINUTE / 3)]);
}

/// Pins that a hand-back entry SQS refuses is dropped, never sent again, and
/// leaves the feed working.
#[tokio::test(start_paused = true)]
async fn a_refused_hand_back_entry_is_dropped() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.fail_next_visibility(vec![failure(
        0,
        "AWS.SimpleQueueService.MessageNotInflight",
    )]);
    feed.hand_back(d.receipt).unwrap();
    settle_tasks().await;
    step(Duration::from_secs(60)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"], "sent once");
    assert!(feed.receive(1).is_ok());
}

/// Pins that a hand-back call the queue fails whole is retried with backoff,
/// and not past its unit's deadline.
#[tokio::test(start_paused = true)]
async fn a_failed_hand_back_call_is_retried_within_its_bound() {
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    for _ in 0..100 {
        queue
            .inner
            .fail_next_visibility_call(CallError::retryable("InternalError"));
    }
    feed.hand_back(d.receipt).unwrap();
    pass_armed(&clock, Duration::from_secs(90)).await;
    // Each call is recorded by both, in the same order.
    let calls = queue.inner.visibility();
    let at = queue.visibility_at.lock().unwrap().clone();
    let sent: Vec<Instant> = calls
        .iter()
        .zip(&at)
        .filter(|(call, _)| call.iter().any(|e| e.seconds == 0))
        .map(|(_, t)| *t)
        .collect();
    assert!(sent.len() > 1, "the hand-back was not retried: {calls:?}");
    assert!(
        sent.iter().all(|t| *t < deadline),
        "a hand-back was sent at or past {deadline:?}: {sent:?}"
    );
}

/// Pins that a hand-back retry whose wait ends at its unit's deadline is
/// given up unsent, though the same jump passes the end of its pass.
#[tokio::test(start_paused = true)]
async fn a_hand_back_retry_woken_at_its_deadline_is_given_up() {
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    queue.fail_next_visibility_call(CallError::retryable("InternalError"));
    let from = clock.now();
    feed.hand_back(d.receipt).unwrap();
    retry_deadline(&clock, from, FIRST_STEP).await;
    clock.advance(deadline - clock.now());
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"], "sent once");
}

/// Pins that a hand-back waits for an extension of the same unit already in
/// flight, and that no extension of it follows: within one chunk, and when
/// the unit is in the last of three chunks of the same tick, all in flight
/// together, where the hand-back goes out once every chunk is answered.
#[tokio::test(start_paused = true)]
async fn a_hand_back_is_sent_after_an_extension_of_the_same_receipt_in_flight() {
    for units in [1, 21] {
        let (feed, queue) = start_gated(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        for i in 0..units {
            queue.inner.ready(Message::new(&format!("u{i}")));
        }
        let got = receive_n(&feed, &park, units).await;
        let r = got.last().unwrap().receipt;
        let handle = format!("h{}", units - 1);
        let chunks = units.div_ceil(BATCH_ENTRIES);
        queue.hold_visibility();
        step(Duration::from_secs(20)).await;
        until("every chunk is held", || {
            queue.inner.visibility().len() == chunks
        })
        .await;
        feed.hand_back(r).unwrap();
        settle_tasks().await;
        assert_eq!(
            queue.inner.visibility().len(),
            chunks,
            "sent behind the chunks"
        );
        queue.release_visibility();
        settle_tasks().await;
        step(Duration::from_secs(40)).await;
        let calls = queue.inner.visibility();
        let back = calls
            .iter()
            .position(|c| c.iter().any(|e| e.handle == handle && e.seconds == 0))
            .expect("the hand-back was sent");
        assert_eq!(back, chunks, "{units} units: {calls:?}");
        assert!(
            !extended(&calls[back..]).contains(&handle),
            "{units} units: extended after its hand-back: {calls:?}"
        );
        if units == 1 {
            assert_eq!(extended(&calls[..back]), [handle]);
        }
    }
}

/// Pins that during a stop an extension call is bounded, so a hand-back
/// queued behind one that SQS does not answer is sent once the bound passes.
#[tokio::test(start_paused = true)]
async fn a_hand_back_waits_at_most_the_stop_bound_behind_an_extension() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.stop_receiving();
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("the extension is held", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    queue.visibility_held.store(false, Ordering::SeqCst);
    feed.hand_back(got[1].receipt).unwrap();
    settle_tasks().await;
    assert_eq!(
        queue.inner.visibility().len(),
        1,
        "sent behind the extension"
    );
    tokio::time::advance(STOP_EXTENSION_BOUND).await;
    settle_tasks().await;
    assert_eq!(handed_back(&queue.inner.visibility()), ["h1"]);
    assert_eq!(
        queue.inner.visibility_within()[0],
        Some(STOP_EXTENSION_BOUND)
    );
}

/// Pins that two receipts for one message settle apart: handing back the
/// second leaves the first held, extended and deleted on its own.
#[tokio::test(start_paused = true)]
async fn a_second_receipt_handed_back_leaves_the_first_held() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    queue.ready(Message::new("u").same_message_as("m0"));
    let got = receive_n(&feed, &park, 2).await;
    feed.stop_receiving();
    feed.hand_back(got[1].receipt).unwrap();
    settle_tasks().await;
    step(Duration::from_secs(20)).await;
    feed.acknowledge(got[0].receipt).unwrap();
    settle_tasks().await;
    let calls = queue.visibility();
    assert_eq!(handed_back(&calls), ["h1"]);
    assert_eq!(extended(&calls[1..]), ["h0"], "{calls:?}");
    assert_eq!(queue.deletes().len(), 1);
    assert_eq!(queue.deletes()[0][0].handle, "h0");
}

/// The bound each hand-back call was given, in call order.
fn hand_back_within(queue: &ScriptedQueue) -> Vec<Option<Duration>> {
    queue
        .visibility()
        .iter()
        .zip(queue.visibility_within())
        .filter(|(call, _)| call.iter().all(|e| e.seconds == 0))
        .map(|(_, within)| within)
        .collect()
}

/// Receive a kept unit and one to hand back, and renew the kept one for
/// nine tenths of a renewal period, just short of the first tick.
async fn kept_and_other(
    feed: &SqsFeed,
    queue: &ScriptedQueue,
    visibility: Duration,
) -> [Receipt; 2] {
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("kept"));
    queue.ready(Message::new("handed back"));
    let got = receive_n(feed, &park, 2).await;
    renew_through(feed, &[got[0].receipt], visibility * 3 / 10, "before").await;
    [got[0].receipt, got[1].receipt]
}

/// Pins that a held unit the reader keeps renewing survives one hand-back
/// call SQS is slow to answer, sent from the renewal task just before a
/// tick. Regression for #1452.
#[tokio::test(start_paused = true)]
async fn a_renewed_unit_survives_one_slow_hand_back_call() {
    for visibility in [3, 30, 60] {
        let visibility = Duration::from_secs(visibility);
        let (feed, queue) = start(visibility);
        let [kept, other] = kept_and_other(&feed, &queue, visibility).await;
        queue.delay_next_visibility_call(MINUTE);
        feed.hand_back(other).unwrap();
        let what = format!("visibility {visibility:?}, after the hand-back");
        renew_through(&feed, &[kept], 2 * visibility, &what).await;
    }
}

/// Pins that a held unit the reader keeps renewing survives hand-back calls
/// SQS never answers, each followed by a retry that is slow again.
/// Regression for #1452.
#[tokio::test(start_paused = true)]
async fn a_renewed_unit_survives_hand_back_calls_sqs_keeps_slow() {
    for visibility in [3, 30] {
        let visibility = Duration::from_secs(visibility);
        let (feed, queue) = start(visibility);
        let [kept, other] = kept_and_other(&feed, &queue, visibility).await;
        queue.slow_hand_backs(Some(MINUTE));
        feed.hand_back(other).unwrap();
        let what = format!("visibility {visibility:?}, after the hand-back");
        renew_through(&feed, &[kept], 2 * visibility, &what).await;
    }
}

/// Pins that a held unit the reader keeps renewing survives a hand-back
/// whose every call SQS fails at once, retried with backoff until a
/// deadline later than the held unit's. Regression for #1452.
#[tokio::test(start_paused = true)]
async fn a_renewed_unit_survives_a_hand_back_sqs_keeps_failing() {
    let visibility = Duration::from_secs(30);
    let (feed, queue) = start(visibility);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("kept"));
    let kept = receive_n(&feed, &park, 1).await.remove(0).receipt;
    renew_through(&feed, &[kept], Duration::from_secs(4), "before").await;
    queue.ready(Message::new("handed back"));
    let other = receive_n(&feed, &park, 1).await.remove(0).receipt;
    renew_through(&feed, &[kept], Duration::from_secs(5), "before").await;
    queue.fail_hand_backs(Some(CallError::retryable("InternalError")));
    feed.hand_back(other).unwrap();
    renew_through(&feed, &[kept], 2 * visibility, "after the hand-back").await;
    assert!(handed_back(&queue.visibility()).len() > 2, "retried");
}

/// Pins that a held unit survives more hand-backs than one batch carries,
/// queued over a renewal period while SQS answers none of them, and that a
/// batch given up is sent again first. Regression for #1452.
#[tokio::test(start_paused = true)]
async fn held_units_survive_many_slow_hand_backs() {
    let visibility = Duration::from_secs(30);
    let (feed, queue) = start(visibility);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..22 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 22).await;
    let kept = got[0].receipt;
    renew_through(&feed, &[kept], Duration::from_secs(9), "before").await;
    queue.slow_hand_backs(Some(MINUTE));
    for d in &got[1..12] {
        feed.hand_back(d.receipt).unwrap();
    }
    for d in &got[12..] {
        renew_through(&feed, &[kept], Duration::from_secs(1), "handing back").await;
        feed.hand_back(d.receipt).unwrap();
    }
    renew_through(&feed, &[kept], 2 * visibility, "after the hand-backs").await;
    let calls: Vec<Vec<String>> = queue
        .visibility()
        .iter()
        .filter(|call| call.iter().all(|e| e.seconds == 0))
        .map(|call| call.iter().map(|e| e.handle.clone()).collect())
        .collect();
    assert!(calls.len() > 1, "{calls:?}");
    assert_eq!(calls[1], calls[0], "the batch given up goes first");
}

/// Pins that a unit the worker holds through a stop keeps its lease while
/// SQS answers none of the hand-backs of the units still buffered, and that
/// those hand-backs carry only the buffered units, each before its deadline.
/// Regression for #1452.
#[tokio::test(start_paused = true)]
async fn a_held_unit_survives_a_slow_hand_back_at_the_stop() {
    let visibility = Duration::from_secs(30);
    let (feed, queue) = start_gated(visibility);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..11 {
        queue.inner.ready(Message::new(&format!("u{i}")));
    }
    assert!(feed.receive(11).unwrap().is_empty());
    until("the units are buffered", || feed.buffered() == 11).await;
    assert!(park.park(Duration::ZERO));
    let taken = feed.receive(1).unwrap().remove(0);
    let start = SystemClock.now();
    queue.inner.slow_hand_backs(Some(MINUTE));
    step(Duration::from_secs(9)).await;
    feed.stop_receiving();
    let mut deadline = feed.deadline_of(taken.receipt).unwrap();
    let mut moved = 0;
    for _ in 0..(2 * visibility).as_millis() / 100 {
        step(Duration::from_millis(100)).await;
        let now = feed.deadline_of(taken.receipt).unwrap();
        assert!(
            now > SystemClock.now(),
            "lapsed {:?} in",
            SystemClock.now() - start
        );
        moved += usize::from(now != deadline);
        deadline = now;
    }
    assert!(moved >= 5, "extended on {moved} ticks");
    feed.acknowledge(taken.receipt).unwrap();
    let at = queue.visibility_at.lock().unwrap().clone();
    let buffered: Vec<String> = (1..11).map(|i| format!("h{i}")).collect();
    let hand_backs: Vec<_> = queue
        .inner
        .visibility()
        .into_iter()
        .zip(at)
        .filter(|(call, _)| call.iter().all(|e| e.seconds == 0))
        .collect();
    assert!(!hand_backs.is_empty());
    for (call, sent) in hand_backs {
        assert!(sent < start + visibility, "sent {:?} in", sent - start);
        for e in call {
            assert!(buffered.contains(&e.handle), "{}", e.handle);
        }
    }
}

/// Pins the bound of a hand-back call: one renewal period from the start of
/// its pass, or the time left to its batch's earliest deadline, or a
/// close's bound, if that is shorter. A batch left when a pass ends waits
/// for the next one. Regression for #1452.
#[tokio::test(start_paused = true)]
async fn a_hand_back_call_is_bounded_by_the_period_and_the_time_left() {
    let s = Duration::from_secs;
    // Hand back one unit `at` into its visibility, after SQS refuses the
    // tick's extension so the deadline stays at 60 s.
    for (at, within) in [(0, s(20)), (40, s(20)), (45, s(15))] {
        let (feed, queue) = start(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        queue.fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
        step(s(at)).await;
        feed.hand_back(d.receipt).unwrap();
        settle_tasks().await;
        assert_eq!(hand_back_within(&queue), [Some(within)], "at {at} s");
    }
    // A second unit, later in the batch, does not lengthen the bound.
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    let a = receive_n(&feed, &park, 1).await.remove(0);
    queue.fail_next_visibility(vec![failure(0, "InvalidParameterValue")]);
    step(s(26)).await;
    queue.ready(Message::new("b"));
    let b = receive_n(&feed, &park, 1).await.remove(0);
    step(s(19)).await;
    feed.hand_back(b.receipt).unwrap();
    feed.hand_back(a.receipt).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h1", "h0"]);
    assert_eq!(hand_back_within(&queue), [Some(s(15))], "earliest deadline");
    // A close's bound past the period does not lengthen it.
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    receive_n(&feed, &park, 1).await;
    let _closed = feed.close(s(30)).unwrap();
    settle_tasks().await;
    assert_eq!(hand_back_within(&queue), [Some(s(20))], "close");
    // Eleven hand-backs: the second batch gets what is left of the pass,
    // and none once the first takes all of it.
    for (first, second) in [(s(5), s(15)), (s(20), s(20))] {
        let (feed, queue) = start(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        for i in 0..11 {
            queue.ready(Message::new(&format!("u{i}")));
        }
        let got = receive_n(&feed, &park, 11).await;
        queue.delay_next_visibility_call(first);
        for d in &got {
            feed.hand_back(d.receipt).unwrap();
        }
        step(s(21)).await;
        assert_eq!(
            hand_back_within(&queue),
            [Some(s(20)), Some(second)],
            "first call {first:?}"
        );
    }
}

/// Pins that a hand-back call given up at the end of its pass is sent again
/// at once, after the tick that is due by then.
#[tokio::test(start_paused = true)]
async fn a_hand_back_given_up_at_the_period_is_sent_again_at_once() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let start = SystemClock.now();
    queue.inner.delay_next_visibility_call(MINUTE);
    feed.hand_back(d.receipt).unwrap();
    settle_tasks().await;
    step(Duration::from_secs(21)).await;
    assert_eq!(handed_back(&queue.inner.visibility()), ["h0", "h0"]);
    let at: Vec<Duration> = queue
        .visibility_at
        .lock()
        .unwrap()
        .iter()
        .map(|t| *t - start)
        .collect();
    assert_eq!(at, [Duration::ZERO, Duration::from_secs(20)]);
}

/// Pins that a hand-back given up at the end of its pass and queued again
/// is not sent once its unit's deadline passes behind a held extension.
#[tokio::test(start_paused = true)]
async fn a_requeued_hand_back_is_not_sent_past_its_deadline() {
    let s = Duration::from_secs;
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("kept"));
    queue.inner.ready(Message::new("other"));
    let got = receive_n(&feed, &park, 2).await;
    let kept = got[0].receipt;
    // SQS refuses the 20 s tick's extension of the other unit, so its
    // deadline stays at 60 s.
    queue
        .inner
        .fail_next_visibility(vec![failure(1, "InvalidParameterValue")]);
    renew_through(&feed, &[kept], s(38), "before").await;
    let other = feed.deadline_of(got[1].receipt).unwrap();
    queue.inner.slow_hand_backs(Some(MINUTE));
    feed.hand_back(got[1].receipt).unwrap();
    renew_through(&feed, &[kept], s(12), "during the pass").await;
    // The tick due at 40 s runs once the pass ends at 58 s, and its
    // extension is held past the other unit's deadline.
    queue.hold_visibility();
    renew_through(&feed, &[kept], s(8), "the pass ends").await;
    assert!(SystemClock.now() < other);
    renew_through(&feed, &[kept], other - SystemClock.now() + s(2), "held").await;
    queue.release_visibility();
    renew_through(&feed, &[kept], s(10), "after").await;
    assert_eq!(handed_back(&queue.inner.visibility()), ["h1"]);
}

/// Pins that a held unit the reader keeps renewing survives one slow
/// hand-back and, at the tick it delays, one slow extension. Regression for
/// #1452.
#[tokio::test(start_paused = true)]
async fn a_renewed_unit_survives_a_slow_hand_back_and_a_slow_extension() {
    let visibility = Duration::from_secs(30);
    let (feed, queue) = start(visibility);
    let [kept, other] = kept_and_other(&feed, &queue, visibility).await;
    queue.slow_hand_backs(Some(MINUTE));
    queue.delay_next_visibility_call(MINUTE);
    feed.hand_back(other).unwrap();
    renew_through(&feed, &[kept], 2 * visibility, "after the hand-back").await;
}

/// Pins that a hand-back given up at the end of its pass and queued again
/// is not sent once a close's bound has passed behind a slow extension.
#[tokio::test(start_paused = true)]
async fn a_requeued_hand_back_is_not_sent_past_a_close_bound() {
    let s = Duration::from_secs;
    let (feed, queue) = start_gated(MINUTE);
    let start = SystemClock.now();
    let [_kept, other] = kept_and_other(&feed, &queue.inner, MINUTE).await;
    queue.inner.slow_hand_backs(Some(MINUTE));
    queue.inner.delay_next_visibility_call(MINUTE);
    feed.hand_back(other).unwrap();
    step(s(22)).await;
    let closed_at = SystemClock.now();
    let _closed = feed.close(s(5)).unwrap();
    step(s(60)).await;
    let at = queue.visibility_at.lock().unwrap().clone();
    let calls: Vec<(bool, Duration)> = queue
        .inner
        .visibility()
        .into_iter()
        .zip(at)
        .map(|(call, t)| (call.iter().all(|e| e.seconds == 0), t - start))
        .collect();
    let bound = closed_at + s(5) - start;
    assert!(
        calls.iter().all(|&(zero, t)| !zero || t < bound),
        "bound {bound:?}, calls (hand-back, at) {calls:?}"
    );
}

/// Pins that a hand-back SQS fails with a transient error on every call,
/// given up at the end of its pass and queued again, is logged with the
/// error SQS returned.
#[test]
fn a_hand_back_given_up_at_the_period_is_logged_with_its_error() {
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let (feed, queue) = start(MINUTE);
            let (waker, park) = wake_channel();
            feed.set_waker(waker);
            queue.ready(Message::new("u"));
            let d = receive_n(&feed, &park, 1).await.remove(0);
            queue.fail_hand_backs(Some(CallError::retryable("InternalError")));
            feed.hand_back(d.receipt).unwrap();
            step(Duration::from_secs(25)).await;
            assert!(handed_back(&queue.visibility()).len() > 2, "retried");
        });
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("sending it again") && l.contains("InternalError")),
        "{lines:#?}"
    );
}

/// Pins a hand-back pass's bound to the feed's clock: tokio time does not end
/// a pass whose call is unanswered, and at a renewal period on the clock the
/// batch is queued again, sent again with bounds from the clock, and counted
/// once, and the time of its last hand-back is the clock's.
#[tokio::test(start_paused = true)]
async fn a_hand_back_pass_ends_by_the_injected_clock() {
    let period = MINUTE / 3;
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let base = clock.now();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    // Tokio time passes the unit's deadline, which the clock is short of.
    tokio::time::advance(2 * MINUTE).await;
    queue.hold_visibility();
    feed.hand_back(d.receipt).unwrap();
    until("the hand-back call is held", || {
        queue.visibility_at.lock().unwrap().len() == 1
    })
    .await;
    tokio::time::advance(2 * period).await;
    settle_tasks().await;
    assert_eq!(queue.visibility_at.lock().unwrap().len(), 1);
    assert_eq!(feed.lock().handing_back, 1, "tokio time ended the pass");
    until("the pass waits for its bound", || {
        clock.has_slept_until(base + period)
    })
    .await;
    clock.advance(period);
    until("the batch is sent again", || {
        queue.visibility_at.lock().unwrap().len() == 2
    })
    .await;
    assert_eq!(handed_back(&queue.inner.visibility()), ["h0", "h0"]);
    assert_eq!(hand_back_within(&queue.inner), [Some(period), Some(period)]);
    assert_eq!(*queue.visibility_at.lock().unwrap(), [base, base + period]);
    let st = feed.lock();
    assert_eq!(st.last_hand_back, Some(base + period));
    assert_eq!(st.unsent(), 1, "the batch is counted once");
}

/// Moves `clock` forward by `d`, to each deadline armed on it in turn, so
/// each timer fires at its own instant.
async fn pass_armed(clock: &IoTestClock, d: Duration) {
    let end = clock.now() + d;
    loop {
        settle_tasks().await;
        let now = clock.now();
        if now >= end {
            return;
        }
        let next = clock
            .slept_until()
            .into_iter()
            .filter(|&at| at > now)
            .min()
            .map_or(end, |at| at.min(end));
        clock.advance(next - now);
    }
}
