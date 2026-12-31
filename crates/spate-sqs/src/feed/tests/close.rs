use super::*;
use spate_core::clock::LONGEST_DEADLINE;

/// Pins that the line logging a stopped feed carries the SDK's error and
/// none of the raw response.
#[test]
fn the_stop_line_carries_the_client_error_without_the_response() {
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let (feed, queue) = start(MINUTE);
            let denied = crate::error::call_error(
                "ReceiveMessage",
                crate::error::denied_with("hunter2"),
                None,
            );
            queue.fail_next_receive_call(denied);
            assert!(feed.receive(1).unwrap().is_empty());
            until("the feed stops", || feed.receive(1).is_err()).await;
        });
    });
    let stops: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("the SQS feed stopped"))
        .collect();
    assert_eq!(stops.len(), 1, "{lines:#?}");
    assert!(stops[0].contains("not authorized"), "{lines:#?}");
    assert!(!stops[0].contains("hunter2"), "{lines:#?}");
}

/// Pins the stop's log lines: one line for a stop asked twice, counting the
/// buffered units handed back and no hand-back queued before it, a hand-back
/// logged as one, and no line that reads as a failure.
#[test]
fn the_stop_logs_buffered_units_and_no_failure() {
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        rt.block_on(async {
            let (feed, queue) = start(MINUTE);
            let taken = one_taken_one_buffered(&feed, &queue).await;
            // The handed-out unit is entry 0, the buffered one entry 1.
            queue.fail_next_visibility(vec![failure(0, "ReceiptHandleIsInvalid")]);
            feed.hand_back(taken.receipt).unwrap();
            feed.stop_receiving();
            feed.stop_receiving();
            settle_tasks().await;
            assert_eq!(handed_back(&queue.visibility()), ["h0", "h1"]);
        });
    });
    let stops: Vec<&String> = lines.iter().filter(|l| l.contains("buffered=")).collect();
    assert_eq!(stops.len(), 1, "{lines:#?}");
    assert!(stops[0].contains("buffered=1"), "{lines:#?}");
    assert!(
        lines.iter().any(|l| l.contains("handing back")),
        "{lines:#?}"
    );
    assert!(
        !lines.iter().any(|l| l.to_lowercase().contains("fail")),
        "{lines:#?}"
    );
}

/// Pins that a stop sets each unit received and not yet handed out visible
/// at once, and hands out nothing more.
#[tokio::test(start_paused = true)]
async fn buffered_units_are_handed_back_when_the_feed_stops_receiving() {
    let (feed, queue) = start(MINUTE);
    one_taken_one_buffered(&feed, &queue).await;
    feed.stop_receiving();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h1"]);
    assert_eq!(feed.buffered(), 0);
    assert!(feed.receive(1).unwrap().is_empty());
}

/// Pins that a stopped feed sends no further receive, though the reader
/// asked for more units than it got.
#[tokio::test(start_paused = true)]
async fn a_stopped_feed_sends_no_receive() {
    let (feed, queue) = start(MINUTE);
    assert!(feed.receive(3).unwrap().is_empty());
    until("a receive is sent", || queue.receives().len() == 1).await;
    feed.stop_receiving();
    step(Duration::from_secs(40)).await;
    assert_eq!(queue.receives().len(), 1);
}

/// Pins that a receive waiting at the stop runs to its reply, whose unit is
/// set visible at once and never buffered, and that no receive follows.
#[tokio::test(start_paused = true)]
async fn a_receive_answered_after_the_stop_is_handed_back() {
    let (feed, queue) = start(MINUTE);
    queue.answer_at_end_of_poll();
    assert!(feed.receive(2).unwrap().is_empty());
    until("the poll is sent", || queue.receives().len() == 1).await;
    queue.ready(Message::new("late"));
    feed.stop_receiving();
    step(Duration::from_secs(20)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    assert_eq!(feed.buffered(), 0);
    step(Duration::from_secs(20)).await;
    assert_eq!(queue.receives().len(), 1);
}

/// Pins that from the stop every unit handed out is extended on each tick,
/// renewed or not, until it is acknowledged or handed back, each call
/// bounded by the stop's bound.
#[tokio::test(start_paused = true)]
async fn held_units_are_extended_from_the_stop_until_close() {
    let visibility = Duration::from_secs(3);
    let (feed, queue) = start(visibility);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.renew(got[0].receipt).unwrap();
    feed.stop_receiving();
    for tick in 1..=4 {
        let before: Vec<Instant> = got
            .iter()
            .map(|d| feed.deadline_of(d.receipt).unwrap())
            .collect();
        step(Duration::from_secs(1)).await;
        assert_eq!(queue.visibility().len(), tick, "tick {tick}");
        assert_eq!(extended(&queue.visibility()[tick - 1..]), ["h0", "h1"]);
        for (d, before) in got.iter().zip(before) {
            assert!(feed.deadline_of(d.receipt).unwrap() > before, "tick {tick}");
        }
    }
    assert!(
        queue
            .visibility_within()
            .iter()
            .all(|w| *w == Some(STOP_EXTENSION_BOUND))
    );
    feed.acknowledge(got[0].receipt).unwrap();
    feed.hand_back(got[1].receipt).unwrap();
    settle_tasks().await;
    let after = queue.visibility().len();
    step(Duration::from_secs(3)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h1"]);
    assert!(extended(&queue.visibility()[after..]).is_empty());
    assert_eq!(queue.deletes().len(), 1);
    assert_eq!(queue.deletes()[0][0].handle, "h0");
}

/// Pins that `close` sends the deletes still queued, each call bounded by
/// the close, and settles only once they are sent.
#[tokio::test(start_paused = true)]
async fn close_sends_queued_deletes_within_its_bound() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    feed.acknowledge(d.receipt).unwrap();
    let within = Duration::from_secs(10);
    let mut closed = feed.close(within).unwrap();
    assert!(closed.try_outcome().is_none(), "settled before the delete");
    settle_tasks().await;
    assert_eq!(queue.deletes().len(), 1);
    assert_eq!(queue.deletes()[0][0].handle, "h0");
    assert_eq!(queue.deletes_within(), [Some(within)]);
    assert!(within <= deadline - SystemClock.now());
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that a close whose bound is past the clock's range still sends a
/// delete held back past its first try, and settles once it lands.
#[tokio::test(start_paused = true)]
async fn a_close_past_the_clock_sends_a_held_back_delete() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    let got = receive_n(&feed, &park, 1).await;
    queue.delete_down.store(true, Ordering::SeqCst);
    for d in &got {
        feed.acknowledge(d.receipt).unwrap();
    }
    settle_tasks().await;
    let mut closed = feed.close(Duration::MAX).unwrap();
    settle_tasks().await;
    assert!(
        closed.try_outcome().is_none(),
        "settled with the delete down"
    );
    queue.delete_down.store(false, Ordering::SeqCst);
    tokio::time::advance(FIRST_STEP).await;
    settle_tasks().await;
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that a close whose bound is past the clock's range gives up a year
/// out: a delete held past that is counted given up.
#[tokio::test(start_paused = true)]
async fn a_close_past_the_clock_gives_up_a_year_out() {
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..11 {
        queue.inner.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 11).await;
    queue.hold_deletes();
    for d in &got {
        feed.acknowledge(d.receipt).unwrap();
    }
    let mut closed = feed.close(Duration::MAX).unwrap();
    let bound = clock.now() + LONGEST_DEADLINE;
    until("the first chunk is held", || {
        queue.inner.deletes().len() == 1
    })
    .await;
    until("the close waits for its bound", || {
        clock.has_slept_until(bound)
    })
    .await;
    assert!(closed.try_outcome().is_none());
    clock.advance(LONGEST_DEADLINE);
    queue.release_deletes();
    until("the close settles", || closed.try_outcome().is_some()).await;
    settle_tasks().await;
    assert!(closed.try_outcome().unwrap().is_err());
    assert_eq!(feed.lock().close.as_ref().unwrap().dropped, 1);
}

/// Pins that `close` waits for the delete batch the settle task is already
/// sending.
#[tokio::test(start_paused = true)]
async fn close_settles_after_the_batch_in_flight() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    queue.delete_down.store(true, Ordering::SeqCst);
    for d in &got {
        feed.acknowledge(d.receipt).unwrap();
    }
    settle_tasks().await;
    assert_eq!(queue.deletes_at.lock().unwrap().len(), 1, "in flight");
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert!(closed.try_outcome().is_none());
    queue.delete_down.store(false, Ordering::SeqCst);
    tokio::time::advance(FIRST_STEP).await;
    settle_tasks().await;
    assert_eq!(queue.inner.deletes().len(), 1);
    assert_eq!(queue.inner.deletes()[0].len(), 2);
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that `close` sets every unit still held visible at once, bounded by
/// the close, and that no extension follows.
#[tokio::test(start_paused = true)]
async fn close_gives_up_every_unit_still_held() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.acknowledge(got[0].receipt).unwrap();
    let within = Duration::from_secs(10);
    let mut closed = feed.close(within).unwrap();
    settle_tasks().await;
    assert_eq!(queue.deletes().len(), 1);
    assert_eq!(queue.deletes()[0][0].handle, "h0");
    assert_eq!(handed_back(&queue.visibility()), ["h1"]);
    assert_eq!(queue.visibility_within(), [Some(within)]);
    assert!(closed.try_outcome().unwrap().is_ok());
    step(Duration::from_secs(40)).await;
    assert_eq!(queue.visibility().len(), 1, "extended after the close");
}

/// Pins that a close with nothing to send settles at once, with no call,
/// though a long poll is waiting.
#[tokio::test(start_paused = true)]
async fn an_idle_close_settles_at_once() {
    let (feed, queue) = start(MINUTE);
    assert!(feed.receive(1).unwrap().is_empty());
    until("a receive is sent", || queue.receives().len() == 1).await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    assert!(closed.try_outcome().unwrap().is_ok());
    assert!(queue.visibility().is_empty());
    assert!(queue.deletes().is_empty());
}

/// Pins that a close given no time sends nothing and settles rejected.
#[tokio::test(start_paused = true)]
async fn a_close_with_no_time_left_sends_nothing() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    feed.acknowledge(d.receipt).unwrap();
    let mut closed = feed.close(Duration::ZERO).unwrap();
    settle_tasks().await;
    assert!(queue.deletes().is_empty());
    assert!(closed.try_outcome().unwrap().is_err());
}

/// Pins that a delete failing at close is retried only until the close's
/// bound, and that the close has settled by then.
#[tokio::test(start_paused = true)]
async fn a_failing_delete_at_close_is_retried_only_until_within() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(d.receipt).unwrap();
    let within = Duration::from_secs(2);
    let bound = SystemClock.now() + within;
    let mut closed = feed.close(within).unwrap();
    step(within).await;
    assert!(closed.try_outcome().unwrap().is_err());
    step(Duration::from_secs(3)).await;
    let sent = queue.deletes_at.lock().unwrap().clone();
    assert!(sent.len() > 1, "the delete was not retried");
    assert!(
        sent.iter().all(|t| *t < bound),
        "a delete was sent at or past {bound:?}: {sent:?}"
    );
}

/// Pins that `close` called off the runtime, as the pipeline calls it,
/// bounds its calls by the runtime's clock.
#[test]
fn close_called_off_the_runtime_bounds_by_tokio_time() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let start_on = |queue: &Arc<ScriptedQueue>| {
        SqsFeed::start(
            Arc::clone(queue) as Arc<dyn Queue>,
            Arc::clone(queue) as Arc<dyn startup::QueueAttributes>,
            DEAD_URL.to_owned(),
            &config(MINUTE),
            rt.handle(),
        )
    };
    let queue = Arc::new(ScriptedQueue::default());
    let feed = start_on(&queue);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = rt.block_on(receive_n(&feed, &park, 1)).remove(0);
    feed.acknowledge(d.receipt).unwrap();
    let within = Duration::from_secs(5);
    let closed = feed.close(within).unwrap();
    rt.block_on(closed).unwrap();
    assert_eq!(queue.deletes().len(), 1);
    assert_eq!(queue.deletes_within(), [Some(within)]);

    let idle = start_on(&Arc::new(ScriptedQueue::default()));
    rt.block_on(idle.close(Duration::ZERO).unwrap()).unwrap();
}

/// Pins that `close` without a stop first stops receiving and sets every
/// buffered unit visible at once, and that it waits for the receive in
/// flight for a second after that hand-back, and no longer.
#[tokio::test(start_paused = true)]
async fn close_without_a_stop_stops_receiving_and_gives_up_buffered_units() {
    let (feed, queue) = start(MINUTE);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    assert!(feed.receive(3).unwrap().is_empty());
    until("both units are buffered", || feed.buffered() == 2).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0", "h1"]);
    step(RECEIVE_GRACE - Duration::from_millis(100)).await;
    assert!(closed.try_outcome().is_none(), "settled within the grace");
    step(Duration::from_millis(100)).await;
    assert!(closed.try_outcome().unwrap().is_ok());
    step(Duration::from_secs(40)).await;
    assert_eq!(queue.receives().len(), 2, "received after the close");
}

/// Pins that a close waits for a receive in flight that takes a unit just
/// handed back, and hands that unit back again before it settles.
#[tokio::test(start_paused = true)]
async fn a_unit_received_again_at_close_is_handed_back_again() {
    // Each poll waits 1 s.
    let (feed, queue) = start(Duration::from_secs(3));
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.answer_at_end_of_poll();
    queue.ready(Message::new("u"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the first poll is sent", || queue.receives().len() == 1).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    until("the unit is buffered", || park.park(Duration::ZERO)).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    let d = feed.receive(2).unwrap().remove(0);
    feed.stop_receiving();
    step(Duration::from_millis(500)).await;
    feed.hand_back(d.receipt).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    // The poll in flight takes the unit as SQS makes it visible again.
    queue.ready(Message::new("u").redelivered(2).same_message_as("m0"));
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert!(
        closed.try_outcome().is_none(),
        "settled with a receive in flight"
    );
    step(Duration::from_millis(500)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h0", "h1"]);
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that once the feed has stopped on a Fatal, a stop sends nothing, a
/// hand-back answers the Fatal, and a close settles with it at once.
#[tokio::test(start_paused = true)]
async fn the_stop_methods_on_a_fatal_feed_answer_at_once() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    queue.inner.ready(Message::new("buffered"));
    let got = receive_n(&feed, &park, 2).await;
    assert!(feed.receive(1).unwrap().is_empty());
    until("the third unit is buffered", || feed.buffered() == 1).await;
    queue.delete_fatal.store(true, Ordering::SeqCst);
    feed.acknowledge(got[0].receipt).unwrap();
    until("the feed stops", || feed.renew(got[1].receipt).is_err()).await;
    feed.stop_receiving();
    assert_eq!(feed.buffered(), 1, "the stop gave back a buffered unit");
    assert_eq!(
        feed.hand_back(got[1].receipt).unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    assert_eq!(
        closed.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
    settle_tasks().await;
    assert!(queue.inner.visibility().is_empty());
}

/// Pins that a Fatal while a close waits rejects the close with it before
/// the bound.
#[tokio::test(start_paused = true)]
async fn a_fatal_during_close_rejects_it() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.fail_next_delete_call(CallError::retryable("InternalError"));
    queue.fail_next_delete_call(CallError::fatal("AccessDenied"));
    feed.acknowledge(d.receipt).unwrap();
    let within = Duration::from_secs(10);
    let bound = SystemClock.now() + within;
    let mut closed = feed.close(within).unwrap();
    settle_tasks().await;
    assert!(closed.try_outcome().is_none());
    tokio::time::advance(FIRST_STEP).await;
    settle_tasks().await;
    assert!(SystemClock.now() < bound);
    assert_eq!(
        closed.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
}

/// Pins that an abandoned feed sends nothing for a stop, a hand-back or a
/// close: a hand-back answers `Ok` and a close `None`.
#[tokio::test(start_paused = true)]
async fn the_stop_methods_on_an_abandoned_feed_send_nothing() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.abandon();
    feed.stop_receiving();
    feed.hand_back(got[0].receipt).unwrap();
    assert!(feed.close(Duration::from_secs(10)).is_none());
    step(Duration::from_secs(40)).await;
    assert!(queue.visibility().is_empty());
    assert!(queue.deletes().is_empty());
}

/// Pins `abandon`'s rustdoc that the feed's tasks end, the ones parked with
/// no work queued among them.
#[tokio::test(start_paused = true)]
async fn abandon_ends_every_task() {
    let (feed, _queue) = start(MINUTE);
    settle_tasks().await;
    assert!(feed.tasks.iter().all(|t| !t.is_finished()), "the tasks run");
    feed.abandon();
    until("every task ended", || {
        feed.tasks.iter().all(TaskHandle::is_finished)
    })
    .await;
}

/// Pins that a close whose delete SQS refuses settles rejected, naming how
/// many entries it gave up.
#[tokio::test(start_paused = true)]
async fn a_close_that_drops_a_delete_settles_err() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.fail_next_delete(vec![failure(0, "ReceiptHandleIsInvalid")]);
    feed.acknowledge(d.receipt).unwrap();
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    let e = closed
        .try_outcome()
        .unwrap()
        .unwrap_err()
        .reason()
        .to_owned();
    assert_eq!(
        e,
        "the close gave up 1 of its deletes, fails and hand-backs unconfirmed; those units \
         may return after their visibility period"
    );
}

/// Pins that `close` sends the fails still queued, bounded by the close.
#[tokio::test(start_paused = true)]
async fn close_sends_queued_fails_within_its_bound() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    feed.fail(d.receipt, "unreadable").unwrap();
    let within = Duration::from_secs(10);
    let mut closed = feed.close(within).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    assert_eq!(queue.visibility_within(), [Some(within)]);
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that `close` waits for a hand-back call already in flight.
#[tokio::test(start_paused = true)]
async fn close_waits_for_a_hand_back_in_flight() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.hold_visibility();
    feed.hand_back(d.receipt).unwrap();
    until("the hand-back is held", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert!(
        closed.try_outcome().is_none(),
        "settled with a hand-back in flight"
    );
    queue.release_visibility();
    settle_tasks().await;
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that a close whose entries are still unsent at its bound settles
/// rejected, naming them unsent: the hand-backs it queues wait behind an
/// extension SQS does not answer.
#[tokio::test(start_paused = true)]
async fn a_close_reaching_its_bound_with_entries_unsent_settles_err() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    receive_n(&feed, &park, 1).await;
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("the extension is held", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    let within = Duration::from_secs(2);
    let mut closed = feed.close(within).unwrap();
    step(within - Duration::from_millis(100)).await;
    assert!(closed.try_outcome().is_none(), "settled before the bound");
    // tokio rounds a timer up to the next millisecond.
    step(Duration::from_millis(200)).await;
    let e = closed
        .try_outcome()
        .unwrap()
        .unwrap_err()
        .reason()
        .to_owned();
    assert_eq!(
        e,
        "the close reached its bound with 1 deletes, fails or hand-backs unsent or unanswered; \
         those units may return after their visibility period"
    );
}

/// Pins that a close given a clock of its own counts its bound there: the
/// feed's clock passing the bound settles nothing, and the close settles
/// rejected once its own clock reaches it.
#[tokio::test(start_paused = true)]
async fn a_close_reaches_its_bound_on_the_close_clock() {
    let clock = IoTestClock::frozen();
    let (feed, queue) = start_gated(MINUTE);
    let feed = feed.with_close_clock(Arc::clone(&clock) as SharedClock);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    receive_n(&feed, &park, 1).await;
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("the extension is held", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    let within = Duration::from_secs(2);
    let short = Duration::from_millis(100);
    let mut closed = feed.close(within).unwrap();
    step(within + short).await;
    assert!(
        closed.try_outcome().is_none(),
        "settled on the feed's clock"
    );
    clock.advance(within - short);
    step(within + short).await;
    assert!(closed.try_outcome().is_none(), "settled before the bound");
    clock.advance(short);
    // The close reads its clock again within the time it last had left.
    step(short * 2).await;
    let e = closed
        .try_outcome()
        .unwrap()
        .unwrap_err()
        .reason()
        .to_owned();
    assert!(
        e.starts_with("the close reached its bound with 1 deletes, fails or hand-backs unsent"),
        "{e}"
    );
}

/// Pins that a hand-back queued as the feed stops on a Fatal is not sent.
#[tokio::test(start_paused = true)]
async fn a_hand_back_queued_as_the_feed_stops_is_not_sent() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    queue.delete_fatal.store(true, Ordering::SeqCst);
    // The settle task runs first and stops the feed.
    feed.acknowledge(got[0].receipt).unwrap();
    feed.hand_back(got[1].receipt).unwrap();
    settle_tasks().await;
    assert!(feed.receive(1).is_err(), "the feed stopped");
    assert!(queue.inner.visibility().is_empty());
}

/// Pins that a batch sent once more after a stop, in a tick that began
/// before it, is bounded by the stop bound, while the tick's own calls keep
/// the running bound.
#[tokio::test(start_paused = true)]
async fn an_extension_sent_after_a_stop_in_a_tick_begun_before_it_is_bounded() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..21 {
        queue.inner.ready(Message::new(&format!("u{i}")));
    }
    receive_n(&feed, &park, 21).await;
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("every chunk is held", || {
        queue.inner.visibility().len() == 3
    })
    .await;
    feed.stop_receiving();
    // The tick's calls are given up at 40 s, with 20 s left, and sent once
    // more under the stop.
    step(Duration::from_secs(20)).await;
    until("every chunk is sent once more", || {
        queue.inner.visibility().len() == 6
    })
    .await;
    let within = queue.inner.visibility_within();
    assert_eq!(
        within[..3],
        [Some(Duration::from_secs(20)); 3],
        "the extensions sent before the stop do not take the running bound"
    );
    assert_eq!(
        within[3..],
        [Some(STOP_EXTENSION_BOUND); 3],
        "the extensions sent after the stop do not take the stop bound"
    );
}

/// Pins that a close whose only entries are hand-backs past their deadline
/// settles as soon as the renewal task drops them, before its bound: for a
/// buffered unit that lapsed while the reader stalled, closed without a
/// stop, and for a handed-out unit that lapsed before the stop.
#[tokio::test(start_paused = true)]
async fn a_close_with_only_lapsed_hand_backs_settles_at_once() {
    let within = Duration::from_secs(10);
    let (feed, queue) = start(MINUTE);
    queue.ready(Message::new("a"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    step(Duration::from_secs(90)).await;
    let mut closed = feed.close(within).unwrap();
    settle_tasks().await;
    assert!(handed_back(&queue.visibility()).is_empty());
    assert!(
        closed.try_outcome().is_some(),
        "close without a stop: nothing left to send, and the close waits for its bound"
    );

    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("b"));
    let _held = receive_n(&feed, &park, 1).await;
    step(Duration::from_secs(90)).await;
    feed.stop_receiving();
    settle_tasks().await;
    let mut closed = feed.close(within).unwrap();
    settle_tasks().await;
    assert!(handed_back(&queue.visibility()).is_empty());
    assert!(
        closed.try_outcome().is_some(),
        "close after a stop: nothing left to send, and the close waits for its bound"
    );
}

/// Pins that a close whose bound ends while it waits for a receive in
/// flight that takes a unit just handed back settles rejected: that unit
/// stays hidden for a visibility period.
#[tokio::test(start_paused = true)]
async fn a_close_cut_short_with_a_receive_in_flight_is_rejected() {
    // Each poll waits 1 s.
    let (feed, queue) = start(Duration::from_secs(3));
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.answer_at_end_of_poll();
    queue.ready(Message::new("u"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the first poll is sent", || queue.receives().len() == 1).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    until("the unit is buffered", || park.park(Duration::ZERO)).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    let d = feed.receive(2).unwrap().remove(0);
    feed.stop_receiving();
    step(Duration::from_millis(500)).await;
    feed.hand_back(d.receipt).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    // The poll in flight takes the unit as SQS makes it visible again, and
    // answers after the close's bound.
    queue.ready(Message::new("u").redelivered(2).same_message_as("m0"));
    let mut closed = feed.close(Duration::from_millis(200)).unwrap();
    settle_tasks().await;
    step(Duration::from_millis(300)).await;
    let outcome = closed.try_outcome().expect("settled at the bound");
    assert!(feed.lock().receiving, "the receive is still in flight");
    assert!(outcome.is_err(), "settled Ok with a receive in flight");
}

/// Pins that a close reaching its bound with entries unsent also counts the
/// entries it gave up before the bound: both sets of units return through
/// redelivery.
#[tokio::test(start_paused = true)]
async fn a_close_at_its_bound_names_both_unsent_and_given_up_entries() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("kept"));
    queue.inner.ready(Message::new("done"));
    let got = receive_n(&feed, &park, 2).await;
    queue.hold_visibility();
    step(Duration::from_secs(20)).await;
    until("the extension is held", || {
        queue.inner.visibility().len() == 1
    })
    .await;
    // SQS refuses the delete of the finished unit: it is read again.
    queue
        .inner
        .fail_next_delete(vec![failure(0, "ReceiptHandleIsInvalid")]);
    feed.acknowledge(got[1].receipt).unwrap();
    let within = Duration::from_secs(2);
    let mut closed = feed.close(within).unwrap();
    step(within + Duration::from_millis(200)).await;
    assert_eq!(queue.inner.deletes().len(), 1, "the delete was sent");
    let e = closed.try_outcome().unwrap().unwrap_err();
    assert!(
        e.to_string()
            .contains("1 deletes, fails or hand-backs unsent"),
        "{e}"
    );
    assert!(e.to_string().contains("gave up 1"), "{e}");
}

/// Pins `SqsFeed::abandon`'s rustdoc on `hand_back`: `Ok` until a unit's
/// deadline, then `Gone`, and nothing sent either way.
#[tokio::test(start_paused = true)]
async fn hand_back_after_abandon_answers_ok_until_the_deadline() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.abandon();
    feed.hand_back(got[0].receipt).unwrap();
    tokio::time::advance(MINUTE + Duration::from_secs(1)).await;
    assert_eq!(
        feed.hand_back(got[1].receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
    assert!(queue.visibility().is_empty());
}

/// Pins that `close` sets no held unit visible whose extension SQS refused
/// as gone, and still hands back the live one.
#[tokio::test(start_paused = true)]
async fn close_hands_back_no_gone_unit() {
    let (feed, queue) = start(MINUTE);
    one_taken_one_buffered(&feed, &queue).await;
    // The handed-out unit is entry 0, the buffered one entry 1.
    queue.fail_next_visibility(vec![failure(0, "ReceiptHandleIsInvalid")]);
    step(Duration::from_secs(20)).await;
    until("the tick extends the units", || {
        queue.visibility().len() == 1
    })
    .await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h1"]);
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that a stop sets no buffered unit visible whose extension SQS
/// refused as gone.
#[tokio::test(start_paused = true)]
async fn a_stop_hands_back_no_gone_buffered_unit() {
    let (feed, queue) = start(MINUTE);
    one_taken_one_buffered(&feed, &queue).await;
    // The handed-out unit is entry 0, the buffered one entry 1.
    queue.fail_next_visibility(vec![failure(1, "ReceiptHandleIsInvalid")]);
    step(Duration::from_secs(20)).await;
    until("the tick extends the units", || {
        queue.visibility().len() == 1
    })
    .await;
    feed.stop_receiving();
    settle_tasks().await;
    assert!(handed_back(&queue.visibility()).is_empty());
}

/// Pins that a reader asking for units after the stop sends no receive.
#[tokio::test(start_paused = true)]
async fn a_receive_asked_after_the_stop_sends_no_receive() {
    let (feed, queue) = start(MINUTE);
    feed.stop_receiving();
    assert!(feed.receive(3).unwrap().is_empty());
    step(Duration::from_secs(40)).await;
    assert!(queue.receives().is_empty());
}

/// Pins that a reply landing after the stop is set visible as it lands, with
/// no renewal tick in between.
#[tokio::test(start_paused = true)]
async fn a_reply_after_the_stop_is_handed_back_before_the_next_tick() {
    let (feed, queue) = start(MINUTE);
    queue.answer_at_end_of_poll();
    // The 20 s poll runs from 5 s to 25 s, between the ticks at 20 s and
    // 40 s.
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(feed.receive(1).unwrap().is_empty());
    until("the poll is sent", || queue.receives().len() == 1).await;
    queue.ready(Message::new("late"));
    feed.stop_receiving();
    step(Duration::from_secs(21)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
}

/// Pins that a reply landing after the stop does not wake the reader: its
/// units are handed back, so nothing is buffered to take.
#[tokio::test(start_paused = true)]
async fn a_reply_after_the_stop_does_not_wake_the_reader() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.answer_at_end_of_poll();
    assert!(feed.receive(1).unwrap().is_empty());
    until("the poll is sent", || queue.receives().len() == 1).await;
    queue.ready(Message::new("late"));
    feed.stop_receiving();
    step(Duration::from_secs(21)).await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    assert!(!park.park(Duration::ZERO), "woken with nothing to take");
}

/// Pins that a close whose hand-back SQS refuses settles rejected, naming
/// how many entries it gave up.
#[tokio::test(start_paused = true)]
async fn a_close_whose_hand_back_is_refused_settles_err() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    receive_n(&feed, &park, 1).await;
    queue.fail_next_visibility(vec![failure(
        0,
        "AWS.SimpleQueueService.MessageNotInflight",
    )]);
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    let e = closed.try_outcome().unwrap().unwrap_err();
    assert!(e.to_string().contains(" 1 "), "{e}");
}

/// Pins that a close given no time sends no queued fail and settles
/// rejected, naming the fail it gave up.
#[tokio::test(start_paused = true)]
async fn a_close_with_no_time_left_gives_up_its_fail() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    feed.fail(d.receipt, "unreadable").unwrap();
    let mut closed = feed.close(Duration::ZERO).unwrap();
    settle_tasks().await;
    assert!(queue.visibility().is_empty());
    let e = closed.try_outcome().unwrap().unwrap_err();
    assert!(e.to_string().contains(" 1 "), "{e}");
}

/// Pins the close's wait for a receive in flight at one second after the
/// last hand-back.
#[tokio::test(start_paused = true)]
async fn a_close_waits_one_second_for_a_receive_in_flight() {
    let (feed, queue) = start(MINUTE);
    queue.ready(Message::new("a"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    step(Duration::from_millis(900)).await;
    assert!(closed.try_outcome().is_none(), "settled within the second");
    step(Duration::from_millis(100)).await;
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins that a close given a clock of its own counts its wait for a receive
/// in flight there.
#[tokio::test(start_paused = true)]
async fn a_close_waits_for_a_receive_on_the_close_clock() {
    let clock = IoTestClock::frozen();
    let (feed, queue) = start(MINUTE);
    let feed = feed.with_close_clock(Arc::clone(&clock) as SharedClock);
    queue.ready(Message::new("a"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    // Moves the feed's clock ahead, so a hand-back timed on it shows.
    step(RECEIVE_GRACE).await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    step(Duration::from_secs(2)).await;
    assert!(
        closed.try_outcome().is_none(),
        "settled on the feed's clock"
    );
    clock.advance(RECEIVE_GRACE);
    step(RECEIVE_GRACE).await;
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins the bound on an extension sent during a stop at one second.
#[tokio::test(start_paused = true)]
async fn an_extension_during_a_stop_is_bounded_at_one_second() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    receive_n(&feed, &park, 1).await;
    feed.stop_receiving();
    step(Duration::from_secs(20)).await;
    assert_eq!(queue.visibility_within(), [Some(Duration::from_secs(1))]);
}

/// Pins that a close waits for a hand-back given up at the end of its pass
/// and sent again, and counts it once when it is never answered.
#[tokio::test(start_paused = true)]
async fn a_close_waits_for_a_hand_back_given_up_at_the_period() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.delay_next_visibility_call(MINUTE);
    feed.hand_back(d.receipt).unwrap();
    step(Duration::from_secs(10)).await;
    let mut closed = feed.close(Duration::from_secs(30)).unwrap();
    step(Duration::from_millis(9_900)).await;
    assert!(closed.try_outcome().is_none(), "settled before the resend");
    step(Duration::from_millis(200)).await;
    assert!(closed.try_outcome().unwrap().is_ok());

    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.slow_hand_backs(Some(MINUTE));
    feed.hand_back(d.receipt).unwrap();
    step(Duration::from_secs(10)).await;
    let mut closed = feed.close(Duration::from_secs(30)).unwrap();
    step(Duration::from_secs(31)).await;
    let e = closed
        .try_outcome()
        .unwrap()
        .unwrap_err()
        .reason()
        .to_owned();
    assert!(
        e.starts_with("the close reached its bound with 1 deletes, fails or hand-backs unsent")
            || e.starts_with("the close gave up 1 of"),
        "{e}"
    );
}

/// Pins the bound a close sets when only its own task reads it to the feed's
/// clock: with tokio time a minute ahead, a close shorter than the receive
/// grace settles rejected at its bound on the clock.
#[tokio::test(start_paused = true)]
async fn a_close_bound_set_by_the_close_task_reads_the_injected_clock() {
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, _park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    let d = feed.receive(2).unwrap().remove(0);
    feed.hand_back(d.receipt).unwrap();
    until("the hand-back is sent", || {
        handed_back(&queue.visibility()) == ["h0"] && feed.lock().last_hand_back.is_some()
    })
    .await;
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert!(feed.lock().receiving, "a receive is in flight");
    let mut closed = feed.close(Duration::from_millis(500)).unwrap();
    settle_tasks().await;
    assert!(closed.try_outcome().is_none());
    clock.advance(Duration::from_millis(500));
    until("the close settles at its bound", || {
        closed.try_outcome().is_some()
    })
    .await;
    assert!(closed.try_outcome().unwrap().is_err());
}

/// Pins the bound a close sets when a hand-back pass reads it first to the
/// feed's clock: with tokio time a minute ahead and a delete still unsent, a
/// close begun as a held hand-back call answers settles rejected at its bound
/// on the clock.
#[tokio::test(start_paused = true)]
async fn a_close_bound_set_by_a_hand_back_pass_reads_the_injected_clock() {
    let s = Duration::from_secs;
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(got[0].receipt).unwrap();
    until("the delete is sent", || {
        queue.deletes_at.lock().unwrap().len() == 1
    })
    .await;
    queue.hold_visibility();
    feed.hand_back(got[1].receipt).unwrap();
    until("the hand-back call is held", || {
        queue.visibility_at.lock().unwrap().len() == 1
    })
    .await;
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    // The hand-back pass wakes before the close's own task is spawned.
    queue.release_visibility();
    let mut closed = feed.close(s(5)).unwrap();
    settle_tasks().await;
    assert!(closed.try_outcome().is_none());
    clock.advance(s(5));
    until("the close settles at its bound", || {
        closed.try_outcome().is_some()
    })
    .await;
    assert!(closed.try_outcome().unwrap().is_err());
}

/// Pins a close's bound and its wait for a receive in flight to the feed's
/// clock. The bound counts from the first task that reads it, after a close
/// called on a pipeline thread, and tokio time ends neither wait.
#[tokio::test(start_paused = true)]
async fn the_close_bound_runs_on_the_injected_clock() {
    let s = Duration::from_secs;
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let base = clock.now();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(d.receipt).unwrap();
    until("the delete is sent", || {
        queue.deletes_at.lock().unwrap().len() == 1
    })
    .await;
    let within = s(5);
    let mut closed = off_runtime(|| feed.close(within).unwrap());
    // The clock moves before any task reads the bound.
    clock.advance(s(1));
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert!(closed.try_outcome().is_none(), "tokio time ended the close");
    let bound = base + s(1) + within;
    until("the close waits for its bound", || {
        clock.has_slept_until(bound)
    })
    .await;
    clock.advance(within - s(1));
    settle_tasks().await;
    assert!(
        closed.try_outcome().is_none(),
        "settled before the first task's bound"
    );
    clock.advance(s(1));
    until("the close settles at its bound", || {
        closed.try_outcome().is_some()
    })
    .await;
    assert!(closed.try_outcome().unwrap().is_err());

    // A receive in flight after the last hand-back holds the close for
    // `RECEIVE_GRACE` on the clock. The long poll waits 20 s of tokio time.
    let (feed, queue, clock) = start_clocked(MINUTE);
    let base = clock.now();
    queue.ready(Message::new("a"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    until("the next poll is sent", || queue.receives().len() == 2).await;
    let mut closed = feed.close(s(10)).unwrap();
    settle_tasks().await;
    assert_eq!(handed_back(&queue.visibility()), ["h0"]);
    tokio::time::advance(s(10)).await;
    settle_tasks().await;
    assert!(closed.try_outcome().is_none(), "tokio time ended the grace");
    until("the close waits out the grace", || {
        clock.has_slept_until(base + RECEIVE_GRACE)
    })
    .await;
    clock.advance(RECEIVE_GRACE - Duration::from_millis(1));
    settle_tasks().await;
    assert!(closed.try_outcome().is_none(), "settled within the grace");
    clock.advance(Duration::from_millis(1));
    until("the close settles at the grace's end", || {
        closed.try_outcome().is_some()
    })
    .await;
    assert!(closed.try_outcome().unwrap().is_ok());
}

/// Pins a close's bound on queued deletes to the feed's clock: the first
/// delete call is given the bound less the clock's time, and a chunk still
/// queued when the clock passes the bound is counted given up and never
/// sent.
#[tokio::test(start_paused = true)]
async fn close_drops_a_delete_past_its_bound_by_the_injected_clock() {
    let s = Duration::from_secs;
    let (feed, queue, clock) = start_gated_clocked(MINUTE);
    let base = clock.now();
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..11 {
        queue.inner.ready(Message::new(&format!("u{i}")));
    }
    let got = receive_n(&feed, &park, 11).await;
    tokio::time::advance(2 * MINUTE).await;
    queue.hold_deletes();
    for d in &got {
        feed.acknowledge(d.receipt).unwrap();
    }
    let within = s(5);
    let mut closed = feed.close(within).unwrap();
    // The clock moves before any task reads the bound.
    clock.advance(s(1));
    let bound = base + s(1) + within;
    until("the first chunk is held", || {
        queue.inner.deletes().len() == 1
    })
    .await;
    assert_eq!(queue.inner.deletes_within(), [Some(bound - clock.now())]);
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert_eq!(queue.inner.deletes().len(), 1, "tokio time moved the close");
    assert!(closed.try_outcome().is_none());
    until("the close waits for its bound", || {
        clock.has_slept_until(bound)
    })
    .await;
    // The first chunk is answered once the clock is past the bound.
    clock.advance(within);
    queue.release_deletes();
    until("the close settles", || closed.try_outcome().is_some()).await;
    settle_tasks().await;
    assert!(closed.try_outcome().unwrap().is_err());
    assert_eq!(queue.inner.deletes().len(), 1, "the second chunk was sent");
    assert_eq!(queue.inner.deletes()[0].len(), 10);
    assert_eq!(feed.lock().close.as_ref().unwrap().dropped, 1);
}
