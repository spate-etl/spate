use super::*;
use crate::queue::EntryFailure;

/// Pins that each publish is confirmed or rejected by its own entry: a
/// failed entry rejects only its unit, as Refused when the sender is at fault
/// and Retryable otherwise.
#[tokio::test(start_paused = true)]
async fn a_failed_publish_entry_settles_only_its_own_confirmation() {
    for (index, sender_fault) in [(1, true), (2, false), (2, true), (1, false)] {
        let (feed, queue) = start(MINUTE);
        queue.fail_next_send(vec![Failure {
            index,
            code: "InvalidMessageContents".to_owned(),
            message: "scripted".to_owned(),
            sender_fault,
        }]);
        let mut confirmations: Vec<Confirmation> = (0..3)
            .map(|i| feed.publish(Unit::new(format!("u{i}"), format!("body {i}"))))
            .collect();
        until("every publish settles", || {
            confirmations.iter_mut().all(|c| c.try_outcome().is_some())
        })
        .await;
        for (i, c) in confirmations.iter_mut().enumerate() {
            let outcome = c.try_outcome().unwrap();
            if i == index {
                let expected = if sender_fault {
                    FeedErrorKind::Refused
                } else {
                    FeedErrorKind::Retryable
                };
                assert_eq!(outcome.unwrap_err().kind(), expected, "entry {i}");
            } else {
                assert!(
                    outcome.is_ok(),
                    "entry {i} of a batch that failed entry {index}"
                );
            }
        }
        assert_eq!(queue.sends().len(), 1, "one call, not retried");
        assert_eq!(queue.sends()[0].len(), 3);
    }
}

/// Pins that a delete SQS fails for one entry is dropped, never sent again,
/// and that an acknowledged receipt is `Gone`.
#[tokio::test(start_paused = true)]
async fn a_failed_delete_entry_is_dropped() {
    for index in [1, 2] {
        let (feed, queue) = start(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        for i in 0..3 {
            queue.ready(Message::new(&format!("u{i}")));
        }
        let deliveries = receive_n(&feed, &park, 3).await;
        queue.fail_next_delete(vec![failure(index, "ReceiptHandleIsInvalid")]);
        for d in &deliveries {
            feed.acknowledge(d.receipt).unwrap();
        }
        for d in &deliveries {
            assert_eq!(
                feed.renew(d.receipt).unwrap_err().kind(),
                FeedErrorKind::Gone
            );
        }
        until("the deletes are sent", || !queue.deletes().is_empty()).await;
        let failed = queue.deletes()[0][index].handle.clone();
        assert_eq!(queue.deletes()[0].len(), 3);
        tokio::time::advance(2 * MINUTE).await;
        settle_tasks().await;
        assert_eq!(
            queue.deletes().len(),
            1,
            "the failed entry {index} was sent again"
        );
        assert!(
            queue
                .deletes()
                .iter()
                .flatten()
                .filter(|e| e.handle == failed)
                .count()
                == 1,
            "the failed handle was sent once"
        );
    }
}

/// Pins that publishes are cut at ten entries or 1 MiB, whichever comes
/// first, and that a unit SQS cannot store is refused unsent.
#[tokio::test(start_paused = true)]
async fn publishes_are_cut_at_ten_entries_or_one_mib() {
    let (feed, queue) = start(MINUTE);
    let small: Vec<Confirmation> = (0..25)
        .map(|i| feed.publish(Unit::new(format!("s{i}"), "x")))
        .collect();
    drop(small);
    until("the small units are sent", || queue.sends().len() == 3).await;
    let sizes: Vec<usize> = queue.sends().iter().map(Vec::len).collect();
    assert_eq!(sizes, [10, 10, 5]);

    let (feed, queue) = start(MINUTE);
    let big = "b".repeat(400 * 1024);
    let mut big: Vec<Confirmation> = (0..3)
        .map(|i| feed.publish(Unit::new(format!("b{i}"), big.clone())))
        .collect();
    until("the large units are sent", || {
        big.iter_mut().all(|c| c.try_outcome().is_some())
    })
    .await;
    let sizes: Vec<usize> = queue.sends().iter().map(Vec::len).collect();
    assert_eq!(sizes, [2, 1], "three 400 KiB units fit two to 1 MiB");

    let (feed, queue) = start(MINUTE);
    let mut over = feed.publish(Unit::new("over", "o".repeat(MAX_MESSAGE_BYTES)));
    let mut binary = feed.publish(Unit::new("binary", vec![0xff, 0xfe]));
    assert_eq!(
        over.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Refused
    );
    assert_eq!(
        binary.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Refused
    );
    settle_tasks().await;
    assert!(queue.sends().is_empty(), "a refused unit is never sent");
}

/// Pins that a failed unit is made visible again with a zero visibility.
#[tokio::test(start_paused = true)]
async fn a_failed_unit_is_set_visible_with_a_zero_visibility() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let delivery = receive_n(&feed, &park, 1).await.remove(0);
    feed.fail(delivery.receipt, "poison").unwrap();
    until("the fail is sent", || queue.visibility().len() == 1).await;
    let sent: Vec<i32> = queue.visibility()[0].iter().map(|e| e.seconds).collect();
    assert_eq!(sent, [0]);
    assert_eq!(
        feed.renew(delivery.receipt).unwrap_err().kind(),
        FeedErrorKind::Gone
    );
}

/// Pins that a publish SQS keeps failing holds back no delete or fail: both
/// are sent before the receipts' deadline while every send fails.
#[tokio::test(start_paused = true)]
async fn a_publish_outage_does_not_hold_back_deletes_and_fails() {
    let (feed, queue) = start_gated(MINUTE);
    queue.send_down.store(true, Ordering::SeqCst);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    let deadline = feed.deadline_of(got[0].receipt).unwrap();
    let _publish = feed.publish(Unit::new("p", b"body".to_vec()));
    settle_tasks().await;
    feed.acknowledge(got[0].receipt).unwrap();
    feed.fail(got[1].receipt, "unreadable").unwrap();
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
    }
    assert!(SystemClock.now() > deadline);
    let deletes = queue.deletes_at.lock().unwrap().clone();
    let fails = queue.visibility_at.lock().unwrap().clone();
    assert_eq!(deletes.len(), 1, "the delete was sent once");
    assert_eq!(fails.len(), 1, "the fail was sent once");
    assert!(
        deletes.iter().chain(&fails).all(|t| *t < deadline),
        "a delete or fail was sent after the receipts' deadline"
    );
}

/// Pins that a fail whose unit's deadline passed while earlier deletes were
/// retried is dropped unsent.
#[tokio::test(start_paused = true)]
async fn a_fail_past_its_deadline_is_dropped_unsent() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("failed"));
    let failed = receive_n(&feed, &park, 1).await.remove(0);
    // The tick due at 20 s extends the failed unit, handed out unrenewed, to
    // 90 s. The acknowledged unit, received at 40 s, holds until 100 s, so
    // its delete is retried past the failed unit's deadline.
    tokio::time::advance(Duration::from_secs(30)).await;
    until("the tick extends the failed unit", || {
        queue.visibility_at.lock().unwrap().len() == 1
    })
    .await;
    tokio::time::advance(Duration::from_secs(10)).await;
    queue.inner.ready(Message::new("acknowledged"));
    let acknowledged = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(failed.receipt).unwrap();

    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(acknowledged.receipt).unwrap();
    feed.fail(failed.receipt, "unreadable").unwrap();
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
    }
    let deletes = queue.deletes_at.lock().unwrap().clone();
    assert!(
        deletes.iter().any(|t| *t > deadline),
        "the delete was retried past the failed unit's deadline"
    );
    let fails = queue.inner.visibility();
    assert_eq!(
        fails.len(),
        1,
        "a fail was sent past {deadline:?}: {fails:?}"
    );
}

/// Pins how a Fatal settles the publishes the feed holds: the batch the
/// publish task is sending reads Retryable, since SQS may have stored it, and
/// the publishes still queued behind it read Fatal.
#[tokio::test(start_paused = true)]
async fn a_fatal_delete_rejects_every_held_publish() {
    let (feed, queue) = start_gated(MINUTE);
    queue.send_down.store(true, Ordering::SeqCst);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    let got = receive_n(&feed, &park, 1).await;
    let mut publishes: Vec<Confirmation> = (0..11)
        .map(|i| feed.publish(Unit::new(format!("p{i}"), "body")))
        .collect();
    settle_tasks().await;
    assert_eq!(
        feed.lock().sending.len(),
        10,
        "the first batch is being sent"
    );
    assert_eq!(feed.lock().publishes.len(), 1, "one publish is queued");

    queue.delete_fatal.store(true, Ordering::SeqCst);
    feed.acknowledge(got[0].receipt).unwrap();
    until("every publish settles", || {
        publishes.iter_mut().all(|c| c.try_outcome().is_some())
    })
    .await;
    for (i, c) in publishes.iter_mut().enumerate() {
        let kind = c.try_outcome().unwrap().unwrap_err().kind();
        let expected = if i < 10 {
            FeedErrorKind::Retryable
        } else {
            FeedErrorKind::Fatal
        };
        assert_eq!(kind, expected, "publish {i} read {kind:?}");
    }
}

/// Pins that a delete call the queue fails whole is retried with backoff until
/// the receipt's deadline, then dropped.
#[tokio::test(start_paused = true)]
async fn a_failed_delete_call_is_retried_until_the_deadline_then_dropped() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let delivery = receive_n(&feed, &park, 1).await.remove(0);
    for _ in 0..100 {
        queue.fail_next_delete_call(CallError::retryable("InternalError"));
    }
    feed.acknowledge(delivery.receipt).unwrap();
    for _ in 0..12 {
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
    }
    let at_deadline = queue.deletes().len();
    assert!(at_deadline > 1, "the delete was not retried");
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert_eq!(
        queue.deletes().len(),
        at_deadline,
        "the delete was retried past its deadline"
    );
}

/// Pins that a publish call the queue fails whole and transiently is sent
/// again and confirmed.
#[tokio::test(start_paused = true)]
async fn a_failed_publish_call_is_sent_again() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send_call(CallError::retryable("InternalError"));
    let mut published = feed.publish(Unit::new("u", "body"));
    for _ in 0..5 {
        tokio::time::advance(Duration::from_secs(1)).await;
        settle_tasks().await;
    }
    assert!(published.try_outcome().unwrap().is_ok());
    assert_eq!(queue.sends().len(), 2);
}

/// Pins that a publish call failed on a batch-shape code refuses its units
/// and stops the feed with a Fatal.
#[tokio::test(start_paused = true)]
async fn a_batch_shape_failure_refuses_its_publishes_and_stops_the_feed() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send_call(CallError::batch_shape("BatchRequestTooLong"));
    let mut published = feed.publish(Unit::new("u", "body"));
    until("the publish settles", || published.try_outcome().is_some()).await;
    let e = published.try_outcome().unwrap().unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Refused);
    assert!(find_source::<CallError>(&e).is_some(), "{e:?}");
    assert_eq!(feed.receive(1).unwrap_err().kind(), FeedErrorKind::Fatal);
}

/// Pins the receipt rules past a deadline: a fail after the visibility lapsed
/// sends nothing and returns `Gone`, while an acknowledge still queues the
/// delete.
#[tokio::test(start_paused = true)]
async fn past_the_deadline_a_fail_is_gone_and_an_acknowledge_still_deletes() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    tokio::time::advance(MINUTE + Duration::from_secs(1)).await;
    assert_eq!(
        feed.fail(got[0].receipt, "late").unwrap_err().kind(),
        FeedErrorKind::Gone
    );
    feed.acknowledge(got[1].receipt).unwrap();
    until("the delete is sent", || queue.deletes().len() == 1).await;
    settle_tasks().await;
    assert!(
        queue.visibility().is_empty(),
        "a fail past the deadline was sent"
    );
}

/// Pins that a publish retrying a failed send stops once another task stops
/// the feed on a Fatal.
#[tokio::test(start_paused = true)]
async fn a_publish_retry_stops_once_the_feed_stops() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    queue.fail_next_send_call(CallError::retryable("throttled"));
    let mut published = feed.publish(Unit::new("p", "body"));
    until("the first send fails", || queue.sends().len() == 1).await;
    queue.fail_next_delete_call(CallError::fatal("AccessDenied"));
    feed.acknowledge(d.receipt).unwrap();
    until("the publish is rejected", || {
        published.try_outcome().is_some()
    })
    .await;
    let e = published.try_outcome().unwrap().unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Retryable);
    assert_eq!(
        chain(&e),
        "feed error (Retryable): the feed stopped while the unit was being sent, so SQS \
         may or may not have stored it: feed error (Fatal): AccessDenied"
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    settle_tasks().await;
    assert_eq!(
        queue.sends().len(),
        1,
        "the publish task sent again after the feed stopped"
    );
}

/// Pins that a fail call is bounded by the time left to the earliest
/// deadline in its batch, and that an extension call carries the running
/// bound.
#[tokio::test(start_paused = true)]
async fn a_fail_call_is_bounded_by_the_earliest_deadline_in_its_batch() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    // The first tick extends both units, as handed out. Only `a` is renewed
    // for the second, so `b` holds until an earlier deadline.
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the tick extends both units", || {
        queue.visibility().len() == 1
    })
    .await;
    feed.renew(got[0].receipt).unwrap();
    tokio::time::advance(Duration::from_secs(20)).await;
    until("the tick extends `a`", || queue.visibility().len() == 2).await;
    settle_tasks().await;
    let a = feed.deadline_of(got[0].receipt).unwrap();
    let b = feed.deadline_of(got[1].receipt).unwrap();
    assert!(b < a, "`b` holds until {b:?}, `a` until {a:?}");
    tokio::time::advance(Duration::from_secs(5)).await;
    let failed_at = SystemClock.now();
    feed.fail(got[0].receipt, "unreadable").unwrap();
    feed.fail(got[1].receipt, "unreadable").unwrap();
    until("the fails are sent", || queue.visibility().len() == 3).await;
    assert_eq!(queue.visibility()[2].len(), 2, "one batch");
    assert_eq!(
        queue.visibility_within(),
        [
            Some(Duration::from_secs(20)),
            Some(Duration::from_secs(20)),
            Some(b - failed_at)
        ]
    );
}

/// Pins that a send failed Fatal after the same batch failed Retryable
/// rejects the batch as Retryable, since SQS may have stored the earlier
/// attempt.
#[tokio::test(start_paused = true)]
async fn a_send_retried_into_a_fatal_reads_retryable() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send_call(CallError::retryable("read timeout"));
    queue.fail_next_send_call(CallError::fatal("AccessDenied"));
    let mut c = feed.publish(Unit::new("p", "body"));
    until("the first send", || queue.sends().len() == 1).await;
    tokio::time::advance(Duration::from_millis(200)).await;
    until("the publish settles", || c.try_outcome().is_some()).await;
    let kind = c.try_outcome().unwrap().unwrap_err().kind();
    assert_eq!(queue.sends().len(), 2);
    assert_eq!(
        kind,
        FeedErrorKind::Retryable,
        "a batch SQS may have stored"
    );
}

/// Pins that a batch whose first send fails Fatal is rejected as Fatal.
#[tokio::test(start_paused = true)]
async fn a_send_fatal_on_its_first_attempt_reads_fatal() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send_call(CallError::fatal("AccessDenied"));
    let mut c = feed.publish(Unit::new("p", "body"));
    until("the publish settles", || c.try_outcome().is_some()).await;
    assert_eq!(queue.sends().len(), 1);
    let e = c.try_outcome().unwrap().unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal);
    assert!(find_source::<CallError>(&e).is_some(), "{e:?}");
}

/// Pins that a retried fail call is bounded by the time left when the retry
/// is sent.
#[tokio::test(start_paused = true)]
async fn a_retried_fail_call_is_bounded_by_the_time_left_at_the_retry() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    queue.fail_next_visibility_call(CallError::retryable("throttled"));
    feed.fail(d.receipt, "unreadable").unwrap();
    until("the first fail call", || queue.visibility().len() == 1).await;
    tokio::time::advance(Duration::from_millis(200)).await;
    until("the retry", || queue.visibility().len() == 2).await;
    let retried_at = SystemClock.now();
    assert_eq!(
        queue.visibility_within(),
        [
            Some(deadline - (retried_at - Duration::from_millis(200))),
            Some(deadline - retried_at)
        ]
    );
}

/// Pins that a send attempt that times out, then one denied with a 403,
/// rejects the batch as Retryable, since SQS may have stored the first.
#[tokio::test]
async fn a_send_timed_out_then_denied_reads_retryable() {
    use aws_smithy_runtime_api::client::http::HttpConnectorFuture;
    use aws_smithy_runtime_api::client::result::ConnectorError;
    use std::sync::atomic::AtomicUsize;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    let http = crate::test_stub::in_process(move |_| {
        if seen.fetch_add(1, Ordering::SeqCst) == 0 {
            // Ends the attempt as the client's read timeout does, inside the
            // SDK's retry loop.
            return HttpConnectorFuture::ready(Err(ConnectorError::timeout(
                "read timed out".into(),
            )));
        }
        crate::test_stub::reply(
            403,
            &[("x-amzn-query-error", "AccessDenied;Sender")],
            r#"{"__type":"com.amazon.coral.service#AccessDeniedException","message":"denied"}"#
                .to_owned(),
        )
    });
    let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
    let (queue, cfg) = crate::test_stub::queue_with(
        http,
        MINUTE,
        aws_sdk_sqs::config::SharedCredentialsProvider::new(credentials),
    )
    .await;
    // Paused only now: building the client reads the trust store on a
    // blocking thread.
    tokio::time::pause();
    let queue = Arc::new(queue);
    let feed = SqsFeed::start(
        Arc::clone(&queue) as Arc<dyn Queue>,
        queue,
        DEAD_URL.to_owned(),
        &cfg,
        &tokio::runtime::Handle::current(),
    );
    let c = feed.publish(Unit::new("p", "body"));
    let e = tokio::time::timeout(MINUTE, c).await.unwrap().unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "{e}");
    assert_eq!(e.kind(), FeedErrorKind::Retryable, "{e}");
    assert!(chain(&e).contains("AccessDenied"), "{e}");
}

/// Pins that a batch-shape failure after a retried send keeps Refused.
#[tokio::test(start_paused = true)]
async fn a_batch_shape_failure_after_a_retried_send_reads_refused() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send_call(CallError::retryable("read timeout"));
    queue.fail_next_send_call(CallError::batch_shape("BatchRequestTooLong"));
    let mut c = feed.publish(Unit::new("p", "body"));
    until("the first send", || queue.sends().len() == 1).await;
    tokio::time::advance(Duration::from_millis(200)).await;
    until("the publish settles", || c.try_outcome().is_some()).await;
    assert_eq!(queue.sends().len(), 2);
    assert_eq!(
        c.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Refused
    );
}

/// Pins that an acknowledge and a fail the feed accepted and has not yet
/// sent count in `unsent`, queued and while the delete is retried, and leave
/// it once sent; the dead-letter read counts none.
#[tokio::test(start_paused = true)]
async fn an_unsent_delete_reports_in_unsent() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    queue.inner.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(got[0].receipt).unwrap();
    feed.fail(got[1].receipt, "unreadable").unwrap();
    assert_eq!(
        depth(&feed, DepthOf::Feed).await.unwrap().unsent,
        2,
        "queued"
    );
    settle_tasks().await;
    assert_eq!(
        depth(&feed, DepthOf::Feed).await.unwrap().unsent,
        2,
        "being sent"
    );
    assert_eq!(depth(&feed, DepthOf::DeadLetters).await.unwrap().unsent, 0);
    queue.delete_down.store(false, Ordering::SeqCst);
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(1)).await;
        settle_tasks().await;
    }
    assert_eq!(
        queue.inner.deletes().len(),
        1,
        "the delete reached the queue"
    );
    assert_eq!(depth(&feed, DepthOf::Feed).await.unwrap().unsent, 0);
}

/// Pins that the settle task's batch counts in `unsent` while a fail in it
/// is retried, after the delete taken beside it has been sent.
#[tokio::test(start_paused = true)]
async fn a_fail_being_retried_reports_in_unsent() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    queue.fail_next_visibility_call(CallError::retryable("InternalError"));
    feed.acknowledge(got[0].receipt).unwrap();
    feed.fail(got[1].receipt, "unreadable").unwrap();
    settle_tasks().await;
    assert_eq!(queue.deletes().len(), 1, "the delete was sent");
    assert_eq!(queue.visibility().len(), 1, "the fail was tried once");
    assert_eq!(
        depth(&feed, DepthOf::Feed).await.unwrap().unsent,
        2,
        "the batch holding the fail"
    );
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(1)).await;
        settle_tasks().await;
    }
    assert_eq!(queue.visibility().len(), 2, "the fail was sent again");
    assert_eq!(depth(&feed, DepthOf::Feed).await.unwrap().unsent, 0);
}

/// Pins that a fail retry whose wait ends at its unit's deadline is given up
/// unsent, counted dropped and not counted retried.
#[test]
fn a_fail_retry_woken_at_its_deadline_is_given_up() {
    let rendered = counted(|meter| async move {
        let (feed, queue, clock) = start_clocked(MINUTE);
        feed.attach_metrics(FeedMetricsCtx::new(Some(meter)));
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        let deadline = feed.deadline_of(d.receipt).unwrap();
        queue.fail_next_visibility_call(CallError::retryable("InternalError"));
        let from = clock.now();
        feed.fail(d.receipt, "unreadable").unwrap();
        retry_deadline(&clock, from, FIRST_STEP).await;
        clock.advance(deadline - clock.now());
        settle_tasks().await;
        assert_eq!(handed_back(&queue.visibility()), ["h0"], "sent once");
    });
    assert_eq!(sample(&rendered, DROPPED, &[]), 1.0);
    assert_eq!(retries(&rendered), [0.0; 6]);
}

/// Pins that a fail retry reads a close's bound again when it wakes: a close
/// begun during the wait ends the retry at its bound, and the close reports
/// the drop.
#[test]
fn a_fail_retry_woken_past_a_close_bound_is_given_up() {
    let rendered = counted(|meter| async move {
        let (feed, queue, clock) = start_clocked(MINUTE);
        feed.attach_metrics(FeedMetricsCtx::new(Some(meter)));
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        queue.fail_next_visibility_call(CallError::retryable("InternalError"));
        let from = clock.now();
        feed.fail(d.receipt, "unreadable").unwrap();
        let at = retry_deadline(&clock, from, FIRST_STEP).await;
        let within = Duration::from_millis(50);
        let bound = clock.now() + within;
        assert!(bound < at, "the close's bound falls inside the wait");
        let _closed = feed.close(within).unwrap();
        until("the close waits for its bound", || {
            clock.has_slept_until(bound)
        })
        .await;
        clock.advance(at - clock.now());
        settle_tasks().await;
        assert_eq!(handed_back(&queue.visibility()), ["h0"], "sent once");
    });
    assert_eq!(
        sample(&rendered, DROPPED, &[]),
        0.0,
        "a close's bound is not a deadline drop"
    );
}

/// Pins that a delete retry whose wait ends at its unit's deadline is still
/// sent, since a delete applies past it.
#[tokio::test(start_paused = true)]
async fn a_delete_retry_woken_at_its_deadline_is_sent() {
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    queue.fail_next_delete_call(CallError::retryable("InternalError"));
    let from = clock.now();
    feed.acknowledge(d.receipt).unwrap();
    retry_deadline(&clock, from, FIRST_STEP).await;
    clock.advance(deadline - clock.now());
    settle_tasks().await;
    assert_eq!(queue.deletes().len(), 2, "sent again");
}

/// Pins the deadline checks of `renew`, `fail` and `hand_back` on a pipeline
/// thread to the feed's clock: with tokio time past the deadline and the
/// clock short of it, each answers `Ok`; at the deadline on the clock each
/// answers `Gone` and sends nothing; a millisecond before it, each answers
/// `Ok` and `fail` and `hand_back` send their unit visible.
#[tokio::test(start_paused = true)]
async fn the_deadline_guards_on_a_pipeline_thread_read_the_injected_clock() {
    #[derive(Clone, Copy, Debug)]
    enum Call {
        Renew,
        Fail,
        HandBack,
    }
    #[derive(Clone, Copy, Debug)]
    enum When {
        TokioPast,
        AtDeadline,
        JustBefore,
    }
    for call in [Call::Renew, Call::Fail, Call::HandBack] {
        for when in [When::TokioPast, When::AtDeadline, When::JustBefore] {
            let (feed, queue, clock) = start_clocked(MINUTE);
            let (waker, park) = wake_channel();
            feed.set_waker(waker);
            queue.ready(Message::new("u"));
            let receipt = receive_n(&feed, &park, 1).await.remove(0).receipt;
            let deadline = feed.deadline_of(receipt).unwrap();
            match when {
                When::TokioPast => {
                    tokio::time::advance(2 * MINUTE).await;
                    settle_tasks().await;
                }
                When::AtDeadline => clock.advance(deadline - clock.now()),
                When::JustBefore => {
                    clock.advance(deadline - Duration::from_millis(1) - clock.now());
                }
            }
            let answer = off_runtime(|| match call {
                Call::Renew => feed.renew(receipt),
                Call::Fail => feed.fail(receipt, "unreadable"),
                Call::HandBack => feed.hand_back(receipt),
            });
            settle_tasks().await;
            let sent = handed_back(&queue.visibility());
            match when {
                When::AtDeadline => {
                    assert_eq!(
                        answer.map_err(|e| e.kind()),
                        Err(FeedErrorKind::Gone),
                        "{call:?} {when:?}"
                    );
                    assert!(sent.is_empty(), "{call:?} {when:?}: {sent:?}");
                }
                When::TokioPast | When::JustBefore => {
                    assert_eq!(answer.map_err(|e| e.kind()), Ok(()), "{call:?} {when:?}");
                    let expected: &[&str] = match call {
                        Call::Renew => &[],
                        Call::Fail | Call::HandBack => &["h0"],
                    };
                    assert_eq!(sent, expected, "{call:?} {when:?}");
                }
            }
        }
    }
}

/// Pins that a fail or a hand-back still queued when its unit's deadline
/// arrives on the feed's clock is dropped unsent: SQS may hand the message to
/// another reader from that instant.
#[tokio::test(start_paused = true)]
async fn a_fail_or_hand_back_queued_until_its_deadline_is_dropped_unsent() {
    for fail in [true, false] {
        let (feed, queue, clock) = start_clocked(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let receipt = receive_n(&feed, &park, 1).await.remove(0).receipt;
        let deadline = feed.deadline_of(receipt).unwrap();
        clock.advance(deadline - Duration::from_millis(1) - clock.now());
        let answer = off_runtime(|| {
            if fail {
                feed.fail(receipt, "unreadable")
            } else {
                feed.hand_back(receipt)
            }
        });
        assert_eq!(answer.map_err(|e| e.kind()), Ok(()), "fail {fail}");
        // The runtime has not run since the call, so the send is still queued.
        clock.advance(Duration::from_millis(1));
        settle_tasks().await;
        assert!(
            handed_back(&queue.visibility()).is_empty(),
            "fail {fail}: sent at its deadline"
        );
    }
}

/// Pins the retry of a failed settle call to the feed's clock: the backoff
/// runs on it, and a batch is given up unsent once the backoff would reach
/// its deadline on the clock, and retried with the time left when it would
/// not.
#[tokio::test(start_paused = true)]
async fn a_settle_retry_is_given_up_by_the_injected_clock() {
    let ms = Duration::from_millis;
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("u"));
    let d = receive_n(&feed, &park, 1).await.remove(0);
    let deadline = feed.deadline_of(d.receipt).unwrap();
    // Tokio time passes the deadline, which the clock is short of.
    tokio::time::advance(2 * MINUTE).await;
    queue.fail_next_visibility_call(CallError::retryable("throttled"));
    let t0 = clock.now();
    feed.fail(d.receipt, "unreadable").unwrap();
    until("the fail is sent", || queue.visibility().len() == 1).await;
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert_eq!(queue.visibility().len(), 1, "tokio time ended the backoff");
    let at = retry_deadline(&clock, t0, FIRST_STEP).await;
    clock.advance(at - t0);
    until("the fail is retried", || queue.visibility().len() == 2).await;
    assert_eq!(
        queue.visibility_within(),
        [Some(deadline - t0), Some(deadline - at)]
    );

    // A first wait is at least 160 ms and at most `FIRST_STEP`, so the
    // first case is given up and the second retried whatever the draw.
    for (left, retried) in [(ms(159), false), (ms(201), true)] {
        let (feed, queue, clock) = start_clocked(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        let deadline = feed.deadline_of(d.receipt).unwrap();
        // The fail takes the unit before the tick due on this jump runs.
        clock.advance(deadline - left - clock.now());
        queue.fail_next_visibility_call(CallError::retryable("throttled"));
        feed.fail(d.receipt, "unreadable").unwrap();
        until("the fail is sent", || queue.visibility().len() == 1).await;
        let sent = clock.now();
        settle_tasks().await;
        if retried {
            let at = retry_deadline(&clock, sent, FIRST_STEP).await;
            clock.advance(at - sent);
            until("the fail is retried", || queue.visibility().len() == 2).await;
            assert_eq!(
                queue.visibility_within(),
                [Some(left), Some(left - (at - sent))],
                "{left:?} left"
            );
        } else {
            clock.advance(FIRST_STEP);
            settle_tasks().await;
            assert_eq!(queue.visibility().len(), 1, "{left:?} left: retried");
        }
    }
}

/// A failure of entry `index` whose code and message are each past
/// [`REPLY_TEXT_MAX_CHARS`] characters.
fn long_failure(index: usize, sender_fault: bool) -> Failure {
    Failure {
        index,
        code: "C".repeat(600),
        message: "M".repeat(600),
        sender_fault,
    }
}

/// Pins that a publish entry SQS fails is rejected with its code and message
/// each cut to [`REPLY_TEXT_MAX_CHARS`] characters.
#[tokio::test(start_paused = true)]
async fn a_failed_publish_entry_quotes_its_code_and_message_cut() {
    let (feed, queue) = start(MINUTE);
    queue.fail_next_send(vec![long_failure(0, true)]);
    let mut confirmation = feed.publish(Unit::new("u0".to_owned(), "body".to_owned()));
    until("the publish settles", || {
        confirmation.try_outcome().is_some()
    })
    .await;
    let e = confirmation.try_outcome().unwrap().unwrap_err();
    assert_eq!(
        e.reason(),
        format!("{}: {}", cut(&"C".repeat(600)), cut(&"M".repeat(600)))
    );
}

/// Pins that the debug lines for an extension and a hand-back SQS refused
/// quote the entry's code, and the hand-back's its message, cut to
/// [`REPLY_TEXT_MAX_CHARS`] characters.
#[test]
fn refused_entries_are_logged_with_their_text_cut() {
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        on_paused_runtime(async {
            let (feed, queue) = start(MINUTE);
            extend_three(&feed, &queue, vec![long_failure(1, true)]).await;
        });
    });
    let refused: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("SQS refused to extend a held unit"))
        .collect();
    assert_eq!(refused.len(), 1, "{lines:#?}");
    assert_eq!(field_of(refused[0], "code"), cut(&"C".repeat(600)));

    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        on_paused_runtime(async {
            let (feed, queue) = start(MINUTE);
            let (waker, park) = wake_channel();
            feed.set_waker(waker);
            queue.ready(Message::new("u"));
            let d = receive_n(&feed, &park, 1).await.remove(0);
            queue.fail_next_visibility(vec![long_failure(0, true)]);
            feed.hand_back(d.receipt).unwrap();
            until("the hand-back is sent", || {
                handed_back(&queue.visibility()).len() == 1
            })
            .await;
            settle_tasks().await;
        });
    });
    let refused: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("it returns at its deadline"))
        .collect();
    assert_eq!(refused.len(), 1, "{lines:#?}");
    assert_eq!(field_of(refused[0], "code"), cut(&"C".repeat(600)));
    // The formatter prints a field named `message` as bare text.
    let message = cut(&"M".repeat(600));
    assert!(
        refused[0].split_whitespace().any(|token| token == message),
        "{}",
        refused[0]
    );
}

/// Pins that a batch counts and logs the entries it sent, whatever SQS's
/// answer lists: an entry the answer leaves out is not applied, and a failure
/// of an entry the batch did not send is ignored.
#[test]
fn a_batch_counts_and_logs_only_the_entries_it_sent() {
    let failed = |ids: std::ops::Range<usize>| -> Vec<EntryFailure> {
        ids.map(|i| EntryFailure {
            id: i.to_string(),
            sender_fault: true,
            code: "C".to_owned(),
            message: "M".to_owned(),
        })
        .collect()
    };
    let refused = "SQS refused deleting a unit; it returns at its deadline";
    let unanswered = "SQS reported neither success nor failure for deleting a unit; \
                      it may return at its deadline";
    // Entries sent, ids applied, ids failed, refused lines, unanswered lines.
    for (sent, applied, failures, refusals, silences) in [
        (2, vec!["0", "1"], 0..0, 0, 0),
        (1, vec![], 0..1000, 1, 0),
        (1, vec![], 0..0, 0, 1),
        (3, vec!["0"], 1..2, 1, 1),
    ] {
        let outcome = BatchOutcome {
            successful: applied.into_iter().map(str::to_owned).collect(),
            failed: failed(failures),
        };
        let case = format!("{sent} sent, answered {} failures", outcome.failed.len());
        let mut unapplied = None;
        let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
            on_paused_runtime(async {
                let (feed, _queue) = start(MINUTE);
                let chunk: Vec<Settle> = (0..sent)
                    .map(|i| Settle {
                        handle: format!("h{i}"),
                        deadline: feed.shared.now() + MINUTE,
                    })
                    .collect();
                let answer = |_| std::future::ready(Ok(outcome.clone()));
                unapplied =
                    Some(settle_batch(&feed.shared, Settling::Delete, &chunk, answer).await);
            });
        });
        let count = |text: &str| lines.iter().filter(|l| l.contains(text)).count();
        assert_eq!(unapplied, Some(Ok(refusals + silences)), "{case}");
        assert_eq!(count(refused), refusals, "{case}: {lines:#?}");
        assert_eq!(count(unanswered), silences, "{case}: {lines:#?}");
    }
}
