use super::*;

/// Pins a delivery's unit id: the `spate.unit` attribute when the message
/// carries one, and its `MessageId` when it carries none, as a storage
/// notification does.
#[tokio::test(start_paused = true)]
async fn a_message_without_the_unit_attribute_takes_its_message_id() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("published"));
    queue.ready(
        Message::new("notified")
            .without_unit_attribute()
            .same_message_as("msg-1"),
    );
    let got = receive_n(&feed, &park, 2).await;
    let ids: Vec<&str> = got.iter().map(|d| d.unit.id.as_str()).collect();
    assert_eq!(ids, ["u0", "msg-1"]);
}

/// Pins the long-poll wait at a third of the visibility, at most 20 s, so a
/// unit that arrives at the end of a poll is still handed out.
#[tokio::test(start_paused = true)]
async fn a_unit_received_at_the_end_of_the_long_poll_is_handed_out() {
    let secs = Duration::from_secs;
    for (visibility, wait) in [(secs(3), 1), (secs(15), 5), (MINUTE, 20), (HOLD, 20)] {
        assert_eq!(wait_seconds(visibility), wait, "{visibility:?}");
    }

    let (feed, queue) = start(secs(15));
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.answer_at_end_of_poll();
    queue.ready(Message::new("late"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("the poll is sent", || queue.receives().len() == 1).await;
    let wait = queue.receives()[0].wait;
    assert_eq!(wait, 5);
    tokio::time::advance(secs(u64::try_from(wait).unwrap())).await;
    until("the unit is buffered", || park.park(Duration::ZERO)).await;
    let got = feed.receive(1).unwrap();
    assert_eq!(got.len(), 1, "the unit that arrived at the end of the poll");
}

/// Pins that a receive asks SQS to hide its messages for the configured
/// visibility, here one that is not the default.
#[tokio::test]
async fn a_receive_asks_for_the_configured_visibility() {
    use aws_smithy_runtime_api::client::http::HttpConnectorFuture;
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&asked);
    let http = crate::test_stub::in_process(move |request| {
        let body: serde_json::Value =
            serde_json::from_slice(request.body().bytes().unwrap()).unwrap();
        seen.lock().unwrap().push(body["VisibilityTimeout"].clone());
        // Never answered: the feed asks again after each empty reply.
        HttpConnectorFuture::new(std::future::pending())
    });
    let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
    let (queue, cfg) = crate::test_stub::queue_with(
        http,
        Duration::from_secs(45),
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
    assert!(feed.receive(1).unwrap().is_empty());
    until("a receive is sent", || !asked.lock().unwrap().is_empty()).await;
    assert_eq!(asked.lock().unwrap()[0], 45);
}

/// Pins that no receive is sent before the reader first asks for units, and
/// that the first ask sets how many.
#[tokio::test(start_paused = true)]
async fn nothing_is_received_before_the_first_receive_call() {
    let (feed, queue) = start(MINUTE);
    tokio::time::advance(MINUTE).await;
    settle_tasks().await;
    assert!(queue.receives().is_empty(), "received before any demand");
    assert!(feed.receive(3).unwrap().is_empty());
    until("a receive is sent", || queue.receives().len() == 1).await;
    assert_eq!(queue.receives()[0].max, 3);
}

/// Pins that a waker set while units are buffered is woken at once.
#[tokio::test(start_paused = true)]
async fn set_waker_wakes_at_once_when_units_are_already_buffered() {
    let (feed, queue) = start(MINUTE);
    let (first, first_park) = wake_channel();
    feed.set_waker(first);
    queue.ready(Message::new("u"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("the unit is buffered", || feed.buffered() == 1).await;
    assert!(first_park.park(Duration::ZERO));

    let (second, second_park) = wake_channel();
    feed.set_waker(second);
    assert!(
        second_park.park(Duration::ZERO),
        "the new waker was not woken"
    );
}

/// Pins that a Fatal receive is returned by every later call and wakes the
/// reader, and that a Retryable one is returned once.
#[tokio::test(start_paused = true)]
async fn a_fatal_receive_is_sticky_and_a_retryable_one_is_returned_once() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.fail_next_receive_call(CallError::retryable("throttled"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("the failure wakes the reader", || park.park(Duration::ZERO)).await;
    let e = feed.receive(1).unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Retryable);
    assert!(find_source::<CallError>(&e).is_some(), "{e:?}");
    assert!(feed.receive(1).unwrap().is_empty());

    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.fail_next_receive_call(CallError::fatal("queue missing"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("the failure wakes the reader", || park.park(Duration::ZERO)).await;
    for _ in 0..2 {
        let e = feed.receive(1).unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal);
        assert!(find_source::<CallError>(&e).is_some(), "{e:?}");
    }
    assert_eq!(
        feed.renew(Receipt(0)).unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
    let mut published = feed.publish(Unit::new("u", "x"));
    assert_eq!(
        published.try_outcome().unwrap().unwrap_err().kind(),
        FeedErrorKind::Fatal
    );
}

/// Pins the `set_waker` contract: a receive that takes some units and
/// leaves others wakes the reader.
#[tokio::test(start_paused = true)]
async fn a_receive_that_leaves_units_buffered_wakes_the_reader() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("both units are buffered", || feed.buffered() == 2).await;
    assert!(park.park(Duration::ZERO));
    assert_eq!(feed.receive(1).unwrap().len(), 1);
    assert!(
        park.park(Duration::ZERO),
        "a receive that left a unit buffered did not wake the reader"
    );
}

/// Pins that a receive answered with nothing does not wake the reader.
#[tokio::test(start_paused = true)]
async fn an_empty_receive_does_not_wake_the_reader() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(feed.receive(1).unwrap().is_empty());
    until("a receive is sent", || queue.receives().len() == 1).await;
    step(Duration::from_secs(21)).await;
    assert!(queue.receives().len() > 1, "the first receive answered");
    assert!(!park.park(Duration::ZERO), "woken with nothing to take");
}

/// Pins that the feed logs its stop once, at the first fatal error, and that
/// a close pending at the latch is rejected with the latched error.
/// Regression for #1526.
#[tokio::test(start_paused = true)]
async fn a_second_fatal_error_logs_nothing_and_keeps_the_first() {
    let (feed, queue) = start_gated(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.inner.ready(Message::new("a"));
    let got = receive_n(&feed, &park, 1).await;
    queue.delete_down.store(true, Ordering::SeqCst);
    feed.acknowledge(got[0].receipt).unwrap();
    settle_tasks().await;
    let mut closed = feed.close(Duration::from_secs(10)).unwrap();
    settle_tasks().await;
    assert!(closed.try_outcome().is_none(), "the close settled early");

    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        feed.shared.set_fatal(&CallError::fatal("first"));
        feed.shared.set_fatal(&CallError::fatal("second"));
    });
    let logged = lines
        .iter()
        .filter(|line| line.contains("the SQS feed stopped"))
        .count();
    assert_eq!(logged, 1, "one stop, one line: {lines:#?}");
    let rejected = closed.try_outcome().unwrap().unwrap_err();
    assert_eq!(rejected.reason(), "first");
    assert_eq!(feed.receive(1).unwrap_err().reason(), "first");
}

/// Pins that a latched feed's tasks send nothing more: no queued delete, no
/// further receive for the reader's demand, and no extension at the next
/// renewal tick.
#[tokio::test(start_paused = true)]
async fn a_latched_feeds_tasks_send_nothing_more() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let got = receive_n(&feed, &park, 2).await;
    feed.acknowledge(got[0].receipt).unwrap();
    assert!(feed.receive(8).unwrap().is_empty());
    let receives = queue.receives().len();
    let extensions = queue.visibility().len();

    feed.shared.set_fatal(&CallError::fatal("stopped"));
    settle_tasks().await;
    // One renewal period: the next tick, with the held unit's deadline ahead.
    tokio::time::advance(MINUTE / 3).await;
    settle_tasks().await;

    assert!(queue.deletes().is_empty(), "a latched feed sent a delete");
    assert_eq!(queue.receives().len(), receives, "a latched feed received");
    assert_eq!(
        queue.visibility().len(),
        extensions,
        "a latched feed extended"
    );
}

/// Pins that a `receive` which empties the buffer does not wake the reader.
#[tokio::test(start_paused = true)]
async fn a_receive_emptying_the_buffer_does_not_wake_the_reader() {
    let (feed, queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    assert!(feed.receive(2).unwrap().is_empty(), "nothing buffered yet");
    until("the units are buffered", || feed.buffered() == 2).await;
    assert!(park.park(Duration::ZERO), "buffering woke the reader");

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

/// Pins that a feed abandoned after it latched still answers `receive` with
/// the latched error.
#[tokio::test(start_paused = true)]
async fn a_latched_feed_abandoned_still_returns_its_error() {
    let (feed, _queue) = start(MINUTE);
    feed.shared.set_fatal(&CallError::fatal("stopped"));
    feed.abandon();
    let error = feed.receive(1).unwrap_err();
    assert_eq!(error.kind(), FeedErrorKind::Fatal);
    assert_eq!(error.reason(), "stopped");
}
