use super::*;

/// Pins how each count maps: the queue's ready, delayed and not-visible
/// messages report as visible, delayed and in flight, each alone making the
/// depth non-empty, approximate, and named after the queue read.
#[tokio::test(start_paused = true)]
async fn each_count_alone_reads_as_not_empty() {
    let (feed, queue) = start(MINUTE);
    for (url, of) in [(QUEUE_URL, DepthOf::Feed), (DEAD_URL, DepthOf::DeadLetters)] {
        for (counts, field) in [
            ([3, 0, 0], "visible"),
            ([0, 4, 0], "delayed"),
            ([0, 0, 5], "in_flight"),
        ] {
            queue.set_counts(url, counts[0], counts[1], counts[2]);
            let d = depth(&feed, of).await.unwrap();
            assert!(!d.is_empty(), "{of:?} {field}");
            assert_eq!(
                (d.visible, d.delayed, d.in_flight),
                (counts[0], counts[1], counts[2])
            );
            assert!(d.approximate);
            assert!(d.what.contains(url), "{}", d.what);
        }
        queue.set_counts(url, 0, 0, 0);
    }
}

/// Pins that zero counts on both queues read as empty, and that the
/// dead-letter read asks the dead-letter queue's URL the feed was given at
/// connect, and the feed read the queue's own.
#[tokio::test(start_paused = true)]
async fn zero_counts_read_as_empty_from_each_queue() {
    let (feed, queue) = start(MINUTE);
    assert!(depth(&feed, DepthOf::Feed).await.unwrap().is_empty());
    assert!(depth(&feed, DepthOf::DeadLetters).await.unwrap().is_empty());
    assert_eq!(queue.attribute_reads(), vec![QUEUE_URL, DEAD_URL]);
}

/// Pins that a settled depth reading wakes the reader, so its park ends on
/// the answer.
#[tokio::test(start_paused = true)]
async fn a_settled_depth_read_wakes_the_reader() {
    let (feed, _queue) = start(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    assert!(depth(&feed, DepthOf::Feed).await.unwrap().is_empty());
    assert!(
        park.park(Duration::ZERO),
        "the answer did not wake the reader"
    );
}

/// Pins that a depth reading and its error name the queues with the URL's
/// query redacted.
#[tokio::test(start_paused = true)]
async fn depth_text_carries_no_queue_url_query() {
    const SECRET_URL: &str = "https://sqs.eu-west-2.amazonaws.com/111122223333/jobs?token=hunter2";
    let section: FeedSection =
        serde_yaml::from_str(&format!("sqs: {{ queue_url: \"{SECRET_URL}\" }}")).unwrap();
    let config = SqsFeedConfig::from_section(&section).expect("the section is accepted");
    let source = url::Url::parse(&config.queue_url).unwrap();
    let dead = startup::dead_letter_url(&source, "arn:aws:sqs:eu-west-2:111122223333:jobs-dlq")
        .unwrap()
        .to_string();
    let queue = Arc::new(ScriptedQueue::default());
    let feed = SqsFeed::start(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::clone(&queue) as Arc<dyn startup::QueueAttributes>,
        dead.clone(),
        &config,
        &tokio::runtime::Handle::current(),
    );
    let feed_depth = depth(&feed, DepthOf::Feed).await.unwrap();
    let dead_depth = depth(&feed, DepthOf::DeadLetters).await.unwrap();
    queue.fail_attributes(&dead, CallError::fatal("AccessDenied"));
    let e = depth(&feed, DepthOf::DeadLetters).await.unwrap_err();
    for text in [
        feed_depth.to_string(),
        dead_depth.to_string(),
        e.to_string(),
    ] {
        assert!(
            !text.contains("hunter2"),
            "credential in depth text: {text}"
        );
        assert!(text.contains("sqs.eu-west-2.amazonaws.com"), "{text}");
    }
}

/// Pins how a failed read of the counts maps: a fatal class reads as Fatal,
/// a retryable one as Retryable, each naming the queue.
#[tokio::test(start_paused = true)]
async fn a_failed_count_read_keeps_its_class() {
    let (feed, queue) = start(MINUTE);
    queue.fail_attributes(DEAD_URL, CallError::fatal("AccessDenied"));
    let e = depth(&feed, DepthOf::DeadLetters).await.unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Fatal);
    let shown = chain(&e);
    assert!(
        shown.contains("AccessDenied") && shown.contains(DEAD_URL),
        "{shown}"
    );
    queue.fail_attributes(QUEUE_URL, CallError::retryable("throttled"));
    let e = depth(&feed, DepthOf::Feed).await.unwrap_err();
    assert_eq!(e.kind(), FeedErrorKind::Retryable);
    let shown = chain(&e);
    assert!(
        shown.contains("throttled") && shown.contains(QUEUE_URL),
        "{shown}"
    );
}

/// Answers every attribute read without the message counts.
#[derive(Debug)]
struct Uncounted;

impl startup::QueueAttributes for Uncounted {
    fn attributes<'a>(
        &'a self,
        _queue_url: &'a str,
        _names: &'static [&'static str],
    ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>> {
        Box::pin(async { Ok(FastMap::default()) })
    }
}

/// Pins that a depth read whose reply lacks a count reads as Fatal, naming
/// the count and the queue.
#[tokio::test(start_paused = true)]
async fn a_reply_without_the_counts_reads_as_fatal() {
    let feed = SqsFeed::start(
        Arc::new(ScriptedQueue::default()) as Arc<dyn Queue>,
        Arc::new(Uncounted),
        DEAD_URL.to_owned(),
        &config(MINUTE),
        &tokio::runtime::Handle::current(),
    );
    for (of, url) in [(DepthOf::Feed, QUEUE_URL), (DepthOf::DeadLetters, DEAD_URL)] {
        let e = depth(&feed, of).await.unwrap_err();
        assert_eq!(e.kind(), FeedErrorKind::Fatal, "{of:?}");
        assert!(
            e.reason()
                .contains("reported no `ApproximateNumberOfMessages`")
                && e.reason().contains(url),
            "{e}"
        );
    }
}

/// Pins that a depth reading of the dead letters, and the error of a failed
/// one, name the dead-letter queue's URL cut to [`REPLY_TEXT_MAX_CHARS`]
/// characters: its last segment is the name SQS reported in the redrive
/// policy.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_depth_names_a_long_queue_cut() {
    let dead = format!(
        "https://sqs.eu-west-2.amazonaws.com/111122223333/{}",
        "n".repeat(600)
    );
    let queue = Arc::new(ScriptedQueue::default());
    let feed = SqsFeed::start(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::clone(&queue) as Arc<dyn startup::QueueAttributes>,
        dead.clone(),
        &config(MINUTE),
        &tokio::runtime::Handle::current(),
    );
    let what = format!("the dead-letter queue {}", cut(&dead));
    let reading = depth(&feed, DepthOf::DeadLetters).await.unwrap();
    assert!(
        reading.to_string().starts_with(&format!("{what}: ")),
        "{reading}"
    );
    queue.fail_attributes(&dead, CallError::fatal("AccessDenied"));
    let e = depth(&feed, DepthOf::DeadLetters).await.unwrap_err();
    assert_eq!(e.reason(), format!("reading the counts of {what}"));
}
