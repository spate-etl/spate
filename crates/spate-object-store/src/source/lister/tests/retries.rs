use super::*;
use spate_core::clock::tokio::{Stopwatch, SystemClock};

/// Pins the retry of a unit the feed rejects as retryable: four
/// rejections are followed by four waits doubling from the retry base,
/// on paused tokio time, and the fifth publish of the same unit
/// completes the run.
#[tokio::test(start_paused = true)]
async fn a_retryable_rejection_is_published_again_in_place() {
    let job = Job::new();
    job.put_rows(&["data/a"]).await;
    let (feed, script) = spate_test::scripted_feed();
    for _ in 0..4 {
        script.refuse_next_publish(FeedErrorKind::Retryable);
    }
    let mut lister = job.lister(Arc::new(feed), CHECKPOINT_EVERY);
    lister.retry_base = LISTER_RETRY_BASE;
    let started = Stopwatch::start(&SystemClock);
    lister.run().await.unwrap();
    assert_eq!(
        started.elapsed(&SystemClock),
        Duration::from_millis(200 + 400 + 800 + 1600)
    );
    let published = script.published();
    assert_eq!(published.len(), 5);
    assert!(published.iter().all(|u| *u == published[0]));
    assert!(is_marker(&job.end().await.unwrap()));
}

/// Pins that each unit the feed rejects waits from the retry base: two
/// units each rejected once wait 200 ms apiece, on paused tokio time.
#[tokio::test(start_paused = true)]
async fn each_rejected_unit_waits_from_the_retry_base() {
    let job = Job::new();
    job.put_rows(&["data/a", "data/b"]).await;
    let (feed, script) = spate_test::scripted_feed();
    for _ in 0..2 {
        script.refuse_next_publish(FeedErrorKind::Retryable);
    }
    let mut lister = job.lister(Arc::new(feed), CHECKPOINT_EVERY);
    // The objects' size, so each is a unit of its own.
    lister.packing.target_bytes = 4;
    lister.retry_base = LISTER_RETRY_BASE;
    let started = Stopwatch::start(&SystemClock);
    lister.run().await.unwrap();
    assert_eq!(
        started.elapsed(&SystemClock),
        Duration::from_millis(200 + 200)
    );
    assert_eq!(script.published().len(), 4);
}

/// Pins that a retryable rejection logs its retry at DEBUG and at no
/// higher level, numbered from its first attempt.
#[test]
fn a_retry_logs_at_debug() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    let (feed, script) = spate_test::scripted_feed();
    script.refuse_next_publish(FeedErrorKind::Retryable);
    let lister = job.lister(Arc::new(feed), CHECKPOINT_EVERY);
    let lines = spate_test::capture_logs(tracing::Level::DEBUG, || {
        rt.block_on(lister.run()).unwrap();
    });
    let retries: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("publishing it again"))
        .collect();
    assert_eq!(retries.len(), 1, "{lines:#?}");
    assert!(retries[0].contains("DEBUG"), "{lines:#?}");
    assert!(retries[0].contains("attempt=1 "), "{lines:#?}");
}

/// Pins that a unit the feed rejects as retryable on every attempt fails
/// the run as retryable after the last attempt, naming its key, and
/// leaves no end marker.
#[test]
fn a_unit_rejected_past_the_retry_budget_fails_the_run() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    let (feed, script) = spate_test::scripted_feed();
    for _ in 0..LISTER_PUBLISH_ATTEMPTS {
        script.refuse_next_publish(FeedErrorKind::Retryable);
    }
    let err = rt
        .block_on(job.lister(Arc::new(feed), CHECKPOINT_EVERY).run())
        .unwrap_err();
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert!(err.to_string().contains("\"data/a\""), "{err}");
    assert_eq!(script.published().len(), LISTER_PUBLISH_ATTEMPTS as usize);
    assert_eq!(rt.block_on(job.end()), None);
}

/// Pins that each request the lister sends to its location is sent again
/// after one failure, whether it creates the fingerprint or resumes from
/// a checkpoint, and that each repeat logs one WARN naming its object.
#[test]
fn each_location_request_is_sent_again() {
    let rt = runtime();
    let runs: [(bool, &[testutil::Outage]); 2] = [
        (
            false,
            &[
                ("GET", "fingerprint", Lost::Request),
                ("HEAD", "checkpoint", Lost::Request),
                ("DELETE", "checkpoint", Lost::Request),
                ("PUT", "fingerprint", Lost::Request),
                ("HEAD", "end", Lost::Request),
                ("DELETE", "end", Lost::Request),
                ("PUT", "checkpoint", Lost::Request),
                ("PUT", "end", Lost::Request),
            ],
        ),
        (true, &[("GET", "checkpoint", Lost::Request)]),
    ];
    for (matched, outages) in runs {
        for &outage in outages {
            let (method, file, _) = outage;
            let job = Job::new();
            rt.block_on(async {
                job.put_rows(&["data/a", "data/b"]).await;
                job.seed_checkpoint(b"data/a").await;
                job.ops
                    .inner
                    .put(&Path::from(END), PutPayload::from_static(b"earlier"))
                    .await
                    .unwrap();
                if matched {
                    job.matched().await;
                }
            });
            job.ops.outages.lock().unwrap().push(outage);
            let feed = KeyedFeed::confirming(&job.events);
            let lister = job.lister(Arc::clone(&feed) as Arc<dyn Feed>, CHECKPOINT_EVERY);
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                rt.block_on(lister.run())
                    .unwrap_or_else(|e| panic!("{method} {file}: {e}"));
            });
            assert!(
                job.ops.outages.lock().unwrap().is_empty(),
                "{method} {file} was never sent"
            );
            let repeats: Vec<&String> = lines
                .iter()
                .filter(|l| l.contains("sending it again"))
                .collect();
            assert_eq!(repeats.len(), 1, "{method} {file}: {lines:#?}");
            assert!(
                repeats[0].contains("WARN")
                    && repeats[0].contains("attempt=1")
                    && repeats[0].contains(&format!("{file} at the job location")),
                "{lines:#?}"
            );
            let keys: &[&str] = if matched {
                &["data/b"]
            } else {
                &["data/a", "data/b"]
            };
            assert_eq!(feed.keys(), keys, "{method} {file}");
            assert_eq!(rt.block_on(job.checkpoint()).as_deref(), Some("data/b"));
            assert!(is_marker(&rt.block_on(job.end()).unwrap()));
        }
    }
}

/// Pins that a run whose store answers every request logs no repeat.
#[test]
fn a_run_with_no_failure_logs_no_repeat() {
    let rt = runtime();
    let job = Job::new();
    rt.block_on(job.put_rows(&["data/a"]));
    let lister = job.lister(KeyedFeed::confirming(&job.events), CHECKPOINT_EVERY);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        rt.block_on(lister.run()).unwrap();
    });
    assert!(lines.is_empty(), "{lines:#?}");
}
