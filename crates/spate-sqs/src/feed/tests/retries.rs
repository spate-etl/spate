use super::*;

/// The steps of [`CALL_BACKOFF`] over seven failures, in milliseconds.
const SEVEN_STEPS: [u64; 7] = [200, 400, 800, 1600, 3200, 5000, 5000];

/// Steps `clock` through one retry per step of `steps` from `from`, and
/// returns each retry's wait.
async fn step_through_retries(clock: &IoTestClock, from: Instant, steps: &[u64]) -> Vec<Duration> {
    let mut now = from;
    let mut waits = Vec::new();
    for &step in steps {
        let at = retry_deadline(clock, now, Duration::from_millis(step)).await;
        clock.advance(at - now);
        waits.push(at - now);
        now = at;
    }
    waits
}

/// Lets `d` of paused tokio time pass, firing each timer in turn at the end
/// of its millisecond.
async fn pass(d: Duration) {
    tokio::time::sleep(d).await;
    settle_tasks().await;
}

/// The time between consecutive instants.
fn gaps(at: &Mutex<Vec<Instant>>) -> Vec<Duration> {
    at.lock()
        .unwrap()
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .collect()
}

/// What a gap between two recorded calls must be.
#[derive(Clone, Copy, Debug)]
enum Gap {
    /// A retry wait: in the jitter window of this step, in milliseconds.
    Step(u64),
    /// Exactly this many milliseconds.
    Exact(u64),
    /// Set by the test's own pacing, so anything.
    Any,
}

/// Asserts that the gaps between the instants in `at` match `expected`.
fn assert_gaps(at: &Mutex<Vec<Instant>>, expected: &[Gap]) {
    let gaps = gaps(at);
    let holds = gaps.len() == expected.len()
        && gaps.iter().zip(expected).all(|(&gap, want)| match *want {
            Gap::Step(ms) => within_step(gap, Duration::from_millis(ms)),
            Gap::Exact(ms) => gap == Duration::from_millis(ms),
            Gap::Any => true,
        });
    assert!(holds, "gaps {gaps:?} against {expected:?}");
}

/// The gaps of seven failing calls, one per step of [`SEVEN_STEPS`].
fn seven_steps() -> Vec<Gap> {
    SEVEN_STEPS.map(Gap::Step).to_vec()
}

/// Starts a feed whose receives fail, and lets every receive of seven steps
/// fail. The seven waits sum to at most 16.2 s, and an eighth would end at
/// 16.96 s at the earliest.
async fn seven_failed_receives() -> (SqsFeed, Arc<Gated>) {
    let (feed, queue) = start_gated(MINUTE);
    queue.receive_down.store(true, Ordering::SeqCst);
    assert!(feed.receive(1).unwrap().is_empty());
    settle_tasks().await;
    pass(Duration::from_millis(16_200)).await;
    (feed, queue)
}

/// Starts a feed whose sends fail, and lets every send of one batch fail for
/// seven steps, as [`seven_failed_receives`] does for receives.
async fn seven_failed_sends() -> (SqsFeed, Arc<Gated>, Confirmation) {
    let (feed, queue) = start_gated(MINUTE);
    queue.send_down.store(true, Ordering::SeqCst);
    let published = feed.publish(Unit::new("a", "x"));
    settle_tasks().await;
    pass(Duration::from_millis(16_200)).await;
    (feed, queue, published)
}

/// Pins the receive retry schedule: a failing receive waits 200 ms, doubling
/// to 5 s, each wait shortened by at most its jitter, and an empty reply or a
/// reply with messages starts it again from 200 ms.
#[tokio::test(start_paused = true)]
async fn a_failing_receive_backs_off_from_200ms_to_5s_and_restarts_after_a_reply() {
    use Gap::{Any, Exact, Step};
    let (feed, queue) = seven_failed_receives().await;
    assert_gaps(&queue.receives_at, &seven_steps());

    // The next receive long-polls 20 s and answers empty; the receive after
    // it fails, and its retry follows within 200 ms.
    queue.receive_down.store(false, Ordering::SeqCst);
    spate_test::wait_until_async(Duration::from_secs(5), "the ninth receive", async || {
        queue.receives_at.lock().unwrap().len() >= 9
    })
    .await;
    assert_eq!(queue.receives_at.lock().unwrap().len(), 9);
    queue.receive_down.store(true, Ordering::SeqCst);
    pass(Duration::from_millis(20_200)).await;

    // A reply with a message starts the schedule again too.
    queue.receive_down.store(false, Ordering::SeqCst);
    queue.inner.ready(Message::new("u"));
    pass(Duration::from_millis(400)).await;
    until("the message is buffered", || feed.buffered() == 1).await;
    queue.receive_down.store(true, Ordering::SeqCst);
    let taken = loop {
        match feed.receive(1) {
            Ok(got) => break got,
            Err(e) => assert_eq!(e.kind(), FeedErrorKind::Retryable),
        }
    };
    assert_eq!(taken.len(), 1);
    assert!(feed.receive(1).unwrap().is_empty());
    settle_tasks().await;
    pass(Duration::from_millis(200)).await;
    let mut expected = seven_steps();
    expected.extend([
        Step(5000),
        Exact(20_000),
        Step(200),
        Step(400),
        Any,
        Step(200),
    ]);
    assert_gaps(&queue.receives_at, &expected);
}

/// Pins the publish retry schedule: a failing send waits 200 ms, doubling to
/// 5 s, each wait shortened by at most its jitter, and the next batch starts
/// again from 200 ms.
#[tokio::test(start_paused = true)]
async fn a_failing_publish_backs_off_from_200ms_to_5s_for_each_batch() {
    use Gap::{Any, Step};
    let (feed, queue, mut first) = seven_failed_sends().await;
    assert_gaps(&queue.sends_at, &seven_steps());
    queue.send_down.store(false, Ordering::SeqCst);
    pass(Duration::from_millis(5_000)).await;
    until("the first publish is confirmed", || {
        first.try_outcome().is_some()
    })
    .await;
    assert!(first.try_outcome().unwrap().is_ok());

    queue.send_down.store(true, Ordering::SeqCst);
    let _second = feed.publish(Unit::new("b", "y"));
    settle_tasks().await;
    pass(Duration::from_millis(200)).await;
    let mut expected = seven_steps();
    expected.extend([Step(5000), Any, Step(200)]);
    assert_gaps(&queue.sends_at, &expected);
}

/// Fails the fail call of the first of two units on a clocked feed seven
/// times, steps the clock through each retry, and returns the feed, its
/// queue and clock, the second unit, and the unit's deadline, the instant
/// of the fail, and each retry's wait.
async fn seven_failed_settles() -> (
    SqsFeed,
    Arc<ScriptedQueue>,
    Arc<IoTestClock>,
    Delivery,
    (Instant, Instant, Vec<Duration>),
) {
    let (feed, queue, clock) = start_clocked(MINUTE);
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("a"));
    queue.ready(Message::new("b"));
    let mut got = receive_n(&feed, &park, 2).await;
    let deadline = feed.deadline_of(got[0].receipt).unwrap();
    for _ in 0..7 {
        queue.fail_next_visibility_call(CallError::retryable("throttled"));
    }
    let t0 = clock.now();
    feed.fail(got[0].receipt, "unreadable").unwrap();
    let waits = step_through_retries(&clock, t0, &SEVEN_STEPS).await;
    until("the eighth call is sent", || queue.visibility().len() == 8).await;
    let second = got.remove(1);
    (feed, queue, clock, second, (deadline, t0, waits))
}

/// Pins the settle retry schedule on the feed's clock: a failing fail call
/// waits 200 ms, doubling to 5 s, each wait shortened by at most its jitter
/// and each retry bounded by the time left, and the next batch starts again
/// from 200 ms.
#[tokio::test(start_paused = true)]
async fn a_failing_settle_call_backs_off_from_200ms_to_5s_on_the_injected_clock() {
    let (feed, queue, clock, second, (deadline, t0, waits)) = seven_failed_settles().await;
    let mut at = t0;
    let mut within = vec![Some(deadline - t0)];
    for &wait in &waits {
        at += wait;
        within.push(Some(deadline - at));
    }
    assert_eq!(queue.visibility_within(), within);

    queue.fail_next_visibility_call(CallError::retryable("throttled"));
    let t1 = clock.now();
    feed.fail(second.receipt, "unreadable").unwrap();
    retry_deadline(&clock, t1, FIRST_STEP).await;
}

/// Two feeds whose receives fail at the same instants retry them apart.
/// With no jitter, or one seed for every copy of the schedule, their gaps
/// match.
#[tokio::test(start_paused = true)]
async fn two_feeds_retry_their_receives_apart() {
    let ((_a, first), (_b, second)) =
        tokio::join!(seven_failed_receives(), seven_failed_receives());
    assert_gaps(&first.receives_at, &seven_steps());
    assert_ne!(
        gaps(&first.receives_at),
        gaps(&second.receives_at),
        "two feeds drew alike"
    );
}

/// Two feeds whose sends fail at the same instants send again apart.
#[tokio::test(start_paused = true)]
async fn two_feeds_retry_their_sends_apart() {
    let ((_a, first, _), (_b, second, _)) =
        tokio::join!(seven_failed_sends(), seven_failed_sends());
    assert_gaps(&first.sends_at, &seven_steps());
    assert_ne!(
        gaps(&first.sends_at),
        gaps(&second.sends_at),
        "two feeds drew alike"
    );
}

/// Two feeds whose fail calls fail retry them apart.
#[tokio::test(start_paused = true)]
async fn two_feeds_retry_their_settles_apart() {
    let (.., (_, _, first)) = seven_failed_settles().await;
    let (.., (_, _, second)) = seven_failed_settles().await;
    assert_ne!(first, second, "two feeds drew alike");
}

/// Pins that a settle retry is given up by the step it would wait. With
/// 479 ms left, a second wait of at least 320 ms after a first of at most
/// 200 ms reaches the deadline whatever the draws. With 601 ms left, the two
/// waits of at most 600 ms never do.
#[tokio::test(start_paused = true)]
async fn a_second_settle_retry_is_given_up_by_its_doubled_step() {
    let ms = Duration::from_millis;
    for (left, sent) in [(ms(479), 2), (ms(601), 3)] {
        let (feed, queue, clock) = start_clocked(MINUTE);
        let (waker, park) = wake_channel();
        feed.set_waker(waker);
        queue.ready(Message::new("u"));
        let d = receive_n(&feed, &park, 1).await.remove(0);
        let deadline = feed.deadline_of(d.receipt).unwrap();
        // The fail takes the unit before the tick due on this jump runs.
        clock.advance(deadline - left - clock.now());
        queue.fail_next_visibility_call(CallError::retryable("throttled"));
        queue.fail_next_visibility_call(CallError::retryable("throttled"));
        feed.fail(d.receipt, "unreadable").unwrap();
        until("the fail is sent", || queue.visibility().len() == 1).await;
        settle_tasks().await;
        clock.advance(ms(200));
        until("the fail is retried", || queue.visibility().len() == 2).await;
        settle_tasks().await;
        clock.advance(ms(400));
        settle_tasks().await;
        assert_eq!(queue.visibility().len(), sent, "{left:?} left");
    }
}

/// Pins when a settle retry is given up: at or past its limit, and when the
/// delay would pass the end of the `Instant` range.
#[test]
fn a_settle_retry_past_the_instant_range_is_given_up() {
    let ms = Duration::from_millis;
    let now = IoTestClock::frozen().now();
    assert_eq!(retry_at(now, Duration::MAX, now + ms(1000)), None);
    assert_eq!(retry_at(now, ms(200), now + ms(200)), None);
    assert_eq!(retry_at(now, ms(200), now + ms(201)), Some(now + ms(200)));
}
