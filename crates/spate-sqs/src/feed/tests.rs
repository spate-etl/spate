#![expect(
    clippy::disallowed_methods,
    reason = "a test task ends when the test's runtime drops"
)]

use super::*;
use crate::queue::{BatchOutcome, BoxFuture};
use crate::scripted::{Failure, Message, ScriptedQueue};
use spate_core::backoff::DEFAULT_JITTER;
use spate_core::clock::tokio::{SystemClock, TestClock as IoTestClock};
use spate_core::error::{chain, find_source};
use spate_core::feed::{FeedPark, wake_channel};
use spate_core::metrics::{FeedOp, Meter, MetricRole};
use std::sync::atomic::{AtomicBool, Ordering};

mod close;
mod connect;
mod depth;
mod hand_back;
mod metrics;
mod receive;
mod renewal;
mod retries;
mod settle;

const MINUTE: Duration = Duration::from_secs(60);
const QUEUE_URL: &str = "https://sqs.eu-west-2.amazonaws.com/111122223333/jobs";
const DEAD_URL: &str = "https://sqs.eu-west-2.amazonaws.com/111122223333/jobs-dlq";

fn config(visibility: Duration) -> SqsFeedConfig {
    let mut config = SqsFeedConfig::new(QUEUE_URL);
    config.visibility = visibility;
    config
}

fn start(visibility: Duration) -> (SqsFeed, Arc<ScriptedQueue>) {
    let queue = Arc::new(ScriptedQueue::default());
    let feed = SqsFeed::start(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::clone(&queue) as Arc<dyn startup::QueueAttributes>,
        DEAD_URL.to_owned(),
        &config(visibility),
        &tokio::runtime::Handle::current(),
    );
    (feed, queue)
}

/// [`start`] with every deadline in the feed on `clock`.
fn start_on_clock(visibility: Duration, clock: &Arc<IoTestClock>) -> (SqsFeed, Arc<ScriptedQueue>) {
    let queue = Arc::new(ScriptedQueue::default());
    let feed = SqsFeed::start_on_clock(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::clone(&queue) as Arc<dyn startup::QueueAttributes>,
        DEAD_URL.to_owned(),
        &config(visibility),
        &tokio::runtime::Handle::current(),
        Arc::clone(clock) as SharedClock,
    );
    (feed, queue)
}

/// [`start`] on a test clock frozen at the runtime's current instant.
fn start_clocked(visibility: Duration) -> (SqsFeed, Arc<ScriptedQueue>, Arc<IoTestClock>) {
    let clock = IoTestClock::frozen();
    let (feed, queue) = start_on_clock(visibility, &clock);
    (feed, queue, clock)
}

/// Yield to the feed's tasks until `cond` holds. Never moves tokio time.
async fn until(what: &str, cond: impl FnMut() -> bool) {
    spate_test::yield_until(spate_test::HANG, what, cond).await;
}

/// Let the feed's tasks run every step they can without time moving.
async fn settle_tasks() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

/// Ask for `n` units, wait until they are buffered, and take them.
async fn receive_n(feed: &SqsFeed, park: &FeedPark, n: usize) -> Vec<Delivery> {
    assert!(feed.receive(n).unwrap().is_empty(), "nothing buffered yet");
    until("the units are buffered", || feed.buffered() == n).await;
    assert!(park.park(Duration::ZERO), "buffering woke the reader");
    let got = feed.receive(n).unwrap();
    assert_eq!(got.len(), n);
    got
}

fn failure(index: usize, code: &str) -> Failure {
    Failure {
        index,
        code: code.to_owned(),
        message: "scripted".to_owned(),
        sender_fault: true,
    }
}

/// A [`ScriptedQueue`] whose whole calls can be failed until a flag is
/// cleared, whose visibility calls can be held unanswered, and which records
/// when each receive, send, fail and delete was sent.
#[derive(Debug, Default)]
struct Gated {
    inner: ScriptedQueue,
    /// Fail every `ReceiveMessage` as Retryable.
    receive_down: AtomicBool,
    /// Fail every `SendMessageBatch` as Retryable.
    send_down: AtomicBool,
    /// Fail every `DeleteMessageBatch` as Retryable.
    delete_down: AtomicBool,
    /// Fail every `DeleteMessageBatch` as Fatal.
    delete_fatal: AtomicBool,
    /// Hold each `ChangeMessageVisibilityBatch`, once recorded, until
    /// [`release_visibility`](Gated::release_visibility), or until its
    /// `within` passes, when it fails as Retryable as an SDK timeout does.
    visibility_held: AtomicBool,
    release: Notify,
    /// Hold each `DeleteMessageBatch` under the rule of `visibility_held`,
    /// until [`release_deletes`](Gated::release_deletes).
    deletes_held: AtomicBool,
    deletes_release: Notify,
    receives_at: Mutex<Vec<Instant>>,
    sends_at: Mutex<Vec<Instant>>,
    visibility_at: Mutex<Vec<Instant>>,
    deletes_at: Mutex<Vec<Instant>>,
    /// Stamps calls and bounds held ones on this clock when set, and on
    /// tokio time otherwise.
    clock: Option<SharedClock>,
}

impl Gated {
    fn hold_visibility(&self) {
        self.visibility_held.store(true, Ordering::SeqCst);
    }

    /// Answer every held call, and hold no later one.
    fn release_visibility(&self) {
        self.visibility_held.store(false, Ordering::SeqCst);
        self.release.notify_waiters();
    }

    fn hold_deletes(&self) {
        self.deletes_held.store(true, Ordering::SeqCst);
    }

    /// Answer every held delete call, and hold no later one.
    fn release_deletes(&self) {
        self.deletes_held.store(false, Ordering::SeqCst);
        self.deletes_release.notify_waiters();
    }

    fn now(&self) -> Instant {
        self.clock
            .as_ref()
            .map_or_else(|| SystemClock.now(), |clock| clock.now())
    }

    /// Wait for `release`, failing Retryable as an SDK timeout does once
    /// `within` passes.
    async fn hold(&self, release: &Notify, within: Option<Duration>) -> Result<(), CallError> {
        let release = release.notified();
        let Some(within) = within else {
            release.await;
            return Ok(());
        };
        let released = match &self.clock {
            Some(clock) => before(&**clock, clock.now() + within, release)
                .await
                .is_some(),
            None => tokio::time::timeout(within, release).await.is_ok(),
        };
        if released {
            Ok(())
        } else {
            Err(CallError::retryable("operation timeout"))
        }
    }
}

impl Queue for Gated {
    fn receive(&self, r: ReceiveRequest) -> BoxFuture<'_, Result<Vec<Received>, CallError>> {
        self.receives_at.lock().unwrap().push(self.now());
        if self.receive_down.load(Ordering::SeqCst) {
            return Box::pin(async { Err(CallError::retryable("ThrottlingException")) });
        }
        self.inner.receive(r)
    }

    fn send_batch(&self, e: Vec<SendEntry>) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        self.sends_at.lock().unwrap().push(self.now());
        if self.send_down.load(Ordering::SeqCst) {
            return Box::pin(async { Err(CallError::retryable("KMS.ThrottlingException")) });
        }
        self.inner.send_batch(e)
    }

    fn change_visibility_batch(
        &self,
        e: Vec<VisibilityEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        self.visibility_at.lock().unwrap().push(self.now());
        let held = self.visibility_held.load(Ordering::SeqCst);
        let call = self.inner.change_visibility_batch(e, within);
        Box::pin(async move {
            let outcome = call.await;
            if held {
                self.hold(&self.release, within).await?;
            }
            outcome
        })
    }

    fn delete_batch(
        &self,
        e: Vec<DeleteEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        self.deletes_at.lock().unwrap().push(self.now());
        if self.delete_fatal.load(Ordering::SeqCst) {
            return Box::pin(async { Err(CallError::fatal("AccessDenied")) });
        }
        if self.delete_down.load(Ordering::SeqCst) {
            return Box::pin(async { Err(CallError::retryable("InternalError")) });
        }
        let held = self.deletes_held.load(Ordering::SeqCst);
        let call = self.inner.delete_batch(e, within);
        Box::pin(async move {
            let outcome = call.await;
            if held {
                self.hold(&self.deletes_release, within).await?;
            }
            outcome
        })
    }
}

fn start_gated(visibility: Duration) -> (SqsFeed, Arc<Gated>) {
    let queue = Arc::new(Gated::default());
    let feed = SqsFeed::start(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::new(ScriptedQueue::default()),
        DEAD_URL.to_owned(),
        &config(visibility),
        &tokio::runtime::Handle::current(),
    );
    (feed, queue)
}

/// [`start_gated`] with every deadline in the feed and in the [`Gated`]
/// double on a frozen test clock.
fn start_gated_clocked(visibility: Duration) -> (SqsFeed, Arc<Gated>, Arc<IoTestClock>) {
    let clock = IoTestClock::frozen();
    let queue = Arc::new(Gated {
        clock: Some(Arc::clone(&clock) as SharedClock),
        ..Gated::default()
    });
    let feed = SqsFeed::start_on_clock(
        Arc::clone(&queue) as Arc<dyn Queue>,
        Arc::new(ScriptedQueue::default()),
        DEAD_URL.to_owned(),
        &config(visibility),
        &tokio::runtime::Handle::current(),
        Arc::clone(&clock) as SharedClock,
    );
    (feed, queue, clock)
}

/// Moves tokio time in 100 ms steps, so each renewal tick runs at its own
/// instant.
async fn step(d: Duration) {
    let n = d.as_millis() / 100;
    for _ in 0..n {
        tokio::time::advance(Duration::from_millis(100)).await;
        settle_tasks().await;
    }
}

/// Renew each of `receipts` every 100 ms for `d`, asserting every renew is
/// accepted.
async fn renew_through(feed: &SqsFeed, receipts: &[Receipt], d: Duration, what: &str) {
    let start = SystemClock.now();
    for _ in 0..d.as_millis() / 100 {
        for &receipt in receipts {
            assert_eq!(
                feed.renew(receipt).map_err(|e| e.kind()),
                Ok(()),
                "{what}: the unit lapsed {:?} in, renewed every 100 ms",
                SystemClock.now() - start
            );
        }
        step(Duration::from_millis(100)).await;
    }
}

/// Buffer one unit about 19.5 s into a feed at a one-minute visibility, and
/// hand it out at about 59.5 s, one renewal period from its deadline and
/// just before the tick near 60 s.
async fn hand_out_one_period_from_its_deadline(feed: &SqsFeed, queue: &ScriptedQueue) -> Delivery {
    let (waker, _park) = wake_channel();
    feed.set_waker(waker);
    settle_tasks().await;
    step(Duration::from_millis(19_500)).await;
    queue.ready(Message::new("u"));
    assert!(feed.receive(1).unwrap().is_empty());
    until("buffered", || feed.buffered() == 1).await;
    step(Duration::from_secs(40)).await;
    let mut got = feed.receive(1).unwrap();
    assert_eq!(
        got.len(),
        1,
        "a unit one period from its deadline is handed out"
    );
    got.remove(0)
}

/// Buffer `taken` and `waiting`, and hand out `taken` (handle `h0`), leaving
/// `waiting` (handle `h1`) buffered.
async fn one_taken_one_buffered(feed: &SqsFeed, queue: &ScriptedQueue) -> Delivery {
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    queue.ready(Message::new("taken"));
    queue.ready(Message::new("waiting"));
    assert!(feed.receive(2).unwrap().is_empty());
    until("both units are buffered", || feed.buffered() == 2).await;
    assert!(park.park(Duration::ZERO));
    feed.receive(1).unwrap().remove(0)
}

/// Read `of` through the feed and wait for the answer.
async fn depth(feed: &SqsFeed, of: DepthOf) -> Result<Depth, FeedError> {
    let mut reading = feed.read_depth(of).expect("the SQS feed reports depth");
    let mut outcome = None;
    until("the depth read settles", || {
        outcome = reading.try_outcome();
        outcome.is_some()
    })
    .await;
    outcome.unwrap()
}

/// The handles of the entries set visible at once, in call order.
fn handed_back(calls: &[Vec<VisibilityEntry>]) -> Vec<String> {
    calls
        .iter()
        .flatten()
        .filter(|e| e.seconds == 0)
        .map(|e| e.handle.clone())
        .collect()
}

/// The handles of the entries extended, in call order.
fn extended(calls: &[Vec<VisibilityEntry>]) -> Vec<String> {
    calls
        .iter()
        .flatten()
        .filter(|e| e.seconds > 0)
        .map(|e| e.handle.clone())
        .collect()
}

/// Run `f` on a thread of its own, as a pipeline thread calls the feed. The
/// runtime runs nothing until it returns.
fn off_runtime<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|s| s.spawn(f).join().unwrap())
}

const DROPPED: &str = "spate_sqs_feed_fails_dropped_total";
const RETRIES: &str = "spate_sqs_feed_retries_total";

/// The `Meter` the runtime hands the SQS feed of `pipeline`, so its families
/// render under their production names (`spate_sqs_feed_*`).
fn meter(pipeline: &str) -> Meter {
    Meter::runtime_scope("sqs", MetricRole::Feed, pipeline.to_owned(), "feed")
        .expect("`sqs` scopes a family")
}

fn on_paused_runtime(f: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(f);
}

/// Run `scenario` on a paused runtime under a recorder of its own, given the
/// `Meter` of a pipeline no other test uses, and return the exposition.
fn counted<F: Future<Output = ()>>(scenario: impl FnOnce(Meter) -> F) -> String {
    let meter = meter(&spate_test::unique_name("sqs-feed"));
    spate_test::render_metrics(|| on_paused_runtime(scenario(meter)))
}

/// The one sample of `name` with `labels`.
fn sample(rendered: &str, name: &str, labels: &[(&str, &str)]) -> f64 {
    spate_test::metric_value(rendered, name, labels)
        .unwrap_or_else(|| panic!("no {name} sample with {labels:?} in:\n{rendered}"))
}

/// `retries_total` for each value of `op`, in [`FeedOp::ALL`] order.
fn retries(rendered: &str) -> Vec<f64> {
    FeedOp::ALL
        .iter()
        .map(|op| sample(rendered, RETRIES, &[("op", op.label())]))
        .collect()
}

/// Hold three units, renew them, and run the tick that extends them with
/// `failures` scripted for its call. Returns the receipts and when the tick
/// ran.
async fn extend_three(
    feed: &SqsFeed,
    queue: &ScriptedQueue,
    failures: Vec<Failure>,
) -> (Vec<Receipt>, Instant) {
    let (waker, park) = wake_channel();
    feed.set_waker(waker);
    for i in 0..3 {
        queue.ready(Message::new(&format!("u{i}")));
    }
    let receipts: Vec<Receipt> = receive_n(feed, &park, 3)
        .await
        .iter()
        .map(|d| d.receipt)
        .collect();
    for r in &receipts {
        feed.renew(*r).unwrap();
    }
    queue.fail_next_visibility(failures);
    tokio::time::advance(Duration::from_secs(20)).await;
    let ticked = SystemClock.now();
    until("the tick extends the units", || {
        queue.visibility().len() == 1
    })
    .await;
    settle_tasks().await;
    (receipts, ticked)
}

/// The first step of [`CALL_BACKOFF`]. Its first jittered wait is never
/// longer.
const FIRST_STEP: Duration = Duration::from_millis(200);

/// Whether `delay` lies in the jitter window of `step`. The floor gives a
/// nanosecond to the `f64` arithmetic the draw is made in.
fn within_step(delay: Duration, step: Duration) -> bool {
    let floor = step.mul_f64(1.0 - DEFAULT_JITTER) - Duration::from_nanos(1);
    floor <= delay && delay <= step
}

/// The one deadline armed on `clock` in the jitter window of a `step` wait
/// from `from`, once it is armed.
async fn retry_deadline(clock: &IoTestClock, from: Instant, step: Duration) -> Instant {
    let armed = || {
        clock
            .slept_until()
            .into_iter()
            .filter(|&at| at > from && within_step(at - from, step))
            .collect::<Vec<_>>()
    };
    until("the retry waits on the clock", || !armed().is_empty()).await;
    let armed = armed();
    assert_eq!(armed.len(), 1, "{armed:?}");
    armed[0]
}

fn cut(value: &str) -> String {
    cut_to(value, REPLY_TEXT_MAX_CHARS)
}

/// The value of `field` in a logged line, as one whitespace-separated token.
fn field_of<'l>(line: &'l str, field: &str) -> &'l str {
    let marker = format!("{field}=");
    line.split_whitespace()
        .find_map(|token| token.strip_prefix(marker.as_str()))
        .unwrap_or_else(|| panic!("no {field} in {line}"))
}
