//! [`SqsFeed`]: the work feed over one SQS standard queue.
//!
//! Four tasks on the I/O runtime do the queue's I/O. The receive task long
//! polls while the reader wants more units than are buffered. The renewal
//! task sends each hand-back as it is queued, spending at most one renewal
//! period at a time on them, and extends, every third of the visibility
//! period, each unit handed out or renewed since the last extension, and
//! each unit still buffered when the reader has called the feed since then;
//! from a stop until the close, it extends every unit handed out. The settle
//! task sends deletes and fails, and the publish task sends publishes, each
//! in batches of up to ten. A close adds a task that settles its
//! confirmation. The [`Feed`] methods only lock the shared state, change it
//! and signal a task or spawn one, so none of them waits (INV-2).
//!
//! # The 12-hour hold
//!
//! SQS keeps a message hidden for at most 12 hours from the receive that
//! issued its receipt handle. The feed counts that hold from the moment each
//! receive's reply arrives, less 30 seconds, and clamps every deadline and
//! extension to it. A unit whose deadline is less than one renewal period
//! away when the reader asks for it is dropped unseen and returns to the
//! queue at that deadline. A buffered unit whose extension SQS refused,
//! because its receipt no longer holds the message, is dropped unseen too.

use crate::client;
use crate::config::{COMPONENT, COMPONENT_TYPE, SqsFeedConfig};
use crate::error::CallError;
use crate::metrics::{Refusal, SqsFeedMetrics};
use crate::queue::{
    BatchOutcome, DeleteEntry, Queue, ReceiveRequest, Received, SendEntry, UNIT_ATTRIBUTE,
    VisibilityEntry,
};
use crate::startup::{self, COUNT_ATTRIBUTES, QueueAttributes, counts};
use crate::store::SqsStoreConfig;
use spate_core::backoff::{Backoff, DEFAULT_JITTER};
use spate_core::clock::tokio::{Clock, SharedClock, SystemClock, before};
use spate_core::clock::{SyncClock, deadline_after};
use spate_core::config::{ConfigError, FeedSection, SectionPath, redact};
use spate_core::error::ErrorClass;
use spate_core::error::{ConnectError, REPLY_TEXT_MAX_CHARS, cut_to};
use spate_core::feed::{
    Confirmation, Confirmer, Delivery, Depth, DepthOf, DepthReading, Feed, FeedError,
    FeedErrorKind, FeedMetricsCtx, FeedWaker, ReaderSignal, Receipt, Unit, confirmation,
    depth_reading,
};
use spate_core::hash::FastMap;
use spate_core::metrics::FeedOp;
use spate_core::task::{self, BoundError, TaskHandle, ThreadBound};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// How long SQS keeps a message hidden, counted from the receive that issued
/// its receipt handle.
pub(crate) const HOLD: Duration = Duration::from_secs(12 * 60 * 60);

/// Taken off the hold for the time between SQS issuing a receipt handle and
/// the reply reaching this host.
pub(crate) const MARGIN: Duration = Duration::from_secs(30);

/// Entries per batch call.
const BATCH_ENTRIES: usize = 10;

/// The most a message, or a whole `SendMessageBatch`, may carry.
pub(crate) const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

/// The longest long-poll wait SQS accepts.
const MAX_WAIT_SECONDS: u64 = 20;

/// The most an extension sent during a stop may take, retries included. A
/// hand-back of a unit queues behind the extension call in flight, so this
/// bounds how long it waits.
const STOP_EXTENSION_BOUND: Duration = Duration::from_secs(1);

/// How long after its last hand-back a close waits for a receive in flight.
/// SQS answers a long poll as soon as a message is visible, so a receive
/// that takes a unit just handed back has answered by then, and the feed
/// hands that unit back again. Counted on [`State::close_clock`] if a test
/// set one.
const RECEIVE_GRACE: Duration = Duration::from_secs(1);

/// The retry schedule of a receive, settle or publish call that fails
/// transiently: 200 ms doubling to 5 s, each wait shortened at random by up
/// to [`DEFAULT_JITTER`] of it. Each loop's copy seeds its own jitter, so
/// feeds and replicas that fail together retry apart.
const CALL_BACKOFF: Backoff = Backoff::new(Duration::from_millis(200), Duration::from_secs(5))
    .with_jitter(DEFAULT_JITTER)
    .with_fresh_seed();

/// A renewal tick seen later than this past its due time schedules the next
/// a period after it was seen, so a long pass does not leave a burst of
/// ticks behind it.
const LATE_TICK: Duration = Duration::from_millis(5);

/// How long [`SqsFeed::connect`] may take, every step included.
const CONNECT_BOUND: Duration = Duration::from_secs(30);

/// `connect` under [`CONNECT_BOUND`] on `clock`. Past the bound, an
/// [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) naming the step `step` holds, and an
/// `Unavailable` also holds when the bound's thread cannot be started.
///
/// The bound is timed by a [`ThreadBound`], so it fires on a runtime whose
/// timer nothing drives, as under `Handle::block_on` on a current-thread
/// runtime.
async fn bounded<T>(
    step: &Mutex<&'static str>,
    clock: SyncClock,
    connect: impl Future<Output = Result<T, ConnectError>>,
) -> Result<T, ConnectError> {
    ThreadBound::new("spate-sqs-connect-bound", CONNECT_BOUND)
        .with_clock(clock)
        .run(connect)
        .await
        .unwrap_or_else(|stopped| {
            Err(ConnectError::unavailable(
                COMPONENT,
                match stopped {
                    BoundError::Elapsed => {
                        let step = *step.lock().unwrap_or_else(PoisonError::into_inner);
                        format!("connecting took longer than {CONNECT_BOUND:?}, while {step}")
                    }
                    other => other.to_string(),
                },
            ))
        })
}

/// The long-poll wait for `visibility`: at most a third of it, so a message
/// that arrives at the end of a poll still has two renewal periods left.
pub(crate) fn wait_seconds(visibility: Duration) -> i32 {
    // At most 20, so the cast cannot truncate.
    (visibility.as_secs() / 3).min(MAX_WAIT_SECONDS) as i32
}

/// When the hold of a message ends, for a receive whose reply arrived at
/// `received_at`.
pub(crate) fn hold_end(received_at: Instant) -> Instant {
    received_at + HOLD - MARGIN
}

/// The extension to send at `now` for a unit whose hold ends at `hold_end`:
/// the visibility period, or the time left if that is shorter, in whole
/// seconds. `None` when under a second is left.
pub(crate) fn extension(visibility: Duration, hold_end: Instant, now: Instant) -> Option<Duration> {
    let left = hold_end.saturating_duration_since(now);
    let ext = Duration::from_secs(visibility.min(left).as_secs());
    (ext >= Duration::from_secs(1)).then_some(ext)
}

/// A number of seconds a queue reports, or `unreported`, for the connect log
/// line.
fn unreported(seconds: Option<u64>) -> String {
    seconds.map_or_else(|| "unreported".to_owned(), |s| s.to_string())
}

/// Log what the startup checks read, once the feed is connected. The queue
/// and dead-letter queue ARNs are cut to [`REPLY_TEXT_MAX_CHARS`] characters,
/// since SQS sent them.
fn log_connected(config: &SqsFeedConfig, checked: &startup::Checked) {
    tracing::info!(
        queue = %cut_to(&checked.arn, REPLY_TEXT_MAX_CHARS),
        visibility = ?config.visibility,
        queue_visibility_timeout = %unreported(checked.visibility_timeout),
        retention_seconds = %unreported(checked.retention),
        max_receive_count = checked.max_receive_count,
        dead_letter_queue = %cut_to(&checked.dead_letter_arn, REPLY_TEXT_MAX_CHARS),
        dead_letter_retention_seconds = %unreported(checked.dead_letter_retention),
        visible = checked.counts.visible,
        delayed = checked.counts.delayed,
        in_flight = checked.counts.not_visible,
        dead_letter_visible = checked.dead_letter_counts.visible,
        dead_letter_delayed = checked.dead_letter_counts.delayed,
        dead_letter_in_flight = checked.dead_letter_counts.not_visible,
        "the SQS feed is connected"
    );
}

/// Whether SQS accepts `c` in a message body or attribute value.
fn sqs_legal(c: char) -> bool {
    matches!(
        c,
        '\u{9}' | '\u{A}' | '\u{D}' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..
    )
}

/// The message a unit is sent as, and its size as SQS counts it, or why SQS
/// would refuse it.
fn message_of(unit: &Unit) -> Result<(String, usize), String> {
    let body = std::str::from_utf8(&unit.body)
        .map_err(|_| "the unit's body is not UTF-8, and an SQS message body is text".to_owned())?;
    if body.is_empty() {
        return Err("the unit's body is empty, and SQS needs at least one character".to_owned());
    }
    if let Some(c) = body.chars().find(|c| !sqs_legal(*c)) {
        return Err(format!(
            "the unit's body holds {c:?}, which SQS does not accept"
        ));
    }
    if let Some(c) = unit.id.chars().find(|c| !sqs_legal(*c)) {
        return Err(format!(
            "the unit's id holds {c:?}, which SQS does not accept"
        ));
    }
    let attribute = if unit.id.is_empty() {
        0
    } else {
        UNIT_ATTRIBUTE.len() + "String".len() + unit.id.len()
    };
    let size = body.len() + attribute;
    if size > MAX_MESSAGE_BYTES {
        return Err(format!(
            "the unit is {size} bytes as a message, over SQS's {MAX_MESSAGE_BYTES}"
        ));
    }
    Ok((body.to_owned(), size))
}

/// One delivery the feed holds.
#[derive(Debug)]
struct Held {
    handle: String,
    /// The unit, until [`Feed::receive`] hands it out.
    unit: Option<Unit>,
    deliveries: u32,
    /// When SQS may hand the message to another reader. Never past
    /// `hold_end`.
    deadline: Instant,
    hold_end: Instant,
    /// Handed out or renewed since the last extension.
    marked: bool,
    /// SQS refused an extension: the receipt no longer holds the message.
    gone: bool,
}

/// A delete, a fail or a hand-back waiting to be sent.
#[derive(Debug)]
struct Settle {
    handle: String,
    /// The receipt's deadline. A retry past it is pointless.
    deadline: Instant,
}

/// A close under way.
#[derive(Debug)]
struct Closing {
    within: Duration,
    /// When the close gives up, on [`State::close_clock`] if a test set one
    /// and on the feed's clock otherwise. Set by the first task that reads
    /// it, since the caller of `close` may run off the runtime,
    /// where the system clock reads the OS clock in place of a paused
    /// runtime's.
    bound: Option<Instant>,
    confirmer: Option<Confirmer>,
    /// Entries given up, with no answer that SQS applied them, since the close
    /// began.
    dropped: usize,
}

/// A publish waiting to be sent.
#[derive(Debug)]
struct Publish {
    unit_id: String,
    body: String,
    size: usize,
    confirmer: Confirmer,
}

#[derive(Debug, Default)]
struct State {
    /// The reader's waker, the fatal latch, and a transient receive failure
    /// returned by the next `receive` only.
    signal: ReaderSignal,
    abandoned: bool,
    /// Units the reader asked for and did not get at its last `receive`.
    demand: usize,
    /// The reader called `receive` or `renew` since the last tick.
    reader_active: bool,
    /// Received units not yet handed out, oldest first.
    buffered: VecDeque<u64>,
    held: FastMap<u64, Held>,
    next: u64,
    deletes: Vec<Settle>,
    fails: Vec<Settle>,
    /// Deletes and fails the settle task has taken and not finished sending.
    settling: usize,
    /// The worker is stopping: nothing more is received.
    stopping: bool,
    /// Units to set visible at once, for the renewal task to send.
    hand_backs: Vec<Settle>,
    /// Hand-backs the renewal task has taken and not finished sending.
    handing_back: usize,
    /// When the last hand-back call returned.
    last_hand_back: Option<Instant>,
    /// A receive is in flight.
    receiving: bool,
    close: Option<Closing>,
    /// The clock a close's bound and receive grace count on, when a test
    /// gives one. The feed's own clock otherwise.
    close_clock: Option<SharedClock>,
    publishes: Vec<Publish>,
    /// The batch the publish task is sending, in entry order.
    sending: Vec<Publish>,
}

impl State {
    /// Stop receiving, and queue every buffered unit to be handed back.
    /// Returns how many were queued.
    fn begin_stop(&mut self) -> usize {
        self.stopping = true;
        self.demand = 0;
        let buffered = std::mem::take(&mut self.buffered);
        let before = self.hand_backs.len();
        for receipt in buffered {
            if let Some(h) = self.held.remove(&receipt)
                && !h.gone
            {
                self.hand_backs.push(Settle {
                    handle: h.handle,
                    deadline: h.deadline,
                });
            }
        }
        self.hand_backs.len() - before
    }

    /// When the close gives up, once one has begun. Call it only on the
    /// runtime.
    fn close_bound(&mut self, clock: &dyn Clock) -> Option<Instant> {
        let within = self.close.as_ref()?.within;
        let now = self.close_now(clock);
        let bound = *self
            .close
            .as_mut()?
            .bound
            .get_or_insert_with(|| deadline_after(now, within));
        Some(self.on_feed_clock(bound, clock))
    }

    /// The time on the clock a close counts on, which is `clock` unless a
    /// test gave another.
    fn close_now(&self, clock: &dyn Clock) -> Instant {
        self.close_clock
            .as_ref()
            .map_or_else(|| clock.now(), |close| close.now())
    }

    /// `at`, read on the clock a close counts on, as an instant on `clock`.
    fn on_feed_clock(&self, at: Instant, clock: &dyn Clock) -> Instant {
        match &self.close_clock {
            None => at,
            Some(close) => deadline_after(clock.now(), at.saturating_duration_since(close.now())),
        }
    }

    /// Count `n` entries given up, with no answer that SQS applied them, toward
    /// a close under way.
    fn dropped(&mut self, n: usize) {
        if let Some(close) = &mut self.close {
            close.dropped += n;
        }
    }

    /// Deletes, fails and hand-backs queued or being sent.
    fn unsent(&self) -> usize {
        self.deletes.len()
            + self.fails.len()
            + self.settling
            + self.hand_backs.len()
            + self.handing_back
    }
}

/// What the feed was built with.
#[derive(Clone, Copy, Debug)]
struct Settings {
    visibility: Duration,
    period: Duration,
    wait: i32,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    /// Signals the receive task that demand rose.
    receive: Notify,
    /// Signals the settle task that a delete or fail was queued.
    settle: Notify,
    /// Signals the publish task that a publish was queued.
    publish: Notify,
    /// Signals the renewal task that a hand-back was queued.
    hand_back: Notify,
    /// Signals a close under way that a batch was settled.
    progress: Notify,
    queue: Arc<dyn Queue>,
    /// Reads the counts a depth read reports.
    attributes: Arc<dyn QueueAttributes>,
    queue_url: String,
    dead_letter_url: String,
    settings: Settings,
    /// The clock every deadline in the feed is read and waited on. A test can
    /// count a close on [`State::close_clock`] instead.
    clock: SharedClock,
    /// The feed's own metric handles, once the runtime hands it a `Meter`.
    /// A leaf lock: taken last, and never held across an `.await`.
    metrics: Mutex<Option<SqsFeedMetrics>>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now(&self) -> Instant {
        self.clock.now()
    }

    /// Run `f` on the feed's metric handles, if it has been given any.
    fn count(&self, f: impl FnOnce(&SqsFeedMetrics)) {
        if let Some(metrics) = &*self.metrics.lock().unwrap_or_else(PoisonError::into_inner) {
            f(metrics);
        }
    }

    /// Latch a Fatal error built from `e` as the answer to every later call,
    /// reject with the latched error every publish still queued and a close
    /// under way, and wake the reader. The first latch wins and alone logs
    /// the stop. The batch being sent is rejected as Retryable: SQS may have
    /// stored it.
    fn set_fatal(&self, e: &CallError) {
        let (error, first, sending, queued, close) = {
            let mut st = self.lock();
            let (error, first) = st.signal.latch(e.feed_error(FeedErrorKind::Fatal));
            (
                error,
                first,
                std::mem::take(&mut st.sending),
                std::mem::take(&mut st.publishes),
                st.close.as_mut().and_then(|c| c.confirmer.take()),
            )
        };
        if first {
            tracing::error!(error = %spate_core::error::chain(&error), "the SQS feed stopped");
        }
        if let Some(close) = close {
            close.reject(error.clone());
        }
        let unknown = FeedError::new(
            FeedErrorKind::Retryable,
            "the feed stopped while the unit was being sent, so SQS may or may not have \
             stored it",
        )
        .with_source(error.clone());
        for p in sending {
            p.confirmer.reject(unknown.clone());
        }
        for p in queued {
            p.confirmer.reject(error.clone());
        }
    }

    fn stopped(&self) -> bool {
        let st = self.lock();
        st.signal.latched().is_some() || st.abandoned
    }
}

/// The work feed over one SQS standard queue, built from an
/// [`SqsFeedConfig`] by [`SqsFeed::connect`].
///
/// A unit is a message: its body is the message body, sent as text, and its
/// id travels in the String message attribute `spate.unit`. A delivery's
/// count is the message's `ApproximateReceiveCount`. The queue's redrive
/// policy decides when a failed unit moves to the dead-letter queue; the
/// feed never sends to it.
///
/// A stopping worker hands back the units it has not finished, each set
/// visible at once, and [`close`](Feed::close) sends the deletes and fails
/// still queued and gives up every unit still held within its bound.
/// Dropping the feed without a close stops its tasks and drops what is
/// still queued unsent, so those units return to the queue after their
/// visibility period.
pub struct SqsFeed {
    shared: Arc<Shared>,
    /// The receive, renewal, settle and publish tasks, aborted when the feed
    /// drops.
    #[cfg_attr(
        not(feature = "testing"),
        expect(dead_code, reason = "held for its drop, which aborts the tasks")
    )]
    tasks: Vec<TaskHandle<()>>,
    /// Runs each depth read.
    io: tokio::runtime::Handle,
}

impl std::fmt::Debug for SqsFeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqsFeed")
            .field("settings", &self.shared.settings)
            .finish_non_exhaustive()
    }
}

/// The config `section` holds, the `sqs` store it names, and that store's
/// position, each read and checked.
fn read_section(
    section: &FeedSection,
) -> Result<(SqsFeedConfig, SqsStoreConfig, SectionPath), ConnectError> {
    let config = SqsFeedConfig::from_section(section)?;
    let store = section.backend().store_of(COMPONENT_TYPE)?;
    Ok((
        config,
        SqsStoreConfig::from_component_config(store)?,
        store.path(),
    ))
}

impl SqsFeed {
    /// Check `config` and `store`, connect the feed `config` names through
    /// `store`, and start its tasks on `io`, the pipeline's I/O runtime.
    ///
    /// Credentials come from the store's `profile` and `role_arn`, or the AWS
    /// provider chain when neither is set. Connecting reads the queue's
    /// attributes and its dead-letter queue's once, so a missing queue, a
    /// refused credential or a refused role fails here. The whole call takes at
    /// most 30 seconds on any runtime. On a current-thread runtime, `io`
    /// moves its I/O only while another thread runs
    /// [`Runtime::block_on`](tokio::runtime::Runtime::block_on), so with no
    /// such thread the call ends [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) at that bound.
    ///
    /// # Errors
    ///
    /// [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config) for a config
    /// [`SqsFeedConfig::validate`] refuses, a `queue_url` ending in `.fifo`
    /// among them, for a store [`SqsStoreConfig::validate`] refuses, for an
    /// endpoint the AWS environment or shared config file sets in place of
    /// the store's that the store `endpoint`'s rule refuses, for an STS
    /// endpoint they set that the same rule refuses when `role_arn` is set, for no
    /// region in the store, the queue URL's host or the AWS region chain,
    /// for a `tls.root_ca` that cannot be used, and for an `https://`
    /// endpoint, or a `role_arn` with an `https://` STS endpoint, when neither
    /// the system trust store nor `tls.root_ca` holds a usable certificate. The store's errors name its keys under `sqs`, such
    /// as `sqs.region`.
    /// [`ConnectErrorKind::Refused`](spate_core::error::ConnectErrorKind::Refused) when SQS refuses the credentials, the queue or a
    /// request no retry can fix, when STS refuses the store's role with a
    /// 401 or 403, SSO refuses the profile's role with a 403 or instance
    /// metadata refuses the credentials with a 403, and for a
    /// queue the feed cannot dead-letter from: one whose ARN names
    /// a FIFO queue, one with no redrive policy or one the feed cannot read,
    /// or one whose dead-letter queue cannot be read or keeps messages no
    /// longer than the queue does. Also when the queue or its dead-letter
    /// queue does not report its message counts.
    /// [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) when SQS does not answer in time or keeps
    /// failing transiently, when no credentials load, such as for a `profile`
    /// that is missing or holds none or an STS that does not answer, and when
    /// the thread that times the 30-second bound cannot be started.
    ///
    /// # Panics
    ///
    /// When called from inside an async context, as
    /// [`Handle::block_on`](tokio::runtime::Handle::block_on) does. When
    /// `io`'s runtime was built without its timer or without its I/O driver,
    /// as the AWS SDK's calls need both.
    ///
    /// # Examples
    ///
    /// From a config built in code:
    ///
    /// ```no_run
    /// use spate_sqs::{SqsFeed, SqsFeedConfig, SqsStoreConfig};
    ///
    /// # fn run(io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let config = SqsFeedConfig::new("https://sqs.eu-west-1.amazonaws.com/123456789012/units");
    /// let feed = SqsFeed::connect(config, SqsStoreConfig::new(), io)?;
    /// # Ok(()) }
    /// ```
    pub fn connect(
        config: SqsFeedConfig,
        store: SqsStoreConfig,
        io: &tokio::runtime::Handle,
    ) -> Result<SqsFeed, ConnectError> {
        store.validate()?;
        Self::connect_with(
            config,
            &store,
            &SectionPath::unplaced(COMPONENT_TYPE),
            io,
            None,
            SyncClock::system(),
        )
    }

    /// [`connect`](Self::connect) over the pipeline's `feed:` section and
    /// the `sqs` store it names with `store:` beside `sqs:`.
    ///
    /// # Errors
    ///
    /// As [`SqsFeedConfig::from_section`] and
    /// [`SqsStoreConfig::from_component_config`], with the store's errors at
    /// its position, such as `stores.work-queue.sqs.region`, and otherwise as
    /// [`connect`](Self::connect). [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config)
    /// at `feed.store` when the section names no store, or names one that is
    /// not an `sqs` store or has not been attached, as
    /// [`ComponentConfig::store_of`](spate_core::config::ComponentConfig::store_of)
    /// gives them.
    ///
    /// # Panics
    ///
    /// As [`connect`](Self::connect).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use spate_core::config::FeedSection;
    /// use spate_sqs::SqsFeed;
    ///
    /// # fn run(section: &FeedSection, io: &tokio::runtime::Handle) -> Result<(), Box<dyn std::error::Error>> {
    /// let feed = SqsFeed::from_section(section, io)?;
    /// # Ok(()) }
    /// ```
    pub fn from_section(
        section: &FeedSection,
        io: &tokio::runtime::Handle,
    ) -> Result<SqsFeed, ConnectError> {
        let (config, store, at) = read_section(section)?;
        Self::connect_with(config, &store, &at, io, None, SyncClock::system())
    }

    /// [`connect`](Self::connect) with a static access key in place of the
    /// store's `profile` or the AWS provider chain, for tests against a local
    /// emulator.
    ///
    /// # Errors
    ///
    /// As [`connect`](Self::connect).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn connect_with_static_credentials(
        config: SqsFeedConfig,
        store: SqsStoreConfig,
        io: &tokio::runtime::Handle,
        access_key_id: &str,
        secret_access_key: &str,
    ) -> Result<SqsFeed, ConnectError> {
        store.validate()?;
        let credentials = aws_sdk_sqs::config::Credentials::new(
            access_key_id,
            secret_access_key,
            None,
            None,
            "spate-sqs-static",
        );
        Self::connect_with(
            config,
            &store,
            &SectionPath::unplaced(COMPONENT_TYPE),
            io,
            Some(aws_sdk_sqs::config::SharedCredentialsProvider::new(
                credentials,
            )),
            SyncClock::system(),
        )
    }

    /// [`connect`](Self::connect) through a checked `store` whose errors name
    /// its keys under `at`, with `credentials` in place of the store's
    /// `profile` or the provider chain when given, and the connect bound
    /// timed on `clock`.
    fn connect_with(
        config: SqsFeedConfig,
        store: &SqsStoreConfig,
        at: &SectionPath,
        io: &tokio::runtime::Handle,
        credentials: Option<aws_sdk_sqs::config::SharedCredentialsProvider>,
        clock: SyncClock,
    ) -> Result<SqsFeed, ConnectError> {
        config.validate()?;
        let step = Mutex::new("starting");
        let connect = async {
            let queue = client::sdk_queue(&config, store, at, credentials, &step).await?;
            let checked = startup::check(&queue, &config.queue_url, &step).await?;
            Ok::<_, ConnectError>((queue, checked))
        };
        let (queue, checked) = io.block_on(bounded(&step, clock, connect))?;
        log_connected(&config, &checked);
        let queue = Arc::new(queue);
        Ok(Self::start(
            Arc::clone(&queue) as Arc<dyn Queue>,
            queue,
            checked.dead_letter_url,
            &config,
            io,
        ))
    }

    /// Start the feed's tasks over `queue` on `io`, reading counts through
    /// `attributes`.
    fn start(
        queue: Arc<dyn Queue>,
        attributes: Arc<dyn QueueAttributes>,
        dead_letter_url: String,
        config: &SqsFeedConfig,
        io: &tokio::runtime::Handle,
    ) -> SqsFeed {
        Self::start_on_clock(
            queue,
            attributes,
            dead_letter_url,
            config,
            io,
            Arc::new(SystemClock),
        )
    }

    /// [`start`](Self::start), with every deadline in the feed on `clock`.
    ///
    /// A test clock drives only a feed over a test double: the SDK times its
    /// own calls on tokio time.
    fn start_on_clock(
        queue: Arc<dyn Queue>,
        attributes: Arc<dyn QueueAttributes>,
        dead_letter_url: String,
        config: &SqsFeedConfig,
        io: &tokio::runtime::Handle,
        clock: SharedClock,
    ) -> SqsFeed {
        let shared = Arc::new(Shared {
            state: Mutex::new(State::default()),
            receive: Notify::new(),
            settle: Notify::new(),
            publish: Notify::new(),
            hand_back: Notify::new(),
            progress: Notify::new(),
            queue,
            attributes,
            queue_url: config.queue_url.clone(),
            dead_letter_url,
            settings: Settings {
                visibility: config.visibility,
                period: config.renewal_period(),
                wait: wait_seconds(config.visibility),
            },
            clock,
            metrics: Mutex::new(None),
        });
        let tasks = vec![
            task::spawn_on("sqs-receive", receive_task(Arc::clone(&shared)), io),
            task::spawn_on("sqs-renewal", renewal_task(Arc::clone(&shared)), io),
            task::spawn_on("sqs-settle", settle_task(Arc::clone(&shared)), io),
            task::spawn_on("sqs-publish", publish_task(Arc::clone(&shared)), io),
        ];
        SqsFeed {
            shared,
            tasks,
            io: io.clone(),
        }
    }

    /// Count a close's bound, and its wait for a receive in flight, on
    /// `clock`, so a test keeps both out of real time's reach. Renewals,
    /// retries and the SDK's own timeouts stay on real time.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_close_clock(self, clock: SharedClock) -> Self {
        self.shared.lock().close_clock = Some(clock);
        self
    }

    /// Stop the feed as a crashed worker would: its tasks end, and buffered
    /// units and queued deletes, fails, hand-backs and publishes are dropped
    /// unsent. Held units return to the queue at their deadlines. Afterwards
    /// [`renew`](Feed::renew) and [`hand_back`](Feed::hand_back) answer `Ok`
    /// until each deadline, then [`Gone`](FeedErrorKind::Gone);
    /// [`stop_receiving`](Feed::stop_receiving) and `hand_back` send nothing;
    /// and [`close`](Feed::close) answers `None`.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn abandon(&self) {
        for task in &self.tasks {
            task.abort();
        }
        let mut st = self.shared.lock();
        st.abandoned = true;
        let buffered = std::mem::take(&mut st.buffered);
        for receipt in buffered {
            st.held.remove(&receipt);
        }
        st.deletes.clear();
        st.fails.clear();
        st.hand_backs.clear();
        st.publishes.clear();
        st.sending.clear();
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.shared.lock()
    }

    #[cfg(test)]
    fn deadline_of(&self, receipt: Receipt) -> Option<Instant> {
        self.lock().held.get(&receipt.0).map(|h| h.deadline)
    }

    #[cfg(test)]
    fn buffered(&self) -> usize {
        self.lock().buffered.len()
    }
}

fn gone(receipt: Receipt) -> FeedError {
    FeedError::gone(receipt, "SQS feed")
}

impl Feed for SqsFeed {
    fn component_type(&self) -> &str {
        COMPONENT_TYPE
    }

    /// Refuse an `attempt_cap`, since SQS counts deliveries through the
    /// queue's `maxReceiveCount`, and a `settling_window` under a minute,
    /// since the queue's counts take that long to settle.
    fn check_section(&self, section: &FeedSection) -> Result<(), ConfigError> {
        crate::config::check_section_keys(section)
    }

    fn set_waker(&self, waker: FeedWaker) {
        let mut st = self.lock();
        let ready = !st.buffered.is_empty();
        st.signal.set_waker(waker, ready);
    }

    /// Resolve the feed's `spate_sqs_feed_*` handles under `cx.meter`. A
    /// later call replaces them, and a `None` meter stops the counting. Events
    /// before the first call are not counted. The families have no partition
    /// dimension, so `cx.per_partition_detail` changes nothing.
    fn attach_metrics(&self, cx: FeedMetricsCtx) {
        let metrics = cx.meter.as_ref().map(SqsFeedMetrics::new);
        *self
            .shared
            .metrics
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = metrics;
    }

    fn receive(&self, max: usize) -> Result<Vec<Delivery>, FeedError> {
        let period = self.shared.settings.period;
        let (out, more) = {
            let mut st = self.lock();
            st.reader_active = true;
            st.signal.check()?;
            if st.abandoned {
                return Ok(Vec::new());
            }
            let now = self.shared.now();
            // A unit this close to its deadline would lapse before the next
            // renewal could keep it, and a gone one no longer holds its
            // message. A unit kept is marked when handed out, so
            // a tick before the reader's first renew still extends it.
            let State { buffered, held, .. } = &mut *st;
            buffered.retain(|receipt| {
                let keep = held.get(receipt).is_some_and(|h| {
                    !h.gone && h.deadline.saturating_duration_since(now) >= period
                });
                if !keep {
                    held.remove(receipt);
                    tracing::debug!(
                        receipt,
                        "dropping a received unit that is gone or too close to its deadline"
                    );
                }
                keep
            });
            let mut out = Vec::new();
            while out.len() < max {
                let Some(receipt) = st.buffered.pop_front() else {
                    break;
                };
                if let Some(h) = st.held.get_mut(&receipt)
                    && let Some(unit) = h.unit.take()
                {
                    h.marked = true;
                    out.push(Delivery::new(unit, Receipt(receipt), h.deliveries));
                }
            }
            st.demand = max - out.len();
            let more = st.demand > st.buffered.len();
            if !out.is_empty() && !st.buffered.is_empty() {
                st.signal.wake();
            }
            (out, more)
        };
        if more {
            self.shared.receive.notify_one();
        }
        Ok(out)
    }

    fn renew(&self, receipt: Receipt) -> Result<(), FeedError> {
        let mut st = self.lock();
        st.reader_active = true;
        if let Some(fatal) = st.signal.latched() {
            return Err(fatal.clone());
        }
        let now = self.shared.now();
        match st.held.get_mut(&receipt.0) {
            Some(h) if h.unit.is_none() && !h.gone && now < h.deadline => {
                h.marked = true;
                Ok(())
            }
            Some(h) if h.unit.is_none() => {
                st.held.remove(&receipt.0);
                Err(gone(receipt))
            }
            _ => Err(gone(receipt)),
        }
    }

    fn acknowledge(&self, receipt: Receipt) -> Result<(), FeedError> {
        {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                return Err(fatal.clone());
            }
            // A lapsed receipt is acknowledged too: the reader acknowledges
            // only after the unit's last record is committed, and a delete
            // SQS refuses changes nothing.
            match st.held.get(&receipt.0) {
                Some(h) if h.unit.is_none() => {}
                _ => return Err(gone(receipt)),
            }
            let h = st.held.remove(&receipt.0).expect("checked above");
            if st.abandoned {
                return Ok(());
            }
            st.deletes.push(Settle {
                handle: h.handle,
                deadline: h.deadline,
            });
        }
        self.shared.settle.notify_one();
        Ok(())
    }

    fn fail(&self, receipt: Receipt, reason: &str) -> Result<(), FeedError> {
        {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                return Err(fatal.clone());
            }
            let now = self.shared.now();
            match st.held.get(&receipt.0) {
                Some(h) if h.unit.is_none() => {}
                _ => return Err(gone(receipt)),
            }
            let h = st.held.remove(&receipt.0).expect("checked above");
            // The unit returns at its deadline anyway; a fail past it would
            // reach a message another reader may hold.
            if h.gone || now >= h.deadline {
                return Err(gone(receipt));
            }
            tracing::debug!(%receipt, reason, "failing a unit back to the queue");
            if st.abandoned {
                return Ok(());
            }
            st.fails.push(Settle {
                handle: h.handle,
                deadline: h.deadline,
            });
        }
        self.shared.settle.notify_one();
        Ok(())
    }

    fn publish(&self, unit: Unit) -> Confirmation {
        let (confirmer, confirmation) = confirmation();
        let (body, size) = match message_of(&unit) {
            Ok(message) => message,
            Err(reason) => {
                confirmer.reject(FeedError::new(FeedErrorKind::Refused, reason));
                return confirmation;
            }
        };
        {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                confirmer.reject(fatal.clone());
                return confirmation;
            }
            if st.abandoned {
                // The dropped confirmer reads as Retryable.
                return confirmation;
            }
            st.publishes.push(Publish {
                unit_id: unit.id,
                body,
                size,
                confirmer,
            });
        }
        self.shared.publish.notify_one();
        confirmation
    }

    fn read_depth(&self, of: DepthOf) -> Option<DepthReading> {
        let (reporter, reading) = depth_reading();
        let (url, what, unsent) = match of {
            DepthOf::DeadLetters => {
                let url = self.shared.dead_letter_url.clone();
                // The queue name comes from the redrive policy SQS reported.
                let what = format!(
                    "the dead-letter queue {}",
                    cut_to(&redact::url(&url).to_string(), REPLY_TEXT_MAX_CHARS)
                );
                (url, what, 0)
            }
            _ => {
                // `unsent` counts acknowledges and fails, so hand-backs stay
                // out.
                let unsent = {
                    let st = self.lock();
                    st.deletes.len() + st.fails.len() + st.settling
                };
                let url = self.shared.queue_url.clone();
                let what = format!("the queue {}", redact::url(&url));
                (url, what, unsent as u64)
            }
        };
        let attributes = Arc::clone(&self.shared.attributes);
        let shared = Arc::clone(&self.shared);
        // Detached: the reporter settles the reading, or reads as Retryable
        // when the runtime drops the task.
        let read = async move {
            let outcome = match attributes.attributes(&url, COUNT_ATTRIBUTES).await {
                Ok(read) => counts(&read)
                    .map(|c| {
                        let mut depth = Depth::new(what.as_str(), true);
                        depth.visible = c.visible;
                        depth.delayed = c.delayed;
                        depth.in_flight = c.not_visible;
                        depth.unsent = unsent;
                        depth
                    })
                    .map_err(|e| FeedError::new(FeedErrorKind::Fatal, format!("{e}: {what}"))),
                Err(e) => Err(FeedError::new(
                    match e.class {
                        ErrorClass::Retryable => FeedErrorKind::Retryable,
                        _ => FeedErrorKind::Fatal,
                    },
                    format!("reading the counts of {what}"),
                )
                .with_source(e)),
            };
            reporter.report(outcome);
            // The source checks a reading only when it polls, so the answer
            // ends its park.
            shared.lock().signal.wake();
        };
        task::spawn_on("sqs-depth", read, &self.io).detach();
        Some(reading)
    }

    fn hands_back(&self) -> bool {
        true
    }

    /// Receive nothing more, and set each unit received and not yet handed
    /// out visible at once. A receive already waiting runs to its reply,
    /// whose units are set visible the same way.
    fn stop_receiving(&self) {
        {
            let mut st = self.lock();
            if st.signal.latched().is_some() || st.stopping {
                return;
            }
            let buffered = st.begin_stop();
            tracing::info!(
                buffered,
                "the SQS feed stopped receiving; handing back the units it had not handed out"
            );
        }
        self.shared.hand_back.notify_one();
    }

    /// Set a held unit visible at once. The unit has used one receive
    /// toward the queue's `maxReceiveCount`.
    ///
    /// # Errors
    ///
    /// The feed's [`Fatal`](FeedErrorKind::Fatal) error once it has stopped,
    /// and [`Gone`](FeedErrorKind::Gone) for a receipt not held, gone or
    /// past its deadline. Never [`Retryable`](FeedErrorKind::Retryable).
    fn hand_back(&self, receipt: Receipt) -> Result<(), FeedError> {
        {
            let mut st = self.lock();
            if let Some(fatal) = st.signal.latched() {
                return Err(fatal.clone());
            }
            let now = self.shared.now();
            match st.held.get(&receipt.0) {
                Some(h) if h.unit.is_none() => {}
                _ => return Err(gone(receipt)),
            }
            let h = st.held.remove(&receipt.0).expect("checked above");
            // Past its deadline the message is visible already, and a
            // visibility change could reach another reader's receive.
            if h.gone || now >= h.deadline {
                return Err(gone(receipt));
            }
            tracing::debug!(%receipt, "handing back a unit");
            if st.abandoned {
                return Ok(());
            }
            st.hand_backs.push(Settle {
                handle: h.handle,
                deadline: h.deadline,
            });
        }
        self.shared.hand_back.notify_one();
        Ok(())
    }

    /// Stop receiving if no stop came first, send the deletes and fails
    /// still queued, and set every unit still held or buffered visible at
    /// once, all within `within`, at most a year. With a receive in flight
    /// that may take a unit just handed back, it waits up to a second after
    /// the last hand-back for that receive, and hands back what it took. The
    /// confirmation is rejected when an entry was given up unconfirmed, and
    /// with the feed's Fatal error once it has stopped. `None` after the
    /// test-only `abandon`.
    fn close(&self, within: Duration) -> Option<Confirmation> {
        let (confirmer, confirmation) = confirmation();
        {
            let mut st = self.lock();
            if st.abandoned {
                return None;
            }
            if let Some(fatal) = st.signal.latched() {
                confirmer.reject(fatal.clone());
                return Some(confirmation);
            }
            if !st.stopping {
                st.begin_stop();
            }
            let held = std::mem::take(&mut st.held);
            for h in held.into_values().filter(|h| !h.gone) {
                st.hand_backs.push(Settle {
                    handle: h.handle,
                    deadline: h.deadline,
                });
            }
            if st.unsent() == 0 && !(st.receiving && st.last_hand_back.is_some()) {
                confirmer.confirm();
                return Some(confirmation);
            }
            st.close = Some(Closing {
                within,
                bound: None,
                confirmer: Some(confirmer),
                dropped: 0,
            });
        }
        // Detached: it ends at the bound at the latest.
        task::spawn_on("sqs-close", close_task(Arc::clone(&self.shared)), &self.io).detach();
        self.shared.settle.notify_one();
        self.shared.hand_back.notify_one();
        Some(confirmation)
    }
}

/// Settles the close's confirmation once nothing is left to send and no
/// receive in flight may hold a unit just handed back, or at its bound.
async fn close_task(shared: Arc<Shared>) {
    loop {
        let Some(bound) = shared.lock().close_bound(&*shared.clock) else {
            return;
        };
        // Made before the state is read, so a batch settled in between
        // still ends the wait.
        let progress = shared.progress.notified();
        let wake_at = {
            // A Fatal settles the close itself, and leaves this task to end
            // at the bound with no confirmer to settle.
            let mut st = shared.lock();
            let now = shared.now();
            let unsent = st.unsent();
            let grace = st
                .last_hand_back
                .map(|at| st.on_feed_clock(at + RECEIVE_GRACE, &*shared.clock))
                .filter(|end| st.receiving && now < *end);
            let wake_at = if now >= bound {
                None
            } else if unsent > 0 {
                Some(bound)
            } else {
                grace.map(|end| end.min(bound))
            };
            let Some(at) = wake_at else {
                settle_close(&mut st, unsent, grace.is_some());
                return;
            };
            at
        };
        // A timeout ends the wait as progress does: the loop reads the state
        // again.
        let _ = before(&*shared.clock, wake_at, progress).await;
    }
}

/// Settle the close's confirmation: confirmed when every entry was applied,
/// rejected with the count when some were given up or `unsent` remain, and
/// rejected when `receiving`: a receive still in flight may hold a unit just
/// handed back.
fn settle_close(st: &mut State, unsent: usize, receiving: bool) {
    let Some(close) = st.close.as_mut() else {
        return;
    };
    let Some(confirmer) = close.confirmer.take() else {
        return;
    };
    let dropped = close.dropped;
    let reason = if unsent > 0 && dropped > 0 {
        format!(
            "the close reached its bound with {unsent} deletes, fails or hand-backs unsent \
             or unanswered and gave up {dropped} unconfirmed; those units may return after \
             their visibility period"
        )
    } else if unsent > 0 {
        format!(
            "the close reached its bound with {unsent} deletes, fails or hand-backs unsent \
             or unanswered; those units may return after their visibility period"
        )
    } else if dropped > 0 {
        format!(
            "the close gave up {dropped} of its deletes, fails and hand-backs unconfirmed; \
             those units may return after their visibility period"
        )
    } else if receiving {
        "the close reached its bound with a receive in flight; a unit it takes returns \
         after its visibility period"
            .to_owned()
    } else {
        confirmer.confirm();
        return;
    };
    confirmer.reject(FeedError::new(FeedErrorKind::Retryable, reason));
}

/// Long polls while the reader wants more units than are buffered.
async fn receive_task(shared: Arc<Shared>) {
    let settings = shared.settings;
    // At most 12 h, so the cast cannot truncate.
    let visibility = settings.visibility.as_secs() as i32;
    let mut backoff = CALL_BACKOFF;
    let mut retrying = false;
    loop {
        let want = {
            let mut st = shared.lock();
            if st.signal.latched().is_some() || st.abandoned {
                return;
            }
            let want = if st.stopping {
                0
            } else {
                st.demand.saturating_sub(st.buffered.len())
            };
            st.receiving = want > 0;
            want
        };
        if want == 0 {
            shared.receive.notified().await;
            continue;
        }
        let request = ReceiveRequest {
            // At most 10, so the cast cannot truncate.
            max: want.min(BATCH_ENTRIES) as i32,
            visibility,
            wait: settings.wait,
        };
        if std::mem::take(&mut retrying) {
            shared.count(|m| m.retried(FeedOp::Receive));
        }
        let sent_at = shared.now();
        let received = shared.queue.receive(request).await;
        // A close waits for this receive, so it ends under the same lock
        // that queues its units.
        let ended = |st: &mut State| st.receiving = false;
        match received {
            Ok(messages) if messages.is_empty() => {
                backoff.reset();
                ended(&mut shared.lock());
                shared.progress.notify_one();
            }
            Ok(messages) => {
                backoff.reset();
                let hold_end = hold_end(shared.now());
                let handed_back = {
                    let mut st = shared.lock();
                    ended(&mut st);
                    // A receive cannot be withdrawn, and a reply dropped
                    // unread still hides its messages for the visibility
                    // period, so a reply that lands once the worker stops
                    // is handed back.
                    let stopping = st.stopping;
                    for m in messages {
                        let held = held_from(m, sent_at, hold_end, settings.visibility);
                        if stopping {
                            st.hand_backs.push(Settle {
                                handle: held.handle,
                                deadline: held.deadline,
                            });
                            continue;
                        }
                        let receipt = st.next;
                        st.next += 1;
                        st.held.insert(receipt, held);
                        st.buffered.push_back(receipt);
                    }
                    if !stopping {
                        st.signal.wake();
                    }
                    stopping
                };
                if handed_back {
                    shared.hand_back.notify_one();
                }
                shared.progress.notify_one();
            }
            Err(e) if e.class != ErrorClass::Retryable => {
                shared.set_fatal(&e);
                return;
            }
            Err(e) => {
                tracing::warn!(error = %spate_core::error::chain(&e), "receiving from SQS failed; retrying");
                {
                    let mut st = shared.lock();
                    ended(&mut st);
                    st.signal.fail_soon(e.feed_error(FeedErrorKind::Retryable));
                }
                shared.progress.notify_one();
                // Tokio time: this wait only paces retries. The settle
                // retry waits on `shared.clock`, where a deadline ends it.
                tokio::time::sleep(backoff.next_delay()).await;
                retrying = true;
            }
        }
    }
}

/// A received message as the feed holds it.
fn held_from(m: Received, sent_at: Instant, hold_end: Instant, visibility: Duration) -> Held {
    let deliveries = m
        .receive_count
        .as_deref()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let id = m.unit_id.unwrap_or(m.message_id);
    Held {
        handle: m.handle,
        unit: Some(Unit::new(id, m.body.into_bytes())),
        deliveries,
        deadline: (sent_at + visibility).min(hold_end),
        hold_end,
        marked: false,
        gone: false,
    }
}

/// Sends each hand-back as it is queued, at most one renewal period at a
/// time, and a tick's extensions before its hand-backs. Every renewal
/// period, extends each held unit marked since the last tick, and each
/// buffered unit when the reader was active since the last tick; once the
/// worker stops, every held unit. A tick's batches are extended together,
/// each bounded as [`extend_chunk`] says, and a batch whose call fails with
/// a renewal period or less left is sent once more at once.
///
/// Hand-backs and extensions go out from this one task, so a unit is never
/// handed back while an extension of it is in flight from this task, and is
/// not extended after its hand-back.
async fn renewal_task(shared: Arc<Shared>) {
    let settings = shared.settings;
    // No tick at start: a unit received before the first one still has its
    // whole visibility left, and extending it would only spend a call.
    let mut due = shared.now() + settings.period;
    // Kept across hand-back turns, so a hand-back never postpones the tick.
    let mut tick = shared.clock.sleep_until(due);
    loop {
        let ticked = {
            let mut handed_back = std::pin::pin!(shared.hand_back.notified());
            std::future::poll_fn(|cx| {
                if tick.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                handed_back.as_mut().poll(cx).map(|()| false)
            })
            .await
        };
        // A tick's extensions go before the hand-backs, so a slow hand-back
        // delays them by at most the one pass already running.
        if !ticked {
            if send_hand_backs(&shared).await.is_err() {
                return;
            }
            continue;
        }
        let seen = shared.now();
        due = if seen > due + LATE_TICK {
            seen + settings.period
        } else {
            due + settings.period
        };
        tick = shared.clock.sleep_until(due);
        let now = shared.now();
        let mut due: Vec<(u64, String, Duration)> = {
            let mut st = shared.lock();
            if st.signal.latched().is_some() || st.abandoned {
                return;
            }
            // A buffered unit is extended only for a reader still polling, or
            // to retry a failed extension, so a stalled worker loses it one
            // visibility period after its last extension. A stopping worker
            // keeps every unit it holds until it acknowledges or hands it
            // back.
            let active = std::mem::take(&mut st.reader_active);
            let stopping = st.stopping;
            st.held
                .iter_mut()
                .filter(|(_, h)| !h.gone && (stopping || h.marked || (active && h.unit.is_some())))
                .filter_map(|(&receipt, h)| {
                    h.marked = false;
                    if now >= h.deadline {
                        return None;
                    }
                    extension(settings.visibility, h.hold_end, now)
                        .map(|ext| (receipt, h.handle.clone(), ext))
                })
                .collect()
        };
        due.sort_by_key(|(receipt, _, _)| *receipt);
        // The tick's chunks go out together, so a slow call takes no time
        // from the others. Hand-backs wait for every call in flight.
        // A batch sent once more goes as soon as its own call fails, since
        // its deadline does not wait for the slowest batch of the tick.
        join_all(
            due.chunks(BATCH_ENTRIES)
                .map(|chunk| {
                    let shared = &shared;
                    async move {
                        if extend_chunk(shared, chunk, true).await == Extended::Again {
                            extend_chunk(shared, chunk, false).await;
                        }
                    }
                })
                .collect(),
        )
        .await;
        // `Err` too once a call failed Fatal.
        if send_hand_backs(&shared).await.is_err() {
            return;
        }
    }
}

/// What became of one batch's extension call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Extended {
    /// Answered, failed and marked for the next tick, or failed Fatal.
    Done,
    /// Failed with one renewal period or less left, to send once more now.
    Again,
}

/// Extend one batch of up to ten held units. The call is given up after one
/// renewal period, or half the time left to the batch's earliest deadline if
/// that is shorter, so a call given up leaves the other half for one more;
/// once the worker stops, after [`STOP_EXTENSION_BOUND`]. `Again` only when
/// `once_more` is set.
async fn extend_chunk(
    shared: &Shared,
    chunk: &[(u64, String, Duration)],
    once_more: bool,
) -> Extended {
    let settings = shared.settings;
    // Re-read: a unit handed back or settled since the tick is extended no
    // more, and a stop that came in the meantime bounds the call.
    let (chunk, earliest, within) = {
        let st = shared.lock();
        let chunk: Vec<&(u64, String, Duration)> = chunk
            .iter()
            .filter(|(receipt, _, _)| st.held.contains_key(receipt))
            .collect();
        let earliest = chunk
            .iter()
            .filter_map(|(receipt, _, _)| st.held.get(receipt))
            .map(|h| h.deadline)
            .min();
        let within = if st.stopping {
            STOP_EXTENSION_BOUND
        } else {
            let left = earliest.map_or(Duration::ZERO, |d| d - shared.now());
            // At most a period, so a buffered unit keeps the period
            // `receive` asks of it.
            settings.period.min(left / 2)
        };
        (chunk, earliest, within)
    };
    let Some(earliest) = earliest else {
        return Extended::Done;
    };
    if !once_more {
        shared.count(|m| m.retried(FeedOp::Renew));
    }
    let entries = chunk
        .iter()
        .enumerate()
        .map(|(i, (_, handle, ext))| VisibilityEntry {
            id: i.to_string(),
            handle: handle.clone(),
            // At most 12 h, so the cast cannot truncate.
            seconds: ext.as_secs() as i32,
        })
        .collect();
    let sent_at = shared.now();
    match shared
        .queue
        .change_visibility_batch(entries, Some(within))
        .await
    {
        Ok(outcome) => {
            let mut st = shared.lock();
            for (i, (receipt, _, ext)) in chunk.iter().enumerate() {
                let Some(h) = st.held.get_mut(receipt) else {
                    continue;
                };
                match entry_result(&outcome, i) {
                    // `ext` was cut to the hold at the tick.
                    Some(Ok(())) => h.deadline = (sent_at + *ext).min(h.hold_end),
                    Some(Err(failure)) => {
                        let refusal = Refusal::of(&failure.code);
                        shared.count(|m| m.refused(refusal));
                        if refusal.takes_unit() {
                            h.gone = true;
                        } else {
                            // It keeps its deadline until the next tick
                            // extends it.
                            tracing::debug!(
                                code = %cut_to(&failure.code, REPLY_TEXT_MAX_CHARS),
                                "SQS refused to extend a held unit"
                            );
                        }
                    }
                    None => {}
                }
            }
            Extended::Done
        }
        Err(e) if e.class != ErrorClass::Retryable => {
            shared.set_fatal(&e);
            Extended::Done
        }
        Err(e) => {
            tracing::warn!(error = %spate_core::error::chain(&e), "extending held units failed");
            // With a period or less left, the next tick comes too late.
            // Otherwise the units are marked again, so the next tick tries
            // them with a fresh extension.
            if once_more && earliest.saturating_duration_since(shared.now()) <= settings.period {
                return Extended::Again;
            }
            let mut st = shared.lock();
            for (receipt, _, _) in &chunk {
                if let Some(h) = st.held.get_mut(receipt) {
                    h.marked = true;
                }
            }
            Extended::Done
        }
    }
}

/// Poll `futures` together on the calling task, and return their outputs in
/// order once every one is ready.
async fn join_all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut futures: Vec<_> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = futures.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut ready = true;
        for (future, output) in futures.iter_mut().zip(&mut outputs) {
            // A future is never polled again once it has answered.
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(v) => *output = Some(v),
                    Poll::Pending => ready = false,
                }
            }
        }
        if ready {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    outputs.into_iter().flatten().collect()
}

/// Send the queued hand-backs, each setting its unit visible at once, in
/// batches of up to ten. A pass is given up one renewal period after it
/// starts, each call and its retries included, or at a batch's earliest
/// deadline or a close's bound if sooner. A batch not answered by then goes
/// back to the front of the queue for the next pass; one past its deadline
/// is dropped unsent, since the unit is visible already, and so is one past
/// a close's bound.
///
/// `Err` when the feed has stopped.
async fn send_hand_backs(shared: &Shared) -> Result<(), ()> {
    let pass_end = shared.now() + shared.settings.period;
    loop {
        let chunk: Vec<Settle> = {
            let mut st = shared.lock();
            if st.signal.latched().is_some() || st.abandoned {
                return Err(());
            }
            let now = shared.now();
            st.hand_backs.retain(|s| now < s.deadline);
            if let Some(bound) = st.close_bound(&*shared.clock)
                && now >= bound
            {
                let n = std::mem::take(&mut st.hand_backs).len();
                st.dropped(n);
            }
            if now >= pass_end {
                // What is left goes after the next tick's extensions.
                return Ok(());
            }
            let n = st.hand_backs.len().min(BATCH_ENTRIES);
            st.handing_back += n;
            st.hand_backs.drain(..n).collect()
        };
        let Some(oldest) = chunk.iter().map(|s| s.deadline).min() else {
            // A close waits on what is unsent, which the drops above may
            // have emptied.
            shared.progress.notify_one();
            return Ok(());
        };
        let entries: Vec<VisibilityEntry> = chunk
            .iter()
            .enumerate()
            .map(|(i, s)| VisibilityEntry {
                id: i.to_string(),
                handle: s.handle.clone(),
                seconds: 0,
            })
            .collect();
        // The last error, for the line logged when the pass ends:
        // `settle_batch` logs none while it retries.
        let last_error: Mutex<Option<String>> = Mutex::new(None);
        // The bound wraps only the call, so the bookkeeping below still runs
        // when it elapses.
        let sent = before(
            &*shared.clock,
            pass_end,
            settle_batch(shared, Settling::HandBack, &chunk, |bound| {
                let left = until(oldest, bound)
                    .min(pass_end)
                    .saturating_duration_since(shared.now());
                let call = shared
                    .queue
                    .change_visibility_batch(entries.clone(), Some(left));
                let last_error = &last_error;
                async move {
                    let answer = call.await;
                    if let Err(e) = &answer {
                        *last_error.lock().unwrap_or_else(PoisonError::into_inner) =
                            Some(spate_core::error::chain(e));
                    }
                    answer
                }
            }),
        )
        .await;
        {
            // One lock, so a close counts the batch once.
            let mut st = shared.lock();
            st.handing_back -= chunk.len();
            st.last_hand_back = Some(st.close_now(&*shared.clock));
            match sent {
                Some(Ok(unapplied)) => st.dropped(unapplied),
                Some(Err(())) => {}
                None => {
                    let error = last_error
                        .into_inner()
                        .unwrap_or_else(PoisonError::into_inner);
                    tracing::debug!(
                        error = error.as_deref().unwrap_or("no answer"),
                        "a hand-back batch was not applied within a renewal period; sending it again"
                    );
                    st.hand_backs.splice(0..0, chunk);
                }
            }
        }
        shared.progress.notify_one();
        match sent {
            Some(Ok(_)) => {}
            Some(Err(())) => return Err(()),
            // The pass took a renewal period, so the next tick is due and
            // its hand-back pass sends the batch again.
            None => return Ok(()),
        }
    }
}

/// The earlier of `deadline` and a close's `bound`.
fn until(deadline: Instant, bound: Option<Instant>) -> Instant {
    bound.map_or(deadline, |bound| bound.min(deadline))
}

/// The instant `delay` after `now`, or `None` when that reaches `limit`.
/// An instant past the `Instant` range is past `limit`, so it gives up too.
fn retry_at(now: Instant, delay: Duration, limit: Instant) -> Option<Instant> {
    now.checked_add(delay).filter(|&at| at < limit)
}

/// The answer a batch gave entry `i`: applied, failed, or neither.
fn entry_result(
    outcome: &BatchOutcome,
    i: usize,
) -> Option<Result<(), &crate::queue::EntryFailure>> {
    let id = i.to_string();
    if outcome.successful.contains(&id) {
        return Some(Ok(()));
    }
    outcome.failed.iter().find(|f| f.id == id).map(Err)
}

/// Sends queued deletes and fails.
async fn settle_task(shared: Arc<Shared>) {
    loop {
        let (deletes, mut fails) = {
            let mut st = shared.lock();
            if st.signal.latched().is_some() || st.abandoned {
                return;
            }
            st.settling = st.deletes.len() + st.fails.len();
            (
                std::mem::take(&mut st.deletes),
                std::mem::take(&mut st.fails),
            )
        };
        if deletes.is_empty() && fails.is_empty() {
            shared.settle.notified().await;
            continue;
        }
        for chunk in deletes.chunks(BATCH_ENTRIES) {
            let bound = shared.lock().close_bound(&*shared.clock);
            if bound.is_some_and(|bound| shared.now() >= bound) {
                shared.lock().dropped(chunk.len());
                continue;
            }
            let entries: Vec<DeleteEntry> = chunk
                .iter()
                .enumerate()
                .map(|(i, s)| DeleteEntry {
                    id: i.to_string(),
                    handle: s.handle.clone(),
                })
                .collect();
            // Unbounded outside a close: a delete still applies past its
            // unit's deadline.
            let sent = settle_batch(&shared, Settling::Delete, chunk, |bound| {
                let left = bound.map(|bound| bound.saturating_duration_since(shared.now()));
                shared.queue.delete_batch(entries.clone(), left)
            });
            match sent.await {
                Ok(unapplied) => shared.lock().dropped(unapplied),
                Err(()) => return,
            }
            shared.progress.notify_one();
        }
        while !fails.is_empty() {
            // The deletes before a fail can take until their own deadlines.
            // A fail sent past its unit's deadline could reach a message SQS
            // has handed to another reader.
            let now = shared.now();
            let before = fails.len();
            fails.retain(|s| now < s.deadline);
            let lapsed = before - fails.len();
            shared.count(|m| m.dropped_fails(lapsed as u64));
            let bound = shared.lock().close_bound(&*shared.clock);
            if bound.is_some_and(|bound| now >= bound) {
                let n = std::mem::take(&mut fails).len();
                shared.lock().dropped(n);
                break;
            }
            let chunk: Vec<Settle> = fails.drain(..fails.len().min(BATCH_ENTRIES)).collect();
            let Some(oldest) = chunk.iter().map(|s| s.deadline).min() else {
                break;
            };
            let entries: Vec<VisibilityEntry> = chunk
                .iter()
                .enumerate()
                .map(|(i, s)| VisibilityEntry {
                    id: i.to_string(),
                    handle: s.handle.clone(),
                    seconds: 0,
                })
                .collect();
            // The SDK retries inside one call, so the call itself is bounded
            // by the earliest deadline. A request already sent when the bound
            // ends can still reach SQS after it.
            let sent = settle_batch(&shared, Settling::Fail, &chunk, |bound| {
                let left = until(oldest, bound).saturating_duration_since(shared.now());
                shared
                    .queue
                    .change_visibility_batch(entries.clone(), Some(left))
            });
            match sent.await {
                Ok(unapplied) => shared.lock().dropped(unapplied),
                Err(()) => return,
            }
        }
        shared.lock().settling = 0;
        shared.progress.notify_one();
    }
}

/// What a batch [`settle_batch`] sends does to its units.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Settling {
    Delete,
    Fail,
    HandBack,
}

impl Settling {
    /// The batch's work, as its log lines name it.
    fn doing(self) -> &'static str {
        match self {
            Settling::Delete => "deleting",
            Settling::Fail => "failing",
            Settling::HandBack => "handing back",
        }
    }

    fn op(self) -> FeedOp {
        match self {
            Settling::Delete => FeedOp::Acknowledge,
            Settling::Fail => FeedOp::Fail,
            Settling::HandBack => FeedOp::HandBack,
        }
    }
}

/// Send one batch of deletes, fails or hand-backs, retrying a transient
/// failure until the oldest entry's deadline, or a close's bound if that
/// comes first. `call` takes the close's bound, and gives each entry its index
/// in `chunk` as its id. An entry SQS fails, or leaves out of its answer, is
/// dropped: the unit may return at its deadline, which the ack contract allows.
///
/// Returns how many entries SQS did not report as applied, or `Err` when the
/// feed has stopped.
async fn settle_batch<F, Fut>(
    shared: &Shared,
    settling: Settling,
    chunk: &[Settle],
    call: F,
) -> Result<usize, ()>
where
    F: Fn(Option<Instant>) -> Fut,
    Fut: std::future::Future<Output = Result<BatchOutcome, CallError>>,
{
    let doing = settling.doing();
    let oldest = chunk.iter().map(|s| s.deadline).min().expect("a chunk");
    let mut backoff = CALL_BACKOFF;
    loop {
        let bound = shared.lock().close_bound(&*shared.clock);
        match call(bound).await {
            Ok(outcome) => {
                let mut unapplied = 0;
                for i in 0..chunk.len() {
                    match entry_result(&outcome, i) {
                        Some(Ok(())) => continue,
                        Some(Err(failure)) => tracing::debug!(
                            code = %cut_to(&failure.code, REPLY_TEXT_MAX_CHARS),
                            message = %cut_to(&failure.message, REPLY_TEXT_MAX_CHARS),
                            "SQS refused {doing} a unit; it returns at its deadline"
                        ),
                        None => tracing::debug!(
                            "SQS reported neither success nor failure for {doing} a unit; \
                             it may return at its deadline"
                        ),
                    }
                    unapplied += 1;
                }
                return Ok(unapplied);
            }
            Err(e) if e.class != ErrorClass::Retryable => {
                shared.set_fatal(&e);
                return Err(());
            }
            Err(e) => {
                let limit = || until(oldest, shared.lock().close_bound(&*shared.clock));
                let retry = match retry_at(shared.now(), backoff.next_delay(), limit()) {
                    Some(at) => {
                        shared.clock.sleep_until(at).await;
                        // A wake can come after its instant. A visibility
                        // change sent past the limit could reach another
                        // reader's receive; a delete still applies.
                        settling == Settling::Delete || shared.now() < limit()
                    }
                    None => false,
                };
                if !retry {
                    let limit = limit();
                    tracing::debug!(error = %spate_core::error::chain(&e), "dropping a batch {doing} units past its deadline");
                    // A close's bound reports its own drops.
                    if settling == Settling::Fail && limit == oldest {
                        shared.count(|m| m.dropped_fails(chunk.len() as u64));
                    }
                    return Ok(chunk.len());
                }
                shared.count(|m| m.retried(settling.op()));
            }
        }
    }
}

/// Sends queued publishes one batch at a time, apart from the settle task,
/// so that a publish SQS keeps failing holds back no delete or fail.
async fn publish_task(shared: Arc<Shared>) {
    loop {
        let entries = {
            let mut st = shared.lock();
            if st.signal.latched().is_some() || st.abandoned {
                return;
            }
            let batch = next_batch(&mut st.publishes);
            let entries: Vec<SendEntry> = batch
                .iter()
                .enumerate()
                .map(|(i, p)| SendEntry {
                    id: i.to_string(),
                    body: p.body.clone(),
                    unit_id: p.unit_id.clone(),
                })
                .collect();
            st.sending = batch;
            entries
        };
        if entries.is_empty() {
            shared.publish.notified().await;
            continue;
        }
        if publish_batch(&shared, entries).await.is_err() {
            return;
        }
    }
}

/// Takes the oldest queued publishes that fit one batch: at most ten entries
/// and 1 MiB.
fn next_batch(queued: &mut Vec<Publish>) -> Vec<Publish> {
    let mut bytes = 0;
    let n = queued
        .iter()
        .take(BATCH_ENTRIES)
        .take_while(|p| {
            bytes += p.size;
            bytes <= MAX_MESSAGE_BYTES
        })
        .count();
    queued.drain(..n).collect()
}

/// Send the batch in [`State::sending`] and settle each confirmation by its
/// own entry. A transient failure of the whole call is retried until the
/// feed stops, and a Fatal anywhere in the feed rejects the batch. Each send
/// is a single attempt, so every retry runs through this loop. A Fatal
/// answering a send after a transient failure rejects the batch as
/// Retryable, since SQS may have stored an earlier attempt. A batch-shape
/// Fatal rejects it as Refused, after a transient failure too, since every
/// attempt sends the same entries.
///
/// `Err` when the feed has stopped.
async fn publish_batch(shared: &Shared, entries: Vec<SendEntry>) -> Result<(), ()> {
    let mut backoff = CALL_BACKOFF;
    let mut retried = false;
    loop {
        if shared.stopped() {
            return Err(());
        }
        if retried {
            shared.count(|m| m.retried(FeedOp::Publish));
        }
        match shared.queue.send_batch(entries.clone()).await {
            Ok(outcome) => {
                let batch = std::mem::take(&mut shared.lock().sending);
                for (i, p) in batch.into_iter().enumerate() {
                    match entry_result(&outcome, i) {
                        Some(Ok(())) => p.confirmer.confirm(),
                        Some(Err(f)) => {
                            let kind = if f.sender_fault {
                                FeedErrorKind::Refused
                            } else {
                                FeedErrorKind::Retryable
                            };
                            let reason = format!(
                                "{}: {}",
                                cut_to(&f.code, REPLY_TEXT_MAX_CHARS),
                                cut_to(&f.message, REPLY_TEXT_MAX_CHARS)
                            );
                            p.confirmer.reject(FeedError::new(kind, reason));
                        }
                        None => p.confirmer.reject(FeedError::new(
                            FeedErrorKind::Retryable,
                            "SQS reported neither success nor failure for the unit",
                        )),
                    }
                }
                return Ok(());
            }
            Err(e) if e.class != ErrorClass::Retryable => {
                let error = if e.batch_shape {
                    e.feed_error(FeedErrorKind::Refused)
                } else if retried {
                    FeedError::new(
                        FeedErrorKind::Retryable,
                        "an earlier send of the unit failed, so SQS may or may not have \
                         stored it",
                    )
                    .with_source(e.clone())
                } else {
                    e.feed_error(FeedErrorKind::Fatal)
                };
                let batch = std::mem::take(&mut shared.lock().sending);
                for p in batch {
                    p.confirmer.reject(error.clone());
                }
                shared.set_fatal(&e);
                return Err(());
            }
            Err(e) => {
                tracing::warn!(error = %spate_core::error::chain(&e), "publishing to SQS failed; retrying");
                retried = true;
                // Tokio time: this wait only paces retries. The settle
                // retry waits on `shared.clock`, where a deadline ends it.
                tokio::time::sleep(backoff.next_delay()).await;
            }
        }
    }
}

#[cfg(test)]
mod tests;
