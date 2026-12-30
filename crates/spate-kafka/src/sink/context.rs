//! Producer context: the delivery-report → batch-countdown bridge, and the
//! latest rejection by a broker. It also follows whether librdkafka left a
//! partition on a broker that does not lead it.
//!
//! The framework acks a batch when [`write_batch`] returns `Ok`, so the
//! writer must not return until every message of the batch has a confirmed
//! delivery report. Reports arrive asynchronously on the producer's poll
//! thread; each produced message carries an `Arc<BatchInflight>` as its
//! librdkafka opaque, and the callback decrements the batch's countdown,
//! recording the first failure, then wakes the awaiting writer on the
//! last report. The callback never blocks: it is atomics plus one
//! `Notify::notify_one`.
//!
//! Abort safety: librdkafka holds one `Arc` reference per outstanding
//! message and delivers exactly one report for each (success, error, or
//! `Purge*` at teardown), so a `write_batch` future aborted at the drain
//! deadline leaks nothing; late reports decrement a countdown nothing
//! awaits and the last `Arc` drop frees the state.
//!
//! [`write_batch`]: spate_core::sink::ShardWriter::write_batch

use crate::client::{Hooks, ProducerHooks, SpateContext, log_error};
use crate::misplaced::{LeaderWatch, WRITES_TIME_OUT, WRITTEN};
use crate::sink::metrics::KafkaProducerStatsMetrics;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::DeliveryResult;
use rdkafka::statistics::Statistics;
use spate_core::clock::SyncClock;
use spate_core::clock::tokio::{Clock as IoClock, before};
use spate_core::error::{REPLY_TEXT_MAX_CHARS, cut_to};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Per-batch delivery countdown. Created by `write_batch` after parsing
/// the batch (so the total is known up front; incrementing per send would
/// race reports arriving mid-loop), cloned into every produced message's
/// delivery opaque.
#[derive(Debug)]
pub(crate) struct BatchInflight {
    remaining: AtomicUsize,
    failed: AtomicUsize,
    first_error: OnceLock<KafkaError>,
    done: Notify,
}

impl BatchInflight {
    pub(crate) fn new(messages: usize) -> Self {
        BatchInflight {
            remaining: AtomicUsize::new(messages),
            failed: AtomicUsize::new(0),
            first_error: OnceLock::new(),
            done: Notify::new(),
        }
    }

    /// Record a failed report. The first error is kept verbatim (it
    /// classifies the batch); later ones only count.
    pub(crate) fn record_failure(&self, error: KafkaError) {
        let _ = self.first_error.set(error);
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    /// One message resolved (delivered or failed). Wakes the waiter on the
    /// last one. Failure recording must happen *before* this call so the
    /// waiter's acquire on the final decrement observes it.
    pub(crate) fn complete_one(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.done.notify_one();
        }
    }

    /// Await all reports until `clock` reaches `deadline`. Returns `false`
    /// on timeout. Lost-wakeup-safe: the `Notify` future is created before
    /// each re-check of the countdown, so a `notify_one` racing the check is
    /// stored as a permit and observed by the next await.
    pub(crate) async fn wait(&self, deadline: tokio::time::Instant, clock: &dyn IoClock) -> bool {
        let reported = before(clock, deadline, async {
            loop {
                let notified = self.done.notified();
                if self.remaining.load(Ordering::Acquire) == 0 {
                    return;
                }
                notified.await;
            }
        })
        .await;
        reported.is_some() || self.remaining.load(Ordering::Acquire) == 0
    }

    /// The first failed report, when any report failed.
    pub(crate) fn first_error(&self) -> Option<&KafkaError> {
        self.first_error.get()
    }

    /// How many reports failed.
    pub(crate) fn failed(&self) -> usize {
        self.failed.load(Ordering::Relaxed)
    }
}

/// Why the sink's producer cannot write to a partition, while its latest
/// statistics snapshot shows one stuck off its leader. The producer's hooks
/// write it and the sink's check reads it.
pub(crate) type StuckSlot = Arc<Mutex<Option<String>>>;

/// Follows the partitions of the sink's topic across the main producer's
/// statistics snapshots, and keeps the verdict in a [`StuckSlot`].
#[derive(Debug)]
pub(crate) struct LeaderCheck {
    topic: String,
    /// Locked because the poll thread and a flush can each serve a snapshot.
    watch: Mutex<LeaderWatch>,
    stuck: StuckSlot,
}

impl LeaderCheck {
    /// A check that fills `stuck` once a partition of `topic` has been off its
    /// leader for longer than `limit`.
    pub(crate) fn new(topic: String, limit: Duration, stuck: StuckSlot) -> Self {
        LeaderCheck {
            topic,
            watch: Mutex::new(LeaderWatch::new(limit)),
            stuck,
        }
    }

    /// Replace the verdict with what `statistics` shows. Every partition
    /// counts, written to or not, because the next write to a stuck one cannot
    /// succeed.
    fn read(&self, statistics: &Statistics) {
        let stuck =
            self.watch
                .lock()
                .expect("leader watch lock")
                .check(statistics, &self.topic, |_| true);
        let reason = stuck.map(|stuck| {
            let what = stuck.describe(&self.topic, WRITTEN);
            format!("the sink's producer: {what}, so {WRITES_TIME_OUT}")
        });
        *self.stuck.lock().expect("stuck slot lock") = reason;
    }
}

/// The context the sink's producers, and the client the feed's startup
/// checks read metadata through, run under.
pub(crate) type SinkContext = SpateContext<SinkHooks>;

/// Hooks for the sink's producers and the feed's metadata reader:
/// translates delivery reports into batch countdowns, publishes statistics
/// snapshots through the slot shared with the writer, checks them for a
/// partition stuck off its leader, and records the latest rejection by a
/// broker.
#[derive(Debug)]
pub(crate) struct SinkHooks {
    /// Filled by the writer's `attach_metrics` (main producer only, and
    /// only when statistics are enabled); the `stats` callback publishes
    /// through it from the producer's poll thread.
    stats: Arc<Mutex<Option<KafkaProducerStatsMetrics>>>,
    /// `None` on a client that is not the main producer, and while the check
    /// is off.
    leaders: Option<LeaderCheck>,
    /// When the latest SASL or TLS rejection arrived, on `clock`, and its
    /// text cut to [`REPLY_TEXT_MAX_CHARS`].
    rejection: Mutex<Option<(Instant, String)>>,
    /// The clock rejections are stamped and aged on.
    clock: SyncClock,
}

impl SinkHooks {
    /// The main producer's hooks, sharing the writer's statistics slot, with
    /// `leaders` to check each snapshot when the check is on.
    pub(crate) fn new(
        stats: Arc<Mutex<Option<KafkaProducerStatsMetrics>>>,
        leaders: Option<LeaderCheck>,
        clock: SyncClock,
    ) -> Self {
        SinkHooks {
            stats,
            leaders,
            rejection: Mutex::new(None),
            clock,
        }
    }

    /// Hooks for probe producers: the slot is never filled (and the probe
    /// role sets no statistics interval), so they publish nothing, and the
    /// sink's statistics describe its main producer alone.
    pub(crate) fn detached(clock: SyncClock) -> Self {
        SinkHooks::new(Arc::new(Mutex::new(None)), None, clock)
    }

    /// Record an error callback's `text`, cut to [`REPLY_TEXT_MAX_CHARS`], as
    /// the latest rejection, stamped on the context's clock, when `code` and
    /// the whole `text` report a [`rejection`](crate::error::rejection). Any
    /// other error leaves the record as it is.
    pub(crate) fn note_error(&self, code: RDKafkaErrorCode, text: &str) {
        if crate::error::rejection(code, text) {
            *self.rejection.lock().expect("rejection lock") =
                Some((self.clock.now(), cut_to(text, REPLY_TEXT_MAX_CHARS)));
        }
    }

    /// The latest rejection's age on the context's clock and its text, when
    /// that age is at most `window`.
    pub(crate) fn rejection_within(&self, window: Duration) -> Option<(Duration, String)> {
        let rejection = self.rejection.lock().expect("rejection lock");
        let (at, text) = rejection.as_ref()?;
        let age = self.clock.now().saturating_duration_since(*at);
        (age <= window).then(|| (age, text.clone()))
    }

    /// The latest rejection's text, however long ago it arrived.
    pub(crate) fn latest_rejection(&self) -> Option<String> {
        let rejection = self.rejection.lock().expect("rejection lock");
        rejection.as_ref().map(|(_, text)| text.clone())
    }
}

impl Hooks for SinkHooks {
    /// Runs on the producer's poll thread, once per statistics interval —
    /// never on the record path.
    fn stats(&self, statistics: Statistics) {
        if let Some(metrics) = self.stats.lock().expect("stats slot lock").as_mut() {
            metrics.update(&statistics);
        }
        if let Some(leaders) = &self.leaders {
            leaders.read(&statistics);
        }
    }

    fn error(&self, error: rdkafka::error::KafkaError, reason: &str, instance: Option<usize>) {
        log_error(&error, reason, instance);
        if let Some(code) = error.rdkafka_error_code() {
            self.note_error(code, reason);
        }
    }
}

impl ProducerHooks for SinkHooks {
    type DeliveryOpaque = Arc<BatchInflight>;

    /// Runs on the producer's poll thread. Never block here.
    fn delivery(&self, delivery_result: &DeliveryResult<'_>, inflight: Arc<BatchInflight>) {
        if let Err((error, _message)) = delivery_result {
            inflight.record_failure(error.clone());
        }
        inflight.complete_one();
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "a test thread ends with the call it runs, and a test task ends when the test's runtime drops"
)]
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::misplaced::testing::{secs, snapshot};
    use crate::testutil::raw::{Raw as _, raw_config};
    use futures_util::FutureExt as _;
    use rdkafka::client::ClientContext;
    use rdkafka::producer::ProducerContext;
    use spate_core::clock::TestClock;
    use spate_core::clock::tokio::{SystemClock as IoSystemClock, TestClock as IoTestClock};
    use spate_test::HANG;
    use std::pin::pin;
    use std::time::Duration;

    /// A detached context on a frozen clock, and that clock.
    pub(crate) fn on_test_clock() -> (SinkHooks, Arc<TestClock>) {
        let clock = TestClock::frozen();
        let ctx = SinkHooks::detached(SyncClock::new(Arc::clone(&clock) as _));
        (ctx, clock)
    }

    /// The main producer's hooks for the topic `orders` with a limit of 60 s,
    /// the metrics slot they publish through and the slot of their verdict.
    fn checked() -> (
        SinkHooks,
        Arc<Mutex<Option<KafkaProducerStatsMetrics>>>,
        StuckSlot,
    ) {
        let metrics = Arc::new(Mutex::new(None));
        let stuck = StuckSlot::default();
        let leaders = LeaderCheck::new("orders".into(), Duration::from_mins(1), Arc::clone(&stuck));
        let hooks = SinkHooks::new(Arc::clone(&metrics), Some(leaders), SyncClock::system());
        (hooks, metrics, stuck)
    }

    /// Pins the text of the verdict, that it needs no metrics attached, and
    /// that only the sink's own topic is judged.
    #[test]
    fn a_partition_stuck_off_its_leader_fills_the_slot() {
        let (hooks, _metrics, stuck) = checked();
        for at in [0, 30, 61] {
            hooks.stats(snapshot("other", secs(at), &[(3, 1, 2)]));
        }
        assert_eq!(*stuck.lock().unwrap(), None, "another topic");
        for at in [100, 130] {
            hooks.stats(snapshot("orders", secs(at), &[(3, 1, 2)]));
            assert_eq!(*stuck.lock().unwrap(), None, "at {at}s");
        }
        hooks.stats(snapshot("orders", secs(161), &[(3, 1, 2)]));
        assert_eq!(
            stuck.lock().unwrap().as_deref(),
            Some(
                "the sink's producer: partition 3 of \"orders\" has been written through broker \
                 1, which does not lead it (broker 2 does), for 61s across 3 statistics \
                 snapshots; the client does not move it back, so writes to the partition time \
                 out, and a restart connects again"
            )
        );
    }

    /// Pins that the slot follows the latest snapshot, so a partition back on
    /// its leader clears it.
    #[test]
    fn a_partition_back_on_its_leader_clears_the_slot() {
        let (hooks, _metrics, stuck) = checked();
        for at in [0, 30, 61] {
            hooks.stats(snapshot("orders", secs(at), &[(0, 1, 2)]));
        }
        assert!(stuck.lock().unwrap().is_some());
        hooks.stats(snapshot("orders", secs(66), &[(0, 2, 2)]));
        assert_eq!(*stuck.lock().unwrap(), None);
    }

    /// Pins that the snapshot that fills the slot also reaches the metrics.
    #[test]
    fn a_snapshot_of_a_stuck_partition_still_updates_the_metrics() {
        use crate::testutil::meter::runtime_meter;
        use spate_core::metrics::MetricRole;

        let rendered = spate_test::render_metrics(|| {
            let (hooks, metrics, stuck) = checked();
            *metrics.lock().unwrap() = Some(KafkaProducerStatsMetrics::new(runtime_meter(
                MetricRole::Sink,
                "stuck",
                "orders_out",
            )));
            for at in [0, 30, 61] {
                let mut statistics = snapshot("orders", secs(at), &[(0, 1, 2)]);
                statistics.msg_cnt = u64::try_from(at).unwrap();
                hooks.stats(statistics);
            }
            assert!(stuck.lock().unwrap().is_some());
        });
        assert_eq!(
            spate_test::metric_value(
                &rendered,
                "spate_kafka_sink_produce_queue_messages",
                &[("pipeline", "stuck")]
            ),
            Some(61.0),
            "{rendered}"
        );
    }

    #[tokio::test]
    async fn countdown_completes_on_last_delivery() {
        let inflight = Arc::new(BatchInflight::new(3));
        let waiter = {
            let inflight = Arc::clone(&inflight);
            tokio::spawn(async move {
                let clock = IoSystemClock;
                inflight
                    .wait(clock.now() + Duration::from_secs(5), &clock)
                    .await
            })
        };
        // Reports fire from a foreign (non-tokio) thread, as librdkafka's
        // poll thread would.
        let reporter = {
            let inflight = Arc::clone(&inflight);
            std::thread::spawn(move || {
                for _ in 0..3 {
                    inflight.complete_one();
                }
            })
        };
        assert!(waiter.await.unwrap(), "all reports in → wait resolves true");
        reporter.join().unwrap();
    }

    /// The countdown waits until its clock reaches the deadline: a report one
    /// nanosecond before it completes the batch, and a report still missing
    /// at it times the wait out.
    #[tokio::test]
    async fn a_missing_report_times_out_at_the_deadline() {
        let clock = IoTestClock::frozen();
        let window = Duration::from_secs(5);

        let inflight = BatchInflight::new(2);
        inflight.complete_one();
        let mut wait = pin!(inflight.wait(clock.now() + window, &*clock));
        assert_eq!(wait.as_mut().now_or_never(), None);
        clock.advance(window - Duration::from_nanos(1));
        assert_eq!(wait.as_mut().now_or_never(), None);
        inflight.complete_one();
        assert_eq!(wait.as_mut().now_or_never(), Some(true));

        let inflight = BatchInflight::new(1);
        let mut wait = pin!(inflight.wait(clock.now() + window, &*clock));
        assert_eq!(wait.as_mut().now_or_never(), None);
        clock.advance(window);
        assert_eq!(wait.as_mut().now_or_never(), Some(false));
    }

    /// A last report whose decrement has landed but whose wake has not still
    /// completes the batch when the deadline fires in between.
    #[tokio::test]
    async fn a_countdown_finished_before_its_wake_counts_at_the_deadline() {
        let clock = IoTestClock::frozen();
        let window = Duration::from_secs(5);
        let inflight = BatchInflight::new(1);
        let mut wait = pin!(inflight.wait(clock.now() + window, &*clock));
        assert_eq!(wait.as_mut().now_or_never(), None);
        inflight.remaining.fetch_sub(1, Ordering::AcqRel);
        assert_eq!(wait.as_mut().now_or_never(), None);
        clock.advance(window);
        assert_eq!(wait.as_mut().now_or_never(), Some(true));
    }

    #[tokio::test]
    async fn first_error_wins_and_is_visible_after_countdown() {
        let inflight = Arc::new(BatchInflight::new(2));
        let reporter = {
            let inflight = Arc::clone(&inflight);
            std::thread::spawn(move || {
                inflight.record_failure(KafkaError::MessageProduction(
                    RDKafkaErrorCode::MessageTimedOut,
                ));
                inflight.complete_one();
                inflight.record_failure(KafkaError::MessageProduction(
                    RDKafkaErrorCode::MessageSizeTooLarge,
                ));
                inflight.complete_one();
            })
        };
        let clock = IoSystemClock;
        assert!(
            inflight
                .wait(clock.now() + Duration::from_secs(5), &clock)
                .await
        );
        reporter.join().unwrap();
        let first = inflight.first_error().expect("an error was recorded");
        assert_eq!(
            *first,
            KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut)
        );
        assert_eq!(inflight.failed(), 2, "later failures still count");
    }

    #[tokio::test]
    async fn abandoned_countdown_reclaims_arcs() {
        // A write_batch future aborted at the drain deadline drops its
        // waiter; late reports must still decrement harmlessly and release
        // their references.
        let clock = IoSystemClock;
        let inflight = Arc::new(BatchInflight::new(2));
        let opaques = [Arc::clone(&inflight), Arc::clone(&inflight)];
        {
            // Waiter is created and dropped without resolving (the abort).
            let _abandoned = inflight.wait(clock.now(), &clock);
        }
        for opaque in opaques {
            opaque.record_failure(KafkaError::Canceled);
            opaque.complete_one();
            drop(opaque);
        }
        assert_eq!(
            Arc::strong_count(&inflight),
            1,
            "all opaque references reclaimed"
        );
        // A late waiter (none exists in practice) would still see completion.
        assert!(inflight.wait(clock.now(), &clock).await);
    }

    /// librdkafka's text for a SASL PLAIN login the broker refused.
    pub(crate) const SASL_REFUSED: &str = "sasl_plaintext://127.0.0.1:29192/bootstrap: SASL \
        authentication error: Authentication failed: Invalid username or password (after 301ms \
        in state AUTH_REQ)";

    const CERTIFICATE_UNVERIFIED: &str = "ssl://127.0.0.1:29193/bootstrap: SSL handshake failed: \
        error:0A000086:SSL routines::certificate verify failed: broker certificate could not be \
        verified (after 6ms in state SSL_HANDSHAKE)";

    /// A rejection whose deciding text lies past the quote bound is recorded,
    /// and held cut to the bound.
    #[test]
    fn a_long_rejection_is_recorded_cut() {
        use rdkafka::error::KafkaError;
        let (ctx, _clock) = on_test_clock();
        let (text, quoted) = crate::testutil::late_tls_rejection();
        ctx.error(KafkaError::Global(RDKafkaErrorCode::SSL), &text, None);
        assert_eq!(ctx.latest_rejection(), Some(quoted));
    }

    /// A SASL failure and a certificate the client failed to verify are
    /// recorded, the latest wins, and it holds for exactly the window after
    /// its arrival on the context's clock.
    #[test]
    fn a_rejection_is_recorded_for_the_window() {
        use RDKafkaErrorCode as C;
        let (ctx, clock) = on_test_clock();
        let window = Duration::from_secs(75);

        ctx.note_error(C::Authentication, SASL_REFUSED);
        clock.advance(window);
        assert_eq!(
            ctx.rejection_within(window),
            Some((window, SASL_REFUSED.to_owned()))
        );
        clock.advance(Duration::from_nanos(1));
        assert_eq!(ctx.rejection_within(window), None);

        ctx.note_error(C::SSL, CERTIFICATE_UNVERIFIED);
        ctx.note_error(C::AllBrokersDown, "1/1 brokers are down");
        assert_eq!(
            ctx.rejection_within(window),
            Some((Duration::ZERO, CERTIFICATE_UNVERIFIED.to_owned())),
            "a later error that is not a rejection leaves the record"
        );
    }

    /// A rejection the producer's error callback reports is stamped on the
    /// context's clock and holds for the window from there.
    #[test]
    fn a_rejection_from_the_callback_holds_for_the_window() {
        use rdkafka::error::KafkaError;
        let (ctx, clock) = on_test_clock();
        let window = Duration::from_secs(75);

        clock.advance(Duration::from_secs(3600));
        ctx.error(
            KafkaError::Global(RDKafkaErrorCode::Authentication),
            SASL_REFUSED,
            None,
        );
        clock.advance(window);
        assert_eq!(
            ctx.rejection_within(window),
            Some((window, SASL_REFUSED.to_owned()))
        );
        clock.advance(Duration::from_nanos(1));
        assert_eq!(ctx.rejection_within(window), None);
        assert_eq!(
            ctx.latest_rejection().as_deref(),
            Some(SASL_REFUSED),
            "an aged rejection is still the latest"
        );
    }

    /// Pins that a SASL mechanism handshake ended by a dropped connection
    /// records nothing under `Authentication`, while a refused login under
    /// the same code is recorded.
    #[test]
    fn a_handshake_dropped_locally_is_not_a_rejection() {
        const DROPPED: &str = "sasl_plaintext://127.0.0.1:63121/bootstrap: SASL PLAIN mechanism \
            handshake failed: Local: Broker transport failure: broker's supported mechanisms: \
            (n/a) (after 0ms in state DOWN)";
        let (ctx, _clock) = on_test_clock();
        ctx.note_error(RDKafkaErrorCode::Authentication, DROPPED);
        assert_eq!(ctx.latest_rejection(), None);
        ctx.note_error(RDKafkaErrorCode::Authentication, SASL_REFUSED);
        assert_eq!(
            ctx.rejection_within(Duration::MAX),
            Some((Duration::ZERO, SASL_REFUSED.to_owned()))
        );
    }

    /// A refused connection, `AllBrokersDown`, a `decode error` alert and a
    /// malformed record are not rejections.
    #[test]
    fn other_errors_record_nothing() {
        use RDKafkaErrorCode as C;
        let (ctx, _clock) = on_test_clock();
        for (code, text) in [
            (
                C::BrokerTransportFailure,
                "127.0.0.1:1/bootstrap: Connect to ipv4#127.0.0.1:1 failed: Connection refused \
                 (after 0ms in state CONNECT)",
            ),
            (C::AllBrokersDown, "1/1 brokers are down"),
            (
                C::SSL,
                "ssl://127.0.0.1:54448/bootstrap: SSL handshake failed: error:0A00041A:SSL \
                 routines::tlsv1 alert decode error: SSL alert number 50 (after 0ms in state \
                 SSL_HANDSHAKE)",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A00010B:SSL \
                 routines::wrong version number (after 0ms in state SSL_HANDSHAKE)",
            ),
        ] {
            ctx.note_error(code, text);
            assert_eq!(ctx.latest_rejection(), None, "{code:?}: {text}");
        }
    }

    /// Each error callback logs one warning, a repeat of the previous one
    /// included, and a SASL failure is recorded.
    #[test]
    fn an_error_event_is_logged_once() {
        use RDKafkaErrorCode as C;
        use rdkafka::error::KafkaError;
        const DOWN: &str = "1/1 brokers are down";
        let (ctx, _clock) = on_test_clock();
        let calls = [(C::AllBrokersDown, DOWN); 2]
            .into_iter()
            .chain([(C::Authentication, SASL_REFUSED)]);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            for (code, text) in calls {
                ctx.error(KafkaError::Global(code), text, None);
            }
        });
        let count = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
        assert_eq!(count(DOWN), 2, "two events, one line each: {lines:#?}");
        assert_eq!(count(SASL_REFUSED), 1, "one event, one line: {lines:#?}");
        assert!(
            lines.iter().all(|line| !line.contains("consumer=")),
            "a producer's lines name no consumer: {lines:#?}"
        );
        assert!(ctx.latest_rejection().is_some());
    }

    /// Records every error callback a producer receives.
    #[derive(Default)]
    struct ErrorCalls(Mutex<Vec<(Option<RDKafkaErrorCode>, String)>>);

    impl ClientContext for ErrorCalls {
        fn error(&self, error: rdkafka::error::KafkaError, reason: &str) {
            self.0
                .lock()
                .expect("calls lock")
                .push((error.rdkafka_error_code(), reason.to_owned()));
        }
    }

    impl ProducerContext for ErrorCalls {
        type DeliveryOpaque = ();

        fn delivery(&self, _: &DeliveryResult<'_>, _: ()) {}
    }

    /// rdkafka's producer hands each error event to its context once: a
    /// refused connection is one callback, and the `AllBrokersDown` it
    /// raises is the next. The producer hooks log each callback they get.
    /// Regression for #747.
    #[test]
    fn rdkafka_delivers_each_producer_error_once() {
        use RDKafkaErrorCode as C;
        use rdkafka::producer::{Producer, ThreadedProducer};
        let producer: ThreadedProducer<ErrorCalls> = raw_config()
            .set("bootstrap.servers", crate::testutil::refused_broker())
            .build_with(ErrorCalls::default())
            .expect("producer");
        let context = Arc::clone(producer.context());
        spate_test::wait_until(HANG, "two error callbacks", || {
            context.0.lock().expect("calls lock").len() >= 2
        });
        drop(producer);
        let calls = context.0.lock().expect("calls lock");
        let codes: Vec<_> = calls.iter().map(|(code, _)| *code).collect();
        assert_eq!(
            codes[..2],
            [Some(C::BrokerTransportFailure), Some(C::AllBrokersDown)],
            "each error event reaches the context once: {calls:#?}"
        );
    }
}
