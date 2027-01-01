//! The feed's countable events. Each passes through one function here, so a
//! metric family for it has one place to count.
//!
//! A feed that a second pipeline runs counts under the pipeline that started
//! last. The first pipeline's series keep their last values.

use super::Topics;
use super::inflight::Tp;
use super::write::{Destination, Move};
use crate::client::COMPONENT_TYPE;
use crate::metrics::FeedTopic;
use spate_core::clock::Clock;
use spate_core::metrics::names::L_REASON;
use spate_core::metrics::{Counter, Histogram, Meter, MetricLabel as _};
use spate_core::{metric, metric_label};
use std::time::Duration;

metric_label! {
    /// Why a message went to the dead-letter topic.
    pub(crate) enum Cause: L_REASON {
        /// A unit failed on a delivery at or past the attempt cap, or a unit
        /// whose recorded attempts had reached the cap, moved without being
        /// read.
        AttemptCap = "attempt_cap",
        /// A message whose key is not UTF-8.
        NoUnit = "no_unit",
    }
}

metric! {
    in COMPONENT_TYPE.feed;

    /// Time to record an attempt, with retries. Its `_count` is the number of
    /// attempts recorded.
    ATTEMPT_WRITE_DURATION_SECONDS: HistogramFamily<()> = "attempt_write_duration_seconds";

    /// Units written to the retry topic.
    RETRY_WRITES_TOTAL: CounterFamily<()> = "retry_writes_total";

    /// Messages written to the dead-letter topic. `attempt_cap` is a unit that
    /// reached the limit, and `no_unit` is a message with a key that is not
    /// UTF-8.
    DEAD_LETTER_WRITES_TOTAL: CounterFamily<Cause> = "dead_letter_writes_total";

    /// Offsets that retention deleted before the group finished them.
    OFFSETS_SKIPPED_TOTAL: CounterFamily<FeedTopic> = "offsets_skipped_total";
}

/// The feed's own write families, resolved once from the feed's `Meter`.
#[derive(Debug)]
pub(crate) struct KafkaFeedMetrics {
    attempt_write_duration: Histogram,
    retry_writes: Counter,
    dead_letter_attempt_cap: Counter,
    dead_letter_no_unit: Counter,
    offsets_skipped_work: Counter,
    offsets_skipped_retry: Counter,
}

impl KafkaFeedMetrics {
    /// Resolve every handle, one dead-letter series per [`Cause`] and one
    /// skipped-offsets series per topic the feed reads, so each renders from
    /// the attach on.
    pub(crate) fn new(meter: &Meter, topics: &Topics) -> Self {
        let skipped =
            |topic: &str| meter.counter(&OFFSETS_SKIPPED_TOTAL, FeedTopic::new(topic.to_owned()));
        let dead_letter = |cause| meter.counter(&DEAD_LETTER_WRITES_TOTAL, cause);
        KafkaFeedMetrics {
            attempt_write_duration: meter.histogram(&ATTEMPT_WRITE_DURATION_SECONDS, ()),
            retry_writes: meter.counter(&RETRY_WRITES_TOTAL, ()),
            dead_letter_attempt_cap: dead_letter(Cause::AttemptCap),
            dead_letter_no_unit: dead_letter(Cause::NoUnit),
            offsets_skipped_work: skipped(&topics.work),
            offsets_skipped_retry: skipped(&topics.retry),
        }
    }

    fn offsets_skipped(&self, tp: &Tp, topics: &Topics) -> &Counter {
        if tp.topic == topics.work {
            &self.offsets_skipped_work
        } else {
            &self.offsets_skipped_retry
        }
    }

    fn dead_letter_writes(&self, cause: Cause) -> &Counter {
        match cause {
            Cause::AttemptCap => &self.dead_letter_attempt_cap,
            Cause::NoUnit => &self.dead_letter_no_unit,
        }
    }
}

/// A delivery report arrived, or librdkafka refused a write at enqueue.
pub(crate) fn delivery_report(ok: bool) {
    tracing::trace!(ok, "a Kafka feed write settled");
}

/// A unit's attempt record was confirmed `confirmed_in` after its first
/// send.
pub(crate) fn attempt_written(metrics: Option<&KafkaFeedMetrics>, confirmed_in: Duration) {
    tracing::trace!(?confirmed_in, "a unit's attempt was recorded");
    if let Some(m) = metrics {
        m.attempt_write_duration.record(confirmed_in.as_secs_f64());
    }
}

/// A tombstone of a unit's attempt record was confirmed, and the unit's
/// offset finished.
pub(crate) fn tombstoned() {
    tracing::trace!("a unit's attempt record was tombstoned");
}

/// Offsets `from..to` of `tp` were below its log start when its assignment
/// started reading at `from`: retention deleted them before the group
/// finished them.
pub(crate) fn offsets_skipped(
    metrics: Option<&KafkaFeedMetrics>,
    topics: &Topics,
    tp: &Tp,
    from: i64,
    to: i64,
) {
    count_skipped(
        metrics,
        topics,
        tp,
        u64::try_from(to.saturating_sub(from)).unwrap_or(0),
    );
    tracing::warn!(
        topic = &*tp.topic,
        partition = tp.partition,
        from,
        to,
        "offsets the feed's group had not finished were deleted before this worker could read \
         them; a unit there was either never read or lost when a rebalance moved it"
    );
}

/// `units` parked units of `tp`, from offset `first` to `last`, were below
/// its log start `log_start` when the refetch thread came to read them back:
/// retention deleted them while they were parked, and they were never read.
pub(crate) fn parked_skipped(
    metrics: Option<&KafkaFeedMetrics>,
    topics: &Topics,
    tp: &Tp,
    units: u64,
    (first, last): (i64, i64),
    log_start: i64,
) {
    count_skipped(metrics, topics, tp, units);
    tracing::warn!(
        topic = &*tp.topic,
        partition = tp.partition,
        units,
        first,
        last,
        log_start,
        "parked units were deleted before the feed could read them back; they were never read"
    );
}

fn count_skipped(metrics: Option<&KafkaFeedMetrics>, topics: &Topics, tp: &Tp, offsets: u64) {
    if let Some(m) = metrics {
        m.offsets_skipped(tp, topics).increment(offsets);
    }
}

/// A move to the retry or dead-letter topic was confirmed.
pub(crate) fn moved(metrics: Option<&KafkaFeedMetrics>, moving: &Move, clock: &dyn Clock) {
    let confirmed_in = moving.started.elapsed(clock);
    match moving.to {
        Destination::Retry => retry_written(metrics, moving, confirmed_in),
        Destination::DeadLetter(cause) => dead_lettered(metrics, moving, cause, confirmed_in),
    }
}

fn retry_written(metrics: Option<&KafkaFeedMetrics>, moving: &Move, confirmed_in: Duration) {
    if let Some(m) = metrics {
        m.retry_writes.increment(1);
    }
    tracing::debug!(
        unit = moving.shown_unit(),
        deliveries = moving.deliveries,
        ?confirmed_in,
        "a failed unit was written to the retry topic"
    );
}

fn dead_lettered(
    metrics: Option<&KafkaFeedMetrics>,
    moving: &Move,
    cause: Cause,
    confirmed_in: Duration,
) {
    if let Some(m) = metrics {
        m.dead_letter_writes(cause).increment(1);
    }
    tracing::info!(
        unit = moving.shown_unit(),
        deliveries = moving.deliveries,
        cause = &*cause.value(),
        ?confirmed_in,
        "a message was written to the dead-letter topic"
    );
}
