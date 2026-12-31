//! Deserializer-stage handles (`spate_deser_*`).

use super::family::MetricLabel;
use super::labels::{ComponentLabels, Outcome};
use super::names::{self, families};
use metrics::{Counter, Histogram, SharedString};
use std::time::Duration;

/// Why the deserializer dropped a payload, the `reason` label of
/// `spate_deser_records_dropped_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeserDropReason {
    /// The `Skip` error policy dropped it.
    SkipPolicy,
}

impl DeserDropReason {
    fn label(self) -> &'static str {
        match self {
            DeserDropReason::SkipPolicy => "skip_policy",
        }
    }
}

impl MetricLabel for DeserDropReason {
    const KEY: &'static str = names::L_REASON;

    fn value(&self) -> SharedString {
        self.label().into()
    }
}

/// Deserializer-stage handles (`spate_deser_*`).
#[derive(Debug)]
pub struct DeserMetrics {
    ok: Counter,
    errors: Counter,
    dropped_skip: Counter,
    not_ready: Counter,
    batch_duration: Histogram,
}

impl DeserMetrics {
    /// Resolve all deserializer handles.
    pub fn new(labels: &ComponentLabels) -> Self {
        let records = |outcome: Outcome| labels.counter(&families::DESER_RECORDS_TOTAL, outcome);
        DeserMetrics {
            ok: records(Outcome::Ok),
            errors: records(Outcome::Error),
            dropped_skip: labels.counter(
                &families::DESER_RECORDS_DROPPED_TOTAL,
                DeserDropReason::SkipPolicy,
            ),
            not_ready: labels.counter(&families::DESER_NOT_READY_REPLAYS_TOTAL, ()),
            batch_duration: labels.histogram(&families::DESER_BATCH_DURATION_SECONDS, ()),
        }
    }

    /// Record one deserialized batch: emitted records, failed payloads,
    /// and time spent.
    #[inline]
    pub fn batch(&self, ok: u64, errors: u64, d: Duration) {
        self.ok.increment(ok);
        if errors > 0 {
            self.errors.increment(errors);
        }
        self.batch_duration.record(d.as_secs_f64());
    }

    /// Count payloads dropped by the Skip policy.
    #[inline]
    pub fn dropped(&self, n: u64) {
        self.dropped_skip.increment(n);
    }

    /// Count not-ready replays (payloads waiting on an upstream
    /// dependency such as a schema fetch).
    #[inline]
    pub fn not_ready(&self, n: u64) {
        self.not_ready.increment(n);
    }
}
