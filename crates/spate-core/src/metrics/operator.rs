//! Operator-stage handles (`spate_operator_*`).

use super::family::MetricLabel;
use super::labels::ComponentLabels;
use super::names::{self, families};
use metrics::{Counter, Histogram, SharedString};
use std::time::Duration;

/// Why an operator removed a record, the `reason` label of
/// `spate_operator_records_dropped_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OperatorDropReason {
    /// A predicate removed it.
    Filtered,
    /// The `Skip` error policy dropped it.
    SkipPolicy,
    /// It matched no split branch, and the `unmatched` policy is `Skip`.
    Unrouted,
}

impl OperatorDropReason {
    fn label(self) -> &'static str {
        match self {
            OperatorDropReason::Filtered => "filtered",
            OperatorDropReason::SkipPolicy => "skip_policy",
            OperatorDropReason::Unrouted => "unrouted",
        }
    }
}

impl MetricLabel for OperatorDropReason {
    const KEY: &'static str = names::L_REASON;

    fn value(&self) -> SharedString {
        self.label().into()
    }
}

/// What a stage did with an error, the `error_type` label of
/// `spate_operator_errors_total`.
///
/// A stage carries no error class of its own, so the retryable class is counted
/// in the sink's `spate_sink_errors_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OperatorErrorType {
    /// The `Skip` error policy dropped the record.
    RecordLevel,
    /// The failure stopped the pipeline.
    Fatal,
}

impl OperatorErrorType {
    fn label(self) -> &'static str {
        match self {
            OperatorErrorType::RecordLevel => "record_level",
            OperatorErrorType::Fatal => "fatal",
        }
    }
}

impl MetricLabel for OperatorErrorType {
    const KEY: &'static str = names::L_ERROR_TYPE;

    fn value(&self) -> SharedString {
        self.label().into()
    }
}

/// Operator-stage handles (`spate_operator_*`).
#[derive(Debug)]
pub struct OperatorMetrics {
    records_in: Counter,
    records_out: Counter,
    dropped_filtered: Counter,
    dropped_skip: Counter,
    dropped_unrouted: Counter,
    err_record: Counter,
    err_fatal: Counter,
    batch_duration: Histogram,
}

impl OperatorMetrics {
    /// Resolve all operator handles.
    pub fn new(labels: &ComponentLabels) -> Self {
        let dropped = |reason: OperatorDropReason| {
            labels.counter(&families::OPERATOR_RECORDS_DROPPED_TOTAL, reason)
        };
        let errors = |error_type: OperatorErrorType| {
            labels.counter(&families::OPERATOR_ERRORS_TOTAL, error_type)
        };
        OperatorMetrics {
            records_in: labels.counter(&families::OPERATOR_RECORDS_IN_TOTAL, ()),
            records_out: labels.counter(&families::OPERATOR_RECORDS_OUT_TOTAL, ()),
            dropped_filtered: dropped(OperatorDropReason::Filtered),
            dropped_skip: dropped(OperatorDropReason::SkipPolicy),
            dropped_unrouted: dropped(OperatorDropReason::Unrouted),
            err_record: errors(OperatorErrorType::RecordLevel),
            err_fatal: errors(OperatorErrorType::Fatal),
            batch_duration: labels.histogram(&families::OPERATOR_BATCH_DURATION_SECONDS, ()),
        }
    }

    /// Record one processed batch.
    #[inline]
    pub fn batch(&self, records_in: u64, records_out: u64, d: Duration) {
        self.records_in.increment(records_in);
        self.records_out.increment(records_out);
        self.batch_duration.record(d.as_secs_f64());
    }

    /// Count records removed by a predicate.
    #[inline]
    pub fn filtered(&self, n: u64) {
        self.dropped_filtered.increment(n);
    }

    /// Count records dropped by the Skip error policy.
    #[inline]
    pub fn skipped(&self, n: u64) {
        self.dropped_skip.increment(n);
    }

    /// Count records dropped because they matched no split-sink branch and
    /// the split's `unmatched` policy is `Skip`.
    #[inline]
    pub fn unrouted(&self, n: u64) {
        self.dropped_unrouted.increment(n);
    }

    /// Count records whose failure the Skip error policy dropped.
    #[inline]
    pub fn record_errors(&self, n: u64) {
        self.err_record.increment(n);
    }

    /// Count one failure that stopped the pipeline.
    #[inline]
    pub fn fatal_error(&self) {
        self.err_fatal.increment(1);
    }
}
