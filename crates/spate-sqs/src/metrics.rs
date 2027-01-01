//! The SQS feed's own metric families, registered through the [`Meter`] the
//! runtime hands the feed (backend `sqs`, role `feed` → `spate_sqs_feed_*`).
//!
//! Every handle is resolved once, when the feed is given its `Meter`, and the
//! feed's tasks select one by `match` at each batch call. Nothing resolves a
//! name per event.

use crate::config::COMPONENT_TYPE;
use crate::error::code_is;
use spate_core::metrics::{Counter, FeedOp, Meter, MetricLabel};
use spate_core::{metric, metric_label};

metric_label! {
    /// Why SQS refused to extend one entry.
    pub(crate) enum Refusal: "code" {
        ReceiptHandleIsInvalid = "ReceiptHandleIsInvalid",
        MessageNotInflight = "MessageNotInflight",
        /// Any other code, an empty one included.
        Other = "other",
    }
}

metric! {
    in COMPONENT_TYPE.feed;

    /// Renewals that SQS refused, one for each unit. With a code other than
    /// `other`, the worker lost the unit, and SQS can give it to another
    /// worker.
    EXTENSIONS_REFUSED_TOTAL: CounterFamily<Refusal> = "extensions_refused_total";
    /// Failed units that the feed stopped trying to return to the queue,
    /// because their `visibility` was ending. SQS returns them when it ends.
    FAILS_DROPPED_TOTAL: CounterFamily<()> = "fails_dropped_total";
    /// Calls that the feed sent again. The retries of the AWS SDK are not
    /// counted.
    RETRIES_TOTAL: CounterFamily<FeedOp> = "retries_total";
}

impl Refusal {
    /// The refusal SQS's `code` names, bare or with its
    /// `AWS.SimpleQueueService.` prefix.
    pub(crate) fn of(code: &str) -> Refusal {
        [Refusal::ReceiptHandleIsInvalid, Refusal::MessageNotInflight]
            .into_iter()
            .find(|refusal| code_is(code, &refusal.value()))
            .unwrap_or(Refusal::Other)
    }

    /// Whether the receipt no longer holds the message.
    pub(crate) fn takes_unit(self) -> bool {
        self != Refusal::Other
    }
}

/// Pre-registered `spate_sqs_feed_*` handles.
#[derive(Debug)]
pub(crate) struct SqsFeedMetrics {
    refused_receipt_handle_is_invalid: Counter,
    refused_message_not_inflight: Counter,
    refused_other: Counter,
    /// Fails the feed accepted and gave up unsent at their unit's deadline.
    fails_dropped: Counter,
    /// Calls sent again, one per [`FeedOp`], indexed by `op as usize`.
    retried: [Counter; FeedOp::ALL.len()],
}

impl SqsFeedMetrics {
    /// Resolve every family under `meter`.
    pub(crate) fn new(meter: &Meter) -> SqsFeedMetrics {
        let refused = |refusal| meter.counter(&EXTENSIONS_REFUSED_TOTAL, refusal);
        SqsFeedMetrics {
            refused_receipt_handle_is_invalid: refused(Refusal::ReceiptHandleIsInvalid),
            refused_message_not_inflight: refused(Refusal::MessageNotInflight),
            refused_other: refused(Refusal::Other),
            fails_dropped: meter.counter(&FAILS_DROPPED_TOTAL, ()),
            retried: FeedOp::ALL.map(|op| meter.counter(&RETRIES_TOTAL, op)),
        }
    }

    /// Count one extension SQS refused for `refusal`.
    pub(crate) fn refused(&self, refusal: Refusal) {
        let counter = match refusal {
            Refusal::ReceiptHandleIsInvalid => &self.refused_receipt_handle_is_invalid,
            Refusal::MessageNotInflight => &self.refused_message_not_inflight,
            Refusal::Other => &self.refused_other,
        };
        counter.increment(1);
    }

    /// Count one call to `op` sent again.
    pub(crate) fn retried(&self, op: FeedOp) {
        self.retried[op as usize].increment(1);
    }

    /// Count `fails` the feed accepted and gave up unsent.
    pub(crate) fn dropped_fails(&self, fails: u64) {
        self.fails_dropped.increment(fails);
    }
}
