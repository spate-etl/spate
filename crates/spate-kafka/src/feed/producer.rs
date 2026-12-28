//! The feed producer's hooks: delivery reports, statistics translated into
//! the feed's families, and librdkafka's errors.

use super::Core;
use super::leader::LeaderCheck;
use super::write::{Failure, Write};
use crate::client::{Hooks, ProducerHooks, SpateContext, log_error};
use rdkafka::message::DeliveryResult;
use rdkafka::statistics::Statistics;
use spate_core::error::{REPLY_TEXT_MAX_CHARS, cut_to};
use spate_core::feed::{FeedError, FeedErrorKind};
use std::sync::{Arc, Mutex};

/// The context the feed's producer runs under.
pub(crate) type FeedProducerContext = SpateContext<FeedProducerHooks>;

/// The hooks of the feed's producer. Its callbacks run on the producer's
/// poll thread and take the feed's state lock only briefly.
#[derive(Debug)]
pub(crate) struct FeedProducerHooks {
    core: Arc<Core>,
    /// Follows the feed's topics for a partition left off its leader. Locked
    /// because the poll thread and a flush can each serve a snapshot.
    leaders: Mutex<LeaderCheck>,
}

impl FeedProducerHooks {
    pub(crate) fn new(core: Arc<Core>) -> FeedProducerHooks {
        let leaders = Mutex::new(LeaderCheck::producer(&core, core.write_limit));
        FeedProducerHooks { core, leaders }
    }
}

impl Hooks for FeedProducerHooks {
    /// Translate the snapshot, and stop the feed on a partition left off its
    /// leader, written to or not: its next write could not succeed.
    fn stats(&self, statistics: Statistics) {
        self.core.publish_producer_stats(&statistics);
        let stuck = super::slot(&self.leaders).stuck(&statistics, |_, _| true);
        if let Some(error) = stuck {
            self.core.latch_running(error);
        }
    }

    /// Log the error, and stop the feed on a fatal producer error or a
    /// [`rejection`](crate::error::rejection), quoting `reason` cut to
    /// [`REPLY_TEXT_MAX_CHARS`]. librdkafka raises a fatal error before it
    /// purges the queue, so the latch is in place when the purged writes
    /// settle and every later publish fails with the cause.
    fn error(&self, error: rdkafka::error::KafkaError, reason: &str, instance: Option<usize>) {
        log_error(&error, reason, instance);
        let stopped = match error.rdkafka_error_code() {
            Some(code) if crate::error::ends_idempotent_producer(code) => {
                "the feed's producer stopped"
            }
            Some(code) if crate::error::rejection(code, reason) => {
                "the client's credential or TLS handshake was rejected"
            }
            _ => return,
        };
        self.core.latch_error(
            FeedError::new(
                FeedErrorKind::Fatal,
                format!("{stopped}: {}", cut_to(reason, REPLY_TEXT_MAX_CHARS)),
            )
            .with_source(error),
        );
    }
}

impl ProducerHooks for FeedProducerHooks {
    type DeliveryOpaque = Box<Write>;

    fn delivery(&self, result: &DeliveryResult<'_>, write: Box<Write>) {
        let outcome = match result {
            Ok(_) => Ok(()),
            Err((error, _)) => Err(Failure::of(error)),
        };
        self.core.settle(*write, outcome);
    }
}
