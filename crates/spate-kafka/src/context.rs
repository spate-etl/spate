//! Consumer context: rebalance interception, statistics capture and the
//! text of the latest consumer error.
//!
//! The framework needs rebalances to complete only after the pipeline has
//! drained and committed, but librdkafka runs the rebalance callback inside
//! `poll()` on the controller thread, the same thread that must orchestrate
//! the drain. The escape hatch is librdkafka's deferred-acknowledgment
//! protocol: for the **assignment and revocation events** the callback may
//! return without calling `assign`/`unassign`; the rebalance then stays in
//! progress until the application calls them later.
//! [`SourceHooks::rebalance`] records those two as intents, and
//! [`KafkaSource::poll_events`](crate::KafkaSource) performs the
//! assign/pause/split (assignments) or barrier-drain/commit/unassign
//! (revocations) choreography from the controller thread.
//!
//! The **arbitrary-error event** has no deferred form: librdkafka's contract
//! requires `assign(NULL)` in response, and an unacknowledged error leaves
//! the member mid-rebalance for the life of the process. The callback
//! therefore completes that one inline (`unassign`) and records the error
//! intent for `poll_events` to surface, the one sanctioned exception on
//! the normal-operation path to "the callback never acknowledges".

use crate::client::{ConsumerHooks, Hooks, SpateContext, log_error};
use rdkafka::TopicPartitionList;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::statistics::Statistics;
use rdkafka::types::RDKafkaRespErr;
use spate_core::hash::FastMap;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, ThreadId};

/// A rebalance event recorded by the callback, consumed by `poll_events`.
#[derive(Debug)]
pub(crate) enum Intent {
    /// Partitions offered to this member. Not yet accepted: `poll_events`
    /// splits their queues, pauses them, calls `assign`, then pause → resume.
    Assign(TopicPartitionList),
    /// Partitions being taken away. Not yet released: `poll_events`
    /// surfaces `LanesRevoked`, the runtime drains and commits, and the
    /// next `poll_events` call completes with `unassign`.
    Revoke(TopicPartitionList),
    /// Rebalance error reported by librdkafka. The callback has already
    /// synchronized state with `unassign` (the contract for an event that
    /// is neither assign nor revoke), so the member owns nothing when this
    /// intent is consumed; `poll_events` surfaces the lane revocation and
    /// then reports the classified error.
    Error(rdkafka::error::RDKafkaErrorCode),
}

impl Intent {
    /// The variant name, for the intent-pileup log line.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Intent::Assign(_) => "assign",
            Intent::Revoke(_) => "revoke",
            Intent::Error(_) => "error",
        }
    }
}

/// The context the source's consumer, and the feed's consumers, run under.
pub(crate) type SourceContext = SpateContext<SourceHooks>;

/// Shared state between the librdkafka callbacks and [`KafkaSource`].
#[derive(Debug, Default)]
pub(crate) struct SourceHooks {
    pub(crate) intents: Mutex<VecDeque<Intent>>,
    pub(crate) stats: Mutex<Option<Box<Statistics>>>,
    /// Set when the source is shutting down. From then on the rebalance
    /// callback does not defer: it completes a revocation with `unassign` and
    /// leaves an assignment to close. Consumer close triggers a final revoke
    /// *inside* `BaseConsumer::drop`'s close-poll loop, where no `poll_events`
    /// call will ever run to complete a deferred intent; deferring there
    /// deadlocks the drop forever.
    pub(crate) closing: AtomicBool,
    /// Set when a message reached the main queue and its partition is rewound.
    /// The offsets below the position then include one a lane has not issued,
    /// so this client's lanes stop committing past markers for its life.
    rewound: AtomicBool,
    /// The latest error callback's code and text, per polling thread.
    /// librdkafka runs the callback on the thread whose poll then returns
    /// the same event as an error. The text is kept whole, since the poll
    /// error is classed on it, and cut where a reason quotes it.
    last_error: Mutex<FastMap<ThreadId, (RDKafkaErrorCode, String)>>,
}

impl SourceHooks {
    /// Latch [`rewound`](Self::rewound).
    pub(crate) fn mark_rewound(&self) {
        self.rewound.store(true, Ordering::Release);
    }

    /// Whether a main-queue message has been rewound on this client.
    pub(crate) fn rewound(&self) -> bool {
        self.rewound.load(Ordering::Acquire)
    }

    /// The latest statistics snapshot, if one arrived since the last call.
    pub(crate) fn take_stats(&self) -> Option<Box<Statistics>> {
        self.stats.lock().expect("stats lock").take()
    }

    /// The text of this thread's latest error callback, when its code is
    /// `code`. The entry is removed either way.
    pub(crate) fn take_error(&self, code: RDKafkaErrorCode) -> Option<String> {
        let (seen, text) = self
            .last_error
            .lock()
            .expect("error lock")
            .remove(&thread::current().id())?;
        (seen == code).then_some(text)
    }
}

impl Hooks for SourceHooks {
    fn stats(&self, statistics: Statistics) {
        // Latest wins; the source's controller thread or the thread
        // polling the feed's client drains it.
        *self.stats.lock().expect("stats lock") = Some(Box::new(statistics));
    }

    fn error(&self, error: rdkafka::error::KafkaError, reason: &str, instance: Option<usize>) {
        log_error(&error, reason, instance);
        if let Some(code) = error.rdkafka_error_code() {
            self.last_error
                .lock()
                .expect("error lock")
                .insert(thread::current().id(), (code, reason.to_owned()));
        }
    }
}

impl ConsumerHooks for SourceHooks {
    /// Full override of the rebalance handler. Assignment and revocation
    /// events are recorded and returned WITHOUT acknowledgment (no
    /// `assign`/`unassign`), deferring completion to the controller-side
    /// choreography described in the module docs. The arbitrary-error event
    /// is completed inline with `unassign`, since it has no deferred form
    /// (see the module docs), and only its code is recorded.
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<SourceContext>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        if self.closing.load(Ordering::Acquire) {
            // Close leaves the group from an unanswered assignment, and a
            // blocking `assign` posted as the group terminates can wait forever
            // on a reply librdkafka never sends.
            if err == RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS {
                return;
            }
            // Nothing is consuming any more; the drain/commit choreography
            // has already run (or been abandoned by policy).
            if let Err(e) = base_consumer.unassign() {
                tracing::warn!(error = %e, "rebalance completion during close failed");
            }
            return;
        }
        let intent = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => Intent::Assign(tpl.clone()),
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => Intent::Revoke(tpl.clone()),
            other => {
                // An arbitrary rebalance failure. librdkafka's contract
                // (`rd_kafka_conf_set_rebalance_cb`) requires the
                // application to call `rd_kafka_assign(rk, NULL)` here to
                // synchronize state. Unlike assign/revoke, which stay
                // legally in progress until completed, deferring it leaves
                // the member wedged mid-rebalance forever: no rejoin, no
                // fresh assignment, until the process restarts.
                if let Err(e) = base_consumer.unassign() {
                    tracing::warn!(error = %e, "unassign after a rebalance error failed");
                }
                let code: rdkafka::error::RDKafkaErrorCode = other.into();
                Intent::Error(code)
            }
        };
        self.intents.lock().expect("intent lock").push_back(intent);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Consumer as Role;
    use crate::{KafkaSourceConfig, KafkaStoreConfig};
    use rdkafka::client::ClientContext;
    use rdkafka::consumer::ConsumerContext;

    /// A lazily-connecting consumer built by the factory; no broker is
    /// contacted (assign/unassign/assignment are local operations).
    fn consumer() -> BaseConsumer<SourceContext> {
        consumer_numbered(None)
    }

    /// [`consumer`] as the source's consumer `instance`.
    fn consumer_numbered(instance: Option<usize>) -> BaseConsumer<SourceContext> {
        let cfg = KafkaSourceConfig::new("orders", "ctx-test");
        let store = KafkaStoreConfig::new("127.0.0.1:1");
        cfg.base(&store, false)
            .create(&Role(&cfg, instance), SourceHooks::default())
            .expect("consumer")
    }

    /// The contract this pins (librdkafka `rd_kafka_conf_set_rebalance_cb`):
    /// a rebalance event that is neither assign nor revoke must be answered
    /// with `assign(NULL)` to synchronize state. A handler that only records
    /// the error leaves the member mid-rebalance forever, with no rejoin
    /// until the process restarts.
    #[test]
    fn an_arbitrary_rebalance_error_unassigns_and_queues_the_code() {
        let consumer = consumer();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition("orders", 0);
        consumer.assign(&tpl).expect("local assign");
        assert_eq!(consumer.assignment().expect("assignment").count(), 1);

        let mut cb_tpl = TopicPartitionList::new();
        consumer.context().rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
            &mut cb_tpl,
        );

        assert_eq!(
            consumer.assignment().expect("assignment").count(),
            0,
            "the error arm must synchronize state with unassign"
        );
        let intents = consumer.context().intents.lock().expect("intent lock");
        assert!(
            matches!(
                intents.front(),
                Some(Intent::Error(
                    rdkafka::error::RDKafkaErrorCode::RebalanceInProgress
                ))
            ),
            "the typed code is queued for poll_events: {intents:?}"
        );
    }

    /// A closing consumer completes a revoke inside the callback, leaves an
    /// assign to close, and queues no intent, so the close inside
    /// `BaseConsumer::drop` can finish. Regression for #1683.
    #[test]
    fn a_closing_context_completes_a_revocation_and_leaves_an_assignment() {
        let consumer = consumer();
        consumer.context().closing.store(true, Ordering::Release);
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition("orders", 0);
        consumer.context().rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS,
            &mut tpl,
        );
        assert_eq!(consumer.assignment().expect("assignment").count(), 0);
        consumer.assign(&tpl).expect("local assign");
        // An assign event calls nothing, so it does not release this either.
        consumer.context().rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS,
            &mut tpl,
        );
        assert_eq!(consumer.assignment().expect("assignment").count(), 1);
        consumer.context().rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS,
            &mut tpl,
        );
        assert_eq!(consumer.assignment().expect("assignment").count(), 0);
        assert!(
            consumer
                .context()
                .intents
                .lock()
                .expect("intent lock")
                .is_empty(),
            "a closing consumer queues no intent"
        );
    }

    /// Assign and revoke events keep deferring: the callback records the
    /// intent and leaves the rebalance legally in progress (no assign or
    /// unassign call) for the controller-side choreography to complete.
    #[test]
    fn assign_and_revoke_events_stay_deferred() {
        let consumer = consumer();
        let mut cb_tpl = TopicPartitionList::new();
        cb_tpl.add_partition("orders", 0);
        consumer.context().rebalance(
            &consumer,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS,
            &mut cb_tpl,
        );
        assert_eq!(
            consumer.assignment().expect("assignment").count(),
            0,
            "an assign event must not be accepted from the callback"
        );
        let kinds: Vec<&'static str> = consumer
            .context()
            .intents
            .lock()
            .expect("intent lock")
            .iter()
            .map(Intent::kind)
            .collect();
        assert_eq!(kinds, vec!["assign"]);
    }

    /// A rejection whose deciding text lies past the quote bound is kept
    /// whole for the source's and the feed's poll errors to class Fatal, and
    /// each reason quotes the text cut.
    #[test]
    fn a_long_rejection_is_classed_whole_and_quoted_cut() {
        use rdkafka::error::KafkaError;
        use spate_core::error::ErrorClass;
        let consumer = consumer();
        let ctx = consumer.context();
        let (text, quoted) = crate::testutil::late_tls_rejection();
        let polled = KafkaError::MessageConsumption(RDKafkaErrorCode::SSL);

        ctx.error(KafkaError::Global(RDKafkaErrorCode::SSL), &text);
        let taken = ctx.take_error(RDKafkaErrorCode::SSL);
        let error = crate::error::poll_error("consumer poll", &polled, false, taken.as_deref());
        assert_eq!(error.class(), ErrorClass::Fatal);
        assert_eq!(error.reason(), format!("consumer poll: {quoted}"));

        ctx.error(KafkaError::Global(RDKafkaErrorCode::SSL), &text);
        let taken = ctx.take_error(RDKafkaErrorCode::SSL);
        let (class, error) =
            crate::error::poll_feed_error("consumer poll", &polled, false, taken.as_deref());
        assert_eq!(class, ErrorClass::Fatal);
        assert_eq!(error.reason(), format!("consumer poll: {quoted}"));
    }

    /// A thread takes the text of its own latest error, once, and only
    /// under the code it polled.
    #[test]
    fn take_error_pairs_by_thread_and_code() {
        let consumer = consumer();
        let ctx = consumer.context();
        let error = |code| rdkafka::error::KafkaError::Global(code);
        ctx.error(error(RDKafkaErrorCode::SSL), "handshake");
        thread::scope(|s| {
            s.spawn(|| {
                assert_eq!(ctx.take_error(RDKafkaErrorCode::SSL), None);
                ctx.error(error(RDKafkaErrorCode::AllBrokersDown), "down");
            });
        });

        assert_eq!(
            ctx.take_error(RDKafkaErrorCode::SSL).as_deref(),
            Some("handshake")
        );
        assert_eq!(ctx.take_error(RDKafkaErrorCode::SSL), None, "taken once");

        ctx.error(error(RDKafkaErrorCode::SSL), "handshake");
        assert_eq!(ctx.take_error(RDKafkaErrorCode::AllBrokersDown), None);
        assert_eq!(
            ctx.take_error(RDKafkaErrorCode::SSL),
            None,
            "a mismatched take removes the entry"
        );
    }

    /// A numbered consumer's context writes its index as the `consumer`
    /// field on each error and forwarded line, and an unnumbered one writes
    /// no such field. The hook still records the text `poll_error` takes.
    /// Regression for #1658.
    #[test]
    fn the_source_context_names_its_consumer() {
        use rdkafka::config::RDKafkaLogLevel;
        let error = |code| rdkafka::error::KafkaError::Global(code);
        for (instance, field) in [(Some(2), Some("consumer=2")), (None, None)] {
            let consumer = consumer_numbered(instance);
            let ctx = consumer.context();
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                ctx.error(error(RDKafkaErrorCode::SSL), "handshake refused");
                ctx.error(error(RDKafkaErrorCode::AllBrokersDown), "brokers down");
                ctx.log(RDKafkaLogLevel::Warning, "FAIL", "connect refused");
            });
            let texts = ["handshake refused", "brokers down", "connect refused"];
            assert_eq!(lines.len(), texts.len(), "{instance:?}: {lines:#?}");
            for (line, text) in lines.iter().zip(texts) {
                assert!(line.contains(text), "{instance:?}: {line}");
                match field {
                    Some(field) => assert!(line.contains(field), "{instance:?}: {line}"),
                    None => assert!(!line.contains("consumer="), "{instance:?}: {line}"),
                }
            }
            assert_eq!(
                ctx.take_error(RDKafkaErrorCode::AllBrokersDown).as_deref(),
                Some("brokers down")
            );
        }
    }
}
