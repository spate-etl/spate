//! Classification of librdkafka consumer and producer errors into framework
//! error classes.
//!
//! librdkafka surfaces transient and permanent conditions through the same
//! `poll` return value. Treating every poll error as [`ErrorClass::Retryable`]
//! means a permanent, operator-actionable failure (an ACL revoked underneath
//! a running consumer, a deleted or invalid topic, an unsupported protocol)
//! is retried forever while the health probe stays green and the pipeline
//! silently delivers nothing. This module maps clearly-permanent rdkafka
//! error codes, and a TLS rejection named in librdkafka's error text, to
//! [`ErrorClass::Fatal`] so the driver fails fast, while keeping transient
//! codes (transport hiccups, leader elections, coordinator churn) retryable.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use spate_core::error::{
    ErrorClass, REPLY_TEXT_MAX_CHARS, SourceError, TLS_REJECTION_ALERTS, cut_to,
};
use spate_core::feed::{FeedError, FeedErrorKind};

/// Render a client-creation error without any rejected property value.
///
/// A config rejection names the property and librdkafka's result code. A
/// creation failure reports that librdkafka's detail text is withheld.
pub(crate) fn redacted_client_error(e: &KafkaError) -> String {
    match e {
        KafkaError::ClientConfig(res, _, key, _) => {
            format!("Client config error: librdkafka rejected the value of {key} ({res:?})")
        }
        KafkaError::ClientCreation(_) => {
            "Client creation error (librdkafka detail withheld)".to_string()
        }
        other => other.to_string(),
    }
}

/// What a failure to settle a partition's start position does to the offer it
/// belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StartFailure {
    /// The group has moved past this member or waits for it to rejoin, so the
    /// offer is discarded.
    Discard,
    /// The offer is kept and tried again.
    Retry,
    /// The run stops.
    Fatal,
}

/// Classify an error from reading, listing or committing a start position.
///
/// Reads as before startup: a broker can answer `UnknownTopicOrPartition` for a
/// partition just added to the topic, and a deleted topic fails the source at
/// its next poll or at the assignment deadline.
pub(crate) fn classify_start_error(code: RDKafkaErrorCode) -> StartFailure {
    match code {
        // A rebalance can wait on this member, which rejoins only once its offer
        // is answered, so retrying while holding the offer can never clear it.
        RDKafkaErrorCode::IllegalGeneration
        | RDKafkaErrorCode::UnknownMemberId
        | RDKafkaErrorCode::RebalanceInProgress => StartFailure::Discard,
        code => match classify_consumer_error(code, false) {
            ErrorClass::Fatal => StartFailure::Fatal,
            _ => StartFailure::Retry,
        },
    }
}

/// [`classify_consumer_error`] for a client error. One that carries no code
/// is Retryable.
pub(crate) fn classify_kafka_error(e: &KafkaError, after_startup: bool) -> ErrorClass {
    e.rdkafka_error_code()
        .map_or(ErrorClass::Retryable, |code| {
            classify_consumer_error(code, after_startup)
        })
}

/// Classify a single librdkafka consumer/queue error code.
///
/// `after_startup` gates [`RDKafkaErrorCode::UnknownTopicOrPartition`]:
/// before the first partition assignment it is a benign
/// metadata-propagation race (the source's startup deadline guards that
/// window), but once partitions are owned it means the topic was deleted
/// under a live consumer and can never recover on retry. A running feed asks
/// the cluster again before it decides that
/// ([`unknown_topic`](crate::feed::unknown_topic)).
pub(crate) fn classify_consumer_error(code: RDKafkaErrorCode, after_startup: bool) -> ErrorClass {
    use RDKafkaErrorCode as C;
    match code {
        // Authorization / authentication: an ACL was revoked or the
        // credentials are wrong. Retrying the identical request can never
        // start succeeding without operator action.
        C::TopicAuthorizationFailed
        | C::GroupAuthorizationFailed
        | C::ClusterAuthorizationFailed
        | C::TransactionalIdAuthorizationFailed
        | C::Authentication
        | C::SaslAuthenticationFailed
        | C::UnsupportedSASLMechanism
        | C::IllegalSASLState
        | C::SecurityDisabled
        // The request is structurally impossible to serve as configured:
        // an invalid topic name, or a broker/protocol mismatch.
        | C::InvalidTopic
        | C::UnsupportedVersion
        | C::UnsupportedForMessageFormat
        // A fetched batch this build cannot read: a compression codec
        // librdkafka was built without, or an unknown message format. A retry
        // refetches the same batch, or librdkafka skips the message.
        | C::NotImplemented
        // A fetched batch whose codec is known but whose payload does not
        // decompress. A retry refetches the same bytes.
        | C::BadCompression
        // A partition with no committed offset, or a fetch out of range, under
        // `auto.offset.reset: error`. librdkafka stops fetching the partition
        // once it reports this.
        | C::AutoOffsetReset => ErrorClass::Fatal,
        // A partition that vanished after we already owned it: the topic was
        // deleted. Before startup this is just metadata catching up.
        C::UnknownTopicOrPartition if after_startup => ErrorClass::Fatal,
        // Everything else (transport, leader elections, coordinator churn)
        // is transient.
        _ => ErrorClass::Retryable,
    }
}

/// Whether `code` ends an idempotent producer for good: librdkafka's own
/// fatal error, or a cause it makes fatal for such a producer. rdkafka
/// reports a fatal error under its cause's code, `Fenced` among them, the
/// code librdkafka gives a producer id refused for an old epoch.
pub(crate) fn ends_idempotent_producer(code: RDKafkaErrorCode) -> bool {
    use RDKafkaErrorCode as C;
    matches!(
        code,
        C::Fatal
            | C::ClusterAuthorizationFailed
            | C::OutOfOrderSequenceNumber
            | C::InvalidProducerEpoch
            | C::InvalidProducerIdMapping
            | C::UnknownProducerId
            | C::Fenced
            | C::Inconsistent
            | C::GaplessGuarantee
    )
}

/// The class of a failed produce or delivery report.
///
/// Fatal covers what retrying cannot heal: authorization and configuration
/// errors, an unknown topic, a topic the broker refuses, a message the
/// broker's limits reject, and the
/// idempotent producer's fenced/fatal states (retrying those would spin
/// until the stalled-watermark deadline instead of surfacing the cause).
/// Everything else (transport failures, timeouts, purges, and unknown codes)
/// is retryable: with idempotence enabled a re-produce is safe in-session,
/// and a batch replay costs duplicates, never loss.
pub(crate) fn classify_producer_error(code: Option<RDKafkaErrorCode>) -> ErrorClass {
    use RDKafkaErrorCode as C;
    match code {
        Some(
            C::UnknownTopicOrPartition
            | C::TopicAuthorizationFailed
            | C::Authentication
            | C::SaslAuthenticationFailed
            | C::InvalidRequiredAcks
            | C::InvalidTopic
            | C::MessageSizeTooLarge
            | C::PolicyViolation,
        ) => ErrorClass::Fatal,
        Some(code) if ends_idempotent_producer(code) => ErrorClass::Fatal,
        _ => ErrorClass::Retryable,
    }
}

/// Whether an error callback's `code` and `text` report a rejection: a SASL
/// authentication failure or a [`tls_rejection`]. An `Authentication` error
/// whose text says the SASL mechanism handshake failed on a local error, such
/// as the connection dropping, is no rejection.
pub(crate) fn rejection(code: RDKafkaErrorCode, text: &str) -> bool {
    match code {
        // librdkafka reports a SASL mechanism handshake that ended on a
        // local transport failure or timeout under this code too.
        RDKafkaErrorCode::Authentication => !text.contains("mechanism handshake failed: Local: "),
        RDKafkaErrorCode::SaslAuthenticationFailed => true,
        _ => tls_rejection(code, text),
    }
}

/// Whether an error callback's `code` and `text` report a TLS handshake the
/// client or the broker rejected.
///
/// The code is `SSL` or `BrokerTransportFailure`, and the text carries
/// OpenSSL's `certificate verify failed` or `SSL alert number N` with `N` in
/// [`TLS_REJECTION_ALERTS`].
pub(crate) fn tls_rejection(code: RDKafkaErrorCode, text: &str) -> bool {
    const ALERT: &str = "SSL alert number ";
    matches!(
        code,
        RDKafkaErrorCode::SSL | RDKafkaErrorCode::BrokerTransportFailure
    ) && (text.contains("certificate verify failed")
        || text.match_indices(ALERT).any(|(at, _)| {
            let rest = &text[at + ALERT.len()..];
            let digits = rest
                .find(|c: char| !c.is_ascii_digit())
                .map_or(rest, |end| &rest[..end]);
            digits
                .parse::<u8>()
                .is_ok_and(|alert| TLS_REJECTION_ALERTS.contains(&alert))
        }))
}

/// The reason a consumer/queue poll error reports: `prefix` and the error
/// callback's `text` when known, cut to [`REPLY_TEXT_MAX_CHARS`]. The error
/// itself is the source.
///
/// An error for a fetched batch this build cannot read or decompress also
/// names its likely cause, since the code reads only as "Not implemented" or
/// "Invalid compressed data".
///
/// A start inside a batch of an unknown message format reaches no error:
/// librdkafka fetches the batch again without a report, and the partition reads
/// nothing further.
pub(crate) fn poll_reason(prefix: &str, err: &KafkaError, text: Option<&str>) -> String {
    let note = match err.rdkafka_error_code() {
        Some(RDKafkaErrorCode::NotImplemented) => {
            " (a fetched batch uses a compression codec or message format this build cannot read)"
        }
        // librdkafka stops a zstd output buffer at the receive cap and
        // reports the batch as invalid compressed data.
        Some(RDKafkaErrorCode::BadCompression) => {
            " (a fetched batch does not decompress, or a zstd batch decompresses past \
             `receive.message.max.bytes`)"
        }
        _ => "",
    };
    match text {
        Some(text) => format!("{prefix}: {}{note}", cut_to(text, REPLY_TEXT_MAX_CHARS)),
        None => format!("{prefix}{note}"),
    }
}

/// The source error for a consumer/queue poll error: the class
/// [`classify_poll_error`] gives it, the reason [`poll_reason`] writes, and
/// the error as its source.
pub(crate) fn poll_error(
    prefix: &str,
    err: &KafkaError,
    after_startup: bool,
    text: Option<&str>,
) -> SourceError {
    SourceError::from_class(
        classify_poll_error(err, after_startup, text),
        poll_reason(prefix, err, text),
    )
    .with_source(err.clone())
}

/// The feed error for a consumer poll error, with the class
/// [`classify_poll_error`] gives it: `Fatal` for a fatal class and
/// `Retryable` otherwise, the reason [`poll_reason`] writes, and the error as
/// its source.
pub(crate) fn poll_feed_error(
    prefix: &str,
    err: &KafkaError,
    after_startup: bool,
    text: Option<&str>,
) -> (ErrorClass, FeedError) {
    let class = classify_poll_error(err, after_startup, text);
    let kind = if class == ErrorClass::Fatal {
        FeedErrorKind::Fatal
    } else {
        FeedErrorKind::Retryable
    };
    let error = FeedError::new(kind, poll_reason(prefix, err, text)).with_source(err.clone());
    (class, error)
}

/// Classify a [`KafkaError`] returned by a consumer/queue poll, defaulting to
/// [`ErrorClass::Retryable`] when the error carries no librdkafka code.
///
/// [`KafkaError::MessageConsumptionFatal`] is [`ErrorClass::Fatal`] whatever
/// its code: librdkafka has failed the client. `text` is the error callback's
/// text for the same event, when known; a [`tls_rejection`] in it is
/// [`ErrorClass::Fatal`], and an `Authentication` error whose text is no
/// [`rejection`] is [`ErrorClass::Retryable`]. With no text, `Authentication`
/// is [`ErrorClass::Fatal`].
///
/// [`RDKafkaErrorCode::BadMessage`], a message librdkafka reports as corrupt,
/// is [`ErrorClass::Fatal`]. librdkafka does not stop on it, and reports it
/// again on each fetch that reads it. For a message in format v0 or v1 it skips
/// the offset when the same fetch also returns a later readable message. For a
/// record batch in format v2 it either fetches the batch again or moves its
/// fetch position to an offset read from the wrong bytes, where
/// `auto.offset.reset` decides what is read next. A later delivery from the
/// partition could then commit past a record nobody read.
pub(crate) fn classify_poll_error(
    err: &KafkaError,
    after_startup: bool,
    text: Option<&str>,
) -> ErrorClass {
    if let KafkaError::MessageConsumptionFatal(_) = err {
        return ErrorClass::Fatal;
    }
    match err.rdkafka_error_code() {
        Some(RDKafkaErrorCode::BadMessage) => ErrorClass::Fatal,
        Some(code) if text.is_some_and(|text| tls_rejection(code, text)) => ErrorClass::Fatal,
        // A SASL handshake that ended on a local transport failure or timeout
        // refused nothing, and the next connection can pass.
        Some(code @ RDKafkaErrorCode::Authentication)
            if text.is_some_and(|text| !rejection(code, text)) =>
        {
            ErrorClass::Retryable
        }
        Some(code) => classify_consumer_error(code, after_startup),
        None => ErrorClass::Retryable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::codes_where;
    use crate::testutil::raw::{Raw as _, raw_config};
    use rdkafka::error::RDKafkaErrorCode as C;

    /// Pins the codes that discard an offer, and that a start is fatal on
    /// exactly the codes the consumer table calls fatal before startup.
    #[test]
    fn a_start_error_is_discarded_or_classed_by_the_consumer_table() {
        assert_eq!(
            codes_where(|code| classify_start_error(code) == StartFailure::Discard),
            [
                C::IllegalGeneration,
                C::UnknownMemberId,
                C::RebalanceInProgress,
            ]
        );
        assert_eq!(
            codes_where(|code| classify_start_error(code) == StartFailure::Fatal),
            codes_where(|code| classify_consumer_error(code, false) == ErrorClass::Fatal)
        );
    }

    /// Rejected values never reach the rendered error, whatever shape
    /// librdkafka quotes them in, and the property key stays.
    #[test]
    fn client_error_omits_the_value() {
        use rdkafka::consumer::BaseConsumer;

        let long = format!("hunter2{}", "x".repeat(600));
        let cases = [
            ("auto.offset.reset", "hunter2".to_string()),
            ("auto.offset.reset", " hunter2".to_string()),
            ("auto.offset.reset", long),
            ("debug", "all,hunter2".to_string()),
            ("partition.assignment.strategy", "hunter2".to_string()),
        ];
        for (key, value) in cases {
            let err = raw_config()
                .set("bootstrap.servers", "localhost:1")
                .set(key, &value)
                .build::<BaseConsumer>()
                .expect_err("value is rejected");
            let msg = redacted_client_error(&err);
            assert!(!msg.contains("unter2"), "{key}: {msg}");
        }
    }

    #[test]
    fn client_config_error_names_the_key() {
        use rdkafka::consumer::BaseConsumer;

        let err = raw_config()
            .set("bootstrap.servers", "localhost:1")
            .set("auto.offset.reset", "hunter2")
            .build::<BaseConsumer>()
            .expect_err("value is rejected");
        assert!(
            redacted_client_error(&err).contains("auto.offset.reset"),
            "{err}"
        );
    }

    /// Pins every code that is fatal to a consumer. A missing topic is fatal
    /// only after startup, because before it the broker's metadata can lag.
    #[test]
    fn the_consumer_table_is_fatal_on_exactly_these_codes() {
        assert_eq!(
            codes_where(|code| classify_consumer_error(code, false) == ErrorClass::Fatal),
            [
                C::BadCompression,
                C::NotImplemented,
                C::Authentication,
                C::AutoOffsetReset,
                C::InvalidTopic,
                C::TopicAuthorizationFailed,
                C::GroupAuthorizationFailed,
                C::ClusterAuthorizationFailed,
                C::UnsupportedSASLMechanism,
                C::IllegalSASLState,
                C::UnsupportedVersion,
                C::UnsupportedForMessageFormat,
                C::TransactionalIdAuthorizationFailed,
                C::SecurityDisabled,
                C::SaslAuthenticationFailed,
            ]
        );
        assert_eq!(
            codes_where(|code| {
                classify_consumer_error(code, true) != classify_consumer_error(code, false)
            }),
            [C::UnknownTopicOrPartition]
        );
        assert_eq!(
            classify_consumer_error(C::UnknownTopicOrPartition, true),
            ErrorClass::Fatal
        );
    }

    /// Pins every code that ends an idempotent producer.
    #[test]
    fn exactly_these_codes_end_an_idempotent_producer() {
        assert_eq!(
            codes_where(ends_idempotent_producer),
            [
                C::Fatal,
                C::Inconsistent,
                C::GaplessGuarantee,
                C::Fenced,
                C::ClusterAuthorizationFailed,
                C::OutOfOrderSequenceNumber,
                C::InvalidProducerEpoch,
                C::InvalidProducerIdMapping,
                C::UnknownProducerId,
            ]
        );
    }

    /// Pins every code that is fatal to a write: the codes that end an
    /// idempotent producer, and the ones listed here. An error with no code
    /// is retried.
    #[test]
    fn the_producer_table_adds_exactly_these_codes() {
        let fatal = |code| classify_producer_error(Some(code)) == ErrorClass::Fatal;
        assert_eq!(
            codes_where(|code| fatal(code) != ends_idempotent_producer(code)),
            [
                C::Authentication,
                C::UnknownTopicOrPartition,
                C::MessageSizeTooLarge,
                C::InvalidTopic,
                C::InvalidRequiredAcks,
                C::TopicAuthorizationFailed,
                C::PolicyViolation,
                C::SaslAuthenticationFailed,
            ]
        );
        assert!(fatal(C::Fatal));
        assert_eq!(classify_producer_error(None), ErrorClass::Retryable);
    }

    /// Pins where a poll error departs from the consumer table: a bad message
    /// is fatal, and so is a TLS code when its text carries a rejection.
    #[test]
    fn a_poll_error_departs_from_the_consumer_table_on_exactly_these_codes() {
        for after_startup in [false, true] {
            let class = |code, text| {
                classify_poll_error(&KafkaError::MessageConsumption(code), after_startup, text)
            };
            assert_eq!(
                codes_where(|code| {
                    class(code, None) != classify_consumer_error(code, after_startup)
                }),
                [C::BadMessage],
                "after_startup: {after_startup}"
            );
            assert_eq!(
                codes_where(|code| class(code, Some(ALERT_40)) != class(code, None)),
                codes_where(|code| tls_rejection(code, ALERT_40)),
                "after_startup: {after_startup}"
            );
        }
    }

    /// Pins the codes a rejection is read from: two whatever the text, and
    /// two more when the text carries a listed TLS alert.
    #[test]
    fn a_rejection_is_read_from_exactly_these_codes() {
        assert_eq!(
            codes_where(|code| rejection(code, "")),
            [C::Authentication, C::SaslAuthenticationFailed]
        );
        assert_eq!(
            codes_where(|code| tls_rejection(code, ALERT_40)),
            [C::BrokerTransportFailure, C::SSL]
        );
    }

    /// librdkafka's error text for a handshake the broker rejected with
    /// alert 40, at the default log level.
    const ALERT_40: &str = "ssl://127.0.0.1:54436/bootstrap: SSL handshake failed: \
        error:0A000410:SSL routines::ssl/tls alert handshake failure: SSL alert number 40 \
        (after 0ms in state SSL_HANDSHAKE)";

    /// A rejection is matched in each form librdkafka reports it: a listed
    /// alert during or after the handshake, and a broker certificate the
    /// client failed to verify.
    #[test]
    fn tls_rejection_matches_a_rejected_handshake() {
        for (code, text) in [
            (C::SSL, ALERT_40),
            (
                C::SSL,
                "ssl://127.0.0.1:54436/bootstrap: SSL handshake failed: error:0A000410:SSL \
                 routines::ssl/tls alert handshake failure: SSL alert number 40 (after 0ms in \
                 state SSL_HANDSHAKE, 1 identical error(s) suppressed)",
            ),
            // Alert 40 with no cipher suite in common, from a debug build of
            // OpenSSL that prefixes the source location.
            (
                C::SSL,
                "ssl://127.0.0.1:47104/bootstrap: SSL handshake failed: \
                 ssl/record/rec_layer_s3.c:918:ssl3_read_bytes error:0A000410:SSL \
                 routines::ssl/tls alert handshake failure: SSL alert number 40",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:54440/bootstrap: SSL handshake failed: error:0A00042E:SSL \
                 routines::tlsv1 alert protocol version: SSL alert number 70 (after 0ms in \
                 state SSL_HANDSHAKE)",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:47105/bootstrap: SSL handshake failed: \
                 ssl/statem/statem_clnt.c:2126:tls_post_process_server_certificate \
                 error:0A000086:SSL routines::certificate verify failed: broker certificate \
                 could not be verified, verify that ssl.ca.location is correctly configured \
                 or root CA certificates are installed (brew install openssl)",
            ),
            // TLS 1.3 refuses a missing client certificate after the
            // handshake, on the first read.
            (
                C::BrokerTransportFailure,
                "ssl://127.0.0.1:47101/bootstrap: Receive failed: \
                 ssl/record/rec_layer_s3.c:918:ssl3_read_bytes error:0A00045C:SSL \
                 routines::tlsv13 alert certificate required: SSL alert number 116",
            ),
        ] {
            assert!(tls_rejection(code, text), "{code:?}: {text}");
        }
    }

    /// A reset, a refused connection, a malformed record, an unlisted alert,
    /// a number outside the alert range and a listed alert under an
    /// unrelated code are not rejections.
    #[test]
    fn tls_rejection_leaves_other_failures_alone() {
        for (code, text) in [
            (
                C::BrokerTransportFailure,
                "127.0.0.1:1/bootstrap: Connect to ipv4#127.0.0.1:1 failed: Connection refused \
                 (after 0ms in state CONNECT)",
            ),
            (
                C::BrokerTransportFailure,
                "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: Disconnected: \
                 connection reset by peer (after 2ms in state SSL_HANDSHAKE)",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A00010B:SSL \
                 routines::wrong version number (after 0ms in state SSL_HANDSHAKE)",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:54448/bootstrap: SSL handshake failed: error:0A00041A:SSL \
                 routines::tlsv1 alert decode error: SSL alert number 50 (after 0ms in state \
                 SSL_HANDSHAKE)",
            ),
            (
                C::SSL,
                "ssl://127.0.0.1:54452/bootstrap: SSL handshake failed: error:0A000438:SSL \
                 routines::tlsv1 alert internal error: SSL alert number 80 (after 0ms in state \
                 SSL_HANDSHAKE)",
            ),
            (C::SSL, "SSL handshake failed: SSL alert number 400"),
            (C::SSL, "SSL handshake failed: SSL alert number 4"),
            (C::SSL, "SSL handshake failed: SSL alert number "),
            (C::AllBrokersDown, ALERT_40),
            (C::MessageTimedOut, ALERT_40),
        ] {
            assert!(!tls_rejection(code, text), "{code:?}: {text}");
        }
    }

    /// A SASL handshake the connection dropped under is retryable, while a
    /// refused login under the same code, and the code with no text, stay
    /// fatal. Regression for #1269.
    #[test]
    fn a_sasl_handshake_dropped_locally_is_retryable() {
        const DROPPED: &str = "sasl_ssl://127.0.0.1:9093/bootstrap: SASL SCRAM-SHA-256 mechanism \
            handshake failed: Local: Broker transport failure: broker's supported mechanisms: \
            (n/a) (after 0ms in state DOWN)";
        const REFUSED: &str = "sasl_ssl://127.0.0.1:9093/bootstrap: SASL SCRAM-SHA-256 mechanism \
            handshake failed: Broker: Unsupported SASL mechanism: broker's supported mechanisms: \
            PLAIN (after 3ms in state AUTH_HANDSHAKE)";
        let err = KafkaError::MessageConsumption(C::Authentication);
        for after_startup in [false, true] {
            assert_eq!(
                classify_poll_error(&err, after_startup, Some(DROPPED)),
                ErrorClass::Retryable
            );
            assert_eq!(
                classify_poll_error(&err, after_startup, Some(REFUSED)),
                ErrorClass::Fatal
            );
            assert_eq!(
                classify_poll_error(&err, after_startup, None),
                ErrorClass::Fatal
            );
        }
        let failed = KafkaError::MessageConsumption(C::SaslAuthenticationFailed);
        assert_eq!(
            classify_poll_error(&failed, true, Some(DROPPED)),
            ErrorClass::Fatal
        );
    }

    /// Regression for #727.
    #[test]
    fn a_fatal_poll_error_is_fatal() {
        let err = KafkaError::MessageConsumptionFatal(C::FencedInstanceId);
        assert_eq!(classify_poll_error(&err, true, None), ErrorClass::Fatal);
        let err = KafkaError::MessageConsumption(C::FencedInstanceId);
        assert_eq!(classify_poll_error(&err, true, None), ErrorClass::Retryable);
    }

    /// A batch the build cannot decompress fails the poll as fatal.
    /// Regression for #1253.
    #[test]
    fn an_unreadable_batch_is_fatal() {
        let err = KafkaError::MessageConsumption(C::NotImplemented);
        assert_eq!(classify_poll_error(&err, true, None), ErrorClass::Fatal);
    }

    /// Pins that a poll error's reason holds the prefix and the callback's
    /// text, and that the client's error is the source and prints once.
    #[test]
    fn a_poll_error_carries_the_client_error_once() {
        let err = KafkaError::MessageConsumption(C::BrokerTransportFailure);
        let error = poll_error("consumer poll", &err, true, Some("Connection refused"));
        assert_eq!(error.reason(), "consumer poll: Connection refused");
        assert_eq!(
            spate_core::error::find_source::<KafkaError>(&error),
            Some(&err)
        );
        assert_eq!(
            spate_core::error::chain(&error),
            "source error (Retryable): consumer poll: Connection refused: Message consumption \
             error: BrokerTransportFailure (Local: Broker transport failure)"
        );
    }

    /// A poll reason quotes the callback text cut to the bound, counted in
    /// characters, and keeps its note after the cut.
    #[test]
    fn a_poll_reason_cuts_the_text_to_the_bound() {
        let kept = "é".repeat(REPLY_TEXT_MAX_CHARS);
        assert_eq!(
            poll_reason(
                "poll",
                &KafkaError::MessageConsumption(C::NotImplemented),
                Some(&format!("{kept}tail"))
            ),
            format!(
                "poll: {kept}… (a fetched batch uses a compression codec or message format this \
                 build cannot read)"
            )
        );
    }

    /// A poll reason carries the callback text when known, and only an
    /// unreadable or undecompressable batch adds a note.
    #[test]
    fn a_poll_reason_names_an_unreadable_batch() {
        let unreadable = KafkaError::MessageConsumption(C::NotImplemented);
        assert_eq!(
            poll_reason(
                "poll",
                &unreadable,
                Some("Decompression (codec 0x5) failed")
            ),
            "poll: Decompression (codec 0x5) failed (a fetched batch uses a compression codec \
             or message format this build cannot read)"
        );
        assert_eq!(
            poll_reason(
                "poll",
                &KafkaError::MessageConsumption(C::BadCompression),
                None
            ),
            "poll (a fetched batch does not decompress, or a zstd batch decompresses past \
             `receive.message.max.bytes`)"
        );
        for err in [
            KafkaError::MessageConsumption(C::BadMessage),
            KafkaError::MessageConsumptionFatal(C::FencedInstanceId),
        ] {
            assert_eq!(poll_reason("poll", &err, None), "poll");
        }
    }

    /// A message librdkafka reports as bad is fatal before and after the
    /// first assignment, and a transport error is not. Regression for #1257.
    #[test]
    fn a_bad_message_poll_error_is_fatal() {
        let bad = KafkaError::MessageConsumption(C::BadMessage);
        assert_eq!(classify_poll_error(&bad, true, None), ErrorClass::Fatal);
        assert_eq!(classify_poll_error(&bad, false, None), ErrorClass::Fatal);
        let down = KafkaError::MessageConsumption(C::AllBrokersDown);
        assert_eq!(
            classify_poll_error(&down, true, None),
            ErrorClass::Retryable
        );
    }

    /// A poll error is fatal on a rejection in its callback text, and keeps
    /// its code's class without one.
    #[test]
    fn a_poll_error_with_a_rejection_in_its_text_is_fatal() {
        let err = KafkaError::MessageConsumption(C::SSL);
        assert_eq!(
            classify_poll_error(&err, false, Some(ALERT_40)),
            ErrorClass::Fatal
        );
        assert_eq!(
            classify_poll_error(&err, false, None),
            ErrorClass::Retryable
        );
    }
}
