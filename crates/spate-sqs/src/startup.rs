//! The checks [`SqsFeed::connect`](crate::SqsFeed::connect) runs on the queue
//! before the feed starts.
//!
//! The queue must be a standard queue with a redrive policy, and the
//! dead-letter queue the policy names must be readable and keep messages
//! longer than the queue does. SQS counts a message's retention from its
//! first send and keeps that count when the message moves to the dead-letter
//! queue, so a dead-letter queue that does not outlive the source can delete
//! a unit as soon as it arrives. Both queues must report their message
//! counts. A bounded job's end check reads both, and the runtime reads the
//! dead-letter queue's on every job. The checks run once, at connect.

use crate::config::COMPONENT;
use crate::error::CallError;
use crate::queue::BoxFuture;
use serde::Deserialize;
use spate_core::error::ErrorClass;
use spate_core::error::{ConnectError, REPLY_TEXT_MAX_CHARS, cut_to};
use spate_core::hash::FastMap;
use url::Url;

/// The attributes read from the queue the feed reads. SQS refuses the whole
/// read when it names an attribute the queue does not have, so this names
/// none of a FIFO queue's own, such as `FifoQueue`.
const SOURCE_ATTRIBUTES: &[&str] = &[
    "QueueArn",
    "MessageRetentionPeriod",
    "VisibilityTimeout",
    "RedrivePolicy",
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesDelayed",
    "ApproximateNumberOfMessagesNotVisible",
];

/// The attributes read from its dead-letter queue.
const DEAD_LETTER_ATTRIBUTES: &[&str] = &[
    "MessageRetentionPeriod",
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesDelayed",
    "ApproximateNumberOfMessagesNotVisible",
];

/// The attributes a depth read asks for: the messages ready, delayed and
/// received but not yet deleted, each an estimate that can lag the queue.
pub(crate) const COUNT_ATTRIBUTES: &[&str] = &[
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesDelayed",
    "ApproximateNumberOfMessagesNotVisible",
];

/// A queue's message counts, as [`counts`] reads them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) visible: u64,
    pub(crate) delayed: u64,
    pub(crate) not_visible: u64,
}

/// The longest count value an error quotes.
const SHOWN_VALUE_CHARS: usize = 32;

/// Read the three counts from a queue's attributes.
///
/// # Errors
///
/// A message naming the first count that is absent or is not a `u64`, with
/// the value cut to [`SHOWN_VALUE_CHARS`] characters and `…`.
pub(crate) fn counts(attributes: &FastMap<String, String>) -> Result<Counts, String> {
    let read = |name: &str| -> Result<u64, String> {
        let value = attributes
            .get(name)
            .ok_or_else(|| format!("the queue reported no `{name}`"))?;
        value.parse().map_err(|_| {
            let shown = cut_to(value, SHOWN_VALUE_CHARS);
            format!("the queue reported `{name}` as {shown:?}, which is not a count")
        })
    };
    Ok(Counts {
        visible: read("ApproximateNumberOfMessages")?,
        delayed: read("ApproximateNumberOfMessagesDelayed")?,
        not_visible: read("ApproximateNumberOfMessagesNotVisible")?,
    })
}

/// Reads a queue's attributes by URL.
pub(crate) trait QueueAttributes: Send + Sync + std::fmt::Debug {
    /// The attributes `names` of the queue at `queue_url`, keyed by name. An
    /// attribute the queue does not report is absent.
    fn attributes<'a>(
        &'a self,
        queue_url: &'a str,
        names: &'static [&'static str],
    ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>>;
}

/// What the checks read, for the log line at connect.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub(crate) arn: String,
    /// Seconds, as the queue reports it.
    pub(crate) retention: Option<u64>,
    /// Seconds, as the queue reports it: the queue's own default, which each
    /// receive overrides.
    pub(crate) visibility_timeout: Option<u64>,
    pub(crate) max_receive_count: u32,
    pub(crate) dead_letter_arn: String,
    /// The dead-letter queue's URL, which a depth read of the dead letters
    /// reads.
    pub(crate) dead_letter_url: String,
    pub(crate) dead_letter_retention: Option<u64>,
    /// The queue's message counts at connect.
    pub(crate) counts: Counts,
    /// The dead-letter queue's message counts at connect.
    pub(crate) dead_letter_counts: Counts,
}

/// The queue's `RedrivePolicy` attribute.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RedrivePolicy {
    dead_letter_target_arn: String,
    max_receive_count: Count,
}

/// `maxReceiveCount`, which SQS accepts as a string and returns as a number.
#[derive(Deserialize)]
#[serde(untagged)]
enum Count {
    Number(u32),
    Text(String),
}

/// Run the startup checks on the queue at `queue_url`. `step` names the read
/// under way, for the connect bound's message.
///
/// # Errors
///
/// [`ConnectErrorKind::Refused`](spate_core::error::ConnectErrorKind::Refused) for a read of the queue that SQS refuses, a FIFO
/// queue, a missing or unreadable redrive
/// policy, a dead-letter ARN that is not an SQS queue's, an unreadable
/// dead-letter queue, one that keeps messages no longer than the queue, or a
/// queue of the two that does not report its message counts;
/// [`ConnectErrorKind::Config`](spate_core::error::ConnectErrorKind::Config) for a `queue_url` that is not a URL;
/// [`ConnectErrorKind::Unavailable`](spate_core::error::ConnectErrorKind::Unavailable) when a read keeps failing transiently.
pub(crate) async fn check(
    queue: &dyn QueueAttributes,
    queue_url: &str,
    step: &std::sync::Mutex<&'static str>,
) -> Result<Checked, ConnectError> {
    let set = |s| {
        *step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = s
    };
    set("reading the queue's attributes");
    let source = queue
        .attributes(queue_url, SOURCE_ATTRIBUTES)
        .await
        .map_err(|e| {
            ConnectError::from_class(COMPONENT, e.class, e.message.clone()).with_source(e)
        })?;
    let arn = source.get("QueueArn").cloned().unwrap_or_default();
    let shown_arn = cut_to(&arn, REPLY_TEXT_MAX_CHARS);
    // SQS requires a FIFO queue's name to end in `.fifo`.
    if arn.ends_with(".fifo") {
        return Err(ConnectError::refused(
            COMPONENT,
            format!(
                "the queue {shown_arn} is a FIFO queue; the SQS feed reads standard queues only"
            ),
        ));
    }
    let Some(policy) = source.get("RedrivePolicy").filter(|p| !p.is_empty()) else {
        return Err(ConnectError::refused(
            COMPONENT,
            format!(
                "the queue {shown_arn} has no redrive policy: give it a dead-letter queue, so a unit \
             that keeps failing moves there after `maxReceiveCount` receives"
            ),
        ));
    };
    let policy: RedrivePolicy = serde_json::from_str(policy).map_err(|e| {
        ConnectError::refused(
            COMPONENT,
            format!(
                "the queue {shown_arn} has a redrive policy the feed cannot read: {}: {}",
                cut_to(&e.to_string(), REPLY_TEXT_MAX_CHARS),
                cut_to(policy, REPLY_TEXT_MAX_CHARS),
            ),
        )
    })?;
    let max_receive_count = match &policy.max_receive_count {
        Count::Number(n) => Some(*n),
        Count::Text(s) => s.parse().ok(),
    }
    .ok_or_else(|| {
        ConnectError::refused(
            COMPONENT,
            format!(
                "the queue {shown_arn} has a redrive policy whose `maxReceiveCount` is not a count"
            ),
        )
    })?;
    let dead_letter_arn = policy.dead_letter_target_arn;
    let shown_dead_letter_arn = cut_to(&dead_letter_arn, REPLY_TEXT_MAX_CHARS);
    let source_url = crate::config::queue_url(queue_url).map_err(ConnectError::from)?;
    let dead_letter = dead_letter_url(&source_url, &dead_letter_arn).ok_or_else(|| {
        ConnectError::refused(
            COMPONENT,
            format!(
                "the queue {shown_arn} has a redrive policy that names `{shown_dead_letter_arn}`, which is \
             not an SQS queue ARN (arn:<partition>:sqs:<region>:<account>:<queue>)"
            ),
        )
    })?;

    set("reading the dead-letter queue's attributes");
    let dead = queue
        .attributes(dead_letter.as_str(), DEAD_LETTER_ATTRIBUTES)
        .await
        .map_err(|e| {
            match e.class {
                ErrorClass::Retryable => ConnectError::unavailable(
                    COMPONENT,
                    format!("reading the dead-letter queue {shown_dead_letter_arn}"),
                ),
                _ => ConnectError::refused(
                    COMPONENT,
                    format!("cannot read the dead-letter queue {shown_dead_letter_arn}"),
                ),
            }
            .with_source(e)
        })?;

    let source_counts = counts(&source)
        .map_err(|e| ConnectError::refused(COMPONENT, format!("{e}: queue {shown_arn}")))?;
    let dead_letter_counts = counts(&dead).map_err(|e| {
        ConnectError::refused(
            COMPONENT,
            format!("{e}: dead-letter queue {shown_dead_letter_arn}"),
        )
    })?;
    let retention = seconds(&source, "MessageRetentionPeriod");
    let dead_letter_retention = seconds(&dead, "MessageRetentionPeriod");
    let unreported = match (retention, dead_letter_retention) {
        (Some(source), Some(dead)) if dead <= source => {
            return Err(ConnectError::refused(
                COMPONENT,
                format!(
                    "the dead-letter queue {shown_dead_letter_arn} keeps messages for {dead} s, no longer \
                 than the queue {shown_arn} keeps them ({source} s). SQS counts retention from a \
                 message's first send, so a unit moved there could be deleted at once; give \
                 the dead-letter queue a longer `MessageRetentionPeriod`, or the queue a \
                 shorter one"
                ),
            ));
        }
        (Some(_), Some(_)) => None,
        (None, Some(_)) => Some("the queue reported no MessageRetentionPeriod"),
        (Some(_), None) => Some("the dead-letter queue reported no MessageRetentionPeriod"),
        (None, None) => Some("neither queue reported a MessageRetentionPeriod"),
    };
    if let Some(unreported) = unreported {
        tracing::warn!(
            queue = %shown_arn,
            dead_letter_queue = %shown_dead_letter_arn,
            "{unreported}; the dead-letter retention check is skipped"
        );
    }
    Ok(Checked {
        arn,
        retention,
        visibility_timeout: seconds(&source, "VisibilityTimeout"),
        max_receive_count,
        dead_letter_arn,
        dead_letter_url: dead_letter.to_string(),
        dead_letter_retention,
        counts: source_counts,
        dead_letter_counts,
    })
}

/// The attribute `name` in seconds, or `None` when the queue does not report
/// it as a number.
fn seconds(attributes: &FastMap<String, String>, name: &str) -> Option<u64> {
    attributes.get(name)?.parse().ok()
}

/// The URL of the dead-letter queue `arn` names: the source queue URL with
/// its last path segment replaced by the dead-letter queue's name, or `None`
/// when `arn` is not an SQS queue ARN of six `:`-separated fields.
///
/// SQS requires a dead-letter queue in the source queue's account and
/// region, and routes a read by the client's endpoint, so the source's
/// endpoint serves it and no `sqs:GetQueueUrl` is needed.
pub(crate) fn dead_letter_url(source: &Url, arn: &str) -> Option<Url> {
    let fields: Vec<&str> = arn.split(':').collect();
    let [arn_tag, _partition, service, _region, account, name] = fields.as_slice() else {
        return None;
    };
    if *arn_tag != "arn" || *service != "sqs" || account.is_empty() || name.is_empty() {
        return None;
    }
    // The dead-letter queue shares the source's account, so any account
    // segment ahead of the queue name already names it.
    let mut segments: Vec<&str> = source
        .path_segments()
        .map(|s| s.filter(|s| !s.is_empty()).collect())
        .unwrap_or_default();
    segments.pop();
    segments.push(name);
    let path: String = segments.iter().map(|s| format!("/{s}")).collect();
    let mut url = source.clone();
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use spate_core::config::ConfigError;
    use spate_core::error::ConnectErrorKind;
    use std::sync::Mutex;

    const SOURCE: &str = "http://127.0.0.1:9324/000000000000/jobs";
    const DEAD_URL: &str = "http://127.0.0.1:9324/000000000000/jobs-dlq";
    const DEAD_ARN: &str = "arn:aws:sqs:elasticmq:000000000000:jobs-dlq";

    /// A store that knows no `ApproximateNumberOfMessagesDelayed`, which SQS
    /// answers with `InvalidAttributeName`, a 400.
    #[derive(Debug)]
    struct NoDelayedCount;

    impl QueueAttributes for NoDelayedCount {
        fn attributes<'a>(
            &'a self,
            _queue_url: &'a str,
            names: &'static [&'static str],
        ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>> {
            use aws_sdk_sqs::config::http::HttpResponse;
            use aws_sdk_sqs::error::{ErrorMetadata, SdkError};
            use aws_sdk_sqs::operation::get_queue_attributes::GetQueueAttributesError;
            let answer = if names.contains(&"ApproximateNumberOfMessagesDelayed") {
                let meta = ErrorMetadata::builder()
                    .code("InvalidAttributeName")
                    .message("Unknown Attribute ApproximateNumberOfMessagesDelayed.")
                    .build();
                let raw = HttpResponse::new(400.try_into().unwrap(), "".into());
                let e = SdkError::service_error(GetQueueAttributesError::generic(meta), raw);
                Err(crate::error::call_error("GetQueueAttributes", e, None))
            } else {
                let policy =
                    format!(r#"{{"deadLetterTargetArn":"{DEAD_ARN}","maxReceiveCount":5}}"#);
                Ok([
                    (
                        "QueueArn",
                        "arn:aws:sqs:elasticmq:000000000000:jobs".to_owned(),
                    ),
                    ("RedrivePolicy", policy),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect())
            };
            Box::pin(async move { answer })
        }
    }

    /// Pins that a store that does not know one of the three counts is
    /// refused at connect, where a retryable class would read as a store
    /// that may answer later.
    #[test]
    fn a_store_without_a_count_is_refused() {
        let step = Mutex::new("starting");
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(check(&NoDelayedCount, SOURCE, &step));
        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.kind() == ConnectErrorKind::Refused),
            "{result:?}"
        );
    }

    /// The attribute names `GetQueueAttributes` accepts on a standard queue.
    const STANDARD_NAMES: &[&str] = &[
        "All",
        "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesDelayed",
        "ApproximateNumberOfMessagesNotVisible",
        "CreatedTimestamp",
        "DelaySeconds",
        "KmsDataKeyReusePeriodSeconds",
        "KmsMasterKeyId",
        "LastModifiedTimestamp",
        "MaximumMessageSize",
        "MessageRetentionPeriod",
        "Policy",
        "QueueArn",
        "ReceiveMessageWaitTimeSeconds",
        "RedriveAllowPolicy",
        "RedrivePolicy",
        "SqsManagedSseEnabled",
        "VisibilityTimeout",
    ];

    /// The attribute names only a FIFO queue accepts.
    const FIFO_NAMES: &[&str] = &[
        "ContentBasedDeduplication",
        "DeduplicationScope",
        "FifoQueue",
        "FifoThroughputLimit",
    ];

    /// The error SQS answers a read naming an attribute the queue does not
    /// have with, classified as the feed classifies a real answer.
    fn invalid_attribute_name(name: &str) -> CallError {
        use aws_sdk_sqs::config::http::HttpResponse;
        use aws_sdk_sqs::error::{ErrorMetadata, SdkError};
        use aws_sdk_sqs::operation::get_queue_attributes::GetQueueAttributesError;
        let meta = ErrorMetadata::builder()
            .code("InvalidAttributeName")
            .message(format!("Unknown Attribute {name}."))
            .build();
        let raw = HttpResponse::new(400.try_into().unwrap(), "".into());
        let e = SdkError::service_error(GetQueueAttributesError::generic(meta), raw);
        crate::error::call_error("GetQueueAttributes", e, None)
    }

    /// Attributes per queue URL, or the error reading that queue fails with.
    /// Like SQS, it fails a read that names an attribute the queue does not
    /// have, and a queue is FIFO when its `QueueArn` ends in `.fifo`.
    #[derive(Debug, Default)]
    struct Scripted {
        queues: FastMap<String, Result<FastMap<String, String>, CallError>>,
        read: Mutex<Vec<String>>,
    }

    impl Scripted {
        /// A queue with `attributes`, and each message count `attributes`
        /// leaves out reported as `0`.
        fn queue(mut self, url: &str, attributes: &[(&str, &str)]) -> Scripted {
            let mut attributes: FastMap<String, String> = attributes
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            for name in COUNT_ATTRIBUTES {
                attributes
                    .entry((*name).to_owned())
                    .or_insert_with(|| "0".to_owned());
            }
            self.queues.insert(url.to_owned(), Ok(attributes));
            self
        }

        /// The queue at `url` with the attribute `name` left out.
        fn without(mut self, url: &str, name: &str) -> Scripted {
            if let Some(Ok(attributes)) = self.queues.get_mut(url) {
                attributes.remove(name);
            }
            self
        }

        /// The queue at `url` reporting `name` as `value`.
        fn with(mut self, url: &str, name: &str, value: &str) -> Scripted {
            if let Some(Ok(attributes)) = self.queues.get_mut(url) {
                attributes.insert(name.to_owned(), value.to_owned());
            }
            self
        }

        fn failing(mut self, url: &str, error: CallError) -> Scripted {
            self.queues.insert(url.to_owned(), Err(error));
            self
        }

        /// A source with a redrive policy to [`DEAD_ARN`], and the
        /// dead-letter queue, each with the retention given.
        fn pair(source_retention: Option<&str>, dead_retention: Option<&str>) -> Scripted {
            let policy = format!(r#"{{"deadLetterTargetArn":"{DEAD_ARN}","maxReceiveCount":5}}"#);
            let mut source = vec![
                ("QueueArn", "arn:aws:sqs:elasticmq:000000000000:jobs"),
                ("RedrivePolicy", policy.as_str()),
            ];
            source.extend(source_retention.map(|r| ("MessageRetentionPeriod", r)));
            let dead: Vec<_> = dead_retention
                .map(|r| ("MessageRetentionPeriod", r))
                .into_iter()
                .collect();
            Scripted::default()
                .queue(SOURCE, &source)
                .queue(DEAD_URL, &dead)
        }
    }

    impl QueueAttributes for Scripted {
        fn attributes<'a>(
            &'a self,
            queue_url: &'a str,
            names: &'static [&'static str],
        ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>> {
            self.read.lock().unwrap().push(queue_url.to_owned());
            let answer = match self.queues.get(queue_url) {
                Some(Ok(all)) => {
                    let fifo = all.get("QueueArn").is_some_and(|a| a.ends_with(".fifo"));
                    let accepted = |name: &&str| {
                        STANDARD_NAMES.contains(name) || (fifo && FIFO_NAMES.contains(name))
                    };
                    let unknown = names.iter().find(|name| !accepted(name));
                    match unknown {
                        Some(name) => Err(invalid_attribute_name(name)),
                        None => Ok(all
                            .iter()
                            .filter(|(k, _)| names.contains(&k.as_str()))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()),
                    }
                }
                Some(Err(e)) => Err(e.clone()),
                None => Err(CallError::fatal("QueueDoesNotExist")),
            };
            Box::pin(async move { answer })
        }
    }

    fn run(queue: &Scripted) -> Result<Checked, ConnectError> {
        let step = Mutex::new("starting");
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(check(queue, SOURCE, &step))
    }

    fn refusal(result: Result<Checked, ConnectError>) -> String {
        match result {
            Err(e) if e.kind() == ConnectErrorKind::Refused => e.reason().to_owned(),
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// Pins that a `queue_url` that is not a URL is refused at connect with
    /// the text loading gives it.
    #[test]
    fn a_queue_url_that_is_not_a_url_is_a_config_error() {
        const NOT_A_URL: &str = "not a url";
        let policy = format!(r#"{{"deadLetterTargetArn":"{DEAD_ARN}","maxReceiveCount":5}}"#);
        let queue = Scripted::default().queue(
            NOT_A_URL,
            &[
                ("QueueArn", "arn:aws:sqs:elasticmq:000000000000:jobs"),
                ("RedrivePolicy", policy.as_str()),
            ],
        );
        let step = Mutex::new("starting");
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(check(&queue, NOT_A_URL, &step));
        let connect_err = result.expect_err("expected a config error");
        let Some(err) = connect_err.config_error() else {
            panic!("expected a config error, got {connect_err:?}");
        };
        assert!(
            matches!(&err, ConfigError::Component { context, .. } if context == "feed.sqs.queue_url"),
            "{err:?}"
        );
        assert_eq!(
            err.to_string(),
            "feed.sqs.queue_url: is not a URL: relative URL without a base"
        );
    }

    /// Pins that the dead-letter URL is the source queue URL with its last
    /// segment replaced by the dead-letter queue's name, with or without a
    /// path prefix, an account segment or a trailing `/`, whatever the ARN's
    /// partition, and refuses an ARN that is not an SQS queue's.
    #[test]
    fn the_dead_letter_url_keeps_the_source_scheme_and_host() {
        let url = |s: &str| Url::parse(s).unwrap();
        assert_eq!(
            dead_letter_url(&url(SOURCE), DEAD_ARN).unwrap().as_str(),
            DEAD_URL
        );
        assert_eq!(
            dead_letter_url(
                &url("https://vpce-0abc-xyz.sqs.eu-west-2.vpce.amazonaws.com/111122223333/jobs"),
                "arn:aws:sqs:eu-west-2:111122223333:jobs-dlq"
            )
            .unwrap()
            .as_str(),
            "https://vpce-0abc-xyz.sqs.eu-west-2.vpce.amazonaws.com/111122223333/jobs-dlq"
        );
        assert_eq!(
            dead_letter_url(
                &url("http://127.0.0.1:9324/ctx/000000000000/jobs"),
                DEAD_ARN
            )
            .unwrap()
            .as_str(),
            "http://127.0.0.1:9324/ctx/000000000000/jobs-dlq"
        );
        assert_eq!(
            dead_letter_url(&url("http://127.0.0.1:9324/ctx/jobs"), DEAD_ARN)
                .unwrap()
                .as_str(),
            "http://127.0.0.1:9324/ctx/jobs-dlq"
        );
        assert_eq!(
            dead_letter_url(&url("http://127.0.0.1:9324/jobs"), DEAD_ARN)
                .unwrap()
                .as_str(),
            "http://127.0.0.1:9324/jobs-dlq"
        );
        assert_eq!(
            dead_letter_url(&url("http://127.0.0.1:9324/000000000000/jobs/"), DEAD_ARN)
                .unwrap()
                .as_str(),
            DEAD_URL
        );
        assert_eq!(
            dead_letter_url(
                &url(SOURCE),
                "arn:other:sqs:elasticmq:000000000000:jobs-dlq"
            )
            .unwrap()
            .as_str(),
            DEAD_URL
        );
        for arn in [
            "arn:aws:sns:eu-west-2:111122223333:jobs-dlq",
            "arn:aws:sqs:eu-west-2:jobs-dlq",
            "arn:aws:sqs:eu-west-2:111122223333:jobs-dlq:extra",
            "arn:aws:sqs:eu-west-2::jobs-dlq",
        ] {
            assert!(dead_letter_url(&url(SOURCE), arn).is_none(), "{arn}");
        }
    }

    /// Pins that startup reads the dead-letter queue a redrive policy names
    /// with a partition other than `aws`, at the URL built from the source's.
    #[test]
    fn startup_reads_a_dead_letter_queue_outside_the_standard_partition() {
        let policy = r#"{"deadLetterTargetArn":"arn:other:sqs:elasticmq:000000000000:jobs-dlq","maxReceiveCount":5}"#;
        let queue = Scripted::default()
            .queue(
                SOURCE,
                &[
                    ("QueueArn", "arn:other:sqs:elasticmq:000000000000:jobs"),
                    ("RedrivePolicy", policy),
                ],
            )
            .queue(DEAD_URL, &[]);
        assert_eq!(run(&queue).unwrap().dead_letter_url, DEAD_URL);
        assert_eq!(*queue.read.lock().unwrap(), [SOURCE, DEAD_URL]);
    }

    /// Pins the retention comparison: a dead-letter queue that keeps messages
    /// as long as the source, or less, is refused; a longer one passes. The
    /// refusal offers a shorter source retention too, the only fix when both
    /// queues keep messages for SQS's 14-day maximum.
    #[test]
    fn startup_refuses_a_dead_letter_queue_that_does_not_outlive_the_source() {
        let message = refusal(run(&Scripted::pair(Some("345600"), Some("345600"))));
        assert!(message.contains("no longer"), "{message}");
        let message = refusal(run(&Scripted::pair(Some("1209600"), Some("1209600"))));
        assert!(message.contains("or the queue a shorter one"), "{message}");
        let message = refusal(run(&Scripted::pair(Some("345600"), Some("345599"))));
        assert!(message.contains("no longer"), "{message}");
        let checked = run(&Scripted::pair(Some("345600"), Some("1209600"))).unwrap();
        assert_eq!(checked.retention, Some(345_600));
        assert_eq!(checked.dead_letter_retention, Some(1_209_600));
        assert_eq!(checked.max_receive_count, 5);
        assert_eq!(checked.dead_letter_arn, DEAD_ARN);
    }

    /// Pins that a queue that reports no retention skips the comparison, on
    /// either side.
    #[test]
    fn a_missing_retention_skips_the_comparison() {
        for (source, dead) in [(None, Some("60")), (Some("1209600"), None), (None, None)] {
            let checked = run(&Scripted::pair(source, dead)).unwrap();
            assert_eq!(checked.retention, source.map(|s| s.parse().unwrap()));
        }
    }

    /// Pins the warning a missing retention logs: one line, naming the queue
    /// that reported none and both ARNs, saying the comparison is skipped.
    #[test]
    fn a_missing_retention_warns_naming_the_queue_that_reported_none() {
        for (source, dead, reported) in [
            (
                None,
                Some("60"),
                "the queue reported no MessageRetentionPeriod",
            ),
            (
                Some("1209600"),
                None,
                "the dead-letter queue reported no MessageRetentionPeriod",
            ),
            (
                None,
                None,
                "neither queue reported a MessageRetentionPeriod",
            ),
        ] {
            let lines = spate_test::capture_logs(tracing::Level::WARN, || {
                run(&Scripted::pair(source, dead)).unwrap();
            });
            assert_eq!(lines.len(), 1, "{lines:?}");
            let line = &lines[0];
            for needle in [
                "WARN",
                reported,
                "the dead-letter retention check is skipped",
                "arn:aws:sqs:elasticmq:000000000000:jobs",
                DEAD_ARN,
            ] {
                assert!(line.contains(needle), "{needle}: {line}");
            }
        }
    }

    /// Pins the refusals of the source queue, each by its own message: FIFO,
    /// told by the `.fifo` name in its ARN, no redrive policy, a policy the
    /// feed cannot read, a `maxReceiveCount` that is not a count, and a
    /// dead-letter ARN that is not an SQS queue's. `maxReceiveCount` is read
    /// as a number or as a string.
    #[test]
    fn startup_refuses_a_queue_the_feed_cannot_dead_letter_from() {
        let arn = ("QueueArn", "arn:aws:sqs:elasticmq:000000000000:jobs");
        let fifo = Scripted::default().queue(
            SOURCE,
            &[
                ("QueueArn", "arn:aws:sqs:elasticmq:000000000000:jobs.fifo"),
                ("FifoQueue", "true"),
            ],
        );
        assert!(refusal(run(&fifo)).contains("FIFO"));

        let none = Scripted::default().queue(SOURCE, &[arn]);
        assert!(refusal(run(&none)).contains("no redrive policy"));

        for (policy, refused) in [
            ("not json", "a redrive policy the feed cannot read"),
            (
                r#"{"maxReceiveCount":5}"#,
                "a redrive policy the feed cannot read",
            ),
            (
                r#"{"deadLetterTargetArn":"arn:aws:sqs:r:1:q","maxReceiveCount":"five"}"#,
                "`maxReceiveCount` is not a count",
            ),
            (
                r#"{"deadLetterTargetArn":"arn:aws:sns:r:1:q","maxReceiveCount":5}"#,
                "not an SQS queue ARN (arn:<partition>:sqs:",
            ),
        ] {
            let bad = Scripted::default().queue(SOURCE, &[arn, ("RedrivePolicy", policy)]);
            let message = refusal(run(&bad));
            assert!(message.contains(refused), "{policy}: {message}");
        }

        for count in ["5", r#""5""#] {
            let policy =
                format!(r#"{{"deadLetterTargetArn":"{DEAD_ARN}","maxReceiveCount":{count}}}"#);
            let queue = Scripted::default()
                .queue(SOURCE, &[arn, ("RedrivePolicy", &policy)])
                .queue(DEAD_URL, &[]);
            assert_eq!(run(&queue).unwrap().max_receive_count, 5, "{count}");
        }
    }

    /// Pins that connect refuses a queue, or a dead-letter queue, that does
    /// not report each of its three message counts as a number, naming the
    /// count and the queue, and keeps the dead-letter URL it reads.
    #[test]
    fn connect_refuses_a_queue_that_does_not_report_its_counts() {
        for name in COUNT_ATTRIBUTES {
            for (url, which) in [(SOURCE, ": queue arn"), (DEAD_URL, ": dead-letter queue")] {
                let queue = Scripted::pair(None, None).without(url, name);
                let message = refusal(run(&queue));
                assert!(
                    message.contains(name) && message.contains(which),
                    "{name} on {which}: {message}"
                );
                let queue = Scripted::pair(None, None).with(url, name, "-1");
                let message = refusal(run(&queue));
                assert!(message.contains("not a count"), "{name}: {message}");
            }
        }
        let checked = run(&Scripted::pair(None, None)).unwrap();
        assert_eq!(checked.dead_letter_url, DEAD_URL);
    }

    /// Pins how [`counts`] reads each count: a `u64` passes, and an absent
    /// one, a negative, a float, one past `u64::MAX` and a long value fail.
    /// A value past [`SHOWN_VALUE_CHARS`] is quoted cut, with `…`, and a
    /// shorter one whole.
    #[test]
    fn a_count_that_is_not_a_u64_fails_the_read() {
        let attributes = |visible: &str| -> FastMap<String, String> {
            [
                ("ApproximateNumberOfMessages", visible),
                ("ApproximateNumberOfMessagesDelayed", "2"),
                ("ApproximateNumberOfMessagesNotVisible", "3"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
        };
        assert_eq!(
            counts(&attributes("1")).unwrap(),
            Counts {
                visible: 1,
                delayed: 2,
                not_visible: 3
            }
        );
        for bad in ["-1", "1e3", "18446744073709551616", ""] {
            let e = counts(&attributes(bad)).unwrap_err();
            assert!(
                e.contains("ApproximateNumberOfMessages") && e.contains("not a count"),
                "{bad}: {e}"
            );
        }
        let quoted = |value: &str| {
            format!(
                "the queue reported `ApproximateNumberOfMessages` as {value:?}, which is not a count"
            )
        };
        let long = "9".repeat(100);
        let cut = format!("{}…", "9".repeat(SHOWN_VALUE_CHARS));
        assert_eq!(counts(&attributes(&long)).unwrap_err(), quoted(&cut));
        assert_eq!(counts(&attributes("-1")).unwrap_err(), quoted("-1"));
        let mut missing = attributes("1");
        missing.remove("ApproximateNumberOfMessagesDelayed");
        let e = counts(&missing).unwrap_err();
        assert!(
            e.contains("reported no `ApproximateNumberOfMessagesDelayed`"),
            "{e}"
        );
    }

    /// Pins how a failed read of each queue maps: Fatal is a refusal, and a
    /// read of the dead-letter queue names it; Retryable is unavailable.
    #[test]
    fn a_failed_read_is_refused_when_fatal_and_unavailable_when_retryable() {
        let source = Scripted::default().failing(SOURCE, CallError::fatal("AccessDenied"));
        assert!(refusal(run(&source)).contains("AccessDenied"));

        let slow_source = Scripted::default().failing(SOURCE, CallError::retryable("throttled"));
        match run(&slow_source) {
            Err(e) if e.kind() == ConnectErrorKind::Unavailable => {
                let message = e.reason().to_owned();
                assert!(message.contains("throttled"));
                assert!(
                    spate_core::error::find_source::<CallError>(&e).is_some(),
                    "{e:?}"
                );
            }
            other => panic!("expected unavailable, got {other:?}"),
        }

        let dead = Scripted::pair(None, None).failing(DEAD_URL, CallError::fatal("AccessDenied"));
        let message = refusal(run(&dead));
        assert!(
            message.contains(&format!("cannot read the dead-letter queue {DEAD_ARN}")),
            "{message}"
        );
        assert_eq!(*dead.read.lock().unwrap(), [SOURCE, DEAD_URL]);

        let slow = Scripted::pair(None, None).failing(DEAD_URL, CallError::retryable("throttled"));
        match run(&slow) {
            Err(e) if e.kind() == ConnectErrorKind::Unavailable => {
                let message = spate_core::error::chain(&e);
                assert!(message.contains("throttled"), "{message}")
            }
            other => panic!("expected unavailable, got {other:?}"),
        }
    }

    /// An SQS ARN for `name` whose region is 600 characters, so the queue
    /// URL the feed builds from it is the short one.
    fn long_arn(name: &str) -> String {
        format!("arn:aws:sqs:{}:000000000000:{name}", "r".repeat(600))
    }

    fn cut(value: &str) -> String {
        cut_to(value, REPLY_TEXT_MAX_CHARS)
    }

    /// The reason of any error `check` returns.
    fn reason(result: Result<Checked, ConnectError>) -> String {
        result.expect_err("the check fails").reason().to_owned()
    }

    /// [`Scripted::pair`] with both ARNs past [`REPLY_TEXT_MAX_CHARS`]
    /// characters, and the two ARNs.
    fn long_pair(source: Option<&str>, dead: Option<&str>) -> (Scripted, String, String) {
        let (arn, dead_arn) = (long_arn("jobs"), long_arn("jobs-dlq"));
        let policy = format!(r#"{{"deadLetterTargetArn":"{dead_arn}","maxReceiveCount":5}}"#);
        let mut attributes = vec![
            ("QueueArn", arn.as_str()),
            ("RedrivePolicy", policy.as_str()),
        ];
        attributes.extend(source.map(|r| ("MessageRetentionPeriod", r)));
        let dead: Vec<_> = dead
            .map(|r| ("MessageRetentionPeriod", r))
            .into_iter()
            .collect();
        let queue = Scripted::default()
            .queue(SOURCE, &attributes)
            .queue(DEAD_URL, &dead);
        (queue, arn, dead_arn)
    }

    /// Pins that every refusal quotes each value SQS reported cut to
    /// [`REPLY_TEXT_MAX_CHARS`] characters: the queue's ARN, the redrive
    /// policy and the dead-letter queue's ARN.
    #[test]
    fn each_refusal_cuts_the_values_sqs_reported() {
        let arn = long_arn("jobs");
        let fifo_arn = long_arn("jobs.fifo");
        let fifo = Scripted::default().queue(
            SOURCE,
            &[("QueueArn", fifo_arn.as_str()), ("FifoQueue", "true")],
        );
        let message = refusal(run(&fifo));
        assert!(
            message.contains(&format!("queue {} is a FIFO", cut(&fifo_arn))),
            "{message}"
        );

        let none = Scripted::default().queue(SOURCE, &[("QueueArn", arn.as_str())]);
        let message = refusal(run(&none));
        assert!(
            message.contains(&format!("queue {} has no", cut(&arn))),
            "{message}"
        );

        let unreadable = format!("not json {}", "j".repeat(600));
        let not_sqs = format!("arn:aws:sns:{}:1:q", "r".repeat(600));
        let not_sqs_policy =
            format!(r#"{{"deadLetterTargetArn":"{not_sqs}","maxReceiveCount":5}}"#);
        for (policy, quoted) in [
            (
                unreadable.clone(),
                vec![cut(&arn), format!(": {}", cut(&unreadable))],
            ),
            (
                format!(r#"{{"deadLetterTargetArn":"{DEAD_ARN}","maxReceiveCount":"five"}}"#),
                vec![format!("queue {} has a redrive policy whose", cut(&arn))],
            ),
            (
                not_sqs_policy,
                vec![cut(&arn), format!("`{}`", cut(&not_sqs))],
            ),
        ] {
            let bad = Scripted::default().queue(
                SOURCE,
                &[
                    ("QueueArn", arn.as_str()),
                    ("RedrivePolicy", policy.as_str()),
                ],
            );
            let message = refusal(run(&bad));
            for q in quoted {
                assert!(message.contains(&q), "{q}: {message}");
            }
        }

        let (dead, _, dead_arn) = long_pair(None, None);
        let refused = dead.failing(DEAD_URL, CallError::fatal("AccessDenied"));
        let message = refusal(run(&refused));
        assert!(
            message.ends_with(&format!("dead-letter queue {}", cut(&dead_arn))),
            "{message}"
        );
        let (slow, _, _) = long_pair(None, None);
        let slow = slow.failing(DEAD_URL, CallError::retryable("throttled"));
        let message = reason(run(&slow));
        assert!(
            message.ends_with(&format!("dead-letter queue {}", cut(&dead_arn))),
            "{message}"
        );

        let (queue, _, _) = long_pair(None, None);
        let message = refusal(run(&queue.without(SOURCE, "ApproximateNumberOfMessages")));
        assert!(
            message.ends_with(&format!(": queue {}", cut(&arn))),
            "{message}"
        );
        let (queue, _, _) = long_pair(None, None);
        let message = refusal(run(&queue.without(DEAD_URL, "ApproximateNumberOfMessages")));
        assert!(
            message.ends_with(&format!(": dead-letter queue {}", cut(&dead_arn))),
            "{message}"
        );

        let (queue, _, _) = long_pair(Some("120"), Some("60"));
        let message = refusal(run(&queue));
        for q in [
            format!("dead-letter queue {} keeps", cut(&dead_arn)),
            format!("than the queue {} keeps", cut(&arn)),
        ] {
            assert!(message.contains(&q), "{q}: {message}");
        }
    }

    /// Pins that a redrive policy that is a JSON string is not quoted whole,
    /// though serde's error quotes the string it read.
    #[test]
    fn a_policy_that_is_a_long_json_string_is_quoted_cut() {
        let policy = format!("\"{}\"", "p".repeat(600));
        let queue = Scripted::default().queue(
            SOURCE,
            &[
                ("QueueArn", "arn:aws:sqs:elasticmq:000000000000:jobs"),
                ("RedrivePolicy", policy.as_str()),
            ],
        );
        let message = refusal(run(&queue));
        assert!(message.contains("cannot read"), "{message}");
        assert!(
            !message.contains(&"p".repeat(REPLY_TEXT_MAX_CHARS + 1)),
            "{message}"
        );
    }

    /// Pins that the warning for a missing retention quotes both ARNs cut to
    /// [`REPLY_TEXT_MAX_CHARS`] characters.
    #[test]
    fn the_retention_warning_cuts_both_arns() {
        let (queue, arn, dead_arn) = long_pair(None, None);
        let lines = spate_test::capture_logs(tracing::Level::WARN, || {
            run(&queue).unwrap();
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        for (field, value) in [("queue", &arn), ("dead_letter_queue", &dead_arn)] {
            let shown = format!("{field}={}", cut(value));
            assert!(
                lines[0].split_whitespace().any(|token| token == shown),
                "{field}: {}",
                lines[0]
            );
        }
    }

    /// Pins that the check reads `VisibilityTimeout` as seconds, and as
    /// `None` when it is not a number, beside the retention.
    #[test]
    fn the_visibility_timeout_is_read_as_seconds() {
        let read = |timeout: &str| {
            let queue = Scripted::pair(Some("120"), Some("1209600")).with(
                SOURCE,
                "VisibilityTimeout",
                timeout,
            );
            run(&queue).unwrap()
        };
        let checked = read("45");
        assert_eq!(checked.visibility_timeout, Some(45));
        assert_eq!(checked.retention, Some(120));
        assert_eq!(checked.dead_letter_retention, Some(1_209_600));
        assert_eq!(read(&"x".repeat(600)).visibility_timeout, None);
        let unreported = run(&Scripted::pair(Some("120"), Some("1209600"))).unwrap();
        assert_eq!(unreported.visibility_timeout, None);
    }

    /// Pins the text a refused and an unavailable read render, with the
    /// feed's name in it.
    #[test]
    fn a_failed_read_renders_the_sqs_text() {
        let source = Scripted::default().failing(SOURCE, CallError::fatal("AccessDenied"));
        assert_eq!(
            run(&source).unwrap_err().to_string(),
            "the SQS feed cannot start: AccessDenied"
        );
        let slow = Scripted::default().failing(SOURCE, CallError::retryable("throttled"));
        assert_eq!(
            run(&slow).unwrap_err().to_string(),
            "the SQS feed is unavailable: throttled"
        );
    }
}
