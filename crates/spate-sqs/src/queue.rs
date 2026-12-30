//! The queue the feed talks to: the calls it makes, as plain data, and
//! [`SdkQueue`], which makes them through the AWS SDK.
//!
//! The feed's tasks see only [`Queue`], so a scripted queue in the unit tests
//! stands in for SQS.

use crate::client;
use crate::error::{CallError, call_error};
use crate::startup::QueueAttributes;
use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::retry::RetryConfig;
use aws_sdk_sqs::types::{
    ChangeMessageVisibilityBatchRequestEntry, DeleteMessageBatchRequestEntry,
    MessageAttributeValue, MessageSystemAttributeName, QueueAttributeName,
    SendMessageBatchRequestEntry,
};
use spate_core::error::{ClientError, ErrorClass};
use spate_core::hash::FastMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

/// The String message attribute that carries a unit's id.
pub(crate) const UNIT_ATTRIBUTE: &str = "spate.unit";

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One `ReceiveMessage` call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReceiveRequest {
    pub(crate) max: i32,
    pub(crate) visibility: i32,
    pub(crate) wait: i32,
}

/// A message as a receive returned it, its attributes still unparsed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Received {
    pub(crate) message_id: String,
    pub(crate) handle: String,
    pub(crate) body: String,
    /// The `spate.unit` attribute.
    pub(crate) unit_id: Option<String>,
    /// `ApproximateReceiveCount`.
    pub(crate) receive_count: Option<String>,
}

/// One entry of a `SendMessageBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SendEntry {
    pub(crate) id: String,
    pub(crate) body: String,
    pub(crate) unit_id: String,
}

/// One entry of a `ChangeMessageVisibilityBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VisibilityEntry {
    pub(crate) id: String,
    pub(crate) handle: String,
    pub(crate) seconds: i32,
}

/// One entry of a `DeleteMessageBatch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DeleteEntry {
    pub(crate) id: String,
    pub(crate) handle: String,
}

/// A batch call that SQS answered: the entries it applied and those it
/// failed. An entry in neither list is the caller's to treat as failed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchOutcome {
    pub(crate) successful: Vec<String>,
    pub(crate) failed: Vec<EntryFailure>,
}

/// One failed entry of a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EntryFailure {
    pub(crate) id: String,
    pub(crate) sender_fault: bool,
    pub(crate) code: String,
    pub(crate) message: String,
}

/// The calls the feed makes. Every error is already classified.
pub(crate) trait Queue: Send + Sync + std::fmt::Debug + 'static {
    fn receive(&self, request: ReceiveRequest) -> BoxFuture<'_, Result<Vec<Received>, CallError>>;

    fn send_batch(&self, entries: Vec<SendEntry>)
    -> BoxFuture<'_, Result<BatchOutcome, CallError>>;

    /// A `ChangeMessageVisibilityBatch`. With `within` set, the call and
    /// its retries end after that long, or after the client's operation
    /// timeout if that is shorter, as a Retryable timeout.
    fn change_visibility_batch(
        &self,
        entries: Vec<VisibilityEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>>;

    /// A `DeleteMessageBatch`, bounded by `within` as
    /// [`change_visibility_batch`](Queue::change_visibility_batch) is.
    fn delete_batch(
        &self,
        entries: Vec<DeleteEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>>;
}

/// [`Queue`] over the AWS SDK's client.
#[derive(Debug)]
pub(crate) struct SdkQueue {
    pub(crate) client: Client,
    pub(crate) queue_url: String,
    /// Timeouts for `ReceiveMessage`, whose long poll outlasts the client's
    /// read timeout.
    pub(crate) receive_timeouts: aws_sdk_sqs::config::Builder,
    /// The key that adds a root CA, named when a server's certificate comes
    /// from an unknown issuer. `None` when the endpoint is not `https://`,
    /// which refuses the key.
    pub(crate) root_ca_key: Option<&'static str>,
}

impl SdkQueue {
    /// The attributes `names` of the queue at `queue_url`, which may be
    /// another queue than the one this reads, keyed by name.
    pub(crate) async fn attributes(
        &self,
        queue_url: &str,
        names: &[&str],
    ) -> Result<FastMap<String, String>, CallError> {
        let out = self
            .client
            .get_queue_attributes()
            .queue_url(queue_url)
            .set_attribute_names(Some(
                names.iter().map(|n| QueueAttributeName::from(*n)).collect(),
            ))
            .send()
            .await
            .map_err(|e| call_error("GetQueueAttributes", e, self.root_ca_key))?;
        Ok(out
            .attributes()
            .into_iter()
            .flatten()
            .map(|(name, value)| (name.as_str().to_owned(), value.clone()))
            .collect())
    }
}

impl QueueAttributes for SdkQueue {
    fn attributes<'a>(
        &'a self,
        queue_url: &'a str,
        names: &'static [&'static str],
    ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>> {
        Box::pin(SdkQueue::attributes(self, queue_url, names))
    }
}

/// An SDK builder refused an entry the feed built: a batcher bug.
fn built<T>(entry: Result<T, aws_sdk_sqs::error::BuildError>) -> Result<T, CallError> {
    entry.map_err(|e| CallError {
        class: ErrorClass::Fatal,
        batch_shape: true,
        message: "building a batch entry".to_owned(),
        source: Some(Arc::new(ClientError::new(e))),
    })
}

/// The timeouts that end a call and its retries after `within`. They set
/// only timeouts, so the client's retry config, and with it the attempt
/// count, still applies.
///
/// `within` comes from the feed's clock and the SDK enforces it on tokio
/// time, which is the same timeline in production.
fn bounded(within: Option<Duration>) -> Option<aws_sdk_sqs::config::Builder> {
    within.map(|within| {
        aws_sdk_sqs::config::Builder::default().timeout_config(client::timeouts(
            client::READ_TIMEOUT,
            within.min(client::OPERATION_TIMEOUT),
        ))
    })
}

fn failures(failed: &[aws_sdk_sqs::types::BatchResultErrorEntry]) -> Vec<EntryFailure> {
    failed
        .iter()
        .map(|f| EntryFailure {
            id: f.id().to_owned(),
            sender_fault: f.sender_fault(),
            code: f.code().to_owned(),
            message: f.message().unwrap_or_default().to_owned(),
        })
        .collect()
}

impl Queue for SdkQueue {
    fn receive(&self, request: ReceiveRequest) -> BoxFuture<'_, Result<Vec<Received>, CallError>> {
        Box::pin(async move {
            let out = self
                .client
                .receive_message()
                .queue_url(&self.queue_url)
                .max_number_of_messages(request.max)
                .visibility_timeout(request.visibility)
                .wait_time_seconds(request.wait)
                .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
                .message_attribute_names(UNIT_ATTRIBUTE)
                .customize()
                .config_override(self.receive_timeouts.clone())
                .send()
                .await
                .map_err(|e| call_error("ReceiveMessage", e, self.root_ca_key))?;
            Ok(out
                .messages()
                .iter()
                .map(|m| {
                    let system = |name: &MessageSystemAttributeName| {
                        m.attributes().and_then(|a| a.get(name)).cloned()
                    };
                    Received {
                        message_id: m.message_id().unwrap_or_default().to_owned(),
                        handle: m.receipt_handle().unwrap_or_default().to_owned(),
                        body: m.body().unwrap_or_default().to_owned(),
                        unit_id: m
                            .message_attributes()
                            .and_then(|a| a.get(UNIT_ATTRIBUTE))
                            .and_then(|v| v.string_value())
                            .map(str::to_owned),
                        receive_count: system(&MessageSystemAttributeName::ApproximateReceiveCount),
                    }
                })
                .collect())
        })
    }

    fn send_batch(
        &self,
        entries: Vec<SendEntry>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        Box::pin(async move {
            let mut call = self.client.send_message_batch().queue_url(&self.queue_url);
            for entry in entries {
                let mut message = SendMessageBatchRequestEntry::builder()
                    .id(entry.id)
                    .message_body(entry.body);
                if !entry.unit_id.is_empty() {
                    let id = built(
                        MessageAttributeValue::builder()
                            .data_type("String")
                            .string_value(entry.unit_id)
                            .build(),
                    )?;
                    message = message.message_attributes(UNIT_ATTRIBUTE, id);
                }
                call = call.entries(built(message.build())?);
            }
            // One attempt per call: the feed's own loop retries, and it must
            // see every failed attempt to know that SQS may hold the unit.
            let out = call
                .customize()
                .config_override(
                    aws_sdk_sqs::config::Builder::default()
                        .retry_config(RetryConfig::standard().with_max_attempts(1)),
                )
                .send()
                .await
                .map_err(|e| call_error("SendMessageBatch", e, self.root_ca_key))?;
            Ok(BatchOutcome {
                successful: out.successful().iter().map(|s| s.id().to_owned()).collect(),
                failed: failures(out.failed()),
            })
        })
    }

    fn change_visibility_batch(
        &self,
        entries: Vec<VisibilityEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        Box::pin(async move {
            let mut call = self
                .client
                .change_message_visibility_batch()
                .queue_url(&self.queue_url);
            for entry in entries {
                call = call.entries(built(
                    ChangeMessageVisibilityBatchRequestEntry::builder()
                        .id(entry.id)
                        .receipt_handle(entry.handle)
                        .visibility_timeout(entry.seconds)
                        .build(),
                )?);
            }
            let call = call.customize();
            let call = match bounded(within) {
                Some(timeouts) => call.config_override(timeouts),
                None => call,
            };
            let out = call
                .send()
                .await
                .map_err(|e| call_error("ChangeMessageVisibilityBatch", e, self.root_ca_key))?;
            Ok(BatchOutcome {
                successful: out.successful().iter().map(|s| s.id().to_owned()).collect(),
                failed: failures(out.failed()),
            })
        })
    }

    fn delete_batch(
        &self,
        entries: Vec<DeleteEntry>,
        within: Option<Duration>,
    ) -> BoxFuture<'_, Result<BatchOutcome, CallError>> {
        Box::pin(async move {
            let mut call = self
                .client
                .delete_message_batch()
                .queue_url(&self.queue_url);
            for entry in entries {
                call = call.entries(built(
                    DeleteMessageBatchRequestEntry::builder()
                        .id(entry.id)
                        .receipt_handle(entry.handle)
                        .build(),
                )?);
            }
            let call = call.customize();
            let call = match bounded(within) {
                Some(timeouts) => call.config_override(timeouts),
                None => call,
            };
            let out = call
                .send()
                .await
                .map_err(|e| call_error("DeleteMessageBatch", e, self.root_ca_key))?;
            Ok(BatchOutcome {
                successful: out.successful().iter().map(|s| s.id().to_owned()).collect(),
                failed: failures(out.failed()),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins that a refused batch entry is a batch-shape failure carrying the
    /// builder's error as its source.
    #[test]
    fn a_refused_entry_carries_the_builder_error() {
        let refused = aws_sdk_sqs::error::BuildError::missing_field("id", "an entry needs one");
        let e = built::<()>(Err(refused)).unwrap_err();
        assert!(e.batch_shape && e.class == ErrorClass::Fatal, "{e:?}");
        assert_eq!(e.message, "building a batch entry");
        let shown = spate_core::error::chain(&e);
        assert!(shown.contains("an entry needs one"), "{shown}");
    }
    use crate::config::SqsFeedConfig;
    use crate::config::tests::{PARTITION_REGIONS, sdk_host};
    use crate::store::SqsStoreConfig;
    use crate::test_stub::{Issuer, ScriptedCredentials, queue_with, sqs_stub, test_wall};
    use aws_credential_types::provider::{self, error::CredentialsError};
    use aws_sdk_sqs::config::http::HttpResponse;
    use aws_sdk_sqs::config::interceptors::BeforeTransmitInterceptorContextRef;
    use aws_sdk_sqs::config::retry::{ReconnectMode, RetryConfig};
    use aws_sdk_sqs::config::timeout::TimeoutConfig;
    use aws_sdk_sqs::config::{
        ConfigBag, Credentials, Intercept, Region, RuntimeComponents, SharedCredentialsProvider,
    };
    use aws_sdk_sqs::error::{BoxError, SdkError};
    use aws_smithy_types::retry::RetrySpec;
    use spate_core::clock::tokio::{Stopwatch, SystemClock};
    use spate_core::config::SectionPath;
    use spate_core::tls::{SystemRoots, TrustRoots};
    use spate_test_support::{TestCa, serve_tls, silent_server};
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    /// An [`SdkQueue`] over `config` through `store`, with a static access
    /// key.
    async fn queue_for(config: &SqsFeedConfig, store: &SqsStoreConfig) -> SdkQueue {
        let credentials = Credentials::new("x", "x", None, None, "test");
        let step = std::sync::Mutex::new("starting");
        crate::client::sdk_queue_with(
            config,
            store,
            &SectionPath::unplaced("sqs"),
            Some(SharedCredentialsProvider::new(credentials)),
            &step,
            crate::test_stub::system_roots,
        )
        .await
        .unwrap()
    }

    /// A store calling `endpoint` in `region`.
    fn store_at(region: Option<&str>, endpoint: &str) -> SqsStoreConfig {
        let mut store = SqsStoreConfig::new();
        store.region = region.map(str::to_owned);
        store.endpoint = Some(endpoint.to_owned());
        store
    }

    /// An [`SdkQueue`] over `endpoint`, with a static access key.
    async fn queue_at(endpoint: &str) -> SdkQueue {
        queue_for(
            &SqsFeedConfig::new(format!("{endpoint}/000000000000/jobs")),
            &store_at(Some("eu-west-2"), endpoint),
        )
        .await
    }

    /// Records the retry and timeout settings a call resolves, then stops it
    /// before anything is sent.
    #[derive(Debug, Clone, Default)]
    struct Resolved(Arc<std::sync::Mutex<Option<(RetryConfig, TimeoutConfig)>>>);

    impl Intercept for Resolved {
        fn name(&self) -> &'static str {
            "Resolved"
        }

        fn read_before_transmit(
            &self,
            _: &BeforeTransmitInterceptorContextRef<'_>,
            _: &RuntimeComponents,
            cfg: &mut ConfigBag,
        ) -> Result<(), BoxError> {
            let retry = cfg.load::<RetryConfig>().cloned().expect("a retry config");
            let timeouts = cfg.load::<TimeoutConfig>().cloned().expect("timeouts");
            *self.0.lock().unwrap() = Some((retry, timeouts));
            Err("stopped before sending".into())
        }
    }

    impl Resolved {
        fn take(&self) -> (RetryConfig, TimeoutConfig) {
            self.0
                .lock()
                .unwrap()
                .take()
                .expect("the call reached the interceptor")
        }
    }

    /// Pins the retry and timeout settings the client resolves: the SDK's
    /// retry behavior 2.1 with a 50 ms first backoff, three attempts, a
    /// reconnect after a transient error, and the feed's own timeouts, which
    /// the SDK's defaults do not replace. `ReceiveMessage` is marked long
    /// polling and keeps its longer timeouts.
    #[tokio::test]
    async fn the_client_resolves_its_retry_and_timeout_settings() {
        let queue = queue_at("http://127.0.0.1:1").await;
        let assert_retry = |retry: &RetryConfig| {
            let spec = retry.retry_spec().expect("a retry spec");
            assert!(spec.is_at_least(RetrySpec::V2_1), "{retry:?}");
            assert_eq!(
                spec.non_throttling_initial_backoff(),
                Duration::from_millis(50)
            );
            assert_eq!(retry.max_attempts(), 3);
            assert_eq!(
                retry.reconnect_mode(),
                ReconnectMode::ReconnectOnTransientError
            );
            spec.long_polling()
        };
        let assert_timeouts = |timeouts: &TimeoutConfig, read: u64, operation: u64| {
            assert_eq!(timeouts.connect_timeout(), Some(Duration::from_secs(5)));
            assert_eq!(timeouts.read_timeout(), Some(Duration::from_secs(read)));
            assert_eq!(
                timeouts.operation_timeout(),
                Some(Duration::from_secs(operation))
            );
        };

        let seen = Resolved::default();
        let _ = queue
            .client
            .delete_message_batch()
            .queue_url(&queue.queue_url)
            .customize()
            .config_override(aws_sdk_sqs::config::Builder::default().interceptor(seen.clone()))
            .send()
            .await;
        let (retry, timeouts) = seen.take();
        assert!(!assert_retry(&retry), "only a receive long-polls");
        assert_timeouts(&timeouts, 5, 30);

        let seen = Resolved::default();
        let _ = queue
            .client
            .receive_message()
            .queue_url(&queue.queue_url)
            .customize()
            .config_override(queue.receive_timeouts.clone().interceptor(seen.clone()))
            .send()
            .await;
        let (retry, timeouts) = seen.take();
        assert!(assert_retry(&retry), "a receive long-polls");
        assert_timeouts(&timeouts, 25, 60);
    }

    /// Pins that the client takes its region from the queue URL's host, in
    /// one region per partition the SDK lists, when `region` is unset.
    #[tokio::test]
    async fn the_client_takes_its_region_from_the_queue_url_host() {
        for region in PARTITION_REGIONS {
            let host = sdk_host(region, false, false).await;
            let queue = queue_for(
                &SqsFeedConfig::new(format!("https://{host}/000000000000/jobs")),
                &store_at(None, "http://127.0.0.1:1"),
            )
            .await;
            assert_eq!(
                queue.client.config().region(),
                Some(&Region::new(region)),
                "{host}"
            );
        }
    }

    /// Pins that the store's `region` wins over the region the queue URL's
    /// host names.
    #[tokio::test]
    async fn the_client_takes_the_stores_region() {
        let queue = queue_for(
            &SqsFeedConfig::new("https://sqs.eu-west-2.amazonaws.com/000000000000/jobs"),
            &store_at(Some("us-east-1"), "http://127.0.0.1:1"),
        )
        .await;
        assert_eq!(
            queue.client.config().region(),
            Some(&Region::new("us-east-1"))
        );
    }

    /// Pins that a private CA the system trust store yields is trusted: a
    /// `GetQueueAttributes` call to a server it signed succeeds.
    #[tokio::test]
    async fn a_private_ca_in_the_system_store_is_trusted() {
        let ca = TestCa::new("private");
        let addr = serve_tls(ca.server_config(None), |mut tls| async move {
            let mut buf = vec![0u8; 65536];
            let _ = tls.read(&mut buf).await;
            let body = r#"{"Attributes":{"QueueArn":"arn:aws:sqs:eu-west-2:000000000000:jobs"}}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\n\
                 Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let _ = tls.write_all(reply.as_bytes()).await;
            let _ = tokio::io::copy(&mut tls, &mut tokio::io::sink()).await;
        })
        .await;
        let roots = TrustRoots::load(SystemRoots::from_certs(vec![ca.der()]), None).unwrap();
        let http = crate::client::http_client(&roots).unwrap();
        let endpoint = format!("https://{addr}");
        let conf = aws_sdk_sqs::Config::builder()
            .behavior_version(crate::client::behavior_version())
            .http_client(http)
            .endpoint_url(&endpoint)
            .region(Region::new("eu-west-2"))
            .credentials_provider(Credentials::new("x", "x", None, None, "test"))
            .build();
        let queue = SdkQueue {
            client: Client::from_conf(conf),
            queue_url: format!("{endpoint}/000000000000/jobs"),
            receive_timeouts: aws_sdk_sqs::config::Builder::default(),
            root_ca_key: Some("tls.root_ca"),
        };
        let attributes = queue
            .attributes(&queue.queue_url, &["QueueArn"])
            .await
            .unwrap();
        assert_eq!(
            attributes.get("QueueArn").map(String::as_str),
            Some("arn:aws:sqs:eu-west-2:000000000000:jobs")
        );
    }

    /// Pins that a server whose certificate the client does not trust fails
    /// the call as Fatal, with the TLS error in its message and how to trust
    /// the issuer.
    #[tokio::test]
    async fn a_rejected_tls_handshake_is_fatal() {
        let ca = TestCa::new("untrusted");
        let addr = serve_tls(ca.server_config(None), |_| async {}).await;
        let queue = queue_at(&format!("https://{addr}")).await;
        let e = queue
            .attributes(&queue.queue_url, &["QueueArn"])
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal, "{}", e.message);
        assert_eq!(
            e.message,
            "SQS GetQueueAttributes; add the issuing CA to the system trust store or \
             `tls.root_ca`"
        );
        let shown = spate_core::error::chain(&e);
        assert_eq!(
            shown
                .matches("invalid peer certificate: UnknownIssuer")
                .count(),
            1,
            "{shown}"
        );
    }

    /// Pins that the hint names `tls.root_ca` only for an `https://`
    /// endpoint, since any other refuses the key.
    #[tokio::test]
    async fn the_root_ca_hint_follows_the_endpoint_scheme() {
        assert_eq!(
            queue_at("https://127.0.0.1:1").await.root_ca_key,
            Some("tls.root_ca")
        );
        assert_eq!(queue_at("http://127.0.0.1:1").await.root_ca_key, None);
    }

    /// An [`SdkQueue`] over a listener that reads every request and never
    /// answers, with tokio time paused.
    async fn silent_queue() -> SdkQueue {
        let queue = queue_at(&format!("http://{}", silent_server())).await;
        tokio::time::pause();
        queue
    }

    /// Pins that `within` bounds a `ChangeMessageVisibilityBatch` and its
    /// retries: against a server that never answers, the call fails as
    /// Retryable after `within` and before twice `within`.
    #[tokio::test]
    async fn a_visibility_call_ends_within_its_bound() {
        let queue = silent_queue().await;
        let within = Duration::from_secs(1);
        let started = Stopwatch::start(&SystemClock);
        let entry = VisibilityEntry {
            id: "0".to_owned(),
            handle: "h".to_owned(),
            seconds: 0,
        };
        let e = queue
            .change_visibility_batch(vec![entry], Some(within))
            .await
            .unwrap_err();
        let elapsed = started.elapsed(&SystemClock);
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        assert!(
            elapsed >= within && elapsed < within * 2,
            "ended after {elapsed:?}: {}",
            e.message
        );
    }

    /// Pins that `within` bounds a `DeleteMessageBatch` and its retries, as
    /// it does a visibility change.
    #[tokio::test]
    async fn a_delete_call_ends_within_its_bound() {
        let queue = silent_queue().await;
        let within = Duration::from_secs(1);
        let started = Stopwatch::start(&SystemClock);
        let entry = DeleteEntry {
            id: "0".to_owned(),
            handle: "h".to_owned(),
        };
        let e = queue
            .delete_batch(vec![entry], Some(within))
            .await
            .unwrap_err();
        let elapsed = started.elapsed(&SystemClock);
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        assert!(
            elapsed >= within && elapsed < within * 2,
            "ended after {elapsed:?}: {}",
            e.message
        );
    }

    /// Calls the batch call `op` names with one entry, bounded by `within`.
    async fn one_entry(
        queue: &SdkQueue,
        op: &str,
        within: Option<Duration>,
    ) -> Result<BatchOutcome, CallError> {
        if op == "visibility" {
            let entry = VisibilityEntry {
                id: "0".to_owned(),
                handle: "h".to_owned(),
                seconds: 30,
            };
            queue.change_visibility_batch(vec![entry], within).await
        } else {
            let entry = DeleteEntry {
                id: "0".to_owned(),
                handle: "h".to_owned(),
            };
            queue.delete_batch(vec![entry], within).await
        }
    }

    /// Pins that a credentials load a bounded call gives up on finishes for
    /// the next call, while `within` still ends the call that gave up.
    #[tokio::test]
    async fn a_credentials_load_given_up_by_one_call_finishes_for_the_next() {
        let within = Some(Duration::from_secs(1));
        for op in ["visibility", "delete"] {
            let (http, answered) = sqs_stub();
            let credentials = ScriptedCredentials::slow_reloads(Duration::from_millis(1_200));
            let (queue, _) =
                queue_with(http, Duration::from_secs(60), credentials.provider()).await;
            tokio::time::pause();
            one_entry(&queue, op, None).await.unwrap();
            let started = Stopwatch::start(&SystemClock);
            let e = one_entry(&queue, op, within).await.unwrap_err();
            let elapsed = started.elapsed(&SystemClock);
            assert_eq!(e.class, ErrorClass::Retryable, "{op}: {}", e.message);
            assert!(
                elapsed >= Duration::from_secs(1) && elapsed < Duration::from_secs(2),
                "{op}: ended after {elapsed:?}"
            );
            assert_eq!(
                credentials.finished(),
                1,
                "{op}: the reload is still running"
            );
            let third = one_entry(&queue, op, within).await;
            assert!(
                third.is_ok(),
                "{op}: {third:?}, loads started {}",
                credentials.started()
            );
            assert_eq!(credentials.started(), 2, "{op}");
            let reached = if op == "visibility" {
                &answered.extended
            } else {
                &answered.deleted
            };
            assert_eq!(reached.load(Ordering::SeqCst), 2, "{op}");
            tokio::time::resume();
        }
    }

    /// An [`SdkQueue`] over the answering stub whose every credentials load
    /// fails with `error`.
    async fn failing_credentials(
        error: impl Fn() -> CredentialsError + Send + Sync + 'static,
    ) -> SdkQueue {
        let (http, _) = sqs_stub();
        let error = Arc::new(error);
        let credentials = ScriptedCredentials::new(move |_| {
            let error = Arc::clone(&error);
            Box::pin(async move { Err(error()) })
        });
        queue_with(http, Duration::from_secs(60), credentials.provider())
            .await
            .0
    }

    /// Pins that a failed credentials load fails the call as Retryable with
    /// the load's cause in its message.
    #[tokio::test]
    async fn a_failed_credentials_load_reads_retryable_with_its_cause() {
        let queue =
            failing_credentials(|| CredentialsError::provider_error("no profile named ops")).await;
        let e = one_entry(&queue, "visibility", Some(Duration::from_secs(1)))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        let shown = spate_core::error::chain(&e);
        assert!(shown.contains("no profile named ops"), "{shown}");
    }

    /// An STS or SSO answer with `status` and `code`, as an `E` the
    /// credentials load's error carries.
    fn credentials_answer<E>(
        status: u16,
        code: &str,
        generic: fn(aws_smithy_types::error::ErrorMetadata) -> E,
    ) -> SdkError<E, HttpResponse> {
        let meta = aws_smithy_types::error::ErrorMetadata::builder()
            .code(code)
            .message("from the credentials service")
            .build();
        let raw = HttpResponse::new(
            status.try_into().unwrap(),
            aws_smithy_types::body::SdkBody::empty(),
        );
        SdkError::service_error(generic(meta), raw)
    }

    /// Pins that a credentials load STS refused with a 401 or 403, or SSO
    /// with a 403, fails the call as Fatal, and that every other answer,
    /// a 400 and SSO's 401 included, leaves it Retryable.
    #[tokio::test]
    async fn a_refusal_in_a_credentials_load_is_fatal() {
        use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
        use aws_sdk_sts::operation::assume_role::AssumeRoleError;
        use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
        type Answer = fn() -> CredentialsError;
        let cases: [(&str, Answer, ErrorClass); 13] = [
            (
                "403 AccessDenied",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        403,
                        "AccessDenied",
                        AssumeRoleError::generic,
                    ))
                },
                ErrorClass::Fatal,
            ),
            (
                "401 InvalidClientTokenId",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        401,
                        "InvalidClientTokenId",
                        AssumeRoleError::generic,
                    ))
                },
                ErrorClass::Fatal,
            ),
            (
                "403 Throttling",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        403,
                        "Throttling",
                        AssumeRoleError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "400 ExpiredToken",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        400,
                        "ExpiredToken",
                        AssumeRoleError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "500 InternalFailure",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        500,
                        "InternalFailure",
                        AssumeRoleError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "web identity 403 AccessDenied",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        403,
                        "AccessDenied",
                        AssumeRoleWithWebIdentityError::generic,
                    ))
                },
                ErrorClass::Fatal,
            ),
            (
                "web identity 401 InvalidClientTokenId",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        401,
                        "InvalidClientTokenId",
                        AssumeRoleWithWebIdentityError::generic,
                    ))
                },
                ErrorClass::Fatal,
            ),
            (
                "web identity 400 IDPCommunicationError",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        400,
                        "IDPCommunicationError",
                        AssumeRoleWithWebIdentityError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "SSO 403 ForbiddenException",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        403,
                        "ForbiddenException",
                        GetRoleCredentialsError::generic,
                    ))
                },
                ErrorClass::Fatal,
            ),
            (
                "SSO 401 UnauthorizedException",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        401,
                        "UnauthorizedException",
                        GetRoleCredentialsError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "SSO 403 ThrottlingException",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        403,
                        "ThrottlingException",
                        GetRoleCredentialsError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "SSO 429 TooManyRequestsException",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        429,
                        "TooManyRequestsException",
                        GetRoleCredentialsError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
            (
                "SSO 500 InternalFailure",
                || {
                    CredentialsError::provider_error(credentials_answer(
                        500,
                        "InternalFailure",
                        GetRoleCredentialsError::generic,
                    ))
                },
                ErrorClass::Retryable,
            ),
        ];
        for (name, answer, class) in cases {
            let queue = failing_credentials(answer).await;
            let e = one_entry(&queue, "visibility", Some(Duration::from_secs(1)))
                .await
                .unwrap_err();
            assert_eq!(e.class, class, "{name}: {}", e.message);
            let shown = spate_core::error::chain(&e);
            assert!(
                shown.contains("from the credentials service"),
                "{name}: {shown}"
            );
        }
    }

    /// Pins that a credentials load the TLS layer rejected fails the call
    /// as Fatal with the TLS error in its message.
    #[tokio::test]
    async fn a_credentials_load_rejected_by_tls_keeps_its_class() {
        let queue = failing_credentials(|| {
            CredentialsError::provider_error(rustls::Error::InvalidCertificate(
                rustls::CertificateError::UnknownIssuer,
            ))
        })
        .await;
        let e = one_entry(&queue, "visibility", Some(Duration::from_secs(1)))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal, "{}", e.message);
        let shown = spate_core::error::chain(&e);
        assert!(shown.contains("UnknownIssuer"), "{shown}");
    }

    const HOUR: Duration = Duration::from_secs(3600);
    const STEP: Duration = Duration::from_secs(10);

    /// An [`SdkQueue`] whose `n`th credentials load runs `load(n, issuer)`,
    /// against an SQS that checks the key, with tokio time paused.
    async fn issued_queue(
        load: impl Fn(usize, Arc<Issuer>) -> BoxFuture<'static, provider::Result>
        + Send
        + Sync
        + 'static,
    ) -> (SdkQueue, Arc<Issuer>, Arc<ScriptedCredentials>) {
        let issuer = Arc::new(Issuer::default());
        let given = Arc::clone(&issuer);
        let credentials = ScriptedCredentials::new(move |n| load(n, Arc::clone(&given)));
        let (queue, _) = queue_with(issuer.sqs(), HOUR, credentials.provider()).await;
        tokio::time::pause();
        (queue, issuer, credentials)
    }

    /// Extends a unit every [`STEP`] until `until`, returning when each call
    /// started, since the first, and what came of it.
    async fn extend_until(
        queue: &SdkQueue,
        until: Duration,
    ) -> Vec<(Duration, Result<BatchOutcome, CallError>)> {
        let start = Stopwatch::start(&SystemClock);
        let mut calls = Vec::new();
        while start.elapsed(&SystemClock) < until {
            let at = start.elapsed(&SystemClock);
            calls.push((at, one_entry(queue, "visibility", Some(STEP)).await));
            tokio::time::sleep(STEP).await;
        }
        calls
    }

    /// The calls that failed. The first one starts in the last 90 s of the
    /// first hour, but for one step.
    fn failed_from_the_last_stretch(
        calls: Vec<(Duration, Result<BatchOutcome, CallError>)>,
    ) -> Vec<(Duration, CallError)> {
        let failed: Vec<_> = calls
            .into_iter()
            .filter_map(|(at, got)| got.err().map(|e| (at, e)))
            .collect();
        let first = failed.first().expect("a call failed").0;
        let stretch = HOUR - Duration::from_secs(90);
        assert!(
            first + STEP >= stretch && first <= HOUR + STEP,
            "first failed at {first:?}"
        );
        failed
    }

    /// Pins that an outage of the credentials' source from before they
    /// expire until after costs no call until their last 90 s, that each
    /// failure from then on is Retryable and names the outage, and that
    /// calls succeed once it ends. No request is signed with expired keys.
    #[tokio::test]
    async fn an_outage_past_the_credentials_expiry_is_ridden_out() {
        let end = HOUR + Duration::from_secs(600);
        let back = test_wall() + end;
        let (queue, issuer, _) = issued_queue(move |n, issuer| {
            Box::pin(async move {
                if n > 0 && test_wall() < back {
                    return Err(CredentialsError::provider_error("sts down"));
                }
                Ok(issuer.issue(HOUR))
            })
        })
        .await;
        let failed = failed_from_the_last_stretch(
            extend_until(&queue, end + Duration::from_secs(300)).await,
        );
        for (at, e) in &failed {
            assert_eq!(e.class, ErrorClass::Retryable, "{at:?}: {}", e.message);
            let shown = spate_core::error::chain(e);
            assert!(shown.contains("sts down"), "{at:?}: {shown}");
        }
        let last = failed.last().unwrap().0;
        assert!(
            last >= HOUR && last <= end + STEP,
            "last failed at {last:?}"
        );
        assert_eq!(issuer.signed_expired.load(Ordering::SeqCst), 0);
    }

    /// Pins that a refusal on a refresh costs no call until the credentials'
    /// last 90 s, at whatever depth the SDK marks it, and then fails calls
    /// with its own class and text: STS's 403 is Fatal, SSO's 401 Retryable.
    #[tokio::test]
    async fn a_refusal_on_a_refresh_waits_for_the_last_stretch() {
        use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
        use aws_sdk_sts::operation::assume_role::AssumeRoleError;
        type Answer = fn() -> CredentialsError;
        let denied: Answer = || {
            CredentialsError::non_recoverable(credentials_answer(
                403,
                "AccessDenied",
                AssumeRoleError::generic,
            ))
        };
        let through_profile: Answer =
            || {
                CredentialsError::provider_error(CredentialsError::non_recoverable(
                    credentials_answer(403, "AccessDenied", AssumeRoleError::generic),
                ))
            };
        let revoked: Answer = || {
            CredentialsError::provider_error(CredentialsError::non_recoverable(credentials_answer(
                401,
                "UnauthorizedException",
                GetRoleCredentialsError::generic,
            )))
        };
        for (name, answer, class) in [
            ("refused", denied, ErrorClass::Fatal),
            (
                "refused through a profile",
                through_profile,
                ErrorClass::Fatal,
            ),
            ("a revoked login", revoked, ErrorClass::Retryable),
        ] {
            let (queue, issuer, _) = issued_queue(move |n, issuer| {
                Box::pin(async move {
                    if n > 0 {
                        return Err(answer());
                    }
                    Ok(issuer.issue(HOUR))
                })
            })
            .await;
            let calls = extend_until(&queue, HOUR + Duration::from_secs(60)).await;
            for (at, e) in failed_from_the_last_stretch(calls) {
                assert_eq!(e.class, class, "{name}, {at:?}: {}", e.message);
                let shown = spate_core::error::chain(&e);
                assert!(
                    shown.contains("from the credentials service"),
                    "{name}: {shown}"
                );
            }
            assert_eq!(issuer.signed_expired.load(Ordering::SeqCst), 0, "{name}");
            tokio::time::resume();
        }
    }

    /// Pins what becomes of a key SQS rejects before it expires: an
    /// extension is signed again with a new one, and is Retryable when the
    /// new one takes too long to load, which a later call then uses. It is
    /// Fatal when SQS rejects the new one too, and on a publish, which makes
    /// one attempt.
    #[tokio::test]
    async fn a_key_sqs_rejects_is_replaced() {
        let slow = Duration::from_secs(2);
        for (name, reload, publish, rejected, want) in [
            ("replaced", Duration::ZERO, false, 1, None),
            (
                "slow to replace",
                slow,
                false,
                1,
                Some(ErrorClass::Retryable),
            ),
            (
                "rejected again",
                Duration::ZERO,
                false,
                9,
                Some(ErrorClass::Fatal),
            ),
            ("publish", Duration::ZERO, true, 1, Some(ErrorClass::Fatal)),
        ] {
            let (queue, issuer, _) = issued_queue(move |n, issuer| {
                Box::pin(async move {
                    if n > 0 {
                        tokio::time::sleep(reload).await;
                    }
                    Ok(issuer.issue(HOUR))
                })
            })
            .await;
            one_entry(&queue, "visibility", Some(STEP)).await.unwrap();
            issuer.rejected.store(rejected, Ordering::SeqCst);
            let got = if publish {
                queue.send_batch(vec![publish_entry()]).await
            } else {
                one_entry(&queue, "visibility", Some(STEP)).await
            };
            assert_eq!(got.as_ref().err().map(|e| e.class), want, "{name}: {got:?}");
            if want == Some(ErrorClass::Retryable) {
                tokio::time::sleep(STEP).await;
                one_entry(&queue, "visibility", Some(STEP)).await.unwrap();
            }
            tokio::time::resume();
        }
    }

    /// Pins that a key SQS rejects shortly after a failed refresh is not
    /// replaced: the SDK's identity cache is waiting before its next load.
    #[tokio::test]
    async fn a_key_rejected_after_a_failed_refresh_is_fatal() {
        let (queue, issuer, credentials) = issued_queue(|n, issuer| {
            Box::pin(async move {
                if n == 1 {
                    return Err(CredentialsError::provider_error("sts down"));
                }
                Ok(issuer.issue(HOUR))
            })
        })
        .await;
        one_entry(&queue, "visibility", Some(STEP)).await.unwrap();
        // Inside the last 15 minutes, where the cache refreshes early.
        tokio::time::sleep(HOUR - Duration::from_secs(890)).await;
        one_entry(&queue, "visibility", Some(STEP)).await.unwrap();
        assert_eq!(credentials.started(), 2, "the early refresh failed");
        issuer.rejected.store(1, Ordering::SeqCst);
        let e = one_entry(&queue, "visibility", Some(STEP))
            .await
            .unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal, "{e:?}");
        assert_eq!(credentials.started(), 2, "no load after the rejection");
    }

    fn publish_entry() -> SendEntry {
        SendEntry {
            id: "0".to_owned(),
            body: "b".to_owned(),
            unit_id: "u".to_owned(),
        }
    }

    /// Pins that a load slower than an extension's bound costs no extension
    /// while the credentials have time left, and that a later refresh uses
    /// what it loaded.
    #[tokio::test]
    async fn a_slow_load_costs_no_extension_before_the_last_stretch() {
        let (queue, issuer, credentials) = issued_queue(|n, issuer| {
            Box::pin(async move {
                if n > 0 {
                    tokio::time::sleep(Duration::from_secs(20)).await;
                }
                Ok(issuer.issue(HOUR))
            })
        })
        .await;
        for (at, got) in extend_until(&queue, 2 * HOUR).await {
            assert!(got.is_ok(), "{at:?}: {got:?}");
        }
        assert_eq!(credentials.started(), credentials.finished());
        assert!(credentials.started() <= 4, "{}", credentials.started());
        assert_eq!(issuer.signed_expired.load(Ordering::SeqCst), 0);
    }

    /// Pins that no request is signed with expired keys while each load
    /// hangs, whatever bound the SDK derives from a call's own settings: a
    /// publish makes one attempt, and a receive runs for a minute.
    #[tokio::test]
    async fn a_hanging_load_never_signs_with_expired_keys() {
        for publish in [true, false] {
            let (queue, issuer, credentials) = issued_queue(|n, issuer| {
                Box::pin(async move {
                    if n > 0 {
                        std::future::pending::<()>().await;
                    }
                    Ok(issuer.issue(HOUR))
                })
            })
            .await;
            let start = Stopwatch::start(&SystemClock);
            let mut last = Ok(());
            while start.elapsed(&SystemClock) < HOUR + Duration::from_secs(300) {
                last = if publish {
                    queue.send_batch(vec![publish_entry()]).await.map(drop)
                } else {
                    let request = ReceiveRequest {
                        max: 1,
                        visibility: 30,
                        wait: 0,
                    };
                    queue.receive(request).await.map(drop)
                };
                tokio::time::sleep(STEP).await;
            }
            assert_eq!(last.unwrap_err().class, ErrorClass::Retryable);
            assert!(credentials.started() > 1, "no refresh started");
            assert_eq!(
                issuer.signed_expired.load(Ordering::SeqCst),
                0,
                "publish {publish}"
            );
            tokio::time::resume();
        }
    }

    /// Pins that a queue holding a finished credentials load nobody awaited
    /// prints neither the secret key nor the session token.
    #[tokio::test]
    async fn a_queue_prints_no_secret_after_a_load() {
        let (http, _) = sqs_stub();
        let credentials = ScriptedCredentials::slow_reloads(Duration::from_millis(1_200));
        let (queue, _) = queue_with(http, Duration::from_secs(60), credentials.provider()).await;
        tokio::time::pause();
        one_entry(&queue, "visibility", None).await.unwrap();
        one_entry(&queue, "visibility", Some(Duration::from_secs(1)))
            .await
            .unwrap_err();
        credentials.until_finished(2).await;
        let printed = format!("{queue:?}");
        assert!(!printed.contains("s3cr3t"), "{printed}");
        assert!(!printed.contains("t0k3n"), "{printed}");
    }

    /// Pins that the client loads through [`SharedLoad`] on the AWS
    /// provider chain as well as on a provider the caller passes.
    ///
    /// [`SharedLoad`]: crate::credentials::SharedLoad
    #[tokio::test]
    async fn the_default_chain_is_wrapped_too() {
        let config = SqsFeedConfig::new("http://127.0.0.1:1/000000000000/jobs");
        let store = store_at(Some("eu-west-2"), "http://127.0.0.1:1");
        let step = std::sync::Mutex::new("starting");
        let given = Credentials::new("x", "x", None, None, "test");
        for credentials in [None, Some(SharedCredentialsProvider::new(given))] {
            let explicit = credentials.is_some();
            let queue = crate::client::sdk_queue_with(
                &config,
                &store,
                &SectionPath::unplaced("sqs"),
                credentials,
                &step,
                crate::test_stub::system_roots,
            )
            .await
            .unwrap();
            // The SDK's config has no getter for the provider it signs with;
            // its `Debug` prints the identity resolvers.
            let printed = format!("{:?}", queue.client.config());
            assert!(
                printed.contains("SharedLoad"),
                "explicit {explicit}: {printed}"
            );
        }
    }
}
