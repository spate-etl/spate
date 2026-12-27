//! SDK errors classified as Fatal or Retryable.
//!
//! A credential, permission or TLS rejection, a KMS key the queue cannot
//! use, a missing queue, a malformed batch and any other 400 answer that
//! carries an error code are Fatal: retrying cannot succeed. So is STS
//! answering 401 or 403 to the role a credentials load assumes, SSO
//! answering 403 to the role a profile names, and instance metadata
//! answering 403 to a credentials load. Throttling, the in-flight
//! message limit and a request timeout are Retryable whatever status carries
//! them, as is everything else: 5xx, timeouts, an answer with no code and any
//! other failure to load credentials.

use crate::credentials::failed_load;
use aws_config::imds::client::error::{ImdsError, TokenError};
use aws_sdk_sqs::config::http::HttpResponse;
use aws_sdk_sqs::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_sqs::operation::change_message_visibility_batch::ChangeMessageVisibilityBatchError;
use aws_sdk_sqs::operation::delete_message_batch::DeleteMessageBatchError;
use aws_sdk_sqs::operation::get_queue_attributes::GetQueueAttributesError;
use aws_sdk_sqs::operation::receive_message::ReceiveMessageError;
use aws_sdk_sqs::operation::send_message_batch::SendMessageBatchError;
use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
use aws_sdk_sts::operation::assume_role::AssumeRoleError;
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use spate_core::error::{ClientError, ErrorClass};
use spate_core::feed::{FeedError, FeedErrorKind};
use std::error::Error;
use std::fmt;
use std::sync::Arc;

/// The prefix SQS puts on its own error codes in the query protocol, which
/// the JSON protocol reports through its compatibility header.
const PREFIX: &str = "AWS.SimpleQueueService.";

/// Codes that mean the queue's URL names nothing.
const MISSING_QUEUE: &[&str] = &["QueueDoesNotExist", "NonExistentQueue"];

/// Codes for a batch the feed built wrongly. Sending it again fails the same
/// way.
pub(crate) const BATCH_SHAPE: &[&str] = &[
    "BatchRequestTooLong",
    "TooManyEntriesInBatchRequest",
    "BatchEntryIdsNotDistinct",
    "EmptyBatchRequest",
    "InvalidBatchEntryId",
];

/// Codes for a rejected credential, signature or request.
const REJECTED: &[&str] = &[
    "AccessDenied",
    "InvalidAttributeName",
    "UnsupportedOperation",
    "InvalidClientTokenId",
    "SignatureDoesNotMatch",
    "ExpiredToken",
    "InvalidAddress",
    "InvalidSecurity",
];

/// Codes for a queue's KMS key that SQS cannot use until an operator changes
/// the key or its policy. `KMS.ThrottlingException` stays Retryable.
const KMS_KEY: &[&str] = &[
    "KMS.AccessDeniedException",
    "KMS.DisabledException",
    "KMS.NotFoundException",
    "KMS.InvalidStateException",
    "KMS.OptInRequired",
    "KMS.InvalidKeyUsageException",
];

/// Codes for a limit or a timeout that clears without an operator, whatever
/// status carries them: the SDK's own throttling and transient codes, plus
/// SQS's KMS throttling and in-flight message limit.
const RETRYABLE: &[&str] = &[
    "Throttling",
    "ThrottlingException",
    "ThrottledException",
    "RequestThrottledException",
    "TooManyRequestsException",
    "ProvisionedThroughputExceededException",
    "TransactionInProgressException",
    "RequestLimitExceeded",
    "BandwidthLimitExceeded",
    "LimitExceededException",
    "RequestThrottled",
    "SlowDown",
    "PriorRequestNotComplete",
    "EC2ThrottledException",
    "RequestTimeout",
    "RequestTimeoutException",
    "KMS.ThrottlingException",
    "OverLimit",
];

/// Whether `code` is `name`, bare or with SQS's `AWS.SimpleQueueService.`
/// prefix.
pub(crate) fn code_is(code: &str, name: &str) -> bool {
    code.strip_prefix(PREFIX).unwrap_or(code) == name
}

fn code_in(code: &str, names: &[&str]) -> bool {
    names.iter().any(|name| code_is(code, name))
}

/// A failed call, classified.
#[derive(Clone, Debug)]
pub(crate) struct CallError {
    /// How a caller reacts: `Fatal` or `Retryable`, never `RecordLevel`.
    pub(crate) class: ErrorClass,
    /// The call failed on a batch-shape code: a batcher bug.
    pub(crate) batch_shape: bool,
    /// What the feed was doing, such as the call, and the trust hint for a
    /// certificate from an unknown issuer.
    pub(crate) message: String,
    /// The SDK's error, held with its text cut to the bound and without the
    /// raw HTTP response its own `Debug` prints.
    pub(crate) source: Option<Arc<ClientError>>,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for CallError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source.as_deref().map(|e| e as &(dyn Error + 'static))
    }
}

impl CallError {
    /// A feed error of `kind` with this call as its reason and this error as
    /// its source.
    pub(crate) fn feed_error(&self, kind: FeedErrorKind) -> FeedError {
        FeedError::new(kind, self.message.clone()).with_source(self.clone())
    }
}

impl CallError {
    #[cfg(test)]
    pub(crate) fn retryable(message: &str) -> CallError {
        CallError {
            class: ErrorClass::Retryable,
            batch_shape: false,
            message: message.to_owned(),
            source: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn fatal(message: &str) -> CallError {
        CallError {
            class: ErrorClass::Fatal,
            batch_shape: false,
            message: message.to_owned(),
            source: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn batch_shape(message: &str) -> CallError {
        CallError {
            class: ErrorClass::Fatal,
            batch_shape: true,
            message: message.to_owned(),
            source: None,
        }
    }
}

/// A denied call whose response carries `secret` in a header and in its
/// body, as a received message would.
#[cfg(test)]
pub(crate) fn denied_with(secret: &str) -> SdkError<ReceiveMessageError, HttpResponse> {
    let meta = aws_sdk_sqs::error::ErrorMetadata::builder()
        .code("AccessDenied")
        .message("not authorized")
        .build();
    let mut raw = HttpResponse::new(403.try_into().unwrap(), secret.to_owned().into());
    raw.headers_mut()
        .insert("x-amz-meta-note", secret.to_owned());
    SdkError::service_error(ReceiveMessageError::generic(meta), raw)
}

/// The typed variants an operation's error has for the Fatal codes. The SDK
/// maps only some spellings of a code to a typed variant, so [`call_error`]
/// also matches the code itself.
pub(crate) trait TypedFatal {
    fn typed_fatal(&self) -> bool;
    fn typed_batch_shape(&self) -> bool {
        false
    }
}

impl TypedFatal for ReceiveMessageError {
    fn typed_fatal(&self) -> bool {
        self.is_queue_does_not_exist()
            || self.is_invalid_address()
            || self.is_invalid_security()
            || self.is_kms_access_denied()
            || self.is_kms_disabled()
            || self.is_kms_not_found()
            || self.is_kms_invalid_state()
            || self.is_kms_opt_in_required()
            || self.is_kms_invalid_key_usage()
    }
}

impl TypedFatal for GetQueueAttributesError {
    fn typed_fatal(&self) -> bool {
        self.is_queue_does_not_exist()
            || self.is_invalid_address()
            || self.is_invalid_security()
            || self.is_invalid_attribute_name()
            || self.is_unsupported_operation()
    }
}

impl TypedFatal for SendMessageBatchError {
    fn typed_fatal(&self) -> bool {
        self.is_queue_does_not_exist()
            || self.is_invalid_address()
            || self.is_invalid_security()
            || self.is_kms_access_denied()
            || self.is_kms_disabled()
            || self.is_kms_not_found()
            || self.is_kms_invalid_state()
            || self.is_kms_opt_in_required()
            || self.is_kms_invalid_key_usage()
            || self.typed_batch_shape()
    }

    fn typed_batch_shape(&self) -> bool {
        self.is_batch_request_too_long()
            || self.is_too_many_entries_in_batch_request()
            || self.is_batch_entry_ids_not_distinct()
            || self.is_empty_batch_request()
            || self.is_invalid_batch_entry_id()
    }
}

impl TypedFatal for ChangeMessageVisibilityBatchError {
    fn typed_fatal(&self) -> bool {
        self.is_queue_does_not_exist()
            || self.is_invalid_address()
            || self.is_invalid_security()
            || self.typed_batch_shape()
    }

    fn typed_batch_shape(&self) -> bool {
        self.is_too_many_entries_in_batch_request()
            || self.is_batch_entry_ids_not_distinct()
            || self.is_empty_batch_request()
            || self.is_invalid_batch_entry_id()
    }
}

impl TypedFatal for DeleteMessageBatchError {
    fn typed_fatal(&self) -> bool {
        self.is_queue_does_not_exist()
            || self.is_invalid_address()
            || self.is_invalid_security()
            || self.typed_batch_shape()
    }

    fn typed_batch_shape(&self) -> bool {
        self.is_too_many_entries_in_batch_request()
            || self.is_batch_entry_ids_not_distinct()
            || self.is_empty_batch_request()
            || self.is_invalid_batch_entry_id()
    }
}

/// Retryable for a code in [`RETRYABLE`] at any status; otherwise Fatal for a
/// TLS rejection, a batch-shape code, a 401 or 403 the service answered or
/// STS answered to the role a credentials load assumes, a 403 SSO answered
/// to the role a profile names, a 403 instance metadata answered to a
/// credentials load, a Fatal code in either spelling, or a 400 that carries
/// a code; Retryable for everything else. The message names the call, and for a
/// certificate from an unknown issuer how to trust it, naming `root_ca` when
/// given.
pub(crate) fn call_error<E>(
    op: &str,
    e: SdkError<E, HttpResponse>,
    root_ca: Option<&str>,
) -> CallError
where
    E: ProvideErrorMetadata + TypedFatal + Error + Send + Sync + 'static,
{
    let (class, batch_shape, hint) = classify_call_error(&e, root_ca);
    let message = spate_core::error::with_hint(format!("SQS {op}"), hint);
    CallError {
        class,
        batch_shape,
        message,
        source: Some(Arc::new(ClientError::new(e))),
    }
}

/// Whether an answer with `code` and `status` refuses the caller: a 401 or
/// 403 that carries no throttling code.
fn refused(code: &str, status: Option<u16>) -> bool {
    matches!(status, Some(401 | 403)) && !code_in(code, RETRYABLE)
}

/// Whether STS refused, in `e`'s source chain, the role a credentials load
/// assumed, SSO refused with a 403 the role a profile names, or instance
/// metadata refused a credentials load. Any other answer stays Retryable: an
/// STS 400 such as `IDPCommunicationError` or `ExpiredToken` clears on a
/// later load.
fn credentials_refused(e: &(dyn Error + 'static)) -> bool {
    fn by<E: ProvideErrorMetadata + Error + 'static>(
        e: &(dyn Error + 'static),
        statuses: &[u16],
    ) -> bool {
        spate_core::error::find_source::<SdkError<E, HttpResponse>>(e).is_some_and(|answer| {
            let status = answer.raw_response().map(|r| r.status().as_u16());
            status.is_some_and(|s| statuses.contains(&s))
                && refused(answer.code().unwrap_or_default(), status)
        })
    }
    // SSO's 401 is left out: it answers a revoked login, and a load after a
    // new sign-in can succeed.
    by::<AssumeRoleError>(e, &[401, 403])
        || by::<AssumeRoleWithWebIdentityError>(e, &[401, 403])
        || by::<GetRoleCredentialsError>(e, &[403])
        || imds_refused(e)
}

/// Whether instance metadata answered 403, in `e`'s source chain, to the
/// session token request or to a credentials read. It gives 403 when it is
/// turned off or the request is not allowed. Its 401 stays Retryable: it
/// answers a session token that is no longer valid, and the SDK replaces its
/// token before the token expires.
fn imds_refused(e: &(dyn Error + 'static)) -> bool {
    let token = spate_core::error::find_source::<SdkError<TokenError, HttpResponse>>(e)
        .and_then(SdkError::raw_response)
        .map(|r| r.status().as_u16());
    let read = spate_core::error::find_source::<ImdsError>(e).and_then(|e| match e {
        ImdsError::ErrorResponse(answer) => Some(answer.response().status().as_u16()),
        _ => None,
    });
    token.or(read) == Some(403)
}

/// `e`'s class, whether it is a batch-shape failure, and the trust hint for
/// a TLS rejection that has one.
fn classify_call_error<E>(
    e: &SdkError<E, HttpResponse>,
    root_ca: Option<&str>,
) -> (ErrorClass, bool, Option<String>)
where
    E: ProvideErrorMetadata + TypedFatal + Error + Send + Sync + 'static,
{
    let fatal = |batch_shape| (ErrorClass::Fatal, batch_shape, None);
    let retryable = || (ErrorClass::Retryable, false, None);
    // A failed load's error is not in `e`'s source chain.
    let cause = failed_load(e).unwrap_or(e);
    if let Some(tls) = spate_core::tls_rejection!(rustls, cause) {
        return (
            ErrorClass::Fatal,
            false,
            spate_core::tls_hint!(rustls, tls, root_ca),
        );
    }
    let code = e.code().unwrap_or_default();
    let typed = e.as_service_error();
    let batch_shape =
        code_in(code, BATCH_SHAPE) || typed.is_some_and(TypedFatal::typed_batch_shape);
    // Checked before the status: SQS documents its throttling codes as 403
    // as well as 400.
    if !batch_shape && code_in(code, RETRYABLE) {
        return retryable();
    }
    let status = e.raw_response().map(|r| r.status().as_u16());
    let rejected = refused(code, status) || credentials_refused(cause);
    let sender = status == Some(400) && !code.is_empty();
    if batch_shape
        || rejected
        || sender
        || code_in(code, MISSING_QUEUE)
        || code_in(code, REJECTED)
        || code_in(code, KMS_KEY)
        || typed.is_some_and(TypedFatal::typed_fatal)
    {
        fatal(batch_shape)
    } else {
        retryable()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_stub::{in_process, reply};
    use aws_config::imds;
    use aws_config::provider_config::ProviderConfig;
    use aws_sdk_sqs::error::ErrorMetadata;
    use spate_core::error::chain;

    fn service<E>(err: E, status: u16) -> SdkError<E, HttpResponse> {
        let raw = HttpResponse::new(status.try_into().unwrap(), "".into());
        SdkError::service_error(err, raw)
    }

    fn receive_error(code: &str) -> SdkError<ReceiveMessageError, HttpResponse> {
        let meta = ErrorMetadata::builder().code(code).build();
        service(ReceiveMessageError::generic(meta), 400)
    }

    fn batch_error(code: &str) -> SdkError<SendMessageBatchError, HttpResponse> {
        let meta = ErrorMetadata::builder().code(code).build();
        service(SendMessageBatchError::generic(meta), 400)
    }

    /// Pins that the SDK's error is the source and its text prints once.
    #[test]
    fn a_client_error_is_the_source_and_prints_once() {
        let e = call_error("ReceiveMessage", denied_with("x"), None);
        assert_eq!(e.message, "SQS ReceiveMessage");
        let client = spate_core::error::find_source::<ClientError>(&e).expect("attached");
        assert_eq!(
            client.to_string(),
            "service error: unhandled error (AccessDenied): Error { code: \"AccessDenied\", \
             message: \"not authorized\" }"
        );
        assert_eq!(
            format!("{client:?}"),
            "ClientError(\"service error: unhandled error (AccessDenied): Error { code: \\\"AccessDenied\\\", \
             message: \\\"not authorized\\\" }\")"
        );
        assert_eq!(
            chain(&e),
            "SQS ReceiveMessage: service error: unhandled error (AccessDenied): Error { code: \
             \"AccessDenied\", message: \"not authorized\" }"
        );
    }

    /// A server message of any length reaches the chain and `Debug` cut to
    /// the bound, with `…` for its middle.
    #[test]
    fn a_long_server_message_is_cut() {
        let meta = ErrorMetadata::builder()
            .code("AccessDenied")
            .message("m".repeat(1 << 20))
            .build();
        let e = call_error(
            "ReceiveMessage",
            service(ReceiveMessageError::generic(meta), 403),
            None,
        );
        let client = spate_core::error::find_source::<ClientError>(&e).expect("attached");
        let shown = client.to_string();
        assert!(
            shown.starts_with("service error: unhandled error (AccessDenied)"),
            "{shown}"
        );
        assert!(shown.contains("m…m"), "{shown}");
        assert!(shown.ends_with("m\" }"), "{shown}");
        assert_eq!(
            shown.chars().count(),
            spate_core::error::REPLY_TEXT_MAX_CHARS + 1
        );
        assert_eq!(chain(&e), format!("SQS ReceiveMessage: {shown}"));
        let debug = format!("{e:?}");
        assert!(debug.len() < 4096, "Debug is {} bytes", debug.len());
    }

    /// A call whose credentials load failed names what ended the load, after
    /// the load's error is cut once for the load and once for the call.
    #[tokio::test]
    async fn a_call_error_keeps_the_end_of_a_failed_load() {
        use aws_credential_types::provider::error::CredentialsError;
        let provider = crate::test_stub::ScriptedCredentials::new(|_| {
            Box::pin(async {
                Err(CredentialsError::provider_error(format!(
                    "{} session expired",
                    "x".repeat(4096)
                )))
            })
        });
        let (http, _) = crate::test_stub::sqs_stub();
        let visibility = std::time::Duration::from_secs(30);
        let (queue, config) =
            crate::test_stub::queue_with(http, visibility, provider.provider()).await;
        let e = queue
            .client
            .receive_message()
            .queue_url(config.queue_url)
            .send()
            .await
            .unwrap_err();
        let shown = chain(&call_error("ReceiveMessage", e, None));
        assert!(
            shown.starts_with("SQS ReceiveMessage: dispatch failure: "),
            "{shown}"
        );
        assert!(shown.ends_with("x session expired"), "{shown}");
        assert_eq!(shown.matches('…').count(), 1, "{shown}");
    }

    /// Pins that neither the chain nor `Debug` of a call error shows the raw
    /// response, which the SDK's own `Debug` prints.
    #[test]
    fn a_call_error_leaves_out_the_raw_response() {
        assert!(format!("{:?}", denied_with("hunter2")).contains("hunter2"));
        let e = call_error("ReceiveMessage", denied_with("hunter2"), None);
        for shown in [chain(&e), format!("{e:?}")] {
            assert!(!shown.contains("hunter2"), "{shown}");
        }
    }

    /// A call error renders as its message.
    #[test]
    fn a_call_error_renders_its_message() {
        let e = CallError::fatal("SQS ReceiveMessage: access denied");
        assert_eq!(e.to_string(), "SQS ReceiveMessage: access denied");
    }

    /// Pins that a missing queue and a batch-shape code are Fatal as a
    /// generic error, bare and with the `AWS.SimpleQueueService.` prefix,
    /// since the SDK maps only one spelling of each to its typed variant.
    #[test]
    fn queue_and_batch_shape_codes_are_fatal_in_either_form() {
        for code in [
            "QueueDoesNotExist",
            "AWS.SimpleQueueService.NonExistentQueue",
        ] {
            let e = call_error("ReceiveMessage", receive_error(code), None);
            assert_eq!(e.class, ErrorClass::Fatal, "{code}");
            assert!(!e.batch_shape, "{code}");
        }
        for code in [
            "TooManyEntriesInBatchRequest",
            "AWS.SimpleQueueService.TooManyEntriesInBatchRequest",
        ] {
            let e = call_error("SendMessageBatch", batch_error(code), None);
            assert_eq!(e.class, ErrorClass::Fatal, "{code}");
            assert!(e.batch_shape, "{code}");
        }
    }

    /// Pins that each typed `GetQueueAttributes` error no retry can fix is
    /// Fatal with no code in its metadata, and that an untyped 500 stays
    /// Retryable.
    #[test]
    fn a_typed_attribute_read_error_is_fatal() {
        use aws_sdk_sqs::types::error::{
            InvalidAddress, InvalidAttributeName, InvalidSecurity, QueueDoesNotExist,
            UnsupportedOperation,
        };
        let meta = || ErrorMetadata::builder().message("scripted").build();
        let cases = [
            (
                "QueueDoesNotExist",
                GetQueueAttributesError::QueueDoesNotExist(
                    QueueDoesNotExist::builder().meta(meta()).build(),
                ),
            ),
            (
                "InvalidAddress",
                GetQueueAttributesError::InvalidAddress(
                    InvalidAddress::builder().meta(meta()).build(),
                ),
            ),
            (
                "InvalidSecurity",
                GetQueueAttributesError::InvalidSecurity(
                    InvalidSecurity::builder().meta(meta()).build(),
                ),
            ),
            (
                "InvalidAttributeName",
                GetQueueAttributesError::InvalidAttributeName(
                    InvalidAttributeName::builder().meta(meta()).build(),
                ),
            ),
            (
                "UnsupportedOperation",
                GetQueueAttributesError::UnsupportedOperation(
                    UnsupportedOperation::builder().meta(meta()).build(),
                ),
            ),
        ];
        for (name, e) in cases {
            assert_eq!(
                call_error("GetQueueAttributes", service(e, 400), None).class,
                ErrorClass::Fatal,
                "{name}"
            );
        }
        let untyped = GetQueueAttributesError::generic(meta());
        assert_eq!(
            call_error("GetQueueAttributes", service(untyped, 500), None).class,
            ErrorClass::Retryable
        );
    }

    /// Pins the other classes: a rejected credential or a 403 is Fatal, and
    /// throttling or a 500 is Retryable.
    #[test]
    fn rejections_are_fatal_and_throttling_is_retryable() {
        assert_eq!(
            call_error(
                "ReceiveMessage",
                receive_error("InvalidClientTokenId"),
                None
            )
            .class,
            ErrorClass::Fatal
        );
        let meta = ErrorMetadata::builder().code("SomethingElse").build();
        let forbidden = service(ReceiveMessageError::generic(meta), 403);
        assert_eq!(
            call_error("ReceiveMessage", forbidden, None).class,
            ErrorClass::Fatal
        );
        assert_eq!(
            call_error(
                "ReceiveMessage",
                receive_error("AWS.SimpleQueueService.RequestThrottled"),
                None
            )
            .class,
            ErrorClass::Retryable
        );
        let meta = ErrorMetadata::builder().code("InternalError").build();
        let failed = service(ReceiveMessageError::generic(meta), 500);
        assert_eq!(
            call_error("ReceiveMessage", failed, None).class,
            ErrorClass::Retryable
        );
    }

    /// Pins that each KMS error an operator must fix is Fatal, as the typed
    /// variant and as a generic code on `ReceiveMessage` and
    /// `SendMessageBatch`, and that KMS throttling is Retryable.
    #[test]
    fn a_kms_key_the_queue_cannot_use_is_fatal() {
        use aws_sdk_sqs::types::error::{
            KmsAccessDenied, KmsDisabled, KmsInvalidKeyUsage, KmsInvalidState, KmsNotFound,
            KmsOptInRequired, KmsThrottled,
        };
        // Without a code in the metadata, so only the typed check can match.
        macro_rules! typed {
            ($ty:ident) => {{
                let meta = || ErrorMetadata::builder().message("scripted").build();
                (
                    ReceiveMessageError::$ty($ty::builder().meta(meta()).build()),
                    SendMessageBatchError::$ty($ty::builder().meta(meta()).build()),
                )
            }};
        }
        let cases = [
            ("KMS.AccessDeniedException", typed!(KmsAccessDenied)),
            ("KMS.DisabledException", typed!(KmsDisabled)),
            ("KMS.NotFoundException", typed!(KmsNotFound)),
            ("KMS.InvalidStateException", typed!(KmsInvalidState)),
            ("KMS.OptInRequired", typed!(KmsOptInRequired)),
            ("KMS.InvalidKeyUsageException", typed!(KmsInvalidKeyUsage)),
        ];
        for (code, (receive, send)) in cases {
            assert_eq!(
                call_error("ReceiveMessage", service(receive, 400), None).class,
                ErrorClass::Fatal,
                "typed {code}"
            );
            assert_eq!(
                call_error("SendMessageBatch", service(send, 400), None).class,
                ErrorClass::Fatal,
                "typed {code}"
            );
            assert_eq!(
                call_error("ReceiveMessage", receive_error(code), None).class,
                ErrorClass::Fatal,
                "{code}"
            );
            assert_eq!(
                call_error("SendMessageBatch", batch_error(code), None).class,
                ErrorClass::Fatal,
                "{code}"
            );
        }
        let (receive, send) = typed!(KmsThrottled);
        assert_eq!(
            call_error("ReceiveMessage", service(receive, 400), None).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            call_error("SendMessageBatch", service(send, 400), None).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            call_error(
                "SendMessageBatch",
                batch_error("KMS.ThrottlingException"),
                None
            )
            .class,
            ErrorClass::Retryable
        );
    }

    /// Pins that a 400 carrying a code no list names is Fatal, whatever its
    /// fault type, and that the message names the code. Regression for #1188.
    #[test]
    fn an_unlisted_sender_error_is_fatal() {
        for code in [
            "InvalidAction",
            "AWS.SimpleQueueService.InvalidAction",
            "AccessDeniedException",
            "NotAuthorized",
            "IncompleteSignature",
            "InvalidParameterCombination",
            "InvalidParameterValue",
            "InvalidQueryParameter",
            "MissingAction",
            "MissingParameter",
            "ValidationError",
            "RequestExpired",
            "SomeNewSenderError",
        ] {
            let e = call_error("ReceiveMessage", receive_error(code), None);
            assert_eq!(e.class, ErrorClass::Fatal, "{code}");
            let shown = spate_core::error::chain(&e);
            assert!(shown.contains(code), "{code}: {shown}");
        }
        for fault in ["Sender", "Receiver"] {
            let meta = ErrorMetadata::builder()
                .code("InvalidAction")
                .custom("type", fault)
                .build();
            let e = service(ReceiveMessageError::generic(meta), 400);
            assert_eq!(
                call_error("ReceiveMessage", e, None).class,
                ErrorClass::Fatal,
                "{fault}"
            );
        }
    }

    /// Pins that a coded 400 is Fatal on every call the feed makes, and is
    /// never read as a batch-shape fault.
    #[test]
    fn a_sender_error_on_any_call_is_fatal_and_not_batch_shape() {
        let meta = || ErrorMetadata::builder().code("InvalidAction").build();
        let cases = [
            call_error(
                "ReceiveMessage",
                service(ReceiveMessageError::generic(meta()), 400),
                None,
            ),
            call_error(
                "GetQueueAttributes",
                service(GetQueueAttributesError::generic(meta()), 400),
                None,
            ),
            call_error(
                "SendMessageBatch",
                service(SendMessageBatchError::generic(meta()), 400),
                None,
            ),
            call_error(
                "ChangeMessageVisibilityBatch",
                service(ChangeMessageVisibilityBatchError::generic(meta()), 400),
                None,
            ),
            call_error(
                "DeleteMessageBatch",
                service(DeleteMessageBatchError::generic(meta()), 400),
                None,
            ),
        ];
        for e in cases {
            assert_eq!(e.class, ErrorClass::Fatal, "{}", e.message);
            assert!(!e.batch_shape, "{}", e.message);
        }
    }

    /// Pins that throttling, the in-flight limit and a request timeout are
    /// Retryable at 400 and at 403, bare, prefixed or typed.
    #[test]
    fn throttling_and_the_in_flight_limit_are_retryable_at_400_and_403() {
        use aws_sdk_sqs::types::error::{OverLimit, RequestThrottled};
        for status in [400, 403] {
            for code in [
                "RequestThrottled",
                "AWS.SimpleQueueService.RequestThrottled",
                "ThrottlingException",
                "KMS.ThrottlingException",
                "OverLimit",
                "AWS.SimpleQueueService.OverLimit",
                "RequestTimeout",
                "TooManyRequestsException",
            ] {
                let meta = || {
                    ErrorMetadata::builder()
                        .code(code)
                        .custom("type", "Sender")
                        .build()
                };
                let receive = service(ReceiveMessageError::generic(meta()), status);
                assert_eq!(
                    call_error("ReceiveMessage", receive, None).class,
                    ErrorClass::Retryable,
                    "{code} at {status}"
                );
                let send = service(SendMessageBatchError::generic(meta()), status);
                assert_eq!(
                    call_error("SendMessageBatch", send, None).class,
                    ErrorClass::Retryable,
                    "{code} at {status}"
                );
            }
        }
        let meta = || ErrorMetadata::builder().message("scripted").build();
        let receive =
            ReceiveMessageError::RequestThrottled(RequestThrottled::builder().meta(meta()).build());
        let attributes = GetQueueAttributesError::RequestThrottled(
            RequestThrottled::builder().meta(meta()).build(),
        );
        let over = ReceiveMessageError::OverLimit(OverLimit::builder().meta(meta()).build());
        assert_eq!(
            call_error("ReceiveMessage", service(receive, 400), None).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            call_error("GetQueueAttributes", service(attributes, 400), None).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            call_error("ReceiveMessage", service(over, 400), None).class,
            ErrorClass::Retryable
        );
    }

    /// Pins the class of each listed code and whether it is a batch-shape
    /// code, at a status that gives an unlisted code the other class. That is
    /// 404 for a Fatal code, since any coded 400 and any 401 or 403 that is
    /// not throttling is Fatal without a list. For a Retryable code it is 400
    /// and 403. Every listed code needs a row.
    #[test]
    fn each_listed_code_has_its_class() {
        use ErrorClass::{Fatal, Retryable};
        let rows = [
            ("QueueDoesNotExist", Fatal, false),
            ("NonExistentQueue", Fatal, false),
            ("BatchRequestTooLong", Fatal, true),
            ("TooManyEntriesInBatchRequest", Fatal, true),
            ("BatchEntryIdsNotDistinct", Fatal, true),
            ("EmptyBatchRequest", Fatal, true),
            ("InvalidBatchEntryId", Fatal, true),
            ("AccessDenied", Fatal, false),
            ("InvalidAttributeName", Fatal, false),
            ("UnsupportedOperation", Fatal, false),
            ("InvalidClientTokenId", Fatal, false),
            ("SignatureDoesNotMatch", Fatal, false),
            ("ExpiredToken", Fatal, false),
            ("InvalidAddress", Fatal, false),
            ("InvalidSecurity", Fatal, false),
            ("KMS.AccessDeniedException", Fatal, false),
            ("KMS.DisabledException", Fatal, false),
            ("KMS.NotFoundException", Fatal, false),
            ("KMS.InvalidStateException", Fatal, false),
            ("KMS.OptInRequired", Fatal, false),
            ("KMS.InvalidKeyUsageException", Fatal, false),
            ("Throttling", Retryable, false),
            ("ThrottlingException", Retryable, false),
            ("ThrottledException", Retryable, false),
            ("RequestThrottledException", Retryable, false),
            ("TooManyRequestsException", Retryable, false),
            ("ProvisionedThroughputExceededException", Retryable, false),
            ("TransactionInProgressException", Retryable, false),
            ("RequestLimitExceeded", Retryable, false),
            ("BandwidthLimitExceeded", Retryable, false),
            ("LimitExceededException", Retryable, false),
            ("RequestThrottled", Retryable, false),
            ("SlowDown", Retryable, false),
            ("PriorRequestNotComplete", Retryable, false),
            ("EC2ThrottledException", Retryable, false),
            ("RequestTimeout", Retryable, false),
            ("RequestTimeoutException", Retryable, false),
            ("KMS.ThrottlingException", Retryable, false),
            ("OverLimit", Retryable, false),
        ];
        for (code, class, batch_shape) in rows {
            let statuses: &[u16] = if class == Fatal { &[404] } else { &[400, 403] };
            for &status in statuses {
                let meta = ErrorMetadata::builder().code(code).build();
                let e = service(ReceiveMessageError::generic(meta), status);
                let e = call_error("ReceiveMessage", e, None);
                assert_eq!(
                    (e.class, e.batch_shape),
                    (class, batch_shape),
                    "{code} at {status}"
                );
            }
        }
        for code in [MISSING_QUEUE, BATCH_SHAPE, REJECTED, KMS_KEY, RETRYABLE].concat() {
            assert!(rows.iter().any(|row| row.0 == code), "{code} has no row");
        }
    }

    /// Pins every status that is Fatal under a code no list names, and under
    /// no code.
    #[test]
    fn exactly_these_statuses_are_fatal() {
        let fatal = |meta: ErrorMetadata| -> Vec<u16> {
            (300..=599)
                .filter(|&status| {
                    let e = service(ReceiveMessageError::generic(meta.clone()), status);
                    call_error("ReceiveMessage", e, None).class == ErrorClass::Fatal
                })
                .collect()
        };
        let unlisted = ErrorMetadata::builder().code("InvalidAction").build();
        assert_eq!(fatal(unlisted), [400, 401, 403]);
        assert_eq!(fatal(ErrorMetadata::builder().build()), [401, 403]);
    }

    /// Pins 403 as the one status instance metadata refuses a credentials load
    /// with, in answer to the session token request and to a read.
    #[tokio::test]
    async fn only_a_403_from_instance_metadata_is_a_refusal() {
        for to_token in [true, false] {
            let mut refusals = vec![];
            for status in 300..=599 {
                let http = in_process(move |request| {
                    if request.method() == "PUT" && !to_token {
                        let ttl = [("x-aws-ec2-metadata-token-ttl-seconds", "21600")];
                        reply(200, &ttl, "TOKEN".to_owned())
                    } else {
                        reply(status, &[], String::new())
                    }
                });
                let e = imds::Client::builder()
                    .configure(&ProviderConfig::without_region().with_http_client(http))
                    .max_attempts(1)
                    .build()
                    .get("/latest/meta-data/")
                    .await
                    .unwrap_err();
                assert_eq!(
                    matches!(e, ImdsError::FailedToLoadToken(_)),
                    to_token,
                    "{status}: {e:?}"
                );
                if imds_refused(&e) {
                    refusals.push(status);
                }
            }
            assert_eq!(refusals, [403], "to the token request: {to_token}");
        }
    }

    /// Pins that the sender rule needs a 400 the service answered with a
    /// code: a 400 the SDK could not parse, a 500 marked as the service's own
    /// fault and a timeout stay Retryable.
    #[test]
    fn the_sender_rule_needs_a_400_with_a_code() {
        let raw = HttpResponse::new(400.try_into().unwrap(), "".into());
        let unparsed: SdkError<ReceiveMessageError, HttpResponse> =
            SdkError::response_error("unparsed", raw);
        assert_eq!(
            call_error("ReceiveMessage", unparsed, None).class,
            ErrorClass::Retryable
        );
        let meta = ErrorMetadata::builder()
            .code("InternalError")
            .custom("type", "Receiver")
            .build();
        let failed = service(ReceiveMessageError::generic(meta), 500);
        assert_eq!(
            call_error("ReceiveMessage", failed, None).class,
            ErrorClass::Retryable
        );
        let timed_out: SdkError<ReceiveMessageError, HttpResponse> =
            SdkError::timeout_error("timed out");
        assert_eq!(
            call_error("ReceiveMessage", timed_out, None).class,
            ErrorClass::Retryable
        );
    }

    /// Pins the matcher: a code matches bare or prefixed, never by suffix.
    #[test]
    fn a_code_matches_bare_or_prefixed() {
        assert!(code_is("MessageNotInflight", "MessageNotInflight"));
        assert!(code_is(
            "AWS.SimpleQueueService.MessageNotInflight",
            "MessageNotInflight"
        ));
        assert!(!code_is("XMessageNotInflight", "MessageNotInflight"));
        assert!(!code_is("Other.MessageNotInflight", "MessageNotInflight"));
    }
}
