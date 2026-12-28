//! Mapping `object_store` failures into the framework's error taxonomy.

use crate::source::unit::Origin;
use crate::{Hinted, TrustHint};
use spate_core::error::{
    ErrorClass, REPLY_TEXT_MAX_CHARS, SourceError, cut_middle, cut_text, find_source,
};
use std::fmt;

/// Classify an `object_store` error for a **data** operation (list / GET).
///
/// [`ErrorClass::Fatal`] here means *not worth retrying in place*, which is
/// a narrower claim than "kill the pipeline". How far a non-retryable
/// failure reaches is [`is_pipeline_fatal`]'s decision, by scope:
///
/// - `NotFound` / `Precondition` and friends mean the planned key set moved
///   under the backfill (a deleted key, an overwritten object failing its
///   `if_match`). Retrying the same read cannot help, but the fact is about
///   **one object**, so it becomes unit poison rather than a fleet-wide
///   failure. A failed precondition on a notification unit that names no
///   version is an overwrite instead, which [`is_overwrite`] decides.
/// - Authentication, permission, and configuration errors hold for every
///   object on every instance: non-retryable *and* pipeline-fatal. That
///   covers a 401 or 403 from the store on any request, and from a service
///   the client gets credentials from ([`refused`]), and a credential the
///   client cannot send ([`unsendable_header`]). A listing the store
///   answers 404 is non-retryable, and the lister run fails on it: a store
///   answers a listing 404 for a bucket that does not exist. A listing page
///   that names its own request's continuation token is non-retryable too:
///   asking again fetches the same page.
/// - A TLS rejection ([`tls_rejection!`](spate_core::tls_rejection)) by the
///   store or the credential endpoint is non-retryable and pipeline-fatal.
/// - Everything else (other `Generic` failures, timeouts, 5xx) is retryable.
pub(crate) fn classify_store_error(e: &object_store::Error) -> ErrorClass {
    use object_store::Error as E;
    match e {
        _ if refused(e)
            || unsendable_header(e)
            || delete_rejected(e)
            || find_source::<crate::ListingStalled>(e).is_some()
            || spate_core::tls_rejection!(rustls, e).is_some() =>
        {
            ErrorClass::Fatal
        }
        E::NotFound { .. }
        | E::Precondition { .. }
        | E::NotModified { .. }
        | E::AlreadyExists { .. }
        | E::InvalidPath { .. }
        | E::NotSupported { .. }
        | E::NotImplemented { .. }
        | E::PermissionDenied { .. }
        | E::Unauthenticated { .. }
        | E::UnknownConfigurationKey { .. } => ErrorClass::Fatal,
        _ => ErrorClass::Retryable,
    }
}

/// Whether a non-retryable **data-read** failure condemns the whole
/// pipeline rather than just the object being read.
///
/// Credentials, permissions, TLS rejections and client misconfiguration hold
/// for every object on every instance, and no peer will fare better, so they
/// stay pipeline-fatal. A credential service refusing the client
/// ([`refused`]) and a credential the client cannot send
/// ([`unsendable_header`]) are among them. The rest of the non-retryable
/// classes (`NotFound`, `Precondition`, `NotModified`, `AlreadyExists`) are
/// facts about **one object** (deleted after listing, overwritten under its
/// ETag pin) and are handled as unit poison: the unit is failed back to the
/// feed, delivered again, and dead-lettered at the feed's cap instead of
/// killing a fleet-wide backfill.
pub(crate) fn is_pipeline_fatal(e: &object_store::Error) -> bool {
    use object_store::Error as E;
    spate_core::tls_rejection!(rustls, e).is_some()
        || refused(e)
        || unsendable_header(e)
        || matches!(
            e,
            E::InvalidPath { .. }
                | E::NotSupported { .. }
                | E::NotImplemented { .. }
                | E::PermissionDenied { .. }
                | E::Unauthenticated { .. }
                | E::UnknownConfigurationKey { .. }
        )
}

/// Whether `e` carries a 401 or 403 from the store or from a service the
/// client gets credentials from: instance metadata, STS, or the container
/// credentials endpoint.
///
/// object_store reports a credential service's answer and an S3 Express
/// session's as `Generic`, so this reads [`status`]. Instance metadata's 401
/// is included: it answers a stale session token, and object_store asks for a
/// new one on every fetch, so a 401 that comes back does not clear.
fn refused(e: &object_store::Error) -> bool {
    matches!(status(e), Some(401 | 403))
}

/// Whether the client could not write a request header, which happens when a
/// credential holds a byte no header value can carry.
///
/// The one header value a unit supplies is its ETag, which the unit reader
/// checks before a request is built.
fn unsendable_header(e: &object_store::Error) -> bool {
    find_source::<http::header::InvalidHeaderValue>(e).is_some()
}

/// The status of the answer that failed the request behind `e`, at any depth
/// of its chain.
fn status(e: &object_store::Error) -> Option<u16> {
    find_source::<object_store::RetryError>(e)?
        .status()
        .map(|status| status.as_u16())
}

/// Whether `e` is a `DeleteObjects` entry the store refused with
/// `AccessDenied`. The request itself answers 200, and `object_store` reports
/// the entry as `Generic` with a private error type, so this matches its
/// message.
fn delete_rejected(e: &object_store::Error) -> bool {
    let object_store::Error::Generic { source, .. } = e else {
        return false;
    };
    let text = source.to_string();
    text.starts_with("DeleteObjects request failed for key ")
        && text.ends_with("(code: AccessDenied)")
}

/// An error for a failed store request made while `doing`, classed by
/// [`classify_store_error`], as [`store_failure`] builds it.
pub(crate) fn store_error(doing: impl fmt::Display, e: &object_store::Error) -> SourceError {
    store_failure(classify_store_error(e), doing, e)
}

/// A `class` error for a failed store request made while `doing`. The reason
/// says what the source was doing, with a hint to trust an unknown issuer, and
/// the store's error is the source, as a [`StoreError`].
pub(crate) fn store_failure(
    class: ErrorClass,
    doing: impl fmt::Display,
    e: &object_store::Error,
) -> SourceError {
    let reason = spate_core::error::with_hint(doing.to_string(), store_hint(e));
    SourceError::from_class(class, reason).with_source(StoreError::new(e))
}

/// An `object_store` error's text, with the store's response body cut to
/// [`REPLY_TEXT_MAX_CHARS`] characters and the TLS rejection behind it
/// appended. It has no source and its `Debug` shows the same text, so neither
/// prints more of the store's answer.
///
/// A store can answer an error with a body of any size, and `object_store`
/// quotes what it is handed: up to 64 KiB of a failure answer behind the
/// source's connector, and the whole of a `200` answer that names an error.
#[derive(Debug)]
pub(crate) struct StoreError(String);

impl StoreError {
    /// The bounded text of `e`.
    ///
    /// The request and the status ahead of the body are kept whole: the
    /// request URI holds the key, which can encode past the bound and would
    /// otherwise leave no status to read. An error that does not end with a
    /// response body keeps its start and its end within the same bound, since
    /// the cause comes last: after the request when no answer came, and as the
    /// store's code when it refused a `DeleteObjects` entry.
    pub(crate) fn new(e: &object_store::Error) -> Self {
        let mut text = e.to_string();
        let answered =
            find_source::<object_store::RetryError>(e).filter(|answer| answer.status().is_some());
        if let Some(answer) = answered {
            // The body ends the text, after the request and the status.
            let body = answer.body().unwrap_or_default();
            let from = text.strip_suffix(body).map_or(0, str::len);
            cut_text(&mut text, from, REPLY_TEXT_MAX_CHARS);
        } else {
            text = cut_middle(&text, REPLY_TEXT_MAX_CHARS);
        }
        if let Some(tls) = spate_core::tls_rejection!(rustls, e) {
            text = format!("{text}: {tls}");
        }
        StoreError(text)
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StoreError {}

/// `e`'s [`StoreError`] text, with a hint to trust an unknown issuer after
/// it, for a reason or log line that carries the store's text itself.
pub(crate) fn bounded_reason(e: &object_store::Error) -> String {
    let StoreError(text) = StoreError::new(e);
    spate_core::error::with_hint(text, store_hint(e))
}

/// How to trust the issuer of the certificate behind `e`'s TLS rejection,
/// where the client making the request trusts it, as [`tls_hint`] gives it.
fn store_hint(e: &object_store::Error) -> Option<String> {
    let tls = spate_core::tls_rejection!(rustls, e)?;
    tls_hint(tls, find_source::<Hinted>(e).map(|hinted| hinted.hint))
}

/// A hint to add the unknown issuer behind `tls` where the client making the
/// request trusts it: the system trust store unless `hint` says the client
/// reads none, and its `root_ca` key. `None` for any other TLS error.
fn tls_hint(tls: &rustls::Error, hint: Option<TrustHint>) -> Option<String> {
    match hint {
        Some(TrustHint {
            root_ca_key,
            system_roots: false,
        }) => match root_ca_key {
            Some(key)
                if matches!(
                    tls,
                    rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer)
                ) =>
            {
                Some(format!("add the issuing CA to `{key}`"))
            }
            _ => None,
        },
        hint => spate_core::tls_hint!(rustls, tls, hint.and_then(|hint| hint.root_ca_key)),
    }
}

/// Whether `e`, failing a read of a part from `origin`, means the key was
/// overwritten under its ETag pin: a failed precondition, or a range the
/// store cannot satisfy, on a notification unit that names no version.
///
/// RustFS answers a ranged GET that starts past the end of a smaller new
/// object with 416 before it checks `If-Match`. The read then re-enqueues
/// the key at its current ETag. A version-named read and a lister's unit keep
/// [`classify_store_error`]'s and [`classify_poison`]'s classification.
pub(crate) fn is_overwrite(e: &object_store::Error, origin: &Origin) -> bool {
    (matches!(e, object_store::Error::Precondition { .. }) || range_not_satisfiable(e))
        && matches!(origin, Origin::Notification { version: None, .. })
}

/// Whether `e` is a request the store answered with 416. object_store
/// reports it as `Generic`, so this reads [`status`].
fn range_not_satisfiable(e: &object_store::Error) -> bool {
    status(e) == Some(416)
}

/// Classify an object-level (non-pipeline-fatal, non-retryable) failure
/// into the bounded poison taxonomy.
pub(crate) fn classify_poison(e: &object_store::Error) -> super::lane_ctx::PoisonKind {
    use crate::source::lane_ctx::PoisonKind;
    use object_store::Error as E;
    match e {
        E::NotFound { .. } => PoisonKind::NotFound,
        // Conditional-request failures: the content moved under its pin.
        E::Precondition { .. } | E::NotModified { .. } | E::AlreadyExists { .. } => {
            PoisonKind::EtagDrift
        }
        _ => PoisonKind::Undecodable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{lane_ctx, test_servers};
    use object_store::client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
    };

    /// The text `object_store` writes between the request it sent and the
    /// failure status and response body the store answered.
    const STATUS_MARKER: &str = "Server returned non-2xx status code: ";

    /// The hint for an unknown issuer names where the client takes a CA
    /// from: the system trust store unless it reads none, and the key.
    #[test]
    fn the_hint_names_where_the_client_trusts_a_ca() {
        let unknown = rustls::Error::InvalidCertificate(rustls::CertificateError::UnknownIssuer);
        let expired = rustls::Error::InvalidCertificate(rustls::CertificateError::Expired);
        let hint = |root_ca_key, system_roots| {
            Some(TrustHint {
                root_ca_key,
                system_roots,
            })
        };
        let key = Some("tls.root_ca");
        let cases = [
            (
                &unknown,
                None,
                "; add the issuing CA to the system trust store",
            ),
            (
                &unknown,
                hint(key, true),
                "; add the issuing CA to the system trust store or `tls.root_ca`",
            ),
            (
                &unknown,
                hint(None, true),
                "; add the issuing CA to the system trust store",
            ),
            (
                &unknown,
                hint(key, false),
                "; add the issuing CA to `tls.root_ca`",
            ),
            (&unknown, hint(None, false), ""),
            (&expired, hint(key, false), ""),
            (&expired, hint(key, true), ""),
        ];
        for (tls, hint, suffix) in cases {
            let shown = tls_hint(tls, hint).map_or_else(String::new, |h| format!("; {h}"));
            assert_eq!(shown, suffix, "{hint:?}");
        }
    }

    /// Pins that only a `DeleteObjects` entry refused with `AccessDenied` is
    /// fatal: another code on a delete, or `AccessDenied` on another request,
    /// stays retryable.
    #[test]
    fn only_a_delete_entry_refused_with_access_denied_is_fatal() {
        let generic = |text: &str| object_store::Error::Generic {
            store: "S3",
            source: text.to_owned().into(),
        };
        let cases = [
            (
                "DeleteObjects request failed for key k: Access Denied (code: AccessDenied)",
                ErrorClass::Fatal,
            ),
            (
                "DeleteObjects request failed for key k: We encountered an internal error \
                 (code: InternalError)",
                ErrorClass::Retryable,
            ),
            (
                "Error performing put request k: Access Denied (code: AccessDenied)",
                ErrorClass::Retryable,
            ),
        ];
        for (text, want) in cases {
            assert_eq!(classify_store_error(&generic(text)), want, "{text}");
        }
    }

    /// Pins what each `object_store` error does to a read: it is retried, it
    /// poisons its one object, or it fails the pipeline. On a notification
    /// unit naming no version, a failed precondition alone is an overwrite.
    ///
    /// The enum is non-exhaustive, so a variant upstream adds needs a row by
    /// hand.
    #[tokio::test]
    async fn each_store_error_is_retried_poison_or_pipeline_fatal() {
        use lane_ctx::PoisonKind::{EtagDrift, NotFound};
        use object_store::Error as E;
        let source = || "boom".into();
        let path = || "k".to_owned();
        let task = spate_core::task::spawn("aborted", std::future::pending::<()>());
        task.abort();
        let aborted = task.await.unwrap_err();
        // The class, whether it is pipeline-fatal, and the poison it leaves.
        let retried = (ErrorClass::Retryable, false, None);
        let poison = |kind| (ErrorClass::Fatal, false, Some(kind));
        let pipeline_fatal = (ErrorClass::Fatal, true, None);
        let rows = [
            (
                E::Generic {
                    store: "S3",
                    source: source(),
                },
                retried,
            ),
            (E::JoinError { source: aborted }, retried),
            (
                E::NotFound {
                    path: path(),
                    source: source(),
                },
                poison(NotFound),
            ),
            (
                E::AlreadyExists {
                    path: path(),
                    source: source(),
                },
                poison(EtagDrift),
            ),
            (
                E::Precondition {
                    path: path(),
                    source: source(),
                },
                poison(EtagDrift),
            ),
            (
                E::NotModified {
                    path: path(),
                    source: source(),
                },
                poison(EtagDrift),
            ),
            (
                E::InvalidPath {
                    source: object_store::path::Path::parse("a//b").unwrap_err(),
                },
                pipeline_fatal,
            ),
            (E::NotSupported { source: source() }, pipeline_fatal),
            (
                E::NotImplemented {
                    operation: "get".to_owned(),
                    implementer: "S3".to_owned(),
                },
                pipeline_fatal,
            ),
            (
                E::PermissionDenied {
                    path: path(),
                    source: source(),
                },
                pipeline_fatal,
            ),
            (
                E::Unauthenticated {
                    path: path(),
                    source: source(),
                },
                pipeline_fatal,
            ),
            (
                E::UnknownConfigurationKey {
                    store: "S3",
                    key: "nope".to_owned(),
                },
                pipeline_fatal,
            ),
        ];
        for (e, verdict) in rows {
            let class = classify_store_error(&e);
            let fatal = is_pipeline_fatal(&e);
            let poisons = class == ErrorClass::Fatal && !fatal;
            let kind = poisons.then(|| classify_poison(&e));
            assert_eq!((class, fatal, kind), verdict, "{e:?}");
            assert_eq!(
                is_overwrite(&e, &notification(None)),
                matches!(e, E::Precondition { .. }),
                "{e:?}"
            );
        }
    }

    /// A listing the store answers 304, 401, 403, 404, 409 or 412 arrives
    /// typed and is `Fatal`, and only 401 and 403 are pipeline-fatal. A
    /// listing answered 500 stays `Retryable`.
    #[tokio::test]
    async fn a_rejected_listing_is_fatal() {
        use object_store::Error as E;
        type Typed = fn(&E) -> bool;
        let cases: [(&str, Typed, ErrorClass, bool); 7] = [
            (
                "403 Forbidden",
                |e| matches!(e, E::PermissionDenied { .. }),
                ErrorClass::Fatal,
                true,
            ),
            (
                "401 Unauthorized",
                |e| matches!(e, E::Unauthenticated { .. }),
                ErrorClass::Fatal,
                true,
            ),
            (
                "404 Not Found",
                |e| matches!(e, E::NotFound { .. }),
                ErrorClass::Fatal,
                false,
            ),
            (
                "412 Precondition Failed",
                |e| matches!(e, E::Precondition { .. }),
                ErrorClass::Fatal,
                false,
            ),
            (
                "409 Conflict",
                |e| matches!(e, E::AlreadyExists { .. }),
                ErrorClass::Fatal,
                false,
            ),
            (
                "304 Not Modified",
                |e| matches!(e, E::NotModified { .. }),
                ErrorClass::Fatal,
                false,
            ),
            (
                "500 Internal Server Error",
                |e| matches!(e, E::Generic { .. }),
                ErrorClass::Retryable,
                false,
            ),
        ];
        for (status, typed, class, fatal) in cases {
            let store = test_servers::store_at(&test_servers::reply_server(
                status,
                test_servers::ACCESS_DENIED,
            ));
            let e = list_error(&store).await;
            assert!(e.to_string().contains(status), "{e}");
            assert!(typed(&e), "{e:?}");
            assert_eq!(classify_store_error(&e), class, "{e}");
            assert_eq!(is_pipeline_fatal(&e), fatal, "{e}");
        }
    }

    /// An object read the store answers 403 or 401 arrives typed, names the
    /// status, and is `Fatal` and pipeline-fatal.
    #[tokio::test]
    async fn a_rejected_read_is_fatal() {
        use object_store::ObjectStore as _;
        for status in ["403 Forbidden", "401 Unauthorized"] {
            let store = test_servers::store_at(&test_servers::reply_server(
                status,
                test_servers::ACCESS_DENIED,
            ));
            let e = store
                .get_opts(&"k".into(), object_store::GetOptions::default())
                .await
                .unwrap_err();
            assert!(
                matches!(
                    e,
                    object_store::Error::PermissionDenied { .. }
                        | object_store::Error::Unauthenticated { .. }
                ),
                "{e:?}"
            );
            assert!(e.to_string().contains(status), "{e}");
            assert_eq!(classify_store_error(&e), ErrorClass::Fatal, "{e}");
            assert!(is_pipeline_fatal(&e), "{e}");
        }
    }

    /// A `Generic` error whose one link quotes a 403 inside its text names no
    /// status, and stays `Retryable`.
    #[test]
    fn a_flat_403_text_is_retried() {
        for text in [
            "Error performing PUT http://127.0.0.1/latest/api/token in 1ms - \
             Server returned non-2xx status code: 403 Forbidden: denied",
            "Error performing list request: Server returned non-2xx status code: 403 Forbidden: ",
        ] {
            let e = object_store::Error::Generic {
                store: "S3",
                source: text.into(),
            };
            assert_eq!(classify_store_error(&e), ErrorClass::Retryable, "{e}");
            assert!(!is_pipeline_fatal(&e), "{e}");
        }
    }

    /// `inner` under a wrapper link of its own, as object_store reports an S3
    /// Express session's failure.
    fn wrapped(inner: object_store::Error) -> object_store::Error {
        object_store::Error::Generic {
            store: "S3",
            source: Box::new(object_store::Error::Generic {
                store: "S3",
                source: Box::new(inner),
            }),
        }
    }

    /// A client that gets this status in answer to every request, in process.
    #[derive(Clone, Copy, Debug)]
    struct Answers(u16);

    impl HttpConnector for Answers {
        fn connect(&self, _: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
            Ok(HttpClient::new(*self))
        }
    }

    #[async_trait::async_trait]
    impl HttpService for Answers {
        async fn call(&self, _: HttpRequest) -> Result<HttpResponse, HttpError> {
            // object_store reports a redirect with no location without its
            // status.
            Ok(http::Response::builder()
                .status(self.0)
                .header(http::header::LOCATION, UNREACHED)
                .body(bytes::Bytes::new().into())
                .unwrap())
        }
    }

    /// Pins every status that is `Fatal`, pipeline-fatal, or an overwrite on a
    /// notification unit naming no version. Each is under wrapper links, as a
    /// read refused mid-stream or an S3 Express session arrives, so the error's
    /// variant decides nothing.
    #[tokio::test]
    async fn exactly_these_statuses_refuse_or_overwrite() {
        let (mut fatal, mut pipeline_fatal, mut overwrite) = (vec![], vec![], vec![]);
        for code in 300..=599 {
            let store = test_servers::stub_store_builder(UNREACHED)
                .with_access_key_id("AKIDTEST")
                .with_secret_access_key("secret")
                .with_http_connector(Answers(code))
                .build()
                .unwrap();
            let e = wrapped(get_error(&store).await);
            assert_eq!(status(&e), Some(code), "{e}");
            if classify_store_error(&e) == ErrorClass::Fatal {
                fatal.push(code);
            }
            if is_pipeline_fatal(&e) {
                pipeline_fatal.push(code);
            }
            if is_overwrite(&e, &notification(None)) {
                overwrite.push(code);
            }
        }
        assert_eq!(fatal, [401, 403]);
        assert_eq!(pipeline_fatal, [401, 403]);
        assert_eq!(overwrite, [416]);
    }

    /// A session token, access key id or container authorization token no
    /// header can carry fails a read and a listing as `Fatal` and
    /// pipeline-fatal. The error reads as the S3 page quotes it and does not
    /// show the credential.
    #[tokio::test]
    async fn a_credential_the_client_cannot_send_is_fatal() {
        use object_store::aws::AmazonS3ConfigKey as K;
        let url = test_servers::reply_server("200 OK", "");
        let dir = tempfile::tempdir().unwrap();
        let token_file = dir.path().join("token");
        std::fs::write(&token_file, "hunter2\n").unwrap();
        let connected = || {
            crate::testutil::stub_store_through(
                &url,
                crate::connector::StoreConnector::new(crate::UnaddressableKeys::default()),
            )
        };
        for (credential, text, store) in [
            (
                "token",
                "failed to parse header value",
                connected().with_token("hunter2\nx").build().unwrap(),
            ),
            (
                "access key id",
                "failed to parse header value",
                connected()
                    .with_access_key_id("hunter2\nx")
                    .build()
                    .unwrap(),
            ),
            (
                "container authorization token",
                "Invalid Header Value",
                test_servers::stub_store_builder(&url)
                    .with_config(K::ContainerCredentialsFullUri, &url)
                    .with_config(
                        K::ContainerAuthorizationTokenFile,
                        token_file.to_str().unwrap(),
                    )
                    .build()
                    .unwrap(),
            ),
        ] {
            for e in [get_error(&store).await, list_error(&store).await] {
                assert_eq!(
                    classify_store_error(&e),
                    ErrorClass::Fatal,
                    "{credential}: {e}"
                );
                assert!(is_pipeline_fatal(&e), "{credential}: {e}");
                let shown = store_error("reading", &e);
                let shown = format!("{} {shown:?}", spate_core::error::chain(&shown));
                assert!(shown.contains(text), "{credential}: {shown}");
                assert!(!shown.contains("hunter2"), "{credential}: {shown}");
            }
        }
    }

    /// A request that fails for any other reason stays `Retryable`: an
    /// `http://` endpoint the client may not call, a refused connection, a
    /// timeout, and a connection closed before the answer.
    #[tokio::test]
    async fn a_failed_request_the_store_never_answered_is_retried() {
        use object_store::client::HttpErrorKind;
        let kind = |e: &object_store::Error| {
            find_source::<object_store::client::HttpError>(e)
                .map(object_store::client::HttpError::kind)
        };
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent_url = format!("http://{}", silent.local_addr().unwrap());
        let closing = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closing_url = format!("http://{}", closing.local_addr().unwrap());
        let close = async move {
            drop(closing.accept().await);
        };
        let store = |url: &str, options: object_store::ClientOptions| {
            test_servers::stub_store_builder(url)
                .with_client_options(options)
                .with_access_key_id("AKIDTEST")
                .with_secret_access_key("secret")
                .build()
                .unwrap()
        };
        let http = || object_store::ClientOptions::new().with_allow_http(true);
        let assert_retried = |what: &str, e: &object_store::Error| {
            assert_eq!(
                classify_store_error(e),
                ErrorClass::Retryable,
                "{what}: {e}"
            );
            assert!(!is_pipeline_fatal(e), "{what}: {e}");
        };
        for (what, store, want) in [
            (
                "plain HTTP not allowed",
                store(&silent_url, http().with_allow_http(false)),
                HttpErrorKind::InvalidRequest,
            ),
            ("refused", store(UNREACHED, http()), HttpErrorKind::Connect),
            (
                "timeout",
                store(
                    &silent_url,
                    http().with_timeout(std::time::Duration::from_millis(100)),
                ),
                HttpErrorKind::Timeout,
            ),
        ] {
            let e = get_error(&store).await;
            assert_eq!(kind(&e), Some(want), "{what}: {e}");
            assert_retried(what, &e);
        }
        let store = store(&closing_url, http());
        let (e, ()) = tokio::join!(get_error(&store), close);
        assert_retried("closed", &e);
    }

    /// An STS endpoint over TLS under `ca` that answers every request with
    /// `status_line` and `body`, and its `https://` URL.
    async fn sts_server(
        ca: &test_servers::TestCa,
        status_line: &'static str,
        body: &'static str,
    ) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let addr =
            spate_test_support::serve_tls(ca.server_config(None), move |mut tls| async move {
                let mut request = [0u8; 4096];
                let _ = tls.read(&mut request).await;
                let reply = format!(
                    "HTTP/1.1 {status_line}\r\ncontent-type: text/xml\r\ncontent-length: {}\r\n\
                 connection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.write_all(reply.as_bytes()).await;
                let _ = tls.shutdown().await;
            })
            .await;
        format!("https://{addr}")
    }

    /// A store that takes its credentials from STS at `sts`, for a web
    /// identity role, trusting `ca`. The token file lives in `dir`.
    fn web_identity_store(
        sts: &str,
        ca: &test_servers::TestCa,
        dir: &std::path::Path,
    ) -> object_store::aws::AmazonS3 {
        use object_store::aws::AmazonS3ConfigKey as K;
        let token = dir.join("token");
        std::fs::write(&token, "jwt").unwrap();
        test_servers::stub_store_builder(UNREACHED)
            .with_client_options(test_servers::tls_trusting(ca).with_allow_http(true))
            .with_config(K::WebIdentityTokenFile, token.to_str().unwrap())
            .with_config(K::RoleArn, "arn:aws:iam::123456789012:role/r")
            .with_config(K::StsEndpoint, sts)
            .build()
            .unwrap()
    }

    /// A store that takes its credentials from instance metadata at `imds`.
    fn instance_store(imds: &str) -> object_store::aws::AmazonS3 {
        test_servers::stub_store_builder(UNREACHED)
            .with_metadata_endpoint(imds)
            .build()
            .unwrap()
    }

    /// A store that takes its credentials from the container credentials
    /// endpoint at `uri`, as EKS Pod Identity does. The token file lives in
    /// `dir`.
    fn container_store(uri: &str, dir: &std::path::Path) -> object_store::aws::AmazonS3 {
        use object_store::aws::AmazonS3ConfigKey as K;
        let token = dir.join("pod-token");
        std::fs::write(&token, "jwt").unwrap();
        test_servers::stub_store_builder(UNREACHED)
            .with_config(K::ContainerCredentialsFullUri, uri)
            .with_config(K::ContainerAuthorizationTokenFile, token.to_str().unwrap())
            .build()
            .unwrap()
    }

    /// The store endpoint of a store whose credentials fail first: nothing
    /// listens there, and a request that reached it would fail to connect.
    const UNREACHED: &str = "http://127.0.0.1:1";

    /// Instance metadata, STS for a web identity role and the container
    /// credentials endpoint answering 401 or 403 fail a listing as `Fatal`
    /// and pipeline-fatal, and the error names the status.
    #[tokio::test]
    async fn a_credential_service_refusing_is_fatal() {
        let ca = test_servers::TestCa::new("sts");
        let dir = tempfile::tempdir().unwrap();
        for status in ["403 Forbidden", "401 Unauthorized"] {
            let stores = [
                ("instance metadata", instance_store(&test_servers::reply_server(status, ""))),
                (
                    "STS",
                    web_identity_store(
                        &sts_server(&ca, status, "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>").await,
                        &ca,
                        dir.path(),
                    ),
                ),
                (
                    "container endpoint",
                    container_store(&test_servers::reply_server(status, ""), dir.path()),
                ),
            ];
            for (service, store) in stores {
                let e = list_error(&store).await;
                assert!(e.to_string().contains(status), "{service}: {e}");
                assert_eq!(
                    classify_store_error(&e),
                    ErrorClass::Fatal,
                    "{service}: {e}"
                );
                assert!(is_pipeline_fatal(&e), "{service}: {e}");
            }
        }
    }

    /// STS answering 400 to an expired web identity token, and instance
    /// metadata answering 500, stay `Retryable`.
    #[tokio::test]
    async fn a_credential_service_failure_is_retried() {
        let ca = test_servers::TestCa::new("sts");
        let dir = tempfile::tempdir().unwrap();
        let stores = [
            (
                "STS",
                web_identity_store(
                    &sts_server(
                        &ca,
                        "400 Bad Request",
                        "<ErrorResponse><Error><Code>ExpiredTokenException</Code></Error></ErrorResponse>",
                    )
                    .await,
                    &ca,
                    dir.path(),
                ),
            ),
            (
                "instance metadata",
                instance_store(&test_servers::reply_server("500 Internal Server Error", "")),
            ),
        ];
        for (service, store) in stores {
            let e = list_error(&store).await;
            assert_eq!(
                classify_store_error(&e),
                ErrorClass::Retryable,
                "{service}: {e}"
            );
            assert!(!is_pipeline_fatal(&e), "{service}: {e}");
        }
    }

    async fn list_error(store: &object_store::aws::AmazonS3) -> object_store::Error {
        use futures_util::StreamExt as _;
        use object_store::ObjectStore as _;
        store.list(None).next().await.unwrap().unwrap_err()
    }

    async fn get_error(store: &object_store::aws::AmazonS3) -> object_store::Error {
        use object_store::ObjectStore as _;
        store
            .get_opts(&"k".into(), object_store::GetOptions::default())
            .await
            .unwrap_err()
    }

    /// Pins `object_store`'s wording around a store's answer, which
    /// [`STATUS_MARKER`] matches: a 503 read of a key that encodes past the
    /// bound keeps the request URI and the status whole and cuts the body.
    #[tokio::test]
    async fn a_long_encoded_key_keeps_the_status_and_cuts_the_body() {
        use object_store::ObjectStore as _;
        let body = format!(
            "<Error><Code>SlowDown</Code><Message>{}</Message></Error>",
            "x".repeat(64 * 1024)
        );
        let url = test_servers::reply_server("503 Service Unavailable", body);
        let store = test_servers::store_at(&url);
        let key = format!("p/{}", "数".repeat(60));
        let e = store
            .get_opts(&key.as_str().into(), object_store::GetOptions::default())
            .await
            .unwrap_err();
        let status = format!("{STATUS_MARKER}503 Service Unavailable: ");
        assert!(e.to_string().contains(&status), "{e}");
        let shown = bounded_reason(&e);
        let (request, text) = shown.split_once(&status).expect("the status is kept");
        assert!(
            request.chars().count() > REPLY_TEXT_MAX_CHARS,
            "the request is kept whole: {request}"
        );
        assert!(text.starts_with("<Error><Code>SlowDown</Code>"), "{text}");
        assert_eq!(text.chars().count(), REPLY_TEXT_MAX_CHARS + 1, "{text}");
        assert!(text.ends_with('…'), "{text}");
    }

    /// A failure answer that declares a body past any allocation is read up
    /// to the cap, and the read fails with the store's status, which the
    /// reason keeps. Unbounded, the client sizes a buffer from the declared
    /// length and the process panics or aborts. Regression for #1775.
    #[tokio::test]
    async fn a_failure_body_is_cut_to_the_cap() {
        const SENT: usize = 256 * 1024;
        for declared in [1_u64 << 63, SENT as u64] {
            let url = test_servers::oversized_failure_server(declared, SENT);
            let store = test_servers::connected_store_at(&url);
            // The server holds the connection, so a read past the cap hangs.
            let e = tokio::time::timeout(spate_test::HANG, get_error(&store))
                .await
                .expect("the read stops at the cap");
            let text = e.to_string();
            assert!(
                text.contains("403 Forbidden"),
                "declared {declared}: the error drops the store's status"
            );
            assert_eq!(
                text.matches('~').count(),
                65_536,
                "declared {declared}: body bytes kept"
            );
            assert!(
                bounded_reason(&e).contains("403 Forbidden"),
                "declared {declared}: the reason drops the store's status"
            );
        }
    }

    /// A failure body that stops at exactly the cap is not waited on for more.
    #[tokio::test]
    async fn a_failure_body_that_stops_at_the_cap_is_not_waited_on() {
        const CAP: usize = 64 * 1024;
        let url = test_servers::oversized_failure_server(CAP as u64 + 1, CAP);
        let store = crate::testutil::stub_store_through(
            &url,
            crate::connector::StoreConnector::new(crate::UnaddressableKeys::default()),
        )
        .with_client_options(
            object_store::ClientOptions::new()
                .with_allow_http(true)
                .with_timeout_disabled(),
        )
        .build()
        .expect("build the S3 store");
        // The server holds the connection and the client has no timeout of its
        // own, so a read past the cap hangs.
        let e = tokio::time::timeout(spate_test::HANG, get_error(&store))
            .await
            .expect("the read stops at the cap");
        assert_eq!(e.to_string().matches('~').count(), CAP);
    }

    /// A failure body cut inside a multibyte character keeps the store's
    /// status and class: the cut moves back to the character's start.
    #[tokio::test]
    async fn a_cut_inside_a_character_keeps_the_status() {
        // A 41-byte prefix, then 3-byte characters: byte 65,536 is inside one.
        let url = test_servers::reply_server(
            "403 Forbidden",
            format!(
                "<Error><Code>AccessDenied</Code><Message>{}</Message></Error>",
                "\u{20ac}".repeat(30_000)
            ),
        );
        let e = get_error(&test_servers::connected_store_at(&url)).await;
        assert!(
            matches!(e, object_store::Error::PermissionDenied { .. }),
            "the store's 403 is not PermissionDenied"
        );
        let text = e.to_string();
        assert!(
            text.contains("403 Forbidden"),
            "the error drops the store's status"
        );
        assert_eq!(text.matches('\u{20ac}').count(), 21_831);
        assert!(
            bounded_reason(&e).contains("403 Forbidden"),
            "the reason drops the store's status"
        );
    }

    /// A TLS alert that rejects the handshake is `Fatal` and pipeline-fatal on
    /// a listing and a read, and the reason names it; `decode_error` stays
    /// `Retryable`.
    #[tokio::test]
    async fn a_rejecting_tls_alert_is_fatal() {
        use rustls::AlertDescription as A;
        let ca = test_servers::TestCa::new("any");
        for (alert, expected) in [
            (A::HandshakeFailure, ErrorClass::Fatal),
            (A::ProtocolVersion, ErrorClass::Fatal),
            (A::DecodeError, ErrorClass::Retryable),
        ] {
            let name = format!("{alert:?}");
            let addr = spate_test::tls_alert_server(b"", u8::from(alert));
            let store = test_servers::tls_store_at(&format!("https://{addr}"), &ca);
            for e in [list_error(&store).await, get_error(&store).await] {
                assert!(format!("{e:?}").contains(&name), "{e:?}");
                assert_eq!(classify_store_error(&e), expected, "{e:?}");
                assert_eq!(is_pipeline_fatal(&e), expected == ErrorClass::Fatal, "{e}");
                if expected == ErrorClass::Fatal {
                    assert!(bounded_reason(&e).contains(&name), "{}", bounded_reason(&e));
                }
            }
        }
    }

    /// A server certificate from a CA the client does not trust is `Fatal` and
    /// pipeline-fatal on a listing and a read, and the reason names the
    /// verification failure.
    #[tokio::test]
    async fn an_untrusted_certificate_is_fatal() {
        let url =
            test_servers::closing_https_server(&test_servers::TestCa::new("server"), None).await;
        let store = test_servers::tls_store_at(&url, &test_servers::TestCa::new("other"));
        for e in [list_error(&store).await, get_error(&store).await] {
            assert_eq!(classify_store_error(&e), ErrorClass::Fatal, "{e:?}");
            assert!(is_pipeline_fatal(&e), "{e}");
            assert!(
                matches!(
                    spate_core::tls_rejection!(rustls, &e),
                    Some(rustls::Error::InvalidCertificate(_))
                ),
                "{e:?}"
            );
            assert!(
                bounded_reason(&e).contains("UnknownIssuer"),
                "{}",
                bounded_reason(&e)
            );
            let err = store_error("listing data", &e);
            let shown = spate_core::error::chain(&err);
            assert_eq!(shown.matches("UnknownIssuer").count(), 1, "{shown}");
            assert!(
                err.reason()
                    .starts_with("listing data; add the issuing CA to "),
                "{err}"
            );
        }
    }

    /// A TLS 1.3 server that refuses the client for presenting no certificate
    /// fails a listing as `Fatal`, and the reason names `CertificateRequired`.
    #[tokio::test]
    async fn a_refused_client_certificate_is_fatal() {
        let server = test_servers::TestCa::new("server");
        let clients = test_servers::TestCa::new("clients");
        let url = test_servers::closing_https_server(&server, Some(&clients)).await;
        let e = list_error(&test_servers::tls_store_at(&url, &server)).await;
        assert_eq!(classify_store_error(&e), ErrorClass::Fatal, "{e:?}");
        assert!(
            bounded_reason(&e).contains("CertificateRequired"),
            "{}",
            bounded_reason(&e)
        );
    }

    /// A client error whose text holds no secret, and whose `Debug` does.
    #[derive(Debug)]
    struct Leaky {
        #[allow(dead_code, reason = "read only through Debug")]
        secret_access_key: &'static str,
    }

    impl fmt::Display for Leaky {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("connection reset")
        }
    }

    impl std::error::Error for Leaky {}

    /// The store's error is the source, printed once, and the reason says
    /// what the source was doing.
    #[test]
    fn a_store_error_is_the_source_and_prints_once() {
        let e = object_store::Error::Generic {
            store: "S3",
            source: "connection reset".into(),
        };
        let err = store_error("listing data", &e);
        assert_eq!(err.reason(), "listing data");
        assert!(find_source::<StoreError>(&err).is_some(), "{err}");
        assert_eq!(
            spate_core::error::chain(&err),
            "source error (Retryable): listing data: Generic S3 error: connection reset"
        );
    }

    /// A store error keeps its `Debug` to its bounded text: neither a secret
    /// in the client error's `Debug` nor a body past the bound reaches it.
    #[test]
    fn a_store_error_debug_shows_only_its_bounded_text() {
        let leaky = object_store::Error::Generic {
            store: "S3",
            source: Box::new(Leaky {
                secret_access_key: "hunter2",
            }),
        };
        assert!(format!("{leaky:?}").contains("hunter2"), "{leaky:?}");
        let err = store_error("listing data", &leaky);
        for shown in [format!("{err:?}"), spate_core::error::chain(&err)] {
            assert!(!shown.contains("hunter2"), "{shown}");
        }
        let huge = object_store::Error::Generic {
            store: "S3",
            source: "x".repeat(64 * 1024).into(),
        };
        let wrapped = StoreError::new(&huge);
        for shown in [wrapped.to_string(), format!("{wrapped:?}")] {
            assert!(shown.len() < 1024, "{} bytes", shown.len());
            assert!(shown.contains('…'), "{shown}");
        }
    }

    /// A request that got no answer names what stopped it, even when the key
    /// encodes past the bound: object_store writes the cause after the request.
    #[tokio::test]
    async fn a_refused_connection_on_a_long_key_keeps_the_cause() {
        use object_store::ObjectStore as _;
        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .unwrap();
        let store = test_servers::store_at(&format!("http://{closed}"));
        let key = format!("p/{}", "数".repeat(60));
        let e = store
            .get_opts(&key.as_str().into(), object_store::GetOptions::default())
            .await
            .unwrap_err();
        let whole = e.to_string();
        assert!(whole.chars().count() > REPLY_TEXT_MAX_CHARS, "{whole}");
        let shown = bounded_reason(&e);
        assert_eq!(shown.chars().count(), REPLY_TEXT_MAX_CHARS + 1, "{shown}");
        assert!(
            shown.starts_with("Generic S3 error: Error performing GET "),
            "{shown}"
        );
        let (_, cause) = whole.rsplit_once(" - ").expect("the cause ends the text");
        assert!(shown.ends_with(&format!(" - {cause}")), "{shown}");
    }

    /// A `200` that names an error keeps the start of the store's reply, as a
    /// failure status does. object_store writes no status ahead of that reply.
    #[tokio::test]
    async fn a_200_that_names_an_error_keeps_the_start_of_the_reply() {
        use object_store::ObjectStoreExt as _;
        let reply = format!(
            "<Error><Code>InternalError</Code><Message>{}</Message></Error>",
            "x".repeat(64 * 1024)
        );
        let url = test_servers::reply_server("200 OK", reply.clone());
        let e = test_servers::store_at(&url)
            .delete(&"p/a".into())
            .await
            .unwrap_err();
        let whole = e.to_string();
        let request = whole.strip_suffix(&reply).expect("the reply ends the text");
        let kept: String = reply.chars().take(REPLY_TEXT_MAX_CHARS).collect();
        assert_eq!(bounded_reason(&e), format!("{request}{kept}…"));
    }

    /// The TLS rejection behind a long error is named after the cut.
    #[test]
    fn a_long_error_keeps_its_tls_rejection() {
        let e = object_store::Error::Generic {
            store: "S3",
            source: Box::new(test_servers::LongTls(rustls::Error::AlertReceived(
                rustls::AlertDescription::HandshakeFailure,
            ))),
        };
        let shown = bounded_reason(&e);
        let (_, after) = shown.split_once('…').expect("the text is cut");
        let rejection = after
            .strip_prefix(&"x".repeat(REPLY_TEXT_MAX_CHARS / 2))
            .expect("the end of the text is kept");
        assert!(rejection.starts_with(": "), "{shown}");
        assert!(rejection.contains("HandshakeFailure"), "{shown}");
        assert!(shown.len() < 1024, "{} bytes", shown.len());
    }

    fn notification(version: Option<&str>) -> Origin {
        Origin::Notification {
            version: version.map(str::to_owned),
            re_enqueues: 0,
        }
    }

    fn not_found() -> object_store::Error {
        object_store::Error::NotFound {
            path: "k".into(),
            source: "missing".into(),
        }
    }

    fn denied() -> object_store::Error {
        object_store::Error::PermissionDenied {
            path: "k".into(),
            source: "denied".into(),
        }
    }

    fn precondition() -> object_store::Error {
        object_store::Error::Precondition {
            path: "k".into(),
            source: "moved".into(),
        }
    }

    /// Pins that a 404 on a notification unit's read poisons the unit, as it
    /// does a lister's: it is no overwrite and no pipeline failure.
    #[test]
    fn a_404_on_a_notification_unit_poisons_it() {
        let e = not_found();
        assert_eq!(classify_store_error(&e), ErrorClass::Fatal);
        assert!(!is_pipeline_fatal(&e));
        assert!(!is_overwrite(&e, &notification(None)));
        assert_eq!(classify_poison(&e), lane_ctx::PoisonKind::NotFound);
    }

    /// Pins that a 403 on a notification unit's read fails the pipeline, as
    /// it does a lister's.
    #[test]
    fn a_403_on_a_notification_unit_fails_the_pipeline() {
        let e = denied();
        assert_eq!(classify_store_error(&e), ErrorClass::Fatal);
        assert!(is_pipeline_fatal(&e));
        assert!(!is_overwrite(&e, &notification(None)));
    }

    /// Pins that only a failed precondition on a notification unit naming no
    /// version is an overwrite; a lister's unit and a version-named read keep
    /// the poison classification, and a 404 or 403 is never one.
    #[test]
    fn only_a_412_on_a_notification_without_a_version_is_an_overwrite() {
        let origins = [
            (Origin::Lister, false),
            (notification(None), true),
            (notification(Some("v1")), false),
        ];
        for (origin, overwrite) in origins {
            assert_eq!(
                is_overwrite(&precondition(), &origin),
                overwrite,
                "{origin:?}"
            );
            assert!(!is_overwrite(&not_found(), &origin), "{origin:?}");
            assert!(!is_overwrite(&denied(), &origin), "{origin:?}");
        }
    }

    /// Pins that a GET the store answers with 416, as RustFS does for a range
    /// past the end of a smaller new object, is an overwrite on a
    /// notification unit naming no version, and stays a retryable read
    /// failure for a lister's unit or a version-named read.
    #[tokio::test]
    async fn a_416_on_a_notification_read_is_an_overwrite() {
        use object_store::ObjectStore as _;
        let store = test_servers::store_at(&test_servers::reply_server(
            "416 Range Not Satisfiable",
            test_servers::ACCESS_DENIED,
        ));
        let e = store
            .get_opts(&"k".into(), object_store::GetOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(e, object_store::Error::Generic { .. }), "{e:?}");
        assert_eq!(classify_store_error(&e), ErrorClass::Retryable, "{e}");
        assert!(is_overwrite(&e, &notification(None)), "{e}");
        assert!(!is_overwrite(&e, &notification(Some("v1"))), "{e}");
        assert!(!is_overwrite(&e, &Origin::Lister), "{e}");
        let other = test_servers::store_at(&test_servers::reply_server(
            "500 Internal Server Error",
            test_servers::ACCESS_DENIED,
        ));
        let e = other
            .get_opts(&"k".into(), object_store::GetOptions::default())
            .await
            .unwrap_err();
        assert!(!is_overwrite(&e, &notification(None)), "{e}");
    }

    /// Pins that only the status a store answered makes a read an overwrite:
    /// a 403 or 404 whose key holds the text of a 416, bare or wrapped in
    /// `Generic` as object_store reports a refused re-read of a dropped body,
    /// and a 503 whose key and body hold it, are no overwrite. Regression for
    /// #1741.
    #[tokio::test]
    async fn the_text_of_a_416_in_a_key_or_body_is_no_overwrite() {
        use object_store::ObjectStore as _;
        let text = format!("{STATUS_MARKER}416 x");
        let refused = || {
            [
                object_store::Error::PermissionDenied {
                    path: format!("data/{text}"),
                    source: "denied".into(),
                },
                object_store::Error::NotFound {
                    path: format!("data/{text}"),
                    source: "missing".into(),
                },
            ]
        };
        let rereads = refused().map(|e| object_store::Error::Generic {
            store: "S3",
            source: Box::new(e),
        });
        for e in refused().into_iter().chain(rereads) {
            assert!(e.to_string().contains(&text), "{e}");
            assert!(!is_overwrite(&e, &notification(None)), "{e}");
        }
        let url = test_servers::reply_server(
            "503 Service Unavailable",
            format!("<Error><Code>SlowDown</Code><Message>{text}</Message></Error>"),
        );
        let e = test_servers::store_at(&url)
            .get_opts(
                &format!("data/{text}").as_str().into(),
                object_store::GetOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(e.to_string().contains(&text), "{e}");
        assert!(!is_overwrite(&e, &notification(None)), "{e}");
    }
}
