//! The HTTP(S) client behind each replica endpoint, the roots it verifies
//! `https://` replicas against, and the certificate rejections it reports.

use crate::error::classify_client_error;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
use hyper_util::rt::TokioExecutor;
use rustls::crypto::aws_lc_rs;
use rustls::{ClientConfig, RootCertStore};
use spate_core::clock::SyncClock;
use spate_core::error::{ClientError, ErrorClass};
use spate_core::sink::CHECK_TIMEOUT;
use spate_core::task::{BoundError, ThreadBound};
use spate_core::tls::{SystemRoots, TlsSection, TrustError, TrustRoots};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

// Both values match the `clickhouse` crate's default client.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

/// The roots `https://` replicas are verified against: the usable
/// certificates `system` yields, plus every certificate in `tls.root_ca`.
///
/// Returns an empty store without calling `system` when `needs_tls` is false.
/// Fails when `tls.root_ca` cannot be used or no root remains; the caller
/// anchors the error at `tls.root_ca`.
pub(crate) fn root_store(
    tls: &TlsSection,
    needs_tls: bool,
    system: impl FnOnce() -> SystemRoots,
) -> Result<RootCertStore, TrustError> {
    let mut roots = RootCertStore::empty();
    if needs_tls {
        let trusted = TrustRoots::load(system(), tls.root_ca.as_deref())?.require_any()?;
        roots.add_parsable_certificates(trusted.into_certs());
    }
    Ok(roots)
}

/// A TLS client config over `roots`, with the `aws-lc-rs` provider.
pub(crate) fn client_config(roots: RootCertStore) -> ClientConfig {
    // rustls has no process-wide default provider when a build enables both
    // `ring` and `aws-lc-rs`.
    ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports rustls's default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

/// A client with its own connection pool, serving `http://` and `https://`.
pub(crate) fn client(tls: &ClientConfig) -> clickhouse::Client {
    let mut http = HttpConnector::new();
    http.set_keepalive(Some(TCP_KEEPALIVE));
    // The HTTPS wrapper hands `https://` URIs to this connector.
    http.enforce_http(false);
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(tls.clone())
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    clickhouse::Client::with_http_client(
        HyperClient::builder(TokioExecutor::new())
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build(HoldRejection(connector)),
    )
}

/// A connector whose connections keep a TLS rejection for their first
/// request.
///
/// A TLS 1.3 server can refuse the client after the handshake, before the
/// first request is written, and hyper-util then fails that request as
/// `Canceled` without the alert (hyperium/hyper#4299). Delete this once
/// hyper-util returns the connection's error.
#[derive(Clone)]
struct HoldRejection<C>(C);

impl<C> tower_service::Service<hyper::Uri> for HoldRejection<C>
where
    C: tower_service::Service<hyper::Uri>,
    C::Future: Send + 'static,
{
    type Response = UntilWritten<C::Response>;
    type Error = C::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, C::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), C::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, uri: hyper::Uri) -> Self::Future {
        let connecting = self.0.call(uri);
        Box::pin(async move { connecting.await.map(UntilWritten::new) })
    }
}

/// A connection that holds a TLS rejection it reads or flushes before its
/// first write, and fails that write with it.
///
/// hyper's dispatcher closes a connection on a read or flush error, and a
/// request it has not taken yet loses the error. Held, the connection stays
/// open until it takes the request, and the request fails with the alert.
struct UntilWritten<T> {
    io: T,
    held: Option<io::Error>,
    written: bool,
}

impl<T> UntilWritten<T> {
    fn new(io: T) -> Self {
        UntilWritten {
            io,
            held: None,
            written: false,
        }
    }

    /// The rejection to fail the first write with, if one is held.
    fn first_write(&mut self) -> Option<io::Error> {
        self.written = true;
        self.held.take()
    }
}

fn is_rejection(err: &io::Error) -> bool {
    spate_core::tls_rejection!(rustls, err).is_some()
}

impl<T: Connection> Connection for UntilWritten<T> {
    fn connected(&self) -> Connected {
        self.io.connected()
    }
}

impl<T: hyper::rt::Read + Unpin> hyper::rt::Read for UntilWritten<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.written {
            return Pin::new(&mut this.io).poll_read(cx, buf);
        }
        // No waker is registered while a rejection is held: the request the
        // dispatcher takes next wakes it, and that request's write fails.
        if this.held.is_some() {
            return Poll::Pending;
        }
        match Pin::new(&mut this.io).poll_read(cx, buf) {
            Poll::Ready(Err(err)) if is_rejection(&err) => {
                this.held = Some(err);
                Poll::Pending
            }
            other => other,
        }
    }
}

impl<T: hyper::rt::Write + Unpin> hyper::rt::Write for UntilWritten<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(err) = this.first_write() {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut this.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(err) = this.first_write() {
            return Poll::Ready(Err(err));
        }
        Pin::new(&mut this.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match Pin::new(&mut this.io).poll_flush(cx) {
            Poll::Ready(Err(err)) if !this.written && is_rejection(&err) => {
                this.held.get_or_insert(err);
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
    }
}

/// The `startup_timeout` bound on each request a sink sends a replica at
/// startup, and on each request of the `distributed` block's re-read while
/// the sink runs. A re-read's request also ends at its share of the round,
/// whichever comes first.
///
/// A [`ThreadBound`] times it, so it fires on a runtime built without its
/// timer.
#[derive(Clone, Debug)]
pub(crate) struct StartupBound {
    /// `None` waits with no bound.
    pub(crate) limit: Option<Duration>,
    pub(crate) clock: SyncClock,
    /// The end of a re-read's share, and how far into the round it falls.
    share: Option<(Instant, Duration)>,
}

impl StartupBound {
    /// A bound of `limit` on the system clock.
    pub(crate) fn new(limit: Option<Duration>) -> Self {
        StartupBound {
            limit,
            clock: SyncClock::system(),
            share: None,
        }
    }

    /// This bound, with each request also ended `into` after `start`, on the
    /// same clock.
    pub(crate) fn by(&self, start: Instant, into: Duration) -> Self {
        StartupBound {
            share: start.checked_add(into).map(|end| (end, into)),
            ..self.clone()
        }
    }

    /// The time left before a re-read's share ends, so a request started
    /// with none left fails at once, or `None` for a bound with no share.
    pub(crate) fn share_left(&self) -> Option<Duration> {
        self.share
            .map(|(end, _)| end.saturating_duration_since(self.clock.now()))
    }

    /// `request`'s answer, or the reason it has none with its class.
    ///
    /// A client error is classed by [`classify_client_error`] with `Fatal` for a variant
    /// it does not name, since a startup read has no dedup token to make a
    /// retry of an unknown failure safe to assume. A request that passes the
    /// bound, or whose timing thread does not start, is `Retryable`.
    pub(crate) async fn request<T>(
        &self,
        request: impl Future<Output = Result<T, clickhouse::error::Error>>,
    ) -> Result<T, Classed<StartupFailure>> {
        let classed = |e: clickhouse::error::Error| Classed {
            class: classify_client_error(&e, ErrorClass::Fatal),
            error: Box::new(ClientError::new(e)) as StartupFailure,
        };
        let left = self
            .share
            .map(|(end, into)| (end.saturating_duration_since(self.clock.now()), into));
        // The sooner one ends the request. At a tie the error names
        // `startup_timeout`, the key a user sets.
        let (limit, past) = match (self.limit, left) {
            (None, None) => return request.await.map_err(classed),
            (Some(limit), Some((left, into))) if left < limit => (left, Past::Share(into)),
            (Some(limit), _) => (limit, Past::Limit(limit)),
            (None, Some((left, into))) => (left, Past::Share(into)),
        };
        let bound = ThreadBound::new("spate-clickhouse-startup-bound", limit)
            .with_clock(self.clock.clone());
        match bound.run(request).await {
            Ok(answer) => answer.map_err(classed),
            Err(stopped) => Err(Classed {
                class: ErrorClass::Retryable,
                error: match (stopped, past) {
                    (BoundError::Elapsed, Past::Limit(limit)) => Box::new(NoAnswer(limit)),
                    (BoundError::Elapsed, Past::Share(into)) => Box::new(PastShare(into)),
                    (other, _) => Box::new(other),
                },
            }),
        }
    }
}

/// Which bound a request ran under.
enum Past {
    /// `startup_timeout`.
    Limit(Duration),
    /// A re-read's share, this far into the round.
    Share(Duration),
}

/// A startup failure with the class that decides whether connecting again
/// may succeed.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Classed<E> {
    pub(crate) class: ErrorClass,
    pub(crate) error: E,
}

impl<E> Classed<E> {
    /// The same class over the error `f` builds from this one.
    pub(crate) fn map<U>(self, f: impl FnOnce(E) -> U) -> Classed<U> {
        Classed {
            class: self.class,
            error: f(self.error),
        }
    }
}

/// An error with no class of its own, such as a mismatch between the
/// configuration and the table, is `Fatal`: connecting again fails the same
/// way.
impl<E: std::error::Error> From<E> for Classed<E> {
    fn from(error: E) -> Self {
        Classed {
            class: ErrorClass::Fatal,
            error,
        }
    }
}

/// Why a startup request has no answer: the client's error in a
/// [`ClientError`], which cuts the server's reply, or the bound that passed
/// without one.
pub(crate) type StartupFailure = Box<dyn std::error::Error + Send + Sync>;

/// A startup request that gave no answer within `startup_timeout`.
#[derive(Debug, thiserror::Error)]
#[error("no answer within {0:?}, the `startup_timeout` bound")]
pub(crate) struct NoAnswer(Duration);

/// A re-read's request that gave no answer by the end of its share of the
/// round, this far into it.
#[derive(Debug, thiserror::Error)]
#[error(
    "no answer within {0:?} of the re-read's start, this request's share of the {round:?} round",
    round = CHECK_TIMEOUT
)]
pub(crate) struct PastShare(Duration);

/// The trust hint for a TLS rejection behind `err`, if it has one.
pub(crate) fn tls_hint(err: &clickhouse::error::Error) -> Option<String> {
    // A rejection needs a TLS connection, so an `https://` URL is configured
    // and `tls.root_ca` is accepted.
    let tls = spate_core::tls_rejection!(rustls, err)?;
    spate_core::tls_hint!(rustls, tls, Some("tls.root_ca"))
}

/// `"; "` and the trust hint when `failure` is a client error that has one,
/// or nothing.
pub(crate) fn hint_suffix(failure: &StartupFailure) -> String {
    failure
        .downcast_ref::<ClientError>()
        .and_then(|client| client.inner().downcast_ref::<clickhouse::error::Error>())
        .and_then(tls_hint)
        .map_or_else(String::new, |hint| format!("; {hint}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_tls::{TestCa, is_unknown_issuer, serve};
    use rustls::pki_types::CertificateDer;
    use std::path::Path;
    use std::sync::mpsc;

    /// A startup request with no answer fails at its bound, retryable, and
    /// names the key; one that answers passes its answer through, and a bound
    /// past the clock's range, or none, waits for the answer. A client error
    /// the classifier does not name is fatal with a bound or without one.
    #[test]
    fn a_startup_request_is_bounded() {
        type Answer = Result<u8, clickhouse::error::Error>;
        let io = crate::test_startup::runtime();
        let (clock, given) = crate::test_startup::frozen();
        let bound = |limit| StartupBound {
            limit,
            clock: given.clone(),
            share: None,
        };
        let limit = Duration::from_secs(30);
        let (sent, held) = mpsc::channel();
        let silent = bound(Some(limit));
        let reason = crate::test_startup::past_the_bound(&io, &clock, limit, &held, async move {
            silent
                .request(async move {
                    let _ = sent.send(());
                    std::future::pending::<Answer>().await
                })
                .await
        });
        let reason = reason.unwrap_err();
        assert_eq!(reason.class, ErrorClass::Retryable);
        assert!(
            reason.error.downcast_ref::<NoAnswer>().is_some(),
            "{}",
            reason.error
        );
        assert_eq!(
            reason.error.to_string(),
            "no answer within 30s, the `startup_timeout` bound"
        );
        for limit in [Some(limit), Some(Duration::MAX), None] {
            let answered = std::future::ready::<Answer>(Ok(7));
            assert_eq!(
                io.block_on(bound(limit).request(answered)).ok(),
                Some(7),
                "{limit:?}"
            );
        }
        for limit in [Some(limit), None] {
            let refused = std::future::ready::<Answer>(Err(clickhouse::error::Error::Custom(
                "refused".to_owned(),
            )));
            let failed = io.block_on(bound(limit).request(refused)).unwrap_err();
            assert_eq!(failed.class, ErrorClass::Fatal, "{limit:?}");
            assert!(
                failed
                    .error
                    .downcast_ref::<ClientError>()
                    .is_some_and(|client| client.inner().is::<clickhouse::error::Error>()),
                "{}",
                failed.error
            );
            assert!(
                failed.error.to_string().ends_with("refused"),
                "{}",
                failed.error
            );
            let dropped = std::future::ready::<Answer>(Err(clickhouse::error::Error::TimedOut));
            let failed = io.block_on(bound(limit).request(dropped)).unwrap_err();
            assert_eq!(failed.class, ErrorClass::Retryable, "{limit:?}");
        }
    }

    /// A re-read's request ends at its share of the round or at
    /// `startup_timeout`, whichever is sooner, and its error names the one
    /// that ended it. The share counts from the round's start, and applies
    /// with `startup_timeout` off. At a tie the error names
    /// `startup_timeout`.
    #[test]
    fn a_reread_request_ends_at_the_sooner_bound() {
        type Answer = Result<u8, clickhouse::error::Error>;
        let io = crate::test_startup::runtime();
        let share = Duration::from_secs(10);
        let cases = [
            // startup_timeout, time spent before the request, the move that
            // ends it, and the text it ends with.
            (
                Some(Duration::from_secs(30)),
                Duration::ZERO,
                share,
                "no answer within 10s of the re-read's start, this request's share of the 30s round",
            ),
            (
                Some(Duration::from_secs(30)),
                Duration::from_secs(4),
                Duration::from_secs(6),
                "no answer within 10s of the re-read's start, this request's share of the 30s round",
            ),
            (
                None,
                Duration::ZERO,
                share,
                "no answer within 10s of the re-read's start, this request's share of the 30s round",
            ),
            (
                Some(Duration::from_secs(5)),
                Duration::ZERO,
                Duration::from_secs(5),
                "no answer within 5s, the `startup_timeout` bound",
            ),
            (
                Some(share),
                Duration::ZERO,
                share,
                "no answer within 10s, the `startup_timeout` bound",
            ),
        ];
        for (limit, spent, ends, text) in cases {
            let (clock, given) = crate::test_startup::frozen();
            let start = given.now();
            clock.advance(spent);
            let bound = StartupBound {
                limit,
                clock: given,
                share: None,
            }
            .by(start, share);
            let (sent, held) = mpsc::channel();
            let reason =
                crate::test_startup::past_the_bound(&io, &clock, ends, &held, async move {
                    bound
                        .request(async move {
                            let _ = sent.send(());
                            std::future::pending::<Answer>().await
                        })
                        .await
                })
                .unwrap_err();
            assert_eq!(reason.class, ErrorClass::Retryable, "{limit:?} {spent:?}");
            assert_eq!(reason.error.to_string(), text, "{limit:?} {spent:?}");
        }
    }

    /// A request that starts once its share of the round has passed, as one
    /// queued behind replicas that do not answer, ends with the share's error
    /// without the clock moving again.
    #[test]
    fn a_request_started_past_its_share_ends_at_once() {
        type Answer = Result<u8, clickhouse::error::Error>;
        let io = crate::test_startup::runtime();
        let (clock, given) = crate::test_startup::frozen();
        let share = Duration::from_secs(20);
        let bound = StartupBound {
            limit: Some(Duration::from_secs(30)),
            clock: given.clone(),
            share: None,
        }
        .by(given.now(), share);
        clock.advance(share);
        let reason = io
            .block_on(async {
                tokio::time::timeout(
                    spate_test::HANG,
                    bound.request(std::future::pending::<Answer>()),
                )
                .await
            })
            .expect("the request ends without the clock moving")
            .unwrap_err();
        assert_eq!(reason.class, ErrorClass::Retryable);
        assert_eq!(
            reason.error.to_string(),
            "no answer within 20s of the re-read's start, this request's share of the 30s round"
        );
    }

    fn with_root_ca(path: &Path) -> TlsSection {
        let mut tls = TlsSection::default();
        tls.root_ca = Some(path.to_path_buf());
        tls
    }

    /// `tls.root_ca` adds to the system roots.
    #[test]
    fn root_ca_is_merged_with_the_system_roots() {
        let dir = tempfile::tempdir().unwrap();
        let (system, extra) = (TestCa::new("system"), TestCa::new("extra"));
        let roots = root_store(&with_root_ca(&extra.write(dir.path())), true, || {
            SystemRoots::from_certs(vec![system.der()])
        })
        .unwrap();
        assert_eq!(roots.len(), 2);
    }

    /// A system store with no usable certificate fails with no `tls.root_ca`,
    /// and with one the store holds that CA alone. No bundle is added.
    #[test]
    fn an_empty_system_store_needs_root_ca() {
        let unparsable = CertificateDer::from(vec![0u8; 8]);
        for system in [Vec::new(), vec![unparsable]] {
            let err = root_store(&TlsSection::default(), true, || {
                SystemRoots::from_certs(system.clone())
            })
            .unwrap_err();
            assert!(matches!(err, TrustError::NoRoots { .. }), "{err:?}");
            let dir = tempfile::tempdir().unwrap();
            let ca = TestCa::new("extra");
            let roots = root_store(&with_root_ca(&ca.write(dir.path())), true, || {
                SystemRoots::from_certs(system)
            })
            .unwrap();
            assert_eq!(roots.len(), 1);
        }
    }

    /// With no `https://` URL the store stays empty and the system store is
    /// not read.
    #[test]
    fn no_tls_reads_no_store() {
        let roots = root_store(&TlsSection::default(), false, || {
            panic!("the trust store was read")
        })
        .unwrap();
        assert!(roots.is_empty());
    }

    /// A `tls.root_ca` that is missing or holds no certificate fails with its
    /// path in the message.
    #[test]
    fn an_unusable_root_ca_fails() {
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "not a certificate\n").unwrap();
        let system = TestCa::new("system");
        for path in [dir.path().join("missing.pem"), empty] {
            let err = root_store(&with_root_ca(&path), true, || {
                SystemRoots::from_certs(vec![system.der()])
            })
            .unwrap_err()
            .to_string();
            assert!(err.starts_with(&format!("`{}`: ", path.display())), "{err}");
        }
    }

    /// A replica whose certificate chains to `tls.root_ca` is trusted with an
    /// empty system store.
    #[tokio::test]
    async fn a_replica_signed_by_root_ca_is_trusted() {
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("private");
        let url = serve(&ca, None).await;
        let roots = root_store(&with_root_ca(&ca.write(dir.path())), true, || {
            SystemRoots::from_certs(Vec::new())
        })
        .unwrap();
        client(&client_config(roots))
            .with_url(url)
            .query("SELECT 1")
            .execute()
            .await
            .expect("the private CA is trusted");
    }

    /// A replica whose CA is in neither the system store nor `tls.root_ca`
    /// fails certificate verification.
    #[tokio::test]
    async fn a_replica_signed_by_an_unknown_ca_is_rejected() {
        let (server_ca, other) = (TestCa::new("server"), TestCa::new("other"));
        let url = serve(&server_ca, None).await;
        let roots = root_store(&TlsSection::default(), true, || {
            SystemRoots::from_certs(vec![other.der()])
        })
        .unwrap();
        let err = client(&client_config(roots))
            .with_url(url)
            .query("SELECT 1")
            .execute()
            .await
            .unwrap_err();
        assert!(is_unknown_issuer(&err), "{err:?}");
    }

    /// A connection that yields its scripted reads and flushes, and records
    /// what reaches it. A read past the script is pending; a flush past it
    /// succeeds.
    #[derive(Default)]
    struct ScriptedIo {
        reads: std::collections::VecDeque<io::Result<()>>,
        flushes: std::collections::VecDeque<io::Result<()>>,
        poll_read_calls: usize,
        written: Vec<u8>,
        vectored: bool,
        proxied: bool,
        shut: bool,
    }

    impl hyper::rt::Read for ScriptedIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: hyper::rt::ReadBufCursor<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            this.poll_read_calls += 1;
            this.reads.pop_front().map_or(Poll::Pending, Poll::Ready)
        }
    }

    impl hyper::rt::Write for ScriptedIo {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.get_mut().written.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            let before = this.written.len();
            for buf in bufs {
                this.written.extend_from_slice(buf);
            }
            Poll::Ready(Ok(this.written.len() - before))
        }

        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(self.get_mut().flushes.pop_front().unwrap_or(Ok(())))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.get_mut().shut = true;
            Poll::Ready(Ok(()))
        }
    }

    impl Connection for ScriptedIo {
        fn connected(&self) -> Connected {
            Connected::new().proxy(self.proxied)
        }
    }

    fn rejection(alert: rustls::AlertDescription) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            rustls::Error::AlertReceived(alert),
        )
    }

    fn alert_of(err: &io::Error) -> Option<rustls::AlertDescription> {
        match spate_core::error::find_source::<rustls::Error>(err) {
            Some(rustls::Error::AlertReceived(alert)) => Some(*alert),
            _ => None,
        }
    }

    fn read(io: &mut UntilWritten<ScriptedIo>) -> Poll<io::Result<()>> {
        use hyper::rt::Read as _;
        let mut bytes = [0u8; 8];
        let mut buf = hyper::rt::ReadBuf::new(&mut bytes);
        Pin::new(io).poll_read(
            &mut Context::from_waker(std::task::Waker::noop()),
            buf.unfilled(),
        )
    }

    fn write(io: &mut UntilWritten<ScriptedIo>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        use hyper::rt::Write as _;
        Pin::new(io).poll_write(&mut Context::from_waker(std::task::Waker::noop()), bytes)
    }

    fn write_vectored(io: &mut UntilWritten<ScriptedIo>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        use hyper::rt::Write as _;
        Pin::new(io).poll_write_vectored(
            &mut Context::from_waker(std::task::Waker::noop()),
            &[io::IoSlice::new(bytes)],
        )
    }

    fn flush(io: &mut UntilWritten<ScriptedIo>) -> Poll<io::Result<()>> {
        use hyper::rt::Write as _;
        Pin::new(io).poll_flush(&mut Context::from_waker(std::task::Waker::noop()))
    }

    fn failed_with(polled: Poll<io::Result<usize>>) -> io::Error {
        match polled {
            Poll::Ready(Err(err)) => err,
            other => panic!("expected an error, got {other:?}"),
        }
    }

    /// A rejection read before the first write leaves the connection open,
    /// reading nothing more, and fails the first write without writing.
    #[test]
    fn a_rejection_read_before_the_first_write_fails_that_write() {
        use rustls::AlertDescription::CertificateRequired;
        let mut io = UntilWritten::new(ScriptedIo {
            reads: [Err(rejection(CertificateRequired))].into(),
            ..ScriptedIo::default()
        });
        assert!(read(&mut io).is_pending());
        assert!(read(&mut io).is_pending());
        assert_eq!(io.io.poll_read_calls, 1);
        let err = failed_with(write(&mut io, b"GET"));
        assert_eq!(alert_of(&err), Some(CertificateRequired), "{err:?}");
        assert!(io.io.written.is_empty());
        assert!(matches!(write(&mut io, b"GET"), Poll::Ready(Ok(3))));
        assert_eq!(io.io.written, b"GET");
    }

    /// A rejection flushed after one is held succeeds, and the first write
    /// fails with the rejection held first.
    #[test]
    fn the_first_rejection_is_the_one_the_write_fails_with() {
        use rustls::AlertDescription::{CertificateRequired, HandshakeFailure};
        let mut io = UntilWritten::new(ScriptedIo {
            reads: [Err(rejection(CertificateRequired))].into(),
            flushes: [Err(rejection(HandshakeFailure))].into(),
            ..ScriptedIo::default()
        });
        assert!(read(&mut io).is_pending());
        assert!(matches!(flush(&mut io), Poll::Ready(Ok(()))));
        let err = failed_with(write(&mut io, b"GET"));
        assert_eq!(alert_of(&err), Some(CertificateRequired), "{err:?}");
    }

    /// A rejection flushed before the first write succeeds, and the first
    /// vectored write fails with it without writing.
    #[test]
    fn a_rejection_flushed_before_the_first_write_fails_that_write() {
        use rustls::AlertDescription::CertificateRequired;
        let mut io = UntilWritten::new(ScriptedIo {
            flushes: [Err(rejection(CertificateRequired))].into(),
            ..ScriptedIo::default()
        });
        assert!(matches!(flush(&mut io), Poll::Ready(Ok(()))));
        let err = failed_with(write_vectored(&mut io, b"GET"));
        assert_eq!(alert_of(&err), Some(CertificateRequired), "{err:?}");
        assert!(io.io.written.is_empty());
    }

    /// After the first write, a rejection reaches the caller as it came.
    #[test]
    fn a_rejection_after_the_first_write_passes_through() {
        use rustls::AlertDescription::CertificateRequired;
        let mut io = UntilWritten::new(ScriptedIo {
            reads: [Err(rejection(CertificateRequired))].into(),
            flushes: [Err(rejection(CertificateRequired))].into(),
            ..ScriptedIo::default()
        });
        assert!(matches!(write(&mut io, b"GET"), Poll::Ready(Ok(3))));
        for polled in [read(&mut io), flush(&mut io)] {
            match polled {
                Poll::Ready(Err(err)) => {
                    assert_eq!(alert_of(&err), Some(CertificateRequired), "{err:?}");
                }
                other => panic!("expected the rejection, got {other:?}"),
            }
        }
    }

    /// Before the first write, an error that is not a rejection, such as a
    /// reset or a malformed-message alert, reaches the caller as it came.
    #[test]
    fn an_error_that_is_not_a_rejection_passes_through() {
        let errors = || {
            [
                io::Error::from(io::ErrorKind::ConnectionReset),
                rejection(rustls::AlertDescription::DecodeError),
            ]
        };
        for (from_read, from_flush) in errors().into_iter().zip(errors()) {
            let shown = from_read.to_string();
            let mut io = UntilWritten::new(ScriptedIo {
                reads: [Err(from_read)].into(),
                flushes: [Err(from_flush)].into(),
                ..ScriptedIo::default()
            });
            for polled in [read(&mut io), flush(&mut io)] {
                match polled {
                    Poll::Ready(Err(err)) => assert_eq!(err.to_string(), shown),
                    other => panic!("expected {shown}, got {other:?}"),
                }
            }
        }
    }

    /// The connector wraps each connection it makes and waits as the inner
    /// connector does, and the connection reports and shuts down as its
    /// inner one does.
    #[test]
    fn the_wrappers_pass_the_rest_through() {
        use hyper::rt::Write as _;
        use tower_service::Service as _;

        struct ScriptedConnector {
            ready: bool,
        }

        impl tower_service::Service<hyper::Uri> for ScriptedConnector {
            type Response = ScriptedIo;
            type Error = io::Error;
            type Future = std::future::Ready<io::Result<ScriptedIo>>;

            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                if self.ready {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            }

            fn call(&mut self, _: hyper::Uri) -> Self::Future {
                std::future::ready(Ok(ScriptedIo {
                    proxied: true,
                    ..ScriptedIo::default()
                }))
            }
        }

        let mut cx = Context::from_waker(std::task::Waker::noop());
        for ready in [true, false] {
            let mut connector = HoldRejection(ScriptedConnector { ready });
            assert_eq!(connector.poll_ready(&mut cx).is_ready(), ready);
        }
        let mut connecting = HoldRejection(ScriptedConnector { ready: true })
            .call(hyper::Uri::from_static("https://replica"));
        let Poll::Ready(Ok(mut io)) = connecting.as_mut().poll(&mut cx) else {
            panic!("the scripted connector answers at once");
        };
        assert!(io.connected().is_proxied());
        assert!(!io.io.shut);
        assert!(matches!(
            Pin::new(&mut io).poll_shutdown(&mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(io.io.shut);
        for vectored in [true, false] {
            let io = UntilWritten::new(ScriptedIo {
                vectored,
                proxied: !vectored,
                ..ScriptedIo::default()
            });
            assert_eq!(io.is_write_vectored(), vectored);
            assert_eq!(io.connected().is_proxied(), !vectored);
        }
    }
}
