use super::*;
use spate_core::clock::TestClock;
use spate_core::error::ConnectErrorKind;
use std::sync::mpsc;

/// A store calling the server at `addr` over plain HTTP in `eu-west-2`.
fn store_calling(addr: std::net::SocketAddr) -> SqsStoreConfig {
    let mut store = SqsStoreConfig::new();
    store.region = Some("eu-west-2".to_owned());
    store.endpoint = Some(format!("http://{addr}"));
    store
}

/// Work that sets its step to `on` when first polled, then never ends.
async fn hangs_on(step: Arc<Mutex<&'static str>>, on: &'static str) -> Result<(), ConnectError> {
    *step.lock().unwrap() = on;
    std::future::pending().await
}

/// [`bounded`] over the work `work` builds, run through `io`'s `block_on` on
/// a thread of its own, on a frozen clock.
struct BoundRun {
    step: Arc<Mutex<&'static str>>,
    clock: Arc<TestClock>,
    done: mpsc::Receiver<Result<(), ConnectError>>,
}

impl BoundRun {
    fn start<W>(
        io: tokio::runtime::Handle,
        work: impl FnOnce(Arc<Mutex<&'static str>>) -> W + Send + 'static,
    ) -> BoundRun
    where
        W: Future<Output = Result<(), ConnectError>>,
    {
        let step = Arc::new(Mutex::new("starting"));
        let clock = TestClock::frozen();
        let (tx, done) = mpsc::channel();
        let running = Arc::clone(&step);
        let given = SyncClock::new(Arc::clone(&clock) as _);
        std::thread::spawn(move || {
            let work = work(Arc::clone(&running));
            let _ = tx.send(io.block_on(bounded(&running, given, work)));
        });
        BoundRun { step, clock, done }
    }

    /// Wait until the work is on `step`, move the clock to the bound, and
    /// return the verdict.
    fn fire_on(self, step: &str) -> Result<(), ConnectError> {
        spate_test::wait_until(spate_test::HANG, step, || {
            *self.step.lock().unwrap() == step
        });
        self.clock.advance(CONNECT_BOUND);
        self.done
            .recv_timeout(spate_test::HANG)
            .expect("the bound did not fire")
    }
}

fn bound_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// Pins the 30 s bound on connecting, timed on the clock it is given, and
/// that its error names the step under way.
#[test]
fn connecting_is_bounded_at_30_seconds_and_names_its_step() {
    let io = bound_runtime();
    let run = BoundRun::start(io.handle().clone(), |step| {
        hangs_on(step, "reading the queue's ARN")
    });
    match run.fire_on("reading the queue's ARN") {
        Err(e) if e.kind() == ConnectErrorKind::Unavailable => {
            let message = e.reason().to_owned();
            assert_eq!(
                message,
                "connecting took longer than 30s, while reading the queue's ARN"
            )
        }
        other => panic!("expected unavailable, got {other:?}"),
    }
}

/// Pins that the connect bound fires through `Handle::block_on` on a
/// current-thread runtime, which drives no timer there, on a runtime with
/// timers disabled, and on one that has shut down. Regression for #1218.
#[test]
fn the_connect_bound_fires_on_any_runtime() {
    let current = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let untimed = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let stopped = bound_runtime().handle().clone();
    for (name, io) in [
        ("current-thread", current.handle().clone()),
        ("timers disabled", untimed.handle().clone()),
        ("shut down", stopped),
    ] {
        let run = BoundRun::start(io, |step| hangs_on(step, "reading the queue's ARN"));
        match run.fire_on("reading the queue's ARN") {
            Err(e) if e.kind() == ConnectErrorKind::Unavailable => {
                let message = e.reason().to_owned();
                assert!(
                    message.ends_with("while reading the queue's ARN"),
                    "{name}: {message}"
                )
            }
            other => panic!("{name}: expected unavailable, got {other:?}"),
        }
    }
}

/// Answers every read of a queue with a redrive policy, except a read of the
/// queue at `url`, which never answers.
#[derive(Debug)]
struct Hangs {
    url: &'static str,
}

impl startup::QueueAttributes for Hangs {
    fn attributes<'a>(
        &'a self,
        queue_url: &'a str,
        _names: &'static [&'static str],
    ) -> BoxFuture<'a, Result<FastMap<String, String>, CallError>> {
        let hang = queue_url == self.url;
        Box::pin(async move {
            if hang {
                std::future::pending::<()>().await;
            }
            Ok(FastMap::from_iter([
                (
                    "QueueArn".to_owned(),
                    "arn:aws:sqs:x:000000000000:jobs".to_owned(),
                ),
                (
                    "RedrivePolicy".to_owned(),
                    r#"{"deadLetterTargetArn":"arn:aws:sqs:x:000000000000:jobs-dlq","maxReceiveCount":5}"#
                        .to_owned(),
                ),
            ]))
        })
    }
}

/// Pins that `connect` times its bound on the clock it is given: against an
/// endpoint that accepts connections and never answers, through a
/// current-thread handle, it ends once that clock passes the bound.
/// Regression for #1218.
#[test]
fn connect_ends_at_the_bound_on_the_clock_it_is_given() {
    let addr = spate_test_support::silent_server();
    let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
    let store = store_calling(addr);
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let clock = TestClock::frozen();
    let given = SyncClock::new(Arc::clone(&clock) as _);
    let handle = io.handle().clone();
    let (tx, done) = mpsc::channel();
    std::thread::spawn(move || {
        let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
        let _ = tx.send(
            SqsFeed::connect_with(
                config,
                &store,
                &SectionPath::unplaced("sqs"),
                &handle,
                Some(aws_sdk_sqs::config::SharedCredentialsProvider::new(
                    credentials,
                )),
                given,
            )
            .map(drop),
        );
    });
    // The bound reads its deadline when `connect` starts it, which this
    // thread cannot see, so each pass moves the clock by a whole bound.
    let mut got = None;
    spate_test::wait_until(spate_test::HANG, "connect ends", || {
        clock.advance(CONNECT_BOUND);
        got = done.recv_timeout(Duration::from_millis(100)).ok();
        got.is_some()
    });
    match got {
        Some(Err(e)) if e.kind() == ConnectErrorKind::Unavailable => {
            let message = e.reason().to_owned();
            assert!(
                message.starts_with("connecting took longer than 30s, while "),
                "{message}"
            )
        }
        other => panic!("expected unavailable, got {other:?}"),
    }
}

/// Pins that `connect` checks the config it is given before any request: a
/// 2 s visibility is refused as a config error, where a connect that skipped
/// the check would reach the silent endpoint and end at the bound.
#[test]
fn connect_refuses_a_config_validate_refuses() {
    let addr = spate_test_support::silent_server();
    let mut config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
    config.visibility = Duration::from_secs(2);
    let store = store_calling(addr);
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let clock = TestClock::frozen();
    let given = SyncClock::new(Arc::clone(&clock) as _);
    let handle = io.handle().clone();
    let (tx, done) = mpsc::channel();
    std::thread::spawn(move || {
        let credentials = aws_sdk_sqs::config::Credentials::new("x", "x", None, None, "test");
        let _ = tx.send(
            SqsFeed::connect_with(
                config,
                &store,
                &SectionPath::unplaced("sqs"),
                &handle,
                Some(aws_sdk_sqs::config::SharedCredentialsProvider::new(
                    credentials,
                )),
                given,
            )
            .map(drop),
        );
    });
    // A connect that reaches the endpoint reads its deadline on a thread this
    // one cannot see, so each pass moves the clock by a whole bound.
    let mut got = None;
    spate_test::wait_until(spate_test::HANG, "connect ends", || {
        clock.advance(CONNECT_BOUND);
        got = done.recv_timeout(Duration::from_millis(100)).ok();
        got.is_some()
    });
    match got {
        Some(Err(e)) if e.kind() == ConnectErrorKind::Config => {
            let message = e.to_string();
            assert!(message.contains("feed.sqs.visibility"), "{message}");
        }
        other => panic!("expected a config error, got {other:?}"),
    }
}

/// Pins that `connect` and `connect_with_static_credentials` check the store
/// they are given before any request: a `tls.root_ca` beside an `http://`
/// endpoint is refused at `sqs.tls.root_ca` by its rule. Without the check,
/// the missing file would be read and refused with another text.
#[test]
fn connect_refuses_a_store_validate_refuses() {
    let addr = spate_test_support::silent_server();
    let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
    let mut store = store_calling(addr);
    store.tls.root_ca = Some("/nonexistent/ca.pem".into());
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let want = "sqs.tls.root_ca: is set, but `endpoint` is not https:// and no `role_arn` is set";
    for (path, got) in [
        (
            "connect",
            SqsFeed::connect(config.clone(), store.clone(), io.handle()).map(drop),
        ),
        (
            "connect_with_static_credentials",
            SqsFeed::connect_with_static_credentials(config, store, io.handle(), "x", "x")
                .map(drop),
        ),
    ] {
        match got {
            Err(e) if e.kind() == ConnectErrorKind::Config => {
                assert_eq!(e.to_string(), want, "{path}");
            }
            other => panic!("{path}: expected a config error, got {other:?}"),
        }
    }
}

/// Pins that STS refusing the store's `role_arn` fails connect as Refused,
/// with STS's code in the error.
#[test]
fn a_refused_role_fails_connect_as_refused() {
    const NAME: &str = "feed::tests::connect::a_refused_role_fails_connect_as_refused";
    const CHILD: &str = "SPATE_SQS_TEST_REFUSED_ROLE";
    if let Some(addr) = std::env::var_os(CHILD) {
        let addr: std::net::SocketAddr = addr.into_string().unwrap().parse().unwrap();
        let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
        let mut store = store_calling(addr);
        store.role_arn = Some("arn:aws:iam::111122223333:role/reader".to_owned());
        let io = bound_runtime();
        match SqsFeed::connect(config, store, io.handle()) {
            Err(e) if e.kind() == ConnectErrorKind::Refused => {
                let shown = chain(&e);
                assert!(shown.contains("AccessDenied"), "{shown}");
            }
            other => panic!("expected refused, got {other:?}"),
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let (addr, seen) = crate::test_stub::aws_server(true);
    spate_test_support::run_in_child(NAME, |child| {
        crate::test_stub::aws_child(child, &dir.path().join("missing"))
            .env("AWS_ENDPOINT_URL", format!("http://{addr}"))
            .env(CHILD, addr.to_string())
    });
    let seen = seen.lock().unwrap();
    assert!(
        !seen.is_empty() && seen.iter().all(crate::test_stub::Received::is_assume_role),
        "{seen:?}"
    );
}

/// Pins that SSO refusing a profile's role with a 403 fails connect as
/// Refused, and that a revoked login, which SSO answers with a 401, and an
/// ended login fail it as Unavailable. The ended login's expired token still
/// holds a refresh token, so the token provider tries the refresh first, and
/// never sends the expired token.
#[test]
fn an_sso_403_fails_connect_as_refused_and_its_401_as_unavailable() {
    const NAME: &str =
        "feed::tests::connect::an_sso_403_fails_connect_as_refused_and_its_401_as_unavailable";
    const CHILD: &str = "SPATE_SQS_TEST_SSO_REFUSAL";
    if let Some(addr) = std::env::var_os(CHILD) {
        let addr: std::net::SocketAddr = addr.into_string().unwrap().parse().unwrap();
        for (profile, kind, code) in [
            (
                "unassigned",
                ConnectErrorKind::Refused,
                "ForbiddenException",
            ),
            (
                "revoked",
                ConnectErrorKind::Unavailable,
                "UnauthorizedException",
            ),
            (
                "ended",
                ConnectErrorKind::Unavailable,
                "the SSO token has expired",
            ),
        ] {
            let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
            let mut store = store_calling(addr);
            store.profile = Some(profile.to_owned());
            let io = bound_runtime();
            match SqsFeed::connect(config, store, io.handle()) {
                Err(e) if e.kind() == kind => {
                    let shown = chain(&e);
                    assert!(shown.contains(code), "{profile}: {shown}");
                }
                other => panic!("{profile}: expected {kind:?}, got {other:?}"),
            }
        }
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let cache = home.path().join(".aws/sso/cache");
    std::fs::create_dir_all(&cache).unwrap();
    // The token provider reads `<sha1 of the session name>.json`.
    for (sha1, token) in [
        (
            // "unassigned"
            "391d68d5787f3fe64188dc696aea72ff887456f6",
            r#"{"accessToken":"live","expiresAt":"2099-01-01T00:00:00Z"}"#.to_owned(),
        ),
        (
            // "revoked"
            "8375cdf2758cf48c9c9ab140326bdaef30f59406",
            format!(
                r#"{{"accessToken":"{}","expiresAt":"2099-01-01T00:00:00Z"}}"#,
                crate::test_stub::REVOKED_SSO_TOKEN
            ),
        ),
        (
            // "ended"
            "ba92ed73c97b30bcc4639724ab6aa8ae87f92601",
            r#"{"accessToken":"ENDEDTOKEN","expiresAt":"2020-01-01T00:00:00Z","clientId":"c","clientSecret":"s","refreshToken":"r","registrationExpiresAt":"2099-01-01T00:00:00Z"}"#
                .to_owned(),
        ),
    ] {
        std::fs::write(cache.join(format!("{sha1}.json")), token).unwrap();
    }
    let mut profiles = String::new();
    for name in ["unassigned", "revoked", "ended"] {
        profiles.push_str(&format!(
            "[profile {name}]\nsso_session = {name}\nsso_account_id = 111122223333\n\
             sso_role_name = reader\n[sso-session {name}]\n\
             sso_start_url = https://example.awsapps.com/start\nsso_region = eu-west-2\n"
        ));
    }
    let config = home.path().join("config");
    std::fs::write(&config, profiles).unwrap();
    let (addr, seen) = crate::test_stub::aws_server(false);
    spate_test_support::run_in_child(NAME, |child| {
        crate::test_stub::aws_child(child, &config)
            .env("HOME", home.path())
            .env("AWS_ENDPOINT_URL", format!("http://{addr}"))
            .env(CHILD, addr.to_string())
    });
    let seen = seen.lock().unwrap();
    assert!(
        seen.iter().all(|r| r.is_sso_role() || r.is_sso_token()),
        "{seen:?}"
    );
    assert!(
        seen.iter().any(crate::test_stub::Received::is_sso_token),
        "no token refresh: {seen:?}"
    );
    assert!(
        !seen.iter().any(|r| r.head.contains("ENDEDTOKEN")),
        "the expired token was sent: {seen:?}"
    );
}

/// Pins that instance metadata answering 403, to the session token request,
/// the role list or the role's credentials, fails connect as refused, and
/// that its 401, a 404 for the credentials, a 400 for the token and a
/// credentials answer with no status fail it as unavailable. Each case's
/// error carries the answer it got.
#[test]
fn an_imds_403_fails_connect_as_refused_and_its_401_as_unavailable() {
    use crate::test_stub::{IMDS_ROLE, IMDS_ROLES};
    use ConnectErrorKind::{Refused, Unavailable};
    const NAME: &str =
        "feed::tests::connect::an_imds_403_fails_connect_as_refused_and_its_401_as_unavailable";
    const CHILD: &str = "SPATE_SQS_TEST_IMDS_REFUSAL";
    const TOKEN_FORBIDDEN: &str = "request forbidden: IMDS is disabled";
    const TOKEN_INVALID: &str = "invalid request parameters";
    // Name, token status, role list status, credentials status, kind, and
    // the text the error carries. A status of 0 is one the client cannot
    // parse, so the read fails with no status.
    const CASES: [(&str, u16, u16, u16, ConnectErrorKind, &str); 7] = [
        ("token 403", 403, 200, 200, Refused, TOKEN_FORBIDDEN),
        ("list 403", 200, 403, 200, Refused, "code: 403"),
        ("read 403", 200, 200, 403, Refused, "code: 403"),
        ("read 401", 200, 200, 401, Unavailable, "code: 401"),
        ("read 404", 200, 200, 404, Unavailable, "code: 404"),
        ("token 400", 400, 200, 200, Unavailable, TOKEN_INVALID),
        (
            "read unparsed",
            200,
            200,
            0,
            Unavailable,
            "invalid HTTP status-code",
        ),
    ];
    if let Some(child) = std::env::var_os(CHILD) {
        let child = child.into_string().unwrap();
        let (case, addr) = child.rsplit_once(' ').unwrap();
        let addr: std::net::SocketAddr = addr.parse().unwrap();
        let (_, _, _, _, kind, text) = CASES.iter().find(|c| c.0 == case).unwrap();
        let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
        let io = bound_runtime();
        match SqsFeed::connect(config, store_calling(addr), io.handle()) {
            Err(e) if e.kind() == *kind => {
                let shown = chain(&e);
                assert!(shown.contains(text), "{case}: {shown}");
            }
            other => panic!("{case}: expected {kind:?}, got {other:?}"),
        }
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("config");
    std::fs::write(&config, "").unwrap();
    for (case, token, list, read, _, _) in CASES {
        let (addr, seen) = crate::test_stub::imds_server(token, list, read);
        spate_test_support::run_in_child(NAME, |child| {
            crate::test_stub::aws_child(child, &config)
                .env_remove("AWS_ACCESS_KEY_ID")
                .env_remove("AWS_SECRET_ACCESS_KEY")
                .env_remove("AWS_EC2_METADATA_DISABLED")
                .env(
                    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
                    format!("http://{addr}"),
                )
                .env("HOME", home.path())
                .env(CHILD, format!("{case} {addr}"))
        });
        let read_path = format!("GET {IMDS_ROLES}{IMDS_ROLE} ");
        let reached = seen
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.head.starts_with(&read_path));
        assert_eq!(reached, token == 200 && list == 200, "{case}");
    }
}

/// A pipeline file holding `stores` and a `feed:` section with `feed`
/// under it, loaded.
fn loaded_feed(stores: &str, feed: &str) -> FeedSection {
    let cfg = spate_core::config::PipelineConfig::from_str(&format!(
        "pipeline: {{ name: demo }}\nsource: {{ memory: {{}} }}\nsink: {{ memory: {{}} }}\n\
         {stores}feed:\n{feed}"
    ))
    .expect("loads");
    cfg.feed.expect("declared")
}

/// Pins that `from_section` needs the section to name an `sqs` store, and
/// refuses at `feed.store` when it names none or one of another kind. The
/// section is read without a connection.
#[test]
fn from_section_needs_an_sqs_store() {
    let body = "  sqs: { queue_url: \"https://sqs.eu-west-2.amazonaws.com/1/q\" }\n";
    for (stores, store, want) in [
        (
            "",
            "",
            "feed.store: names no store; add `store:` naming a `sqs` store",
        ),
        (
            "stores: { exports: { s3: {} } }\n",
            "  store: exports\n",
            "feed.store: store \"exports\" is a `s3` store; this section needs a `sqs` store",
        ),
    ] {
        let section = loaded_feed(stores, &format!("{store}{body}"));
        match read_section(&section) {
            Err(e) if e.kind() == ConnectErrorKind::Config => {
                assert_eq!(e.to_string(), want);
            }
            other => panic!("expected a config error, got {other:?}"),
        }
    }
}

/// Pins that `from_section` reads the store the section names and connects
/// with that store's position, so the store's errors name its keys under
/// `stores.q.sqs`.
#[test]
fn from_section_reads_the_store_at_its_position() {
    let section = loaded_feed(
        "stores: { q: { sqs: { region: us-east-1, endpoint: \"http://127.0.0.1:1\" } } }\n",
        "  store: q\n  sqs: { queue_url: \"https://sqs.eu-west-2.amazonaws.com/1/q\" }\n",
    );
    let (config, store, at) = read_section(&section).unwrap();
    assert_eq!(config.queue_url, "https://sqs.eu-west-2.amazonaws.com/1/q");
    assert_eq!(store.region.as_deref(), Some("us-east-1"));
    assert_eq!(store.endpoint.as_deref(), Some("http://127.0.0.1:1"));
    assert_eq!(
        at.invalid("region", "x").to_string(),
        "stores.q.sqs.region: x"
    );
}

/// Pins that `from_section` connects with the store's position: a store
/// whose `tls.root_ca` names a missing file fails at
/// `stores.q.sqs.tls.root_ca` while the trust roots load, before any request.
#[test]
fn from_section_names_the_root_ca_under_the_store() {
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // A closed local port, so a connect that got past the trust roots fails
    // fast without leaving the machine.
    let section = loaded_feed(
        "stores:\n  q:\n    sqs:\n      region: eu-west-2\n      \
         endpoint: \"https://127.0.0.1:1\"\n      tls: { root_ca: /nonexistent/ca.pem }\n",
        "  store: q\n  sqs: { queue_url: \"https://127.0.0.1:1/000000000000/q\" }\n",
    );
    let err = SqsFeed::from_section(&section, io.handle())
        .map(drop)
        .expect_err("a missing root_ca fails");
    let Some(ConfigError::Component { context, .. }) = err.config_error() else {
        panic!("expected a config error, got {err}");
    };
    assert_eq!(context, "stores.q.sqs.tls.root_ca");
}

/// Pins that `connect` reports the store's keys under `sqs`: a `tls.root_ca`
/// that names a missing file fails at `sqs.tls.root_ca` while the trust roots
/// load, before any request.
#[test]
fn connect_names_the_root_ca_under_sqs() {
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut store = SqsStoreConfig::new();
    store.region = Some("eu-west-2".to_owned());
    // A closed local port, so a connect that got past the trust roots fails
    // fast without leaving the machine.
    store.endpoint = Some("https://127.0.0.1:1".to_owned());
    store.tls.root_ca = Some("/nonexistent/ca.pem".into());
    let config = SqsFeedConfig::new("https://127.0.0.1:1/000000000000/q");
    let err = SqsFeed::connect(config, store, io.handle())
        .map(drop)
        .expect_err("a missing root_ca fails");
    let Some(ConfigError::Component { context, .. }) = err.config_error() else {
        panic!("expected a config error, got {err}");
    };
    assert_eq!(context, "sqs.tls.root_ca");
}

/// Pins that the feed refuses the keys beside `sqs:` when the runtime or a
/// lister run hands it the section, with the texts `from_section` gives:
/// an `attempt_cap`, and a `settling_window` under a minute. A minute, and
/// no window, pass.
#[tokio::test]
async fn the_feed_refuses_the_section_keys_it_cannot_honor() {
    let (feed, _queue) = start(MINUTE);
    let body = format!("sqs: {{ queue_url: \"{QUEUE_URL}\" }}");
    let with = |edit: &dyn Fn(&mut FeedSection)| {
        let mut section: FeedSection = serde_yaml::from_str(&body).unwrap();
        edit(&mut section);
        section
    };
    for section in [
        with(&|s| s.attempt_cap = std::num::NonZeroU32::new(3)),
        with(&|s| s.settling_window = Some(Duration::from_secs(59))),
    ] {
        assert_eq!(
            feed.check_section(&section).unwrap_err().to_string(),
            SqsFeedConfig::from_section(&section)
                .unwrap_err()
                .to_string(),
        );
    }
    feed.check_section(&with(&|s| s.settling_window = Some(MINUTE)))
        .expect("a minute passes");
    feed.check_section(&with(&|_| {}))
        .expect("no window passes");
}

/// Pins that the connect bound names the read it was on, for the queue and
/// for its dead-letter queue.
#[test]
fn the_connect_bound_names_the_read_it_was_on() {
    let io = bound_runtime();
    for (url, step) in [
        (
            "http://h/000000000000/jobs",
            "while reading the queue's attributes",
        ),
        (
            "http://h/000000000000/jobs-dlq",
            "while reading the dead-letter queue's attributes",
        ),
    ] {
        let run = BoundRun::start(io.handle().clone(), move |current| async move {
            let queue = Hangs { url };
            startup::check(&queue, "http://h/000000000000/jobs", &current)
                .await
                .map(drop)
        });
        match run.fire_on(step.trim_start_matches("while ")) {
            Err(e) if e.kind() == ConnectErrorKind::Unavailable => {
                let message = e.reason().to_owned();
                assert!(message.ends_with(step), "{message}")
            }
            other => panic!("expected unavailable, got {other:?}"),
        }
    }
}

/// Pins that the SQS feed reports the key its `feed:` section names, which
/// the runtime checks at startup.
#[tokio::test(start_paused = true)]
async fn an_sqs_feed_reports_the_sqs_key() {
    let (feed, _queue) = start(MINUTE);
    assert_eq!(feed.component_type(), "sqs");
}

/// Pins that `connect` refuses a queue whose attribute read SQS answers
/// with a coded 400, in AWS's wire shape and ElasticMQ's. Regression for
/// #1188.
#[test]
fn an_unlisted_sender_error_refuses_connect() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let shapes = [
        (
            "x-amzn-query-error: InvalidAction;Sender",
            r#"{"__type":"com.amazon.coral.service#InvalidAction","message":"bad"}"#,
        ),
        (
            "X-Amzn-Query-Error: com.amazonaws.sqs#InvalidAction",
            r#"{"__type":"com.amazonaws.sqs#InvalidAction","message":"bad"}"#,
        ),
    ];
    for (header, body) in shapes {
        let listener = io
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        io.spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    let _ = tcp.read(&mut buf).await;
                    let reply = format!(
                        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/x-amz-json-1.0\r\n\
                         {header}\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = tcp.write_all(reply.as_bytes()).await;
                    let _ = tokio::io::copy(&mut tcp, &mut tokio::io::sink()).await;
                });
            }
        });
        let config = SqsFeedConfig::new(format!("http://{addr}/000000000000/jobs"));
        match SqsFeed::connect_with_static_credentials(
            config,
            store_calling(addr),
            io.handle(),
            "x",
            "x",
        ) {
            Err(e) if e.kind() == ConnectErrorKind::Refused => {
                let m = chain(&e);
                assert!(m.contains("InvalidAction"), "{header}: {m}")
            }
            Err(e) => panic!("{header}: {e}"),
            Ok(_) => panic!("{header}: connected"),
        }
    }
}

/// Pins the connect line: the queue and dead-letter queue ARNs cut to
/// [`REPLY_TEXT_MAX_CHARS`] characters, and the queue's visibility timeout
/// as seconds, or `unreported`.
#[test]
fn the_connect_line_cuts_both_arns_and_shows_the_timeout_in_seconds() {
    let arn = format!("arn:aws:sqs:{}:111122223333:jobs", "r".repeat(600));
    let dead_letter_arn = format!("arn:aws:sqs:{}:111122223333:jobs-dlq", "r".repeat(600));
    for (timeout, shown) in [(Some(30), "30"), (None, "unreported")] {
        let checked = startup::Checked {
            arn: arn.clone(),
            retention: Some(120),
            visibility_timeout: timeout,
            max_receive_count: 5,
            dead_letter_arn: dead_letter_arn.clone(),
            dead_letter_url: DEAD_URL.to_owned(),
            dead_letter_retention: Some(1_209_600),
            counts: startup::Counts {
                visible: 0,
                delayed: 0,
                not_visible: 0,
            },
            dead_letter_counts: startup::Counts {
                visible: 0,
                delayed: 0,
                not_visible: 0,
            },
        };
        let lines = spate_test::capture_logs(tracing::Level::INFO, || {
            log_connected(&config(MINUTE), &checked);
        });
        assert_eq!(lines.len(), 1, "{lines:?}");
        let line = &lines[0];
        assert!(line.contains("the SQS feed is connected"), "{line}");
        assert_eq!(field_of(line, "queue"), cut(&arn));
        assert_eq!(field_of(line, "dead_letter_queue"), cut(&dead_letter_arn));
        assert_eq!(field_of(line, "queue_visibility_timeout"), shown);
        assert_eq!(field_of(line, "retention_seconds"), "120");
    }
}
