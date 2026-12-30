//! Test doubles for the SDK client's edges: an SQS endpoint that answers
//! every call in process, and a credentials provider whose loads follow a
//! script.

use crate::config::SqsFeedConfig;
use crate::credentials::SharedLoad;
use crate::queue::{BoxFuture, SdkQueue};
use aws_credential_types::provider::{self, ProvideCredentials, SharedCredentialsProvider};
use aws_credential_types::{Credentials, StaticStabilityEligible};
use aws_sdk_sqs::config::SharedHttpClient;
use aws_smithy_runtime_api::client::http::{
    HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_types::sdk_config::TimeSource;
use spate_core::clock::tokio::{Clock as _, SystemClock as IoSystemClock};
use spate_core::clock::{Clock as _, SystemClock};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::watch;

/// The requests the stub answered, by kind.
#[derive(Debug, Default)]
pub(crate) struct Answered {
    pub(crate) extended: AtomicUsize,
    pub(crate) deleted: AtomicUsize,
}

/// A client whose every request `answer` handles in process. Paused tokio
/// time moves past a reply still crossing a socket, so a test that pauses
/// time answers through this.
pub(crate) fn in_process(
    answer: impl Fn(HttpRequest) -> HttpConnectorFuture + Send + Sync + 'static,
) -> SharedHttpClient {
    let connector = SharedHttpConnector::new(InProcess(Box::new(answer)));
    http_client_fn(move |_, _| connector.clone())
}

struct InProcess(Box<dyn Fn(HttpRequest) -> HttpConnectorFuture + Send + Sync>);

impl std::fmt::Debug for InProcess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InProcess")
    }
}

impl HttpConnector for InProcess {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        (self.0)(request)
    }
}

/// A JSON reply with `status` and `body`, and `headers` besides its
/// content type.
pub(crate) fn reply(
    status: u16,
    headers: &[(&'static str, &'static str)],
    body: String,
) -> HttpConnectorFuture {
    let mut response = HttpResponse::new(status.try_into().unwrap(), body.into());
    response
        .headers_mut()
        .insert("content-type", "application/x-amz-json-1.0");
    for (name, value) in headers {
        response.headers_mut().insert(*name, *value);
    }
    HttpConnectorFuture::ready(Ok(response))
}

/// An SQS endpoint: one message on the first receive and none after, and
/// every visibility change and delete accepted.
pub(crate) fn sqs_stub() -> (SharedHttpClient, Arc<Answered>) {
    let answered = Arc::new(Answered::default());
    let counts = Arc::clone(&answered);
    let received = AtomicUsize::new(0);
    let http = in_process(move |request| {
        let target = request
            .headers()
            .get("x-amz-target")
            .unwrap_or_default()
            .to_lowercase();
        let body: serde_json::Value = request
            .body()
            .bytes()
            .and_then(|b| serde_json::from_slice(b).ok())
            .unwrap_or(serde_json::Value::Null);
        let all_accepted = || {
            let ids: Vec<_> = body["Entries"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|e| serde_json::json!({"Id": e["Id"]}))
                .collect();
            serde_json::json!({"Successful": ids, "Failed": []}).to_string()
        };
        let body = match target.as_str() {
            "amazonsqs.receivemessage" => {
                if received.fetch_add(1, Ordering::SeqCst) == 0 {
                    r#"{"Messages":[{"MessageId":"m0","ReceiptHandle":"h0","Body":"b","Attributes":{"ApproximateReceiveCount":"1"}}]}"#.to_owned()
                } else {
                    r#"{"Messages":[]}"#.to_owned()
                }
            }
            "amazonsqs.changemessagevisibilitybatch" => {
                counts.extended.fetch_add(1, Ordering::SeqCst);
                all_accepted()
            }
            "amazonsqs.deletemessagebatch" => {
                counts.deleted.fetch_add(1, Ordering::SeqCst);
                all_accepted()
            }
            _ => "{}".to_owned(),
        };
        reply(200, &[], body)
    });
    (http, answered)
}

/// One load: given its index, the future the provider returns.
type Script = dyn Fn(usize) -> BoxFuture<'static, provider::Result> + Send + Sync;

/// A credentials provider whose `n`th load runs `script(n)`, counting the
/// loads it starts and finishes.
pub(crate) struct ScriptedCredentials {
    script: Box<Script>,
    started: watch::Sender<usize>,
    finished: watch::Sender<usize>,
}

impl ScriptedCredentials {
    pub(crate) fn new(
        script: impl Fn(usize) -> BoxFuture<'static, provider::Result> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            script: Box::new(script),
            started: watch::Sender::new(0),
            finished: watch::Sender::new(0),
        })
    }

    /// The first load answers at once with keys already inside the SDK's
    /// refresh buffer, so the next call loads again; each later load
    /// takes `slow` on tokio time and answers with keys that never expire.
    pub(crate) fn slow_reloads(slow: Duration) -> Arc<Self> {
        Self::new(move |n| {
            Box::pin(async move {
                if n == 0 {
                    return Ok(stale_keys());
                }
                tokio::time::sleep(slow).await;
                Ok(keys(None))
            })
        })
    }

    pub(crate) fn provider(self: &Arc<Self>) -> SharedCredentialsProvider {
        SharedCredentialsProvider::from(Arc::clone(self) as Arc<dyn ProvideCredentials>)
    }

    pub(crate) fn started(&self) -> usize {
        *self.started.borrow()
    }

    pub(crate) fn finished(&self) -> usize {
        *self.finished.borrow()
    }

    /// Waits until `n` loads have finished, for ten minutes of tokio time.
    pub(crate) async fn until_finished(&self, n: usize) {
        let mut seen = self.finished.subscribe();
        tokio::time::timeout(Duration::from_secs(600), seen.wait_for(|s| *s >= n))
            .await
            .unwrap_or_else(|_| panic!("{n} loads never finished"))
            .unwrap();
    }
}

impl std::fmt::Debug for ScriptedCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptedCredentials")
            .finish_non_exhaustive()
    }
}

impl ProvideCredentials for ScriptedCredentials {
    fn provide_credentials<'a>(&'a self) -> provider::future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        let mut n = 0;
        self.started.send_modify(|s| {
            n = *s;
            *s += 1;
        });
        let load = (self.script)(n);
        provider::future::ProvideCredentials::new(async move {
            let result = load.await;
            self.finished.send_modify(|f| *f += 1);
            result
        })
    }
}

/// Keys with `expiry`, whose secret and token tests look for in output.
pub(crate) fn keys(expiry: Option<SystemTime>) -> Credentials {
    Credentials::new(
        "AKIDSCRIPTED",
        "s3cr3t",
        Some("t0k3n".to_owned()),
        expiry,
        "scripted",
    )
}

/// Keys that expire 5 s from now on [`test_wall`], inside the SDK's refresh
/// buffer.
pub(crate) fn stale_keys() -> Credentials {
    keys(Some(test_wall() + Duration::from_secs(5)))
}

/// Issues credentials as AWS's own services do, numbered from 0 and marked
/// for the SDK to refresh early, and answers SQS calls by the key that
/// signed them.
#[derive(Debug, Default)]
pub(crate) struct Issuer {
    expiries: Mutex<Vec<SystemTime>>,
    /// SQS rejects the keys numbered below this.
    pub(crate) rejected: AtomicUsize,
    /// The requests signed with a key past its expiry.
    pub(crate) signed_expired: AtomicUsize,
}

impl Issuer {
    /// The next credentials, expiring in `life`.
    pub(crate) fn issue(&self, life: Duration) -> Credentials {
        let expiry = test_wall() + life;
        let mut expiries = self.expiries.lock().unwrap();
        let id = format!("AKID{}", expiries.len());
        expiries.push(expiry);
        let mut credentials = Credentials::new(id, "s", None, Some(expiry), "issued");
        credentials.set_property(StaticStabilityEligible::default());
        credentials
    }

    /// An SQS endpoint that answers `ExpiredToken` to a key that is expired
    /// or rejected, and accepts every other call.
    pub(crate) fn sqs(self: &Arc<Self>) -> SharedHttpClient {
        let issuer = Arc::clone(self);
        in_process(move |request| {
            let auth = request.headers().get("authorization").unwrap_or_default();
            let n: usize = auth
                .split_once("Credential=AKID")
                .and_then(|(_, rest)| rest.split('/').next())
                .and_then(|n| n.parse().ok())
                .expect("a request signed with an issued key");
            let expired = issuer.expiries.lock().unwrap()[n] <= test_wall();
            if expired {
                issuer.signed_expired.fetch_add(1, Ordering::SeqCst);
            }
            if expired || n < issuer.rejected.load(Ordering::SeqCst) {
                let body = r#"{"__type":"ExpiredToken","message":"expired"}"#;
                return reply(403, &[], body.to_owned());
            }
            reply(200, &[], r#"{"Successful":[],"Failed":[]}"#.to_owned())
        })
    }
}

/// A wall clock that moves with tokio time, paused or not, as the clients of
/// [`queue_with`] read it.
pub(crate) fn test_wall() -> SystemTime {
    static START: LazyLock<std::time::Instant> = LazyLock::new(|| SystemClock.now());
    let start = tokio::time::Instant::from_std(*START);
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000) + (IoSystemClock.now() - start)
}

/// [`test_wall`] as the SDK takes a clock.
#[derive(Debug)]
struct TestWall;

impl TimeSource for TestWall {
    fn now(&self) -> SystemTime {
        test_wall()
    }
}

/// A system trust store of one test CA. A client built over it does not read
/// the machine's store, which can fail to load on a busy macOS machine.
pub(crate) fn system_roots() -> spate_core::tls::SystemRoots {
    spate_core::tls::SystemRoots::from_certs(vec![spate_test_support::TestCa::new("system").der()])
}

/// An [`SdkQueue`] over `http` that loads through `credentials`, at
/// `visibility`, on [`test_wall`].
pub(crate) async fn queue_with(
    http: SharedHttpClient,
    visibility: Duration,
    credentials: SharedCredentialsProvider,
) -> (SdkQueue, SqsFeedConfig) {
    let endpoint = "http://sqs.test";
    let mut config = SqsFeedConfig::new(format!("{endpoint}/000000000000/jobs"));
    config.visibility = visibility;
    let mut store = crate::SqsStoreConfig::new();
    store.region = Some("eu-west-2".to_owned());
    store.endpoint = Some(endpoint.to_owned());
    let step = std::sync::Mutex::new("starting");
    let mut queue = crate::client::sdk_queue_with(
        &config,
        &store,
        &spate_core::config::SectionPath::unplaced("sqs"),
        Some(credentials.clone()),
        &step,
        system_roots,
    )
    .await
    .unwrap();
    let load = SharedLoad::with_clock(credentials, test_wall);
    queue.client = aws_sdk_sqs::Client::from_conf(
        queue
            .client
            .config()
            .to_builder()
            .http_client(http)
            .time_source(TestWall)
            .credentials_provider(load)
            .build(),
    );
    (queue, config)
}

/// A request an [`aws_server`] or [`imds_server`] received: its head and its body, as text.
#[derive(Clone, Debug)]
pub(crate) struct Received {
    pub(crate) head: String,
    pub(crate) body: String,
}

impl Received {
    /// Whether the request is STS `AssumeRole`.
    pub(crate) fn is_assume_role(&self) -> bool {
        self.body.contains("Action=AssumeRole")
    }

    /// Whether the request is SSO `GetRoleCredentials`.
    pub(crate) fn is_sso_role(&self) -> bool {
        self.head.starts_with("GET /federation/credentials")
    }

    /// Whether the request is an SSO OIDC `CreateToken`, such as a token
    /// refresh.
    pub(crate) fn is_sso_token(&self) -> bool {
        self.head.starts_with("POST /token")
    }

    /// The SigV4 credential the request was signed with:
    /// `<key id>/<date>/<region>/<service>/aws4_request`.
    pub(crate) fn credential(&self) -> &str {
        self.head
            .split_once("Credential=")
            .and_then(|(_, rest)| rest.split(',').next())
            .unwrap_or_default()
    }
}

/// The access key id and session token an [`aws_server`] grants for a role.
pub(crate) const ROLE_KEY: &str = "ASIAROLEKEY";
pub(crate) const ROLE_TOKEN: &str = "ROLESESSIONTOKEN";

/// The SSO access token an [`aws_server`] answers as revoked.
pub(crate) const REVOKED_SSO_TOKEN: &str = "REVOKEDSSOTOKEN";

/// The requests a server received, in order.
pub(crate) type Seen = Arc<std::sync::Mutex<Vec<Received>>>;

/// A local HTTP server that answers STS `AssumeRole` with [`ROLE_KEY`] and
/// [`ROLE_TOKEN`], or with 403 `AccessDenied` when `refuse` is set. It
/// answers SSO `GetRoleCredentials` with 401 `UnauthorizedException` for
/// [`REVOKED_SSO_TOKEN`] and 403 `ForbiddenException` for any other token,
/// an SSO OIDC `CreateToken` with 500, and any other request with an empty
/// SQS reply. It records every request.
pub(crate) fn aws_server(refuse: bool) -> (std::net::SocketAddr, Seen) {
    let seen = Seen::default();
    let recorded = Arc::clone(&seen);
    let addr = spate_test_support::serve_each(move |tcp| serve_aws(tcp, refuse, &recorded));
    (addr, seen)
}

/// [`aws_server`] over TLS with `config`, granting every role.
pub(crate) fn aws_server_tls(config: Arc<rustls::ServerConfig>) -> (std::net::SocketAddr, Seen) {
    let seen = Seen::default();
    let recorded = Arc::clone(&seen);
    let addr = spate_test_support::serve_each(move |tcp| {
        if let Ok(conn) = rustls::ServerConnection::new(Arc::clone(&config)) {
            serve_aws(rustls::StreamOwned::new(conn, tcp), false, &recorded);
        }
    });
    (addr, seen)
}

/// Answers each request on `stream` until the client closes it.
fn serve_aws(stream: impl std::io::Read + std::io::Write, refuse: bool, seen: &Seen) {
    const ASSUMED: &str = "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
        <AssumeRoleResult><Credentials><AccessKeyId>ASIAROLEKEY</AccessKeyId>\
        <SecretAccessKey>rolesecret</SecretAccessKey><SessionToken>ROLESESSIONTOKEN</SessionToken>\
        <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser>\
        <AssumedRoleId>AROAEXAMPLE:spate</AssumedRoleId>\
        <Arn>arn:aws:sts::111122223333:assumed-role/reader/spate</Arn></AssumedRoleUser>\
        </AssumeRoleResult><ResponseMetadata><RequestId>r</RequestId></ResponseMetadata>\
        </AssumeRoleResponse>";
    const REFUSED: &str = "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
        <Error><Type>Sender</Type><Code>AccessDenied</Code>\
        <Message>not authorized to perform sts:AssumeRole</Message></Error>\
        <RequestId>r</RequestId></ErrorResponse>";
    // SSO is restJson1, so the error code travels in a body field.
    const SSO_FORBIDDEN: &str = r#"{"__type":"ForbiddenException","message":"No access"}"#;
    const SSO_EXPIRED: &str =
        r#"{"__type":"UnauthorizedException","message":"Session token not found or invalid"}"#;
    serve_requests(stream, seen, |received| {
        let (status, content_type, reply) = if received.is_assume_role() {
            if refuse {
                ("403 Forbidden", "text/xml", REFUSED)
            } else {
                ("200 OK", "text/xml", ASSUMED)
            }
        } else if received.is_sso_role() {
            if received.head.contains(REVOKED_SSO_TOKEN) {
                ("401 Unauthorized", "application/json", SSO_EXPIRED)
            } else {
                ("403 Forbidden", "application/json", SSO_FORBIDDEN)
            }
        } else if received.is_sso_token() {
            ("500 Internal Server Error", "application/json", "{}")
        } else {
            ("200 OK", "application/x-amz-json-1.0", "{}")
        };
        response(status, content_type, "", reply)
    });
}

/// The instance metadata path that lists the instance's role, and the role
/// an [`imds_server`] names there.
pub(crate) const IMDS_ROLES: &str = "/latest/meta-data/iam/security-credentials/";
pub(crate) const IMDS_ROLE: &str = "reader";

/// A local instance metadata server. It answers the session token request
/// with `token`, the role list at [`IMDS_ROLES`] with `list`, naming
/// [`IMDS_ROLE`], and that role's credentials with `read`, the body of each
/// answer other than a 200 being a refusal. It records every request.
pub(crate) fn imds_server(token: u16, list: u16, read: u16) -> (std::net::SocketAddr, Seen) {
    let seen = Seen::default();
    let recorded = Arc::clone(&seen);
    let addr = spate_test_support::serve_each(move |tcp| {
        serve_requests(tcp, &recorded, |received| {
            let path = received.head.split_whitespace().nth(1).unwrap_or_default();
            let (status, headers, body) = if received.head.starts_with("PUT /latest/api/token ") {
                (
                    token,
                    "x-aws-ec2-metadata-token-ttl-seconds: 21600\r\n",
                    "TOKEN",
                )
            } else if path == IMDS_ROLES {
                (list, "", IMDS_ROLE)
            } else if path == format!("{IMDS_ROLES}{IMDS_ROLE}") {
                (read, "", "{}")
            } else {
                (404, "", "")
            };
            let body = if status == 200 { body } else { "refused" };
            response(&format!("{status} Stub"), "text/plain", headers, body)
        });
    });
    (addr, seen)
}

/// An HTTP/1.1 response with `status`, `content_type`, the header lines
/// `headers` (each ending `\r\n`) and `body`.
fn response(status: &str, content_type: &str, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\n{headers}content-length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// Reads each request on `stream` until the client closes it, records it in
/// `seen`, and writes the response `answer` gives for it.
fn serve_requests(
    stream: impl std::io::Read + std::io::Write,
    seen: &Seen,
    answer: impl Fn(&Received) -> String,
) {
    use std::io::{BufRead as _, Read as _};
    let mut reader = std::io::BufReader::new(stream);
    loop {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) if line == "\r\n" => break,
                Ok(_) => head.push_str(&line),
            }
        }
        let length = head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse().ok())
            .unwrap_or(0);
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        let received = Received {
            head,
            body: String::from_utf8_lossy(&body).into_owned(),
        };
        let out = answer(&received);
        seen.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(received);
        let stream = reader.get_mut();
        if stream
            .write_all(out.as_bytes())
            .and_then(|()| stream.flush())
            .is_err()
        {
            return;
        }
    }
}

/// The environment variables the AWS SDK reads credentials, a region, a
/// profile or an endpoint from.
const AWS_ENV: &[&str] = &[
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_ROLE_ARN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_SQS",
    "AWS_ENDPOINT_URL_STS",
    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
    "AWS_EC2_METADATA_V1_DISABLED",
];

/// `child` with no AWS setting in its environment but the shared config
/// file `config`, the environment keys `AKIDENV`, and instance metadata
/// off.
pub(crate) fn aws_child<'c>(
    child: &'c mut std::process::Command,
    config: &std::path::Path,
) -> &'c mut std::process::Command {
    for name in AWS_ENV {
        child.env_remove(name);
    }
    child
        .env("AWS_CONFIG_FILE", config)
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            config.with_extension("missing"),
        )
        .env("AWS_ACCESS_KEY_ID", "AKIDENV")
        .env("AWS_SECRET_ACCESS_KEY", "envsecret")
        .env("AWS_EC2_METADATA_DISABLED", "true")
}
