// An HTTP relay in front of a server, for the tests that need to see or
// break what passes between the sink and the server.

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_LENGTH, HOST, TRANSFER_ENCODING};
use hyper::server::conn::http1;
use hyper::{Request, Response};
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::sync::{Arc, Mutex};

/// An HTTP relay in front of a server that records every insert body. Built
/// with `lose_first`, it forwards the first insert, waits for the server's
/// answer, and closes the connection without answering the client.
pub(crate) struct Proxy {
    url: String,
    inserts: Arc<Mutex<Vec<Bytes>>>,
    relay: Arc<Relay>,
    task: tokio::task::JoinHandle<()>,
}

impl Proxy {
    #[expect(
        clippy::disallowed_methods,
        reason = "the proxy's drop aborts the accept task, and each connection task ends when the test's runtime drops"
    )]
    pub(crate) async fn start(upstream: &str, lose_first: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let url = format!("http://{}", listener.local_addr().expect("the address"));
        let inserts = Arc::new(Mutex::new(Vec::new()));
        let state = Arc::new(Relay {
            upstream: Mutex::new(upstream.to_owned()),
            client: HyperClient::builder(TokioExecutor::new()).build_http(),
            inserts: Arc::clone(&inserts),
            lose_first: Mutex::new(lose_first),
        });
        let relay = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |req| {
                        let state = Arc::clone(&state);
                        async move { state.relay(req).await }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Proxy {
            url,
            inserts,
            relay,
            task,
        }
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// Every insert body forwarded so far, in arrival order.
    pub(crate) fn inserts(&self) -> Vec<Bytes> {
        self.inserts.lock().expect("the record lock").clone()
    }
}

impl Proxy {
    /// Relays later requests to `upstream`, as when the server behind it
    /// comes back on another host port.
    pub(crate) fn repoint(&self, upstream: &str) {
        *self.relay.upstream.lock().expect("the upstream lock") = upstream.to_owned();
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Relay {
    upstream: Mutex<String>,
    client: HyperClient<HttpConnector, Full<Bytes>>,
    inserts: Arc<Mutex<Vec<Bytes>>>,
    lose_first: Mutex<bool>,
}

impl Relay {
    async fn relay(&self, req: Request<Incoming>) -> std::io::Result<Response<Full<Bytes>>> {
        let (parts, body) = req.into_parts();
        let body = body.collect().await.map_err(io)?.to_bytes();
        // Only the client's insert requests carry the SQL as a `query` pair.
        let insert = parts
            .uri
            .query()
            .is_some_and(|q| q.split('&').any(|pair| pair.starts_with("query=")));
        let target = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let upstream = self.upstream.lock().expect("the upstream lock").clone();
        let mut forward = Request::builder()
            .method(parts.method)
            .uri(format!("{upstream}{target}"));
        for (name, value) in &parts.headers {
            if ![HOST, TRANSFER_ENCODING, CONTENT_LENGTH].contains(name) {
                forward = forward.header(name, value);
            }
        }
        let answer = self
            .client
            .request(forward.body(Full::new(body.clone())).map_err(io)?)
            .await
            .map_err(io)?;
        let (answer, answer_body) = answer.into_parts();
        let answer_body = answer_body.collect().await.map_err(io)?.to_bytes();
        if insert {
            self.inserts.lock().expect("the record lock").push(body);
            if std::mem::take(&mut *self.lose_first.lock().expect("the flag lock")) {
                return Err(io("the first insert's answer is lost"));
            }
        }
        let mut reply = Response::builder().status(answer.status);
        for (name, value) in &answer.headers {
            if ![TRANSFER_ENCODING, CONTENT_LENGTH, CONNECTION].contains(name) {
                reply = reply.header(name, value);
            }
        }
        reply.body(Full::new(answer_body)).map_err(io)
    }
}

fn io(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> std::io::Error {
    std::io::Error::other(e)
}
