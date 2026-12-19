//! An in-process HTTP/1 server that stands in for ClickHouse in the
//! write-path benches.
//!
//! It answers every request that is not an insert with the
//! `system.columns` rows it was built with, so a sink built by
//! `ClickHouseSinkBuilder::new(..).connect()` points at it like a real server, and it
//! accepts every insert. A request is an insert when its URL carries a
//! `query` pair, which only the client's insert requests write. The client
//! validates the schema answer against its `RowBinaryWithNamesAndTypes`
//! header and decodes it by its `Content-Encoding`. The answer follows the
//! request's `Accept-Encoding` as ClickHouse does:
//!
//! - `zstd` (the client under zstd) gets a zstd stream under
//!   `Content-Encoding: zstd`;
//! - `lz4` (the client under lz4) gets an LZ4 frame under
//!   `Content-Encoding: lz4`;
//! - anything else gets plain RowBinary.
//!
//! An insert body is read frame by frame and discarded, and the server
//! answers `200` once the body ends, or the exception a server built with
//! [`BenchServer::failing_inserts`] was given. A server built with [`BenchServer::recording`]
//! keeps each request's query pairs, headers and body instead, for tests.
//! The benches never record.
//!
//! The server runs on its own multi-thread runtime, so its work does not
//! share the writer's thread. A case's `cpu_ns_per_iter` reads the whole
//! process's CPU, so it covers the writer and this server's discard loop
//! alike. Both legs of a comparison carry the same server cost.
//!
//! [`ClusterServer`] stands in for a whole `Distributed` cluster in the
//! `replicas_scale` bench: one listener per replica and one for the
//! `distributed` block's endpoint. It answers `SELECT 1`, the schema read,
//! the table's engine and the cluster listing, each after a set delay, and
//! counts what each listener is asked. [`serve_cluster`] runs it in a child
//! process driven over stdin, and [`ClusterChild`] is the parent's handle,
//! so none of the server's threads or memory are in the sink's figures.

#![allow(dead_code, reason = "each target uses a different subset")]

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use spate_clickhouse::ClickHouseSinkBuilder;
use spate_clickhouse::testing::serialize_row;
use spate_clickhouse::testing::{ColumnRow, cluster_row, store, system_columns};
use spate_clickhouse::{ClickHouseEndpoint, ClickHouseWriter};
use spate_clickhouse::{ClickHouseSink, ClickHouseSinkConfig};
use spate_core::deser::Owned;
use std::convert::Infallible;
use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::watch;

use super::rows::EventRow;

/// One request as the server received it.
#[derive(Clone, Debug)]
pub(crate) struct Recorded {
    /// The URL's query pairs, in the order the client wrote them.
    pub(crate) query: Vec<(String, String)>,
    /// Every header, names lowercased.
    pub(crate) headers: Vec<(String, String)>,
    /// The request body, exactly as it arrived.
    pub(crate) body: Bytes,
}

impl Recorded {
    /// The value of query pair `name`, if the request carried one.
    pub(crate) fn param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// What the server answers and keeps, shared by every connection.
struct State {
    /// The `system.columns` answer as plain RowBinaryWithNamesAndTypes.
    columns: Bytes,
    recorded: Option<Mutex<Vec<Recorded>>>,
    /// The exception code and body every insert is answered with, as `500`.
    insert_error: Option<(u32, Bytes)>,
}

/// A running server on `127.0.0.1` and an OS-chosen port. Dropping it stops
/// the runtime and closes the listener.
pub(crate) struct BenchServer {
    url: String,
    state: Arc<State>,
    runtime: Option<Runtime>,
}

impl BenchServer {
    /// A server that answers the schema query with `columns`, as
    /// `(name, type)` pairs in table order, and discards every insert.
    pub(crate) fn discarding(columns: &[(&str, &str)]) -> Self {
        Self::start(columns, false, None)
    }

    /// A server like [`BenchServer::discarding`] that also records every
    /// request.
    pub(crate) fn recording(columns: &[(&str, &str)]) -> Self {
        Self::start(columns, true, None)
    }

    /// A server like [`BenchServer::recording`] that answers every insert
    /// `500` with exception `code` in `X-ClickHouse-Exception-Code` and
    /// `body` as the response body, as ClickHouse reports a failed insert.
    pub(crate) fn failing_inserts(columns: &[(&str, &str)], code: u32, body: &str) -> Self {
        Self::start(columns, true, Some((code, Bytes::from(body.to_owned()))))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the server's drop shuts its runtime down, which ends every task"
    )]
    fn start(columns: &[(&str, &str)], record: bool, insert_error: Option<(u32, Bytes)>) -> Self {
        let specs: Vec<(&str, &str, &str)> = columns.iter().map(|(n, t)| (*n, *t, "")).collect();
        let state = Arc::new(State {
            columns: columns_answer(&system_columns(&specs)),
            recorded: record.then(|| Mutex::new(Vec::new())),
            insert_error,
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("bench-server")
            .enable_io()
            .build()
            .expect("the server runtime builds");
        let listener = runtime
            .block_on(TcpListener::bind("127.0.0.1:0"))
            .expect("a loopback port");
        let addr = listener.local_addr().expect("the bound address");
        let accept = Arc::clone(&state);
        runtime.spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let state = Arc::clone(&accept);
                tokio::spawn(async move {
                    let service = service_fn(move |req| answer(Arc::clone(&state), req));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            state,
            runtime: Some(runtime),
        }
    }

    /// The server's `http://` URL.
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// Every request received so far, in arrival order.
    ///
    /// # Panics
    ///
    /// Panics on a server built with [`BenchServer::discarding`].
    pub(crate) fn requests(&self) -> Vec<Recorded> {
        self.state
            .recorded
            .as_ref()
            .expect("a recording server")
            .lock()
            .expect("the record lock")
            .clone()
    }
}

impl Drop for BenchServer {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// The writer and the one endpoint of a Native sink over the `events` table
/// at `url`, built by `ClickHouseSinkBuilder::new(..).connect()` as a pipeline builds it.
///
/// `compression` is the sink's `compression` value: `lz4`, `zstd:3`, `none`.
///
/// # Panics
///
/// Panics when the config is invalid or the schema fetch fails.
pub(crate) async fn events_sink(
    url: &str,
    compression: &str,
) -> (ClickHouseWriter, ClickHouseEndpoint) {
    let sink = events_sink_in(url, compression, "native").await;
    let endpoint = sink
        .endpoints
        .into_iter()
        .next()
        .and_then(|replicas| replicas.into_iter().next())
        .expect("one shard with one replica");
    (sink.writer, endpoint)
}

/// A one-replica sink over the `events` table at `url` in `format`
/// (`rowbinary` or `native`), built as [`events_sink`] builds it.
///
/// # Panics
///
/// Panics when the config is invalid or the schema fetch fails.
pub(crate) async fn events_sink_in(url: &str, compression: &str, format: &str) -> ClickHouseSink {
    let cfg: ClickHouseSinkConfig = serde_yaml::from_str(&format!(
        r#"
table: events
format: {format}
compression: "{compression}"
"#
    ))
    .expect("config yaml");
    ClickHouseSinkBuilder::new(cfg, store(&[&[url]]))
        .expect("valid sink config")
        .connect::<Owned<EventRow>>()
        .await
        .expect("the schema fetch")
}

/// `rows` as ClickHouse answers `FORMAT RowBinaryWithNamesAndTypes`: the
/// column count, the names, the types, then each row.
fn columns_answer(rows: &[ColumnRow]) -> Bytes {
    let mut buf = BytesMut::new();
    // Three columns, each name and type a short LEB128-prefixed string.
    buf.extend_from_slice(&[3]);
    for name in ["name", "type", "default_kind"] {
        put_str(&mut buf, name);
    }
    for _ in 0..3 {
        put_str(&mut buf, "String");
    }
    for row in rows {
        serialize_row(row, &mut buf).expect("a column row encodes");
    }
    buf.freeze()
}

fn put_str(buf: &mut BytesMut, s: &str) {
    let len = u8::try_from(s.len()).expect("a header string fits a byte");
    assert!(len < 0x80, "a one-byte LEB128 length");
    buf.extend_from_slice(&[len]);
    buf.extend_from_slice(s.as_bytes());
}

async fn answer(
    state: Arc<State>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let query: Vec<(String, String)> = req
        .uri()
        .query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .map(|(k, v)| {
            (
                k.as_str().to_owned(),
                String::from_utf8_lossy(v.as_bytes()).into_owned(),
            )
        })
        .collect();
    let accepts = |codec: &str| {
        headers
            .iter()
            .any(|(k, v)| k == "accept-encoding" && v.contains(codec))
    };
    let (accepts_zstd, accepts_lz4) = (accepts("zstd"), accepts("lz4"));

    let mut body = req.into_body();
    let mut kept = state.recorded.as_ref().map(|_| BytesMut::new());
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            return Ok(status(StatusCode::BAD_REQUEST));
        };
        if let (Some(kept), Some(data)) = (kept.as_mut(), frame.data_ref()) {
            kept.extend_from_slice(data);
        }
    }

    let insert = query.iter().any(|(k, _)| k == "query");
    let response = if let (true, Some((code, body))) = (insert, &state.insert_error) {
        Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .header("x-clickhouse-exception-code", code.to_string())
            .body(Full::new(body.clone()))
            .expect("a valid response")
    } else if insert {
        status(StatusCode::OK)
    } else {
        coded(&state.columns, accepts_zstd, accepts_lz4)
    };

    if let (Some(recorded), Some(kept)) = (state.recorded.as_ref(), kept) {
        recorded.lock().expect("the record lock").push(Recorded {
            query,
            headers,
            body: kept.freeze(),
        });
    }
    Ok(response)
}

/// `answer` as ClickHouse sends it to a request that accepts `zstd` or
/// `lz4`, or plain.
fn coded(answer: &Bytes, accepts_zstd: bool, accepts_lz4: bool) -> Response<Full<Bytes>> {
    if accepts_zstd {
        let stream = zstd::encode_all(&answer[..], 3).expect("zstd encodes the answer");
        Response::builder()
            .header("content-encoding", "zstd")
            .body(Full::new(Bytes::from(stream)))
            .expect("a valid response")
    } else if accepts_lz4 {
        Response::builder()
            .header("content-encoding", "lz4")
            .body(Full::new(lz4_frame(answer)))
            .expect("a valid response")
    } else {
        Response::new(Full::new(answer.clone()))
    }
}

/// Wraps `data` in an LZ4 frame holding one block stored uncompressed.
///
/// The header is fixed: FLG 0x60 (version 1, independent blocks, no
/// checksums), BD 0x70 (4 MiB blocks), and 0x73, the second byte of the
/// XXH32 of those two bytes. The block size has its high bit set to mark the
/// block as stored, and four zero bytes end the frame.
fn lz4_frame(data: &[u8]) -> Bytes {
    let len = u32::try_from(data.len()).expect("the schema answer fits one block");
    assert!(len < 4 << 20, "the schema answer fits one 4 MiB block");
    let mut frame = BytesMut::with_capacity(data.len() + 15);
    frame.extend_from_slice(&[0x04, 0x22, 0x4D, 0x18, 0x60, 0x70, 0x73]);
    frame.extend_from_slice(&(len | 0x8000_0000).to_le_bytes());
    frame.extend_from_slice(data);
    frame.extend_from_slice(&[0, 0, 0, 0]);
    frame.freeze()
}

fn status(code: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = code;
    response
}

/// What a request to a cluster listener asks, read from the SQL in its body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// The schema read and the sharding key's column types.
    Columns,
    /// The probe and the settings check.
    Select1,
    /// The `Distributed` table's engine.
    Tables,
    /// The cluster listing.
    Clusters,
    /// Anything else, answered `400`.
    Other,
}

impl Kind {
    /// Every kind, in the order [`Counts`] keeps them.
    pub(crate) const ALL: [Kind; 5] = [
        Kind::Columns,
        Kind::Select1,
        Kind::Tables,
        Kind::Clusters,
        Kind::Other,
    ];

    fn of(sql: &[u8]) -> Kind {
        let sql = String::from_utf8_lossy(sql);
        if sql.contains("system.columns") {
            Kind::Columns
        } else if sql.contains("system.tables") {
            Kind::Tables
        } else if sql.contains("system.clusters") {
            Kind::Clusters
        } else if sql.trim_start().starts_with("SELECT 1") {
            Kind::Select1
        } else {
            Kind::Other
        }
    }

    /// The kind's place in [`Kind::ALL`] and in [`Listened::by_kind`].
    pub(crate) fn index(self) -> usize {
        Kind::ALL
            .iter()
            .position(|k| *k == self)
            .expect("every kind is in ALL")
    }
}

/// What the endpoint answers the `distributed` block's reads with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EndpointMode {
    /// The whole cluster, as the replicas list it.
    Full,
    /// Every shard but the last, so a re-read finds the replicas list more.
    Short,
    /// `503` to every request, at once.
    Failing,
}

impl EndpointMode {
    fn word(self) -> &'static str {
        match self {
            EndpointMode::Full => "full",
            EndpointMode::Short => "short",
            EndpointMode::Failing => "failing",
        }
    }
}

/// The shape of a fake cluster: `shards` of `per_shard` replicas each, every
/// answer sent after `delay`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClusterSpec {
    pub(crate) shards: usize,
    pub(crate) per_shard: usize,
    pub(crate) delay: Duration,
}

impl ClusterSpec {
    /// Every replica, the store's count.
    pub(crate) fn replicas(&self) -> usize {
        self.shards * self.per_shard
    }

    /// The spec as [`SERVER_ENV`] carries it: `<shards>x<per_shard>@<ms>`.
    fn to_env(self) -> String {
        format!(
            "{}x{}@{}",
            self.shards,
            self.per_shard,
            self.delay.as_millis()
        )
    }

    fn from_env(text: &str) -> ClusterSpec {
        let parse = || -> Option<ClusterSpec> {
            let (shape, ms) = text.split_once('@')?;
            let (shards, per_shard) = shape.split_once('x')?;
            Some(ClusterSpec {
                shards: shards.parse().ok()?,
                per_shard: per_shard.parse().ok()?,
                delay: Duration::from_millis(ms.parse().ok()?),
            })
        };
        parse().unwrap_or_else(|| panic!("{SERVER_ENV} is not <shards>x<per_shard>@<ms>: {text}"))
    }
}

/// Set in a child process to make it serve a fake cluster: see
/// [`serve_cluster`].
pub(crate) const SERVER_ENV: &str = "SPATE_REPLICAS_SCALE_SERVER";

/// The `distributed` table's engine: the cluster `prod` and the local table
/// `t`, sharded by `id`.
pub(crate) const ENGINE_FULL: &str = "Distributed('prod', '', 't', xxHash64(id))";

/// Requests by kind and connections accepted, per listener, since the last
/// reading.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    /// The most requests to replicas in flight at once.
    pub(crate) peak_in_flight: usize,
    /// The endpoint's figures.
    pub(crate) endpoint: Listened,
    /// Each replica's figures, in store order: shard by shard.
    pub(crate) replicas: Vec<Listened>,
}

impl Counts {
    /// Requests every listener saw.
    pub(crate) fn requests(&self) -> u64 {
        std::iter::once(&self.endpoint)
            .chain(&self.replicas)
            .map(Listened::requests)
            .sum()
    }

    /// Connections every listener accepted.
    pub(crate) fn accepted(&self) -> u64 {
        std::iter::once(&self.endpoint)
            .chain(&self.replicas)
            .map(|l| l.accepted)
            .sum()
    }
}

/// One listener's figures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Listened {
    pub(crate) accepted: u64,
    /// Requests by kind, in [`Kind::ALL`] order.
    pub(crate) by_kind: [u64; 5],
    /// Requests by kind that asked to close their connection once answered,
    /// in [`Kind::ALL`] order.
    pub(crate) closing: [u64; 5],
}

impl Listened {
    /// Requests of `kind`.
    pub(crate) fn of(&self, kind: Kind) -> u64 {
        self.by_kind[kind.index()]
    }

    /// Requests of `kind` that asked to close their connection.
    pub(crate) fn closing(&self, kind: Kind) -> u64 {
        self.closing[kind.index()]
    }

    /// Requests of every kind.
    pub(crate) fn requests(&self) -> u64 {
        self.by_kind.iter().sum()
    }

    fn word(&self) -> String {
        let counts: Vec<String> = self
            .by_kind
            .iter()
            .chain(&self.closing)
            .map(u64::to_string)
            .collect();
        format!("{},{}", self.accepted, counts.join(","))
    }

    fn from_word(word: &str) -> Listened {
        let mut fields = word.split(',').map(|f| f.parse::<u64>().expect("a count"));
        let accepted = fields.next().expect("the accepted count");
        let (mut by_kind, mut closing) = ([0; 5], [0; 5]);
        for slot in by_kind.iter_mut().chain(&mut closing) {
            *slot = fields.next().expect("a count per kind");
        }
        Listened {
            accepted,
            by_kind,
            closing,
        }
    }
}

/// One listener's counters.
#[derive(Default)]
struct Counters {
    accepted: AtomicU64,
    by_kind: [AtomicU64; 5],
    closing: [AtomicU64; 5],
}

impl Counters {
    fn take(&self) -> Listened {
        let take =
            |counters: &[AtomicU64; 5]| counters.each_ref().map(|c| c.swap(0, Ordering::Relaxed));
        Listened {
            accepted: self.accepted.swap(0, Ordering::Relaxed),
            by_kind: take(&self.by_kind),
            closing: take(&self.closing),
        }
    }
}

/// What every listener of a fake cluster shares.
struct Cluster {
    spec: ClusterSpec,
    columns: Bytes,
    engine: Bytes,
    select1: Bytes,
    endpoint: Mutex<EndpointMode>,
    /// Hold replica listings, and replica `SELECT 1` probes and settings
    /// checks, until this many of the same kind have arrived since the gate
    /// was set; 0 holds none. No held request is answered before then, so
    /// they are all in flight at once.
    gate: AtomicUsize,
    /// Replica `SELECT 1` requests, then replica listings, that arrived since
    /// the gate was set, each kind counted on its own.
    arrived: [watch::Sender<usize>; 2],
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    /// The endpoint's, then each replica's.
    counters: Vec<Counters>,
}

/// Which listener a request reached: the endpoint, or a replica at
/// `(shard, replica)`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Listener {
    Endpoint,
    Replica(usize, usize),
}

impl Cluster {
    fn counters(&self, at: Listener) -> &Counters {
        match at {
            Listener::Endpoint => &self.counters[0],
            Listener::Replica(s, r) => &self.counters[1 + s * self.spec.per_shard + r],
        }
    }

    /// The cluster as `at` lists it, over `shards` shards, with `at`'s own
    /// row marked `is_local`.
    fn listing(&self, at: Listener, shards: usize) -> Bytes {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[5]);
        for name in [
            "shard_num",
            "shard_weight",
            "host_name",
            "default_database",
            "is_local",
        ] {
            put_str(&mut buf, name);
        }
        for type_ in ["UInt32", "UInt32", "String", "String", "UInt8"] {
            put_str(&mut buf, type_);
        }
        for s in 0..shards {
            for r in 0..self.spec.per_shard {
                let row = cluster_row(
                    u32::try_from(s + 1).expect("a shard number"),
                    1,
                    &format!("ch-{s}-{r}"),
                    at == Listener::Replica(s, r),
                );
                serialize_row(&row, &mut buf).expect("a cluster row encodes");
            }
        }
        buf.freeze()
    }

    fn take_counts(&self) -> Counts {
        let mut counters = self.counters.iter().map(Counters::take);
        Counts {
            peak_in_flight: self.peak_in_flight.swap(0, Ordering::Relaxed),
            endpoint: counters.next().expect("the endpoint's counters"),
            replicas: counters.collect(),
        }
    }
}

/// A fake cluster serving on loopback: one listener for the endpoint and one
/// per replica. Dropping it stops the runtime and closes the listeners.
pub(crate) struct ClusterServer {
    cluster: Arc<Cluster>,
    endpoint_port: u16,
    replica_ports: Vec<u16>,
    runtime: Option<Runtime>,
}

impl ClusterServer {
    #[expect(
        clippy::disallowed_methods,
        reason = "the server's drop shuts its runtime down, which ends every task"
    )]
    pub(crate) fn start(spec: ClusterSpec) -> Self {
        let mut select1 = BytesMut::new();
        select1.extend_from_slice(&[1]);
        put_str(&mut select1, "1");
        put_str(&mut select1, "UInt8");
        select1.extend_from_slice(&[1]);
        let mut engine = BytesMut::new();
        engine.extend_from_slice(&[2]);
        for s in [
            "engine",
            "engine_full",
            "String",
            "String",
            "Distributed",
            ENGINE_FULL,
        ] {
            put_str(&mut engine, s);
        }
        let cluster = Arc::new(Cluster {
            spec,
            columns: columns_answer(&system_columns(&[("id", "UInt64", "")])),
            engine: engine.freeze(),
            select1: select1.freeze(),
            endpoint: Mutex::new(EndpointMode::Full),
            gate: AtomicUsize::new(0),
            arrived: [watch::Sender::new(0), watch::Sender::new(0)],
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            counters: (0..=spec.replicas()).map(|_| Counters::default()).collect(),
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("bench-cluster")
            .enable_io()
            .enable_time()
            .build()
            .expect("the server runtime builds");
        let listeners = std::iter::once(Listener::Endpoint).chain(
            (0..spec.shards)
                .flat_map(|s| (0..spec.per_shard).map(move |r| Listener::Replica(s, r))),
        );
        let mut ports = Vec::with_capacity(spec.replicas() + 1);
        for at in listeners {
            let (port, bound) = runtime.block_on(bind_loopback());
            ports.push(port);
            for listener in bound {
                let cluster = Arc::clone(&cluster);
                runtime.spawn(async move {
                    loop {
                        let Ok((stream, _)) = listener.accept().await else {
                            continue;
                        };
                        cluster
                            .counters(at)
                            .accepted
                            .fetch_add(1, Ordering::Relaxed);
                        let cluster = Arc::clone(&cluster);
                        tokio::spawn(async move {
                            let service = service_fn(move |req| {
                                answer_cluster(Arc::clone(&cluster), at, req)
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                });
            }
        }
        let endpoint_port = ports.remove(0);
        Self {
            cluster,
            endpoint_port,
            replica_ports: ports,
            runtime: Some(runtime),
        }
    }
}

impl Drop for ClusterServer {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Listeners on one port of `127.0.0.1` and, where the host has IPv6, of
/// `::1`. `localhost` resolves to both, and a client tries `::1` first where
/// it is listed first, so a host with one family bound would refuse every
/// first connect.
async fn bind_loopback() -> (u16, Vec<TcpListener>) {
    loop {
        let v4 = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let port = v4.local_addr().expect("the bound address").port();
        match TcpListener::bind(("::1", port)).await {
            Ok(v6) => return (port, vec![v4, v6]),
            // Another process holds the port on `::1`: try another.
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {}
            Err(_) => return (port, vec![v4]),
        }
    }
}

/// One replica request in flight, counted until it is dropped.
struct InFlight<'a>(&'a AtomicUsize);

impl<'a> InFlight<'a> {
    fn enter(cluster: &'a Cluster) -> Self {
        let now = cluster.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        cluster.peak_in_flight.fetch_max(now, Ordering::Relaxed);
        InFlight(&cluster.in_flight)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn answer_cluster(
    cluster: Arc<Cluster>,
    at: Listener,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let accepts = |codec: &str| {
        req.headers()
            .get_all("accept-encoding")
            .iter()
            .any(|v| String::from_utf8_lossy(v.as_bytes()).contains(codec))
    };
    let (accepts_zstd, accepts_lz4) = (accepts("zstd"), accepts("lz4"));
    let closes = req.headers().get_all("connection").iter().any(|v| {
        String::from_utf8_lossy(v.as_bytes())
            .split(',')
            .any(|token| token.trim().eq_ignore_ascii_case("close"))
    });
    let Ok(body) = req.into_body().collect().await else {
        return Ok(status(StatusCode::BAD_REQUEST));
    };
    let kind = Kind::of(&body.to_bytes());
    let counters = cluster.counters(at);
    counters.by_kind[kind.index()].fetch_add(1, Ordering::Relaxed);
    if closes {
        counters.closing[kind.index()].fetch_add(1, Ordering::Relaxed);
    }

    let mode = *cluster.endpoint.lock().expect("the endpoint mode");
    if at == Listener::Endpoint && mode == EndpointMode::Failing {
        return Ok(status(StatusCode::SERVICE_UNAVAILABLE));
    }
    let replica = at != Listener::Endpoint;
    // Held until the answer is built, or until the client drops the request
    // and hyper drops this future with it.
    let _in_flight = replica.then(|| InFlight::enter(&cluster));
    let held = match kind {
        _ if !replica => None,
        Kind::Select1 => Some(&cluster.arrived[0]),
        Kind::Clusters => Some(&cluster.arrived[1]),
        _ => None,
    };
    if let Some(arrived) = held {
        arrived.send_modify(|n| *n += 1);
        let gate = cluster.gate.load(Ordering::Relaxed);
        if gate > 0 {
            let mut arrived = arrived.subscribe();
            let _ = tokio::time::timeout(spate_test::HANG, arrived.wait_for(|n| *n >= gate)).await;
        }
    }
    if !cluster.spec.delay.is_zero() {
        tokio::time::sleep(cluster.spec.delay).await;
    }
    let answer = match kind {
        Kind::Columns => Some(cluster.columns.clone()),
        Kind::Select1 => Some(cluster.select1.clone()),
        Kind::Tables => Some(cluster.engine.clone()),
        Kind::Clusters => {
            let shards = match (at, mode) {
                (Listener::Endpoint, EndpointMode::Short) => cluster.spec.shards - 1,
                _ => cluster.spec.shards,
            };
            Some(cluster.listing(at, shards))
        }
        Kind::Other => None,
    };
    Ok(match answer {
        Some(answer) => {
            let mut response = coded(&answer, accepts_zstd, accepts_lz4);
            response.headers_mut().insert(
                "x-clickhouse-format",
                hyper::header::HeaderValue::from_static("RowBinaryWithNamesAndTypes"),
            );
            response
        }
        None => status(StatusCode::BAD_REQUEST),
    })
}

/// Serves a fake cluster of `spec`, the text of [`SERVER_ENV`], until stdin
/// ends: the role a child process runs.
///
/// It prints `ports <endpoint> <replica>...` on one line, then answers each
/// command on stdin with one `reply` line:
///
/// - `endpoint full|short|failing` sets the endpoint's answers;
/// - `gate <n>` holds replica listings, and replica `SELECT 1` probes and
///   settings checks, until `n` of the same kind have arrived, `gate 0`
///   holds none;
/// - `in-flight` reports the replica requests in flight now;
/// - `counts` reports every listener's counts since the last `counts`.
///
/// It runs under the descriptor limit it inherits, so the parent raises the
/// limit for both processes before it starts the child.
///
/// # Panics
///
/// Panics on a malformed spec or command.
pub(crate) fn serve_cluster(spec: &str) {
    let spec = ClusterSpec::from_env(spec);
    let server = ClusterServer::start(spec);
    let mut out = std::io::stdout().lock();
    let ports: Vec<String> = std::iter::once(server.endpoint_port)
        .chain(server.replica_ports.iter().copied())
        .map(|p| p.to_string())
        .collect();
    writeln!(out, "ports {}", ports.join(" ")).expect("write the ports");
    out.flush().expect("flush the ports");
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("a command line");
        let reply = match line.split_once(' ').unwrap_or((&line, "")) {
            ("endpoint", word) => {
                let mode = [
                    EndpointMode::Full,
                    EndpointMode::Short,
                    EndpointMode::Failing,
                ]
                .into_iter()
                .find(|m| m.word() == word)
                .unwrap_or_else(|| panic!("an endpoint mode: {word}"));
                *server.cluster.endpoint.lock().expect("the endpoint mode") = mode;
                "ok".to_owned()
            }
            ("gate", n) => {
                let n = n.parse().expect("a gate count");
                for arrived in &server.cluster.arrived {
                    arrived.send_replace(0);
                }
                server.cluster.gate.store(n, Ordering::Relaxed);
                "ok".to_owned()
            }
            ("in-flight", _) => server.cluster.in_flight.load(Ordering::Relaxed).to_string(),
            ("counts", _) => {
                let counts = server.cluster.take_counts();
                let words: Vec<String> = std::iter::once(&counts.endpoint)
                    .chain(&counts.replicas)
                    .map(Listened::word)
                    .collect();
                format!("{} {}", counts.peak_in_flight, words.join(" "))
            }
            _ => panic!("an unknown command: {line}"),
        };
        writeln!(out, "reply {reply}").expect("write the reply");
        out.flush().expect("flush the reply");
    }
}

/// Descriptors the sink's process and the server it starts each need for
/// `replicas`: on the server, two listeners per replica and a connection
/// from each of the sink's two client sets; on the sink, those connections.
/// Slack for the rest.
pub(crate) fn descriptors_for(replicas: usize) -> usize {
    4 * replicas + 64
}

/// A fake cluster serving in a child process, driven over its stdin.
/// Dropping it kills the child.
pub(crate) struct ClusterChild {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    /// The endpoint's port.
    pub(crate) endpoint: u16,
    /// Each replica's port, in store order.
    pub(crate) replicas: Vec<u16>,
}

impl ClusterChild {
    /// Starts `command`, a re-run of this binary, as a server of `spec`, and
    /// returns once it has printed its ports. Lines before them, such as a
    /// test harness's, are skipped.
    ///
    /// # Panics
    ///
    /// Panics when the child cannot start or ends before printing its ports.
    pub(crate) fn spawn(mut command: Command, spec: ClusterSpec) -> Self {
        command
            .env(SERVER_ENV, spec.to_env())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        let mut child = command
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {command:?}: {e}"));
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().expect("the child's stdout"));
        let mut this = Self {
            child,
            stdin,
            stdout,
            endpoint: 0,
            replicas: Vec::new(),
        };
        let ports = this.line("ports ");
        let mut ports = ports.split(' ').map(|p| p.parse::<u16>().expect("a port"));
        this.endpoint = ports.next().expect("the endpoint's port");
        this.replicas = ports.collect();
        assert_eq!(this.replicas.len(), spec.replicas(), "a port per replica");
        this
    }

    /// The rest of the next line that starts with `prefix`.
    fn line(&mut self, prefix: &str) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            let read = self.stdout.read_line(&mut line).expect("read the child");
            assert!(read > 0, "the child ended before a `{prefix}` line");
            if let Some(rest) = line.trim_end().strip_prefix(prefix) {
                return rest.to_owned();
            }
        }
    }

    fn ask(&mut self, command: &str) -> String {
        let stdin = self.stdin.as_mut().expect("the child's stdin");
        writeln!(stdin, "{command}").expect("write to the child");
        stdin.flush().expect("flush to the child");
        self.line("reply ")
    }

    /// Sets what the endpoint answers.
    pub(crate) fn endpoint_mode(&mut self, mode: EndpointMode) {
        self.ask(&format!("endpoint {}", mode.word()));
    }

    /// Holds replica listings, and replica `SELECT 1` probes and settings
    /// checks, until `n` of the same kind have arrived; 0 holds none.
    pub(crate) fn gate(&mut self, n: usize) {
        self.ask(&format!("gate {n}"));
    }

    /// Waits until the server holds `n` replica requests, for up to
    /// [`spate_test::HANG`].
    ///
    /// # Panics
    ///
    /// When the count is not `n` at the bound.
    pub(crate) fn wait_in_flight(&mut self, n: usize) {
        let until = std::time::Instant::now() + spate_test::HANG;
        loop {
            let now: usize = self.ask("in-flight").parse().expect("an in-flight count");
            if now == n {
                return;
            }
            assert!(
                std::time::Instant::now() < until,
                "{now} replica requests in flight after {:?}, waiting for {n}",
                spate_test::HANG
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Every listener's counts since the last call.
    pub(crate) fn take_counts(&mut self) -> Counts {
        let reply = self.ask("counts");
        let mut words = reply.split(' ');
        let peak_in_flight = words
            .next()
            .and_then(|w| w.parse().ok())
            .expect("the in-flight peak");
        let endpoint = Listened::from_word(words.next().expect("the endpoint's counts"));
        Counts {
            peak_in_flight,
            endpoint,
            replicas: words.map(Listened::from_word).collect(),
        }
    }

    /// Ends the child's stdin and waits for it to exit, for up to
    /// [`spate_test::HANG`].
    ///
    /// # Panics
    ///
    /// Panics when the child is still running at the bound.
    pub(crate) fn close(mut self) -> ExitStatus {
        drop(self.stdin.take());
        let until = std::time::Instant::now() + spate_test::HANG;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll the child") {
                return status;
            }
            assert!(
                std::time::Instant::now() < until,
                "the child still runs {:?} after its stdin closed",
                spate_test::HANG
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for ClusterChild {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
