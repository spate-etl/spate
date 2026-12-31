use super::*;
use crate::source::testutil::{assert_steps, gaps};
use crate::source::{config, lane_ctx, test_servers, unit};
use object_store::memory::InMemory;
use object_store::{GetResult, GetResultPayload, ObjectMeta, PutPayload};
use spate_core::clock::tokio::SystemClock;
use std::sync::atomic::{AtomicU32, AtomicU64};
use stores::{FlakyStore, HeadStore, RangeKind};

mod failures;
mod keys;
mod overwrites;
mod ranges;
mod read_ahead;
mod retries;
mod stores;
mod streaming;
mod versions;

fn entry(key: &str, size: u64, etag: Option<&str>) -> ObjectEntry {
    ObjectEntry {
        key: key.into(),
        size,
        etag: etag.map(str::to_owned),
        last_modified_ms: 0,
    }
}

async fn seeded(objects: &[(&str, &[u8])]) -> InMemory {
    let store = InMemory::new();
    for (key, body) in objects {
        store
            .put(&Path::from(*key), PutPayload::from(body.to_vec()))
            .await
            .unwrap();
    }
    store
}

async fn listed(store: &Arc<dyn ObjectStore>) -> Vec<ObjectEntry> {
    list_all(store, None).await.unwrap()
}

/// Drive a fetcher over `slice` and collect its message stream.
async fn collect_fetch(
    store: Arc<dyn ObjectStore>,
    slice: Vec<ObjectEntry>,
    start_ordinal: u32,
    chunk_bytes: usize,
    range_bytes: usize,
) -> Vec<ChunkMsg> {
    let (tx, mut rx) = mpsc::channel(64);
    let params = FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal,
        resume_etag: None,
        chunk_bytes,
        range_bytes,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    };
    let task = tokio::spawn(run_fetcher(params));
    let mut msgs = Vec::new();
    while let Some(m) = rx.recv().await {
        msgs.push(m);
    }
    task.await.unwrap();
    msgs
}

fn assembled(msgs: &[ChunkMsg]) -> Vec<(String, Vec<u8>)> {
    let mut out: Vec<(String, Vec<u8>)> = Vec::new();
    for m in msgs {
        match m {
            ChunkMsg::ObjectStart { key, .. } => out.push((key.to_string(), Vec::new())),
            ChunkMsg::Chunk(b) => out.last_mut().unwrap().1.extend_from_slice(b),
            ChunkMsg::ObjectEnd => {}
            ChunkMsg::LaneFailed(e) => panic!("lane failed: {e}"),
        }
    }
    out
}

const DEPTH: usize = lane_ctx::LANE_HANDOFF_CHUNKS;

/// Fetcher parameters over a whole-object unit, unpaused, with no
/// metrics.
fn fetcher(
    store: Arc<dyn ObjectStore>,
    slice: Vec<ObjectEntry>,
    chunk_bytes: usize,
    range_bytes: usize,
    tx: mpsc::Sender<ChunkMsg>,
) -> FetcherParams {
    FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(slice),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes,
        range_bytes,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: None,
        range: None,
        origin: Origin::Lister,
    }
}

/// Returns once every task is idle: on paused time the sleep fires only
/// when nothing else can run.
async fn park() {
    tokio::time::sleep(Duration::from_millis(80)).await;
}

async fn drain(rx: &mut mpsc::Receiver<ChunkMsg>) -> Vec<ChunkMsg> {
    let mut msgs = Vec::new();
    while let Some(m) = rx.recv().await {
        msgs.push(m);
    }
    msgs
}

fn debugged(msgs: &[ChunkMsg]) -> Vec<String> {
    msgs.iter().map(|m| format!("{m:?}")).collect()
}

/// The store's text is cut: under 2 KiB, marked `…`.
fn assert_cut(reason: &str) {
    assert!(reason.len() < 2048, "{} bytes", reason.len());
    assert!(reason.contains('…'), "{reason}");
}

fn notified(version: Option<&str>) -> Origin {
    Origin::Notification {
        version: version.map(str::to_owned),
        re_enqueues: 0,
    }
}

fn meta(etag: Option<&str>, size: u64) -> ObjectMeta {
    ObjectMeta {
        location: Path::from("k"),
        last_modified: chrono::DateTime::from_timestamp_millis(1_760_000_000_000).unwrap(),
        size,
        e_tag: etag.map(str::to_owned),
        version: None,
    }
}

/// A 30-byte object `k` and its listed entry, the ETag the store reports.
async fn thirty_bytes() -> (InMemory, ObjectEntry) {
    let store = seeded(&[("k", b"0123456789abcdefghijABCDEFGHIJ")]).await;
    let listed = list_all(&(Arc::new(store.clone()) as Arc<dyn ObjectStore>), None)
        .await
        .unwrap();
    (store, listed[0].clone())
}

/// Drive a fetcher over the one `entry` of a unit from `origin`, in
/// 10-byte windows, and collect its message stream.
async fn fetch_from(
    store: Arc<HeadStore>,
    entry: ObjectEntry,
    origin: Origin,
    retries: Option<spate_core::metrics::Counter>,
) -> Vec<ChunkMsg> {
    let (tx, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(run_fetcher(FetcherParams {
        split: "s3-test".into(),
        store,
        slice: Arc::new(vec![entry]),
        start_ordinal: 0,
        resume_etag: None,
        chunk_bytes: 64,
        range_bytes: 10,
        tx,
        pause: Arc::new(AtomicBool::new(false)),
        retry_base: Duration::from_millis(1),
        counters: retries.map(|retries| {
            FetchCounters::from_handles(retries, spate_core::metrics::Counter::noop())
        }),
        range: None,
        origin,
    }));
    let mut msgs = Vec::new();
    while let Some(m) = rx.recv().await {
        msgs.push(m);
    }
    task.await.unwrap();
    msgs
}

fn last_failure(msgs: Vec<ChunkMsg>) -> SplitFailure {
    match msgs.into_iter().last() {
        Some(ChunkMsg::LaneFailed(failure)) => failure,
        other => panic!("the read did not fail: {other:?}"),
    }
}
