//! The async edge: the shared listing helper and one fetcher task per
//! unit part in progress, reading its member objects' bytes to the pipeline thread.
//!
//! Runs on the pipeline's I/O runtime. Every channel send `await`s, so a
//! fetcher never blocks a runtime worker and sink workers sharing the
//! runtime keep running while lanes are back-pressured.
//!
//! Each ETag-pinned object is read as a sequence of **bounded ranged GETs,
//! each drained fully into memory before any of its chunks is forwarded**.
//! The next window's GET runs while the current window is handed on. Each
//! body is drained as it arrives, so a back-pressured lane parks on buffered
//! bytes, never an idle S3 body that the client's request timeout (or an
//! intermediary) would reset mid-stream. See [`stream_object`].
//!
//! # Determinism
//!
//! A fetcher never lists: it reads its unit's member objects in descriptor
//! order, so every (ordinal, record index) offset is minted against the
//! immutable descriptor, identical under every reader of the unit.
//!
//! # Retries
//!
//! Transient GET failures are retried inside the fetcher with capped
//! exponential backoff, each wait shortened at random by up to
//! [`DEFAULT_JITTER`] of it, resuming from the last delivered byte with a
//! ranged GET **conditioned on the object's ETag**, so a splice of two
//! different object versions is impossible. Persistent failure (attempt
//! budget exhausted) and the object-level non-retryable classes (missing
//! key, failed precondition) **poison the unit**, which is failed back to the
//! feed for another delivery and dead-lettered at the feed's cap, while
//! credentials/configuration failures stay fatal for the pipeline. An
//! object whose store returns no ETag cannot be resumed mid-stream safely
//! and poisons the unit on a mid-object break instead.
//!
//! A failed precondition on a notification unit that names no version, or a
//! range the store cannot satisfy on one, is an overwrite
//! ([`is_overwrite`](crate::source::error::is_overwrite)). The fetcher
//! HEADs the key and reports its current content as
//! [`SplitFailure::Overwritten`], so the reader can re-enqueue the key.

use crate::source::error::classify_store_error;
use crate::source::lane_ctx::LaneLabel;
use crate::source::metrics::{FetchCounters, PoisonKind};
use crate::source::split::SplitRange;
use crate::source::trim::RangeTrim;
use crate::source::unit::{Origin, quoted};
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::{Either, select};
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ObjectStore, ObjectStoreExt as _,
};
use spate_core::backoff::{Backoff, DEFAULT_JITTER};
use spate_core::error::{ErrorClass, SourceError};
use spate_core::record::NO_EVENT_TIME_MS;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

/// One listed object, in a lane's slice order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObjectEntry {
    /// Full object key (an `object_store` path string).
    pub(crate) key: String,
    /// Object size in bytes, from the listing.
    pub(crate) size: u64,
    /// ETag from the listing, if the store reports one.
    pub(crate) etag: Option<String>,
    /// Last-modified time (ms since epoch), used as the records' event time.
    /// [`NO_EVENT_TIME_MS`] when the object has none.
    pub(crate) last_modified_ms: i64,
}

/// The event time an object's records carry for a store time of `ms`
/// milliseconds since the epoch. `object_store` gives the epoch for a HEAD with
/// no `Last-Modified`, and no object dates from it, so the epoch reads as no
/// event time.
pub(crate) fn event_time_ms(ms: i64) -> i64 {
    if ms == 0 { NO_EVENT_TIME_MS } else { ms }
}

/// The event time for an RFC 3339 time a notification or a listing carries,
/// [`NO_EVENT_TIME_MS`] when it does not parse.
pub(crate) fn event_time_rfc3339(t: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(t)
        .map_or(NO_EVENT_TIME_MS, |t| event_time_ms(t.timestamp_millis()))
}

/// Messages a fetcher streams to its lane, strictly in stream order.
#[derive(Debug)]
pub(crate) enum ChunkMsg {
    /// The next object is starting.
    ObjectStart {
        /// Ordinal within the lane's slice.
        ordinal: u32,
        /// Object key.
        key: Arc<str>,
        /// The object's last-modified time (ms since epoch), or
        /// [`NO_EVENT_TIME_MS`] when it has none.
        last_modified_ms: i64,
    },
    /// The next bytes of the current object (at most `chunk_bytes` each).
    Chunk(Bytes),
    /// The current object's bytes are complete.
    ObjectEnd,
    /// The lane cannot continue reading its split.
    LaneFailed(SplitFailure),
}

/// How a unit read failed. The classification decides whether one object
/// condemns the unit (poison, failed back to the feed) or the whole
/// pipeline (fatal).
#[derive(Debug)]
pub(crate) enum SplitFailure {
    /// Object-level failure: a member was deleted after listing, was
    /// overwritten under its ETag pin, is corrupt, or exhausted its read
    /// budget. The unit is failed back to the feed; it never fails the
    /// pipeline directly.
    Poison(PoisonKind, String),
    /// Instance- or configuration-level failure (credentials, permissions,
    /// client misconfiguration): terminal for the pipeline.
    Fatal(SourceError),
    /// A notification unit's key was overwritten under its ETag pin. The
    /// records framed before the failure stand, and the reader re-enqueues
    /// the key at the content the HEAD found.
    Overwritten(Box<Overwrite>),
}

impl std::fmt::Display for SplitFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SplitFailure::Poison(_, reason) => write!(f, "split poisoned: {reason}"),
            SplitFailure::Fatal(e) => write!(f, "{e}"),
            SplitFailure::Overwritten(o) => write!(f, "\"{}\" was overwritten", o.key),
        }
    }
}

/// The content a key holds after an overwrite cut its read short, as a HEAD
/// reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Overwrite {
    /// The key read.
    pub(crate) key: String,
    /// The current ETag, quoted, or `None` when the store sent none.
    pub(crate) etag: Option<String>,
    /// The current size in bytes.
    pub(crate) size: u64,
    /// The current last-modified time (ms since epoch), or
    /// [`NO_EVENT_TIME_MS`] when the HEAD carried none. The re-enqueued body
    /// then holds no `eventTime`, since no time maps to it.
    pub(crate) last_modified_ms: i64,
}

/// Collect and sort the full listing under `prefix`.
#[cfg(test)]
pub(crate) async fn list_all(
    store: &Arc<dyn ObjectStore>,
    prefix: Option<&Path>,
) -> Result<Vec<ObjectEntry>, object_store::Error> {
    let mut entries = Vec::new();
    let mut stream = store.list(prefix);
    while let Some(meta) = stream.next().await {
        let meta = meta?;
        entries.push(ObjectEntry {
            key: meta.location.to_string(),
            size: meta.size,
            etag: meta.e_tag,
            last_modified_ms: meta.last_modified.timestamp_millis(),
        });
    }
    entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Ok(entries)
}

/// Everything one fetcher task needs.
pub(crate) struct FetcherParams {
    /// The split being read; names the work in failure reports and logs.
    pub(crate) split: LaneLabel,
    pub(crate) store: Arc<dyn ObjectStore>,
    /// The split's member objects, ordinal order.
    pub(crate) slice: Arc<Vec<ObjectEntry>>,
    /// First ordinal to fetch (the committed watermark's object).
    pub(crate) start_ordinal: u32,
    /// Committed ETag of the resume object, pinning its content.
    pub(crate) resume_etag: Option<String>,
    /// Upper bound on a single [`ChunkMsg::Chunk`].
    pub(crate) chunk_bytes: usize,
    /// Target size of a bounded ranged GET (`prefetch_bytes`); byte-range
    /// boundary windows can add `chunk_bytes`. Each GET is fully buffered
    /// before its chunks are handed on, and the next window's GET runs while
    /// they are.
    pub(crate) range_bytes: usize,
    pub(crate) tx: mpsc::Sender<ChunkMsg>,
    /// Pause flag (set by `Source::pause`): checked between sends.
    pub(crate) pause: Arc<AtomicBool>,
    /// First step of the read schedule, [`read_backoff`]; tests shrink it.
    pub(crate) retry_base: Duration,
    /// `spate_s3_source_get_retries_total` and
    /// `spate_s3_source_bytes_read_total`, when metrics are attached. The
    /// fetcher counts the bytes a ranged read fetches and trims; the lane
    /// counts the bytes it forwards.
    pub(crate) counters: Option<FetchCounters>,
    /// The byte range of the slice's one member, for a ranged unit.
    pub(crate) range: Option<SplitRange>,
    /// Where the split's unit came from: a notification may name a version
    /// to read, and a failed precondition on one is an overwrite.
    pub(crate) origin: Origin,
}

/// How many attempts one object GET, listing page or lister step at the job
/// location gets before escalating. Failing fast (a
/// poisoned unit) beats a backfill wedged invisibly in an endless retry loop.
pub(crate) const MAX_ATTEMPTS: u32 = 8;
/// The first step of the crate's retry schedules.
pub(crate) const RETRY_BASE: Duration = Duration::from_millis(200);
/// The longest step of the crate's retry schedules.
pub(crate) const BACKOFF_CAP: Duration = Duration::from_secs(5);
const PAUSE_POLL: Duration = Duration::from_millis(25);

/// Stream the split's member objects. Ends by dropping `tx` (the lane
/// observes a closed channel = end of input) or after a `LaneFailed`.
pub(crate) async fn run_fetcher(params: FetcherParams) {
    let FetcherParams {
        split,
        store,
        slice,
        start_ordinal,
        resume_etag,
        chunk_bytes,
        range_bytes,
        tx,
        pause,
        retry_base,
        counters,
        range,
        origin,
    } = params;
    let mut ahead = ReadAhead::default();

    for (ordinal, entry) in slice.iter().enumerate().skip(start_ordinal as usize) {
        // A unit holds at most `MAX_UNIT_MEMBERS` members, so ordinals always
        // fit the composite-offset layout.
        let ordinal = ordinal as u32;
        // Pin the GET to the exact content the offsets were (or will be)
        // minted against: the committed ETag for the resume object, the
        // listed ETag otherwise.
        let pinned_etag = if ordinal == start_ordinal && resume_etag.is_some() {
            resume_etag.clone()
        } else {
            entry.etag.clone()
        };
        let start = ChunkMsg::ObjectStart {
            ordinal,
            key: Arc::from(entry.key.as_str()),
            last_modified_ms: entry.last_modified_ms,
        };
        if !ahead.alongside(gated_send(&pause, &tx, start)).await {
            return; // lane dropped: shutdown
        }
        // The next member's first window is read while this member is handed
        // on. A byte-range unit has one member.
        let next = match range {
            Some(_) => None,
            None => slice
                .iter()
                .skip(ordinal as usize + 1)
                .find(|later| later.size > 0)
                .and_then(|later| {
                    // A later member is never the resume object, so its own
                    // listed ETag pins it. One with no ETag takes the
                    // streaming path, whose body must not open early.
                    let etag = later.etag.clone()?;
                    let path = object_path(&split, later).ok()?;
                    Some(WindowRead {
                        split: Arc::clone(&split),
                        store: Arc::clone(&store),
                        path,
                        entry: later.clone(),
                        etag,
                        start: 0,
                        end: (range_bytes.max(1) as u64).min(later.size),
                        retry_base,
                        counters: counters.clone(),
                        origin: origin.clone(),
                    })
                }),
        };
        match stream_object(
            &split,
            &store,
            entry,
            pinned_etag.as_deref(),
            range,
            range_bytes,
            chunk_bytes,
            &tx,
            &pause,
            retry_base,
            counters.as_ref(),
            &origin,
            &mut ahead,
            next,
        )
        .await
        {
            Ok(true) => {}
            Ok(false) => return, // lane dropped: shutdown
            Err(e) => {
                let _ = tx.send(ChunkMsg::LaneFailed(e)).await;
                return;
            }
        }
        if ahead.alongside(tx.send(ChunkMsg::ObjectEnd)).await.is_err() {
            return;
        }
    }
    // Slice exhausted: dropping tx closes the channel, which is the lane's
    // end-of-slice signal.
}

/// Wait while paused. Fails when the lane is gone (channel closed), so a
/// paused fetcher still exits promptly on shutdown.
async fn pause_gate(pause: &AtomicBool, tx: &mpsc::Sender<ChunkMsg>) -> Result<(), ()> {
    while pause.load(Ordering::Relaxed) {
        if tx.is_closed() {
            return Err(());
        }
        // Tokio's own timer, so a frozen test clock cannot hold a paused
        // fetcher.
        tokio::time::sleep(PAUSE_POLL).await;
    }
    Ok(())
}

/// Wait out a pause, then send `msg`. `false` when the lane is gone.
async fn gated_send(pause: &AtomicBool, tx: &mpsc::Sender<ChunkMsg>, msg: ChunkMsg) -> bool {
    pause_gate(pause, tx).await.is_ok() && tx.send(msg).await.is_ok()
}

/// One window's bytes, or the failure that ended its read.
type Window = Result<Bytes, SplitFailure>;

/// One bounded ranged GET of an ETag-pinned object.
struct WindowRead {
    split: LaneLabel,
    store: Arc<dyn ObjectStore>,
    path: Path,
    entry: ObjectEntry,
    etag: String,
    start: u64,
    end: u64,
    retry_base: Duration,
    counters: Option<FetchCounters>,
    origin: Origin,
}

impl WindowRead {
    /// Read the window into memory, retrying a transient failure on a budget
    /// of its own.
    async fn fetch(self) -> Window {
        let mut budget = RetryBudget::new(self.retry_base);
        loop {
            let options = GetOptions {
                if_match: Some(self.etag.clone()),
                range: Some(GetRange::Bounded(self.start..self.end)),
                version: version_of(&self.origin),
                ..Default::default()
            };
            // The body is drained before the window is handed on, so the
            // connection is released and a back-pressured lane never leaves
            // an idle S3 body open.
            let fetched = match self.store.get_opts(&self.path, options).await {
                Ok(result) => bytes_within(result, self.end - self.start).await,
                Err(e) => Err(e),
            };
            match fetched {
                Ok(None) => {
                    return Err(SplitFailure::Poison(
                        PoisonKind::Undecodable,
                        format!(
                            "split {}: ranged read of \"{}\" at byte {} returned more than the {} bytes requested",
                            self.split,
                            self.entry.key,
                            self.start,
                            self.end - self.start
                        ),
                    ));
                }
                // A conforming store never returns an empty bounded range;
                // guard anyway so a misbehaving one poisons the object rather
                // than spinning.
                Ok(Some(bytes)) if bytes.is_empty() => {
                    return Err(SplitFailure::Poison(
                        PoisonKind::Undecodable,
                        format!(
                            "split {}: ranged read of \"{}\" at byte {} returned no bytes",
                            self.split, self.entry.key, self.start
                        ),
                    ));
                }
                Ok(Some(bytes)) => return Ok(bytes),
                Err(e) if super::error::is_overwrite(&e, &self.origin) => {
                    return Err(head_after_overwrite(
                        &self.split,
                        &self.store,
                        &self.path,
                        &self.entry,
                        &self.etag,
                        self.start,
                        self.retry_base,
                        self.counters.as_ref(),
                    )
                    .await);
                }
                Err(e) => {
                    retry_or_fail(
                        &self.split,
                        &self.entry,
                        &e,
                        self.start,
                        &mut budget,
                        self.counters.as_ref(),
                    )
                    .await?;
                }
            }
        }
    }
}

/// Drain a bounded GET's body, or `None` once it passes `len` bytes.
///
/// A store that sends more than the range it reports would otherwise be
/// buffered whole, since the HTTP client frames a body by its own length
/// and never by `Content-Range`.
async fn bytes_within(result: GetResult, len: u64) -> object_store::Result<Option<Bytes>> {
    if !matches!(result.payload, GetResultPayload::Stream(_)) {
        // A local file is read for exactly its range.
        return result.bytes().await.map(Some);
    }
    let within = |n: usize| n as u64 <= len;
    let mut frames = result.into_stream();
    let Some(first) = frames.next().await.transpose()? else {
        return Ok(Some(Bytes::new()));
    };
    if !within(first.len()) {
        return Ok(None);
    }
    // A single frame is handed on without a copy.
    let Some(mut next) = frames.next().await.transpose()? else {
        return Ok(Some(first));
    };
    let mut buf = Vec::with_capacity(usize::try_from(len).unwrap_or(0));
    buf.extend_from_slice(&first);
    loop {
        if !within(buf.len() + next.len()) {
            return Ok(None);
        }
        buf.extend_from_slice(&next);
        match frames.next().await.transpose()? {
            Some(frame) => next = frame,
            None => return Ok(Some(buf.into())),
        }
    }
}

/// The one window a fetcher reads ahead: the next window of the object it is
/// handing on, or the first window of the unit's next member.
///
/// The read is a future of the fetcher's own task, polled only inside
/// [`alongside`](Self::alongside) and [`take`](Self::take). Dropping the
/// fetcher cancels it.
#[derive(Default)]
struct ReadAhead(Option<Ahead>);

enum Ahead {
    Reading(Pin<Box<dyn Future<Output = Window> + Send>>),
    Read(Window),
}

impl ReadAhead {
    /// Start reading `read`. At most one window is ahead at a time.
    fn start(&mut self, read: WindowRead) {
        debug_assert!(self.0.is_none(), "a second window read ahead");
        self.0 = Some(Ahead::Reading(Box::pin(read.fetch())));
    }

    /// Run `work` to completion while the window ahead keeps reading.
    async fn alongside<T>(&mut self, work: impl Future<Output = T>) -> T {
        let work = pin!(work);
        let Some(Ahead::Reading(reading)) = &mut self.0 else {
            return work.await;
        };
        match select(work, reading.as_mut()).await {
            Either::Left((out, _)) => out,
            Either::Right((window, work)) => {
                self.0 = Some(Ahead::Read(window));
                work.await
            }
        }
    }

    /// The window read ahead, awaited to the end of its read, or `None` when
    /// none was started.
    async fn take(&mut self) -> Option<Window> {
        Some(match self.0.take()? {
            Ahead::Reading(reading) => reading.await,
            Ahead::Read(window) => window,
        })
    }
}

/// Stream one object's bytes as bounded [`ChunkMsg::Chunk`]s. `Ok(true)` =
/// complete, `Ok(false)` = receiver dropped (shutdown), `Err` = terminal
/// failure.
///
/// When the object's content is pinned by an ETag (S3 always supplies one, as
/// does `object_store`'s `LocalFileSystem`) the read is a sequence of **bounded
/// ranged GETs, each drained fully into memory before any of its chunks is
/// forwarded** ([`stream_object_ranged`]), so a lane parked on backpressure
/// only holds buffered bytes, never an idle GET body that S3 (or an
/// intermediary) could reset or time out mid-stream. Without an ETag a resumed
/// ranged read could splice two object versions, so such stores keep a single
/// continuous stream ([`stream_object_streaming`]).
///
/// `ahead` holds this object's first window when it was read ahead, and `next`
/// is the next member's first window, read while this object's last window is
/// handed on.
#[expect(
    clippy::too_many_arguments,
    reason = "internal seam between run_fetcher and the read loops"
)]
async fn stream_object(
    split: &LaneLabel,
    store: &Arc<dyn ObjectStore>,
    entry: &ObjectEntry,
    pinned_etag: Option<&str>,
    range: Option<SplitRange>,
    range_bytes: usize,
    chunk_bytes: usize,
    tx: &mpsc::Sender<ChunkMsg>,
    pause: &AtomicBool,
    retry_base: Duration,
    counters: Option<&FetchCounters>,
    origin: &Origin,
    ahead: &mut ReadAhead,
    next: Option<WindowRead>,
) -> Result<bool, SplitFailure> {
    // A whole object with no bytes is read without a request, so its key
    // need not be one the store can address.
    if entry.size == 0 && range.is_none() {
        return Ok(true);
    }
    match pinned_etag {
        Some(etag) => {
            stream_object_ranged(
                split,
                store,
                entry,
                etag,
                range.map(|range| RangeTrim::new(range, entry.size)),
                range_bytes,
                chunk_bytes,
                tx,
                pause,
                retry_base,
                counters,
                origin,
                ahead,
                next,
            )
            .await
        }
        None if range.is_some() => Err(SplitFailure::Fatal(SourceError::fatal(format!(
            "split {split}: ranged read of \"{}\" has no ETag pin — internal wiring bug",
            entry.key
        )))),
        None => {
            stream_object_streaming(
                split,
                store,
                entry,
                chunk_bytes,
                tx,
                pause,
                retry_base,
                counters,
                origin,
            )
            .await
        }
    }
}

/// Pinned read path: walk the object in `range_bytes` windows, each a
/// short-lived ranged GET fully buffered before its hand-off. While one window
/// is handed on, the next is read: the object's next window, or `next` after
/// its last. Queued chunks can retain the previous window's buffer, so a lane
/// holds three windows when each spans at least
/// [`LANE_HANDOFF_CHUNKS`](crate::source::lane_ctx::LANE_HANDOFF_CHUNKS) chunks, and
/// more when windows are shorter. The ETag pin keeps the multi-GET read
/// splice-safe: an overwrite between windows trips the `if_match` precondition.
///
/// A window read ahead that fails is reported only after the window before it
/// is handed on, so the lane sees the same messages as if it had been read
/// later.
///
/// With a `trim`, the windows follow [`RangeTrim::next_window`] and only the
/// owned bytes are forwarded. A window reaching the range's end may run
/// `chunk_bytes` past `range_bytes`.
#[expect(
    clippy::too_many_arguments,
    reason = "internal read loop, mirrors stream_object_streaming"
)]
async fn stream_object_ranged(
    split: &LaneLabel,
    store: &Arc<dyn ObjectStore>,
    entry: &ObjectEntry,
    etag: &str,
    mut trim: Option<RangeTrim>,
    range_bytes: usize,
    chunk_bytes: usize,
    tx: &mpsc::Sender<ChunkMsg>,
    pause: &AtomicBool,
    retry_base: Duration,
    counters: Option<&FetchCounters>,
    origin: &Origin,
    ahead: &mut ReadAhead,
    mut next: Option<WindowRead>,
) -> Result<bool, SplitFailure> {
    let path = object_path(split, entry)?;
    let window = range_bytes.max(1) as u64;
    // The end of the window starting at `at`, or `None` past the last one.
    // Saturating: `entry.size` is remote listing data and may be
    // adversarially close to u64::MAX.
    let window_end = |trim: &Option<RangeTrim>, at: u64| match trim {
        Some(trim) => trim.next_window(at, window, chunk_bytes as u64),
        None if at < entry.size => Some(at.saturating_add(window).min(entry.size)),
        None => None,
    };
    let read_at = |start: u64, end: u64| WindowRead {
        split: Arc::clone(split),
        store: Arc::clone(store),
        path: path.clone(),
        entry: entry.clone(),
        etag: etag.to_owned(),
        start,
        end,
        retry_base,
        counters: counters.cloned(),
        origin: origin.clone(),
    };
    // `delivered` is the GET position of the window in hand.
    let mut delivered: u64 = trim.as_ref().map_or(0, RangeTrim::first_byte);
    let mut buffered = match ahead.take().await {
        Some(window) => window?,
        None => match window_end(&trim, delivered) {
            Some(end) => read_at(delivered, end).fetch().await?,
            None => return Ok(true),
        },
    };

    loop {
        let read = buffered.len() as u64;
        let mut bytes = match &mut trim {
            Some(trim) => {
                let owned = trim.feed(delivered, buffered);
                if let Some(counters) = counters {
                    counters.read(read - owned.len() as u64);
                }
                owned
            }
            None => buffered,
        };
        // The trim is fed before the next window is planned: its end depends
        // on whether this window reached the owned range's end.
        let following = delivered + read;
        let own_next = window_end(&trim, following);
        // A paused lane opens no GET, including one a pause reached while
        // the fetcher waited on the window it now holds.
        if pause_gate(pause, tx).await.is_err() {
            return Ok(false);
        }
        match own_next {
            Some(end) => ahead.start(read_at(following, end)),
            None => {
                if let Some(read) = next.take() {
                    ahead.start(read);
                }
            }
        }
        while !bytes.is_empty() {
            let take = bytes.len().min(chunk_bytes);
            let chunk = bytes.split_to(take);
            if !ahead
                .alongside(gated_send(pause, tx, ChunkMsg::Chunk(chunk)))
                .await
            {
                return Ok(false);
            }
        }
        if own_next.is_none() {
            return Ok(true);
        }
        delivered = following;
        let Some(window) = ahead.take().await else {
            unreachable!("the object's next window was started above");
        };
        buffered = window?;
    }
}

/// Unpinned read path (store reports no ETag): a single continuous stream. A
/// resumed ranged GET across a failure could splice two object versions when
/// the content is not pinned, so a mid-object break is fatal rather than
/// resumed. This holds the body open across the hand-off, and is the
/// fallback for stores that cannot be safely range-resumed; S3 and
/// `LocalFileSystem` always report an ETag and take the ranged path.
#[expect(
    clippy::too_many_arguments,
    reason = "internal read loop, mirrors stream_object_ranged"
)]
async fn stream_object_streaming(
    split: &LaneLabel,
    store: &Arc<dyn ObjectStore>,
    entry: &ObjectEntry,
    chunk_bytes: usize,
    tx: &mpsc::Sender<ChunkMsg>,
    pause: &AtomicBool,
    retry_base: Duration,
    counters: Option<&FetchCounters>,
    origin: &Origin,
) -> Result<bool, SplitFailure> {
    let path = object_path(split, entry)?;
    let mut delivered: u64 = 0;
    let mut budget = RetryBudget::new(retry_base);

    'attempts: loop {
        // In this fallback `delivered` is always 0: a mid-object stream error
        // is fatal below (no ETag to pin a resumed read), so a retry never
        // resumes partway, and every GET re-reads the whole object un-ranged.
        let options = GetOptions {
            version: version_of(origin),
            ..Default::default()
        };
        let result = match store.get_opts(&path, options).await {
            Ok(r) => r,
            Err(e) => {
                retry_or_fail(split, entry, &e, delivered, &mut budget, counters).await?;
                continue 'attempts;
            }
        };
        let mut stream = result.into_stream();
        loop {
            match stream.next().await {
                Some(Ok(mut bytes)) => {
                    delivered += bytes.len() as u64;
                    while !bytes.is_empty() {
                        let take = bytes.len().min(chunk_bytes);
                        let chunk = bytes.split_to(take);
                        if pause_gate(pause, tx).await.is_err() {
                            return Ok(false);
                        }
                        if tx.send(ChunkMsg::Chunk(chunk)).await.is_err() {
                            return Ok(false);
                        }
                    }
                }
                Some(Err(e)) => {
                    if delivered > 0 {
                        // Scope decides, same as `retry_or_fail`: a
                        // credentials/permission/config failure holds for
                        // every object on every instance, so it is
                        // pipeline-fatal even mid-stream. Everything else
                        // stays object-level: without an ETag a resumed read
                        // could splice two object versions, so a mid-object
                        // break cannot be retried by this owner. Poison.
                        return Err(fatal_or_poison(
                            &e,
                            format!(
                                "split {split}: reading \"{}\" failed mid-object at byte \
                                     {delivered}",
                                entry.key,
                            ),
                            PoisonKind::Undecodable,
                            format!(
                                "split {split}: read of \"{}\" failed mid-object at byte \
                                 {delivered} and the store reports no ETag to pin a \
                                 resumed read to: {}",
                                entry.key,
                                super::error::bounded_reason(&e)
                            ),
                        ));
                    }
                    retry_or_fail(split, entry, &e, delivered, &mut budget, counters).await?;
                    continue 'attempts;
                }
                None => return Ok(true),
            }
        }
    }
}

/// The object version a part from `origin` reads, `None` for the key.
fn version_of(origin: &Origin) -> Option<String> {
    match origin {
        Origin::Notification { version, .. } => version.clone(),
        Origin::Lister => None,
    }
}

/// HEAD `path` after the store refused a read at byte `delivered` pinned to
/// `pinned` (see [`is_overwrite`](crate::source::error::is_overwrite)), and report
/// what the key holds now.
///
/// A HEAD answering the pinned ETag poisons the unit as `EtagDrift`, since
/// re-enqueueing at the same content would fail the same way. Any other
/// answer, an absent ETag included, is [`SplitFailure::Overwritten`]. A HEAD
/// that fails is classified as a read is: 404 poisons, 401 and 403 are
/// fatal, and a transient failure is retried on a budget and schedule of its
/// own, the same as a read's. Its reason says the HEAD failed.
#[expect(
    clippy::too_many_arguments,
    reason = "internal seam beside the read loops, which carry the same context"
)]
async fn head_after_overwrite(
    split: &LaneLabel,
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    entry: &ObjectEntry,
    pinned: &str,
    delivered: u64,
    retry_base: Duration,
    counters: Option<&FetchCounters>,
) -> SplitFailure {
    let mut budget = RetryBudget::new(retry_base);
    loop {
        match store.head(path).await {
            Ok(meta) => {
                let etag = meta.e_tag.map(quoted);
                if etag.as_deref() == Some(pinned) {
                    return SplitFailure::Poison(
                        PoisonKind::EtagDrift,
                        format!(
                            "split {split}: the store refused reading \"{}\" at byte \
                             {delivered} under its ETag pin, and the object still reports the \
                             ETag {pinned}",
                            entry.key
                        ),
                    );
                }
                return SplitFailure::Overwritten(Box::new(Overwrite {
                    key: entry.key.clone(),
                    etag,
                    size: meta.size,
                    last_modified_ms: event_time_ms(meta.last_modified.timestamp_millis()),
                }));
            }
            Err(e) => {
                if let Err(failure) =
                    retry_or_fail(split, entry, &e, delivered, &mut budget, counters).await
                {
                    let headed = |reason: String| {
                        format!("{reason} (the HEAD after the store refused the pinned read)")
                    };
                    return match failure {
                        SplitFailure::Poison(kind, reason) => {
                            SplitFailure::Poison(kind, headed(reason))
                        }
                        SplitFailure::Fatal(e) => SplitFailure::Fatal(e.map_reason(headed)),
                        other => other,
                    };
                }
            }
        }
    }
}

/// The store path of a listed object, under the exact key the listing gave.
///
/// `Path::from` would read the key as unencoded parts and percent-encode `%`,
/// `#`, `[`, non-ASCII and other reserved bytes, addressing a different
/// object. A key that is not [`addressable`](crate::connector::addressable)
/// cannot be read, or would be read under another key, and poisons the unit.
fn object_path(split: &LaneLabel, entry: &ObjectEntry) -> Result<Path, SplitFailure> {
    match Path::parse(&entry.key) {
        Ok(path) if path.as_ref() == entry.key => Ok(path),
        parsed => {
            let why = parsed.map_or_else(
                |e| e.to_string(),
                |path| format!("the object store would read \"{path}\" in its place"),
            );
            Err(SplitFailure::Poison(
                PoisonKind::NotFound,
                format!(
                    "split {split}: \"{}\" is not an object key: {why}",
                    entry.key
                ),
            ))
        }
    }
}

/// The lister's publish schedule: from `base`, doubling to
/// [`BACKOFF_CAP`], without jitter. The lister bounds it at
/// [`LISTER_PUBLISH_ATTEMPTS`](crate::source::lister::LISTER_PUBLISH_ATTEMPTS).
pub(crate) const fn retry_backoff(base: Duration) -> Backoff {
    Backoff::new(base, BACKOFF_CAP)
}

/// The schedule of a request to a store: [`retry_backoff`] with each wait
/// shortened at random by up to [`DEFAULT_JITTER`] of it, bounded at
/// [`MAX_ATTEMPTS`]. Each request seeds its own jitter, so the clients of one
/// store that fail together retry apart.
const fn read_backoff(base: Duration) -> Backoff {
    retry_backoff(base)
        .with_jitter(DEFAULT_JITTER)
        .with_fresh_seed()
}

/// One request's attempt count and the schedule it paces, started together.
pub(crate) struct RetryBudget {
    /// The attempts that failed so far.
    pub(crate) attempt: u32,
    backoff: Backoff,
}

impl RetryBudget {
    pub(crate) const fn new(retry_base: Duration) -> Self {
        Self {
            attempt: 0,
            backoff: read_backoff(retry_base),
        }
    }

    /// Count a failed attempt and return the wait before the next one, or
    /// `None` when that was the last of [`MAX_ATTEMPTS`].
    pub(crate) fn next_wait(&mut self) -> Option<Duration> {
        self.attempt += 1;
        (self.attempt < MAX_ATTEMPTS).then(|| self.backoff.next_delay())
    }
}

/// The failure of a read that cannot go on. A credentials or config failure
/// holds for every object, so it fails the pipeline with an error whose
/// reason is `fatal` and whose source is `e`; any other poisons this object
/// with `kind` and `poison`.
fn fatal_or_poison(
    e: &object_store::Error,
    fatal: String,
    kind: PoisonKind,
    poison: String,
) -> SplitFailure {
    if super::error::is_pipeline_fatal(e) {
        SplitFailure::Fatal(super::error::store_failure(ErrorClass::Fatal, fatal, e))
    } else {
        SplitFailure::Poison(kind, poison)
    }
}

/// Count an attempt on `budget` and wait its next delay for a retryable
/// error; escalate non-retryable classes and exhausted budgets.
///
/// Escalation splits by scope: credentials/config failures are pipeline
/// [`Fatal`](SplitFailure::Fatal). Everything else is object-level
/// [`Poison`](SplitFailure::Poison), handled by handing the split back: a
/// deleted or overwritten object (`NotFound`, a failed `if_match`
/// precondition), or a read that keeps failing past the attempt budget.
async fn retry_or_fail(
    split: &LaneLabel,
    entry: &ObjectEntry,
    e: &object_store::Error,
    delivered: u64,
    budget: &mut RetryBudget,
    counters: Option<&FetchCounters>,
) -> Result<(), SplitFailure> {
    if classify_store_error(e) != ErrorClass::Retryable {
        let doing = format!(
            "split {split}: reading \"{}\" failed at byte {delivered}",
            entry.key
        );
        let poison = format!("{doing}: {}", super::error::bounded_reason(e));
        return Err(fatal_or_poison(
            e,
            doing,
            super::error::classify_poison(e),
            poison,
        ));
    }
    let Some(delay) = budget.next_wait() else {
        return Err(SplitFailure::Poison(
            PoisonKind::RetriesExhausted,
            format!(
                "split {split}: reading \"{}\" still failing at byte {delivered} after \
             {MAX_ATTEMPTS} attempts: {}",
                entry.key,
                super::error::bounded_reason(e)
            ),
        ));
    };
    tracing::warn!(
        split = %split,
        key = %entry.key,
        attempt = budget.attempt,
        delivered,
        error = %super::error::bounded_reason(e),
        "transient object read failure; backing off and resuming with a ranged get"
    );
    // Tokio's own timer, so a frozen test clock cannot hold a retrying
    // read.
    tokio::time::sleep(delay).await;
    // Counted once the backoff ends, so a fetcher aborted while it waits
    // counts no attempt it never made.
    if let Some(counters) = counters {
        counters.get_retried();
    }
    Ok(())
}

#[expect(
    clippy::disallowed_methods,
    reason = "a fetcher task ends when the test aborts it or the test's runtime drops"
)]
#[cfg(test)]
mod tests;
