//! Sink abstraction: pipeline threads encode, shard workers batch and
//! write.
//!
//! The division of labour (ADR-0006):
//!
//! - **Pipeline threads** route each record to a shard, then run the
//!   sink's [`ChunkEncoder`] inside the chain's terminal stage, accumulating
//!   encoded rows into small [`EncodedChunk`] frames per shard and
//!   `try_send`ing them into bounded per-shard queues. The send never
//!   blocks; a full queue surfaces as backpressure. Routing has two tiers
//!   over one seam: meta-only [`ShardRouter`] (the default
//!   [`KeyHashRouter`] uses the key hash, else a stable partition hash) or
//!   record-aware [`RecordRouter`] for payload-derived shard affinity.
//! - **Shard workers** (tokio tasks) merge chunks from all pipeline
//!   threads into full-size batches, seal on `max_rows` / `max_bytes` /
//!   `linger`, and dispatch up to `inflight.max_per_shard` concurrent
//!   [`ShardWriter::write_batch`] calls rotating across healthy replicas.
//!   Merging at the worker keeps batches large regardless of the pipeline
//!   thread count.
//!
//! A connector implements [`ChunkEncoder`] (CPU half) and [`ShardWriter`]
//! (I/O half), and may ship a [`RecordRouter`] when the target's sharding
//! is payload-derived and a [`FrameCodec`] when its wire form is a coded
//! version of the encoded rows; the framework owns everything between them.

mod breaker;
mod bundle;
mod config;
mod failures;
mod pool;
#[cfg(test)]
mod pool_tests;
mod queue;
mod worker;

pub(crate) use bundle::label_shape_mismatch;
pub use bundle::{SinkBundle, SinkParts, default_replica_labels};
pub use config::{
    BatchSection, BreakerSection, BreakerSectionError, InflightSection, QueueSection, RetrySection,
    RetrySectionError, SinkPoolConfig, SinkPoolConfigError,
};
pub(crate) use failures::{SinkFailures, SinkRefusal};
pub use pool::DrainReport;
pub(crate) use pool::SinkPool;
#[cfg(all(test, not(loom)))]
pub(crate) use queue::test_chunk;
pub use queue::{ChunkSendError, ShardQueues, shard_queues};

/// Boxed sink drain hook: budget in, report out. Produced by sink
/// assemblies (wrapping [`SinkPool::drain`]), consumed once at shutdown by
/// the pipeline runtime.
pub(crate) type SinkDrainFn = Box<
    dyn FnOnce(std::time::Duration) -> std::pin::Pin<Box<dyn Future<Output = DrainReport> + Send>>
        + Send,
>;

/// How long one sink's readiness probe, or one round of its check, may take.
/// The runtime counts a probe with no answer by then as failed, and a check
/// as unable to tell. A check that reads its remote in several steps can
/// divide this between them.
pub const CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long [`endpoint_probe`] waits for one replica's answer. The time
/// counts from when that replica's probe starts. A replica with no answer by
/// then fails the probe with an error that names it, so one silent replica
/// ends the probe at this bound. Replicas that each answer slowly, but within
/// it, can still take the whole probe past [`CHECK_TIMEOUT`] at a large store
/// size, and that error names only the sink.
pub const REPLICA_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

const _: () = assert!(REPLICA_PROBE_TIMEOUT.as_secs() < CHECK_TIMEOUT.as_secs());

/// The most replicas a sink's probe asks at once. It bounds the requests and
/// threads a probe has in flight at any store size, and at 40 ms an answer
/// it probes 1000 replicas in under 2 seconds.
pub const REPLICAS_AT_ONCE: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(32).expect("non-zero");

/// Boxed, repeatable sink connectivity probe (readiness). The runtime
/// probes at startup and then periodically, driving the sinks-connected
/// half of `/readyz`. The runtime counts a probe with no answer within
/// [`CHECK_TIMEOUT`] as failed.
pub type SinkProbeFn = Box<
    dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send>> + Send + Sync,
>;

/// Boxed, repeatable check that what a sink read from its remote when it was
/// built still holds, such as a layout it places rows by. The runtime runs it
/// with the readiness probes.
///
/// `Ok` means it holds. An [`ErrorClass::Fatal`](crate::error::ErrorClass)
/// error means it no longer does: the sink starts no further write, each
/// batch it holds or receives is abandoned without another attempt, so its
/// data replays after a restart, and the run fails with the error's text. A
/// write already in progress runs to its end. Any other class, a panic, or no
/// answer within [`CHECK_TIMEOUT`] means the check could not tell: `/readyz`
/// reports not ready until a later round passes.
pub type SinkCheckFn = SinkProbeFn;

/// Build a [`SinkProbeFn`] that probes every replica of every shard in
/// `shard_endpoints` (indexed `[shard][replica]`) via
/// [`ShardWriter::probe`], up to [`REPLICAS_AT_ONCE`] at a time. The first
/// failure to arrive ends the probe and drops the probes still running. The
/// runtime bounds the whole probe by the sink's [`CHECK_TIMEOUT`]. This is
/// the readiness probe [`SinkParts::with_probe`](crate::sink::SinkParts::with_probe)
/// expects.
/// Back `writer` with an independent probe client set, never the insert
/// clients (see [`SinkParts::probe`](crate::sink::SinkParts)).
///
/// `labels` names each replica, in the same `[shard][replica]` shape: pass
/// the labels the sink's metrics use. A replica's failure has its reason
/// prefixed with `replica <label>: `. A replica with no answer within
/// [`REPLICA_PROBE_TIMEOUT`] fails the probe `Retryable`, as
/// `replica <label> did not answer within <seconds>s`.
///
/// # Panics
///
/// When `labels` does not have the shape of `shard_endpoints`. The returned
/// probe panics when polled outside a tokio runtime, or on one without its
/// timer enabled, since each replica's probe runs as a task under a timeout.
pub fn endpoint_probe<W>(
    writer: W,
    shard_endpoints: std::sync::Arc<Vec<Vec<W::Endpoint>>>,
    labels: Vec<Vec<String>>,
) -> SinkProbeFn
where
    W: ShardWriter + Clone,
{
    if let Some(mismatch) = bundle::label_shape_mismatch("labels", &labels, &shard_endpoints) {
        panic!("endpoint_probe: {mismatch}");
    }
    let labels = std::sync::Arc::new(labels);
    Box::new(move || {
        let writer = writer.clone();
        let shard_endpoints = std::sync::Arc::clone(&shard_endpoints);
        let labels = std::sync::Arc::clone(&labels);
        Box::pin(async move {
            let places: Vec<(usize, usize)> = shard_endpoints
                .iter()
                .enumerate()
                .flat_map(|(shard, replicas)| (0..replicas.len()).map(move |r| (shard, r)))
                .collect();
            crate::task::try_at_once(
                "sink-probe-replica",
                REPLICAS_AT_ONCE,
                places,
                |(shard, replica)| {
                    let writer = writer.clone();
                    let shard_endpoints = std::sync::Arc::clone(&shard_endpoints);
                    let labels = std::sync::Arc::clone(&labels);
                    async move {
                        let probe = writer.probe(&shard_endpoints[shard][replica]);
                        let label = &labels[shard][replica];
                        match tokio::time::timeout(REPLICA_PROBE_TIMEOUT, probe).await {
                            Ok(answer) => answer.map_err(|e| {
                                e.map_reason(|reason| format!("replica {label}: {reason}"))
                            }),
                            Err(_) => Err(SinkError::retryable(format!(
                                "replica {label} did not answer within {}s",
                                REPLICA_PROBE_TIMEOUT.as_secs()
                            ))),
                        }
                    }
                },
            )
            .await
            .map(drop)
        })
    })
}

use crate::checkpoint::AckSet;
use crate::deser::{BytesPassthrough, Owned, RecFamily};
use crate::error::SinkError;
use crate::metrics::Meter;
use crate::record::{Record, RecordMeta};
use bytes::{Bytes, BytesMut};
use std::time::Instant;

/// A small frame of encoded rows produced on a pipeline thread, the unit
/// shipped over the per-shard queues. Wire frames are concatenable, so
/// workers accumulate chunks without re-encoding. A frame is one of three
/// things:
///
/// - headerless rows appended back-to-back (RowBinary);
/// - one complete, self-describing block (ClickHouse Native);
/// - a unit the sink's [`FrameCodec`] made from one of those, which decodes
///   on its own.
///
/// In every case, frames concatenated in seal order form a legal body.
///
/// Teardown safety: `acks` is an [`AckSet`]. Dropping a chunk anywhere
/// (a closed queue, an aborted worker, a parked chunk at teardown) fails
/// its batches so their offsets never commit; only a completed durable
/// write delivers them.
///
/// Its `Debug` gives `frame` as a length, so formatting a chunk never prints
/// record content.
pub struct EncodedChunk {
    /// Encoded rows in the sink's wire format, after the sink's
    /// [`FrameCodec`] when it has one.
    pub frame: Bytes,
    /// The frame's length as the encoder wrote it, before any codec. Equal
    /// to `frame.len()` when the sink has no codec. The in-flight budget and
    /// [`BatchSection::max_bytes`] count this length.
    pub raw_len: usize,
    /// Number of rows in `frame`.
    pub rows: u32,
    /// Acknowledgment handles of the source batches represented in
    /// `frame`. Consecutive records usually share a batch, so this stays
    /// short (the encoder dedupes consecutive identical handles).
    pub acks: AckSet,
    /// When the oldest record in `frame` entered the terminal stage
    /// (ingest-basis end-to-end latency).
    pub oldest_ingest: Instant,
    /// Smallest record event time in `frame`, milliseconds since the epoch,
    /// or [`crate::record::NO_EVENT_TIME_MS`] when no record in `frame` has
    /// one (event-basis end-to-end latency).
    pub oldest_event_ms: i64,
}

impl std::fmt::Debug for EncodedChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedChunk")
            .field("frame_len", &self.frame.len())
            .field("raw_len", &self.raw_len)
            .field("rows", &self.rows)
            .field("acks", &self.acks)
            .field("oldest_ingest", &self.oldest_ingest)
            .field("oldest_event_ms", &self.oldest_event_ms)
            .finish()
    }
}

/// The CPU half of a sink connector: appends each record, in the sink's wire
/// format, to the chunk that shard workers batch and write. A row format
/// writes each record in [`encode`](Self::encode). A columnar format buffers
/// rows and writes a whole block in [`finish_chunk`](Self::finish_chunk), and
/// [`buffered_bytes`](Self::buffered_bytes) counts the buffered rows toward
/// the chunk's target size. A [`PayloadEncoder`] writes one message body
/// instead.
///
/// Runs on pipeline threads inside the chain's terminal stage; must not
/// perform I/O. Family-generic and dyn-compatible, like
/// [`Deserializer`](crate::deser::Deserializer).
pub trait ChunkEncoder<F: RecFamily>: Send {
    /// Append `rec`'s encoding to `buf`. Errors are record-level and
    /// subject to the sink stage's `ErrorPolicy`. Errors of
    /// [`ErrorClass::Fatal`](crate::error::ErrorClass::Fatal) stop the
    /// pipeline regardless of policy; fatal means the encoder itself is
    /// broken (e.g. the row type cannot match the target schema), so every
    /// subsequent record would fail identically.
    ///
    /// The stage logs the error's text for a skipped record and uses it as
    /// the pipeline's failure reason, so an encoder keeps the record's
    /// content out of it.
    ///
    /// A serializer that takes an `io::Write` writes into `buf` through
    /// [`PayloadWriter`].
    ///
    /// # Errors
    ///
    /// The stage rolls back the record's partial encoding. Under `Skip` it
    /// counts and skips the record, unless the error is
    /// [`ErrorClass::Fatal`](crate::error::ErrorClass::Fatal); every other
    /// case stops the pipeline.
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError>;

    /// Bytes the encoder is holding internally that have **not** yet been
    /// flushed to a frame. Row formats append directly in
    /// [`encode`](Self::encode) and buffer nothing, so the default is `0`.
    /// Columnar formats (which must transpose a whole block before any bytes
    /// exist) return the approximate size of the block under assembly; the
    /// terminal stage adds this to the shard buffer length when deciding
    /// whether to seal a chunk, so a columnar block still respects
    /// [`ChunkConfig::target_bytes`](crate::ops::ChunkConfig).
    fn buffered_bytes(&self) -> usize {
        0
    }

    /// Finalize the pending chunk: flush any internally-buffered rows into
    /// `buf` as exactly **one** complete, self-describing wire frame, leaving
    /// the encoder empty and ready for the next chunk. Row formats already
    /// wrote every row in [`encode`](Self::encode), so the default is a
    /// no-op. The terminal stage calls this immediately before it seals each
    /// [`EncodedChunk`] (in steady state, on data lulls, and at drain), so a
    /// columnar encoder's buffered rows are not silently dropped.
    ///
    /// An `Err` is fatal (a broken encoder, not a bad record). The stage
    /// discards whatever the failed call wrote and ships no partial frame.
    /// The stop it triggers is asynchronous, so the chunk stays open and a
    /// later seal may call `finish_chunk` again for it, by which point the
    /// chunk may hold rows the failed call never saw. Return `Ok` only from a
    /// call whose frame carries every row the chunk holds. The stage discards
    /// what the call wrote and not the row count, so an encoder that had
    /// already moved its rows into `buf` when it failed re-encodes them, and
    /// keeps failing until it can. Rows no call finalizes have their acknowledgments fail on
    /// teardown, so the data replays.
    ///
    /// Because a Native block concatenates with the blocks around it, each
    /// `finish_chunk` frame is independently valid, so workers still
    /// accumulate frames without re-encoding.
    ///
    /// # Errors
    ///
    /// Any error stops the pipeline; see above.
    fn finish_chunk(&mut self, buf: &mut BytesMut) -> Result<(), SinkError> {
        let _ = buf;
        Ok(())
    }
}

/// Encodes one record as one payload that a reader decodes on its own, such
/// as a message body. A message sink can wrap it to write any format that
/// implements it.
///
/// A payload carries no delimiter between records, no key and no headers.
/// The sink that sends it adds those. A [`ChunkEncoder`] writes a row of a
/// chunk instead, and for some formats a row differs from a payload: a
/// Protobuf row is length-prefixed and an Avro row sits in a container file.
///
/// It runs on pipeline threads and must not perform I/O. Family-generic and
/// dyn-compatible, like [`ChunkEncoder`].
pub trait PayloadEncoder<F: RecFamily>: Send {
    /// Append `rec`'s payload to `out`, after any bytes already there.
    ///
    /// # Errors
    ///
    /// A record-level error, for a record this encoder cannot write, follows
    /// the sink stage's `ErrorPolicy`. An
    /// [`ErrorClass::Fatal`](crate::error::ErrorClass::Fatal) error stops the
    /// pipeline whatever the policy; it means the encoder itself is broken, so
    /// every later record would fail the same way. These are the classes
    /// [`ChunkEncoder::encode`] returns.
    ///
    /// The error's text reaches logs, so it leaves the record's content out.
    /// The caller owns `out` and discards what a failed call wrote.
    ///
    /// A serializer that takes an `io::Write` writes into `out` through
    /// [`PayloadWriter`].
    fn encode<'buf>(
        &mut self,
        rec: &Record<F::Rec<'buf>>,
        out: &mut BytesMut,
    ) -> Result<(), SinkError>;
}

/// Writes each payload as it came, so raw bytes reach a message sink
/// unchanged.
impl PayloadEncoder<Owned<Vec<u8>>> for BytesPassthrough {
    fn encode(&mut self, rec: &Record<Vec<u8>>, out: &mut BytesMut) -> Result<(), SinkError> {
        out.extend_from_slice(&rec.payload);
        Ok(())
    }
}

/// An [`io::Write`](std::io::Write) that appends to a `BytesMut`, for an
/// encoder that writes through a serializer taking one, such as
/// `serde_json::to_writer(PayloadWriter::new(out), &value)`. Every write
/// appends the whole slice and succeeds.
///
/// `bytes`' `BufMut::writer` serves too, at more cost per write, and a
/// serializer makes many small writes per record.
///
/// # Examples
///
/// ```
/// use spate_core::bytes::BytesMut;
/// use spate_core::sink::PayloadWriter;
///
/// let mut out = BytesMut::new();
/// serde_json::to_writer(PayloadWriter::new(&mut out), &["a", "b"]).unwrap();
/// assert_eq!(&out[..], br#"["a","b"]"#);
/// ```
pub struct PayloadWriter<'a> {
    out: &'a mut BytesMut,
}

impl<'a> PayloadWriter<'a> {
    /// A writer that appends to `out`, after any bytes already there.
    pub fn new(out: &'a mut BytesMut) -> Self {
        PayloadWriter { out }
    }
}

impl std::io::Write for PayloadWriter<'_> {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        self.out.extend_from_slice(buf);
        Ok(())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The length only: the bytes are record content.
impl std::fmt::Debug for PayloadWriter<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PayloadWriter")
            .field("len", &self.out.len())
            .finish()
    }
}

/// Turns each sealed chunk into its wire form, on the pipeline thread that
/// sealed it. Compression is the usual case.
///
/// The terminal stage calls [`encode_frame`](Self::encode_frame) once per
/// sealed chunk, after the [`ChunkEncoder`] has finished it and before the
/// chunk is queued. The output becomes the chunk's frame, is stored, and is
/// never recomputed, so every write attempt of a batch, including retries,
/// sends the same bytes. The in-flight budget and
/// [`BatchSection::max_bytes`] count the chunk's length before the codec, so
/// neither depends on what a codec does.
///
/// The contract:
///
/// - The output is one unit that decodes on its own, and units concatenated
///   in seal order form a legal stream for the sink. Compressed database
///   blocks and the members of a multi-frame zstd or gzip object body both
///   fit.
/// - The output is a deterministic function of the input.
/// - A codec must not perform I/O.
/// - An instance may keep state between calls, such as a compression
///   context or a scratch buffer. The framework makes one instance per sink
///   per chain, which is one per pipeline thread, and calls it from that
///   thread only.
/// - The terminal stage copies the returned slice before the next call.
/// - An `Err` stops the pipeline whatever its [`ErrorClass`]. Nothing ships
///   for the chunk; its rows and acknowledgments stay in the shard buffer,
///   and they fail on teardown if no later call succeeds.
///
/// The `Sync` bound keeps [`SinkHandoff`], the terminal stage that holds the
/// codec, `Sync`.
///
/// [`ErrorClass`]: crate::error::ErrorClass
/// [`SinkHandoff`]: crate::ops::SinkHandoff
///
/// # Examples
///
/// A codec that writes each chunk's length before it:
///
/// ```
/// use spate_core::error::SinkError;
/// use spate_core::sink::{FrameCodec, FrameCodecFactory};
///
/// #[derive(Default)]
/// struct LengthPrefix {
///     out: Vec<u8>,
/// }
///
/// impl FrameCodec for LengthPrefix {
///     fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
///         self.out.clear();
///         let len = u32::try_from(chunk.len())
///             .map_err(|_| SinkError::fatal("chunk longer than u32::MAX"))?;
///         self.out.extend_from_slice(&len.to_le_bytes());
///         self.out.extend_from_slice(chunk);
///         Ok(&self.out)
///     }
/// }
///
/// let factory = FrameCodecFactory::new(|| Box::new(LengthPrefix::default()));
/// let mut codec = factory.make();
/// assert_eq!(codec.encode_frame(b"ab").unwrap(), b"\x02\x00\x00\x00ab");
/// ```
pub trait FrameCodec: Send + Sync {
    /// Code one finished chunk, returning the frame to ship.
    ///
    /// # Errors
    ///
    /// Any error stops the pipeline; see the trait's contract.
    fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError>;
}

/// Makes the [`FrameCodec`] instances for one sink: one per chain. Cloning
/// shares the factory.
///
/// The closure is `RefUnwindSafe`, so the factory, and a sink type that holds
/// one, stays `UnwindSafe` and `RefUnwindSafe`.
///
/// A closure that captures state which is not `RefUnwindSafe` wraps it in
/// [`AssertUnwindSafe`](std::panic::AssertUnwindSafe) and reaches it through
/// deref, as in `let state: &T = &wrapper;`. From edition 2021 a closure
/// that names `wrapper.0` captures only the inner field, which loses the
/// wrapper and fails the bound.
#[derive(Clone)]
pub struct FrameCodecFactory(std::sync::Arc<dyn MakeFrameCodec>);

/// The closure a [`FrameCodecFactory`] wraps.
trait MakeFrameCodec: Fn() -> Box<dyn FrameCodec> + Send + Sync + std::panic::RefUnwindSafe {}

impl<T> MakeFrameCodec for T where
    T: Fn() -> Box<dyn FrameCodec> + Send + Sync + std::panic::RefUnwindSafe
{
}

impl FrameCodecFactory {
    /// Wrap `make`, which builds one codec instance per call.
    pub fn new(
        make: impl Fn() -> Box<dyn FrameCodec> + Send + Sync + std::panic::RefUnwindSafe + 'static,
    ) -> Self {
        FrameCodecFactory(std::sync::Arc::new(make))
    }

    /// Build a fresh codec instance.
    #[must_use]
    pub fn make(&self) -> Box<dyn FrameCodec> {
        (self.0)()
    }
}

impl std::fmt::Debug for FrameCodecFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FrameCodecFactory")
    }
}

/// A batch sealed by a shard worker, ready to write. Frames concatenate to
/// the full wire payload (a stream of one or more self-describing blocks for
/// block formats like ClickHouse Native).
#[derive(Debug)]
pub struct SealedBatch {
    /// Encoded frames, in order.
    pub frames: Vec<Bytes>,
    /// Total rows across `frames`.
    pub rows: u64,
    /// Total bytes the encoder wrote for `frames`: the sum of each chunk's
    /// [`EncodedChunk::raw_len`], which exceeds the frames' length when the
    /// sink's [`FrameCodec`] compresses.
    pub bytes: u64,
    /// Deterministic-within-a-session batch identity. Retries of the same
    /// sealed batch (including on other replicas) reuse the same token,
    /// so sinks with server-side deduplication windows treat them as
    /// idempotent. Crash replay produces different tokens, barring an
    /// improbable cross-run collision (documented at-least-once semantics).
    pub dedup_token: String,
}

/// What the builder hands a sink writer for its own metric families, through
/// [`ShardWriter::attach_metrics`].
#[derive(Debug)]
#[non_exhaustive]
pub struct SinkMetricsCtx {
    /// Scoped `spate_<component_type>_sink_*` and pre-labeled with the
    /// standard `pipeline`/`component`/`component_type`. `None` when the
    /// sink's [`component_type`](crate::sink::SinkParts::component_type)
    /// cannot scope a family: `"custom"` (reserved for pipeline-author
    /// metrics) or a reserved root opts out silently, and a value that begins
    /// with a reserved root or is malformed is logged and also yields `None`.
    pub meter: Option<Meter>,
}

impl SinkMetricsCtx {
    /// Context carrying `meter`. Connectors outside this crate construct it
    /// here, as the struct is `#[non_exhaustive]`.
    ///
    /// # Examples
    ///
    /// ```
    /// use spate_core::metrics::{Meter, render_local};
    /// use spate_core::sink::SinkMetricsCtx;
    ///
    /// let meter = Meter::new("orders", "sink", "probe").with_namespace("probe");
    /// let cx = SinkMetricsCtx::new(Some(meter));
    /// let meter = cx.meter.expect("a scoped Meter");
    /// let text = render_local(|| meter.counter("writes_total", &[]).increment(1));
    /// assert!(text.contains("spate_probe_writes_total{"));
    /// ```
    #[must_use]
    pub fn new(meter: Option<Meter>) -> Self {
        SinkMetricsCtx { meter }
    }
}

/// The I/O half of a sink connector: writes one sealed batch to one
/// replica endpoint. Returning `Ok` is the durable-ack point; only then
/// may the framework resolve the batch's acknowledgments.
pub trait ShardWriter: Send + Sync + 'static {
    /// A connected replica endpoint (e.g. one HTTP client per replica).
    type Endpoint: Send + Sync + 'static;

    /// Receive the [`SinkMetricsCtx`] for the writer's own metric families.
    /// Called once by the builder before the writer is shared across shard
    /// workers; resolve handles here and store them (they are `Arc`-backed, so
    /// `write_batch`'s `&self` can touch them). See [`SinkMetricsCtx::meter`]
    /// for when it carries no `Meter`. The default ignores it.
    fn attach_metrics(&mut self, _cx: SinkMetricsCtx) {}

    /// Write `batch` to `endpoint` durably.
    ///
    /// **Bound it.** The framework puts no bound on this call. At the drain
    /// deadline the write task is aborted, which only lands if this future is
    /// at an await point. A client with no request timeout turns every
    /// shutdown into a wait for the deadline. One that blocks its thread
    /// between awaits cannot be aborted at all, and blocked calls on every
    /// I/O worker keep the deadline from firing, so the shutdown hangs.
    /// Give the underlying client a request timeout and let the framework's
    /// retry policy handle the failure.
    ///
    /// # Errors
    ///
    /// The sink logs the error and retries the same sealed batch with backoff
    /// while the error is [`Retryable`](crate::error::ErrorClass::Retryable),
    /// up to `retry.max_attempts` when that is set. Any other class, or a
    /// retryable error on the last allowed attempt, abandons the batch and
    /// fails its acknowledgments, so its records replay after a restart.
    fn write_batch(
        &self,
        endpoint: &Self::Endpoint,
        batch: &SealedBatch,
    ) -> impl Future<Output = Result<(), SinkError>> + Send;

    /// Connectivity probe for readiness. Defaults to healthy.
    ///
    /// Under [`endpoint_probe`], the future is dropped once it has run for
    /// [`REPLICA_PROBE_TIMEOUT`] without an answer.
    ///
    /// # Errors
    ///
    /// The runtime logs the error, reports the sinks as not connected on
    /// `/readyz`, and probes again sooner than after a success. A sink's
    /// probes that have not all answered within [`CHECK_TIMEOUT`] fail the
    /// same way.
    fn probe(
        &self,
        endpoint: &Self::Endpoint,
    ) -> impl Future<Output = Result<(), SinkError>> + Send {
        let _ = endpoint;
        async { Ok(()) }
    }
}

/// A writer that accepts every batch and writes nothing.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
#[derive(Debug)]
pub struct NullWriter;

#[cfg(any(test, feature = "testing"))]
impl ShardWriter for NullWriter {
    type Endpoint = ();

    async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }
}

/// Routes records to shards on metadata alone, the **meta-only tier** of
/// sink routing. Pure and cheap; called per record on pipeline threads.
///
/// Every `ShardRouter` is also a [`RecordRouter`] for every record family
/// through a blanket bridge, so meta-only routers plug into the same
/// builder seam unchanged. Implement [`RecordRouter`] directly instead
/// when routing needs the payload.
pub trait ShardRouter: Send + Sync {
    /// The shard index in `0..num_shards` for a record.
    fn route(&self, meta: &RecordMeta, num_shards: usize) -> usize;
}

/// Default router: key hash modulo shards, falling back to the source
/// partition for keyless records (keeps a partition's keyless records
/// together and the distribution stable).
#[derive(Clone, Copy, Debug, Default)]
pub struct KeyHashRouter;

impl ShardRouter for KeyHashRouter {
    #[inline]
    fn route(&self, meta: &RecordMeta, num_shards: usize) -> usize {
        debug_assert!(num_shards > 0);
        let h = meta
            .key_hash
            .unwrap_or_else(|| u64::from(meta.partition.0).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        (h % num_shards as u64) as usize
    }
}

/// Routes records to shards with access to the full record, the
/// **record-aware tier** of sink routing. Pure and cheap; called once per
/// record on pipeline threads, strictly before encoding. It must
/// not perform I/O, block, or allocate per call. Family-generic and
/// dyn-compatible, like [`ChunkEncoder`].
///
/// The two tiers share one seam:
///
/// - **Meta-only** ([`ShardRouter`]): routes on [`RecordMeta`] alone (key
///   hash, source partition). The default [`KeyHashRouter`] lives here.
///   Every `ShardRouter` is automatically a `RecordRouter` for every
///   family through a blanket bridge, so meta-only routers plug into the
///   same builder seam unchanged.
/// - **Record-aware** (this trait): routes on the payload itself.
///   Required when shard affinity derives from a field of the terminal
///   record type (e.g. matching a sink cluster's own sharding expression),
///   and the only way to route `flat_map` children independently, since
///   children inherit their parent's [`RecordMeta`] and a meta-only router
///   colocates them.
///
/// The router sees the record exactly as the [`ChunkEncoder`] will (after
/// every transform), so a routing key must survive to the terminal record
/// type. A router may hold state (a weights table, an atomic counter);
/// `&self` plus interior mutability covers stateful strategies.
///
/// A router must also be **total**: return a shard index for every record
/// and never panic. Routing has no per-record error policy; a record
/// either has a well-defined shard or the router picks a deterministic
/// fallback. Unlike an encoder error, which honors the sink
/// stage's Skip/Fail policy, a router panic fails the in-flight batch and
/// stops the pipeline; restart then replays the same record, so a
/// payload-dependent panic is a deterministic crash loop until a code fix
/// ships.
///
/// # Examples
///
/// A record-aware router over an owned family:
///
/// ```
/// use spate_core::deser::Owned;
/// use spate_core::record::Record;
/// use spate_core::sink::RecordRouter;
///
/// struct ByLen;
/// impl RecordRouter<Owned<Vec<u8>>> for ByLen {
///     fn route_record<'buf>(&self, rec: &Record<Vec<u8>>, num_shards: usize) -> usize {
///         rec.payload.len() % num_shards
///     }
/// }
/// ```
///
/// Implement **either** this trait **or** [`ShardRouter`], never both;
/// the bridge makes implementing both a coherence overlap:
///
/// ```compile_fail,E0119
/// use spate_core::deser::Owned;
/// use spate_core::record::{Record, RecordMeta};
/// use spate_core::sink::{RecordRouter, ShardRouter};
///
/// struct Both;
/// impl ShardRouter for Both {
///     fn route(&self, _: &RecordMeta, _: usize) -> usize { 0 }
/// }
/// impl RecordRouter<Owned<Vec<u8>>> for Both {
///     fn route_record<'buf>(&self, _: &Record<Vec<u8>>, _: usize) -> usize { 0 }
/// }
/// ```
pub trait RecordRouter<F: RecFamily>: Send + Sync {
    /// The shard index in `0..num_shards` for `rec`. Must be
    /// `< num_shards`; the terminal stage indexes its shard buffers
    /// directly with the result.
    fn route_record<'buf>(&self, rec: &Record<F::Rec<'buf>>, num_shards: usize) -> usize;
}

/// Bridge: every meta-only [`ShardRouter`] routes any record family by
/// ignoring the payload and delegating to [`ShardRouter::route`] on the
/// record's metadata.
impl<F: RecFamily, R: ShardRouter> RecordRouter<F> for R {
    #[inline]
    fn route_record<'buf>(&self, rec: &Record<F::Rec<'buf>>, num_shards: usize) -> usize {
        self.route(&rec.meta, num_shards)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    /// Each write appends after what `out` already holds, and reports the
    /// whole slice written.
    #[test]
    fn a_payload_writer_appends_every_write() {
        use std::io::Write as _;
        let mut out = BytesMut::from(&b"head:"[..]);
        let mut w = PayloadWriter::new(&mut out);
        assert_eq!(w.write(b"ab").unwrap(), 2);
        w.write_all(b"cd").unwrap();
        w.flush().unwrap();
        assert_eq!(format!("{w:?}"), "PayloadWriter { len: 9 }");
        assert_eq!(&out[..], b"head:abcd");
    }

    /// A serializer writing through it produces the same bytes as into a
    /// `Vec`.
    #[test]
    fn serde_json_writes_through_a_payload_writer() {
        let value = serde_json::json!({ "id": "o-1", "items": [1, 2.5, null], "ok": true });
        let mut out = BytesMut::new();
        serde_json::to_writer(PayloadWriter::new(&mut out), &value).unwrap();
        assert_eq!(&out[..], serde_json::to_vec(&value).unwrap());
    }

    /// `endpoint_probe` over a scripted writer.
    mod probe {
        use super::*;
        use crate::error::ErrorClass;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        /// A writer whose probe of each `(shard, replica)` waits 1 ms, then
        /// answers, fails or never answers, and counts the probes in flight.
        #[derive(Clone, Default)]
        struct ProbeScript {
            silent: Option<(usize, usize)>,
            failing: Option<(usize, usize)>,
            running: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
            asked: Arc<Mutex<Vec<(usize, usize)>>>,
        }

        impl ShardWriter for ProbeScript {
            type Endpoint = (usize, usize);

            async fn write_batch(
                &self,
                _: &(usize, usize),
                _: &SealedBatch,
            ) -> Result<(), SinkError> {
                Ok(())
            }

            async fn probe(&self, at: &(usize, usize)) -> Result<(), SinkError> {
                self.asked.lock().unwrap().push(*at);
                let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
                if self.silent == Some(*at) {
                    std::future::pending::<()>().await;
                }
                self.running.fetch_sub(1, Ordering::SeqCst);
                if self.failing == Some(*at) {
                    return Err(SinkError::retryable(format!("replica {at:?} refused")));
                }
                Ok(())
            }
        }

        fn places(shards: usize, replicas: usize) -> Arc<Vec<Vec<(usize, usize)>>> {
            Arc::new(
                (0..shards)
                    .map(|shard| (0..replicas).map(|replica| (shard, replica)).collect())
                    .collect(),
            )
        }

        /// A probe of `endpoints`, each replica labelled `r-{shard}-{replica}`.
        fn probe_of(writer: ProbeScript, endpoints: Arc<Vec<Vec<(usize, usize)>>>) -> SinkProbeFn {
            let labels = default_replica_labels("r", &endpoints);
            endpoint_probe(writer, endpoints, labels)
        }

        /// Long enough that a probe still waiting has hung. Time is paused,
        /// so it passes at once when nothing else can run.
        const HANG: Duration = Duration::from_secs(60);

        /// A replica that never answers keeps no other from being probed, so
        /// a failing replica after it ends the probe.
        #[tokio::test(start_paused = true)]
        async fn a_silent_replica_holds_no_other_from_the_probe() {
            let writer = ProbeScript {
                silent: Some((0, 0)),
                failing: Some((1, 0)),
                ..ProbeScript::default()
            };
            let probe = probe_of(writer, places(2, 1));
            let err = tokio::time::timeout(HANG, probe())
                .await
                .expect("the probe ends without the silent replica")
                .unwrap_err();
            assert_eq!(
                err.to_string(),
                "sink error (Retryable): replica r-1-0: replica (1, 0) refused"
            );
        }

        /// A failing replica's error keeps its class and gains its label.
        #[tokio::test(start_paused = true)]
        async fn a_failed_replica_is_named() {
            let writer = ProbeScript {
                failing: Some((1, 0)),
                ..ProbeScript::default()
            };
            let err = tokio::time::timeout(HANG, probe_of(writer, places(2, 1))())
                .await
                .expect("the probe ends")
                .unwrap_err();
            assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
            assert_eq!(err.reason(), "replica r-1-0: replica (1, 0) refused");
        }

        /// A replica that never answers fails the probe once it has waited
        /// `REPLICA_PROBE_TIMEOUT` from its own start. The silent replica is
        /// the 33rd, so it starts when the first of the 32 before it ends,
        /// 1 ms in.
        #[tokio::test(start_paused = true)]
        async fn a_silent_replica_fails_the_probe_at_its_bound() {
            let silent = REPLICAS_AT_ONCE.get();
            let writer = ProbeScript {
                silent: Some((0, silent)),
                ..ProbeScript::default()
            };
            let probe = probe_of(writer, places(1, silent + 1));
            let started = tokio::time::Instant::now();
            let err = tokio::time::timeout(HANG, probe())
                .await
                .expect("the probe ends at the replica's bound")
                .unwrap_err();
            assert_eq!(
                started.elapsed(),
                REPLICA_PROBE_TIMEOUT + Duration::from_millis(1)
            );
            assert_eq!(
                err.to_string(),
                format!("sink error (Retryable): replica r-0-{silent} did not answer within 10s")
            );
        }

        /// Labels of another shape are refused when the probe is built, here
        /// one shard short of a replica's label.
        #[test]
        #[should_panic(
            expected = "endpoint_probe: labels shape [2, 1] does not match the endpoint topology [2, 2]"
        )]
        fn probe_labels_of_another_shape_are_refused() {
            let labels = vec![vec!["a".into(), "b".into()], vec!["c".into()]];
            drop(endpoint_probe(ProbeScript::default(), places(2, 2), labels));
        }

        /// The probe asks every replica once, and no more than
        /// `REPLICAS_AT_ONCE` at a time.
        #[tokio::test(start_paused = true)]
        async fn the_probe_asks_at_most_replicas_at_once() {
            let writer = ProbeScript::default();
            let probe = probe_of(writer.clone(), places(8, 5));
            tokio::time::timeout(HANG, probe())
                .await
                .expect("every replica answers")
                .unwrap();
            assert_eq!(writer.peak.load(Ordering::SeqCst), REPLICAS_AT_ONCE.get());
            let mut asked = writer.asked.lock().unwrap().clone();
            asked.sort_unstable();
            let every: Vec<(usize, usize)> = places(8, 5).iter().flatten().copied().collect();
            assert_eq!(asked, every);
        }
    }
    use crate::checkpoint::AckRef;
    use crate::record::PartitionId;

    fn meta(key_hash: Option<u64>, partition: u32) -> RecordMeta {
        RecordMeta {
            partition: PartitionId(partition),
            offset: 0,
            event_time_ms: 0,
            key_hash,
        }
    }

    #[test]
    fn key_hash_router_uses_key_then_partition() {
        let r = KeyHashRouter;
        assert_eq!(r.route(&meta(Some(10), 0), 4), (10 % 4) as usize);
        // Keyless: stable per partition, and different partitions spread.
        let a = r.route(&meta(None, 0), 4);
        let b = r.route(&meta(None, 0), 4);
        assert_eq!(a, b);
        let spread: crate::hash::FastSet<_> = (0..16).map(|p| r.route(&meta(None, p), 4)).collect();
        assert!(spread.len() > 1, "keyless records must not all colocate");
    }

    #[test]
    fn shard_router_bridges_to_record_router_ignoring_payload() {
        let (ack, _rx) = AckRef::test_pair();
        for key_hash in [Some(10), Some(u64::MAX), None] {
            let rec = Record {
                payload: vec![1u8, 2, 3],
                meta: meta(key_hash, 3),
                ack: ack.clone(),
            };
            for n in [1usize, 2, 4, 7] {
                assert_eq!(
                    RecordRouter::<Owned<Vec<u8>>>::route_record(&KeyHashRouter, &rec, n),
                    ShardRouter::route(&KeyHashRouter, &rec.meta, n),
                    "the bridge must delegate to the meta-only route"
                );
            }
        }
    }

    #[test]
    fn record_router_is_dyn_compatible_for_a_concrete_family() {
        let _router: &dyn RecordRouter<Owned<Vec<u8>>> = &KeyHashRouter;
    }

    /// Each payload is appended as it came, after the bytes already in the
    /// buffer, including an empty payload and one holding a line feed.
    #[test]
    fn bytes_passthrough_writes_the_payload_unchanged() {
        let (ack, _rx) = AckRef::test_pair();
        for payload in [&b""[..], b"x", b"a\nb"] {
            let rec = Record {
                payload: payload.to_vec(),
                meta: meta(None, 0),
                ack: ack.clone(),
            };
            let mut out = BytesMut::from(&b"before"[..]);
            PayloadEncoder::encode(&mut BytesPassthrough, &rec, &mut out).unwrap();
            let mut want = b"before".to_vec();
            want.extend_from_slice(payload);
            assert_eq!(&out[..], &want[..]);
        }
    }

    #[test]
    fn payload_encoder_is_dyn_compatible_for_a_concrete_family() {
        let (ack, _rx) = AckRef::test_pair();
        let mut encoder: Box<dyn PayloadEncoder<Owned<Vec<u8>>>> = Box::new(BytesPassthrough);
        let rec = Record {
            payload: b"row".to_vec(),
            meta: meta(None, 0),
            ack,
        };
        let mut out = BytesMut::new();
        encoder.encode(&rec, &mut out).unwrap();
        assert_eq!(&out[..], b"row");
    }
}
