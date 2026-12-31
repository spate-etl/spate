//! Operator-chain tests: combinators, resume semantics, terminal handoff.

use super::*;
use crate::backpressure::InflightBudget;
use crate::checkpoint::{AckMsg, AckRef, AckStatus, Checkpointer};
use crate::config::{ConfigError, SectionPath};
use crate::deser::{
    Attributed, BytesPassthrough, Deserializer, EmitRecord, Owned, RecFamily, WithAttributes,
};
use crate::error::{DeserError, ErrorPolicy, SinkError};
use crate::framing::FramingContract;
use crate::metrics::names;
use crate::record::{NO_EVENT_TIME_MS, OwnedAttributes, PartitionId, RawPayload, Record};
use crate::sink::{
    ChunkEncoder, EncodedChunk, FrameCodec, FrameCodecFactory, KeyHashRouter, RecordRouter,
    ShardQueues, ShardRouter, shard_queues,
};
use crate::source::PayloadBatch;
use bytes::BytesMut;
use spate_test::MetricSample;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

// ---- fixtures --------------------------------------------------------------

/// Borrowed parse type: `key:seg|seg|...` payloads.
#[derive(Debug, PartialEq)]
struct LogEvent<'buf> {
    key: &'buf str,
    body: &'buf [u8],
}

struct LogF;
impl RecFamily for LogF {
    type Rec<'buf> = LogEvent<'buf>;
}

/// Borrowed fan-out type.
#[derive(Debug)]
struct SubEvent<'buf> {
    chunk: &'buf [u8],
}

struct SubF;
impl RecFamily for SubF {
    type Rec<'buf> = SubEvent<'buf>;
}

/// Deserializer for `key:body`; errors on payloads starting `ERR`;
/// emits nothing for payloads starting `SKIP`.
#[derive(Clone, Default)]
struct LogDeser;

impl Deserializer<LogF> for LogDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, LogEvent<'buf>>,
    ) -> Result<(), DeserError> {
        if raw.bytes.starts_with(b"ERR") {
            return Err(DeserError::malformed("poison"));
        }
        if raw.bytes.starts_with(b"SKIP") {
            return Ok(());
        }
        let pos = raw
            .bytes
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(|| DeserError::malformed("missing key separator"))?;
        let key = std::str::from_utf8(&raw.bytes[..pos])
            .map_err(|_| DeserError::malformed("non-utf8 key"))?;
        let _ = out.emit(Record {
            payload: LogEvent {
                key,
                body: &raw.bytes[pos + 1..],
            },
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

/// Emits each `|`-separated chunk of the payload as a [`SubEvent`], and fails
/// on reaching an `ERRTAIL` chunk, so one payload emits records and *then*
/// errors.
#[derive(Clone, Default)]
struct EmitThenFailDeser;

impl Deserializer<SubF> for EmitThenFailDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, SubEvent<'buf>>,
    ) -> Result<(), DeserError> {
        for chunk in raw.bytes.split(|&b| b == b'|') {
            if chunk == b"ERRTAIL" {
                return Err(DeserError::malformed("poison"));
            }
            let _ = out.emit(Record {
                payload: SubEvent { chunk },
                meta: raw.meta(),
                ack: ack.clone(),
            });
        }
        Ok(())
    }
}

/// The client error a scripted failure carries as its source.
#[derive(Debug, thiserror::Error)]
#[error("scripted cause")]
struct ScriptedCause;

/// Length-prefixed encoder for `SubEvent`; fails record-level on `BADROW`
/// chunks, retryably on `RETRYROW` chunks and fatally on `FATALROW` chunks.
#[derive(Clone, Default)]
struct SubEncoder;

impl ChunkEncoder<SubF> for SubEncoder {
    fn encode<'buf>(
        &mut self,
        rec: &Record<SubEvent<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        // Write the prefix first so partial-write rollback is exercised.
        buf.extend_from_slice(&(u32::try_from(rec.payload.chunk.len()).unwrap()).to_le_bytes());
        if rec.payload.chunk == b"BADROW" {
            return Err(SinkError::record_level("unencodable row"));
        }
        if rec.payload.chunk == b"RETRYROW" {
            return Err(SinkError::retryable("transient encoder error"));
        }
        if rec.payload.chunk == b"FATALROW" {
            return Err(SinkError::fatal("encoder broken").with_source(ScriptedCause));
        }
        buf.extend_from_slice(rec.payload.chunk);
        Ok(())
    }
}

/// A second borrowed destination family for the split-terminal tests: stores
/// the event key. Distinct row type from [`SubEvent`], so the two branches of
/// a split are heterogeneous.
#[derive(Debug)]
struct KeyEvent<'buf> {
    key: &'buf [u8],
}

struct KeyF;
impl RecFamily for KeyF {
    type Rec<'buf> = KeyEvent<'buf>;
}

/// Length-prefixed encoder for [`KeyEvent`].
#[derive(Clone, Default)]
struct KeyEncoder;

impl ChunkEncoder<KeyF> for KeyEncoder {
    fn encode<'buf>(
        &mut self,
        rec: &Record<KeyEvent<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        buf.extend_from_slice(&(u32::try_from(rec.payload.key.len()).unwrap()).to_le_bytes());
        buf.extend_from_slice(rec.payload.key);
        Ok(())
    }
}

/// Length-prefixed encoder for owned byte records.
#[derive(Clone, Default)]
pub(crate) struct VecEncoder;

impl ChunkEncoder<Owned<Vec<u8>>> for VecEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        buf.extend_from_slice(&(u32::try_from(rec.payload.len()).unwrap()).to_le_bytes());
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
}

/// [`VecEncoder`] with a fatal row: encodes owned bytes and fails with an
/// [`ErrorClass::Fatal`](crate::error::ErrorClass::Fatal) error on `FATALROW`.
#[derive(Clone, Default)]
struct FatalVecEncoder;

impl ChunkEncoder<Owned<Vec<u8>>> for FatalVecEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        if rec.payload == b"FATALROW" {
            return Err(SinkError::fatal("encoder broken"));
        }
        buf.extend_from_slice(&(u32::try_from(rec.payload.len()).unwrap()).to_le_bytes());
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
}

/// A mock **columnar** encoder: buffers rows inside `self` during `encode`
/// (writing nothing to the per-chunk buffer), then emits one self-describing
/// block (`[u32 row_count]` followed by length-prefixed rows) in
/// `finish_chunk`. Stands in for the ClickHouse Native encoder to prove the
/// terminal stage drives the columnar contract: per-shard buffering, the
/// `buffered_bytes` seal threshold, and `finish_chunk` at every seal.
#[derive(Clone, Default)]
struct ColumnarEncoder {
    buffered: Vec<Vec<u8>>,
}

impl ChunkEncoder<Owned<Vec<u8>>> for ColumnarEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        // A columnar encoder writes NOTHING here; it transposes on finalize.
        assert!(
            buf.is_empty(),
            "columnar encode must not touch the chunk buffer"
        );
        self.buffered.push(rec.payload.clone());
        Ok(())
    }
    fn buffered_bytes(&self) -> usize {
        4 + self.buffered.iter().map(|r| 4 + r.len()).sum::<usize>()
    }
    fn finish_chunk(&mut self, buf: &mut BytesMut) -> Result<(), SinkError> {
        buf.extend_from_slice(&(u32::try_from(self.buffered.len()).unwrap()).to_le_bytes());
        for r in &self.buffered {
            buf.extend_from_slice(&(u32::try_from(r.len()).unwrap()).to_le_bytes());
            buf.extend_from_slice(r);
        }
        self.buffered.clear();
        Ok(())
    }
}

/// A columnar encoder that accepts every row and fails to finalize the block.
#[derive(Clone, Default)]
struct BrokenFinishEncoder;

impl ChunkEncoder<Owned<Vec<u8>>> for BrokenFinishEncoder {
    fn encode<'buf>(
        &mut self,
        _rec: &Record<Vec<u8>>,
        _buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        Ok(())
    }
    fn buffered_bytes(&self) -> usize {
        1
    }
    fn finish_chunk(&mut self, _buf: &mut BytesMut) -> Result<(), SinkError> {
        Err(SinkError::fatal("cannot finalize the block").with_source(ScriptedCause))
    }
}

/// Length-prefixed encoder whose `finish_chunk` fails after it has encoded a
/// row ending `FATALFINISH`. Each shard owns its own clone, so row content
/// picks the failing shard, and the reason names the row, so a reason
/// identifies which shard raised it.
#[derive(Clone, Default)]
struct SelectiveFinishEncoder {
    doomed: Option<String>,
}

impl ChunkEncoder<Owned<Vec<u8>>> for SelectiveFinishEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        if rec.payload.ends_with(b"FATALFINISH") {
            self.doomed
                .get_or_insert_with(|| String::from_utf8_lossy(&rec.payload).into_owned());
        }
        buf.extend_from_slice(&(u32::try_from(rec.payload.len()).unwrap()).to_le_bytes());
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
    fn finish_chunk(&mut self, _buf: &mut BytesMut) -> Result<(), SinkError> {
        if let Some(row) = &self.doomed {
            return Err(SinkError::fatal(format!(
                "cannot finalize the block after {row}"
            )));
        }
        Ok(())
    }
}

/// Appends each row in `encode`, then a trailer in `finish_chunk`: `PARTIAL`
/// with a fatal error the first time, `|END` and success after. The shape of
/// an encoder that writes into the chunk buffer before it fails to finalize
/// and recovers on the next call.
#[derive(Clone, Default)]
struct RecoveringFinishEncoder {
    failed_once: bool,
}

impl ChunkEncoder<Owned<Vec<u8>>> for RecoveringFinishEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
    fn finish_chunk(&mut self, buf: &mut BytesMut) -> Result<(), SinkError> {
        if self.failed_once {
            buf.extend_from_slice(b"|END");
            return Ok(());
        }
        self.failed_once = true;
        buf.extend_from_slice(b"PARTIAL");
        Err(SinkError::fatal("cannot finalize the block"))
    }
}

/// Decode a [`ColumnarEncoder`] block: leading `u32` row count, then rows.
fn decode_block(frame: &[u8]) -> Vec<Vec<u8>> {
    let count = u32::from_le_bytes(frame[0..4].try_into().unwrap()) as usize;
    let mut rows = Vec::with_capacity(count);
    let mut at = 4;
    for _ in 0..count {
        let len = u32::from_le_bytes(frame[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        rows.push(frame[at..at + len].to_vec());
        at += len;
    }
    rows
}

/// Cloneable owned passthrough for factory tests (the framework's
/// `BytesPassthrough` does not derive `Clone`).
#[derive(Clone, Default)]
struct OwnedPassthrough;

impl Deserializer<Owned<Vec<u8>>> for OwnedPassthrough {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        let _ = out.emit(Record {
            payload: raw.bytes.to_vec(),
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

/// A passthrough that refuses a source framing one record per payload, as a
/// deserializer that splits payloads does.
struct RefusesPerRecord;

impl Deserializer<Owned<Vec<u8>>> for RefusesPerRecord {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        OwnedPassthrough.deserialize(raw, ack, out)
    }

    fn check_source_framing(&self, source: FramingContract) -> Result<(), ConfigError> {
        match source {
            FramingContract::PerRecord => {
                Err(SectionPath::deserializer("probe").error("frames each payload"))
            }
            _ => Ok(()),
        }
    }
}

/// A compiled chain answers for its deserializer when asked to accept the
/// source's framing.
#[test]
fn a_compiled_chain_passes_on_its_deserializer_framing_check() {
    let (queues, _rxs) = shard_queues(1, 64);
    let c = chain_owned(RefusesPerRecord, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    let err = c
        .check_source_framing(FramingContract::PerRecord)
        .unwrap_err();
    assert_eq!(err.to_string(), "deserializer.probe: frames each payload");
    c.check_source_framing(FramingContract::WholePayload)
        .unwrap();
}

/// Route a row whose payload starts `s1:` to shard 1, every other row to
/// shard 0.
#[derive(Clone, Copy)]
struct ByPrefix;
impl RecordRouter<Owned<Vec<u8>>> for ByPrefix {
    fn route_record<'buf>(&self, rec: &Record<Vec<u8>>, n: usize) -> usize {
        usize::from(rec.payload.starts_with(b"s1:")) % n
    }
}

/// Route everything to shard 0 (single-shard tests).
#[derive(Clone, Copy)]
struct ToZero;
impl ShardRouter for ToZero {
    fn route(&self, _meta: &crate::record::RecordMeta, _n: usize) -> usize {
        0
    }
}

/// A test batch over pre-filled payload buffers.
struct TestBatch<'a> {
    payloads: &'a [Vec<u8>],
    idx: usize,
    ack: AckRef,
}

impl<'a> TestBatch<'a> {
    fn new(payloads: &'a [Vec<u8>]) -> (Self, crossbeam_channel::Receiver<AckMsg>) {
        let (ack, rx) = AckRef::test_pair();
        (
            TestBatch {
                payloads,
                idx: 0,
                ack,
            },
            rx,
        )
    }
}

impl<'a> PayloadBatch<'a> for TestBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let buf = self.payloads.get(self.idx)?;
        let offset = self.idx as i64;
        self.idx += 1;
        Some(RawPayload::new(buf, PartitionId(0), offset, offset * 10))
    }

    fn ack(&self) -> &AckRef {
        &self.ack
    }
}

fn payloads(specs: &[&str]) -> Vec<Vec<u8>> {
    specs.iter().map(|s| s.as_bytes().to_vec()).collect()
}

fn decode_rows(frame: &[u8]) -> Vec<Vec<u8>> {
    let mut rows = Vec::new();
    let mut at = 0;
    while at < frame.len() {
        let len = u32::from_le_bytes(frame[at..at + 4].try_into().unwrap()) as usize;
        at += 4;
        rows.push(frame[at..at + len].to_vec());
        at += len;
    }
    rows
}

pub(crate) fn drain_rows(rx: &mut mpsc::Receiver<EncodedChunk>) -> Vec<Vec<u8>> {
    let mut rows = Vec::new();
    while let Ok(chunk) = rx.try_recv() {
        rows.extend(decode_rows(&chunk.frame));
        // These tests play the sink: consuming a chunk here stands in for
        // a durable write, so resolve its acknowledgments as delivered
        // (an AckSet fails them on plain drop, for teardown safety).
        chunk.acks.deliver();
    }
    rows
}

/// Split each body at `|` into sub-events. A fn item: naturally
/// higher-ranked, as the borrowed-family builder tier requires.
fn split_body<'buf>(e: LogEvent<'buf>, em: &mut Emitter<'_, SubF>) {
    for chunk in e.body.split(|&b| b == b'|') {
        em.emit(SubEvent { chunk });
    }
}

fn non_empty(e: &LogEvent<'_>) -> bool {
    !e.body.is_empty()
}

// ---- borrowed end-to-end ---------------------------------------------------

#[test]
fn borrowed_chain_end_to_end() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain(LogDeser, "test", "main")
        .filter(non_empty)
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = payloads(&["a:one|two", "b:", "c:three"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let rows = drain_rows(&mut rxs[0]);
    assert_eq!(
        rows,
        vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()]
    );
    assert!(budget.usage() > 0, "sealed bytes are budgeted");

    drop(batch);
    let msg = ack_rx.try_recv().expect("batch resolved");
    assert_eq!(msg.status, AckStatus::Delivered);
}

#[test]
fn owned_chain_with_closures_end_to_end() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .map(|mut b: Vec<u8>| {
            b.make_ascii_uppercase();
            b
        })
        .filter(|b: &Vec<u8>| b != b"DROPME")
        .try_map(
            |b: Vec<u8>| -> Result<Vec<u8>, std::string::FromUtf8Error> {
                String::from_utf8(b).map(String::into_bytes)
            },
            ErrorPolicy::Skip,
        )
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            budget,
        )
        .build();

    let bufs = payloads(&["hello", "dropme", "world"]);
    let (mut batch, _ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(
        drain_rows(&mut rxs[0]),
        vec![b"HELLO".to_vec(), b"WORLD".to_vec()]
    );
}

/// A batch with no payloads passes the compiled chain, and its ack resolves
/// delivered once the batch drops.
#[test]
fn a_batch_with_no_payload_resolves_delivered_through_the_compiled_chain() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            budget,
        )
        .build();

    let (mut batch, ack_rx) = TestBatch::new(&[]);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert!(drain_rows(&mut rxs[0]).is_empty());

    drop(batch);
    let msg = ack_rx.try_recv().expect("batch resolved");
    assert_eq!(msg.status, AckStatus::Delivered);
}

/// A checkpointer tracking partition 0, and a batch over `payloads` whose ack
/// it issued.
fn issued_batch(payloads: &[Vec<u8>]) -> (Checkpointer, TestBatch<'_>) {
    let mut cp = Checkpointer::new();
    cp.begin_epoch(&[PartitionId(0)], 1);
    let batch = TestBatch {
        payloads,
        idx: 0,
        ack: cp.handle().issue(PartitionId(0), 9),
    };
    (cp, batch)
}

/// Taking a batch is what lets it commit, whether or not it holds payloads.
#[test]
fn a_batch_the_chain_took_commits_once_it_is_delivered() {
    for specs in [&["a", "b"][..], &[]] {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain_owned(BytesPassthrough, "test", "main")
            .sink(
                VecEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();
        let bufs = payloads(specs);
        let (mut cp, mut batch) = issued_batch(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        assert!(matches!(c.flush(), PushOutcome::Done));
        assert_eq!(drain_rows(&mut rxs[0]).len(), specs.len());
        drop(batch);
        cp.drain();
        assert_eq!(cp.take_watermarks(), [(PartitionId(0), 10)], "{specs:?}");
    }
}

/// A batch whose first push blocks on a chunk parked before it still commits.
#[test]
fn a_batch_blocked_on_its_first_push_commits_once_it_is_delivered() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    // The first flush fills the one-chunk queue, so the second parks its chunk.
    let fill = payloads(&["a"]);
    for flushed in [true, false] {
        let (mut batch, _rx) = TestBatch::new(&fill);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        assert_eq!(matches!(c.flush(), PushOutcome::Done), flushed);
    }

    let bufs = payloads(&["b"]);
    let (mut cp, mut batch) = issued_batch(&bufs);
    assert!(matches!(
        c.push_batch(&mut batch, 0),
        PushOutcome::Blocked { resume_at: 0, .. }
    ));
    drain_rows(&mut rxs[0]);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    drain_rows(&mut rxs[0]);
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rxs[0]), [b"b".to_vec()]);
    drop(batch);
    cp.drain();
    assert_eq!(cp.take_watermarks(), [(PartitionId(0), 10)]);
}

// ---- error policies --------------------------------------------------------

#[test]
fn deser_skip_policy_drops_and_continues() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:x", "ERR:poison", "b:y"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let _ = c.flush();
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"x".to_vec(), b"y".to_vec()]);
    drop(batch);
    assert_eq!(
        ack_rx.try_recv().unwrap().status,
        AckStatus::Delivered,
        "skips count as handled"
    );
}

#[test]
fn deser_fail_policy_is_fatal_and_fails_the_batch() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .with_deser_error_policy(ErrorPolicy::Fail)
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:x", "ERR:poison", "b:y"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("expected fatal");
    };
    assert!(f.reason.contains("poison"));
    drop(batch);
    // Records buffered in the terminal stage hold ack clones; a failed
    // pipeline releases them when the chain is torn down.
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

#[test]
fn try_map_fail_policy_is_fatal() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .try_map(
            |b: Vec<u8>| -> Result<Vec<u8>, &'static str> {
                if b == b"boom" { Err("kaboom") } else { Ok(b) }
            },
            ErrorPolicy::Fail,
        )
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["fine", "boom", "after"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("expected fatal");
    };
    assert!(f.reason.contains("kaboom"));
    assert!(f.component.starts_with("try_map"));
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

#[test]
fn encoder_skip_policy_rolls_back_partial_rows() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // BADROW's length prefix is written before the encoder errors; the
    // rollback must leave the frame decodable.
    let bufs = payloads(&["a:ok|BADROW|also"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let _ = c.flush();
    assert_eq!(
        drain_rows(&mut rxs[0]),
        vec![b"ok".to_vec(), b"also".to_vec()]
    );
}

/// An encoder error of the retryable class follows the stage's policy as a
/// record-level one does: under `Skip` the record is dropped and the chain
/// goes on.
#[test]
fn a_retryable_class_encoder_error_is_skipped_under_skip() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:ok|RETRYROW"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let _ = c.flush();
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"ok".to_vec()]);
}

#[test]
fn encoder_fail_policy_is_fatal() {
    let (queues, _rxs) = shard_queues(1, 64);
    let cfg = ChunkConfig {
        encode_policy: ErrorPolicy::Fail,
        ..ChunkConfig::default()
    };
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            cfg,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:BADROW"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

#[test]
fn fatal_class_encoder_errors_override_the_skip_policy() {
    // A Fatal-class error says the encoder itself is broken ("processing
    // must stop"); under the default Skip policy it must still stop the
    // pipeline instead of silently dropping every record.
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(), // encode_policy: Skip
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:FATALROW"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);

    // Record-level errors still skip under the same policy.
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    let bufs = payloads(&["a:ok|BADROW"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let _ = c.flush();
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"ok".to_vec()]);
}

/// When two records of one payload both fail fatally, the sink handoff reports
/// the first, and the record between them never reaches a shard queue.
/// Reversing the order reverses the reason, so this pins push order rather than
/// a precedence between the two error classes.
#[test]
fn a_sink_handoff_reports_the_first_fatal_of_a_payload() {
    /// The reason one payload reports, and the rows that reached shard 0.
    fn run(payload: &str) -> (String, Vec<Vec<u8>>) {
        let (queues, mut rxs) = shard_queues(1, 64);
        // `Fail` is what lets a record-level `BADROW` error write the slot;
        // under `Skip` it is only counted. A `target_bytes` of 1 seals any
        // row that does encode, so a row pushed after the fatal shows up in
        // the returned rows.
        let cfg = ChunkConfig {
            target_bytes: 1,
            encode_policy: ErrorPolicy::Fail,
        };
        let mut c = chain(LogDeser, "test", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                cfg,
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&[payload]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
            panic!("expected fatal");
        };
        (f.reason, drain_rows(&mut rxs[0]))
    }

    let (first, rows) = run("a:FATALROW|ok|BADROW");
    assert!(first.contains("encoder broken"), "{first}");
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );

    let (reversed, rows) = run("a:BADROW|ok|FATALROW");
    assert!(reversed.contains("unencodable row"), "{reversed}");
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );
}

/// When two records of one payload both fail a `try_map` under `Fail`, the
/// stage reports the first, and the record between them never reaches the
/// sink. Reversing the order reverses the reason.
#[test]
fn a_try_map_reports_the_first_fatal_of_a_payload() {
    /// The reason one payload reports, and the rows that reached shard 0.
    fn run(payload: &str) -> (String, Vec<Vec<u8>>) {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain(LogDeser, "test", "main")
            .flat_map::<Owned<Vec<u8>>, _>(split_body_owned)
            .try_map(
                |b: Vec<u8>| -> Result<Vec<u8>, &'static str> {
                    match b.as_slice() {
                        b"boom1" => Err("kaboom one"),
                        b"boom2" => Err("kaboom two"),
                        _ => Ok(b),
                    }
                },
                ErrorPolicy::Fail,
            )
            .sink(
                VecEncoder,
                KeyHashRouter,
                // A `target_bytes` of 1 seals any row that gets past the
                // `try_map`, so a record pushed after the fatal shows up in
                // the returned rows.
                ChunkConfig {
                    target_bytes: 1,
                    ..ChunkConfig::default()
                },
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&[payload]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
            panic!("expected fatal");
        };
        (f.reason, drain_rows(&mut rxs[0]))
    }

    let (first, rows) = run("a:boom1|ok|boom2");
    assert!(first.contains("kaboom one"), "{first}");
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );

    let (reversed, rows) = run("a:boom2|ok|boom1");
    assert!(reversed.contains("kaboom two"), "{reversed}");
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );
}

/// Split each body at `|` into owned rows, which puts the chain on the owned
/// builder tier where `try_map` takes a plain closure.
fn split_body_owned(e: LogEvent<'_>, em: &mut Emitter<'_, Owned<Vec<u8>>>) {
    for chunk in e.body.split(|&b| b == b'|') {
        em.emit(chunk.to_vec());
    }
}

/// A `flat_map` counts each record it emits, so its fan-out shows as more
/// records out than in.
#[test]
fn a_flat_map_counts_every_record_it_emits() {
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(LogDeser, "fanout", "main")
            .flat_map::<Owned<Vec<u8>>, _>(split_body_owned)
            .sink(
                VecEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();
        let bufs = payloads(&["a:x|y|z", "b:w"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    });
    let labels = [("pipeline", "fanout"), ("component", "main.0_flat_map")];
    let count = |name| spate_test::metric_value(&rendered, name, &labels);
    assert_eq!(
        count(names::OPERATOR_RECORDS_IN_TOTAL),
        Some(2.0),
        "{rendered}"
    );
    assert_eq!(
        count(names::OPERATOR_RECORDS_OUT_TOTAL),
        Some(4.0),
        "{rendered}"
    );
}

/// A chain whose `try_map` and sink can each latch within one payload: the
/// `try_map` fails `boom` under `Fail`, the encoder fails `FATALROW` fatally,
/// and a `target_bytes` of 1 seals any row that reaches the shard buffer.
fn try_map_and_sink_chain(queues: ShardQueues) -> Box<dyn RunnableChain> {
    chain(LogDeser, "test", "main")
        .flat_map::<Owned<Vec<u8>>, _>(split_body_owned)
        .try_map(
            |b: Vec<u8>| -> Result<Vec<u8>, &'static str> {
                if b == b"boom" {
                    Err("the try_map latched")
                } else {
                    Ok(b)
                }
            },
            ErrorPolicy::Fail,
        )
        .sink(
            FatalVecEncoder,
            KeyHashRouter,
            ChunkConfig {
                target_bytes: 1,
                encode_policy: ErrorPolicy::Fail,
            },
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build()
}

/// When a `try_map` and the sink each latch within one payload, the chain
/// reports the one recorded first, whichever stage is nearer the source.
/// Regression for #364.
#[test]
fn a_chain_reports_the_fatal_its_stages_recorded_first() {
    /// The reason one payload reports, and the rows that reached shard 0.
    fn run(payload: &str) -> (String, Vec<Vec<u8>>) {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = try_map_and_sink_chain(queues);
        let bufs = payloads(&[payload]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
            panic!("expected fatal");
        };
        (f.reason, drain_rows(&mut rxs[0]))
    }

    // The sink latches on row 1 and the `try_map` on row 2, so the reason has
    // to name the sink even though the `try_map` sits upstream of it.
    let (sink_first, rows) = run("a:FATALROW|boom");
    assert!(sink_first.contains("encoder broken"), "{sink_first}");
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );

    // Reversed, the `try_map` latches first and swallows the `FATALROW` that
    // follows, so the sink never latches at all.
    let (try_map_first, rows) = run("a:boom|FATALROW");
    assert!(
        try_map_first.contains("the try_map latched"),
        "{try_map_first}"
    );
    assert!(
        rows.is_empty(),
        "a row after the fatal was sealed: {rows:?}"
    );
}

/// Reporting a fatal drains every stage's slot, so a stage that latched and was
/// passed over does not swallow a later batch's records.
/// Regression for #364.
#[test]
fn reporting_a_fatal_drains_every_stage_that_latched() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = try_map_and_sink_chain(queues);

    // Latches the sink on row 1 and the `try_map` on row 2.
    let bufs = payloads(&["a:FATALROW|boom"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    drop(batch);
    assert!(drain_rows(&mut rxs[0]).is_empty());

    // A stage still holding its reason swallows these instead.
    let clean = payloads(&["b:one|two"]);
    let (mut batch, _rx) = TestBatch::new(&clean);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert_eq!(
        drain_rows(&mut rxs[0]),
        vec![b"one".to_vec(), b"two".to_vec()]
    );
}

/// A split over two branches whose encoders each fail to finalize once a row of
/// theirs ends `FATALFINISH`. A row prefixed `one` routes to the second branch,
/// and the default target holds every row until the flush, so both branches
/// seal in the same `flush_terminal` pass. The sink names are what the reported
/// `component` distinguishes them by.
fn finish_failing_split(zero_q: ShardQueues, one_q: ShardQueues) -> Box<dyn RunnableChain> {
    finish_failing_split_with(zero_q, one_q, ChunkConfig::default())
}

/// [`finish_failing_split`] with both branches' chunking set to `chunk`.
fn finish_failing_split_with(
    zero_q: ShardQueues,
    one_q: ShardQueues,
    chunk: ChunkConfig,
) -> Box<dyn RunnableChain> {
    let budget = Arc::new(InflightBudget::new());
    let mut split = chain(LogDeser, "test", "main")
        .flat_map::<Owned<Vec<u8>>, _>(split_body_owned)
        .split(ErrorPolicy::Fail);
    let zero = split.add::<Owned<Vec<u8>>, _, _>(
        SelectiveFinishEncoder::default(),
        ToZero,
        SplitTarget::new("zero".into(), zero_q, Arc::clone(&budget)).with_chunk(chunk),
    );
    let one = split.add::<Owned<Vec<u8>>, _, _>(
        SelectiveFinishEncoder::default(),
        ToZero,
        SplitTarget::new("one".into(), one_q, budget).with_chunk(chunk),
    );
    split
        .route(move |b: Vec<u8>, out| {
            if b.starts_with(b"one") {
                out.emit(one, b);
            } else {
                out.emit(zero, b);
            }
        })
        .build()
}

/// When two split branches each fail to finalize in one flush, the reported
/// reason names the branch the seal loop reached first. A branch that finalizes
/// cleanly after another has failed still ships its chunk.
#[test]
fn a_flush_reports_the_first_branch_that_failed_to_finalize() {
    /// The component and reason one flush reports, and the rows that reached
    /// branch `zero`.
    fn run(rows: &str) -> (String, String, Vec<Vec<u8>>) {
        let (zero_q, mut zero_rx) = shard_queues(1, 64);
        let (one_q, _one_rx) = shard_queues(1, 64);
        let mut c = finish_failing_split(zero_q, one_q);

        let bufs = payloads(&[rows]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        let PushOutcome::Fatal(f) = c.flush() else {
            panic!("expected fatal");
        };
        (f.component, f.reason, drain_rows(&mut zero_rx[0]))
    }

    // Both branches doomed: the seal loop reaches `zero` first whichever row
    // arrived first, so the row order cannot change the answer.
    let (component, reason, _) = run("a:zeroFATALFINISH|oneFATALFINISH");
    assert_eq!(component, "sink.zero");
    assert!(reason.contains("zeroFATALFINISH"), "{reason}");

    let (component, reason, _) = run("a:oneFATALFINISH|zeroFATALFINISH");
    assert_eq!(component, "sink.zero");
    assert!(reason.contains("zeroFATALFINISH"), "{reason}");

    // Only `one` doomed: it is the branch named, and `zero`'s chunk still ships.
    let (component, reason, shipped) = run("a:zeroOK|oneFATALFINISH");
    assert_eq!(component, "sink.one");
    assert!(reason.contains("oneFATALFINISH"), "{reason}");
    assert_eq!(
        shipped,
        vec![b"zeroOK".to_vec()],
        "a branch that finalized cleanly must still ship its chunk"
    );
}

/// A branch that fails to finalize in a flush is reported when a branch sealed
/// after it finalizes cleanly.
#[test]
fn a_flush_reports_a_failed_branch_sealed_before_a_clean_one() {
    let (zero_q, _zero_rx) = shard_queues(1, 64);
    let (one_q, mut one_rx) = shard_queues(1, 64);
    let mut c = finish_failing_split(zero_q, one_q);

    let bufs = payloads(&["a:zeroFATALFINISH|oneOK"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let PushOutcome::Fatal(f) = c.flush() else {
        panic!("expected fatal");
    };
    assert_eq!(f.component, "sink.zero");
    assert!(f.reason.contains("zeroFATALFINISH"), "{}", f.reason);
    assert_eq!(drain_rows(&mut one_rx[0]), vec![b"oneOK".to_vec()]);
}

/// A split branch whose chunk reaches its target inside a push and fails to
/// finalize is reported for that payload.
#[test]
fn a_split_reports_a_seal_that_fails_inside_a_push() {
    let (zero_q, mut zero_rx) = shard_queues(1, 64);
    let (one_q, _one_rx) = shard_queues(1, 64);
    let chunk = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let mut c = finish_failing_split_with(zero_q, one_q, chunk);

    let bufs = payloads(&["a:zeroFATALFINISH"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("expected fatal");
    };
    assert_eq!(f.component, "sink.zero");
    assert!(f.reason.contains("zeroFATALFINISH"), "{}", f.reason);
    assert!(
        zero_rx[0].try_recv().is_err(),
        "a chunk whose finalize failed must not be shipped"
    );
}

/// Reporting a flush fatal drains every branch that latched, so a branch that
/// was passed over does not fail a later batch on its reason.
#[test]
fn reporting_a_flush_fatal_drains_every_branch_that_latched() {
    let (zero_q, _zero_rx) = shard_queues(1, 64);
    let (one_q, _one_rx) = shard_queues(1, 64);
    let mut c = finish_failing_split(zero_q, one_q);

    let bufs = payloads(&["a:zeroFATALFINISH|oneFATALFINISH"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));
    drop(batch);

    // `one` reported nothing, so a slot it still held would surface here.
    let clean = payloads(&["b:oneok"]);
    let (mut batch, _rx) = TestBatch::new(&clean);
    let outcome = c.push_batch(&mut batch, 0);
    assert!(
        matches!(outcome, PushOutcome::Done),
        "a branch passed over by the flush kept its reason: {outcome:?}"
    );
}

/// A record that reaches the split after one branch has latched a fatal reaches
/// no branch, whether it is a later record of the payload or a later emit of
/// the same record. The batch after it is taken normally.
/// Regression for #365.
#[test]
fn a_branch_fatal_stops_the_other_branches() {
    /// The outcome of one payload, the rows that reached the `key` branch, and
    /// the rows a clean batch after it reached. With `fan`, the route closure
    /// emits the `FATALROW` to `key` as well, so the second emit of one record
    /// follows the first emit's latch.
    fn run(payload: &str, fan: bool) -> (PushOutcome, Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let (sub_q, _sub_rx) = shard_queues(1, 64);
        let (key_q, mut key_rx) = shard_queues(1, 64);
        let budget = Arc::new(InflightBudget::new());

        let mut split = chain(LogDeser, "test", "main")
            .flat_map::<SubF, _>(split_body)
            .split(ErrorPolicy::Fail);
        let sub = split.add::<SubF, _, _>(
            SubEncoder,
            ToZero,
            SplitTarget::new("sub".into(), sub_q, Arc::clone(&budget)),
        );
        let key = split.add::<KeyF, _, _>(
            KeyEncoder,
            ToZero,
            SplitTarget::new("key".into(), key_q, budget),
        );
        let mut c = split
            .route(move |e: SubEvent<'_>, out| {
                if e.chunk == b"FATALROW" {
                    out.emit(sub, SubEvent { chunk: e.chunk });
                    if fan {
                        out.emit(key, KeyEvent { key: e.chunk });
                    }
                } else {
                    out.emit(key, KeyEvent { key: e.chunk });
                }
            })
            .build();

        let bufs = payloads(&[payload]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let outcome = c.push_batch(&mut batch, 0);
        // The branches hold their rows until a flush seals them, so a row that
        // did reach `key` shows up here.
        let _ = c.flush();
        let reached = drain_rows(&mut key_rx[0]);
        drop(batch);

        // A split still holding the latch would swallow this batch instead.
        let clean = payloads(&["b:kafter"]);
        let (mut batch, _rx) = TestBatch::new(&clean);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        assert!(matches!(c.flush(), PushOutcome::Done));
        (outcome, reached, drain_rows(&mut key_rx[0]))
    }

    /// The reason and rows one arm asserts on.
    fn check(outcome: PushOutcome, rows: &[Vec<u8>], recovered: &[Vec<u8>], what: &str) {
        let PushOutcome::Fatal(f) = outcome else {
            panic!("expected the fatal, got {outcome:?}");
        };
        assert_eq!(f.component, "sink.sub");
        assert!(rows.is_empty(), "{what} reached another branch: {rows:?}");
        assert_eq!(
            recovered,
            [b"kafter".to_vec()],
            "the batch after the fatal was swallowed"
        );
    }

    let (outcome, rows, recovered) = run("a:FATALROW|after", false);
    check(outcome, &rows, &recovered, "a record after the fatal");

    let (outcome, rows, recovered) = run("a:FATALROW", true);
    check(
        outcome,
        &rows,
        &recovered,
        "a second emit of the latching record",
    );
}

/// A deserializer that emits a record and then fails reports the fatal the
/// emitted record latched, not its own error.
/// Regression for #364.
#[test]
fn a_deserializer_failure_does_not_outrank_a_stage_that_latched() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain(EmitThenFailDeser, "test", "main")
        .with_deser_error_policy(ErrorPolicy::Fail)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig {
                target_bytes: 1,
                encode_policy: ErrorPolicy::Fail,
            },
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["FATALROW|ERRTAIL"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("expected fatal");
    };
    assert_eq!(
        f.reason,
        "sink error (Fatal): encoder broken: scripted cause"
    );
}

/// When two shards fail to finalize in one flush, the reported reason names the
/// shard the seal loop reached first, whichever shard's row arrived first. A
/// shard that finalizes cleanly after another has latched still ships its chunk.
/// Regression for #361.
#[test]
fn a_flush_reports_the_first_shard_that_failed_to_finalize() {
    /// The reason one flush reports, and the rows that reached shard 1.
    fn run(rows: &[&str]) -> (String, Vec<Vec<u8>>) {
        // The default 64KiB target holds every row until the flush, so both
        // shards seal in the same `flush_terminal` pass.
        let (queues, mut rxs) = shard_queues(2, 64);
        let mut c = chain_owned(BytesPassthrough, "test", "main")
            .sink(
                SelectiveFinishEncoder::default(),
                ByPrefix,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(rows);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        let PushOutcome::Fatal(f) = c.flush() else {
            panic!("expected fatal");
        };
        (f.reason, drain_rows(&mut rxs[1]))
    }

    let (first, _) = run(&["s0:FATALFINISH", "s1:FATALFINISH"]);
    assert!(first.contains("s0:"), "{first}");

    let (reversed, _) = run(&["s1:FATALFINISH", "s0:FATALFINISH"]);
    assert!(reversed.contains("s0:"), "{reversed}");

    let (mixed, shipped) = run(&["s0:FATALFINISH", "s1:ok"]);
    assert!(mixed.contains("s0:"), "{mixed}");
    assert_eq!(
        shipped,
        vec![b"s1:ok".to_vec()],
        "a shard that finalized cleanly must still ship its chunk"
    );
}

/// A finalize that fails after writing into the chunk buffer leaves the rows
/// already encoded there and nothing else, so the frame a later finalize seals
/// holds one complete block. That later chunk also carries the row the chain
/// accepted after the flush drained the fatal.
/// Regression for #366.
#[test]
fn a_failed_finalize_leaves_only_the_encoded_rows_in_the_buffer() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            RecoveringFinishEncoder::default(),
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let first = payloads(&["one"]);
    let (mut batch, _rx) = TestBatch::new(&first);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));

    // The driver's flush paths keep the chain alive, so the shard takes another
    // row and seals again before the pipeline stops.
    let second = payloads(&["two"]);
    let (mut batch, _rx2) = TestBatch::new(&second);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let chunk = rxs[0].try_recv().expect("the second flush ships a chunk");
    assert_eq!(&chunk.frame[..], b"onetwo|END");
    assert_eq!(chunk.rows, 2);
    chunk.acks.deliver();
}

// ---- backpressure / resume semantics ----------------------------------------

#[test]
fn blocked_resumes_without_rerunning_operators() {
    // Capacity 1 chunk, 1-byte target: every record seals a chunk, so the
    // second in-flight chunk parks and the chain reports Blocked between
    // payloads.
    let (queues, mut rxs) = shard_queues(1, 1);
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let seen = Arc::new(AtomicUsize::new(0));
    let seen2 = Arc::clone(&seen);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .map(move |b: Vec<u8>| {
            seen2.fetch_add(1, Ordering::Relaxed);
            b
        })
        .sink(
            VecEncoder,
            KeyHashRouter,
            cfg,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["r0", "r1", "r2", "r3"]);
    let (mut batch, _ack) = TestBatch::new(&bufs);

    let mut rows = Vec::new();
    let mut from = 0;
    let mut pushes = 0;
    loop {
        pushes += 1;
        assert!(pushes < 32, "must converge");
        match c.push_batch(&mut batch, from) {
            PushOutcome::Done => break,
            PushOutcome::Blocked { resume_at, reason } => {
                assert_eq!(reason, BlockReason::Capacity, "full queues are capacity");
                assert!(resume_at >= from);
                from = resume_at;
                rows.extend(drain_rows(&mut rxs[0]));
            }
            PushOutcome::Fatal(f) => panic!("unexpected fatal: {f}"),
        }
    }
    while !matches!(c.flush(), PushOutcome::Done) {
        rows.extend(drain_rows(&mut rxs[0]));
    }
    rows.extend(drain_rows(&mut rxs[0]));

    assert_eq!(
        rows,
        vec![
            b"r0".to_vec(),
            b"r1".to_vec(),
            b"r2".to_vec(),
            b"r3".to_vec()
        ],
        "all rows delivered exactly once, in order"
    );
    assert_eq!(
        seen.load(Ordering::Relaxed),
        4,
        "operators ran exactly once per record"
    );
    assert!(pushes > 1, "the scenario must actually exercise Blocked");
}

/// Emits one record per `,`-separated segment and records every [`Flow`]
/// its `emit` returned.
struct RecordingFanout(Arc<std::sync::Mutex<Vec<Flow>>>);

impl Deserializer<Owned<Vec<u8>>> for RecordingFanout {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        for segment in raw.bytes.split(|&b| b == b',') {
            let flow = out.emit(Record {
                payload: segment.to_vec(),
                meta: raw.meta(),
                ack: ack.clone(),
            });
            self.0.lock().unwrap().push(flow);
        }
        Ok(())
    }
}

/// Chunking that seals every row, so a capacity-1 queue is full from the
/// second row of a payload on.
const SEAL_EACH_ROW: ChunkConfig = ChunkConfig {
    target_bytes: 1,
    encode_policy: ErrorPolicy::Skip,
};

/// Pushes `a,b,c` and `d,e` through `c` into a capacity-1 queue. Asserts the
/// first push reports a full sink after the first payload, and returns the
/// flows recorded during that push and every row delivered once the batch
/// completes.
fn push_through_a_full_queue(
    c: &mut Box<dyn RunnableChain>,
    rx: &mut mpsc::Receiver<EncodedChunk>,
    flows: &std::sync::Mutex<Vec<Flow>>,
) -> (Vec<Flow>, Vec<Vec<u8>>) {
    let bufs = payloads(&["a,b,c", "d,e"]);
    let (mut batch, _ack) = TestBatch::new(&bufs);
    let first = c.push_batch(&mut batch, 0);
    assert!(
        matches!(
            first,
            PushOutcome::Blocked {
                resume_at: 1,
                reason: BlockReason::Capacity
            }
        ),
        "{first:?}"
    );
    let first_flows = flows.lock().unwrap().clone();

    let mut rows = Vec::new();
    let mut from = 1;
    let mut pushes = 0;
    loop {
        pushes += 1;
        assert!(pushes < 32, "must converge");
        rows.extend(drain_rows(rx));
        match c.push_batch(&mut batch, from) {
            PushOutcome::Done => break,
            PushOutcome::Blocked { resume_at, .. } => from = resume_at,
            PushOutcome::Fatal(f) => panic!("unexpected fatal: {f}"),
        }
    }
    while !matches!(c.flush(), PushOutcome::Done) {
        rows.extend(drain_rows(rx));
    }
    rows.extend(drain_rows(rx));
    (first_flows, rows)
}

/// Every `emit` of a payload answers `Continue` while the sink queue is full,
/// and the full sink is reported after the payload.
#[test]
fn emit_answers_continue_into_a_full_sink() {
    let flows = Arc::default();
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut c = chain_owned(RecordingFanout(Arc::clone(&flows)), "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            SEAL_EACH_ROW,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let (first, rows) = push_through_a_full_queue(&mut c, &mut rxs[0], &flows);
    assert_eq!(first, vec![Flow::Continue; 3]);
    assert_eq!(rows, payloads(&["a", "b", "c", "d", "e"]));
}

/// Every `Emitter::emit` of a `flat_map` fan-out, and every deserializer
/// `emit` before it, answers `Continue` while the sink queue is full.
#[test]
fn emit_answers_continue_through_flat_map_into_a_full_sink() {
    let flows: Arc<std::sync::Mutex<Vec<Flow>>> = Arc::default();
    let fan_out = Arc::clone(&flows);
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut c = chain_owned(RecordingFanout(Arc::clone(&flows)), "test", "main")
        .flat_map::<Owned<Vec<u8>>, _>(move |row: Vec<u8>, out| {
            let mut twice = row.clone();
            twice.push(b'2');
            for copy in [row, twice] {
                let flow = out.emit(copy);
                fan_out.lock().unwrap().push(flow);
            }
        })
        .sink(
            VecEncoder,
            KeyHashRouter,
            SEAL_EACH_ROW,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let (first, rows) = push_through_a_full_queue(&mut c, &mut rxs[0], &flows);
    assert_eq!(first, vec![Flow::Continue; 9]);
    assert_eq!(
        rows,
        payloads(&["a", "a2", "b", "b2", "c", "c2", "d", "d2", "e", "e2"])
    );
}

/// Every `emit` of a payload answers `Continue` while a split branch's queue
/// is full.
#[test]
fn emit_answers_continue_through_a_split_into_a_full_branch() {
    let flows = Arc::default();
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut split =
        chain_owned(RecordingFanout(Arc::clone(&flows)), "test", "main").split(ErrorPolicy::Fail);
    let only = split.add::<Owned<Vec<u8>>, _, _>(
        VecEncoder,
        KeyHashRouter,
        SplitTarget::new("only".into(), queues, Arc::new(InflightBudget::new()))
            .with_chunk(SEAL_EACH_ROW),
    );
    let mut c = split
        .route(move |row: Vec<u8>, out| out.emit(only, row))
        .build();

    let (first, rows) = push_through_a_full_queue(&mut c, &mut rxs[0], &flows);
    assert_eq!(first, vec![Flow::Continue; 3]);
    assert_eq!(rows, payloads(&["a", "b", "c", "d", "e"]));
}

#[test]
fn flush_blocked_then_done_after_draining() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // Two payloads accumulate (64KiB target, never sealed inline)...
    let bufs = payloads(&["a", "b"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    // ...then flush seals one chunk into the size-1 queue: Done. Push more
    // and flush again: the queue is full, so the chunk parks → Blocked.
    assert!(matches!(c.flush(), PushOutcome::Done));
    let bufs2 = payloads(&["c"]);
    let (mut batch2, _rx2) = TestBatch::new(&bufs2);
    assert!(matches!(c.push_batch(&mut batch2, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Blocked { .. }));
    let first = drain_rows(&mut rxs[0]);
    assert_eq!(first, vec![b"a".to_vec(), b"b".to_vec()]);
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"c".to_vec()]);
}

/// A payload that parks a chunk and latches an encoder fatal in the same pass
/// reports the fatal.
#[test]
fn push_reports_a_fatal_latched_while_the_terminal_is_blocked() {
    /// The outcome of one payload, and the rows that reached the shard queue.
    fn run(third_row: &str) -> (PushOutcome, Vec<Vec<u8>>) {
        // One shard at queue capacity 1 and a `target_bytes` of 1 seal a chunk
        // per row, so the first row's chunk fills the queue and the second
        // parks. Two rows are not enough, since a fatal row seals nothing and
        // leaves the terminal unblocked.
        let (queues, mut rxs) = shard_queues(1, 1);
        let cfg = ChunkConfig {
            target_bytes: 1,
            ..ChunkConfig::default()
        };
        let mut c = chain(LogDeser, "test", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                cfg,
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let spec = format!("a:ok|ok|{third_row}");
        let bufs = payloads(&[&spec]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let outcome = c.push_batch(&mut batch, 0);
        (outcome, drain_rows(&mut rxs[0]))
    }

    let (outcome, rows) = run("ok");
    let PushOutcome::Blocked { resume_at, reason } = outcome else {
        panic!("with no fatal the same payload reports backpressure, got {outcome:?}");
    };
    assert_eq!(resume_at, 1);
    assert_eq!(reason, BlockReason::Capacity);
    assert_eq!(
        rows,
        vec![b"ok".to_vec()],
        "the queue took one chunk and the rest parked"
    );

    let (outcome, rows) = run("FATALROW");
    let PushOutcome::Fatal(f) = outcome else {
        panic!("expected the fatal, got {outcome:?}");
    };
    assert!(f.reason.contains("encoder broken"), "{}", f.reason);
    assert_eq!(
        rows,
        vec![b"ok".to_vec()],
        "the queue took one chunk and the rest parked"
    );
}

/// A flush that parks a chunk and latches a `finish_chunk` fatal in the same
/// pass returns the fatal.
#[test]
fn flush_reports_a_fatal_latched_while_the_terminal_is_blocked() {
    // Two shards, queue capacity 1, the default 64KiB target so nothing seals
    // inline. The second flush seals shard 0 into a full queue, which parks
    // the chunk, and then fails to finalize shard 1.
    fn run(second_row: &str) -> PushOutcome {
        let (queues, _rxs) = shard_queues(2, 1);
        let mut c = chain_owned(BytesPassthrough, "test", "main")
            .sink(
                SelectiveFinishEncoder::default(),
                ByPrefix,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["s0:a"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        // Fills shard 0's queue. Asserted rather than discarded, so that
        // dropping `_rxs` fails here instead of parking this chunk and
        // blocking the second flush for a different reason.
        assert!(matches!(c.flush(), PushOutcome::Done));

        let bufs2 = payloads(&["s0:b", second_row]);
        let (mut batch2, _rx2) = TestBatch::new(&bufs2);
        assert!(matches!(c.push_batch(&mut batch2, 0), PushOutcome::Done));
        c.flush()
    }

    assert!(
        matches!(
            run("s1:ok"),
            PushOutcome::Blocked {
                reason: BlockReason::Capacity,
                ..
            }
        ),
        "with shard 1 finalizing cleanly the same flush reports backpressure"
    );
    assert!(matches!(run("s1:FATALFINISH"), PushOutcome::Fatal(_)));
}

// ---- handoff details ---------------------------------------------------------

#[test]
fn chunk_acks_are_deduped_per_source_batch() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:1|2|3|4|5"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    let _ = c.flush();
    let chunk = rxs[0].try_recv().unwrap();
    assert_eq!(chunk.rows, 5);
    assert_eq!(
        chunk.acks.len(),
        1,
        "five records of one source batch share one ack handle"
    );
}

#[test]
fn budget_grows_by_sealed_frame_bytes() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = payloads(&["0123456789"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    let _ = c.flush();
    let chunk = rxs[0].try_recv().unwrap();
    assert_eq!(budget.usage(), chunk.frame.len());
}

/// A terminal stage over `queues` that seals a chunk at `target_bytes`.
fn order_handoff<R>(
    queues: ShardQueues,
    router: R,
    target_bytes: usize,
) -> SinkHandoff<Owned<Vec<u8>>, VecEncoder, R>
where
    R: RecordRouter<Owned<Vec<u8>>>,
{
    use super::chain::{OpMeter, OpMeterSlot};
    SinkHandoff::new(
        VecEncoder,
        router,
        queues,
        Arc::new(InflightBudget::new()),
        ChunkConfig {
            target_bytes,
            ..ChunkConfig::default()
        },
        OpMeterSlot(OpMeter::new(None)),
        Arc::from("order"),
    )
}

/// A record carrying `payload` and a test acknowledgment.
fn probe_rec(payload: &[u8]) -> (Record<Vec<u8>>, crossbeam_channel::Receiver<AckMsg>) {
    let (ack, rx) = AckRef::test_pair();
    let rec = Record {
        payload: payload.to_vec(),
        meta: crate::record::RecordMeta {
            partition: PartitionId(0),
            offset: 0,
            event_time_ms: 0,
            key_hash: None,
        },
        ack,
    };
    (rec, rx)
}

/// Receive every chunk queued for one shard, calling `relieve` after each
/// so parked chunks follow, and return the rows in arrival order.
fn drain_relieving<R>(
    handoff: &mut SinkHandoff<Owned<Vec<u8>>, VecEncoder, R>,
    rx: &mut mpsc::Receiver<EncodedChunk>,
) -> Vec<Vec<u8>> {
    let mut order = Vec::new();
    while let Ok(chunk) = rx.try_recv() {
        order.extend(decode_rows(&chunk.frame));
        chunk.acks.deliver();
        let _ = StageLifecycle::relieve(handoff);
    }
    order
}

/// A flush sends a shard's parked chunk before the partial chunk it seals.
/// Regression for #1138.
#[test]
fn a_flush_does_not_send_a_new_chunk_ahead_of_a_parked_one() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut handoff = order_handoff(queues, ToZero, 8);
    let mut keep = Vec::new();
    for p in [&b"AAAA"[..], b"BBBB", b"c"] {
        let (rec, rx) = probe_rec(p);
        keep.push(rx);
        let _ = Collector::push(&mut handoff, rec);
    }
    // "AAAA" fills the one-slot queue, "BBBB" parks, "c" is buffered.
    rxs[0].try_recv().expect("A queued").acks.deliver();
    let _ = StageLifecycle::flush_terminal(&mut handoff);
    let order = drain_relieving(&mut handoff, &mut rxs[0]);
    assert_eq!(order, vec![b"BBBB".to_vec(), b"c".to_vec()]);
}

/// A record carrying `payload` and the event time `event_time_ms`.
fn timed_rec(
    payload: &[u8],
    event_time_ms: i64,
) -> (Record<Vec<u8>>, crossbeam_channel::Receiver<AckMsg>) {
    let (mut rec, rx) = probe_rec(payload);
    rec.meta.event_time_ms = event_time_ms;
    (rec, rx)
}

/// Push each `(payload, event time)` pair, flush, and return the oldest event
/// time of the one chunk the shard sent.
fn flushed_oldest_event_ms(
    handoff: &mut SinkHandoff<Owned<Vec<u8>>, VecEncoder, ToZero>,
    rx: &mut mpsc::Receiver<EncodedChunk>,
    records: &[(&[u8], i64)],
) -> i64 {
    let mut keep = Vec::new();
    for (payload, event_time_ms) in records {
        let (rec, ack_rx) = timed_rec(payload, *event_time_ms);
        keep.push(ack_rx);
        let _ = Collector::push(handoff, rec);
    }
    let _ = StageLifecycle::flush_terminal(handoff);
    let chunk = rx.try_recv().expect("a chunk was sent");
    let oldest = chunk.oldest_event_ms;
    chunk.acks.deliver();
    oldest
}

/// A chunk of one record with no event time carries `NO_EVENT_TIME_MS`, so
/// the event basis ages it from ingest.
#[test]
fn a_chunk_of_a_record_without_event_time_carries_the_sentinel() {
    let (queues, mut rxs) = shard_queues(1, 4);
    let mut handoff = order_handoff(queues, ToZero, 1024);
    let oldest = flushed_oldest_event_ms(&mut handoff, &mut rxs[0], &[(b"a", NO_EVENT_TIME_MS)]);
    assert_eq!(oldest, NO_EVENT_TIME_MS);
}

/// A chunk's minimum passes over a record with no event time, so a chunk that
/// also holds a real event time reports that time.
#[test]
fn a_chunk_mixing_no_event_time_with_a_real_one_keeps_the_real_one() {
    let (queues, mut rxs) = shard_queues(1, 4);
    let mut handoff = order_handoff(queues, ToZero, 1024);
    let oldest = flushed_oldest_event_ms(
        &mut handoff,
        &mut rxs[0],
        &[
            (b"a", NO_EVENT_TIME_MS),
            (b"b", 1_000),
            (b"c", NO_EVENT_TIME_MS),
        ],
    );
    assert_eq!(oldest, 1_000);
}

/// The minimum a chunk starts from after a seal is `NO_EVENT_TIME_MS` again,
/// so a later chunk of records with no event time is not reported as 0.
#[test]
fn a_chunk_after_a_seal_starts_again_at_the_sentinel() {
    let (queues, mut rxs) = shard_queues(1, 4);
    let mut handoff = order_handoff(queues, ToZero, 1024);
    let first = flushed_oldest_event_ms(&mut handoff, &mut rxs[0], &[(b"a", 1_000)]);
    assert_eq!(first, 1_000);
    let second = flushed_oldest_event_ms(&mut handoff, &mut rxs[0], &[(b"b", NO_EVENT_TIME_MS)]);
    assert_eq!(second, NO_EVENT_TIME_MS);
}

/// A chunk sealed by `push` on a shard with a parked chunk goes behind it,
/// even when the shard's queue has a free slot, and once the parked chunks
/// drain the shard sends its next chunk directly. Regression for #1138.
#[test]
fn a_push_does_not_send_a_new_chunk_ahead_of_a_parked_one() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let mut handoff = order_handoff(queues, ToZero, 1);
    let mut keep = Vec::new();
    for p in [&b"A"[..], b"B"] {
        let (rec, rx) = probe_rec(p);
        keep.push(rx);
        let _ = Collector::push(&mut handoff, rec);
    }
    // "A" fills the one-slot queue and "B" parks. The worker takes "A",
    // and "C" seals with no `relieve` in between.
    rxs[0].try_recv().expect("A queued").acks.deliver();
    let (rec, rx) = probe_rec(b"C");
    keep.push(rx);
    let _ = Collector::push(&mut handoff, rec);
    let _ = StageLifecycle::relieve(&mut handoff);
    let order = drain_relieving(&mut handoff, &mut rxs[0]);
    assert_eq!(order, vec![b"B".to_vec(), b"C".to_vec()]);
    // With nothing left parked, the next seal goes straight to the queue.
    let (rec, rx) = probe_rec(b"D");
    keep.push(rx);
    let _ = Collector::push(&mut handoff, rec);
    let chunk = rxs[0].try_recv().expect("D queued without a relieve");
    assert_eq!(decode_rows(&chunk.frame), vec![b"D".to_vec()]);
    chunk.acks.deliver();
}

/// A shard with nothing parked sends a sealed chunk straight to its queue
/// while another shard holds a parked chunk.
#[test]
fn a_parked_chunk_does_not_hold_back_another_shard() {
    let (queues, mut rxs) = shard_queues(2, 1);
    let mut handoff = order_handoff(queues, ByPrefix, 1);
    let mut keep = Vec::new();
    // "a" fills shard 0's one-slot queue and "b" parks behind it.
    for p in [&b"a"[..], b"b", b"s1:z"] {
        let (rec, rx) = probe_rec(p);
        keep.push(rx);
        let _ = Collector::push(&mut handoff, rec);
    }
    let chunk = rxs[1]
        .try_recv()
        .expect("shard 1 queued its chunk while shard 0 had one parked");
    assert_eq!(decode_rows(&chunk.frame), vec![b"s1:z".to_vec()]);
    chunk.acks.deliver();
    let order = drain_relieving(&mut handoff, &mut rxs[0]);
    assert_eq!(order, vec![b"a".to_vec(), b"b".to_vec()]);
}

/// A shard other than the first counts its parked chunks down as they
/// drain, so its next seal goes straight to its queue.
#[test]
fn a_second_shard_sends_directly_once_its_parked_chunks_drain() {
    let (queues, mut rxs) = shard_queues(2, 1);
    let mut handoff = order_handoff(queues, ByPrefix, 1);
    let mut keep = Vec::new();
    // "s1:a" fills shard 1's one-slot queue and "s1:b" parks behind it.
    for p in [&b"s1:a"[..], b"s1:b"] {
        let (rec, rx) = probe_rec(p);
        keep.push(rx);
        let _ = Collector::push(&mut handoff, rec);
    }
    let order = drain_relieving(&mut handoff, &mut rxs[1]);
    assert_eq!(order, vec![b"s1:a".to_vec(), b"s1:b".to_vec()]);
    let (rec, rx) = probe_rec(b"s1:c");
    keep.push(rx);
    let _ = Collector::push(&mut handoff, rec);
    let chunk = rxs[1].try_recv().expect("s1:c queued without a relieve");
    assert_eq!(decode_rows(&chunk.frame), vec![b"s1:c".to_vec()]);
    chunk.acks.deliver();
}

/// A chunk sealed while a shard still has one chunk parked after a
/// partial drain goes behind it, on a shard other than the first.
#[test]
fn a_seal_waits_behind_a_chunk_still_parked_after_a_partial_drain() {
    let (queues, mut rxs) = shard_queues(2, 1);
    let mut handoff = order_handoff(queues, ByPrefix, 1);
    let mut keep = Vec::new();
    // "s1:a" fills shard 1's one-slot queue; "s1:b" and "s1:c" park behind it.
    for p in [&b"s1:a"[..], b"s1:b", b"s1:c"] {
        let (rec, rx) = probe_rec(p);
        keep.push(rx);
        let _ = Collector::push(&mut handoff, rec);
    }
    rxs[1].try_recv().expect("s1:a queued").acks.deliver();
    // "s1:b" takes the freed slot and "s1:c" stays parked.
    let _ = StageLifecycle::relieve(&mut handoff);
    let b = rxs[1].try_recv().expect("s1:b queued");
    assert_eq!(decode_rows(&b.frame), vec![b"s1:b".to_vec()]);
    b.acks.deliver();
    // The queue has a free slot when "s1:d" seals.
    let (rec, rx) = probe_rec(b"s1:d");
    keep.push(rx);
    let _ = Collector::push(&mut handoff, rec);
    let _ = StageLifecycle::relieve(&mut handoff);
    let order = drain_relieving(&mut handoff, &mut rxs[1]);
    assert_eq!(order, vec![b"s1:c".to_vec(), b"s1:d".to_vec()]);
}

#[test]
fn multi_shard_routing_by_key_hash() {
    #[derive(Clone, Copy)]
    struct ByLen;
    impl ShardRouter for ByLen {
        fn route(&self, meta: &crate::record::RecordMeta, n: usize) -> usize {
            usize::try_from(meta.offset).unwrap() % n
        }
    }
    let (queues, mut rxs) = shard_queues(2, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            ByLen,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    let bufs = payloads(&["even", "odd", "even2", "odd2"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    let _ = c.flush();
    assert_eq!(
        drain_rows(&mut rxs[0]),
        vec![b"even".to_vec(), b"even2".to_vec()]
    );
    assert_eq!(
        drain_rows(&mut rxs[1]),
        vec![b"odd".to_vec(), b"odd2".to_vec()]
    );
}

#[test]
fn record_router_routes_flat_map_children_independently_by_payload() {
    /// Record-aware: routes on the child's own payload, which no meta-only
    /// router can see (flat_map children share the parent's meta).
    #[derive(Clone, Copy)]
    struct ByChunkLen;
    impl RecordRouter<SubF> for ByChunkLen {
        fn route_record<'buf>(&self, rec: &Record<SubEvent<'buf>>, n: usize) -> usize {
            rec.payload.chunk.len() % n
        }
    }
    let (queues, mut rxs) = shard_queues(2, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ByChunkLen,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // ONE parent record: all four children carry identical RecordMeta, yet
    // route by their own chunk length, with even to shard 0 and odd to
    // shard 1.
    let bufs = payloads(&["k:aa|b|cc|d"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    assert_eq!(
        drain_rows(&mut rxs[0]),
        vec![b"aa".to_vec(), b"cc".to_vec()],
        "even-length children route to shard 0 by payload"
    );
    assert_eq!(
        drain_rows(&mut rxs[1]),
        vec![b"b".to_vec(), b"d".to_vec()],
        "odd-length children of the SAME parent route to shard 1"
    );
}

#[test]
fn meta_only_router_colocates_flat_map_children() {
    // The tier boundary, and the bridge exercised through the full terminal
    // stage: children inherit the parent's meta, so a meta-only router
    // (keyless here → stable partition hash) sends every child to one shard.
    let (queues, mut rxs) = shard_queues(2, 64);
    let mut c = chain(LogDeser, "test", "main")
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["k:aa|b|cc|d"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let (zero, one) = (drain_rows(&mut rxs[0]), drain_rows(&mut rxs[1]));
    assert_eq!(
        zero.len() + one.len(),
        4,
        "every child reaches exactly one shard"
    );
    assert!(
        zero.is_empty() || one.is_empty(),
        "a meta-only router colocates all children of one parent"
    );
}

// ---- columnar (block-format) handoff -----------------------------------------

#[test]
fn columnar_encoder_seals_one_block_per_chunk_at_flush() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            ColumnarEncoder::default(),
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = payloads(&["aa", "bbb", "c"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    // Nothing sealed yet: a columnar encoder buffers until the block closes.
    assert!(rxs[0].try_recv().is_err(), "no block before flush");
    assert!(matches!(c.flush(), PushOutcome::Done));

    let chunk = rxs[0].try_recv().expect("one columnar block at flush");
    assert_eq!(chunk.rows, 3, "block carries every buffered row");
    assert_eq!(
        decode_block(&chunk.frame),
        vec![b"aa".to_vec(), b"bbb".to_vec(), b"c".to_vec()]
    );
    assert!(rxs[0].try_recv().is_err(), "exactly one block");

    // Delivering the block resolves the buffered rows' acks, never before.
    chunk.acks.deliver();
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

#[test]
fn columnar_buffered_bytes_seals_before_flush() {
    // A small target: the encoder's `buffered_bytes` crosses it mid-batch and
    // seals a block without waiting for flush (proves the threshold reads the
    // columnar encoder's internal size, not the empty chunk buffer).
    let cfg = ChunkConfig {
        target_bytes: 16,
        ..ChunkConfig::default()
    };
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            ColumnarEncoder::default(),
            ToZero,
            cfg,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // buffered_bytes = 4 header + per row (4 len + 4 bytes). After 2 rows =
    // 4 + 8 + 8 = 20 >= 16 -> seal; the 3rd row seals at flush.
    let bufs = payloads(&["aaaa", "bbbb", "cccc"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    let _ = c.flush();

    let b1 = rxs[0].try_recv().expect("mid-batch block");
    let b2 = rxs[0].try_recv().expect("flush block");
    assert_eq!(b1.rows, 2, "sealed once the target was reached");
    assert_eq!(b2.rows, 1, "remainder sealed at flush");
    let all: Vec<_> = decode_block(&b1.frame)
        .into_iter()
        .chain(decode_block(&b2.frame))
        .collect();
    assert_eq!(
        all,
        vec![b"aaaa".to_vec(), b"bbbb".to_vec(), b"cccc".to_vec()]
    );
}

#[test]
fn columnar_blocks_are_per_shard_pure_under_interleaving() {
    #[derive(Clone, Copy)]
    struct ByOffset;
    impl ShardRouter for ByOffset {
        fn route(&self, meta: &crate::record::RecordMeta, n: usize) -> usize {
            usize::try_from(meta.offset).unwrap() % n
        }
    }
    let (queues, mut rxs) = shard_queues(2, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            ColumnarEncoder::default(),
            ByOffset,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // Offsets 0..6 route 0,1,0,1,0,1, interleaved across two per-shard
    // encoders. A single shared encoder would mix these into one block.
    let bufs = payloads(&["s0a", "s1a", "s0b", "s1b", "s0c", "s1c"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    let _ = c.flush();

    let block0 = rxs[0].try_recv().expect("shard 0 block");
    let block1 = rxs[1].try_recv().expect("shard 1 block");
    assert_eq!(
        decode_block(&block0.frame),
        vec![b"s0a".to_vec(), b"s0b".to_vec(), b"s0c".to_vec()],
        "shard 0's block holds only shard 0's rows, in order"
    );
    assert_eq!(
        decode_block(&block1.frame),
        vec![b"s1a".to_vec(), b"s1b".to_vec(), b"s1c".to_vec()],
    );
    assert_eq!((block0.rows, block1.rows), (3, 3));
}

#[test]
fn columnar_buffered_rows_at_teardown_fail_for_replay() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            ColumnarEncoder::default(),
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["buffered-but-never-sealed"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    // No flush: the row is buffered in the encoder and never becomes a block.
    drop(c); // teardown drops the shard (encoder + its captured acks)
    drop(batch);
    assert_eq!(
        ack_rx.try_recv().unwrap().status,
        AckStatus::Failed,
        "buffered-but-unwritten rows must fail so they replay after restart"
    );
}

// ---- factory ----------------------------------------------------------------

#[test]
fn factory_stamps_independent_chains() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let factory = chain_owned(OwnedPassthrough, "test", "main")
        .map(|b: Vec<u8>| b)
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build_factory();

    let mut c1 = factory.make();
    let mut c2 = factory.make();

    let b1 = payloads(&["one"]);
    let b2 = payloads(&["two"]);
    let (mut batch1, _r1) = TestBatch::new(&b1);
    let (mut batch2, _r2) = TestBatch::new(&b2);
    assert!(matches!(c1.push_batch(&mut batch1, 0), PushOutcome::Done));
    assert!(matches!(c2.push_batch(&mut batch2, 0), PushOutcome::Done));
    let _ = c1.flush();
    let _ = c2.flush();
    let rows = drain_rows(&mut rxs[0]);
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&b"one".to_vec()));
    assert!(rows.contains(&b"two".to_vec()));
}

// ---- split terminal ----------------------------------------------------------

#[test]
fn split_routes_records_to_their_typed_branch() {
    // One borrowed source stream fans into two heterogeneously-typed branches:
    // `a*` keys route their body to the SubEvent branch, `k*` keys route their
    // key to the KeyEvent branch. `z*` matches neither (unmatched Skip).
    let (sub_q, mut sub_rx) = shard_queues(1, 64);
    let (key_q, mut key_rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("sub".into(), sub_q, Arc::clone(&budget)),
    );
    let key = split.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new("key".into(), key_q, Arc::clone(&budget)),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
            } else if e.key.starts_with('k') {
                out.emit(
                    key,
                    KeyEvent {
                        key: e.key.as_bytes(),
                    },
                );
            }
            // else: matches no branch -> `unmatched` (Skip here)
        })
        .build();

    let bufs = payloads(&["a1:body-a", "k1:body-k", "z9:dropme"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    assert_eq!(
        drain_rows(&mut sub_rx[0]),
        vec![b"body-a".to_vec()],
        "the a-keyed record's body reached the SubEvent branch"
    );
    assert_eq!(
        drain_rows(&mut key_rx[0]),
        vec![b"k1".to_vec()],
        "the k-keyed record's key reached the KeyEvent branch"
    );

    // The unmatched `z9` record was dropped by the Skip policy; its ack share
    // releases as success, so the batch resolves Delivered.
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

#[test]
fn split_unmatched_fail_stops_the_pipeline() {
    let (sub_q, _rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Fail);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("sub".into(), sub_q, budget),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
            }
        })
        .build();

    let bufs = payloads(&["z9:nomatch"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("unmatched record under Fail policy must stop the pipeline");
    };
    assert!(f.reason.contains("no split branch"));
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// Pins the type name a split handle's `Debug` output carries, reached through
/// the `ops` re-export.
#[test]
fn a_split_handle_debug_names_its_type() {
    let (sub_q, _rx) = shard_queues(1, 64);
    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let sub: crate::ops::SplitBranch<SubF> = split.add(
        SubEncoder,
        ToZero,
        crate::ops::SplitTarget::new("sub".into(), sub_q, Arc::new(InflightBudget::new())),
    );
    assert_eq!(format!("{sub:?}"), "SplitBranch { idx: 0 }");
}

/// Pins that emitting a handle whose index lies past another split's branches
/// panics with a message naming the handle type.
#[test]
#[should_panic(expected = "this SplitBranch<F> handle does not name a branch")]
fn split_emit_panics_on_a_handle_from_another_split() {
    let budget = Arc::new(InflightBudget::new());
    let (a0_q, _a0_rx) = shard_queues(1, 64);
    let (a1_q, _a1_rx) = shard_queues(1, 64);
    let mut a = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let _a0 = a.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("a0".into(), a0_q, Arc::clone(&budget)),
    );
    let a1 = a.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("a1".into(), a1_q, Arc::clone(&budget)),
    );

    let (b_q, _b_rx) = shard_queues(1, 64);
    let mut b = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let _b0 = b.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("b0".into(), b_q, budget),
    );
    let mut c = b
        .route(move |e: LogEvent<'_>, out| out.emit(a1, SubEvent { chunk: e.body }))
        .build();

    let bufs = payloads(&["a1:x"]);
    let (mut batch, _ack_rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
}

/// Pins that emitting a handle into a branch of another record family panics
/// with a message naming the handle type.
#[test]
#[should_panic(expected = "this SplitBranch<F> handle does not name a branch")]
fn split_emit_panics_on_a_handle_of_the_wrong_family() {
    let budget = Arc::new(InflightBudget::new());
    let (a_q, _a_rx) = shard_queues(1, 64);
    let mut a = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let a0 = a.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("a0".into(), a_q, Arc::clone(&budget)),
    );

    let (b_q, _b_rx) = shard_queues(1, 64);
    let mut b = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let _b0 = b.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new("b0".into(), b_q, budget),
    );
    let mut c = b
        .route(move |e: LogEvent<'_>, out| out.emit(a0, SubEvent { chunk: e.body }))
        .build();

    let bufs = payloads(&["a1:x"]);
    let (mut batch, _ack_rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
}

#[test]
fn split_holds_watermark_until_every_branch_is_written() {
    // A single source batch fans across two branches; the batch resolves
    // Delivered only once BOTH branches' chunks are durably written, the
    // multi-sink at-least-once contract, straight out of the shared AckRef.
    let (sub_q, mut sub_rx) = shard_queues(1, 64);
    let (key_q, mut key_rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Fail);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("sub".into(), sub_q, Arc::clone(&budget)),
    );
    let key = split.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new("key".into(), key_q, Arc::clone(&budget)),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
            } else {
                out.emit(
                    key,
                    KeyEvent {
                        key: e.key.as_bytes(),
                    },
                );
            }
        })
        .build();

    let bufs = payloads(&["a:xa", "k:xk"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    drop(batch);

    // Deliver only the SubEvent branch: the KeyEvent branch still holds an ack
    // clone of the same source batch, so the watermark must NOT advance.
    while let Ok(chunk) = sub_rx[0].try_recv() {
        chunk.acks.deliver();
    }
    assert!(
        ack_rx.try_recv().is_err(),
        "batch stays unresolved while a branch has not written"
    );

    // Deliver the KeyEvent branch too: the last clone drops and it resolves.
    while let Ok(chunk) = key_rx[0].try_recv() {
        chunk.acks.deliver();
    }
    assert_eq!(
        ack_rx
            .try_recv()
            .expect("batch resolves once all branches wrote")
            .status,
        AckStatus::Delivered
    );
}

#[test]
fn split_one_branch_failure_fails_the_whole_batch() {
    // Worst-status merge: if any branch's write is abandoned (its chunk's
    // AckSet drops undelivered), the source batch resolves Failed so its
    // offsets never commit, even though the other branch wrote successfully.
    let (sub_q, mut sub_rx) = shard_queues(1, 64);
    let (key_q, mut key_rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Fail);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("sub".into(), sub_q, Arc::clone(&budget)),
    );
    let key = split.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new("key".into(), key_q, Arc::clone(&budget)),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
            } else {
                out.emit(
                    key,
                    KeyEvent {
                        key: e.key.as_bytes(),
                    },
                );
            }
        })
        .build();

    let bufs = payloads(&["a:xa", "k:xk"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    drop(batch);

    // The SubEvent branch writes durably...
    while let Ok(chunk) = sub_rx[0].try_recv() {
        chunk.acks.deliver();
    }
    // ...but the KeyEvent branch's write is abandoned (chunk dropped undelivered).
    while let Ok(chunk) = key_rx[0].try_recv() {
        drop(chunk);
    }
    assert_eq!(
        ack_rx.try_recv().expect("batch resolves").status,
        AckStatus::Failed,
        "a single branch's abandoned write must fail the whole batch"
    );
}

// ---- metrics ------------------------------------------------------------------

crate::metric! {
    /// Chains that attached their metrics.
    HITS_TOTAL: CounterFamily<()> = "hits_total";
}

/// Declares `ty` as its component type, records whether `attach_metrics`
/// carried a `Meter`, and counts one hit on the `Meter` it receives.
struct TypedDeser {
    ty: &'static str,
    received: Arc<std::sync::Mutex<Option<bool>>>,
}

impl Deserializer<Owned<Vec<u8>>> for TypedDeser {
    fn deserialize<'buf>(
        &mut self,
        _raw: &RawPayload<'buf>,
        _ack: &AckRef,
        _out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        Ok(())
    }

    fn component_type(&self) -> &str {
        self.ty
    }

    fn attach_metrics(&mut self, cx: crate::deser::DeserMetricsCtx) {
        *self.received.lock().expect("unpoisoned") = Some(cx.meter.is_some());
        if let Some(meter) = cx.meter {
            meter.counter(&HITS_TOTAL, ()).increment(1);
        }
    }
}

/// Starts a chain labeled `pipeline` and `main` over a `TypedDeser`
/// of type `ty`, and returns what it received and the rendered exposition.
fn chain_with_typed_deser(pipeline: &'static str, ty: &'static str) -> (Option<bool>, String) {
    let received = Arc::new(std::sync::Mutex::new(None));
    let deser = TypedDeser {
        ty,
        received: Arc::clone(&received),
    };
    let rendered = crate::metrics::render_local(|| {
        let _chain = chain_owned::<Vec<u8>, _>(deser, pipeline, "main");
    });
    let got = *received.lock().expect("unpoisoned");
    (got, rendered)
}

#[test]
fn a_deserializer_receives_a_meter_scoped_and_labeled_like_its_stage() {
    let (received, rendered) = chain_with_typed_deser("deser-meter", "probe");
    assert_eq!(received, Some(true), "{rendered}");
    let labels = [
        ("pipeline", "deser-meter"),
        ("component", "main.deserializer"),
        ("component_type", "probe"),
    ];
    assert_eq!(
        spate_test::metric_value(&rendered, "spate_probe_deser_hits_total", &labels),
        Some(1.0),
        "{rendered}"
    );
    assert!(
        !spate_test::metric_series(&rendered, names::DESER_RECORDS_TOTAL, &labels).is_empty(),
        "the stage carries the deserializer's labels: {rendered}"
    );
}

/// Pins the type the shipped `BytesPassthrough` declares, which labels its
/// chain's deserializer stage.
#[test]
fn a_passthrough_deserializer_labels_its_stage_passthrough() {
    let rendered = crate::metrics::render_local(|| {
        let _chain =
            chain_owned::<Vec<u8>, _>(crate::deser::BytesPassthrough, "deser-passthrough", "main");
    });
    assert!(
        !spate_test::metric_series(
            &rendered,
            names::DESER_RECORDS_TOTAL,
            &[
                ("pipeline", "deser-passthrough"),
                ("component", "main.deserializer"),
                ("component_type", "passthrough"),
            ],
        )
        .is_empty(),
        "{rendered}"
    );
}

#[test]
fn stages_flush_batch_metrics() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(LogDeser, "testpipe", "main")
            .filter(non_empty)
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["a:1|2", "b:", "ERR:x"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    });
    let rendered = handle.render();
    assert!(
        rendered.contains("spate_operator_records_in_total"),
        "operator counters exported: {rendered}"
    );
    assert!(
        rendered.contains(r#"component="main.0_filter""#),
        "filter stage labeled: {rendered}"
    );
    assert!(
        rendered.contains(r#"reason="filtered""#),
        "filtered drop counted: {rendered}"
    );
    assert!(
        rendered.contains(r#"component="main.deserializer""#),
        "deser metrics present: {rendered}"
    );
    assert!(
        rendered.contains(r#"component="main.1_flat_map""#),
        "flat_map stage present: {rendered}"
    );
}

/// Every `spate_operator_errors_total` series in `rendered`, sorted.
fn error_series(rendered: &str) -> Vec<MetricSample> {
    sorted(spate_test::metric_series(
        rendered,
        names::OPERATOR_ERRORS_TOTAL,
        &[],
    ))
}

/// The labels a stage of this index and kind publishes under.
fn stage_labels(idx: usize, kind: &str) -> [(&'static str, String); 3] {
    [
        ("pipeline", "errtest".to_owned()),
        ("component", format!("main.{idx}_{kind}")),
        ("component_type", kind.to_owned()),
    ]
}

/// The labels a split branch's terminal publishes under.
fn branch_labels(sink: &str) -> [(&'static str, String); 3] {
    [
        ("pipeline", "errtest".to_owned()),
        ("component", format!("main.sink.{sink}")),
        ("component_type", "sink_handoff".to_owned()),
    ]
}

/// The `spate_operator_errors_total` series one stage publishes, in
/// [`error_series`] order. Handles register eagerly, so a stage that has not
/// erred still renders both values at `0`.
fn stage_errors(
    labels: &[(&'static str, String); 3],
    record_level: u64,
    fatal: u64,
) -> Vec<MetricSample> {
    [("fatal", fatal), ("record_level", record_level)]
        .into_iter()
        .map(|(error_type, value)| MetricSample {
            labels: labels
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .chain([("error_type".to_owned(), error_type.to_owned())])
                .collect(),
            #[expect(clippy::cast_precision_loss, reason = "a test count")]
            value: value as f64,
        })
        .collect()
}

fn sorted(mut v: Vec<MetricSample>) -> Vec<MetricSample> {
    v.sort_by(|a, b| a.labels.cmp(&b.labels));
    v
}

/// A `try_map` stopping the pipeline is counted on the stage that stopped it,
/// and no stage carries a `retryable` series. Regression for #335.
#[test]
fn a_try_map_fail_trip_counts_a_fatal_on_its_own_stage() {
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain_owned(OwnedPassthrough, "errtest", "main")
            .try_map(
                |b: Vec<u8>| -> Result<Vec<u8>, &'static str> {
                    if b == b"boom" { Err("kaboom") } else { Ok(b) }
                },
                ErrorPolicy::Fail,
            )
            .sink(
                VecEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["fine", "boom", "after"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    });

    let mut expected = stage_errors(&stage_labels(0, "try_map"), 0, 1);
    expected.extend(stage_errors(&stage_labels(1, "sink_handoff"), 0, 0));
    assert_eq!(
        error_series(&rendered),
        sorted(expected),
        "the try_map stage is the only one that erred, and no stage carries a \
         retryable series:\n{rendered}"
    );
}

/// An encoder error counts under the `error_type` naming its disposition. A
/// `Fatal` class overrides the Skip policy and counts as fatal.
#[test]
fn encoder_error_classes_land_on_their_own_error_type() {
    let record_level = crate::metrics::render_local(|| {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain(LogDeser, "errtest", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();
        let bufs = payloads(&["a:ok|BADROW"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        let _ = c.flush();
        drain_rows(&mut rxs[0]);
    });
    let mut expected = stage_errors(&stage_labels(0, "flat_map"), 0, 0);
    expected.extend(stage_errors(&stage_labels(1, "sink_handoff"), 1, 0));
    assert_eq!(
        error_series(&record_level),
        sorted(expected),
        "a skipped row is record-level:\n{record_level}"
    );

    let fatal = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(LogDeser, "errtest", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(), // encode_policy: Skip, which Fatal overrides
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();
        let bufs = payloads(&["a:FATALROW|FATALROW|ok"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    });
    let mut expected = stage_errors(&stage_labels(0, "flat_map"), 0, 0);
    expected.extend(stage_errors(&stage_labels(1, "sink_handoff"), 0, 1));
    assert_eq!(
        error_series(&fatal),
        sorted(expected),
        "a Fatal-class encoder error overrides Skip and counts a fatal:\n{fatal}"
    );
}

/// A record matching no split branch counts a fatal under `Fail`, and under
/// `Skip` counts a drop and no error.
#[test]
fn split_unmatched_counts_a_fatal_only_under_the_fail_policy() {
    let fail = crate::metrics::render_local(|| {
        let (sub_q, _rx) = shard_queues(1, 64);
        let mut split = chain(LogDeser, "errtest", "main").split(ErrorPolicy::Fail);
        let sub = split.add::<SubF, _, _>(
            SubEncoder,
            ToZero,
            SplitTarget::new("sub".into(), sub_q, Arc::new(InflightBudget::new())),
        );
        let mut c = split
            .route(move |e: LogEvent<'_>, out| {
                if e.key.starts_with('a') {
                    out.emit(sub, SubEvent { chunk: e.body });
                }
            })
            .build();
        let bufs = payloads(&["z9:nomatch"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    });
    let mut expected = stage_errors(&stage_labels(0, "split"), 0, 1);
    expected.extend(stage_errors(&branch_labels("sub"), 0, 0));
    assert_eq!(
        error_series(&fail),
        sorted(expected),
        "the split stage stopped the pipeline:\n{fail}"
    );

    let skip = crate::metrics::render_local(|| {
        let (sub_q, _rx) = shard_queues(1, 64);
        let mut split = chain(LogDeser, "errtest", "main").split(ErrorPolicy::Skip);
        let sub = split.add::<SubF, _, _>(
            SubEncoder,
            ToZero,
            SplitTarget::new("sub".into(), sub_q, Arc::new(InflightBudget::new())),
        );
        let mut c = split
            .route(move |e: LogEvent<'_>, out| {
                if e.key.starts_with('a') {
                    out.emit(sub, SubEvent { chunk: e.body });
                }
            })
            .build();
        let bufs = payloads(&["z9:nomatch"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    });
    let mut expected = stage_errors(&stage_labels(0, "split"), 0, 0);
    expected.extend(stage_errors(&branch_labels("sub"), 0, 0));
    assert_eq!(
        error_series(&skip),
        sorted(expected),
        "an unrouted record under Skip is a drop, not an error:\n{skip}"
    );
    assert!(
        skip.contains(r#"reason="unrouted""#),
        "it is counted as a drop:\n{skip}"
    );
}

/// A `finish_chunk` failure is returned by the `flush` that latched it and
/// counts one fatal, however many times the stage is flushed afterwards.
/// Regression for #351.
#[test]
fn a_finish_chunk_failure_counts_a_fatal_on_the_stage_that_raised_it() {
    let rendered = crate::metrics::render_local(|| {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain_owned(OwnedPassthrough, "errtest", "main")
            .sink(
                BrokenFinishEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["row"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        let PushOutcome::Fatal(f) = c.flush() else {
            panic!("a failed finalize must be fatal");
        };
        assert_eq!(
            f.reason,
            "sink error (Fatal): cannot finalize the block: scripted cause"
        );
        // The drain flushes again over the same rows.
        let _ = c.flush();
        let _ = c.flush();
        assert!(
            rxs[0].try_recv().is_err(),
            "a chunk whose finalize failed must not be shipped"
        );
    });

    assert_eq!(
        error_series(&rendered),
        stage_errors(&stage_labels(0, "sink_handoff"), 0, 1),
        "a broken finalize is one fatal for the stage that raised it:\n{rendered}"
    );
}

/// A record the Skip policy drops counts a record-level error and no fatal.
#[test]
fn a_skipped_record_counts_no_fatal() {
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain_owned(OwnedPassthrough, "errtest", "main")
            .try_map(
                |b: Vec<u8>| -> Result<Vec<u8>, &'static str> {
                    if b == b"boom" { Err("kaboom") } else { Ok(b) }
                },
                ErrorPolicy::Skip,
            )
            .sink(
                VecEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["fine", "boom"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    });

    let mut expected = stage_errors(&stage_labels(0, "try_map"), 1, 0);
    expected.extend(stage_errors(&stage_labels(1, "sink_handoff"), 0, 0));
    assert_eq!(
        error_series(&rendered),
        sorted(expected),
        "a Skip trip is record-level and stops nothing:\n{rendered}"
    );
}

/// `ChainFactory` promises `Send + Sync` when its parts are, so no stage may
/// hold a non-`Sync` field.
#[test]
fn a_chain_factory_of_sync_parts_is_sync() {
    fn assert_send_sync<T: Send + Sync>(_: &T) {}
    let (queues, _rxs) = shard_queues(1, 64);
    let factory = chain_owned(OwnedPassthrough, "test", "main")
        .try_map(
            |b: Vec<u8>| -> Result<Vec<u8>, &'static str> { Ok(b) },
            ErrorPolicy::Fail,
        )
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        );
    assert_send_sync(&factory);
}

// ---- teardown safety --------------------------------------------------------

#[test]
fn dropping_a_blocked_chain_fails_unsent_acks() {
    // Queue capacity 1 and per-row chunk sealing: the first chunk fills the
    // queue, the second parks. Tearing the chain down without draining must
    // resolve the batch Failed, never Delivered, or offsets would commit
    // for rows that no sink ever wrote.
    let (queues, rxs) = shard_queues(1, 1);
    let budget = Arc::new(InflightBudget::new());
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let c = chain(LogDeser, "test", "main")
        .filter(non_empty)
        .flat_map::<SubF, _>(split_body)
        .sink(SubEncoder, ToZero, cfg, queues, Arc::clone(&budget));
    let mut c = c.build();

    let bufs = payloads(&["a:one", "b:two"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    let _ = c.flush();
    drop(batch);
    drop(c);
    // The successfully-queued first chunk still holds an ack clone; the
    // batch resolves once the sink side lets go of it too.
    drop(rxs);
    let msg = ack_rx.try_recv().expect("batch resolves at teardown");
    assert_eq!(
        msg.status,
        AckStatus::Failed,
        "unsent output must fail the batch so its offsets never commit"
    );
}

#[test]
fn dropping_a_chain_with_partial_buffers_fails_their_acks() {
    // Default chunk config: rows accumulate in the shard buffer and are
    // never sealed. Dropping the chain without flush() must fail the batch.
    let (queues, _rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain(LogDeser, "test", "main")
        .filter(non_empty)
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = payloads(&["a:one|two"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    drop(batch);
    drop(c); // no flush: rows still buffered
    let msg = ack_rx.try_recv().expect("batch resolves at teardown");
    assert_eq!(msg.status, AckStatus::Failed);
}

// ---- not-ready replay -------------------------------------------------------

/// Wraps LogDeser; payloads whose body starts with `wait:` return NotReady
/// a fixed number of times before decoding normally.
struct FlakyDeser {
    inner: LogDeser,
    not_ready_remaining: u32,
    attempts_on_flaky: u32,
}

impl Deserializer<LogF> for FlakyDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, LogEvent<'buf>>,
    ) -> Result<(), DeserError> {
        if raw.bytes.ends_with(b"|wait") {
            self.attempts_on_flaky += 1;
            if self.not_ready_remaining > 0 {
                self.not_ready_remaining -= 1;
                return Err(DeserError::not_ready("schema fetch in flight"));
            }
        }
        self.inner.deserialize(raw, ack, out)
    }
}

#[test]
fn not_ready_blocks_then_replays_without_loss_or_duplication() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain(
        FlakyDeser {
            inner: LogDeser,
            not_ready_remaining: 2,
            attempts_on_flaky: 0,
        },
        "test",
        "main",
    )
    .filter(non_empty)
    .flat_map::<SubF, _>(split_body)
    .sink(
        SubEncoder,
        ToZero,
        ChunkConfig::default(),
        queues,
        Arc::clone(&budget),
    )
    .build();

    // Payload 1 is the flaky one; payloads 0 and 2 decode immediately.
    let bufs = payloads(&["a:one", "b:two|wait", "c:three"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);

    // First push: payload 0 flows, payload 1 reports NotReady → Blocked at
    // index 1, and the payload is stashed for replay.
    let PushOutcome::Blocked { resume_at, reason } = c.push_batch(&mut batch, 0) else {
        panic!("expected Blocked while the schema is not ready");
    };
    assert_eq!(resume_at, 1);
    assert_eq!(
        reason,
        BlockReason::NotReady,
        "a dependency wait must not read as sink backpressure"
    );

    // Still not ready: Blocked again at the same index.
    let PushOutcome::Blocked { resume_at, .. } = c.push_batch(&mut batch, 1) else {
        panic!("expected Blocked on second attempt");
    };
    assert_eq!(resume_at, 1);

    // Ready now: the replayed payload decodes and the rest of the batch
    // completes.
    assert!(matches!(c.push_batch(&mut batch, 1), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let rows = drain_rows(&mut rxs[0]);
    assert_eq!(
        rows,
        vec![
            b"one".to_vec(),
            b"two".to_vec(),
            b"wait".to_vec(),
            b"three".to_vec()
        ],
        "every record exactly once, in order"
    );

    // NotReady is not an error: the batch resolves Delivered.
    drop(batch);
    drop(c);
    let msg = ack_rx.try_recv().expect("batch resolved");
    assert_eq!(msg.status, AckStatus::Delivered);
}

/// After the driver abandons a batch blocked mid-push at shutdown,
/// `abandon_batch` must clear the chain's mid-batch cursor and not-ready
/// stash so a fresh batch pushed from index 0 neither trips the resume
/// asserts (debug) nor replays the stale payload under the new ack
/// (release). Terminal chunks already parked from the abandoned batch keep
/// their own (now failed) acks.
#[test]
fn abandon_batch_resets_mid_batch_state_for_the_next_batch() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain(
        FlakyDeser {
            inner: LogDeser,
            // Never becomes ready during this test: the flaky payload always
            // reports NotReady and stays stashed until we abandon it.
            not_ready_remaining: 9,
            attempts_on_flaky: 0,
        },
        "test",
        "main",
    )
    .flat_map::<SubF, _>(split_body)
    .sink(
        SubEncoder,
        ToZero,
        ChunkConfig::default(),
        queues,
        Arc::clone(&budget),
    )
    .build();

    // Batch 1: payload 0 ("a:one") flows into the terminal, payload 1
    // ("b:two|wait") reports NotReady → blocked mid-batch at cursor 1 with
    // the payload stashed.
    let b1 = payloads(&["a:one", "b:two|wait"]);
    let (mut batch1, _ack1_rx) = TestBatch::new(&b1);
    let PushOutcome::Blocked { resume_at, reason } = c.push_batch(&mut batch1, 0) else {
        panic!("expected Blocked NotReady");
    };
    assert_eq!(resume_at, 1);
    assert_eq!(reason, BlockReason::NotReady);

    // The driver's shutdown-abandon path: fail the ack, then discard the
    // chain's per-batch state.
    batch1.ack().fail();
    c.abandon_batch();
    drop(batch1);

    // A fresh batch from index 0. Without abandon_batch this would panic on
    // `debug_assert_eq!(from, self.cursor)` (0 != 1) or replay "b:two|wait".
    let b2 = payloads(&["c:three", "d:four"]);
    let (mut batch2, ack2_rx) = TestBatch::new(&b2);
    assert!(matches!(c.push_batch(&mut batch2, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let rows = drain_rows(&mut rxs[0]);
    // "one" is batch 1's already-parked terminal row (kept, with its failed
    // ack); the stashed "two"/"wait" is gone; batch 2's rows follow. No
    // duplication, no misattributed replay.
    assert_eq!(
        rows,
        vec![b"one".to_vec(), b"three".to_vec(), b"four".to_vec()]
    );
    drop(batch2);
    assert_eq!(ack2_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

// ---- fatal deserializer -----------------------------------------------------

/// Wraps LogDeser; payloads ending in `|fatal` report NotReady
/// `not_ready_first` times, then `DeserErrorKind::Fatal`.
struct FatalDeser {
    not_ready_first: u32,
}

impl Deserializer<LogF> for FatalDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, LogEvent<'buf>>,
    ) -> Result<(), DeserError> {
        if raw.bytes.ends_with(b"|fatal") {
            if self.not_ready_first > 0 {
                self.not_ready_first -= 1;
                return Err(DeserError::not_ready("schema fetch in flight"));
            }
            return Err(
                DeserError::fatal("registry rejected the credentials").with_source(ScriptedCause)
            );
        }
        LogDeser.deserialize(raw, ack, out)
    }
}

/// A fatal deserializer error stops the chain under the Skip policy, fails
/// the batch, and counts the payload as an error but not as a skip drop.
#[test]
fn a_fatal_deser_error_stops_the_chain_under_skip() {
    let mut ack_status = None;
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(FatalDeser { not_ready_first: 0 }, "fataltest", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["a:one", "b:two|fatal", "c:three"]);
        let (mut batch, ack_rx) = TestBatch::new(&bufs);
        let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
            panic!("expected Fatal whatever the Skip policy");
        };
        assert_eq!(f.component, "deserializer");
        assert_eq!(
            f.reason,
            "registry rejected the credentials: scripted cause"
        );
        drop(batch);
        drop(c);
        ack_status = Some(ack_rx.try_recv().expect("batch resolved").status);
    });
    assert_eq!(ack_status, Some(AckStatus::Failed));
    let name = names::DESER_RECORDS_TOTAL;
    assert_eq!(
        spate_test::metric_value(&rendered, name, &[("outcome", "error")]),
        Some(1.0),
        "{rendered}"
    );
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            names::DESER_RECORDS_DROPPED_TOTAL,
            &[("reason", "skip_policy")]
        ),
        Some(0.0),
        "{rendered}"
    );
}

/// Wraps LogDeser; payloads ending in `|noschema` report a schema the
/// deserializer cannot obtain.
struct SchemaUnavailableDeser;

impl Deserializer<LogF> for SchemaUnavailableDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, LogEvent<'buf>>,
    ) -> Result<(), DeserError> {
        if raw.bytes.ends_with(b"|noschema") {
            return Err(DeserError::schema_unavailable("schema 7 is not registered")
                .with_source(ScriptedCause));
        }
        LogDeser.deserialize(raw, ack, out)
    }
}

/// A schema-unavailable payload follows the stage's policy: under `Skip` it
/// is dropped and counted as an error and a skip drop, and the batch goes on.
#[test]
fn a_schema_unavailable_payload_is_dropped_and_counted_under_skip() {
    let mut rows = Vec::new();
    let mut ack_status = None;
    let rendered = crate::metrics::render_local(|| {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain(SchemaUnavailableDeser, "noschematest", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["a:x", "b:poison|noschema", "c:y"]);
        let (mut batch, ack_rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        assert!(matches!(c.flush(), PushOutcome::Done));
        rows = drain_rows(&mut rxs[0]);
        drop(batch);
        ack_status = Some(ack_rx.try_recv().expect("batch resolved").status);
    });
    assert_eq!(rows, vec![b"x".to_vec(), b"y".to_vec()]);
    assert_eq!(ack_status, Some(AckStatus::Delivered));
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            names::DESER_RECORDS_TOTAL,
            &[("outcome", "error")]
        ),
        Some(1.0),
        "{rendered}"
    );
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            names::DESER_RECORDS_DROPPED_TOTAL,
            &[("reason", "skip_policy")]
        ),
        Some(1.0),
        "{rendered}"
    );
}

/// Under `Fail` a payload the deserializer refuses counts as an error and
/// never as a drop, since the batch fails and the payload replays.
#[test]
fn a_deserializer_error_under_fail_counts_an_error_and_no_drop() {
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(SchemaUnavailableDeser, "noschematest", "main")
            .with_deser_error_policy(ErrorPolicy::Fail)
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let bufs = payloads(&["a:x", "b:poison|noschema", "c:y"]);
        let (mut batch, _ack_rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    });
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            names::DESER_RECORDS_TOTAL,
            &[("outcome", "error")]
        ),
        Some(1.0),
        "{rendered}"
    );
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            names::DESER_RECORDS_DROPPED_TOTAL,
            &[("reason", "skip_policy")]
        )
        .unwrap_or(0.0),
        0.0,
        "{rendered}"
    );
}

/// Under `Fail` a schema-unavailable payload stops the chain with the
/// error's full text as the reason.
#[test]
fn a_schema_unavailable_payload_stops_the_chain_under_fail() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain(SchemaUnavailableDeser, "test", "main")
        .with_deser_error_policy(ErrorPolicy::Fail)
        .flat_map::<SubF, _>(split_body)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["a:x", "b:poison|noschema", "c:y"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
        panic!("expected fatal under Fail");
    };
    assert_eq!(f.component, "deserializer");
    assert_eq!(
        f.reason,
        "schema unavailable: schema 7 is not registered: scripted cause"
    );
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// A payload that reports NotReady and then Fatal on replay fails the batch
/// and clears the stash, so the next batch starts cleanly at index 0.
#[test]
fn a_fatal_on_replay_fails_the_batch_and_clears_the_stash() {
    let mut statuses = Vec::new();
    let rendered = crate::metrics::render_local(|| {
        let (queues, _rxs) = shard_queues(1, 64);
        let mut c = chain(FatalDeser { not_ready_first: 1 }, "fataltest", "main")
            .flat_map::<SubF, _>(split_body)
            .sink(
                SubEncoder,
                ToZero,
                ChunkConfig::default(),
                queues,
                Arc::new(InflightBudget::new()),
            )
            .build();

        let b1 = payloads(&["a:one", "b:two|fatal"]);
        let (mut batch1, ack1_rx) = TestBatch::new(&b1);
        let PushOutcome::Blocked { resume_at, reason } = c.push_batch(&mut batch1, 0) else {
            panic!("expected Blocked NotReady");
        };
        assert_eq!((resume_at, reason), (1, BlockReason::NotReady));
        assert!(matches!(
            c.push_batch(&mut batch1, 1),
            PushOutcome::Fatal(_)
        ));
        drop(batch1);

        let b2 = payloads(&["c:three"]);
        let (mut batch2, ack2_rx) = TestBatch::new(&b2);
        assert!(matches!(c.push_batch(&mut batch2, 0), PushOutcome::Done));
        drop(batch2);
        drop(c);
        statuses.push(ack1_rx.try_recv().expect("batch 1 resolved").status);
        statuses.push(ack2_rx.try_recv().expect("batch 2 resolved").status);
    });
    assert_eq!(statuses[0], AckStatus::Failed);
    let name = names::DESER_NOT_READY_REPLAYS_TOTAL;
    assert_eq!(
        spate_test::metric_value(&rendered, name, &[("pipeline", "fataltest")]),
        Some(1.0),
        "{rendered}"
    );
}

// ---- frame codec -------------------------------------------------------------

/// Where each [`PrefixCodec`] call ran, in call order.
type CodecCalls = Arc<std::sync::Mutex<Vec<std::thread::ThreadId>>>;

/// A [`FrameCodec`] that writes `prefix` followed by the chunk, and records the
/// thread of each call.
struct PrefixCodec {
    prefix: &'static [u8],
    out: Vec<u8>,
    calls: CodecCalls,
}

impl FrameCodec for PrefixCodec {
    fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
        self.calls.lock().unwrap().push(std::thread::current().id());
        self.out.clear();
        self.out.extend_from_slice(self.prefix);
        self.out.extend_from_slice(chunk);
        Ok(&self.out)
    }
}

fn prefix_codec(prefix: &'static [u8]) -> (FrameCodecFactory, CodecCalls) {
    let calls = CodecCalls::default();
    let shared = Arc::clone(&calls);
    let factory = FrameCodecFactory::new(move || {
        Box::new(PrefixCodec {
            prefix,
            out: Vec::new(),
            calls: Arc::clone(&shared),
        })
    });
    (factory, calls)
}

/// A [`FrameCodec`] whose output is the first half of its input, so a coded
/// frame is shorter than the chunk it came from.
#[derive(Default)]
struct HalvingCodec {
    out: Vec<u8>,
}

impl FrameCodec for HalvingCodec {
    fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
        self.out.clear();
        self.out.extend_from_slice(&chunk[..chunk.len() / 2]);
        Ok(&self.out)
    }
}

fn halving_codec() -> FrameCodecFactory {
    FrameCodecFactory::new(|| Box::new(HalvingCodec::default()))
}

/// A [`FrameCodec`] that fails its first call fatally and writes `C:` before
/// the chunk after that.
#[derive(Default)]
struct FailOnceCodec {
    failed: bool,
    out: Vec<u8>,
}

impl FrameCodec for FailOnceCodec {
    fn encode_frame(&mut self, chunk: &[u8]) -> Result<&[u8], SinkError> {
        if !self.failed {
            self.failed = true;
            return Err(SinkError::fatal("cannot code the chunk"));
        }
        self.out.clear();
        self.out.extend_from_slice(b"C:");
        self.out.extend_from_slice(chunk);
        Ok(&self.out)
    }
}

/// Each sealed chunk passes through the queues' codec exactly once, on the
/// thread that pushed the records, and the chunk records the length the
/// encoder wrote.
#[test]
fn a_frame_codec_codes_each_chunk_once_on_the_pipeline_thread() {
    let (factory, calls) = prefix_codec(b"P:");
    let (queues, mut rxs) = shard_queues(1, 64);
    let queues = queues.with_frame_codec(factory);
    // A 1-byte target seals a chunk after every record.
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            cfg,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["r0", "r11", "r222"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let mut rows = Vec::new();
    while let Ok(chunk) = rxs[0].try_recv() {
        let raw = chunk
            .frame
            .strip_prefix(b"P:")
            .expect("every shipped frame is the codec's output");
        assert_eq!(chunk.raw_len, raw.len(), "raw_len is the encoder's length");
        rows.extend(decode_rows(raw));
        chunk.acks.deliver();
    }
    assert_eq!(
        rows,
        vec![b"r0".to_vec(), b"r11".to_vec(), b"r222".to_vec()]
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 3, "one codec call per sealed chunk");
    assert!(
        calls.iter().all(|&t| t == std::thread::current().id()),
        "the codec runs on the thread that pushed the records"
    );
}

/// The in-flight budget grows by the chunk's length before the codec.
#[test]
fn budget_counts_the_frame_before_the_codec() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues.with_frame_codec(halving_codec()),
            Arc::clone(&budget),
        )
        .build();

    let bufs = payloads(&["0123456789"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let chunk = rxs[0].try_recv().expect("one chunk");
    assert_eq!(chunk.raw_len, 14);
    assert_eq!(chunk.frame.len(), 7);
    assert_eq!(
        budget.usage(),
        chunk.raw_len,
        "the budget counts the chunk before the codec"
    );
    chunk.acks.deliver();
}

/// Tearing the stage down releases each parked chunk's pre-codec length, the
/// amount its seal added to the budget.
#[test]
fn parked_chunks_release_their_raw_bytes_on_drop() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let budget = Arc::new(InflightBudget::new());
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            cfg,
            queues.with_frame_codec(halving_codec()),
            Arc::clone(&budget),
        )
        .build();

    // Two seals: the first fills the one-slot queue, the second parks.
    let bufs = payloads(&["first", "second"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    let _ = c.push_batch(&mut batch, 0);
    drop(c);

    let queued = rxs[0].try_recv().expect("the first chunk is queued");
    assert_ne!(queued.raw_len, queued.frame.len());
    assert_eq!(
        budget.usage(),
        queued.raw_len,
        "only the queued chunk's raw bytes stay budgeted"
    );
}

/// A codec error stops the pipeline and ships nothing; the chunk's rows and
/// acknowledgments stay with the shard, so a later seal ships all of them.
#[test]
fn a_codec_failure_is_fatal_and_keeps_the_rows() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues.with_frame_codec(FrameCodecFactory::new(
                || Box::new(FailOnceCodec::default()),
            )),
            Arc::clone(&budget),
        )
        .build();

    let first = payloads(&["one"]);
    let (mut batch, ack_rx) = TestBatch::new(&first);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));
    drop(batch);
    assert!(rxs[0].try_recv().is_err(), "a failed codec ships nothing");
    assert_eq!(budget.usage(), 0, "nothing shipped, nothing budgeted");
    assert!(
        ack_rx.try_recv().is_err(),
        "the shard still holds the batch's acknowledgment"
    );

    let second = payloads(&["two"]);
    let (mut batch, _rx2) = TestBatch::new(&second);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let chunk = rxs[0].try_recv().expect("the second flush ships a chunk");
    let raw = chunk.frame.strip_prefix(b"C:").expect("coded frame");
    assert_eq!(decode_rows(raw), vec![b"one".to_vec(), b"two".to_vec()]);
    assert_eq!(chunk.raw_len, 14, "both rows as the encoder wrote them");
    assert_eq!(chunk.rows, 2);
    chunk.acks.deliver();
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// A frame codec failure counts one fatal on the sink stage, however many
/// times the drain flushes the same rows afterwards.
#[test]
fn a_codec_failure_counts_a_fatal_on_the_sink_stage() {
    /// A codec that fails every call.
    struct AlwaysFails;
    impl FrameCodec for AlwaysFails {
        fn encode_frame(&mut self, _chunk: &[u8]) -> Result<&[u8], SinkError> {
            Err(SinkError::fatal("cannot code the chunk").with_source(ScriptedCause))
        }
    }
    let rendered = crate::metrics::render_local(|| {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = chain_owned(OwnedPassthrough, "errtest", "main")
            .sink(
                VecEncoder,
                KeyHashRouter,
                ChunkConfig::default(),
                queues.with_frame_codec(FrameCodecFactory::new(|| Box::new(AlwaysFails))),
                Arc::new(InflightBudget::new()),
            )
            .build();
        let bufs = payloads(&["row"]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        let PushOutcome::Fatal(f) = c.flush() else {
            panic!("a failed codec must be fatal");
        };
        assert_eq!(
            f.reason,
            "sink error (Fatal): cannot code the chunk: scripted cause"
        );
        let _ = c.flush();
        let _ = c.flush();
        assert!(rxs[0].try_recv().is_err(), "a failed codec ships nothing");
    });
    assert_eq!(
        error_series(&rendered),
        stage_errors(&stage_labels(0, "sink_handoff"), 0, 1),
        "a failed codec is one fatal for the sink stage:\n{rendered}"
    );
}

/// A chunk encoder whose `finish_chunk` closes each block with `|END`.
#[derive(Clone, Default)]
struct TrailerEncoder;

impl ChunkEncoder<Owned<Vec<u8>>> for TrailerEncoder {
    fn encode<'buf>(&mut self, rec: &Record<Vec<u8>>, buf: &mut BytesMut) -> Result<(), SinkError> {
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
    fn finish_chunk(&mut self, buf: &mut BytesMut) -> Result<(), SinkError> {
        buf.extend_from_slice(b"|END");
        Ok(())
    }
}

/// A seal after a codec error ships the block the encoder already finished,
/// and does not call `finish_chunk` for it again.
#[test]
fn a_seal_after_a_codec_error_does_not_finish_the_chunk_again() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            TrailerEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues.with_frame_codec(FrameCodecFactory::new(
                || Box::new(FailOnceCodec::default()),
            )),
            Arc::new(InflightBudget::new()),
        )
        .build();

    let bufs = payloads(&["one"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let chunk = rxs[0].try_recv().expect("the second flush ships the chunk");
    assert_eq!(&chunk.frame[..], b"C:one|END", "one finished block");
    chunk.acks.deliver();
}

/// A row pushed after a codec error is finished by the next seal.
#[test]
fn a_row_pushed_after_a_codec_error_is_finished_at_the_next_seal() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            TrailerEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues.with_frame_codec(FrameCodecFactory::new(
                || Box::new(FailOnceCodec::default()),
            )),
            Arc::new(InflightBudget::new()),
        )
        .build();

    let first = payloads(&["one"]);
    let (mut batch, _rx) = TestBatch::new(&first);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));
    drop(batch);
    let second = payloads(&["two"]);
    let (mut batch, _rx2) = TestBatch::new(&second);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let chunk = rxs[0].try_recv().expect("the second flush ships the chunk");
    assert_eq!(
        &chunk.frame[..],
        b"C:one|ENDtwo|END",
        "both blocks finished"
    );
    chunk.acks.deliver();
}

/// Once the retried chunk ships, the next chunk is finished at its seal,
/// even when it holds as many rows as the chunk that failed.
#[test]
fn a_chunk_after_a_retried_seal_is_finished() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .sink(
            TrailerEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues.with_frame_codec(FrameCodecFactory::new(
                || Box::new(FailOnceCodec::default()),
            )),
            Arc::new(InflightBudget::new()),
        )
        .build();

    let first = payloads(&["one"]);
    let (mut batch, _rx) = TestBatch::new(&first);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Fatal(_)));
    assert!(matches!(c.flush(), PushOutcome::Done));
    rxs[0].try_recv().expect("the retried chunk").acks.deliver();
    drop(batch);
    let second = payloads(&["two"]);
    let (mut batch, _rx2) = TestBatch::new(&second);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let chunk = rxs[0].try_recv().expect("the next chunk");
    assert_eq!(&chunk.frame[..], b"C:two|END", "the next block finished");
    chunk.acks.deliver();
}

/// The shard buffer's capacity after one coded row of `payload_len` bytes
/// seals a chunk against a 1 KiB target.
fn capacity_after_one_coded_row(payload_len: usize) -> usize {
    use super::chain::{OpMeter, OpMeterSlot};
    use crate::record::RecordMeta;

    let (factory, _calls) = prefix_codec(b"");
    let (queues, _rxs) = shard_queues(1, 64);
    let cfg = ChunkConfig {
        target_bytes: 1024,
        ..ChunkConfig::default()
    };
    let mut handoff = SinkHandoff::<Owned<Vec<u8>>, _, _>::new(
        VecEncoder,
        ToZero,
        queues.with_frame_codec(factory),
        Arc::new(InflightBudget::new()),
        cfg,
        OpMeterSlot(OpMeter::new(None)),
        Arc::from("capacity"),
    );
    let (ack, _rx) = AckRef::test_pair();
    let rec = Record {
        payload: vec![7u8; payload_len],
        meta: RecordMeta {
            partition: PartitionId(0),
            offset: 0,
            event_time_ms: 0,
            key_hash: None,
        },
        ack,
    };
    assert!(matches!(
        Collector::push(&mut handoff, rec),
        crate::record::Flow::Continue
    ));
    handoff.buffer_capacity(0)
}

/// A coded seal keeps a buffer that grew to at most twice the chunk target.
#[test]
fn a_coded_seal_keeps_a_buffer_within_twice_the_target() {
    assert!(capacity_after_one_coded_row(1500) > 1024);
}

/// A coded seal releases a buffer that one row grew past twice the chunk
/// target.
#[test]
fn an_oversized_row_does_not_pin_its_buffer() {
    assert_eq!(capacity_after_one_coded_row(2 * 1024), 1024);
}

/// Each split branch codes with the codec of the queue set it was given.
#[test]
fn split_branches_keep_their_queues_codec() {
    let (sub_codec, _) = prefix_codec(b"S:");
    let (key_codec, _) = prefix_codec(b"K:");
    let (sub_q, mut sub_rx) = shard_queues(1, 64);
    let (key_q, mut key_rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new(
            "sub".into(),
            sub_q.with_frame_codec(sub_codec),
            Arc::clone(&budget),
        ),
    );
    let key = split.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new(
            "key".into(),
            key_q.with_frame_codec(key_codec),
            Arc::clone(&budget),
        ),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
            } else {
                out.emit(
                    key,
                    KeyEvent {
                        key: e.key.as_bytes(),
                    },
                );
            }
        })
        .build();

    let bufs = payloads(&["a1:body-a", "k1:body-k"]);
    let (mut batch, _ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    for (rx, prefix, row) in [
        (&mut sub_rx[0], &b"S:"[..], &b"body-a"[..]),
        (&mut key_rx[0], &b"K:"[..], &b"k1"[..]),
    ] {
        let chunk = rx.try_recv().expect("each branch ships one chunk");
        let raw = chunk
            .frame
            .strip_prefix(prefix)
            .expect("the branch's own codec coded the frame");
        assert_eq!(decode_rows(raw), vec![row.to_vec()]);
        chunk.acks.deliver();
    }
}

/// Pins that a split routes a record to every branch the closure emits it
/// to: one emitted to two branches reaches both under one acknowledgment,
/// and one emitted to none under `Skip` reaches no branch.
#[test]
fn a_split_record_reaches_each_branch_it_is_emitted_to() {
    let (sub_q, mut sub_rx) = shard_queues(1, 64);
    let (key_q, mut key_rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());

    let mut split = chain(LogDeser, "test", "main").split(ErrorPolicy::Skip);
    let sub = split.add::<SubF, _, _>(
        SubEncoder,
        ToZero,
        SplitTarget::new("sub".into(), sub_q, Arc::clone(&budget)),
    );
    let key = split.add::<KeyF, _, _>(
        KeyEncoder,
        ToZero,
        SplitTarget::new("key".into(), key_q, Arc::clone(&budget)),
    );
    let mut c = split
        .route(move |e: LogEvent<'_>, out| {
            if e.key.starts_with('a') {
                out.emit(sub, SubEvent { chunk: e.body });
                out.emit(
                    key,
                    KeyEvent {
                        key: e.key.as_bytes(),
                    },
                );
            }
        })
        .build();

    let bufs = payloads(&["a1:both", "z9:neither"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    let sub_rows = drain_rows(&mut sub_rx[0]);
    let key_rows = drain_rows(&mut key_rx[0]);
    drop(batch);
    assert_eq!(sub_rows, vec![b"both".to_vec()]);
    assert_eq!(key_rows, vec![b"a1".to_vec()]);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

// ---- payload attributes ------------------------------------------------------

/// A batch whose payloads each carry their own attributes.
struct AttributedBatch<'a> {
    payloads: &'a [(Vec<u8>, OwnedAttributes)],
    idx: usize,
    ack: AckRef,
}

impl<'a> AttributedBatch<'a> {
    fn new(
        payloads: &'a [(Vec<u8>, OwnedAttributes)],
    ) -> (Self, crossbeam_channel::Receiver<AckMsg>) {
        let (ack, rx) = AckRef::test_pair();
        (
            AttributedBatch {
                payloads,
                idx: 0,
                ack,
            },
            rx,
        )
    }
}

impl<'a> PayloadBatch<'a> for AttributedBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let (bytes, attributes) = self.payloads.get(self.idx)?;
        let offset = self.idx as i64;
        self.idx += 1;
        Some(
            RawPayload::new(bytes, PartitionId(0), offset, offset)
                .with_attributes(attributes.as_attributes()),
        )
    }

    fn ack(&self) -> &AckRef {
        &self.ack
    }
}

fn traced(rec: &Attributed<'_, Vec<u8>>) -> bool {
    rec.attributes.last("trace").is_some()
}

fn value_of(rec: Attributed<'_, Vec<u8>>) -> Vec<u8> {
    rec.value
}

#[test]
fn attributes_reach_filter_and_map_rec() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain(WithAttributes(BytesPassthrough), "test", "main")
        .filter(traced)
        .map_rec::<Owned<Vec<u8>>, _>(value_of)
        .map(|mut value: Vec<u8>| {
            value.push(b'!');
            value
        })
        .sink(
            VecEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = vec![
        (
            b"kept".to_vec(),
            OwnedAttributes::new().with_header(b"trace", Some(b"t-1")),
        ),
        (b"dropped".to_vec(), OwnedAttributes::new()),
    ];
    let (mut batch, ack_rx) = AttributedBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"kept!".to_vec()]);
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// Returns `NotReady` on its first call, then emits the payload's `schema`
/// header value, or `none` when the payload has no such header.
struct SchemaFromHeader {
    not_ready: bool,
}

impl Deserializer<Owned<Vec<u8>>> for SchemaFromHeader {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, Vec<u8>>,
    ) -> Result<(), DeserError> {
        if std::mem::take(&mut self.not_ready) {
            return Err(DeserError::not_ready("schema fetch in flight"));
        }
        let schema = raw
            .attributes
            .last("schema")
            .and_then(|h| h.value)
            .unwrap_or(b"none");
        let _ = out.emit(Record {
            payload: schema.to_vec(),
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

#[test]
fn not_ready_replay_keeps_attributes() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut c = chain_owned::<Vec<u8>, _>(SchemaFromHeader { not_ready: true }, "test", "main")
        .sink(
            VecEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();

    let bufs = vec![(
        b"v".to_vec(),
        OwnedAttributes::new().with_header(b"schema", Some(b"v7")),
    )];
    let (mut batch, ack_rx) = AttributedBatch::new(&bufs);
    let PushOutcome::Blocked { resume_at, reason } = c.push_batch(&mut batch, 0) else {
        panic!("expected Blocked while the schema is not ready");
    };
    assert_eq!((resume_at, reason), (0, BlockReason::NotReady));
    // The retry replays the stashed copy of the payload.
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"v7".to_vec()]);
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// One payload with a `trace` header and one with none.
fn traced_and_plain() -> Vec<(Vec<u8>, OwnedAttributes)> {
    vec![
        (
            b"kept".to_vec(),
            OwnedAttributes::new().with_header(b"trace", Some(b"t-1")),
        ),
        (b"dropped".to_vec(), OwnedAttributes::new()),
    ]
}

/// `inspect` and `flat_map` read the attributes through a closure, and the
/// batch is delivered.
#[test]
fn attributes_reach_inspect_and_flat_map() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_in = Arc::clone(&seen);
    let mut c = chain(WithAttributes(BytesPassthrough), "test", "main")
        .inspect(move |rec: &Attributed<'_, Vec<u8>>| {
            if rec.attributes.last("trace").is_some() {
                seen_in.fetch_add(1, Ordering::Relaxed);
            }
        })
        .flat_map::<Owned<Vec<u8>>, _>(
            |rec: Attributed<'_, Vec<u8>>, em: &mut Emitter<'_, Owned<Vec<u8>>>| {
                if let Some(v) = rec.attributes.last("trace").and_then(|h| h.value) {
                    em.emit(v.to_vec());
                }
            },
        )
        .sink(
            VecEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::clone(&budget),
        )
        .build();
    let bufs = traced_and_plain();
    let (mut batch, ack_rx) = AttributedBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rxs[0]), vec![b"t-1".to_vec()]);
    assert_eq!(seen.load(Ordering::Relaxed), 1);
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// `split().route()` reads the attributes through a closure, and the batch is
/// delivered.
#[test]
fn attributes_reach_split_route() {
    let bufs = traced_and_plain();
    let (q, mut rx) = shard_queues(1, 64);
    let budget = Arc::new(InflightBudget::new());
    let mut split =
        chain(WithAttributes(BytesPassthrough), "test", "main").split(ErrorPolicy::Skip);
    let branch = split.add::<Owned<Vec<u8>>, _, _>(
        VecEncoder,
        ToZero,
        SplitTarget::new("t".into(), q, Arc::clone(&budget)),
    );
    let mut c = split
        .route(move |rec: Attributed<'_, Vec<u8>>, out| {
            if let Some(v) = rec.attributes.last("trace").and_then(|h| h.value) {
                out.emit(branch, v.to_vec());
            }
        })
        .build();
    let (mut batch, ack_rx) = AttributedBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(drain_rows(&mut rx[0]), vec![b"t-1".to_vec()]);
    drop(batch);
    drop(c);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

// ---- user stages -------------------------------------------------------------

/// Output of [`Enrich`]: the key borrows from the record, the region from the
/// table the stage pins for the batch.
struct Tagged<'a> {
    key: &'a str,
    region: &'a str,
}

struct TaggedF;
impl RecFamily for TaggedF {
    type Rec<'a> = Tagged<'a>;
}

fn same_tag(t: Tagged<'_>) -> Tagged<'_> {
    t
}

/// Writes `key@region@offset` rows, so a test sees the metadata the stage's
/// output attached. Fails fatally on the key `FATALROW`.
#[derive(Clone, Default)]
struct TaggedEncoder;

impl ChunkEncoder<TaggedF> for TaggedEncoder {
    fn encode<'buf>(
        &mut self,
        rec: &Record<Tagged<'buf>>,
        buf: &mut BytesMut,
    ) -> Result<(), SinkError> {
        if rec.payload.key == "FATALROW" {
            return Err(SinkError::fatal("encoder broken"));
        }
        let row = format!(
            "{}@{}@{}",
            rec.payload.key, rec.payload.region, rec.meta.offset
        );
        buf.extend_from_slice(&(u32::try_from(row.len()).unwrap()).to_le_bytes());
        buf.extend_from_slice(row.as_bytes());
        Ok(())
    }
}

/// What a test reads back from every clone of one [`Enrich`].
#[derive(Clone, Default)]
struct EnrichProbe {
    live_pins: Arc<AtomicUsize>,
    batch_ends: Arc<AtomicUsize>,
    pushes: Arc<AtomicUsize>,
}

impl EnrichProbe {
    fn live_pins(&self) -> usize {
        self.live_pins.load(Ordering::SeqCst)
    }
    fn batch_ends(&self) -> usize {
        self.batch_ends.load(Ordering::SeqCst)
    }
    fn pushes(&self) -> usize {
        self.pushes.load(Ordering::SeqCst)
    }
}

/// Looks up each record's body in a region table pinned until the batch ends.
/// Bodies `!!`, `??` and `++` script the error paths and a double emit.
#[derive(Clone)]
struct Enrich {
    table: Arc<crate::hash::FastMap<&'static str, &'static str>>,
    pinned: Option<Arc<crate::hash::FastMap<&'static str, &'static str>>>,
    probe: EnrichProbe,
}

impl Enrich {
    fn new(probe: &EnrichProbe) -> Self {
        Enrich {
            table: Arc::new([("eu", "Europe"), ("us", "Americas")].into_iter().collect()),
            pinned: None,
            probe: probe.clone(),
        }
    }
}

impl Stage for Enrich {
    const COMPONENT_TYPE: &'static str = "enrich";
    type In = LogF;
    type Out = TaggedF;

    fn push<'buf, N>(&mut self, ev: LogEvent<'buf>, out: &mut StageOutput<'_, N>)
    where
        N: for<'b> Collector<Tagged<'b>>,
    {
        self.probe.pushes.fetch_add(1, Ordering::SeqCst);
        if self.pinned.is_none() {
            self.probe.live_pins.fetch_add(1, Ordering::SeqCst);
        }
        let table = self.pinned.get_or_insert_with(|| Arc::clone(&self.table));
        let key = ev.key;
        match ev.body {
            b"!!" => {
                out.fail("first");
                out.fail("second");
                out.emit(Tagged {
                    key,
                    region: "late",
                });
            }
            b"??" => {
                out.error("unknown region code");
                out.error("unknown region code again");
                out.emit(Tagged {
                    key,
                    region: "late",
                });
            }
            b"++" => {
                out.emit(Tagged { key, region: "one" });
                out.emit(Tagged { key, region: "two" });
            }
            b"+?" => {
                out.emit(Tagged {
                    key,
                    region: "kept",
                });
                out.error("second half unknown");
                out.emit(Tagged {
                    key,
                    region: "late",
                });
            }
            body => match std::str::from_utf8(body).ok().and_then(|b| table.get(b)) {
                Some(region) => {
                    out.emit(Tagged { key, region });
                }
                None => out.error("unknown region code"),
            },
        }
    }

    fn on_batch_end(&mut self) {
        if self.pinned.take().is_some() {
            self.probe.live_pins.fetch_sub(1, Ordering::SeqCst);
        }
        self.probe.batch_ends.fetch_add(1, Ordering::SeqCst);
    }
}

/// `LogDeser → Enrich → map → TaggedEncoder`, metered as pipeline `p`,
/// component `c`.
fn enrich_chain(
    probe: &EnrichProbe,
    policy: ErrorPolicy,
    queues: ShardQueues,
    cfg: ChunkConfig,
) -> Box<dyn RunnableChain> {
    chain(LogDeser, "p", "c")
        .stage(Enrich::new(probe), policy)
        .map_rec::<TaggedF, _>(same_tag)
        .sink(
            TaggedEncoder,
            ToZero,
            cfg,
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build()
}

fn rows_as_strings(rows: Vec<Vec<u8>>) -> Vec<String> {
    rows.into_iter()
        .map(|r| String::from_utf8(r).unwrap())
        .collect()
}

#[test]
fn a_borrowing_user_stage_runs_end_to_end() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let probe = EnrichProbe::default();
    let mut c = enrich_chain(&probe, ErrorPolicy::Fail, queues, ChunkConfig::default());

    let bufs = payloads(&["a:eu", "b:us"]);
    let (mut batch, ack_rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert_eq!(probe.live_pins(), 0, "the pin outlived the batch");
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(
        rows_as_strings(drain_rows(&mut rxs[0])),
        ["a@Europe@0", "b@Americas@1"]
    );
    drop(batch);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// One push of `specs` through [`enrich_chain`] and a flush, with the
/// operator metrics it rendered.
struct EnrichRun {
    outcome: PushOutcome,
    rows: Vec<String>,
    rendered: String,
    ack: AckStatus,
}

fn run_enrich(probe: &EnrichProbe, policy: ErrorPolicy, specs: &[&str]) -> EnrichRun {
    let mut run = None;
    let rendered = spate_test::render_metrics(|| {
        let (queues, mut rxs) = shard_queues(1, 64);
        let mut c = enrich_chain(probe, policy, queues, ChunkConfig::default());
        let bufs = payloads(specs);
        let (mut batch, ack_rx) = TestBatch::new(&bufs);
        let outcome = c.push_batch(&mut batch, 0);
        if matches!(outcome, PushOutcome::Done) {
            assert!(matches!(c.flush(), PushOutcome::Done));
        }
        let rows = rows_as_strings(drain_rows(&mut rxs[0]));
        drop(batch);
        drop(c);
        let ack = ack_rx.try_recv().expect("batch resolved").status;
        run = Some((outcome, rows, ack));
    });
    let (outcome, rows, ack) = run.unwrap();
    EnrichRun {
        outcome,
        rows,
        rendered,
        ack,
    }
}

/// The value of an operator family on `component` under pipeline `p`.
fn op_metric(r: &EnrichRun, name: &str, component: &str, extra: &[(&str, &str)]) -> Option<f64> {
    let mut labels = vec![("pipeline", "p"), ("component", component)];
    labels.extend_from_slice(extra);
    spate_test::metric_value(&r.rendered, name, &labels)
}

#[test]
fn a_user_stage_error_under_skip_drops_the_record_and_counts_it() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Skip, &["a:eu", "b:xx", "c:us"]);
    assert!(matches!(r.outcome, PushOutcome::Done), "{:?}", r.outcome);
    assert_eq!(r.rows, ["a@Europe@0", "c@Americas@2"]);
    assert_eq!(r.ack, AckStatus::Delivered);
    let dropped = [("reason", "skip_policy")];
    assert_eq!(
        op_metric(
            &r,
            names::OPERATOR_RECORDS_DROPPED_TOTAL,
            "c.0_enrich",
            &dropped
        ),
        Some(1.0),
        "{}",
        r.rendered
    );
    let record_level = [("error_type", "record_level")];
    assert_eq!(
        op_metric(
            &r,
            names::OPERATOR_ERRORS_TOTAL,
            "c.0_enrich",
            &record_level
        ),
        Some(1.0),
        "{}",
        r.rendered
    );
}

/// Two errors and an emit for one record count one dropped record and forward
/// nothing.
#[test]
fn a_user_stage_error_ends_the_record() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Skip, &["a:??", "b:eu"]);
    assert!(matches!(r.outcome, PushOutcome::Done), "{:?}", r.outcome);
    assert_eq!(r.rows, ["b@Europe@1"]);
    let dropped = [("reason", "skip_policy")];
    assert_eq!(
        op_metric(
            &r,
            names::OPERATOR_RECORDS_DROPPED_TOTAL,
            "c.0_enrich",
            &dropped
        ),
        Some(1.0),
        "{}",
        r.rendered
    );
    let record_level = [("error_type", "record_level")];
    assert_eq!(
        op_metric(
            &r,
            names::OPERATOR_ERRORS_TOTAL,
            "c.0_enrich",
            &record_level
        ),
        Some(1.0),
        "{}",
        r.rendered
    );
    assert_eq!(
        op_metric(&r, names::OPERATOR_RECORDS_OUT_TOTAL, "c.0_enrich", &[]),
        Some(1.0),
        "{}",
        r.rendered
    );
}

/// A payload emitted before `error` has already gone downstream, so under
/// Skip it is delivered while the record still counts once as skipped.
#[test]
fn a_user_stage_error_after_an_emit_keeps_what_was_emitted() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Skip, &["a:+?", "b:eu"]);
    assert!(matches!(r.outcome, PushOutcome::Done), "{:?}", r.outcome);
    assert_eq!(r.rows, ["a@kept@0", "b@Europe@1"]);
    assert_eq!(r.ack, AckStatus::Delivered);
    let dropped = [("reason", "skip_policy")];
    assert_eq!(
        op_metric(
            &r,
            names::OPERATOR_RECORDS_DROPPED_TOTAL,
            "c.0_enrich",
            &dropped
        ),
        Some(1.0),
        "{}",
        r.rendered
    );
    assert_eq!(
        op_metric(&r, names::OPERATOR_RECORDS_OUT_TOTAL, "c.0_enrich", &[]),
        Some(2.0),
        "{}",
        r.rendered
    );
}

#[test]
fn a_user_stage_error_under_fail_stops_the_pipeline() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Fail, &["a:eu", "b:xx", "c:us"]);
    let PushOutcome::Fatal(f) = &r.outcome else {
        panic!("expected fatal, got {:?}", r.outcome);
    };
    assert_eq!(f.component, "enrich_0");
    assert_eq!(f.reason, "unknown region code");
    assert_eq!(r.ack, AckStatus::Failed);
    let fatal = [("error_type", "fatal")];
    assert_eq!(
        op_metric(&r, names::OPERATOR_ERRORS_TOTAL, "c.0_enrich", &fatal),
        Some(1.0),
        "{}",
        r.rendered
    );
}

/// `fail` ignores a Skip policy, keeps the first of two reasons, and drops an
/// emit that follows it.
#[test]
fn a_user_stage_fail_is_fatal_under_skip_and_keeps_the_first_reason() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Skip, &["a:eu", "b:!!"]);
    let PushOutcome::Fatal(f) = &r.outcome else {
        panic!("expected fatal, got {:?}", r.outcome);
    };
    assert_eq!(f.reason, "first");
    assert_eq!(r.ack, AckStatus::Failed);
    assert!(
        !r.rows.iter().any(|row| row.contains("late")),
        "an emit after fail was forwarded: {:?}",
        r.rows
    );
    let fatal = [("error_type", "fatal")];
    assert_eq!(
        op_metric(&r, names::OPERATOR_ERRORS_TOTAL, "c.0_enrich", &fatal),
        Some(1.0),
        "{}",
        r.rendered
    );
}

/// Splits each body at `|` into records that keep the payload's key.
fn split_events<'buf>(e: LogEvent<'buf>, em: &mut Emitter<'_, LogF>) {
    for body in e.body.split(|&b| b == b'|') {
        em.emit(LogEvent { key: e.key, body });
    }
}

/// `LogDeser → flat_map → Enrich → TaggedEncoder`: one payload carries several
/// records into the stage.
fn split_enrich_chain(probe: &EnrichProbe, queues: ShardQueues) -> Box<dyn RunnableChain> {
    chain(LogDeser, "test", "main")
        .flat_map::<LogF, _>(split_events)
        .stage(Enrich::new(probe), ErrorPolicy::Fail)
        .sink(
            TaggedEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build()
}

#[test]
fn a_user_stage_that_failed_sees_no_more_records_of_the_payload() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let probe = EnrichProbe::default();
    let mut c = split_enrich_chain(&probe, queues);
    let bufs = payloads(&["a:eu|!!|us"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    assert_eq!(
        probe.pushes(),
        2,
        "the record after the fatal reached the stage"
    );
    assert!(drain_rows(&mut rxs[0]).is_empty());
}

/// A user stage and the sink each latch within one payload: the chain reports
/// the one recorded first and drains both, as for a `try_map`.
#[test]
fn a_chain_reports_the_first_fatal_of_a_user_stage_and_the_sink() {
    fn run(payload: &str) -> String {
        let (queues, _rxs) = shard_queues(1, 64);
        let probe = EnrichProbe::default();
        let mut c = split_enrich_chain(&probe, queues);
        let bufs = payloads(&[payload]);
        let (mut batch, _rx) = TestBatch::new(&bufs);
        let PushOutcome::Fatal(f) = c.push_batch(&mut batch, 0) else {
            panic!("expected fatal");
        };
        drop(batch);
        // Both slots drained: a clean batch flows.
        let clean = payloads(&["b:eu"]);
        let (mut batch, _rx) = TestBatch::new(&clean);
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
        f.reason
    }

    // The sink latches on the first record, the stage on the second.
    let sink_first = run("FATALROW:eu|!!");
    assert!(sink_first.contains("encoder broken"), "{sink_first}");
    // The stage latches first and swallows the record the sink would refuse.
    assert_eq!(run("FATALROW:!!|eu"), "first");
}

/// The stage counts what it saw and emitted, and the stage after it takes the
/// next index and flushes its own counters.
#[test]
fn a_user_stage_counts_records_and_the_next_stage_takes_the_next_index() {
    let probe = EnrichProbe::default();
    let r = run_enrich(&probe, ErrorPolicy::Skip, &["a:eu", "b:xx", "c:++"]);
    assert!(matches!(r.outcome, PushOutcome::Done), "{:?}", r.outcome);
    assert_eq!(r.rows, ["a@Europe@0", "c@one@2", "c@two@2"]);
    let typed = [("component_type", "enrich")];
    assert_eq!(
        op_metric(&r, names::OPERATOR_RECORDS_IN_TOTAL, "c.0_enrich", &typed),
        Some(3.0),
        "{}",
        r.rendered
    );
    assert_eq!(
        op_metric(&r, names::OPERATOR_RECORDS_OUT_TOTAL, "c.0_enrich", &[]),
        Some(3.0),
        "{}",
        r.rendered
    );
    assert_eq!(
        op_metric(&r, names::OPERATOR_RECORDS_IN_TOTAL, "c.1_map", &[]),
        Some(3.0),
        "{}",
        r.rendered
    );
}

/// `on_batch_end` runs for each call that reached the operators: one that
/// pushed, one with no payload, and one that ended the pipeline. A call the
/// terminal refused before any payload, and a flush, do not run it.
#[test]
fn a_user_stage_batch_end_runs_once_per_call_that_reached_the_operators() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let probe = EnrichProbe::default();
    // Every row seals a chunk, so a second sealed chunk parks.
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let mut c = enrich_chain(&probe, ErrorPolicy::Fail, queues, cfg);

    let first = payloads(&["a:eu"]);
    let (mut batch, _rx) = TestBatch::new(&first);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert_eq!(probe.batch_ends(), 1, "a call that pushed");

    let none = payloads(&[]);
    let (mut batch, _rx) = TestBatch::new(&none);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert_eq!(probe.batch_ends(), 2, "a call with no payload");

    // The queue still holds the first chunk, so this one parks.
    let second = payloads(&["b:eu"]);
    let (mut batch, _rx) = TestBatch::new(&second);
    let PushOutcome::Blocked { resume_at, .. } = c.push_batch(&mut batch, 0) else {
        panic!("expected the parked chunk to block");
    };
    assert_eq!(probe.batch_ends(), 3, "a call that blocked after a payload");
    assert!(matches!(
        c.push_batch(&mut batch, resume_at),
        PushOutcome::Blocked { .. }
    ));
    assert_eq!(probe.batch_ends(), 3, "a call refused before any payload");
    assert!(matches!(c.flush(), PushOutcome::Blocked { .. }));
    assert_eq!(probe.batch_ends(), 3, "a flush");

    drain_rows(&mut rxs[0]);
    assert!(matches!(
        c.push_batch(&mut batch, resume_at),
        PushOutcome::Done
    ));
    assert_eq!(probe.batch_ends(), 4);
    drain_rows(&mut rxs[0]);

    let poison = payloads(&["c:xx"]);
    let (mut batch, _rx) = TestBatch::new(&poison);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Fatal(_)));
    assert_eq!(probe.batch_ends(), 5, "a call that ended the pipeline");
}

#[test]
fn a_user_stage_before_a_blocked_terminal_resumes_without_rerunning() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let probe = EnrichProbe::default();
    let cfg = ChunkConfig {
        target_bytes: 1,
        ..ChunkConfig::default()
    };
    let mut c = enrich_chain(&probe, ErrorPolicy::Fail, queues, cfg);
    let bufs = payloads(&["a:eu", "b:us", "c:eu", "d:us"]);
    let (mut batch, _ack) = TestBatch::new(&bufs);

    let mut rows = Vec::new();
    let mut from = 0;
    let mut pushes = 0;
    loop {
        pushes += 1;
        assert!(pushes < 32, "must converge");
        match c.push_batch(&mut batch, from) {
            PushOutcome::Done => break,
            PushOutcome::Blocked { resume_at, .. } => {
                from = resume_at;
                rows.extend(drain_rows(&mut rxs[0]));
            }
            PushOutcome::Fatal(f) => panic!("unexpected fatal: {f}"),
        }
    }
    while !matches!(c.flush(), PushOutcome::Done) {
        rows.extend(drain_rows(&mut rxs[0]));
    }
    rows.extend(drain_rows(&mut rxs[0]));

    assert_eq!(
        rows_as_strings(rows),
        ["a@Europe@0", "b@Americas@1", "c@Europe@2", "d@Americas@3"]
    );
    assert_eq!(probe.pushes(), 4, "the stage ran once per record");
    assert!(pushes > 1, "the scenario must exercise Blocked");
}

#[test]
fn a_flush_delivers_rows_parked_behind_a_user_stage() {
    let (queues, mut rxs) = shard_queues(1, 1);
    let probe = EnrichProbe::default();
    let mut c = enrich_chain(&probe, ErrorPolicy::Fail, queues, ChunkConfig::default());

    let bufs = payloads(&["a:eu", "b:us"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));
    let more = payloads(&["c:eu"]);
    let (mut batch2, _rx2) = TestBatch::new(&more);
    assert!(matches!(c.push_batch(&mut batch2, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Blocked { .. }));
    assert_eq!(
        rows_as_strings(drain_rows(&mut rxs[0])),
        ["a@Europe@0", "b@Americas@1"]
    );
    assert!(matches!(c.flush(), PushOutcome::Done));
    assert_eq!(rows_as_strings(drain_rows(&mut rxs[0])), ["c@Europe@0"]);
}

/// A terminal returning the scripted flows in order, then `Continue`.
struct ScriptedTerm {
    flows: std::collections::VecDeque<Flow>,
    rows: usize,
}

impl super::sealed::Sealed for ScriptedTerm {}

impl<'b> Collector<Tagged<'b>> for ScriptedTerm {
    fn push(&mut self, _rec: Record<Tagged<'b>>) -> Flow {
        self.rows += 1;
        self.flows.pop_front().unwrap_or(Flow::Continue)
    }
}

/// A stage that ignores what its emits return still reports the first
/// `Blocked` of the record.
#[test]
fn a_user_stage_reports_the_first_blocked_of_a_record() {
    let probe = EnrichProbe::default();
    let mut stage = UserStage {
        stage: Enrich::new(&probe),
        next: ScriptedTerm {
            flows: [Flow::Blocked, Flow::Continue].into(),
            rows: 0,
        },
        policy: ErrorPolicy::Fail,
        component: Arc::from("enrich_0"),
        meter: super::chain::OpMeterSlot::default(),
        fatal: super::chain::FatalSlot::default(),
    };
    let (ack, _rx) = AckRef::test_pair();
    let flow = stage.push(Record {
        payload: LogEvent {
            key: "a",
            body: b"++",
        },
        meta: RawPayload::new(b"", PartitionId(0), 0, 0).meta(),
        ack,
    });
    assert_eq!(stage.next.rows, 2);
    assert_eq!(flow, Flow::Blocked);
}

/// Each chain a factory makes has its own fatal slot: one stopping leaves the
/// other running.
#[test]
fn chains_from_one_factory_keep_their_own_user_stage_fatal() {
    let (queues, mut rxs) = shard_queues(1, 64);
    let probe = EnrichProbe::default();
    let factory = chain(LogDeser, "test", "main")
        .stage(Enrich::new(&probe), ErrorPolicy::Fail)
        .sink(
            TaggedEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build_factory();
    let mut one = factory.make();
    let mut two = factory.make();

    let poison = payloads(&["a:xx"]);
    let (mut batch, _rx) = TestBatch::new(&poison);
    assert!(matches!(
        one.push_batch(&mut batch, 0),
        PushOutcome::Fatal(_)
    ));

    let clean = payloads(&["b:eu"]);
    let (mut batch, _rx) = TestBatch::new(&clean);
    assert!(matches!(two.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(two.flush(), PushOutcome::Done));
    assert_eq!(rows_as_strings(drain_rows(&mut rxs[0])), ["b@Europe@0"]);
}

/// Records `StageOutput`'s `Debug` before and after it reports an error.
#[derive(Clone, Default)]
struct ShowOutput(Arc<std::sync::Mutex<Vec<String>>>);

impl Stage for ShowOutput {
    const COMPONENT_TYPE: &'static str = "show";
    type In = Owned<Vec<u8>>;
    type Out = Owned<Vec<u8>>;

    fn push<'buf, N>(&mut self, _payload: Vec<u8>, out: &mut StageOutput<'_, N>)
    where
        N: Collector<Vec<u8>>,
    {
        let mut shown = self.0.lock().expect("unpoisoned");
        shown.push(format!("{out:?}"));
        out.error("unwanted");
        shown.push(format!("{out:?}"));
    }
}

#[test]
fn a_stage_output_debug_shows_whether_the_record_ended() {
    let show = ShowOutput::default();
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain_owned(OwnedPassthrough, "test", "main")
        .stage(show.clone(), ErrorPolicy::Skip)
        .sink(
            VecEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    let bufs = payloads(&["x"]);
    let (mut batch, _rx) = TestBatch::new(&bufs);
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));

    let shown = show.0.lock().expect("unpoisoned");
    assert_eq!(shown.len(), 2);
    assert!(shown[0].starts_with("StageOutput {"), "{}", shown[0]);
    assert!(shown[0].contains("ended: false"), "{}", shown[0]);
    assert!(shown[1].contains("ended: true"), "{}", shown[1]);
}
