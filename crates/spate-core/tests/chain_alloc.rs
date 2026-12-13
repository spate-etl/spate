//! Hard allocation assertions for the operator-chain hot path.
//!
//! Pushing a batch of borrowed payloads through deserialize → filter →
//! flat_map → encode → handoff must not allocate per record. Per-iteration
//! overhead (one ack channel pair, chunk seals at flush) is bounded by a
//! constant; quadrupling the record count must not increase the allocation
//! count materially.

use spate_core::backpressure::InflightBudget;
use spate_core::checkpoint::{AckMsg, AckRef};
use spate_core::deser::{Deserializer, EmitRecord, RecFamily};
use spate_core::error::{DeserError, ErrorPolicy};
use spate_core::ops::{
    ChunkConfig, Collector, Emitter, PushOutcome, RunnableChain, Stage, StageOutput, chain,
};
use spate_core::record::{RawPayload, Record, RecordMeta};
use spate_core::sink::{ChunkEncoder, ShardRouter, shard_queues};
use spate_core::source::PayloadBatch;
use spate_test_support::alloc::{Counting, count};
use std::sync::Arc;
use tokio::sync::mpsc;

#[global_allocator]
static GLOBAL: Counting = Counting;

// ---- fixtures (mirror the unit-test fixtures; borrowed family) -------------

struct LogEvent<'buf> {
    body: &'buf [u8],
}

struct LogF;
impl RecFamily for LogF {
    type Rec<'buf> = LogEvent<'buf>;
}

struct SubEvent<'buf> {
    chunk: &'buf [u8],
}

struct SubF;
impl RecFamily for SubF {
    type Rec<'buf> = SubEvent<'buf>;
}

#[derive(Clone)]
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
        let _ = out.emit(Record {
            payload: LogEvent { body: raw.bytes },
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

#[derive(Clone)]
struct SubEncoder;
impl ChunkEncoder<SubF> for SubEncoder {
    fn encode<'buf>(
        &mut self,
        rec: &Record<SubEvent<'buf>>,
        buf: &mut bytes::BytesMut,
    ) -> Result<(), spate_core::error::SinkError> {
        buf.extend_from_slice(&(rec.payload.chunk.len() as u32).to_le_bytes());
        buf.extend_from_slice(rec.payload.chunk);
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct ToZero;
impl ShardRouter for ToZero {
    fn route(&self, _m: &RecordMeta, _n: usize) -> usize {
        0
    }
}

fn split3<'buf>(e: LogEvent<'buf>, em: &mut Emitter<'_, SubF>) {
    for chunk in e.body.split(|&b| b == b'|') {
        em.emit(SubEvent { chunk });
    }
}

fn keep(e: &LogEvent<'_>) -> bool {
    !e.body.is_empty()
}

/// Forwards every record unchanged.
#[derive(Clone)]
struct PassSub;

impl Stage for PassSub {
    const COMPONENT_TYPE: &'static str = "pass";
    type In = SubF;
    type Out = SubF;

    fn push<'buf, N>(&mut self, sub: SubEvent<'buf>, out: &mut StageOutput<'_, N>)
    where
        N: for<'b> Collector<SubEvent<'b>>,
    {
        out.emit(sub);
    }
}

struct TestBatch<'a> {
    payloads: &'a [Vec<u8>],
    idx: usize,
    ack: AckRef,
}

impl<'a> PayloadBatch<'a> for TestBatch<'a> {
    fn next_payload(&mut self) -> Option<RawPayload<'a>> {
        let buf = self.payloads.get(self.idx)?;
        let offset = self.idx as i64;
        self.idx += 1;
        Some(spate_test::raw_payload_at(buf, offset))
    }
    fn ack(&self) -> &AckRef {
        &self.ack
    }
}

fn run_iters(
    c: &mut Box<dyn RunnableChain>,
    rx: &mut mpsc::Receiver<spate_core::sink::EncodedChunk>,
    payloads: &[Vec<u8>],
    iters: usize,
) {
    for _ in 0..iters {
        let (ack, _ack_rx): (AckRef, crossbeam_channel::Receiver<AckMsg>) = AckRef::test_pair();
        let mut batch = TestBatch {
            payloads,
            idx: 0,
            ack,
        };
        match c.push_batch(&mut batch, 0) {
            PushOutcome::Done => {}
            other => panic!("expected Done in steady state, got {other:?}"),
        }
        match c.flush() {
            PushOutcome::Done => {}
            other => panic!("flush must succeed with a drained queue: {other:?}"),
        }
        while rx.try_recv().is_ok() {}
        drop(batch);
        while _ack_rx.try_recv().is_ok() {}
    }
}

#[test]
fn steady_state_allocations_do_not_scale_with_records() {
    let (queues, rxs) = shard_queues(1, 4096);
    let c = chain(LogDeser, "test", "main")
        .filter(keep)
        .flat_map::<SubF, _>(split3)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    assert_no_per_record_allocations(c, rxs);
}

#[test]
fn a_user_stage_adds_no_per_record_allocations() {
    let (queues, rxs) = shard_queues(1, 4096);
    let c = chain(LogDeser, "test", "main")
        .filter(keep)
        .flat_map::<SubF, _>(split3)
        .stage(PassSub, ErrorPolicy::Fail)
        .sink(
            SubEncoder,
            ToZero,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    assert_no_per_record_allocations(c, rxs);
}

fn assert_no_per_record_allocations(
    mut c: Box<dyn RunnableChain>,
    mut rxs: Vec<mpsc::Receiver<spate_core::sink::EncodedChunk>>,
) {
    // ~3 records per payload after flat_map.
    let small: Vec<Vec<u8>> = (0..512)
        .map(|i| format!("aa{i}|bb|cc").into_bytes())
        .collect();
    let big: Vec<Vec<u8>> = (0..2048)
        .map(|i| format!("aa{i}|bb|cc").into_bytes())
        .collect();

    // Warm up buffers and lazy statics outside the counting window.
    for _ in 0..10 {
        run_iters(&mut c, &mut rxs[0], &small, 1);
    }

    const ITERS: u64 = 32;
    // Each `realloc` counts as an allocation call, as `alloc` does.
    let mut calls = |payloads: &[Vec<u8>]| {
        let ((), counts) = count(|| run_iters(&mut c, &mut rxs[0], payloads, ITERS as usize))
            .expect("`Counting` is this binary's global allocator");
        counts.allocs + counts.reallocs
    };
    let small_allocs = calls(&small);
    let big_allocs = calls(&big);

    let small_per_iter = small_allocs / ITERS;
    let big_per_iter = big_allocs / ITERS;
    // 512 payloads → ~1536 records flow per small iteration; constant
    // per-iteration overhead is the ack channel pair plus chunk seals.
    assert!(
        small_per_iter <= 64,
        "per-iteration allocations must be a small constant, got {small_per_iter}"
    );
    // Quadrupling the records (≈ +4600/iter) must not add per-record
    // allocations, only a few extra chunk seals and buffer regrowths.
    assert!(
        big_per_iter <= small_per_iter + 48,
        "allocations scale with records: small {small_per_iter}/iter, big {big_per_iter}/iter"
    );
}
