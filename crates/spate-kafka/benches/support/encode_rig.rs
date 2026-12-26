//! The encode rig the counted tier, the allocation snapshot and the wall-clock
//! tier drive: one encoder, the records it encodes, and the buffer it frames
//! them into.
//!
//! Included with `#[path]`: a bench target is its own crate, so two targets
//! measure one region only by compiling the same source. Each includer also
//! declares `mod messages` from `support/messages.rs`.

use bytes::BytesMut;
use spate_core::checkpoint::AckRef;
use spate_core::deser::{BytesPassthrough, Owned};
use spate_core::record::{PartitionId, Record, RecordMeta};
use spate_core::sink::ChunkEncoder;
use spate_json::{JsonEncoder, JsonFormat};
use spate_kafka::{KafkaEncoder, KafkaFormatEncoder, MessageEncoder};
use std::hint::black_box;

use crate::messages::{self, Article, Event, HeaderStamp, RECORDS};

/// The message encoder of the `bytes_*` cases: payloads passed through.
pub(crate) type BytesEncoder = KafkaFormatEncoder<Owned<Vec<u8>>, BytesPassthrough>;

/// The message encoder of the `json_*` cases: each record written as JSON.
pub(crate) type JsonMessages<T> = KafkaFormatEncoder<Owned<T>, JsonEncoder<Owned<T>>>;

/// One encoder with the records it encodes and a buffer sized to hold the
/// result, so the measurement is the encode path's work rather than the
/// allocator growing a `BytesMut` under it.
pub(crate) struct Rig<T: Send + 'static, M> {
    enc: KafkaEncoder<Owned<T>, M>,
    records: Vec<Record<T>>,
    pub(crate) buf: BytesMut,
}

/// The measured work: a run of records through one encoder, returning how many
/// were accepted.
///
/// Removing `#[inline(never)]` fails nothing and silently empties the
/// measurement. Callgrind toggles
/// collection on the benchmark function, and `KafkaEncoder::encode` is generic
/// over both the record family and the message encoder, so it monomorphises
/// into *this* crate and is an ordinary inlining candidate. Without a frame
/// the optimizer may not erase, the loop is reshaped across the toggle
/// boundary and the region no longer contains the work: dropping the attribute
/// takes `bytes_keyless` from 3,500,338 instructions to **22**, and three of
/// the other four cases with it, while every one of them still runs and still
/// reports a number.
///
/// Counting the accepted records is what keeps the loop alive: every case's
/// output is otherwise unobserved, and without a use the optimizer is free to
/// delete the call being counted. The caller asserts the count, so a
/// case that silently stopped encoding, or started failing, cannot pass as a
/// fast one.
#[inline(never)]
pub(crate) fn encode_run<T, M>(rig: &mut Rig<T, M>) -> usize
where
    T: Send + 'static,
    M: MessageEncoder<Owned<T>>,
{
    rig.buf.clear();
    let mut accepted = 0usize;
    for rec in &rig.records {
        if rig.enc.encode(black_box(rec), &mut rig.buf).is_ok() {
            accepted += 1;
        }
    }
    accepted
}

/// Records sharing one ack.
///
/// One `AckRef` cloned across the corpus rather than one per record: at this
/// record count a pair each would be ten thousand live channels built in
/// setup. Nothing on this path touches an acknowledgment, since the encoder
/// never resolves one, so the only traffic is the single message the last handle
/// sends as it drops, and leaking the receiver keeps the channel connected so
/// that send is delivered rather than discarded. Either way it costs the
/// measurement nothing: the rig outlives the measured closure, so the drop
/// happens at teardown, outside the counted region.
fn records<T>(payloads: Vec<T>) -> Vec<Record<T>> {
    let (ack, rx) = AckRef::test_pair();
    std::mem::forget(rx);
    payloads
        .into_iter()
        .enumerate()
        .map(|(i, payload)| Record {
            payload,
            meta: RecordMeta {
                partition: PartitionId(0),
                offset: i as i64,
                event_time_ms: 0,
                key_hash: None,
            },
            ack: ack.clone(),
        })
        .collect()
}

/// A rig whose buffer already holds the run, so no case measures a `BytesMut`
/// doubling its way up to the frame size.
fn rig<T: Send + 'static, M>(enc: KafkaEncoder<Owned<T>, M>, payloads: Vec<T>) -> Rig<T, M> {
    Rig {
        enc,
        records: records(payloads),
        buf: BytesMut::with_capacity(16 << 20),
    }
}

pub(crate) fn bytes_keyless() -> Rig<Vec<u8>, BytesEncoder> {
    rig(
        KafkaEncoder::new(KafkaFormatEncoder::new(BytesPassthrough)),
        messages::payloads(RECORDS),
    )
}

pub(crate) fn bytes_keyed() -> Rig<Vec<u8>, BytesEncoder> {
    rig(
        KafkaEncoder::new(
            KafkaFormatEncoder::new(BytesPassthrough).with_bytes_key_fn(messages::key_prefix),
        ),
        messages::payloads(RECORDS),
    )
}

pub(crate) fn stamped_headers() -> Rig<Vec<u8>, HeaderStamp> {
    rig(KafkaEncoder::new(HeaderStamp), messages::payloads(RECORDS))
}

/// The same stamped messages under a limit the headers push them past.
pub(crate) fn stamped_over_limit() -> Rig<Vec<u8>, HeaderStamp> {
    rig(
        KafkaEncoder::new(HeaderStamp).with_max_message_bytes(messages::GUARD_LIMIT),
        messages::payloads(RECORDS),
    )
}

/// Keyless messages whose payloads `json`'s encoder writes.
fn json_messages<T: serde::Serialize + Send + 'static>(json: &JsonFormat) -> JsonMessages<T> {
    KafkaFormatEncoder::new(
        json.encoder()
            .expect("the default config builds an encoder"),
    )
}

/// The encoder of `json_typed`, through `serde_json`.
pub(crate) fn json_typed_encoder() -> JsonMessages<Event> {
    json_messages(&JsonFormat::default())
}

/// The encoder of `json_typed_simd`, through `simd-json`.
pub(crate) fn json_typed_simd_encoder() -> JsonMessages<Event> {
    json_messages(&JsonFormat::default().with_simd_json())
}

/// The encoder of `json_text`, through `serde_json`.
pub(crate) fn json_text_encoder() -> JsonMessages<Article> {
    json_messages(&JsonFormat::default())
}

/// The encoder of `json_text_simd`, through `simd-json`.
pub(crate) fn json_text_simd_encoder() -> JsonMessages<Article> {
    json_messages(&JsonFormat::default().with_simd_json())
}

pub(crate) fn json_typed() -> Rig<Event, JsonMessages<Event>> {
    rig(
        KafkaEncoder::new(json_typed_encoder()),
        messages::events(RECORDS),
    )
}

pub(crate) fn json_typed_simd() -> Rig<Event, JsonMessages<Event>> {
    rig(
        KafkaEncoder::new(json_typed_simd_encoder()),
        messages::events(RECORDS),
    )
}

pub(crate) fn json_text() -> Rig<Article, JsonMessages<Article>> {
    rig(
        KafkaEncoder::new(json_text_encoder()),
        messages::articles(RECORDS),
    )
}

pub(crate) fn json_text_simd() -> Rig<Article, JsonMessages<Article>> {
    rig(
        KafkaEncoder::new(json_text_simd_encoder()),
        messages::articles(RECORDS),
    )
}
