//! The encode rig the counted tier, the allocation snapshot and the wall-clock
//! tier drive: one encoder, the records it encodes, and the buffer it writes
//! into.
//!
//! Included with `#[path]`: a bench target is its own crate, so two targets
//! measure one region only by compiling the same source. Each includer also
//! declares `mod rows` from `support/rows.rs`.

use bytes::BytesMut;
use serde::Serialize;
use spate_clickhouse::ClickHouseFormatEncoder;
use spate_clickhouse::testing::{
    ClickHouseNativeEncoder, ClickHouseRowBinaryEncoder, NativeSchema, native_format_encoder,
    rowbinary_format_encoder,
};
use spate_core::checkpoint::AckRef;
use spate_core::deser::Owned;
use spate_core::record::{PartitionId, Record, RecordMeta};
use spate_core::sink::ChunkEncoder;
use std::hint::black_box;

use crate::rows::{self, EventRow, ExoticRow, MetricRow, ROWS, SparseRow};

/// A record carrying one row. The ack receiver is leaked rather than dropped
/// so that resolving a batch cannot enqueue on a live channel and make the
/// count depend on how many records a case built. Nothing here resolves a
/// batch anyway, since the encoders never touch the ack, and both the rows
/// and the receiver are built in setup, outside the collected region.
fn record<T>(payload: T) -> Record<T> {
    let (ack, rx) = AckRef::test_pair();
    std::mem::forget(rx);
    Record {
        payload,
        meta: RecordMeta {
            partition: PartitionId(0),
            offset: 0,
            event_time_ms: 0,
            key_hash: None,
        },
        ack,
    }
}

/// One encoder with the rows it encodes and a buffer sized to hold the result,
/// so the measurement is the encoder's work rather than the allocator growing
/// a `BytesMut` under it.
pub(crate) struct Rig<E, T> {
    enc: E,
    records: Vec<Record<T>>,
    buf: BytesMut,
}

/// The measured work: a whole chunk through one encoder, with the terminal
/// stage's per-record seal check on `buffered_bytes`.
///
/// `#[inline(never)]` keeps the loop a named callee inside the collected
/// region; inlined, the optimizer can move it past the callgrind toggle and
/// the case counts almost nothing.
#[inline(never)]
pub(crate) fn encode_chunk<E, T>(rig: &mut Rig<E, T>)
where
    E: ChunkEncoder<Owned<T>>,
    T: Send + 'static,
{
    rig.buf.clear();
    let mut seals = 0usize;
    for rec in &rig.records {
        rig.enc.encode(black_box(rec), &mut rig.buf).unwrap();
        // A target no chunk reaches keeps every row in one chunk.
        if rig.buf.len() + rig.enc.buffered_bytes() >= black_box(usize::MAX) {
            seals += 1;
        }
    }
    black_box(seals);
    rig.enc.finish_chunk(&mut rig.buf).unwrap();
    assert!(!rig.buf.is_empty(), "encoder produced no bytes");
}

fn native_rig<T: Serialize + Send + 'static>(
    cols: &[(&str, &str)],
    payloads: Vec<T>,
) -> Rig<ClickHouseFormatEncoder<Owned<T>>, T> {
    let schema = NativeSchema::from_columns(cols).expect("native schema builds");
    Rig {
        enc: native_format_encoder(ClickHouseNativeEncoder::<Owned<T>>::new(schema)),
        records: payloads.into_iter().map(record).collect(),
        buf: BytesMut::with_capacity(1 << 20),
    }
}

fn rowbinary_rig<T: Serialize + Send + 'static>(
    payloads: Vec<T>,
) -> Rig<ClickHouseFormatEncoder<Owned<T>>, T> {
    rowbinary_rig_over(ClickHouseRowBinaryEncoder::unchecked(), payloads)
}

fn rowbinary_rig_over<T: Serialize + Send + 'static>(
    enc: ClickHouseRowBinaryEncoder<Owned<T>>,
    payloads: Vec<T>,
) -> Rig<ClickHouseFormatEncoder<Owned<T>>, T> {
    Rig {
        enc: rowbinary_format_encoder(enc),
        records: payloads.into_iter().map(record).collect(),
        buf: BytesMut::with_capacity(1 << 20),
    }
}

pub(crate) fn native_events() -> Rig<ClickHouseFormatEncoder<Owned<EventRow>>, EventRow> {
    native_rig(&rows::event_columns(), rows::events(ROWS))
}

pub(crate) fn native_metrics() -> Rig<ClickHouseFormatEncoder<Owned<MetricRow>>, MetricRow> {
    native_rig(&rows::metric_columns(), rows::metrics(ROWS))
}

pub(crate) fn native_exotic() -> Rig<ClickHouseFormatEncoder<Owned<ExoticRow>>, ExoticRow> {
    native_rig(&rows::exotic_columns(), rows::exotic(ROWS))
}

pub(crate) fn rowbinary_events() -> Rig<ClickHouseFormatEncoder<Owned<EventRow>>, EventRow> {
    rowbinary_rig(rows::events(ROWS))
}

pub(crate) fn rowbinary_metrics() -> Rig<ClickHouseFormatEncoder<Owned<MetricRow>>, MetricRow> {
    rowbinary_rig(rows::metrics(ROWS))
}

pub(crate) fn native_sparse() -> Rig<ClickHouseFormatEncoder<Owned<SparseRow>>, SparseRow> {
    native_rig(&rows::sparse_columns(), rows::sparse(ROWS))
}

/// The one RowBinary rig with a checked encoder.
pub(crate) fn rowbinary_sparse() -> Rig<ClickHouseFormatEncoder<Owned<SparseRow>>, SparseRow> {
    rowbinary_rig_over(
        ClickHouseRowBinaryEncoder::from_columns(&rows::sparse_columns()),
        rows::sparse(ROWS),
    )
}

#[allow(
    dead_code,
    reason = "the counted tier and the allocation snapshot run `exotic` through Native only"
)]
pub(crate) fn rowbinary_exotic() -> Rig<ClickHouseFormatEncoder<Owned<ExoticRow>>, ExoticRow> {
    rowbinary_rig(rows::exotic(ROWS))
}
