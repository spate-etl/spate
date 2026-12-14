//! Docker-free routing seam test: the real [`ClickHouseDistributedRouter`]
//! for a weighted `Distributed` table, driven through the framework's actual
//! terminal stage (`chain(...).sink(...)`).
//!
//! The router comes from the `testing` seam, which builds it through the
//! same expression parser and key checks `connect` runs on what the server
//! reports, so this stays server-free. `tests/mock.rs` takes the router from
//! a connected sink, and the container suite proves placement against a live
//! cluster; this test keeps the *wiring* (per-record `route_record`
//! dispatch, reading the key from the row, weighted interval selection,
//! per-shard queue placement) under the default `cargo test` gate.

use bytes::BytesMut;
use spate_clickhouse::testing::{distributed_router, shard_hash};
use spate_clickhouse::{ClickHouseFormat, ClickHouseRow};
use spate_core::backpressure::InflightBudget;
use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, EmitRecord, Owned};
use spate_core::error::{DeserError, SinkError};
use spate_core::ops::{ChunkConfig, PushOutcome, chain};
use spate_core::record::{RawPayload, Record};
use spate_core::sink::{ChunkEncoder, EncodedChunk, shard_queues};
use spate_core::source::PayloadBatch;
use std::sync::Arc;
use tokio::sync::mpsc;

/// The terminal record type: one SKU per row.
#[derive(Debug, serde::Serialize, ClickHouseRow)]
struct SkuRow {
    sku: String,
}

/// One record per payload; the payload bytes are the SKU.
#[derive(Clone)]
struct LineDeser;

impl Deserializer<Owned<SkuRow>> for LineDeser {
    fn component_type(&self) -> &str {
        "test"
    }

    fn deserialize<'buf>(
        &mut self,
        raw: &RawPayload<'buf>,
        ack: &AckRef,
        out: &mut dyn EmitRecord<'buf, SkuRow>,
    ) -> Result<(), DeserError> {
        let sku = std::str::from_utf8(raw.bytes)
            .map_err(|e| DeserError::malformed(e.to_string()))?
            .to_string();
        let _ = out.emit(Record {
            payload: SkuRow { sku },
            meta: raw.meta(),
            ack: ack.clone(),
        });
        Ok(())
    }
}

/// The crate's real RowBinary row serializer behind the framework's
/// `ChunkEncoder` seam.
#[derive(Clone)]
struct RowBinaryEncoder;

impl ChunkEncoder<Owned<SkuRow>> for RowBinaryEncoder {
    fn encode<'buf>(&mut self, rec: &Record<SkuRow>, buf: &mut BytesMut) -> Result<(), SinkError> {
        spate_clickhouse::testing::serialize_row(&rec.payload, buf)
            .map_err(|e| SinkError::record_level(e.to_string()))
    }
}

/// A minimal in-memory [`PayloadBatch`]: one payload per entry, offsets in
/// order, one ack handle covering the batch.
struct VecBatch<'buf> {
    payloads: &'buf [Vec<u8>],
    idx: usize,
    ack: AckRef,
}

impl<'buf> PayloadBatch<'buf> for VecBatch<'buf> {
    fn next_payload(&mut self) -> Option<RawPayload<'buf>> {
        let bytes = self.payloads.get(self.idx)?;
        let offset = self.idx as i64;
        self.idx += 1;
        Some(spate_test::raw_payload_at(bytes, offset))
    }

    fn ack(&self) -> &AckRef {
        &self.ack
    }
}

/// Decode the single-`String`-column RowBinary rows in one queue: each row
/// is a one-byte length prefix (all test SKUs are short) plus UTF-8.
fn drain_skus(rx: &mut mpsc::Receiver<EncodedChunk>) -> Vec<String> {
    let mut out = Vec::new();
    while let Ok(chunk) = rx.try_recv() {
        let mut rest = &chunk.frame[..];
        while !rest.is_empty() {
            let len = rest[0] as usize;
            out.push(String::from_utf8(rest[1..1 + len].to_vec()).expect("utf8 sku"));
            rest = &rest[1 + len..];
        }
        // These tests play the sink: consuming a chunk stands in for a
        // durable write (an AckSet fails its batches on plain drop).
        chunk.acks.deliver();
    }
    out
}

#[test]
fn sink_minted_router_places_rows_by_payload_key_through_the_terminal_stage() {
    // A 2-shard table sharded by `xxHash64(sku)`, at weights 9 and 10.
    let router = distributed_router::<Owned<SkuRow>>(
        "xxHash64(sku)",
        &[("sku", "String")],
        &[9, 10],
        ClickHouseFormat::RowBinary,
    )
    .expect("a supported expression");

    let (queues, mut rxs) = shard_queues(2, 64);
    let mut c = chain(LineDeser, "test", "main")
        .sink(
            RowBinaryEncoder,
            router.clone(),
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let skus: Vec<String> = (0..32).map(|i| format!("SKU-{i:02}")).collect();
    let payloads: Vec<Vec<u8>> = skus.iter().map(|s| s.as_bytes().to_vec()).collect();
    let (ack, _rx) = AckRef::test_pair();
    let mut batch = VecBatch {
        payloads: &payloads,
        idx: 0,
        ack,
    };
    assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(c.flush(), PushOutcome::Done));

    // Placement oracle: the same hash + weight-interval selection the unit
    // vectors pin (and the container suite proves against a live server).
    let expect_shard = |sku: &str| {
        let row = SkuRow { sku: sku.into() };
        router.shard_for_hash(shard_hash(&router, &row).expect("the key is read"))
    };

    let mut seen = Vec::new();
    for (shard, rx) in rxs.iter_mut().enumerate() {
        let landed = drain_skus(rx);
        assert!(
            !landed.is_empty(),
            "deterministic fixture fans out to both shards; shard {shard} is empty"
        );
        for sku in landed {
            assert_eq!(
                expect_shard(&sku),
                shard,
                "{sku} landed on shard {shard}, not its parity shard"
            );
            seen.push(sku);
        }
    }
    seen.sort();
    assert_eq!(seen, skus, "every record reaches exactly one shard");
}
