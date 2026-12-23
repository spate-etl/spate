//! The warning a user stage logs for a record its Skip policy drops.
//!
//! A binary of its own, because the limiter behind the warning is a static
//! that every test in one process would draw on.

use spate_core::backpressure::InflightBudget;
use spate_core::checkpoint::AckRef;
use spate_core::deser::{BytesPassthrough, Owned};
use spate_core::error::ErrorPolicy;
use spate_core::ops::{ChunkConfig, Collector, PushOutcome, Stage, StageOutput, chain_owned};
use spate_core::record::{RawPayload, Record};
use spate_core::sink::{ChunkEncoder, KeyHashRouter, shard_queues};
use spate_core::source::PayloadBatch;
use std::sync::Arc;

/// Refuses every record.
#[derive(Clone)]
struct Reject;

impl Stage for Reject {
    const COMPONENT_TYPE: &'static str = "reject";
    type In = Owned<Vec<u8>>;
    type Out = Owned<Vec<u8>>;

    fn push<'buf, N>(&mut self, _payload: Vec<u8>, out: &mut StageOutput<'_, N>)
    where
        N: Collector<Vec<u8>>,
    {
        out.error("unparsable record");
    }
}

#[derive(Clone)]
struct RawRows;

impl ChunkEncoder<Owned<Vec<u8>>> for RawRows {
    fn encode<'buf>(
        &mut self,
        rec: &Record<Vec<u8>>,
        buf: &mut bytes::BytesMut,
    ) -> Result<(), spate_core::error::SinkError> {
        buf.extend_from_slice(&rec.payload);
        Ok(())
    }
}

struct Batch<'a> {
    payloads: &'a [Vec<u8>],
    idx: usize,
    ack: AckRef,
}

impl<'a> PayloadBatch<'a> for Batch<'a> {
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

/// Skipped records log a warning at a limited rate. Each line names the stage
/// and the error and carries no payload content. At the limiter's five lines
/// in ten seconds, logging every record would take over half an hour.
#[test]
fn a_skipped_record_logs_a_rate_limited_warning_without_its_content() {
    let (queues, _rxs) = shard_queues(1, 64);
    let mut c = chain_owned(BytesPassthrough, "test", "main")
        .stage(Reject, ErrorPolicy::Skip)
        .sink(
            RawRows,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();
    let bufs: Vec<Vec<u8>> = (0..1_000)
        .map(|i| format!("secret-payload-{i}").into_bytes())
        .collect();
    let (ack, _ack_rx) = AckRef::test_pair();
    let mut batch = Batch {
        payloads: &bufs,
        idx: 0,
        ack,
    };

    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        assert!(matches!(c.push_batch(&mut batch, 0), PushOutcome::Done));
    });

    let warned: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("record skipped by error policy"))
        .collect();
    assert!(!warned.is_empty(), "{lines:#?}");
    assert!(warned.len() < bufs.len(), "every record was logged");
    for line in warned {
        assert!(line.contains("reject_0"), "{line}");
        assert!(line.contains("unparsable record"), "{line}");
        assert!(!line.contains("secret-payload"), "{line}");
    }
}
