//! End-to-end: an NDJSON payload decoded through a real operator chain via the
//! public API and `spate-test`'s scripted source: one payload → N records, with a
//! malformed line skipped and a filtered record dropped. Driven the way the
//! runtime drives a source (lane poll → `push_batch`), so it is deterministic
//! and needs no threads. This is the template for testing your own JSON
//! pipelines.

use serde::Deserialize;
use spate_core::backpressure::InflightBudget;
use spate_core::checkpoint::Checkpointer;
use spate_core::config::ErrorPolicyWire;
use spate_core::ops::{ChunkConfig, PushOutcome, chain_owned};
use spate_core::record::PartitionId;
use spate_core::sink::{KeyHashRouter, shard_queues};
use spate_core::source::{LaneId, Source, SourceCtx, SourceEvent, SourceLane};
use spate_json::{JsonDeserializerBuilder, JsonDeserializerConfig, JsonFraming};
use spate_test::{TestEncoder, decode_rows, scripted_source};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct Event {
    name: String,
    value: i64,
}

#[test]
fn ndjson_payload_explodes_and_skips_poison_through_the_chain() {
    const P0: PartitionId = PartitionId(0);
    const L0: LaneId = LaneId(0);

    // Build the deserializer through the public builder, NDJSON with the skip policy.
    let mut config = JsonDeserializerConfig::default();
    config.on_error = ErrorPolicyWire::Skip;
    let deser = JsonDeserializerBuilder::new(config)
        .expect("the config validates")
        .with_framing(JsonFraming::Lines)
        .build_serde::<Event>();

    // Chain: decode → filter → project to a byte row → sink into one shard.
    let (queues, mut rxs) = shard_queues(1, 4096);
    let mut chain = chain_owned::<Event, _>(deser)
        .filter(|e: &Event| e.value >= 0)
        .map(|e: Event| format!("{}={}", e.name, e.value).into_bytes())
        .sink(
            TestEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    // Drive it the way the runtime drives a source.
    let mut cp = Checkpointer::new();
    let (mut source, handle) = scripted_source();
    source.open(SourceCtx::new(cp.handle())).unwrap();
    cp.begin_epoch(&[P0], 1);
    handle.assign_lanes(&[(L0, P0)]);
    let mut lanes = match source.poll_events(Duration::from_millis(100)).unwrap() {
        SourceEvent::LanesAssigned(lanes) => lanes,
        other => panic!("expected assignment, got {other:?}"),
    };

    // One payload, four NDJSON lines: line 2 malformed (skipped), line 3
    // negative (filtered), lines 1 and 4 survive.
    let payload = concat!(
        "{\"name\":\"alpha\",\"value\":10}\n",
        "NOT JSON\n",
        "{\"name\":\"beta\",\"value\":-5}\n",
        "{\"name\":\"gamma\",\"value\":30}"
    )
    .as_bytes();
    handle.push(P0, None, payload);

    let mut batch = lanes[0]
        .poll(512, Duration::from_millis(100))
        .unwrap()
        .expect("one batch");
    // Skip policy never fails the batch: the malformed line is dropped.
    assert!(
        matches!(chain.push_batch(&mut batch, 0), PushOutcome::Done),
        "skip policy must complete the batch"
    );
    assert!(matches!(chain.flush(), PushOutcome::Done));

    let mut frames = Vec::new();
    while let Ok(chunk) = rxs[0].try_recv() {
        frames.extend_from_slice(&chunk.frame);
    }
    let rows: Vec<String> = decode_rows(&frames)
        .into_iter()
        .map(|r| String::from_utf8(r).unwrap())
        .collect();
    assert_eq!(rows, vec!["alpha=10".to_string(), "gamma=30".to_string()]);
}
