#![cfg_attr(docsrs, feature(doc_cfg))]
// `loom` is never set in a published build, so its cfg carries no badge.
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
//! Testing utilities for the Spate framework.
//!
//! The source, sink and feed doubles each pair with a scripting handle:
//! [`ScriptedSource`] + [`SourceScript`], [`CaptureWriter`] or
//! [`CaptureSink`] + [`SinkScript`], and [`ScriptedFeed`] + [`FeedScript`].
//! The stage helpers [`TestDeserializer`], [`TestEncoder`] and
//! [`EmitCollector`] have no handle. All are deterministic and need no
//! external infrastructure.
//!
//! # Example: source → chain → sink queue → acknowledge → commit
//!
//! The full life of a record, as a pipeline thread drives it:
//!
//! ```
//! use spate_core::backpressure::InflightBudget;
//! use spate_core::checkpoint::Checkpointer;
//! use spate_core::ops::{ChunkConfig, PushOutcome, chain_owned};
//! use spate_core::record::PartitionId;
//! use spate_core::sink::{KeyHashRouter, shard_queues};
//! use spate_core::source::{LaneId, Source, SourceCtx, SourceEvent, SourceLane};
//! use spate_test::{TestDeserializer, TestEncoder, scripted_source};
//! use std::sync::Arc;
//! use std::time::Duration;
//!
//! // Wire a real checkpointer to the scripted source.
//! let mut cp = Checkpointer::new();
//! let (mut source, handle) = scripted_source();
//! source.open(SourceCtx::new(cp.handle())).unwrap();
//!
//! let p = PartitionId(0);
//! cp.begin_epoch(&[p], 1);
//! handle.assign_lanes(&[(LaneId(0), p)]);
//! let SourceEvent::LanesAssigned(mut lanes) =
//!     source.poll_events(Duration::from_millis(10)).unwrap()
//! else {
//!     panic!("expected an assignment");
//! };
//!
//! // Build the chain, with a queue for its one shard.
//! let (queues, mut receivers) = shard_queues(1, 16);
//! let mut chain = chain_owned::<Vec<u8>, _>(TestDeserializer::passthrough(), "example", "main")
//!     .sink(
//!         TestEncoder,
//!         KeyHashRouter,
//!         ChunkConfig::default(),
//!         queues,
//!         Arc::new(InflightBudget::new()),
//!     )
//!     .build();
//!
//! // Produce, then poll → push → flush.
//! handle.push(p, Some(b"key"), b"hello");
//! let mut batch = lanes[0].poll(512, Duration::from_millis(100)).unwrap().unwrap();
//! assert!(matches!(chain.push_batch(&mut batch, 0), PushOutcome::Done));
//! drop(batch);
//! assert!(matches!(chain.flush(), PushOutcome::Done));
//!
//! // Play the sink: take the chunk, and mark it written.
//! let chunk = receivers[0].try_recv().unwrap();
//! assert_eq!(spate_test::decode_rows(&chunk.frame), vec![b"hello".to_vec()]);
//! chunk.acks.deliver();
//!
//! // The chunk held the batch's last acknowledgement handle, so the watermark
//! // advances and the source records the commit.
//! cp.drain();
//! let watermarks = cp.take_watermarks();
//! assert_eq!(watermarks, vec![(p, 1)]);
//! source.commit(&watermarks).unwrap();
//! assert_eq!(handle.last_committed(p), Some(1));
//! ```
//!
//! To check what a whole pipeline wrote, read the rows of the sink's successful
//! writes with [`SinkScript::written_rows`].
//!
//! To test a source that reads a work feed, script its deliveries,
//! redeliveries, publish outcomes, refused feed calls and depth reads with
//! [`scripted_feed`].
//!
//! For failure-path testing, script the sink
//! ([`SinkScript::enqueue_for`]), the source
//! ([`SourceScript::refuse_next_commit`] and its peers) and the deserializer
//! ([`TestDeserializer::fail_on_prefix`],
//! [`TestDeserializer::fatal_on_prefix`] and
//! [`TestDeserializer::not_ready_on_prefix`]); for property tests, enable the
//! `proptest` feature and use [`strategies`].
//!
//! To test one stage without a source, build its input with [`raw_payload`],
//! [`record`] and [`ack_ref`], and its config with [`component_config`].
//! [`raw_payload_at`] sets the payload's offset, for a test that checks the
//! offset reaches each record.
//! [`confluent_frame`] puts a schema-registry header in front of a payload.
//! [`deserialize_until_ready`] replays a payload until a deserializer that
//! waits on something, such as a schema fetch, gives its answer.
//! To assert on metrics, render them with [`render_metrics`] and read series
//! back with [`metric_value`], [`metric_sum`] or [`metric_series`].
//!
//! The doubles follow the names in the developer guide's
//! [Name a test double](https://spate.kainth.dev/docs/developer/writing-a-test#name-a-test-double).

mod deser;
mod exposition;
mod feed;
mod fixtures;
mod logs;
mod pipeline;
mod run;
mod sink;
mod source;
mod tls;

#[cfg(feature = "proptest")]
pub mod strategies;

pub use deser::{EmitCollector, TestDeserializer, deserialize_until_ready};
pub use exposition::{MetricSample, metric_series, metric_sum, metric_value, render_metrics};
pub use feed::{FeedScript, ScriptedFeed, scripted_feed};
pub use fixtures::{
    ack_ref, component_config, confluent_frame, raw_payload, raw_payload_at, record, unique_name,
};
pub use logs::{LogCapture, capture_logs, show_logs};
pub use pipeline::{chain_runtime, passthrough_runtime};
pub use run::{
    HANG, PipelineRun, wait_for_value, wait_for_value_async, wait_until, wait_until_async,
    yield_for_value, yield_until,
};
pub use sink::{
    CaptureSink, CaptureWriter, CapturedWrite, ReplicaTag, ScriptedResult, SinkScript, TestEncoder,
    WriteOutcome, capture_sink, capture_writer, decode_rows,
};
pub use source::{
    DrainBarrierProbe, ScriptedBatch, ScriptedLane, ScriptedSource, SourceScript, drain_batch,
    scripted_source,
};

/// Re-export of the framework's byte-passthrough deserializer.
pub use spate_core::deser::BytesPassthrough;
pub use tls::tls_alert_server;
