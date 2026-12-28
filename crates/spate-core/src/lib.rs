#![cfg_attr(docsrs, feature(doc_cfg))]
// `loom` is never set in a published build, so its cfg carries no badge.
#![cfg_attr(docsrs, doc(auto_cfg(hide(loom))))]
//! The engine of the Spate framework.
//!
//! `spate-core` contains the pipeline runtime and every technology-neutral
//! abstraction: records and their checkpoint tokens, the operator chain,
//! the source and sink traits, checkpointing, backpressure, configuration
//! loading, metrics, and the admin server.
//!
//! Applications should depend on the [`spate`](https://crates.io/crates/spate)
//! facade crate rather than on `spate-core` directly.
//!
//! The properties the engine is arranged around are published as
//! [Invariants], the decisions behind them as [Decisions], and the metric
//! taxonomy as [Metrics]. Module documentation below cites the first two by
//! identifier alone (`INV-2`, `ADR-0013`).
//!
//! [Invariants]: https://spate.kainth.dev/docs/developer/invariants
//! [Decisions]: https://spate.kainth.dev/docs/adr/
//! [Metrics]: https://spate.kainth.dev/docs/user/reference/metrics

// Counts only inside a `count` window on the thread that opened it, so tests
// that open none run as under the system allocator.
#[cfg(all(test, not(loom)))]
#[global_allocator]
static COUNTING: spate_test_support::alloc::Counting = spate_test_support::alloc::Counting;

// tokio's own sources change shape under `--cfg loom` (net disappears), so
// anything touching tokio::net is compiled out of loom model builds.
#[cfg(not(loom))]
pub mod admin;
/// Re-export of the [`bytes`] crate: [`ChunkEncoder`](sink::ChunkEncoder)
/// signatures take [`bytes::BytesMut`], so connector authors can use this
/// re-export instead of declaring their own `bytes` dependency (declaring
/// one is also fine; versions are compatible per the workspace pin).
pub use bytes;

// Kept out of loom model builds: its tests build a `sink::RetrySection`, and
// `sink` is compiled out of them.
#[cfg(not(loom))]
pub mod backoff;
pub mod backpressure;
#[cfg(all(feature = "testing", not(loom)))]
#[doc(hidden)]
pub mod bench_seams;
#[doc(hidden)]
pub mod body;
pub mod checkpoint;
pub mod clock;
// Resolves the reserved `chunk:` block into `ops::ChunkConfig`, so it follows
// `ops` out of loom model builds (nothing loom-modelled reads config).
#[cfg(not(loom))]
pub mod config;
pub mod deser;
pub mod error;
// Kept out of loom model builds: nothing loom-modelled reads a feed.
#[cfg(not(loom))]
pub mod feed;
pub mod framing;
pub mod hash;
pub mod metrics;
#[cfg(not(loom))]
pub mod ops;
#[cfg(not(loom))]
pub mod pipeline;
pub mod record;
pub mod rng;
#[cfg(not(loom))]
pub mod sink;
#[cfg(not(loom))]
pub mod source;
pub mod task;
pub mod telemetry;
pub mod tls;

pub use error::{
    DeserError, DeserErrorKind, ErrorClass, ErrorPolicy, FatalError, SinkError, SinkErrorKind,
    SourceError, SourceErrorKind,
};
pub use framing::FramingContract;
pub use record::{
    AttributeSource, Attributes, Flow, Header, Headers, NO_EVENT_TIME_MS, OwnedAttributes,
    PartitionId, RawPayload, Record, RecordMeta,
};
