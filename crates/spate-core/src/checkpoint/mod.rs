//! Tracks which records are complete, and saves the position of the source.
//!
//! One [`AckRef`] is created per source poll batch (by an [`AckIssuer`] on
//! the polling thread) and cloned into every record derived from that batch.
//! Filter drops, `flat_map` fan-out, and multi-sink routing all compose
//! through plain `Clone`/`Drop`. A chain accepts the handle when it takes the
//! batch. When the last clone drops, the batch resolves with the worst status
//! observed, or as failed if no chain took it, and a message flows to the
//! [`Checkpointer`], which advances per-partition contiguous watermarks
//! ([`PartitionTracker`]) and hands `Source::commit` its positions on an
//! interval.
//!
//! Invariants (INV-1, INV-3 and INV-4):
//! - the tracker stays synchronous and tokio-free (loom-tested);
//! - the ack path never blocks (unbounded channels, atomics only);
//! - a watermark never advances past an unacknowledged or failed batch,
//!   including across rebalances (assignment epochs make stale
//!   acknowledgments harmless).
//!
//! The concurrency-bearing primitives are model-checked with
//! [loom](https://docs.rs/loom):
//!
//! ```text
//! RUSTFLAGS="--cfg loom" cargo test -p spate-core --release checkpoint::loom_tests
//! ```

mod ack;
#[cfg(not(loom))]
mod checkpointer;
mod gate;
#[cfg(all(test, loom))]
#[cfg(test)]
mod loom_tests;
mod sync;
mod tracker;

pub use ack::{AckMsg, AckRef, AckSet, AckStatus, BatchId};
#[cfg(not(loom))]
pub use checkpointer::{AckIssuer, Checkpointer, DrainStats};
pub(crate) use gate::{AdvanceCounter, PendingGate};
pub use tracker::{PartitionTracker, ResolveOutcome};
