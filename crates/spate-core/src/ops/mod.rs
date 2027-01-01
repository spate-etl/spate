//! The operators that transform records, such as `map` and `filter`.
//!
//! The operators of a pipeline form one chain. The chain is composed at
//! compile time, and each batch crosses one type-erased boundary.
//!
//! Stages compose via [`Collector`] (monomorphized, so a whole chain compiles
//! to one loop); the only virtual call on the data path is
//! [`RunnableChain::push_batch`], once per poll batch. Records are born
//! (deserialized) and die (encoded into shard frames, filtered, or skipped)
//! inside a single `push_batch` call, so borrowed payloads never cross or
//! outlive the boundary (ADR-0013).
//!
//! # Owned vs borrowed record families
//!
//! For owned families ([`Owned<T>`](crate::deser::Owned)) the builder
//! offers [`ChainBuilder::map`] / [`ChainBuilder::try_map`] with plain
//! closure bounds; bare closures infer. For **borrowing** families a
//! `rustc` limitation (E0582: a higher-ranked lifetime may not appear only
//! in associated-type positions) rules out `FnMut`-with-projection-output
//! bounds at the definition site; use [`ChainBuilder::map_rec`] /
//! [`ChainBuilder::try_map_rec`], whose bound goes through [`MapFn`] /
//! [`TryMapFn`]. Pass a **`fn` item** where you can: it satisfies a
//! higher-ranked bound by construction, where a closure satisfies it only
//! when the compiler infers a higher-ranked signature for it.
//!
//! A stage over a borrowing family, written as a `fn` item:
//!
//! ```
//! # use spate_core::checkpoint::AckRef;
//! # use spate_core::deser::{Deserializer, EmitRecord, RecFamily};
//! # use spate_core::error::DeserError;
//! # use spate_core::ops::chain;
//! # use spate_core::record::RawPayload;
//! # struct LogEvent<'buf> {
//! #     key: &'buf str,
//! # }
//! # struct LogF;
//! # impl RecFamily for LogF {
//! #     type Rec<'buf> = LogEvent<'buf>;
//! # }
//! # #[derive(Clone, Default)]
//! # struct LogDeser;
//! # impl Deserializer<LogF> for LogDeser {
//! #     fn component_type(&self) -> &str {
//! #         "log"
//! #     }
//! #     fn deserialize<'buf>(
//! #         &mut self,
//! #         raw: &RawPayload<'buf>,
//! #         ack: &AckRef,
//! #         out: &mut dyn EmitRecord<'buf, LogEvent<'buf>>,
//! #     ) -> Result<(), DeserError> {
//! #         let _ = (raw, ack, out);
//! #         Ok(())
//! #     }
//! # }
//! # let log_deser = LogDeser;
//! struct Compact<'buf> {
//!     key: &'buf str,
//! }
//! struct CompactF;
//! impl RecFamily for CompactF {
//!     type Rec<'buf> = Compact<'buf>;
//! }
//!
//! fn shrink<'a>(e: LogEvent<'a>) -> Compact<'a> {
//!     Compact { key: e.key }
//! }
//! let stage = chain(log_deser, "logs", "main").map_rec::<CompactF, _>(shrink);
//! # let _ = stage;
//! ```
//!
//! [`ChainBuilder::filter`], [`ChainBuilder::inspect`],
//! [`ChainBuilder::flat_map`] and [`ChainBuilder::stage`] have no output
//! binding, so a single generic method serves both kinds of family.
//!
//! ```
//! use spate_core::backpressure::InflightBudget;
//! use spate_core::deser::{BytesPassthrough, Owned};
//! use spate_core::error::ErrorPolicy;
//! use spate_core::ops::{ChunkConfig, chain};
//! use spate_core::record::Record;
//! use spate_core::sink::{KeyHashRouter, ChunkEncoder, shard_queues};
//! use std::sync::Arc;
//!
//! // A trivial encoder writing `<u32 len><bytes>` rows.
//! #[derive(Clone)]
//! struct LenPrefix;
//! impl ChunkEncoder<Owned<Vec<u8>>> for LenPrefix {
//!     fn encode<'buf>(
//!         &mut self,
//!         rec: &Record<Vec<u8>>,
//!         buf: &mut bytes::BytesMut,
//!     ) -> Result<(), spate_core::error::SinkError> {
//!         buf.extend_from_slice(&(rec.payload.len() as u32).to_le_bytes());
//!         buf.extend_from_slice(&rec.payload);
//!         Ok(())
//!     }
//! }
//!
//! let (queues, _rx) = shard_queues(2, 64);
//! let budget = Arc::new(InflightBudget::new());
//!
//! let mut pipeline_chain = chain(BytesPassthrough, "uppercase", "main")
//!     .map(|mut bytes: Vec<u8>| {
//!         bytes.make_ascii_uppercase();
//!         bytes
//!     })
//!     .filter(|bytes: &Vec<u8>| !bytes.is_empty())
//!     .try_map(
//!         |bytes: Vec<u8>| String::from_utf8(bytes).map(String::into_bytes),
//!         ErrorPolicy::Skip,
//!     )
//!     .sink(LenPrefix, KeyHashRouter, ChunkConfig::default(), queues, budget)
//!     .build();
//! # let _ = &mut pipeline_chain;
//! ```
//!
//! # Stage types
//!
//! The builder records each stage in its type: [`ChainBuilder::map`] returns
//! a `ChainBuilder<…, MapPart<P, G>>`, and building the chain assembles the
//! recorded parts into [`Map`], [`Filter`] and the rest around the terminal
//! stage. These types are public so a builder's type can be written out, in
//! a helper's return type or a struct field. Code outside Spate cannot
//! assemble a chain from them, and [`Assemble`], [`StageLifecycle`],
//! [`Collector`] and [`RunnableChain`] are sealed.

mod builder;
mod chain;
mod handoff;
mod split;
mod stage;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) mod sealed {
    /// The private supertrait that keeps [`Assemble`](super::Assemble),
    /// [`StageLifecycle`](super::StageLifecycle),
    /// [`Collector`](super::Collector) and
    /// [`RunnableChain`](super::RunnableChain) closed to other crates.
    #[expect(
        unnameable_types,
        reason = "a sealing supertrait is reachable through the traits it seals, and no other crate may name it"
    )]
    pub trait Sealed {}
}

pub use builder::{
    ChainBuilder, ChainFactory, MapFn, RoutedSplit, SinkedChain, SplitBuilder, TryMapFn, chain,
    chain_owned,
};
pub use chain::Emitter;
pub use handoff::ChunkConfig;
pub use split::{SplitBranch, SplitEmitter, SplitTarget};
pub use stage::{Stage, StageOutput};

// The builder's stage types, which its signatures name.
pub use builder::{
    Assemble, FilterPart, FlatMapPart, InspectPart, MapPart, Root, StagePart, TryMapPart,
};
pub use chain::{Filter, FlatMap, Inspect, Map, StageLifecycle, TryMap};
pub use handoff::SinkHandoff;
pub use split::SplitTerminal;
pub use stage::UserStage;

use crate::config::ConfigError;
use crate::deser::RecFamily;
use crate::error::FatalError;
use crate::framing::FramingContract;
use crate::record::{Flow, Record};
use crate::source::PayloadBatch;

/// Why a batch could not complete yet. Both cases are retried with the
/// resume cursor, but only [`BlockReason::Capacity`] engages the driver's
/// backpressure controller. A not-ready wait is an upstream dependency
/// (e.g. a schema fetch), not sink pressure, and pausing the source for it
/// would misreport the pipeline's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BlockReason {
    /// The terminal stage could not accept more output (a shard queue is
    /// full). The driver records it with
    /// [`WatermarkController::on_queue_rejected`](crate::backpressure::WatermarkController::on_queue_rejected),
    /// which reads it as sink backpressure while a shard waits for a write
    /// permit.
    Capacity,
    /// A deserializer reported
    /// [`DeserErrorKind::NotReady`](crate::error::DeserErrorKind::NotReady): the
    /// payload replays once its dependency arrives. Counted on
    /// `spate_deser_not_ready_replays_total`.
    NotReady,
}

/// Result of pushing one batch (or a resumed suffix of one) through a
/// chain.
#[derive(Debug)]
#[non_exhaustive]
pub enum PushOutcome {
    /// Every payload was fully processed (records may have been filtered
    /// or skipped by policy along the way).
    Done,
    /// The batch could not complete yet. Payloads with index `< resume_at`
    /// are fully processed; the driver later re-pushes the same batch with
    /// `from = resume_at`. Any partially-emitted payload's already-emitted
    /// records are parked inside the terminal stage and drain first on
    /// resume; operators never re-run for them.
    Blocked {
        /// Index of the first payload not yet fully processed.
        resume_at: usize,
        /// What the batch is waiting for.
        reason: BlockReason,
    },
    /// A `Fail`-policy stage tripped or an invariant broke. The batch's
    /// [`AckRef`](crate::checkpoint::AckRef) must be failed by the driver;
    /// the pipeline stops.
    Fatal(FatalError),
}

/// The one erasure boundary between a pipeline thread's driver loop and a
/// typed chain. The methods are generic over the buffer lifetime
/// only, so `Box<dyn RunnableChain>` is legal.
///
/// This trait is sealed: every chain comes from the builder, through
/// [`SinkedChain::build`], [`ChainFactory::make`] or [`RoutedSplit::build`].
/// Code outside Spate can hold a built chain and call its methods, such as
/// driving one in a test, but cannot implement the trait:
///
/// ```compile_fail,E0277
/// use spate_core::ops::{PushOutcome, RunnableChain};
/// use spate_core::source::PayloadBatch;
///
/// struct HandWritten;
/// impl RunnableChain for HandWritten {
///     fn push_batch<'buf>(&mut self, _: &mut dyn PayloadBatch<'buf>, _: usize) -> PushOutcome {
///         PushOutcome::Done
///     }
///     fn flush(&mut self) -> PushOutcome {
///         PushOutcome::Done
///     }
/// }
/// ```
pub trait RunnableChain: Send + sealed::Sealed {
    /// Push payloads `from..` of `batch` through the chain.
    ///
    /// The first call for a batch takes it, whatever the outcome. From then on
    /// dropping the last [`AckRef`](crate::checkpoint::AckRef) of the batch
    /// counts as delivery, so a caller that gives up on the batch fails its
    /// acknowledgment first.
    fn push_batch<'buf>(&mut self, batch: &mut dyn PayloadBatch<'buf>, from: usize) -> PushOutcome;

    /// Flush terminal-stage state (parked records, partial encoder
    /// buffers) downstream. Called by the driver on drain, on linger
    /// deadlines, and before commit ticks.
    fn flush(&mut self) -> PushOutcome;

    /// Discard any per-batch replay/resume state after the driver failed the
    /// current batch's acknowledgment (a shutdown or a revocation abandoned
    /// a batch blocked mid-push). Terminal parked chunks (which carry their
    /// own acks) are unaffected; only the chain's own mid-batch cursor and
    /// any stashed not-ready payload are cleared, so the next `push_batch` of
    /// a fresh batch starts clean instead of tripping the resume-cursor
    /// asserts or replaying the stale payload under the new batch's ack.
    ///
    /// The default is a no-op for chains that keep no cross-call batch state.
    fn abandon_batch(&mut self) {}

    /// Accept or refuse the source's framing, as the chain's deserializer
    /// does through [`Deserializer::check_source_framing`](crate::deser::Deserializer::check_source_framing).
    /// The runtime calls it once per chain at start.
    ///
    /// The default accepts every contract.
    ///
    /// # Errors
    ///
    /// The deserializer's refusal.
    fn check_source_framing(&self, _source: FramingContract) -> Result<(), ConfigError> {
        Ok(())
    }
}

/// Push-model stage: receives one record, forwards 0..N downstream.
///
/// A [`Stage`] sends its output through [`StageOutput`] to the next stage,
/// which it bounds by `Collector`. Stages compose statically, so a whole
/// chain monomorphizes into one inlined loop body.
///
/// This trait is sealed: only the chain's own stages implement it. To write
/// an operator, implement [`Stage`].
pub trait Collector<T>: sealed::Sealed {
    /// Push one record. [`Flow::Blocked`] propagates up to the boundary.
    fn push(&mut self, rec: Record<T>) -> Flow;
}

/// Family-erased collector: accepts the family's record type at *any*
/// buffer lifetime through a lifetime-generic method, which keeps it
/// dyn-compatible. This is what lets `flat_map` closures hold a plain
/// `&mut Emitter<'_, OutF>` without naming the downstream stack type.
pub(crate) trait CollectorFor<F: RecFamily> {
    /// Push one record of the family at any lifetime.
    fn push_rec<'buf>(&mut self, rec: Record<F::Rec<'buf>>) -> Flow;
}

impl<F, C> CollectorFor<F> for C
where
    F: RecFamily,
    C: for<'buf> Collector<<F as RecFamily>::Rec<'buf>>,
{
    #[inline(always)]
    fn push_rec<'buf>(&mut self, rec: Record<F::Rec<'buf>>) -> Flow {
        self.push(rec)
    }
}
