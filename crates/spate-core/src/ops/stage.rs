//! A user stage: an operator written as a type, which the framework wraps with
//! the same metrics, error policy and lifecycle as the built-in combinators.

use super::Collector;
use super::chain::{FatalSlot, OpMeterSlot, StageLifecycle, latch_flow, take_fatal_after};
use crate::checkpoint::AckRef;
use crate::deser::RecFamily;
use crate::error::{ErrorPolicy, FatalError};
use crate::record::{Flow, Record, RecordMeta};
use crate::telemetry::RateLimit;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

static STAGE_SKIP_WARN: RateLimit = RateLimit::hot_path();

/// An operator written as a type, added to a chain with
/// [`ChainBuilder::stage`](super::ChainBuilder::stage).
///
/// Use it for what a closure cannot do: state released once per batch in
/// [`on_batch_end`](Stage::on_batch_end), output that borrows from state the
/// stage holds, or an error routed through the stage's [`ErrorPolicy`] with
/// [`StageOutput::error`].
///
/// The stage receives each record's payload. The framework keeps the record's
/// metadata and acknowledgment and attaches them to every payload the stage
/// emits through [`StageOutput::emit`]. A payload the stage does not emit is
/// released as delivered when `push` returns, as a `filter` drop is. A stage
/// must not keep a payload to emit during a later call: its record is already
/// released, so a stop or crash in between loses it.
///
/// The chain clones the stage once per pipeline thread, so each thread works
/// on its own copy.
///
/// # Metrics
///
/// The stage reports the `spate_operator_*` families under
/// `component="<component>.<idx>_<COMPONENT_TYPE>"` and
/// `component_type=COMPONENT_TYPE`, where `<idx>` is its position in the
/// chain.
///
/// # Example
///
/// ```
/// use spate_core::deser::Owned;
/// use spate_core::ops::{Collector, Stage, StageOutput};
///
/// /// Splits each line on commas and emits the fields that are not empty.
/// #[derive(Clone)]
/// struct Fields;
///
/// impl Stage for Fields {
///     const COMPONENT_TYPE: &'static str = "fields";
///     type In = Owned<String>;
///     type Out = Owned<String>;
///
///     fn push<'buf, N>(&mut self, line: String, out: &mut StageOutput<'_, N>)
///     where
///         N: Collector<String>,
///     {
///         if line.is_empty() {
///             out.error("empty line");
///             return;
///         }
///         for field in line.split(',').filter(|f| !f.is_empty()) {
///             out.emit(field.to_owned());
///         }
///     }
/// }
/// ```
pub trait Stage: Clone + Send + 'static {
    /// The stage's type in metric labels, such as `"enrich"`.
    const COMPONENT_TYPE: &'static str;

    /// The family of the records the stage receives.
    type In: RecFamily;

    /// The family of the records the stage emits.
    type Out: RecFamily;

    /// Handle one record's payload. Emit zero or more payloads through `out`,
    /// or report an error with [`StageOutput::error`] or
    /// [`StageOutput::fail`].
    fn push<'buf, N>(
        &mut self,
        payload: <Self::In as RecFamily>::Rec<'buf>,
        out: &mut StageOutput<'_, N>,
    ) where
        N: for<'b> Collector<<Self::Out as RecFamily>::Rec<'b>>;

    /// Called once at the end of each batch call that reached the operators,
    /// including one that pushed nothing or that ended the pipeline. It is
    /// not called for a call the sink refused before any payload, nor on a
    /// flush.
    fn on_batch_end(&mut self) {}
}

/// Where a [`Stage`] sends its output for one record.
pub struct StageOutput<'a, N> {
    next: &'a mut N,
    meta: RecordMeta,
    ack: &'a AckRef,
    meter: &'a mut OpMeterSlot,
    fatal: &'a mut FatalSlot,
    policy: ErrorPolicy,
    component: &'a str,
    flow: Flow,
    ended: bool,
}

impl<N> std::fmt::Debug for StageOutput<'_, N> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StageOutput")
            .field("meta", &self.meta)
            .field("flow", &self.flow)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

impl<N> StageOutput<'_, N> {
    /// Emit one payload with the record's metadata and acknowledgment.
    ///
    /// Returns the downstream [`Flow`]. The stage may ignore it: the output
    /// keeps the first [`Flow::Blocked`] and the chain acts on it after the
    /// stage returns. Emit every payload of the record whatever this returns.
    /// The chain reports a full sink after the payload and moves past it, so a
    /// payload left unemitted is never replayed. After
    /// [`error`](Self::error) or [`fail`](Self::fail) for this record, the
    /// payload is dropped and `Continue` is returned.
    #[inline(always)]
    pub fn emit<T>(&mut self, payload: T) -> Flow
    where
        N: Collector<T>,
    {
        if self.ended {
            return Flow::Continue;
        }
        self.meter.0.out();
        let flow = self.next.push(Record {
            payload,
            meta: self.meta,
            ack: self.ack.clone(),
        });
        latch_flow(&mut self.flow, flow);
        flow
    }

    /// The record's metadata.
    #[must_use]
    pub fn meta(&self) -> RecordMeta {
        self.meta
    }

    /// Report an error for this record under the stage's [`ErrorPolicy`].
    ///
    /// Under `Skip` the record counts once as skipped, however often the stage
    /// reports an error for it, and a warning with the error's text is logged
    /// at a limited rate. Under `Fail` this is [`fail`](Self::fail). Either
    /// way the record ends: later emits for it are dropped, and payloads
    /// already emitted for it stay downstream.
    ///
    /// The text is logged and becomes the pipeline's failure reason, so keep
    /// record content out of it and include the cause.
    pub fn error(&mut self, e: impl Display) {
        match self.policy {
            ErrorPolicy::Skip => {
                if self.ended {
                    return;
                }
                self.ended = true;
                self.meter.0.skip_record();
                crate::rate_limited_warn!(
                    STAGE_SKIP_WARN,
                    component = self.component,
                    error = %e,
                    "record skipped by error policy"
                );
            }
            _ => self.fail(e),
        }
    }

    /// Stop the pipeline, whatever the stage's policy. The batch's
    /// acknowledgment fails, so its records are read again after a restart.
    /// The first reason the stage reports is kept, and the record ends.
    pub fn fail(&mut self, e: impl Display) {
        self.ended = true;
        self.fatal
            .latch(&self.meter.0, self.component, || e.to_string());
    }
}

/// A [`Stage`] assembled into a chain. Built by
/// [`ChainBuilder::stage`](super::ChainBuilder::stage).
#[derive(Clone, Debug)]
pub struct UserStage<S, N> {
    pub(crate) stage: S,
    pub(crate) next: N,
    pub(crate) policy: ErrorPolicy,
    pub(crate) component: Arc<str>,
    pub(crate) meter: OpMeterSlot,
    pub(crate) fatal: FatalSlot,
}

impl<'buf, S, N> Collector<<S::In as RecFamily>::Rec<'buf>> for UserStage<S, N>
where
    S: Stage,
    N: for<'b> Collector<<S::Out as RecFamily>::Rec<'b>>,
{
    #[inline(always)]
    fn push(&mut self, rec: Record<<S::In as RecFamily>::Rec<'buf>>) -> Flow {
        self.meter.0.seen();
        // Records after a fatal are dropped until `take_fatal` drains the
        // slot; the batch's acknowledgment fails, so nothing is lost.
        if self.fatal.0.is_some() {
            return Flow::Continue;
        }
        let Record { payload, meta, ack } = rec;
        let mut out = StageOutput {
            next: &mut self.next,
            meta,
            ack: &ack,
            meter: &mut self.meter,
            fatal: &mut self.fatal,
            policy: self.policy,
            component: &self.component,
            flow: Flow::Continue,
            ended: false,
        };
        self.stage.push(payload, &mut out);
        out.flow
    }
}

impl<S, N> super::sealed::Sealed for UserStage<S, N> {}

impl<S: Stage, N: StageLifecycle> StageLifecycle for UserStage<S, N> {
    fn on_batch_end(&mut self, elapsed: Duration) {
        self.stage.on_batch_end();
        self.meter.0.flush(elapsed);
        self.next.on_batch_end(elapsed);
    }
    fn take_fatal(&mut self) -> Option<FatalError> {
        take_fatal_after(&mut self.next, &mut self.fatal)
    }
    fn relieve(&mut self) -> Flow {
        self.next.relieve()
    }
    fn flush_terminal(&mut self) -> Flow {
        self.next.flush_terminal()
    }
}
