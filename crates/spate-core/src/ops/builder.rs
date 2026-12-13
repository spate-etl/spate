//! The fluent, type-safe chain builder.
//!
//! Stages are recorded as lightweight *parts* and assembled into the
//! statically composed collector stack when the chain is built. The same
//! parts can assemble any number of identical chains (one per pipeline
//! thread) through [`ChainFactory`].

use super::chain::{
    FatalSlot, Filter, FlatMap, Inspect, Map, OpMeter, OpMeterSlot, StageLifecycle, TryMap,
    TypedChain,
};
use super::handoff::{ChunkConfig, SinkHandoff};
use super::split::{
    ErasedBranch, SplitBranch, SplitEmitter, SplitTarget, SplitTerminal, new_branch,
};
use super::stage::{Stage, UserStage};
use super::{Collector, Emitter, RunnableChain};
use crate::backpressure::InflightBudget;
use crate::deser::{DeserMetricsCtx, Deserializer, Owned, RecFamily};
use crate::error::ErrorPolicy;
use crate::metrics::{ComponentLabels, DeserMetrics, Meter, MetricRole, OperatorMetrics};
use crate::sink::{ChunkEncoder, RecordRouter, ShardQueues};
use std::marker::PhantomData;
use std::sync::Arc;

/// A record-to-record transform between families. Implemented for every
/// `FnMut(In) -> Out`; expressed as an independent two-parameter trait so
/// higher-ranked builder bounds stay legal for borrowing families (see
/// [the module docs](crate::ops) on E0582). `fn` items satisfy it at
/// every lifetime.
///
/// Name the bound to write a helper generic over one stage.
///
/// ```
/// use spate_core::deser::RecFamily;
/// use spate_core::ops::MapFn;
///
/// struct LogEvent<'buf> {
///     line: &'buf str,
/// }
/// struct LogF;
/// impl RecFamily for LogF {
///     type Rec<'buf> = LogEvent<'buf>;
/// }
///
/// fn first_word<'a>(ev: LogEvent<'a>) -> LogEvent<'a> {
///     LogEvent {
///         line: ev.line.split(' ').next().unwrap_or(""),
///     }
/// }
///
/// fn stage<F, G>(g: G) -> G
/// where
///     F: RecFamily,
///     G: for<'buf> MapFn<F::Rec<'buf>, F::Rec<'buf>>,
/// {
///     g
/// }
///
/// let _ = stage::<LogF, _>(first_word);
/// ```
pub trait MapFn<In, Out>: FnMut(In) -> Out {}
impl<G, In, Out> MapFn<In, Out> for G where G: FnMut(In) -> Out {}

/// Fallible variant of [`MapFn`], with the error type as a third parameter.
///
/// ```
/// use spate_core::deser::RecFamily;
/// use spate_core::ops::TryMapFn;
/// use std::num::ParseIntError;
///
/// struct LogEvent<'buf> {
///     line: &'buf str,
/// }
/// struct LogF;
/// impl RecFamily for LogF {
///     type Rec<'buf> = LogEvent<'buf>;
/// }
///
/// fn numeric_only<'a>(ev: LogEvent<'a>) -> Result<LogEvent<'a>, ParseIntError> {
///     ev.line.parse::<u32>()?;
///     Ok(ev)
/// }
///
/// fn try_stage<F, G, E>(g: G) -> G
/// where
///     F: RecFamily,
///     G: for<'buf> TryMapFn<F::Rec<'buf>, F::Rec<'buf>, E>,
///     E: std::fmt::Display,
/// {
///     g
/// }
///
/// let _ = try_stage::<LogF, _, ParseIntError>(numeric_only);
/// ```
pub trait TryMapFn<In, Out, Err>: FnMut(In) -> Result<Out, Err> {}
impl<G, In, Out, Err> TryMapFn<In, Out, Err> for G where G: FnMut(In) -> Result<Out, Err> {}

/// Assembles recorded parts into the concrete collector stack, given the
/// terminal stage. Takes `&self` so one set of parts can assemble many
/// identical chains. Stage closures must therefore be `Clone` (plain closures
/// and closures over `Clone`/`Arc` state are).
///
/// This trait is sealed: only the builder's stage types implement it. To
/// write an operator, implement [`Stage`].
pub trait Assemble<Term>: super::sealed::Sealed {
    /// The assembled collector stack.
    type Out;
    /// Build the stack around `term`.
    fn assemble(&self, term: Term) -> Self::Out;
}

/// The empty stage list, which [`chain`] and [`chain_owned`] start a builder with.
#[derive(Clone, Copy, Debug, Default)]
pub struct Root;

impl super::sealed::Sealed for Root {}

impl<T> Assemble<T> for Root {
    type Out = T;
    fn assemble(&self, term: T) -> T {
        term
    }
}

/// A recorded [`map`](ChainBuilder::map) or [`map_rec`](ChainBuilder::map_rec)
/// stage, which the builder assembles into a [`Map`].
#[derive(Clone, Debug)]
pub struct MapPart<Prev, G> {
    prev: Prev,
    f: G,
    meter: OpMeterSlot,
}

impl<Prev, G> super::sealed::Sealed for MapPart<Prev, G> {}

impl<Prev, G: Clone, Term> Assemble<Term> for MapPart<Prev, G>
where
    Prev: Assemble<Map<G, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(Map {
            f: self.f.clone(),
            next: term,
            meter: self.meter.clone(),
        })
    }
}

/// A recorded [`filter`](ChainBuilder::filter) stage, which the builder
/// assembles into a [`Filter`].
#[derive(Clone, Debug)]
pub struct FilterPart<Prev, P> {
    prev: Prev,
    p: P,
    meter: OpMeterSlot,
}

impl<Prev, P> super::sealed::Sealed for FilterPart<Prev, P> {}

impl<Prev, P: Clone, Term> Assemble<Term> for FilterPart<Prev, P>
where
    Prev: Assemble<Filter<P, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(Filter {
            p: self.p.clone(),
            next: term,
            meter: self.meter.clone(),
        })
    }
}

/// A recorded [`inspect`](ChainBuilder::inspect) stage, which the builder
/// assembles into an [`Inspect`].
#[derive(Clone, Debug)]
pub struct InspectPart<Prev, G> {
    prev: Prev,
    f: G,
}

impl<Prev, G> super::sealed::Sealed for InspectPart<Prev, G> {}

impl<Prev, G: Clone, Term> Assemble<Term> for InspectPart<Prev, G>
where
    Prev: Assemble<Inspect<G, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(Inspect {
            f: self.f.clone(),
            next: term,
        })
    }
}

/// A recorded [`try_map`](ChainBuilder::try_map) or
/// [`try_map_rec`](ChainBuilder::try_map_rec) stage, which the builder
/// assembles into a [`TryMap`].
#[derive(Clone, Debug)]
pub struct TryMapPart<Prev, G> {
    prev: Prev,
    f: G,
    policy: ErrorPolicy,
    component: Arc<str>,
    meter: OpMeterSlot,
}

impl<Prev, G> super::sealed::Sealed for TryMapPart<Prev, G> {}

impl<Prev, G: Clone, Term> Assemble<Term> for TryMapPart<Prev, G>
where
    Prev: Assemble<TryMap<G, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(TryMap {
            f: self.f.clone(),
            next: term,
            policy: self.policy,
            component: Arc::clone(&self.component),
            meter: self.meter.clone(),
            fatal: FatalSlot(None),
        })
    }
}

/// A recorded [`flat_map`](ChainBuilder::flat_map) stage, which the builder
/// assembles into a [`FlatMap`].
#[derive(Clone, Debug)]
pub struct FlatMapPart<OutF: RecFamily, Prev, G> {
    prev: Prev,
    g: G,
    meter: OpMeterSlot,
    _out: PhantomData<fn() -> OutF>,
}

impl<OutF: RecFamily, Prev, G> super::sealed::Sealed for FlatMapPart<OutF, Prev, G> {}

impl<OutF: RecFamily, Prev, G: Clone, Term> Assemble<Term> for FlatMapPart<OutF, Prev, G>
where
    Prev: Assemble<FlatMap<OutF, G, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(FlatMap {
            g: self.g.clone(),
            next: term,
            meter: self.meter.clone(),
            _out: PhantomData,
        })
    }
}

/// A recorded [`stage`](ChainBuilder::stage), which the builder assembles
/// into a [`UserStage`].
#[derive(Clone, Debug)]
pub struct StagePart<Prev, S> {
    prev: Prev,
    stage: S,
    policy: ErrorPolicy,
    component: Arc<str>,
    meter: OpMeterSlot,
}

impl<Prev, S> super::sealed::Sealed for StagePart<Prev, S> {}

impl<Prev, S: Clone, Term> Assemble<Term> for StagePart<Prev, S>
where
    Prev: Assemble<UserStage<S, Term>>,
{
    type Out = Prev::Out;
    fn assemble(&self, term: Term) -> Self::Out {
        self.prev.assemble(UserStage {
            stage: self.stage.clone(),
            next: term,
            policy: self.policy,
            component: Arc::clone(&self.component),
            meter: self.meter.clone(),
            fatal: FatalSlot(None),
        })
    }
}

#[derive(Clone, Debug)]
struct MetricsSpec {
    pipeline: String,
    component: String,
    deser: Arc<DeserMetrics>,
}

impl MetricsSpec {
    fn op_handle(&self, idx: usize, kind: &'static str) -> Arc<OperatorMetrics> {
        let labels = ComponentLabels::new(
            self.pipeline.clone(),
            format!("{}.{idx}_{kind}", self.component),
            kind,
        );
        Arc::new(OperatorMetrics::new(&labels))
    }
}

fn meter_for(metrics: &MetricsSpec, idx: usize, kind: &'static str) -> OpMeterSlot {
    OpMeterSlot(OpMeter::new(Some(metrics.op_handle(idx, kind))))
}

/// Fluent builder for one pipeline's operator chain. `DF` is the
/// deserializer's record family; `CurF` the family at the current end of
/// the chain (changed by `map_rec` and `flat_map`, and by `map` for owned
/// payloads).
#[derive(Clone, Debug)]
pub struct ChainBuilder<DF: RecFamily, CurF: RecFamily, D, P> {
    deser: D,
    parts: P,
    deser_policy: ErrorPolicy,
    metrics: MetricsSpec,
    stage_idx: usize,
    _fam: PhantomData<fn() -> (DF, CurF)>,
}

/// Start a chain from a deserializer producing family `F`, with framework
/// metrics for every stage under the `pipeline` and `component` labels.
///
/// Inside a chain factory, `pipeline` is [`ChainCtx::pipeline`]. Each stage is
/// labeled `<component>.<idx>_<kind>`. The deserializer stage is labeled
/// `<component>.deserializer` with the deserializer's
/// [`component_type`](Deserializer::component_type), and the deserializer
/// receives a `Meter` under the same labels through
/// [`attach_metrics`](Deserializer::attach_metrics).
///
/// # Examples
///
/// Inside a chain factory, label the chain with the pipeline's name:
///
/// ```
/// # use spate_core::deser::BytesPassthrough;
/// # use spate_core::ops::chain;
/// # use spate_core::pipeline::ChainCtx;
/// # fn wire(ctx: ChainCtx) {
/// let orders = chain(BytesPassthrough, &ctx.pipeline, "orders")
///     .filter(|payload: &Vec<u8>| !payload.is_empty());
/// # let _ = orders;
/// # }
/// ```
///
/// [`ChainCtx::pipeline`]: crate::pipeline::ChainCtx::pipeline
pub fn chain<F: RecFamily, D: Deserializer<F>>(
    mut deser: D,
    pipeline: impl Into<String>,
    component: impl Into<String>,
) -> ChainBuilder<F, F, D, Root> {
    let pipeline = pipeline.into();
    let component = component.into();
    let deser_component = format!("{component}.deserializer");
    let component_type = deser.component_type().to_owned();
    let meter = Meter::for_component(
        &component_type,
        MetricRole::Deser,
        pipeline.clone(),
        deser_component.clone(),
    );
    deser.attach_metrics(DeserMetricsCtx::new(meter));
    let deser_labels = ComponentLabels::new(pipeline.clone(), deser_component, component_type);
    ChainBuilder {
        deser,
        parts: Root,
        deser_policy: ErrorPolicy::Skip,
        metrics: MetricsSpec {
            pipeline,
            component,
            deser: Arc::new(DeserMetrics::new(&deser_labels)),
        },
        stage_idx: 0,
        _fam: PhantomData,
    }
}

/// Start a chain from a deserializer producing owned records `T`, labeled as
/// [`chain`] labels it.
///
/// # Examples
///
/// The turbofish names the record type, which a closure later in the chain
/// takes by value:
///
/// ```
/// # use spate_core::deser::BytesPassthrough;
/// # use spate_core::ops::chain_owned;
/// # use spate_core::pipeline::ChainCtx;
/// # fn wire(ctx: ChainCtx) {
/// let words = chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "words")
///     .map(|word: Vec<u8>| word.to_ascii_uppercase());
/// # let _ = words;
/// # }
/// ```
pub fn chain_owned<T, D>(
    deser: D,
    pipeline: impl Into<String>,
    component: impl Into<String>,
) -> ChainBuilder<Owned<T>, Owned<T>, D, Root>
where
    T: Send + 'static,
    D: Deserializer<Owned<T>>,
{
    chain(deser, pipeline, component)
}

impl<DF: RecFamily, CurF: RecFamily, D, P> ChainBuilder<DF, CurF, D, P> {
    /// Error policy for the deserializer stage (default: `Skip`).
    #[must_use]
    pub fn with_deser_error_policy(mut self, policy: ErrorPolicy) -> Self {
        self.deser_policy = policy;
        self
    }

    /// Appends one metered stage: `part` gets the parts so far, the stage's
    /// meter and its index.
    fn with_part<NF: RecFamily, Q>(
        self,
        kind: &'static str,
        part: impl FnOnce(P, OpMeterSlot, usize) -> Q,
    ) -> ChainBuilder<DF, NF, D, Q> {
        let Self {
            deser,
            parts,
            deser_policy,
            metrics,
            stage_idx,
            _fam,
        } = self;
        let meter = meter_for(&metrics, stage_idx, kind);
        ChainBuilder {
            deser,
            parts: part(parts, meter, stage_idx),
            deser_policy,
            metrics,
            stage_idx: stage_idx + 1,
            _fam: PhantomData,
        }
    }

    /// Add a user [`Stage`] with its own [`ErrorPolicy`], which applies to
    /// the errors it reports through
    /// [`StageOutput::error`](super::StageOutput::error).
    #[must_use]
    pub fn stage<S>(
        self,
        stage: S,
        policy: ErrorPolicy,
    ) -> ChainBuilder<DF, S::Out, D, StagePart<P, S>>
    where
        S: Stage<In = CurF>,
    {
        self.with_part(S::COMPONENT_TYPE, |prev, meter, idx| StagePart {
            prev,
            stage,
            policy,
            component: Arc::from(format!("{}_{idx}", S::COMPONENT_TYPE)),
            meter,
        })
    }

    /// Transform each record into family `NF`. For borrowing families pass
    /// a `fn` item (see [the module docs](crate::ops)); for owned payloads
    /// [`ChainBuilder::map`] is more ergonomic.
    #[must_use]
    pub fn map_rec<NF, G>(self, f: G) -> ChainBuilder<DF, NF, D, MapPart<P, G>>
    where
        NF: RecFamily,
        G: for<'buf> MapFn<CurF::Rec<'buf>, NF::Rec<'buf>>,
    {
        self.with_part("map", |prev, meter, _| MapPart { prev, f, meter })
    }

    /// Fallibly transform each record into family `NF` with a per-stage
    /// [`ErrorPolicy`]. For borrowing families pass a `fn` item.
    ///
    /// The stage logs the error's text for a skipped record and uses it as
    /// the pipeline's failure reason, so `f` keeps the record's content out
    /// of it.
    #[must_use]
    pub fn try_map_rec<NF, G, E>(
        self,
        f: G,
        policy: ErrorPolicy,
    ) -> ChainBuilder<DF, NF, D, TryMapPart<P, G>>
    where
        NF: RecFamily,
        G: for<'buf> TryMapFn<CurF::Rec<'buf>, NF::Rec<'buf>, E>,
        E: std::fmt::Display,
    {
        self.with_part("try_map", |prev, meter, idx| TryMapPart {
            prev,
            f,
            policy,
            component: Arc::from(format!("try_map_{idx}")),
            meter,
        })
    }

    /// Keep only records whose payload satisfies the predicate.
    #[must_use]
    pub fn filter<Pr>(self, p: Pr) -> ChainBuilder<DF, CurF, D, FilterPart<P, Pr>>
    where
        Pr: for<'buf> FnMut(&CurF::Rec<'buf>) -> bool,
    {
        self.with_part("filter", |prev, meter, _| FilterPart { prev, p, meter })
    }

    /// Observe each record's payload without transforming it.
    #[must_use]
    pub fn inspect<G>(self, f: G) -> ChainBuilder<DF, CurF, D, InspectPart<P, G>>
    where
        G: for<'buf> FnMut(&CurF::Rec<'buf>),
    {
        let Self {
            deser,
            parts,
            deser_policy,
            metrics,
            stage_idx,
            _fam,
        } = self;
        ChainBuilder {
            deser,
            parts: InspectPart { prev: parts, f },
            deser_policy,
            metrics,
            stage_idx: stage_idx + 1,
            _fam: PhantomData,
        }
    }

    /// Expand each record into 0..N records of family `OutF` through a
    /// stack-borrowed [`Emitter`].
    #[must_use]
    pub fn flat_map<OutF, G>(self, g: G) -> ChainBuilder<DF, OutF, D, FlatMapPart<OutF, P, G>>
    where
        OutF: RecFamily,
        G: for<'buf> FnMut(CurF::Rec<'buf>, &mut Emitter<'_, OutF>),
    {
        self.with_part("flat_map", |prev, meter, _| FlatMapPart {
            prev,
            g,
            meter,
            _out: PhantomData,
        })
    }

    /// Terminate the chain into a sink. Records are routed by `router`,
    /// encoded by `encoder` on the pipeline thread, and handed to the sink
    /// workers through `queues`. `router` may be any meta-only
    /// [`ShardRouter`](crate::sink::ShardRouter) (bridged automatically,
    /// [`KeyHashRouter`](crate::sink::KeyHashRouter) being the default
    /// choice) or a record-aware
    /// [`RecordRouter`](crate::sink::RecordRouter).
    #[must_use]
    pub fn sink<E, R>(
        self,
        encoder: E,
        router: R,
        cfg: ChunkConfig,
        queues: ShardQueues,
        budget: Arc<InflightBudget>,
    ) -> SinkedChain<DF, CurF, D, P, E, R> {
        let handoff_meter = meter_for(&self.metrics, self.stage_idx, "sink_handoff");
        SinkedChain {
            builder: self,
            encoder,
            router,
            cfg,
            queues,
            budget,
            handoff_meter,
        }
    }

    /// Terminate the chain into a **split sink**. Each record is routed
    /// among several typed sink branches (each its own
    /// table/schema/encoder), to as many of them as the routing closure
    /// emits it to. The branches are declared with [`SplitBuilder::add`] and
    /// dispatched by the closure passed to [`SplitBuilder::route`]. Each
    /// branch's chunking comes from its own
    /// [`SplitTarget`](crate::ops::SplitTarget) (resolved from that sink's
    /// per-name YAML `chunk:` block, or `SinkOptions::with_chunk`, or the
    /// default), so a split tunes each destination independently. `unmatched` is the policy for a record that
    /// reaches no branch. [`ErrorPolicy::Fail`] (the operator default) stops
    /// the pipeline; [`ErrorPolicy::Skip`] drops it and counts
    /// `spate_operator_records_dropped_total{reason="unrouted"}`.
    #[must_use]
    pub fn split(self, unmatched: ErrorPolicy) -> SplitBuilder<DF, CurF, D, P> {
        SplitBuilder {
            builder: self,
            unmatched,
            branches: Vec::new(),
            next_idx: 0,
        }
    }
}

/// Closure-friendly transforms for chains whose current records are owned.
impl<DF: RecFamily, T: Send + 'static, D, P> ChainBuilder<DF, Owned<T>, D, P> {
    /// Transform each record's payload. Bare closures infer; the output
    /// type may differ (the chain's family becomes `Owned<U>`).
    #[must_use]
    pub fn map<U, G>(self, f: G) -> ChainBuilder<DF, Owned<U>, D, MapPart<P, G>>
    where
        U: Send + 'static,
        G: FnMut(T) -> U,
    {
        self.with_part("map", |prev, meter, _| MapPart { prev, f, meter })
    }

    /// Fallibly transform each record's payload with a per-stage
    /// [`ErrorPolicy`].
    ///
    /// The stage logs the error's text for a skipped record and uses it as
    /// the pipeline's failure reason, so `f` keeps the record's content out
    /// of it.
    #[must_use]
    pub fn try_map<U, G, E>(
        self,
        f: G,
        policy: ErrorPolicy,
    ) -> ChainBuilder<DF, Owned<U>, D, TryMapPart<P, G>>
    where
        U: Send + 'static,
        G: FnMut(T) -> Result<U, E>,
        E: std::fmt::Display,
    {
        self.with_part("try_map", |prev, meter, idx| TryMapPart {
            prev,
            f,
            policy,
            component: Arc::from(format!("try_map_{idx}")),
            meter,
        })
    }
}

/// A fully specified chain, ready to build, or to stamp out one instance per
/// pipeline thread via [`SinkedChain::build_factory`].
#[derive(Clone, Debug)]
pub struct SinkedChain<DF: RecFamily, CurF: RecFamily, D, P, E, R> {
    builder: ChainBuilder<DF, CurF, D, P>,
    encoder: E,
    router: R,
    cfg: ChunkConfig,
    queues: ShardQueues,
    budget: Arc<InflightBudget>,
    handoff_meter: OpMeterSlot,
}

impl<DF, CurF, D, P, E, R> SinkedChain<DF, CurF, D, P, E, R>
where
    DF: RecFamily,
    CurF: RecFamily,
    D: Deserializer<DF> + 'static,
    P: Assemble<SinkHandoff<CurF, E, R>>,
    P::Out: for<'buf> Collector<<DF as RecFamily>::Rec<'buf>> + StageLifecycle + Send + 'static,
    E: ChunkEncoder<CurF> + Clone + 'static,
    R: RecordRouter<CurF> + Send + 'static,
{
    /// Build one chain instance. Consumes the specification; the deserializer
    /// and router need no `Clone`, but the encoder does. The terminal stage
    /// mints one encoder per shard (columnar encoders hold per-block state
    /// that cannot be shared), and every in-tree encoder is `Clone`.
    #[must_use]
    pub fn build(self) -> Box<dyn RunnableChain> {
        let SinkedChain {
            builder,
            encoder,
            router,
            cfg,
            queues,
            budget,
            handoff_meter,
        } = self;
        let term = SinkHandoff::new(
            encoder,
            router,
            queues,
            budget,
            cfg,
            handoff_meter,
            Arc::from("sink_handoff"),
        );
        let ops = builder.parts.assemble(term);
        Box::new(TypedChain::<DF, D, _>::new(
            builder.deser,
            ops,
            builder.deser_policy,
            Arc::clone(&builder.metrics.deser),
        ))
    }

    /// Turn the specification into a factory producing one identical chain
    /// per pipeline thread.
    #[must_use]
    pub fn build_factory(self) -> ChainFactory<DF, CurF, D, P, E, R>
    where
        D: Clone,
        E: Clone,
        R: Clone,
    {
        ChainFactory { spec: self }
    }
}

/// Stamps out identical chains, one per pipeline thread. `Send + Sync`
/// when the deserializer, stage closures, encoder, and router are.
#[derive(Clone, Debug)]
pub struct ChainFactory<DF: RecFamily, CurF: RecFamily, D, P, E, R> {
    spec: SinkedChain<DF, CurF, D, P, E, R>,
}

impl<DF, CurF, D, P, E, R> ChainFactory<DF, CurF, D, P, E, R>
where
    DF: RecFamily,
    CurF: RecFamily,
    D: Deserializer<DF> + Clone + 'static,
    P: Assemble<SinkHandoff<CurF, E, R>>,
    P::Out: for<'buf> Collector<<DF as RecFamily>::Rec<'buf>> + StageLifecycle + Send + 'static,
    E: ChunkEncoder<CurF> + Clone + 'static,
    R: RecordRouter<CurF> + Clone + Send + 'static,
{
    /// Build one more identical chain.
    #[must_use]
    pub fn make(&self) -> Box<dyn RunnableChain> {
        let spec = &self.spec;
        let term = SinkHandoff::new(
            spec.encoder.clone(),
            spec.router.clone(),
            spec.queues.clone(),
            Arc::clone(&spec.budget),
            spec.cfg,
            spec.handoff_meter.clone(),
            Arc::from("sink_handoff"),
        );
        let ops = spec.builder.parts.assemble(term);
        Box::new(TypedChain::<DF, D, _>::new(
            spec.builder.deser.clone(),
            ops,
            spec.builder.deser_policy,
            Arc::clone(&spec.builder.metrics.deser),
        ))
    }
}

/// Accumulates split-sink branches before the routing closure is supplied.
/// Built by [`ChainBuilder::split`]; each [`add`](Self::add) declares one
/// destination and hands back a typed handle, then [`route`](Self::route)
/// takes the closure that dispatches to them.
pub struct SplitBuilder<DF: RecFamily, CurF: RecFamily, D, P> {
    builder: ChainBuilder<DF, CurF, D, P>,
    unmatched: ErrorPolicy,
    branches: Vec<Box<dyn ErasedBranch>>,
    next_idx: usize,
}

impl<DF: RecFamily, CurF: RecFamily, D, P> std::fmt::Debug for SplitBuilder<DF, CurF, D, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitBuilder")
            .field("branches", &self.branches.len())
            .field("unmatched", &self.unmatched)
            .finish_non_exhaustive()
    }
}

impl<DF: RecFamily, CurF: RecFamily, D, P> SplitBuilder<DF, CurF, D, P> {
    /// Declare one destination branch of family `F` and return its typed,
    /// `Copy` [`SplitBranch<F>`] handle. `sink` comes from
    /// [`ChainCtx::sink`](crate::pipeline::ChainCtx::sink); `encoder`/`router`
    /// are that table's, exactly as for [`ChainBuilder::sink`]. The declaration
    /// order fixes the handle indices; call once per destination, then
    /// [`route`](Self::route).
    #[must_use = "a dropped SplitBranch<F> handle leaves its branch permanently unreachable"]
    pub fn add<F, E, R>(&mut self, encoder: E, router: R, sink: SplitTarget) -> SplitBranch<F>
    where
        F: RecFamily + 'static,
        E: ChunkEncoder<F> + Clone + Send + 'static,
        R: RecordRouter<F> + 'static,
    {
        let idx = self.next_idx;
        self.next_idx += 1;
        // Per-branch operator meter, labeled by the sink name so each branch's
        // `spate_operator_*` series is distinct.
        let m = &self.builder.metrics;
        let labels = ComponentLabels::new(
            m.pipeline.clone(),
            format!("{}.sink.{}", m.component, sink.name),
            "sink_handoff",
        );
        let meter = OpMeterSlot(OpMeter::new(Some(Arc::new(OperatorMetrics::new(&labels)))));
        let component: Arc<str> = Arc::from(format!("sink.{}", sink.name));
        let branch = new_branch::<F, E, R>(
            encoder,
            router,
            sink.queues,
            sink.budget,
            sink.chunk,
            meter,
            component,
        );
        self.branches.push(branch);
        SplitBranch::new(idx)
    }

    /// Supply the routing closure (classify + extract per record in one
    /// `match`) and finish the split. The closure emits each record with one
    /// [`SplitEmitter::emit`] call per branch it belongs in, usually one;
    /// emitting to none invokes the `unmatched` policy from
    /// [`ChainBuilder::split`].
    #[must_use]
    pub fn route<G>(self, route: G) -> RoutedSplit<DF, CurF, D, P, G>
    where
        G: for<'buf> FnMut(CurF::Rec<'buf>, &mut SplitEmitter<'_>) + Send + 'static,
    {
        let handoff_meter = meter_for(&self.builder.metrics, self.builder.stage_idx, "split");
        RoutedSplit {
            builder: self.builder,
            unmatched: self.unmatched,
            branches: self.branches,
            route,
            handoff_meter,
        }
    }
}

/// A split-terminated chain, ready to [`build`](Self::build). Not `Clone`; the
/// branches are built once. Stamp identical per-thread chains by re-running
/// the `chains` factory closure (as the pipeline builder does).
pub struct RoutedSplit<DF: RecFamily, CurF: RecFamily, D, P, G> {
    builder: ChainBuilder<DF, CurF, D, P>,
    unmatched: ErrorPolicy,
    branches: Vec<Box<dyn ErasedBranch>>,
    route: G,
    handoff_meter: OpMeterSlot,
}

impl<DF: RecFamily, CurF: RecFamily, D, P, G> std::fmt::Debug for RoutedSplit<DF, CurF, D, P, G> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedSplit")
            .field("branches", &self.branches.len())
            .field("unmatched", &self.unmatched)
            .finish_non_exhaustive()
    }
}

impl<DF, CurF, D, P, G> RoutedSplit<DF, CurF, D, P, G>
where
    DF: RecFamily,
    CurF: RecFamily,
    D: Deserializer<DF> + 'static,
    G: for<'buf> FnMut(CurF::Rec<'buf>, &mut SplitEmitter<'_>) + Send + 'static,
    P: Assemble<SplitTerminal<CurF, G>>,
    P::Out: for<'buf> Collector<<DF as RecFamily>::Rec<'buf>> + StageLifecycle + Send + 'static,
{
    /// Build one chain instance whose terminal is the split sink.
    #[must_use]
    pub fn build(self) -> Box<dyn RunnableChain> {
        let RoutedSplit {
            builder,
            unmatched,
            branches,
            route,
            handoff_meter,
        } = self;
        let term = SplitTerminal::new(
            route,
            branches,
            unmatched,
            handoff_meter,
            Arc::from("split"),
        );
        let ops = builder.parts.assemble(term);
        Box::new(TypedChain::<DF, D, _>::new(
            builder.deser,
            ops,
            builder.deser_policy,
            Arc::clone(&builder.metrics.deser),
        ))
    }
}
