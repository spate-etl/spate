//! [`Meter`], the public instrumentation scope for connector- and
//! user-owned metric families.
//!
//! A `Meter` is bound to one component's three standard labels
//! (`pipeline`, `component`, `component_type`) and a **namespace**. It mints
//! `Counter`/`Gauge`/`Histogram` handles that carry those labels
//! automatically and whose names are auto-prefixed `spate_<namespace>_`, so a
//! connector's or pipeline author's own series sit under the same `spate_`
//! umbrella as the framework's and join cleanly in a query.
//!
//! You declare each metric with [`metric!`](crate::metric): its **local name**
//! (`"schema_fetches_total"`, not `"spate_kafka_schema_fetches_total"`), its
//! labels and its description. The `Meter` adds the umbrella and namespace for
//! you, and `/metrics` shows the description. Operators get one greppable
//! `spate_` root, and there is no way to typo the prefix or collide with a
//! framework metric.
//!
//! The framework's own stages don't use `Meter`; they resolve fixed handle
//! structs ([`SourceMetrics`](super::SourceMetrics) and friends) directly.
//! `Meter` is the seam for metrics the framework can't measure from the
//! outside, such as a connector statistic or a pipeline author's business
//! counter.
//!
//! # Namespaces
//!
//! - [`Meter::new`] uses the `custom` namespace → `spate_custom_*`. This is the
//!   bucket for pipeline-author metrics.
//! - [`Meter::with_namespace`] moves a scope to a segment a connector owns
//!   (`"kafka"` → `spate_kafka_*`). The runtime keeps a connector's roles
//!   apart when it injects a component's `Meter`, under `spate_kafka_source_*`,
//!   `spate_kafka_sink_*` and `spate_kafka_feed_*`, and a chain hands its
//!   deserializer one under `spate_<component_type>_deser_*`. The role is
//!   derived from the wiring position, not set by hand.
//!
//! The namespace is validated once, when it is set. It must be a lowercase
//! `[a-z][a-z0-9_]*` segment, and its first `_` segment must not be one of
//! the framework's reserved stage roots (`source`, `sink`, …), so a custom
//! family never lands inside the framework's taxonomy.
//!
//! A `Meter` an author builds ([`Meter::new`], [`Meter::with_namespace`])
//! holds no role segment (`source`, `sink`, `feed`, `deser`) anywhere in its
//! namespace or in a local name. The runtime spells a component's families
//! `spate_<component_type>_<role>_*`, so an author's name holding a role could
//! spell one of them, and its counter would sum into that component's series.
//!
//! # Where a `Meter` comes from
//!
//! - **Pipeline authors** get one from the chain factory's
//!   [`ChainCtx::meter`](crate::pipeline::ChainCtx::meter) (the `custom`
//!   namespace) and close the resolved handle over an operator closure
//!   (`.inspect` / `.map`).
//! - **A source, sink or feed backend** receives one from the runtime, scoped
//!   by its role. **A deserializer** receives one when a chain starts from it
//!   ([`chain`](crate::ops::chain)).
//! - **Standalone** (a tool, a test, an example) constructs one with
//!   [`Meter::new`], then [`Meter::with_namespace`] for a connector segment.
//! - **A test outside this crate** that asserts a component's families takes
//!   the runtime's role-scoped `Meter` from `Meter::runtime_scope`, behind the
//!   `testing` feature.
//!
//! # Hot-path discipline
//!
//! Resolve every handle **once, at build time**, and touch only the resolved
//! `Counter`/`Gauge`/`Histogram` on the per-record path. The framework's own
//! handles follow the same rule, and [the metrics reference] states it for
//! the taxonomy as a whole. The `Meter::counter` / `gauge` / `histogram`
//! calls belong in construction, not the record loop.
//!
//! [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics

use super::MetricsError;
use super::family::{
    CounterFamily, GaugeFamily, HistogramFamily, LabelSet, Scopes, check_local_name,
};
use super::labels::{
    ComponentLabels, NamespaceRejection, OwnedGauge, classify_namespace, first_segment,
    label_pairs, role_segment, validate_namespace,
};
use super::ownership::{SeriesClaim, gauge_key, note_shadowed};
use metrics::{Counter, Gauge, Histogram, SharedString};

// Declares each role with its segment once, and builds `MetricRole::SEGMENTS`
// from the same entries.
macro_rules! metric_roles {
    (
        $(#[$enum_doc:meta])*
        roles { $( $(#[$role_doc:meta])* $role:ident => $segment:literal, )+ }
    ) => {
        $(#[$enum_doc])*
        // `pub` for the `testing` re-export, and unreachable from outside the
        // crate without it.
        #[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum MetricRole {
            $( $(#[$role_doc])* $role, )+
        }

        impl MetricRole {
            /// Every role's segment, in declaration order.
            pub(crate) const SEGMENTS: &'static [&'static str] = &[$($segment),+];

            fn segment(self) -> &'static str {
                match self {
                    $( MetricRole::$role => $segment, )+
                }
            }
        }
    };
}

metric_roles! {
    /// The part a component plays in the pipeline, appended to its namespace so
    /// a connector that plays several roles keeps its families apart
    /// (`spate_kafka_source_*`, `spate_kafka_sink_*`, `spate_kafka_feed_*`).
    /// The framework derives it from the wiring position when it builds a
    /// component's [`Meter`], so shipped connector code never names a role. A
    /// test names one to build that `Meter` with `Meter::runtime_scope`.
    roles {
        /// A source.
        Source => "source",
        /// A sink's shard writer.
        Sink => "sink",
        /// A feed backend.
        Feed => "feed",
        /// A chain's deserializer.
        Deser => "deser",
    }
}

/// An instrumentation scope: one component's three standard labels plus an
/// `spate_<namespace>_` name prefix applied to every metric it mints.
///
/// Cheap to clone. The counters, gauges and histograms it mints are the
/// `metrics` facade's own `Arc`-backed handles, safe to clone across pipeline
/// threads, and every clone feeds the same series. A [`ClaimedGauge`] is the
/// exception: it holds its series' claim and is not `Clone`.
///
/// ```
/// use spate_core::metrics::Meter;
/// use spate_core::{metric, metric_label};
///
/// metric_label! {
///     /// The sales region.
///     struct Region: "region";
/// }
/// metric! {
///     /// Orders that the enricher completed.
///     ORDERS_ENRICHED_TOTAL: CounterFamily<Region> = "orders_enriched_total";
/// }
///
/// // Build-time: resolve the handle once. The declaration holds the LOCAL name.
/// // The Meter prepends `spate_custom_`, so this registers
/// // `spate_custom_orders_enriched_total`.
/// let meter = Meter::new("orders", "enrich", "map");
/// let enriched = meter.counter(&ORDERS_ENRICHED_TOTAL, Region::new("eu"));
///
/// // Hot path: touch only the handle, count per batch.
/// enriched.increment(512);
/// ```
#[derive(Clone, Debug)]
pub struct Meter {
    labels: ComponentLabels,
    /// The full `spate_<namespace>_` prefix prepended to every metric name.
    prefix: String,
    /// Who named the prefix, which decides the local names it refuses.
    scope: Scope,
    /// The role that a declared metric's scopes have to list. Only
    /// `Meter::runtime_scope` sets it. A deserializer that wraps another can
    /// report a type of its own, and its pipeline has to start.
    checked: Option<MetricRole>,
}

/// Who named a [`Meter`]'s prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    /// [`Meter::new`] or [`Meter::with_namespace`]. Its names hold no role
    /// segment, so none can spell a family the runtime scopes by role.
    Author,
    /// [`Meter::for_component`]. Its prefix already ends in the role.
    Runtime,
}

impl Meter {
    /// A scope for **pipeline-author custom metrics**. Names land under the
    /// `spate_custom_` bucket. `component` is the instance id (e.g. `enrich`);
    /// `component_type` the implementation label. Reuse the `pipeline` /
    /// `component` values the framework was given so your series join against
    /// its.
    pub fn new(
        pipeline: impl Into<SharedString>,
        component: impl Into<SharedString>,
        component_type: impl Into<SharedString>,
    ) -> Self {
        Meter {
            labels: ComponentLabels::new(pipeline, component, component_type),
            prefix: namespace_prefix(super::names::CUSTOM_NAMESPACE),
            scope: Scope::Author,
            checked: None,
        }
    }

    /// This scope moved under a specific `spate_<namespace>_` bucket, for a
    /// connector that owns a segment (e.g. `"kafka"` → `spate_kafka_*`),
    /// keeping its labels. The namespace replaces the whole prefix, including
    /// the role segment of a `Meter` the runtime hands a component.
    ///
    /// ```
    /// use spate_core::metrics::Meter;
    ///
    /// let meter = Meter::new("orders", "src", "kafka").with_namespace("kafka");
    /// ```
    ///
    /// The returned scope is an author's: every local name it resolves is
    /// refused if it holds a role segment, at any position.
    ///
    /// # Panics
    ///
    /// Panics if `namespace` is empty, is not a lowercase `[a-z][a-z0-9_]*`
    /// segment, is or begins with one of the framework's reserved stage roots
    /// (`source`, `sink`, …), or holds a role segment in
    /// [`ROLE_SEGMENTS`](super::names::ROLE_SEGMENTS) at any position
    /// (`kafka_feed`). This is a construction-time wiring check.
    #[must_use]
    pub fn with_namespace(mut self, namespace: &str) -> Self {
        self.prefix = namespace_prefix(namespace);
        self.scope = Scope::Author;
        self.checked = None;
        self
    }

    /// The scope the framework hands a component (a `Source`, a sink
    /// `ShardWriter`, a `Feed` backend or a chain's `Deserializer`). The
    /// namespace is the component's `component_type`, and `role` (derived from
    /// the wiring position) is appended, giving
    /// `spate_<component_type>_<role>_*`. The `component_type` is also the
    /// standard `component_type` label, so a family joins the component's stage
    /// metrics.
    ///
    /// Returns `None` (rather than panicking, unlike [`Meter::with_namespace`])
    /// when `component_type` cannot scope a family:
    ///
    /// - a **reserved root** (such as `"source"` or `"sink"`) or the
    ///   **`custom`** author bucket. A silent opt-out: the component gets no
    ///   custom `Meter`, and its stage metrics are unaffected. `custom` is
    ///   reserved for pipeline-author metrics ([`Meter::new`]), so a
    ///   component's families never share that bucket.
    /// - a string that **begins with a reserved root** (`"queue_reader"`). The
    ///   same `None`, logged at `warn` with the root it begins with, because
    ///   such a name is a plausible choice whose families would otherwise stop
    ///   without a word.
    /// - a **malformed** string (not a `[a-z][a-z0-9_]*` segment). The same
    ///   `None`, but logged at `warn`. A `component_type` that is a legal label
    ///   yet an illegal metric-name segment (e.g. `"clickhouse-v2"`) is almost
    ///   always a wiring mistake that would otherwise drop the component's
    ///   families silently while its framework stage metrics keep emitting.
    pub(crate) fn for_component(
        component_type: &str,
        role: MetricRole,
        pipeline: impl Into<SharedString>,
        component: impl Into<SharedString>,
    ) -> Option<Meter> {
        // The `custom` author bucket is off-limits to component scoping, so a
        // component's families never share the `spate_custom_` space with a
        // pipeline author's. A silent opt-out, like a reserved root.
        if component_type == super::names::CUSTOM_NAMESPACE {
            return None;
        }
        match classify_namespace(component_type) {
            Ok(()) => Some(Meter {
                labels: ComponentLabels::new(pipeline, component, component_type.to_string()),
                prefix: format!(
                    "{}{component_type}_{}_",
                    super::names::PREFIX,
                    role.segment()
                ),
                scope: Scope::Runtime,
                checked: None,
            }),
            // A reserved root opts out: no `Meter`, and the component's stage
            // metrics stay intact.
            Err(NamespaceRejection::Reserved) => None,
            // A plausible name that happens to begin with a root. Say so, since
            // its families stop while its stage metrics keep emitting.
            Err(NamespaceRejection::ReservedLead) => {
                let root = first_segment(component_type);
                tracing::warn!(
                    component_type,
                    role = role.segment(),
                    "component `component_type` begins with the reserved framework \
                     root `{root}`, so this component's custom Meter families are \
                     disabled (its framework stage metrics are unaffected); a \
                     `component_type` whose first segment is not a reserved root \
                     enables them"
                );
                None
            }
            // Empty/malformed is a wiring mistake. Surface it rather than drop
            // the component's families silently.
            Err(reason) => {
                tracing::warn!(
                    component_type,
                    role = role.segment(),
                    reason = reason.reason(),
                    "component `component_type` is unusable as a metric namespace, \
                     so this component's custom Meter families are disabled (its \
                     framework stage metrics are unaffected); use a lowercase \
                     [a-z][a-z0-9_]* segment to enable them"
                );
                None
            }
        }
    }

    /// The scope the runtime hands a component, for a test outside this crate
    /// that asserts the component's families under the names production
    /// emits. It returns what `for_component` returns, `None` included.
    ///
    /// The `Meter` also panics on a metric whose declaration lists other scopes
    /// than this one. A `Meter` from the runtime registers such a metric.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub fn runtime_scope(
        component_type: &str,
        role: MetricRole,
        pipeline: impl Into<SharedString>,
        component: impl Into<SharedString>,
    ) -> Option<Meter> {
        let meter = Self::for_component(component_type, role, pipeline, component)?;
        Some(Meter {
            checked: Some(role),
            ..meter
        })
    }

    /// Fully-qualify a local metric name under this scope's `spate_<namespace>_`
    /// prefix.
    fn qualify(&self, name: &str) -> SharedString {
        check_local_name(name);
        // An author's namespace never holds a role, so a role later in the
        // local name is the one way left for its names to spell a family of a
        // component whose `component_type` has several segments.
        if let (Scope::Author, Some(segment)) = (self.scope, role_segment(name)) {
            panic!(
                "metric local name `{name}` must not hold the role segment \
                 `{segment}` under a namespace an author names; the runtime \
                 reserves {:?} to scope a component's families by role",
                super::names::ROLE_SEGMENTS
            );
        }
        format!("{}{name}", self.prefix).into()
    }

    /// [`qualify`](Self::qualify) for a declared metric, which a `Meter` from
    /// `Meter::runtime_scope` also holds to its declared `scopes`.
    fn qualify_declared(&self, name: &str, scopes: Scopes) -> SharedString {
        if let Some(role) = self.checked {
            let own = (self.labels.component_type.as_ref(), role.segment());
            assert!(
                scopes.is_empty() || scopes.contains(&own),
                "metric `{name}` is declared for the scopes {scopes:?}, and this `Meter` \
                 has the scope {own:?}; add it to the `in` line of the declaration"
            );
        }
        self.qualify(name)
    }

    /// Describe the counter `family` and resolve its series for `labels`.
    /// Build-time only.
    ///
    /// The series is named `spate_<namespace>_` and the local name. It carries
    /// the three standard labels, then `labels`. A family with no labels takes
    /// `()`.
    ///
    /// Declare the family with [`metric!`](crate::metric), and name it by
    /// [the naming rules](https://spate.kainth.dev/docs/user/extending/instrumenting-connectors#contracts).
    /// Put the identity of an instance, such as a topic or a shard, in a label.
    ///
    /// # Panics
    ///
    /// Panics if two labels of the family have one key, or if a label has the
    /// key of a standard one. On a `Meter` an author built ([`Meter::new`],
    /// [`Meter::with_namespace`]), it also panics if a `_`-separated segment of
    /// the name is in [`ROLE_SEGMENTS`](super::names::ROLE_SEGMENTS) (`source`,
    /// `sink`, `feed`, `deser`). [`metric!`](crate::metric) refuses every other
    /// bad name at compile time.
    pub fn counter<L: LabelSet>(&self, family: &CounterFamily<L>, labels: L) -> Counter {
        self.labels.described_counter(
            self.qualify_declared(family.name, family.scopes),
            family.help,
            &label_pairs(labels),
        )
    }

    /// Describe the gauge `family` and resolve its series for `labels`, as
    /// [`counter`](Self::counter) does. Build-time only.
    ///
    /// The gauge holds no claim on its series, so a second handle on the same
    /// series writes over it. Take [`try_claim_gauge`](Self::try_claim_gauge)
    /// or [`claim_gauge_or_shadow`](Self::claim_gauge_or_shadow) when another
    /// live instance could resolve the same series.
    ///
    /// # Panics
    ///
    /// As [`counter`](Self::counter).
    pub fn gauge<L: LabelSet>(&self, family: &GaugeFamily<L>, labels: L) -> Gauge {
        self.labels.described_gauge(
            self.qualify_declared(family.name, family.scopes),
            family.help,
            &label_pairs(labels),
        )
    }

    /// Resolve a gauge under this scope and claim its series for as long as
    /// the returned [`ClaimedGauge`] lives, or fail because another live
    /// owner holds it. Build-time only.
    ///
    /// Use it where the caller can return the error and refuse to build.
    /// Where it cannot, such as an `attach_metrics` hook, take
    /// [`claim_gauge_or_shadow`](Self::claim_gauge_or_shadow). Claim a gauge
    /// from something built once per pipeline: a `Meter` minted per pipeline
    /// thread repeats its labels on every thread, so the second thread's claim
    /// fails.
    ///
    /// The series is the qualified name with the three standard labels and
    /// `labels`, whatever the order of `labels`.
    ///
    /// ```
    /// use spate_core::metrics::Meter;
    ///
    /// spate_core::metric! {
    ///     /// Entries in the table.
    ///     ENTRIES: GaugeFamily<()> = "entries";
    /// }
    ///
    /// let meter = Meter::new("orders", "doc_claimed_table", "ip").with_namespace("lookup");
    /// let entries = meter.try_claim_gauge(&ENTRIES, ())?;
    /// entries.set(1_024.0);
    ///
    /// // A second claim on the series is refused while `entries` lives.
    /// assert!(meter.try_claim_gauge(&ENTRIES, ()).is_err());
    /// drop(entries);
    /// assert!(meter.try_claim_gauge(&ENTRIES, ()).is_ok());
    /// # Ok::<(), spate_core::metrics::MetricsError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// [`MetricsError::DuplicateSeries`] when another live claim holds the
    /// series.
    ///
    /// # Panics
    ///
    /// As [`counter`](Self::counter).
    pub fn try_claim_gauge<L: LabelSet>(
        &self,
        family: &GaugeFamily<L>,
        labels: L,
    ) -> Result<ClaimedGauge, MetricsError> {
        let (gauge, key) = self.gauge_and_key(family, labels);
        let claim = SeriesClaim::try_claim(key)?;
        Ok(ClaimedGauge::new(gauge, Some(claim)))
    }

    /// Resolve a gauge under this scope and claim its series, or log an error
    /// and return a shadow whose writes are dropped when another live owner
    /// holds it. Build-time only.
    ///
    /// The path for a caller that cannot return an error, such as an
    /// `attach_metrics` hook. When the pipeline runs the hook of its source,
    /// feed or sink, a collision there also fails the build or the start with
    /// [`MetricsError::DuplicateSeries`], as a collision between the
    /// framework's own series does. Elsewhere, such as a hand-built harness,
    /// the shadow runs silent and the process keeps going. A shadow is never
    /// promoted: it stays silent after the owner drops. The rules on where to
    /// claim are [`try_claim_gauge`](Self::try_claim_gauge)'s.
    ///
    /// # Panics
    ///
    /// As [`counter`](Self::counter).
    #[must_use]
    pub fn claim_gauge_or_shadow<L: LabelSet>(
        &self,
        family: &GaugeFamily<L>,
        labels: L,
    ) -> ClaimedGauge {
        let (gauge, key) = self.gauge_and_key(family, labels);
        let claim = SeriesClaim::claim_or_shadow(key.clone());
        if claim.is_none() {
            note_shadowed(&key);
        }
        ClaimedGauge::new(gauge, claim)
    }

    /// Register a gauge and build the claim key for its series.
    fn gauge_and_key<L: LabelSet>(&self, family: &GaugeFamily<L>, labels: L) -> (Gauge, String) {
        let qualified = self.qualify_declared(family.name, family.scopes);
        let extra = label_pairs(labels);
        let key = gauge_key(&qualified, &self.labels, &extra);
        let gauge = self.labels.described_gauge(qualified, family.help, &extra);
        (gauge, key)
    }

    /// Describe the histogram `family` and resolve its series for `labels`, as
    /// [`counter`](Self::counter) does. Build-time only.
    ///
    /// # Panics
    ///
    /// As [`counter`](Self::counter).
    pub fn histogram<L: LabelSet>(&self, family: &HistogramFamily<L>, labels: L) -> Histogram {
        self.labels.described_histogram(
            self.qualify_declared(family.name, family.scopes),
            family.help,
            &label_pairs(labels),
        )
    }

    // The three methods below serve the connectors that do not declare their
    // metrics yet. https://github.com/spate-etl/spate/issues/3192 removes them.

    /// A counter by its local name, with no description.
    #[doc(hidden)]
    pub fn counter_named(&self, name: &str, extra: &[(&'static str, SharedString)]) -> Counter {
        self.labels.register_counter(self.qualify(name), extra)
    }

    /// A gauge by its local name, with no description.
    #[doc(hidden)]
    pub fn gauge_named(&self, name: &str, extra: &[(&'static str, SharedString)]) -> Gauge {
        self.labels.register_gauge(self.qualify(name), extra)
    }

    /// A histogram by its local name, with no description.
    #[doc(hidden)]
    pub fn histogram_named(&self, name: &str, extra: &[(&'static str, SharedString)]) -> Histogram {
        self.labels.register_histogram(self.qualify(name), extra)
    }

    /// The underlying standard-label set, for building a framework stage
    /// handle from the same scope (e.g.
    /// [`DeserMetrics::new`](super::DeserMetrics::new)).
    #[must_use]
    pub fn labels(&self) -> &ComponentLabels {
        &self.labels
    }
}

/// A gauge that holds the claim on its own series, from
/// [`Meter::try_claim_gauge`] or [`Meter::claim_gauge_or_shadow`].
///
/// The owner publishes. A shadow, built while another live claim held the
/// series, drops every write so the owner's reading stands. Dropping the gauge
/// frees its claim, so the gauge and its claim live and die together. It is
/// not `Clone`; share it behind an `Arc` when several holders write it.
///
/// The last value written stays rendered after the drop: the exporter keeps a
/// registered series for the life of the process.
#[derive(Debug)]
pub struct ClaimedGauge {
    gauge: OwnedGauge,
    _claim: Option<SeriesClaim>,
}

impl ClaimedGauge {
    fn new(gauge: Gauge, claim: Option<SeriesClaim>) -> Self {
        ClaimedGauge {
            gauge: OwnedGauge::new(gauge, claim.is_some()),
            _claim: claim,
        }
    }

    /// Set the gauge to `value`. A shadow drops the write.
    #[inline]
    pub fn set(&self, value: f64) {
        self.gauge.set(value);
    }

    /// Add `value` to the gauge. A shadow drops the write.
    #[inline]
    pub fn increment(&self, value: f64) {
        self.gauge.increment(value);
    }
}

/// The `spate_<namespace>_` prefix for a validated `namespace`.
fn namespace_prefix(namespace: &str) -> String {
    validate_namespace(namespace);
    format!("{}{namespace}_", super::names::PREFIX)
}
