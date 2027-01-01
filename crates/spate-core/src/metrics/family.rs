//! Typed metric families: one declaration holds a metric's name, its labels and
//! its description.
//!
//! [`names`](super::names) declares every framework family with
//! `metric_families!`, and everyone else declares theirs with
//! [`metric!`](crate::metric). A series is registered by passing the family and
//! its label values to [`ComponentLabels`](super::ComponentLabels) or to a
//! [`Meter`](super::Meter), so a wrong, a missing or a swapped label does not
//! compile. A label that the role of a `Meter` does not set compiles, and only a
//! `Meter` from `Meter::runtime_scope` refuses it.

use super::labels::is_name_byte;
use super::names::{self, L_PARTITION, L_QUEUE, L_REPLICA, L_SHARD, L_VERSION};
use metrics::SharedString;
use std::marker::PhantomData;

// Declares each metric once. An entry expands to the public name, an item of
// its kind's list, and the typed family that the `families` module holds.
// `cargo xtask metric-docs` reads the entries for the metrics reference.
macro_rules! metric_families {
    ($(
        $(#[$list_doc:meta])*
        $list:ident: $family:ident { $(
            $(#[doc = $doc:literal])+
            $(#[cfg($cfg:meta)])?
            $id:ident($($label:ty),*) = $name:literal,
        )* }
    )*) => {
        $(
            $( $(#[doc = $doc])+ pub const $id: &str = $name; )*
            $(#[$list_doc])* pub const $list: &[&str] = &[$($id),*];
        )*

        /// The typed family behind each name.
        #[expect(unused_parens, reason = "a family with one label expands to `(Label)`")]
        pub(crate) mod families {
            use super::*;

            $( $(
                $(#[cfg($cfg)])?
                pub(crate) const $id: $crate::metrics::family::$family<($($label),*)> =
                    // A `///` line keeps its leading space, which joins the lines.
                    $crate::metrics::family::$family::new(super::$id, concat!($($doc),+).trim_ascii_start());
            )* )*
        }
    };
}
pub(crate) use metric_families;

/// Declares metrics to register through a [`Meter`](crate::metrics::Meter).
///
/// Each item becomes a constant that
/// [`Meter::counter`](crate::metrics::Meter::counter) and its siblings take. An
/// item holds these parts:
///
/// - A doc comment, which describes the metric. It is also the `HELP` text on
///   `/metrics`, so write one or two sentences with no link.
/// - A type: `CounterFamily`, `GaugeFamily` or `HistogramFamily`, with the
///   labels in angle brackets. Labels are `()`, one label, or a tuple of two or
///   three. For more, nest the tuples: `((A, B), (C, D))`. A label in an
///   `Option` can be left out of a series. Declare a label with
///   [`metric_label!`](crate::metric_label).
/// - The local name. The `Meter` adds the `spate_<namespace>_` prefix.
///
/// ```
/// use spate_core::metrics::{Meter, render_local};
/// use spate_core::{metric, metric_label};
///
/// metric_label! {
///     /// The sales region.
///     enum Region: "region" { Eu = "eu", Us = "us" }
/// }
///
/// metric! {
///     /// Orders that the enricher completed.
///     ORDERS_ENRICHED_TOTAL: CounterFamily<Region> = "orders_enriched_total";
/// }
///
/// let text = render_local(|| {
///     let meter = Meter::new("orders", "enrich", "map");
///     meter.counter(&ORDERS_ENRICHED_TOTAL, Region::Eu).increment(1);
/// });
/// assert!(text.contains(
///     "# HELP spate_custom_orders_enriched_total Orders that the enricher completed."
/// ));
/// # let _ = Region::Us;
/// ```
///
/// # Scopes
///
/// A connector starts the declaration with the scopes that register it. Each
/// one is the constant that holds the component type, and the role: `source`,
/// `sink`, `feed` or `deser`. Spate's documentation reads the full name of a
/// metric from it, and `Meter::runtime_scope` refuses a metric that is declared
/// for another scope.
///
/// ```
/// const COMPONENT_TYPE: &str = "acme";
///
/// spate_core::metric! {
///     in COMPONENT_TYPE.source, COMPONENT_TYPE.feed;
///
///     /// Requests that the client sent.
///     pub REQUESTS_TOTAL: CounterFamily<()> = "requests_total";
/// }
/// ```
///
/// # Compile errors
///
/// A declaration does not compile in these cases:
///
/// - The description is missing or empty.
/// - The name is empty, holds a character outside lowercase `[a-z0-9_]`, starts
///   with `spate_`, or has a role as its first `_`-separated segment.
/// - The name of a counter does not end in `_total`.
/// - A scope names a role that does not exist.
///
/// ```compile_fail
/// spate_core::metric! {
///     REQUESTS_TOTAL: CounterFamily<()> = "requests_total";
/// }
/// ```
#[macro_export]
macro_rules! metric {
    (@items $scopes:tt $(
        $(#[doc = $doc:literal])*
        $vis:vis $id:ident: $family:ident<$labels:ty> = $name:literal;
    )+) => { $(
        $(#[doc = $doc])*
        $vis const $id: $crate::metrics::$family<$labels> =
            // A `///` line keeps its leading space, which joins the lines.
            $crate::metrics::$family::declare(
                $name,
                concat!("" $(, $doc)*).trim_ascii(),
                &$scopes,
            );
    )+ };
    (@items $($other:tt)*) => {
        compile_error!(
            "expected `/// A description.` and `NAME: CounterFamily<Labels> = \"local_name\";`, \
             after an optional `in COMPONENT_TYPE.role;`"
        );
    };
    (in $($ty:ident . $role:ident),+ ; $($items:tt)*) => {
        $crate::metric!(@items [$(($ty, stringify!($role))),+] $($items)*);
    };
    ($($items:tt)*) => {
        $crate::metric!(@items [] $($items)*);
    };
}

/// Declares one label for [`metric!`](crate::metric): its key, and its values.
///
/// The `enum` form holds a fixed set of values. The `struct` form takes any
/// text through `new`, so use it only for a value that has a bound, such as a
/// topic from the configuration. The key is a literal or a constant.
///
/// ```
/// use spate_core::metric_label;
/// use spate_core::metrics::MetricLabel;
/// use spate_core::metrics::names::L_REASON;
///
/// metric_label! {
///     /// Why a record was dropped.
///     enum DropReason: L_REASON { Malformed = "malformed", TooLarge = "too_large" }
/// }
/// metric_label! {
///     /// The topic.
///     struct Topic: "topic";
/// }
///
/// assert_eq!(DropReason::KEY, "reason");
/// assert_eq!(&*DropReason::TooLarge.value(), "too_large");
/// assert_eq!(&*Topic::new("orders").value(), "orders");
/// # let _ = DropReason::Malformed;
/// ```
///
/// # Roles
///
/// Several roles of a connector can register one metric, and a label can apply
/// to some of them only. The `struct` form then lists the roles that set it:
/// `source`, `sink`, `feed` or `deser`. Spate's documentation shows the label
/// for those roles, and `Meter::runtime_scope` refuses it in any other. Put the
/// label in an `Option`, so that the other roles can leave it out.
///
/// ```
/// const COMPONENT_TYPE: &str = "acme";
///
/// spate_core::metric_label! {
///     /// The client that sent the request.
///     struct Client: "client" in source, feed;
/// }
/// spate_core::metric! {
///     in COMPONENT_TYPE.source, COMPONENT_TYPE.sink, COMPONENT_TYPE.feed;
///
///     /// Requests that the client sent.
///     pub REQUESTS_TOTAL: CounterFamily<Option<Client>> = "requests_total";
/// }
/// # let _ = Client::new("a");
/// ```
///
/// A role that does not exist does not compile:
///
/// ```compile_fail,E0080
/// spate_core::metric_label! {
///     /// The client that sent the request.
///     pub struct Client: "client" in source, reader;
/// }
/// ```
#[macro_export]
macro_rules! metric_label {
    (
        $(#[$meta:meta])*
        $vis:vis enum $label:ident: $key:tt {
            $( $(#[$value_meta:meta])* $value:ident = $text:literal ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        $vis enum $label { $( $(#[$value_meta])* $value ),+ }

        impl $crate::metrics::MetricLabel for $label {
            const KEY: &'static str = $key;

            fn value(&self) -> $crate::metrics::SharedString {
                $crate::metrics::SharedString::const_str(match self {
                    $( $label::$value => $text ),+
                })
            }
        }
    };
    ($(#[$meta:meta])* $vis:vis struct $label:ident: $key:tt $(in $($role:ident),+)?;) => {
        $(#[$meta])*
        #[derive(Clone, Debug)]
        $vis struct $label($crate::metrics::SharedString);

        impl $label {
            /// The label with `value`.
            $vis fn new(value: impl Into<$crate::metrics::SharedString>) -> Self {
                $label(value.into())
            }
        }

        impl $crate::metrics::MetricLabel for $label {
            const KEY: &'static str = $key;
            $(const ROLES: &'static [&'static str] = &[$(stringify!($role)),+];)?

            fn value(&self) -> $crate::metrics::SharedString {
                self.0.clone()
            }
        }

        // The compiler evaluates this for a label that no metric uses, and
        // `ROLES` only where a test registers the label.
        $(const _: () = $crate::metrics::check_roles(&[$(stringify!($role)),+]);)?
    };
}

/// One label of a metric family: its key, and the value that a series carries.
///
/// Declare one with [`metric_label!`](crate::metric_label), which `cargo xtask
/// metric-docs` reads. A label of the framework with a fixed set of values can
/// be an enum with a `label` method in place of that. The method holds the only
/// copy of the values, and the command reads them from its match arms.
pub trait MetricLabel {
    /// The label key.
    const KEY: &'static str;

    /// The roles that set the label. It is empty when every role does.
    #[doc(hidden)]
    const ROLES: &'static [&'static str] = &[];

    /// The label value.
    fn value(&self) -> SharedString;
}

/// The labels that a family adds to the three standard ones: none, one, an
/// optional one, or a tuple of two or three sets.
pub trait LabelSet {
    /// Append each key and value, in declaration order.
    #[doc(hidden)]
    fn push(self, out: &mut Vec<(&'static str, SharedString)>);

    /// The key of the first label here that `role` does not set.
    #[doc(hidden)]
    fn foreign(&self, role: &str) -> Option<&'static str>;
}

impl LabelSet for () {
    fn push(self, _out: &mut Vec<(&'static str, SharedString)>) {}

    fn foreign(&self, _role: &str) -> Option<&'static str> {
        None
    }
}

impl<L: MetricLabel> LabelSet for L {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        out.push((L::KEY, self.value()));
    }

    fn foreign(&self, role: &str) -> Option<&'static str> {
        (!L::ROLES.is_empty() && !L::ROLES.contains(&role)).then_some(L::KEY)
    }
}

impl<L: MetricLabel> LabelSet for Option<L> {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        if let Some(label) = self {
            label.push(out);
        }
    }

    fn foreign(&self, role: &str) -> Option<&'static str> {
        self.as_ref().and_then(|label| label.foreign(role))
    }
}

impl<A: LabelSet, B: LabelSet> LabelSet for (A, B) {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        self.0.push(out);
        self.1.push(out);
    }

    fn foreign(&self, role: &str) -> Option<&'static str> {
        self.0.foreign(role).or_else(|| self.1.foreign(role))
    }
}

impl<A: LabelSet, B: LabelSet, C: LabelSet> LabelSet for (A, B, C) {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        self.0.push(out);
        self.1.push(out);
        self.2.push(out);
    }

    fn foreign(&self, role: &str) -> Option<&'static str> {
        self.0
            .foreign(role)
            .or_else(|| self.1.foreign(role))
            .or_else(|| self.2.foreign(role))
    }
}

/// The component type and the role of each scope that registers a metric.
#[doc(hidden)]
pub type Scopes = &'static [(&'static str, &'static str)];

/// Refuses a local name that no [`Meter`](super::Meter) registers. It is the
/// only copy of these rules. A declaration runs it at compile time.
pub(super) const fn check_local_name(name: &str) {
    let bytes = name.as_bytes();
    assert!(!bytes.is_empty(), "a metric's local name is empty");
    assert!(
        !starts_with(bytes, names::PREFIX.as_bytes()),
        "pass the metric's local name without the `spate_` prefix: the `Meter` adds \
         `spate_<namespace>_`"
    );
    let mut i = 0;
    while i < bytes.len() {
        // The exporter rewrites any other character to `_`, so `feed-units`
        // would render as the role segment `feed`.
        assert!(
            is_name_byte(bytes[i]),
            "a metric's local name must use only lowercase `[a-z0-9_]`: the exporter \
             rewrites any other character to `_`, so the name could spell another metric"
        );
        i += 1;
    }
    // The runtime puts the role between the namespace and the name, so a name
    // that leads with a role could spell a family that the runtime scopes.
    let mut i = 0;
    while i < names::ROLE_SEGMENTS.len() {
        let role = names::ROLE_SEGMENTS[i].as_bytes();
        assert!(
            !starts_with(bytes, role) || (bytes.len() > role.len() && bytes[role.len()] != b'_'),
            "a metric's local name must not begin with a role segment (`source`, `sink`, \
             `feed`, `deser`): the runtime adds the role"
        );
        i += 1;
    }
}

/// Refuses a declaration that [`metric!`](crate::metric) documents as a compile
/// error.
const fn check_declaration(name: &str, help: &str, scopes: Scopes) {
    check_local_name(name);
    assert!(
        !help.is_empty(),
        "a metric needs a description: write it as a `///` comment"
    );
    let mut i = 0;
    while i < scopes.len() {
        assert!(
            is_role(scopes[i].1.as_bytes()),
            "the role of a scope is `source`, `sink`, `feed` or `deser`"
        );
        i += 1;
    }
}

/// Refuses a role that does not exist in the list of a label.
#[doc(hidden)]
pub const fn check_roles(roles: &[&str]) {
    let mut i = 0;
    while i < roles.len() {
        assert!(
            is_role(roles[i].as_bytes()),
            "the role of a label is `source`, `sink`, `feed` or `deser`"
        );
        i += 1;
    }
}

const fn is_role(segment: &[u8]) -> bool {
    let mut i = 0;
    while i < names::ROLE_SEGMENTS.len() {
        let role = names::ROLE_SEGMENTS[i].as_bytes();
        if role.len() == segment.len() && starts_with(segment, role) {
            return true;
        }
        i += 1;
    }
    false
}

const fn starts_with(bytes: &[u8], prefix: &[u8]) -> bool {
    match bytes.split_at_checked(prefix.len()) {
        Some((head, _)) => equal(head, prefix),
        None => false,
    }
}

const fn ends_with(bytes: &[u8], suffix: &[u8]) -> bool {
    match bytes.len().checked_sub(suffix.len()) {
        Some(at) => equal(bytes.split_at(at).1, suffix),
        None => false,
    }
}

/// Whether two slices of one length hold the same bytes.
const fn equal(a: &[u8], b: &[u8]) -> bool {
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

macro_rules! family {
    ($($(#[$doc:meta])* $family:ident),* $(,)?) => { $(
        $(#[$doc])*
        ///
        /// Declare one with [`metric!`](crate::metric).
        #[derive(Debug)]
        pub struct $family<L> {
            pub(crate) name: &'static str,
            pub(crate) help: &'static str,
            pub(crate) scopes: Scopes,
            labels: PhantomData<fn(L)>,
        }

        impl<L> $family<L> {
            /// A family of the framework, under its full name.
            pub(crate) const fn new(name: &'static str, help: &'static str) -> Self {
                $family { name, help, scopes: &[], labels: PhantomData }
            }
        }
    )* };
}

family! {
    /// A counter with the labels `L`.
    CounterFamily,
    /// A gauge with the labels `L`.
    GaugeFamily,
    /// A histogram with the labels `L`.
    HistogramFamily,
}

impl<L> CounterFamily<L> {
    /// What [`metric!`](crate::metric) expands to.
    #[doc(hidden)]
    #[must_use]
    pub const fn declare(name: &'static str, help: &'static str, scopes: Scopes) -> Self {
        assert!(
            ends_with(name.as_bytes(), b"_total"),
            "the name of a counter ends in `_total`"
        );
        check_declaration(name, help, scopes);
        CounterFamily {
            scopes,
            ..Self::new(name, help)
        }
    }
}

impl<L> GaugeFamily<L> {
    /// What [`metric!`](crate::metric) expands to.
    #[doc(hidden)]
    #[must_use]
    pub const fn declare(name: &'static str, help: &'static str, scopes: Scopes) -> Self {
        check_declaration(name, help, scopes);
        GaugeFamily {
            scopes,
            ..Self::new(name, help)
        }
    }
}

impl<L> HistogramFamily<L> {
    /// What [`metric!`](crate::metric) expands to.
    #[doc(hidden)]
    #[must_use]
    pub const fn declare(name: &'static str, help: &'static str, scopes: Scopes) -> Self {
        check_declaration(name, help, scopes);
        HistogramFamily {
            scopes,
            ..Self::new(name, help)
        }
    }
}

crate::metric_label! {
    /// The source partition.
    pub struct Partition: L_PARTITION;
}
crate::metric_label! {
    /// The sink shard.
    pub(crate) struct Shard: L_SHARD;
}
crate::metric_label! {
    /// The sink replica.
    pub(crate) struct Replica: L_REPLICA;
}
crate::metric_label! {
    /// The queue edge.
    pub(crate) struct Queue: L_QUEUE;
}
crate::metric_label! {
    /// The build version.
    pub(crate) struct Version: L_VERSION;
}

#[cfg(all(test, not(loom)))]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::labels::{Outcome, PartitionGauges};
    use crate::metrics::{ComponentLabels, render_local};
    use crate::record::PartitionId;

    #[expect(unreachable_pub, reason = "the macro declares public names")]
    mod demo {
        use super::*;

        metric_families! {
            /// Every counter.
            COUNTERS: CounterFamily {
                /// Batches that were written,
                /// by outcome.
                BATCHES_TOTAL(Shard, Outcome) = "spate_demo_batches_total",
                /// Records.
                RECORDS_TOTAL() = "spate_demo_records_total",
            }

            /// Every gauge.
            GAUGES: GaugeFamily {
                /// Pending `batches`.
                PENDING(Option<Partition>) = "spate_demo_pending",
                /// Lag.
                LAG(Partition) = "spate_demo_lag",
            }

            /// Every histogram.
            HISTOGRAMS: HistogramFamily {
                /// Time that one call took.
                CALL_DURATION_SECONDS(Shard) = "spate_demo_call_duration_seconds",
            }
        }
    }

    /// The `HELP` lines of an exposition, and its other lines but for
    /// histogram buckets, each sorted.
    fn help_and_series(rendered: &str) -> (Vec<&str>, Vec<&str>) {
        let mut lines: Vec<&str> = rendered
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with("# TYPE") && !l.contains("_bucket{"))
            .collect();
        lines.sort_unstable();
        lines.into_iter().partition(|l| l.starts_with("# HELP"))
    }

    /// Pins the `HELP` line of each kind, with a description of two lines
    /// joined by a space, and the labels that each form of label set renders.
    #[test]
    fn a_registered_family_renders_its_description_and_its_labels() {
        let rendered = render_local(|| {
            let labels = ComponentLabels::new("p", "c", "t");
            let shard = Shard::new("3");
            labels
                .counter(&demo::families::BATCHES_TOTAL, (shard.clone(), Outcome::Ok))
                .increment(1);
            labels
                .counter(&demo::families::RECORDS_TOTAL, ())
                .increment(2);
            labels.gauge(&demo::families::PENDING, None).set(4.0);
            labels
                .gauge(&demo::families::PENDING, Some(Partition::new("7")))
                .set(5.0);
            labels
                .histogram(&demo::families::CALL_DURATION_SECONDS, shard)
                .record(0.5);
        });
        let (help, series) = help_and_series(&rendered);
        assert_eq!(
            help,
            [
                "# HELP spate_demo_batches_total Batches that were written, by outcome.",
                "# HELP spate_demo_call_duration_seconds Time that one call took.",
                "# HELP spate_demo_pending Pending `batches`.",
                "# HELP spate_demo_records_total Records.",
            ]
        );
        assert_eq!(
            series,
            [
                r#"spate_demo_batches_total{pipeline="p",component="c",component_type="t",shard="3",outcome="ok"} 1"#,
                r#"spate_demo_call_duration_seconds_count{pipeline="p",component="c",component_type="t",shard="3"} 1"#,
                r#"spate_demo_call_duration_seconds_sum{pipeline="p",component="c",component_type="t",shard="3"} 0.5"#,
                r#"spate_demo_pending{pipeline="p",component="c",component_type="t",partition="7"} 5"#,
                r#"spate_demo_pending{pipeline="p",component="c",component_type="t"} 4"#,
                r#"spate_demo_records_total{pipeline="p",component="c",component_type="t"} 2"#,
            ]
        );
    }

    /// Pins that a per-partition gauge, which registers on its first reading,
    /// describes its family then.
    #[test]
    fn a_partition_gauge_describes_its_family_at_its_first_reading() {
        let rendered = render_local(|| {
            let labels = ComponentLabels::new("p", "c", "t");
            let lag = PartitionGauges::new(&demo::families::LAG, labels, true);
            lag.set(PartitionId(7), 40.0);
        });
        let (help, series) = help_and_series(&rendered);
        assert_eq!(help, ["# HELP spate_demo_lag Lag."]);
        assert_eq!(
            series,
            [r#"spate_demo_lag{pipeline="p",component="c",component_type="t",partition="7"} 40"#]
        );
    }

    /// Pins that each kind's list holds the names of its own entries.
    #[test]
    fn a_list_holds_the_names_of_its_kind() {
        assert_eq!(
            demo::COUNTERS,
            ["spate_demo_batches_total", "spate_demo_records_total"]
        );
        assert_eq!(demo::GAUGES, ["spate_demo_pending", "spate_demo_lag"]);
        assert_eq!(demo::HISTOGRAMS, ["spate_demo_call_duration_seconds"]);
    }

    crate::metric! {
        /// A gauge of three labels, the first two optional.
        STALLED: GaugeFamily<(Option<Shard>, Option<Replica>, Partition)> = "stalled";
    }

    /// Pins that three labels render in their declared order, without the ones
    /// that are absent.
    #[test]
    fn a_set_of_three_labels_renders_those_present_in_order() {
        let rendered = render_local(|| {
            let meter = crate::metrics::Meter::new("p", "c", "t");
            meter
                .gauge(&STALLED, (None, None, Partition::new("7")))
                .set(1.0);
            meter
                .gauge(
                    &STALLED,
                    (
                        Some(Shard::new("1")),
                        Some(Replica::new("2")),
                        Partition::new("3"),
                    ),
                )
                .set(2.0);
        });
        let (_, series) = help_and_series(&rendered);
        assert_eq!(
            series,
            [
                r#"spate_custom_stalled{pipeline="p",component="c",component_type="t",partition="7"} 1"#,
                r#"spate_custom_stalled{pipeline="p",component="c",component_type="t",shard="1",replica="2",partition="3"} 2"#,
            ]
        );
    }

    /// Pins the form that the documentation gives for four labels.
    #[test]
    fn nested_sets_render_every_label_in_order() {
        crate::metric! {
            /// A gauge of four labels.
            FOUR: GaugeFamily<((Shard, Replica), (Partition, Queue))> = "four";
        }
        let rendered = render_local(|| {
            let labels = (
                (Shard::new("1"), Replica::new("2")),
                (Partition::new("3"), Queue::new("4")),
            );
            crate::metrics::Meter::new("p", "c", "t")
                .gauge(&FOUR, labels)
                .set(1.0);
        });
        let (_, series) = help_and_series(&rendered);
        assert_eq!(
            series,
            [
                r#"spate_custom_four{pipeline="p",component="c",component_type="t",shard="1",replica="2",partition="3",queue="4"} 1"#
            ]
        );
    }

    /// The message that a declaration of each kind panics with, or `None` when
    /// all three accept it. The counter's name gains `_total`.
    fn refusal(name: &str, help: &'static str, scopes: Scopes) -> Option<String> {
        let counter: &'static str = format!("{name}_total").leak();
        let name: &'static str = name.to_owned().leak();
        let message = |declare: fn(&'static str, &'static str, Scopes), name| {
            std::panic::catch_unwind(|| declare(name, help, scopes))
                .err()
                .map(|payload| {
                    let text = payload.downcast_ref::<&str>().expect("a fixed message");
                    (*text).to_owned()
                })
        };
        let messages = [
            message(
                |n, h, s| drop(CounterFamily::<()>::declare(n, h, s)),
                counter,
            ),
            message(|n, h, s| drop(GaugeFamily::<()>::declare(n, h, s)), name),
            message(
                |n, h, s| drop(HistogramFamily::<()>::declare(n, h, s)),
                name,
            ),
        ];
        assert!(
            messages.iter().all(|m| *m == messages[0]),
            "`{name}`: the kinds disagree: {messages:?}"
        );
        let [first, ..] = messages;
        first
    }

    fn assert_refused(name: &str, help: &'static str, scopes: Scopes, expected: &str) {
        let refusal = refusal(name, help, scopes);
        assert!(
            refusal.as_deref().is_some_and(|m| m.contains(expected)),
            "`{name}` {help:?} {scopes:?}: {refusal:?}"
        );
    }

    /// Pins each name rule in a declaration of each kind, and names that sit
    /// just inside it.
    #[test]
    fn a_declaration_refuses_a_name_no_meter_can_register() {
        assert_refused("spate_items", "D.", &[], "without the `spate_` prefix");
        for name in [
            "feed-units",
            "units.x",
            "Units",
            "units:x",
            "units x",
            "é",
            "x{",
            "x`",
        ] {
            assert_refused(name, "D.", &[], "must use only lowercase `[a-z0-9_]`");
        }
        for role in names::ROLE_SEGMENTS {
            assert_refused(role, "D.", &[], "must not begin with a role segment");
            assert_refused(
                &format!("{role}_items"),
                "D.",
                &[],
                "must not begin with a role segment",
            );
            assert_eq!(refusal(&format!("{role}x_items"), "D.", &[]), None);
            assert_eq!(refusal(&format!("x_{role}"), "D.", &[]), None);
        }
        for name in ["a", "az_09", "spat", "sin", "x_spate_y"] {
            assert_eq!(refusal(name, "D.", &[]), None, "{name}");
        }
    }

    #[test]
    #[should_panic(expected = "a metric's local name is empty")]
    fn a_declaration_refuses_an_empty_name() {
        let _ = GaugeFamily::<()>::declare("", "D.", &[]);
    }

    /// Pins the suffix rule, which only a counter has.
    #[test]
    fn a_declared_counter_ends_in_total() {
        for name in [
            "items",
            "total",
            "items_totals",
            "items_total_x",
            "itemstotal",
        ] {
            let refused =
                std::panic::catch_unwind(|| drop(CounterFamily::<()>::declare(name, "D.", &[])));
            let payload = refused.expect_err(name);
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"the name of a counter ends in `_total`"),
                "{name}"
            );
        }
        let _ = GaugeFamily::<()>::declare("items", "D.", &[]);
        let _ = HistogramFamily::<()>::declare("items", "D.", &[]);
    }

    #[test]
    fn a_declaration_needs_a_description_and_a_known_role() {
        assert_refused("items", "", &[], "a metric needs a description");
        for role in ["reader", "sin", "sinks", "sinc", ""] {
            let scopes = vec![("kafka", "sink"), ("kafka", role)].leak();
            assert_refused("items", "D.", scopes, "the role of a scope is");
        }
        for role in names::ROLE_SEGMENTS {
            assert_eq!(refusal("items", "D.", vec![("kafka", *role)].leak()), None);
        }
    }

    /// Pins that a label refuses an unknown role at any position of its list.
    #[test]
    fn a_label_refuses_a_role_that_does_not_exist() {
        for roles in [&["reader"][..], &["source", "sinks"], &["", "feed"]] {
            let refused = std::panic::catch_unwind(|| check_roles(roles));
            let payload = refused.expect_err("a refused role");
            assert_eq!(
                payload.downcast_ref::<&str>(),
                Some(&"the role of a label is `source`, `sink`, `feed` or `deser`"),
                "{roles:?}"
            );
        }
        check_roles(names::ROLE_SEGMENTS);
    }
}
