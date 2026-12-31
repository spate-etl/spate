//! Typed metric families: one declaration holds a metric's name, its labels and
//! its description.
//!
//! [`names`](super::names) declares every framework family with
//! `metric_families!`. A stage registers a series by passing the family and its
//! label values to [`ComponentLabels`](super::ComponentLabels), so a wrong, a
//! missing or a swapped label does not compile.

use super::names;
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

/// One label of a metric family: its key, and the value that a series carries.
///
/// A label with a fixed set of values is an enum with a `label` method. That
/// method holds the only copy of the values, and `cargo xtask metric-docs`
/// reads them from its match arms. [`text_label!`] declares any other label.
pub(crate) trait MetricLabel {
    /// The label key.
    const KEY: &'static str;

    /// The label value.
    fn value(&self) -> SharedString;
}

/// The labels that a family adds to the three standard ones: none, one, an
/// optional one, or a pair.
pub(crate) trait LabelSet {
    /// Append each key and value, in declaration order.
    fn push(self, out: &mut Vec<(&'static str, SharedString)>);
}

impl LabelSet for () {
    fn push(self, _out: &mut Vec<(&'static str, SharedString)>) {}
}

impl<L: MetricLabel> LabelSet for L {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        out.push((L::KEY, self.value()));
    }
}

impl<L: MetricLabel> LabelSet for Option<L> {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        if let Some(label) = self {
            label.push(out);
        }
    }
}

impl<A: LabelSet, B: LabelSet> LabelSet for (A, B) {
    fn push(self, out: &mut Vec<(&'static str, SharedString)>) {
        self.0.push(out);
        self.1.push(out);
    }
}

macro_rules! family {
    ($($(#[$doc:meta])* $family:ident),* $(,)?) => { $(
        $(#[$doc])*
        #[derive(Debug)]
        pub(crate) struct $family<L> {
            pub(crate) name: &'static str,
            pub(crate) help: &'static str,
            labels: PhantomData<fn(L)>,
        }

        impl<L> $family<L> {
            pub(crate) const fn new(name: &'static str, help: &'static str) -> Self {
                $family { name, help, labels: PhantomData }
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

// Declares a label that takes any text. `cargo xtask metric-docs` reads the
// name and the key from the invocation.
macro_rules! text_label {
    ($(#[$doc:meta])* $label:ident = $key:expr) => {
        $(#[$doc])*
        #[derive(Clone, Debug)]
        pub(crate) struct $label(SharedString);

        impl $label {
            pub(crate) fn new(value: impl Into<SharedString>) -> Self {
                $label(value.into())
            }
        }

        impl MetricLabel for $label {
            const KEY: &'static str = $key;

            fn value(&self) -> SharedString {
                self.0.clone()
            }
        }
    };
}

text_label!(
    /// The source partition.
    Partition = names::L_PARTITION
);
text_label!(
    /// The sink shard.
    Shard = names::L_SHARD
);
text_label!(
    /// The sink replica.
    Replica = names::L_REPLICA
);
text_label!(
    /// The queue edge.
    Queue = names::L_QUEUE
);
text_label!(
    /// The build version.
    Version = names::L_VERSION
);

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
}
