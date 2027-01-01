//! Connector-owned metric families, registered through the source's [`Meter`]
//! (namespace `datagen`, role `source` → `spate_datagen_source_*`).
//!
//! Every handle is resolved once in `attach_metrics` and never on the record
//! path (INV-8). The `event_type` label has three values and exactly three
//! pre-registered handles behind it; a lane tallies a batch by index and adds
//! the three totals at the batch boundary, so no name is resolved and no
//! counter is touched per record.
//!
//! The split between the two structs holds INV-10. **Lanes own counters
//! only.** Every gauge is written from the controller thread:
//! `remaining_events` and `open_orders` from `poll_events`, `committed_offset`
//! from `commit`.
//! Both run on that one thread, so each series has exactly one live writer.
//!
//! This source registers no `spate_source_lag_records` and leaves
//! `SourceMetricsCtx::stage_metrics` untouched: lag for an unbounded generator is
//! infinite, so the series would exist or not depending on whether `count` was
//! set.

use crate::config::COMPONENT_TYPE;
use crate::events::StorefrontEvent;
use spate_core::metrics::{Counter, Gauge, Meter, Partition};
use spate_core::{metric, metric_label};

metric_label! {
    /// The kind of a generated event.
    enum EventType: "event_type" {
        OrderPlaced = "order_placed",
        PaymentCaptured = "payment_captured",
        RefundIssued = "refund_issued",
    }
}

metric! {
    in COMPONENT_TYPE.source;

    /// Events that the source generated.
    EVENTS_GENERATED_TOTAL: CounterFamily<EventType> = "events_generated_total";

    /// Intervals in which a partition released events. It stays at 0 with
    /// `tick_interval: 0s`.
    TICKS_TOTAL: CounterFamily<()> = "ticks_total";

    /// How often a partition was late by one interval or more. It stays at 0
    /// with `tick_interval: 0s`.
    TICK_OVERRUNS_TOTAL: CounterFamily<()> = "tick_overruns_total";

    /// Events that a run with `count` still has to generate. It is 0 without
    /// `count`.
    REMAINING_EVENTS: GaugeFamily<()> = "remaining_events";

    /// Orders with no payment. It increases for as long as the pipeline runs.
    OPEN_ORDERS: GaugeFamily<()> = "open_orders";

    /// The offset after the last event that was committed. It needs
    /// `metrics.per_partition_detail: true`.
    COMMITTED_OFFSET: GaugeFamily<Partition> = "committed_offset";
}

/// The counters a lane increments. Cloned into every lane; `metrics` handles
/// are `Arc`-backed, so every clone feeds the same series.
#[derive(Clone, Debug)]
pub(crate) struct LaneCounters {
    order_placed: Counter,
    payment_captured: Counter,
    refund_issued: Counter,
    /// Release cadences that fired.
    ticks: Counter,
    /// Cadences that fired late enough to have missed a whole interval.
    tick_overruns: Counter,
}

/// `event`'s position in a per-kind tally, matching the order
/// [`LaneCounters::add_generated`] reads it back in.
pub(crate) fn kind(event: &StorefrontEvent) -> usize {
    match event {
        StorefrontEvent::OrderPlaced(_) => 0,
        StorefrontEvent::PaymentCaptured(_) => 1,
        StorefrontEvent::RefundIssued(_) => 2,
    }
}

impl LaneCounters {
    /// Add one batch's tally, indexed by [`kind`]. Called once per batch, not
    /// once per record; [the metrics reference] puts counter increments on
    /// batch boundaries.
    ///
    /// [the metrics reference]: https://spate.kainth.dev/docs/user/reference/metrics
    pub(crate) fn add_generated(&self, tally: [u64; 3]) {
        let handles = [
            &self.order_placed,
            &self.payment_captured,
            &self.refund_issued,
        ];
        for (handle, count) in handles.into_iter().zip(tally) {
            if count > 0 {
                handle.increment(count);
            }
        }
    }

    /// Count one release cadence that fired.
    pub(crate) fn tick(&self) {
        self.ticks.increment(1);
    }

    /// Count one cadence that fired after a whole interval had passed.
    pub(crate) fn tick_overrun(&self) {
        self.tick_overruns.increment(1);
    }
}

/// Every `spate_datagen_source_*` handle, resolved once.
#[derive(Debug)]
pub(crate) struct DatagenSourceMetrics {
    /// The lane half, handed out by cloning.
    counters: LaneCounters,
    /// Events left to generate across every lane; 0 for an unbounded stream.
    remaining_events: Gauge,
    /// Orders placed and not yet captured, across every lane.
    open_orders: Gauge,
    /// Last committed watermark per partition, indexed by partition id.
    /// Empty unless `metrics.per_partition_detail` is on. It is the one
    /// cardinality-sensitive family here.
    committed_offset: Vec<Gauge>,
}

impl DatagenSourceMetrics {
    /// Resolve every family under the runtime-minted scope. Build-time only.
    pub(crate) fn new(
        meter: &Meter,
        partitions: u32,
        per_partition_detail: bool,
    ) -> DatagenSourceMetrics {
        let generated = |event| meter.counter(&EVENTS_GENERATED_TOTAL, event);
        DatagenSourceMetrics {
            counters: LaneCounters {
                order_placed: generated(EventType::OrderPlaced),
                payment_captured: generated(EventType::PaymentCaptured),
                refund_issued: generated(EventType::RefundIssued),
                ticks: meter.counter(&TICKS_TOTAL, ()),
                tick_overruns: meter.counter(&TICK_OVERRUNS_TOTAL, ()),
            },
            remaining_events: meter.gauge(&REMAINING_EVENTS, ()),
            open_orders: meter.gauge(&OPEN_ORDERS, ()),
            committed_offset: if per_partition_detail {
                (0..partitions)
                    .map(|p| meter.gauge(&COMMITTED_OFFSET, Partition::new(p.to_string())))
                    .collect()
            } else {
                Vec::new()
            },
        }
    }

    /// The lane half of these handles.
    pub(crate) fn counters(&self) -> LaneCounters {
        self.counters.clone()
    }

    /// Set the run-progress gauges. Called once per `poll_events`, from the
    /// controller thread and nowhere else.
    pub(crate) fn set_progress(&self, remaining_events: u64, open_orders: u64) {
        self.remaining_events.set(remaining_events as f64);
        self.open_orders.set(open_orders as f64);
    }

    /// Record a committed watermark. Called from `commit`, on the controller
    /// thread and nowhere else. A no-op unless per-partition detail is on, and
    /// unless the partition is one this source assigned.
    pub(crate) fn set_committed(&self, partition: u32, offset: i64) {
        if let Some(gauge) = self.committed_offset.get(partition as usize) {
            gauge.set(offset as f64);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::events::{OrderPlaced, PaymentCaptured, RefundIssued};
    use spate_core::metrics::MetricRole;
    use spate_test::render_metrics;
    use std::borrow::Cow;

    /// The `Meter` the runtime hands the source of the pipeline `orders`, so
    /// its families render under their production names
    /// (`spate_datagen_source_*`).
    ///
    /// The component label is per-test: `cargo test` runs a binary's tests in
    /// one process, so a shared label would let one test read another's
    /// series.
    pub(crate) fn meter(component: &'static str) -> Meter {
        Meter::runtime_scope(COMPONENT_TYPE, MetricRole::Source, "orders", component)
            .expect("`datagen` scopes a family")
    }

    fn one_of_each() -> [StorefrontEvent; 3] {
        [
            StorefrontEvent::OrderPlaced(OrderPlaced {
                order_id: 1,
                customer_id: 2,
                region: Cow::Borrowed("eu-west"),
                placed_at: 0,
                lines: Vec::new(),
            }),
            StorefrontEvent::PaymentCaptured(PaymentCaptured {
                order_id: 1,
                amount_cents: 10,
            }),
            StorefrontEvent::RefundIssued(RefundIssued {
                order_id: 1,
                amount_cents: 5,
                reason: Cow::Borrowed("damaged"),
            }),
        ]
    }

    /// Each event kind has its own pre-registered handle, so the `event_type`
    /// label costs no lookup on the record path (INV-8) and its cardinality is
    /// three by construction. The tally an event lands in is what decides the
    /// series its count reaches, so a transposed index fails here.
    #[test]
    fn every_event_kind_counts_against_its_own_pre_registered_handle() {
        let rendered = render_metrics(|| {
            let metrics = DatagenSourceMetrics::new(&meter("events"), 2, false);
            let counters = metrics.counters();
            let mut tally = [0u64; 3];
            for (repeats, event) in one_of_each().iter().enumerate() {
                tally[kind(event)] += repeats as u64 + 1;
            }
            counters.add_generated(tally);
            for _ in 0..4 {
                counters.tick();
            }
            counters.tick_overrun();
        });
        for (event, count) in [
            ("order_placed", 1),
            ("payment_captured", 2),
            ("refund_issued", 3),
        ] {
            let want = format!(
                r#"spate_datagen_source_events_generated_total{{pipeline="orders",component="events",component_type="datagen",event_type="{event}"}} {count}"#
            );
            assert!(
                rendered.lines().any(|line| line == want),
                "missing {want} in:\n{rendered}"
            );
        }
        for (name, count) in [("ticks_total", 4), ("tick_overruns_total", 1)] {
            let want = format!(
                r#"spate_datagen_source_{name}{{pipeline="orders",component="events",component_type="datagen"}} {count}"#
            );
            assert!(
                rendered.lines().any(|line| line == want),
                "missing {want} in:\n{rendered}"
            );
        }
    }

    #[test]
    fn the_control_plane_gauges_publish_what_it_was_given() {
        let rendered = render_metrics(|| {
            DatagenSourceMetrics::new(&meter("gauges"), 2, false).set_progress(97, 12);
        });
        for (name, value) in [("remaining_events", 97), ("open_orders", 12)] {
            let want = format!(
                r#"spate_datagen_source_{name}{{pipeline="orders",component="gauges",component_type="datagen"}} {value}"#
            );
            assert!(
                rendered.lines().any(|line| line == want),
                "missing {want} in:\n{rendered}"
            );
        }
        // The one series this source does not publish at all.
        assert!(!rendered.contains("lag"), "{rendered}");
    }

    /// The cardinality-sensitive family is the only one behind the flag, and
    /// with the flag off it does not register at all.
    #[test]
    fn committed_offset_is_gated_on_per_partition_detail() {
        let off = render_metrics(|| {
            DatagenSourceMetrics::new(&meter("detail-off"), 2, false).set_committed(1, 9)
        });
        assert!(!off.contains("committed_offset"), "{off}");

        let on = render_metrics(|| {
            let metrics = DatagenSourceMetrics::new(&meter("detail-on"), 2, true);
            metrics.set_committed(0, 5);
            metrics.set_committed(1, 9);
            // Out of range: a partition this source never assigned.
            metrics.set_committed(7, 11);
        });
        for (partition, offset) in [(0, 5), (1, 9)] {
            let want = format!(
                r#"spate_datagen_source_committed_offset{{pipeline="orders",component="detail-on",component_type="datagen",partition="{partition}"}} {offset}"#
            );
            assert!(on.contains(&want), "missing {want} in:\n{on}");
        }
        assert!(!on.contains(r#"partition="7""#), "{on}");
    }

    /// Pins that `/metrics` describes each metric of the source.
    #[test]
    fn each_metric_has_a_description() {
        let rendered = render_metrics(|| {
            DatagenSourceMetrics::new(&meter("described"), 1, true);
        });
        let mut help: Vec<&str> = rendered
            .lines()
            .filter_map(|l| l.strip_prefix("# HELP spate_datagen_source_"))
            .collect();
        help.sort_unstable();
        assert_eq!(
            help,
            [
                "committed_offset The offset after the last event that was committed. It needs `metrics.per_partition_detail: true`.",
                "events_generated_total Events that the source generated.",
                "open_orders Orders with no payment. It increases for as long as the pipeline runs.",
                "remaining_events Events that a run with `count` still has to generate. It is 0 without `count`.",
                "tick_overruns_total How often a partition was late by one interval or more. It stays at 0 with `tick_interval: 0s`.",
                "ticks_total Intervals in which a partition released events. It stays at 0 with `tick_interval: 0s`.",
            ]
        );
    }
}
