//! Connector-owned decode metrics → `spate_json_deser_*` families.
//!
//! The framework already wraps every deserializer in generic `spate_deser_*`
//! stage metrics, but those count at **payload** granularity. A drop under
//! `on_error: skip` leaves the `deserialize` call returning `Ok` under every
//! framing, so the framework never sees it. Under `Lines` the good lines around
//! a bad one are still emitted; under `Array` the whole array is dropped.
//! [`JsonDeserMetrics`] surfaces those drops, mirroring the connector-owned
//! convention used by `spate_kafka_source_*` / `spate_kafka_sink_*`.
//!
//! Handles are resolved once, at build time, from the
//! [`Meter`](spate_core::metrics::Meter) the chain hands the deserializer,
//! scoped `spate_json_deser_*`; the per-record path only touches the resolved
//! `Counter`.

use crate::config::COMPONENT_TYPE;
use spate_core::metrics::names::L_REASON;
use spate_core::metrics::{Counter, Meter};
use spate_core::{metric, metric_label};

// ANCHOR: declaration
metric_label! {
    /// Why a record was dropped.
    pub(crate) enum DropReason: L_REASON {
        Malformed = "malformed",
        DuplicateKey = "duplicate_key",
    }
}

metric! {
    in COMPONENT_TYPE.deser;

    /// Records that `on_error: skip` dropped. `duplicate_key` occurs only with
    /// `reject_duplicate_keys`.
    RECORDS_DROPPED_TOTAL: CounterFamily<DropReason> = "records_dropped_total";
}
// ANCHOR_END: declaration

/// Pre-registered `spate_json_deser_*` handles. Cheap to clone (the `metrics`
/// facade's `Arc`-backed handles); every clone feeds the same series.
#[derive(Clone, Debug)]
pub(crate) struct JsonDeserMetrics {
    malformed: Counter,
    duplicate_key: Counter,
}

impl JsonDeserMetrics {
    /// Resolve the drop counters from `meter`.
    /// Build-time only.
    pub(crate) fn new(meter: &Meter) -> Self {
        JsonDeserMetrics {
            malformed: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::Malformed),
            duplicate_key: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::DuplicateKey),
        }
    }

    /// Count one record dropped by `on_error: skip` because it did not parse
    /// or did not match the target type. Under `Array` one count is the whole
    /// array.
    pub(crate) fn dropped_malformed(&self) {
        self.malformed.increment(1);
    }

    /// Count one record dropped by `on_error: skip` because it contained a
    /// duplicate object key (`reject_duplicate_keys`). Under `Array` one count
    /// is the whole array.
    pub(crate) fn dropped_duplicate_key(&self) {
        self.duplicate_key.increment(1);
    }
}
