//! Connector-owned decode metrics: the `spate_csv_deser_*` and
//! `spate_tsv_deser_*` families.
//!
//! The framework wraps every deserializer in generic `spate_deser_*` stage
//! metrics, which count at payload granularity. A record dropped under
//! `on_error: skip` leaves the `deserialize` call returning `Ok`, so the
//! framework never sees it. [`CsvDeserMetrics`] counts those drops.
//!
//! Handles are resolved once, at build time, from the
//! [`Meter`](spate_core::metrics::Meter) the chain hands the deserializer;
//! the per-record path only touches the resolved `Counter`.

use crate::config::{CSV, TSV};
use spate_core::metrics::names::L_REASON;
use spate_core::metrics::{Counter, Meter};
use spate_core::{metric, metric_label};

metric_label! {
    /// Why a record was dropped.
    pub(crate) enum DropReason: L_REASON {
        Malformed = "malformed",
        Header = "header",
    }
}

metric! {
    in CSV.deser, TSV.deser;

    /// Records that `on_error: skip` dropped. With the reason `header`, one
    /// count is a whole `Document` payload with a bad header.
    RECORDS_DROPPED_TOTAL: CounterFamily<DropReason> = "records_dropped_total";
}

/// The drop counters, one per reason.
#[derive(Clone, Debug)]
pub(crate) struct CsvDeserMetrics {
    malformed: Counter,
    header: Counter,
}

impl CsvDeserMetrics {
    /// Resolve the drop counters from `meter`. Build-time only.
    pub(crate) fn new(meter: &Meter) -> Self {
        CsvDeserMetrics {
            malformed: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::Malformed),
            header: meter.counter(&RECORDS_DROPPED_TOTAL, DropReason::Header),
        }
    }

    /// Count one record that did not parse or did not match the record type.
    pub(crate) fn dropped_malformed(&self) {
        self.malformed.increment(1);
    }

    /// Count one payload whose header did not match. Its records are not
    /// counted on their own.
    pub(crate) fn dropped_header(&self) {
        self.header.increment(1);
    }
}
