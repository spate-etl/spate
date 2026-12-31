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

use spate_core::metrics::names::L_REASON;
use spate_core::metrics::{Counter, Meter};

const RECORDS_DROPPED_TOTAL: &str = "records_dropped_total";
pub(crate) const REASON_MALFORMED: &str = "malformed";
pub(crate) const REASON_HEADER: &str = "header";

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
            malformed: meter.counter_named(
                RECORDS_DROPPED_TOTAL,
                &[(L_REASON, REASON_MALFORMED.into())],
            ),
            header: meter.counter_named(RECORDS_DROPPED_TOTAL, &[(L_REASON, REASON_HEADER.into())]),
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
