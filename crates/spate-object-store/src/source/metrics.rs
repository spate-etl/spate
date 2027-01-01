//! Connector-owned metric families, registered through the source's
//! [`Meter`] (namespace `s3`, role `source` → `spate_s3_source_*`).
//!
//! All handles are resolved once in `attach_metrics` and cloned into the
//! lanes and fetchers; nothing resolves names on the record path. Counters are
//! incremented at batch/object/chunk boundaries per the taxonomy's
//! hot-path discipline.

use crate::source::config::COMPONENT_TYPE;
use spate_core::metrics::names::L_REASON;
use spate_core::metrics::{Counter, Gauge, Meter};
use spate_core::{metric, metric_label};

metric_label! {
    /// What kind of object-level poison a unit hit.
    pub(crate) enum PoisonKind: L_REASON {
        /// A read of an object the unit names answered `404` (deleted after it
        /// was listed or announced), or a listed key is not a valid object path.
        NotFound = "not_found",
        /// The object's content changed under its pin: a failed `If-Match`
        /// precondition, or content that no longer matches committed progress.
        EtagDrift = "etag_drift",
        /// The object's content cannot be decoded (corrupt, truncated, over
        /// the per-object record limit, or unverifiable without an ETag).
        Undecodable = "undecodable",
        /// Reads kept failing past the attempt budget.
        RetriesExhausted = "retries_exhausted",
    }
}

metric! {
    in COMPONENT_TYPE.source;

    /// Objects that the source read to the end. An object that is cut counts
    /// once for each range.
    OBJECTS_COMPLETED_TOTAL: CounterFamily<()> = "objects_completed_total";

    /// Objects that the open lanes of this worker have not read to the end. An
    /// object that is cut counts once for each range.
    REMAINING_OBJECTS: GaugeFamily<()> = "remaining_objects";

    /// Bytes read from the store, before decompression.
    BYTES_READ_TOTAL: CounterFamily<()> = "bytes_read_total";

    /// Bytes that the framer received, after decompression.
    BYTES_DECODED_TOTAL: CounterFamily<()> = "bytes_decoded_total";

    /// Times that the source tried a GET or HEAD of an object again after a
    /// failure. The retries inside the S3 client do not count.
    GET_RETRIES_TOTAL: CounterFamily<()> = "get_retries_total";

    /// Objects that the source tried to read and could not. An object that is
    /// cut counts once for each range that fails.
    OBJECTS_FAILED_TOTAL: CounterFamily<PoisonKind> = "objects_failed_total";

    /// Objects that were overwritten before or during the read. It counts only
    /// an object that came from a notification with no version.
    OBJECTS_OVERWRITTEN_TOTAL: CounterFamily<()> = "objects_overwritten_total";

    /// Overwritten objects that the source did not publish to the feed again,
    /// because they reached the limit. Their new content can be lost.
    OVERWRITES_DROPPED_TOTAL: CounterFamily<()> = "overwrites_dropped_total";
}

/// Pre-registered `spate_s3_source_*` handles.
#[derive(Clone, Debug)]
pub(crate) struct S3SourceMetrics {
    objects_completed: Counter,
    remaining_objects: Gauge,
    bytes_decoded: Counter,
    objects_overwritten: Counter,
    overwrites_dropped: Counter,
    /// One handle per [`PoisonKind`].
    objects_failed_not_found: Counter,
    objects_failed_etag_drift: Counter,
    objects_failed_undecodable: Counter,
    objects_failed_retries_exhausted: Counter,
    /// The handles the fetcher task counts into. The lane counts bytes read
    /// through them too.
    fetch: FetchCounters,
}

impl S3SourceMetrics {
    /// Resolve every family under the runtime-minted scope. Build-time
    /// only.
    pub(crate) fn new(meter: &Meter) -> S3SourceMetrics {
        let failed = |kind| meter.counter(&OBJECTS_FAILED_TOTAL, kind);
        S3SourceMetrics {
            objects_completed: meter.counter(&OBJECTS_COMPLETED_TOTAL, ()),
            remaining_objects: meter.gauge(&REMAINING_OBJECTS, ()),
            bytes_decoded: meter.counter(&BYTES_DECODED_TOTAL, ()),
            objects_overwritten: meter.counter(&OBJECTS_OVERWRITTEN_TOTAL, ()),
            overwrites_dropped: meter.counter(&OVERWRITES_DROPPED_TOTAL, ()),
            objects_failed_not_found: failed(PoisonKind::NotFound),
            objects_failed_etag_drift: failed(PoisonKind::EtagDrift),
            objects_failed_undecodable: failed(PoisonKind::Undecodable),
            objects_failed_retries_exhausted: failed(PoisonKind::RetriesExhausted),
            fetch: FetchCounters {
                get_retries: meter.counter(&GET_RETRIES_TOTAL, ()),
                bytes_read: meter.counter(&BYTES_READ_TOTAL, ()),
            },
        }
    }

    /// The handles a fetcher task counts into.
    pub(crate) fn fetch_counters(&self) -> FetchCounters {
        self.fetch.clone()
    }

    /// Count one object, or byte range of one, framed and handed on.
    pub(crate) fn object_completed(&self) {
        self.objects_completed.increment(1);
    }

    /// Raise `remaining_objects` by the `objects` a lane opens with.
    pub(crate) fn remaining_objects_added(&self, objects: u64) {
        self.remaining_objects.increment(objects as f64);
    }

    /// Lower `remaining_objects` by `objects` completed or taken back.
    pub(crate) fn remaining_objects_settled(&self, objects: u64) {
        self.remaining_objects.decrement(objects as f64);
    }

    /// Count `bytes` read from the store.
    pub(crate) fn bytes_read(&self, bytes: u64) {
        self.fetch.read(bytes);
    }

    /// Count `bytes` the framer received after decompression. The bytes that a
    /// range read trims never reach the framer, so only `bytes_read` has them.
    pub(crate) fn bytes_decoded(&self, bytes: u64) {
        self.bytes_decoded.increment(bytes);
    }

    /// Count one key whose read an overwrite cut short.
    pub(crate) fn object_overwritten(&self) {
        self.objects_overwritten.increment(1);
    }

    /// Count one overwritten key acknowledged at the re-enqueue cap.
    pub(crate) fn overwrite_dropped(&self) {
        self.overwrites_dropped.increment(1);
    }

    /// Count one object, or byte range of one, that failed its unit for
    /// `kind`, on its pre-registered handle.
    pub(crate) fn object_failed(&self, kind: PoisonKind) {
        let counter = match kind {
            PoisonKind::NotFound => &self.objects_failed_not_found,
            PoisonKind::EtagDrift => &self.objects_failed_etag_drift,
            PoisonKind::Undecodable => &self.objects_failed_undecodable,
            PoisonKind::RetriesExhausted => &self.objects_failed_retries_exhausted,
        };
        counter.increment(1);
    }
}

/// The handles a fetcher task counts into, cloned into each one.
#[derive(Clone, Debug)]
pub(crate) struct FetchCounters {
    get_retries: Counter,
    bytes_read: Counter,
}

impl FetchCounters {
    /// Wrap handles a test observes.
    #[cfg(test)]
    pub(crate) fn from_handles(get_retries: Counter, bytes_read: Counter) -> FetchCounters {
        FetchCounters {
            get_retries,
            bytes_read,
        }
    }

    /// Count one GET or HEAD attempt beyond the first.
    pub(crate) fn get_retried(&self) {
        self.get_retries.increment(1);
    }

    /// Count `bytes` read from the store.
    pub(crate) fn read(&self, bytes: u64) {
        self.bytes_read.increment(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::testutil::source_metrics;
    use spate_core::metrics::MetricLabel as _;
    use spate_test::render_metrics;

    /// Each family renders under its exported name with what was counted
    /// through its method.
    #[test]
    fn every_family_renders_under_its_exported_name() {
        let rendered = render_metrics(|| {
            let metrics = source_metrics("metrics", "families");
            metrics.object_completed();
            metrics.remaining_objects_added(7);
            metrics.remaining_objects_settled(2);
            metrics.bytes_read(11);
            metrics.fetch_counters().read(2);
            metrics.bytes_decoded(17);
            metrics.object_overwritten();
            metrics.overwrite_dropped();
            metrics.overwrite_dropped();
            let fetch = metrics.fetch_counters();
            for _ in 0..3 {
                fetch.get_retried();
            }
            for (kind, times) in [
                (PoisonKind::NotFound, 1),
                (PoisonKind::EtagDrift, 2),
                (PoisonKind::Undecodable, 3),
                (PoisonKind::RetriesExhausted, 4),
            ] {
                for _ in 0..times {
                    metrics.object_failed(kind);
                }
            }
        });
        let labels = r#"pipeline="metrics",component="families",component_type="s3""#;
        let mut want: Vec<String> = [
            ("objects_completed_total", 1),
            ("remaining_objects", 5),
            ("bytes_read_total", 13),
            ("bytes_decoded_total", 17),
            ("objects_overwritten_total", 1),
            ("overwrites_dropped_total", 2),
            ("get_retries_total", 3),
        ]
        .iter()
        .map(|(name, value)| format!("spate_s3_source_{name}{{{labels}}} {value}"))
        .collect();
        for (kind, value) in [
            (PoisonKind::NotFound, 1),
            (PoisonKind::EtagDrift, 2),
            (PoisonKind::Undecodable, 3),
            (PoisonKind::RetriesExhausted, 4),
        ] {
            want.push(format!(
                r#"spate_s3_source_objects_failed_total{{{labels},reason="{}"}} {value}"#,
                kind.value()
            ));
        }
        for line in want {
            assert!(
                rendered.lines().any(|rendered_line| rendered_line == line),
                "missing {line} in:\n{rendered}"
            );
        }
    }

    /// Pins that `/metrics` describes each family of the source.
    #[test]
    fn every_family_has_a_description() {
        let rendered = render_metrics(|| drop(source_metrics("metrics", "described")));
        let of = |keyword: &str| {
            let mut names: Vec<&str> = rendered
                .lines()
                .filter_map(|l| l.strip_prefix(keyword)?.split(' ').next())
                .collect();
            names.sort_unstable();
            names
        };
        let described = of("# HELP ");
        assert_eq!(described.len(), 8, "{rendered}");
        assert_eq!(described, of("# TYPE "));
    }
}
