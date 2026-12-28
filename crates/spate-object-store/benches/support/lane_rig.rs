//! The lane rig `lane_gungraun.rs` counts, `lane_wall.rs` times and
//! `tests/bench_fixtures.rs` checks: an `ObjectLane` from
//! `bench_seams::fed_lane`, whose channel already holds every object of its
//! case, and the drain they all run.
//!
//! Included with `#[path]`. Each includer also declares `mod framing_rig` and
//! `mod ndjson`.

use crate::{framing_rig, ndjson};
use bytes::Bytes;
use spate_core::record::RawPayload;
use spate_core::source::{PayloadBatch as _, SourceLane as _};
use spate_object_store::s3::bench_seams::fed_lane;
use spate_object_store::{ObjectCompression, ObjectLane};
use spate_test::HANG;
use std::any::Any;
use std::time::Duration;

/// Records each case holds, across all its objects.
pub(crate) const RECORDS: usize = 2_048;

/// Records per poll, the `RuntimeOptions` default.
pub(crate) const MAX_RECORDS: usize = 512;

/// How every case's objects are stored.
pub(crate) const COMPRESSION: ObjectCompression = ObjectCompression::None;

/// One case: [`RECORDS`] split evenly over `objects`.
pub(crate) struct Case {
    pub(crate) id: &'static str,
    pub(crate) objects: usize,
}

impl Case {
    /// Records in each of the case's objects.
    pub(crate) fn records_per_object(&self) -> usize {
        RECORDS / self.objects
    }

    /// The case's objects, `(key, chunks)`, numbering records across them.
    pub(crate) fn objects(&self) -> Vec<(String, Vec<Bytes>)> {
        let each = self.records_per_object();
        (0..self.objects)
            .map(|o| {
                let key = format!("orders/part-{o:05}.ndjson");
                (key, ndjson::chunks(&ndjson::body(o * each, each)))
            })
            .collect()
    }
}

/// Every case. `one_object` carries the per-record cost; in
/// `small_objects` each poll also spans 64 objects, so the per-object cost
/// shows.
pub(crate) const CASES: [Case; 2] = [
    Case {
        id: "one_object",
        objects: 1,
    },
    Case {
        id: "small_objects",
        objects: 256,
    },
];

const _: () = assert!(RECORDS.is_multiple_of(CASES[1].objects));

/// The case named `id` in [`CASES`].
///
/// # Panics
///
/// When no case has that id.
pub(crate) fn case(id: &str) -> &'static Case {
    CASES
        .iter()
        .find(|case| case.id == id)
        .unwrap_or_else(|| panic!("no lane case {id:?}"))
}

/// What one drain did: its polls, and the payloads it read with their bytes
/// and object keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Drained {
    pub(crate) polls: usize,
    pub(crate) payloads: usize,
    pub(crate) bytes: usize,
    pub(crate) object_bytes: usize,
}

impl Drained {
    /// Read `payload` as the measured drain does: its bytes and its object.
    fn add(&mut self, payload: &RawPayload<'_>) {
        self.payloads += 1;
        self.bytes += payload.bytes.len();
        self.object_bytes += payload.attributes.object().map_or(0, str::len);
    }
}

/// A lane fed one case's objects. The lane is declared first, so it drops
/// before the runtime its fetcher runs on.
pub(crate) struct Rig {
    lane: ObjectLane,
    _kept: Box<dyn Any + Send>,
}

impl Rig {
    /// A lane whose channel holds every object of `case`, uncompressed.
    pub(crate) fn new(case: &Case) -> Rig {
        let (lane, kept) = fed_lane(COMPRESSION, framing_rig::make_framer(), &case.objects());
        Rig { lane, _kept: kept }
    }

    /// The measured work: poll at most `max_records` at a time until every
    /// record is read, then once more for the last object's end.
    ///
    /// A poll that fills its batch returns before it takes the end that
    /// follows the last record, so without the closing poll a case would
    /// leave its last object open.
    ///
    /// # Panics
    ///
    /// If a poll fails, or the lane stays empty for [`HANG`] before every
    /// record is read.
    pub(crate) fn drain(&mut self, max_records: usize) -> Drained {
        let mut drained = Drained::default();
        while drained.payloads < RECORDS {
            drained.polls += 1;
            let mut batch = self
                .lane
                .poll(max_records, HANG)
                .expect("poll")
                .unwrap_or_else(|| {
                    panic!(
                        "the lane read {} of {RECORDS} records and then stayed empty",
                        drained.payloads
                    )
                });
            batch.ack().accept_for_test();
            while let Some(payload) = batch.next_payload() {
                // A batch that never ends trips this before it fills memory,
                // at no cost to the release build the benches measure.
                debug_assert!(
                    drained.payloads < RECORDS,
                    "the lane yields more records than it was fed"
                );
                drained.add(&payload);
            }
        }
        drained.polls += 1;
        if let Some(mut batch) = self.lane.poll(max_records, Duration::ZERO).expect("poll") {
            batch.ack().accept_for_test();
            while let Some(payload) = batch.next_payload() {
                // A batch that never ends trips this before it fills memory,
                // at no cost to the release build the benches measure.
                debug_assert!(
                    drained.payloads < RECORDS,
                    "the lane yields more records than it was fed"
                );
                drained.add(&payload);
            }
        }
        drained
    }
}
