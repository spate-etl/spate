//! A pipeline that feeds zero-width item claims to the high-water allocator,
//! shared by the items tests of the value and serde paths. Each of those is a
//! binary of its own, because the allocator is process-wide.

#[path = "../peaks/mod.rs"]
mod peaks;

use peaks::{peaks, zig};
use spate_avro::AvroFormat;
use spate_core::deser::{Deserializer, Owned};

/// An array of arrays of a record with no fields: each item costs no bytes.
pub(crate) const GROUPS: &str = r#"{"type":"record","name":"Batch","fields":[{"name":"groups","type":{"type":"array","items":{"type":"array","items":{"type":"record","name":"Tick","fields":[]}}}}]}"#;

/// A datum of `groups` inner arrays, each one block claiming `ticks` ticks: a
/// few bytes per group.
fn batch(groups: i64, ticks: i64) -> Vec<u8> {
    let mut datum = zig(groups);
    for _ in 0..groups {
        datum.extend(zig(ticks));
        datum.push(0x00);
    }
    datum.push(0x00);
    datum
}

/// The per-datum item budget's floor: a short datum may claim this many
/// items in all, here one group and its ticks.
pub(crate) const ADMITTED_TICKS: i64 = (1 << 16) - 1;

/// What one items run measured.
pub(crate) struct ItemsRun {
    /// Peak heap growth while 1 group claiming 2^20 ticks went through.
    pub(crate) one: usize,
    /// The same for 10 such groups.
    pub(crate) ten: usize,
    /// The same for one group of [`ADMITTED_TICKS`] ticks.
    pub(crate) admitted: usize,
    /// The tick count of each record the sink was written.
    pub(crate) delivered: Vec<u64>,
}

/// Push the two claims and the admitted datum through a pipeline built on
/// `build`'s deserializer, whose chain maps each record to its tick count.
pub(crate) fn run<T, D>(build: impl FnOnce(&AvroFormat) -> D, ticks: fn(&T) -> u64) -> ItemsRun
where
    T: Send + 'static,
    D: Deserializer<Owned<T>> + Clone + Send + 'static,
{
    let datums = [(1, 1 << 20), (10, 1 << 20), (1, ADMITTED_TICKS)].map(|(g, t)| batch(g, t));
    let (peaks, delivered) = peaks(GROUPS, build, ticks, &datums);
    let [one, ten, admitted] = peaks[..] else {
        unreachable!()
    };
    ItemsRun {
        one,
        ten,
        admitted,
        delivered,
    }
}

/// The claims are refused without growing the heap with them, and the datum
/// at the budget is delivered within a bounded growth.
pub(crate) fn assert_bounded(run: &ItemsRun) {
    let ItemsRun {
        one,
        ten,
        admitted,
        delivered,
    } = run;
    assert!(
        *ten <= one + (1 << 20),
        "peak heap growth {one} bytes for 1 group, {ten} bytes for 10: it grows with the claim"
    );
    assert_eq!(
        delivered,
        &[ADMITTED_TICKS.cast_unsigned()],
        "only the datum within the budget is delivered"
    );
    assert!(
        *admitted < 8 << 20,
        "peak heap growth {admitted} bytes for {ADMITTED_TICKS} ticks"
    );
}
