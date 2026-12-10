//! Allocation snapshot of encoding, compared by `cargo xtask bench alloc`
//! against `benches/alloc/encode_alloc.<arm>.<arch>.tsv`.
//!
//! Each case drives the same rig and the same `encode_run` region the
//! counted tier in `encode_gungraun.rs` measures, under the same case names.
//! The rig runs once uncounted when it is built, so the output buffer is
//! already sized: every case should ask for nothing.

use spate_test_support::alloc::{Counting, main_with};

#[path = "support/encode_rig.rs"]
mod encode_rig;

use encode_rig::{RECORDS, articles, csv, encode_run, events, tsv};

#[global_allocator]
static ALLOC: Counting = Counting;

fn main() {
    main_with(|report| {
        let mut r = csv(events());
        report.case("csv_events", || {
            assert_eq!(encode_run(&mut r), RECORDS, "a record failed to encode");
        });
        let mut r = tsv(events());
        report.case("tsv_events", || {
            assert_eq!(encode_run(&mut r), RECORDS, "a record failed to encode");
        });
        let mut r = csv(articles());
        report.case("csv_text", || {
            assert_eq!(encode_run(&mut r), RECORDS, "a record failed to encode");
        });
        let mut r = tsv(articles());
        report.case("tsv_text", || {
            assert_eq!(encode_run(&mut r), RECORDS, "a record failed to encode");
        });
    });
}
