//! Wall-clock time for encoding, driven by `cargo xtask bench ab`.
//!
//! One iteration writes 10,000 records through one `CsvEncoder` into a buffer
//! already sized for them. That is the region `encode_gungraun.rs` counts,
//! over the same records from `support/encode_rig.rs`.
//!
//! The corpus digest covers the records each case encodes. The encoded bytes
//! stay out of it, so two builds that write a record differently still
//! compare.
//!
//! A case may report no `peak_rss_bytes`. The metric is present only when a
//! run takes the process above the memory its setup left resident, and the
//! encoder allocates nothing once its buffer is sized. The report then lists
//! it as not comparable.
//!
//! # Cases
//!
//! - `encode_csv_events` and `encode_tsv_events`: a flat typed record of
//!   integers, short text, a float, a bool and an optional field, with nothing
//!   to quote or escape.
//! - `encode_csv_text` and `encode_tsv_text`: an id and about 500 bytes of
//!   text that every record has to quote (CSV) or escape (TSV).
//!
//! The counted cases carry the same names without the prefix.
//!
//! Run: `cargo xtask bench ab --ref main --package spate-csv --filter encode_`

use serde::Serialize;
use spate_bench::{Suite, bench_main};
use std::cell::RefCell;

#[path = "support/encode_rig.rs"]
mod encode_rig;

use encode_rig::{RECORDS, Rig, articles, csv, encode_run, events, tsv};

/// A case encoding every record once per iteration through the rig `make`
/// builds.
fn case<T: Serialize + Send + 'static>(
    suite: Suite,
    id: &str,
    records: fn() -> Vec<T>,
    make: fn(Vec<T>) -> Rig<T>,
) -> Suite {
    suite
        .case(
            id,
            move |corpus, _seed| {
                let records = records();
                for record in &records {
                    let record = serde_json::to_vec(record).expect("the record serializes");
                    corpus.absorb("record", &record);
                }
                RefCell::new(make(records))
            },
            |b, rig: &RefCell<Rig<T>>| {
                let mut rig = rig.borrow_mut();
                b.iter(|| {
                    let got = encode_run(&mut rig);
                    assert_eq!(got, RECORDS, "a record failed to encode");
                    got
                });
            },
        )
        .items(RECORDS as u64)
        .done()
}

fn suite() -> Suite {
    let suite = spate_bench::suite("spate-csv");
    let suite = case(suite, "encode_csv_events", events, csv);
    let suite = case(suite, "encode_tsv_events", events, tsv);
    let suite = case(suite, "encode_csv_text", articles, csv);
    case(suite, "encode_tsv_text", articles, tsv)
}

bench_main!(suite);
