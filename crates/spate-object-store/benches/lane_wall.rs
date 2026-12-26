//! Wall time for the S3 source's lane poll.
//!
//! The wall-clock half of what `lane_gungraun.rs` counts, over the same rig,
//! `support/lane_rig.rs`. Each iteration drains one lane of 2,048 NDJSON
//! records, up to 512 per poll, the `RuntimeOptions` default. The lane's
//! channel holds every object before the region opens, so no poll waits on a
//! fetch. No object store or network is involved.
//!
//! # Cases
//!
//! - `lane_one_object`: one object, so the time is the per-record cost.
//! - `lane_small_objects`: 256 objects of 8 records, so each poll spans 64
//!   objects and the per-object cost shows.
//!
//! No counted case is left out. `lane_small_objects` took about 50% longer
//! than `lane_one_object`, in wall time and in CPU time, against the driver's
//! 5% floor (medians of 12 runs each on a busy 18-core Apple silicon laptop).
//!
//! # Reading these numbers
//!
//! - The region holds the lane's polls: framing each object, holding each
//!   record for its batch, `next_payload` for each record, each batch's ack,
//!   and the closing poll that takes the last object's end. It also holds
//!   freeing the bytes of every object but the last, which drop with the lane
//!   outside the region. `lane_one_object` therefore times no such free.
//! - `cpu_ns_per_iter` and the allocation figures read the whole process, so
//!   they carry the runtime worker each lane keeps. The workers are idle, and
//!   one still starting when the region opens adds a fraction of an allocation
//!   per drain.
//! - Framing runs through `spate-json`'s JSON Lines framer, a dev-dependency,
//!   so a change to that framer shows up here too. The `frame_plain_whole`
//!   case in `framing_wall.rs` times that framing without the lane.
//!
//! The iteration count is pinned at `DRAINS`, because a drain consumes its
//! lane and every lane of a region is built before it opens.
//!
//! Run: `cargo xtask bench ab --ref main --package spate-object-store --filter lane_`

use spate_bench::{Suite, bench_main};

#[path = "support/absorb.rs"]
mod absorb;
#[path = "support/framing_rig.rs"]
mod framing_rig;
#[expect(dead_code, reason = "the cases come from `CASES`, not by name")]
#[path = "support/lane_rig.rs"]
mod lane_rig;
#[path = "support/ndjson.rs"]
mod ndjson;

use lane_rig::{Case, MAX_RECORDS, RECORDS, Rig};

/// Drains in one region. Each holds a runtime thread and about 570 KB of
/// object bytes, all at once.
const DRAINS: u64 = 16;

fn case(suite: Suite, case: &'static Case) -> Suite {
    suite
        .case(
            &format!("lane_{}", case.id),
            |corpus, _seed| {
                let compression = format!("{:?}", lane_rig::COMPRESSION);
                corpus.absorb("compression", compression.as_bytes());
                corpus.absorb("max_record_bytes", &ndjson::MAX_RECORD_BYTES.to_le_bytes());
                corpus.absorb("max_records", &MAX_RECORDS.to_le_bytes());
                absorb::absorb_objects(corpus, &case.objects());
            },
            |b, ()| {
                b.iter_batched(
                    |_| Rig::new(case),
                    // The rig is returned so the lane and its runtime drop
                    // outside the region.
                    |mut rig| (rig.drain(MAX_RECORDS), rig),
                );
            },
        )
        .iters(DRAINS)
        .items(RECORDS as u64)
        .done()
}

fn suite() -> Suite {
    lane_rig::CASES
        .iter()
        .fold(spate_bench::suite("spate-object-store"), case)
}

bench_main!(suite);
