//! Wall-clock cases for the sink writer's batch preparation.
//!
//! One iteration prepares one sealed batch of 10,000 messages through
//! `bench_seams::prepare_batch`: it parses the frame back into messages and
//! builds each message's librdkafka header list. That is the region
//! `prepare_gungraun.rs` counts, over the same batches from
//! `support/prepare_rig.rs`.
//!
//! The send is left out, because it needs a broker. `produce_wall.rs` times
//! the preparation and the send together against librdkafka's mock cluster.
//!
//! `prepare_keyless` and `prepare_keyed` often report no `peak_rss_bytes`. The
//! metric is present only when a run takes the process above the memory its
//! setup left resident, and these cases allocate little. The report then lists
//! it as not comparable.
//!
//! # Cases
//!
//! - `prepare_keyless`: 512-byte payloads, no key and no headers.
//! - `prepare_keyed`: adds a 16-byte key per message.
//! - `prepare_stamped_headers`: `prepare_keyless` with four headers per
//!   message, each copied into the list librdkafka allocates.
//!
//! The counted cases carry the same names without the prefix.
//!
//! Run: `cargo xtask bench ab --ref main --package spate-kafka --filter prepare_`

use spate_bench::{Suite, bench_main};

#[expect(dead_code, reason = "only the rigs that frame a batch are used here")]
#[path = "support/encode_rig.rs"]
mod encode_rig;
#[path = "support/messages.rs"]
mod messages;
#[path = "support/prepare_rig.rs"]
mod prepare_rig;

use messages::RECORDS;
use prepare_rig::{Batch, prepare_run};

/// A case preparing the batch `make` builds once per iteration.
fn case(suite: Suite, id: &str, make: fn() -> Batch) -> Suite {
    suite
        .case(
            id,
            move |corpus, _seed| {
                let batch = make();
                for frame in &batch.frames {
                    corpus.absorb("frame", frame);
                }
                batch
            },
            |b, batch: &Batch| {
                b.iter(|| {
                    let got = prepare_run(batch);
                    assert_eq!(got, batch.expected, "counts moved");
                    got
                });
            },
        )
        .items(RECORDS as u64)
        .done()
}

fn suite() -> Suite {
    let suite = spate_bench::suite("spate-kafka");
    let suite = case(suite, "prepare_keyless", prepare_rig::keyless);
    let suite = case(suite, "prepare_keyed", prepare_rig::keyed);
    case(suite, "prepare_stamped_headers", prepare_rig::stamped)
}

bench_main!(suite);
