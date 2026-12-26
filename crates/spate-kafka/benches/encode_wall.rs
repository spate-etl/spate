//! Wall-clock cases for the record-to-message encode path.
//!
//! One iteration encodes 10,000 records through one `KafkaEncoder` into a
//! buffer already sized for them. That is the region `encode_gungraun.rs`
//! counts, driven through `support/encode_rig.rs` over the corpora of
//! `support/messages.rs`, so both tiers encode identical bytes.
//!
//! This is the pipeline thread's half of the sink. A shard worker then parses
//! the frame and builds each header list, which `prepare_wall.rs` times.
//!
//! The corpus digest covers the records each case encodes. The encoded frame
//! stays out of it, so two builds that frame a message differently still
//! compare.
//!
//! # Cases
//!
//! - `encode_bytes_keyless`: a 512-byte payload, no key and no headers.
//! - `encode_bytes_keyed`: adds a 16-byte key taken from the payload.
//! - `encode_stamped_headers`: `encode_bytes_keyless` with four headers per
//!   message.
//! - `encode_stamped_over_limit`: the same stamped messages under a size limit
//!   the headers push them past. Every record is refused, and each refusal
//!   formats its error.
//! - `encode_json_typed` and `encode_json_typed_simd`: a struct of short
//!   strings and numbers, through `serde_json` and through `simd-json`.
//! - `encode_json_text` and `encode_json_text_simd`: records that are mostly
//!   one long text field, through each serializer.
//!
//! The counted cases carry the same names without the prefix.
//!
//! Run: `cargo xtask bench ab --ref main --package spate-kafka --filter encode_`

use serde::Serialize;
use spate_bench::{Corpus, Suite, bench_main};
use spate_core::deser::Owned;
use spate_kafka::MessageEncoder;
use std::cell::RefCell;

#[path = "support/encode_rig.rs"]
mod encode_rig;
#[path = "support/messages.rs"]
mod messages;

use encode_rig::{Rig, encode_run};
use messages::RECORDS;

/// Folds the passthrough payloads into the corpus.
fn payloads(corpus: &mut Corpus) {
    for payload in messages::payloads(RECORDS) {
        corpus.absorb("payload", &payload);
    }
}

/// Folds typed records into the corpus.
fn typed<T: Serialize>(corpus: &mut Corpus, records: &[T]) {
    let records = serde_yaml::to_string(records).expect("the records serialize");
    corpus.absorb("records", records.as_bytes());
}

fn events(corpus: &mut Corpus) {
    typed(corpus, &messages::events(RECORDS));
}

fn articles(corpus: &mut Corpus) {
    typed(corpus, &messages::articles(RECORDS));
}

/// A case encoding every record once per iteration through the rig `make`
/// builds, which must accept `accepted` of them.
fn case<T, M>(
    suite: Suite,
    id: &str,
    absorb: fn(&mut Corpus),
    make: fn() -> Rig<T, M>,
    accepted: usize,
) -> Suite
where
    T: Send + 'static,
    M: MessageEncoder<Owned<T>> + 'static,
{
    suite
        .case(
            id,
            move |corpus, _seed| {
                absorb(corpus);
                RefCell::new(make())
            },
            // The routine gets the setup's state by shared reference, and
            // encoding writes into the rig's buffer.
            move |b, rig: &RefCell<Rig<T, M>>| {
                let mut rig = rig.borrow_mut();
                b.iter(|| {
                    let got = encode_run(&mut rig);
                    assert_eq!(got, accepted, "the accepted count moved");
                    got
                });
            },
        )
        .items(RECORDS as u64)
        .done()
}

fn suite() -> Suite {
    let suite = spate_bench::suite("spate-kafka");
    let suite = case(
        suite,
        "encode_bytes_keyless",
        payloads,
        encode_rig::bytes_keyless,
        RECORDS,
    );
    let suite = case(
        suite,
        "encode_bytes_keyed",
        payloads,
        encode_rig::bytes_keyed,
        RECORDS,
    );
    let suite = case(
        suite,
        "encode_stamped_headers",
        payloads,
        encode_rig::stamped_headers,
        RECORDS,
    );
    let suite = case(
        suite,
        "encode_stamped_over_limit",
        payloads,
        encode_rig::stamped_over_limit,
        0,
    );
    let suite = case(
        suite,
        "encode_json_typed",
        events,
        encode_rig::json_typed,
        RECORDS,
    );
    let suite = case(
        suite,
        "encode_json_typed_simd",
        events,
        encode_rig::json_typed_simd,
        RECORDS,
    );
    let suite = case(
        suite,
        "encode_json_text",
        articles,
        encode_rig::json_text,
        RECORDS,
    );
    case(
        suite,
        "encode_json_text_simd",
        articles,
        encode_rig::json_text_simd,
        RECORDS,
    )
}

bench_main!(suite);
