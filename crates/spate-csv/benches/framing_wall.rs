//! Wall-clock time for cutting a stream into records, driven by
//! `cargo xtask bench ab`. The work is `support/rig.rs`'s `frame`, which
//! `framing_gungraun.rs` also counts.

use spate_bench::{Suite, bench_main};

#[path = "support/corpus.rs"]
mod corpus;
#[path = "support/rig.rs"]
mod rig;

use corpus::Corpus;

fn case(suite: Suite, build: fn() -> Corpus) -> Suite {
    let id = format!("frame_{}", build().name);
    suite
        .case(
            &id,
            move |digest, _seed| {
                let corpus = build();
                digest.absorb("corpus", &corpus.bytes);
                corpus
            },
            |b, corpus: &Corpus| {
                b.iter(|| {
                    let (records, bytes) = rig::frame(corpus);
                    assert_eq!(records, corpus.records, "the framing changed");
                    bytes
                });
            },
        )
        .items_of(|corpus: &Corpus| corpus.records)
        .bytes_of(|corpus: &Corpus| corpus.bytes.len() as u64)
        .done()
}

fn suite() -> Suite {
    let suite = spate_bench::suite("spate-csv");
    let suite = case(suite, corpus::numeric);
    let suite = case(suite, corpus::mixed);
    let suite = case(suite, corpus::quoted);
    let suite = case(suite, corpus::text);
    let suite = case(suite, corpus::wide_tsv);
    case(suite, corpus::worst)
}

bench_main!(suite);
