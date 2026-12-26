//! Wall-clock time for decoding, driven by `cargo xtask bench ab`. The cases
//! are `decode_gungraun.rs`'s, over the same work in `support/rig.rs`.

use spate_bench::{Suite, bench_main};
use spate_core::checkpoint::AckRef;
use spate_core::config::ErrorPolicyWire;
use spate_core::deser::{Deserializer, Owned};
use spate_csv::{CsvFraming, CsvRow};
use std::cell::RefCell;

#[path = "support/corpus.rs"]
mod corpus;
#[path = "support/rig.rs"]
mod rig;

use corpus::Corpus;
use rig::{Mixed, Numeric};

/// One deserializer and what it decodes. The deserializer keeps scratch
/// buffers between payloads, so it sits in a `RefCell`.
struct State<T: Send + 'static> {
    deser: RefCell<Box<dyn Deserializer<Owned<T>>>>,
    ack: AckRef,
    payloads: Vec<Vec<u8>>,
    records: u64,
    bytes: u64,
}

fn state<T: Send + 'static>(
    corpus: &Corpus,
    deser: Box<dyn Deserializer<Owned<T>>>,
    framing: CsvFraming,
) -> State<T> {
    let payloads = rig::payloads(corpus, framing);
    State {
        deser: RefCell::new(deser),
        ack: AckRef::test_pair().0,
        payloads,
        records: corpus.records,
        bytes: corpus.bytes.len() as u64,
    }
}

fn case<T: Send + 'static>(
    suite: Suite,
    id: &str,
    build: impl Fn() -> State<T> + 'static,
) -> Suite {
    suite
        .case(
            id,
            move |digest, _seed| {
                let s = build();
                for p in &s.payloads {
                    digest.absorb("payload", p);
                }
                s
            },
            |b, s: &State<T>| {
                b.iter(|| {
                    let got = rig::decode_each(&mut **s.deser.borrow_mut(), &s.ack, &s.payloads);
                    assert_eq!(got, s.records, "the decode emitted a different count");
                    got
                });
            },
        )
        .items_of(|s: &State<T>| s.records)
        .bytes_of(|s: &State<T>| s.bytes)
        .done()
}

/// A case whose payload `deser` refuses. Its items are the corpus's
/// records, scanned and then discarded with nothing emitted, so its rate
/// reads per record of input.
fn failing_case(suite: Suite, id: &str, build: impl Fn() -> State<CsvRow> + 'static) -> Suite {
    suite
        .case(
            id,
            move |digest, _seed| {
                let s = build();
                for p in &s.payloads {
                    digest.absorb("payload", p);
                }
                s
            },
            |b, s: &State<CsvRow>| {
                b.iter(|| {
                    let got =
                        rig::decode_failing(&mut **s.deser.borrow_mut(), &s.ack, &s.payloads[0]);
                    assert_eq!(got, 0, "a failed payload emitted a record");
                    got
                });
            },
        )
        .items_of(|s: &State<CsvRow>| s.records)
        .bytes_of(|s: &State<CsvRow>| s.bytes)
        .done()
}

fn rows(suite: Suite, build: fn() -> Corpus, framing: CsvFraming, id: &str) -> Suite {
    case(suite, id, move || {
        let c = build();
        state(&c, rig::rows(&c, framing), framing)
    })
}

fn suite() -> Suite {
    let mut suite = spate_bench::suite("spate-csv");
    for build in [
        corpus::numeric as fn() -> Corpus,
        corpus::mixed,
        corpus::quoted,
        corpus::text,
        corpus::wide_tsv,
        corpus::worst,
    ] {
        let id = format!("rows_{}", build().name);
        suite = rows(suite, build, CsvFraming::Document, &id);
    }
    let suite = rows(
        suite,
        corpus::mixed,
        CsvFraming::Single,
        "rows_single_mixed",
    );
    let suite = rows(
        suite,
        corpus::sparse,
        CsvFraming::Single,
        "rows_single_sparse",
    );
    let suite = case(suite, "typed_numeric_document", || {
        state(
            &corpus::numeric(),
            rig::typed::<Numeric>(CsvFraming::Document),
            CsvFraming::Document,
        )
    });
    let suite = case(suite, "typed_numeric_single", || {
        state(
            &corpus::numeric(),
            rig::typed::<Numeric>(CsvFraming::Single),
            CsvFraming::Single,
        )
    });
    let suite = case(suite, "typed_mixed_document", || {
        state(
            &corpus::mixed(),
            rig::typed::<Mixed>(CsvFraming::Document),
            CsvFraming::Document,
        )
    });
    let suite = case(suite, "typed_mixed_quoted", || {
        state(
            &corpus::quoted(),
            rig::typed::<Mixed>(CsvFraming::Document),
            CsvFraming::Document,
        )
    });
    let suite = case(suite, "rows_mixed_fail", || {
        state(
            &corpus::mixed(),
            rig::rows_fail(CsvFraming::Document),
            CsvFraming::Document,
        )
    });
    let suite = failing_case(suite, "rows_mixed_fail_bad_last", || {
        let c = corpus::mixed();
        let payload = rig::bad_last(&c);
        State {
            deser: RefCell::new(rig::rows_fail(CsvFraming::Document)),
            ack: AckRef::test_pair().0,
            bytes: payload.len() as u64,
            payloads: vec![payload],
            records: c.records,
        }
    });
    case(suite, "typed_numeric_single_fail", || {
        state(
            &corpus::numeric(),
            rig::typed_on::<Numeric>(CsvFraming::Single, ErrorPolicyWire::Fail),
            CsvFraming::Single,
        )
    })
}

bench_main!(suite);
