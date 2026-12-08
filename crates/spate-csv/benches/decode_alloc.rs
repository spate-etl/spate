//! Allocation snapshots for decoding, compared by `cargo xtask bench alloc`
//! against `benches/alloc/decode_alloc.<arm>.<arch>.tsv`.
//!
//! Each case runs one warm pass first, so the figures are the steady state:
//! what a deserializer that has already grown its buffers asks for per
//! payload. A typed record of numbers asks for nothing; a `CsvRow` and a
//! record holding `String`s ask for their own storage.

use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, Owned};
use spate_csv::{CsvFraming, CsvRow};
use spate_test_support::alloc::{Report, main_with};

#[global_allocator]
static ALLOC: spate_test_support::alloc::Counting = spate_test_support::alloc::Counting;

#[path = "support/corpus.rs"]
mod corpus;
#[path = "support/rig.rs"]
mod rig;

use corpus::Corpus;
use rig::{Mixed, Numeric};

fn main() {
    main_with(|report| {
        let numeric = corpus::numeric();
        let mixed = corpus::mixed();
        let wide = corpus::wide_tsv();
        case::<Numeric>(
            report,
            "typed_numeric_document",
            &numeric,
            rig::typed(CsvFraming::Document),
            CsvFraming::Document,
        );
        case::<Numeric>(
            report,
            "typed_numeric_single",
            &numeric,
            rig::typed(CsvFraming::Single),
            CsvFraming::Single,
        );
        case::<Mixed>(
            report,
            "typed_mixed_document",
            &mixed,
            rig::typed(CsvFraming::Document),
            CsvFraming::Document,
        );
        case::<CsvRow>(
            report,
            "rows_mixed_document",
            &mixed,
            rig::rows(&mixed, CsvFraming::Document),
            CsvFraming::Document,
        );
        case::<CsvRow>(
            report,
            "rows_wide_tsv_document",
            &wide,
            rig::rows(&wide, CsvFraming::Document),
            CsvFraming::Document,
        );
        report.case("frame_mixed", || {
            assert_eq!(rig::frame(&mixed).0, mixed.records);
        });
    });
}

/// One warm pass, then the counted one.
fn case<T: Send + 'static>(
    report: &mut Report,
    name: &str,
    corpus: &Corpus,
    mut deser: Box<dyn Deserializer<Owned<T>>>,
    framing: CsvFraming,
) {
    let payloads = match framing {
        CsvFraming::Document => vec![corpus.bytes.clone()],
        _ => rig::records(corpus),
    };
    let (ack, _rx) = AckRef::test_pair();
    assert_eq!(
        rig::decode_each(&mut *deser, &ack, &payloads),
        corpus.records
    );
    report.case(name, || {
        assert_eq!(
            rig::decode_each(&mut *deser, &ack, &payloads),
            corpus.records
        );
    });
}
