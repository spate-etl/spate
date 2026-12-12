//! Allocation snapshots for decoding, compared by `cargo xtask bench alloc`
//! against `benches/alloc/decode_alloc.<arm>.<arch>.tsv`.
//!
//! Each case runs one warm pass first, so the figures are the steady state:
//! what a deserializer that has already grown its buffers asks for per
//! payload. A typed record of numbers asks for nothing; a `CsvRow` and a
//! record holding `String`s ask for their own storage.
//!
//! The `_fail` cases decode under `on_error: fail`, which holds a payload's
//! records in a buffer until the last one decodes. Against the same case
//! under `skip`, the difference is that buffer. `_fail_bad_last` breaks the
//! last record, so the buffer fills and is dropped with nothing emitted.

use spate_core::checkpoint::AckRef;
use spate_core::config::ErrorPolicyWire;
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
            "rows_mixed_document_fail",
            &mixed,
            rig::rows_fail(CsvFraming::Document),
            CsvFraming::Document,
        );
        failing_case(
            report,
            "rows_mixed_document_fail_bad_last",
            &rig::bad_last(&mixed),
            rig::rows_fail(CsvFraming::Document),
        );
        case::<Numeric>(
            report,
            "typed_numeric_single_fail",
            &numeric,
            rig::typed_on(CsvFraming::Single, ErrorPolicyWire::Fail),
            CsvFraming::Single,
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
    let payloads = rig::payloads(corpus, framing);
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

/// One warm pass, then the counted one, over a payload `deser` refuses.
fn failing_case<T: Send + 'static>(
    report: &mut Report,
    name: &str,
    payload: &[u8],
    mut deser: Box<dyn Deserializer<Owned<T>>>,
) {
    let (ack, _rx) = AckRef::test_pair();
    assert_eq!(rig::decode_failing(&mut *deser, &ack, payload), 0);
    report.case(name, || {
        assert_eq!(rig::decode_failing(&mut *deser, &ack, payload), 0);
    });
}
