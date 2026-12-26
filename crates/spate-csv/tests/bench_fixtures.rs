//! The bench corpora are reproducible and are what each case claims, and
//! the work the benches measure returns what it returns once.

#[path = "../benches/support/corpus.rs"]
mod corpus;
#[path = "../benches/support/rig.rs"]
mod rig;

use spate_core::checkpoint::AckRef;
use spate_core::config::ErrorPolicyWire;
use spate_csv::{CsvField, CsvFraming, CsvRow};

/// Two builds of a corpus are the same bytes, so two bench runs measure
/// the same input.
#[test]
fn the_corpora_are_reproducible() {
    for (a, b) in corpus::all().into_iter().zip(corpus::all()) {
        assert_eq!(a.bytes, b.bytes, "{}", a.name);
        assert_eq!(a.records, b.records, "{}", a.name);
        assert!(a.bytes.len() >= corpus::TARGET_BYTES, "{}", a.name);
    }
}

/// The framer, the `Document` decode and the per-record decode each find
/// every record the generator wrote, on every corpus, and each records the
/// same fields.
#[test]
fn every_path_finds_every_record() {
    let (ack, _rx) = AckRef::test_pair();
    for c in corpus::all() {
        let (records, bytes) = rig::frame(&c);
        assert_eq!(records, c.records, "{}: framer", c.name);
        assert_eq!(bytes, c.bytes.len(), "{}: framed bytes", c.name);
        let mut doc = rig::rows(&c, CsvFraming::Document);
        assert_eq!(
            rig::decode(&mut *doc, &ack, &c.bytes),
            c.records,
            "{}: document",
            c.name
        );
        let mut single = rig::rows(&c, CsvFraming::Single);
        let framed = rig::payloads(&c, CsvFraming::Single);
        assert_eq!(framed, rig::records(&c), "{}: single payloads", c.name);
        assert_eq!(
            rig::payloads(&c, CsvFraming::Document),
            std::slice::from_ref(&c.bytes),
            "{}: document payload",
            c.name
        );
        assert_eq!(
            rig::decode_each(&mut *single, &ack, &framed),
            c.records,
            "{}: single",
            c.name
        );
    }
}

/// Decode a corpus into rows.
fn rows(c: &corpus::Corpus) -> Vec<CsvRow> {
    let deser = if c.tsv {
        rig::tsv(CsvFraming::Document).row_deserializer()
    } else {
        rig::csv(CsvFraming::Document).row_deserializer()
    };
    let mut deser = deser;
    let mut out = spate_test::EmitCollector::new();
    spate_core::deser::Deserializer::deserialize(
        &mut deser,
        &spate_test::raw_payload(&c.bytes),
        &spate_test::ack_ref(),
        &mut out,
    )
    .expect("the corpus decodes");
    out.records.into_iter().map(|r| r.payload).collect()
}

/// Each corpus has the shape its name claims.
#[test]
fn each_corpus_is_what_its_name_claims() {
    let numeric = rows(&corpus::numeric());
    assert!(numeric.iter().all(|r| r.len() == 9
        && r.iter().all(|f| {
            f.as_bytes()
                .is_some_and(|b| b.len() == 1 && b[0].is_ascii_digit())
        })));

    let sparse = corpus::sparse();
    assert!(rows(&sparse).iter().all(|r| r.len() == 2));
    let lens = || {
        sparse
            .bytes
            .split_inclusive(|&b| b == b'\n')
            .map(<[u8]>::len)
    };
    assert!(
        lens().all(|n| (16..64).contains(&n)),
        "{:?} to {:?} bytes a record",
        lens().min(),
        lens().max()
    );

    for c in [corpus::mixed(), corpus::quoted()] {
        assert!(rows(&c).iter().all(|r| r.len() == 10), "{}", c.name);
    }
    let quoted = corpus::quoted();
    assert!(
        quoted
            .bytes
            .split(|&b| b == b'\n')
            .filter(|l| !l.is_empty())
            .all(|l| l.starts_with(b"\"") && l.ends_with(b"\""))
    );

    let text = rows(&corpus::text());
    assert!(text.iter().all(|r| r.len() == 2));
    let texts: Vec<&[u8]> = text
        .iter()
        .filter_map(|r| r.get(1).and_then(CsvField::as_bytes))
        .collect();
    assert!(
        texts.iter().any(|t| t.contains(&b'\n')),
        "a quoted line feed"
    );
    assert!(
        texts
            .iter()
            .any(|t| t.windows(8).any(|w| w == b"\"quoted\"")),
        "a doubled quote"
    );
    // About 500 bytes: the generator counts escaped bytes, and a doubled quote reads as one.
    assert!(
        texts.iter().all(|t| t.len() >= 480),
        "{:?}",
        texts.iter().map(|t| t.len()).min()
    );

    let wide = rows(&corpus::wide_tsv());
    assert!(wide.iter().all(|r| r.len() == 30));
    let fields = wide.len() * 30;
    let empty = wide
        .iter()
        .flat_map(CsvRow::iter)
        .filter(|f| f.as_bytes() == Some(b""))
        .count();
    let share = empty * 100 / fields;
    assert!((65..=75).contains(&share), "about 70% empty, got {share}%");

    let worst = corpus::worst();
    assert_eq!(worst.bytes.len() as u64, worst.records * 2);
    assert!(worst.bytes.chunks(2).all(|p| p == b"1\n"));
}

/// The typed bench targets decode every record of their corpus.
#[test]
fn the_typed_targets_decode_their_corpora() {
    let (ack, _rx) = AckRef::test_pair();
    let n = corpus::numeric();
    let mut d = rig::typed::<rig::Numeric>(CsvFraming::Document);
    assert_eq!(rig::decode(&mut *d, &ack, &n.bytes), n.records);
    for c in [corpus::mixed(), corpus::quoted()] {
        let mut d = rig::typed::<rig::Mixed>(CsvFraming::Document);
        assert_eq!(
            rig::decode(&mut *d, &ack, &c.bytes),
            c.records,
            "{}",
            c.name
        );
    }
}

/// The `on_error: fail` cases: a clean payload emits every record, a
/// payload with its last record broken emits none and names that record,
/// and the measured failing work refuses a payload that decodes.
#[test]
fn the_fail_cases_emit_what_they_claim() {
    let (ack, _rx) = AckRef::test_pair();
    let mixed = corpus::mixed();
    let mut doc = rig::rows_fail(CsvFraming::Document);
    assert_eq!(rig::decode(&mut *doc, &ack, &mixed.bytes), mixed.records);

    let bad = rig::bad_last(&mixed);
    let mut out = spate_test::EmitCollector::new();
    let err = spate_core::deser::Deserializer::deserialize(
        &mut *doc,
        &spate_test::raw_payload(&bad),
        &spate_test::ack_ref(),
        &mut out,
    )
    .expect_err("the broken record fails the payload");
    assert!(out.records.is_empty(), "{} emitted", out.records.len());
    let last = format!("record {}, ", mixed.records - 1);
    assert!(err.to_string().contains(&last), "{err}");
    assert_eq!(rig::decode_failing(&mut *doc, &ack, &bad), 0);
    let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rig::decode_failing(&mut *doc, &ack, &mixed.bytes)
    }));
    assert!(
        refused.is_err(),
        "a payload that decodes was taken as refused"
    );

    let numeric = corpus::numeric();
    let mut single = rig::typed_on::<rig::Numeric>(CsvFraming::Single, ErrorPolicyWire::Fail);
    assert_eq!(
        rig::decode_each(
            &mut *single,
            &ack,
            &rig::payloads(&numeric, CsvFraming::Single)
        ),
        numeric.records
    );
    let mut out = spate_test::EmitCollector::new();
    let bare = spate_core::deser::Deserializer::deserialize(
        &mut *single,
        &spate_test::raw_payload(b"1\",2,3,4,5,6,7,8,9\n"),
        &spate_test::ack_ref(),
        &mut out,
    );
    assert!(bare.is_err(), "a bare quote under fail is refused");
    assert!(out.records.is_empty(), "{} emitted", out.records.len());
}
