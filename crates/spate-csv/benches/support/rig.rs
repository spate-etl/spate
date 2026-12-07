//! The work every bench tier drives, so the region one tier counts is the
//! region another times.
//!
//! Included with `#[path]`: a bench target is its own crate, so two targets
//! agree on what they measure only by compiling the same source.

#![allow(dead_code, reason = "each bench target uses a different subset")]

use super::corpus::Corpus;
use serde::de::DeserializeOwned;
use spate_core::checkpoint::AckRef;
use spate_core::deser::{Deserializer, EmitRecord, Owned};
use spate_core::framing::RecordFramer;
use spate_core::record::{Flow, Record};
use spate_csv::{
    CsvDeserializerBuilder, CsvDeserializerConfig, CsvFraming, CsvRow, TsvDeserializerBuilder,
    TsvDeserializerConfig,
};
use std::hint::black_box;

/// The framer's record cap. Generous against every corpus, so no case
/// measures the cap refusing anything.
pub(crate) const MAX_RECORD_BYTES: usize = 1 << 20;

/// The chunk a fetch-sized read hands a framer.
pub(crate) const FETCH_CHUNK_BYTES: usize = 64 << 10;

/// Counts records and drops them, so a case measures decoding and not a
/// growing `Vec` of results.
#[derive(Default)]
pub(crate) struct Count(pub(crate) u64);

impl<T> EmitRecord<'_, T> for Count {
    fn emit(&mut self, rec: Record<T>) -> Flow {
        self.0 += 1;
        black_box(rec);
        Flow::Continue
    }
}

/// A framer for `corpus`, from the default section of its key.
pub(crate) fn framer(corpus: &Corpus) -> Box<dyn RecordFramer> {
    if corpus.tsv {
        Box::new(tsv(CsvFraming::Single).framer(MAX_RECORD_BYTES))
    } else {
        Box::new(csv(CsvFraming::Single).framer(MAX_RECORD_BYTES))
    }
}

pub(crate) fn csv(framing: CsvFraming) -> CsvDeserializerBuilder {
    CsvDeserializerBuilder::new(CsvDeserializerConfig::default())
        .expect("the default config validates")
        .with_framing(framing)
}

pub(crate) fn tsv(framing: CsvFraming) -> TsvDeserializerBuilder {
    TsvDeserializerBuilder::new(TsvDeserializerConfig::default())
        .expect("the default config validates")
        .with_framing(framing)
}

/// An untyped deserializer for `corpus`.
pub(crate) fn rows(corpus: &Corpus, framing: CsvFraming) -> Box<dyn Deserializer<Owned<CsvRow>>> {
    if corpus.tsv {
        Box::new(tsv(framing).build_row())
    } else {
        Box::new(csv(framing).build_row())
    }
}

/// A typed CSV deserializer.
pub(crate) fn typed<T: DeserializeOwned + Send + 'static>(
    framing: CsvFraming,
) -> Box<dyn Deserializer<Owned<T>>> {
    Box::new(csv(framing).build_serde::<T>())
}

/// `corpus` cut into records by its framer, line endings kept.
pub(crate) fn records(corpus: &Corpus) -> Vec<Vec<u8>> {
    let mut f = framer(corpus);
    f.push(&corpus.bytes).expect("the corpus frames");
    f.finish().expect("the corpus frames");
    std::iter::from_fn(|| f.pop()).collect()
}

/// The measured framing work: `stream` through a new framer in
/// [`FETCH_CHUNK_BYTES`] chunks, popping records as they complete, as a
/// source's read loop does. Returns the record count and the framed bytes.
///
/// `#[inline(never)]` keeps the loop inside the counted tier's collected
/// region: a toggle flips collection on the function the benchmark macro
/// wraps, and work the optimizer moves across that boundary would leave
/// the region measuring something else.
#[inline(never)]
pub(crate) fn frame(corpus: &Corpus) -> (u64, usize) {
    let mut framer = framer(corpus);
    let (mut records, mut bytes) = (0, 0);
    let mut drain = |framer: &mut Box<dyn RecordFramer>| {
        while let Some(record) = framer.pop() {
            records += 1;
            bytes += record.len();
        }
    };
    for chunk in corpus.bytes.chunks(FETCH_CHUNK_BYTES) {
        framer
            .push(black_box(chunk))
            .expect("the corpus stays under the cap");
        drain(&mut framer);
    }
    framer.finish().expect("the corpus frames cleanly");
    drain(&mut framer);
    (records, bytes)
}

/// The measured decoding work: one payload through `deser`. Returns the
/// records emitted.
#[inline(never)]
pub(crate) fn decode<T: Send + 'static>(
    deser: &mut dyn Deserializer<Owned<T>>,
    ack: &AckRef,
    payload: &[u8],
) -> u64 {
    let mut out = Count::default();
    deser
        .deserialize(&spate_test::raw_payload(black_box(payload)), ack, &mut out)
        .expect("the corpus decodes");
    out.0
}

/// The measured per-record work: each framed record through `deser` under
/// `Single`, as a source with a framer hands them over.
#[inline(never)]
pub(crate) fn decode_each<T: Send + 'static>(
    deser: &mut dyn Deserializer<Owned<T>>,
    ack: &AckRef,
    records: &[Vec<u8>],
) -> u64 {
    records.iter().map(|r| decode(deser, ack, r)).sum()
}

/// The nine one-digit columns of the `numeric` corpus, typed.
pub(crate) type Numeric = (u8, u8, u8, u8, u8, u8, u8, u8, u8);

/// The ten columns of the `mixed` and `quoted` corpora, typed.
#[derive(serde::Deserialize)]
pub(crate) struct Mixed {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) day: String,
    pub(crate) amount: f64,
    pub(crate) code: String,
    pub(crate) flag: bool,
    pub(crate) count: u32,
    pub(crate) tag: String,
    pub(crate) ip: String,
    pub(crate) small: u8,
}
