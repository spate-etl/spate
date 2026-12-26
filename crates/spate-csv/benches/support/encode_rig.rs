//! The encode rig the counted tier, the allocation snapshot and the wall-clock
//! tier drive: one encoder, the records it encodes, and the buffer it writes
//! them into.
//!
//! Included with `#[path]`: a bench target is its own crate, so two targets
//! measure one region only by compiling the same source.

#![allow(dead_code, reason = "each bench target uses a different subset")]

use serde::Serialize;
use spate_core::bytes::BytesMut;
use spate_core::checkpoint::AckRef;
use spate_core::deser::Owned;
use spate_core::record::{PartitionId, Record, RecordMeta};
use spate_core::sink::PayloadEncoder;
use spate_csv::{CsvEncoder, CsvFormat, CsvFormatConfig, TsvFormat, TsvFormatConfig};
use std::hint::black_box;

/// Records per case.
pub(crate) const RECORDS: usize = 10_000;

/// A flat record of the field kinds a typed row holds: integers, text, a
/// float, a bool and an optional text field that is `None` one time in
/// three. No text needs quoting or escaping under the default dialects.
#[derive(Serialize)]
pub(crate) struct Event {
    id: u64,
    name: String,
    amount: f64,
    flag: bool,
    note: Option<String>,
    count: u32,
}

/// An id and about 500 bytes of text holding the delimiter, a quote, a tab
/// and a line feed on every line, so every record is quoted (CSV) or escaped
/// (TSV).
#[derive(Serialize)]
pub(crate) struct Article {
    id: u64,
    body: String,
}

/// A small deterministic generator, so every run encodes the same records.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn word(&mut self, out: &mut String) {
        for _ in 0..3 + self.below(8) {
            out.push(char::from(
                b'a' + u8::try_from(self.below(26)).expect("below 26"),
            ));
        }
    }
}

pub(crate) fn events() -> Vec<Event> {
    let mut r = Lcg(1);
    (0..RECORDS as u64)
        .map(|id| {
            let mut name = String::new();
            r.word(&mut name);
            let note = (id % 3 != 0).then(|| {
                let mut note = String::new();
                r.word(&mut note);
                note
            });
            Event {
                id: id * 7919,
                name,
                amount: r.below(1_000_000) as f64 / 100.0,
                flag: r.below(2) == 0,
                note,
                count: u32::try_from(r.below(100_000)).expect("below 100000"),
            }
        })
        .collect()
}

pub(crate) fn articles() -> Vec<Article> {
    let mut r = Lcg(2);
    (0..RECORDS as u64)
        .map(|id| {
            let mut body = String::new();
            while body.len() < 500 {
                r.word(&mut body);
                body.push_str(match r.below(8) {
                    0 => ", ",
                    1 => " \"",
                    2 => "\t",
                    3 => "\n",
                    _ => " ",
                });
            }
            Article { id, body }
        })
        .collect()
}

/// One encoder with the records it encodes and a buffer sized to hold the
/// result, so the measurement is the encoder's work rather than the
/// allocator growing a `BytesMut` under it.
pub(crate) struct Rig<T: Send + 'static> {
    enc: CsvEncoder<Owned<T>>,
    records: Vec<Record<T>>,
    pub(crate) buf: BytesMut,
}

pub(crate) fn csv<T: Serialize + Send + 'static>(payloads: Vec<T>) -> Rig<T> {
    let enc = CsvFormat::new(CsvFormatConfig::default())
        .and_then(|f| f.encoder())
        .expect("the default CSV config writes");
    rig(enc, payloads)
}

pub(crate) fn tsv<T: Serialize + Send + 'static>(payloads: Vec<T>) -> Rig<T> {
    let enc = TsvFormat::new(TsvFormatConfig::default())
        .and_then(|f| f.encoder())
        .expect("the default TSV config writes");
    rig(enc, payloads)
}

fn rig<T: Serialize + Send + 'static>(enc: CsvEncoder<Owned<T>>, payloads: Vec<T>) -> Rig<T> {
    let mut rig = Rig {
        enc,
        records: records(payloads),
        buf: BytesMut::new(),
    };
    // One uncounted run sizes the buffer, and checks every record writes.
    assert_eq!(encode_run(&mut rig), RECORDS, "a record failed to encode");
    rig
}

/// The measured work: a run of records through one encoder, each payload
/// appended to one buffer, as a sink's encoder appends to its own. Returns
/// how many were accepted.
///
/// `#[inline(never)]` keeps the loop inside the counted tier's collected
/// region: `CsvEncoder::encode` is generic and monomorphises into this
/// crate, and work the optimizer moves across the toggle boundary would
/// leave the region measuring something else. The caller asserts the count,
/// so a case that stopped encoding cannot pass as a fast one.
#[inline(never)]
pub(crate) fn encode_run<T>(rig: &mut Rig<T>) -> usize
where
    T: Serialize + Send + 'static,
{
    rig.buf.clear();
    let mut accepted = 0usize;
    for rec in &rig.records {
        if rig.enc.encode(black_box(rec), &mut rig.buf).is_ok() {
            accepted += 1;
        }
    }
    accepted
}

/// Records sharing one ack. The receiver is leaked so the channel stays
/// connected; the encoder never resolves an ack, and the rig outlives the
/// measured region, so neither costs the measurement anything.
fn records<T>(payloads: Vec<T>) -> Vec<Record<T>> {
    let (ack, rx) = AckRef::test_pair();
    std::mem::forget(rx);
    payloads
        .into_iter()
        .enumerate()
        .map(|(i, payload)| Record {
            payload,
            meta: RecordMeta {
                partition: PartitionId(0),
                offset: i64::try_from(i).expect("record index"),
                event_time_ms: 0,
                key_hash: None,
            },
            ack: ack.clone(),
        })
        .collect()
}
