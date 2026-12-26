//! Seven fixed-seed corpora, each a shape that moves the cost of finding
//! record and field boundaries a different way.
//!
//! Included with `#[path]` by every bench target and by
//! `tests/bench_fixtures.rs`, which holds each corpus to what its name
//! claims.

#![allow(dead_code, reason = "each includer uses a different subset")]

/// Each corpus stops at the first record end past this many bytes.
pub(crate) const TARGET_BYTES: usize = 256 << 10;

/// One corpus: its bytes, whether it is TSV, and how many records it holds.
pub(crate) struct Corpus {
    pub(crate) name: &'static str,
    pub(crate) tsv: bool,
    pub(crate) bytes: Vec<u8>,
    pub(crate) records: u64,
}

/// xorshift64*: deterministic, and no dependency.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn digit(&mut self) -> u8 {
        b'0' + u8::try_from(self.below(10)).expect("below 10")
    }

    fn letter(&mut self) -> u8 {
        b'a' + u8::try_from(self.below(26)).expect("below 26")
    }
}

fn word(r: &mut Rng, out: &mut Vec<u8>, min: u64, max: u64) {
    for _ in 0..min + r.below(max - min + 1) {
        out.push(r.letter());
    }
}

fn int(r: &mut Rng, out: &mut Vec<u8>, max: u64) {
    out.extend_from_slice(r.below(max).to_string().as_bytes());
}

fn build(
    name: &'static str,
    tsv: bool,
    seed: u64,
    mut row: impl FnMut(&mut Rng, &mut Vec<u8>),
) -> Corpus {
    let mut r = Rng::new(seed);
    let mut bytes = Vec::with_capacity(TARGET_BYTES + 4096);
    let mut records = 0;
    while bytes.len() < TARGET_BYTES {
        row(&mut r, &mut bytes);
        bytes.push(b'\n');
        records += 1;
    }
    Corpus {
        name,
        tsv,
        bytes,
        records,
    }
}

/// Nine one-digit columns: a delimiter every other byte.
pub(crate) fn numeric() -> Corpus {
    build("numeric", false, 1, |r, o| {
        for c in 0..9 {
            if c > 0 {
                o.push(b',');
            }
            o.push(r.digit());
        }
    })
}

/// An id and one long word, about 50 bytes a row: a short record with few
/// fields.
pub(crate) fn sparse() -> Corpus {
    build("sparse", false, 7, |r, o| {
        int(r, o, 10_000_000);
        o.push(b',');
        word(r, o, 38, 46);
    })
}

/// Ten mixed columns of about 80 bytes a row, quoted when `quote_all`.
fn mixed_row(r: &mut Rng, o: &mut Vec<u8>, quote_all: bool) {
    let mut fields: Vec<Vec<u8>> = Vec::with_capacity(10);
    let mut f = Vec::new();
    int(r, &mut f, 10_000_000);
    fields.push(std::mem::take(&mut f));
    word(r, &mut f, 3, 12);
    fields.push(std::mem::take(&mut f));
    f.extend_from_slice(format!("2026-{:02}-{:02}", 1 + r.below(12), 1 + r.below(28)).as_bytes());
    fields.push(std::mem::take(&mut f));
    f.extend_from_slice(format!("{}.{:03}", r.below(10_000), r.below(1000)).as_bytes());
    fields.push(std::mem::take(&mut f));
    word(r, &mut f, 2, 2);
    fields.push(std::mem::take(&mut f));
    f.extend_from_slice(if r.below(2) == 0 { b"true" } else { b"false" });
    fields.push(std::mem::take(&mut f));
    int(r, &mut f, 100_000);
    fields.push(std::mem::take(&mut f));
    word(r, &mut f, 4, 10);
    fields.push(std::mem::take(&mut f));
    f.extend_from_slice(
        format!("10.{}.{}.{}", r.below(256), r.below(256), r.below(256)).as_bytes(),
    );
    fields.push(std::mem::take(&mut f));
    int(r, &mut f, 100);
    fields.push(std::mem::take(&mut f));
    for (i, field) in fields.iter().enumerate() {
        if i > 0 {
            o.push(b',');
        }
        if quote_all {
            o.push(b'"');
            o.extend_from_slice(field);
            o.push(b'"');
        } else {
            o.extend_from_slice(field);
        }
    }
}

/// Ten mixed columns, unquoted.
pub(crate) fn mixed() -> Corpus {
    build("mixed", false, 2, |r, o| mixed_row(r, o, false))
}

/// The mixed rows with every field quoted.
pub(crate) fn quoted() -> Corpus {
    build("quoted", false, 3, |r, o| mixed_row(r, o, true))
}

/// An id and one quoted text field of about 500 bytes, with commas, some
/// doubled quotes and an occasional quoted line feed.
pub(crate) fn text() -> Corpus {
    build("text", false, 4, |r, o| {
        int(r, o, 10_000_000);
        o.extend_from_slice(b",\"");
        let mut n = 0;
        while n < 500 {
            let before = o.len();
            word(r, o, 2, 9);
            match r.below(40) {
                0..=4 => o.extend_from_slice(b", "),
                5 => o.extend_from_slice(b" \"\"quoted\"\" "),
                6 if r.below(4) == 0 => o.push(b'\n'),
                _ => o.push(b' '),
            }
            n += o.len() - before;
        }
        o.push(b'"');
    })
}

/// Thirty tab-separated columns, about 70% of them empty.
pub(crate) fn wide_tsv() -> Corpus {
    build("wide_tsv", true, 5, |r, o| {
        for c in 0..30 {
            if c > 0 {
                o.push(b'\t');
            }
            match r.below(10) {
                0..=6 => {}
                7 | 8 => word(r, o, 3, 10),
                _ => int(r, o, 1_000_000),
            }
        }
    })
}

/// One column holding `1`: a line feed every other byte.
pub(crate) fn worst() -> Corpus {
    build("worst", false, 6, |_, o| o.push(b'1'))
}

/// Every corpus.
pub(crate) fn all() -> Vec<Corpus> {
    vec![
        numeric(),
        sparse(),
        mixed(),
        text(),
        quoted(),
        wide_tsv(),
        worst(),
    ]
}
