//! What the wall-clock targets fold an object's stored bytes into the corpus
//! with.
//!
//! Included with `#[path]` by `framing_wall.rs` and `lane_wall.rs`. The other
//! tiers take no `Corpus`, so this stays out of the rigs they share.

use bytes::Bytes;
use spate_bench::Corpus;

/// Absorbs each object's key and its chunks, in order. A chunk is absorbed
/// whole, so two bodies chunked differently give different digests.
pub(crate) fn absorb_objects(corpus: &mut Corpus, objects: &[(String, Vec<Bytes>)]) {
    for (key, chunks) in objects {
        corpus.absorb("key", key.as_bytes());
        for chunk in chunks {
            corpus.absorb("chunk", chunk);
        }
    }
}
