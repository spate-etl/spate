//! A datum of nested maps that claim entries they do not hold does not grow the
//! pipeline's memory with each level.
//!
//! One test in this binary: the allocator's high-water mark is process-wide.

mod peaks;

use peaks::{peaks, zig};
use spate_core::hash::FastMap;

#[global_allocator]
static ALLOC: spate_test_support::alloc::HighWater = spate_test_support::alloc::HighWater;

#[derive(Debug, serde::Deserialize)]
struct Tree {
    children: FastMap<String, Tree>,
}

#[derive(Debug, serde::Deserialize)]
struct OptionalTree {
    children: Option<FastMap<String, OptionalTree>>,
}

/// `levels` nested maps that each claim 17,000 entries and hold one, then 1 MiB
/// that does not decode. `prefix` is what precedes each map on the wire. The
/// length keeps every claim within the datum's item budget.
fn claims(levels: usize, prefix: &[u8]) -> Vec<u8> {
    let mut level = prefix.to_vec();
    level.extend(zig(17_000));
    level.extend([2, b'k']);
    let mut datum = level.repeat(levels);
    datum.resize(datum.len() + (1 << 20), 0xFF);
    datum
}

fn assert_flat(shape: &str, (peaks, delivered): (Vec<usize>, Vec<u64>)) {
    // The first datum also grows what the pipeline allocates once.
    let [_, one, sixty] = peaks[..] else {
        panic!("{} peaks", peaks.len())
    };
    assert!(
        sixty <= one + (1 << 20),
        "{shape}: peak heap growth {one} bytes for 1 map, {sixty} bytes for 60"
    );
    assert!(delivered.is_empty(), "{shape}: a claim decoded");
}

#[test]
fn nested_map_claims_do_not_grow_memory_with_each_level() {
    let schema = |children: &str| {
        format!(
            r#"{{"type":"record","name":"Tree","fields":[{{"name":"children","type":{children}}}]}}"#
        )
    };
    assert_flat(
        "direct",
        peaks(
            &schema(r#"{"type":"map","values":"Tree"}"#),
            |b| b.serde_datum_deserializer::<Tree>().unwrap(),
            |tree: &Tree| tree.children.len() as u64,
            &[claims(1, &[]), claims(1, &[]), claims(60, &[])],
        ),
    );
    // The union takes a level of depth as well, so the depth limit stops this
    // datum before its sixtieth map.
    assert_flat(
        "union",
        peaks(
            &schema(r#"["null",{"type":"map","values":"Tree"}]"#),
            |b| b.serde_datum_deserializer::<OptionalTree>().unwrap(),
            |tree: &OptionalTree| tree.children.as_ref().map_or(0, |c| c.len() as u64),
            &[claims(1, &[2]), claims(1, &[2]), claims(60, &[2])],
        ),
    );
}
