//! Pins that a pipeline holds flat memory while its records name ever more
//! schema ids, with schemas small enough to reach the cache's count bound.
//!
//! One test, because the allocator it reads is process-wide.

mod growth;

#[global_allocator]
static ALLOC: spate_test_support::alloc::HighWater = spate_test_support::alloc::HighWater;

const FIELDS: usize = 2;

/// A schema distinct per id.
fn schema(id: u32) -> String {
    let fields: Vec<String> = (0..FIELDS)
        .map(|f| format!(r#"{{"name":"f{f}","type":"long"}}"#))
        .collect();
    format!(
        r#"{{"type":"record","name":"R","namespace":"n{id}","fields":[{}]}}"#,
        fields.join(",")
    )
}

#[test]
fn distinct_resolvable_schema_ids_hold_flat_memory() {
    let bound = u32::try_from(spate_avro::MAX_READY_ENTRIES).unwrap();
    let [first, second] = [2 * bound, 4 * bound];
    // If the byte bound held them, the test would pass without the count bound.
    let weight = spate_avro::schema_weight(&schema(second)).unwrap();
    assert!(
        weight * second as usize <= spate_avro::MAX_READY_BYTES,
        "{second} schemas of weight {weight} pass the byte bound"
    );
    growth::holds_flat_memory("ready-cache-count", [first, second], FIELDS, schema);
}
