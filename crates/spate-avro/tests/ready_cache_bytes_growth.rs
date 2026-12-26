//! Pins that a pipeline holds flat memory while its records name ever more
//! schema ids, with schemas large enough to reach the cache's byte bound.
//!
//! One test, because the allocator it reads is process-wide.

mod growth;

#[global_allocator]
static ALLOC: spate_test_support::alloc::HighWater = spate_test_support::alloc::HighWater;

/// Schemas nesting records twelve deep reach the cache's byte bound below a
/// tenth of its count bound.
#[test]
fn nested_schemas_hold_flat_memory() {
    const DEPTH: usize = 12;
    const WIDTH: usize = 12;
    let schema = spate_avro::nested_schema(DEPTH, WIDTH);
    let fit = spate_avro::MAX_READY_BYTES / spate_avro::schema_weight(&schema).unwrap();
    assert!(
        fit * 10 <= spate_avro::MAX_READY_ENTRIES,
        "{fit} of these fit the byte bound"
    );
    // Both readings are under the count bound, so only the byte bound holds
    // the second one to the first.
    let first = u32::try_from(spate_avro::MAX_READY_ENTRIES / 5).unwrap();
    growth::holds_flat_memory(
        "ready-cache-bytes",
        [first, 3 * first],
        DEPTH * WIDTH + 1,
        |_| schema.clone(),
    );
}
