//! The pipeline behind the cache-growth tests. Each of those is a binary of
//! its own, because the high-water allocator is process-wide.

#![allow(clippy::print_stderr, reason = "the run's readings are the output")]

use spate_avro::{AvroFormat, AvroFormatConfig, AvroValue, SchemaRegistryStoreConfig};
use spate_core::config::PipelineConfig;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{HANG, PipelineRun, TestEncoder, capture_sink, chain_runtime, scripted_source};
use spate_test_support::RegistryStub;
use spate_test_support::alloc::HighWater;

/// Allowed growth in live heap bytes between the two readings. It covers what
/// the registry stub and the test doubles keep for each request and record.
const ALLOWANCE_BYTES: usize = 1 << 20;
const THREADS: u32 = 4;

/// Runs a pipeline over records naming ids `1..=second`, each resolved to
/// `schema(id)` and decoded from `longs` zero longs, and asserts that the live
/// heap once `second` ids are committed is within the allowance of the live
/// heap at `first`.
pub(crate) fn holds_flat_memory(
    name: &str,
    [first, second]: [u32; 2],
    longs: usize,
    schema: impl Fn(u32) -> String,
) {
    let stub = RegistryStub::start();
    for id in 1..=second {
        let body = serde_json::json!({ "schema": schema(id) }).to_string();
        stub.script(&format!("/schemas/ids/{id}"), 200, body, 0);
    }
    let config = format!(
        "pipeline: {{ name: {name}, threads: {THREADS} }}\n\
         admin: {{ listen: none }}\n\
         metrics: {{ exporter: none }}\n\
         checkpoint: {{ interval: 100ms }}\n\
         source: {{ scripted: {{}} }}\n\
         sink: {{ capture: {{}} }}\n"
    );
    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(&config).expect("config")).expect("builder");
    let registry = SchemaRegistryStoreConfig::new(stub.endpoint());
    let deserializer = AvroFormat::new(
        AvroFormatConfig::confluent(),
        Some(registry),
        &pipeline.io_handle(),
    )
    .expect("builder")
    .value_deserializer();

    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let options = RuntimeOptions::default();
    let runtime = chain_runtime(pipeline, source, sink, options, move |ctx| {
        let chunk = ctx.chunk();
        chain_owned::<AvroValue, _>(deserializer.clone(), &ctx.pipeline, "main")
            .map(|_: AvroValue| Vec::new())
            .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
            .build()
    });
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    let partitions: Vec<PartitionId> = (0..THREADS).map(PartitionId).collect();
    let lanes: Vec<(LaneId, PartitionId)> = partitions.iter().map(|p| (LaneId(p.0), *p)).collect();
    handle.assign_lanes(&lanes);

    let push = |partition: PartitionId, id: u32| {
        let frame = spate_test::confluent_frame(id, &vec![0u8; longs]);
        handle.push(partition, None, &frame)
    };
    let wait = |offsets: Vec<(PartitionId, i64)>| {
        for (partition, offset) in offsets {
            handle.wait_committed(HANG, partition, offset + 1);
        }
    };
    // Decodes ids `from..=to`, each a schema id no earlier record named, and
    // returns the live heap once every record is committed.
    let live_after = |from: u32, to: u32| {
        let mut last = vec![0; partitions.len()];
        for id in from..=to {
            let p = (id % THREADS) as usize;
            last[p] = push(partitions[p], id);
        }
        wait(partitions.iter().copied().zip(last).collect());
        // A pipeline thread keeps the cache map its last record read, with the
        // schemas evicted since, until its next record. One more record per
        // partition, naming a cached id, leaves every thread on the current
        // map. The cache may have evicted `to` by now, and fetching it again
        // evicts another schema, so one partition reads it first.
        wait(vec![(partitions[0], push(partitions[0], to))]);
        wait(partitions.iter().map(|p| (*p, push(*p, to))).collect());
        HighWater::reset()
    };

    let live_first = live_after(1, first);
    eprintln!("{name} at {first} ids: live_bytes={live_first}");
    let live_second = live_after(first + 1, second);
    eprintln!("{name} at {second} ids: live_bytes={live_second}");

    shutdown.trigger();
    run.wait_exit(HANG)
        .expect("the pipeline exits after shutdown")
        .expect("the run succeeds");

    assert!(
        live_second <= live_first + ALLOWANCE_BYTES,
        "live heap grew from {live_first} bytes at {first} schema ids to {live_second} bytes at \
         {second} (+{} bytes, allowance {ALLOWANCE_BYTES} bytes)",
        live_second - live_first
    );
}
