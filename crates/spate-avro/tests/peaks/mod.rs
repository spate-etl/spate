//! A pipeline that feeds datums one at a time and reads the high-water
//! allocator for each. A binary that uses it holds one test, because the
//! allocator is process-wide.

use spate_avro::AvroFormat;
use spate_core::config::PipelineConfig;
use spate_core::deser::{Deserializer, Owned};
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{HANG, PipelineRun, TestEncoder, capture_sink, chain_runtime, scripted_source};
use spate_test_support::alloc::HighWater;

/// Avro's zigzag varint encoding of a long.
pub(crate) fn zig(n: i64) -> Vec<u8> {
    let mut z = ((n << 1) ^ (n >> 63)).cast_unsigned();
    let mut out = Vec::new();
    while z > 0x7F {
        out.push(0x80 | (z & 0x7F) as u8);
        z >>= 7;
    }
    out.push(z as u8);
    out
}

/// Push each datum through a pipeline built on `build`'s deserializer over
/// `schema`, whose chain maps each record to its `number`. Returns the peak
/// heap growth while each datum went through, and the numbers the sink was
/// written, sorted.
pub(crate) fn peaks<T, D>(
    schema: &str,
    build: impl FnOnce(&AvroFormat) -> D,
    number: fn(&T) -> u64,
    datums: &[Vec<u8>],
) -> (Vec<usize>, Vec<u64>)
where
    T: Send + 'static,
    D: Deserializer<Owned<T>> + Clone + Send + 'static,
{
    let yaml = format!(
        "pipeline: {{ name: peaks, threads: 1, io_threads: 1 }}\n\
         admin: {{ listen: none }}\n\
         metrics: {{ exporter: none }}\n\
         checkpoint: {{ interval: 100ms }}\n\
         source: {{ scripted: {{}} }}\n\
         deserializer:\n\
         \x20 avro:\n\
         \x20   mode: raw\n\
         \x20   schema:\n\
         \x20     inline: '{schema}'\n\
         sink: {{ capture: {{}} }}\n"
    );
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(&yaml).unwrap()).unwrap();
    let section = pipeline.config().deserializer.clone().unwrap();
    let deser = build(&AvroFormat::from_component_config(&section, &pipeline.io_handle()).unwrap());
    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let runtime = chain_runtime(
        pipeline,
        source,
        sink,
        RuntimeOptions::default(),
        move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<T, _>(deser.clone(), &ctx.pipeline, "main")
                .map(move |rec: T| number(&rec).to_le_bytes().to_vec())
                .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
                .build()
        },
    );
    let shutdown = runtime.shutdown_handle();
    let running = PipelineRun::spawn(move || runtime.run());
    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);

    let mut peaks = Vec::new();
    for datum in datums {
        let base = HighWater::reset();
        let at = handle.push(p, None, datum);
        handle.wait_committed(HANG, p, at + 1);
        peaks.push(HighWater::peak() - base);
    }
    shutdown.trigger();
    running
        .wait_exit(HANG)
        .expect("run returns")
        .expect("clean exit");
    let mut delivered: Vec<u64> = script
        .written_rows()
        .iter()
        .map(|row| u64::from_le_bytes(row[..].try_into().unwrap()))
        .collect();
    delivered.sort_unstable();
    (peaks, delivered)
}
