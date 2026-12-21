//! A split branch whose shard buffer stays below `ChunkConfig::target_bytes`
//! holds the `AckRef` clones of every record parked in it, and with them the
//! partition watermark. Two flush paths seal such a partial buffer. The
//! controller broadcasts `ThreadControl::FlushNow` on every commit tick, which
//! seals the buffer within roughly one `checkpoint.interval`. The driver's
//! `idle_flush` seals it too, but needs an *empty* poll plus an idle period,
//! so it is unreachable while data flows. The acks a sealed chunk carries
//! resolve once the sink writes it, so the watermark advances a sink linger
//! after the seal.
//!
//! The first test models continuous ingest (a source under sustained load
//! never polls empty) and holds the commit tick to that bound: the watermark
//! passes a low-volume-branch record while load continues. The second test is
//! the control: identical topology, but the load stops and `idle_flush` seals
//! the buffer. Every record reaches its sink there, so what the first test
//! measures is when the held acks resolve.

use spate_core::clock::TestClock;
use spate_core::config::PipelineConfig;
use spate_core::deser::Owned;
use spate_core::error::ErrorPolicy;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, PipelineRuntime, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{
    BytesPassthrough, CaptureSink, HANG, PipelineRun, ScriptedSource, TestEncoder, capture_sink,
    scripted_source, wait_until,
};
use std::sync::Arc;
use std::time::Duration;

const SUSTAINED_CONFIG: &str = r#"
pipeline: { name: age-seal-repro, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 200ms, max_pending_batches: 1000000, drain_timeout: 10s }
source: { scripted: {} }
sinks:
  hot: { capture: {} }
  rare: { capture: {} }
"#;

/// `checkpoint.interval` in [`SUSTAINED_CONFIG`].
const INTERVAL: Duration = Duration::from_millis(200);

const CONTROL_CONFIG: &str = r#"
pipeline: { name: age-seal-control, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 200ms, max_pending_batches: 1000000, drain_timeout: 10s }
source: { scripted: {} }
sinks:
  hot: { capture: {} }
  rare: { capture: {} }
"#;

/// Sum of the unlabeled `spate_checkpoint_pending_batches` samples in the
/// exposition.
///
/// The `partition`-labeled series share the name and carry one partition's
/// count each, so summing them alongside the aggregate would add the max
/// across partitions to the partitions themselves.
fn build_pipeline(
    config: &str,
    source: ScriptedSource,
    sink_hot: CaptureSink,
    sink_rare: CaptureSink,
    options: RuntimeOptions,
) -> PipelineRuntime<ScriptedSource> {
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(config).expect("config"))
        .expect("builder")
        .add_sink("hot", sink_hot)
        .expect("sink hot")
        .add_sink("rare", sink_rare)
        .expect("sink rare")
        .chains(|ctx| {
            let mut split = chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "main")
                // The default 64 KiB chunk target, unchanged on purpose.
                .split(ErrorPolicy::Skip);
            let hot =
                split.add::<Owned<Vec<u8>>, _, _>(TestEncoder, KeyHashRouter, ctx.sink("hot"));
            let rare =
                split.add::<Owned<Vec<u8>>, _, _>(TestEncoder, KeyHashRouter, ctx.sink("rare"));
            split
                .route(move |row: Vec<u8>, out| match row.first() {
                    Some(b'h') => out.emit(hot, row),
                    Some(b'r') => out.emit(rare, row),
                    _ => {}
                })
                .build()
        });
    pipeline
        .with_options(options)
        .into_runtime(source)
        .expect("into_runtime")
}

/// The contract this test pins down: a record routed to a low-volume split
/// branch must not hold the partition watermark past the commit tick that
/// follows its write **while ingest continues**. The tick supplies that bound
/// by sealing the branch's partial shard buffer before it reaches
/// `target_bytes`.
///
/// The pipeline clock is frozen, so `idle_flush` never fires and only a tick
/// the test makes can seal the buffer. One tick seals it, the sink writes it
/// a linger later, and the next tick commits past it.
#[test]
fn commits_advance_past_low_volume_branch_under_sustained_load() {
    let (source, handle) = scripted_source();
    let (sink_hot, script_hot) = capture_sink(1, 1);
    let (sink_rare, script_rare) = capture_sink(1, 1);

    let runtime = build_pipeline(
        SUSTAINED_CONFIG,
        source,
        sink_hot,
        sink_rare,
        RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        },
    );
    let clock = TestClock::frozen();
    let runtime = runtime.with_clock(Arc::clone(&clock) as _);
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);

    let hot_payload = vec![b'h'; 120];
    let rare_payload = vec![b'r'; 16];

    // The first record routes to the cold branch: its ack goes into that
    // branch's shard buffer and the watermark is pinned at offset 0 until the
    // buffer seals. A few hundred bytes sit against a 64 KiB target, a cold
    // DNS-type table's arrival pattern.
    let rare0 = handle.push(p, None, &rare_payload);
    // Each read of the waits below pushes a burst, so polls never come back
    // empty.
    let load = || {
        for _ in 0..64 {
            handle.push(p, None, &hot_payload);
        }
    };

    // Delivery-health precondition: the hot branch flushes on size, so a
    // failure below is an acknowledgment hold, not a wedged sink.
    wait_until(HANG, "the hot branch delivers under load", || {
        load();
        script_hot.writes().len() >= 3
    });
    assert!(
        script_rare.writes().is_empty(),
        "the cold branch flushed with no commit tick"
    );

    clock.advance(INTERVAL);
    wait_until(HANG, "the tick seals and writes the cold branch", || {
        load();
        !script_rare.writes().is_empty()
    });
    clock.advance(INTERVAL);
    wait_until(HANG, "the watermark passes the cold-branch record", || {
        load();
        handle.last_committed(p).is_some_and(|c| c > rare0)
    });

    shutdown.trigger();
    run.wait_exit(HANG)
        .expect("the run exits after shutdown")
        .expect("run");
}

/// Control: the *same* topology and record mix commits completely once the
/// load stops; the driver's idle flush seals the cold branch's partial
/// buffer. Every record reaches its sink here, so what the test above
/// measures is when the held acks resolve.
#[test]
fn low_volume_branch_acks_resolve_once_load_stops() {
    let (source, handle) = scripted_source();
    let (sink_hot, _script_hot) = capture_sink(1, 1);
    let (sink_rare, _script_rare) = capture_sink(1, 1);

    let runtime = build_pipeline(
        CONTROL_CONFIG,
        source,
        sink_hot,
        sink_rare,
        RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        },
    );
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);

    let hot_payload = vec![b'h'; 120];
    let rare_payload = vec![b'r'; 16];
    let mut last = handle.push(p, None, &rare_payload);
    for i in 0..5_000 {
        last = handle.push(p, None, &hot_payload);
        if i % 1_000 == 0 {
            last = handle.push(p, None, &rare_payload);
        }
    }

    // Load has stopped: polls come back empty, `idle_flush` runs
    // `flush_terminal`, the cold buffer seals, and everything commits.
    handle.wait_committed(HANG, p, last + 1);
    shutdown.trigger();
    run.wait_exit(HANG)
        .expect("the run exits after shutdown")
        .expect("run");
}
