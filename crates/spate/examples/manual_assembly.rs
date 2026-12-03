//! The builder, desugared: assembling a pipeline from the primitives
//! `Pipeline` composes.
//!
//! [`Pipeline::from_config`] → `.sink` → `.chains` → `.run` is a thin
//! composition of public, semver-committed primitives. This example spends
//! each of those four lines by hand, in the order the builder spends them,
//! so the layering contract is a program that compiles and runs:
//!
//! ```sh
//! cargo run -p spate --example manual_assembly
//! ```
//!
//! Use this when you need to drop below one builder step, for example
//! embedding the runtime in a host process, exotic sink wiring, or reading
//! what you are running. Prefer the builder otherwise. The builder alone
//! serves the admin server before `run`; here `run` binds it once the
//! pipeline threads start.
//!
//! [`Pipeline::from_config`]: spate::pipeline::Pipeline::from_config

// The `ANCHOR` comments below mark the regions the manual-assembly guide
// renders. They are stripped from what it shows; see docs/STYLE.md § 10.

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  drop below the builder to the primitives it composes
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use spate::backpressure::InflightBudget;
use spate::metrics::{ComponentLabels, MetricsSettings, SinkShardMetrics, install};
use spate::ops::SplitTarget;
use spate::pipeline::{PipelineRuntime, SinkRuntime, metrics_settings};
use spate::prelude::*;
use spate::sink::{QueueSection, SinkDrainFn, SinkFailures, SinkPool, shard_queues};
use spate::source::LaneId;
use spate::telemetry;
use spate_test::{TestDeserializer, TestEncoder, capture_sink, scripted_source};
use std::sync::Arc;
use std::time::Duration;

/// The same YAML a builder assembly loads; manual assembly changes nothing
/// in the configuration layer. The exporter stays on, since step 3
/// renders through it, while `admin.listen: none` asks for no HTTP server:
/// nothing here scrapes one, and a pipeline naming no address takes
/// `0.0.0.0:9090`. Starting an exporter that no server publishes draws a
/// warning at startup naming this pattern.
const CONFIG: &str = r#"
pipeline: { name: manual-assembly-demo, threads: 1, io_threads: 1 }
admin: { listen: none }
checkpoint: { interval: 200ms }
source: { scripted: {} }
sink: { capture: {} }
"#;

#[expect(
    clippy::disallowed_methods,
    reason = "the example joins the pipeline thread before it returns"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ANCHOR: init
    let config = PipelineConfig::from_str(CONFIG)?;
    let pipeline_name = config.pipeline.name.clone();

    // ── 1. Process init — what `Pipeline::from_config` does first ───────
    // Telemetry, then the exporter, then threads. Both inits are idempotent
    // and first-init wins: `from_config` installs the JSON default here, so
    // a binary wanting pretty logs calls `telemetry::init` before it.
    telemetry::init(telemetry::LogFormat::Pretty, "info");

    // The exporter goes in BEFORE any metric handle is constructed. Handles
    // bind to the recorder present at their construction, so one built
    // earlier records silently into a no-op recorder forever. The shard
    // handles in step 3 are such handles.
    //
    // `install` errors only when a recorder some other library made global
    // already owns the process. The builder demotes that to a warning and
    // carries on against the existing recorder; `?` here stops instead.
    let settings: MetricsSettings = metrics_settings(&config);
    let metrics = install(&settings)?;

    // ── 2. One I/O runtime, one budget ──────────────────────────────────
    // The sink workers spawn onto this runtime and `PipelineRuntime::run`
    // adopts it below; skipping `with_io_runtime` would leave the process
    // running two runtimes and 2 × `io_threads` workers, with nothing
    // failing to say so. Build it from a plain thread: dropping a runtime
    // inside async context panics.
    let io = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.pipeline.io_threads)
        .thread_name("spate-io")
        .enable_all()
        .build()?;

    // The one in-flight byte budget the whole process shares: chain
    // terminals charge it on enqueue, sink workers credit it on durable
    // write, and the backpressure controller pauses the source off it.
    let budget = Arc::new(InflightBudget::new());
    // ANCHOR_END: init

    // ANCHOR: sink
    // ── The layer above ─────────────────────────────────────────────────
    // `SinkOptions` sets the framework's sink keys in code; each one can
    // come from the sink's YAML section instead. At that layer the whole of
    // step 3 below is one line:
    //
    //     Pipeline::from_config(config)?.sink_with(sink, sink_options)?
    //
    // Here the queue's slot count is a number this file spends itself, on
    // `shard_queues`. Sizing the queue is not free: queued chunks are charged
    // to the budget above, so every shard's queue has to fit under its low
    // watermark alongside pending writes. 1 MiB of the default 64 KiB chunks
    // is 16 slots.
    let sink_options = SinkOptions::default().with_queue(QueueSection::new(1024 * 1024));

    // ── 3. The sink — what `.sink(bundle)` does ─────────────────────────
    // Connectors are built exactly as they are under the builder: a bundle
    // from the connector's factory, here the in-memory capturing sink with
    // its readback handle (one shard, one replica).
    let (sink, script) = capture_sink(1, 1);
    let sink = sink.with_pool_config({
        let mut pool = SinkPoolConfig::default();
        pool.batch.linger = Duration::from_millis(50); // flush quickly for the demo
        pool
    });

    // `into_parts` is the seam every sink crosses: writer, `[shard][replica]`
    // topology, pool tuning, labels, probe, frame codec. The builder validates the
    // topology here (non-empty, no ragged shards, replica labels shaped like
    // the endpoints) and returns `BuildError::Sink`. By hand the first two
    // are panics instead (an empty topology out of `shard_queues`, a shard
    // with no replicas out of `SinkPool::spawn`), and the third is caught
    // nowhere: a surplus replica label publishes `spate_sink_replica_healthy`
    // for a replica that does not exist, and a missing one drops a live
    // replica's health updates.
    let parts = sink.into_parts();
    // The builder's own resolution: this sink's chunking, queue slot count
    // and pool, from its YAML section, `sink_options` and the connector's
    // pool as the base, with the pool held to `SinkPoolConfig::validate`.
    // `SinkPool::spawn` checks none of it.
    let resolved = sink_options.resolve(&config, "default", parts.pool)?;
    let shards = parts.shard_endpoints.len();
    let component_type = parts.component_type.clone();
    let replica_labels = parts.effective_replica_labels();

    // One bounded chunk queue per shard: `queues` is the sending half the
    // chain terminals hold, `receivers` the half the workers own.
    let (queues, receivers) = shard_queues(shards, resolved.queue_capacity);

    // A sink that codes its chunks (compression, typically) carries its
    // codec in the parts. Attach it before the queues reach any chain, so
    // every chain terminal makes its own instance.
    let queues = match parts.frame_codec {
        Some(codec) => queues.with_frame_codec(codec),
        None => queues,
    };

    // Per-shard metric handles, resolved once at assembly and never on the
    // record path. `"sink"` is the `component` label the builder gives the
    // single default sink; a named sink gets its own name there instead.
    // `try_new` is the builder's constructor: it refuses a series another
    // live handle set already owns (INV-10), where the infallible `new`
    // leaves the loser a shadow whose counters record and whose gauges never
    // publish.
    let labels = ComponentLabels::new(pipeline_name.clone(), "sink", component_type);
    let shard_metrics: Vec<SinkShardMetrics> = replica_labels
        .iter()
        .enumerate()
        .map(|(shard, replicas)| {
            SinkShardMetrics::try_new(
                &labels,
                u32::try_from(shard).unwrap_or(u32::MAX),
                replicas,
                settings.e2e_basis,
            )
        })
        .collect::<Result<_, _>>()?;

    // Two metric seams the builder wires and this file does not. The
    // `spate_queue_*` handles attach through a crate-internal seam on
    // `ShardQueues`, so an assembly below the builder publishes no queue
    // series at all. The sink writer's own scope attaches through the public
    // `ShardWriter::attach_metrics`, but the builder's prefix comes from
    // `Meter::for_component`, which is crate-internal. By hand you name the
    // namespace with `Meter::with_namespace`, so the writer's families render
    // as `spate_<namespace>_*`, without the builder's `_sink` role segment.
    // Everything else in the taxonomy is identical.

    // Where each sink records why it abandoned a batch. The runtime names
    // these reasons when a failed batch fails the pipeline.
    let failures = SinkFailures::new();

    // One worker per shard, spawned onto the runtime from step 2.
    let pool = SinkPool::spawn(
        Arc::new(parts.writer),
        parts.shard_endpoints,
        receivers,
        resolved.pool,
        Arc::clone(&budget),
        shard_metrics,
        &pipeline_name,
        "default",
        failures.clone(),
        io.handle(),
    );

    // The hook the runtime calls once, at shutdown, with what is left of
    // the drain budget.
    let drain: SinkDrainFn =
        Box::new(move |deadline| Box::pin(async move { pool.drain(deadline).await }));
    let sink_runtime = SinkRuntime {
        // One entry per installed sink; the runtime only introspects
        // capacity for the backpressure resume gate.
        queues: vec![queues.clone()],
        drain,
        // Drives the sinks half of `/readyz`; `None` reports connected.
        probe: parts.probe,
        failures,
    };
    // ANCHOR_END: sink

    // ANCHOR: runtime
    // ── 4. The runtime — what `.chains` + `.into_runtime` do ────────────
    // The runtime calls its factory with a bare thread index. Wrapping it in
    // `ChainCtx::new` hands the chain the same context `Pipeline::chains`
    // gives, so the factory body is the one a builder assembly writes. A
    // split pipeline adds each further sink with `ChainCtx::with_sink`.
    //
    // The contract the builder discharges structurally is yours here: every
    // `ShardQueues` clone must die with the chains that hold it, because the
    // sink drains only once the last one is gone. One smuggled into
    // longer-lived state turns a graceful drain into a deadline-bounded
    // abandon. This closure is dropped by the runtime before the drain, so
    // the clone in `target` is safe.
    let (source, handle) = scripted_source();
    // This sink's chunking, as `resolve` gave it.
    let target = SplitTarget::new("default".to_string(), queues, Arc::clone(&budget))
        .with_chunk(resolved.chunk);
    let chain_name = pipeline_name.clone();
    let chains = move |thread: usize| {
        let ctx = ChainCtx::new(thread, chain_name.clone(), target.clone());
        let chunk = ctx.chunk();
        chain_owned::<Vec<u8>, _>(TestDeserializer::split_on(b','))
            .with_metrics(ctx.pipeline, "main")
            .filter(|order_id: &Vec<u8>| !order_id.is_empty())
            .map(|order_id: Vec<u8>| order_id.to_ascii_uppercase())
            .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
            .build()
    };

    let runtime = PipelineRuntime::new(config, source, chains, sink_runtime, budget)
        .with_options(RuntimeOptions {
            handle_signals: false, // the demo triggers shutdown itself
            ..RuntimeOptions::default()
        })
        .with_io_runtime(io);

    // ── Drive it ────────────────────────────────────────────────────────
    // Identical to a builder assembly from here: the primitives below the
    // builder produce the same runtime, so they drive the same way.
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());
    // ANCHOR_END: runtime

    let orders = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), orders)]);
    let mut last = 0;
    for payload in [&b"order-1,order-2"[..], b"order-3,,order-4", b"order-5"] {
        last = handle.push(orders, Some(b"eu-west"), payload);
    }

    handle.wait_committed(Duration::from_secs(10), orders, last + 1);
    shutdown.trigger();
    let report = join.join().expect("pipeline thread")?;

    // What the capturing sink wrote, decoded back to rows.
    let rows: Vec<String> = script
        .writes()
        .iter()
        .flat_map(|w| spate_test::decode_rows(&w.payload))
        .map(|row| String::from_utf8_lossy(&row).into_owned())
        .collect();
    assert_eq!(rows.len(), 5, "six fields minus one filtered empty");
    assert!(rows.contains(&"ORDER-1".to_string()));

    // The hand-installed exporter is the live one. The shard handles built
    // in step 3 render through it, so the ordering rule from step 1 held.
    let exposition = metrics.render();
    assert!(
        exposition.contains("spate_sink_"),
        "the sink shard handles must render through the exporter installed by hand"
    );

    println!("\npipeline exit: {:?}", report.state);
    println!("final watermarks: {:?}", report.final_watermarks);
    println!("rows written ({}): {rows:?}", rows.len());
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The example is the test. `cargo run --example` still runs `main`;
    /// under `--test` the harness makes `main` an ordinary function and this
    /// its only caller.
    #[test]
    fn runs_to_completion() {
        super::main().expect("the example must run clean");
    }
}
