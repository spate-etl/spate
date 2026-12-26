//! A SIGTERM leaves a `passthrough_runtime` or `chain_runtime` run going, so a
//! signal stays the test process's. Its own test binary, with one test, since
//! the signal goes to the process.
#![cfg(unix)]

use spate_core::config::PipelineConfig;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, PipelineRuntime, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{
    BytesPassthrough, CaptureSink, PipelineRun, ScriptedSource, TestEncoder, capture_sink,
    chain_runtime, passthrough_runtime, scripted_source,
};
use tokio::runtime::Runtime;
use tokio::signal::unix::{Signal, SignalKind, signal};

const CONFIG: &str = r#"
pipeline: { name: signal-off, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 100ms, drain_timeout: 1h }
source: { scripted: {} }
sink: { capture: {} }
"#;

/// `handle_signals: true` in the options reaches neither function's run:
/// records keep committing after each SIGTERM, and the shutdown handle ends the
/// run.
#[test]
fn a_sigterm_leaves_the_run_going() {
    // A listener of the test's own replaces the default action, so the signal
    // does not end the test process, and tells the test it was delivered.
    let signals = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut listener = signals.block_on(async { signal(SignalKind::terminate()).unwrap() });

    outlives_sigterms(
        &signals,
        &mut listener,
        |pipeline, source, sink, options| {
            passthrough_runtime(pipeline, source, sink, TestEncoder, options)
        },
    );
    outlives_sigterms(
        &signals,
        &mut listener,
        |pipeline, source, sink, options| {
            chain_runtime(pipeline, source, sink, options, |ctx| {
                let chunk = ctx.chunk();
                chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "main")
                    .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
                    .build()
            })
        },
    );
}

/// Sends SIGTERMs to the run `assemble` builds and asserts it goes on.
#[track_caller]
fn outlives_sigterms(
    signals: &Runtime,
    listener: &mut Signal,
    assemble: impl FnOnce(
        Pipeline,
        ScriptedSource,
        CaptureSink,
        RuntimeOptions,
    ) -> PipelineRuntime<ScriptedSource>,
) {
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(CONFIG).expect("config")).expect("builder");
    let runtime = assemble(
        pipeline,
        source,
        sink,
        RuntimeOptions {
            handle_signals: true,
            ..RuntimeOptions::default()
        },
    );
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    let pid = std::process::id().to_string();
    // Each round commits a record before the next signal, so the io runtime
    // has had time to start any listener the run was given.
    for _ in 0..5 {
        let last = handle.push(p, None, b"row");
        handle.wait_committed(spate_test::HANG, p, last + 1);
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap();
        assert!(sent.success());
        signals
            .block_on(async { tokio::time::timeout(spate_test::HANG, listener.recv()).await })
            .expect("the test's listener saw the signal");
    }

    shutdown.trigger();
    let report = run
        .wait_exit(spate_test::HANG)
        .expect("the run exits")
        .expect("run");
    assert_eq!(report.exit_code(), 0, "clean drain");
}
