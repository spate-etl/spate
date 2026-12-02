//! A builder-assembled run serves the admin server the builder bound and
//! binds no second one.
//!
//! One test in its own binary, because the capture below is a process-wide
//! global subscriber and `cargo test` shares one process across a binary.
#![cfg(not(loom))]

use spate_core::config::PipelineConfig;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::source::LaneId;
use spate_test::{
    HANG, LogCapture, PipelineRun, TestEncoder, capture_sink, passthrough_runtime, scripted_source,
    unique_name, wait_until,
};
use spate_test_support::http;

#[test]
fn a_builder_run_binds_one_admin_server() {
    let capture = LogCapture::install_global(tracing::Level::INFO);
    let config = PipelineConfig::from_str(&format!(
        "pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}\n\
         admin: {{ listen: 127.0.0.1:0 }}\n\
         metrics: {{ exporter: none }}\n\
         source: {{ scripted: {{}} }}\n\
         sink: {{ capture: {{}} }}\n",
        name = unique_name("admin-single-bind"),
    ))
    .expect("config");
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let pipeline = Pipeline::from_config(config).expect("builder");
    let addr = pipeline.admin_addr().expect("an address");
    let runtime = passthrough_runtime(
        pipeline,
        source,
        sink,
        TestEncoder,
        RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        },
    );
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());
    handle.assign_lanes(&[(LaneId(0), PartitionId(0))]);
    // Ready means the drivers run and `run` is past the point where it would
    // bind a server of its own.
    wait_until(HANG, "the pipeline to be ready", || {
        http(addr, "GET", "/readyz").is_ok_and(|(status, _)| status == 200)
    });
    let listening = || {
        capture
            .lines()
            .iter()
            .filter(|line| line.contains("admin server listening"))
            .count()
    };
    let while_running = listening();

    shutdown.trigger();
    let report = run.wait_exit(HANG).expect("run returns").expect("run");

    assert_eq!(while_running, 1, "{:?}", capture.lines());
    assert_eq!(listening(), 1);
    assert_eq!(report.exit_code(), 0, "clean drain");
}
