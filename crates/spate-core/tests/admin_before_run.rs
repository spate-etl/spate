//! The builder's admin server answers from `Pipeline::from_config` on, before
//! `run`, and `/readyz` names each condition it still waits on.
#![cfg(not(loom))]

use std::net::{SocketAddr, TcpStream};

use spate_core::config::PipelineConfig;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::source::LaneId;
use spate_test::{
    HANG, PipelineRun, TestEncoder, capture_sink, passthrough_runtime, scripted_source,
    unique_name, wait_until,
};
use spate_test_support::http;

fn config(exporter: &str) -> PipelineConfig {
    PipelineConfig::from_str(&format!(
        "pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}\n\
         admin: {{ listen: 127.0.0.1:0 }}\n\
         metrics: {{ exporter: {exporter} }}\n\
         source: {{ scripted: {{}} }}\n\
         sink: {{ capture: {{}} }}\n",
        name = unique_name("admin-before-run"),
    ))
    .expect("config")
}

fn get(addr: SocketAddr, path: &str) -> (u16, String) {
    http(addr, "GET", path).unwrap_or_else(|e| panic!("GET {path}: {e}"))
}

/// Before `run`, liveness answers 200, readiness 503 naming the source
/// assignment and the sink connection, and `/metrics` serves the exposition.
#[test]
fn the_probes_answer_before_run() {
    let pipeline = Pipeline::from_config(config("prometheus")).expect("builder");
    let addr = pipeline.admin_addr().expect("an address");

    assert_eq!(get(addr, "/healthz"), (200, "ok".to_owned()));
    assert_eq!(
        get(addr, "/readyz"),
        (
            503,
            "awaiting source assignment\nawaiting sink connection\n".to_owned()
        )
    );
    assert_eq!(get(addr, "/metrics").0, 200);
}

/// A registered input holds `/readyz` at 503, alone once the pipeline's own
/// conditions are met, until it is marked ready. When `run` returns, the
/// server is closed.
#[test]
fn a_readiness_input_holds_readyz_until_marked() {
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let pipeline = Pipeline::from_config(config("none")).expect("builder");
    let addr = pipeline.admin_addr().expect("an address");
    let table = pipeline.readiness_input("loading lookup table geo");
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

    let waiting = (503, "loading lookup table geo\n".to_owned());
    wait_until(HANG, "only the table to be waited on", || {
        get(addr, "/readyz") == waiting
    });
    table.mark_ready();
    assert_eq!(get(addr, "/readyz"), (200, "ok".to_owned()));

    shutdown.trigger();
    let report = run.wait_exit(HANG).expect("run returns").expect("run");
    assert_eq!(report.exit_code(), 0, "clean drain");
    wait_until(HANG, "the admin port to refuse", || {
        TcpStream::connect(addr).is_err()
    });
}
