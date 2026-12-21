//! A pipeline over `TestDeserializer`'s `NotReady` and `Fatal` modes: a
//! payload that is not ready is replayed and delivered, and a fatal payload
//! ends the run.

use spate_core::config::PipelineConfig;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{
    HANG, PipelineRun, TestDeserializer, TestEncoder, capture_sink, decode_rows, metric_value,
    scripted_source, unique_name,
};

const P: PartitionId = PartitionId(0);

/// A pipeline named `name` over a scripted source and a capture sink, with
/// `metrics` as its `metrics:` section.
fn pipeline(name: &str, metrics: &str) -> Pipeline {
    let config = PipelineConfig::from_str(&format!(
        r"
pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}
admin: {{ listen: none }}
metrics: {metrics}
checkpoint: {{ interval: 100ms, drain_timeout: 1h }}
source: {{ scripted: {{}} }}
sink: {{ capture: {{}} }}
"
    ))
    .expect("config");
    Pipeline::from_config(config).expect("builder")
}

/// A marked payload answers `NotReady` three times. The pipeline replays it
/// until it decodes, delivers every row once and in order, and counts the
/// three replays.
#[test]
fn a_not_ready_payload_is_replayed_and_delivered() {
    let name = unique_name("deser-not-ready");
    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let deser = TestDeserializer::not_ready_on_prefix(&b"wait:"[..], 3);
    let builder = pipeline(&name, "{}");
    let exposition = builder.metrics().clone();
    let runtime = builder
        .sink(sink)
        .expect("sink")
        .chains(move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<Vec<u8>, _>(deser.clone(), &ctx.pipeline, "main")
                .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
                .build()
        })
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)
        .expect("into_runtime");
    let shutdown = runtime.shutdown_handle();
    let run = PipelineRun::spawn(move || runtime.run());

    handle.assign_lanes(&[(LaneId(0), P)]);
    handle.push(P, None, b"a");
    handle.push(P, None, b"wait:b");
    let last = handle.push(P, None, b"c");
    handle.wait_committed(HANG, P, last + 1);
    shutdown.trigger();
    let report = run
        .wait_exit(HANG)
        .expect("the run exits after shutdown")
        .expect("run");
    assert!(
        matches!(report.state, ExitState::Completed),
        "{:?}",
        report.state
    );

    let rows: Vec<Vec<u8>> = script
        .writes()
        .iter()
        .flat_map(|w| decode_rows(&w.payload))
        .collect();
    assert_eq!(rows, [&b"a"[..], b"wait:b", b"c"]);
    let rendered = exposition.render();
    assert_eq!(
        metric_value(
            &rendered,
            "spate_deser_not_ready_replays_total",
            &[("pipeline", &name)]
        ),
        Some(3.0),
        "{rendered}"
    );
}

/// A marked payload fails with `Fatal` under the chain's default `Skip`
/// policy, and the run fails naming the deserializer and the marker.
#[test]
fn a_fatal_payload_ends_the_run() {
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let runtime = pipeline(&unique_name("deser-fatal"), "{ exporter: none }")
        .sink(sink)
        .expect("sink")
        .chains(move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<Vec<u8>, _>(
                TestDeserializer::fatal_on_prefix(&b"fatal:"[..]),
                &ctx.pipeline,
                "main",
            )
            .sink(TestEncoder, KeyHashRouter, chunk, ctx.queues, ctx.budget)
            .build()
        })
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)
        .expect("into_runtime");
    let run = PipelineRun::spawn(move || runtime.run());

    handle.assign_lanes(&[(LaneId(0), P)]);
    handle.push(P, None, b"a");
    handle.push(P, None, b"fatal:b");
    let report = run
        .wait_exit(HANG)
        .expect("the pipeline did not stop on the fatal payload")
        .expect("run");
    let ExitState::Failed(failure) = report.state else {
        panic!("expected a failed exit, got {:?}", report.state);
    };
    assert_eq!(failure.component, "deserializer");
    assert_eq!(
        failure.reason,
        "payload starts with test marker [102, 97, 116, 97, 108, 58]"
    );
}
