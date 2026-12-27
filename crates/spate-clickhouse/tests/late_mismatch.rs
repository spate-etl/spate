//! A column that first shows its type on a later record stops the pipeline
//! when that type is wrong, and the record is never sent.

use serde::Serialize;
use spate_clickhouse::ClickHouseFormatEncoder;
use spate_clickhouse::testing::{
    ClickHouseNativeEncoder, ClickHouseRowBinaryEncoder, NativeSchema, native_format_encoder,
    rowbinary_format_encoder,
};
use spate_core::config::PipelineConfig;
use spate_core::deser::Owned;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_test::{
    HANG, PipelineRun, TestDeserializer, capture_sink, chain_runtime, scripted_source,
};

const CONFIG: &str = r#"
pipeline: { name: late-mismatch, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 100ms }
source: { scripted: {} }
sink: { capture: {} }
"#;

const COLUMNS: &[(&str, &str)] = &[("marker", "String"), ("score", "Nullable(Int64)")];

/// `score` has the wrong width for its column.
#[derive(Serialize)]
struct Row {
    marker: String,
    score: Option<i32>,
}

/// A payload that starts with `late` fills `score`; any other leaves it out.
fn row(payload: Vec<u8>) -> Row {
    let marker = String::from_utf8(payload).expect("utf-8");
    let score = marker.starts_with("late").then_some(7);
    Row { marker, score }
}

fn refuses(encoder: ClickHouseFormatEncoder<Owned<Row>>) {
    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let runtime = chain_runtime(
        Pipeline::from_config(PipelineConfig::from_str(CONFIG).expect("config")).expect("builder"),
        source,
        sink,
        RuntimeOptions::default(),
        move |ctx| {
            chain_owned::<Vec<u8>, _>(TestDeserializer::passthrough(), &ctx.pipeline, "main")
                .map(row)
                .sink(
                    encoder.clone(),
                    KeyHashRouter,
                    ctx.chunk(),
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        },
    );
    let run = PipelineRun::spawn(move || runtime.run());
    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    handle.push(p, None, b"early");
    handle.push(p, None, b"late");
    let report = run
        .wait_exit(HANG)
        .expect("the pipeline did not stop on the mismatch")
        .expect("run");
    let ExitState::Failed(failure) = report.state else {
        panic!("expected a failed exit, got {:?}", report.state);
    };
    assert!(
        failure
            .reason
            .contains("struct field `score` (Option<i32>) is not compatible with `score`"),
        "{}",
        failure.reason
    );
    let sent = script
        .writes()
        .iter()
        .any(|w| w.payload.windows(4).any(|b| b == b"late"));
    assert!(!sent, "the mismatched row was sent");
}

#[test]
fn a_late_mismatch_stops_a_rowbinary_pipeline() {
    refuses(rowbinary_format_encoder(
        ClickHouseRowBinaryEncoder::from_columns(COLUMNS),
    ));
}

#[test]
fn a_late_mismatch_stops_a_native_pipeline() {
    let schema = NativeSchema::from_columns(COLUMNS).expect("schema builds");
    refuses(native_format_encoder(ClickHouseNativeEncoder::new(schema)));
}
