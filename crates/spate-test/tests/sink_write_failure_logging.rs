//! The warning for a failed sink write names the sink, the shard and the
//! replica's label.
//!
//! One test, because it installs the process's global log capture: the sink's
//! workers log from the pipeline's I/O threads.

use spate_core::config::PipelineConfig;
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::{KeyHashRouter, SinkBundle};
use spate_core::source::LaneId;
use spate_test::{
    BytesPassthrough, HANG, LogCapture, PipelineRun, TestEncoder, WriteOutcome, capture_sink,
    scripted_source,
};

const CONFIG: &str = r#"
pipeline: { name: sink-write-failure-logging, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
source: { scripted: {} }
sink: { capture: {}, batch: { max_rows: 1 } }
"#;

#[test]
fn a_failed_write_is_logged_with_its_sink_shard_and_replica_label() {
    let logs = LogCapture::install_global(tracing::Level::WARN);

    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    script.enqueue_global(WriteOutcome::retryable("refused"));
    let sink = sink
        .into_parts()
        .with_replica_labels(vec![vec!["primary".to_owned()]]);
    let runtime = Pipeline::from_config(PipelineConfig::from_str(CONFIG).expect("config"))
        .expect("builder")
        .sink(sink)
        .expect("sink")
        .chains(|ctx| {
            let chunk = ctx.chunk();
            chain_owned::<Vec<u8>, _>(BytesPassthrough, &ctx.pipeline, "main")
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

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    handle.push(p, None, b"apple");

    let line = logs.wait_for_line(HANG, "sink write failed");
    shutdown.trigger();
    run.wait_exit(HANG)
        .expect("the pipeline stops")
        .expect("run");
    assert!(
        line.contains("sink=default shard=0 replica=primary attempts=1 "),
        "{line}"
    );
}
