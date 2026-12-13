//! The warning for a record skipped under `on_error: skip` locates the
//! record and holds none of its content.
//!
//! One test, because it installs the process's global log capture: the
//! pipeline's threads log to the global subscriber.

use serde::Deserialize;
use spate_core::config::PipelineConfig;
use spate_core::deser::{Deserializer, Owned};
use spate_core::ops::chain_owned;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::KeyHashRouter;
use spate_core::source::LaneId;
use spate_csv::{CsvFormat, CsvFormatConfig, CsvFraming, CsvRow, TsvFormat, TsvFormatConfig};
use spate_test::{HANG, LogCapture, PipelineRun, TestEncoder, capture_sink, scripted_source};
use tracing::Level;

fn config(name: &str) -> String {
    format!(
        r#"
pipeline: {{ name: {name}, threads: 1, io_threads: 1 }}
admin: {{ listen: none }}
metrics: {{ exporter: none }}
checkpoint: {{ interval: 100ms }}
source: {{ scripted: {{}} }}
sink: {{ capture: {{}} }}
"#
    )
}

#[derive(Deserialize)]
#[expect(dead_code, reason = "decoded, never read")]
struct Typed {
    n: u32,
    name: String,
}

/// Runs `good` and then `refused` through a pipeline on partition 3, so the
/// refused payload sits at offset 1.
fn run<T, D>(name: &str, deser: D, good: &[u8], refused: &[u8])
where
    T: Send + 'static,
    D: Deserializer<Owned<T>> + Clone + Send + 'static,
{
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let runtime = Pipeline::from_config(PipelineConfig::from_str(&config(name)).expect("config"))
        .expect("builder")
        .sink(sink)
        .expect("sink")
        .chains(move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<T, _>(deser.clone(), &ctx.pipeline, "main")
                .map(|_: T| b"row".to_vec())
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
    let p = PartitionId(3);
    handle.assign_lanes(&[(LaneId(0), p)]);
    handle.push(p, None, good);
    let refused_at = handle.push(p, None, refused);
    assert_eq!(refused_at, 1, "the refused payload's offset");
    handle.wait_committed(HANG, p, refused_at + 1);
    shutdown.trigger();
    let report = run
        .wait_exit(HANG)
        .expect("the pipeline did not stop")
        .expect("run");
    assert_eq!(report.exit_code(), 0, "{name}");
}

#[test]
fn the_skip_line_locates_the_record_and_omits_its_content() {
    let logs = LogCapture::install_global(Level::WARN);
    let csv = CsvFormat::new(CsvFormatConfig::default()).expect("csv");
    let tsv = TsvFormat::new(TsvFormatConfig::default()).expect("tsv");

    run::<Typed, _>(
        "csv-wrong-type",
        csv.serde_deserializer::<Typed>(),
        b"1,a",
        b"hunter2,a",
    );
    run::<Typed, _>(
        "csv-bare-quote",
        csv.serde_deserializer::<Typed>(),
        b"1,a",
        b"1,hunt\"er2",
    );
    run::<Typed, _>(
        "csv-ragged",
        csv.serde_deserializer::<Typed>(),
        b"1,a",
        b"1,a,hunter2",
    );
    run::<Typed, _>(
        "csv-document",
        csv.clone()
            .with_framing(CsvFraming::Document)
            .serde_deserializer::<Typed>(),
        b"1,a\n",
        b"2,b\nhunter2,c\n",
    );
    run::<CsvRow, _>(
        "tsv-bad-hex",
        tsv.row_deserializer(),
        b"1\ta",
        b"hunter2\\xZZ\ta",
    );

    let lines = logs.lines();
    let skipped: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("record skipped by on_error policy"))
        .collect();
    assert_eq!(
        skipped.len(),
        5,
        "one skip line per case, within the limiter's five: {lines:#?}"
    );
    for line in &skipped {
        assert!(
            line.contains("partition=3 offset=1"),
            "the skip line does not locate the payload: {line}"
        );
        assert!(line.contains("reason=\"malformed\""), "{line}");
    }
    assert!(skipped[3].contains("record=1"), "{}", skipped[3]);
    assert!(skipped[4].contains("tsv record skipped"), "{}", skipped[4]);
    let quoted: Vec<&String> = lines.iter().filter(|l| l.contains("hunter2")).collect();
    assert!(
        quoted.is_empty(),
        "a line holds record content: {quoted:#?}"
    );
}
