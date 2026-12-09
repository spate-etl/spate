//! `Document` payloads through a chain built with `with_metrics`, the way the
//! runtime drives a source: which records reach the sink, which drops are
//! counted and in which family, and the failure a pipeline stops with.

use serde::Deserialize;
use spate_core::backpressure::InflightBudget;
use spate_core::checkpoint::Checkpointer;
use spate_core::config::{ErrorPolicyWire, PipelineConfig};
use spate_core::deser::{Deserializer, Owned};
use spate_core::error::ErrorPolicy;
use spate_core::ops::{ChunkConfig, PushOutcome, chain_owned};
use spate_core::pipeline::{ExitState, Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::sink::{KeyHashRouter, shard_queues};
use spate_core::source::{LaneId, Source, SourceCtx, SourceEvent, SourceLane};
use spate_csv::{CsvFormat, CsvFormatConfig, CsvFraming, TsvFormat, TsvFormatConfig};
use spate_test::{
    HANG, PipelineRun, TestEncoder, capture_sink, metric_value, render_metrics, scripted_source,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct Event {
    #[expect(dead_code, reason = "decoded to type-check the record, never read")]
    id: u32,
    #[expect(dead_code, reason = "decoded to type-check the record, never read")]
    name: String,
}

fn csv(on_error: ErrorPolicyWire, header: bool) -> CsvFormat {
    let mut config = CsvFormatConfig::default();
    config.on_error = on_error;
    config.header = header;
    config.columns = Some(vec!["id".into(), "name".into()]);
    CsvFormat::new(config)
        .expect("the config validates")
        .with_framing(CsvFraming::Document)
}

/// Decode one payload through a chain built with
/// `with_metrics(pipeline, "main")` and the chain's error `policy`.
fn decode<T, D>(pipeline: &'static str, deser: D, policy: ErrorPolicy, payload: &[u8])
where
    T: Send + 'static,
    D: Deserializer<Owned<T>> + Send + 'static,
{
    const P0: PartitionId = PartitionId(0);
    const L0: LaneId = LaneId(0);

    let (queues, _rxs) = shard_queues(1, 4096);
    let mut chain = chain_owned::<T, _>(deser)
        .with_metrics(pipeline, "main")
        .with_deser_error_policy(policy)
        .map(|_: T| b"row".to_vec())
        .sink(
            TestEncoder,
            KeyHashRouter,
            ChunkConfig::default(),
            queues,
            Arc::new(InflightBudget::new()),
        )
        .build();

    let mut cp = Checkpointer::new();
    let (mut source, handle) = scripted_source();
    source.open(SourceCtx::new(cp.handle())).unwrap();
    cp.begin_epoch(&[P0], 1);
    handle.assign_lanes(&[(L0, P0)]);
    let mut lanes = match source.poll_events(Duration::from_millis(100)).unwrap() {
        SourceEvent::LanesAssigned(lanes) => lanes,
        other => panic!("expected assignment, got {other:?}"),
    };
    handle.push(P0, None, payload);
    let mut batch = lanes[0]
        .poll(512, Duration::from_millis(100))
        .unwrap()
        .expect("one batch");
    assert!(matches!(chain.push_batch(&mut batch, 0), PushOutcome::Done));
    assert!(matches!(chain.flush(), PushOutcome::Done));
}

/// The count of a series, with the labels a chain's deserializer stage has.
fn count(rendered: &str, pipeline: &str, name: &str, ty: &str, extra: (&str, &str)) -> f64 {
    let labels = [
        ("pipeline", pipeline),
        ("component", "main.deserializer"),
        ("component_type", ty),
        extra,
    ];
    metric_value(rendered, name, &labels)
        .unwrap_or_else(|| panic!("no {name} {labels:?}:\n{rendered}"))
}

const BAD_ROW: &[u8] = b"1,a\nhunter2,b\n3,c\n";

/// Under `on_error: skip` the bad record is dropped and counted in the CSV
/// family, which joins the chain's stage; the rest reach the sink.
#[test]
fn skip_drops_one_record_and_emits_the_rest() {
    const PIPELINE: &str = "csv-skip";
    let rendered = render_metrics(|| {
        decode::<Event, _>(
            PIPELINE,
            csv(ErrorPolicyWire::Skip, false).serde_deserializer(),
            ErrorPolicy::Skip,
            BAD_ROW,
        );
    });
    let ok = ("outcome", "ok");
    assert_eq!(
        count(&rendered, PIPELINE, "spate_deser_records_total", "csv", ok),
        2.0
    );
    let malformed = ("reason", "malformed");
    let dropped = "spate_csv_deser_records_dropped_total";
    assert_eq!(count(&rendered, PIPELINE, dropped, "csv", malformed), 1.0);
}

/// Under `on_error: fail` the payload emits nothing, and the chain's default
/// `Skip` drops it whole, counted in the core family.
#[test]
fn fail_under_the_chain_skip_policy_drops_the_payload_whole() {
    const PIPELINE: &str = "csv-fail-skip";
    let rendered = render_metrics(|| {
        decode::<Event, _>(
            PIPELINE,
            csv(ErrorPolicyWire::Fail, false).serde_deserializer(),
            ErrorPolicy::Skip,
            BAD_ROW,
        );
    });
    let ok = ("outcome", "ok");
    assert_eq!(
        count(&rendered, PIPELINE, "spate_deser_records_total", "csv", ok),
        0.0
    );
    let policy = ("reason", "skip_policy");
    let core = "spate_deser_records_dropped_total";
    assert_eq!(count(&rendered, PIPELINE, core, "csv", policy), 1.0);
    let malformed = ("reason", "malformed");
    let dropped = "spate_csv_deser_records_dropped_total";
    assert_eq!(count(&rendered, PIPELINE, dropped, "csv", malformed), 0.0);
}

/// A header that differs from `columns` is one `header` drop, and none of
/// its records is counted on its own.
#[test]
fn a_header_mismatch_is_counted_once() {
    const PIPELINE: &str = "csv-header";
    let rendered = render_metrics(|| {
        decode::<Event, _>(
            PIPELINE,
            csv(ErrorPolicyWire::Skip, true).serde_deserializer(),
            ErrorPolicy::Skip,
            b"id,hunter2\n1,a\n2,b\n",
        );
    });
    let dropped = "spate_csv_deser_records_dropped_total";
    assert_eq!(
        count(&rendered, PIPELINE, dropped, "csv", ("reason", "header")),
        1.0
    );
    assert_eq!(
        count(&rendered, PIPELINE, dropped, "csv", ("reason", "malformed")),
        0.0
    );
}

/// The TSV key scopes its own family, `spate_tsv_deser_*`, for both
/// deserializers.
#[test]
fn a_tsv_drop_joins_the_deser_stage() {
    for (pipeline, typed) in [("tsv-serde", true), ("tsv-row", false)] {
        let rendered = render_metrics(|| {
            let mut config = TsvFormatConfig::default();
            config.columns = Some(vec!["id".into(), "name".into()]);
            let format = TsvFormat::new(config)
                .expect("the config validates")
                .with_framing(CsvFraming::Document);
            let payload = b"1\ta\n2\tb\\x4\n";
            if typed {
                decode::<Event, _>(
                    pipeline,
                    format.serde_deserializer(),
                    ErrorPolicy::Skip,
                    payload,
                );
            } else {
                decode(
                    pipeline,
                    format.row_deserializer(),
                    ErrorPolicy::Skip,
                    payload,
                );
            }
        });
        let dropped = "spate_tsv_deser_records_dropped_total";
        assert_eq!(
            count(&rendered, pipeline, dropped, "tsv", ("reason", "malformed")),
            1.0
        );
        let ok = ("outcome", "ok");
        assert_eq!(
            count(&rendered, pipeline, "spate_deser_records_total", "tsv", ok),
            1.0
        );
    }
}

const CONFIG: &str = r#"
pipeline: { name: csv-refusal-text, threads: 1, io_threads: 1 }
admin: { listen: none }
metrics: { exporter: none }
checkpoint: { interval: 100ms }
source: { scripted: {} }
deserializer:
  csv: { on_error: fail, columns: [id, name] }
sink: { capture: {} }
"#;

/// Under `on_error: fail` and the chain's `Fail` policy the pipeline stops
/// with no record of the payload past the deserializer, and its failure
/// reason names the record and column and holds none of the record.
#[test]
fn fail_under_the_chain_fail_policy_stops_without_quoting_the_record() {
    let passed = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&passed);
    let (source, handle) = scripted_source();
    let (sink, _script) = capture_sink(1, 1);
    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(CONFIG).expect("config")).expect("format");
    let deser = CsvFormat::from_component_config(
        pipeline
            .config()
            .deserializer
            .as_ref()
            .expect("deserializer"),
    )
    .expect("csv format")
    .with_framing(CsvFraming::Document)
    .serde_deserializer::<Event>();
    let runtime = pipeline
        .sink(sink)
        .expect("sink")
        .chains(move |ctx| {
            let chunk = ctx.chunk();
            chain_owned::<Event, _>(deser.clone())
                .with_deser_error_policy(ErrorPolicy::Fail)
                .map({
                    let seen = Arc::clone(&seen);
                    move |_: Event| {
                        seen.store(true, Ordering::SeqCst);
                        b"row".to_vec()
                    }
                })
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
    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    handle.push(p, None, BAD_ROW);

    // The good first row reaching the chain means the payload was not refused
    // whole, and the pipeline would then run on. Check for it between short
    // waits for the exit, so that case fails at once.
    let step = Duration::from_millis(50);
    let mut exit = None;
    for _ in 0..HANG.as_millis() / step.as_millis() {
        assert!(
            !passed.load(Ordering::SeqCst),
            "a record of the refused payload passed the deserializer"
        );
        exit = run.wait_exit(step);
        if exit.is_some() {
            break;
        }
    }
    let report = exit
        .expect("the pipeline did not stop on the refused payload")
        .expect("run");
    assert!(
        !passed.load(Ordering::SeqCst),
        "a record passed before the stop"
    );
    let ExitState::Failed(failure) = report.state else {
        panic!("expected a failed exit, got {:?}", report.state);
    };
    assert_eq!(
        failure.reason,
        "malformed payload: malformed: record 1, column 0: the field is not an integer in the \
         field type's range"
    );
}
