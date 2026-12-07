//! A CSV payload with a header decodes into one record per row, and a bad row
//! is skipped and counted rather than ending the run.
//!
//! Shows the CSV deserializer reading **N records from one payload** under
//! `CsvFraming::Document`, binding each row to a struct by the payload's
//! header, with a row whose `amount` is not a number skipped and counted
//! (`spate_csv_deser_records_dropped_total`). The source offset commits once
//! every surviving record is durably written (at-least-once). Runs anywhere
//! via `spate-test`'s in-memory pieces, with no external systems:
//!
//! ```sh
//! cargo run -p spate --features csv --example csv_document_records
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-RANK:  22
// INDEX-TIER:  getting-started
// INDEX-GOAL:  decode the rows of a CSV payload with a header and skip a bad row rather than stop
// INDEX-TECH:  CSV
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::csv::{CsvDeserializerBuilder, CsvFraming};
use spate::prelude::*;
use spate::source::LaneId;
use spate_test::{TestEncoder, capture_sink, scripted_source};
use std::time::Duration;

// ANCHOR: config
const CONFIG: &str = r#"
pipeline: { name: csv-document-demo, threads: 1 }
admin: { listen: none }
checkpoint: { interval: 200ms }
metrics: { exporter: none }
source: { scripted: {} }
deserializer:
  csv:
    header: true     # each payload's first row names its columns
    on_error: skip   # a bad row is dropped and counted
sink: { capture: {} }
"#;
// ANCHOR_END: config

#[derive(Debug, Deserialize)]
struct Payment {
    order: String,
    amount: f64,
    #[expect(dead_code, reason = "decoded but not projected into the sink row")]
    note: Option<String>,
}

#[expect(
    clippy::disallowed_methods,
    reason = "the example joins the pipeline thread before it returns"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(CONFIG)?)?;

    // ANCHOR: deserializer
    let section = pipeline
        .config()
        .deserializer
        .as_ref()
        .ok_or("no deserializer")?;
    let csv =
        CsvDeserializerBuilder::from_component_config(section)?.with_framing(CsvFraming::Document);
    // ANCHOR_END: deserializer

    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let pool_cfg = {
        let mut cfg = SinkPoolConfig::default();
        cfg.batch.linger = Duration::from_millis(50); // flush quickly for the demo
        cfg
    };
    let sink = sink.with_pool_config(pool_cfg);

    // CSV in → typed `Payment` → project to a row → capturing sink.
    let runtime = pipeline
        .sink(sink)?
        .chains(move |ctx| {
            let chunk_cfg = ctx.chunk();
            chain_owned::<Payment, _>(csv.build_serde::<Payment>())
                .with_metrics(ctx.pipeline, "main")
                .map(|p: Payment| format!("{}={}", p.order, p.amount).into_bytes())
                .sink(
                    TestEncoder,
                    KeyHashRouter,
                    chunk_cfg,
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        })
        .with_options(RuntimeOptions {
            handle_signals: false,
            ..RuntimeOptions::default()
        })
        .into_runtime(source)?;
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());

    // One payload: a header, then three rows. The second row's amount is not
    // a number, so it is skipped; the quoted note holds a comma.
    let p0 = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p0)]);
    let payload = concat!(
        "amount,order,note\r\n",
        "12.50,o-1,\"gift, wrapped\"\r\n",
        "twelve,o-2,\r\n",
        "7.25,o-3,\r\n",
    )
    .as_bytes();
    let last = handle.push(p0, Some(b"demo"), payload);

    handle.wait_committed(Duration::from_secs(10), p0, last + 1);
    shutdown.trigger();
    let report = join.join().expect("pipeline thread")?;

    let rows: Vec<String> = script
        .writes()
        .iter()
        .flat_map(|w| spate_test::decode_rows(&w.payload))
        .map(|r| String::from_utf8_lossy(&r).into_owned())
        .collect();

    println!("\npipeline exit: {:?}", report.state);
    println!("rows written ({}): {rows:?}", rows.len());
    assert_eq!(rows.len(), 2, "3 rows: 1 with a bad amount skipped");
    assert!(rows.contains(&"o-1=12.5".to_string()));
    assert!(rows.contains(&"o-3=7.25".to_string()));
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
