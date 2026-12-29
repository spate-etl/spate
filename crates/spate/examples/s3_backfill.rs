//! Bounded S3 backfill, runnable without any infrastructure.
//!
//! Point the S3 source at a bucket prefix and it streams every object's
//! NDJSON records through the pipeline and **terminates the pipeline
//! itself** once the prefix is exhausted, with no shutdown trigger. The
//! `feed:` section's `memory` backend runs the source on the in-process feed,
//! which keeps nothing across a restart, so a second run lists and reads the
//! whole prefix again. That is at-least-once, safe but wasteful, and the startup
//! WARN says so. Resume and multi-instance sharing come from a durable feed
//! filled by a separate lister run; see the `s3_sqs_backfill` and
//! `s3_kafka_backfill` examples.
//!
//! Object storage here is a local directory (`file://`); against real S3
//! swap the URLs (`s3://bucket/prefix/`), and name an `s3` store under
//! `stores:` whose `object_store` map holds the credentials and region. The S3 source is format-agnostic: we wire the
//! format's framer factory into it in code, here the one
//! [`JsonFormat::framer_factory`] returns, so it hands each line to the chain
//! as one payload, and the JSON
//! deserializer from the same hub keeps its default `JsonFraming::Single`.
//!
//! ```sh
//! cargo run -p spate --features s3,json --example s3_backfill
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  bounded-jobs
// INDEX-GOAL:  backfill historical records from object storage and stop when the prefix is done
// INDEX-TECH:  object storage
// INDEX-NEEDS: nothing; it stages a `file://` bucket

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::hash::FastMap;
use spate::json::JsonFormat;
use spate::prelude::*;
use spate::s3::S3Source;
use spate_test::{TestEncoder, capture_sink};
use std::io::Write as _;
use std::time::Duration;

/// One NDJSON line in the staged objects: a captured payment, the storefront
/// event a backfill of settled money reads.
#[derive(Debug, Deserialize)]
struct PaymentCaptured {
    order_id: u64,
    amount_cents: u64,
    currency: String,
}

impl PaymentCaptured {
    /// The row the sink takes: the order and its amount in US cents, at `rate`
    /// ten-thousandths of a dollar to one unit of the payment's currency.
    fn in_usd(self, rate: &u64) -> Vec<u8> {
        format!("{}={}", self.order_id, self.amount_cents * rate / 10_000).into_bytes()
    }
}

/// The `feed:` section, kept out of `format!` so the page that transcludes it
/// shows the text a pipeline file holds.
const FEED: &str = r#"
# ANCHOR: feed
feed:
  memory: {}
  units_held: 32
# ANCHOR_END: feed
"#;

/// Every row but the empty payment and the one in an unknown currency.
const EXPECTED: [&str; 4] = ["1001=19300", "1002=6031", "1003=129000", "1004=9875"];

fn config_yaml(root: &std::path::Path) -> String {
    format!(
        r#"
pipeline: {{ name: s3-backfill-demo, threads: 1 }}
admin: {{ listen: none }}
checkpoint: {{ interval: 200ms }}
metrics: {{ exporter: none }}
{FEED}source:
  s3:
    url: "file://{data}/"
deserializer:
  json: {{}}
sink: {{ capture: {{}} }}
"#,
        data = root.join("data").display(),
    )
}

/// One full pipeline run; returns the rows the sink durably wrote.
fn run_once(yaml: &str) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    // The S3 source is a transport; the format supplies the framer. One
    // `JsonFormat` built from the `deserializer: { json: {} }` section hands
    // out both the JSON Lines framer (bounded at 64 MiB per record), so each
    // line becomes one payload, and the deserializer. The section carries only
    // decode knobs.
    // ANCHOR: source
    let pipeline = Pipeline::from_config(PipelineConfig::from_str(yaml)?)?;
    // ANCHOR: framer
    // ANCHOR: format
    let json = JsonFormat::from_component_config(pipeline.config().deserializer_config()?)?;
    // ANCHOR_END: format
    let source = S3Source::from_component_config(
        &pipeline.config().source,
        &pipeline.io_handle(),
        json.framer_factory(64 << 20),
    )?;
    // ANCHOR_END: framer
    // ANCHOR_END: source
    let (sink, script) = capture_sink(1, 1);
    let sink = sink.with_pool_config({
        let mut cfg = SinkPoolConfig::default();
        cfg.batch.linger = Duration::from_millis(50);
        cfg
    });

    let report = pipeline
        .sink(sink)?
        .chains(move |ctx| {
            let chunk_cfg = ctx.chunk();
            let rates = FastMap::from_iter([("USD", 10_000), ("EUR", 12_500)]);
            // The S3 lane already frames JSON Lines (one line = one payload),
            // so the deserializer keeps the default `JsonFraming::Single`.
            // ANCHOR: deserializer
            let deser = json.serde_deserializer::<PaymentCaptured>();
            // ANCHOR_END: deserializer
            chain_owned::<PaymentCaptured, _>(deser, &ctx.pipeline, "main")
                // ANCHOR: transform
                .filter(|p: &PaymentCaptured| p.amount_cents > 0)
                .try_map(
                    move |p: PaymentCaptured| {
                        let rate = rates.get(&*p.currency);
                        rate.map(|r| p.in_usd(r)).ok_or("unknown currency")
                    },
                    ErrorPolicy::Skip,
                )
                // ANCHOR_END: transform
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
        // The bounded source completes the pipeline itself: `run` returns
        // once the prefix is exhausted, committed, and drained.
        .run(source)?;

    println!("pipeline exit: {:?}", report.state);
    assert_eq!(report.state, ExitState::Completed);
    Ok(script
        .writes()
        .iter()
        .flat_map(|w| spate_test::decode_rows(&w.payload))
        .map(|r| String::from_utf8_lossy(&r).into_owned())
        .collect())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(spate::telemetry::LogFormat::Pretty, "info");

    // Stage a tiny "bucket": two NDJSON objects, one of them gzipped
    // (codec picked per object by extension).
    let root = tempfile::tempdir()?;
    std::fs::create_dir_all(root.path().join("data"))?;
    std::fs::write(
        root.path().join("data/2026-07-13.ndjson"),
        concat!(
            "{\"order_id\":1001,\"amount_cents\":19300,\"currency\":\"USD\"}\n",
            "{\"order_id\":1002,\"amount_cents\":4825,\"currency\":\"EUR\"}\n",
            // Empty, so the filter drops it.
            "{\"order_id\":1005,\"amount_cents\":0,\"currency\":\"USD\"}\n",
        ),
    )?;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(
        concat!(
            "{\"order_id\":1003,\"amount_cents\":129000,\"currency\":\"USD\"}\n",
            "{\"order_id\":1004,\"amount_cents\":7900,\"currency\":\"EUR\"}\n",
            // No rate for this currency, so the transform's policy skips it.
            "{\"order_id\":1006,\"amount_cents\":500,\"currency\":\"XTS\"}\n",
        )
        .as_bytes(),
    )?;
    std::fs::write(root.path().join("data/2026-07-14.ndjson.gz"), gz.finish()?)?;

    let yaml = config_yaml(root.path());

    println!("── run 1: fresh backfill ──");
    let mut rows = run_once(&yaml)?;
    rows.sort();
    println!("rows written ({}): {rows:?}", rows.len());
    assert_eq!(rows, EXPECTED);

    println!("\n── run 2: rerun on the in-process feed ──");
    let mut rows = run_once(&yaml)?;
    rows.sort();
    println!(
        "rows written ({}): the in-process feed died with run 1, so the rerun \
         replayed the prefix; a durable feed is what resumes",
        rows.len()
    );
    assert_eq!(rows, EXPECTED);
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
