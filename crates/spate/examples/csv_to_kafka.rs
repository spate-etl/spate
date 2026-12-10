//! Kafka → chain → **Kafka as CSV**: read JSON payments and write each one as
//! a CSV line for a downstream reader that takes delimited text.
//!
//! The code picks the formats. The YAML sets their options: the sink's
//! `encoder: { csv: ... }` block holds the CSV dialect, here with `;` as the
//! delimiter. [`Pipeline::claim_encoder`] hands that block to
//! [`CsvFormat::from_component_config`], and `encoder()` refuses at startup
//! a key only reading uses, such as `header`.
//!
//! Each message is one record on one line, with no line feed and no header.
//! The same `csv:` section's deserializer reads it back.
//!
//! # Delivery semantics
//!
//! At-least-once: a source offset commits once the delivery report for its
//! message arrives. A replay can repeat a message on the output topic.
//!
//! # Run it
//!
//! Needs Kafka (`KAFKA_BROKERS`) with both topics created: the sink never
//! creates a topic. SIGTERM drains gracefully.
//!
//! ```sh
//! cargo run --release -p spate --example csv_to_kafka --features csv,json,kafka
//! ```

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  production
// INDEX-GOAL:  re-encode a JSON topic as CSV for a delimited-text reader
// INDEX-TECH:  Kafka, JSON, CSV
// INDEX-NEEDS: Kafka

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::{Deserialize, Serialize};
use spate::csv::CsvFormat;
use spate::json::JsonFormat;
use spate::kafka::{KafkaSink, KafkaSource};
use spate::prelude::*;
use std::path::Path;

/// One payment, read from JSON and written as CSV. Field order is the
/// column order. `note` is `None` when the JSON has none, and CSV writes it
/// as the section's `null_marker`.
#[derive(Debug, Deserialize, Serialize)]
struct Payment {
    id: u64,
    account: String,
    amount_cents: i64,
    currency: String,
    note: Option<String>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config_path = std::env::var("SPATE_CONFIG")
        .unwrap_or_else(|_| "crates/spate/examples/csv_to_kafka.yaml".to_string());
    let pipeline = Pipeline::from_path(Path::new(&config_path))?;

    let source = KafkaSource::from_component_config(&pipeline.config().source)?;
    let json = match &pipeline.config().deserializer {
        Some(section) => JsonFormat::from_component_config(section)?,
        None => JsonFormat::default(),
    };

    // ANCHOR: encoder
    let sink = KafkaSink::from_component_config(pipeline.config().sink_config("default")?)?;
    // The sink's `encoder:` block, or the default dialect when it has none.
    let csv = match pipeline.claim_encoder("default")? {
        Some(section) => CsvFormat::from_component_config(section)?,
        None => CsvFormat::default(),
    };
    let encoder = sink.encoder(csv.encoder::<Owned<Payment>>()?);
    // ANCHOR_END: encoder

    let report = pipeline
        .sink(sink)?
        .chains(move |ctx| {
            let chunk_cfg = ctx.chunk();
            chain_owned::<Payment, _>(json.serde_deserializer::<Payment>())
                .with_metrics(ctx.pipeline, "main")
                .sink(
                    encoder.clone(),
                    KeyHashRouter,
                    chunk_cfg,
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        })
        .run(source)?;

    report.log();
    std::process::exit(report.exit_code());
}
