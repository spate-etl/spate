//! Settings for the program's own operators, read from the pipeline file.
//!
//! A stage the program writes often has settings that change per deployment:
//! which values to mask, a salt, a routing table. The `custom:` section of the
//! pipeline file holds them. Spate interpolates it with the rest of the file
//! and reads none of it. `main` decodes an entry by name into a type of its own
//! with [`Pipeline::claim_custom`], and hands the value to the chain factory's
//! closure:
//!
//! ```sh
//! cargo run -p spate --example custom_settings
//! ```
//!
//! The settings type sets `deny_unknown_fields`, so a misspelt key fails at
//! startup under `custom.mask.<key>`. A `custom:` entry that no code claims
//! fails `into_runtime`. A connector reads its own section, and a connection
//! the program's code opens goes in `stores:`.

// The `ANCHOR` comments below mark the regions the configuration guide and the
// custom operators page render. They are stripped from what those pages show;
// see "Add a code example" in docs/developer/09-documentation.md.

// The examples index renders these fields; see crates/spate/tests/examples_index.rs.
// INDEX-TIER:  extending
// INDEX-GOAL:  read settings for your own operators from the pipeline file
// INDEX-TECH:  no infrastructure
// INDEX-NEEDS: nothing

// Examples talk to their user on stdout/stderr by design.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use serde::Deserialize;
use spate::config::Secret;
use spate::prelude::*;
use spate::source::LaneId;
use spate_test::{TestDeserializer, TestEncoder, capture_sink, scripted_source};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

/// The framework sections. The scripted source and capturing sink are built
/// in code, so their bodies are empty.
const CONFIG: &str = r#"
pipeline: { name: custom-settings, threads: 1 }
checkpoint: { interval: 200ms }
admin: { listen: none }
metrics: { exporter: none }
source: { scripted: {} }
deserializer: { split: {} }
sink: { capture: {} }
"#;

/// The `custom:` section, kept out of `format!` so the page renders the text
/// a pipeline file holds.
const CUSTOM: &str = r#"
# ANCHOR: custom
custom:
  mask:
    words: [beta]
    salt: "${MASK_SALT:-demo-salt}"
# ANCHOR_END: custom
"#;

// ANCHOR: settings
/// The `custom.mask` entry. `deny_unknown_fields` refuses a misspelt key, and
/// `Secret` keeps the salt out of `Debug` output.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MaskSettings {
    words: Vec<String>,
    salt: Secret,
}
// ANCHOR_END: settings

impl MaskSettings {
    /// `word`, or a salted token in its place when it is one to mask.
    fn apply(&self, word: Vec<u8>) -> Vec<u8> {
        if !self.words.iter().any(|masked| masked.as_bytes() == word) {
            return word;
        }
        let mut hasher = DefaultHasher::new();
        self.salt.expose().hash(&mut hasher);
        word.hash(&mut hasher);
        format!("#{:016x}", hasher.finish()).into_bytes()
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the example joins the pipeline thread before it returns"
)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    spate::telemetry::init(LogFormat::Pretty, "info");

    let pipeline = Pipeline::from_config(PipelineConfig::from_str(&format!("{CONFIG}{CUSTOM}"))?)?;
    // ANCHOR: claim
    // Decoded once in `main`, before any sink is installed, and shared by
    // every pipeline thread.
    let mask: Arc<MaskSettings> = Arc::new(pipeline.claim_custom("mask")?);
    // ANCHOR_END: claim
    println!("mask settings: {mask:?}");

    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);
    let sink = sink.with_pool_config({
        let mut pool = SinkPoolConfig::default();
        pool.batch.linger = Duration::from_millis(50); // flush quickly for the demo
        pool
    });

    // ANCHOR: chains
    let pipeline = pipeline
        .sink(sink)?
        .chains(move |ctx| {
            let mask = Arc::clone(&mask);
            let chunk_cfg = ctx.chunk();
            chain_owned::<Vec<u8>, _>(TestDeserializer::split_on(b','), &ctx.pipeline, "main")
                .map(move |word: Vec<u8>| mask.apply(word))
                .sink(
                    TestEncoder,
                    KeyHashRouter,
                    chunk_cfg,
                    ctx.queues,
                    ctx.budget,
                )
                .build()
        })
        // ANCHOR_END: chains
        .with_options(RuntimeOptions {
            handle_signals: false, // the demo triggers shutdown itself
            ..RuntimeOptions::default()
        });

    let runtime = pipeline.into_runtime(source)?;
    let shutdown = runtime.shutdown_handle();
    let join = std::thread::spawn(move || runtime.run());

    let p0 = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p0)]);
    let last = handle.push(p0, Some(b"demo"), &b"alpha,beta,gamma"[..]);

    handle.wait_committed(spate_test::HANG, p0, last + 1);
    shutdown.trigger();
    let report = join.join().expect("pipeline thread")?;

    let rows: Vec<String> = script
        .writes()
        .iter()
        .flat_map(|w| spate_test::decode_rows(&w.payload))
        .map(|r| String::from_utf8_lossy(&r).into_owned())
        .collect();

    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!((rows[0].as_str(), rows[2].as_str()), ("alpha", "gamma"));
    assert!(rows[1].starts_with('#') && rows[1] != "beta", "{rows:?}");

    println!("pipeline exit: {:?}", report.state);
    println!("rows written ({}): {rows:?}", rows.len());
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
