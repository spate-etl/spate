//! E2E scenario: sink outage. ClickHouse is paused mid-stream; backpressure
//! engages (observed via /metrics), and after recovery every record is
//! delivered, at-least-once with bounded duplicates. A second scenario widens
//! the queues so that only `checkpoint.max_pending_batches` holds the backlog.
//!
//! Selecting it:
//!
//! ```sh
//! cargo test -p spate --features kafka,clickhouse,avro --locked \
//!   --test e2e_sink_outage -- --ignored
//! ```

// Scenario reports (row/duplicate counts) go to the test log by design.
#![allow(clippy::print_stdout)]

#[path = "e2e_support/mod.rs"]
mod support;

use spate::pipeline::RuntimeOptions;
use spate_test::{HANG, metric_sum};
use support::*;

/// Records the two scenarios deliver, split across a wave before the outage and
/// a wave during it.
const TOTAL: usize = 40_000;

/// Records produced before ClickHouse freezes. The rest follow the freeze.
const FIRST_WAVE: usize = 15_000;

/// Partitions of the scenario topic.
const PARTITIONS: i32 = 3;

/// Small queues and chunks so the outage visibly backs up into the source
/// instead of hiding in buffers. The pending-limit scenario widens the queues.
fn outage_params(name: &'static str) -> PipelineParams {
    let mut params = PipelineParams::defaults(name);
    params.queue_capacity = 2;
    params.chunk_bytes = 2 * 1024;
    params.batch_max_rows = 1_000;
    params
}

/// Run a pipeline until the first wave is mostly written, freeze ClickHouse and
/// produce the second wave.
///
/// The second wave is produced only after the sink is frozen, so the outage is
/// guaranteed unwritable inflow. Producing everything upfront raced the pipeline:
/// a fast run drained all rows before the pause landed, and an idle sink feels no
/// outage.
fn start_outage(h: &Harness, params: &PipelineParams) -> RunningPipeline {
    h.create_topic(&params.topic, PARTITIONS);
    h.create_table(&params.table);
    let all = events(PARTITIONS, TOTAL);
    let (first_wave, second_wave) = all.split_at(FIRST_WAVE);
    h.produce(&params.topic, first_wave);

    let pipeline = h.spawn_pipeline(params);

    wait_for_value(
        HANG,
        "first 10k rows",
        || h.count_once(&params.table),
        |read| read.as_ref().is_ok_and(|&rows| rows >= 10_000),
    )
    .expect("the wait ends on a read");

    h.pause_clickhouse();
    h.produce(&params.topic, second_wave);
    pipeline
}

#[test]
#[ignore = "requires Docker"]
fn sink_outage_backpressures_and_loses_nothing() {
    let h = Harness::start();
    let params = outage_params("e2e-outage");
    let total = TOTAL;
    let pipeline = start_outage(&h, &params);

    // ── Outage ─────────────────────────────────────────────────────────
    // The first wave already paused the source under a healthy sink, so the
    // sink stays down until the source has read records produced after the
    // freeze. The frozen sink cannot write those, so they make the backlog
    // the recovery starts from.
    wait_until(HANG, "the source reads past the first wave", || {
        let (_, body) = http_get(pipeline.admin, "/metrics");
        metric_sum(&body, "spate_source_records_total", &[]).unwrap_or(0.0) > FIRST_WAVE as f64
    });
    // Recovery then starts from a paused source and batches pending.
    wait_until(HANG, "the source paused with batches pending", || {
        let (_, body) = http_get(pipeline.admin, "/metrics");
        metric_sum(&body, "spate_backpressure_paused", &[]).unwrap_or(0.0) >= 1.0
            && pipeline.pending().is_some_and(|pending| pending > 0.0)
    });
    h.unpause_clickhouse();

    // ── Recovery: zero loss, duplicates bounded and reported ───────────
    pipeline.assert_drained(&h, total as u64);
    let (report, sampled) = pipeline.stop_sampled();
    assert!(
        matches!(report.state, spate::pipeline::ExitState::Completed),
        "clean exit: {report:?}"
    );
    assert!(
        sampled.peak_pending > 0.0,
        "the outage left batches unacknowledged: {sampled:?}"
    );

    let rows = h.count(&params.table);
    let uniq = h.uniq(&params.table);
    assert_eq!(uniq, total as u64, "no record lost across the outage");
    let duplicates = rows - uniq;
    // At-least-once: duplicates are legal; the dedup window absorbs
    // same-token retries so the residue should be small. Report it.
    println!("outage scenario: {rows} rows, {uniq} distinct, {duplicates} duplicates");
    assert!(
        duplicates < total as u64 / 10,
        "duplicate volume implausibly high: {duplicates}"
    );
}

/// Pins that `checkpoint.max_pending_batches` holds a real backlog at the limit.
/// Without the limit the reading passes it during the outage and the sampler
/// fails the run.
///
/// Each shard queue fits every row the limit lets the pipeline hold, so the
/// queues never refuse a send, and those rows sit far below the in-flight byte
/// budget. Backpressure then cannot stop the drivers before the limit binds,
/// which a frozen sink with small queues can do.
#[test]
#[ignore = "requires Docker"]
fn sink_outage_holds_pending_work_at_its_limit() {
    let h = Harness::start();
    let mut params = outage_params("e2e-outage-limit");
    params.max_pending_batches = 4;
    // A chunk holds at least one row.
    params.queue_capacity =
        params.max_pending_batches * PARTITIONS as usize * RuntimeOptions::default().max_records;
    let pipeline = start_outage(&h, &params);

    let limit = params.max_pending_batches as f64;
    wait_until(HANG, "the pending reading to reach the limit", || {
        pipeline.pending().is_some_and(|pending| pending >= limit)
    });
    h.unpause_clickhouse();

    pipeline.assert_drained(&h, TOTAL as u64);
    let (report, sampled) = pipeline.stop_sampled();
    assert!(
        matches!(report.state, spate::pipeline::ExitState::Completed),
        "clean exit: {report:?}"
    );
    assert_eq!(sampled.peak_pending, limit, "{sampled:?}");
}
