//! Which declared metrics a running pipeline writes.
//!
//! Its own test binary. The witness must be the global recorder, installed
//! before the pipeline builds, because handles are pre-registered at build
//! time (INV-8).

mod metric_witness;

use metric_witness::{Witness, WitnessRecorder};
use metrics_exporter_prometheus::PrometheusBuilder;
use spate_core::config::PipelineConfig;
use spate_core::metrics::names;
use spate_core::pipeline::{Pipeline, RuntimeOptions};
use spate_core::record::PartitionId;
use spate_core::source::LaneId;
use spate_test::{TestEncoder, capture_sink, passthrough_runtime, scripted_source};
use std::collections::BTreeSet;

// A drain that runs out of its deadline still exits clean, so the deadline
// sits out of the exit wait's reach.
const CONFIG: &str = r#"
pipeline: { name: coverage, threads: 2, io_threads: 1 }
admin: { listen: "127.0.0.1:0" }
metrics: { exporter: prometheus }
checkpoint: { interval: 100ms, drain_timeout: 1h }
source: { scripted: {} }
sink: { capture: {} }
"#;

/// The same scenario with the cardinality knob on. Its own pipeline name, so
/// a series it publishes cannot be confused with the default scenario's.
const DETAIL_CONFIG: &str = r#"
pipeline: { name: coverage-detail, threads: 2, io_threads: 1 }
admin: { listen: "127.0.0.1:0" }
metrics: { exporter: prometheus, per_partition_detail: true }
checkpoint: { interval: 100ms, drain_timeout: 1h }
source: { scripted: {} }
sink: { capture: {} }
"#;

/// What one scripted pipeline run wrote, split by phase.
struct Coverage {
    /// Written during assembly, which is where a handle struct's constructor
    /// publishes an initial value.
    at_build: BTreeSet<String>,
    /// Written after assembly, with the pipeline running.
    while_running: BTreeSet<String>,
    /// The same writes as `while_running`, keyed by name and labels.
    while_running_series: BTreeSet<String>,
    witness: Witness,
    /// The text exposition after the run.
    exposition: String,
}

/// Run a scripted pipeline to a clean drain and report what it wrote.
fn run_scenario(config: &str) -> Coverage {
    // Installed before anything builds. `spate-core`'s own `install` then finds
    // the global slot taken, warns, and runs against this recorder with a
    // detached render handle.
    let prometheus = PrometheusBuilder::new().build_recorder();
    let exposition = prometheus.handle();
    let recorder = WitnessRecorder::new(prometheus);
    let witness = recorder.witness();
    metrics::set_global_recorder(recorder).expect("the witness owns the global recorder");

    let (source, handle) = scripted_source();
    let (sink, script) = capture_sink(1, 1);

    let pipeline =
        Pipeline::from_config(PipelineConfig::from_str(config).expect("config")).expect("builder");
    let runtime = passthrough_runtime(
        pipeline,
        source,
        sink,
        TestEncoder,
        RuntimeOptions::default(),
    );

    // Assembly is over, so the next reading covers the run alone.
    let at_build = witness.written();
    witness.reset();

    let shutdown = runtime.shutdown_handle();
    let run = spate_test::PipelineRun::spawn(move || runtime.run());

    let p = PartitionId(0);
    handle.assign_lanes(&[(LaneId(0), p)]);
    let mut last = 0;
    for payload in [&b"alpha"[..], b"beta", b"gamma"] {
        last = handle.push(p, Some(b"key"), payload);
    }
    handle.wait_committed(spate_test::HANG, p, last + 1);
    shutdown.trigger();
    let report = run
        .wait_exit(spate_test::HANG)
        .expect("the run exits after shutdown")
        .expect("run");
    assert_eq!(report.exit_code(), 0, "clean drain");

    // The run moved records, so the witness describes a working pipeline.
    let mut rows = script.written_rows();
    rows.sort();
    assert_eq!(
        rows,
        vec![b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()]
    );

    Coverage {
        at_build,
        while_running: witness.written(),
        while_running_series: witness.written_series(),
        witness,
        exposition: exposition.render(),
    }
}

/// The witness reports what was written, and sees the driver and controller
/// threads.
#[test]
fn the_witness_separates_written_series_from_registered_ones() {
    let coverage = run_scenario(CONFIG);
    let written = &coverage.while_running;
    let registered = coverage.witness.registered();

    assert!(
        !written.is_empty(),
        "the witness saw no writes at all, so it is not observing the pipeline"
    );

    // A counter on the per-record path, incremented at batch boundaries.
    assert!(
        written.contains(names::OPERATOR_RECORDS_IN_TOTAL),
        "the witness must see writes from the driver threads; wrote:\n{written:#?}"
    );
    // A gauge on the control plane, written by the controller thread.
    assert!(
        written.contains(names::BACKPRESSURE_INFLIGHT_BYTES),
        "the witness must see writes from the controller thread; wrote:\n{written:#?}"
    );

    // `written` is a subset of `registered`.
    for name in written {
        assert!(
            registered.contains(name),
            "`{name}` was written without being registered"
        );
    }

    // The scripted source publishes no consumer lag, so this family stays
    // unwritten.
    assert!(
        !written.contains(names::SOURCE_LAG_RECORDS),
        "the scripted source publishes no consumer lag, so this cannot have been written"
    );
}

/// The framework series this scenario reaches while the pipeline runs.
///
/// The scenario is one pipeline over `spate-test`'s mocks: a scripted source, a
/// passthrough chain and a capture sink, run to a clean drain. It has no Kafka
/// consumer and no failures.
///
/// Series outside that path are asserted where they occur. Consumer lag is
/// covered in `crates/spate-kafka/tests/mock_cluster.rs`, and the failure
/// paths in the Docker-gated `crates/spate/tests/e2e_*.rs`.
const EXERCISED_WHILE_RUNNING: &[&str] = &[
    names::BACKPRESSURE_INFLIGHT_BYTES,
    names::CHECKPOINT_COMMITS_TOTAL,
    names::CHECKPOINT_COMMIT_DURATION_SECONDS,
    names::CHECKPOINT_COMMIT_FLUSHES_TOTAL,
    names::CHECKPOINT_PENDING_BATCHES,
    names::CHECKPOINT_WATERMARK_AGE_SECONDS,
    names::DESER_BATCH_DURATION_SECONDS,
    names::DESER_RECORDS_TOTAL,
    names::E2E_LATENCY_SECONDS,
    names::OPERATOR_BATCH_DURATION_SECONDS,
    names::OPERATOR_RECORDS_IN_TOTAL,
    names::OPERATOR_RECORDS_OUT_TOTAL,
    names::PIPELINE_INFO,
    names::PIPELINE_IO_BUSY_RATIO,
    names::PIPELINE_STATE,
    names::PIPELINE_THREADS,
    names::QUEUE_DEPTH,
    names::SINK_BATCH_BYTES,
    names::SINK_BATCH_ROWS,
    names::SINK_BYTES_TOTAL,
    names::SINK_FLUSHES_TOTAL,
    names::SINK_FLUSH_DURATION_SECONDS,
    names::SINK_INFLIGHT_BATCHES,
    names::SINK_PERMIT_WAIT_DURATION_SECONDS,
    names::SINK_RECORDS_TOTAL,
    names::SINK_REPLICA_HEALTHY,
    names::SINK_SHARD_HEALTHY,
    names::SINK_WRITE_DURATION_SECONDS,
    names::SOURCE_BYTES_TOTAL,
    names::SOURCE_ACTIVE_LANES,
    names::SOURCE_POLL_DURATION_SECONDS,
    names::SOURCE_RECORDS_TOTAL,
];

/// Series whose only writer is a handle struct's constructor.
const PUBLISHED_AT_BUILD: &[&str] = &[names::QUEUE_CAPACITY];

#[test]
fn the_happy_path_writes_every_series_it_covers() {
    let coverage = run_scenario(CONFIG);

    let mut silent: Vec<&str> = EXERCISED_WHILE_RUNNING
        .iter()
        .filter(|n| !coverage.while_running.contains(**n))
        .copied()
        .collect();
    silent.sort_unstable();
    assert!(
        silent.is_empty(),
        "registered and never written while the pipeline ran: {silent:?}"
    );

    let mut missing: Vec<&str> = PUBLISHED_AT_BUILD
        .iter()
        .filter(|n| !coverage.at_build.contains(**n))
        .copied()
        .collect();
    missing.sort_unstable();
    assert!(
        missing.is_empty(),
        "expected to be published by a constructor during assembly: {missing:?}"
    );

    // An entry the pipeline never registers has to be removed from the list,
    // not left to pass as a no-op.
    for name in EXERCISED_WHILE_RUNNING.iter().chain(PUBLISHED_AT_BUILD) {
        assert!(
            coverage.witness.registered().contains(*name),
            "`{name}` is listed here but the pipeline never registered it"
        );
    }
}

/// Every framework family that the pipeline registers has a `HELP` line, so no
/// stage registers a series without its description.
#[test]
fn every_registered_framework_family_is_described() {
    let coverage = run_scenario(CONFIG);
    let described: BTreeSet<&str> = coverage
        .exposition
        .lines()
        .filter_map(|line| line.strip_prefix("# HELP ")?.split(' ').next())
        .collect();
    let registered = coverage.witness.registered();
    let framework: BTreeSet<&str> = [names::COUNTERS, names::GAUGES, names::HISTOGRAMS]
        .concat()
        .into_iter()
        .filter(|name| registered.contains(*name))
        .collect();
    assert!(
        framework.contains(names::SINK_RECORDS_TOTAL),
        "the pipeline registered no sink, so the check is vacuous"
    );
    let undescribed: Vec<_> = framework.difference(&described).collect();
    assert!(
        undescribed.is_empty(),
        "registered without a description: {undescribed:?}"
    );
}

/// The `spate_checkpoint_pending_batches` series carrying a `partition` label.
fn labeled_checkpoint_series(written: &BTreeSet<String>) -> Vec<&String> {
    written
        .iter()
        .filter(|s| s.starts_with(&format!("{}{{", names::CHECKPOINT_PENDING_BATCHES)))
        .filter(|s| s.contains(r#"partition=""#))
        .collect()
}

/// `metrics.per_partition_detail: true` reaches the framework's own
/// per-partition family.
///
/// Regression for #334, and for the shape of guardrail that missed it. One
/// name covers both the unlabeled aggregate and the gated `partition`-labeled
/// series, so `names::CHECKPOINT_PENDING_BATCHES` sat in
/// `EXERCISED_WHILE_RUNNING` and passed on the aggregate write alone while
/// nothing wrote the labeled half. A series-level reading separates them.
#[test]
fn per_partition_detail_writes_the_partition_labeled_checkpoint_series() {
    let coverage = run_scenario(DETAIL_CONFIG);
    let labeled = labeled_checkpoint_series(&coverage.while_running_series);
    assert!(
        !labeled.is_empty(),
        "the flag is on, so the checkpointer's per-partition series must be \
         written; wrote:\n{:#?}",
        coverage.while_running_series
    );
}

/// The default leaves that family as the aggregate alone.
#[test]
fn the_default_writes_no_partition_labeled_checkpoint_series() {
    let coverage = run_scenario(CONFIG);
    let labeled = labeled_checkpoint_series(&coverage.while_running_series);
    assert!(
        labeled.is_empty(),
        "`per_partition_detail` defaults to off, so nothing may write these: \
         {labeled:#?}"
    );
    assert!(
        coverage
            .while_running
            .contains(names::CHECKPOINT_PENDING_BATCHES),
        "the aggregate is written whatever the flag is set to"
    );
}
