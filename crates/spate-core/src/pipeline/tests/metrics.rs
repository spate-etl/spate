use super::*;
use crate::clock::{Stopwatch, SystemClock};

/// Pins that the runtime hands a source its pipeline's
/// `metrics.per_partition_detail` and the stage handles, once.
#[test]
fn a_source_receives_the_pipelines_per_partition_detail() {
    for detail in [false, true] {
        let mut cfg = test_config(1);
        cfg.metrics.per_partition_detail = detail;
        let h = start_prepared(cfg, test_options(), |_| {}, |runtime, _| runtime, ok_chain);
        h.script.lock().unwrap().push_back(Script::Drained);
        let report = h.join.join().unwrap().unwrap();
        assert_eq!(report.state, ExitState::Completed, "{detail}");
        assert_eq!(
            h.shared.lock().unwrap().metrics_attached,
            [MetricsAttached {
                meter: false,
                stage_metrics: true,
                per_partition_detail: detail,
            }],
            "{detail}"
        );
    }
}

/// Pins that a source whose `component_type` can scope a family receives a
/// `Meter` scoped to the source role, and that a handle it resolves in
/// `attach_metrics` reaches the runtime's exposition.
#[test]
fn a_source_receives_a_meter_scoped_to_the_source_role() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let settings = metrics_settings(&cfg);
    let h = start_prepared(
        cfg,
        test_options(),
        |log| log.component_type = Some("probe"),
        |runtime, _| runtime,
        ok_chain,
    );
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    // The runtime's own install, taken after it: in a process of its own, as
    // nextest runs it, a handle resolved before the recorder existed would
    // render nothing here.
    let handle = crate::metrics::install(&settings).expect("the runtime's exporter");
    let rendered = handle.render();
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_probe_source_attached_total",
            &[
                ("pipeline", pipeline_name.as_str()),
                ("component", "source"),
                ("component_type", "probe"),
            ],
        ),
        Some(1.0),
        "{rendered}"
    );
}

/// The controller's `SourceMetrics`, not one of the per-thread instances,
/// must own the source series.
///
/// A pipeline builds one handle set per driver thread plus the controller's,
/// all on identical labels, because every thread counts the records it polled.
/// Only the controller's can publish the gauges. It holds the assignment, and
/// its clone reaches the source, which is the only thing that can measure lag.
/// If a driver's instance claimed the series first, the controller's would be
/// a shadow and `spate_source_lag_records` would go silent again, as it did
/// for fourteen days.
///
/// `FakeSource` publishes `FAKE_SOURCE_LAG` for partition 0 in `attach_metrics`, through
/// whatever handle set it was given. A per-partition gauge registers on its
/// first published value, so a shadowed controller leaves the series *absent*.
/// Flip `SourceMetrics::shadow` to `try_new` in `runtime.rs` and this test
/// fails on a missing series, not on a wrong number.
#[test]
fn the_controller_owns_the_source_series_not_the_per_thread_shadows() {
    let mut cfg = test_config(4); // four drivers → four shadows, one owner
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    // Installed before the pipeline builds. Handles bind to the recorder
    // present at construction. Idempotent, so the runtime's own install
    // reuses this one and renders through this handle.
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    let needle = format!(
        r#"spate_source_lag_records{{pipeline="{pipeline_name}",component="source",component_type="source",partition="0"}} {FAKE_SOURCE_LAG}"#
    );
    assert!(
        rendered.contains(&needle),
        "the source's lag must reach the exposition — the handle set the \
         source was given owns the series:\n{rendered}"
    );
}

/// The in-flight budget's usage reaches the exposition as exactly one series.
///
/// Regression for #332.
///
/// This asserts the number of series as well as the value. The budget is one
/// counter per pipeline, so publishing it from each driver would give one
/// series per thread, all carrying the same number, and `sum()` over the
/// family would report the thread count times the usage.
#[test]
fn the_inflight_budget_reaches_the_exposition_as_one_series() {
    let mut cfg = test_config(4); // four drivers, so a per-driver regression shows up in the count
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    // Installed before the pipeline builds. Handles bind to the recorder
    // present at construction, and `install` is idempotent, so the runtime
    // reuses this one and renders through this handle.
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });

    // The controller samples the budget once per loop pass.
    const CHARGED: usize = 7 << 20;
    h.budget.add(CHARGED);

    // Under `cargo test` other tests' pipelines record into this process-wide recorder.
    let series = |rendered: &str| {
        family_series(rendered, names::BACKPRESSURE_INFLIGHT_BYTES, &pipeline_name)
    };
    #[expect(clippy::cast_precision_loss, reason = "7 MiB is exact in an f64")]
    let charged = CHARGED as f64;

    wait_until(HANG, "the budget gauge is published", || {
        series(&handle.render()).iter().any(|s| s.value == charged)
    });

    let rendered = handle.render();
    let published = series(&rendered);
    assert_eq!(
        published,
        vec![MetricSample {
            labels: owned_labels(&[
                ("pipeline", &pipeline_name),
                ("component", "runtime"),
                ("component_type", "pipeline"),
            ]),
            value: charged,
        }],
        "the budget publishes exactly one series, under the runtime's labels:\n{rendered}"
    );

    // A drain is visible too, so the series tracks the budget.
    h.budget.sub(CHARGED);
    wait_until(HANG, "the budget gauge drains", || {
        series(&handle.render()).iter().any(|s| s.value == 0.0)
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// The value of one pipeline's `spate_pipeline_io_busy_ratio` line, if the
/// exposition carries it.
fn io_busy_ratio(rendered: &str, pipeline_name: &str) -> Option<f64> {
    spate_test::metric_value(
        rendered,
        names::PIPELINE_IO_BUSY_RATIO,
        &[
            ("pipeline", pipeline_name),
            ("component", "runtime"),
            ("component_type", "pipeline"),
        ],
    )
}

/// The I/O busy gauge is in the exposition, at 0, before its first sample.
/// Sampling once an hour keeps that sample out of the test.
#[test]
fn the_io_busy_ratio_is_published_from_start() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime.with_io_busy_sampling(Duration::from_secs(3600), Duration::from_secs(3600))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    wait_until(HANG, "the busy gauge is published", || {
        io_busy_ratio(&handle.render(), &pipeline_name) == Some(0.0)
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A caller-owned I/O runtime kept busy by a task of its own reads as busy
/// in the exposition, sampled by the running pipeline.
#[test]
fn a_busy_io_runtime_reaches_the_exposition() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = install_prometheus(&cfg);

    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let stop = Arc::new(AtomicBool::new(false));
    let spin = Arc::clone(&stop);
    io.spawn(async move {
        // CPU work inside a poll is what tokio counts as busy.
        while !spin.load(Ordering::Relaxed) {
            let polled = Stopwatch::start(&SystemClock);
            while polled.elapsed(&SystemClock) < Duration::from_millis(10) {
                std::hint::spin_loop();
            }
            tokio::task::yield_now().await;
        }
    });

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime
                .with_assembly(io, assembled)
                .with_io_busy_sampling(Duration::from_millis(50), Duration::from_secs(1))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    wait_until(HANG, "a busy sample is published", || {
        io_busy_ratio(&handle.render(), &pipeline_name).is_some_and(|r| r > 0.5)
    });

    stop.store(true, Ordering::Relaxed);
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// A running pipeline hands the sampler its I/O runtime's worker count: with
/// both of two workers held, the saturation warning names two workers.
#[test]
fn a_saturated_two_worker_io_runtime_warns_with_both_workers() {
    let mut cfg = test_config(1);
    cfg.pipeline.io_threads = 2;

    let (_metrics, io, assembled) = super::builder::assemble(&cfg).expect("assemble");
    let stop = Arc::new(AtomicBool::new(false));
    for _ in 0..2 {
        let spin = Arc::clone(&stop);
        io.spawn(async move {
            // CPU work inside a poll is what tokio counts as busy.
            while !spin.load(Ordering::Relaxed) {
                let polled = Stopwatch::start(&SystemClock);
                while polled.elapsed(&SystemClock) < Duration::from_millis(10) {
                    std::hint::spin_loop();
                }
                tokio::task::yield_now().await;
            }
        });
    }

    let h = start_with(
        cfg,
        test_options(),
        |runtime| {
            runtime
                .with_assembly(io, assembled)
                .with_io_busy_sampling(Duration::from_millis(50), Duration::from_secs(1))
        },
        |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::Ok,
            batches_seen: 0,
        },
    );
    let warned = std::cell::RefCell::new(Vec::new());
    wait_until(HANG, "the saturation warning", || {
        *warned.borrow_mut() = warn_lines(h.logs.lines());
        !warned.borrow().is_empty()
    });
    let warned = warned.into_inner();
    assert!(warned[0].contains("io_workers=2 "), "{warned:?}");

    stop.store(true, Ordering::Relaxed);
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// Feeds `sample_io_busy` a sample every 5 s for ten minutes from a
/// three-worker runtime busy `share` of the time, under a captured subscriber,
/// and returns every warning it logged.
fn io_busy_warnings(pipeline: &'static str, share: f64) -> Vec<String> {
    use crate::metrics::{ComponentLabels, IoBusySampler, IoRuntimeMetrics};
    use crate::pipeline::runtime::sample_io_busy;

    const WORKERS: usize = 3;
    let labels = ComponentLabels::new(pipeline, "runtime", "pipeline");
    let gauge = IoRuntimeMetrics::try_new(&labels).expect("free series");
    let t0 = SystemClock.now();
    let mut sampler = IoBusySampler::new(
        Duration::from_secs(5),
        IoBusySampler::WINDOW,
        t0,
        Duration::ZERO,
    );
    warn_lines(capture_logs(tracing::Level::WARN, || {
        for secs in (5..=600).step_by(5) {
            let busy = Duration::from_secs_f64(share * (WORKERS as u64 * secs) as f64);
            sample_io_busy(
                &mut sampler,
                &gauge,
                t0 + Duration::from_secs(secs),
                busy,
                WORKERS,
                pipeline,
            );
        }
    }))
}

/// Ten minutes of a saturated three-worker I/O runtime log one warning,
/// carrying the pipeline and the worker count. Half busy on three workers
/// logs nothing.
#[test]
fn a_saturated_io_runtime_logs_one_warning() {
    let logged = io_busy_warnings("io-busy-warning", 0.95);
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert!(
        logged[0].contains("pipeline=\"io-busy-warning\"") && logged[0].contains("io_workers=3 "),
        "{logged:?}"
    );

    let half = io_busy_warnings("io-busy-half", 0.5);
    assert!(half.is_empty(), "half busy warned: {half:?}");
}

/// One pipeline's `spate_checkpoint_pending_batches` series, sorted. The
/// pipeline label keeps the assertion independent of any other pipeline a
/// sibling test registered in this process.
fn pending_series(rendered: &str, pipeline_name: &str) -> Vec<MetricSample> {
    family_series(rendered, names::CHECKPOINT_PENDING_BATCHES, pipeline_name)
}

/// Label pairs as a [`MetricSample`] carries them.
fn owned_labels(labels: &[(&str, &str)]) -> Vec<(String, String)> {
    labels
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

/// The `spate_checkpoint_pending_batches` sample of a pipeline's checkpointer,
/// for one partition or, with `None`, the aggregate.
fn pending_sample(pipeline_name: &str, partition: Option<&str>, value: f64) -> MetricSample {
    let mut labels = vec![
        ("pipeline", pipeline_name),
        ("component", "checkpoint"),
        ("component_type", "checkpoint"),
    ];
    labels.extend(partition.map(|p| ("partition", p)));
    MetricSample {
        labels: owned_labels(&labels),
        value,
    }
}

/// The checkpoint labels a pipeline of this name publishes under.
fn checkpoint_labels(pipeline_name: &str) -> String {
    format!(r#"pipeline="{pipeline_name}",component="checkpoint",component_type="checkpoint""#)
}

/// `metrics.per_partition_detail: true` publishes the checkpointer's
/// per-partition pending counts.
///
/// Regression for #334. `CheckpointMetrics::set_partition_pending` and
/// `retain_partitions` had no caller outside the metrics module's own tests,
/// so the flag bought a family that never gained a `partition`-labeled
/// series.
///
/// A labeled gauge registers on its first published value, so a missing call
/// leaves the series *absent* rather than `0`. Presence is what this asserts;
/// both lines render `0` because the run completed with every batch
/// acknowledged.
#[test]
fn per_partition_pending_reaches_the_exposition_when_detail_is_on() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.metrics.per_partition_detail = true;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));

    // Published on the commit tick, so it is there while the run is live and
    // not only on the final commit at shutdown.
    wait_until(HANG, "the per-partition series is published", || {
        pending_series(&handle.render(), &pipeline_name)
            .iter()
            .any(|s| s.labels.iter().any(|(k, v)| k == "partition" && v == "0"))
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    assert_eq!(
        pending_series(&rendered, &pipeline_name),
        vec![
            pending_sample(&pipeline_name, None, 0.0),
            pending_sample(&pipeline_name, Some("0"), 0.0),
        ],
        "the aggregate and the one assigned partition:\n{rendered}"
    );
}

/// Each partition's series carries that partition's own count, and a
/// partition that leaves the assignment is released.
///
/// These are the two assertions presence cannot make. A publisher writing a
/// constant satisfies presence, and so does a `commit_cycle` that never calls
/// `retain_partitions`. Both are caught here: the counts differ across the two
/// partitions, and partition 1 leaves while its batch is still unacknowledged,
/// so without the release its series freezes at `1` for the life of the
/// process rather than reading `0`.
#[test]
fn per_partition_pending_counts_each_partition_and_zeroes_a_revoked_one() {
    let held: Arc<Mutex<Vec<crate::checkpoint::AckRef>>> = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(AtomicBool::new(false));
    let held_c = Arc::clone(&held);
    let release_c = Arc::clone(&release);

    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    cfg.metrics.per_partition_detail = true;
    let pipeline_name = cfg.pipeline.name.clone();
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, move |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::HoldAcks {
            held: Arc::clone(&held_c),
            release: Arc::clone(&release_c),
        },
        batches_seen: 0,
    });

    // Three withheld batches on partition 0 against one on partition 1, so
    // the two series must differ and the aggregate must follow the larger.
    h.script.lock().unwrap().push_back(Script::Assign(vec![
        LaneSpec {
            id: LaneId(0),
            partition: PartitionId(0),
            batches: batches(&[0..10, 10..20, 20..30]),
        },
        LaneSpec {
            id: LaneId(1),
            partition: PartitionId(1),
            batches: batches(std::slice::from_ref(&(0..10))),
        },
    ]));

    let labels = checkpoint_labels(&pipeline_name);
    let name = names::CHECKPOINT_PENDING_BATCHES;
    let p0 = format!(r#"{name}{{{labels},partition="0"}} 3"#);
    let p1 = format!(r#"{name}{{{labels},partition="1"}} 1"#);
    let aggregate = format!("{name}{{{labels}}} 3");
    wait_until(HANG, "each partition publishes its own count", || {
        let rendered = handle.render();
        rendered.contains(&p0) && rendered.contains(&p1) && rendered.contains(&aggregate)
    });

    // Partition 1 leaves with its batch still held, so the checkpointer drops
    // a tracker whose count is non-zero.
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(1)]));
    let p1_released = format!(r#"{name}{{{labels},partition="1"}} 0"#);
    wait_until(
        HANG,
        "the revoked partition is released and the remaining one is not",
        || {
            let rendered = handle.render();
            rendered.contains(&p1_released) && rendered.contains(&p0)
        },
    );

    // Releasing retires partition 0's batches so the drain can complete.
    release.store(true, Ordering::Relaxed);
    held.lock().unwrap().clear();
    wait_until(HANG, "partition 0 commits", || {
        h.shared
            .lock()
            .unwrap()
            .committed
            .get(&PartitionId(0))
            .is_some_and(|&w| w >= 30)
    });
    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
}

/// With `per_partition_detail` off the family is the aggregate alone.
///
/// Asserting the whole list rather than the absence of a `partition=` line
/// also catches a second publisher of the aggregate.
#[test]
fn per_partition_pending_is_absent_when_detail_is_off() {
    let mut cfg = test_config(1);
    cfg.metrics.exporter = crate::config::MetricsExporter::Prometheus;
    let pipeline_name = cfg.pipeline.name.clone();
    assert!(!cfg.metrics.per_partition_detail, "the default is off");
    let handle = crate::metrics::install(&crate::metrics::MetricsSettings {
        exporter: crate::metrics::Exporter::Prometheus,
        per_partition_detail: cfg.metrics.per_partition_detail,
        e2e_basis: crate::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");

    let h = start_with_config(cfg, |shared, log| FakeChain {
        shared,
        log,
        mode: ChainMode::Ok,
        batches_seen: 0,
    });
    assign_one_lane(&h, std::slice::from_ref(&(0..10)));
    wait_until(HANG, "payloads consumed", || {
        h.chain.consumed.load(Ordering::Relaxed) == 10
    });

    h.script.lock().unwrap().push_back(Script::Drained);
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);

    let rendered = handle.render();
    assert_eq!(
        pending_series(&rendered, &pipeline_name),
        vec![pending_sample(&pipeline_name, None, 0.0)],
        "the aggregate alone:\n{rendered}"
    );
}
