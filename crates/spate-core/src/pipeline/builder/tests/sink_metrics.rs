use super::*;
use std::sync::mpsc;

/// Records each [`SinkMetricsCtx::meter`] the builder hands it.
struct ProbeWriter {
    seen: Arc<Mutex<Vec<Option<crate::metrics::Meter>>>>,
}

impl crate::sink::ShardWriter for ProbeWriter {
    type Endpoint = ();
    fn attach_metrics(&mut self, cx: SinkMetricsCtx) {
        self.seen.lock().expect("probe lock").push(cx.meter);
    }
    async fn write_batch(&self, (): &(), _batch: &SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }
}

/// The builder hands a sink writer one context whose `Meter` is scoped to
/// the sink role and the declared `component_type`, and no `Meter` when
/// the sink declares the author bucket `"custom"`.
#[test]
fn a_sink_writer_receives_one_context_scoped_to_the_sink_role() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let cfg = test_config(1);
    let name = cfg.pipeline.name.clone();
    let parts = SinkParts::new(
        "probe",
        ProbeWriter {
            seen: Arc::clone(&seen),
        },
        vec![vec![()]],
        SinkPoolConfig::default(),
    );
    let _pipeline = Pipeline::from_config(cfg)
        .expect("builder")
        .sink(parts)
        .expect("sink");
    let meter = {
        let mut seen = seen.lock().expect("probe lock");
        assert_eq!(seen.len(), 1, "attach_metrics runs once per writer");
        seen.pop()
            .flatten()
            .expect("a declared component_type scopes a Meter")
    };
    crate::metric! {
        /// Hits.
        PROBE_TOTAL: CounterFamily<()> = "probe_total";
    }
    let rendered = crate::metrics::render_local(|| {
        meter.counter(&PROBE_TOTAL, ()).increment(1);
    });
    assert_eq!(
        spate_test::metric_value(
            &rendered,
            "spate_probe_sink_probe_total",
            &[
                ("pipeline", name.as_str()),
                ("component", "sink"),
                ("component_type", "probe"),
            ],
        ),
        Some(1.0),
        "{rendered}"
    );

    let seen = Arc::new(Mutex::new(Vec::new()));
    let parts = SinkParts::new(
        "custom",
        ProbeWriter {
            seen: Arc::clone(&seen),
        },
        vec![vec![()]],
        SinkPoolConfig::default(),
    );
    let _pipeline = Pipeline::from_config(test_config(1))
        .expect("builder")
        .sink(parts)
        .expect("sink");
    let seen = seen.lock().expect("probe lock");
    assert_eq!(seen.len(), 1, "attach_metrics runs once per writer");
    assert!(seen[0].is_none(), "the `custom` type gets no Meter");
}

/// A sink that attaches a check publishes `spate_sink_check_failing` at
/// `0` from build, under the sink's labels. One without a check publishes
/// none.
#[test]
fn only_a_checked_sink_publishes_its_check_gauge() {
    use crate::metrics::names::SINK_CHECK_FAILING;

    let rendered = |checked: bool| {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let config = test_config(1);
        let pipeline = config.pipeline.name.clone();
        metrics::with_local_recorder(&recorder, || {
            let mut sink = null_sink(1);
            if checked {
                sink = sink.with_check(Box::new(|| Box::pin(async { Ok(()) })));
            }
            let _built = Pipeline::from_config(config)
                .expect("builder")
                .sink(sink)
                .expect("sink");
            (handle.render(), pipeline)
        })
    };
    let (text, pipeline) = rendered(true);
    assert_eq!(
        spate_test::metric_value(
            &text,
            SINK_CHECK_FAILING,
            &[
                ("pipeline", pipeline.as_str()),
                ("component", "sink"),
                ("component_type", "null"),
            ],
        ),
        Some(0.0),
        "{text}"
    );
    let (text, _) = rendered(false);
    assert_eq!(
        spate_test::metric_value(&text, SINK_CHECK_FAILING, &[]),
        None,
        "{text}"
    );
}

/// A sink with a probe publishes `spate_sink_replica_probe_failing` at `0`
/// from build, under the labels `spate_sink_replica_healthy` carries. One
/// without a probe publishes none.
#[test]
fn only_a_probed_sink_publishes_its_probe_gauges() {
    use crate::metrics::names::{SINK_REPLICA_HEALTHY, SINK_REPLICA_PROBE_FAILING};

    let rendered = |probed: bool| {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let mut sink = null_sink(2);
            if probed {
                sink = sink.with_probe(Box::new(|_| Box::pin(async { Ok(()) })));
            }
            let _built = Pipeline::from_config(test_config(1))
                .expect("builder")
                .sink(sink)
                .expect("sink");
            handle.render()
        })
    };
    let series = |text: &str, name: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| line.strip_prefix(name)?.strip_prefix('{'))
            .filter_map(|rest| rest.split_once('}').map(|(labels, _)| labels.to_owned()))
            .collect()
    };
    let text = rendered(true);
    let mut healthy = series(&text, SINK_REPLICA_HEALTHY);
    let mut failing = series(&text, SINK_REPLICA_PROBE_FAILING);
    healthy.sort();
    failing.sort();
    assert_eq!(healthy.len(), 2, "{text}");
    assert_eq!(failing, healthy, "{text}");
    assert_eq!(
        spate_test::metric_value(&text, SINK_REPLICA_PROBE_FAILING, &[("shard", "1")]),
        Some(0.0),
        "{text}"
    );
    let text = rendered(false);
    assert!(
        series(&text, SINK_REPLICA_PROBE_FAILING).is_empty(),
        "{text}"
    );
}

/// The builder hands each shard's worker its own queue's handles, so that
/// shard's `spate_queue_depth` reads 0 once its worker drains the queue.
#[test]
fn the_builder_gives_each_shard_worker_its_own_queue_handles() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let depth = |shard| crate::sink::queue_depth(&handle.render(), shard);
    let config = test_config(1);
    assert_eq!(config.pipeline.io_threads, 1, "one thread to hold");
    let p = metrics::with_local_recorder(&recorder, || {
        Pipeline::from_config(config)
            .expect("builder")
            .sink(null_sink(2))
            .expect("sink")
    });
    let (_, sink) = &p.sinks[0];

    for shard in 0..2 {
        // Sender and worker both write the gauge. Holding the one I/O
        // thread keeps the worker's write after the sender's.
        let (held, holding) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        p.io.spawn(async move {
            held.send(()).expect("the test is waiting");
            let _ = released.recv();
        });
        holding.recv_timeout(HANG).expect("the I/O thread is held");

        sink.queues
            .try_send(shard, crate::sink::test_chunk())
            .expect("the queue has room");
        assert_eq!(depth(shard), 1, "the sender samples the queue");

        drop(release);
        wait_until(HANG, "the worker to sample the queue it drained", || {
            depth(shard) == 0
        });
    }
}
