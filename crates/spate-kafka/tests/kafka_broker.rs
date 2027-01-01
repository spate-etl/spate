//! Integration tests against a real Kafka broker (Docker via
//! testcontainers). Run explicitly:
//!
//! ```sh
//! cargo test -p spate-kafka --test kafka_broker -- --ignored
//! ```

mod support;

use spate_core::clock::{Clock as _, SystemClock, TestClock};
use spate_core::metrics::MetricRole;
use support::Raw as _;
use support::meter::runtime_meter;

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};
use spate_core::checkpoint::Checkpointer;
use spate_core::metrics::names;
use spate_core::record::PartitionId;
use spate_core::source::{
    PayloadBatch as _, Source, SourceCtx, SourceEvent, SourceLane, SourceMetricsCtx,
};
use spate_kafka::{KafkaSource, KafkaSourceConfig, KafkaStoreConfig};
use spate_test::{HANG, LogCapture};
use spate_test_kafka_read::{Take, read_kept};
use spate_test_support::{
    Broker, CLUSTER_NODES, KafkaBroker, KafkaCluster, SingleBroker, docker_name,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use support::{
    Transaction, Watched, await_assignment, drain_lane, log_end, produce, produce_transaction,
    settled_end,
};

const TOPIC: &str = "orders";

fn config(group: &str) -> KafkaSourceConfig {
    let mut cfg = KafkaSourceConfig::new(TOPIC, group);
    cfg.commit_interval = Duration::from_millis(200);
    // Out of real time's reach, so that only a wait's `HANG` ends a hung start.
    cfg.startup_timeout = Duration::from_hours(1);
    cfg.statistics_interval = Duration::from_secs(1);
    // Tests produce before the consumer joins; without this, librdkafka's
    // `latest` default correctly delivers nothing (see mock_cluster.rs).
    cfg.rdkafka = BTreeMap::from([("auto.offset.reset".to_string(), "earliest".to_string())]);
    cfg
}

#[test]
#[ignore = "requires Docker"]
fn real_broker_full_lifecycle() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();

    // Auto-created topic has a single partition, which is enough for the
    // lifecycle; the multi-partition rebalance path is covered by the
    // MockCluster suite.
    produce(&brokers, TOPIC, 100, 1, "real");

    let mut cp = Checkpointer::new();
    let mut source = KafkaSource::new(config("real-life"), KafkaStoreConfig::new(&brokers))
        .expect("the config validates");
    source.open(SourceCtx::new(cp.handle())).expect("open");

    // Await assignment.
    let mut lanes = await_assignment(&mut source, HANG);
    assert_eq!(lanes.len(), 1);
    cp.begin_epoch(&[lanes[0].partition()], 1);

    let rows = drain_lane(&mut source, &mut lanes[0], 100, HANG);
    assert!(
        rows.iter()
            .all(|(payload, _, _)| payload.starts_with(b"real-"))
    );
    drop(lanes);

    // Ack → watermark → store → sync commit.
    cp.drain();
    let watermarks = cp.take_watermarks();
    assert_eq!(watermarks.len(), 1);
    assert_eq!(watermarks[0].1, 100);
    source.commit(&watermarks).expect("store");
    source.flush_commits().expect("sync commit");

    // The group's committed offset is visible to a probe member.
    assert_eq!(
        support::committed_by(&brokers, "real-life", TOPIC, 1),
        [rdkafka::Offset::Offset(100)]
    );
}

/// Opens a source of `group` with the `rdkafka` properties `over`, a 30 s
/// `startup_timeout` and a clock that moves only when the test moves it.
fn open_frozen(brokers: &str, group: &str, over: &[(&str, &str)]) -> (KafkaSource, Arc<TestClock>) {
    let mut cfg = config(group);
    cfg.startup_timeout = Duration::from_secs(30);
    for (key, value) in over {
        cfg.rdkafka.insert((*key).to_owned(), (*value).to_owned());
    }
    let clock = TestClock::frozen();
    let mut source = KafkaSource::new(cfg, KafkaStoreConfig::new(brokers))
        .expect("the config validates")
        .with_clock(Arc::clone(&clock) as _);
    source
        .open(SourceCtx::new(Checkpointer::new().handle()))
        .expect("open");
    (source, clock)
}

/// Polls `source` once, and returns the text of an error that the runtime retries.
fn poll_once(
    source: &mut KafkaSource,
) -> Result<SourceEvent<<KafkaSource as Source>::Lane>, String> {
    support::retryable(
        "poll the source",
        source.poll_events(Duration::from_millis(50)),
    )
}

/// Waits until the group has taken the join of `joiner`. The group revokes the
/// partition of `holder` only then. The holder is not polled again, so it does
/// not give the partition up and the join stays open.
fn wait_for_open_join(holder: &mut KafkaSource, joiner: &mut KafkaSource) {
    spate_test::wait_until(HANG, "the holder's revocation", || {
        let _ = poll_once(joiner);
        matches!(poll_once(holder), Ok(SourceEvent::LanesRevoked { .. }))
    });
}

/// Moves `clock` to 5 s before the `startup_timeout` of `source`, and returns the
/// log line with what the group said about its join.
fn answer_about_the_join(source: &mut KafkaSource, clock: &TestClock) -> String {
    clock.advance(Duration::from_secs(25));
    let capture = LogCapture::new();
    let answer = || {
        let mut lines = capture.lines().into_iter();
        lines.find(|l| l.contains("asked the group whether it holds"))
    };
    capture.during(tracing::Level::DEBUG, || {
        spate_test::wait_until(HANG, "the group's answer", || {
            let _ = poll_once(source);
            answer().is_some()
        });
    });
    answer().expect("waited for it")
}

/// Moves `clock` past `startup_timeout`, and asserts that `joiner` waits on and
/// gets the partition once `holder` leaves.
fn assert_outlives_the_startup_timeout(
    mut joiner: KafkaSource,
    clock: &TestClock,
    holder: KafkaSource,
) {
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        clock.advance(Duration::from_secs(31));
        let _ = poll_once(&mut joiner);
    });
    assert!(
        lines
            .iter()
            .any(|l| l.contains("the group has taken this source's join")),
        "{lines:?}"
    );
    drop(holder);
    assert_eq!(await_assignment(&mut joiner, HANG).len(), 1);
}

/// A source that joins while another member holds the partition outlives
/// `startup_timeout`, and gets the partition once that member leaves.
/// Regression for #3053.
#[test]
#[ignore = "requires Docker"]
fn a_join_behind_a_member_outlives_the_startup_timeout() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    support::create_topic(&brokers, TOPIC, 1);

    let (mut holder, _) = open_frozen(&brokers, "waiting-join", &[]);
    assert_eq!(await_assignment(&mut holder, HANG).len(), 1);
    let (mut joiner, clock) = open_frozen(&brokers, "waiting-join", &[]);
    wait_for_open_join(&mut holder, &mut joiner);

    assert_outlives_the_startup_timeout(joiner, &clock, holder);
}

/// A static member that is new to the group waits as any other member does, once
/// the group says it holds the join. Regression for #3060.
#[test]
#[ignore = "requires Docker"]
fn a_static_join_behind_a_member_outlives_the_startup_timeout() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    support::create_topic(&brokers, TOPIC, 1);

    let (mut holder, _) = open_frozen(&brokers, "static-join", &[]);
    assert_eq!(await_assignment(&mut holder, HANG).len(), 1);
    let (mut joiner, clock) = open_frozen(&brokers, "static-join", &[("group.instance.id", "new")]);
    wait_for_open_join(&mut holder, &mut joiner);

    let answer = answer_about_the_join(&mut joiner, &clock);
    assert!(answer.contains("answer=Held"), "{answer}");
    assert_outlives_the_startup_timeout(joiner, &clock, holder);
}

/// A static member that the group refuses fails at `startup_timeout`. The group
/// lists an earlier process under the same id in the first case, and is waiting
/// for joins with another static member in the second.
#[test]
#[ignore = "requires Docker"]
fn a_refused_static_join_fails_at_the_startup_timeout() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    support::create_topic(&brokers, TOPIC, 1);
    let assert_refused = |group: &str, over: &[(&str, &str)]| {
        let (mut refused, clock) = open_frozen(&brokers, group, over);
        let answer = answer_about_the_join(&mut refused, &clock);
        assert!(answer.contains("answer=NotHeld"), "{group}: {answer}");
        clock.advance(Duration::from_secs(6));
        match refused.poll_events(Duration::from_millis(50)) {
            Err(e) => assert!(
                e.reason().starts_with("no partition assignment within"),
                "{group}: {e}"
            ),
            Ok(_) => panic!("{group}: expected the startup error"),
        }
    };

    // A static member closes without leaving, so its entry stays.
    let (mut earlier, _) = open_frozen(&brokers, "left-over", &[("group.instance.id", "same")]);
    assert_eq!(await_assignment(&mut earlier, HANG).len(), 1);
    drop(earlier);
    // Below the brokers' `group.min.session.timeout.ms`.
    assert_refused(
        "left-over",
        &[
            ("group.instance.id", "same"),
            ("session.timeout.ms", "1000"),
            ("heartbeat.interval.ms", "300"),
        ],
    );

    let range = ("partition.assignment.strategy", "range");
    let (mut holder, _) = open_frozen(&brokers, "rebalancing", &[range]);
    assert_eq!(await_assignment(&mut holder, HANG).len(), 1);
    let (mut waiting, _) = open_frozen(
        &brokers,
        "rebalancing",
        &[range, ("group.instance.id", "waiting")],
    );
    wait_for_open_join(&mut holder, &mut waiting);
    // The group has no assignor in common with this member.
    assert_refused(
        "rebalancing",
        &[
            ("group.instance.id", "refused"),
            ("partition.assignment.strategy", "roundrobin"),
        ],
    );
}

/// End-to-end regression for the revocation drain-commit (finding: revoked
/// partitions were filtered out of the final commit). A member drains its
/// partition, then a second member joins and forces a revoke; the drained
/// watermark must be committed for the partition being revoked so the work is
/// not replayed after the partition moves. This exercises the full path a
/// real broker allows (a pre-rebalance commit at the valid generation, and
/// librdkafka's commit of stored offsets when `unassign` removes them). The
/// in-process MockCluster rejects offset commits while the group is joining,
/// so this case can only be verified against a real broker.
#[test]
#[ignore = "requires Docker"]
#[expect(clippy::disallowed_methods, reason = "the test joins the thread")]
fn real_broker_revocation_commit_persists_revoked_offsets() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();

    produce(&brokers, TOPIC, 50, 1, "rev");

    let mut cp = Checkpointer::new();
    let mut cfg = config("rev-commit");
    // No interval commit, so only the flush can commit before `unassign` does.
    cfg.commit_interval = Duration::from_hours(1);
    let mut source =
        KafkaSource::new(cfg, KafkaStoreConfig::new(&brokers)).expect("the config validates");
    source.open(SourceCtx::new(cp.handle())).expect("open");

    // Await assignment and drain all 50 records, producing a watermark at
    // offset 50, but do not commit yet (the inter-tick window).
    let mut lanes = await_assignment(&mut source, HANG);
    assert_eq!(lanes.len(), 1);
    cp.begin_epoch(&[lanes[0].partition()], 1);
    drain_lane(&mut source, &mut lanes[0], 50, HANG);
    drop(lanes);
    cp.drain();
    let watermarks = cp.take_watermarks();
    assert_eq!(watermarks, vec![(watermarks[0].0, 50)]);

    // A second member joins, forcing an eager revoke.
    let brokers2 = brokers.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let stop2 = std::sync::Arc::clone(&stop);
    let joiner = std::thread::spawn(move || {
        let c: BaseConsumer = support::raw_config()
            .set("bootstrap.servers", &brokers2)
            .set("group.id", "rev-commit")
            .set("auto.offset.reset", "earliest")
            .build()
            .expect("second consumer");
        c.subscribe(&[TOPIC]).expect("subscribe");
        while !stop2.load(Ordering::Relaxed) {
            let _ = c.poll(Duration::from_millis(100));
        }
    });

    let probe = support::probe(&brokers, "rev-commit");

    // Run the revocation choreography: store the drained watermark for the
    // partition being revoked, then poll so `unassign` runs.
    let mut stored = false;
    // The event below comes once, so its read takes what is left of the wait.
    let deadline = SystemClock.now() + HANG;
    spate_test::wait_until(HANG, "the revocation", || {
        if let SourceEvent::LanesRevoked {
            lanes: ids,
            barrier,
        } = source
            .poll_events(Duration::from_millis(200))
            .expect("poll_events")
        {
            support::complete_revocation(&mut source, &ids, &barrier, &watermarks).expect("flush");
            // The next poll calls `unassign`, which commits what is stored, so
            // the flush's own commit is only visible here.
            let left = deadline.saturating_duration_since(SystemClock.now());
            assert_eq!(
                support::committed_within(&probe, TOPIC, 1, left),
                [rdkafka::Offset::Offset(50)]
            );
            stored = true;
        }
        stored
    });
    // One more poll runs that `unassign`.
    let _ = source.poll_events(Duration::ZERO);

    // The drained watermark is committed for the revoked partition.
    spate_test::wait_for_value(
        HANG,
        "revoked partition committed offset 50",
        || support::committed_once(&probe, TOPIC, 1),
        |read| *read == Ok(vec![rdkafka::Offset::Offset(50)]),
    )
    .expect("the wait ends on a read");

    stop.store(true, Ordering::Relaxed);
    joiner.join().expect("joiner thread");
}

/// Acceptance for the production symptom: a consumer sitting on a real
/// backlog must report that backlog, and the sum across its partitions must
/// match what the broker holds.
///
/// The sum is the assertion that matters. Operators compare our number
/// against the broker's group lag, which is a sum across partitions, so a
/// per-member maximum is not the same quantity and silently under-reports by
/// roughly the partition count.
#[test]
#[ignore = "requires Docker"]
fn real_broker_backlog_reports_summable_lag() {
    const PARTITIONS: i32 = 4;
    const PER_PARTITION: usize = 5_000;
    const CONSUME_PER_LANE: usize = 100;

    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();

    // Explicit multi-partition topic: auto-creation yields a single partition,
    // which would not exercise the aggregate at all.
    support::create_topic(&brokers, TOPIC, PARTITIONS);

    produce(&brokers, TOPIC, PER_PARTITION, PARTITIONS, "backlog");
    let produced = PER_PARTITION * PARTITIONS as usize;

    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let mut committed_total: i64 = 0;
    metrics::with_local_recorder(&recorder, || {
        let metrics = std::sync::Arc::new(spate_core::metrics::SourceMetrics::new(
            &spate_core::metrics::ComponentLabels::new("backlog", "source", "kafka"),
        ));
        let mut cp = Checkpointer::new();
        let mut source = KafkaSource::new(config("backlog"), KafkaStoreConfig::new(&brokers))
            .expect("the config validates");
        source.attach_metrics(SourceMetricsCtx::new(None).with_stage_metrics(metrics));
        source.open(SourceCtx::new(cp.handle())).expect("open");

        let mut lanes = await_assignment(&mut source, HANG);
        assert_eq!(lanes.len(), PARTITIONS as usize, "one lane per partition");
        let partitions: Vec<_> = lanes.iter().map(SourceLane::partition).collect();
        cp.begin_epoch(&partitions, 1);

        // Consume a small prefix so a commit lands: `consumer_lag` is measured
        // against the committed offset and stays unknown (`-1`) until then.
        for lane in &mut lanes {
            drain_lane(&mut source, lane, CONSUME_PER_LANE, HANG);
        }
        cp.drain();
        let watermarks = cp.take_watermarks();
        committed_total = watermarks.iter().map(|(_, o)| *o).sum();
        source.commit(&watermarks).expect("store offsets");
        source.flush_commits().expect("sync commit");

        // Stop consuming, and serve the control plane until every partition
        // has reported.
        support::await_lag_series(&mut source, &handle, PARTITIONS as usize);
    });

    let rendered = handle.render();
    let series: Vec<f64> = spate_test::metric_series(&rendered, names::SOURCE_LAG_RECORDS, &[])
        .iter()
        .map(|s| s.value)
        .collect();
    assert_eq!(
        series.len(),
        PARTITIONS as usize,
        "one lag series per owned partition:\n{rendered}"
    );
    assert!(
        series.iter().all(|v| *v > 0.0),
        "a backlogged partition must never report zero lag:\n{rendered}"
    );
    let total: f64 = series.iter().sum();
    let expected = produced as f64 - committed_total as f64;
    assert_eq!(
        total, expected,
        "summed lag must equal the backlog the broker holds \
         (produced {produced} - committed {committed_total}):\n{rendered}"
    );
}

/// The client and group sequence around a member that never answers its offer,
/// on a real broker: the group removes the member at its rebalance timeout and
/// offers its partition to the other member.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_member_that_never_answers_its_offer_is_replaced() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, TOPIC, 1, 1, "never");
    for (answer, group) in [
        (support::Answer::Empty, "never-answers-empty"),
        (support::Answer::Offer, "never-answers-offer"),
    ] {
        support::a_member_that_never_answers_its_offer(&brokers, TOPIC, group, answer);
    }
}

/// Revocation on a real broker with two consumers in the source: the
/// watermarks drained for each consumer's partition are stored through the
/// consumer that owns it, while it still owns it, and both are committed.
/// The in-process MockCluster rejects offset commits while the group is
/// joining, so only a real broker shows the commit at the revoking
/// generation.
#[test]
#[ignore = "requires Docker"]
fn real_broker_revocation_commits_every_consumers_offsets() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    support::create_topic(&brokers, TOPIC, 2);
    produce(&brokers, TOPIC, 25, 2, "both");

    let mut cfg = config("rev-each");
    cfg.consumers = 2;
    let mut cp = Checkpointer::new();
    let mut source =
        KafkaSource::new(cfg, KafkaStoreConfig::new(&brokers)).expect("the config validates");
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let statistics = recorder.handle();
    let meter = runtime_meter(MetricRole::Source, "rev-each", "source");
    metrics::with_local_recorder(&recorder, || {
        source.attach_metrics(SourceMetricsCtx::new(Some(meter)));
        source.open(SourceCtx::new(cp.handle())).expect("open");
    });

    // Settle with both partitions held and each consumer in a stable group,
    // completing any revocation a late consumer's join causes.
    let mut lanes = Vec::new();
    spate_test::wait_until(HANG, "both partitions held", || {
        match source
            .poll_events(Duration::from_millis(200))
            .expect("poll_events")
        {
            SourceEvent::LanesAssigned(new) => lanes = new,
            SourceEvent::LanesRevoked {
                lanes: ids,
                barrier,
            } => {
                lanes.clear();
                support::complete_revocation(&mut source, &ids, &barrier, &[]).expect("flush");
            }
            _ => {}
        }
        let healthy = spate_test::metric_series(
            &statistics.render(),
            "spate_kafka_source_group_healthy",
            &[],
        );
        lanes.len() == 2 && healthy.len() == 2 && healthy.iter().all(|s| s.value == 1.0)
    });
    let partitions: Vec<_> = lanes.iter().map(SourceLane::partition).collect();
    cp.begin_epoch(&partitions, 1);
    for lane in &mut lanes {
        drain_lane(&mut source, lane, 25, HANG);
    }
    drop(lanes);
    cp.drain();
    let watermarks = cp.take_watermarks();
    assert_eq!(watermarks.len(), 2, "{watermarks:?}");

    let _joiner = support::Joiner::join_group(&brokers, TOPIC, "rev-each");
    support::complete_next_revocation(&mut source, || watermarks.clone());

    let probe = support::probe(&brokers, "rev-each");
    assert_eq!(
        support::committed(&probe, TOPIC, 2),
        [rdkafka::Offset::Offset(25); 2]
    );
}

/// A broker that takes transactions. The container stops when the handle
/// drops.
fn start_transactional_broker() -> SingleBroker {
    SingleBroker::start(KafkaBroker::selected().transactional()).expect("start kafka container")
}

/// `rounds` rounds of an aborting producer. A round is one transaction of
/// `records` large records, aborted, then one of `records` small records,
/// committed. The small records are numbered in order from `first`.
fn abort_and_commit(producer: &BaseProducer, first: usize, rounds: usize, records: usize) {
    /// Under the one-megabyte fetch size per partition, so a fetch response
    /// holds one aborted record.
    const ABORTED: usize = 900_000;
    let aborted = vec![7u8; ABORTED];
    let deadline = SystemClock.now() + HANG;
    let send = |payload: &[u8]| {
        let record = BaseRecord::<(), _>::to(TOPIC).partition(0).payload(payload);
        spate_test_support::send(producer, record, deadline).expect("enqueue");
    };
    for round in 0..rounds {
        producer.begin_transaction().expect("begin");
        for _ in 0..records {
            send(&aborted);
        }
        // An abort fails while a delivery report is waiting to be polled.
        producer.flush(support::TRANSACTION_TIMEOUT).expect("flush");
        producer
            .abort_transaction(support::TRANSACTION_TIMEOUT)
            .expect("abort");
        producer.begin_transaction().expect("begin");
        let start = first + round * records;
        for record in start..start + records {
            send(format!("record-{record}").as_bytes());
        }
        producer.flush(support::TRANSACTION_TIMEOUT).expect("flush");
        producer
            .commit_transaction(support::TRANSACTION_TIMEOUT)
            .expect("commit");
    }
}

/// A partition held at the pending-batch ceiling is paused at the source, so
/// what a producer writes behind it stays on the broker: the client receives
/// almost none of the aborted transactions written while the sink holds the
/// head, and every committed record is delivered once the sink answers.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_partition_at_the_ceiling_stops_fetching() {
    /// The default `queued.max.messages.kbytes`.
    const PREFETCH_BYTES: f64 = 65_536.0 * 1024.0;
    const ONE_X: usize = 40;
    /// The large records written behind the pause, five times
    /// [`PREFETCH_BYTES`], and the small ones beside them.
    const BEHIND: usize = 9 * ONE_X;
    const RECORDS: usize = ONE_X + BEHIND;
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let producer = support::transactional_producer(&brokers, TOPIC, "ceiling");
    let commit_one = |payload: &[u8]| {
        producer.begin_transaction().expect("begin");
        let record = BaseRecord::<(), _>::to(TOPIC).partition(0).payload(payload);
        spate_test_support::send(&producer, record, SystemClock.now() + HANG).expect("enqueue");
        producer.flush(support::TRANSACTION_TIMEOUT).expect("flush");
        producer
            .commit_transaction(support::TRANSACTION_TIMEOUT)
            .expect("commit");
    };
    commit_one(b"head");

    let name = spate_test::unique_name("ceiling");
    let yaml = format!(
        "pipeline: {{ name: {name}, threads: 1 }}\nadmin: {{ listen: none }}\n\
         checkpoint: {{ interval: 100ms, max_pending_batches: 2 }}\n\
         metrics: {{ exporter: prometheus }}\n\
         source: {{ memory: {{}} }}\nsink: {{ capture: {{}}, chunk: {{ target_bytes: 1 }} }}\n"
    );
    let pipeline_config = spate_core::config::PipelineConfig::from_str(&yaml).expect("config");
    let handle = spate_core::metrics::install(&spate_core::metrics::MetricsSettings {
        exporter: spate_core::metrics::Exporter::Prometheus,
        per_partition_detail: false,
        e2e_basis: spate_core::metrics::E2eBasis::Ingest,
    })
    .expect("install the exporter");
    let group = spate_test::unique_name("ceiling");
    let clock = spate_core::clock::TestClock::frozen();
    let (sink, script) = spate_test::capture_sink(1, 1);
    script.enqueue_global(spate_test::WriteOutcome::ok().held());
    // A write per record, well inside the default `min_pause`, so the
    // partition does not return to the ceiling for that long once the sink
    // answers.
    let mut pool = spate_core::sink::SinkPoolConfig::default();
    pool.batch.linger = Duration::from_millis(10);
    let runtime = spate_test::passthrough_runtime(
        spate_core::pipeline::Pipeline::from_config(pipeline_config).expect("pipeline"),
        KafkaSource::new(config(&group), KafkaStoreConfig::new(&brokers))
            .expect("the config validates")
            .with_clock(Arc::clone(&clock) as _),
        sink.with_pool_config(pool),
        spate_test::TestEncoder,
        spate_core::pipeline::RuntimeOptions::default(),
    );
    let shutdown = runtime.shutdown_handle();
    let run = spate_test::PipelineRun::spawn(move || runtime.run());
    let metric = |metric: &str| {
        spate_test::metric_value(&handle.render(), metric, &[("pipeline", name.as_str())])
            .unwrap_or(0.0)
    };
    let client_total = |metric: &str| {
        spate_test::metric_sum(&handle.render(), metric, &[("pipeline", name.as_str())])
            .unwrap_or(0.0)
    };
    // The group heartbeat keeps a paused client answering, so a rise in its
    // responses means a statistics snapshot newer than the last reading has
    // been applied. The bytes received are read from that snapshot.
    let received_after_a_snapshot = || {
        let responses = client_total("spate_kafka_source_rx_responses_total");
        spate_test::wait_until(HANG, "a newer statistics snapshot", || {
            client_total("spate_kafka_source_rx_responses_total") > responses
        });
        client_total("spate_kafka_source_rx_bytes_total")
    };

    spate_test::wait_until(HANG, "the head's write is held", || {
        script.held_writes() == 1
    });
    commit_one(b"next");
    spate_test::wait_until(HANG, "records close the gate", || {
        metric(names::CHECKPOINT_PENDING_BATCHES) == 2.0
    });

    // The first rounds land before the pause, so the purge it makes runs over
    // queued records and markers.
    abort_and_commit(&producer, 0, ONE_X, 1);
    spate_test::wait_until(HANG, "the partition is paused at the source", || {
        metric(names::CHECKPOINT_CEILING_PAUSES_TOTAL) >= 1.0
    });
    // The source pauses the client on the controller's next pass once the
    // pause has lasted its wait.
    clock.advance(Duration::from_secs(2));
    // The counter rises when the pause is asked for, so the first snapshot can
    // still hold fetches made before the client was paused.
    received_after_a_snapshot();
    let before = received_after_a_snapshot();
    let start = settled_end(&brokers, TOPIC, 0);
    // A transaction takes about 100 ms however many records it holds.
    abort_and_commit(&producer, ONE_X, BEHIND / ONE_X, ONE_X);
    let end = settled_end(&brokers, TOPIC, 0);
    // An aborted record that never reached the broker fails neither the flush
    // nor the abort.
    assert!(
        end - start >= 2 * BEHIND as i64,
        "the log grew by {} offsets, short of {BEHIND} aborted and {BEHIND} committed records",
        end - start,
    );
    // A client that is not paused reads the whole log, so the source's client
    // has had at least the time that takes on this machine.
    let control = support::from_start(&brokers, TOPIC, 1, &[("isolation.level", "read_committed")]);
    read_kept(
        &control,
        Take::Exactly(2 + RECORDS),
        "every committed record",
        |_| Some(()),
    );
    drop(control);
    // The first snapshot can be from before the control's last read.
    received_after_a_snapshot();
    let received = received_after_a_snapshot() - before;
    assert!(
        received < PREFETCH_BYTES,
        "the client received {received} bytes over {BEHIND} aborted records behind a paused \
         partition",
    );

    script.release_writes();
    let last = format!("record-{}", RECORDS - 1).into_bytes();
    spate_test::wait_until(HANG, "the last record reaches the sink", || {
        script.written_rows().iter().any(|row| *row == last)
    });
    spate_test::wait_for_value(
        HANG,
        "the group commits the log's end",
        || support::committed_by_once(&brokers, &group, TOPIC, 1),
        |read| *read == Ok(vec![rdkafka::Offset::Offset(end)]),
    )
    .expect("the wait ends on a read");
    shutdown.trigger();
    let exit = run.wait_exit(HANG).expect("the pipeline exits");
    assert!(exit.is_ok(), "{exit:?}");

    let mut want = vec![b"head".to_vec(), b"next".to_vec()];
    want.extend((0..RECORDS).map(|record| format!("record-{record}").into_bytes()));
    want.sort();
    let mut delivered = script.written_rows();
    delivered.sort();
    assert_eq!(delivered, want, "every committed record, once");
}

/// [`config`] on `topic`.
fn topic_config(topic: &str, group: &str) -> KafkaSourceConfig {
    let mut cfg = config(group);
    cfg.topic = topic.to_owned();
    cfg
}

/// Read `records` from `topic` and commit through `committed`, then read it back
/// from a second source on the group: lag is 0 and the offset holds both times.
fn lag_reaches_zero_across_a_restart(
    brokers: &str,
    cfg: KafkaSourceConfig,
    records: usize,
    committed: i64,
) {
    let topic = cfg.topic.clone();
    let group = cfg.group_id.clone();
    let mut watched = Watched::open(cfg.clone(), brokers);
    assert_eq!(watched.read(0, records).len(), records);
    watched.poll_until_committed(0, 0, committed);
    watched.wait_lag(0, 0.0);
    drop(watched);
    let offset = rdkafka::Offset::Offset(committed);
    assert_eq!(support::committed_by(brokers, &group, &topic, 1), [offset]);

    let mut second = Watched::open(cfg, brokers);
    second.serve();
    assert_eq!(second.poll(0), None, "nothing to deliver or retire");
    second.wait_lag(0, 0.0);
    assert_eq!(support::committed_by(brokers, &group, &topic, 1), [offset]);
}

/// A committed transaction's marker reaches the committed offset on a real
/// broker, and a plain topic on the same broker keeps reading as it did.
/// Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_lag_reaches_zero_after_a_committed_transaction() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, "plain", 100, 1, "plain");
    lag_reaches_zero_across_a_restart(&brokers, topic_config("plain", "plain-group"), 100, 100);

    let _ = produce_transaction(&brokers, "txn", 100, "only", Transaction::Commit);
    lag_reaches_zero_across_a_restart(
        &brokers,
        topic_config("txn", "txn-group"),
        100,
        settled_end(&brokers, "txn", 0),
    );
}

/// An aborted transaction's records and marker are passed under
/// `read_committed`, with nothing delivered for them. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_lag_reaches_zero_after_an_aborted_transaction() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 100, "kept", Transaction::Commit);
    let _ = produce_transaction(&brokers, TOPIC, 100, "dropped", Transaction::Abort);
    let end = settled_end(&brokers, TOPIC, 0);
    lag_reaches_zero_across_a_restart(&brokers, config("aborted"), 100, end);
}

/// Under `read_uncommitted` aborted records are delivered, and only the markers
/// are passed. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_lag_reaches_zero_reading_uncommitted() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 100, "kept", Transaction::Commit);
    let _ = produce_transaction(&brokers, TOPIC, 100, "dropped", Transaction::Abort);
    let mut cfg = config("uncommitted");
    cfg.rdkafka
        .insert("isolation.level".into(), "read_uncommitted".into());
    lag_reaches_zero_across_a_restart(&brokers, cfg, 200, settled_end(&brokers, TOPIC, 0));
}

/// An open transaction holds the readable end at the last stable offset: lag
/// reads 0 and nothing past it is read until it ends, when everything arrives
/// in order and the offset reaches the log's end. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_an_open_transaction_holds_lag_at_the_last_stable_offset() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, TOPIC, 100, 1, "plain");
    let open = produce_transaction(&brokers, TOPIC, 50, "open", Transaction::Open);
    let _ = produce_transaction(&brokers, TOPIC, 10, "behind", Transaction::Commit);

    let mut watched = Watched::open(config("open"), &brokers);
    assert_eq!(watched.read(0, 100), (0..100).collect::<Vec<i64>>());
    assert_eq!(watched.commit(), [(PartitionId(0), 100)]);
    watched.wait_lag(0, 0.0);
    assert!(
        log_end(&brokers, TOPIC, 0) > 100,
        "the log runs past the stable offset"
    );
    assert_eq!(watched.poll(0), None, "read past the open transaction");
    assert_eq!(
        support::committed_by(&brokers, "open", TOPIC, 1),
        [rdkafka::Offset::Offset(100)]
    );

    rdkafka::producer::Producer::commit_transaction(&open, Duration::from_secs(60))
        .expect("commit");
    let later = watched.read(0, 60);
    assert_eq!(later.len(), 60);
    assert!(later.is_sorted() && later[0] >= 100, "{later:?}");
    let end = settled_end(&brokers, TOPIC, 0);
    watched.poll_until_committed(0, 0, end);
    watched.wait_lag(0, 0.0);
}

/// Plain, committed and aborted writes in turn settle at the log's end, and the
/// watermark never falls. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_alternating_writes_settle_at_zero() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, TOPIC, 1, 1, "first");
    let mut watched = Watched::open(config("alternating"), &brokers);
    watched.read(0, 1);
    let mut seen = Vec::new();
    for round in 0..3 {
        produce(&brokers, TOPIC, 5, 1, &format!("plain-{round}"));
        watched.read(0, 5);
        let tag = format!("kept-{round}");
        let _ = produce_transaction(&brokers, TOPIC, 5, &tag, Transaction::Commit);
        watched.read(0, 5);
        let tag = format!("dropped-{round}");
        let _ = produce_transaction(&brokers, TOPIC, 5, &tag, Transaction::Abort);
        let end = settled_end(&brokers, TOPIC, 0);
        seen.extend(watched.poll_until_committed(0, 0, end));
    }
    assert!(seen.is_sorted(), "the watermark fell: {seen:?}");
    watched.wait_lag(0, 0.0);
    assert_eq!(
        support::committed_by(&brokers, "alternating", TOPIC, 1),
        [rdkafka::Offset::Offset(log_end(&brokers, TOPIC, 0))]
    );
}

/// A commit past a tail marker is a position the broker restarts from, under
/// `latest` too: no reset, and the next record is the first delivered.
/// Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_commit_past_a_marker_restarts_at_the_next_record() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 10, "kept", Transaction::Commit);
    let mut watched = Watched::open(config("restarts"), &brokers);
    watched.read(0, 10);
    let end = settled_end(&brokers, TOPIC, 0);
    watched.poll_until_committed(0, 0, end);
    drop(watched);

    produce(&brokers, TOPIC, 5, 1, "next");
    let mut cfg = config("restarts");
    cfg.rdkafka
        .insert("auto.offset.reset".into(), "latest".into());
    let mut restarted = Watched::open(cfg, &brokers);
    assert_eq!(restarted.read(0, 5), (end..end + 5).collect::<Vec<i64>>());
}

/// Under `latest` a group that starts past everything has served no op, so its
/// position is not set and its lane retires nothing. The committed offset is the
/// start the source committed on assignment.
#[test]
#[ignore = "requires Docker"]
fn real_broker_latest_on_a_marker_only_partition_retires_nothing() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 5, "kept", Transaction::Commit);
    let mut cfg = config("latest");
    cfg.rdkafka
        .insert("auto.offset.reset".into(), "latest".into());
    let mut watched = Watched::open(cfg, &brokers);
    for _ in 0..5 {
        watched.serve();
        assert_eq!(watched.poll(0), None);
    }
    assert!(watched.commit().is_empty());
    assert_eq!(
        support::committed_by(&brokers, "latest", TOPIC, 1),
        [rdkafka::Offset::Offset(settled_end(&brokers, TOPIC, 0))]
    );
    // The start commit carries the epoch the end was listed with.
    let (_, epoch) = support::committed_epoch(&brokers, "latest", TOPIC);
    assert!(epoch >= 0, "the start commit carries no epoch");
}

/// Under `earliest` a partition holding only an aborted transaction delivers
/// nothing, and the offset still passes its marker. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_earliest_on_an_aborted_only_partition_commits_past_its_marker() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 100, "dropped", Transaction::Abort);
    let mut watched = Watched::open(config("aborted-only"), &brokers);
    let end = settled_end(&brokers, TOPIC, 0);
    assert_eq!(watched.poll_until_committed(0, 0, end), [end]);
    watched.wait_lag(0, 0.0);
    // No record was delivered, so the epoch is the one the position past the
    // marker carries.
    let (offset, epoch) = support::committed_epoch(&brokers, "aborted-only", TOPIC);
    assert_eq!(offset, rdkafka::Offset::Offset(end));
    assert!(epoch >= 0, "the commit past the marker carries no epoch");
}

/// A source's commit carries the leader epoch of the record before it, under
/// `earliest` and under `latest`, whose start commit carries the epoch the
/// end was listed with.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_source_commit_carries_the_epoch_of_the_record_before_it() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, TOPIC, 5, 1, "before");
    let epoch = support::record_epoch(&brokers, TOPIC, 4);
    assert!(epoch >= 0, "the broker sends an epoch with each record");

    let mut watched = Watched::open(config("epoch-earliest"), &brokers);
    assert_eq!(watched.read(0, 5).len(), 5);
    watched.poll_until_committed(0, 0, 5);
    assert_eq!(
        support::committed_epoch(&brokers, "epoch-earliest", TOPIC),
        (rdkafka::Offset::Offset(5), epoch)
    );
    drop(watched);

    let mut cfg = config("epoch-latest");
    cfg.rdkafka
        .insert("auto.offset.reset".into(), "latest".into());
    let mut watched = Watched::open(cfg, &brokers);
    assert_eq!(
        support::committed_epoch(&brokers, "epoch-latest", TOPIC),
        (rdkafka::Offset::Offset(5), epoch),
        "the start commit"
    );
    produce(&brokers, TOPIC, 3, 1, "after");
    assert_eq!(watched.read(0, 3), [5, 6, 7]);
    watched.poll_until_committed(0, 0, 8);
    assert_eq!(
        support::committed_epoch(&brokers, "epoch-latest", TOPIC),
        (rdkafka::Offset::Offset(8), epoch)
    );
}

/// A source assigned a partition whose commit carries an epoch the leader
/// answers below the commit, as after an unclean election truncated the log,
/// reads the records below the commit, under `latest` and `earliest`. The
/// source had the defect #2104 reports for the feed.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_source_reads_below_a_commit_the_leader_answers_lower() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    produce(&brokers, TOPIC, 5, 1, "truncated");
    for reset in ["latest", "earliest"] {
        let group = format!("truncated-{reset}");
        // An epoch the leader never had: the leader answers it with an offset
        // below the commit.
        support::commit_with_epoch(&brokers, &group, TOPIC, 3, 7);
        let mut cfg = config(&group);
        cfg.rdkafka.insert("auto.offset.reset".into(), reset.into());
        let mut watched = Watched::open(cfg, &brokers);
        let read = watched.read(0, 1);
        assert!(read[0] < 3, "{reset}: the first record read is {}", read[0]);
    }
}

/// A source under `auto.offset.reset: error` starts at its commit after a
/// leader move that truncated nothing, on a three-node cluster. It does so
/// again once every record of the commit's epoch is deleted and the log
/// starts at the commit. The source validates the commit's epoch with the
/// leader each time.
#[test]
#[ignore = "requires Docker"]
fn real_broker_an_error_source_starts_at_its_commit_after_a_clean_leader_move() {
    let cluster =
        KafkaCluster::start(&docker_name("leader-move")).unwrap_or_else(|e| panic!("{e}"));
    cluster
        .await_brokers(Duration::from_secs(120))
        .unwrap_or_else(|e| panic!("{e}"));
    let brokers = cluster.bootstrap().to_owned();
    support::create_visible(
        &brokers,
        &[rdkafka::admin::NewTopic::new(
            TOPIC,
            1,
            rdkafka::admin::TopicReplication::Fixed(3),
        )],
    );
    let in_sync = |cluster: &KafkaCluster| {
        cluster
            .partition_states(TOPIC)
            .is_some_and(|states| states[0].leader > 0 && states[0].in_sync == 3)
    };
    spate_test::wait_until(HANG, "a leader and three in sync", || in_sync(&cluster));

    produce(&brokers, TOPIC, 5, 1, "before");
    let first = support::record_epoch(&brokers, TOPIC, 4);
    for group in ["moved", "retained"] {
        let mut watched = Watched::open(config(group), &brokers);
        assert_eq!(watched.read(0, 5).len(), 5);
        watched.poll_until_committed(0, 0, 5);
        assert_eq!(
            support::committed_epoch(&brokers, group, TOPIC),
            (rdkafka::Offset::Offset(5), first)
        );
    }

    let led = spate_test::wait_for_value(
        HANG,
        "the leader to stop",
        || cluster.partition_states(TOPIC).map(|states| states[0]),
        |p| p.is_some_and(|p| p.leader > 0),
    );
    let leader = led.expect("partition state").leader;
    cluster.stop(leader).unwrap_or_else(|e| panic!("{e}"));
    let others: Vec<i32> = (1..=CLUSTER_NODES).filter(|n| *n != leader).collect();
    assert_eq!(cluster.expected_nodes(), others);
    spate_test::wait_until(HANG, "another leader", || {
        cluster
            .partition_states(TOPIC)
            .is_some_and(|states| states[0].leader > 0 && states[0].leader != leader)
    });
    cluster.restart(leader).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(cluster.expected_nodes(), [1, 2, 3]);
    spate_test::wait_until(HANG, "three in sync again", || in_sync(&cluster));
    produce(&brokers, TOPIC, 3, 1, "after");
    let next = support::record_epoch(&brokers, TOPIC, 5);
    assert!(next > first, "the leader epoch rose from {first} to {next}");
    for group in ["moved", "retained"] {
        // The coordinator answers again before the source looks the commit up.
        assert_eq!(
            support::committed_epoch(&brokers, group, TOPIC),
            (rdkafka::Offset::Offset(5), first)
        );
    }

    assert_eq!(starts_under_error(&brokers, "moved", first), [5, 6, 7]);

    support::delete_records_below(&brokers, TOPIC, 0, 5);
    let low = support::probe(&brokers, "watermarks");
    spate_test::wait_until(HANG, "the log to start at the commit", || {
        low.fetch_watermarks(TOPIC, 0, Duration::from_secs(10))
            .is_ok_and(|(start, _)| start == 5)
    });
    assert_eq!(starts_under_error(&brokers, "retained", first), [5, 6, 7]);
}

/// On Redpanda a cluster runs with its leader balancer off, a transfer moves
/// a partition's leader to the node it names, and a transfer the broker
/// refuses is an error. On Apache Kafka the cluster reads no balancer flag
/// and has no transfer.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_leadership_transfer_moves_the_leader() {
    const ONE_REPLICA: &str = "orders-one-replica";
    let cluster = KafkaCluster::start(&docker_name("transfer")).unwrap_or_else(|e| panic!("{e}"));
    cluster
        .await_brokers(Duration::from_secs(120))
        .unwrap_or_else(|e| panic!("{e}"));
    if Broker::selected().unwrap_or_else(|e| panic!("{e}")) != Broker::Redpanda {
        assert_eq!(cluster.leader_balancer(), Ok(None));
        let err = cluster.transfer_leadership(TOPIC, 0, 1).unwrap_err();
        assert!(err.contains("Apache Kafka"), "{err}");
        return;
    }
    // Node 1 reads its own copy of the cluster's configuration.
    spate_test::wait_for_value(
        HANG,
        "the leader balancer off",
        || cluster.leader_balancer().unwrap_or_else(|e| panic!("{e}")),
        |on| *on == Some(false),
    );

    support::create_visible(
        cluster.bootstrap(),
        &[
            rdkafka::admin::NewTopic::new(TOPIC, 1, rdkafka::admin::TopicReplication::Fixed(3)),
            rdkafka::admin::NewTopic::new(
                ONE_REPLICA,
                1,
                rdkafka::admin::TopicReplication::Fixed(1),
            ),
        ],
    );
    // Each decision uses the read its wait accepted.
    let first = |topic: &str| cluster.partition_states(topic).map(|states| states[0]);
    let settled = spate_test::wait_for_value(
        HANG,
        "a leader and three in sync",
        || first(TOPIC),
        |p| p.is_some_and(|p| p.leader > 0 && p.in_sync == 3),
    );
    let target = settled.expect("partition state").leader % CLUSTER_NODES + 1;
    cluster
        .transfer_leadership(TOPIC, 0, target)
        .unwrap_or_else(|e| panic!("{e}"));
    spate_test::wait_for_value(
        HANG,
        "the moved leader",
        || first(TOPIC),
        |p| p.is_some_and(|p| p.leader == target),
    );

    // A node with no replica of the partition cannot lead it.
    let led = spate_test::wait_for_value(
        HANG,
        "a leader for the one replica",
        || first(ONE_REPLICA),
        |p| p.is_some_and(|p| p.leader > 0),
    );
    let outside = led.expect("partition state").leader % CLUSTER_NODES + 1;
    let err = cluster
        .transfer_leadership(ONE_REPLICA, 0, outside)
        .unwrap_err();
    assert!(err.contains("rpk began no transfer"), "{err}");
}

/// The first three offsets a source under `auto.offset.reset: error` reads
/// for `group`, once librdkafka has validated the commit at offset 5 with
/// leader epoch `epoch`. librdkafka's log reaches the capture only while the
/// source serves its control plane, so the source is served until both lines
/// arrive.
fn starts_under_error(brokers: &str, group: &str, epoch: i32) -> Vec<i64> {
    let mut cfg = config(group);
    cfg.rdkafka
        .insert("auto.offset.reset".into(), "error".into());
    cfg.rdkafka.insert("debug".into(), "fetch".into());
    let request =
        format!("querying broker for epoch validation of offset 5 (leader epoch {epoch})");
    let capture = spate_test::LogCapture::new();
    capture.during(tracing::Level::DEBUG, || {
        let mut watched = Watched::open(cfg, brokers);
        let read = watched.read(0, 3);
        capture.wait_for(HANG, "the commit's validation", || {
            watched.serve();
            let lines = capture.lines();
            let has = |text: &str| lines.iter().any(|line| line.contains(text));
            (has(&request) && has("offset and epoch validation succeeded")).then_some(())
        });
        read
    })
}

/// A group that passed an aborted transaction under `read_committed` delivers
/// none of it under `read_uncommitted`: its first record is the one after the
/// marker.
#[test]
#[ignore = "requires Docker"]
fn real_broker_a_switch_to_read_uncommitted_delivers_nothing_it_passed() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, TOPIC, 5, "dropped", Transaction::Abort);
    let mut watched = Watched::open(config("switch"), &brokers);
    let end = settled_end(&brokers, TOPIC, 0);
    assert_eq!(watched.poll_until_committed(0, 0, end), [end]);
    drop(watched);

    produce(&brokers, TOPIC, 1, 1, "next");
    let mut cfg = config("switch");
    cfg.rdkafka
        .insert("isolation.level".into(), "read_uncommitted".into());
    let mut switched = Watched::open(cfg, &brokers);
    assert_eq!(switched.read(0, 1), [end]);
}

/// Serve `watched` until its revocation arrives, and complete it with whatever
/// the checkpointer holds.
fn complete_the_revocation(watched: &mut Watched) {
    let Watched {
        source, lanes, cp, ..
    } = watched;
    support::complete_next_revocation(source, || {
        lanes.clear();
        cp.drain();
        cp.take_watermarks()
    });
}

/// A revocation ahead of a marker the lane has not served loses nothing: the
/// offset stops at the last record, and the new owner passes the marker. A marker
/// served before the revocation reaches the drain's commit. Regression for #1709.
#[test]
#[ignore = "requires Docker"]
fn real_broker_revocation_before_a_marker_loses_nothing() {
    let kafka = start_transactional_broker();
    let brokers = kafka.bootstrap().to_owned();
    let _ = produce_transaction(&brokers, "unserved", 5, "kept", Transaction::Commit);
    // The marker takes the last offset, so the last record ends one short.
    let end = settled_end(&brokers, "unserved", 0);
    let cfg = topic_config("unserved", "unserved-group");
    let mut watched = Watched::open(cfg.clone(), &brokers);
    // Stops at the fifth record, ahead of the marker: the lane fills a batch only
    // up to what it is asked for, and a poll that returns a record reads nothing.
    let mut read = 0;
    spate_test::wait_until(HANG, "the records", || {
        watched.serve();
        let want = 5 - read;
        if let Some(mut batch) = watched.lanes[0]
            .poll(want, Duration::from_millis(200))
            .expect("lane poll")
        {
            batch.ack().accept_for_test();
            read += spate_test::drain_batch(&mut batch, want).len();
        }
        read == 5
    });
    {
        let _joiner = support::Joiner::join_group(&brokers, "unserved", "unserved-group");
        complete_the_revocation(&mut watched);
    }
    assert_eq!(
        support::committed_by(&brokers, "unserved-group", "unserved", 1),
        [rdkafka::Offset::Offset(end - 1)]
    );
    drop(watched);
    let mut owner = Watched::open(cfg, &brokers);
    assert_eq!(owner.poll_until_committed(0, 0, end), [end]);
    owner.wait_lag(0, 0.0);

    let _ = produce_transaction(&brokers, "served", 5, "kept", Transaction::Commit);
    let end = settled_end(&brokers, "served", 0);
    let mut watched = Watched::open(topic_config("served", "served-group"), &brokers);
    watched.read(0, 5);
    assert_eq!(watched.commit(), [(PartitionId(0), end - 1)]);
    spate_test::wait_until(HANG, "the marker's batch", || {
        watched.serve();
        watched.poll(0) == Some(vec![])
    });
    {
        let _joiner = support::Joiner::join_group(&brokers, "served", "served-group");
        complete_the_revocation(&mut watched);
    }
    assert_eq!(
        support::committed_by(&brokers, "served-group", "served", 1),
        [rdkafka::Offset::Offset(end)]
    );
}

/// Runs over a partition with no committed offset, on a real broker.
mod latest_start {
    use super::*;
    use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::producer::BaseRecord;
    use spate_core::clock::SystemClock;
    use spate_test::HANG;
    use support::latest;

    fn on_a_broker(partitions: i32, body: impl FnOnce(&str, &str)) {
        let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
        let brokers = kafka.bootstrap().to_owned();
        support::create_topic(&brokers, TOPIC, partitions);
        body(&brokers, TOPIC);
    }

    /// A quiet partition reads what arrived while the pipeline was down.
    /// Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_quiet_partition_reads_what_arrived_across_a_clean_restart() {
        on_a_broker(2, |b, t| {
            latest::a_quiet_partition_across_a_restart(b, t, "latest")
        });
    }

    /// The control: `earliest` reads the same records with no start commit.
    #[test]
    #[ignore = "requires Docker"]
    fn a_quiet_partition_reads_what_arrived_under_earliest() {
        on_a_broker(2, |b, t| {
            latest::a_quiet_partition_across_a_restart(b, t, "earliest")
        });
    }

    /// A new group whose sink is down keeps its start, and a restart reads it.
    /// Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_new_group_with_its_sink_down_reads_from_its_start_after_a_restart() {
        on_a_broker(2, |b, t| {
            latest::a_sink_down_across_a_restart(b, t, "latest")
        });
    }

    /// A second process joining a group with no commit loses no record, which
    /// also decides that a commit during the group's join is accepted.
    /// Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_second_process_joining_a_group_with_no_commit_loses_no_record() {
        on_a_broker(2, |b, t| latest::a_second_process_joining(b, t, "latest"));
    }

    /// The next member reads from where a removed member started.
    /// Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_removed_single_consumer_loses_no_record() {
        on_a_broker(1, |b, t| latest::a_removed_single_consumer(b, t, "latest"));
    }

    /// A record the chain fails on stops the pipeline at every restart, with
    /// nothing committed past it. Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_failing_record_on_an_uncommitted_partition_replays_after_a_restart() {
        on_a_broker(2, latest::a_failing_record_across_a_restart);
    }
    /// Under `latest` a partition added to the topic starts at its end, and
    /// records written before the group first assigned it are skipped. Pins the
    /// exemption from INV-1.
    #[test]
    #[ignore = "requires Docker"]
    fn a_partition_added_to_a_running_group_starts_at_its_end() {
        on_a_broker(1, |brokers, topic| {
            let group = spate_test::unique_name("expansion");
            let mut cfg = latest::config(topic, &group, "latest");
            cfg.rdkafka.insert(
                "topic.metadata.refresh.interval.ms".to_string(),
                "1000".to_string(),
            );
            let run = latest::Run::start(cfg, brokers);
            let mut sentinel = 0;
            spate_test::wait_until(HANG, "the run to read", || {
                support::produce_to(brokers, topic, 0, sentinel..sentinel + 1);
                sentinel += 1;
                !run.written(0).is_empty()
            });
            let admin: AdminClient<DefaultClientContext> = support::raw_config()
                .set("bootstrap.servers", brokers)
                .build()
                .expect("admin client");
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(
                    admin.create_partitions(&[NewPartitions::new(topic, 2)], &AdminOptions::new()),
                )
                .expect("create partitions")
                .into_iter()
                .for_each(|r| {
                    r.expect("partition created");
                });
            support::produce_to(brokers, topic, 1, 0..20);
            let mut next = 20;
            spate_test::wait_until(HANG, "the new partition's read", || {
                support::produce_to(brokers, topic, 1, next..next + 1);
                next += 1;
                !run.written(1).is_empty()
            });
            let first = *run.written(1).first().expect("a record");
            run.stop();
            assert!(
                first > 0,
                "records written before the first assignment are skipped"
            );
        });
    }

    /// A commit retention has passed resumes at the log start, so the records
    /// the log still holds reach the sink. Regression for #1713.
    #[test]
    #[ignore = "requires Docker"]
    fn a_commit_below_the_log_start_loses_no_retained_record() {
        on_a_broker(2, |b, t| {
            latest::a_commit_below_the_log_start_across_a_restart(b, t, "latest")
        });
    }

    /// A member the group has moved past cannot replace a peer's offset, which
    /// the start commit relies on: the broker checks the generation.
    #[test]
    #[ignore = "requires Docker"]
    fn a_start_commit_never_replaces_a_peers_offset() {
        on_a_broker(1, |brokers, topic| {
            let group = spate_test::unique_name("peer");
            support::a_stale_member_cannot_replace_a_peers_offset(brokers, topic, &group);
        });
    }

    /// A start commit made before any read reads back as the group's offset, and
    /// a restart reads the records written after it. Regression for #1704.
    #[test]
    #[ignore = "requires Docker"]
    fn a_start_recorded_before_any_read_reads_back_as_committed() {
        on_a_broker(1, |brokers, topic| {
            let group = spate_test::unique_name("read-back");
            support::produce_to(brokers, topic, 0, 0..3);
            let accept = || {
                let cp = Checkpointer::new();
                let mut source = KafkaSource::new(
                    latest::config(topic, &group, "latest"),
                    KafkaStoreConfig::new(brokers),
                )
                .expect("the config validates");
                source.open(SourceCtx::new(cp.handle())).expect("open");
                let lanes = await_assignment(&mut source, HANG);
                (source, cp, lanes)
            };
            {
                let _first = accept();
                assert_eq!(
                    support::committed_by(brokers, &group, topic, 1),
                    [rdkafka::Offset::Offset(3)]
                );
            }
            support::produce_to(brokers, topic, 0, 3..6);
            let (mut source, _cp, mut lanes) = accept();
            let rows = drain_lane(&mut source, &mut lanes[0], 3, HANG);
            let offsets: Vec<i64> = rows.iter().map(|(_, _, o)| *o).collect();
            assert_eq!(offsets, [3, 4, 5]);
        });
    }

    /// The start is what the isolation level reads as the end: the last stable
    /// offset under `read_committed`, so an open transaction's records arrive
    /// once it commits, and the high watermark under `read_uncommitted`.
    #[test]
    #[ignore = "requires Docker"]
    fn an_open_transaction_is_not_skipped_by_a_new_group() {
        let kafka = SingleBroker::start(KafkaBroker::selected().transactional())
            .expect("start kafka container");
        let brokers = kafka.bootstrap().to_owned();
        support::create_topic(&brokers, TOPIC, 1);
        support::produce_to(&brokers, TOPIC, 0, 0..2);
        let stable = support::log_end(&brokers, TOPIC, 0);

        let producer = support::transactional_producer(&brokers, TOPIC, "open-transaction");
        producer.begin_transaction().expect("begin");
        let deadline = SystemClock.now() + HANG;
        for i in 0..3 {
            let payload = format!("0:{}", 2 + i);
            let record = BaseRecord::<(), _>::to(TOPIC)
                .partition(0)
                .payload(payload.as_bytes());
            spate_test_support::send(&producer, record, deadline).expect("enqueue");
        }
        producer.flush(Duration::from_secs(60)).expect("flush");
        let high = support::log_end(&brokers, TOPIC, 0);

        let start = |level: &str, group: &str| {
            let mut cfg = latest::config(TOPIC, group, "latest");
            cfg.rdkafka
                .insert("isolation.level".to_string(), level.to_string());
            let cp = Checkpointer::new();
            let mut source = KafkaSource::new(cfg, KafkaStoreConfig::new(&brokers))
                .expect("the config validates");
            source.open(SourceCtx::new(cp.handle())).expect("open");
            let lanes = await_assignment(&mut source, HANG);
            let at = support::committed_by(&brokers, group, TOPIC, 1)[0];
            (source, cp, lanes, at)
        };
        let (_uncommitted, _cp, _lanes, at) = start("read_uncommitted", "uncommitted");
        assert_eq!(at, rdkafka::Offset::Offset(high), "the high watermark");
        let (mut source, _cp, mut lanes, at) = start("read_committed", "committed");
        assert_eq!(
            at,
            rdkafka::Offset::Offset(stable),
            "the last stable offset"
        );

        producer
            .commit_transaction(Duration::from_secs(60))
            .expect("commit");
        let rows = drain_lane(&mut source, &mut lanes[0], 3, HANG);
        let offsets: Vec<i64> = rows.iter().map(|(_, _, o)| *o).collect();
        assert_eq!(offsets, (high - 3..high).collect::<Vec<i64>>());
    }
}

/// A real broker delivers a repeated header name, a null value and an empty
/// one in the order produced, and the topic, on a topic whose name holds a dot
/// and a dash.
#[test]
#[ignore = "requires Docker"]
fn real_broker_headers_and_topic_reach_the_payload() {
    let kafka = SingleBroker::start(KafkaBroker::selected()).expect("start kafka container");
    let brokers = kafka.bootstrap().to_owned();
    let topic = "spate.headers-1";
    let headers: [(&str, Option<&[u8]>); 4] = [
        ("a", Some(b"1")),
        ("b", None),
        ("a", Some(b"2")),
        ("c", Some(b"")),
    ];
    let producer = spate_test_support::producer(&brokers).expect("producer");
    let record = BaseRecord::<[u8], [u8]>::to(topic)
        .partition(0)
        .payload(b"v")
        .headers(support::owned_headers(headers));
    spate_test_support::send(&producer, record, SystemClock.now() + HANG).expect("enqueue");
    producer.flush(Duration::from_secs(60)).expect("flush");

    let mut cfg = config("headers");
    cfg.topic = topic.to_owned();
    cfg.headers = true;
    let mut watched = Watched::open(cfg, &brokers);
    let (source, lane) = (&mut watched.source, &mut watched.lanes[0]);
    let read = support::drain_lane_with(source, lane, 1, HANG, |raw| {
        let headers: Vec<(Vec<u8>, Option<Vec<u8>>)> = raw
            .attributes
            .headers()
            .map(|h| (h.name.to_vec(), h.value.map(<[u8]>::to_vec)))
            .collect();
        (headers, raw.attributes.topic().map(str::to_owned))
    });
    let want: Vec<(Vec<u8>, Option<Vec<u8>>)> = headers
        .iter()
        .map(|&(name, value)| (name.as_bytes().to_vec(), value.map(<[u8]>::to_vec)))
        .collect();
    assert_eq!(read, [(want, Some(topic.to_owned()))]);
}
