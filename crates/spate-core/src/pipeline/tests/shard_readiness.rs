use super::*;
// `super::metrics` is the test module of that name.
use crate::clock::tokio::{Stopwatch as IoStopwatch, SystemClock as IoSystemClock};
use ::metrics;
use std::sync::atomic::AtomicU8;

/// What a [`RigWriter`] write or probe does, once set. Until then it
/// answers.
#[derive(Clone, Copy)]
#[repr(u8)]
enum Answer {
    Fails = 1,
    Silent = 2,
}

/// A writer for one replica per shard, its endpoint the shard's index. Each
/// write and each probe answers as set when it starts.
#[derive(Clone, Default)]
struct RigWriter {
    writes: Arc<AtomicU8>,
    probes: Arc<AtomicU8>,
    /// The shard of each probe, in order.
    asked: Arc<Mutex<Vec<usize>>>,
}

impl RigWriter {
    fn writes(&self, answer: Answer) {
        self.writes.store(answer as u8, Ordering::SeqCst);
    }

    fn probes(&self, answer: Answer) {
        self.probes.store(answer as u8, Ordering::SeqCst);
    }

    /// How many probes asked `shard`.
    fn asked(&self, shard: usize) -> usize {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .filter(|&&s| s == shard)
            .count()
    }

    /// An `endpoint_probe` of `shards` shards over this writer.
    fn probe(&self, shards: usize) -> super::SinkProbeFn {
        let endpoints = Arc::new((0..shards).map(|shard| vec![shard]).collect::<Vec<_>>());
        let labels = crate::sink::default_replica_labels("rig", &endpoints);
        crate::sink::endpoint_probe(self.clone(), endpoints, labels)
    }
}

async fn answer(set: &AtomicU8) -> Result<(), SinkError> {
    match set.load(Ordering::SeqCst) {
        0 => Ok(()),
        1 => Err(SinkError::retryable("down")),
        _ => std::future::pending().await,
    }
}

impl crate::sink::ShardWriter for RigWriter {
    type Endpoint = usize;
    async fn write_batch(&self, _: &usize, _: &crate::sink::SealedBatch) -> Result<(), SinkError> {
        answer(&self.writes).await
    }
    async fn probe(&self, shard: &usize) -> Result<(), SinkError> {
        self.asked.lock().unwrap().push(*shard);
        answer(&self.probes).await
    }
}

/// A sink pool over a [`RigWriter`], watched as the runtime watches it.
struct Rig {
    writer: RigWriter,
    queues: crate::sink::ShardQueues,
    shards: Vec<crate::sink::ShardReadiness>,
    pool: Option<crate::sink::SinkPool>,
    watched: Watched,
}

impl Rig {
    /// Send one chunk to `shard`, which seals a batch of its own.
    fn send(&self, shard: usize) {
        self.queues
            .try_send(shard, crate::sink::test_chunk())
            .expect("the queue has room");
    }
}

/// A pool config that seals a batch per chunk and retries at once. A replica
/// opens after `threshold` failures, for `open_for`.
fn rig_config(
    threshold: u32,
    open_for: Duration,
    max_attempts: u32,
) -> crate::sink::SinkPoolConfig {
    let mut cfg = crate::sink::SinkPoolConfig::default();
    cfg.batch.max_rows = 1;
    cfg.batch.linger = Duration::from_secs(3600);
    cfg.retry.initial = Duration::from_millis(100);
    cfg.retry.max = Duration::from_secs(1);
    cfg.retry.jitter = 0.0;
    cfg.retry.max_attempts = max_attempts;
    cfg.breaker.failure_threshold = threshold;
    cfg.breaker.open_for = open_for;
    cfg
}

/// Spawn a pool of `shards` shards over `writer` on the current runtime, and
/// watch it with the probe `probe` builds and `checks`.
fn rig(
    writer: &RigWriter,
    shards: usize,
    cfg: crate::sink::SinkPoolConfig,
    probe: Option<super::SinkProbeFn>,
    checks: Vec<super::runtime::SinkCheckRun>,
    health: &Arc<crate::admin::HealthState>,
) -> Rig {
    let (queues, receivers) = shard_queues(shards, 64);
    let labels = crate::metrics::ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("rig"),
        "fake",
    );
    let metrics = (0..shards)
        .map(|shard| {
            crate::metrics::SinkShardMetrics::new(
                &labels,
                u32::try_from(shard).unwrap(),
                &["r0".to_owned()],
                crate::metrics::E2eBasis::Ingest,
            )
        })
        .collect();
    let wake = crate::sink::ReadinessWake::default();
    let pool = crate::sink::SinkPool::spawn(
        Arc::new(writer.clone()),
        (0..shards).map(|shard| vec![shard]).collect(),
        receivers,
        cfg,
        Arc::new(crate::backpressure::InflightBudget::new()),
        metrics,
        "test",
        "rig",
        vec![vec!["r0".to_owned()]; shards],
        SinkFailures::new(),
        crate::sink::ShardWatch {
            probed: probe.is_some(),
            wake: wake.clone(),
        },
        &tokio::runtime::Handle::current(),
        Arc::new(IoSystemClock),
    );
    let shard_readiness = pool.readiness();
    let readiness = crate::sink::Readiness {
        sinks: vec![crate::sink::SinkReadiness {
            sink: "rig".into(),
            probe: probe.map(|probe| measured("rig", shards, probe)),
            shards: shard_readiness.clone(),
        }],
        wake,
    };
    Rig {
        writer: writer.clone(),
        queues,
        shards: shard_readiness,
        pool: Some(pool),
        watched: watch_readiness(readiness, checks, health),
    }
}

/// Sleep `secs` seconds in steps of one, asserting `ready` after each.
async fn holds_for(secs: u64, ready: impl Fn() -> bool, what: &str) {
    for second in 0..secs {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(ready(), "{what}, {second} s in");
    }
}

/// A shard whose every breaker is open reads not ready while its probe
/// answers, however long `open_for` keeps it quarantined, and no round asks it.
#[test]
fn a_writing_shard_with_every_breaker_open_is_not_ready_while_its_probe_answers() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at once");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "every breaker is open");
        holds_for(200, || !health.ready(), "quarantined").await;
        assert_eq!(writer.asked(0), 1, "asked only before the write");
        drop(rig.watched);
    });
}

/// The probe gauge of a sink's only shard clears at the first round after a
/// write, and reads 1 again once the shard is idle and its probe still fails.
#[test]
fn the_probe_gauge_clears_while_its_only_shard_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(failing("rig-0-0"), 1.0, "failed its first probe");
        rig.send(0);
        // Rounds run every 5 s while the shard reads not ready.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(failing("rig-0-0"), 0.0, "the shard writes");
        // The round after that comes 30 s later, with the shard idle.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(failing("rig-0-0"), 1.0, "idle, and still failing");
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A round clears the gauges of the shard that writes and keeps those of the
/// shard it asks.
#[test]
fn the_probe_gauge_clears_only_for_the_shard_that_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (1.0, 1.0));
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (0.0, 1.0));
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A probe that reports a replica of a shard the round does not ask leaves
/// its gauge at 0.
#[test]
fn a_report_for_a_shard_the_round_skips_moves_no_gauge() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, round| async move {
        for replica in ["rig-0-0", "rig-0-1"] {
            round.failed(0, replica, &SinkError::retryable("refused"));
        }
        round.failed(1, "rig-1-0", &SinkError::retryable("refused"));
        Err(SinkError::retryable("refused"))
    });
    let (recorder, failing) = probe_gauge();
    let body = async move {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (1.0, 1.0));
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!((failing("rig-0-0"), failing("rig-1-0")), (0.0, 1.0));
        drop(rig.watched);
    };
    metrics::with_local_recorder(&recorder, || paused(body));
}

/// A shard that writes reads ready while its probe fails, and no round asks
/// it.
#[test]
fn a_writing_shard_is_ready_while_its_probe_fails() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(!health.ready(), "uncovered");
        for _ in 0..20 {
            rig.send(0);
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert!(health.ready(), "{:?}", health.unready());
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(rig.writer.asked(0), 1, "asked only before the first write");
        drop(rig.watched);
    });
}

/// A sink whose probe and writes fail from the start stays not ready while
/// its breakers stay closed: a failed write never vouches for a shard.
#[test]
fn a_sink_down_at_start_stays_not_ready_through_failed_writes() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Fails);
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1_000, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        rig.send(0);
        holds_for(60, || !health.ready(), "failing").await;
        assert!(!rig.shards[0].asked(rig.shards[0].now()), "writing");
        drop(rig.watched);
    });
}

/// A write that succeeds while a round is under way outranks the round's
/// verdict, which carries the round's start.
#[test]
fn a_success_during_a_round_outranks_its_verdict() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.probes(Answer::Silent);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "a success vouches");
        // The replica fails at its 10 s bound, uncovering the shard as of 0 s.
        tokio::time::sleep(Duration::from_secs(9)).await;
        assert_eq!(writer.asked(0), 1);
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A shard's breakers opening reach `/readyz` while a check takes its whole
/// bound.
#[test]
fn a_shard_health_edge_reaches_readyz_during_a_check() {
    let health = unprobed_health();
    let failures = SinkFailures::new();
    let (metrics, _failing) = check_gauge("rig");
    let silent: super::SinkCheckFn = Box::new(|| Box::pin(std::future::pending()));
    let checks = vec![super::runtime::SinkCheckRun::new(
        SinkCheck {
            sink: "rig".into(),
            check: silent,
            metrics,
        },
        &health,
        &failures,
    )];
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            Some(writer.probe(1)),
            checks,
            &health,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(health.ready(), "covered");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the check still runs");
        drop(rig.watched);
    });
}

/// A round asks an idle shard and leaves a writing one alone.
#[test]
fn an_idle_shard_is_probed_and_a_writing_shard_is_not() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            rig.send(1);
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(writer.asked(0), 4, "rounds at 0, 30, 60 and 90 s");
        assert_eq!(writer.asked(1), 1, "asked only before the first write");
        assert!(health.ready());
        drop(rig.watched);
    });
}

/// A round with no idle shard does not call the probe.
#[test]
fn a_round_with_no_idle_shard_does_not_call_the_probe() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let probe = {
        let calls = Arc::clone(&calls);
        probe_by_round(move |_, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
    };
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            rig.send(0);
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "only the round at 0 s");
        drop(rig.watched);
    });
}

/// A sink with no probe reads not ready while a writing shard has every
/// breaker open.
#[test]
fn a_sink_with_no_probe_is_not_ready_while_a_writing_shard_is_quarantined() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(60), 0),
            None,
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "no write yet");
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        holds_for(200, || !health.ready(), "quarantined").await;
        drop(rig.watched);
    });
}

/// A shard of a sink with no probe reads ready again once it has written
/// nothing for 30 s, whatever its breakers were left at.
#[test]
fn an_idle_shard_of_a_sink_with_no_probe_reads_ready_again() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(600), 1),
            None,
            Vec::new(),
            &health,
        );
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "its breaker opened");
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(!health.ready(), "written 29 s ago");
        // Not ready keeps the 5 s pace, so a round asks it by 35 s.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A pipeline whose sink has no probe reads connected from the start.
#[test]
fn a_pipeline_with_no_probe_starts_connected() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            None,
            Vec::new(),
            &health,
        );
        tokio::task::yield_now().await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// The sinks read not ready until their first round covers them.
#[test]
fn the_sinks_wait_for_the_first_round_at_start() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, _| async {
        tokio::time::sleep(Duration::from_millis(5)).await;
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(health.unready(), ["awaiting sink connection"]);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(health.ready(), "{:?}", health.unready());
        drop(rig.watched);
    });
}

/// A pool whose writes never return drains by its deadline while the
/// readiness task and the probe run.
#[test]
fn a_sink_whose_writes_hang_shuts_down_by_its_deadline_with_readiness_running() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Silent);
    paused(async {
        let mut rig = rig(
            &writer,
            2,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        rig.send(0);
        rig.send(1);
        tokio::time::sleep(Duration::from_secs(45)).await;
        let pool = rig.pool.take().expect("the pool");
        drop(rig.queues);
        let started = IoStopwatch::start(&IoSystemClock);
        let report = tokio::time::timeout(HANG, pool.drain(Duration::from_secs(5)))
            .await
            .expect("the drain ends");
        assert_eq!(report.abandoned, 2);
        // The deadline, and under the pool's 1 s backstop past it.
        assert!(
            started.elapsed(&IoSystemClock) < Duration::from_secs(6),
            "{:?}",
            started.elapsed(&IoSystemClock)
        );
        assert!(!rig.watched.probe.is_finished());
        drop(rig.watched);
    });
}

/// A shard whose writes stop returning, with its breakers closed, is asked
/// once its last write is 30 s old, and reads not ready when its replica
/// does not answer.
#[test]
fn a_shard_whose_writes_hang_reads_not_ready_once_its_replicas_stop_answering() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        writer.writes(Answer::Silent);
        writer.probes(Answer::Silent);
        rig.send(0);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(health.ready(), "written 20 s ago");
        // Rounds at 30 s (written under 30 s ago) and 60 s, whose replica
        // fails at its 10 s bound.
        tokio::time::sleep(Duration::from_secs(51)).await;
        assert!(!health.ready(), "the round at 60 s asked it");
        drop(rig.watched);
    });
}

/// A probe's verdict for a shard its round does not ask is dropped, so a
/// probe that covers every shard cannot make a quarantined, holding shard
/// ready.
#[test]
fn a_verdict_for_an_unasked_shard_is_dropped() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    let probe = probe_by_round(|_, round| async move {
        round.covered(0);
        round.covered(1);
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        holds_for(120, || !rig.shards[0].ready(), "quarantined").await;
        assert!(rig.shards[1].ready(), "idle and covered");
        assert!(!health.ready());
        drop(rig.watched);
    });
}

/// A decision for a shard past the sink's last is ignored.
#[test]
fn a_shard_out_of_range_is_ignored() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|_, round| async move {
        round.uncovered(1);
        round.uncovered(usize::MAX);
        round.covered(0);
        Ok(())
    });
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "{:?}", health.unready());
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(!rig.watched.probe.is_finished());
        drop(rig.watched);
    });
}

/// A round follows the 5 s pace while a shard reads not ready by its
/// breakers, though every replica it asks answers.
#[test]
fn a_shard_not_ready_by_its_breakers_keeps_the_5_second_pace() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            Some(writer.probe(2)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        rig.send(0);
        // The round at 0 s covered both shards, so the next is at 30 s.
        tokio::time::sleep(Duration::from_secs(31)).await;
        let before = writer.asked(1);
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(writer.asked(1) - before, 6, "a round every 5 s");
        assert_eq!(writer.asked(0), 1);
        drop(rig.watched);
    });
}

/// A shard that went idle on open breakers and was covered by a round reads
/// not ready as soon as its next batch waits on those breakers.
#[test]
fn a_batch_parked_on_open_breakers_after_an_idle_cover_reads_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(300), 1),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at start");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the breaker opened");
        assert!(!rig.shards[0].holding().load(Ordering::SeqCst), "abandoned");
        tokio::time::sleep(Duration::from_secs(70)).await;
        assert!(health.ready(), "idle, and a round covered it");
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(rig.shards[0].holding().load(Ordering::SeqCst), "parked");
        holds_for(200, || !health.ready(), "parked on open breakers").await;
        drop(rig.watched);
    });
}

/// A shard that went idle on open breakers and was covered by a round reads
/// not ready while its next batch's half-open trial write hangs.
#[test]
fn a_hanging_half_open_write_after_an_idle_cover_reads_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    paused(async {
        let rig = rig(
            &writer,
            1,
            rig_config(1, Duration::from_secs(40), 1),
            Some(writer.probe(1)),
            Vec::new(),
            &health,
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(health.ready(), "covered at start");
        writer.writes(Answer::Fails);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "the breaker opened");
        tokio::time::sleep(Duration::from_secs(70)).await;
        assert!(health.ready(), "idle, and a round covered it");
        writer.writes(Answer::Silent);
        writer.probes(Answer::Silent);
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(rig.shards[0].holding().load(Ordering::SeqCst), "writing");
        holds_for(300, || !health.ready(), "a half-open write that hangs").await;
        drop(rig.watched);
    });
}

/// In a sink with no probe, a round that asks an idle shard gives no verdict
/// to a quarantined shard that holds a batch.
#[test]
fn an_idle_shard_does_not_vouch_for_a_held_quarantined_one() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    writer.writes(Answer::Fails);
    paused(async {
        let rig = rig(
            &writer,
            2,
            rig_config(1, Duration::from_secs(600), 0),
            None,
            Vec::new(),
            &health,
        );
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!health.ready(), "shard 0's breaker opened");
        // Every round asks shard 1, which never writes. Shard 0 holds its
        // batch behind an open breaker, so no round asks it.
        holds_for(120, || !health.ready(), "shard 0 is still quarantined").await;
        drop(rig.watched);
    });
}

/// Once the probe task stops on a panic, a later readiness edge leaves the
/// sinks not ready.
#[test]
fn a_breaker_edge_after_a_probe_panic_leaves_the_sinks_not_ready() {
    let health = unprobed_health();
    let writer = RigWriter::default();
    let probe = probe_by_round(|n, _| async move {
        assert_eq!(n, 1, "the probe panics");
        Err(SinkError::retryable("down"))
    });
    paused(async {
        let mut rig = rig(
            &writer,
            1,
            rig_config(3, Duration::from_secs(5), 0),
            Some(probe),
            Vec::new(),
            &health,
        );
        let joined = tokio::time::timeout(Duration::from_secs(60), &mut rig.watched.probe)
            .await
            .expect("the probe task ends at its second round");
        assert!(joined.unwrap_err().is_panic());
        rig.send(0);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(rig.shards[0].ready(), "the write vouches for the shard");
        assert!(!health.ready(), "the probe stopped");
        drop(rig.watched);
    });
}
