//! Behavioral tests for the sink worker pool, driven through a scriptable
//! fake writer.

#![expect(
    clippy::disallowed_methods,
    reason = "a test task ends when the test's runtime drops"
)]

use super::*;
use crate::backpressure::InflightBudget;
use crate::checkpoint::{AckMsg, AckRef, AckStatus};
use crate::clock::tokio::{Clock as _, SystemClock, TestClock};
use crate::error::ErrorClass;
use crate::hash::FastMap;
use crate::metrics::{ComponentLabels, E2eBasis, SinkShardMetrics, names};
use crate::record::NO_EVENT_TIME_MS;
use bytes::Bytes;
use bytesize::ByteSize;
use spate_test::{HANG, ReplicaTag, wait_until, wait_until_async};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, watch};

#[derive(Clone, Debug)]
enum Outcome {
    Write(Duration),
    Fail(ErrorClass, Duration),
    Hang,
    /// Panic the write task after holding the write open for this long,
    /// simulating a writer bug. The delay lets a test park another batch
    /// behind the panicking one before it dies.
    ///
    /// Panics inside `write_batch` holding no lock, so it does **not** poison
    /// the breaker mutex. `ProbeGuard::drop`'s poison tolerance stays
    /// uncovered by this.
    Panic(Duration),
    /// Block the runtime thread outright until [`FakeWriter::release_blocked`],
    /// so an abort cannot land until it returns (simulates a writer doing
    /// synchronous work between awaits).
    BlockThread,
}

#[derive(Clone, Debug)]
struct WriteAttempt {
    replica: usize,
    token: String,
    rows: u64,
    /// `SealedBatch::bytes`.
    bytes: u64,
    /// The batch's frames, sharing the attempt's allocations, so a test can
    /// tell a resent frame from a copy of it.
    frames: Vec<Bytes>,
    /// When the attempt started: on the writer's injected clock when one is
    /// set, otherwise on the (usually paused) tokio clock. Lets a test assert
    /// *when* a parked batch resumed, which is the only way to tell a wake
    /// driven by an event from one driven by a timer.
    ///
    /// Explicitly tokio's `Instant`, not the `std` one this module inherits
    /// from `sink`. Only tokio's tracks `start_paused` time; the `std` one
    /// silently records wall-clock and makes every such assertion vacuous.
    at: tokio::time::Instant,
}

#[derive(Debug)]
struct FakeWriter {
    script: Mutex<FastMap<(usize, usize), std::collections::VecDeque<Outcome>>>,
    global_default: Mutex<Outcome>,
    log: Mutex<Vec<WriteAttempt>>,
    concurrent: AtomicUsize,
    max_concurrent: AtomicUsize,
    /// Ends an `Outcome::BlockThread`.
    release: AtomicBool,
    /// Stamps `WriteAttempt::at` and runs the scripted delays, when set.
    clock: Mutex<Option<Arc<TestClock>>>,
}

impl FakeWriter {
    fn new() -> Arc<Self> {
        Arc::new(FakeWriter {
            script: Mutex::new(FastMap::default()),
            global_default: Mutex::new(Outcome::Write(Duration::ZERO)),
            log: Mutex::new(Vec::new()),
            concurrent: AtomicUsize::new(0),
            max_concurrent: AtomicUsize::new(0),
            release: AtomicBool::new(false),
            clock: Mutex::new(None),
        })
    }

    /// The writer's clock, if one is set.
    fn clock(&self) -> Option<Arc<TestClock>> {
        self.clock.lock().unwrap().clone()
    }

    /// Wait `delay` on the writer's clock, or on tokio's when none is set.
    async fn pause(&self, delay: Duration) {
        match self.clock() {
            Some(clock) => clock.sleep_until(clock.now() + delay).await,
            None => tokio::time::sleep(delay).await,
        }
    }

    /// Let any in-progress [`Outcome::BlockThread`] return.
    fn release_blocked(&self) {
        self.release.store(true, Ordering::SeqCst);
    }

    fn enqueue_for(
        &self,
        shard: usize,
        replica: usize,
        outcomes: impl IntoIterator<Item = Outcome>,
    ) {
        self.script
            .lock()
            .unwrap()
            .entry((shard, replica))
            .or_default()
            .extend(outcomes);
    }

    fn set_default(&self, outcome: Outcome) {
        *self.global_default.lock().unwrap() = outcome;
    }

    fn writes(&self) -> Vec<WriteAttempt> {
        self.log.lock().unwrap().clone()
    }
}

impl ShardWriter for FakeWriter {
    type Endpoint = ReplicaTag;

    async fn write_batch(&self, ep: &ReplicaTag, batch: &SealedBatch) -> Result<(), SinkError> {
        let outcome = {
            let mut script = self.script.lock().unwrap();
            script
                .get_mut(&(ep.shard, ep.replica))
                .and_then(std::collections::VecDeque::pop_front)
                .unwrap_or_else(|| self.global_default.lock().unwrap().clone())
        };
        self.log.lock().unwrap().push(WriteAttempt {
            replica: ep.replica,
            token: batch.dedup_token.clone(),
            rows: batch.rows,
            bytes: batch.bytes,
            frames: batch.frames.clone(),
            at: self
                .clock()
                .map_or_else(tokio::time::Instant::now, |c| c.now()),
        });
        let now = self.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent.fetch_max(now, Ordering::SeqCst);
        let result = match outcome {
            Outcome::Write(delay) => {
                self.pause(delay).await;
                Ok(())
            }
            Outcome::Fail(class, delay) => {
                self.pause(delay).await;
                Err(SinkError::from_class(class, "scripted failure").with_source(ScriptedCause))
            }
            Outcome::Hang => {
                // Held "concurrent" on purpose; aborted at drain deadline.
                std::future::pending::<()>().await;
                unreachable!()
            }
            Outcome::BlockThread => {
                // A blocking loop rather than an await. The task never reaches
                // a yield point, so `abort` cannot land on it.
                while !self.release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(())
            }
            Outcome::Panic(d) => {
                self.pause(d).await;
                panic!("scripted sink write panic")
            }
        };
        self.concurrent.fetch_sub(1, Ordering::SeqCst);
        result
    }
}

/// The client error a scripted write failure carries as its source.
#[derive(Debug, thiserror::Error)]
#[error("scripted cause")]
struct ScriptedCause;

struct Fixture {
    writer: Arc<FakeWriter>,
    queues: ShardQueues,
    pool: SinkPool,
    budget: Arc<InflightBudget>,
    /// The register the pool records each abandoned batch's reason in.
    failures: SinkFailures,
}

fn fixture(shards: usize, replicas: usize, cfg: SinkPoolConfig, queue_cap: usize) -> Fixture {
    fixture_with(None, shards, replicas, cfg, queue_cap)
}

/// [`fixture`], with the pool's deadlines and the writer's delays on `clock`.
fn fixture_on(
    clock: &Arc<TestClock>,
    shards: usize,
    replicas: usize,
    cfg: SinkPoolConfig,
    queue_cap: usize,
) -> Fixture {
    fixture_with(Some(Arc::clone(clock)), shards, replicas, cfg, queue_cap)
}

fn fixture_with(
    clock: Option<Arc<TestClock>>,
    shards: usize,
    replicas: usize,
    cfg: SinkPoolConfig,
    queue_cap: usize,
) -> Fixture {
    fixture_with_basis(clock, shards, replicas, cfg, queue_cap, E2eBasis::Ingest)
}

fn fixture_with_basis(
    clock: Option<Arc<TestClock>>,
    shards: usize,
    replicas: usize,
    cfg: SinkPoolConfig,
    queue_cap: usize,
    basis: E2eBasis,
) -> Fixture {
    let writer = FakeWriter::new();
    writer.clock.lock().unwrap().clone_from(&clock);
    let (mut queues, receivers) = shard_queues(shards, queue_cap);
    let budget = Arc::new(InflightBudget::new());
    // A distinct component per fixture. The shard gauges are owned by one live
    // handle set per series (`metrics::ownership`), and under `cargo test`
    // these fixtures are alive concurrently in one process. Sharing a label
    // set would make all but the first a shadow that publishes no gauge.
    let labels = ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("sink"),
        "fake",
    );
    queues.attach_metrics(&labels).expect("free queue series");
    let endpoints: Vec<Vec<ReplicaTag>> = (0..shards)
        .map(|s| {
            (0..replicas)
                .map(|r| ReplicaTag {
                    shard: s,
                    replica: r,
                })
                .collect()
        })
        .collect();
    let replica_names: Vec<String> = (0..replicas).map(|r| format!("r{r}")).collect();
    let replica_labels = default_replica_labels("fake", &endpoints);
    let metrics: Vec<SinkShardMetrics> = (0..shards)
        .map(|s| {
            SinkShardMetrics::new(&labels, u32::try_from(s).unwrap(), &replica_names, basis)
                .with_queue(queues.metrics(), s)
        })
        .collect();
    let runtime = tokio::runtime::Handle::current();
    let failures = SinkFailures::new();
    let pool = match clock {
        Some(clock) => SinkPool::spawn_on_clock(
            Arc::clone(&writer),
            endpoints,
            receivers,
            cfg,
            Arc::clone(&budget),
            metrics,
            "pipe",
            "test",
            replica_labels,
            failures.clone(),
            ShardWatch::default(),
            &runtime,
            clock,
        ),
        // `spawn`, which runs on `SystemClock`.
        None => SinkPool::spawn(
            Arc::clone(&writer),
            endpoints,
            receivers,
            cfg,
            Arc::clone(&budget),
            metrics,
            "pipe",
            "test",
            replica_labels,
            failures.clone(),
            ShardWatch::default(),
            &runtime,
        ),
    };
    Fixture {
        writer,
        queues,
        pool,
        budget,
        failures,
    }
}

/// A chunk of `rows` rows, `bytes_per_row * rows` bytes, carrying `ack`.
fn chunk(rows: u32, bytes_per_row: usize, ack: &AckRef) -> EncodedChunk {
    let len = bytes_per_row * rows as usize;
    EncodedChunk {
        rows,
        ..coded_chunk(len, len, ack)
    }
}

/// A one-row chunk whose encoder wrote `raw_len` bytes and whose codec shipped
/// a `frame_len`-byte frame, carrying `ack`.
fn coded_chunk(raw_len: usize, frame_len: usize, ack: &AckRef) -> EncodedChunk {
    EncodedChunk {
        oldest_ingest: std::time::Instant::now(),
        oldest_event_ms: 0,
        frame: Bytes::from(vec![0u8; frame_len]),
        raw_len,
        rows: 1,
        acks: vec![ack.clone()].into(),
    }
}

fn small_batches() -> SinkPoolConfig {
    SinkPoolConfig {
        batch: BatchSection {
            max_rows: 1,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(3600),
        },
        retry: RetrySection {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(4),
            multiplier: 2.0,
            jitter: 0.0,
            max_attempts: 0,
        },
        ..SinkPoolConfig::default()
    }
}

#[tokio::test]
async fn chunks_from_many_senders_merge_into_one_big_batch() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: 200,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 64);
    let (ack, _rx) = AckRef::test_pair();

    // Two concurrent senders, 10 chunks of 10 rows each.
    let q1 = f.queues.clone();
    let q2 = f.queues.clone();
    let a1 = ack.clone();
    let a2 = ack.clone();
    let s1 = tokio::spawn(async move {
        for _ in 0..10 {
            q1.try_send(0, chunk(10, 1, &a1)).unwrap();
            tokio::task::yield_now().await;
        }
    });
    let s2 = tokio::spawn(async move {
        for _ in 0..10 {
            q2.try_send(0, chunk(10, 1, &a2)).unwrap();
            tokio::task::yield_now().await;
        }
    });
    s1.await.unwrap();
    s2.await.unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(HANG).await;

    let calls = f.writer.writes();
    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 0
        }
    );
    assert_eq!(calls.len(), 1, "20 chunks merged into one batch");
    assert_eq!(calls[0].rows, 200, "batch spans both senders' chunks");
}

#[tokio::test(start_paused = true)]
async fn linger_seals_a_partial_batch() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(1),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 16);
    let (ack, ack_rx) = AckRef::test_pair();
    for _ in 0..3 {
        f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    }
    drop(ack);

    tokio::time::sleep(Duration::from_millis(1100)).await;
    let calls = f.writer.writes();
    assert_eq!(calls.len(), 1, "linger sealed without hitting thresholds");
    assert_eq!(calls[0].rows, 3);
    assert_eq!(
        ack_rx.try_recv().unwrap().status,
        AckStatus::Delivered,
        "acks resolve on write success"
    );

    drop(f.queues);
    f.pool.drain(Duration::from_secs(1)).await;
}

#[tokio::test]
async fn byte_threshold_seals_independently_of_rows() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(1024),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 16);
    let (ack, _rx) = AckRef::test_pair();
    // Each chunk is 2 KiB > max_bytes: every chunk seals its own batch.
    for _ in 0..3 {
        f.queues.try_send(0, chunk(2, 1024, &ack)).unwrap();
    }
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(HANG).await;
    assert_eq!(report.flushed, 3);
    assert_eq!(f.writer.writes().len(), 3);
}

/// `batch.max_bytes` compares the chunks' pre-codec lengths, so ten-byte
/// frames that stand for 100 bytes each seal a 300-byte batch every third
/// chunk.
#[tokio::test]
async fn max_bytes_counts_raw_bytes() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(300),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 16);
    let (ack, _rx) = AckRef::test_pair();
    for _ in 0..6 {
        f.queues.try_send(0, coded_chunk(100, 10, &ack)).unwrap();
    }
    drop(ack);
    drop(f.queues);
    f.pool.drain(HANG).await;

    let sealed: Vec<(u64, u64)> = f
        .writer
        .writes()
        .iter()
        .map(|c| (c.rows, c.bytes))
        .collect();
    assert_eq!(
        sealed,
        vec![(3, 300), (3, 300)],
        "each batch seals on max_bytes at three 100-byte chunks"
    );
}

/// A written batch returns to the budget what the handoff added for its
/// chunks: their pre-codec lengths.
#[tokio::test]
async fn settle_releases_what_the_handoff_budgeted() {
    let f = fixture(1, 1, small_batches(), 16);
    let (ack, _rx) = AckRef::test_pair();
    for _ in 0..3 {
        f.budget.add(100);
        f.queues.try_send(0, coded_chunk(100, 10, &ack)).unwrap();
    }
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(HANG).await;
    assert_eq!(report.flushed, 3);
    assert_eq!(f.budget.usage(), 0, "every budgeted byte released");
}

/// A retry writes the batch's sealed frames again: the same bytes, in the same
/// allocations, under the same token.
#[tokio::test(start_paused = true)]
async fn retries_resend_the_sealed_frames_unchanged() {
    let f = fixture(1, 2, small_batches(), 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);
    let (ack, _rx) = AckRef::test_pair();
    f.queues.try_send(0, coded_chunk(100, 10, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    f.pool.drain(Duration::from_secs(30)).await;

    let calls = f.writer.writes();
    assert_eq!(calls.len(), 2, "one failed attempt, one retry");
    let (first, retry) = (&calls[0], &calls[1]);
    assert_eq!(first.token, retry.token);
    assert_eq!(first.frames, retry.frames);
    let ptrs = |c: &WriteAttempt| c.frames.iter().map(|f| f.as_ptr()).collect::<Vec<_>>();
    assert_eq!(
        ptrs(first),
        ptrs(retry),
        "the retry sends the sealed allocations"
    );
}

#[tokio::test(start_paused = true)]
async fn failover_rotates_replicas_and_reuses_the_dedup_token() {
    let f = fixture(1, 3, small_batches(), 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);
    f.writer
        .enqueue_for(0, 1, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(30)).await;

    let calls = f.writer.writes();
    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 0
        }
    );
    assert_eq!(calls.len(), 3);
    assert_eq!(
        (calls[0].replica, calls[1].replica, calls[2].replica),
        (0, 1, 2),
        "rotation advances on failure"
    );
    assert!(
        calls.iter().all(|c| c.token == calls[0].token),
        "retries reuse the sealed batch's token"
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

#[tokio::test(start_paused = true)]
async fn open_breakers_are_skipped_by_later_batches() {
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = Duration::from_secs(60);
    let f = fixture(1, 2, cfg, 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);

    let (ack, _rx) = AckRef::test_pair();
    // Batch 1 fails on replica 0 (opens its breaker), succeeds on 1.
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Batch 2 must go straight to replica 1.
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    f.pool.drain(Duration::from_secs(5)).await;

    let calls = f.writer.writes();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].replica, 1, "open breaker skipped");
    assert_ne!(calls[1].token, calls[2].token, "distinct batches");
}

#[tokio::test(start_paused = true)]
async fn single_replica_recovers_through_half_open_probe() {
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = Duration::from_secs(5);
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(30)).await;

    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 0
        }
    );
    let calls = f.writer.writes();
    assert_eq!(
        calls.len(),
        2,
        "one failure, one half-open probe after open_for"
    );
    assert_eq!(calls[0].token, calls[1].token);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

#[tokio::test(start_paused = true)]
async fn inflight_cap_bounds_concurrent_writes() {
    let mut cfg = small_batches();
    cfg.inflight.max_per_shard = 2;
    let f = fixture(1, 1, cfg, 64);
    f.writer
        .set_default(Outcome::Write(Duration::from_millis(100)));

    let (ack, _rx) = AckRef::test_pair();
    for _ in 0..6 {
        f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    }
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(30)).await;

    assert_eq!(report.flushed, 6);
    assert!(
        f.writer.max_concurrent.load(Ordering::SeqCst) <= 2,
        "at most inflight.max_per_shard writes ran concurrently, saw {}",
        f.writer.max_concurrent.load(Ordering::SeqCst)
    );
}

#[tokio::test(start_paused = true)]
async fn exhausted_attempts_abandon_and_fail_acks() {
    let mut cfg = small_batches();
    cfg.retry.max_attempts = 3;
    let f = fixture(1, 2, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(30)).await;

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(f.writer.writes().len(), 3, "exactly max_attempts writes");
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(
        f.failures.describe().as_deref(),
        Some(
            "sink `test` abandoned a batch: sink error (Retryable): scripted failure: \
             scripted cause"
        )
    );
}

#[tokio::test(start_paused = true)]
async fn fatal_errors_abandon_without_retry() {
    let f = fixture(1, 2, small_batches(), 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Fatal, Duration::ZERO)]);

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(5)).await;

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(f.writer.writes().len(), 1, "no rotation on fatal errors");
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// A record-level write error abandons the batch on its first attempt, as a
/// fatal one does: only a retryable error is retried.
#[tokio::test(start_paused = true)]
async fn record_level_errors_abandon_without_retry() {
    let f = fixture(1, 2, small_batches(), 16);
    f.writer.enqueue_for(
        0,
        0,
        [Outcome::Fail(ErrorClass::RecordLevel, Duration::ZERO)],
    );

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(5)).await;

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(
        f.writer.writes().len(),
        1,
        "no retry on record-level errors"
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// A refused sink abandons each batch with the refusal's reason and calls
/// `write_batch` for none, so no replica takes an error or trips a breaker
/// for it.
#[test]
fn a_refused_sink_abandons_each_batch_without_a_write() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let fx = fixture(1, 2, small_batches(), 16);
            fx.failures.refuse("test", "the remote changed");
            let (ack, ack_rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;

            assert_eq!(
                report,
                DrainReport {
                    flushed: 0,
                    abandoned: 2
                }
            );
            assert!(
                fx.writer.writes().is_empty(),
                "a refused sink writes nothing"
            );
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
            assert_eq!(
                fx.failures.describe().as_deref(),
                Some("sink `test` abandoned a batch: the remote changed")
            );
        });
    });
    let rendered = handle.render();
    for replica in ["r0", "r1"] {
        assert_eq!(
            sample_value(
                &rendered,
                "spate_sink_replica_errors_total",
                &[("replica", replica)]
            ),
            0.0,
            "replica {replica} took no error for the refusal"
        );
    }
    assert_eq!(
        sample_value(&rendered, "spate_sink_shard_healthy", &[("shard", "0")]),
        1.0,
        "every breaker stays closed"
    );
    assert_eq!(
        sample_value(
            &rendered,
            "spate_sink_abandoned_batches_total",
            &[("shard", "0")]
        ),
        2.0
    );
}

/// A batch already retrying when its sink is refused makes no further
/// attempt: the refusal is read before each attempt, not once per batch.
#[tokio::test(start_paused = true)]
async fn a_batch_in_backoff_when_its_sink_is_refused_writes_no_more() {
    let mut cfg = small_batches();
    cfg.retry.initial = Duration::from_secs(10);
    cfg.retry.max = Duration::from_secs(10);
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    // Paused time moves only by this wait's short sleeps, so the batch is
    // still in its 10 s backoff when the refusal lands.
    wait_until_async(Duration::from_secs(5), "the first attempt", async || {
        !f.writer.writes().is_empty()
    })
    .await;
    f.failures.refuse("test", "the remote changed");
    drop(f.queues);
    let report = f.pool.drain(Duration::from_secs(60)).await;

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(f.writer.writes().len(), 1, "no attempt after the refusal");
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

#[tokio::test(start_paused = true)]
async fn drain_flushes_partials_and_abandons_hung_writes() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(2, 1, cfg, 16);
    f.writer.enqueue_for(1, 0, [Outcome::Hang]);

    let (ok_ack, ok_rx) = AckRef::test_pair();
    let (hung_ack, hung_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(4, 8, &ok_ack)).unwrap();
    f.queues.try_send(1, chunk(4, 8, &hung_ack)).unwrap();
    f.budget.add(32);
    f.budget.add(32);
    drop(ok_ack);
    drop(hung_ack);
    drop(f.queues);

    let report = f.pool.drain(Duration::from_millis(200)).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 1
        }
    );
    assert_eq!(ok_rx.try_recv().unwrap().status, AckStatus::Delivered);
    assert_eq!(
        hung_rx.try_recv().unwrap().status,
        AckStatus::Failed,
        "aborted write fails its acks — never silently delivers"
    );
    assert_eq!(f.budget.usage(), 0, "budget released for both outcomes");
}

/// A panicking write task must abandon *its own* batch rather than the oldest
/// pending one. Two batches are in flight on one shard: the first (started
/// first) hangs briefly then succeeds; the second panics immediately. The
/// panicked batch's acks must resolve Failed and the healthy one Delivered.
#[tokio::test(start_paused = true)]
async fn write_task_panic_abandons_exactly_the_panicked_batch() {
    let mut cfg = small_batches();
    cfg.inflight.max_per_shard = 2;
    let f = fixture(1, 1, cfg, 16);
    // First write (seq 0) hangs 50ms then succeeds; second (seq 1) panics.
    f.writer.enqueue_for(
        0,
        0,
        [
            Outcome::Write(Duration::from_millis(50)),
            Outcome::Panic(Duration::ZERO),
        ],
    );

    let (ok_ack, ok_rx) = AckRef::test_pair();
    let (panic_ack, panic_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ok_ack)).unwrap();
    f.queues.try_send(0, chunk(1, 8, &panic_ack)).unwrap();
    drop(ok_ack);
    drop(panic_ack);
    drop(f.queues);

    let report = f.pool.drain(Duration::from_secs(5)).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 1
        }
    );
    assert_eq!(
        ok_rx.try_recv().unwrap().status,
        AckStatus::Delivered,
        "the healthy batch must not be failed for another task's panic"
    );
    assert_eq!(
        panic_rx.try_recv().unwrap().status,
        AckStatus::Failed,
        "the panicked batch's acks must resolve Failed, not leak"
    );
}

/// The drain deadline may be published *after* a worker has already parked
/// on a hung write in its drain phase (queues close when drivers drop their
/// chains, strictly before `SinkPool::drain` runs). The worker must still
/// observe the late deadline and abort.
#[tokio::test(start_paused = true)]
async fn drain_deadline_published_after_worker_parks_is_observed() {
    let f = fixture(1, 1, small_batches(), 16);
    f.writer.enqueue_for(0, 0, [Outcome::Hang]);

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    drop(ack);
    // Close intake and let the worker reach its drain phase and park on the
    // hung write with no deadline published yet.
    drop(f.queues);
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Only now is the deadline published, the ordering that wedges graceful
    // shutdown if the worker reads its deadline once per join.
    let report = f.pool.drain(Duration::from_millis(200)).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0, "budget released for the aborted write");
}

/// A `ShardQueues` clone leaked past shutdown (stashed outside the chain
/// factory) must not wedge `drain` forever. The published deadline breaks the
/// worker out of intake into the bounded drain, force-sealing and flushing the
/// partial batch on the way. An intake loop that exits only when the queue
/// closes never returns from this drain.
#[tokio::test(start_paused = true)]
async fn drain_with_a_leaked_sender_completes_within_the_deadline() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 16);

    let (ack, ack_rx) = AckRef::test_pair();
    // Below every seal threshold, so it sits in the accumulator until drain.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    drop(ack);
    tokio::time::sleep(Duration::from_millis(10)).await;

    // The clone is deliberately KEPT alive across the drain call.
    let leaked = f.queues.clone();
    drop(f.queues);
    let report = tokio::time::timeout(
        Duration::from_secs(30),
        f.pool.drain(Duration::from_millis(200)),
    )
    .await
    .expect("drain must complete despite the leaked sender");

    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 0
        },
        "the partial batch force-seals and flushes on the way out"
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
    assert_eq!(f.budget.usage(), 0);
    drop(leaked);
}

/// With every in-flight permit held by a hung write, the drain-phase
/// force-seal of a partial batch must not block on the semaphore. It parks the
/// sealed batch and lets the deadline loop abort everything. A force-seal that
/// awaited `acquire_owned()` here would wait forever and never reach the
/// deadline. Both the hung in-flight batch and the partial are abandoned.
#[tokio::test(start_paused = true)]
async fn drain_force_seal_does_not_block_on_a_held_permit() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer.enqueue_for(0, 0, [Outcome::Hang]);

    let (a_ack, a_rx) = AckRef::test_pair();
    let (b_ack, b_rx) = AckRef::test_pair();
    // Chunk A hits max_bytes → seals, grabs the only permit, and hangs.
    f.queues.try_send(0, chunk(4, 8, &a_ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // Chunk B stays partial in the accumulator (below max_bytes).
    f.queues.try_send(0, chunk(1, 8, &b_ack)).unwrap();
    f.budget.add(8);
    drop(a_ack);
    drop(b_ack);
    drop(f.queues);

    let report = f.pool.drain(Duration::from_millis(200)).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 2
        },
        "the hung batch and the force-sealed partial both abandon"
    );
    assert_eq!(a_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(b_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// The same hazard as the force-seal above, on the *intake* path.
/// Chunk B reaches `max_bytes` and so dispatches rather than sitting partial
/// in the accumulator. A `dispatch` that awaits `acquire_owned()` parks the
/// whole worker future outside both `select!`s, so the drain deadline is never
/// polled, `tasks.shutdown()` never runs, no permit is ever released, and
/// `drain` waits forever with `drain_timeout` having no effect.
#[tokio::test(start_paused = true)]
async fn a_held_permit_does_not_wedge_dispatch_at_shutdown() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer.set_default(Outcome::Hang);

    let (a_ack, a_rx) = AckRef::test_pair();
    let (b_ack, b_rx) = AckRef::test_pair();
    // A: seals on max_bytes, takes the only permit, hangs.
    f.queues.try_send(0, chunk(4, 8, &a_ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // B: also reaches max_bytes, so it dispatches with no permit free.
    f.queues.try_send(0, chunk(4, 8, &b_ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(a_ack);
    drop(b_ack);
    drop(f.queues);

    let report = tokio::time::timeout(
        Duration::from_secs(120),
        f.pool.drain(Duration::from_millis(200)),
    )
    .await
    .expect("drain must honor its deadline, not wait on the held permit");

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 2
        },
        "the hung batch and the one that never got a permit both abandon"
    );
    assert_eq!(a_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(b_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// Intake is gated off while a sealed batch waits for a permit, so the drain
/// can begin with the shard queue **closed but not empty**. Those chunks must
/// still be sealed and accounted. Dropped unsealed with the receiver, they
/// would fail their acknowledgments with no `abandoned` count, no log and no
/// `DrainReport` entry, losing work silently.
#[tokio::test(start_paused = true)]
async fn chunks_left_in_a_gated_queue_are_sealed_at_drain() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer.set_default(Outcome::Hang);

    let (ack, ack_rx) = AckRef::test_pair();
    // A: takes the only permit and hangs.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // B: seals with no permit free, so it parks in `waiting`, which gates
    // intake off from here on.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // C and D therefore sit unread in the queue across the whole drain.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(ack);
    drop(f.queues);

    let report = tokio::time::timeout(
        Duration::from_secs(120),
        f.pool.drain(Duration::from_millis(200)),
    )
    .await
    .expect("drain must return");

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 4
        },
        "every chunk handed over must be accounted, including the two the \
         gated intake never read"
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// One sealed batch with no permit free counts the shard on the budget, and
/// launching it takes the count back.
#[tokio::test(start_paused = true)]
async fn a_batch_waiting_for_a_permit_counts_its_shard_as_gated() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Write(Duration::from_secs(10))]);

    let (ack, ack_rx) = AckRef::test_pair();
    // A: seals on max_bytes and holds the only permit for 10 s.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        f.budget.gated_shards(),
        0,
        "a write in flight, none waiting"
    );
    // B: seals with no permit free and waits.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(f.budget.gated_shards(), 1, "B waits for a permit");
    // A returns and B launches.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(f.writer.writes().len(), 2, "B launched");
    assert_eq!(f.budget.gated_shards(), 0, "nothing waits once B launched");
    drop(ack);
    drop(f.queues);

    let report = f.pool.drain(Duration::from_secs(1)).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 2,
            abandoned: 0
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// Writes in flight with permits to spare leave the shard uncounted.
#[tokio::test(start_paused = true)]
async fn writes_with_permits_to_spare_leave_the_shard_ungated() {
    let mut cfg = small_batches();
    cfg.inflight.max_per_shard = 4;
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Write(Duration::from_secs(10)));

    let (ack, _ack_rx) = AckRef::test_pair();
    for sent in 1..=3 {
        f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
        f.budget.add(8);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(f.writer.writes().len(), sent, "each batch launches");
        assert_eq!(f.budget.gated_shards(), 0, "{sent} writes, 4 permits");
    }
    drop(ack);
    drop(f.queues);
    let _ = f.pool.drain(Duration::from_secs(60)).await;
}

/// Leaving intake for the drain takes the shard out of the count while the
/// worker is still alive, so a rejection during the drain is not read as sink
/// pressure.
#[tokio::test(start_paused = true)]
async fn the_drain_takes_a_gated_shard_out_of_the_count() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer.set_default(Outcome::Hang);

    let (ack, _ack_rx) = AckRef::test_pair();
    // A takes the only permit and hangs; B waits for it.
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(f.budget.gated_shards(), 1);
    drop(ack);
    drop(f.queues);

    // The deadline breaks the worker out of intake, and the hung write holds
    // it in the drain phase until the deadline passes.
    let budget = Arc::clone(&f.budget);
    let drain = tokio::spawn(f.pool.drain(Duration::from_secs(60)));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!drain.is_finished(), "the worker is still draining");
    assert_eq!(budget.gated_shards(), 0, "draining, so not gated");

    let report = drain.await.expect("drain");
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 2
        }
    );
}

/// A worker dropped while gated, here by tearing its runtime down, takes its
/// shard out of the count.
#[test]
fn a_worker_dropped_while_gated_leaves_the_shard_ungated() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let (ack, _ack_rx) = AckRef::test_pair();
    let fx = rt.block_on(async {
        let mut cfg = small_batches();
        cfg.inflight.max_per_shard = 1;
        let fx = fixture(1, 1, cfg, 8);
        fx.writer.set_default(Outcome::Hang);
        fx.queues.try_send(0, chunk(1, 8, &ack)).expect("send");
        fx.queues.try_send(0, chunk(1, 8, &ack)).expect("send");
        wait_until(spate_test::HANG, "the shard is gated", || {
            fx.budget.gated_shards() == 1
        });
        fx
    });
    // Dropping the runtime drops the worker's future where it stands, in the
    // intake loop.
    drop(rt);
    assert_eq!(fx.budget.gated_shards(), 0);
    drop(ack);
}

/// A sink outage reaches the wedge in
/// `a_held_permit_does_not_wedge_dispatch_at_shutdown` without a hung write.
/// The default `retry.max_attempts` is 0 (unbounded), so every write task
/// retries for the length of the outage and holds its permit. A `dispatch`
/// that awaited `acquire_owned()` would then wedge shutdown on the default
/// configuration.
#[tokio::test(start_paused = true)]
async fn a_down_sink_retrying_forever_does_not_wedge_dispatch_at_shutdown() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_secs(3600),
        },
        // Retry policy left at its default of unbounded attempts.
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    assert_eq!(
        cfg.retry.max_attempts, 0,
        "the default is what is under test"
    );
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    f.queues.try_send(0, chunk(4, 8, &ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(ack);
    drop(f.queues);

    let report = tokio::time::timeout(
        Duration::from_secs(120),
        f.pool.drain(Duration::from_millis(200)),
    )
    .await
    .expect("drain must honor its deadline against an endlessly retrying sink");

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 2
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// The third way into `dispatch`, the linger timer rather than a size
/// threshold. Same wedge, same fix; the sealed batch parks instead of
/// blocking.
#[tokio::test(start_paused = true)]
async fn a_held_permit_does_not_wedge_the_linger_dispatch() {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(32),
            linger: Duration::from_millis(50),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer.set_default(Outcome::Hang);

    let (a_ack, a_rx) = AckRef::test_pair();
    let (b_ack, b_rx) = AckRef::test_pair();
    // A: seals on max_bytes, takes the only permit, hangs.
    f.queues.try_send(0, chunk(4, 8, &a_ack)).unwrap();
    f.budget.add(32);
    tokio::time::sleep(Duration::from_millis(10)).await;
    // B: stays under max_bytes, so only the linger timer can seal it.
    f.queues.try_send(0, chunk(1, 8, &b_ack)).unwrap();
    f.budget.add(8);
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(a_ack);
    drop(b_ack);
    drop(f.queues);

    let report = tokio::time::timeout(
        Duration::from_secs(120),
        f.pool.drain(Duration::from_millis(200)),
    )
    .await
    .expect("a linger-sealed batch must not block the worker on the semaphore");

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 2
        }
    );
    assert_eq!(a_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(b_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// The general property the three tests above are instances of: whatever the
/// sink is doing and however the in-flight window is saturated, `drain`
/// returns and every reservation is released. Asserted over a matrix rather
/// than a single scenario, so the next unbounded await on this path is caught
/// as a class.
#[tokio::test(start_paused = true)]
async fn drain_returns_under_any_permit_pressure() {
    let deadline = Duration::from_millis(200);
    for permits in [1usize, 2] {
        for shards in [1usize, 2] {
            for outcome in [
                Outcome::Hang,
                Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                Outcome::Write(Duration::from_secs(60)),
            ] {
                let mut cfg = SinkPoolConfig {
                    batch: BatchSection {
                        max_rows: u64::MAX,
                        max_bytes: ByteSize::b(32),
                        linger: Duration::from_secs(3600),
                    },
                    ..SinkPoolConfig::default()
                };
                cfg.inflight.max_per_shard = permits;
                let f = fixture(shards, 1, cfg, 64);
                f.writer.set_default(outcome.clone());

                let (ack, _rx) = AckRef::test_pair();
                for s in 0..shards {
                    // Saturate every permit, then one more sealing batch with
                    // nowhere to go, then a partial for the drain force-seal.
                    for _ in 0..=permits {
                        f.queues.try_send(s, chunk(4, 8, &ack)).unwrap();
                        f.budget.add(32);
                    }
                    f.queues.try_send(s, chunk(1, 8, &ack)).unwrap();
                    f.budget.add(8);
                }
                drop(ack);
                tokio::time::sleep(Duration::from_millis(10)).await;
                drop(f.queues);

                let case = format!("permits={permits} shards={shards} outcome={outcome:?}");
                tokio::time::timeout(deadline + Duration::from_secs(60), f.pool.drain(deadline))
                    .await
                    .unwrap_or_else(|_| panic!("drain never returned: {case}"));
                assert_eq!(f.budget.usage(), 0, "reservations leaked: {case}");
            }
        }
    }
}

/// A write that blocks its runtime thread cannot be aborted; `abort` only
/// lands at a yield point. The drain sweep bounds that wait on the pool's clock
/// rather than inheriting it, so the worker abandons the batch itself at its
/// grace, before the pool's backstop, and still returns its own report.
///
/// A multi-threaded runtime, since the worker needs a thread of its own while
/// the write task holds one; the injected clock stands in for paused time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unabortable_write_does_not_hold_the_worker_past_its_grace() {
    let clock = TestClock::frozen();
    let f = one_blocked_write(&clock);

    let t0 = clock.now();
    let deadline = Duration::from_millis(100);
    let drain = tokio::spawn(f.pool.drain(deadline));
    wait_until(HANG, "the worker arms its deadline", || {
        clock.has_slept_until(t0 + deadline)
    });
    clock.advance(deadline);
    // The sweep's grace timer; the pool's backstop sits a second past the
    // deadline, so the worker's grace must come due first.
    wait_until(HANG, "the sweep arms its grace", || {
        clock.has_slept_until(t0 + deadline + worker::ABORT_GRACE)
    });
    clock.advance(worker::ABORT_GRACE);
    wait_until(HANG, "the drain returns", || drain.is_finished());
    let report = drain.await.unwrap();
    f.writer.release_blocked();

    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        },
        "the unabortable batch is abandoned by the worker itself"
    );
    assert_eq!(f.ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// Releases the writer's blocked runtime thread on drop, so a failed test's
/// runtime teardown does not wait on it forever.
struct ReleaseOnDrop(Arc<FakeWriter>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release_blocked();
    }
}

/// A one-shard pool whose one write blocks a runtime thread, with its
/// queues closed, so a drain waits on that write alone.
struct BlockedWrite {
    writer: Arc<FakeWriter>,
    pool: SinkPool,
    budget: Arc<InflightBudget>,
    ack_rx: crossbeam_channel::Receiver<AckMsg>,
    _release: ReleaseOnDrop,
}

/// Start a [`BlockedWrite`] on `clock`, returning once the write has
/// started.
///
/// It blocks on the write starting, so the test body must run on a thread
/// apart from the runtime's workers.
fn one_blocked_write(clock: &Arc<TestClock>) -> BlockedWrite {
    let mut cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: 1,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(3600),
        },
        ..SinkPoolConfig::default()
    };
    cfg.inflight.max_per_shard = 1;
    let f = fixture_on(clock, 1, 1, cfg, 16);
    f.writer.set_default(Outcome::BlockThread);
    let release = ReleaseOnDrop(Arc::clone(&f.writer));
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    f.budget.add(8);
    wait_until(HANG, "the write starts", || !f.writer.writes().is_empty());
    BlockedWrite {
        writer: f.writer,
        pool: f.pool,
        budget: f.budget,
        ack_rx,
        _release: release,
    }
}

/// The pool's backstop under the cooperative deadline. The restructured intake
/// loop puts this out of a real worker's reach, so the wedge is injected
/// directly. `drain` must still return, and must say so on
/// `spate_sink_drain_overruns_total` rather than only in a log.
#[test]
fn a_worker_that_ignores_the_deadline_is_force_aborted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let labels = ComponentLabels::new(
                spate_test::unique_name("test"),
                spate_test::unique_name("sink"),
                "fake",
            );
            let metrics = vec![Arc::new(SinkShardMetrics::new(
                &labels,
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            ))];
            let (drain_tx, _drain_rx) = watch::channel(None);
            let wedged = tokio::spawn(async {
                std::future::pending::<()>().await;
                unreachable!()
            });
            let clock = TestClock::frozen();
            let pool =
                SinkPool::from_workers(vec![wedged], drain_tx, metrics, Arc::clone(&clock) as _);
            // Read before any overrun, when the counter may not render yet.
            let overruns = || {
                spate_test::metric_value(
                    &handle.render(),
                    names::SINK_DRAIN_OVERRUNS_TOTAL,
                    &[("shard", "0")],
                )
                .unwrap_or(0.0)
            };

            let t0 = clock.now();
            let deadline = Duration::from_millis(200);
            let drain = tokio::spawn(pool.drain(deadline));
            wait_until_async(
                Duration::from_secs(600),
                "the drain to arm its backstop",
                async || clock.has_slept_until(t0 + deadline + Duration::from_secs(1)),
            )
            .await;
            clock.advance(
                Duration::from_millis(200) + Duration::from_secs(1) - Duration::from_nanos(1),
            );
            tokio::time::sleep(Duration::from_secs(3600)).await;
            assert!(!drain.is_finished(), "the backstop fired early");
            assert!(overruns() == 0.0, "no overrun before the backstop");

            clock.advance(Duration::from_nanos(1));
            let report = tokio::time::timeout(Duration::from_secs(600), drain)
                .await
                .expect("the backstop must make drain return regardless")
                .unwrap();
            assert_eq!(
                report,
                DrainReport::default(),
                "a force-aborted worker contributes no counts"
            );
            assert!(overruns() == 1.0, "the backstop counts one overrun");
        });
    });
}

#[test]
fn random_streams_conserve_rows_and_resolve_every_ack() {
    use proptest::prelude::*;

    let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
        cases: 16,
        ..Default::default()
    });
    runner
        .run(
            &(
                proptest::collection::vec((1u32..40, 1usize..64), 1..60),
                2u64..80,
            ),
            |(chunks, max_rows)| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .start_paused(true)
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let cfg = SinkPoolConfig {
                        batch: BatchSection {
                            max_rows,
                            max_bytes: ByteSize::b(u64::MAX),
                            linger: Duration::from_millis(5),
                        },
                        ..SinkPoolConfig::default()
                    };
                    let f = fixture(1, 2, cfg, chunks.len() + 1);
                    let mut receivers = Vec::new();
                    let mut sent_rows: u64 = 0;
                    for (rows, bpr) in &chunks {
                        let (ack, rx) = AckRef::test_pair();
                        sent_rows += u64::from(*rows);
                        f.budget.add(*bpr * *rows as usize);
                        f.queues.try_send(0, chunk(*rows, *bpr, &ack)).unwrap();
                        receivers.push(rx);
                    }
                    drop(f.queues);
                    let report = f.pool.drain(Duration::from_secs(10)).await;

                    let written: u64 = f.writer.writes().iter().map(|c| c.rows).sum();
                    prop_assert_eq!(written, sent_rows, "row conservation");
                    prop_assert!(report.abandoned == 0);
                    for rx in receivers {
                        let msg: AckMsg = rx.try_recv().expect("every ack resolves");
                        prop_assert_eq!(msg.status, AckStatus::Delivered);
                        prop_assert!(rx.try_recv().is_err(), "exactly once");
                    }
                    prop_assert_eq!(f.budget.usage(), 0);
                    Ok(())
                })
            },
        )
        .unwrap();
}

/// Teardown without drain (a Failed exit dropping the I/O runtime) must not
/// resolve un-written data as delivered: a batch in flight, a sealed batch
/// waiting for a permit, and a chunk still in the shard queue all fail.
#[test]
fn runtime_teardown_without_drain_fails_unwritten_acks() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");

    let (in_flight_ack, in_flight_rx) = AckRef::test_pair();
    let (waiting_ack, waiting_rx) = AckRef::test_pair();
    let (queued_ack, queued_rx) = AckRef::test_pair();

    let fx = rt.block_on(async {
        let mut cfg = small_batches();
        cfg.inflight.max_per_shard = 1;
        let fx = fixture(1, 1, cfg, 8);
        // Every chunk seals on its own (max_rows = 1) and every write hangs, so
        // the first batch holds the shard's only permit.
        fx.writer.set_default(Outcome::Hang);
        fx.queues
            .try_send(0, chunk(1, 8, &in_flight_ack))
            .expect("send in-flight");
        wait_until(HANG, "the first batch is written", || {
            fx.writer.writes().len() == 1
        });
        // Sealed with no permit free, it waits in the worker and gates intake.
        fx.queues
            .try_send(0, chunk(1, 8, &waiting_ack))
            .expect("send waiting");
        wait_until(HANG, "the worker takes the second chunk", || {
            fx.queues.all_below(0.0)
        });
        // Intake is gated, so this one stays in the shard queue.
        fx.queues
            .try_send(0, chunk(1, 8, &queued_ack))
            .expect("send queued");
        assert_eq!(
            fx.writer.writes().len(),
            1,
            "only the first batch is written"
        );
        fx
    });
    drop(in_flight_ack);
    drop(waiting_ack);
    drop(queued_ack);

    // Tear the runtime down without draining the pool. Worker futures and the
    // queued chunk are dropped wherever they stand.
    rt.shutdown_background();
    drop(fx);

    let deadline = std::time::Instant::now() + HANG;
    let mut statuses = Vec::new();
    for rx in [in_flight_rx, waiting_rx, queued_rx] {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let msg: AckMsg = rx
            .recv_timeout(remaining)
            .expect("ack resolves at teardown");
        statuses.push(msg.status);
    }
    assert_eq!(
        statuses,
        vec![AckStatus::Failed; 3],
        "unwritten data must fail, never deliver, at teardown"
    );
}

/// Metric-level row conservation: `spate_sink_records_total` counts exactly
/// the rows of durably written batches, with no double-counting across chunk
/// merging, sealing, or retries. Uses a current-thread runtime so the
/// thread-local recorder sees the worker's increments.
#[test]
fn sink_records_metric_matches_rows_written_exactly() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let cfg = SinkPoolConfig {
                batch: BatchSection {
                    max_rows: 5,
                    max_bytes: ByteSize::b(u64::MAX),
                    linger: Duration::from_secs(3600),
                },
                ..SinkPoolConfig::default()
            };
            let fx = fixture(1, 1, cfg, 64);
            let (ack, _rx) = AckRef::test_pair();
            // 12 rows across chunks of 3. Sealing is chunk-granular, and the
            // accumulator crosses max_rows=5 at the second and fourth chunk,
            // so two 6-row batches flush and nothing remains for the drain.
            for _ in 0..4 {
                fx.queues.try_send(0, chunk(3, 4, &ack)).expect("send");
            }
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;
            assert_eq!(report.flushed, 2);
            assert_eq!(report.abandoned, 0);
            let written: u64 = fx.writer.writes().iter().map(|c| c.rows).sum();
            assert_eq!(written, 12, "writer saw every row exactly once");
        });
    });
    let rendered = handle.render();
    let value = sample_value(&rendered, "spate_sink_records_total", &[("shard", "0")]);
    assert!(
        (value - 12.0).abs() < f64::EPSILON,
        "metric must equal rows written exactly, got {value}"
    );
}

/// The shard worker samples `spate_queue_depth` after each intake pass, so a
/// queue the senders left full reads empty once the worker has drained it,
/// with no further send to resample it.
#[test]
fn queue_depth_reads_zero_once_the_worker_drains_the_queue() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let depth = || queue_depth(&handle.render(), 0);
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let fx = fixture(1, 1, SinkPoolConfig::default(), 2);
            let (ack, _rx) = AckRef::test_pair();
            // The worker is spawned but not yet polled on this runtime, so
            // these sends fill the queue before it reads anything.
            fx.queues
                .try_send(0, chunk(1, 4, &ack))
                .expect("first send fits");
            fx.queues
                .try_send(0, chunk(1, 4, &ack))
                .expect("second send fills");
            fx.queues.try_send(0, chunk(1, 4, &ack)).expect_err("full");
            assert_eq!(depth(), 2, "the senders sample the full queue");

            // The senders stay open and send nothing more.
            wait_until_async(
                HANG,
                "the worker to sample the queue it drained",
                async || depth() == 0,
            )
            .await;

            drop(ack);
            drop(fx.queues);
            fx.pool.drain(Duration::from_secs(5)).await;
        });
    });
}

/// A closed queue is shutdown rather than flow, so the worker draining it
/// leaves the depth the senders last sampled.
#[test]
fn a_closed_queue_keeps_its_last_depth_reading() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let fx = fixture(1, 1, SinkPoolConfig::default(), 2);
            let (ack, _rx) = AckRef::test_pair();
            fx.queues
                .try_send(0, chunk(1, 4, &ack))
                .expect("first send fits");
            fx.queues
                .try_send(0, chunk(1, 4, &ack))
                .expect("second send fills");
            drop(ack);
            // Closed before the worker's first poll, so its one intake pass
            // reads both chunks from a closed queue.
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;
            assert_eq!(report.flushed, 1, "both chunks were read and written");
        });
    });
    assert_eq!(queue_depth(&handle.render(), 0), 2);
}

/// Each shard worker samples its own queue's depth: draining shard 1 moves
/// shard 1's series to 0 and leaves shard 0's series alone.
#[test]
fn each_shard_worker_samples_its_own_queue_depth() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let depth = |shard| queue_depth(&handle.render(), shard);
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let fx = fixture(2, 1, SinkPoolConfig::default(), 2);
            let (ack, _rx) = AckRef::test_pair();
            fx.queues
                .try_send(1, chunk(1, 4, &ack))
                .expect("first send fits");
            fx.queues
                .try_send(1, chunk(1, 4, &ack))
                .expect("second send fills");
            assert_eq!(depth(1), 2, "the senders sample shard 1's full queue");
            assert_eq!(depth(0), 0, "shard 0's queue was never sent to");

            wait_until_async(
                HANG,
                "shard 1's worker to sample the queue it drained",
                async || depth(1) == 0,
            )
            .await;
            assert_eq!(depth(0), 0, "shard 1's worker leaves shard 0's series");

            drop(ack);
            drop(fx.queues);
            fx.pool.drain(Duration::from_secs(5)).await;
        });
    });
}

/// `spate_queue_depth` for one shard of a fixture's queues.
fn queue_depth(rendered: &str, shard: usize) -> u64 {
    let value = sample_value(
        rendered,
        "spate_queue_depth",
        &[("queue", &format!("chain->sink/shard-{shard}"))],
    );
    assert!(
        value >= 0.0 && value.fract() == 0.0,
        "a depth is a count, got {value}"
    );
    value as u64
}

/// The value of the one rendered series of `name` carrying `labels`; panics
/// when none renders.
fn sample_value(rendered: &str, name: &str, labels: &[(&str, &str)]) -> f64 {
    spate_test::metric_value(rendered, name, labels)
        .unwrap_or_else(|| panic!("`{name}` with {labels:?} not rendered:\n{rendered}"))
}

/// End-to-end wiring of the whole-shard health signal: with every replica of
/// a shard failing, `spate_sink_shard_healthy` drops to 0 once every breaker is
/// open. Drives the real worker/breaker path (not the breaker unit tests)
/// through the Prometheus recorder. Per-replica error *attribution* is pinned
/// by `replica_errors_attribute_failures_asymmetrically`, whose counts differ
/// per replica. This scenario is symmetric (one failure each) and cannot tell
/// swapped indices apart.
#[test]
fn shard_healthy_drops_to_zero_when_every_breaker_opens() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // One failure quarantines a replica; keep it open (no probe during
            // the test) and cap attempts so the batch abandons after both
            // replicas have failed exactly once.
            cfg.breaker.failure_threshold = 1;
            cfg.breaker.open_for = Duration::from_secs(3600);
            cfg.retry.max_attempts = 2;
            let fx = fixture(1, 2, cfg, 16);
            fx.writer
                .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

            let (ack, ack_rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;

            assert_eq!(
                report,
                DrainReport {
                    flushed: 0,
                    abandoned: 1
                }
            );
            // One attempt per replica before attempts are exhausted.
            let calls = fx.writer.writes();
            assert_eq!(calls.len(), 2, "one attempt on each replica");
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
        });
    });

    let rendered = handle.render();
    // Both breakers open → no circuit-closed replica → shard unhealthy.
    assert_eq!(
        sample_value(&rendered, "spate_sink_shard_healthy", &[("shard", "0")]),
        0.0,
        "every replica quarantined ⇒ shard_healthy == 0"
    );
}

/// Per-replica error attribution, falsifiably: with `failure_threshold: 2`
/// and three attempts, round-robin rotation lands two failures on replica 0
/// and one on replica 1, so any index miswiring (swap, off-by-one) breaks
/// the 2-vs-1 assertion below. Replica 1 stays circuit-closed, which also
/// pins `spate_sink_shard_healthy` at 1 while a healthy replica remains.
#[test]
fn replica_errors_attribute_failures_asymmetrically() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // Two failures quarantine a replica; keep it open (no probe
            // during the test). Three attempts run r0, r1, r0; the third
            // opens replica 0's breaker and exhausts the attempt budget.
            cfg.breaker.failure_threshold = 2;
            cfg.breaker.open_for = Duration::from_secs(3600);
            cfg.retry.max_attempts = 3;
            let fx = fixture(1, 2, cfg, 16);
            fx.writer
                .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

            let (ack, ack_rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;

            assert_eq!(
                report,
                DrainReport {
                    flushed: 0,
                    abandoned: 1
                }
            );
            let calls = fx.writer.writes();
            assert_eq!(
                (calls[0].replica, calls[1].replica, calls[2].replica),
                (0, 1, 0),
                "round-robin rotation: two attempts on r0, one on r1"
            );
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
        });
    });

    let rendered = handle.render();
    assert_eq!(
        sample_value(
            &rendered,
            "spate_sink_replica_errors_total",
            &[("replica", "r0")]
        ),
        2.0,
        "replica 0 took two failures"
    );
    assert_eq!(
        sample_value(
            &rendered,
            "spate_sink_replica_errors_total",
            &[("replica", "r1")]
        ),
        1.0,
        "replica 1 took one failure"
    );
    // Replica 1 is below threshold and still circuit-closed.
    assert_eq!(
        sample_value(&rendered, "spate_sink_shard_healthy", &[("shard", "0")]),
        1.0,
        "a circuit-closed replica remains ⇒ shard_healthy == 1"
    );
}

/// Two batches, one sink speed, two very different flush durations.
/// `spate_sink_flush_duration_seconds` spans seal to settle, so the second
/// batch (sealed at t=0, unable to start until the first released the shard's
/// only in-flight permit at t=2) reads twice what the first did against an
/// identically fast writer. The split families tell the two apart: write
/// duration is flat at 2s across both, and the whole difference lands in the
/// permit-wait histogram.
///
/// Paused time makes every figure exact rather than approximate. The only
/// timers are the fake writer's own sleeps, so the runtime advances to them and
/// nothing else.
#[test]
fn permit_wait_separates_queueing_from_a_slow_write() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // One permit, so the second batch provably queues behind the first.
            cfg.inflight.max_per_shard = 1;
            let fx = fixture(1, 1, cfg, 16);
            fx.writer
                .set_default(Outcome::Write(Duration::from_secs(2)));

            let (ack, _rx) = AckRef::test_pair();
            // max_rows = 1, so each chunk seals its own batch on arrival.
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(Duration::from_secs(600)).await;
            assert_eq!(
                report,
                DrainReport {
                    flushed: 2,
                    abandoned: 0
                }
            );
        });
    });

    let rendered = handle.render();
    let value = |name: &str, labels: &[(&str, &str)]| sample_value(&rendered, name, labels);

    // Both writes took exactly 2s, and the sink never failed one.
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_count",
            &[("outcome", "ok")]
        ),
        2.0
    );
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "ok")]
        ),
        4.0,
        "the sink was equally fast for both batches"
    );

    // The first batch got the permit for free; the second waited out the
    // first's whole write.
    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_count",
            &[("shard", "0")]
        ),
        2.0,
        "every sealed batch is observed, including the one that waited 0"
    );
    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_sum",
            &[("shard", "0")]
        ),
        2.0
    );

    // And the family the issue is about: 2s + 4s, against a writer that never
    // varied. Reading this as sink latency is the misdiagnosis it invites.
    assert_eq!(
        value("spate_sink_flush_duration_seconds_sum", &[("shard", "0")]),
        6.0,
        "seal-to-settle carries the queueing the write histogram excludes"
    );
}

/// The drain's force-sealed partial batch lands in the permit-wait histogram
/// like any other, so a shutdown that queues behind a slow write is visible to
/// someone sizing `drain_timeout`. This drives the drain loop's *late*
/// acquisition. The force-seal cannot block on the semaphore (that would
/// deadlock shutdown), so it parks in `waiting` with its stamp and is observed
/// only once a permit frees.
///
/// Two rows seal batch A on arrival and it takes the shard's only permit for
/// 2s; the third row stays partial in the accumulator and is force-sealed at
/// drain, where it must wait out A's whole write.
#[test]
fn drain_force_seal_observes_the_permit_wait_it_queued_for() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            cfg.batch.max_rows = 2;
            cfg.inflight.max_per_shard = 1;
            let fx = fixture(1, 1, cfg, 16);
            fx.writer
                .set_default(Outcome::Write(Duration::from_secs(2)));

            let (ack, _rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(2, 1, &ack)).expect("send");
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(Duration::from_secs(600)).await;
            assert_eq!(
                report,
                DrainReport {
                    flushed: 2,
                    abandoned: 0
                }
            );
        });
    });

    let rendered = handle.render();
    let value = |name: &str, labels: &[(&str, &str)]| sample_value(&rendered, name, labels);

    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_count",
            &[("shard", "0")]
        ),
        2.0,
        "the dispatched batch and the drain's force-sealed one are both observed"
    );
    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_sum",
            &[("shard", "0")]
        ),
        2.0,
        "the force-sealed batch waited out the in-flight write; the first waited 0"
    );
    // The sink was equally fast for both, so the drain's cost was queueing.
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "ok")]
        ),
        4.0
    );
}

/// The other drain branch: a partial batch force-sealed with the permit free
/// is observed too, at ~0. Registering an observation only when the drain
/// queues would make the family read as absent exactly when an operator wants
/// to confirm a clean shutdown did not queue at all.
#[test]
fn drain_force_seal_observes_a_free_permit_as_no_wait() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // Nothing reaches max_rows, so the drain's is the only seal.
            cfg.batch.max_rows = 2;
            let fx = fixture(1, 1, cfg, 16);
            fx.writer
                .set_default(Outcome::Write(Duration::from_secs(2)));

            let (ack, _rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(Duration::from_secs(600)).await;
            assert_eq!(
                report,
                DrainReport {
                    flushed: 1,
                    abandoned: 0
                }
            );
        });
    });

    let rendered = handle.render();
    let value = |name: &str, labels: &[(&str, &str)]| sample_value(&rendered, name, labels);

    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_count",
            &[("shard", "0")]
        ),
        1.0,
        "the force-sealed batch is observed even though it never waited"
    );
    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_sum",
            &[("shard", "0")]
        ),
        0.0
    );
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "ok")]
        ),
        2.0,
        "the write itself is unaffected by the drain path"
    );
}

/// A failed attempt and a successful one are both attempts, and they are
/// separated by the `outcome` label rather than averaged together. Averaged,
/// a fast reject would flatter the distribution and a slow timeout wreck it.
/// Retries are observed like any other attempt, so the counts here are per
/// attempt, not per batch.
#[test]
fn write_duration_separates_failed_attempts_from_successful_ones() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // Keep the breaker closed, so the second attempt follows the
            // ordinary retry backoff and not an all-replicas-quarantined
            // probe wait (which is outside both new families).
            cfg.breaker.failure_threshold = u32::MAX;
            let fx = fixture(1, 1, cfg, 16);
            // A slow failure, then a fast success.
            fx.writer.enqueue_for(
                0,
                0,
                [
                    Outcome::Fail(ErrorClass::Retryable, Duration::from_secs(1)),
                    Outcome::Write(Duration::from_millis(100)),
                ],
            );

            let (ack, _rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(Duration::from_secs(600)).await;
            assert_eq!(
                report,
                DrainReport {
                    flushed: 1,
                    abandoned: 0
                }
            );
        });
    });

    let rendered = handle.render();
    let value = |name: &str, labels: &[(&str, &str)]| sample_value(&rendered, name, labels);

    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_count",
            &[("outcome", "error")]
        ),
        1.0
    );
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "error")]
        ),
        1.0,
        "the attempt that failed took a second to do it"
    );
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_count",
            &[("outcome", "ok")]
        ),
        1.0
    );
    assert!(
        (value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "ok")]
        ) - 0.1)
            .abs()
            < 1e-6,
        "the successful attempt is 100ms, not the 1.1s the batch spent flushing"
    );
    // One batch, one flush observation, spanning both attempts and the 1ms
    // backoff between them.
    assert_eq!(
        value("spate_sink_flush_duration_seconds_count", &[("shard", "0")]),
        1.0
    );
    assert!(
        (value("spate_sink_flush_duration_seconds_sum", &[("shard", "0")]) - 1.101).abs() < 1e-6,
        "seal-to-settle is both attempts plus the backoff between them"
    );
}

/// End-to-end wiring of `spate_sink_retry_backoff_seconds` through the real
/// write loop: a shard parked between attempts publishes the step it is
/// sleeping, and stops publishing it when the sleep ends, here by the drain
/// deadline *aborting* the task mid-sleep, the one exit that runs none of the
/// write loop's own code. Registering the family proves nothing; a scrape
/// taken while the shard is asleep does.
///
/// Paused time makes the observation deterministic. It only advances when
/// nothing is ready, so the first attempt has failed and parked in its 60s
/// backoff before the 1s observation sleep below returns.
#[test]
fn retry_backoff_gauge_reads_the_step_a_sleeping_shard_is_serving() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            // A flat, patient policy: every attempt sleeps exactly 60s, and
            // nothing ever abandons the batch. This is the shape the startup
            // warning fires on, and the one this gauge makes visible.
            cfg.retry.initial = Duration::from_secs(60);
            cfg.retry.max = Duration::from_secs(60);
            cfg.retry.jitter = 0.0;
            cfg.retry.max_attempts = 0;
            // Keep the breaker closed throughout, so the task is provably in
            // the retry sleep and not in the all-replicas-quarantined wait
            // (which this gauge deliberately does not cover).
            cfg.breaker.failure_threshold = u32::MAX;
            let fx = fixture(1, 1, cfg, 16);
            fx.writer
                .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

            let (ack, ack_rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            tokio::time::sleep(Duration::from_secs(1)).await;

            assert_eq!(
                fx.writer.writes().len(),
                1,
                "one attempt made, and the shard is asleep before the next"
            );
            assert_eq!(
                sample_value(
                    &handle.render(),
                    "spate_sink_retry_backoff_seconds",
                    &[("shard", "0")]
                ),
                60.0,
                "a shard sleeping between attempts must say how long for"
            );

            drop(ack);
            drop(fx.queues);
            // A zero deadline, so the sweep aborts the write task where it is
            // parked, inside the sleep.
            let report = fx.pool.drain(Duration::ZERO).await;
            assert_eq!(
                report,
                DrainReport {
                    flushed: 0,
                    abandoned: 1
                }
            );
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
        });
    });

    assert_eq!(
        sample_value(
            &handle.render(),
            "spate_sink_retry_backoff_seconds",
            &[("shard", "0")]
        ),
        0.0,
        "an aborted sleep must not strand the gauge at its last step"
    );
}

/// Config for the quarantine-wait tests: two batches contend for a single
/// replica's single half-open probe slot, which is the state in which nothing
/// is pickable *and* no deadline exists.
///
/// The ladder is steep and unjittered, so the published step names the number
/// of `next_delay` calls unambiguously: 1s, 8s, 64s (capped).
fn quarantine_contention() -> SinkPoolConfig {
    let mut cfg = small_batches();
    cfg.inflight.max_per_shard = 2;
    cfg.retry.initial = Duration::from_secs(1);
    cfg.retry.max = Duration::from_secs(64);
    cfg.retry.multiplier = 8.0;
    cfg.retry.jitter = 0.0;
    cfg.retry.max_attempts = 0;
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = Duration::from_secs(5);
    cfg.breaker.half_open_probes = 1;
    cfg
}

// A batch parked because a shard's only half-open probe is already taken has
// made no attempt, so it must not have moved along its retry ladder either.
//
// docs/METRICS.md presents the counter and the gauge as complementary readings
// of the same retry loop. It states no arithmetic identity between them, so
// this pins the stronger one the loop maintains and the docs lean on: with
// `jitter` at zero (required, since jitter shortens a delay) a batch that has
// retried `n` times serves `initial * multiplier^(n-1)`. Also the only
// assertion in the tree on `spate_sink_retries_total`.
//
// Timeline on the paused clock. B is dispatched *after* A already holds the
// probe, so there is no race to resolve and no reliance on timer ordering:
//
// * `t0` — A picks the closed replica and fails, opening it until `t0+5s`.
//   A sleeps its first real step, 1s, then waits out the open deadline.
// * `t0+5s` — A is promoted and takes the single probe; its attempt runs 30s.
// * `t0+6s` — B is sealed and finds the replica half-open with its budget
//   spent and no open breaker to wait on, so nothing is pickable and there is
//   no deadline to sleep until. This is the state under test.
// * `t0+35s` — A's probe fails *fatally*, so A abandons without a backoff
//   sleep and stops contributing to a gauge that reads the max across a
//   shard's sleeping batches. The replica re-opens until `t0+40s`.
// * `t0+40s` — B takes its **first** attempt, fails, and publishes its first
//   ladder step. Nothing else is sleeping, so the gauge is B's alone.
#[test]
fn a_quarantine_wait_neither_retries_nor_advances_the_ladder() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let cfg = quarantine_contention();
            let fx = fixture(1, 1, cfg, 16);
            fx.writer.enqueue_for(
                0,
                0,
                [
                    Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                    Outcome::Fail(ErrorClass::Fatal, Duration::from_secs(30)),
                ],
            );
            fx.writer
                .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));

            let (ack_a, _rx_a) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack_a)).expect("send a");
            // Dispatch B only once A is inside the probe, so B lands in the
            // all-half-open wait rather than racing A for the slot.
            tokio::time::sleep(Duration::from_secs(6)).await;
            assert_eq!(
                fx.writer.writes().len(),
                2,
                "A has failed once and is now holding the probe"
            );
            let (ack_b, _rx_b) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack_b)).expect("send b");

            // Past A's fatal probe and B's first real attempt, but inside the
            // 1s step B is now sleeping.
            tokio::time::sleep(Duration::from_millis(34_500)).await;

            let calls = fx.writer.writes();
            assert_eq!(
                calls.len(),
                3,
                "A's failure, A's probe, then B's first attempt. Fewer means \
                 B is still asleep on ladder it burned while waiting — the \
                 defect itself; more means it never parked here at all and \
                 the scenario has drifted"
            );

            let rendered = handle.render();
            let retries = sample_value(&rendered, "spate_sink_retries_total", &[("shard", "0")]);
            let step = sample_value(
                &rendered,
                "spate_sink_retry_backoff_seconds",
                &[("shard", "0")],
            );
            assert_eq!(
                retries, 2.0,
                "one retryable failure each; A's fatal probe is not a retry"
            );
            assert_eq!(
                step,
                cfg.retry.initial.as_secs_f64(),
                "B has retried exactly once, so it must be serving \
                 retry.initial. A larger step is ladder it climbed while \
                 waiting for a probe window it never got — invisible to the \
                 counter, which is the drift this pins"
            );

            drop(ack_a);
            drop(ack_b);
            drop(fx.queues);
            fx.pool.drain(Duration::ZERO).await;
        });
    });
}

/// A batch parked because every replica is quarantined resumes when the probe
/// *resolves*, not when some timer happens to expire.
///
/// `open_for` is 60s here, so the heartbeat is clamped to 30s and every
/// timer-driven alternative is far away: waiting out a ladder step, a
/// heartbeat, or the next probe window would all land visibly later than the
/// probe's own completion. Asserting on the recorded attempt instants is what
/// makes those distinguishable. Under `start_paused` the clock auto-advances
/// to the next deadline, so wall-clock duration says nothing.
#[test]
fn a_recovered_replica_is_picked_up_without_waiting_out_a_timer() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime");
    rt.block_on(async {
        let mut cfg = quarantine_contention();
        cfg.breaker.open_for = Duration::from_secs(60);
        let fx = fixture(1, 1, cfg, 16);
        fx.writer.enqueue_for(
            0,
            0,
            [
                Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                // The probe succeeds after 10s, closing the breaker.
                Outcome::Write(Duration::from_secs(10)),
            ],
        );
        fx.writer.set_default(Outcome::Write(Duration::ZERO));

        let (ack_a, _rx_a) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_a)).expect("send a");
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (ack_b, _rx_b) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_b)).expect("send b");

        drop(ack_a);
        drop(ack_b);
        drop(fx.queues);
        let report = fx.pool.drain(Duration::from_secs(300)).await;
        assert_eq!(
            report,
            DrainReport {
                flushed: 2,
                abandoned: 0
            }
        );

        let calls = fx.writer.writes();
        // Three attempts: one failure, one probe, one write. Which *batch*
        // makes which is not determined (both park on the same `open_for`
        // deadline and poll order decides), and it does not matter here, since
        // the property is about when the third attempt starts relative to the
        // second, not who owns them. Do not read batch identity into the
        // indices.
        assert_eq!(calls.len(), 3, "one failure, one probe, one write");
        // The probe ran 10s; whoever was parked behind it must have gone as
        // soon as it closed the breaker.
        let probe_started = calls[1].at;
        let parked_resumed = calls[2].at;
        let waited_after_probe =
            parked_resumed.saturating_duration_since(probe_started + Duration::from_secs(10));
        assert!(
            waited_after_probe < Duration::from_millis(100),
            "the parked batch resumed {waited_after_probe:?} after the probe \
             closed the breaker; it should follow the outcome, not a timer"
        );
    });
}

/// A writer that panics mid-probe never reports an outcome, so the probe slot
/// it held is never cleared by the state machine; `probes_in_flight` is
/// decremented only by *leaving* half-open. Unreleased, the replica is pinned
/// half-open for the life of the process. `next_replica` never offers it
/// again, and every **later** batch finds the shard unwritable.
///
/// No timer recovers this, so the heartbeat is not the answer to it;
/// re-picking finds the same exhausted budget.
///
/// B is sent after the panic has already happened, so the assertion is about
/// the state the dead probe left behind rather than about a race.
#[test]
fn a_panicked_probe_does_not_wedge_the_shard() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime");
    rt.block_on(async {
        let mut cfg = quarantine_contention();
        cfg.breaker.open_for = Duration::from_secs(2);
        let fx = fixture(1, 1, cfg, 16);
        fx.writer.enqueue_for(
            0,
            0,
            [
                Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                Outcome::Panic(Duration::ZERO),
            ],
        );
        fx.writer.set_default(Outcome::Write(Duration::ZERO));

        let (ack_a, rx_a) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_a)).expect("send a");
        // Past the open deadline, so A has been promoted, taken the shard's
        // single probe, and died inside it.
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(
            fx.writer.writes().len(),
            2,
            "A failed once and then panicked in its probe"
        );

        let (ack_b, rx_b) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_b)).expect("send b");

        drop(ack_a);
        drop(ack_b);
        drop(fx.queues);
        let report = fx.pool.drain(Duration::from_secs(300)).await;
        assert_eq!(
            report,
            DrainReport {
                flushed: 1,
                abandoned: 1
            },
            "the panicking batch is abandoned, but the shard must still \
             accept the next one on the slot the dead probe handed back"
        );
        assert_eq!(rx_a.try_recv().unwrap().status, AckStatus::Failed);
        assert_eq!(rx_b.try_recv().unwrap().status, AckStatus::Delivered);
    });
}

/// Handing a probe slot back has to *wake* the batch parked because it was
/// taken, rather than leave the state pickable for whoever looks next.
///
/// This is the production shape of a dead probe, where a batch is already
/// waiting on it and the death is the event it waits for. B is parked in the
/// all-half-open state (nothing pickable, no deadline) for the whole 10s A
/// holds the probe, so the only thing that can release B promptly is the wake
/// inside `release_probe`. `open_for` is far above the 30s heartbeat ceiling,
/// so falling back to a heartbeat is distinguishable.
#[test]
fn a_released_probe_slot_wakes_the_batch_that_was_waiting_for_it() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("runtime");
    rt.block_on(async {
        let mut cfg = quarantine_contention();
        cfg.breaker.open_for = Duration::from_secs(600);
        let fx = fixture(1, 1, cfg, 16);
        fx.writer.enqueue_for(
            0,
            0,
            [
                Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                // A holds the shard's only probe for 10s, then dies without
                // ever reporting an outcome.
                Outcome::Panic(Duration::from_secs(10)),
            ],
        );
        fx.writer.set_default(Outcome::Write(Duration::ZERO));

        let (ack_a, _rx_a) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_a)).expect("send a");
        // B is sealed while A is still open-quarantined, so it is already
        // parked when A is promoted and takes the probe.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (ack_b, _rx_b) = AckRef::test_pair();
        fx.queues.try_send(0, chunk(1, 1, &ack_b)).expect("send b");

        drop(ack_a);
        drop(ack_b);
        drop(fx.queues);
        let report = fx.pool.drain(Duration::from_secs(1800)).await;
        assert_eq!(
            report,
            DrainReport {
                flushed: 1,
                abandoned: 1
            },
            "A dies in its probe; B must still get through"
        );

        let calls = fx.writer.writes();
        assert_eq!(calls.len(), 3, "A failed, A probed and died, B wrote");
        // A's probe began at the open deadline and held for 10s before dying.
        let died = calls[1].at + Duration::from_secs(10);
        let waited = calls[2].at.saturating_duration_since(died);
        assert!(
            waited < Duration::from_secs(1),
            "B resumed {waited:?} after the probe died; a released slot must \
             wake the batch waiting on it rather than leave it to the \
             heartbeat"
        );
    });
}

// ---------------------------------------------------------- injected clock --
//
// Each test runs on paused time with a frozen pool clock. A paused hour lets
// tokio's own clock run ahead while the pool clock stays put, so a timer or
// timestamp left on tokio's clock fires or reads wrong during it. Another
// paused hour after each `advance` lets the tasks it woke run.

/// Let the runtime auto-advance an hour of paused time.
async fn paused_hour() {
    tokio::time::sleep(Duration::from_secs(3600)).await;
}

/// The linger timer seals a partial batch once the pool clock reaches it,
/// and not before.
#[tokio::test(start_paused = true)]
async fn linger_seals_on_the_injected_clock() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: u64::MAX,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(1),
        },
        ..SinkPoolConfig::default()
    };
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, cfg, 16);
    // An hour ahead on tokio's clock before anything is stamped, so a
    // stamp taken there reads an hour off the pool clock.
    paused_hour().await;
    let (ack, ack_rx) = AckRef::test_pair();
    for _ in 0..3 {
        f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    }
    drop(ack);

    paused_hour().await;
    assert!(f.writer.writes().is_empty(), "sealed on tokio's clock");
    clock.advance(Duration::from_secs(1) - Duration::from_nanos(1));
    paused_hour().await;
    assert!(f.writer.writes().is_empty(), "sealed before the linger");
    clock.advance(Duration::from_nanos(1));
    paused_hour().await;
    let calls = f.writer.writes();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].rows, 3);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);

    drop(f.queues);
    let drain = tokio::spawn(f.pool.drain(Duration::ZERO));
    drain.await.unwrap();
}

/// A batch opened after one sealed by size lingers from its own first chunk,
/// and the previous batch's armed linger does not seal it.
#[tokio::test(start_paused = true)]
async fn a_new_batch_lingers_from_its_own_first_chunk() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            max_rows: 2,
            max_bytes: ByteSize::b(u64::MAX),
            linger: Duration::from_secs(1),
        },
        ..SinkPoolConfig::default()
    };
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, cfg, 16);
    let (ack, _ack_rx) = AckRef::test_pair();

    // The first batch opens at 0 and arms its linger for 1s.
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    paused_hour().await;
    clock.advance(Duration::from_millis(500));
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 1, "the first batch seals by size");

    // The second batch opens at 750ms, so it lingers until 1.75s.
    clock.advance(Duration::from_millis(250));
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    paused_hour().await;
    clock.advance(Duration::from_millis(250));
    paused_hour().await;
    assert_eq!(
        f.writer.writes().len(),
        1,
        "sealed at the previous batch's linger"
    );
    clock.advance(Duration::from_millis(750));
    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 2, "sealed at its own linger");
    drop(ack);

    drop(f.queues);
    let drain = tokio::spawn(f.pool.drain(Duration::ZERO));
    drain.await.unwrap();
}

/// The drain deadline, the worker's sweep and the pool's backstop all run on
/// the pool clock: a hung write is abandoned once that clock reaches the
/// deadline, however long tokio's clock has run.
#[tokio::test(start_paused = true)]
async fn the_drain_deadline_runs_on_the_injected_clock() {
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, small_batches(), 16);
    f.writer.set_default(Outcome::Hang);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    f.budget.add(8);
    drop(ack);
    drop(f.queues);

    let drain = tokio::spawn(f.pool.drain(Duration::from_millis(200)));
    paused_hour().await;
    assert!(!drain.is_finished(), "the drain ended on tokio's clock");
    assert!(ack_rx.try_recv().is_err(), "the ack resolved early");

    clock.advance(Duration::from_millis(200));
    let report = drain.await.unwrap();
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert_eq!(f.budget.usage(), 0);
}

/// A drain deadline already past on the pool clock abandons a hung write at
/// once, with the clock never moving.
#[tokio::test(start_paused = true)]
async fn a_zero_drain_deadline_sweeps_without_the_clock_moving() {
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, small_batches(), 16);
    f.writer.set_default(Outcome::Hang);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);
    wait_for_calls(&f.writer, 1).await;
    drop(f.queues);

    let report = f.pool.drain(Duration::ZERO).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// Yield until `writer` has seen `n` calls.
async fn wait_for_calls(writer: &FakeWriter, n: usize) {
    wait_until_async(
        Duration::from_secs(600),
        "the writer to be called",
        async || writer.writes().len() >= n,
    )
    .await;
}

/// A replica opened by a failure is probed once its open window passes on the
/// pool clock: not while tokio's clock runs, and not a nanosecond early.
#[tokio::test(start_paused = true)]
async fn an_open_breaker_waits_for_the_injected_clock() {
    let open_for = Duration::from_secs(5);
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = open_for;
    cfg.retry.initial = Duration::from_nanos(1);
    cfg.retry.max = Duration::from_nanos(1);
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, cfg, 16);
    f.writer.enqueue_for(
        0,
        0,
        [
            Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
            Outcome::Write(Duration::ZERO),
        ],
    );
    // An hour ahead on tokio's clock before anything is stamped, so a
    // stamp taken there reads an hour off the pool clock.
    paused_hour().await;
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);

    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 1, "probed on tokio's clock");
    clock.advance(open_for - Duration::from_nanos(1));
    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 1, "probed before the window");
    clock.advance(Duration::from_nanos(1));
    paused_hour().await;
    let calls = f.writer.writes();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[1].at,
        clock.now(),
        "the probe ran at the window's end"
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);

    drop(f.queues);
    f.pool.drain(Duration::ZERO).await;
}

/// The retry backoff sleeps on the pool clock, and its gauge reads the step
/// for the length of the sleep.
#[test]
fn retry_backoff_sleeps_on_the_injected_clock() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let delay = Duration::from_secs(2);
            let mut cfg = small_batches();
            cfg.retry.initial = delay;
            cfg.retry.max = delay;
            cfg.breaker.failure_threshold = u32::MAX;
            let clock = TestClock::frozen();
            let f = fixture_on(&clock, 1, 1, cfg, 16);
            f.writer.enqueue_for(
                0,
                0,
                [
                    Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                    Outcome::Write(Duration::ZERO),
                ],
            );
            let (ack, ack_rx) = AckRef::test_pair();
            f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
            drop(ack);
            let backoff = || {
                spate_test::metric_value(
                    &handle.render(),
                    "spate_sink_retry_backoff_seconds",
                    &[("shard", "0")],
                )
                .unwrap_or(0.0)
            };

            paused_hour().await;
            assert_eq!(f.writer.writes().len(), 1, "retried on tokio's clock");
            assert!(backoff() == 2.0, "the gauge reads the step it sleeps");
            clock.advance(delay);
            paused_hour().await;
            assert_eq!(f.writer.writes().len(), 2);
            assert!(backoff() == 0.0, "the gauge is withdrawn after the sleep");
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);

            drop(f.queues);
            f.pool.drain(Duration::ZERO).await;
        });
    });
}

/// A backoff step past the `Instant` range waits until the drain abandons
/// the batch, as `tokio::time::sleep` saturates, instead of panicking the
/// write task.
#[tokio::test(start_paused = true)]
async fn an_unaddable_backoff_waits_instead_of_abandoning() {
    let mut cfg = small_batches();
    cfg.retry.initial = Duration::MAX;
    cfg.retry.max = Duration::MAX;
    cfg.retry.max_attempts = 0;
    cfg.breaker.failure_threshold = u32::MAX;
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, cfg, 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);

    paused_hour().await;
    assert!(ack_rx.try_recv().is_err(), "the batch ended during backoff");
    drop(f.queues);
    let report = f.pool.drain(Duration::ZERO).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// A config whose first retry waits a full-jitter draw from one second, so
/// every retry deadline lies in `(t0, t0 + 1 s]` and differs with its seed.
fn one_second_full_jitter() -> SinkPoolConfig {
    let mut cfg = small_batches();
    cfg.inflight.max_per_shard = 2;
    cfg.breaker.failure_threshold = u32::MAX;
    cfg.retry.initial = Duration::from_secs(1);
    cfg.retry.max = Duration::from_secs(1);
    cfg.retry.jitter = 1.0;
    cfg
}

/// The retry deadlines `clock` has armed since `t0`: those in
/// `(t0, t0 + 1 s]`, which [`one_second_full_jitter`] puts every first retry
/// in and no other timer of these tests reaches.
fn first_retry_deadlines(clock: &TestClock, t0: tokio::time::Instant) -> Vec<tokio::time::Instant> {
    let window = t0 + Duration::from_secs(1);
    clock
        .slept_until()
        .into_iter()
        .filter(|&at| at > t0 && at <= window)
        .collect()
}

/// Fails the first write of batch 0 on each of `shards` and returns the
/// first retry delays the pool draws. Delays, not instants: each call's clock
/// starts where the last call's paused hour left tokio's time.
async fn first_retries_of(shards: usize) -> Vec<Duration> {
    let clock = TestClock::frozen();
    let t0 = clock.now();
    let f = fixture_on(&clock, shards, 1, one_second_full_jitter(), 16);
    let (ack, _ack_rx) = AckRef::test_pair();
    for shard in 0..shards {
        f.writer.enqueue_for(
            shard,
            0,
            [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)],
        );
        f.queues.try_send(shard, chunk(1, 8, &ack)).unwrap();
    }
    drop(ack);

    paused_hour().await;
    assert_eq!(f.writer.writes().len(), shards, "each batch failed once");
    let delays = first_retry_deadlines(&clock, t0)
        .into_iter()
        .map(|at| at - t0)
        .collect();
    drop(f.queues);
    f.pool.drain(Duration::ZERO).await;
    delays
}

/// Two batches of one shard failing together draw different jitter.
#[tokio::test(start_paused = true)]
async fn two_batches_of_one_shard_retry_at_different_instants() {
    let clock = TestClock::frozen();
    let t0 = clock.now();
    let f = fixture_on(&clock, 1, 1, one_second_full_jitter(), 16);
    f.writer.enqueue_for(
        0,
        0,
        [
            Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
            Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
        ],
    );
    let (ack, _ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);

    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 2, "both batches failed once");
    let deadlines = first_retry_deadlines(&clock, t0);
    assert_eq!(deadlines.len(), 2, "{deadlines:?}");
    assert_ne!(deadlines[0], deadlines[1], "both batches drew alike");

    drop(f.queues);
    f.pool.drain(Duration::ZERO).await;
}

/// Two pools stand in for two replicas: each one's batch 0 fails, and they
/// retry at different instants. Seeding by the sequence number alone gives
/// every replica's batch 0 the same draw.
#[tokio::test(start_paused = true)]
async fn two_sink_pools_draw_apart() {
    let first = first_retries_of(1).await;
    let second = first_retries_of(1).await;
    assert_eq!((first.len(), second.len()), (1, 1), "{first:?} {second:?}");
    assert_ne!(first, second, "two pools' batch 0 drew alike");
}

/// Batch 0 of two shards in one pool retries at different instants.
#[tokio::test(start_paused = true)]
async fn two_shards_draw_apart() {
    let delays = first_retries_of(2).await;
    assert_eq!(delays.len(), 2, "{delays:?}");
    assert_ne!(delays[0], delays[1], "two shards' batch 0 drew alike");
}

/// A batch's second retry sleeps `retry.initial * retry.multiplier`, so the
/// worker forwards the configured growth factor to its backoff.
#[tokio::test(start_paused = true)]
async fn a_retry_ladder_grows_by_the_configured_multiplier() {
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = u32::MAX;
    cfg.retry.initial = Duration::from_secs(1);
    cfg.retry.max = Duration::from_secs(60);
    cfg.retry.multiplier = 3.0;
    cfg.retry.jitter = 0.0;

    let clock = TestClock::frozen();
    let t0 = clock.now();
    let f = fixture_on(&clock, 1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));
    let (ack, _ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);

    paused_hour().await;
    assert!(
        clock.has_slept_until(t0 + Duration::from_secs(1)),
        "first step"
    );
    clock.advance(Duration::from_secs(1));
    paused_hour().await;
    assert_eq!(f.writer.writes().len(), 2, "the batch retried once");
    assert!(
        clock.has_slept_until(t0 + Duration::from_secs(4)),
        "second step is initial * multiplier"
    );

    drop(f.queues);
    f.pool.drain(Duration::ZERO).await;
}

/// The worker's durations, write, permit wait and seal to settle, are
/// measured on the pool clock.
#[test]
fn sink_durations_are_measured_on_the_injected_clock() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let mut cfg = small_batches();
            cfg.inflight.max_per_shard = 1;
            let clock = TestClock::frozen();
            let f = fixture_on(&clock, 1, 1, cfg, 16);
            f.writer.set_default(Outcome::Write(Duration::from_secs(2)));
            // An hour ahead on tokio's clock before anything is stamped, so a
            // stamp taken there reads an hour off the pool clock.
            paused_hour().await;
            let (ack, _rx) = AckRef::test_pair();
            f.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            f.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(f.queues);
            let drain = tokio::spawn(f.pool.drain(Duration::from_secs(600)));
            for _ in 0..2 {
                paused_hour().await;
                clock.advance(Duration::from_secs(2));
            }
            assert_eq!(
                drain.await.unwrap(),
                DrainReport {
                    flushed: 2,
                    abandoned: 0
                }
            );
        });
    });

    let rendered = handle.render();
    let value = |name: &str, labels: &[(&str, &str)]| sample_value(&rendered, name, labels);
    assert_eq!(
        value(
            "spate_sink_write_duration_seconds_sum",
            &[("outcome", "ok")]
        ),
        4.0
    );
    assert_eq!(
        value(
            "spate_sink_permit_wait_duration_seconds_sum",
            &[("shard", "0")]
        ),
        2.0
    );
    assert_eq!(
        value("spate_sink_flush_duration_seconds_sum", &[("shard", "0")]),
        6.0
    );
}

/// End-to-end latency ages the ingest stamp on the system clock that stamped
/// it, so moving the pool clock does not move it.
#[test]
fn ingest_latency_ignores_the_pool_clock() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let clock = TestClock::frozen();
            let f = fixture_on(&clock, 1, 1, small_batches(), 16);
            clock.advance(Duration::from_secs(3600));
            let (ack, ack_rx) = AckRef::test_pair();
            f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
            drop(ack);
            paused_hour().await;
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
            drop(f.queues);
            f.pool.drain(Duration::ZERO).await;
        });
    });

    let sum = sample_value(&handle.render(), "spate_e2e_latency_seconds_sum", &[]);
    assert!(sum < 3600.0, "aged on the pool clock: {sum}");
}

/// The end-to-end latency one batch reports on the event basis. The batch
/// holds one single-row chunk per entry of `events`, each with that minimum
/// event time, and its oldest record was ingested `ingest_age` ago.
fn event_basis_latency_sum(events: &[i64], ingest_age: Duration) -> f64 {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let config = SinkPoolConfig {
        batch: BatchSection {
            max_rows: events.len().try_into().expect("a small batch"),
            ..small_batches().batch
        },
        ..small_batches()
    };
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("runtime");
        rt.block_on(async {
            let clock = TestClock::frozen();
            let f = fixture_with_basis(Some(Arc::clone(&clock)), 1, 1, config, 16, E2eBasis::Event);
            let oldest_ingest = std::time::Instant::now()
                .checked_sub(ingest_age)
                .expect("the monotonic clock is past the ingest age");
            let mut acks = Vec::new();
            for &oldest_event_ms in events {
                let (ack, ack_rx) = AckRef::test_pair();
                let mut sealed = chunk(1, 1, &ack);
                sealed.oldest_event_ms = oldest_event_ms;
                sealed.oldest_ingest = oldest_ingest;
                f.queues.try_send(0, sealed).unwrap();
                acks.push(ack_rx);
            }
            paused_hour().await;
            for ack_rx in acks {
                assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
            }
            drop(f.queues);
            f.pool.drain(Duration::ZERO).await;
        });
    });
    sample_value(&handle.render(), "spate_e2e_latency_seconds_sum", &[])
}

/// Milliseconds since the epoch two hours before now on the wall clock.
fn two_hours_ago_ms() -> i64 {
    crate::clock::wall_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(0) - 7_200_000)
        .expect("after the epoch")
}

/// On the event basis, a chunk with no event time ages from ingest. Wall time
/// only adds to the age, so only a hang reaches the upper bound.
#[test]
fn a_chunk_without_event_time_ages_from_ingest_on_the_event_basis() {
    let sum = event_basis_latency_sum(&[NO_EVENT_TIME_MS], Duration::from_secs(600));
    assert!(
        (600.0..3600.0).contains(&sum),
        "not aged from ingest: {sum}"
    );
}

/// On the event basis, a chunk with an event time two hours old ages from
/// that time. Wall time only adds to the age, so the bound is one-sided.
#[test]
fn a_chunk_with_an_event_time_ages_from_that_time_on_the_event_basis() {
    let sum = event_basis_latency_sum(&[two_hours_ago_ms()], Duration::ZERO);
    assert!(sum >= 7200.0, "not aged from its event time: {sum}");
}

/// A later chunk with no event time leaves the batch aged from an earlier
/// chunk's event time.
#[test]
fn a_batch_keeps_its_event_time_past_a_chunk_without_one() {
    let sum = event_basis_latency_sum(&[two_hours_ago_ms(), NO_EVENT_TIME_MS], Duration::ZERO);
    assert!(sum >= 7200.0, "aged from ingest: {sum}");
}

/// An event time at the bottom of the `i64` range has an age no `i64` holds.
/// The batch is still acknowledged, and it records the largest age.
#[test]
fn an_age_past_the_i64_range_records_the_largest_age_and_acks() {
    let sum = event_basis_latency_sum(&[i64::MIN], Duration::ZERO);
    let largest = Duration::from_millis(i64::MAX.unsigned_abs()).as_secs_f64();
    assert_eq!(sum, largest);
}

/// `SinkPool` stays `Send` and `Sync` with the clock it holds.
#[test]
fn sink_pool_keeps_its_auto_traits() {
    fn assert<T: Send + Sync>() {}
    assert::<SinkPool>();
}

/// A shard that finishes in the same wake as the backstop comes due still
/// reports its counts: the drain prefers the joined handle over the timer.
#[tokio::test(start_paused = true)]
async fn a_shard_finishing_as_the_backstop_fires_still_reports() {
    let labels = ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("sink"),
        "fake",
    );
    let metrics = vec![Arc::new(SinkShardMetrics::new(
        &labels,
        0,
        &["r0".into()],
        E2eBasis::Ingest,
    ))];
    let (drain_tx, _drain_rx) = watch::channel(None);
    let (finish_tx, finish_rx) = oneshot::channel::<()>();
    let worker = tokio::spawn(async move {
        let _ = finish_rx.await;
        worker::WorkerReport {
            flushed: 1,
            abandoned: 0,
        }
    });
    let clock = TestClock::frozen();
    let pool = SinkPool::from_workers(vec![worker], drain_tx, metrics, Arc::clone(&clock) as _);

    let t0 = clock.now();
    let deadline = Duration::from_millis(200);
    let backstop = deadline + Duration::from_secs(1);
    let drain = tokio::spawn(pool.drain(deadline));
    wait_until_async(
        Duration::from_secs(600),
        "the drain to arm its backstop",
        async || clock.has_slept_until(t0 + backstop),
    )
    .await;

    // The worker is woken first, so it has finished by the time the drain
    // task sees its backstop due.
    finish_tx.send(()).unwrap();
    clock.advance(backstop);
    let report = tokio::time::timeout(Duration::from_secs(600), drain)
        .await
        .expect("the drain returns")
        .unwrap();
    assert_eq!(
        report,
        DrainReport {
            flushed: 1,
            abandoned: 0
        },
        "the finished shard's report was dropped for the backstop"
    );
}

/// A sweep whose aborts all land logs no missed grace.
#[test]
fn a_sweep_whose_aborts_land_logs_no_missed_grace() {
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(sweep_whose_aborts_land());
    });
    assert!(
        !lines
            .iter()
            .any(|line| line.contains("did not abort within the grace")),
        "logged a missed grace: {lines:#?}"
    );
}

/// Drains a pool whose one write hangs, with no abort grace.
async fn sweep_whose_aborts_land() {
    let clock = TestClock::frozen();
    let f = fixture_on(&clock, 1, 1, small_batches(), 16);
    f.writer.set_default(Outcome::Hang);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 8, &ack)).unwrap();
    drop(ack);
    wait_for_calls(&f.writer, 1).await;
    drop(f.queues);

    let report = f.pool.drain(Duration::ZERO).await;
    assert_eq!(
        report,
        DrainReport {
            flushed: 0,
            abandoned: 1
        }
    );
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
}

/// Pins that at the longest `linger` validation accepts, the worker seals a
/// year after the first chunk, and delivers it.
#[tokio::test(start_paused = true)]
async fn the_longest_linger_seals_at_a_year() {
    let cfg = SinkPoolConfig {
        batch: BatchSection {
            linger: crate::clock::LONGEST_DEADLINE,
            ..BatchSection::default()
        },
        ..SinkPoolConfig::default()
    };
    let f = fixture(1, 1, cfg, 16);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);

    tokio::time::sleep(crate::clock::LONGEST_DEADLINE - Duration::from_millis(1)).await;
    assert!(f.writer.writes().is_empty(), "sealed before a year");
    tokio::time::sleep(Duration::from_millis(100)).await;
    let calls = f.writer.writes();
    assert_eq!(calls.len(), 1, "linger sealed at a year");
    assert_eq!(calls[0].rows, 1);
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
}

/// `spate_sink_errors_total` counts each failed write under the class its
/// error carries: a retryable attempt and then a record-level one land one
/// each on `retryable` and `record_level`, and none on `fatal`.
#[test]
fn sink_errors_metric_counts_each_write_error_under_its_class() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        rt.block_on(async {
            let fx = fixture(1, 1, small_batches(), 16);
            fx.writer.enqueue_for(
                0,
                0,
                [
                    Outcome::Fail(ErrorClass::Retryable, Duration::ZERO),
                    Outcome::Fail(ErrorClass::RecordLevel, Duration::ZERO),
                ],
            );
            let (ack, ack_rx) = AckRef::test_pair();
            fx.queues.try_send(0, chunk(1, 1, &ack)).expect("send");
            drop(ack);
            drop(fx.queues);
            let report = fx.pool.drain(HANG).await;
            assert_eq!(report.abandoned, 1);
            assert_eq!(fx.writer.writes().len(), 2, "one retry, then abandon");
            assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
        });
    });
    let rendered = handle.render();
    let errors = |class: &str| {
        sample_value(
            &rendered,
            "spate_sink_errors_total",
            &[("error_type", class)],
        )
    };
    assert_eq!(errors("retryable"), 1.0, "{rendered}");
    assert_eq!(errors("record_level"), 1.0, "{rendered}");
    assert_eq!(errors("fatal"), 0.0, "{rendered}");
}

/// Pins that `drain` counts the largest deadline as a year, which keeps the
/// clock reading it arms inside `Instant`'s range, and returns once the year
/// and the worker's grace pass. Regression for #1510.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_counts_the_largest_deadline_as_a_year() {
    let clock = TestClock::frozen();
    let f = one_blocked_write(&clock);
    let year = crate::clock::LONGEST_DEADLINE;

    let t0 = clock.now();
    let drain = tokio::spawn(f.pool.drain(Duration::MAX));
    wait_until(HANG, "the worker arms a year", || {
        clock.has_slept_until(t0 + year)
    });
    clock.advance(year);
    wait_until(HANG, "the sweep arms its grace", || {
        clock.has_slept_until(t0 + year + worker::ABORT_GRACE)
    });
    clock.advance(worker::ABORT_GRACE);
    wait_until(HANG, "the drain returns", || drain.is_finished());
    let report = drain.await.unwrap();
    f.writer.release_blocked();
    assert_eq!(report.abandoned, 1);
}

/// Shards that finished behind one that overran the backstop still report,
/// more of them than one task poll's coop budget joins.
#[tokio::test(start_paused = true)]
async fn finished_shards_behind_an_overrun_still_report() {
    const SHARDS: u32 = 300;
    let labels = ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("sink"),
        "fake",
    );
    let metrics = (0..SHARDS)
        .map(|s| {
            Arc::new(SinkShardMetrics::new(
                &labels,
                s,
                &["r0".into()],
                E2eBasis::Ingest,
            ))
        })
        .collect();
    let (drain_tx, _drain_rx) = watch::channel(None);
    let mut workers = vec![tokio::spawn(async {
        std::future::pending::<()>().await;
        worker::WorkerReport::default()
    })];
    for _ in 1..SHARDS {
        workers.push(tokio::spawn(async {
            worker::WorkerReport {
                flushed: 1,
                abandoned: 0,
            }
        }));
    }
    let pool = SinkPool::from_workers(workers, drain_tx, metrics, Arc::new(SystemClock) as _);
    let report = pool.drain(Duration::from_millis(200)).await;
    assert_eq!(
        report.flushed,
        u64::from(SHARDS - 1),
        "finished shards were force-aborted for the backstop"
    );
}

/// The lines at `level` and above that `run` logs on a paused runtime.
fn lines_of(level: tracing::Level, run: impl Future<Output = ()>) -> Vec<String> {
    spate_test::capture_logs(level, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(run);
    })
}

/// The one line of `lines` that contains `message`.
fn line_with<'a>(lines: &'a [String], message: &str) -> &'a str {
    let found: Vec<&String> = lines.iter().filter(|l| l.contains(message)).collect();
    assert_eq!(found.len(), 1, "{message}: {lines:#?}");
    found[0]
}

/// Each failed write names its sink, its shard and the label of the replica
/// it reached.
#[test]
fn a_failed_write_names_its_sink_shard_and_replica() {
    let lines = lines_of(tracing::Level::WARN, async {
        let f = fixture(2, 2, small_batches(), 16);
        for replica in 0..2 {
            f.writer.enqueue_for(
                1,
                replica,
                [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)],
            );
        }
        let (ack, _ack_rx) = AckRef::test_pair();
        f.queues.try_send(1, chunk(1, 8, &ack)).unwrap();
        drop(ack);
        drop(f.queues);
        assert_eq!(f.pool.drain(Duration::from_secs(30)).await.flushed, 1);
    });
    let failed: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("sink write failed"))
        .collect();
    assert_eq!(failed.len(), 2, "{lines:#?}");
    assert!(
        failed[0].contains("sink=test shard=1 replica=fake-1-0 attempts=1 "),
        "{lines:#?}"
    );
    assert!(
        failed[1].contains("sink=test shard=1 replica=fake-1-1 attempts=2 "),
        "{lines:#?}"
    );
}

/// A shard that loses its last closed replica, and one that gets it back,
/// name their sink.
#[test]
fn a_shards_health_lines_name_its_sink() {
    let lines = lines_of(tracing::Level::INFO, async {
        let mut cfg = small_batches();
        cfg.breaker.failure_threshold = 1;
        let f = fixture(2, 1, cfg, 16);
        f.writer
            .enqueue_for(1, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);
        let (ack, _ack_rx) = AckRef::test_pair();
        f.queues.try_send(1, chunk(1, 8, &ack)).unwrap();
        drop(ack);
        drop(f.queues);
        assert_eq!(f.pool.drain(Duration::from_secs(600)).await.flushed, 1);
    });
    for message in [
        "all replicas quarantined",
        "shard recovered a healthy replica",
    ] {
        let line = line_with(&lines, message);
        assert!(line.contains("sink=test shard=1"), "{line}");
    }
}

/// A write task that panics, and the batch abandoned with it, name the sink
/// and the shard.
#[test]
fn a_panicked_write_and_its_batch_name_the_sink_and_shard() {
    let lines = lines_of(tracing::Level::ERROR, async {
        let f = fixture(2, 1, small_batches(), 16);
        f.writer.enqueue_for(1, 0, [Outcome::Panic(Duration::ZERO)]);
        let (ack, _ack_rx) = AckRef::test_pair();
        f.queues.try_send(1, chunk(1, 8, &ack)).unwrap();
        drop(ack);
        drop(f.queues);
        assert_eq!(f.pool.drain(Duration::from_secs(30)).await.abandoned, 1);
    });
    for message in ["sink write task panicked", "abandoning sink batch"] {
        let line = line_with(&lines, message);
        assert!(line.contains("sink=test shard=1"), "{line}");
    }
}

/// A drain names the sink of a worker that panicked and of each one it
/// force-aborts.
#[test]
fn the_drains_lines_name_the_sink() {
    let lines = lines_of(tracing::Level::ERROR, async {
        let labels = ComponentLabels::new(
            spate_test::unique_name("test"),
            spate_test::unique_name("sink"),
            "fake",
        );
        let metrics = (0..3)
            .map(|s| {
                Arc::new(SinkShardMetrics::new(
                    &labels,
                    s,
                    &["r0".into()],
                    E2eBasis::Ingest,
                ))
            })
            .collect();
        let mut workers = vec![tokio::spawn(async { panic!("scripted worker panic") })];
        for _ in 0..2 {
            workers.push(tokio::spawn(std::future::pending()));
        }
        let (drain_tx, _drain_rx) = watch::channel(None);
        let pool = SinkPool::from_workers(workers, drain_tx, metrics, Arc::new(SystemClock) as _);
        assert_eq!(
            pool.drain(Duration::from_millis(200)).await,
            DrainReport::default()
        );
    });
    for (message, shard) in [
        ("sink shard worker panicked", 0),
        ("did not return by the drain deadline", 1),
        ("drain budget was already spent", 2),
    ] {
        let line = line_with(&lines, message);
        assert!(line.contains(&format!("sink=test shard={shard}")), "{line}");
    }
}

/// The warning about an unbounded retry that sleeps past five minutes names
/// the sink.
#[test]
fn the_unbounded_retry_warning_names_its_sink() {
    let lines = lines_of(tracing::Level::WARN, async {
        let mut cfg = small_batches();
        cfg.retry.max = Duration::from_secs(301);
        let f = fixture(1, 1, cfg, 16);
        drop(f.queues);
        f.pool.drain(Duration::ZERO).await;
    });
    let line = line_with(&lines, "retry.max_attempts is 0");
    assert!(line.contains("sink=test "), "{line}");
}

/// A pool refuses replica labels of another shape than its endpoints.
#[tokio::test]
#[should_panic(expected = "replica_labels shape [2] does not match the endpoint topology [1]")]
async fn labels_of_another_shape_are_refused() {
    let (_queues, receivers) = shard_queues(1, 16);
    let labels = ComponentLabels::new(
        spate_test::unique_name("test"),
        spate_test::unique_name("sink"),
        "fake",
    );
    let metrics = SinkShardMetrics::new(&labels, 0, &["r0".into()], E2eBasis::Ingest);
    let _ = SinkPool::spawn(
        FakeWriter::new(),
        vec![vec![ReplicaTag {
            shard: 0,
            replica: 0,
        }]],
        receivers,
        small_batches(),
        Arc::new(InflightBudget::new()),
        vec![metrics],
        "pipe",
        "test",
        vec![vec!["a".into(), "b".into()]],
        SinkFailures::new(),
        ShardWatch::default(),
        &tokio::runtime::Handle::current(),
    );
}

/// Allocation bound for the worker's intake loop while a batch lingers: an
/// intake pass that parks on the linger timer does not allocate.
mod linger_alloc {
    use super::*;
    use crate::checkpoint::AckSet;
    use crate::sink::{
        EncodedChunk, NullWriter, SinkFailures, SinkPool, SinkPoolConfig, shard_queues,
    };
    use spate_test_support::alloc::count;

    fn linger_chunk() -> EncodedChunk {
        EncodedChunk {
            oldest_ingest: std::time::Instant::now(),
            oldest_event_ms: 0,
            frame: Bytes::from_static(b"x"),
            raw_len: 1,
            rows: 1,
            acks: AckSet::new(),
        }
    }

    /// Thousands of single-chunk intake passes under one lingering batch
    /// allocate far fewer times than there are passes.
    #[test]
    fn intake_passes_under_a_lingering_batch_do_not_allocate_each() {
        const N: usize = 4096;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let (queues, pool, mut chunks) = rt.block_on(async {
            let (queues, receivers) = shard_queues(1, N + 8);
            let labels = ComponentLabels::new("sink_linger_alloc", "sink", "null");
            let metrics = vec![SinkShardMetrics::new(
                &labels,
                0,
                &["r0".into()],
                E2eBasis::Ingest,
            )];
            let mut cfg = SinkPoolConfig::default();
            cfg.batch.max_rows = u64::MAX;
            cfg.batch.max_bytes = ByteSize::b(u64::MAX);
            cfg.batch.linger = Duration::from_secs(3600);
            let pool = SinkPool::spawn(
                Arc::new(NullWriter),
                vec![vec![()]],
                receivers,
                cfg,
                Arc::new(InflightBudget::new()),
                metrics,
                "sink_linger_alloc",
                "sink",
                vec![vec!["r0".into()]],
                SinkFailures::new(),
                ShardWatch::default(),
                &tokio::runtime::Handle::current(),
            );
            let mut chunks: Vec<EncodedChunk> = (0..N + 1).map(|_| linger_chunk()).collect();
            // Warm up: the first chunk opens the batch, so linger is armed after.
            queues.try_send(0, chunks.pop().unwrap()).ok().unwrap();
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            (queues, pool, chunks)
        });
        // The pool's tasks run on this current-thread runtime, so the window
        // sees the intake passes the yields drive.
        let ((), counts) = count(|| {
            rt.block_on(async {
                for c in chunks.drain(..) {
                    queues.try_send(0, c).ok().unwrap();
                    for _ in 0..4 {
                        tokio::task::yield_now().await;
                    }
                }
            });
        })
        .expect("`Counting` is this binary's global allocator");
        // Each `realloc` counts as an allocation call, as `alloc` does.
        let allocs = counts.allocs + counts.reallocs;
        drop(queues);
        rt.block_on(async {
            let _ = pool.drain(Duration::from_secs(5)).await;
        });
        assert!(
            allocs < (N as u64) / 2,
            "{allocs} allocations over {N} intake passes while a batch lingers"
        );
    }
}

/// A shard whose write succeeds keeps its count in the drain report, however
/// long its endpoints take to drop.
mod endpoint_drop {
    use super::*;
    use crate::sink::{SealedBatch, SinkFailures, SinkPool, shard_queues};
    use std::sync::mpsc;

    struct GateWriter {
        open: watch::Receiver<bool>,
        started: AtomicBool,
    }

    impl ShardWriter for GateWriter {
        type Endpoint = DropGate;

        async fn write_batch(
            &self,
            _ep: &DropGate,
            _batch: &SealedBatch,
        ) -> Result<(), crate::error::SinkError> {
            self.started.store(true, Ordering::SeqCst);
            let mut open = self.open.clone();
            let _ = open.wait_for(|o| *o).await;
            Ok(())
        }
    }

    /// Blocks its dropping thread until released, as a producer that joins
    /// its polling thread and flushes does.
    struct DropGate {
        entered: Arc<Mutex<Option<Option<tokio::task::Id>>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    impl Drop for DropGate {
        fn drop(&mut self) {
            *self.entered.lock().unwrap() = Some(tokio::task::try_id());
            let _ = self.release.lock().unwrap().recv();
        }
    }

    #[test]
    fn a_slow_endpoint_drop_does_not_cost_a_finished_shard_its_count() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _enter = rt.enter();
        let clock = TestClock::frozen();
        let (open_tx, open_rx) = watch::channel(false);
        let writer = Arc::new(GateWriter {
            open: open_rx,
            started: AtomicBool::new(false),
        });
        let entered = Arc::new(Mutex::new(None));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let endpoint = DropGate {
            entered: Arc::clone(&entered),
            release: Mutex::new(release_rx),
        };
        let (queues, receivers) = shard_queues(1, 16);
        let labels = ComponentLabels::new(
            spate_test::unique_name("test"),
            spate_test::unique_name("sink"),
            "fake",
        );
        let metrics = vec![SinkShardMetrics::new(
            &labels,
            0,
            &["r0".into()],
            E2eBasis::Ingest,
        )];
        let pool = SinkPool::spawn_on_clock(
            Arc::clone(&writer),
            vec![vec![endpoint]],
            receivers,
            small_batches(),
            Arc::new(InflightBudget::new()),
            metrics,
            "test",
            "test",
            vec![vec!["r0".into()]],
            SinkFailures::new(),
            ShardWatch::default(),
            rt.handle(),
            Arc::clone(&clock) as _,
        );
        let (ack, _ack_rx) = AckRef::test_pair();
        queues.try_send(0, chunk(1, 8, &ack)).ok().unwrap();
        drop(ack);
        wait_until(spate_test::HANG, "the write starts", || {
            writer.started.load(Ordering::SeqCst)
        });
        drop(queues);

        let deadline = Duration::from_millis(200);
        let hard_at = clock.now() + deadline + Duration::from_secs(1);
        let drain = rt.spawn(pool.drain(deadline));
        let drain_id = drain.id();
        wait_until(spate_test::HANG, "the drain arms its backstop", || {
            clock.has_slept_until(hard_at)
        });

        // The write succeeds well inside the deadline.
        open_tx.send(true).unwrap();
        wait_until(spate_test::HANG, "the endpoint drops", || {
            entered.lock().unwrap().is_some()
        });
        let dropped_in = entered.lock().unwrap().unwrap();
        // The drop is still running when the backstop comes due.
        clock.advance(deadline + Duration::from_secs(1) + Duration::from_nanos(1));
        if dropped_in != Some(drain_id) {
            wait_until(spate_test::HANG, "the drain returns", || {
                drain.is_finished()
            });
        }
        release_tx.send(()).unwrap();
        let report = rt.block_on(drain).unwrap();
        assert_eq!(
            report,
            DrainReport {
                flushed: 1,
                abandoned: 0
            },
            "a shard that wrote its batch lost its count to its endpoint's drop \
             (dropped in the worker: {})",
            dropped_in != Some(drain_id)
        );
    }
}

/// Whether shard 0 of `f` holds a sealed batch.
fn holding(f: &Fixture) -> bool {
    f.pool.readiness()[0].holding().load(Ordering::Relaxed)
}

/// A shard whose batch waits on open breakers holds it past the 30 s a probe
/// round waits for, so no round asks it.
#[tokio::test(start_paused = true)]
async fn a_shard_holds_while_a_batch_waits_on_open_breakers() {
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = Duration::from_secs(60);
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::ZERO));
    assert!(!holding(&f));
    let (ack, _ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    tokio::time::sleep(Duration::from_secs(45)).await;
    assert!(holding(&f));
    let shard = &f.pool.readiness()[0];
    assert!(!shard.ready(), "every breaker is open");
    assert!(!shard.asked(shard.now()), "held and quarantined");
}

/// A shard holds nothing once its batch is written.
#[tokio::test(start_paused = true)]
async fn a_settled_shard_holds_nothing() {
    let f = fixture(1, 1, small_batches(), 16);
    f.writer.set_default(Outcome::Write(Duration::from_secs(1)));
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(holding(&f), "the write is under way");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
    assert!(!holding(&f));
}

/// A shard holds nothing once it abandons its batch.
#[tokio::test(start_paused = true)]
async fn an_abandoned_batch_leaves_its_shard_holding_nothing() {
    let mut cfg = small_batches();
    cfg.retry.max_attempts = 1;
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .set_default(Outcome::Fail(ErrorClass::Retryable, Duration::from_secs(1)));
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(holding(&f), "the write is under way");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Failed);
    assert!(!holding(&f));
}

/// A shard that recovers on its last write reads ready, as
/// `spate_sink_shard_healthy` does.
#[tokio::test(start_paused = true)]
async fn a_shard_recovered_by_its_last_write_reads_ready() {
    let mut cfg = small_batches();
    cfg.breaker.failure_threshold = 1;
    cfg.breaker.open_for = Duration::from_secs(1);
    let f = fixture(1, 1, cfg, 16);
    f.writer
        .enqueue_for(0, 0, [Outcome::Fail(ErrorClass::Retryable, Duration::ZERO)]);
    let (ack, ack_rx) = AckRef::test_pair();
    f.queues.try_send(0, chunk(1, 1, &ack)).unwrap();
    drop(ack);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(ack_rx.try_recv().unwrap().status, AckStatus::Delivered);
    assert_eq!(f.writer.writes().len(), 2, "one failure, then the recovery");
    assert!(
        f.pool.readiness()[0].ready(),
        "the breaker closed on the last write, so the shard reads ready"
    );
}
