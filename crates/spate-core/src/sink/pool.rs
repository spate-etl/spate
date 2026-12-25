//! The sink pool: one worker task per shard on the I/O runtime.

use super::breaker::BreakerSet;
use super::config::SinkPoolConfig;
use super::readiness::{ShardEvidence, ShardReadiness, ShardWatch};
use super::worker::{ShardName, ShardWorker, WorkerReport};
use super::{EncodedChunk, ShardWriter, SinkFailures, label_shape_mismatch};
use crate::backpressure::InflightBudget;
use crate::clock::deadline_after;
use crate::clock::tokio::{SharedClock, SystemClock, before};
use crate::metrics::SinkShardMetrics;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// What a full-pool drain accomplished.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainReport {
    /// Batches durably written over the pool's lifetime.
    pub flushed: u64,
    /// Batches abandoned (failed acknowledgments; replay after restart).
    pub abandoned: u64,
}

/// Shard workers plus the handles to drain them.
///
/// Construction wiring: build the queues with
/// [`shard_queues`](super::shard_queues), hand the
/// [`ShardQueues`](super::ShardQueues) (senders) to the pipeline threads'
/// terminal stages, and the receivers to [`SinkPool::spawn`].
#[derive(Debug)]
pub(crate) struct SinkPool {
    workers: Vec<JoinHandle<WorkerReport>>,
    drain_tx: watch::Sender<Option<Instant>>,
    metrics: Vec<Arc<SinkShardMetrics>>,
    /// Each shard's name in a log line, shared with its worker.
    names: Vec<Arc<ShardName>>,
    /// The clock every deadline in the pool and its workers runs on.
    clock: SharedClock,
    /// Each shard's readiness, for the runtime.
    readiness: Vec<ShardReadiness>,
    /// The writer and its endpoints, held so they drop after `drain` joins
    /// every worker, where a slow client shutdown cannot cost a shard its
    /// count.
    held: Box<dyn std::any::Any + Send + Sync>,
}

/// How long past the drain deadline a shard worker gets before `drain` gives
/// up on it and force-aborts it.
///
/// The deadline itself is cooperative. Workers watch it, abort their in-flight
/// writes and abandon what is left. This constant is the backstop under that,
/// so a worker that cannot honor the deadline degrades shutdown to a lost
/// drain report rather than an unbounded hang. The I/O runtime's timer fires
/// it, so it needs an I/O worker that is not blocked, as
/// [`SinkPool::drain`] says.
///
/// The tightest constraint is the controller rather than the pod's
/// `terminationGracePeriodSeconds`. The controller waits only `deadline + 2s`
/// for the drain to report before giving up and running the final commit
/// anyway (`pipeline::controller`). At an equal 2s the backstop could never
/// fire *before* that, so the commit would race a pool still resolving.
/// Ordering, tightest first: the worker's own `ABORT_GRACE` (500ms) < this <
/// the controller's 2s. A pipeline thread that has not stopped delays the
/// drain's start by up to 500ms past the deadline, with no budget left, so
/// the backstop fires 1.5s past the deadline, still inside the 2s. The
/// ordering holds on real time, where the stop clock and the pool's
/// `SystemClock` agree.
const BACKSTOP_GRACE: Duration = Duration::from_secs(1);

impl SinkPool {
    /// Spawn one worker per shard onto `io`.
    ///
    /// `shard_endpoints[s]` are shard `s`'s replica endpoints;
    /// `receivers[s]` its chunk queue; `metrics[s]` its pre-registered
    /// handles. All three must have equal length, with at least one replica
    /// per shard. `replica_labels` has the shape of `shard_endpoints` and
    /// names each replica in the log. A worker that abandons a batch records
    /// the reason in `failures` under `sink_name`. `config` has passed
    /// [`SinkPoolConfig::validate`]. Each shard reports its readiness as
    /// `watch` says, through [`readiness`](Self::readiness).
    ///
    /// # Panics
    ///
    /// Panics when the lengths disagree, a shard has no replicas, or
    /// `replica_labels` has another shape (construction-time wiring errors).
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "construction-time wiring call, used once by the pipeline runtime"
    )]
    pub(crate) fn spawn<W: ShardWriter>(
        writer: Arc<W>,
        shard_endpoints: Vec<Vec<W::Endpoint>>,
        receivers: Vec<mpsc::Receiver<EncodedChunk>>,
        config: SinkPoolConfig,
        budget: Arc<InflightBudget>,
        metrics: Vec<SinkShardMetrics>,
        pipeline_name: &str,
        sink_name: &str,
        replica_labels: Vec<Vec<String>>,
        failures: SinkFailures,
        watch: ShardWatch,
        io: &tokio::runtime::Handle,
    ) -> Self {
        Self::spawn_on_clock(
            writer,
            shard_endpoints,
            receivers,
            config,
            budget,
            metrics,
            pipeline_name,
            sink_name,
            replica_labels,
            failures,
            watch,
            io,
            Arc::new(SystemClock),
        )
    }

    /// [`spawn`](Self::spawn), with every deadline in the pool on `clock`.
    #[expect(
        clippy::too_many_arguments,
        reason = "construction-time wiring call: `spawn`'s parameters plus the clock"
    )]
    pub(crate) fn spawn_on_clock<W: ShardWriter>(
        writer: Arc<W>,
        shard_endpoints: Vec<Vec<W::Endpoint>>,
        receivers: Vec<mpsc::Receiver<EncodedChunk>>,
        config: SinkPoolConfig,
        budget: Arc<InflightBudget>,
        metrics: Vec<SinkShardMetrics>,
        pipeline_name: &str,
        sink_name: &str,
        replica_labels: Vec<Vec<String>>,
        failures: SinkFailures,
        watch: ShardWatch,
        io: &tokio::runtime::Handle,
        clock: SharedClock,
    ) -> Self {
        assert_eq!(
            shard_endpoints.len(),
            receivers.len(),
            "one receiver per shard"
        );
        assert_eq!(
            shard_endpoints.len(),
            metrics.len(),
            "one metrics set per shard"
        );
        assert!(
            shard_endpoints.iter().all(|r| !r.is_empty()),
            "every shard needs at least one replica"
        );
        if let Some(mismatch) =
            label_shape_mismatch("replica_labels", &replica_labels, &shard_endpoints)
        {
            panic!("{mismatch}");
        }
        // Warn once per pool, from the seam every sink passes through, so no
        // connector has to mirror the check.
        if config.retry.stalls_indefinitely() {
            tracing::warn!(
                sink = %sink_name,
                retry_max = ?config.retry.max,
                "retry.max_attempts is 0 (unbounded) and retry.max is over 5m: once a \
                 shard backs off to its ceiling it sleeps that long between attempts and \
                 never abandons the batch, so a stalled shard looks identical to a \
                 healthy idle one. Bound it with retry.max_attempts, or lower retry.max. \
                 If this is deliberate, watch spate_sink_retry_backoff_seconds — it reads \
                 the backoff a shard is sleeping between attempts right now."
            );
        }

        let (drain_tx, drain_rx) = watch::channel(None);
        let endpoints: Vec<Arc<Vec<W::Endpoint>>> =
            shard_endpoints.into_iter().map(Arc::new).collect();

        let seed = crate::rng::fresh_seed();
        let nonce = token_nonce(seed);
        let sink: Arc<str> = Arc::from(sink_name);
        let names: Vec<Arc<ShardName>> = replica_labels
            .into_iter()
            .enumerate()
            .map(|(shard, replicas)| {
                Arc::new(ShardName {
                    sink: Arc::clone(&sink),
                    shard: u32::try_from(shard).unwrap_or(u32::MAX),
                    replicas,
                })
            })
            .collect();
        // Shared with the workers rather than moved into them; `drain` needs
        // the handles too, to report a shard that overruns its deadline.
        let metrics: Vec<Arc<SinkShardMetrics>> = metrics.into_iter().map(Arc::new).collect();
        let readiness: Vec<ShardReadiness> = endpoints
            .iter()
            .zip(&metrics)
            .map(|(replicas, shard_metrics)| {
                let evidence = ShardEvidence::new(watch.probed, clock.now(), watch.wake.clone());
                ShardReadiness::new(
                    Arc::new(Mutex::new(BreakerSet::new(
                        replicas.len(),
                        config.breaker,
                        Arc::clone(shard_metrics),
                        evidence,
                    ))),
                    Arc::new(AtomicBool::new(false)),
                    Arc::clone(&clock),
                )
            })
            .collect();
        let workers = receivers
            .into_iter()
            .zip(metrics.iter().map(Arc::clone))
            .enumerate()
            .map(|(shard, (rx, shard_metrics))| {
                let worker = ShardWorker {
                    name: Arc::clone(&names[shard]),
                    failures: failures.clone(),
                    refusal: failures.refusal(sink_name),
                    writer: Arc::clone(&writer),
                    endpoints: Arc::clone(&endpoints[shard]),
                    rx,
                    cfg: config,
                    budget: Arc::clone(&budget),
                    metrics: shard_metrics,
                    drain_deadline: drain_rx.clone(),
                    token_prefix: format!("{pipeline_name}-{nonce}-{shard}-"),
                    seed_base: seed,
                    clock: Arc::clone(&clock),
                    breakers: readiness[shard].breakers(),
                    holding: readiness[shard].holding(),
                };
                #[expect(
                    clippy::disallowed_methods,
                    reason = "`SinkPool::drain` awaits each worker, and the io runtime's shutdown ends any it did not"
                )]
                io.spawn(worker.run())
            })
            .collect();

        SinkPool {
            workers,
            drain_tx,
            metrics,
            names,
            clock,
            readiness,
            held: Box::new((writer, endpoints)),
        }
    }

    /// Each shard's readiness, in shard order.
    pub(crate) fn readiness(&self) -> Vec<ShardReadiness> {
        self.readiness.clone()
    }

    /// A pool around arbitrary worker handles, so the drain backstop can be
    /// tested against a worker that ignores its deadline.
    #[cfg(test)]
    pub(crate) fn from_workers(
        workers: Vec<JoinHandle<WorkerReport>>,
        drain_tx: watch::Sender<Option<Instant>>,
        metrics: Vec<Arc<SinkShardMetrics>>,
        clock: SharedClock,
    ) -> Self {
        let names = (0..workers.len())
            .map(|shard| {
                Arc::new(ShardName {
                    sink: Arc::from("test"),
                    shard: u32::try_from(shard).unwrap_or(u32::MAX),
                    replicas: Vec::new(),
                })
            })
            .collect();
        SinkPool {
            workers,
            drain_tx,
            metrics,
            names,
            clock,
            readiness: Vec::new(),
            held: Box::new(()),
        }
    }

    /// Drain the pool. Workers force-seal partial batches, then in-flight
    /// writes get until `deadline` before being aborted and abandoned.
    ///
    /// `deadline` runs on the pool's clock and counts as at most a year.
    /// A worker that does not stop by `deadline` is force-aborted
    /// `BACKSTOP_GRACE` later; its acknowledgments fail with it (so
    /// at-least-once holds and the data replays), but its counts are missing
    /// from the returned report. So the joins end as long as the I/O
    /// runtime can fire that deadline. The writer and its endpoints drop
    /// after the joins, outside that bound, so a client whose drop blocks
    /// holds the drain until it returns. Writers that block their thread on
    /// every I/O worker leave nothing to fire it, and the drain then does not
    /// return.
    ///
    /// Contract: the caller must have dropped every
    /// [`ShardQueues`](super::ShardQueues) clone first. Workers only enter
    /// their drain phase once their queue closes, or once the deadline is
    /// published while a clone is still held.
    pub(crate) async fn drain(self, deadline: Duration) -> DrainReport {
        let SinkPool {
            workers,
            drain_tx,
            metrics,
            names,
            clock,
            readiness: _,
            held,
        } = self;
        let deadline_at = deadline_after(clock.now(), deadline);
        let _ = drain_tx.send(Some(deadline_at));
        // Absolute, so joining the shards in sequence still bounds the whole
        // drain. One wedged shard spends the budget once, and the shards
        // behind it (long since finished) are joined immediately after.
        let hard_at = deadline_at + BACKSTOP_GRACE;
        let mut report = WorkerReport::default();
        let mut forced = 0usize;
        for (shard, mut handle) in workers.into_iter().enumerate() {
            let sink = &names[shard].sink;
            let joined = before(&*clock, hard_at, &mut handle).await;
            match joined {
                Some(Ok(r)) => report.absorb(r),
                Some(Err(join_err)) => {
                    tracing::error!(sink = %sink, shard, error = %join_err, "sink shard worker panicked");
                }
                None => {
                    handle.abort();
                    metrics[shard].drain_overrun();
                    // `hard_at` is absolute, which bounds the whole sequential
                    // join. It also means the first overrun spends the budget
                    // and every shard behind it times out instantly, however
                    // healthy. Only the first can be diagnosed as the culprit;
                    // the rest are collateral. The realistic cause (a writer
                    // blocking runtime threads) starves them all.
                    if forced == 0 {
                        tracing::error!(
                            sink = %sink,
                            shard,
                            grace = ?BACKSTOP_GRACE,
                            "sink shard worker did not return by the drain deadline and was \
                             force-aborted — a framework bug, not an operating condition. Its \
                             acknowledgments fail and that data replays after restart, but its \
                             flushed/abandoned counts are missing from the drain report."
                        );
                    } else {
                        tracing::error!(
                            sink = %sink,
                            shard,
                            "sink shard worker force-aborted: the drain budget was already spent \
                             by an earlier shard, so this one was given no time of its own. It \
                             may have been healthy. Same consequence — its acknowledgments fail \
                             and that data replays — but diagnose the first shard reported above."
                        );
                    }
                    forced += 1;
                }
            }
        }
        drop(held);
        DrainReport {
            flushed: report.flushed,
            abandoned: report.abandoned,
        }
    }
}

/// A short id separating process runs, embedded in every deduplication
/// token: `seed`, a [`fresh_seed`](crate::rng::fresh_seed), in hex.
///
/// Without it, tokens are `{pipeline}-{shard}-{seq}` with `seq` restarting
/// at 0 on every start. A restarted (or same-named concurrent) pipeline
/// reuses tokens still inside the server's deduplication window, and the
/// sink silently discards **new** rows while acknowledging them, losing data
/// wherever server-side dedup is enabled. With the nonce, in-session retries
/// still share their batch's token (idempotent), and crash replay lands
/// duplicate rows instead of losing them, as at-least-once requires.
///
/// A cross-run collision is improbable: two runs collide only when their
/// clocks agree in the low 40 bits, and within the deduplication window such
/// a collision discards new rows as above.
fn token_nonce(seed: u64) -> String {
    format!("{seed:x}")
}

#[cfg(all(test, not(loom)))]
mod nonce_tests {
    use super::token_nonce;
    use crate::rng::fresh_seed;

    #[test]
    fn nonces_differ_within_and_across_calls() {
        let a = token_nonce(fresh_seed());
        let b = token_nonce(fresh_seed());
        assert_ne!(a, b, "two pools in one process must not share tokens");
        assert!(!a.is_empty() && a.len() <= 16);
    }
}
