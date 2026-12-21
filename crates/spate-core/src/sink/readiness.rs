//! What a sink shard reads for `/readyz`.
//!
//! A shard reads its freshest evidence. While it writes, that is its
//! breakers, the rule `spate_sink_shard_healthy` follows. While it writes
//! nothing, that is its probe, which the runtime asks once the shard's last
//! write outcome is [`IDLE_AFTER`] old (ADR-0134).

use super::SinkProbeFn;
use super::breaker::BreakerSet;
use crate::clock::tokio::SharedClock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// How long a shard goes with no write outcome before a probe round asks it,
/// and the probe's pace while every sink reads ready.
pub(crate) const IDLE_AFTER: Duration = Duration::from_secs(30);

/// Wakes the readiness task when a shard's readiness changes. One per
/// pipeline, shared by every shard of every sink.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReadinessWake(Arc<Notify>);

impl ReadinessWake {
    pub(crate) fn wake(&self) {
        self.0.notify_one();
    }

    /// Resolves at the next [`wake`](Self::wake), or at once when one came
    /// since the last wait.
    pub(crate) async fn changed(&self) {
        self.0.notified().await;
    }
}

/// How a pool's shards report readiness: whether the sink has a probe, and
/// the pipeline's wake.
#[derive(Clone, Debug, Default)]
pub(crate) struct ShardWatch {
    pub(crate) probed: bool,
    pub(crate) wake: ReadinessWake,
}

/// One shard's evidence, kept in its [`BreakerSet`] under the lock its write
/// tasks already take.
#[derive(Debug)]
pub(crate) struct ShardEvidence {
    /// The last write outcome, or the last time a write found no replica to
    /// take it.
    last_outcome: Option<Instant>,
    last_success: Option<Instant>,
    /// The last probe verdict, stamped with the start of its round, and
    /// whether it covered the shard.
    verdict: Option<(Instant, bool)>,
    /// What the shard read when its evidence last changed.
    ready: bool,
    wake: ReadinessWake,
}

impl ShardEvidence {
    /// A shard with no evidence yet. A probed shard reads not ready until a
    /// round covers it or a write succeeds. A shard of a sink with no probe
    /// holds a covered verdict from `now`, so it reads ready until its
    /// breakers say otherwise.
    pub(crate) fn new(probed: bool, now: Instant, wake: ReadinessWake) -> Self {
        ShardEvidence {
            last_outcome: None,
            last_success: None,
            verdict: (!probed).then_some((now, true)),
            ready: !probed,
            wake,
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.ready
    }

    /// Whether a round that starts at `now` asks this shard.
    pub(crate) fn asked(&self, now: Instant, holding: bool, healthy: bool) -> bool {
        let idle = self
            .last_outcome
            .is_none_or(|at| now.saturating_duration_since(at) >= IDLE_AFTER);
        idle && (healthy || !holding)
    }

    pub(crate) fn outcome(&mut self, at: Instant, succeeded: bool, healthy: bool) {
        self.last_outcome = Some(at);
        if succeeded {
            self.last_success = Some(at);
        }
        self.settle(healthy);
    }

    /// A write found no replica to take it and waits. It produces no outcome
    /// while it waits, so it counts as one: the breakers decide over an
    /// earlier verdict.
    pub(crate) fn parked(&mut self, at: Instant, healthy: bool) {
        self.last_outcome = Some(at);
        self.settle(healthy);
    }

    pub(crate) fn verdict(&mut self, round_start: Instant, covered: bool, healthy: bool) {
        self.verdict = Some((round_start, covered));
        self.settle(healthy);
    }

    fn settle(&mut self, healthy: bool) {
        let ready = self.reads_ready(healthy);
        if ready != self.ready {
            self.ready = ready;
            self.wake.wake();
        }
    }

    /// The rule. An outcome at the verdict's instant counts as newer, since
    /// the verdict carries its round's start.
    fn reads_ready(&self, healthy: bool) -> bool {
        let Some(outcome) = self.last_outcome else {
            return self.verdict.is_some_and(|(_, covered)| covered);
        };
        match self.verdict {
            Some((at, covered)) if at > outcome => covered,
            Some((at, covered)) => healthy && (covered || self.last_success >= Some(at)),
            None => healthy && self.last_success.is_some(),
        }
    }
}

/// The runtime's handle on one shard: its breakers, and whether its worker
/// holds a sealed batch.
#[derive(Clone, Debug)]
pub(crate) struct ShardReadiness {
    breakers: Arc<Mutex<BreakerSet>>,
    holding: Arc<AtomicBool>,
    clock: SharedClock,
}

impl ShardReadiness {
    pub(crate) fn new(
        breakers: Arc<Mutex<BreakerSet>>,
        holding: Arc<AtomicBool>,
        clock: SharedClock,
    ) -> Self {
        ShardReadiness {
            breakers,
            holding,
            clock,
        }
    }

    /// A shard of `replicas` replicas with no pool behind it, on the
    /// runtime's clock.
    #[cfg(test)]
    pub(crate) fn detached(replicas: usize, probed: bool, wake: &ReadinessWake) -> Self {
        use crate::clock::tokio::SystemClock;
        use crate::metrics::{ComponentLabels, E2eBasis, SinkShardMetrics};
        let labels = ComponentLabels::new(
            spate_test::unique_name("test"),
            spate_test::unique_name("readiness"),
            "fake",
        );
        let names: Vec<String> = (0..replicas).map(|r| format!("r{r}")).collect();
        let metrics = Arc::new(SinkShardMetrics::new(&labels, 0, &names, E2eBasis::Ingest));
        let clock: SharedClock = Arc::new(SystemClock);
        let evidence = ShardEvidence::new(probed, clock.now(), wake.clone());
        ShardReadiness::new(
            Arc::new(Mutex::new(BreakerSet::new(
                replicas,
                super::config::BreakerSection::default(),
                metrics,
                evidence,
            ))),
            Arc::new(AtomicBool::new(false)),
            clock,
        )
    }

    pub(crate) fn breakers(&self) -> Arc<Mutex<BreakerSet>> {
        Arc::clone(&self.breakers)
    }

    pub(crate) fn holding(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.holding)
    }

    pub(crate) fn now(&self) -> Instant {
        self.clock.now()
    }

    pub(crate) fn ready(&self) -> bool {
        lock(&self.breakers).ready()
    }

    pub(crate) fn asked(&self, now: Instant) -> bool {
        let holding = self.holding.load(Ordering::Relaxed);
        lock(&self.breakers).asked(now, holding)
    }

    pub(crate) fn record_verdict(&self, round_start: Instant, covered: bool) {
        lock(&self.breakers).record_verdict(round_start, covered);
    }
}

/// The readiness side never panics under the breaker lock, so the write
/// tasks' `expect` on it cannot be poisoned from here.
fn lock(breakers: &Mutex<BreakerSet>) -> MutexGuard<'_, BreakerSet> {
    breakers.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One sink as the probe loop and the readiness task see it.
pub(crate) struct SinkReadiness {
    pub(crate) sink: String,
    pub(crate) probe: Option<SinkProbeFn>,
    pub(crate) shards: Vec<ShardReadiness>,
}

/// Every sink of a pipeline, with the wake its shards share.
#[derive(Default)]
pub(crate) struct Readiness {
    pub(crate) sinks: Vec<SinkReadiness>,
    pub(crate) wake: ReadinessWake,
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: Duration = Duration::from_secs(100);

    fn at(base: Instant, secs: f64) -> Instant {
        base + T0 + Duration::from_secs_f64(secs)
    }

    fn probed() -> (ShardEvidence, Instant) {
        let base = Instant::now();
        (
            ShardEvidence::new(true, base, ReadinessWake::default()),
            base,
        )
    }

    #[test]
    fn a_probed_shard_with_no_evidence_is_not_ready() {
        let (shard, _) = probed();
        assert!(!shard.ready());
        assert!(!shard.reads_ready(true));
    }

    #[test]
    fn an_unprobed_shard_with_no_evidence_is_ready() {
        let shard = ShardEvidence::new(false, Instant::now(), ReadinessWake::default());
        assert!(shard.ready());
        assert!(shard.reads_ready(true));
    }

    #[test]
    fn a_writing_shard_reads_its_breakers() {
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), true, true);
        shard.outcome(at(base, 1.0), true, true);
        assert!(shard.ready());
        shard.outcome(at(base, 2.0), false, false);
        assert!(!shard.ready(), "every replica open");
    }

    #[test]
    fn a_probe_answer_after_the_last_write_decides_the_shard() {
        let (mut shard, base) = probed();
        shard.outcome(at(base, 0.0), false, false);
        shard.verdict(at(base, 1.0), true, false);
        assert!(
            shard.ready(),
            "covered after the last write, breakers stale"
        );
        shard.verdict(at(base, 2.0), false, true);
        assert!(!shard.ready(), "uncovered after the last write");
    }

    #[test]
    fn a_success_after_an_uncovered_answer_makes_the_shard_ready() {
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), false, true);
        shard.outcome(at(base, 1.0), true, true);
        assert!(shard.ready());
    }

    #[test]
    fn a_failure_after_an_uncovered_answer_leaves_the_shard_not_ready() {
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), false, true);
        shard.outcome(at(base, 1.0), false, true);
        assert!(!shard.ready());
    }

    #[test]
    fn a_success_with_no_verdict_yet_makes_the_shard_ready() {
        let (mut shard, base) = probed();
        shard.outcome(at(base, 0.0), false, true);
        assert!(!shard.ready(), "a failed write does not vouch");
        shard.outcome(at(base, 1.0), true, true);
        assert!(shard.ready());
    }

    #[test]
    fn a_covered_shard_reads_not_ready_once_its_breakers_open() {
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), true, true);
        shard.outcome(at(base, 1.0), false, true);
        assert!(shard.ready(), "below the threshold the breakers decide");
        shard.outcome(at(base, 2.0), false, false);
        assert!(!shard.ready());
    }

    #[test]
    fn a_write_parked_on_open_breakers_outranks_a_covered_verdict() {
        let (mut shard, base) = probed();
        shard.outcome(at(base, 0.0), false, false);
        shard.verdict(at(base, 40.0), true, false);
        assert!(shard.ready(), "an idle shard reads its verdict");
        shard.parked(at(base, 50.0), false);
        assert!(
            !shard.ready(),
            "the breakers decide once a write waits on them"
        );
    }

    #[test]
    fn an_outcome_at_the_verdicts_instant_counts_as_newer() {
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), true, false);
        assert!(shard.ready());
        shard.outcome(at(base, 0.0), false, false);
        assert!(
            !shard.ready(),
            "the outcome outranks a verdict at its instant"
        );
        let (mut shard, base) = probed();
        shard.verdict(at(base, 0.0), false, true);
        shard.outcome(at(base, 0.0), true, true);
        assert!(shard.ready(), "a success at the verdict's instant vouches");
    }

    #[test]
    fn an_idle_shard_is_asked_from_30_seconds() {
        let (mut shard, base) = probed();
        assert!(shard.asked(at(base, 0.0), false, true), "no outcome yet");
        shard.outcome(at(base, 0.0), true, true);
        assert!(!shard.asked(at(base, 29.999), false, true));
        assert!(shard.asked(at(base, 30.0), false, true));
    }

    #[test]
    fn a_held_quarantined_shard_is_never_asked() {
        let (mut shard, base) = probed();
        shard.outcome(at(base, 0.0), false, false);
        assert!(!shard.asked(at(base, 3600.0), true, false));
        assert!(
            shard.asked(at(base, 30.0), false, false),
            "idle and quarantined"
        );
    }

    #[test]
    fn a_held_healthy_shard_with_no_outcome_is_asked_after_30_seconds() {
        let (mut shard, base) = probed();
        shard.outcome(at(base, 0.0), true, true);
        assert!(!shard.asked(at(base, 29.0), true, true));
        assert!(
            shard.asked(at(base, 30.0), true, true),
            "a write that hangs"
        );
    }

    /// Whether a wake is waiting, taking it.
    async fn woken(wake: &ReadinessWake) -> bool {
        tokio::time::timeout(Duration::ZERO, wake.changed())
            .await
            .is_ok()
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_readiness_change_wakes() {
        let wake = ReadinessWake::default();
        let base = Instant::now();
        let mut shard = ShardEvidence::new(true, base, wake.clone());
        shard.outcome(at(base, 0.0), false, true);
        assert!(!woken(&wake).await, "still not ready");
        shard.outcome(at(base, 1.0), true, true);
        assert!(woken(&wake).await, "ready");
        shard.outcome(at(base, 2.0), true, true);
        assert!(!woken(&wake).await, "a repeat outcome");
        shard.outcome(at(base, 3.0), false, false);
        assert!(woken(&wake).await, "not ready");
    }
}
