//! A sink's readiness probe: one round over every replica of each shard the
//! round asks, and the handle a round reports through.
//!
//! An asked shard reads ready while it has a replica that answers, the rule
//! the write path follows when it counts a shard as healthy (ADR-0134).

use super::readiness::ShardReadiness;
use super::{REPLICA_PROBE_TIMEOUT, REPLICAS_AT_ONCE, ShardWriter, SinkProbeFn};
use crate::clock::tokio::{Clock, SharedClock, SystemClock, before};
use crate::error::SinkError;
use crate::metrics::SinkProbeMetrics;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::time::Instant;

/// One round of a sink's readiness probe. The runtime hands a new one to each
/// round, and the probe reports through it as answers arrive.
///
/// A round asks some of the sink's shards: those with no write outcome for
/// 30 seconds, unless the shard holds a sealed batch and no replica is
/// `Closed`. A shard that writes reads its breakers, and
/// the round leaves it alone. [`asks`](Self::asks) says which.
///
/// [`covered`](Self::covered) marks an asked shard ready, and
/// [`uncovered`](Self::uncovered) marks it not ready, each at once. An asked
/// shard the probe leaves undecided counts as covered when the probe ends
/// `Ok`, and as uncovered when it ends `Err` or has not answered within
/// [`CHECK_TIMEOUT`](super::CHECK_TIMEOUT). A shard covered before the
/// runtime cuts the round off stays covered. Once a round calls `uncovered`
/// for a shard, the shard stays uncovered whatever the round calls or
/// returns after. A decision for a shard the round does not ask, or past the
/// sink's last shard, is dropped.
///
/// [`answered`](Self::answered) and [`failed`](Self::failed) name a replica.
/// The runtime logs a replica when it starts failing and when it answers
/// again, with the sink's name, the shard and the replica's label. While a
/// replica of an asked shard fails, `spate_sink_replica_probe_failing` reads 1
/// for it. The gauge reads 0 once the replica answers, or once a round does
/// not ask its shard.
#[derive(Clone)]
pub struct ProbeRound {
    /// Where the round reports, `None` for one that reports nowhere.
    log: Option<Arc<RoundLog>>,
    /// The clock each replica's [`REPLICA_PROBE_TIMEOUT`] runs on.
    clock: SharedClock,
}

impl ProbeRound {
    /// A round that reports nowhere and asks every shard, for calling a probe
    /// outside a pipeline.
    #[must_use]
    pub fn unreported() -> Self {
        ProbeRound {
            log: None,
            clock: Arc::new(SystemClock),
        }
    }

    /// A round that reports to `log`.
    pub(crate) fn reporting(log: Arc<RoundLog>) -> Self {
        ProbeRound {
            log: Some(log),
            clock: Arc::new(SystemClock),
        }
    }

    /// This round with each replica's bound on `clock`, so a test moves it by
    /// hand.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn with_io_clock(self, clock: SharedClock) -> Self {
        ProbeRound { clock, ..self }
    }

    /// A round over `shards` shards that asks every one and records what the
    /// probe decides for each, for a test to read.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    #[must_use]
    pub fn recorded(shards: usize) -> (Self, RoundRecord) {
        let log = Arc::new(RoundLog::detached("recorded".into(), vec![true; shards]));
        (ProbeRound::reporting(Arc::clone(&log)), RoundRecord(log))
    }

    /// Whether this round asks shard `shard`. An unreported round asks every
    /// shard.
    #[must_use]
    pub fn asks(&self, shard: usize) -> bool {
        self.log.as_ref().is_none_or(|log| log.asks(shard))
    }

    /// The sink's shard count, when the round knows it.
    pub(crate) fn shard_count(&self) -> Option<usize> {
        self.log.as_ref().map(|log| log.shard_count())
    }

    /// Shard `shard` has a replica that answered this round.
    pub fn covered(&self, shard: usize) {
        if let Some(log) = &self.log {
            log.decide(shard, true);
        }
    }

    /// Shard `shard` has no replica left that can answer this round.
    pub fn uncovered(&self, shard: usize) {
        if let Some(log) = &self.log {
            log.decide(shard, false);
        }
    }

    /// The replica labelled `replica`, of shard `shard`, answered. The label
    /// is one of the sink's
    /// [`replica_labels`](crate::sink::SinkParts::replica_labels): another
    /// label reaches the log and no metric.
    pub fn answered(&self, shard: usize, replica: &str) {
        if let Some(log) = &self.log {
            log.report(shard, replica, None);
        }
    }

    /// The replica labelled `replica`, of shard `shard`, failed with `error`.
    /// The label is one of the sink's, as for [`answered`](Self::answered).
    pub fn failed(&self, shard: usize, replica: &str, error: &SinkError) {
        if let Some(log) = &self.log {
            log.report(shard, replica, Some(error));
        }
    }
}

impl std::fmt::Debug for ProbeRound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.log {
            Some(log) => f.debug_tuple("ProbeRound").field(&log.sink).finish(),
            None => f.write_str("ProbeRound(unreported)"),
        }
    }
}

/// What a [`ProbeRound::recorded`] round decided for each shard.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
#[derive(Clone)]
pub struct RoundRecord(Arc<RoundLog>);

#[cfg(any(test, feature = "testing"))]
impl RoundRecord {
    /// `Some(true)` once the round covered `shard`, `Some(false)` once it
    /// uncovered it, and `None` while undecided.
    #[must_use]
    pub fn decided(&self, shard: usize) -> Option<bool> {
        self.0.shard_decided(shard)
    }
}

#[cfg(any(test, feature = "testing"))]
impl std::fmt::Debug for RoundRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RoundRecord").field(&self.0.sink).finish()
    }
}

/// What one sink's probe reported in the round under way, and whether each
/// replica failed when a round last reported it.
pub(crate) struct RoundLog {
    sink: String,
    /// Each shard's readiness, which takes the round's verdicts. Empty for a
    /// round that only records them.
    shards: Vec<ShardReadiness>,
    shard_count: usize,
    /// The sink's probe gauges. `None` for a sink with no probe, and for a
    /// round that only records.
    metrics: Option<SinkProbeMetrics>,
    state: Mutex<LogState>,
}

struct LogState {
    /// The instant the round started, which stamps its verdicts. `None` for
    /// a log that passes no verdict on.
    start: Option<Instant>,
    /// Which shards the round asks.
    asked: Vec<bool>,
    /// Each shard's decision: `Some(true)` once covered, `Some(false)` once
    /// uncovered. Uncovered holds over a later `covered`.
    decided: Vec<Option<bool>>,
    /// Each replica reported this round, and whether it failed.
    this: BTreeMap<(usize, String), bool>,
    /// The same, for every replica a round has reported, each as its latest
    /// round left it.
    last: BTreeMap<(usize, String), bool>,
}

impl LogState {
    fn new(shards: usize) -> Self {
        LogState {
            start: None,
            asked: vec![false; shards],
            decided: vec![None; shards],
            this: BTreeMap::new(),
            last: BTreeMap::new(),
        }
    }
}

impl RoundLog {
    /// The log of `sink`, whose round verdicts go to `shards` and whose
    /// replica answers go to `metrics`.
    pub(crate) fn new(
        sink: String,
        shards: Vec<ShardReadiness>,
        metrics: Option<SinkProbeMetrics>,
    ) -> Self {
        let shard_count = shards.len();
        RoundLog {
            sink,
            shards,
            shard_count,
            metrics,
            state: Mutex::new(LogState::new(shard_count)),
        }
    }

    /// A log that records its round's decisions and passes them nowhere, with
    /// a round under way that asks `asked`.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn detached(sink: String, asked: Vec<bool>) -> Self {
        let shard_count = asked.len();
        let mut state = LogState::new(shard_count);
        state.asked = asked;
        RoundLog {
            sink,
            shards: Vec::new(),
            shard_count,
            metrics: None,
            state: Mutex::new(state),
        }
    }

    pub(crate) fn shard_count(&self) -> usize {
        self.shard_count
    }

    /// Start a round at `start` that asks `asked`: nothing decided or
    /// reported yet. The gauges of a shard it does not ask read 0, since the
    /// shard's breakers speak for its replicas.
    pub(crate) fn begin(&self, start: Instant, asked: Vec<bool>) {
        let mut state = lock(&self.state);
        if let Some(metrics) = &self.metrics {
            for (shard, _) in asked.iter().enumerate().filter(|(_, asked)| !**asked) {
                metrics.clear(shard);
            }
        }
        state.start = Some(start);
        state.decided = vec![None; asked.len()];
        state.asked = asked;
        state.this.clear();
    }

    /// End a round. A replica it reported keeps its new state, and one it did
    /// not reach keeps the state it had, so a replica warns once when it
    /// starts failing however many rounds pass before it is asked again.
    pub(crate) fn end(&self) {
        let mut state = lock(&self.state);
        let this = std::mem::take(&mut state.this);
        state.last.extend(this);
    }

    fn asks(&self, shard: usize) -> bool {
        lock(&self.state).asked.get(shard).copied().unwrap_or(false)
    }

    /// The round's decision for `shard` so far.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn shard_decided(&self, shard: usize) -> Option<bool> {
        lock(&self.state).decided.get(shard).copied().flatten()
    }

    /// The round's decision over every shard it asks: not covered once any is
    /// uncovered, and covered once every one is covered.
    pub(crate) fn decided(&self) -> Option<bool> {
        let state = lock(&self.state);
        let mut covered = true;
        for (asked, decided) in state.asked.iter().zip(&state.decided) {
            match (asked, decided) {
                (false, _) | (true, Some(true)) => {}
                (true, Some(false)) => return Some(false),
                (true, None) => covered = false,
            }
        }
        covered.then_some(true)
    }

    /// Settle every shard the round asks and left undecided as `covered`, and
    /// pass each asked shard's final decision to its readiness.
    pub(crate) fn settle(&self, covered: bool) {
        let (start, decided) = {
            let mut state = lock(&self.state);
            let LogState { asked, decided, .. } = &mut *state;
            for (asked, decided) in asked.iter().zip(decided.iter_mut()) {
                if *asked && decided.is_none() {
                    *decided = Some(covered);
                }
            }
            (state.start, state.decided.clone())
        };
        let Some(start) = start else {
            return;
        };
        for (shard, decided) in self.shards.iter().zip(decided) {
            if let Some(covered) = decided {
                shard.record_verdict(start, covered);
            }
        }
    }

    pub(crate) fn decide(&self, shard: usize, covered: bool) {
        // The log's lock is released before the shard's breaker lock is taken.
        let verdict = {
            let mut state = lock(&self.state);
            if !state.asked.get(shard).copied().unwrap_or(false) {
                return;
            }
            let decided = match state.decided[shard] {
                Some(false) => false,
                _ => covered,
            };
            if state.decided[shard] == Some(decided) {
                return;
            }
            state.decided[shard] = Some(decided);
            (state.start, decided)
        };
        if let (Some(start), Some(target)) = (verdict.0, self.shards.get(shard)) {
            target.record_verdict(start, verdict.1);
        }
    }

    fn report(&self, shard: usize, replica: &str, error: Option<&SinkError>) {
        let key = (shard, replica.to_owned());
        let was_failing = {
            let mut state = lock(&self.state);
            let was = state.last.get(&key).copied();
            // Under the lock, so a report that lands as the next round begins
            // cannot set the gauge of a shard that round has cleared.
            if let Some(metrics) = &self.metrics
                && state.asked.get(shard).copied().unwrap_or(false)
            {
                metrics.set_failing(shard, replica, error.is_some());
            }
            state.this.insert(key, error.is_some());
            was
        };
        match (was_failing, error) {
            (Some(true), None) => {
                tracing::info!(
                    sink = %self.sink,
                    shard,
                    replica = %replica,
                    "sink replica answers its readiness probe again"
                );
            }
            (Some(false) | None, Some(error)) => {
                tracing::warn!(
                    sink = %self.sink,
                    shard,
                    replica = %replica,
                    error = %crate::error::chain(error),
                    "sink replica failed its readiness probe"
                );
            }
            _ => {}
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Build a [`SinkProbeFn`] that probes the replicas of each shard in
/// `shard_endpoints` (indexed `[shard][replica]`) via [`ShardWriter::probe`],
/// up to [`REPLICAS_AT_ONCE`] at a time. This is the readiness probe
/// [`SinkParts::with_probe`](crate::sink::SinkParts::with_probe) expects.
/// `shard_endpoints` has the shape of the sink's write endpoints, one entry
/// per shard. Back `writer` with an independent probe client set, never the
/// insert clients (see [`SinkParts::probe`](crate::sink::SinkParts)). For
/// shards that write through one shared client, use
/// [`shared_endpoint_probe`].
///
/// A round asks every replica of each shard its [`ProbeRound`] asks, and
/// reports each answer to it. It calls [`ProbeRound::covered`] for a shard
/// once one of its replicas answers, without waiting for the rest, and
/// [`ProbeRound::uncovered`] once the shard has no replica left to answer.
/// The round ends `Ok` when every asked shard is covered. Otherwise it ends
/// with the error of the last replica to fail in the first asked shard with
/// no answer, its class and source kept and its reason prefixed with the
/// shard and the replica: `shard <n> has no replica that answers; replica
/// <label>: <reason>`. An asked shard with no replica to probe, in
/// `shard_endpoints` or past its end, is uncovered and ends the round
/// `Fatal`.
///
/// A replica with no answer within [`REPLICA_PROBE_TIMEOUT`] of its own start
/// fails `Retryable`, as `did not answer within <seconds>s`. The probe sets
/// no bound on the round: the runtime ends each sink's round at
/// [`CHECK_TIMEOUT`](super::CHECK_TIMEOUT). With 32 asked at a time, one round
/// gets past at most 96 replicas that never answer.
///
/// Each round asks first the replicas that answered when last asked, then
/// those not yet asked, then those that failed. Each shard starts at the
/// replica that answered first for it in the last round that asked it. A
/// shard with no answer in that round starts one replica further on, so
/// silent replicas at the same index in every shard cost one round however
/// many shards there are. The replicas that failed start after the last of
/// them a round started on, so each is asked again in turn.
///
/// `labels` names each replica, in the same `[shard][replica]` shape: pass
/// the labels the sink's metrics use, which also select the replica's
/// `spate_sink_replica_probe_failing` series.
///
/// # Panics
///
/// When `labels` does not have the shape of `shard_endpoints`. The returned
/// probe panics when polled outside a tokio runtime, or on one without its
/// timer enabled, since each replica's probe runs as a task under a timeout.
pub fn endpoint_probe<W>(
    writer: W,
    shard_endpoints: Arc<Vec<Vec<W::Endpoint>>>,
    labels: Vec<Vec<String>>,
) -> SinkProbeFn
where
    W: ShardWriter + Clone,
{
    if let Some(mismatch) = super::bundle::label_shape_mismatch("labels", &labels, &shard_endpoints)
    {
        panic!("endpoint_probe: {mismatch}");
    }
    let labels = Arc::new(labels);
    let order = Arc::new(Mutex::new(AskOrder::new(&shard_endpoints)));
    Box::new(move |round: ProbeRound| {
        let writer = writer.clone();
        let endpoints = Arc::clone(&shard_endpoints);
        let labels = Arc::clone(&labels);
        let order = Arc::clone(&order);
        Box::pin(async move {
            let asks: Vec<bool> = (0..endpoints.len()).map(|s| round.asks(s)).collect();
            let places = lock(&order).round(&asks);
            let (tally, opening) = Tally::new(&endpoints, &asks);
            for change in opening {
                change.tell(&round);
            }
            let outside = asked_outside(&round, endpoints.len());
            for &shard in &outside {
                round.uncovered(shard);
            }
            let tally = Arc::new(Mutex::new(tally));
            let asking = crate::task::try_at_once(
                "sink-probe-replica",
                REPLICAS_AT_ONCE,
                places,
                |(shard, replica): (usize, usize)| {
                    lock(&order).started(shard, replica);
                    let writer = writer.clone();
                    let endpoints = Arc::clone(&endpoints);
                    let labels = Arc::clone(&labels);
                    let order = Arc::clone(&order);
                    let tally = Arc::clone(&tally);
                    let round = round.clone();
                    async move {
                        let asked = writer.probe(&endpoints[shard][replica]);
                        let answer = asked_within_bound(&*round.clock, asked).await;
                        if answer.is_ok() {
                            lock(&order).answered(shard, replica);
                        } else {
                            lock(&order).failed(shard, replica);
                        }
                        let label = &labels[shard][replica];
                        match &answer {
                            Ok(()) => round.answered(shard, label),
                            Err(error) => round.failed(shard, label, error),
                        }
                        let change = lock(&tally).record(shard, label, answer);
                        if let Some(change) = change {
                            change.tell(&round);
                        }
                        Ok::<(), Infallible>(())
                    }
                },
            );
            match asking.await {
                Ok(_) => {}
                Err(never) => match never {},
            }
            lock(&tally).result()?;
            none_outside(&outside)
        })
    })
}

/// Build a [`SinkProbeFn`] for a sink whose `shards` shards all write through
/// one client: a round probes `endpoint` once via [`ShardWriter::probe`] and
/// answers for every shard it asks. `label` names the endpoint in the logs and
/// selects its `spate_sink_replica_probe_failing` series, so pass the label
/// the sink's metrics use.
///
/// The answer reaches each asked shard: [`ProbeRound::covered`] when the
/// endpoint answers within [`REPLICA_PROBE_TIMEOUT`], and
/// [`ProbeRound::uncovered`] when it fails or does not, so one failed
/// answer warns once for each asked shard. The round ends as
/// [`endpoint_probe`]'s does: `Ok`, or the endpoint's error for the first
/// asked shard, `shard <n> has no replica that answers; replica <label>:
/// <reason>`. A round that asks no shard probes nothing and ends `Ok`. An
/// asked shard past `shards` is uncovered and ends the round `Fatal`.
///
/// # Panics
///
/// The returned probe panics when polled outside a tokio runtime, or on one
/// without its timer enabled.
pub fn shared_endpoint_probe<W: ShardWriter>(
    writer: W,
    endpoint: W::Endpoint,
    label: String,
    shards: usize,
) -> SinkProbeFn {
    let shared = Arc::new((writer, endpoint, label));
    Box::new(move |round: ProbeRound| {
        let shared = Arc::clone(&shared);
        Box::pin(async move {
            let (writer, endpoint, label) = &*shared;
            let asked: Vec<usize> = (0..shards).filter(|&s| round.asks(s)).collect();
            let outside = asked_outside(&round, shards);
            for &shard in &outside {
                round.uncovered(shard);
            }
            let Some(&first) = asked.first() else {
                return none_outside(&outside);
            };
            let answer = asked_within_bound(&*round.clock, writer.probe(endpoint)).await;
            for &shard in &asked {
                match &answer {
                    Ok(()) => {
                        round.answered(shard, label);
                        round.covered(shard);
                    }
                    Err(error) => {
                        round.failed(shard, label, error);
                        round.uncovered(shard);
                    }
                }
            }
            answer.map_err(|error| no_answer(first, label, error))?;
            none_outside(&outside)
        })
    })
}

/// The shards `round` asks past the `shards` a probe has endpoints for.
fn asked_outside(round: &ProbeRound, shards: usize) -> Vec<usize> {
    round.shard_count().map_or(Vec::new(), |count| {
        (shards..count).filter(|&s| round.asks(s)).collect()
    })
}

fn no_replica(shard: usize) -> SinkError {
    SinkError::fatal(format!("shard {shard} has no replica to probe"))
}

/// The round's end once every shard it could probe answered: `Ok`, or
/// [`no_replica`] for the first asked shard the probe has no endpoints for.
fn none_outside(outside: &[usize]) -> Result<(), SinkError> {
    outside
        .first()
        .map_or(Ok(()), |&shard| Err(no_replica(shard)))
}

/// `shard` has no replica that answers, and `error` is from the last one
/// that failed, named by `label`. The class and source are kept.
fn no_answer(shard: usize, label: &str, error: SinkError) -> SinkError {
    error.map_reason(|reason| {
        format!("shard {shard} has no replica that answers; replica {label}: {reason}")
    })
}

/// `probe`'s answer, or a `Retryable` failure once it has not answered within
/// [`REPLICA_PROBE_TIMEOUT`] on `clock`.
async fn asked_within_bound<C: Clock + ?Sized>(
    clock: &C,
    probe: impl std::future::Future<Output = Result<(), SinkError>>,
) -> Result<(), SinkError> {
    match before(clock, clock.now() + REPLICA_PROBE_TIMEOUT, probe).await {
        Some(answer) => answer,
        None => Err(SinkError::retryable(format!(
            "did not answer within {}s",
            REPLICA_PROBE_TIMEOUT.as_secs()
        ))),
    }
}

/// A shard's decision in a round, told to its [`ProbeRound`].
#[derive(Debug, PartialEq, Eq)]
enum Change {
    Covered(usize),
    Uncovered(usize),
}

impl Change {
    fn tell(&self, round: &ProbeRound) {
        match *self {
            Change::Covered(shard) => round.covered(shard),
            Change::Uncovered(shard) => round.uncovered(shard),
        }
    }
}

/// Which asked shards one round has covered, and the last failure of each
/// asked shard with no answer yet.
struct Tally {
    shards: Vec<ShardTally>,
}

struct ShardTally {
    asked: bool,
    answered: bool,
    /// Replicas not yet failed.
    left: usize,
    /// The last replica to fail while the shard had no answer.
    last_failure: Option<(String, SinkError)>,
}

impl Tally {
    /// A tally of `endpoints` with the shards in `asks` asked and nothing
    /// answered, and what that already decides: an asked shard with no
    /// replica is lost.
    fn new<E>(endpoints: &[Vec<E>], asks: &[bool]) -> (Self, Vec<Change>) {
        let shards: Vec<ShardTally> = endpoints
            .iter()
            .zip(asks)
            .map(|(replicas, &asked)| ShardTally {
                asked,
                answered: false,
                left: replicas.len(),
                last_failure: None,
            })
            .collect();
        let lost = shards
            .iter()
            .enumerate()
            .filter(|(_, shard)| shard.asked && shard.left == 0)
            .map(|(shard, _)| Change::Uncovered(shard))
            .collect();
        (Tally { shards }, lost)
    }

    fn record(
        &mut self,
        shard: usize,
        label: &str,
        answer: Result<(), SinkError>,
    ) -> Option<Change> {
        let at = &mut self.shards[shard];
        match answer {
            Ok(()) => {
                if at.answered {
                    return None;
                }
                at.answered = true;
                Some(Change::Covered(shard))
            }
            Err(error) => {
                at.left -= 1;
                if at.answered {
                    return None;
                }
                at.last_failure = Some((label.to_owned(), error));
                (at.left == 0).then_some(Change::Uncovered(shard))
            }
        }
    }

    /// The round's answer once every asked replica has reported.
    fn result(&mut self) -> Result<(), SinkError> {
        for (shard, at) in self.shards.iter_mut().enumerate() {
            if !at.asked || at.answered {
                continue;
            }
            return Err(match at.last_failure.take() {
                Some((label, error)) => no_answer(shard, &label, error),
                None => no_replica(shard),
            });
        }
        Ok(())
    }
}

/// What a replica did the last time a round asked it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Last {
    Unknown,
    Answered,
    Failed,
}

/// The order [`endpoint_probe`] asks a sink's replicas in, learned from the
/// rounds before, as its rustdoc states.
///
/// A round is [`round`](Self::round), then [`started`](Self::started) for
/// each replica as its request starts, and [`answered`](Self::answered) or
/// [`failed`](Self::failed) as it ends. A replica the round never started
/// keeps the state it had, so a caller that cuts a round off, or skips the
/// requests left past a deadline, calls nothing for them. `started` refers
/// to the replicas the latest `round` handed out.
///
/// # Panics
///
/// [`started`](Self::started), [`answered`](Self::answered) and
/// [`failed`](Self::failed) panic for a `(shard, replica)` outside the
/// `shard_endpoints` given to [`new`](Self::new), before they change
/// anything.
#[derive(Debug)]
struct AskOrder {
    last: Vec<Vec<Last>>,
    /// Which replicas the latest round handed out as failed before.
    failed_before: Vec<Vec<bool>>,
    /// The most replicas any shard has.
    widest: usize,
    /// The replica index each shard's answered and unknown replicas start
    /// from this round.
    start: Vec<usize>,
    /// The replica that answered first for each shard in the round under
    /// way.
    first_answer: Vec<Option<usize>>,
    /// Whether a round has asked each shard yet.
    begun: Vec<bool>,
    /// The last replica that failed before and that a round started on.
    resume_after: Option<(usize, usize)>,
}

impl AskOrder {
    /// The order for `shard_endpoints`, indexed `[shard][replica]`, with
    /// nothing asked yet.
    #[must_use]
    fn new<E>(shard_endpoints: &[Vec<E>]) -> Self {
        let endpoints = shard_endpoints;
        AskOrder {
            last: endpoints
                .iter()
                .map(|replicas| vec![Last::Unknown; replicas.len()])
                .collect(),
            failed_before: endpoints
                .iter()
                .map(|replicas| vec![false; replicas.len()])
                .collect(),
            widest: endpoints.iter().map(Vec::len).max().unwrap_or(0),
            start: vec![0; endpoints.len()],
            first_answer: vec![None; endpoints.len()],
            begun: vec![false; endpoints.len()],
            resume_after: None,
        }
    }

    /// Start a round: every replica of each shard `asks` marks, as
    /// `(shard, replica)`, in the order to ask them. A shard the round does
    /// not ask keeps its place for the next round that does.
    fn round(&mut self, asks: &[bool]) -> Vec<(usize, usize)> {
        for (shard, &asked) in asks.iter().enumerate() {
            if asked && self.begun[shard] {
                let start = &mut self.start[shard];
                *start = self.first_answer[shard]
                    .take()
                    .unwrap_or(start.wrapping_add(1));
            }
        }
        for (begun, &asked) in self.begun.iter_mut().zip(asks) {
            *begun |= asked;
        }
        let mut asked = self.in_order(Last::Answered, asks);
        asked.extend(self.in_order(Last::Unknown, asks));
        let failed: Vec<(usize, usize)> = self
            .last
            .iter()
            .enumerate()
            .filter(|(shard, _)| asks[*shard])
            .flat_map(|(shard, last)| {
                last.iter()
                    .enumerate()
                    .filter(|(_, last)| **last == Last::Failed)
                    .map(move |(replica, _)| (shard, replica))
            })
            .collect();
        for (flags, last) in self.failed_before.iter_mut().zip(&self.last) {
            for (flag, last) in flags.iter_mut().zip(last) {
                *flag = *last == Last::Failed;
            }
        }
        let start = failed
            .iter()
            .position(|&place| Some(place) > self.resume_after)
            .unwrap_or(0);
        asked.extend_from_slice(&failed[start..]);
        asked.extend_from_slice(&failed[..start]);
        asked
    }

    /// The replicas of each shard `asks` marks whose last state is `class`,
    /// replica-major from each shard's start.
    fn in_order(&self, class: Last, asks: &[bool]) -> Vec<(usize, usize)> {
        let mut places = Vec::new();
        for step in 0..self.widest {
            for (shard, last) in self.last.iter().enumerate() {
                let replicas = last.len();
                if step >= replicas || !asks[shard] {
                    continue;
                }
                let replica = self.start[shard].wrapping_add(step) % replicas;
                if last[replica] == class {
                    places.push((shard, replica));
                }
            }
        }
        places
    }

    /// The round started asking the replica.
    fn started(&mut self, shard: usize, replica: usize) {
        if self.failed_before[shard][replica] {
            self.resume_after = Some((shard, replica));
        }
    }

    /// The replica answered.
    fn answered(&mut self, shard: usize, replica: usize) {
        self.last[shard][replica] = Last::Answered;
        self.first_answer[shard].get_or_insert(replica);
    }

    /// The replica failed, or had no answer within the caller's bound.
    fn failed(&mut self, shard: usize, replica: usize) {
        self.last[shard][replica] = Last::Failed;
    }
}

#[cfg(test)]
mod tests;
