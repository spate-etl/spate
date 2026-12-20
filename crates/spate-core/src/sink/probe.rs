//! A sink's readiness probe: one round over every replica of every shard,
//! and the handle a round reports through.
//!
//! A sink reads ready while every shard has a replica that answers, the rule
//! the write path follows when it counts a shard as healthy (ADR-0139).

use super::{REPLICA_PROBE_TIMEOUT, REPLICAS_AT_ONCE, ShardWriter, SinkProbeFn};
use crate::error::SinkError;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// One round of a sink's readiness probe. The runtime hands a new one to each
/// round, and the probe reports through it as answers arrive.
///
/// [`covered`](Self::covered) lets the runtime mark the sink ready before the
/// round ends, and [`uncovered`](Self::uncovered) marks it not ready at once.
/// A probe that calls neither counts as covered when it ends `Ok`, and as
/// uncovered when it ends `Err` or has not answered within
/// [`CHECK_TIMEOUT`](super::CHECK_TIMEOUT). A round that called `covered`
/// stays covered when the runtime cuts it off at that bound, and reads
/// uncovered when it ends `Err`. Once a round calls `uncovered`, it stays
/// uncovered whatever it calls or returns after.
///
/// [`answered`](Self::answered) and [`failed`](Self::failed) name a replica.
/// The runtime logs a replica when it starts failing and when it answers
/// again, with the sink's name, the shard and the replica's label.
#[derive(Clone)]
pub struct ProbeRound(Option<Arc<RoundLog>>);

impl ProbeRound {
    /// A round that reports nowhere, for calling a probe outside a pipeline.
    #[must_use]
    pub fn unreported() -> Self {
        ProbeRound(None)
    }

    /// A round that reports to `log`.
    pub(crate) fn reporting(log: Arc<RoundLog>) -> Self {
        ProbeRound(Some(log))
    }

    /// Every shard of the sink has a replica that answered this round.
    pub fn covered(&self) {
        if let Some(log) = &self.0 {
            log.decide(true);
        }
    }

    /// Some shard of the sink has no replica left that can answer this round.
    pub fn uncovered(&self) {
        if let Some(log) = &self.0 {
            log.decide(false);
        }
    }

    /// The replica labelled `replica`, of shard `shard`, answered.
    pub fn answered(&self, shard: usize, replica: &str) {
        if let Some(log) = &self.0 {
            log.report(shard, replica, None);
        }
    }

    /// The replica labelled `replica`, of shard `shard`, failed with `error`.
    pub fn failed(&self, shard: usize, replica: &str, error: &SinkError) {
        if let Some(log) = &self.0 {
            log.report(shard, replica, Some(error));
        }
    }
}

impl std::fmt::Debug for ProbeRound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Some(log) => f.debug_tuple("ProbeRound").field(&log.sink).finish(),
            None => f.write_str("ProbeRound(unreported)"),
        }
    }
}

/// What one sink's probe reported in the round under way, and whether each
/// replica failed when a round last reported it.
pub(crate) struct RoundLog {
    sink: String,
    /// Woken when the round's decision changes.
    changed: Arc<tokio::sync::Notify>,
    state: Mutex<LogState>,
}

#[derive(Default)]
struct LogState {
    /// `Some(true)` once covered, `Some(false)` once uncovered. Uncovered
    /// holds over a later `covered`.
    decided: Option<bool>,
    /// Each replica reported this round, and whether it failed.
    this: BTreeMap<(usize, String), bool>,
    /// The same, for every replica a round has reported, each as its latest
    /// round left it.
    last: BTreeMap<(usize, String), bool>,
}

impl RoundLog {
    pub(crate) fn new(sink: String, changed: Arc<tokio::sync::Notify>) -> Self {
        RoundLog {
            sink,
            changed,
            state: Mutex::new(LogState::default()),
        }
    }

    /// Start a round: nothing decided or reported yet.
    pub(crate) fn begin(&self) {
        let mut state = lock(&self.state);
        state.decided = None;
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

    /// The round's decision so far.
    pub(crate) fn decided(&self) -> Option<bool> {
        lock(&self.state).decided
    }

    pub(crate) fn decide(&self, covered: bool) {
        let mut state = lock(&self.state);
        let decided = match state.decided {
            Some(false) => false,
            _ => covered,
        };
        if state.decided != Some(decided) {
            state.decided = Some(decided);
            drop(state);
            self.changed.notify_one();
        }
    }

    fn report(&self, shard: usize, replica: &str, error: Option<&SinkError>) {
        let key = (shard, replica.to_owned());
        let was_failing = {
            let mut state = lock(&self.state);
            let was = state.last.get(&key).copied();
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

/// Build a [`SinkProbeFn`] that probes every replica of every shard in
/// `shard_endpoints` (indexed `[shard][replica]`) via [`ShardWriter::probe`],
/// up to [`REPLICAS_AT_ONCE`] at a time. This is the readiness probe
/// [`SinkParts::with_probe`](crate::sink::SinkParts::with_probe) expects.
/// Back `writer` with an independent probe client set, never the insert
/// clients (see [`SinkParts::probe`](crate::sink::SinkParts)).
///
/// A round asks every replica and reports each answer to its
/// [`ProbeRound`]. It calls [`ProbeRound::covered`] once every shard has a
/// replica that answered, without waiting for the rest, and
/// [`ProbeRound::uncovered`] once some shard has no replica left to answer.
/// The round ends `Ok` when every shard is covered. Otherwise it ends with
/// the error of the last replica to fail in the first shard with no answer,
/// its class and source kept and its reason prefixed with the shard and the
/// replica: `shard <n> has no replica that answers; replica <label>:
/// <reason>`. A shard with no replica to probe ends the round `Fatal`.
///
/// A replica with no answer within [`REPLICA_PROBE_TIMEOUT`] of its own start
/// fails `Retryable`, as `did not answer within <seconds>s`. The probe sets
/// no bound on the round: the runtime ends each sink's round at
/// [`CHECK_TIMEOUT`](super::CHECK_TIMEOUT). With 32 asked at a time, one round
/// gets past at most 96 replicas that never answer.
///
/// Each round asks the replicas in the order [`AskOrder`] learns from the
/// rounds before.
///
/// `labels` names each replica, in the same `[shard][replica]` shape: pass
/// the labels the sink's metrics use.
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
            let asked = lock(&order).round();
            let (tally, opening) = Tally::new(&endpoints);
            opening.tell(&round);
            let tally = Arc::new(Mutex::new(tally));
            let asking = crate::task::try_at_once(
                "sink-probe-replica",
                REPLICAS_AT_ONCE,
                asked,
                |(shard, replica): (usize, usize)| {
                    lock(&order).started(shard, replica);
                    let writer = writer.clone();
                    let endpoints = Arc::clone(&endpoints);
                    let labels = Arc::clone(&labels);
                    let order = Arc::clone(&order);
                    let tally = Arc::clone(&tally);
                    let round = round.clone();
                    async move {
                        let probe = writer.probe(&endpoints[shard][replica]);
                        let answer = match tokio::time::timeout(REPLICA_PROBE_TIMEOUT, probe).await
                        {
                            Ok(answer) => answer,
                            Err(_) => Err(SinkError::retryable(format!(
                                "did not answer within {}s",
                                REPLICA_PROBE_TIMEOUT.as_secs()
                            ))),
                        };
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
                        change.tell(&round);
                        Ok::<(), Infallible>(())
                    }
                },
            );
            match asking.await {
                Ok(_) => lock(&tally).result(),
                Err(never) => match never {},
            }
        })
    })
}

/// A change in a round's decision, told to its [`ProbeRound`].
#[derive(Debug, PartialEq, Eq)]
enum Change {
    None,
    Covered,
    Uncovered,
}

impl Change {
    fn tell(&self, round: &ProbeRound) {
        match self {
            Change::None => {}
            Change::Covered => round.covered(),
            Change::Uncovered => round.uncovered(),
        }
    }
}

/// Which shards one round has covered, and the last failure of each shard
/// with no answer yet.
struct Tally {
    shards: Vec<ShardTally>,
    /// Shards with no answer yet.
    waiting: usize,
    /// Some shard has no replica left to answer.
    lost: bool,
}

struct ShardTally {
    answered: bool,
    /// Replicas not yet failed.
    left: usize,
    /// The last replica to fail while the shard had no answer.
    last_failure: Option<(String, SinkError)>,
}

impl Tally {
    /// A tally of `endpoints` with nothing asked, and what that already
    /// decides: a shard with no replica is lost, and no shard at all is
    /// covered.
    fn new<E>(endpoints: &[Vec<E>]) -> (Self, Change) {
        let shards: Vec<ShardTally> = endpoints
            .iter()
            .map(|replicas| ShardTally {
                answered: false,
                left: replicas.len(),
                last_failure: None,
            })
            .collect();
        let lost = shards.iter().any(|shard| shard.left == 0);
        let tally = Tally {
            waiting: shards.len(),
            shards,
            lost,
        };
        let change = if lost {
            Change::Uncovered
        } else if tally.waiting == 0 {
            Change::Covered
        } else {
            Change::None
        };
        (tally, change)
    }

    fn record(&mut self, shard: usize, label: &str, answer: Result<(), SinkError>) -> Change {
        let at = &mut self.shards[shard];
        match answer {
            Ok(()) => {
                if at.answered {
                    return Change::None;
                }
                at.answered = true;
                self.waiting -= 1;
                if self.waiting == 0 {
                    Change::Covered
                } else {
                    Change::None
                }
            }
            Err(error) => {
                at.left -= 1;
                if at.answered {
                    return Change::None;
                }
                at.last_failure = Some((label.to_owned(), error));
                if at.left == 0 && !self.lost {
                    self.lost = true;
                    Change::Uncovered
                } else {
                    Change::None
                }
            }
        }
    }

    /// The round's answer once every replica has reported.
    fn result(&mut self) -> Result<(), SinkError> {
        for (shard, at) in self.shards.iter_mut().enumerate() {
            if at.answered {
                continue;
            }
            return Err(match at.last_failure.take() {
                Some((label, error)) => error.map_reason(|reason| {
                    format!("shard {shard} has no replica that answers; replica {label}: {reason}")
                }),
                None => SinkError::fatal(format!("shard {shard} has no replica to probe")),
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

/// The order a round asks a sink's replicas in, learned from the rounds
/// before. [`endpoint_probe`] asks in it, and so can any check that asks
/// every replica of a store.
///
/// Each round asks first the replicas that answered when last asked, then
/// those not yet asked, then those that failed. Each shard starts at the
/// replica that answered first for it in the last round. A shard with no
/// answer in the last round starts one replica further on, so silent
/// replicas at the same index in every shard cost one round however many
/// shards there are. The replicas that failed start after the last of them a
/// round started on, so each is asked again in turn.
///
/// A round is [`round`](Self::round), then [`started`](Self::started) for
/// each replica as its request starts, and [`answered`](Self::answered) or
/// [`failed`](Self::failed) as it ends. A replica the round never started
/// keeps the state it had, so a caller that cuts a round off, or skips the
/// requests left past a deadline, calls nothing for them. `started` refers
/// to the replicas the latest `round` handed out.
///
/// ```
/// use spate_core::sink::AskOrder;
///
/// let mut order = AskOrder::new(&[vec!["a0", "a1"], vec!["b0", "b1"]]);
/// // A first round asks replica 0 of each shard first. Shard 0's replica 0
/// // fails and replica 1 answers; shard 1's replica 0 answers.
/// assert_eq!(order.round(), [(0, 0), (1, 0), (0, 1), (1, 1)]);
/// order.started(0, 0);
/// order.failed(0, 0);
/// order.started(1, 0);
/// order.answered(1, 0);
/// order.started(0, 1);
/// order.answered(0, 1);
/// // Each shard now starts at the replica that answered first for it. The
/// // replica the round never started is still not asked, and the failed
/// // one is asked last.
/// assert_eq!(order.round(), [(0, 1), (1, 0), (1, 1), (0, 0)]);
/// ```
///
/// # Panics
///
/// [`started`](Self::started), [`answered`](Self::answered) and
/// [`failed`](Self::failed) panic for a `(shard, replica)` outside the
/// `shard_endpoints` given to [`new`](Self::new), before they change
/// anything.
#[derive(Debug)]
pub struct AskOrder {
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
    /// Whether a round has been handed out yet.
    begun: bool,
    /// The last replica that failed before and that a round started on.
    resume_after: Option<(usize, usize)>,
}

impl AskOrder {
    /// The order for `shard_endpoints`, indexed `[shard][replica]`, with
    /// nothing asked yet.
    #[must_use]
    pub fn new<E>(shard_endpoints: &[Vec<E>]) -> Self {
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
            begun: false,
            resume_after: None,
        }
    }

    /// Start a round: every replica, as `(shard, replica)`, in the order to
    /// ask them.
    pub fn round(&mut self) -> Vec<(usize, usize)> {
        if self.begun {
            for (start, first) in self.start.iter_mut().zip(&mut self.first_answer) {
                *start = first.take().unwrap_or(start.wrapping_add(1));
            }
        }
        self.begun = true;
        let mut asked = self.in_order(Last::Answered);
        asked.extend(self.in_order(Last::Unknown));
        let failed: Vec<(usize, usize)> = self
            .last
            .iter()
            .enumerate()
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

    /// The replicas whose last state is `class`, replica-major from each
    /// shard's start.
    fn in_order(&self, class: Last) -> Vec<(usize, usize)> {
        let mut places = Vec::new();
        for step in 0..self.widest {
            for (shard, last) in self.last.iter().enumerate() {
                let replicas = last.len();
                if step >= replicas {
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
    pub fn started(&mut self, shard: usize, replica: usize) {
        if self.failed_before[shard][replica] {
            self.resume_after = Some((shard, replica));
        }
    }

    /// The replica answered.
    pub fn answered(&mut self, shard: usize, replica: usize) {
        self.last[shard][replica] = Last::Answered;
        self.first_answer[shard].get_or_insert(replica);
    }

    /// The replica failed, or had no answer within the caller's bound.
    pub fn failed(&mut self, shard: usize, replica: usize) {
        self.last[shard][replica] = Last::Failed;
    }
}

#[cfg(test)]
mod tests;
