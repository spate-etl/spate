//! `endpoint_probe` over a scripted writer.

use super::*;
use crate::clock::tokio::{Stopwatch, SystemClock, TestClock};
use crate::error::ErrorClass;
use crate::hash::FastSet;
use crate::sink::{SealedBatch, default_replica_labels};
use spate_test::HANG;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

type Place = (usize, usize);

/// A writer whose probe of each `(shard, replica)` waits 1 ms, then answers,
/// fails or never answers, and counts the probes in flight. The silent and
/// failing places can change between rounds.
#[derive(Clone, Default)]
struct ProbeScript {
    silent: Arc<Mutex<FastSet<Place>>>,
    failing: Arc<Mutex<FastSet<Place>>>,
    running: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    asked: Arc<Mutex<Vec<Place>>>,
}

impl ProbeScript {
    fn silent(self, places: impl IntoIterator<Item = Place>) -> Self {
        *self.silent.lock().unwrap() = places.into_iter().collect();
        self
    }

    fn failing(self, places: impl IntoIterator<Item = Place>) -> Self {
        *self.failing.lock().unwrap() = places.into_iter().collect();
        self
    }

    /// The places asked since the last call, in the order they started.
    fn take_asked(&self) -> Vec<Place> {
        std::mem::take(&mut *self.asked.lock().unwrap())
    }
}

impl ShardWriter for ProbeScript {
    type Endpoint = Place;

    async fn write_batch(&self, _: &Place, _: &SealedBatch) -> Result<(), SinkError> {
        Ok(())
    }

    async fn probe(&self, at: &Place) -> Result<(), SinkError> {
        self.asked.lock().unwrap().push(*at);
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1)).await;
        let silent = self.silent.lock().unwrap().contains(at);
        if silent {
            std::future::pending::<()>().await;
        }
        self.running.fetch_sub(1, Ordering::SeqCst);
        if self.failing.lock().unwrap().contains(at) {
            return Err(SinkError::retryable(format!("replica {at:?} refused")));
        }
        Ok(())
    }
}

fn places(shards: usize, replicas: usize) -> Arc<Vec<Vec<Place>>> {
    Arc::new(
        (0..shards)
            .map(|shard| (0..replicas).map(|replica| (shard, replica)).collect())
            .collect(),
    )
}

/// A probe of `endpoints`, each replica labelled `r-{shard}-{replica}`.
fn probe_of(writer: ProbeScript, endpoints: Arc<Vec<Vec<Place>>>) -> SinkProbeFn {
    let labels = default_replica_labels("r", &endpoints);
    endpoint_probe(writer, endpoints, labels)
}

/// A round over `shards` shards that asks every one and records what the
/// probe decides.
fn recorded(shards: usize) -> (ProbeRound, Arc<RoundLog>) {
    asking(vec![true; shards])
}

/// A round that asks the shards `asks` marks and records what the probe
/// decides.
fn asking(asks: Vec<bool>) -> (ProbeRound, Arc<RoundLog>) {
    let log = Arc::new(RoundLog::detached("s".into(), asks));
    (ProbeRound::reporting(Arc::clone(&log)), log)
}

/// A round of `order` that asks every shard.
fn every(order: &mut AskOrder) -> Vec<Place> {
    let asks = vec![true; order.last.len()];
    order.round(&asks)
}

/// A round bound that falls between two starts of a replica in a slot that
/// only silent replicas hold, which start at 0, 10 and 20 seconds.
const CUT: Duration = Duration::from_secs(25);

/// Run a round of `probe` over `shards` shards in a task, and let `after` of
/// paused time pass.
async fn round_after(
    probe: &Arc<SinkProbeFn>,
    shards: usize,
    after: Duration,
) -> (
    Arc<RoundLog>,
    crate::task::TaskHandle<Option<Result<(), SinkError>>>,
) {
    let (round, log) = recorded(shards);
    let answer = probe(round);
    let task = crate::task::spawn("probe-round", async move {
        tokio::time::timeout(HANG, answer).await.ok()
    });
    tokio::time::sleep(after).await;
    (log, task)
}

/// One failing replica of a shard with two holds no readiness.
#[tokio::test(start_paused = true)]
async fn a_failing_replica_of_a_covered_shard_passes() {
    let writer = ProbeScript::default().failing([(0, 0)]);
    let (round, log) = recorded(2);
    tokio::time::timeout(HANG, probe_of(writer, places(2, 2))(round))
        .await
        .expect("the probe ends")
        .expect("every shard has a replica that answers");
    assert_eq!(log.decided(), Some(true));
}

/// A shard with every replica failing ends the round with the last replica's
/// error, its class kept and its reason naming the shard and the replica.
#[tokio::test(start_paused = true)]
async fn a_shard_with_no_replica_that_answers_fails_the_round() {
    let writer = ProbeScript::default().failing([(1, 0), (1, 1)]);
    let (round, log) = recorded(2);
    let err = tokio::time::timeout(HANG, probe_of(writer, places(2, 2))(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(log.decided(), Some(false));
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    let reason = err.reason();
    assert!(
        reason == "shard 1 has no replica that answers; replica r-1-0: replica (1, 0) refused"
            || reason
                == "shard 1 has no replica that answers; replica r-1-1: replica (1, 1) refused",
        "{reason}"
    );
}

/// The round is uncovered once the shard's last replica fails, before the
/// round ends.
#[tokio::test(start_paused = true)]
async fn a_lost_shard_is_told_before_the_round_ends() {
    let writer = ProbeScript::default().failing([(0, 0)]).silent([(1, 0)]);
    let probe = Arc::new(probe_of(writer, places(2, 1)));
    let (log, task) = round_after(&probe, 2, Duration::from_millis(2)).await;
    assert_eq!(log.decided(), Some(false), "shard 0 is lost at 1 ms");
    assert!(!task.is_finished(), "the silent replica is still asked");
    let err = task.await.unwrap().expect("the round ends").unwrap_err();
    assert_eq!(
        err.reason(),
        "shard 0 has no replica that answers; replica r-0-0: replica (0, 0) refused"
    );
}

/// A silent replica holds no readiness: the round covers as soon as each
/// shard has an answer, and ends once the silent replica reaches its bound.
#[tokio::test(start_paused = true)]
async fn a_silent_replica_holds_no_readiness() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    let probe = Arc::new(probe_of(writer, places(2, 2)));
    let started = Stopwatch::start(&SystemClock);
    let (log, task) = round_after(&probe, 2, Duration::from_millis(2)).await;
    assert_eq!(log.decided(), Some(true), "covered at 1 ms");
    task.await
        .unwrap()
        .expect("the round ends")
        .expect("every shard has a replica that answers");
    assert_eq!(started.elapsed(&SystemClock), REPLICA_PROBE_TIMEOUT);
}

/// A replica with no answer within its bound counts as failed, and a shard
/// with no other replica fails the round with the bound's text.
#[tokio::test(start_paused = true)]
async fn a_silent_replica_fails_at_its_bound() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    let (round, _log) = recorded(1);
    let started = Stopwatch::start(&SystemClock);
    let err = tokio::time::timeout(HANG, probe_of(writer, places(1, 1))(round))
        .await
        .expect("the probe ends at the replica's bound")
        .unwrap_err();
    assert_eq!(started.elapsed(&SystemClock), REPLICA_PROBE_TIMEOUT);
    assert_eq!(
        err.to_string(),
        "sink error (Retryable): shard 0 has no replica that answers; replica r-0-0: did not answer within 10s"
    );
}

/// A replica's bound runs on the round's clock: a silent replica still holds
/// the round once tokio time has passed the bound, and fails when the round's
/// clock reaches it.
#[tokio::test(start_paused = true)]
async fn a_replicas_bound_runs_on_the_rounds_clock() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    fails_when_the_rounds_clock_reaches_the_bound(
        probe_of(writer, places(1, 1)),
        "sink error (Retryable): shard 0 has no replica that answers; replica r-0-0: did not answer within 10s",
    )
    .await;
}

/// A shared endpoint's bound runs on the round's clock, as a replica's does.
#[tokio::test(start_paused = true)]
async fn a_shared_endpoints_bound_runs_on_the_rounds_clock() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    fails_when_the_rounds_clock_reaches_the_bound(
        shared_endpoint_probe(writer, (0, 0), "b".into(), 1),
        "sink error (Retryable): shard 0 has no replica that answers; replica b: did not answer within 10s",
    )
    .await;
}

/// Runs a round of `probe`, whose one endpoint is silent, on a frozen clock.
/// The round is pending after twice the bound of paused time, and ends with
/// `text` once its clock moves by the bound.
async fn fails_when_the_rounds_clock_reaches_the_bound(probe: SinkProbeFn, text: &str) {
    let clock = TestClock::frozen();
    let mut round = probe(ProbeRound::unreported().with_io_clock(Arc::clone(&clock) as _));
    let past = tokio::time::timeout(2 * REPLICA_PROBE_TIMEOUT, &mut round).await;
    assert!(past.is_err(), "tokio time ended the round: {past:?}");
    clock.advance(REPLICA_PROBE_TIMEOUT);
    let err = tokio::time::timeout(HANG, round)
        .await
        .expect("the probe ends at the bound on the round's clock")
        .unwrap_err();
    assert_eq!(err.to_string(), text);
}

/// A shard with no replica can never be covered, so the round fails naming
/// it, and building the probe does not panic.
#[tokio::test(start_paused = true)]
async fn a_shard_with_no_replica_fails_the_round() {
    let endpoints = Arc::new(vec![vec![(0, 0)], Vec::new()]);
    let (round, log) = recorded(2);
    let err = tokio::time::timeout(HANG, probe_of(ProbeScript::default(), endpoints)(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(log.decided(), Some(false));
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "shard 1 has no replica to probe");
}

/// A shard with no answer in a round starts one replica further on in the
/// next, and a shard that answered starts at the replica that answered
/// first. Replica 0 of every shard is silent, more than a round cut off at
/// `CUT` can ask.
#[tokio::test(start_paused = true)]
async fn a_round_asks_past_a_silent_replica_index() {
    const SHARDS: usize = 100;
    let writer = ProbeScript::default().silent((0..SHARDS).map(|shard| (shard, 0)));
    let probe = Arc::new(probe_of(writer.clone(), places(SHARDS, 2)));

    // The first round asks replica 0 of each shard first, and is cut off.
    let (log, task) = round_after(&probe, SHARDS, CUT).await;
    task.abort();
    assert_eq!(log.decided(), None, "no shard has an answer yet");
    let asked = writer.take_asked();
    assert_eq!(asked.len(), 3 * REPLICAS_AT_ONCE.get());
    assert!(asked.iter().all(|&(_, replica)| replica == 0), "{asked:?}");

    // The next round asks replica 1 of each shard first, and covers.
    let (log, task) = round_after(&probe, SHARDS, Duration::from_millis(5)).await;
    assert_eq!(log.decided(), Some(true), "covered in four batches");
    task.await
        .unwrap()
        .expect("the round ends")
        .expect("every shard has a replica that answers");
    let asked = writer.take_asked();
    assert!(
        asked[..SHARDS].iter().all(|&(_, replica)| replica == 1),
        "{asked:?}"
    );

    // Each shard answered at replica 1, so the next round starts there.
    let (log, task) = round_after(&probe, SHARDS, Duration::from_millis(5)).await;
    assert_eq!(log.decided(), Some(true));
    task.abort();
    let asked = writer.take_asked();
    assert!(
        asked[..SHARDS].iter().all(|&(_, replica)| replica == 1),
        "{asked:?}"
    );
}

/// The replicas that failed are asked from where the last round stopped, so a
/// replica behind more silent ones than one round reaches is asked in turn.
#[tokio::test(start_paused = true)]
async fn a_round_resumes_the_failed_replicas_where_the_last_stopped() {
    // Three batches of 32 reach replica 95 before the cut, so the 32 after
    // it, the last of which answers, fill exactly the next round's first
    // batch.
    const REPLICAS: usize = 128;
    let last = REPLICAS - 1;
    let writer = ProbeScript::default().failing((0..REPLICAS).map(|replica| (0, replica)));
    let probe = Arc::new(probe_of(writer.clone(), places(1, REPLICAS)));

    let (log, task) = round_after(&probe, 1, Duration::from_millis(5)).await;
    assert_eq!(log.decided(), Some(false), "every replica failed");
    task.await.unwrap().expect("the round ends").unwrap_err();

    // Every replica but the last now never answers, and the last answers.
    let writer = writer
        .failing([])
        .silent((0..last).map(|replica| (0, replica)));
    writer.take_asked();
    let (log, task) = round_after(&probe, 1, CUT).await;
    task.abort();
    assert_eq!(log.decided(), None, "the last replica was not reached");
    assert!(!writer.take_asked().contains(&(0, last)));

    let (log, task) = round_after(&probe, 1, Duration::from_millis(2)).await;
    task.abort();
    assert_eq!(
        log.decided(),
        Some(true),
        "the last replica answers at once"
    );
}

/// Labels of another shape are refused when the probe is built, here one
/// shard short of a replica's label.
#[test]
#[should_panic(
    expected = "endpoint_probe: labels shape [2, 1] does not match the endpoint topology [2, 2]"
)]
fn probe_labels_of_another_shape_are_refused() {
    let labels = vec![vec!["a".into(), "b".into()], vec!["c".into()]];
    drop(endpoint_probe(ProbeScript::default(), places(2, 2), labels));
}

/// The probe asks every replica once, and no more than `REPLICAS_AT_ONCE` at
/// a time.
#[tokio::test(start_paused = true)]
async fn the_probe_asks_at_most_replicas_at_once() {
    let writer = ProbeScript::default();
    let probe = probe_of(writer.clone(), places(8, 5));
    tokio::time::timeout(HANG, probe(ProbeRound::unreported()))
        .await
        .expect("every replica answers")
        .unwrap();
    assert_eq!(writer.peak.load(Ordering::SeqCst), REPLICAS_AT_ONCE.get());
    let mut asked = writer.take_asked();
    asked.sort_unstable();
    let every: Vec<Place> = places(8, 5).iter().flatten().copied().collect();
    assert_eq!(asked, every);
}

/// A tally tells a shard covered once, when it gains its first answer, and
/// uncovered once, when it loses its last replica with no answer.
#[test]
fn a_tally_tells_each_change_once() {
    let (mut tally, opening) = Tally::new(&[vec![(); 2], vec![(); 1]], &[true, true]);
    assert_eq!(opening, []);
    assert_eq!(tally.record(0, "a", Ok(())), Some(Change::Covered(0)));
    assert_eq!(tally.record(0, "b", Ok(())), None);
    assert_eq!(tally.record(1, "c", Ok(())), Some(Change::Covered(1)));

    let (mut tally, _) = Tally::new(&[vec![(); 2], vec![(); 1]], &[true, true]);
    let down = || Err(SinkError::retryable("down"));
    assert_eq!(tally.record(0, "a", down()), None);
    assert_eq!(tally.record(0, "b", down()), Some(Change::Uncovered(0)));
    assert_eq!(tally.record(1, "c", Ok(())), Some(Change::Covered(1)));

    assert_eq!(
        Tally::new::<()>(&[vec![]], &[true]).1,
        [Change::Uncovered(0)]
    );
    assert_eq!(Tally::new::<()>(&[vec![]], &[false]).1, []);
}

/// A round prints whether it reports anywhere.
#[test]
fn a_round_prints_where_it_reports() {
    assert_eq!(
        format!("{:?}", ProbeRound::unreported()),
        "ProbeRound(unreported)"
    );
    assert_eq!(format!("{:?}", recorded(1).0), "ProbeRound(\"s\")");
}

/// A round cut off before it reaches the failed replicas leaves the point
/// they resume from where it was.
#[test]
fn a_round_that_reaches_no_failed_replica_keeps_the_resume_point() {
    let mut order = AskOrder::new(&[vec![()], vec![()], vec![()]]);
    order.answered(0, 0);
    order.failed(1, 0);
    order.failed(2, 0);
    // Shards 1 and 2 hold the failed replicas.
    let failed = |round: &[(usize, usize)]| -> Vec<(usize, usize)> {
        round
            .iter()
            .copied()
            .filter(|&(shard, _)| shard != 0)
            .collect()
    };
    let first = every(&mut order);
    assert_eq!(first, [(0, 0), (1, 0), (2, 0)]);
    order.started(0, 0);
    order.answered(0, 0);
    order.started(1, 0);
    // Cut off here: (1, 0) never ends, and (2, 0) is never started.
    let next = every(&mut order);
    assert_eq!(failed(&next), [(2, 0), (1, 0)]);
    order.started(0, 0);
    order.answered(0, 0);
    // Cut off again before any failed replica starts.
    let after = every(&mut order);
    assert_eq!(failed(&after), [(2, 0), (1, 0)]);
}

/// A shard starts the next round at the replica that answered first for it,
/// and one with no answer starts one replica further on.
#[test]
fn a_shard_starts_at_its_first_answer() {
    let mut order = AskOrder::new(&[vec![(); 3], vec![(); 3]]);
    let first = |order: &mut AskOrder| -> Vec<usize> {
        let round = every(order);
        (0..2)
            .map(|shard| round.iter().find(|&&(s, _)| s == shard).unwrap().1)
            .collect()
    };
    assert_eq!(first(&mut order), [0, 0]);
    order.answered(0, 2);
    order.answered(0, 1);
    assert_eq!(first(&mut order), [2, 1]);
    order.answered(0, 2);
    assert_eq!(first(&mut order), [2, 2]);
}

/// A round asks the replicas that answered first, then those not yet asked,
/// then the failed ones, and each shard starts at its first answer.
#[test]
fn a_round_asks_answered_then_unknown_then_failed() {
    let mut order = AskOrder::new(&[vec!["a0", "a1"], vec!["b0", "b1"]]);
    // A first round asks replica 0 of each shard first. Shard 0's replica 0
    // fails and replica 1 answers; shard 1's replica 0 answers.
    assert_eq!(every(&mut order), [(0, 0), (1, 0), (0, 1), (1, 1)]);
    order.started(0, 0);
    order.failed(0, 0);
    order.started(1, 0);
    order.answered(1, 0);
    order.started(0, 1);
    order.answered(0, 1);
    // Each shard now starts at the replica that answered first for it. The
    // replica the round never started is still not asked, and the failed one
    // is asked last.
    assert_eq!(every(&mut order), [(0, 1), (1, 0), (1, 1), (0, 0)]);
}

/// Each call panics for a place outside the topology.
#[test]
#[should_panic(expected = "index out of bounds")]
fn started_outside_the_topology_panics() {
    AskOrder::new(&[vec![()]]).started(0, 1);
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn answered_outside_the_topology_panics() {
    AskOrder::new(&[vec![()]]).answered(0, 1);
}

#[test]
#[should_panic(expected = "index out of bounds")]
fn failed_outside_the_topology_panics() {
    AskOrder::new(&[vec![()]]).failed(1, 0);
}

/// A replica that failed and then answered is not a failed replica when a
/// later round starts it, so it moves no resume point.
#[test]
fn a_replica_that_answers_again_moves_no_resume_point() {
    let mut order = AskOrder::new(&[vec![()], vec![()], vec![()], vec![()], vec![()]]);
    for shard in [0, 2] {
        order.answered(shard, 0);
    }
    for shard in [1, 3, 4] {
        order.failed(shard, 0);
    }
    every(&mut order);
    order.started(1, 0);
    order.answered(1, 0);
    order.started(3, 0);
    order.failed(3, 0);
    // Cut off before (4, 0). The next round asks (1, 0) among the replicas
    // that answered, then is cut off before any failed one.
    every(&mut order);
    order.started(1, 0);
    order.answered(1, 0);
    let failed: Vec<(usize, usize)> = every(&mut order)
        .into_iter()
        .filter(|&(shard, _)| shard >= 3)
        .collect();
    assert_eq!(failed, [(4, 0), (3, 0)]);
}

/// `started` reads the state its own round handed out, so a replica another
/// round fails in between moves no resume point.
#[test]
fn started_reads_the_state_its_round_handed_out() {
    let mut order = AskOrder::new(&[vec![()], vec![()], vec![()]]);
    order.answered(0, 0);
    order.failed(1, 0);
    order.failed(2, 0);
    let first = every(&mut order);
    let second = every(&mut order);
    assert_eq!(first, [(0, 0), (1, 0), (2, 0)]);
    assert_eq!(second, first);
    // The first round fails (0, 0). The second round then starts it, having
    // handed it out as a replica that answered.
    order.started(0, 0);
    order.failed(0, 0);
    order.started(0, 0);
    assert_eq!(every(&mut order), [(0, 0), (1, 0), (2, 0)]);
}

/// A round asks only the replicas of the shards it asks, and decides only
/// those shards.
#[tokio::test(start_paused = true)]
async fn a_round_asks_only_the_shards_it_is_given() {
    let writer = ProbeScript::default();
    let (round, log) = asking(vec![false, true, false]);
    tokio::time::timeout(HANG, probe_of(writer.clone(), places(3, 2))(round))
        .await
        .expect("the probe ends")
        .expect("the asked shard answers");
    let mut asked = writer.take_asked();
    asked.sort_unstable();
    assert_eq!(asked, [(1, 0), (1, 1)]);
    assert_eq!(log.shard_decided(0), None);
    assert_eq!(log.shard_decided(1), Some(true));
    assert_eq!(log.shard_decided(2), None);
}

/// A shard a round does not ask keeps the replica it starts at for the next
/// round that does. Both of shard 0's replicas answered, so only its start
/// decides their order.
#[test]
fn a_shard_not_asked_keeps_its_place() {
    let mut order = AskOrder::new(&[vec![(); 2], vec![(); 2]]);
    every(&mut order);
    order.answered(0, 1);
    order.answered(0, 0);
    order.answered(1, 0);
    order.round(&[false, true]);
    order.answered(1, 0);
    assert_eq!(order.round(&[true, false]), [(0, 1), (0, 0)]);
}

/// Each shard is told covered as soon as it has an answer, while another
/// shard still waits on a silent replica.
#[tokio::test(start_paused = true)]
async fn each_shard_is_told_when_it_is_covered() {
    let writer = ProbeScript::default().silent([(1, 0)]);
    let probe = Arc::new(probe_of(writer, places(2, 1)));
    let (log, task) = round_after(&probe, 2, Duration::from_millis(2)).await;
    assert_eq!(log.shard_decided(0), Some(true));
    assert_eq!(log.shard_decided(1), None, "its replica is still asked");
    task.abort();
}

/// A shard that loses its last replica is told uncovered alone: another
/// shard that answers is still covered.
#[tokio::test(start_paused = true)]
async fn a_lost_shard_is_told_alone() {
    let writer = ProbeScript::default().failing([(0, 0)]);
    let (round, log) = recorded(2);
    tokio::time::timeout(HANG, probe_of(writer, places(2, 1))(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(log.shard_decided(0), Some(false));
    assert_eq!(log.shard_decided(1), Some(true));
}

/// A round that asks a shard past the probe's endpoints uncovers it and ends
/// `Fatal`, naming it.
#[tokio::test(start_paused = true)]
async fn an_asked_shard_outside_the_probes_topology_is_uncovered() {
    let (round, log) = recorded(2);
    let err = tokio::time::timeout(HANG, probe_of(ProbeScript::default(), places(1, 1))(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(log.shard_decided(0), Some(true));
    assert_eq!(log.shard_decided(1), Some(false));
    assert_eq!(err.class(), ErrorClass::Fatal, "{err}");
    assert_eq!(err.reason(), "shard 1 has no replica to probe");
}

/// A probe of one shared endpoint asks it once a round and answers each
/// shard the round asks.
#[tokio::test(start_paused = true)]
async fn a_shared_probe_asks_once_and_answers_each_asked_shard() {
    let writer = ProbeScript::default();
    let probe = shared_endpoint_probe(writer.clone(), (0, 0), "b".into(), 3);
    let (round, log) = recorded(3);
    tokio::time::timeout(HANG, probe(round))
        .await
        .expect("the probe ends")
        .expect("the endpoint answers");
    assert_eq!(writer.take_asked(), [(0, 0)]);
    for shard in 0..3 {
        assert_eq!(log.shard_decided(shard), Some(true), "shard {shard}");
    }

    let writer = writer.failing([(0, 0)]);
    let (round, log) = recorded(3);
    let err = tokio::time::timeout(HANG, probe(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(writer.take_asked(), [(0, 0)]);
    for shard in 0..3 {
        assert_eq!(log.shard_decided(shard), Some(false), "shard {shard}");
    }
    assert_eq!(err.class(), ErrorClass::Retryable, "{err}");
    assert_eq!(
        err.reason(),
        "shard 0 has no replica that answers; replica b: replica (0, 0) refused"
    );
}

/// A shared probe leaves a shard its round does not ask undecided, and
/// probes nothing for a round that asks no shard.
#[tokio::test(start_paused = true)]
async fn a_shared_probe_answers_no_shard_it_was_not_asked() {
    let writer = ProbeScript::default().failing([(0, 0)]);
    let probe = shared_endpoint_probe(writer.clone(), (0, 0), "b".into(), 3);
    let (round, log) = asking(vec![false, true, false]);
    let err = tokio::time::timeout(HANG, probe(round))
        .await
        .expect("the probe ends")
        .unwrap_err();
    assert_eq!(log.shard_decided(0), None);
    assert_eq!(log.shard_decided(1), Some(false));
    assert_eq!(log.shard_decided(2), None);
    assert!(
        err.reason()
            .starts_with("shard 1 has no replica that answers"),
        "{err}"
    );

    writer.take_asked();
    let (round, _) = asking(vec![false; 3]);
    tokio::time::timeout(HANG, probe(round))
        .await
        .expect("the probe ends")
        .expect("nothing is asked");
    assert_eq!(writer.take_asked(), []);
}

/// A shared endpoint with no answer within its bound fails each asked shard
/// with the bound's text.
#[tokio::test(start_paused = true)]
async fn a_shared_probe_fails_a_silent_endpoint_at_its_bound() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    let probe = shared_endpoint_probe(writer, (0, 0), "b".into(), 2);
    let (round, log) = recorded(2);
    let started = Stopwatch::start(&SystemClock);
    let err = tokio::time::timeout(HANG, probe(round))
        .await
        .expect("the probe ends at the endpoint's bound")
        .unwrap_err();
    assert_eq!(started.elapsed(&SystemClock), REPLICA_PROBE_TIMEOUT);
    assert_eq!(log.decided(), Some(false));
    assert_eq!(
        err.to_string(),
        "sink error (Retryable): shard 0 has no replica that answers; replica b: did not answer within 10s"
    );
}

/// A recorded round reads back each shard's decision, and names itself.
#[test]
fn a_recorded_round_reads_back_each_shards_decision() {
    let (round, record) = ProbeRound::recorded(3);
    round.covered(0);
    round.uncovered(1);
    assert_eq!(record.decided(0), Some(true));
    assert_eq!(record.decided(1), Some(false));
    assert_eq!(record.decided(2), None);
    assert_eq!(format!("{record:?}"), r#"RoundRecord("recorded")"#);
}
