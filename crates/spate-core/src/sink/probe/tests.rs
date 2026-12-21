//! `endpoint_probe` over a scripted writer.

use super::*;
use crate::error::ErrorClass;
use crate::hash::FastSet;
use crate::sink::{SealedBatch, default_replica_labels};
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

/// A round that records what the probe decides.
fn recorded() -> (ProbeRound, Arc<RoundLog>) {
    let log = Arc::new(RoundLog::new(
        "s".into(),
        Arc::new(tokio::sync::Notify::new()),
    ));
    log.begin();
    (ProbeRound::reporting(Arc::clone(&log)), log)
}

/// Long enough that a probe still waiting has hung. Time is paused, so it
/// passes at once when nothing else can run.
const HANG: Duration = Duration::from_secs(60);

/// A round bound that falls between two starts of a replica in a slot that
/// only silent replicas hold, which start at 0, 10 and 20 seconds.
const CUT: Duration = Duration::from_secs(25);

/// Run a round of `probe` in a task, and let `after` of paused time pass.
async fn round_after(
    probe: &Arc<SinkProbeFn>,
    after: Duration,
) -> (
    Arc<RoundLog>,
    crate::task::TaskHandle<Option<Result<(), SinkError>>>,
) {
    let (round, log) = recorded();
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
    let (round, log) = recorded();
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
    let (round, log) = recorded();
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
    let (log, task) = round_after(&probe, Duration::from_millis(2)).await;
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
    let started = tokio::time::Instant::now();
    let (log, task) = round_after(&probe, Duration::from_millis(2)).await;
    assert_eq!(log.decided(), Some(true), "covered at 1 ms");
    task.await
        .unwrap()
        .expect("the round ends")
        .expect("every shard has a replica that answers");
    assert_eq!(started.elapsed(), REPLICA_PROBE_TIMEOUT);
}

/// A replica with no answer within its bound counts as failed, and a shard
/// with no other replica fails the round with the bound's text.
#[tokio::test(start_paused = true)]
async fn a_silent_replica_fails_at_its_bound() {
    let writer = ProbeScript::default().silent([(0, 0)]);
    let (round, _log) = recorded();
    let started = tokio::time::Instant::now();
    let err = tokio::time::timeout(HANG, probe_of(writer, places(1, 1))(round))
        .await
        .expect("the probe ends at the replica's bound")
        .unwrap_err();
    assert_eq!(started.elapsed(), REPLICA_PROBE_TIMEOUT);
    assert_eq!(
        err.to_string(),
        "sink error (Retryable): shard 0 has no replica that answers; replica r-0-0: did not answer within 10s"
    );
}

/// A shard with no replica can never be covered, so the round fails naming
/// it, and building the probe does not panic.
#[tokio::test(start_paused = true)]
async fn a_shard_with_no_replica_fails_the_round() {
    let endpoints = Arc::new(vec![vec![(0, 0)], Vec::new()]);
    let (round, log) = recorded();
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
    let (log, task) = round_after(&probe, CUT).await;
    task.abort();
    assert_eq!(log.decided(), None, "no shard has an answer yet");
    let asked = writer.take_asked();
    assert_eq!(asked.len(), 3 * REPLICAS_AT_ONCE.get());
    assert!(asked.iter().all(|&(_, replica)| replica == 0), "{asked:?}");

    // The next round asks replica 1 of each shard first, and covers.
    let (log, task) = round_after(&probe, Duration::from_millis(5)).await;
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
    let (log, task) = round_after(&probe, Duration::from_millis(5)).await;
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

    let (log, task) = round_after(&probe, Duration::from_millis(5)).await;
    assert_eq!(log.decided(), Some(false), "every replica failed");
    task.await.unwrap().expect("the round ends").unwrap_err();

    // Every replica but the last now never answers, and the last answers.
    let writer = writer
        .failing([])
        .silent((0..last).map(|replica| (0, replica)));
    writer.take_asked();
    let (log, task) = round_after(&probe, CUT).await;
    task.abort();
    assert_eq!(log.decided(), None, "the last replica was not reached");
    assert!(!writer.take_asked().contains(&(0, last)));

    let (log, task) = round_after(&probe, Duration::from_millis(2)).await;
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

/// A tally tells covered once, when the last shard gains an answer, and
/// uncovered once, when the first shard loses its last replica.
#[test]
fn a_tally_tells_each_change_once() {
    let (mut tally, opening) = Tally::new(&[vec![(); 2], vec![(); 1]]);
    assert_eq!(opening, Change::None);
    assert_eq!(tally.record(0, "a", Ok(())), Change::None);
    assert_eq!(tally.record(0, "b", Ok(())), Change::None);
    assert_eq!(tally.record(1, "c", Ok(())), Change::Covered);

    let (mut tally, _) = Tally::new(&[vec![(); 1], vec![(); 1]]);
    let down = || Err(SinkError::retryable("down"));
    assert_eq!(tally.record(0, "a", down()), Change::Uncovered);
    assert_eq!(tally.record(1, "b", down()), Change::None);

    assert_eq!(Tally::new::<()>(&[]).1, Change::Covered);
    assert_eq!(Tally::new::<()>(&[vec![]]).1, Change::Uncovered);
}

/// A round prints whether it reports anywhere.
#[test]
fn a_round_prints_where_it_reports() {
    assert_eq!(
        format!("{:?}", ProbeRound::unreported()),
        "ProbeRound(unreported)"
    );
    assert_eq!(format!("{:?}", recorded().0), "ProbeRound(\"s\")");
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
    let first = order.round();
    assert_eq!(first, [(0, 0), (1, 0), (2, 0)]);
    order.started(0, 0);
    order.answered(0, 0);
    order.started(1, 0);
    // Cut off here: (1, 0) never ends, and (2, 0) is never started.
    let next = order.round();
    assert_eq!(failed(&next), [(2, 0), (1, 0)]);
    order.started(0, 0);
    order.answered(0, 0);
    // Cut off again before any failed replica starts.
    let after = order.round();
    assert_eq!(failed(&after), [(2, 0), (1, 0)]);
}

/// A shard starts the next round at the replica that answered first for it,
/// and one with no answer starts one replica further on.
#[test]
fn a_shard_starts_at_its_first_answer() {
    let mut order = AskOrder::new(&[vec![(); 3], vec![(); 3]]);
    let first = |order: &mut AskOrder| -> Vec<usize> {
        let round = order.round();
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
    assert_eq!(order.round(), [(0, 0), (1, 0), (0, 1), (1, 1)]);
    order.started(0, 0);
    order.failed(0, 0);
    order.started(1, 0);
    order.answered(1, 0);
    order.started(0, 1);
    order.answered(0, 1);
    // Each shard now starts at the replica that answered first for it. The
    // replica the round never started is still not asked, and the failed one
    // is asked last.
    assert_eq!(order.round(), [(0, 1), (1, 0), (1, 1), (0, 0)]);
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
    order.round();
    order.started(1, 0);
    order.answered(1, 0);
    order.started(3, 0);
    order.failed(3, 0);
    // Cut off before (4, 0). The next round asks (1, 0) among the replicas
    // that answered, then is cut off before any failed one.
    order.round();
    order.started(1, 0);
    order.answered(1, 0);
    let failed: Vec<(usize, usize)> = order
        .round()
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
    let first = order.round();
    let second = order.round();
    assert_eq!(first, [(0, 0), (1, 0), (2, 0)]);
    assert_eq!(second, first);
    // The first round fails (0, 0). The second round then starts it, having
    // handed it out as a replica that answered.
    order.started(0, 0);
    order.failed(0, 0);
    order.started(0, 0);
    assert_eq!(order.round(), [(0, 0), (1, 0), (2, 0)]);
}
