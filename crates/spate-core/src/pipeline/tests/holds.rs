use super::*;
use crate::ops::tests::drain_rows;

/// A run whose one thread holds a batch as not ready, on a frozen stop clock.
struct HeldRevocation {
    name: &'static str,
    h: Harness,
    handle: crate::metrics::MetricsHandle,
    clock: Arc<crate::clock::TestClock>,
    answers: Arc<AtomicUsize>,
    end: Arc<Mutex<Option<HoldEnd>>>,
}

impl HeldRevocation {
    /// Lane 0 on partition 0, whose batch the thread holds.
    fn held_lane() -> LaneSpec {
        lane(0, 0, std::slice::from_ref(&(0..10)))
    }

    /// Assign the held lane and then `others`. Returns once the thread holds
    /// the batch.
    fn start(name: &'static str, others: Vec<LaneSpec>) -> HeldRevocation {
        let mut lanes = vec![Self::held_lane()];
        lanes.extend(others);
        Self::assign(name, lanes)
    }

    /// Assign `lanes`, the held lane among them, in that order. Returns once
    /// the thread holds the batch.
    fn assign(name: &'static str, lanes: Vec<LaneSpec>) -> HeldRevocation {
        let answers = Arc::new(AtomicUsize::new(0));
        let end = Arc::new(Mutex::new(None));
        let mode = (Arc::clone(&answers), Arc::clone(&end));
        let clock = crate::clock::TestClock::frozen();
        let (h, handle) = start_revoking(name, &clock, move |shared, log| FakeChain {
            shared,
            log,
            mode: ChainMode::NotReady {
                answers: Arc::clone(&mode.0),
                end: Arc::clone(&mode.1),
            },
            batches_seen: 0,
        });
        h.script.lock().unwrap().push_back(Script::Assign(lanes));
        let held = HeldRevocation {
            name,
            h,
            handle,
            clock,
            answers,
            end,
        };
        held.wait_for_answers(1);
        held
    }

    /// Wait for `n` more not-ready answers.
    fn wait_for_answers(&self, n: usize) {
        let target = self.answers.load(Ordering::Relaxed) + n;
        wait_until(HANG, "not-ready answers", || {
            self.answers.load(Ordering::Relaxed) >= target
        });
    }

    fn script(&self, event: Script) {
        self.h.script.lock().unwrap().push_back(event);
    }

    /// Revoke `lane`, and return once the thread has read the revocation and
    /// still holds its batch.
    fn revoke_through_the_hold(&self, lane: u32) {
        self.script(Script::Revoke(vec![LaneId(lane)]));
        wait_for_revocation_wait(&self.h);
        // The thread reads its messages after each answer, so the second
        // answer from here follows a read that found the revocation.
        self.wait_for_answers(2);
    }

    fn log_lane_drops(&self) {
        self.h.shared.lock().unwrap().log_lane_drops = true;
    }

    /// How many lanes were dropped since [`log_lane_drops`](Self::log_lane_drops).
    fn lanes_dropped(&self) -> usize {
        let log = self.h.shared.lock().unwrap();
        log.log.iter().filter(|e| *e == "lane-dropped").count()
    }

    fn end_hold(&self, end: HoldEnd) {
        *self.end.lock().unwrap() = Some(end);
    }

    fn wait_for_the_revocation(&self) {
        wait_until(HANG, "the revocation's flush", || {
            self.h.shared.lock().unwrap().flush_commits_calls > 0
        });
    }

    fn committed(&self) -> Option<i64> {
        let log = self.h.shared.lock().unwrap();
        log.committed.get(&PartitionId(0)).copied()
    }

    fn abandoned_lines(&self) -> usize {
        warn_lines(self.h.logs.lines())
            .iter()
            .filter(|line| line.contains("revocation during a blocked batch; abandoning it"))
            .count()
    }

    /// Stop the run and return the revocation timeouts it counted.
    fn timeouts(self) -> Option<f64> {
        timeouts_at_exit(self.h, &self.handle, self.name)
    }
}

/// A revocation that takes the lane of a batch held as not ready ends the
/// hold, and commits nothing for the batch.
#[test]
fn a_revocation_ends_the_hold_of_a_lane_it_takes() {
    let run = HeldRevocation::start("revoked-hold", vec![]);
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A revocation that takes the held batch's partition ends the hold while the
/// thread keeps a lane on another partition.
#[test]
fn a_revocation_ends_the_hold_when_another_partition_stays() {
    let run = HeldRevocation::start("revoked-beside-kept", vec![lane(1, 1, &[])]);
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A lane retired during the hold no longer keeps the partition, so a
/// revocation of the held lane ends the hold.
#[test]
fn a_lane_retired_during_a_hold_does_not_keep_it() {
    let run = HeldRevocation::start("retired-in-hold", vec![lane(1, 0, &[])]);
    run.script(Script::Retire(vec![LaneId(1)]));
    run.script(Script::Revoke(vec![LaneId(0)]));
    run.wait_for_the_revocation();
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 1);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A lane revoked earlier in the hold no longer keeps the partition, so a
/// revocation of the held lane ends the hold.
#[test]
fn a_lane_revoked_earlier_in_a_hold_does_not_keep_it() {
    let run = HeldRevocation::start("revoked-in-hold", vec![lane(1, 0, &[])]);
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    assert_eq!(run.abandoned_lines(), 0);
    run.script(Script::Revoke(vec![LaneId(0)]));
    wait_until(HANG, "the held batch to be given up", || {
        run.abandoned_lines() == 1
    });
    assert_eq!(run.committed(), None);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// The held lane is revoked while another lane keeps its partition, and that
/// drain times out. A revocation of the other lane then ends the hold.
#[test]
fn a_revocation_of_the_partitions_last_lane_ends_the_hold() {
    let run = HeldRevocation::start("last-lane", vec![lane(1, 0, &[])]);
    run.revoke_through_the_hold(0);
    run.clock.advance(REVOKE_DRAIN);
    wait_until(HANG, "the first revocation's timeout", || {
        revocation_timeouts(&run.handle.render(), run.name) == Some(1.0)
    });
    assert_eq!(run.abandoned_lines(), 0);
    run.script(Script::Revoke(vec![LaneId(1)]));
    wait_until(HANG, "the held batch to be given up", || {
        run.abandoned_lines() == 1
    });
    assert_eq!(run.committed(), None);
    assert_eq!(run.timeouts(), Some(1.0));
}

/// A revocation of another lane is answered during a not-ready hold. The
/// revoked lane is dropped, and the thread keeps the batch. Regression for
/// #3023.
#[test]
fn a_revocation_of_another_lane_keeps_the_hold() {
    let run = HeldRevocation::start("kept-hold", vec![lane(1, 1, &[])]);
    run.log_lane_drops();
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    assert_eq!(run.lanes_dropped(), 1);
    run.wait_for_answers(2);
    assert_eq!(run.committed(), None);
    assert_eq!(run.abandoned_lines(), 0);

    run.end_hold(HoldEnd::Take);
    wait_until(HANG, "the held batch is taken", || {
        run.h.chain.consumed.load(Ordering::Relaxed) >= 10
    });
    run.h.shutdown.trigger();
    joined(&run.h);
    let report = run.h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 10)]);
    let timeouts = revocation_timeouts(&run.handle.render(), run.name);
    assert_eq!(timeouts, Some(0.0));
}

/// A finished lane that retires during a not-ready hold is dropped during it.
#[test]
fn a_lane_that_retires_during_a_hold_is_dropped() {
    let run = HeldRevocation::start("hold-retire", vec![lane(1, 1, &[])]);
    run.log_lane_drops();
    run.script(Script::Retire(vec![LaneId(1)]));
    wait_until(HANG, "the retired lane is dropped", || {
        run.lanes_dropped() == 1
    });
    run.end_hold(HoldEnd::Take);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A revocation that takes the held lane and leaves another lane on its
/// partition keeps the hold, because failing the batch would stall a partition
/// that stays assigned. The other lane is polled after the held one, then
/// before it.
#[test]
fn a_revocation_that_leaves_a_lane_on_the_partition_keeps_the_hold() {
    let held = HeldRevocation::held_lane;
    for (name, lanes) in [
        ("kept-lane-after", vec![held(), lane(1, 0, &[])]),
        ("kept-lane-before", vec![lane(1, 0, &[]), held()]),
    ] {
        let run = HeldRevocation::assign(name, lanes);
        run.revoke_through_the_hold(0);
        run.end_hold(HoldEnd::Take);
        run.wait_for_the_revocation();
        assert_eq!(run.committed(), Some(10), "{name}");
        assert_eq!(run.abandoned_lines(), 0, "{name}");
        assert_eq!(run.timeouts(), Some(0.0), "{name}");
    }
}

/// Messages that arrive during a not-ready hold are served in the order they
/// were sent: a lane added and then revoked is stopped once, during the hold.
#[test]
fn messages_read_during_a_hold_are_served_in_order() {
    let run = HeldRevocation::start("hold-order", vec![]);
    run.script(Script::Add(vec![lane(1, 1, &[])]));
    run.script(Script::Revoke(vec![LaneId(1)]));
    run.wait_for_the_revocation();
    run.end_hold(HoldEnd::Take);
    assert_eq!(run.timeouts(), Some(0.0));
}

/// A thread that fails while it holds a batch answers the revocation it could
/// not serve during the hold, which leaves a lane on the batch's partition,
/// and the stop after it. The stop clock is frozen, so a run that waits for a
/// deadline never returns.
#[test]
fn a_hold_that_ends_fatally_answers_the_messages_it_read() {
    for (name, end) in [
        ("fatal-hold", HoldEnd::Fatal),
        ("panicked-hold", HoldEnd::Panic),
    ] {
        let run = HeldRevocation::start(name, vec![lane(1, 0, &[])]);
        run.revoke_through_the_hold(0);
        run.end_hold(end);
        joined(&run.h);
        let report = run.h.join.join().unwrap().unwrap();
        assert!(matches!(report.state, ExitState::Failed(_)), "{report:?}");
        let timeouts = revocation_timeouts(&run.handle.render(), name);
        assert_eq!(timeouts, Some(0.0), "{name}");
    }
}

/// After a revocation abandons a batch partway, the thread's next batch
/// delivers its own records alone. The batch is held at its second payload, so
/// a cursor left behind also shows.
#[test]
fn a_thread_reads_on_after_a_revocation_abandons_its_batch() {
    let deser = HoldsWait::default();
    let (h, mut chunks) = deser.start();
    let batch = |first: &[u8], second: &[u8]| vec![vec![(0, first.to_vec()), (1, second.to_vec())]];
    assign_one_lane_scripted(&h, batch(b"one", b"wait"));
    deser.wait_for_the_hold();
    h.script
        .lock()
        .unwrap()
        .push_back(Script::Revoke(vec![LaneId(0)]));
    assign_one_lane_scripted(&h, batch(b"three", b"four"));

    let mut rows = Vec::new();
    wait_until(HANG, "the second batch's records", || {
        rows.extend(drain_rows(&mut chunks));
        rows.iter().any(|row| row == b"four")
    });
    h.shutdown.trigger();
    joined(&h);
    rows.extend(drain_rows(&mut chunks));
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(rows, [b"one".to_vec(), b"three".to_vec(), b"four".to_vec()]);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 2)]);
}

/// A revocation of another lane flushes the chain partway through a held
/// batch. The records before the held payload reach the sink during the hold,
/// and each record of the batch reaches it once.
#[test]
fn a_flush_partway_through_a_held_batch_keeps_it_whole() {
    let deser = HoldsWait::default();
    let (h, mut chunks) = deser.start();
    let batch = [b"one".as_slice(), b"wait", b"three"];
    let mut held = lane(0, 0, &[]);
    held.batches = vec![(0..).zip(batch.map(<[u8]>::to_vec)).collect()];
    let script = |event| h.script.lock().unwrap().push_back(event);
    script(Script::Assign(vec![held, lane(1, 1, &[])]));
    deser.wait_for_the_hold();
    script(Script::Revoke(vec![LaneId(1)]));

    let mut rows = Vec::new();
    wait_until(HANG, "the record read before the hold", || {
        rows.extend(drain_rows(&mut chunks));
        !rows.is_empty()
    });
    assert_eq!(rows, [b"one"]);
    deser.release.store(true, Ordering::Relaxed);
    wait_until(HANG, "the rest of the batch", || {
        rows.extend(drain_rows(&mut chunks));
        rows.len() >= batch.len()
    });
    h.shutdown.trigger();
    joined(&h);
    rows.extend(drain_rows(&mut chunks));
    let report = h.join.join().unwrap().unwrap();
    assert_eq!(report.state, ExitState::Completed);
    assert_eq!(rows, batch);
    assert_eq!(report.final_watermarks, [(PartitionId(0), 3)]);
}

/// Encodes as [`VecEncoder`] does, and panics when it finishes a chunk once
/// the flag is set.
#[derive(Clone, Default)]
struct PanicsOnFinish(Arc<AtomicBool>);

impl ChunkEncoder<Owned<Vec<u8>>> for PanicsOnFinish {
    fn encode(
        &mut self,
        rec: &crate::record::Record<Vec<u8>>,
        buf: &mut bytes::BytesMut,
    ) -> Result<(), SinkError> {
        ChunkEncoder::encode(&mut VecEncoder, rec, buf)
    }

    fn finish_chunk(&mut self, _: &mut bytes::BytesMut) -> Result<(), SinkError> {
        assert!(!self.0.load(Ordering::Relaxed), "scripted encoder panic");
        Ok(())
    }
}

/// A panic in a flush that a message asks for during a hold fails the held
/// batch, whose records were never read. The open chunk holds a record of
/// another partition alone, so nothing else fails the batch. The stop clock is
/// frozen, so a revocation nothing answers never ends.
#[test]
fn a_panic_in_a_flush_during_a_hold_commits_nothing() {
    for (name, event) in [
        ("commit", Script::CommitReady(vec![PartitionId(0)])),
        ("revocation", Script::Revoke(vec![LaneId(0)])),
    ] {
        let deser = HoldsWait::default();
        let encoder = PanicsOnFinish::default();
        let (h, mut chunks, _clock) = deser.start_encoding(encoder.clone(), no_idle_flush());
        let script = |event| h.script.lock().unwrap().push_back(event);
        let mut earlier = lane(0, 0, &[]);
        earlier.batches = vec![vec![(0, b"earlier".to_vec())]];
        let mut held = lane(1, 1, &[]);
        held.batches = vec![vec![(0, b"wait".to_vec()), (1, b"two".to_vec())]];
        script(Script::Assign(vec![earlier]));
        // The second poll follows the push of the first poll's batch.
        wait_until(HANG, "the earlier batch is read", || polls_of(&h, 0) >= 2);
        script(Script::Add(vec![held]));
        deser.wait_for_the_hold();
        encoder.0.store(true, Ordering::Relaxed);
        script(event);

        joined(&h);
        let report = h.join.join().unwrap().unwrap();
        let ExitState::Failed(error) = &report.state else {
            panic!("{name}: {report:?}");
        };
        assert_eq!(
            error.reason, "operator chain panicked: scripted encoder panic",
            "{name}"
        );
        assert_eq!(drain_rows(&mut chunks), Vec::<Vec<u8>>::new(), "{name}");
        assert_eq!(report.final_watermarks, [], "{name}");
    }
}

/// A lane that panics as it drops while the thread holds another lane's batch
/// fails that batch, whose records no sink has.
#[test]
fn a_panic_in_a_lane_drop_during_a_hold_commits_nothing() {
    let run = HeldRevocation::start("drop-panic-in-hold", vec![lane(1, 1, &[])]);
    run.h
        .shared
        .lock()
        .unwrap()
        .panicking_drops
        .insert(LaneId(1));
    run.script(Script::Revoke(vec![LaneId(1)]));
    let log = Arc::clone(&run.h.shared);
    assert_eq!(failure_of(run.h).1, LANE_DROP_PANIC);
    assert_eq!(log.lock().unwrap().committed.len(), 0);
}
