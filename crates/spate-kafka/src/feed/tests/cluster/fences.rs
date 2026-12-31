use super::super::StopOnDrop;
use super::*;

/// The bound on a pass in the fence tests, which only the test's last
/// advance reaches.
const PASS_BOUND: Duration = Duration::from_secs(3600);

/// A gate on a frozen clock over a two-partition attempt topic and no
/// follower: two records on each partition of `stalled`, and a unit at
/// the gate on each.
struct Fencing {
    cluster: MockKafka,
    core: Arc<Core>,
    clock: Arc<FenceClock>,
    gate: Arc<Gate>,
}

fn fencing(stalled: &[i32]) -> Fencing {
    fencing_with(stalled, REQUEST_OUT_OF_REACH, STEP)
}

/// [`fencing`] with `request` as the bound on each watermark request and
/// `step` as the gate's step.
fn fencing_with(stalled: &[i32], request: Duration, step: Duration) -> Fencing {
    fencing_over(TWO, stalled, request, step)
}

/// [`fencing_with`] over an attempt topic of `attempts` partitions.
fn fencing_over(
    attempts: std::num::NonZeroU32,
    stalled: &[i32],
    request: Duration,
    step: Duration,
) -> Fencing {
    let cluster = cluster_of(attempts.get().try_into().unwrap());
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for &partition in stalled {
        for _ in 0..2 {
            records
                .send(
                    BaseRecord::to(ATTEMPTS)
                        .partition(partition)
                        .key("other")
                        .payload(&attempt::encode(1)),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
    }
    records.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("fence");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = FenceClock::frozen();
    let core = Arc::new(Core::new(&config, attempts, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        for &partition in stalled {
            let offset = (0..)
                .find(|&o| attempt_partition(&core, &identity(&core, o)) == partition)
                .unwrap();
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new(format!("u{offset}"), Vec::new()),
                identity: identity(&core, offset),
            });
        }
    }
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            PASS_BOUND,
        )
        .with_step(step)
        .with_request_bound(request),
    );
    Fencing {
        cluster,
        core,
        clock,
        gate,
    }
}

impl Fencing {
    /// Wait until the pass has begun `n` more waits on the ledger, and
    /// every fence it sent before them has settled.
    fn waits(&self, n: usize) {
        let begun = attempt::lock(&self.core.ledger).gate_waits;
        wait_until(HANG, "the pass waits again", || {
            attempt::lock(&self.core.ledger).gate_waits >= begun + n
        });
        self.settle();
    }

    /// Wait until every fence the gate has sent has settled.
    fn settle(&self) {
        wait_until(HANG, "the fences settle", || {
            self.core.fences.load(Ordering::Acquire) == 0
        });
    }

    /// Advance the feed's clock by `by`, and wait until the pass has
    /// checked the clock since.
    fn advance(&self, by: Duration) {
        self.clock.advance(by);
        self.waits(2);
    }

    /// The offsets of the fences on attempt `partition`.
    fn fences(&self, partition: i32) -> Vec<i64> {
        use rdkafka::Message as _;
        use rdkafka::error::KafkaError;
        let group = spate_test::unique_name("fences");
        let consumer = spate_test_support::from_start(
            &self.cluster.bootstrap_servers(),
            ATTEMPTS,
            &[partition],
            &[("group.id", &group), ("enable.partition.eof", "true")],
        )
        .unwrap();
        let mut fences = Vec::new();
        wait_until(HANG, "the end of the attempt partition", || match consumer
            .poll(Duration::from_millis(100))
        {
            Some(Ok(m)) if m.key() == Some(attempt::FENCE_KEY.as_bytes()) => {
                assert!(m.payload().is_none(), "a fence with a value");
                fences.push(m.offset());
                false
            }
            Some(Err(KafkaError::PartitionEOF(_))) => true,
            Some(Ok(_) | Err(_)) | None => false,
        });
        fences
    }

    /// Take in the record keyed `key` at `offset` of `partition`, as the
    /// follower would.
    fn read(&self, partition: i32, offset: i64, key: &[u8]) {
        attempt::lock(&self.core.ledger).apply(partition, offset, key, attempt::Entry::Removed);
        self.core.ledger.1.notify_all();
    }

    /// Write `n` more records to attempt `partition`, raising its high
    /// watermark by `n`.
    fn produce(&self, partition: i32, n: usize) {
        let records: BaseProducer = raw_config()
            .set("bootstrap.servers", self.cluster.bootstrap_servers())
            .build()
            .unwrap();
        for _ in 0..n {
            records
                .send(
                    BaseRecord::to(ATTEMPTS)
                        .partition(partition)
                        .key("other")
                        .payload(&attempt::encode(1)),
                )
                .map_err(|(e, _)| e)
                .unwrap();
        }
        records.flush(Duration::from_secs(30)).unwrap();
    }

    /// The work offset of the `nth` unit, from zero, whose attempt
    /// record goes to attempt `partition`. The rig's own unit on a
    /// stalled partition is the 0th.
    fn offset(&self, partition: i32, nth: usize) -> i64 {
        (0..)
            .filter(|&o| attempt_partition(&self.core, &identity(&self.core, o)) == partition)
            .nth(nth)
            .unwrap()
    }

    /// Run a pass that waits for nothing on the frozen clock, and wait
    /// for the fences it sent to settle.
    fn pass_now(&self) {
        self.pass_warning();
    }

    /// [`pass_now`](Self::pass_now), returning the warnings the pass
    /// logged.
    fn pass_warning(&self) -> String {
        let capture = spate_test::LogCapture::new();
        {
            let _stop = StopOnPanic(&self.core);
            let pass = capture.during(tracing::Level::WARN, || self.gate.start_pass());
            join_pass(&self.core, pass);
        }
        self.settle();
        capture.lines().join("\n")
    }

    /// Run a pass that reaches its bound waiting for the follower, so
    /// each partition it is behind on starts to lag.
    fn start_lag(&self) {
        let _stop = StopOnPanic(&self.core);
        let pass = self.gate.start_pass();
        self.waits(1);
        self.clock.advance(PASS_BOUND);
        join_pass(&self.core, pass);
    }

    /// The work offsets of the units back at the gate, in order.
    fn at_gate(&self) -> Vec<i64> {
        let st = self.core.lock();
        let mut offsets: Vec<i64> = st
            .gating
            .iter()
            .map(|g| g.unit.id[1..].parse().unwrap())
            .collect();
        offsets.sort_unstable();
        offsets
    }

    /// Wait until `n` units have been admitted and confirmed.
    fn admitted(&self, n: usize) {
        wait_until(HANG, "the units are admitted", || {
            self.core.lock().ready.len() == n
        });
    }
}

/// Pins that a pass writes a fence to an attempt partition whose
/// follower has stood below the high watermark for a step, and none
/// before the step: the fence lands at the watermark, and once the
/// follower reads it the unit is admitted. Regression for #1771.
#[test]
fn a_gate_fences_an_attempt_partition_its_follower_stopped_below() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "a fence before the step");
        rig.advance(STEP);
        assert_eq!(rig.fences(0), vec![2]);
        rig.read(0, 2, attempt::FENCE_KEY.as_bytes());
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "the unit is admitted", || {
        rig.core.lock().ready.len() == 1
    });
}

/// Pins that a pass fences every stalled partition at the same step,
/// while it still waits on the first, and each one once.
#[test]
fn a_gate_pass_fences_each_stalled_partition_once() {
    let rig = fencing(&[0, 1]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        for _ in 0..3 {
            rig.advance(STEP);
        }
        assert_eq!((rig.fences(0), rig.fences(1)), (vec![2], vec![2]));
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(
        rig.core.lock().gating.len(),
        2,
        "admitted with the ledger behind"
    );
}

/// Pins that a pass fences no partition the follower has read to the
/// high watermark or is still reading: one caught up before the pass,
/// and one whose read moves half a step before the pass has waited a
/// step.
#[test]
fn a_partition_the_follower_reads_gets_no_fence() {
    let rig = fencing(&[0, 1]);
    rig.read(1, 0, b"other");
    rig.read(1, 1, b"other");
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.advance(STEP / 2);
        rig.read(0, 0, b"other");
        rig.waits(1);
        rig.advance(STEP / 2);
        assert_eq!((rig.fences(0), rig.fences(1)), (vec![], vec![]));
        rig.read(0, 1, b"other");
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "both units are admitted", || {
        rig.core.lock().ready.len() == 2
    });
}

/// Pins that a pass reaching its bound while the follower lags on one
/// attempt partition admits the unit of the partition it caught up on
/// and puts back only the lagging partition's unit, whichever partition
/// comes first and whether the other caught up before or during the
/// pass. The warning names only the lagging partition, the pass writes
/// it no fence, and the gate rests a step without asking for the
/// attempt topic's metadata.
#[test]
fn a_pass_admits_the_partitions_caught_up_when_one_lags() {
    for (lagging, mid_pass) in [(0, false), (1, false), (0, true)] {
        let rig = fencing(&[0, 1]);
        let caught = 1 - lagging;
        let read_caught = || {
            rig.read(caught, 0, b"other");
            rig.read(caught, 1, b"other");
        };
        if !mid_pass {
            read_caught();
        }
        let capture = spate_test::LogCapture::new();
        let rested = rig.core.lock().step_waits;
        {
            // Ends the pass if an assertion fails, unless a read holds it.
            let _stop = StopOnPanic(&rig.core);
            let pass = capture.during(tracing::Level::WARN, || rig.gate.start_pass());
            rig.waits(1);
            if mid_pass {
                read_caught();
            }
            rig.clock.advance(PASS_BOUND);
            join_pass(&rig.core, pass);
        }
        let case = format!("lagging on {lagging}, caught up mid-pass: {mid_pass}");
        let back: Vec<i32> = rig
            .core
            .lock()
            .gating
            .iter()
            .map(|e| attempt_partition(&rig.core, &e.identity))
            .collect();
        assert_eq!(back, vec![lagging], "put back, {case}");
        wait_until(HANG, "the caught-up unit is admitted", || {
            rig.core.lock().ready.len() == 1
        });
        let warning = capture.lines().join("\n");
        assert!(
            warning.contains("did not catch up")
                && warning.contains(&format!("partition {lagging} (read to none);"))
                && warning.contains("units=1"),
            "{case}: {warning}"
        );
        assert!(rig.core.lock().step_waits > rested, "no rest, {case}");
        assert_eq!(
            rig.core.gate_refreshes.load(Ordering::SeqCst),
            0,
            "a refresh, {case}"
        );
        assert_eq!(rig.fences(lagging), Vec::<i64>::new(), "a fence, {case}");
    }
}

/// Pins that a pass whose follower is behind on more attempt partitions
/// than a message names lists them up to the cap, and puts back the unit
/// of every one.
#[test]
fn a_pass_names_lagging_partitions_up_to_the_cap() {
    let stalled: Vec<i32> = (0..65).collect();
    let rig = fencing_over(
        std::num::NonZeroU32::new(65).unwrap(),
        &stalled,
        REQUEST_OUT_OF_REACH,
        STEP,
    );
    let capture = spate_test::LogCapture::new();
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = capture.during(tracing::Level::WARN, || rig.gate.start_pass());
        rig.waits(1);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    let lines = capture.lines();
    let back: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("did not catch up"))
        .collect();
    assert_eq!(back.len(), 1, "{lines:#?}");
    assert!(back[0].contains("units=65"), "{}", back[0]);
    assert!(
        back[0].contains(", 63 (read to none) and 1 more;"),
        "{}",
        back[0]
    );
    assert_eq!(rig.at_gate().len(), 65);
    assert_eq!(rig.gate.lagging(), stalled);
}

/// Pins that a pass woken as the clock passes its bound writes no fence
/// to a partition it still waits for, and puts that partition's unit
/// back: the pass's first read of the clock on waking is before the
/// bound, and every later read is past it. The step outlasts the test, so
/// only the test's notifies end the pass's waits.
///
/// Regression for #2626.
#[test]
fn a_pass_woken_at_its_bound_writes_no_fence() {
    let rig = fencing_with(&[0], REQUEST_OUT_OF_REACH, PASS_BOUND);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        let rested = rig.core.lock().step_waits;
        rig.clock.advance_after_next_read(PASS_BOUND);
        rig.core.ledger.1.notify_all();
        wait_until(HANG, "the pass rests", || {
            rig.core.lock().step_waits > rested
        });
        rig.core.gate_wake.notify_all();
        join_pass(&rig.core, pass);
    }
    rig.settle();
    assert_eq!(rig.fences(0), Vec::<i64>::new());
    assert_eq!(rig.gate.lagging(), vec![0]);
}

/// Pins that once a pass has found the follower behind on attempt
/// partition 0, a later pass neither reads that partition nor waits for
/// it: a new unit on partition 1 is admitted with the clock frozen, the
/// unit on 0 goes back, and the gate rests.
#[test]
fn a_pass_after_a_lag_admits_the_other_partitions_without_waiting() {
    let rig = fencing(&[0]);
    rig.start_lag();
    assert_eq!(rig.gate.lagging(), vec![0]);
    let other = rig.offset(1, 0);
    gate_units(&rig.core, &[other]);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    let rested = rig.core.lock().step_waits;
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    // Partition 1 is empty, so its read is three requests: both
    // watermarks, then each again on its own.
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 3);
    assert!(rig.core.lock().step_waits > rested, "no rest");
}

/// Pins that a lagging partition's units wait for the mark the pass that
/// found the lag read, whatever is written after it, and that a unit
/// delivered after that read waits for a later one. Once the follower
/// reaches the kept mark the covered unit is admitted, and the newer unit
/// waits on the partition's new high watermark without the pass waiting.
#[test]
fn a_lagging_partitions_units_wait_for_the_mark_their_pass_read() {
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.produce(0, 2);
    let (first, newer) = (rig.offset(0, 0), rig.offset(0, 1));
    gate_units(&rig.core, &[newer]);
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![first, newer],
        "admitted behind the mark"
    );
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![newer]);
    assert_eq!(rig.gate.lagging(), vec![0]);
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![newer], "admitted behind the new mark");
    rig.read(0, 2, b"other");
    rig.read(0, 3, b"other");
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    rig.admitted(2);
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 0);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a lag's mark covers every delivery before it was read,
/// including one that was not at the gate during that pass, as a parked
/// unit is not.
#[test]
fn a_unit_delivered_before_the_lag_pass_is_covered() {
    let rig = fencing(&[0]);
    let early = rig.offset(0, 1);
    let held = {
        let mut st = rig.core.lock();
        let receipt = st.tracker.deliver(&tp(0), early).unwrap();
        Gating {
            receipt,
            unit: Unit::new(format!("u{early}"), Vec::new()),
            identity: identity(&rig.core, early),
        }
    };
    rig.start_lag();
    rig.produce(0, 2);
    rig.core.lock().gating.push_back(held);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(2);
}

/// Pins that a lag's mark covers only the deliveries before its pass
/// read the partition: a unit delivered while that pass waits for the
/// follower is held once the follower reaches the kept mark.
#[test]
fn a_unit_delivered_during_the_lag_pass_waits_for_a_newer_mark() {
    let rig = fencing(&[0]);
    let during = rig.offset(0, 1);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(1);
        gate_units(&rig.core, &[during]);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.gate.lagging(), vec![0]);
    rig.produce(0, 2);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![during],
        "admitted behind a mark read before it"
    );
    rig.admitted(1);
}

/// Pins that a lag moved to a newer mark covers only the deliveries
/// before that mark's read: a unit delivered while the read is in flight
/// waits for the mark after it. The held reply only widens the window in
/// which the unit arrives; a unit that arrives after the reply is above
/// the mark either way.
#[test]
fn a_unit_delivered_during_a_move_waits_for_the_mark_after() {
    use rdkafka::types::RDKafkaApiKey;
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.produce(0, 2);
    let (first, newer, during) = (rig.offset(0, 0), rig.offset(0, 1), rig.offset(0, 2));
    gate_units(&rig.core, &[newer]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.cluster.track_requests();
    rig.cluster
        .hold_next_reply(1, RDKafkaApiKey::ListOffsets, Duration::from_secs(1));
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        wait_until(HANG, "the move's read is in flight", || {
            rig.cluster.received(RDKafkaApiKey::ListOffsets) >= 1
        });
        gate_units(&rig.core, &[during]);
        join_pass(&rig.core, pass);
        rig.settle();
    }
    rig.admitted(1);
    assert_eq!(rig.at_gate(), vec![newer, during], "{first} only");
    rig.produce(0, 2);
    rig.read(0, 2, b"other");
    rig.read(0, 3, b"other");
    rig.pass_now();
    assert_eq!(
        rig.at_gate(),
        vec![during],
        "admitted behind a mark read before it"
    );
    rig.admitted(2);
}

/// Pins that the read of a lagging partition every `delivery_timeout`
/// keeps the mark when the high watermark is the same or higher: the
/// unit is admitted once the follower reaches the kept mark.
#[test]
fn a_lag_keeps_its_mark_when_the_watermark_rises() {
    for raised in [0, 2] {
        let rig = fencing(&[0]);
        rig.start_lag();
        rig.produce(0, raised);
        // The follower moves, so the pass writes no fence that would
        // raise the watermark.
        rig.read(0, 0, b"other");
        rig.clock.advance(PASS_BOUND);
        let reads = rig.core.gate_reads.load(Ordering::SeqCst);
        rig.pass_now();
        assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 1);
        assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)], "raised by {raised}");
        rig.read(0, 1, b"other");
        rig.pass_now();
        rig.admitted(1);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "raised by {raised}");
    }
}

/// Pins how a lag fences across passes that each wait for nothing: once
/// a step after the lag begins without the follower moving, counted
/// again from a move, then not until the read every `delivery_timeout`,
/// which allows one more.
#[test]
fn a_lag_fences_a_partition_stalled_across_passes() {
    let rig = fencing(&[0]);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        rig.advance(STEP);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.fences(0), vec![2], "the pass that found the lag");
    rig.pass_now();
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    rig.read(0, 0, b"other");
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    assert_eq!(
        rig.fences(0),
        vec![2],
        "a fence less than a step after a move"
    );
    rig.clock.advance(STEP / 2);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3]);
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3], "a second fence within the lag");
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    assert_eq!(
        rig.fences(0),
        vec![2, 3, 4],
        "the read every delivery_timeout"
    );
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3, 4]);
}

/// Pins that a lag moved onto a new mark is fenced again: once the
/// follower reaches the old mark and stops below the new one, a fence
/// lands a step later, as it would in a pass that read the partition
/// fresh.
#[test]
fn a_chained_mark_fences_a_stalled_follower() {
    let rig = fencing(&[0]);
    {
        let _stop = StopOnPanic(&rig.core);
        let pass = rig.gate.start_pass();
        rig.waits(3);
        rig.advance(STEP);
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
    rig.pass_now();
    rig.clock.advance(STEP);
    rig.pass_now();
    assert_eq!(rig.fences(0), vec![2, 3]);
    gate_units(&rig.core, &[rig.offset(0, 1)]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
    rig.clock.advance(STEP);
    rig.pass_now();
    // The admitted unit's attempt record is confirmed at offset 4, so
    // the fence lands after it.
    assert_eq!(rig.fences(0), vec![2, 3, 5]);
}

/// Pins that passes over a lagging partition warn only once per
/// `delivery_timeout`, naming the partition and how far the follower
/// has read it, and not once the follower has reached the kept mark.
#[test]
fn a_lag_warns_again_once_per_delivery_timeout() {
    let rig = fencing(&[0]);
    rig.start_lag();
    rig.read(0, 0, b"other");
    assert_eq!(rig.pass_warning(), "", "a warning within delivery_timeout");
    rig.clock.advance(PASS_BOUND);
    let warning = rig.pass_warning();
    assert!(
        warning.contains("still behind on `units-attempts` partition 0")
            && warning.contains("read_to=Some(1)")
            && warning.lines().count() == 1,
        "{warning}"
    );
    assert_eq!(rig.pass_warning(), "", "a warning right after the last");
    rig.read(0, 1, b"other");
    rig.clock.advance(PASS_BOUND);
    assert_eq!(rig.pass_warning(), "", "a warning once caught up");
    rig.admitted(1);
}

/// Pins that a lagging partition whose high watermark falls below its
/// kept mark is read fresh: its unit is admitted once the follower
/// reaches the new watermark.
#[test]
fn a_lag_whose_high_watermark_falls_is_dropped() {
    let rig = fencing(&[0]);
    rig.gate.keep_mark(0, 0, 10);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    rig.admitted(1);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that the read every `delivery_timeout` takes the larger low
/// watermark: a kept mark that the low watermark has reached admits the
/// unit with nothing read.
#[test]
fn a_lag_takes_the_low_watermark_its_timed_read_finds() {
    let rig = fencing(&[0]);
    rig.gate.keep_mark(0, -1, 0);
    rig.pass_now();
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    rig.clock.advance(PASS_BOUND);
    rig.pass_now();
    rig.admitted(1);
}

/// Pins that a lag whose partition has no unit at the gate ends: a pass
/// past `delivery_timeout` over another partition reads only that one.
#[test]
fn a_lag_with_no_unit_at_the_gate_ends() {
    let rig = fencing(&[0]);
    rig.start_lag();
    {
        let mut st = rig.core.lock();
        st.tracker.assign([tp(0)]);
        st.drop_unowned();
    }
    gate_units(&rig.core, &[rig.offset(1, 0)]);
    rig.clock.advance(PASS_BOUND);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    rig.admitted(1);
    // Partition 1 is empty, so its read is three requests.
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 3);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a failed read every `delivery_timeout` ends the lag the way
/// a failed fresh read ends a pass: the unit goes back with the read's
/// warning, and the partition is no longer lagging.
#[test]
fn a_failed_re_read_ends_the_lag() {
    let rig = fencing_with(&[0], Duration::from_secs(1), STEP);
    rig.start_lag();
    rig.cluster.partition_leader(ATTEMPTS, 0, None).unwrap();
    rig.clock.advance(PASS_BOUND);
    let warning = rig.pass_warning();
    assert!(
        warning.contains("reading the watermarks of `units-attempts` partition 0"),
        "{warning}"
    );
    assert_eq!(rig.at_gate(), vec![rig.offset(0, 0)]);
    assert_eq!(rig.gate.lagging(), Vec::<i32>::new());
}

/// Pins that a lag whose covered units are gone reads its partition
/// again for the units delivered since, without waiting for the
/// follower to reach the old mark.
#[test]
fn a_lag_whose_covered_units_are_revoked_reads_again() {
    let rig = fencing(&[0]);
    rig.start_lag();
    {
        let mut st = rig.core.lock();
        st.tracker.assign([tp(0)]);
        st.drop_unowned();
    }
    let newer = rig.offset(0, 1);
    gate_units(&rig.core, &[newer]);
    let reads = rig.core.gate_reads.load(Ordering::SeqCst);
    rig.pass_now();
    assert_eq!(rig.core.gate_reads.load(Ordering::SeqCst) - reads, 1);
    assert_eq!(rig.at_gate(), vec![newer]);
    rig.read(0, 0, b"other");
    rig.read(0, 1, b"other");
    rig.pass_now();
    rig.admitted(1);
}

/// Pins that a pass which both fails a watermark read and reaches its
/// bound waiting for the follower puts back both units and asks for the
/// attempt topic's metadata in its rest. Attempt partition 1 has no
/// leader, and partition 0 holds two records no follower reads.
#[test]
fn a_pass_that_fails_a_read_and_reaches_its_bound_refreshes() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for _ in 0..2 {
        records
            .send(
                BaseRecord::to(ATTEMPTS)
                    .partition(0)
                    .key("other")
                    .payload(&attempt::encode(1)),
            )
            .map_err(|(e, _)| e)
            .unwrap();
    }
    records.flush(Duration::from_secs(30)).unwrap();
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    let group = spate_test::unique_name("fail-and-lag");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset_on(&core, 0), offset_on(&core, 1)]);
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            PASS_BOUND,
        )
        .with_step(STEP)
        .with_request_bound(Duration::from_secs(5)),
    );
    // A pass whose read of partition 0 also fails waits for nothing, so
    // passes run until one fails partition 1's read and waits on
    // partition 0 to its bound.
    wait_until(
        HANG,
        "a pass that fails a read and reaches its bound",
        || {
            let capture = spate_test::LogCapture::new();
            let rested = core.lock().step_waits;
            let refreshed = core.gate_refreshes.load(Ordering::SeqCst);
            {
                let pass = capture.during(tracing::Level::WARN, || gate.start_pass());
                let begun = attempt::lock(&core.ledger).gate_waits;
                wait_until(HANG, "the pass waits or ends", || {
                    attempt::lock(&core.ledger).gate_waits > begun
                        || pass.returned_within(Duration::ZERO)
                });
                cluster.track_requests();
                clock.advance(PASS_BOUND);
                join_pass(&core, pass);
            }
            let warning = capture.lines().join("\n");
            assert_eq!(core.lock().gating.len(), 2, "{warning}");
            assert!(core.lock().ready.is_empty(), "{warning}");
            if !(warning.contains("did not catch up") && warning.contains("reading the watermarks"))
            {
                return false;
            }
            assert!(core.lock().step_waits > rested, "no rest: {warning}");
            assert!(
                cluster.received(RDKafkaApiKey::Metadata) >= 1,
                "no refresh: {warning}"
            );
            assert!(
                core.gate_refreshes.load(Ordering::SeqCst) > refreshed,
                "no refresh begun: {warning}"
            );
            true
        },
    );
}

/// Pins that a pass waiting for the follower hears the feed latch, and
/// ends with its unit back at the gate long before its bound.
#[test]
fn a_latched_feed_ends_a_pass_waiting_for_the_follower() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        drop(rig.core.latch("a test latch"));
        join_pass(&rig.core, pass);
    }
    assert_eq!(rig.core.lock().gating.len(), 1);
}

/// Pins that a pass fences a partition its follower stops on after
/// moving within the pass, a step after the move, and the unit is
/// admitted once the follower reads to the watermark.
#[test]
fn a_follower_that_stops_after_moving_gets_a_fence() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.advance(STEP / 2);
        rig.read(0, 0, b"other");
        rig.waits(1);
        rig.advance(STEP / 2);
        assert_eq!(rig.fences(0), Vec::<i64>::new(), "a fence before a step");
        rig.advance(STEP / 2);
        assert_eq!(rig.fences(0), vec![2]);
        rig.read(0, 1, b"other");
        join_pass(&rig.core, pass);
    }
    wait_until(HANG, "the unit is admitted", || {
        rig.core.lock().ready.len() == 1
    });
}

/// Pins that a stopping feed writes no fence: a pass still waiting when
/// the feed stops receiving fences nothing at its step.
#[test]
fn a_stopping_feed_writes_no_fence() {
    let rig = fencing(&[0]);
    {
        // Ends the pass if an assertion fails, unless a read holds it.
        let _stop = StopOnDrop(Arc::clone(&rig.core));
        let pass = rig.gate.start_pass();
        rig.waits(1);
        rig.core.lock().stopping = true;
        rig.advance(STEP);
        assert_eq!(rig.fences(0), Vec::<i64>::new());
        rig.clock.advance(PASS_BOUND);
        join_pass(&rig.core, pass);
    }
}

/// Pins that a close waits for no gate fence: with a fence alone in
/// flight the writes count as settled, and with another write beside it
/// they do not. Attempt partition 0 has no leader, so neither is sent.
#[test]
fn a_close_does_not_wait_for_a_fence() {
    use crate::feed::write::{self, Outgoing, Write};
    let cluster = cluster_with(0);
    cluster.partition_leader(ATTEMPTS, 0, None).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-fence");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    core.fences.fetch_add(1, Ordering::AcqRel);
    write::send(
        &core,
        &producer,
        Box::new(Write::fence(&core.topics.attempt, 0)),
    );
    assert!(consumer::flush_writes(&core, &producer, STEP));
    let (confirmer, _confirmation) = spate_core::feed::confirmation();
    let message = Outgoing {
        topic: Arc::clone(&core.topics.attempt),
        partition: Some(0),
        key: Some(b"units/0/0".to_vec()),
        payload: None,
        headers: write::OutHeaders::Built(Vec::new()),
    };
    write::send(
        &core,
        &producer,
        Box::new(Write::Publish { message, confirmer }),
    );
    assert!(!consumer::flush_writes(&core, &producer, STEP));
}
