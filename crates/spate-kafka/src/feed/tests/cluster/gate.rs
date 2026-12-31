use super::super::{StopOnDrop, offsets};
use super::*;

/// Run one pass of `gate`, on `core`, with its warnings going to
/// `capture`, and call `act` once `at` holds or the pass has ended.
fn pass_during(
    core: &Core,
    gate: &Arc<Gate>,
    capture: &spate_test::LogCapture,
    at: impl Fn() -> bool,
    act: impl FnOnce(),
) {
    let pass = capture.during(tracing::Level::WARN, || gate.start_pass());
    let _stop = StopOnPanic(core);
    wait_until(HANG, "the pass reaches the point to act at", || {
        at() || pass.returned_within(Duration::ZERO)
    });
    act();
    join_pass(core, pass);
}

/// Pins that an offset read again while its earlier copy is still
/// buffered replaces that copy: the buffer holds the new delivery alone,
/// and acknowledging it finishes the offset.
#[test]
fn a_redelivered_offset_replaces_its_buffered_copy() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("redelivered");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let first = d.core.lock().ready[0].receipt;
    d.consumer
        .seek("units", 0, Offset::Offset(0), Duration::from_secs(10))
        .unwrap();
    drive(&mut d, "the unit is read again", |d| {
        d.core.lock().ready.iter().any(|r| r.receipt != first)
    });
    {
        let mut st = d.core.lock();
        assert_eq!(st.ready.len(), 1, "the earlier copy is still buffered");
        let again = st.ready.pop_front().unwrap();
        assert!(st.tracker.acknowledge(again.receipt));
        assert_eq!(
            offsets(st.tracker.take_commits()),
            vec![(tp(0), 1)],
            "the offset did not finish with its new copy"
        );
    }
    admission.stop();
}

/// Pins that a message read for a partition the tracker gave up is
/// dropped, and reaches neither the gate nor the buffer.
#[test]
fn a_message_for_a_partition_given_up_is_dropped() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("given-up");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    d.core.lock().tracker.unassign_all();
    wait_until(HANG, "the message is read", || {
        d.poll();
        d.consumer
            .position()
            .unwrap()
            .elements()
            .iter()
            .any(|e| e.topic() == "units" && e.offset() == Offset::Offset(1))
    });
    let st = d.core.lock();
    assert!(st.ready.is_empty());
    assert!(st.gating.is_empty());
}

/// Pins that a revocation drops the deliveries waiting at the gate, with
/// no gate running to take them.
#[test]
fn a_revocation_drops_the_units_waiting_at_the_gate() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("revoke-gating");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the unit waits at the gate", |d| {
        !d.core.lock().gating.is_empty()
    });
    d.call_bound = HOUR;
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert!(d.core.lock().gating.is_empty());
    assert_eq!(committed(&brokers, &group), Some(0), "the unit is open");
    drop((d, cluster));
}

/// Pins that units waiting at the gate count against the buffer: with
/// no gate to take them, a full gate queue pauses the partitions.
#[test]
fn a_full_gate_queue_pauses_the_partitions() {
    let cluster = cluster_with(2 * READY_CAPACITY);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gating-full");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    assert!(d.core.lock().gating.len() >= READY_CAPACITY);
}

/// Pins that keyless units waiting at the gate count against the buffer
/// as keyed ones do: with no gate to take them, a full gate queue of
/// keyless units pauses the partitions.
#[test]
fn a_full_gate_queue_of_keyless_units_pauses_the_partitions() {
    let cluster = cluster_holding(std::iter::repeat_n(None, 2 * READY_CAPACITY));
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gating-full-keyless");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive_until_paused(&mut d, "the gate's queue fills and the thread pauses");
    assert!(d.core.lock().gating.len() >= READY_CAPACITY);
}

/// Pins that a message with no key goes to the gate as a unit and logs
/// no dead-letter warning, while one whose key is not UTF-8 still does.
#[test]
fn a_keyless_message_logs_no_dead_letter_warning() {
    let cluster = cluster_holding([Some(&[0xff, 0xfe][..]), None]);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("keyless-warning");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    let lines = spate_test::capture_logs(tracing::Level::WARN, || {
        drive(&mut d, "the keyless unit reaches the gate", |d| {
            !d.core.lock().gating.is_empty()
        });
    });
    let ids: Vec<String> = d
        .core
        .lock()
        .gating
        .iter()
        .map(|g| g.unit.id.clone())
        .collect();
    assert_eq!(ids, ["units/0/1"]);
    let warned = lines.iter().filter(|l| l.contains("names no unit")).count();
    assert_eq!(warned, 1, "{lines:?}");
}

/// Pins that units whose attempt write is in flight count against the
/// buffer: with every produce answered `NOT_ENOUGH_REPLICAS`, which
/// librdkafka retries itself, the gate takes every unit and their
/// attempt writes stay unconfirmed, and the partitions stay paused. One
/// poll adds at most a batch, so the count stops short of the buffer
/// plus a batch.
#[test]
fn a_stalled_attempt_write_pauses_the_partitions() {
    let cluster = cluster_with(READY_CAPACITY * 3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stalled-attempt");
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 100],
    );
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    wait_until(
        HANG,
        "the gate takes every unit read and the thread pauses",
        || {
            d.poll();
            d.serve_intents();
            d.backpressure();
            let st = d.core.lock();
            st.gating.is_empty() && st.admitting >= READY_CAPACITY && !d.paused.is_empty()
        },
    );
    d.backpressure();
    assert!(!d.paused.is_empty(), "the partitions resumed");
    let admitting = d.core.lock().admitting;
    assert!(admitting < READY_CAPACITY + POLL_BATCH, "{admitting}");
    admission.stop();
}

/// Pins that a unit reaches an idle gate at once: with a step of an
/// hour, the gate waits for a delivery only on the consumer's wake, and
/// the feed's drop wakes it to stop.
#[test]
fn a_unit_reaches_an_idle_gate_without_waiting_for_its_step() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("idle-gate");
    let (config, core, producer, d) = parts_for(&brokers, &group);
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let gate = Gate::new(
        Arc::clone(&core),
        producer.clone(),
        attempt::test_lister(&config),
        config.delivery_timeout,
    )
    .with_step(Duration::from_secs(3600))
    .spawn()
    .unwrap();
    let feed = ForgetOnPanic::new(KafkaFeed {
        core,
        producer,
        thread: Some(spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap()),
        gate: Some(gate),
        follower: Some(follower),
        refetch: None,
        depth: None,
    });
    wait_until(HANG, "the consumer owns its partitions", || {
        owned(&feed) == 1
    });
    let units: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    units
        .send(BaseRecord::to("units").key("late").payload(b"body"))
        .map_err(|(e, _)| e)
        .unwrap();
    units.flush(Duration::from_secs(30)).unwrap();
    wait_until(HANG, "the unit is buffered", || buffered(&feed) == 1);
    assert_returns(cluster, HANG, "dropping the feed", move || {
        drop(feed.into_inner());
    });
}

/// Pins that a gate pass whose follower does not catch up ends once the
/// delivery timeout has passed on the feed's clock, and not before, with
/// its unit back at the gate and its share of `admitting` given back:
/// with no follower, the gate waits on a record it never sees, in steps
/// of 10 ms.
#[test]
fn a_pass_the_follower_does_not_catch_up_on_ends_at_the_delivery_timeout() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-timeout");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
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
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
    }
    // A new producer's first watermark read can fail before it has met a
    // broker, which would end the pass before the timeout.
    meet_a_broker(producer.client());
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            bound,
        )
        .with_step(STEP),
    );
    let pass = gate.start_pass();
    let waits = || attempt::lock(&core.ledger).gate_waits;
    // A wait counted after an advance follows a bound check that read
    // the advanced clock only once the next wait is counted too.
    wait_until(HANG, "the gate waits twice", || waits() >= 2);
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass ended on a frozen clock"
    );
    let sample = {
        let ledger = attempt::lock(&core.ledger);
        clock.advance(bound - Duration::from_nanos(1));
        ledger.gate_waits
    };
    wait_until(HANG, "the gate checks the advanced clock", || {
        waits() >= sample + 2
    });
    assert!(
        !pass.returned_within(Duration::ZERO),
        "the pass ended before its bound"
    );
    clock.advance(Duration::from_nanos(1));
    let ended = pass.returned_within(HANG);
    if !ended {
        std::mem::forget(cluster);
    }
    assert!(ended, "the pass did not end at the delivery timeout");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1);
    assert_eq!(st.admitting, 0);
    assert!(st.signal.latched().is_none());
}

/// Pins that a gate pass whose watermark read the broker refuses for
/// authorization stops the feed, naming the read.
#[test]
fn a_refused_watermark_read_in_a_pass_stops_the_feed() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-watermark");
    cluster.request_errors(
        RDKafkaApiKey::ListOffsets,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50],
    );
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
    }
    // A new producer's first watermark read can fail before it has met a
    // broker, which is retryable and would end the pass without a latch.
    meet_a_broker(producer.client());
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let latched = core
        .lock()
        .signal
        .latched()
        .cloned()
        .expect("the feed stopped");
    assert!(
        latched
            .reason()
            .contains("reading the watermarks of `units-attempts`"),
        "{latched}"
    );
    assert!(
        spate_core::error::find_source::<rdkafka::error::KafkaError>(&latched).is_some(),
        "{latched:?}"
    );
}

/// Pins that a pass whose watermark read the broker refuses admits
/// nothing, including the units of a partition it read before the
/// refusal, whose records the ledger holds: both units stay at the gate
/// and the feed stops.
#[test]
fn a_refused_watermark_read_admits_nothing_from_its_pass() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-pass");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    records
        .send(
            BaseRecord::to(ATTEMPTS)
                .partition(0)
                .key("other")
                .payload(&attempt::encode(1)),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    records.flush(Duration::from_secs(30)).unwrap();
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    attempt::lock(&core.ledger).apply(0, 0, b"other", attempt::Entry::Count(1));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[on(0), on(1)]);
    meet_a_broker(producer.client());
    // Partition 0 holds a record the ledger has read, so its read takes
    // its two requests and it is caught up; partition 1's is refused.
    let mut errors = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; 2];
    errors.extend([RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50]);
    cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let st = core.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(reason.contains("partition 1"), "{reason}");
    assert_eq!(st.gating.len(), 2, "a unit was admitted");
    assert_eq!(st.admitting, 0);
}

/// Pins that an attempt partition with no leader holds back only its own
/// units: the unit whose attempt partition answers is admitted, and the
/// unit on the leaderless partition waits at the gate. The attempt topic
/// is empty, so the pass needs no follower; the mock broker crashes when
/// a follower fetches a partition with no leader.
#[test]
fn a_leaderless_attempt_partition_holds_back_only_its_own_units() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("leaderless");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    let (on0, on1) = (on(0), on(1));
    meet_a_broker(producer.client());
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    wait_until(HANG, "partition 1 reports no leader", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 1, Duration::from_millis(500))
            .is_err()
    });
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[on0, on1]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(500))
        // A read that times out puts its unit back, and the next pass reads
        // again: nothing parks with two units at the gate.
        .with_request_bound(Duration::from_millis(500)),
    );
    // The read of partition 0 waits out its bound on this reply.
    cluster.hold_next_reply(1, RDKafkaApiKey::ListOffsets, 2 * HANG);
    // Each wait runs a pass, as the gate thread would.
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    let st = core.lock();
    assert_eq!(st.ready[0].unit.id, format!("u{on0}"));
    let waiting: Vec<_> = st.gating.iter().map(|g| g.unit.id.clone()).collect();
    assert_eq!(waiting, [format!("u{on1}")]);
    assert_eq!(st.admitting, 0);
    assert!(st.signal.latched().is_none());
}

/// Pins that the gate reads an attempt partition again once its leader
/// returns. librdkafka answers a partition its metadata cache holds with
/// no leader from that cache, so the lister reads the partition as
/// unknown until the gate asks the broker for the topic's metadata again.
/// Regression for #2448.
#[test]
fn a_gate_admits_once_its_leaderless_attempt_partition_has_a_leader() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("leader-returns");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset_on(&core, 1)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(100))
        // A read that times out puts its unit back, and the next pass reads
        // again: nothing parks with one unit at the gate.
        .with_request_bound(Duration::from_millis(100)),
    );
    gate.run_pass();
    {
        let st = core.lock();
        assert_eq!(st.gating.len(), 1, "the unit left the gate");
        assert!(st.ready.is_empty());
    }
    cluster.partition_leader(ATTEMPTS, 1, Some(1)).unwrap();
    wait_until(HANG, "the unit is buffered once the leader returns", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
}

/// Pins that a pass which reads every watermark it needs begins no
/// metadata request: the gate asks for the attempt topic's metadata only
/// after a failed read. The count starts after a first pass on attempt
/// partition 0, whose read on a new lister can fail before the lister has
/// met a broker. The pass counted reads partition 1, which is empty, so it
/// needs no follower.
#[test]
fn a_pass_that_reads_every_watermark_begins_no_refresh() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-no-metadata");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset_on(&core, 0)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_millis(100)),
    );
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 1
    });
    let refreshed = core.gate_refreshes.load(Ordering::SeqCst);
    gate_units(&core, &[offset_on(&core, 1)]);
    wait_until(HANG, "the unit on partition 1 is buffered", || {
        gate.run_pass();
        core.lock().ready.len() == 2
    });
    assert_eq!(core.gate_refreshes.load(Ordering::SeqCst), refreshed);
}

/// Pins that the metadata request after a failed read is bounded by the
/// gate's step, and that the wait after it takes only what is left of
/// the step: with the broker holding its reply far past `HANG`, a pass
/// whose read fails still returns, and its refresh used the whole step.
#[test]
fn a_refresh_that_gets_no_answer_ends_within_the_step() {
    const STEP: Duration = Duration::from_millis(200);
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refresh-bound");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer = feed_producer(&config, &core);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset_on(&core, 1)]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP)
        // The read of the leaderless partition fails either way.
        .with_request_bound(STEP),
    );
    // The first pass caches the leaderless partition, so the second
    // pass's read fails from the cache and sends only the refresh.
    gate.run_pass();
    assert_eq!(core.lock().gating.len(), 1, "the unit left the gate");
    // librdkafka re-queries a leaderless partition of a topic the lister
    // knows on its own, so that query can take a hold before the refresh.
    for _ in 0..3 {
        cluster.hold_next_reply(1, RDKafkaApiKey::Metadata, 2 * HANG);
    }
    assert!(
        gate.start_pass().returned_within(HANG),
        "a refresh with no answer held the pass past its step"
    );
    // librdkafka ends the refresh at its timeout, the step, so at most
    // the clocks' rounding is left of it.
    let left = core.lock().step_left.expect("the pass waited");
    assert!(left < STEP / 2, "the wait after the refresh took {left:?}");
}

/// Pins that a pass which reads every watermark it needs admits its
/// units and returns without waiting a step: with a step of an hour, a
/// pass over one unit on a partition with a leader returns, and the unit
/// is buffered for the reader once the broker acks its attempt record
/// after the pass has returned.
#[test]
fn a_pass_that_reads_every_watermark_returns_without_waiting() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-no-rest");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let offset = offset_on(&core, 0);
    wait_until(HANG, "partition 0 reports its watermarks", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 0, Duration::from_millis(500))
            .is_ok()
    });
    // The ack lands after the pass returns, so the unit is buffered only
    // while the test's producer outlives the gate's.
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_secs(3600)),
    );
    assert!(
        gate.start_pass().returned_within(HANG),
        "a pass that read every watermark waited a step"
    );
    wait_until(HANG, "the unit is buffered", || {
        core.lock().ready.len() == 1
    });
}

/// Pins that a watermark read whose low-watermark request was refused
/// does not count its partition as caught up: librdkafka reports such a
/// read as two equal watermarks, as it does an empty partition. With
/// `NOT_LEADER_FOR_PARTITION` on the first ListOffsets request and a
/// record no follower has read, the unit stays at the gate.
#[test]
fn a_refused_low_watermark_request_keeps_the_unit_at_the_gate() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lwm");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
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
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::new(clock.clone())));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
    }
    meet_a_broker(producer.client());
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            bound,
        )
        .with_step(STEP),
    );
    let capture = spate_test::LogCapture::new();
    // librdkafka serves the refusal as the read's error when its reply
    // is served alone; only a pass that waits for the follower took the
    // equal watermarks the test is about.
    wait_until(HANG, "a pass waits for the follower", || {
        cluster.request_errors(
            RDKafkaApiKey::ListOffsets,
            &[
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
            ],
        );
        let waited = attempt::lock(&core.ledger).gate_waits;
        pass_during(
            &core,
            &gate,
            &capture,
            || attempt::lock(&core.ledger).gate_waits > waited,
            || clock.advance(bound),
        );
        assert_eq!(core.lock().gating.len(), 1, "admitted with an empty ledger");
        capture
            .lines()
            .iter()
            .any(|l| l.contains("did not catch up"))
    });
}

/// Pins that the requests reading equal watermarks again report their
/// own refusal: on an empty attempt partition whose watermark read
/// succeeds, a refused low-watermark request stops the feed, naming the
/// read, and the unit stays at the gate.
#[test]
fn a_refused_request_reading_equal_watermarks_again_stops_the_feed() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-reread");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
    }
    meet_a_broker(producer.client());
    let mut errors = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; 2];
    errors.extend([RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 50]);
    cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(STEP * 100),
    );
    gate.run_pass();
    let st = core.lock();
    let reason = &st.signal.latched().expect("the feed stopped").reason();
    assert!(
        reason.contains("reading the watermarks of `units-attempts`"),
        "{reason}"
    );
    assert_eq!(st.gating.len(), 1, "the unit was admitted");
}

/// Pins that a pass which reaches its bound while reading watermarks
/// keeps what it read: with a bound of an hour on the feed's clock, passed
/// while the broker that leads attempt partition 1 holds its reply, the
/// unit on partition 0, read first, is admitted, the units on partitions
/// 1 and 2 wait at the gate, and the warning names both as not read and
/// partition 1 as the slowest read. Partition 2 holds a record, so its
/// watermarks differ and only the check before its first request keeps
/// it unread.
#[test]
fn a_pass_that_reaches_its_bound_while_reading_admits_what_it_read() {
    let cluster = MockKafka::with_brokers(2);
    for topic in ["units", "units-retry", "units-dead"] {
        cluster.create_topic(topic, 1, 1).unwrap();
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
    }
    cluster.create_topic(ATTEMPTS, 3, 1).unwrap();
    for (partition, leader) in [(0, 1), (1, 2), (2, 1)] {
        cluster
            .partition_leader(ATTEMPTS, partition, Some(leader))
            .unwrap();
    }
    let brokers = cluster.bootstrap_servers();
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    records
        .send(
            BaseRecord::to(ATTEMPTS)
                .partition(2)
                .key("other")
                .payload(&attempt::encode(1)),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    records.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("gate-bound-reads");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n"
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(
        &config,
        std::num::NonZeroU32::new(3).unwrap(),
        SyncClock::new(clock.clone()),
    ));
    let producer: Producer = feed_producer(&config, &core);
    let on = |partition| offset_on(&core, partition);
    let offsets = [on(0), on(1), on(2)];
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let mut sorted = offsets;
        sorted.sort_unstable();
        for offset in sorted {
            let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
            st.gating.push_back(Gating {
                receipt,
                unit: Unit::new(format!("u{offset}"), Vec::new()),
                identity: identity(&core, offset),
            });
        }
    }
    wait_until(HANG, "partitions 0 and 2 report their watermarks", || {
        [0, 2].into_iter().all(|partition| {
            producer
                .client()
                .fetch_watermarks(ATTEMPTS, partition, Duration::from_millis(500))
                .is_ok()
        })
    });
    cluster.broker_round_trip_time(2, 2 * HANG).unwrap();
    let capture = spate_test::LogCapture::new();
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            bound,
        )
        .with_step(Duration::from_secs(1)),
    );
    // Three requests read empty partition 0; the fourth is partition 1's,
    // which its broker holds until the bound has passed.
    pass_during(
        &core,
        &gate,
        &capture,
        || core.gate_reads.load(Ordering::SeqCst) == 4,
        || {
            clock.advance(bound);
            // The mock works out a reply's delay as it writes it, so this
            // lets the held reply go.
            cluster.broker_round_trip_time(2, Duration::ZERO).unwrap();
        },
    );
    let waiting: Vec<String> = core
        .lock()
        .gating
        .iter()
        .map(|g| g.unit.id.clone())
        .collect();
    let mut expected = vec![format!("u{}", offsets[1]), format!("u{}", offsets[2])];
    expected.sort_unstable();
    let mut got = waiting.clone();
    got.sort_unstable();
    assert_eq!(got, expected, "the units at the gate");
    wait_until(HANG, "the unit on partition 0 is buffered", || {
        core.lock().ready.len() == 1
    });
    assert_eq!(core.lock().ready[0].unit.id, format!("u{}", offsets[0]));
    let warning = capture.lines().join("\n");
    assert!(
        warning.contains("`units-attempts` partitions 1, 2;")
            && warning.contains("slowest read, of partition 1, took 3600s"),
        "{warning}"
    );
    assert!(!warning.contains("did not catch up"), "{warning}");
}

/// Pins that equal watermarks are read again only before the pass's
/// bound: with a bound of an hour on the feed's clock, passed while the
/// broker holds the watermark read of empty attempt partition 0, the read
/// returns past the bound, the unit waits at the gate, and the warning
/// names partition 0 as not read.
#[test]
fn equal_watermarks_read_past_the_bound_are_not_read_again() {
    let cluster = MockKafka::with_brokers(2);
    for topic in ["units", "units-retry", "units-dead"] {
        cluster.create_topic(topic, 1, 1).unwrap();
        cluster.partition_leader(topic, 0, Some(1)).unwrap();
    }
    cluster.create_topic(ATTEMPTS, 1, 1).unwrap();
    cluster.partition_leader(ATTEMPTS, 0, Some(2)).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-bound-reread");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "kafka:\n  group_id: {group}\n  topic: units\n  \
         retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n"
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let clock = TestClock::frozen();
    let core = Arc::new(Core::new(
        &config,
        std::num::NonZeroU32::MIN,
        SyncClock::new(clock.clone()),
    ));
    let producer: Producer = feed_producer(&config, &core);
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
    }
    wait_until(HANG, "partition 0 reports its watermarks", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 0, Duration::from_millis(500))
            .is_ok()
    });
    cluster.broker_round_trip_time(2, 2 * HANG).unwrap();
    let capture = spate_test::LogCapture::new();
    let bound = Duration::from_secs(3600);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            bound,
        )
        .with_step(Duration::from_secs(1)),
    );
    pass_during(
        &core,
        &gate,
        &capture,
        || core.gate_reads.load(Ordering::SeqCst) == 1,
        || {
            clock.advance(bound);
            cluster.broker_round_trip_time(2, Duration::ZERO).unwrap();
        },
    );
    assert_eq!(core.gate_reads.load(Ordering::SeqCst), 1, "read again");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1, "the unit was admitted");
    assert!(st.signal.latched().is_none());
    let warning = capture.lines().join("\n");
    assert!(
        warning.contains("`units-attempts` partition 0;"),
        "{warning}"
    );
}

/// Pins that a pass which put deliveries back for a failed watermark read
/// waits before the next pass, and that a stop ends the wait: with a
/// step of an hour, the pass is still running once its unit is back at
/// the gate, and returns once the feed stops.
#[test]
fn a_pass_after_a_failed_watermark_read_waits_a_step() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-rest");
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let offset = offset_on(&core, 1);
    cluster.partition_leader(ATTEMPTS, 1, None).unwrap();
    wait_until(HANG, "partition 1 reports no leader", || {
        producer
            .client()
            .fetch_watermarks(ATTEMPTS, 1, Duration::from_millis(500))
            .is_err()
    });
    core.lock().tracker.assign([tp(0)]);
    gate_units(&core, &[offset]);
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer,
            attempt::test_lister(&config),
            Duration::from_secs(3600),
        )
        .with_step(Duration::from_secs(3600)),
    );
    let pass = gate.start_pass();
    // The unit was at the gate before the pass began, so the pass's
    // first step wait is the one after putting it back.
    let mut returned = false;
    wait_until(HANG, "the pass waits after putting the unit back", || {
        returned = pass.returned_within(Duration::ZERO);
        let st = core.lock();
        returned || (st.gating.len() == 1 && st.admitting == 0 && st.step_waits >= 1)
    });
    assert!(!returned, "the pass returned without waiting");
    crate::feed::stop(&core);
    assert!(pass.returned_within(HANG), "the stop did not end the wait");
}

/// Pins that the follower wakes a gate waiting for it to catch up: the
/// gate, at a step of an hour, takes a unit while no follower runs and
/// waits in its catch-up; the follower then starts, reads the record
/// already on each attempt partition, and the unit reaches the reader.
#[test]
fn a_follower_that_catches_up_wakes_the_gate() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("follower-wakes");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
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
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let gate = ForgetOnPanic::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(3600))
        .spawn()
        .unwrap(),
    );
    let _stop = StopOnDrop(Arc::clone(&core));
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
        core.gate_wake.notify_all();
    }
    wait_until(HANG, "the gate takes the unit", || {
        core.lock().admitting == 1
    });
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let feed = ForgetOnPanic::new(KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: None,
        gate: Some(gate.into_inner()),
        follower: Some(follower),
        refetch: None,
        depth: None,
    });
    wait_until(HANG, "the unit is buffered", || buffered(&feed) == 1);
    assert_eq!(core.lock().ready[0].deliveries, 1);
    assert_returns(cluster, HANG, "dropping the feed", move || {
        drop(feed.into_inner());
    });
}

/// Pins that dropping a feed returns while its gate waits for the
/// follower to catch up: with no follower and a record on each attempt
/// partition, the gate waits in its catch-up with a step of an hour.
/// The drop begins once the gate is parked on the ledger's condvar, so
/// a missing notify of it fails here. The stop flag stored outside the
/// state lock shows here only as a race; `stop` is reviewed by reading.
#[test]
fn a_dropped_feed_wakes_a_gate_waiting_for_the_follower() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("gate-follower");
    let records: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    for partition in 0..2 {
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
    let config = Trusted::from_section(&section(&group), &brokers).unwrap();
    let core = Arc::new(Core::new(&config, TWO, SyncClock::system()));
    let producer: Producer = feed_producer(&config, &core);
    let gate = ForgetOnPanic::new(
        Gate::new(
            Arc::clone(&core),
            Producer::clone(&producer),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(3600))
        .spawn()
        .unwrap(),
    );
    let _stop = StopOnDrop(Arc::clone(&core));
    {
        let mut st = core.lock();
        st.tracker.assign([tp(0)]);
        let receipt = st.tracker.deliver(&tp(0), 0).unwrap();
        st.gating.push_back(Gating {
            receipt,
            unit: Unit::new("u", Vec::new()),
            identity: identity(&core, 0),
        });
        core.gate_wake.notify_all();
    }
    // Counted under the ledger's lock that the wait releases, so the
    // gate is parked on the ledger's condvar once this reads 1.
    wait_until(HANG, "the gate waits on the ledger", || {
        attempt::lock(&core.ledger).gate_waits == 1
    });
    let feed = KafkaFeed {
        core,
        producer,
        thread: None,
        gate: Some(gate.into_inner()),
        follower: None,
        refetch: None,
        depth: None,
    };
    assert_returns(cluster, HANG, "dropping the feed", move || drop(feed));
}
