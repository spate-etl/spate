use super::*;

/// Pins the close's order: it waits for the tombstone in flight,
/// commits the offset that tombstone finishes, and leaves the group
/// before it settles. The broker's round trip is slowed so the
/// tombstone is confirmed hundreds of milliseconds after it is sent; a
/// close that commits at once commits the unit's own offset. The mock
/// refuses a commit from a member that has left, so the commit landing
/// shows it came first.
#[test]
fn a_close_commits_what_finished_then_leaves() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
    assert!(returns_within(HANG, move || drop(feed)));
}

/// Pins that a handed-back unit holds its partition's commit point: the
/// close commits below it though a later unit finished.
#[test]
fn a_handed_back_unit_holds_its_partitions_commit_point() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-handed-back");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 3);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    feed.hand_back(deliveries[1].receipt).unwrap();
    feed.acknowledge(deliveries[2].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Drive `d` until its position on the work topic's partition reads
/// `offset`.
fn served_to(d: &mut Driver, offset: i64) {
    drive(d, "the position reaches the offset", |d| {
        position(d) == Offset::Offset(offset)
    });
}

/// Pins that a close commits past a marker the thread served.
/// Regression for #1728.
#[test]
fn a_close_commits_past_a_marker_it_served() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("close-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    served_to(&mut d, 2);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(2));
}

/// Pins that a stop with no close commits past a marker the thread
/// served. Regression for #1728.
#[test]
fn a_drop_commits_past_a_marker_it_served() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("drop-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    served_to(&mut d, 2);
    drop(feed);
    ends_answered(&cluster, d);
    assert_eq!(committed(&brokers, &group), Some(2));
}

/// Pins that a handed-back unit holds a marker behind it: the close
/// commits below the unit though the position is past both.
#[test]
fn a_handed_back_unit_holds_a_marker_behind_it() {
    let cluster = cluster_with(3);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("handed-back-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 3);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    feed.hand_back(deliveries[1].receipt).unwrap();
    feed.acknowledge(deliveries[2].receipt).unwrap();
    served_to(&mut d, 4);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that a latched feed reads no position into a commit: librdkafka
/// may have skipped an offset, and a position could pass the unit there.
#[test]
fn a_latched_feed_retires_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("latched-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    served_to(&mut d, 2);
    d.core.latch("a test latch");
    d.commit_finished("periodic");
    assert_eq!(committed(&brokers, &group), None);
    assert_eq!(core.lock().tracker.commit_point(&work()), Some(1));
    admission.stop();
}

/// Pins that a position does not cross a rebalance: with the first unit
/// unfinished and the position past a marker, a revocation and a new
/// assignment leave a position that commits nothing, and the units come
/// again from the commit.
#[test]
fn a_position_from_before_a_rebalance_commits_nothing() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("rebalance-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    served_to(&mut d, 3);
    d.call_bound = HOUR;
    let assigned = d.consumer.assignment().unwrap();
    for intent in [Intent::Revoke(assigned.clone()), Intent::Assign(assigned)] {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    }
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the rebalance", Driver::serve_intents);
    assert_eq!(position(&d), Offset::Invalid, "before the first poll");
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "a position from before the rebalance reached a commit"
    );
    drive(&mut d, "the units come again", |d| {
        d.core.lock().gating.len() == 2
    });
    drop((d, cluster));
}

/// Pins that a marker behind a partition paused by a full buffer passes
/// once the partition resumes and its units finish.
#[test]
fn a_marker_behind_a_paused_partition_passes_once_it_resumes() {
    let units = 2 * READY_CAPACITY;
    let cluster = cluster_with(units);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    let group = spate_test::unique_name("paused-marker");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive_until_paused(&mut d, "the thread pauses");
    let end = i64::try_from(units).unwrap() + 1;
    finish_every_unit(&mut d, &feed, units, end);
    admission.stop();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(end));
}

/// Pins that a fetch error does not move the position past the offsets it
/// failed on: the commit holds until the unit is delivered, and passes the
/// marker behind it once the unit finishes.
#[test]
fn a_fetch_error_before_a_marker_passes_it_only_after_the_unit() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    // A code the fetch reply's named arms do not take.
    cluster.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_MSG],
    );
    let group = spate_test::unique_name("fetch-error-marker");
    // The empty retry partition starts through a ListOffsets round trip.
    // With a committed start the work partition is in the first Fetch,
    // which takes the error; on the retry partition alone the error is
    // lost to its first end-of-partition.
    let start: BaseConsumer = raw_config()
        .set("bootstrap.servers", &brokers)
        .set("group.id", &group)
        .build()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset("units", 0, Offset::Offset(0))
        .unwrap();
    start.commit(&tpl, CommitMode::Sync).unwrap();
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    // The reader takes the retryable error, as `receive` would, and
    // passes over it.
    drive(
        &mut d,
        "the fetch error reaches the poll",
        |d| matches!(d.core.lock().signal.check(), Err(e) if e.kind() == FeedErrorKind::Retryable),
    );
    d.call_bound = HOUR;
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(0));
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    // Stopped any earlier, the feed holds its periodic commit without
    // waiting for the group's answer.
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "the commit passed a unit not finished"
    );
    admission.stop();
    feed.acknowledge(delivery.receipt).unwrap();
    served_to(&mut d, 2);
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(2));
    drop(cluster);
}

/// Pins that a message naming no unit holds a marker behind it until its
/// dead-letter write is confirmed: the position passes both, and the
/// commit stays at the message.
#[test]
fn a_message_with_no_unit_holds_a_marker_behind_it() {
    let cluster = cluster_holding([Some(&[0xff, 0xfe][..])]);
    let brokers = cluster.bootstrap_servers();
    write_marker(&brokers);
    // Retriable, so the dead-letter write stays in flight.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 1000],
    );
    let group = spate_test::unique_name("no-unit-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    served_to(&mut d, 2);
    d.call_bound = HOUR;
    let (cluster, d, _) = on_driver_answered(cluster, d, "the periodic commit", |d| {
        d.commit_finished("periodic")
    });
    assert!(
        committed(&brokers, &group).is_none_or(|at| at <= 0),
        "the commit passed a write not confirmed"
    );
    drop((d, cluster));
}

/// Finish every unit waiting at the gate.
fn finish_gated(d: &Driver) {
    let mut st = d.core.lock();
    while let Some(entry) = st.gating.pop_front() {
        assert!(st.tracker.acknowledge(entry.receipt));
    }
}

/// Pins that a fetch reset holds a marker behind the units it reads
/// again: no commit passes a unit read again until it finishes, and the
/// commit then reaches the end.
#[test]
fn a_fetch_reset_holds_markers_behind_the_units_read_again() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("reset-marker");
    let (_, _, _, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the units are read", |d| {
        d.core.lock().gating.len() == 2
    });
    d.call_bound = HOUR;
    finish_gated(&d);
    let (cluster, mut d, _) = on_driver_answered(cluster, d, "the first commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(2));

    // A first Fetch at the partition's end reports the end in place of an
    // error, so the second error lands on the Fetch after it.
    cluster.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_OUT_OF_RANGE; 2],
    );
    write_marker(&brokers);
    drive(&mut d, "the units come again", |d| {
        d.core.lock().gating.len() == 2
    });
    served_to(&mut d, 3);
    let (cluster, d, _) = on_driver_answered(cluster, d, "the commit read again", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(
        committed(&brokers, &group),
        Some(0),
        "the commit passed a unit read again"
    );

    finish_gated(&d);
    let (cluster, d, _) = on_driver_answered(cluster, d, "the last commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(3));
    drop((d, cluster));
}

/// Pins that closing a latched feed settles at once with the latched
/// error, and that the consumer thread then commits nothing.
#[test]
fn closing_a_latched_feed_settles_with_its_error_and_commits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-latched");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    admission.stop();
    acknowledge_first(&d);
    core.latch("a test latch");
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal);
    assert_eq!(err.reason(), "a test latch");
    consumer::run(d);
    assert_eq!(committed(&brokers, &group), None);
}

/// Pins that a close reaching a consumer thread that holds nothing
/// settles `Ok` once the thread has ended, the stop waking its loop.
#[test]
fn an_idle_close_settles_ok_and_leaves() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-idle");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let thread = spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap();
    let mut feed = feed_over(&core, &producer, Some(thread));
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    wait_until(HANG, "the close settles", || {
        closing.try_outcome().is_some()
    });
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    let thread = feed.thread.take().expect("the consumer thread");
    assert!(
        returns_within(HANG, move || drop(thread)),
        "the consumer thread did not end"
    );
}

/// Pins that a close given no time rejects as Retryable when a
/// tombstone is still in flight, and commits nothing past its unit.
#[test]
fn a_close_with_no_time_left_commits_only_what_was_confirmed() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-no-time");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    // The client retries this refusal, so the tombstone stays in flight.
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_NOT_ENOUGH_REPLICAS; 1000],
    );
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(Duration::ZERO).expect("a close");
    let context = Arc::downgrade(d.consumer.context());
    ends(&cluster, d);
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable);
    assert!(
        err.reason().contains("writes still in flight"),
        "{}",
        err.reason()
    );
    // The consumer closes behind its last commit's answer, off the thread
    // that ended, so no commit lands after this.
    wait_until(HANG, "the consumer has closed", || {
        context.strong_count() == 0
    });
    assert_ne!(committed(&brokers, &group), Some(1));
}

/// Pins that a close whose last commit the broker refuses rejects as
/// Retryable naming the commit, and that the warning names the close.
#[test]
fn a_close_whose_commit_fails_rejects() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-commit-fails");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 1);
    feed.acknowledge(deliveries[0].receipt).unwrap();
    // A code librdkafka does not retry on its own.
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_METADATA_TOO_LARGE],
    );
    let mut closing = feed.close(HOUR).expect("a close");
    let lines = ends_answered(&cluster, d);
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Retryable);
    assert!(
        err.reason().contains("last commit failed"),
        "{}",
        err.reason()
    );
    assert!(
        lines
            .iter()
            .any(|l| l.contains("committing the feed's offsets failed")
                && l.contains("commit=\"on close\"")),
        "{lines:#?}"
    );
    assert_eq!(committed(&brokers, &group), None);
}

/// Pins that a gate pass under way when the feed stops receiving admits
/// none of what it took: the unit goes back to the gate with no attempt
/// record. The broker holds the pass's watermark read until the stop has
/// landed.
#[test]
fn a_pass_under_way_at_the_stop_admits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-mid-pass");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the unit waits at the gate", |d| {
        d.core.lock().gating.len() == 1
    });
    cluster.broker_round_trip_time(1, 2 * HANG).unwrap();
    let gate = Arc::new(
        Gate::new(
            Arc::clone(&core),
            producer.clone(),
            attempt::test_lister(&config),
            config.delivery_timeout,
        )
        .with_step(Duration::from_secs(5)),
    );
    let pass = gate.start_pass();
    wait_until(HANG, "the pass takes the unit and begins a read", || {
        core.gate_reads.load(Ordering::SeqCst) > 0
    });
    feed.stop_receiving();
    cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    pass.join("the pass returns");
    let st = core.lock();
    assert_eq!(st.gating.len(), 1, "the unit left the gate");
    assert_eq!(st.admitting, 0);
    assert!(st.ready.is_empty(), "the unit was admitted");
}

/// Pins that a close sends the tombstone a confirmed dead-letter write
/// queued, so the last commit passes the dead-lettered unit and the
/// next owner does not move a second copy.
#[test]
fn a_close_commits_past_a_unit_dead_lettered_before_it() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-dead-letter");
    let section: FeedSection = serde_yaml::from_str(&format!(
        "attempt_cap: 1\nkafka:\n  group_id: {group}\n  \
         topic: units\n  retry_topic: units-retry\n  dead_letter_topic: units-dead\n  \
         attempt_topic: {ATTEMPTS}\n  statistics_interval: 0s\n  rdkafka:\n    \
         session.timeout.ms: \"{}\"\n    heartbeat.interval.ms: \"2000\"\n",
        LONG_SESSION.as_millis()
    ))
    .unwrap();
    let config = Trusted::from_section(&section, &brokers).unwrap();
    let (core, producer, mut d) = crate::feed::parts(&config, TWO, SyncClock::system()).unwrap();
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        d.core.lock().ready.len() == 1
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    // At the cap: the unit goes to the dead-letter topic, and its
    // tombstone is queued once that write is confirmed. Stopping the
    // gate and the follower first would set the stop flag, which
    // queues no tombstone.
    feed.fail(delivery.receipt, "a test failure").unwrap();
    wait_until(HANG, "the dead-letter write is confirmed", || {
        !core.lock().resends.is_empty()
    });
    admission.stop();
    let mut closing = feed.close(HOUR).expect("a close");
    ends_answered(&cluster, d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that a latch landing after the consumer thread has taken the
/// close rejects the close with the latched error.
#[test]
fn a_latch_during_the_close_rejects_it_with_the_latched_error() {
    let cluster = cluster_with(2);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-latch");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    let admission = admission(&config, &core, &producer, STEP);
    let deliveries = received(&mut d, &feed, admission, 2);
    // The broker holds the tombstone's answer until the feed has latched,
    // so the latch lands while the close waits for that write.
    cluster.broker_round_trip_time(1, 2 * HANG).unwrap();
    feed.acknowledge(deliveries[0].receipt).unwrap();
    let mut closing = feed.close(HOUR).expect("a close");
    let waits = Arc::clone(&d.waits);
    let latching = std::thread::spawn({
        let cluster = cluster.clone();
        move || {
            wait_until(HANG, "the close waits for the write in flight", || {
                let waits = waits.lock().unwrap();
                waits.iter().any(|w| matches!(w, Wait::Flush(_)))
            });
            core.latch("a test latch");
            cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
        }
    });
    ends(&cluster, d);
    latching.join().expect("the feed latched");
    let err = closing.try_outcome().expect("settled").unwrap_err();
    assert_eq!(err.kind(), FeedErrorKind::Fatal, "{}", err.reason());
    assert_eq!(err.reason(), "a test latch");
}

/// Pins that a close settles only once the consumer is gone: the
/// confirmation's waker runs after the consumer's context is released.
#[test]
fn a_close_settles_after_the_consumer_has_left() {
    use std::future::Future as _;
    use std::sync::{Mutex, Weak};
    use std::task::{Context, Wake, Waker};

    struct Probe {
        context: Weak<crate::context::SourceContext>,
        at_settle: Mutex<Option<usize>>,
    }
    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            *self.at_settle.lock().unwrap() = Some(self.context.strong_count());
        }
    }

    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("close-after-leave");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let probe = Arc::new(Probe {
        context: Arc::downgrade(d.consumer.context()),
        at_settle: Mutex::new(None),
    });
    let feed = feed_over(&core, &producer, None);
    let mut closing = feed.close(Duration::from_secs(10)).expect("a close");
    let waker = Waker::from(Arc::clone(&probe));
    assert!(
        std::pin::Pin::new(&mut closing)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    consumer::run(d);
    assert_eq!(closing.try_outcome(), Some(Ok(())));
    assert_eq!(
        *probe.at_settle.lock().unwrap(),
        Some(0),
        "the close settled while the consumer was still held"
    );
}

/// Pins that a close's flush waits until half of `within` past the close's
/// start, so time the close spent before the consumer thread took it comes
/// off the flush. Regression for #2042.
#[test]
fn the_flush_waits_until_half_the_close() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("flush-since", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(Duration::from_secs(10)).expect("a close");
    clock.advance(Duration::from_secs(4));
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(Duration::from_secs(1)))
    );
    drop(feed);
}

/// Pins that a close whose half-way point is past the clock's range gets
/// no flush, where the producer's flush would panic adding the wait to
/// the clock.
#[test]
fn the_flush_of_a_close_past_the_clock_does_not_wait() {
    let clock = TestClock::frozen();
    let (cluster, _, core, producer, d) =
        past_a_marker("flush-edge", SyncClock::new(clock.clone()));
    let waits = Arc::clone(&d.waits);
    let feed = feed_over(&core, &producer, None);
    let _closing = feed.close(Duration::MAX).expect("a close");
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(Duration::ZERO))
    );
    drop(feed);
}

/// Pins that a feed stopped without a close flushes for `STOP_SETTLE`.
#[test]
fn a_stop_without_a_close_flushes_for_the_settle() {
    let clock = TestClock::frozen();
    let (cluster, _, core, _, d) = past_a_marker("flush-stop", SyncClock::new(clock));
    let waits = Arc::clone(&d.waits);
    crate::feed::stop(&core);
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().first(),
        Some(&Wait::Flush(consumer::STOP_SETTLE))
    );
}

/// Pins that a feed that latches with no close hands its consumer's close
/// off for the whole close wait.
#[test]
fn a_latched_stop_hands_off_for_the_close_wait() {
    let clock = TestClock::frozen();
    let (cluster, _, core, _, d) = past_a_marker("latch-stop", SyncClock::new(clock));
    let waits = Arc::clone(&d.waits);
    core.latch("a test latch");
    ends(&cluster, d);
    assert_eq!(
        waits.lock().unwrap().last(),
        Some(&Wait::Handoff(crate::client::CLOSE_WAIT))
    );
}
