use super::*;

/// [`committed`] as one client call, for a caller whose own wait reads
/// again.
fn committed_once(brokers: &str, group: &str) -> Result<Option<i64>, String> {
    spate_test_support::committed_offsets_once(&in_group(brokers, group), "units", 1)
        .map(|offsets| first_committed(&offsets))
}

/// Pins that a committed-offset read the broker refuses is read again.
/// Regression for #2140.
#[test]
fn a_committed_read_refused_once_is_read_again() {
    let cluster = MockKafka::new();
    cluster.create_topic("units", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-read");
    let member = spate_test_support::consumer(&brokers, &[("group.id", group.as_str())]).unwrap();
    let mut at = TopicPartitionList::new();
    at.add_partition_offset("units", 0, Offset::Offset(3))
        .unwrap();
    member.commit(&at, CommitMode::Sync).unwrap();
    cluster.request_errors(
        RDKafkaApiKey::OffsetFetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    assert_eq!(committed(&brokers, &group), Some(3));
}

/// Pins that stopping the feed waits for a tombstone in flight and
/// commits the offset it finishes. The broker's round trip is slowed so
/// the tombstone is confirmed hundreds of milliseconds after it is sent;
/// a stop that commits at once commits the unit's own offset.
#[test]
fn stopping_commits_what_finished() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer: producer.clone(),
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    };
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    admission.stop();
    cluster
        .broker_round_trip_time(1, Duration::from_millis(300))
        .unwrap();
    feed.acknowledge(delivery.receipt).unwrap();
    ends_answered(&cluster, d);
    assert_eq!(committed(&brokers, &group), Some(1));
}

/// Pins that the periodic commit falls due once the commit interval has
/// passed on the feed's clock since the last commit, and not before.
#[test]
fn the_periodic_commit_falls_due_on_the_feed_clock() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("commit-cadence");
    let clock = TestClock::frozen();
    // Ahead of real time, so a commit stamped on the system clock reads
    // as long past.
    clock.advance(Duration::from_secs(3600));
    let (config, core, producer, mut d) = parts_on(&brokers, &group, SyncClock::new(clock.clone()));
    d.call_bound = HOUR;
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    assert!(!d.commit_if_due(), "due on a clock that has not moved");
    clock.advance(COMMIT_INTERVAL - Duration::from_nanos(1));
    assert!(!d.commit_if_due(), "due before the interval");
    assert_eq!(committed(&brokers, &group), None);
    clock.advance(Duration::from_nanos(1));
    let (cluster, mut d, due) =
        on_driver_answered(cluster, d, "the periodic commit", Driver::commit_if_due);
    assert!(due, "not due at the interval");
    assert_eq!(waits(&d), [Wait::Sent(HOUR)]);
    assert_eq!(committed(&brokers, &group), Some(1));
    assert!(!d.commit_if_due(), "due again with no time passed");
    // Stopped any earlier, the feed holds its periodic commit without
    // waiting for the group's answer.
    admission.stop();
    drop((d, cluster));
}

/// Pins that a revocation commits the offsets its partitions finished,
/// with no periodic commit run. The revocation is queued as the
/// consumer context records one: the mock refuses every commit while a
/// second member's join is in progress.
#[test]
fn a_revocation_commits_what_finished() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("revoke-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    d.call_bound = HOUR;
    acknowledge_first(&d);
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    let (cluster, d, ()) = on_driver_answered(cluster, d, "the revocation", Driver::serve_intents);
    assert_eq!(owns(&d), 0);
    assert_eq!(committed(&brokers, &group), Some(1));
    admission.stop();
    drop((d, cluster));
}

/// Pins that a thread started on a latched feed ends without committing
/// an offset finished before the latch.
#[test]
fn a_latched_feed_commits_nothing_more() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    let thread = std::thread::spawn(move || consumer::run(d));
    let (at, _) = spate_test::wait_for_value(
        HANG,
        "the thread ends or commits",
        || (committed_once(&brokers, &group), thread.is_finished()),
        |(at, finished)| matches!(at, Ok(Some(_))) || *finished,
    );
    assert!(
        !matches!(at, Ok(Some(_))),
        "the latched feed committed: {at:?}"
    );
    thread.join().unwrap();
    assert_eq!(committed(&brokers, &group), None);
    admission.stop();
}

/// Pins that a periodic commit made after a latch commits nothing.
#[test]
fn a_periodic_commit_after_a_latch_commits_nothing() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched-periodic");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    d.commit_finished("periodic");
    assert_eq!(
        committed(&brokers, &group),
        None,
        "the latched feed committed"
    );
    admission.stop();
}

/// Pins that a revocation served after a latch commits nothing.
#[test]
fn a_latched_feed_commits_nothing_on_revocation() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("latched-revoke");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    acknowledge_first(&d);
    d.core.latch("a test latch");
    let assigned = d.consumer.assignment().unwrap();
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Revoke(assigned));
    d.serve_intents();
    assert_eq!(owns(&d), 0);
    assert_eq!(committed(&brokers, &group), None);
    admission.stop();
}

/// Pins that a commit the broker refuses is made again: the refused
/// points go to the next commit, which lands them.
#[test]
fn a_commit_the_broker_refuses_is_made_again() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("refused-commit");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    d.call_bound = HOUR;
    acknowledge_first(&d);
    // A code librdkafka does not retry on its own.
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OFFSET_METADATA_TOO_LARGE],
    );
    let (cluster, d, _) = on_driver_answered(cluster, d, "the refused commit", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(
        committed(&brokers, &group),
        None,
        "the refused commit landed"
    );
    let (cluster, d, _) = on_driver_answered(cluster, d, "the commit made again", |d| {
        d.commit_finished("periodic")
    });
    assert_eq!(committed(&brokers, &group), Some(1));
    admission.stop();
    drop((d, cluster));
}
