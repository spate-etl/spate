use super::*;

/// Pins that [`ForgetOnPanic`] leaves its value undropped while a panic
/// unwinds: the value is a thread blocked until the test lets it go, so
/// a drop that joined it would hold the unwind.
#[test]
fn a_value_held_against_a_panic_is_not_dropped_while_unwinding() {
    let (release, held) = mpsc::channel::<()>();
    let thread = spawn_thread("spate-kafka-held", move || {
        let _ = held.recv();
    })
    .unwrap();
    let unwound = returns_within(HANG, move || {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = ForgetOnPanic::new(thread);
            panic!("a failed wait");
        }));
    });
    drop(release);
    assert!(unwound, "the unwind joined the held thread");
}

/// Pins that [`ForgetOnPanic`] drops its value when no panic unwinds.
#[test]
fn a_value_held_against_a_panic_is_dropped_otherwise() {
    let shared = Arc::new(());
    drop(ForgetOnPanic::new(Arc::clone(&shared)));
    assert_eq!(Arc::strong_count(&shared), 1, "the value was not dropped");
}

/// Pins that dropping the feed's consumer thread returns with an assignment
/// on its queue, and that the callback defers nothing during the close.
#[test]
fn dropping_a_driver_with_a_queued_assignment_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-queued-assign");
    let config =
        Trusted::from_section(&section_with(&group, "    debug: cgrp\n"), &brokers).unwrap();
    let (_, _producer, d) = crate::feed::parts(&config, TWO, SyncClock::system()).unwrap();
    crate::testutil::stop_at(&d.consumer, crate::testutil::ASSIGN_STOP);
    let context = Arc::clone(d.consumer.context());
    assert_returns(cluster, HANG, "dropping the consumer thread", move || {
        drop(d)
    });
    let intents = context.intents.lock().unwrap();
    assert!(intents.is_empty(), "the close deferred: {intents:?}");
}

/// Pins that dropping the driver returns with a lost assignment's
/// revocation queued and the intent lock poisoned, as after a panic on
/// the feed thread. Regression for #1684.
#[test]
fn a_poisoned_drop_with_a_lost_revocation_queued_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("poisoned-lost-revoke");
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    queue_a_lost_revocation(&cluster, &mut d);
    let context = Arc::clone(d.consumer.context());
    let _ = std::thread::spawn(move || {
        let _held = context.intents.lock().unwrap();
        panic!("poisoning the intent lock");
    })
    .join();
    assert_returns(cluster, HANG, "dropping the driver", move || drop(d));
}

/// Pins that dropping the driver answers a lost assignment's revocation
/// it deferred. The consumer's close waits on that answer and has no
/// other source of it.
#[test]
fn dropping_a_driver_with_a_lost_revocation_queued_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-lost-revoke");
    let (_, _core, _producer, mut d) = parts_for(&brokers, &group);
    queue_a_lost_revocation(&cluster, &mut d);
    assert!(d.consumer.assignment_lost(), "the assignment is not lost");
    assert_returns(cluster, HANG, "dropping the driver", move || drop(d));
}

/// Leave `d` owning its partitions with a lost assignment's revocation
/// deferred on its queue and unserved.
fn queue_a_lost_revocation(cluster: &MockKafka, d: &mut Driver) {
    drive(d, "the driver owns its partitions", |d| owns(d) == 2);
    cluster.request_errors(
        RDKafkaApiKey::Heartbeat,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID],
    );
    wait_until(HANG, "a revocation queued", || {
        d.poll();
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .iter()
            .any(|i| matches!(i, Intent::Revoke(_)))
    });
}

/// Pins that a panic on the feed's thread while it holds partitions
/// stops the feed with a Fatal error naming the consumer thread, that
/// dropping the feed then returns, the unwind closing the consumer as a
/// normal stop does, and that the panic is logged once beside the stop.
#[test]
fn a_panic_on_the_feed_thread_stops_the_feed_and_its_drop_returns() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("panic");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let context = Arc::clone(d.consumer.context());
    let mut reason = None;
    let mut dropped = false;
    let lines = spate_test::capture_logs(tracing::Level::ERROR, || {
        let thread = spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap();
        // A poisoned intent lock makes the thread's next look at it panic.
        let _ = std::thread::spawn(move || {
            let _held = context.intents.lock().unwrap();
            panic!("poisoning the intent lock");
        })
        .join();
        let feed = KafkaFeed {
            core,
            producer,
            thread: Some(thread),
            gate: None,
            follower: None,
            refetch: None,
            depth: None,
        };
        wait_until(HANG, "the feed stops", || match feed.receive(1) {
            Err(e) if e.kind() == FeedErrorKind::Fatal => {
                reason = Some(e.reason().to_owned());
                true
            }
            _ => false,
        });
        dropped = returns_within(HANG, move || drop(feed));
    });
    if !dropped {
        // Its clients are still connected; dropping it would wait on them.
        std::mem::forget(cluster);
    }
    assert!(dropped, "dropping the feed did not return");
    assert_eq!(
        reason.as_deref(),
        Some("the Kafka feed's consumer thread panicked")
    );
    assert_eq!(
        lines,
        [
            "ERROR spate_kafka::feed: the Kafka feed stopped \
             error=feed error (Fatal): the Kafka feed's consumer thread panicked",
            "ERROR spate_core::task: background thread panicked \
             thread=\"spate-kafka-feed\" panic=\"intent lock: PoisonError { .. }\"",
        ]
    );
}

/// Pins that dropping a feed returns once its follower thread has
/// ended: the follower's share of the ledger is gone when the drop
/// returns, although its poll can take up to `POLL_TIMEOUT` to end.
#[test]
fn dropping_a_feed_joins_its_follower_thread() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("drop-follower");
    let (config, core, producer, d) = parts_for(&brokers, &group);
    drop(d);
    // A clone held here keeps the producer's shutdown out of the drop,
    // which would otherwise give an unjoined follower time to end.
    let _producer = producer.clone();
    let follower = Follower::new(&config, Arc::clone(&core))
        .unwrap()
        .spawn()
        .unwrap();
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: None,
        gate: None,
        follower: Some(follower),
        refetch: None,
        depth: None,
    };
    assert_returns(cluster, HANG, "dropping the feed", move || drop(feed));
    assert_eq!(
        Arc::strong_count(&core.ledger),
        1,
        "the follower thread outlived the drop"
    );
}
