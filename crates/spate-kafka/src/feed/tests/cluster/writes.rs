use super::*;

/// Pins that the consumer thread sends a write queued to be sent again
/// once it is due on the feed's clock.
#[test]
fn a_queued_write_is_sent_once_due_on_the_feed_clock() {
    use crate::feed::write::{Outgoing, Write};
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("resend-due");
    let clock = TestClock::frozen();
    // Ahead of real time, so a due time compared with the system clock
    // is never reached.
    clock.advance(Duration::from_secs(3600));
    let (_, core, producer, d) = parts_on(&brokers, &group, SyncClock::new(clock.clone()));
    let (confirmer, _confirmation) = spate_core::feed::confirmation();
    let unit = Unit::new("u", b"x".to_vec());
    let message = Outgoing::unit(Arc::clone(&core.topics.work), &unit, 0, None);
    let due = core.clock().now();
    core.lock()
        .resends
        .push((due, Write::Publish { message, confirmer }));
    let feed = KafkaFeed {
        core: Arc::clone(&core),
        producer,
        thread: Some(spawn_thread("spate-kafka-feed", move || consumer::run(d)).unwrap()),
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    };
    wait_until(HANG, "the queued write is sent", || {
        core.lock().resends.is_empty()
    });
    drop(feed);
}

/// Pins that acknowledging returns when librdkafka refuses the
/// tombstone at enqueue for a full queue: the refusal settles inline,
/// which takes the state lock, so the send runs with it released.
#[test]
fn acknowledging_with_a_full_producer_queue_returns() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("full-queue");
    let config = Trusted::from_section(
        &section_with(&group, "    queue.buffering.max.messages: \"1\"\n"),
        &brokers,
    )
    .unwrap();
    let (core, producer, mut d) = crate::feed::parts(&config, TWO, SyncClock::system()).unwrap();
    let admission = admission(&config, &core, &producer, STEP);
    drive(&mut d, "the unit is buffered", |d| {
        !d.core.lock().ready.is_empty()
    });
    let feed = Arc::new(KafkaFeed {
        core,
        producer,
        thread: None,
        gate: None,
        follower: None,
        refetch: None,
        depth: None,
    });
    let delivery = feed.receive(1).unwrap().pop().unwrap();
    cluster.broker_down(1).unwrap();
    let _queued = feed.publish(Unit::new("fills-the-queue", Vec::new()));
    let acknowledging = Arc::clone(&feed);
    // A held state lock is held for good; stopping would wait on it.
    let (admission, _d, cluster) =
        assert_returns((admission, d, cluster), HANG, "acknowledging", move || {
            let _ = acknowledging.acknowledge(delivery.receipt);
        });
    assert_eq!(
        feed.core.lock().resends.len(),
        1,
        "the tombstone is retried"
    );
    cluster.broker_up(1).unwrap();
    admission.stop();
}
