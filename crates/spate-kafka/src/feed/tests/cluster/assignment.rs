use super::super::ready;
use super::*;

/// Units produced to each of the work topic's two partitions, more than
/// the buffer holds.
const PER_PARTITION: usize = 2 * READY_CAPACITY;

/// Pins that a partition paused on a full buffer is fetched again after
/// a rebalance hands it back. Worker A fills its buffer and pauses both
/// partitions; worker B joins, and A must read the partition it is then
/// given; B leaves, and A reads every unit of both partitions.
#[test]
fn a_paused_partition_resumes_after_it_is_reassigned() {
    let cluster = MockKafka::new();
    cluster.create_topic("units", 2, 1).unwrap();
    cluster.create_topic("units-retry", 1, 1).unwrap();
    cluster.create_topic("units-dead", 1, 1).unwrap();
    cluster.create_topic(ATTEMPTS, 2, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let producer: BaseProducer = raw_config()
        .set("bootstrap.servers", &brokers)
        .build()
        .unwrap();
    let mut ids = BTreeSet::new();
    for p in 0..2 {
        for i in 0..PER_PARTITION {
            let id = format!("p{p}-{i}");
            producer
                .send(
                    BaseRecord::to("units")
                        .partition(p)
                        .key(id.as_bytes())
                        .payload(b"body"),
                )
                .map_err(|(e, _)| e)
                .unwrap();
            ids.insert(id);
        }
    }
    producer.flush(Duration::from_secs(30)).unwrap();
    let group = spate_test::unique_name("paused");
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let a = connect(&brokers, &group, &io);
    wait_until(HANG, "A owns both partitions with a full buffer", || {
        owned(&a) == 2 && buffered(&a) >= READY_CAPACITY
    });
    let b = connect(&brokers, &group, &io);
    wait_until(HANG, "the members split the partitions", || {
        owned(&a) == 1 && owned(&b) == 1
    });
    wait_until(HANG, "A reads the partition it was given", || {
        buffered(&a) > 0
    });
    drop(b);
    wait_until(HANG, "A owns both partitions again", || owned(&a) == 2);

    let mut read = BTreeSet::new();
    wait_until(HANG, "A reads every unit", || {
        for delivery in a.receive(64).unwrap_or_default() {
            read.insert(delivery.unit.id);
            a.acknowledge(delivery.receipt).unwrap();
        }
        read == ids
    });
}

/// Pins that a fatal rebalance error stops the feed with the error's code
/// as the source.
#[test]
fn a_fatal_rebalance_error_stops_the_feed() {
    let cluster = cluster_with(1);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lost-fatal");
    let (_config, core, _producer, mut d) = parts_for(&brokers, &group);
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Error(
            rdkafka::error::RDKafkaErrorCode::GroupAuthorizationFailed,
        ));
    d.serve_intents();
    let latched = core
        .lock()
        .signal
        .latched()
        .cloned()
        .expect("the feed stopped");
    assert_eq!(latched.kind(), FeedErrorKind::Fatal, "{latched}");
    assert_eq!(latched.reason(), "rebalance error");
    assert_eq!(
        spate_core::error::find_source::<rdkafka::error::RDKafkaErrorCode>(&latched),
        Some(&rdkafka::error::RDKafkaErrorCode::GroupAuthorizationFailed)
    );
}

/// Pins that a rebalance error resumes the partitions the thread paused:
/// once the partitions are assigned again, they are fetched.
#[test]
fn a_rebalance_error_resumes_what_was_paused() {
    let cluster = cluster_with(2 * READY_CAPACITY);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("lost-paused");
    let (config, core, producer, mut d) = parts_for(&brokers, &group);
    let admission = admission(&config, &core, &producer, STEP);
    drive_until_paused(&mut d, "the buffer fills and the thread pauses");
    let assigned = d.consumer.assignment().unwrap();
    // The error arm of the rebalance callback, as librdkafka calls it.
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.consumer
        .context()
        .intents
        .lock()
        .unwrap()
        .push_back(Intent::Assign(assigned));
    d.serve_intents();
    {
        let st = d.core.lock();
        assert!(st.ready.is_empty(), "the buffer was dropped");
        assert!(st.gating.is_empty(), "the gate's queue was dropped");
    }
    // Attempt writes still in flight count against the buffer until they
    // settle, so the new assignment can start paused, as the consumer
    // thread's own loop resumes it.
    wait_until(HANG, "the reassigned partitions are fetched", || {
        d.poll();
        d.serve_intents();
        d.backpressure();
        !d.core.lock().ready.is_empty()
    });
    admission.stop();
}

/// An assignment naming a partition of a topic other than the work and
/// retry topics stops the feed ahead of the assign, which would fetch that
/// topic. Regression for #2029.
#[test]
fn an_assignment_on_another_topic_is_fatal() {
    let cluster = cluster_with(0);
    cluster.create_topic("other", 1, 1).unwrap();
    let brokers = cluster.bootstrap_servers();
    let list = |entries: &[(&str, i32)]| {
        let mut tpl = TopicPartitionList::new();
        for (topic, partition) in entries {
            tpl.add_partition(topic, *partition);
        }
        tpl
    };
    // librdkafka crashes or hangs assigning a name past its 512-byte limit.
    let long = "t".repeat(600);
    let not_utf8 = TopicPartitionList::new();
    // SAFETY: `not_utf8` owns a valid list, and librdkafka copies the name.
    unsafe {
        rdkafka::bindings::rd_kafka_topic_partition_list_add(not_utf8.ptr(), c"\xff".as_ptr(), 0);
    }
    for offered in [
        list(&[("other", 0)]),
        list(&[("units", 0), ("other", 0)]),
        list(&[(&long, 0)]),
        not_utf8,
    ] {
        let group = spate_test::unique_name("another-topic");
        let (_, core, _producer, mut d) = parts_for(&brokers, &group);
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(Intent::Assign(offered));
        d.serve_intents();
        let assigned = d.consumer.assignment().unwrap();
        let Some(error) = core.lock().signal.latched().cloned() else {
            panic!("the assignment was accepted: {assigned:?}");
        };
        assert_eq!(error.kind(), FeedErrorKind::Fatal);
        assert!(
            error.reason().contains(
                "the group offered a partition of a topic other than `units` or \
                 `units-retry`"
            ),
            "{}",
            error.reason()
        );
        assert_eq!(assigned.count(), 0, "{assigned:?}");
        assert_eq!(owns(&d), 0);
    }
}

/// Pins that an assignment taken while the feed already holds a full
/// buffer, counting the units at the gate, those with their attempt
/// write in flight and those buffered, is paused at once, and that one
/// unit fewer is not.
#[test]
fn a_partition_assigned_while_the_feed_holds_a_full_buffer_is_paused() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    for held in [READY_CAPACITY - 1, READY_CAPACITY] {
        let group = spate_test::unique_name("assigned-full");
        let (_, core, _, mut d) = parts_for(&brokers, &group);
        drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
        {
            let mut st = core.lock();
            for offset in 0..i64::try_from(held - 2).unwrap() {
                let receipt = st.tracker.deliver(&tp(0), offset).unwrap();
                st.gating.push_back(Gating {
                    receipt,
                    unit: Unit::new("u", Vec::new()),
                    identity: identity(&core, offset),
                });
            }
            st.admitting = 1;
            let receipt = st.tracker.deliver(&tp(0), 1000).unwrap();
            let ready = ready(&core, receipt, 1000);
            st.ready.push_back(ready);
        }
        let assigned = d.consumer.assignment().unwrap();
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(Intent::Assign(assigned));
        d.serve_intents();
        assert_eq!(
            !d.paused.is_empty(),
            held >= READY_CAPACITY,
            "{held} units held"
        );
    }
}

/// Pins that once the feed stops receiving, the consumer pauses every
/// partition it owns and keeps them paused with its buffer empty, and
/// that the stop logs one line counting what it held for the reader,
/// however often it is called.
#[test]
fn a_stopping_feed_keeps_its_partitions_paused_once_its_buffer_drains() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-paused");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    let lines = spate_test::capture_logs(tracing::Level::INFO, || {
        feed.stop_receiving();
        feed.stop_receiving();
    });
    let stops: Vec<&String> = lines
        .iter()
        .filter(|l| l.contains("the Kafka feed stopped receiving"))
        .collect();
    assert_eq!(stops.len(), 1, "{lines:#?}");
    assert!(stops[0].contains("buffered=0"), "{lines:#?}");
    d.poll();
    d.serve_intents();
    d.backpressure();
    let owned = owned_tps(&core);
    assert_eq!(owned.len(), 2);
    assert_eq!(d.paused, owned);
}

/// Pins that a partition assigned while the feed stops receiving is
/// paused at once, after a revocation and after a rebalance error alike,
/// though both resume what the thread had paused.
#[test]
fn a_partition_assigned_while_the_feed_stops_is_paused() {
    let cluster = cluster_with(0);
    let brokers = cluster.bootstrap_servers();
    let group = spate_test::unique_name("stop-assigned");
    let (_, core, producer, mut d) = parts_for(&brokers, &group);
    let feed = feed_over(&core, &producer, None);
    drive(&mut d, "the driver owns its partitions", |d| owns(d) == 2);
    feed.stop_receiving();
    let assigned = d.consumer.assignment().unwrap();
    let intents = |d: &Driver, intent: Intent| {
        d.consumer
            .context()
            .intents
            .lock()
            .unwrap()
            .push_back(intent);
    };
    intents(&d, Intent::Revoke(assigned.clone()));
    d.serve_intents();
    assert!(d.paused.is_empty(), "the revocation resumed nothing");
    intents(&d, Intent::Assign(assigned.clone()));
    d.serve_intents();
    assert_eq!(d.paused, owned_tps(&core), "after a revocation");
    // The error arm of the rebalance callback, as librdkafka calls it.
    d.consumer.context().rebalance(
        &d.consumer,
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_REBALANCE_IN_PROGRESS,
        &mut TopicPartitionList::new(),
    );
    d.serve_intents();
    assert!(d.paused.is_empty(), "the rebalance error resumed nothing");
    intents(&d, Intent::Assign(assigned));
    d.serve_intents();
    let owned = owned_tps(&core);
    assert_eq!(owned.len(), 2);
    assert_eq!(d.paused, owned, "after a rebalance error");
}
